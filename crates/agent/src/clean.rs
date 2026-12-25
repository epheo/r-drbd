//! A snapshot LV of a replicated volume carries the source's DRBD metadata
//! past the data. Those bytes differ between nodes, and in a larger disk cut
//! from the LV they would become data. So each holder zeroes them once, in
//! the snapshot LV itself: every disk cut from it is the image plus zeroes.
//! This is the only write a snapshot LV ever gets.

use std::collections::HashMap;
use std::os::unix::fs::OpenOptionsExt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lvm::report::Lv;
use tokio::time::Instant;

use crate::Exec;
use crate::drbd::{self, Md, argv};
use crate::exec::{CmdError, run_ok};
use crate::storage::{self, CLEAN_TAG_PREFIX, CLEANING_TAG_PREFIX, Lvm, SnapTag};
use crate::watch::Trigger;

/// A failed cleaning is tried again after this.
const RETRY: Duration = Duration::from_secs(60);

/// Zeroes [from, to) of a block device and flushes it.
pub type Zero = fn(dev: &str, from: u64, to: u64) -> std::io::Result<()>;

/// Zeroes [from, to) of `dev` and flushes it.
pub fn zero_range(dev: &str, from: u64, to: u64) -> std::io::Result<()> {
    use rustix::fs::{FallocateFlags, OFlags};
    // O_EXCL on a block device: refused while anything holds it.
    let f = std::fs::File::options()
        .write(true)
        .custom_flags(OFlags::EXCL.bits().cast_signed())
        .open(dev)?;
    // BLKZEROOUT without unsafe code. Never a discard: on dm-thin it leaves
    // the old bytes of a partial chunk.
    rustix::fs::fallocate(
        &f,
        FallocateFlags::ZERO_RANGE | FallocateFlags::KEEP_SIZE,
        from,
        to - from,
    )?;
    // dm-thin commits new mappings only on a flush, and an LVM tag commit
    // does not flush the pool.
    f.sync_data()
}

/// Cleans one snapshot LV.
#[async_trait::async_trait]
pub trait Cleaner: std::fmt::Debug + Send + Sync {
    async fn clean(&self, job: &Job) -> Result<(), String>;
}

/// The snapshot LV on this host.
pub struct LvCleaner {
    lvm: Lvm,
    exec: Arc<dyn Exec>,
    zero: Zero,
}

impl std::fmt::Debug for LvCleaner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LvCleaner").finish_non_exhaustive()
    }
}

/// Why the superblock of an image of `size` bytes, on an LV of `lv_bytes`,
/// cannot bound its data: zeroing by it could destroy some.
fn refusal(md: Md, size: u64, lv_bytes: u64) -> Option<String> {
    if md.la_bytes < size {
        return Some(format!(
            "its superblock ends the data at {}, before the snapshot's {size} bytes",
            md.la_bytes
        ));
    }
    if md
        .la_bytes
        .checked_add(md.md_bytes)
        .is_none_or(|end| end > lv_bytes)
    {
        return Some(format!(
            "its superblock puts {} bytes of data and {} of metadata on an LV of {lv_bytes}",
            md.la_bytes, md.md_bytes
        ));
    }
    None
}

impl LvCleaner {
    /// `exec` must not be the reconcile loop's: the metadata of a large
    /// volume takes seconds and would hold the loop's deadline.
    pub fn new(exec: Arc<dyn Exec>, zero: Zero) -> Self {
        Self {
            lvm: Lvm::new(exec.clone()),
            exec,
            zero,
        }
    }

    async fn find(&self, job: &Job) -> Result<(Lv, SnapTag, Vec<String>), String> {
        let err = |e: CmdError| e.to_string();
        let row = self
            .lvm
            .lvs(&job.vg)
            .await
            .map_err(err)?
            .into_iter()
            .find(|r| r.name == job.lv)
            .ok_or("snapshot LV not found")?;
        let tags = self
            .lvm
            .tags(&job.vg)
            .await
            .map_err(err)?
            .remove(&job.lv)
            .unwrap_or_default();
        let own = tags
            .iter()
            .find_map(|t| storage::parse_snap_tag(t))
            .filter(|t| t.uid == job.uid)
            .ok_or("no tag of this snapshot: not its copy")?;
        Ok((row, own, tags))
    }

    /// Where the data ends, from the LV's own superblock.
    async fn read_end(&self, job: &Job, row: &Lv, size: u64) -> Result<u64, String> {
        let (vg, lv) = (job.vg.as_str(), job.lv.as_str());
        self.lvm
            .activate_snapshot(vg, lv)
            .await
            .map_err(|e| e.to_string())?;
        let out = run_ok(
            self.exec.as_ref(),
            &argv::dump_md(&job.dev()),
            drbd::dump_md_mode(row.size_bytes),
        )
        .await
        .map_err(|e| e.to_string())?;
        let md = drbd::parse_md(&out.stdout)?;
        refusal(md, size, row.size_bytes).map_or(Ok(md.la_bytes), Err)
    }

    async fn run(&self, job: &Job, row: &Lv, size: u64, tags: &[String]) -> Result<(), String> {
        let (vg, lv) = (job.vg.as_str(), job.lv.as_str());
        let err = |e: CmdError| e.to_string();
        // A run cut short may have left it active and writable.
        self.lvm.deactivate(vg, lv).await.map_err(err)?;
        let end = if let Some(end) = storage::tagged_bytes(tags, CLEANING_TAG_PREFIX) {
            end
        } else {
            let end = self.read_end(job, row, size).await?;
            self.lvm.deactivate(vg, lv).await.map_err(err)?;
            // Before the first write, which destroys the superblock the
            // next run would need.
            let tag = storage::bytes_tag(CLEANING_TAG_PREFIX, end);
            self.lvm
                .change_tags(vg, lv, &[&tag], &[])
                .await
                .map_err(err)?;
            end
        };
        if end < size || end >= row.size_bytes {
            return Err(format!(
                "cleaning tag at {end}, outside its {} bytes",
                row.size_bytes
            ));
        }
        self.lvm.set_writable(vg, lv, true).await.map_err(err)?;
        self.lvm.activate_snapshot(vg, lv).await.map_err(err)?;
        let (zero, dev, to) = (self.zero, job.dev(), row.size_bytes);
        tokio::task::spawn_blocking(move || zero(&dev, end, to))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| format!("zeroing the old DRBD metadata: {e}"))?;
        self.close(job).await?;
        let (clean, cleaning) = (
            storage::bytes_tag(CLEAN_TAG_PREFIX, end),
            storage::bytes_tag(CLEANING_TAG_PREFIX, end),
        );
        self.lvm
            .change_tags(vg, lv, &[&clean], &[&cleaning])
            .await
            .map_err(err)
    }

    /// Inactive and read-only, as the take left it.
    async fn close(&self, job: &Job) -> Result<(), String> {
        let (vg, lv) = (job.vg.as_str(), job.lv.as_str());
        self.lvm
            .deactivate(vg, lv)
            .await
            .map_err(|e| e.to_string())?;
        self.lvm
            .set_writable(vg, lv, false)
            .await
            .map_err(|e| e.to_string())
    }
}

#[async_trait::async_trait]
impl Cleaner for LvCleaner {
    async fn clean(&self, job: &Job) -> Result<(), String> {
        let (row, own, tags) = self.find(job).await?;
        if storage::tagged_bytes(&tags, CLEAN_TAG_PREFIX).is_some() {
            return Ok(());
        }
        let r = self.run(job, &row, own.size_bytes, &tags).await;
        if r.is_err()
            && let Err(e) = self.close(job).await
        {
            tracing::warn!(vg = job.vg, lv = job.lv, error = %e, "snapshot LV left open after a failed cleaning");
        }
        r
    }
}

/// One snapshot LV of this node to clean.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub uid: String,
    pub snapshot: String,
    pub vg: String,
    pub lv: String,
}

impl Job {
    fn dev(&self) -> String {
        format!("/dev/{}/{}", self.vg, self.lv)
    }
}

/// Where the cleaning of a snapshot LV without a clean tag stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cleaning {
    /// Running, or behind one that is; its end brings a pass.
    Pending,
    Failed(String),
}

#[derive(Debug, Default)]
struct State {
    running: bool,
    /// By Snapshot uid.
    failed: HashMap<String, (String, Instant)>,
}

/// The cleanings of this node, one at a time. Apart from the digests: a
/// restore waits for a cleaning, and a hash takes minutes.
#[derive(Debug, Clone, Default)]
pub struct Cleanings {
    cleaner: Option<Arc<dyn Cleaner>>,
    wake: Option<Arc<Trigger>>,
    state: Arc<Mutex<State>>,
}

impl Cleanings {
    /// `wake` brings the pass that reads the clean tag.
    pub fn new(cleaner: Arc<dyn Cleaner>, wake: Option<Arc<Trigger>>) -> Self {
        Self {
            cleaner: Some(cleaner),
            wake,
            state: Arc::default(),
        }
    }

    /// Asked on each pass for a snapshot LV without a clean tag; starts
    /// its cleaning when none runs.
    pub fn want(&self, job: Job) -> Cleaning {
        let Some(cleaner) = self.cleaner.clone() else {
            return Cleaning::Failed("this agent cleans no snapshot LV".to_owned());
        };
        let mut st = self.state.lock().unwrap();
        st.failed.retain(|_, (_, at)| at.elapsed() < RETRY);
        if let Some((e, _)) = st.failed.get(&job.uid) {
            return Cleaning::Failed(e.clone());
        }
        if st.running {
            return Cleaning::Pending;
        }
        st.running = true;
        drop(st);
        let (state, wake) = (self.state.clone(), self.wake.clone());
        tokio::spawn(async move {
            tracing::info!(
                snapshot = job.snapshot,
                lv = job.lv,
                "cleaning the snapshot LV"
            );
            let r = cleaner.clean(&job).await;
            let mut st = state.lock().unwrap();
            st.running = false;
            match r {
                Ok(()) => tracing::info!(snapshot = job.snapshot, "snapshot LV clean"),
                Err(e) => {
                    tracing::warn!(snapshot = job.snapshot, error = %e, "cleaning the snapshot LV failed");
                    st.failed.insert(job.uid, (e, Instant::now()));
                }
            }
            drop(st);
            if let Some(w) = wake {
                w.fire();
            }
        });
        Cleaning::Pending
    }
}

#[cfg(test)]
mod tests;

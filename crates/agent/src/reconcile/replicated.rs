//! Replicated volumes (spec.replicas >= 2) on this node: backing LV of
//! gross size, resource file, metadata owned through LVM tags, adjust when
//! drbdadm has something to do, the first data made current, peers
//! leaving, resize, teardown, snapshot suspend and resume, split-brain
//! resolution, status from events2.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use drbd_config::Features;
use kube::ResourceExt;
use lvm::report::Lv as LvRow;
use model::{
    AssignedReplica, Assignment, OldCopy, Pool, ReplicaStatus, Role, Snapshot, SnapshotAck,
    SnapshotPhase, Volume,
};

use super::{
    Place, Reads, Reconciler, StatusWrite, find_in_pool, is_lost, lost_after_report, rebuild_error,
};
use crate::drbd::{self, DRBD_TIMEOUT, Facts, FileInputs, Host, RealHost, ResFiles, VOLUME, argv};
use crate::events2::Resource;
use crate::events2::Tracker;
use crate::exec::{failure, run_any, run_ok};
use crate::{ExecMode, clean, storage};

const NO_DRBD: &str = "drbd-utils or the DRBD module not found on this node";
/// The wording of drbdsetup's refusal, matched to retry.
const RESYNC_BUSY: &str = "Resize not allowed during resync";
const POLL: Duration = Duration::from_millis(100);
const NOT_OURS: &str = "LV exists without an r-drbd ownership tag; not used. Remove it, or tag it r-drbd.new to let r-drbd recreate its DRBD metadata";

/// Everything DRBD work needs besides the executor.
#[derive(Debug, Clone)]
pub struct DrbdEnv {
    /// None when drbd-utils or the module are missing on this node.
    pub features: Option<Features>,
    pub files: ResFiles,
    pub host: Arc<dyn Host>,
    pub tracker: Arc<Mutex<Tracker>>,
    /// Bound on the events2 destroy after `drbdsetup down`.
    pub down_wait: Duration,
    /// Sleeps between adjust retries while a resync blocks a resize in it.
    pub adjust_retry: Vec<Duration>,
    /// How long the initial node waits for its diskful peers before it
    /// starts the volume without them.
    pub init_wait: Duration,
    /// First wait before a plan that came back is adjusted again.
    pub repeat_backoff: Duration,
    /// Whether a snapshot's holder copies are proven identical, which
    /// alone allows a restore without a sync; None while pending.
    pub copies_identical: fn(&Snapshot) -> Option<bool>,
    /// How long the initial node of a restore waits for pending digests.
    pub digest_wait: Duration,
    /// How long a suspended Primary waits for its writes in flight to
    /// land before it acks; well inside the suspend bound.
    pub drain_wait: Duration,
    /// This host's kernel node name, for its own `on` section: drbdadm
    /// finds its host by uname, which may differ from the Kubernetes
    /// node name. None uses the node name.
    pub host_name: Option<String>,
}

impl DrbdEnv {
    pub fn new(
        features: Option<Features>,
        res_dir: impl Into<PathBuf>,
        tracker: Arc<Mutex<Tracker>>,
    ) -> Self {
        Self {
            features,
            files: ResFiles::new(res_dir),
            host: Arc::new(RealHost),
            tracker,
            // Down is a local state change; events2 reports it within
            // milliseconds, and drbdsetup status decides after anyway.
            down_wait: Duration::from_secs(5),
            drain_wait: Duration::from_secs(10),
            copies_identical,
            digest_wait: model::snapshot::DIGEST_WAIT,
            // A resync finishing on a fresh small volume takes seconds;
            // a longer one leaves the adjust to the next pass.
            adjust_retry: vec![Duration::from_secs(1), Duration::from_secs(3)],
            // A peer agent is stale after 40 s without a heartbeat. A peer
            // still away after 60 s is down, and waiting longer only keeps
            // the volume unusable; it costs that peer one full sync.
            init_wait: Duration::from_secs(60),
            // One pass interval: a plan back on the next pass waits a pass.
            repeat_backoff: Duration::from_secs(30),
            host_name: None,
        }
    }
}

/// Gross backing size for the volume's net size.
fn gross_bytes(vol: &Volume) -> u64 {
    drbd_config::gross_bytes(vol.spec.size_bytes, model::keys::PEER_SLOTS)
}

/// A Snapshot whose round may hold IO of its volume suspended.
pub(super) fn in_round(s: &Snapshot) -> bool {
    s.metadata.deletion_timestamp.is_none()
        && s.status.as_ref().is_some_and(|st| {
            matches!(
                st.phase,
                Some(SnapshotPhase::Suspending | SnapshotPhase::Taking)
            )
        })
}

/// A Snapshot that keeps a suspend of its volume until the agent's own
/// deadline: one in its round, or whose status vanished or is being
/// rebuilt. Never resumed because a phase vanished, so every copy of a
/// round is taken inside one freeze.
fn holds_freeze(s: &Snapshot) -> bool {
    s.metadata.deletion_timestamp.is_none()
        && match s.status.as_ref().and_then(|st| st.phase) {
            Some(p) => matches!(
                p,
                SnapshotPhase::Suspending | SnapshotPhase::Taking | SnapshotPhase::Discovering
            ),
            None => s.status_lost(),
        }
}

/// The Snapshots that keep `vol` frozen; `round` is the uid of the one the
/// freeze was made for, None when unknown.
fn holding<'a>(vol: &Volume, snaps: &[&'a Snapshot], round: Option<&str>) -> Vec<&'a Snapshot> {
    snaps
        .iter()
        .copied()
        .filter(|s| s.is_of(vol) && holds_freeze(s))
        .filter(|s| round.is_none() || s.metadata.uid.as_deref() == round)
        .collect()
}

/// The ack error of a round an exiting agent ends.
const AGENT_STOPPED: &str = "the agent stopped mid round";

/// A round that must be over before `volume` may resume: IO resumed while
/// another node may still take its copy would make the copies differ.
#[derive(Debug)]
pub struct RoundToFail {
    pub volume: String,
    /// Each failed ack, with the resourceVersion it was decided on: a round
    /// that moved on meanwhile must refuse it.
    pub acks: Vec<(StatusWrite, Option<String>)>,
}

fn rebuilding(s: &Snapshot) -> bool {
    s.status_lost() || s.status.as_ref().and_then(|st| st.phase) == Some(SnapshotPhase::Discovering)
}

pub(super) fn snapshot_round_active(snapshots: &[Arc<Snapshot>], volume: &str) -> bool {
    snapshots
        .iter()
        .any(|s| s.spec.volume == volume && in_round(s))
}

/// The holder copies of `snap` hold the same bytes, as the controller
/// wrote from every holder's digest. Never assumed: a page rewritten
/// during writeback reaches each disk in another version.
fn copies_identical(snap: &Snapshot) -> Option<bool> {
    snap.status.as_ref()?.copies_identical
}

/// Disk states that hold data a just-created replica must not override.
fn holds_data(disk: Option<&str>) -> bool {
    matches!(disk, Some("UpToDate" | "Consistent" | "Outdated"))
}

/// The backing LV after [`Reconciler::ensure_drbd_lv`].
struct Backing {
    row: LvRow,
    /// False while a needed growth waits for the attach.
    grown: bool,
    /// This pass created the LV.
    created: bool,
    /// Created in place of an LV this node had reported.
    rebuilt: bool,
    /// Created this pass from the source snapshot.
    restored: bool,
    /// Created empty this pass because this peer could not restore its copy.
    fallback: bool,
}

/// This replica's LV as a copy of a restore's source snapshot.
struct Copy {
    /// vg/lv, for messages.
    lv: String,
    /// Carries the from tag of this Volume and that Snapshot.
    tagged: bool,
    /// Cut from a clean snapshot LV: past the snapshot's data it holds only
    /// zeroes, whatever its size.
    clean: bool,
}

impl Copy {
    fn proven(&self) -> bool {
        self.tagged && self.clean
    }
}

/// The floor of an empty replica's LV: DRBD takes the smallest replica's
/// size, and the image's data may end past the size asked for.
fn smallest_copy(source: Option<&Snapshot>) -> u64 {
    source
        .and_then(|s| s.status.as_ref())
        .and_then(|st| st.acks.iter().filter_map(|a| a.lv_bytes).min())
        .unwrap_or_default()
}

fn snapshot_lv_name(snap: &Snapshot) -> String {
    lvm::names::snapshot_lv(&snap.spec.volume, &snap.name_any())
}

/// A dry-run plan that came back after its adjust succeeded.
#[derive(Debug, Clone)]
pub(super) struct Repeat {
    pub(super) plan: String,
    pub(super) times: u32,
    next: tokio::time::Instant,
}

/// The cap on the wait between adjusts of a plan that keeps coming back:
/// a StandAlone after an auth mismatch or a disk failing on attach gains
/// nothing from tries more often than this, and a fixed cause is picked up
/// within it.
const REPEAT_MAX: Duration = Duration::from_secs(600);

enum Resize {
    NotNeeded,
    Done,
    /// This node resizes once every diskful peer has grown its LV and no
    /// resync runs.
    Waiting,
}

/// Why the initial node must not start without its missing peers, if
/// anything.
fn timeout_blocker(s: &Step<'_>, r: &Resource, lost: bool) -> Option<&'static str> {
    if s.restoring() {
        // Only the initial node ever makes a restore's data, and first_data
        // gets here only with its proven copy of the snapshot, restored
        // again after a loss too: whatever a peer was shown before
        // initializedAt is that snapshot, and quorum protects nothing.
        return None;
    }
    // Statuses only report a disk state DRBD reached; UpToDate, Consistent
    // or Outdated anywhere means data was made already.
    let seen_data = s
        .vol
        .status
        .iter()
        .flat_map(|st| &st.replicas)
        .any(|e| holds_data(e.disk_state.as_deref()));
    if lost || seen_data {
        return Some("data may exist on a peer not connected");
    }
    if r.devices.get(&VOLUME).and_then(|d| d.quorum) != Some(true) {
        // UpToDate without quorum serves nothing and costs the missing
        // peers a full sync.
        return Some("no quorum yet");
    }
    None
}

/// Diskful peers the first data still waits for: not connected, not
/// Inconsistent, or, for a restore from `source`, without a present entry
/// reporting that snapshot in restoredFrom.
fn unready_peers<'a>(
    s: &'a Step<'_>,
    r: &Resource,
    node: &str,
    source: Option<&str>,
    entries: &[ReplicaStatus],
) -> Vec<&'a str> {
    // present and devicePath: the entry was written after the LV existed,
    // so a report from before a lost LV never counts.
    let restored = |peer: &str| {
        source.is_none_or(|snap| {
            entries.iter().any(|e| {
                e.node == peer
                    && e.present
                    && e.device_path.is_some()
                    && e.restored_from.as_deref() == Some(snap)
            })
        })
    };
    s.a.replicas
        .iter()
        .filter(|p| p.node != node && drbd::is_diskful(p))
        .filter(|p| {
            let connected = r
                .connections
                .get(&p.node)
                .is_some_and(|c| c.state == "Connected");
            let inconsistent = r
                .peer_devices
                .get(&(p.node.clone(), VOLUME))
                .is_some_and(|d| d.peer_disk.as_deref() == Some("Inconsistent"));
            !(connected && inconsistent && restored(&p.node))
        })
        .map(|p| p.node.as_str())
        .collect()
}

/// The nodes this one is split from, as the controller latched them.
fn split_peers<'a>(vol: &'a Volume, node: &str) -> Vec<&'a str> {
    vol.status.as_ref().map_or_default(|st| {
        st.split_pairs
            .iter()
            .filter_map(|p| p.peer_of(node))
            .collect()
    })
}

/// This node and `peer` both took over the survivor's data, so they connect
/// to each other without a sync.
fn both_follow(s: &Step<'_>, r: &Resource, peer: &str, survivor: &str) -> bool {
    let mine = r
        .connections
        .get(survivor)
        .is_some_and(|c| c.state == "Connected")
        && r.devices
            .get(&VOLUME)
            .is_some_and(|d| d.disk.as_deref() == Some("UpToDate"));
    let entries = s
        .vol
        .status
        .as_ref()
        .map_or_default(|st| st.replicas.as_slice());
    mine && entries.iter().any(|e| {
        e.node == peer
            && e.disk_state.as_deref() == Some("UpToDate")
            && e.peers.get(survivor).map(String::as_str) == Some("Connected")
    })
}

/// Why this pass must not adjust, if anything.
fn adjust_blocker(s: &Step<'_>, snapshots: &[Arc<Snapshot>], resolved: bool) -> Option<String> {
    let r = s.res?;
    if let Some(peer) = split_peers(s.vol, &s.mine.node).into_iter().find(|p| {
        r.connections
            .get(*p)
            .is_some_and(|c| c.state == "StandAlone")
    }) {
        // A reconnect would only split again; spec.resolve decides.
        return Some(format!("split brain with {peer} waits for spec.resolve"));
    }
    if r.suspended_by_user() && snapshot_round_active(snapshots, &s.vol.name_any()) {
        // An attach or a connect can block on the frozen IO and push the
        // round past its bound; the round resumes IO soon.
        return Some("IO suspended for a snapshot round".to_owned());
    }
    if resolved {
        // The discard handshake is in flight; adjust would race it.
        return Some("split-brain resolution in progress".to_owned());
    }
    None
}

#[derive(Debug, Default)]
struct OldCopies {
    found: Vec<(Place, LvRow)>,
    /// Pools that could not be searched, with why.
    unread: BTreeMap<String, String>,
}

impl Reconciler {
    pub(super) fn drbd_available(&self) -> bool {
        self.drbd.features.is_some() && self.drbd.tracker.lock().is_ok_and(|t| t.is_available())
    }

    pub(super) fn tracked(&self, name: &str) -> Option<Resource> {
        self.drbd
            .tracker
            .lock()
            .ok()
            .and_then(|t| t.resource(name).cloned())
    }

    fn prev_entry(&self, vol: &Volume) -> Option<ReplicaStatus> {
        vol.status
            .as_ref()
            .and_then(|s| s.replicas.iter().find(|r| r.node == self.node))
            .cloned()
    }

    async fn drbd_cmd(&self, argv: &[String], mode: ExecMode) -> Result<String, String> {
        run_ok(self.lvm.exec(), argv, mode)
            .await
            .map(|o| o.stdout)
            .map_err(|e| e.to_string())
    }

    pub(super) async fn drbd_volume(
        &mut self,
        reads: &mut Reads,
        pools: &[&Pool],
        snapshots: &[Arc<Snapshot>],
        vol: &Volume,
    ) -> Option<StatusWrite> {
        let name = vol.name_any();
        let assignment = vol.spec.assignment.as_ref()?;
        let prev = self.prev_entry(vol);
        let mine = assignment
            .replicas
            .iter()
            .find(|r| r.node == self.node)
            .cloned();
        let Some(features) = self.drbd.features else {
            mine.as_ref()?;
            let e = self.error_entry(prev.as_ref(), NO_DRBD.to_owned());
            return (prev.as_ref() != Some(&e)).then_some(StatusWrite::Volume { name, entry: e });
        };
        let res = {
            let t = self.drbd.tracker.lock().ok()?;
            if !t.is_available() {
                // No DRBD work before the initial events2 dump.
                return None;
            }
            t.resource(&name).cloned()
        };
        match mine {
            Some(m) if vol.metadata.deletion_timestamp.is_none() => {
                let step = Step {
                    vol,
                    a: assignment,
                    mine: &m,
                    features,
                    minor: 0,
                    res: res.as_ref(),
                    prev: prev.as_ref(),
                    round: snapshot_round_active(snapshots, &name),
                };
                self.drbd_up(reads, pools, snapshots, step).await
            }
            mine => {
                self.drbd_remove(reads, pools, vol, mine.as_ref(), res.as_ref(), prev)
                    .await
            }
        }
    }

    /// Whole-volume delete, or this node left the assignment.
    async fn drbd_remove(
        &mut self,
        reads: &mut Reads,
        pools: &[&Pool],
        vol: &Volume,
        mine: Option<&AssignedReplica>,
        res: Option<&Resource>,
        prev: Option<ReplicaStatus>,
    ) -> Option<StatusWrite> {
        let name = vol.name_any();
        let lv = lvm::names::volume_lv(&name);
        self.facts.remove(&name);
        self.init_started.remove(&name);
        self.rebuilt_seen.remove(&name);
        self.repeats.remove(&name);
        self.unflagged.remove(&name);
        self.slots_swept.remove(&name);
        if mine.is_none() && vol.metadata.deletion_timestamp.is_none() {
            return self.drbd_depart(reads, pools, &name, &lv, res, prev).await;
        }
        let result = match self.lvs_to_remove(reads, pools, vol, mine, &lv).await {
            Ok(found) => {
                let local = res.is_some()
                    || !found.is_empty()
                    || self.drbd.files.exists(&name)
                    || self.drbd.files.candidate_path(&name).exists();
                if local {
                    self.teardown(reads, &name, res, &found).await
                } else {
                    Ok(())
                }
            }
            Err(e) => Err(e),
        };
        if let Err(e) = &result {
            tracing::warn!(volume = name, error = %e, "replica teardown failed");
        }
        match (mine, result) {
            (None, Ok(())) => prev.map(|_| StatusWrite::VolumeGone { name }),
            (None, Err(e)) => {
                let p = prev?;
                let entry = self.error_entry(Some(&p), e);
                (p != entry).then_some(StatusWrite::Volume { name, entry })
            }
            (Some(_), r) => {
                let entry = match r {
                    Ok(()) => ReplicaStatus {
                        node: self.node.clone(),
                        observed_generation: vol.metadata.generation,
                        ..ReplicaStatus::default()
                    },
                    Err(e) => self.error_entry(prev.as_ref(), e),
                };
                (prev.as_ref() != Some(&entry)).then_some(StatusWrite::Volume { name, entry })
            }
        }
    }

    /// Every LV of a deleted Volume here: the replica's and old copies.
    /// An unreadable Pool holds the delete only where one was recorded.
    async fn lvs_to_remove(
        &self,
        reads: &mut Reads,
        pools: &[&Pool],
        vol: &Volume,
        mine: Option<&AssignedReplica>,
        lv: &str,
    ) -> Result<Vec<(Place, LvRow)>, String> {
        let mut found = Vec::new();
        if let Some(m) = mine.filter(|m| m.role == Role::Diskful) {
            let p = self.place(pools, m.pool.as_deref())?;
            let row = reads.find(&self.lvm, &p.vg, lv, &p.thin).await?;
            found.extend(row.map(|r| (p, r)));
        }
        let old = self.old_copies(reads, pools, mine, lv).await;
        if let Some((pool, why)) = vol
            .old_copy_pools(&self.node)
            .iter()
            .find_map(|p| old.unread.get_key_value(p))
        {
            return Err(format!("old copy in pool {pool} not removed: {why}"));
        }
        found.extend(old.found);
        Ok(found)
    }

    /// LVs of that name in this node's Pools, but for the replica's own.
    async fn old_copies(
        &self,
        reads: &mut Reads,
        pools: &[&Pool],
        mine: Option<&AssignedReplica>,
        lv: &str,
    ) -> OldCopies {
        let own = mine
            .filter(|m| m.role == Role::Diskful)
            .and_then(|m| m.pool.as_deref());
        let mut old = OldCopies {
            unread: self
                .unready_pools
                .iter()
                .filter(|(p, _)| Some(p.as_str()) != own)
                .map(|(p, why)| (p.clone(), why.clone()))
                .collect(),
            ..OldCopies::default()
        };
        // By VG: two Pools can name the same one, and then the same LV.
        let mut vgs: Vec<&str> = pools
            .iter()
            .filter(|p| Some(p.name_any().as_str()) == own)
            .map(|p| p.spec.vg.as_str())
            .collect();
        for p in pools {
            let place = Place {
                pool: p.name_any(),
                vg: p.spec.vg.clone(),
                thin: p.spec.thin_pool.clone(),
            };
            if vgs.contains(&p.spec.vg.as_str()) {
                continue;
            }
            match reads.find(&self.lvm, &place.vg, lv, &place.thin).await {
                Ok(Some(row)) => {
                    vgs.push(&p.spec.vg);
                    old.found.push((place, row));
                }
                Ok(None) => {}
                Err(e) => {
                    old.unread.insert(place.pool, e);
                }
            }
        }
        old
    }

    /// Keeps status.oldCopies true, also for copies someone removed by hand
    /// and those left before the field existed.
    pub(super) async fn old_copies_write(
        &self,
        reads: &mut Reads,
        pools: &[&Pool],
        vol: &Volume,
    ) -> Option<StatusWrite> {
        if vol.spec.replicas < 2 {
            return None;
        }
        vol.spec.assignment.as_ref()?;
        let name = vol.name_any();
        let lv = lvm::names::volume_lv(&name);
        let recorded = vol.old_copy_pools(&self.node);
        let old = self
            .old_copies(reads, pools, self.my_replica(vol), &lv)
            .await;
        let mut now: Vec<String> = old.found.into_iter().map(|(p, _)| p.pool).collect();
        now.extend(
            recorded
                .iter()
                .filter(|p| old.unread.contains_key(*p))
                .cloned(),
        );
        now.sort();
        now.dedup();
        (now != recorded).then(|| StatusWrite::OldCopies {
            name,
            copy: OldCopy {
                node: self.node.clone(),
                pools: now,
            },
        })
    }

    /// The resource file of a Volume deleted while this node was away still
    /// claims a minor and ports the controller has given to others, and
    /// drbdadm then refuses theirs. Kept under another name: with an API
    /// server restored from an old backup, a missing Volume proves little.
    pub(super) fn set_aside_orphan_files(&self, vols: &[&Volume]) {
        let owned = crate::shutdown::owned(self.drbd.files.dir());
        let orphans = owned
            .iter()
            .filter(|res| !vols.iter().any(|v| v.name_any() == **res));
        for res in orphans {
            let down = self
                .drbd
                .tracker
                .lock()
                .is_ok_and(|t| t.is_available() && t.resource(res).is_none());
            if !down {
                continue;
            }
            match self.drbd.files.set_aside(res) {
                Ok(to) => tracing::warn!(
                    volume = res,
                    file = %to.display(),
                    "no such Volume: its resource file is set aside"
                ),
                Err(e) => {
                    tracing::warn!(volume = res, error = e, "stale resource file stays");
                }
            }
        }
    }

    /// This node left the assignment of a live Volume. An entry can vanish by
    /// an edit or a bug, so the data stays: DRBD down, files removed, entry
    /// dropped, the LV left alone as an orphan marked stale.
    async fn drbd_depart(
        &mut self,
        reads: &mut Reads,
        pools: &[&Pool],
        name: &str,
        lv: &str,
        res: Option<&Resource>,
        prev: Option<ReplicaStatus>,
    ) -> Option<StatusWrite> {
        let mut result = self.depart(name, res).await;
        for (place, _) in self.old_copies(reads, pools, None, lv).await.found {
            let key = format!("{}/{lv}", place.vg);
            if self.orphans_logged.insert(key.clone()) {
                tracing::warn!(
                    lv = key,
                    volume = name,
                    "node left the assignment: LV kept as an orphan"
                );
            }
            if result.is_ok() {
                result = self.mark_stale(reads, &place, lv).await;
            }
        }
        match result {
            Ok(()) => prev.map(|_| StatusWrite::VolumeGone {
                name: name.to_owned(),
            }),
            Err(e) => {
                tracing::warn!(volume = name, error = %e, "leaving the assignment failed");
                let p = prev?;
                let entry = self.error_entry(Some(&p), e);
                (p != entry).then(|| StatusWrite::Volume {
                    name: name.to_owned(),
                    entry,
                })
            }
        }
    }

    /// A node that was away while it lost its replica never departed: its
    /// old metadata would pass as current with its old node id.
    async fn mark_old_copy(
        &self,
        reads: &mut Reads,
        pools: &[&Pool],
        s: &Step<'_>,
        name: &str,
    ) -> Result<(), String> {
        let lv = lvm::names::volume_lv(name);
        if s.peer_has_data() {
            for (place, _) in self.old_copies(reads, pools, None, &lv).await.found {
                self.mark_stale(reads, &place, &lv).await?;
            }
        }
        Ok(())
    }

    /// Placed here again, whatever this node was in between, the copy gets
    /// new metadata and a full sync.
    async fn mark_stale(&self, reads: &mut Reads, place: &Place, lv: &str) -> Result<(), String> {
        let tags = reads.tags(&self.lvm, &place.vg, lv).await?;
        let del: Vec<&str> = tags
            .iter()
            .map(String::as_str)
            .filter(|t| drbd::is_md_tag(t) || storage::is_copy_tag(t))
            .collect();
        if del.is_empty() {
            return Ok(());
        }
        let r = self
            .lvm
            .change_tags(&place.vg, lv, &[storage::NEW_TAG], &del)
            .await;
        reads.tags.remove(&place.vg);
        r.map_err(|e| e.to_string())
    }

    async fn depart(&self, name: &str, res: Option<&Resource>) -> Result<(), String> {
        if let Some(r) = res {
            self.down(name, r).await?;
        }
        self.drbd.files.remove(name)
    }

    async fn down(&self, name: &str, r: &Resource) -> Result<(), String> {
        // DRBD refuses an open device, but only after the demote it tries,
        // and without quorum that waits for the frozen IO.
        if r.is_primary() {
            return Err(format!(
                "{name} is in use on this node: stop what uses it first"
            ));
        }
        if r.suspended_by_user() {
            tracing::info!(volume = name, "resuming IO before down");
            self.drbd_cmd(&argv::resume_io(name), DRBD_TIMEOUT).await?;
        }
        tracing::info!(volume = name, "taking DRBD resource down");
        self.drbd_cmd(&argv::down(name), DRBD_TIMEOUT).await?;
        self.wait_down(name).await
    }

    /// Down (resumed first if a snapshot round left it suspended), remove
    /// the LV, remove the files. The LV goes with its metadata: a thin
    /// pool hands out zeroed blocks, so nothing of it reaches a later LV.
    async fn teardown(
        &self,
        reads: &mut Reads,
        name: &str,
        res: Option<&Resource>,
        found: &[(Place, LvRow)],
    ) -> Result<(), String> {
        match res {
            Some(r) => self.down(name, r).await?,
            // Not tracked is not proof of down: lvremove follows.
            None => self.confirm_down(name).await?,
        }
        for (place, row) in found {
            let removed = self.remove_volume(&place.vg, row).await;
            reads.invalidate(&place.vg);
            removed?;
        }
        self.drbd.files.remove(name)
    }

    /// The events2 destroy for `name`, bounded; `drbdsetup status` decides
    /// either way, since a lagging or restarted stream proves nothing.
    async fn wait_down(&self, name: &str) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + self.drbd.down_wait;
        while tokio::time::Instant::now() < deadline && self.tracked(name).is_some() {
            tokio::time::sleep(POLL).await;
        }
        self.confirm_down(name).await
    }

    async fn confirm_down(&self, name: &str) -> Result<(), String> {
        let out = run_any(self.lvm.exec(), &argv::status(name), DRBD_TIMEOUT)
            .await
            .map_err(|e| e.to_string())?;
        if out.exit_code == Some(0) {
            Err(format!("DRBD resource {name} still up after down"))
        } else {
            Ok(())
        }
    }

    pub(super) async fn sectors(&self, minor: u32) -> std::io::Result<u64> {
        let host = self.drbd.host.clone();
        tokio::task::spawn_blocking(move || host.device_sectors(minor))
            .await
            .map_err(std::io::Error::other)?
    }

    /// The entry from the current events2 state.
    async fn current_entry(&self, name: &str, facts: &Facts) -> ReplicaStatus {
        let now = self.tracked(name);
        let fallback = self.sync_fallback(name, now.as_ref()).await;
        let sectors = match &now {
            Some(r) if r.devices.contains_key(&VOLUME) => self.sectors(facts.minor).await.ok(),
            _ => None,
        };
        let mut entry = drbd::entry(&self.node, now.as_ref(), facts, sectors, fallback);
        entry.unreachable_peers = self.peers.reported(name, tokio::time::Instant::now());
        entry
    }

    /// Feeds the connection states of this node's replica to the stuck
    /// connection watch.
    fn observe_peers(&mut self, vol: &Volume, a: &Assignment, res: Option<&Resource>) {
        let name = vol.name_any();
        let entries = vol.status.as_ref().map(|s| s.replicas.as_slice());
        let up = |node: &str| {
            entries
                .unwrap_or_default()
                .iter()
                .any(|e| e.node == node && e.present)
        };
        let lease = |node: &str| match &self.peer_leases {
            None => (true, None),
            Some(m) => m
                .get(node)
                .map_or((false, None), |l| (l.fresh(), l.acquired)),
        };
        let prior = entries
            .unwrap_or_default()
            .iter()
            .find(|e| e.node == self.node)
            .map_or_default(|e| e.unreachable_peers.as_slice());
        let seen = res
            .into_iter()
            .flat_map(|r| &r.connections)
            .filter_map(|(peer, c)| {
                let r = a.replicas.iter().find(|r| &r.node == peer)?;
                let target = drbd::socket(r).ok()?;
                let (fresh, epoch) = lease(peer);
                Some((
                    peer.clone(),
                    crate::peer::Seen {
                        state: c.state.clone(),
                        target,
                        peer_up: up(peer) && fresh,
                        epoch,
                        prior: prior.iter().find(|p| &p.node == peer).cloned(),
                    },
                ))
            })
            .collect();
        self.peers
            .observe(&name, &seen, tokio::time::Instant::now());
    }

    /// Probes the connections stuck past the window, all at once so a
    /// firewall that drops costs one timeout per pass, not one per volume;
    /// then refreshes the writes of the volumes they changed.
    pub(super) async fn probe_peers(&mut self, vols: &[&Volume], writes: &mut Vec<StatusWrite>) {
        if let Ok(t) = self.drbd.tracker.lock() {
            self.peers.retain(|v| t.resource(v).is_some());
        }
        let due = self.peers.due(tokio::time::Instant::now());
        if due.is_empty() {
            return;
        }
        // From the address DRBD uses here, as source-keyed rules see it.
        let from = |volume: &str| {
            let vol = vols.iter().find(|v| v.name_any() == volume)?;
            Some(drbd::socket(self.my_replica(vol)?).ok()?.ip())
        };
        // Boxed: a stream of borrowing closures trips the Send check of
        // the spawned reconcile loop.
        let probes: Vec<futures::future::BoxFuture<'static, std::io::Result<()>>> = due
            .iter()
            .map(|(volume, _, target)| {
                let (host, target, from) = (self.drbd.host.clone(), *target, from(volume));
                Box::pin(
                    async move { host.connect(from, target, crate::peer::PROBE_TIMEOUT).await },
                ) as futures::future::BoxFuture<'static, _>
            })
            .collect();
        let results = futures::future::join_all(probes).await;
        let mut changed = std::collections::BTreeSet::new();
        let now = tokio::time::Instant::now();
        for ((volume, peer, target), r) in due.into_iter().zip(results) {
            let Some(p) = self.peers.record(&volume, &peer, target, &r, now) else {
                continue;
            };
            tracing::warn!(
                volume,
                peer,
                %target,
                result = ?p.result,
                error = p.error.as_deref().unwrap_or_default(),
                "DRBD connection stuck; probed the peer's port"
            );
            changed.insert(volume);
        }
        for name in changed {
            let Some(vol) = vols.iter().find(|v| v.name_any() == name) else {
                continue;
            };
            let Some(facts) = self.facts.get(&name).cloned() else {
                continue;
            };
            writes.retain(|w| !matches!(w, StatusWrite::Volume { name: n, .. } if *n == name));
            let entry = self.current_entry(&name, &facts).await;
            if self.prev_entry(vol).as_ref() != Some(&entry) {
                writes.push(StatusWrite::Volume { name, entry });
            }
        }
    }

    async fn drbd_up(
        &mut self,
        reads: &mut Reads,
        pools: &[&Pool],
        snapshots: &[Arc<Snapshot>],
        mut step: Step<'_>,
    ) -> Option<StatusWrite> {
        let name = step.vol.name_any();
        let prev = step.prev;
        let Some(minor) = step.a.minor else {
            let e = self.error_entry(prev, "assignment has no minor".to_owned());
            return (prev != Some(&e)).then_some(StatusWrite::Volume { name, entry: e });
        };
        step.minor = minor;
        let mut facts = Facts {
            minor,
            diskful: step.mine.role == Role::Diskful,
            allocated_bytes: self
                .facts
                .get(&name)
                .and_then(|f| f.allocated_bytes)
                .or_else(|| prev.and_then(|p| p.allocated_bytes)),
            observed_generation: prev.and_then(|p| p.observed_generation),
            last_error: None,
            restored_from: None,
        };
        match self
            .drbd_apply(reads, pools, snapshots, &step, &mut facts)
            .await
        {
            Ok(true) => facts.observed_generation = step.vol.metadata.generation,
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(volume = name, error = %e, "replicated volume reconcile failed");
                facts.last_error = Some(e);
            }
        }
        let res = self.tracked(&name);
        self.observe_peers(step.vol, step.a, res.as_ref());
        let entry = self.current_entry(&name, &facts).await;
        self.facts.insert(name.clone(), facts);
        (prev != Some(&entry)).then_some(StatusWrite::Volume { name, entry })
    }

    /// The pass for one replica; Ok(false) while a resize waits on peers.
    async fn drbd_apply(
        &mut self,
        reads: &mut Reads,
        pools: &[&Pool],
        snapshots: &[Arc<Snapshot>],
        s: &Step<'_>,
        facts: &mut Facts,
    ) -> Result<bool, String> {
        // Until a pass completes, every error of a rebuild keeps the
        // loss on record, so the next pass rebuilds again (never restores).
        let prev_lost = s.prev_lost();
        let mut rebuilt = false;
        self.drbd_apply_steps(reads, pools, snapshots, s, facts, &mut rebuilt)
            .await
            .map_err(|e| {
                if rebuilt || prev_lost {
                    rebuild_error(&e)
                } else {
                    e
                }
            })
    }

    async fn drbd_apply_steps(
        &mut self,
        reads: &mut Reads,
        pools: &[&Pool],
        snapshots: &[Arc<Snapshot>],
        s: &Step<'_>,
        facts: &mut Facts,
        rebuilt: &mut bool,
    ) -> Result<bool, String> {
        let name = s.vol.name_any();
        let diskful = s.mine.role == Role::Diskful;
        let mut complete = true;
        let source = super::source_snapshot(s.vol, snapshots);
        let backing = if diskful {
            let place = self.place(pools, s.mine.pool.as_deref())?;
            let b = self.ensure_drbd_lv(reads, source, s, &place).await?;
            *rebuilt = b.rebuilt;
            if b.restored {
                self.rebuilt_seen.remove(&name);
            } else if b.rebuilt {
                self.rebuilt_seen.insert(name.clone());
            }
            complete &= b.grown;
            facts.allocated_bytes = Some(b.row.size_bytes);
            if b.fallback {
                // Its status must land first: the entry, without
                // restoredFrom, reaches the initial node before this
                // replica's DRBD disk can show up Inconsistent beside it.
                return Ok(false);
            }
            let chunk = reads.chunk_bytes(&place).or_else(|| {
                pools
                    .iter()
                    .find(|p| p.name_any() == place.pool)
                    .and_then(|p| p.status.as_ref()?.chunk_bytes)
            });
            Some((b, chunk, place))
        } else {
            self.mark_old_copy(reads, pools, s, &name).await?;
            None
        };

        self.write_file(
            s,
            &name,
            backing.as_ref().map(|(b, c, _)| (b.row.path.as_str(), *c)),
        )
        .await?;

        self.remove_departed(s, &name, diskful).await?;
        if let Some((b, ..)) = &backing {
            self.sweep_slots(s, &name, &b.row.path).await;
        }

        let copy = match &backing {
            Some((b, _, place)) => self.restore_copy(reads, source, s, place, &b.row).await?,
            None => None,
        };
        if self.awaiting_own_entry(s, copy.as_ref()).await {
            return Ok(false);
        }
        if let Some((b, _, place)) = &backing
            && let Err(e) = self.ensure_metadata(reads, s, place, b).await
        {
            if b.created {
                // An LV made this pass holds no data; without it the next
                // pass starts over from a clean create.
                tracing::warn!(volume = name, "removing the LV created this pass");
                let removed = self.remove_volume(&place.vg, &b.row).await;
                reads.invalidate(&place.vg);
                if let Err(re) = removed {
                    tracing::warn!(volume = name, error = %re, "LV removal failed");
                }
            }
            return Err(e);
        }
        facts.restored_from = copy
            .as_ref()
            .filter(|c| c.proven())
            .and(s.vol.spec.source.as_ref())
            .map(|src| src.snapshot.clone());

        let mut resolved = false;
        if diskful && let Some(r) = s.res {
            resolved = self.resolve(s, r).await?;
        }

        if diskful && let Some(r) = s.res {
            match self.resize_step(s, r).await? {
                Resize::NotNeeded | Resize::Done => {}
                Resize::Waiting => complete = false,
            }
        }

        match adjust_blocker(s, snapshots, resolved) {
            Some(why) => {
                tracing::debug!(volume = name, why, "adjust held");
                complete = false;
            }
            None => {
                if let Some(held) = self.adjust_if_needed(s, &name).await? {
                    // Only the adjust waits; the rest of the pass runs.
                    tracing::warn!(volume = name, held, "adjust backed off");
                    facts.last_error = Some(held);
                    complete = false;
                }
            }
        }

        if diskful {
            let lost = *rebuilt || s.prev_lost() || self.rebuilt_seen.contains(&name);
            let identical = source.and_then(self.drbd.copies_identical);
            self.first_data(s, &name, lost, copy.as_ref(), identical)
                .await?;
        }
        Ok(complete)
    }

    /// Renders, and installs only a changed file that drbdadm accepts.
    async fn write_file(
        &mut self,
        s: &Step<'_>,
        name: &str,
        backing: Option<(&str, Option<u64>)>,
    ) -> Result<(), String> {
        let inputs = FileInputs {
            node: &self.node,
            host_name: self.drbd.host_name.as_deref().unwrap_or(&self.node),
            volume: name,
            assignment: s.a,
            backing: backing.map(|(p, _)| p),
            chunk_bytes: backing.and_then(|(_, c)| c),
            access_mode: s.vol.spec.access_mode,
        };
        let resource = drbd::resource(&inputs)?;
        let rendered = drbd_config::render(&resource, s.features).map_err(|e| e.to_string())?;
        if !rendered.dropped.is_empty() && self.dropped_logged.insert(name.to_owned()) {
            tracing::warn!(
                volume = name,
                settings = rendered.dropped.join(", "),
                "drbd-utils on this node lack these settings: left out"
            );
        }
        let files = &self.drbd.files;
        if files.installed(name, &rendered.text)? {
            return Ok(());
        }
        let candidate = files.write_candidate(name, &rendered.text)?;
        let installed = files.path(name);
        let check = argv::validate(
            &candidate.to_string_lossy(),
            &installed.to_string_lossy(),
            name,
        );
        if let Err(e) = self.drbd_cmd(&check, DRBD_TIMEOUT).await {
            let _ = std::fs::remove_file(&candidate);
            return Err(format!("drbdadm rejects the new resource file: {e}"));
        }
        tracing::info!(volume = name, "installing resource file");
        self.drbd.files.install(name)
    }

    /// Create, restore, activate or grow the backing LV to the DRBD gross
    /// size rounded to the extent, when [`Step::may_grow`] allows.
    /// A lost LV is rebuilt empty once the volume is initialized: its peers
    /// hold the data, and a restore would bring back older data. Before
    /// that, every diskful replica of a restore restores from its own copy
    /// of the snapshot, a rebuild too: copies proven identical need no
    /// first sync, and an empty copy on the initial node would become the
    /// source.
    async fn ensure_drbd_lv(
        &self,
        reads: &mut Reads,
        source: Option<&Snapshot>,
        s: &Step<'_>,
        place: &Place,
    ) -> Result<Backing, String> {
        let (vol, prev) = (s.vol, s.prev);
        let lv = lvm::names::volume_lv(&vol.name_any());
        let vg = place.vg.as_str();
        let mut rows = reads.lvs(&self.lvm, vg).await?;
        let mut row = find_in_pool(&rows, &lv, &place.thin)?.cloned();
        let extent = reads.vg(&self.lvm, vg).await?.extent_bytes;
        let desired = storage::desired_bytes(gross_bytes(vol), extent);
        let rebuilt = row.is_none() && lost_after_report(prev);
        if let Some(r) = &row
            && r.size_bytes < desired
            && s.restoring()
            && self.drop_cut_short(reads, vg, r).await?
        {
            rows = reads.lvs(&self.lvm, vg).await?;
            row = None;
        }
        let restore = row.is_none() && s.restoring();
        let mut fallback = false;
        if row.is_none() {
            let created = if restore {
                if rebuilt {
                    tracing::warn!(
                        lv,
                        vg,
                        "restoring the lost backing LV again: not initialized yet"
                    );
                }
                let (r, fell_back) = self
                    .restore_or_fall_back(reads, &rows, source, s, place, &lv, desired, extent)
                    .await;
                fallback = fell_back;
                r
            } else if rebuilt {
                tracing::warn!(lv, vg, bytes = desired, "rebuilding lost backing LV");
                self.lvm
                    .create(vg, &place.thin, &lv, desired, &[storage::NEW_TAG])
                    .await
                    .map_err(|e| e.to_string())
            } else {
                tracing::info!(lv, vg, bytes = desired, "creating DRBD backing LV");
                self.lvm
                    .create(vg, &place.thin, &lv, desired, &[storage::NEW_TAG])
                    .await
                    .map_err(|e| e.to_string())
            };
            reads.invalidate(vg);
            // The loss stays on record until a pass completes.
            created.map_err(|e| if rebuilt { rebuild_error(&e) } else { e })?;
            row = reads.find(&self.lvm, vg, &lv, &place.thin).await?;
        }
        let created = row.is_some() && rows.iter().all(|r| r.name != lv);
        if created {
            reads.created.insert(format!("{vg}/{lv}"));
        }
        let row = row.ok_or_else(|| format!("LV {vg}/{lv} missing after create"))?;
        let (row, grown) = self
            .activate_and_grow(reads, s, place, row, desired, created)
            .await?;
        Ok(Backing {
            row,
            grown,
            created,
            rebuilt,
            restored: restore && !fallback,
            fallback,
        })
    }

    /// The LV active and, when [`Step::may_grow`] allows, at least `desired`
    /// bytes; false while a needed growth waits.
    async fn activate_and_grow(
        &self,
        reads: &mut Reads,
        s: &Step<'_>,
        place: &Place,
        r: LvRow,
        desired: u64,
        created: bool,
    ) -> Result<(LvRow, bool), String> {
        let (vg, lv) = (place.vg.as_str(), r.name.as_str());
        let mut may_grow = s.may_grow(created);
        if r.size_bytes < desired && !may_grow && s.initialized() {
            // An old copy, of before an expand: it syncs in full, so its old
            // metadata may end up in the data area.
            let tags = reads.tags(&self.lvm, vg, lv).await?;
            may_grow = tags.iter().any(|t| t == storage::NEW_TAG);
        }
        let may_grow = may_grow && !s.round;
        let mut changed = false;
        if !r.active {
            changed = true;
            self.lvm.activate(vg, lv).await.map_err(|e| e.to_string())?;
        }
        let mut grown = true;
        if r.size_bytes < desired && !may_grow {
            if s.round {
                tracing::info!(lv, "backing LV grows after the snapshot round");
            } else if s.restoring() {
                tracing::info!(lv, "restored LV grows once its disk holds data");
            } else {
                tracing::info!(lv, "backing LV grows once the DRBD disk is attached");
            }
            grown = false;
        } else if r.size_bytes < desired {
            tracing::info!(
                lv,
                from = r.size_bytes,
                to = desired,
                "growing DRBD backing LV"
            );
            changed = true;
            self.lvm
                .extend(vg, lv, desired)
                .await
                .map_err(|e| e.to_string())?;
        }
        let row = if changed {
            reads.invalidate(vg);
            reads
                .find(&self.lvm, vg, lv, &place.thin)
                .await?
                .ok_or_else(|| format!("LV {vg}/{lv} vanished"))?
        } else {
            r
        };
        Ok((row, grown))
    }

    /// Removes a restored LV smaller than the volume that has no metadata
    /// tag yet: a crash came between its lvcreate and its lvextend, or the
    /// volume was made larger since. Growing it instead could leave metadata
    /// written just before the crash in its data area.
    async fn drop_cut_short(
        &self,
        reads: &mut Reads,
        vg: &str,
        row: &LvRow,
    ) -> Result<bool, String> {
        let tags = reads.tags(&self.lvm, vg, &row.name).await?;
        let unfinished = tags.iter().any(|t| t == storage::NEW_TAG)
            && tags.iter().any(|t| storage::is_copy_tag(t));
        if unfinished {
            tracing::warn!(
                lv = row.name,
                vg,
                "restored LV never finished: cutting it again"
            );
            let removed = self.remove_volume(vg, row).await;
            reads.invalidate(vg);
            removed?;
        }
        Ok(unfinished)
    }

    /// Whether this node still cleans its snapshot LV of `snap`. One that
    /// cannot be cleaned is used as it is: the restore then syncs.
    async fn cleaning(&self, reads: &mut Reads, snap: &Snapshot, place: &Place) -> bool {
        let lv = snapshot_lv_name(snap);
        let uid = snap.metadata.uid.clone().unwrap_or_default();
        // Any other trouble with that LV is for the restore itself to name.
        let Ok(tagged) = reads.tagged(&self.lvm, &place.vg, &lv).await else {
            return false;
        };
        if !matches!(
            super::snap_tags(&tagged.tags, &uid),
            super::SnapTags::Own(_)
        ) || storage::tagged_bytes(&tagged.tags, storage::CLEAN_TAG_PREFIX).is_some()
        {
            return false;
        }
        let job = clean::Job {
            uid,
            snapshot: snap.name_any(),
            vg: place.vg.clone(),
            lv,
        };
        self.cleanings.want(job) == clean::Cleaning::Pending
    }

    /// Restores this replica's LV from its copy. A peer that cannot starts
    /// empty and syncs in full from the initial node (true); the initial
    /// node has nothing to sync from, so its error stands.
    #[allow(clippy::too_many_arguments)]
    async fn restore_or_fall_back(
        &self,
        reads: &mut Reads,
        rows: &[LvRow],
        source: Option<&Snapshot>,
        s: &Step<'_>,
        place: &Place,
        lv: &str,
        desired: u64,
        extent: u64,
    ) -> (Result<(), String>, bool) {
        let vg = place.vg.as_str();
        // A discovery cleared the acks; this node's copy is still there and
        // acked again once found.
        if let Some(snap) = source.filter(|s| rebuilding(s)) {
            let e = format!(
                "source snapshot {} is rebuilding its status: waiting for its copies",
                snap.name_any()
            );
            return (Err(e), false);
        }
        let identical = source.and_then(self.drbd.copies_identical);
        // Pending digests may still prove the copies: a peer restores its
        // own, and a full sync overwrites it if the start is not clean.
        let created = if s.initial_node() || identical != Some(false) {
            if let Some(snap) = source
                && find_in_pool(rows, &snapshot_lv_name(snap), &place.thin)
                    .is_ok_and(|r| r.is_some())
                && self.cleaning(reads, snap, place).await
            {
                let e = format!(
                    "this node's copy of snapshot {} is being cleaned: waiting for it",
                    snap.name_any()
                );
                return (Err(e), false);
            }
            self.create_lv(reads, rows, source, place, s.vol, lv, desired)
                .await
        } else {
            Err("the snapshot's copies differ: only the initial node's is used".to_owned())
        };
        match created {
            Err(e) if !s.initial_node() => {
                let why = "cannot restore this node's copy: empty LV, full sync from the initial node";
                if identical == Some(true) {
                    tracing::warn!(lv, vg, error = %e, "{why}");
                } else {
                    tracing::info!(lv, vg, error = %e, "{why}");
                }
                let bytes = storage::desired_bytes(desired.max(smallest_copy(source)), extent);
                let r = self
                    .lvm
                    .create(vg, &place.thin, lv, bytes, &[storage::NEW_TAG])
                    .await
                    .map_err(|e2| format!("restore failed: {e}; the empty LV failed too: {e2}"));
                (r, true)
            }
            r => (
                r.map_err(|e| format!("restore before the volume was initialized: {e}; the volume cannot start without its source")),
                false,
            ),
        }
    }

    /// The peers still unproven on a live read of the Volume, None when the
    /// read failed: the cache may lag behind a peer's committed entry while
    /// its connection already shows, so the clear-bitmap rests on this read,
    /// and a failed one waits.
    async fn live_unready<'a>(
        &self,
        s: &'a Step<'_>,
        r: &Resource,
        proving: Option<&str>,
    ) -> Option<Vec<&'a str>> {
        let name = s.vol.name_any();
        let live = match self.live.get(&name).await {
            Ok(v) if v.metadata.uid == s.vol.metadata.uid => v,
            Ok(_) => {
                tracing::debug!(volume = name, "live read found another Volume: waiting");
                return None;
            }
            Err(e) => {
                tracing::debug!(volume = name, error = %e, "live read failed: waiting");
                return None;
            }
        };
        let entries = live.status.as_ref().map_or(&[][..], |st| &st.replicas);
        Some(unready_peers(s, r, &self.node, proving, entries))
    }

    /// A peer of a restore whose LV is not a proven copy brings its disk up
    /// only once a live read shows its own entry without restoredFrom: an
    /// entry from before the LV was lost must never sit in the API server
    /// while this disk can connect. Until then the step ends, without an
    /// error, and the pass's write carries the entry.
    async fn awaiting_own_entry(&self, s: &Step<'_>, copy: Option<&Copy>) -> bool {
        let Some(c) = copy else { return false };
        if s.initial_node() || c.proven() {
            return false;
        }
        let attached = s
            .res
            .and_then(|r| r.devices.get(&VOLUME))
            .is_some_and(|d| drbd::disk_has_metadata(d.disk.as_deref()));
        if attached {
            return false;
        }
        let name = s.vol.name_any();
        match self.live.get(&name).await {
            Ok(v) if v.metadata.uid == s.vol.metadata.uid => {
                let stale = v
                    .status
                    .iter()
                    .flat_map(|st| &st.replicas)
                    .any(|e| e.node == self.node && e.restored_from.is_some());
                if stale {
                    tracing::debug!(volume = name, "awaiting the entry without restoredFrom");
                }
                stale
            }
            Ok(_) => {
                tracing::debug!(volume = name, "live read found another Volume: waiting");
                true
            }
            Err(e) => {
                tracing::debug!(volume = name, error = %e, "live read failed: awaiting the entry");
                true
            }
        }
    }

    /// What this replica's LV is to a restore not yet initialized, None for
    /// any other volume. Read from LVM each pass, never remembered; a read
    /// error fails the pass, so no first-data decision rests on it.
    async fn restore_copy(
        &self,
        reads: &mut Reads,
        source: Option<&Snapshot>,
        s: &Step<'_>,
        place: &Place,
        row: &LvRow,
    ) -> Result<Option<Copy>, String> {
        if !s.restoring() {
            return Ok(None);
        }
        let mut copy = Copy {
            lv: format!("{}/{}", place.vg, row.name),
            tagged: false,
            clean: false,
        };
        let Some(snap) = source else {
            return Ok(Some(copy));
        };
        let (Some(vol_uid), Some(snap_uid)) =
            (s.vol.metadata.uid.as_deref(), snap.metadata.uid.as_deref())
        else {
            return Ok(Some(copy));
        };
        let tags = reads.tags(&self.lvm, &place.vg, &row.name).await?;
        copy.tagged = tags.contains(&storage::from_tag(vol_uid, snap_uid));
        copy.clean = storage::tagged_bytes(&tags, storage::CLEAN_TAG_PREFIX).is_some();
        Ok(Some(copy))
    }

    /// Ownership comes from the LV's tags only:
    /// - `r-drbd.md.<volume uid>.<node id>` of this replica: ours, kept;
    /// - `r-drbd.new` (set by lvcreate) or created this pass: never held
    ///   data, metadata is (re)created;
    /// - another r-drbd metadata tag: a former placement of this node, or a
    ///   deleted Volume that had the same name; stale, made new first;
    /// - no r-drbd tag: what departure leaves behind, so stale when this node
    ///   has no entry on an initialized volume (its peers hold the data);
    ///   otherwise not provably ours and refused.
    ///
    /// Returns whether metadata was created.
    async fn ensure_metadata(
        &self,
        reads: &mut Reads,
        s: &Step<'_>,
        place: &Place,
        b: &Backing,
    ) -> Result<bool, String> {
        let row = &b.row;
        let attached = s
            .res
            .and_then(|r| r.devices.get(&VOLUME))
            .is_some_and(|d| drbd::disk_has_metadata(d.disk.as_deref()));
        if attached {
            return Ok(false);
        }
        let name = s.vol.name_any();
        let uid = s.vol.metadata.uid.as_deref().ok_or("Volume has no uid")?;
        let own = drbd::md_tag(uid, s.mine.node_id);
        let mut tags = reads.tags(&self.lvm, &place.vg, &row.name).await?;
        let has = |tags: &[String], t: &str| tags.iter().any(|x| x == t);
        if has(&tags, &own) {
            return Ok(false);
        }
        let fresh = b.created || has(&tags, storage::NEW_TAG);
        if !fresh {
            let tagged = tags.iter().any(|t| drbd::is_md_tag(t));
            let departed = s.initialized() && s.prev.is_none();
            if !tagged && !departed {
                return Err(NOT_OURS.to_owned());
            }
            tracing::warn!(volume = name, ?tags, "stale DRBD metadata: recreating");
            // The new tag goes on before the metadata changes, so a crash
            // in between leaves an LV that is plainly fresh.
            let del: Vec<&str> = tags
                .iter()
                .map(String::as_str)
                .filter(|t| drbd::is_md_tag(t) || storage::is_copy_tag(t))
                .collect();
            let r = self
                .lvm
                .change_tags(&place.vg, &row.name, &[storage::NEW_TAG], &del)
                .await;
            reads.tags.remove(&place.vg);
            r.map_err(|e| e.to_string())?;
            tags = vec![storage::NEW_TAG.to_owned()];
        }
        tracing::info!(volume = name, dev = row.path, "creating DRBD metadata");
        self.drbd_cmd(
            &argv::create_md(&name, model::keys::PEER_SLOTS),
            drbd::CREATE_MD_TIMEOUT,
        )
        .await
        .map_err(|e| format!("create-md {name}/{VOLUME}: {e}"))?;
        // Own tag in, the new tag and any other metadata tag out, in one
        // lvchange.
        let del: Vec<&str> = tags
            .iter()
            .map(String::as_str)
            .filter(|t| *t != own && (*t == storage::NEW_TAG || drbd::is_md_tag(t)))
            .collect();
        let r = self
            .lvm
            .change_tags(&place.vg, &row.name, &[&own], &del)
            .await;
        reads.tags.remove(&place.vg);
        r.map_err(|e| e.to_string())?;
        Ok(true)
    }

    /// Makes the first data current, on the initial node of a volume not
    /// yet initialized, while no replica holds data. Once every diskful
    /// peer is connected and Inconsistent the bitmap is cleared and nobody
    /// syncs; after `init_wait` the volume starts with whoever is there,
    /// when DRBD reports quorum, and late peers full-sync.
    ///
    /// A restore counts a peer as ready only when its entry also reports
    /// the source snapshot in restoredFrom: clearing the bitmap beside an
    /// empty disk would declare it in sync. Without that on every peer it
    /// starts after `init_wait` as the sync source. So it does when this
    /// node's copy is not clean: its old metadata lies in the data area. A
    /// node whose LV is not this restore's copy never starts it.
    ///
    /// `identical`: the snapshot's copiesIdentical. Only true clears the
    /// bitmap; false starts as the sync source at once; pending is waited
    /// for up to `digest_wait`, beside the wait for the peers.
    ///
    /// `lost`: this replica was rebuilt. A rebuilt replica may still take
    /// the all-connected path (nobody holds data then), never the timeout
    /// path: a second clear-bitmap beside data made by the first would
    /// leave two unrelated data sets.
    async fn first_data(
        &mut self,
        s: &Step<'_>,
        name: &str,
        lost: bool,
        copy: Option<&Copy>,
        identical: Option<bool>,
    ) -> Result<(), String> {
        if s.initialized() || !s.initial_node() {
            self.init_started.remove(name);
            self.rebuilt_seen.remove(name);
            return Ok(());
        }
        let Some(r) = s.res else {
            // Not up yet: its events must bring the next pass.
            self.init_started.entry(name.to_owned()).or_insert(None);
            return Ok(());
        };
        let local = r.devices.get(&VOLUME).and_then(|d| d.disk.as_deref());
        let peer_data = r.peer_devices.iter().any(|((_, v), p)| {
            *v == VOLUME
                && (holds_data(p.peer_disk.as_deref())
                    || matches!(
                        p.replication.as_deref(),
                        Some("SyncSource" | "SyncTarget" | "PausedSyncS" | "PausedSyncT")
                    ))
        });
        if holds_data(local) || peer_data {
            self.init_started.remove(name);
            return Ok(());
        }
        if local != Some("Inconsistent") {
            // Still attaching: its events must bring the next pass.
            self.init_started.entry(name.to_owned()).or_insert(None);
            return Ok(());
        }
        let source = s.vol.spec.source.as_ref().map(|x| x.snapshot.as_str());
        if let Some(snap) = source
            && !copy.is_some_and(|c| c.tagged)
        {
            // Not this restore's data: starting would publish it as the
            // restore.
            let lv = copy.map_or("this node's LV", |c| c.lv.as_str());
            return Err(format!(
                "LV {lv} is not this restore's copy of snapshot {snap}; delete the claim and restore again"
            ));
        }
        let clean = copy.is_some_and(|c| c.clean);
        // Copies that differ prove nothing: the peers sync from here.
        let proving = source.filter(|_| clean && identical != Some(false));
        let cached = s.vol.status.as_ref().map_or(&[][..], |st| &st.replicas);
        let mut waiting = unready_peers(s, r, &self.node, proving, cached);
        if proving.is_some() && identical == Some(true) && waiting.is_empty() {
            let Some(live) = self.live_unready(s, r, proving).await else {
                return Ok(());
            };
            waiting = live;
        }
        let since = *self
            .init_started
            .entry(name.to_owned())
            .or_insert(None)
            .get_or_insert_with(tokio::time::Instant::now);
        // Copies that differ sync whoever connects: no peer to wait for.
        let differ = source.is_some() && identical == Some(false);
        let peers = if differ { &[][..] } else { &waiting[..] };
        if self.first_data_waits(name, since, proving.is_some() && identical.is_none(), peers) {
            return Ok(());
        }
        if !waiting.is_empty()
            && let Some(why) = timeout_blocker(s, r, lost)
        {
            tracing::warn!(
                volume = name,
                ?waiting,
                why,
                "not starting without these peers"
            );
            return Ok(());
        }
        if source.is_some() && (identical != Some(true) || !clean || !waiting.is_empty()) {
            log_source_start(name, &waiting, clean, identical);
            self.drbd_cmd(&argv::start_as_source(name), DRBD_TIMEOUT)
                .await?;
            self.init_started.remove(name);
            return Ok(());
        }
        if !waiting.is_empty() {
            tracing::warn!(
                volume = name,
                ?waiting,
                "starting without these peers: they will full-sync"
            );
        }
        if source.is_some() {
            tracing::info!(volume = name, "restored copies current without a sync");
        } else {
            tracing::info!(volume = name, "first data current without a sync");
        }
        self.drbd_cmd(&argv::start_without_sync(name), DRBD_TIMEOUT)
            .await?;
        self.init_started.remove(name);
        Ok(())
    }

    /// Pending digests and unready peers each hold the first data within
    /// their bound; both run from `since`, so the wait is the longer one.
    fn first_data_waits(
        &self,
        name: &str,
        since: tokio::time::Instant,
        digests_pending: bool,
        peers: &[&str],
    ) -> bool {
        let waited = since.elapsed();
        if digests_pending && waited < self.drbd.digest_wait {
            tracing::info!(
                volume = name,
                "waiting for the snapshot's digests before the first data"
            );
            return true;
        }
        if !peers.is_empty() && waited < self.drbd.init_wait {
            tracing::info!(
                volume = name,
                waiting = ?peers,
                "waiting for diskful peers before the first data"
            );
            return true;
        }
        false
    }

    /// Connections to peers no longer in the assignment.
    async fn remove_departed(&self, s: &Step<'_>, name: &str, diskful: bool) -> Result<(), String> {
        let Some(r) = s.res else { return Ok(()) };
        for (conn, c) in &r.connections {
            if s.a.replicas.iter().any(|x| &x.node == conn) {
                continue;
            }
            let Some(id) = c.peer_node_id else { continue };
            let peer_diskless = r
                .peer_devices
                .get(&(conn.clone(), VOLUME))
                .is_some_and(|p| {
                    p.peer_client == Some(true) || p.peer_disk.as_deref() == Some("Diskless")
                });
            self.forget_peer(name, conn, id, diskful, peer_diskless)
                .await?;
        }
        Ok(())
    }

    /// Frees bitmap slots of node ids no longer in the assignment, read from
    /// the superblock: a forget-peer that failed, or a peer that left while
    /// this node was down, leaves one behind. Once per spec generation when
    /// clean; a failure is retried on the next pass.
    async fn sweep_slots(&mut self, s: &Step<'_>, name: &str, dev: &str) {
        let attached = s
            .res
            .and_then(|r| r.devices.get(&VOLUME))
            .is_some_and(|d| drbd::disk_has_metadata(d.disk.as_deref()));
        let generation = s.vol.metadata.generation.unwrap_or_default();
        if !attached || self.slots_swept.get(name) == Some(&generation) {
            return;
        }
        let argv = argv::dump_superblock(s.minor, dev);
        let holders = match self.drbd_cmd(&argv, DRBD_TIMEOUT).await {
            Ok(out) => drbd::slot_holders(&out),
            Err(e) => Err(e),
        };
        let stale: Vec<u8> = match holders {
            Ok(h) => h
                .into_iter()
                .filter(|id| *id != s.mine.node_id)
                .filter(|id| !s.a.replicas.iter().any(|x| x.node_id == *id))
                .collect(),
            Err(e) => {
                tracing::warn!(volume = name, error = %e, "reading bitmap slots failed, retried next pass");
                return;
            }
        };
        let mut clean = true;
        for id in stale {
            tracing::info!(
                volume = name,
                id,
                "freeing the bitmap slot of a departed node id"
            );
            if let Err(e) = self
                .drbd_cmd(&argv::forget_peer(name, id), DRBD_TIMEOUT)
                .await
            {
                tracing::warn!(volume = name, id, error = %e, "forget-peer failed, retried next pass");
                clean = false;
            }
        }
        if clean {
            self.slots_swept.insert(name.to_owned(), generation);
        }
    }

    /// del-peer, then forget-peer on a diskful replica to free the slot.
    async fn forget_peer(
        &self,
        name: &str,
        peer: &str,
        id: u8,
        local_diskful: bool,
        peer_diskless: bool,
    ) -> Result<(), String> {
        tracing::info!(volume = name, peer, id, "removing departed peer");
        let del = self
            .drbd_cmd(&argv::del_peer(name, id), DRBD_TIMEOUT)
            .await
            .err();
        if !local_diskful {
            return del.map_or(Ok(()), Err);
        }
        match self
            .drbd_cmd(&argv::forget_peer(name, id), DRBD_TIMEOUT)
            .await
        {
            Ok(_) => Ok(()),
            // A diskless peer never had a slot to free.
            Err(_) if peer_diskless => Ok(()),
            Err(fe) => match del {
                // The connection is gone; the slot sweep frees it later.
                None => {
                    tracing::warn!(volume = name, peer, error = %fe, "forget-peer failed after del-peer");
                    Ok(())
                }
                Some(de) => Err(de),
            },
        }
    }

    /// Only the diskful replica with the lowest node id resizes, once every
    /// diskful peer reports an LV of the new gross size and is connected
    /// with no resync running:
    /// DRBD grows only to what every connected peer can hold, and a peer
    /// away during the resize would have to catch up on the size later.
    async fn resize_step(&self, s: &Step<'_>, r: &Resource) -> Result<Resize, String> {
        if !r.devices.contains_key(&VOLUME) {
            return Ok(Resize::NotNeeded);
        }
        let current = self
            .sectors(s.minor)
            .await
            .map_err(|e| format!("size of {}: {e}", drbd::device_path(s.minor)))?
            * 512;
        if current >= s.vol.spec.size_bytes {
            return Ok(Resize::NotNeeded);
        }
        if s.round {
            return Ok(Resize::Waiting);
        }
        let diskful = || s.a.replicas.iter().filter(|x| x.role == Role::Diskful);
        if diskful().map(|x| x.node_id).min() != Some(s.mine.node_id) {
            return Ok(Resize::NotNeeded);
        }
        let gross = gross_bytes(s.vol);
        let entries = s
            .vol
            .status
            .as_ref()
            .map_or_default(|st| st.replicas.as_slice());
        let peers_ready = diskful().filter(|x| x.node != self.node).all(|x| {
            let grown = entries
                .iter()
                .any(|e| e.node == x.node && e.allocated_bytes.is_some_and(|b| b >= gross));
            let connected = r
                .connections
                .get(&x.node)
                .is_some_and(|c| c.state == "Connected");
            // DRBD refuses a resize during a resync; its end is an events2
            // change, which runs the next pass.
            let in_sync = r
                .peer_devices
                .get(&(x.node.clone(), VOLUME))
                .is_some_and(|p| p.replication.as_deref() == Some("Established"));
            grown && connected && in_sync
        });
        let up_to_date = r
            .devices
            .get(&VOLUME)
            .is_some_and(|d| d.disk.as_deref() == Some("UpToDate"));
        if !peers_ready || !up_to_date {
            return Ok(Resize::Waiting);
        }
        let name = s.vol.name_any();
        tracing::info!(volume = name, from = current, "growing DRBD device");
        self.drbd_cmd(&argv::resize(&name), DRBD_TIMEOUT).await?;
        Ok(Resize::Done)
    }

    /// Acts on each split pair of this node by itself: a loser discards
    /// toward the survivor only, since two losers that both discard refuse
    /// each other for good. Returns true when it changed a connection.
    async fn resolve(&mut self, s: &Step<'_>, r: &Resource) -> Result<bool, String> {
        let name = &s.vol.name_any();
        let survivor = s
            .vol
            .spec
            .resolve
            .as_ref()
            .map(|x| x.survivor.as_str())
            .filter(|n| {
                s.a.replicas
                    .iter()
                    .any(|x| x.node == *n && x.role == Role::Diskful)
            });
        let mut changed = false;
        for peer in split_peers(s.vol, &self.node) {
            // A missing connection is the adjust's work.
            let Some(state) = r.connections.get(peer).map(|c| c.state.as_str()) else {
                continue;
            };
            if state == "Connected" {
                continue;
            }
            let alone = state == "StandAlone";
            if survivor == Some(peer) {
                if alone {
                    self.discard_toward(s, r, peer).await?;
                    changed = true;
                }
                continue;
            }
            // Its discard flag, from a survivor since changed or withdrawn,
            // would still give up this node's data once the peer returns.
            let may_connect =
                survivor.is_some_and(|n| n == self.node || both_follow(s, r, peer, n));
            if alone && !may_connect {
                continue;
            }
            let unflagged = self.unflagged.get(name).is_some_and(|p| p.contains(peer));
            // A Primary never discards, and del-peer under writes is a risk
            // for nothing.
            if !unflagged && !r.is_primary() {
                self.drop_discard_flag(s, name, peer).await?;
                changed = true;
            } else if alone {
                tracing::info!(volume = name, peer, "reconnecting after a split brain");
                self.drbd_cmd(&argv::connect_peer(name, peer), DRBD_TIMEOUT)
                    .await?;
                changed = true;
            }
        }
        Ok(changed)
    }

    async fn discard_toward(
        &mut self,
        s: &Step<'_>,
        r: &Resource,
        survivor: &str,
    ) -> Result<(), String> {
        let name = &s.vol.name_any();
        if r.is_primary() || s.prev.is_some_and(|p| p.in_use) {
            return Err(format!(
                "resolve needs the volume unpublished on {}",
                self.node
            ));
        }
        tracing::warn!(
            volume = name,
            survivor,
            "discarding local data to resolve split brain"
        );
        if let Some(p) = self.unflagged.get_mut(name) {
            p.remove(survivor);
        }
        self.drbd_cmd(&argv::disconnect_peer(name, survivor), DRBD_TIMEOUT)
            .await?;
        self.drbd_cmd(&argv::connect_discard(name, survivor), DRBD_TIMEOUT)
            .await?;
        Ok(())
    }

    /// Connects `peer` anew, without a discard flag a former resolve may
    /// have left on the connection.
    async fn drop_discard_flag(
        &mut self,
        s: &Step<'_>,
        name: &str,
        peer: &str,
    ) -> Result<(), String> {
        let Some(id) =
            s.a.replicas
                .iter()
                .find(|x| x.node == peer)
                .map(|x| x.node_id)
        else {
            return Ok(());
        };
        tracing::info!(volume = name, peer, "new connection without a discard flag");
        self.drbd_cmd(&argv::disconnect_peer(name, peer), DRBD_TIMEOUT)
            .await?;
        self.drbd_cmd(&argv::del_peer(name, id), DRBD_TIMEOUT)
            .await?;
        // At once: until then the peer is missing from the quorum.
        self.drbd_cmd(&argv::adjust(name), DRBD_TIMEOUT).await?;
        self.unflagged
            .entry(name.to_owned())
            .or_default()
            .insert(peer.to_owned());
        Ok(())
    }

    async fn probe_port(&self, mine: &AssignedReplica) -> Result<(), String> {
        let at = drbd::socket(mine)?;
        let (host, ip, port) = (self.drbd.host.clone(), at.ip(), at.port());
        let busy = tokio::task::spawn_blocking(move || host.port_in_use(ip, port))
            .await
            .map_err(|e| e.to_string())?;
        if busy {
            return Err(format!("DRBD port {port} on {ip} is in use"));
        }
        Ok(())
    }

    /// Adjusts only when drbdadm's dry run lists commands: the dry run
    /// compares the file with the kernel's state, so no list of states
    /// is kept here.
    ///
    /// A plan that comes back after a successful adjust does not converge
    /// (a StandAlone after an auth mismatch, a disk failing on attach): it
    /// is retried on a doubling wait from `repeat_backoff` up to
    /// [`REPEAT_MAX`] and reported in lastError meanwhile. A new or empty
    /// plan starts over.
    /// Ok(Some) carries the backoff message of a held adjust.
    async fn adjust_if_needed(
        &mut self,
        s: &Step<'_>,
        name: &str,
    ) -> Result<Option<String>, String> {
        let planned = self
            .drbd_cmd(&argv::adjust_dry_run(name), DRBD_TIMEOUT)
            .await
            .map_err(|e| format!("adjust {name} (dry run): {e}"))?;
        let planned = planned.trim().to_owned();
        if planned.is_empty() {
            self.repeats.remove(name);
            return Ok(None);
        }
        let now = tokio::time::Instant::now();
        let repeat = self
            .repeats
            .get(name)
            .filter(|r| r.plan == planned)
            .cloned();
        if let Some(r) = &repeat
            && now < r.next
        {
            return Ok(Some(format!(
                "adjust {name} does not converge: drbdadm plans the same commands after each adjust ({}); tried {} times",
                planned.lines().next().unwrap_or_default(),
                r.times
            )));
        }
        tracing::info!(volume = name, planned, "adjusting");
        if s.res.is_none() {
            self.probe_port(s.mine).await?;
        }
        let argv = argv::adjust(name);
        let mut retries = self.drbd.adjust_retry.iter();
        loop {
            match run_any(self.lvm.exec(), &argv, DRBD_TIMEOUT).await {
                Ok(o) if o.exit_code == Some(0) => {
                    let times = repeat.map_or(0, |r| r.times + 1);
                    let wait = self
                        .drbd
                        .repeat_backoff
                        .saturating_mul(1 << times.min(10))
                        .min(REPEAT_MAX);
                    self.repeats.insert(
                        name.to_owned(),
                        Repeat {
                            plan: planned,
                            times,
                            next: tokio::time::Instant::now() + wait,
                        },
                    );
                    return Ok(None);
                }
                Ok(o) if o.stderr.contains(RESYNC_BUSY) => match retries.next() {
                    Some(d) => tokio::time::sleep(*d).await,
                    None => return Err(format!("adjust {name}: {}", failure(&argv, &o))),
                },
                Ok(o) => return Err(format!("adjust {name}: {}", failure(&argv, &o))),
                Err(e) => return Err(format!("adjust {name}: {e}")),
            }
        }
    }

    /// `done` only comes with events2 statistics; ask the status command
    /// while syncing without it.
    async fn sync_fallback(&self, name: &str, res: Option<&Resource>) -> Option<u32> {
        if !drbd::derive(res).sync_unknown {
            return None;
        }
        let out = run_ok(self.lvm.exec(), &argv::status_json(name), DRBD_TIMEOUT)
            .await
            .ok()?;
        drbd::json_sync_percent(&out.stdout)
    }

    /// User IO suspend is on for the volume now.
    pub(super) fn suspended(&self, volume: &str) -> bool {
        self.tracked(volume).is_some_and(|r| r.suspended_by_user())
    }

    /// Ends a user IO suspend nobody needs: the Snapshot whose round
    /// suspended it no longer holds it, or this agent's own deadline
    /// passed, whatever the controller says. A round still running then gets a failed ack, best effort;
    /// safety does not rest on it, since every take ends before the
    /// deadline.
    pub(super) async fn freeze(&mut self, vol: &Volume, snaps: &[&Snapshot]) -> Vec<StatusWrite> {
        let name = vol.name_any();
        if vol.spec.replicas < 2 {
            return Vec::new();
        }
        // Leaving or deleted: down resumes first.
        let staying = vol.metadata.deletion_timestamp.is_none() && self.my_replica(vol).is_some();
        let frozen = if self.drbd_available() {
            staying && self.suspended(&name)
        } else {
            // A lost event stream must not outlast the deadline: go by this
            // run's own suspends, a second resume-io does nothing.
            self.freezes.contains_key(&name)
        };
        if !frozen {
            self.freezes.remove(&name);
            return Vec::new();
        }
        let now = tokio::time::Instant::now();
        let freeze = self.freezes.entry(name.clone()).or_insert(super::Freeze {
            since: now,
            round: None,
        });
        let (since, round) = (freeze.since, freeze.round.clone());
        let holding = holding(vol, snaps, round.as_deref());
        let after = model::snapshot::RESUME_AFTER;
        if !holding.is_empty() && now.duration_since(since) < after {
            return Vec::new();
        }
        if holding.is_empty() {
            tracing::info!(
                volume = name,
                "IO suspended without a snapshot round: resuming"
            );
        } else {
            tracing::warn!(
                volume = name,
                "snapshot round still running at this node's deadline: resuming"
            );
        }
        if !self.resume(&name).await {
            return Vec::new();
        }
        let error = format!("IO resumed here {} s after its suspend", after.as_secs());
        holding
            .into_iter()
            .filter(|s| in_round(s))
            .filter_map(|s| {
                let status = s.status.as_ref()?;
                let prev = status.acks.iter().find(|a| a.node == self.node);
                // Its part is done (a copy, or a freeze held past every
                // take window); failing it could strip a Ready holder.
                if prev.is_some_and(|a| a.phase == SnapshotPhase::Taking && a.ok) {
                    return None;
                }
                let ack = super::ack(
                    &self.node,
                    status.phase?,
                    super::Taken::of(prev),
                    Err(error.clone()),
                );
                (prev != Some(&ack)).then(|| StatusWrite::Snapshot {
                    name: s.name_any(),
                    ack,
                })
            })
            .collect()
    }

    /// Resumes IO of `volume`; false when that failed and it stays frozen.
    pub async fn resume(&mut self, volume: &str) -> bool {
        if let Err(e) = self.drbd_cmd(&argv::resume_io(volume), DRBD_TIMEOUT).await {
            tracing::warn!(volume, error = %e, "resume-io failed");
            return false;
        }
        self.freezes.remove(volume);
        true
    }

    /// Volumes whose IO this agent still holds suspended.
    pub fn frozen(&self) -> Vec<String> {
        let mut names: Vec<String> = self.freezes.keys().cloned().collect();
        names.sort();
        names
    }

    /// For an agent about to exit, which no pass follows: resumes every
    /// volume no round needs frozen any more, and returns the rounds to
    /// fail before the others may resume. A copy already acked keeps its
    /// round, so its volume stays frozen until `give_up`.
    ///
    /// By `freezes`, not the tracker: it may not show the last suspend yet.
    pub async fn thaw(
        &mut self,
        volumes: &[Arc<Volume>],
        snapshots: &[Arc<Snapshot>],
        give_up: bool,
    ) -> Vec<RoundToFail> {
        let snaps: Vec<&Snapshot> = snapshots.iter().map(AsRef::as_ref).collect();
        let mut rounds = Vec::new();
        for name in self.frozen() {
            let Some(freeze) = self.freezes.get(&name).cloned() else {
                continue;
            };
            let expired = freeze.since.elapsed() >= model::snapshot::RESUME_AFTER;
            let holding = volumes
                .iter()
                .find(|v| v.name_any() == name)
                .map_or_default(|v| holding(v, &snaps, freeze.round.as_deref()));
            let unfailed: Vec<&Snapshot> = holding
                .into_iter()
                .filter(|s| !(in_round(s) && self.my_ack(s).is_some_and(|a| !a.ok)))
                .collect();
            if expired || unfailed.is_empty() {
                tracing::info!(volume = name, "resuming IO before the agent exits");
                self.resume(&name).await;
                continue;
            }
            let taken = |s: &Snapshot| {
                self.my_ack(s)
                    .is_some_and(|a| a.phase == SnapshotPhase::Taking && a.ok)
            };
            // Without its status a round cannot be failed.
            if !unfailed.iter().all(|s| in_round(s))
                || (!give_up && unfailed.iter().any(|s| taken(s)))
            {
                continue;
            }
            rounds.push(RoundToFail {
                volume: name,
                acks: unfailed
                    .iter()
                    .filter_map(|s| {
                        let ack = super::ack(
                            &self.node,
                            s.status.as_ref()?.phase?,
                            super::Taken::of(self.my_ack(s)),
                            Err(AGENT_STOPPED.to_owned()),
                        );
                        Some((
                            StatusWrite::Snapshot {
                                name: s.name_any(),
                                ack,
                            },
                            s.metadata.resource_version.clone(),
                        ))
                    })
                    .collect(),
            });
        }
        rounds
    }

    fn my_ack<'a>(&self, s: &'a Snapshot) -> Option<&'a SnapshotAck> {
        s.status.as_ref()?.acks.iter().find(|a| a.node == self.node)
    }

    /// The next resume deadline still ahead, for the reconcile loop's timer.
    pub fn next_deadline(&self) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        self.freezes
            .values()
            .map(|f| f.since + model::snapshot::RESUME_AFTER)
            .filter(|d| *d > now)
            .min()
    }

    /// Suspends IO for the round of Snapshot `round`; the take window and
    /// the resume deadline count from here, on this agent's clock.
    pub(super) async fn suspend(
        &mut self,
        volume: &str,
        minor: u32,
        round: &str,
    ) -> Result<(), String> {
        let r = self
            .tracked(volume)
            .ok_or_else(|| format!("DRBD resource {volume} is not up"))?;
        if !r.suspended_by_user() {
            tracing::info!(volume, "suspending IO for a snapshot");
            self.drbd_cmd(&argv::suspend_io(minor), DRBD_TIMEOUT)
                .await?;
        }
        // Set after the suspend and before the ack: the window then never
        // starts before the IO froze, nor after the controller saw the ack.
        self.freezes.insert(
            volume.to_owned(),
            super::Freeze {
                since: tokio::time::Instant::now(),
                round: Some(round.to_owned()),
            },
        );
        if r.is_primary() {
            self.drained(volume).await?;
        }
        Ok(())
    }

    /// A Primary acks its suspend only once nothing it wrote is still on
    /// its way to its disk or a peer.
    async fn drained(&self, volume: &str) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + self.drbd.drain_wait;
        loop {
            let out = self
                .drbd_cmd(&argv::status_stats_json(volume), DRBD_TIMEOUT)
                .await?;
            let Some(busy) = drbd::json_in_flight(&out) else {
                return Ok(());
            };
            if tokio::time::Instant::now() >= deadline {
                return Err(format!("writes still in flight after the suspend: {busy}"));
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Status of the replicated volumes events2 touched since the last call,
    /// from the last pass facts; no host work besides the sysfs size. A
    /// volume whose first data waits on its peers asks for a pass.
    pub async fn refresh(&mut self, volumes: &[Arc<Volume>]) -> Vec<StatusWrite> {
        let dirty = match self.drbd.tracker.lock() {
            Ok(mut t) if t.is_available() => t.take_dirty(),
            _ => return Vec::new(),
        };
        let mut writes = Vec::new();
        for name in dirty {
            if self.init_started.contains_key(&name) {
                self.pass_wanted = true;
            }
            let Some(vol) = volumes.iter().find(|v| v.name_any() == name) else {
                continue;
            };
            let Some(facts) = self.facts.get(&name).cloned() else {
                continue;
            };
            if vol.metadata.deletion_timestamp.is_some() {
                continue;
            }
            if let Some(a) = &vol.spec.assignment {
                let res = self.tracked(&name);
                self.observe_peers(vol, a, res.as_ref());
            }
            let prev = self.prev_entry(vol);
            let entry = self.current_entry(&name, &facts).await;
            if prev.as_ref() != Some(&entry) {
                writes.push(StatusWrite::Volume { name, entry });
            }
        }
        writes
    }

    /// Whether a refresh saw a change a pass must act on; clears the flag.
    pub fn take_pass_wanted(&mut self) -> bool {
        std::mem::take(&mut self.pass_wanted)
    }
}

/// The inputs of one replica's pass.
struct Step<'a> {
    vol: &'a Volume,
    a: &'a Assignment,
    mine: &'a AssignedReplica,
    features: Features,
    minor: u32,
    res: Option<&'a Resource>,
    prev: Option<&'a ReplicaStatus>,
    /// A snapshot round of this volume runs: no growth, the copies of one
    /// round must have their metadata at the same place.
    round: bool,
}

impl Step<'_> {
    /// The previous pass left this replica's loss on record.
    fn prev_lost(&self) -> bool {
        self.prev
            .and_then(|p| p.last_error.as_deref())
            .is_some_and(is_lost)
    }

    /// A restore that has not made its first data yet.
    fn restoring(&self) -> bool {
        self.vol.restoring().is_some()
    }

    fn initialized(&self) -> bool {
        self.vol
            .status
            .as_ref()
            .is_some_and(|st| st.initialized_at.is_some())
    }

    /// Another diskful replica is UpToDate, as last reported.
    fn peer_has_data(&self) -> bool {
        let entries = self
            .vol
            .status
            .as_ref()
            .map_or_default(|st| st.replicas.as_slice());
        self.a
            .replicas
            .iter()
            .filter(|p| p.role == Role::Diskful && p.node != self.mine.node)
            .any(|p| {
                entries
                    .iter()
                    .any(|e| e.node == p.node && e.disk_state.as_deref() == Some("UpToDate"))
            })
    }

    /// Growth moves the end of the device where internal metadata lives, so
    /// an existing LV grows only under an attached disk (DRBD relocates its
    /// metadata online) or right after this pass created it. A restore made
    /// larger before its first data waits for that data: the old metadata
    /// would end up in the data area of a copy that counts as proven.
    fn may_grow(&self, created: bool) -> bool {
        let disk = self
            .res
            .and_then(|r| r.devices.get(&VOLUME))
            .and_then(|d| d.disk.as_deref());
        created || holds_data(disk) || (!self.restoring() && disk == Some("Inconsistent"))
    }

    fn initial_node(&self) -> bool {
        self.a.initial_up_to_date_node.as_deref() == Some(self.mine.node.as_str())
    }
}

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SourceStart {
    CopiesDiffer,
    DigestsPending,
    NotAllUsable,
}

fn source_start_cause(waiting: &[&str], clean: bool, identical: Option<bool>) -> SourceStart {
    // Differing copies start at once by design: a peer not joined yet
    // syncs whenever it connects.
    if clean && identical == Some(false) {
        SourceStart::CopiesDiffer
    } else if clean && waiting.is_empty() {
        SourceStart::DigestsPending
    } else {
        SourceStart::NotAllUsable
    }
}

/// Differing copies are a known cause; digests still pending past their
/// bound, a lost peer or a copy not clean deserve a warning.
fn log_source_start(name: &str, waiting: &[&str], clean: bool, identical: Option<bool>) {
    let why = "source here, others full-sync";
    match source_start_cause(waiting, clean, identical) {
        SourceStart::CopiesDiffer => {
            tracing::info!(volume = name, ?waiting, "snapshot copies differ: {why}");
        }
        SourceStart::DigestsPending => {
            tracing::warn!(volume = name, "snapshot digests still pending: {why}");
        }
        SourceStart::NotAllUsable => {
            tracing::warn!(
                volume = name,
                ?waiting,
                clean,
                "copies not all usable: {why}"
            );
        }
    }
}

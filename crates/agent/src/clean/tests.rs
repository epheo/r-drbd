use lvm::cmd;

use super::*;
use crate::exec::scripted::{ScriptedExec, ok};
use crate::storage::fixtures::{St, expect_lvs, fail, lv_row, tags_out};

const VG: &str = "vg1";
const LV: &str = "pvc-1+snap-1";
const MIB: u64 = 1 << 20;
const L0: u64 = 260 * MIB;
const SIZE: u64 = 256 * MIB;
const SNAP: &str = "r-drbd.snap.uid-1.268435456.2";
/// Data up to 259 MiB, then 1 MiB of metadata.
const DUMP: &str = "# md_size_sect 2048\nla-size-sect 530432;\n";
const END: u64 = 259 * MIB;

fn job() -> Job {
    Job {
        uid: "uid-1".into(),
        snapshot: "snap-1".into(),
        vg: VG.into(),
        lv: LV.into(),
    }
}

fn find(x: &ScriptedExec, tags: &[&str]) {
    expect_lvs(x, &[lv_row(LV, L0 / 1024, St::Inactive)]);
    x.expect(cmd::lv_tags(VG), ok(&tags_out(&[(LV, tags)])));
}

fn read_superblock(x: &ScriptedExec, dump: &str) {
    x.expect(cmd::deactivate(VG, LV), ok(""));
    x.expect(cmd::activate_snapshot(VG, LV), ok(""));
    x.expect(argv::dump_md("/dev/vg1/pvc-1+snap-1"), ok(dump));
}

fn closed(x: &ScriptedExec) {
    x.expect(cmd::deactivate(VG, LV), ok(""));
    x.expect(cmd::set_writable(VG, LV, false), ok(""));
}

fn zeroing(x: &ScriptedExec) {
    x.expect(cmd::set_writable(VG, LV, true), ok(""));
    x.expect(cmd::activate_snapshot(VG, LV), ok(""));
}

const CLEANING: &str = "r-drbd.cleaning.271581184";
const CLEAN: &str = "r-drbd.clean.271581184";

/// Exactly the range past the data, on the snapshot LV.
#[allow(clippy::unnecessary_wraps)]
fn checked_zero(dev: &str, from: u64, to: u64) -> std::io::Result<()> {
    assert_eq!((dev, from, to), ("/dev/vg1/pvc-1+snap-1", END, L0));
    Ok(())
}

fn no_zero(_: &str, _: u64, _: u64) -> std::io::Result<()> {
    panic!("nothing may be written")
}

async fn clean(x: &Arc<ScriptedExec>, zero: Zero) -> Result<(), String> {
    let r = LvCleaner::new(x.clone(), zero).clean(&job()).await;
    x.assert_done();
    r
}

#[tokio::test]
async fn the_end_is_recorded_before_the_write_and_clean_after_it() {
    let x = Arc::new(ScriptedExec::new());
    find(&x, &[SNAP]);
    read_superblock(&x, DUMP);
    x.expect(cmd::deactivate(VG, LV), ok(""));
    x.expect(cmd::change_tags(VG, LV, &[CLEANING], &[]), ok(""));
    zeroing(&x);
    closed(&x);
    x.expect(cmd::change_tags(VG, LV, &[CLEAN], &[CLEANING]), ok(""));
    clean(&x, checked_zero).await.unwrap();
}

/// The superblock may be gone already: the recorded end counts.
#[tokio::test]
async fn a_run_cut_short_goes_on_from_its_tag() {
    let x = Arc::new(ScriptedExec::new());
    find(&x, &[SNAP, CLEANING]);
    x.expect(cmd::deactivate(VG, LV), ok(""));
    zeroing(&x);
    closed(&x);
    x.expect(cmd::change_tags(VG, LV, &[CLEAN], &[CLEANING]), ok(""));
    clean(&x, checked_zero).await.unwrap();
}

#[tokio::test]
async fn a_clean_lv_is_never_written_again() {
    let x = Arc::new(ScriptedExec::new());
    find(&x, &[SNAP, CLEAN]);
    clean(&x, no_zero).await.unwrap();
}

#[tokio::test]
async fn another_snapshots_lv_is_never_written() {
    for tags in [&["r-drbd.snap.uid-2.268435456.2"][..], &[]] {
        let x = Arc::new(ScriptedExec::new());
        find(&x, tags);
        let e = clean(&x, no_zero).await.unwrap_err();
        assert!(e.contains("not its copy"), "{e}");
    }
}

#[tokio::test]
async fn a_superblock_that_cannot_bound_the_data_stops_it() {
    for (dump, why) in [
        // One sector short of the snapshot's size.
        (
            "# md_size_sect 2048\nla-size-sect 524287;\n",
            "before the snapshot's",
        ),
        // Data and metadata one sector past the LV.
        (
            "# md_size_sect 2048\nla-size-sect 530433;\n",
            "on an LV of 272629760",
        ),
        ("# md_size_sect 2048\nla-size-sect 0;\n", "never attached"),
        ("", "no la-size-sect"),
    ] {
        let x = Arc::new(ScriptedExec::new());
        find(&x, &[SNAP]);
        read_superblock(&x, dump);
        closed(&x);
        let e = clean(&x, no_zero).await.unwrap_err();
        assert!(e.contains(why), "{e}");
    }
}

/// A tag nobody wrote like this must not send the zeroes into the data.
#[tokio::test]
async fn a_recorded_end_outside_the_lv_stops_it() {
    for end in [SIZE - 512, L0, L0 + 512] {
        let x = Arc::new(ScriptedExec::new());
        find(&x, &[SNAP, &storage::bytes_tag(CLEANING_TAG_PREFIX, end)]);
        x.expect(cmd::deactivate(VG, LV), ok(""));
        closed(&x);
        let e = clean(&x, no_zero).await.unwrap_err();
        assert!(e.contains("outside"), "{e}");
    }
}

/// No clean tag after a failed write, and the LV read-only again.
#[tokio::test]
async fn a_failed_write_leaves_the_lv_unclean() {
    let x = Arc::new(ScriptedExec::new());
    find(&x, &[SNAP, CLEANING]);
    x.expect(cmd::deactivate(VG, LV), ok(""));
    zeroing(&x);
    closed(&x);
    let e = clean(&x, |_, _, _| Err(std::io::Error::other("EIO")))
        .await
        .unwrap_err();
    assert!(e.contains("EIO"), "{e}");
}

/// Without its end on record the superblock must survive.
#[tokio::test]
async fn an_end_that_cannot_be_recorded_stops_it() {
    let x = Arc::new(ScriptedExec::new());
    find(&x, &[SNAP]);
    read_superblock(&x, DUMP);
    x.expect(cmd::deactivate(VG, LV), ok(""));
    x.expect(cmd::change_tags(VG, LV, &[CLEANING], &[]), fail("no"));
    closed(&x);
    clean(&x, no_zero).await.unwrap_err();
}

#[derive(Debug, Default)]
struct Fake {
    calls: Mutex<Vec<String>>,
    fail: bool,
}

#[async_trait::async_trait]
impl Cleaner for Fake {
    async fn clean(&self, job: &Job) -> Result<(), String> {
        self.calls.lock().unwrap().push(job.uid.clone());
        if self.fail { Err("no".into()) } else { Ok(()) }
    }
}

async fn settle(c: &Cleanings) {
    for _ in 0..100 {
        if !c.state.lock().unwrap().running {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("still running");
}

fn of(uid: &str) -> Job {
    Job {
        uid: uid.into(),
        ..job()
    }
}

#[tokio::test]
async fn one_cleaning_at_a_time_and_its_end_wakes_a_pass() {
    let fake = Arc::new(Fake::default());
    let wake = Arc::new(Trigger::default());
    let c = Cleanings::new(fake.clone(), Some(wake.clone()));
    assert_eq!(c.want(of("a")), Cleaning::Pending);
    assert_eq!(c.want(of("b")), Cleaning::Pending);
    settle(&c).await;
    assert_eq!(*fake.calls.lock().unwrap(), ["a"]);
    tokio::time::timeout(Duration::from_secs(1), wake.changed())
        .await
        .expect("a pass");
    assert_eq!(c.want(of("b")), Cleaning::Pending);
    settle(&c).await;
    assert_eq!(*fake.calls.lock().unwrap(), ["a", "b"]);
}

#[tokio::test(start_paused = true)]
async fn a_failed_cleaning_says_so_until_its_retry() {
    let fake = Arc::new(Fake {
        fail: true,
        ..Fake::default()
    });
    let c = Cleanings::new(fake.clone(), None);
    assert_eq!(c.want(of("a")), Cleaning::Pending);
    settle(&c).await;
    assert_eq!(c.want(of("a")), Cleaning::Failed("no".into()));
    // Another snapshot's failure holds nobody back.
    assert_eq!(c.want(of("b")), Cleaning::Pending);
    settle(&c).await;
    tokio::time::advance(RETRY).await;
    assert_eq!(c.want(of("a")), Cleaning::Pending);
    settle(&c).await;
    assert_eq!(*fake.calls.lock().unwrap(), ["a", "b", "a"]);
}

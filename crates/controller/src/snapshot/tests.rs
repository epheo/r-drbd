use super::round::go;
use super::*;
use SnapshotPhase as P;
use model::{AssignedReplica, ReplicaStatus, VolumePhase, VolumeStatus};

const GI: u64 = 1 << 30;

fn ack(node: &str, phase: P, ok: bool) -> SnapshotAck {
    SnapshotAck {
        taken_pool: (phase == P::Taking).then(|| format!("p-{node}")),
        ok,
        error: (!ok).then(|| "boom".into()),
        ..SnapshotAck::new(node, phase)
    }
}

#[test]
fn a_lost_phase_write_is_retried_while_io_is_frozen() {
    let bound = Some(Duration::from_secs(120));
    assert_eq!(after_write(true, P::Suspending, bound), bound);
    assert_eq!(after_write(false, P::Suspending, bound), Some(FROZEN_RETRY));
    assert_eq!(after_write(false, P::Taking, None), Some(FROZEN_RETRY));
    // Nothing is frozen yet: the resync is soon enough.
    assert_eq!(after_write(false, P::Pending, bound), bound);
}

fn replica(node: &str, role: Role) -> AssignedReplica {
    AssignedReplica {
        node: node.into(),
        pool: (role == Role::Diskful).then(|| format!("p-{node}")),
        node_id: 0,
        port: None,
        address: None,
        role,
    }
}

/// n1, n2 diskful, n3 tiebreaker; `extra` appended.
fn assignment(extra: &[(&str, Role)]) -> Assignment {
    let mut replicas = vec![
        replica("n1", Role::Diskful),
        replica("n2", Role::Diskful),
        replica("n3", Role::Tiebreaker),
    ];
    replicas.extend(extra.iter().map(|(n, r)| replica(n, *r)));
    Assignment {
        replicas,
        minor: Some(1000),
        secret: None,
        initial_up_to_date_node: Some("n1".into()),
    }
}

/// The entry an agent writes for a healthy replica at generation 3.
fn entry(node: &str, disk: &str, peers: &[&str]) -> ReplicaStatus {
    ReplicaStatus {
        node: node.into(),
        present: true,
        disk_state: Some(disk.into()),
        peers: peers
            .iter()
            .map(|p| ((*p).to_owned(), "Connected".to_owned()))
            .collect(),
        observed_generation: Some(3),
        ..ReplicaStatus::default()
    }
}

/// A Ready replicated volume of 1 GiB, in sync everywhere.
fn volume() -> Volume {
    let mut v = Volume::new(
        "pvc-1",
        model::VolumeSpec {
            size_bytes: GI,
            replicas: 2,
            tier: "test".into(),
            pool: None,
            node: None,
            access_mode: model::AccessMode::default(),
            attachments: vec![],
            evict: vec![],
            source: None,
            resolve: None,
            assignment: None,
        },
    );
    v.metadata.generation = Some(3);
    v.status = Some(VolumeStatus {
        phase: VolumePhase::Ready,
        usable_bytes: Some(GI + 4096),
        replicas: vec![
            entry("n1", "UpToDate", &["n2"]),
            entry("n2", "UpToDate", &["n1"]),
            entry("n3", "Diskless", &["n1", "n2"]),
        ],
        ..VolumeStatus::default()
    });
    v
}

struct Case {
    phase: P,
    replicated: bool,
    volume: Volume,
    assignment: Assignment,
    acks: Vec<SnapshotAck>,
    stale: Vec<String>,
    full_pools: Vec<String>,
    other: Option<&'static str>,
    backoff: Option<(u32, Duration)>,
    phase_for: Duration,
}

impl Case {
    fn new(phase: P, acks: &[SnapshotAck]) -> Self {
        Self {
            phase,
            replicated: true,
            volume: volume(),
            assignment: assignment(&[]),
            acks: acks.to_vec(),
            stale: vec![],
            full_pools: vec![],
            other: None,
            backoff: None,
            phase_for: Duration::ZERO,
        }
    }

    fn local(phase: P, acks: &[SnapshotAck]) -> Self {
        let mut c = Self::new(phase, acks);
        c.replicated = false;
        c.assignment.replicas.truncate(1);
        c
    }

    fn next(&self) -> Step {
        next(&Round {
            phase: self.phase,
            replicated: self.replicated,
            volume: &self.volume,
            assignment: &self.assignment,
            acks: &self.acks,
            stale: &self.stale,
            full_pools: &self.full_pools,
            other_round: self.other,
            backoff: self.backoff,
            phase_for: Some(self.phase_for),
            take_timeout: model::snapshot::TAKE_BOUND,
            suspend_timeout: model::snapshot::SUSPEND_BOUND,
        })
    }

    fn status(&mut self) -> &mut VolumeStatus {
        self.volume.status.as_mut().unwrap()
    }
}

fn held(step: &Step, needle: &str) {
    let Step::Hold(why) = step else {
        panic!("expected Hold with {needle}, got {step:?}");
    };
    assert!(why.contains(needle), "{why}");
}

fn failed_with(step: &Step, needle: &str) {
    let Step::Go {
        phase: P::Failed,
        error: Some(e),
        ..
    } = step
    else {
        panic!("expected Failed with {needle}, got {step:?}");
    };
    assert!(e.contains(needle), "{e}");
}

#[test]
fn a_healthy_volume_starts() {
    assert_eq!(Case::new(P::Pending, &[]).next(), go(P::Suspending, None));
    assert_eq!(Case::local(P::Pending, &[]).next(), go(P::Taking, None));
}

#[test]
fn every_start_condition_holds_pending() {
    type Edit = fn(&mut Case);
    let cases: &[(&str, Edit, &str)] = &[
        (
            "not ready",
            |c| c.status().phase = VolumePhase::Degraded,
            "not Ready",
        ),
        ("other round", |c| c.other = Some("s0"), "snapshot s0"),
        (
            "failed rounds",
            |c| c.backoff = Some((2, Duration::from_secs(60))),
            "2 failed round(s) in a row: the next waits 60 s",
        ),
        (
            "stale agent",
            |c| c.stale = vec!["n3".into()],
            "agent not reachable on n3",
        ),
        (
            "not up to date",
            |c| c.status().replicas[1].disk_state = Some("Outdated".into()),
            "n2 is Outdated",
        ),
        (
            "no entry",
            |c| {
                c.status().replicas.remove(1);
            },
            "n2 is unknown",
        ),
        (
            "diskful peer cut",
            |c| {
                c.status().replicas[1]
                    .peers
                    .insert("n1".into(), "Connecting".into());
            },
            "n2 to n1 is Connecting",
        ),
        (
            "attached writer cut",
            |c| {
                c.assignment = assignment(&[("n4", Role::Diskless)]);
                c.status().replicas.push(entry("n4", "Diskless", &["n1"]));
            },
            "n4 to n2 is unknown",
        ),
        (
            "spec not applied",
            |c| c.volume.metadata.generation = Some(4),
            "has not applied",
        ),
        (
            "resize in flight",
            |c| c.volume.spec.size_bytes = 2 * GI,
            "resize",
        ),
    ];
    let mut local = Case::local(P::Pending, &[]);
    local.full_pools = vec!["Pool p1".into()];
    assert!(matches!(local.next(), Step::Hold(why) if why.contains("used in Pool p1")));
    let two_primaries: Edit = |c| {
        c.status().replicas[0].in_use = true;
        c.status().replicas[1].in_use = true;
    };
    let cases = &[
        cases,
        &[(
            "two primaries",
            two_primaries,
            "more than one Primary (n1, n2)",
        )],
    ]
    .concat();
    for (what, edit, needle) in cases {
        let mut c = Case::new(P::Pending, &[]);
        edit(&mut c);
        let step = c.next();
        assert!(matches!(step, Step::Hold(_)), "{what}: {step:?}");
        held(&step, needle);
    }
    // One Primary is the common case.
    let mut c = Case::new(P::Pending, &[]);
    c.status().replicas[0].in_use = true;
    assert_eq!(c.next(), go(P::Suspending, None));
    // A cut tiebreaker writes nothing: no hold.
    let mut c = Case::new(P::Pending, &[]);
    c.status().replicas[2].peers.clear();
    assert_eq!(c.next(), go(P::Suspending, None));
    // A local volume needs no agent or peer condition, only no other round.
    let mut c = Case::local(P::Pending, &[]);
    c.stale = vec!["n1".into()];
    c.volume.metadata.generation = Some(4);
    assert_eq!(c.next(), go(P::Taking, None));
    c.other = Some("s0");
    held(&c.next(), "snapshot s0");
    c.other = None;
    c.backoff = Some((1, BACKOFF_FIRST));
    held(&c.next(), "the next waits 30 s");
}

#[test]
fn a_failed_snapshot_goes_an_hour_after_it_failed() {
    let since = Time(Timestamp::from_second(1_000_000).unwrap());
    let at = |secs: i64| Timestamp::from_second(1_000_000 + secs).unwrap();
    assert_eq!(failed_left(&since, at(0)), FAILED_KEPT);
    assert_eq!(failed_left(&since, at(3599)), Duration::from_secs(1));
    assert_eq!(failed_left(&since, at(3600)), Duration::ZERO);
    assert_eq!(failed_left(&since, at(-5)), FAILED_KEPT, "a clock behind");
}

#[test]
fn the_wait_after_failed_rounds_doubles_up_to_its_cap() {
    let s = Duration::from_secs;
    let waits: Vec<u64> = (1..=8)
        .map(|count| {
            let f = Failures {
                at: Instant::now(),
                count,
                silent: vec![],
            };
            f.backoff(BACKOFF_FIRST).as_secs()
        })
        .collect();
    assert_eq!(waits, [30, 60, 120, 240, 480, 600, 600, 600]);
    let many = Failures {
        at: Instant::now(),
        count: u32::MAX,
        silent: vec![],
    };
    assert_eq!(many.backoff(BACKOFF_FIRST), BACKOFF_MAX);
    assert_eq!(many.backoff(s(0)), s(0), "no wait configured");
}

#[test]
fn a_silent_node_answers_again_only_after_a_later_renewal() {
    let at = Instant::now();
    let f = Failures {
        at,
        count: 1,
        silent: vec!["n3".into()],
    };
    let before = at.checked_sub(Duration::from_secs(5));
    assert!(f.awaits_renewal("n3", None));
    assert!(f.awaits_renewal("n3", before), "renewed before the failure");
    assert!(f.awaits_renewal("n3", Some(at)));
    assert!(!f.awaits_renewal("n3", Some(at + Duration::from_millis(1))));
    assert!(!f.awaits_renewal("n1", None), "it acked");
}

fn silent_of(step: &Step) -> Vec<&str> {
    let Step::Go { silent, .. } = step else {
        panic!("expected Go, got {step:?}");
    };
    silent.iter().map(String::as_str).collect()
}

#[test]
fn every_listed_replica_suspends() {
    let two = [
        ack("n1", P::Suspending, true),
        ack("n2", P::Suspending, true),
    ];
    assert_eq!(
        Case::new(P::Suspending, &two).next(),
        Step::Stay,
        "n3 missing"
    );
    let all = [
        ack("n1", P::Suspending, true),
        ack("n2", P::Suspending, true),
        ack("n3", P::Suspending, true),
    ];
    assert_eq!(Case::new(P::Suspending, &all).next(), go(P::Taking, None));
    // An attachment added during Suspending is waited for too.
    let mut c = Case::new(P::Suspending, &all);
    c.assignment = assignment(&[("n4", Role::Diskless)]);
    assert_eq!(c.next(), Step::Stay);
    let bad = [
        ack("n1", P::Suspending, true),
        ack("n2", P::Suspending, false),
    ];
    failed_with(&Case::new(P::Suspending, &bad).next(), "n2: boom");
    // UpToDate gate on the way to Taking.
    let mut c = Case::new(P::Suspending, &all);
    c.status().replicas[1].disk_state = Some("Inconsistent".into());
    failed_with(&c.next(), "not UpToDate on n2");
}

#[test]
fn the_suspend_bound_wins_over_late_acks() {
    let all = [
        ack("n1", P::Suspending, true),
        ack("n2", P::Suspending, true),
        ack("n3", P::Suspending, true),
    ];
    let mut c = Case::new(P::Suspending, &all);
    c.phase_for = model::snapshot::SUSPEND_BOUND.saturating_sub(Duration::from_secs(1));
    assert_eq!(c.next(), go(P::Taking, None));
    c.phase_for = model::snapshot::SUSPEND_BOUND;
    failed_with(&c.next(), "after its 30 s bound");
    assert_eq!(silent_of(&c.next()), Vec::<&str>::new(), "all acked");
    let mut c = Case::new(P::Suspending, &all[..2]);
    c.phase_for = model::snapshot::SUSPEND_BOUND;
    let step = c.next();
    failed_with(&step, "by n3");
    assert_eq!(silent_of(&step), ["n3"]);
    // A failed ack is an answer: the round fails at once, nobody silent.
    let bad = [
        ack("n1", P::Suspending, true),
        ack("n2", P::Suspending, false),
    ];
    assert_eq!(
        silent_of(&Case::new(P::Suspending, &bad).next()),
        Vec::<&str>::new()
    );
    let Step::Go { error: Some(e), .. } = step else {
        unreachable!()
    };
    assert!(!e.contains("n1"), "{e}");
}

/// A diskless or tiebreaker Taking ack: IO still suspended there.
fn frozen(node: &str) -> SnapshotAck {
    let mut a = ack(node, P::Taking, true);
    a.taken_pool = None;
    a
}

#[test]
fn taking_needs_every_listed_replica() {
    let sus = |n: &str| ack(n, P::Suspending, true);
    let c = Case::new(P::Taking, &[sus("n1"), sus("n2"), sus("n3")]);
    assert_eq!(c.next(), Step::Stay);
    let mut no_pool = ack("n2", P::Taking, true);
    no_pool.taken_pool = None;
    let c = Case::new(
        P::Taking,
        &[ack("n1", P::Taking, true), no_pool, frozen("n3")],
    );
    assert_eq!(c.next(), Step::Stay, "a diskful ack without its copy");
    let copies = [
        ack("n1", P::Taking, true),
        ack("n2", P::Taking, true),
        sus("n3"),
    ];
    assert_eq!(
        Case::new(P::Taking, &copies).next(),
        Step::Stay,
        "the tiebreaker has not confirmed its freeze"
    );
    let done = [
        ack("n1", P::Taking, true),
        ack("n2", P::Taking, true),
        frozen("n3"),
    ];
    assert_eq!(Case::new(P::Taking, &done).next(), go(P::Ready, None));
    // All acked after the bound: each agent acked within its own window.
    let mut c = Case::new(P::Taking, &done);
    c.phase_for = model::snapshot::TAKE_BOUND * 2;
    assert_eq!(c.next(), go(P::Ready, None));
    // An attachment added mid round must confirm a freeze it never had.
    let mut c = Case::new(P::Taking, &done);
    c.assignment = assignment(&[("n4", Role::Diskless)]);
    assert_eq!(c.next(), Step::Stay);
    c.phase_for = model::snapshot::TAKE_BOUND;
    failed_with(&c.next(), "within 120 s by n4");
    assert_eq!(silent_of(&c.next()), ["n4"]);
    let bad = [
        ack("n1", P::Taking, true),
        ack("n2", P::Taking, false),
        frozen("n3"),
    ];
    failed_with(&Case::new(P::Taking, &bad).next(), "n2: boom");
}

#[test]
fn taking_fails_on_a_replica_not_suspended() {
    // Resumed on its own deadline, or found IO live again.
    for late in [ack("n3", P::Taking, false), ack("n3", P::Suspending, false)] {
        let acks = [ack("n1", P::Taking, true), ack("n2", P::Taking, true), late];
        failed_with(&Case::new(P::Taking, &acks).next(), "n3: boom");
    }
}

#[test]
fn unknown_phases_run_no_round_and_never_count() {
    // A Snapshot in a phase another version wrote: no step at all.
    let old = |n: &str| ack(n, P::Unknown, true);
    let c = Case::new(P::Unknown, &[old("n1"), old("n2"), old("n3")]);
    assert_eq!(c.next(), Step::Stay);
    // An ack in an unknown phase counts toward nothing, even ok.
    let c = Case::new(P::Suspending, &[old("n1"), old("n2"), old("n3")]);
    assert_eq!(c.next(), Step::Stay);
    let mut c = Case::new(
        P::Taking,
        &[
            ack("n1", P::Taking, true),
            ack("n2", P::Taking, true),
            old("n3"),
        ],
    );
    assert_eq!(c.next(), Step::Stay);
    c.phase_for = model::snapshot::TAKE_BOUND;
    failed_with(&c.next(), "within");
}

#[test]
fn local_rounds() {
    assert_eq!(Case::local(P::Taking, &[]).next(), Step::Stay);
    let acks = [ack("n1", P::Taking, true)];
    assert_eq!(Case::local(P::Taking, &acks).next(), go(P::Ready, None));
    let acks = [ack("n1", P::Taking, false)];
    failed_with(&Case::local(P::Taking, &acks).next(), "n1: boom");
    let mut c = Case::local(P::Taking, &[]);
    c.phase_for = model::snapshot::TAKE_BOUND;
    failed_with(&c.next(), "within");
}

#[test]
fn a_snapshot_without_its_volume() {
    let mut v = volume();
    let s = Duration::from_secs;
    assert_eq!(
        without_volume(P::Pending, "v", None, s(1)),
        (
            P::Pending,
            "volume v not found".into(),
            Some(VOLUME_GRACE.saturating_sub(s(1)))
        )
    );
    assert_eq!(
        without_volume(P::Pending, "v", None, VOLUME_GRACE).0,
        P::Failed
    );
    assert_eq!(without_volume(P::Taking, "v", None, s(1)).0, P::Failed);
    assert_eq!(
        without_volume(P::Pending, "v", Some(&v), s(1)).0,
        P::Pending
    );
    assert_eq!(without_volume(P::Taking, "v", Some(&v), s(1)).0, P::Failed);
    v.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    let (phase, why, _) = without_volume(P::Pending, "v", Some(&v), s(1));
    assert_eq!(
        (phase, why.as_str()),
        (P::Failed, "volume v is being deleted")
    );
}

fn sized(size: u64, usable: Option<u64>) -> Volume {
    let mut v = volume();
    v.spec.size_bytes = size;
    v.status.as_mut().unwrap().usable_bytes = usable;
    v
}

#[test]
fn restore_size_is_the_request_not_the_drbd_device() {
    // The DRBD device of a 1Gi replicated volume.
    assert_eq!(restore_size(&sized(GI, Some(1_077_698_560))), GI);
    assert_eq!(restore_size(&sized(GI, None)), GI);
    // Mid-resize: a replica still at the old size bounds what a restore gets.
    assert_eq!(
        restore_size(&sized(2 * GI, Some(1_077_698_560))),
        1_077_698_560
    );
}

#[test]
fn holders_for_delete() {
    let mut a = ack("n1", P::Taking, true);
    a.taken_pool = Some("p1".into());
    let b = ack("n2", P::Suspending, true);
    let c = ack("n3", P::Deleting, false);
    let acks = [a, b, c];
    let names = |h: BTreeSet<String>| h.into_iter().collect::<Vec<_>>();
    assert_eq!(
        names(holders(&acks, false, &["n4".to_owned()])),
        ["n1", "n3"]
    );
    assert!(!deleted_everywhere(&acks, &holders(&acks, false, &[])));
    // After Taking, a diskful node without any ack still holds.
    let h = holders(&acks, true, &["n4".to_owned()]);
    assert_eq!(names(h), ["n1", "n3", "n4"]);
    // No ack names a takenPool: any node that acked may hold one.
    let lost = [ack("n2", P::Suspending, true), ack("n3", P::Deleting, true)];
    assert_eq!(names(holders(&lost, true, &[])), ["n2", "n3"]);
    assert_eq!(names(holders(&lost, false, &[])), ["n3"]);
    let done = [ack("n1", P::Deleting, true), ack("n3", P::Deleting, true)];
    assert!(deleted_everywhere(&done, &holders(&done, false, &[])));
    assert!(!deleted_everywhere(
        &done,
        &holders(&done, true, &["n4".to_owned()])
    ));
}

#[test]
fn created_at_is_the_earliest_holders_lv_time() {
    let at = |s: i64| Some(Time(Timestamp::from_second(s).unwrap()));
    let taken = |node: &str, time: i64| SnapshotAck {
        lv_created_at: at(time),
        ..ack(node, P::Taking, true)
    };
    // A diskless ack is no holder, whatever it says.
    let mut tiebreaker = taken("n3", 1);
    tiebreaker.taken_pool = None;
    let acks = [taken("n1", 20), taken("n2", 10), tiebreaker];
    assert_eq!(earliest_holder(&acks), at(10));
    assert_eq!(earliest_holder(&[ack("n1", P::Taking, true)]), None);
}

#[test]
fn an_uninitialized_placed_restore_holds_its_source() {
    use std::sync::Arc;
    let restore = |name: &str, from: &str| {
        let spec: model::VolumeSpec = serde_json::from_value(json!({
            "sizeBytes": 1, "tier": "t", "replicas": 2,
            "source": { "snapshot": "snap", "snapshotUid": from },
            "assignment": { "replicas": [] },
        }))
        .unwrap();
        Volume::new(name, spec)
    };
    let v = restore("v", "u1");
    let held = restoring_from(&[Arc::new(v.clone())]);
    assert_eq!(held.get("u1").map(String::as_str), Some("v"));
    assert_eq!(held.get("snap"), None);
    assert_eq!(held.get("u2"), None);
    // Without a uid it binds no Snapshot, so it holds none.
    let mut legacy = v.clone();
    legacy.spec.source.as_mut().unwrap().snapshot_uid = None;
    let mut init = v.clone();
    init.status = Some(VolumeStatus {
        initialized_at: Some(Time(Timestamp::now())),
        ..VolumeStatus::default()
    });
    let mut unplaced = v.clone();
    unplaced.spec.assignment = None;
    let mut deleting = v;
    deleting.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    for x in [legacy, init, unplaced, deleting] {
        assert!(restoring_from(&[Arc::new(x)]).is_empty());
    }
}

fn holder(node: &str, digest: Option<&str>, bytes: u64) -> SnapshotAck {
    SnapshotAck {
        digest: digest.map(str::to_owned),
        digest_bytes: digest.map(|_| bytes),
        ..ack(node, P::Taking, true)
    }
}

fn status(acks: Vec<SnapshotAck>, source_replicas: Option<u32>) -> model::SnapshotStatus {
    model::SnapshotStatus {
        phase: Some(P::Ready),
        acks,
        source_replicas,
        ..model::SnapshotStatus::default()
    }
}

#[test]
fn copies_proof_once_every_holder_digested() {
    let same = status(
        vec![holder("n1", Some("d"), 9), holder("n2", Some("d"), 9)],
        Some(2),
    );
    let p = copies_proof(&same).unwrap();
    assert!(p.identical);
    assert_eq!(p.digests, "n1 d over 9 bytes, n2 d over 9 bytes");

    let differ = status(
        vec![holder("n1", Some("d"), 9), holder("n2", Some("e"), 9)],
        Some(2),
    );
    assert!(!copies_proof(&differ).unwrap().identical);
    // Another range is another content.
    let range = status(
        vec![holder("n1", Some("d"), 9), holder("n2", Some("d"), 8)],
        Some(2),
    );
    assert!(!copies_proof(&range).unwrap().identical);
    // A diskless ack is no holder.
    let mut tiebreaker = same.clone();
    tiebreaker.acks.push(ack("n3", P::Suspending, true));
    assert!(copies_proof(&tiebreaker).unwrap().identical);
}

#[test]
fn copies_proof_pending() {
    let one_missing = status(
        vec![holder("n1", Some("d"), 9), holder("n2", None, 9)],
        Some(2),
    );
    assert_eq!(copies_proof(&one_missing), None);
    // A lost ack may come back with another digest.
    let short = status(
        vec![holder("n1", Some("d"), 9), holder("n2", Some("d"), 9)],
        Some(3),
    );
    assert_eq!(copies_proof(&short), None);
    assert_eq!(copies_proof(&status(vec![], Some(2))), None);
    let mut written = status(
        vec![holder("n1", Some("d"), 9), holder("n2", Some("e"), 9)],
        Some(2),
    );
    written.copies_identical = Some(true);
    assert_eq!(copies_proof(&written), None, "written once");
}

#[test]
fn copies_proof_needs_source_replicas() {
    let two = status(
        vec![holder("n1", Some("d"), 9), holder("n2", Some("d"), 9)],
        None,
    );
    assert_eq!(copies_proof(&two), None);
}

#[test]
fn a_lost_status_is_the_finalizer_without_a_phase_or_ready_without_its_size() {
    let mut s = Snapshot::new(
        "s",
        model::SnapshotSpec {
            volume: "v".into(),
            volume_uid: Some("u".into()),
        },
    );
    assert!(!s.status_lost(), "new: no finalizer yet");
    s.metadata.finalizers = Some(vec![FINALIZER_SNAPSHOT.into()]);
    assert!(s.status_lost(), "no status at all");
    s.status = Some(model::SnapshotStatus::default());
    assert!(s.status_lost(), "no phase");
    s.status = Some(status(vec![], Some(2)));
    assert!(s.status_lost(), "Ready without sizeBytes");
    s.status.as_mut().unwrap().size_bytes = Some(GI);
    assert!(!s.status_lost());
    for phase in [P::Pending, P::Taking, P::Lost, P::Discovering, P::Failed] {
        s.status.as_mut().unwrap().phase = Some(phase);
        s.status.as_mut().unwrap().size_bytes = None;
        assert!(!s.status_lost(), "{phase:?}");
    }
}

/// When the discovery of these tests began.
fn since() -> Time {
    Time(Timestamp::from_second(1_000).unwrap())
}

/// A Discovering answer of `node` for `pools`, found when `tag` is
/// (size, replicas, LV time).
fn answer(node: &str, pools: &[&str], tag: Option<(u64, u32, i64)>) -> SnapshotAck {
    let pool = pools.first().map(|p| (*p).to_owned());
    SnapshotAck {
        found: Some(tag.is_some()),
        searched_pools: pools.iter().map(|p| (*p).to_owned()).collect(),
        phase_since: Some(since()),
        taken_pool: tag.and(pool),
        tag_size_bytes: tag.map(|t| t.0),
        tag_source_replicas: tag.map(|t| t.1),
        lv_created_at: tag.map(|t| Time(Timestamp::from_second(t.2).unwrap())),
        ok: true,
        ..SnapshotAck::new(node, P::Discovering)
    }
}

fn asked(nodes: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    nodes
        .iter()
        .map(|(n, p)| ((*n).to_owned(), p.iter().map(|x| (*x).to_owned()).collect()))
        .collect()
}

#[test]
fn a_discovery_decides_only_once_every_node_with_a_pool_answered() {
    let pools = asked(&[("n1", &["p1"]), ("n2", &["p2", "p3"]), ("n3", &["p4"])]);
    let a1 = answer("n1", &["p1"], Some((GI, 2, 20)));
    let a2 = answer("n2", &["p2", "p3"], Some((GI, 2, 10)));
    let a3 = answer("n3", &["p4"], None);
    assert_eq!(
        discovery(&[a1.clone(), a2.clone()], Some(&since()), &pools),
        Discovery::Waiting(vec!["n3".into()])
    );
    // An answer for an older Pool set is no answer.
    let stale = answer("n2", &["p2"], Some((GI, 2, 10)));
    assert_eq!(
        discovery(&[a1.clone(), stale, a3.clone()], Some(&since()), &pools),
        Discovery::Waiting(vec!["n2".into()])
    );
    // Nor is one to an earlier discovery, from a lagging cache.
    let earlier = SnapshotAck {
        phase_since: Some(Time(Timestamp::from_second(1).unwrap())),
        ..a3.clone()
    };
    assert_eq!(
        discovery(&[a1.clone(), a2.clone(), earlier], Some(&since()), &pools),
        Discovery::Waiting(vec!["n3".into()])
    );
    // A failed search is no answer either.
    let mut failed = a3.clone();
    failed.ok = false;
    failed.error = Some("vg unreadable".into());
    assert_eq!(
        discovery(&[a1.clone(), a2.clone(), failed], Some(&since()), &pools),
        Discovery::Waiting(vec!["n3".into()])
    );
    // Ready from the tags, created at the earliest copy.
    assert_eq!(
        discovery(
            &[a1.clone(), a2.clone(), a3.clone()],
            Some(&since()),
            &pools
        ),
        Discovery::Ready {
            size_bytes: GI,
            source_replicas: 2,
            created_at: Some(Time(Timestamp::from_second(10).unwrap())),
        }
    );
    // A node without a Pool is not asked; its ack counts for nothing.
    let gone = answer("n9", &["p9"], Some((2 * GI, 3, 1)));
    assert!(matches!(
        discovery(
            &[a1.clone(), a2.clone(), a3.clone(), gone],
            Some(&since()),
            &pools
        ),
        Discovery::Ready { size_bytes: GI, .. }
    ));
}

#[test]
fn a_discovery_without_agreeing_copies_is_lost() {
    let pools = asked(&[("n1", &["p1"]), ("n2", &["p2"])]);
    let none = [answer("n1", &["p1"], None), answer("n2", &["p2"], None)];
    let Discovery::Lost { reason, .. } = discovery(&none, Some(&since()), &pools) else {
        panic!("no copy");
    };
    assert_eq!(reason, SNAPSHOT_LOST);
    let differ = [
        answer("n1", &["p1"], Some((GI, 2, 1))),
        answer("n2", &["p2"], Some((2 * GI, 2, 1))),
    ];
    let Discovery::Lost { reason, message } = discovery(&differ, Some(&since()), &pools) else {
        panic!("tags disagree");
    };
    assert_eq!(reason, TAGS_DISAGREE);
    assert!(
        message.contains("n1") && message.contains("n2"),
        "{message}"
    );
    // No node with a Pool at all: nothing can hold a copy.
    assert!(matches!(
        discovery(&[], Some(&since()), &BTreeMap::new()),
        Discovery::Lost {
            reason: SNAPSHOT_LOST,
            ..
        }
    ));
}

#[test]
fn a_node_owes_a_discovery_its_answer_for_its_current_pools() {
    let mut s = Snapshot::new(
        "s",
        model::SnapshotSpec {
            volume: "v".into(),
            volume_uid: Some("u".into()),
        },
    );
    let pools = ["p1".to_owned(), "p2".to_owned()];
    s.status = Some(model::SnapshotStatus {
        phase: Some(P::Discovering),
        phase_since: Some(since()),
        ..model::SnapshotStatus::default()
    });
    assert!(owes_answer(&s, "n1", &pools), "silent");
    let acks = &mut s.status.as_mut().unwrap().acks;
    acks.push(answer("n1", &["p1"], None));
    assert!(owes_answer(&s, "n1", &pools), "an older Pool set");
    s.status.as_mut().unwrap().acks = vec![answer("n1", &["p1", "p2"], None)];
    assert!(!owes_answer(&s, "n1", &pools));
    s.status.as_mut().unwrap().phase_since = Some(Time(Timestamp::from_second(2).unwrap()));
    assert!(owes_answer(&s, "n1", &pools), "an earlier discovery");
    s.status.as_mut().unwrap().phase_since = Some(since());
    // A failed search owes nothing more: the Pool may go.
    let mut failed = answer("n1", &["p1"], None);
    failed.ok = false;
    s.status.as_mut().unwrap().acks = vec![failed];
    assert!(!owes_answer(&s, "n1", &pools));
    // Only a discovery asks.
    s.status.as_mut().unwrap().acks.clear();
    s.status.as_mut().unwrap().phase = Some(P::Ready);
    assert!(!owes_answer(&s, "n1", &pools));
}

#[test]
fn discovery_reasons_follow_their_phase() {
    let c = ready_cond(P::Discovering, None, None);
    assert_eq!((c.status, c.reason), (FALSE, "Discovering"));
    let c = ready_cond(P::Discovering, Some("n2"), Some(DISCOVERY_INCOMPLETE));
    assert_eq!((c.reason, c.message.as_str()), (DISCOVERY_INCOMPLETE, "n2"));
    assert_eq!(ready_cond(P::Lost, None, None).reason, SNAPSHOT_LOST);
    assert_eq!(
        ready_cond(P::Lost, None, Some(TAGS_DISAGREE)).reason,
        TAGS_DISAGREE
    );
    // A reason never outlives its phase.
    assert_eq!(
        ready_cond(P::Deleting, None, Some(SNAPSHOT_LOST)).reason,
        "Deleting"
    );
    assert_eq!(
        ready_cond(P::Lost, None, Some(DISCOVERY_INCOMPLETE)).reason,
        SNAPSHOT_LOST
    );
}

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use model::condition::TRUE;
use model::{AssignedReplica, AttachmentErrorReason, ReplicaStatus, Role, Snapshot, SnapshotPhase};

use super::attach::*;
use super::peers::*;
use super::place::*;
use super::status::*;
use super::summary::*;
use super::*;
use crate::alloc::Used;
use crate::snapshot::*;

/// Status aggregation, pure. Provisioning until every assigned replica is
/// present on a Ready node, every diskful one UpToDate and, for DRBD,
/// connected to every other diskful one; afterwards a gap is Degraded,
/// because the volume was usable once and still serves from the rest.
fn aggregate(
    size_bytes: u64,
    assignment: &Assignment,
    status: Option<&VolumeStatus>,
    node_ready: &dyn Fn(&str) -> bool,
) -> Summary {
    aggregate_nodes(
        size_bytes,
        assignment,
        status,
        &Nodes {
            ready: node_ready,
            reachable: &|_| true,
            evicting: &[],
            alive_across: &|_, _| true,
        },
        &BTreeSet::new(),
        None,
    )
}

fn assignment(nodes: &[(&str, Role)]) -> Assignment {
    Assignment {
        replicas: nodes
            .iter()
            .enumerate()
            .map(|(i, (n, role))| AssignedReplica {
                node: (*n).into(),
                pool: (*role == Role::Diskful).then(|| format!("p-{n}")),
                node_id: u8::try_from(i).unwrap(),
                port: None,
                address: None,
                role: *role,
            })
            .collect(),
        minor: None,
        secret: None,
        initial_up_to_date_node: None,
    }
}

fn entry(node: &str, present: bool, disk: &str, size: u64, in_use: bool) -> ReplicaStatus {
    ReplicaStatus {
        node: node.into(),
        present,
        disk_state: Some(disk.into()),
        in_use,
        size_bytes: Some(size),
        device_path: Some("/dev/x".into()),
        peers: ["n1", "n2"]
            .iter()
            .filter(|p| **p != node)
            .map(|p| ((*p).to_owned(), "Connected".to_owned()))
            .collect(),
        ..ReplicaStatus::default()
    }
}

fn status(phase: VolumePhase, replicas: Vec<ReplicaStatus>) -> VolumeStatus {
    VolumeStatus {
        phase,
        replicas,
        initialized_at: matches!(phase, VolumePhase::Ready | VolumePhase::Degraded)
            .then(crate::now),
        ..VolumeStatus::default()
    }
}

const G: u64 = 1 << 30;

#[test]
#[allow(clippy::too_many_lines, clippy::type_complexity)]
fn aggregation_table() {
    let two = assignment(&[
        ("n1", Role::Diskful),
        ("n2", Role::Diskful),
        ("n3", Role::Tiebreaker),
    ]);
    let one = assignment(&[("n1", Role::Diskful)]);
    let ok1 = entry("n1", true, "UpToDate", G, true);
    let ok2 = entry("n2", true, "UpToDate", G, false);
    let tb = entry("n3", true, "Diskless", 0, false);
    // (case, assignment, size, status, phase, ready reason, degraded status)
    let cases: Vec<(
        &str,
        &Assignment,
        u64,
        Option<VolumeStatus>,
        VolumePhase,
        &str,
        &str,
    )> = vec![
        (
            "no status",
            &one,
            G,
            None,
            VolumePhase::Provisioning,
            reason::WAITING,
            FALSE,
        ),
        (
            "local ready",
            &one,
            G,
            Some(status(VolumePhase::Provisioning, vec![ok1.clone()])),
            VolumePhase::Ready,
            reason::ALL_UP_TO_DATE,
            FALSE,
        ),
        (
            "disk state case-insensitive",
            &one,
            G,
            Some(status(
                VolumePhase::Provisioning,
                vec![entry("n1", true, "uptodate", G, false)],
            )),
            VolumePhase::Ready,
            reason::ALL_UP_TO_DATE,
            FALSE,
        ),
        (
            "tiebreaker missing while provisioning",
            &two,
            G,
            Some(status(
                VolumePhase::Provisioning,
                vec![ok1.clone(), ok2.clone()],
            )),
            VolumePhase::Provisioning,
            reason::WAITING,
            FALSE,
        ),
        (
            "replicated ready, tiebreaker diskless",
            &two,
            G,
            Some(status(
                VolumePhase::Provisioning,
                vec![ok1.clone(), ok2.clone(), tb.clone()],
            )),
            VolumePhase::Ready,
            reason::ALL_UP_TO_DATE,
            FALSE,
        ),
        (
            "inconsistent while provisioning",
            &two,
            G,
            Some(status(
                VolumePhase::Provisioning,
                vec![
                    ok1.clone(),
                    entry("n2", true, "Inconsistent", G, false),
                    tb.clone(),
                ],
            )),
            VolumePhase::Provisioning,
            reason::WAITING,
            FALSE,
        ),
        (
            "replica gone after ready",
            &two,
            G,
            Some(status(VolumePhase::Ready, vec![ok1.clone(), tb.clone()])),
            VolumePhase::Degraded,
            reason::REPLICA_MISSING,
            TRUE,
        ),
        (
            "present false after ready",
            &one,
            G,
            Some(status(
                VolumePhase::Ready,
                vec![entry("n1", false, "UpToDate", G, false)],
            )),
            VolumePhase::Degraded,
            reason::REPLICA_MISSING,
            TRUE,
        ),
        (
            "outdated after ready",
            &two,
            G,
            Some(status(
                VolumePhase::Degraded,
                vec![
                    ok1.clone(),
                    entry("n2", true, "Outdated", G, false),
                    tb.clone(),
                ],
            )),
            VolumePhase::Degraded,
            reason::REPLICA_NOT_UP_TO_DATE,
            TRUE,
        ),
        (
            "back from degraded",
            &one,
            G,
            Some(status(VolumePhase::Degraded, vec![ok1.clone()])),
            VolumePhase::Ready,
            reason::ALL_UP_TO_DATE,
            FALSE,
        ),
        (
            "resizing",
            &one,
            2 * G,
            Some(status(VolumePhase::Ready, vec![ok1.clone()])),
            VolumePhase::Ready,
            reason::RESIZING,
            FALSE,
        ),
        (
            "resize half done",
            &two,
            2 * G,
            Some(status(
                VolumePhase::Ready,
                vec![
                    entry("n1", true, "UpToDate", 2 * G, true),
                    ok2.clone(),
                    tb.clone(),
                ],
            )),
            VolumePhase::Ready,
            reason::RESIZING,
            FALSE,
        ),
    ];
    for (case, a, size, st, phase, ready, degraded) in cases {
        let s = aggregate(size, a, st.as_ref(), &|_| true);
        assert_eq!(s.phase, phase, "{case}");
        assert_eq!(s.ready.reason, ready, "{case}");
        assert_eq!(s.degraded.status, degraded, "{case}");
    }
}

#[test]
fn summary_fields() {
    let two = assignment(&[
        ("n1", Role::Diskful),
        ("n2", Role::Diskful),
        ("n3", Role::Tiebreaker),
    ]);
    let st = status(
        VolumePhase::Ready,
        vec![
            entry("n1", true, "UpToDate", 2 * G, false),
            entry("n2", true, "UpToDate", G, true),
            entry("n3", true, "Diskless", 0, false),
        ],
    );
    let s = aggregate(G, &two, Some(&st), &|_| true);
    assert_eq!(s.usable_bytes, Some(G));
    assert_eq!(s.nodes.as_deref(), Some("n1,n2"));
    assert_eq!(s.primary.as_deref(), Some("n2"));
    assert_eq!(s.ready.status, TRUE);
    let s = aggregate(
        G,
        &two,
        Some(&status(
            VolumePhase::Ready,
            vec![entry("n1", true, "UpToDate", G, false)],
        )),
        &|_| true,
    );
    assert_eq!(s.ready.message, "missing on n2, n3");
    assert_eq!(s.primary, None);
}

#[test]
fn replicated_needs_connections() {
    let two = assignment(&[
        ("n1", Role::Diskful),
        ("n2", Role::Diskful),
        ("n3", Role::Tiebreaker),
    ]);
    let mut n2 = entry("n2", true, "UpToDate", G, false);
    n2.peers.insert("n1".into(), "Connecting".into());
    let st = status(
        VolumePhase::Ready,
        vec![
            entry("n1", true, "UpToDate", G, false),
            n2,
            entry("n3", true, "Diskless", 0, false),
        ],
    );
    let s = aggregate(G, &two, Some(&st), &|_| true);
    assert_eq!(s.phase, VolumePhase::Degraded);
    assert_eq!(s.ready.reason, reason::REPLICA_DISCONNECTED);
    assert_eq!(s.ready.message, "not connected: n2 to n1");
    // A local volume has no peers to check.
    let one = assignment(&[("n1", Role::Diskful)]);
    let mut lone = entry("n1", true, "UpToDate", G, false);
    lone.peers.clear();
    let s = aggregate(
        G,
        &one,
        Some(&status(VolumePhase::Provisioning, vec![lone])),
        &|_| true,
    );
    assert_eq!(s.phase, VolumePhase::Ready);
}

#[test]
fn node_not_ready_and_errors() {
    let one = assignment(&[("n1", Role::Diskful)]);
    let mut e = entry("n1", true, "UpToDate", G, false);
    e.last_error = Some("lvcreate failed".into());
    let st = status(VolumePhase::Ready, vec![e]);
    let s = aggregate(G, &one, Some(&st), &|_| true);
    assert_eq!(s.phase, VolumePhase::Ready);
    assert_eq!(s.ready.message, "errors: n1: lvcreate failed");
    let s = aggregate(G, &one, Some(&st), &|n| n != "n1");
    assert_eq!(s.phase, VolumePhase::Degraded);
    assert_eq!(s.ready.reason, reason::REPLICA_MISSING);
    assert_eq!(
        s.ready.message,
        "node not ready: n1; errors: n1: lvcreate failed"
    );
    assert_eq!(s.degraded.message, "node not ready: n1");
}

fn two_with_tb() -> Assignment {
    assignment(&[
        ("n1", Role::Diskful),
        ("n2", Role::Diskful),
        ("n3", Role::Tiebreaker),
    ])
}

fn healthy() -> Vec<ReplicaStatus> {
    vec![
        entry("n1", true, "UpToDate", G, true),
        entry("n2", true, "UpToDate", G, false),
        entry("n3", true, "Diskless", 0, false),
    ]
}

fn probe(peer: &str, result: model::ProbeResult) -> model::PeerProbe {
    let t = Time(k8s_openapi::jiff::Timestamp::UNIX_EPOCH);
    model::PeerProbe {
        node: peer.into(),
        address: format!("10.0.0.{}", &peer[1..]),
        port: 11003,
        since: t.clone(),
        result,
        probed_at: t,
        error: None,
        peer_run: None,
    }
}

fn peer_cond(r: Vec<ReplicaStatus>, nodes: &Nodes<'_>, latched: &BTreeSet<SplitPair>) -> Cond {
    aggregate_nodes(
        G,
        &two_with_tb(),
        Some(&status(VolumePhase::Provisioning, r)),
        nodes,
        latched,
        None,
    )
    .peer_unreachable
}

#[test]
fn peer_unreachable_rule() {
    use model::ProbeResult as R;
    let all = Nodes {
        ready: &|_| true,
        reachable: &|_| true,
        evicting: &[],
        alive_across: &|_, _| true,
    };
    let none = BTreeSet::new();
    let c = peer_cond(healthy(), &all, &none);
    assert_eq!((c.status, c.reason), (FALSE, reason::PEERS_REACHABLE));

    let mut r = healthy();
    r[0].peers.insert("n2".into(), "Connecting".into());
    r[0].unreachable_peers = vec![probe("n2", R::Filtered)];
    let c = peer_cond(r.clone(), &all, &none);
    assert_eq!((c.status, c.reason), (TRUE, reason::FIREWALL));
    assert_eq!(
        c.message,
        "rejected by a firewall between n1, n2 (TCP 11003); open TCP 11000-11999 between nodes"
    );

    // Both directions and the tiebreaker: one clause per result, the
    // worst names the reason.
    r[1].unreachable_peers = vec![probe("n1", R::Filtered)];
    r[2].unreachable_peers = vec![probe("n1", R::Refused)];
    let c = peer_cond(r.clone(), &all, &none);
    assert_eq!(c.reason, reason::FIREWALL);
    assert_eq!(
        c.message,
        "rejected by a firewall between n1, n2 (TCP 11003); connection refused (nothing listens, or a firewall resets) between n1, n3 (TCP 11003); open TCP 11000-11999 between nodes"
    );
    r[0].unreachable_peers = vec![probe("n2", R::TimedOut)];
    r[1].unreachable_peers.clear();
    assert_eq!(peer_cond(r.clone(), &all, &none).reason, reason::TIMEOUT);
    r[0].unreachable_peers.clear();
    let c = peer_cond(r.clone(), &all, &none);
    assert_eq!(c.reason, reason::NOT_LISTENING);
    assert!(c.message.ends_with("open TCP 11000-11999 between nodes"));
    r[2].unreachable_peers = vec![probe("n1", R::Accepted)];
    let c = peer_cond(r.clone(), &all, &none);
    assert_eq!(c.reason, reason::UNKNOWN);
    assert!(!c.message.contains("open TCP"), "{}", c.message);

    let mut r = healthy();
    r[0].peers.insert("n2".into(), "Connecting".into());
    r[0].unreachable_peers = vec![probe("n2", R::TimedOut)];
    assert_eq!(peer_cond(r.clone(), &all, &none).status, TRUE);
    // A stale Lease on either end: NodeUnreachable's business.
    for down in ["n1", "n2"] {
        let nodes = Nodes {
            ready: &|_| true,
            reachable: &|n| n != down,
            evicting: &[],
            alive_across: &|_, _| true,
        };
        assert_eq!(peer_cond(r.clone(), &nodes, &none).status, FALSE, "{down}");
    }
    // An end in spec.evict.
    for gone in ["n1", "n2"] {
        let evicting = [gone.to_owned()];
        let nodes = Nodes {
            ready: &|_| true,
            reachable: &|_| true,
            evicting: &evicting,
            alive_across: &|_, _| true,
        };
        assert_eq!(peer_cond(r.clone(), &nodes, &none).status, FALSE, "{gone}");
    }
    // The peer's resource not up yet.
    let mut q = r.clone();
    q[1].present = false;
    assert_eq!(peer_cond(q, &all, &none).status, FALSE);
    // A split pair, latched or StandAlone on either side.
    let split = BTreeSet::from([SplitPair::new("n1", "n2")]);
    assert_eq!(peer_cond(r.clone(), &all, &split).status, FALSE);
    for side in [0, 1] {
        let mut q = r.clone();
        let peer = if side == 0 { "n2" } else { "n1" };
        q[side].peers.insert(peer.into(), "StandAlone".into());
        assert_eq!(peer_cond(q, &all, &none).status, FALSE, "{side}");
    }
    // A peer agent not alive across the window and the probe.
    let nodes = Nodes {
        ready: &|_| true,
        reachable: &|_| true,
        evicting: &[],
        alive_across: &|_, p| p.node != "n2",
    };
    assert_eq!(peer_cond(r, &nodes, &none).status, FALSE);
}

#[test]
fn peer_message_is_bounded() {
    let probes: Vec<(String, model::PeerProbe)> = (0..20)
        .map(|i| {
            let mut p = probe("n2", model::ProbeResult::Failed);
            p.error = Some(format!("error number {i} with a long text"));
            (format!("node-{i:02}"), p)
        })
        .collect();
    let found: Vec<(&str, &model::PeerProbe)> =
        probes.iter().map(|(a, p)| (a.as_str(), p)).collect();
    let c = peer_message(&found);
    assert!(c.message.len() <= PEER_MESSAGE_MAX, "{}", c.message.len());
    assert!(c.message.contains(" more"), "{}", c.message);
}

fn ts(s: i64) -> k8s_openapi::jiff::Timestamp {
    k8s_openapi::jiff::Timestamp::from_second(s).unwrap()
}

#[test]
fn probe_counts_on_run_identity_and_local_renewals() {
    let t0 = std::time::Instant::now();
    let later = t0 + std::time::Duration::from_secs(10);
    let run = Time(ts(1000));
    let lease = |r: i64, renewed| AgentLease {
        run: Some(ts(r)),
        renewed_seen: Some(renewed),
    };
    // Same run, renewed after the record was first seen.
    assert!(probe_counts(
        Some(&lease(1000, later)),
        Some(&run),
        Some(t0)
    ));
    // No renewal since: rebooted or crashed.
    assert!(!probe_counts(
        Some(&lease(1000, t0)),
        Some(&run),
        Some(later)
    ));
    // Back with a new run.
    assert!(!probe_counts(
        Some(&lease(1090, later)),
        Some(&run),
        Some(t0)
    ));
    // Peer clock far ahead or behind the prober's: only identity counts.
    let ahead = Time(ts(4_000_000_000));
    let l = AgentLease {
        run: Some(ahead.0),
        renewed_seen: Some(later),
    };
    assert!(probe_counts(Some(&l), Some(&ahead), Some(t0)));
    let behind = Time(ts(1));
    let l = AgentLease {
        run: Some(behind.0),
        renewed_seen: Some(later),
    };
    assert!(probe_counts(Some(&l), Some(&behind), Some(t0)));
    // No run recorded, no Lease, never seen.
    assert!(!probe_counts(Some(&lease(1000, later)), None, Some(t0)));
    assert!(!probe_counts(None, Some(&run), Some(t0)));
    assert!(!probe_counts(Some(&lease(1000, later)), Some(&run), None));
}

#[test]
fn a_reprobe_of_the_same_run_keeps_counting() {
    let mut v = Volume::new(
        "v",
        model::VolumeSpec {
            size_bytes: G,
            replicas: 2,
            tier: "t".into(),
            pool: None,
            node: None,
            access_mode: model::AccessMode::default(),
            attachments: vec![],
            evict: vec![],
            source: None,
            resolve: None,
            assignment: Some(two_with_tb()),
        },
    );
    let run = Time(ts(1000));
    let mut p = probe("n2", model::ProbeResult::Filtered);
    p.peer_run = Some(run.clone());
    let mut e = ReplicaStatus {
        node: "n1".into(),
        ..ReplicaStatus::default()
    };
    e.unreachable_peers = vec![p];
    v.status = Some(status(VolumePhase::Provisioning, vec![e]));
    let t0 = std::time::Instant::now();
    let mut seen = ProbesSeen::new();
    note_probes(&mut seen, &v, t0);
    let lease = AgentLease {
        run: Some(run.0),
        renewed_seen: Some(t0 + std::time::Duration::from_secs(5)),
    };
    let counts = |seen: &ProbesSeen, v: &Volume| {
        let p = &v.status.as_ref().unwrap().replicas[0].unreachable_peers[0];
        probe_counts(
            Some(&lease),
            p.peer_run.as_ref(),
            seen.get(&probe_key("n1", p)).copied(),
        )
    };
    assert!(counts(&seen, &v));
    // Five minutes later the agent probes again: a new probedAt.
    v.status.as_mut().unwrap().replicas[0].unreachable_peers[0].probed_at = Time(ts(1300));
    note_probes(&mut seen, &v, t0 + std::time::Duration::from_secs(300));
    assert!(counts(&seen, &v), "no False gap after a re-probe");
}

#[test]
fn the_peer_timer_disarms() {
    let t0 = std::time::Instant::now();
    let run = Time(ts(1000));
    let waiting = AgentLease {
        run: Some(run.0),
        renewed_seen: Some(t0),
    };
    let renewed = AgentLease {
        run: Some(run.0),
        renewed_seen: Some(t0 + std::time::Duration::from_secs(10)),
    };
    assert!(awaiting_renewal(Some(&waiting), Some(&run), Some(t0)));
    assert!(
        !awaiting_renewal(Some(&renewed), Some(&run), Some(t0)),
        "counted"
    );
    assert!(!awaiting_renewal(Some(&waiting), None, Some(t0)), "no run");
    let other = Time(ts(2000));
    assert!(
        !awaiting_renewal(Some(&waiting), Some(&other), Some(t0)),
        "old run"
    );

    let mut v = Volume::new(
        "v",
        model::VolumeSpec {
            size_bytes: G,
            replicas: 2,
            tier: "t".into(),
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
    v.metadata.uid = Some("u".into());
    let mut m = crate::Memory::default();
    assert_eq!(m.peer_timer(), None);
    m.set_probe_wait(&v, true);
    assert!(m.peer_timer().is_some());
    m.set_probe_wait(&v, false);
    assert_eq!(m.peer_timer(), None);
    m.peer_unreachable.insert(
        "u".into(),
        Announced {
            reason: reason::FIREWALL.into(),
            false_since: Some(t0),
        },
    );
    assert!(m.peer_timer().is_some(), "grace pending");
    m.peer_unreachable.insert("u".into(), Announced::default());
    assert_eq!(m.peer_timer(), None);
}

#[test]
fn first_sight_of_probe_records() {
    let mut v = Volume::new(
        "v",
        model::VolumeSpec {
            size_bytes: G,
            replicas: 2,
            tier: "t".into(),
            pool: None,
            node: None,
            access_mode: model::AccessMode::default(),
            attachments: vec![],
            evict: vec![],
            source: None,
            resolve: None,
            assignment: Some(two_with_tb()),
        },
    );
    let mut e = ReplicaStatus {
        node: "n1".into(),
        ..ReplicaStatus::default()
    };
    e.unreachable_peers = vec![probe("n2", model::ProbeResult::Filtered)];
    v.status = Some(status(VolumePhase::Provisioning, vec![e]));
    let mut seen = ProbesSeen::new();
    let t0 = std::time::Instant::now();
    note_probes(&mut seen, &v, t0);
    note_probes(&mut seen, &v, t0 + std::time::Duration::from_secs(5));
    assert_eq!(seen.values().copied().collect::<Vec<_>>(), vec![t0]);
    v.status.as_mut().unwrap().replicas[0]
        .unreachable_peers
        .clear();
    note_probes(&mut seen, &v, t0);
    assert!(seen.is_empty());
}

#[test]
fn peer_events_once_per_transition() {
    let t0 = std::time::Instant::now();
    let t = Cond::new(TRUE, reason::FIREWALL, "m");
    let f = Cond::new(FALSE, reason::PEERS_REACHABLE, "");
    let quiet = Announced::default();
    assert_eq!(
        peer_transition(&quiet, &f, t0, PEER_CLEAR_GRACE),
        (quiet.clone(), None)
    );
    let (fw, ev) = peer_transition(&quiet, &t, t0, PEER_CLEAR_GRACE);
    assert_eq!(ev, Some(("Warning", "m".to_owned())));
    assert_eq!(peer_transition(&fw, &t, t0, PEER_CLEAR_GRACE).1, None);
    let timeout = Cond::new(TRUE, reason::TIMEOUT, "n");
    assert_eq!(
        peer_transition(&fw, &timeout, t0, PEER_CLEAR_GRACE).1,
        Some(("Warning", "n".to_owned()))
    );
    // False starts the grace; True again inside it says nothing.
    let (waiting, ev) = peer_transition(&fw, &f, t0, PEER_CLEAR_GRACE);
    assert_eq!(ev, None);
    assert_eq!(waiting.false_since, Some(t0));
    let later = t0 + PEER_CLEAR_GRACE / 2;
    let (again, ev) = peer_transition(&waiting, &t, later, PEER_CLEAR_GRACE);
    assert_eq!((again.clone(), ev), (fw.clone(), None));
    // False held through the grace: one Normal Event.
    let (waiting, _) = peer_transition(&again, &f, later, PEER_CLEAR_GRACE);
    assert_eq!(
        peer_transition(&waiting, &f, later + PEER_CLEAR_GRACE / 2, PEER_CLEAR_GRACE).1,
        None
    );
    let (done, ev) = peer_transition(&waiting, &f, later + PEER_CLEAR_GRACE, PEER_CLEAR_GRACE);
    assert_eq!(ev.map(|(k, _)| k), Some("Normal"));
    assert_eq!(done, quiet);
}

#[test]
fn quorum_and_split_brain() {
    let two = two_with_tb();
    let s = aggregate(
        G,
        &two,
        Some(&status(VolumePhase::Ready, healthy())),
        &|_| true,
    );
    assert_eq!(s.quorum_lost.status, FALSE);
    assert_eq!(s.split_brain.status, FALSE);

    let mut r = healthy();
    r[1].quorum = Some(false);
    r[0].quorum = Some(true);
    // A tiebreaker without quorum is not a diskful replica.
    r[2].quorum = Some(false);
    let s = aggregate(
        G,
        &two,
        Some(&status(VolumePhase::Ready, r.clone())),
        &|_| true,
    );
    assert_eq!(s.quorum_lost.status, TRUE);
    assert_eq!(s.quorum_lost.reason, reason::NO_QUORUM);
    assert_eq!(s.quorum_lost.message, "no quorum on n2");
    // In use it freezes IO like any other.
    r[2].in_use = true;
    let s = aggregate(
        G,
        &two,
        Some(&status(VolumePhase::Ready, r.clone())),
        &|_| true,
    );
    assert_eq!(s.quorum_lost.message, "no quorum on n2, n3");
    r[2].in_use = false;

    // One side StandAlone is a disconnect, not a split brain.
    let mut r = healthy();
    r[0].peers.insert("n2".into(), "StandAlone".into());
    let s = aggregate(
        G,
        &two,
        Some(&status(VolumePhase::Ready, r.clone())),
        &|_| true,
    );
    assert_eq!(s.split_brain.status, FALSE);
    assert_eq!(s.phase, VolumePhase::Degraded);
    r[1].peers.insert("n1".into(), "standalone".into());
    let s = aggregate(
        G,
        &two,
        Some(&status(VolumePhase::Ready, r.clone())),
        &|_| true,
    );
    assert_eq!(s.split_brain.status, TRUE);
    assert_eq!(s.split_brain.reason, reason::SPLIT_BRAIN);
    assert!(
        s.split_brain.message.contains("n1 and n2"),
        "{}",
        s.split_brain.message
    );
    assert_eq!(s.ready.status, FALSE);
    // An unreachable side reports nothing current.
    let s = aggregate_nodes(
        G,
        &two,
        Some(&status(VolumePhase::Ready, r)),
        &Nodes {
            ready: &|_| true,
            reachable: &|n| n != "n2",
            evicting: &[],
            alive_across: &|_, _| true,
        },
        &BTreeSet::new(),
        None,
    );
    assert_eq!(s.split_brain.status, FALSE);
}

#[test]
fn unreachable_nodes() {
    let two = two_with_tb();
    let nodes = Nodes {
        ready: &|_| true,
        reachable: &|n| n != "n2",
        evicting: &[],
        alive_across: &|_, _| true,
    };
    let s = aggregate_nodes(
        G,
        &two,
        Some(&status(VolumePhase::Ready, healthy())),
        &nodes,
        &BTreeSet::new(),
        None,
    );
    assert_eq!(s.phase, VolumePhase::Degraded);
    assert_eq!(s.ready.status, FALSE);
    assert_eq!(s.ready.reason, reason::NODE_UNREACHABLE);
    assert_eq!(s.degraded.status, TRUE);
    assert_eq!(s.degraded.reason, reason::NODE_UNREACHABLE);
    assert_eq!(s.degraded.message, "unknown (agent unreachable): n2");
    // n2's stale entry no longer feeds primary or usableBytes.
    let mut r = healthy();
    r[0].in_use = false;
    r[1].in_use = true;
    r[1].size_bytes = Some(G / 2);
    let s = aggregate_nodes(
        G,
        &two,
        Some(&status(VolumePhase::Ready, r.clone())),
        &nodes,
        &BTreeSet::new(),
        None,
    );
    assert_eq!(s.primary, None);
    assert_eq!(s.usable_bytes, Some(G));
    r[0].in_use = true;
    let s = aggregate_nodes(
        G,
        &two,
        Some(&status(VolumePhase::Ready, r)),
        &nodes,
        &BTreeSet::new(),
        None,
    );
    assert_eq!(s.primary.as_deref(), Some("n1"));
    // Never Ready yet: Provisioning, but Degraded already says why.
    let s = aggregate_nodes(
        G,
        &two,
        Some(&status(VolumePhase::Provisioning, healthy())),
        &nodes,
        &BTreeSet::new(),
        None,
    );
    assert_eq!(s.phase, VolumePhase::Provisioning);
    assert_eq!(s.degraded.status, TRUE);
    // The only diskful replica unreachable.
    let one = assignment(&[("n2", Role::Diskful)]);
    let s = aggregate_nodes(
        G,
        &one,
        Some(&status(
            VolumePhase::Ready,
            vec![entry("n2", true, "UpToDate", G, true)],
        )),
        &nodes,
        &BTreeSet::new(),
        None,
    );
    assert_eq!(s.ready.status, FALSE);
    assert_eq!(s.ready.reason, reason::NODE_UNREACHABLE);
}

#[test]
fn diskless_attachments_do_not_gate_ready() {
    let mut two = two_with_tb();
    two.replicas.push(AssignedReplica {
        node: "n4".into(),
        pool: None,
        node_id: 3,
        port: None,
        address: None,
        role: Role::Diskless,
    });
    let s = aggregate(
        G,
        &two,
        Some(&status(VolumePhase::Ready, healthy())),
        &|n| n != "n4",
    );
    assert_eq!(s.phase, VolumePhase::Ready);
}

#[test]
fn attachments_converge() {
    let mut two = two_with_tb();
    for (i, r) in two.replicas.iter_mut().enumerate() {
        r.port = Some(11000 + u16::try_from(i).unwrap());
    }
    let other = Assignment {
        replicas: vec![AssignedReplica {
            node: "n4".into(),
            pool: Some("p".into()),
            node_id: 0,
            port: Some(11000),
            address: None,
            role: Role::Diskful,
        }],
        minor: Some(50001),
        secret: None,
        initial_up_to_date_node: None,
    };
    let used = Used::from_assignments([&two, &other]);
    let att = |n: &[&str]| n.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    // Nodes with a diskful or tiebreaker replica need nothing.
    assert_eq!(
        converge_attachments(&two, &att(&["n1", "n3"]), &[], &[], &used),
        (None, vec![])
    );
    let a = converge_attachments(&two, &att(&["n4"]), &[], &[], &used)
        .0
        .unwrap();
    let added = a.replicas.last().unwrap();
    assert_eq!(
        (
            added.node.as_str(),
            added.node_id,
            added.port,
            added.role,
            &added.pool
        ),
        ("n4", 3, Some(11001), Role::Diskless, &None)
    );
    assert_eq!(a.replicas[..3], two.replicas[..]);
    assert_eq!(
        converge_attachments(&a, &att(&["n4"]), &[], &[], &used),
        (None, vec![])
    );
    // Unpublished (or a missed unpublish): the diskless entry goes, the
    // tiebreaker stays.
    let back = converge_attachments(&a, &[], &[], &[], &used).0.unwrap();
    assert_eq!(back, two);
    // spec.evict: no new diskless entry; an attached one is a running
    // workload and stays until the attachment goes.
    assert_eq!(
        converge_attachments(&two, &att(&["n4"]), &att(&["n4"]), &[], &used),
        (None, vec![])
    );
    assert_eq!(
        converge_attachments(&a, &att(&["n4"]), &att(&["n4"]), &[], &used),
        (None, vec![])
    );
    let back = converge_attachments(&a, &[], &att(&["n4"]), &[], &used)
        .0
        .unwrap();
    assert_eq!(back, two);
    // Evicted, its agent down: the diskful replica is still there.
    let left = entry("n4", true, "UpToDate", G, false);
    let (next, failed) =
        converge_attachments(&two, &att(&["n4"]), &[], std::slice::from_ref(&left), &used);
    assert_eq!(next, None);
    assert_eq!(failed[0].reason, AttachmentErrorReason::Departing);
    // A diskless one on its way out is taken over.
    let left = entry("n4", true, "Diskless", 0, false);
    let (next, failed) =
        converge_attachments(&two, &att(&["n4"]), &[], std::slice::from_ref(&left), &used);
    assert_eq!((next, failed), (Some(a), vec![]));
}

#[test]
fn attachment_failures_name_the_node() {
    let mut a = two_with_tb();
    a.replicas.push(AssignedReplica {
        node: "n9".into(),
        pool: None,
        node_id: 3,
        port: Some(11000),
        address: None,
        role: Role::Diskless,
    });
    let full: Vec<Assignment> = model::keys::PORT_RANGE
        .map(|port| Assignment {
            replicas: vec![AssignedReplica {
                node: "n5".into(),
                pool: Some("p".into()),
                node_id: 0,
                port: Some(port),
                address: None,
                role: Role::Diskful,
            }],
            minor: None,
            secret: None,
            initial_up_to_date_node: None,
        })
        .collect();
    let used = Used::from_assignments(&full);
    let att = ["n4".to_owned(), "n5".to_owned(), "n6".to_owned()];
    let (next, failed) = converge_attachments(&a, &att, &[], &[], &used);
    let next = next.unwrap();
    // n9 is detached: gone, and its node id 3 waits for a later write.
    let ids: Vec<(&str, u8)> = next
        .replicas
        .iter()
        .map(|r| (r.node.as_str(), r.node_id))
        .collect();
    assert_eq!(ids, [("n1", 0), ("n2", 1), ("n3", 2), ("n4", 4), ("n6", 5)]);
    assert_eq!(failed.len(), 1);
    assert_eq!(
        (failed[0].node.as_str(), failed[0].reason),
        ("n5", AttachmentErrorReason::NoPort)
    );
    assert!(
        failed[0].message.contains("on n5:"),
        "{}",
        failed[0].message
    );

    // At the node id limit, a detached entry's id goes to the add one
    // write later.
    let mut crowded = two_with_tb();
    crowded.replicas = (0..=model::keys::NODE_ID_MAX)
        .map(|id| AssignedReplica {
            node: format!("m{id}"),
            pool: None,
            node_id: id,
            port: Some(11000),
            address: None,
            role: if id == 7 {
                Role::Diskless
            } else {
                Role::Diskful
            },
        })
        .collect();
    let (next, failed) = converge_attachments(&crowded, &["n5".into()], &[], &[], &Used::default());
    assert_eq!(failed[0].reason, AttachmentErrorReason::TooManyPeers);
    let (next, failed) =
        converge_attachments(&next.unwrap(), &["n5".into()], &[], &[], &Used::default());
    assert!(failed.is_empty(), "{failed:?}");
    let added = next.unwrap();
    assert!(
        added
            .replicas
            .iter()
            .any(|r| r.node == "n5" && r.node_id == 7)
    );
    // Every id held: n5 fails alone, and the detached entry still goes.
    crowded.replicas[7].role = Role::Diskful;
    crowded.replicas[8].role = Role::Diskless;
    let attached = ["m8".to_owned(), "n5".to_owned()];
    let (next, failed) = converge_attachments(&crowded, &attached, &[], &[], &Used::default());
    assert_eq!(next, None);
    assert_eq!(
        (failed[0].node.as_str(), failed[0].reason),
        ("n5", AttachmentErrorReason::TooManyPeers)
    );
    let (next, failed) = converge_attachments(
        &crowded,
        &["n5".into(), "n6".into()],
        &[],
        &[],
        &Used::default(),
    );
    assert_eq!(failed.len(), 2, "m8's id waits a write: {failed:?}");
    assert!(next.unwrap().replicas.iter().all(|r| r.node != "m8"));
}

fn spec_of(volume: &str) -> model::SnapshotSpec {
    model::SnapshotSpec {
        volume: volume.into(),
        volume_uid: Some(format!("uid-{volume}")),
    }
}

#[test]
fn a_source_binds_only_the_snapshot_of_its_uid() {
    let (v, snap, _) = restore_case(1, 10 * G);
    let src = v.spec.source.clone().unwrap();
    assert!(matches!(bound_snapshot(&src, Some(&snap)), Ok(Some(_))));
    assert!(matches!(bound_snapshot(&src, None), Ok(None)));
    let mut other = snap.clone();
    other.metadata.uid = Some("uid-t".into());
    let Err(Placement::Wait(c)) = bound_snapshot(&src, Some(&other)) else {
        panic!("another uid must wait");
    };
    assert_eq!(c.reason, reason::SNAPSHOT_UID_MISMATCH);
    assert_eq!(
        c.message,
        "snapshot s has uid uid-t, the source names uid-s"
    );
    let legacy = model::VolumeSource {
        snapshot_uid: None,
        ..src
    };
    let Err(Placement::Fail(c)) = bound_snapshot(&legacy, Some(&snap)) else {
        panic!("a source without a uid must fail");
    };
    assert_eq!(c.reason, reason::SNAPSHOT_UID_MISMATCH);
}

#[test]
fn snapshot_rounds_that_block_eviction() {
    let mut snap = Snapshot::new("s", spec_of("v"));
    assert!(!round_running(&snap), "no status yet");
    snap.metadata.finalizers = Some(vec![model::keys::FINALIZER_SNAPSHOT.into()]);
    assert!(round_running(&snap), "status lost: maybe mid round");
    for (phase, running) in [
        (SnapshotPhase::Pending, false),
        (SnapshotPhase::Suspending, true),
        (SnapshotPhase::Taking, true),
        (SnapshotPhase::Ready, false),
        (SnapshotPhase::Failed, false),
        (SnapshotPhase::Deleting, false),
    ] {
        snap.status = Some(model::SnapshotStatus {
            phase: Some(phase),
            ..model::SnapshotStatus::default()
        });
        assert_eq!(round_running(&snap), running, "{phase:?}");
    }
}

/// A discovery may have started mid round: it counts as one until
/// every agent's own deadline passed.
#[test]
fn a_fresh_discovery_counts_as_a_round_until_the_freeze_bound() {
    let since = k8s_openapi::jiff::Timestamp::from_second(1_000_000).unwrap();
    let mut snap = Snapshot::new("s", spec_of("v"));
    snap.status = Some(model::SnapshotStatus {
        phase: Some(SnapshotPhase::Discovering),
        phase_since: Some(Time(since)),
        ..model::SnapshotStatus::default()
    });
    let bound = model::snapshot::RESUME_AFTER + model::snapshot::CLOCK_MARGIN;
    let at =
        |d: std::time::Duration| since + k8s_openapi::jiff::SignedDuration::try_from(d).unwrap();
    assert!(round_running_at(&snap, at(std::time::Duration::ZERO)));
    assert!(round_running_at(
        &snap,
        at(bound.saturating_sub(std::time::Duration::from_secs(1)))
    ));
    assert!(!round_running_at(&snap, at(bound)));
    // A round it holds looks again when the bound ends.
    let s = std::time::Duration::from_secs;
    assert_eq!(
        lost_freeze_left(&snap, at(s(200))),
        bound.checked_sub(s(200))
    );
    assert_eq!(lost_freeze_left(&snap, at(bound + s(1))), Some(s(0)));
    snap.status.as_mut().unwrap().phase_since = None;
    assert_eq!(lost_freeze_left(&snap, at(bound)), None);
    assert!(round_running_at(&snap, at(bound)), "no start yet");
}

#[test]
fn primary_only_from_the_assignment() {
    // n0 is no longer assigned, its agent not caught up yet; its name
    // sorts first, so the smallest-name rule alone would pick it.
    let two = two_with_tb();
    let mut r = healthy();
    r[0].in_use = false;
    r.push(entry("n0", true, "Diskless", G, true));
    let st = status(VolumePhase::Ready, r.clone());
    let s = aggregate(G, &two, Some(&st), &|_| true);
    assert_eq!(s.primary, None);
    r[1].in_use = true;
    let st = status(VolumePhase::Ready, r);
    let s = aggregate(G, &two, Some(&st), &|_| true);
    assert_eq!(s.primary.as_deref(), Some("n2"));
}

#[test]
fn entries_outside_the_assignment_are_ignored() {
    // n2 was evicted: out of the assignment, its stale entry still in use.
    let a = assignment(&[
        ("n1", Role::Diskful),
        ("n4", Role::Diskful),
        ("n3", Role::Tiebreaker),
    ]);
    let mut n4 = entry("n4", true, "UpToDate", G, false);
    n4.peers = [("n1".to_owned(), "Connected".to_owned())].into();
    let mut n1 = entry("n1", true, "UpToDate", G, false);
    n1.peers = [("n4".to_owned(), "Connected".to_owned())].into();
    let st = status(
        VolumePhase::Degraded,
        vec![
            n1,
            entry("n2", true, "UpToDate", G, true),
            entry("n3", true, "Diskless", 0, false),
            n4,
        ],
    );
    let s = aggregate_nodes(
        G,
        &a,
        Some(&st),
        &Nodes {
            ready: &|_| true,
            reachable: &|n| n != "n2",
            evicting: &[],
            alive_across: &|_, _| true,
        },
        &BTreeSet::new(),
        None,
    );
    assert_eq!(s.phase, VolumePhase::Ready);
    assert_eq!(s.degraded.status, FALSE);
    assert_eq!(s.primary, None);
}

#[test]
fn a_restore_of_a_lost_image_fails_one_still_discovering_waits() {
    let mut snap = Snapshot::new("s", spec_of("v"));
    snap.status = Some(model::SnapshotStatus {
        phase: Some(SnapshotPhase::Lost),
        last_error: Some("no copy on any node with a Pool".into()),
        ..model::SnapshotStatus::default()
    });
    let Err(Placement::Fail(c)) = ready_snapshot(Some(&snap), "s") else {
        panic!("a Lost image fails its restore");
    };
    assert_eq!(c.reason, reason::SNAPSHOT_LOST);
    assert!(c.message.contains("no copy"), "{}", c.message);
    snap.status.as_mut().unwrap().phase = Some(SnapshotPhase::Discovering);
    let Err(Placement::Wait(c)) = ready_snapshot(Some(&snap), "s") else {
        panic!("a discovery is waited for");
    };
    assert_eq!(c.reason, reason::SNAPSHOT_NOT_READY);
    // Ready without its size lost its status: waited for, never used.
    let st = snap.status.as_mut().unwrap();
    st.phase = Some(SnapshotPhase::Ready);
    st.acks = vec![holder_ack("n1", SnapshotPhase::Taking, "p1")];
    let Err(Placement::Wait(c)) = ready_snapshot(Some(&snap), "s") else {
        panic!("a lost status is waited for");
    };
    assert_eq!(c.reason, reason::SNAPSHOT_NOT_READY);
    snap.status.as_mut().unwrap().size_bytes = Some(G);
    assert!(ready_snapshot(Some(&snap), "s").is_ok());
}

/// The live read decides a Lost restore: only the Snapshot of the
/// source's uid, still Lost.
#[test]
fn a_restore_fails_on_a_live_read_of_its_snapshot_still_lost() {
    let mut snap = Snapshot::new("s", spec_of("v"));
    snap.metadata.uid = Some("uid-s".into());
    snap.status = Some(model::SnapshotStatus {
        phase: Some(SnapshotPhase::Lost),
        ..model::SnapshotStatus::default()
    });
    let src = model::VolumeSource {
        snapshot: "s".into(),
        snapshot_uid: Some("uid-s".into()),
    };
    assert!(lost_source(&src, Some(&snap)));
    assert!(!lost_source(&src, None), "gone");
    let other = model::VolumeSource {
        snapshot_uid: Some("uid-other".into()),
        ..src.clone()
    };
    assert!(!lost_source(&other, Some(&snap)), "another uid");
    // The phase cleared by hand: a new discovery, no failure.
    snap.status.as_mut().unwrap().phase = None;
    assert!(!lost_source(&src, Some(&snap)));
}

/// The ack of a holder copy in `pool`, with the tag values of its take.
fn holder_ack(node: &str, phase: SnapshotPhase, pool: &str) -> model::SnapshotAck {
    model::SnapshotAck {
        taken_pool: Some(pool.into()),
        tag_size_bytes: Some(G),
        tag_source_replicas: Some(2),
        ok: true,
        ..model::SnapshotAck::new(node, phase)
    }
}

#[test]
fn holders_from_acks() {
    let failed = model::SnapshotAck {
        ok: false,
        ..holder_ack("n3", SnapshotPhase::Taking, "p3")
    };
    let before_tags = model::SnapshotAck {
        tag_size_bytes: None,
        tag_source_replicas: None,
        ..holder_ack("n5", SnapshotPhase::Taking, "p5")
    };
    let mut snap = Snapshot::new("s", spec_of("v"));
    snap.status = Some(model::SnapshotStatus {
        acks: vec![
            holder_ack("n2", SnapshotPhase::Taking, "p2"),
            holder_ack("n1", SnapshotPhase::Taking, "p1"),
            // A later failed ack still says where the copy lives.
            failed,
            model::SnapshotAck {
                ok: true,
                ..model::SnapshotAck::new("n4", SnapshotPhase::Taking)
            },
            before_tags,
        ],
        ..model::SnapshotStatus::default()
    });
    assert_eq!(
        snapshot_holders(&snap),
        [
            ("n1".to_owned(), "p1".to_owned()),
            ("n2".to_owned(), "p2".to_owned()),
            ("n3".to_owned(), "p3".to_owned())
        ]
    );
}

#[test]
fn holders_of_a_snapshot_an_older_version_made_ready() {
    // Its acks carry a phase this version removed; the copies are there.
    let mut snap = Snapshot::new("s", spec_of("v"));
    snap.status = Some(model::SnapshotStatus {
        phase: Some(SnapshotPhase::Ready),
        acks: vec![holder_ack("n1", SnapshotPhase::Unknown, "p1")],
        ..model::SnapshotStatus::default()
    });
    assert_eq!(
        snapshot_holders(&snap),
        [("n1".to_owned(), "p1".to_owned())]
    );
}

fn restore_case(replicas: u32, size: u64) -> (Volume, Snapshot, Vec<placer::PoolView>) {
    let ack = |node: &str, pool: &str| holder_ack(node, SnapshotPhase::Ready, pool);
    let mut snap = Snapshot::new("s", spec_of("v"));
    snap.metadata.uid = Some("uid-s".into());
    snap.status = Some(model::SnapshotStatus {
        phase: Some(SnapshotPhase::Ready),
        size_bytes: Some(10 * G),
        acks: vec![ack("n1", "p1"), ack("n2", "p2")],
        ..model::SnapshotStatus::default()
    });
    let mut v = Volume::new(
        "r",
        model::VolumeSpec {
            size_bytes: size,
            replicas,
            tier: "fast".into(),
            pool: None,
            node: None,
            access_mode: model::AccessMode::ReadWriteOnce,
            attachments: Vec::new(),
            evict: Vec::new(),
            source: Some(model::VolumeSource {
                snapshot: "s".into(),
                snapshot_uid: Some("uid-s".into()),
            }),
            resolve: None,
            assignment: None,
        },
    );
    v.metadata.generation = Some(1);
    let view = |node: &str, pool: &str| placer::PoolView {
        name: pool.into(),
        node: node.into(),
        tier: "fast".into(),
        live: true,
        available: true,
        total_bytes: 100 * G,
        free_bytes: 100 * G,
        committed_bytes: 80 * G,
        overcommit_percent: 100,
        reserve_percent: 0,
    };
    (v, snap, vec![view("n1", "p1"), view("n2", "p2")])
}

fn holders_of(r: Result<Vec<placer::Chosen>, Placement>) -> Result<Vec<String>, String> {
    match r {
        Ok(c) => Ok(c.into_iter().map(|c| c.node).collect()),
        Err(Placement::Wait(c) | Placement::Fail(c)) => Err(c.message),
        Err(Placement::Assign(_)) => unreachable!(),
    }
}

#[test]
fn restore_holders_must_be_usable() {
    let (v, snap, mut views) = restore_case(2, 10 * G);
    let got = |views: &[placer::PoolView]| {
        holders_of(restore_holders(&v, Some(&snap), "s", views, &|_| true))
    };
    assert_eq!(got(&views), Ok(vec!["n1".into(), "n2".into()]));
    views[0].live = false;
    let why = got(&views).unwrap_err();
    assert!(why.contains("holder n1/p1 is not usable"), "{why}");
    views[0].live = true;
    views[1].available = false;
    assert!(got(&views).unwrap_err().contains("n2/p2"));
    assert!(got(&views[..1]).unwrap_err().contains("n2/p2"));
    // A local restore takes the first usable holder.
    let (mut v, snap, mut views) = restore_case(1, 10 * G);
    views[0].live = false;
    let got = |v: &Volume, views: &[placer::PoolView]| {
        holders_of(restore_holders(v, Some(&snap), "s", views, &|_| true))
    };
    assert_eq!(got(&v, &views), Ok(vec!["n2".into()]));
    views[1].live = false;
    assert!(got(&v, &views).unwrap_err().contains("holder n1/p1"));
    // A full one is passed over.
    for w in &mut views {
        w.live = true;
    }
    views[0].free_bytes = 0;
    assert_eq!(got(&v, &views), Ok(vec!["n2".into()]));
    views[1].free_bytes = 0;
    assert!(got(&v, &views).unwrap_err().starts_with("pool n1/p1: room"));
    views[0].live = false;
    // Pinned to a node: only that holder.
    views[1].live = true;
    v.spec.node = Some("n1".into());
    assert!(got(&v, &views).unwrap_err().contains("holder n1/p1"));
    v.spec.node = Some("n3".into());
    assert!(got(&v, &views).unwrap_err().contains("pinned to n3/any"));
}

#[test]
fn restore_is_charged_at_full_size_on_each_holder() {
    // Each pool has 20 GiB of room; the snapshot holds 10 GiB, which
    // buys nothing: every replica but one fills in full.
    let (v, snap, mut views) = restore_case(2, 20 * G);
    let got = |views: &[placer::PoolView]| {
        holders_of(restore_holders(&v, Some(&snap), "s", views, &|_| true))
    };
    assert!(got(&views).is_ok());
    views[1].committed_bytes += 1;
    let why = got(&views).unwrap_err();
    assert!(why.starts_with("pool n2/p2: room"), "{why}");
    // A restore at the snapshot's size needs its full size too.
    let (v, snap, mut views) = restore_case(1, 10 * G);
    views[0].committed_bytes = 95 * G;
    views.truncate(1);
    let why = holders_of(restore_holders(&v, Some(&snap), "s", &views, &|_| true)).unwrap_err();
    assert!(
        why.contains("a replica of 10737418240 bytes needed"),
        "{why}"
    );
    // Placed, it counts at full size like any volume.
    let mut placed = v.clone();
    placed.spec.assignment = Some(Assignment {
        replicas: vec![AssignedReplica {
            node: "n1".into(),
            pool: Some("p1".into()),
            node_id: 0,
            port: None,
            address: None,
            role: Role::Diskful,
        }],
        minor: None,
        secret: None,
        initial_up_to_date_node: None,
    });
    let usage = crate::pool::usage(&[std::sync::Arc::new(placed)], &Memory::default());
    assert_eq!(
        usage[&("n1".to_owned(), "p1".to_owned())],
        [("r".to_owned(), 10 * G)]
    );
}

#[test]
fn restore_holders_skip_gone_nodes() {
    let not_n1 = |n: &str| n != "n1";
    let (v, snap, views) = restore_case(1, 10 * G);
    let got = holders_of(restore_holders(&v, Some(&snap), "s", &views, &not_n1));
    assert_eq!(got, Ok(vec!["n2".into()]));
    let (v, snap, views) = restore_case(2, 10 * G);
    let why = holders_of(restore_holders(&v, Some(&snap), "s", &views, &not_n1)).unwrap_err();
    assert_eq!(why, "snapshot holders 1, replicas 2");
}

#[test]
fn a_snapshot_taken_before_tags_is_refused() {
    type Edit = fn(&mut model::SnapshotAck);
    let edits: [Edit; 2] = [
        |a| {
            a.tag_size_bytes = None;
            a.tag_source_replicas = None;
        },
        |a| a.taken_pool = None,
    ];
    for edit in edits {
        let (v, mut snap, views) = restore_case(2, 10 * G);
        snap.status.as_mut().unwrap().acks.iter_mut().for_each(edit);
        let Err(Placement::Fail(c)) = restore_holders(&v, Some(&snap), "s", &views, &|_| true)
        else {
            panic!("never restorable");
        };
        assert_eq!(c.reason, reason::UNSUPPORTED_RESTORE);
        assert!(
            c.message.contains("before snapshot LV tags"),
            "{}",
            c.message
        );
    }
}

#[test]
fn split_brain_latches_until_connected() {
    let two = two_with_tb();
    let all = Nodes {
        ready: &|_| true,
        reachable: &|_| true,
        evicting: &[],
        alive_across: &|_, _| true,
    };
    let with = |a: &str, b: &str| {
        let mut r = healthy();
        r[0].peers.insert("n2".into(), a.into());
        r[1].peers.insert("n1".into(), b.into());
        status(VolumePhase::Degraded, r)
    };
    let s = aggregate_nodes(
        G,
        &two,
        Some(&with("StandAlone", "StandAlone")),
        &all,
        &BTreeSet::new(),
        None,
    );
    let latched = s.split_pairs.clone();
    assert_eq!(latched, BTreeSet::from([SplitPair::new("n2", "n1")]));
    // The agent re-adjusts: DRBD cycles through Connecting.
    for (a, b) in [
        ("Connecting", "StandAlone"),
        ("Connecting", "Connecting"),
        ("Connected", "Connecting"),
    ] {
        let s = aggregate_nodes(G, &two, Some(&with(a, b)), &all, &latched, None);
        assert_eq!(s.split_brain.status, TRUE, "{a}/{b}");
        assert_eq!(s.split_pairs, latched);
        // Without the latch the same report is no split brain.
        let s = aggregate_nodes(G, &two, Some(&with(a, b)), &all, &BTreeSet::new(), None);
        assert_eq!(s.split_brain.status, FALSE, "{a}/{b}");
    }
    // An unreachable side keeps the latch.
    let s = aggregate_nodes(
        G,
        &two,
        Some(&with("Connected", "Connected")),
        &Nodes {
            ready: &|_| true,
            reachable: &|n| n != "n1",
            evicting: &[],
            alive_across: &|_, _| true,
        },
        &latched,
        None,
    );
    assert_eq!(s.split_brain.status, TRUE);
    let s = aggregate_nodes(
        G,
        &two,
        Some(&with("Connected", "Connected")),
        &all,
        &latched,
        None,
    );
    assert_eq!(s.split_brain.status, FALSE);
    assert!(s.split_pairs.is_empty());
}

#[test]
fn initialized_signal() {
    let mut two = two_with_tb();
    two.minor = Some(50000);
    let init = |r: &[ReplicaStatus], nodes: &Nodes<'_>| {
        let st = status(VolumePhase::Provisioning, r.to_vec());
        aggregate_nodes(G, &two, Some(&st), nodes, &BTreeSet::new(), None).initialized
    };
    let all = Nodes {
        ready: &|_| true,
        reachable: &|_| true,
        evicting: &[],
        alive_across: &|_, _| true,
    };
    let mut r = healthy();
    r[0].disk_state = Some("Inconsistent".into());
    r[1].disk_state = Some("Inconsistent".into());
    assert!(!init(&r, &all));
    // One UpToDate diskful replica is not enough any more.
    r[0].disk_state = Some("UpToDate".into());
    assert!(!init(&r, &all));
    r[1].disk_state = Some("UpToDate".into());
    assert!(init(&r, &all));
    let mut d = r.clone();
    d[1].peers.insert("n1".into(), "Connecting".into());
    assert!(!init(&d, &all));
    // The tiebreaker must be present too (phase Ready).
    assert!(!init(&r[..2], &all));
    let stale = Nodes {
        ready: &|_| true,
        reachable: &|n| n != "n2",
        evicting: &[],
        alive_across: &|_, _| true,
    };
    assert!(!init(&r, &stale));
    // Below its size before the first Ready (a restore growing from its
    // snapshot's size): not Ready, not initialized.
    let st = status(VolumePhase::Provisioning, r.clone());
    let s = aggregate(2 * G, &two, Some(&st), &|_| true);
    assert_eq!(
        (s.phase, s.ready.status, s.ready.reason),
        (VolumePhase::Provisioning, FALSE, reason::RESIZING)
    );
    assert!(!s.initialized);
    // Once Ready, an expand keeps it Ready.
    let st = status(VolumePhase::Ready, r.clone());
    let s = aggregate(2 * G, &two, Some(&st), &|_| true);
    assert_eq!(
        (s.phase, s.ready.reason),
        (VolumePhase::Ready, reason::RESIZING)
    );
    assert!(s.initialized);
    // replicas 1: present from a fresh agent.
    let one = assignment(&[("n1", Role::Diskful)]);
    let st = status(
        VolumePhase::Provisioning,
        vec![entry("n1", true, "UpToDate", G, false)],
    );
    assert!(aggregate(G, &one, Some(&st), &|_| true).initialized);
    let st = status(
        VolumePhase::Provisioning,
        vec![entry("n1", false, "UpToDate", G, false)],
    );
    assert!(!aggregate(G, &one, Some(&st), &|_| true).initialized);
    assert!(!aggregate(G, &one, None, &|_| true).initialized);
}

#[test]
fn initialized_at_survives_a_lagging_store() {
    let t = |s: i64| Time(k8s_openapi::jiff::Timestamp::from_second(s).unwrap());
    // Written by this process, store copy from before the write.
    assert_eq!(carry_initialized(Some(&t(10)), None, None), Some(t(10)));
    assert_eq!(
        carry_initialized(Some(&t(10)), None, Some(t(20))),
        Some(t(10))
    );
    // After a restart the store is the source.
    assert_eq!(
        carry_initialized(None, Some(&t(5)), Some(t(20))),
        Some(t(5))
    );
    assert_eq!(carry_initialized(None, None, Some(t(20))), Some(t(20)));
    assert_eq!(carry_initialized(None, None, None), None);
}

#[test]
fn primary_prefers_the_current_generation() {
    let two = two_with_tb();
    let mut r = healthy();
    // n1 listed first but written before the failover; n2 is current.
    r[0].in_use = true;
    r[0].observed_generation = Some(3);
    r[1].in_use = true;
    r[1].observed_generation = Some(4);
    let st = status(VolumePhase::Ready, r);
    let all = Nodes {
        ready: &|_| true,
        reachable: &|_| true,
        evicting: &[],
        alive_across: &|_, _| true,
    };
    let s = aggregate_nodes(G, &two, Some(&st), &all, &BTreeSet::new(), Some(4));
    assert_eq!(s.primary.as_deref(), Some("n2"));
    // No entry at the current generation: the smallest node name.
    let s = aggregate_nodes(G, &two, Some(&st), &all, &BTreeSet::new(), Some(5));
    assert_eq!(s.primary.as_deref(), Some("n1"));
}

#[test]
fn primary_is_the_smallest_in_use_node() {
    let mut a = two_with_tb();
    a.replicas.push(AssignedReplica {
        node: "n0".into(),
        pool: None,
        node_id: 3,
        port: None,
        address: None,
        role: Role::Diskless,
    });
    let mut r = healthy();
    let mut n0 = entry("n0", true, "Diskless", G, true);
    n0.observed_generation = Some(4);
    r[0].in_use = false;
    r[1].in_use = true;
    r[1].observed_generation = Some(4);
    // ReadWriteMany: n2 wrote first, n0 later; list order must not decide.
    let all = Nodes {
        ready: &|_| true,
        reachable: &|_| true,
        evicting: &[],
        alive_across: &|_, _| true,
    };
    for order in [[1, 3], [3, 1]] {
        let mut list: Vec<ReplicaStatus> = r.clone();
        list.push(n0.clone());
        let list = order.iter().map(|i| list[*i].clone()).collect();
        let st = status(VolumePhase::Ready, list);
        let s = aggregate_nodes(G, &a, Some(&st), &all, &BTreeSet::new(), Some(4));
        assert_eq!(s.primary.as_deref(), Some("n0"), "{order:?}");
    }
    // An unreachable in-use entry is left out.
    let mut list = r.clone();
    list.push(n0);
    let st = status(VolumePhase::Ready, list);
    let s = aggregate_nodes(
        G,
        &a,
        Some(&st),
        &Nodes {
            ready: &|_| true,
            reachable: &|n| n != "n0",
            evicting: &[],
            alive_across: &|_, _| true,
        },
        &BTreeSet::new(),
        Some(4),
    );
    assert_eq!(s.primary.as_deref(), Some("n2"));
}

use super::*;
use model::Resolve;
use model::keys::NODE_ID_MAX;

const G: u64 = 1 << 30;

fn rep(node: &str, id: u8, port: u16, role: Role) -> AssignedReplica {
    AssignedReplica {
        node: node.into(),
        pool: (role == Role::Diskful).then(|| format!("p-{node}")),
        node_id: id,
        port: Some(port),
        address: None,
        role,
    }
}

/// n1 and n2 diskful, n3 tiebreaker.
fn two() -> Assignment {
    Assignment {
        replicas: vec![
            rep("n1", 0, 11000, Role::Diskful),
            rep("n2", 1, 11000, Role::Diskful),
            rep("n3", 2, 11000, Role::Tiebreaker),
        ],
        minor: Some(50000),
        secret: Some("s".into()),
        initial_up_to_date_node: Some("n1".into()),
    }
}

fn view(node: &str, free: u64) -> placer::PoolView {
    placer::PoolView {
        name: format!("p-{node}"),
        node: node.into(),
        tier: "fast".into(),
        live: true,
        available: true,
        total_bytes: 100 * G,
        free_bytes: free,
        committed_bytes: 0,
        overcommit_percent: 100,
        reserve_percent: 5,
    }
}

fn spec(evict: &[&str]) -> VolumeSpec {
    VolumeSpec {
        size_bytes: G,
        replicas: 2,
        tier: "fast".into(),
        pool: None,
        node: None,
        access_mode: model::AccessMode::ReadWriteOnce,
        attachments: Vec::new(),
        evict: evict.iter().map(|s| (*s).to_owned()).collect(),
        source: None,
        resolve: None,
        assignment: None,
    }
}

fn up(node: &str, in_use: bool) -> ReplicaStatus {
    ReplicaStatus {
        node: node.into(),
        present: true,
        disk_state: Some("UpToDate".into()),
        in_use,
        quorum: Some(true),
        ..ReplicaStatus::default()
    }
}

fn tb(node: &str) -> ReplicaStatus {
    ReplicaStatus {
        node: node.into(),
        present: true,
        disk_state: Some("Diskless".into()),
        ..ReplicaStatus::default()
    }
}

struct Case {
    spec: VolumeSpec,
    a: Assignment,
    entries: Vec<ReplicaStatus>,
    initialized: bool,
    split: Vec<(&'static str, &'static str)>,
    healthy: bool,
    cordoned: Vec<&'static str>,
    snapshot: Option<&'static str>,
    stale: Vec<&'static str>,
    /// Nodes whose Node object is gone.
    gone: Vec<&'static str>,
    views: Vec<placer::PoolView>,
    ready: Vec<String>,
    used: Used,
}

impl Case {
    fn new(evict: &[&str]) -> Self {
        let a = two();
        let used = Used::from_assignments([&a]);
        Self {
            spec: spec(evict),
            entries: vec![up("n1", true), up("n2", false), tb("n3")],
            a,
            initialized: true,
            split: Vec::new(),
            healthy: true,
            cordoned: Vec::new(),
            snapshot: None,
            stale: Vec::new(),
            gone: Vec::new(),
            views: vec![view("n1", 50 * G), view("n2", 50 * G), view("n4", 50 * G)],
            ready: ["n1", "n2", "n3", "n4", "n5"]
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
            used,
        }
    }

    fn decide(&self) -> Step {
        let stale = self.stale.clone();
        let fresh = move |n: &str| !stale.contains(&n);
        let gone = self.gone.clone();
        let exists = move |n: &str| !gone.contains(&n);
        // As in production: liveness folds in a fresh agent and the Node.
        let live: Vec<String> = self
            .ready
            .iter()
            .filter(|n| fresh(n) && exists(n))
            .cloned()
            .collect();
        let views: Vec<placer::PoolView> = self
            .views
            .iter()
            .map(|v| placer::PoolView {
                live: v.live && live.contains(&v.node),
                ..v.clone()
            })
            .collect();
        let pairs = self
            .split
            .iter()
            .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
            .collect();
        decide(&Input {
            name: "vol",
            spec: &self.spec,
            assignment: &self.a,
            entries: &self.entries,
            initialized: self.initialized,
            split_pairs: &pairs,
            ready: self.healthy,
            snapshot_in_progress: self.snapshot,
            fresh: &fresh,
            node_exists: &exists,
            cordoned: &|n| self.cordoned.contains(&n),
            views: &views,
            live_nodes: &live,
            used: &self.used,
        })
    }
}

fn message(s: &Step) -> &str {
    match s {
        Step::Blocked { message, .. } => message,
        other => panic!("not blocked: {other:?}"),
    }
}

fn moved(s: Step) -> (Assignment, Option<(String, String)>, String) {
    match s {
        Step::Move {
            next,
            diskful,
            event,
            ..
        } => (next, diskful, event),
        other => panic!("not a move: {other:?}"),
    }
}

#[test]
fn idle_clear_and_wait() {
    assert_eq!(Case::new(&[]).decide(), Step::Idle);
    // Not in the assignment, not attached: leaves the list, the smallest
    // name first.
    assert_eq!(
        Case::new(&["n9", "n7"]).decide(),
        Step::Clear {
            node: "n7".into(),
            rest: vec!["n9".into()]
        }
    );
    // Attached without an entry, or diskless: converge and unpublish first.
    let mut c = Case::new(&["n7"]);
    c.spec.attachments = vec!["n7".into()];
    assert_eq!(c.decide(), Step::Wait { node: "n7".into() });
    let mut c = Case::new(&["n7"]);
    c.a.replicas.push(rep("n7", 3, 11000, Role::Diskless));
    assert_eq!(c.decide(), Step::Wait { node: "n7".into() });
}

#[test]
fn a_blocked_node_holds_no_other() {
    // n1 is blocked (in use), n2 can move: n2 moves.
    let c = Case::new(&["n1", "n2"]);
    let (next, _, _) = moved(c.decide());
    assert!(!next.replicas.iter().any(|r| r.node == "n2"));
    // A Wait ahead does not hold a Clear behind.
    let mut c = Case::new(&["n0", "n7"]);
    c.spec.attachments = vec!["n0".into()];
    assert_eq!(
        c.decide(),
        Step::Clear {
            node: "n7".into(),
            rest: vec!["n0".into()]
        }
    );
    // Nothing acts: the first Blocked is reported over any Wait.
    let mut c = Case::new(&["n0", "n1"]);
    c.spec.attachments = vec!["n0".into()];
    assert_eq!(message(&c.decide()), "eviction of n1 blocked: in use on n1");
}

#[test]
fn only_a_deleted_node_waives_the_workload_guard() {
    let base = || Case::new(&["n2"]);
    // In use, even as last reported by a stale agent; only a deleted Node
    // proves the workload is gone.
    let mut c = Case::new(&["n1"]);
    assert_eq!(message(&c.decide()), "eviction of n1 blocked: in use on n1");
    c.stale = vec!["n1"];
    assert_eq!(
        message(&c.decide()),
        "eviction of n1 blocked: in use on n1 (agent stale; delete its Node once fenced)"
    );
    c.gone = vec!["n1"];
    assert!(matches!(c.decide(), Step::Move { .. }));
    // Attached, even when not in use.
    let mut c = base();
    c.spec.attachments = vec!["n2".into()];
    assert_eq!(
        message(&c.decide()),
        "eviction of n2 blocked: attached to n2; unpublish it first"
    );
    c.stale = vec!["n2"];
    assert!(message(&c.decide()).ends_with("(agent stale; delete its Node once fenced)"));
    c.gone = vec!["n2"];
    assert!(matches!(c.decide(), Step::Move { .. }));
    // A local volume has nowhere to move.
    let mut c = base();
    c.spec.replicas = 1;
    c.a.replicas.truncate(1);
    c.spec.evict = vec!["n1".into()];
    c.gone = vec!["n1"];
    assert_eq!(
        message(&c.decide()),
        "eviction of n1 blocked: a local volume has no other copy; remove n1 from spec.evict"
    );
}

#[test]
fn blocked_reasons() {
    let base = || Case::new(&["n2"]);
    // Never Ready: only the initial node is refused, and the text names
    // the way out; n2 joins n1 as on any move.
    let mut c = Case::new(&["n1"]);
    c.initialized = false;
    c.entries[0].in_use = false;
    assert_eq!(
        message(&c.decide()),
        "eviction of n1 blocked: status.initializedAt is not set and n1 makes the first data: a volume never Ready holds nothing, delete and recreate it; if its status was lost, an operator may set initializedAt once an UpToDate replica holds the data"
    );
    let mut c = base();
    c.initialized = false;
    assert!(matches!(c.decide(), Step::Move { .. }));
    // The initial node must still hold the data.
    c.entries[0].disk_state = Some("Inconsistent".into());
    assert!(message(&c.decide()).contains("no UpToDate replica with quorum"));
    let mut c = base();
    c.snapshot = Some("snap-1");
    assert_eq!(
        message(&c.decide()),
        "eviction of n2 blocked: snapshot snap-1 in progress"
    );
    // The other diskful replica is stale, or not UpToDate.
    let mut c = base();
    c.stale = vec!["n1"];
    let quorum = "eviction of n2 blocked: no UpToDate replica with quorum outside n2; if n2 is dead for good, delete its Node object";
    assert_eq!(message(&c.decide()), quorum);
    let mut c = base();
    c.entries[0].disk_state = Some("Inconsistent".into());
    assert_eq!(message(&c.decide()), quorum);
    // UpToDate without quorum is no survivor.
    for q in [Some(false), None] {
        let mut c = base();
        c.entries[0].quorum = q;
        assert_eq!(message(&c.decide()), quorum, "{q:?}");
        // N's Node deleted: the operator's proof of death waives quorum,
        // never UpToDate.
        c.gone = vec!["n2"];
        assert!(matches!(c.decide(), Step::Move { .. }), "{q:?}");
        c.entries[0].disk_state = Some("Outdated".into());
        assert_eq!(message(&c.decide()), quorum, "{q:?}");
    }
    // replicas 3: one peer UpToDate, the other still syncing.
    let mut c = base();
    c.a.replicas.push(rep("n5", 3, 11000, Role::Diskful));
    c.entries.push(ReplicaStatus {
        disk_state: Some("Inconsistent".into()),
        ..up("n5", false)
    });
    let m = message(&c.decide()).to_owned();
    assert!(m.contains("not UpToDate on n5"), "{m}");
    assert!(m.starts_with("eviction of n2 blocked: "), "{m}");
    // A stale lagging peer does not block.
    c.stale = vec!["n5"];
    assert!(matches!(c.decide(), Step::Move { .. }));
    // Pins.
    let mut c = base();
    c.spec.node = Some("n2".into());
    assert!(message(&c.decide()).contains("pinned to n2"));
    let mut c = base();
    c.spec.pool = Some("p-n2".into());
    assert!(message(&c.decide()).contains("pinned to n2"));
    // A node pin elsewhere is the other replica's: no effect.
    let mut c = base();
    c.spec.node = Some("n1".into());
    assert!(matches!(c.decide(), Step::Move { .. }));
    // Nowhere to go.
    let mut c = base();
    c.views.retain(|v| v.node != "n4");
    c.ready.retain(|n| n != "n3");
    assert_eq!(
        message(&c.decide()),
        "eviction of n2 blocked: no pool for tier fast outside n2"
    );
    // The only target is past its capacity policy: the text says so.
    let mut c = base();
    c.ready.retain(|n| n != "n3");
    for v in &mut c.views {
        v.committed_bytes = 95 * G;
    }
    assert_eq!(
        message(&c.decide()),
        "eviction of n2 blocked: no pool for tier fast outside n2 \
         (no room under the capacity policy: p-n4)"
    );
}

#[test]
fn candidate_filter() {
    let a = two();
    let views = vec![
        view("n1", G),
        view("n2", G),
        view("n3", G),
        view("n4", G),
        view("n5", G),
        view("n6", G),
    ];
    // n7 left the assignment but its agent has not dropped the entry yet.
    let mut views = views;
    views.push(view("n7", G));
    let entries = vec![up("n1", false), up("n2", false), tb("n3"), up("n7", false)];
    let got: Vec<String> = candidates(&views, &a, &entries, &["n2".into(), "n6".into()])
        .into_iter()
        .map(|p| p.node)
        .collect();
    // n3 holds only the tiebreaker: allowed, its entry is in the assignment.
    // Liveness is the placer's.
    assert_eq!(got, ["n3", "n4", "n5"]);
}

#[test]
fn departing_nodes_are_no_target() {
    // n4 still reports an entry from an earlier replica: no diskful there,
    // and no tiebreaker either; the text names it.
    let mut c = Case::new(&["n2"]);
    c.entries.push(up("n4", false));
    assert_eq!(
        message(&c.decide()),
        "eviction of n2 blocked: no pool for tier fast outside n2 (departing: n4)"
    );
    let mut c = Case::new(&["n3"]);
    c.entries.push(tb("n5"));
    let (_, _, event) = moved(c.decide());
    assert_eq!(event, "tiebreaker of vol moved from n3 to n4");
}

#[test]
fn node_ids_never_reuse_the_evicted_one() {
    let a = two();
    assert_eq!(next_node_id(&a, &a), Some(3));
    let mut gap = two();
    gap.replicas.retain(|r| r.node != "n1");
    // Id 0 is free after the write but was n1's before it.
    assert_eq!(next_node_id(&a, &gap), Some(3));
    // A later write may take it.
    assert_eq!(next_node_id(&gap, &gap), Some(0));
    let full = Assignment {
        replicas: (0..=NODE_ID_MAX)
            .map(|id| rep(&format!("x{id}"), id, 11000, Role::Diskless))
            .collect(),
        ..two()
    };
    assert_eq!(next_node_id(&full, &gap), None);
}

#[test]
fn diskful_to_a_new_node() {
    let mut c = Case::new(&["n2"]);
    // n4's port 11000 is taken by another volume.
    c.used.add(&Assignment {
        replicas: vec![rep("n4", 0, 11000, Role::Diskful)],
        ..two()
    });
    let (next, diskful, event) = moved(c.decide());
    assert_eq!(diskful, Some(("n4".into(), "p-n4".into())));
    assert_eq!(event, "replica of vol moved from n2 to n4");
    let got: Vec<_> = next
        .replicas
        .iter()
        .map(|r| {
            (
                r.node.as_str(),
                r.node_id,
                r.port,
                r.role,
                r.pool.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            ("n1", 0, Some(11000), Role::Diskful, Some("p-n1")),
            ("n3", 2, Some(11000), Role::Tiebreaker, None),
            ("n4", 3, Some(11001), Role::Diskful, Some("p-n4")),
        ]
    );
    // The DRBD parameters stay.
    assert_eq!((next.minor, &next.secret), (c.a.minor, &c.a.secret));
}

#[test]
fn tiebreaker_takes_over() {
    // Only the tiebreaker's node has a free pool.
    let mut c = Case::new(&["n2"]);
    c.views = vec![view("n1", 50 * G), view("n2", 50 * G), view("n3", 50 * G)];
    c.ready = vec!["n1".into(), "n2".into(), "n3".into()];
    let (next, diskful, event) = moved(c.decide());
    assert_eq!(diskful, Some(("n3".into(), "p-n3".into())));
    assert_eq!(event, "replica of vol moved from n2 to n3");
    let got: Vec<_> = next
        .replicas
        .iter()
        .map(|r| (r.node.as_str(), r.node_id, r.port, r.role))
        .collect();
    // n3 keeps its id and port; no node is left for a tiebreaker.
    assert_eq!(
        got,
        [
            ("n1", 0, Some(11000), Role::Diskful),
            ("n3", 2, Some(11000), Role::Diskful),
        ]
    );
    // With n5 ready and empty, it becomes the new tiebreaker; the
    // evicted n2 never does.
    c.ready.push("n5".into());
    let (next, _, event) = moved(c.decide());
    assert_eq!(
        event,
        "replica of vol moved from n2 to n3; tiebreaker on n5"
    );
    let t = next.replicas.last().unwrap();
    assert_eq!(
        (t.node.as_str(), t.node_id, t.port, t.role),
        ("n5", 3, Some(11000), Role::Tiebreaker)
    );
    // A stale n5 is not taken.
    c.stale = vec!["n5"];
    let (next, _, _) = moved(c.decide());
    assert!(!next.replicas.iter().any(|r| r.role == Role::Tiebreaker));
}

#[test]
fn tiebreaker_moves_or_goes() {
    let mut c = Case::new(&["n3"]);
    let (next, diskful, event) = moved(c.decide());
    assert_eq!(diskful, None);
    // n5 holds no pool of the tier: preferred over n4.
    assert_eq!(event, "tiebreaker of vol moved from n3 to n5");
    let t = next.replicas.last().unwrap();
    assert_eq!((t.node.as_str(), t.node_id), ("n5", 3));
    c.ready.retain(|n| n != "n4" && n != "n5");
    let (next, _, event) = moved(c.decide());
    assert_eq!(
        event,
        "tiebreaker of vol removed from n3; no node for a new one"
    );
    assert_eq!(next.replicas.len(), 2);
    // No data on it: neither initializedAt nor a survivor is needed.
    c.initialized = false;
    c.entries[0].disk_state = Some("Inconsistent".into());
    c.entries[1].quorum = Some(false);
    assert!(matches!(c.decide(), Step::Move { .. }));
    // Attached or in use blocks the tiebreaker too, until its Node is gone.
    c.spec.attachments = vec!["n3".into()];
    assert_eq!(
        message(&c.decide()),
        "eviction of n3 blocked: attached to n3; unpublish it first"
    );
    c.gone = vec!["n3"];
    assert!(matches!(c.decide(), Step::Move { .. }));
    c.gone.clear();
    c.spec.attachments.clear();
    c.entries[2].in_use = true;
    assert_eq!(message(&c.decide()), "eviction of n3 blocked: in use on n3");
    c.entries[2].in_use = false;
    // A split of the others and a snapshot round still block.
    c.split = vec![("n1", "n2")];
    assert_eq!(
        message(&c.decide()),
        "eviction of n3 blocked: split brain between n1 and n2"
    );
    c.split.clear();
    c.snapshot = Some("s");
    assert!(message(&c.decide()).contains("snapshot s in progress"));
}

/// Evicting a side of a split discards its data.
#[test]
fn a_split_side_leaves_only_once_the_other_is_chosen() {
    let resolve = |n: &str| Some(Resolve { survivor: n.into() });
    let mut c = Case::new(&["n2"]);
    c.split = vec![("n1", "n2")];
    assert_eq!(
        message(&c.decide()),
        "eviction of n2 blocked: split brain between n1 and n2; set spec.resolve.survivor first"
    );
    c.spec.resolve = resolve("n2");
    assert_eq!(
        message(&c.decide()),
        "eviction of n2 blocked: n2 is the survivor of spec.resolve"
    );
    c.spec.resolve = resolve("n1");
    assert!(matches!(c.decide(), Step::Move { .. }));
    // Its agent dead with it.
    c.stale = vec!["n2"];
    assert!(matches!(c.decide(), Step::Move { .. }));
    // A deleted Node says the same without a resolve.
    c.spec.resolve = None;
    c.gone = vec!["n2"];
    assert!(matches!(c.decide(), Step::Move { .. }));
    // A pair without n2 stays split after the move.
    c.split = vec![("n1", "n2"), ("n1", "n4")];
    assert_eq!(
        message(&c.decide()),
        "eviction of n2 blocked: split brain between n1 and n4"
    );
}

#[test]
fn orphans() {
    let mut a = two();
    a.replicas.retain(|r| r.node != "n2");
    let entries = vec![up("n1", false), up("n2", true), tb("n3"), up("n4", false)];
    let exists = |n: &str| n != "n2" && n != "n4";
    let o = orphan_entries(&a, &entries, &exists);
    assert_eq!(o, [(1, "n2".to_owned()), (3, "n4".to_owned())]);
    // An existing Node keeps the entry, stale agent or not: its agent
    // drops it, and until then the node is departing.
    assert_eq!(
        orphan_entries(&a, &entries, &|n| n != "n4"),
        [(3, "n4".to_owned())]
    );
    assert_eq!(
        orphan_patch(&o),
        serde_json::json!([
            { "op": "test", "path": "/status/replicas/3/node", "value": "n4" },
            { "op": "remove", "path": "/status/replicas/3" },
            { "op": "test", "path": "/status/replicas/1/node", "value": "n2" },
            { "op": "remove", "path": "/status/replicas/1" },
        ])
    );
}

/// n1 and n2 diskful, no tiebreaker, nothing to evict.
fn without_tiebreaker() -> Case {
    let mut c = Case::new(&[]);
    c.a.replicas.retain(|r| r.role == Role::Diskful);
    c.entries.retain(|e| e.node != "n3");
    c.used = Used::from_assignments([&c.a]);
    c
}

#[test]
fn a_missing_tiebreaker_is_added() {
    let c = without_tiebreaker();
    let Step::AddTiebreaker { node, next } = c.decide() else {
        panic!("{:?}", c.decide());
    };
    // n4 has a Pool of the tier, n3 and n5 have none.
    assert_eq!(node, "n3");
    assert_eq!(next.replicas.len(), 3);
    assert_eq!(next.replicas[..2], c.a.replicas[..]);
    assert_eq!(next.replicas[2], rep("n3", 2, 11000, Role::Tiebreaker));

    // One that has it, and a local volume, need nothing.
    assert_eq!(Case::new(&[]).decide(), Step::Idle);
    let mut local = without_tiebreaker();
    local.spec.replicas = 1;
    local.a.replicas.truncate(1);
    assert_eq!(local.decide(), Step::Idle);
}

#[test]
fn a_missing_tiebreaker_waits() {
    type Change = fn(&mut Case);
    let cases: [(&str, Change); 4] = [
        ("not Ready", |c| c.healthy = false),
        ("split brain", |c| c.split = vec![("n1", "n2")]),
        ("snapshot round", |c| c.snapshot = Some("s1")),
        ("no free node", |c| {
            c.ready.truncate(4);
            c.cordoned = vec!["n3"];
            // Its agent still holds an old replica.
            c.entries.push(tb("n4"));
        }),
    ];
    for (what, change) in cases {
        let mut c = without_tiebreaker();
        change(&mut c);
        assert_eq!(c.decide(), Step::Idle, "{what}");
    }
}

//! What the replica entries add up to: phase, usable size, conditions.

use std::collections::{BTreeSet, HashMap};

use model::condition::{FALSE, TRUE, types};
use model::{Assignment, Role, SplitPair, VolumePhase, VolumeStatus};

use super::peers::peer_unreachable;
use super::reason;
use crate::conditions::Cond;

/// What the controller derives from an assigned volume's replica entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Summary {
    pub phase: VolumePhase,
    pub ready: Cond,
    pub degraded: Cond,
    pub quorum_lost: Cond,
    pub split_brain: Cond,
    pub peer_unreachable: Cond,
    /// Pairs to keep latched for the next pass.
    pub split_pairs: BTreeSet<SplitPair>,
    /// The phase is Ready: every diskful replica present and UpToDate,
    /// connected to the other diskful ones, all from fresh agents. No
    /// consumer can have written before (CreateVolume returns on Ready), so
    /// status.initializedAt is due; a replica created after it starts from
    /// just-created metadata and a full sync.
    pub initialized: bool,
    /// Net size every reachable diskful replica provides.
    pub usable_bytes: Option<u64>,
    pub nodes: Option<String>,
    /// The reachable node whose entry is in use.
    pub primary: Option<String>,
}

impl Summary {
    /// Ready False for a reason outside the replica states (an invalid
    /// survivor); a volume that was Ready turns Degraded.
    pub(super) fn not_ready(&mut self, ready: Cond) {
        if self.phase == VolumePhase::Ready {
            self.phase = VolumePhase::Degraded;
        }
        self.ready = ready;
    }

    pub(super) fn conds(&self) -> [(&'static str, &Cond); 5] {
        [
            (types::READY, &self.ready),
            (types::DEGRADED, &self.degraded),
            (types::QUORUM_LOST, &self.quorum_lost),
            (types::SPLIT_BRAIN, &self.split_brain),
            (types::PEER_UNREACHABLE, &self.peer_unreachable),
        ]
    }
}

/// What the pass knows about nodes, beside the replica entries.
pub(super) struct Nodes<'a> {
    /// Node Ready condition is True.
    pub ready: &'a dyn Fn(&str) -> bool,
    /// The agent Lease is fresh; false means its entries are unknown.
    pub reachable: &'a dyn Fn(&str) -> bool,
    /// The volume's spec.evict: those nodes' connections are expected to break.
    pub evicting: &'a [String],
    /// (prober, record): the peer agent run the prober saw still holds the
    /// Lease and renewed after this controller first saw the record.
    pub alive_across: &'a dyn Fn(&str, &model::PeerProbe) -> bool,
}

impl std::fmt::Debug for Nodes<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Nodes").finish_non_exhaustive()
    }
}

/// The gaps in words. An unreachable node's entries are "unknown": its
/// agent cannot update them, so they may still read UpToDate or in use.
pub(super) fn describe(g: &Gaps<'_>) -> Vec<String> {
    let mut parts = Vec::new();
    if !g.unreachable.is_empty() {
        parts.push(format!(
            "unknown (agent unreachable): {}",
            g.unreachable.join(", ")
        ));
    }
    if !g.unready.is_empty() {
        parts.push(format!("node not ready: {}", g.unready.join(", ")));
    }
    if !g.missing.is_empty() {
        parts.push(format!("missing on {}", g.missing.join(", ")));
    }
    if !g.stale.is_empty() {
        parts.push(format!("not UpToDate on {}", g.stale.join(", ")));
    }
    if !g.disconnected.is_empty() {
        parts.push(format!("not connected: {}", g.disconnected.join(", ")));
    }
    parts
}

#[derive(Default)]
pub(super) struct Gaps<'a> {
    pub(super) unreachable: Vec<&'a str>,
    pub(super) missing: Vec<&'a str>,
    pub(super) unready: Vec<&'a str>,
    pub(super) stale: Vec<&'a str>,
    pub(super) disconnected: Vec<String>,
}

pub(super) fn eq(a: Option<&String>, b: &str) -> bool {
    a.is_some_and(|x| x.eq_ignore_ascii_case(b))
}

/// Diskless attachment replicas are left out: they come and go with
/// publishes and the publish call waits for them itself.
pub(super) fn gaps<'a>(
    assignment: &'a Assignment,
    diskful: &[&'a str],
    entries: &HashMap<&str, &model::ReplicaStatus>,
    nodes: &Nodes<'_>,
) -> Gaps<'a> {
    let drbd = diskful.len() >= 2;
    let mut g = Gaps::default();
    for r in assignment
        .replicas
        .iter()
        .filter(|r| r.role != Role::Diskless)
    {
        let node = r.node.as_str();
        if !(nodes.reachable)(node) {
            g.unreachable.push(node);
            continue;
        }
        if !(nodes.ready)(node) {
            g.unready.push(node);
            continue;
        }
        let Some(e) = entries.get(node).filter(|e| e.present) else {
            g.missing.push(node);
            continue;
        };
        if r.role != Role::Diskful {
            continue;
        }
        if !eq(e.disk_state.as_ref(), "UpToDate") {
            g.stale.push(node);
        }
        if drbd {
            for peer in diskful.iter().filter(|p| **p != node) {
                if !eq(e.peers.get(*peer), "Connected") {
                    g.disconnected.push(format!("{node} to {peer}"));
                }
            }
        }
    }
    g
}

/// QuorumLost from the reachable replicas that hold data or are in use,
/// SplitBrain from the reachable diskful ones, plus the split pairs to latch. Split brain needs both sides StandAlone toward
/// each other (one side alone is a plain disconnect); once seen it holds
/// until both sides report Connected to each other, because the agent
/// re-adjusts a StandAlone connection and DRBD cycles through Connecting
/// before dropping to StandAlone again.
pub(super) fn drbd_conditions(
    assignment: &Assignment,
    diskful: &[&str],
    entries: &HashMap<&str, &model::ReplicaStatus>,
    nodes: &Nodes<'_>,
    latched: &BTreeSet<SplitPair>,
) -> (Cond, Cond, BTreeSet<SplitPair>) {
    let known = |n: &str| entries.get(n).copied().filter(|_| (nodes.reachable)(n));
    // An idle tiebreaker or diskless entry without quorum freezes no IO.
    let no_quorum: Vec<&str> = assignment
        .replicas
        .iter()
        .map(|r| (r.node.as_str(), r.role == Role::Diskful))
        .filter(|(n, diskful)| {
            known(n).is_some_and(|e| e.present && e.quorum == Some(false) && (*diskful || e.in_use))
        })
        .map(|(n, _)| n)
        .collect();
    let quorum = if no_quorum.is_empty() {
        Cond::new(FALSE, reason::QUORATE, "")
    } else {
        Cond::new(
            TRUE,
            reason::NO_QUORUM,
            format!("no quorum on {}", no_quorum.join(", ")),
        )
    };
    let mut pairs = BTreeSet::new();
    for (i, a) in diskful.iter().enumerate() {
        for b in &diskful[i + 1..] {
            let p = SplitPair::new(a, b);
            let split = match (known(a), known(b)) {
                (Some(ea), Some(eb)) => {
                    let both =
                        |state: &str| eq(ea.peers.get(*b), state) && eq(eb.peers.get(*a), state);
                    both("StandAlone") || (latched.contains(&p) && !both("Connected"))
                }
                _ => latched.contains(&p),
            };
            if split {
                pairs.insert(p);
            }
        }
    }
    let split = if pairs.is_empty() {
        Cond::new(FALSE, reason::NO_SPLIT_BRAIN, "")
    } else {
        let names: Vec<String> = pairs
            .iter()
            .map(|p| format!("{} and {}", p.a, p.b))
            .collect();
        Cond::new(
            TRUE,
            reason::SPLIT_BRAIN,
            format!(
                "split brain between {}; set spec.resolve.survivor",
                names.join(", ")
            ),
        )
    };
    (quorum, split, pairs)
}

/// usableBytes and primary from reachable nodes only: an unreachable
/// node's entry is stale (a halted Primary still reads in use).
pub(super) fn known_values(
    assignment: &Assignment,
    diskful: &[&str],
    entries: &HashMap<&str, &model::ReplicaStatus>,
    status: Option<&VolumeStatus>,
    nodes: &Nodes<'_>,
    generation: Option<i64>,
) -> (Option<u64>, Option<String>) {
    let usable_bytes = diskful
        .iter()
        .filter(|n| (nodes.reachable)(n))
        .filter_map(|n| entries.get(n).and_then(|e| e.size_bytes))
        .min();
    // Several entries in use: ReadWriteMany, or an old Primary whose Lease
    // came back before its agent rewrote the entry. Those written for this
    // generation win, then the smallest node name, so list order (which
    // agent wrote first) never decides.
    let mut in_use: Vec<&model::ReplicaStatus> = status
        .iter()
        .flat_map(|s| &s.replicas)
        .filter(|e| e.in_use && (nodes.reachable)(&e.node))
        .filter(|e| assignment.replicas.iter().any(|r| r.node == e.node))
        .collect();
    in_use.sort_by(|a, b| a.node.cmp(&b.node));
    let primary = in_use
        .iter()
        .find(|e| generation.is_some() && e.observed_generation == generation)
        .or(in_use.first())
        .map(|e| e.node.clone());
    (usable_bytes, primary)
}

/// Every agent-reported error, "node: text", sorted.
pub(super) fn replica_errors(status: Option<&VolumeStatus>) -> Vec<String> {
    let mut errors: Vec<String> = status.map_or_default(|s| {
        s.replicas
            .iter()
            .filter_map(|e| e.last_error.as_ref().map(|x| format!("{}: {x}", e.node)))
            .collect()
    });
    errors.sort();
    errors
}

/// `m` followed by the agents' errors, if any.
pub(super) fn join_errors(m: String, errors: &[String]) -> String {
    if errors.is_empty() {
        m
    } else if m.is_empty() {
        format!("errors: {}", errors.join("; "))
    } else {
        format!("{m}; errors: {}", errors.join("; "))
    }
}

/// Phase, Ready and Degraded with every replica up. A volume below its size
/// before its first Ready (a restore grows from its snapshot's size) is not
/// Ready yet, so it is not initialized and CreateVolume waits; once Ready,
/// an expand keeps it Ready.
pub(super) fn all_up(
    size_bytes: u64,
    usable_bytes: Option<u64>,
    initialized_before: bool,
    errors: &[String],
) -> (VolumePhase, Cond, Cond) {
    let growing = || {
        join_errors(
            format!(
                "growing to {size_bytes} bytes, usable {}",
                usable_bytes.unwrap_or(0)
            ),
            errors,
        )
    };
    match usable_bytes {
        Some(u) if u >= size_bytes => (
            VolumePhase::Ready,
            Cond::new(
                TRUE,
                reason::ALL_UP_TO_DATE,
                join_errors(String::new(), errors),
            ),
            Cond::new(FALSE, reason::ALL_UP_TO_DATE, ""),
        ),
        _ if !initialized_before => (
            VolumePhase::Provisioning,
            Cond::new(FALSE, reason::RESIZING, growing()),
            Cond::new(FALSE, reason::PROVISIONING, ""),
        ),
        _ => (
            VolumePhase::Ready,
            Cond::new(TRUE, reason::RESIZING, growing()),
            Cond::new(FALSE, reason::ALL_UP_TO_DATE, ""),
        ),
    }
}

/// In the Ready message: DRBD itself is fine until a node goes.
pub(super) const NO_TIEBREAKER: &str = "no tiebreaker: losing either node freezes IO";

/// `aggregate` with agent reachability (an unreachable node's entries
/// count as unknown) and the split pairs latched so far.
pub(super) fn aggregate_nodes(
    size_bytes: u64,
    assignment: &Assignment,
    status: Option<&VolumeStatus>,
    nodes: &Nodes<'_>,
    latched: &BTreeSet<SplitPair>,
    generation: Option<i64>,
) -> Summary {
    let entries: HashMap<&str, &model::ReplicaStatus> =
        status.map_or_default(|s| s.replicas.iter().map(|e| (e.node.as_str(), e)).collect());
    let diskful: Vec<&str> = assignment
        .replicas
        .iter()
        .filter(|r| r.role == Role::Diskful)
        .map(|r| r.node.as_str())
        .collect();
    let g = gaps(assignment, &diskful, &entries, nodes);
    let (quorum_lost, split_brain, split_pairs) =
        drbd_conditions(assignment, &diskful, &entries, nodes, latched);
    let peer_unreachable = peer_unreachable(assignment, &entries, nodes, &split_pairs);
    let (usable_bytes, primary) =
        known_values(assignment, &diskful, &entries, status, nodes, generation);
    let node_list = (!diskful.is_empty()).then(|| diskful.join(","));
    // Not the stored phase: a pass on a lagging store that wrote Provisioning
    // over the first Ready would keep it there until the gap heals.
    let was_ready = status.is_some_and(|s| s.initialized_at.is_some());
    let errors = replica_errors(status);

    let parts = describe(&g);
    let gap = parts.join("; ");
    let with_errors = |m: String| join_errors(m, &errors);
    let (phase, mut ready, degraded) = if parts.is_empty() {
        all_up(size_bytes, usable_bytes, was_ready, &errors)
    } else {
        let why = if !g.unreachable.is_empty() {
            reason::NODE_UNREACHABLE
        } else if !g.missing.is_empty() || !g.unready.is_empty() {
            reason::REPLICA_MISSING
        } else if !g.stale.is_empty() {
            reason::REPLICA_NOT_UP_TO_DATE
        } else {
            reason::REPLICA_DISCONNECTED
        };
        if was_ready {
            (
                VolumePhase::Degraded,
                Cond::new(FALSE, why, with_errors(gap.clone())),
                Cond::new(TRUE, why, gap),
            )
        } else {
            // An unreachable agent is news even before the first Ready.
            let degraded = if g.unreachable.is_empty() {
                Cond::new(FALSE, reason::PROVISIONING, "")
            } else {
                Cond::new(TRUE, why, gap.clone())
            };
            (
                VolumePhase::Provisioning,
                Cond::new(
                    FALSE,
                    reason::WAITING,
                    with_errors(format!("waiting for replicas: {gap}")),
                ),
                degraded,
            )
        }
    };
    if phase == VolumePhase::Ready && crate::evict::lacks_tiebreaker(assignment) {
        ready.message = if ready.message.is_empty() {
            NO_TIEBREAKER.to_owned()
        } else {
            format!("{NO_TIEBREAKER}; {}", ready.message)
        };
    }
    Summary {
        phase,
        ready,
        degraded,
        quorum_lost,
        split_brain,
        peer_unreachable,
        split_pairs,
        initialized: phase == VolumePhase::Ready,
        usable_bytes,
        nodes: node_list,
        primary,
    }
}

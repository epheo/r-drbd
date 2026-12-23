//! PeerUnreachable: probes that failed across live agents, and its Events.

use std::collections::{BTreeSet, HashMap};

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::ResourceExt;
use model::condition::{self, FALSE, TRUE, types};
use model::{Assignment, SplitPair, Volume};
use tracing::{info, warn};

use super::reason;
use super::summary::{Nodes, eq};
use crate::conditions::Cond;
use crate::{Ctx, Memory};

/// The stuck connections an agent probed, worst cause first. A record
/// counts only when both ends have a fresh agent, report their resource
/// up and are not in spec.evict, the peer's agent ran across the window
/// and renewed after the probe, and the pair is not split: a down or
/// rebooting node is NodeUnreachable's news, an evicted node is expected
/// to drop, and a StandAlone connection is SplitBrain's.
pub(super) fn peer_unreachable(
    assignment: &Assignment,
    entries: &HashMap<&str, &model::ReplicaStatus>,
    nodes: &Nodes<'_>,
    split_pairs: &BTreeSet<SplitPair>,
) -> Cond {
    let assigned = |n: &str| assignment.replicas.iter().any(|r| r.node == n);
    let up = |n: &str| {
        assigned(n)
            && (nodes.reachable)(n)
            && !nodes.evicting.iter().any(|e| e == n)
            && entries.get(n).is_some_and(|e| e.present)
    };
    let stand_alone = |a: &str, b: &str| {
        entries
            .get(a)
            .is_some_and(|e| eq(e.peers.get(b), "StandAlone"))
    };
    let mut found = Vec::new();
    for e in entries.values().filter(|e| up(&e.node)) {
        for p in &e.unreachable_peers {
            let (a, b) = (e.node.as_str(), p.node.as_str());
            if !up(b)
                || !(nodes.alive_across)(a, p)
                || split_pairs.contains(&SplitPair::new(a, b))
                || stand_alone(a, b)
                || stand_alone(b, a)
            {
                continue;
            }
            found.push((a, p));
        }
    }
    peer_message(&found)
}

/// Long messages crowd kubectl output; per pair detail stays in
/// replicas[].unreachablePeers.
pub(super) const PEER_MESSAGE_MAX: usize = 300;

/// Nodes, ports and whether the port range hint applies, of one result.
pub(super) type Group<'a> = (BTreeSet<&'a str>, BTreeSet<u16>, bool);

/// One clause per probe result, naming the nodes and ports involved.
pub(super) fn peer_message(found: &[(&str, &model::PeerProbe)]) -> Cond {
    use model::ProbeResult as R;
    // (rank, reason, words, firewall hint), most actionable first.
    let cause = |p: &model::PeerProbe| match p.result {
        R::Filtered => (
            0,
            reason::FIREWALL,
            "rejected by a firewall".to_owned(),
            true,
        ),
        R::TimedOut => (
            1,
            reason::TIMEOUT,
            "no answer, packets dropped".to_owned(),
            true,
        ),
        // A firewall that answers with a TCP reset looks the same.
        R::Refused => (
            2,
            reason::NOT_LISTENING,
            "connection refused (nothing listens, or a firewall resets)".to_owned(),
            true,
        ),
        R::Accepted => (
            3,
            reason::UNKNOWN,
            "port answers but DRBD does not connect (see the kernel log on both nodes)".to_owned(),
            false,
        ),
        R::Failed => (
            3,
            reason::UNKNOWN,
            format!(
                "probe failed ({})",
                p.error.as_deref().unwrap_or("no error text")
            ),
            false,
        ),
    };
    let mut groups: std::collections::BTreeMap<_, Group<'_>> = std::collections::BTreeMap::new();
    for (a, p) in found {
        let (rank, why, words, hint) = cause(p);
        let g = groups.entry((rank, why, words)).or_default();
        g.0.insert(a);
        g.0.insert(&p.node);
        g.1.insert(p.port);
        g.2 |= hint;
    }
    let Some(((_, why, _), _)) = groups.first_key_value() else {
        return Cond::new(FALSE, reason::PEERS_REACHABLE, "");
    };
    let why = *why;
    let range = model::keys::PORT_RANGE;
    let hint = groups
        .values()
        .any(|g| g.2)
        .then(|| format!("open TCP {}-{} between nodes", range.start(), range.end()));
    let clauses: Vec<String> = groups
        .iter()
        .map(|((_, _, words), (nodes, ports, _))| {
            let nodes: Vec<&str> = nodes.iter().copied().collect();
            let ports: Vec<String> = ports.iter().map(u16::to_string).collect();
            format!(
                "{words} between {} (TCP {})",
                nodes.join(", "),
                ports.join(", ")
            )
        })
        .collect();
    let room = PEER_MESSAGE_MAX.saturating_sub(hint.as_ref().map_or(0, |h| h.len() + 2));
    let mut message = String::new();
    for (i, c) in clauses.iter().enumerate() {
        let more = format!("; +{} more", clauses.len() - i);
        let next = if message.is_empty() {
            c.clone()
        } else {
            format!("{message}; {c}")
        };
        let last = i + 1 == clauses.len();
        if i > 0 && next.len() + if last { 0 } else { more.len() } > room {
            message.push_str(&more);
            break;
        }
        message = next;
    }
    if let Some(h) = hint {
        message = format!("{message}; {h}");
    }
    Cond::new(TRUE, why, message)
}

/// A peer agent's Lease: its run (acquireTime) and when this process last
/// saw it renewed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AgentLease {
    pub run: Option<k8s_openapi::jiff::Timestamp>,
    pub renewed_seen: Option<std::time::Instant>,
}

/// A probe record counts when the peer run the prober saw still holds the
/// Lease and renewed after this process first saw the record. Run ids are
/// compared for equality and renewals on this process's clock, so node
/// clocks never meet: a peer that rebooted or crashed has a new run or no
/// renewal since.
pub(super) fn probe_counts(
    lease: Option<&AgentLease>,
    peer_run: Option<&Time>,
    first_seen: Option<std::time::Instant>,
) -> bool {
    lease.is_some_and(|l| {
        l.run.is_some()
            && l.run == peer_run.map(|t| t.0)
            && matches!((l.renewed_seen, first_seen), (Some(r), Some(f)) if r > f)
    })
}

/// A record that could count but waits for a renewal this process sees;
/// only those need an early pass. One from another run, or without a run,
/// never counts and waits for nothing.
pub(super) fn awaiting_renewal(
    lease: Option<&AgentLease>,
    peer_run: Option<&Time>,
    first_seen: Option<std::time::Instant>,
) -> bool {
    lease.is_some_and(|l| l.run.is_some() && l.run == peer_run.map(|t| t.0))
        && !probe_counts(lease, peer_run, first_seen)
}

/// When this process first saw each probe record, by (prober, peer,
/// peerRun). Not by probedAt: a re-probe of the same run keeps counting
/// instead of waiting for another renewal.
pub type ProbesSeen = HashMap<(String, String, String), std::time::Instant>;

pub(super) fn probe_key(prober: &str, p: &model::PeerProbe) -> (String, String, String) {
    (
        prober.to_owned(),
        p.node.clone(),
        p.peer_run.as_ref().map_or_default(|t| t.0.to_string()),
    )
}

/// Notes the first sight of the Volume's probe records, forgetting gone ones.
pub fn note_probes(seen: &mut ProbesSeen, v: &Volume, now: std::time::Instant) {
    let current: Vec<_> = v
        .status
        .iter()
        .flat_map(|s| &s.replicas)
        .flat_map(|e| e.unreachable_peers.iter().map(|p| probe_key(&e.node, p)))
        .collect();
    seen.retain(|k, _| current.contains(k));
    for k in current {
        seen.entry(k).or_insert(now);
    }
}

/// False must hold this long before the Normal Event: a link that flaps
/// with long Connected spells (20 s window, 10 s steady, 30 s pass)
/// would otherwise announce every cycle.
pub const PEER_CLEAR_GRACE: std::time::Duration = std::time::Duration::from_secs(300);

/// What was last announced for a Volume's PeerUnreachable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Announced {
    /// The reason of the last Warning; empty once cleared.
    pub reason: String,
    /// When False was first seen after that Warning.
    pub false_since: Option<std::time::Instant>,
}

/// The next announcement state and the Event due, if any: a Warning when
/// it turns True or its reason changes, a Normal one once False held
/// `grace`.
pub(super) fn peer_transition(
    last: &Announced,
    now: &Cond,
    at: std::time::Instant,
    grace: std::time::Duration,
) -> (Announced, Option<(&'static str, String)>) {
    if now.status == TRUE {
        let next = Announced {
            reason: now.reason.to_owned(),
            false_since: None,
        };
        let event = (last.reason != now.reason).then(|| ("Warning", now.message.clone()));
        return (next, event);
    }
    if last.reason.is_empty() {
        return (Announced::default(), None);
    }
    let since = last.false_since.unwrap_or(at);
    if at.duration_since(since) >= grace {
        return (
            Announced::default(),
            Some(("Normal", "no stuck DRBD connection to report".to_owned())),
        );
    }
    (
        Announced {
            reason: last.reason.clone(),
            false_since: Some(since),
        },
        None,
    )
}

/// One Event per PeerUnreachable transition. Memory, seeded from the
/// stored condition after a restart, keeps a lagging store copy from
/// repeating it.
pub(super) async fn peer_event(ctx: &Ctx<'_>, memory: &mut Memory, v: &Volume, now: &Cond) {
    let Some(uid) = v.metadata.uid.clone() else {
        return;
    };
    let last = memory
        .peer_unreachable
        .get(&uid)
        .cloned()
        .unwrap_or_else(|| Announced {
            reason: v
                .status
                .as_ref()
                .and_then(|s| condition::get(&s.conditions, types::PEER_UNREACHABLE))
                .filter(|c| c.status == TRUE)
                .map_or_default(|c| c.reason.clone()),
            false_since: None,
        });
    let (next, event) = peer_transition(
        &last,
        now,
        std::time::Instant::now(),
        ctx.cfg.peer_clear_grace,
    );
    match event {
        Some(("Warning", message)) => {
            warn!(volume = v.name_any(), message, "peer unreachable");
            crate::warning_event(ctx.client, v, reason::PEER_UNREACHABLE, &message).await;
        }
        Some((_, message)) => {
            info!(volume = v.name_any(), "peers reachable again");
            crate::event(ctx.client, v, reason::PEERS_REACHABLE, &message).await;
        }
        None => {}
    }
    memory.peer_unreachable.insert(uid, next);
}

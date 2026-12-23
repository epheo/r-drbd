//! One round as a decision: what the next step is, from the status alone.

use std::time::{Duration, Instant};

use kube::ResourceExt;
use model::{Assignment, Role, SnapshotAck, SnapshotPhase, Volume, VolumePhase};

use super::BACKOFF_MAX;

/// A volume's snapshot rounds failed since its last Ready round.
#[derive(Debug, Clone)]
pub struct Failures {
    /// When the last one failed, on this process's clock.
    pub at: Instant,
    pub count: u32,
    /// The nodes that never acked the last one.
    pub silent: Vec<String>,
}

impl Failures {
    /// The wait after the last failure: `first`, doubled per failure in a
    /// row after the first, at most BACKOFF_MAX.
    pub fn backoff(&self, first: Duration) -> Duration {
        let doublings = self.count.saturating_sub(1).min(16);
        first.saturating_mul(1 << doublings).min(BACKOFF_MAX)
    }

    /// A node that never acked the last round holds the next one until its
    /// agent renews its Lease after the failure: the Lease outlives the
    /// suspend bound, so a dead agent still looks fresh to the retry.
    pub fn awaits_renewal(&self, node: &str, renewed: Option<Instant>) -> bool {
        self.silent.iter().any(|n| n == node) && renewed.is_none_or(|t| t <= self.at)
    }
}

/// Inputs of one state machine step.
#[derive(Debug)]
pub struct Round<'a> {
    pub phase: SnapshotPhase,
    /// DRBD volume: IO is suspended around the take.
    pub replicated: bool,
    pub volume: &'a Volume,
    /// Every replica, diskless and tiebreaker included.
    pub assignment: &'a Assignment,
    pub acks: &'a [SnapshotAck],
    /// Listed nodes whose agent is not fresh.
    pub stale: &'a [String],
    /// Pools of the diskful replicas whose thin pool metadata is nearly full.
    pub full_pools: &'a [String],
    /// Another Snapshot of the volume whose round runs.
    pub other_round: Option<&'a str>,
    /// Rounds failed in a row on the volume and the wait after the last,
    /// while it runs.
    pub backoff: Option<(u32, Duration)>,
    /// Time spent in the current phase, from status.phaseSince.
    pub phase_for: Option<Duration>,
    pub take_timeout: Duration,
    pub suspend_timeout: Duration,
}

impl Round<'_> {
    fn nodes(&self, role: Option<Role>) -> Vec<&str> {
        self.assignment
            .replicas
            .iter()
            .filter(|r| role.is_none_or(|x| r.role == x))
            .map(|r| r.node.as_str())
            .collect()
    }

    fn ack(&self, node: &str) -> Option<&SnapshotAck> {
        self.acks.iter().find(|a| a.node == node)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Stay,
    /// Stay in Pending, saying why.
    Hold(String),
    Go {
        phase: SnapshotPhase,
        error: Option<String>,
        /// The nodes that never acked, when the bound failed the round.
        silent: Vec<String>,
    },
}

pub(super) fn go(phase: SnapshotPhase, error: Option<String>) -> Step {
    Step::Go {
        phase,
        error,
        silent: Vec::new(),
    }
}

fn failed(error: String) -> Step {
    go(SnapshotPhase::Failed, Some(error))
}

fn timed_out(error: String, silent: &[&str]) -> Step {
    Step::Go {
        phase: SnapshotPhase::Failed,
        error: Some(error),
        silent: silent.iter().map(|n| (*n).to_owned()).collect(),
    }
}

/// `missing` is empty when every ack came but this pass ran past `bound`.
fn late(what: &str, bound: Duration, missing: &[&str]) -> String {
    let s = bound.as_secs();
    if missing.is_empty() {
        return format!("{what} acknowledged, but the controller looked after its {s} s bound");
    }
    format!(
        "{what} not acknowledged within {s} s by {}",
        missing.join(", ")
    )
}

/// The phase machine, pure.
pub fn next(r: &Round<'_>) -> Step {
    use SnapshotPhase as P;
    match r.phase {
        P::Pending => match start_blocker(r) {
            Some(why) => Step::Hold(why),
            None if r.replicated => go(P::Suspending, None),
            None => go(P::Taking, None),
        },
        P::Suspending => suspending(r),
        P::Taking => taking(r),
        _ => Step::Stay,
    }
}

/// Why a round must not start yet. Each copy must hold the same data: a
/// replica out of sync or cut from a diskful peer would take other bytes,
/// a replica whose agent cannot be reached would never suspend, and a
/// resize moves DRBD metadata under the take.
pub fn start_blocker(r: &Round<'_>) -> Option<String> {
    let v = r.volume;
    let st = v.status.as_ref();
    if st.is_none_or(|s| s.phase != VolumePhase::Ready) {
        return Some(format!("volume {} is not Ready", v.name_any()));
    }
    if let Some(other) = r.other_round {
        return Some(format!(
            "snapshot {other} of the same volume is in its round"
        ));
    }
    if let Some((count, wait)) = r.backoff {
        return Some(format!(
            "{count} failed round(s) in a row: the next waits {} s",
            wait.as_secs()
        ));
    }
    // Every write after a snapshot takes metadata, and a pool that runs out
    // stops every volume in it.
    if !r.full_pools.is_empty() {
        return Some(format!(
            "thin pool metadata over {} percent used in {}: extend it or delete snapshots",
            model::METADATA_FULL_PERCENT,
            r.full_pools.join(", ")
        ));
    }
    if !r.replicated {
        return None;
    }
    if !r.stale.is_empty() {
        return Some(format!("agent not reachable on {}", r.stale.join(", ")));
    }
    let entries = st.map_or_default(|s| s.replicas.as_slice());
    let entry = |n: &str| entries.iter().find(|e| e.node == n);
    let primaries: Vec<&str> = r
        .nodes(None)
        .into_iter()
        .filter(|n| entry(n).is_some_and(|e| e.in_use))
        .collect();
    if primaries.len() > 1 {
        return Some(format!(
            "more than one Primary ({}): no round while two nodes write",
            primaries.join(", ")
        ));
    }
    let diskful = r.nodes(Some(Role::Diskful));
    let mut problems = Vec::new();
    for n in &diskful {
        let e = entry(n);
        let disk = e.and_then(|e| e.disk_state.as_deref());
        if disk != Some("UpToDate") {
            problems.push(format!("{n} is {}", disk.unwrap_or("unknown")));
        }
        if e.and_then(|e| e.observed_generation) != v.metadata.generation {
            problems.push(format!("{n} has not applied the current spec"));
        }
    }
    // Writers: diskful and attached replicas. A tiebreaker writes nothing.
    let writers = r
        .assignment
        .replicas
        .iter()
        .filter(|x| x.role != Role::Tiebreaker);
    for w in writers {
        for p in diskful.iter().filter(|p| **p != w.node) {
            let state = entry(&w.node).and_then(|e| e.peers.get(*p));
            if state.map(String::as_str) != Some("Connected") {
                problems.push(format!(
                    "{} to {p} is {}",
                    w.node,
                    state.map_or("unknown", String::as_str)
                ));
            }
        }
    }
    if st
        .and_then(|s| s.usable_bytes)
        .is_none_or(|u| u < v.spec.size_bytes)
    {
        problems.push("a resize is in flight".to_owned());
    }
    (!problems.is_empty()).then(|| format!("waiting: {}", problems.join("; ")))
}

/// Every listed replica suspends, within the bound. The bound wins over
/// late acks: suspends spread wider than it would outrun the agents'
/// resume deadlines.
fn suspending(r: &Round<'_>) -> Step {
    use SnapshotPhase as P;
    let listed = r.nodes(None);
    let errors: Vec<String> = listed
        .iter()
        .filter_map(|n| r.ack(n).filter(|a| a.phase == P::Suspending && !a.ok))
        .map(|a| format!("{}: {}", a.node, a.error.as_deref().unwrap_or("failed")))
        .collect();
    if !errors.is_empty() {
        return failed(format!("Suspending failed on {}", errors.join("; ")));
    }
    let missing: Vec<&str> = listed
        .iter()
        .filter(|n| !r.ack(n).is_some_and(|a| a.phase == P::Suspending && a.ok))
        .copied()
        .collect();
    if r.phase_for.is_some_and(|d| d >= r.suspend_timeout) {
        let error = late("suspend", r.suspend_timeout, &missing);
        return timed_out(error, &missing);
    }
    if !missing.is_empty() {
        return Step::Stay;
    }
    let entries = r
        .volume
        .status
        .as_ref()
        .map_or_default(|s| s.replicas.as_slice());
    let stale: Vec<&str> = r
        .nodes(Some(Role::Diskful))
        .into_iter()
        .filter(|n| {
            // No entry is not UpToDate: a replica just placed by
            // spec.evict has none yet, and its LV is blank.
            entries
                .iter()
                .find(|e| e.node == *n)
                .and_then(|e| e.disk_state.as_deref())
                .is_none_or(|d| !d.eq_ignore_ascii_case("UpToDate"))
        })
        .collect();
    if stale.is_empty() {
        go(P::Taking, None)
    } else {
        failed(format!("not UpToDate on {}", stale.join(", ")))
    }
}

/// Every listed replica acks Taking: a diskful one with its copy, the
/// others with IO still suspended at ack time. A node that acked Taking
/// resumes only once the phase leaves Taking or at RESUME_AFTER, past
/// every take window, so no write lands between two copies.
fn taking(r: &Round<'_>) -> Step {
    use SnapshotPhase as P;
    let asked: Vec<&model::AssignedReplica> = r
        .assignment
        .replicas
        .iter()
        .filter(|x| r.replicated || x.role == Role::Diskful)
        .collect();
    let errors: Vec<String> = asked
        .iter()
        .filter_map(|x| r.ack(&x.node))
        .filter(|a| matches!(a.phase, P::Suspending | P::Taking) && !a.ok)
        .map(|a| format!("{}: {}", a.node, a.error.as_deref().unwrap_or("failed")))
        .collect();
    if !errors.is_empty() {
        return failed(format!("Taking failed on {}", errors.join("; ")));
    }
    let missing: Vec<&str> = asked
        .iter()
        .filter(|x| {
            !r.ack(&x.node).is_some_and(|a| {
                a.phase == P::Taking && a.ok && (x.role != Role::Diskful || a.taken_pool.is_some())
            })
        })
        .map(|x| x.node.as_str())
        .collect();
    if missing.is_empty() {
        return go(P::Ready, None);
    }
    if r.phase_for.is_some_and(|d| d >= r.take_timeout) {
        let error = late("take", r.take_timeout, &missing);
        return timed_out(error, &missing);
    }
    Step::Stay
}

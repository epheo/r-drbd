//! Snapshot reconciler: drives the rounds through status.phase and the
//! agents' acks.
//!
//! A replicated restore starts without a sync, so the copies one round
//! takes must be identical: a round starts only on a volume in sync
//! everywhere, every replica suspends IO before any take, and every agent
//! resumes on its own (model::snapshot holds the bounds).

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, Preconditions};
use kube::{Api, ResourceExt};
use model::condition::{self, Condition, FALSE, TRUE, types};
use model::keys::FINALIZER_SNAPSHOT;
use model::{Assignment, Role, Snapshot, SnapshotAck, SnapshotPhase, Volume, VolumePhase};
use serde_json::json;
use tracing::{debug, info, warn};

use crate::store::Stores;
use crate::volume::{Cond, build_conditions};
use crate::{Ctx, Memory, apply_status_at, has_finalizer, set_finalizer, valid_name};

/// How long a Pending Snapshot waits for a Volume missing from the store.
pub const VOLUME_GRACE: Duration = crate::RESYNC;
/// The wait before a volume's next round after a failed one.
pub const BACKOFF_FIRST: Duration = Duration::from_secs(30);
/// The longest wait between two rounds of a volume, however many failed.
pub const BACKOFF_MAX: Duration = Duration::from_secs(600);
/// How long a Failed Snapshot stays before the controller deletes it.
pub const FAILED_KEPT: Duration = Duration::from_secs(3600);
/// How long a Snapshot may wait for its round to start. The delete of its
/// VolumeSnapshot waits as long, and a copy cut much later than asked for
/// serves no one.
pub const PENDING_BOUND: Duration = Duration::from_secs(3600);
/// A held round whose node must renew its agent Lease looks again after
/// this: a renewal of a fresh Lease wakes no pass.
const RENEWAL_WAIT: Duration = Duration::from_secs(model::keys::LEASE_RENEW_SECS + 1);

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

fn go(phase: SnapshotPhase, error: Option<String>) -> Step {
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
    // Each Secondary suspends after the Primary drained; with two
    // Primaries (a live migration) neither order holds for both.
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
        let error = format!(
            "suspend not acknowledged within {} s by {}",
            r.suspend_timeout.as_secs(),
            missing.join(", ")
        );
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
        let error = format!(
            "take not acknowledged within {} s by {}",
            r.take_timeout.as_secs(),
            missing.join(", ")
        );
        return timed_out(error, &missing);
    }
    Step::Stay
}

/// Nodes that may hold a snapshot LV: the agent acked its takenPool, or
/// it already works on the delete. Once the round reached Taking, also
/// every diskful node, since a node may have created the LV without
/// getting to write its ack; and while no ack names a takenPool (all
/// lost, or written before acks named it), every node that acked: each
/// finds its LV, if any, by search.
pub fn holders(acks: &[SnapshotAck], reached_taking: bool, diskful: &[String]) -> BTreeSet<String> {
    let none_taken = acks.iter().all(|a| a.taken_pool.is_none());
    let diskful = if reached_taking { diskful } else { &[] };
    acks.iter()
        .filter(|a| {
            a.taken_pool.is_some()
                || a.phase == SnapshotPhase::Deleting
                || (reached_taking && none_taken)
        })
        .map(|a| a.node.clone())
        .chain(diskful.iter().cloned())
        .collect()
}

/// The earliest creation time of a holder's snapshot LV: createdAt, so a
/// status rebuilt from the LVs equals the lost one.
pub fn earliest_holder(acks: &[SnapshotAck]) -> Option<Time> {
    acks.iter()
        .filter(|a| a.taken_pool.is_some())
        .filter_map(|a| a.lv_created_at.clone())
        .min_by_key(|t| t.0)
}

/// Every holder acked Deleting ok.
pub fn deleted_everywhere(acks: &[SnapshotAck], holders: &BTreeSet<String>) -> bool {
    holders.iter().all(|n| {
        acks.iter()
            .any(|a| a.node == *n && a.phase == SnapshotPhase::Deleting && a.ok)
    })
}

#[derive(Debug, Clone, PartialEq)]
struct Owned {
    phase: Option<SnapshotPhase>,
    conditions: Vec<Condition>,
    size_bytes: Option<u64>,
    created_at: Option<Time>,
    phase_since: Option<Time>,
    file_system: Option<String>,
    source_replicas: Option<u32>,
    copies_identical: Option<bool>,
    last_error: Option<String>,
    observed_generation: Option<i64>,
    /// The Ready reason of a discovery's outcome or delay; the phase alone
    /// names the others.
    reason: Option<&'static str>,
}

impl Owned {
    fn current(s: &Snapshot) -> Self {
        let st = s.status.clone().unwrap_or_default();
        let ready = condition::get(&st.conditions, types::READY);
        Self {
            phase: st.phase,
            reason: ready.and_then(|c| {
                [DISCOVERY_INCOMPLETE, SNAPSHOT_LOST, TAGS_DISAGREE]
                    .into_iter()
                    .find(|r| *r == c.reason)
            }),
            conditions: ready.cloned().into_iter().collect(),
            size_bytes: st.size_bytes,
            created_at: st.created_at,
            phase_since: st.phase_since,
            file_system: st.file_system,
            source_replicas: st.source_replicas,
            copies_identical: st.copies_identical,
            last_error: st.last_error,
            observed_generation: st.observed_generation,
        }
    }

    fn json(&self) -> serde_json::Value {
        let mut s = json!({ "conditions": self.conditions });
        if let Some(m) = s.as_object_mut() {
            if let Some(v) = self.phase {
                m.insert("phase".into(), json!(v));
            }
            if let Some(v) = self.size_bytes {
                m.insert("sizeBytes".into(), json!(v));
            }
            if let Some(v) = &self.created_at {
                m.insert("createdAt".into(), json!(v));
            }
            if let Some(v) = &self.file_system {
                m.insert("fileSystem".into(), json!(v));
            }
            if let Some(v) = self.source_replicas {
                m.insert("sourceReplicas".into(), json!(v));
            }
            if let Some(v) = self.copies_identical {
                m.insert("copiesIdentical".into(), json!(v));
            }
            if let Some(v) = &self.phase_since {
                m.insert("phaseSince".into(), json!(v));
            }
            if let Some(v) = &self.last_error {
                m.insert("lastError".into(), json!(v));
            }
            if let Some(v) = self.observed_generation {
                m.insert("observedGeneration".into(), json!(v));
            }
        }
        s
    }
}

fn ready_cond(phase: SnapshotPhase, error: Option<&str>, reason: Option<&'static str>) -> Cond {
    let message = error.unwrap_or_default().to_owned();
    match phase {
        SnapshotPhase::Discovering => Cond {
            status: FALSE,
            reason: reason
                .filter(|r| *r == DISCOVERY_INCOMPLETE)
                .unwrap_or("Discovering"),
            message,
        },
        SnapshotPhase::Lost => Cond {
            status: FALSE,
            reason: reason
                .filter(|r| *r == TAGS_DISAGREE)
                .unwrap_or(SNAPSHOT_LOST),
            message,
        },
        SnapshotPhase::Ready => Cond {
            status: TRUE,
            reason: "Ready",
            message: String::new(),
        },
        p => Cond {
            status: FALSE,
            reason: phase_reason(p),
            message,
        },
    }
}

fn phase_reason(p: SnapshotPhase) -> &'static str {
    match p {
        SnapshotPhase::Pending => "Pending",
        SnapshotPhase::Suspending => "Suspending",
        SnapshotPhase::Taking => "Taking",
        SnapshotPhase::Ready => "Ready",
        SnapshotPhase::Failed => "Failed",
        SnapshotPhase::Deleting => "Deleting",
        SnapshotPhase::Discovering => "Discovering",
        SnapshotPhase::Lost => "Lost",
        SnapshotPhase::Unknown => "Unknown",
    }
}

/// Returns whether a patch went through.
async fn write(api: &Api<Snapshot>, s: &Snapshot, mut wanted: Owned) -> bool {
    let Some(phase) = wanted.phase else {
        return false;
    };
    // Every path into a phase starts its clock: the round bounds and the
    // Failed expiry count from it.
    if s.status.as_ref().and_then(|st| st.phase) != Some(phase) {
        wanted.phase_since = Some(crate::now());
    }
    let existing = s
        .status
        .as_ref()
        .map_or_default(|st| st.conditions.as_slice());
    let cond = ready_cond(phase, wanted.last_error.as_deref(), wanted.reason);
    wanted.conditions = build_conditions(existing, &[(types::READY, &cond)], s.metadata.generation);
    wanted.observed_generation = s.metadata.generation;
    if Owned::current(s) == wanted {
        return false;
    }
    // Computed from `s`: a store copy that lags must never move the phase
    // backwards, e.g. a started round back to Pending.
    let rv = s.metadata.resource_version.as_deref();
    apply_status_at(api, &s.name_any(), rv, wanted.json()).await
}

/// Returns the time left until the earliest bound, if any.
pub(crate) async fn reconcile_all(ctx: &Ctx<'_>, memory: &mut Memory) -> Option<Duration> {
    let api: Api<Snapshot> = Api::all(ctx.client.clone());
    let snapshots = Stores::sorted(&ctx.stores.snapshots);
    let restores = restoring_from(&Stores::sorted(&ctx.stores.volumes));
    let pools = pools_by_node(&Stores::sorted(&ctx.stores.pools));
    let mut wake: Option<Duration> = None;
    for s in snapshots {
        if let Some(d) = reconcile(ctx, memory, &api, &s, &restores, &pools).await {
            wake = Some(wake.map_or(d, |w| w.min(d)));
        }
    }
    wake
}

/// What a Snapshot whose Volume is not usable does: Failed once the volume
/// is going away or stayed absent past the grace (the store may lag behind
/// a Volume created just before), else Pending with when to look again.
pub fn without_volume(
    phase: SnapshotPhase,
    name: &str,
    volume: Option<&Volume>,
    age: Duration,
) -> (SnapshotPhase, String, Option<Duration>) {
    let pending = phase == SnapshotPhase::Pending;
    match volume {
        Some(v) if v.metadata.deletion_timestamp.is_some() && pending => (
            SnapshotPhase::Failed,
            format!("volume {name} is being deleted"),
            None,
        ),
        Some(_) if pending => (phase, format!("volume {name} is not placed yet"), None),
        None if pending && age < VOLUME_GRACE => (
            phase,
            format!("volume {name} not found"),
            Some(VOLUME_GRACE.saturating_sub(age)),
        ),
        Some(_) => (
            SnapshotPhase::Failed,
            format!("volume {name} is not placed"),
            None,
        ),
        None => (
            SnapshotPhase::Failed,
            format!("volume {name} not found"),
            None,
        ),
    }
}

async fn reconcile(
    ctx: &Ctx<'_>,
    memory: &mut Memory,
    api: &Api<Snapshot>,
    s: &Snapshot,
    restores: &BTreeMap<String, String>,
    pools: &BTreeMap<String, Vec<String>>,
) -> Option<Duration> {
    let name = s.name_any();
    let current = Owned::current(s);
    let volume = ctx.stores.volume(&s.spec.volume).filter(|v| s.is_of(v));
    let assignment = volume
        .as_deref()
        .and_then(|v| memory.assignment(v).cloned());
    let diskful: Vec<String> = assignment
        .iter()
        .flat_map(|a| &a.replicas)
        .filter(|r| r.role == Role::Diskful)
        .map(|r| r.node.clone())
        .collect();
    if !has_finalizer(s, FINALIZER_SNAPSHOT) {
        if s.metadata.deletion_timestamp.is_none() {
            first_status(api, s, current).await;
        }
        return None;
    }
    if s.status_lost() {
        start_discovery(api, s).await;
        return None;
    }
    // A deleting Snapshot finishes its discovery first: the copies found
    // are the ones its delete removes.
    if current.phase == Some(SnapshotPhase::Discovering) {
        return discover(ctx, api, s, current, pools).await;
    }
    if s.metadata.deletion_timestamp.is_some() {
        let restoring = s.uid().and_then(|u| restores.get(&u)).map(String::as_str);
        let exists = |n: &str| ctx.stores.node(n).is_some();
        delete(api, s, current, &diskful, restoring, &exists).await;
        return None;
    }
    let phase = current.phase?;
    if phase == SnapshotPhase::Ready {
        record_proof(ctx, api, s, current).await;
        return None;
    }
    if phase == SnapshotPhase::Failed {
        return expire(api, s, current).await;
    }
    // Unknown: a phase another version wrote. Left as it is, like Lost:
    // rewriting it could fail a newer version's good snapshot.
    if matches!(phase, SnapshotPhase::Lost | SnapshotPhase::Unknown) {
        return None;
    }
    if !valid_name(&name) {
        let error = format!("name must match {}", model::keys::NAME_PATTERN);
        fail(api, s, current, error).await;
        return None;
    }
    let usable = volume
        .as_deref()
        .filter(|v| v.metadata.deletion_timestamp.is_none() || phase != SnapshotPhase::Pending);
    let (Some(v), Some(a)) = (usable, assignment) else {
        let age = s
            .metadata
            .creation_timestamp
            .as_ref()
            .map_or(Duration::ZERO, |t| {
                Duration::try_from(Timestamp::now().duration_since(t.0)).unwrap_or(Duration::ZERO)
            });
        let (phase, error, wake) = without_volume(phase, &s.spec.volume, volume.as_deref(), age);
        write(
            api,
            s,
            Owned {
                phase: Some(phase),
                last_error: Some(error),
                ..current
            },
        )
        .await;
        return wake;
    };
    // Before any suspend: a snapshot LV name LVM would refuse in some
    // replica's VG fails the snapshot here, not in Taking with IO suspended.
    if phase == SnapshotPhase::Pending
        && let Some(error) = lv_name_problem(ctx, &a, &s.spec.volume, &name)
    {
        fail(api, s, current, error).await;
        return None;
    }
    // A bounded phase without a start (written by hand or by an older
    // controller): the bound starts now, persisted so it does not slide.
    if bound(ctx, phase).is_some() && current.phase_since.is_none() {
        info!(
            snapshot = name,
            ?phase,
            "phase without phaseSince; starting the bound now"
        );
        let wanted = Owned {
            phase_since: Some(crate::now()),
            ..current
        };
        write(api, s, wanted).await;
        return bound(ctx, phase);
    }
    step(ctx, memory, api, s, v, &a, phase, current).await
}

/// The first status comes before the finalizer, so no version of the
/// object has the finalizer without a phase.
async fn first_status(api: &Api<Snapshot>, s: &Snapshot, current: Owned) {
    if current.phase.is_none() {
        let wanted = Owned {
            phase: Some(SnapshotPhase::Pending),
            ..current
        };
        write(api, s, wanted).await;
    } else {
        set_finalizer(api, s, FINALIZER_SNAPSHOT, true).await;
    }
}

/// The time left before a Snapshot that failed at `since` is deleted.
pub fn failed_left(since: &Time, now: Timestamp) -> Duration {
    let elapsed = Duration::try_from(now.duration_since(since.0)).unwrap_or_default();
    FAILED_KEPT.saturating_sub(elapsed)
}

/// Deletes a Failed Snapshot FAILED_KEPT after it failed; returns the time
/// left. The sidecar deletes only a snapshot whose CreateSnapshot once
/// succeeded: it has no handle for one whose VolumeSnapshot went first.
async fn expire(api: &Api<Snapshot>, s: &Snapshot, current: Owned) -> Option<Duration> {
    let Some(since) = &current.phase_since else {
        // Failed by an older controller: the clock starts now.
        let wanted = Owned {
            phase_since: Some(crate::now()),
            ..current
        };
        write(api, s, wanted).await;
        return Some(FAILED_KEPT);
    };
    let left = failed_left(since, Timestamp::now());
    if !left.is_zero() {
        return Some(left);
    }
    let name = s.name_any();
    // A CSI retry may have replaced it under the same name meanwhile.
    let dp = DeleteParams {
        preconditions: Some(Preconditions {
            uid: s.uid(),
            resource_version: None,
        }),
        ..DeleteParams::default()
    };
    match api.delete(&name, &dp).await {
        Ok(_) => info!(snapshot = name, "failed snapshot deleted"),
        Err(kube::Error::Api(e)) if e.is_conflict() || e.is_not_found() => {}
        Err(e) => warn!(snapshot = name, error = %e, "deleting the failed snapshot failed"),
    }
    None
}

async fn fail(api: &Api<Snapshot>, s: &Snapshot, current: Owned, error: String) {
    let wanted = Owned {
        phase: Some(SnapshotPhase::Failed),
        last_error: Some(error),
        ..current
    };
    write(api, s, wanted).await;
}

/// Ready reason: a discovery still waits for some node past its bound.
pub const DISCOVERY_INCOMPLETE: &str = "DiscoveryIncomplete";
/// Ready reason of Lost: no node with a Pool holds a copy.
pub const SNAPSHOT_LOST: &str = "SnapshotLost";
/// Ready reason of Lost: the copies' tags record different values.
pub const TAGS_DISAGREE: &str = "TagsDisagree";
/// Warning Event: a discovery waits for silent nodes past its bound.
pub const IMAGE_DISCOVERY_INCOMPLETE: &str = "ImageDiscoveryIncomplete";
/// Warning Event: a discovery ended Lost.
pub const IMAGE_LOST: &str = "ImageLost";

/// Starts a discovery: phase Discovering and no ack, in one merge patch
/// on the version read, so no old ack acts as a holder or holds a Pool. An
/// apply could not remove the agents' entries. Every field a discovery
/// rebuilds goes too, so the outcome holds only what the disks say.
pub async fn start_discovery(api: &Api<Snapshot>, s: &Snapshot) {
    let name = s.name_any();
    let existing = s
        .status
        .as_ref()
        .map_or_default(|st| st.conditions.as_slice());
    let cond = ready_cond(SnapshotPhase::Discovering, None, None);
    let conditions = build_conditions(existing, &[(types::READY, &cond)], s.metadata.generation);
    let patch = json!({
        "metadata": { "resourceVersion": s.metadata.resource_version },
        "status": {
            "phase": SnapshotPhase::Discovering,
            "acks": [],
            "phaseSince": crate::now(),
            "conditions": conditions,
            "observedGeneration": s.metadata.generation,
            "sizeBytes": null,
            "createdAt": null,
            "sourceReplicas": null,
            "copiesIdentical": null,
            "fileSystem": null,
            "lastError": null,
        },
    });
    let pp = PatchParams {
        field_manager: Some(model::keys::CONTROLLER_FIELD_MANAGER.to_owned()),
        ..PatchParams::default()
    };
    match api.patch_status(&name, &pp, &Patch::Merge(&patch)).await {
        Ok(_) => warn!(snapshot = name, "status lost: discovering its copies"),
        Err(kube::Error::Api(e)) if e.is_conflict() || e.is_not_found() => {
            debug!(snapshot = name, "discovery start raced; retrying next pass");
        }
        Err(e) => warn!(snapshot = name, error = %e, "discovery start failed"),
    }
}

/// Every node with a Pool object, with its Pool uids sorted: the nodes a
/// discovery asks, since the source's nodes are often unknown by then. A
/// Pool recreated under its name may point elsewhere: an answer for the
/// old one says nothing of it.
pub fn pools_by_node(pools: &[std::sync::Arc<model::Pool>]) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for p in pools {
        out.entry(p.spec.node.clone())
            .or_default()
            .extend(p.metadata.uid.clone());
    }
    for uids in out.values_mut() {
        uids.sort();
    }
    out
}

/// Whether `node`, with Pools `pools`, still owes the discovery of `s` an
/// answer. A failed search is no answer but owes nothing more: deleting a
/// Pool is then the way to give up on that node's copies.
pub fn owes_answer(s: &Snapshot, node: &str, pools: &[String]) -> bool {
    let Some(st) = s.status.as_ref() else {
        return false;
    };
    if st.phase != Some(SnapshotPhase::Discovering) {
        return false;
    }
    let ack = st.acks.iter().find(|a| a.node == node);
    !ack.is_some_and(|a| {
        a.phase == SnapshotPhase::Discovering
            && a.phase_since == st.phase_since
            && (!a.ok || a.searched_pools == pools)
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Discovery {
    /// Nodes asked that have not answered for their current Pools: an
    /// agent that is down could hold a copy.
    Waiting(Vec<String>),
    Ready {
        size_bytes: u64,
        source_replicas: u32,
        created_at: Option<Time>,
    },
    Lost {
        reason: &'static str,
        message: String,
    },
}

/// The decision, pure: only once every node with a Pool answered this
/// discovery, started at `since`, for its current Pools; a failed search
/// is no answer.
pub fn discovery(
    acks: &[SnapshotAck],
    since: Option<&Time>,
    pools: &BTreeMap<String, Vec<String>>,
) -> Discovery {
    let mut silent = Vec::new();
    let mut found = Vec::new();
    for (node, names) in pools {
        let answer = acks.iter().find(|a| {
            a.node == *node
                && a.phase == SnapshotPhase::Discovering
                && a.ok
                && a.phase_since.as_ref() == since
                && a.searched_pools == *names
        });
        match answer {
            None => silent.push(node.clone()),
            Some(a) if a.found == Some(true) => found.push(a),
            Some(_) => {}
        }
    }
    if !silent.is_empty() {
        return Discovery::Waiting(silent);
    }
    if found.is_empty() {
        return Discovery::Lost {
            reason: SNAPSHOT_LOST,
            message: "no copy on any node with a Pool".to_owned(),
        };
    }
    let tags: BTreeSet<(Option<u64>, Option<u32>)> = found
        .iter()
        .map(|a| (a.tag_size_bytes, a.tag_source_replicas))
        .collect();
    match tags.into_iter().collect::<Vec<_>>()[..] {
        [(Some(size_bytes), Some(source_replicas))] => Discovery::Ready {
            size_bytes,
            source_replicas,
            created_at: found
                .iter()
                .filter_map(|a| a.lv_created_at.clone())
                .min_by_key(|t| t.0),
        },
        _ => Discovery::Lost {
            reason: TAGS_DISAGREE,
            message: format!(
                "the copies' tags disagree: {}",
                found
                    .iter()
                    .map(|a| format!(
                        "{} size {:?} replicas {:?}",
                        a.node, a.tag_size_bytes, a.tag_source_replicas
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        },
    }
}

/// One step of a discovery; returns when to look again.
async fn discover(
    ctx: &Ctx<'_>,
    api: &Api<Snapshot>,
    s: &Snapshot,
    current: Owned,
    pools: &BTreeMap<String, Vec<String>>,
) -> Option<Duration> {
    let name = s.name_any();
    let Some(since) = &current.phase_since else {
        let wanted = Owned {
            phase_since: Some(crate::now()),
            ..current
        };
        write(api, s, wanted).await;
        return Some(model::snapshot::DISCOVERY_SILENT);
    };
    let elapsed = Duration::try_from(Timestamp::now().duration_since(since.0)).unwrap_or_default();
    let acks = s.status.as_ref().map_or_default(|st| st.acks.as_slice());
    match discovery(acks, Some(since), pools) {
        Discovery::Waiting(silent) => {
            let message = format!("waiting for the answer of {}", silent.join(", "));
            let bound = model::snapshot::DISCOVERY_SILENT;
            let late = elapsed >= bound;
            let reason = late.then_some(DISCOVERY_INCOMPLETE);
            let first = late && current.reason != reason;
            let wanted = Owned {
                last_error: Some(message.clone()),
                reason,
                ..current
            };
            if write(api, s, wanted).await && first {
                warn!(snapshot = name, message, "discovery incomplete");
                crate::warning_event(ctx.client, s, IMAGE_DISCOVERY_INCOMPLETE, &message).await;
            }
            (!late).then(|| bound.saturating_sub(elapsed))
        }
        Discovery::Ready {
            size_bytes,
            source_replicas,
            created_at,
        } => {
            info!(
                snapshot = name,
                size_bytes, source_replicas, "status rebuilt from the copies"
            );
            let wanted = Owned {
                phase: Some(SnapshotPhase::Ready),
                size_bytes: Some(size_bytes),
                source_replicas: Some(source_replicas),
                created_at,
                last_error: None,
                reason: None,
                ..current
            };
            write(api, s, wanted).await;
            None
        }
        Discovery::Lost { reason, message } => {
            let wanted = Owned {
                phase: Some(SnapshotPhase::Lost),
                last_error: Some(message.clone()),
                reason: Some(reason),
                ..current
            };
            if write(api, s, wanted).await {
                warn!(snapshot = name, reason, message, "snapshot lost");
                let message = format!("{reason}: {message}; restores refused, copies kept");
                crate::warning_event(ctx.client, s, IMAGE_LOST, &message).await;
            }
            None
        }
    }
}

/// What the holders' digests prove, once every holder acked one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proof {
    pub identical: bool,
    /// Each holder with its digest, for the Event.
    pub digests: String,
}

/// The proof to write, None while a digest is pending or once written.
/// A holder is a node whose ack names takenPool. With fewer holders than
/// the source had replicas, a lost ack may still come back with another
/// digest, so nothing is written.
pub fn copies_proof(st: &model::SnapshotStatus) -> Option<Proof> {
    if st.copies_identical.is_some() {
        return None;
    }
    let digests = st
        .acks
        .iter()
        .filter(|a| a.taken_pool.is_some())
        .map(|a| Some((a.node.as_str(), a.digest.as_deref()?, a.digest_bytes?)))
        .collect::<Option<Vec<_>>>()?;
    let n = u32::try_from(digests.len()).ok()?;
    if n < st.source_replicas?.max(1) {
        return None;
    }
    let identical = digests
        .windows(2)
        .all(|w| (w[0].1, w[0].2) == (w[1].1, w[1].2));
    let digests = digests
        .iter()
        .map(|(n, d, b)| format!("{n} {d} over {b} bytes"))
        .collect::<Vec<_>>()
        .join(", ");
    Some(Proof { identical, digests })
}

/// Writes copiesIdentical once; copies that differ get one Warning Event.
async fn record_proof(ctx: &Ctx<'_>, api: &Api<Snapshot>, s: &Snapshot, current: Owned) {
    let Some(p) = s.status.as_ref().and_then(copies_proof) else {
        return;
    };
    let name = s.name_any();
    let wanted = Owned {
        copies_identical: Some(p.identical),
        ..current
    };
    if !write(api, s, wanted).await {
        return;
    }
    if p.identical {
        info!(snapshot = name, "holder copies identical");
    } else {
        warn!(snapshot = name, digests = p.digests, "holder copies differ");
        let message = format!(
            "holder copies differ, restores sync from one copy: {}",
            p.digests
        );
        crate::warning_event(ctx.client, s, IMAGE_COPIES_DIFFER, &message).await;
    }
}

/// Warning Event: the holders' digests of a Snapshot differ.
pub const IMAGE_COPIES_DIFFER: &str = "ImageCopiesDiffer";

/// Why the snapshot LV cannot be made in the VG of some diskful replica.
/// A Pool not in the store yet is skipped; the agents check again before
/// they suspend.
fn lv_name_problem(
    ctx: &Ctx<'_>,
    a: &model::Assignment,
    volume: &str,
    snapshot: &str,
) -> Option<String> {
    let lv = lvm::names::snapshot_lv(volume, snapshot);
    a.replicas
        .iter()
        .filter(|r| r.role == Role::Diskful)
        .filter_map(|r| ctx.stores.pool(r.pool.as_deref()?))
        .find_map(|p| {
            lvm::names::check_new_lv(&p.spec.vg, &lv)
                .err()
                .map(|e| format!("pool {}: {e}", p.name_any()))
        })
}

/// One state machine step for a snapshot whose volume is placed.
#[allow(clippy::too_many_arguments)]
async fn step(
    ctx: &Ctx<'_>,
    memory: &mut Memory,
    api: &Api<Snapshot>,
    s: &Snapshot,
    v: &Volume,
    a: &Assignment,
    phase: SnapshotPhase,
    current: Owned,
) -> Option<Duration> {
    // Measured from the persisted start, so a controller restart keeps the bound.
    let phase_for = current.phase_since.as_ref().map(|t| {
        Duration::try_from(Timestamp::now().duration_since(t.0)).unwrap_or(Duration::ZERO)
    });
    let acks = s.status.as_ref().map_or_default(|st| st.acks.as_slice());
    let failures = v.uid().and_then(|u| memory.round_failures.get(&u));
    let silent =
        |n: &str| failures.is_some_and(|f| f.awaits_renewal(n, ctx.stores.agent_renewed_at(n)));
    let stale: Vec<String> = a
        .replicas
        .iter()
        .filter(|r| !ctx.stores.agent_fresh(&r.node) || silent(&r.node))
        .map(|r| r.node.clone())
        .collect();
    // A node gone stale wakes a pass when it comes back; one still fresh
    // renews without a wake.
    let renewal = a
        .replicas
        .iter()
        .any(|r| silent(&r.node) && ctx.stores.agent_fresh(&r.node));
    let backoff = failures.and_then(|f| {
        let wait = f.backoff(ctx.cfg.round_backoff);
        let left = (f.at + wait).saturating_duration_since(Instant::now());
        (!left.is_zero()).then_some((f.count, wait, left))
    });
    let other = crate::volume::snapshot_in_progress(ctx.stores, &s.spec.volume);
    let other_left = other
        .as_deref()
        .and_then(|n| ctx.stores.snapshot(n))
        .and_then(|o| crate::volume::lost_freeze_left(&o, Timestamp::now()));
    let full_pools: Vec<String> = a
        .replicas
        .iter()
        .filter(|r| r.role == Role::Diskful)
        .filter_map(|r| ctx.stores.pool(r.pool.as_deref()?))
        .filter(|p| {
            let used = p.status.as_ref().and_then(|s| s.metadata_used_percent);
            used.is_some_and(|u| u > model::METADATA_FULL_PERCENT)
        })
        .map(|p| format!("Pool {}", p.name_any()))
        .collect();
    let round = Round {
        phase,
        replicated: v.spec.replicas >= 2,
        volume: v,
        assignment: a,
        acks,
        stale: &stale,
        full_pools: &full_pools,
        other_round: other.as_deref(),
        backoff: backoff.map(|(count, wait, _)| (count, wait)),
        phase_for,
        take_timeout: ctx.cfg.take_timeout,
        suspend_timeout: ctx.cfg.suspend_timeout,
    };
    let mut step = next(&round);
    if phase == SnapshotPhase::Pending && matches!(step, Step::Go { .. }) {
        match live_round(api, s).await {
            Ok(None) => {}
            Ok(Some(other)) => {
                step = Step::Hold(format!(
                    "snapshot {other} of the same volume is in its round"
                ));
            }
            Err(e) => step = Step::Hold(format!("reading snapshots: {e}")),
        }
    }
    if phase == SnapshotPhase::Pending
        && let Step::Hold(why) = &step
        && waited(s, &crate::now()) >= ctx.cfg.pending_timeout
    {
        let error = format!(
            "not started within {} s: {why}",
            ctx.cfg.pending_timeout.as_secs()
        );
        fail(api, s, current, error).await;
        return Some(FAILED_KEPT);
    }
    // A held round looks again when a timed hold ends, not on the resync.
    let wake = match step {
        Step::Hold(_) => [
            backoff.map(|(_, _, left)| left),
            other_left,
            renewal.then_some(RENEWAL_WAIT),
        ]
        .into_iter()
        .flatten()
        .min(),
        _ => None,
    };
    let left = apply_step(ctx, memory, api, s, v, phase, current, phase_for, step).await;
    left.or(wake)
}

/// Time from the Snapshot's creation to `at`.
fn waited(s: &Snapshot, at: &Time) -> Duration {
    s.metadata
        .creation_timestamp
        .as_ref()
        .and_then(|t| Duration::try_from(at.0.duration_since(t.0)).ok())
        .unwrap_or_default()
}

/// Failed this long after its creation: most likely no round ever ran.
pub fn gave_up_waiting(s: &Snapshot, pending_timeout: Duration) -> bool {
    let st = s.status.as_ref();
    st.is_some_and(|st| st.phase == Some(SnapshotPhase::Failed))
        && st
            .and_then(|st| st.phase_since.as_ref())
            .is_some_and(|t| waited(s, t) >= pending_timeout)
}

/// Another Snapshot of the volume in its round, as the API server has it.
/// The store may not show a round this controller started a moment ago,
/// and two rounds at once would let one resume IO under the other's take.
async fn live_round(api: &Api<Snapshot>, s: &Snapshot) -> Result<Option<String>, kube::Error> {
    let all = api.list(&ListParams::default()).await?;
    Ok(all
        .items
        .iter()
        .filter(|x| x.metadata.uid != s.metadata.uid && x.spec.volume == s.spec.volume)
        .find(|x| crate::volume::round_running(x))
        .map(ResourceExt::name_any))
}

/// The bound of a phase, if it has one.
fn bound(ctx: &Ctx<'_>, phase: SnapshotPhase) -> Option<Duration> {
    match phase {
        SnapshotPhase::Suspending => Some(ctx.cfg.suspend_timeout),
        SnapshotPhase::Taking => Some(ctx.cfg.take_timeout),
        _ => None,
    }
}

/// What restores can rely on: the requested size, or less while a replica
/// has not grown to it yet. The DRBD device is larger than the request (the LV
/// rounds up to an extent), so reporting it would refuse a same-size restore.
pub fn restore_size(v: &Volume) -> u64 {
    let usable = v.status.as_ref().and_then(|st| st.usable_bytes);
    usable.map_or(v.spec.size_bytes, |u| u.min(v.spec.size_bytes))
}

/// Wait before trying again a phase write that did not land mid round: IO
/// is frozen, and nothing changed that would wake a pass before the resync.
const FROZEN_RETRY: Duration = Duration::from_secs(1);

/// When to look again after the phase write of a round.
fn after_write(landed: bool, from: SnapshotPhase, bound: Option<Duration>) -> Option<Duration> {
    let frozen = matches!(from, SnapshotPhase::Suspending | SnapshotPhase::Taking);
    if !landed && frozen {
        return Some(FROZEN_RETRY);
    }
    bound
}

/// Writes the outcome of one step; returns when to look again.
#[allow(clippy::too_many_arguments)]
async fn apply_step(
    ctx: &Ctx<'_>,
    memory: &mut Memory,
    api: &Api<Snapshot>,
    s: &Snapshot,
    v: &Volume,
    from: SnapshotPhase,
    current: Owned,
    phase_for: Option<Duration>,
    step: Step,
) -> Option<Duration> {
    let name = s.name_any();
    match step {
        Step::Stay => {
            let left = bound(ctx, from)
                .zip(phase_for)
                .map(|(b, t)| b.saturating_sub(t));
            write(api, s, current).await;
            left
        }
        Step::Hold(why) => {
            if current.last_error.as_deref() != Some(why.as_str()) {
                debug!(snapshot = name, why, "snapshot round held");
            }
            let wanted = Owned {
                last_error: Some(why),
                ..current
            };
            write(api, s, wanted).await;
            None
        }
        Step::Go {
            phase,
            error,
            silent,
        } => {
            let mut wanted = current;
            if from == SnapshotPhase::Pending {
                wanted.last_error = None;
            }
            if phase == SnapshotPhase::Taking {
                wanted.size_bytes = Some(restore_size(v));
                // A restore starts with the source's filesystem marker.
                wanted.file_system = v.status.as_ref().and_then(|st| st.file_system.clone());
                wanted.source_replicas = Some(v.spec.replicas);
            }
            if phase == SnapshotPhase::Ready && wanted.created_at.is_none() {
                let acks = s.status.as_ref().map(|st| st.acks.as_slice());
                wanted.created_at =
                    Some(earliest_holder(acks.unwrap_or_default()).unwrap_or_else(crate::now));
            }
            if error.is_some() {
                wanted.last_error = error;
            }
            info!(snapshot = name, ?from, to = ?phase, error = ?wanted.last_error, "snapshot round");
            wanted.phase = Some(phase);
            let landed = write(api, s, wanted).await;
            if landed && let Some(uid) = v.uid() {
                if phase == SnapshotPhase::Ready {
                    memory.round_failures.remove(&uid);
                } else if phase == SnapshotPhase::Failed {
                    let count = memory.round_failures.get(&uid).map_or(0, |f| f.count) + 1;
                    let at = Instant::now();
                    memory
                        .round_failures
                        .insert(uid, Failures { at, count, silent });
                }
            }
            after_write(landed, from, bound(ctx, phase))
        }
    }
}

/// Snapshot uid to one placed restore from it without its first data yet.
/// Its holders still need their copy: a lost LV is restored again until
/// initializedAt, and a replica without a copy turns the restore into a
/// full sync. Built once per pass.
pub fn restoring_from(volumes: &[std::sync::Arc<Volume>]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for v in volumes {
        let Some(uid) = v.restoring().and_then(|s| s.snapshot_uid.as_ref()) else {
            continue;
        };
        if v.spec.assignment.is_some() && v.metadata.deletion_timestamp.is_none() {
            out.entry(uid.clone()).or_insert_with(|| v.name_any());
        }
    }
    out
}

/// Releases the finalizer once every node that may hold the LV removed it,
/// and no uninitialized restore reads from it. A holder whose Node object
/// is gone took its LV with it; one whose agent is only stale may return.
async fn delete(
    api: &Api<Snapshot>,
    s: &Snapshot,
    current: Owned,
    diskful: &[String],
    restoring: Option<&str>,
    exists: &(dyn Fn(&str) -> bool + Sync),
) {
    if !has_finalizer(s, FINALIZER_SNAPSHOT) {
        return;
    }
    let acks = s.status.as_ref().map_or_default(|st| st.acks.as_slice());
    // sizeBytes is written on the way into Taking.
    let reached_taking = current.size_bytes.is_some()
        || matches!(
            current.phase,
            Some(SnapshotPhase::Taking | SnapshotPhase::Ready)
        );
    let mut held = holders(acks, reached_taking, diskful);
    held.retain(|n| exists(n));
    if let Some(v) = restoring {
        debug!(
            snapshot = s.name_any(),
            volume = v,
            "kept for a restore not initialized yet"
        );
    }
    if restoring.is_none() && deleted_everywhere(acks, &held) {
        info!(
            snapshot = s.name_any(),
            "snapshot removed on every node; releasing"
        );
        set_finalizer(api, s, FINALIZER_SNAPSHOT, false).await;
    } else {
        let wanted = Owned {
            phase: Some(SnapshotPhase::Deleting),
            ..current
        };
        write(api, s, wanted).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use SnapshotPhase as P;
    use model::{AssignedReplica, ReplicaStatus, VolumeStatus};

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
        failed_with(&c.next(), "within 30 s");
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
}

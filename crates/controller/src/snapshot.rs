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
use kube::api::{DeleteParams, ListParams, Preconditions};
use kube::{Api, ResourceExt};
use model::condition::{self, Condition, FALSE, TRUE, types};
use model::keys::FINALIZER_SNAPSHOT;
use model::{Assignment, Role, Snapshot, SnapshotAck, SnapshotPhase, Volume};
use serde_json::json;
use tracing::{debug, info, warn};

use crate::conditions::{Cond, build_conditions};
use crate::store::Stores;
use crate::{Ctx, Memory, apply_status_at, has_finalizer, set_finalizer, valid_name};

mod discovery;
mod round;
mod state;

use discovery::discover;
pub use discovery::{
    DISCOVERY_INCOMPLETE, Discovery, IMAGE_DISCOVERY_INCOMPLETE, IMAGE_LOST, Proof, SNAPSHOT_LOST,
    TAGS_DISAGREE, copies_proof, discovery, owes_answer, pools_by_node, start_discovery,
};
pub use round::{Failures, Round, Step, next, start_blocker};
pub(crate) use state::snapshot_in_progress;
pub use state::{
    lost_freeze_left, round_running, round_running_at, snapshot_holders, taken_before_tags,
};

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
    let other = snapshot_in_progress(ctx.stores, &s.spec.volume);
    let other_left = other
        .as_deref()
        .and_then(|n| ctx.stores.snapshot(n))
        .and_then(|o| lost_freeze_left(&o, Timestamp::now()));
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
        .find(|x| round_running(x))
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
mod tests;

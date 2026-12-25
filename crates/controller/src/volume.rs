//! Volume reconciler: placement and allocation, status aggregation from
//! the agents' replica entries, deletion.
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::{Api, ResourceExt};
use model::condition::{FALSE, types};
use model::keys::FINALIZER_VOLUME;
use model::{Assignment, SplitPair, Volume, VolumePhase, VolumeStatus};
use tracing::info;

use crate::conditions::Cond;
use crate::store::Stores;
use crate::{Ctx, Memory, has_finalizer, set_finalizer, valid_volume_name};

mod attach;
mod evict;
mod peers;
mod place;
mod resolve;
mod status;
mod summary;

pub use evict::patch_not_applied;
pub use peers::{Announced, PEER_CLEAR_GRACE, ProbesSeen, note_probes};
pub use place::{Outcome, pool_views, write_assignment};

use attach::{attach_report, converge};
use evict::{evict_step, remove_orphans};
use peers::{AgentLease, awaiting_renewal, peer_event, probe_counts, probe_key};
use place::{Placement, Placing, lost_live, place, reserve_unknown};
use resolve::resolve_step;
use status::{Owned, write};
use summary::{Nodes, Summary, aggregate_nodes};

pub mod reason {
    pub const INVALID_NAME: &str = "InvalidName";
    pub const INSUFFICIENT: &str = "Insufficient";
    pub const UNSUPPORTED_RESTORE: &str = "UnsupportedRestore";
    pub const RESTORE_NODE_CONFLICT: &str = "RestoreNodeConflict";
    pub const SNAPSHOT_NOT_READY: &str = "SnapshotNotReady";
    pub const SNAPSHOT_FAILED: &str = "SnapshotFailed";
    pub const SNAPSHOT_UID_MISMATCH: &str = "SnapshotUidMismatch";
    pub const SNAPSHOT_LOST: &str = "SnapshotLost";
    pub const ALLOCATION_FAILED: &str = "AllocationFailed";
    /// AttachmentFailed True, and its Warning Event.
    pub const ATTACHMENT_FAILED: &str = "AttachmentFailed";
    /// AttachmentFailed False.
    pub const ATTACHED: &str = "Attached";
    pub const WAITING: &str = "Waiting";
    pub const ALL_UP_TO_DATE: &str = "AllReplicasUpToDate";
    pub const REPLICA_MISSING: &str = "ReplicaMissing";
    pub const REPLICA_NOT_UP_TO_DATE: &str = "ReplicaNotUpToDate";
    pub const REPLICA_DISCONNECTED: &str = "ReplicaDisconnected";
    pub const NODE_UNREACHABLE: &str = "NodeUnreachable";
    pub const RESIZING: &str = "Resizing";
    pub const PROVISIONING: &str = "Provisioning";
    pub const DELETING: &str = "Deleting";
    pub const NO_QUORUM: &str = "NoQuorum";
    pub const QUORATE: &str = "Quorate";
    pub const SPLIT_BRAIN: &str = "SplitBrain";
    pub const NO_SPLIT_BRAIN: &str = "NoSplitBrain";
    pub const INVALID_SURVIVOR: &str = "InvalidSurvivor";
    /// Event reason once spec.resolve is cleared.
    pub const RESOLVE_CLEARED: &str = "ResolveCleared";
    /// Event reasons of spec.evict.
    pub const EVICTED: &str = "Evicted";
    pub const EVICTION_BLOCKED: &str = "EvictionBlocked";
    /// Event reason once a volume without a tiebreaker got one.
    pub const TIEBREAKER_ADDED: &str = "TiebreakerAdded";
    /// PeerUnreachable reasons, from the stuck side's probe of the peer.
    pub const PEERS_REACHABLE: &str = "PeersReachable";
    pub const FIREWALL: &str = "Firewall";
    pub const NOT_LISTENING: &str = "NotListening";
    pub const TIMEOUT: &str = "Timeout";
    pub const UNKNOWN: &str = "Unknown";
    /// Event reasons of PeerUnreachable transitions.
    pub const PEER_UNREACHABLE: &str = "PeerUnreachable";
}

/// Node facts of one pass.
pub(crate) struct Health {
    ready: HashSet<String>,
    /// Nodes holding a replica or a status entry whose agent Lease is stale
    /// or missing; an entry outside the assignment (an evicted node) must
    /// not feed status.primary either.
    unreachable: HashSet<String>,
    /// Nodes with a core Node object.
    exists: HashSet<String>,
    leases: HashMap<String, AgentLease>,
}

impl Health {
    fn new(stores: &Stores, volumes: &[Arc<Volume>], memory: &Memory) -> Self {
        let mut holding: HashSet<&str> = volumes
            .iter()
            .filter_map(|v| memory.assignment(v))
            .flat_map(|a| a.replicas.iter().map(|r| r.node.as_str()))
            .collect();
        holding.extend(
            volumes
                .iter()
                .filter_map(|v| v.status.as_ref())
                .flat_map(|s| s.replicas.iter().map(|e| e.node.as_str())),
        );
        let unreachable = holding
            .into_iter()
            .filter(|n| !stores.agent_fresh(n))
            .map(str::to_owned)
            .collect();
        Self {
            ready: stores.ready_nodes().into_iter().collect(),
            unreachable,
            exists: stores.nodes.state().iter().map(|n| n.name_any()).collect(),
            leases: stores
                .leases
                .state()
                .iter()
                .filter_map(|l| {
                    let node = l
                        .name_any()
                        .strip_prefix(&model::keys::agent_lease_name(""))?
                        .to_owned();
                    let run = l.spec.as_ref()?.acquire_time.as_ref().map(|t| t.0);
                    let renewed_seen = stores.agent_renewed_at(&node);
                    Some((node, AgentLease { run, renewed_seen }))
                })
                .collect(),
        }
    }

    /// Any probe record of `v` that awaits a renewal.
    fn awaiting(&self, v: &Volume, seen: &ProbesSeen) -> bool {
        v.status
            .iter()
            .flat_map(|s| &s.replicas)
            .flat_map(|e| e.unreachable_peers.iter().map(move |p| (e, p)))
            .any(|(e, p)| {
                awaiting_renewal(
                    self.leases.get(&p.node),
                    p.peer_run.as_ref(),
                    seen.get(&probe_key(&e.node, p)).copied(),
                )
            })
    }

    fn summarize(
        &self,
        v: &Volume,
        a: &Assignment,
        latched: &BTreeSet<SplitPair>,
        seen: &ProbesSeen,
        initialized: Option<&Time>,
    ) -> Summary {
        // The store may lag behind the write that set it.
        let status = v.status.as_ref().map(|s| match initialized {
            Some(t) if s.initialized_at.is_none() => Cow::Owned(VolumeStatus {
                initialized_at: Some(t.clone()),
                ..s.clone()
            }),
            _ => Cow::Borrowed(s),
        });
        aggregate_nodes(
            v.spec.size_bytes,
            a,
            status.as_deref(),
            &Nodes {
                ready: &|n| self.ready.contains(n),
                reachable: &|n| !self.unreachable.contains(n),
                evicting: &v.spec.evict,
                alive_across: &|prober, p| {
                    probe_counts(
                        self.leases.get(&p.node),
                        p.peer_run.as_ref(),
                        seen.get(&probe_key(prober, p)).copied(),
                    )
                },
            },
            latched,
            v.metadata.generation,
        )
    }
}

pub(crate) async fn reconcile_all(ctx: &Ctx<'_>, memory: &mut Memory) {
    let api: Api<Volume> = Api::all(ctx.client.clone());
    let volumes = Stores::sorted(&ctx.stores.volumes);
    let usage = crate::pool::usage(&volumes, memory);
    let mut placing = Placing::new(ctx.stores, &usage, memory, &volumes);
    let health = Health::new(ctx.stores, &volumes, memory);
    for v in &volumes {
        reconcile(ctx, memory, &mut placing, &health, &api, v).await;
    }
}

async fn reconcile(
    ctx: &Ctx<'_>,
    memory: &mut Memory,
    placing: &mut Placing,
    health: &Health,
    api: &Api<Volume>,
    v: &Volume,
) {
    let name = v.name_any();
    if v.metadata.deletion_timestamp.is_some() {
        delete(memory, api, v, health).await;
        return;
    }
    if !has_finalizer(v, FINALIZER_VOLUME) {
        set_finalizer(api, v, FINALIZER_VOLUME, true).await;
        return;
    }
    if !valid_volume_name(&name) {
        let ready = Cond::new(
            FALSE,
            reason::INVALID_NAME,
            format!(
                "name must match {} and not start with snapshot or pvmove (LVM reserves them)",
                model::keys::NAME_PATTERN
            ),
        );
        write(
            memory,
            api,
            v,
            Owned::wanted(v, VolumePhase::Failed, &[(types::READY, &ready)], None),
        )
        .await;
        return;
    }
    if let Some(a) = memory.assignment(v).cloned() {
        let (a, attach_errors) = converge(memory, placing, api, v, a).await;
        let seen = memory.probes_seen(v);
        memory.set_probe_wait(v, health.awaiting(v, &seen));
        let mut summary =
            health.summarize(v, &a, &memory.latched(v), &seen, memory.initialized_at(v));
        memory.latch(v, summary.split_pairs.clone());
        evict_step(ctx, memory, placing, api, v, &a, &mut summary).await;
        remove_orphans(health, api, v, &a).await;
        resolve_step(ctx, api, v, &a, &mut summary).await;
        peer_event(ctx, memory, v, &summary.peer_unreachable).await;
        let attach = attach_report(ctx, memory, v, &attach_errors).await;
        let mut conds = summary.conds().to_vec();
        conds.push((types::ATTACHMENT_FAILED, &attach));
        let mut wanted = Owned::wanted(v, summary.phase, &conds, Some(&summary));
        wanted.attachment_errors = attach_errors;
        write(memory, api, v, wanted).await;
        return;
    }
    let failed = v.status.as_ref().is_some_and(|s| {
        s.phase == VolumePhase::Failed && s.observed_generation == v.metadata.generation
    });
    if failed {
        // Final until the spec changes: CreateVolume has given up on it.
        return;
    }
    match place(ctx, placing, v) {
        Placement::Assign(mut a) => match write_assignment(api, v, placing.addressed(&mut a)).await
        {
            Outcome::Applied => {
                placing.record(&a, v.spec.size_bytes);
                memory.remember(v, a);
            }
            Outcome::Unknown => reserve_unknown(memory, placing, v, a),
            Outcome::Rejected => {}
        },
        Placement::Wait(c) => {
            write(
                memory,
                api,
                v,
                Owned::wanted(v, VolumePhase::Pending, &[(types::READY, &c)], None),
            )
            .await;
        }
        Placement::Fail(c) => {
            if c.reason == reason::SNAPSHOT_LOST && !lost_live(ctx, v).await {
                return;
            }
            write(
                memory,
                api,
                v,
                Owned::wanted(v, VolumePhase::Failed, &[(types::READY, &c)], None),
            )
            .await;
        }
    }
}

/// A replica on a node whose Node object is gone counts as removed; one on
/// an unreachable node that still exists keeps blocking.
async fn delete(memory: &mut Memory, api: &Api<Volume>, v: &Volume, health: &Health) {
    if !has_finalizer(v, FINALIZER_VOLUME) {
        return;
    }
    let Some(a) = memory.assignment(v).cloned() else {
        set_finalizer(api, v, FINALIZER_VOLUME, false).await;
        return;
    };
    let generation = v.metadata.generation.unwrap_or(0);
    let gone: HashSet<&str> = v
        .status
        .iter()
        .flat_map(|s| &s.replicas)
        .filter(|e| !e.present && e.observed_generation.unwrap_or(0) >= generation)
        .map(|e| e.node.as_str())
        .collect();
    let status = v.status.as_ref();
    // An entry outside the assignment: the agent has not left yet, so it has
    // not recorded the LV it keeps either.
    let leaving = status
        .iter()
        .flat_map(|s| &s.replicas)
        .filter(|e| e.allocated_bytes.is_some())
        .map(|e| e.node.as_str())
        .filter(|n| !a.replicas.iter().any(|r| r.node == *n));
    let old = status
        .iter()
        .flat_map(|s| &s.old_copies)
        .map(|c| c.node.as_str());
    let replicas = a
        .replicas
        .iter()
        .map(|r| r.node.as_str())
        .filter(|n| !gone.contains(n));
    let pending: BTreeSet<&str> = replicas
        .chain(leaving)
        .chain(old)
        .filter(|n| health.exists.contains(*n))
        .collect();
    if pending.is_empty() {
        info!(volume = v.name_any(), "every replica removed; releasing");
        set_finalizer(api, v, FINALIZER_VOLUME, false).await;
        return;
    }
    let seen = memory.probes_seen(v);
    let mut summary = health.summarize(v, &a, &memory.latched(v), &seen, memory.initialized_at(v));
    summary.ready = Cond::new(
        FALSE,
        reason::DELETING,
        format!(
            "waiting for {} to remove the replica",
            pending.into_iter().collect::<Vec<_>>().join(", ")
        ),
    );
    let wanted = Owned::wanted(v, VolumePhase::Deleting, &summary.conds(), Some(&summary));
    write(memory, api, v, wanted).await;
}

#[cfg(test)]
mod tests;

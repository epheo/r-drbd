//! Placement of a new volume, and the assignment write.

use std::collections::BTreeMap;
use std::sync::Arc;

use kube::api::{Patch, PatchParams};
use kube::{Api, ResourceExt};
use model::condition::FALSE;
use model::keys::CONTROLLER_FIELD_MANAGER;
use model::{Assignment, Pool, Role, Snapshot, SnapshotPhase, Volume};
use serde_json::json;
use tracing::{debug, info, warn};

use super::reason;
use crate::alloc::{self, Entropy, Used, refresh_addresses};
use crate::conditions::Cond;
use crate::pool::Usage;
use crate::snapshot::{snapshot_holders, taken_before_tags};
use crate::store::{Stores, internal_ip};
use crate::{Ctx, Memory};

/// Placement inputs built once per pass and updated after every
/// assignment, so later volumes of the same pass see the reservations.
pub(super) struct Placing {
    pub(super) views: Vec<placer::PoolView>,
    pub(super) used: Used,
    pub(super) live_nodes: Vec<String>,
    /// Every Node with an InternalIP.
    pub(super) addresses: BTreeMap<String, String>,
}

impl Placing {
    pub(super) fn new(
        stores: &Stores,
        usage: &Usage,
        memory: &Memory,
        volumes: &[Arc<Volume>],
    ) -> Self {
        let pools = Stores::sorted(&stores.pools);
        let live_nodes = stores.live_nodes();
        Self {
            views: pool_views(&pools, usage, &live_nodes),
            used: memory.used(volumes),
            live_nodes,
            addresses: stores
                .nodes
                .state()
                .iter()
                .filter_map(|n| Some((n.name_any(), internal_ip(n)?.to_string())))
                .collect(),
        }
    }

    /// One more replica of `size` in (node, pool), as a later volume of the
    /// pass must see it.
    pub(super) fn reserve(&mut self, node: &str, pool: &str, size: u64) {
        if let Some(view) = self
            .views
            .iter_mut()
            .find(|p| p.node == node && p.name == pool)
        {
            view.committed_bytes = view.committed_bytes.saturating_add(size);
        }
    }

    /// `a` with the address of every node, so its agents can start at once.
    pub(super) fn addressed<'a>(&self, a: &'a mut Assignment) -> &'a Assignment {
        refresh_addresses(a, &self.addresses);
        a
    }

    pub(super) fn record(&mut self, a: &Assignment, size: u64) {
        self.used.add(a);
        for r in a.replicas.iter().filter(|r| r.role == Role::Diskful) {
            if let Some(pool) = &r.pool {
                self.reserve(&r.node, pool, size);
            }
        }
    }
}

pub fn pool_views(
    pools: &[Arc<Pool>],
    usage: &Usage,
    live_nodes: &[String],
) -> Vec<placer::PoolView> {
    pools
        .iter()
        .map(|p| crate::pool::view(p, usage, live_nodes))
        .collect()
}

/// The restore's Snapshot is Lost on a live read: the store may lag a
/// phase cleared by hand to start a new discovery.
pub(super) async fn lost_live(ctx: &Ctx<'_>, v: &Volume) -> bool {
    let Some(src) = &v.spec.source else {
        return false;
    };
    let api: Api<Snapshot> = Api::all(ctx.client.clone());
    match api.get_opt(&src.snapshot).await {
        Ok(s) => lost_source(src, s.as_ref()),
        Err(e) => {
            warn!(volume = v.name_any(), error = %e, "reading the restore's snapshot failed");
            false
        }
    }
}

pub(super) fn lost_source(src: &model::VolumeSource, snap: Option<&Snapshot>) -> bool {
    snap.is_some_and(|s| {
        src.is(s) && s.status.as_ref().and_then(|st| st.phase) == Some(SnapshotPhase::Lost)
    })
}

/// What became of an assignment write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    /// The apiserver refused it: it never lands.
    Rejected,
    /// No answer, or a server error: it may still land, until the stored
    /// resourceVersion moves.
    Unknown,
}

impl Outcome {
    pub fn of<T>(r: &Result<T, kube::Error>) -> Self {
        match r {
            Ok(_) => Self::Applied,
            Err(kube::Error::Api(s)) if (400..500).contains(&s.code) => Self::Rejected,
            Err(_) => Self::Unknown,
        }
    }
}

/// Writes spec.assignment with server-side apply, guarded by the
/// resourceVersion `v` was read at, so at most one write per
/// resourceVersion lands.
pub async fn write_assignment(api: &Api<Volume>, v: &Volume, a: &Assignment) -> Outcome {
    let name = v.name_any();
    let patch = json!({
        "apiVersion": "r-drbd.io/v1alpha1",
        "kind": "Volume",
        "metadata": { "name": name, "resourceVersion": v.metadata.resource_version },
        "spec": { "assignment": a },
    });
    let pp = PatchParams::apply(CONTROLLER_FIELD_MANAGER).force();
    let r = api.patch(&name, &pp, &Patch::Apply(&patch)).await;
    let outcome = Outcome::of(&r);
    match (outcome, r) {
        (_, Ok(_)) => {
            info!(volume = name, nodes = ?a.replicas.iter().map(|r| r.node.as_str()).collect::<Vec<_>>(), minor = ?a.minor, "assigned");
        }
        (_, Err(kube::Error::Api(s))) if s.is_conflict() || s.is_not_found() => {
            debug!(volume = name, "assignment raced; retrying next pass");
        }
        (Outcome::Rejected, Err(e)) => {
            warn!(volume = name, error = %e, "the assignment was rejected");
        }
        (_, Err(e)) => {
            warn!(volume = name, error = %e, "assignment write outcome unknown; its minor and ports stay reserved");
        }
    }
    outcome
}

/// An Unknown write keeps its minor, ports and room from every later
/// allocation until the store shows whether it landed.
pub(super) fn reserve_unknown(
    memory: &mut Memory,
    placing: &mut Placing,
    v: &Volume,
    a: Assignment,
) {
    placing.used.add(&a);
    for (node, pool) in crate::pool::added(memory.assignment(v), &a) {
        placing.reserve(node, pool, v.spec.size_bytes);
    }
    memory.reserve(v, a);
}

pub(super) enum Placement {
    Assign(Assignment),
    Wait(Cond),
    Fail(Cond),
}

/// The store's Snapshot of the source's name, if it is the one the source
/// names by uid. A source without a uid was written before uids were
/// recorded and never binds. Another uid waits: the store may lag behind
/// the Snapshot CreateVolume read.
pub(super) fn bound_snapshot<'a>(
    src: &model::VolumeSource,
    snap: Option<&'a Snapshot>,
) -> Result<Option<&'a Snapshot>, Placement> {
    let Some(want) = src.snapshot_uid.as_deref() else {
        return Err(Placement::Fail(Cond::new(
            FALSE,
            reason::SNAPSHOT_UID_MISMATCH,
            format!("source snapshot {} names no uid", src.snapshot),
        )));
    };
    match snap {
        Some(s) if !src.is(s) => Err(Placement::Wait(Cond::new(
            FALSE,
            reason::SNAPSHOT_UID_MISMATCH,
            format!(
                "snapshot {} has uid {}, the source names {want}",
                src.snapshot,
                s.metadata.uid.as_deref().unwrap_or("none")
            ),
        ))),
        s => Ok(s),
    }
}

/// The Snapshot a restore reads, once Ready.
pub(super) fn ready_snapshot<'a>(
    snap: Option<&'a Snapshot>,
    wanted: &str,
) -> Result<&'a Snapshot, Placement> {
    let Some(snap) = snap else {
        return Err(Placement::Wait(Cond::new(
            FALSE,
            reason::SNAPSHOT_NOT_READY,
            format!("snapshot {wanted} not found"),
        )));
    };
    // Its acks may be stale until the discovery ran.
    if snap.status_lost() {
        return Err(Placement::Wait(Cond::new(
            FALSE,
            reason::SNAPSHOT_NOT_READY,
            format!("snapshot {wanted} lost its status: waiting for its discovery"),
        )));
    }
    if let Some(why) = taken_before_tags(snap) {
        return Err(Placement::Fail(Cond::new(
            FALSE,
            reason::UNSUPPORTED_RESTORE,
            why,
        )));
    }
    let status = snap.status.clone().unwrap_or_default();
    match status.phase {
        Some(SnapshotPhase::Ready) => Ok(snap),
        Some(SnapshotPhase::Lost) => Err(Placement::Fail(Cond::new(
            FALSE,
            reason::SNAPSHOT_LOST,
            format!(
                "snapshot {wanted} is lost: {}",
                status.last_error.unwrap_or_default()
            ),
        ))),
        // Unknown: written by another version; no round ever ends it.
        Some(SnapshotPhase::Failed | SnapshotPhase::Unknown) => Err(Placement::Fail(Cond::new(
            FALSE,
            reason::SNAPSHOT_FAILED,
            format!(
                "snapshot {wanted} failed: {}",
                status.last_error.unwrap_or_default()
            ),
        ))),
        p => Err(Placement::Wait(Cond::new(
            FALSE,
            reason::SNAPSHOT_NOT_READY,
            match p {
                Some(p) => format!("snapshot {wanted} is {p:?}"),
                None => format!("snapshot {wanted} has no phase yet"),
            },
        ))),
    }
}

/// The restore's diskful replicas: the snapshot's holders, one for a local
/// volume (the first with room, on the pinned node if any), all of them
/// for a replicated one. Each must be usable and fit the volume's full size.
/// A holder whose Node object is gone took its copy with it.
pub(super) fn restore_holders(
    v: &Volume,
    snap: Option<&Snapshot>,
    wanted: &str,
    views: &[placer::PoolView],
    exists: &dyn Fn(&str) -> bool,
) -> Result<Vec<placer::Chosen>, Placement> {
    let snap = ready_snapshot(snap, wanted)?;
    let mut holders = snapshot_holders(snap);
    holders.retain(|(n, _)| exists(n));
    if holders.is_empty() {
        return Err(Placement::Fail(Cond::new(
            FALSE,
            reason::SNAPSHOT_FAILED,
            format!("snapshot {wanted} has no node holding it"),
        )));
    }
    let at: Vec<String> = holders.iter().map(|(n, p)| format!("{n}/{p}")).collect();
    let local = v.spec.replicas == 1;
    if !local && holders.len() != usize::try_from(v.spec.replicas).unwrap_or(usize::MAX) {
        return Err(Placement::Fail(Cond::new(
            FALSE,
            reason::UNSUPPORTED_RESTORE,
            format!(
                "snapshot holders {}, replicas {}",
                holders.len(),
                v.spec.replicas
            ),
        )));
    }
    // A pool pin holds every replica; a node pin only one of them.
    let pinned_node = |n: &str| v.spec.node.as_deref().is_none_or(|p| p == n);
    let pinned_pool = |p: &str| v.spec.pool.as_deref().is_none_or(|x| x == p);
    if local {
        holders.retain(|(n, p)| pinned_node(n) && pinned_pool(p));
    }
    let conflict = holders.is_empty()
        || !holders.iter().any(|(n, _)| pinned_node(n))
        || !holders.iter().all(|(_, p)| pinned_pool(p));
    if conflict {
        return Err(Placement::Fail(Cond::new(
            FALSE,
            reason::RESTORE_NODE_CONFLICT,
            format!(
                "snapshot {wanted} lives on {}, pinned to {}/{}",
                at.join(", "),
                v.spec.node.as_deref().unwrap_or("any"),
                v.spec.pool.as_deref().unwrap_or("any")
            ),
        )));
    }
    let view = |(n, p): &(String, String)| views.iter().find(|x| x.name == *p && x.node == *n);
    let unusable = |h: &(String, String)| !view(h).is_some_and(placer::usable);
    let fits = |h: &(String, String)| view(h).is_some_and(|p| placer::fits(p, v.spec.size_bytes));
    // One that is full still names itself in the message below.
    let one = |h: &(String, String)| !unusable(h) && fits(h);
    if local
        && let Some(i) = holders
            .iter()
            .position(one)
            .or_else(|| holders.iter().position(|h| !unusable(h)))
    {
        holders = vec![holders.swap_remove(i)];
    }
    if let Some((n, p)) = holders.iter().find(|h| unusable(h)) {
        return Err(Placement::Wait(Cond::new(
            FALSE,
            reason::INSUFFICIENT,
            format!(
                "snapshot {wanted} holder {n}/{p} is not usable: node down, agent stale or pool not Available"
            ),
        )));
    }
    // Every replica at full size, like a new volume: only the initial
    // node keeps its copy's shared blocks, the others fill in full.
    for h in &holders {
        if !fits(h) {
            let room = view(h).map_or(0, placer::room);
            return Err(Placement::Wait(Cond::new(
                FALSE,
                reason::INSUFFICIENT,
                format!(
                    "pool {}/{}: room {room} bytes, a replica of {} bytes needed",
                    h.0, h.1, v.spec.size_bytes
                ),
            )));
        }
    }
    Ok(holders
        .into_iter()
        .map(|(node, pool)| placer::Chosen { node, pool })
        .collect())
}

/// Assignment for chosen diskful replicas, with a tiebreaker when their
/// count is even, chosen from the Node list: a node without pools (such as
/// a control plane node) is the preferred tiebreaker.
pub(super) fn assign(placing: &Placing, v: &Volume, diskful: &[placer::Chosen]) -> Placement {
    let nodes: Vec<String> = diskful.iter().map(|c| c.node.clone()).collect();
    let tiebreaker = if nodes.len() >= 2 && nodes.len().is_multiple_of(2) {
        let t = placer::tiebreaker(
            &nodes,
            &placing.live_nodes,
            &placing.views,
            &v.spec.tier,
            &|n| placing.used.resources_on(n),
        );
        if t.is_none() {
            warn!(volume = v.name_any(), "no node for the quorum tiebreaker");
        }
        t
    } else {
        None
    };
    let entropy = match Entropy::random() {
        Ok(e) => e,
        Err(e) => {
            return Placement::Wait(Cond::new(
                FALSE,
                reason::ALLOCATION_FAILED,
                format!("random source: {e}"),
            ));
        }
    };
    match alloc::allocate(diskful, tiebreaker.as_deref(), &placing.used, entropy) {
        Ok(a) => Placement::Assign(a),
        // Exhaustion clears as volumes go: Insufficient, which CSI reports
        // as ResourceExhausted.
        Err(e @ (alloc::AllocError::NoMinor | alloc::AllocError::NoPort(_))) => {
            Placement::Wait(Cond::new(FALSE, reason::INSUFFICIENT, e.to_string()))
        }
        Err(e) => Placement::Fail(Cond::new(FALSE, reason::ALLOCATION_FAILED, e.to_string())),
    }
}

/// The volume's LV name in each chosen Pool's VG, as LVM would take it
/// (device-mapper length with the VG): a name that does not fit fails
/// here, not on every agent pass.
pub(super) fn lv_name_fits(
    ctx: &Ctx<'_>,
    v: &Volume,
    diskful: &[placer::Chosen],
) -> Option<Placement> {
    let lv = lvm::names::volume_lv(&v.name_any());
    diskful.iter().find_map(|c| {
        let pool = ctx.stores.pool(&c.pool)?;
        let e = lvm::names::check_new_lv(&pool.spec.vg, &lv).err()?;
        Some(Placement::Fail(Cond::new(
            FALSE,
            reason::INVALID_NAME,
            format!("pool {}: {e}", c.pool),
        )))
    })
}

pub(super) fn place(ctx: &Ctx<'_>, placing: &Placing, v: &Volume) -> Placement {
    if let Some(src) = &v.spec.source {
        let snap = ctx.stores.snapshot(&src.snapshot);
        let snap = match bound_snapshot(src, snap.as_deref()) {
            Ok(s) => s,
            Err(p) => return p,
        };
        let exists = |n: &str| ctx.stores.node(n).is_some();
        return match restore_holders(v, snap, &src.snapshot, &placing.views, &exists) {
            Ok(diskful) => {
                lv_name_fits(ctx, v, &diskful).unwrap_or_else(|| assign(placing, v, &diskful))
            }
            Err(p) => p,
        };
    }
    let req = placer::Request {
        size_bytes: v.spec.size_bytes,
        replicas: v.spec.replicas,
        tier: v.spec.tier.clone(),
        pool: v.spec.pool.clone(),
        node: v.spec.node.clone(),
    };
    match placer::place(&req, &placing.views) {
        Ok(diskful) => {
            lv_name_fits(ctx, v, &diskful).unwrap_or_else(|| assign(placing, v, &diskful))
        }
        // Pending, not Failed: placement is retried whenever Pools or Nodes change.
        Err(placer::Insufficient { missing, rejected }) => {
            let list = if rejected.is_empty() {
                "none (no pools)".to_owned()
            } else {
                rejected
                    .iter()
                    .map(|r| format!("{}/{} {:?}", r.node, r.pool, r.reason))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let pin = req.node.map_or_default(|n| format!("; one must be on {n}"));
            Placement::Wait(Cond::new(
                FALSE,
                reason::INSUFFICIENT,
                format!(
                    "{missing} more replica(s) of tier {} and {} bytes needed{pin}; rejected: {list}",
                    v.spec.tier, v.spec.size_bytes
                ),
            ))
        }
    }
}

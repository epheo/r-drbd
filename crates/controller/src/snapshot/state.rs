//! What a Snapshot's status says about its round and its copies.

use kube::ResourceExt;
use model::{Snapshot, SnapshotPhase};

use crate::store::Stores;

/// A snapshot round runs in Suspending and Taking. Pending is not one:
/// it waits for a Ready volume, which may need the very move it would block.
pub fn round_running(s: &Snapshot) -> bool {
    round_running_at(s, k8s_openapi::jiff::Timestamp::now())
}

/// A status lost mid round counts as one until every agent's own resume
/// deadline passed: their freeze may still hold for it, and only the
/// agents know which round suspended them.
pub fn round_running_at(s: &Snapshot, now: k8s_openapi::jiff::Timestamp) -> bool {
    match s.status.as_ref().and_then(|st| st.phase) {
        Some(SnapshotPhase::Suspending | SnapshotPhase::Taking) => true,
        Some(SnapshotPhase::Discovering) => lost_freeze_left(s, now).is_none_or(|d| !d.is_zero()),
        None => s.status_lost(),
        Some(_) => false,
    }
}

/// For a Snapshot in Discovering: the time left until every agent's own
/// resume deadline passed, from the discovery's start; None before it has one.
pub fn lost_freeze_left(
    s: &Snapshot,
    now: k8s_openapi::jiff::Timestamp,
) -> Option<std::time::Duration> {
    let st = s
        .status
        .as_ref()
        .filter(|st| st.phase == Some(SnapshotPhase::Discovering))?;
    let since = st.phase_since.as_ref()?;
    let elapsed = std::time::Duration::try_from(now.duration_since(since.0)).unwrap_or_default();
    let bound = model::snapshot::RESUME_AFTER + model::snapshot::CLOCK_MARGIN;
    Some(bound.saturating_sub(elapsed))
}

/// The first Snapshot of `volume` by name whose round runs.
pub(crate) fn snapshot_in_progress(stores: &Stores, volume: &str) -> Option<String> {
    Stores::sorted(&stores.snapshots)
        .iter()
        .filter(|s| s.spec.volume == volume)
        .find(|s| round_running(s))
        .map(|s| s.name_any())
}

/// Every (node, takenPool) holding a copy of the snapshot, by node name.
pub fn snapshot_holders(snap: &Snapshot) -> Vec<(String, String)> {
    let mut holders: Vec<(String, String)> = snap
        .status
        .iter()
        .flat_map(|s| &s.acks)
        .filter(|a| a.holder_copy())
        .filter_map(|a| a.taken_pool.clone().map(|p| (a.node.clone(), p)))
        .collect();
    holders.sort();
    holders.dedup_by(|a, b| a.0 == b.0);
    holders
}

/// Why a Ready Snapshot can never be restored: no holder ack carries the
/// tag values, so it was taken before snapshot LV tags.
pub fn taken_before_tags(snap: &Snapshot) -> Option<String> {
    let st = snap.status.as_ref()?;
    (st.phase == Some(SnapshotPhase::Ready) && !st.acks.iter().any(model::SnapshotAck::holder_copy))
        .then(|| {
            format!(
                "snapshot {} was taken before snapshot LV tags: no copy of it is proven its own, so it cannot be restored",
                snap.name_any()
            )
        })
}

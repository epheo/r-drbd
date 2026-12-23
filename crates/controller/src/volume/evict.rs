//! Applies the moves `crate::evict` decides, and drops orphaned entries.

use kube::api::{Patch, PatchParams};
use kube::{Api, ResourceExt};
use model::condition::TRUE;
use model::{Assignment, Volume, VolumePhase};
use serde_json::json;
use tracing::{debug, info, warn};

use super::place::{Outcome, Placing, reserve_unknown, write_assignment};
use super::summary::Summary;
use super::{Health, reason};
use crate::snapshot::snapshot_in_progress;
use crate::{Ctx, Memory};

/// A 422 with no details: the JSON patch did not apply. The apiserver
/// (1.33) answers a failed test op and a vanished index alike, both mean the
/// list moved since the store copy. A schema rejection names its kind and
/// causes and is a real error.
pub fn patch_not_applied(s: &kube::core::Status) -> bool {
    s.code == 422
        && s.details
            .as_ref()
            .is_none_or(|d| d.kind.is_empty() && d.causes.is_empty())
}

/// One spec.evict step (crate::evict). A block shows in the Degraded
/// message while Degraded is True and as a Warning Event once per reason.
pub(super) async fn evict_step(
    ctx: &Ctx<'_>,
    memory: &mut Memory,
    placing: &mut Placing,
    api: &Api<Volume>,
    v: &Volume,
    a: &Assignment,
    summary: &mut Summary,
) {
    let uid = v.metadata.uid.clone().unwrap_or_default();
    let name = v.name_any();
    let entries = v.status.as_ref().map_or_default(|s| s.replicas.as_slice());
    let initialized = v
        .status
        .as_ref()
        .is_some_and(|s| s.initialized_at.is_some())
        || memory.initialized.contains_key(&uid);
    let fresh = |n: &str| ctx.stores.agent_fresh(n);
    let snapshot = (!v.spec.evict.is_empty() || crate::evict::lacks_tiebreaker(a))
        .then(|| snapshot_in_progress(ctx.stores, &name))
        .flatten();
    let step = crate::evict::decide(&crate::evict::Input {
        name: &name,
        spec: &v.spec,
        assignment: a,
        entries,
        initialized,
        split_pairs: &summary.split_pairs,
        ready: summary.phase == VolumePhase::Ready,
        snapshot_in_progress: snapshot.as_deref(),
        fresh: &fresh,
        node_exists: &|n| ctx.stores.node(n).is_some(),
        cordoned: &|n| ctx.stores.cordoned(n),
        views: &placing.views,
        live_nodes: &placing.live_nodes,
        used: &placing.used,
    });
    if !matches!(step, crate::evict::Step::Blocked { .. }) {
        memory.evict_blocked.remove(&uid);
    }
    match step {
        crate::evict::Step::Idle => {}
        crate::evict::Step::Wait { node } => {
            debug!(
                volume = name,
                node, "eviction waits for the diskless entry or attachment to go"
            );
        }
        crate::evict::Step::Clear { node, rest } => {
            let patch = json!({
                "metadata": { "resourceVersion": v.metadata.resource_version },
                "spec": { "evict": rest },
            });
            match api
                .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
                .await
            {
                Ok(_) => info!(
                    volume = name,
                    node, "evicted node holds nothing; removed from spec.evict"
                ),
                Err(kube::Error::Api(s)) if s.is_conflict() || s.is_not_found() => {
                    debug!(
                        volume = name,
                        "clearing spec.evict raced; retrying next pass"
                    );
                }
                Err(e) => warn!(volume = name, error = %e, "clearing spec.evict failed"),
            }
        }
        crate::evict::Step::Blocked { node, message } => {
            if summary.degraded.status == TRUE {
                summary.degraded.message = if summary.degraded.message.is_empty() {
                    message.clone()
                } else {
                    format!("{}; {message}", summary.degraded.message)
                };
            }
            if memory.evict_blocked.get(&uid) != Some(&message) {
                warn!(volume = name, node, message, "eviction blocked");
                crate::warning_event(ctx.client, v, reason::EVICTION_BLOCKED, &message).await;
                memory.evict_blocked.insert(uid, message);
            }
        }
        crate::evict::Step::Move {
            node,
            mut next,
            diskful,
            event,
        } => match write_assignment(api, v, placing.addressed(&mut next)).await {
            Outcome::Applied => {
                placing.used.add(&next);
                if let Some((n, p)) = &diskful {
                    placing.reserve(n, p, v.spec.size_bytes);
                }
                memory.remember(v, next);
                info!(volume = name, node, event, "evicted");
                crate::event(ctx.client, v, reason::EVICTED, &event).await;
            }
            Outcome::Unknown => reserve_unknown(memory, placing, v, next),
            Outcome::Rejected => {}
        },
        crate::evict::Step::AddTiebreaker { node, next } => {
            add_tiebreaker(ctx, memory, placing, api, v, &node, next).await;
        }
    }
}

pub(super) async fn add_tiebreaker(
    ctx: &Ctx<'_>,
    memory: &mut Memory,
    placing: &mut Placing,
    api: &Api<Volume>,
    v: &Volume,
    node: &str,
    mut next: Assignment,
) {
    let name = v.name_any();
    match write_assignment(api, v, placing.addressed(&mut next)).await {
        Outcome::Applied => {
            placing.used.add(&next);
            memory.remember(v, next);
            info!(volume = name, node, "missing tiebreaker added");
            let event = format!("tiebreaker of {name} added on {node}");
            crate::event(ctx.client, v, reason::TIEBREAKER_ADDED, &event).await;
        }
        Outcome::Unknown => reserve_unknown(memory, placing, v, next),
        Outcome::Rejected => {}
    }
}

/// Status entries no agent will remove (crate::evict::orphan_entries).
pub(super) async fn remove_orphans(health: &Health, api: &Api<Volume>, v: &Volume, a: &Assignment) {
    let Some(status) = v.status.as_ref() else {
        return;
    };
    let exists = |n: &str| health.exists.contains(n);
    let orphans = crate::evict::orphan_entries(a, &status.replicas, &exists);
    if orphans.is_empty() {
        return;
    }
    let name = v.name_any();
    let patch = match serde_json::from_value(crate::evict::orphan_patch(&orphans)) {
        Ok(p) => Patch::Json::<()>(p),
        Err(e) => {
            warn!(volume = name, error = %e, "building the status entry removal failed");
            return;
        }
    };
    let nodes: Vec<&str> = orphans.iter().map(|(_, n)| n.as_str()).collect();
    match api
        .patch_status(&name, &PatchParams::default(), &patch)
        .await
    {
        Ok(_) => {
            info!(volume = name, nodes = ?nodes, "removed status entries of nodes outside the assignment");
        }
        Err(kube::Error::Api(s)) if patch_not_applied(&s) || s.is_not_found() => {
            debug!(volume = name, error = %s, "status entry removal raced; retrying next pass");
        }
        Err(e) => {
            warn!(volume = name, error = %e, "removing status entries failed; retrying next pass");
        }
    }
}

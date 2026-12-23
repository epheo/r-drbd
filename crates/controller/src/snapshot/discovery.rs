//! Rebuilding a lost status from the copies the agents find.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kube::api::{Patch, PatchParams};
use kube::{Api, ResourceExt};
use model::condition::types;
use model::{Snapshot, SnapshotAck, SnapshotPhase};
use serde_json::json;
use tracing::{debug, info, warn};

use super::{Owned, ready_cond, write};
use crate::Ctx;
use crate::conditions::build_conditions;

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
pub(super) async fn discover(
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

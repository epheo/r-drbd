//! Diskless replicas and attachment errors, from spec.attachments.

use kube::{Api, ResourceExt};
use model::condition::{FALSE, TRUE};
use model::{AssignedReplica, Assignment, AttachmentError, AttachmentErrorReason, Role, Volume};
use tracing::{debug, info, warn};

use super::place::{Outcome, Placing, reserve_unknown, write_assignment};
use super::reason;
use super::summary::eq;
use crate::alloc::{self, Used, refresh_addresses};
use crate::conditions::Cond;
use crate::{Ctx, Memory};

/// Diskless entries converged to the attachments: a diskless entry whose
/// node is no longer attached goes; then an attached node without a
/// replica gets one (alloc::next_node_id, so never an id this write
/// frees; lowest free port on that node). A node in spec.evict
/// never gets a new one, but keeps the one it has while attached: that is
/// a running workload. Nor does a node whose agent has not removed the
/// diskful replica that left it: the new entry would meet the old resource,
/// up under another node id. Diskful and tiebreaker entries never change. A
/// node that cannot get a replica is reported and never holds back another.
/// The assignment is None when nothing changes.
pub(super) fn converge_attachments(
    a: &Assignment,
    attachments: &[String],
    evict: &[String],
    entries: &[model::ReplicaStatus],
    used: &Used,
) -> (Option<Assignment>, Vec<AttachmentError>) {
    let mut out = a.clone();
    out.replicas
        .retain(|r| r.role != Role::Diskless || attachments.contains(&r.node));
    let mut changed = out.replicas.len() != a.replicas.len();
    let mut failed = Vec::new();
    for node in attachments {
        if evict.contains(node) || out.replicas.iter().any(|r| r.node == *node) {
            continue;
        }
        // One agent undoing a diskless entry takes seconds and keeps its id.
        if entries.iter().any(|e| e.node == *node && holds_disk(e)) {
            failed.push(attach_error(
                node,
                AttachmentErrorReason::Departing,
                &"its agent has not removed the replica evicted from it yet",
            ));
            continue;
        }
        let node_id = alloc::next_node_id(a, &out);
        let port = used.lowest_free_port(node);
        let (node_id, port) = match (node_id, port) {
            (Some(id), Some(port)) => (id, port),
            (None, _) => {
                failed.push(attach_error(
                    node,
                    AttachmentErrorReason::TooManyPeers,
                    &alloc::AllocError::TooManyPeers,
                ));
                continue;
            }
            (_, None) => {
                failed.push(attach_error(
                    node,
                    AttachmentErrorReason::NoPort,
                    &alloc::AllocError::NoPort(node.clone()),
                ));
                continue;
            }
        };
        out.replicas.push(AssignedReplica {
            node: node.clone(),
            pool: None,
            node_id,
            port: Some(port),
            address: None,
            role: Role::Diskless,
        });
        changed = true;
    }
    (changed.then_some(out), failed)
}

pub(super) fn attach_error(
    node: &str,
    reason: AttachmentErrorReason,
    cause: &dyn std::fmt::Display,
) -> AttachmentError {
    AttachmentError {
        node: node.to_owned(),
        reason,
        message: format!("no diskless replica on {node}: {cause}"),
    }
}

pub(super) fn holds_disk(e: &model::ReplicaStatus) -> bool {
    e.disk_state.is_some() && !eq(e.disk_state.as_ref(), "Diskless")
}

/// Converges the diskless entries of a DRBD volume to spec.attachments and
/// every entry's address to its Node; returns the assignment the rest of the pass works with and the
/// attached nodes left without a replica, sorted by node.
pub(super) async fn converge(
    memory: &mut Memory,
    placing: &mut Placing,
    api: &Api<Volume>,
    v: &Volume,
    a: Assignment,
) -> (Assignment, Vec<AttachmentError>) {
    if v.spec.replicas < 2 || a.minor.is_none() {
        return (a, Vec::new());
    }
    let entries = v.status.as_ref().map_or_default(|s| s.replicas.as_slice());
    let (next, mut failed) = converge_attachments(
        &a,
        &v.spec.attachments,
        &v.spec.evict,
        entries,
        &placing.used,
    );
    failed.sort_by(|x, y| x.node.cmp(&y.node));
    let converged = next.is_some();
    let mut next = next.unwrap_or_else(|| a.clone());
    if !refresh_addresses(&mut next, &placing.addresses) && !converged {
        return (a, failed);
    }
    match write_assignment(api, v, &next).await {
        Outcome::Applied => {
            placing.used.add(&next);
            memory.remember(v, next.clone());
            (next, failed)
        }
        Outcome::Unknown => {
            reserve_unknown(memory, placing, v, next);
            (a, failed)
        }
        Outcome::Rejected => (a, failed),
    }
}

/// The AttachmentFailed condition. A change in the set of failed nodes
/// logs at warn and each new message is one Warning Event, so a stuck
/// attachment shows without a log line or Event per pass.
pub(super) async fn attach_report(
    ctx: &Ctx<'_>,
    memory: &mut Memory,
    v: &Volume,
    failed: &[AttachmentError],
) -> Cond {
    let name = v.name_any();
    let uid = v.metadata.uid.clone().unwrap_or_default();
    let nodes: Vec<&str> = failed.iter().map(|e| e.node.as_str()).collect();
    let message = failed
        .iter()
        .map(|e| e.message.as_str())
        .collect::<Vec<_>>()
        .join("; ");
    let before = memory.attach_failed.get(&uid);
    let nodes_before: Vec<&str> =
        before.map_or_default(|(n, _)| n.iter().map(String::as_str).collect());
    if nodes != nodes_before {
        if failed.is_empty() {
            info!(volume = name, "every attached node has a replica");
        } else {
            warn!(
                volume = name,
                ?nodes,
                message,
                "attached nodes without a replica"
            );
        }
    } else if !failed.is_empty() {
        debug!(
            volume = name,
            ?nodes,
            "attached nodes still without a replica"
        );
    }
    if failed.is_empty() {
        memory.attach_failed.remove(&uid);
        return Cond::new(FALSE, reason::ATTACHED, "");
    }
    if before.is_none_or(|(_, m)| *m != message) {
        crate::warning_event(ctx.client, v, reason::ATTACHMENT_FAILED, &message).await;
    }
    let nodes = nodes.iter().map(|n| (*n).to_owned()).collect();
    memory.attach_failed.insert(uid, (nodes, message.clone()));
    Cond::new(TRUE, reason::ATTACHMENT_FAILED, message)
}

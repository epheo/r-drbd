//! The controller-owned part of a Volume status, and its write.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::{Api, ResourceExt};
use model::condition::{self, Condition, types};
use model::{AttachmentError, SplitPair, Volume, VolumePhase};
use serde_json::json;
use tracing::warn;

use super::place::Outcome;
use super::summary::Summary;
use crate::Memory;
use crate::conditions::{Cond, build_conditions};

/// Condition types the controller owns on a Volume.
pub(super) const OWNED_TYPES: [&str; 6] = [
    types::READY,
    types::ATTACHMENT_FAILED,
    types::DEGRADED,
    types::QUORUM_LOST,
    types::SPLIT_BRAIN,
    types::PEER_UNREACHABLE,
];

/// Controller-owned part of a Volume status, as compared and applied.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Owned {
    pub(super) phase: VolumePhase,
    pub(super) conditions: Vec<Condition>,
    pub(super) usable_bytes: Option<u64>,
    pub(super) primary: Option<String>,
    pub(super) nodes: Option<String>,
    pub(super) initialized_at: Option<Time>,
    pub(super) attachment_errors: Vec<AttachmentError>,
    pub(super) split_pairs: Vec<SplitPair>,
    pub(super) observed_generation: Option<i64>,
}

impl Owned {
    /// Every controller-owned condition type counts, so dropping one is a
    /// change too.
    pub(super) fn current(v: &Volume) -> Option<Self> {
        let s = v.status.as_ref()?;
        let mut conditions: Vec<Condition> = OWNED_TYPES
            .iter()
            .filter_map(|t| condition::get(&s.conditions, t).cloned())
            .collect();
        conditions.sort_by(|a, b| a.type_.cmp(&b.type_));
        Some(Self {
            phase: s.phase,
            conditions,
            usable_bytes: s.usable_bytes,
            primary: s.primary.clone(),
            nodes: s.nodes.clone(),
            initialized_at: s.initialized_at.clone(),
            attachment_errors: s.attachment_errors.clone(),
            split_pairs: s.split_pairs.clone(),
            observed_generation: s.observed_generation,
        })
    }

    pub(super) fn wanted(
        v: &Volume,
        phase: VolumePhase,
        conds: &[(&str, &Cond)],
        summary: Option<&Summary>,
    ) -> Self {
        let existing = v
            .status
            .as_ref()
            .map_or_default(|s| s.conditions.as_slice());
        let generation = v.metadata.generation;
        let mut conditions = build_conditions(existing, conds, generation);
        conditions.sort_by(|a, b| a.type_.cmp(&b.type_));
        // Only the candidate; `write` carries an earlier value first.
        let initialized_at = summary
            .filter(|s| s.initialized)
            .map(|_| model::time::now());
        Self {
            phase,
            conditions,
            usable_bytes: summary.and_then(|s| s.usable_bytes),
            primary: summary.and_then(|s| s.primary.clone()),
            nodes: summary.and_then(|s| s.nodes.clone()),
            initialized_at,
            attachment_errors: Vec::new(),
            split_pairs: summary.map_or_default(|s| s.split_pairs.iter().cloned().collect()),
            observed_generation: generation,
        }
    }

    pub(super) fn json(&self) -> serde_json::Value {
        let mut s = json!({
            "phase": self.phase,
            "conditions": self.conditions,
        });
        if let Some(m) = s.as_object_mut() {
            if let Some(u) = self.usable_bytes {
                m.insert("usableBytes".into(), json!(u));
            }
            if let Some(p) = &self.primary {
                m.insert("primary".into(), json!(p));
            }
            if let Some(n) = &self.nodes {
                m.insert("nodes".into(), json!(n));
            }
            if let Some(g) = self.observed_generation {
                m.insert("observedGeneration".into(), json!(g));
            }
            if let Some(t) = &self.initialized_at {
                m.insert("initializedAt".into(), json!(t));
            }
            if !self.attachment_errors.is_empty() {
                m.insert("attachmentErrors".into(), json!(self.attachment_errors));
            }
            if !self.split_pairs.is_empty() {
                m.insert("splitPairs".into(), json!(self.split_pairs));
            }
        }
        s
    }
}

/// initializedAt is set once and carried by every apply (dropping it from
/// a server-side apply removes it, and agents rely on it never going
/// away): the value this process wrote, else the stored one, else `new`.
pub(super) fn carry_initialized(
    remembered: Option<&Time>,
    stored: Option<&Time>,
    new: Option<Time>,
) -> Option<Time> {
    remembered.or(stored).cloned().or(new)
}

pub(super) async fn write(memory: &mut Memory, api: &Api<Volume>, v: &Volume, wanted: Owned) {
    let mut wanted = wanted;
    let uid = v.metadata.uid.clone();
    wanted.initialized_at = carry_initialized(
        uid.as_deref().and_then(|u| memory.initialized.get(u)),
        v.status.as_ref().and_then(|s| s.initialized_at.as_ref()),
        wanted.initialized_at,
    );
    if Owned::current(v).as_ref() == Some(&wanted) {
        return;
    }
    let name = v.name_any();
    let r = crate::try_apply_status(api, &name, wanted.json()).await;
    // Not after a rejection: evict trusts the value as stored. Yes after an
    // unknown outcome: a store copy lagging behind a write that landed
    // would otherwise let a later apply replace it.
    if Outcome::of(&r) != Outcome::Rejected
        && let (Some(uid), Some(t)) = (&uid, &wanted.initialized_at)
    {
        memory.initialized.insert(uid.clone(), t.clone());
    }
    match r {
        Ok(()) => {
            if let Some(uid) = &uid {
                memory.status_failed.remove(uid);
            }
        }
        Err(kube::Error::Api(s)) if s.is_not_found() => {}
        Err(e) => {
            warn!(volume = name, error = %e, "status apply failed");
            let kind = crate::error_kind(&e);
            if let Some(uid) = uid
                && memory.status_failure(&uid, kind)
            {
                let client = api.clone().into_client();
                let message = format!("status apply failed: {e}");
                crate::warning_event(&client, v, crate::STATUS_APPLY_FAILED, &message).await;
            }
        }
    }
}

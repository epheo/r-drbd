//! spec.resolve of a split-brained volume.

use kube::api::{Patch, PatchParams};
use kube::{Api, ResourceExt};
use model::condition::FALSE;
use model::{Assignment, Role, Volume};
use serde_json::json;
use tracing::{debug, info, warn};

use super::reason;
use super::summary::Summary;
use crate::Ctx;
use crate::conditions::Cond;

/// The agents do the work. With no pair split the field goes: DRBD settled
/// the sync direction in the handshake, and one left behind would discard
/// data in the next split without anyone choosing.
pub(super) async fn resolve_step(
    ctx: &Ctx<'_>,
    api: &Api<Volume>,
    v: &Volume,
    a: &Assignment,
    summary: &mut Summary,
) {
    let Some(survivor) = v.spec.resolve.as_ref().map(|r| r.survivor.as_str()) else {
        return;
    };
    if !summary.split_pairs.is_empty() {
        let diskful: Vec<&str> = a
            .replicas
            .iter()
            .filter(|r| r.role == Role::Diskful)
            .map(|r| r.node.as_str())
            .collect();
        if !diskful.contains(&survivor) {
            summary.not_ready(Cond::new(
                FALSE,
                reason::INVALID_SURVIVOR,
                format!(
                    "survivor {survivor} is not a diskful replica ({})",
                    diskful.join(", ")
                ),
            ));
        }
        return;
    }
    let name = v.name_any();
    let patch = json!({
        "metadata": { "resourceVersion": v.metadata.resource_version },
        "spec": { "resolve": null },
    });
    match api
        .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
        .await
    {
        Ok(_) => {
            info!(
                volume = name,
                survivor, "no split brain: spec.resolve cleared"
            );
            crate::event(
                ctx.client,
                v,
                reason::RESOLVE_CLEARED,
                &format!("no split brain left; spec.resolve.survivor was {survivor}"),
            )
            .await;
        }
        Err(kube::Error::Api(s)) if s.is_conflict() || s.is_not_found() => {
            debug!(volume = name, "clearing resolve raced; retrying next pass");
        }
        Err(e) => warn!(volume = name, error = %e, "clearing spec.resolve failed"),
    }
}

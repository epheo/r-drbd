//! Conditions the controller owns, before they get a timestamp.

use model::condition::{self, Condition};

/// One controller-owned condition before it gets a timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cond {
    pub status: &'static str,
    pub reason: &'static str,
    pub message: String,
}

impl Cond {
    pub(crate) fn new(
        status: &'static str,
        reason: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status,
            reason,
            message: message.into(),
        }
    }
}

/// Conditions with their transition time kept while the status holds.
pub(crate) fn build_conditions(
    existing: &[Condition],
    wanted: &[(&str, &Cond)],
    generation: Option<i64>,
) -> Vec<Condition> {
    let mut out = existing.to_vec();
    out.retain(|c| wanted.iter().any(|(t, _)| *t == c.type_));
    for (t, c) in wanted {
        condition::set(
            &mut out,
            condition::new(
                t,
                c.status,
                c.reason,
                c.message.clone(),
                generation,
                model::time::now(),
            ),
        );
    }
    out
}

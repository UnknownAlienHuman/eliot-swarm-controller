//! Exact, bounded startup evidence exchanged by the update operator.

use crate::ErrorCode;
use crate::{Error, FailureOrigin, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const UPDATE_HEALTH_MAX_SUBJECTS: usize = 128;

#[derive(JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateProbeKind {
    Resume,
    Launch,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateStartSubject {
    pub agent: String,
    pub generation: i64,
    pub harness: String,
    pub kind: UpdateProbeKind,
    pub binding: String,
}

#[derive(JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum UpdateHealthRequest {
    ReadinessV1,
    Inventory,
    Boot,
    AdapterProbe { subject: UpdateStartSubject },
}

impl UpdateHealthRequest {
    pub fn validate(&self) -> Result<()> {
        if let Self::AdapterProbe { subject } = self {
            crate::parse_agent_id(&subject.agent)?;
            if subject.generation < 1
                || !super::is_supported_harness(&subject.harness)
                || subject.binding.len() != 64
                || !subject
                    .binding
                    .bytes()
                    .all(|ch| matches!(ch, b'0'..=b'9' | b'a'..=b'f'))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "invalid update readiness subject",
                ));
            }
        }
        Ok(())
    }
}

#[derive(JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateStartState {
    Ready,
    NotDispatched,
    Refused,
    Unknown,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateStartEvidence {
    pub subject: UpdateStartSubject,
    pub state: UpdateStartState,
    /// An in-flight start remains Unknown to older updaters.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pending: bool,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub origin: Option<FailureOrigin>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub command_id: Option<String>,
    /// Bounded refusal reason. Carries the exact field and reason so a
    /// refused readiness probe never lands in the update report as a bare
    /// code (D41: a removed worktree refused with `profile_error` and no
    /// detail). Absent on ready rows and on evidence from older daemons.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub message: Option<String>,
}

#[derive(Default, JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UpdateStartSummary {
    pub ready: usize,
    pub not_dispatched: usize,
    pub refused: usize,
    pub unknown: usize,
}

impl UpdateStartSummary {
    pub fn total(&self) -> usize {
        self.ready + self.not_dispatched + self.refused + self.unknown
    }
}

impl UpdateStartEvidence {
    pub fn deterministic_swarm_refusal(&self) -> bool {
        self.state == UpdateStartState::Refused
            && self.origin == Some(FailureOrigin::Swarm)
            && matches!(
                self.code.as_deref(),
                Some("profile_error" | "invalid_settings")
            )
    }
}

/// First-pass custody is separate from the native starts used for rollback.
#[derive(JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BootCustodyState {
    Pending,
    Closed,
    Retained,
}

#[derive(JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootGeneration {
    pub agent: String,
    pub generation: i64,
    pub state: BootCustodyState,
}

#[derive(Default, JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootCustody {
    pub pending: usize,
    pub closed: usize,
    pub retained: usize,
    /// Bounded detail in inventory order. Counts cover the full cohort.
    pub generations: Vec<BootGeneration>,
}

#[derive(Default, JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateBootHealth {
    pub finished: bool,
    pub complete: bool,
    pub requested: usize,
    pub attempts: Vec<UpdateStartEvidence>,
    #[serde(default)]
    pub summary: UpdateStartSummary,
    #[serde(default)]
    pub custody: BootCustody,
}

#[derive(JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum UpdateHealthResponse {
    /// The stable daemon readiness projection used after update publication.
    ReadinessV1 {
        admission: String,
        store_write_faulted: bool,
    },
    Inventory {
        live: Vec<UpdateStartSubject>,
        samples: Vec<UpdateStartSubject>,
        truncated: bool,
    },
    Boot(UpdateBootHealth),
    AdapterProbe {
        evidence: UpdateStartEvidence,
    },
}

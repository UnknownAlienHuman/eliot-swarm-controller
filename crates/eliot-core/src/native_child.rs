//! Private `child` registration. The authenticated producer is supplied by the
//! host, never by this payload; a native child receives no control credential.

use crate::ErrorCode;
use crate::{Agent, AgentControl, AgentOrigin, AgentState, Error, Result, parse_agent_id};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// Committed observation only; this never grants native child control.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeChildActivityState {
    Running,
    Idle,
    Interrupted,
    Stopped,
    Lost,
    Unknown,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeChildActivity {
    pub state: NativeChildActivityState,
    pub has_open_turn: bool,
    pub last_progress_at: Option<i64>,
}

impl NativeChildActivity {
    pub fn needs_attention(&self, now: i64, suspicion_ms: i64) -> bool {
        self.has_open_turn
            && match self.state {
                NativeChildActivityState::Lost => true,
                NativeChildActivityState::Running => self
                    .last_progress_at
                    .and_then(|at| now.checked_sub(at))
                    .is_some_and(|age| age >= suspicion_ms),
                _ => false,
            }
    }
}

/// Observation stream families currently implemented for each supported native-child harness.
pub fn native_child_families_for_harness(harness: &str) -> Option<&'static [&'static str]> {
    let families = crate::api::HarnessCapabilities::for_harness(harness)?.native_child_families;
    (!families.is_empty()).then_some(families)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct ChildRegistration {
    pub registration_id: String,
    pub parent_id: String,
    pub parent_generation: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    pub parent_native_ref: String,
    pub native_scope: String,
    pub native_ref: String,
}

/// The immutable registration result, not a child completion or control grant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct ChildRegistrationAck {
    pub registration_id: String,
    pub agent: Agent,
    pub source_plan: BTreeMap<String, String>,
}

impl Serialize for ChildRegistration {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        Self::serialize(self, serializer)
    }
}

impl<'de> Deserialize<'de> for ChildRegistration {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let map = Map::<String, Value>::deserialize(deserializer)?;
        Self::deserialize(Value::Object(map)).map_err(serde::de::Error::custom)
    }
}

impl Serialize for ChildRegistrationAck {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        Self::serialize(self, serializer)
    }
}

impl<'de> Deserialize<'de> for ChildRegistrationAck {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let map = Map::<String, Value>::deserialize(deserializer)?;
        Self::deserialize(Value::Object(map)).map_err(serde::de::Error::custom)
    }
}

impl ChildRegistration {
    pub fn validate(&self) -> Result<()> {
        parse_agent_id(&self.parent_id)?;
        if self.parent_generation <= 0
            || [
                self.registration_id.as_str(),
                self.parent_native_ref.as_str(),
                self.native_scope.as_str(),
                self.native_ref.as_str(),
            ]
            .iter()
            .any(|value| value.trim().is_empty() || value.chars().any(char::is_control))
            || self.parent_native_ref == self.native_ref
            || self.parent_turn_id.as_ref().is_some_and(|turn| {
                turn.trim().is_empty() || turn.len() > 256 || turn.chars().any(char::is_control)
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid native child registration",
            ));
        }
        Ok(())
    }

    /// Validate the registration acknowledgement against caller-specified
    /// expected harness and coverage. No silent default harness fallback is allowed.
    pub fn validate_ack(
        &self,
        ack: &ChildRegistrationAck,
        expected_harness: &str,
        expected_families: &[&str],
    ) -> Result<()> {
        self.validate()?;
        let allowed = native_child_families_for_harness(expected_harness).ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "child acknowledgement named an unsupported harness",
            )
        })?;
        if expected_families != allowed {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "expected coverage does not match the implemented harness coverage",
            ));
        }
        let agent = &ack.agent;
        parse_agent_id(&agent.id)?;
        parse_agent_id(&agent.root)?;
        if ack.registration_id != self.registration_id
            || agent.id == self.parent_id
            || agent.parent.as_deref() != Some(self.parent_id.as_str())
            || agent.generation != 1
            || agent.depth <= 0
            || agent.origin != AgentOrigin::Native
            || !agent.observe_only
            || agent.own_identity
            || agent.control != AgentControl::Slf
            || agent.state != AgentState::Unknown
            || agent.harness != expected_harness
            || agent.native_scope.as_deref() != Some(self.native_scope.as_str())
            || agent.native_ref.as_deref() != Some(self.native_ref.as_str())
            || ack.source_plan.len() != expected_families.len()
            || expected_families
                .iter()
                .any(|family| ack.source_plan.get(*family).map(String::as_str) != Some("stream"))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "child acknowledgement does not match its observation-only registration",
            ));
        }
        Ok(())
    }
}

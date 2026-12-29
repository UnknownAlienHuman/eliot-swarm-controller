//! Public grammar for the two implemented mutations. Authorization, retained
//! bindings, hydration and effect settlement remain in the Router and Store.

use super::{DrainReport, StatusBlocker, reads::validate_identifier};
use crate::ErrorCode;
use crate::{CommandState, Error, Result, is_coordination_verb, is_user_event_verb};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub use crate::SubmitCommand as CommandSubmitRequest;

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogonChange {
    On(std::path::PathBuf),
    Off,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", content = "value", rename_all = "snake_case")]
pub enum WindowRequest {
    Open,
    Close,
    Stop(Vec<String>),
    Startup(Option<LogonChange>),
}

#[derive(schemars::JsonSchema, Debug, Default, Serialize, Deserialize)]
pub struct WindowResponse {
    pub draining: bool,
    pub ending: bool,
    pub startup: bool,
    pub work: Vec<String>,
}

impl CommandSubmitRequest {
    /// The configure verb also accepts an exact Task Attempt fence in its args.
    pub fn task_configure_scope(&self) -> Result<Option<crate::CommandScope>> {
        let Some(raw) = self.args.get("scope").filter(|_| self.verb == "configure") else {
            return Ok(None);
        };
        let scope: crate::CommandScope = serde_json::from_value(raw.clone())
            .map_err(|_| Error::invalid_field("scope", "a Task command scope"))?;
        scope.validate()?;
        if scope.op_id != self.id || self.has_agent_bindings() || self.selector.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task configure requires its original operation ID and exact Attempt scope",
            ));
        }
        Ok(Some(scope))
    }

    pub fn new(id: impl Into<String>, verb: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            target: None,
            selector: None,
            verb: verb.into(),
            args: crate::empty_object(),
            expected_generation: None,
            expected_turn_id: None,
            request_id: None,
            probe: false,
            trusted_review_labels: None,
        }
    }

    /// One submit request with its routing: the caller's mutation id,
    /// target, verb and args. The one constructor the CLI and the desktop
    /// share; verb bindings stay with each caller.
    pub fn submit(id: String, target: Option<String>, verb: &str, args: Value) -> Self {
        let mut request = Self::new(id, verb);
        request.target = target;
        request.args = args;
        request
    }

    /// Whether the request carries a target, generation, turn, request or
    /// probe binding. The selector has its own verb-specific rules.
    pub fn has_agent_bindings(&self) -> bool {
        self.target.is_some()
            || self.expected_generation.is_some()
            || self.expected_turn_id.is_some()
            || self.request_id.is_some()
            || self.probe
    }

    /// Validate the absence of Agent/request bindings and probe markers while
    /// retaining the caller's existing error text. Authority and current
    /// generation/turn state remain transaction-time Store checks.
    pub fn validate_no_agent_bindings(&self, message: &str) -> Result<()> {
        if self.has_agent_bindings() {
            Err(Error::new(ErrorCode::Invalid, message))
        } else {
            Ok(())
        }
    }

    /// Only shared wire shape belongs here. In particular, optional binding
    /// values retain their existing verb/principal-specific admission errors.
    pub fn validate(&self) -> Result<()> {
        if !self.args.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "command args must be a JSON object",
            ));
        }
        if self.verb == "configure"
            && (self.selector.is_some()
                || self.expected_turn_id.is_some()
                || self.request_id.is_some()
                || self.probe)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "configure takes only a target and an optional generation binding",
            ));
        }
        if self.probe && self.verb != "send" {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "provider probes are supported only for send",
            ));
        }
        if matches!(self.verb.as_str(), "git.fetch" | "git.integrate") {
            self.validate_no_agent_bindings(
                "Git fetch/integrate are targetless and have no Agent bindings",
            )?;
        }
        if self.verb == "git.integrate" && self.selector.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "git.integrate cannot use a selector",
            ));
        }
        if is_user_event_verb(self.verb.as_str()) {
            self.validate_no_agent_bindings(
                "notify/emit are targetless and have no Agent bindings",
            )?;
        }
        if is_coordination_verb(self.verb.as_str()) {
            self.validate_no_agent_bindings(
                "mail.send/var.set are targetless and have no Agent bindings",
            )?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommandSubmitResponse {
    pub command_id: String,
    #[serde(deserialize_with = "nullable")]
    pub agent: Option<String>,
    #[serde(deserialize_with = "nullable")]
    pub generation: Option<i64>,
    pub state: CommandState,
    #[serde(deserialize_with = "nullable")]
    pub outcome: Option<Value>,
    #[serde(deserialize_with = "nullable")]
    pub linked_command: Option<String>,
}

crate::wire_enum! {
    #[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub enum ShutdownMode {
        Drain => "drain",
        Force => "force",
        PrepareRestart => "prepare_restart",
        CancelRestart => "cancel_restart",
        Restart => "restart",
    }
    parse_error: Invalid, "invalid daemon.shutdown mode",
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DaemonShutdownRequest {
    #[serde(deserialize_with = "shutdown_id")]
    #[schemars(description = "Nonblank string; preserved without trimming or normalization.")]
    pub id: String,
    pub mode: ShutdownMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub backup: bool,
    /// Wait budget for a lossless planned restart, excluding interruption grace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_seconds: Option<u64>,
}

pub const MAX_UPDATE_DRAIN_SECS: u64 = 30 * 60;

impl DaemonShutdownRequest {
    pub fn new(id: impl Into<String>, mode: ShutdownMode) -> Self {
        Self {
            id: id.into(),
            mode,
            restart_id: None,
            backup: false,
            drain_seconds: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.id, "id must be a non-empty string")?;
        if self.drain_seconds.is_some_and(|seconds| {
            self.mode != ShutdownMode::PrepareRestart
                || !(1..=MAX_UPDATE_DRAIN_SECS).contains(&seconds)
        }) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "drain_seconds must be 1–1800 and requires prepare_restart",
            ));
        }
        if self.backup && self.mode != ShutdownMode::Restart {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Store backup requires a committed restart",
            ));
        }
        match (self.mode, &self.restart_id) {
            (ShutdownMode::Restart | ShutdownMode::CancelRestart, Some(id)) => {
                validate_identifier(id, "id must be a non-empty string")
            }
            (ShutdownMode::Restart | ShutdownMode::CancelRestart, None) | (_, Some(_)) => {
                Err(Error::new(
                    ErrorCode::Invalid,
                    "restart_id binds restart and cancel to their prepare receipt",
                ))
            }
            (_, None) => Ok(()),
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonShutdownResponse {
    pub state: CommandState,
    pub mode: ShutdownMode,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_blockers"
    )]
    pub blockers: Option<Vec<StatusBlocker>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain: Option<DrainReport>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_write_faulted"
    )]
    pub store_write_faulted: Option<bool>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DaemonRestartStatusRequest {
    #[serde(deserialize_with = "shutdown_id")]
    pub restart_id: String,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonRestartStatusResponse {
    /// The current reason to wait. A ready read is advisory; restart rechecks
    /// admission and blockers before sealing the Store.
    pub blocker: Option<String>,
    /// Post-interrupt readback window, covered by the prepared restart lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupt_settle_seconds: Option<u64>,
}

pub(super) fn nullable<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(deserializer)
}

fn shutdown_id<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<String, D::Error> {
    let id = String::deserialize(deserializer)?;
    validate_identifier(&id, "id must be a non-empty string").map_err(serde::de::Error::custom)?;
    Ok(id)
}

fn present_blockers<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Vec<StatusBlocker>>, D::Error> {
    // Named structs may accept positional sequences. Keep the existing small
    // object-map boundary for nested public results instead of cloning schemas.
    let objects = Vec::<Map<String, Value>>::deserialize(deserializer)?;
    objects
        .into_iter()
        .map(|object| {
            serde_json::from_value(Value::Object(object)).map_err(serde::de::Error::custom)
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .map(Some)
}

fn present_write_faulted<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<bool>, D::Error> {
    bool::deserialize(deserializer).map(Some)
}

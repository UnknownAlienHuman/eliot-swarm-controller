//! Harness-neutral parameters shared by admission preflight and plugin dispatch.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::CommandScope;

/// Private plugin wire input for a TaskAttempt start. Initial business input
/// is sent by a separate RPC after the native session id has been persisted.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAttemptStartParams {
    pub scope: CommandScope,
    /// The frozen Attempt role. Older start envelopes do not carry it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<crate::AttemptRole>,
    pub deadlines: RuntimeDeadlines,
    pub profile: Value,
    pub workspace: String,
    pub target_environment: Value,
    pub task_credential: String,
    /// Secret for the Runtime's native Stop hook command only. The harness
    /// passes it to hook processes and withholds it from agent tools.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub task_stop_secret: String,
    pub task_data_root: String,
    pub task_data_scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session: Option<TaskNativeSession>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub external_adoption: bool,
    /// A continuation still needs native proof of the adopted Workspace.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retained_adopted_workspace: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_hook_surface: Option<crate::api::definitions::TaskHookSurface>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_hook_config: Option<[u8; 32]>,
}

impl TaskAttemptStartParams {
    pub fn verifies_adopted_workspace(&self) -> bool {
        self.external_adoption || self.retained_adopted_workspace
    }

    pub fn validate(&self) -> crate::Result<()> {
        self.scope.validate()?;
        if self.deadlines.daemon_loss_ms == 0
            || self.workspace.trim().is_empty()
            || !self.profile.is_object()
            || !self.target_environment.is_object()
            || self.task_credential.len() != 52
            || !self
                .task_credential
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric())
            || !(self.task_stop_secret.is_empty()
                || crate::is_task_stop_secret(&self.task_stop_secret))
            || self.task_data_root.trim().is_empty()
            || !crate::is_lowercase_hex(&self.task_data_scope, 64)
            || self
                .native_session
                .as_ref()
                .is_some_and(|session| session.validate().is_err())
            || (self.verifies_adopted_workspace() && self.native_session.is_none())
        {
            return Err(crate::Error::new(
                crate::ErrorCode::Invalid,
                "Task runtime start binding is invalid",
            ));
        }
        Ok(())
    }
}

/// Accepted daemon-loss bound carried to a native runtime at start.
/// Retained starts can carry retired fields alongside this bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RuntimeDeadlines {
    pub daemon_loss_ms: u64,
}

impl From<&crate::api::LimitsDefinition> for RuntimeDeadlines {
    fn from(limits: &crate::api::LimitsDefinition) -> Self {
        Self {
            daemon_loss_ms: limits.daemon_lost_min.saturating_mul(60_000),
        }
    }
}

/// Exact native session binding retained before Task's first business turn.
#[derive(Clone, Debug, PartialEq, Eq, schemars::JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskNativeSession {
    pub native_scope: String,
    pub native_ref: String,
}

impl TaskNativeSession {
    pub fn validate(&self) -> crate::Result<()> {
        if self.native_scope.trim().is_empty()
            || self.native_ref.trim().is_empty()
            || self.native_scope.chars().any(char::is_control)
            || self.native_ref.chars().any(char::is_control)
        {
            return Err(crate::Error::new(
                crate::ErrorCode::Invalid,
                "Task native session binding is invalid",
            ));
        }
        Ok(())
    }
}

/// One-shot first-business-turn request. Its scope is checked against the
/// running TaskAttempt and persisted native session before native dispatch.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskAttemptInitialSendParams {
    pub scope: CommandScope,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_turn_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub corrections: Option<TaskInputCorrections>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub correction_texts: Vec<String>,
    #[serde(default)]
    pub config: TaskSendConfig,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TaskSendConfig {
    pub config_revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_override: Option<String>,
}

/// The existing native input operation carries these frozen Delivery bindings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskInputCorrections {
    pub operation_id: String,
    pub deliveries: Vec<TaskCorrectionBinding>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskCorrectionBinding {
    pub envelope_id: String,
    pub envelope_digest: [u8; 32],
}

impl TaskInputCorrections {
    pub fn native_id(&self) -> String {
        format!("task-input:{}", self.operation_id)
    }

    fn validate(&self) -> crate::Result<()> {
        crate::validate_command_id(&self.operation_id)?;
        if self.deliveries.is_empty() || self.deliveries.len() > 32 {
            return Err(crate::Error::invalid_field(
                "deliveries",
                "one to 32 Task Deliveries",
            ));
        }
        let mut ids = std::collections::HashSet::new();
        for delivery in &self.deliveries {
            crate::validate_command_id(&delivery.envelope_id)?;
            if !ids.insert(&delivery.envelope_id) {
                return Err(crate::Error::invalid_field(
                    "deliveries",
                    "distinct Task Deliveries",
                ));
            }
        }
        Ok(())
    }
}

impl TaskAttemptInitialSendParams {
    pub fn validate(&self) -> crate::Result<()> {
        self.scope.validate()?;
        if self.config.config_revision < 0
            || (self.config.config_revision > 0) != self.config.effort_override.is_some()
            || self
                .config
                .effort_override
                .as_deref()
                .is_some_and(|value| value.trim().is_empty() || value.chars().any(char::is_control))
        {
            return Err(crate::Error::invalid_field(
                "config",
                "a frozen Task send configuration",
            ));
        }
        if self.text.trim().is_empty() || self.text.contains('\0') {
            return Err(crate::Error::new(
                crate::ErrorCode::Invalid,
                "Task initial business input is invalid",
            ));
        }
        let previous_without_next = self.previous_turn_id.is_some()
            && self.next_turn_op_id.is_none()
            && self.corrections.is_some();
        if (!previous_without_next
            && self.next_turn_op_id.is_some() != self.previous_turn_id.is_some())
            || self
                .next_turn_op_id
                .as_deref()
                .is_some_and(|value| value.trim().is_empty() || value.contains('\0'))
            || self
                .previous_turn_id
                .as_deref()
                .is_some_and(|value| value.trim().is_empty() || value.contains('\0'))
        {
            return Err(crate::Error::new(
                crate::ErrorCode::Invalid,
                "Task next-turn binding is invalid",
            ));
        }
        if let Some(corrections) = &self.corrections {
            corrections.validate()?;
            if self
                .next_turn_op_id
                .as_ref()
                .is_some_and(|id| id != &corrections.operation_id)
                || self.correction_texts.len() != corrections.deliveries.len()
                || self
                    .correction_texts
                    .iter()
                    .any(|text| text.trim().is_empty() || text.contains('\0'))
            {
                return Err(crate::Error::invalid_field(
                    "corrections",
                    "bindings for the exact Task input operation",
                ));
            }
        } else if !self.correction_texts.is_empty() {
            return Err(crate::Error::invalid_field(
                "correction_texts",
                "bound Task correction input",
            ));
        }
        Ok(())
    }
}

/// Identity of a retained Task revision: the intent scope plus its card digest.
/// The daemon settles unconfirmed legacy revisions against it; no adapter
/// implements the old revision RPC anymore.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRevisionChangedParams {
    pub scope: CommandScope,
    pub task_md_digest: String,
}

impl TaskRevisionChangedParams {
    pub fn validate(&self) -> crate::Result<()> {
        self.scope.validate()?;
        if !crate::is_lowercase_hex(&self.task_md_digest, 64) {
            return Err(crate::Error::invalid_field(
                "task_md_digest",
                "lowercase SHA-256 hex digest",
            ));
        }
        Ok(())
    }
}

pub fn task_revision_digest(bytes: &[u8]) -> String {
    crate::api::inference::sha256_hex(bytes)
}

/// Parameters for the private `agent.start` request.
///
/// Optional fields retain their nullable wire representation. A Store preflight
/// may omit runtime-only values; the host must check the completed encoded frame
/// after supplying the runtime environment and source readback, before sending.
#[derive(Clone, Serialize, Deserialize)]
pub struct AgentStartParams {
    pub agent_id: String,
    pub generation: i64,
    /// Foreground daemon's runtime-only Agent MCP bridge URL, if enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_mcp_url: Option<String>,
    pub command_id: String,
    /// Accepted workflow execution bounds for an ordinary managed runtime.
    /// Older callers omit this field and retain their prior start behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadlines: Option<RuntimeDeadlines>,
    #[serde(default)]
    pub profile: Option<Value>,
    /// Frozen owner rules supplied only to a native adapter's private start
    /// request; never stored in the public Agent/profile projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_rules: Option<String>,
    #[serde(default)]
    pub workspace: Option<String>,
    #[serde(default)]
    pub target_environment: Option<Value>,
    /// Identity passed only to harness-managed MCP servers, separate from
    /// the environment inherited by shell tools.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_environment: Option<Value>,
    /// Frozen profile choice controlling whether Agent identity reaches shell
    /// tools. An omitted value retains the pre-switch default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pass_agent_identity_to_shell: Option<bool>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub source_plan: Option<Value>,
    #[serde(default)]
    pub source_state: Option<Value>,
    #[serde(default)]
    pub resume_from: Option<Value>,
    #[serde(default)]
    pub initial: Option<Value>,
    /// Effective model for a `resume` running under an inherited
    /// `configure` overlay, resolved by the daemon from the resume
    /// command's retained configuration revision. `None` on a fresh
    /// launch or a resume without an overlay; the plugin then realigns
    /// the retained native session to the frozen profile exactly as
    /// before. Present only for harnesses with sticky native session
    /// state (OpenCode, Antigravity, Claude, Muse); Codex applies
    /// overlays per turn at send time and never reads these.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_override: Option<String>,
    /// Effective effort for such a resume, resolved like `model_override`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_override: Option<String>,
    /// Configuration revision the resume runs under. Present exactly when
    /// the overrides above apply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_revision: Option<i64>,
    /// Git directories a sandboxed harness needs to commit on this managed
    /// worktree's own branch. The daemon computes them; the adapter maps them
    /// to its native writable roots.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commit_roots: Vec<String>,
}

impl AgentStartParams {
    pub fn new(
        agent_id: impl Into<String>,
        generation: i64,
        command_id: impl Into<String>,
    ) -> Self {
        Self {
            agent_id: agent_id.into(),
            generation,
            agent_mcp_url: None,
            command_id: command_id.into(),
            deadlines: None,
            profile: None,
            owner_rules: None,
            workspace: None,
            target_environment: None,
            mcp_environment: None,
            pass_agent_identity_to_shell: None,
            note: None,
            source_plan: None,
            source_state: None,
            resume_from: None,
            initial: None,
            model_override: None,
            effort_override: None,
            config_revision: None,
            commit_roots: Vec::new(),
        }
    }

    pub fn validate(&self) -> crate::Result<()> {
        if self
            .deadlines
            .is_some_and(|deadlines| deadlines.daemon_loss_ms == 0)
        {
            return Err(crate::Error::new(
                crate::ErrorCode::Invalid,
                "Agent daemon-loss bound must be positive",
            ));
        }
        Ok(())
    }
}

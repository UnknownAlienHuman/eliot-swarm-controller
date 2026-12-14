//! Agent state, commands, journal events and turns.

use crate::api::AgentConfigView;
use crate::{
    CommandVerb, Error, ErrorCode, HARNESS_CHECK_LAUNCH_ARG, NativeChildActivity,
    PROVIDER_PROBE_LAUNCH_ARG, RemoteCallContext, Result, RoutingDecision, TurnUsage,
    WorkspacePhase, api, context, empty_object, ids,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Unknown,
    Created,
    Starting,
    Idle,
    Busy,
    Waiting,
    Stopped,
    Failed,
    Lost,
}

#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum AgentOrigin {
    #[default]
    Eliot,
    Native,
    External,
}

// Use the same spelling for Serde, explicit readback, and persisted labels.
macro_rules! wire_enum {
    (
        $(#[$type_attr:meta])*
        pub enum $name:ident {
            $($(#[$variant_attr:meta])* $variant:ident => $label:literal),+ $(,)?
        }
        parse_error: $code:ident, $message:literal $(,)?
    ) => {
        $(#[$type_attr])*
        pub enum $name {
            $(
                $(#[$variant_attr])*
                #[serde(rename = $label)]
                $variant,
            )+
        }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $label,)+
                }
            }

            pub fn parse(value: &str) -> $crate::Result<Self> {
                match value {
                    $($label => Ok(Self::$variant),)+
                    _ => Err($crate::Error::new($crate::ErrorCode::$code, $message)),
                }
            }
        }
    };
}
pub(crate) use wire_enum;

wire_enum! {
    /// Frozen command scope of an Agent principal, from its profile `control`.
    /// Variants are declared in ascending authority order; `Ord` is that rank.
    #[derive(
        schemars::JsonSchema,
        Clone,
        Copy,
        Debug,
        Default,
        PartialEq,
        Eq,
        PartialOrd,
        Ord,
        Serialize,
        Deserialize,
    )]
    pub enum AgentControl {
        #[default]
        Slf => "self",
        Tree => "tree",
        Project => "project",
    }
    parse_error: Invalid, "Agent control must be self, tree, or project",
}

impl AgentState {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Stopped | Self::Failed | Self::Lost)
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingRequest {
    pub id: String,
    pub turn_id: String,
    pub kind: String,
    #[serde(default = "empty_object")]
    pub details: Value,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Agent {
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub chat: bool,
    pub id: String,
    pub generation: i64,
    #[serde(default)]
    pub origin: AgentOrigin,
    #[serde(default)]
    pub observe_only: bool,
    #[serde(default)]
    pub own_identity: bool,
    #[serde(default)]
    pub parent: Option<String>,
    #[serde(default)]
    pub root: String,
    #[serde(default)]
    pub depth: i64,
    #[serde(default)]
    pub control: AgentControl,
    pub name: Option<String>,
    pub project: String,
    /// The durable reason supplied when this Agent explicitly opted out of
    /// the registered project's launch policy, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_opt_out_reason: Option<String>,
    /// The pre-resolution authorization namespace when it differs from the project.
    #[serde(skip)]
    pub project_scope: Option<String>,
    pub harness: String,
    pub profile: String,
    #[serde(default = "empty_object")]
    pub profile_snapshot: Value,
    /// Whether the launch froze the parent's snapshot verbatim: true only
    /// for an Agent child that reused its own parent's snapshot at launch
    /// freeze. An Owner launch that resolves the same profile is not
    /// inherited, and a child on an allowed different profile is neither.
    #[serde(default)]
    pub profile_inherited: bool,
    /// Admission-time routing decision, retained independently of command history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_choice: Option<RoutingDecision>,
    #[serde(default)]
    pub native_scope: Option<String>,
    #[serde(default)]
    pub native_ref: Option<String>,
    pub workspace: Option<String>,
    #[serde(default)]
    pub workspace_phase: Option<WorkspacePhase>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub base_ref: Option<String>,
    #[serde(default)]
    pub base_oid: Option<String>,
    #[serde(default)]
    pub effective: Option<Value>,
    pub state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<NativeChildActivity>,
    pub active_turn: Option<String>,
    #[serde(default)]
    pub pending: Vec<PendingRequest>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl Agent {
    pub fn is_goal_auditor(&self) -> bool {
        self.profile_snapshot["goal_audit_read_only"] == Value::Bool(true)
    }

    pub fn receives_git_base_notices(&self) -> bool {
        !self.chat
            && !self.observe_only
            && !self.archived
            && self.parent.is_none()
            && matches!(self.control, AgentControl::Tree | AgentControl::Project)
            && matches!(
                self.state,
                AgentState::Idle | AgentState::Busy | AgentState::Waiting
            )
    }

    /// Retain the exact turn selector separately from provider model evidence.
    pub fn set_admitted_model(&mut self, model: Option<String>) {
        if let Some(Value::Object(effective)) = self.effective.as_mut() {
            let model = model.map_or(Value::Null, Value::String);
            effective.insert("admitted_model".to_owned(), model.clone());
            effective.insert("model".to_owned(), model);
        }
    }

    pub fn is_automatic_provider_probe(&self) -> bool {
        self.chat
            && !self.observe_only
            && api::HarnessCapabilities::of(&self.harness).provider_probe
            && self.project.is_empty()
            && self.parent.is_none()
            && self.profile_snapshot.get(PROVIDER_PROBE_LAUNCH_ARG)
                == Some(&serde_json::Value::Bool(true))
    }

    /// A daemon-owned harness self-check Agent (#932 item 3): a root chat
    /// with no project, carrying the check's harness and installed version
    /// in its frozen snapshot. Like a provider probe it owns no production
    /// work and is deleted when its check ends.
    pub fn is_harness_check(&self) -> bool {
        self.chat
            && !self.observe_only
            && self.project.is_empty()
            && self.parent.is_none()
            && self
                .profile_snapshot
                .get(HARNESS_CHECK_LAUNCH_ARG)
                .and_then(serde_json::Value::as_object)
                .is_some_and(|marker| {
                    marker.get("harness").and_then(serde_json::Value::as_str)
                        == Some(self.harness.as_str())
                        && marker
                            .get("version")
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|version| !version.trim().is_empty())
                })
    }

    pub fn new(
        id: impl Into<String>,
        project: impl Into<String>,
        harness: impl Into<String>,
        profile: impl Into<String>,
        now: i64,
    ) -> Self {
        let id = id.into();
        Self {
            archived: false,
            chat: false,
            root: id.clone(),
            id,
            generation: 0,
            origin: AgentOrigin::Eliot,
            observe_only: false,
            own_identity: false,
            parent: None,
            depth: 0,
            control: AgentControl::Slf,
            name: None,
            project: project.into(),
            policy_opt_out_reason: None,
            project_scope: None,
            harness: harness.into(),
            profile: profile.into(),
            profile_snapshot: empty_object(),
            profile_inherited: false,
            profile_choice: None,
            native_scope: None,
            native_ref: None,
            workspace: None,
            workspace_phase: None,
            branch: None,
            base_ref: None,
            base_oid: None,
            effective: None,
            state: AgentState::Created,
            activity: None,
            active_turn: None,
            pending: Vec::new(),
            created_at: now,
            updated_at: now,
        }
    }

    pub fn project_scope(&self) -> &str {
        self.project_scope.as_deref().unwrap_or(&self.project)
    }

    pub fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventSubject {
    pub project: String,
    pub harness: String,
    pub profile: String,
    pub state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
}

impl From<&Agent> for EventSubject {
    fn from(agent: &Agent) -> Self {
        Self {
            project: agent.project_scope().to_owned(),
            harness: agent.harness.clone(),
            profile: agent.profile.clone(),
            state: agent.state,
            workspace: agent.workspace.clone(),
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandState {
    Accepted,
    Queued,
    Dispatched,
    Applied,
    Rejected,
    Failed,
    Unknown,
    Cancelled,
}

impl CommandState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Queued => "queued",
            Self::Dispatched => "dispatched",
            Self::Applied => "applied",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Applied | Self::Rejected | Self::Failed | Self::Cancelled
        )
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Command {
    pub id: String,
    pub principal: String,
    pub method: String,
    pub verb: String,
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
    pub expected_generation: Option<i64>,
    pub generation: Option<i64>,
    pub args: Value,
    pub state: CommandState,
    pub turn_id: Option<String>,
    #[serde(default)]
    pub request_id: Option<String>,
    pub outcome: Option<Value>,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub probe: bool,
    /// Configuration revision the command was admitted or dispatched under:
    /// 0 runs under the frozen profile snapshot, otherwise the exact
    /// `agent_config` revision for its retained generation. Trailing field;
    /// absent on old wire payloads.
    #[serde(default)]
    pub config_revision: i64,
    /// Retained configuration the command was admitted or dispatched under,
    /// resolved from its exact retained generation and revision: the
    /// requested and effective model/effort, the revision, the provenance,
    /// and the profile name. `None` when the command runs under the frozen
    /// snapshot or carries no native configuration. Trailing field; absent
    /// on old wire payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<AgentConfigView>,
}

impl Command {
    pub fn kind(&self) -> CommandVerb {
        self.verb.as_str().into()
    }

    pub fn is_owner_interrupt(&self) -> bool {
        self.principal == "owner" && self.verb == "interrupt"
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventCause {
    pub command_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    pub depth: u8,
    /// Store-owned ancestry of a direct trigger action. The command_id is its
    /// original firing ID, not an Agent command. Older events omit this field.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "decode_trigger_path"
    )]
    pub trigger_path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_call: Option<RemoteCallContext>,
}

fn decode_trigger_path<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> std::result::Result<Vec<String>, D::Error> {
    let path = Vec::<String>::deserialize(decoder)?;
    if path.is_empty() {
        return Err(serde::de::Error::custom(
            "trigger ancestry marker cannot be empty",
        ));
    }
    Ok(path)
}

impl EventCause {
    /// Checks the wire grammar only. Store owns proof that this command is the
    /// verified cause and applies the depth suppression policy.
    pub fn validate(&self) -> Result<()> {
        if let Some(remote) = &self.remote_call {
            remote.validate()?;
        }
        if self.command_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "event cause command_id must be nonempty",
            ));
        }
        if self
            .rule
            .as_deref()
            .is_some_and(|rule| rule.trim().is_empty())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "event cause rule must be nonempty",
            ));
        }
        if !self.trigger_path.is_empty() {
            let mut seen = std::collections::HashSet::new();
            if self.trigger_path.len() > api::MAX_TRIGGERS
                || self.rule.is_some()
                || self.remote_call.is_some()
                || self.depth != 0
                || self
                    .trigger_path
                    .iter()
                    .any(|id| !api::definitions::valid_id(id) || !seen.insert(id))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "invalid trigger event ancestry",
                ));
            }
            ids::validate_ulid(&self.command_id)?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: i64,
    pub ts: i64,
    pub kind: String,
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<EventSubject>,
    pub generation: Option<i64>,
    pub source: String,
    pub native_id: Option<String>,
    pub data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<EventCause>,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnState {
    Running,
    Completed,
    Unknown,
}

/// Canonical task outcome of one terminal turn, kept separate from its
/// lifecycle (`TurnState`). Decided at the plugin boundary from the adapter's
/// native terminal vocabulary; rows written before outcomes existed classify
/// explicitly from their legacy status and never default to success.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOutcome {
    Success,
    Failure,
    Interrupted,
    Unknown,
}

impl TurnOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Interrupted => "interrupted",
            Self::Unknown => "unknown",
        }
    }

    /// The universal readback status of a known terminal outcome.
    pub fn terminal_status(self) -> Option<&'static str> {
        match self {
            Self::Success => Some("completed"),
            Self::Failure => Some("failed"),
            Self::Interrupted => Some("interrupted"),
            Self::Unknown => None,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "success" => Some(Self::Success),
            "failure" => Some(Self::Failure),
            "interrupted" => Some(Self::Interrupted),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }

    /// Explicit classification for rows/events written before canonical
    /// outcomes existed: `completed` -> success, `failed`/`error` -> failure,
    /// `interrupted`/`cancelled` -> interrupted, anything else -> unknown.
    /// Never defaults an unrecognized value to success.
    pub fn classify_legacy_status(status: Option<&str>) -> Self {
        match status {
            Some("completed") => Self::Success,
            Some("failed") | Some("error") => Self::Failure,
            Some("interrupted") | Some("cancelled") => Self::Interrupted,
            _ => Self::Unknown,
        }
    }

    /// Decode a retained native result using its adapter's historical vocabulary.
    pub fn classify_legacy_status_for_harness(harness: &str, status: Option<&str>) -> Self {
        api::HarnessCapabilities::of(harness)
            .legacy_result_status
            .map_or_else(
                || Self::classify_legacy_status(status),
                |decode| decode(status),
            )
    }
}

/// Provenance of a terminal result when native completion is unproven.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnResolutionSource {
    Owner,
    Unknown,
}

impl TurnResolutionSource {
    /// Outcome for fleet summaries and waits that serve as completion signals.
    pub fn reported_outcome(self, outcome: TurnOutcome) -> TurnOutcome {
        match (self, outcome) {
            (Self::Unknown, _) | (Self::Owner, TurnOutcome::Success) => TurnOutcome::Unknown,
            (Self::Owner, outcome) => outcome,
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Turn {
    pub agent: String,
    pub generation: i64,
    pub turn_id: String,
    pub state: TurnState,
    pub status: Option<String>,
    pub final_text: Option<String>,
    pub started_at: Option<i64>,
    pub completed_at: Option<i64>,
    #[serde(default)]
    pub usage: Option<TurnUsage>,
    /// Canonical outcome, qualified by `resolution_source`. Legacy native
    /// statuses are classified by [`TurnOutcome::classify_legacy_status_for_harness`].
    /// Trailing field so existing positional wire order stays stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<TurnOutcome>,
    /// Raw native terminal reason preserved next to the canonical outcome
    /// (vendor stop reason / wire terminal verbatim). Trailing field so
    /// existing positional wire order stays stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_status: Option<String>,
    /// Configuration revision the turn ran under: 0 when no `configure`
    /// command ever applied to the Agent generation, otherwise the exact
    /// `agent_config` revision whose effective model/effort the native
    /// turn request carried. Trailing field; absent on old wire payloads.
    #[serde(default)]
    pub config_revision: i64,
    /// Retained configuration the turn ran under, resolved from its exact
    /// retained generation and revision: the requested and effective
    /// model/effort, the revision, the provenance, and the profile name.
    /// `None` when the turn ran under the frozen snapshot. Trailing field;
    /// absent on old wire payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<AgentConfigView>,
    /// Causal predecessor of a non-success terminal outcome: the command
    /// whose terminal event settled this turn. `None` for success, for
    /// running turns, and for rows settled before predecessors were
    /// recorded. Trailing field; absent on old wire payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preceded_by: Option<String>,
    /// `owner` qualifies the result as an Owner assertion or a confirmed Owner control.
    /// `unknown` means a legacy terminal row lacks evidence of its source.
    /// Absent for native completion, unsettled turns, and old wire payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution_source: Option<TurnResolutionSource>,
    /// Effective native model observed for the turn, or its verified launch selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_model: Option<String>,
    /// Message from the committed native terminal error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_error_message: Option<String>,
    /// Why the harness started this turn by itself (for example
    /// `task-notification`). Absent for a turn started by a Swarm `send`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_trigger: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitCommand {
    pub id: String,
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
    pub verb: String,
    #[serde(default = "empty_object")]
    pub args: Value,
    pub expected_generation: Option<i64>,
    pub expected_turn_id: Option<String>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub probe: bool,
    /// Internal-only context metadata. Serde skip keeps it out of the command
    /// wire schema; Store admission persists it only for a bound review rule.
    #[serde(skip)]
    #[schemars(skip)]
    pub trusted_review_labels: Option<context::TrustedReviewLabels>,
}

impl SubmitCommand {
    pub fn kind(&self) -> CommandVerb {
        self.verb.as_str().into()
    }
}

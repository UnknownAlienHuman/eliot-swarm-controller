//! Owner admission and read contracts for durable Task definitions.

use super::{TASK_RECORD_TEXT_PAGE_BYTES, normalize_claim_glob};
use crate::{Error, ErrorCode, Result, ids::validate_ulid};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const MAX_TASK_DEFINITION_BYTES: usize = crate::limits::MAX_FRAME_BYTES / 4;
pub const MAX_TASK_LIST_ROWS: usize = 100;
pub const MAX_TASK_DEFINITION_ITEMS: usize = 64;
const MAX_TASK_TITLE_BYTES: usize = 160;
const MAX_TASK_MESSAGE_BYTES: usize = 400;

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    Change,
    Report,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskClass {
    #[default]
    Default,
    Heavy,
    Simple,
}

impl TaskClass {
    pub const ALL: [Self; 3] = [Self::Default, Self::Heavy, Self::Simple];

    pub fn role(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Heavy => "heavy",
            Self::Simple => "simple",
        }
    }
}

impl std::str::FromStr for TaskClass {
    type Err = &'static str;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|class| class.role() == value)
            .ok_or("expected default, heavy or simple")
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskMode {
    #[default]
    Direct,
    Aggregate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Ready,
    Claimed,
    Running,
    Checking,
    Review,
    Queued,
    Integrating,
    Held,
    Done,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDefinition {
    /// Registered Project ID that owns this Task. Immutable once bound.
    // Preserve the original request digest for exact replay of pre-165 admissions.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schemars(required, length(min = 1, max = 256), pattern(r"\S"))]
    pub project_id: String,
    pub source_request: String,
    pub goal: String,
    /// Each criterion starts with a unique identifier, followed by `: ` and its text.
    pub criteria: Vec<String>,
    pub scope: Vec<String>,
    #[serde(default)]
    pub constraints: Vec<String>,
    #[serde(default)]
    pub required_sources: Vec<String>,
    #[serde(default)]
    pub checks: Vec<String>,
    pub kind: TaskKind,
    #[serde(default)]
    pub mode: TaskMode,
    /// Executor class uses the Agent routing role of the same name.
    /// Omission means default and preserves pre-class admission digests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<TaskClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<bool>,
    #[serde(default)]
    pub depends: Vec<String>,
}

fn valid_criterion_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

impl TaskDefinition {
    pub const ARCHITECTURE: &'static str = "docs/swarm/ARCHITECTURE.md";
    pub const SOURCE_HEADER: &'static str = "Required sources (delivered by Swarm with path, file identity and completeness; read them here instead of reopening the files):";

    pub fn validate(&self) -> Result<()> {
        if !valid_text(&self.project_id) || self.project_id.len() > 256 {
            return Err(Error::invalid_field(
                "definition.project_id",
                "nonblank registered Project ID up to 256 UTF-8 bytes",
            ));
        }
        for text in [&self.source_request, &self.goal] {
            if !valid_text(text) {
                return Err(Error::invalid_field(
                    "definition",
                    "nonblank request and goal",
                ));
            }
        }
        for items in [
            &self.criteria,
            &self.scope,
            &self.constraints,
            &self.required_sources,
            &self.checks,
            &self.depends,
        ] {
            if items.len() > MAX_TASK_DEFINITION_ITEMS || !items.iter().all(|item| valid_text(item))
            {
                return Err(Error::invalid_field(
                    "definition",
                    "bounded list of nonblank items",
                ));
            }
        }
        let mut criteria = BTreeSet::new();
        if self.criteria.is_empty()
            || !self.criteria.iter().all(|criterion| {
                criterion.split_once(':').is_some_and(|(id, text)| {
                    valid_criterion_id(id) && !text.trim().is_empty() && criteria.insert(id)
                })
            })
        {
            return Err(Error::invalid_field(
                "definition.criteria",
                "nonempty list of unique criterion IDs and text",
            ));
        }
        if self.mode == TaskMode::Aggregate && self.kind != TaskKind::Report {
            return Err(Error::invalid_field(
                "definition.kind",
                "aggregate Tasks require report kind",
            ));
        }
        for glob in &self.scope {
            normalize_claim_glob(glob)?;
        }
        for id in &self.depends {
            validate_ulid(id)?;
        }
        if self.depends.iter().collect::<BTreeSet<_>>().len() != self.depends.len() {
            return Err(Error::invalid_field(
                "definition.depends",
                "unique Task IDs",
            ));
        }
        let encoded = serde_json::to_vec(self)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task definition encoding failed"))?;
        if encoded.len() > MAX_TASK_DEFINITION_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Task definition exceeds the byte limit",
            ));
        }
        Ok(())
    }
}

fn valid_text(text: &str) -> bool {
    !text.trim().is_empty() && !text.contains('\0')
}

#[derive(Clone, Debug, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskCreateRequest {
    /// Caller-retained ULID, also the identity of the new standalone Task.
    pub id: String,
    pub definition: TaskDefinition,
}

#[derive(Clone, Debug, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAdoptRequest {
    /// Caller-retained adoption ID, also the ID of the new Task.
    pub id: String,
    pub definition: TaskDefinition,
    pub route_id: String,
    pub native: crate::TaskNativeSession,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskAdoptionState {
    Pending,
    #[default]
    Admitted,
    Refused,
    Cancelled,
}

#[derive(Clone, Debug, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAdoptResponse {
    pub id: String,
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_id: Option<String>,
    #[serde(default)]
    pub state: TaskAdoptionState,
}

/// The checked human fields, before projecting them onto a Task revision.
#[derive(Clone, Debug, Default, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TaskFieldEdits {
    pub goal: Option<String>,
    pub add_criterion: Vec<String>,
    pub scope: Option<Vec<String>>,
    pub constraint: Option<Vec<String>>,
}

impl TaskFieldEdits {
    pub fn validate(&self) -> Result<()> {
        if self.goal.is_none()
            && self.add_criterion.is_empty()
            && self.scope.is_none()
            && self.constraint.is_none()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Specify at least one field to edit",
            ));
        }
        Ok(())
    }

    pub fn apply(self, definition: &mut TaskDefinition) {
        if let Some(goal) = self.goal {
            definition.goal = goal;
        }
        definition.criteria.extend(self.add_criterion);
        if let Some(scope) = self.scope {
            definition.scope = scope;
        }
        if let Some(constraints) = self.constraint {
            definition.constraints = constraints;
        }
    }
}

pub const TASK_FIELD_EDIT_REPLAY: &str = "task.edit.field_replay";

/// Local Owner field edit identity. The caller's optional revision does
/// not become the current revision inferred for the complete definition.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskFieldEditIntent {
    pub expected_rev: Option<i64>,
    pub fields: TaskFieldEdits,
}

impl TaskFieldEditIntent {
    pub fn fingerprint(&self) -> Result<String> {
        self.fields.validate()?;
        let encoded = serde_json::to_vec(&("task.field_edit.v1", self)).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Task field intent could not be encoded",
            )
        })?;
        Ok(super::sha256_hex(&encoded))
    }

    pub fn validate_retained_response(
        &self,
        reply: &TaskMutationResponse,
        mode: Option<TaskMode>,
    ) -> Result<()> {
        validate_task_edit_outcome(reply, self.expected_rev, mode)
    }
}

#[derive(Clone, Debug, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskEditRequest {
    /// Caller-retained ULID for this edit.
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
    /// Supply a registered Project ID explicitly to bind a ready legacy Task.
    pub definition: TaskDefinition,
    /// Checked original human fields for local Owner field edits only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_intent: Option<Box<TaskFieldEditIntent>>,
}

/// Owner request to cancel one Task at the revision they reviewed.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskCancelRequest {
    /// Caller-retained ULID for exact replay.
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
    /// Human-readable cancellation reason, bounded to keep mutation records small.
    #[schemars(length(min = 1, max = MAX_TASK_REASON_BYTES), extend("x-maxBytes" = MAX_TASK_REASON_BYTES))]
    pub reason: String,
}

/// Owner request to pause one Task at the revision they reviewed.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskStopRequest {
    /// Caller-retained ULID for exact replay.
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
    /// Human-readable pause reason, bounded to keep mutation records small.
    #[schemars(length(min = 1, max = MAX_TASK_REASON_BYTES), extend("x-maxBytes" = MAX_TASK_REASON_BYTES))]
    pub reason: String,
}

/// Owner request to remove the owner pause from one Task at the revision reviewed.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskResumeRequest {
    /// Caller-retained ULID for exact replay.
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
}

/// Owner request to replace the executor for one Task at the revision reviewed.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskMoveRequest {
    /// Caller-retained ULID for exact replay.
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
    /// Select a route explicitly; omission delegates to the accepted policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSteerRequest {
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
    pub r#gen: i64,
    pub attempt_id: String,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskInterruptRequest {
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
    pub r#gen: i64,
    pub attempt_id: String,
}

/// The desktop's original steer request omits the optional interrupt flag.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSteerParams {
    #[serde(flatten)]
    pub request: TaskSteerRequest,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interrupt: bool,
}

impl TaskSteerParams {
    pub fn validate(&self) -> Result<()> {
        self.request.validate()
    }

    pub fn validate_response(&self, reply: &TaskTurnControlReceipt) -> Result<()> {
        self.request.validate_response(reply)
    }
}

impl TaskSteerRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_turn_scope(&self.scope())?;
        validate_task_steer_text(&self.text)
    }

    pub fn validate_response(&self, reply: &TaskTurnControlReceipt) -> Result<()> {
        if reply.scope != self.scope() {
            return Err(invalid_reply());
        }
        reply.validate()
    }

    pub fn scope(&self) -> crate::CommandScope {
        task_turn_scope(
            &self.id,
            &self.task_id,
            self.expected_rev,
            self.r#gen,
            &self.attempt_id,
        )
    }
}

impl TaskInterruptRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_turn_scope(&self.scope())
    }

    pub fn validate_response(&self, reply: &TaskTurnControlReceipt) -> Result<()> {
        if reply.scope != self.scope() {
            return Err(invalid_reply());
        }
        reply.validate()
    }

    pub fn scope(&self) -> crate::CommandScope {
        task_turn_scope(
            &self.id,
            &self.task_id,
            self.expected_rev,
            self.r#gen,
            &self.attempt_id,
        )
    }
}

fn validate_task_turn_scope(scope: &crate::CommandScope) -> Result<()> {
    validate_task_control_request(&scope.op_id, &scope.task, scope.rev)?;
    validate_ulid(&scope.attempt_id)?;
    scope.validate()
}

fn validate_task_steer_text(text: &str) -> Result<()> {
    if !valid_text(text) || text.len() > crate::limits::MAX_TEXT_BYTES {
        return Err(Error::invalid_field("text", "nonblank bounded steer text"));
    }
    Ok(())
}

fn task_turn_scope(
    id: &str,
    task_id: &str,
    rev: i64,
    generation: i64,
    attempt_id: &str,
) -> crate::CommandScope {
    crate::CommandScope {
        op_id: id.to_owned(),
        task: task_id.to_owned(),
        rev,
        r#gen: generation,
        attempt_id: attempt_id.to_owned(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskTurnControlGetRequest {
    pub task_id: String,
    pub op_id: String,
}

impl TaskTurnControlGetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.task_id)?;
        validate_ulid(&self.op_id)
    }

    pub fn validate_response(&self, reply: &TaskTurnControlReceipt) -> Result<()> {
        if reply.scope.task != self.task_id || reply.scope.op_id != self.op_id {
            return Err(invalid_reply());
        }
        reply.validate()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskTurnControlState {
    Applied,
    Queued,
    Refused,
    Unsupported,
    Interrupted,
}

/// The original operation and captured turn stay addressable after the Task moves on.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskTurnControlReceipt {
    pub scope: crate::CommandScope,
    pub turn_id: String,
    pub state: TaskTurnControlState,
    pub terminal_outcome: Option<crate::TurnOutcome>,
}

impl TaskTurnControlReceipt {
    fn validate(&self) -> Result<()> {
        validate_task_turn_scope(&self.scope)?;
        validate_native_turn_id(&self.turn_id)
    }

    pub fn native_id(&self) -> String {
        format!("task-turn-control:{}", self.scope.op_id)
    }

    pub fn source_data(&self) -> Result<serde_json::Value> {
        let receipt = serde_json::to_value(self)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task turn receipt encoding failed"))?;
        Ok(serde_json::json!({"code": "task_turn_control_receipt", "receipt": receipt}))
    }
}

/// Runtime-only command. The daemon captures the native turn in Store before dispatch.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskTurnCommand {
    pub scope: crate::CommandScope,
    pub runtime_id: String,
    pub turn_id: String,
    pub action: TaskTurnAction,
}

impl TaskTurnCommand {
    pub fn validate(&self) -> Result<()> {
        validate_task_turn_scope(&self.scope)?;
        crate::validate_command_id(&self.runtime_id)?;
        validate_native_turn_id(&self.turn_id)?;
        if let TaskTurnAction::Steer { text } = &self.action {
            validate_task_steer_text(text)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskTurnAction {
    Steer { text: String },
    Interrupt,
}

fn validate_native_turn_id(turn_id: &str) -> Result<()> {
    if !valid_text(turn_id)
        || turn_id.len() > crate::limits::MAX_COMMAND_ID_BYTES
        || turn_id.chars().any(char::is_control)
    {
        return Err(Error::invalid_field(
            "turn_id",
            "bounded native turn identity",
        ));
    }
    Ok(())
}

/// Readback for a Task owner control, including admission queued behind integration.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskControlResponse {
    pub id: String,
    pub task_id: String,
    pub rev: i64,
    pub status: TaskStatus,
    pub held_reason: Option<String>,
    /// True while an admitted control awaits integration settlement.
    pub pending: bool,
    /// Live Stop readback, independent of the retained admission receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_status: Option<TaskStopStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_step: Option<String>,
}

fn validate_task_control_request(id: &str, task_id: &str, expected_rev: i64) -> Result<()> {
    validate_ulid(id)?;
    validate_ulid(task_id)?;
    if expected_rev < 1 {
        return Err(Error::invalid_field(
            "expected_rev",
            "positive Task revision",
        ));
    }
    Ok(())
}

fn validate_task_control_response(
    id: &str,
    task_id: &str,
    expected_rev: i64,
    reply: &TaskControlResponse,
) -> Result<()> {
    if reply.id != id
        || reply.task_id != task_id
        || reply.rev < expected_rev
        || reply
            .held_reason
            .as_deref()
            .is_some_and(|reason| !valid_text(reason))
    {
        return Err(invalid_reply());
    }
    Ok(())
}

impl TaskStopRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_control_request(&self.id, &self.task_id, self.expected_rev)?;
        if !valid_text(&self.reason) || self.reason.len() > MAX_TASK_REASON_BYTES {
            return Err(Error::invalid_field(
                "reason",
                "nonblank pause reason up to 4096 UTF-8 bytes",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskControlResponse) -> Result<()> {
        validate_task_control_response(&self.id, &self.task_id, self.expected_rev, reply)
    }
}

impl TaskResumeRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_control_request(&self.id, &self.task_id, self.expected_rev)
    }

    pub fn validate_response(&self, reply: &TaskControlResponse) -> Result<()> {
        validate_task_control_response(&self.id, &self.task_id, self.expected_rev, reply)
    }
}

impl TaskMoveRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_control_request(&self.id, &self.task_id, self.expected_rev)?;
        if self
            .route_id
            .as_deref()
            .is_some_and(|route_id| !valid_text(route_id) || route_id.len() > 256)
        {
            return Err(Error::invalid_field(
                "route_id",
                "nonblank route ID up to 256 bytes",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskControlResponse) -> Result<()> {
        validate_task_control_response(&self.id, &self.task_id, self.expected_rev, reply)
    }
}

/// Owner confirmation that the recorded Task infrastructure failure was repaired.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskInfraFixedRequest {
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
}

impl TaskInfraFixedRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_control_request(&self.id, &self.task_id, self.expected_rev)
    }

    pub fn validate_response(&self, reply: &TaskMutationResponse) -> Result<()> {
        if reply.id != self.id || reply.task_id != self.task_id || reply.rev != self.expected_rev {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

pub const MAX_TASK_REASON_BYTES: usize = 4096;

/// Read the current owner Gate by its Task.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskGateGetRequest {
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskGateGetResponse {
    pub gate: Option<TaskGateView>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskGateState {
    Open,
    Approved,
    Rejected,
    Superseded,
}

#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskGateSubject {
    Claim {
        route_binding: crate::AcceptedRouteBinding,
    },
    ReplaceExecutor {
        prior_attempt_id: String,
        reason: String,
        route_binding: crate::AcceptedRouteBinding,
    },
    Merge {
        step_id: String,
        base: String,
        tree: String,
        candidate: String,
        outgoing: String,
        registration_rev: i64,
    },
    Cleanup {
        step_id: String,
        workspace_id: String,
        archive_ref: String,
        archive_oid: String,
    },
    AcceptReview {
        result: TaskVerdictSubject,
        verdict_id: Option<String>,
    },
    AnalysisVerdict {
        subject: TaskVerdictSubject,
        verdict_id: String,
        verdict: TaskVerdictDecision,
        analyst_attempt_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plan_pending_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        split_plan: Option<TaskPlanBody>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        edit: Option<TaskAnalysisEdit>,
    },
    Dependency {
        edit_id: String,
        definition_digest: String,
        depends: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
pub struct TaskGateView {
    pub id: String,
    pub task_id: String,
    pub rev: i64,
    pub r#gen: i64,
    pub workflow_rev: i64,
    pub policy_rev: i64,
    pub subject: TaskGateSubject,
    pub state: TaskGateState,
}

impl TaskGateGetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.task_id)?;
        if let Some(workspace) = &self.workspace_id {
            crate::validate_command_id(workspace)?;
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskGateGetResponse) -> Result<()> {
        if let Some(gate) = &reply.gate
            && (gate.task_id != self.task_id
                || validate_ulid(&gate.id).is_err()
                || gate.rev < 1
                || gate.r#gen < 0
                || gate.workflow_rev < 0
                || gate.policy_rev < 0
                || !gate.valid_subject()
                || match &gate.subject {
                    TaskGateSubject::Cleanup { workspace_id, .. } => self
                        .workspace_id
                        .as_ref()
                        .is_some_and(|requested| requested != workspace_id),
                    _ => self.workspace_id.is_some(),
                })
        {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

impl TaskGateView {
    fn valid_subject(&self) -> bool {
        let coordinates = (self.task_id.as_str(), self.rev, self.r#gen);
        match &self.subject {
            TaskGateSubject::Claim { route_binding } => valid_gate_route(route_binding),
            TaskGateSubject::ReplaceExecutor {
                prior_attempt_id,
                reason,
                route_binding,
            } => {
                crate::validate_command_id(prior_attempt_id).is_ok()
                    && valid_text(reason)
                    && valid_gate_route(route_binding)
            }
            TaskGateSubject::Merge {
                step_id,
                base,
                tree,
                candidate,
                outgoing,
                registration_rev,
            } => {
                self.r#gen > 0
                    && validate_ulid(step_id).is_ok()
                    && *registration_rev >= 0
                    && [base, tree, candidate, outgoing]
                        .into_iter()
                        .all(|oid| super::is_git_oid(oid))
            }
            TaskGateSubject::Cleanup {
                step_id,
                workspace_id,
                archive_ref,
                archive_oid,
            } => {
                validate_ulid(step_id).is_ok()
                    && crate::validate_command_id(workspace_id).is_ok()
                    && archive_ref.starts_with(&format!("refs/swarm/archive/{}-g", self.task_id))
                    && super::is_git_oid(archive_oid)
            }
            TaskGateSubject::AcceptReview { result, verdict_id } => {
                result.coordinates() == coordinates
                    && !matches!(result, TaskVerdictSubject::Analysis { .. })
                    && verdict_id
                        .as_ref()
                        .is_none_or(|id| validate_ulid(id).is_ok())
            }
            TaskGateSubject::AnalysisVerdict {
                subject,
                verdict_id,
                verdict,
                analyst_attempt_id,
                plan_pending_id,
                split_plan,
                edit,
            } => {
                self.r#gen > 0
                    && subject.coordinates() == coordinates
                    && matches!(subject, TaskVerdictSubject::Analysis { packet_digest, .. } if valid_digest(packet_digest))
                    && validate_ulid(verdict_id).is_ok()
                    && validate_ulid(analyst_attempt_id).is_ok()
                    && plan_pending_id.is_some() == split_plan.is_some()
                    && (split_plan.is_none() || *verdict == TaskVerdictDecision::Split)
                    && (edit.is_none() || *verdict == TaskVerdictDecision::Edit)
                    && plan_pending_id
                        .as_ref()
                        .is_none_or(|id| validate_ulid(id).is_ok())
                    && split_plan
                        .as_ref()
                        .is_none_or(|plan| plan.validate(&self.task_id).is_ok())
            }
            TaskGateSubject::Dependency {
                edit_id,
                definition_digest,
                depends,
            } => {
                edit_id == &self.id
                    && valid_digest(definition_digest)
                    && depends.iter().all(|id| validate_ulid(id).is_ok())
            }
        }
    }
}

fn valid_gate_route(route: &crate::AcceptedRouteBinding) -> bool {
    route.routes_rev >= 0
        && [
            &route.route_id,
            &route.harness,
            &route.model,
            &route.account_id,
            &route.process_profile_id,
            &route.process_profile_rev,
        ]
        .into_iter()
        .all(|value| valid_text(value))
}

/// Approve a current Gate, or reject it with a nonblank reason.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskGateDecisionRequest {
    /// Caller-retained ULID for exact replay.
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
    pub gate_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_TASK_REASON_BYTES), extend("x-maxBytes" = MAX_TASK_REASON_BYTES))]
    pub reject: Option<String>,
}

impl TaskGateDecisionRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.id)?;
        validate_ulid(&self.task_id)?;
        validate_ulid(&self.gate_id)?;
        if self.expected_rev < 1 {
            return Err(Error::invalid_field(
                "expected_rev",
                "positive Task revision",
            ));
        }
        if self
            .reject
            .as_ref()
            .is_some_and(|reason| !valid_text(reason) || reason.len() > MAX_TASK_REASON_BYTES)
        {
            return Err(Error::invalid_field(
                "reject",
                "nonblank rejection reason up to 4096 UTF-8 bytes",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskMutationResponse) -> Result<()> {
        if reply.id != self.id
            || reply.task_id != self.task_id
            || (reply.rev != self.expected_rev
                && (self.reject.is_some() || self.expected_rev.checked_add(1) != Some(reply.rev)))
        {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

/// The role of a Task verdict author.  The daemon derives the author Attempt
/// from the authenticated connection; it is deliberately not caller supplied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskVerdictKind {
    Review,
    Analysis,
}

/// Decisions accepted by the review and stagnation-analysis automata.
#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskVerdictDecision {
    Accept,
    Reject,
    Continue,
    Edit,
    MarkHard,
    Replace,
    RestartClean,
    Split,
    Cancel,
}

/// Immutable, typed identity of the result or analysis packet under review.
/// These fields are compared by Store against the current subject; callers may
/// not identify a subject by a lossy string or by the current Task revision.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskVerdictSubject {
    CodeCandidate {
        task_id: String,
        rev: i64,
        r#gen: i64,
        base: String,
        tree: String,
        commit: String,
    },
    Report {
        task_id: String,
        rev: i64,
        r#gen: i64,
        payload_digest: String,
    },
    NoChange {
        task_id: String,
        rev: i64,
        r#gen: i64,
        base_oid: String,
        tree: String,
        payload_digest: String,
        checkrun_refs: Vec<String>,
        workflow_rev: i64,
    },
    Analysis {
        task_id: String,
        rev: i64,
        r#gen: i64,
        held_reason: String,
        packet_digest: String,
    },
}

impl TaskVerdictSubject {
    pub fn coordinates(&self) -> (&str, i64, i64) {
        match self {
            Self::CodeCandidate {
                task_id,
                rev,
                r#gen,
                ..
            }
            | Self::Report {
                task_id,
                rev,
                r#gen,
                ..
            }
            | Self::NoChange {
                task_id,
                rev,
                r#gen,
                ..
            }
            | Self::Analysis {
                task_id,
                rev,
                r#gen,
                ..
            } => (task_id, *rev, *r#gen),
        }
    }
}

/// Exact finding declared by the reviewer, not inferred from free-form notes.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskReviewFinding {
    pub criterion_id: String,
    pub file: String,
    pub substance: String,
}

/// An analyst can clarify the work, not change permissions or checks.
#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAnalysisEdit {
    pub source_request: String,
    pub goal: String,
    pub criteria: Vec<String>,
}

/// Authenticated reviewer/analyst submission.  `author_attempt_id` is never
/// accepted from the wire: the daemon obtains it from the Attempt principal.
#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskVerdictRequest {
    pub id: String,
    pub kind: TaskVerdictKind,
    pub subject: TaskVerdictSubject,
    pub verdict: TaskVerdictDecision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<String>,
    /// Structured finding for an exact CodeCandidate rejection. Legacy
    /// clients may omit it; omission preserves their original receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finding: Option<TaskReviewFinding>,
    /// Required for an analyst split. Uses the same child array as task.plan.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_split_plan"
    )]
    pub split_plan: Option<TaskPlanBody>,
    /// Required for analysis/edit. The subject fixes expected_rev.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit: Option<TaskAnalysisEdit>,
}

fn deserialize_split_plan<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<TaskPlanBody>, D::Error> {
    TaskPlanBody::deserialize(deserializer).map(Some)
}

impl TaskVerdictRequest {
    pub fn validate(&self) -> Result<()> {
        crate::validate_command_id(&self.id)?;
        let (subject_kind, task_id, rev, r#gen) = match &self.subject {
            TaskVerdictSubject::CodeCandidate {
                task_id,
                rev,
                r#gen,
                base,
                tree,
                commit,
            } => {
                if !valid_text(base) || !valid_text(tree) || !valid_text(commit) {
                    return Err(Error::invalid_field(
                        "subject",
                        "nonblank candidate identity",
                    ));
                }
                (TaskVerdictKind::Review, task_id, *rev, *r#gen)
            }
            TaskVerdictSubject::Report {
                task_id,
                rev,
                r#gen,
                payload_digest,
            } => {
                if !valid_digest(payload_digest) {
                    return Err(Error::invalid_field(
                        "subject.payload_digest",
                        "lowercase SHA-256 digest",
                    ));
                }
                (TaskVerdictKind::Review, task_id, *rev, *r#gen)
            }
            TaskVerdictSubject::NoChange {
                task_id,
                rev,
                r#gen,
                base_oid,
                tree,
                payload_digest,
                checkrun_refs,
                workflow_rev,
            } => {
                if !valid_text(base_oid)
                    || !valid_text(tree)
                    || !valid_digest(payload_digest)
                    || *workflow_rev < 1
                    || checkrun_refs.iter().any(|id| !valid_text(id))
                {
                    return Err(Error::invalid_field(
                        "subject",
                        "valid immutable no-change identity",
                    ));
                }
                (TaskVerdictKind::Review, task_id, *rev, *r#gen)
            }
            TaskVerdictSubject::Analysis {
                task_id,
                rev,
                r#gen,
                held_reason,
                packet_digest,
            } => {
                if !valid_text(held_reason) || !valid_digest(packet_digest) {
                    return Err(Error::invalid_field("subject", "valid analysis identity"));
                }
                (TaskVerdictKind::Analysis, task_id, *rev, *r#gen)
            }
        };
        validate_ulid(task_id)?;
        let allows_zero_generation = matches!(
            &self.subject,
            TaskVerdictSubject::Report { .. } | TaskVerdictSubject::Analysis { .. }
        );
        if rev < 1 || r#gen < 0 || (!allows_zero_generation && r#gen < 1) {
            return Err(Error::invalid_field(
                "subject",
                "positive Task revision and nonnegative or positive generation",
            ));
        }
        if self.kind != subject_kind {
            return Err(Error::invalid_field("kind", "matches the typed subject"));
        }
        let valid_decision = match self.kind {
            TaskVerdictKind::Review => matches!(
                self.verdict,
                TaskVerdictDecision::Accept | TaskVerdictDecision::Reject
            ),
            TaskVerdictKind::Analysis => !matches!(
                self.verdict,
                TaskVerdictDecision::Accept | TaskVerdictDecision::Reject
            ),
        };
        if !valid_decision {
            return Err(Error::invalid_field(
                "verdict",
                "decision is valid for kind",
            ));
        }
        if let Some(finding) = &self.finding {
            if self.verdict != TaskVerdictDecision::Reject
                || !matches!(self.subject, TaskVerdictSubject::CodeCandidate { .. })
            {
                return Err(Error::invalid_field(
                    "finding",
                    "only for a rejected CodeCandidate",
                ));
            }
            if !valid_criterion_id(&finding.criterion_id) {
                return Err(Error::invalid_field(
                    "finding.criterion_id",
                    "valid Task criterion ID",
                ));
            }
            for (field, text) in [
                ("finding.file", &finding.file),
                ("finding.substance", &finding.substance),
            ] {
                if !valid_text(text) || text.len() > MAX_TASK_REASON_BYTES {
                    return Err(Error::invalid_field(field, "bounded nonblank UTF-8 text"));
                }
            }
        }
        if self.edit.is_some() != (self.verdict == TaskVerdictDecision::Edit) {
            return Err(Error::invalid_field(
                "edit",
                "required only for analysis/edit",
            ));
        }
        match (&self.split_plan, self.verdict) {
            (Some(plan), TaskVerdictDecision::Split) => plan.validate(task_id)?,
            (None, TaskVerdictDecision::Split) | (Some(_), _) => {
                return Err(Error::invalid_field(
                    "split_plan",
                    "required only for analysis/split",
                ));
            }
            (None, _) => {}
        }
        for (field, value) in [
            ("note", self.note.as_deref()),
            ("evidence", self.evidence.as_deref()),
        ] {
            if value.is_some_and(|text| !valid_text(text) || text.len() > MAX_TASK_REASON_BYTES) {
                return Err(Error::invalid_field(field, "bounded nonblank UTF-8 text"));
            }
        }
        if self.note.is_none() && self.evidence.is_none() {
            return Err(Error::invalid_field("note", "note or evidence is required"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskManagerStartRequest {
    pub id: String,
    pub task_id: String,
    pub expected_rev: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskManagerStartResponse {
    pub id: String,
    pub task_id: String,
    pub rev: i64,
    pub attempt: Option<crate::TaskAttempt>,
    pub claim_blocker: Option<crate::ClaimBlocker>,
}

impl TaskManagerStartRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_control_request(&self.id, &self.task_id, self.expected_rev)
    }

    pub fn validate_response(&self, reply: &TaskManagerStartResponse) -> Result<()> {
        if reply.id != self.id
            || reply.task_id != self.task_id
            || reply.rev != self.expected_rev
            || reply.attempt.is_some() == reply.claim_blocker.is_some()
            || reply.attempt.as_ref().is_some_and(|attempt| {
                attempt.task != self.task_id
                    || attempt.authorized_rev != self.expected_rev
                    || attempt.role != crate::AttemptRole::Manager
                    || attempt.r#gen < 0
                    || attempt.n < 1
                    || validate_ulid(&attempt.id).is_err()
            })
        {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

pub const MAX_TASK_PLAN_CHILDREN: usize = 10;

#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskPlanChild {
    Retained {
        task_id: String,
        expected_rev: i64,
        /// Supply the revised definition to answer a stopped child. Omit to keep it unchanged.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        definition: Option<TaskDefinition>,
        criteria: Vec<String>,
        #[serde(
            default,
            skip_serializing,
            rename = "allocation",
            deserialize_with = "super::definitions::ignore_retired_field"
        )]
        #[schemars(skip)]
        legacy_allocation: (),
    },
    New {
        definition: TaskDefinition,
        criteria: Vec<String>,
        #[serde(
            default,
            skip_serializing,
            rename = "allocation",
            deserialize_with = "super::definitions::ignore_retired_field"
        )]
        #[schemars(skip)]
        legacy_allocation: (),
    },
}

/// Complete next child set shared by a manager plan and an analyst split.
#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(transparent)]
pub struct TaskPlanBody(pub Vec<TaskPlanChild>);

#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskPlanRequest {
    pub id: String,
    pub task_id: String,
    pub rev: i64,
    pub r#gen: i64,
    pub attempt_id: String,
    pub full_next_child_set: TaskPlanBody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskPlanStatus {
    AcceptedPending,
    AppliedRevision,
    Rejected,
    Superseded,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskPlanResponse {
    pub status: TaskPlanStatus,
    pub plan_pending_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rev: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub child_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl TaskPlanBody {
    fn validate(&self, parent_id: &str) -> Result<()> {
        if !(1..=MAX_TASK_PLAN_CHILDREN).contains(&self.0.len()) {
            return Err(Error::invalid_field(
                "full_next_child_set",
                "one to ten children",
            ));
        }
        let mut retained = BTreeSet::new();
        for child in &self.0 {
            let criteria = match child {
                TaskPlanChild::Retained {
                    task_id,
                    expected_rev,
                    definition,
                    criteria,
                    ..
                } => {
                    validate_ulid(task_id)?;
                    if let Some(definition) = definition {
                        definition.validate()?;
                    }
                    if task_id == parent_id || *expected_rev < 1 || !retained.insert(task_id) {
                        return Err(Error::invalid_field(
                            "full_next_child_set",
                            "unique retained children at positive revisions",
                        ));
                    }
                    criteria
                }
                TaskPlanChild::New {
                    definition,
                    criteria,
                    ..
                } => {
                    definition.validate()?;
                    criteria
                }
            };
            if criteria.is_empty()
                || criteria.len() > MAX_TASK_DEFINITION_ITEMS
                || criteria.iter().collect::<BTreeSet<_>>().len() != criteria.len()
                || criteria.iter().any(|id| !valid_text(id) || id.len() > 64)
            {
                return Err(Error::invalid_field(
                    "criteria",
                    "unique owner criterion IDs",
                ));
            }
        }
        validate_task_plan_size(self)
    }
}

fn validate_task_plan_size(plan: &impl Serialize) -> Result<()> {
    let size = serde_json::to_vec(plan)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task plan encoding failed"))?
        .len();
    if size > MAX_TASK_DEFINITION_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "Task plan exceeds the byte limit",
        ));
    }
    Ok(())
}

impl TaskPlanRequest {
    pub fn validate(&self) -> Result<()> {
        for id in [&self.id, &self.task_id, &self.attempt_id] {
            validate_ulid(id)?;
        }
        if self.rev < 1 || self.r#gen < 0 {
            return Err(Error::invalid_field(
                "scope",
                "Task revision and generation",
            ));
        }
        self.full_next_child_set.validate(&self.task_id)?;
        validate_task_plan_size(self)
    }

    pub fn validate_response(&self, reply: &TaskPlanResponse) -> Result<()> {
        let valid = match reply.status {
            TaskPlanStatus::AcceptedPending => {
                reply.rev.is_none() && reply.child_ids.is_empty() && reply.reason.is_none()
            }
            TaskPlanStatus::AppliedRevision => {
                reply.rev.is_some()
                    && reply.rev == self.rev.checked_add(1)
                    && reply.child_ids.len() == self.full_next_child_set.0.len()
                    && reply.child_ids.iter().collect::<BTreeSet<_>>().len()
                        == reply.child_ids.len()
                    && reply.child_ids.iter().all(|id| validate_ulid(id).is_ok())
                    && reply.reason.is_none()
            }
            TaskPlanStatus::Rejected | TaskPlanStatus::Superseded => {
                reply.rev.is_none()
                    && reply.child_ids.is_empty()
                    && reply.reason.as_ref().is_some_and(|reason| {
                        valid_text(reason) && reason.len() <= MAX_TASK_REASON_BYTES
                    })
            }
        };
        if reply.plan_pending_id != self.id || !valid {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
#[serde(deny_unknown_fields)]
pub enum TaskEditDisposition {
    AppliedRevision,
    AcceptedPending,
    Rejected,
    FollowUpTaskId(String),
    SuppressedByCancel,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
pub struct TaskMutationResponse {
    pub id: String,
    pub task_id: String,
    pub rev: i64,
    pub status: TaskStatus,
    pub held_reason: Option<String>,
    pub plan_ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit_disposition: Option<TaskEditDisposition>,
}

impl TaskCreateRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.id)?;
        self.definition.validate()
    }

    pub fn validate_response(&self, reply: &TaskMutationResponse) -> Result<()> {
        let aggregate = self.definition.mode == TaskMode::Aggregate;
        if reply.id != self.id
            || reply.task_id != self.id
            || reply.rev != 1
            || reply.plan_ready
            || (aggregate
                && (reply.status != TaskStatus::Held
                    || reply.held_reason.as_deref() != Some("children")))
            || (!aggregate && (reply.status != TaskStatus::Ready || reply.held_reason.is_some()))
        {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

impl TaskAdoptRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.id)?;
        self.definition.validate()?;
        self.native.validate()?;
        if self.definition.mode != TaskMode::Direct || !self.definition.depends.is_empty() {
            return Err(Error::invalid_field(
                "definition",
                "a direct Task without dependencies",
            ));
        }
        if !valid_text(&self.route_id)
            || self.route_id.len() > 256
            || self.native.native_ref.len() > 512
            || self.native.native_scope.len() > 512
        {
            return Err(Error::invalid_field(
                "native",
                "bounded route and native identifiers",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskAdoptResponse) -> Result<()> {
        if reply.id != self.id || reply.task_id != self.id {
            return Err(invalid_reply());
        }
        let bound = match reply.state {
            TaskAdoptionState::Pending | TaskAdoptionState::Cancelled => {
                reply.attempt_id.is_none() && reply.start_id.is_none()
            }
            TaskAdoptionState::Admitted | TaskAdoptionState::Refused => {
                reply
                    .attempt_id
                    .as_deref()
                    .is_some_and(|id| validate_ulid(id).is_ok())
                    && reply
                        .start_id
                        .as_deref()
                        .is_some_and(|id| validate_ulid(id).is_ok())
            }
        };
        if !bound {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

impl TaskEditRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_control_request(&self.id, &self.task_id, self.expected_rev)?;
        if let Some(intent) = &self.field_intent {
            intent.fields.validate()?;
            if intent
                .expected_rev
                .is_some_and(|rev| rev != self.expected_rev)
            {
                return Err(Error::invalid_field(
                    "field_intent.expected_rev",
                    "the explicit Task revision reviewed",
                ));
            }
        }
        self.definition.validate()
    }

    pub fn validate_response(&self, reply: &TaskMutationResponse) -> Result<()> {
        if reply.id != self.id || reply.task_id != self.task_id {
            return Err(invalid_reply());
        }
        validate_task_edit_outcome(reply, Some(self.expected_rev), Some(self.definition.mode))
    }
}

fn validate_task_edit_outcome(
    reply: &TaskMutationResponse,
    expected_rev: Option<i64>,
    mode: Option<TaskMode>,
) -> Result<()> {
    let rev_matches = |applied: bool| {
        expected_rev.map_or(reply.rev > 0, |expected| {
            expected.checked_add(i64::from(applied)) == Some(reply.rev)
        })
    };
    match &reply.edit_disposition {
        None | Some(TaskEditDisposition::AppliedRevision) => {
            if !rev_matches(true)
                || !matches!(
                    reply.status,
                    TaskStatus::Ready
                        | TaskStatus::Claimed
                        | TaskStatus::Running
                        | TaskStatus::Held
                )
                || reply.held_reason.is_some() != (reply.status == TaskStatus::Held)
                || reply
                    .held_reason
                    .as_deref()
                    .is_some_and(|reason| !valid_text(reason))
                || (mode == Some(TaskMode::Aggregate) && reply.status != TaskStatus::Held)
                || reply.plan_ready
            {
                return Err(invalid_reply());
            }
        }
        Some(TaskEditDisposition::AcceptedPending) => {
            if !rev_matches(false)
                || !matches!(
                    reply.status,
                    TaskStatus::Ready
                        | TaskStatus::Claimed
                        | TaskStatus::Running
                        | TaskStatus::Integrating
                        | TaskStatus::Held
                )
                || reply
                    .held_reason
                    .as_deref()
                    .is_some_and(|reason| !valid_text(reason))
            {
                return Err(invalid_reply());
            }
        }
        Some(TaskEditDisposition::Rejected) => {
            if !rev_matches(false) {
                return Err(invalid_reply());
            }
        }
        Some(TaskEditDisposition::FollowUpTaskId(child)) => {
            if !rev_matches(false)
                || reply.status != TaskStatus::Done
                || validate_ulid(child).is_err()
            {
                return Err(invalid_reply());
            }
        }
        Some(TaskEditDisposition::SuppressedByCancel) => {
            if !rev_matches(false)
                || !matches!(reply.status, TaskStatus::Done | TaskStatus::Cancelled)
                || reply.held_reason.is_some()
            {
                return Err(invalid_reply());
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskEditGetRequest {
    pub task_id: String,
    pub id: String,
    /// Check the private local-Owner field-intent fingerprint, not just the ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_intent: Option<String>,
}

impl TaskEditGetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.task_id)?;
        validate_ulid(&self.id)?;
        if self.field_intent.as_ref().is_some_and(|hash| {
            hash.len() != 64
                || !hash
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        }) {
            return Err(Error::invalid_field(
                "field_intent",
                "a lowercase SHA-256 fingerprint",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskMutationResponse) -> Result<()> {
        if reply.id != self.id || reply.task_id != self.task_id {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

impl TaskCancelRequest {
    pub fn validate(&self) -> Result<()> {
        validate_task_control_request(&self.id, &self.task_id, self.expected_rev)?;
        if !valid_text(&self.reason) || self.reason.len() > MAX_TASK_REASON_BYTES {
            return Err(Error::invalid_field(
                "reason",
                "nonblank cancellation reason up to 4096 UTF-8 bytes",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskMutationResponse) -> Result<()> {
        if reply.id != self.id || reply.task_id != self.task_id || reply.rev < self.expected_rev {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskListRequest {
    #[serde(default = "default_list_limit")]
    pub limit: usize,
    #[serde(default)]
    pub after: Option<String>,
    /// Limit the page to this registered Project and include Task titles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// List the unfinished Tasks and those finished since this time (ms), with
    /// titles and [`TaskWork`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since_ms: Option<i64>,
}

const fn default_list_limit() -> usize {
    50
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
pub struct TaskSummary {
    pub task_id: String,
    pub project_id: String,
    pub rev: i64,
    pub r#gen: i64,
    pub status: TaskStatus,
    pub held_reason: Option<String>,
    pub kind: TaskKind,
    pub mode: TaskMode,
    pub review: bool,
    pub creation_workflow_rev: i64,
    pub plan_ready: bool,
    pub exported_rev: Option<i64>,
    pub export_blocked_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Included only for a `since_ms` list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<TaskWork>,
}

/// Who works on a Task: its running Attempt, else its newest one.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
pub struct TaskWork {
    /// When the Task last changed; for a finished Task, when it finished.
    pub changed_at_ms: i64,
    pub harness: Option<String>,
    pub model: Option<String>,
    pub role: Option<crate::AttemptRole>,
    /// The Attempt runs now.
    pub running: bool,
    pub started_at_ms: Option<i64>,
    /// The first line of the Attempt's last note or message.
    pub message: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskListResponse {
    pub tasks: Vec<TaskSummary>,
    pub next_after: Option<String>,
}

/// The first nonblank line of `text`, redacted, in at most `max` bytes.
fn first_line(text: &str, max: usize, policy: &crate::SecretPolicy) -> Option<String> {
    let text = policy.payload_text(text);
    let line = text.lines().map(str::trim).find(|line| !line.is_empty())?;
    Some(line[..line.floor_char_boundary(max)].trim_end().to_owned())
}

impl TaskWork {
    pub fn set_message(&mut self, text: &str, policy: &crate::SecretPolicy) {
        self.message = first_line(text, MAX_TASK_MESSAGE_BYTES, policy);
    }
}

impl TaskSummary {
    pub fn set_title(&mut self, goal: &str, policy: &crate::SecretPolicy) {
        // The goal opens with what to do; the reasons follow after it.
        let goal = policy.payload_text(goal);
        let goal = goal.trim_start().lines().next().unwrap_or_default();
        let first = goal.split_once(". ").map_or(goal, |(first, _)| first);
        self.title = first_line(first, MAX_TASK_TITLE_BYTES, policy)
            .map(|title| title.trim_end_matches('.').to_owned());
    }

    fn validate(&self) -> Result<()> {
        if validate_ulid(&self.task_id).is_err()
            || (!self.project_id.is_empty()
                && (!valid_text(&self.project_id) || self.project_id.len() > 256))
            || self.rev < 1
            || self.r#gen < 0
            || self.creation_workflow_rev < 1
            || self
                .exported_rev
                .is_some_and(|rev| rev < 1 || rev > self.rev)
            || self
                .title
                .as_ref()
                .is_some_and(|title| !valid_text(title) || title.len() > MAX_TASK_TITLE_BYTES)
        {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

impl TaskListRequest {
    pub fn validate(&self) -> Result<()> {
        if !(1..=MAX_TASK_LIST_ROWS).contains(&self.limit) {
            return Err(Error::invalid_field(
                "limit",
                "Task list page size from 1 to 100",
            ));
        }
        if let Some(after) = &self.after {
            validate_ulid(after)?;
        }
        if self
            .project_id
            .as_ref()
            .is_some_and(|project| !valid_text(project) || project.len() > 256)
        {
            return Err(Error::invalid_field(
                "project_id",
                "nonblank registered Project ID",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskListResponse) -> Result<()> {
        if reply.tasks.len() > self.limit
            || self
                .project_id
                .as_ref()
                .is_some_and(|project| reply.tasks.iter().any(|task| &task.project_id != project))
            || !reply
                .tasks
                .windows(2)
                .all(|pair| pair[0].task_id < pair[1].task_id)
            || self
                .after
                .as_ref()
                .is_some_and(|after| reply.tasks.first().is_some_and(|row| row.task_id <= *after))
            || reply.next_after.as_ref().is_some_and(|after| {
                reply.tasks.len() != self.limit
                    || reply.tasks.last().is_none_or(|row| row.task_id != *after)
            })
        {
            return Err(invalid_reply());
        }
        reply.tasks.iter().try_for_each(TaskSummary::validate)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskGetRequest {
    pub task_id: String,
    #[serde(default = "default_task_section")]
    pub section: String,
    pub rev: Option<i64>,
    pub content_digest: Option<String>,
    pub offset: Option<usize>,
}

fn default_task_section() -> String {
    "task.md".to_owned()
}

#[derive(Clone, Copy, Debug)]
pub enum TaskPlanSection<'a> {
    Proposals { after: Option<&'a str> },
    Proposal { id: &'a str, after: i64 },
}

/// The plan section pages proposal summaries by ULID and replay receipts by Event sequence.
pub fn task_plan_section(section: &str) -> Option<TaskPlanSection<'_>> {
    if section == "plan" {
        return Some(TaskPlanSection::Proposals { after: None });
    }
    let selector = section.strip_prefix("plan:")?;
    // This is a read selector. Validate the alphabet and keep the stored key's spelling.
    if let Some(after) = selector.strip_prefix("after:") {
        validate_ulid(&after.to_ascii_uppercase()).ok()?;
        return Some(TaskPlanSection::Proposals { after: Some(after) });
    }
    let (id, after) = if let Some((id, after)) = selector.split_once(':') {
        (id, after.parse().ok()?)
    } else {
        (selector, 0)
    };
    validate_ulid(&id.to_ascii_uppercase()).ok()?;
    (after >= 0).then_some(TaskPlanSection::Proposal { id, after })
}

pub fn task_definition_source_index(section: &str) -> Option<usize> {
    let index = section.strip_prefix("source:")?;
    let number: usize = index.parse().ok()?;
    (number < MAX_TASK_DEFINITION_ITEMS && index == number.to_string()).then_some(number)
}

fn valid_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskGetResponse {
    pub task: TaskSummary,
    #[serde(default)]
    pub attempt: Option<crate::TaskAttempt>,
    #[serde(default)]
    pub claim_blocker: Option<crate::ClaimBlocker>,
    /// Included only for the `detail` section.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<TaskDetailState>,
    pub section: String,
    pub content_digest: String,
    pub offset: usize,
    pub text: String,
    pub next_offset: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDetailState {
    /// Executor routing class. Older Tasks omit this field and use default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<TaskClass>,
    #[serde(default)]
    pub usage: super::TaskUsageView,
    #[serde(default)]
    pub history: TaskAttemptHistoryView,
    pub gate: Option<TaskGateView>,
    pub stop: Option<TaskStopView>,
    pub wait: Option<super::OwnerWait>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<TaskDecisionGroup>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit_goal: Option<String>,
    /// What happened on the Task for a person, the oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<TaskStep>,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
pub struct TaskStep {
    pub at_ms: i64,
    pub kind: TaskStepKind,
    pub harness: Option<String>,
    pub model: Option<String>,
    /// The agent's own words: its result, its verdict or what stopped it.
    pub text: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStepKind {
    Submitted,
    ChecksFailed,
    Accepted,
    ChangesAsked,
    Analysed,
    Blocked,
    Approved,
    Stopped,
    Continued,
    Edited,
    Merged,
    Discarded,
}

/// Bounded committed receipts that identify retained Task and Attempt history.
#[derive(Clone, Debug, Default, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAttemptHistoryView {
    pub attempts: Vec<TaskAttemptHistory>,
    pub truncated: bool,
}

impl TaskAttemptHistoryView {
    fn validate(&self, task_id: &str) -> Result<()> {
        if self.attempts.len() > super::MAX_USAGE_ATTEMPTS {
            return Err(invalid_reply());
        }
        let mut attempt_ids = std::collections::BTreeSet::new();
        for attempt in &self.attempts {
            if !valid_text(&attempt.attempt_id)
                || attempt.generation < 0
                || (attempt.role == crate::AttemptRole::Executor && attempt.generation == 0)
                || attempt.authorized_rev < 1
                || !attempt_ids.insert(&attempt.attempt_id)
                || attempt.turns.len() > super::MAX_ATTEMPT_USAGE_TURNS
                || attempt.stop_wips.len() > super::MAX_ATTEMPT_USAGE_TURNS
                || attempt.native_scope.is_some() != attempt.native_ref.is_some()
            {
                return Err(invalid_reply());
            }
            if attempt.source_receipts.len() > super::MAX_ATTEMPT_USAGE_TURNS {
                return Err(invalid_reply());
            }
            let mut source_scopes = std::collections::BTreeSet::new();
            for source in &attempt.source_receipts {
                if source.scope.validate().is_err()
                    || source.scope.task != task_id
                    || source.scope.attempt_id != attempt.attempt_id
                    || source.scope.r#gen != attempt.generation
                    || !source_scopes.insert(&source.scope.op_id)
                {
                    return Err(invalid_reply());
                }
                if source
                    .cursor
                    .as_deref()
                    .is_some_and(|value| !valid_text(value))
                    || source
                        .batch_id
                        .as_deref()
                        .is_some_and(|value| !valid_text(value))
                    || source
                        .digest_hex
                        .as_deref()
                        .is_some_and(|value| !valid_digest(value))
                    || source.first_seq.is_some_and(|value| value < 0)
                    || source.last_seq.is_some_and(|value| value < 0)
                    || source.first_seq.is_some() != source.last_seq.is_some()
                    || source
                        .first_seq
                        .zip(source.last_seq)
                        .is_some_and(|(first, last)| first > last)
                {
                    return Err(invalid_reply());
                }
            }
            let mut turns = std::collections::BTreeSet::new();
            for turn in &attempt.turns {
                if turn.task_rev < 1
                    || turn.event_seq < 0
                    || !valid_text(&turn.runtime_id)
                    || !valid_text(&turn.op_id)
                    || !valid_text(&turn.turn_id)
                    || !valid_text(&turn.source)
                    || !valid_text(&turn.kind)
                    || !turns.insert((turn.task_rev, &turn.runtime_id, &turn.op_id, &turn.turn_id))
                {
                    return Err(invalid_reply());
                }
            }
            let mut stops = std::collections::BTreeSet::new();
            for stop in &attempt.stop_wips {
                if stop.scope.validate().is_err()
                    || stop.scope.task != task_id
                    || stop.scope.attempt_id != attempt.attempt_id
                    || stop.scope.r#gen != attempt.generation
                    || stop.scope.rev < 1
                    || stop.settled_at_ms < 0
                    || !super::is_git_oid(&stop.parent_oid)
                    || !super::is_git_oid(&stop.commit_oid)
                    || stop.parent_oid == stop.commit_oid
                    || stop.reference != format!("refs/swarm/wip/{}", stop.commit_oid)
                    || !stops.insert(&stop.scope.op_id)
                {
                    return Err(invalid_reply());
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAttemptHistory {
    pub attempt_id: String,
    pub generation: i64,
    pub authorized_rev: i64,
    pub role: crate::AttemptRole,
    pub status: crate::AttemptStatus,
    pub native_scope: Option<String>,
    pub native_ref: Option<String>,
    pub source_receipts: Vec<TaskRuntimeSourceReceipt>,
    pub source_receipts_truncated: bool,
    pub turns: Vec<TaskTurnReceipt>,
    pub turns_truncated: bool,
    pub stop_wips: Vec<TaskStopWipReceipt>,
    pub stop_wips_truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRuntimeSourceReceipt {
    pub scope: crate::CommandScope,
    pub cursor: Option<String>,
    pub batch_id: Option<String>,
    pub digest_hex: Option<String>,
    pub first_seq: Option<i64>,
    pub last_seq: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskTurnReceipt {
    pub task_rev: i64,
    pub runtime_id: String,
    pub op_id: String,
    pub turn_id: String,
    pub event_seq: i64,
    pub source: String,
    pub kind: String,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskStopWipReceipt {
    pub scope: crate::CommandScope,
    pub status: TaskStopStatus,
    pub proof_kind: TaskStopProofKind,
    pub settled_at_ms: i64,
    pub parent_oid: String,
    pub commit_oid: String,
    pub reference: String,
    /// Older stop records include this range in the desktop history.
    #[serde(default, skip_serializing_if = "TaskWipScanHistory::is_empty")]
    pub scan: TaskWipScanHistory,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
pub struct TaskWipScanHistory {
    pub base: String,
    pub tree: String,
    pub tip: String,
    pub command_digest: String,
    pub environment_digest: String,
    pub rules_digest: String,
}

impl TaskWipScanHistory {
    fn is_empty(&self) -> bool {
        self.tip.is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStopProofKind {
    ProcessExited,
    ConfirmedAbsent,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDecisionGroup {
    pub item: super::OwnerInboxItemRef,
    pub choices: Vec<super::OwnerAction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStopStatus {
    Planned,
    Sending,
    Unknown,
    Applied,
    Refused,
    ConfirmedAbsent,
    Superseded,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskStopView {
    pub scope: crate::CommandScope,
    pub status: TaskStopStatus,
    pub reason: Option<String>,
    pub proof_at_ms: Option<i64>,
}

/// Provenance for a report result.
///
/// Direct reports retain the complete command scope and therefore preserve
/// the historical JSON shape. Aggregate reports have no executor Attempt;
/// their immutable scope is the parent Task revision and generation only.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(untagged)]
pub enum TaskReportScope {
    Attempt(crate::CommandScope),
    Aggregate { task: String, rev: i64, r#gen: i64 },
}

impl TaskReportScope {
    pub fn task(&self) -> &str {
        match self {
            Self::Attempt(scope) => &scope.task,
            Self::Aggregate { task, .. } => task,
        }
    }

    pub fn rev(&self) -> i64 {
        match self {
            Self::Attempt(scope) => scope.rev,
            Self::Aggregate { rev, .. } => *rev,
        }
    }

    pub fn r#gen(&self) -> i64 {
        match self {
            Self::Attempt(scope) => scope.r#gen,
            Self::Aggregate { r#gen, .. } => *r#gen,
        }
    }

    pub fn attempt(&self) -> Option<&crate::CommandScope> {
        match self {
            Self::Attempt(scope) => Some(scope),
            Self::Aggregate { .. } => None,
        }
    }
}

/// The verified result and its original submission fence.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskResult {
    Change {
        scope: crate::CommandScope,
        base: String,
        tree: String,
        commit: String,
        workflow_rev: i64,
        /// The full required set. An empty list is distinct from legacy evidence.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        check_run_ids: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        check_run_id: Option<String>,
    },
    NoChange {
        scope: crate::CommandScope,
        base_oid: String,
        tree: String,
        explanation: String,
        payload_digest: String,
        workflow_rev: i64,
        check_run_ids: Option<Vec<String>>,
    },
    Report {
        scope: TaskReportScope,
        artifact: String,
        payload_digest: String,
    },
}

impl TaskGetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.task_id)?;
        if !(matches!(
            self.section.as_str(),
            "task.md"
                | "detail"
                | "definition"
                | "request"
                | "goal"
                | "criteria"
                | "scope"
                | "constraints"
                | "checks"
                | "result"
                | "sources"
        ) || self.section == "report" && self.rev.is_some() && self.content_digest.is_some()
            || task_plan_section(&self.section).is_some()
            || task_definition_source_index(&self.section).is_some() && self.rev.is_some())
            || self.rev.is_some_and(|rev| rev < 1)
            || self
                .content_digest
                .as_deref()
                .is_some_and(|digest| !valid_digest(digest))
            || self.offset.is_some_and(|offset| {
                offset > crate::limits::MAX_FRAME_BYTES
                    || offset > 0 && (self.rev.is_none() || self.content_digest.is_none())
            })
        {
            return Err(Error::invalid_field(
                "params",
                "Task section and revision-bound UTF-8 page",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &TaskGetResponse) -> Result<()> {
        reply.task.validate()?;
        if (self.section == "detail") != reply.detail.is_some() {
            return Err(invalid_reply());
        }
        if let Some(detail) = &reply.detail {
            detail.history.validate(&self.task_id)?;
            TaskGateGetRequest {
                task_id: self.task_id.clone(),
                workspace_id: None,
            }
            .validate_response(&TaskGateGetResponse {
                gate: detail.gate.clone(),
            })?;
            if detail.gate.as_ref().is_some_and(|gate| {
                gate.rev != reply.task.rev
                    || gate.r#gen != reply.task.r#gen
                    || matches!(gate.subject, TaskGateSubject::Cleanup { .. })
            }) || detail.stop.as_ref().is_some_and(|stop| {
                stop.scope.validate().is_err()
                    || stop.scope.task != self.task_id
                    || stop.scope.rev > reply.task.rev
                    || reply.attempt.as_ref().map_or(
                        stop.scope.r#gen != reply.task.r#gen,
                        |attempt| {
                            stop.scope.attempt_id != attempt.id || stop.scope.r#gen != attempt.r#gen
                        },
                    )
            }) {
                return Err(invalid_reply());
            }
        }
        if reply.task.task_id != self.task_id
            || reply
                .attempt
                .as_ref()
                .is_some_and(|attempt| attempt.task != self.task_id)
            || reply.section != self.section
            || self.rev.is_some_and(|rev| rev != reply.task.rev)
            || self
                .content_digest
                .as_ref()
                .is_some_and(|digest| digest != &reply.content_digest)
            || !valid_digest(&reply.content_digest)
            || reply.offset != self.offset.unwrap_or(0)
            || reply.text.len() > TASK_RECORD_TEXT_PAGE_BYTES
            || reply.next_offset.is_some_and(|next| {
                reply.offset.checked_add(reply.text.len()) != Some(next) || next <= reply.offset
            })
        {
            return Err(invalid_reply());
        }
        Ok(())
    }
}

fn invalid_reply() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "Task response does not match the request",
    )
}

#[test]
fn review_finding_is_optional_and_only_valid_for_code_rejection() {
    let legacy = serde_json::json!({
        "id": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "kind": "review",
        "subject": {
            "kind": "code_candidate", "task_id": "01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "rev": 1, "gen": 1, "base": "base", "tree": "tree", "commit": "commit"
        },
        "verdict": "reject", "note": "Finding"
    });
    let mut request: TaskVerdictRequest = serde_json::from_value(legacy.clone()).unwrap();
    request.validate().unwrap();
    assert_eq!(serde_json::to_value(&request).unwrap(), legacy);
    request.finding = Some(TaskReviewFinding {
        criterion_id: "C1".to_owned(),
        file: "src/lib.rs".to_owned(),
        substance: "Result is dropped".to_owned(),
    });
    request.validate().unwrap();
    request.verdict = TaskVerdictDecision::Accept;
    assert!(request.validate().is_err());
    request.verdict = TaskVerdictDecision::Reject;
    request.finding.as_mut().unwrap().substance.clear();
    assert!(request.validate().is_err());
}

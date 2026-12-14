//! Pure execution-scope, Task Attempt, and claim/start lifecycle types.
//!
//! Store owns persistence and admission facts; this module owns deterministic
//! validation and transitions only.

use crate::api::TaskStatus;
use crate::{AcceptedRouteBinding, Error, ErrorCode, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod result;
pub use result::{TaskBlocker, TaskResultTransition};

pub const TASK_REMOTE_INPUT_WAIT: &str = "blocked:owner";

#[derive(Clone, Debug, PartialEq, Eq, Hash, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExecutionScope {
    AgentGeneration {
        agent_id: String,
        generation: i64,
    },
    TaskAttempt {
        task_id: String,
        r#gen: i64,
        attempt_id: String,
    },
}

impl ExecutionScope {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::AgentGeneration {
                agent_id,
                generation,
            } if !agent_id.trim().is_empty() && *generation >= 0 => Ok(()),
            Self::TaskAttempt {
                task_id,
                r#gen,
                attempt_id,
            } if !task_id.trim().is_empty() && !attempt_id.trim().is_empty() && *r#gen >= 0 => {
                Ok(())
            }
            _ => Err(Error::new(ErrorCode::Invalid, "invalid execution scope")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandScope {
    pub op_id: String,
    pub task: String,
    pub rev: i64,
    pub r#gen: i64,
    pub attempt_id: String,
}

impl CommandScope {
    pub fn validate(&self) -> Result<()> {
        for id in [&self.op_id, &self.task, &self.attempt_id] {
            crate::validate_command_id(id)?;
            if id.trim() != id || id.chars().any(char::is_control) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "invalid Task command identity",
                ));
            }
        }
        if self.rev <= 0 || self.r#gen < 0 {
            return Err(Error::new(ErrorCode::Invalid, "invalid Task command scope"));
        }
        Ok(())
    }

    pub fn execution_scope(&self) -> ExecutionScope {
        ExecutionScope::TaskAttempt {
            task_id: self.task.clone(),
            r#gen: self.r#gen,
            attempt_id: self.attempt_id.clone(),
        }
    }

    pub fn workspace_branch(&self, role: AttemptRole) -> String {
        if role == AttemptRole::Executor {
            format!("swarm/{}-g{}", self.task, self.r#gen)
        } else {
            format!("swarm/{}-g{}-{}", self.task, self.r#gen, self.attempt_id)
        }
    }

    pub fn validate_for(&self, attempt: &TaskAttempt) -> Result<()> {
        self.validate_owner(attempt)?;
        if self.rev != attempt.authorized_rev {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task command scope does not match its Attempt",
            ));
        }
        Ok(())
    }

    /// Validate the immutable Attempt owner identity without requiring the
    /// scope's frozen revision to still be current.
    pub fn validate_owner(&self, attempt: &TaskAttempt) -> Result<()> {
        self.validate()?;
        if self.task != attempt.task
            || self.r#gen != attempt.r#gen
            || self.attempt_id != attempt.id
            || (self.r#gen == 0 && attempt.role == AttemptRole::Executor)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task command scope does not match its Attempt",
            ));
        }
        Ok(())
    }
}

/// Business input from the authenticated Attempt. The caller retains the
/// operation ID for replay and reports the revision of the definition it last
/// acknowledged. Omitted revisions remain valid for pre-edit Attempts and
/// historical receipts; the Store requires an explicit revision after an edit.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskFactRequest {
    pub id: String,
    pub text: Option<String>,
    /// Task revision used for the acknowledged executor input, when available.
    /// Absence is preserved in serialization for compatibility with old digests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1))]
    pub rev: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_change: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
pub struct TaskFactReceipt {
    pub scope: CommandScope,
    pub seq: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskFactKind {
    Done,
    Note,
    Blocked,
}

impl TaskFactKind {
    pub const fn method(self) -> &'static str {
        match self {
            Self::Done => "task.done",
            Self::Note => "task.note",
            Self::Blocked => "task.blocked",
        }
    }

    pub const fn event(self) -> &'static str {
        match self {
            Self::Done => "task.done_submitted",
            Self::Note => "task.note_submitted",
            Self::Blocked => "task.blocked_submitted",
        }
    }
}

impl TaskFactRequest {
    pub fn validate(&self, kind: TaskFactKind) -> Result<()> {
        crate::validate_command_id(&self.id)?;
        if self.rev.is_some_and(|revision| revision <= 0) {
            return Err(Error::invalid_field("rev", "positive Task revision"));
        }
        if self.no_change && kind != TaskFactKind::Done {
            return Err(Error::invalid_field("no_change", "task.done only"));
        }
        if self
            .text
            .as_deref()
            .is_none_or(|text| text.trim().is_empty())
            && (kind != TaskFactKind::Done || self.no_change)
        {
            return Err(Error::invalid_field("text", "nonblank Task submission"));
        }
        if self
            .text
            .as_deref()
            .is_some_and(|text| text.len() > crate::limits::MAX_TEXT_BYTES || text.contains('\0'))
        {
            return Err(Error::invalid_field("text", "bounded Task submission"));
        }
        Ok(())
    }
}

/// One native Stop execution, as the Swarm hook command received it. The
/// command mints `id` once per hook process and reuses it for every retry of
/// this call; the authenticated Attempt supplies the Runtime and scope.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskStopCallbackRequest {
    pub id: String,
    pub session_id: String,
    pub turn_id: String,
    /// Unix milliseconds by which the native reply must be applied.
    pub deadline_ms: i64,
    /// The Runtime's Stop hook secret. The Attempt credential alone also
    /// reaches agent tools, so it cannot prove a native Stop execution.
    pub stop_secret: String,
}

/// The Runtime's Stop hook secret is a lowercase hex HMAC-SHA256.
pub fn is_task_stop_secret(value: &str) -> bool {
    crate::is_lowercase_hex(value, 64)
}

impl TaskStopCallbackRequest {
    pub fn validate(&self) -> Result<()> {
        crate::validate_command_id(&self.id)?;
        if !is_task_stop_secret(&self.stop_secret) {
            return Err(Error::invalid_field(
                "stop_secret",
                "Runtime Stop hook secret",
            ));
        }
        for (field, value) in [("session_id", &self.session_id), ("turn_id", &self.turn_id)] {
            if value.trim().is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
                return Err(Error::invalid_field(field, "bounded native identity"));
            }
        }
        if self.deadline_ms <= 0 {
            return Err(Error::invalid_field(
                "deadline_ms",
                "positive Unix milliseconds",
            ));
        }
        Ok(())
    }
}

/// The native reply for one Stop execution. `Continue` is also the reply for
/// a late, stale or unavailable decision.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TaskStopCallbackResponse {
    Continue,
    Block {
        check_run_id: String,
        reason: String,
    },
}

/// A native batch from an owned Task runtime. Transport custody supplies the
/// runtime identity. The submitted scope is the frozen revision of the turn.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSourceBatch {
    pub scope: CommandScope,
    pub batch_id: String,
    pub events: Vec<crate::NativeEvent>,
    pub cursor: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptRole {
    Executor,
    Reviewer,
    Analyst,
    Manager,
}

impl AttemptRole {
    pub fn matches_task(self, status: TaskStatus, held_reason: Option<&str>) -> bool {
        match self {
            Self::Executor => matches!(status, TaskStatus::Claimed | TaskStatus::Running),
            Self::Reviewer => status == TaskStatus::Review,
            Self::Analyst => status == TaskStatus::Held && held_reason == Some("analysis"),
            Self::Manager => status == TaskStatus::Held && held_reason == Some("children"),
        }
    }
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, JsonSchema, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RouteIndependence {
    OtherFamily,
    OtherModel,
    SameModel,
}

impl RouteIndependence {
    pub fn compare(
        author_model: &str,
        author_family: Option<&str>,
        model: &str,
        family: &str,
    ) -> Self {
        if author_model == model {
            Self::SameModel
        } else if author_family.is_some_and(|author| author != family) {
            Self::OtherFamily
        } else {
            Self::OtherModel
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalysisSubject {
    pub task_id: String,
    pub rev: i64,
    pub r#gen: i64,
    pub held_reason: String,
    pub packet_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskTurnSnapshot {
    pub fingerprint: String,
    pub check_key: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDetectorCounters {
    #[serde(default)]
    pub cant: u32,
    pub no_progress_turns: u32,
    pub no_progress: u32,
    pub stop_blocks: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskDetectorAction {
    Steer,
    Analysis,
}

impl TaskDetectorCounters {
    pub fn observe_stop_progress(
        &mut self,
        previous: Option<&TaskTurnSnapshot>,
        current: &TaskTurnSnapshot,
    ) {
        if previous.is_some_and(|previous| {
            previous.fingerprint != current.fingerprint && previous.check_key != current.check_key
        }) {
            self.stop_blocks = 0;
        }
    }

    pub fn commit_stop_block(&mut self) -> bool {
        if self.stop_blocks >= 3 {
            return false;
        }
        self.stop_blocks += 1;
        true
    }

    pub fn observe_turn(
        &mut self,
        previous: Option<&TaskTurnSnapshot>,
        snapshot: Option<&TaskTurnSnapshot>,
        accepted_result: bool,
    ) -> Option<TaskDetectorAction> {
        if accepted_result {
            self.cant = 0;
            self.no_progress_turns = 0;
            self.no_progress = 0;
        }
        let (previous, snapshot) = previous.zip(snapshot)?;
        if previous != snapshot {
            self.cant = 0;
            self.no_progress_turns = 0;
            self.no_progress = 0;
            return None;
        }
        if accepted_result {
            return None;
        }
        self.no_progress_turns = self.no_progress_turns.saturating_add(1);
        match (self.no_progress_turns, self.no_progress) {
            (15, 0) => {
                self.no_progress = 1;
                Some(TaskDetectorAction::Steer)
            }
            (16.., 1) => {
                self.no_progress = 2;
                Some(TaskDetectorAction::Analysis)
            }
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    Starting,
    Running,
    Stopping,
    Stopped,
    Lost,
    Parked,
}

/// Evidence about native work is independent of the first business turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeWorkEvidence {
    NotObserved,
    ConfirmedAbsent,
    Observed,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAttempt {
    pub id: String,
    pub task: String,
    pub role: AttemptRole,
    /// Executor ordinals equal Task generation. Auxiliary roles have their own ordinal.
    pub n: i64,
    pub r#gen: i64,
    pub authorized_rev: i64,
    pub route_binding: AcceptedRouteBinding,
    pub deadline_ms: i64,
    pub status: AttemptStatus,
    pub native_work: NativeWorkEvidence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub independence: Option<RouteIndependence>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimBlockerReason {
    Definition,
    RouteQualification,
    PriorCustody,
    Dependencies,
    /// Retained for readback of earlier claim receipts.
    Scope,
    Capacity,
    Hold,
    #[serde(alias = "queue_pressure")]
    DiskReserve,
}

/// A stable blocker projection; notices compare reason and blocking IDs.
#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimBlocker {
    pub reason: ClaimBlockerReason,
    pub blocking_ids: Vec<String>,
    pub retry_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimFacts {
    pub task_id: String,
    pub expected_rev: i64,
    pub next_gen: i64,
    pub attempt_id: String,
    pub op_id: String,
    pub now_ms: i64,
    pub claim_deadline_ms: i64,
    pub route_binding: Option<AcceptedRouteBinding>,
    /// Exact prior writer whose replacement custody was proven by Store admission.
    pub released_prior_attempt_id: Option<String>,
    pub blockers: Vec<ClaimBlocker>,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskExecutionState {
    pub task_id: String,
    pub status: TaskStatus,
    pub rev: i64,
    pub r#gen: i64,
    pub launch_failures: u32,
    #[serde(default)]
    pub launch_infra_trial: bool,
    #[serde(default)]
    pub false_done: u32,
    pub held_reason: Option<String>,
    pub current_attempt: Option<TaskAttempt>,
    pub pending_cancel: bool,
}

impl TaskExecutionState {
    /// Legacy failures allow Owner controls without enabling configuration retries.
    pub fn terminal_publication_hold(reason: &str) -> bool {
        Self::publication_verdict(reason)
            || matches!(
                reason,
                "integration_unexpected"
                    | "integration_failed"
                    | "integration_forge_failed"
                    | "integration_ci_deadline"
            )
    }

    /// Configuration verdicts wait for a change to their publication inputs.
    /// Unknown effects keep their exclusive reconciliation path.
    pub fn publication_verdict(reason: &str) -> bool {
        matches!(
            reason,
            "integration_preflight"
                | "integration_target_configuration"
                | "integration_ci_configuration"
                | "integration_ci_hardened"
                | "integration_forge_conflict"
                | "integration_hardened_target"
                | "integration_hardened_forge_steps"
                | "integration_hardened_credential"
                | "integration_hardened_scope"
                | "integration_hardened_os"
                | "integration_hardened_network"
                | "integration_hardened_merge"
                | "integration_hardened_visibility"
                | "integration_hardened_bypass"
                | "integration_hardened_policy"
        )
    }

    pub fn accepts_remote_result(&self) -> bool {
        (self.status == TaskStatus::Running
            || self.status == TaskStatus::Held
                && self.held_reason.as_deref() == Some("infra:cloud_import"))
            && !self.pending_cancel
            && self.current_attempt.as_ref().is_some_and(|attempt| {
                attempt.role == AttemptRole::Executor
                    && attempt.status == AttemptStatus::Stopped
                    && attempt.native_work == NativeWorkEvidence::Observed
            })
    }

    pub fn executor_blocked(&self) -> bool {
        self.status == TaskStatus::Held
            && self
                .held_reason
                .as_deref()
                .is_some_and(TaskBlocker::is_hold)
    }

    pub fn held_edit_can_resume(&self, legacy_scope_repaired: bool) -> bool {
        self.status == TaskStatus::Held
            && (self.executor_blocked()
                || matches!(
                    self.held_reason.as_deref(),
                    Some(
                        "analysis"
                            | "gate"
                            | "gate:accept_review"
                            | "gate:merge"
                            | "gate:replace_executor"
                            | "gate:analysis_verdict"
                    )
                )
                || (self.held_reason.as_deref() == Some("infra") && legacy_scope_repaired))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskRouteWait {
    Missing,
    Qualification,
}

impl TaskRouteWait {
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Missing => "blocked:route_missing",
            Self::Qualification => "blocked:route_qualification",
        }
    }

    pub fn from_reason(reason: &str) -> Option<Self> {
        [Self::Missing, Self::Qualification]
            .into_iter()
            .find(|wait| wait.reason() == reason)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskExecutionEvent {
    Claim(ClaimFacts),
    InfraFixed {
        previous: TaskStatus,
        resume: Option<(CommandScope, TaskCheckContinuation)>,
    },
    InfraAuxFixed {
        aux_restarts: u32,
    },
    IntegrationStarted,
    PublicationRecheck {
        author: TaskAttempt,
    },
    PublicationInputsChanged,
    PublicationBlocked {
        reason: String,
    },
    IntegrationChecksRecovered,
    IntegrationChecksRejected {
        resume: Option<(TaskAttempt, TaskCheckContinuation)>,
    },
    MergeGateRejected {
        resume: Option<(TaskAttempt, TaskCheckContinuation)>,
    },
    ReviewGateApproved {
        code_candidate: bool,
    },
    ReviewGateRejected {
        aggregate: bool,
        resume: Option<(TaskAttempt, TaskCheckContinuation)>,
    },
    IntegrationSettled {
        outcome: IntegrationTaskOutcome,
    },
    AssignRole {
        attempt: TaskAttempt,
        start_op_id: String,
    },
    ResultSubmitted {
        scope: CommandScope,
        result: TaskResultTransition,
        park_op_id: String,
    },
    RemoteInputWait {
        scope: CommandScope,
        waiting: bool,
    },
    /// A remote provider has reached a terminal state and its spent Attempt is closed.
    RemoteTerminal {
        scope: CommandScope,
    },
    RemoteTerminalFailure {
        scope: CommandScope,
    },
    RemoteOrphaned {
        scope: CommandScope,
        native_work: NativeWorkEvidence,
    },
    /// Admit a pinned change from a settled remote executor without reopening its Attempt.
    RemoteResultSubmitted {
        scope: CommandScope,
    },
    RemoteResultUnavailable {
        scope: CommandScope,
        secret_found: bool,
    },
    ResultParked {
        scope: CommandScope,
    },
    ChecksSettled {
        scope: CommandScope,
        outcome: TaskCheckTransition,
        continuation: Option<TaskCheckContinuation>,
    },
    SecretScanRecovered {
        scope: CommandScope,
    },
    ContinueFalseDone {
        scope: CommandScope,
        continuation: Option<TaskCheckContinuation>,
    },
    /// The one report request ended unanswered or was proven undeliverable.
    ReportMissing {
        scope: CommandScope,
        stop_op_id: String,
        review_exhausted: bool,
    },
    Edit {
        expected_rev: i64,
        unmet_dependency: Option<String>,
        runtime: Option<TaskEditRuntime>,
    },
    LaunchApplied {
        scope: CommandScope,
        native_work: NativeWorkEvidence,
        now_ms: i64,
        stop_op_id: String,
    },
    ResumeApplied {
        scope: CommandScope,
    },
    ProviderHold {
        scope: CommandScope,
        stop_op_id: String,
    },
    ProviderContinue {
        scope: CommandScope,
        trial: bool,
    },
    ProviderTrialRefused {
        scope: CommandScope,
    },
    RetainedRouteBlocked {
        scope: CommandScope,
        wait: TaskRouteWait,
    },
    RetainedRouteRechecked {
        scope: CommandScope,
        provider_held: bool,
    },
    EnterAnalysis {
        scope: CommandScope,
        stop_op_id: String,
    },
    AnalysisVerdictAccepted {
        scope: CommandScope,
        stop_op_id: String,
        gate: Option<String>,
    },
    ReviewVerdictAccepted {
        scope: CommandScope,
        stop_op_id: String,
        approved: bool,
        owner_gate: bool,
        code_candidate: bool,
    },
    ReviewRejectionResolved {
        scope: CommandScope,
        has_children: bool,
        escalate: bool,
        resume: Option<(TaskAttempt, TaskCheckContinuation)>,
    },
    ReviewExpired {
        scope: CommandScope,
        stop_op_id: String,
        exhausted: bool,
        #[serde(default)]
        runtime_exited: bool,
    },
    AnalystExpired {
        scope: CommandScope,
        stop_op_id: String,
    },
    /// Mark an aggregate's non-empty child results ready for independent review.
    ///
    /// The Store proves the child evidence before applying this event.  The
    /// reducer only performs the state transition: manager custody has already
    /// been drained, so this event emits no stop/start intent and admits no
    /// Attempt of its own.
    AggregateChildrenDone,
    /// Reject an aggregate report and retain the reviewer stop for custody
    /// settlement.  The Store chooses `analysis` only after the bounded
    /// rejection counter crosses its threshold.
    AggregateReviewRejected {
        scope: CommandScope,
        stop_op_id: String,
        analysis: bool,
    },
    /// Finish aggregate analysis after the analyst has stopped.  Aggregate
    /// analysis never resumes a parent executor; the controller returns to
    /// child planning and lets the manager consume the bounded findings.
    AggregateAnalysisResolved {
        scope: CommandScope,
    },
    AnalysisResolved {
        scope: CommandScope,
        cancelled: bool,
        #[serde(default)]
        aggregate: bool,
        resume: Option<(TaskAttempt, TaskCheckContinuation)>,
    },
    InitialRouteRefused {
        scope: CommandScope,
        adoption_wait: Option<TaskRouteWait>,
    },
    LaunchRefused {
        scope: CommandScope,
        route_failure: bool,
        #[serde(default)]
        permanent: bool,
        #[serde(default)]
        auth_required: bool,
        native_work: NativeWorkEvidence,
        stop_op_id: String,
        #[serde(default)]
        auxiliary_exhausted: bool,
        /// An unsent executor start lost its approved admission basis.
        #[serde(default)]
        gate_superseded: Option<ExecutorGateRevocation>,
    },
    ClaimTtl {
        scope: CommandScope,
        stop_op_id: String,
    },
    ManagerPlan {
        scope: CommandScope,
        stop_op_id: String,
    },
    ManagerFinished {
        scope: CommandScope,
        stop_op_id: String,
    },
    Cancel {
        expected_rev: i64,
        stop_op_id: String,
    },
    OwnerStop {
        expected_rev: i64,
        stop_op_id: String,
    },
    OwnerResume {
        expected_rev: i64,
        target: TaskStatus,
        held_reason: Option<String>,
        resume: Option<(CommandScope, TaskCheckContinuation)>,
    },
    StopConfirmed {
        scope: CommandScope,
        native_work: NativeWorkEvidence,
        now_ms: i64,
        retry_start_op_id: Option<String>,
    },
    StopTimeout {
        scope: CommandScope,
    },
    Recover {
        scope: CommandScope,
        now_ms: i64,
        evidence: RecoveryEvidence,
        stop_op_id: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntegrationTaskOutcome {
    Rebased { review: bool },
    ReconciledStep,
    Rejected,
    Published,
    LeaseLost,
    Unknown,
    NotSent,
    RetryExhausted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskCheckTransition {
    GreenQueue,
    GreenReview,
    Red,
    InfraRework,
    Error,
    SecretFound,
    SecretScannerUnavailable,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskCheckContinuation {
    pub op_id: String,
    pub text: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryEvidence {
    Found,
    ConfirmedAbsent,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskEditRuntime {
    ReplacePlanned {
        op_id: String,
    },
    AwaitStart,
    Existing {
        op_id: String,
    },
    Held {
        aggregate: bool,
        legacy_scope_repaired: bool,
        resume: Option<Box<(TaskAttempt, TaskCheckContinuation)>>,
        stop_op_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskExecutionIntent {
    Start { scope: CommandScope },
    Continue { scope: CommandScope, text: String },
    RevisionChanged { scope: CommandScope },
    Stop { scope: CommandScope, reason: String },
    Readback { scope: CommandScope },
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskExecutionFact {
    Claimed {
        scope: CommandScope,
    },
    ClaimRefused {
        blockers: Vec<ClaimBlocker>,
    },
    LaunchApplied {
        scope: CommandScope,
    },
    Resumed {
        scope: CommandScope,
    },
    ProviderHeld {
        scope: CommandScope,
    },
    ProviderContinued {
        scope: CommandScope,
        trial: bool,
    },
    RetainedRouteBlocked {
        scope: CommandScope,
        wait: TaskRouteWait,
    },
    RetainedRouteContinued {
        scope: CommandScope,
    },
    LaunchFailed {
        scope: CommandScope,
        class: TaskLaunchFailureClass,
    },
    Cancelled {
        task_id: String,
    },
    StopConfirmed {
        scope: CommandScope,
    },
    StopUnknown {
        scope: CommandScope,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskLaunchFailureClass {
    #[serde(alias = "authentication")]
    Route,
    LocalRoute,
    Other,
    GateSuperseded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutorGateRevocation {
    Claim,
    Replacement,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskExecutionTransition {
    pub state: TaskExecutionState,
    pub intents: Vec<TaskExecutionIntent>,
    pub facts: Vec<TaskExecutionFact>,
}

#[derive(Clone, Copy)]
struct Rule<S: 'static> {
    from: &'static [S],
    event: &'static str,
    guard: &'static str,
    to: Option<S>,
    hold: Option<&'static str>,
}

impl<S: Copy + PartialEq> Rule<S> {
    fn applies(self, status: S) -> bool {
        self.from.contains(&status)
    }

    fn apply(self, status: &mut S) -> Result<()> {
        if !self.applies(*status) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!(
                    "{} is not allowed in the current lifecycle state",
                    self.event
                ),
            ));
        }
        *status = self.to.unwrap_or(*status);
        Ok(())
    }
}

impl Rule<TaskStatus> {
    fn apply_task(self, state: &mut TaskExecutionState) -> Result<()> {
        self.apply(&mut state.status)?;
        if let Some(reason) = self.hold {
            state.held_reason = Some(reason.to_owned());
        }
        Ok(())
    }
}

// The same typed rows select lifecycle branches in admission and supply the export.
// None is an accepted transition whose destination is its source state.
macro_rules! lifecycle_rules {
    ($table:ident: $status:ident {
        $($name:ident: [$($from:ident),+] $event:literal [$guard:literal] => $to:expr $(, $hold:expr)?;)+
    }) => {
        $(
            const $name: Rule<$status> = Rule {
                from: &[$($status::$from),+],
                event: $event,
                guard: $guard,
                to: $to,
                hold: lifecycle_rules!(@hold $($hold)?),
            };
        )+
        const $table: &[Rule<$status>] = &[$($name),+];
    };
    (@hold $hold:expr) => { Some($hold) };
    (@hold) => { None };
}

lifecycle_rules! {
    TASK_RULES: TaskStatus {
        CLAIM: [Ready] "claim" ["admitted"] => Some(TaskStatus::Claimed);
        EDIT_READY: [Ready] "edit" ["ready_edit"] => None;
        EDIT_ACTIVE: [Claimed,Running] "edit" ["active_edit"] => None;
        EDIT_INTEGRATION: [Held,Integrating] "edit" ["integration_owned"] => None;
        EDIT_HELD_AGGREGATE: [Held] "edit" ["held_aggregate"] => None;
        EDIT_HELD_RESUME: [Held] "edit" ["held_resume"] => Some(TaskStatus::Running);
        EDIT_HELD_READY: [Held] "edit" ["held_ready"] => Some(TaskStatus::Ready);
        EDIT_HELD_REMOTE_INPUT: [Held] "edit" ["replace_remote_input"] => Some(TaskStatus::Ready);
        EDIT_HELD_CLAIM_GATE: [Held] "edit" ["held_claim_gate"] => Some(TaskStatus::Ready);
        EDIT_HELD_GATE_RESUME: [Held] "edit" ["held_gate_resume"] => Some(TaskStatus::Running);
        EDIT_HELD_GATE_READY: [Held] "edit" ["held_gate_ready"] => Some(TaskStatus::Ready);
        EDIT_HELD_SCOPE_RESUME: [Held] "edit" ["held_legacy_scope_resume"] => Some(TaskStatus::Running);
        EDIT_HELD_SCOPE_READY: [Held] "edit" ["held_legacy_scope_ready"] => Some(TaskStatus::Ready);
        EDIT_HELD_KEEP: [Held] "edit" ["held_keep"] => None;
        EDIT_HELD_OTHER: [Held] "edit" ["held_other"] => None;
        LAUNCH_OK: [Claimed] "launch_ok" ["first_running"] => Some(TaskStatus::Running);
        LAUNCH_ROUTE: [Claimed] "launch_failed" ["route_failure"] => Some(TaskStatus::Held), "provider";
        LAUNCH_LOCAL_ROUTE: [Claimed] "launch_failed" ["initial_route_refused_before_dispatch"] => Some(TaskStatus::Ready);
        LAUNCH_CLAIM_GATE_STALE: [Claimed] "launch_failed" ["claim_gate_superseded"] => Some(TaskStatus::Ready);
        LAUNCH_REPLACEMENT_GATE_STALE: [Claimed] "launch_failed" ["replacement_gate_superseded"] => Some(TaskStatus::Held), "gate:replace_executor";
        LAUNCH_RETRY: [Claimed] "launch_failed" ["other_below_limit"] => Some(TaskStatus::Ready);
        LAUNCH_LIMIT: [Claimed] "launch_failed" ["other_at_limit"] => Some(TaskStatus::Held), "infra";
        RESUME_ROUTE: [Running] "resume_failed" ["route_failure"] => Some(TaskStatus::Held), "provider";
        RESUME_RETRY: [Running] "resume_failed" ["other_below_limit"] => Some(TaskStatus::Ready);
        RESUME_LIMIT: [Running] "resume_failed" ["other_at_limit"] => Some(TaskStatus::Held), "infra";
        ROUTE_WAIT: [Running] "route_wait" ["retained_start_refused_before_dispatch"] => Some(TaskStatus::Held);
        ADOPTED_ROUTE_WAIT: [Claimed] "route_wait" ["adopted_start_refused_before_dispatch"] => Some(TaskStatus::Held);
        ADOPTED_ROUTE_CONTINUE: [Held] "route_qualified" ["adopted_route_current"] => Some(TaskStatus::Claimed);
        ROUTE_WAIT_CONTINUE: [Held] "route_qualified" ["retained_route_current"] => Some(TaskStatus::Running);
        ROUTE_WAIT_PROVIDER: [Held] "route_provider_wait" ["retained_route_current_and_provider_held"] => Some(TaskStatus::Held), "provider";
        PROVIDER_HOLD: [Running] "provider_hold" ["active_route_hold"] => Some(TaskStatus::Held), "provider";
        PROVIDER_CONTINUE: [Held] "hold_lifted" ["provider_parked_attempt"] => Some(TaskStatus::Running);
        PROVIDER_RECLAIM: [Held] "hold_lifted" ["provider_absent_start"] => Some(TaskStatus::Ready);
        CLAIM_TTL_RETRY: [Claimed] "claim_ttl" ["below_limit"] => Some(TaskStatus::Ready);
        CLAIM_TTL_LIMIT: [Claimed] "claim_ttl" ["at_limit"] => Some(TaskStatus::Held), "infra";
        RESULT_BLOCKED: [Running] "blocked" ["executor_blocked"] => Some(TaskStatus::Held);
        RESULT_CANT_ANALYSIS: [Running] "blocked" ["repeated_cant"] => Some(TaskStatus::Held), "analysis";
        RESULT_CHANGE: [Running] "result_change" ["committed_diff"] => Some(TaskStatus::Checking);
        REMOTE_INPUT_WAIT: [Running] "cloud_input" ["waiting_for_owner"] => Some(TaskStatus::Held), TASK_REMOTE_INPUT_WAIT;
        REMOTE_INPUT_RELEASED: [Held] "cloud_input" ["exact_readback"] => Some(TaskStatus::Running);
        REMOTE_RESULT_CHANGE: [Running, Held] "cloud_import" ["import_ready"] => Some(TaskStatus::Checking);
        REMOTE_IMPORT_UNAVAILABLE: [Running, Held] "cloud_import" ["import_unavailable"] => Some(TaskStatus::Held), "infra:cloud_import";
        REMOTE_IMPORT_SECRET_FOUND: [Running, Held] "cloud_import" ["import_secret_found"] => Some(TaskStatus::Held), "blocked:secret_scan";
        REMOTE_TERMINAL_FAILURE_ANALYSIS: [Running] "cloud_terminal_failed" ["terminal_fail_or_cancel_analysis"] => Some(TaskStatus::Held), "analysis";
        RESULT_MISSING: [Running] "result_change" ["false_done_below_limit"] => None;
        RESULT_MISSING_ANALYSIS: [Running] "result_change" ["false_done_analysis"] => Some(TaskStatus::Held), "analysis";
        RESULT_REPORT_REVIEW: [Running] "result_report" ["review_required"] => Some(TaskStatus::Review);
        RESULT_REPORT_GATE: [Running] "result_report" ["review_disabled"] => Some(TaskStatus::Held), "gate:accept_review";
        RESULT_REJECTED: [Running] "result_rejected" ["permanent_observation_error"] => Some(TaskStatus::Held), "infra";
        CHECK_GREEN_QUEUE: [Checking] "checks_green" ["review_disabled"] => Some(TaskStatus::Queued);
        CHECK_GREEN_REVIEW: [Checking] "checks_green" ["review_required"] => Some(TaskStatus::Review);
        CHECK_RED_RESUME: [Checking] "checks_red" ["resumable"] => Some(TaskStatus::Running);
        CHECK_RED_READY: [Checking] "checks_red" ["no_session"] => Some(TaskStatus::Ready);
        CHECK_RED_ANALYSIS: [Checking] "checks_red" ["analysis"] => Some(TaskStatus::Held), "analysis";
        CHECK_ERROR: [Checking] "check_outcome_unknown" ["result_unknown"] => Some(TaskStatus::Held), "infra";
        INFRA_READY: [Held] "infra_fixed" ["infra_ready"] => Some(TaskStatus::Ready);
        INFRA_CHECKING: [Held] "infra_fixed" ["infra_checking"] => Some(TaskStatus::Checking);
        INFRA_REVIEW: [Held] "infra_fixed" ["infra_review"] => Some(TaskStatus::Review);
        INFRA_QUEUED: [Held] "infra_fixed" ["infra_queued"] => Some(TaskStatus::Queued);
        INFRA_RUNNING: [Held] "infra_fixed" ["infra_running"] => Some(TaskStatus::Running);
        INFRA_ANALYSIS: [Held] "infra_fixed" ["infra_analysis"] => None;
        INFRA_CHILDREN: [Held] "infra_fixed" ["infra_children"] => None;
        INFRA_INTEGRATION: [Held] "infra_fixed" ["infra_integration"] => None;
        CHECK_SECRET_FOUND: [Checking, Held] "secret_scan_finding" ["secret_found"] => Some(TaskStatus::Held), "blocked:secret_scan";
        CHECK_SECRET_UNAVAILABLE: [Checking, Held] "secret_scan_unavailable" ["scanner_unavailable"] => Some(TaskStatus::Held), "infra:secret_scan";
        CHECK_SECRET_RECOVERED: [Held] "secret_scan_recovered" ["qualified_scan_receipt"] => Some(TaskStatus::Checking);
        WORKFLOW_RECHECK: [Queued] "workflow_recheck" ["stale_workflow"] => Some(TaskStatus::Checking);
        INTEGRATION_START: [Queued] "queue_turn" ["unconditional"] => Some(TaskStatus::Integrating);
        INTEGRATION_UNKNOWN: [Integrating] "step_unknown" ["unconditional"] => Some(TaskStatus::Held), "integration_unknown";
        INTEGRATION_STEP_RECONCILED: [Held] "reconcile_step" ["forge_receipt"] => Some(TaskStatus::Integrating);
        INTEGRATION_CHECKS_RECOVERED: [Held] "rebuild_check_recovered" ["settled_check_custody"] => Some(TaskStatus::Integrating);
        INTEGRATION_RETRY_EXHAUSTED: [Integrating,Held] "step_not_sent_exhausted" ["unconditional"] => Some(TaskStatus::Held), "infra";
        FALSE_DONE_RESUME: [Running] "continue_false_done" ["resumable"] => None;
        FALSE_DONE_READY: [Running] "continue_false_done" ["no_session"] => Some(TaskStatus::Ready);
        REPORT_RETRY: [Running] "report_missing" ["executor_reassignment"] => Some(TaskStatus::Ready);
        REVIEW_RETRY: [Review] "report_missing" ["reviewer_reassignment"] => None;
        REVIEW_LIMIT: [Review] "report_missing" ["reviewer_exhausted"] => Some(TaskStatus::Held), "infra";
        CANCEL: [Ready,Claimed,Running,Checking,Review,Queued] "cancel" ["unconditional"] => Some(TaskStatus::Cancelled);
        CANCEL_HELD: [Held] "cancel" ["outside_integration"] => Some(TaskStatus::Cancelled);
        CANCEL_INTEGRATION: [Held,Integrating] "cancel" ["integration_owned"] => None;
        OWNER_STOP_ACTIVE: [Ready,Claimed,Running,Checking,Review,Queued] "owner_stop" ["direct_pause"] => Some(TaskStatus::Held), "blocked:owner_stop";
        OWNER_STOP_HELD: [Held] "owner_stop" ["pause_over_hold"] => None, "blocked:owner_stop";
        OWNER_RESUME_HELD: [Held] "owner_resume" ["restore_hold"] => None;
        OWNER_RESUME_READY: [Held] "owner_resume" ["return_ready"] => Some(TaskStatus::Ready);
        OWNER_RESUME_RUNNING: [Held] "owner_resume" ["return_running"] => Some(TaskStatus::Running);
        OWNER_RESUME_CHECKING: [Held] "owner_resume" ["return_checking"] => Some(TaskStatus::Checking);
        OWNER_RESUME_REVIEW: [Held] "owner_resume" ["return_review"] => Some(TaskStatus::Review);
        OWNER_RESUME_QUEUED: [Held] "owner_resume" ["return_queued"] => Some(TaskStatus::Queued);
    }
}

lifecycle_rules! {
    ATTEMPT_RULES: AttemptStatus {
        ATTEMPT_LAUNCH_OK: [Starting] "launch_ok" ["start_or_resume_applied"] => Some(AttemptStatus::Running);
        ATTEMPT_LAUNCH_ABSENT: [Starting] "launch_failed" ["native_work_absent"] => Some(AttemptStatus::Lost);
        ATTEMPT_LAUNCH_UNCERTAIN: [Starting] "launch_failed" ["native_work_not_proven_absent"] => Some(AttemptStatus::Stopping);
        ATTEMPT_RESUME_ABSENT: [Starting] "resume_failed" ["native_work_absent"] => Some(AttemptStatus::Lost);
        ATTEMPT_RESUME_AUTH: [Starting] "resume_failed" ["auth_required"] => Some(AttemptStatus::Parked);
        ATTEMPT_RESUME_UNCERTAIN: [Starting] "resume_failed" ["native_work_not_proven_absent"] => Some(AttemptStatus::Stopping);
        ATTEMPT_STOP: [Starting,Running,Parked,Lost] "stop_requested" ["unconditional"] => Some(AttemptStatus::Stopping);
        ATTEMPT_EXIT: [Stopping] "stop_confirmed" ["no_retry"] => Some(AttemptStatus::Stopped);
        ATTEMPT_REMOTE_TERMINAL: [Starting,Running,Stopping,Lost] "provider_terminal_result" ["provider_terminal"] => Some(AttemptStatus::Stopped);
        ATTEMPT_REMOTE_ORPHAN: [Starting,Running,Stopping] "remote_orphaned" ["provider_custody_unknown"] => Some(AttemptStatus::Lost);
        ATTEMPT_RETRY: [Stopping,Lost] "stop_confirmed" ["same_attempt_retry"] => Some(AttemptStatus::Starting);
        ATTEMPT_PROVIDER_PARK: [Stopping,Lost] "park_confirmed" ["provider_and_spent"] => Some(AttemptStatus::Parked);
        ATTEMPT_OWNER_PARK: [Stopping,Lost] "park_confirmed" ["owner_pause_and_spent"] => Some(AttemptStatus::Parked);
        ATTEMPT_PROVIDER_RESUME: [Parked] "provider_continue" ["same_spent_attempt"] => Some(AttemptStatus::Starting);
        ATTEMPT_ROUTE_WAIT: [Starting] "route_wait" ["retained_start_refused_before_dispatch"] => Some(AttemptStatus::Parked);
        ATTEMPT_ROUTE_RESUME: [Parked] "route_qualified" ["retained_route_current"] => Some(AttemptStatus::Starting);
        ATTEMPT_PROVIDER_PROBE_ABSENT: [Starting] "provider_probe_refused" ["probe_effect_absent"] => Some(AttemptStatus::Parked);
        ATTEMPT_CANCEL_PARKED: [Parked] "cancel" ["parked_custody_is_closed"] => Some(AttemptStatus::Stopped);
        ATTEMPT_INFRA_RELEASE_PARK: [Parked] "infra_fixed" ["parked_fresh_claim"] => Some(AttemptStatus::Stopped);
        ATTEMPT_OWNER_RELEASE_PARK: [Parked] "owner_resume" ["parked_fresh_claim"] => Some(AttemptStatus::Stopped);
        ATTEMPT_GONE: [Lost] "confirmed_gone" ["no_retry"] => Some(AttemptStatus::Stopped);
        ATTEMPT_TIMEOUT: [Stopping] "stop_timeout" ["unconditional"] => Some(AttemptStatus::Lost);
        ATTEMPT_RESUME_GONE: [Starting,Running] "start_readback_absent" ["running_task"] => Some(AttemptStatus::Lost);
        ATTEMPT_RESULT_PARK: [Stopping,Lost] "park_confirmed" ["result_and_spent"] => Some(AttemptStatus::Parked);
        ATTEMPT_RESULT_RESUME: [Parked] "resume_requested" ["check_continuation"] => Some(AttemptStatus::Starting);
    }
}

#[derive(Serialize)]
struct TransitionRow<S> {
    entity: &'static str,
    from: S,
    event: &'static str,
    guard: &'static str,
    to: serde_json::Value,
}

fn transition_rows<S: Copy + Serialize>(
    entity: &'static str,
    rules: &'static [Rule<S>],
) -> impl Iterator<Item = TransitionRow<S>> {
    rules.iter().flat_map(move |rule| {
        rule.from.iter().map(move |&from| TransitionRow {
            entity,
            from,
            event: rule.event,
            guard: rule.guard,
            to: match (rule.hold, rule.event, rule.guard) {
                (Some(reason), _, _) => serde_json::json!(format!("held({reason})")),
                (None, _, _) => serde_json::json!(rule.to.unwrap_or(from)),
            },
        })
    })
}

/// Export the Task and Attempt lifecycle rows used by the admission reducer.
pub fn task_execution_transition_table() -> impl Serialize {
    transition_rows("Task", TASK_RULES)
        .map(|row| serde_json::json!(row))
        .chain(transition_rows("Attempt", ATTEMPT_RULES).map(|row| serde_json::json!(row)))
        .collect::<Vec<_>>()
}

/// Apply one claim/start/cancel/custody event without IO.
pub fn reduce_task_execution(
    current: &TaskExecutionState,
    event: &TaskExecutionEvent,
) -> Result<TaskExecutionTransition> {
    let mut state = current.clone();
    let mut intents = Vec::new();
    let mut facts = Vec::new();
    let hold = current
        .held_reason
        .as_deref()
        .filter(|_| current.status == TaskStatus::Held);
    let publication = hold.is_some_and(TaskExecutionState::terminal_publication_hold);
    let defer = |rev| {
        rev == current.rev
            && (current.status == TaskStatus::Integrating
                || hold.is_some_and(|reason| reason.starts_with("integration_")))
    };
    match event {
        TaskExecutionEvent::PublicationRecheck { author } => {
            let drained = |attempt: &TaskAttempt| {
                matches!(
                    attempt.status,
                    AttemptStatus::Parked | AttemptStatus::Stopped
                )
            };
            if state.pending_cancel
                || !state.current_attempt.as_ref().is_some_and(drained)
                || author.role != AttemptRole::Executor
                || author.task != state.task_id
                || author.authorized_rev != state.rev
                || author.r#gen != state.r#gen
                || !drained(author)
            {
                return Err(invalid_transition(
                    "Rechecking requires the drained Candidate author",
                ));
            }
            // The last Attempt can be the reviewer. Checks and any red
            // continuation belong to the executor that submitted this result.
            WORKFLOW_RECHECK.apply_task(&mut state)?;
            state.current_attempt = Some(author.clone());
        }
        TaskExecutionEvent::PublicationInputsChanged => {
            if !hold.is_some_and(TaskExecutionState::publication_verdict) {
                return Err(invalid_transition(
                    "Task has no terminal publication verdict",
                ));
            }
            state.status = TaskStatus::Queued;
            state.held_reason = None;
        }
        TaskExecutionEvent::PublicationBlocked { reason } => {
            if !matches!(state.status, TaskStatus::Queued | TaskStatus::Integrating)
                || !TaskExecutionState::publication_verdict(reason)
            {
                return Err(invalid_transition("Invalid publication verdict"));
            }
            state.status = TaskStatus::Held;
            state.held_reason = Some(reason.clone());
        }
        TaskExecutionEvent::IntegrationStarted => {
            INTEGRATION_START.apply_task(&mut state)?;
        }
        TaskExecutionEvent::MergeGateRejected { resume }
        | TaskExecutionEvent::IntegrationChecksRejected { resume } => {
            let eligible = match event {
                TaskExecutionEvent::MergeGateRejected { .. } => hold == Some("gate:merge"),
                _ => state.status == TaskStatus::Integrating,
            };
            if !eligible {
                return Err(invalid_transition(
                    "Task has no matching publication to reject",
                ));
            }
            state.held_reason = None;
            if let Some((executor, continuation)) = resume {
                resume_rejected_executor(&mut state, &mut intents, executor, continuation)?;
            } else {
                state.status = TaskStatus::Ready;
                state.current_attempt = None;
            }
        }
        TaskExecutionEvent::ReviewGateApproved { code_candidate } => {
            require_review_gate(&state)?;
            state.status = accepted_review_target(*code_candidate);
            state.held_reason = None;
        }
        TaskExecutionEvent::ReviewGateRejected { aggregate, resume } => {
            require_review_gate(&state)?;
            if *aggregate {
                state.held_reason = Some("children".to_owned());
            } else {
                state.held_reason = None;
                if let Some((executor, continuation)) = resume {
                    resume_rejected_executor(&mut state, &mut intents, executor, continuation)?;
                } else {
                    state.status = TaskStatus::Ready;
                }
            }
        }
        TaskExecutionEvent::IntegrationChecksRecovered => {
            if state.held_reason.as_deref() != Some("integration_unexpected") {
                return Err(invalid_transition(
                    "Task has no interrupted rebuild check hold",
                ));
            }
            INTEGRATION_CHECKS_RECOVERED.apply_task(&mut state)?;
            state.held_reason = None;
        }
        TaskExecutionEvent::IntegrationSettled { outcome } => {
            let reconciling = hold == Some("integration_unknown");
            if !reconciling && state.status != TaskStatus::Integrating {
                return Err(invalid_transition(
                    "Task has no publication step to reconcile",
                ));
            }
            match (outcome, reconciling) {
                (IntegrationTaskOutcome::ReconciledStep, true) => {
                    INTEGRATION_STEP_RECONCILED.apply_task(&mut state)?;
                }
                (IntegrationTaskOutcome::ReconciledStep, false) => {
                    return Err(invalid_transition(
                        "The Task has no held forge step to reconcile",
                    ));
                }
                (IntegrationTaskOutcome::Rebased { review }, false) => {
                    state.status = if *review {
                        TaskStatus::Review
                    } else {
                        TaskStatus::Queued
                    };
                    state.held_reason = None;
                }
                (IntegrationTaskOutcome::Rejected, false) => {
                    state.status = TaskStatus::Ready;
                    state.held_reason = None;
                    state.current_attempt = None;
                }
                (
                    IntegrationTaskOutcome::Rebased { .. } | IntegrationTaskOutcome::Rejected,
                    true,
                ) => {
                    return Err(invalid_transition(
                        "Local preparation requires the active integration",
                    ));
                }
                (IntegrationTaskOutcome::Published, _) => {
                    state.status = TaskStatus::Done;
                    state.held_reason = None;
                }
                (IntegrationTaskOutcome::LeaseLost, _)
                | (IntegrationTaskOutcome::NotSent, true) => {
                    state.status = TaskStatus::Queued;
                    state.held_reason = None;
                }
                (IntegrationTaskOutcome::Unknown, false) => {
                    INTEGRATION_UNKNOWN.apply_task(&mut state)?
                }
                (IntegrationTaskOutcome::RetryExhausted, _) => {
                    INTEGRATION_RETRY_EXHAUSTED.apply_task(&mut state)?
                }
                (IntegrationTaskOutcome::Unknown, true)
                | (IntegrationTaskOutcome::NotSent, false) => {}
            }
        }
        TaskExecutionEvent::InfraFixed { previous, resume } => {
            if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some("infra") {
                return Err(Error::new(
                    ErrorCode::TransitionNotAllowed,
                    "Task has no infrastructure hold",
                ));
            }
            let rule = match (previous, resume) {
                (TaskStatus::Ready | TaskStatus::Running, None) => INFRA_READY,
                (TaskStatus::Checking, None) => INFRA_CHECKING,
                (TaskStatus::Review, None) => INFRA_REVIEW,
                (TaskStatus::Queued, None) => INFRA_QUEUED,
                (TaskStatus::Running, Some((scope, continuation))) => {
                    intents.push(check_continuation(&mut state, scope, continuation)?);
                    INFRA_RUNNING
                }
                _ => return Err(invalid_transition("Invalid infrastructure recovery stage")),
            };
            rule.apply_task(&mut state)?;
            if state.status == TaskStatus::Ready
                && let Some(attempt) = state
                    .current_attempt
                    .as_mut()
                    .filter(|a| a.status == AttemptStatus::Parked)
            {
                ATTEMPT_INFRA_RELEASE_PARK.apply(&mut attempt.status)?;
            }
            state.held_reason = None;
            state.launch_failures = 0;
        }
        TaskExecutionEvent::InfraAuxFixed { aux_restarts } => {
            if *aux_restarts < 3 || state.status != TaskStatus::Held {
                return Err(invalid_transition(
                    "Auxiliary infrastructure recovery requires an exhausted series",
                ));
            }
            let rule = match state.held_reason.as_deref() {
                Some("analysis") => INFRA_ANALYSIS,
                Some("children")
                    if state.current_attempt.as_ref().is_some_and(|attempt| {
                        attempt.role == AttemptRole::Manager
                            && (attempt.status == AttemptStatus::Stopped
                                || (attempt.status == AttemptStatus::Lost
                                    && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent))
                    }) =>
                {
                    INFRA_CHILDREN
                }
                Some(reason) if reason.starts_with("integration_") => INFRA_INTEGRATION,
                _ => {
                    return Err(invalid_transition(
                        "Task has no recoverable auxiliary infrastructure hold",
                    ));
                }
            };
            rule.apply_task(&mut state)?;
        }
        TaskExecutionEvent::ResultSubmitted {
            scope,
            result,
            park_op_id,
        } => {
            intents.push(result.apply(&mut state, scope, park_op_id)?);
        }
        TaskExecutionEvent::RemoteInputWait { scope, waiting } => {
            let attempt = validate_current_attempt(&state, scope)?;
            if scope.rev != state.rev
                || state.pending_cancel
                || attempt.role != AttemptRole::Executor
                || attempt.status != AttemptStatus::Running
                || attempt.native_work != NativeWorkEvidence::Observed
            {
                return Err(invalid_transition(
                    "remote input requires the current live executor",
                ));
            }
            if *waiting {
                REMOTE_INPUT_WAIT.apply_task(&mut state)?;
            } else if state.held_reason.as_deref() == Some(TASK_REMOTE_INPUT_WAIT) {
                REMOTE_INPUT_RELEASED.apply_task(&mut state)?;
                state.held_reason = None;
            } else {
                return Err(invalid_transition("Task has no remote input wait"));
            }
        }
        TaskExecutionEvent::RemoteTerminal { scope } => {
            let attempt = validate_current_attempt(&state, scope)?;
            let releases_input = scope.rev == state.rev
                && state.status == TaskStatus::Held
                && state.held_reason.as_deref() == Some(TASK_REMOTE_INPUT_WAIT);
            let already_stopped = releases_input
                && attempt.status == AttemptStatus::Stopped
                && attempt.native_work == NativeWorkEvidence::Observed;
            if attempt.role != AttemptRole::Executor
                || !already_stopped
                    && !matches!(
                        attempt.status,
                        AttemptStatus::Starting
                            | AttemptStatus::Running
                            | AttemptStatus::Stopping
                            | AttemptStatus::Lost
                    )
            {
                return Err(invalid_transition(
                    "remote terminal requires active executor custody",
                ));
            }
            if releases_input {
                REMOTE_INPUT_RELEASED.apply_task(&mut state)?;
                state.held_reason = None;
            }
            if !already_stopped {
                let attempt = current_attempt_mut(&mut state, scope)?;
                attempt.native_work = NativeWorkEvidence::Observed;
                ATTEMPT_REMOTE_TERMINAL.apply(&mut attempt.status)?;
                facts.push(TaskExecutionFact::StopConfirmed {
                    scope: scope.clone(),
                });
            }
        }
        TaskExecutionEvent::RemoteOrphaned { scope, native_work } => {
            let attempt = validate_current_attempt(&state, scope)?;
            if attempt.role != AttemptRole::Executor
                || !matches!(
                    attempt.status,
                    AttemptStatus::Starting | AttemptStatus::Running | AttemptStatus::Stopping
                )
                || !matches!(
                    native_work,
                    NativeWorkEvidence::Unknown | NativeWorkEvidence::Observed
                )
            {
                return Err(invalid_transition(
                    "remote orphan requires uncertain executor custody",
                ));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            attempt.native_work = *native_work;
            ATTEMPT_REMOTE_ORPHAN.apply(&mut attempt.status)?;
        }
        TaskExecutionEvent::RemoteResultSubmitted { scope } => {
            validate_current_attempt(&state, scope)?;
            if !state.accepts_remote_result() {
                return Err(invalid_transition(
                    "remote result requires the current stopped executor Attempt",
                ));
            }
            REMOTE_RESULT_CHANGE.apply_task(&mut state)?;
            state.held_reason = None;
        }
        TaskExecutionEvent::RemoteResultUnavailable {
            scope,
            secret_found,
        } => {
            validate_current_attempt(&state, scope)?;
            if !state.accepts_remote_result() {
                return Err(invalid_transition(
                    "remote import failure requires the current stopped executor Attempt",
                ));
            }
            let rule = if *secret_found {
                REMOTE_IMPORT_SECRET_FOUND
            } else {
                REMOTE_IMPORT_UNAVAILABLE
            };
            rule.apply_task(&mut state)?;
        }
        TaskExecutionEvent::RemoteTerminalFailure { scope } => {
            let attempt = validate_current_attempt(&state, scope)?;
            if state.status != TaskStatus::Running
                || attempt.role != AttemptRole::Executor
                || attempt.status != AttemptStatus::Stopped
                || attempt.native_work != NativeWorkEvidence::Observed
            {
                return Err(invalid_transition(
                    "remote terminal failure requires its stopped executor Attempt",
                ));
            }
            REMOTE_TERMINAL_FAILURE_ANALYSIS.apply_task(&mut state)?;
        }
        TaskExecutionEvent::ResultParked { scope } => {
            let attempt = current_attempt_mut(&mut state, scope)?;
            ATTEMPT_RESULT_PARK.apply(&mut attempt.status)?;
            facts.push(TaskExecutionFact::StopConfirmed {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::ChecksSettled {
            scope,
            outcome,
            continuation,
        } => {
            validate_current_attempt(&state, scope)?;
            let rule = match outcome {
                TaskCheckTransition::GreenQueue => {
                    state.false_done = 0;
                    CHECK_GREEN_QUEUE
                }
                TaskCheckTransition::GreenReview => {
                    state.false_done = 0;
                    CHECK_GREEN_REVIEW
                }
                TaskCheckTransition::Error => CHECK_ERROR,
                TaskCheckTransition::SecretFound => CHECK_SECRET_FOUND,
                TaskCheckTransition::SecretScannerUnavailable => CHECK_SECRET_UNAVAILABLE,
                // A deterministic runner defect needs executor rework without
                // charging a false completion to the submitted result.
                TaskCheckTransition::InfraRework if continuation.is_some() => CHECK_RED_RESUME,
                TaskCheckTransition::InfraRework => CHECK_RED_READY,
                TaskCheckTransition::Red => {
                    state.false_done = state.false_done.saturating_add(1);
                    if state.false_done >= 2 {
                        CHECK_RED_ANALYSIS
                    } else if continuation.is_some() {
                        CHECK_RED_RESUME
                    } else {
                        CHECK_RED_READY
                    }
                }
            };
            rule.apply_task(&mut state)?;
            if state.status == TaskStatus::Running
                && let Some(continuation) = continuation
            {
                intents.push(check_continuation(&mut state, scope, continuation)?);
            }
        }
        TaskExecutionEvent::SecretScanRecovered { scope } => {
            validate_current_attempt(&state, scope)?;
            if !matches!(
                state.held_reason.as_deref(),
                Some("blocked:secret_scan" | "infra:secret_scan")
            ) || !state.current_attempt.as_ref().is_some_and(|attempt| {
                attempt.role == AttemptRole::Executor
                    && matches!(
                        attempt.status,
                        AttemptStatus::Parked | AttemptStatus::Stopped
                    )
            }) {
                return Err(invalid_transition(
                    "A recovered secret scan requires the exact held and drained result Attempt",
                ));
            }
            CHECK_SECRET_RECOVERED.apply_task(&mut state)?;
            state.held_reason = None;
        }
        TaskExecutionEvent::ContinueFalseDone {
            scope,
            continuation,
        } => {
            validate_current_attempt(&state, scope)?;
            if let Some(continuation) = continuation {
                FALSE_DONE_RESUME.apply_task(&mut state)?;
                intents.push(check_continuation(&mut state, scope, continuation)?);
            } else {
                FALSE_DONE_READY.apply_task(&mut state)?;
            }
        }
        TaskExecutionEvent::Claim(claim) => {
            if claim.task_id != state.task_id
                || claim.expected_rev != state.rev
                || state.r#gen.checked_add(1) != Some(claim.next_gen)
                || !CLAIM.applies(state.status)
            {
                return Err(invalid_transition("claim facts do not match current Task"));
            }
            if !claim.blockers.is_empty() {
                facts.push(TaskExecutionFact::ClaimRefused {
                    blockers: claim.blockers.clone(),
                });
            } else {
                if state
                    .current_attempt
                    .as_ref()
                    .is_some_and(|attempt| match attempt.status {
                        AttemptStatus::Stopped => false,
                        AttemptStatus::Lost
                            if attempt.native_work == NativeWorkEvidence::ConfirmedAbsent =>
                        {
                            false
                        }
                        AttemptStatus::Lost | AttemptStatus::Parked => {
                            claim.released_prior_attempt_id.as_deref() != Some(&attempt.id)
                        }
                        _ => true,
                    })
                {
                    return Err(invalid_transition(
                        "claim lacks proof that prior Attempt custody is closed",
                    ));
                }
                let route_binding = claim.route_binding.as_ref().ok_or_else(|| {
                    invalid_transition("claim without a qualified route must have a blocker")
                })?;
                let scope = CommandScope {
                    op_id: claim.op_id.clone(),
                    task: claim.task_id.clone(),
                    rev: claim.expected_rev,
                    r#gen: claim.next_gen,
                    attempt_id: claim.attempt_id.clone(),
                };
                scope.validate()?;
                if claim.attempt_id.trim().is_empty() || claim.claim_deadline_ms <= claim.now_ms {
                    return Err(invalid_transition("claim cannot reserve this Attempt"));
                }
                let attempt = TaskAttempt {
                    id: claim.attempt_id.clone(),
                    task: claim.task_id.clone(),
                    role: AttemptRole::Executor,
                    n: claim.next_gen,
                    r#gen: claim.next_gen,
                    authorized_rev: claim.expected_rev,
                    route_binding: route_binding.clone(),
                    deadline_ms: claim.claim_deadline_ms,
                    status: AttemptStatus::Starting,
                    native_work: NativeWorkEvidence::NotObserved,
                    independence: None,
                };
                CLAIM.apply_task(&mut state)?;
                state.r#gen = claim.next_gen;
                state.false_done = 0;
                state.current_attempt = Some(attempt);
                facts.push(TaskExecutionFact::Claimed {
                    scope: scope.clone(),
                });
                intents.push(TaskExecutionIntent::Start { scope });
            }
        }
        TaskExecutionEvent::AssignRole {
            attempt,
            start_op_id,
        } => {
            let prior = state.current_attempt.as_ref();
            let prior_custody_is_clear = match attempt.role {
                AttemptRole::Analyst => prior.is_some_and(|current| {
                    matches!(
                        current.status,
                        AttemptStatus::Stopped | AttemptStatus::Parked
                    )
                }),
                AttemptRole::Manager | AttemptRole::Reviewer => prior.is_none_or(|current| {
                    current.status == AttemptStatus::Stopped
                        || (current.status == AttemptStatus::Lost
                            && current.native_work == NativeWorkEvidence::ConfirmedAbsent)
                        || (attempt.role == AttemptRole::Reviewer
                            && current.status == AttemptStatus::Parked)
                }),
                AttemptRole::Executor => false,
            };
            if attempt.role == AttemptRole::Executor
                || !attempt
                    .role
                    .matches_task(state.status, state.held_reason.as_deref())
                || !prior_custody_is_clear
                || attempt.task != state.task_id
                || attempt.r#gen != state.r#gen
                || attempt.authorized_rev != state.rev
                || attempt.n <= 0
                || (attempt.role != AttemptRole::Manager && attempt.independence.is_none())
                || attempt.status != AttemptStatus::Starting
                || attempt.native_work != NativeWorkEvidence::NotObserved
            {
                return Err(invalid_transition("auxiliary Attempt cannot be admitted"));
            }
            let scope = stop_scope(attempt, start_op_id.clone())?;
            state.current_attempt = Some(attempt.clone());
            intents.push(TaskExecutionIntent::Start { scope });
        }
        TaskExecutionEvent::Edit { expected_rev, .. } if defer(*expected_rev) => {
            EDIT_INTEGRATION.apply_task(&mut state)?;
        }
        TaskExecutionEvent::Edit {
            expected_rev,
            unmet_dependency,
            runtime,
        } => {
            if *expected_rev != state.rev {
                return Err(Error::new(
                    ErrorCode::StaleRevision,
                    format!(
                        "Task revision is {}; read the current definition before editing",
                        state.rev
                    ),
                ));
            }
            if let Some(dependency) = unmet_dependency {
                return Err(Error::new(
                    ErrorCode::TransitionNotAllowed,
                    format!(
                        "Task edit is blocked by unmet dependency {dependency}. Wait for it to finish or stop this Attempt before editing."
                    ),
                ));
            }
            let next_rev = state
                .rev
                .checked_add(1)
                .ok_or_else(|| Error::new(ErrorCode::Unavailable, "Task revision limit reached"))?;
            match state.status {
                status if EDIT_READY.applies(status) => {
                    if runtime.is_some() {
                        return Err(Error::new(
                            ErrorCode::TransitionNotAllowed,
                            "ready Task edit cannot carry runtime state",
                        ));
                    }
                    EDIT_READY.apply_task(&mut state)?;
                    state.rev = next_rev;
                }
                status if EDIT_ACTIVE.applies(status) => {
                    EDIT_ACTIVE.apply_task(&mut state)?;
                    let attempt = state.current_attempt.as_mut().ok_or_else(|| {
                        invalid_transition("claimed or running Task has no current executor")
                    })?;
                    if attempt.role != AttemptRole::Executor {
                        return Err(invalid_transition(
                            "claimed or running Task has no current executor",
                        ));
                    }
                    state.rev = next_rev;
                    attempt.authorized_rev = next_rev;
                    if let Some(runtime) = runtime {
                        match runtime {
                            TaskEditRuntime::ReplacePlanned { op_id } => {
                                let scope = edit_scope(&state, next_rev, op_id.clone())?;
                                intents.push(TaskExecutionIntent::Start { scope });
                            }
                            TaskEditRuntime::AwaitStart => {}
                            TaskEditRuntime::Existing { op_id } => {
                                let scope = edit_scope(&state, next_rev, op_id.clone())?;
                                intents.push(TaskExecutionIntent::RevisionChanged { scope });
                            }
                            TaskEditRuntime::Held { .. } => {
                                return Err(invalid_transition(
                                    "active Task edit received held runtime facts",
                                ));
                            }
                        }
                    }
                }
                TaskStatus::Held => {
                    let Some(TaskEditRuntime::Held {
                        aggregate,
                        legacy_scope_repaired,
                        resume,
                        stop_op_id,
                    }) = runtime
                    else {
                        return Err(invalid_transition(
                            "held Task edit requires held runtime facts",
                        ));
                    };
                    let can_resume =
                        !aggregate && state.held_edit_can_resume(*legacy_scope_repaired);
                    let reopens = can_resume
                        || !aggregate
                            && matches!(
                                state.held_reason.as_deref(),
                                Some("gate:claim" | TASK_REMOTE_INPUT_WAIT)
                            );
                    let rule = match (*aggregate, state.held_reason.as_deref(), resume.is_some()) {
                        (true, _, _) => EDIT_HELD_AGGREGATE,
                        (false, Some("infra"), true) if *legacy_scope_repaired => {
                            EDIT_HELD_SCOPE_RESUME
                        }
                        (false, Some("infra"), false) if *legacy_scope_repaired => {
                            EDIT_HELD_SCOPE_READY
                        }
                        (false, Some(reason), retain)
                            if reason == "analysis" || TaskBlocker::is_hold(reason) =>
                        {
                            if retain {
                                EDIT_HELD_RESUME
                            } else {
                                EDIT_HELD_READY
                            }
                        }
                        (false, Some(TASK_REMOTE_INPUT_WAIT), false) => EDIT_HELD_REMOTE_INPUT,
                        (false, Some("gate:claim"), _) => EDIT_HELD_CLAIM_GATE,
                        (false, _, true) if can_resume => EDIT_HELD_GATE_RESUME,
                        (false, _, false) if can_resume => EDIT_HELD_GATE_READY,
                        (
                            false,
                            Some(
                                "blocked:owner_stop" | "provider" | "infra" | "dependency"
                                | "children",
                            ),
                            _,
                        ) => EDIT_HELD_KEEP,
                        _ => EDIT_HELD_OTHER,
                    };
                    rule.apply_task(&mut state)?;
                    state.rev = next_rev;
                    if reopens {
                        state.held_reason = None;
                    } else if *aggregate
                        && !matches!(
                            state.held_reason.as_deref(),
                            Some("blocked:owner_stop" | "provider" | "infra" | "dependency")
                        )
                    {
                        state.held_reason = Some("children".to_owned());
                    }
                    if let Some(resume) = resume {
                        let (attempt, continuation) = resume.as_ref();
                        if !can_resume
                            || attempt.role != AttemptRole::Executor
                            || attempt.task != state.task_id
                            || attempt.r#gen != state.r#gen
                        {
                            return Err(invalid_transition(
                                "held Task edit cannot use this resume",
                            ));
                        }
                        let mut attempt = attempt.clone();
                        attempt.authorized_rev = next_rev;
                        let scope = stop_scope(&attempt, continuation.op_id.clone())?;
                        state.current_attempt = Some(attempt);
                        intents.push(check_continuation(&mut state, &scope, continuation)?);
                    } else if let Some(attempt) = state.current_attempt.as_mut() {
                        if (reopens || attempt.role != AttemptRole::Executor)
                            && matches!(
                                attempt.status,
                                AttemptStatus::Starting | AttemptStatus::Running
                            )
                        {
                            ATTEMPT_STOP.apply(&mut attempt.status)?;
                            intents.push(TaskExecutionIntent::Stop {
                                scope: stop_scope(attempt, stop_op_id.clone())?,
                                reason: "task_edit".to_owned(),
                            });
                        } else if attempt.status == AttemptStatus::Parked {
                            if reopens || attempt.role != AttemptRole::Executor {
                                ATTEMPT_CANCEL_PARKED.apply(&mut attempt.status)?;
                            } else {
                                attempt.authorized_rev = next_rev;
                            }
                        }
                    }
                }
                _ => {
                    return Err(Error::new(
                        ErrorCode::TransitionNotAllowed,
                        format!("Task status {:?} cannot be edited", state.status),
                    ));
                }
            }
        }
        TaskExecutionEvent::LaunchApplied {
            scope,
            native_work,
            now_ms,
            stop_op_id,
        } => {
            if *native_work != NativeWorkEvidence::Observed {
                return Err(invalid_transition(
                    "launch_ok requires observed native work",
                ));
            }
            let cancelled = state.status == TaskStatus::Cancelled;
            let current = validate_current_attempt(&state, scope)?;
            if matches!(
                current.status,
                AttemptStatus::Stopping | AttemptStatus::Stopped | AttemptStatus::Lost
            ) {
                let attempt = current_attempt_mut(&mut state, scope)?;
                attempt.native_work = NativeWorkEvidence::Observed;
                if attempt.status == AttemptStatus::Lost {
                    ATTEMPT_STOP.apply(&mut attempt.status)?;
                    intents.push(TaskExecutionIntent::Stop {
                        scope: stop_scope(attempt, stop_op_id.clone())?,
                        reason: "late_launch_receipt".to_owned(),
                    });
                }
                facts.push(TaskExecutionFact::StopUnknown {
                    scope: scope.clone(),
                });
                return Ok(TaskExecutionTransition {
                    state,
                    intents,
                    facts,
                });
            }
            let deadline_ms = current.deadline_ms;
            let executor = current.role == AttemptRole::Executor;
            let late = (state.status == TaskStatus::Claimed || !executor) && *now_ms >= deadline_ms;
            let stop = {
                let attempt = current_attempt_mut(&mut state, scope)?;
                if attempt.status != AttemptStatus::Starting {
                    return Err(invalid_transition(
                        "launch receipt requires starting Attempt",
                    ));
                }
                attempt.native_work = *native_work;
                if late || cancelled {
                    ATTEMPT_STOP.apply(&mut attempt.status)?;
                    Some(stop_scope(attempt, stop_op_id.clone())?)
                } else {
                    ATTEMPT_LAUNCH_OK.apply(&mut attempt.status)?;
                    None
                }
            };
            if let Some(stop_scope) = stop {
                if executor && late && !cancelled {
                    apply_claim_ttl(&mut state)?;
                }
                intents.push(TaskExecutionIntent::Stop {
                    scope: stop_scope,
                    reason: if cancelled { "cancelled" } else { "claim_ttl" }.to_owned(),
                });
                facts.push(TaskExecutionFact::StopUnknown {
                    scope: scope.clone(),
                });
            } else {
                if executor {
                    LAUNCH_OK.apply_task(&mut state)?;
                    state.launch_failures = 0;
                }
                facts.push(TaskExecutionFact::LaunchApplied {
                    scope: scope.clone(),
                });
            }
        }
        TaskExecutionEvent::ResumeApplied { scope } => {
            let role = validate_current_attempt(&state, scope)?.role;
            if !role.matches_task(state.status, state.held_reason.as_deref())
                || (role == AttemptRole::Executor && state.status != TaskStatus::Running)
            {
                return Err(invalid_transition("Task resume requires running Task"));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.status != AttemptStatus::Starting {
                return Err(invalid_transition(
                    "Task resume requires the same spent starting Attempt",
                ));
            }
            ATTEMPT_LAUNCH_OK.apply(&mut attempt.status)?;
            facts.push(TaskExecutionFact::Resumed {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::ProviderHold { scope, stop_op_id } => {
            PROVIDER_HOLD.apply_task(&mut state)?;
            let attempt = current_attempt_mut(&mut state, scope)?;
            match attempt.status {
                AttemptStatus::Running => {
                    ATTEMPT_STOP.apply(&mut attempt.status)?;
                    intents.push(TaskExecutionIntent::Stop {
                        scope: stop_scope(attempt, stop_op_id.clone())?,
                        reason: "provider_hold".to_owned(),
                    });
                }
                AttemptStatus::Stopping | AttemptStatus::Lost => {}
                _ => {
                    return Err(invalid_transition(
                        "provider Hold requires active custody or its recorded stop",
                    ));
                }
            }
            facts.push(TaskExecutionFact::ProviderHeld {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::ProviderContinue { scope, trial } => {
            if state.held_reason.as_deref() != Some("provider") {
                return Err(invalid_transition(
                    "provider continuation requires held(provider)",
                ));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if !trial
                && attempt.status == AttemptStatus::Lost
                && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
            {
                PROVIDER_RECLAIM.apply_task(&mut state)?;
            } else {
                ATTEMPT_PROVIDER_RESUME.apply(&mut attempt.status)?;
                PROVIDER_CONTINUE.apply_task(&mut state)?;
                intents.push(TaskExecutionIntent::Start {
                    scope: scope.clone(),
                });
            }
            state.held_reason = None;
            facts.push(TaskExecutionFact::ProviderContinued {
                scope: scope.clone(),
                trial: *trial,
            });
        }
        TaskExecutionEvent::ProviderTrialRefused { scope } => {
            PROVIDER_HOLD.apply_task(&mut state)?;
            let attempt = current_attempt_mut(&mut state, scope)?;
            ATTEMPT_PROVIDER_PROBE_ABSENT.apply(&mut attempt.status)?;
            facts.push(TaskExecutionFact::ProviderHeld {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::RetainedRouteBlocked { scope, wait } => {
            ROUTE_WAIT.apply_task(&mut state)?;
            let attempt = current_attempt_mut(&mut state, scope)?;
            ATTEMPT_ROUTE_WAIT.apply(&mut attempt.status)?;
            state.held_reason = Some(wait.reason().into());
            facts.push(TaskExecutionFact::RetainedRouteBlocked {
                scope: scope.clone(),
                wait: *wait,
            });
        }
        TaskExecutionEvent::RetainedRouteRechecked {
            scope,
            provider_held,
        } => {
            if state
                .held_reason
                .as_deref()
                .and_then(TaskRouteWait::from_reason)
                .is_none()
            {
                return Err(invalid_transition(
                    "route recheck requires a retained route wait",
                ));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if *provider_held {
                ROUTE_WAIT_PROVIDER.apply_task(&mut state)?;
                facts.push(TaskExecutionFact::ProviderHeld {
                    scope: scope.clone(),
                });
            } else {
                let adopted = attempt.native_work == NativeWorkEvidence::ConfirmedAbsent;
                ATTEMPT_ROUTE_RESUME.apply(&mut attempt.status)?;
                if adopted {
                    ADOPTED_ROUTE_CONTINUE.apply_task(&mut state)?;
                } else {
                    ROUTE_WAIT_CONTINUE.apply_task(&mut state)?;
                }
                state.held_reason = None;
                intents.push(TaskExecutionIntent::Start {
                    scope: scope.clone(),
                });
                facts.push(TaskExecutionFact::RetainedRouteContinued {
                    scope: scope.clone(),
                });
            }
        }
        TaskExecutionEvent::EnterAnalysis { scope, stop_op_id } => {
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.role != AttemptRole::Executor {
                return Err(invalid_transition("analysis requires the current executor"));
            }
            match attempt.status {
                AttemptStatus::Running | AttemptStatus::Starting => {
                    ATTEMPT_STOP.apply(&mut attempt.status)?;
                    intents.push(TaskExecutionIntent::Stop {
                        scope: stop_scope(attempt, stop_op_id.clone())?,
                        reason: "analysis".into(),
                    });
                }
                AttemptStatus::Parked | AttemptStatus::Stopping => {}
                _ => {
                    return Err(invalid_transition(
                        "analysis lacks executor custody evidence",
                    ));
                }
            }
            state.status = TaskStatus::Held;
            state.held_reason = Some("analysis".into());
        }
        TaskExecutionEvent::AnalysisVerdictAccepted {
            scope,
            stop_op_id,
            gate,
        } => {
            if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some("analysis")
            {
                return Err(invalid_transition(
                    "Task is not awaiting an analysis verdict",
                ));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.role != AttemptRole::Analyst || attempt.status != AttemptStatus::Running {
                return Err(invalid_transition(
                    "analysis verdict requires a running analyst",
                ));
            }
            ATTEMPT_STOP.apply(&mut attempt.status)?;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: "analysis_verdict".to_owned(),
            });
            if let Some(gate) = gate {
                state.held_reason = Some(format!("gate:{gate}"));
            }
        }
        TaskExecutionEvent::AnalysisResolved {
            scope,
            cancelled,
            aggregate,
            resume,
        } => {
            let analyst = validate_current_attempt(&state, scope)?;
            if state.status != TaskStatus::Held
                || state.held_reason.as_deref() != Some("analysis")
                || analyst.role != AttemptRole::Analyst
                || analyst.status != AttemptStatus::Stopped
            {
                return Err(invalid_transition(
                    "analysis verdict requires drained analyst custody",
                ));
            }
            state.held_reason = None;
            state.status = if *cancelled {
                TaskStatus::Cancelled
            } else if *aggregate {
                state.held_reason = Some("children".to_owned());
                TaskStatus::Held
            } else {
                TaskStatus::Ready
            };
            if *cancelled {
                facts.push(TaskExecutionFact::Cancelled {
                    task_id: state.task_id.clone(),
                });
            }
            if let Some((executor, continuation)) = resume {
                if *cancelled
                    || *aggregate
                    || executor.role != AttemptRole::Executor
                    || executor.task != state.task_id
                    || executor.r#gen != state.r#gen
                    || executor.authorized_rev != state.rev
                    || executor.status != AttemptStatus::Parked
                {
                    return Err(invalid_transition(
                        "analysis resume requires the parked executor",
                    ));
                }
                let executor_scope = stop_scope(executor, continuation.op_id.clone())?;
                state.current_attempt = Some(executor.clone());
                state.status = TaskStatus::Running;
                intents.push(check_continuation(
                    &mut state,
                    &executor_scope,
                    continuation,
                )?);
            }
        }
        TaskExecutionEvent::ReviewVerdictAccepted {
            scope,
            stop_op_id,
            approved,
            owner_gate,
            code_candidate,
        } => {
            if state.status != TaskStatus::Review {
                return Err(invalid_transition("Task is not awaiting a review verdict"));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.role != AttemptRole::Reviewer || attempt.status != AttemptStatus::Running {
                return Err(invalid_transition(
                    "review verdict requires a running reviewer",
                ));
            }
            ATTEMPT_STOP.apply(&mut attempt.status)?;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: "review_verdict".to_owned(),
            });
            if *approved {
                state.status = if *owner_gate {
                    state.held_reason = Some("gate:accept_review".to_owned());
                    TaskStatus::Held
                } else {
                    accepted_review_target(*code_candidate)
                };
            }
        }
        TaskExecutionEvent::ReviewRejectionResolved {
            scope,
            has_children,
            escalate,
            resume,
        } => {
            let reviewer = validate_current_attempt(&state, scope)?;
            if state.status != TaskStatus::Review
                || reviewer.role != AttemptRole::Reviewer
                || reviewer.status != AttemptStatus::Stopped
            {
                return Err(invalid_transition(
                    "review rejection requires drained reviewer custody",
                ));
            }
            if *escalate {
                state.status = TaskStatus::Held;
                state.held_reason = Some("analysis".to_owned());
            } else if *has_children {
                state.status = TaskStatus::Held;
                state.held_reason = Some("children".to_owned());
            } else if let Some((executor, continuation)) = resume {
                resume_rejected_executor(&mut state, &mut intents, executor, continuation)?;
            } else {
                state.status = TaskStatus::Ready;
            }
        }
        TaskExecutionEvent::ReportMissing {
            scope,
            stop_op_id,
            review_exhausted,
        } => {
            let current = validate_current_attempt(&state, scope)?;
            if current.status != AttemptStatus::Running {
                return Err(invalid_transition(
                    "Report request requires a running Attempt",
                ));
            }
            let rule = match current.role {
                AttemptRole::Executor => REPORT_RETRY,
                AttemptRole::Reviewer if *review_exhausted => REVIEW_LIMIT,
                AttemptRole::Reviewer => REVIEW_RETRY,
                _ => return Err(invalid_transition("No report due from this Attempt")),
            };
            rule.apply_task(&mut state)?;
            let attempt = current_attempt_mut(&mut state, scope)?;
            ATTEMPT_STOP.apply(&mut attempt.status)?;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: "missing_report".to_owned(),
            });
        }
        TaskExecutionEvent::ReviewExpired {
            scope,
            stop_op_id,
            exhausted,
            runtime_exited,
        } => {
            if state.status != TaskStatus::Review {
                return Err(invalid_transition("Task is not awaiting review"));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.role != AttemptRole::Reviewer
                || !(attempt.status == AttemptStatus::Starting
                    || *runtime_exited && attempt.status == AttemptStatus::Running)
            {
                return Err(invalid_transition(
                    "Only a pending reviewer launch can expire by time",
                ));
            }
            ATTEMPT_STOP.apply(&mut attempt.status)?;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: if *runtime_exited {
                    "review_runtime_exited"
                } else {
                    "review_ttl"
                }
                .to_owned(),
            });
            if *exhausted {
                state.status = TaskStatus::Held;
                state.held_reason = Some("infra".to_owned());
            }
        }
        TaskExecutionEvent::AnalystExpired { scope, stop_op_id } => {
            if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some("analysis")
            {
                return Err(invalid_transition("Task is not awaiting analysis"));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.role != AttemptRole::Analyst
                || !matches!(
                    attempt.status,
                    AttemptStatus::Starting | AttemptStatus::Running
                )
            {
                return Err(invalid_transition(
                    "Analysis TTL requires the live analyst assignment",
                ));
            }
            ATTEMPT_STOP.apply(&mut attempt.status)?;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: "analysis_ttl".to_owned(),
            });
        }
        TaskExecutionEvent::AggregateChildrenDone => {
            if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some("children")
            {
                return Err(invalid_transition(
                    "Task is not awaiting aggregate children",
                ));
            }
            state.status = TaskStatus::Review;
            state.held_reason = None;
            state.current_attempt = None;
        }
        TaskExecutionEvent::AggregateReviewRejected {
            scope,
            stop_op_id,
            analysis,
        } => {
            if state.status != TaskStatus::Review {
                return Err(invalid_transition(
                    "Task is not awaiting an aggregate review verdict",
                ));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.role != AttemptRole::Reviewer || attempt.status != AttemptStatus::Running {
                return Err(invalid_transition(
                    "aggregate review verdict requires a running reviewer",
                ));
            }
            ATTEMPT_STOP.apply(&mut attempt.status)?;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: "review_rejected".to_owned(),
            });
            state.status = TaskStatus::Held;
            state.held_reason = Some(if *analysis { "analysis" } else { "children" }.to_owned());
        }
        TaskExecutionEvent::AggregateAnalysisResolved { scope } => {
            let (role, status) = {
                let analyst = current_attempt_mut(&mut state, scope)?;
                (analyst.role, analyst.status)
            };
            if state.status != TaskStatus::Held
                || state.held_reason.as_deref() != Some("analysis")
                || role != AttemptRole::Analyst
                || status != AttemptStatus::Stopped
            {
                return Err(invalid_transition(
                    "aggregate analysis requires drained analyst custody",
                ));
            }
            state.current_attempt = None;
            state.status = TaskStatus::Held;
            state.held_reason = Some("children".to_owned());
        }
        TaskExecutionEvent::InitialRouteRefused {
            scope,
            adoption_wait,
        } => {
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.role != AttemptRole::Executor {
                return Err(invalid_transition(
                    "initial route refusal requires the executor",
                ));
            }
            attempt.native_work = NativeWorkEvidence::ConfirmedAbsent;
            if let Some(wait) = adoption_wait {
                ATTEMPT_ROUTE_WAIT.apply(&mut attempt.status)?;
                ADOPTED_ROUTE_WAIT.apply_task(&mut state)?;
                state.held_reason = Some(wait.reason().into());
                facts.push(TaskExecutionFact::RetainedRouteBlocked {
                    scope: scope.clone(),
                    wait: *wait,
                });
            } else {
                ATTEMPT_LAUNCH_ABSENT.apply(&mut attempt.status)?;
                LAUNCH_LOCAL_ROUTE.apply_task(&mut state)?;
                facts.push(TaskExecutionFact::LaunchFailed {
                    scope: scope.clone(),
                    class: TaskLaunchFailureClass::LocalRoute,
                });
            }
        }
        TaskExecutionEvent::LaunchRefused {
            scope,
            route_failure,
            permanent,
            auth_required,
            native_work,
            stop_op_id,
            auxiliary_exhausted,
            gate_superseded,
        } => {
            let proven_absent = *native_work == NativeWorkEvidence::ConfirmedAbsent;
            let route_failure = *route_failure || *auth_required;
            let resuming = RESUME_ROUTE.applies(state.status);
            let role = validate_current_attempt(&state, scope)?.role;
            if gate_superseded.is_some()
                && (role != AttemptRole::Executor
                    || !proven_absent
                    || state.status != TaskStatus::Claimed)
            {
                return Err(invalid_transition(
                    "Gate supersession requires a proven unsent executor start",
                ));
            }
            let stop_scope = {
                let attempt = current_attempt_mut(&mut state, scope)?;
                if attempt.status != AttemptStatus::Starting {
                    return Err(invalid_transition(
                        "launch refusal requires starting Attempt",
                    ));
                }
                attempt.native_work = *native_work;
                let auth_resume =
                    resuming && *auth_required && *native_work == NativeWorkEvidence::Observed;
                match (resuming, proven_absent) {
                    (false, true) => ATTEMPT_LAUNCH_ABSENT,
                    (false, false) => ATTEMPT_LAUNCH_UNCERTAIN,
                    (true, false) if auth_resume => ATTEMPT_RESUME_AUTH,
                    (true, true) => ATTEMPT_RESUME_ABSENT,
                    (true, false) => ATTEMPT_RESUME_UNCERTAIN,
                }
                .apply(&mut attempt.status)?;
                if proven_absent || auth_resume {
                    None
                } else {
                    Some(stop_scope(attempt, stop_op_id.clone())?)
                }
            };
            if role == AttemptRole::Reviewer && *auxiliary_exhausted {
                state.status = TaskStatus::Held;
                state.held_reason = Some("infra".to_owned());
            } else if let Some(revocation) = gate_superseded {
                match revocation {
                    ExecutorGateRevocation::Claim => LAUNCH_CLAIM_GATE_STALE,
                    ExecutorGateRevocation::Replacement => LAUNCH_REPLACEMENT_GATE_STALE,
                }
                .apply_task(&mut state)?;
            } else if role == AttemptRole::Executor {
                if !route_failure {
                    state.launch_failures = state.launch_failures.saturating_add(1);
                }
                let at_limit = *permanent || state.launch_infra_trial || state.launch_failures >= 3;
                match (resuming, route_failure, at_limit) {
                    (false, true, _) => LAUNCH_ROUTE,
                    (false, false, false) => LAUNCH_RETRY,
                    (false, false, true) => LAUNCH_LIMIT,
                    (true, true, _) => RESUME_ROUTE,
                    (true, false, false) => RESUME_RETRY,
                    (true, false, true) => RESUME_LIMIT,
                }
                .apply_task(&mut state)?;
            }
            if let Some(stop_scope) = stop_scope {
                intents.push(TaskExecutionIntent::Readback {
                    scope: scope.clone(),
                });
                intents.push(TaskExecutionIntent::Stop {
                    scope: stop_scope,
                    reason: "launch_failed".to_owned(),
                });
            }
            facts.push(TaskExecutionFact::LaunchFailed {
                scope: scope.clone(),
                class: if gate_superseded.is_some() {
                    TaskLaunchFailureClass::GateSuperseded
                } else if route_failure {
                    TaskLaunchFailureClass::Route
                } else {
                    TaskLaunchFailureClass::Other
                },
            });
        }
        TaskExecutionEvent::ClaimTtl { scope, stop_op_id } => {
            if validate_current_attempt_owner(&state, scope)?.role == AttemptRole::Executor {
                apply_claim_ttl(&mut state)?;
            }
            let attempt = current_attempt_mut_owner(&mut state, scope)?;
            if attempt.status != AttemptStatus::Starting {
                return Err(invalid_transition("claim TTL requires starting Attempt"));
            }
            ATTEMPT_STOP.apply(&mut attempt.status)?;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: "claim_ttl".to_owned(),
            });
            facts.push(TaskExecutionFact::StopUnknown {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::ManagerPlan { scope, stop_op_id }
        | TaskExecutionEvent::ManagerFinished { scope, stop_op_id } => {
            if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some("children")
            {
                return Err(invalid_transition("Task is not waiting for a manager plan"));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.role != AttemptRole::Manager
                || !matches!(
                    attempt.status,
                    AttemptStatus::Starting | AttemptStatus::Running
                )
            {
                return Err(invalid_transition("plan author is not the current manager"));
            }
            ATTEMPT_STOP.apply(&mut attempt.status)?;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: if matches!(event, TaskExecutionEvent::ManagerPlan { .. }) {
                    "manager_plan"
                } else {
                    "manager_finished_without_plan"
                }
                .into(),
            });
        }
        TaskExecutionEvent::Cancel { expected_rev, .. } if defer(*expected_rev) && !publication => {
            CANCEL_INTEGRATION.apply_task(&mut state)?;
            state.pending_cancel = true;
        }
        TaskExecutionEvent::Cancel {
            expected_rev,
            stop_op_id,
        } => {
            if *expected_rev != state.rev
                || matches!(state.status, TaskStatus::Done | TaskStatus::Cancelled)
            {
                return Err(invalid_transition(
                    "cancel revision or Task status is stale",
                ));
            }
            let closed_park = matches!(hold, Some("provider" | "blocked:owner_stop"));
            match state.status {
                TaskStatus::Held => CANCEL_HELD.apply_task(&mut state)?,
                _ => CANCEL.apply_task(&mut state)?,
            }
            state.pending_cancel = false;
            if let Some(attempt) = state.current_attempt.as_mut() {
                if closed_park && ATTEMPT_CANCEL_PARKED.applies(attempt.status) {
                    ATTEMPT_CANCEL_PARKED.apply(&mut attempt.status)?;
                } else if ATTEMPT_STOP.applies(attempt.status) {
                    ATTEMPT_STOP.apply(&mut attempt.status)?;
                    intents.push(TaskExecutionIntent::Stop {
                        scope: stop_scope(attempt, stop_op_id.clone())?,
                        reason: "cancel".to_owned(),
                    });
                }
            }
            facts.push(TaskExecutionFact::Cancelled {
                task_id: state.task_id.clone(),
            });
        }
        TaskExecutionEvent::OwnerStop {
            expected_rev,
            stop_op_id,
        } => {
            if *expected_rev != state.rev {
                return Err(invalid_transition("Task revision changed before pause"));
            }
            if state.held_reason.as_deref() != Some("blocked:owner_stop") {
                let rule = if state.status == TaskStatus::Held {
                    OWNER_STOP_HELD
                } else {
                    OWNER_STOP_ACTIVE
                };
                rule.apply_task(&mut state)?;
                if let Some(attempt) = state.current_attempt.as_mut().filter(|attempt| {
                    matches!(
                        attempt.status,
                        AttemptStatus::Starting | AttemptStatus::Running
                    ) || (attempt.status == AttemptStatus::Lost
                        && attempt.native_work != NativeWorkEvidence::ConfirmedAbsent)
                }) {
                    ATTEMPT_STOP.apply(&mut attempt.status)?;
                    intents.push(TaskExecutionIntent::Stop {
                        scope: stop_scope(attempt, stop_op_id.clone())?,
                        reason: "owner_stop".to_owned(),
                    });
                }
            }
        }
        TaskExecutionEvent::OwnerResume {
            expected_rev,
            target,
            held_reason,
            resume,
        } => {
            let executor_wait = state.executor_blocked();
            if *expected_rev != state.rev
                || (publication
                    && !matches!(
                        (target, held_reason, resume),
                        (TaskStatus::Queued | TaskStatus::Ready, None, None)
                    ))
                || (!publication
                    && !executor_wait
                    && state.held_reason.as_deref() != Some("blocked:owner_stop"))
                || (executor_wait
                    && !matches!(
                        (target, held_reason, resume),
                        (TaskStatus::Ready, None, None) | (TaskStatus::Running, None, Some(_))
                    ))
            {
                return Err(invalid_transition(
                    "Task has no resumable Owner hold at this revision",
                ));
            }
            let rule = match (target, held_reason, resume) {
                (TaskStatus::Held, Some(reason), None) if reason != "blocked:owner_stop" => {
                    OWNER_RESUME_HELD
                }
                (TaskStatus::Ready, None, None) => OWNER_RESUME_READY,
                (TaskStatus::Running, None, Some((scope, continuation))) => {
                    intents.push(check_continuation(&mut state, scope, continuation)?);
                    OWNER_RESUME_RUNNING
                }
                (TaskStatus::Checking, None, None) => OWNER_RESUME_CHECKING,
                (TaskStatus::Review, None, None) => OWNER_RESUME_REVIEW,
                (TaskStatus::Queued, None, None) => OWNER_RESUME_QUEUED,
                _ => return Err(invalid_transition("Invalid Task stage after Owner resume")),
            };
            rule.apply_task(&mut state)?;
            state.held_reason.clone_from(held_reason);
            if state.status == TaskStatus::Ready
                && let Some(attempt) = state
                    .current_attempt
                    .as_mut()
                    .filter(|a| a.status == AttemptStatus::Parked)
            {
                ATTEMPT_OWNER_RELEASE_PARK.apply(&mut attempt.status)?;
            }
        }
        TaskExecutionEvent::StopConfirmed {
            scope,
            native_work,
            now_ms,
            retry_start_op_id,
        } => {
            let retry = retry_start_op_id.is_some();
            let owner_pause = state.status == TaskStatus::Held
                && state.held_reason.as_deref() == Some("blocked:owner_stop");
            let executor_blocked = state.executor_blocked();
            let parked_hold = state.status == TaskStatus::Held
                && matches!(
                    state.held_reason.as_deref(),
                    Some("provider" | "analysis" | "blocked:owner_stop")
                );
            let current = validate_current_attempt(&state, scope)?;
            let deadline_ms = current.deadline_ms;
            let retry_allowed = state.status == TaskStatus::Running
                || (current
                    .role
                    .matches_task(state.status, state.held_reason.as_deref())
                    && *now_ms < deadline_ms);
            if retry && !retry_allowed {
                return Err(invalid_transition(
                    "same-Attempt restart is no longer authorized",
                ));
            }
            let start_scope = {
                let attempt = current_attempt_mut(&mut state, scope)?;
                if !matches!(
                    attempt.status,
                    AttemptStatus::Stopping | AttemptStatus::Lost
                ) {
                    return Err(invalid_transition(
                        "stop confirmation requires stopping Attempt",
                    ));
                }
                // The Store has proven process exit. Native work evidence is
                // a separate accounting fact and may still be unknown.
                attempt.native_work = match (attempt.native_work, *native_work) {
                    (NativeWorkEvidence::Observed, _) => NativeWorkEvidence::Observed,
                    (previous, NativeWorkEvidence::NotObserved) => previous,
                    (_, observed) => observed,
                };
                let start_scope = if let Some(start_op_id) = retry_start_op_id {
                    let next = CommandScope {
                        op_id: start_op_id.clone(),
                        task: attempt.task.clone(),
                        rev: attempt.authorized_rev,
                        r#gen: attempt.r#gen,
                        attempt_id: attempt.id.clone(),
                    };
                    next.validate()?;
                    Some(next)
                } else {
                    None
                };
                let rule = if start_scope.is_some() {
                    ATTEMPT_RETRY
                } else if executor_blocked
                    && attempt.role == AttemptRole::Executor
                    && *native_work == NativeWorkEvidence::Observed
                {
                    ATTEMPT_RESULT_PARK
                } else if parked_hold && attempt.role == AttemptRole::Executor {
                    if owner_pause {
                        ATTEMPT_OWNER_PARK
                    } else {
                        ATTEMPT_PROVIDER_PARK
                    }
                } else if ATTEMPT_GONE.applies(attempt.status) {
                    ATTEMPT_GONE
                } else {
                    ATTEMPT_EXIT
                };
                rule.apply(&mut attempt.status)?;
                start_scope
            };
            if let Some(start_scope) = start_scope {
                intents.push(TaskExecutionIntent::Start { scope: start_scope });
            }
            facts.push(TaskExecutionFact::StopConfirmed {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::StopTimeout { scope } => {
            let attempt = current_attempt_mut_owner(&mut state, scope)?;
            if attempt.status != AttemptStatus::Stopping {
                return Err(invalid_transition("stop timeout requires stopping Attempt"));
            }
            ATTEMPT_TIMEOUT.apply(&mut attempt.status)?;
            // Missing stop proof cannot erase observed work or prevent proof
            // of an unsent start. Lost + confirmed_absent would release custody.
            if attempt.native_work == NativeWorkEvidence::ConfirmedAbsent {
                attempt.native_work = NativeWorkEvidence::NotObserved;
            }
            facts.push(TaskExecutionFact::StopUnknown {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::Recover {
            scope,
            now_ms,
            evidence,
            stop_op_id,
        } => {
            let cancelled = state.status == TaskStatus::Cancelled;
            let current = validate_current_attempt_owner(&state, scope)?;
            let executor = current.role == AttemptRole::Executor;
            let expired = (state.status == TaskStatus::Claimed || !executor)
                && *now_ms >= current.deadline_ms;
            let attempt_status = current.status;
            if attempt_status != AttemptStatus::Starting
                && !(current
                    .role
                    .matches_task(state.status, state.held_reason.as_deref())
                    && attempt_status == AttemptStatus::Running)
            {
                return Err(invalid_transition(
                    "start recovery requires starting Attempt",
                ));
            }
            if expired || cancelled {
                if executor && expired && !cancelled {
                    apply_claim_ttl(&mut state)?;
                }
                let stop_scope = {
                    let attempt = current_attempt_mut_owner(&mut state, scope)?;
                    attempt.native_work = match evidence {
                        RecoveryEvidence::Found => attempt.native_work,
                        RecoveryEvidence::ConfirmedAbsent => NativeWorkEvidence::ConfirmedAbsent,
                        RecoveryEvidence::Unknown
                            if attempt.native_work == NativeWorkEvidence::Observed =>
                        {
                            NativeWorkEvidence::Observed
                        }
                        RecoveryEvidence::Unknown => NativeWorkEvidence::Unknown,
                    };
                    ATTEMPT_STOP.apply(&mut attempt.status)?;
                    stop_scope(attempt, stop_op_id.clone())?
                };
                intents.push(TaskExecutionIntent::Stop {
                    scope: stop_scope,
                    reason: if cancelled { "cancel" } else { "claim_ttl" }.to_owned(),
                });
                if matches!(evidence, RecoveryEvidence::Unknown) {
                    intents.push(TaskExecutionIntent::Readback {
                        scope: scope.clone(),
                    });
                }
                facts.push(TaskExecutionFact::StopUnknown {
                    scope: scope.clone(),
                });
            } else {
                match evidence {
                    RecoveryEvidence::Found => {
                        let attempt = current_attempt_mut_owner(&mut state, scope)?;
                        ATTEMPT_STOP.apply(&mut attempt.status)?;
                        let stop_scope = stop_scope(attempt, stop_op_id.clone())?;
                        intents.push(TaskExecutionIntent::Stop {
                            scope: stop_scope,
                            reason: "recovery_reap".to_owned(),
                        });
                        facts.push(TaskExecutionFact::StopUnknown {
                            scope: scope.clone(),
                        });
                    }
                    RecoveryEvidence::ConfirmedAbsent => {
                        let task_running = state.status == TaskStatus::Running
                            || attempt_status == AttemptStatus::Running;
                        let attempt = current_attempt_mut_owner(&mut state, scope)?;
                        attempt.native_work = NativeWorkEvidence::ConfirmedAbsent;
                        if task_running {
                            ATTEMPT_RESUME_GONE.apply(&mut attempt.status)?;
                        } else {
                            intents.push(TaskExecutionIntent::Start {
                                scope: scope.clone(),
                            });
                        }
                    }
                    RecoveryEvidence::Unknown => {
                        let attempt = current_attempt_mut_owner(&mut state, scope)?;
                        attempt.native_work = NativeWorkEvidence::Unknown;
                    }
                }
            }
        }
    }
    Ok(TaskExecutionTransition {
        state,
        intents,
        facts,
    })
}

fn current_attempt_mut<'a>(
    state: &'a mut TaskExecutionState,
    scope: &CommandScope,
) -> Result<&'a mut TaskAttempt> {
    scope.validate()?;
    let attempt = state
        .current_attempt
        .as_mut()
        .ok_or_else(|| invalid_transition("Task has no current Attempt"))?;
    scope.validate_for(attempt)?;
    Ok(attempt)
}

fn current_attempt_mut_owner<'a>(
    state: &'a mut TaskExecutionState,
    scope: &CommandScope,
) -> Result<&'a mut TaskAttempt> {
    scope.validate()?;
    let attempt = state
        .current_attempt
        .as_mut()
        .ok_or_else(|| invalid_transition("Task has no current Attempt"))?;
    scope.validate_owner(attempt)?;
    Ok(attempt)
}

fn validate_current_attempt<'a>(
    state: &'a TaskExecutionState,
    scope: &CommandScope,
) -> Result<&'a TaskAttempt> {
    scope.validate()?;
    let attempt = state
        .current_attempt
        .as_ref()
        .ok_or_else(|| invalid_transition("Task has no current Attempt"))?;
    scope.validate_for(attempt)?;
    Ok(attempt)
}

fn validate_current_attempt_owner<'a>(
    state: &'a TaskExecutionState,
    scope: &CommandScope,
) -> Result<&'a TaskAttempt> {
    scope.validate()?;
    let attempt = state
        .current_attempt
        .as_ref()
        .ok_or_else(|| invalid_transition("Task has no current Attempt"))?;
    scope.validate_owner(attempt)?;
    Ok(attempt)
}

fn edit_scope(state: &TaskExecutionState, rev: i64, op_id: String) -> Result<CommandScope> {
    let attempt = state
        .current_attempt
        .as_ref()
        .ok_or_else(|| invalid_transition("Task has no current Attempt"))?;
    let scope = CommandScope {
        op_id,
        task: state.task_id.clone(),
        rev,
        r#gen: attempt.r#gen,
        attempt_id: attempt.id.clone(),
    };
    scope.validate()?;
    Ok(scope)
}

fn apply_claim_ttl(state: &mut TaskExecutionState) -> Result<()> {
    state.launch_failures = state.launch_failures.saturating_add(1);
    let rule = if state.launch_infra_trial || state.launch_failures >= 3 {
        CLAIM_TTL_LIMIT
    } else {
        CLAIM_TTL_RETRY
    };
    rule.apply_task(state)
}

fn stop_scope(attempt: &TaskAttempt, op_id: String) -> Result<CommandScope> {
    let scope = CommandScope {
        op_id,
        task: attempt.task.clone(),
        rev: attempt.authorized_rev,
        r#gen: attempt.r#gen,
        attempt_id: attempt.id.clone(),
    };
    scope.validate()?;
    Ok(scope)
}

fn require_review_gate(state: &TaskExecutionState) -> Result<()> {
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("gate:accept_review")
    {
        return Err(invalid_transition("Task has no pending review Gate"));
    }
    Ok(())
}

fn accepted_review_target(code_candidate: bool) -> TaskStatus {
    if code_candidate {
        TaskStatus::Queued
    } else {
        TaskStatus::Done
    }
}

fn resume_rejected_executor(
    state: &mut TaskExecutionState,
    intents: &mut Vec<TaskExecutionIntent>,
    executor: &TaskAttempt,
    continuation: &TaskCheckContinuation,
) -> Result<()> {
    if executor.role != AttemptRole::Executor
        || executor.task != state.task_id
        || executor.r#gen != state.r#gen
        || executor.authorized_rev != state.rev
        || executor.status != AttemptStatus::Parked
    {
        return Err(invalid_transition(
            "Rejection continuation requires the parked executor",
        ));
    }
    let scope = stop_scope(executor, continuation.op_id.clone())?;
    state.current_attempt = Some(executor.clone());
    state.status = TaskStatus::Running;
    intents.push(check_continuation(state, &scope, continuation)?);
    Ok(())
}

fn check_continuation(
    state: &mut TaskExecutionState,
    scope: &CommandScope,
    continuation: &TaskCheckContinuation,
) -> Result<TaskExecutionIntent> {
    let attempt = current_attempt_mut(state, scope)?;
    if !ATTEMPT_RESULT_RESUME.applies(attempt.status) {
        return Err(invalid_transition(
            "result continuation requires a parked Attempt",
        ));
    }
    ATTEMPT_RESULT_RESUME.apply(&mut attempt.status)?;
    Ok(TaskExecutionIntent::Continue {
        scope: stop_scope(attempt, continuation.op_id.clone())?,
        text: continuation.text.clone(),
    })
}

fn invalid_transition(message: &'static str) -> Error {
    Error::new(ErrorCode::Invalid, message)
}

//! Pure execution-scope, Task Attempt, and claim/start lifecycle types.
//!
//! Store owns persistence and admission facts; this module owns deterministic
//! validation and transitions only.

use crate::api::TaskStatus;
use crate::{AcceptedRouteBinding, Error, ErrorCode, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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
            } if !task_id.trim().is_empty() && !attempt_id.trim().is_empty() && *r#gen > 0 => {
                Ok(())
            }
            _ => Err(Error::new(ErrorCode::Invalid, "invalid execution scope")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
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
        if self.rev <= 0 || self.r#gen <= 0 {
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
        if self.task != attempt.task || self.r#gen != attempt.r#gen || self.attempt_id != attempt.id
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task command scope does not match its Attempt",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptRole {
    Executor,
    Reviewer,
    Analyst,
    Manager,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetCharge {
    Reserved,
    Spent,
    Released,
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
    /// Attempt ordinal and Task generation are the same monotone number.
    pub n: i64,
    pub r#gen: i64,
    pub authorized_rev: i64,
    pub budget_charge: BudgetCharge,
    pub route_binding: AcceptedRouteBinding,
    pub deadline_ms: i64,
    pub status: AttemptStatus,
    pub native_work: NativeWorkEvidence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimBlockerReason {
    Definition,
    RouteQualification,
    PriorCustody,
    Dependencies,
    Scope,
    Budget,
    Capacity,
    Hold,
    QueuePressure,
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
    pub attempts_left: i64,
    pub route_binding: Option<AcceptedRouteBinding>,
    pub blockers: Vec<ClaimBlocker>,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskExecutionState {
    pub task_id: String,
    pub status: TaskStatus,
    pub rev: i64,
    pub r#gen: i64,
    pub attempts_left: i64,
    pub launch_failures: u32,
    pub held_reason: Option<String>,
    pub current_attempt: Option<TaskAttempt>,
    pub pending_cancel: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskExecutionEvent {
    Claim(ClaimFacts),
    Edit {
        expected_rev: i64,
        unmet_dependency: Option<String>,
        scope_conflict: Option<String>,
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
    LaunchRefused {
        scope: CommandScope,
        route_failure: bool,
        native_work: NativeWorkEvidence,
        stop_op_id: String,
    },
    ClaimTtl {
        scope: CommandScope,
        stop_op_id: String,
    },
    Cancel {
        expected_rev: i64,
        stop_op_id: String,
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
pub enum RecoveryEvidence {
    Found,
    ConfirmedAbsent,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskEditRuntime {
    ReplacePlanned { op_id: String },
    AwaitStart,
    Existing { op_id: String },
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskExecutionIntent {
    Start { scope: CommandScope },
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
    Route,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskExecutionTransition {
    pub state: TaskExecutionState,
    pub intents: Vec<TaskExecutionIntent>,
    pub facts: Vec<TaskExecutionFact>,
}

/// Apply one claim/start/cancel/custody event without IO.
pub fn reduce_task_execution(
    current: &TaskExecutionState,
    event: &TaskExecutionEvent,
) -> Result<TaskExecutionTransition> {
    let mut state = current.clone();
    let mut intents = Vec::new();
    let mut facts = Vec::new();
    match event {
        TaskExecutionEvent::Claim(claim) => {
            if claim.task_id != state.task_id
                || claim.expected_rev != state.rev
                || state.r#gen.checked_add(1) != Some(claim.next_gen)
                || state.status != TaskStatus::Ready
                || claim.attempts_left != state.attempts_left
            {
                return Err(invalid_transition("claim facts do not match current Task"));
            }
            if !claim.blockers.is_empty() {
                facts.push(TaskExecutionFact::ClaimRefused {
                    blockers: claim.blockers.clone(),
                });
            } else {
                if state.current_attempt.as_ref().is_some_and(|attempt| {
                    !matches!(attempt.status, AttemptStatus::Stopped)
                        && !(attempt.status == AttemptStatus::Lost
                            && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent)
                }) {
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
                if claim.attempt_id.trim().is_empty()
                    || claim.claim_deadline_ms <= claim.now_ms
                    || state.attempts_left <= 0
                {
                    return Err(invalid_transition("claim cannot reserve this Attempt"));
                }
                let attempt = TaskAttempt {
                    id: claim.attempt_id.clone(),
                    task: claim.task_id.clone(),
                    role: AttemptRole::Executor,
                    n: claim.next_gen,
                    r#gen: claim.next_gen,
                    authorized_rev: claim.expected_rev,
                    budget_charge: BudgetCharge::Reserved,
                    route_binding: route_binding.clone(),
                    deadline_ms: claim.claim_deadline_ms,
                    status: AttemptStatus::Starting,
                    native_work: NativeWorkEvidence::NotObserved,
                };
                state.status = TaskStatus::Claimed;
                state.r#gen = claim.next_gen;
                state.attempts_left -= 1;
                state.current_attempt = Some(attempt);
                facts.push(TaskExecutionFact::Claimed {
                    scope: scope.clone(),
                });
                intents.push(TaskExecutionIntent::Start { scope });
            }
        }
        TaskExecutionEvent::Edit {
            expected_rev,
            unmet_dependency,
            scope_conflict,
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
            if let Some(task_id) = scope_conflict {
                return Err(Error::new(
                    ErrorCode::ScopeConflict,
                    format!("Task edit conflicts with active writer Task {task_id}"),
                ));
            }
            let next_rev = state
                .rev
                .checked_add(1)
                .ok_or_else(|| Error::new(ErrorCode::Unavailable, "Task revision limit reached"))?;
            match state.status {
                TaskStatus::Ready => {
                    if runtime.is_some() {
                        return Err(Error::new(
                            ErrorCode::TransitionNotAllowed,
                            "ready Task edit cannot carry runtime state",
                        ));
                    }
                    state.rev = next_rev;
                }
                TaskStatus::Claimed | TaskStatus::Running => {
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
                if attempt.budget_charge == BudgetCharge::Reserved {
                    attempt.budget_charge = BudgetCharge::Spent;
                }
                if attempt.status == AttemptStatus::Lost {
                    attempt.status = AttemptStatus::Stopping;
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
            let late = state.status == TaskStatus::Claimed && *now_ms >= deadline_ms;
            let stop = {
                let attempt = current_attempt_mut(&mut state, scope)?;
                if attempt.status != AttemptStatus::Starting {
                    return Err(invalid_transition(
                        "launch receipt requires starting Attempt",
                    ));
                }
                attempt.native_work = *native_work;
                if attempt.budget_charge == BudgetCharge::Reserved {
                    attempt.budget_charge = BudgetCharge::Spent;
                }
                if late || cancelled {
                    attempt.status = AttemptStatus::Stopping;
                    Some(stop_scope(attempt, stop_op_id.clone())?)
                } else {
                    attempt.status = AttemptStatus::Running;
                    None
                }
            };
            if let Some(stop_scope) = stop {
                if late && !cancelled {
                    apply_claim_ttl(&mut state);
                }
                intents.push(TaskExecutionIntent::Stop {
                    scope: stop_scope,
                    reason: if cancelled { "cancelled" } else { "claim_ttl" }.to_owned(),
                });
                facts.push(TaskExecutionFact::StopUnknown {
                    scope: scope.clone(),
                });
            } else {
                state.status = TaskStatus::Running;
                state.launch_failures = 0;
                facts.push(TaskExecutionFact::LaunchApplied {
                    scope: scope.clone(),
                });
            }
        }
        TaskExecutionEvent::ResumeApplied { scope } => {
            if state.status != TaskStatus::Running {
                return Err(invalid_transition("Task resume requires running Task"));
            }
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.status != AttemptStatus::Starting
                || attempt.budget_charge != BudgetCharge::Spent
            {
                return Err(invalid_transition(
                    "Task resume requires the same spent starting Attempt",
                ));
            }
            attempt.status = AttemptStatus::Running;
            facts.push(TaskExecutionFact::Resumed {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::LaunchRefused {
            scope,
            route_failure,
            native_work,
            stop_op_id,
        } => {
            let proven_absent = *native_work == NativeWorkEvidence::ConfirmedAbsent;
            let (refund, stop_scope) = {
                let attempt = current_attempt_mut(&mut state, scope)?;
                if attempt.status != AttemptStatus::Starting {
                    return Err(invalid_transition(
                        "launch refusal requires starting Attempt",
                    ));
                }
                attempt.native_work = *native_work;
                attempt.status = if proven_absent {
                    AttemptStatus::Lost
                } else {
                    AttemptStatus::Stopping
                };
                let refund = proven_absent && attempt.budget_charge == BudgetCharge::Reserved;
                if refund {
                    attempt.budget_charge = BudgetCharge::Released;
                }
                let stop_scope = if proven_absent {
                    None
                } else {
                    Some(stop_scope(attempt, stop_op_id.clone())?)
                };
                (refund, stop_scope)
            };
            if refund {
                state.attempts_left = state.attempts_left.saturating_add(1);
            }
            if !route_failure {
                state.launch_failures = state.launch_failures.saturating_add(1);
            }
            if *route_failure {
                state.held_reason = Some("provider".to_owned());
                state.status = TaskStatus::Held;
            } else if state.launch_failures >= 3 {
                state.held_reason = Some("infra".to_owned());
                state.status = TaskStatus::Held;
            } else {
                state.status = TaskStatus::Ready;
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
                class: if *route_failure {
                    TaskLaunchFailureClass::Route
                } else {
                    TaskLaunchFailureClass::Other
                },
            });
        }
        TaskExecutionEvent::ClaimTtl { scope, stop_op_id } => {
            validate_current_attempt_owner(&state, scope)?;
            apply_claim_ttl(&mut state);
            let attempt = current_attempt_mut_owner(&mut state, scope)?;
            if attempt.status != AttemptStatus::Starting {
                return Err(invalid_transition("claim TTL requires starting Attempt"));
            }
            attempt.status = AttemptStatus::Stopping;
            intents.push(TaskExecutionIntent::Stop {
                scope: stop_scope(attempt, stop_op_id.clone())?,
                reason: "claim_ttl".to_owned(),
            });
            facts.push(TaskExecutionFact::StopUnknown {
                scope: scope.clone(),
            });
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
            state.status = TaskStatus::Cancelled;
            state.pending_cancel = false;
            if let Some(attempt) = state.current_attempt.as_mut()
                && matches!(
                    attempt.status,
                    AttemptStatus::Starting
                        | AttemptStatus::Running
                        | AttemptStatus::Parked
                        | AttemptStatus::Lost
                )
            {
                attempt.status = AttemptStatus::Stopping;
                let scope = stop_scope(attempt, stop_op_id.clone())?;
                intents.push(TaskExecutionIntent::Stop {
                    scope,
                    reason: "cancel".to_owned(),
                });
            }
            facts.push(TaskExecutionFact::Cancelled {
                task_id: state.task_id.clone(),
            });
        }
        TaskExecutionEvent::StopConfirmed {
            scope,
            native_work,
            now_ms,
            retry_start_op_id,
        } => {
            let retry = retry_start_op_id.is_some();
            let deadline_ms = validate_current_attempt(&state, scope)?.deadline_ms;
            let retry_allowed = state.status == TaskStatus::Running
                || (state.status == TaskStatus::Claimed && *now_ms < deadline_ms);
            if retry && !retry_allowed {
                return Err(invalid_transition(
                    "same-Attempt restart is no longer authorized",
                ));
            }
            let (refund, start_scope) = {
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
                let refund = attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
                    && attempt.budget_charge == BudgetCharge::Reserved
                    && !retry;
                if refund {
                    attempt.budget_charge = BudgetCharge::Released;
                } else if attempt.native_work == NativeWorkEvidence::Observed
                    && attempt.budget_charge == BudgetCharge::Reserved
                {
                    attempt.budget_charge = BudgetCharge::Spent;
                }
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
                attempt.status = if start_scope.is_some() {
                    AttemptStatus::Starting
                } else {
                    AttemptStatus::Stopped
                };
                (refund, start_scope)
            };
            if refund {
                state.attempts_left = state.attempts_left.saturating_add(1);
            }
            if let Some(start_scope) = start_scope {
                intents.push(TaskExecutionIntent::Start { scope: start_scope });
            }
            facts.push(TaskExecutionFact::StopConfirmed {
                scope: scope.clone(),
            });
        }
        TaskExecutionEvent::StopTimeout { scope } => {
            let attempt = current_attempt_mut(&mut state, scope)?;
            if attempt.status != AttemptStatus::Stopping {
                return Err(invalid_transition("stop timeout requires stopping Attempt"));
            }
            attempt.status = AttemptStatus::Lost;
            attempt.native_work = NativeWorkEvidence::Unknown;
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
            let deadline_ms = validate_current_attempt_owner(&state, scope)?.deadline_ms;
            let expired = state.status == TaskStatus::Claimed && *now_ms >= deadline_ms;
            let attempt_status = validate_current_attempt_owner(&state, scope)?.status;
            if attempt_status != AttemptStatus::Starting
                && !(state.status == TaskStatus::Running
                    && attempt_status == AttemptStatus::Running)
            {
                return Err(invalid_transition(
                    "start recovery requires starting Attempt",
                ));
            }
            if expired || cancelled {
                if expired && !cancelled {
                    apply_claim_ttl(&mut state);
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
                    attempt.status = AttemptStatus::Stopping;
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
                        attempt.status = AttemptStatus::Stopping;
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
                        let task_running = state.status == TaskStatus::Running;
                        let attempt = current_attempt_mut_owner(&mut state, scope)?;
                        attempt.native_work = NativeWorkEvidence::ConfirmedAbsent;
                        if task_running {
                            attempt.status = AttemptStatus::Lost;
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

fn apply_claim_ttl(state: &mut TaskExecutionState) {
    state.launch_failures = state.launch_failures.saturating_add(1);
    state.status = if state.launch_failures >= 3 {
        state.held_reason = Some("infra".to_owned());
        TaskStatus::Held
    } else {
        TaskStatus::Ready
    };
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

fn invalid_transition(message: &'static str) -> Error {
    Error::new(ErrorCode::Invalid, message)
}

//! Durable Task Attempt execution, runtime outbox and recovery custody.

use super::tasks::{
    CYBER_POLICY_ROUTE_WAIT, CYBER_POLICY_WAIT, INFRA_TASK_CUSTODY_OPEN, LEGACY_LOCAL_INFRA_KIND,
    TASK_CYBER_POLICY_REFUSED, TASK_INFRA_PROBES, TASK_INTEGRATION_RETRY_READY,
    TASK_LOCAL_INFRA_RETRIES, TaskAdmission, TaskAdmissionOutcome, enum_text,
    insert_task_admission_tx, latest_task_cyber_policy_refusal_on, replay, task_summary,
};
use super::*;

// Reader v2 cannot resume transferred custody or an active restart-clean
// Workspace release. Keep both writes retryable until reader v3 is deployed.
pub(crate) const TASK_WORKSPACE_READER_V3_WRITES_ENABLED: bool = false;

// A rollback-safe active release has no scheduler deadline until reader v3
// writes are enabled. Terminal Task cleanup remains available on reader v2.
const TASK_WORKSPACE_CLEANUP_WAKE_ALLOWED: &str = if TASK_WORKSPACE_READER_V3_WRITES_ENABLED {
    "1"
} else {
    "task_id IN (SELECT id FROM tasks WHERE status IN ('done','cancelled'))"
};

pub(crate) const REMOTE_IMPORT_WORK: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    JOIN task_remote_runtimes rr ON rr.swarm_task_id=t.id
    WHERE (t.status='running' OR (t.status='held' AND t.held_reason='infra:cloud_import'))
      AND t.result IS NULL
      AND rr.terminal_id IS NOT NULL AND rr.state_class='terminal_ok' AND rr.orphan=0
      AND rr.result_branch IS NOT NULL AND rr.result_oid IS NOT NULL
      AND t.rev=rr.rev AND t.gen=rr.gen AND t.current_attempt_id=rr.attempt_id
      AND a.status='stopped' AND a.role='executor' AND a.native_work='observed'";

mod admission_gate;
mod analysis;
pub(crate) use analysis::accepted_code_review_on;
mod corrections;
mod detector;
mod infra;
mod owner_control;
mod remote;
pub(crate) use remote::load_remote_runtime_on;
mod turn_control;
pub(crate) use analysis::enter_task_analysis_tx;
pub use analysis::{TaskAnalysisAdmission, TaskAnalysisRoute, verdict_assignment_unavailable};
pub use corrections::TaskCorrectionReadback;
pub(super) use corrections::settle_task_input_corrections;
pub(super) use detector::record_task_turn_observation_tx;
pub use detector::{TaskDetectorSteer, TaskStopCallback, TaskStopDecision, TaskTurnCapture};
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, ClaimBlocker, ClaimBlockerReason, ClaimFacts,
    CommandScope, NativeWorkEvidence, ProcessIdentity, TaskAttempt, TaskEditRuntime,
    TaskExecutionEvent, TaskExecutionFact, TaskExecutionIntent, TaskExecutionState, TaskFactKind,
    TaskFactReceipt, TaskFactRequest, WorkspacePreparationInput,
    api::{
        ProjectRegistrationView, RouteExecutableIdentity, RouteQualificationBinding,
        RouteQualificationStatus, TaskAdoptRequest, TaskAdoptResponse, TaskAdoptionState,
        TaskCancelRequest, TaskCreateRequest, TaskDefinition, TaskEditRequest,
        TaskGateDecisionRequest, TaskGateSubject, TaskGateView, TaskManagerStartRequest,
        TaskManagerStartResponse, TaskMode, TaskMutationResponse, TaskPlanChild, TaskPlanRequest,
        TaskPlanResponse, TaskPlanSection, TaskPlanStatus, TaskStatus, WorkflowDefinition,
    },
    reduce_task_execution,
};

pub enum TaskRevisionOutcome<'a> {
    Acknowledged(&'a eliot_core::TaskRevisionAck),
    Absent,
    AccountRefused,
}

impl Store {
    /// Project the Owner wait of a Task whose executor route set is empty.
    /// A cyber-policy refusal names no Hold, so its wait is the Task's own.
    pub fn activate_task_provider_wait(&mut self, task: &str, now: i64) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            if let Some(refusal) = super::tasks::task_cyber_policy_wait_on(tx, task)? {
                let wait = if refusal.r#final {
                    CYBER_POLICY_WAIT
                } else {
                    CYBER_POLICY_ROUTE_WAIT
                };
                super::tasks::sync_task_wait_tx(tx, task, Some(wait), now)?;
                return Ok(Vec::new());
            }
            provider_holds::activate_task_provider_wait_tx(tx, task, now)
        })
    }
}

fn settle_remote_start_intent_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    state: &str,
    reason: Option<&str>,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_runtime_intents SET state=?2,reason=COALESCE(?3,reason),updated_at=?4
         WHERE op_id=?1 AND scope_json=?5 AND kind='start' AND state IN ('sending','unknown','applied')",
        params![scope.op_id,state,reason,now,encode_json(scope)?],
    ));
    Ok(())
}

fn retain_remote_control_intents_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_runtime_intents SET state='unknown',reason=COALESCE(reason,'remote_orphaned'),updated_at=?4
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
           AND kind IN ('stop','revision_changed') AND state IN ('planned','sending','unknown')",
        params![scope.task,scope.r#gen,scope.attempt_id,now],
    ));
    Ok(())
}

fn settle_noncurrent_remote_attempt_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET status='stopped',native_work='observed',
            budget_charge=CASE WHEN budget_charge='reserved' THEN 'spent' ELSE budget_charge END,updated_at=?4
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND status IN ('starting','running','stopping','lost')",
        params![scope.task,scope.r#gen,scope.attempt_id,now],
    ));
    Ok(())
}
pub use infra::TaskInfraProbe;
pub use remote::{RemoteProviderStateClass, TaskRemoteImportBinding, TaskRemoteRuntime};
use serde::{Deserialize, Serialize};
pub use turn_control::TaskTurnAdmission;
pub(super) use turn_control::validate_turn_control_fact;

impl Store {
    pub fn task_configure_effort(
        &self,
        scope: &CommandScope,
        request: &core::api::CommandSubmitRequest,
    ) -> Result<String> {
        self.ensure_committed_reads()?;
        let route = task_configure_route(&self.connection, scope)?;
        let (requested, _, _) = super::config_overlay::task_configure_values(request, &route)?;
        requested["effort"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Validated Task configure has no requested effort",
                )
            })
    }

    pub fn apply_task_config(
        &mut self,
        scope: &CommandScope,
        request: &core::api::CommandSubmitRequest,
        qualified_effort: &str,
        now: i64,
    ) -> Result<Change<core::api::CommandSubmitResponse>> {
        if request.task_configure_scope()?.as_ref() != Some(scope) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task configure scope changed before admission",
            ));
        }
        let digest = canonical::digest(&request.args)?;
        self.task_write(|tx| {
            if let Some(value) = replay(
                tx,
                &request.id,
                "owner",
                super::config_overlay::TASK_CONFIGURE_METHOD,
                &digest,
            )? {
                return Ok(Change {
                    value,
                    events: Vec::new(),
                });
            }
            let route = task_configure_route(tx, scope)?;
            super::config_overlay::apply_task_config_tx(
                tx,
                scope,
                request,
                &route,
                qualified_effort,
                now,
            )
        })
    }
}

fn task_configure_route(conn: &Connection, scope: &CommandScope) -> Result<AcceptedRouteBinding> {
    let state = load_task_execution_state_on(conn, &scope.task)?;
    let attempt = state
        .current_attempt
        .filter(|attempt| {
            scope.validate_for(attempt).is_ok()
                && scope.rev == state.rev
                && !state.pending_cancel
                && attempt.status == AttemptStatus::Running
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ScopeMismatch,
                "Task configure requires the current running Attempt",
            )
        })?;
    Ok(attempt.route_binding)
}

fn settle_task_detector_turn_tx(
    tx: &Transaction<'_>,
    steer: &TaskDetectorSteer,
    turn_id: Option<&str>,
    now: i64,
) -> Result<()> {
    if let Some(turn_id) = turn_id {
        db!(tx.execute(
            "UPDATE task_attempt_custody SET turn_id=?2,updated_at=?3
             WHERE attempt_id=?1 AND turn_id=?4 AND EXISTS (
                SELECT 1 FROM tasks WHERE id=?5 AND rev=?6 AND gen=?7 AND current_attempt_id=?1)",
            params![
                steer.scope.attempt_id,
                turn_id,
                now,
                steer.previous_turn_id,
                steer.scope.task,
                steer.scope.rev,
                steer.scope.r#gen
            ],
        ));
    }
    Ok(())
}

pub(super) const TASK_WORKSPACE_CLEANUPS: &str = "
    SELECT i.scope_json,c.task_id,j.id,j.state,t.rev,
           CASE WHEN j.id IS NULL THEN c.updated_at
                WHEN j.state='planned' AND j.outcome IS NULL THEN j.updated_at
                ELSE j.updated_at+30000 END AS deadline
    FROM task_attempt_custody c
    JOIN tasks t ON t.id=c.task_id
    JOIN task_attempts a ON a.task_id=c.task_id AND a.gen=c.gen AND a.attempt_id=c.attempt_id
    JOIN task_runtime_intents i ON i.op_id=(
        SELECT s.op_id FROM task_runtime_intents s WHERE s.task_id=c.task_id AND s.gen=c.gen
          AND s.attempt_id=c.attempt_id AND s.kind='start' ORDER BY s.created_at,s.rev,s.op_id LIMIT 1)
    LEFT JOIN integration_steps j ON j.id=(
        SELECT s.id FROM integration_steps s WHERE s.task_id=t.id AND s.gen=c.gen AND s.kind='cleanup'
          AND json_extract(s.input,'$.scope.attempt_id')=c.attempt_id
        ORDER BY (s.state IN ('planned','sending','unknown')) DESC,s.updated_at DESC,s.id DESC LIMIT 1)
    WHERE c.workspace_json IS NOT NULL AND c.workspace_state<>'removed'
      AND (t.status IN ('done','cancelled') OR EXISTS (
        SELECT 1 FROM integration_steps retained
        WHERE retained.id=j.id AND retained.kind='cleanup'
          AND retained.state IN ('planned','sending','unknown','failed')
          AND json_extract(retained.admissions,'$.restart_clean_release') IS NOT NULL
      ) OR EXISTS (
        SELECT 1 FROM task_attempts successor
        JOIN task_runtime_intents next_start ON next_start.task_id=successor.task_id
          AND next_start.gen=successor.gen AND next_start.attempt_id=successor.attempt_id
          AND next_start.kind='start' AND next_start.state='planned' AND next_start.rev=t.rev
        JOIN task_attempt_custody successor_c ON successor_c.task_id=successor.task_id
          AND successor_c.gen=successor.gen AND successor_c.attempt_id=successor.attempt_id
        JOIN task_admissions launch ON launch.id=t.id AND launch.task_id=t.id
          AND launch.method='task.create_from_bound_launch'
        WHERE successor.task_id=t.id AND successor.gen=t.gen
          AND successor.attempt_id=t.current_attempt_id AND successor.role='executor'
          AND successor.status='starting' AND successor.authorized_rev=t.rev
          AND successor_c.workspace_json IS NULL
          AND t.status IN ('claimed','running')
          AND c.gen<successor.gen AND c.workspace_ready=1 AND c.workspace_state='ready'
          AND json_extract(launch.receipt,'$.binding.branch') IS NOT NULL
          AND json_extract(launch.receipt,'$.binding.base_oid') IS NOT NULL
          AND json_extract(c.workspace_json,'$.requested_branch')=
              json_extract(launch.receipt,'$.binding.branch')
          AND json_extract(c.workspace_json,'$.base_oid')=
              json_extract(launch.receipt,'$.binding.base_oid')
          AND (a.status IN ('stopped','parked') OR
               (a.status='lost' AND a.native_work='confirmed_absent'
                AND json_extract(c.stop_proof_json,'$.kind')='confirmed_absent'))
          AND c.stop_proof_json IS NOT NULL
          AND ((json_extract(c.stop_proof_json,'$.kind')='process_exited'
                AND json_extract(c.stop_proof_json,'$.identity.host_boot_id')=json_extract(c.process_identity_json,'$.host_boot_id')
                AND json_extract(c.stop_proof_json,'$.identity.pid')=json_extract(c.process_identity_json,'$.pid')
                AND json_extract(c.stop_proof_json,'$.identity.start_time')=json_extract(c.process_identity_json,'$.start_time'))
            OR (json_extract(c.stop_proof_json,'$.kind')='confirmed_absent'
                AND c.process_identity_json IS NULL))
          AND EXISTS (SELECT 1 FROM task_analysis_subjects s
            WHERE s.task_id=t.id AND s.gen>=c.gen AND s.gen<successor.gen
              AND s.executor_attempt_id=c.attempt_id
              AND s.closed_at IS NOT NULL
              AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
              AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS (
                SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
                  AND json_extract(e.data,'$.scope.task')=s.task_id
                  AND json_extract(e.data,'$.scope.gen')=s.gen
                  AND json_extract(e.data,'$.scope.attempt_id')=s.analyst_attempt_id
                  AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
                  AND json_extract(e.data,'$.status')='ready')))
          AND NOT EXISTS (SELECT 1 FROM task_runtime_intents pending
            WHERE pending.task_id=c.task_id AND pending.gen=c.gen AND pending.attempt_id=c.attempt_id
              AND pending.kind IN ('start','stop','readback','revision_changed')
              AND pending.state IN ('planned','sending','unknown'))
      ))
      AND (j.id IS NULL OR j.state NOT IN ('done','cancelled'))";

/// An active replacement may release its exact stopped predecessor only after
/// the accepted restart_clean resolution, while the replacement Start remains
/// planned. The ordinary cleanup journal still supplies the external-effect
/// sender fence and its archive/worktree/branch readbacks.
pub(crate) fn task_restart_clean_release_eligible_on(
    conn: &Connection,
    prior_scope: &CommandScope,
    task_rev: i64,
) -> Result<bool> {
    prior_scope.validate()?;
    let Some(prior) = runtime::load_task_runtime_intent_on(conn, prior_scope)? else {
        return Ok(false);
    };
    let Some(workspace) = prior.workspace.as_ref() else {
        return Ok(false);
    };
    if workspace.scope != *prior_scope
        || prior.intent_kind != TaskIntentKind::Start
        || workspace.attempt.role != AttemptRole::Executor
        || !workspace.ready
        || workspace.state != "ready"
        || !(matches!(
            prior.attempt.status,
            AttemptStatus::Stopped | AttemptStatus::Parked
        ) || prior.attempt.status == AttemptStatus::Lost
            && prior.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent)
    {
        return Ok(false);
    }
    let stopped = match (&workspace.stop_proof, &prior.process_identity) {
        (Some(TaskStopProof::ProcessExited { identity, .. }), Some(recorded)) => {
            identity == recorded
        }
        (Some(TaskStopProof::ConfirmedAbsent { .. }), None) => true,
        _ => false,
    };
    if !stopped {
        return Ok(false);
    }
    let Some(input) = workspace.preparation.as_ref() else {
        return Ok(false);
    };
    let binding = super::tasks::task_launch_binding_on(conn, &prior_scope.task)?;
    let Some(binding) = binding else {
        return Ok(false);
    };
    let (Some(branch), Some(base_oid)) = (binding.branch.as_deref(), binding.base_oid.as_deref())
    else {
        // Old bound launches did not always retain their resolved base. They
        // cannot safely recreate a clean successor from the pinned base.
        return Ok(false);
    };
    if !core::api::is_git_oid(base_oid) {
        return Ok(false);
    }
    if input.requested_branch != branch
        || input.base_oid != base_oid
        || !binding.matches_workspace(input, base_oid)
        || prior.project_id != workspace.project_id
    {
        return Ok(false);
    }

    let current: Option<(i64, i64, String, String, Option<String>)> = db!(conn
        .query_row(
            "SELECT t.rev,t.gen,t.current_attempt_id,t.status,
           (SELECT i.scope_json FROM task_runtime_intents i
            WHERE i.task_id=t.id AND i.gen=t.gen AND i.attempt_id=t.current_attempt_id
              AND i.kind='start' AND i.state='planned' AND i.rev=t.rev
            ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1)
         FROM tasks t WHERE t.id=?1",
            [&prior_scope.task],
            |row| Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?
            )),
        )
        .optional());
    let Some((rev, generation, attempt_id, status, Some(scope_json))) = current else {
        return Ok(false);
    };
    if rev != task_rev
        || generation <= prior_scope.r#gen
        || !matches!(status.as_str(), "claimed" | "running")
    {
        return Ok(false);
    }
    let replacement_scope: CommandScope = runtime::decode_runtime_json(&scope_json)?;
    if replacement_scope.task != prior_scope.task
        || replacement_scope.rev != rev
        || replacement_scope.r#gen != generation
        || replacement_scope.attempt_id != attempt_id
    {
        return Ok(false);
    }
    let Some(replacement) = runtime::load_task_runtime_intent_on(conn, &replacement_scope)? else {
        return Ok(false);
    };
    if replacement.intent_kind != TaskIntentKind::Start
        || replacement.dispatch_state != TaskDispatchState::Planned
        || replacement.attempt.role != AttemptRole::Executor
        || replacement.attempt.status != AttemptStatus::Starting
        || replacement.attempt.authorized_rev != rev
        || replacement.project_id != prior.project_id
        || replacement.workspace.is_some()
        || !analysis::restart_clean_applied_on(conn, &replacement_scope, prior_scope.r#gen)?
    {
        return Ok(false);
    }
    let exact_verdict: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects s
         WHERE s.task_id=?1 AND s.gen>=?2 AND s.gen<?4 AND s.executor_attempt_id=?3
           AND s.closed_at IS NOT NULL
           AND json_extract(s.verdict,'$.request.verdict')='restart_clean')",
        params![
            prior_scope.task,
            prior_scope.r#gen,
            prior_scope.attempt_id,
            replacement_scope.r#gen
        ],
        |row| row.get(0),
    ));
    if !exact_verdict {
        return Ok(false);
    }
    let open_effect: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_runtime_intents i
         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3
           AND i.kind IN ('start','stop','readback','revision_changed')
           AND i.state IN ('planned','sending','unknown'))",
        params![prior_scope.task, prior_scope.r#gen, prior_scope.attempt_id],
        |row| row.get(0),
    ));
    Ok(!open_effect)
}

/// Immutable authority captured when an active restart-clean cleanup step is
/// first planned. Later Task edits may supersede its Start, but cannot erase
/// the exact accepted verdict that authorized release of this predecessor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TaskRestartCleanReleaseAuthorization {
    pub(crate) successor_scope: CommandScope,
    pub(crate) analysis_gen: i64,
    pub(crate) analyst_attempt_id: String,
    pub(crate) verdict_id: String,
}

pub(crate) fn task_restart_clean_release_authorization_on(
    conn: &Connection,
    prior_scope: &CommandScope,
    task_rev: i64,
) -> Result<Option<TaskRestartCleanReleaseAuthorization>> {
    if !task_restart_clean_release_eligible_on(conn, prior_scope, task_rev)? {
        return Ok(None);
    }
    let successor_scope_json: Option<String> = db!(conn
        .query_row(
            "SELECT i.scope_json FROM tasks t JOIN task_runtime_intents i
           ON i.task_id=t.id AND i.gen=t.gen AND i.attempt_id=t.current_attempt_id
         WHERE t.id=?1 AND t.rev=?2 AND t.status IN ('claimed','running')
           AND i.kind='start' AND i.state='planned' AND i.rev=t.rev
         ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1",
            params![prior_scope.task, task_rev],
            |row| row.get::<_, String>(0),
        )
        .optional());
    let Some(successor_scope_json) = successor_scope_json else {
        return Ok(None);
    };
    let successor_scope: CommandScope = runtime::decode_runtime_json(&successor_scope_json)?;
    let verdict: Option<(i64, String, String)> = db!(conn
        .query_row(
            "SELECT s.gen,s.analyst_attempt_id,json_extract(s.verdict,'$.request.id')
         FROM task_analysis_subjects s
         WHERE s.task_id=?1 AND s.gen>=?2 AND s.gen<?3 AND s.executor_attempt_id=?4
           AND s.closed_at IS NOT NULL
           AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
           AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS (
             SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
               AND json_extract(e.data,'$.scope.task')=s.task_id
               AND json_extract(e.data,'$.scope.gen')=s.gen
               AND json_extract(e.data,'$.scope.attempt_id')=s.analyst_attempt_id
               AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
               AND json_extract(e.data,'$.status')='ready'))
         ORDER BY s.gen DESC LIMIT 1",
            params![
                prior_scope.task,
                prior_scope.r#gen,
                successor_scope.r#gen,
                prior_scope.attempt_id
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    let Some((analysis_gen, analyst_attempt_id, verdict_id)) = verdict else {
        return Ok(None);
    };
    Ok(Some(TaskRestartCleanReleaseAuthorization {
        successor_scope,
        analysis_gen,
        analyst_attempt_id,
        verdict_id,
    }))
}

pub(crate) fn task_restart_clean_release_authorization_valid_on(
    conn: &Connection,
    prior_scope: &CommandScope,
    authorization: &TaskRestartCleanReleaseAuthorization,
) -> Result<bool> {
    prior_scope.validate()?;
    authorization.successor_scope.validate()?;
    if authorization.successor_scope.task != prior_scope.task
        || authorization.successor_scope.r#gen <= prior_scope.r#gen
        || authorization.analyst_attempt_id.is_empty()
        || authorization.verdict_id.is_empty()
    {
        return Ok(false);
    }
    let Some(prior) = runtime::load_task_runtime_intent_on(conn, prior_scope)? else {
        return Ok(false);
    };
    let Some(workspace) = prior.workspace.as_ref() else {
        return Ok(false);
    };
    if workspace.scope != *prior_scope
        || prior.intent_kind != TaskIntentKind::Start
        || workspace.attempt.role != AttemptRole::Executor
        || !workspace.ready
        || workspace.state != "ready"
        || !(matches!(
            prior.attempt.status,
            AttemptStatus::Stopped | AttemptStatus::Parked
        ) || prior.attempt.status == AttemptStatus::Lost
            && prior.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent)
    {
        return Ok(false);
    }
    let stopped = match (&workspace.stop_proof, &prior.process_identity) {
        (Some(TaskStopProof::ProcessExited { identity, .. }), Some(recorded)) => {
            identity == recorded
        }
        (Some(TaskStopProof::ConfirmedAbsent { .. }), None) => true,
        _ => false,
    };
    if !stopped {
        return Ok(false);
    }
    let Some(input) = workspace.preparation.as_ref() else {
        return Ok(false);
    };
    let Some(binding) = super::tasks::task_launch_binding_on(conn, &prior_scope.task)? else {
        return Ok(false);
    };
    let (Some(branch), Some(base_oid)) = (binding.branch.as_deref(), binding.base_oid.as_deref())
    else {
        return Ok(false);
    };
    if !core::api::is_git_oid(base_oid)
        || input.requested_branch != branch
        || input.base_oid != base_oid
        || !binding.matches_workspace(input, base_oid)
        || prior.project_id != workspace.project_id
    {
        return Ok(false);
    }
    let Some(successor) =
        runtime::load_task_runtime_intent_on(conn, &authorization.successor_scope)?
    else {
        return Ok(false);
    };
    if successor.intent_kind != TaskIntentKind::Start
        || successor.attempt.role != AttemptRole::Executor
        || successor.project_id != prior.project_id
        || successor.workspace.is_some()
        || !analysis::restart_clean_applied_on(
            conn,
            &authorization.successor_scope,
            prior_scope.r#gen,
        )?
    {
        return Ok(false);
    }
    let verdict_is_exact_and_applied: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects s
         WHERE s.task_id=?1 AND s.gen=?2 AND s.analyst_attempt_id=?3
           AND s.executor_attempt_id=?4 AND s.closed_at IS NOT NULL
           AND json_extract(s.verdict,'$.request.id')=?5
           AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
           AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS (
             SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
               AND json_extract(e.data,'$.scope.task')=s.task_id
               AND json_extract(e.data,'$.scope.gen')=s.gen
               AND json_extract(e.data,'$.scope.attempt_id')=s.analyst_attempt_id
               AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
               AND json_extract(e.data,'$.status')='ready'))) ",
        params![
            prior_scope.task,
            authorization.analysis_gen,
            authorization.analyst_attempt_id,
            prior_scope.attempt_id,
            authorization.verdict_id
        ],
        |row| row.get(0),
    ));
    let open_effect: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_runtime_intents i
         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3
           AND i.kind IN ('start','stop','readback','revision_changed')
           AND i.state IN ('planned','sending','unknown'))",
        params![prior_scope.task, prior_scope.r#gen, prior_scope.attempt_id],
        |row| row.get(0),
    ));
    Ok(verdict_is_exact_and_applied && !open_effect)
}

pub(super) fn record_task_source_cursor_tx(
    tx: &Transaction<'_>,
    runtime: &CommandScope,
    ack: &BatchAck,
    batch_id: &str,
    digest: &[u8],
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_runtime_intents
         SET source_cursor=?2,source_last_batch_id=?3,source_last_batch_digest=?4,
             source_last_batch_first_seq=?5,source_last_batch_last_seq=?6
         WHERE op_id=?1 AND kind='start' AND source_state='open' AND scope_json=?7",
        params![
            runtime.op_id,
            ack.cursor,
            batch_id,
            digest,
            ack.first_seq,
            ack.last_seq,
            encode_json(runtime)?
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task source cursor lost its Runtime binding",
        ));
    }
    Ok(())
}

/// Settle a terminal fact against the intent that originally admitted its
/// turn. The source transaction owns deduplication and the immutable event.
pub(super) fn settle_task_budget_receipt_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    event: &Event,
    now: i64,
) -> Result<Option<Event>> {
    if event.kind != "turn.completed"
        || !event.data["turn_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    {
        return Ok(None);
    }
    settle_task_budget_values_tx(tx, scope, event.seq, &event.data, now)
}

fn settle_task_budget_values_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    receipt_seq: i64,
    data: &Value,
    now: i64,
) -> Result<Option<Event>> {
    let route: Option<String> = db!(tx
        .query_row(
            "SELECT a.route_binding_json
         FROM task_runtime_intents i JOIN task_attempts a ON a.task_id=i.task_id
           AND a.gen=i.gen AND a.attempt_id=i.attempt_id
         WHERE i.op_id=?1 AND i.scope_json=?2
           AND NOT EXISTS(SELECT 1 FROM events prior
                  WHERE prior.kind='task.budget_charged' AND json_extract(prior.data,'$.receipt_seq')=?3)",
            params![scope.op_id, encode_json(scope)?, receipt_seq],
            |row| row.get(0),
        )
        .optional());
    let Some(route) = route else {
        return Ok(None);
    };
    let elapsed = measured_task_elapsed(data);
    let usage = data
        .get("usage")
        .and_then(|usage| serde_json::from_value::<core::TurnUsage>(usage.clone()).ok());
    let route: AcceptedRouteBinding = serde_json::from_str(&route).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task usage receipt has an invalid route binding",
        )
    })?;
    let cost = task_turn_cost(tx, &route, usage.as_ref())?;
    let unresolved = elapsed.is_none() || cost.is_none();
    db!(tx.execute(
        "UPDATE task_runtime_intents SET budget_terminal_seq=?2,budget_unknown_usd=?3
         WHERE op_id=?1 AND COALESCE(budget_terminal_seq,0)<=?2",
        params![scope.op_id, receipt_seq, unresolved],
    ));
    // The terminal event proves work on this Attempt even if its start
    // reply was lost or the Task has since moved on to another Attempt.
    db!(tx.execute(
        "UPDATE task_attempts SET budget_charge='spent',native_work='observed',updated_at=?4
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND budget_charge='reserved'",
        params![scope.task, scope.r#gen, scope.attempt_id, now],
    ));
    let charge = json!({"task_id":scope.task,"scope":scope,"receipt_seq":receipt_seq,
        "active_elapsed_ms":elapsed,"usd":cost,"reservation_unresolved":unresolved});
    insert_daemon_event(tx, now, "task.budget_charged", "task", None, None, charge).map(Some)
}

fn measured_task_elapsed(data: &Value) -> Option<i64> {
    data["active_elapsed_ms"]
        .as_i64()
        .filter(|elapsed| *elapsed >= 0)
}

struct ParkedExecutorBudgetReceipt {
    scope: CommandScope,
    seq: i64,
    data: Value,
}

fn parked_executor_budget_receipt_on(
    conn: &Connection,
    task_id: &str,
) -> Result<Option<ParkedExecutorBudgetReceipt>> {
    let row: Option<(String, i64, String)> = db!(conn.query_row(
        "SELECT i.scope_json,e.seq,e.data
         FROM task_attempts a
         JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
         JOIN task_runtime_intents i ON i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
         JOIN events e ON e.task_id=i.task_id AND e.task_gen=i.gen AND e.attempt_id=i.attempt_id
         WHERE a.task_id=?1 AND a.role='executor' AND a.status='parked'
           AND c.stop_proof_json IS NOT NULL AND c.turn_start_state='applied'
           AND e.kind='turn.completed'
           AND e.task_rev=i.rev AND json_extract(e.data,'$.scope.op_id')=i.op_id
           AND json_extract(e.data,'$.turn_id')=c.turn_id
           AND json_extract(e.data,'$.outcome') IN ('success','failure','interrupted')
         AND ((e.source='runtime'
                 AND json_type(e.data,'$.active_elapsed_ms')='integer'
                 AND json_extract(e.data,'$.active_elapsed_ms')>=0
               )
               OR (e.source IN ('runtime','native_readback')
                   AND COALESCE(json_type(e.data,'$.active_elapsed_ms'),'null')='null'))
           AND NOT EXISTS (SELECT 1 FROM events charged
               WHERE charged.kind='task.budget_charged'
                 AND json_extract(charged.data,'$.receipt_seq')=e.seq)
           AND e.runtime_id=(SELECT start.op_id FROM task_runtime_intents start
               WHERE start.task_id=i.task_id AND start.gen=i.gen AND start.attempt_id=i.attempt_id
                 AND start.kind='start' ORDER BY start.created_at DESC,start.rev DESC,start.op_id DESC LIMIT 1)
         ORDER BY COALESCE(json_type(e.data,'$.active_elapsed_ms'),'null')='integer' DESC,e.seq DESC LIMIT 1",
        [task_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).optional());
    row.map(|(scope, seq, data)| {
        let scope: CommandScope = runtime::decode_runtime_json(&scope)?;
        let data = decode_json(&data)?;
        if serde_json::from_value::<CommandScope>(data["scope"].clone())
            .ok()
            .as_ref()
            != Some(&scope)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Parked executor elapsed receipt changed its scope",
            ));
        }
        Ok(ParkedExecutorBudgetReceipt { scope, seq, data })
    })
    .transpose()
}

fn settle_parked_executor_budget_tx(
    tx: &Transaction<'_>,
    task_id: &str,
    now: i64,
) -> Result<Option<Event>> {
    let Some(receipt) = parked_executor_budget_receipt_on(tx, task_id)? else {
        return Ok(None);
    };
    settle_task_budget_values_tx(tx, &receipt.scope, receipt.seq, &receipt.data, now)
}

fn task_turn_cost(
    conn: &Connection,
    route: &AcceptedRouteBinding,
    usage: Option<&core::TurnUsage>,
) -> Result<Option<f64>> {
    let Some(usage) = usage else {
        return Ok(None);
    };
    if let Some(cost) = &usage.provider_cost
        && cost
            .unit
            .as_deref()
            .is_some_and(|unit| unit.eq_ignore_ascii_case("usd"))
        && let Some(amount) = cost
            .amount
            .filter(|amount| amount.is_finite() && *amount >= 0.0)
    {
        return Ok(Some(amount));
    }
    let (Some(input), Some(output)) = (usage.input_tokens, usage.output_tokens) else {
        return Ok(None);
    };
    if input < 0 || output < 0 {
        return Ok(None);
    }
    let price = match definitions::route_at_binding(conn, route) {
        Ok(route) => route.and_then(|route| serde_json::from_value::<[f64; 2]>(route.price).ok()),
        Err(error) if definitions::is_definition_decode_failure(&error) => None,
        Err(error) => return Err(error),
    };
    let Some(price) = price else {
        return Ok(None);
    };
    let cost = (input as f64 / 1_000_000.0) * price[0] + (output as f64 / 1_000_000.0) * price[1];
    Ok((cost.is_finite() && cost >= 0.0).then_some(cost))
}

impl Store {
    /// Recent scoped turn evidence and active wall time for each retained Attempt.
    pub fn task_attempt_usage(&self, task_id: &str) -> Result<core::api::TaskUsageView> {
        use eliot_core::api::{AttemptUsage, MAX_USAGE_ATTEMPTS, TaskUsageView};

        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let mut query = db!(conn.prepare_cached(
            "SELECT a.attempt_id,a.gen,a.route_binding_json,
                    CASE WHEN a.status IN ('starting','running','stopping')
                         AND c.turn_start_state='applied' THEN c.turn_id END,
                    EXISTS(SELECT 1 FROM task_runtime_intents i
                      WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                        AND i.budget_unknown_usd<>0),
                    a.status IN ('starting','running','stopping'),
                    (SELECT SUM(CASE
                         WHEN json_type(e.data,'$.active_elapsed_ms')='integer'
                             THEN json_extract(e.data,'$.active_elapsed_ms')
                         ELSE NULL END)
                     FROM events e
                     WHERE e.kind='task.budget_charged'
                       AND json_extract(e.data,'$.scope.task')=a.task_id
                       AND json_extract(e.data,'$.scope.gen')=a.gen
                       AND json_extract(e.data,'$.scope.attempt_id')=a.attempt_id)
             FROM task_attempts a
             LEFT JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
             WHERE a.task_id=?1
             ORDER BY a.gen DESC,a.n DESC,a.created_at DESC,a.attempt_id DESC LIMIT ?2"
        ));
        let mut rows = db!(query.query(params![task_id, (MAX_USAGE_ATTEMPTS + 1) as i64]));
        let mut attempts = Vec::new();
        while let Some(row) = db!(rows.next()) {
            if attempts.len() == MAX_USAGE_ATTEMPTS {
                return Ok(TaskUsageView {
                    attempts,
                    truncated: true,
                });
            }
            let attempt_id: String = db!(row.get(0));
            let generation = db!(row.get(1));
            let route: AcceptedRouteBinding =
                runtime::decode_runtime_json(&db!(row.get::<_, String>(2)))?;
            let active_turn: Option<String> = db!(row.get(3));
            let reservation_unresolved = db!(row.get(4));
            let active = db!(row.get(5));
            let wall_ms: Option<u64> = db!(row.get::<_, Option<i64>>(6))
                .map(u64::try_from)
                .transpose()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task Attempt usage has a negative wall charge",
                    )
                })?;
            let (mut totals, turns, turns_truncated) = task_attempt_usage_turns(
                conn,
                task_id,
                generation,
                &attempt_id,
                &route,
                active_turn.as_deref(),
            )?;
            let (native_child_turns, native_child_turns_truncated, child_usage_incomplete) =
                task_native_child_turns(conn, task_id, generation, &attempt_id, active)?;
            totals.usd_complete &= !child_usage_incomplete;
            attempts.push(AttemptUsage {
                attempt_id,
                generation,
                wall_ms,
                reservation_unresolved,
                totals: Some(totals),
                turns,
                turns_truncated,
                native_child_turns,
                native_child_turns_truncated,
            });
        }
        Ok(TaskUsageView {
            attempts,
            truncated: false,
        })
    }

    /// Read retained turn provenance, the Attempt's registered native ref,
    /// and every stop-time WIP receipt from committed Store records.
    pub fn task_attempt_history(&self, task_id: &str) -> Result<core::api::TaskAttemptHistoryView> {
        use eliot_core::api::{MAX_USAGE_ATTEMPTS, TaskAttemptHistory, TaskAttemptHistoryView};

        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let mut query = db!(conn.prepare_cached(
            "SELECT a.attempt_id,a.gen,a.authorized_rev,a.role,a.status,c.native_scope,c.native_ref
             FROM task_attempts a LEFT JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
             WHERE a.task_id=?1
             ORDER BY a.gen DESC,a.n DESC,a.created_at DESC,a.attempt_id DESC LIMIT ?2"
        ));
        let mut rows = db!(query.query(params![task_id, (MAX_USAGE_ATTEMPTS + 1) as i64]));
        let mut attempts = Vec::new();
        while let Some(row) = db!(rows.next()) {
            if attempts.len() == MAX_USAGE_ATTEMPTS {
                return Ok(TaskAttemptHistoryView {
                    attempts,
                    truncated: true,
                });
            }
            let attempt_id: String = db!(row.get(0));
            let generation: i64 = db!(row.get(1));
            let (source_receipts, source_receipts_truncated) =
                task_runtime_source_receipts(conn, task_id, generation, &attempt_id)?;
            let (turns, turns_truncated) =
                task_turn_receipts(conn, task_id, generation, &attempt_id)?;
            let (stop_wips, stop_wips_truncated) =
                task_stop_wip_receipts(conn, task_id, generation, &attempt_id)?;
            attempts.push(TaskAttemptHistory {
                attempt_id,
                generation,
                authorized_rev: db!(row.get(2)),
                role: db!(read_task_enum(row, 3)),
                status: db!(read_task_enum(row, 4)),
                native_scope: db!(row.get(5)),
                native_ref: db!(row.get(6)),
                source_receipts,
                source_receipts_truncated,
                turns,
                turns_truncated,
                stop_wips,
                stop_wips_truncated,
            });
        }
        Ok(TaskAttemptHistoryView {
            attempts,
            truncated: false,
        })
    }
}

fn task_runtime_source_receipts(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
) -> Result<(Vec<core::api::TaskRuntimeSourceReceipt>, bool)> {
    use eliot_core::api::{MAX_ATTEMPT_USAGE_TURNS, TaskRuntimeSourceReceipt};

    let mut query = db!(conn.prepare_cached(
        "SELECT scope_json,source_cursor,source_last_batch_id,source_last_batch_digest,
                source_last_batch_first_seq,source_last_batch_last_seq
         FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
           AND (source_cursor IS NOT NULL OR source_last_batch_id IS NOT NULL
                OR source_last_batch_digest IS NOT NULL OR source_last_batch_first_seq IS NOT NULL
                OR source_last_batch_last_seq IS NOT NULL)
         ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT ?4"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
    ]));
    let mut receipts = Vec::new();
    while let Some(row) = db!(rows.next()) {
        if receipts.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((receipts, true));
        }
        let scope: String = db!(row.get(0));
        let scope = runtime::decode_runtime_json(&scope)?;
        let cursor: Option<String> = db!(row.get(1));
        let batch_id: Option<String> = db!(row.get(2));
        let digest: Option<Vec<u8>> = db!(row.get(3));
        receipts.push(TaskRuntimeSourceReceipt {
            scope,
            cursor,
            batch_id,
            digest_hex: digest.as_deref().map(hex_digest),
            first_seq: db!(row.get(4)),
            last_seq: db!(row.get(5)),
        });
    }
    Ok((receipts, false))
}

fn task_turn_receipts(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
) -> Result<(Vec<core::api::TaskTurnReceipt>, bool)> {
    use eliot_core::api::{MAX_ATTEMPT_USAGE_TURNS, TaskTurnReceipt};

    let mut query = db!(conn.prepare_cached(
        "WITH receipts AS (
             SELECT seq,kind,source,runtime_id,task_rev,data,
                    json_extract(data,'$.turn_id') AS turn_id,
                    json_extract(data,'$.scope.op_id') AS op_id
             FROM events
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND family='turn'
               AND ((source='runtime' AND native_id IS NOT NULL)
                    OR (source IN ('native_readback','runtime_exit') AND kind='turn.completed')
                    OR (source='daemon' AND kind='turn.unknown'
                        AND json_extract(data,'$.reason')=?5))
               AND kind IN ('turn.started','turn.completed','turn.unknown')
               AND json_type(data,'$.turn_id')='text' AND json_extract(data,'$.turn_id')<>''
               AND json_type(data,'$.scope.op_id')='text' AND runtime_id IS NOT NULL AND task_rev IS NOT NULL
               AND json_extract(data,'$.scope.task')=task_id
               AND json_extract(data,'$.scope.rev')=task_rev
               AND json_extract(data,'$.scope.gen')=task_gen
               AND json_extract(data,'$.scope.attempt_id')=attempt_id
         ), ranked AS (
             SELECT *,ROW_NUMBER() OVER (PARTITION BY task_rev,runtime_id,op_id,turn_id
                 ORDER BY CASE WHEN kind='turn.completed' AND source='runtime' THEN 0
                               WHEN kind='turn.completed' THEN 1
                               WHEN kind='turn.unknown' THEN 2 ELSE 3 END,seq) AS rank
             FROM receipts
         )
         SELECT task_rev,runtime_id,op_id,turn_id,seq,source,kind FROM ranked
         WHERE rank=1 ORDER BY seq DESC LIMIT ?4"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
        core::limits::NATIVE_PROGRESS_STALLED_REASON,
    ]));
    let mut turns = Vec::new();
    while let Some(row) = db!(rows.next()) {
        if turns.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((turns, true));
        }
        turns.push(TaskTurnReceipt {
            task_rev: db!(row.get(0)),
            runtime_id: db!(row.get(1)),
            op_id: db!(row.get(2)),
            turn_id: db!(row.get(3)),
            event_seq: db!(row.get(4)),
            source: db!(row.get(5)),
            kind: db!(row.get(6)),
        });
    }
    Ok((turns, false))
}

fn task_stop_wip_receipts(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
) -> Result<(Vec<core::api::TaskStopWipReceipt>, bool)> {
    use eliot_core::api::{
        MAX_ATTEMPT_USAGE_TURNS, TaskStopProofKind, TaskStopStatus, TaskStopWipReceipt,
    };

    let mut query = db!(conn.prepare_cached(
        "SELECT scope_json,state,updated_at,wip_json FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='stop' AND wip_json IS NOT NULL
         ORDER BY updated_at DESC,op_id DESC LIMIT ?4"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
    ]));
    let mut receipts = Vec::new();
    while let Some(row) = db!(rows.next()) {
        if receipts.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((receipts, true));
        }
        let scope: String = db!(row.get(0));
        let status: TaskStopStatus = db!(read_task_enum(row, 1));
        let settled_at_ms: i64 = db!(row.get(2));
        let wip_json: String = db!(row.get(3));
        let scope: CommandScope = runtime::decode_runtime_json(&scope)?;
        let wip = decode_wip(&wip_json)?;
        receipts.push(TaskStopWipReceipt {
            scope,
            status,
            proof_kind: TaskStopProofKind::ProcessExited,
            settled_at_ms,
            reference: wip.reference(),
            parent_oid: wip.parent,
            commit_oid: wip.commit,
            scan: wip.scan,
        });
    }
    Ok((receipts, false))
}

fn hex_digest(digest: &[u8]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn task_attempt_usage_turns(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
    route: &AcceptedRouteBinding,
    active_turn: Option<&str>,
) -> Result<(
    core::api::AttemptUsageTotals,
    Vec<core::api::UsageTurn>,
    bool,
)> {
    use super::usage::{TURN_COUNTERS, counter_totals, turn_counter};
    use eliot_core::api::{
        AttemptUsageTotals, MAX_ATTEMPT_USAGE_TURNS, TurnCounterTotals, UsageCost, UsageTurn,
    };
    use eliot_core::{TurnOutcome, TurnState, TurnUsage};

    let mut query = db!(conn.prepare_cached(
        "WITH ranked AS (
             SELECT seq,ROW_NUMBER() OVER (PARTITION BY runtime_id,json_extract(data,'$.turn_id')
                 ORDER BY CASE WHEN kind='turn.completed' AND source='runtime' THEN 0
                               WHEN kind='turn.completed' THEN 1
                               WHEN kind='turn.unknown' THEN 2 ELSE 3 END,seq) AS rank
             FROM events INDEXED BY events_task_turn_progress
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3
               AND task_id IS NOT NULL AND family IN ('turn','message','tool','request') AND family='turn'
               AND ((source='runtime' AND native_id IS NOT NULL)
                    OR (source IN ('native_readback','runtime_exit') AND kind='turn.completed')
                    OR (source='daemon' AND kind='turn.unknown' AND json_extract(data,'$.reason')=?4))
               AND kind IN ('turn.started','turn.completed','turn.unknown')
               AND json_type(data,'$.turn_id')='text' AND json_extract(data,'$.turn_id')<>''
         ), recent AS (
             SELECT seq FROM ranked WHERE rank=1 ORDER BY seq DESC LIMIT ?5
         )
         SELECT e.kind,json_extract(e.data,'$.turn_id'),e.data,e.seq,e.runtime_id,e.task_rev,
                json_extract(e.data,'$.scope.op_id')
         FROM recent JOIN events e USING(seq) ORDER BY e.seq DESC"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        core::limits::NATIVE_PROGRESS_STALLED_REASON,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
    ]));
    let mut totals = AttemptUsageTotals::default();
    let mut sums = [0; TURN_COUNTERS];
    let mut supplied = [0; TURN_COUNTERS];
    let mut turns = Vec::new();
    let mut turns_truncated = false;
    while let Some(row) = db!(rows.next()) {
        if turns.len() == MAX_ATTEMPT_USAGE_TURNS {
            turns_truncated = true;
            break;
        }
        let kind: String = db!(row.get(0));
        let turn_id: String = db!(row.get(1));
        let data: Value = runtime::decode_runtime_json(&db!(row.get::<_, String>(2)))?;
        let state = match kind.as_str() {
            "turn.completed" => TurnState::Completed,
            "turn.started" if active_turn == Some(turn_id.as_str()) => TurnState::Running,
            _ => TurnState::Unknown,
        };
        let usage_incomplete = data["usage_incomplete"] == true;
        let mut usage: Option<TurnUsage> = if usage_incomplete {
            None
        } else {
            serde_json::from_value(data["usage"].clone()).ok()
        };
        if !usage_incomplete
            && let (Some(runtime_id), Some(source_revision), Some(op_id)) = (
                db!(row.get::<_, Option<String>>(4)),
                db!(row.get::<_, Option<i64>>(5)),
                db!(row.get::<_, Option<String>>(6)),
            )
        {
            let terminal: i64 = db!(row.get(3));
            let mut reports = db!(conn.prepare_cached(
                "SELECT json_extract(data,'$.usage') FROM events INDEXED BY events_task_turn_progress
                 WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND runtime_id=?4 AND native_id IS NOT NULL
                   AND task_id IS NOT NULL AND family IN ('turn','message','tool','request')
                   AND source='runtime' AND family='turn' AND kind='turn.usage' AND seq>?5
                   AND task_rev=?6 AND json_extract(data,'$.scope.op_id')=?7
                   AND json_extract(data,'$.turn_id')=?8
                 ORDER BY seq"
            ));
            let mut reports = db!(reports.query(params![
                task,
                generation,
                attempt,
                runtime_id,
                terminal,
                source_revision,
                op_id,
                turn_id
            ]));
            while let Some(report) = db!(reports.next()) {
                let report: String = db!(report.get(0));
                usage
                    .get_or_insert_default()
                    .merge_late(decode_reported_turn_usage(&report)?);
            }
        }
        let mut cost = UsageCost::from_reported(usage.as_ref());
        if cost == UsageCost::Unknown
            && state == TurnState::Completed
            && let Some(usd) = task_turn_cost(conn, route, usage.as_ref())?
        {
            cost = UsageCost::Estimate { usd };
        }
        if state == TurnState::Completed {
            totals.terminal_turns += 1;
            if let Some(usage) = &usage {
                for index in 0..TURN_COUNTERS {
                    if let Some(value) = turn_counter(usage, index).filter(|value| *value >= 0) {
                        sums[index] += i128::from(value);
                        supplied[index] += 1;
                    }
                }
            }
            match &cost {
                UsageCost::Estimate { usd } => *totals.estimated_usd.get_or_insert(0.0) += usd,
                UsageCost::Provider { amount, unit } if unit.eq_ignore_ascii_case("usd") => {
                    *totals.billed_usd.get_or_insert(0.0) += amount;
                }
                _ => totals.unpriced_turns += 1,
            }
        } else if state == TurnState::Unknown {
            totals.unresolved_turns += 1;
        }
        let outcome = (state == TurnState::Completed).then(|| {
            data["outcome"]
                .as_str()
                .and_then(TurnOutcome::parse)
                .unwrap_or_else(|| {
                    TurnOutcome::classify_legacy_status_for_harness(
                        &route.harness,
                        data["status"].as_str(),
                    )
                })
        });
        let model = data["effective_model"]
            .as_str()
            .filter(|model| !model.trim().is_empty())
            .map(ToOwned::to_owned);
        turns.push(UsageTurn {
            turn_id,
            state,
            outcome,
            model,
            tokens: TurnCounterTotals::from_reported(usage.as_ref()),
            cost,
        });
    }
    totals.tokens = counter_totals(&sums, &supplied);
    totals.usd_complete = totals.terminal_turns != 0
        && totals.unpriced_turns == 0
        && totals.unresolved_turns == 0
        && totals.billed_usd.is_none_or(f64::is_finite)
        && totals.estimated_usd.is_none_or(f64::is_finite);
    totals.billed_usd = totals.billed_usd.filter(|usd| usd.is_finite());
    totals.estimated_usd = totals.estimated_usd.filter(|usd| usd.is_finite());
    totals.recent_only = turns_truncated;
    Ok((totals, turns, turns_truncated))
}

fn task_native_child_turns(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
    active: bool,
) -> Result<(Vec<core::api::NativeChildUsageTurn>, bool, bool)> {
    use eliot_core::{TurnState, api::MAX_ATTEMPT_USAGE_TURNS};

    let mut query = db!(conn.prepare_cached(
        "WITH snapshots AS (
             SELECT data,seq,ROW_NUMBER() OVER (child_turn ORDER BY seq DESC) AS rank,
               MAX(json_type(data,'$.usage_incomplete') IS 'true') OVER child_turn AS incomplete
             FROM events WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3
               AND source='runtime' AND family='turn' AND kind='turn.native_child_usage'
             WINDOW child_turn AS (PARTITION BY
               json_extract(data,'$.child_session_id'),json_extract(data,'$.child_turn_id'))
         )
         SELECT data,incomplete,MAX(incomplete) OVER ()
         FROM snapshots WHERE rank=1 ORDER BY seq DESC LIMIT ?4"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64
    ]));
    let mut turns = Vec::new();
    let mut usage_incomplete = false;
    while let Some(row) = db!(rows.next()) {
        if turns.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((turns, true, usage_incomplete));
        }
        let mut data: Value = runtime::decode_runtime_json(&db!(row.get::<_, String>(0)))?;
        if db!(row.get::<_, bool>(1)) {
            data["usage_incomplete"] = Value::Bool(true);
        }
        usage_incomplete = db!(row.get(2));
        let mut child = native_child_usage_turn(&data)?;
        if !active && child.turn.state == TurnState::Running {
            child.turn.state = TurnState::Unknown;
        }
        turns.push(child);
    }
    Ok((turns, false, usage_incomplete))
}

pub(super) fn native_child_usage_turn(data: &Value) -> Result<core::api::NativeChildUsageTurn> {
    use eliot_core::{
        TurnOutcome, TurnState, TurnUsage,
        api::{NativeChildUsageTurn, TurnCounterTotals, UsageCost, UsageTurn},
    };

    let invalid = || Error::new(ErrorCode::Invalid, "Task native child usage is malformed");
    let text = |key| {
        data[key]
            .as_str()
            .filter(|value| {
                !value.trim().is_empty()
                    && value.len() <= 256
                    && !value.chars().any(char::is_control)
            })
            .map(ToOwned::to_owned)
    };
    let state =
        serde_json::from_value::<TurnState>(data["state"].clone()).map_err(|_| invalid())?;
    let outcome = serde_json::from_value::<Option<TurnOutcome>>(data["outcome"].clone())
        .map_err(|_| invalid())?;
    if state != TurnState::Completed
        && outcome.is_some_and(|outcome| outcome != TurnOutcome::Unknown)
    {
        return Err(invalid());
    }
    let usage = serde_json::from_value::<Option<TurnUsage>>(data["usage"].clone())
        .map_err(|_| invalid())?;
    let usage = usage.as_ref().filter(|_| data["usage_incomplete"] != true);
    let model = text("effective_model");
    if model.is_none() && !data["effective_model"].is_null() {
        return Err(invalid());
    }
    Ok(NativeChildUsageTurn {
        child_session_id: text("child_session_id").ok_or_else(invalid)?,
        parent_turn_id: text("turn_id").ok_or_else(invalid)?,
        turn: UsageTurn {
            turn_id: text("child_turn_id").ok_or_else(invalid)?,
            state,
            outcome,
            model,
            tokens: TurnCounterTotals::from_reported(usage),
            cost: UsageCost::from_reported(usage),
        },
    })
}

pub(super) fn task_source_runtime_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<CommandScope>> {
    scope.validate()?;
    let encoded: Option<String> = conn
        .query_row(
            "SELECT scope_json FROM (
                 SELECT scope_json,source_state FROM task_runtime_intents
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
                 ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT 1
             ) WHERE source_state='open'",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    encoded
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Task runtime source scope could not be decoded",
            )
        })
}

fn wip_start_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<(CommandScope, Option<TaskWip>)> {
    let (start, wip): (String, Option<String>) = db!(conn.query_row(
        "SELECT scope_json,wip_json FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
         ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT 1",
        params![scope.task, scope.r#gen, scope.attempt_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    Ok((
        runtime::decode_runtime_json(&start)?,
        wip.as_deref().map(decode_wip).transpose()?,
    ))
}

fn decode_wip(raw: &str) -> Result<TaskWip> {
    let wip: TaskWip = runtime::decode_runtime_json(raw)?;
    if wip.parent == wip.commit
        || !core::api::is_git_oid(&wip.parent)
        || !core::api::is_git_oid(&wip.commit)
        || wip.scan.tip != wip.commit
        || !core::api::is_git_oid(&wip.scan.base)
        || !core::api::is_git_oid(&wip.scan.tree)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid Task WIP commit binding",
        ));
    }
    Ok(wip)
}

fn stop_wip_json(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    proof: &TaskStopProof,
    wip: Option<&TaskWip>,
) -> Result<Option<String>> {
    let expected = if matches!(proof, TaskStopProof::ProcessExited { .. }) {
        wip_start_on(tx, scope)?.1
    } else {
        None
    };
    if expected.as_ref() != wip {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task WIP differs from its scanned plan",
        ));
    }
    wip.map(encode_json).transpose()
}

pub(super) fn require_task_source_scope_on(
    conn: &Connection,
    runtime: &CommandScope,
    batch: &CommandScope,
) -> Result<()> {
    if !task_source_scope_is_bound_on(conn, runtime, batch)? {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task native facts are not bound to a recorded start or revision intent",
        ));
    }
    Ok(())
}

fn task_source_scope_is_bound_on(
    conn: &Connection,
    runtime: &CommandScope,
    scope: &CommandScope,
) -> Result<bool> {
    if scope == runtime {
        return Ok(true);
    }
    Ok(db!(conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM task_runtime_intents
             WHERE op_id=?1 AND kind='revision_changed'
               AND (state='applied' OR (state IN ('sending','unknown') AND
                    CASE WHEN json_valid(reason) THEN json_extract(reason,'$.revision_input') END=1))
               AND source_runtime_id=?2 AND scope_json=?3
         )",
        params![scope.op_id, runtime.op_id, encode_json(scope)?],
        |row| row.get(0),
    )))
}

fn require_task_terminal_turn(conn: &Connection, scope: &CommandScope) -> Result<()> {
    task_terminal_turn_binding(conn, scope).map(|_| ())
}

fn task_terminal_outcome(
    conn: &Connection,
    scope: &CommandScope,
    runtime_id: &str,
    turn: &str,
) -> Result<Option<String>> {
    // The native session binding is immutable for an Attempt. A promptless
    // resume can retain its exact turn while changing the Runtime start ID.
    Ok(db!(conn
        .query_row(
            "SELECT json_extract(data,'$.outcome') FROM events
         WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND kind='turn.completed'
           AND ((source IN ('runtime','native_readback') AND runtime_id IS NOT NULL)
                OR (source='runtime_exit' AND runtime_id=?4))
           AND json_extract(data,'$.turn_id')=?5
           AND json_extract(data,'$.outcome') IN ('success','failure','interrupted')
         ORDER BY (source='runtime_exit'),seq DESC LIMIT 1",
            params![scope.task, scope.r#gen, scope.attempt_id, runtime_id, turn],
            |row| row.get(0),
        )
        .optional()))
}

fn unproven_task_terminal_turn() -> Error {
    Error::new(
        ErrorCode::ProcessCustodyUnproven,
        "The exact Task turn terminal outcome is unproven. Retain the original native session and source journal for readback",
    )
}

type TaskTurnBinding = (Option<String>, Option<String>, Option<String>);

/// Identify the last admitted native turn from committed Runtime evidence.
fn task_terminal_turn_binding(conn: &Connection, scope: &CommandScope) -> Result<TaskTurnBinding> {
    let (turn, state, runtime_id, possible_new_turn): (_, Option<String>, Option<String>, bool) =
        db!(conn.query_row(
            "SELECT c.turn_id,c.turn_start_state,
                 (SELECT i.op_id FROM task_runtime_intents i WHERE i.task_id=c.task_id
                    AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='start'
                  ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1),
                 (EXISTS(SELECT 1 FROM task_detector_steers s WHERE s.task_id=c.task_id
                    AND s.attempt_id=c.attempt_id AND s.state IN ('sending','unknown'))
                  OR EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.task_id=c.task_id
                    AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='revision_changed'
                    AND i.state IN ('sending','unknown')))
         FROM task_attempt_custody c WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| Ok((
                row.get::<_, Option<String>>(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?
            )),
        ));
    if possible_new_turn || matches!(state.as_deref(), Some("sending" | "unknown")) {
        return Err(unproven_task_terminal_turn());
    }
    if let Some(turn) = &turn {
        let runtime_id = runtime_id
            .as_deref()
            .ok_or_else(unproven_task_terminal_turn)?;
        if task_terminal_outcome(conn, scope, runtime_id, turn)?.is_none() {
            return Err(unproven_task_terminal_turn());
        }
    } else if !matches!(
        state.as_deref(),
        None | Some("planned" | "refused" | "confirmed_absent")
    ) {
        return Err(unproven_task_terminal_turn());
    }
    Ok((turn, state, runtime_id))
}

fn last_task_terminal_turn_on(
    conn: &Connection,
    scope: &CommandScope,
    runtime_id: &str,
) -> Result<Option<String>> {
    let retained: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(e.data,'$.turn_id') FROM events e
             JOIN task_attempt_custody c
               ON c.task_id=e.task_id AND c.gen=e.task_gen AND c.attempt_id=e.attempt_id
             WHERE e.task_id=?1 AND e.task_gen=?2 AND e.attempt_id=?3 AND e.kind='turn.completed'
               AND c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL
               AND ((e.source IN ('runtime','native_readback') AND e.runtime_id IS NOT NULL)
                    OR (e.source='runtime_exit' AND e.runtime_id=?4))
               AND EXISTS (SELECT 1 FROM task_runtime_intents i
                   WHERE i.op_id=e.runtime_id AND i.task_id=e.task_id AND i.gen=e.task_gen
                     AND i.attempt_id=e.attempt_id AND i.kind='start')
               AND json_extract(e.data,'$.outcome') IN ('success','failure','interrupted')
             ORDER BY e.seq DESC LIMIT 1",
            params![scope.task, scope.r#gen, scope.attempt_id, runtime_id],
            |row| row.get(0),
        )
        .optional());
    match retained {
        Some(turn) => {
            runtime::require_native_key(&turn, "turn_id")?;
            Ok(Some(turn))
        }
        None => Ok(None),
    }
}

fn pending_task_revision_input_on(
    conn: &Connection,
    runtime: &CommandScope,
) -> Result<Option<(CommandScope, String)>> {
    runtime.validate()?;
    let row: Option<(String, String)> = db!(conn
        .query_row(
            "SELECT i.scope_json,i.reason FROM task_runtime_intents i
             JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
             WHERE i.source_runtime_id=?1 AND i.task_id=?2 AND i.gen=?3 AND i.attempt_id=?4
               AND i.kind='revision_changed' AND i.state IN ('sending','unknown')
               AND c.turn_start_op_id='task-turn-' || i.op_id AND c.turn_start_state IN ('sending','unknown')",
            params![runtime.op_id, runtime.task, runtime.r#gen, runtime.attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    let Some((scope, reason)) = row else {
        return Ok(None);
    };
    let reason = TaskIntentReason::read(Some(reason))?;
    if !reason.revision_input {
        return Ok(None);
    }
    let scope: CommandScope = runtime::decode_runtime_json(&scope)?;
    let operation = reason.retry_turn.map_or_else(
        || format!("task-turn-{}", scope.op_id),
        |retry| retry.dispatch_id,
    );
    Ok(Some((scope, operation)))
}

fn task_custody_wait_thread(scope: &CommandScope) -> String {
    format!("task-custody:{}", scope.attempt_id)
}

#[derive(Debug, PartialEq, Eq)]
pub struct TaskTerminalReadback {
    pub runtime: CommandScope,
    pub harness: String,
    pub native_scope: String,
    pub native_ref: String,
    pub turn_id: String,
    pub executable: Option<RouteExecutableIdentity>,
}

fn task_terminal_readback_on(
    conn: &Connection,
    scope: &CommandScope,
    original: Option<&CommandScope>,
    process: &ProcessIdentity,
) -> Result<Option<TaskTerminalReadback>> {
    let (turn, state, runtime_id) = task_terminal_turn_binding(conn, scope)?;
    let (Some(turn_id), Some("applied"), Some(runtime_id)) = (turn, state.as_deref(), runtime_id)
    else {
        return Ok(None);
    };
    task_terminal_readback_for_turn_on(conn, scope, original, process, &runtime_id, &turn_id)
}

/// Build the normal native terminal target for a caller-supplied turn bound
/// to this exact, already-dispatched Runtime. The detector exit path uses the
/// previous turn explicitly because its own unresolved steer makes the normal
/// terminal binding intentionally inconclusive.
pub(super) fn task_terminal_readback_for_turn_on(
    conn: &Connection,
    scope: &CommandScope,
    original: Option<&CommandScope>,
    process: &ProcessIdentity,
    runtime_id: &str,
    turn_id: &str,
) -> Result<Option<TaskTerminalReadback>> {
    scope.validate()?;
    runtime::require_native_key(turn_id, "turn_id")?;
    let encoded: String = db!(conn.query_row(
        "SELECT scope_json FROM task_runtime_intents WHERE op_id=?1",
        [runtime_id],
        |row| row.get(0),
    ));
    let runtime: CommandScope = runtime::decode_runtime_json(&encoded)?;
    if runtime.execution_scope() != scope.execution_scope()
        || original.is_some_and(|original| *original != runtime)
    {
        return Err(unproven_task_terminal_turn());
    }
    let start = runtime::load_task_runtime_intent_on(conn, &runtime)?
        .ok_or_else(unproven_task_terminal_turn)?;
    if start.intent_kind != TaskIntentKind::Start
        || start.dispatch_state != TaskDispatchState::Applied
        || start.scope != runtime
    {
        return Err(unproven_task_terminal_turn());
    }
    let harness = start.attempt.route_binding.harness;
    if start.process_identity.as_ref() != Some(process) {
        return Ok(None);
    }
    Ok(start
        .native_scope
        .zip(start.native_ref)
        .map(|(native_scope, native_ref)| TaskTerminalReadback {
            runtime,
            harness,
            native_scope,
            native_ref,
            turn_id: turn_id.to_owned(),
            executable: start.qualified_executable,
        }))
}

pub(super) mod runtime {
    //! Exact-scope Task runtime outbox and native custody receipts.

    use super::*;
    use eliot_core::{
        AcceptedRouteBinding, AttemptStatus, CommandScope, NativeWorkEvidence, ProcessIdentity,
        RecoveryEvidence, TaskAttempt, TaskExecutionEvent, TaskExecutionFact, TaskExecutionIntent,
        api::TaskStatus, reduce_task_execution,
    };
    use rusqlite::{Connection, OptionalExtension, Transaction, params};

    const TASK_CLAIM_EXPIRATIONS: &str = "
        SELECT i.scope_json, i.task_id, i.op_id, CASE WHEN a.role IN ('reviewer','analyst') THEN a.deadline_ms
            ELSE MAX(a.deadline_ms, COALESCE(CASE WHEN json_valid(i.reason)
                THEN json_extract(i.reason,'$.wait.expire_at_ms') END, 0)) END AS deadline
        FROM tasks t
        JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
        JOIN task_runtime_intents i ON i.op_id=(
          SELECT latest.op_id FROM task_runtime_intents latest
          WHERE latest.task_id=t.id AND latest.gen=t.gen AND latest.attempt_id=a.attempt_id
            AND latest.kind='start' ORDER BY latest.created_at DESC,latest.rev DESC,latest.op_id DESC LIMIT 1)
        WHERE (((t.status='claimed' OR (t.status='held' AND t.held_reason='children' AND a.role='manager'))
                AND a.status='starting')
            OR (t.status='review' AND a.role='reviewer' AND a.status IN ('starting','running'))
            OR (t.status='held' AND t.held_reason='analysis' AND a.role='analyst'
                AND a.status IN ('starting','running')))
          AND i.state IN ('planned','sending','unknown','applied','refused')
          AND NOT EXISTS (SELECT 1 FROM task_remote_runtimes rr
              WHERE rr.swarm_task_id=i.task_id AND rr.gen=i.gen AND rr.attempt_id=i.attempt_id)";

    const TASK_RUNTIME_DISPATCH: &str = "
        WITH dispatch AS (
          SELECT i.scope_json, i.task_id, i.op_id, i.created_at,
                 NOT (i.kind='start' AND i.state='planned') AS control,
                 COALESCE(CASE WHEN json_valid(i.reason)
                     THEN json_extract(i.reason,'$.wait.retry_at_ms') END, CASE
                    WHEN i.kind='revision_changed' AND i.state<>'applied'
                      OR i.kind='start' AND i.state IN ('sending','unknown')
                    THEN i.updated_at+1000
                    ELSE i.updated_at
                 END) AS deadline,
                 CASE
                    WHEN i.kind='stop' THEN 0
                    WHEN i.state IN ('sending','unknown') THEN 1
                    ELSE 2
                 END AS priority
          FROM task_runtime_intents i
          JOIN tasks t ON t.id=i.task_id
          JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
          JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
          WHERE (?3 IS NULL OR i.task_id=?3)
           AND i.task_id NOT IN (SELECT key FROM json_each(?2) WHERE value)
          AND NOT EXISTS (
            SELECT 1 FROM tasks held_gate
            WHERE held_gate.id=i.task_id
              AND i.kind='start' AND i.state='planned'
              AND json_extract(held_gate.gate_wait,'$.retained_start_scope.op_id')=i.op_id
              AND json_extract(held_gate.gate_wait,'$.state')<>'approved'
              AND EXISTS (
                SELECT 1 FROM accepted_definitions workflow
                WHERE workflow.kind='workflow'
                  AND workflow.revision=(SELECT MAX(current.revision) FROM accepted_definitions current WHERE current.kind='workflow')
                  AND json_extract(workflow.definition,'$.gate.claim')='owner'
                  AND json_extract(held_gate.gate_wait,'$.workflow_rev')=workflow.revision
              )
          )
          AND NOT EXISTS (SELECT 1 FROM task_remote_runtimes rr
              WHERE rr.swarm_task_id=i.task_id AND rr.gen=i.gen AND rr.attempt_id=i.attempt_id
                AND (i.kind NOT IN ('stop','revision_changed') OR rr.orphan=1 OR rr.terminal_id IS NOT NULL))
          AND (
            i.state='planned' AND (i.kind='stop' OR
              (i.kind='start' AND a.status='starting' AND t.current_attempt_id=i.attempt_id AND (
                (a.role='executor' AND t.status IN ('claimed','running'))
                OR (a.role='analyst' AND t.status='held' AND t.held_reason='analysis')
                OR (a.role='manager' AND t.status='held' AND t.held_reason='children')
                OR (a.role='reviewer' AND t.status='review')
              )))
            OR (i.kind='stop' AND i.state IN ('sending','unknown'))
            OR (i.kind='revision_changed' AND i.state='planned' AND EXISTS (
              SELECT 1 FROM task_remote_runtimes rr
              WHERE rr.swarm_task_id=i.task_id AND rr.gen=i.gen AND rr.attempt_id=i.attempt_id
                AND rr.orphan=0 AND rr.terminal_id IS NULL
            ))
            OR (
              i.kind='start' AND i.state IN ('sending','unknown') AND i.rev<t.rev
              AND t.current_attempt_id=i.attempt_id AND t.status IN ('claimed','running')
              AND a.status IN ('starting','running') AND a.authorized_rev=t.rev
            )
            OR (
              i.kind='start' AND i.state IN ('sending','unknown','applied')
              AND a.status IN ('starting','running','stopping','lost')
              AND (CASE WHEN json_valid(i.reason)
                       THEN json_extract(i.reason,'$.wait.recover_start') END = 1
                   OR (c.turn_start_state='confirmed_absent' AND instr(c.turn_start_op_id,'task-turn-')<>1
                       AND a.status='starting' AND a.authorized_rev=i.rev
                       AND t.current_attempt_id=i.attempt_id AND t.rev=i.rev AND t.gen=i.gen))
              AND NOT EXISTS (
                SELECT 1 FROM task_runtime_intents newer
                WHERE newer.task_id=i.task_id AND newer.gen=i.gen AND newer.attempt_id=i.attempt_id
                  AND newer.kind='start'
                  AND (newer.created_at,newer.rev,newer.op_id)>(i.created_at,i.rev,i.op_id)
              )
            )
            OR (
              i.kind='revision_changed' AND i.state IN ('sending','unknown')
              AND c.process_identity_json IS NOT NULL
            )
            OR (
              i.kind='revision_changed' AND i.state IN ('planned','applied')
              AND t.current_attempt_id=i.attempt_id AND t.rev=i.rev AND t.gen=i.gen
              AND t.status IN ('claimed','running') AND a.authorized_rev=i.rev
              AND a.status IN ('starting','running') AND c.process_identity_json IS NOT NULL
              AND (t.status='running' OR a.deadline_ms>?1)
              AND (
                (i.state='planned' AND NOT EXISTS (
                   SELECT 1 FROM task_runtime_intents old
                   WHERE old.task_id=i.task_id AND old.gen=i.gen
                     AND old.attempt_id=i.attempt_id AND old.rev<i.rev
                     AND old.kind IN ('start','revision_changed','readback')
                     AND old.state IN ('planned','sending','unknown')
                ))
                OR (i.state='applied' AND (c.turn_start_state='confirmed_absent'
                    OR c.turn_start_op_id IS NOT 'task-turn-' || i.op_id))
              )
            )
          )
        )";

    pub(super) fn load_task_runtime_intent_on(
        conn: &Connection,
        scope: &CommandScope,
    ) -> Result<Option<TaskRuntimeIntent>> {
        scope.validate()?;
        let row = conn
        .query_row(
            "SELECT i.scope_json,i.kind,i.state,i.updated_at,i.reason,
                    t.project_id,a.role,a.n,a.authorized_rev,a.status,
                    a.native_work,a.deadline_ms,a.route_binding_json,
                    c.custody_namespace,c.workspace_json,c.workspace_ready,c.workspace_state,
                    c.workspace_process_json,c.qualification_binding_json,c.qualified_executable_json,
                    c.process_identity_json,c.native_scope,c.native_ref,c.turn_id,c.stop_proof_json,
                    w.definition,c.turn_start_op_id,c.turn_start_state,
                    (SELECT scope_json FROM task_runtime_intents si
                      WHERE si.task_id=i.task_id AND si.gen=i.gen AND si.attempt_id=i.attempt_id
                        AND si.kind='start' ORDER BY si.created_at,si.rev,si.op_id LIMIT 1),
                    (SELECT si.scope_json FROM task_runtime_intents si
                      WHERE si.task_id=i.task_id AND si.gen=i.gen AND si.attempt_id=i.attempt_id
                        AND si.kind='start' AND i.kind='stop'
                        AND (CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.reason')
                                  ELSE i.reason END = 'revision_boundary_timeout'
                             OR (CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.reason')
                                      ELSE i.reason END = 'owner_stop'
                                 AND si.state IN ('sending','unknown')))
                      ORDER BY si.created_at DESC,si.rev DESC,si.op_id DESC LIMIT 1),
                    a.independence,
                    (i.kind='start' AND i.state IN ('planned','sending','refused')
                     AND c.process_identity_json IS NULL
                     AND c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL
                     AND COALESCE(c.turn_start_state,'') NOT IN ('sending','unknown')
                     AND EXISTS (
                       SELECT 1 FROM task_runtime_intents s
                       WHERE s.task_id=i.task_id AND s.gen=i.gen AND s.attempt_id=i.attempt_id
                         AND s.kind='stop' AND s.state='confirmed_absent')
                     AND NOT EXISTS (
                       SELECT 1 FROM task_runtime_intents p
                       WHERE p.task_id=i.task_id AND p.gen=i.gen AND p.attempt_id=i.attempt_id
                         AND p.op_id<>i.op_id
                         AND p.kind IN ('start','stop','readback','revision_changed')
                         AND (p.state IN ('sending','unknown') OR (p.kind='stop' AND p.state='planned')))),
                    (SELECT s.wip_json FROM task_runtime_intents s
                      WHERE s.task_id=i.task_id AND s.gen=i.gen AND s.attempt_id=i.attempt_id
                        AND s.kind='stop' AND s.state='confirmed_absent'
                      ORDER BY s.created_at DESC,s.op_id DESC LIMIT 1),
                    CASE WHEN ar.start_op_id=i.op_id AND i.kind='start'
                         THEN json_object('native_scope',ar.native_scope,'native_ref',ar.native_ref) END,
                    ar.start_op_id IS NOT NULL
             FROM task_runtime_intents i
             JOIN tasks t ON t.id=i.task_id
             JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
             JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
             LEFT JOIN task_adoption_receipts ar ON ar.task_id=i.task_id
                 AND ar.gen=i.gen AND ar.attempt_id=i.attempt_id
             LEFT JOIN export_pending w ON w.task_id=i.task_id AND w.rev=a.authorized_rev
             WHERE i.op_id=?1",
            [&scope.op_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, String>(9)?,
                    row.get::<_, String>(10)?,
                    row.get::<_, i64>(11)?,
                    row.get::<_, String>(12)?,
                    row.get::<_, String>(13)?,
                    row.get::<_, Option<String>>(14)?,
                    row.get::<_, bool>(15)?,
                    row.get::<_, String>(16)?,
                    row.get::<_, Option<String>>(17)?,
                    row.get::<_, Option<String>>(18)?,
                    row.get::<_, Option<String>>(19)?,
                    row.get::<_, Option<String>>(20)?,
                    row.get::<_, Option<String>>(21)?,
                    row.get::<_, Option<String>>(22)?,
                    row.get::<_, Option<String>>(23)?,
                    row.get::<_, Option<String>>(24)?,
                    row.get::<_, Option<String>>(25)?,
                    row.get::<_, Option<String>>(26)?,
                    row.get::<_, Option<String>>(27)?,
                    row.get::<_, Option<String>>(28)?,
                    row.get::<_, Option<String>>(29)?,
                    row.get::<_, Option<String>>(30)?,
                    row.get::<_, bool>(31)?,
                    row.get::<_, Option<String>>(32)?,
                    row.get::<_, Option<String>>(33)?,
                    row.get::<_, bool>(34)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
        let Some((
            scope_json,
            kind,
            dispatch,
            updated_at,
            reason,
            project_id,
            role,
            n,
            authorized_rev,
            status,
            native_work,
            deadline_ms,
            route_binding_json,
            custody_namespace,
            workspace_json,
            workspace_ready,
            workspace_state,
            workspace_process_json,
            qualification_binding_json,
            qualified_executable_json,
            process_identity_json,
            native_scope,
            native_ref,
            turn_id,
            stop_proof_json,
            task_definition_json,
            turn_start_op_id,
            turn_start_state,
            original_start_scope_json,
            recovery_start_scope_json,
            independence,
            retained_resume,
            wip_json,
            external_adoption_json,
            adopted_attempt,
        )) = row
        else {
            return Ok(None);
        };
        let stored_scope: CommandScope = decode_runtime_json(&scope_json)?;
        if stored_scope != *scope {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Task runtime operation scope does not match its stored receipt",
            ));
        }
        let route_binding: AcceptedRouteBinding = decode_runtime_json(&route_binding_json)?;
        let attempt = TaskAttempt {
            id: scope.attempt_id.clone(),
            task: scope.task.clone(),
            role: read_runtime_enum(&role)?,
            n,
            r#gen: scope.r#gen,
            authorized_rev,
            route_binding,
            deadline_ms,
            status: read_runtime_enum(&status)?,
            native_work: read_runtime_enum(&native_work)?,
            independence: independence.as_deref().map(read_runtime_enum).transpose()?,
        };
        if !scope_matches_attempt(scope, &attempt) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task runtime receipt is not bound to its Attempt",
            ));
        }
        let workspace = workspace_json
            .map(|workspace_json| {
                let stored: StoredTaskWorkspace = decode_runtime_json(&workspace_json)?;
                let workspace_scope = original_start_scope_json
                    .as_deref()
                    .map(decode_runtime_json)
                    .transpose()?
                    .unwrap_or_else(|| scope.clone());
                Ok::<_, Error>(TaskWorkspaceCustody {
                    scope: workspace_scope,
                    project_id: project_id.clone(),
                    attempt: attempt.clone(),
                    preparation: Some(stored.preparation),
                    handoff: stored.handoff,
                    ready: workspace_ready,
                    state: workspace_state.clone(),
                    workspace_process: workspace_process_json
                        .as_deref()
                        .map(decode_runtime_json)
                        .transpose()?,
                    task_definition: task_definition_json
                        .as_deref()
                        .map(decode_runtime_json)
                        .transpose()?,
                    stop_proof: stop_proof_json
                        .as_deref()
                        .map(decode_runtime_json)
                        .transpose()?,
                    wip: wip_json.as_deref().map(decode_wip).transpose()?,
                })
            })
            .transpose()?;
        let intent_kind = read_runtime_enum(&kind)?;
        let external_adoption = external_adoption_json
            .as_deref()
            .map(decode_runtime_json)
            .transpose()?;
        let reason = TaskIntentReason::read(reason)?;
        let revision_digest =
            if intent_kind == TaskIntentKind::RevisionChanged && !reason.revision_input {
                match reason.reason {
                    Some(ref digest) => {
                        eliot_core::TaskRevisionChangedParams {
                            scope: scope.clone(),
                            task_md_digest: digest.clone(),
                        }
                        .validate()?;
                        Some(digest.clone())
                    }
                    None if matches!(dispatch.as_str(), "planned" | "superseded") => None,
                    None => {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task revision intent has no task.md digest",
                        ));
                    }
                }
            } else {
                None
            };
        Ok(Some(TaskRuntimeIntent {
            scope: scope.clone(),
            project_id,
            attempt,
            qualification_binding: qualification_binding_json
                .as_deref()
                .map(decode_runtime_json)
                .transpose()?,
            intent_kind,
            dispatch_state: read_runtime_enum(&dispatch)?,
            workspace,
            custody_namespace,
            qualified_executable: qualified_executable_json
                .as_deref()
                .map(decode_runtime_json)
                .transpose()?,
            process_identity: process_identity_json
                .as_deref()
                .map(decode_runtime_json)
                .transpose()?,
            native_scope,
            native_ref,
            retained_resume,
            external_adoption,
            adopted_attempt,
            turn_id,
            initial_turn_op_id: turn_start_op_id,
            initial_turn_state: turn_start_state
                .as_deref()
                .map(read_runtime_enum)
                .transpose()?,
            changed_at_ms: updated_at,
            revision_digest,
            revision_input_operation: reason.revision_input.then(|| {
                reason.retry_turn.as_ref().map_or_else(
                    || format!("task-turn-{}", scope.op_id),
                    |turn| turn.dispatch_id.clone(),
                )
            }),
            continuation: if intent_kind == TaskIntentKind::Start {
                reason.reason
            } else {
                None
            },
            recovery_deferred: reason.wait.is_some_and(|wait| wait.recover_start),
            recovery_start: recovery_start_scope_json
                .as_deref()
                .map(decode_runtime_json)
                .transpose()?,
            recovery_exit: reason.recovery_exit,
        }))
    }

    pub(super) fn begin_task_start_tx(
        tx: &Transaction<'_>,
        intent: &TaskRuntimeIntent,
        qualification: &RouteQualificationBinding,
        executable: &RouteExecutableIdentity,
        now: i64,
    ) -> Result<bool> {
        if !task_start_authority_on(tx, intent, qualification, executable, now)? {
            return Ok(false);
        }
        let scope = &intent.scope;
        let changed = tx
            .execute(
                "UPDATE task_runtime_intents SET state='sending',updated_at=?2
             WHERE op_id=?1 AND kind='start' AND state='planned'",
                params![scope.op_id, now],
            )
            .map_err(sql_error!())?;
        if changed != 1 {
            return Ok(false);
        }
        let changed = tx
            .execute(
                "UPDATE task_attempt_custody SET qualified_executable_json=?4,updated_at=?5,
                qualification_binding_json=?6
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![
                    scope.task,
                    scope.r#gen,
                    scope.attempt_id,
                    encode_runtime_json(executable)?,
                    now,
                    encode_runtime_json(qualification)?,
                ],
            )
            .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Task qualification custody changed",
            ));
        }
        Ok(true)
    }

    impl Store {
        pub fn task_runtime_intent(
            &self,
            scope: &CommandScope,
        ) -> Result<Option<TaskRuntimeIntent>> {
            self.ensure_committed_reads()?;
            load_task_runtime_intent_on(&self.connection, scope)
        }

        pub fn next_task_runtime_intent(
            &self,
            task_id: &str,
            now: i64,
        ) -> Result<Option<(CommandScope, bool)>> {
            self.ensure_committed_reads()?;
            let mut query = db!(self.connection.prepare_cached(&format!(
                "{TASK_RUNTIME_DISPATCH}
                 SELECT scope_json,control FROM dispatch WHERE deadline<=?1
                 ORDER BY control DESC,priority,deadline,created_at,op_id LIMIT 1",
            )));
            let dispatch = db!(query
                .query_row(params![now, "{}", task_id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
                })
                .optional());
            dispatch
                .map(|(scope, control)| Ok((decode_runtime_json(&scope)?, control)))
                .transpose()
        }

        /// The old exact turn must settle before a new definition can be sent.
        pub fn task_revision_input_ready(&self, scope: &CommandScope) -> Result<bool> {
            self.ensure_committed_reads()?;
            match require_task_terminal_turn(&self.connection, scope) {
                Ok(()) => Ok(true),
                Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => Ok(false),
                Err(error) => Err(error),
            }
        }

        /// Settle an exact revision outcome. Only absence re-arms a current
        /// revision. An account refusal settles the intent and holds the Task
        /// together, while an obsolete revision retires without a Hold.
        pub fn settle_task_revision(
            &mut self,
            request: &eliot_core::TaskRevisionChangedParams,
            outcome: TaskRevisionOutcome<'_>,
            now: i64,
        ) -> Result<Change<bool>> {
            request.validate()?;
            if let TaskRevisionOutcome::Acknowledged(ack) = outcome {
                ack.scope.validate()?;
                eliot_core::TaskRevisionChangedParams {
                    scope: ack.scope.clone(),
                    task_md_digest: ack.task_md_digest.clone(),
                }
                .validate()?;
                if ack.scope != request.scope {
                    return Err(Error::new(
                        ErrorCode::ScopeMismatch,
                        "Task revision ACK scope does not match its request",
                    ));
                }
                if ack.task_md_digest != request.task_md_digest {
                    return Err(Error::new(
                        ErrorCode::StaleRevision,
                        "Task revision ACK digest does not match its request",
                    ));
                }
            }
            self.task_write(|tx| {
                let scope_json = encode_runtime_json(&request.scope)?;
                let row: Option<(String, String, Option<String>)> = tx
                    .query_row(
                        "SELECT kind,state,reason FROM task_runtime_intents
                         WHERE op_id=?1 AND scope_json=?2",
                        params![request.scope.op_id, scope_json],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()
                    .map_err(sql_error!())?;
                let Some((kind, dispatch, reason)) = row else {
                    return Err(Error::new(
                        ErrorCode::NotFound,
                        "Task revision intent was not found",
                    ));
                };
                if kind != "revision_changed" {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "Task operation is not a revision.changed intent",
                    ));
                }
                if TaskIntentReason::read(reason)?.reason.as_deref()
                    != Some(request.task_md_digest.as_str())
                {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Task revision intent digest does not match its request",
                    ));
                }
                let state = load_task_execution_state_on(tx, &request.scope.task)?;
                let current = state.rev == request.scope.rev
                    && state.current_attempt.as_ref().is_some_and(|attempt| {
                        scope_matches_attempt(&request.scope, attempt)
                            && attempt.authorized_rev == request.scope.rev
                            && (state.status == TaskStatus::Running
                                || (state.status == TaskStatus::Claimed
                                    && now < attempt.deadline_ms))
                    });
                if matches!(outcome, TaskRevisionOutcome::Acknowledged(_)) {
                    if dispatch == "applied" {
                        return Ok(Change {
                            value: current,
                            events: Vec::new(),
                        });
                    }
                    if !matches!(dispatch.as_str(), "sending" | "unknown") {
                        return Ok(Change {
                            value: false,
                            events: Vec::new(),
                        });
                    }
                    let changed = tx
                        .execute(
                            "UPDATE task_runtime_intents SET state='applied',updated_at=?2
                             WHERE op_id=?1 AND kind='revision_changed'
                               AND state IN ('sending','unknown') AND scope_json=?3",
                            params![request.scope.op_id, now, scope_json],
                        )
                        .map_err(sql_error!())?;
                    let events = if changed == 1 {
                        vec![insert_daemon_event(
                            tx,
                            now,
                            "task.revision_acknowledged",
                            "task",
                            None,
                            None,
                            json!({
                                "scope": request.scope,
                                "task_md_digest": request.task_md_digest
                            }),
                        )?]
                    } else {
                        Vec::new()
                    };
                    return Ok(Change {
                        value: changed == 1 && current,
                        events,
                    });
                }
                let next_state = match (current, outcome) {
                    (true, TaskRevisionOutcome::AccountRefused) => "refused",
                    (true, _) => "planned",
                    (false, _) => "superseded",
                };
                let changed = tx
                    .execute(
                        "UPDATE task_runtime_intents SET state=?2,updated_at=?3
                         WHERE op_id=?1 AND kind='revision_changed'
                           AND state IN ('sending','unknown') AND scope_json=?4",
                        params![request.scope.op_id, next_state, now, scope_json],
                    )
                    .map_err(sql_error!())?;
                let events = if changed == 1 && next_state == "refused" {
                    hold_running_task_provider_auth_tx(tx, &request.scope, now)?
                } else {
                    Vec::new()
                };
                Ok(Change {
                    value: false,
                    events,
                })
            })
        }

        /// Defer an exact Task operation without releasing its custody or
        /// replaying an uncertain effect. Notify once for the retained intent.
        pub fn defer_task_runtime_intent(
            &mut self,
            scope: &CommandScope,
            work: TaskIntentWork,
            detail: &str,
            now: i64,
        ) -> Result<Vec<Event>> {
            scope.validate()?;
            self.task_write(|tx| {
                let scope_json = encode_runtime_json(scope)?;
                let row: Option<(String, String, Option<String>)> = tx
                    .query_row(
                        "SELECT kind,state,reason FROM task_runtime_intents
                         WHERE op_id=?1 AND scope_json=?2",
                        params![scope.op_id, scope_json],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()
                    .map_err(sql_error!())?;
                let Some((kind, state, reason)) = row else {
                    return Ok(Vec::new());
                };
                if matches!(state.as_str(), "superseded" | "confirmed_absent" | "refused")
                    && !matches!(work, TaskIntentWork::ExpireClaim)
                {
                    return Ok(Vec::new());
                }
                if work == TaskIntentWork::WorkspaceBase
                    && (kind != "start" || state != "planned"
                        || load_task_runtime_intent_on(tx, scope)?.is_none_or(|intent| {
                            intent.attempt.status != AttemptStatus::Starting
                                || scope.validate_for(&intent.attempt).is_err()
                        }))
                {
                    return Ok(Vec::new());
                }
                let mut reason = TaskIntentReason::read(reason)?;
                let failures = reason.wait.as_ref().map_or(0, |wait| wait.failures);
                let mut events = Vec::new();
                let recover_start = work == TaskIntentWork::RecoverStart
                    || reason.wait.as_ref().is_some_and(|wait| wait.recover_start);
                let previous_expiry = reason.wait.as_ref().and_then(|wait| wait.expire_at_ms);
                let retry_at_ms = now.saturating_add((2_000_i64 << failures.min(4)).min(30_000));
                reason.wait = Some(TaskIntentWait {
                    detail: detail.to_owned(),
                    failures: failures.saturating_add(1),
                    retry_at_ms,
                    recover_start,
                    workspace_base: work == TaskIntentWork::WorkspaceBase,
                    infra_probe_failures: None,
                    expire_at_ms: if work == TaskIntentWork::ExpireClaim {
                        Some(retry_at_ms)
                    } else {
                        previous_expiry
                    },
                });
                let next_state = if work == TaskIntentWork::Readback && state == "sending" {
                    "unknown"
                } else {
                    &state
                };
                tx.execute(
                    "UPDATE task_runtime_intents SET state=?2,reason=?3,updated_at=?4 WHERE op_id=?1",
                    params![scope.op_id, next_state, encode_runtime_json(&reason)?, now],
                ).map_err(sql_error!())?;
                if work == TaskIntentWork::WorkspaceBase {
                    super::super::coordination::sync_owner_wait_tx(
                        tx, &format!("task-workspace:{}", scope.task),
                        Some(&task_workspace_owner_wait(Some(retry_at_ms))), now,
                    )?;
                    return Ok(events);
                }
                if work == TaskIntentWork::RecoverStart || (work == TaskIntentWork::Readback && kind == "stop") {
                    if super::super::coordination::owner_wait_delivery_on(tx, &task_custody_wait_thread(scope))?.is_some() {
                        return Ok(events);
                    }
                    super::super::coordination::sync_owner_wait_tx(
                        tx,
                        &task_custody_wait_thread(scope),
                        Some(&core::api::OwnerWait {
                            reason: "task_custody_unproven".into(),
                            next_step: "Swarm will recheck the exact Attempt, including retained native history when available. Its Workspace and capacity stay reserved until custody closes.".into(),
                            next_at_ms: Some(retry_at_ms),
                            owner_action: Some(format!("{detail}. Preserve the Workspace, native session, and original Runtime journal for readback.")),
                        }),
                        now,
                    )?;
                    return Ok(events);
                }
                if failures != 0 {
                    return Ok(events);
                }
                let message = format!("{detail}. Swarm will recheck eligible operations and keep the Workspace reserved while custody is uncertain.");
                events.push(insert_daemon_event(
                    tx,
                    now,
                    "x.user.notify",
                    "daemon",
                    None,
                    None,
                    json!({
                        "title": "Task runtime operation is blocked",
                        "message": message,
                        "task_id": scope.task,
                        "rev": scope.rev,
                        "gen": scope.r#gen,
                        "attempt_id": scope.attempt_id,
                        "operation_id": scope.op_id,
                        "reason": kind,
                        "retry_at_ms": retry_at_ms,
                    }),
                )?);
                Ok(events)
            })
        }

        pub fn task_runtime_recovery_intents(
            &self,
            after: Option<&str>,
            limit: usize,
        ) -> Result<Vec<CommandScope>> {
            self.ensure_committed_reads()?;
            if limit == 0 || limit > MAX_PAGE_ENTRIES {
                return Err(Error::invalid_field(
                    "limit",
                    "Task runtime recovery page size",
                ));
            }
            read_intent_scopes(
            &self.connection,
            "SELECT i.scope_json FROM task_runtime_intents i
             JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
             JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
             WHERE i.kind='start' AND i.state IN ('sending','unknown','applied')
               AND a.status IN ('starting','running','stopping','lost')
               AND NOT EXISTS (SELECT 1 FROM task_runtime_intents park
                 WHERE park.attempt_id=i.attempt_id AND park.kind='stop'
                   AND (park.op_id GLOB 'result-park-*' OR park.op_id GLOB 'detector-park-*'
                     OR park.op_id GLOB 'verdict-stop-*' OR park.op_id GLOB 'edit-stop-*'
                     OR (i.state='applied' AND c.stop_proof_json IS NOT NULL
                       AND CASE WHEN json_valid(park.reason) THEN json_extract(park.reason,'$.reason')
                                ELSE park.reason END = 'cancel')
                     OR CASE WHEN json_valid(park.reason)
                             THEN json_extract(park.reason,'$.recovery_exit.kind') END = 'process_exited')
                   AND park.state IN ('planned','sending','unknown'))
               AND i.op_id=(SELECT newest.op_id FROM task_runtime_intents newest
                 WHERE newest.task_id=i.task_id AND newest.gen=i.gen
                   AND newest.attempt_id=i.attempt_id AND newest.kind='start'
                 ORDER BY newest.created_at DESC,newest.op_id DESC LIMIT 1)
             AND (?1 IS NULL OR i.op_id>?1)
             ORDER BY i.op_id LIMIT ?2",
            after,
            limit,
        )
        }

        /// Force shutdown also visits retained starts with a separate Stop
        /// intent. Their recorded custody still owns the process family.
        pub fn task_runtime_shutdown_intents(
            &self,
            after: Option<&str>,
            limit: usize,
        ) -> Result<Vec<CommandScope>> {
            self.ensure_committed_reads()?;
            if limit == 0 || limit > MAX_PAGE_ENTRIES {
                return Err(Error::invalid_field(
                    "limit",
                    "Task runtime shutdown page size",
                ));
            }
            read_intent_scopes(
                &self.connection,
                "SELECT i.scope_json FROM task_runtime_intents i
                 JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
                 WHERE i.kind='start' AND i.state IN ('sending','unknown','applied')
                   AND c.process_identity_json IS NOT NULL AND c.stop_proof_json IS NULL
                   AND i.op_id=(SELECT newest.op_id FROM task_runtime_intents newest
                     WHERE newest.task_id=i.task_id AND newest.gen=i.gen AND newest.attempt_id=i.attempt_id
                       AND newest.kind='start' AND newest.state IN ('sending','unknown','applied')
                     ORDER BY newest.created_at DESC,newest.op_id DESC LIMIT 1)
                   AND (?1 IS NULL OR i.op_id>?1)
                 ORDER BY i.op_id LIMIT ?2",
                after,
                limit,
            )
        }

        /// Atomically validate the frozen qualification and make the one initial
        /// harness start dispatchable. A false result never authorizes a retry.
        pub fn begin_task_start(
            &mut self,
            scope: &CommandScope,
            qualification: &RouteQualificationBinding,
            executable: &RouteExecutableIdentity,
            now: i64,
        ) -> Result<bool> {
            scope.validate()?;
            self.task_write(|tx| {
                let Some(intent) = load_task_runtime_intent_on(tx, scope)? else {
                    return Ok(false);
                };
                begin_task_start_tx(tx, &intent, qualification, executable, now)
            })
        }

        /// Last read-only fence immediately before the host invokes the native
        /// spawn API. This does not transition Planned or resend any operation.
        pub fn authorize_task_runtime_dispatch(
            &self,
            scope: &CommandScope,
            qualification: &RouteQualificationBinding,
            executable: &RouteExecutableIdentity,
            now: i64,
        ) -> Result<bool> {
            self.ensure_committed_reads()?;
            let intent = load_task_runtime_intent_on(&self.connection, scope)?;
            let Some(intent) = intent else {
                return Ok(false);
            };
            if intent.intent_kind != TaskIntentKind::Start
                || intent.dispatch_state != TaskDispatchState::Sending
                || intent.qualification_binding.as_ref() != Some(qualification)
                || intent.qualified_executable.as_ref() != Some(executable)
                || !matches!(intent.attempt.status, AttemptStatus::Starting)
            {
                return Ok(false);
            }
            let (status, current_attempt, held_reason): (TaskStatus, Option<String>, Option<String>) = self
                .connection
                .query_row(
                    "SELECT status,current_attempt_id,held_reason FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
                    params![scope.task, scope.rev, scope.r#gen],
                    |row| Ok((read_runtime_enum_from_row(row, 0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(sql_error!())?
                .unwrap_or((TaskStatus::Cancelled, None, None));
            if !intent
                .attempt
                .role
                .matches_task(status, held_reason.as_deref())
                || current_attempt.as_deref() != Some(scope.attempt_id.as_str())
                || (status != TaskStatus::Running && intent.attempt.deadline_ms <= now)
            {
                return Ok(false);
            }
            if intent.attempt.role == AttemptRole::Manager {
                require_task_manager_authority(&self.connection, &scope.task, &scope.attempt_id)?;
            }
            if intent.adopted_attempt {
                Self::require_task_adoption_project_on(&self.connection, scope)?;
            }
            require_bound_executor_start_on(&self.connection, &intent)?;
            route_qualification_is_exact(
                &self.connection,
                &intent.attempt.route_binding,
                qualification,
                executable,
                scope,
            )
        }

        pub fn mark_task_start_unknown(
            &mut self,
            scope: &CommandScope,
            native_work: NativeWorkEvidence,
            now: i64,
        ) -> Result<Change<bool>> {
            scope.validate()?;
            self.task_write(|tx| Self::mark_task_start_unknown_on(tx, scope, native_work, now))
        }

        fn mark_task_start_unknown_on(
            tx: &Transaction<'_>,
            scope: &CommandScope,
            native_work: NativeWorkEvidence,
            now: i64,
        ) -> Result<Change<bool>> {
            let changed = tx
                .execute(
                    "UPDATE task_runtime_intents SET state='unknown',updated_at=?2
                     WHERE op_id=?1 AND task_id=?3 AND rev=?4 AND gen=?5
                       AND attempt_id=?6 AND kind='start' AND scope_json=?7 AND state='sending'",
                    params![
                        scope.op_id,
                        now,
                        scope.task,
                        scope.rev,
                        scope.r#gen,
                        scope.attempt_id,
                        encode_runtime_json(scope)?
                    ],
                )
                .map_err(sql_error!())?;
            if changed == 1 {
                tx.execute(
                    "UPDATE task_attempts SET native_work=CASE
                         WHEN native_work='observed' THEN native_work ELSE ?4 END,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![
                        scope.task,
                        scope.r#gen,
                        scope.attempt_id,
                        runtime_enum_text(native_work)?,
                        now
                    ],
                )
                .map_err(sql_error!())?;
                let event = super::super::insert_daemon_event(
                    tx,
                    now,
                    "task.launch_unknown",
                    "task",
                    None,
                    None,
                    serde_json::json!({
                        "task_id": scope.task,
                        "rev": scope.rev,
                        "gen": scope.r#gen,
                        "attempt_id": scope.attempt_id,
                        "operation_id": scope.op_id,
                    }),
                )?;
                return Ok(Change {
                    value: true,
                    events: vec![event],
                });
            }
            Ok(Change {
                value: false,
                events: Vec::new(),
            })
        }

        pub fn record_task_runtime_process(
            &mut self,
            scope: &CommandScope,
            identity: &ProcessIdentity,
            now: i64,
        ) -> Result<()> {
            scope.validate()?;
            validate_process_identity(identity)?;
            self.task_write(|tx| {
                require_start_receipt_state(tx, scope, &["sending", "unknown"])?;
                let existing: Option<String> = tx
                    .query_row(
                        "SELECT process_identity_json FROM task_attempt_custody
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                        params![scope.task, scope.r#gen, scope.attempt_id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(sql_error!())?
                    .flatten();
                if let Some(existing) = existing {
                    let prior: ProcessIdentity = decode_runtime_json(&existing)?;
                    if prior != *identity {
                        return Err(Error::new(
                            ErrorCode::IdConflict,
                            "Task Attempt already has another recorded process identity",
                        ));
                    }
                    return Ok(());
                }
                tx.execute(
                    "UPDATE task_attempt_custody SET process_identity_json=?4,updated_at=?5
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND process_identity_json IS NULL",
                    params![
                        scope.task,
                        scope.r#gen,
                        scope.attempt_id,
                        encode_runtime_json(identity)?,
                        now,
                    ],
                )
                .map_err(sql_error!())?;
                Ok(())
            })
        }

        pub fn record_task_native_session(
            &mut self,
            scope: &CommandScope,
            native_scope: &str,
            native_ref: &str,
            now: i64,
        ) -> Result<Change<bool>> {
            scope.validate()?;
            require_native_key(native_scope, "native_scope")?;
            require_native_key(native_ref, "native_ref")?;
            self.task_write(|tx| {
                require_start_receipt_state(tx, scope, &["sending", "unknown", "applied"])?;
                let changed_adoption: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM task_adoption_receipts
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                       AND (native_scope!=?4 OR native_ref!=?5))",
                        params![
                            scope.task,
                            scope.r#gen,
                            scope.attempt_id,
                            native_scope,
                            native_ref
                        ],
                        |row| row.get(0),
                    )
                    .map_err(sql_error!())?;
                if changed_adoption {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task start receipt does not match its admitted external native session",
                    ));
                }
                let existing: (Option<String>, Option<String>) = tx
                    .query_row(
                        "SELECT native_scope,native_ref FROM task_attempt_custody
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                        params![scope.task, scope.r#gen, scope.attempt_id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(sql_error!())?;
                if existing
                    .0
                    .as_deref()
                    .is_some_and(|value| value != native_scope)
                    || existing
                        .1
                        .as_deref()
                        .is_some_and(|value| value != native_ref)
                {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Task Attempt already has another native session identity",
                    ));
                }
                tx.execute(
                    "UPDATE task_attempt_custody SET native_scope=?4,native_ref=?5,updated_at=?6
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                   AND (native_scope IS NULL OR native_scope=?4)
                   AND (native_ref IS NULL OR native_ref=?5)",
                    params![
                        scope.task,
                        scope.r#gen,
                        scope.attempt_id,
                        native_scope,
                        native_ref,
                        now
                    ],
                )
                .map_err(sql_error!())?;
                let state = load_task_execution_state_on(tx, &scope.task)?;
                let mut events = Vec::new();
                if let Some(attempt) = state.current_attempt.as_ref()
                    && scope_matches_attempt(scope, attempt)
                    && scope.rev < state.rev
                {
                    reconcile_edited_start_on(tx, &state, attempt, scope, now, &mut events)?;
                    return Ok(Change {
                        value: true,
                        events,
                    });
                }
                Ok(Change {
                    value: false,
                    events,
                })
            })
        }

        /// Commit the native turn/start intent before sending the first business
        /// prompt. Repeating this method after an uncertain send returns false.
        pub fn begin_task_initial_turn(
            &mut self,
            scope: &CommandScope,
            turn_op_id: &str,
            text: Result<String>,
            now: i64,
        ) -> Result<Option<(String, core::TaskAttemptInitialSendParams)>> {
            scope.validate()?;
            require_nonempty(turn_op_id, "Task turn operation ID")?;
            self.task_write(|tx| {
                let Some(intent) = load_task_runtime_intent_on(tx, scope)? else {
                    return Ok(None);
                };
                let state = load_task_execution_state_on(tx, &scope.task)?;
                if scope.rev != state.rev
                    || scope.validate_for(&intent.attempt).is_err()
                    || state
                        .current_attempt
                        .as_ref()
                        .is_none_or(|attempt| attempt.id != scope.attempt_id)
                    || (state.status != TaskStatus::Running && now >= intent.attempt.deadline_ms)
                {
                    return Ok(None);
                }
                let revision_input = intent.intent_kind == TaskIntentKind::RevisionChanged
                    && intent.dispatch_state == TaskDispatchState::Planned;
                let boundary = if revision_input {
                    match task_terminal_turn_binding(tx, scope) {
                        Ok(boundary) => Some(boundary),
                        Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => return Ok(None),
                        Err(error) => return Err(error),
                    }
                } else {
                    None
                };
                let command_allowed = match intent.intent_kind {
                    TaskIntentKind::Start => {
                        intent.dispatch_state == TaskDispatchState::Sending
                            && intent
                                .attempt
                                .role
                                .matches_task(state.status, state.held_reason.as_deref())
                            && intent.attempt.status == AttemptStatus::Starting
                    }
                    TaskIntentKind::RevisionChanged => {
                        (revision_input || intent.dispatch_state == TaskDispatchState::Applied)
                            && turn_op_id == format!("task-turn-{}", scope.op_id)
                            && matches!(state.status, TaskStatus::Claimed | TaskStatus::Running)
                            && matches!(
                                intent.attempt.status,
                                AttemptStatus::Starting | AttemptStatus::Running
                            )
                    }
                    _ => false,
                };
                if !command_allowed {
                    return Ok(None);
                }
                let revision_turn = intent.intent_kind == TaskIntentKind::RevisionChanged;
                let retry = intent.initial_turn_state == Some(TaskDispatchState::ConfirmedAbsent);
                if !retry
                    && intent
                        .initial_turn_op_id
                        .as_deref()
                        .is_some_and(|previous| !revision_turn || previous == turn_op_id)
                {
                    return Ok(None);
                }
                let dispatch_id = if retry && revision_turn {
                    Ulid::generate().to_string()
                } else {
                    turn_op_id.to_owned()
                };
                if intent.attempt.role == AttemptRole::Manager {
                    require_task_manager_authority(tx, &scope.task, &scope.attempt_id)?;
                }
                if provider_holds::task_route_hold_on(
                    tx,
                    &intent.attempt.route_binding,
                    Some(scope),
                )?
                .is_some()
                {
                    return Err(Error::new(
                        ErrorCode::ProviderHeld,
                        "Task route entered a provider Hold",
                    ));
                }
                let config = super::config_overlay::task_send_config(tx, scope)?;
                let previous_turn_id = match boundary {
                    Some((turn, state, runtime_id)) => {
                        let runtime_id = runtime_id.ok_or_else(unproven_task_terminal_turn)?;
                        // Older Stores could clear the turn on a confirmed-absent send.
                        if turn.is_none() && state.as_deref() == Some("confirmed_absent") {
                            last_task_terminal_turn_on(tx, scope, &runtime_id)?
                        } else {
                            turn
                        }
                    }
                    None => None,
                };
                let changed = tx.execute(
                    "UPDATE task_attempt_custody SET turn_start_op_id=?4,turn_start_state='sending',
                         turn_id=NULL,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND native_scope IS NOT NULL
                       AND native_ref IS NOT NULL AND process_identity_json IS NOT NULL
                       AND (turn_start_op_id IS NULL OR turn_start_state='confirmed_absent' OR ?6)",
                    params![scope.task, scope.r#gen, scope.attempt_id, turn_op_id, now,
                        revision_turn],
                )
                .map_err(sql_error!())?;
                if changed != 1 {
                    return Ok(None);
                }
                db!(tx.execute(
                    "UPDATE task_runtime_intents SET turn_config_revision=?2 WHERE op_id=?1",
                    params![scope.op_id, config.config_revision]
                ));
                let input = corrections::freeze_task_corrections_tx(
                    tx,
                    scope,
                    &dispatch_id,
                    core::TaskAttemptInitialSendParams {
                        scope: scope.clone(),
                        text: text?,
                        next_turn_op_id: None,
                        previous_turn_id,
                        config,
                        corrections: None,
                        correction_texts: Vec::new(),
                    },
                    revision_input,
                )?;
                if revision_input || dispatch_id != turn_op_id {
                    let mut reason = task_intent_reason_on(tx, &scope.op_id)?;
                    if dispatch_id != turn_op_id {
                        reason.retry_turn = Some(RetryInitialTurn {
                            dispatch_id: dispatch_id.clone(),
                            proof: initial_turn_proof_on(tx, &input)?,
                            applied: false,
                        });
                    }
                    if revision_input {
                        let runtime = task_source_runtime_on(tx, scope)?.ok_or_else(|| {
                            Error::new(ErrorCode::SourceIntegrity, "Task correction has no open Runtime")
                        })?;
                        reason.revision_input = true;
                        reason.previous_turn_id.clone_from(&input.previous_turn_id);
                        db!(tx.execute(
                            "UPDATE task_runtime_intents SET state='sending',source_runtime_id=?2,updated_at=?3
                             WHERE op_id=?1 AND kind='revision_changed' AND state='planned'",
                            params![scope.op_id, runtime.op_id, now],
                        ));
                    }
                    write_task_intent_reason_tx(tx, &scope.op_id, &reason)?;
                }
                Ok(Some((dispatch_id, input)))
            })
        }

        pub fn note_task_turn_send_failure(
            &mut self,
            input: &core::TaskAttemptInitialSendParams,
            turn_op_id: &str,
            not_dispatched: bool,
            now: i64,
        ) -> Result<bool> {
            let scope = &input.scope;
            scope.validate()?;
            require_nonempty(turn_op_id, "Task turn operation ID")?;
            self.task_write(|tx| {
                let Some(intent) = load_task_runtime_intent_on(tx, scope)? else {
                    return Ok(false);
                };
                let logical_id = if intent.intent_kind == TaskIntentKind::RevisionChanged {
                    let logical_id = format!("task-turn-{}", scope.op_id);
                    if !matches_revision_turn_dispatch(tx, scope, &logical_id, turn_op_id)? {
                        return Ok(false);
                    }
                    logical_id
                } else {
                    turn_op_id.to_owned()
                };
                let changed = tx
                    .execute(
                        "UPDATE task_attempt_custody
                         SET turn_start_state=CASE WHEN ?6 THEN 'confirmed_absent' ELSE 'unknown' END,
                             turn_id=CASE WHEN ?6 AND turn_id IS NULL THEN ?7 ELSE turn_id END,
                             updated_at=?4
                         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND turn_start_op_id=?5
                           AND (turn_start_state='sending' OR (?6 AND turn_start_state='unknown'))",
                        params![scope.task, scope.r#gen, scope.attempt_id, now, logical_id,
                            not_dispatched, input.previous_turn_id],
                    )
                    .map_err(sql_error!())?;
                if changed == 1 && intent.revision_input_operation.is_some() {
                    db!(tx.execute(
                        "UPDATE task_runtime_intents SET state=CASE
                            WHEN NOT ?2 THEN 'unknown'
                            WHEN EXISTS(SELECT 1 FROM tasks t WHERE t.id=task_runtime_intents.task_id AND t.rev=task_runtime_intents.rev
                                        AND t.gen=task_runtime_intents.gen AND t.current_attempt_id=task_runtime_intents.attempt_id)
                            THEN 'planned' ELSE 'superseded' END,updated_at=?3
                         WHERE op_id=?1 AND state IN ('sending','unknown')",
                        params![scope.op_id, not_dispatched, now],
                    ));
                }
                if changed == 1 && not_dispatched {
                    corrections::release_unsent_task_corrections_tx(tx, scope, turn_op_id)?;
                    let mut reason = task_intent_reason_on(tx, &scope.op_id)?;
                    reason.unsent_turns.insert(turn_op_id.to_owned(), initial_turn_proof_on(tx, input)?);
                    write_task_intent_reason_tx(tx, &scope.op_id, &reason)?;
                }
                Ok(changed == 1)
            })
        }

        /// Prove a retired initial-send operation against the exact Runtime journal.
        pub fn prove_task_initial_turn_retry(
            &self,
            runtime: &CommandScope,
            turn_op_id: &str,
            rev: i64,
            digest: &[u8; 32],
            terminal: bool,
        ) -> Result<bool> {
            self.ensure_committed_reads()?;
            let mut statement = db!(self.connection.prepare_cached(
                "SELECT i.reason, COALESCE(i.kind='revision_changed'
                              AND c.turn_start_op_id='task-turn-' || i.op_id
                              AND (CASE WHEN ?5 THEN c.turn_start_state IN ('applied','confirmed_absent')
                                        ELSE c.turn_start_state IN ('sending','unknown','applied','confirmed_absent') END),0)
                 FROM task_runtime_intents i JOIN task_attempt_custody c
                   ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
                 WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.rev=?4
                   AND i.kind IN ('start','revision_changed') AND json_valid(i.reason)"
            ));
            let rows = db!(statement.query_map(
                params![
                    runtime.task,
                    runtime.r#gen,
                    runtime.attempt_id,
                    rev,
                    terminal
                ],
                |row| Ok((row.get(0)?, row.get::<_, bool>(1)?)),
            ));
            let exact = |turn: &InitialTurnProof| {
                turn.runtime_id.as_deref() == Some(runtime.op_id.as_str()) && &turn.digest == digest
            };
            for row in rows {
                let (raw, current) = db!(row);
                let reason = TaskIntentReason::read(raw)?;
                if reason.unsent_turns.get(turn_op_id).is_some_and(exact)
                    || reason.retry_turn.as_ref().is_some_and(|turn| {
                        (current || turn.applied)
                            && turn.dispatch_id == turn_op_id
                            && exact(&turn.proof)
                    })
                {
                    return Ok(true);
                }
            }
            Ok(false)
        }

        pub fn record_task_turn(
            &mut self,
            scope: &CommandScope,
            turn_op_id: &str,
            turn_id: &str,
            stop_op_id: &str,
            now: i64,
        ) -> Result<Change<bool>> {
            scope.validate()?;
            require_nonempty(turn_op_id, "Task turn operation ID")?;
            require_nonempty(stop_op_id, "Task stop operation ID")?;
            require_native_key(turn_id, "turn_id")?;
            self.task_write(|tx| {
                Self::record_task_turn_tx(tx, scope, turn_op_id, turn_id, stop_op_id, now)
            })
        }

        pub(super) fn record_task_turn_tx(
            tx: &Transaction<'_>,
            scope: &CommandScope,
            turn_op_id: &str,
            turn_id: &str,
            stop_op_id: &str,
            now: i64,
        ) -> Result<Change<bool>> {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let superseded = state.rev != scope.rev
                || state.r#gen != scope.r#gen
                || state
                    .current_attempt
                    .as_ref()
                    .is_none_or(|attempt| attempt.id != scope.attempt_id);
            let intent = load_task_runtime_intent_on(tx, scope)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task turn scope was not found"))?;
            let revision_turn = intent.intent_kind == TaskIntentKind::RevisionChanged;
            let revision_input = intent.revision_input_operation.as_deref() == Some(turn_op_id);
            let superseded = if revision_input && !superseded {
                match require_current_task_scope_on(tx, scope) {
                    Ok(()) => false,
                    Err(error)
                        if matches!(
                            error.code,
                            ErrorCode::StaleRevision | ErrorCode::StaleGeneration
                        ) =>
                    {
                        true
                    }
                    Err(error) => return Err(error),
                }
            } else {
                superseded
            };
            let logical_id = if revision_turn {
                format!("task-turn-{}", scope.op_id)
            } else {
                turn_op_id.to_owned()
            };
            let turn_authorized = if revision_turn {
                (intent.dispatch_state == TaskDispatchState::Applied
                    || (revision_input
                        && matches!(
                            intent.dispatch_state,
                            TaskDispatchState::Sending | TaskDispatchState::Unknown
                        )))
                    && matches_revision_turn_dispatch(tx, scope, &logical_id, turn_op_id)?
            } else {
                intent.intent_kind == TaskIntentKind::Start
                    && matches!(
                        intent.dispatch_state,
                        TaskDispatchState::Sending
                            | TaskDispatchState::Unknown
                            | TaskDispatchState::Applied
                    )
            };
            if !turn_authorized {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task turn scope has no sent start or acknowledged revision",
                ));
            }
            let receipt: Option<(Option<String>, Option<String>, Option<String>)> = tx
                .query_row(
                    "SELECT turn_id,turn_start_op_id,turn_start_state FROM task_attempt_custody
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            let Some((prior, stored_op, turn_state)) = receipt else {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    "Task Attempt custody was not found",
                ));
            };
            if stored_op.as_deref() != Some(logical_id.as_str()) {
                if superseded {
                    return Ok(Change {
                        value: false,
                        events: Vec::new(),
                    });
                }
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task turn operation does not match its committed intent",
                ));
            }
            if let Some(prior) = prior {
                if prior != turn_id {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Task Attempt already has another native turn id",
                    ));
                }
                return Ok(Change {
                    value: !superseded,
                    events: Vec::new(),
                });
            }
            if !matches!(turn_state.as_deref(), Some("sending" | "unknown")) {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task initial turn is not awaiting a receipt",
                ));
            }
            let (accepted, mut events) = if superseded {
                tx.execute(
                    "UPDATE task_attempts SET native_work='observed',
                         budget_charge=CASE WHEN budget_charge='reserved' THEN 'spent' ELSE budget_charge END,
                         updated_at=?4 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![scope.task, scope.r#gen, scope.attempt_id, now],
                ).map_err(sql_error!())?;
                let mut events = vec![insert_daemon_event(
                    tx,
                    now,
                    "task.turn_superseded",
                    "task",
                    None,
                    None,
                    json!({"scope":scope,"turn_id":turn_id,"turn_op_id":turn_op_id}),
                )?];
                if !revision_turn
                    && let Some(attempt) = state.current_attempt.as_ref()
                    && scope_matches_attempt(scope, attempt)
                {
                    reconcile_edited_start_on(tx, &state, attempt, scope, now, &mut events)?;
                }
                (false, events)
            } else if state.status == TaskStatus::Running {
                if revision_turn && intent.attempt.status == AttemptStatus::Running {
                    (true, Vec::new())
                } else {
                    let transition = reduce_task_execution(
                        &state,
                        &TaskExecutionEvent::ResumeApplied {
                            scope: scope.clone(),
                        },
                    )?;
                    (
                        true,
                        persist_task_execution_transition_tx(tx, &transition, None, now)?,
                    )
                }
            } else {
                let transition = reduce_task_execution(
                    &state,
                    &TaskExecutionEvent::LaunchApplied {
                        scope: scope.clone(),
                        native_work: NativeWorkEvidence::Observed,
                        now_ms: now,
                        stop_op_id: stop_op_id.to_owned(),
                    },
                )?;
                let accepted = transition
                    .facts
                    .iter()
                    .any(|fact| matches!(fact, TaskExecutionFact::LaunchApplied { .. }));
                (
                    accepted,
                    persist_task_execution_transition_tx(tx, &transition, None, now)?,
                )
            };
            tx.execute(
            "UPDATE task_attempt_custody SET turn_id=?4,turn_start_state='applied',updated_at=?5
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
               AND turn_start_op_id=?6 AND turn_id IS NULL",
            params![scope.task, scope.r#gen, scope.attempt_id, turn_id, now, logical_id],
        ).map_err(sql_error!())?;
            if revision_turn && turn_op_id != logical_id {
                let mut reason = task_intent_reason_on(tx, &scope.op_id)?;
                if let Some(retry) = reason.retry_turn.as_mut() {
                    retry.applied = true;
                    write_task_intent_reason_tx(tx, &scope.op_id, &reason)?;
                }
            }
            tx.execute(
                "UPDATE task_runtime_intents SET state='applied',updated_at=?2
             WHERE op_id=?1 AND kind='start' AND state IN ('sending','unknown')",
                params![scope.op_id, now],
            )
            .map_err(sql_error!())?;
            if revision_input {
                db!(tx.execute(
                    "UPDATE task_runtime_intents SET state='applied',updated_at=?2
                     WHERE op_id=?1 AND state IN ('sending','unknown')",
                    params![scope.op_id, now],
                ));
                events.push(insert_daemon_event(
                    tx,
                    now,
                    "task.revision_acknowledged",
                    "task",
                    None,
                    None,
                    json!({"scope":scope,"turn_id":turn_id,"turn_op_id":turn_op_id}),
                )?);
            }
            if accepted && revision_turn && state.status == TaskStatus::Running {
                events.push(insert_daemon_event(
                    tx,
                    now,
                    "task.turn_started",
                    "task",
                    None,
                    None,
                    json!({"scope":scope,"turn_id":turn_id}),
                )?);
            }
            if accepted {
                events.extend(detector::settle_projected_missing_submission_tx(
                    tx, scope, turn_id, now,
                )?);
            }
            Ok(Change {
                value: accepted,
                events,
            })
        }

        pub fn settle_task_launch_refused(
            &mut self,
            scope: &CommandScope,
            refusal: TaskLaunchRefusal,
            auth_process_exit: Option<(&ProcessIdentity, i64)>,
            native_work: NativeWorkEvidence,
            stop_op_id: &str,
            now: i64,
        ) -> Result<Change<bool>> {
            scope.validate()?;
            require_nonempty(stop_op_id, "Task stop operation ID")?;
            self.task_write(|tx| {
            let auth_required = auth_process_exit.is_some();
            let provider_failure = match refusal {
                TaskLaunchRefusal::Provider(kind) => Some(kind),
                _ => None,
            };
            let restored = refusal == TaskLaunchRefusal::RestoredAdoption;
            let permanent = restored || refusal == TaskLaunchRefusal::AdoptionProject;
            let allowed_states: &[&str] = if restored {
                &["unknown"]
            } else if native_work == NativeWorkEvidence::ConfirmedAbsent {
                &["planned", "sending", "superseded"]
            } else {
                &["sending", "unknown"]
            };
            require_start_receipt_state(tx, scope, allowed_states)?;
            let intent = load_task_runtime_intent_on(tx, scope)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "Task start intent was not found")
            })?;
            let current_start_absent = native_work == NativeWorkEvidence::ConfirmedAbsent;
            if restored && (!current_start_absent || !intent.is_unbound_restored_adoption_start()) {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Restored Task start no longer matches the unbound adoption",
                ));
            }
            if intent.dispatch_state == TaskDispatchState::Superseded {
                return Ok(Change { value: false, events: Vec::new() });
            }
            if auth_required {
                let (identity, observed_at_ms) = auth_process_exit.ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProcessCustodyUnproven,
                        "Native authentication refusal has no proved Task plugin exit",
                    )
                })?;
                validate_process_identity(identity)?;
                if intent.process_identity.as_ref() != Some(identity)
                    || intent.dispatch_state != TaskDispatchState::Sending
                    || !current_start_absent
                {
                    return Err(Error::new(
                        ErrorCode::ProcessCustodyUnproven,
                        "Native authentication refusal does not match the active Task start",
                    ));
                }
                let encoded_identity = encode_runtime_json(
                    intent
                        .process_identity
                        .as_ref()
                        .expect("matched retained Task process identity"),
                )?;
                let absent_proof = encode_runtime_json(&TaskStopProof::ConfirmedAbsent {
                    observed_at_ms,
                })?;
                let changed = tx.execute(
                    "UPDATE task_attempt_custody
                     SET process_identity_json=NULL,
                         stop_proof_json=CASE
                           WHEN native_scope IS NOT NULL AND native_ref IS NOT NULL
                             AND stop_proof_json IS NOT NULL
                           THEN stop_proof_json ELSE ?4 END,
                         updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                       AND process_identity_json=?6
                       AND workspace_state IN ('not_reserved','ready','removed')
                       AND (workspace_process_json IS NULL
                            OR workspace_state IN ('ready','removed'))",
                    params![
                        scope.task,
                        scope.r#gen,
                        scope.attempt_id,
                        absent_proof,
                        now,
                        encoded_identity,
                    ],
                ).map_err(sql_error!())?;
                if changed != 1 {
                    return Err(Error::new(
                        ErrorCode::ProcessCustodyUnproven,
                        "Task custody changed before native authentication refusal settled",
                    ));
                }
            }
            if current_start_absent
                && intent.process_identity.is_none()
                && intent.initial_turn_state.is_none()
                && !matches!(refusal, TaskLaunchRefusal::LocalRoute(_))
                && let Some(hold) = provider_holds::task_probe_scope_on(tx, &scope.op_id)?
            {
                let state = load_task_execution_state_on(tx, &scope.task)?;
                if state.status == TaskStatus::Running {
                    let parked = reduce_task_execution(
                        &state,
                        &TaskExecutionEvent::ProviderTrialRefused { scope: scope.clone() },
                    )?;
                    super::super::tasks::set_provider_wait_tx(tx, &scope.task, Some(&hold))?;
                    let mut events = persist_task_execution_transition_tx(tx, &parked, None, now)?;
                    tx.execute(
                        "UPDATE task_attempt_custody SET stop_proof_json=?4,updated_at=?5
                         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                        params![scope.task, scope.r#gen, scope.attempt_id,
                            encode_runtime_json(&TaskStopProof::ConfirmedAbsent { observed_at_ms: now })?, now],
                    ).map_err(sql_error!())?;
                    tx.execute(
                        "UPDATE task_runtime_intents SET state='refused',updated_at=?2 WHERE op_id=?1",
                        params![scope.op_id, now],
                    ).map_err(sql_error!())?;
                    events.push(provider_holds::settle_absent_task_probe_tx(tx, &hold, scope, now)?);
                    return Ok(Change { value: true, events });
                }
            }
            let mut native_work = native_work;
            if current_start_absent && intent.native_ref.is_some() {
                native_work = match intent.attempt.native_work {
                    NativeWorkEvidence::Observed => NativeWorkEvidence::Observed,
                    _ => NativeWorkEvidence::Unknown,
                };
            }
            if current_start_absent {
                let unresolved: bool = tx.query_row(
                    "SELECT c.process_identity_json IS NOT NULL
                       OR (c.workspace_process_json IS NOT NULL AND c.workspace_state NOT IN ('ready','removed'))
                       OR (
                           NOT ?4
                           AND (c.native_scope IS NOT NULL OR c.native_ref IS NOT NULL OR c.turn_start_op_id IS NOT NULL)
                           AND NOT (c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL AND EXISTS (
                             SELECT 1 FROM task_runtime_intents r WHERE r.attempt_id=c.attempt_id
                             AND r.kind='readback' AND r.state='confirmed_absent'))
                           AND NOT (?5=1 AND ?6=1 AND ?7 IS NOT NULL AND ?8 IS NOT NULL
                             AND c.native_ref=?7 AND c.native_scope=?8)
                       )
                     FROM task_attempt_custody c WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3",
                    params![scope.task,scope.r#gen,scope.attempt_id,intent.retained_resume,
                        auth_required, intent.attempt.native_work == NativeWorkEvidence::Observed,
                        intent.native_ref, intent.native_scope],
                    |row| row.get(0),
                ).optional().map_err(sql_error!())?.ok_or_else(|| Error::new(
                    ErrorCode::SourceIntegrity, "Task Attempt custody is missing"))?;
                if unresolved {
                    return Err(Error::new(ErrorCode::ProcessCustodyUnproven,
                        "Task launch refusal cannot claim absence after custody was recorded"));
                }
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let edited_start = scope.rev < intent.attempt.authorized_rev;
            let initial_local_route = match refusal {
                TaskLaunchRefusal::LocalRoute(wait)
                    if state.status == TaskStatus::Claimed
                        && intent.attempt.role == AttemptRole::Executor
                        && intent.attempt.status == AttemptStatus::Starting
                        && intent.dispatch_state == TaskDispatchState::Planned
                        && native_work == NativeWorkEvidence::ConfirmedAbsent
                        && intent.initial_turn_state.is_none()
                        && !edited_start => Some(wait),
                _ => None,
            };
            let adoption_wait = initial_local_route.filter(|_| intent.external_adoption.is_some());
            let events = if current_start_absent && edited_start {
                if matches!(state.status, TaskStatus::Claimed | TaskStatus::Running)
                    && (state.status == TaskStatus::Running || now < intent.attempt.deadline_ms)
                    && intent.attempt.status == AttemptStatus::Starting
                    && state.current_attempt.as_ref().is_some_and(|attempt| attempt.id == scope.attempt_id)
                {
                    let replacement = CommandScope {
                        op_id: Ulid::generate().to_string(),
                        rev: intent.attempt.authorized_rev,
                        ..scope.clone()
                    };
                    insert_task_intent_tx(tx, &replacement, TaskIntentKind::Start, None, now)?;
                }
                Vec::new()
            } else if current_start_absent && intent.attempt.status == AttemptStatus::Stopping {
                // A committed Cancel or TTL already owns the stop path. Settle
                // only this unspawned start so that stop can prove its absence.
                Vec::new()
            } else if let TaskLaunchRefusal::LocalRoute(wait) = refusal
                && current_start_absent
                && intent.dispatch_state == TaskDispatchState::Planned
                && intent.retained_resume
                && intent.attempt.role == AttemptRole::Executor
                && intent.attempt.native_work == NativeWorkEvidence::Observed
                && intent.initial_turn_state.is_none()
                && state.status == TaskStatus::Running
            {
                let transition = reduce_task_execution(&state, &TaskExecutionEvent::RetainedRouteBlocked {
                    scope: scope.clone(),
                    wait,
                })?;
                if let Some(hold) = provider_holds::task_probe_scope_on(tx, &scope.op_id)? {
                    provider_holds::release_unsent_task_probe_tx(tx, &hold, scope, now)?;
                }
                super::super::tasks::set_provider_wait_tx(tx, &scope.task, None)?;
                tx.execute(
                    "UPDATE task_attempt_custody SET stop_proof_json=?4,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![scope.task, scope.r#gen, scope.attempt_id,
                        encode_runtime_json(&TaskStopProof::ConfirmedAbsent { observed_at_ms: now })?, now],
                ).map_err(sql_error!())?;
                persist_task_execution_transition_tx(tx, &transition, None, now)?
            } else {
                let auxiliary_exhausted = provider_failure.is_none()
                    && state.status == TaskStatus::Review
                    && intent.attempt.role == AttemptRole::Reviewer
                    && super::super::tasks::record_review_restart_tx(tx, &scope.task)?;
                if auxiliary_exhausted {
                    super::super::tasks::remember_review_hold_tx(tx, &scope.task)?;
                }
                let mut gate_events = Vec::new();
                let gate_superseded = if !permanent
                    && state.status == TaskStatus::Claimed && intent.attempt.role == AttemptRole::Executor
                    && intent.dispatch_state == TaskDispatchState::Planned && current_start_absent
                    && adoption_wait.is_none() {
                    super::admission_gate::supersede_unsent_start_tx(tx, &intent, now, &mut gate_events)?
                } else { None };
                let initial_route_wait = initial_local_route.is_some() && gate_superseded.is_none();
                let event = if initial_route_wait {
                    TaskExecutionEvent::InitialRouteRefused { scope: scope.clone(), adoption_wait }
                } else {
                    TaskExecutionEvent::LaunchRefused {
                        scope: scope.clone(),
                        permanent,
                        route_failure: provider_failure.is_some(),
                        auth_required,
                        native_work,
                        stop_op_id: stop_op_id.to_owned(),
                        auxiliary_exhausted,
                        gate_superseded,
                    }
                };
                let transition = reduce_task_execution(&state, &event)?;
                let mut events = Vec::new();
                if gate_superseded.is_none()
                    && let Some(kind) = provider_failure
                {
                    let hold = provider_holds::record_task_launch_hold_tx(
                        tx,
                        &intent.attempt.route_binding,
                        kind,
                        now,
                    )?;
                    if transition.state.held_reason.as_deref() == Some("provider") {
                        super::super::tasks::set_provider_wait_tx(tx, &scope.task, Some(&hold.value))?;
                    }
                    events.extend(hold.events);
                }
                events.extend(persist_task_execution_transition_tx(tx, &transition, intent.qualification_binding.as_ref(), now)?);
                events.extend(gate_events);
                if initial_route_wait || (provider_failure.is_some() && gate_superseded.is_none()) {
                    events
                } else {
                let message = if restored {
                    "The restored adoption had no dispatched Runtime. Review the original adoption receipt and its native session."
                } else if refusal == TaskLaunchRefusal::AdoptionProject {
                    "The Project registration changed after Task adoption. Review the accepted Project before restarting this Task."
                } else if gate_superseded.is_some() {
                    "The approved executor basis changed before launch. Swarm will recheck admission before trying another start."
                } else if transition.state.status == TaskStatus::Held {
                    "Repeated launch failures held the Task. Review its Workspace and launch configuration."
                } else {
                    "The scheduler will retry when prior custody is closed and admission permits."
                };
                events.push(insert_daemon_event(tx, now, "x.user.notify", "daemon", None, None, json!({
                    "title": "Task launch failed", "message": message, "task_id": scope.task,
                    "attempt_id": scope.attempt_id, "operation_id": scope.op_id,
                }))?);
                events
                }
            };
            tx.execute(
                "UPDATE task_runtime_intents SET state='refused',updated_at=?2,
                    budget_wall_ms=CASE WHEN ?7 AND budget_terminal_seq IS NULL THEN NULL ELSE budget_wall_ms END
                 WHERE op_id=?1 AND task_id=?3 AND rev=?4 AND gen=?5 AND attempt_id=?6
                   AND kind='start' AND state IN ('planned','sending','unknown')",
                params![
                    scope.op_id,
                    now,
                    scope.task,
                    scope.rev,
                    scope.r#gen,
                    scope.attempt_id,
                    current_start_absent,
                ],
            )
            .map_err(sql_error!())?;
            if current_start_absent && intent.external_adoption.is_some() && adoption_wait.is_none() {
                tx.execute(
                    "UPDATE task_adoption_receipts SET state='refused',updated_at=?2
                     WHERE task_id=?1 AND gen=?3 AND attempt_id=?4
                       AND start_op_id=?5 AND state='admitted'",
                    params![scope.task, now, scope.r#gen, scope.attempt_id, scope.op_id],
                )
                .map_err(sql_error!())?;
            }
            Ok(Change {
                value: current_start_absent,
                events,
            })
        })
        }

        pub fn record_task_stop_proof(
            &mut self,
            scope: &CommandScope,
            proof: &TaskStopProof,
            wip: Option<&TaskWip>,
            now: i64,
        ) -> Result<Change<bool>> {
            scope.validate()?;
            if let TaskStopProof::ProcessExited { identity, .. } = proof {
                validate_process_identity(identity)?;
            }
            self.task_write(|tx| Self::record_task_stop_proof_on(tx, scope, proof, wip, now))
        }

        fn record_task_stop_proof_on(
            tx: &Transaction<'_>,
            scope: &CommandScope,
            proof: &TaskStopProof,
            wip: Option<&TaskWip>,
            now: i64,
        ) -> Result<Change<bool>> {
            require_stop_receipt_state(tx, scope, &["sending"])?;
            let (process, existing): (Option<String>, Option<String>) = tx
                .query_row(
                    "SELECT process_identity_json,stop_proof_json FROM task_attempt_custody
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(sql_error!())?;
            let stored_identity: Option<ProcessIdentity> =
                process.as_deref().map(decode_runtime_json).transpose()?;
            let canonical_proof = match (proof, stored_identity.as_ref()) {
                (
                    TaskStopProof::ProcessExited {
                        identity,
                        exit_code,
                        observed_at_ms,
                    },
                    Some(stored),
                ) if stored == identity => TaskStopProof::ProcessExited {
                    identity: stored.clone(),
                    exit_code: *exit_code,
                    observed_at_ms: *observed_at_ms,
                },
                _ => proof.clone(),
            };
            let encoded = encode_runtime_json(&canonical_proof)?;
            if existing.is_some() || matches!(proof, TaskStopProof::ProcessExited { .. }) {
                require_task_terminal_turn(tx, scope)?;
            }
            let stop_reason = TaskIntentReason::read(
                tx.query_row(
                    "SELECT reason FROM task_runtime_intents WHERE op_id=?1",
                    [&scope.op_id],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?,
            )?;
            if stop_reason
                .recovery_exit
                .as_ref()
                .is_some_and(|retained| retained != proof)
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task stop proof does not match its retained process exit",
                ));
            }
            if let Some(existing) = &existing {
                let retained: TaskStopProof = decode_runtime_json(existing)?;
                if retained != canonical_proof {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Task Attempt already has different stop proof",
                    ));
                }
                let start_open: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_runtime_intents WHERE task_id=?1 AND gen=?2
                     AND attempt_id=?3 AND kind='start' AND state IN ('sending','unknown'))",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| row.get(0),
                ).map_err(sql_error!())?;
                if start_open
                    || (matches!(proof, TaskStopProof::ConfirmedAbsent { .. }) && process.is_some())
                {
                    return Err(Error::new(
                        ErrorCode::ProcessCustodyUnproven,
                        "Task stop proof cannot settle custody while a start is unresolved",
                    ));
                }
            } else if matches!(proof, TaskStopProof::ConfirmedAbsent { .. }) {
                // An unspawned replacement has no turn to settle. Recovery
                // already proved the retained turn and drained its source
                // when it committed the preceding stop.
                task_terminal_turn_binding(tx, scope)?;
                let absent: bool = tx.query_row(
                    "SELECT i.state IN ('planned','superseded','refused')
                       AND c.process_identity_json IS NULL AND c.workspace_state IN ('not_reserved','ready','removed')
                       AND NOT EXISTS (SELECT 1 FROM task_runtime_intents pending
                         WHERE pending.task_id=i.task_id AND pending.gen=i.gen AND pending.attempt_id=i.attempt_id
                           AND pending.kind='start' AND pending.state IN ('sending','unknown'))
                       AND ((a.native_work IN ('not_observed','confirmed_absent')
                             AND c.native_scope IS NULL AND c.native_ref IS NULL AND c.turn_start_op_id IS NULL)
                            OR (c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL AND EXISTS (
                              SELECT 1 FROM task_runtime_intents s
                              WHERE s.task_id=i.task_id AND s.gen=i.gen AND s.attempt_id=i.attempt_id
                                AND s.kind='stop' AND s.state='confirmed_absent' AND s.updated_at<=i.created_at)))
                     FROM task_runtime_intents i JOIN task_attempts a
                       ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
                     JOIN task_attempt_custody c
                       ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
                     WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.kind='start'
                     ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| row.get(0),
                ).map_err(sql_error!())?;
                if !absent {
                    return Err(Error::new(
                        ErrorCode::ProcessCustodyUnproven,
                        "Task Attempt absence is not proven by its exact dispatch and Workspace custody",
                    ));
                }
            }
            if let TaskStopProof::ProcessExited { identity, .. } = proof {
                let stored: Option<ProcessIdentity> =
                    process.as_deref().map(decode_runtime_json).transpose()?;
                if stored.as_ref() != Some(identity) {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "Task stop proof does not match recorded process",
                    ));
                }
            }
            if existing.is_none() {
                tx.execute(
                    "UPDATE task_attempt_custody SET stop_proof_json=?4,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![scope.task, scope.r#gen, scope.attempt_id, encoded, now],
                )
                .map_err(sql_error!())?;
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let attempt = state.current_attempt.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task stop has no current Attempt",
                )
            })?;
            scope.validate_owner(attempt)?;
            // The receipt still belongs to the original Stop. A continuation
            // must use the revision the Attempt is now authorized to execute.
            let current_scope = CommandScope {
                rev: attempt.authorized_rev,
                ..scope.clone()
            };
            let native_session: bool = tx.query_row(
                "SELECT native_scope IS NOT NULL AND native_ref IS NOT NULL FROM task_attempt_custody
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            ).map_err(sql_error!())?;
            let result_stop = matches!(
                stop_reason.reason.as_deref(),
                Some("task_result" | "false_done")
            );
            let park = native_session
                && result_stop
                && !matches!(
                    state.status,
                    TaskStatus::Ready | TaskStatus::Cancelled | TaskStatus::Done
                )
                && state.current_attempt.as_ref().is_some_and(|attempt| {
                    attempt.native_work == core::NativeWorkEvidence::Observed
                        && (attempt.status == AttemptStatus::Stopping
                            || result_stop && attempt.status == AttemptStatus::Lost)
                });
            let event = if park && result_stop {
                TaskExecutionEvent::ResultParked {
                    scope: current_scope.clone(),
                }
            } else {
                TaskExecutionEvent::StopConfirmed {
                    scope: current_scope.clone(),
                    native_work: if native_session {
                        NativeWorkEvidence::Observed
                    } else if matches!(proof, TaskStopProof::ConfirmedAbsent { .. }) {
                        NativeWorkEvidence::ConfirmedAbsent
                    } else {
                        NativeWorkEvidence::Unknown
                    },
                    now_ms: now,
                    retry_start_op_id: None,
                }
            };
            let mut transition = reduce_task_execution(&state, &event)?;
            for fact in &mut transition.facts {
                if let TaskExecutionFact::StopConfirmed { scope: confirmed } = fact {
                    *confirmed = scope.clone();
                }
            }
            if let Some(attempt) = transition.state.current_attempt.as_mut()
                && attempt.role == AttemptRole::Executor
                && attempt.status == AttemptStatus::Parked
                && attempt.authorized_rev < state.rev
            {
                attempt.authorized_rev = state.rev;
                authorize_edited_attempt_tx(tx, attempt, now)?;
            }
            let mut events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
            tx.execute(
                "UPDATE task_runtime_intents SET state='confirmed_absent',updated_at=?2,wip_json=?3
                 WHERE op_id=?1 AND kind='stop' AND state='sending'",
                params![scope.op_id, now, stop_wip_json(tx, scope, proof, wip)?],
            )
            .map_err(sql_error!())?;
            // The confirmed Stop proves this Attempt's process family exited;
            // any surviving readback for it is moot, as in start recovery.
            settle_task_readback_on(tx, scope, now)?;
            retire_unknown_task_starts(tx, scope, now)?;
            events.extend(settle_parked_executor_budget_tx(tx, &scope.task, now)?);
            super::super::coordination::sync_owner_wait_tx(
                tx,
                &task_custody_wait_thread(scope),
                None,
                now,
            )?;
            if stop_reason.reason.as_deref() == Some("analysis_verdict") {
                events.extend(super::analysis::resolve_analysis_stop_tx(tx, scope, now)?);
            }
            if stop_reason.reason.as_deref() == Some("review_verdict") {
                events.extend(super::analysis::resolve_review_stop_tx(tx, scope, now)?);
            }
            if stop_reason.reason.as_deref() == Some("false_done")
                && transition.state.status == TaskStatus::Running
            {
                let continuation = park.then(|| {
                    let detail = if scope.op_id.starts_with(detector::MISSING_SUBMISSION_STOP) {
                        "Your last turn ended without a Task result. Continue the Task and submit task.done when the result is ready, or report the blocker."
                    } else if task_summary(tx, &scope.task)?.kind == core::api::TaskKind::Report {
                        super::super::check_runs::MISSING_REPORT_DETAIL
                    } else {
                        "Swarm found no committed diff against the Workspace base. Commit the requested changes before submitting done again."
                    };
                    task_check_continuation_on(tx, &scope.task, format!("continue-{}",scope.op_id), detail.to_owned())
                }).transpose()?;
                let next = reduce_task_execution(
                    &transition.state,
                    &TaskExecutionEvent::ContinueFalseDone {
                        scope: current_scope,
                        continuation,
                    },
                )?;
                events.extend(persist_task_result_transition_tx(tx, &next, now)?);
                events.push(insert_daemon_event(
                    tx,
                    now,
                    "task.false_done_continuation",
                    "task",
                    None,
                    None,
                    json!({"scope":scope}),
                )?);
            }
            Ok(Change {
                value: true,
                events,
            })
        }

        /// Select the original writer start after terminal source proof. Both
        /// normal stop and recovery therefore reconcile the same Git plan.
        pub fn task_wip_source(
            &self,
            scope: &CommandScope,
            identity: &ProcessIdentity,
        ) -> Result<(CommandScope, Option<TaskWip>)> {
            self.ensure_task_control_durable()?;
            let (start, wip) = wip_start_on(&self.connection, scope)?;
            let source = load_task_runtime_intent_on(&self.connection, &start)?;
            let operation = load_task_runtime_intent_on(&self.connection, scope)?;
            if source
                .as_ref()
                .and_then(|intent| intent.process_identity.as_ref())
                != Some(identity)
                || start.execution_scope() != scope.execution_scope()
                || !operation.is_some_and(|intent| match intent.intent_kind {
                    TaskIntentKind::Start => start == *scope,
                    TaskIntentKind::Stop => intent.dispatch_state == TaskDispatchState::Sending,
                    _ => false,
                })
            {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task WIP writer does not match its retained start",
                ));
            }
            require_task_terminal_turn(&self.connection, scope)?;
            Ok((start, wip))
        }

        /// Freeze the exact scanner-approved commit before referencing it in
        /// Git. A retry can only publish this same object.
        pub fn plan_task_wip(
            &mut self,
            start: &CommandScope,
            identity: &ProcessIdentity,
            wip: &TaskWip,
        ) -> Result<()> {
            self.ensure_task_control_durable()?;
            let encoded = encode_runtime_json(wip)?;
            decode_wip(&encoded)?;
            self.task_write(|tx| {
                let (latest, retained) = wip_start_on(tx, start)?;
                let source = load_task_runtime_intent_on(tx, start)?;
                if latest != *start
                    || !source.is_some_and(|intent| {
                        intent.process_identity.as_ref() == Some(identity)
                            && intent.attempt.role == AttemptRole::Executor
                            && intent.workspace.as_ref().is_some_and(|workspace| {
                                workspace.ready && workspace.state == "ready"
                                    && workspace.comparison_base() == Some(wip.scan.base.as_str())
                            })
                    })
                    || retained.as_ref().is_some_and(|value| value != wip)
                {
                    return Err(Error::new(ErrorCode::Conflict, "Task WIP plan no longer owns this writer"));
                }
                db!(tx.execute(
                    "UPDATE task_runtime_intents SET wip_json=?2 WHERE op_id=?1 AND wip_json IS NULL",
                    params![start.op_id, encoded],
                ));
                Ok(())
            })
        }

        /// Commit the exact stop before touching custody. A repeated operation
        /// reads back and reaps only the originally recorded process family.
        pub fn begin_task_stop(&mut self, scope: &CommandScope, now: i64) -> Result<bool> {
            scope.validate()?;
            self.task_write(|tx| Self::begin_task_stop_on(tx, scope, now))
        }

        fn begin_task_stop_on(
            tx: &Transaction<'_>,
            scope: &CommandScope,
            now: i64,
        ) -> Result<bool> {
            let changed = tx
                .execute(
                    "UPDATE task_runtime_intents SET state='sending',updated_at=?2
                 WHERE op_id=?1 AND task_id=?3 AND rev=?4 AND gen=?5 AND attempt_id=?6
                   AND kind='stop' AND scope_json=?7 AND state IN ('planned','sending','unknown')",
                    params![
                        scope.op_id,
                        now,
                        scope.task,
                        scope.rev,
                        scope.r#gen,
                        scope.attempt_id,
                        encode_runtime_json(scope)?
                    ],
                )
                .map_err(sql_error!())?;
            Ok(changed == 1)
        }

        /// Preserve the custody fence and report an unresolved exact operation once.
        pub fn mark_task_custody_unknown(
            &mut self,
            scope: &CommandScope,
            kind: TaskIntentKind,
            now: i64,
        ) -> Result<Vec<Event>> {
            scope.validate()?;
            let (kind, event) = match kind {
                TaskIntentKind::Stop => ("stop", "task.stop_unknown"),
                TaskIntentKind::Readback => ("readback", "task.custody_readback_unknown"),
                TaskIntentKind::RevisionChanged => {
                    return Err(Error::invalid_field(
                        "intent_kind",
                        "Task stop or readback custody operation",
                    ));
                }
                TaskIntentKind::Start => {
                    return Err(Error::invalid_field("kind", "Task custody operation"));
                }
            };
            self.task_write(|tx| {
                let changed = tx.execute(
                    "UPDATE task_runtime_intents SET state='unknown',updated_at=?2
                     WHERE op_id=?1 AND state='sending' AND kind=?3 AND scope_json=?4",
                    params![scope.op_id, now, kind, encode_runtime_json(scope)?],
                ).map_err(sql_error!())?;
                if changed == 0 {
                    return Ok(Vec::new());
                }
                Ok(vec![insert_daemon_event(tx, now, event, "task", None, None,
                    json!({"task_id":scope.task,"attempt_id":scope.attempt_id,"operation_id":scope.op_id}))?])
            })
        }

        /// Persist a distinct readback command before invoking exact-process
        /// reconciliation. A retained readback is returned idempotently.
        pub fn plan_task_start_readback(
            &mut self,
            start: &CommandScope,
            readback_op_id: &str,
            now: i64,
        ) -> Result<TaskRuntimeIntent> {
            start.validate()?;
            require_nonempty(readback_op_id, "Task readback operation ID")?;
            self.task_write(|tx| {
            require_start_receipt_state(tx, start, &["sending", "unknown", "applied"])?;
            let process: Option<String> = tx.query_row(
                "SELECT process_identity_json FROM task_attempt_custody
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![start.task, start.r#gen, start.attempt_id],
                |row| row.get(0),
            ).optional().map_err(sql_error!())?.flatten();
            if process.is_none() {
                return Err(Error::new(ErrorCode::Conflict, "Task has no recorded process to read back"));
            }
            let retained: Option<String> = tx.query_row(
                "SELECT scope_json FROM task_runtime_intents
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='readback'
                   AND state IN ('planned','sending','unknown')
                 ORDER BY created_at DESC,op_id DESC LIMIT 1",
                params![start.task, start.r#gen, start.attempt_id],
                |row| row.get(0),
            ).optional().map_err(sql_error!())?;
            if let Some(retained) = retained {
                let retained_scope: CommandScope = decode_runtime_json(&retained)?;
                return load_task_runtime_intent_on(tx, &retained_scope)?
                    .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Retained Task readback disappeared"));
            }
            let scope = CommandScope { op_id: readback_op_id.to_owned(), ..start.clone() };
            let raw = encode_runtime_json(&scope)?;
            let existing: Option<String> = tx.query_row(
                "SELECT scope_json FROM task_runtime_intents WHERE op_id=?1",
                [readback_op_id],
                |row| row.get(0),
            ).optional().map_err(sql_error!())?;
            if let Some(existing) = existing {
                if existing != raw { return Err(Error::new(ErrorCode::IdConflict, "Task readback ID is already bound")); }
            } else {
                tx.execute(
                    "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,reason,state,scope_json,created_at,updated_at)
                     VALUES(?1,?2,?3,?4,?5,'readback','custody_recovery','sending',?6,?7,?7)",
                    params![readback_op_id, start.task, start.rev, start.r#gen, start.attempt_id, raw, now],
                ).map_err(sql_error!())?;
            }
            load_task_runtime_intent_on(tx, &scope)?.ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task readback was not persisted"))
        })
        }

        /// Retain the process and source readback before capturing Workspace WIP.
        /// The readback stays open until the normal stop transaction settles it.
        pub fn record_task_start_recovery_exit(
            &mut self,
            start: &CommandScope,
            readback: &CommandScope,
            proof: &TaskStopProof,
        ) -> Result<()> {
            let TaskStopProof::ProcessExited { identity, .. } = proof else {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task recovery requires a recorded process exit",
                ));
            };
            validate_process_identity(identity)?;
            self.task_write(|tx| {
                require_start_receipt_state(tx, start, &["sending", "unknown", "applied"])?;
                let probe = load_task_runtime_intent_on(tx, readback)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Task recovery readback was not found")
                })?;
                if readback.execution_scope() != start.execution_scope()
                    || readback.rev != start.rev
                    || probe.intent_kind != TaskIntentKind::Readback
                    || !matches!(
                        probe.dispatch_state,
                        TaskDispatchState::Sending | TaskDispatchState::Unknown
                    )
                    || probe.process_identity.as_ref() != Some(identity)
                    || wip_start_on(tx, start)?.0 != *start
                {
                    return Err(Error::new(
                        ErrorCode::ScopeMismatch,
                        "Task exit evidence does not match its retained Runtime readback",
                    ));
                }
                require_task_terminal_turn(tx, start)?;
                let mut reason = TaskIntentReason::read(db!(tx.query_row(
                    "SELECT reason FROM task_runtime_intents WHERE op_id=?1",
                    [&readback.op_id],
                    |row| row.get(0),
                )))?;
                if reason.recovery_exit.is_none() {
                    reason.recovery_exit = Some(proof.clone());
                    write_task_intent_reason_tx(tx, &readback.op_id, &reason)?;
                }
                Ok(())
            })
        }

        /// Retain an exact Stop exit proof before WIP capture can fail.
        /// This leaves custody open so the original Stop can finish normally.
        pub fn retain_task_stop_exit(
            &mut self,
            scope: &CommandScope,
            proof: &TaskStopProof,
        ) -> Result<()> {
            let TaskStopProof::ProcessExited { identity, .. } = proof else {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task stop recovery requires a recorded process exit",
                ));
            };
            scope.validate()?;
            validate_process_identity(identity)?;
            self.task_write(|tx| {
                require_stop_receipt_state(tx, scope, &["sending"])?;
                let stored: Option<ProcessIdentity> = tx
                    .query_row(
                        "SELECT process_identity_json FROM task_attempt_custody
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                        params![scope.task, scope.r#gen, scope.attempt_id],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .map_err(sql_error!())?
                    .as_deref()
                    .map(decode_runtime_json)
                    .transpose()?;
                if stored.as_ref() != Some(identity) {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "Task stop exit does not match the recorded process",
                    ));
                }
                require_task_terminal_turn(tx, scope)?;
                let mut reason = TaskIntentReason::read(
                    tx.query_row(
                        "SELECT reason FROM task_runtime_intents WHERE op_id=?1",
                        [&scope.op_id],
                        |row| row.get(0),
                    )
                    .map_err(sql_error!())?,
                )?;
                match reason.recovery_exit.as_ref() {
                    Some(retained) if retained == proof => Ok(()),
                    Some(_) => Err(Error::new(
                        ErrorCode::IdConflict,
                        "Task stop already has different retained exit evidence",
                    )),
                    None => {
                        reason.recovery_exit = Some(proof.clone());
                        write_task_intent_reason_tx(tx, &scope.op_id, &reason)
                    }
                }
            })
        }

        /// Settle the existing readback intent against the live Runtime.
        /// The host verifies the attachment before passing its original
        /// start, exact process birth and retained native session.
        pub fn settle_task_start_adoption(
            &mut self,
            start: &CommandScope,
            readback: &CommandScope,
            identity: &ProcessIdentity,
            session: &eliot_core::TaskNativeSession,
            now: i64,
        ) -> Result<Change<bool>> {
            start.validate()?;
            readback.validate()?;
            validate_process_identity(identity)?;
            self.task_write(|tx| {
                let refused = || Change {
                    value: false,
                    events: Vec::new(),
                };
                let Some(intent) = load_task_runtime_intent_on(tx, start)? else {
                    return Ok(refused());
                };
                let Some(probe) = load_task_runtime_intent_on(tx, readback)? else {
                    return Ok(refused());
                };
                if probe.intent_kind != TaskIntentKind::Readback
                    || !matches!(
                        probe.dispatch_state,
                        TaskDispatchState::Sending | TaskDispatchState::Unknown
                    )
                    || readback.execution_scope() != start.execution_scope()
                    || readback.rev != start.rev
                    || intent.intent_kind != TaskIntentKind::Start
                    || !matches!(
                        intent.dispatch_state,
                        TaskDispatchState::Applied
                            | TaskDispatchState::Sending
                            | TaskDispatchState::Unknown
                    )
                    || intent.process_identity.as_ref() != Some(identity)
                    || intent
                        .external_adoption
                        .as_ref()
                        .is_some_and(|expected| expected != session)
                    || intent
                        .native_scope
                        .as_deref()
                        .is_some_and(|retained| retained != session.native_scope)
                    || intent
                        .native_ref
                        .as_deref()
                        .is_some_and(|retained| retained != session.native_ref)
                {
                    return Ok(refused());
                }
                let state = load_task_execution_state_on(tx, &start.task)?;
                if !state.current_attempt.as_ref().is_some_and(|attempt| {
                    scope_matches_attempt(start, attempt)
                        && (attempt.status == AttemptStatus::Stopping
                            || (attempt.status == AttemptStatus::Running
                                && intent.dispatch_state == TaskDispatchState::Applied
                                && intent.native_ref.is_some()
                                && intent.native_scope.is_some())
                            || (attempt.status == AttemptStatus::Starting
                                && now >= attempt.deadline_ms))
                }) {
                    return Ok(refused());
                }
                tx.execute(
                    "UPDATE task_runtime_intents SET state='applied',updated_at=?2 WHERE op_id=?1",
                    params![readback.op_id, now],
                )
                .map_err(sql_error!())?;
                Ok(Change {
                    value: true,
                    events: vec![insert_daemon_event(
                        tx,
                        now,
                        "task.runtime_adopted",
                        "task",
                        None,
                        None,
                        json!({"start":start,"readback_op_id":readback.op_id,"process":identity}),
                    )?],
                })
            })
        }

        pub fn settle_task_start_recovery(
            &mut self,
            start: &CommandScope,
            proof: Option<TaskStopProof>,
            wip: Option<&TaskWip>,
            resume_op_id: &str,
            stop_op_id: &str,
            now: i64,
        ) -> Result<Change<bool>> {
            start.validate()?;
            require_nonempty(resume_op_id, "Task resume operation ID")?;
            require_nonempty(stop_op_id, "Task stop operation ID")?;
            let Some(proof) = proof else {
                return self.mark_task_start_unknown(start, NativeWorkEvidence::Unknown, now);
            };
            self.task_write(|tx| {
            require_task_terminal_turn(tx, start)?;
            let intent = load_task_runtime_intent_on(tx, start)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task start intent was not found"))?;
            let TaskStopProof::ProcessExited { identity, .. } = &proof else {
                return Err(Error::new(ErrorCode::ProcessCustodyUnproven, "Task recovery needs recorded process exit proof"));
            };
            validate_process_identity(identity)?;
            if intent.intent_kind != TaskIntentKind::Start || intent.process_identity.as_ref() != Some(identity) {
                return Err(Error::new(ErrorCode::Conflict, "Task recovery proof does not match recorded process"));
            }
            let state = load_task_execution_state_on(tx, &start.task)?;
            if intent.attempt.role.matches_task(state.status, state.held_reason.as_deref())
                && state.status != TaskStatus::Running && intent.attempt.status == AttemptStatus::Starting
                && now < intent.attempt.deadline_ms && intent.native_ref.is_none()
            {
                // Process exit leaves native-session correlation unresolved.
                // Claim TTL still owns revocation of this fenced start.
                let mut change = Self::mark_task_start_unknown_on(tx, start, NativeWorkEvidence::Unknown, now)?;
                settle_task_readback_on(tx, start, now)?;
                change.events.push(insert_daemon_event(tx, now, "task.custody_reaped", "task", None, None,
                    json!({"start":start,"proof":proof}))?);
                change.value = false;
                return Ok(change);
            }
            let (mut stopping, stop_scope, mut events) = if matches!(intent.attempt.status, AttemptStatus::Stopping | AttemptStatus::Lost) {
                let (raw, reason): (String, Option<String>) = tx.query_row(
                    "SELECT scope_json,reason FROM task_runtime_intents WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                     AND kind='stop' AND state IN ('planned','sending','unknown') ORDER BY created_at DESC,op_id DESC LIMIT 1",
                    params![start.task, start.r#gen, start.attempt_id], |row| Ok((row.get(0)?, row.get(1)?)),
                ).map_err(sql_error!())?;
                let scope = decode_runtime_json(&raw)?;
                // The committed false-done Stop owns the continuation even
                // when start recovery is what proved the process exited.
                if TaskIntentReason::read(reason)?.reason.as_deref() == Some("false_done") {
                    if !Self::begin_task_stop_on(tx, &scope, now)? {
                        return Err(Error::new(ErrorCode::Conflict, "Task recovery lost its Stop receipt"));
                    }
                    let mut change = Self::record_task_stop_proof_on(tx, &scope, &proof, wip, now)?;
                    change.events.push(insert_daemon_event(tx, now, "task.custody_reaped", "task", None, None,
                        json!({"start":start,"stop":scope,"proof":proof}))?);
                    return Ok(change);
                }
                (state, scope, Vec::new())
            } else {
                let event = if state.status == TaskStatus::Running && state.rev == start.rev
                    && intent.attempt.role == AttemptRole::Executor
                    && intent.attempt.status == AttemptStatus::Starting
                    && intent.attempt.native_work == NativeWorkEvidence::Observed
                    && intent.attempt.native_work != NativeWorkEvidence::ConfirmedAbsent
                    && matches!(intent.dispatch_state, TaskDispatchState::Sending | TaskDispatchState::Unknown)
                    && intent.continuation.is_some() && intent.initial_turn_op_id.is_none()
                {
                    // The resumed process exited before dispatching the continuation turn.
                    // Keep the previous Attempt charge and use the bounded resume failure path.
                    TaskExecutionEvent::LaunchRefused {
                        scope: start.clone(), route_failure: false,
                         permanent: false,
                        auth_required: false,
                        native_work: intent.attempt.native_work, stop_op_id: stop_op_id.to_owned(),
                        auxiliary_exhausted: false,
                        gate_superseded:None,
                    }
                } else if state.status == TaskStatus::Review && intent.attempt.role == AttemptRole::Reviewer {
                    let exhausted = super::super::tasks::record_review_restart_tx(tx, &start.task)?;
                    if exhausted {
                        super::super::tasks::remember_review_hold_tx(tx, &start.task)?;
                    }
                    TaskExecutionEvent::ReviewExpired {
                        scope: start.clone(), stop_op_id: stop_op_id.to_owned(), exhausted, runtime_exited: true,
                    }
                } else {
                    TaskExecutionEvent::Recover {
                        scope: start.clone(), now_ms: now, evidence: RecoveryEvidence::Found,
                        stop_op_id: stop_op_id.to_owned(),
                    }
                };
                let recovery = reduce_task_execution(&state, &event)?;
                let events = persist_task_execution_transition_tx(tx, &recovery, None, now)?;
                let stop_scope = recovery.intents.iter().find_map(|intent| match intent {
                    TaskExecutionIntent::Stop { scope, .. } => Some(scope.clone()), _ => None,
                }).ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task recovery did not create a stop fence"))?;
                (recovery.state, stop_scope, events)
            };
            let native_work = if intent.turn_id.is_some() || intent.attempt.native_work == NativeWorkEvidence::Observed {
                NativeWorkEvidence::Observed
            } else {
                NativeWorkEvidence::Unknown
            };
            let trial_hold = provider_holds::task_probe_scope_on(tx, &start.op_id)?;
            if let Some(hold) = trial_hold.as_deref() && stopping.status == TaskStatus::Running {
                let held = reduce_task_execution(&stopping, &TaskExecutionEvent::ProviderHold {
                    scope: CommandScope { rev: stopping.rev, ..stop_scope.clone() },
                    stop_op_id: stop_scope.op_id.clone(),
                })?;
                super::super::tasks::set_provider_wait_tx(tx, &start.task, Some(hold))?;
                events.extend(persist_task_execution_transition_tx(tx, &held, None, now)?);
                stopping = held.state;
            }
            let retry_manager = intent.attempt.role == AttemptRole::Manager && stop_scope.op_id == stop_op_id
                && intent.attempt.role.matches_task(stopping.status, stopping.held_reason.as_deref())
                && now < intent.attempt.deadline_ms
                && require_task_manager_authority(tx, &start.task, &start.attempt_id).is_ok();
            let retry = trial_hold.is_none() && intent.native_scope.is_some() && intent.native_ref.is_some()
                && (stopping.status == TaskStatus::Running
                    || (stopping.status == TaskStatus::Claimed && now < intent.attempt.deadline_ms)
                    || retry_manager);
            let interrupted_turn = if retry && let Some(turn) = intent.turn_id.as_deref()
                && task_terminal_outcome(tx, start, &start.op_id, turn)?.as_deref() == Some("interrupted")
            {
                Some(turn)
            } else {
                None
            };
            let current = stopping.current_attempt.as_ref().ok_or_else(||
                Error::new(ErrorCode::SourceIntegrity, "Task recovery has no current Attempt"))?;
            stop_scope.validate_owner(current)?;
            // An edit can advance authority while a stop is in flight. The
            // exact stored stop owns the exit evidence, while resume uses the
            // current revision for new effects.
            let mut settled = reduce_task_execution(&stopping, &TaskExecutionEvent::StopConfirmed {
                scope: CommandScope { rev: current.authorized_rev, ..stop_scope.clone() },
                native_work,
                now_ms: now,
                retry_start_op_id: retry.then(|| resume_op_id.to_owned()),
            })?;
            if let Some(turn) = interrupted_turn {
                let [TaskExecutionIntent::Start { scope }] = settled.intents.as_slice() else {
                    return Err(Error::new(ErrorCode::SourceIntegrity, "Interrupted Task recovery did not plan a continuation"));
                };
                settled.intents = vec![TaskExecutionIntent::Continue {
                    scope: scope.clone(),
                    text: format!("Swarm recovered this Task after turn {turn} was interrupted. Read the current Task card and inspect the Workspace. Reconcile the interrupted turn's effects before continuing. Repeat an effect only after verifying it did not occur."),
                }];
            }
            for fact in &mut settled.facts {
                if let TaskExecutionFact::StopConfirmed { scope } = fact {
                    *scope = stop_scope.clone();
                }
            }
            // Check the exiting writer's scanned WIP before the replacement
            // start becomes the latest start for this Attempt.
            let retained_wip = stop_wip_json(tx, &stop_scope, &proof, wip)?;
            // Continue consumes the old Runtime's exit proof when resetting
            // custody for the resumed session. Record it in this transaction
            // before persisting the replacement intent.
            tx.execute(
                "UPDATE task_attempt_custody SET stop_proof_json=?4,updated_at=?5
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![start.task, start.r#gen, start.attempt_id, encode_runtime_json(&proof)?, now],
            ).map_err(sql_error!())?;
            events.extend(persist_task_execution_transition_tx(tx, &settled, None, now)?);
            if retry {
                tx.execute(
                    "UPDATE task_attempt_custody SET stop_proof_json=NULL,process_identity_json=NULL,
                       updated_at=?4 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![start.task, start.r#gen, start.attempt_id, now],
                ).map_err(sql_error!())?;
            }
            tx.execute(
                "UPDATE task_runtime_intents SET state='confirmed_absent',updated_at=?2,wip_json=?3
                 WHERE op_id=?1 AND kind='stop' AND state IN ('planned','sending','unknown')",
                params![stop_scope.op_id, now, retained_wip],
            ).map_err(sql_error!())?;
            settle_task_readback_on(tx, start, now)?;
            retire_unknown_task_starts(tx, start, now)?;
            super::super::coordination::sync_owner_wait_tx(tx, &task_custody_wait_thread(start), None, now)?;
            if intent.attempt.role == AttemptRole::Reviewer && stop_scope.op_id.starts_with("verdict-stop-") {
                events.extend(super::analysis::resolve_review_stop_tx(tx, &stop_scope, now)?);
            }
            if retry && intent.initial_turn_state == Some(TaskDispatchState::Applied) {
                // An accepted turn for this revision can be retained on resume.
                // An older turn cannot stand in for the edited card's first turn.
                tx.execute(
                    "UPDATE task_attempt_custody SET turn_start_op_id=NULL,turn_start_state=NULL,
                       turn_id=NULL,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                       AND (?7 OR ((?4 OR EXISTS (
                         SELECT 1 FROM task_runtime_intents i
                         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.rev=?6
                           AND i.kind='revision_changed' AND i.state IN ('planned','sending','unknown','applied')
                       ))
                       AND NOT EXISTS (
                         SELECT 1 FROM task_runtime_intents i
                         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.rev=?6
                           AND i.kind='revision_changed' AND i.state='applied'
                           AND task_attempt_custody.turn_start_op_id='task-turn-' || i.op_id
                       )))",
                    params![start.task, start.r#gen, start.attempt_id, start.rev < stopping.rev, now, stopping.rev,
                        interrupted_turn.is_some()],
                ).map_err(sql_error!())?;
            }
            // Process exit closes outstanding delivery to the old endpoint.
            // The replacement start carries and acknowledges the current card.
            tx.execute(
                "UPDATE task_runtime_intents SET state='superseded',updated_at=?4
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='revision_changed'
                   AND state IN ('planned','sending','unknown','applied')",
                params![start.task, start.r#gen, start.attempt_id, now],
            ).map_err(sql_error!())?;
            events.push(insert_daemon_event(tx, now, "task.custody_reaped", "task", None, None,
                json!({"start":start,"stop":stop_scope,"proof":proof}))?);
            Ok(Change { value: retry, events })
        })
        }

        pub fn due_task_claim_expiration(
            &self,
            task_id: &str,
            now: i64,
        ) -> Result<Option<CommandScope>> {
            self.ensure_committed_reads()?;
            let scope: Option<String> = self
                .connection
                .prepare_cached(&format!(
                    "SELECT scope_json FROM ({TASK_CLAIM_EXPIRATIONS})
                 WHERE deadline<=?1 AND task_id=?2"
                ))
                .map_err(sql_error!())?
                .query_row(params![now, task_id], |row| row.get(0))
                .optional()
                .map_err(sql_error!())?;
            scope.as_deref().map(decode_runtime_json).transpose()
        }

        pub fn expire_task_claim(
            &mut self,
            scope: &CommandScope,
            stop_op_id: &str,
            now: i64,
        ) -> Result<Change<bool>> {
            scope.validate()?;
            require_nonempty(stop_op_id, "Task stop operation ID")?;
            self.task_write(|tx| {
                let state = load_task_execution_state_on(tx, &scope.task)?;
                let Some(attempt) = state.current_attempt.as_ref().filter(|attempt| {
                    scope.validate_for(attempt).is_ok() && now >= attempt.deadline_ms
                }) else {
                    return Ok(Change {
                        value: false,
                        events: Vec::new(),
                    });
                };
                let event = match (state.status, attempt.role, attempt.status) {
                    (TaskStatus::Claimed, AttemptRole::Executor, AttemptStatus::Starting)
                    | (TaskStatus::Held, AttemptRole::Manager, AttemptStatus::Starting)
                        if attempt
                            .role
                            .matches_task(state.status, state.held_reason.as_deref()) =>
                    {
                        TaskExecutionEvent::ClaimTtl {
                            scope: scope.clone(),
                            stop_op_id: stop_op_id.to_owned(),
                        }
                    }
                    (
                        TaskStatus::Review,
                        AttemptRole::Reviewer,
                        AttemptStatus::Starting | AttemptStatus::Running,
                    ) => TaskExecutionEvent::ReviewExpired {
                        scope: scope.clone(),
                        stop_op_id: format!("review-ttl-stop-{stop_op_id}"),
                        exhausted: super::super::tasks::record_review_restart_tx(tx, &scope.task)?,
                        runtime_exited: false,
                    },
                    (
                        TaskStatus::Held,
                        AttemptRole::Analyst,
                        AttemptStatus::Starting | AttemptStatus::Running,
                    ) if state.held_reason.as_deref() == Some("analysis") => {
                        TaskExecutionEvent::AnalystExpired {
                            scope: scope.clone(),
                            stop_op_id: stop_op_id.to_owned(),
                        }
                    }
                    _ => {
                        return Ok(Change {
                            value: false,
                            events: Vec::new(),
                        });
                    }
                };
                if matches!(
                    event,
                    TaskExecutionEvent::ReviewExpired {
                        exhausted: true,
                        ..
                    }
                ) {
                    super::super::tasks::remember_review_hold_tx(tx, &scope.task)?;
                }
                let transition = reduce_task_execution(&state, &event)?;
                if transition.state.held_reason.as_deref() == Some("infra") {
                    infra::arm_probe_tx(tx, scope, now)?;
                }
                let events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
                tx.execute(
                    "UPDATE task_runtime_intents SET state='superseded',updated_at=?2
                 WHERE task_id=?3 AND gen=?5 AND attempt_id=?6
                   AND ((op_id=?1 AND rev=?4 AND kind='start') OR kind='revision_changed')
                   AND state='planned'",
                    params![
                        scope.op_id,
                        now,
                        scope.task,
                        scope.rev,
                        scope.r#gen,
                        scope.attempt_id
                    ],
                )
                .map_err(sql_error!())?;
                Ok(Change {
                    value: true,
                    events,
                })
            })
        }

        pub fn rearm_task_planned_claims_on_boot(&mut self, now: i64) -> Result<usize> {
            self.task_write(|tx| {
            let attempts = tx.prepare_cached(
                "SELECT a.task_id,a.gen,a.attempt_id,t.workflow_rev FROM task_attempts a
                 JOIN tasks t ON t.id=a.task_id AND t.current_attempt_id=a.attempt_id
                 JOIN accepted_definitions w ON w.kind='workflow' AND w.revision=t.workflow_rev
                 JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
                 WHERE (t.status='claimed' OR (a.role='manager' AND t.status='held' AND t.held_reason='children'))
                   AND a.status='starting' AND a.deadline_ms<=?1
                   AND c.claim_deadline_rearmed=0
                   AND EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.attempt_id=a.attempt_id AND i.kind='start' AND i.state='planned')
                   AND NOT EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.attempt_id=a.attempt_id AND i.kind='start' AND i.state!='planned')"
            ).map_err(sql_error!())?.query_map([now], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?))
            }).map_err(sql_error!())?.collect::<rusqlite::Result<Vec<_>>>().map_err(sql_error!())?;
            let mut rearmed = 0;
            for (task, generation, attempt, workflow_rev) in &attempts {
                let workflow = match definitions::workflow_at_revision(tx, *workflow_rev) {
                    Ok(Some(workflow)) => workflow,
                    Ok(None) => continue,
                    Err(error) if definitions::is_definition_decode_failure(&error) => continue,
                    Err(error) => return Err(error),
                };
                let ttl = i64::try_from(workflow.limits.claim_ttl_min).map_err(|_| {
                    Error::new(ErrorCode::SourceIntegrity, "Task claim TTL exceeds Store range")
                })?.saturating_mul(60_000);
                tx.execute(
                    "UPDATE task_attempts SET deadline_ms=?4,updated_at=?5 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![task, generation, attempt, now.saturating_add(ttl), now],
                ).map_err(sql_error!())?;
                tx.execute(
                    "UPDATE task_attempt_custody SET claim_deadline_rearmed=1,updated_at=?4 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![task, generation, attempt, now],
                ).map_err(sql_error!())?;
                rearmed += 1;
            }
            Ok(rearmed)
        })
        }

        /// Rebuild the controller's queue from committed facts, including pending
        /// work with a future deadline. Shared wakes only need the ready set.
        pub fn task_controller_keys(&self, now: i64, ready_only: bool) -> Result<Vec<String>> {
            self.ensure_committed_reads()?;
            let ready = format!(
                "SELECT id AS task_id FROM tasks WHERE mode='direct' AND (status='ready' OR held_reason='gate:claim')
                 UNION SELECT t.id FROM tasks t WHERE t.mode='direct' AND t.held_reason IN ('provider','gate:replace_executor','blocked:route_missing','blocked:route_qualification')
                 UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                   WHERE t.status='review' AND (a.status IN ('parked','stopped')
                     OR (a.status='lost' AND a.native_work='confirmed_absent'))
                 UNION SELECT t.id FROM tasks t WHERE {TASK_MANAGER_ELIGIBLE} AND t.plan_ready=0
                   AND {TASK_MANAGER_AUTO_DUE}
                 UNION SELECT t.id FROM tasks t JOIN task_analysis_subjects s ON s.task_id=t.id
                   WHERE t.held_reason='analysis' AND s.closed_at IS NULL AND s.analyst_attempt_id IS NULL
                     AND COALESCE(json_extract(t.counters,'$.aux_restarts'),0)<3"
            );
            let sql = if ready_only {
                format!("{ready} ORDER BY task_id")
            } else {
                format!(
                    "{TASK_RUNTIME_DISPATCH}
                     {ready}
                     UNION SELECT task_id FROM ({TASK_CLAIM_EXPIRATIONS})
                     UNION SELECT task_id FROM dispatch
                     UNION SELECT task_id FROM task_detector_steers WHERE state IN ('planned','sending','unknown')
                     UNION SELECT task_id FROM ({TASK_WORKSPACE_CLEANUPS})
                       WHERE {TASK_WORKSPACE_CLEANUP_WAKE_ALLOWED}
                     UNION SELECT t.id FROM tasks t WHERE t.status='held'
                       AND ({LEGACY_LOCAL_INFRA_KIND}) IS NOT NULL
                       AND json_extract(t.counters,'$.infra_retry.rev') IS NOT t.rev
                     UNION SELECT t.id FROM tasks t
                          WHERE t.status='held' AND t.held_reason='children' AND t.plan_pending_id IS NOT NULL
                     UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                          WHERE t.held_reason='children' AND a.role='manager' AND a.status='running'
                     UNION SELECT t.id FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                          WHERE t.held_reason='analysis' AND a.role='analyst'
                            AND a.status IN ('stopped','lost')
                     ORDER BY task_id"
                )
            };
            let mut statement = self.connection.prepare_cached(&sql).map_err(sql_error!())?;
            let mut rows = if ready_only {
                statement.query([])
            } else {
                statement.query(params![now, "[]", Option::<&str>::None])
            }
            .map_err(sql_error!())?;
            let mut keys = Vec::new();
            while let Some(row) = rows.next().map_err(sql_error!())? {
                keys.push(row.get(0).map_err(sql_error!())?);
            }
            Ok(keys)
        }

        pub fn next_task_controller_deadline(
            &self,
            now: i64,
            in_flight: &std::collections::HashMap<String, bool>,
            queued_or_deferred: &std::collections::HashSet<String>,
            work_capacity: bool,
            control_capacity: bool,
        ) -> Result<Option<(String, i64)>> {
            self.ensure_committed_reads()?;
            self.connection.prepare_cached(
                &format!("{TASK_RUNTIME_DISPATCH},
                    infra_probes AS ({TASK_INFRA_PROBES}),
                    local_infra_retries AS ({TASK_LOCAL_INFRA_RETRIES} AND NOT {INFRA_TASK_CUSTODY_OPEN}
                      AND (json_extract(t.counters,'$.infra_retry.kind')<>'integration' OR ({TASK_INTEGRATION_RETRY_READY}))),
                    claim_waits AS (
                        SELECT t.id AS task_id,r.created_at,b.value AS blocker FROM tasks t
                        JOIN task_admissions r ON r.id=(SELECT id FROM task_admissions
                          WHERE task_id=t.id AND method='task.claim' ORDER BY created_at DESC,id DESC LIMIT 1)
                        JOIN json_each(r.receipt,'$.claim_blockers') b
                        WHERE (t.status='ready' OR t.held_reason='gate:claim') AND t.mode='direct'
                          AND json_extract(r.receipt,'$.task.rev')=t.rev
                             AND ?4 AND t.id NOT IN (SELECT key FROM json_each(?2))
                    ),
                    deadlines AS (
                        SELECT task_id,deadline FROM ({TASK_CLAIM_EXPIRATIONS})
                        UNION ALL SELECT task_id,json_extract(blocker,'$.retry_at_ms') FROM claim_waits
                          WHERE json_extract(blocker,'$.retry_at_ms')>created_at
                        UNION ALL SELECT w.task_id,COALESCE(h.retry_after,h.next_probe_at)
                          FROM claim_waits w
                          JOIN json_each(w.blocker,'$.blocking_ids') ids
                          JOIN provider_holds h ON h.scope=ids.value
                          WHERE json_extract(w.blocker,'$.reason')='hold' AND h.state='held'
                            AND COALESCE(h.retry_after,h.next_probe_at)>w.created_at
                         UNION ALL SELECT task_id,deadline FROM dispatch WHERE
                           CASE WHEN control THEN ?6 ELSE ?4 AND task_id NOT IN (SELECT key FROM json_each(?2)) END
                        UNION ALL SELECT task_id,deadline FROM infra_probes WHERE ?4 AND closed AND deadline IS NOT NULL
                           AND task_id NOT IN (SELECT key FROM json_each(?2))
                        UNION ALL SELECT task_id,deadline FROM local_infra_retries
                           WHERE task_id NOT IN (SELECT key FROM json_each(?2))
                        UNION ALL SELECT t.id,rr.next_poll_at_ms {REMOTE_IMPORT_WORK} AND ?4
                           AND t.id NOT IN (SELECT key FROM json_each(?2))
                        UNION ALL SELECT task_id,deadline FROM ({}) WHERE ?6
                             AND task_id NOT IN (SELECT key FROM json_each(?2) WHERE value)
                        UNION ALL SELECT task_id,deadline FROM ({TASK_WORKSPACE_CLEANUPS})
                          WHERE ?4 AND {TASK_WORKSPACE_CLEANUP_WAKE_ALLOWED}
                           AND task_id NOT IN (SELECT key FROM json_each(?2))
                    )
                    SELECT task_id,deadline FROM deadlines
                    WHERE task_id NOT IN (SELECT value FROM json_each(?5))
                    ORDER BY deadline,task_id LIMIT 1", detector::task_detector_steer_dispatch_sql())
            ).map_err(sql_error!())?.query_row(
                 params![now, encode_runtime_json(in_flight)?, Option::<&str>::None,
                     work_capacity, encode_runtime_json(queued_or_deferred)?, control_capacity],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional().map_err(sql_error!())
        }
    }

    pub(super) fn decode_runtime_json<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
        serde_json::from_str(value).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored Task runtime data is invalid",
            )
        })
    }

    fn encode_runtime_json(value: &impl serde::Serialize) -> Result<String> {
        serde_json::to_string(value).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Task runtime data could not be encoded",
            )
        })
    }

    fn runtime_enum_text(value: impl serde::Serialize) -> Result<String> {
        match serde_json::to_value(value) {
            Ok(serde_json::Value::String(value)) => Ok(value),
            _ => Err(Error::new(
                ErrorCode::Internal,
                "Task runtime enum could not be encoded",
            )),
        }
    }

    fn read_runtime_enum<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
        serde_json::from_value(serde_json::Value::String(value.to_owned())).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored Task runtime enum is invalid",
            )
        })
    }

    fn read_runtime_enum_from_row<T: serde::de::DeserializeOwned>(
        row: &rusqlite::Row<'_>,
        column: usize,
    ) -> rusqlite::Result<T> {
        let value: String = row.get(column)?;
        serde_json::from_value(serde_json::Value::String(value)).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                column,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
    }

    pub(super) fn scope_matches_attempt(scope: &CommandScope, attempt: &TaskAttempt) -> bool {
        scope.rev <= attempt.authorized_rev && scope.validate_owner(attempt).is_ok()
    }

    fn reconcile_edited_start_on(
        tx: &Transaction<'_>,
        state: &TaskExecutionState,
        attempt: &TaskAttempt,
        start: &CommandScope,
        now: i64,
        events: &mut Vec<Event>,
    ) -> Result<()> {
        let changed = tx
            .execute(
                "UPDATE task_runtime_intents SET state='applied',updated_at=?2
             WHERE op_id=?1 AND kind='start' AND state IN ('sending','unknown')",
                params![start.op_id, now],
            )
            .map_err(sql_error!())?;
        if changed == 1 {
            events.push(insert_daemon_event(
                tx,
                now,
                "task.start_reconciled",
                "task",
                None,
                None,
                json!({"scope":start}),
            )?);
        }
        if !matches!(
            attempt.status,
            AttemptStatus::Starting | AttemptStatus::Running
        ) || !matches!(state.status, TaskStatus::Claimed | TaskStatus::Running)
            || (state.status == TaskStatus::Claimed && now >= attempt.deadline_ms)
        {
            return Ok(());
        }
        let retained: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM task_runtime_intents
               WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND rev=?4 AND kind='revision_changed'
                 AND state IN ('planned','sending','unknown','applied'))",
                params![attempt.task, attempt.r#gen, attempt.id, state.rev],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !retained {
            let scope = CommandScope {
                op_id: Ulid::generate().to_string(),
                rev: state.rev,
                ..start.clone()
            };
            insert_task_intent_tx(tx, &scope, TaskIntentKind::RevisionChanged, None, now)?;
        }
        Ok(())
    }

    fn route_qualification_is_exact(
        conn: &Connection,
        accepted: &AcceptedRouteBinding,
        qualification: &RouteQualificationBinding,
        executable: &RouteExecutableIdentity,
        scope: &CommandScope,
    ) -> Result<bool> {
        let target = &qualification.target;
        if !(target.route_id == accepted.route_id
            && target.harness == accepted.harness
            && target.model == accepted.model
            && target.account_id == accepted.account_id
            && target.process_profile_id == accepted.process_profile_id
            && target.process_profile_rev.as_deref() == Some(accepted.process_profile_rev.as_str())
            && target.executable.as_ref() == Some(executable)
            && crate::definitions::check_task_route_qualification(conn, qualification)?
                == RouteQualificationStatus::Qualified)
        {
            return Ok(false);
        }
        Ok(super::task_account_blocker_on(conn, accepted, Some(scope))?.is_none())
    }

    fn validate_process_identity(identity: &ProcessIdentity) -> Result<()> {
        if identity.host_boot_id.trim().is_empty() || identity.pid == 0 || identity.start_time == 0
        {
            return Err(Error::invalid_field(
                "process_identity",
                "Task process identity",
            ));
        }
        Ok(())
    }

    pub(super) fn require_native_key(value: &str, field: &str) -> Result<()> {
        require_nonempty(value, field)?;
        if value.len() > 4096 || value.chars().any(char::is_control) {
            return Err(Error::invalid_field(field, "native identity"));
        }
        Ok(())
    }

    fn read_intent_scopes(
        conn: &Connection,
        sql: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<CommandScope>> {
        if limit == 0 || limit > MAX_PAGE_ENTRIES {
            return Err(Error::invalid_field("limit", "Task runtime page size"));
        }
        let mut statement = conn.prepare_cached(sql).map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, limit as i64], |row| row.get::<_, String>(0))
            .map_err(sql_error!())?;
        rows.map(|row| {
            let raw = row.map_err(sql_error!())?;
            let scope: CommandScope = decode_runtime_json(&raw)?;
            scope.validate()?;
            Ok(scope)
        })
        .collect()
    }

    fn require_start_receipt_state(
        tx: &Transaction<'_>,
        scope: &CommandScope,
        allowed: &[&str],
    ) -> Result<()> {
        let row: Option<(String, String)> = tx
            .query_row(
                "SELECT i.state,i.scope_json FROM task_runtime_intents i
             WHERE i.op_id=?1 AND i.kind='start' AND i.task_id=?2
               AND i.rev=?3 AND i.gen=?4 AND i.attempt_id=?5",
                params![
                    scope.op_id,
                    scope.task,
                    scope.rev,
                    scope.r#gen,
                    scope.attempt_id
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        match row {
            Some((state, stored_scope))
                if allowed.contains(&state.as_str())
                    && stored_scope == encode_runtime_json(scope)? =>
            {
                Ok(())
            }
            Some(_) => Err(Error::new(
                ErrorCode::Conflict,
                "Task start receipt is not in the expected state",
            )),
            None => Err(Error::new(
                ErrorCode::NotFound,
                "Task start receipt was not found",
            )),
        }
    }

    fn settle_task_readback_on(tx: &Transaction<'_>, scope: &CommandScope, now: i64) -> Result<()> {
        tx.execute(
            "UPDATE task_runtime_intents SET state='confirmed_absent',updated_at=?4
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='readback' AND state IN ('sending','unknown')",
            params![scope.task, scope.r#gen, scope.attempt_id, now],
        ).map_err(sql_error!())?;
        Ok(())
    }

    fn retire_unknown_task_starts(
        tx: &Transaction<'_>,
        scope: &CommandScope,
        now: i64,
    ) -> Result<()> {
        tx.execute(
            "UPDATE task_runtime_intents SET state='superseded',updated_at=?4
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start' AND state IN ('sending','unknown')",
            params![scope.task, scope.r#gen, scope.attempt_id, now],
        ).map_err(sql_error!())?;
        Ok(())
    }

    fn require_stop_receipt_state(
        tx: &Transaction<'_>,
        scope: &CommandScope,
        allowed: &[&str],
    ) -> Result<()> {
        let row: Option<(String, String)> = tx
            .query_row(
                "SELECT state,scope_json FROM task_runtime_intents
             WHERE op_id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5 AND kind='stop'",
                params![
                    scope.op_id,
                    scope.task,
                    scope.rev,
                    scope.r#gen,
                    scope.attempt_id
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        match row {
            Some((state, stored_scope))
                if allowed.contains(&state.as_str())
                    && stored_scope == encode_runtime_json(scope)? =>
            {
                Ok(())
            }
            Some(_) => Err(Error::new(
                ErrorCode::Conflict,
                "Task stop receipt is not in the expected state",
            )),
            None => Err(Error::new(
                ErrorCode::NotFound,
                "Task stop receipt was not found",
            )),
        }
    }

    fn task_start_authority_on(
        tx: &Transaction<'_>,
        intent: &TaskRuntimeIntent,
        qualification: &RouteQualificationBinding,
        executable: &RouteExecutableIdentity,
        now: i64,
    ) -> Result<bool> {
        let scope = &intent.scope;
        if intent.intent_kind != TaskIntentKind::Start
            || intent.dispatch_state != TaskDispatchState::Planned
            || qualification.target.executable.as_ref() != Some(executable)
            || !matches!(intent.attempt.status, AttemptStatus::Starting)
            || intent
                .workspace
                .as_ref()
                .is_none_or(|workspace| !workspace.ready)
        {
            return Ok(false);
        }
        if !intent.accepts_start_qualification(qualification) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task route qualification does not match the retained Attempt",
            ));
        }
        if let Some(preparation) = intent
            .workspace
            .as_ref()
            .and_then(|workspace| workspace.preparation.as_ref())
        {
            crate::cleanup::require_cache_workspace_unreserved(tx, &preparation.worktree_path)?;
        }
        let current: Option<(TaskStatus, Option<String>, Option<String>)> = tx
            .query_row(
                "SELECT status,current_attempt_id,held_reason FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3",
                params![scope.task, scope.rev, scope.r#gen],
                |row| Ok((read_runtime_enum_from_row(row, 0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((status, attempt_id, held_reason)) = current else {
            return Ok(false);
        };
        if !intent
            .attempt
            .role
            .matches_task(status, held_reason.as_deref())
            || attempt_id.as_deref() != Some(scope.attempt_id.as_str())
            || (status != TaskStatus::Running && intent.attempt.deadline_ms <= now)
        {
            return Ok(false);
        }
        if intent.attempt.role == AttemptRole::Manager {
            require_task_manager_authority(tx, &scope.task, &scope.attempt_id)?;
        }
        if intent.adopted_attempt {
            Store::require_task_adoption_project_on(tx, scope)?;
        }
        require_bound_executor_start_on(tx, intent)?;
        if intent.attempt.role == AttemptRole::Executor
            && !super::admission_gate::claim_sender_admitted_on(
                tx,
                scope,
                &intent.attempt.route_binding,
            )?
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Executor Gate basis changed before start",
            ));
        }
        let exact = route_qualification_is_exact(
            tx,
            &intent.attempt.route_binding,
            qualification,
            executable,
            scope,
        )?;
        if !exact {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task route qualification or account admission changed before dispatch",
            ));
        }
        Ok(true)
    }
}

fn require_bound_executor_start_on(conn: &Connection, intent: &TaskRuntimeIntent) -> Result<()> {
    if intent.attempt.role != AttemptRole::Executor {
        return Ok(());
    }
    let Some(binding) = super::tasks::task_launch_binding_on(conn, &intent.scope.task)? else {
        return Ok(());
    };
    let project = super::projects::project_registration_tx(conn, &intent.project_id)?;
    if !binding.matches_route(&intent.attempt.route_binding)?
        || project
            .as_ref()
            .is_none_or(|project| !binding.matches_project(project))
        || intent.workspace.as_ref().is_none_or(|workspace| {
            workspace
                .preparation
                .as_ref()
                .zip(workspace.comparison_base())
                .is_none_or(|(input, base)| !binding.matches_workspace(input, base))
        })
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Task Start does not match its original launch binding",
        ));
    }
    Ok(())
}

mod workspaces {
    //! Workspace custody attached to a Task Attempt's committed start.

    use super::runtime::{load_task_runtime_intent_on, scope_matches_attempt};
    use super::*;

    impl Store {
        /// Page retained Task workspaces in stable Task/generation/Attempt order.
        /// The cursor is a custody identity so callers can resume across Tasks.
        pub fn task_cache_workspace_page(
            &self,
            after: Option<(&str, i64, &str)>,
            project: Option<&str>,
            limit: usize,
        ) -> Result<Vec<TaskWorkspaceCustodyRow>> {
            self.ensure_committed_reads()?;
            task_workspace_custody_page_on(&self.connection, after, project, limit)
        }

        pub(crate) fn task_workspace_cache_identity(
            &self,
            task: &str,
            generation: i64,
            attempt: &str,
            path: &str,
        ) -> Result<Option<String>> {
            let encoded: Option<String> = db!(
                self.connection.query_row(
                    "SELECT workspace_json FROM task_attempt_custody
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                       AND workspace_json IS NOT NULL AND workspace_state NOT IN ('removed','not_reserved')",
                    params![task, generation, attempt],
                    |row| row.get(0),
                ).optional()
            );
            let Some(encoded) = encoded else {
                return Ok(None);
            };
            let workspace: StoredTaskWorkspace = runtime::decode_runtime_json(&encoded)?;
            Ok(workspace
                .worktree_identity
                .filter(|_| workspace.preparation.worktree_path == path))
        }

        /// Revalidate current Store custody before a cache reclamation may act.
        /// Git cleanliness, branch state and archived/gate state are deliberately
        /// irrelevant: only exact stopped-process and workspace ownership matter.
        pub fn task_cache_workspace_quiescent(
            &self,
            row: &TaskWorkspaceCustodyRow,
        ) -> Result<bool> {
            self.ensure_committed_reads()?;
            let scope = &row.scope;
            if scope.validate().is_err()
                || row.custody.scope != *scope
                || row.custody.project_id != row.project_id
                || !scope_matches_attempt(scope, &row.custody.attempt)
                || !matches!(
                    row.attempt_status,
                    AttemptStatus::Stopped | AttemptStatus::Parked
                )
            {
                return Ok(false);
            }

            // Ready custody is committed after the workspace mutator has drained.
            // Its retained process identity is part of creation readback.
            let (custody, _, cleanup_quiescent) =
                task_cleanup_workspace_on(&self.connection, scope)?;
            if !cleanup_quiescent
                || custody != row.custody
                || !(matches!(
                    (&custody.stop_proof, &row.process_identity),
                    (Some(TaskStopProof::ProcessExited { identity, .. }), Some(recorded)) if identity == recorded
                ) || matches!(
                    (&custody.stop_proof, &row.process_identity),
                    (Some(TaskStopProof::ConfirmedAbsent { .. }), None)
                ))
            {
                return Ok(false);
            }

            let (project_id, ended): (String, bool) = db!(self.connection.query_row(
                "SELECT project_id, status IN ('done','cancelled') OR EXISTS (
                   SELECT 1 FROM task_attempts a WHERE a.task_id=tasks.id AND a.gen>?2)
                 FROM tasks WHERE id=?1",
                params![scope.task, scope.r#gen],
                |record| Ok((record.get(0)?, record.get(1)?)),
            ));
            if project_id != row.project_id
                || (!ended && row.attempt_status != AttemptStatus::Stopped)
            {
                return Ok(false);
            }

            let unresolved: bool = db!(self.connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_runtime_intents
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                   AND kind IN ('start','resume','stop','readback','revision_changed')
                   AND state IN ('planned','sending','unknown'))
                 OR EXISTS(SELECT 1 FROM integration_steps WHERE task_id=?1 AND gen=?2
                   AND kind='cleanup' AND state IN ('sending','unknown'))",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |record| record.get(0),
            ));
            if unresolved {
                return Ok(false);
            }

            let Some(preparation) = custody.preparation.as_ref() else {
                return Ok(false);
            };
            let path = &preparation.worktree_path;
            if workspace::assignment_overlaps_workspace(&self.connection, path)?
                || workspace::workspace_has_writers(
                    &self.connection,
                    None,
                    path,
                    workspace::workspace_paths_overlap,
                )?
            {
                return Ok(false);
            }
            let mut statement = db!(self.connection.prepare(
                "SELECT json_extract(workspace_json,'$.worktree_path') FROM task_attempt_custody
                 WHERE workspace_json IS NOT NULL AND workspace_state<>'removed'
                   AND (task_id,gen,attempt_id)<>(?1,?2,?3)"
            ));
            let paths = db!(statement.query_map(
                params![scope.task, scope.r#gen, scope.attempt_id],
                |record| record.get::<_, String>(0),
            ));
            for other in paths {
                if workspace::workspace_paths_overlap(path, &other.map_err(sql_error!())?) {
                    return Ok(false);
                }
            }
            Ok(true)
        }

        pub fn task_workspace_predecessor(
            &self,
            scope: &CommandScope,
            now: i64,
        ) -> Result<Option<TaskWorkspaceCustody>> {
            self.ensure_committed_reads()?;
            let intent = planned_workspace_intent(&self.connection, scope, now)?;
            workspace_predecessor(&self.connection, &intent)
        }

        pub fn task_integration_rework(
            &self,
            scope: &CommandScope,
        ) -> Result<Option<TaskIntegrationRework>> {
            self.ensure_committed_reads()?;
            task_integration_rework_on(&self.connection, scope)
        }

        pub fn reserve_task_workspace(
            &mut self,
            scope: &CommandScope,
            input: &WorkspacePreparationInput,
            handoff: Option<&TaskWorkspaceHandoff>,
            now: i64,
        ) -> Result<TaskWorkspaceCustody> {
            self.task_write(|tx| {
            let intent = planned_workspace_intent(tx, scope, now)?;
            crate::cleanup::require_cache_workspace_unreserved(tx, &input.worktree_path)?;
            let launch = if intent.attempt.role == AttemptRole::Executor {
                super::super::tasks::task_launch_binding_on(tx, &scope.task)?
            } else {
                None
            };
            let default_branch = scope.workspace_branch(intent.attempt.role);
            let bound_branch = launch.as_ref().and_then(|binding| binding.branch.as_deref());
            let branch = bound_branch.unwrap_or(&default_branch);
            let comparison_base = handoff.map_or(input.base_oid.as_str(), |handoff| &handoff.comparison_base);
            if input.project != intent.project_id
                || input.requested_branch != branch
                || launch.as_ref().is_some_and(|binding| !binding.matches_workspace(input, comparison_base))
                || !core::api::is_git_oid(&input.base_oid)
                || !Path::new(&input.repo_path).is_absolute()
                || !Path::new(&input.repo_common_dir).is_absolute()
                || !Path::new(&input.worktree_path).is_absolute()
                || !input.frozen_setup.is_empty()
            {
                return Err(Error::new(ErrorCode::Invalid, "Task Workspace reservation is invalid"));
            }
            if let Some(saved) = &intent.workspace {
                if saved.preparation.as_ref() == Some(input) && saved.handoff.as_ref() == handoff {
                    return read_workspace(tx, scope);
                }
                return Err(Error::new(ErrorCode::IdentityChanged, "Task Workspace reservation changed"));
            }
            let predecessor = workspace_predecessor(tx, &intent)?;
            let copy_from = predecessor.as_ref().filter(|_| bound_branch.is_some());
            if copy_from.is_some() && !TASK_WORKSPACE_READER_V3_WRITES_ENABLED {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Bound Workspace transfer awaits reader-v3 deployment",
                ));
            }
            if let Some(source) = &predecessor {
                let matches = handoff.is_some_and(|handoff| {
                    source.scope == handoff.source
                        && source.attempt.authorized_rev == handoff.source_revision
                        && source.comparison_base() == Some(handoff.comparison_base.as_str())
                        && core::api::is_git_oid(&handoff.comparison_base)
                        && core::api::is_git_oid(&handoff.tip)
                        && source.wip.as_ref().is_none_or(|wip| wip.commit == handoff.tip)
                        && source.preparation.as_ref().is_some_and(|prior| {
                            if copy_from.is_some() {
                                prior == input
                            } else {
                                input.base_oid == handoff.tip
                                    && core::workspace_path_key(&prior.repo_common_dir)
                                        == core::workspace_path_key(&input.repo_common_dir)
                            }
                        })
                });
                if !matches {
                    return Err(Error::new(ErrorCode::SourceIntegrity,
                        "Task Workspace handoff does not match verified predecessor custody"));
                }
            } else {
                let rework = if intent.attempt.role == AttemptRole::Executor {
                    task_integration_rework_on(tx, scope)?
                } else {
                    None
                };
                let expected_handoff = rework.as_ref().zip(
                    launch.as_ref().and_then(|binding| binding.base_oid.as_deref())
                ).map(|(rework, pinned)| rework.bound_handoff(pinned));
                if handoff != expected_handoff.as_ref()
                    || rework.is_some_and(|rework| {
                        input.base_oid != rework.rejected_commit
                            || core::workspace_path_key(&input.repo_common_dir)
                                != core::workspace_path_key(&rework.common_dir)
                    })
                {
                    return Err(Error::new(ErrorCode::SourceIntegrity,
                        "Task Workspace must retain the exact rejected Candidate and comparison base"));
                }
            }
            let worktree_identity = copy_from.map(|prior| {
                let source = &prior.scope;
                let cleanup_open: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM integration_steps
                     WHERE task_id=?1 AND gen=?2 AND kind='cleanup' AND state IN ('sending','unknown'))",
                    params![source.task, source.r#gen],
                    |row| row.get(0),
                ).map_err(sql_error!())?;
                if cleanup_open {
                    return Err(Error::new(ErrorCode::ProcessCustodyUnproven,
                        "Previous Task Workspace cleanup must settle before handoff"));
                }
                let raw: String = tx.query_row(
                    "SELECT workspace_json FROM task_attempt_custody
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='ready'",
                    params![source.task, source.r#gen, source.attempt_id],
                    |row| row.get(0),
                ).map_err(sql_error!())?;
                let retained: StoredTaskWorkspace = runtime::decode_runtime_json(&raw)?;
                // Keep the original Workspace record for readback, but release its
                // cleanup and writer custody in the same commit as the successor.
                require_workspace_change(tx.execute(
                    "UPDATE task_attempt_custody SET workspace_state='removed',workspace_ready=0,updated_at=?4
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='ready'",
                    params![source.task, source.r#gen, source.attempt_id, now],
                ))?;
                Ok::<_, Error>(retained.worktree_identity)
            }).transpose()?.flatten();
            let stored = StoredTaskWorkspace {
                preparation: input.clone(),
                handoff: handoff.cloned(),
                worktree_identity,
            };
            let ready = copy_from.is_some();
            let state = if ready { "ready" } else { "reserved" };
            require_workspace_change(tx.execute(
                "UPDATE task_attempt_custody SET workspace_json=?4,workspace_state=?5,workspace_ready=?6,updated_at=?7
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_json IS NULL",
                params![scope.task, scope.r#gen, scope.attempt_id, encode_json(&stored)?, state, ready, now],
            ))?;
            super::super::coordination::sync_owner_wait_tx(
                tx, &format!("task-workspace:{}", scope.task), None, now,
            )?;
            read_workspace(tx, scope)
        })
        }

        pub fn require_task_workspace_creation(
            &self,
            scope: &CommandScope,
            now: i64,
        ) -> Result<()> {
            self.ensure_writer_healthy()?;
            let intent = planned_workspace_intent(&self.connection, scope, now)?;
            require_unstarted_workspace(intent)
        }

        pub fn record_task_workspace_process(
            &mut self,
            scope: &CommandScope,
            identity: &ProcessIdentity,
            now: i64,
        ) -> Result<()> {
            if identity.pid == 0 || identity.start_time == 0 || identity.host_boot_id.is_empty() {
                return Err(Error::new(
                    ErrorCode::ProcessIdentity,
                    "Task Workspace process identity is incomplete",
                ));
            }
            self.task_write(|tx| {
                require_unstarted_workspace(planned_workspace_intent(tx, scope, now)?)?;
                require_workspace_change(tx.execute(
                    "UPDATE task_attempt_custody SET workspace_process_json=?4,updated_at=?5
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='reserved'
                   AND workspace_process_json IS NULL",
                    params![
                        scope.task,
                        scope.r#gen,
                        scope.attempt_id,
                        encode_json(identity)?,
                        now
                    ],
                ))
            })
        }

        /// Accept a closed mutator and authoritative Git readback of an absent
        /// Workspace. The same start may prepare its original target again.
        pub fn clear_task_workspace_process(
            &mut self,
            scope: &CommandScope,
            identity: &ProcessIdentity,
            now: i64,
        ) -> Result<()> {
            self.task_write(|tx| {
                planned_workspace_intent(tx, scope, now)?;
                require_workspace_change(tx.execute(
                    "UPDATE task_attempt_custody SET workspace_process_json=NULL,updated_at=?5
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='reserved'
                   AND workspace_process_json=?4",
                    params![
                        scope.task,
                        scope.r#gen,
                        scope.attempt_id,
                        encode_json(identity)?,
                        now
                    ],
                ))
            })
        }

        pub fn confirm_task_workspace(
            &mut self,
            scope: &CommandScope,
            worktree_identity: Option<&str>,
            now: i64,
        ) -> Result<()> {
            self.task_write(|tx| {
            let intent = planned_workspace_intent(tx, scope, now)?;
            let workspace = intent.workspace.ok_or_else(stale_workspace)?;
            let encoded: String = db!(tx.query_row(
                "SELECT workspace_json FROM task_attempt_custody
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_json IS NOT NULL",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            ));
            let mut stored: StoredTaskWorkspace = runtime::decode_runtime_json(&encoded)?;
            if workspace.ready {
                if worktree_identity.is_some_and(|identity| {
                    stored.worktree_identity.as_deref() != Some(identity)
                }) {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "Task Workspace identity cannot be replaced after confirmation",
                    ));
                }
                return Ok(());
            }
            if let Some(identity) = worktree_identity {
                if identity.trim().is_empty()
                    || stored
                        .worktree_identity
                        .as_deref()
                        .is_some_and(|prior| prior != identity)
                {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "Task Workspace identity changed before confirmation",
                    ));
                }
                stored.worktree_identity = Some(identity.to_owned());
                require_workspace_change(tx.execute(
                    "UPDATE task_attempt_custody SET workspace_json=?4,updated_at=?5
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='reserved'",
                    params![scope.task, scope.r#gen, scope.attempt_id, encode_json(&stored)?, now],
                ))?;
            }
            require_workspace_change(tx.execute(
                "UPDATE task_attempt_custody SET workspace_state='ready',workspace_ready=1,updated_at=?4
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='reserved'
                   AND workspace_json IS NOT NULL AND workspace_process_json IS NOT NULL",
                params![scope.task, scope.r#gen, scope.attempt_id, now],
            ))
        })
        }

        /// Retain exact Git readback for a revoked start whose Workspace mutator
        /// had not yet been confirmed when the stop intent committed.
        pub fn confirm_revoked_task_workspace(
            &mut self,
            stop: &CommandScope,
            workspace_process: Option<&ProcessIdentity>,
            present: bool,
            now: i64,
        ) -> Result<()> {
            self.task_write(|tx| {
                let intent = load_task_runtime_intent_on(tx, stop)?.ok_or_else(stale_workspace)?;
                if intent.intent_kind != TaskIntentKind::Stop
                    || !matches!(
                        intent.dispatch_state,
                        TaskDispatchState::Planned | TaskDispatchState::Sending
                    )
                    || intent.attempt.status != AttemptStatus::Stopping
                    || intent
                        .workspace
                        .as_ref()
                        .and_then(|workspace| workspace.workspace_process.as_ref())
                        != workspace_process
                {
                    return Err(stale_workspace());
                }
                let state = if present { "ready" } else { "removed" };
                require_workspace_change(tx.execute(
                "UPDATE task_attempt_custody SET workspace_state=?4,workspace_ready=?5,updated_at=?6
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='reserved'",
                params![stop.task, stop.r#gen, stop.attempt_id, state, present, now],
            ))
            })
        }
    }

    pub(crate) fn task_cleanup_workspace_on(
        conn: &Connection,
        scope: &CommandScope,
    ) -> Result<(TaskWorkspaceCustody, Option<String>, bool)> {
        let custody = read_workspace(conn, scope)?;
        if custody.scope != *scope {
            return Err(stale_workspace());
        }
        let (archive, unresolved): (Option<String>, bool) = db!(conn.query_row(
            "SELECT c.workspace_archive_oid, EXISTS (
                 SELECT 1 FROM task_runtime_intents i WHERE i.task_id=c.task_id
                   AND i.gen=c.gen AND i.attempt_id=c.attempt_id
                   AND i.state IN ('sending','unknown') AND i.kind IN ('start','resume','stop','readback','revision_changed'))
             FROM task_attempt_custody c WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id], |row| Ok((row.get(0)?,row.get(1)?)),
        ));
        let terminal_status = matches!(
            custody.attempt.status,
            AttemptStatus::Stopped | AttemptStatus::Parked
        ) || (custody.attempt.status == AttemptStatus::Lost
            && custody.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
            && matches!(
                custody.stop_proof.as_ref(),
                Some(TaskStopProof::ConfirmedAbsent { .. })
            ));
        let quiescent = custody.ready
            && custody.state == "ready"
            && custody.stop_proof.is_some()
            && terminal_status
            && !unresolved;
        Ok((custody, archive, quiescent))
    }

    pub(crate) fn settle_task_cleanup_workspace_tx(
        tx: &Transaction<'_>,
        scope: &CommandScope,
        tip: &str,
        removed: bool,
        now: i64,
    ) -> Result<()> {
        require_workspace_change(tx.execute(
            "UPDATE task_attempt_custody SET workspace_archive_oid=?4,updated_at=?5,
               workspace_state=CASE WHEN ?6 THEN 'removed' ELSE workspace_state END,
               workspace_ready=CASE WHEN ?6 THEN 0 ELSE workspace_ready END
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='ready'
               AND (workspace_archive_oid IS NULL OR workspace_archive_oid=?4)",
            params![scope.task, scope.r#gen, scope.attempt_id, tip, now, removed],
        ))
    }

    pub(crate) fn task_workspace_custody_page_on(
        conn: &Connection,
        after: Option<(&str, i64, &str)>,
        project: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TaskWorkspaceCustodyRow>> {
        let (task, generation, attempt) = after.unwrap_or(("", 0, ""));
        let scopes = conn.prepare(
        "SELECT (SELECT i.scope_json FROM task_runtime_intents i
                 WHERE i.task_id=c.task_id AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='start'
                 ORDER BY i.created_at,i.op_id LIMIT 1)
         FROM task_attempt_custody c JOIN tasks t ON t.id=c.task_id
         WHERE c.workspace_json IS NOT NULL AND (c.task_id,c.gen,c.attempt_id)>(?1,?2,?3)
           AND (?4 IS NULL OR t.project_id=?4)
           AND EXISTS (SELECT 1 FROM task_runtime_intents i
                 WHERE i.task_id=c.task_id AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='start')
         ORDER BY c.task_id,c.gen,c.attempt_id LIMIT ?5",
    ).map_err(sql_error!())?.query_map(params![task, generation, attempt, project, workspace_page_size(limit)?], |row| row.get::<_, Option<String>>(0))
        .map_err(sql_error!())?.collect::<rusqlite::Result<Vec<_>>>().map_err(sql_error!())?;
        scopes
            .into_iter()
            // Reservation requires a planned start intent, so production rows
            // always resolve; a reserved custody row without one was never
            // dispatched and has no workspace to page. Skip it instead of
            // failing offline readers such as stand cleanup.
            .flatten()
            .map(|encoded| {
                let scope = parse_workspace_scope(&encoded)?;
                let intent =
                    load_task_runtime_intent_on(conn, &scope)?.ok_or_else(stale_workspace)?;
                let custody = intent.workspace.ok_or_else(stale_workspace)?;
                Ok(TaskWorkspaceCustodyRow {
                    project_id: custody.project_id.clone(),
                    scope,
                    custody,
                    attempt_status: intent.attempt.status,
                    process_identity: intent.process_identity.clone(),
                })
            })
            .collect()
    }

    fn workspace_predecessor(
        conn: &Connection,
        start: &TaskRuntimeIntent,
    ) -> Result<Option<TaskWorkspaceCustody>> {
        if start.attempt.role != AttemptRole::Executor || start.scope.r#gen <= 1 {
            return Ok(None);
        }
        let scope = &start.scope;
        let bound_branch = super::tasks::task_launch_binding_on(conn, &scope.task)?
            .and_then(|binding| binding.branch)
            .is_some();
        let source: Option<(i64, Option<String>, bool)> = db!(conn.query_row(
            "SELECT a.gen,
                    (SELECT i.scope_json FROM task_runtime_intents i
                     WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                       AND i.kind='start' ORDER BY i.created_at,i.rev,i.op_id LIMIT 1),
                    EXISTS(SELECT 1 FROM task_runtime_intents i
                      WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                        AND i.kind IN ('start','stop') AND i.state IN ('planned','sending','unknown'))
             FROM task_attempts a JOIN task_attempt_custody c
               USING(task_id,gen,attempt_id)
             WHERE a.task_id=?1 AND a.gen<?2 AND a.role='executor'
               AND c.workspace_json IS NOT NULL AND c.workspace_state<>'removed'
               AND (?3=1 OR c.workspace_ready=1 OR c.workspace_process_json IS NOT NULL)
             ORDER BY a.gen DESC,a.n DESC LIMIT 1",
            params![scope.task, scope.r#gen, bound_branch],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional());
        let Some((generation, source_scope, has_open_effect)) = source else {
            return Ok(None);
        };
        let unproven = || {
            Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Previous Task Workspace requires verified process exit before handoff",
            )
        };
        let prior = source_scope
            .as_deref()
            .map(parse_workspace_scope)
            .transpose()?
            .ok_or_else(unproven)?;
        if super::analysis::restart_clean_applied_on(conn, scope, generation)? {
            if bound_branch {
                let base_is_pinned = super::tasks::task_launch_binding_on(conn, &scope.task)?
                    .and_then(|binding| binding.base_oid)
                    .is_some();
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    if base_is_pinned {
                        "Restart-clean Workspace release awaits journaled Workspace release"
                    } else {
                        "Restart-clean Workspace release requires a pinned Task base"
                    },
                ));
            }
            return Ok(None);
        }
        if super::admission_gate::claim_authority_on(conn, scope)?
            .and_then(|authority| authority.replacement)
            .is_some_and(|replacement| {
                replacement.quarantined && replacement.prior_attempt_id() == prior.attempt_id
            })
        {
            // The prior custody row and account slot remain reserved. Start from
            // the new generation's base without opening the quarantined checkout.
            if bound_branch {
                return Err(unproven());
            }
            return Ok(None);
        }
        let source = load_task_runtime_intent_on(conn, &prior)?.ok_or_else(unproven)?;
        let workspace = source.workspace.ok_or_else(unproven)?;
        let stopped = match (&workspace.stop_proof, &source.process_identity) {
            (Some(TaskStopProof::ProcessExited { identity, .. }), Some(recorded)) => {
                identity == recorded
            }
            (Some(TaskStopProof::ConfirmedAbsent { .. }), None) => true,
            // A refused launch with no process or native work can reach Lost
            // directly, without a separate stop intent and stop receipt.
            (None, None) => {
                source.attempt.status == AttemptStatus::Lost
                    && source.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
            }
            _ => false,
        };
        if has_open_effect
            || !stopped
            || !workspace.ready
            || workspace.state != "ready"
            || workspace.scope != prior
            || prior.task != scope.task
            || prior.r#gen != generation
            || workspace.project_id != start.project_id
            || workspace.attempt.role != AttemptRole::Executor
            || !matches!(
                workspace.attempt.status,
                AttemptStatus::Stopped | AttemptStatus::Parked | AttemptStatus::Lost
            )
        {
            return Err(unproven());
        }
        if bound_branch && !TASK_WORKSPACE_READER_V3_WRITES_ENABLED {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Bound Workspace transfer awaits reader-v3 deployment",
            ));
        }
        Ok(Some(workspace))
    }

    fn planned_workspace_intent(
        conn: &Connection,
        scope: &CommandScope,
        now: i64,
    ) -> Result<TaskRuntimeIntent> {
        scope.validate()?;
        let intent = load_task_runtime_intent_on(conn, scope)?.ok_or_else(stale_workspace)?;
        if let Some(preparation) = intent
            .workspace
            .as_ref()
            .and_then(|workspace| workspace.preparation.as_ref())
        {
            crate::cleanup::require_cache_workspace_unreserved(conn, &preparation.worktree_path)?;
        }
        let state = conn
        .query_row(
                "SELECT status,held_reason FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
                |row| Ok((read_task_enum::<TaskStatus>(row, 0)?, row.get::<_, Option<String>>(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
        if intent.intent_kind != TaskIntentKind::Start
            || intent.dispatch_state != TaskDispatchState::Planned
            || intent.attempt.status != AttemptStatus::Starting
            || intent.attempt.authorized_rev != scope.rev
            || state.is_none_or(|(status, reason)| {
                !intent.attempt.role.matches_task(status, reason.as_deref())
                    || (status != TaskStatus::Running && intent.attempt.deadline_ms <= now)
            })
        {
            return Err(stale_workspace());
        }
        if intent.attempt.role == AttemptRole::Manager {
            require_task_manager_authority(conn, &scope.task, &scope.attempt_id)?;
        }
        Ok(intent)
    }

    fn require_unstarted_workspace(intent: TaskRuntimeIntent) -> Result<()> {
        if !intent.workspace.is_some_and(|workspace| {
            workspace.state == "reserved"
                && workspace.preparation.is_some()
                && workspace.workspace_process.is_none()
        }) {
            return Err(stale_workspace());
        }
        Ok(())
    }

    fn read_workspace(conn: &Connection, scope: &CommandScope) -> Result<TaskWorkspaceCustody> {
        load_task_runtime_intent_on(conn, scope)?
            .and_then(|intent| intent.workspace)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task Workspace custody is missing",
                )
            })
    }

    fn parse_workspace_scope(encoded: &str) -> Result<CommandScope> {
        let scope: CommandScope = serde_json::from_str(encoded).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Task Workspace scope could not be decoded",
            )
        })?;
        scope.validate()?;
        Ok(scope)
    }

    fn workspace_page_size(limit: usize) -> Result<i64> {
        if !(1..=MAX_PAGE_ENTRIES).contains(&limit) {
            return Err(Error::invalid_field("limit", "Task Workspace page size"));
        }
        Ok(limit as i64)
    }

    fn require_workspace_change(result: rusqlite::Result<usize>) -> Result<()> {
        if result.map_err(sql_error!())? != 1 {
            return Err(stale_workspace());
        }
        Ok(())
    }

    fn stale_workspace() -> Error {
        Error::new(
            ErrorCode::StaleGeneration,
            "Task Workspace authorization no longer matches its start intent",
        )
    }
}
pub(crate) use workspaces::{
    settle_task_cleanup_workspace_tx, task_cleanup_workspace_on, task_workspace_custody_page_on,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskIntentKind {
    Start,
    Stop,
    Readback,
    RevisionChanged,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimBlockerTransition {
    pub task_id: String,
    pub project_id: String,
    pub transition_key: String,
    pub reason: ClaimBlockerReason,
    pub blocking_ids: Vec<String>,
    pub detail: Option<String>,
    pub retry_at_ms: Option<i64>,
    pub changed_at_ms: i64,
    pub next_step: String,
    pub owner_action: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskDispatchState {
    Planned,
    Sending,
    Unknown,
    Applied,
    Refused,
    ConfirmedAbsent,
    Superseded,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredTaskWorkspace {
    #[serde(flatten)]
    pub(crate) preparation: WorkspacePreparationInput,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) handoff: Option<TaskWorkspaceHandoff>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) worktree_identity: Option<String>,
}

/// The rejected Candidate and the main commit its next executor must integrate.
pub struct TaskIntegrationRework {
    pub rejected_commit: String,
    pub required_base: String,
    source: CommandScope,
    pub(crate) original_base: String,
    pub(crate) common_dir: String,
}

impl TaskIntegrationRework {
    pub fn bound_handoff(&self, pinned_base: &str) -> TaskWorkspaceHandoff {
        TaskWorkspaceHandoff {
            source: self.source.clone(),
            source_revision: self.source.rev,
            tip: self.rejected_commit.clone(),
            comparison_base: pinned_base.to_owned(),
        }
    }
}

pub(super) fn task_integration_rework_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskIntegrationRework>> {
    scope.validate()?;
    let row: Option<(i64, String, String, String, String, String)> = db!(conn
        .query_row(
            "SELECT s.gen, s.common_dir, s.observed_oid, json_extract(s.input,'$.base'),
                    json_extract(s.input,'$.commit'), json_extract(s.input,'$.author')
             FROM integration_steps s JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
             WHERE s.task_id=?1 AND s.rev=?2 AND s.gen<?3 AND t.gen=?3
               AND a.attempt_id=?4 AND a.role='executor'
               AND s.kind='merge_test' AND s.state='failed' AND s.outcome='rejected'
               AND s.observed_oid IS NOT NULL
             ORDER BY s.gen DESC, s.updated_at DESC, s.id DESC LIMIT 1",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?
            )),
        )
        .optional());
    let Some((generation, common_dir, required_base, original_base, rejected_commit, source)) = row
    else {
        return Ok(None);
    };
    if analysis::restart_clean_applied_on(conn, scope, generation)? {
        return Ok(None);
    }
    let source: CommandScope = runtime::decode_runtime_json(&source)?;
    if source.validate().is_err()
        || source.task != scope.task
        || source.rev != scope.rev
        || source.r#gen != generation
        || [&original_base, &rejected_commit, &required_base]
            .into_iter()
            .any(|oid| !core::api::is_git_oid(oid) || oid.len() != required_base.len())
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Rejected merge test is missing its exact Candidate and main OIDs",
        ));
    }
    Ok(
        (original_base != required_base).then_some(TaskIntegrationRework {
            rejected_commit,
            source,
            original_base,
            required_base,
            common_dir,
        }),
    )
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskWorkspaceHandoff {
    pub source: CommandScope,
    pub source_revision: i64,
    pub tip: String,
    pub comparison_base: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskWorkspaceCustody {
    pub scope: CommandScope,
    pub project_id: String,
    pub attempt: TaskAttempt,
    pub preparation: Option<WorkspacePreparationInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<TaskWorkspaceHandoff>,
    pub ready: bool,
    pub state: String,
    pub workspace_process: Option<ProcessIdentity>,
    pub task_definition: Option<TaskDefinition>,
    pub stop_proof: Option<TaskStopProof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wip: Option<TaskWip>,
}

impl TaskWorkspaceCustody {
    pub fn comparison_base(&self) -> Option<&str> {
        self.handoff
            .as_ref()
            .map(|handoff| handoff.comparison_base.as_str())
            .or_else(|| {
                self.preparation
                    .as_ref()
                    .map(|input| input.base_oid.as_str())
            })
    }
}

/// Exact Git snapshot of a stopped Task writer. The start intent retains
/// the scanned plan and the settled stop copies it into its receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskWip {
    pub parent: String,
    pub commit: String,
    pub scan: core::api::SecretScanKey,
}

impl TaskWip {
    pub fn reference(&self) -> String {
        format!("refs/swarm/wip/{}", self.commit)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskStopProof {
    ProcessExited {
        identity: ProcessIdentity,
        exit_code: Option<i32>,
        observed_at_ms: i64,
    },
    ConfirmedAbsent {
        observed_at_ms: i64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRuntimeIntent {
    pub scope: CommandScope,
    pub project_id: String,
    pub attempt: TaskAttempt,
    pub qualification_binding: Option<RouteQualificationBinding>,
    pub intent_kind: TaskIntentKind,
    pub dispatch_state: TaskDispatchState,
    pub workspace: Option<TaskWorkspaceCustody>,
    pub custody_namespace: String,
    pub qualified_executable: Option<RouteExecutableIdentity>,
    pub process_identity: Option<ProcessIdentity>,
    pub native_scope: Option<String>,
    pub native_ref: Option<String>,
    /// A new start against a settled Runtime and its retained session.
    pub retained_resume: bool,
    /// The external session selected for the original adoption start.
    /// Continuation starts resume from the Attempt's retained custody.
    pub external_adoption: Option<core::TaskNativeSession>,
    #[serde(default)]
    pub adopted_attempt: bool,
    pub turn_id: Option<String>,
    pub initial_turn_op_id: Option<String>,
    pub initial_turn_state: Option<TaskDispatchState>,
    pub revision_digest: Option<String>,
    /// An edit sent as ordinary input. Legacy revision RPCs have no input ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_input_operation: Option<String>,
    pub continuation: Option<String>,
    pub recovery_deferred: bool,
    pub recovery_start: Option<CommandScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_exit: Option<TaskStopProof>,
    pub changed_at_ms: i64,
}

impl TaskRuntimeIntent {
    pub fn initial_turn_proven_unsent(&self) -> bool {
        self.intent_kind == TaskIntentKind::Start
            && self.attempt.status == AttemptStatus::Starting
            && self.attempt.authorized_rev == self.scope.rev
            && self.initial_turn_state == Some(TaskDispatchState::ConfirmedAbsent)
            && self
                .initial_turn_op_id
                .as_deref()
                .is_some_and(|op| !op.starts_with("task-turn-"))
    }

    /// An adoption replay can fence its original start before there is any
    /// Workspace or custody. Ordinary dispatch requires a prepared Workspace.
    pub fn is_unbound_restored_adoption_start(&self) -> bool {
        self.intent_kind == TaskIntentKind::Start
            && self.dispatch_state == TaskDispatchState::Unknown
            && self.external_adoption.is_some()
            && self.workspace.is_none()
            && self.process_identity.is_none()
            && self.native_scope.is_none()
            && self.native_ref.is_none()
            && self.initial_turn_op_id.is_none()
            && self.attempt.native_work == NativeWorkEvidence::NotObserved
    }

    pub fn accepts_start_qualification(&self, qualification: &RouteQualificationBinding) -> bool {
        let Some(previous) = &self.qualification_binding else {
            return false;
        };
        if !self.retained_resume {
            return previous == qualification
                && self.qualified_executable.as_ref().is_none_or(|executable| {
                    qualification.target.executable.as_ref() == Some(executable)
                });
        }
        retained_route_matches(previous, qualification)
    }
}

fn retained_route_matches(
    previous: &RouteQualificationBinding,
    current: &RouteQualificationBinding,
) -> bool {
    let mut target = current.target.clone();
    target.executable.clone_from(&previous.target.executable);
    target == previous.target
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TaskLaunchRefusal {
    Provider(core::ProviderRestrictionKind),
    LocalRoute(core::TaskRouteWait),
    AdoptionProject,
    RestoredAdoption,
    Other,
}

pub const TASK_ADOPTION_PROJECT_DRIFT: &str = "task.adoption.project_drift";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TaskIntentWork {
    Dispatch,
    WorkspaceBase,
    Readback,
    RecoverStart,
    ExpireClaim,
}

pub(super) fn task_workspace_owner_wait(retry_at_ms: Option<i64>) -> core::api::OwnerWait {
    core::api::OwnerWait {
        reason: "task_workspace_base_unavailable".into(),
        next_step: "Swarm will retry the approved origin/main fetch before reserving a Workspace."
            .into(),
        next_at_ms: retry_at_ms,
        owner_action: Some(
            "Check the Project's approved origin endpoint and its availability.".into(),
        ),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimInput {
    pub task_id: String,
    pub expected_rev: i64,
    /// Fresh scheduler operation ULID; never reuse a retained refusal ID.
    pub op_id: String,
    pub attempt_id: String,
    pub route_binding: Option<AcceptedRouteBinding>,
    pub qualification_binding: Option<RouteQualificationBinding>,
    pub external_blockers: Vec<ClaimBlocker>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimOutcome {
    pub task: TaskMutationResponse,
    pub attempt: Option<TaskAttempt>,
    pub claim_blocker: Option<ClaimBlocker>,
    #[serde(default)]
    pub claim_blockers: Vec<ClaimBlocker>,
    /// Current persisted blocker transition; stays stable for repeated equal blockers.
    pub blocker_transition: Option<TaskClaimBlockerTransition>,
    /// Present only when this claim changed the blocker and created a new notice.
    pub new_blocker_notice: Option<TaskClaimBlockerTransition>,
    pub facts: Vec<TaskExecutionFact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gate_authority: Option<admission_gate::ClaimAuthority>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimCandidate {
    pub task_id: String,
    pub project_id: String,
    pub rev: i64,
}

pub(super) struct TaskStateWait {
    pub reason: String,
    pub delivery_id: Option<String>,
    pub since_ms: i64,
    pub hold_due_ms: Option<i64>,
    pub hold_probe_active: bool,
}

pub(super) struct TaskOwnerWaitRow {
    pub task_id: String,
    pub project_id: String,
    pub rev: i64,
    pub status: TaskStatus,
    pub claim_reason: Option<ClaimBlockerReason>,
    pub blocking_ids: Vec<String>,
    pub retry_at_ms: Option<i64>,
    pub detail: Option<String>,
    pub transition_key: Option<String>,
    pub changed_at_ms: i64,
    pub next_step: String,
    pub owner_action: Option<String>,
    pub attempt_id: Option<String>,
    pub r#gen: Option<i64>,
    pub intent_id: Option<String>,
    pub intent_kind: Option<TaskIntentKind>,
    pub dispatch_state: Option<TaskDispatchState>,
    pub state_wait: Option<TaskStateWait>,
    pub cloud_orphan_delivery_id: Option<String>,
    pub cloud_orphan_admitted_at_ms: Option<i64>,
}

// Runtime intents already retain their operation reason. Keep retry metadata
// alongside it so the original digest and once-per-intent notice survive boot.
#[derive(Default, Serialize, Deserialize)]
struct TaskIntentReason {
    reason: Option<String>,
    wait: Option<TaskIntentWait>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    revision_input: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovery_exit: Option<TaskStopProof>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    corrections: Vec<corrections::CorrectionDelivery>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    unsent_turns: std::collections::BTreeMap<String, InitialTurnProof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_turn: Option<RetryInitialTurn>,
}

#[derive(Serialize, Deserialize)]
struct InitialTurnProof {
    runtime_id: Option<String>,
    digest: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct RetryInitialTurn {
    dispatch_id: String,
    proof: InitialTurnProof,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    applied: bool,
}

fn task_intent_reason_on(conn: &Connection, op_id: &str) -> Result<TaskIntentReason> {
    TaskIntentReason::read(db!(conn.query_row(
        "SELECT reason FROM task_runtime_intents WHERE op_id=?1",
        [op_id],
        |row| row.get(0),
    )))
}

fn matches_revision_turn_dispatch(
    conn: &Connection,
    scope: &CommandScope,
    logical_id: &str,
    dispatch_id: &str,
) -> Result<bool> {
    let reason = task_intent_reason_on(conn, &scope.op_id)?;
    Ok(reason
        .retry_turn
        .as_ref()
        .map_or(logical_id, |retry| &retry.dispatch_id)
        == dispatch_id)
}

fn initial_turn_proof_on(
    conn: &Connection,
    input: &core::TaskAttemptInitialSendParams,
) -> Result<InitialTurnProof> {
    let value = serde_json::to_value(input)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task input could not be encoded"))?;
    let digest = core::canonical_json_sha256(&value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Task input digest could not be computed",
        )
    })?;
    Ok(InitialTurnProof {
        runtime_id: task_source_runtime_on(conn, &input.scope)?.map(|runtime| runtime.op_id),
        digest,
    })
}

#[derive(Serialize, Deserialize)]
struct TaskIntentWait {
    detail: String,
    failures: u32,
    retry_at_ms: i64,
    #[serde(default)]
    recover_start: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    workspace_base: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    infra_probe_failures: Option<u32>,
    #[serde(default)]
    expire_at_ms: Option<i64>,
}

impl TaskIntentReason {
    fn read(raw: Option<String>) -> Result<Self> {
        match raw {
            Some(raw) if raw.starts_with('{') => serde_json::from_str(&raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task intent wait is invalid",
                )
            }),
            reason => Ok(Self {
                reason,
                ..Self::default()
            }),
        }
    }
}

fn write_task_intent_reason_tx(
    tx: &Transaction<'_>,
    op: &str,
    reason: &TaskIntentReason,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_runtime_intents SET reason=?2 WHERE op_id=?1",
        params![op, encode_json(reason)?]
    ));
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskWorkspaceCustodyRow {
    pub scope: CommandScope,
    pub project_id: String,
    pub attempt_status: AttemptStatus,
    pub custody: TaskWorkspaceCustody,
    pub process_identity: Option<ProcessIdentity>,
}

/// Read one committed wait per Task, keyset ordered by Task id.
pub(super) fn owner_inbox_task_waits(
    conn: &Connection,
    after: Option<&str>,
    task_id: Option<&str>,
    limit: usize,
) -> Result<Vec<TaskOwnerWaitRow>> {
    if !(1..=MAX_PAGE_ENTRIES).contains(&limit) {
        return Err(Error::invalid_field("limit", "Task inbox page size"));
    }
    let filter = if task_id.is_some() {
        "t.id=?2"
    } else {
        "t.id>COALESCE(?1,'')"
    };
    let sql = format!("SELECT t.id,t.project_id,t.rev,t.status,
          CASE WHEN t.status='ready' AND json_extract(receipt.receipt,'$.task.rev')=t.rev
            AND json_extract(receipt.receipt,'$.task.status')='ready' THEN receipt.receipt END,
          a.attempt_id,a.gen,i.op_id,i.kind,i.state,
          COALESCE(i.updated_at,t.updated_at),i.reason,
          CASE WHEN json_extract(manager.text,'$.reason')='gate:manager_claim' THEN 'gate:manager_claim'
            WHEN t.status='held' AND t.held_reason='provider' AND t.provider_wait_scope='cyber_policy'
              THEN COALESCE(json_extract(m.text,'$.reason'),'cyber_policy_route')
            WHEN t.status='held' THEN COALESCE(t.held_reason,'provider')
            WHEN t.status='running' AND h.task_probe_op IS NOT NULL THEN 'provider'
            WHEN t.status='queued'
              OR (t.status IN ('review','integrating','checking') AND m.delivery_id IS NOT NULL)
              THEN t.status END,
          COALESCE(manager.delivery_id,m.delivery_id),
          COALESCE(manager.admitted_at,m.admitted_at,t.updated_at),
          COALESCE(h.next_probe_at,h.retry_after),h.task_probe_op IS NOT NULL,
          cloud_orphan.delivery_id,cloud_orphan.admitted_at
        FROM tasks t
        LEFT JOIN messages m ON m.thread='task:' || t.id
          AND m.recipient=0 AND m.owner_wait_closed_at IS NULL
        LEFT JOIN messages manager ON manager.thread='task-manager:' || t.id
          AND manager.recipient=0 AND manager.owner_wait_closed_at IS NULL
          AND t.status='held' AND t.held_reason='children'
          AND (json_extract(t.counters,'$.aux_restarts')>=3
            OR (t.plan_ready=0 AND json_extract(manager.text,'$.reason')='gate:manager_claim'
                AND {TASK_MANAGER_CLAIM_OWNER}))
        LEFT JOIN provider_holds h ON h.scope=t.provider_wait_scope
        LEFT JOIN task_admissions receipt ON t.status='ready' AND receipt.id=(
          SELECT a2.id FROM task_admissions a2 WHERE a2.task_id=t.id AND a2.method='task.claim'
          ORDER BY a2.created_at DESC,a2.id DESC LIMIT 1)
        LEFT JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
        LEFT JOIN messages cloud_orphan ON cloud_orphan.recipient=0
          AND cloud_orphan.thread='task-cloud:' || t.id
          AND cloud_orphan.owner_wait_closed_at IS NULL
          AND CASE WHEN json_valid(cloud_orphan.text)
              THEN json_extract(cloud_orphan.text,'$.reason') END='cloud_orphaned'
          AND EXISTS (
            SELECT 1 FROM task_remote_runtimes rr
            WHERE rr.swarm_task_id=t.id AND rr.gen=t.gen AND rr.attempt_id=a.attempt_id
              AND rr.orphan=1 AND rr.terminal_id IS NULL
          )
        LEFT JOIN task_runtime_intents i ON i.op_id=(
          SELECT ri.op_id FROM task_runtime_intents ri
          WHERE ri.task_id=t.id AND ri.gen=t.gen AND ri.attempt_id=a.attempt_id AND (
            (ri.state='unknown' AND NOT (
              ri.kind='stop' AND a.status='stopped'
              AND EXISTS (
                SELECT 1 FROM task_remote_runtimes rr
                WHERE rr.swarm_task_id=ri.task_id AND rr.gen=ri.gen
                  AND rr.attempt_id=ri.attempt_id
                  AND rr.task_id IS NOT NULL AND rr.session_id IS NOT NULL
                  AND rr.terminal_id IS NOT NULL
                  AND rr.state_class IN ('terminal_ok','terminal_fail','terminal_cancel')
              )
            ))
            OR (CASE WHEN json_valid(ri.reason)
                    THEN json_extract(ri.reason,'$.wait.retry_at_ms') END > ri.updated_at
                AND (ri.state IN ('planned','sending')
                     OR (ri.kind='revision_changed' AND ri.state='applied' AND ri.rev=t.rev)
                     OR (ri.kind='start' AND ri.state='applied' AND CASE WHEN json_valid(ri.reason)
                         THEN json_extract(ri.reason,'$.wait.recover_start') END = 1)
                     ))
          )
          ORDER BY ri.updated_at DESC,ri.op_id LIMIT 1)
        WHERE {filter}
          AND (i.op_id IS NOT NULL OR cloud_orphan.delivery_id IS NOT NULL OR t.status='held'
               OR (t.status='running' AND h.task_probe_op IS NOT NULL)
               OR t.status='queued'
               OR (t.status IN ('review','integrating','checking') AND m.delivery_id IS NOT NULL) OR
               (t.status='ready' AND json_extract(receipt.receipt,'$.task.rev')=t.rev
                AND json_extract(receipt.receipt,'$.task.status')='ready'
                AND json_extract(receipt.receipt,'$.claim_blocker.reason') IS NOT NULL))
        ORDER BY t.id LIMIT ?3");
    let mut statement = conn.prepare_cached(&sql).map_err(sql_error!())?;
    let rows = statement
        .query_map(params![after, task_id, limit as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                read_task_enum::<TaskStatus>(row, 3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<i64>>(6)?,
                row.get::<_, Option<String>>(7)?,
                row.get::<_, Option<String>>(8)?,
                row.get::<_, Option<String>>(9)?,
                row.get::<_, i64>(10)?,
                row.get::<_, Option<String>>(11)?,
                row.get::<_, Option<String>>(12)?
                    .map(|reason| {
                        Ok::<_, rusqlite::Error>(TaskStateWait {
                            reason,
                            delivery_id: row.get(13)?,
                            since_ms: row.get(14)?,
                            hold_due_ms: row.get(15)?,
                            hold_probe_active: row.get(16)?,
                        })
                    })
                    .transpose()?,
                row.get::<_, Option<String>>(17)?,
                row.get::<_, Option<i64>>(18)?,
            ))
        })
        .map_err(sql_error!())?;
    let rows = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    rows.into_iter()
        .map(
            |(
                task_id,
                project_id,
                rev,
                status,
                receipt,
                attempt_id,
                generation,
                intent_id,
                intent_kind,
                dispatch_state,
                changed_at_ms,
                intent_reason,
                state_wait,
                cloud_orphan_delivery_id,
                cloud_orphan_admitted_at_ms,
            )| {
                let outcome = receipt
                    .as_deref()
                    .map(decode_legacy_task_claim_outcome)
                    .transpose()
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "stored Task claim receipt is invalid",
                        )
                    })?;
                let blocker = outcome
                    .as_ref()
                    .and_then(|value| value.claim_blocker.clone());
                let transition = outcome
                    .as_ref()
                    .and_then(|value| value.blocker_transition.clone());
                let wait = TaskIntentReason::read(intent_reason)?.wait;
                let unresolved_custody = dispatch_state.as_deref() == Some("unknown");
                let waiting_on_runtime = intent_id.is_some();
                Ok(TaskOwnerWaitRow {
                    task_id,
                    project_id,
                    rev,
                    status,
                    claim_reason: blocker.as_ref().map(|value| value.reason),
                    blocking_ids: blocker
                        .as_ref()
                        .map_or_else(Vec::new, |value| value.blocking_ids.clone()),
                    retry_at_ms: wait.as_ref().map(|wait| wait.retry_at_ms)
                        .or_else(|| blocker.as_ref().and_then(|value| value.retry_at_ms)),
                    detail: wait.map(|wait| wait.detail)
                        .or_else(|| blocker.as_ref().and_then(|value| value.detail.clone())),
                    transition_key: transition
                        .as_ref()
                        .map(|value| value.transition_key.clone())
                        .or(intent_id.clone()),
                    changed_at_ms: transition
                        .as_ref()
                        .map_or(changed_at_ms, |value| value.changed_at_ms),
                    next_step: if unresolved_custody {
                        "Swarm will recheck the original Runtime and exact turn, including retained native history when available. The Workspace and account slot stay reserved until custody closes."
                            .to_owned()
                    } else if waiting_on_runtime {
                        "Swarm will recheck the blocked operation after its retry delay.".to_owned()
                    } else {
                        transition
                            .as_ref()
                            .map_or_else(String::new, |value| value.next_step.clone())
                    },
                    owner_action: if waiting_on_runtime {
                        None
                    } else {
                        transition.and_then(|value| value.owner_action)
                    },
                    attempt_id,
                    r#gen: generation,
                    intent_id,
                    intent_kind: intent_kind
                        .as_deref()
                        .map(read_task_enum_value)
                        .transpose()
                        .map_err(sql_error!())?,
                    dispatch_state: dispatch_state
                        .as_deref()
                        .map(read_task_enum_value)
                        .transpose()
                        .map_err(sql_error!())?,
                    state_wait,
                    cloud_orphan_delivery_id,
                    cloud_orphan_admitted_at_ms,
                })
            },
        )
        .collect()
}

pub(crate) fn load_task_execution_state_on(
    conn: &Connection,
    task_id: &str,
) -> Result<TaskExecutionState> {
    type StoredTaskState = (String, i64, i64, String, Option<String>, Option<String>);
    let row: Option<StoredTaskState> = conn
        .query_row(
            "SELECT status,rev,gen,counters,held_reason,current_attempt_id
             FROM tasks WHERE id=?1",
            [task_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((status, rev, generation, counters, held_reason, attempt_id)) = row else {
        return Err(Error::new(ErrorCode::NotFound, "Task not found"));
    };
    let counters: Value = serde_json::from_str(&counters).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored Task counters are invalid",
        )
    })?;
    let launch_failures = counters
        .get("launch_failures")
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "stored Task launch failure counter is invalid",
            )
        })?;
    let current_attempt = attempt_id.map(|attempt_id| {
        conn.query_row(
            "SELECT gen,authorized_rev,role,n,status,budget_charge,native_work,deadline_ms,route_binding_json,independence
             FROM task_attempts WHERE task_id=?1 AND attempt_id=?2",
            params![task_id,attempt_id],
            |row| Ok((row.get::<_,i64>(0)?,row.get::<_,i64>(1)?,row.get::<_,String>(2)?,row.get::<_,i64>(3)?,
                row.get::<_,String>(4)?,row.get::<_,String>(5)?,row.get::<_,String>(6)?,row.get::<_,i64>(7)?,row.get::<_,String>(8)?,row.get::<_,Option<String>>(9)?)),
        ).optional().map_err(sql_error!())?.map(|(attempt_gen,authorized_rev,role,n,status,_charge,native_work,deadline_ms,route,independence)| {
            Ok(TaskAttempt { id:attempt_id, task:task_id.to_owned(), r#gen:attempt_gen, authorized_rev,
                role:read_task_enum_value(&role).map_err(sql_error!())?, n,
                status:read_task_enum_value(&status).map_err(sql_error!())?,
                native_work:read_task_enum_value(&native_work).map_err(sql_error!())?, deadline_ms,
                independence:independence.as_deref().map(read_task_enum_value).transpose().map_err(sql_error!())?,
                route_binding:serde_json::from_str(&route).map_err(|_| Error::new(ErrorCode::SourceIntegrity,
                    "stored Task route binding is invalid"))? })
        }).transpose()
    }).transpose()?.flatten();
    Ok(TaskExecutionState {
        task_id: task_id.to_owned(),
        status: read_task_enum_value(&status).map_err(sql_error!())?,
        rev,
        r#gen: generation,
        launch_failures,
        launch_infra_trial: infra::launch_trial(&counters, rev)?,
        false_done: counters
            .get("false_done")
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "stored Task false_done counter is invalid",
                )
            })?,
        held_reason,
        current_attempt,
        pending_cancel: false,
    })
}

// Cancellation revokes sends that have not started, including on replay of a
// stored child plan. Stop and readback still own custody.
fn supersede_cancelled_task_dispatches_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_runtime_intents SET state='superseded',updated_at=?2
         WHERE task_id=?1 AND state='planned' AND kind IN ('start','revision_changed')
           AND EXISTS (SELECT 1 FROM tasks WHERE id=?1 AND status='cancelled')",
        params![task, now],
    ));
    Ok(())
}

pub(crate) fn persist_task_execution_transition_tx(
    tx: &Transaction<'_>,
    transition: &eliot_core::TaskExecutionTransition,
    qualification: Option<&RouteQualificationBinding>,
    now: i64,
) -> Result<Vec<Event>> {
    infra::observe_local_transition_tx(tx, transition, now)?;
    let manager_failed = record_manager_exit_tx(tx, transition, now)?;
    super::tasks::apply_task_execution_state_tx(tx, &transition.state, now)?;
    if transition.state.status == TaskStatus::Cancelled {
        supersede_cancelled_task_dispatches_tx(tx, &transition.state.task_id, now)?;
    }
    corrections::supersede_revoked_corrections_tx(tx, &transition.state.task_id)?;
    if transition
        .state
        .current_attempt
        .as_ref()
        .is_none_or(|attempt| attempt.status != AttemptStatus::Starting)
    {
        super::coordination::sync_owner_wait_tx(
            tx,
            &format!("task-workspace:{}", transition.state.task_id),
            None,
            now,
        )?;
    }
    if let Some(attempt) = &transition.state.current_attempt {
        // A replacement planned Start reuses this Attempt. Its original route
        // and deadline stay here, and its prepared checkout stays in custody.
        let route_binding = encode_json(&attempt.route_binding)?;
        db!(tx.execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,budget_charge,
                 native_work,deadline_ms,route_binding_json,created_at,updated_at,independence)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?12,?13)
             ON CONFLICT(task_id,gen,attempt_id) DO UPDATE SET status=excluded.status,
                 budget_charge=excluded.budget_charge,native_work=excluded.native_work,updated_at=excluded.updated_at",
            params![attempt.task,attempt.r#gen,attempt.id,attempt.authorized_rev,enum_text(attempt.role)?,attempt.n,
                enum_text(attempt.status)?,"released",enum_text(attempt.native_work)?,
                attempt.deadline_ms,route_binding,now,attempt.independence.map(enum_text).transpose()?],
        ));
        let custody_namespace: String = db!(tx.query_row(
            "SELECT namespace FROM custody_binding WHERE singleton=1",
            [],
            |row| row.get(0)
        ));
        db!(tx.execute(
            "INSERT OR IGNORE INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,updated_at)
             VALUES (?1,?2,?3,?4,?5)",
            params![attempt.task,attempt.r#gen,attempt.id,custody_namespace,now],
        ));
        if let Some(binding) = qualification {
            db!(tx.execute(
                "UPDATE task_attempt_custody SET qualification_binding_json=?4,updated_at=?5
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                   AND (qualification_binding_json IS NULL OR qualification_binding_json=?4)",
                params![
                    attempt.task,
                    attempt.r#gen,
                    attempt.id,
                    encode_json(binding)?,
                    now
                ],
            ));
        }
    }
    for intent in &transition.intents {
        let (scope, kind, reason) = match intent {
            TaskExecutionIntent::Start { scope } => (scope, TaskIntentKind::Start, None),
            TaskExecutionIntent::Continue { scope, text } => {
                (scope, TaskIntentKind::Start, Some(text.as_str()))
            }
            TaskExecutionIntent::RevisionChanged { scope } => {
                (scope, TaskIntentKind::RevisionChanged, None)
            }
            TaskExecutionIntent::Stop { scope, reason } => {
                (scope, TaskIntentKind::Stop, Some(reason.as_str()))
            }
            TaskExecutionIntent::Readback { scope } => {
                db!(tx.execute(
                    "UPDATE task_runtime_intents SET state='unknown',updated_at=?2
                     WHERE op_id=?1 AND task_id=?3 AND rev=?4 AND gen=?5 AND attempt_id=?6
                       AND kind='start' AND state='sending'",
                    params![
                        scope.op_id,
                        now,
                        scope.task,
                        scope.rev,
                        scope.r#gen,
                        scope.attempt_id
                    ],
                ));
                continue;
            }
        };
        let attempt =
            transition.state.current_attempt.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "Task intent has no Attempt")
            })?;
        scope.validate_for(attempt)?;
        if matches!(intent, TaskExecutionIntent::Continue { .. })
            && attempt.status == AttemptStatus::Starting
        {
            reset_task_resume_custody_tx(tx, scope, now)?;
        }
        insert_task_intent_tx(tx, scope, kind, reason, now)?;
    }
    let mut events: Vec<Event> = transition
        .facts
        .iter()
        .map(|fact| {
            let kind = match fact {
                TaskExecutionFact::Claimed { .. } => "task.claimed",
                TaskExecutionFact::ClaimRefused { .. } => "task.claim_blocked",
                TaskExecutionFact::LaunchApplied { .. } => "task.launch_applied",
                TaskExecutionFact::Resumed { .. } => "task.resumed",
                TaskExecutionFact::ProviderHeld { .. } => "task.provider_hold",
                TaskExecutionFact::ProviderContinued { trial: true, .. } => "task.provider_probe",
                TaskExecutionFact::ProviderContinued { trial: false, .. } => "task.hold_lifted",
                TaskExecutionFact::RetainedRouteBlocked { .. } => "task.route_wait",
                TaskExecutionFact::RetainedRouteContinued { .. } => "task.hold_lifted",
                TaskExecutionFact::LaunchFailed { .. } => "task.launch_failed",
                TaskExecutionFact::Cancelled { .. } => "task.cancelled",
                TaskExecutionFact::StopConfirmed { .. } => "task.stop_confirmed",
                TaskExecutionFact::StopUnknown { .. } => "task.stop_unknown",
            };
            insert_daemon_event(tx, now, kind, "task", None, None, json!(fact))
        })
        .collect::<Result<_>>()?;
    events.extend(manager_failed);
    Ok(events)
}

fn record_manager_exit_tx(
    tx: &Transaction<'_>,
    transition: &eliot_core::TaskExecutionTransition,
    now: i64,
) -> Result<Option<Event>> {
    let state = &transition.state;
    let Some(attempt) = state.current_attempt.as_ref().filter(|attempt| {
        attempt.role == AttemptRole::Manager
            && attempt
                .role
                .matches_task(state.status, state.held_reason.as_deref())
            && (attempt.status == AttemptStatus::Stopped
                || (attempt.status == AttemptStatus::Lost
                    && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent))
    }) else {
        return Ok(None);
    };
    if provider_holds::task_route_hold_on(tx, &attempt.route_binding, None)?.is_some() {
        return Ok(None);
    }
    let restarts = super::tasks::record_task_manager_failure_tx(tx, &state.task_id, &attempt.id)?;
    if restarts == Some(3) {
        let next_at = infra::schedule_local_retry_tx(
            tx,
            &state.task_id,
            state.rev,
            super::tasks::InfraRetryKind::Children,
            now,
        )?;
        let wait = core::api::OwnerWait {
            reason: "The manager ended three times without submitting a plan".into(),
            next_step: "Swarm will recheck manager admission after the retry interval.".into(),
            next_at_ms: Some(next_at),
            owner_action: Some(super::tasks::infra_fixed_owner_action(
                &state.task_id,
                state.rev,
            )),
        };
        super::coordination::sync_owner_wait_tx(
            tx,
            &format!("task-manager:{}", state.task_id),
            Some(&wait),
            now,
        )?;
    }
    restarts
        .map(|restarts| {
            insert_daemon_event(
                tx,
                now,
                "task.manager_failed",
                "task",
                None,
                None,
                json!({"task_id":state.task_id,"attempt_id":attempt.id,"aux_restarts":restarts}),
            )
        })
        .transpose()
}

pub(super) fn task_check_continuation_on(
    _conn: &Connection,
    _task: &str,
    op_id: String,
    text: String,
) -> Result<core::TaskCheckContinuation> {
    Ok(core::TaskCheckContinuation { op_id, text })
}

pub(super) fn persist_task_result_transition_tx(
    tx: &Transaction<'_>,
    transition: &core::TaskExecutionTransition,
    now: i64,
) -> Result<Vec<Event>> {
    let events = persist_task_execution_transition_tx(tx, transition, None, now)?;
    Ok(events)
}

fn reset_task_resume_custody_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_attempt_custody SET process_identity_json=NULL,stop_proof_json=NULL,
             turn_id=NULL,turn_start_state=NULL,turn_start_op_id=NULL,updated_at=?4
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND stop_proof_json IS NOT NULL
           AND native_scope IS NOT NULL AND native_ref IS NOT NULL",
        params![scope.task, scope.r#gen, scope.attempt_id, now],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "Task continuation requires proven park and a native session",
        ));
    }
    Ok(())
}

fn insert_task_intent_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    kind: TaskIntentKind,
    reason: Option<&str>,
    now: i64,
) -> Result<()> {
    scope.validate()?;
    let kind = enum_text(kind)?;
    let scope_json = encode_json(scope)?;
    let existing: Option<(String, String, Option<String>)> = db!(tx
        .query_row(
            "SELECT scope_json,kind,reason FROM task_runtime_intents WHERE op_id=?1",
            [&scope.op_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    if let Some((retained, retained_kind, retained_reason)) = existing {
        if retained != scope_json || retained_kind != kind || retained_reason.as_deref() != reason {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Task runtime operation ID is already bound",
            ));
        }
    } else {
        db!(tx.execute(
            "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,reason,state,scope_json,created_at,updated_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,'planned',?8,?9,?9)",
            params![scope.op_id,scope.task,scope.rev,scope.r#gen,scope.attempt_id,kind,reason,scope_json,now],
        ));
    }
    Ok(())
}

fn edit_task_execution_tx(
    tx: &Transaction<'_>,
    request: &TaskEditRequest,
    definition: &TaskDefinition,
    unmet_dependency: Option<String>,
) -> Result<core::TaskExecutionTransition> {
    let task_id = &request.task_id;
    let state = load_task_execution_state_on(tx, task_id)?;
    let active = matches!(state.status, TaskStatus::Claimed | TaskStatus::Running);
    let scope_conflict = if active && unmet_dependency.is_none() {
        task_writer_scope_blockers_on(tx, task_id, definition)?
            .into_iter()
            .next()
    } else {
        None
    };
    let runtime = if state.status == TaskStatus::Held {
        let aggregate = definition.mode == TaskMode::Aggregate;
        let legacy_scope_repaired = !aggregate
            && state.held_reason.as_deref() == Some("infra")
            && super::tasks::legacy_task_scope_repaired_on(tx, task_id, &definition.scope)?;
        let resume = if !aggregate && state.held_edit_can_resume(legacy_scope_repaired) {
            task_held_resume_on(
                tx,
                &state,
                definition,
                format!("edit-resume-{}", request.id),
                "The Owner updated the Task. Read the new Task definition before continuing.",
            )?
            .map(Box::new)
        } else {
            None
        };
        Some(TaskEditRuntime::Held {
            aggregate,
            legacy_scope_repaired,
            resume,
            stop_op_id: format!("edit-stop-{}", request.id),
        })
    } else if active && unmet_dependency.is_none() && scope_conflict.is_none() {
        state
            .current_attempt
            .as_ref()
            .map(|attempt| {
                let latest: Option<String> = db!(tx
                    .query_row(
                        "SELECT state FROM task_runtime_intents
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
                 ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT 1",
                        params![task_id, attempt.r#gen, attempt.id],
                        |row| row.get(0),
                    )
                    .optional());
                let op_id = || Ulid::generate().to_string();
                Ok::<_, Error>(match (attempt.status, latest.as_deref()) {
                    (AttemptStatus::Starting, Some("planned")) => {
                        TaskEditRuntime::ReplacePlanned { op_id: op_id() }
                    }
                    (AttemptStatus::Starting | AttemptStatus::Running, Some("applied")) => {
                        TaskEditRuntime::Existing { op_id: op_id() }
                    }
                    _ => TaskEditRuntime::AwaitStart,
                })
            })
            .transpose()?
    } else {
        None
    };
    reduce_task_execution(
        &state,
        &TaskExecutionEvent::Edit {
            expected_rev: request.expected_rev,
            unmet_dependency,
            scope_conflict,
            runtime,
        },
    )
}

fn persist_task_edit_tx(
    tx: &Transaction<'_>,
    edited: &core::TaskExecutionTransition,
    previous_rev: i64,
    superseded_gate: Option<TaskGateView>,
    now: i64,
) -> Result<Vec<Event>> {
    let task_id = &edited.state.task_id;
    if let Some(attempt) = &edited.state.current_attempt
        && attempt.authorized_rev == edited.state.rev
    {
        authorize_edited_attempt_tx(tx, attempt, now)?;
    }
    analysis::supersede_task_analysis_tx(tx, task_id, previous_rev, now)?;
    let mut events = persist_task_execution_transition_tx(tx, edited, None, now)?;
    if edited.state.status == TaskStatus::Claimed
        && let Some(scope) = edited.intents.iter().find_map(|intent| match intent {
            TaskExecutionIntent::Start { scope } => Some(scope.clone()),
            _ => None,
        })
    {
        let (workflow_rev, workflow) = super::tasks::accepted_task_workflow(tx)?;
        if workflow.gate.claim != "owner" {
            return Ok(events);
        }
        let raw: Option<String> = db!(tx
            .query_row(
                "SELECT qualification_binding_json FROM task_attempt_custody
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            )
            .optional());
        let qualification: RouteQualificationBinding = raw
            .as_deref()
            .map(runtime::decode_runtime_json)
            .transpose()?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Retained Attempt qualification is missing",
                )
            })?;
        let summary = super::tasks::task_summary(tx, task_id)?;
        events.extend(admission_gate::open_retained_claim_gate_tx(
            tx,
            &summary,
            scope,
            qualification,
            superseded_gate,
            workflow_rev,
            now,
        )?);
    }
    Ok(events)
}

fn apply_task_edit_tx(
    tx: &Transaction<'_>,
    request: &TaskEditRequest,
    now: i64,
) -> Result<(TaskMutationResponse, Vec<Event>)> {
    let superseded_gate = admission_gate::read_executor_gate_on(tx, &request.task_id)?
        .filter(|gate| gate.retained_start_scope.is_some())
        .map(|gate| gate.view);
    let (receipt, execution) =
        super::tasks::edit_task_definition_tx(tx, request, now, |definition, unmet_dependency| {
            edit_task_execution_tx(tx, request, definition, unmet_dependency)
        })?;
    let events = persist_task_edit_tx(tx, &execution, request.expected_rev, superseded_gate, now)?;
    Ok((receipt, events))
}

fn authorize_edited_attempt_tx(
    tx: &Transaction<'_>,
    attempt: &TaskAttempt,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_attempts SET authorized_rev=?4,updated_at=?5
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND authorized_rev<?4",
        params![
            attempt.task,
            attempt.r#gen,
            attempt.id,
            attempt.authorized_rev,
            now
        ],
    ));
    supersede_unsent_task_commands(tx, attempt, now)
}

pub(super) fn verdict_task_gate_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    if let Some(gate) = super::tasks::review_task_gate_on(conn, task)? {
        return Ok(Some(gate));
    }
    analysis::analysis_task_gate_on(conn, task)
}

pub(super) fn decide_verdict_gate_tx(
    tx: &Transaction<'_>,
    request: &TaskGateDecisionRequest,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<bool> {
    let Some(gate) =
        verdict_task_gate_on(tx, &request.task_id)?.filter(|gate| gate.id == request.gate_id)
    else {
        return Ok(false);
    };
    if gate.rev != request.expected_rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task Gate revision changed",
        ));
    }
    events.extend(match gate.subject {
        TaskGateSubject::AcceptReview { result, verdict_id } => {
            analysis::apply_review_gate_tx(tx, request, &result, verdict_id.as_deref(), now)?
        }
        TaskGateSubject::AnalysisVerdict {
            subject,
            verdict_id,
            analyst_attempt_id,
            ..
        } => analysis::apply_analysis_gate_tx(
            tx,
            request,
            &subject,
            &verdict_id,
            &analyst_attempt_id,
            now,
        )?,
        _ => return Ok(false),
    });
    Ok(true)
}

pub(super) fn decide_dependency_gate_tx(
    tx: &Transaction<'_>,
    request: &TaskGateDecisionRequest,
    fence: Option<&super::tasks::RemoteFence>,
    now: i64,
) -> Result<bool> {
    let Some(gate) = super::tasks::dependency_task_gate_on(tx, &request.task_id)?
        .filter(|gate| gate.id == request.gate_id)
    else {
        return Ok(false);
    };
    if gate.rev != request.expected_rev || task_summary(tx, &gate.task_id)?.rev != gate.rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Dependency Gate revision changed",
        ));
    }
    let TaskGateSubject::Dependency {
        edit_id,
        definition_digest,
        depends,
    } = gate.subject
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid persisted dependency Gate",
        ));
    };
    apply_dependency_gate_tx(
        tx,
        request,
        &edit_id,
        &definition_digest,
        &depends,
        fence,
        now,
    )?;
    Ok(true)
}

fn changes_task_dependencies_on(conn: &Connection, request: &TaskEditRequest) -> Result<bool> {
    let mut current = super::tasks::task_dependencies_on(conn, &request.task_id)?;
    let mut proposed = request.definition.depends.clone();
    current.sort_unstable();
    proposed.sort_unstable();
    Ok(current != proposed)
}

fn dependency_definition_digest(request: &TaskEditRequest) -> Result<String> {
    Ok(core::task_revision_digest(
        encode_json(&request.definition)?.as_bytes(),
    ))
}

fn pending_task_edit_response(task: &core::api::TaskSummary, id: &str) -> TaskMutationResponse {
    TaskMutationResponse {
        id: id.to_owned(),
        task_id: task.task_id.clone(),
        rev: task.rev,
        status: task.status,
        held_reason: task.held_reason.clone(),
        plan_ready: task.plan_ready,
        edit_disposition: Some(core::api::TaskEditDisposition::AcceptedPending),
    }
}

fn validate_deferred_task_edit_on(
    conn: &Transaction<'_>,
    request: &TaskEditRequest,
    task: &core::api::TaskSummary,
) -> Result<()> {
    request.validate()?;
    if task.rev != request.expected_rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task revision changed before edit",
        ));
    }
    if request.definition.mode != task.mode {
        return Err(Error::invalid_field(
            "definition.mode",
            "existing Task mode",
        ));
    }
    if request.definition.project_id != task.project_id {
        return Err(Error::invalid_field(
            "definition.project_id",
            "immutable registered Project ID",
        ));
    }
    super::tasks::check_dependencies(conn, &task.task_id, &request.definition.depends)
}

pub(super) fn apply_dependency_gate_tx(
    tx: &Transaction<'_>,
    decision: &core::api::TaskGateDecisionRequest,
    edit_id: &str,
    digest: &str,
    dependencies: &[String],
    fence: Option<&super::tasks::RemoteFence>,
    now: i64,
) -> Result<()> {
    let task = &decision.task_id;
    let stale = || {
        Error::new(
            ErrorCode::StaleSubject,
            "The pending dependency edit changed",
        )
    };
    let edit = super::tasks::pending_dependency_edit_on(tx, task, edit_id)?.ok_or_else(stale)?;
    if edit.task_id != *task
        || edit.id != edit_id
        || edit.expected_rev != decision.expected_rev
        || edit.definition.depends != dependencies
        || dependency_definition_digest(&edit)? != digest
        || !changes_task_dependencies_on(tx, &edit)?
    {
        return Err(stale());
    }
    let rejecting = decision.reject.is_some();
    if let Some(fence) = fence {
        let payload = serde_json::to_value(&edit).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Pending Task edit could not be encoded",
            )
        })?;
        let verified = fence.verify_tx(
            tx,
            super::tasks::TASK_GATE_DECIDE,
            super::tasks::RemoteScope::Task(&payload),
        )?;
        if rejecting {
            verified.require_no_pending_transfer_tx(tx)?;
        } else {
            verified.require_fresh_tx(tx)?;
        }
    }
    let receipt = if rejecting {
        let summary = task_summary(tx, task)?;
        if summary.rev != edit.expected_rev {
            return Err(stale());
        }
        TaskMutationResponse {
            id: edit.id,
            task_id: summary.task_id,
            rev: summary.rev,
            status: summary.status,
            held_reason: summary.held_reason,
            plan_ready: summary.plan_ready,
            edit_disposition: Some(core::api::TaskEditDisposition::Rejected),
        }
    } else {
        if super::tasks::task_has_open_integration_tx(tx, task)? {
            let summary = task_summary(tx, task)?;
            validate_deferred_task_edit_on(tx, &edit, &summary)?;
            super::tasks::approve_deferred_dependency_edit_tx(tx, task, edit_id, now)?;
            return Ok(());
        }
        let (mut receipt, _gate_events) = apply_task_edit_tx(tx, &edit, now)?;
        receipt.edit_disposition = Some(core::api::TaskEditDisposition::AppliedRevision);
        receipt
    };
    super::tasks::finish_dependency_edit_tx(tx, task, &receipt)?;
    super::tasks::sync_dependency_gate_closed_tx(tx, task, now)
}

pub(super) fn task_held_resume_on(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    definition: &TaskDefinition,
    operation: String,
    text: &str,
) -> Result<Option<(TaskAttempt, core::TaskCheckContinuation)>> {
    if state.current_attempt.as_ref().is_some_and(|attempt| {
        !matches!(
            attempt.status,
            AttemptStatus::Parked | AttemptStatus::Stopped
        ) && !(attempt.status == AttemptStatus::Lost
            && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent)
    }) || !task_writer_scope_blockers_on(tx, &state.task_id, definition)?.is_empty()
    {
        return Ok(None);
    }
    let blocked: bool = db!(tx.query_row(
        "SELECT provider_wait_scope IS NOT NULL OR EXISTS(SELECT 1 FROM json_each(?2) dep
             WHERE NOT EXISTS(SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status='done'))
         FROM tasks WHERE id=?1",
        params![state.task_id, encode_json(&definition.depends)?],
        |row| row.get(0),
    ));
    if blocked {
        return Ok(None);
    }
    let raw: Option<String> = db!(tx.query_row(
        "SELECT i.scope_json FROM task_attempts a
         JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
         JOIN task_runtime_intents i ON i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
         WHERE a.task_id=?1 AND a.gen=?2 AND a.role='executor' AND a.status='parked'
           AND a.native_work='observed' AND c.stop_proof_json IS NOT NULL
           AND c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL AND c.workspace_ready=1
           AND i.kind='start' AND i.state NOT IN ('sending','unknown')
           AND NOT EXISTS(SELECT 1 FROM task_runtime_intents p WHERE p.attempt_id=a.attempt_id
             AND (p.state IN ('sending','unknown') OR (p.kind='stop' AND p.state='planned')))
         ORDER BY a.n DESC,i.created_at DESC LIMIT 1",
        params![state.task_id, state.r#gen],
        |row| row.get(0),
    ).optional());
    let Some(raw) = raw else { return Ok(None) };
    let scope: CommandScope = runtime::decode_runtime_json(&raw)?;
    let Some(runtime) = runtime::load_task_runtime_intent_on(tx, &scope)? else {
        return Ok(None);
    };
    match task_account_blocker_on(tx, &runtime.attempt.route_binding, Some(&scope)) {
        Ok(None) => {}
        Ok(Some(_)) => return Ok(None),
        Err(error) if error.code == ErrorCode::SourceIntegrity => return Ok(None),
        Err(error) => return Err(error),
    }
    let continuation = task_check_continuation_on(tx, &state.task_id, operation, text.to_owned())?;
    Ok(Some((runtime.attempt, continuation)))
}

fn supersede_unsent_task_commands(
    tx: &Transaction<'_>,
    attempt: &TaskAttempt,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_runtime_intents SET state='superseded',updated_at=?5
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND rev<?4
           AND kind IN ('start','revision_changed') AND state='planned'",
        params![
            attempt.task,
            attempt.r#gen,
            attempt.id,
            attempt.authorized_rev,
            now
        ],
    ));
    let owner = core::ExecutionScope::TaskAttempt {
        task_id: attempt.task.clone(),
        r#gen: attempt.r#gen,
        attempt_id: attempt.id.clone(),
    };
    corrections::supersede_stored_corrections_tx(tx, &owner, Some(attempt.authorized_rev))
}

fn supersede_paused_task_commands_tx(
    tx: &Transaction<'_>,
    attempt: &TaskAttempt,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_runtime_intents SET state='superseded',updated_at=?4
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
           AND kind IN ('start','revision_changed') AND state='planned'",
        params![attempt.task, attempt.r#gen, attempt.id, now],
    ));
    let owner = core::ExecutionScope::TaskAttempt {
        task_id: attempt.task.clone(),
        r#gen: attempt.r#gen,
        attempt_id: attempt.id.clone(),
    };
    corrections::supersede_stored_corrections_tx(tx, &owner, None)
}

/// Require a scope to name the currently authorized, live Task Attempt.
///
/// This check intentionally allows both `claimed/starting` and
/// `running/running`: the first turn can be admitted after the start intent
/// was dispatched but before the native launch acknowledgement arrives.  It
/// is used at the event boundary as well as by fact submission, so stale
/// generation/revision input cannot reach a reducer or become a replay.
pub(super) fn require_current_task_scope_on(conn: &Connection, scope: &CommandScope) -> Result<()> {
    scope.validate()?;
    let current = conn
        .query_row(
            "SELECT t.rev=?4 AND a.authorized_rev=?4,t.status,a.status,t.held_reason,a.role
             FROM tasks t
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
                AND a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND t.gen=?2 AND t.current_attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id, scope.rev],
            |row| {
                Ok((
                    row.get::<_, bool>(0)?,
                    read_task_enum(row, 1)?,
                    read_task_enum(row, 2)?,
                    row.get::<_, Option<String>>(3)?,
                    read_task_enum::<AttemptRole>(row, 4)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((current_revision, task_status, attempt_status, held_reason, role)) = current else {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Task command scope no longer names the current Attempt",
        ));
    };
    if !current_revision {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task command scope no longer names the current revision",
        ));
    }
    if !role.matches_task(task_status, held_reason.as_deref())
        || (scope.r#gen == 0 && role == AttemptRole::Executor)
        || !matches!(
            attempt_status,
            AttemptStatus::Starting | AttemptStatus::Running
        )
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Task Attempt is no longer authorized for runtime input",
        ));
    }
    Ok(())
}

fn task_fact_digest(
    scope: &CommandScope,
    method: &str,
    request: &TaskFactRequest,
) -> Result<Vec<u8>> {
    canonical::digest(&json!({ "kind": method, "scope": scope, "request": request }))
}

fn validate_task_credential_digest(digest: &str) -> Result<()> {
    if !core::is_lowercase_hex(digest, 64) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Task Attempt credential digest must be lowercase SHA-256",
        ));
    }
    Ok(())
}

fn task_writer_scope_blockers_on(
    tx: &Transaction<'_>,
    task_id: &str,
    definition: &TaskDefinition,
) -> Result<Vec<String>> {
    let mut statement = tx.prepare_cached(
        "SELECT DISTINCT t.id,p.definition FROM tasks t JOIN task_attempts a ON a.task_id=t.id
         JOIN export_pending p ON p.task_id=t.id AND p.rev=a.authorized_rev
         LEFT JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
         WHERE t.project_id=?1 AND t.id<>?2
           AND (a.status IN ('starting','running','stopping','lost')
                AND NOT (a.native_work='confirmed_absent')
                OR c.workspace_state IN ('reserved','unknown'))
         ORDER BY t.id",
    ).map_err(sql_error!())?;
    let rows = statement
        .query_map(params![definition.project_id, task_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?;
    let mut blockers = Vec::new();
    for row in rows {
        let (other_id, raw) = row.map_err(sql_error!())?;
        let other: TaskDefinition = serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "stored active Task definition is invalid",
            )
        })?;
        if definition.scope.iter().any(|left| {
            other
                .scope
                .iter()
                .any(|right| eliot_core::api::claim_globs_overlap(left, right).unwrap_or(true))
        }) && blockers.last() != Some(&other_id)
        {
            blockers.push(other_id);
        }
    }
    Ok(blockers)
}

pub(crate) fn task_account_blocker_on(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
    command: Option<&CommandScope>,
) -> Result<Option<ClaimBlocker>> {
    let hold = provider_holds::task_route_hold_on(conn, binding, command)?;
    if let Some((scope, retry_at_ms)) = hold {
        return Ok(Some(ClaimBlocker {
            reason: ClaimBlockerReason::Hold,
            blocking_ids: vec![scope],
            retry_at_ms,
            detail: Some("A provider Hold blocks the selected route".into()),
        }));
    }
    task_account_capacity_blocker_on(conn, binding, command)
}

fn task_account_capacity_blocker_on(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
    command: Option<&CommandScope>,
) -> Result<Option<ClaimBlocker>> {
    let routes = definitions::routes(conn)?;
    let account = routes
        .definition
        .as_ref()
        .and_then(|definition| definition.account.get(&binding.account_id))
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task route account is missing"))?;
    let requested = command.map(|scope| CapacityIdentity::TaskAttempt(scope.attempt_id.clone()));
    if let Err(error) = capacity::require_account_room(
        conn,
        &binding.account_id,
        account,
        requested.as_ref(),
        std::iter::empty(),
        false,
        None,
    ) {
        if error.code == ErrorCode::CapacityUnavailable {
            return Ok(Some(ClaimBlocker {
                reason: ClaimBlockerReason::Capacity,
                blocking_ids: vec![binding.account_id.clone()],
                retry_at_ms: None,
                detail: Some("Selected executor account has no available capacity".into()),
            }));
        }
        return Err(error);
    }
    Ok(None)
}

impl Store {
    pub fn task_route_capacity_available(&self, binding: &AcceptedRouteBinding) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(task_account_capacity_blocker_on(&self.connection, binding, None)?.is_none())
    }
}

impl Store {
    pub fn maintain_task_provider_holds(
        &mut self,
        now: i64,
        available: usize,
    ) -> Result<Vec<core::Event>> {
        self.ensure_committed_reads()?;
        let turns = provider_holds::read_task_turn_outcomes(&self.connection)?;
        let waiting: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE status='held' AND held_reason='provider')
                   OR EXISTS(SELECT 1 FROM provider_holds WHERE task_probe_op IS NOT NULL)",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if turns.is_empty() && !waiting {
            return Ok(Vec::new());
        }
        self.task_write(|tx| {
            let policy = provider_holds::task_probe_policy(tx)?;
            let mut events = Vec::new();
            for (seq, turn) in &turns {
                if provider_holds::task_turn_start_receipt_pending(tx, turn)? {
                    break;
                }
                let change =
                    provider_holds::apply_task_turn_outcome_tx(tx, *seq, turn, &policy, now)?;
                events.extend(change.events);
                match change.value {
                    Some(provider_holds::TaskProviderTransition::Held { scope, attempts }) => {
                        for attempt in attempts {
                            events.extend(enter_task_provider_hold_tx(tx, &attempt, &scope, now)?);
                        }
                    }
                    Some(provider_holds::TaskProviderTransition::CyberRefused {
                        scope,
                        auxiliary_route,
                    }) => {
                        events.extend(enter_task_cyber_policy_tx(
                            tx, &scope, turn, *seq, auxiliary_route.as_deref(), now,
                        )?);
                    }
                    Some(provider_holds::TaskProviderTransition::AuxHeld { scope }) => {
                        let state = load_task_execution_state_on(tx, &scope.task)?;
                        let stop_op_id = format!("provider-stop-{}", scope.op_id);
                        let transition = reduce_task_execution(
                            &state,
                            &TaskExecutionEvent::Recover {
                                scope: scope.clone(),
                                now_ms: now,
                                evidence: eliot_core::RecoveryEvidence::Found,
                                stop_op_id,
                            },
                        )?;
                        events.extend(persist_task_execution_transition_tx(
                            tx,
                            &transition,
                            None,
                            now,
                        )?);
                    }
                    Some(provider_holds::TaskProviderTransition::ProbeSucceeded) => {
                        let state = load_task_execution_state_on(tx, &turn.scope.task)?;
                        if state.status == TaskStatus::Running
                            && state
                                .current_attempt
                                .as_ref()
                                .is_some_and(|attempt| turn.scope.validate_for(attempt).is_ok())
                        {
                            super::tasks::set_provider_wait_tx(tx, &turn.scope.task, None)?;
                            super::tasks::sync_task_wait_tx(tx, &turn.scope.task, None, now)?;
                            events.push(insert_daemon_event(
                                tx,
                                now,
                                "task.hold_lifted",
                                "task",
                                None,
                                None,
                                json!({"scope":turn.scope}),
                            )?);
                        }
                    }
                    None => {}
                }
                events.extend(detector::settle_missing_submission_tx(tx, *seq, turn, now)?);
                provider_holds::record_task_provider_cursor_tx(tx, *seq)?;
            }
            provider_holds::refresh_unknown_task_probes_tx(tx)?;
            let tasks = {
                let mut stmt = tx
                    .prepare_cached(
                        "SELECT t.id,h.scope,CASE WHEN h.scope IS NULL THEN a.route_binding_json END,
                            CASE WHEN h.scope IS NULL THEN (
                              SELECT probe.scope FROM provider_holds probe
                              JOIN task_runtime_intents i ON i.op_id=probe.task_probe_op
                              WHERE i.task_id=t.id AND i.gen=t.gen AND i.attempt_id=a.attempt_id
                              ORDER BY probe.scope LIMIT 1) END
                     FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                        AND a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev AND a.role='executor'
                     LEFT JOIN provider_holds h ON h.scope=t.provider_wait_scope
                     WHERE t.status='held' AND t.held_reason='provider'
                       AND a.status='parked' AND t.provider_wait_scope IS NOT ?3
                       AND (h.scope IS NULL OR (h.task_only=1
                         AND h.next_probe_at<=?1 AND h.task_probe_op IS NULL
                         AND h.state='held' AND h.probe_outcome_unknown=0))
                     ORDER BY h.next_probe_at,t.updated_at,t.id LIMIT ?2",
                    )
                    .map_err(sql_error!())?;
                stmt.query_map(
                    params![now, crate::PROVIDER_PROBE_BATCH_LIMIT as i64, CYBER_POLICY_WAIT],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?,
                              row.get::<_, Option<String>>(2)?, row.get::<_, Option<String>>(3)?)),
                )
                .map_err(sql_error!())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?
            };
            let mut selected = std::collections::HashSet::new();
            for (task, hold, unlinked_route, pending_probe) in tasks {
                if let Some(raw) = unlinked_route {
                    let active_hold = match pending_probe {
                        Some(scope) => Some(scope),
                        None => provider_holds::task_route_hold_on(
                            tx, &runtime::decode_runtime_json(&raw)?, None,
                        )?.map(|(scope, _)| scope),
                    };
                    if let Some(scope) = active_hold {
                        super::tasks::set_provider_wait_tx(tx, &task, Some(&scope))?;
                        events.push(insert_daemon_event(tx, now, "task.provider_wait_relinked", "task", None, None,
                            json!({"task_id":task,"hold_scope":scope}))?);
                        continue;
                    }
                }
                if available == 0 || hold
                    .as_ref()
                    .is_some_and(|scope| selected.contains(scope) || selected.len() >= available)
                {
                    continue;
                }
                let changed = continue_task_provider_tx(tx, &task, hold.as_deref(), now)?;
                if !changed.is_empty()
                    && let Some(scope) = hold
                {
                    selected.insert(scope);
                }
                events.extend(changed);
            }
            Ok(events)
        })
    }
}

impl Store {
    /// Hold the retained route after the attached adapter proved the input was
    /// refused before dispatch. There is no native turn to settle.
    pub fn hold_task_provider_auth(
        &mut self,
        scope: &CommandScope,
        now: i64,
    ) -> Result<Vec<Event>> {
        if self.task_runtime_intent(scope)?.is_some_and(|intent| {
            intent.intent_kind == TaskIntentKind::Start
                && intent.dispatch_state == TaskDispatchState::Sending
                && intent.attempt.status == AttemptStatus::Starting
        }) {
            return self
                .settle_task_launch_refused(
                    scope,
                    TaskLaunchRefusal::Provider(core::ProviderRestrictionKind::Auth),
                    None,
                    NativeWorkEvidence::Unknown,
                    &Ulid::generate().to_string(),
                    now,
                )
                .map(|change| change.events);
        }
        self.task_write(|tx| hold_running_task_provider_auth_tx(tx, scope, now))
    }
}

fn hold_running_task_provider_auth_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = state.current_attempt.as_ref().filter(|attempt| {
        state.status == TaskStatus::Running
            && scope.validate_for(attempt).is_ok()
            && attempt.status == AttemptStatus::Running
    }) else {
        return Ok(Vec::new());
    };
    let hold = provider_holds::record_task_launch_hold_tx(
        tx,
        &attempt.route_binding,
        core::ProviderRestrictionKind::Auth,
        now,
    )?;
    let mut events = hold.events;
    events.extend(enter_task_provider_hold_tx(tx, scope, &hold.value, now)?);
    Ok(events)
}

pub(super) fn enter_task_provider_hold_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    blocker: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    if state.status != TaskStatus::Running
        || state.current_attempt.as_ref().is_none_or(|attempt| {
            attempt.status != AttemptStatus::Running || scope.validate_for(attempt).is_err()
        })
    {
        return Ok(Vec::new());
    }
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::ProviderHold {
            scope: scope.clone(),
            stop_op_id: Ulid::generate().to_string(),
        },
    )?;
    let events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
    super::tasks::set_provider_wait_tx(tx, &scope.task, Some(blocker))?;
    Ok(events)
}

impl Store {
    pub fn task_retained_route_wait(&self, task: &str) -> Result<Option<TaskRuntimeIntent>> {
        self.ensure_committed_reads()?;
        retained_route_wait_on(&self.connection, task)
    }

    pub fn continue_task_retained_route(
        &mut self,
        refused: &CommandScope,
        qualification: &RouteQualificationBinding,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let Some(intent) = retained_route_wait_on(tx, &refused.task)? else {
                return Ok(Vec::new());
            };
            let compatible = if intent.retained_resume {
                intent.accepts_start_qualification(qualification)
            } else {
                intent
                    .qualification_binding
                    .as_ref()
                    .is_some_and(|previous| {
                        retained_route_matches(previous, qualification)
                            && qualification.version == previous.version
                    })
            };
            if intent.scope != *refused
                || !compatible
                || crate::definitions::check_task_route_qualification(tx, qualification)?
                    != RouteQualificationStatus::Qualified
            {
                return Ok(Vec::new());
            }
            let state = load_task_execution_state_on(tx, &refused.task)?;
            continue_parked_task_tx(tx, &state, &intent.attempt, None, Some(qualification), now)
        })
    }
}

fn retained_route_wait_on(conn: &Connection, task: &str) -> Result<Option<TaskRuntimeIntent>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT i.scope_json FROM tasks t
             JOIN task_runtime_intents i ON i.task_id=t.id AND i.gen=t.gen AND i.rev<=t.rev
                AND i.attempt_id=t.current_attempt_id AND i.kind='start' AND i.state='refused'
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=i.attempt_id
                AND a.authorized_rev=t.rev AND a.status='parked' AND a.role='executor'
             WHERE t.id=?1 AND t.status='held'
                AND t.held_reason IN ('blocked:route_missing','blocked:route_qualification')
                AND (a.native_work='observed' OR (a.native_work='confirmed_absent' AND EXISTS(
                    SELECT 1 FROM task_adoption_receipts ar WHERE ar.task_id=t.id AND ar.gen=t.gen
                      AND ar.attempt_id=a.attempt_id AND ar.state='admitted')))
             ORDER BY i.rev DESC,i.created_at DESC,i.op_id DESC LIMIT 1",
            [task],
            |row| row.get(0),
        )
        .optional());
    let Some(raw) = raw else {
        return Ok(None);
    };
    let scope = runtime::decode_runtime_json(&raw)?;
    let intent = runtime::load_task_runtime_intent_on(conn, &scope)?;
    Ok(intent.filter(|intent| {
        intent.retained_resume
            || (intent.external_adoption.is_some()
                && intent.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
                && intent.process_identity.is_none()
                && intent.initial_turn_state.is_none())
    }))
}

/// Stop the refused executor through the ordinary provider-hold transition,
/// without a route Hold, and record the refusal with its one-hop decision.
fn enter_task_cyber_policy_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    turn: &provider_holds::TaskTurnOutcome,
    turn_seq: i64,
    auxiliary_route: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    let (route_id, rerouted) = if let Some(route) = auxiliary_route {
        (route.to_owned(), false)
    } else {
        let state = load_task_execution_state_on(tx, &scope.task)?;
        let Some(attempt) = state.current_attempt.as_ref().filter(|attempt| {
            state.status == TaskStatus::Running
                && attempt.status == AttemptStatus::Running
                && scope.validate_for(attempt).is_ok()
        }) else {
            return Ok(Vec::new());
        };
        (
            attempt.route_binding.route_id.clone(),
            latest_task_cyber_policy_refusal_on(tx, &scope.task)?.is_some(),
        )
    };
    let message = turn
        .cyber_policy_refusal()
        .and_then(|error| error.message.as_deref())
        .map(|message| core::bound_chars(message, 1024));
    let mut events = vec![insert_daemon_event(
        tx,
        now,
        if auxiliary_route.is_some() {
            "task.auxiliary_cyber_policy_refused"
        } else {
            TASK_CYBER_POLICY_REFUSED
        },
        "task",
        None,
        None,
        json!({
            "task_id": scope.task,
            "rev": scope.rev,
            "gen": scope.r#gen,
            "attempt_id": scope.attempt_id,
            "turn_id": turn.turn_id(),
            "turn_seq": turn_seq,
            "route_id": route_id,
            "code": core::CYBER_POLICY_REFUSAL,
            "message": message,
            "final": rerouted,
        }),
    )?];
    if auxiliary_route.is_some() {
        return Ok(events);
    }
    events.extend(enter_task_provider_hold_tx(
        tx,
        scope,
        CYBER_POLICY_WAIT,
        now,
    )?);
    if rerouted {
        super::tasks::sync_task_wait_tx(tx, &scope.task, Some(CYBER_POLICY_WAIT), now)?;
    }
    Ok(events)
}

pub(super) fn continue_task_provider_tx(
    tx: &Transaction<'_>,
    task: &str,
    probe_hold: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, task)?;
    let Some(attempt) = state.current_attempt.as_ref() else {
        return Ok(Vec::new());
    };
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("provider")
        || attempt.status != AttemptStatus::Parked
        || attempt.native_work != core::NativeWorkEvidence::Observed
    {
        return Ok(Vec::new());
    }
    continue_parked_task_tx(tx, &state, attempt, probe_hold, None, now)
}

fn continue_parked_task_tx(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    attempt: &TaskAttempt,
    probe_hold: Option<&str>,
    route_qualification: Option<&RouteQualificationBinding>,
    now: i64,
) -> Result<Vec<Event>> {
    let task = state.task_id.as_str();
    let adopted =
        route_qualification.filter(|_| attempt.native_work == NativeWorkEvidence::ConfirmedAbsent);
    let route = attempt.route_binding.scope()?;
    let account = AcceptedRouteBinding::account_scope(&attempt.route_binding.account_id);
    let provider_hold: Option<String> = db!(tx
        .query_row(
            "SELECT scope FROM provider_holds WHERE
         (scope IN (?1,?2) OR mapped_scope IN (?1,?2)) AND scope IS NOT ?3
         ORDER BY CASE WHEN scope=?1 OR mapped_scope=?1 THEN 0 ELSE 1 END,scope LIMIT 1",
            params![route, account, probe_hold],
            |row| row.get(0)
        )
        .optional());
    if provider_hold.is_some() && (route_qualification.is_none() || adopted.is_some()) {
        return Ok(Vec::new());
    }
    let blocked: bool = db!(tx.query_row(
        "SELECT (NOT ?3 AND NOT EXISTS(SELECT 1 FROM task_attempt_custody
            WHERE task_id=?1 AND attempt_id=?2 AND native_ref IS NOT NULL AND stop_proof_json IS NOT NULL))
          OR EXISTS(SELECT 1 FROM tasks t WHERE id=?1 AND EXISTS (
            SELECT 1 FROM json_each(t.depends) dep
            WHERE NOT EXISTS(SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status='done'))) ",
        params![task, attempt.id, adopted.is_some()],
        |row| row.get(0)
    ));
    if blocked {
        return Ok(Vec::new());
    }
    let definition: String = db!(tx.query_row(
        "SELECT definition FROM export_pending WHERE task_id=?1 AND rev=?2",
        params![task, state.rev],
        |row| row.get(0)
    ));
    let definition = serde_json::from_str(&definition)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Task definition is invalid"))?;
    if !task_writer_scope_blockers_on(tx, task, &definition)?.is_empty()
        || task_account_capacity_blocker_on(tx, &attempt.route_binding, None)?.is_some()
    {
        return Ok(Vec::new());
    }
    let scope = CommandScope {
        op_id: Ulid::generate().to_string(),
        task: task.to_owned(),
        r#gen: attempt.r#gen,
        rev: state.rev,
        attempt_id: attempt.id.clone(),
    };
    let event = if route_qualification.is_some() {
        TaskExecutionEvent::RetainedRouteRechecked {
            scope: scope.clone(),
            provider_held: provider_hold.is_some(),
        }
    } else {
        TaskExecutionEvent::ProviderContinue {
            scope: scope.clone(),
            trial: probe_hold.is_some(),
        }
    };
    let transition = reduce_task_execution(state, &event)?;
    let mut events = admission_gate::supersede_provider_gate_tx(tx, task, now)?;
    super::tasks::set_provider_wait_tx(tx, task, provider_hold.as_deref().or(probe_hold))?;
    events.extend(persist_task_execution_transition_tx(
        tx,
        &transition,
        None,
        now,
    )?);
    if let Some(qualification) = adopted {
        let (_, workflow) = super::tasks::accepted_task_workflow(tx)?;
        let ttl = i64::try_from(workflow.limits.claim_ttl_min)
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task claim TTL exceeds Store range",
                )
            })?
            .saturating_mul(60_000);
        db!(tx.execute(
            "UPDATE task_attempts SET deadline_ms=?3 WHERE task_id=?1 AND attempt_id=?2",
            params![task, attempt.id, now.saturating_add(ttl)],
        ));
        db!(tx.execute(
            "UPDATE task_attempt_custody SET qualification_binding_json=?3,qualified_executable_json=NULL
             WHERE task_id=?1 AND attempt_id=?2",
            params![task, attempt.id, encode_json(qualification)?],
        ));
    }
    if provider_hold.is_some() {
        return Ok(events);
    }
    if let Some(hold) = probe_hold {
        super::provider_holds::reserve_task_probe_tx(tx, hold, &scope, now)?;
    }
    // The terminal receipt that led to the Hold remains committed in events.
    // Reset only the dispatch slot on this reaped endpoint.
    db!(tx.execute(
        "UPDATE task_attempt_custody SET stop_proof_json=NULL,process_identity_json=NULL,
            turn_id=NULL,turn_start_op_id=NULL,turn_start_state=NULL,updated_at=?3
         WHERE task_id=?1 AND attempt_id=?2",
        params![task, attempt.id, now],
    ));
    Ok(events)
}

impl Store {
    /// Reuse an already completed first turn only when the same running
    /// Attempt still owns the exact recorded native session and turn.
    pub fn record_task_resume(
        &mut self,
        scope: &CommandScope,
        native_scope: &str,
        native_ref: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| {
            let Some(intent) = runtime::load_task_runtime_intent_on(tx, scope)? else {
                return Ok(Change { value: false, events: Vec::new() });
            };
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if intent.dispatch_state != TaskDispatchState::Sending || intent.intent_kind != TaskIntentKind::Start
                || state.rev != scope.rev || scope.validate_for(&intent.attempt).is_err()
                || intent.native_scope.as_deref() != Some(native_scope) || intent.native_ref.as_deref() != Some(native_ref)
                || intent.process_identity.is_none() || intent.turn_id.is_none()
                || intent.initial_turn_state != Some(TaskDispatchState::Applied) || state.status != TaskStatus::Running
            {
                return Ok(Change { value: false, events: Vec::new() });
            }
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::ResumeApplied { scope: scope.clone() })?;
            let events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
            db!(tx.execute(
                "UPDATE task_runtime_intents SET state='applied',updated_at=?2 WHERE op_id=?1 AND state='sending'",
                params![scope.op_id, now],
            ));
            Ok(Change { value: true, events })
        })
    }

    pub fn edit_task(
        &mut self,
        principal: &str,
        request: &TaskEditRequest,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        self.edit_task_with_dependency_gate(
            principal,
            request,
            (scope_admission, None),
            secrets,
            now,
        )
    }

    pub(super) fn edit_task_with_dependency_gate(
        &mut self,
        principal: &str,
        request: &TaskEditRequest,
        (scope_admission, replay_gate): (Result<()>, Option<bool>),
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        use super::tasks::TaskAdmissionOutcome;
        let admission =
            self.task_admission(principal, &request.id, "task.edit", request, secrets, now)?;
        self.ensure_committed_reads()?;
        if let Some(value) = admission.replay_on(&self.connection)? {
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        self.task_write(|tx| {
            admission.commit_with(tx, |tx, payload| {
                scope_admission?;
                let task = task_summary(tx, &request.task_id)?;
                let integrating = super::tasks::task_has_open_integration_tx(tx, &task.task_id)?;
                let dependency_policy = if principal == "owner" && replay_gate != Some(false) {
                    let (revision, workflow) = super::tasks::accepted_task_workflow(tx)?;
                    (workflow.gate.dependency == "owner"
                        && changes_task_dependencies_on(tx, request)?)
                    .then_some(revision)
                } else {
                    None
                };
                if (integrating || replay_gate != Some(false))
                    && let Some(existing) =
                        super::tasks::task_pending_edit_id_tx(tx, &task.task_id)?
                {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        format!("edit_pending: pending_edit_id={existing}, rev={}", task.rev),
                    )
                    .with_where("task.edit.edit_pending"));
                }
                let mut events = Vec::new();
                let (response, receipt, event_kind) = if integrating || dependency_policy.is_some()
                {
                    if integrating {
                        validate_deferred_task_edit_on(tx, request, &task)?;
                    } else {
                        super::tasks::validate_task_edit_on(tx, request)?;
                    }
                    let response = pending_task_edit_response(&task, &request.id);
                    let mut receipt = json!({"response":response, "request":payload});
                    if let Some(workflow_rev) = dependency_policy {
                        let policy_rev = db!(tx.query_row(
                            "SELECT COALESCE(policy_rev,0) FROM tasks WHERE id=?1",
                            [&task.task_id],
                            |row| row.get(0),
                        ));
                        let view = core::api::TaskGateView {
                            id: request.id.clone(),
                            task_id: task.task_id,
                            rev: task.rev,
                            r#gen: task.r#gen,
                            workflow_rev,
                            policy_rev,
                            subject: core::api::TaskGateSubject::Dependency {
                                edit_id: request.id.clone(),
                                definition_digest: dependency_definition_digest(request)?,
                                depends: request.definition.depends.clone(),
                            },
                            state: core::api::TaskGateState::Open,
                        };
                        events.push(super::tasks::bind_dependency_gate_tx(tx, &view, now)?);
                        receipt["gate"] = json!(view);
                    } else {
                        super::tasks::append_task_pending_tx(
                            tx,
                            &task.task_id,
                            &json!({"kind":"edit","id":request.id}),
                            now,
                        )?;
                    }
                    (response, receipt, "task.edit_pending")
                } else {
                    let (response, gate_events) = apply_task_edit_tx(tx, request, now)?;
                    events.extend(gate_events);
                    let receipt = json!(response);
                    (response, receipt, "task.edited")
                };
                Ok(TaskAdmissionOutcome {
                    task_id: response.task_id.clone(),
                    response,
                    receipt,
                    event_kind,
                    events,
                    requeue: false,
                })
            })
        })
    }

    /// Commit source ownership before the runtime can dispatch a native turn.
    pub fn open_task_source(&mut self, runtime: &CommandScope) -> Result<()> {
        self.task_write(|tx| {
            require_current_task_scope_on(tx, runtime)?;
            let changed = db!(tx.execute(
                "UPDATE task_runtime_intents SET source_state='open'
                 WHERE op_id=?1 AND kind='start' AND scope_json=?2
                   AND state IN ('sending','unknown','applied')
                   AND EXISTS(SELECT 1 FROM task_attempt_custody c
                       WHERE c.task_id=?3 AND c.gen=?4 AND c.attempt_id=?5
                         AND c.process_identity_json IS NOT NULL)",
                params![
                    runtime.op_id,
                    encode_json(runtime)?,
                    runtime.task,
                    runtime.r#gen,
                    runtime.attempt_id
                ],
            ));
            if changed != 1 {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task source requires an owned runtime start",
                ));
            }
            Ok(())
        })
    }

    pub fn task_source_runtime(&self, scope: &CommandScope) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        task_source_runtime_on(&self.connection, scope)
    }

    pub fn pending_task_revision_input(
        &self,
        runtime: &CommandScope,
    ) -> Result<Option<(CommandScope, String)>> {
        self.ensure_committed_reads()?;
        pending_task_revision_input_on(&self.connection, runtime)
    }

    /// The host proved that this exact Runtime journal never reserved the send.
    pub fn settle_unsent_task_revision_input(
        &mut self,
        runtime: &CommandScope,
        scope: &CommandScope,
        operation: &str,
        exited: bool,
        now: i64,
    ) -> Result<bool> {
        self.task_write(|tx| {
            let Some((pending_scope, pending_operation)) = pending_task_revision_input_on(tx, runtime)? else {
                return Ok(false);
            };
            if pending_scope != *scope || pending_operation != operation
                || task_source_runtime_on(tx, scope)?.as_ref() != Some(runtime)
            {
                return Ok(false);
            }
            let mut reason = task_intent_reason_on(tx, &scope.op_id)?;
            let previous = match &reason.previous_turn_id {
                Some(turn) => Some(turn.clone()),
                None => last_task_terminal_turn_on(tx, scope, &runtime.op_id)?,
            };
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let replan = !exited
                && state.rev == scope.rev
                && matches!(state.status, TaskStatus::Claimed | TaskStatus::Running)
                && state.current_attempt.as_ref().is_some_and(|attempt| {
                    scope.validate_for(attempt).is_ok()
                        && matches!(attempt.status, AttemptStatus::Starting | AttemptStatus::Running)
                });
            db!(tx.execute(
                "UPDATE task_attempt_custody SET turn_start_state='confirmed_absent',turn_id=?4,updated_at=?5
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![scope.task, scope.r#gen, scope.attempt_id, previous, now],
            ));
            db!(tx.execute(
                "UPDATE task_runtime_intents SET state=CASE WHEN ?2 THEN 'planned' ELSE 'superseded' END,
                     updated_at=?3 WHERE op_id=?1",
                params![scope.op_id, replan, now],
            ));
            reason.wait = None;
            write_task_intent_reason_tx(tx, &scope.op_id, &reason)?;
            corrections::release_unsent_task_corrections_tx(tx, scope, operation)?;
            Ok(true)
        })
    }

    /// A frozen input uses the open start or a revision acknowledged by that same Runtime.
    pub fn task_input_uses_current_source(&self, scope: &CommandScope) -> Result<bool> {
        let Some(runtime) = self.task_source_runtime(scope)? else {
            return Ok(false);
        };
        task_source_scope_is_bound_on(&self.connection, &runtime, scope)
    }

    pub fn prove_task_stop_turn(&self, scope: &CommandScope) -> Result<()> {
        self.ensure_committed_reads()?;
        scope.validate()?;
        require_task_terminal_turn(&self.connection, scope)
    }

    pub fn task_terminal_readback(
        &self,
        scope: &CommandScope,
        original: Option<&CommandScope>,
        process: &ProcessIdentity,
    ) -> Result<Option<TaskTerminalReadback>> {
        self.ensure_committed_reads()?;
        task_terminal_readback_on(&self.connection, scope, original, process)
    }

    /// The host has proved this Runtime family's exit and drained its source.
    /// Missing native history settles the execution as interrupted by exit.
    pub fn record_task_terminal_after_exit(
        &mut self,
        scope: &CommandScope,
        process: &ProcessIdentity,
        readback: &TaskTerminalReadback,
        native_outcome: Option<core::api::TurnResolveStatus>,
        now: i64,
    ) -> Result<Option<Event>> {
        self.task_write(|tx| {
            if task_terminal_readback_on(tx, scope, Some(&readback.runtime), process)?.as_ref()
                != Some(readback)
            {
                return Err(unproven_task_terminal_turn());
            }
            match require_task_terminal_turn(tx, scope) {
                Ok(()) => return Ok(None),
                Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => {}
                Err(error) => return Err(error),
            }
            use eliot_core::{TurnOutcome, api::TurnResolveStatus};
            let (source, outcome) = match native_outcome {
                Some(TurnResolveStatus::Completed) => ("native_readback", TurnOutcome::Success),
                Some(TurnResolveStatus::Failed) => ("native_readback", TurnOutcome::Failure),
                Some(TurnResolveStatus::Interrupted) => {
                    ("native_readback", TurnOutcome::Interrupted)
                }
                None => ("runtime_exit", TurnOutcome::Interrupted),
            };
            let event = EventInsert {
                ts: now,
                kind: "turn.completed",
                family: Some(family_for_kind("turn.completed")?),
                agent: None,
                generation: Some(readback.runtime.r#gen),
                source,
                native_id: None,
                cursor: None,
                payload_digest: None,
                subject: None,
                cause: None,
                data: json!({"turn_id": readback.turn_id, "outcome": outcome}),
            };
            // Cold evidence settles custody after exit. It cannot drive live turn detectors.
            coordination::sync_owner_wait_tx(
                tx,
                &turn_recovery::task_stall_subject(&readback.runtime.op_id, &readback.turn_id),
                None,
                now,
            )?;
            insert_task_native_event(tx, event, &readback.runtime, &readback.runtime.op_id, false)
                .map(Some)
        })
    }

    /// Bind the digest of the runtime-only Attempt credential to its dispatched start.
    /// The credential value never crosses the Store boundary.
    pub fn bind_task_credential(&mut self, scope: &CommandScope, digest: &str) -> Result<()> {
        validate_task_credential_digest(digest)?;
        let scope_json = encode_json(scope)?;
        self.task_write(|tx| {
            require_current_task_scope_on(tx, scope)?;
            let intent: Option<(String, String, String, Option<String>)> = tx
                .query_row(
                    "SELECT kind,state,scope_json,credential_digest
                     FROM task_runtime_intents WHERE op_id=?1",
                    [&scope.op_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            let Some((kind, state, retained_scope, retained_digest)) = intent else {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "Task credential intent is missing",
                ));
            };
            if kind != "start" || !matches!(state.as_str(), "sending" | "unknown" | "applied") {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Task credential requires a dispatched start",
                ));
            }
            if retained_scope != scope_json {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task credential intent is bound to another scope",
                ));
            }
            if let Some(retained_digest) = retained_digest {
                if retained_digest == digest {
                    return Ok(());
                }
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task intent already issued an Attempt credential",
                ));
            }
            // A replacement Runtime must retire the previous Runtime's token.
            db!(tx.execute(
                "UPDATE task_runtime_intents SET credential_digest=NULL
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                   AND op_id<>?4 AND credential_digest IS NOT NULL",
                params![scope.task, scope.r#gen, scope.attempt_id, scope.op_id],
            ));
            db!(tx.execute(
                "UPDATE task_runtime_intents SET credential_digest=?2
                 WHERE op_id=?1 AND credential_digest IS NULL",
                params![scope.op_id, digest],
            ));
            Ok(())
        })
    }

    /// Authenticate the stable Attempt credential, then resolve the currently
    /// acknowledged input. A legacy rotated credential still names its own ACK.
    pub fn task_credential_scope(&self, digest: &str) -> Result<CommandScope> {
        validate_task_credential_digest(digest)?;
        self.ensure_committed_reads()?;
        Self::task_credential_scope_on(&self.connection, digest)
    }

    fn task_credential_scope_on(connection: &Connection, digest: &str) -> Result<CommandScope> {
        let row: Option<(String, String, i64, i64, String)> = connection
            .query_row(
                "SELECT acknowledged.op_id,t.id,t.rev,t.gen,a.attempt_id
                 FROM task_runtime_intents credential
                 JOIN tasks t ON t.id=credential.task_id AND t.gen=credential.gen
                    AND t.current_attempt_id=credential.attempt_id
                 JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
                    AND a.attempt_id=t.current_attempt_id
                 JOIN task_runtime_intents acknowledged
                    ON acknowledged.task_id=t.id AND acknowledged.gen=t.gen
                    AND acknowledged.attempt_id=a.attempt_id AND acknowledged.rev=t.rev
                 WHERE credential.credential_digest=?1
                   AND (credential.kind='start' AND credential.state IN ('sending','unknown','applied')
                        OR credential.kind='revision_changed' AND credential.state='applied')
                   AND (acknowledged.op_id=credential.op_id OR
                        acknowledged.kind='revision_changed' AND acknowledged.state='applied'
                        AND CASE WHEN json_valid(acknowledged.reason)
                            THEN json_extract(acknowledged.reason,'$.revision_input') END=1
                        AND EXISTS(SELECT 1 FROM task_runtime_intents runtime
                            WHERE runtime.op_id=acknowledged.source_runtime_id AND runtime.source_state='open'
                              AND runtime.op_id=COALESCE(credential.source_runtime_id,credential.op_id)))
                   AND NOT EXISTS(
                       SELECT 1 FROM task_runtime_intents newer
                       WHERE newer.task_id=t.id AND newer.gen=t.gen AND newer.attempt_id=a.attempt_id
                         AND newer.rev=t.rev AND newer.kind IN ('start','revision_changed')
                         AND (newer.created_at,newer.op_id)>(acknowledged.created_at,acknowledged.op_id))
                 LIMIT 1",
                [digest],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((op_id, task, rev, r#gen, attempt_id)) = row else {
            return Err(Error::new(
                ErrorCode::AuthenticationFailed,
                "Task Attempt credential is not authorized",
            ));
        };
        let scope = CommandScope {
            op_id,
            task,
            rev,
            r#gen,
            attempt_id,
        };
        require_current_task_scope_on(connection, &scope)?;
        Ok(scope)
    }

    pub fn task_fact_replay_scope(
        &self,
        credential_digest: &str,
        method: &str,
        request: &TaskFactRequest,
    ) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        Self::task_fact_replay_scope_on(&self.connection, credential_digest, method, request)
    }

    fn task_fact_replay_scope_on(
        conn: &Connection,
        credential_digest: &str,
        method: &str,
        request: &TaskFactRequest,
    ) -> Result<Option<CommandScope>> {
        let mut statement = db!(conn.prepare_cached(
            "SELECT scope.scope_json,a.digest FROM task_admissions a
             JOIN task_runtime_intents credential ON credential.task_id=a.task_id
                  AND credential.gen=json_extract(a.receipt,'$.scope.gen')
                  AND credential.attempt_id=json_extract(a.receipt,'$.scope.attempt_id')
             JOIN task_runtime_intents scope ON scope.task_id=credential.task_id
                  AND scope.gen=credential.gen AND scope.attempt_id=credential.attempt_id
                  AND scope.rev=json_extract(a.receipt,'$.scope.rev')
             WHERE a.id=?1 AND a.method=?2 AND a.principal='task-runtime'
               AND credential.credential_digest=?3 AND scope.kind IN ('start','revision_changed')",
        ));
        let rows = db!(statement
            .query_map(params![request.id, method, credential_digest], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            }));
        for row in rows {
            let (raw, digest) = db!(row);
            let scope = runtime::decode_runtime_json::<CommandScope>(&raw)?;
            if task_fact_digest(&scope, method, request)?.as_slice() == digest {
                return Ok(Some(scope));
            }
        }
        Ok(None)
    }

    /// Admit one authenticated runtime fact and append its scoped Event in the
    /// same Store transaction as the idempotent receipt.
    pub fn submit_task_fact(
        &mut self,
        scope: &CommandScope,
        credential_digest: &str,
        kind: TaskFactKind,
        request: &TaskFactRequest,
        now: i64,
    ) -> Result<Change<TaskFactReceipt>> {
        scope.validate()?;
        request.validate(kind)?;
        validate_ulid(&request.id)?;
        let method = kind.method();
        let digest = task_fact_digest(scope, method, request)?;
        self.task_write(|tx| {
            // A committed fact is read back under its original authenticated scope.
            // Only a new fact must carry the presently acknowledged revision.
            if Self::task_fact_replay_scope_on(tx, credential_digest, method, request)?.as_ref()
                != Some(scope)
            {
                if Self::task_credential_scope_on(tx, credential_digest)? != *scope {
                    return Err(Error::new(
                        ErrorCode::AuthenticationFailed,
                        "Task Attempt credential changed before submission",
                    ));
                }
                let revision_required: bool = db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_runtime_intents
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND state='applied'
                       AND kind='revision_changed' AND
                       CASE WHEN json_valid(reason) THEN json_extract(reason,'$.revision_input') END=1)",
                    params![scope.task, scope.r#gen, scope.attempt_id],
                    |row| row.get(0),
                ));
                if request.rev.is_some_and(|rev| rev != scope.rev)
                    || (revision_required && request.rev.is_none())
                {
                    return Err(Error::new(ErrorCode::StaleRevision,
                        format!("Task result must name acknowledged revision {}", scope.rev)));
                }
            }
            if let Some(value) = super::tasks::replay::<TaskFactReceipt>(
                tx,
                &request.id,
                "task-runtime",
                method,
                &digest,
            )? {
                let expected_scope = CommandScope {
                    op_id: request.id.clone(),
                    ..scope.clone()
                };
                if value.scope != expected_scope {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Task fact replay receipt belongs to another scope",
                    ));
                }
                return Ok(Change {
                    value,
                    events: Vec::new(),
                });
            }
            if kind == TaskFactKind::Done {
                let role: AttemptRole = db!(tx.query_row(
                    "SELECT role FROM task_attempts WHERE attempt_id=?1",
                    [&scope.attempt_id],
                    |row| read_task_enum(row, 0),
                ));
                let refusal = match role {
                    AttemptRole::Executor => None,
                    AttemptRole::Reviewer | AttemptRole::Analyst => Some(
                        "Only the executor can submit task.done. Submit the verdict with task.verdict.",
                    ),
                    AttemptRole::Manager => Some(
                        "Only the executor can submit task.done. Submit the plan with task.plan.",
                    ),
                };
                if let Some(message) = refusal {
                    return Err(Error::new(ErrorCode::NotAllowed, message)
                        .with_where("store.task.done.role"));
                }
                let task = task_summary(tx, &scope.task)?;
                if request.no_change && task.kind != core::api::TaskKind::Change {
                    return Err(Error::invalid_field("no_change", "a change Task"));
                }
                let sql = format!(
                    "SELECT EXISTS(SELECT 1 {} AND t.id=?1)",
                    super::tasks::PENDING_TASK_DONE
                );
                if db!(tx.query_row(&sql, [&scope.task], |row| row.get::<_, bool>(0))) {
                    return Err(Error::new(
                        ErrorCode::Busy,
                        "This Attempt already has a done submission awaiting verification",
                    ));
                }
            }
            if super::command_binding(tx, &request.id)?.is_some()
                || super::write_exists(tx, &request.id)?
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task fact operation id is already bound to another mutation",
                ));
            }
            super::ensure_no_digest_id(
                tx,
                &request.id,
                "Task fact operation id is bound to a completion digest",
            )?;
            validate_id_age(&request.id, now)?;
            let receipt_scope = CommandScope {
                op_id: request.id.clone(),
                ..scope.clone()
            };
            // Earlier daemons deserialize the nested request with a strict DTO.
            let event_request = TaskFactRequest { rev: None, ..request.clone() };
            let event = insert_daemon_event(
                tx,
                now,
                kind.event(),
                "task",
                None,
                None,
                json!({"task_id": scope.task, "scope": receipt_scope, "request": event_request, "executor_rev": scope.rev}),
            )?;
            let value = TaskFactReceipt {
                scope: receipt_scope,
                seq: event.seq,
            };
            super::tasks::insert_task_admission_tx(
                tx,
                &request.id,
                "task-runtime",
                method,
                &digest,
                &scope.task,
                &value,
                now,
            )?;
            Ok(Change {
                value,
                events: vec![event],
            })
        })
    }

    /// Read back only the exact committed plan after its admission revoked business authority.
    pub fn task_plan_replay_scope(
        &self,
        credential_digest: &str,
        request: &TaskPlanRequest,
    ) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        request.validate()?;
        task_plan_replay_scope_on(&self.connection, credential_digest, request)
    }

    pub fn submit_task_plan(
        &mut self,
        scope: &CommandScope,
        credential_digest: &str,
        request: &TaskPlanRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskPlanResponse>> {
        request.validate()?;
        if request.task_id != scope.task
            || request.rev != scope.rev
            || request.r#gen != scope.r#gen
            || request.attempt_id != scope.attempt_id
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task plan scope does not match its credential",
            ));
        }
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task plan could not be encoded"))?;
        if secrets.contains_native_value(&payload) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task plan contains a credential",
            ));
        }
        let digest = canonical::digest(&payload)?;
        let principal = format!("attempt:{}", scope.attempt_id);
        self.ensure_committed_reads()?;
        if let Some(previous) = super::tasks::replay::<TaskPlanAdmission>(
            &self.connection,
            &request.id,
            &principal,
            "task.plan",
            &digest,
        )? {
            if task_plan_replay_scope_on(&self.connection, credential_digest, request)?.as_ref()
                != Some(scope)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Task plan receipt belongs to another credential",
                ));
            }
            // Replay evidence is optional. A failure to record it cannot undo the
            // committed reply, and the Store's SQLite diagnostics report the failure.
            let events = self
                .record_task_plan_replay(&scope.task, &previous.receipt, now)
                .unwrap_or_default()
                .into_iter()
                .collect();
            return Ok(Change {
                value: previous.receipt,
                events,
            });
        }
        self.task_write(|tx| {
            if Self::task_credential_scope_on(tx, credential_digest)? != *scope {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Task manager credential changed before submission",
                ));
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::ManagerPlan {
                    scope: scope.clone(),
                    stop_op_id: request.id.clone(),
                },
            )?;
            require_task_manager_authority(tx, &scope.task, &scope.attempt_id)?;
            let receipt = admit_task_plan_tx(tx, request, &principal, None, now)?;
            let mut events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
            events.push(insert_daemon_event(
                tx, now, "task.plan_pending", "task", None, None,
                json!({"task_id":scope.task,"scope":scope,"plan_pending_id":receipt.plan_pending_id}),
            )?);
            Ok(Change {
                value: receipt,
                events,
            })
        })
    }

    fn record_task_plan_replay(
        &mut self,
        task_id: &str,
        receipt: &TaskPlanResponse,
        now: i64,
    ) -> Result<Option<Event>> {
        // The accepted-pending reply and the single immutable terminal reply are
        // the only possible responses for one proposal, so status identifies the reply.
        let status = enum_text(receipt.status)?;
        let seen: bool = db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE kind='task.plan_replayed'
               AND json_extract(data,'$.receipt.plan_pending_id')=?1
               AND json_extract(data,'$.receipt.status')=?2)",
            params![receipt.plan_pending_id, status],
            |row| row.get(0),
        ));
        if seen {
            return Ok(None);
        }
        self.task_write(|tx| {
            insert_daemon_event(
                tx,
                now,
                "task.plan_replayed",
                "task",
                None,
                None,
                json!({"task_id":task_id,"receipt":receipt}),
            )
        })
        .map(Some)
    }

    /// Read retained plan replies without exposing the proposal body or its credential binding.
    pub fn task_plan_receipts(&self, task_id: &str, section: TaskPlanSection<'_>) -> Result<Value> {
        const PAGE: usize = 32;
        const QUERY_LIMIT: i64 = PAGE as i64 + 1;
        self.ensure_committed_reads()?;
        match section {
            TaskPlanSection::Proposals { after } => {
                let mut query = db!(self.connection.prepare_cached(
                    "SELECT id, json_extract(receipt,'$.receipt') FROM task_admissions
                     WHERE method='task.plan' AND task_id=?1 AND id>?2 ORDER BY id LIMIT ?3"
                ));
                let rows = db!(query.query_map(
                    params![task_id, after.unwrap_or(""), QUERY_LIMIT],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                ));
                let mut proposals = Vec::new();
                let mut last_id = None;
                for row in rows {
                    let (id, raw) = db!(row);
                    if proposals.len() == PAGE {
                        return Ok(json!({"proposals":proposals,"next_after":last_id}));
                    }
                    proposals.push(decode_task_plan_reply(&raw, &id)?);
                    last_id = Some(id);
                }
                Ok(json!({"proposals":proposals,"next_after":null}))
            }
            TaskPlanSection::Proposal { id, after } => {
                let proposal: Option<(String, i64)> =
                    db!(self.connection.query_row(
                    "SELECT json_extract(receipt,'$.receipt'), created_at FROM task_admissions
                     WHERE id=?1 AND method='task.plan' AND task_id=?2",
                    params![id, task_id], |row| Ok((row.get(0)?, row.get(1)?)),
                ).optional());
                let (raw, created_at) = proposal.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Task plan proposal not found")
                })?;
                let current = decode_task_plan_reply(&raw, id)?;
                let initial = accepted_task_plan_reply(id);
                let mut query = db!(self.connection.prepare_cached(
                    "SELECT seq,ts,json_extract(data,'$.receipt') FROM events
                     WHERE kind='task.plan_replayed' AND seq>?1
                       AND json_extract(data,'$.task_id')=?2
                       AND json_extract(data,'$.receipt.plan_pending_id')=?3
                     ORDER BY seq"
                ));
                let rows = db!(query.query_map(params![after, task_id, id], |row| Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?
                ))));
                let mut replays = Vec::new();
                for row in rows {
                    let (seq, at_ms, raw) = db!(row);
                    replays.push(
                        json!({"seq":seq,"at_ms":at_ms,"receipt":decode_task_plan_reply(&raw,id)?}),
                    );
                }
                Ok(json!({
                    "proposal_id":id, "created_at_ms":created_at,
                    "initial":initial, "current":current, "replays":replays, "next_after":null
                }))
            }
        }
    }

    pub fn cancel_task(
        &mut self,
        principal: &str,
        request: &TaskCancelRequest,
        policy: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        request.validate()?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the Owner can cancel a Task",
            ));
        }
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task cancel encoding failed"))?;
        if policy.contains_native_value(&payload) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task cancellation contains a credential",
            ));
        }
        let digest = canonical::digest(&payload)?;
        let remote = self.remote_fence();
        super::tasks::RemoteFence::refuse_unfenced(principal)?;
        self.ensure_committed_reads()?;
        if remote.is_none()
            && let Some(value) = super::tasks::replay::<TaskMutationResponse>(
                &self.connection,
                &request.id,
                principal,
                "task.cancel",
                &digest,
            )?
        {
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        self.task_write(|tx| {
            let remote_project = remote
                .as_ref()
                .map(|fence| {
                    fence.verify_tx(
                        tx,
                        "task.cancel",
                        super::tasks::RemoteScope::Task(&payload),
                    )
                })
                .transpose()?;
            let replayed = if let Some(fence) = &remote {
                fence.replay::<TaskMutationResponse>(tx, &request.id, "task.cancel", &digest)?
            } else {
                super::tasks::replay::<TaskMutationResponse>(
                    tx,
                    &request.id,
                    principal,
                    "task.cancel",
                    &digest,
                )?
            };
            if let Some(value) = replayed {
                return Ok(Change {
                    value,
                    events: Vec::new(),
                });
            }
            if let Some(verified) = &remote_project {
                verified.require_fresh_tx(tx)?;
            }
            if super::command_binding(tx, &request.id)?.is_some()
                || super::write_exists(tx, &request.id)?
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task operation id is already bound to another mutation",
                ));
            }
            super::ensure_no_digest_id(
                tx,
                &request.id,
                "Task operation id is bound to a completion digest",
            )?;
            validate_id_age(&request.id, now)?;
            let receipt_principal = remote
                .as_ref()
                .map_or_else(|| principal.to_owned(), |fence| fence.receipt_principal());
            let remote = remote.zip(remote_project.map(|verified| verified.primary_project));
            // Like other Task operations, reserve the ID for every write path.
            super::insert_write_tx(
                tx,
                &request.id,
                &receipt_principal,
                "task.cancel",
                &digest,
                "null",
                now,
            )?;
            let control = match remote {
                Some(_) => None,
                None => {
                    super::tasks::task_control_context(tx, principal, "task.cancel", &payload)?
                }
            };
            let audit = |value: &TaskMutationResponse, pending: bool| {
                remote
                    .as_ref()
                    .map(|(fence, project)| {
                        let outcome = json!({"task_id": &value.task_id, "status": value.status, "pending": pending});
                        fence.audit_tx(tx, now, &request.id, "task.cancel", project, outcome)
                    })
                    .transpose()
            };
            let state = load_task_execution_state_on(tx, &request.task_id)?;
            if state.rev != request.expected_rev {
                return Err(Error::new(
                    ErrorCode::StaleRevision,
                    "Task revision changed before cancellation",
                ));
            }
            if super::tasks::task_has_open_integration_tx(tx, &request.task_id)? {
                if super::tasks::task_pending_kind_tx(tx, &request.task_id, "cancel")? {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "Task cancellation is already pending",
                    ));
                }
                let summary = super::tasks::task_summary(tx, &request.task_id)?;
                super::tasks::append_task_pending_tx(
                    tx,
                    &request.task_id,
                    &json!({"kind":"cancel","id":request.id,"reason":request.reason}),
                    now,
                )?;
                let value = TaskMutationResponse {
                    id: request.id.clone(),
                    task_id: request.task_id.clone(),
                    rev: summary.rev,
                    status: summary.status,
                    held_reason: summary.held_reason,
                    plan_ready: summary.plan_ready,
                    edit_disposition: None,
                };
                super::tasks::insert_task_admission_tx(
                    tx,
                    &request.id,
                    &receipt_principal,
                    "task.cancel",
                    &digest,
                    &request.task_id,
                    &value,
                    now,
                )?;
                let event = insert_daemon_event(
                    tx,
                    now,
                    "task.cancel_pending",
                    "task",
                    None,
                    None,
                    json!({"task_id":request.task_id,"cancel_id":request.id}),
                )?;
                super::tasks::record_task_control_tx(
                    tx,
                    control,
                    principal,
                    "task.cancel",
                    &digest,
                    payload,
                    policy,
                    &value,
                    std::slice::from_ref(&event),
                    now,
                    None,
                )?;
                let events = std::iter::once(event)
                    .chain(audit(&value, true)?)
                    .collect();
                return Ok(Change { value, events });
            }
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::Cancel {
                    expected_rev: request.expected_rev,
                    stop_op_id: request.id.clone(),
                },
            )?;
            let mut events = if transition.state != state {
                persist_task_execution_transition_tx(tx, &transition, None, now)?
            } else {
                Vec::new()
            };
            if transition.state.status == TaskStatus::Cancelled {
                // A cancelled adoption never binds: release its pending session.
                tx.execute(
                    "DELETE FROM task_adoption_pending WHERE task_id=?1",
                    [&request.task_id],
                )
                .map_err(sql_error!())?;
            }
            let summary = super::tasks::task_summary(tx, &request.task_id)?;
            let value = TaskMutationResponse {
                id: request.id.clone(),
                task_id: request.task_id.clone(),
                rev: transition.state.rev,
                status: transition.state.status,
                held_reason: transition.state.held_reason.clone(),
                plan_ready: summary.plan_ready,
                edit_disposition: None,
            };
            super::tasks::insert_task_admission_tx(
                tx,
                &request.id,
                &receipt_principal,
                "task.cancel",
                &digest,
                &request.task_id,
                &value,
                now,
            )?;
            super::tasks::record_task_control_tx(
                tx,
                control,
                principal,
                "task.cancel",
                &digest,
                payload,
                policy,
                &value,
                &events,
                now,
                None,
            )?;
            events.extend(audit(&value, false)?);
            Ok(Change { value, events })
        })
    }

    /// Return ready direct Tasks, including historical rows with a blank
    /// project binding so they receive a durable Definition blocker.
    pub fn ready_direct_task(&self, task_id: &str) -> Result<Option<TaskClaimCandidate>> {
        self.ensure_committed_reads()?;
        self.connection
            .prepare_cached(
                "SELECT id,project_id,rev FROM tasks
                 WHERE id=?1 AND mode='direct' AND (status='ready' OR held_reason='gate:claim')",
            )
            .map_err(sql_error!())?
            .query_row([task_id], |row| {
                Ok(TaskClaimCandidate {
                    task_id: row.get(0)?,
                    project_id: row.get(1)?,
                    rev: row.get(2)?,
                })
            })
            .optional()
            .map_err(sql_error!())
    }

    pub fn ready_task_manager(
        &self,
        task_id: &str,
        principal: Option<&str>,
    ) -> Result<Option<(TaskClaimCandidate, bool)>> {
        self.ensure_committed_reads()?;
        let Some(candidate) = manager_candidate_on(&self.connection, task_id, principal.is_some())?
        else {
            return Ok(None);
        };
        let (revision, workflow) = manager_workflow_on(&self.connection)?;
        let authority = match self.remote_fence() {
            Some(fence) => TaskManagerAuthority::remote(&fence),
            None => task_manager_authority_on(
                &self.connection,
                principal.unwrap_or(TASK_MANAGER_CONTROLLER),
                &candidate.project_id,
                revision,
            )?,
        };
        let needs_owner = manager_claim_needs_owner(&workflow, &authority);
        Ok(Some((candidate, needs_owner)))
    }

    pub fn settle_finished_task_manager(
        &mut self,
        task_id: &str,
        stop_id: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_committed_reads()?;
        let start: Option<String> = self.connection.query_row(
                "SELECT i.scope_json FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                 JOIN task_runtime_intents i ON i.attempt_id=a.attempt_id AND i.rev=t.rev
                 WHERE t.id=?1 AND t.status='held' AND t.held_reason='children'
                   AND a.role='manager' AND a.status='running' AND i.kind='start'
                 AND EXISTS(SELECT 1 FROM events e WHERE e.task_id=i.task_id AND e.task_rev=i.rev
                   AND e.task_gen=i.gen AND e.attempt_id=i.attempt_id AND e.runtime_id=i.source_runtime_id
                   AND e.kind='turn.completed' AND e.source='runtime')
                 ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1",
                [task_id], |row| row.get(0),
            ).optional().map_err(sql_error!())?;
        let Some(start) = start else {
            return Ok(Vec::new());
        };
        let scope = serde_json::from_str(&start).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored manager scope is invalid",
            )
        })?;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, task_id)?;
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::ManagerFinished {
                    scope,
                    stop_op_id: stop_id.to_owned(),
                },
            )?;
            persist_task_execution_transition_tx(tx, &transition, None, now)
        })
    }

    pub fn task_manager_start_receipt(
        &mut self,
        principal: &str,
        request: &TaskManagerStartRequest,
    ) -> Result<Option<TaskManagerStartResponse>> {
        self.ensure_committed_reads()?;
        request.validate()?;
        let digest = canonical::digest_serializable(request)?;
        let Some(fence) = self.remote_fence() else {
            return Ok(super::tasks::replay::<TaskManagerAdmission>(
                &self.connection,
                &request.id,
                principal,
                "task.manager.start",
                &digest,
            )?
            .map(|record| record.response));
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Internal, "Manager assignment encoding failed"))?;
        fence.verify_tx(
            &tx,
            "task.manager.start",
            super::tasks::RemoteScope::Task(&payload),
        )?;
        let result = fence
            .replay::<TaskManagerAdmission>(&tx, &request.id, "task.manager.start", &digest)?
            .map(|record| record.response);
        tx.commit().map_err(sql_error!())?;
        Ok(result)
    }

    pub fn admit_task_manager(
        &mut self,
        caller: Option<&str>,
        request: &TaskManagerStartRequest,
        input: &TaskClaimInput,
        now: i64,
    ) -> Result<Change<TaskManagerStartResponse>> {
        request.validate()?;
        validate_ulid(&input.op_id)?;
        let digest = canonical::digest_serializable(request)?;
        let explicit = caller.is_some();
        let principal = caller.unwrap_or(TASK_MANAGER_CONTROLLER);
        super::tasks::RemoteFence::refuse_unfenced(principal)?;
        let remote = self.remote_fence();
        self.task_write(|tx| {
            let payload = serde_json::to_value(request)
                .map_err(|_| Error::new(ErrorCode::Internal, "Manager assignment encoding failed"))?;
            let remote_project = remote
                .as_ref()
                .map(|fence| {
                    fence.verify_tx(
                        tx,
                        "task.manager.start",
                        super::tasks::RemoteScope::Task(&payload),
                    )
                })
                .transpose()?;
            let replayed = if let Some(fence) = &remote {
                fence.replay::<TaskManagerAdmission>(
                    tx,
                    &request.id,
                    "task.manager.start",
                    &digest,
                )?
            } else {
                super::tasks::replay::<TaskManagerAdmission>(
                    tx,
                    &request.id,
                    principal,
                    "task.manager.start",
                    &digest,
                )?
            };
            if let Some(record) = replayed {
                return Ok(Change { value: record.response, events: Vec::new() });
            }
            if let Some(verified) = &remote_project {
                verified.require_fresh_tx(tx)?;
            }
            validate_id_age(&request.id, now)?;
            let receipt_principal = remote
                .as_ref()
                .map_or_else(|| principal.to_owned(), |fence| fence.receipt_principal());
            let remote = remote.zip(remote_project.map(|verified| verified.primary_project));
            if super::command_binding(tx, &request.id)?.is_some() || super::write_exists(tx, &request.id)? {
                return Err(Error::new(ErrorCode::IdConflict, "Manager assignment id is already bound"));
            }
            super::ensure_no_digest_id(tx, &request.id, "Manager assignment id is already bound to a digest")?;
            let state = load_task_execution_state_on(tx, &request.task_id)?;
            if state.rev != request.expected_rev {
                return Err(Error::new(ErrorCode::StaleRevision, "Task revision changed before manager admission"));
            }
            let candidate = manager_candidate_on(tx, &request.task_id, explicit)?.ok_or_else(|| {
                Error::new(ErrorCode::Conflict, "Task already has a manager or pending plan, or cannot start planning")
            })?;
            let (workflow_rev, workflow) = manager_workflow_on(tx)?;
            let authority = match &remote {
                Some((fence, _)) => TaskManagerAuthority::remote(fence),
                None => task_manager_authority_on(tx, principal, &candidate.project_id, workflow_rev)?,
            };
            let mut blocker = input.external_blockers.first().cloned();
            let mut events = Vec::new();
            let mut attempt = None;
            let route = input.route_binding.as_ref().zip(input.qualification_binding.as_ref());
            let needs_owner = manager_claim_needs_owner(&workflow, &authority);
            if needs_owner {
                blocker = Some(manager_blocker(ClaimBlockerReason::Definition, &candidate.task_id,
                    "The claim Gate requires an explicit Owner manager assignment"));
            } else if let Some((route, qualification)) = route {
                blocker = role_route_admission_blocker_on(tx, &candidate.project_id, route, qualification, None)?;
                if blocker.is_none() {
                    let ordinal: i64 = db!(tx.query_row(
                        "SELECT COALESCE(MAX(n),0) FROM task_attempts WHERE task_id=?1 AND role='manager'",
                        [&candidate.task_id], |row| row.get(0),
                    ));
                    let admitted = TaskAttempt {
                        id: request.id.clone(), task: candidate.task_id.clone(), role: AttemptRole::Manager,
                        n: ordinal.checked_add(1).ok_or_else(|| Error::new(ErrorCode::Unavailable, "Manager Attempt number exhausted"))?,
                        r#gen: state.r#gen, authorized_rev: state.rev,
                        route_binding: route.clone(), status: AttemptStatus::Starting, native_work: NativeWorkEvidence::NotObserved,
                        deadline_ms: now.saturating_add(i64::try_from(workflow.limits.claim_ttl_min).unwrap_or(i64::MAX).saturating_mul(60_000)),
                        independence: None,
                    };
                    events.extend(admit_auxiliary_attempt_tx(tx, &state, admitted.clone(), &input.op_id, qualification, now)?);
                    super::tasks::clear_task_plan_readiness_tx(tx, &candidate.task_id)?;
                    events.push(insert_daemon_event(tx, now, "task.manager_admitted", "task", None, None,
                        json!({"task_id":candidate.task_id,"rev":state.rev,"gen":state.r#gen,"attempt_id":admitted.id}))?);
                    attempt = Some(admitted);
                }
            } else if blocker.is_none() {
                blocker = Some(manager_blocker(ClaimBlockerReason::Definition, &candidate.project_id,
                    "The Task Project needs a qualified manager route"));
            }
            sync_manager_admission_wait(tx, &candidate.task_id, needs_owner, blocker.as_ref(), now)?;
            let response = TaskManagerStartResponse {
                id: request.id.clone(), task_id: candidate.task_id, rev: state.rev, attempt, claim_blocker: blocker,
            };
            if explicit {
                // A caller's ID is reserved for every write path.
                super::insert_write_tx(
                    tx, &request.id, &receipt_principal, "task.manager.start", &digest, "null", now
                )?;
            }
            if explicit || response.attempt.is_some() {
                super::tasks::insert_task_admission_tx(
                    tx, &request.id, &receipt_principal, "task.manager.start", &digest, &response.task_id,
                    &TaskManagerAdmission { response: response.clone(), authority }, now,
                )?;
            }
            if let Some((fence, project)) = &remote {
                let outcome = json!({"task_id": &response.task_id, "attempt_id": response.attempt.as_ref().map(|attempt| &attempt.id), "claim_blocked": response.claim_blocker.is_some()});
                events.push(fence.audit_tx(tx, now, &request.id, "task.manager.start", project, outcome)?);
            }
            Ok(Change { value: response, events })
        })
    }

    pub fn claim_task(
        &mut self,
        input: &TaskClaimInput,
        now: i64,
    ) -> Result<Change<TaskClaimOutcome>> {
        validate_ulid(&input.op_id)?;
        validate_ulid(&input.attempt_id)?;
        let digest = canonical::digest_serializable(input)?;
        self.ensure_committed_reads()?;
        if let Some(value) = super::tasks::replay_with(
            &self.connection,
            &input.op_id,
            "task-scheduler",
            "task.claim",
            &digest,
            decode_legacy_task_claim_value,
        )? {
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        self.task_write(|tx| Self::claim_task_tx(tx, input, now, &digest))
    }

    /// Replay an identical Task adoption or refuse a native session already
    /// retained by a Swarm Agent or Task Attempt. The write path repeats this
    /// check under its transaction before creating any Task state.
    pub fn task_adoption_receipt(
        &self,
        principal: &str,
        request: &TaskAdoptRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Option<TaskAdoptResponse>> {
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the Owner can adopt an external Task session",
            ));
        }
        request.validate()?;
        self.ensure_committed_reads()?;
        let digest = canonical::digest_serializable(request)?;
        if let Some(receipt) =
            Self::external_adoption_receipt_on(&self.connection, &request.id, &digest)?
        {
            return Ok(Some(receipt));
        }
        let admission =
            TaskAdmission::prepare(principal, &request.id, "task.adopt", request, secrets, now)?;
        if let Some(mut receipt) = admission.replay_on(&self.connection)? {
            Self::resolve_adoption_cancellation(&self.connection, &mut receipt)?;
            return Ok(Some(receipt));
        }
        Self::require_external_session_unmanaged(
            &self.connection,
            &request.native.native_scope,
            &request.native.native_ref,
        )?;
        Ok(None)
    }

    /// Fence adopted Task admission against Project registration changes both
    /// before Workspace preparation and at the Store's final start checks.
    pub fn require_task_adoption_project(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        self.ensure_committed_reads()?;
        Self::require_task_adoption_project_on(&self.connection, scope)
    }

    /// Atomically creates a direct Task, claims its first Attempt, binds the
    /// exact observed native session and writes the idempotent adoption receipt.
    #[expect(
        clippy::too_many_arguments,
        reason = "Task adoption binds the exact external session, accepted Project and claim admission"
    )]
    pub fn adopt_external_task(
        &mut self,
        principal: &str,
        request: &TaskAdoptRequest,
        claim: &TaskClaimInput,
        accepted_project: &ProjectRegistrationView,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskAdoptResponse>> {
        self.adopt_external_task_inner(
            principal,
            request,
            claim,
            accepted_project,
            scope_admission,
            secrets,
            now,
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Task adoption replay shares the exact admission transaction and fences"
    )]
    fn adopt_external_task_inner(
        &mut self,
        principal: &str,
        request: &TaskAdoptRequest,
        claim: &TaskClaimInput,
        accepted_project: &ProjectRegistrationView,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
        replay_adopt_outcome: Option<&str>,
    ) -> Result<Change<TaskAdoptResponse>> {
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the Owner can adopt an external Task session",
            ));
        }
        request.validate()?;
        validate_ulid(&claim.op_id)?;
        validate_ulid(&claim.attempt_id)?;
        if claim.task_id != request.id
            || claim.expected_rev != 1
            || claim.op_id == request.id
            || claim
                .route_binding
                .as_ref()
                .is_none_or(|binding| binding.route_id != request.route_id)
            || accepted_project.id != request.definition.project_id
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task adoption claim, route or accepted Project does not match the request",
            ));
        }
        self.ensure_committed_reads()?;
        let admission =
            TaskAdmission::prepare(principal, &request.id, "task.adopt", request, secrets, now)?;
        let admission = match replay_adopt_outcome {
            Some(outcome) => admission.with_replay_adopt_outcome(outcome),
            None => admission,
        };
        let request_digest = canonical::digest_serializable(request)?;
        let claim_digest = canonical::digest_serializable(claim)?;
        self.task_write(|tx| {
            let mut change = if let Some(receipt) =
                Self::external_adoption_receipt_on(tx, &request.id, &request_digest)?
            {
                Change {
                    value: receipt,
                    events: Vec::new(),
                }
            } else {
                admission.commit_with(tx, |tx, _payload| {
                Self::require_external_session_unmanaged(
                    tx,
                    &request.native.native_scope,
                    &request.native.native_ref,
                )?;
                let current_project = super::projects::project_registration_tx(
                    tx,
                    &request.definition.project_id,
                )?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Project is not registered"))?;
                if !Self::same_adoption_project(&current_project, accepted_project) {
                    return Err(Error::new(
                        ErrorCode::StaleRevision,
                        "Task Project registration changed after adoption preflight",
                    ));
                }
                let (workflow_rev, workflow) = super::tasks::accepted_task_workflow(tx)?;
                let create = TaskCreateRequest {
                    id: request.id.clone(),
                    definition: request.definition.clone(),
                };
                let created = super::tasks::create_task_definition_tx(
                    tx,
                    &create,
                    Ok(super::definitions::AcceptedWorkflowPolicy {
                        workflow_rev,
                        review: workflow.review,
                    }),
                    scope_admission,
                    now,
                )?;
                let (routes_rev, route) = admission_gate::selected_for_task_on(
                    tx, &request.id, &request.definition.project_id,
                )?.ok_or_else(|| Error::new(ErrorCode::ProfileError, "No Task executor route is selected"))?;
                let binding = claim.route_binding.as_ref().ok_or_else(|| {
                    Error::new(ErrorCode::ScopeMismatch, "Task adoption requires a bound route")
                })?;
                if routes_rev != binding.routes_rev
                    || route.id != binding.route_id
                    || route.qualification_profile() != binding.process_profile_id
                    || route.legacy_profile.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::StaleRevision,
                        "The selected Task route changed after adoption preflight",
                    ));
                }
                let claim_change = Self::claim_task_tx(tx, claim, now, &claim_digest)?;
                let Some(attempt) = claim_change.value.attempt.as_ref() else {
                    // The claim opened an Owner gate instead of admitting an
                    // Attempt: keep the Task, gate and session binding and
                    // wait for approval. Anything else without an Attempt is
                    // still a conflict.
                    if Self::claim_task_gate_on(tx, &request.id)?.is_none() {
                        let detail = claim_change
                            .value
                            .claim_blocker
                            .as_ref()
                            .and_then(|blocker| blocker.detail.as_deref())
                            .unwrap_or(
                                "Task claim admission is waiting for an Owner gate or blocker",
                            );
                        return Err(Error::new(ErrorCode::Conflict, detail));
                    }
                    let response = TaskAdoptResponse {
                        id: request.id.clone(),
                        task_id: request.id.clone(),
                        attempt_id: None,
                        start_id: None,
                        state: TaskAdoptionState::Pending,
                    };
                    tx.execute(
                        "INSERT INTO task_adoption_pending(
                            adoption_id,task_id,request_digest,native_scope,native_ref,
                            project_id,project_revision,project_checkout,project_common_dir,
                            claim_input_json,created_at,updated_at
                         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?11)",
                        params![
                            request.id,
                            request.id,
                            request_digest,
                            request.native.native_scope,
                            request.native.native_ref,
                            accepted_project.id,
                            accepted_project.revision,
                            accepted_project.checkout,
                            accepted_project.repo_common_dir,
                            encode_json(claim)?,
                            now,
                        ],
                    )
                    .map_err(sql_error!())?;
                    return Ok(TaskAdmissionOutcome {
                        task_id: created.task_id.clone(),
                        receipt: super::tasks::admission_response(&response)?,
                        response,
                        event_kind: "task.adoption_pending",
                        events: claim_change.events,
                        requeue: false,
                    });
                };
                if &attempt.route_binding != binding
                    || attempt.task != request.id
                    || attempt.r#gen != 1
                    || claim_change.value.task.task_id != request.id
                    || claim_change.value.task.status != TaskStatus::Claimed
                {
                    return Err(Error::new(
                        ErrorCode::ScopeMismatch,
                        "Task claim did not admit the selected route and Attempt",
                    ));
                }
                let response = TaskAdoptResponse {
                    id: request.id.clone(),
                    task_id: request.id.clone(),
                    attempt_id: Some(attempt.id.clone()),
                    start_id: Some(claim.op_id.clone()),
                    state: TaskAdoptionState::Admitted,
                };
                tx.execute(
                    "INSERT INTO task_adoption_receipts(
                        task_id,gen,attempt_id,adoption_id,start_op_id,request_digest,native_scope,native_ref,
                        project_id,project_revision,project_checkout,project_common_dir,
                        claim_input_json,state,created_at,updated_at
                     ) VALUES (?1,?2,?3,?1,?4,?5,?6,?7,?8,?9,?10,?11,?12,'admitted',?13,?13)",
                    params![
                        response.task_id,
                        attempt.r#gen,
                        attempt.id,
                        claim.op_id,
                        request_digest,
                        request.native.native_scope,
                        request.native.native_ref,
                        accepted_project.id,
                        accepted_project.revision,
                        accepted_project.checkout,
                        accepted_project.repo_common_dir,
                        encode_json(claim)?,
                        now,
                    ],
                )
                .map_err(sql_error!())?;
                Ok(TaskAdmissionOutcome {
                    task_id: created.task_id,
                    receipt: super::tasks::admission_response(&response)?,
                    response,
                    event_kind: "task.adopted",
                    events: claim_change.events,
                    requeue: false,
                })
                })?
            };
            if replay_adopt_outcome.is_some() && change.value.state != TaskAdoptionState::Pending {
                let (Some(start_id), Some(attempt_id)) =
                    (change.value.start_id.as_deref(), change.value.attempt_id.as_deref())
                else {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Restored Task adoption has no bound start intent",
                    ));
                };
                let changed = tx
                    .execute(
                        "UPDATE task_runtime_intents SET state='unknown',updated_at=?4
                         WHERE op_id=?1 AND task_id=?2 AND gen=?3 AND attempt_id=?5
                           AND kind='start' AND state IN ('planned','sending','unknown','applied')",
                        params![start_id, request.id, 1, now, attempt_id,],
                    )
                    .map_err(sql_error!())?;
                if changed != 1 {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Restored Task adoption has no original start intent",
                    ));
                }
            }
            if replay_adopt_outcome.is_none() {
                Self::resolve_adoption_cancellation(tx, &mut change.value)?;
            }
            Ok(change)
        })
    }

    /// Resolve the live outcome of a cancelled pre-claim adoption after its
    /// reservation was released. The historical admission stays as recorded.
    fn resolve_adoption_cancellation(
        connection: &Connection,
        receipt: &mut TaskAdoptResponse,
    ) -> Result<()> {
        if receipt.state == TaskAdoptionState::Pending
            && db!(connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='cancelled')",
                [&receipt.task_id],
                |row| row.get::<_, bool>(0),
            ))
        {
            receipt.state = TaskAdoptionState::Cancelled;
        }
        Ok(())
    }

    /// Reapply a Task adoption control frame without starting another process.
    /// The original Attempt, session receipt and event transition are restored;
    /// its start intent is reset to unknown for exact-op readback after boot.
    pub(super) fn restore_external_task_adoption(
        &mut self,
        request: &TaskAdoptRequest,
        claim: &TaskClaimInput,
        secrets: &core::SecretPolicy,
        now: i64,
        replay_adopt_outcome: &str,
    ) -> Result<()> {
        request.validate()?;
        self.ensure_committed_reads()?;
        let project = super::projects::project_registration_tx(
            &self.connection,
            &request.definition.project_id,
        )?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Project is not registered"))?;
        self.adopt_external_task_inner(
            "owner",
            request,
            claim,
            &project,
            Ok(()),
            secrets,
            now,
            Some(replay_adopt_outcome),
        )?;
        Ok(())
    }

    pub(super) fn adoption_control_claim_on(
        connection: &Connection,
        id: &str,
    ) -> Result<TaskClaimInput> {
        let bound: Option<(String, i64, String, String, String)> = connection
            .query_row(
                "SELECT task_id,gen,attempt_id,start_op_id,claim_input_json
                 FROM task_adoption_receipts WHERE adoption_id=?1",
                [id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some((task_id, generation, attempt_id, start_op_id, raw)) = bound {
            let claim: TaskClaimInput = serde_json::from_str(&raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task adoption claim input is invalid",
                )
            })?;
            validate_ulid(&claim.op_id)?;
            validate_ulid(&claim.attempt_id)?;
            if claim.task_id != task_id
                || claim.task_id != id
                || claim.expected_rev != 1
                || generation != 1
                || claim.attempt_id != attempt_id
                || claim.op_id != start_op_id
                || claim.op_id == id
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task adoption claim input has an invalid start binding",
                ));
            }
            return Ok(claim);
        }
        let pending: Option<(String, String)> = connection
            .query_row(
                "SELECT task_id,claim_input_json FROM task_adoption_pending WHERE adoption_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((task_id, raw)) = pending else {
            return Err(Error::new(
                ErrorCode::NotFound,
                "Task adoption claim input is missing",
            ));
        };
        let claim: TaskClaimInput = serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored Task adoption claim input is invalid",
            )
        })?;
        validate_ulid(&claim.op_id)?;
        validate_ulid(&claim.attempt_id)?;
        if claim.task_id != task_id
            || claim.task_id != id
            || claim.expected_rev != 1
            || claim.op_id == id
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Stored Task adoption claim input has an invalid start binding",
            ));
        }
        Ok(claim)
    }

    fn external_adoption_receipt_on(
        connection: &Connection,
        id: &str,
        digest: &[u8],
    ) -> Result<Option<TaskAdoptResponse>> {
        let row = connection
            .query_row(
                "SELECT request_digest,task_id,attempt_id,start_op_id,state
             FROM task_adoption_receipts WHERE adoption_id=?1",
                [id],
                |row| {
                    let state: String = row.get(4)?;
                    let state = match state.as_str() {
                        "refused" => TaskAdoptionState::Refused,
                        _ => TaskAdoptionState::Admitted,
                    };
                    Ok((
                        row.get::<_, Vec<u8>>(0)?,
                        TaskAdoptResponse {
                            id: id.to_owned(),
                            task_id: row.get(1)?,
                            attempt_id: row.get(2)?,
                            start_id: row.get(3)?,
                            state,
                        },
                    ))
                },
            )
            .optional()
            .map_err(sql_error!())?;
        match row {
            Some((prior, receipt)) if prior == digest => return Ok(Some(receipt)),
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task adoption ID is already bound to another request",
                ));
            }
            None => {}
        }
        let pending: Option<(Vec<u8>, String)> = connection
            .query_row(
                "SELECT request_digest,task_id FROM task_adoption_pending WHERE adoption_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        match pending {
            Some((prior, task_id)) if prior == digest => Ok(Some(TaskAdoptResponse {
                id: id.to_owned(),
                task_id,
                attempt_id: None,
                start_id: None,
                state: TaskAdoptionState::Pending,
            })),
            Some(_) => Err(Error::new(
                ErrorCode::IdConflict,
                "Task adoption ID is already bound to another request",
            )),
            None => Ok(None),
        }
    }

    fn claim_task_tx(
        tx: &Transaction<'_>,
        input: &TaskClaimInput,
        now: i64,
        digest: &[u8],
    ) -> Result<Change<TaskClaimOutcome>> {
        if let Some(value) = super::tasks::replay_with(
            tx,
            &input.op_id,
            "task-scheduler",
            "task.claim",
            digest,
            decode_legacy_task_claim_value,
        )? {
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        validate_id_age(&input.op_id, now)?;
        let current = load_task_execution_state_on(tx, &input.task_id)?;
        if current.rev != input.expected_rev
            || !(current.status == TaskStatus::Ready
                || current.status == TaskStatus::Held
                    && current.held_reason.as_deref() == Some(admission_gate::CLAIM_WAIT))
        {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task changed before claim admission",
            ));
        }
        let mut state = current.clone();
        state.status = TaskStatus::Ready;
        state.held_reason = None;
        let summary = super::tasks::task_summary(tx, &input.task_id)?;
        let mut gate_events = Vec::new();
        let replacement = admission_gate::refresh_replacement_for_claim_tx(
            tx,
            &summary,
            input,
            now,
            &mut gate_events,
        )?;
        if !gate_events.is_empty() && replacement.is_none() {
            return finish_waiting_claim(tx, input, gate_events);
        }
        let released_prior = replacement
            .as_ref()
            .map(|replacement| replacement.prior_attempt_id());
        let definition_json: String = tx
            .query_row(
                "SELECT definition FROM export_pending WHERE task_id=?1 AND rev=?2",
                params![input.task_id, input.expected_rev],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task definition revision is missing",
                )
            })?;
        let definition: TaskDefinition = serde_json::from_str(&definition_json).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "stored Task definition is invalid",
            )
        })?;
        let mismatched_adoption_route = if let Some(binding) = input.route_binding.as_ref() {
            Self::pending_adoption_claim_on(tx, &input.task_id)?
                .filter(|retained| Self::adoption_route_mismatch(retained, binding))
                .map(|_| &binding.route_id)
        } else {
            None
        };
        let mut blockers = Vec::new();
        let launch = super::tasks::task_launch_binding_on(tx, &input.task_id)?;
        if let Some(launch) = &launch {
            let project = super::projects::project_registration_tx(tx, &definition.project_id)?;
            if project
                .as_ref()
                .is_none_or(|project| !launch.matches_project(project))
            {
                push_blocker(
                    &mut blockers,
                    ClaimBlockerReason::Definition,
                    vec![definition.project_id.clone()],
                    "The Project checkout differs from the Task launch binding.",
                    None,
                );
            }
        }
        if let Some(route) = mismatched_adoption_route {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::RouteQualification,
                vec![route.clone()],
                "The adopted session belongs to a different harness or account than the selected route.",
                None,
            );
        }
        blockers.extend_from_slice(&input.external_blockers);
        let adoption_not_owned: bool = tx
            .query_row(
                "SELECT EXISTS(
         SELECT 1 FROM task_adoption_receipts ar
         WHERE ar.task_id=?1 AND (
             ar.state='refused'
             OR NOT EXISTS (
                 SELECT 1 FROM task_attempt_custody c
                 WHERE c.task_id=ar.task_id AND c.gen=ar.gen AND c.attempt_id=ar.attempt_id
                   AND c.native_scope=ar.native_scope AND c.native_ref=ar.native_ref
             )
         )
     )",
                [&input.task_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if adoption_not_owned {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Definition,
                vec![input.task_id.clone()],
                "The adopted native session has no settled Swarm-owned binding; the Owner must reconcile the original start/readback or cancel this Task",
                None,
            );
        }
        if definition.mode != TaskMode::Direct {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Definition,
                vec![input.task_id.clone()],
                "Automatic executor claim requires a direct Task",
                None,
            );
        }
        if definition.project_id.is_empty()
            || super::tasks::require_registered_task_project(tx, &definition.project_id).is_err()
        {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Definition,
                vec![input.task_id.clone()],
                "Task Project is unbound or no longer registered",
                None,
            );
        }
        if state.current_attempt.as_ref().is_some_and(|attempt| {
            !matches!(attempt.status, AttemptStatus::Stopped)
                && !(attempt.status == AttemptStatus::Lost
                    && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent)
                && !(matches!(attempt.status, AttemptStatus::Lost | AttemptStatus::Parked)
                    && released_prior == Some(attempt.id.as_str()))
        }) {
            let attempt_id = state
                .current_attempt
                .as_ref()
                .map(|attempt| attempt.id.clone())
                .unwrap_or_default();
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::PriorCustody,
                vec![attempt_id],
                "Prior Task Attempt custody is still active or unknown",
                None,
            );
        }
        for dependency in &definition.depends {
            let status: Option<String> = tx
                .query_row(
                    "SELECT status FROM tasks WHERE id=?1",
                    [dependency],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if status.as_deref() != Some("done") {
                push_blocker(
                    &mut blockers,
                    ClaimBlockerReason::Dependencies,
                    vec![dependency.clone()],
                    "Task dependency must finish before this Task can start",
                    None,
                );
            }
        }
        let scope_blockers = task_writer_scope_blockers_on(tx, &input.task_id, &definition)?;
        if !scope_blockers.is_empty() {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Scope,
                scope_blockers,
                "Task scope overlaps active Task work",
                None,
            );
        }
        let active_agent_scopes: Vec<(i64, i64, String, i64)> = {
            let mut statement = tx
                .prepare(
                    "SELECT a.id,a.generation,c.glob,c.expires_at FROM agents a JOIN claims c
         ON c.agent=a.id AND c.generation=a.generation
         JOIN project_registrations pr ON pr.id=?1 AND pr.checkout=a.project
         WHERE c.expires_at>?2 AND a.archived=0 AND a.observe_only=0",
                )
                .map_err(sql_error!())?;
            statement
                .query_map(params![definition.project_id, now], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })
                .map_err(sql_error!())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?
        };
        let mut agent_scope_blockers = Vec::new();
        let mut next_scope_expiry: Option<i64> = None;
        for (agent, generation, glob, expires_at) in active_agent_scopes {
            if definition
                .scope
                .iter()
                .any(|scope| eliot_core::api::claim_globs_overlap(scope, &glob).unwrap_or(true))
            {
                agent_scope_blockers.push(format!("agent:{agent}#{generation}"));
                next_scope_expiry =
                    Some(next_scope_expiry.map_or(expires_at, |prior| prior.min(expires_at)));
            }
        }
        if !agent_scope_blockers.is_empty() {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Scope,
                agent_scope_blockers,
                "Task scope overlaps an active Agent writer",
                next_scope_expiry,
            );
        }
        if definition.kind == core::api::TaskKind::Change
            && let Some(pressure) = integration_queue_pressure_on(tx, &definition.project_id, now)?
        {
            // Name the counted Tasks in the detail only: blocking IDs key the
            // Owner notice, and the lane changes far more often than its cause.
            let detail = format!(
                "This repository has {} change candidates in checking, review or queued ({}); \
                 admission resumes below max(2, {} merges in the last hour)",
                pressure.count,
                pressure.candidates.join(", "),
                pressure.merged_last_hour
            );
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::QueuePressure,
                Vec::new(),
                &detail,
                Some(now.saturating_add(QUEUE_PRESSURE_RECHECK_MS)),
            );
        }
        let route_ok = match (&input.route_binding, &input.qualification_binding) {
            (Some(route), Some(qualification)) => {
                let current_route = admission_gate::selected_for_task_on(
                    tx,
                    &input.task_id,
                    &definition.project_id,
                )?;
                current_route.is_some_and(|(_, current)| {
                    current.id == route.route_id
                        && current.harness == route.harness
                        && current.model == route.model
                        && current.account == route.account_id
                }) && launch
                    .as_ref()
                    .map_or(Ok(true), |launch| launch.matches_route(route))?
                    && admission_gate::qualified_binding_matches(tx, route, qualification)?
            }
            _ => false,
        };
        if !route_ok && input.route_binding.is_none() && input.qualification_binding.is_none() {
            if input.external_blockers.is_empty() {
                push_blocker(
                    &mut blockers,
                    ClaimBlockerReason::Definition,
                    vec![definition.project_id.clone()],
                    "No selected executor route is available for this Task Project",
                    None,
                );
            }
        } else if !route_ok {
            let refusal = if let Some(binding) = input.qualification_binding.as_ref() {
                definitions::latest_qualification(tx, &binding.target.route_id)?
                    .filter(|qualification| qualification.binding == *binding)
                    .and_then(|qualification| qualification.refusal)
            } else {
                None
            };
            let detail = refusal
                .and_then(|refusal| serde_json::to_value(refusal).ok())
                .and_then(|value| {
                    value
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .map(|reason| format!("Route qualification refused: {reason}"))
                .unwrap_or_else(|| "Selected executor route is stale or unqualified".into());
            let ids = input
                .qualification_binding
                .as_ref()
                .map(|binding| vec![binding.target.route_id.clone()])
                .unwrap_or_default();
            blockers.retain(|blocker| {
                blocker.reason != ClaimBlockerReason::RouteQualification
                    || blocker.blocking_ids != ids
            });
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::RouteQualification,
                ids,
                &detail,
                None,
            );
        }
        if route_ok
            && let Some(route) = input.route_binding.as_ref()
            && let Some(blocker) = task_account_blocker_on(tx, route, None)?
        {
            blockers.push(blocker);
        }
        blockers.sort_by(|left, right| {
            (left.reason as u8, &left.blocking_ids).cmp(&(right.reason as u8, &right.blocking_ids))
        });
        blockers.dedup_by(|left, right| {
            left.reason == right.reason && left.blocking_ids == right.blocking_ids
        });
        let (workflow_rev, workflow) = match definitions::workflow_head(tx) {
            Ok((rev, workflow)) => (Some(rev), workflow),
            Err(error) if definitions::is_definition_decode_failure(&error) => (None, None),
            Err(error) => return Err(error),
        };
        if workflow.is_none() {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Definition,
                vec![input.task_id.clone()],
                "Accepted workflow policy is unavailable",
                None,
            );
        }
        let owner_gate = workflow
            .as_ref()
            .is_some_and(|workflow| workflow.gate.claim == "owner");
        let gate = admission_gate::refresh_claim_gate_tx(
            tx,
            &summary,
            workflow_rev.unwrap_or_default(),
            owner_gate,
            input,
            now,
            &mut gate_events,
        )?;
        if owner_gate
            && blockers.is_empty()
            && !gate
                .as_ref()
                .map(|gate| admission_gate::approved_claim_matches(gate, input))
                .transpose()?
                .unwrap_or(false)
        {
            if gate.is_none() {
                gate_events.push(admission_gate::open_claim_gate_tx(
                    tx,
                    &summary,
                    input,
                    workflow_rev.unwrap_or_default(),
                    now,
                )?);
            }
            return finish_waiting_claim(tx, input, gate_events);
        }
        let claim_ttl_min = workflow.map(|workflow| workflow.limits.claim_ttl_min);
        let claim_deadline_ms = now.saturating_add(
            i64::try_from(claim_ttl_min.unwrap_or(0))
                .unwrap_or(0)
                .saturating_mul(60_000),
        );
        let facts = ClaimFacts {
            task_id: input.task_id.clone(),
            expected_rev: input.expected_rev,
            next_gen: state.r#gen.saturating_add(1),
            attempt_id: input.attempt_id.clone(),
            op_id: input.op_id.clone(),
            now_ms: now,
            claim_deadline_ms,
            route_binding: input.route_binding.clone(),
            released_prior_attempt_id: released_prior.map(str::to_owned),
            blockers: blockers.clone(),
        };
        let mut transition = reduce_task_execution(&state, &TaskExecutionEvent::Claim(facts))?;
        if gate.is_some() {
            if transition.state.status == TaskStatus::Claimed {
                admission_gate::write_claim_gate_tx(tx, &input.task_id, None)?;
            } else {
                transition.state = current.clone();
            }
        }
        if replacement.is_some() && transition.state.status == TaskStatus::Claimed {
            admission_gate::consume_replacement_gate_tx(tx, &input.task_id)?;
        }
        let primary = transition.facts.iter().find_map(|fact| match fact {
            TaskExecutionFact::ClaimRefused { blockers } => blockers.first().cloned(),
            _ => None,
        });
        let prior = latest_claim_blocker(tx, &transition.state)?;
        let changed_blocker = primary
            .as_ref()
            .is_some_and(|blocker| !same_blocker(prior.as_ref(), blocker));
        let blocker_transition = if let Some(blocker) = primary.as_ref() {
            Some(TaskClaimBlockerTransition {
                task_id: input.task_id.clone(),
                project_id: summary.project_id.clone(),
                transition_key: if changed_blocker {
                    input.op_id.clone()
                } else {
                    prior
                        .as_ref()
                        .map(|v| v.transition_key.clone())
                        .unwrap_or_else(|| input.op_id.clone())
                },
                reason: blocker.reason,
                blocking_ids: blocker.blocking_ids.clone(),
                detail: blocker.detail.clone(),
                retry_at_ms: blocker.retry_at_ms,
                changed_at_ms: if changed_blocker {
                    now
                } else {
                    prior.as_ref().map(|v| v.changed_at_ms).unwrap_or(now)
                },
                next_step: if mismatched_adoption_route.is_some() {
                    "Swarm needs a route that can resume the adopted session before claiming."
                        .into()
                } else {
                    blocker_next_step(blocker)
                },
                owner_action: if mismatched_adoption_route.is_some() {
                    Some("Restore a route for the original harness and account, or cancel the Task and adopt again.".into())
                } else {
                    blocker_owner_action(blocker.reason)
                },
            })
        } else {
            None
        };
        let gate_authority = (transition.state.status == TaskStatus::Claimed)
            .then(|| {
                admission_gate::claim_authority(
                    tx,
                    &summary,
                    workflow_rev.unwrap_or_default(),
                    input,
                    gate.as_ref(),
                    replacement,
                )
            })
            .transpose()?;
        let value = TaskClaimOutcome {
            task: TaskMutationResponse {
                id: input.op_id.clone(),
                task_id: input.task_id.clone(),
                rev: transition.state.rev,
                status: transition.state.status,
                held_reason: transition.state.held_reason.clone(),
                plan_ready: summary.plan_ready,
                edit_disposition: None,
            },
            attempt: transition.state.current_attempt.clone(),
            claim_blocker: primary,
            claim_blockers: blockers,
            new_blocker_notice: changed_blocker
                .then(|| blocker_transition.clone())
                .flatten(),
            blocker_transition,
            facts: transition.facts.clone(),
            gate_authority,
        };
        let mut events = if transition.state != current {
            if let Some(workflow_rev) = workflow_rev {
                super::tasks::pin_task_workflow_tx(tx, &input.task_id, workflow_rev)?;
            }
            persist_task_execution_transition_tx(
                tx,
                &transition,
                input.qualification_binding.as_ref(),
                now,
            )?
        } else {
            Vec::new()
        };
        if transition.state.status == TaskStatus::Claimed
            && let Some(attempt) = transition.state.current_attempt.as_ref()
        {
            Self::admit_pending_task_adoption_tx(tx, input, attempt.r#gen, now)?;
        }
        super::tasks::insert_task_admission_tx(
            tx,
            &input.op_id,
            "task-scheduler",
            "task.claim",
            digest,
            &input.task_id,
            &value,
            now,
        )?;
        if let Some(blocker) = value.claim_blocker.as_ref() {
            events.clear();
            // The refusal replaces the automatic-claim wait after Gate approval.
            let key = if gate
                .as_ref()
                .is_some_and(|gate| gate.view.state == core::api::TaskGateState::Approved)
            {
                format!("task:{}", input.task_id)
            } else {
                format!("task-claim:{}", input.task_id)
            };
            if changed_blocker {
                events.push(insert_daemon_event(
                    tx,
                    now,
                    "task.claim_blocked",
                    "task",
                    None,
                    None,
                    json!(blocker),
                )?);
                coordination::sync_owner_wait_tx(tx, &key, None, now)?;
            }
            let transition = value.blocker_transition.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::Internal,
                    "Task blocker transition was not persisted",
                )
            })?;
            let wait = core::api::OwnerWait {
                reason: format!("task_claim_blocked_{}", enum_text(blocker.reason)?),
                next_step: transition.next_step.clone(),
                next_at_ms: transition.retry_at_ms,
                owner_action: transition.owner_action.clone(),
            };
            coordination::sync_owner_wait_tx(tx, &key, Some(&wait), now)?;
        }
        events.splice(0..0, gate_events);
        Ok(Change { value, events })
    }

    /// Retained adoption claim for a gate-waiting Task, if any.
    fn pending_adoption_claim_on(
        tx: &Transaction<'_>,
        task: &str,
    ) -> Result<Option<TaskClaimInput>> {
        let raw: Option<String> = tx
            .query_row(
                "SELECT claim_input_json FROM task_adoption_pending WHERE task_id=?1",
                [task],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        raw.map(|raw| {
            serde_json::from_str(&raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task adoption claim input is invalid",
                )
            })
        })
        .transpose()
    }

    /// True when a retained adoption claim names a session owned by a
    /// different harness or account than the given binding. Routine route
    /// drift (model, verified version, profile revision, route id) keeps the
    /// same session owner and still binds. Missing bindings never match:
    /// binding a session adopted for one harness to another is refused, and
    /// cancel plus re-adopt is the only way out of a true cross-harness
    /// mismatch. No re-bind exists because the session itself cannot move.
    fn adoption_route_mismatch(claim: &TaskClaimInput, binding: &AcceptedRouteBinding) -> bool {
        let Some(retained) = claim.route_binding.as_ref() else {
            return true;
        };
        !retained.same_session_owner(binding)
    }

    /// Bind a gate-waiting adoption when its approval-time claim admits an
    /// Attempt: move the pending row into the admitted receipts with the
    /// real Attempt and start ids. No pending row means no adoption waits.
    /// Claim admission has already checked the retained session owner in
    /// this transaction.
    fn admit_pending_task_adoption_tx(
        tx: &Transaction<'_>,
        input: &TaskClaimInput,
        r#gen: i64,
        now: i64,
    ) -> Result<()> {
        let moved = tx
            .execute(
                "INSERT INTO task_adoption_receipts(
                    task_id,gen,attempt_id,adoption_id,start_op_id,request_digest,native_scope,native_ref,
                    project_id,project_revision,project_checkout,project_common_dir,
                    claim_input_json,state,created_at,updated_at
                 ) SELECT ?1,?2,?3,?1,?4,request_digest,native_scope,native_ref,
                         project_id,project_revision,project_checkout,project_common_dir,
                         ?5,'admitted',?6,?6
                   FROM task_adoption_pending WHERE task_id=?1",
                params![
                    input.task_id,
                    r#gen,
                    input.attempt_id,
                    input.op_id,
                    encode_json(input)?,
                    now,
                ],
            )
            .map_err(sql_error!())?;
        if moved == 0 {
            return Ok(());
        }
        tx.execute(
            "DELETE FROM task_adoption_pending WHERE task_id=?1",
            [&input.task_id],
        )
        .map_err(sql_error!())?;
        Ok(())
    }

    fn require_external_session_unmanaged(
        connection: &Connection,
        native_scope: &str,
        native_ref: &str,
    ) -> Result<()> {
        let managed: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM agents WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM task_attempt_custody WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM task_adoption_receipts WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM task_adoption_pending p JOIN tasks t ON t.id=p.task_id
                          WHERE p.native_scope=?1 AND p.native_ref=?2
                            AND t.status NOT IN ('done','cancelled'))",
            params![native_scope, native_ref],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
        if managed {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "The selected native session is already bound to a Swarm Agent or Task Attempt",
            ));
        }
        Ok(())
    }

    fn same_adoption_project(
        current: &ProjectRegistrationView,
        accepted: &ProjectRegistrationView,
    ) -> bool {
        current.id == accepted.id
            && current.revision == accepted.revision
            && current.checkout == accepted.checkout
            && current.repo_common_dir == accepted.repo_common_dir
    }

    fn require_task_adoption_project_on(
        connection: &Connection,
        scope: &CommandScope,
    ) -> Result<()> {
        let accepted: Option<(String, i64, String, String)> = connection
            .query_row(
                "SELECT project_id,project_revision,project_checkout,project_common_dir
             FROM task_adoption_receipts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((id, revision, checkout, common_dir)) = accepted else {
            return Ok(());
        };
        let current =
            super::projects::project_registration_tx(connection, &id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Adopted Task Project registration was removed",
                )
                .with_where(TASK_ADOPTION_PROJECT_DRIFT)
            })?;
        if current.revision != revision
            || current.checkout != checkout
            || current.repo_common_dir != common_dir
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Adopted Task Project registration changed before Workspace or runtime start",
            )
            .with_where(TASK_ADOPTION_PROJECT_DRIFT));
        }
        Ok(())
    }

    pub fn task_current_stop(&self, task: &str) -> Result<Option<core::api::TaskStopView>> {
        self.ensure_committed_reads()?;
        let choice: Option<(String, core::api::TaskStopStatus, Option<String>, Option<i64>)> =
            self.connection.query_row(
                "SELECT i.scope_json,i.state,i.reason,
                        CASE WHEN i.state='applied' THEN json_extract(c.stop_proof_json,'$.observed_at_ms') END
                 FROM tasks t JOIN task_runtime_intents i ON i.task_id=t.id AND i.kind='stop'
                 LEFT JOIN task_attempt_custody c ON c.task_id=i.task_id AND c.gen=i.gen AND c.attempt_id=i.attempt_id
                 WHERE t.id=?1 AND (
                   i.attempt_id=t.current_attempt_id
                   OR (t.current_attempt_id IS NULL AND i.gen=t.gen))
                 ORDER BY i.created_at DESC,i.op_id DESC LIMIT 1",
                [task],
                |row| Ok((row.get(0)?, read_task_enum(row, 1)?, row.get(2)?, row.get(3)?)),
            ).optional().map_err(sql_error!())?;
        choice
            .map(|(scope, status, reason, proof_at_ms)| {
                let scope = serde_json::from_str(&scope).map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Stored Task Stop scope is invalid",
                    )
                })?;
                Ok(core::api::TaskStopView {
                    scope,
                    status,
                    reason: TaskIntentReason::read(reason)?.reason,
                    proof_at_ms,
                })
            })
            .transpose()
    }

    /// Return the current normalized Attempt and only the blocker receipt that
    /// still applies to this exact ready Task revision.
    pub fn task_execution_projection(
        &self,
        task_id: &str,
    ) -> Result<(Option<TaskAttempt>, Option<ClaimBlocker>)> {
        self.ensure_committed_reads()?;
        let (status, rev, current_attempt): (TaskStatus, i64, Option<String>) = self
            .connection
            .query_row(
                "SELECT status,rev,current_attempt_id FROM tasks WHERE id=?1",
                [task_id],
                |row| Ok((read_task_enum(row, 0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task not found"))?;
        let attempt = if let Some(attempt_id) = current_attempt {
            let row = self
                .connection
                .query_row(
                    "SELECT gen,authorized_rev,role,n,status,budget_charge,native_work,
                        deadline_ms,route_binding_json,independence
                 FROM task_attempts WHERE task_id=?1 AND attempt_id=?2",
                    params![task_id, attempt_id],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, i64>(3)?,
                            row.get::<_, String>(4)?,
                            row.get::<_, String>(5)?,
                            row.get::<_, String>(6)?,
                            row.get::<_, i64>(7)?,
                            row.get::<_, String>(8)?,
                            row.get::<_, Option<String>>(9)?,
                        ))
                    },
                )
                .optional()
                .map_err(sql_error!())?;
            row.map(
                |(
                    generation,
                    authorized_rev,
                    role,
                    n,
                    status,
                    _charge,
                    native_work,
                    deadline_ms,
                    route,
                    independence,
                )| {
                    Ok(TaskAttempt {
                        id: attempt_id,
                        task: task_id.to_owned(),
                        role: read_task_enum_value(&role).map_err(sql_error!())?,
                        n,
                        r#gen: generation,
                        authorized_rev,
                        route_binding: serde_json::from_str(&route).map_err(|_| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "stored Task route binding is invalid",
                            )
                        })?,
                        deadline_ms,
                        status: read_task_enum_value(&status).map_err(sql_error!())?,
                        native_work: read_task_enum_value(&native_work).map_err(sql_error!())?,
                        independence: independence
                            .as_deref()
                            .map(read_task_enum_value)
                            .transpose()
                            .map_err(sql_error!())?,
                    })
                },
            )
            .transpose()?
        } else {
            None
        };
        let blocker =
            if status == TaskStatus::Ready {
                let receipt: Option<String> = self.connection.query_row(
                "SELECT receipt FROM task_admissions WHERE task_id=?1 AND method='task.claim'
                 ORDER BY created_at DESC,id DESC LIMIT 1", [task_id], |row| row.get(0)
            ).optional().map_err(sql_error!())?;
                receipt
                    .as_deref()
                    .map(decode_legacy_task_claim_outcome)
                    .transpose()
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "stored Task claim receipt is invalid",
                        )
                    })?
                    .filter(|outcome| {
                        outcome.task.rev == rev && outcome.task.status == TaskStatus::Ready
                    })
                    .and_then(|outcome| outcome.claim_blocker)
            } else {
                None
            };
        Ok((attempt, blocker))
    }
}

const TASK_MANAGER_CONTROLLER: &str = "task-controller";

const TASK_MANAGER_ELIGIBLE: &str = "
    t.status='held' AND t.held_reason='children' AND t.mode='aggregate'
    AND t.plan_pending_id IS NULL AND COALESCE(json_extract(t.counters,'$.aux_restarts'),0)<3
    AND NOT EXISTS(SELECT 1 FROM task_attempts a WHERE a.attempt_id=t.current_attempt_id
        AND a.status<>'stopped' AND (a.status<>'lost' OR a.native_work<>'confirmed_absent'))
    AND NOT EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.task_id=t.id
        AND i.kind IN ('start','stop') AND i.state IN ('sending','unknown'))";

const TASK_MANAGER_CLAIM_OWNER: &str = "COALESCE((SELECT json_extract(definition,'$.gate.claim')
    FROM accepted_definitions WHERE kind='workflow' ORDER BY revision DESC LIMIT 1),'auto')='owner'";

const TASK_MANAGER_AUTO_DUE: &str = "COALESCE((
    SELECT COALESCE(json_extract(definition,'$.plan.manager'),'auto')='auto'
       AND (COALESCE(json_extract(definition,'$.gate.claim'),'auto')<>'owner'
        OR NOT EXISTS(SELECT 1 FROM messages m
            WHERE m.thread='task-manager:' || t.id AND m.recipient=0
              AND m.owner_wait_closed_at IS NULL AND json_extract(m.text,'$.reason')='gate:manager_claim'))
    FROM accepted_definitions WHERE kind='workflow' ORDER BY revision DESC LIMIT 1),1)";

fn manager_candidate_on(
    conn: &Connection,
    task_id: &str,
    explicit: bool,
) -> Result<Option<TaskClaimCandidate>> {
    conn.query_row(
        &format!(
            "SELECT t.id,t.project_id,t.rev FROM tasks t WHERE t.id=?1 AND {TASK_MANAGER_ELIGIBLE}
            AND (?2 OR (t.plan_ready=0 AND {TASK_MANAGER_AUTO_DUE}))"
        ),
        params![task_id, explicit],
        |row| {
            Ok(TaskClaimCandidate {
                task_id: row.get(0)?,
                project_id: row.get(1)?,
                rev: row.get(2)?,
            })
        },
    )
    .optional()
    .map_err(sql_error!())
}

#[derive(Deserialize, Serialize)]
struct TaskManagerAdmission {
    response: TaskManagerStartResponse,
    authority: TaskManagerAuthority,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum TaskManagerAuthority {
    Owner,
    Workflow {
        revision: i64,
    },
    ProjectLease {
        project: String,
        manager: core::api::ProjectManagerIdentity,
        epoch: i64,
        revision: i64,
    },
    /// Delegated by a remote manager Grant; an Owner claim Gate still holds.
    RemoteGrant {
        identity_sha256: String,
        revision: u64,
    },
}

impl TaskManagerAuthority {
    fn remote(fence: &super::tasks::RemoteFence) -> Self {
        Self::RemoteGrant {
            identity_sha256: fence.identity_sha256(),
            revision: fence.grant_revision(),
        }
    }
}

fn manager_claim_needs_owner(
    workflow: &WorkflowDefinition,
    authority: &TaskManagerAuthority,
) -> bool {
    workflow.gate.claim == "owner" && !matches!(authority, TaskManagerAuthority::Owner)
}

fn manager_workflow_on(conn: &Connection) -> Result<(i64, WorkflowDefinition)> {
    tasks::accepted_task_workflow(conn)
}

fn task_manager_authority_on(
    conn: &Connection,
    principal: &str,
    project: &str,
    workflow_rev: i64,
) -> Result<TaskManagerAuthority> {
    match principal {
        "owner" => Ok(TaskManagerAuthority::Owner),
        TASK_MANAGER_CONTROLLER => Ok(TaskManagerAuthority::Workflow {
            revision: workflow_rev,
        }),
        _ => {
            let assignment = super::project_assignment::read_assignment(conn, project)?;
            let Some(manager) = assignment
                .manager
                .filter(|_| assignment.state == core::api::ProjectAssignmentState::Active)
            else {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Current Project manager authority is required",
                ));
            };
            if !matches!(&manager, core::api::ProjectManagerIdentity::Local { agent, generation }
                if principal == format!("agent:{agent}:{generation}"))
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Current Project manager authority is required",
                ));
            }
            Ok(TaskManagerAuthority::ProjectLease {
                project: project.to_owned(),
                manager,
                epoch: assignment.epoch,
                revision: assignment.revision,
            })
        }
    }
}

pub(super) fn require_task_manager_authority(
    conn: &Connection,
    task_id: &str,
    attempt_id: &str,
) -> Result<()> {
    let raw: String = db!(conn.query_row(
        "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?2 AND method='task.manager.start'",
        params![attempt_id,task_id], |row| row.get(0),
    ));
    let record: TaskManagerAdmission = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored manager authority is invalid",
        )
    })?;
    let live = match record.authority {
        TaskManagerAuthority::Owner => true,
        TaskManagerAuthority::Workflow { revision } => {
            let (current, definition) = manager_workflow_on(conn)?;
            current == revision
                && definition.plan.manager == "auto"
                && definition.gate.claim == "auto"
        }
        TaskManagerAuthority::ProjectLease {
            project,
            manager,
            epoch,
            revision,
        } => {
            let current = super::project_assignment::read_assignment(conn, &project)?;
            current.state == core::api::ProjectAssignmentState::Active
                && current.epoch == epoch
                && current.revision == revision
                && current.manager.as_ref() == Some(&manager)
                && manager_workflow_on(conn)?.1.gate.claim == "auto"
        }
        TaskManagerAuthority::RemoteGrant { .. } => {
            manager_workflow_on(conn)?.1.gate.claim == "auto"
        }
    };
    if !live {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Task manager assignment authority was revoked",
        ));
    }
    Ok(())
}

fn finish_waiting_claim(
    tx: &Transaction<'_>,
    input: &TaskClaimInput,
    events: Vec<Event>,
) -> Result<Change<TaskClaimOutcome>> {
    let task = super::tasks::task_summary(tx, &input.task_id)?;
    Ok(Change {
        value: TaskClaimOutcome {
            task: TaskMutationResponse {
                id: input.op_id.clone(),
                task_id: task.task_id,
                rev: task.rev,
                status: task.status,
                held_reason: task.held_reason,
                plan_ready: task.plan_ready,
                edit_disposition: None,
            },
            attempt: None,
            claim_blocker: None,
            claim_blockers: Vec::new(),
            blocker_transition: None,
            new_blocker_notice: None,
            facts: Vec::new(),
            gate_authority: None,
        },
        events,
    })
}

fn manager_blocker(reason: ClaimBlockerReason, id: &str, detail: &str) -> ClaimBlocker {
    ClaimBlocker {
        reason,
        blocking_ids: vec![id.to_owned()],
        retry_at_ms: None,
        detail: Some(detail.to_owned()),
    }
}

fn role_route_admission_blocker_on(
    conn: &Connection,
    project_id: &str,
    binding: &AcceptedRouteBinding,
    qualification: &RouteQualificationBinding,
    scope: Option<&CommandScope>,
) -> Result<Option<ClaimBlocker>> {
    let routes = definitions::routes(conn)?;
    let route = routes.definition.as_ref().and_then(|definition| {
        definition
            .route
            .iter()
            .find(|route| route.id == binding.route_id)
    });
    let project = super::projects::project_registration_tx(conn, project_id)?;
    let eligible = route.filter(|route| {
        binding.routes_rev == routes.routes_rev
            && route.harness == binding.harness
            && route.model == binding.model
            && route.account == binding.account_id
            && qualification.target.matches_route(route)
            && qualification.target.process_profile_id == binding.process_profile_id
            && qualification.target.process_profile_rev.as_deref()
                == Some(binding.process_profile_rev.as_str())
            && qualification.version.as_deref() == Some(binding.verified_version.as_str())
            && project.as_ref().is_some_and(|project| {
                project.profiles.is_empty()
                    || project
                        .profiles
                        .iter()
                        .any(|profile| profile == route.qualification_profile())
            })
    });
    if eligible.is_none() {
        return Ok(Some(manager_blocker(
            ClaimBlockerReason::RouteQualification,
            &binding.route_id,
            "The selected role route changed before admission",
        )));
    }
    if definitions::check_task_route_qualification(conn, qualification)?
        != RouteQualificationStatus::Qualified
    {
        return Ok(Some(manager_blocker(
            ClaimBlockerReason::RouteQualification,
            &binding.route_id,
            "The selected role route is not qualified",
        )));
    }
    task_account_blocker_on(conn, binding, scope)
}

fn admit_auxiliary_attempt_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    attempt: TaskAttempt,
    start_op_id: &str,
    qualification: &RouteQualificationBinding,
    now: i64,
) -> Result<Vec<Event>> {
    let transition = reduce_task_execution(
        state,
        &TaskExecutionEvent::AssignRole {
            attempt,
            start_op_id: start_op_id.to_owned(),
        },
    )?;
    persist_task_execution_transition_tx(tx, &transition, Some(qualification), now)
}

fn sync_manager_admission_wait(
    tx: &Transaction<'_>,
    task: &str,
    needs_owner: bool,
    blocker: Option<&ClaimBlocker>,
    now: i64,
) -> Result<()> {
    let wait = if needs_owner {
        Some(super::tasks::task_owner_wait_on(
            tx,
            task,
            "gate:manager_claim",
        )?)
    } else {
        blocker.map(|blocker| core::api::OwnerWait {
            reason: blocker
                .detail
                .clone()
                .unwrap_or_else(|| "Manager admission is waiting".into()),
            next_step: blocker_next_step(blocker),
            next_at_ms: blocker.retry_at_ms,
            owner_action: blocker_owner_action(blocker.reason),
        })
    };
    super::coordination::sync_owner_wait_tx(tx, &format!("task-manager:{task}"), wait.as_ref(), now)
}

#[derive(Deserialize, Serialize)]
pub(super) struct TaskPlanAdmission {
    pub request: TaskPlanRequest,
    pub receipt: TaskPlanResponse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    analysis: Option<AnalysisSplitPlan>,
}

#[derive(Deserialize, Serialize)]
struct AnalysisSplitPlan {
    verdict_id: String,
    subject: core::AnalysisSubject,
    source_attempt_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    approval: Option<AnalysisSplitApproval>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum AnalysisSplitApproval {
    Auto,
    Owner(String),
}

fn decode_task_plan_reply(raw: &str, id: &str) -> Result<TaskPlanResponse> {
    let reply: TaskPlanResponse = serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task plan reply is invalid",
        )
    })?;
    if reply.plan_pending_id != id {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task plan reply refers to another proposal",
        ));
    }
    Ok(reply)
}

fn accepted_task_plan_reply(id: &str) -> TaskPlanResponse {
    TaskPlanResponse {
        status: TaskPlanStatus::AcceptedPending,
        plan_pending_id: id.to_owned(),
        rev: None,
        child_ids: Vec::new(),
        reason: None,
    }
}

fn admit_task_plan_tx(
    tx: &Transaction<'_>,
    request: &TaskPlanRequest,
    principal: &str,
    analysis: Option<AnalysisSplitPlan>,
    now: i64,
) -> Result<TaskPlanResponse> {
    if super::command_binding(tx, &request.id)?.is_some() || super::write_exists(tx, &request.id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task plan id is already bound",
        ));
    }
    super::ensure_no_digest_id(tx, &request.id, "Task plan id is already bound to a digest")?;
    validate_id_age(&request.id, now)?;
    validate_task_plan_children(tx, request)?;
    super::tasks::write_task_plan_pending_tx(tx, request, analysis.is_some())?;
    let receipt = accepted_task_plan_reply(&request.id);
    let payload = serde_json::to_value(request)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task plan could not be encoded"))?;
    super::tasks::insert_task_admission_tx(
        tx,
        &request.id,
        principal,
        "task.plan",
        &canonical::digest(&payload)?,
        &request.task_id,
        &TaskPlanAdmission {
            request: request.clone(),
            receipt: receipt.clone(),
            analysis,
        },
        now,
    )?;
    Ok(receipt)
}

fn task_plan_replay_scope_on(
    conn: &Connection,
    credential_digest: &str,
    request: &TaskPlanRequest,
) -> Result<Option<CommandScope>> {
    validate_task_credential_digest(credential_digest)?;
    let payload = serde_json::to_value(request)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task plan could not be encoded"))?;
    let digest = canonical::digest(&payload)?;
    let op: Option<String> = conn.query_row(
        "SELECT i.op_id FROM task_admissions p JOIN task_runtime_intents i ON i.task_id=p.task_id
         WHERE p.id=?1 AND p.method='task.plan' AND p.digest=?2
           AND p.principal='attempt:' || i.attempt_id AND i.credential_digest=?3
           AND i.task_id=?4 AND i.rev=?5 AND i.gen=?6 AND i.attempt_id=?7",
        params![request.id, digest, credential_digest, request.task_id, request.rev, request.r#gen, request.attempt_id],
        |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    Ok(op.map(|op_id| CommandScope {
        op_id,
        task: request.task_id.clone(),
        rev: request.rev,
        r#gen: request.r#gen,
        attempt_id: request.attempt_id.clone(),
    }))
}

pub(super) fn validate_task_plan_children(
    conn: &Connection,
    request: &TaskPlanRequest,
) -> Result<()> {
    let (raw, depth): (String, i64) = db!(conn.query_row(
        "WITH RECURSIVE ancestors(id, depth) AS (
            SELECT ?1,0 UNION ALL
            SELECT t.parent,a.depth+1 FROM ancestors a JOIN tasks t ON t.id=a.id
            WHERE t.parent IS NOT NULL AND a.depth<3
         )
         SELECT p.definition,(SELECT MAX(depth) FROM ancestors) FROM export_pending p
         WHERE p.task_id=?1 AND p.rev=?2",
        params![request.task_id, request.rev],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    if depth >= 3 {
        return Err(Error::invalid_field(
            "full_next_child_set",
            "Task tree depth at most three",
        ));
    }
    let parent: TaskDefinition = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task definition is invalid",
        )
    })?;
    for child in &request.full_next_child_set.0 {
        let (definition, criteria) = match child {
            TaskPlanChild::Retained {
                task_id,
                expected_rev,
                criteria,
                ..
            } => {
                let retained: Option<String> = conn
                    .query_row(
                        "SELECT p.definition FROM tasks t JOIN export_pending p
                       ON p.task_id=t.id AND p.rev=t.rev
                     WHERE t.id=?1 AND t.parent=?2 AND t.rev=?3 AND t.status<>'cancelled'",
                        params![task_id, request.task_id, expected_rev],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(sql_error!())?;
                let raw = retained.ok_or_else(|| Error::new(ErrorCode::StaleRevision,
                    "Retained child must belong to this goal at the stated revision and remain uncancelled"))?;
                let definition: TaskDefinition = serde_json::from_str(&raw).map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Stored child definition is invalid",
                    )
                })?;
                (definition, criteria)
            }
            TaskPlanChild::New {
                definition,
                criteria,
                ..
            } => (definition.clone(), criteria),
        };
        if definition.project_id != parent.project_id {
            return Err(Error::invalid_field(
                "definition.project_id",
                "parent Task Project",
            ));
        }
        for criterion in criteria {
            if !parent
                .criteria
                .iter()
                .any(|entry| entry.split_once(':').is_some_and(|(id, _)| id == criterion))
            {
                return Err(Error::invalid_field(
                    "criteria",
                    "criterion IDs from the parent Task",
                ));
            }
        }
        for child_scope in &definition.scope {
            let child_scope = core::api::normalize_claim_glob(child_scope)?;
            let mut covered = false;
            for parent_scope in &parent.scope {
                let parent_scope = core::api::normalize_claim_glob(parent_scope)?;
                covered |= parent_scope == child_scope
                    || parent_scope == "**"
                    || (!child_scope.contains(['*', '?'])
                        && core::api::claim_glob_matches_normalized(&parent_scope, &child_scope))
                    || parent_scope.strip_suffix("/**").is_some_and(|prefix| {
                        !prefix.contains(['*', '?'])
                            && child_scope
                                .strip_prefix(prefix)
                                .is_some_and(|rest| rest.starts_with('/'))
                    });
            }
            if !covered {
                return Err(Error::new(
                    ErrorCode::ScopeConflict,
                    "Child write scope exceeds its parent Task",
                ));
            }
        }
        for dep in &definition.depends {
            let available: bool = db!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND project_id=?2 AND status<>'cancelled')",
                params![dep,parent.project_id], |row| row.get(0),
            ));
            if dep == &request.task_id || !available {
                return Err(Error::invalid_field(
                    "definition.depends",
                    "existing uncancelled dependencies in the parent Project",
                ));
            }
        }
    }
    Ok(())
}

fn read_task_enum<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> rusqlite::Result<T> {
    let value: String = row.get(column)?;
    let _ = column;
    read_task_enum_value(&value)
}

fn read_task_enum_value<T: serde::de::DeserializeOwned>(value: &str) -> rusqlite::Result<T> {
    serde_json::from_value(Value::String(value.to_owned())).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

/// Pressure clears when another Task leaves the lane or a merge raises the
/// threshold, and neither commit wakes waiting Ready Tasks.
const QUEUE_PRESSURE_RECHECK_MS: i64 = 30_000;
const QUEUE_PRESSURE_NAMED_TASKS: i64 = 16;

struct IntegrationQueuePressure {
    count: i64,
    candidates: Vec<String>,
    merged_last_hour: i64,
}

/// Integration throughput is per repository, so only change candidates that
/// will enter this repository's publication queue count against its merges.
/// Leaving the lane never needs a claim, so this cannot block its own relief.
fn integration_queue_pressure_on(
    tx: &Transaction<'_>,
    project_id: &str,
    now: i64,
) -> Result<Option<IntegrationQueuePressure>> {
    let Some(repository) = db!(tx
        .query_row(
            "SELECT repo_common_dir FROM project_registrations WHERE id=?1",
            [project_id],
            |row| row.get::<_, String>(0),
        )
        .optional())
    else {
        return Ok(None);
    };
    let mut statement = db!(tx.prepare_cached(
        "SELECT t.id,COUNT(*) OVER () FROM tasks t JOIN project_registrations p ON p.id=t.project_id
         WHERE p.repo_common_dir=?1 AND t.status IN ('checking','review','queued')
           AND json_extract(t.result,'$.kind')='change'
         ORDER BY t.queue_ticket=0,t.queue_ticket,t.id LIMIT ?2"
    ));
    let mut rows = db!(statement.query(params![repository, QUEUE_PRESSURE_NAMED_TASKS]));
    let Some(first) = db!(rows.next()) else {
        return Ok(None);
    };
    let count = db!(first.get::<_, i64>(1));
    if count < 2 {
        return Ok(None);
    }
    let mut candidates = vec![db!(first.get::<_, String>(0))];
    let merged_last_hour: i64 = db!(tx.query_row(
        "SELECT COUNT(*) FROM events e
         JOIN integration_steps s ON s.id=json_extract(e.data,'$.step_id')
         WHERE e.kind IN ('task.step_merged','step_merged') AND e.ts>=?2 AND s.common_dir=?1",
        params![repository, now.saturating_sub(3_600_000)],
        |row| row.get(0),
    ));
    if count < merged_last_hour {
        return Ok(None);
    }
    while let Some(row) = db!(rows.next()) {
        candidates.push(db!(row.get(0)));
    }
    Ok(Some(IntegrationQueuePressure {
        count,
        candidates,
        merged_last_hour,
    }))
}

fn push_blocker(
    blockers: &mut Vec<ClaimBlocker>,
    reason: ClaimBlockerReason,
    mut blocking_ids: Vec<String>,
    detail: &str,
    retry_at_ms: Option<i64>,
) {
    blocking_ids.sort();
    blocking_ids.dedup();
    blockers.push(ClaimBlocker {
        reason,
        blocking_ids,
        retry_at_ms,
        detail: Some(detail.to_owned()),
    });
}

fn latest_claim_blocker(
    conn: &Connection,
    state: &TaskExecutionState,
) -> Result<Option<TaskClaimBlockerTransition>> {
    let receipt: Option<String> = conn
        .query_row(
            "SELECT receipt FROM task_admissions WHERE task_id=?1 AND method='task.claim'
         ORDER BY created_at DESC,id DESC LIMIT 1",
            [&state.task_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(receipt) = receipt else {
        return Ok(None);
    };
    let outcome: TaskClaimOutcome = decode_legacy_task_claim_outcome(&receipt).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored Task claim receipt is invalid",
        )
    })?;
    if state.rev != outcome.task.rev
        || state.status != outcome.task.status
        || state.held_reason != outcome.task.held_reason
    {
        return Ok(None);
    }
    Ok(outcome.blocker_transition)
}

fn decode_legacy_task_claim_outcome(
    raw: &str,
) -> std::result::Result<TaskClaimOutcome, serde_json::Error> {
    serde_json::from_str(raw).and_then(decode_legacy_task_claim_value)
}

fn decode_legacy_task_claim_value(
    mut value: Value,
) -> std::result::Result<TaskClaimOutcome, serde_json::Error> {
    let Some(receipt) = value.as_object_mut() else {
        return serde_json::from_value(value);
    };
    // Pre-migration-193 receipts retain the old Attempt charge. Other values
    // still fail the strict TaskAttempt decode.
    if let Some(attempt) = receipt.get_mut("attempt").and_then(Value::as_object_mut)
        && matches!(
            attempt.get("budget_charge").and_then(Value::as_str),
            Some("reserved" | "spent" | "released")
        )
    {
        attempt.remove("budget_charge");
    }
    if receipt
        .get("claim_blocker")
        .is_some_and(retired_budget::<ClaimBlocker>)
    {
        receipt.insert("claim_blocker".to_owned(), Value::Null);
    }
    for key in ["blocker_transition", "new_blocker_notice"] {
        if receipt
            .get(key)
            .is_some_and(retired_budget::<TaskClaimBlockerTransition>)
        {
            receipt.insert(key.to_owned(), Value::Null);
        }
    }
    if let Some(blockers) = receipt
        .get_mut("claim_blockers")
        .and_then(Value::as_array_mut)
    {
        blockers.retain(|blocker| !retired_budget::<ClaimBlocker>(blocker));
    }
    if let Some(facts) = receipt.get_mut("facts").and_then(Value::as_array_mut) {
        for fact in facts {
            if fact["kind"] == "claim_refused"
                && let Some(blockers) = fact.get_mut("blockers").and_then(Value::as_array_mut)
            {
                blockers.retain(|blocker| !retired_budget::<ClaimBlocker>(blocker));
            }
        }
    }
    serde_json::from_value(value)
}

fn retired_budget<T: serde::de::DeserializeOwned>(value: &Value) -> bool {
    if value.get("reason").and_then(Value::as_str) != Some("budget") {
        return false;
    }
    // Validate the old blocker shape using a current reason, then drop only
    // the retired blocker. A malformed receipt still fails the typed read.
    let mut probe = value.clone();
    probe["reason"] = json!("definition");
    serde_json::from_value::<T>(probe).is_ok()
}

fn same_blocker(previous: Option<&TaskClaimBlockerTransition>, next: &ClaimBlocker) -> bool {
    previous.is_some_and(|previous| {
        previous.reason == next.reason
            && previous.blocking_ids == next.blocking_ids
            && (next.reason != ClaimBlockerReason::RouteQualification
                || previous.detail == next.detail)
    })
}

fn blocker_next_step(blocker: &ClaimBlocker) -> String {
    match blocker.retry_at_ms {
        Some(at) => format!("The scheduler will retry after the recorded wait at {at} ms."),
        None => match blocker.reason {
            ClaimBlockerReason::RouteQualification => "The scheduler will recheck route qualification on its next pass.".into(),
            ClaimBlockerReason::Dependencies => "The scheduler will retry when the listed dependencies finish.".into(),
            ClaimBlockerReason::PriorCustody => "The scheduler will retry after prior Attempt custody is proven closed.".into(),
            ClaimBlockerReason::Definition => "The scheduler will retry after the Task definition or Project registration is corrected.".into(),
            ClaimBlockerReason::Scope => "The scheduler will retry when the overlapping work releases its scope.".into(),
            ClaimBlockerReason::Capacity => "The scheduler will retry when capacity is available.".into(),
            ClaimBlockerReason::Hold => "The scheduler will retry when the provider hold clears.".into(),
            ClaimBlockerReason::QueuePressure => "The scheduler will retry after queue pressure drops.".into(),
        },
    }
}

fn blocker_owner_action(reason: ClaimBlockerReason) -> Option<String> {
    match reason {
        ClaimBlockerReason::Definition => {
            Some("Review the Task definition and registered Project binding.".into())
        }
        ClaimBlockerReason::RouteQualification => {
            Some("Qualify or repair the selected executor route.".into())
        }
        _ => None,
    }
}

impl Store {
    /// Return current child outcomes and any rejection of this Task revision
    /// as input to the next manager Attempt.
    pub fn task_manager_plan_context(&self, scope: &CommandScope) -> Result<Value> {
        self.ensure_committed_reads()?;
        let (definition, children, rejected_review, rejected_acceptance): (
            String,
            String,
            Option<String>,
            Option<String>,
        ) = db!(self.connection.query_row(
            "SELECT d.definition, (SELECT json_group_array(json_object(
                     'task_id', c.id, 'rev', c.rev, 'status', c.status,
                     'planned_rev', json_extract(member.value,'$.rev'),
                     'criteria', json_extract(member.value,'$.criteria'),
                     'terminal_event', json((
                         SELECT json_object('seq', e.seq, 'kind', e.kind)
                         FROM events e
                         LEFT JOIN integration_steps step
                             ON e.kind='task.step_merged'
                             AND step.id=json_extract(e.data,'$.step_id') AND step.task_id=c.id
                         WHERE e.source='daemon'
                           AND e.kind IN ('task.done','task.step_merged','task.cancelled',
                                          'task.integration_cancel_applied')
                           AND COALESCE(json_extract(e.data,'$.task_id'),
                                        json_extract(e.data,'$.scope.task'))=c.id
                           AND ((c.status='cancelled'
                                 AND e.kind IN ('task.cancelled','task.integration_cancel_applied'))
                                OR (c.status='done' AND c.rev=json_extract(member.value,'$.rev')
                                    AND ((e.kind='task.done'
                                          AND COALESCE(json_extract(e.data,'$.scope.rev'),
                                                       json_extract(e.data,'$.subject.rev'))=c.rev)
                                         OR (e.kind='task.step_merged'
                                             AND step.rev=c.rev AND step.gen=c.gen))))
                         ORDER BY e.seq DESC LIMIT 1
                     ))))
                 FROM json_each(t.children) member
                 JOIN tasks c ON c.id=json_extract(member.value,'$.task_id') AND c.parent=t.id),
               (SELECT json_extract(e.data,'$.verdict.request') FROM events e
                 WHERE e.kind='task.verdict_recorded'
                   AND json_extract(e.data,'$.scope.task')=t.id
                   AND json_extract(e.data,'$.scope.rev')=t.rev
                   AND json_extract(e.data,'$.verdict.request.kind')='review'
                   AND json_extract(e.data,'$.verdict.request.verdict')='reject'
                 ORDER BY e.seq DESC LIMIT 1),
               (SELECT json_object('gate_id',v.id,'reason',json_extract(e.data,'$.reason'))
                 FROM events e JOIN task_admissions v ON v.id=json_extract(e.data,'$.gate_id')
                 WHERE e.kind='task.gate_rejected' AND v.method='task.verdict' AND v.task_id=t.id
                   AND json_extract(e.data,'$.task_id')=t.id
                   AND json_extract(e.data,'$.held_reason')='children'
                   AND json_extract(v.receipt,'$.verdict.request.subject.rev')=t.rev
                   AND json_extract(v.receipt,'$.verdict.request.subject.gen')=t.gen
                 ORDER BY e.seq DESC LIMIT 1)
             FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
             JOIN export_pending d ON d.task_id=t.id AND d.rev=t.rev
             WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3 AND t.held_reason='children'
               AND a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
               AND a.attempt_id=?4 AND a.role='manager' AND a.status='starting'",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        ));
        let decode = |raw: &str| {
            serde_json::from_str::<Value>(raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored manager plan evidence is invalid",
                )
            })
        };
        Ok(json!({
            "definition": decode(&definition)?,
            "children": decode(&children)?,
            "rejected_review": rejected_review.as_deref().map(decode).transpose()?,
            "rejected_acceptance": rejected_acceptance.as_deref().map(decode).transpose()?,
        }))
    }

    /// Freeze the report and reserve an eligible reviewer through role admission.
    pub fn admit_task_aggregate_reviewer(
        &mut self,
        candidate: &super::tasks::TaskAggregateReview,
        choices: &[TaskAnalysisRoute],
        attempt_id: &str,
        start_op_id: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some((current, result)) =
                super::tasks::task_aggregate_review_on(tx, &candidate.task_id)?
            else {
                return Ok(Vec::new());
            };
            if current.rev != candidate.rev
                || current.r#gen != candidate.r#gen
                || current.author_attempt_id != candidate.author_attempt_id
                || current.author_route != candidate.author_route
            {
                return Ok(Vec::new());
            }
            let mut state = load_task_execution_state_on(tx, &current.task_id)?;
            let (workflow_rev, workflow) = super::tasks::accepted_task_workflow(tx)?;
            let mut events = Vec::new();
            if state.status == TaskStatus::Held {
                let review = reduce_task_execution(&state, &TaskExecutionEvent::AggregateChildrenDone)?;
                super::tasks::store_task_aggregate_report_tx(tx, &current, &result)?;
                super::tasks::pin_task_workflow_tx(tx, &current.task_id, workflow_rev)?;
                events.extend(persist_task_execution_transition_tx(tx, &review, None, now)?);
                events.push(insert_daemon_event(
                    tx, now, "task.aggregate_report_ready", "task", None, None,
                    json!({"task_id":current.task_id,"rev":current.rev,"gen":current.r#gen}),
                )?);
                state = review.state;
            }
            let scope = CommandScope {
                op_id: start_op_id.to_owned(),
                task: current.task_id.clone(),
                rev: current.rev,
                r#gen: current.r#gen,
                attempt_id: attempt_id.to_owned(),
            };
            scope.validate()?;
            if scope.attempt_id == current.author_attempt_id {
                return Err(Error::new(ErrorCode::NotAllowed, "The plan author cannot review its report"));
            }
            let routes = definitions::routes(tx)?;
            let mut selected = None;
            for choice in choices {
                if workflow.review.independence == "require"
                    && choice.independence == core::RouteIndependence::SameModel
                {
                    continue;
                }
                let Some(route) = routes.definition.as_ref().and_then(|definition| {
                    definition.route.iter().find(|route| route.id == choice.binding.route_id)
                }) else {
                    continue;
                };
                let independence = core::RouteIndependence::compare(
                    &current.author_route.model, current.author_family.as_deref(),
                    &route.model, &route.family,
                );
                if choice.independence == independence
                    && role_route_admission_blocker_on(
                        tx, &current.project_id, &choice.binding, &choice.qualification,
                        Some(&scope),
                    )?.is_none()
                {
                    selected = Some(choice);
                    break;
                }
            }
            let Some(choice) = selected else {
                super::coordination::sync_owner_wait_tx(
                    tx,
                    &format!("task:{}", current.task_id),
                    Some(&core::api::OwnerWait {
                        reason: "The aggregate report is waiting for an eligible reviewer.".into(),
                        next_step: "Retry admission when route qualification or capacity changes.".into(),
                        next_at_ms: None,
                        owner_action: None,
                    }),
                    now,
                )?;
                return Ok(events);
            };
            let ordinal: i64 = db!(tx.query_row(
                "SELECT COALESCE(MAX(n),0)+1 FROM task_attempts WHERE task_id=?1 AND role='reviewer'",
                [&scope.task],
                |row| row.get(0),
            ));
            let attempt = TaskAttempt {
                id: scope.attempt_id.clone(),
                task: scope.task.clone(),
                role: AttemptRole::Reviewer,
                n: ordinal,
                r#gen: scope.r#gen,
                authorized_rev: scope.rev,

                route_binding: choice.binding.clone(),
                deadline_ms: now.saturating_add(
                    i64::try_from(workflow.limits.review_ttl_min)
                        .unwrap_or(i64::MAX).saturating_mul(60_000),
                ),
                status: AttemptStatus::Starting,
                native_work: NativeWorkEvidence::NotObserved,
                independence: Some(choice.independence),
            };
            events.extend(admit_auxiliary_attempt_tx(
                tx, &state, attempt, start_op_id, &choice.qualification, now,
            )?);
            let core::api::TaskResult::Report { payload_digest, .. } = &result else {
                return Err(Error::new(ErrorCode::SourceIntegrity, "Aggregate review requires a frozen report"));
            };
            let result_ref = core::api::TaskVerdictSubject::Report {
                task_id: scope.task.clone(), rev: scope.rev, r#gen: scope.r#gen,
                payload_digest: payload_digest.clone(),
            };
            let snapshot_id = super::tasks::retain_task_aggregate_report_tx(tx, &result, now)?;
            analysis::record_review_assignment_tx(tx, &scope, &result_ref, now)?;
            if choice.independence == core::RouteIndependence::SameModel {
                super::coordination::sync_owner_wait_tx(
                    tx,
                    &format!("task-review-route:{}", scope.task),
                    Some(&core::api::OwnerWait {
                        reason: "The same model is reviewing the report in a fresh session.".into(),
                        next_step: "Wait for the aggregate review verdict.".into(),
                        next_at_ms: None,
                        owner_action: None,
                    }),
                    now,
                )?;
            }
            events.push(insert_daemon_event(
                tx, now, "task.aggregate_review_admitted", "task", None, None,
                json!({"task_id":scope.task,"scope":scope,"independence":choice.independence,"result_ref":result_ref,"snapshot_id":snapshot_id}),
            )?);
            Ok(events)
        })
    }

    pub fn apply_drained_task_plan(&mut self, task_id: &str, now: i64) -> Result<Vec<Event>> {
        use eliot_core::api::TaskPlanStatus;

        self.ensure_task_control_durable()?;
        if pending_task_plan_on(&self.connection, task_id)?.is_none() {
            return Ok(Vec::new());
        }
        self.task_write(|tx| {
            let Some((parent, mut admission)) = pending_task_plan_on(tx, task_id)? else {
                return Ok(Vec::new());
            };
            let request = &admission.request;
            let mut events = Vec::new();
            if parent.rev != request.rev
                || parent.r#gen != request.r#gen
                || matches!(parent.status, TaskStatus::Done | TaskStatus::Cancelled)
            {
                admission.receipt.status = TaskPlanStatus::Superseded;
                admission.receipt.reason = Some("The Task revision or lifecycle changed.".into());
            } else {
                if parent.status != TaskStatus::Held
                    || parent.held_reason.as_deref() != Some("children")
                {
                    return Ok(Vec::new());
                }
                let authority = if let Some(split) = &admission.analysis {
                    if !analysis::split_plan_drained_on(tx, request, split)? {
                        return Ok(Vec::new());
                    }
                    Ok(())
                } else {
                    if !task_plan_author_drained_on(tx, request, &request.id, "manager")? {
                        return Ok(Vec::new());
                    }
                    require_task_manager_authority(tx, task_id, &request.attempt_id)
                };
                match authority {
                    Err(error) if error.code == ErrorCode::NotAllowed => {
                        admission.receipt.status = TaskPlanStatus::Superseded;
                        admission.receipt.reason = Some(*error.message);
                    }
                    Err(error) => return Err(error),
                    Ok(()) => {
                        db!(tx.execute_batch("SAVEPOINT task_plan_apply"));
                        match super::tasks::commit_task_plan_tx(
                            tx,
                            &parent,
                            request,
                            admission.analysis.is_some(),
                            now,
                            validate_task_plan_children,
                            |tx, child| cancel_quiescent_plan_child_tx(tx, child, &request.id, now),
                        ) {
                            Ok((revision, child_ids, applied_events)) => {
                                db!(tx.execute_batch("RELEASE task_plan_apply"));
                                admission.receipt.status = TaskPlanStatus::AppliedRevision;
                                admission.receipt.rev = Some(revision);
                                admission.receipt.child_ids = child_ids;
                                events = applied_events;
                            }
                            Err(error)
                                if matches!(
                                    error.code,
                                    ErrorCode::Conflict
                                        | ErrorCode::Invalid
                                        | ErrorCode::ScopeConflict
                                        | ErrorCode::StaleRevision
                                        | ErrorCode::TransitionNotAllowed
                                ) =>
                            {
                                db!(tx.execute_batch(
                                    "ROLLBACK TO task_plan_apply; RELEASE task_plan_apply"
                                ));
                                admission.receipt.status = TaskPlanStatus::Rejected;
                                admission.receipt.reason = Some(*error.message);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
            events.push(super::tasks::settle_task_plan_admission_tx(
                tx,
                &parent,
                &request.id,
                &admission,
                &admission.receipt,
                now,
            )?);
            if let Some(split) = &admission.analysis {
                analysis::finish_split_plan_tx(tx, request, split, &admission.receipt, now)?;
            }
            Ok(events)
        })
    }
}

fn pending_task_plan_on(
    conn: &Connection,
    task_id: &str,
) -> Result<Option<(core::api::TaskSummary, TaskPlanAdmission)>> {
    let pending: Option<(String, Option<String>, Option<Vec<u8>>)> = db!(conn
        .query_row(
            "SELECT t.plan_pending_id,a.receipt,a.digest FROM tasks t
             LEFT JOIN task_admissions a ON a.id=t.plan_pending_id AND a.task_id=t.id
               AND a.method='task.plan'
             WHERE t.id=?1 AND t.plan_pending_id IS NOT NULL",
            [task_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    let Some((id, raw, digest)) = pending else {
        return Ok(None);
    };
    let raw = raw.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Pending Task plan has no admission",
        )
    })?;
    let admission: TaskPlanAdmission = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task plan admission is invalid",
        )
    })?;
    let parent = super::tasks::task_summary(conn, task_id)?;
    if admission.request.id != id
        || admission.request.task_id != task_id
        || digest.as_deref() != Some(canonical::digest_serializable(&admission.request)?.as_slice())
        || admission.receipt.plan_pending_id != id
        || admission.receipt.status != core::api::TaskPlanStatus::AcceptedPending
        || (admission.analysis.is_none() && parent.mode != TaskMode::Aggregate)
        || (admission.analysis.is_some() && parent.mode != TaskMode::Direct)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Pending Task plan fence changed",
        ));
    }
    Ok(Some((parent, admission)))
}

fn task_plan_author_drained_on(
    conn: &Connection,
    request: &core::api::TaskPlanRequest,
    stop_id: &str,
    role: &str,
) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM task_runtime_intents stop
            JOIN task_attempts a ON a.task_id=stop.task_id AND a.gen=stop.gen
               AND a.attempt_id=stop.attempt_id
            JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen
               AND c.attempt_id=a.attempt_id
            WHERE stop.op_id=?1 AND stop.task_id=?2 AND stop.rev=?3
              AND stop.gen=?4 AND stop.attempt_id=?5 AND stop.kind='stop'
              AND stop.state='confirmed_absent' AND a.role=?6
              AND a.authorized_rev=stop.rev AND a.status='stopped'
              AND a.native_work IN ('observed','confirmed_absent')
              AND (a.native_work='confirmed_absent' OR EXISTS (
                SELECT 1 FROM task_runtime_intents settled
                WHERE settled.task_id=stop.task_id AND settled.attempt_id=stop.attempt_id
                  AND settled.gen=stop.gen AND settled.kind IN ('start','resume')
                  AND settled.budget_terminal_seq IS NOT NULL
              ))
              AND c.stop_proof_json IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM task_runtime_intents turn
                WHERE turn.task_id=stop.task_id AND turn.attempt_id=stop.attempt_id
                  AND turn.gen=stop.gen AND turn.kind IN ('start','resume')
                  AND turn.state IN ('sending','unknown')
              )
        )",
        params![
            stop_id,
            request.task_id,
            request.rev,
            request.r#gen,
            request.attempt_id,
            role,
        ],
        |row| row.get(0),
    )))
}

fn cancel_quiescent_plan_child_tx(
    tx: &Transaction<'_>,
    child: &str,
    plan_id: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, child)?;
    if state.status == TaskStatus::Cancelled {
        supersede_cancelled_task_dispatches_tx(tx, child, now)?;
        return Ok(Vec::new());
    }
    if state.status == TaskStatus::Done {
        return Ok(Vec::new());
    }
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::Cancel {
            expected_rev: state.rev,
            stop_op_id: plan_id.to_owned(),
        },
    )?;
    persist_task_execution_transition_tx(tx, &transition, None, now)
}

//! Sole writer for durable Tasks, their admission receipts and Git export intents.

use super::*;
use eliot_core::AcceptedRouteBinding;
use eliot_core::api::{
    TaskCreateRequest, TaskDefinition, TaskEditRequest, TaskGateDecisionRequest, TaskGateState,
    TaskGateSubject, TaskGateView, TaskListRequest, TaskListResponse, TaskMode,
    TaskMutationResponse, TaskPlanChild, TaskPlanRequest, TaskPlanResponse, TaskReportScope,
    TaskResult, TaskStatus, TaskSummary, WorkflowDefinition, is_git_oid,
};

pub struct TaskExport {
    pub task_id: String,
    pub rev: i64,
    pub parent_rev: Option<i64>,
    pub parent_oid: Option<String>,
    pub definition: TaskDefinition,
}

pub enum TaskExportReadiness {
    AwaitingAck,
    Ready(Box<TaskExport>),
    Exhausted,
}

pub(super) const TASK_INFRA_FIXED_METHOD: &str = "task.infra_fixed";
pub(super) const TASK_GATE_DECIDE: &str = "task.gate.decide";
pub(super) const TASK_REPLACEMENT_DISK_WAIT: &str = "replacement_disk_reserve";
pub(super) const LAUNCH_TASK_CREATE_METHOD: &str = "task.create_from_launch";
pub const BOUND_LAUNCH_TASK_CREATE_METHOD: &str = "task.create_from_bound_launch";

/// Immutable launch authority. Task edits replace the definition and can replace
/// a planned Start, but the original Task admission owns this binding.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskLaunchBinding {
    pub checkout: String,
    pub repo_common_dir: String,
    pub route: Option<core::AcceptedRouteBinding>,
    pub base_oid: Option<String>,
    pub branch: Option<String>,
}

impl TaskLaunchBinding {
    fn validate(&self) -> Result<()> {
        if !std::path::Path::new(&self.checkout).is_absolute()
            || !std::path::Path::new(&self.repo_common_dir).is_absolute()
            || self
                .base_oid
                .as_deref()
                .is_some_and(|oid| !core::api::is_git_oid(oid))
            || self
                .branch
                .as_ref()
                .is_some_and(|branch| branch.trim().is_empty())
        {
            return Err(control_error("invalid Task launch binding"));
        }
        Ok(())
    }

    pub fn matches_project(&self, project: &core::api::ProjectRegistrationView) -> bool {
        core::workspace_path_key(&self.checkout) == core::workspace_path_key(&project.checkout)
            && core::workspace_path_key(&self.repo_common_dir)
                == core::workspace_path_key(&project.repo_common_dir)
    }

    pub(super) fn matches_route(&self, route: &core::AcceptedRouteBinding) -> Result<bool> {
        self.route
            .as_ref()
            .map_or(Ok(true), |bound| Ok(bound.scope()? == route.scope()?))
    }

    pub fn matches_workspace(
        &self,
        input: &core::WorkspacePreparationInput,
        comparison_base: &str,
    ) -> bool {
        core::workspace_path_key(&self.checkout) == core::workspace_path_key(&input.repo_path)
            && core::workspace_path_key(&self.repo_common_dir)
                == core::workspace_path_key(&input.repo_common_dir)
            && self
                .base_oid
                .as_deref()
                .is_none_or(|oid| oid == comparison_base)
            && self
                .branch
                .as_deref()
                .is_none_or(|branch| branch == input.requested_branch)
    }
}

/// Optional frozen Project-policy check admitted with a managed launch Task.
/// Kept inside the launch payload and receipt; a previous control reader can
/// decode the frame, but rollback preflight must reject replay without it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct TaskLaunchCheckBinding {
    pub check_id: String,
    pub command: eliot_core::api::ProjectPolicyCheck,
    pub check_inputs: Vec<String>,
}

impl TaskLaunchCheckBinding {
    pub(super) fn validate_snapshot(&self) -> Result<()> {
        if self.check_id.trim().is_empty()
            || self.command.argv.is_empty()
            || self.command.argv[0].trim().is_empty()
            || self
                .command
                .deadline_ms
                .is_none_or(|deadline| deadline <= 0)
            || self.command.at_turn_end.is_some()
            || self.check_inputs.len() > core::api::MAX_GOAL_SCOPE_GLOBS
            || self
                .check_inputs
                .iter()
                .any(|glob| core::api::normalize_claim_glob(glob).is_err())
        {
            return Err(control_error("invalid Task launch check binding"));
        }
        Ok(())
    }
}

fn validate_task_launch_check_binding_tx(
    conn: &Connection,
    definition: &TaskDefinition,
    workflow_rev: i64,
    binding: &TaskLaunchCheckBinding,
) -> Result<()> {
    let (accepted_rev, workflow) = accepted_task_workflow(conn)?;
    if accepted_rev != workflow_rev {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Accepted workflow changed before bound Task admission",
        ));
    }
    workflow.validate().map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Accepted workflow revision is invalid",
        )
    })?;
    let Some(check) = workflow.checks.get(&binding.check_id) else {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Bound Goal check is not accepted",
        ));
    };
    let argv = core::split_windows_command_line(&check.run);
    let ttl_ms = (workflow.limits.check_ttl_min * 60_000) as i64;
    if binding.check_id.trim().is_empty()
        || definition
            .checks
            .iter()
            .filter(|name| *name == &binding.check_id)
            .count()
            != 1
        || argv != binding.command.argv
        || !matches!(check.gate.as_str(), "merge" | "accept_review")
        || check
            .exclusive
            .as_deref()
            .is_some_and(|resource| resource != "cargo")
        || binding.command.argv.is_empty()
        || binding.command.argv[0].trim().is_empty()
        || binding
            .command
            .deadline_ms
            .is_none_or(|deadline| deadline <= 0 || deadline > ttl_ms)
        || binding.check_inputs.len() > core::api::MAX_GOAL_SCOPE_GLOBS
        || binding
            .check_inputs
            .iter()
            .any(|input| core::api::normalize_claim_glob(input).is_err())
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Bound Goal check does not match the accepted Task check",
        ));
    }
    Ok(())
}

#[derive(serde::Deserialize, serde::Serialize)]
struct LaunchTaskControl {
    id: String,
    launch_digest: Vec<u8>,
    definition: TaskDefinition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<TaskLaunchBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    check_binding: Option<TaskLaunchCheckBinding>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct LaunchTaskReceipt {
    response: TaskMutationResponse,
    launch_digest: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<TaskLaunchBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    check_binding: Option<TaskLaunchCheckBinding>,
}

pub(super) fn task_launch_check_binding_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskLaunchCheckBinding>> {
    let receipt: Option<String> =
        db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?1 AND method IN (?2,?3)",
            params![task, LAUNCH_TASK_CREATE_METHOD, BOUND_LAUNCH_TASK_CREATE_METHOD],
            |row| row.get(0),
        )
        .optional());
    receipt
        .map(|raw| {
            let receipt: LaunchTaskReceipt = decode(&raw)?;
            let binding = receipt.check_binding;
            if let Some(binding) = &binding {
                binding.validate_snapshot()?;
            }
            Ok(binding)
        })
        .transpose()
        .map(Option::flatten)
}

pub(super) fn task_launch_binding_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskLaunchBinding>> {
    let receipt: Option<String> = db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?1 AND method=?2",
            params![task, BOUND_LAUNCH_TASK_CREATE_METHOD],
            |row| row.get(0),
        )
        .optional());
    receipt
        .map(|raw| {
            let receipt: LaunchTaskReceipt = decode(&raw)?;
            let binding = receipt
                .binding
                .ok_or_else(|| control_error("Task launch binding is missing"))?;
            binding.validate()?;
            Ok(binding)
        })
        .transpose()
}

pub(super) fn require_open_task_gate(
    request: &TaskGateDecisionRequest,
    gate: &TaskGateView,
) -> Result<()> {
    if request.task_id == gate.task_id
        && request.gate_id == gate.id
        && request.expected_rev == gate.rev
        && gate.state == TaskGateState::Open
    {
        return Ok(());
    }
    Err(stale_task_gate())
}

pub(super) fn stale_task_gate() -> Error {
    Error::new(
        ErrorCode::StaleSubject,
        "Gate changed. Read the current Task Gate.",
    )
}

pub(super) fn open_task_gate_on(
    conn: &Connection,
    task: &TaskSummary,
    workflow_rev: i64,
    subject: TaskGateSubject,
) -> Result<TaskGateView> {
    Ok(TaskGateView {
        id: ulid::Ulid::generate().to_string(),
        task_id: task.task_id.clone(),
        rev: task.rev,
        r#gen: task.r#gen,
        workflow_rev,
        policy_rev: task_gate_policy_revision(conn, &task.task_id)?,
        subject,
        state: TaskGateState::Open,
    })
}

pub(super) fn task_gate_policy_revision(conn: &Connection, task: &str) -> Result<i64> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE(policy_rev,0) FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    )))
}

pub(super) fn task_gate_event(
    tx: &Transaction<'_>,
    gate: &TaskGateView,
    kind: &str,
    now: i64,
) -> Result<Event> {
    insert_task_event(
        tx,
        now,
        kind,
        &gate.task_id,
        json!({"task_id":gate.task_id,"gate_id":gate.id,"rev":gate.rev,"gen":gate.r#gen,"subject":gate.subject}),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum InfraRetryKind {
    Launch,
    Checking,
    Analysis,
    Children,
    Integration,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct InfraRetry {
    pub rev: i64,
    pub kind: InfraRetryKind,
    pub failures: u32,
    pub next_at: Option<i64>,
}

// A queued retry may race with later custody evidence. The transaction that
// consumes the retry repeats this predicate immediately before admission.
pub(super) const INFRA_TASK_CUSTODY_OPEN: &str = "EXISTS (
    SELECT 1 FROM task_attempts a LEFT JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
    WHERE a.attempt_id=t.current_attempt_id AND a.task_id=t.id AND (
        a.status IN ('starting','running','stopping')
        OR (a.status='lost' AND a.native_work<>'confirmed_absent')
        OR c.attempt_id IS NULL OR c.workspace_state NOT IN ('not_reserved','ready','removed')
        OR (a.status IN ('parked','stopped') AND c.stop_proof_json IS NULL)
        OR EXISTS (SELECT 1 FROM task_runtime_intents i WHERE i.attempt_id=a.attempt_id
            AND (i.state IN ('sending','unknown') OR (i.kind='stop' AND i.state='planned')))))";

pub(super) const TASK_LOCAL_INFRA_RETRIES: &str = "SELECT t.id AS task_id,
       json_extract(t.counters,'$.infra_retry.next_at') AS deadline
    FROM tasks t WHERE t.status='held' AND json_extract(t.counters,'$.infra_retry.rev')=t.rev
      AND json_extract(t.counters,'$.infra_retry.next_at') IS NOT NULL
      AND CASE json_extract(t.counters,'$.infra_retry.kind')
        WHEN 'launch' THEN t.held_reason='infra'
        WHEN 'checking' THEN t.held_reason='infra'
        WHEN 'analysis' THEN t.held_reason='analysis'
        WHEN 'children' THEN t.held_reason='children' AND t.plan_ready=0 AND t.plan_pending_id IS NULL
        WHEN 'integration' THEN t.held_reason GLOB 'integration_*'
        ELSE 0 END";

pub(super) const TASK_INTEGRATION_RETRY_READY: &str = "EXISTS(
    SELECT 1 FROM integration_steps s WHERE s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
     AND s.state IN ('sending','unknown','planned')
    ) AND NOT EXISTS(SELECT 1 FROM integration_steps s WHERE s.task_id=t.id
      AND s.sender_armed=1 AND s.state IN ('sending','unknown','planned'))";

pub(super) const LEGACY_LOCAL_INFRA_KIND: &str = "CASE
    WHEN t.held_reason='infra' AND t.prev_status='checking' AND t.result IS NOT NULL THEN 'checking'
    WHEN t.held_reason='infra' AND json_extract(t.counters,'$.launch_failures')>=3
      AND COALESCE(t.prev_status,'ready') IN ('claimed','ready','running') THEN 'launch'
    WHEN t.held_reason='analysis' AND json_extract(t.counters,'$.aux_restarts')>=3 THEN 'analysis'
    WHEN t.held_reason='children' AND t.plan_ready=0 AND t.plan_pending_id IS NULL
      AND json_extract(t.counters,'$.aux_restarts')>=3 THEN 'children'
    WHEN t.held_reason GLOB 'integration_*' AND json_extract(t.counters,'$.aux_restarts')>=3 THEN 'integration'
    ELSE NULL END";

pub(super) fn task_infra_retry_on(conn: &Connection, task: &str) -> Result<Option<InfraRetry>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(counters,'$.infra_retry') FROM tasks WHERE id=?1 AND
           json_extract(counters,'$.infra_retry.rev')=rev",
            [task],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    raw.as_deref().map(decode).transpose()
}

pub(super) fn write_task_infra_retry_tx(
    tx: &Transaction<'_>,
    task: &str,
    retry: Option<&InfraRetry>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET counters=CASE WHEN ?2 IS NULL THEN json_remove(counters,'$.infra_retry')
                   ELSE json_set(counters,'$.infra_retry',json(?2)) END WHERE id=?1",
        params![task, retry.map(encode_json).transpose()?]
    ));
    Ok(())
}

pub(super) fn task_infra_custody_open_on(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        &format!("SELECT {INFRA_TASK_CUSTODY_OPEN} FROM tasks t WHERE id=?1"),
        [task],
        |row| row.get(0)
    )))
}

pub(super) fn task_aux_restarts_on(conn: &Connection, task: &str) -> Result<u32> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE(json_extract(counters,'$.aux_restarts'),0) FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0)
    )))
}

pub(super) fn reset_task_aux_restarts_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET counters=json_set(counters,'$.aux_restarts',0) WHERE id=?1",
        [task]
    ));
    Ok(())
}

pub(super) fn record_task_analyst_failure_tx(
    tx: &Transaction<'_>,
    task: &str,
    analyst: &str,
    author: &str,
) -> Result<u32> {
    Ok(db!(tx.query_row(
        "UPDATE tasks SET current_attempt_id=?3,counters=json_set(counters,'$.aux_restarts',
            COALESCE(json_extract(counters,'$.aux_restarts'),0)+1)
         WHERE id=?1 AND status='held' AND held_reason='analysis' AND current_attempt_id=?2
         RETURNING json_extract(counters,'$.aux_restarts')",
        params![task, analyst, author],
        |row| row.get(0),
    )))
}

pub(super) fn restore_analysis_author_tx(
    tx: &Transaction<'_>,
    task: &str,
    analyst: &str,
    author: &str,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET current_attempt_id=?3
         WHERE id=?1 AND current_attempt_id=?2 AND status='held' AND held_reason='analysis'",
        params![task, analyst, author],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Analysis assignment changed before the decision",
        ));
    }
    Ok(())
}

pub(super) fn infra_fixed_owner_action(task: &str, rev: i64) -> String {
    format!(
        "After repairing the reported failure, run `swarm task infra-fixed --task-id {task} --expected-rev {rev} --id <ULID>`."
    )
}

// Select only the current failed start. A string match supports old holds
// written before workspace_base was recorded as typed evidence.
pub(super) const TASK_INFRA_PROBES: &str = "
    SELECT t.id AS task_id,t.project_id,i.scope_json,i.reason,
           CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.wait.retry_at_ms') END AS deadline,
           a.status IN ('stopped','lost') AND i.state IN ('refused','superseded','confirmed_absent')
             AND NOT EXISTS(SELECT 1 FROM task_runtime_intents p
               WHERE p.task_id=t.id AND p.attempt_id=a.attempt_id AND
                 (p.state IN ('sending','unknown') OR (p.kind='stop' AND p.state='planned'))) AS closed
    FROM tasks t JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
      AND a.attempt_id=t.current_attempt_id AND a.authorized_rev=t.rev AND a.role='executor'
    JOIN task_attempt_custody c ON c.task_id=t.id AND c.gen=t.gen AND c.attempt_id=a.attempt_id
    JOIN task_runtime_intents i ON i.op_id=(
        SELECT newest.op_id FROM task_runtime_intents newest
        WHERE newest.task_id=t.id AND newest.gen=t.gen AND newest.attempt_id=a.attempt_id
          AND newest.rev=t.rev AND newest.kind='start'
        ORDER BY newest.created_at DESC,newest.op_id DESC LIMIT 1)
    WHERE t.status='held' AND t.held_reason='infra' AND c.workspace_state='not_reserved'
      AND (t.prev_status IS NULL OR t.prev_status IN ('ready','claimed'))
      AND (a.status<>'lost' OR a.native_work='confirmed_absent')
      AND CASE WHEN json_valid(i.reason) THEN (
        json_extract(i.reason,'$.wait.workspace_base')=1 OR
        trim(substr(json_extract(i.reason,'$.wait.detail'),
          instr(json_extract(i.reason,'$.wait.detail'),':')+1)) IN (
          'Configure an approved origin publication endpoint for the change Task',
          'Swarm could not fetch the Project''s approved origin/main'
        )) ELSE 0 END";

pub struct TaskExportNotice {
    pub task_id: String,
    pub rev: i64,
    pub id: String,
    pub reason: String,
}

/// Immutable parent provenance used while admitting an aggregate reviewer.
/// The plan author is retained separately from the parent report scope so a
/// reviewer can be checked against the exact manager Attempt and route that
/// produced the accepted split.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct TaskAggregateReview {
    pub task_id: String,
    pub rev: i64,
    pub r#gen: i64,
    pub project_id: String,
    pub author_attempt_id: String,
    pub author_route: AcceptedRouteBinding,
    pub author_family: Option<String>,
}

const MAX_AGGREGATE_REPORT_BYTES: usize = core::limits::MAX_FRAME_BYTES / 2;

const MAX_CONTROL_RECORD: usize = core::limits::MAX_FRAME_BYTES;
const CONTROL_REPLAY_MISMATCH: &str = "Restored Task control differs from original admission";
const CONTROL_REPLAY_GUARD: &str = "task_control_replay_guard";

pub(super) fn task_control_replay_active(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_temp_schema WHERE type='trigger' AND name=?1)",
            [CONTROL_REPLAY_GUARD],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlRecord {
    version: u8,
    seq: i64,
    previous: String,
    id: String,
    principal: String,
    method: String,
    digest: Vec<u8>,
    payload: Value,
    at: i64,
    before: i64,
    after: i64,
    context: String,
    outcome: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    dependency_gate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    submission: Option<ControlSubmission>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    adoption_claim: Option<crate::TaskClaimInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    field_intent_v1: Option<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlSubmission {
    at: i64,
    data: Value,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct TaskPlanMember {
    task_id: String,
    rev: i64,
    criteria: Vec<String>,
}

const CANCELLED_PLAN_CHILD: &str = "
    SELECT child.id FROM json_each(parent.children) member
    JOIN tasks child ON child.id=json_extract(member.value,'$.task_id')
      AND child.parent=parent.id
    WHERE child.status='cancelled'";

const WAITING_CHILDREN: &str = "
    parent.mode='aggregate' AND parent.status='held' AND parent.plan_ready
    AND parent.plan_pending_id IS NULL AND (
        parent.held_reason='children'
        OR (parent.held_reason='blocked:owner_stop' AND parent.held_reason_before='children')
    )";

const REBASED_REVIEW_RESERVATIONS: &str = "
    SELECT t.id,s.updated_at AS reserved_at,
           60000*json_extract(workflow.definition,'$.limits.review_ttl_min') AS ttl
    FROM tasks t
    JOIN integration_steps s ON s.id=json_extract(t.result,'$.scope.op_id')
      AND s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
    JOIN accepted_definitions workflow ON workflow.kind='workflow'
      AND workflow.revision=json_extract(t.result,'$.workflow_rev')
    WHERE t.status='review' AND t.queue_ticket>0
      AND s.kind='merge_test' AND s.state='done' AND s.outcome='rebased'";

const TASK_SUMMARY_COLUMNS: &str = "
    t.id,t.rev,t.gen,t.status,t.held_reason,t.kind,t.mode,t.review,
    t.creation_workflow_rev,t.plan_ready,
    (SELECT p.rev FROM export_pending p WHERE p.task_id=t.id AND p.exported_oid IS NOT NULL
       ORDER BY p.rev DESC LIMIT 1),
    (SELECT p.blocked_reason FROM export_pending p WHERE p.task_id=t.id AND p.blocked_reason IS NOT NULL
       ORDER BY p.rev LIMIT 1),
    t.project_id";

pub(super) const PENDING_TASK_DONE: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    JOIN events e ON json_extract(e.data,'$.task_id')=t.id AND e.seq>t.done_seq
    WHERE e.kind='task.done_submitted' AND e.source='daemon'
      AND a.role='executor' AND a.authorized_rev=t.rev
      AND json_extract(e.data,'$.scope.rev')=t.rev
      AND json_extract(e.data,'$.scope.gen')=t.gen
      AND json_extract(e.data,'$.scope.attempt_id')=t.current_attempt_id";

pub(super) const TASK_DONE_DISPATCHABLE: &str = "AND t.status='running' AND a.status='running'";

pub(super) struct TaskAdmission<'a> {
    principal: &'a str,
    id: &'a str,
    method: &'a str,
    secrets: &'a core::SecretPolicy,
    now: i64,
    payload: Value,
    digest: Vec<u8>,
    trigger: Option<crate::TriggerAdmission<'a>>,
    delegation: Option<DelegatedTaskFence>,
    replay_adopt_outcome: Option<&'a str>,
}

pub(super) struct TaskAdmissionOutcome<T> {
    pub(super) response: T,
    pub(super) task_id: String,
    pub(super) receipt: Value,
    pub(super) event_kind: &'static str,
    pub(super) events: Vec<Event>,
    pub(super) requeue: bool,
}

impl<'a> TaskAdmission<'a> {
    pub(super) fn prepare(
        principal: &'a str,
        id: &'a str,
        method: &'a str,
        request: &impl serde::Serialize,
        secrets: &'a core::SecretPolicy,
        now: i64,
    ) -> Result<Self> {
        validate_ulid(id)?;
        require_nonempty(principal, "principal")?;
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task request encoding failed"))?;
        let digest = canonical::digest(&payload)?;
        Ok(Self {
            principal,
            id,
            method,
            secrets,
            now,
            payload,
            digest,
            trigger: None,
            delegation: None,
            replay_adopt_outcome: None,
        })
    }

    pub(super) fn with_replay_adopt_outcome(mut self, outcome: &'a str) -> Self {
        self.replay_adopt_outcome = Some(outcome);
        self
    }

    fn commit(
        self,
        tx: &Transaction<'_>,
        apply: impl FnOnce(&Transaction<'_>) -> Result<TaskMutationResponse>,
    ) -> Result<Change<TaskMutationResponse>> {
        let method = self.method;
        self.commit_with(tx, |tx, _| {
            let response = apply(tx)?;
            Ok(TaskAdmissionOutcome {
                task_id: response.task_id.clone(),
                receipt: admission_response(&response)?,
                response,
                event_kind: if method == TASK_INFRA_FIXED_METHOD {
                    TASK_INFRA_FIXED_METHOD
                } else {
                    "task.created"
                },
                events: Vec::new(),
                requeue: false,
            })
        })
    }

    pub(super) fn replay_on<T: serde::de::DeserializeOwned>(
        &self,
        db: &Connection,
    ) -> Result<Option<T>> {
        // Delegated receipts require the same transaction-level authority as a write.
        if self.delegation.is_some() {
            return Ok(None);
        }
        replay(db, self.id, self.principal, self.method, &self.digest)
    }

    pub(super) fn commit_with<T: serde::Serialize + serde::de::DeserializeOwned>(
        self,
        tx: &Transaction<'_>,
        apply: impl FnOnce(&Transaction<'_>, &Value) -> Result<TaskAdmissionOutcome<T>>,
    ) -> Result<Change<T>> {
        let Self {
            principal,
            id,
            method,
            secrets,
            now,
            payload,
            digest,
            trigger,
            delegation,
            replay_adopt_outcome,
        } = self;
        let receipt_principal = delegation
            .as_ref()
            .map_or(principal, |fence| fence.receipt_principal(method));
        let verified_scope = delegation
            .as_ref()
            .map(|fence| fence.verify_tx(tx, method, &payload))
            .transpose()?;
        let replayed = if let Some(fence) = &delegation {
            fence.replay::<T>(tx, id, method, &digest)?
        } else {
            replay(tx, id, principal, method, &digest)?
        };
        if let Some(value) = replayed {
            return Ok(Change::without_events(value));
        }
        if let Some(verified) = &verified_scope {
            verified.require_fresh_tx(tx)?;
        }
        if command_binding(tx, id)?.is_some() || write_exists(tx, id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Task operation id is already bound to another mutation",
            ));
        }
        ensure_no_digest_id(tx, id, "Task operation id is bound to a completion digest")?;
        let trigger = if let Some(trigger) = trigger {
            Some((trigger, trigger.require_current_tx(tx, id)?))
        } else {
            validate_id_age(id, now)?;
            None
        };
        if secrets.contains_native_value(&payload) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task definition contains a credential",
            ));
        }
        RemoteFence::refuse_unfenced(principal)?;
        let verified_delegation = delegation.as_ref().zip(verified_scope);
        let mut control = match verified_delegation {
            Some(_) => None,
            None => task_control_context(tx, principal, method, &payload)?,
        };
        let TaskAdmissionOutcome {
            response: value,
            task_id,
            mut receipt,
            event_kind,
            mut events,
            requeue,
        } = apply(tx, &payload)?;
        if let Some((_, context)) = &mut control
            && matches!(method, "task.stop" | "task.resume")
        {
            *context = core::task_revision_digest(encode_json(&(&*context, &receipt))?.as_bytes());
        }
        if let Some((_, cause)) = &trigger
            && principal == "trigger"
        {
            match (method, event_kind) {
                ("task.create", "task.created") if task_id == id => {
                    // Exact replay returned before creation.
                    receipt["_trigger_origin"] = json!(cause);
                }
                ("triggers.folder_intake", "trigger.folder_intake") => {
                    // A scheduled replay of an existing brief has a
                    // different event kind and never rewrites its birth.
                    record_triggered_folder_birth_tx(tx, &task_id, cause)?;
                }
                _ => {}
            }
        }
        insert_write_tx(tx, id, receipt_principal, method, &digest, "null", now)?;
        insert_task_admission_tx(
            tx,
            id,
            receipt_principal,
            method,
            &digest,
            &task_id,
            &receipt,
            now,
        )?;
        let mut event_data = json!(value);
        if matches!(method, "task.steer" | "task.interrupt") {
            event_data = event_data["receipt"].clone();
        }
        if method == TASK_GATE_DECIDE {
            event_data["gate_id"] = payload["gate_id"].clone();
            if let Some(reason) = payload.get("reject") {
                event_data["reason"] = reason.clone();
            }
        }
        // A trigger owns its admission events, including a replay of a folder
        // brief whose existing Task may have a different birth.
        let event = if trigger.is_some() || method == "triggers.folder_intake" {
            insert_daemon_event(tx, now, event_kind, "task", None, None, event_data)?
        } else {
            insert_task_event(tx, now, event_kind, &task_id, event_data)?
        };
        // Correction order and the pause lookup need the admission position
        // after event retention. A pausing Stop receipt is a wrapper object;
        // other Stop receipts are replayed whole and stay unchanged.
        if matches!(method, "task.steer" | "task.interrupt" | "task.stop") {
            db!(tx.execute(
                "UPDATE task_admissions SET receipt=json_set(receipt,'$.admission_seq',?2)
                 WHERE id=?1 AND (?3 OR json_type(receipt,'$.pause')='object')",
                params![id, event.seq, method != "task.stop"],
            ));
        }
        if requeue {
            record_task_queue_ticket_tx(tx, &task_id, event.seq)?;
        }
        events.push(event);
        if let Some((fence, scope)) = verified_delegation {
            let outcome =
                json!({"task_id": &task_id, "event": event_kind, "status": receipt.get("status")});
            events.push(fence.audit_tx(tx, now, id, method, &scope.primary_project, outcome)?);
        }
        record_task_control_tx(
            tx,
            control,
            principal,
            method,
            &digest,
            payload,
            secrets,
            &value,
            &events,
            now,
            replay_adopt_outcome,
            receipt.get("field_intent_v1").and_then(Value::as_str),
        )?;
        if let Some((trigger, cause)) = trigger {
            trigger.complete_tx(tx, cause, &mut events)?;
        }
        Ok(Change { value, events })
    }
}

pub(super) fn admission_response(response: &impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(response)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task receipt encoding failed"))
}

pub(super) fn create_task_definition_tx(
    tx: &Transaction<'_>,
    request: &TaskCreateRequest,
    policy: Result<AcceptedWorkflowPolicy>,
    scope_admission: Result<()>,
    now: i64,
) -> Result<TaskMutationResponse> {
    request.validate()?;
    require_registered_task_project(tx, &request.definition.project_id)?;
    scope_admission?;
    let policy = policy?;
    check_dependencies(tx, &request.id, &request.definition.depends)?;
    let mut definition = request.definition.clone();
    let review = *definition.review.get_or_insert(policy.review.enabled);
    let (status, held_reason) = match definition.mode {
        TaskMode::Direct => (TaskStatus::Ready, None),
        TaskMode::Aggregate => (TaskStatus::Held, Some("children")),
    };
    db!(tx.execute(
    "INSERT INTO tasks(id,rev,status,request,scope,kind,mode,review,depends,held_reason,project_id,
       budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,usd_left,
       counters,created_at,updated_at)
     VALUES (?1,1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?1,?11,0,0,NULL,?12,?13,?13)",
    params![request.id, enum_text(status)?, definition.source_request,
        encode_json(&definition.scope)?, enum_text(definition.kind)?,
        enum_text(definition.mode)?, review, encode_json(&definition.depends)?,
        held_reason, definition.project_id, policy.workflow_rev, initial_task_counters()?, now],
));
    insert_revision(tx, &request.id, 1, None, &definition)?;
    sync_task_wait_tx(tx, &request.id, held_reason, now)?;
    Ok(TaskMutationResponse {
        id: request.id.clone(),
        task_id: request.id.clone(),
        rev: 1,
        status,
        held_reason: held_reason.map(str::to_owned),
        plan_ready: false,
        edit_disposition: None,
    })
}

/// The folder timer owner commits the source, timer receipt and Task together.
/// Attach a scheduled folder firing only to the Task it actually created,
/// without making source-dedupe replays retroactive owners.
fn record_triggered_folder_birth_tx(
    tx: &Transaction<'_>,
    task: &str,
    cause: &core::EventCause,
) -> Result<()> {
    if cause.trigger_path.is_empty() || cause.validate().is_err() || cause.command_id == task {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid folder Task birth cause",
        ));
    }
    let changed = tx
        .execute(
            "UPDATE task_admissions SET receipt=json_set(receipt,'$._trigger_origin',json(?2))
         WHERE id=?1 AND task_id=?1 AND principal='folder' AND method='task.create'
           AND json_type(receipt,'$._trigger_origin') IS NULL",
            params![task, encode_json(cause)?],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "The new folder Task has no unique birth receipt",
        ));
    }
    Ok(())
}

pub(super) fn create_folder_task_tx(
    tx: &Transaction<'_>,
    request: &TaskCreateRequest,
    workflow_revision: i64,
    secrets: &core::SecretPolicy,
    now: i64,
) -> Result<Change<TaskMutationResponse>> {
    let admission =
        TaskAdmission::prepare("folder", &request.id, "task.create", request, secrets, now)?;
    admission.commit(tx, |tx| {
        let (workflow_rev, workflow) = accepted_task_workflow(tx)?;
        if workflow_rev != workflow_revision {
            return Err(Error::new(
                ErrorCode::BadState,
                "Workflow changed before folder Task admission",
            ));
        }
        let policy = AcceptedWorkflowPolicy {
            workflow_rev,
            review: workflow.review,
        };
        create_task_definition_tx(tx, request, Ok(policy), Ok(()), now)
    })
}

pub(super) type RemoteAccessGrantLoader =
    dyn Fn(&core::RemoteIdentity) -> Result<core::RemoteAccessGrant> + Send + Sync;

/// One remote manager mutation: the verified Access identity and the Grant
/// revision the daemon authorized. A remote manager acts with delegated Owner
/// authority narrowed by its Grant: the admitting transaction rechecks the
/// current Grant, resolves every Project the request touches and commits a
/// redacted `remote.mutation` Event with the outcome.
#[derive(Clone)]
pub(super) struct RemoteFence {
    identity: core::RemoteIdentity,
    expires_at: u64,
    grant_revision: u64,
    load: std::sync::Arc<RemoteAccessGrantLoader>,
}

const LOCAL_MANAGER_MUTATION: &str = "task.manager_mutation";
const LOCAL_MANAGER_ATTRIBUTION: &str = "task.manager_attribution";

#[derive(Clone)]
pub(super) enum DelegatedTaskFence {
    Remote(RemoteFence),
    Project {
        actor: String,
        lease: project_assignment::LocalTaskAssignment,
    },
}

impl DelegatedTaskFence {
    pub(super) fn verify_tx(
        &self,
        tx: &Transaction<'_>,
        method: &str,
        payload: &Value,
    ) -> Result<VerifiedProjectScope> {
        match self {
            Self::Remote(fence) => fence.verify_tx(tx, method, RemoteScope::Task(payload)),
            Self::Project { actor, lease } => {
                let refuse = project_assignment::local_task_scope_refusal;
                if !core::api::PROJECT_MANAGER_TASK_METHODS.contains(&method)
                    || !core::api::discovery::method(method).is_some_and(|decl| decl.mutates)
                    || project_assignment::local_task_assignment_on(tx, actor)?.as_ref()
                        != Some(lease)
                {
                    return Err(refuse());
                }
                let (projects, disables_review) =
                    task_projects_on(tx, method, payload, |_| refuse())?;
                if projects.is_empty() || projects.iter().any(|project| project != &lease.project) {
                    return Err(refuse());
                }
                Ok(VerifiedProjectScope {
                    primary_project: lease.project.clone(),
                    projects: vec![lease.project.clone()],
                    task_id: payload["task_id"].as_str().map(str::to_owned),
                    task_disables_review: disables_review,
                    review_refusal: "A Project manager must preserve required Task review",
                })
            }
        }
    }

    pub(super) fn receipt_principal(&self, method: &str) -> &str {
        match self {
            // Preserve the receipt identity shipped in the create-only slice.
            Self::Project { actor, .. } if method == "task.create" => actor,
            // Legacy pause, correction and Gate readers select Owner receipts.
            _ => "owner",
        }
    }

    pub(super) fn replay<T: serde::de::DeserializeOwned>(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        digest: &[u8],
    ) -> Result<Option<T>> {
        match self {
            Self::Remote(fence) => fence.replay(conn, id, method, digest),
            Self::Project { actor, lease } => replay_delegated_task(
                conn,
                id,
                method,
                digest,
                |principal| {
                    if method == "task.create" {
                        return Ok(principal == actor);
                    }
                    Ok(principal == "owner"
                        && project_manager_receipt_on(conn, id, method, Some((actor, lease)))?)
                },
                project_assignment::local_task_scope_refusal,
            ),
        }
    }

    pub(super) fn audit_tx(
        &self,
        tx: &Transaction<'_>,
        now: i64,
        id: &str,
        method: &str,
        project: &str,
        outcome: Value,
    ) -> Result<Event> {
        match self {
            Self::Remote(fence) => fence.audit_tx(tx, now, id, method, project, outcome),
            Self::Project { actor, lease } => {
                if method != "task.create" {
                    record_project_manager_receipt_tx(tx, id, method, actor, lease)?;
                }
                insert_daemon_event(
                    tx,
                    now,
                    LOCAL_MANAGER_MUTATION,
                    "task",
                    None,
                    None,
                    json!({"request_id": id, "actor": actor, "project_id": project, "method": method,
                        "epoch": lease.epoch, "revision": lease.revision, "outcome": outcome}),
                )
            }
        }
    }
}

fn project_manager_attribution_id(id: &str) -> String {
    format!("task-manager-attribution/{id}")
}

fn record_project_manager_receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    method: &str,
    actor: &str,
    lease: &project_assignment::LocalTaskAssignment,
) -> Result<()> {
    // Rollback readers use the original Owner receipt. Keep attribution in a
    // companion admission so it shares the receipt's retention, not the Event's.
    let attribution = encode_json(&json!({"method": method, "project_id": lease.project,
        "epoch": lease.epoch, "revision": lease.revision}))?;
    let inserted = db!(tx.execute(
        "INSERT INTO task_admissions(id,principal,method,digest,task_id,receipt,created_at)
         SELECT ?1,?2,?3,digest,task_id,?4,created_at FROM task_admissions
         WHERE id=?5 AND method=?6 AND principal='owner'",
        params![
            project_manager_attribution_id(id),
            actor,
            LOCAL_MANAGER_ATTRIBUTION,
            attribution,
            id,
            method
        ],
    ));
    if inserted != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Delegated Task receipt is missing",
        ));
    }
    Ok(())
}

fn project_manager_receipt_on(
    conn: &Connection,
    id: &str,
    method: &str,
    caller: Option<(&str, &project_assignment::LocalTaskAssignment)>,
) -> Result<bool> {
    let (actor, project, epoch, revision) = caller.map_or((None, None, 0, 0), |(actor, lease)| {
        (
            Some(actor),
            Some(lease.project.as_str()),
            lease.epoch,
            lease.revision,
        )
    });
    let attributed: Option<bool> = db!(conn
        .query_row(
            "SELECT (?4 IS NULL OR (json_extract(receipt,'$.method')=?3
              AND principal=?4 AND json_extract(receipt,'$.project_id')=?5
              AND json_extract(receipt,'$.epoch')=?6 AND json_extract(receipt,'$.revision')=?7))
         FROM task_admissions WHERE id=?1 AND method=?2",
            params![
                project_manager_attribution_id(id),
                LOCAL_MANAGER_ATTRIBUTION,
                method,
                actor,
                project,
                epoch,
                revision
            ],
            |row| row.get(0),
        )
        .optional());
    if let Some(attributed) = attributed {
        return Ok(attributed);
    }
    // Review builds recorded only the Event. Use it while that evidence exists.
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE kind=?1
         AND ts=(SELECT created_at FROM task_admissions WHERE id=?2 AND method=?3)
         AND json_extract(data,'$.request_id')=?2
         AND json_extract(data,'$.method')=?3
         AND (?4 IS NULL OR (json_extract(data,'$.actor')=?4 AND json_extract(data,'$.project_id')=?5
                           AND json_extract(data,'$.epoch')=?6 AND json_extract(data,'$.revision')=?7)))",
        params![LOCAL_MANAGER_MUTATION, id, method, actor, project, epoch, revision],
        |row| row.get(0),
    ).map_err(sql_error!())
}

/// The Projects one remote mutation touches; all must be in the Grant.
pub(super) enum RemoteScope<'a> {
    /// Task id, definition Project and dependencies named in the payload.
    Task(&'a Value),
    /// Mail recipients by their registered Agent Project.
    Agents(&'a [String]),
}

pub(super) struct VerifiedProjectScope {
    pub(super) primary_project: String,
    projects: Vec<String>,
    task_id: Option<String>,
    task_disables_review: bool,
    review_refusal: &'static str,
}

impl VerifiedProjectScope {
    pub(super) fn require_fresh_tx(&self, tx: &Transaction<'_>) -> Result<()> {
        if self.task_disables_review {
            let task_requires_review = match self.task_id.as_deref() {
                Some(task_id) => task_summary(tx, task_id)?.review,
                None => false,
            };
            if task_requires_review || accepted_task_workflow(tx)?.1.review.enabled {
                return Err(Error::new(ErrorCode::NotAllowed, self.review_refusal));
            }
        }
        self.require_no_pending_transfer_tx(tx)
    }

    pub(super) fn require_no_pending_transfer_tx(&self, tx: &Transaction<'_>) -> Result<()> {
        for project in &self.projects {
            project_transfer::require_no_intent(tx, project)?;
        }
        Ok(())
    }
}

impl RemoteFence {
    pub(super) fn receipt_principal(&self) -> String {
        // Receipts keep the delegated Owner principal that every release
        // reads, so a rollback interprets them as before. The retained
        // `remote.mutation` Event holds the verified identity digest.
        "owner".to_owned()
    }

    /// The receipt binding belongs to this caller: an `owner` receipt with this
    /// identity's `remote.mutation` Event, or an identity-principal receipt.
    fn owns_binding(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        principal: &str,
    ) -> Result<bool> {
        Ok(principal == self.identity.principal()
            || principal == "owner" && self.has_audit_provenance(conn, id, method)?)
    }

    pub(super) fn replay<T: serde::de::DeserializeOwned>(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        digest: &[u8],
    ) -> Result<Option<T>> {
        replay_delegated_task(
            conn,
            id,
            method,
            digest,
            |principal| self.owns_binding(conn, id, method, principal),
            || remote_scope_denial("Task receipt is outside the caller's method or identity scope"),
        )
    }

    fn has_audit_provenance(&self, conn: &Connection, id: &str, method: &str) -> Result<bool> {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE kind='remote.mutation'
             AND json_extract(data,'$.request_id')=?1
             AND json_extract(data,'$.method')=?2
             AND json_extract(data,'$.identity_sha256')=?3)",
            params![id, method, self.identity.digest()],
            |row| row.get(0),
        )
        .map_err(sql_error!())
    }

    pub(super) fn replay_write(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        digest: &[u8],
    ) -> Result<Option<String>> {
        let Some((principal, bound_method, bound_digest, result)) = super::write_binding(conn, id)?
        else {
            return Ok(None);
        };
        if bound_method != method || !self.owns_binding(conn, id, method, &principal)? {
            return Err(remote_scope_denial(
                "write receipt is outside the caller's method or identity scope",
            ));
        }
        if bound_digest == digest {
            return Ok(Some(result));
        }
        Err(Error::new(
            ErrorCode::IdConflict,
            "write id is already bound to a different payload",
        ))
    }

    /// Whether this caller holds the write receipt for `id` with this method and
    /// payload. Never an error, so it reveals nothing before the scope check.
    fn holds_write_tx(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        digest: &[u8],
    ) -> Result<bool> {
        let Some((principal, bound_method, bound_digest, _)) = super::write_binding(conn, id)?
        else {
            return Ok(false);
        };
        Ok(bound_method == method
            && bound_digest == digest
            && self.owns_binding(conn, id, method, &principal)?)
    }

    /// A remote principal acts only through [`Store::as_remote_manager`].
    pub(super) fn refuse_unfenced(principal: &str) -> Result<()> {
        if principal.starts_with(core::REMOTE_ACCESS_PRINCIPAL_PREFIX) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote mutation requires its Access Grant",
            ));
        }
        Ok(())
    }

    /// Admit mail whose recipients must all belong to granted Projects.
    pub(super) fn admit_recipients_tx(
        &self,
        tx: &Transaction<'_>,
        method: &str,
        agents: &[String],
        reply_to_delivery: Option<&str>,
        (id, digest): (&str, &[u8]),
    ) -> Result<VerifiedProjectScope> {
        // A denied Grant must return before any delivery or receipt lookup.
        let grant = self.verify_grant_tx(tx, method)?;
        let mut participants = agents.to_vec();
        if let Some(reply) = reply_to_delivery {
            let source: Option<(String, i64)> = tx
                .query_row(
                    "SELECT sender,recipient FROM messages WHERE delivery_id=?1",
                    [reply],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            match source {
                Some((sender, recipient)) if recipient > 0 => {
                    participants.push(super::format_agent_id(recipient));
                    if sender != "owner" && sender != core::api::SWARM_MAIL_SENDER {
                        participants.push(sender);
                    }
                }
                // Retention removed the replied-to delivery. This caller's
                // readback of its committed reply is scoped by its recipients;
                // a new reply cannot be scoped and is refused.
                None if self.holds_write_tx(tx, id, method, digest)? => {}
                None => return Err(remote_scope_denial("reply delivery does not exist")),
                Some(_) => {
                    return Err(remote_scope_denial(
                        "reply delivery has a non-Agent recipient",
                    ));
                }
            }
        }
        Self::verify_scope_tx(tx, method, RemoteScope::Agents(&participants), &grant)
    }

    /// Verify current Grant and scope inside the mutation transaction.
    pub(super) fn verify_tx(
        &self,
        tx: &Transaction<'_>,
        method: &str,
        scope: RemoteScope<'_>,
    ) -> Result<VerifiedProjectScope> {
        let grant = self.verify_grant_tx(tx, method)?;
        Self::verify_scope_tx(tx, method, scope, &grant)
    }

    fn verify_grant_tx(
        &self,
        tx: &Transaction<'_>,
        method: &str,
    ) -> Result<core::RemoteAccessGrant> {
        let grant = (self.load)(&self.identity)?;
        let method_decl = core::api::discovery::method(method).ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "method is not registered for remote access",
            )
        })?;
        let admitted_at: i64 = db!(tx.query_row(
            "SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)",
            [],
            |row| row.get(0),
        ));
        if !grant.matches_identity(&self.identity) {
            return Err(remote_scope_denial(
                "remote Access identity differs from the Grant",
            ));
        }
        if grant.revision != self.grant_revision {
            return Err(remote_scope_denial("remote access Grant revision changed"));
        }
        if self.expires_at.saturating_mul(1_000) <= admitted_at.max(0) as u64 {
            return Err(remote_scope_denial(
                "remote Access identity expired before admission",
            ));
        }
        if grant.expires_utc_ms <= admitted_at {
            return Err(remote_scope_denial(
                "remote access Grant expired before admission",
            ));
        }
        if !grant.allows(method, admitted_at)
            || !method_decl.remote
            || !method_decl
                .principals
                .contains(&core::api::discovery::MethodPrincipal::RemoteManager)
            || !method_decl.mutates
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote access grant does not authorize this mutation",
            ));
        }
        Ok(grant)
    }

    fn verify_scope_tx(
        tx: &Transaction<'_>,
        method: &str,
        scope: RemoteScope<'_>,
        grant: &core::RemoteAccessGrant,
    ) -> Result<VerifiedProjectScope> {
        let task_id = match scope {
            RemoteScope::Task(payload) => payload["task_id"].as_str().map(str::to_owned),
            RemoteScope::Agents(_) => None,
        };
        let (mut projects, task_disables_review) = match scope {
            RemoteScope::Task(payload) => {
                task_projects_on(tx, method, payload, remote_scope_denial)?
            }
            RemoteScope::Agents(agents) => {
                let mut projects = Vec::new();
                for agent in agents {
                    let agent_id = core::parse_agent_id(agent)
                        .map_err(|_| remote_scope_denial("invalid Agent in mail scope"))?;
                    let project: Option<String> = db!(tx
                        .query_row(
                            "SELECT project FROM agents WHERE id=?1",
                            [agent_id],
                            |row| row.get(0),
                        )
                        .optional());
                    projects
                        .push(project.ok_or_else(|| remote_scope_denial("Agent does not exist"))?);
                }
                (projects, false)
            }
        };
        let primary_project = projects
            .first()
            .cloned()
            .ok_or_else(|| remote_scope_denial("mutation has no Project scope"))?;
        if projects
            .iter()
            .any(|project| !grant.allows_project(project))
        {
            return Err(remote_scope_denial(
                "mutation touches a Project outside the remote Grant",
            ));
        }
        projects.sort();
        projects.dedup();
        for project in &projects {
            require_registered_task_project(tx, project).map_err(|error| {
                if error.code == ErrorCode::NotFound {
                    remote_scope_denial("Project is no longer registered")
                } else {
                    error
                }
            })?;
        }
        Ok(VerifiedProjectScope {
            primary_project,
            projects,
            task_id,
            task_disables_review,
            review_refusal: "A remote manager must preserve required Task review",
        })
    }

    pub(super) fn identity_sha256(&self) -> String {
        self.identity.digest()
    }

    pub(super) fn grant_revision(&self) -> u64 {
        self.grant_revision
    }

    /// Commit the redacted audit Event in the admitting transaction. Access
    /// values, tokens and call arguments are not retained.
    pub(super) fn audit_tx(
        &self,
        tx: &Transaction<'_>,
        now: i64,
        request_id: &str,
        method: &str,
        project: &str,
        outcome: Value,
    ) -> Result<Event> {
        insert_daemon_event(
            tx,
            now,
            "remote.mutation",
            "task",
            None,
            None,
            json!({
                "request_id": request_id,
                "principal_type": "remote_manager",
                "identity_sha256": self.identity.digest(),
                "method": method,
                "project_id": project,
                "outcome": outcome,
            }),
        )
    }
}

fn task_projects_on(
    tx: &Transaction<'_>,
    method: &str,
    payload: &Value,
    refuse: impl Fn(&'static str) -> Error,
) -> Result<(Vec<String>, bool)> {
    let lookup =
        |task: &str| task_project_on(tx, task)?.ok_or_else(|| refuse("Task does not exist"));
    let mut projects = Vec::new();
    let task = payload["task_id"].as_str();
    if let Some(task) = task {
        projects.push(lookup(task)?);
    }
    let definition = &payload["definition"];
    if let Some(project) = definition["project_id"].as_str() {
        projects.push(project.to_owned());
    }
    for dependency in definition["depends"].as_array().into_iter().flatten() {
        projects.push(lookup(dependency.as_str().unwrap_or_default())?);
    }
    if method == TASK_GATE_DECIDE
        && let (Some(task), Some(gate)) = (task, payload["gate_id"].as_str())
    {
        for dependency in dependency_gate_depends_tx(tx, task, gate)? {
            projects.push(lookup(&dependency)?);
        }
    }
    Ok((projects, definition["review"] == Value::Bool(false)))
}

fn task_project_on(conn: &Connection, task: &str) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row("SELECT project_id FROM tasks WHERE id=?1", [task], |row| {
            row.get(0)
        })
        .optional()))
}

/// Dependencies proposed by Dependency Gate `gate` of `task`. The retained
/// `task.dependency_proposed` Event keeps them after the decision.
fn dependency_gate_depends_tx(tx: &Transaction<'_>, task: &str, gate: &str) -> Result<Vec<String>> {
    let raw: Option<String> = db!(tx
        .query_row(
            "SELECT json_extract(data,'$.subject.depends') FROM events
             WHERE kind='task.dependency_proposed' AND json_extract(data,'$.id')=?1
               AND json_extract(data,'$.task_id')=?2
             ORDER BY seq DESC LIMIT 1",
            params![gate, task],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    raw.as_deref()
        .map(decode)
        .transpose()
        .map(Option::unwrap_or_default)
}

fn remote_scope_denial(reason: &'static str) -> Error {
    Error::new(ErrorCode::NotAllowed, reason)
}

impl Store {
    pub fn set_remote_access_grant_policy(
        &mut self,
        load: impl Fn(&core::RemoteIdentity) -> Result<core::RemoteAccessGrant> + Send + Sync + 'static,
    ) {
        self.remote_access_grant_policy = Some(std::sync::Arc::new(load));
    }

    /// Run one synchronous Store mutation as a remote manager. `mutate`
    /// receives the delegated Owner principal; its admitting transaction
    /// applies the fence for the verified Access identity and the Grant
    /// revision the daemon authorized. The Owner control journal does not
    /// record fenced mutations.
    pub fn as_remote_manager<T>(
        &mut self,
        remote: &core::RemoteCallContext,
        grant_revision: u64,
        mutate: impl FnOnce(&mut Self, &str) -> Result<T>,
    ) -> Result<T> {
        let load = self.remote_access_grant_policy.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "remote access grants are unavailable",
            )
        })?;
        let fence = DelegatedTaskFence::Remote(RemoteFence {
            identity: remote.identity.clone(),
            expires_at: remote.expires_at,
            grant_revision,
            load,
        });
        self.as_delegated_task_manager(fence, mutate)
    }

    pub fn as_project_task_manager<T>(
        &mut self,
        actor: &str,
        mutate: impl FnOnce(&mut Self, &str) -> Result<T>,
    ) -> Result<T> {
        self.ensure_committed_reads()?;
        let lease = project_assignment::local_task_assignment_on(&self.connection, actor)?
            .ok_or_else(project_assignment::local_task_scope_refusal)?;
        self.as_delegated_task_manager(
            DelegatedTaskFence::Project {
                actor: actor.to_owned(),
                lease,
            },
            mutate,
        )
    }

    fn as_delegated_task_manager<T>(
        &mut self,
        fence: DelegatedTaskFence,
        mutate: impl FnOnce(&mut Self, &str) -> Result<T>,
    ) -> Result<T> {
        let previous = self.delegated_task_fence.replace(fence);
        let result = mutate(self, "owner");
        self.delegated_task_fence = previous;
        result
    }

    pub(super) fn delegated_task_fence(&self) -> Option<DelegatedTaskFence> {
        self.delegated_task_fence.clone()
    }

    /// The fence of the remote manager mutation in progress, if any.
    pub(super) fn remote_fence(&self) -> Option<RemoteFence> {
        match &self.delegated_task_fence {
            Some(DelegatedTaskFence::Remote(fence)) => Some(fence.clone()),
            _ => None,
        }
    }

    /// Prepare a Task admission with the current delegated authority, if any.
    pub(super) fn task_admission<'a>(
        &self,
        principal: &'a str,
        id: &'a str,
        method: &'a str,
        request: &impl serde::Serialize,
        secrets: &'a core::SecretPolicy,
        now: i64,
    ) -> Result<TaskAdmission<'a>> {
        if principal.starts_with("agent:")
            && core::api::PROJECT_MANAGER_TASK_METHODS.contains(&method)
        {
            return Err(project_assignment::local_task_scope_refusal());
        }
        let mut admission = TaskAdmission::prepare(principal, id, method, request, secrets, now)?;
        admission.delegation = self.delegated_task_fence();
        Ok(admission)
    }

    /// Commit a manual or trigger-backed folder intake through the shared Task
    /// admission receipt. The callback performs source dedupe and writes.
    pub(super) fn folder_task_admission_tx(
        &mut self,
        id: &str,
        request: &impl serde::Serialize,
        secrets: &core::SecretPolicy,
        now: i64,
        trigger: Option<crate::TriggerAdmission<'_>>,
        apply: impl FnOnce(
            &Transaction<'_>,
            &Value,
        ) -> Result<TaskAdmissionOutcome<TaskMutationResponse>>,
    ) -> Result<Change<TaskMutationResponse>> {
        let principal = if trigger.is_some() {
            "trigger"
        } else {
            "folder"
        };
        let mut admission = TaskAdmission::prepare(
            principal,
            id,
            "triggers.folder_intake",
            request,
            secrets,
            now,
        )?;
        admission.trigger = trigger;
        self.task_write(|tx| admission.commit_with(tx, |tx, payload| apply(tx, payload)))
    }
}

pub(super) fn folder_task_create_receipt_on(
    conn: &Connection,
    task_id: &str,
) -> Result<TaskMutationResponse> {
    let receipt: String = db!(conn.query_row(
        "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?1
         AND principal='folder' AND method='task.create'",
        [task_id],
        |row| row.get(0),
    ));
    decode(&receipt)
}

impl Store {
    /// Clear display/control pointers left by completed Tasks with settled reviewers.
    /// Verdict receipts and exact Attempt and custody records retain their identities.
    pub fn retire_completed_review_assignments(&mut self) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE tasks AS t SET current_attempt_id=NULL
                 WHERE t.status='done' AND t.current_attempt_id IS NOT NULL
                   AND EXISTS (SELECT 1 FROM task_attempts a
                     JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
                     WHERE a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
                       AND a.role='reviewer' AND a.status='stopped' AND c.stop_proof_json IS NOT NULL)
                   AND NOT EXISTS (SELECT 1 FROM task_runtime_intents i
                     WHERE i.attempt_id=t.current_attempt_id AND i.state IN ('planned','sending','unknown'))",
                [],
            ));
            Ok(())
        })
    }

    pub fn release_expired_integration_review_reservations(
        &mut self,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let mut statement = db!(tx.prepare_cached(&format!(
                "UPDATE tasks SET queue_ticket=0,updated_at=?1
                 WHERE id IN (SELECT id FROM ({REBASED_REVIEW_RESERVATIONS}) WHERE reserved_at<=?1-ttl)
                 RETURNING id"
            )));
            let tasks = db!(statement.query_map([now], |row| row.get::<_, String>(0)))
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?;
            tasks
                .into_iter()
                .map(|task| {
                    insert_task_event(
                        tx,
                        now,
                        "task.review_reservation_expired",
                        &task,
                        json!({"task_id":task}),
                    )
                })
                .collect()
        })
    }

    /// A committed event wakes only the parent that still owns this child.
    pub fn task_aggregate_parent_for_child(&self, child_id: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT parent.id FROM tasks child JOIN tasks parent ON parent.id=child.parent
             WHERE child.id=?1 AND child.status IN ('done','cancelled') AND {WAITING_CHILDREN}
             AND EXISTS (SELECT 1 FROM json_each(parent.children) member
                 WHERE json_extract(member.value,'$.task_id')=child.id
                 AND (child.status='cancelled' OR json_extract(member.value,'$.rev')=child.rev))"
        );
        self.connection
            .prepare_cached(&sql)
            .map_err(sql_error!())?
            .query_row([child_id], |row| row.get(0))
            .optional()
            .map_err(sql_error!())
    }

    pub fn task_aggregate_work_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT parent.id FROM tasks parent WHERE parent.plan_pending_id IS NOT NULL
             OR ({WAITING_CHILDREN} AND EXISTS ({CANCELLED_PLAN_CHILD}))
             OR (parent.mode='aggregate' AND parent.status='review'
                 AND parent.plan_ready AND parent.result IS NOT NULL
                 AND parent.current_attempt_id IS NULL)
             OR (parent.mode='aggregate' AND parent.kind='report'
                 AND parent.status='held' AND parent.held_reason='children'
                 AND parent.plan_ready AND parent.plan_pending_id IS NULL
                 AND parent.result IS NULL AND parent.children <> '[]'
                 AND NOT EXISTS (
                     SELECT 1 FROM json_each(parent.children) member
                     LEFT JOIN tasks child ON child.id=json_extract(member.value,'$.task_id')
                     WHERE child.id IS NULL OR child.parent<>parent.id
                        OR child.rev<>json_extract(member.value,'$.rev')
                        OR child.status<>'done'
                 )) ORDER BY parent.id"
        );
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    /// Recheck membership and the committed child outcome before changing the parent.
    pub fn replan_after_child_cancellation(
        &mut self,
        task_id: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        let sql = format!(
            "SELECT parent.held_reason,({CANCELLED_PLAN_CHILD} ORDER BY child.id LIMIT 1)
             FROM tasks parent WHERE parent.id=?1 AND {WAITING_CHILDREN}
             AND EXISTS ({CANCELLED_PLAN_CHILD})"
        );
        let cancelled_child = |conn: &Connection| -> Result<Option<(String, String)>> {
            conn.query_row(&sql, [task_id], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()
                .map_err(sql_error!())
        };
        if cancelled_child(&self.connection)?.is_none() {
            return Ok(Vec::new());
        }
        self.task_write(|tx| {
            let Some((reason, child)) = cancelled_child(tx)? else {
                return Ok(Vec::new());
            };
            if settled_plan_child_subtree_on(tx, task_id, &child)?.is_none() {
                return Ok(Vec::new());
            }
            db!(tx.execute(
                "UPDATE tasks SET plan_ready=0,updated_at=?2 WHERE id=?1",
                params![task_id, now],
            ));
            let mut wait = task_owner_wait(&reason);
            wait.reason = format!("Child Task {child} was cancelled.");
            if reason == "blocked:owner_stop" {
                wait.next_step = "Recheck the plan after the owner resumes the Task.".into();
                wait.owner_action = Some("Resume the Task when replanning may continue.".into());
            }
            super::coordination::sync_owner_wait_tx(
                tx,
                &format!("task:{task_id}"),
                Some(&wait),
                now,
            )?;
            Ok(vec![insert_task_event(
                tx,
                now,
                "task.child_cancelled",
                task_id,
                json!({"task_id":task_id,"child_task_id":child}),
            )?])
        })
    }

    pub fn task_result(&self, task: &str) -> Result<Option<TaskResult>> {
        self.ensure_committed_reads()?;
        task_result_on(&self.connection, task)
    }

    /// Return the current reviewer admission candidate for a frozen report or
    /// an aggregate whose planned children and dependencies are durably done.
    pub fn task_aggregate_review_candidate(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskAggregateReview>> {
        self.ensure_committed_reads()?;
        Ok(task_aggregate_review_on(&self.connection, task_id)?.map(|(candidate, _)| candidate))
    }

    pub fn create_task(
        &mut self,
        principal: &str,
        request: &TaskCreateRequest,
        policy: Result<AcceptedWorkflowPolicy>,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        self.admit_task(
            principal,
            &request.id,
            "task.create",
            request,
            secrets,
            now,
            |tx| create_task_definition_tx(tx, request, policy, scope_admission, now),
        )
    }

    pub fn create_task_from_trigger(
        &mut self,
        trigger: crate::TriggerAdmission<'_>,
        request: &TaskCreateRequest,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        let mut admission =
            TaskAdmission::prepare("trigger", &request.id, "task.create", request, secrets, now)?;
        admission.trigger = Some(trigger);
        let policy = self.current_workflow_policy();
        self.task_write(|tx| {
            admission.commit(tx, |tx| {
                create_task_definition_tx(tx, request, policy, scope_admission, now)
            })
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Task admission has one explicit identity, policy and transaction boundary"
    )]
    pub(super) fn admit_task(
        &mut self,
        principal: &str,
        id: &str,
        method: &str,
        request: &impl serde::Serialize,
        secrets: &core::SecretPolicy,
        now: i64,
        apply: impl FnOnce(&Transaction<'_>) -> Result<TaskMutationResponse>,
    ) -> Result<Change<TaskMutationResponse>> {
        let admission = self.task_admission(principal, id, method, request, secrets, now)?;
        self.ensure_committed_reads()?;
        if let Some(value) = admission.replay_on(&self.connection)? {
            return Ok(Change::without_events(value));
        }
        self.task_write(|tx| admission.commit(tx, apply))
    }

    pub fn launch_task_receipt(
        &self,
        launch: &SubmitCommand,
    ) -> Result<Option<TaskMutationResponse>> {
        self.ensure_committed_reads()?;
        let binding: Option<(String, String, String)> = db!(self
            .connection
            .query_row(
                "SELECT principal,method,receipt FROM task_admissions WHERE id=?1",
                [&launch.id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional());
        let Some((principal, method, raw)) = binding else {
            return Ok(None);
        };
        if principal == "owner"
            && matches!(
                method.as_str(),
                LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD
            )
        {
            let receipt: LaunchTaskReceipt = decode(&raw)?;
            if receipt.launch_digest == canonical::digest_serializable(launch)? {
                self.ensure_task_control_receipt_durable(&launch.id)?;
                return Ok(Some(receipt.response));
            }
        }
        Err(Error::new(
            ErrorCode::IdConflict,
            "Launch id is already bound to another Task request",
        ))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Launch authority and its two optional immutable bindings are explicit inputs"
    )]
    pub fn create_task_from_launch(
        &mut self,
        launch: &SubmitCommand,
        definition: TaskDefinition,
        policy: AcceptedWorkflowPolicy,
        binding: Option<TaskLaunchBinding>,
        check_binding: Option<TaskLaunchCheckBinding>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        if secrets.contains_native_value(&launch.args) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task launch contains a credential",
            ));
        }
        let method = if binding.is_some() {
            BOUND_LAUNCH_TASK_CREATE_METHOD
        } else {
            LAUNCH_TASK_CREATE_METHOD
        };
        let control = LaunchTaskControl {
            id: launch.id.clone(),
            launch_digest: canonical::digest_serializable(launch)?,
            definition,
            binding,
            check_binding,
        };
        self.admit_launch_task(method, control, Ok(policy), secrets, now)
    }

    pub fn task_launch_binding(&self, task: &str) -> Result<Option<TaskLaunchBinding>> {
        self.ensure_committed_reads()?;
        task_launch_binding_on(&self.connection, task)
    }

    pub fn task_launch_check_inputs(&self, task: &str) -> Result<Option<Vec<String>>> {
        self.ensure_committed_reads()?;
        Ok(task_launch_check_binding_on(&self.connection, task)?
            .map(|binding| binding.check_inputs))
    }

    fn admit_launch_task(
        &mut self,
        method: &str,
        control: LaunchTaskControl,
        policy: Result<AcceptedWorkflowPolicy>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        if control.binding.is_some() != (method == BOUND_LAUNCH_TASK_CREATE_METHOD) {
            return Err(control_error(
                "Task launch binding does not match its control method",
            ));
        }
        let admission =
            TaskAdmission::prepare("owner", &control.id, method, &control, secrets, now)?;
        let request = TaskCreateRequest {
            id: control.id.clone(),
            definition: control.definition,
        };
        self.task_write(|tx| {
            admission.commit_with(tx, |tx, _| {
                if let Some(binding) = &control.binding {
                    binding.validate()?;
                    let registration = super::projects::project_registration_tx(
                        tx,
                        &request.definition.project_id,
                    )?;
                    if registration
                        .as_ref()
                        .is_none_or(|project| !binding.matches_project(project))
                    {
                        return Err(Error::new(
                            ErrorCode::IdentityChanged,
                            "Task launch Project checkout changed",
                        ));
                    }
                    if let Some(route) = &binding.route {
                        let accepted = super::definitions::routes(tx)?;
                        let current_route = accepted.definition.as_ref().and_then(|routes| {
                            routes.route.iter().find(|candidate| {
                                candidate.id == route.route_id
                                    && candidate.harness == route.harness
                                    && candidate.model == route.model
                                    && candidate.account == route.account_id
                            })
                        });
                        let qualification =
                            super::definitions::latest_qualification(tx, &route.route_id)?;
                        let qualified = match &qualification {
                            Some(qualification)
                                if qualification
                                    .binding
                                    .accepted_route(route.routes_rev)
                                    .as_ref()
                                    == Some(route) =>
                            {
                                super::definitions::check_task_route_qualification(
                                    tx,
                                    &qualification.binding,
                                )? == core::api::RouteQualificationStatus::Qualified
                            }
                            _ => false,
                        };
                        if accepted.routes_rev != route.routes_rev
                            || current_route.is_none()
                            || !qualified
                        {
                            return Err(Error::new(
                                ErrorCode::StaleSubject,
                                "Task launch route qualification changed before admission",
                            ));
                        }
                    }
                }
                if let (Some(check_binding), Some(workflow_rev)) = (
                    &control.check_binding,
                    policy.as_ref().ok().map(|policy| policy.workflow_rev),
                ) {
                    validate_task_launch_check_binding_tx(
                        tx,
                        &request.definition,
                        workflow_rev,
                        check_binding,
                    )?;
                }
                let response = create_task_definition_tx(tx, &request, policy, Ok(()), now)?;
                let receipt = LaunchTaskReceipt {
                    response: response.clone(),
                    launch_digest: control.launch_digest,
                    binding: control.binding,
                    check_binding: control.check_binding,
                };
                Ok(TaskAdmissionOutcome {
                    task_id: response.task_id.clone(),
                    response,
                    receipt: admission_response(&receipt)?,
                    event_kind: "task.created",
                    events: Vec::new(),
                    requeue: false,
                })
            })
        })
    }

    pub fn list_tasks(
        &self,
        request: &TaskListRequest,
        secrets: &core::SecretPolicy,
    ) -> Result<TaskListResponse> {
        self.list_tasks_scoped(request, secrets, None)
    }

    pub fn list_tasks_scoped(
        &self,
        request: &TaskListRequest,
        secrets: &core::SecretPolicy,
        allowed_projects: Option<&[String]>,
    ) -> Result<TaskListResponse> {
        request.validate()?;
        self.ensure_committed_reads()?;
        if let (Some(project), Some(allowed)) = (&request.project_id, allowed_projects)
            && !allowed.iter().any(|candidate| candidate == project)
        {
            return Ok(TaskListResponse {
                tasks: Vec::new(),
                next_after: None,
            });
        }
        if allowed_projects.is_some_and(|allowed| allowed.is_empty()) {
            return Ok(TaskListResponse {
                tasks: Vec::new(),
                next_after: None,
            });
        }
        let (sql, scope) = if let Some(allowed) = allowed_projects {
            let selected = request
                .project_id
                .as_ref()
                .map_or(allowed, std::slice::from_ref);
            (
                format!(
                    "SELECT {TASK_SUMMARY_COLUMNS},json_extract(p.definition,'$.goal')
                     FROM tasks t LEFT JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev
                     WHERE t.id>?1 AND t.project_id IN (
                         SELECT r.id FROM project_registrations r JOIN json_each(?3) g ON r.id=g.value
                     ) ORDER BY t.id LIMIT ?2"
                ),
                Some(encode_json(&selected)?),
            )
        } else if let Some(project) = &request.project_id {
            (
                format!(
                    "SELECT {TASK_SUMMARY_COLUMNS},json_extract(p.definition,'$.goal')
                     FROM tasks t LEFT JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev
                     WHERE t.id>?1 AND t.project_id=?3 ORDER BY t.id LIMIT ?2"
                ),
                Some(project.clone()),
            )
        } else {
            (
                format!(
                    "SELECT {TASK_SUMMARY_COLUMNS},NULL FROM tasks t
                     WHERE t.id>?1 AND ?3 IS NULL ORDER BY t.id LIMIT ?2"
                ),
                None,
            )
        };
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let mut rows = db!(statement.query(params![
            request.after.as_deref().unwrap_or_default(),
            request.limit as i64 + 1,
            scope,
        ]));
        let mut tasks = Vec::with_capacity(request.limit);
        while let Some(row) = db!(rows.next()) {
            if tasks.len() == request.limit {
                let next_after = tasks.last().map(|task: &TaskSummary| task.task_id.clone());
                return Ok(TaskListResponse { tasks, next_after });
            }
            let mut task = db!(read_summary(row));
            if let Some(goal) = db!(row.get::<_, Option<String>>(13)) {
                task.set_title(&goal, secrets);
            }
            tasks.push(task);
        }
        Ok(TaskListResponse {
            tasks,
            next_after: None,
        })
    }

    pub fn task_definition(&self, task_id: &str) -> Result<(TaskSummary, TaskDefinition)> {
        self.ensure_committed_reads()?;
        task_definition_on(&self.connection, task_id)
    }

    pub fn require_project_manager_task(&self, principal: &str, task_id: &str) -> Result<()> {
        let project = self.require_project_manager_task_project(principal, None)?;
        if task_project_on(&self.connection, task_id)?.as_deref() != Some(project.as_str()) {
            return Err(project_assignment::local_task_scope_refusal());
        }
        Ok(())
    }

    /// Fetch one oldest pending revision per Task. Advance the cursor even if
    /// one repository operation fails, so it cannot starve other Tasks.
    pub fn next_task_export(
        &self,
        after: &str,
        retry_blocked: bool,
    ) -> Result<TaskExportReadiness> {
        self.ensure_writer_healthy()?;
        if self.pending_task_control(None)?.is_some() {
            return Ok(TaskExportReadiness::AwaitingAck);
        }
        let row = self.connection.query_row(
            "SELECT p.task_id,p.rev,p.parent_rev,parent.exported_oid,p.definition
              FROM export_pending p
              LEFT JOIN export_pending parent ON parent.task_id=p.task_id AND parent.rev=p.parent_rev
              WHERE p.task_id>?1 AND p.exported_oid IS NULL
                AND (p.parent_rev IS NULL OR parent.exported_oid IS NOT NULL)
                AND (?2 OR p.blocked_reason IS NULL) ORDER BY p.task_id,p.rev LIMIT 1",
            params![after,retry_blocked], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get::<_, String>(4)?)),
        ).optional().map_err(sql_error!())?;
        match row {
            Some((task_id, rev, parent_rev, parent_oid, definition)) => {
                Ok(TaskExportReadiness::Ready(Box::new(TaskExport {
                    task_id,
                    rev,
                    parent_rev,
                    parent_oid,
                    definition: decode(&definition)?,
                })))
            }
            None => Ok(TaskExportReadiness::Exhausted),
        }
    }

    pub fn record_task_export(&mut self, task_id: &str, rev: i64, oid: &str) -> Result<()> {
        if !is_git_oid(oid) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task export returned an invalid commit ID",
            ));
        }
        self.task_write(|tx| {
            db!(tx.execute("UPDATE export_pending SET exported_oid=?3,blocked_reason=NULL,
                notice_id=NULL,notice_applied=0 WHERE task_id=?1 AND rev=?2 AND exported_oid IS NULL",
                params![task_id,rev,oid]));
            Ok(())
        })
    }

    pub fn block_task_export(
        &mut self,
        task_id: &str,
        rev: i64,
        reason: &str,
        notice_id: &str,
    ) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE export_pending SET blocked_reason=?3,notice_id=?4
                WHERE task_id=?1 AND rev=?2 AND exported_oid IS NULL AND blocked_reason IS NULL",
                params![task_id, rev, reason, notice_id]
            ));
            Ok(())
        })
    }

    pub fn next_task_export_notice(&self, after: &str) -> Result<Option<TaskExportNotice>> {
        self.ensure_committed_reads()?;
        // A control can commit after the export pass and before notice delivery.
        if self.pending_task_control(None)?.is_some() {
            return Ok(None);
        }
        self.connection
            .query_row(
                "SELECT task_id,rev,notice_id,blocked_reason FROM export_pending
             WHERE task_id>?1 AND blocked_reason IS NOT NULL AND notice_applied=0
             ORDER BY task_id,rev LIMIT 1",
                [after],
                |row| {
                    Ok(TaskExportNotice {
                        task_id: row.get(0)?,
                        rev: row.get(1)?,
                        id: row.get(2)?,
                        reason: row.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn acknowledge_task_export_notice(&mut self, notice: &TaskExportNotice) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute("UPDATE export_pending SET notice_applied=1 WHERE task_id=?1 AND rev=?2 AND notice_id=?3",
                params![notice.task_id,notice.rev,notice.id]));
            Ok(())
        })
    }

    pub(super) fn task_write<T>(
        &mut self,
        apply: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let result = apply(&tx)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(result)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Store's last acknowledged journal frame. The empty digest denotes genesis.
    pub fn task_control_watermark(&self) -> Result<(i64, String)> {
        self.task_control_reader()?.watermark()
    }

    pub fn next_task_control(&self, after: i64) -> Result<Option<(i64, String, String)>> {
        self.task_control_reader()?.next_pending(after)
    }

    /// The pending frame for an admitted ID, or the current tail for a drain.
    pub fn pending_task_control(&self, id: Option<&str>) -> Result<Option<i64>> {
        self.ensure_committed_reads()?;
        let sql = if id.is_some() {
            "SELECT control_seq FROM task_admissions WHERE control_record IS NOT NULL AND id=?1"
        } else {
            "SELECT control_seq FROM task_admissions WHERE control_record IS NOT NULL AND ?1 IS NULL
             ORDER BY control_seq DESC LIMIT 1"
        };
        self.connection
            .query_row(sql, [id], |row| row.get(0))
            .optional()
            .map_err(sql_error!())
    }

    /// A readback can see committed admission while its journal append is in progress.
    pub fn ensure_task_control_receipt_durable(&self, id: &str) -> Result<()> {
        if self.pending_task_control(Some(id))?.is_some() {
            return Err(Error::new(
                ErrorCode::AdmissionUnknown,
                "Task control journal acknowledgement is pending; read back the original ID",
            ));
        }
        Ok(())
    }

    pub fn task_control_reader(&self) -> Result<TaskControlReader<'_>> {
        self.ensure_committed_reads()?;
        Ok(TaskControlReader(&self.connection))
    }

    pub fn ensure_task_control_durable(&self) -> Result<()> {
        self.ensure_writer_healthy()?;
        if let Some((seq, _, _)) = self.next_task_control(0)? {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("Task control record {seq} must reach control.log before dispatch"),
            ));
        }
        Ok(())
    }

    pub fn acknowledge_task_control(&mut self, seq: i64, hash: &str) -> Result<()> {
        self.task_write(|tx| {
            let changed = db!(tx.execute(
                "UPDATE task_admissions SET control_record=NULL
                 WHERE control_seq=?1 AND control_hash=?2 AND control_seq=(
                    SELECT MIN(control_seq) FROM task_admissions WHERE control_record IS NOT NULL)",
                params![seq, hash],
            ));
            if changed != 1 {
                return Err(control_error(
                    "journal acknowledgment differs from the first pending record",
                ));
            }
            Ok(())
        })
    }

    /// Decode the frame before boot releases any effect. The file reader checks
    /// its own length, checksum chain and independently stored endpoint.
    pub fn task_control_coordinates(raw: &str) -> Result<(i64, String, i64, i64, i64)> {
        let record = decode_control(raw)?;
        let first_boundary = record.before - i64::from(record.submission.is_some());
        Ok((
            record.seq,
            record.previous,
            first_boundary,
            record.before,
            record.after,
        ))
    }

    /// Boot-only replay through normal admission. The transaction checks the
    /// exact regenerated frame before committing any restored mutation.
    pub fn replay_task_control(&mut self, raw: &str, secrets: &core::SecretPolicy) -> Result<()> {
        let record = decode_control(raw)?;
        if record.method == "task.budget.approve" {
            return self.retire_task_budget_control(&record, raw, secrets);
        }
        if let Some(submission) = &record.submission
            && self.high_water()? == record.before - 1
        {
            if secrets.contains_native_value(&submission.data) {
                return Err(control_error("owner submission contains a credential"));
            }
            // The original RPC committed this audit Event before entering its
            // Task handler. Preserve the same boundary during recovery.
            self.task_write(|tx| {
                let event = insert_daemon_event(
                    tx,
                    submission.at,
                    "owner.submitted",
                    "owner",
                    None,
                    None,
                    submission.data.clone(),
                )?;
                if event.seq != record.before {
                    return Err(control_error(
                        "replayed owner submission has a different Event sequence",
                    ));
                }
                Ok(())
            })?;
        }
        let hash = core::task_revision_digest(raw.as_bytes());
        self.connection
            .execute_batch(&format!(
                "CREATE TEMP TRIGGER {CONTROL_REPLAY_GUARD}
             BEFORE UPDATE OF control_hash ON main.task_admissions
             WHEN NEW.control_hash IS NOT '{hash}' BEGIN
                 SELECT RAISE(ABORT, '{CONTROL_REPLAY_MISMATCH}');
             END;"
            ))
            .map_err(sql_error!())?;
        let applied = (|| {
            let policy = self.current_workflow_policy();
            match record.method.as_str() {
                "task.create" => self
                    .create_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        policy,
                        Ok(()),
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD => self
                    .admit_launch_task(
                        &record.method,
                        decode_control_payload(&record)?,
                        policy,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.adopt" => self.restore_external_task_adoption(
                    &decode_control_payload(&record)?,
                    record.adoption_claim.as_ref().ok_or_else(|| {
                        control_error("Task adoption frame has no original claim evidence")
                    })?,
                    secrets,
                    record.at,
                    &record.outcome,
                ),
                "task.edit" => self
                    .edit_task_with_dependency_gate(
                        "owner",
                        &decode_control_payload(&record)?,
                        (
                            Ok(()),
                            Some((record.dependency_gate, record.field_intent_v1.as_deref())),
                        ),
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.cancel" => self
                    .cancel_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.stop" => self
                    .stop_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.resume" if record.version == 3 => self
                    .replay_secret_scan_resume(
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.resume" => self
                    .resume_task(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.steer" => self
                    .admit_task_steer(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                "task.interrupt" => self
                    .admit_task_interrupt(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                TASK_GATE_DECIDE => self.replay_task_gate_decision(
                    &decode_control_payload(&record)?,
                    secrets,
                    record.at,
                ),
                TASK_INFRA_FIXED_METHOD if record.version == 3 => self
                    .replay_secret_scan_infra_fixed(
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                TASK_INFRA_FIXED_METHOD => self
                    .mark_task_infra_fixed(
                        "owner",
                        &decode_control_payload(&record)?,
                        secrets,
                        record.at,
                    )
                    .map(|_| ()),
                _ => return Err(control_error("unsupported owner control")),
            }?;
            if self
                .next_task_control(record.seq - 1)?
                .is_none_or(|(seq, pending, _)| seq != record.seq || pending != hash)
            {
                return Err(control_error(
                    "replay did not recreate the original admission",
                ));
            }
            Ok(())
        })();
        let cleanup = self
            .connection
            .execute_batch(&format!("DROP TRIGGER temp.{CONTROL_REPLAY_GUARD};"))
            .map_err(sql_error!());
        applied.and(cleanup)
    }

    fn retire_task_budget_control(
        &mut self,
        record: &ControlRecord,
        raw: &str,
        secrets: &core::SecretPolicy,
    ) -> Result<()> {
        let task = record.payload["task_id"]
            .as_str()
            .ok_or_else(|| control_error("retired Task control has no Task id"))?;
        self.task_write(|tx| {
            let (seq, previous) = control_position(tx, false)?;
            let summary = task_summary(tx, task)?;
            if seq.checked_add(1) != Some(record.seq)
                || previous != record.previous
                || record.payload["expected_rev"].as_i64() != Some(summary.rev)
                || secrets.contains_native_value(&record.payload)
            {
                return Err(control_error("retired Task control has a different admission basis"));
            }
            if let Some(submission) = &record.submission
                && event_high_water(tx)? == record.before - 1
            {
                if secrets.contains_native_value(&submission.data) {
                    return Err(control_error("owner submission contains a credential"));
                }
                let event = insert_daemon_event(
                    tx, submission.at, "owner.submitted", "owner", None, None,
                    submission.data.clone(),
                )?;
                if event.seq != record.before {
                    return Err(control_error("retired owner submission has a different Event sequence"));
                }
            }
            if event_high_water(tx)? != record.before {
                return Err(control_error("retired Task control has a different Store Event boundary"));
            }
            // Retire the former allowance effects and preserve the witnessed sequence boundary.
            if record.after > record.before {
                super::record_retired_task_control_boundary_tx(
                    tx, record.after, record.at, task, &record.id,
                )?;
            }
            insert_task_admission_tx(
                tx, &record.id, &record.principal, &record.method, &record.digest, task,
                &json!({"retired":true,"task_id":task,"rev":summary.rev}), record.at,
            )?;
            db!(tx.execute(
                "UPDATE task_admissions SET control_seq=?2,control_hash=?3,control_record=?4 WHERE id=?1",
                params![record.id, record.seq, core::task_revision_digest(raw.as_bytes()), raw],
            ));
            Ok(())
        })
    }

    pub fn record_task_control_notice(&mut self, message: &str, now: i64) -> Result<()> {
        self.task_write(|tx| {
            let exists: bool = db!(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM events WHERE kind='x.user.notify' AND family='task.control'
                               AND json_extract(data,'$.message')=?1)",
                [message], |row| row.get(0),
            ));
            if !exists {
                insert_daemon_event(tx, now, "x.user.notify", "task.control", None, None,
                    json!({"title":"Task dispatch paused", "message":message}))?;
            }
            Ok(())
        })
    }
}

pub(super) fn settle_task_plan_admission_tx(
    tx: &Transaction<'_>,
    parent: &TaskSummary,
    plan_id: &str,
    record: &impl serde::Serialize,
    receipt: &TaskPlanResponse,
    now: i64,
) -> Result<Event> {
    let task_id = &parent.task_id;
    write_task_plan_receipt_tx(tx, task_id, plan_id, record)?;
    let cleared = db!(tx.execute(
        "UPDATE tasks SET plan_pending_id=NULL,updated_at=?3
                 WHERE id=?1 AND plan_pending_id=?2",
        params![task_id, plan_id, now],
    ));
    if cleared != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Pending plan changed during settlement",
        ));
    }
    if parent.status == TaskStatus::Held
        && parent.held_reason.as_deref() == Some("children")
        && let Some(reason) = receipt.reason.as_ref()
    {
        let mut wait = task_owner_wait("children");
        wait.reason = format!("Task plan {} was not applied. {reason}", plan_id);
        super::coordination::sync_owner_wait_tx(tx, &format!("task:{task_id}"), Some(&wait), now)?;
    }
    insert_task_event(
        tx,
        now,
        "task.plan_settled",
        task_id,
        json!({"task_id":task_id,"receipt":receipt}),
    )
}

pub(super) fn write_task_plan_receipt_tx(
    tx: &Transaction<'_>,
    task_id: &str,
    plan_id: &str,
    record: &impl serde::Serialize,
) -> Result<()> {
    let rows = db!(tx.execute(
        "UPDATE task_admissions SET receipt=?3
                 WHERE id=?1 AND task_id=?2 AND method='task.plan'",
        params![plan_id, task_id, encode_json(record)?],
    ));
    if rows != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Plan admission disappeared",
        ));
    }
    Ok(())
}

pub(super) fn commit_task_plan_tx(
    tx: &Transaction<'_>,
    parent: &TaskSummary,
    request: &TaskPlanRequest,
    analyst_split: bool,
    now: i64,
    validate_children: impl FnOnce(&Connection, &TaskPlanRequest) -> Result<()>,
    cancel_child: impl Fn(&Transaction<'_>, &str) -> Result<Vec<Event>>,
) -> Result<(i64, Vec<String>, Vec<Event>)> {
    request.validate()?;
    let (definition, previous): (String, String) = db!(tx.query_row(
        "SELECT e.definition,t.children FROM tasks t
         JOIN export_pending e ON e.task_id=t.id AND e.rev=t.rev
         WHERE t.id=?1 AND t.rev=?2",
        params![parent.task_id, parent.rev],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    let mut definition: TaskDefinition = decode(&definition)?;
    if analyst_split {
        definition.mode = TaskMode::Aggregate;
        definition.kind = core::api::TaskKind::Report;
    }
    let previous: Vec<TaskPlanMember> = decode(&previous)?;
    let revision = parent.rev.checked_add(1).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task revision exceeds Store bounds",
        )
    })?;
    let mut events = Vec::new();
    for member in previous {
        let retain = request.full_next_child_set.0.iter().any(|child| {
            matches!(child, TaskPlanChild::Retained { task_id, .. } if task_id == &member.task_id)
        });
        if !retain {
            events.extend(remove_task_plan_child_tx(
                tx,
                &parent.task_id,
                &member.task_id,
                &cancel_child,
            )?);
        }
    }
    validate_children(tx, request)?;

    let mut members = Vec::with_capacity(request.full_next_child_set.0.len());
    for (slot, child) in request.full_next_child_set.0.iter().enumerate() {
        match child {
            TaskPlanChild::Retained {
                task_id,
                expected_rev,
                criteria,
                ..
            } => {
                members.push(TaskPlanMember {
                    task_id: task_id.clone(),
                    rev: *expected_rev,
                    criteria: criteria.clone(),
                });
            }
            TaskPlanChild::New {
                definition,
                criteria,
                ..
            } => {
                let child_id = ulid::Ulid::generate().to_string();
                events.push(insert_task_plan_child_tx(
                    tx,
                    parent,
                    &child_id,
                    definition,
                    &request.id,
                    slot,
                    now,
                )?);
                members.push(TaskPlanMember {
                    task_id: child_id,
                    rev: 1,
                    criteria: criteria.clone(),
                });
            }
        }
    }
    let rows = db!(tx.execute(
        "UPDATE tasks SET rev=?2,children=?3,plan_ready=1,split_by_attempt_id=?4,
           counters=json_set(counters,'$.aux_restarts',0),
           current_attempt_id=NULL,result=NULL,gate_wait=NULL,updated_at=?5,mode=?8,kind=?9
         WHERE id=?1 AND rev=?6 AND plan_pending_id=?7",
        params![
            parent.task_id,
            revision,
            encode_json(&members)?,
            request.attempt_id,
            now,
            parent.rev,
            request.id,
            enum_text(definition.mode)?,
            enum_text(definition.kind)?,
        ],
    ));
    if rows != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task plan is no longer current",
        ));
    }
    retire_dependency_gate_tx(tx, &parent.task_id, TaskStatus::Held, now)?;
    insert_revision(tx, &parent.task_id, revision, Some(parent.rev), &definition)?;
    sync_task_wait_tx(tx, &parent.task_id, Some("children"), now)?;
    Ok((
        revision,
        members.into_iter().map(|member| member.task_id).collect(),
        events,
    ))
}

fn initial_task_counters() -> Result<String> {
    encode_json(&json!({
        "false_done":0, "review_rejects":0, "launch_failures":0, "aux_restarts":0,
        "stop_blocks":0, "replacements":0, "no_progress_turns":0, "no_progress":0,
        "restarts_10min":0, "cant":0,
    }))
}

fn insert_task_plan_child_tx(
    tx: &Transaction<'_>,
    parent: &TaskSummary,
    child_id: &str,
    definition: &TaskDefinition,
    operation: &str,
    slot: usize,
    now: i64,
) -> Result<Event> {
    check_dependencies(tx, child_id, &definition.depends)?;
    let mut definition = definition.clone();
    let (workflow_rev, workflow) = accepted_task_workflow(tx)?;
    let review = *definition.review.get_or_insert(workflow.review.enabled);
    let kind = enum_text(definition.kind)?;
    let mode = enum_text(definition.mode)?;
    let (status, held_reason) = match definition.mode {
        TaskMode::Direct => (TaskStatus::Ready, None),
        TaskMode::Aggregate => (TaskStatus::Held, Some("children")),
    };
    db!(tx.execute(
        "INSERT INTO tasks(id,rev,status,request,scope,kind,mode,review,depends,held_reason,
           project_id,parent,budget_root_id,creation_workflow_rev,attempts_left,
           wall_left_ms,usd_left,counters,created_at,updated_at)
         VALUES (?1,1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?1,?12,0,0,NULL,?13,?14,?14)",
        params![
            child_id,
            enum_text(status)?,
            definition.source_request,
            encode_json(&definition.scope)?,
            kind,
            mode,
            review,
            encode_json(&definition.depends)?,
            held_reason,
            definition.project_id,
            parent.task_id,
            workflow_rev,
            initial_task_counters()?,
            now
        ],
    ));
    insert_revision(tx, child_id, 1, None, &definition)?;
    sync_task_wait_tx(tx, child_id, held_reason, now)?;
    insert_child_created_event(tx, now, &parent.task_id, child_id, operation, slot, status)
}

fn settled_plan_child_subtree_on(
    conn: &Connection,
    parent: &str,
    child: &str,
) -> Result<Option<Vec<String>>> {
    let mut descendants = db!(conn.prepare_cached(
        "WITH RECURSIVE subtree(id,parent,depth) AS (
            SELECT id,parent,0 FROM tasks WHERE id=?1 AND parent=?2
            UNION ALL
            SELECT child.id,child.parent,p.depth+1 FROM subtree p
            JOIN tasks t ON t.id=p.id JOIN json_each(t.children) member
            JOIN tasks child ON child.parent=t.id AND child.id=json_extract(member.value,'$.task_id')
            WHERE p.depth<3
        ) SELECT id FROM subtree ORDER BY depth DESC,id"
    ));
    let rows = db!(descendants.query_map(params![child, parent], |row| row.get::<_, String>(0)));
    let descendants = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    if descendants.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Plan child membership changed",
        ));
    }
    for id in &descendants {
        // Old cancelled Tasks may still have planned business dispatches.
        // Their cancellation already revoked sender authority.
        let busy: bool = db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_attempts a WHERE a.task_id=?1
              AND NOT (a.status='stopped' OR (a.status='lost' AND a.native_work='confirmed_absent')
                OR (a.status='parked' AND EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='done')
                  AND EXISTS(SELECT 1 FROM task_attempt_custody c
                    WHERE c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
                      AND c.stop_proof_json IS NOT NULL))))
              OR EXISTS(SELECT 1 FROM task_runtime_intents WHERE task_id=?1
                AND state IN ('planned','sending','unknown')
                AND NOT (state='planned' AND kind IN ('start','revision_changed')
                    AND EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='cancelled')))
              OR EXISTS(SELECT 1 FROM check_runs WHERE task_id=?1 AND status IN ('queued','running'))
              OR EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND (plan_pending_id IS NOT NULL OR status='integrating'))",
            [id],
            |row| row.get(0),
        ));
        if busy {
            return Ok(None);
        }
    }
    Ok(Some(descendants))
}

fn remove_task_plan_child_tx(
    tx: &Transaction<'_>,
    parent: &str,
    child: &str,
    cancel_child: &impl Fn(&Transaction<'_>, &str) -> Result<Vec<Event>>,
) -> Result<Vec<Event>> {
    let Some(descendants) = settled_plan_child_subtree_on(tx, parent, child)? else {
        return Err(Error::new(
            ErrorCode::Conflict,
            format!("Child Task {child} has unsettled work."),
        ));
    };
    let mut events = Vec::new();
    for id in descendants {
        events.extend(cancel_child(tx, &id)?);
    }
    Ok(events)
}

fn control_error(message: &str) -> Error {
    Error::new(ErrorCode::SourceIntegrity, message)
}

fn decode_control(raw: &str) -> Result<ControlRecord> {
    if raw.len() > MAX_CONTROL_RECORD {
        return Err(control_error("owner control frame exceeds its size limit"));
    }
    let record: ControlRecord =
        decode(raw).map_err(|_| control_error("invalid owner control frame"))?;
    let field_shape_valid = match (record.version, record.field_intent_v1.as_deref()) {
        (1, None) => true,
        (2, Some(fingerprint)) => {
            record.method == "task.edit"
                && record.payload.get("field_intent").is_none()
                && fingerprint.len() == 64
                && fingerprint
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }
        (3, None) => matches!(
            record.method.as_str(),
            "task.resume" | TASK_INFRA_FIXED_METHOD
        ),
        _ => false,
    };
    if !field_shape_valid
        || record.seq < 1
        || record.principal != "owner"
        || record.before < 0
        || record.after < record.before
        || record.payload.get("id").and_then(Value::as_str) != Some(&record.id)
        || canonical::digest(&record.payload)? != record.digest
        || (record.method == "task.adopt") != record.adoption_claim.is_some()
        || record.submission.as_ref().is_some_and(|submission| {
            record.before == 0
                || submission.data.get("method").and_then(Value::as_str)
                    != Some(control_submission_method(&record.method))
                || submission.data.get("mutation_id").and_then(Value::as_str) != Some(&record.id)
        })
    {
        return Err(control_error(
            "owner control frame failed identity or ordering checks",
        ));
    }
    Ok(record)
}

fn decode_control_payload<T: serde::de::DeserializeOwned>(record: &ControlRecord) -> Result<T> {
    serde_json::from_value(record.payload.clone())
        .map_err(|_| control_error("invalid owner control payload"))
}

/// The Store evidence used to recover an owner control journal.
pub struct TaskControlReader<'a>(pub(super) &'a Connection);

impl TaskControlReader<'_> {
    pub fn watermark(&self) -> Result<(i64, String)> {
        control_position(self.0, true)
    }

    pub fn high_water(&self) -> Result<i64> {
        super::event_high_water(self.0)
    }

    pub fn transferred_workspace_task(&self) -> Result<Option<String>> {
        self.0.query_row(
                "SELECT successor.task_id FROM task_attempt_custody successor
             JOIN task_attempt_custody prior ON prior.task_id=successor.task_id
               AND prior.gen=json_extract(successor.workspace_json,'$.handoff.source.gen')
               AND prior.attempt_id=json_extract(successor.workspace_json,'$.handoff.source.attempt_id')
             WHERE successor.workspace_state='ready' AND prior.workspace_state='removed'
               AND json_extract(successor.workspace_json,'$.worktree_path')=
                   json_extract(prior.workspace_json,'$.worktree_path')
             ORDER BY successor.task_id LIMIT 1",
            [],
            |row| row.get(0),
        ).optional().map_err(sql_error!())
    }

    /// An older daemon can decode this custody but cannot finish the active
    /// restart-clean cleanup while its Workspace writer gate is disabled.
    pub fn pending_nonterminal_restart_clean_cleanup_task(&self) -> Result<Option<String>> {
        self.0
            .query_row(
                "SELECT s.task_id FROM integration_steps s
                 JOIN tasks t ON t.id=s.task_id
                 WHERE s.kind='cleanup' AND s.state IN ('planned','sending','unknown','failed')
                   AND json_extract(s.admissions,'$.restart_clean_release') IS NOT NULL
                   AND t.status NOT IN ('done','cancelled')
                 ORDER BY s.task_id LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn detached_workspace_agent(&self) -> Result<Option<i64>> {
        self.0
            .query_row(
                "SELECT w.agent FROM workspaces w
                 WHERE w.phase!='removed'
                   AND (json_extract(w.outcome,'$.verified_creation.state')='verified_detached'
                     OR (json_extract(w.outcome,'$.stage')='creation'
                         AND json_extract(w.outcome,'$.result.state')='verified_detached')
                     OR json_extract(w.outcome,'$.resume_previous.outcome.verified_creation.state')='verified_detached'
                     OR (json_extract(w.outcome,'$.resume_previous.outcome.stage')='creation'
                         AND json_extract(w.outcome,'$.resume_previous.outcome.result.state')='verified_detached'))
                 ORDER BY w.agent LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn next_pending(&self, after: i64) -> Result<Option<(i64, String, String)>> {
        self.0
            .query_row(
                "SELECT control_seq,control_hash,control_record FROM task_admissions
             WHERE control_record IS NOT NULL AND control_seq>?1 ORDER BY control_seq LIMIT 1",
                [after],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())
    }
}

/// Read one consistent snapshot of the recovery evidence without migrating the Store.
pub fn read_task_control_store<T>(
    store_path: &std::path::Path,
    read: impl FnOnce(TaskControlReader<'_>) -> Result<T>,
) -> Result<T> {
    let mut connection =
        Connection::open_with_flags(store_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(sql_error!())?;
    let snapshot = connection.transaction().map_err(sql_error!())?;
    read(TaskControlReader(&snapshot))
}

pub(super) fn control_position(tx: &Connection, durable: bool) -> Result<(i64, String)> {
    let sql = if durable {
        "SELECT control_seq,control_hash FROM task_admissions WHERE control_seq IS NOT NULL
         AND control_record IS NULL ORDER BY control_seq DESC LIMIT 1"
    } else {
        "SELECT control_seq,control_hash FROM task_admissions WHERE control_seq IS NOT NULL
         ORDER BY control_seq DESC LIMIT 1"
    };
    Ok(tx
        .query_row(sql, [], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()
        .map_err(sql_error!())?
        .unwrap_or_default())
}

pub(super) fn task_control_context(
    tx: &Transaction<'_>,
    principal: &str,
    method: &str,
    payload: &Value,
) -> Result<Option<(i64, String)>> {
    if principal != "owner" {
        return Ok(None);
    }
    let context: Option<String> = if method == "task.adopt" {
        let project_id = payload["definition"]["project_id"]
            .as_str()
            .ok_or_else(|| control_error("Task adoption has no Project id"))?;
        let project = super::projects::project_registration_tx(tx, project_id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Project is not registered"))?;
        Some(encode_json(&(
            accepted_task_workflow(tx)?,
            project.id,
            project.revision,
            project.checkout,
            project.repo_common_dir,
        ))?)
    } else if matches!(
        method,
        "task.create" | LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD
    ) {
        db!(tx
            .query_row(
                "SELECT json_array(revision,definition) FROM accepted_definitions
             WHERE kind='workflow' ORDER BY revision DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional())
    } else if matches!(method, "task.stop" | "task.resume") {
        db!(tx.query_row(
            "SELECT json_array(rev,gen,status,current_attempt_id,scope,budget_root_id,attempts_left,
                               wall_left_ms/60000,usd_left,held_reason,held_reason_before,
                               prev_status,pending,gate_wait)
             FROM tasks WHERE id=?1",
            [payload.get("task_id").and_then(Value::as_str)],
            |row| row.get(0),
        ).optional())
    } else {
        db!(tx
            .query_row(
                "SELECT json_array(rev,gen,status,current_attempt_id,scope,budget_root_id,
                              attempts_left,wall_left_ms/60000,usd_left)
             FROM tasks WHERE id=?1",
                [payload.get("task_id").and_then(Value::as_str)],
                |row| row.get(0),
            )
            .optional())
    };
    Ok(Some((
        event_high_water(tx)?,
        core::task_revision_digest(context.unwrap_or_default().as_bytes()),
    )))
}

fn control_submission_method(method: &str) -> &str {
    if matches!(
        method,
        LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD
    ) {
        "command.submit"
    } else {
        method
    }
}

/// `task.adopt` response as releases before the adoption `state` field
/// encoded it (e1adfd20d): same field order, no `state`, both ids required.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PreStateAdoptResponse {
    id: String,
    task_id: String,
    attempt_id: String,
    start_id: String,
}

/// Outcome digest of a `task.adopt` result as a binary predating the adoption
/// `state` field encoded it: `state` removed from the response and from the
/// adopted/pending event data, the response re-encoded through its old shape
/// so the bytes match the original. Only an admitted adoption existed then, so
/// a response without both ids cannot match. Claim-event bytes are untouched:
/// the claim flow did not change across the releases that wrote adopt frames.
fn adopt_compat_outcome(response: &impl serde::Serialize, events: &[Event]) -> Result<String> {
    let mut response_value = serde_json::to_value(response)
        .map_err(|_| control_error("Task adoption replay response is not JSON"))?;
    if let Some(object) = response_value.as_object_mut() {
        let _removed = object.remove("state");
    }
    let mut events_value = serde_json::to_value(events)
        .map_err(|_| control_error("Task adoption replay events are not JSON"))?;
    if let Some(items) = events_value.as_array_mut() {
        for item in items {
            let is_adopt = item
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind == "task.adopted" || kind == "task.adoption_pending");
            if is_adopt && let Some(data) = item.get_mut("data").and_then(Value::as_object_mut) {
                let _removed = data.remove("state");
            }
        }
    }
    let response: PreStateAdoptResponse = serde_json::from_value(response_value)
        .map_err(|_| control_error(CONTROL_REPLAY_MISMATCH))?;
    let events: Vec<Event> = serde_json::from_value(events_value)
        .map_err(|_| control_error("Task adoption replay events changed shape"))?;
    Ok(core::task_revision_digest(
        encode_json(&(&response, &events))?.as_bytes(),
    ))
}

#[expect(
    clippy::too_many_arguments,
    reason = "The journal frame binds the original command to its transaction and outcome"
)]
pub(super) fn record_task_control_tx(
    tx: &Transaction<'_>,
    context: Option<(i64, String)>,
    principal: &str,
    method: &str,
    digest: &[u8],
    payload: Value,
    secrets: &core::SecretPolicy,
    response: &impl serde::Serialize,
    events: &[Event],
    at: i64,
    replay_adopt_outcome: Option<&str>,
    field_intent_v1: Option<&str>,
) -> Result<()> {
    let Some((before, context)) = context else {
        return Ok(());
    };
    let id = payload["id"]
        .as_str()
        .ok_or_else(|| control_error("owner control is missing its admission id"))?
        .to_owned();
    let (previous_seq, previous) = control_position(tx, false)?;
    let submission: Option<(i64, String)> = db!(tx
        .query_row(
            "SELECT ts,data FROM events WHERE seq=?1 AND kind='owner.submitted' AND family='owner'
         AND json_extract(data,'$.method')=?2 AND json_extract(data,'$.mutation_id')=?3",
            params![before, control_submission_method(method), id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    let submission = submission
        .map(|(at, data)| -> Result<_> {
            Ok(ControlSubmission {
                at,
                data: decode(&data)?,
            })
        })
        .transpose()?
        .filter(|entry| !secrets.contains_native_value(&entry.data));
    let adoption_claim = (method == "task.adopt")
        .then(|| Store::adoption_control_claim_on(tx, &id))
        .transpose()?;
    if let Some(claim) = &adoption_claim
        && secrets.contains_native_value(&admission_response(claim)?)
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "Task adoption claim contains a credential",
        ));
    }
    let mut outcome = core::task_revision_digest(encode_json(&(response, events))?.as_bytes());
    if method == "task.adopt"
        && let Some(expected) = replay_adopt_outcome
        && outcome != expected
    {
        // Only the outcome encoding changed. Regenerate the rest of the
        // frame, including the accepted Project, under the exact hash guard.
        outcome = adopt_compat_outcome(response, events)?;
        if outcome != expected {
            return Err(control_error(CONTROL_REPLAY_MISMATCH));
        }
    }
    let scan_retry = matches!(method, "task.resume" | TASK_INFRA_FIXED_METHOD)
        && events.iter().any(|event| {
            event.kind == "task.secret_scan_retry_requested"
                && event.data.get("id").and_then(Value::as_str) == Some(id.as_str())
        });
    let record = ControlRecord {
        version: if scan_retry {
            3
        } else if field_intent_v1.is_some() {
            2
        } else {
            1
        },
        seq: previous_seq
            .checked_add(1)
            .ok_or_else(|| control_error("owner control sequence exhausted"))?,
        previous,
        id,
        principal: principal.to_owned(),
        method: method.to_owned(),
        digest: digest.to_vec(),
        payload,
        at,
        before,
        after: event_high_water(tx)?,
        context,
        outcome,
        dependency_gate: method == "task.edit"
            && events
                .iter()
                .any(|event| event.kind == "task.dependency_proposed"),
        submission,
        adoption_claim,
        field_intent_v1: field_intent_v1.map(str::to_owned),
    };
    let raw = encode_json(&record)?;
    if raw.len() > MAX_CONTROL_RECORD {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Owner control exceeds the journal frame size limit",
        ));
    }
    let changed = tx.execute(
        "UPDATE task_admissions SET control_seq=?2,control_hash=?3,control_record=?4 WHERE id=?1",
        params![
            record.id,
            record.seq,
            core::task_revision_digest(raw.as_bytes()),
            raw
        ],
    ).map_err(|error| match &error {
        rusqlite::Error::SqliteFailure(_, Some(message)) if message == CONTROL_REPLAY_MISMATCH => {
            control_error(CONTROL_REPLAY_MISMATCH)
        }
        _ => sql_error!(error),
    })?;
    if changed != 1 {
        return Err(control_error("owner control has no admission receipt"));
    }
    Ok(())
}

/// `tasks.provider_wait_scope` marker for a Task held by a cyber-policy
/// refusal. It names no Hold; route Holds use `route:`/`account-id:` scopes.
pub(super) const CYBER_POLICY_WAIT: &str = "cyber_policy";
/// Owner wait while the one allowed reroute has no eligible fallback route.
pub(super) const CYBER_POLICY_ROUTE_WAIT: &str = "cyber_policy_route";
/// Durable record of each executor cyber-policy refusal and its decision.
pub const TASK_CYBER_POLICY_REFUSED: &str = "task.cyber_policy_refused";

/// The retained executor refusal behind a Task's cyber-policy provider wait.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskCyberPolicyRefusal {
    pub seq: i64,
    pub ts: i64,
    pub task_id: String,
    pub attempt_id: String,
    pub turn_id: String,
    pub route_id: String,
    pub message: Option<String>,
    /// A refusal after the one allowed reroute at this revision ends final.
    pub r#final: bool,
}

/// Latest refusal recorded for the Task's current revision, regardless of
/// its current status. Replacement authority stays bound to this exact record.
pub(super) fn latest_task_cyber_policy_refusal_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskCyberPolicyRefusal>> {
    Ok(db!(conn
        .query_row(
            "SELECT e.seq,json_extract(e.data,'$.attempt_id'),json_extract(e.data,'$.turn_id'),
                json_extract(e.data,'$.route_id'),json_extract(e.data,'$.message'),
                json_extract(e.data,'$.final'),e.ts
             FROM tasks t JOIN events e INDEXED BY events_kind ON e.kind=?2
               AND json_extract(e.data,'$.task_id')=t.id AND json_extract(e.data,'$.rev')=t.rev
               AND json_extract(e.data,'$.auxiliary') IS NOT 1
             WHERE t.id=?1 ORDER BY e.seq DESC LIMIT 1",
            params![task, TASK_CYBER_POLICY_REFUSED],
            |row| Ok(TaskCyberPolicyRefusal {
                seq: row.get(0)?,
                task_id: task.to_owned(),
                attempt_id: row.get(1)?,
                turn_id: row.get(2)?,
                route_id: row.get(3)?,
                message: row.get(4)?,
                r#final: row.get(5)?,
                ts: row.get(6)?,
            }),
        )
        .optional()))
}

/// The refusal a Task is currently held on, if its provider wait is a cyber-policy refusal.
pub(super) fn task_cyber_policy_wait_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskCyberPolicyRefusal>> {
    let waiting: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='held'
           AND held_reason='provider' AND provider_wait_scope=?2)",
        params![task, CYBER_POLICY_WAIT],
        |row| row.get(0),
    ));
    if !waiting {
        return Ok(None);
    }
    latest_task_cyber_policy_refusal_on(conn, task)
}

impl Store {
    /// The cyber-policy refusal behind a Task's current provider wait.
    pub fn task_cyber_policy_refusal(&self, task: &str) -> Result<Option<TaskCyberPolicyRefusal>> {
        self.ensure_committed_reads()?;
        task_cyber_policy_wait_on(&self.connection, task)
    }
}

pub(super) fn sync_task_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    reason: Option<&str>,
    now: i64,
) -> Result<()> {
    sync_timed_task_wait_tx(tx, task, reason, None, now)
}

pub(super) fn sync_timed_task_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    reason: Option<&str>,
    deadline: Option<i64>,
    now: i64,
) -> Result<()> {
    let wait = reason
        .map(|reason| {
            task_owner_wait_on(tx, task, reason).map(|mut wait| {
                wait.next_at_ms = deadline.or(wait.next_at_ms);
                wait
            })
        })
        .transpose()?;
    super::coordination::sync_owner_wait_tx(tx, &format!("task:{task}"), wait.as_ref(), now)
}

pub(super) fn set_provider_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    scope: Option<&str>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET provider_wait_scope=?2 WHERE id=?1",
        params![task, scope],
    ));
    Ok(())
}

fn task_owner_wait(reason: &str) -> eliot_core::api::OwnerWait {
    let (next_step, owner_action) = match reason {
        "queued" => (
            "The integrator will prepare this change when its repository is available.",
            None,
        ),
        "integration_unknown" => (
            "Swarm will read the recorded origin ref again before allowing another push in this repository.",
            None,
        ),
        "integration_preflight" => (
            "Swarm will recheck the frozen Candidate, its admissions and the registered publication target.",
            Some(
                "If the wait persists, inspect the Task's workflow, review evidence and approved origin endpoint.",
            ),
        ),
        "integration_target_configuration" => (
            "Swarm will requalify publication against the registered Git endpoint, ref and approved helper.",
            Some(
                "Check the Project registration, approved publication origin, main ref and selected Git credential helper.",
            ),
        ),
        "integration_target_access" => (
            "Swarm will retry the bounded read of the approved Git endpoint and ref.",
            Some("Restore access for the approved Git credential source."),
        ),
        "integration_sender_access" => (
            "Swarm will reconcile the original send against its recorded Git ref before authorizing another push.",
            Some(
                "Restore read access and check whether the approved credential may write the ref.",
            ),
        ),
        "integration_owner_gate" | "gate:merge" => (
            "Swarm will recheck the approved Candidate, current policy and target before sending.",
            Some(
                "Read the current Gate with swarm task gate. Use swarm task gate-decide to approve or reject it.",
            ),
        ),
        "integration_workflow_changed" => (
            "This Task is still queued. Its evidence no longer matches the workflow, so this repository's FIFO queue is waiting.",
            None,
        ),
        "integration_hardened_forge_steps" => (
            "Swarm will recheck the project publication policy.",
            Some("Select main-only Task publication for the hardened route."),
        ),
        "integration_hardened_target" => (
            "Swarm will check the selected hardened publication registration again.",
            Some("Set the approved origin to the configured github.com repository and main ref."),
        ),
        "integration_hardened_credential" => (
            "Swarm will recheck credential identity and repository scope.",
            Some("Restore the approved GitHub credential, App JWT or installation permissions."),
        ),
        "integration_hardened_scope" => (
            "Swarm will recheck the user and credential's repository write authorization.",
            Some(
                "Use an approved credential with a verifiable repository write scope, or select a scoped App installation.",
            ),
        ),
        "integration_hardened_os" | "integration_hardened_network" => (
            "This host has no verified implementation of the requested isolation.",
            Some("Select a publication deployment with evidence for the requested isolation."),
        ),
        "integration_hardened_merge" => (
            "The selected direct sender is waiting for a compatible branch policy.",
            Some("Select a target where the expected-old direct update is allowed."),
        ),
        "integration_hardened_policy" => (
            "Swarm will retry reading the applicable GitHub protections.",
            Some(
                "Restore complete ruleset and bypass read access and verify the protections on main.",
            ),
        ),
        "integration_hardened_visibility" => (
            "Swarm will retry reading the applicable ruleset bypass actors.",
            Some(
                "Use an approved policy reader with write access to every applicable ruleset so GitHub returns the actor lists.",
            ),
        ),
        "integration_hardened_bypass" => (
            "An applicable ruleset permits bypass. Swarm will recheck the policy.",
            Some("Choose a target with no bypass actors under the supported hardened policy."),
        ),
        "integration_preparing" => (
            "Swarm will read origin/main and prepare and check the Candidate before sending.",
            None,
        ),
        "integration_readback" => (
            "Swarm will read the recorded origin ref to establish the outcome of this push.",
            None,
        ),
        "integration_forge_readback" => (
            "Swarm will read the recorded branch or pull request before sending another publication step.",
            None,
        ),
        "integration_forge_conflict" => (
            "Swarm will recheck GitHub for the exact recorded pull request identity and operation marker.",
            Some(
                "Inspect the pull request on the owned head and restore the expected publication binding.",
            ),
        ),
        "integration_forge_unreadable" => (
            "Swarm will retry a bounded read of the recorded branch or pull request.",
            Some("Restore access for the approved Git or GitHub credential source."),
        ),
        "integration_forge_failed" => (
            "This publication step stopped before main. Swarm will wait for the Task to be readmitted.",
            Some(
                "Check the recorded owned branch lease and publication events before readmitting the change.",
            ),
        ),
        "integration_ci_configuration" => (
            "Swarm will recheck the approved publication and CI policy on the next tick.",
            Some(
                "Configure the approved GitHub repository and enable owned branch publication for this project.",
            ),
        ),
        "integration_ci_hardened" => (
            "Swarm will recheck the approved publication route and CI policy on the next tick.",
            Some(
                "Select a publication route that supports external CI before enabling this policy.",
            ),
        ),
        "integration_ci_pending" | "integration_ci_missing" => (
            "Swarm will read the required CI results for the exact published OID at the next probe.",
            None,
        ),
        "integration_ci_unreadable" => (
            "Swarm will retry a bounded GitHub read for this OID.",
            Some("Check read access and the approved GitHub repository configuration."),
        ),
        "integration_ci_failed" | "integration_ci_producer" => (
            "Swarm will check for new CI evidence on the same published OID.",
            None,
        ),
        "integration_ci_deadline" => (
            "The CI wait expired. Swarm will try another bounded read at the recorded recovery time.",
            Some("Inspect the required CI checks and rerun them on the published OID."),
        ),
        "integration_origin_unreadable" => (
            "Swarm will retry reading origin/main and hold the Task at its integration deadline if the read still fails. Only this repository's publication queue is waiting.",
            None,
        ),
        "integration_unexpected" => (
            "Publication preparation could not verify the required evidence for the journaled step.",
            Some(
                "Inspect the Task integration events and restore the recorded Git inputs or required CheckRun evidence before readmitting publication.",
            ),
        ),
        "integration_failed" => (
            "Origin confirmed that both publication attempts left main unchanged.",
            Some("Inspect the Git transport before re-admitting the change."),
        ),
        "gate" => (
            "The saved report waits for its Owner acceptance gate. Report approval becomes available in Stage 4.",
            None,
        ),
        "provider" => ("Recheck this Task when its provider Hold is lifted.", None),
        "auth_required" => (
            "The selected provider needs an Owner sign-in before this Task can launch. Resume the Task after sign-in completes.",
            Some("Sign in to the selected provider, then resume this Task."),
        ),
        "infra" => (
            "Swarm will keep the Task held until the recorded infrastructure failure is resolved.",
            None,
        ),
        "infra:secret_scan" => (
            "The Task stays held until its frozen range can be scanned.",
            Some(
                "Install Betterleaks v2 on the daemon's PATH if missing, or repair the installation and frozen base configuration.",
            ),
        ),
        "infra:cloud_import" => (
            "Swarm will retry the same terminal result before admitting a Candidate.",
            None,
        ),
        "blocked:secret_scan" => (
            "The affected range is held before review, analysis, or publication.",
            Some(
                "Remove the secret from the candidate commit range and rotate the exposed credential.",
            ),
        ),
        "children" => ("Recheck after child planning or a child outcome.", None),
        "dependency" => ("Recheck when the dependency changes.", None),
        "analysis" => (
            "Park the executor, then assign an analyst when custody and route capacity permit.",
            None,
        ),
        "gate:manager_claim" => (
            "Wait for the Owner to assign a manager.",
            Some("Call task.manager.start with the Task ID and current expected_rev."),
        ),
        "gate:claim" => (
            "Wait for the claim decision before assigning the executor.",
            Some("Review the proposed Task claim."),
        ),
        "claim_gate_approval" => (
            "The edited Task waits for approval of its exact revision before the retained Attempt can start.",
            Some("Read the current Task Gate and approve or reject it."),
        ),
        "claim_gate_approved" => (
            "Swarm will recheck the approved route, dependencies, writer scope and capacity before claiming.",
            None,
        ),
        "claim_gate_rejected" => (
            "Swarm will wait for a changed claim basis or a Task edit.",
            None,
        ),
        "retained_claim_gate_approved" => (
            "The exact edited revision is approved; Swarm will dispatch the retained Attempt.",
            None,
        ),
        "retained_claim_gate_rejected" => (
            "The retained Attempt will not start; edit the Task to request a new Gate or wait for its original claim deadline.",
            Some(
                "Edit the Task to reopen approval, or let the original claim deadline expire safely.",
            ),
        ),
        "replacement_gate_rejected" => ("Swarm will wait for a changed replacement basis.", None),
        "replacement_route" => (
            "Swarm will recheck the configured replacement route and prior writer custody.",
            None,
        ),
        "cyber_policy" => (
            "OpenAI refused the executor turn under its cyber policy after the one reroute allowed for this Task revision. Swarm will not reroute it again.",
            Some("Edit or cancel the Task."),
        ),
        "cyber_policy_route" => (
            "Swarm will continue on the first route in the refused route's fallback list whose qualified profile has a model/list-verified cyber access program.",
            Some(
                "Add a qualified route with an approved cyber access program to the refused route's fallback list, or edit or cancel the Task.",
            ),
        ),
        "review_custody" => (
            "Swarm will assign a reviewer when the previous Runtime has drained.",
            None,
        ),
        "review_admission" => (
            "Swarm will assign a reviewer when custody, a qualified route and capacity permit.",
            None,
        ),
        "review_verdict" => (
            "Swarm will use the assigned reviewer's Verdict or revoke an expired assignment and retry within the review limit.",
            None,
        ),
        "review_route" => (
            "Swarm will retry reviewer admission when a qualified route has capacity.",
            None,
        ),
        "review_independent_route" => (
            "Swarm will retry reviewer admission when a different qualified model has capacity.",
            None,
        ),
        "review_scan_pending" => (
            "Swarm will admit a reviewer after the frozen Candidate has an exact clean secret scan.",
            None,
        ),
        "gate:dependency" => (
            "Swarm will use the committed dependency graph until the edit is approved.",
            Some("Read the exact edit and approve or reject it with swarm task gate-decide."),
        ),
        "analysis_split_draining" => (
            "Swarm will apply the approved child plan after proving Runtime drain and final accounting.",
            None,
        ),
        "gate:analysis_verdict" | "gate:replace_executor" | "gate:accept_review" => (
            "Drain the assigned role and retain the verdict for a gate decision.",
            Some("Review the proposed verdict."),
        ),
        "blocked:unclear" => (
            "Wait for an updated Task definition.",
            Some("Edit the Task to clarify the request or its constraints."),
        ),
        core::TASK_REMOTE_INPUT_WAIT => (
            "Swarm will keep this Attempt reserved and poll the same Copilot session.",
            Some("Respond in the bound Copilot task, or cancel this Swarm Task."),
        ),
        "blocked:owner_stop" => (
            "The Task waits for the Owner to lift the stop.",
            Some("Review the Task before lifting the stop."),
        ),
        "blocked:permission" => (
            "Wait for the required permission.",
            Some("Review the reported operation and grant the required permission if appropriate."),
        ),
        _ => (
            "Wait until the recorded Task blocker is resolved.",
            Some("Read the Task and resolve the reported blocker."),
        ),
    };
    let reason = if reason == "gate:merge" {
        "integration_owner_gate"
    } else {
        reason
    };
    eliot_core::api::OwnerWait {
        reason: reason.to_owned(),
        next_step: next_step.to_owned(),
        next_at_ms: None,
        owner_action: owner_action
            .map(str::to_owned)
            .or_else(|| Some("No action is needed now.".to_owned())),
    }
}

const LEGACY_SCOPE_FINDING: &str = "Task result changes paths outside its write scope";

fn task_result_wait_on(
    conn: &Connection,
    task: &str,
    first: &str,
    second: &str,
) -> Result<Option<(i64, String)>> {
    Ok(db!(conn
        .query_row(
            "SELECT json_extract(submitted.data,'$.scope.rev'),
                COALESCE(json_extract(e.data,'$.detail'),json_extract(e.data,'$.reason'))
         FROM tasks t JOIN events submitted ON submitted.seq=t.done_seq
         JOIN events e ON e.seq>submitted.seq
         WHERE t.id=?1 AND submitted.kind='task.done_submitted' AND submitted.source='daemon'
           AND e.source='daemon' AND e.kind IN (?2,?3)
           AND json_extract(e.data,'$.scope.task')=t.id
           AND json_extract(e.data,'$.scope.gen')=t.gen
           AND json_extract(e.data,'$.scope')=json_extract(submitted.data,'$.scope')
           AND COALESCE(json_extract(e.data,'$.submission_seq'),t.done_seq)=t.done_seq
           AND NOT EXISTS (
               SELECT 1 FROM task_runtime_intents i
                WHERE i.task_id=t.id AND i.gen=t.gen AND i.kind='start'
                  AND i.rev>json_extract(submitted.data,'$.scope.rev')
           )
           AND COALESCE(json_extract(e.data,'$.detail'),json_extract(e.data,'$.reason')) IS NOT NULL
         ORDER BY e.seq DESC LIMIT 1",
            params![task, first, second],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()))
}

fn task_scope_at_revision(conn: &Connection, task: &str, rev: i64) -> Result<Vec<String>> {
    let raw: String = db!(conn.query_row(
        "SELECT json_extract(definition,'$.scope') FROM export_pending WHERE task_id=?1 AND rev=?2",
        params![task, rev],
        |row| row.get(0),
    ));
    decode(&raw)
}

pub(super) fn legacy_task_scope_repaired_on(
    conn: &Connection,
    task: &str,
    scope: &[String],
) -> Result<bool> {
    let Some((rev, detail)) = task_result_wait_on(
        conn,
        task,
        "task.result_unavailable",
        "task.result_unavailable",
    )?
    else {
        return Ok(false);
    };
    // Only the complete, pre-fix scope finding can release this legacy hold.
    // The result remains superseded; any new submission is verified normally.
    let Some((header, paths)) = detail.split_once('\n') else {
        return Ok(false);
    };
    let Some(count) = header
        .strip_prefix(LEGACY_SCOPE_FINDING)
        .and_then(|suffix| suffix.strip_prefix(" ("))
        .and_then(|suffix| suffix.strip_suffix(" paths):"))
        .and_then(|count| count.parse::<usize>().ok())
    else {
        return Ok(false);
    };
    let old = task_scope_at_revision(conn, task, rev)?;
    let covers = |globs: &[String], path| {
        globs.is_empty()
            || globs
                .iter()
                .any(|glob| eliot_core::api::claim_glob_matches(glob, path))
    };
    let paths = paths
        .lines()
        .map(|line| line.strip_prefix("- "))
        .collect::<Option<Vec<_>>>();
    Ok(paths.is_some_and(|paths| {
        count > 0
            && paths.len() == count
            && paths.iter().any(|path| !covers(&old, path))
            && paths
                .iter()
                .all(|path| *path != ".swarm/task.md" && covers(scope, path))
    }))
}

pub(crate) fn task_infra_probe_deadline_on(conn: &Connection, task: &str) -> Result<Option<i64>> {
    Ok(db!(conn.query_row(
        &format!("SELECT deadline FROM ({TASK_INFRA_PROBES}) WHERE task_id=?1 AND deadline IS NOT NULL"),
        [task], |row| row.get(0),
    ).optional()))
}

pub(super) fn task_owner_wait_on(
    conn: &Connection,
    task: &str,
    reason: &str,
) -> Result<eliot_core::api::OwnerWait> {
    if reason == "children" {
        let split: Option<String> = db!(conn
            .query_row(
                "SELECT plan_pending_id FROM tasks WHERE id=?1 AND mode='direct'",
                [task],
                |row| row.get(0),
            )
            .optional())
        .flatten();
        if let Some(plan_id) = split {
            let mut wait = task_owner_wait("analysis_split_draining");
            wait.next_step = format!(
                "Swarm will verify Runtime drain and the terminal receipts before applying approved child plan {plan_id}."
            );
            return Ok(wait);
        }
    }
    let mut wait = task_owner_wait(reason);
    if matches!(reason, "blocked:secret_scan" | "infra:secret_scan") {
        let method = if reason == "blocked:secret_scan" {
            "task.resume"
        } else {
            TASK_INFRA_FIXED_METHOD
        };
        let retry: Option<(String, Option<String>)> = db!(conn.query_row(
            "SELECT r.status,r.reason FROM tasks t JOIN check_runs r
               ON r.task_id=t.id AND r.rev=t.rev AND r.gen=t.gen AND r.attempt_id=t.current_attempt_id
             JOIN task_admissions a ON a.task_id=t.id AND r.id='secret-scan-retry-'||a.id
             WHERE t.id=?1 AND r.check_id='secret_scan' AND a.method=?2 AND a.principal='owner'
               AND a.control_seq>0 AND a.control_record IS NULL
               AND NOT EXISTS (SELECT 1 FROM task_admissions later WHERE later.task_id=t.id
                   AND later.control_seq>a.control_seq AND later.method IN ('task.stop','task.cancel','task.edit'))
             ORDER BY a.control_seq DESC LIMIT 1",
            params![task,method], |row| Ok((row.get(0)?,row.get(1)?)),
        ).optional());
        match retry
            .as_ref()
            .map(|(status, detail)| (status.as_str(), detail.as_deref()))
        {
            Some(("queued", _)) => {
                wait.next_step =
                    "An Owner-requested scan of the exact result is queued.".to_owned();
                wait.owner_action = None;
            }
            Some(("running", Some("restore_custody_unknown"))) => {
                wait.next_step = "The restored record cannot prove whether its scanner exited. Swarm will not resend it.".to_owned();
                wait.owner_action = None;
            }
            Some(("running", _)) => {
                wait.next_step = "Swarm is waiting for the retry receipt or proof the scanner exited. It will not resend an unresolved scan.".to_owned();
                wait.owner_action = None;
            }
            Some(("error", Some(detail))) => {
                wait.next_step = format!(
                    "The scan retry could not complete: {detail}. {}",
                    wait.next_step
                );
                wait.owner_action =
                    Some("After repairing the scanner, request another retry.".to_owned());
            }
            Some(("failed", _)) => {
                wait.next_step = "The retry still finds a problem in the frozen Git range. The result remains held.".to_owned();
            }
            _ => {}
        }
    }
    if let Some(route_wait) = core::TaskRouteWait::from_reason(reason) {
        let route: String = db!(conn.query_row(
            "SELECT json_extract(a.route_binding_json,'$.route_id')
             FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id WHERE t.id=?1",
            [task],
            |row| row.get(0),
        ));
        let (detail, action) = match route_wait {
            core::TaskRouteWait::Missing => (
                format!(
                    "Retained route {route} is absent from the accepted routes. Swarm will recheck the route when the definition or qualification changes."
                ),
                format!(
                    "Restore the compatible route {route} with swarm routes edit, then run swarm routes qualify {route}."
                ),
            ),
            core::TaskRouteWait::Qualification => (
                format!(
                    "Retained route {route} needs a current qualification. Swarm will recheck the route when the qualification changes."
                ),
                format!("Run swarm routes qualify {route}."),
            ),
        };
        wait.next_step = detail;
        wait.owner_action = Some(action);
        return Ok(wait);
    }
    if matches!(reason, "cyber_policy" | "cyber_policy_route")
        && let Some(refusal) = latest_task_cyber_policy_refusal_on(conn, task)?
    {
        wait.next_step = format!(
            "Evidence: Attempt {} on route {} received the structured cyber_policy refusal: {}\n\n{}",
            refusal.attempt_id,
            refusal.route_id,
            refusal.message.as_deref().unwrap_or("no message"),
            wait.next_step
        );
        return Ok(wait);
    }
    if reason == "auth_required" {
        let has_resume = db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='held' AND held_reason='auth_required')",
            [task],
            |row| row.get::<_, bool>(0),
        ));
        if !has_resume {
            wait.owner_action = None;
        }
    }
    if reason == "integration_workflow_changed" {
        let rev: i64 = db!(
            conn.query_row("SELECT rev FROM tasks WHERE id=?1", [task], |row| row
                .get(0))
        );
        wait.owner_action = Some(format!(
            "Restore a compatible workflow or re-admit this queued Task for fresh checks and review. \
             To re-admit, run `swarm task stop --task-id {task} --expected-rev {rev} --reason readmit` to release its FIFO ticket. \
             Wait for blocked:owner_stop before editing. Save the full definition from `swarm task get --task-id {task} --section definition` (the text field) as task.json. \
             Run `swarm task edit --task-id {task} --expected-rev {rev} --definition task.json` to invalidate the old result. \
             Use the applied revision in `swarm task resume --task-id {task} --expected-rev <new-rev>` to return the Task to Ready."
        ));
    } else if reason == "infra:cloud_import" {
        wait.next_at_ms = db!(conn
            .query_row(
                "SELECT rr.next_poll_at_ms FROM tasks t JOIN task_remote_runtimes rr
             ON rr.swarm_task_id=t.id AND rr.rev=t.rev AND rr.gen=t.gen
             AND rr.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND rr.state_class='terminal_ok' AND rr.terminal_id IS NOT NULL
               AND rr.result_oid IS NOT NULL AND rr.orphan=0",
                [task],
                |row| row.get(0),
            )
            .optional());
    } else if reason == "infra" {
        let rev = db!(
            conn.query_row("SELECT rev FROM tasks WHERE id=?1", [task], |row| row
                .get::<_, i64>(0))
        );
        wait.owner_action = Some(infra_fixed_owner_action(task, rev));
        if let Some(deadline) = task_infra_probe_deadline_on(conn, task)? {
            wait.next_at_ms = Some(deadline);
            wait.next_step =
                "Swarm will recheck the approved origin/main base before another claim.".to_owned();
        } else if let Some(retry) = task_infra_retry_on(conn, task)?
            && retry.next_at.is_some()
        {
            wait.next_at_ms = retry.next_at;
            wait.next_step = match retry.kind {
                InfraRetryKind::Checking => "Swarm will retry the outstanding checks on the same frozen result after prior custody closes.",
                _ => "Swarm will recheck admission for one bounded launch after prior custody closes.",
            }.to_owned();
        }
    } else if (matches!(reason, "analysis" | "children") || reason.starts_with("integration_"))
        && let Some(retry) = task_infra_retry_on(conn, task)?
        && retry.next_at.is_some()
    {
        wait.next_at_ms = retry.next_at;
        wait.next_step = match retry.kind {
            InfraRetryKind::Analysis => "Swarm will recheck analyst admission on the same subject after prior custody closes.",
            InfraRetryKind::Children => "Swarm will recheck manager admission after prior custody closes.",
            InfraRetryKind::Integration => "Swarm will reset the exhausted auxiliary series after sender custody closes. Origin reconciliation continues on the recorded step.",
            InfraRetryKind::Launch | InfraRetryKind::Checking => return Ok(wait),
        }.to_owned();
        wait.owner_action = Some(infra_fixed_owner_action(task, retry.rev));
    }
    let result_evidence = match reason {
        "infra" => task_result_wait_on(conn, task, "task.result_unavailable", "task.check_infra")?,
        "analysis" => task_result_wait_on(conn, task, "task.checks_red", "task.false_done")?,
        "integration_unexpected" => db!(conn.query_row(
            "SELECT t.rev,json_extract(e.data,'$.detail') FROM tasks t
             JOIN integration_steps s ON s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
             JOIN events e ON e.kind='task.step_unexpected' AND json_extract(e.data,'$.step_id')=s.id
             WHERE t.id=?1 AND s.state='failed' AND s.outcome='unexpected' AND s.updated_at=t.updated_at
               AND json_type(e.data,'$.detail')='text' ORDER BY e.seq DESC LIMIT 1",
            [task], |row| Ok((row.get(0)?,row.get(1)?)),
        ).optional()),
        _ => None,
    };
    if let Some((rev, mut detail)) = result_evidence {
        if detail.starts_with(LEGACY_SCOPE_FINDING) {
            if reason == "infra" {
                let scope = task_scope_at_revision(conn, task, rev)?;
                detail.push_str(&format!("\nTask write scope: {}", scope.join(", ")));
                wait.next_step = "Wait for a corrected Task write scope.".to_owned();
            }
            let action = "Edit the Task if its write scope is incorrect.";
            wait.owner_action = Some(match wait.owner_action {
                Some(next) => format!("{action} {next}"),
                _ => action.to_owned(),
            });
        }
        wait.next_step = format!("Evidence: {detail}\n\n{}", wait.next_step);
    } else if reason != "queued" {
        let mut detail: String = db!(conn.query_row(
            "SELECT CASE ?2
                WHEN 'infra' THEN CASE WHEN json_extract(t.counters,'$.launch_failures')>0
                    THEN printf('Recorded launch failures: %d.',json_extract(t.counters,'$.launch_failures'))
                    ELSE 'An infrastructure receipt requires attention.' END
                WHEN 'provider' THEN COALESCE('Provider hold ' || t.provider_wait_scope || '.',
                    'The selected route could not start or continue.')
                WHEN 'dependency' THEN COALESCE('Waiting for ' || (
                    SELECT GROUP_CONCAT(dep.value, ', ') FROM json_each(t.depends) dep
                    WHERE NOT EXISTS(SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status='done')
                ) || '.', 'Dependency admission is pending.')
                WHEN 'children' THEN CASE WHEN t.plan_ready=0 THEN 'The current revision needs a child plan.'
                    ELSE printf('Current children: %d.',json_array_length(t.children)) END
                ELSE COALESCE('Gate ' || json_extract(t.gate_wait,'$.id') || '.',
                    'Task revision ' || t.rev || COALESCE(', Attempt ' || t.current_attempt_id,'') || '.')
             END FROM tasks t WHERE t.id=?1",
            params![task, reason],
            |row| row.get(0),
        ));
        if reason == "infra" {
            let last: Option<String> = conn
                .query_row(
                    "SELECT json_extract(i.reason,'$.wait.detail')
                     FROM task_runtime_intents i JOIN tasks t ON t.id=i.task_id
                     WHERE i.task_id=?1 AND i.kind='start' AND i.gen=t.gen
                       AND json_valid(i.reason)
                       AND json_extract(i.reason,'$.wait.detail') IS NOT NULL
                     ORDER BY i.updated_at DESC,i.op_id DESC LIMIT 1",
                    [task],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if let Some(last) = last {
                detail.push_str(&format!(" Last launch failure: {last}"));
                wait.owner_action = Some(match wait.owner_action.take() {
                    Some(action) => format!("{action} Last recorded failure: {last}"),
                    None => format!("Last recorded failure: {last}"),
                });
            }
        }
        wait.next_step = format!("Evidence: {detail}\n\n{}", wait.next_step);
    }
    Ok(wait)
}

pub(super) fn replay<T: serde::de::DeserializeOwned>(
    conn: &Connection,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
) -> Result<Option<T>> {
    replay_with(conn, id, principal, method, digest, serde_json::from_value)
}

pub(super) fn replay_with<T>(
    conn: &Connection,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    decode_response: impl FnOnce(Value) -> std::result::Result<T, serde_json::Error>,
) -> Result<Option<T>> {
    // A delegated receipt can carry `owner`; exact retry belongs to the delegate.
    if principal == "owner"
        && (super::remote_receipt_on(conn, id, method)?
            || project_manager_receipt_on(conn, id, method, None)?)
    {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task operation id is already bound to another principal, method or request",
        ));
    }
    replay_bound_with(conn, id, principal, method, digest, decode_response)
}

fn replay_delegated_task<T: serde::de::DeserializeOwned>(
    conn: &Connection,
    id: &str,
    method: &str,
    digest: &[u8],
    owns_binding: impl FnOnce(&str) -> Result<bool>,
    refuse: impl FnOnce() -> Error,
) -> Result<Option<T>> {
    let binding: Option<(String, String, Vec<u8>)> = conn
        .query_row(
            "SELECT principal,method,digest FROM task_admissions WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((principal, bound_method, bound_digest)) = binding else {
        return Ok(None);
    };
    if bound_method != method || !owns_binding(&principal)? {
        return Err(refuse());
    }
    if bound_digest == digest {
        return replay_bound_with(conn, id, &principal, method, digest, serde_json::from_value);
    }
    Err(Error::new(
        ErrorCode::IdConflict,
        "Task operation id is already bound to a different request",
    ))
}

fn replay_bound_with<T>(
    conn: &Connection,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    decode_response: impl FnOnce(Value) -> std::result::Result<T, serde_json::Error>,
) -> Result<Option<T>> {
    let binding: Option<(String, String, Vec<u8>, String)> = conn
        .query_row(
            "SELECT principal,method,digest,receipt FROM task_admissions WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((bound_principal, bound_method, bound_digest, receipt)) = binding else {
        return Ok(None);
    };
    if bound_principal != principal || bound_method != method || bound_digest != digest {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task operation id is already bound to another principal, method or request",
        ));
    }
    let value: Value = decode(&receipt)?;
    let value = if matches!(
        method,
        "task.edit" | "task.stop" | LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD
    ) {
        value.get("response").cloned().unwrap_or(value)
    } else {
        value
    };
    Ok(Some(decode_response(value).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task admission receipt is invalid",
        )
    })?))
}

/// A retained Task admission row with its bound method and task. Only
/// task.edit rows carry a decoded mutation response: deferred receipts wrap
/// it beside the original request while immediate ones store it bare, and
/// other methods keep their own receipt shapes.
pub struct TaskEditReceipt {
    pub method: String,
    pub task_id: String,
    pub response: Option<TaskMutationResponse>,
    field_intent: Option<String>,
}

impl TaskEditReceipt {
    pub fn require_field_intent(&self, task_id: &str, fingerprint: &str) -> Result<()> {
        if self.method != "task.edit" || self.task_id != task_id {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Task operation ID belongs to another method or Task",
            ));
        }
        match self.field_intent.as_deref() {
            Some(retained) if retained == fingerprint => Ok(()),
            Some(_) => Err(Error::new(
                ErrorCode::IdConflict,
                "Task operation ID belongs to different original edit fields",
            )),
            None => Err(Error::new(
                ErrorCode::SourceIntegrity,
                "The original Task edit fields cannot be verified. Read the existing receipt with task.edit.get without a field intent; do not repeat this edit.",
            )),
        }
    }
}

impl Store {
    /// Read one retained Task admission receipt by mutation id for exact
    /// retry. The caller verifies the bound method and task.
    pub fn task_edit_receipt(&self, id: &str) -> Result<Option<TaskEditReceipt>> {
        self.ensure_committed_reads()?;
        task_edit_receipt_on(&self.connection, id)
    }
}

pub(super) fn task_edit_receipt_on(db: &Connection, id: &str) -> Result<Option<TaskEditReceipt>> {
    let row: Option<(String, String, String)> = db
        .query_row(
            "SELECT method, task_id, receipt FROM task_admissions WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((method, task_id, receipt)) = row else {
        return Ok(None);
    };
    let (response, field_intent) = if method == "task.edit" {
        let value: Value = decode(&receipt)?;
        let field_intent = value
            .get("field_intent_v1")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let response = value.get("response").cloned().unwrap_or(value);
        let response = serde_json::from_value(response).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Task admission receipt is invalid",
            )
        })?;
        (Some(response), field_intent)
    } else {
        (None, None)
    };
    Ok(Some(TaskEditReceipt {
        method,
        task_id,
        response,
        field_intent,
    }))
}

/// The caller has already resolved the exact Owner decision and its daemon-minted action ID.
pub(super) fn owner_task_receipt(
    conn: &Connection,
    id: &str,
    action: &core::api::OwnerAction,
) -> Result<Option<Value>> {
    let Some(task) = action.args["task_id"].as_str() else {
        return Ok(None);
    };
    if project_manager_receipt_on(conn, id, &action.method, None)? {
        return Ok(None);
    }
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions
         WHERE id=?1 AND principal='owner' AND method=?2 AND task_id=?3 AND control_record IS NULL",
            params![id, action.method, task],
            |row| row.get(0),
        )
        .optional());
    raw.map(|raw| {
        let mut receipt: Value = decode(&raw)?;
        if let Some(response) = receipt
            .as_object_mut()
            .and_then(|receipt| receipt.remove("response"))
        {
            receipt = response;
        }
        if matches!(action.method.as_str(), "task.stop" | "task.cancel") {
            let pending: bool = db!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM json_each(pending) WHERE json_extract(value,'$.id')=?2)
                 FROM tasks WHERE id=?1", params![task, id], |row| row.get(0),
            ));
            receipt["pending"] = json!(pending);
        }
        Ok(receipt)
    })
    .transpose()
}

pub(super) fn require_registered_task_project(conn: &Connection, project_id: &str) -> Result<()> {
    require_nonempty(project_id, "Task Project ID")?;
    let registered: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM project_registrations WHERE id=?1)",
        [project_id],
        |row| row.get(0),
    ));
    if !registered {
        return Err(Error::new(
            ErrorCode::NotFound,
            "Task Project ID is not registered",
        ));
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Task admission records the exact command identity and receipt in its caller's transaction."
)]
pub(super) fn insert_task_admission_tx<T: serde::Serialize>(
    tx: &Transaction<'_>,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    task_id: &str,
    receipt: &T,
    now: i64,
) -> Result<()> {
    validate_mutation_admission(tx, id)?;
    db!(tx.execute(
        "INSERT INTO task_admissions(id,principal,method,digest,task_id,receipt,created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![
            id,
            principal,
            method,
            digest,
            task_id,
            encode_json(receipt)?,
            now
        ],
    ));
    Ok(())
}

pub(super) fn task_definition_on(
    db: &Connection,
    task_id: &str,
) -> Result<(TaskSummary, TaskDefinition)> {
    let sql = format!(
        "SELECT {TASK_SUMMARY_COLUMNS},p.definition FROM tasks t
        JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev WHERE t.id=?1"
    );
    let (summary, definition): (_, String) = db
        .query_row(&sql, [task_id], |row| {
            Ok((read_summary(row)?, row.get(13)?))
        })
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task not found"))?;
    Ok((summary, decode(&definition)?))
}

pub(super) fn validate_task_edit_on(
    tx: &Transaction<'_>,
    request: &TaskEditRequest,
    task: &TaskSummary,
) -> Result<()> {
    request.validate()?;
    if request.expected_rev != task.rev {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            format!(
                "Task revision is {}; read the current definition before editing",
                task.rev
            ),
        ));
    }
    if !matches!(
        task.status,
        TaskStatus::Ready | TaskStatus::Claimed | TaskStatus::Running | TaskStatus::Held
    ) {
        return Err(Error::new(
            ErrorCode::TransitionNotAllowed,
            "Only ready, claimed, running, or held Tasks can be edited here",
        ));
    }
    let integration_owned: bool = db!(tx.query_row(
        "SELECT COALESCE(held_reason GLOB 'integration_*',0)
             OR (COALESCE(held_reason,'')='blocked:owner_stop' AND COALESCE(held_reason_before GLOB 'integration_*',0))
         FROM tasks WHERE id=?1",
        [&task.task_id],
        |row| row.get(0),
    ));
    if integration_owned {
        return Err(Error::new(
            ErrorCode::TransitionNotAllowed,
            "Task edit must wait for integration custody to be reconciled.",
        ));
    }
    if request.definition.mode != task.mode {
        return Err(Error::invalid_field(
            "definition.mode",
            "existing Task mode",
        ));
    }
    if request.definition.project_id != task.project_id {
        if !task.project_id.is_empty() || task.status != TaskStatus::Ready {
            return Err(Error::invalid_field(
                "definition.project_id",
                "immutable registered Project ID",
            ));
        }
        require_registered_task_project(tx, &request.definition.project_id)?;
    }
    check_dependencies(tx, &task.task_id, &request.definition.depends)
}

pub(super) fn task_dependencies_on(conn: &Connection, task: &str) -> Result<Vec<String>> {
    let raw: String = db!(conn
        .query_row("SELECT depends FROM tasks WHERE id=?1", [task], |row| row
            .get(0),));
    decode(&raw)
}

pub(super) fn pending_dependency_edit_on(
    conn: &Connection,
    task: &str,
    edit_id: &str,
) -> Result<Option<TaskEditRequest>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(receipt,'$.request') FROM task_admissions
         WHERE task_id=?1 AND (principal='owner' OR substr(principal,1,14)='remote_access:')
           AND method='task.edit' AND id=?2
           AND json_extract(receipt,'$.gate.subject.kind')='dependency'
           AND json_extract(receipt,'$.response.edit_disposition')='accepted_pending'",
            params![task, edit_id],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    raw.as_deref().map(decode).transpose()
}

pub(super) fn finish_dependency_edit_tx(
    tx: &Transaction<'_>,
    task: &str,
    receipt: &TaskMutationResponse,
) -> Result<()> {
    if receipt.task_id != task {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The dependency edit is no longer pending",
        ));
    }
    finish_task_edit_receipt_tx(tx, &receipt.id, task, &receipt, true)?;
    db!(tx.execute(
        "UPDATE tasks SET pending_edit_id=NULL WHERE id=?1 AND pending_edit_id=?2",
        params![task, receipt.id],
    ));
    Ok(())
}

/// Pending edits change their outcome, not the original local Owner input.
fn finish_task_edit_receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    task: &str,
    response: &impl serde::Serialize,
    dependency: bool,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_admissions SET receipt=CASE
            WHEN json_type(receipt,'$.field_intent_v1')='text'
            THEN json_object('response',json(?3),'field_intent_v1',json_extract(receipt,'$.field_intent_v1'))
            ELSE ?3 END
         WHERE id=?1 AND task_id=?2 AND method='task.edit'
           AND (NOT ?4 OR json_extract(receipt,'$.gate.subject.kind')='dependency')",
        params![id, task, encode_json(response)?, dependency],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The Task edit is no longer pending",
        ));
    }
    Ok(())
}

/// A resume admission supersedes every earlier pause. Record that on those
/// Stop receipts so the pause lookup needs neither Event retention nor clocks.
pub(super) fn supersede_owner_pauses_tx(
    tx: &Transaction<'_>,
    task: &str,
    resume: &str,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_admissions SET receipt=json_set(receipt,'$.resumed_by',?2)
         WHERE task_id=?1 AND method='task.stop' AND json_type(receipt,'$.pause')='object'
           AND json_extract(receipt,'$.resumed_by') IS NULL",
        params![task, resume],
    ));
    Ok(())
}

pub(super) fn bind_dependency_gate_tx(
    tx: &Transaction<'_>,
    view: &TaskGateView,
    now: i64,
) -> Result<Event> {
    db!(tx.execute(
        "UPDATE tasks SET pending_edit_id=?2 WHERE id=?1 AND pending_edit_id IS NULL",
        params![view.task_id, view.id],
    ));
    let mut wait = task_owner_wait("gate:dependency");
    wait.owner_action = Some(format!(
        "Approve or reject dependency Gate {} with swarm task gate-decide.",
        view.id,
    ));
    super::coordination::sync_owner_wait_tx(
        tx,
        &format!("task-dependency:{}", view.task_id),
        Some(&wait),
        now,
    )?;
    insert_task_event(
        tx,
        now,
        "task.dependency_proposed",
        &view.task_id,
        json!(view),
    )
}

pub(crate) fn dependency_task_gate_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskGateView>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(a.receipt,'$.gate')
         FROM tasks t JOIN task_admissions a ON a.id=t.pending_edit_id AND a.task_id=t.id
         WHERE t.id=?1 AND (a.principal='owner' OR substr(a.principal,1,14)='remote_access:')
           AND a.method='task.edit'
           AND json_extract(a.receipt,'$.gate.subject.kind')='dependency'",
            [task],
            |row| row.get(0),
        )
        .optional());
    raw.as_deref().map(decode).transpose()
}

pub(super) fn sync_dependency_gate_closed_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<()> {
    super::coordination::sync_owner_wait_tx(tx, &format!("task-dependency:{task}"), None, now)
}

pub(super) fn approve_deferred_dependency_edit_tx(
    tx: &Transaction<'_>,
    task: &str,
    edit: &str,
    now: i64,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_admissions SET receipt=json_remove(receipt,'$.gate')
         WHERE id=?1 AND task_id=?2 AND method='task.edit'
           AND json_extract(receipt,'$.gate.subject.kind')='dependency'",
        params![edit, task],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The dependency edit is no longer pending",
        ));
    }
    append_task_pending_tx(tx, task, &json!({"kind":"edit","id":edit}), now)?;
    sync_dependency_gate_closed_tx(tx, task, now)
}

fn retire_dependency_gate_tx(
    tx: &Transaction<'_>,
    task: &str,
    status: TaskStatus,
    now: i64,
) -> Result<()> {
    let Some(gate) = dependency_task_gate_on(tx, task)? else {
        return Ok(());
    };
    let summary = task_summary(tx, task)?;
    finish_dependency_edit_tx(
        tx,
        task,
        &TaskMutationResponse {
            id: gate.id,
            task_id: summary.task_id,
            rev: gate.rev,
            status,
            held_reason: (status == TaskStatus::Held)
                .then_some(summary.held_reason)
                .flatten(),
            plan_ready: summary.plan_ready,
            edit_disposition: Some(if status == TaskStatus::Cancelled {
                core::api::TaskEditDisposition::SuppressedByCancel
            } else {
                core::api::TaskEditDisposition::Rejected
            }),
        },
    )?;
    sync_dependency_gate_closed_tx(tx, task, now)
}

pub(super) fn edit_task_definition_tx(
    tx: &Transaction<'_>,
    request: &TaskEditRequest,
    task: TaskSummary,
    now: i64,
    apply_execution: impl FnOnce(
        &TaskDefinition,
        Option<String>,
    ) -> Result<core::TaskExecutionTransition>,
) -> Result<(TaskMutationResponse, core::TaskExecutionTransition)> {
    validate_task_edit_on(tx, request, &task)?;
    let mut definition = request.definition.clone();
    let review = *definition.review.get_or_insert(task.review);
    let unmet_dependency = if matches!(task.status, TaskStatus::Claimed | TaskStatus::Running) {
        let old_depends = task_dependencies_on(tx, &task.task_id)?;
        let mut unmet = None;
        for dependency in &definition.depends {
            if old_depends.iter().any(|old| old == dependency) {
                continue;
            }
            let status: Option<String> = tx
                .query_row(
                    "SELECT status FROM tasks WHERE id=?1",
                    [dependency],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if status.as_deref() != Some("done") {
                unmet = Some(dependency.clone());
                break;
            }
        }
        unmet
    } else {
        None
    };
    let execution = apply_execution(&definition, unmet_dependency)?;
    let rev = execution.state.rev;
    let reset_plan = task.mode == TaskMode::Aggregate && task.status == TaskStatus::Held;
    db!(tx.execute(
        "UPDATE tasks SET rev=?2,request=?3,scope=?4,kind=?5,review=?6,depends=?7,
          gate_wait=NULL,result=NULL,queue_ticket=0,updated_at=?8,project_id=?9,
          prev_status=CASE WHEN ?10 THEN NULL ELSE prev_status END,
          held_reason_before=CASE WHEN ?10 THEN NULL
              WHEN ?11 AND held_reason='blocked:owner_stop' THEN 'children'
              ELSE held_reason_before END,
          plan_ready=CASE WHEN ?11 THEN 0 ELSE plan_ready END
         WHERE id=?1",
        params![
            task.task_id,
            rev,
            definition.source_request,
            encode_json(&definition.scope)?,
            enum_text(definition.kind)?,
            review,
            encode_json(&definition.depends)?,
            now,
            definition.project_id,
            task.status == TaskStatus::Held && execution.state.status != TaskStatus::Held,
            reset_plan,
        ],
    ));
    insert_revision(tx, &task.task_id, rev, Some(task.rev), &definition)?;
    super::coordination::sync_owner_wait_tx(
        tx,
        &format!("task-claim:{}", task.task_id),
        None,
        now,
    )?;
    let response = TaskMutationResponse {
        id: request.id.clone(),
        task_id: task.task_id,
        rev,
        status: execution.state.status,
        held_reason: execution.state.held_reason.clone(),
        plan_ready: task.plan_ready && !reset_plan,
        edit_disposition: None,
    };
    Ok((response, execution))
}

pub(super) fn task_has_open_integration_tx(tx: &Connection, task: &str) -> Result<bool> {
    Ok(db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM integration_steps
             WHERE task_id=?1 AND kind<>'cleanup' AND state IN ('planned','sending','unknown'))",
        [task],
        |row| row.get(0),
    )))
}

pub(super) fn task_pending_kind_tx(tx: &Connection, task: &str, kind: &str) -> Result<bool> {
    Ok(db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM json_each(pending)
             WHERE json_extract(value,'$.kind')=?2) FROM tasks WHERE id=?1",
        params![task, kind],
        |row| row.get(0),
    )))
}

pub(super) fn is_owner_stop(item: &Value) -> bool {
    item.as_str()
        .or_else(|| item.get("kind").and_then(Value::as_str))
        == Some("owner_stop")
}

pub(super) fn update_task_pending_tx(
    tx: &Transaction<'_>,
    task: &str,
    pending: &[Value],
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET pending=?2,updated_at=?3 WHERE id=?1",
        params![task, encode_json(&pending)?, now]
    ));
    Ok(())
}

pub(super) fn task_pending_edit_id_tx(tx: &Connection, task: &str) -> Result<Option<String>> {
    Ok(db!(tx.query_row(
        "SELECT pending_edit_id FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    )))
}

pub(super) fn append_task_pending_tx(
    tx: &Transaction<'_>,
    task: &str,
    value: &Value,
    now: i64,
) -> Result<()> {
    let raw: String = db!(
        tx.query_row("SELECT pending FROM tasks WHERE id=?1", [task], |row| row
            .get(0))
    );
    let mut pending: Vec<Value> = decode(&raw)?;
    pending.push(value.clone());
    let edit_id = value["id"]
        .as_str()
        .filter(|_| value["kind"].as_str() == Some("edit"));
    db!(tx.execute(
        "UPDATE tasks SET pending=?2,updated_at=?3,pending_edit_id=COALESCE(?4,pending_edit_id) WHERE id=?1",
        params![task, encode_json(&pending)?, now, edit_id],
    ));
    Ok(())
}

pub(super) fn accepted_task_workflow(conn: &Connection) -> Result<(i64, WorkflowDefinition)> {
    let (rev, workflow) = super::definitions::workflow_head(conn)?;
    workflow.map(|workflow| (rev, workflow)).ok_or_else(|| {
        Error::new(
            ErrorCode::BadState,
            "no accepted workflow; Owner can use workflow.edit",
        )
    })
}

pub(super) fn write_previous_hold_tx(
    tx: &Transaction<'_>,
    task: &str,
    stage: Option<TaskStatus>,
    reason: Option<&str>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET prev_status=?2,held_reason_before=?3 WHERE id=?1",
        params![task, stage.map(enum_text).transpose()?, reason]
    ));
    Ok(())
}

pub(super) fn apply_task_execution_state_tx(
    tx: &Transaction<'_>,
    state: &eliot_core::TaskExecutionState,
    now: i64,
) -> Result<()> {
    let launch_failures = i64::from(state.launch_failures);
    let current_attempt = state
        .current_attempt
        .as_ref()
        .filter(|attempt| {
            !(state.status == TaskStatus::Done
                && attempt.role == eliot_core::AttemptRole::Reviewer
                && attempt.status == eliot_core::AttemptStatus::Stopped)
        })
        .map(|attempt| attempt.id.as_str());
    let changed = db!(tx.execute(
        "UPDATE tasks SET status=?2,gen=?3,
             queue_ticket=CASE WHEN ?2 IN ('held','done','cancelled') THEN 0 ELSE queue_ticket END,
             counters=json_set(CASE WHEN gen<>?3 THEN json_set(counters,
                 '$.no_progress_turns',0,'$.no_progress',0,'$.review_rejects',0)
                 ELSE counters END,'$.launch_failures',?4,'$.false_done',?9),held_reason=?5,
             prev_status=CASE WHEN ?5='infra' AND status<>'held'
                        THEN CASE status WHEN 'claimed' THEN 'ready' ELSE status END ELSE prev_status END,
             current_attempt_id=?6,updated_at=?7 WHERE id=?1 AND rev=?8",
        params![
            state.task_id,
            enum_text(state.status)?,
            state.r#gen,
            launch_failures,
            state.held_reason,
            current_attempt,
            now,
            state.rev,
            i64::from(state.false_done),
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task execution state changed during transition",
        ));
    }
    if matches!(state.status, TaskStatus::Done | TaskStatus::Cancelled) {
        retire_dependency_gate_tx(tx, &state.task_id, state.status, now)?;
    }
    if state.current_attempt.as_ref().is_some_and(|attempt| {
        attempt.role == eliot_core::AttemptRole::Reviewer
            && (state.status != TaskStatus::Review
                || !matches!(
                    attempt.status,
                    eliot_core::AttemptStatus::Starting | eliot_core::AttemptStatus::Running
                ))
    }) {
        super::coordination::sync_owner_wait_tx(
            tx,
            &format!("task-review-route:{}", state.task_id),
            None,
            now,
        )?;
    }
    if state.status != TaskStatus::Ready {
        super::coordination::sync_owner_wait_tx(
            tx,
            &format!("task-claim:{}", state.task_id),
            None,
            now,
        )?;
    }
    if state.status == TaskStatus::Running {
        let trial: bool = db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks t JOIN provider_holds h ON h.scope=t.provider_wait_scope
               WHERE t.id=?1)",
            [&state.task_id], |row| row.get(0)
        ));
        if trial {
            return Ok(());
        }
    }
    let wait = match state.status {
        TaskStatus::Held if state.held_reason.as_deref() == Some("provider") => {
            task_cyber_policy_wait_on(tx, &state.task_id)?
                .filter(|refusal| refusal.r#final)
                .map(|_| CYBER_POLICY_WAIT)
        }
        TaskStatus::Held => state.held_reason.as_deref(),
        TaskStatus::Queued => Some("queued"),
        TaskStatus::Review => Some(match state.current_attempt.as_ref() {
            Some(attempt) if attempt.status == eliot_core::AttemptStatus::Stopping => {
                "review_custody"
            }
            Some(attempt)
                if attempt.role == eliot_core::AttemptRole::Reviewer
                    && matches!(
                        attempt.status,
                        eliot_core::AttemptStatus::Starting | eliot_core::AttemptStatus::Running
                    ) =>
            {
                "review_verdict"
            }
            _ => "review_admission",
        }),
        TaskStatus::Integrating => Some("integration_preparing"),
        _ => None,
    };
    let deadline = state
        .current_attempt
        .as_ref()
        .filter(|_| wait == Some("review_verdict"))
        .map(|attempt| attempt.deadline_ms);
    sync_timed_task_wait_tx(tx, &state.task_id, wait, deadline, now)
}

pub(super) fn task_result_on(conn: &Connection, task: &str) -> Result<Option<TaskResult>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT result FROM tasks WHERE id=?1 AND json_extract(result,'$.scope.rev')=rev
           AND json_extract(result,'$.scope.gen')=gen",
            [task],
            |row| row.get(0),
        )
        .optional());
    raw.as_deref().map(decode).transpose()
}

pub(super) fn replace_task_check_result_tx(
    tx: &Transaction<'_>,
    task: &str,
    result: &TaskResult,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET result=?2 WHERE id=?1",
        params![task, encode_json(result)?]
    ));
    Ok(())
}

pub(super) fn reset_task_infra_recovery_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET prev_status=NULL,held_reason_before=NULL,
                   counters=json_set(counters,'$.aux_restarts',0) WHERE id=?1",
        [task]
    ));
    Ok(())
}

struct AggregatePlanSnapshot {
    rev: i64,
    r#gen: i64,
    children: String,
    depends: String,
    project_id: String,
    author_attempt_id: String,
    definition: String,
    result: Option<String>,
}

/// Read the frozen result or build it from current committed child outcomes.
pub(super) fn task_aggregate_review_on(
    conn: &Connection,
    task_id: &str,
) -> Result<Option<(TaskAggregateReview, TaskResult)>> {
    let parent = db!(conn
        .query_row(
            "SELECT t.rev,t.gen,t.children,t.depends,t.project_id,t.split_by_attempt_id,e.definition,t.result
             FROM tasks t JOIN export_pending e ON e.task_id=t.id AND e.rev=t.rev
             WHERE t.id=?1 AND t.kind='report' AND t.mode='aggregate' AND t.plan_ready
               AND t.plan_pending_id IS NULL AND t.split_by_attempt_id IS NOT NULL
               AND t.current_attempt_id IS NULL AND (
                 (t.status='held' AND t.held_reason='children' AND t.result IS NULL)
                 OR (t.status='review' AND t.result IS NOT NULL)
               )",
            [task_id],
            |row| {
                Ok(AggregatePlanSnapshot {
                    rev: row.get(0)?, r#gen: row.get(1)?, children: row.get(2)?,
                    depends: row.get(3)?, project_id: row.get(4)?, author_attempt_id: row.get(5)?,
                    definition: row.get(6)?, result: row.get(7)?,
                })
            },
        )
        .optional());
    let Some(AggregatePlanSnapshot {
        rev,
        r#gen,
        children: children_raw,
        depends: parent_depends_raw,
        project_id,
        author_attempt_id: split_by_attempt_id,
        definition: definition_raw,
        result: frozen_result,
    }) = parent
    else {
        return Ok(None);
    };
    let author: Option<(String, String, String, String)> = db!(conn
        .query_row(
            "SELECT a.role,a.status,a.native_work,a.route_binding_json FROM task_attempts a
             WHERE a.task_id=?1 AND a.attempt_id=?2",
            params![task_id, split_by_attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional());
    let Some((author_role, author_status, author_work, author_route_raw)) = author else {
        return Ok(None);
    };
    if author_role != "manager"
        || (author_status != "stopped"
            && !(author_status == "lost" && author_work == "confirmed_absent"))
    {
        return Ok(None);
    }
    let author_route: AcceptedRouteBinding =
        serde_json::from_str(&author_route_raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Aggregate plan author route binding is invalid",
            )
        })?;
    let author_family =
        super::definitions::route_at_binding(conn, &author_route)?.map(|route| route.family);
    let candidate = TaskAggregateReview {
        task_id: task_id.to_owned(),
        rev,
        r#gen,
        project_id: project_id.clone(),
        author_attempt_id: split_by_attempt_id.clone(),
        author_route,
        author_family,
    };
    if let Some(raw) = frozen_result {
        let result = decode(&raw)?;
        if !matches!(&result, TaskResult::Report {
            scope: TaskReportScope::Aggregate { task, rev: report_rev, r#gen: report_gen },
            artifact, payload_digest,
        } if task == task_id && *report_rev == rev && *report_gen == r#gen
            && *payload_digest == core::task_revision_digest(artifact.as_bytes()))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Frozen aggregate report is invalid",
            ));
        }
        return Ok(Some((candidate, result)));
    }

    let definition: TaskDefinition = decode(&definition_raw)?;
    if definition.kind != eliot_core::api::TaskKind::Report
        || definition.mode != TaskMode::Aggregate
    {
        return Ok(None);
    }
    let members: Vec<TaskPlanMember> = decode(&children_raw)?;
    if members.is_empty() {
        return Ok(None);
    }
    let Some(parent_dependencies) = dependency_snapshot(conn, &parent_depends_raw, true)? else {
        return Ok(None);
    };

    let mut child_payloads = Vec::with_capacity(members.len());
    for member in members {
        let child: Option<(i64, i64, String, String, String)> = db!(conn
            .query_row(
                "SELECT c.rev,c.gen,c.status,c.parent,c.depends
                 FROM tasks c WHERE c.id=?1",
                [&member.task_id],
                |row| Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?
                )),
            )
            .optional());
        let Some((child_rev, child_gen, child_status, child_parent, child_depends_raw)) = child
        else {
            return Ok(None);
        };
        if child_rev != member.rev || child_parent != task_id || child_status != "done" {
            return Ok(None);
        }
        let child_dependencies = dependency_snapshot(conn, &child_depends_raw, true)?;
        let Some(child_dependencies) = child_dependencies else {
            return Ok(None);
        };
        let Some(child_result) = task_result_on(conn, &member.task_id)? else {
            return Ok(None);
        };
        let (result_task, result_rev, result_gen) = task_result_scope(&child_result);
        if result_task != member.task_id || result_rev != child_rev || result_gen != child_gen {
            return Ok(None);
        }
        let check_runs = task_check_references(conn, &member.task_id, child_rev, child_gen)?;
        let merge_evidence = task_merge_evidence(conn, &member.task_id)?;
        child_payloads.push(json!({
            "task_id": member.task_id,
            "rev": member.rev,
            "criteria": member.criteria,
            "status": child_status,
            "dependencies": child_dependencies,
            "result": serde_json::to_value(&child_result).map_err(|_| Error::new(
                ErrorCode::Internal, "Aggregate child result encoding failed"))?,
            "check_runs": check_runs,
            "merge_evidence": merge_evidence,
        }));
    }

    let source_request = definition.source_request.clone();
    let goal = definition.goal.clone();
    let criteria = definition.criteria.clone();
    let mut artifact_value = json!({
        "task_id": task_id,
        "rev": rev,
        "gen": r#gen,
        "project_id": project_id,
        "source_request": source_request,
        "goal": goal,
        "criteria": criteria,
        "request": definition,
        "parent_dependencies": parent_dependencies,
        "children": child_payloads,
        "split_by_attempt_id": split_by_attempt_id,
    });
    let artifact = bound_aggregate_artifact(&mut artifact_value)?;
    let payload_digest = core::task_revision_digest(artifact.as_bytes());
    let result = TaskResult::Report {
        scope: TaskReportScope::Aggregate {
            task: task_id.to_owned(),
            rev,
            r#gen,
        },
        artifact,
        payload_digest,
    };
    Ok(Some((candidate, result)))
}

fn task_result_scope(result: &TaskResult) -> (&str, i64, i64) {
    match result {
        TaskResult::Change { scope, .. } | TaskResult::NoChange { scope, .. } => {
            (&scope.task, scope.rev, scope.r#gen)
        }
        TaskResult::Report { scope, .. } => (scope.task(), scope.rev(), scope.r#gen()),
    }
}

/// Keep the exact admission evidence even when a later plan replaces the
/// Task's current result. A reviewer retry shares this immutable receipt.
pub(super) fn retain_task_aggregate_report_tx(
    tx: &Transaction<'_>,
    result: &TaskResult,
    now: i64,
) -> Result<String> {
    const METHOD: &str = "task.aggregate.report";
    let TaskResult::Report {
        scope: TaskReportScope::Aggregate { task, rev, r#gen },
        payload_digest,
        ..
    } = result
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Aggregate report snapshot has the wrong result scope",
        ));
    };
    let id = format!("{task}/aggregate-report/{rev}/{gen}/{payload_digest}");
    let digest = canonical::digest_serializable(result)?;
    let retained = db!(tx
        .query_row(
            "SELECT digest FROM task_admissions WHERE id=?1 AND task_id=?2 AND method=?3",
            params![id, task, METHOD],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional());
    match retained {
        Some(retained) if retained == digest => {}
        Some(_) => {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Aggregate report snapshot changed",
            ));
        }
        None => insert_task_admission_tx(
            tx,
            &id,
            "task-scheduler",
            METHOD,
            &digest,
            task,
            result,
            now,
        )?,
    }
    Ok(id)
}

/// Persist only the immutable report result. The caller owns the state
/// transition and reviewer assignment in the surrounding transaction.
pub(super) fn store_task_aggregate_report_tx(
    tx: &Transaction<'_>,
    candidate: &TaskAggregateReview,
    result: &TaskResult,
) -> Result<()> {
    let TaskResult::Report {
        scope: TaskReportScope::Aggregate { task, rev, r#gen },
        ..
    } = result
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Aggregate review result has non-aggregate provenance",
        ));
    };
    if task != &candidate.task_id || *rev != candidate.rev || *r#gen != candidate.r#gen {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Aggregate review result scope changed",
        ));
    }
    let changed = db!(tx.execute(
        "UPDATE tasks SET result=?2
         WHERE id=?1 AND rev=?3 AND gen=?4 AND mode='aggregate' AND kind='report'
           AND status='held' AND held_reason='children' AND plan_ready=1
           AND result IS NULL",
        params![
            candidate.task_id,
            encode_json(result)?,
            candidate.rev,
            candidate.r#gen
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Aggregate review candidate is no longer current",
        ));
    }
    Ok(())
}

fn dependency_snapshot(
    conn: &Connection,
    raw: &str,
    require_done: bool,
) -> Result<Option<Vec<Value>>> {
    let dependencies: Vec<String> = decode(raw)?;
    let mut snapshot = Vec::with_capacity(dependencies.len());
    for dependency in dependencies {
        let row: Option<(i64, String)> = db!(conn
            .query_row(
                "SELECT rev,status FROM tasks WHERE id=?1",
                [&dependency],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional());
        let Some((rev, status)) = row else {
            return Ok(None);
        };
        if require_done && status != "done" {
            return Ok(None);
        }
        snapshot.push(json!({"task_id": dependency, "rev": rev, "status": status}));
    }
    Ok(Some(snapshot))
}

fn task_check_references(
    conn: &Connection,
    task_id: &str,
    rev: i64,
    r#gen: i64,
) -> Result<Vec<Value>> {
    let mut statement = db!(conn.prepare(
        "SELECT id,attempt_id,subject_key,check_id,status,output_digest
         FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3 ORDER BY id"
    ));
    let rows = db!(statement.query_map(params![task_id, rev, r#gen], |row| {
        Ok(json!({
            "id": row.get::<_, String>(0)?,
            "attempt_id": row.get::<_, String>(1)?,
            "subject_key": row.get::<_, String>(2)?,
            "check_id": row.get::<_, String>(3)?,
            "status": row.get::<_, String>(4)?,
            "output_digest": row.get::<_, Option<String>>(5)?,
        }))
    }));
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

fn task_merge_evidence(conn: &Connection, task_id: &str) -> Result<Vec<Value>> {
    let mut statement = db!(conn.prepare(
        "SELECT rev,exported_oid,blocked_reason FROM export_pending
         WHERE task_id=?1 AND exported_oid IS NOT NULL ORDER BY rev"
    ));
    let rows = db!(statement.query_map([task_id], |row| {
        Ok(json!({
            "rev": row.get::<_, i64>(0)?,
            "exported_oid": row.get::<_, String>(1)?,
            "blocked_reason": row.get::<_, Option<String>>(2)?,
        }))
    }));
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

fn bound_aggregate_artifact(value: &mut Value) -> Result<String> {
    let initial = serde_json::to_vec(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "Aggregate report encoding failed"))?;
    if initial.len() > MAX_AGGREGATE_REPORT_BYTES {
        if let Some(children) = value.get_mut("children").and_then(Value::as_array_mut) {
            for child in children {
                let Some(result) = child.get_mut("result").and_then(Value::as_object_mut) else {
                    continue;
                };
                let Some(artifact) = result.get("artifact").and_then(Value::as_str) else {
                    continue;
                };
                let bytes = artifact.len();
                let digest = result.get("payload_digest").cloned().unwrap_or(Value::Null);
                result.insert("artifact".into(), Value::Null);
                result.insert(
                    "artifact_ref".into(),
                    json!({"payload_digest": digest, "bytes": bytes}),
                );
            }
        }
        value["artifact_evidence_only"] = Value::Bool(true);
    }
    let encoded = serde_json::to_vec(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "Aggregate report encoding failed"))?;
    if encoded.len() > MAX_AGGREGATE_REPORT_BYTES {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Aggregate report exceeds the Store payload bound",
        ));
    }
    String::from_utf8(encoded).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Aggregate report encoding is not UTF-8",
        )
    })
}

pub(super) fn bind_task_secret_scan_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    key: &eliot_core::api::SecretScanKey,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET result=json_set(result,'$.secret_scan',json(?5))
         WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4 AND status='checking'",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            encode_json(key)?
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Task result changed before scan settlement",
        ));
    }
    Ok(())
}

pub(super) fn settle_task_submission_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    seq: i64,
    result: Option<&eliot_core::api::TaskResult>,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET done_seq=?4,result=?5,counters=CASE WHEN ?5 IS NOT NULL THEN
             json_set(counters,'$.no_progress_turns',0,'$.no_progress',0,'$.aux_restarts',0) ELSE counters END
         WHERE id=?1 AND rev=?2 AND gen=?3 AND done_seq<?4",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            seq,
            result.map(encode_json).transpose()?
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task submission fence changed",
        ));
    }
    Ok(())
}

pub(super) fn mark_task_hard_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET hard=1 WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id]
    ));
    Ok(())
}

pub(super) fn record_task_queue_ticket_tx(
    tx: &Transaction<'_>,
    task: &str,
    seq: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET queue_ticket=?2 WHERE id=?1 AND status='queued' AND queue_ticket=0",
        params![task, seq]
    ));
    Ok(())
}

pub(super) fn set_task_merge_gate_tx(
    tx: &Transaction<'_>,
    task: &str,
    gate: Option<&str>,
) -> Result<()> {
    set_task_gate_wait_tx(tx, task, "merge", gate, gate.map(|_| "integrating"))
}

pub(super) fn set_task_gate_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    kind: &str,
    gate: Option<&str>,
    wait_from: Option<&str>,
) -> Result<()> {
    let updated = db!(tx.execute(
        "UPDATE tasks SET gate_wait=?2,prev_status=CASE WHEN json_extract(?2,'$.state')='open' THEN ?4 ELSE NULL END
         WHERE id=?1 AND (gate_wait IS NULL OR json_extract(gate_wait,'$.subject.kind')=?3)",
        params![task, gate, kind, wait_from],
    ));
    if updated == 0 && gate.is_some() {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Task is waiting on another Gate",
        ));
    }
    Ok(())
}

pub(super) fn set_executor_replacement_authority_tx(
    tx: &Transaction<'_>,
    task: &str,
    authority: Option<&str>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET counters=CASE WHEN ?2 IS NULL THEN json_remove(counters,'$.executor_replacement')
         ELSE json_set(counters,'$.executor_replacement',json(?2)) END WHERE id=?1",
        params![task,authority],
    ));
    Ok(())
}

pub(super) fn set_publication_result_tx(
    tx: &Transaction<'_>,
    task: &str,
    ticket: i64,
    merged_oid: Option<&str>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET queue_ticket=?2,merged_oid=?3 WHERE id=?1",
        params![task, ticket, merged_oid],
    ));
    Ok(())
}

/// Update the verified publication result without changing lifecycle state.
/// The integration journal owns the state transition; this helper owns the
/// Task result column so settlement cannot accidentally rewrite other fields.
pub(super) fn set_integration_task_result_tx(
    tx: &Transaction<'_>,
    task: &str,
    result: Option<&TaskResult>,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET result=?2 WHERE id=?1",
        params![task, result.map(encode_json).transpose()?],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::NotFound,
            "Task disappeared during integration settlement",
        ));
    }
    Ok(())
}

/// Apply one retained integration control after its journal has settled.
/// The caller must have already marked a published Task done and recorded its
/// merged OID; this helper never rolls that fact back.
pub(super) fn settle_deferred_integration_controls_tx(
    tx: &Transaction<'_>,
    task: &str,
    published: bool,
    now: i64,
) -> Result<Option<Event>> {
    let (pending_raw, mut pending_edit): (String, Option<String>) = db!(tx.query_row(
        "SELECT pending,pending_edit_id FROM tasks WHERE id=?1",
        [task],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    let pending: Vec<Value> = decode(&pending_raw)?;
    let cancel = pending
        .iter()
        .find(|item| item.get("kind").and_then(Value::as_str) == Some("cancel"));
    if pending_edit.is_some() && dependency_task_gate_on(tx, task)?.is_some() {
        if published || cancel.is_some() {
            let status = if published {
                TaskStatus::Done
            } else {
                TaskStatus::Cancelled
            };
            retire_dependency_gate_tx(tx, task, status, now)?;
        }
        pending_edit = None;
    }
    let stop = pending.iter().any(is_owner_stop);
    let mut rejected_edit = None;
    if cancel.is_none()
        && let Some(edit_id) = pending_edit.as_deref()
    {
        let (request, mut receipt) = deferred_task_edit_on(tx, edit_id)?;
        if let Err(error) = check_dependencies(tx, task, &request.definition.depends) {
            if !matches!(error.code, ErrorCode::Invalid | ErrorCode::NotFound) {
                return Err(error);
            }
            let summary = task_summary(tx, task)?;
            receipt.status = summary.status;
            receipt.held_reason = summary.held_reason;
            receipt.edit_disposition = Some(core::api::TaskEditDisposition::Rejected);
            finish_task_edit_receipt_tx(tx, &receipt.id, &receipt.task_id, &receipt, false)?;
            db!(tx.execute("UPDATE tasks SET pending_edit_id=NULL WHERE id=?1", [task]));
            rejected_edit = Some(insert_task_event(
                tx,
                now,
                "task.dependency_edit_rejected",
                task,
                json!({"task_id":task,"edit_id":edit_id,"reason":error.message}),
            )?);
            pending_edit = None;
        }
    }
    if cancel.is_none() && pending_edit.is_none() && !stop {
        if rejected_edit.is_some() {
            db!(tx.execute("UPDATE tasks SET pending='[]' WHERE id=?1", [task]));
        }
        return Ok(rejected_edit);
    }
    let cancel_id = cancel
        .and_then(|item| item.get("id"))
        .and_then(Value::as_str);
    if published {
        if let Some(cancel_id) = cancel_id {
            if let Some(edit_id) = pending_edit.as_deref() {
                suppress_pending_edit_receipt_tx(tx, edit_id, TaskStatus::Done)?;
            }
            db!(tx.execute(
                "UPDATE tasks SET pending='[]',pending_edit_id=NULL,updated_at=?2 WHERE id=?1",
                params![task, now],
            ));
            return insert_task_event(
                tx,
                now,
                "task.integration_cancel_suppressed",
                task,
                json!({"task_id":task,"cancel_id":cancel_id,"edit_id":pending_edit}),
            )
            .map(Some);
        }
        let Some(edit_id) = pending_edit else {
            db!(tx.execute("UPDATE tasks SET pending='[]' WHERE id=?1", [task]));
            return insert_task_event(
                tx,
                now,
                "task.integration_stop_after_merge",
                task,
                json!({"task_id":task}),
            )
            .map(Some);
        };
        let (request, mut receipt) = deferred_task_edit_on(tx, &edit_id)?;
        let parent = task_summary(tx, task)?;
        let child_id = ulid::Ulid::generate().to_string();
        insert_task_plan_child_tx(
            tx,
            &parent,
            &child_id,
            &request.definition,
            &edit_id,
            0,
            now,
        )?;
        if stop {
            let stage = if request.definition.mode == TaskMode::Aggregate {
                "held"
            } else {
                "ready"
            };
            apply_deferred_owner_stop_tx(tx, &child_id, stage, now)?;
        }
        receipt.rev = parent.rev;
        receipt.status = TaskStatus::Done;
        receipt.held_reason = None;
        receipt.edit_disposition = Some(eliot_core::api::TaskEditDisposition::FollowUpTaskId(
            child_id.clone(),
        ));
        finish_task_edit_receipt_tx(tx, &receipt.id, &receipt.task_id, &receipt, false)?;
        db!(tx.execute(
            "UPDATE tasks SET pending='[]',pending_edit_id=NULL,updated_at=?2 WHERE id=?1",
            params![task, now],
        ));
        return insert_task_event(
            tx,
            now,
            "task.integration_follow_up_created",
            task,
            json!({"task_id":task,"edit_id":edit_id,"follow_up_task_id":child_id}),
        )
        .map(Some);
    }

    if let Some(cancel_id) = cancel_id {
        if let Some(edit_id) = pending_edit.as_deref() {
            suppress_pending_edit_receipt_tx(tx, edit_id, TaskStatus::Cancelled)?;
        }
        db!(tx.execute(
            "UPDATE tasks SET status='cancelled',held_reason=NULL,queue_ticket=0,pending='[]',pending_edit_id=NULL,updated_at=?2 WHERE id=?1",
            params![task, now],
        ));
        sync_task_wait_tx(tx, task, None, now)?;
        return insert_task_event(
            tx,
            now,
            "task.integration_cancel_applied",
            task,
            json!({"task_id":task,"cancel_id":cancel_id,"edit_id":pending_edit}),
        )
        .map(Some);
    }
    let Some(edit_id) = pending_edit else {
        apply_deferred_owner_stop_tx(tx, task, "queued", now)?;
        return insert_task_event(
            tx,
            now,
            "task.integration_stop_applied",
            task,
            json!({"task_id":task}),
        )
        .map(Some);
    };
    let (request, mut receipt) = deferred_task_edit_on(tx, &edit_id)?;
    request.definition.validate()?;
    let parent = task_summary(tx, task)?;
    let rev = parent
        .rev
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorCode::Unavailable, "Task revision limit reached"))?;
    db!(tx.execute(
        "UPDATE tasks SET rev=?2,status='ready',held_reason=NULL,prev_status=NULL,request=?3,scope=?4,kind=?5,review=?6,depends=?7,result=NULL,gate_wait=NULL,queue_ticket=0,current_attempt_id=NULL,pending='[]',pending_edit_id=NULL,updated_at=?8 WHERE id=?1 AND rev=?9",
        params![task, rev, request.definition.source_request, encode_json(&request.definition.scope)?, enum_text(request.definition.kind)?, request.definition.review.unwrap_or(parent.review), encode_json(&request.definition.depends)?, now, parent.rev],
    ));
    insert_revision(tx, task, rev, Some(parent.rev), &request.definition)?;
    if stop {
        apply_deferred_owner_stop_tx(tx, task, "ready", now)?;
    } else {
        sync_task_wait_tx(tx, task, None, now)?;
    }
    receipt.rev = rev;
    receipt.status = if stop {
        TaskStatus::Held
    } else {
        TaskStatus::Ready
    };
    receipt.held_reason = stop.then(|| "blocked:owner_stop".to_owned());
    receipt.edit_disposition = Some(eliot_core::api::TaskEditDisposition::AppliedRevision);
    finish_task_edit_receipt_tx(tx, &receipt.id, &receipt.task_id, &receipt, false)?;
    insert_task_event(
        tx,
        now,
        "task.integration_edit_applied",
        task,
        json!({"task_id":task,"edit_id":edit_id,"rev":rev}),
    )
    .map(Some)
}

fn apply_deferred_owner_stop_tx(
    tx: &Transaction<'_>,
    task: &str,
    previous: &str,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET status='held',held_reason='blocked:owner_stop',prev_status=?2,
                 held_reason_before=CASE WHEN ?2='held' THEN held_reason ELSE NULL END,
                 queue_ticket=0,pending='[]',updated_at=?3 WHERE id=?1",
        params![task, previous, now],
    ));
    sync_task_wait_tx(tx, task, Some("blocked:owner_stop"), now)
}

fn deferred_task_edit_on(
    tx: &Transaction<'_>,
    edit_id: &str,
) -> Result<(TaskEditRequest, TaskMutationResponse)> {
    #[derive(serde::Deserialize)]
    struct RetainedEdit {
        request: TaskEditRequest,
        response: TaskMutationResponse,
    }
    let raw: String = db!(tx.query_row(
        "SELECT receipt FROM task_admissions WHERE id=?1 AND method='task.edit'",
        [edit_id],
        |row| row.get(0),
    ));
    let RetainedEdit { request, response } = decode(&raw)?;
    Ok((request, response))
}

fn suppress_pending_edit_receipt_tx(
    tx: &Transaction<'_>,
    edit_id: &str,
    status: TaskStatus,
) -> Result<()> {
    let raw: String = db!(tx.query_row(
        "SELECT receipt FROM task_admissions WHERE id=?1 AND method='task.edit'",
        [edit_id],
        |row| row.get(0),
    ));
    let wrapper: Value = decode(&raw)?;
    let mut response = wrapper.get("response").cloned().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Pending Task edit wrapper is invalid",
        )
    })?;
    let task = response["task_id"]
        .as_str()
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Pending Task edit response has no Task",
            )
        })?
        .to_owned();
    response["edit_disposition"] = json!(eliot_core::api::TaskEditDisposition::SuppressedByCancel);
    response["status"] = json!(status);
    response["held_reason"] = Value::Null;
    finish_task_edit_receipt_tx(tx, edit_id, &task, &response, false)
}

pub(super) fn rebased_review_deadline(conn: &Connection, task: &str) -> Result<Option<i64>> {
    conn.prepare_cached(&format!(
        "SELECT reserved_at,ttl FROM ({REBASED_REVIEW_RESERVATIONS}) WHERE id=?1"
    ))
    .map_err(sql_error!())?
    .query_row([task], |row| {
        Ok(row.get::<_, i64>(0)?.saturating_add(row.get(1)?))
    })
    .optional()
    .map_err(sql_error!())
}

pub(super) fn record_review_decision_tx(
    tx: &Transaction<'_>,
    task: &str,
    approved: bool,
    owner_gate: bool,
    now: i64,
) -> Result<()> {
    let retain_ticket = approved
        && !owner_gate
        && rebased_review_deadline(tx, task)?.is_none_or(|deadline| now < deadline);
    db!(tx.execute(
        "UPDATE tasks SET
           counters=json_set(counters,'$.review_rejects',
               CASE WHEN ?2 THEN 0 ELSE COALESCE(json_extract(counters,'$.review_rejects'),0)+1 END),
           queue_ticket=CASE WHEN ?3 THEN queue_ticket ELSE 0 END
         WHERE id=?1 AND status='review'",
        params![task, approved, retain_ticket],
    ));
    Ok(())
}

pub(super) fn record_review_restart_tx(tx: &Transaction<'_>, task: &str) -> Result<bool> {
    let restarts: i64 = db!(tx.query_row(
        "UPDATE tasks SET queue_ticket=0,
           counters=json_set(counters,'$.aux_restarts',COALESCE(json_extract(counters,'$.aux_restarts'),0)+1)
         WHERE id=?1 AND status='review' RETURNING json_extract(counters,'$.aux_restarts')",
        [task],
        |row| row.get(0),
    ));
    Ok(restarts >= 3)
}

pub(super) fn remember_review_hold_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    db!(tx.execute("UPDATE tasks SET prev_status='review' WHERE id=?1", [task]));
    Ok(())
}

pub(super) fn write_task_plan_pending_tx(
    tx: &Transaction<'_>,
    request: &TaskPlanRequest,
    analyst_split: bool,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET plan_pending_id=?2,plan_ready=0
         WHERE id=?1 AND rev=?3 AND gen=?4 AND current_attempt_id=?5 AND status='held'
           AND plan_pending_id IS NULL
           AND ((mode='aggregate' AND held_reason='children' AND NOT ?6)
                OR (mode='direct' AND held_reason='analysis' AND json_array_length(children)=0 AND ?6))",
        params![request.task_id, request.id, request.rev, request.r#gen, request.attempt_id, analyst_split],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::Conflict,
            "A Task plan is already pending",
        ));
    }
    Ok(())
}

pub(super) fn set_task_detector_counters_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    counters: eliot_core::TaskDetectorCounters,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET counters=json_set(counters, '$.no_progress_turns',?5,
             '$.no_progress',?6,'$.stop_blocks',?7)
         WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            counters.no_progress_turns,
            counters.no_progress,
            counters.stop_blocks
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task detector scope changed",
        ));
    }
    Ok(())
}

pub(super) fn record_report_gate_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    digest: &str,
) -> Result<()> {
    let gate = json!({
        "id": ulid::Ulid::generate().to_string(),
        "kind": "accept_review",
        "to": "done",
        "rev": scope.rev,
        "gen": scope.r#gen,
        "subject": {"kind":"report","task_id":scope.task,"rev":scope.rev,"gen":scope.r#gen,"payload_digest":digest},
    });
    db!(tx.execute(
        "UPDATE tasks SET gate_wait=json_set(?4,'$.policy_rev',policy_rev,
            '$.workflow_rev',COALESCE(workflow_rev,creation_workflow_rev)),prev_status='running'
         WHERE id=?1 AND rev=?2 AND gen=?3",
        params![scope.task, scope.rev, scope.r#gen, encode_json(&gate)?],
    ));
    Ok(())
}

pub(super) fn record_aggregate_review_rejection_tx(
    tx: &Transaction<'_>,
    scope: &core::CommandScope,
) -> Result<i64> {
    tx.query_row(
        "UPDATE tasks SET counters=json_set(counters,'$.review_rejects',
            COALESCE(json_extract(counters,'$.review_rejects'),0)+1),plan_ready=0
         WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4
           AND mode='aggregate' AND status='review' AND plan_ready
         RETURNING CAST(json_extract(counters,'$.review_rejects') AS INTEGER)",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
        |row| row.get(0),
    )
    .optional()
    .map_err(sql_error!())?
    .ok_or_else(|| {
        Error::new(
            ErrorCode::StaleSubject,
            "Aggregate review is no longer current",
        )
    })
}

pub(super) fn record_review_gate_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    request: &eliot_core::api::TaskVerdictRequest,
    code_candidate: bool,
) -> Result<()> {
    let gate = json!({
        "id":request.id,
        "kind":"accept_review",
        "to":if code_candidate { "queued" } else { "done" },
        "rev":scope.rev,
        "gen":scope.r#gen,
        "subject":request.subject,
        "author_attempt_id":scope.attempt_id,
    });
    db!(tx.execute(
        "UPDATE tasks SET gate_wait=json_set(?4,'$.policy_rev',policy_rev,
            '$.workflow_rev',COALESCE(workflow_rev,creation_workflow_rev)),prev_status='review'
         WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?5 AND status='review'",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            encode_json(&gate)?,
            scope.attempt_id
        ],
    ));
    Ok(())
}

pub(super) fn record_review_owner_approval_tx(
    tx: &Transaction<'_>,
    task: &str,
    verdict_id: &str,
    decision: &core::api::TaskGateDecisionRequest,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE task_admissions SET receipt=json_set(receipt,'$.verdict.owner_approval',
           json_object('gate_id',?3,'decision_id',?4))
         WHERE id=?1 AND task_id=?2 AND method='task.verdict'
           AND json_extract(receipt,'$.verdict.gate')='accept_review'
           AND json_extract(receipt,'$.verdict.owner_approval') IS NULL",
        params![verdict_id, task, decision.gate_id, decision.id],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Review acceptance evidence changed",
        ));
    }
    Ok(())
}

/// Read the frozen result written by completion or by the assigned reviewer.
/// The older Gate records retain the same result and id without an outer view.
pub(super) fn review_task_gate_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT gate_wait FROM tasks WHERE id=?1 AND status='held'
           AND (held_reason='gate:accept_review' OR (held_reason='gate'
                AND json_extract(gate_wait,'$.subject.kind')='report'
                AND json_extract(gate_wait,'$.author_attempt_id') IS NULL))
           AND json_extract(gate_wait,'$.kind')='accept_review'
           AND json_extract(gate_wait,'$.rev')=rev AND json_extract(gate_wait,'$.gen')=gen
           AND json_extract(gate_wait,'$.workflow_rev')=COALESCE(workflow_rev,creation_workflow_rev)
           AND COALESCE(json_extract(gate_wait,'$.policy_rev'),0)=COALESCE(policy_rev,0)",
            [task],
            |row| row.get(0),
        )
        .optional());
    #[derive(serde::Deserialize)]
    struct ReviewGate {
        id: String,
        rev: i64,
        r#gen: i64,
        workflow_rev: i64,
        policy_rev: Option<i64>,
        subject: core::api::TaskVerdictSubject,
        author_attempt_id: Option<String>,
    }
    let Some(raw) = raw else { return Ok(None) };
    let gate: ReviewGate = decode(&raw)?;
    let verdict_id = gate.author_attempt_id.map(|_| gate.id.clone());
    Ok(Some(TaskGateView {
        id: gate.id,
        task_id: task.to_owned(),
        rev: gate.rev,
        r#gen: gate.r#gen,
        workflow_rev: gate.workflow_rev,
        policy_rev: gate.policy_rev.unwrap_or_default(),
        subject: TaskGateSubject::AcceptReview {
            result: gate.subject,
            verdict_id,
        },
        state: TaskGateState::Open,
    }))
}

pub(super) fn clear_review_task_gate_tx(
    tx: &Transaction<'_>,
    decision: &TaskGateDecisionRequest,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET gate_wait=NULL,prev_status=NULL WHERE id=?1
           AND json_extract(gate_wait,'$.kind')='accept_review' AND json_extract(gate_wait,'$.id')=?2",
        params![decision.task_id, decision.gate_id],
    ));
    Ok(())
}

pub(super) fn clear_task_plan_readiness_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    db!(tx.execute("UPDATE tasks SET plan_ready=0 WHERE id=?1", [task]));
    Ok(())
}

pub(super) fn record_task_manager_failure_tx(
    tx: &Transaction<'_>,
    task: &str,
    attempt: &str,
) -> Result<Option<i64>> {
    tx.query_row(
        "UPDATE tasks SET counters=json_set(counters,'$.aux_restarts',COALESCE(json_extract(counters,'$.aux_restarts'),0)+1)
         WHERE id=?1 AND current_attempt_id=?2 AND plan_pending_id IS NULL
           AND EXISTS(SELECT 1 FROM task_attempts a WHERE a.attempt_id=?2
                      AND a.status<>'stopped' AND (a.status<>'lost' OR a.native_work<>'confirmed_absent'))
         RETURNING json_extract(counters,'$.aux_restarts')",
        params![task, attempt], |row| row.get(0),
    ).optional().map_err(sql_error!())
}

pub(super) fn pin_task_workflow_tx(
    tx: &Transaction<'_>,
    task_id: &str,
    workflow_rev: i64,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET workflow_rev=?2 WHERE id=?1 AND workflow_rev IS NOT ?2",
        params![task_id, workflow_rev],
    ));
    if changed > 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task workflow pin is ambiguous",
        ));
    }
    Ok(())
}

pub(super) fn task_summary(conn: &Connection, id: &str) -> Result<TaskSummary> {
    let sql = format!("SELECT {TASK_SUMMARY_COLUMNS} FROM tasks t WHERE t.id=?1");
    conn.query_row(&sql, [id], read_summary)
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task not found"))
}

fn read_summary(row: &rusqlite::Row<'_>) -> rusqlite::Result<TaskSummary> {
    Ok(TaskSummary {
        task_id: row.get(0)?,
        rev: row.get(1)?,
        r#gen: row.get(2)?,
        status: read_enum(row, 3)?,
        held_reason: row.get(4)?,
        kind: read_enum(row, 5)?,
        mode: read_enum(row, 6)?,
        review: row.get(7)?,
        creation_workflow_rev: row.get(8)?,
        plan_ready: row.get(9)?,
        exported_rev: row.get(10)?,
        export_blocked_reason: row.get(11)?,
        project_id: row.get(12)?,
        title: None,
    })
}

fn read_enum<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> rusqlite::Result<T> {
    let name: String = row.get(column)?;
    serde_json::from_value(Value::String(name)).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Text,
            Box::new(err),
        )
    })
}

pub(super) fn enum_text(value: impl serde::Serialize) -> Result<String> {
    match serde_json::to_value(value) {
        Ok(Value::String(name)) => Ok(name),
        _ => Err(Error::new(ErrorCode::Internal, "Task enum encoding failed")),
    }
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Stored Task data is invalid"))
}

fn insert_revision(
    tx: &Transaction<'_>,
    id: &str,
    rev: i64,
    parent_rev: Option<i64>,
    definition: &TaskDefinition,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO export_pending(task_id,rev,parent_rev,definition) VALUES (?1,?2,?3,?4)",
        params![id, rev, parent_rev, encode_json(definition)?],
    ));
    Ok(())
}

pub(super) fn check_dependencies(tx: &Transaction<'_>, id: &str, depends: &[String]) -> Result<()> {
    if depends.is_empty() {
        return Ok(());
    }
    let depends = encode_json(&depends)?;
    let cycle: bool = db!(tx.query_row(
        "WITH RECURSIVE reachable(id) AS (
             SELECT value FROM json_each(?1)
             UNION SELECT dep.value FROM reachable r JOIN tasks t ON t.id=r.id JOIN json_each(t.depends) dep
         ) SELECT EXISTS(SELECT 1 FROM reachable WHERE id=?2)",
        params![depends,id], |row| row.get(0),
    ));
    if cycle {
        return Err(Error::invalid_field(
            "definition.depends",
            "Task dependencies cannot form a cycle",
        ));
    }
    let missing: Option<String> = tx.query_row(
        "SELECT d.value FROM json_each(?1) d LEFT JOIN tasks t ON t.id=d.value WHERE t.id IS NULL LIMIT 1",
        [&depends], |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    if let Some(missing) = missing {
        return Err(Error::new(
            ErrorCode::NotFound,
            format!("Dependency Task {missing} does not exist"),
        ));
    }
    Ok(())
}

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskIntentKind {
    Start,
    Stop,
    Readback,
    RevisionChanged,
}

/// Filesystem identities captured by the host before dispatch, never inferred
/// from the directory returned by an adopted Runtime.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskInstanceBinding {
    pub leaf: String,
    pub parent_identity: String,
    pub directory_identity: String,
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

use TaskDispatchState::*;

const IN_FLIGHT: &[TaskDispatchState] = &[Sending, Unknown];
const OPEN: &[TaskDispatchState] = &[Planned, Sending, Unknown];
const RECOVERABLE: &[TaskDispatchState] = &[Planned, Sending, Unknown, Applied];

impl TaskDispatchState {
    fn allows(self, next: Self) -> bool {
        match self {
            Planned => matches!(
                next,
                Sending | Refused | Unknown | Superseded | ConfirmedAbsent
            ),
            Sending | Unknown => matches!(
                next,
                Planned | Unknown | Applied | Refused | ConfirmedAbsent | Superseded
            ),
            // Remote polling can revise a start receipt. Recovery can retire
            // an acknowledged revision when its original runtime is replaced.
            Applied => matches!(next, Applied | Unknown | Refused | Superseded),
            Refused | ConfirmedAbsent | Superseded => false,
        }
    }
}

/// Only static column assignments and operation fences enter the SQL text.
/// State names come from the same enum encoding as the intent reader.
fn advance(
    tx: &Transaction<'_>,
    expected: &[TaskDispatchState],
    next: TaskDispatchState,
    columns: &'static str,
    guard: &'static str,
    values: &[&dyn rusqlite::ToSql],
) -> Result<usize> {
    if expected.is_empty() || !expected.iter().all(|prior| prior.allows(next)) {
        return Err(Error::new(
            ErrorCode::BadState,
            "Invalid Task intent transition",
        ));
    }
    let sql = format!(
        "UPDATE task_runtime_intents SET state=?{}, {columns}
         WHERE ({guard}) AND state IN (SELECT value FROM json_each(?{}))",
        values.len() + 1,
        values.len() + 2
    );
    let states = params![enum_text(next)?, encode_json(&expected)?];
    Ok(db!(tx.execute(
        &sql,
        rusqlite::params_from_iter(values.iter().chain(states))
    )))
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
    pub fn prepare_plan(&self) -> Result<TaskWipPlan<'_>> {
        let encoded = encode_json(self)?;
        decode_wip(&encoded)?;
        Ok(TaskWipPlan { wip: self, encoded })
    }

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
    /// The intent waits, with no timer, for an Owner action or a new fact.
    pub owner_wait: bool,
    pub recovery_start: Option<CommandScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_exit: Option<TaskStopProof>,
    pub changed_at_ms: i64,
}

pub(crate) fn write_runtime_receipt(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    kind: TaskIntentKind,
    prior: TaskDispatchState,
    state: &str,
    now: i64,
) -> Result<bool> {
    Ok(advance(
        tx,
        &[prior],
        read_runtime_enum(state)?,
        "updated_at=?1",
        "op_id=?2 AND scope_json=?3 AND kind=?4",
        params![now, scope.op_id, encode_json(scope)?, enum_text(kind)?],
    )? == 1)
}

impl TaskRuntimeIntent {
    pub fn initial_turn_proven_unsent(&self) -> bool {
        self.intent_kind == TaskIntentKind::Start
            && self.attempt.status == AttemptStatus::Starting
            && self.attempt.authorized_rev == self.scope.rev
            && self.initial_turn_state == Some(ConfirmedAbsent)
            && self
                .initial_turn_op_id
                .as_deref()
                .is_some_and(|op| !op.starts_with("task-turn-"))
    }

    /// An adoption replay can fence its original start before there is any
    /// Workspace or custody. Ordinary dispatch requires a prepared Workspace.
    pub fn is_unbound_restored_adoption_start(&self) -> bool {
        self.intent_kind == TaskIntentKind::Start
            && self.dispatch_state == Unknown
            && self.external_adoption.is_some()
            && self.workspace.is_none()
            && self.process_identity.is_none()
            && self.native_scope.is_none()
            && self.native_ref.is_none()
            && self.initial_turn_op_id.is_none()
            && self.attempt.native_work == NativeWorkEvidence::NotObserved
    }

    pub(super) fn check_start_qualification(
        &self,
        conn: &Connection,
        qualification: &RouteQualificationBinding,
    ) -> Result<RouteQualificationStatus> {
        definitions::check_task_start_qualification(
            conn,
            qualification,
            self.retained_resume
                .then_some(self.attempt.route_binding.process_profile_rev.as_str()),
        )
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

pub(super) fn retained_route_matches(
    previous: &RouteQualificationBinding,
    current: &RouteQualificationBinding,
) -> bool {
    let mut target = current.target.clone();
    target.executable.clone_from(&previous.target.executable);
    target == previous.target
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TaskLaunchRefusal<'a> {
    Provider(core::ProviderRestrictionKind),
    LocalRoute(core::TaskRouteWait),
    /// Bounded, redacted detail for the existing launch notification.
    Profile(&'a str),
    AdoptionProject,
    RestoredAdoption,
    /// A start without a recorded process whose sender has ended, and for
    /// which neither the Attempt's Runtime Job nor the start's Runtime journal
    /// exists. Nothing can still run or begin native work for it.
    UnspawnedStart,
    Other,
}

pub const TASK_ADOPTION_PROJECT_DRIFT: &str = "task.adoption.project_drift";

#[derive(Clone, PartialEq, Eq)]
pub enum TaskIntentWork {
    Dispatch,
    Readback,
    RecoverStart,
    ExpireClaim,
    /// The cause cannot change by itself. Keep one Owner-visible reason and
    /// no timer; an Owner action, a restart or a new fact re-evaluates it.
    AwaitOwner,
    /// Family exit was proved, but the original journal or WIP source is gone.
    /// This is a scheduling observation, never a Stop proof.
    MissingAfterExit(ProcessIdentity),
}

fn cancelled_exit_wait_on(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    kind: &str,
    process: &ProcessIdentity,
) -> Result<bool> {
    validate_process_identity(process)?;
    Ok(db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks t JOIN task_attempts a
           ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
         JOIN task_attempt_custody c ON c.task_id=t.id AND c.gen=t.gen AND c.attempt_id=a.attempt_id
         WHERE t.id=?1 AND t.gen=?2 AND a.attempt_id=?3 AND t.status='cancelled'
           AND a.status IN ('stopping','lost') AND c.stop_proof_json IS NULL
           AND c.process_identity_json=?4
           AND c.custody_namespace=(SELECT namespace FROM custody_binding WHERE singleton=1)
           AND NOT EXISTS(SELECT 1 FROM task_remote_runtimes r
               WHERE r.swarm_task_id=t.id AND r.gen=t.gen AND r.attempt_id=a.attempt_id)
           AND NOT EXISTS(SELECT 1 FROM task_runtime_intents p WHERE p.task_id=t.id AND p.gen=t.gen
               AND p.attempt_id=a.attempt_id AND p.kind='start' AND p.state IN ('planned','sending','unknown'))
           AND EXISTS(SELECT 1 FROM task_runtime_intents s WHERE s.task_id=t.id AND s.gen=t.gen
               AND s.attempt_id=a.attempt_id AND s.kind='stop' AND s.state='unknown'
               AND (?6='start' OR s.op_id=?5))
           AND EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.task_id=t.id AND i.gen=t.gen
               AND i.attempt_id=a.attempt_id AND i.kind='start' AND i.state='applied'
               AND i.source_state='open' AND (?6='stop' OR i.op_id=?5)))",
        params![scope.task, scope.r#gen, scope.attempt_id, encode_runtime_json(process)?,scope.op_id,kind],
        |r| r.get(0)
    )))
}
pub(super) fn settle_remote_start_intent_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    state: &str,
    reason: Option<&str>,
    now: i64,
) -> Result<()> {
    advance(
        tx,
        &[Sending, Unknown, Applied],
        read_runtime_enum(state)?,
        "reason=COALESCE(?1,reason),updated_at=?2",
        "op_id=?3 AND scope_json=?4 AND kind='start'",
        params![reason, now, scope.op_id, encode_json(scope)?],
    )?;
    Ok(())
}

pub(super) fn retain_remote_control_intents_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    advance(
        tx,
        OPEN,
        Unknown,
        "reason=COALESCE(reason,'remote_orphaned'),updated_at=?1",
        "task_id=?2 AND gen=?3 AND attempt_id=?4 AND kind IN ('stop','revision_changed')",
        params![now, scope.task, scope.r#gen, scope.attempt_id],
    )?;
    Ok(())
}

pub(super) fn settle_remote_control_intents_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    stop_proven: bool,
    now: i64,
) -> Result<()> {
    for (kind, next) in [("revision_changed", Superseded), ("stop", ConfirmedAbsent)] {
        if kind == "stop" && !stop_proven {
            continue;
        }
        advance(
            tx,
            OPEN,
            next,
            "updated_at=?1",
            "task_id=?2 AND gen=?3 AND attempt_id=?4 AND kind=?5",
            params![now, scope.task, scope.r#gen, scope.attempt_id, kind],
        )?;
    }
    Ok(())
}

// Cancellation revokes sends that have not started, including on replay of a
// stored child plan. Stop and readback still own custody.
pub(super) fn supersede_cancelled_task_dispatches_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<()> {
    advance(
        tx,
        &[Planned],
        Superseded,
        "updated_at=?1",
        "task_id=?2 AND kind IN ('start','revision_changed')
         AND EXISTS (SELECT 1 FROM tasks WHERE id=?2 AND status='cancelled')",
        params![now, task],
    )?;
    Ok(())
}

pub(super) fn insert_task_intent_tx(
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

pub(super) fn supersede_unsent_task_commands(
    tx: &Transaction<'_>,
    attempt: &TaskAttempt,
    now: i64,
) -> Result<()> {
    supersede_dispatches_tx(tx, attempt, Some(attempt.authorized_rev), now)
}

pub(super) fn supersede_paused_task_commands_tx(
    tx: &Transaction<'_>,
    attempt: &TaskAttempt,
    now: i64,
) -> Result<()> {
    supersede_dispatches_tx(tx, attempt, None, now)
}

fn supersede_dispatches_tx(
    tx: &Transaction<'_>,
    attempt: &TaskAttempt,
    before: Option<i64>,
    now: i64,
) -> Result<()> {
    advance(
        tx,
        &[Planned],
        Superseded,
        "updated_at=?1",
        "task_id=?2 AND gen=?3 AND attempt_id=?4 AND (?5 IS NULL OR rev<?5)
         AND kind IN ('start','revision_changed')",
        params![now, attempt.task, attempt.r#gen, attempt.id, before],
    )?;
    let owner = core::ExecutionScope::TaskAttempt {
        task_id: attempt.task.clone(),
        r#gen: attempt.r#gen,
        attempt_id: attempt.id.clone(),
    };
    corrections::supersede_stored_corrections_tx(tx, &owner, before)
}

pub(crate) fn record_task_source_cursor_tx(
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

pub(super) fn settle_task_stop_on(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    wip: Option<String>,
    now: i64,
) -> Result<()> {
    // Recovery may prove exit before a planned Stop ever needed I/O.
    if begin_task_stop_on(tx, scope, now)?.is_none()
        || !NativeOperation::task(tx, scope, TaskIntentKind::Stop)?.transition(
            tx,
            CommandState::Applied,
            now,
        )?
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "Task recovery lost its Stop receipt",
        ));
    }
    if let Some(wip) = wip {
        db!(tx.execute(
            "UPDATE task_runtime_intents SET wip_json=?2 WHERE op_id=?1",
            params![scope.op_id, wip]
        ));
    }
    close_pending_on(
        tx,
        scope,
        TaskIntentKind::Readback,
        CommandState::Rejected,
        now,
    )?;
    close_pending_on(tx, scope, TaskIntentKind::Start, CommandState::Failed, now)
}

/// Retain drain evidence with the original start in the Stop transaction.
pub(super) fn record_drained_task_instance_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    start: &CommandScope,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_runtime_intents SET instance_drained=1
         WHERE op_id=?1 AND scope_json=?2 AND kind='start'
           AND instance_binding IS NOT NULL AND instance_drained=0
           AND EXISTS (
               SELECT 1 FROM task_attempt_custody c JOIN custody_binding b ON b.singleton=1
               WHERE c.task_id=?3 AND c.gen=?4 AND c.attempt_id=?5
                 AND c.custody_namespace=b.namespace)",
        params![
            start.op_id,
            encode_json(start)?,
            scope.task,
            scope.r#gen,
            scope.attempt_id
        ],
    ));
    Ok(())
}

// Runtime intents already retain their operation reason. Keep retry metadata
// alongside it so the original digest and once-per-intent notice survive boot.
#[derive(Default, Serialize, Deserialize)]
pub(super) struct TaskIntentReason {
    pub(super) reason: Option<String>,
    pub(super) wait: Option<TaskIntentWait>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) revision_input: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) recovery_exit: Option<TaskStopProof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) analysis_packet_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) analysis_repair_pending: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) corrections: Vec<corrections::CorrectionDelivery>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    unsent_turns: std::collections::BTreeMap<String, InitialTurnProof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) retry_turn: Option<RetryInitialTurn>,
}

#[derive(Serialize, Deserialize)]
struct InitialTurnProof {
    runtime_id: Option<String>,
    digest: [u8; 32],
}

#[derive(Serialize, Deserialize)]
pub(super) struct RetryInitialTurn {
    pub(super) dispatch_id: String,
    proof: InitialTurnProof,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) applied: bool,
}

pub(super) fn task_intent_reason_on(conn: &Connection, op_id: &str) -> Result<TaskIntentReason> {
    TaskIntentReason::read(db!(conn.query_row(
        "SELECT reason FROM task_runtime_intents WHERE op_id=?1",
        [op_id],
        |row| row.get(0),
    )))
}

pub(super) fn matches_revision_turn_dispatch(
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
pub(super) struct TaskIntentWait {
    pub(super) detail: String,
    failures: u32,
    pub(super) retry_at_ms: i64,
    #[serde(default)]
    pub(super) recover_start: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) workspace_base: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) infra_probe_failures: Option<u32>,
    #[serde(default)]
    expire_at_ms: Option<i64>,
    /// No timer: the intent waits for an Owner action or a new fact.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) owner_wait: bool,
}

impl TaskIntentReason {
    pub(super) fn read(raw: Option<String>) -> Result<Self> {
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

pub(super) fn write_task_intent_reason_tx(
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

impl Store {
    /// Re-arm an unconfirmed legacy revision. No adapter answers the old
    /// revision RPC, so absence is the only outcome: a current revision
    /// returns to `planned` for the correction path, an obsolete one retires.
    pub fn settle_task_revision(
        &mut self,
        request: &eliot_core::TaskRevisionChangedParams,
        now: i64,
    ) -> Result<()> {
        request.validate()?;
        self.task_write(|tx| {
            let scope_json = encode_runtime_json(&request.scope)?;
            let row: Option<(String, Option<String>)> = tx
                .query_row(
                    "SELECT kind,reason FROM task_runtime_intents
                         WHERE op_id=?1 AND scope_json=?2",
                    params![request.scope.op_id, scope_json],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            let Some((kind, reason)) = row else {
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
                        && matches!(state.status, TaskStatus::Running | TaskStatus::Claimed)
                });
            advance(
                tx,
                IN_FLIGHT,
                if current { Planned } else { Superseded },
                "updated_at=?1",
                "op_id=?2 AND kind='revision_changed' AND scope_json=?3",
                params![now, request.scope.op_id, scope_json],
            )?;
            Ok(())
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
                let mut reason = TaskIntentReason::read(reason)?;
                let (work, missing) = match work {
                    TaskIntentWork::MissingAfterExit(process) => {
                        let missing = matches!((kind.as_str(),state.as_str()), ("start","applied") | ("stop","unknown"))
                            && cancelled_exit_wait_on(tx,scope,&kind,&process)?;
                        let work = if kind == "start" { TaskIntentWork::RecoverStart } else { TaskIntentWork::Readback };
                        (work, missing)
                    }
                    work => (work,false),
                };
                let owner_wait = missing || work == TaskIntentWork::AwaitOwner;
                let unchanged = owner_wait
                    && reason
                        .wait
                        .as_ref()
                        .is_some_and(|wait| wait.owner_wait && wait.detail == detail);
                if unchanged && !missing {
                    return Ok(Vec::new());
                }
                let failures = reason.wait.as_ref().map_or(0, |wait| wait.failures);
                let mut events = Vec::new();
                let recover_start = work == TaskIntentWork::RecoverStart
                    || reason.wait.as_ref().is_some_and(|wait| wait.recover_start);
                let previous_expiry = reason.wait.as_ref().and_then(|wait| wait.expire_at_ms);
                // The same unproven cause waits longer each time; a new fact
                // (process exit, restart, owner action) wakes the intent.
                // Leave an unchanged operation due: the controller fences this
                // exact key until a newer Task fact, and reopens it on boot.
                let retry_at_ms = if missing { now } else {
                    now.saturating_add((2_000_i64 << failures.min(4)).min(30_000))
                };
                reason.wait = Some(TaskIntentWait {
                    detail: detail.to_owned(),
                    failures: failures.saturating_add(1),
                    retry_at_ms,
                    recover_start,
                    workspace_base: false,
                    infra_probe_failures: None,
                    expire_at_ms: if work == TaskIntentWork::ExpireClaim {
                        Some(retry_at_ms)
                    } else {
                        previous_expiry
                    },
                    owner_wait,
                });
                let readback = work == TaskIntentWork::Readback && state == "sending";
                if readback && kind == "revision_changed" {
                    advance(tx, &[Sending], Unknown, "reason=?2,updated_at=?3",
                        "op_id=?1 AND kind='revision_changed'",
                        params![scope.op_id, encode_runtime_json(&reason)?, now])?;
                } else if !unchanged {
                    if readback {
                        NativeOperation::task(tx, scope, read_runtime_enum(&kind)?)?.transition(tx, CommandState::Unknown, now)?;
                    }
                    db!(tx.execute(
                        "UPDATE task_runtime_intents SET reason=?2,updated_at=?3 WHERE op_id=?1",
                        params![scope.op_id, encode_runtime_json(&reason)?, now],
                    ));
                }
                if owner_wait || work == TaskIntentWork::RecoverStart || kind == "stop" {
                    // A distinct custody failure may already require Owner intervention.
                    if db!(tx.query_row(
                        "SELECT json_extract(counters,?2) IS NOT NULL FROM tasks WHERE id=?1",
                        params![scope.task, format!("$.waits.\"{}\".value.owner_action", task_custody_wait_thread(scope))],
                        |row| row.get::<_,bool>(0),
                    )) {
                        return Ok(events);
                    }
                    // The two operations share one notice, not one deadline.
                    // A newly parked operation must not hide a timed sibling.
                    crate::tasks::sync_task_notice_tx(
                        tx,
                        &task_custody_wait_thread(scope),
                        Some(&if missing {
                            let (sibling, other): (Option<i64>, Option<String>) = db!(tx.query_row(
                                &format!("{TASK_RUNTIME_DISPATCH}
                                  SELECT MIN(CASE WHEN parked IS NOT 1 THEN deadline END),
                                         MIN(CASE WHEN parked IS 1 THEN detail END)
                                  FROM (SELECT d.deadline,
                                          CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.wait.owner_wait') END parked,
                                          CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.wait.detail') END detail
                                        FROM dispatch d JOIN task_runtime_intents i ON i.op_id=d.op_id
                                        WHERE d.op_id<>?1 AND d.task_id=?3 AND i.gen=?4 AND i.attempt_id=?5
                                          AND d.kind IN ('start','stop'))"),
                                params![scope.op_id,"{}",scope.task,scope.r#gen,scope.attempt_id],
                                |row|Ok((row.get(0)?, row.get(1)?))));
                            // Preserve both observations in Stop/Start order,
                            // independent of the order of boot recovery.
                            let cause = match other.as_deref() {
                                Some(other) if other != detail && kind == "start" => format!("{other}. {detail}"),
                                Some(other) if other != detail => format!("{detail}. {other}"),
                                _ => detail.to_owned(),
                            };
                            core::api::OwnerWait {
                                reason: "task_custody_unproven".into(),
                                next_step: format!("{cause}. Restore the original evidence and restart Swarm. This cancelled Attempt remains reserved. Swarm rechecks on restart or a new Task fact."),
                                next_at_ms: sibling,
                                owner_action: None,
                            }
                        } else if owner_wait {
                            core::api::OwnerWait {
                                reason: "task_custody_unproven".into(),
                                next_step: format!("{detail}. No evidence left can prove that this start did no native work, so Swarm does not recheck it by itself. It waits for an Owner decision on this exact Attempt or for a new fact. Its Workspace and capacity stay reserved until custody closes."),
                                next_at_ms: None,
                                owner_action: None,
                            }
                        } else {
                            core::api::OwnerWait {
                                reason: "task_custody_unproven".into(),
                                next_step: "Swarm will recheck the exact Attempt, including retained native history when available. Its Workspace and capacity stay reserved until custody closes.".into(),
                                next_at_ms: Some(retry_at_ms),
                                owner_action: None,
                            }
                        }),
                        now,
                    )?;
                    return Ok(events);
                }
                if failures != 0 {
                    return Ok(events);
                }
                let message = format!("{detail}. Swarm will recheck eligible operations and keep the Workspace reserved while custody is uncertain.");
                events.push(insert_task_event(
                    tx,
                    now,
                    "x.user.notify",
                    &scope.task,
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
            let Some((pending_scope, pending_operation)) =
                source::pending_task_revision_input_on(tx, runtime)?
            else {
                return Ok(false);
            };
            if pending_scope != *scope
                || pending_operation != operation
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
                        && matches!(
                            attempt.status,
                            AttemptStatus::Starting | AttemptStatus::Running
                        )
                });
            let intent = runtime::load_task_runtime_intent_on(tx, scope)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task revision intent missing"))?;
            let logical_id = format!("task-turn-{}", scope.op_id);
            if !NativeOperation::TaskInput(&intent, &logical_id).advance(
                tx,
                CommandState::Rejected,
                previous.as_deref(),
                None,
                now,
            )? {
                return Ok(false);
            }
            advance(
                tx,
                IN_FLIGHT,
                if replan { Planned } else { Superseded },
                "updated_at=?1",
                "op_id=?2",
                params![now, scope.op_id],
            )?;
            reason.wait = None;
            write_task_intent_reason_tx(tx, &scope.op_id, &reason)?;
            corrections::release_unsent_task_corrections_tx(tx, scope, operation)?;
            Ok(true)
        })
    }

    /// Bind the digest of the runtime-only Attempt credential to its dispatched start.
    /// The credential value never crosses the Store boundary.
    pub fn bind_task_credential(
        &mut self,
        scope: &CommandScope,
        digest: &str,
        instance: Option<&TaskInstanceBinding>,
    ) -> Result<()> {
        validate_task_credential_digest(digest)?;
        let instance_json = instance.map(encode_json).transpose()?;
        let scope_json = encode_json(scope)?;
        self.task_write(|tx| {
            require_current_task_scope_on(tx, scope)?;
            let intent = tx
                .query_row(
                    "SELECT kind,state,scope_json,credential_digest,instance_binding
                     FROM task_runtime_intents WHERE op_id=?1",
                    [&scope.op_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<String>>(3)?,
                            row.get::<_, Option<String>>(4)?,
                        ))
                    },
                )
                .optional()
                .map_err(sql_error!())?;
            let Some((kind, state, retained_scope, retained_digest, retained_instance)) = intent
            else {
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
            if retained_instance.is_some() && retained_instance != instance_json {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task start already owns a different plugin instance",
                ));
            }
            if let Some(retained_digest) = retained_digest {
                if retained_digest == digest && retained_instance == instance_json {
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
                "UPDATE task_runtime_intents SET credential_digest=?2,instance_binding=?3
                 WHERE op_id=?1 AND credential_digest IS NULL",
                params![scope.op_id, digest, instance_json],
            ));
            Ok(())
        })
    }

    /// Exact original start receipt. Old starts intentionally have no binding.
    pub fn task_instance_binding(
        &self,
        scope: &CommandScope,
    ) -> Result<Option<TaskInstanceBinding>> {
        self.ensure_committed_reads()?;
        let body: Option<String> = self
            .connection
            .query_row(
                "SELECT instance_binding FROM task_runtime_intents
                 WHERE op_id=?1 AND scope_json=?2 AND kind='start'",
                params![scope.op_id, encode_json(scope)?],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .flatten();
        body.as_deref().map(decode_runtime_json).transpose()
    }

    /// Boot/lag recovery only reads the sparse set of drained receipts.
    /// The normal path reads one Task after its terminal or Stop event.
    pub fn retired_task_instances(
        &self,
        task: Option<&str>,
    ) -> Result<Vec<(CommandScope, TaskInstanceBinding)>> {
        self.ensure_committed_reads()?;
        let predicate = if task.is_some() {
            "AND i.task_id=?1"
        } else {
            ""
        };
        let sql = format!(
            "SELECT i.scope_json,i.instance_binding
             FROM task_runtime_intents i INDEXED BY task_instance_drained
             JOIN tasks t ON t.id=i.task_id
             WHERE i.instance_drained=1 AND t.status IN ('done','cancelled') {predicate}"
        );
        let mut stmt = db!(self.connection.prepare(&sql));
        let mut rows = db!(stmt.query(rusqlite::params_from_iter(task)));
        let mut ready = Vec::new();
        while let Some(row) = db!(rows.next()) {
            ready.push((
                decode_runtime_json(&db!(row.get::<_, String>(0)))?,
                decode_runtime_json(&db!(row.get::<_, String>(1)))?,
            ));
        }
        Ok(ready)
    }

    pub fn settle_task_instance_removal(
        &mut self,
        start: &CommandScope,
        binding: &TaskInstanceBinding,
    ) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE task_runtime_intents SET instance_drained=0,instance_binding=NULL
                 WHERE op_id=?1 AND scope_json=?2 AND instance_binding=?3 AND instance_drained=1",
                params![start.op_id, encode_json(start)?, encode_json(binding)?],
            ));
            Ok(())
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
            {
                return Ok(None);
            }
            let revision_input = intent.intent_kind == TaskIntentKind::RevisionChanged
                && intent.dispatch_state == Planned;
            let boundary = if revision_input {
                match task_terminal_turn_binding(tx, scope) {
                    Ok(boundary) => Some(boundary),
                    Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => {
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            let command_allowed = match intent.intent_kind {
                TaskIntentKind::Start => {
                    intent.dispatch_state == Applied
                        && task_source_runtime_on(tx, scope)?.as_ref() == Some(scope)
                        && intent
                            .attempt
                            .role
                            .matches_task(state.status, state.held_reason.as_deref())
                        && intent.attempt.status == AttemptStatus::Starting
                }
                TaskIntentKind::RevisionChanged => {
                    (revision_input || intent.dispatch_state == Applied)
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
            let retry = intent.initial_turn_state == Some(ConfirmedAbsent);
            let dispatch_id = if retry && revision_turn {
                Ulid::generate().to_string()
            } else {
                turn_op_id.to_owned()
            };
            if intent.attempt.role == AttemptRole::Manager {
                require_task_manager_authority(tx, &scope.task, &scope.attempt_id)?;
            }
            if provider_holds::task_route_hold_on(tx, &intent.attempt.route_binding, Some(scope))?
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
            if !NativeOperation::TaskInput(&intent, turn_op_id).advance(
                tx,
                CommandState::Dispatched,
                None,
                None,
                now,
            )? {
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
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task correction has no open Runtime",
                        )
                    })?;
                    reason.revision_input = true;
                    reason.previous_turn_id.clone_from(&input.previous_turn_id);
                    advance(
                        tx,
                        &[Planned],
                        Sending,
                        "source_runtime_id=?1,updated_at=?2",
                        "op_id=?3 AND kind='revision_changed'",
                        params![runtime.op_id, now, scope.op_id],
                    )?;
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
                let (next, previous) = if not_dispatched {
                    (CommandState::Rejected, input.previous_turn_id.as_deref())
                } else {
                    (CommandState::Unknown, None)
                };
                if !NativeOperation::TaskInput(&intent, &logical_id).advance(tx, next, previous, None, now)? {
                    return Ok(false);
                }
                if intent.revision_input_operation.is_some() {
                    let next = if !not_dispatched {
                        Unknown
                    } else if db!(tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM tasks t JOIN task_runtime_intents i
                            ON t.id=i.task_id AND t.rev=i.rev AND t.gen=i.gen AND t.current_attempt_id=i.attempt_id
                            WHERE i.op_id=?1)", [&scope.op_id], |row| row.get::<_, bool>(0),
                    )) {
                        Planned
                    } else {
                        Superseded
                    };
                    advance(tx, IN_FLIGHT, next, "updated_at=?1", "op_id=?2", params![now, scope.op_id])?;
                }
                if not_dispatched {
                    corrections::release_unsent_task_corrections_tx(tx, scope, turn_op_id)?;
                    let mut reason = task_intent_reason_on(tx, &scope.op_id)?;
                    reason.unsent_turns.insert(turn_op_id.to_owned(), initial_turn_proof_on(tx, input)?);
                    write_task_intent_reason_tx(tx, &scope.op_id, &reason)?;
                }
                Ok(true)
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

    /// Freeze the exact scanner-approved commit before referencing it in
    /// Git. A retry can only publish this same object.
    pub fn plan_task_wip(
        &mut self,
        start: &CommandScope,
        identity: &ProcessIdentity,
        plan: TaskWipPlan<'_>,
    ) -> Result<()> {
        self.ensure_task_control_durable()?;
        let TaskWipPlan { wip, encoded } = plan;
        self.task_write(|tx| {
            let (latest, retained) = wip_start_on(tx, start)?;
            let (process, workspace): (Option<String>, Option<String>) = db!(tx.query_row(
                "SELECT c.process_identity_json,c.workspace_json FROM task_custody_with_workspace c
                 JOIN task_attempts a USING(task_id,gen,attempt_id)
                 WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3 AND a.role='executor'
                   AND c.workspace_ready AND c.workspace_state='ready'",
                params![start.task, start.r#gen, start.attempt_id],
                |row| Ok((row.get(0)?,row.get(1)?)),
            ).optional())
            .unwrap_or_default();
            let process: Option<ProcessIdentity> =
                process.as_deref().map(decode_runtime_json).transpose()?;
            let workspace: Option<TaskWorkspaceReadback> =
                workspace.as_deref().map(decode_runtime_json).transpose()?;
            if latest != *start
                || process.as_ref() != Some(identity)
                || !workspace.is_some_and(|workspace| {
                    workspace
                        .handoff
                        .as_ref()
                        .map_or(&workspace.preparation.base_oid, |handoff| {
                            &handoff.comparison_base
                        })
                        == &wip.scan.base
                })
                || retained.as_ref().is_some_and(|value| value != wip)
            {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Task WIP plan no longer owns this writer",
                ));
            }
            db!(tx.execute(
                "UPDATE task_runtime_intents SET wip_json=?2 WHERE op_id=?1 AND wip_json IS NULL",
                params![start.op_id, encoded],
            ));
            Ok(())
        })
    }
}

pub(super) fn settle_intent_budget_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    receipt_seq: i64,
    unresolved: bool,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE task_runtime_intents SET budget_terminal_seq=?2,budget_unknown_usd=?3
         WHERE op_id=?1 AND COALESCE(budget_terminal_seq,0)<=?2",
        params![scope.op_id, receipt_seq, unresolved],
    ));
    Ok(())
}

pub(super) fn apply_revision_input_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    advance(
        tx,
        IN_FLIGHT,
        Applied,
        "updated_at=?1",
        "op_id=?2",
        params![now, scope.op_id],
    )?;
    Ok(())
}

pub(super) fn clear_refused_budget_tx(tx: &Transaction<'_>, scope: &CommandScope) -> Result<()> {
    db!(tx.execute(
                    "UPDATE task_runtime_intents SET budget_wall_ms=NULL WHERE op_id=?1 AND budget_terminal_seq IS NULL",
                    [&scope.op_id],
                ));
    Ok(())
}

pub(super) fn supersede_recovered_revisions_tx(
    tx: &Transaction<'_>,
    start: &CommandScope,
    now: i64,
) -> Result<()> {
    advance(
        tx,
        RECOVERABLE,
        Superseded,
        "updated_at=?1",
        "task_id=?2 AND gen=?3 AND attempt_id=?4 AND kind='revision_changed'",
        params![now, start.task, start.r#gen, start.attempt_id],
    )?;
    Ok(())
}

pub(super) fn retain_adopted_start_tx(
    tx: &Transaction<'_>,
    start_id: &str,
    request: &TaskAdoptRequest,
    attempt_id: &str,
    now: i64,
) -> Result<()> {
    let changed = advance(
        tx,
        RECOVERABLE,
        Unknown,
        "updated_at=?1",
        "op_id=?2 AND task_id=?3 AND gen=?4 AND attempt_id=?5 AND kind='start'",
        params![now, start_id, request.id, 1, attempt_id],
    )?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Restored Task adoption has no original start intent",
        ));
    }
    Ok(())
}

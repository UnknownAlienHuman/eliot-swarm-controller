use super::*;
use eliot_core::{TASK_REMOTE_INPUT_WAIT, TaskExecutionEvent};

const REMOTE_PROVIDER_POLL: &str = "rr.terminal_id IS NULL OR (rr.state_class='terminal_ok' AND rr.result_oid IS NULL AND rr.orphan=0)";

// Enable only after the rollback release can apply Start when a session is
// first bound to an already-retained provider Task ID.
const REMOTE_PARTIAL_START_WRITES_ENABLED: bool = false;

// An older daemon can settle the Attempt without lifting the newer input hold.
const REMOTE_INPUT_TERMINAL_HOLD: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    JOIN task_remote_runtimes rr ON rr.swarm_task_id=t.id AND rr.rev=t.rev AND rr.gen=t.gen
       AND rr.attempt_id=a.attempt_id AND rr.rev=a.authorized_rev
    WHERE t.status='held' AND t.held_reason=?1 AND rr.terminal_id IS NOT NULL
      AND a.status='stopped' AND a.role='executor' AND a.native_work='observed'";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteProviderStateClass {
    Active,
    WaitingInput,
    TerminalOk,
    TerminalFail,
    TerminalCancel,
    Unknown,
}

impl RemoteProviderStateClass {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::WaitingInput => "waiting_input",
            Self::TerminalOk => "terminal_ok",
            Self::TerminalFail => "terminal_fail",
            Self::TerminalCancel => "terminal_cancel",
            Self::Unknown => "unknown",
        }
    }

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "active" => Ok(Self::Active),
            "waiting_input" => Ok(Self::WaitingInput),
            "terminal_ok" => Ok(Self::TerminalOk),
            "terminal_fail" => Ok(Self::TerminalFail),
            "terminal_cancel" => Ok(Self::TerminalCancel),
            "unknown" => Ok(Self::Unknown),
            _ => Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Remote Task Runtime has an invalid provider state class",
            )),
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::TerminalOk | Self::TerminalFail | Self::TerminalCancel
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRemoteRuntime {
    pub scope: CommandScope,
    pub vendor: String,
    pub repository_owner: String,
    pub repository_name: String,
    pub repository_id: u64,
    pub forge_binding: String,
    pub account_id: String,
    pub launch_marker: String,
    pub task_id: Option<String>,
    pub session_id: Option<String>,
    pub poll_cursor: i64,
    pub last_observation: Option<String>,
    pub provider_state: Option<String>,
    pub state_class: RemoteProviderStateClass,
    pub orphan: bool,
    pub orphan_reason: Option<String>,
    pub terminal_id: Option<String>,
    pub next_poll_at_ms: i64,
    pub result_branch: Option<String>,
    pub result_oid: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRemoteImportBinding {
    pub runtime: TaskRemoteRuntime,
    pub branch: String,
    pub oid: String,
}

impl Store {
    /// Commits the original scoped start as sending before the provider POST.
    /// The repo, forge configuration binding and LaunchMarker are immutable.
    #[allow(
        clippy::too_many_arguments,
        reason = "The arguments are the frozen remote start authority."
    )]
    pub fn begin_remote_task_start(
        &mut self,
        scope: &CommandScope,
        qualification: &RouteQualificationBinding,
        vendor: &str,
        repository_owner: &str,
        repository_name: &str,
        repository_id: u64,
        forge_binding: &str,
        launch_marker: &str,
        now: i64,
    ) -> Result<bool> {
        scope.validate()?;
        validate_remote_text(vendor, 96, "provider")?;
        validate_remote_text(repository_owner, 100, "repository owner")?;
        validate_remote_text(repository_name, 100, "repository name")?;
        validate_remote_text(forge_binding, 128, "forge binding")?;
        if forge_binding.len() != 64
            || !forge_binding
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid forge configuration binding",
            ));
        }
        if repository_id == 0 || repository_id > i64::MAX as u64 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid remote repository identity",
            ));
        }

        let executable = qualification.target.executable.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Qualified remote adapter executable evidence is missing",
            )
        })?;
        self.task_write(|tx| {
            let Some(intent) = super::runtime::load_task_runtime_intent_on(tx, scope)? else {
                return Ok(false);
            };
            if intent.intent_kind != TaskIntentKind::Start
                || intent.dispatch_state != TaskDispatchState::Planned
                || intent.attempt.status != AttemptStatus::Starting
                || intent.attempt.role != AttemptRole::Executor
                || intent.attempt.route_binding.harness != "copilot"
                || intent.scope != *scope
            {
                return Ok(false);
            }
            scope.validate_for(&intent.attempt)?;
            let role = enum_text(intent.attempt.role)?;
            let expected_marker = format!(
                "swarm:{}:r{}:g{}:{}:{}",
                scope.task, scope.rev, scope.r#gen, role, scope.attempt_id
            );
            if launch_marker != expected_marker {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Remote LaunchMarker does not match its Task Attempt scope",
                ));
            }
            if !super::runtime::begin_task_start_tx(tx, &intent, qualification, executable, now)? {
                return Ok(false);
            }
            db!(tx.execute(
                "INSERT INTO task_remote_runtimes
                   (op_id,swarm_task_id,rev,gen,attempt_id,scope_json,vendor,repository_owner,
                    repository_name,repository_id,forge_binding,account_id,launch_marker,
                    state_class,next_poll_at_ms,created_at_ms,updated_at_ms)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,'unknown',?14,?15,?15)",
                params![scope.op_id,scope.task,scope.rev,scope.r#gen,scope.attempt_id,encode_json(scope)?,
                vendor,repository_owner,repository_name,repository_id as i64,forge_binding,
                    intent.attempt.route_binding.account_id,launch_marker,now,now],
            ));
            insert_daemon_event(tx,now,"task.remote_start_sending","task",None,None,
                json!({"swarm_task_id":scope.task,"scope":scope,"launch_marker":launch_marker,"vendor":vendor,
                    "repository_owner":repository_owner,"repository_name":repository_name,
                    "repository_id":repository_id}))?;
            Ok(true)
        })
    }

    pub fn task_remote_runtime(&self, scope: &CommandScope) -> Result<Option<TaskRemoteRuntime>> {
        self.ensure_committed_reads()?;
        scope.validate()?;
        load_remote_runtime_on(&self.connection, scope)
    }

    pub fn remote_task_start_for_attempt(
        &self,
        task_id: &str,
        generation: i64,
        attempt_id: &str,
    ) -> Result<Option<TaskRemoteRuntime>> {
        self.ensure_committed_reads()?;
        let scope = self
            .connection
            .query_row(
                "SELECT scope_json FROM task_remote_runtimes
                 WHERE swarm_task_id=?1 AND gen=?2 AND attempt_id=?3 ORDER BY rev DESC LIMIT 1",
                params![task_id, generation, attempt_id],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error!())?;
        scope
            .map(|scope| {
                let scope: CommandScope =
                    serde_json::from_value(decode_json(&scope)?).map_err(|_| {
                        Error::new(ErrorCode::SourceIntegrity, "Remote scope is invalid")
                    })?;
                load_remote_runtime_on(&self.connection, &scope)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Remote Runtime binding disappeared",
                    )
                })
            })
            .transpose()
    }

    pub fn due_remote_task_runtimes(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<TaskRemoteRuntime>> {
        self.ensure_committed_reads()?;
        if limit == 0 || limit > MAX_PAGE_ENTRIES {
            return Err(Error::invalid_field(
                "limit",
                "Remote Task Runtime page size",
            ));
        }
        let mut statement = self.connection.prepare(&format!(
            "SELECT scope_json FROM (
                SELECT scope_json,next_poll_at_ms,op_id FROM task_remote_runtimes rr
                WHERE ({REMOTE_PROVIDER_POLL}) AND next_poll_at_ms<=?2
                UNION ALL SELECT rr.scope_json,rr.next_poll_at_ms,rr.op_id {REMOTE_INPUT_TERMINAL_HOLD}
                AND NOT ({REMOTE_PROVIDER_POLL}) AND rr.next_poll_at_ms<=?2
             )
             ORDER BY next_poll_at_ms,op_id LIMIT ?3",
        )).map_err(sql_error!())?;
        let scopes = statement
            .query_map(params![TASK_REMOTE_INPUT_WAIT, now, limit as i64], |row| {
                row.get::<_, String>(0)
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        scopes
            .iter()
            .map(|scope| {
                let scope: CommandScope =
                    serde_json::from_value(decode_json(scope)?).map_err(|_| {
                        Error::new(ErrorCode::SourceIntegrity, "Remote scope is invalid")
                    })?;
                load_remote_runtime_on(&self.connection, &scope)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Due Remote Runtime binding disappeared",
                    )
                })
            })
            .collect()
    }

    pub fn next_remote_task_runtime(
        &self,
        task_id: &str,
        now: i64,
    ) -> Result<Option<TaskRemoteRuntime>> {
        self.ensure_committed_reads()?;
        let scope = self.connection.query_row(
            &format!("SELECT scope_json FROM (
                SELECT scope_json,next_poll_at_ms,op_id FROM task_remote_runtimes rr
                WHERE ({REMOTE_PROVIDER_POLL}) AND swarm_task_id=?2 AND next_poll_at_ms<=?3
                UNION ALL SELECT rr.scope_json,rr.next_poll_at_ms,rr.op_id {REMOTE_INPUT_TERMINAL_HOLD}
                AND NOT ({REMOTE_PROVIDER_POLL}) AND t.id=?2 AND rr.next_poll_at_ms<=?3
             )
             ORDER BY next_poll_at_ms,op_id LIMIT 1"),
            params![TASK_REMOTE_INPUT_WAIT,task_id,now], |row| row.get::<_, String>(0),
        ).optional().map_err(sql_error!())?;
        let Some(scope) = scope else { return Ok(None) };
        let scope: CommandScope = serde_json::from_value(decode_json(&scope)?)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Remote scope is invalid"))?;
        load_remote_runtime_on(&self.connection, &scope)
    }

    pub fn reconcile_remote_input_terminal(
        &mut self,
        scope: &CommandScope,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| {
            let Some(runtime) = load_remote_runtime_on(tx, scope)? else {
                return Ok(Change {
                    value: false,
                    events: Vec::new(),
                });
            };
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if runtime.terminal_id.is_none()
                || !runtime.state_class.is_terminal()
                || scope.rev != state.rev
                || state.status != TaskStatus::Held
                || state.held_reason.as_deref() != Some(TASK_REMOTE_INPUT_WAIT)
                || !state.current_attempt.as_ref().is_some_and(|attempt| {
                    remote_scope_matches_attempt(scope, attempt)
                        && attempt.status == AttemptStatus::Stopped
                })
            {
                return Ok(Change {
                    value: false,
                    events: Vec::new(),
                });
            }
            let events =
                apply_remote_terminal_task_tx(tx, &state, &runtime, runtime.state_class, now)?;
            Ok(Change {
                value: true,
                events,
            })
        })
    }

    pub fn next_task_remote_import(
        &self,
        task_id: &str,
        now: i64,
    ) -> Result<Option<TaskRemoteRuntime>> {
        self.ensure_committed_reads()?;
        let scope = self
            .connection
            .query_row(
                "SELECT rr.scope_json FROM task_remote_runtimes rr
             JOIN tasks t ON t.id=rr.swarm_task_id
             WHERE t.id=?1 AND t.result IS NULL AND rr.next_poll_at_ms<=?2
               AND (t.status='running' OR (t.status='held' AND t.held_reason='infra:cloud_import'))
               AND rr.terminal_id IS NOT NULL AND rr.state_class='terminal_ok'
               AND rr.orphan=0 AND rr.result_branch IS NOT NULL AND rr.result_oid IS NOT NULL
               AND t.rev=rr.rev AND t.gen=rr.gen AND t.current_attempt_id=rr.attempt_id
             ORDER BY rr.rev DESC,rr.op_id DESC LIMIT 1",
                params![task_id, now],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some(scope) = scope else { return Ok(None) };
        let scope: CommandScope = serde_json::from_value(decode_json(&scope)?)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Remote scope is invalid"))?;
        load_remote_runtime_on(&self.connection, &scope)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The fields are one provider observation bound to the original scope."
    )]
    pub fn record_remote_task_observation(
        &mut self,
        scope: &CommandScope,
        task_id: Option<&str>,
        session_id: Option<&str>,
        poll_cursor: i64,
        last_observation: Option<&str>,
        provider_state: Option<&str>,
        state_class: RemoteProviderStateClass,
        next_poll_at_ms: i64,
        now: i64,
    ) -> Result<Change<bool>> {
        scope.validate()?;
        validate_optional_remote_text(task_id, 128, "provider task id")?;
        validate_optional_remote_text(session_id, 128, "provider session id")?;
        validate_optional_remote_text(last_observation, 128, "provider observation")?;
        validate_optional_remote_text(provider_state, 96, "provider state")?;
        if poll_cursor < 0 || next_poll_at_ms < now {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid Remote Runtime polling position",
            ));
        }
        self.task_write(|tx| {
            let before = load_remote_runtime_on(tx, scope)?.ok_or_else(|| {
                Error::new(ErrorCode::ScopeMismatch, "Remote Runtime binding does not match this scope")
            })?;
            if poll_cursor <= before.poll_cursor {
                return Ok(Change { value: false, events: Vec::new() });
            }
            let no_identity = state_class == RemoteProviderStateClass::Unknown
                && task_id.is_none()
                && session_id.is_none();
            if !no_identity {
                ensure_remote_observation_identity(&before, task_id, session_id, state_class)?;
                if before.terminal_id.is_some()
                    && state_class != RemoteProviderStateClass::Unknown
                    && state_class != before.state_class
                {
                    return Err(Error::new(ErrorCode::ScopeMismatch, "Remote Runtime terminal state cannot regress or change"));
                }
            }
            let first_partial_start = before.task_id.is_none() && task_id.is_some() && session_id.is_none();
            let unconfirmed = no_identity || (first_partial_start && !REMOTE_PARTIAL_START_WRITES_ENABLED);
            // Polling can continue after terminal custody is known while result
            // evidence is pending. Preserve the accepted provider observation.
            if unconfirmed || before.terminal_id.is_some() {
                db!(tx.execute(
                    "UPDATE task_remote_runtimes SET poll_cursor=?2,next_poll_at_ms=?3,updated_at_ms=?4
                     WHERE op_id=?1 AND scope_json=?5",
                    params![scope.op_id,poll_cursor,next_poll_at_ms,now,encode_json(scope)?],
                ));
                let mut events = Vec::new();
                if unconfirmed {
                    if before.task_id.is_none() {
                        settle_remote_start_intent_tx(tx, scope, "unknown", None, now)?;
                    }
                    events.push(insert_daemon_event(tx,now,"task.remote_poll_unconfirmed","task",None,None,
                        json!({"scope":scope,"poll_cursor":poll_cursor,"reason":provider_state}))?);
                }
                return Ok(Change { value: true, events });
            }
            db!(tx.execute(
                "UPDATE task_remote_runtimes SET task_id=COALESCE(task_id,?2),
                    session_id=COALESCE(session_id,?3),poll_cursor=?4,
                    last_observation=?5,provider_state=?6,state_class=?7,next_poll_at_ms=?8,
                    updated_at_ms=?9 WHERE op_id=?1 AND scope_json=?10 AND terminal_id IS NULL",
                params![scope.op_id,task_id,session_id,poll_cursor,last_observation,provider_state,
                    state_class.as_str(),next_poll_at_ms,now,encode_json(scope)?],
            ));
            let mut events = Vec::new();
            if !before.orphan {
                // The create reply can name a provider Task before its session
                // can be proved. Keep the ID for polling without settling Start.
                if first_partial_start {
                    settle_remote_start_intent_tx(tx, scope, "unknown", None, now)?;
                }
                let first_session = before.session_id.is_none() && session_id.is_some();
                let input = session_id
                    .and(match state_class {
                        RemoteProviderStateClass::WaitingInput => Some(true),
                        RemoteProviderStateClass::Active if provider_state != Some("unmapped") => Some(false),
                        _ => None,
                    });
                if first_session || input.is_some() {
                    let mut state = load_task_execution_state_on(tx, &scope.task)?;
                    if first_session && state.current_attempt.as_ref().is_some_and(|attempt| {
                    remote_scope_matches_attempt(scope, attempt) && attempt.status == AttemptStatus::Starting
                    }) && matches!(state.status,TaskStatus::Claimed|TaskStatus::Running) {
                        let transition = reduce_task_execution(&state, &TaskExecutionEvent::LaunchApplied {
                            scope: scope.clone(),native_work: NativeWorkEvidence::Observed,
                            now_ms: now,stop_op_id: remote_stop_op_id(scope),
                        })?;
                        events.extend(persist_task_execution_transition_tx(tx,&transition,None,now)?);
                        state = transition.state;
                    }
                    if first_session {
                        settle_remote_start_intent_tx(tx, scope, "applied", None, now)?;
                    }
                    if let Some(waiting) = input
                        && scope.rev == state.rev
                        && !state.pending_cancel
                        && state.current_attempt.as_ref().is_some_and(|attempt| {
                            remote_scope_matches_attempt(scope, attempt)
                                && attempt.status == AttemptStatus::Running
                                && attempt.native_work == NativeWorkEvidence::Observed
                        })
                        && if waiting {
                            state.status == TaskStatus::Running
                        } else {
                            state.status == TaskStatus::Held
                                && state.held_reason.as_deref() == Some(TASK_REMOTE_INPUT_WAIT)
                        }
                    {
                        let transition = reduce_task_execution(&state, &TaskExecutionEvent::RemoteInputWait {
                            scope: scope.clone(), waiting,
                        })?;
                        events.extend(persist_task_execution_transition_tx(tx,&transition,None,now)?);
                    }
                }
            }
            events.push(insert_daemon_event(tx,now,"task.remote_observed","task",None,None,
                json!({"scope":scope,"task_id":scope.task,"provider_task_id":task_id,"session_id":session_id,
                    "poll_cursor":poll_cursor,"provider_state":provider_state,
                    "state_class":state_class.as_str(),"orphan":before.orphan}))?);
            Ok(Change { value: true, events })
        })
    }

    pub fn mark_remote_task_orphan(
        &mut self,
        scope: &CommandScope,
        detail: &str,
        next_poll_at_ms: i64,
        now: i64,
    ) -> Result<Change<()>> {
        scope.validate()?;
        validate_remote_text(detail, 512, "orphan reason")?;
        if next_poll_at_ms < now {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid orphan polling deadline",
            ));
        }
        self.task_write(|tx| {
            let runtime = load_remote_runtime_on(tx, scope)?.ok_or_else(|| {
                Error::new(ErrorCode::ScopeMismatch, "Remote Runtime binding does not match this scope")
            })?;
            if runtime.terminal_id.is_some() {
                return Err(Error::new(ErrorCode::ScopeMismatch, "terminal Remote Runtime cannot become orphaned"));
            }
            db!(tx.execute(
                "UPDATE task_remote_runtimes SET orphan=1,orphan_reason=?2,
                    state_class='unknown',next_poll_at_ms=?3,updated_at_ms=?4
                 WHERE op_id=?1 AND scope_json=?5 AND terminal_id IS NULL",
                params![scope.op_id,detail,next_poll_at_ms,now,encode_json(scope)?],
            ));
            settle_remote_start_intent_tx(tx, scope, "unknown", None, now)?;
            retain_remote_control_intents_tx(tx, scope, now)?;
            let mut events = Vec::new();
            if !runtime.orphan {
                let state = load_task_execution_state_on(tx,&scope.task)?;
                if state.current_attempt.as_ref().is_some_and(|attempt| {
                    remote_scope_matches_attempt(scope,attempt)
                        && matches!(attempt.status,AttemptStatus::Starting|AttemptStatus::Running|AttemptStatus::Stopping)
                }) {
                    let transition = reduce_task_execution(&state,&TaskExecutionEvent::RemoteOrphaned {
                        scope:scope.clone(),
                        native_work:if runtime.task_id.is_some() { NativeWorkEvidence::Observed } else { NativeWorkEvidence::Unknown },
                    })?;
                    events.extend(persist_task_execution_transition_tx(tx,&transition,None,now)?);
                }
                let wait = eliot_core::api::OwnerWait {
                    reason:"cloud_orphaned".to_owned(),
                    next_step:"Swarm will keep the Copilot Attempt reserved and poll its original provider task until terminal custody is known.".to_owned(),
                    next_at_ms:Some(next_poll_at_ms),
                    owner_action:Some("Review the Task's current revision and remote provider receipt.".to_owned()),
                };
                super::super::coordination::sync_owner_wait_tx(
                    tx,&format!("task-cloud:{}",scope.task),Some(&wait),now,
                )?;
            }
            events.push(insert_daemon_event(tx,now,"task.remote_orphaned","task",None,None,
                json!({"task_id":scope.task,"scope":scope,"detail":detail,"provider_task_id":runtime.task_id,
                    "session_id":runtime.session_id}))?);
            Ok(Change { value: (), events })
        })
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "Terminal evidence and its pinned result identity are one Store transition."
    )]
    pub fn settle_remote_task_terminal(
        &mut self,
        scope: &CommandScope,
        task_id: &str,
        session_id: &str,
        terminal_id: &str,
        state_class: RemoteProviderStateClass,
        branch: Option<&str>,
        oid: Option<&str>,
        now: i64,
    ) -> Result<Change<()>> {
        scope.validate()?;
        validate_remote_text(terminal_id, 128, "provider terminal id")?;
        validate_remote_text(task_id, 128, "provider task id")?;
        validate_remote_text(session_id, 128, "provider session id")?;
        validate_optional_remote_text(branch, 255, "provider result branch")?;
        validate_optional_remote_text(oid, 64, "provider result OID")?;
        if !state_class.is_terminal() || branch.is_some() != oid.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Remote terminal evidence is incomplete",
            ));
        }
        if let Some(oid) = oid
            && !core::api::is_git_oid(oid)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Remote result is not pinned to a full Git OID",
            ));
        }
        self.task_write(|tx| {
            let runtime = load_remote_runtime_on(tx, scope)?.ok_or_else(|| {
                Error::new(ErrorCode::ScopeMismatch, "Remote Runtime binding does not match this scope")
            })?;
            if runtime.task_id.as_deref() != Some(task_id)
                || runtime.session_id.as_deref() != Some(session_id)
            {
                return Err(Error::new(ErrorCode::ScopeMismatch, "Remote terminal receipt has another session identity"));
            }
            let (branch, oid) = if runtime.orphan { (None, None) } else { (branch, oid) };
            if runtime.terminal_id.as_deref() == Some(terminal_id)
                && runtime.state_class == state_class
                && branch.is_none_or(|value| runtime.result_branch.as_deref() == Some(value))
                && oid.is_none_or(|value| runtime.result_oid.as_deref() == Some(value))
            {
                // Exact terminal replay is idempotent; do not reset a retry
                // deadline or emit a second terminal event.
                return Ok(Change { value: (), events: Vec::new() });
            }
            if let Some(existing) = runtime.terminal_id.as_deref()
                && (existing != terminal_id
                    || runtime.state_class != state_class
                    || branch.is_some_and(|value| runtime.result_branch.as_deref().is_some_and(|existing| existing != value))
                    || oid.is_some_and(|value| runtime.result_oid.as_deref().is_some_and(|existing| existing != value)))
            {
                return Err(Error::new(ErrorCode::ScopeConflict, "Remote terminal receipt changed after settlement"));
            }
            let terminal_retry_at = if state_class == RemoteProviderStateClass::TerminalOk
                && branch.is_none()
            {
                runtime.next_poll_at_ms
            } else {
                now
            };
            db!(tx.execute(
                "UPDATE task_remote_runtimes SET terminal_id=?2,state_class=?3,
                    result_branch=COALESCE(result_branch,?4),result_oid=COALESCE(result_oid,?5),
                    next_poll_at_ms=?6,updated_at_ms=?8 WHERE op_id=?1 AND scope_json=?7",
                params![scope.op_id,terminal_id,state_class.as_str(),branch,oid,terminal_retry_at,encode_json(scope)?,now],
            ));
            settle_remote_start_intent_tx(tx, scope, "applied", None, now)?;
            settle_remote_control_intents_tx(tx, scope, true, now)?;
            if runtime.terminal_id.is_some() {
                return Ok(Change { value: (), events: Vec::new() });
            }
            let mut events = Vec::new();
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if state.current_attempt.as_ref().is_some_and(|attempt| remote_scope_matches_attempt(scope, attempt))
                && state.current_attempt.as_ref().is_some_and(|attempt| {
                    matches!(attempt.status,AttemptStatus::Starting|AttemptStatus::Running|AttemptStatus::Stopping|AttemptStatus::Lost)
                })
            {
                events.extend(apply_remote_terminal_task_tx(tx, &state, &runtime, state_class, now)?);
            } else {
                settle_noncurrent_remote_attempt_tx(tx, scope, now)?;
            }
            if runtime.orphan {
                super::super::coordination::sync_owner_wait_tx(
                    tx,&format!("task-cloud:{}",scope.task),None,now,
                )?;
            }
            events.push(insert_daemon_event(tx,now,"task.remote_terminal","task",None,None,
                json!({"scope":scope,"task_id":scope.task,"provider_task_id":task_id,"session_id":session_id,
                    "terminal_id":terminal_id,"state_class":state_class.as_str(),
                    "result_branch":branch,"result_oid":oid,"orphan":runtime.orphan}))?);
            Ok(Change { value: (), events })
        })
    }

    /// Retire control work left open by a daemon that already settled the
    /// exact provider receipt. A refused create still needs the ordinary
    /// unstarted Stop proof before its reservation can be released.
    pub fn reconcile_remote_terminal_controls(
        &mut self,
        scope: &CommandScope,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            if let Some(runtime) = load_remote_runtime_on(tx, scope)?
                && runtime.terminal_id.is_some()
            {
                settle_remote_control_intents_tx(tx, scope, runtime.session_id.is_some(), now)?;
            }
            Ok(())
        })
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "Candidate admission repeats the full frozen provider receipt identity."
    )]
    pub fn authorize_task_remote_import(
        &self,
        scope: &CommandScope,
        vendor: &str,
        repository_id: u64,
        task_id: &str,
        session_id: &str,
        terminal_id: &str,
        branch: &str,
        oid: &str,
    ) -> Result<TaskRemoteImportBinding> {
        self.ensure_committed_reads()?;
        scope.validate()?;
        let runtime = load_remote_runtime_on(&self.connection, scope)?.ok_or_else(|| {
            Error::new(
                ErrorCode::ScopeMismatch,
                "Remote Runtime binding does not match this scope",
            )
        })?;
        if runtime.vendor != vendor
            || runtime.repository_id != repository_id
            || runtime.task_id.as_deref() != Some(task_id)
            || runtime.session_id.as_deref() != Some(session_id)
            || runtime.terminal_id.as_deref() != Some(terminal_id)
            || runtime.result_branch.as_deref() != Some(branch)
            || runtime.result_oid.as_deref() != Some(oid)
            || runtime.state_class != RemoteProviderStateClass::TerminalOk
            || runtime.orphan
            || !core::api::is_git_oid(oid)
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Remote result does not match an importable terminal receipt",
            ));
        }
        let state = load_task_execution_state_on(&self.connection, &scope.task)?;
        if state.rev != scope.rev
            || state.r#gen != scope.r#gen
            || !state.accepts_remote_result()
            || !state
                .current_attempt
                .as_ref()
                .is_some_and(|attempt| remote_scope_matches_attempt(scope, attempt))
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Remote result belongs to a stale or non-running Attempt",
            ));
        }
        Ok(TaskRemoteImportBinding {
            runtime,
            branch: branch.to_owned(),
            oid: oid.to_owned(),
        })
    }

    pub fn refuse_remote_task_start(
        &mut self,
        scope: &CommandScope,
        reason: &str,
        now: i64,
    ) -> Result<Change<()>> {
        scope.validate()?;
        validate_remote_text(reason, 512, "start refusal")?;
        self.task_write(|tx| {
            let runtime = load_remote_runtime_on(tx,scope)?.ok_or_else(|| {
                Error::new(ErrorCode::ScopeMismatch,"Remote Runtime binding does not match this scope")
            })?;
            if runtime.task_id.is_some() || runtime.terminal_id.is_some() {
                return Err(Error::new(ErrorCode::TransitionNotAllowed,"Remote start may have begun and cannot be refused as absent"));
            }
            db!(tx.execute(
                "UPDATE task_remote_runtimes SET terminal_id=?2,state_class='terminal_fail',
                    orphan_reason=?3,next_poll_at_ms=?4,updated_at_ms=?4 WHERE op_id=?1 AND scope_json=?5",
                params![scope.op_id,format!("refused:{}",scope.op_id),reason,now,encode_json(scope)?],
            ));
            settle_remote_start_intent_tx(tx, scope, "refused", Some(reason), now)?;
            let state = load_task_execution_state_on(tx,&scope.task)?;
            let mut events = Vec::new();
            if state.current_attempt.as_ref().is_some_and(|attempt| {
                remote_scope_matches_attempt(scope,attempt) && attempt.status == AttemptStatus::Starting
            }) {
                let transition = reduce_task_execution(&state,&TaskExecutionEvent::LaunchRefused {
                    scope:scope.clone(),route_failure:false,auth_required:false,permanent:false,
                    native_work:NativeWorkEvidence::ConfirmedAbsent,stop_op_id:format!("remote-refuse-{}",scope.op_id),
                    auxiliary_exhausted:false,gate_superseded:None,
                })?;
                events.extend(persist_task_execution_transition_tx(tx,&transition,None,now)?);
            }
            events.push(insert_daemon_event(tx,now,"task.remote_start_refused","task",None,None,
                json!({"scope":scope,"reason":reason}))?);
            Ok(Change {value:(),events})
        })
    }
}

fn apply_remote_terminal_task_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    runtime: &TaskRemoteRuntime,
    state_class: RemoteProviderStateClass,
    now: i64,
) -> Result<Vec<Event>> {
    let scope = runtime.scope.clone();
    let transition = reduce_task_execution(
        state,
        &TaskExecutionEvent::RemoteTerminal {
            scope: scope.clone(),
        },
    )?;
    let mut events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
    if transition.state.status == TaskStatus::Running
        && (runtime.orphan
            || matches!(
                state_class,
                RemoteProviderStateClass::TerminalFail | RemoteProviderStateClass::TerminalCancel
            ))
    {
        let failed = reduce_task_execution(
            &transition.state,
            &TaskExecutionEvent::RemoteTerminalFailure { scope },
        )?;
        events.extend(persist_task_execution_transition_tx(
            tx, &failed, None, now,
        )?);
    }
    Ok(events)
}

pub(crate) fn load_remote_runtime_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskRemoteRuntime>> {
    scope.validate()?;
    let row = conn
        .query_row(
            "SELECT scope_json,vendor,repository_owner,repository_name,repository_id,
            forge_binding,account_id,launch_marker,task_id,session_id,poll_cursor,
            last_observation,provider_state,state_class,orphan,orphan_reason,terminal_id,
            next_poll_at_ms,result_branch,result_oid,updated_at_ms
         FROM task_remote_runtimes WHERE op_id=?1 AND swarm_task_id=?2 AND rev=?3 AND gen=?4
           AND attempt_id=?5 AND scope_json=?6",
            params![
                scope.op_id,
                scope.task,
                scope.rev,
                scope.r#gen,
                scope.attempt_id,
                encode_json(scope)?
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, Option<String>>(8)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, Option<String>>(11)?,
                    row.get::<_, Option<String>>(12)?,
                    row.get::<_, String>(13)?,
                    row.get::<_, bool>(14)?,
                    row.get::<_, Option<String>>(15)?,
                    row.get::<_, Option<String>>(16)?,
                    row.get::<_, i64>(17)?,
                    row.get::<_, Option<String>>(18)?,
                    row.get::<_, Option<String>>(19)?,
                    row.get::<_, i64>(20)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    row.map(|row| {
        Ok(TaskRemoteRuntime {
            scope: serde_json::from_value(decode_json(&row.0)?)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Remote scope is invalid"))?,
            vendor: row.1,
            repository_owner: row.2,
            repository_name: row.3,
            repository_id: u64::try_from(row.4).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Remote repository identity is invalid",
                )
            })?,
            forge_binding: row.5,
            account_id: row.6,
            launch_marker: row.7,
            task_id: row.8,
            session_id: row.9,
            poll_cursor: row.10,
            last_observation: row.11,
            provider_state: row.12,
            state_class: RemoteProviderStateClass::from_str(&row.13)?,
            orphan: row.14,
            orphan_reason: row.15,
            terminal_id: row.16,
            next_poll_at_ms: row.17,
            result_branch: row.18,
            result_oid: row.19,
            updated_at_ms: row.20,
        })
    })
    .transpose()
}

fn ensure_remote_observation_identity(
    before: &TaskRemoteRuntime,
    task_id: Option<&str>,
    session_id: Option<&str>,
    state_class: RemoteProviderStateClass,
) -> Result<()> {
    if before
        .task_id
        .as_deref()
        .is_some_and(|existing| Some(existing) != task_id)
        || before
            .session_id
            .as_deref()
            .is_some_and(|existing| Some(existing) != session_id)
        || (session_id.is_some() && task_id.is_none())
        || (state_class.is_terminal() && session_id.is_none())
    {
        return Err(Error::new(
            ErrorCode::ScopeConflict,
            "Remote observation changed its bound provider identity",
        ));
    }
    Ok(())
}

fn validate_remote_text(value: &str, max: usize, field: &str) -> Result<()> {
    if value.is_empty() || value.len() > max || value.chars().any(char::is_control) {
        return Err(Error::invalid_field(field, "Remote provider binding"));
    }
    Ok(())
}

fn validate_optional_remote_text(value: Option<&str>, max: usize, field: &str) -> Result<()> {
    if let Some(value) = value {
        validate_remote_text(value, max, field)?;
    }
    Ok(())
}

fn remote_stop_op_id(scope: &CommandScope) -> String {
    format!("remote-stop-{}", scope.op_id)
}

fn remote_scope_matches_attempt(scope: &CommandScope, attempt: &TaskAttempt) -> bool {
    scope.rev <= attempt.authorized_rev && scope.validate_owner(attempt).is_ok()
}

impl Store {
    /// Persist an import retry or secret finding for the exact terminal receipt.
    /// A stale receipt loses admission and becomes a harmless no-op.
    pub fn defer_remote_task_import(
        &mut self,
        binding: &TaskRemoteImportBinding,
        error: Option<ErrorCode>,
        now: i64,
    ) -> Result<Vec<Event>> {
        let scope = &binding.runtime.scope;
        scope.validate()?;
        self.task_write(|tx| {
            let Some(runtime) = load_remote_runtime_on(tx, scope)? else {
                return Ok(Vec::new());
            };
            if runtime.vendor != binding.runtime.vendor
                || runtime.repository_id != binding.runtime.repository_id
                || runtime.task_id != binding.runtime.task_id
                || runtime.session_id != binding.runtime.session_id
                || runtime.terminal_id != binding.runtime.terminal_id
                || runtime.result_branch.as_deref() != Some(binding.branch.as_str())
                || runtime.result_oid.as_deref() != Some(binding.oid.as_str())
                || runtime.state_class != RemoteProviderStateClass::TerminalOk
                || runtime.orphan
            {
                return Ok(Vec::new());
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if state.rev != scope.rev
                || state.r#gen != scope.r#gen
                || !state.accepts_remote_result()
                || !state.current_attempt.as_ref().is_some_and(|attempt| {
                    remote_scope_matches_attempt(scope, attempt)
                })
            {
                return Ok(Vec::new());
            }
            let next_poll_at_ms = error.as_ref().map(|_| {
                let interval = runtime
                    .next_poll_at_ms
                    .saturating_sub(runtime.updated_at_ms)
                    .saturating_mul(2)
                    .clamp(5_000, 15 * 60 * 1_000);
                now.saturating_add(interval)
            });
            if let Some(next_poll_at_ms) = next_poll_at_ms {
                let changed = db!(tx.execute(
                    "UPDATE task_remote_runtimes SET next_poll_at_ms=?6,updated_at_ms=?7
                     WHERE op_id=?1 AND scope_json=?2 AND terminal_id=?3 AND result_branch=?4 AND result_oid=?5",
                    params![scope.op_id, encode_json(scope)?, runtime.terminal_id, binding.branch,
                        binding.oid, next_poll_at_ms, now],
                ));
                if changed != 1 {
                    return Ok(Vec::new());
                }
            }
            let secret_found = error.is_none();
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::RemoteResultUnavailable {
                    scope: scope.clone(),
                    secret_found,
                },
            )?;
            let mut events =
                persist_task_execution_transition_tx(tx, &transition, None, now)?;
            events.push(insert_daemon_event(
                tx,
                now,
                if secret_found {
                    "task.secret_scan_finding"
                } else {
                    "task.remote_result_unavailable"
                },
                "task",
                None,
                None,
                json!({
                    "scope":scope,
                    "session_id":runtime.session_id,
                    "terminal_id":runtime.terminal_id,
                    "branch":binding.branch,
                    "oid":binding.oid,
                    "error":error.as_ref().map(ErrorCode::as_str),
                    "secret_found":secret_found,
                    "next_poll_at_ms":next_poll_at_ms,
                }),
            )?);
            events.sort_unstable_by_key(|event| event.seq);
            Ok(events)
        })
    }
}

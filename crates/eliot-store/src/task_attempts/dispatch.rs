use super::*;

pub enum TaskRevisionOutcome<'a> {
    Acknowledged(&'a eliot_core::TaskRevisionAck),
    Absent,
    AccountRefused,
}

impl Store {
    pub fn task_runtime_intent(&self, scope: &CommandScope) -> Result<Option<TaskRuntimeIntent>> {
        self.ensure_committed_reads()?;
        load_task_runtime_intent_on(&self.connection, scope)
    }

    pub fn next_task_runtime_intent(
        &self,
        task_id: &str,
        now: i64,
    ) -> Result<Option<(CommandScope, bool)>> {
        Ok(self
            .task_runtime_dispatch(task_id, now, |_| true)?
            .map(|(scope, control, _, _)| (scope, control)))
    }

    pub fn task_runtime_dispatch(
        &self,
        task_id: &str,
        now: i64,
        accept: impl Fn(&str) -> bool,
    ) -> Result<Option<(CommandScope, bool, TaskIntentKind, TaskDispatchState)>> {
        self.ensure_committed_reads()?;
        let mut query = db!(self.connection.prepare_cached(&format!(
            "{TASK_RUNTIME_DISPATCH}
                 SELECT scope_json,control,kind,state,op_id FROM dispatch WHERE deadline<=?1
                 ORDER BY control DESC,priority,deadline,created_at,op_id",
        )));
        let mut rows = db!(query.query(params![now, "{}", task_id]));
        while let Some(row) = db!(rows.next()) {
            if accept(&db!(row.get::<_, String>(4))) {
                return Ok(Some((
                    decode_runtime_json(&db!(row.get::<_, String>(0)))?,
                    db!(row.get(1)),
                    db!(read_runtime_enum_from_row(row, 2)),
                    db!(read_runtime_enum_from_row(row, 3)),
                )));
            }
        }
        Ok(None)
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

    pub fn task_runtime_recovery_intents(&self) -> Result<Vec<CommandScope>> {
        self.ensure_committed_reads()?;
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
             ORDER BY i.op_id",
            [],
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
                params![after, limit as i64],
            )
    }

    /// Atomically validate the frozen qualification and make the one initial
    /// harness start dispatchable. A false result never authorizes a retry.
    pub fn begin_task_start(
        &mut self,
        scope: &CommandScope,
        qualification: &RouteQualificationBinding,
        executable: &RouteExecutableIdentity,
        profile: &Value,
        now: i64,
    ) -> Result<bool> {
        scope.validate()?;
        self.task_write(|tx| {
            let Some(intent) = load_task_runtime_intent_on(tx, scope)? else {
                return Ok(false);
            };
            if !begin_task_start_tx(tx, &intent, qualification, executable, now)? {
                return Ok(false);
            }
            definitions::retain_task_profile(tx, &intent.attempt.route_binding, profile)?;
            Ok(true)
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
        route_qualification_is_exact(&self.connection, &intent, qualification, executable)
    }

    pub fn record_task_native_session(
        &mut self,
        scope: &CommandScope,
        native_scope: &str,
        native_ref: &str,
        ready: bool,
        now: i64,
    ) -> Result<Change<bool>> {
        scope.validate()?;
        self.task_write(|tx| {
            let start = NativeOperation::task(tx, scope, TaskIntentKind::Start)?.require(&[
                CommandState::Dispatched,
                CommandState::Unknown,
                CommandState::Applied,
            ])?;
            retain_task_session(tx, scope, native_scope, native_ref, now)?;
            // A retained session can exist before the adapter is ready.
            // Neither observation is an acknowledgement of first input.
            if !ready {
                return Ok(Change::without_events(false));
            }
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
            start.transition(tx, CommandState::Applied, now)?;
            Ok(Change {
                value: false,
                events,
            })
        })
    }
}

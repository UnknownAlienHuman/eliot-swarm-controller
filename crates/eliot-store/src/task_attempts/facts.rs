use super::*;

fn task_fact_digest(
    scope: &CommandScope,
    method: &str,
    request: &TaskFactRequest,
) -> Result<Vec<u8>> {
    canonical::digest(&json!({ "kind": method, "scope": scope, "request": request }))
}

impl Store {
    pub fn task_credential_scope(&self, agent: &str) -> Result<CommandScope> {
        Self::task_credential_scope_on(&self.connection, agent)
    }

    pub(super) fn task_credential_scope_on(conn: &Connection, agent: &str) -> Result<CommandScope> {
        let scope = task_agent_scope_on(conn, agent)?.ok_or_else(|| {
            Error::new(
                ErrorCode::AuthenticationFailed,
                "Task Agent generation has ended",
            )
        })?;
        require_current_task_scope_on(conn, &scope)?;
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
        let Some(scope) = task_agent_scope_on(conn, credential_digest)? else {
            return Ok(None);
        };
        let digest = task_fact_digest(&scope, method, request)?;
        let recorded:bool=db!(conn.query_row(
           "SELECT EXISTS(SELECT 1 FROM task_admissions WHERE id=?1 AND method=?2 AND digest=?3 AND task_id=?4)",
           params![request.id,method,digest,scope.task],|r|r.get(0)));
        Ok(recorded.then_some(scope))
    }
    /// Admit one authenticated runtime fact and append its scoped Event in the
    /// same Store transaction as the idempotent receipt.
    pub fn submit_task_fact(
        &mut self,
        scope: &CommandScope,
        credential_digest: &str,
        kind: TaskFactKind,
        request: &TaskFactRequest,
        committed_diff: Result<()>,
        now: i64,
    ) -> Result<Change<TaskFactReceipt>> {
        scope.validate()?;
        request.validate(kind)?;
        validate_ulid(&request.id)?;
        let method = kind.method();
        let digest = match kind {
            TaskFactKind::Stop {
                session,
                turn,
                deadline_ms,
            } => canonical::digest(&json!([
                method,
                scope,
                request.id,
                session,
                turn,
                deadline_ms
            ]))?,
            _ => task_fact_digest(scope, method, request)?,
        };
        self.task_write(|tx| {
            let agent = if matches!(kind, TaskFactKind::Done | TaskFactKind::Stop { .. }) {
                task_agent_on(tx, &scope.attempt_id)?
            } else {
                None
            };
            if let TaskFactKind::Stop { session, turn, deadline_ms } = kind
                && (now >= deadline_ms || agent.as_ref().is_none_or(|a|
                    a.native_ref.as_deref() != Some(session) || a.active_turn.as_deref() != Some(turn)))
            {
                return Err(Error::new(ErrorCode::StaleGeneration, "Task Stop no longer applies"));
            }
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
                if request.rev.is_some_and(|rev|rev!=scope.rev) || (scope.rev>1 && request.rev.is_none()) {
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
                return Ok(Change::without_events(value));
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
            }
            if super::command_binding(tx, &request.id)?.is_some()
                || super::write_exists(tx, &request.id)?
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task fact operation id is already bound to another mutation",
                ));
            }
            validate_id_age(&request.id, now)?;
            let receipt_scope = CommandScope {
                op_id: request.id.clone(),
                ..scope.clone()
            };
            if let Some(agent) = &agent
                && !matches!(kind, TaskFactKind::Stop { turn, .. }
                    if detector::pending_done(tx, &scope.task)?
                        || detector::pending_blocker(tx, scope, turn)?.is_some())
                && let Some(attempt) = load_task_execution_state_on(tx, &scope.task)?.current_attempt
                && attempt.status == AttemptStatus::Running
                && let Some(stop) = detector::document_stop_tx(tx, scope, agent, attempt.role, None, now)?
            {
                let value = TaskFactReceipt { scope: receipt_scope, seq: stop.events[0].seq, stop: Some(stop.value) };
                insert_task_admission_tx(tx, &request.id, "task-runtime", method, &digest, &scope.task, &value, now)?;
                return Ok(Change { value, events: stop.events });
            }
            let mut events = Vec::new();
            if kind == TaskFactKind::Done {
                if let Some(turn) = agent.as_ref().and_then(|a| a.active_turn.as_deref())
                    && detector::pending_blocker(tx, scope, turn)?.is_some()
                {
                    return Err(Error::new(ErrorCode::BadState,
                        "task.blocked already accepted. End this turn; submit task.done after resuming."));
                }
                committed_diff?;
                events.extend(crate::tasks::supersede_pending_done_tx(
                    tx, &scope.task, &request.id, now,
                )?);
            }
            // Earlier daemons deserialize the nested request with a strict DTO.
            let event_request = TaskFactRequest { rev: None, ..request.clone() };
            let mut data = json!({"task_id": scope.task, "scope": receipt_scope, "request": event_request, "executor_rev": scope.rev});
            if kind == TaskFactKind::Blocked {
                detector::bind_blocker_turn(tx, scope, &mut data)?;
            }
            if let TaskFactKind::Stop { turn, .. } = kind {
                data = json!({"scope":receipt_scope,"turn_id":turn,"action":"continue"});
            }
            let event = insert_task_event(tx, now, kind.event(), &scope.task, data)?;
            let value = TaskFactReceipt { scope: receipt_scope, seq: event.seq, stop: None };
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
            events.push(event);
            Ok(Change { value, events })
        })
    }
}

pub(super) fn task_agent_scope_on(conn: &Connection, key: &str) -> Result<Option<CommandScope>> {
    let Some((agent, generation)) = key.split_once('#') else {
        return Ok(None);
    };
    let id = parse_agent_id(agent)?;
    let live: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agents WHERE id=?1 AND generation=?2 AND token IS NOT NULL)",
        params![id, generation],
        |r| r.get(0)
    ));
    if !live {
        return Ok(None);
    }
    agent_task_scope_on(conn, id)
}

use super::*;

fn task_fact_digest(
    scope: &CommandScope,
    method: &str,
    request: &TaskFactRequest,
) -> Result<Vec<u8>> {
    canonical::digest(&json!({ "kind": method, "scope": scope, "request": request }))
}

pub(super) fn validate_task_credential_digest(digest: &str) -> Result<()> {
    if !core::is_lowercase_hex(digest, 64) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Task Attempt credential digest must be lowercase SHA-256",
        ));
    }
    Ok(())
}

impl Store {
    /// Authenticate the stable Attempt credential, then resolve the currently
    /// acknowledged input. A legacy rotated credential still names its own ACK.
    pub fn task_credential_scope(&self, digest: &str) -> Result<CommandScope> {
        validate_task_credential_digest(digest)?;
        self.ensure_committed_reads()?;
        Self::task_credential_scope_on(&self.connection, digest)
    }

    pub(super) fn task_credential_scope_on(
        connection: &Connection,
        digest: &str,
    ) -> Result<CommandScope> {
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
            // A live edit bumps the Task revision while the same Attempt stays
            // current; the old turn must end before the new input arrives. A
            // replaced or stopped Attempt keeps the opaque denial below so a
            // foreign credential learns nothing.
            let edited: Option<i64> = connection
                .query_row(
                    "SELECT t.rev FROM task_runtime_intents credential
                     JOIN tasks t ON t.id=credential.task_id AND t.gen=credential.gen
                        AND t.current_attempt_id=credential.attempt_id
                     JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
                        AND a.attempt_id=t.current_attempt_id
                     WHERE credential.credential_digest=?1 AND credential.kind='start'
                       AND t.rev>credential.rev AND a.authorized_rev=t.rev
                       AND t.status IN ('claimed','running')
                       AND a.status IN ('starting','running')
                     LIMIT 1",
                    [digest],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if let Some(rev) = edited {
                return Err(Error::new(
                    ErrorCode::StaleRevision,
                    format!(
                        "Task was edited to revision {rev}; nothing was accepted. End this turn now so the new definition can be delivered.",
                    ),
                ));
            }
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
        committed_diff: Result<()>,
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
            let mut events = Vec::new();
            if kind == TaskFactKind::Done {
                committed_diff?;
                events.extend(crate::tasks::supersede_pending_done_tx(
                    tx, &scope.task, &request.id, now,
                )?);
            }
            let receipt_scope = CommandScope {
                op_id: request.id.clone(),
                ..scope.clone()
            };
            // Earlier daemons deserialize the nested request with a strict DTO.
            let event_request = TaskFactRequest { rev: None, ..request.clone() };
            let mut data = json!({"task_id": scope.task, "scope": receipt_scope, "request": event_request, "executor_rev": scope.rev});
            if kind == TaskFactKind::Blocked {
                detector::bind_blocker_turn(tx, scope, &mut data)?;
            }
            let event = insert_task_event(tx, now, kind.event(), &scope.task, data)?;
            let value = TaskFactReceipt { scope: receipt_scope, seq: event.seq };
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

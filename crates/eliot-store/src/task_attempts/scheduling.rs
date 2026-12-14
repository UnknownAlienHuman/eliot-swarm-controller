use super::*;

pub(crate) const REMOTE_IMPORT_WORK: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    JOIN task_remote_runtimes rr ON rr.swarm_task_id=t.id
    WHERE (t.status='running' OR (t.status='held' AND t.held_reason='infra:cloud_import'))
      AND t.result IS NULL
      AND rr.terminal_id IS NOT NULL AND rr.state_class='terminal_ok' AND rr.orphan=0
      AND rr.result_branch IS NOT NULL AND rr.result_oid IS NOT NULL
      AND t.rev=rr.rev AND t.gen=rr.gen AND t.current_attempt_id=rr.attempt_id
      AND a.status='stopped' AND a.role='executor' AND a.native_work='observed'";

impl Store {
    pub fn due_task_claim_expiration(
        &self,
        task_id: &str,
        now: i64,
    ) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        Self::due_task_claim_expiration_on(&self.connection, task_id, now)
    }

    fn due_task_claim_expiration_on(
        conn: &Connection,
        task_id: &str,
        now: i64,
    ) -> Result<Option<CommandScope>> {
        let scope: Option<String> = conn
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
            // A late receipt or continuation may have replaced the operation
            // without changing the Attempt id. Recheck the exact due scope.
            if Self::due_task_claim_expiration_on(tx, &scope.task, now)?.as_ref() != Some(scope) {
                return Ok(Change::without_events(false));
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let Some(attempt) = state.current_attempt.as_ref() else {
                return Ok(Change::without_events(false));
            };
            if attempt.status == AttemptStatus::Stopping && scope_matches_attempt(scope, attempt) {
                // Timeout records uncertainty once. The original Stop still
                // owns proof, WIP capture and any subsequent continuation.
                let transition = reduce_task_execution(
                    &state,
                    &TaskExecutionEvent::StopTimeout {
                        scope: scope.clone(),
                    },
                )?;
                let events = persist_task_execution_transition_tx(tx, &transition, None, now)?;
                return Ok(Change {
                    value: true,
                    events,
                });
            }
            if scope.validate_for(attempt).is_err() {
                return Ok(Change::without_events(false));
            }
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
                // Review TTL fences launch, never an admitted reviewer turn.
                (TaskStatus::Review, AttemptRole::Reviewer, AttemptStatus::Starting) => {
                    TaskExecutionEvent::ReviewExpired {
                        scope: scope.clone(),
                        stop_op_id: format!("review-ttl-stop-{stop_op_id}"),
                        exhausted: super::super::tasks::record_review_restart_tx(tx, &scope.task)?,
                        runtime_exited: false,
                    }
                }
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
                    return Ok(Change::without_events(false));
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
            intents::expire_claim_intents_tx(tx, scope, now)?;

            Ok(Change {
                value: true,
                events,
            })
        })
    }
}

pub(super) const TASK_MANAGER_CONTROLLER: &str = "task-controller";

pub(super) const TASK_MANAGER_ELIGIBLE: &str = "
    t.status='held' AND t.held_reason='children' AND t.mode='aggregate'
    AND t.plan_pending_id IS NULL AND COALESCE(json_extract(t.counters,'$.aux_restarts'),0)<3
    AND NOT EXISTS(SELECT 1 FROM task_attempts a WHERE a.attempt_id=t.current_attempt_id
        AND a.status<>'stopped' AND (a.status<>'lost' OR a.native_work<>'confirmed_absent'))
    AND NOT EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.task_id=t.id
        AND i.kind IN ('start','stop') AND i.state IN ('sending','unknown'))";

pub(super) const TASK_MANAGER_CLAIM_OWNER: &str = "COALESCE((SELECT json_extract(definition,'$.gate.claim')
    FROM accepted_definitions WHERE kind='workflow' ORDER BY revision DESC LIMIT 1),'auto')='owner'";

pub(super) const TASK_MANAGER_AUTO_DUE: &str = "COALESCE((
    SELECT COALESCE(json_extract(definition,'$.plan.manager'),'auto')='auto'
       AND (COALESCE(json_extract(definition,'$.gate.claim'),'auto')<>'owner'
        OR NOT EXISTS(SELECT 1 FROM messages m
            WHERE m.thread='task-manager:' || t.id AND m.recipient=0
              AND m.owner_wait_closed_at IS NULL AND json_extract(m.text,'$.reason')='gate:manager_claim'))
    FROM accepted_definitions WHERE kind='workflow' ORDER BY revision DESC LIMIT 1),1)";

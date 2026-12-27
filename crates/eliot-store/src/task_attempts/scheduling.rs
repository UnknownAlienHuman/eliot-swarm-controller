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
        _task_id: &str,
        _now: i64,
    ) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        Ok(None)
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
            let Some(attempt) = state.current_attempt.as_ref() else {
                return Ok(Change::without_events(false));
            };
            if attempt.status == AttemptStatus::Stopping && scope_matches_attempt(scope, attempt) {
                let transition = reduce_task_execution(
                    &state,
                    &TaskExecutionEvent::StopTimeout {
                        scope: scope.clone(),
                    },
                )?;
                let events = persist_task_execution_transition_tx(tx, &transition, now)?;
                return Ok(Change {
                    value: true,
                    events,
                });
            }
            Ok(Change::without_events(false))
        })
    }
}

pub(super) const TASK_MANAGER_CONTROLLER: &str = "task-controller";

pub(super) const TASK_MANAGER_ELIGIBLE: &str = "
    t.status='held' AND t.held_reason='children' AND t.mode='aggregate'
    AND t.plan_pending_id IS NULL AND NOT (json_extract(t.counters,'$.infra_retry.rev') IS t.rev
        AND json_extract(t.counters,'$.infra_retry.kind') IS 'children'
        AND (json_extract(t.counters,'$.infra_retry.next_at') IS NOT NULL
          OR json_extract(t.counters,'$.infra_retry.failed_profile') IS NOT NULL))
    AND NOT EXISTS(SELECT 1 FROM task_attempts a WHERE a.attempt_id=t.current_attempt_id
        AND a.status<>'stopped' AND (a.status<>'lost' OR a.native_work<>'confirmed_absent'))
    AND NOT EXISTS(SELECT 1 FROM task_runtime_intents i WHERE i.task_id=t.id
        AND i.kind IN ('start','stop') AND i.state IN ('sending','unknown'))";

pub(super) const TASK_MANAGER_CLAIM_OWNER: &str = "COALESCE((SELECT json_extract(definition,'$.gate.claim')
    FROM accepted_definitions WHERE kind='workflow' ORDER BY revision DESC LIMIT 1),'auto')='owner'";

pub(super) const TASK_MANAGER_AUTO_DUE: &str = "COALESCE((
    SELECT COALESCE(json_extract(definition,'$.plan.manager'),'auto')='auto'
       AND (COALESCE(json_extract(definition,'$.gate.claim'),'auto')<>'owner'
        OR json_extract(t.counters,'$.manager_wait.value.reason') IS NOT 'gate:manager_claim')
    FROM accepted_definitions WHERE kind='workflow' ORDER BY revision DESC LIMIT 1),1)";

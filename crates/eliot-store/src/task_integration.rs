//! Durable preparation and publication of an exact Task candidate.

use super::check_runs::{
    TaskCheckOutcome, TaskCheckRun, TaskCheckStep, begin_frozen_check_tx,
    clean_secret_scan_receipt_on, enqueue_integration_checks, integration_check_work_on,
    publication_check_receipts_on, settle_integration_check_tx, supersede_integration_checks_tx,
};
use super::task_attempts::{accepted_code_review_on, load_task_execution_state_on};
use super::tasks::{
    apply_task_execution_state_tx, budget_workflow, set_integration_task_result_tx,
    set_publication_result_tx, settle_deferred_integration_controls_tx, sync_task_wait_tx,
    sync_timed_task_wait_tx, task_result_on, task_summary,
};
use super::*;
use eliot_core::api::{FrozenGitFetch, SecretScanKey, TaskResult, TaskStatus, TaskVerdictSubject};
use eliot_core::{
    AttemptStatus, CommandScope, IntegrationTaskOutcome, ProcessIdentity, TaskExecutionEvent,
    reduce_task_execution,
};
use serde::{Deserialize, Serialize};

pub use cleanup::{TaskCleanupEffect, TaskCleanupStep};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskPublicationCandidate {
    pub author: CommandScope,
    pub base: String,
    pub tree: String,
    pub commit: String,
    workflow_rev: i64,
    check_runs: Vec<String>,
}

pub struct TaskIntegrationStep {
    pub id: String,
    pub phase: IntegrationPhase,
    pub candidate: TaskPublicationCandidate,
    pub transport: FrozenGitFetch,
    pub new_oid: Option<String>,
    pub rebuild: Option<IntegrationRebuildInput>,
    rebuild_checks: Vec<String>,
    pub sender_boot: Option<String>,
    pub sender_armed: bool,
    pub sender_started: bool,
    pub sender_process: Option<ProcessIdentity>,
    pub origin_wait_expired: bool,
    updated_at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntegrationPhase {
    MergeTestPlanned,
    MergeTestSending,
    SquashPlanned,
    SquashSending,
    PushPlanned,
    PushSending,
    PushUnknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntegrationOutcome {
    Rejected,
    Published,
    LeaseLost,
    NotSent,
    Unknown,
    OriginUnreadable,
    Unexpected,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IntegrationRebuildInput {
    pub base: String,
    pub tree: String,
    pub commit: String,
    pub original_patch: Option<String>,
    pub rebuilt_patch: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct RebuildAdmission {
    rebuild: IntegrationRebuildInput,
    check_runs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    carried_review: Option<ReviewEvidence>,
}

#[derive(Serialize, Deserialize)]
struct ReviewEvidence {
    subject: TaskVerdictSubject,
    receipt: (String, String),
}

impl Store {
    pub fn integration_candidates(&self) -> Result<Vec<(String, String, String)>> {
        self.ensure_committed_reads()?;
        publication_queue_heads(&self.connection, None)
    }

    pub fn integration_candidate(&self, task: &str) -> Result<TaskPublicationCandidate> {
        self.ensure_committed_reads()?;
        current_candidate(&self.connection, task)
    }

    pub fn integration_steps(&self) -> Result<Vec<TaskIntegrationStep>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(
            "SELECT id FROM integration_steps WHERE kind<>'cleanup' AND state IN ('planned','sending','unknown')
             ORDER BY updated_at,id LIMIT 32"
        ));
        let rows = db!(statement.query_map([], |r| r.get::<_, String>(0)));
        rows.map(|row| read_step(&self.connection, &row.map_err(sql_error)?))
            .collect()
    }

    pub fn integration_step(&self, id: &str) -> Result<TaskIntegrationStep> {
        self.ensure_committed_reads()?;
        read_step(&self.connection, id)
    }

    pub fn wait_for_publication_preflight(&mut self, task: &str, now: i64) -> Result<()> {
        self.task_write(|tx| {
            if task_summary(tx, task)?.status == TaskStatus::Queued {
                sync_task_wait_tx(tx, task, Some("integration_preflight"), now)?;
            }
            Ok(())
        })
    }

    pub fn wait_for_integration_origin(&mut self, id: &str, now: i64) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if matches!(step.phase, IntegrationPhase::PushSending | IntegrationPhase::PushUnknown) {
                return Err(stale("An authorized push requires publication readback"));
            }
            let deadline = integration_deadline(tx, &step)?;
            let task = &step.candidate.author.task;
            if now < deadline {
                sync_timed_task_wait_tx(tx, task, Some("integration_origin_unreadable"), Some(deadline), now)?;
                return Ok(Vec::new());
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            // Keep the endpoint and local phase as proof that the Step never
            // authorized a push. The open row still fences the repository.
            db!(tx.execute(
                "UPDATE integration_steps SET outcome='remote_unreadable',updated_at=?2 WHERE id=?1",
                params![id, now],
            ));
            let state = load_task_execution_state_on(tx, task)?;
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationSettled {
                outcome: IntegrationTaskOutcome::Unknown,
            })?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            Ok(vec![integration_event(tx, task, id, "task.step_unknown", now)?])
        })
    }

    pub fn finish_unsent_origin_wait(
        &mut self,
        id: &str,
        observed: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if !step.origin_wait_expired || !core::api::is_git_oid(observed) {
                return Err(stale("Origin readback does not match the unsent IntegrationStep"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            let task = &step.candidate.author.task;
            let state = load_task_execution_state_on(tx, task)?;
            if state.status != TaskStatus::Held || state.held_reason.as_deref() != Some("integration_unknown")
                || state.rev != step.candidate.author.rev || state.r#gen != step.candidate.author.r#gen
            {
                return Err(stale("Task changed while awaiting origin"));
            }
            db!(tx.execute(
                "UPDATE integration_steps SET state='failed',outcome='remote_unreadable',observed_oid=?2,updated_at=?3 WHERE id=?1",
                params![id, observed, now],
            ));
            supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationSettled {
                outcome: IntegrationTaskOutcome::NotSent,
            })?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            let event = integration_event(tx, task, id, "task.integration_origin_restored", now)?;
            set_publication_result_tx(tx, task, event.seq, None)?;
            Ok(vec![event])
        })
    }

    pub fn plan_task_integration(
        &mut self,
        id: &str,
        candidate: &TaskPublicationCandidate,
        transport: &FrozenGitFetch,
        now: i64,
    ) -> Result<Event> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let task = &candidate.author.task;
            let state = load_task_execution_state_on(tx, task)?;
            if current_candidate(tx, task)? != *candidate
                || publication_queue_heads(tx, Some(task))?.is_empty()
                || transport.advertised_oid != candidate.base
                || transport.source_ref != "refs/heads/main"
            {
                return Err(stale("Candidate changed before planning"));
            }
            verify_admission(tx, candidate, transport)?;
            let transition =
                reduce_task_execution(&state, &TaskExecutionEvent::IntegrationStarted)?;
            insert_step(tx, id, "merge_test", candidate, transport, None, now)?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            integration_event(tx, task, id, "task.integration_planned", now)
        })
    }

    pub fn begin_integration_preparation(&mut self, id: &str, now: i64) -> Result<()> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            verify_admission(tx, &step.candidate, &step.transport)?;
            use IntegrationPhase::*;
            if matches!(step.phase, MergeTestPlanned | SquashPlanned) {
                db!(tx.execute(
                    "UPDATE integration_steps SET state='sending',updated_at=?2 WHERE id=?1",
                    params![id, now],
                ));
                sync_task_wait_tx(
                    tx,
                    &step.candidate.author.task,
                    Some("integration_preparing"),
                    now,
                )?;
            } else if !matches!(step.phase, MergeTestSending | SquashSending) {
                return Err(stale("Task preparation has already settled"));
            }
            Ok(())
        })
    }

    pub fn cancel_unpublished_integration(
        &mut self,
        id: &str,
        now: i64,
    ) -> Result<Option<Vec<Event>>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| cancel_preparation_tx(tx, &read_step(tx, id)?, now))
    }

    pub fn record_integration_current_base(
        &mut self,
        id: &str,
        next: &str,
        observed: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::MergeTestSending || step.candidate.base != observed {
                return Err(stale("Merge test has a different base or state"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            db!(tx.execute(
                "UPDATE integration_steps SET state='done',outcome='ok',observed_oid=?2,updated_at=?3 WHERE id=?1",
                params![id, observed, now],
            ));
            insert_step(tx, next, "squash", &step.candidate, &step.transport, None, now)?;
            Ok(Vec::new())
        })
    }

    /// Bind the prepared tree and every required CheckRun before checking it.
    pub fn record_integration_rebuild(
        &mut self,
        id: &str,
        rebuild: IntegrationRebuildInput,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::MergeTestSending
                || step.rebuild.is_some()
                || rebuild.base == step.candidate.base
                || [&rebuild.base, &rebuild.tree, &rebuild.commit]
                    .into_iter().any(|oid| !core::api::is_git_oid(oid))
                || [&rebuild.original_patch, &rebuild.rebuilt_patch].into_iter()
                    .flatten().any(|id| !core::api::is_git_oid(id))
            {
                return Err(stale("Merge test has no matching prepared tree"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            verify_admission(tx, &step.candidate, &step.transport)?;
            let scope = rebuild_scope(&step);
            let workflow_rev = step.candidate.workflow_rev;
            let subject = json!({
                "task":scope.task,"rev":scope.rev,"gen":scope.r#gen,"attempt_id":scope.attempt_id,
                "kind":"change","base":rebuild.base,"tree":rebuild.tree,"commit":rebuild.commit,
                "payload_digest":null,"workflow_rev":workflow_rev,
            });
            let check_runs = enqueue_integration_checks(tx, &scope, &subject, workflow_rev)?;
            let admission = RebuildAdmission { rebuild, check_runs, carried_review: None };
            db!(tx.execute(
                "UPDATE integration_steps SET admissions=?2,new_oid=?3,observed_oid=?4,updated_at=?5 WHERE id=?1",
                params![id, encode_json(&admission)?, admission.rebuild.commit, admission.rebuild.base, now],
            ));
            Ok(vec![integration_event(tx, &scope.task, id, "task.integration_rebuild_prepared", now)?])
        })
    }

    pub fn integration_check_work(&self, id: &str) -> Result<TaskCheckStep> {
        self.ensure_committed_reads()?;
        let step = read_step(&self.connection, id)?;
        require_rebuild(&step)?;
        integration_check_work_on(
            &self.connection,
            &rebuild_scope(&step),
            &step.rebuild_checks,
        )
    }

    pub fn begin_integration_check(
        &mut self,
        id: &str,
        run: &TaskCheckRun,
        environment_digest: &str,
        now: i64,
    ) -> Result<Option<String>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            require_rebuild(&step)?;
            if integration_control_pending(tx, &step.candidate.author.task)? {
                return Ok(None);
            }
            verify_admission(tx, &step.candidate, &step.transport)?;
            let current = integration_check_work_on(tx, &rebuild_scope(&step), &step.rebuild_checks)?;
            if !matches!(current, TaskCheckStep::Run(current) if current.id == run.id && current.subject_key == run.subject_key && !current.running) {
                return Ok(None);
            }
            begin_frozen_check_tx(tx, run, environment_digest, now)
        })
    }

    pub fn settle_integration_check(
        &mut self,
        id: &str,
        run: &TaskCheckRun,
        outcome: TaskCheckOutcome,
        now: i64,
    ) -> Result<bool> {
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            require_rebuild(&step)?;
            let current = integration_check_work_on(tx, &rebuild_scope(&step), &step.rebuild_checks)?;
            if !matches!(current, TaskCheckStep::Run(current) if current.id == run.id && current.subject_key == run.subject_key && current.running) {
                return Ok(false);
            }
            settle_integration_check_tx(tx, run, outcome, now)
        })
    }

    pub fn finish_integration_rebuild(
        &mut self,
        id: &str,
        scan: &SecretScanKey,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let rebuild = require_rebuild(&step)?;
            let scope = rebuild_scope(&step);
            if scan.base != rebuild.base || scan.tree != rebuild.tree || scan.tip != rebuild.commit
                || clean_secret_scan_receipt_on(tx, scan)?.is_none()
            {
                return Err(stale("Rebuilt candidate has no exact clean scan"));
            }
            let checked = publication_check_receipts_on(tx, &scope, step.candidate.workflow_rev, &step.rebuild_checks)?;
            if integration_control_pending(tx, &scope.task)? {
                db!(tx.execute(
                    "UPDATE integration_steps SET state='done',outcome='rebased',updated_at=?2 WHERE id=?1",
                    params![id, now],
                ));
                return finish_cancelled_preparation(tx, &step, now);
            }
            verify_admission(tx, &step.candidate, &step.transport)?;
            let carried_review = if !checked.is_empty() && rebuild.original_patch.is_some()
                && rebuild.original_patch == rebuild.rebuilt_patch
            {
                publication_review_on(tx, &step.candidate)?
            } else {
                None
            };
            let review = (task_summary(tx, &scope.task)?.review || checked.is_empty()) && carried_review.is_none();
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationSettled {
                outcome: IntegrationTaskOutcome::Rebased { review },
            })?;
            let admission = RebuildAdmission { rebuild: rebuild.clone(), check_runs: step.rebuild_checks.clone(), carried_review };
            db!(tx.execute(
                "UPDATE integration_steps SET state='done',outcome='rebased',admissions=?2,updated_at=?3 WHERE id=?1",
                params![id, encode_json(&admission)?, now],
            ));
            set_integration_task_result_tx(tx, &scope.task, Some(&TaskResult::Change {
                scope: scope.clone(), base: rebuild.base.clone(), tree: rebuild.tree.clone(),
                commit: rebuild.commit.clone(), workflow_rev: step.candidate.workflow_rev,
                check_run_ids: Some(admission.check_runs), check_run_id: None,
                secret_scan: Some(Box::new(scan.clone())),
            }))?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            let event = insert_daemon_event(tx, now, "task.step_rebased", "task", None, None, json!({
                "task_id":scope.task,"step_id":id,"base":rebuild.base,"tree":rebuild.tree,"commit":rebuild.commit,
                "review_required":review,"carried_review":admission.carried_review.as_ref().map(|review| &review.receipt),
                "original_patch":rebuild.original_patch,"rebuilt_patch":rebuild.rebuilt_patch,
            }))?;
            Ok(vec![event])
        })
    }

    pub fn record_integration_squash(
        &mut self,
        id: &str,
        push_id: &str,
        new_oid: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::SquashSending || !core::api::is_git_oid(new_oid) {
                return Err(stale("Task squash has no matching preparation intent"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            db!(tx.execute(
                "UPDATE integration_steps SET state='done',outcome='ok',new_oid=?2,updated_at=?3 WHERE id=?1",
                params![id, new_oid, now],
            ));
            insert_step(tx, push_id, "push_main", &step.candidate, &step.transport, Some(new_oid), now)?;
            Ok(Vec::new())
        })
    }

    pub fn integration_scan_scope(&self, id: &str) -> Result<CommandScope> {
        self.ensure_committed_reads()?;
        let step = read_step(&self.connection, id)?;
        let state = load_task_execution_state_on(&self.connection, &step.candidate.author.task)?;
        let attempt = state
            .current_attempt
            .ok_or_else(|| stale("Task Attempt is unavailable"))?;
        Ok(CommandScope {
            op_id: id.to_owned(),
            task: attempt.task,
            rev: state.rev,
            r#gen: attempt.r#gen,
            attempt_id: attempt.id,
        })
    }

    pub fn begin_integration_push(
        &mut self,
        id: &str,
        scan: &SecretScanKey,
        sender_boot: &str,
        now: i64,
    ) -> Result<()> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::PushPlanned
                || step.new_oid.as_deref() != Some(scan.tip.as_str())
                || step.candidate.base != scan.base
                || step.candidate.tree != scan.tree
            {
                return Err(stale(
                    "Secret scan does not match the prepared outgoing range",
                ));
            }
            let mut admissions = verify_admission(tx, &step.candidate, &step.transport)?;
            admissions["secret_scan"] = json!({
                "key":scan, "receipt":clean_secret_scan_receipt_on(tx, scan)?
                    .ok_or_else(|| stale("Outgoing range has no clean secret scan receipt"))?,
            });
            db!(tx.execute(
                "UPDATE integration_steps
                 SET state='sending',admissions=?2,sender_boot=?3,updated_at=?4 WHERE id=?1",
                params![id, encode_json(&admissions)?, sender_boot, now],
            ));
            sync_task_wait_tx(
                tx,
                &step.candidate.author.task,
                Some("integration_readback"),
                now,
            )
        })
    }

    pub fn arm_task_integration_sender(&mut self, id: &str) -> Result<()> {
        self.task_write(|tx| {
            cleanup::require_cleanup_sender_tx(tx, id)?;
            let count = db!(tx.execute(
                "UPDATE integration_steps SET sender_armed=1,sender_started=1 WHERE id=?1 AND kind IN ('push_main','cleanup')
                   AND state='sending' AND sender_boot IS NOT NULL AND sender_armed=0
                   AND (kind<>'cleanup' OR sender_started=0)",
                [id],
            ));
            require_sender_write(count)
        })
    }

    pub fn record_task_integration_sender(
        &mut self,
        id: &str,
        process: &ProcessIdentity,
    ) -> Result<()> {
        self.task_write(|tx| {
            let count = db!(tx.execute(
                "UPDATE integration_steps SET sender_process=?2
                 WHERE id=?1 AND state='sending' AND sender_armed=1 AND sender_process IS NULL",
                params![id, encode_json(process)?],
            ));
            require_sender_write(count)
        })
    }

    pub fn close_task_integration_sender(&mut self, id: &str) -> Result<()> {
        self.task_write(|tx| {
            let count = db!(tx.execute(
                "UPDATE integration_steps SET sender_armed=0,sender_process=NULL
                 WHERE id=?1 AND state IN ('sending','unknown') AND sender_armed=1",
                [id],
            ));
            require_sender_write(count)
        })
    }

    pub fn settle_task_integration(
        &mut self,
        id: &str,
        outcome: IntegrationOutcome,
        observed_oid: Option<&str>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            use IntegrationOutcome::*;
            let step = read_step(tx, id)?;
            match (outcome, step.phase) {
                (Published | NotSent | Unknown | OriginUnreadable, IntegrationPhase::PushSending | IntegrationPhase::PushUnknown)
                | (LeaseLost, IntegrationPhase::PushPlanned | IntegrationPhase::PushSending)
                | (Unexpected | Rejected, IntegrationPhase::MergeTestPlanned | IntegrationPhase::MergeTestSending
                    | IntegrationPhase::SquashPlanned | IntegrationPhase::SquashSending | IntegrationPhase::PushPlanned) => {}
                _ => return Err(stale("Publication outcome does not match its journal state")),
            }
            let task = &step.candidate.author.task;
            let state = load_task_execution_state_on(tx, task)?;
            if state.rev != step.candidate.author.rev || state.r#gen != step.candidate.author.r#gen {
                return Err(stale("Publication no longer matches Task revision and generation"));
            }
            if matches!(outcome, Unknown | OriginUnreadable) {
                if state.status == TaskStatus::Held {
                    db!(tx.execute(
                        "UPDATE integration_steps SET observed_oid=?2,updated_at=?3 WHERE id=?1",
                        params![id, observed_oid, now],
                    ));
                    return Ok(Vec::new());
                }
                if outcome == OriginUnreadable {
                    let deadline = integration_deadline(tx, &step)?;
                    if now < deadline {
                        db!(tx.execute(
                            "UPDATE integration_steps SET state='unknown',outcome='remote_unreadable'
                             WHERE id=?1",
                            [id],
                        ));
                        sync_timed_task_wait_tx(tx, task, Some("integration_origin_unreadable"), Some(deadline), now)?;
                        return Ok(Vec::new());
                    }
                }
            }
            if outcome == NotSent && observed_oid != Some(step.candidate.base.as_str())
                || outcome == Published && (!observed_oid.is_some_and(core::api::is_git_oid)
                    || !step.new_oid.as_deref().is_some_and(core::api::is_git_oid))
            {
                return Err(stale("Publication readback does not identify the required Git objects"));
            }
            let (phase, name, event_kind, result) = match outcome {
                Published => ("done", "published", "task.step_merged", IntegrationTaskOutcome::Published),
                LeaseLost => ("failed", "lease_lost", "task.step_lease_lost", IntegrationTaskOutcome::LeaseLost),
                Unknown | OriginUnreadable => ("unknown", "unknown", "task.step_unknown", IntegrationTaskOutcome::Unknown),
                Unexpected => ("failed", "unexpected", "task.step_unexpected", IntegrationTaskOutcome::Unexpected),
                Rejected => ("failed", "rejected", "task.step_rejected", IntegrationTaskOutcome::Rejected),
                NotSent => {
                    let prior: bool = db!(tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM integration_steps
                         WHERE task_id=?1 AND rev=?2 AND gen=?3 AND state='failed'
                           AND outcome='not_sent' AND input=?4)",
                        params![task, state.rev, state.r#gen, encode_json(&step.candidate)?],
                        |row| row.get(0),
                    ));
                    let (event, result) = if prior {
                        ("task.step_not_sent_exhausted", IntegrationTaskOutcome::RetryExhausted)
                    } else {
                        ("task.integration_not_sent", IntegrationTaskOutcome::NotSent)
                    };
                    ("failed", "not_sent", event, result)
                }
            };
            db!(tx.execute(
                "UPDATE integration_steps SET state=?2,outcome=?3,observed_oid=?4,updated_at=?5 WHERE id=?1",
                params![id, phase, name, observed_oid, now],
            ));
            if !matches!(outcome, Published | Unknown | OriginUnreadable) && integration_control_pending(tx, task)? {
                return finish_cancelled_preparation(tx, &step, now);
            }
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationSettled { outcome: result })?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            let event = integration_event(tx, task, id, event_kind, now)?;
            supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
            if result == IntegrationTaskOutcome::NotSent && transition.state.status == TaskStatus::Integrating {
                insert_step(tx, &ulid::Ulid::new().to_string(), "push_main", &step.candidate, &step.transport, step.new_oid.as_deref(), now)?;
            } else {
                let ticket = if transition.state.status == TaskStatus::Queued { event.seq } else { 0 };
                let merged = if outcome == Published { step.new_oid.as_deref() } else { None };
                set_publication_result_tx(tx, task, ticket, merged)?;
            }
            if outcome == Rejected {
                set_integration_task_result_tx(tx, task, None)?;
            }
            let mut events = vec![event];
            if outcome == Published {
                events.extend(settle_deferred_integration_controls_tx(tx, task, true, now)?);
            }
            Ok(events)
        })
    }
}

fn integration_control_pending(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT pending_edit_id IS NOT NULL OR EXISTS(
            SELECT 1 FROM json_each(t.pending)
             WHERE CASE WHEN type='object' THEN json_extract(value,'$.kind') ELSE value END
                 IN ('cancel','owner_stop'))
         FROM tasks t WHERE id=?1",
        [task],
        |row| row.get(0),
    )))
}

fn cancel_preparation_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    now: i64,
) -> Result<Option<Vec<Event>>> {
    if matches!(
        step.phase,
        IntegrationPhase::PushSending | IntegrationPhase::PushUnknown
    ) || !integration_control_pending(tx, &step.candidate.author.task)?
    {
        return Ok(None);
    }
    // A completed CheckRun remains the evidence for the local step even when
    // a control wins the Task transition after a crash or before the next tick.
    let checked = step.rebuild.is_some()
        && !step.rebuild_checks.is_empty()
        && matches!(
            integration_check_work_on(tx, &rebuild_scope(step), &step.rebuild_checks)?,
            TaskCheckStep::Empty
        );
    let (state, outcome) = if checked {
        ("done", "rebased")
    } else {
        ("cancelled", "cancelled")
    };
    db!(tx.execute(
        "UPDATE integration_steps SET state=?2,outcome=?3,updated_at=?4 WHERE id=?1",
        params![step.id, state, outcome, now],
    ));
    finish_cancelled_preparation(tx, step, now).map(Some)
}

fn finish_cancelled_preparation(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    now: i64,
) -> Result<Vec<Event>> {
    let task = &step.candidate.author.task;
    supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
    let mut events = vec![integration_event(
        tx,
        task,
        &step.id,
        "task.step_cancelled",
        now,
    )?];
    events.extend(settle_deferred_integration_controls_tx(
        tx, task, false, now,
    )?);
    Ok(events)
}

fn require_rebuild(step: &TaskIntegrationStep) -> Result<&IntegrationRebuildInput> {
    step.rebuild
        .as_ref()
        .filter(|_| step.phase == IntegrationPhase::MergeTestSending)
        .ok_or_else(|| stale("Merge test has no prepared check subject"))
}

fn rebuild_scope(step: &TaskIntegrationStep) -> CommandScope {
    CommandScope {
        op_id: step.id.clone(),
        ..step.candidate.author.clone()
    }
}

fn publication_queue_heads(
    conn: &Connection,
    task: Option<&str>,
) -> Result<Vec<(String, String, String)>> {
    let mut statement = db!(conn.prepare_cached(
        "WITH heads AS (
             SELECT p.repo_common_dir,MIN(t.queue_ticket) AS ticket
             FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             WHERE t.status IN ('queued','review') AND t.queue_ticket>0
               AND json_extract(t.result,'$.kind')='change'
             GROUP BY p.repo_common_dir
         )
         SELECT t.id,t.project_id,p.repo_common_dir FROM tasks t
         JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
         JOIN project_registrations p ON p.id=t.project_id
         JOIN heads h ON h.repo_common_dir=p.repo_common_dir AND h.ticket=t.queue_ticket
         WHERE t.status='queued' AND a.status IN ('parked','stopped')
           AND (?1 IS NULL OR t.id=?1)
           AND NOT EXISTS(SELECT 1 FROM integration_steps s WHERE s.common_dir=p.repo_common_dir AND s.kind<>'cleanup'
                          AND s.state IN ('planned','sending','unknown'))
         ORDER BY t.queue_ticket,t.id LIMIT 32"
    ));
    let rows = db!(statement.query_map([task], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))));
    rows.collect::<rusqlite::Result<_>>().map_err(sql_error)
}

fn verify_admission(
    conn: &Connection,
    candidate: &TaskPublicationCandidate,
    transport: &FrozenGitFetch,
) -> Result<Value> {
    let task = &candidate.author.task;
    let summary = task_summary(conn, task)?;
    if current_candidate(conn, task)? != *candidate {
        return Err(stale(
            "Publication candidate no longer has the current Task revision",
        ));
    }
    let (pending, dependencies_done): (bool, bool) = db!(conn.query_row(
        "SELECT json_array_length(t.pending)<>0 OR t.pending_edit_id IS NOT NULL,
         NOT EXISTS(SELECT 1 FROM json_each(p.definition,'$.depends') d
                    LEFT JOIN tasks dependency ON dependency.id=d.value
                    WHERE dependency.status IS NOT 'done')
         FROM tasks t JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev WHERE t.id=?1",
        [task],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    let project = super::projects::project_registration_tx(conn, &summary.project_id)?
        .ok_or_else(|| stale("Publication project registration is unavailable"))?;
    if pending
        || !dependencies_done
        || project.id != transport.repository
        || project.revision != transport.registration_revision
        || project.checkout != transport.canonical_checkout
        || project.repo_common_dir != transport.common_dir
        || project
            .git
            .as_ref()
            .and_then(|git| git.publication.as_ref())
            .and_then(|publication| publication.remotes.get(&transport.remote))
            != Some(&transport.endpoint)
    {
        return Err(stale(
            "Publication is blocked by a changed dependency, target or owner control",
        ));
    }
    let (workflow_rev, workflow) = budget_workflow(conn)?;
    if workflow_rev != candidate.workflow_rev || workflow.gate.merge != "auto" {
        return Err(stale(
            "Publication requires the current workflow and merge gate",
        ));
    }
    let checks = publication_check_receipts_on(
        conn,
        &candidate.author,
        workflow_rev,
        &candidate.check_runs,
    )?;
    let review = publication_review_on(conn, candidate)?.map(|review| review.receipt);
    let review_required = summary.review || checks.is_empty();
    if review_required && review.is_none() {
        return Err(stale(
            "Publication requires an accepted Verdict for the exact Candidate",
        ));
    }
    Ok(json!({"workflow_rev":workflow_rev,"merge_gate":"auto","checks":checks,"review":review}))
}

fn publication_review_on(
    conn: &Connection,
    candidate: &TaskPublicationCandidate,
) -> Result<Option<ReviewEvidence>> {
    let scope = &candidate.author;
    let subject = TaskVerdictSubject::CodeCandidate {
        task_id: scope.task.clone(),
        rev: scope.rev,
        r#gen: scope.r#gen,
        base: candidate.base.clone(),
        tree: candidate.tree.clone(),
        commit: candidate.commit.clone(),
    };
    if let Some(receipt) = accepted_code_review_on(conn, &subject)? {
        return Ok(Some(ReviewEvidence { subject, receipt }));
    }
    let raw: Option<String> = db!(conn.query_row(
        "SELECT admissions FROM integration_steps WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4
           AND kind='merge_test' AND state='done' AND outcome='rebased' AND new_oid=?5 AND admissions IS NOT NULL",
        params![scope.op_id, scope.task, scope.rev, scope.r#gen, candidate.commit],
        |row| row.get(0),
    ).optional());
    let Some(raw) = raw else {
        return Ok(None);
    };
    let RebuildAdmission {
        rebuild,
        check_runs,
        carried_review,
    } = decode_step(&raw)?;
    let Some(evidence) = carried_review else {
        return Ok(None);
    };
    if rebuild.base != candidate.base
        || rebuild.tree != candidate.tree
        || rebuild.commit != candidate.commit
        || check_runs != candidate.check_runs
        || check_runs.is_empty()
        || rebuild.original_patch.is_none()
        || rebuild.original_patch != rebuild.rebuilt_patch
        || evidence.subject.coordinates() != (scope.task.as_str(), scope.rev, scope.r#gen)
        || accepted_code_review_on(conn, &evidence.subject)?.as_ref() != Some(&evidence.receipt)
    {
        return Ok(None);
    }
    Ok(Some(evidence))
}

fn current_candidate(conn: &Connection, task: &str) -> Result<TaskPublicationCandidate> {
    let state = load_task_execution_state_on(conn, task)?;
    if !matches!(state.status, TaskStatus::Queued | TaskStatus::Integrating)
        || !state.current_attempt.as_ref().is_some_and(|attempt| {
            matches!(
                attempt.status,
                AttemptStatus::Parked | AttemptStatus::Stopped
            )
        })
    {
        return Err(stale("Task has no drained queued Candidate"));
    }
    let Some(TaskResult::Change {
        scope,
        base,
        tree,
        commit,
        workflow_rev,
        check_run_ids: Some(check_runs),
        ..
    }) = task_result_on(conn, task)?
    else {
        return Err(stale("Task has no frozen Candidate and required checks"));
    };
    if scope.task != task || scope.rev != state.rev || scope.r#gen != state.r#gen {
        return Err(stale("Task result has a stale revision or generation"));
    }
    Ok(TaskPublicationCandidate {
        author: scope,
        base,
        tree,
        commit,
        workflow_rev,
        check_runs,
    })
}

fn read_step(conn: &Connection, id: &str) -> Result<TaskIntegrationStep> {
    let row = db!(conn.query_row(
        "SELECT kind,state,input,transport,new_oid,sender_boot,sender_armed,sender_process,sender_started,admissions,updated_at,
                COALESCE(outcome='remote_unreadable',0) AND state<>'unknown'
         FROM integration_steps WHERE id=?1",
        [id], |row| Ok((
            row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
            row.get::<_, String>(3)?, row.get(4)?, row.get(5)?, row.get(6)?,
            row.get::<_, Option<String>>(7)?, row.get(8)?, row.get::<_, Option<String>>(9)?, row.get(10)?, row.get(11)?,
        )),
    ));
    let phase = match (row.0.as_str(), row.1.as_str()) {
        ("merge_test", "planned") => IntegrationPhase::MergeTestPlanned,
        ("merge_test", "sending") => IntegrationPhase::MergeTestSending,
        ("squash", "planned") => IntegrationPhase::SquashPlanned,
        ("squash", "sending") => IntegrationPhase::SquashSending,
        ("push_main", "planned") => IntegrationPhase::PushPlanned,
        ("push_main", "sending") => IntegrationPhase::PushSending,
        ("push_main", "unknown") => IntegrationPhase::PushUnknown,
        _ => return Err(stale("Task IntegrationStep has already settled")),
    };
    let (rebuild, rebuild_checks) = match (phase, row.9.as_deref()) {
        (IntegrationPhase::MergeTestSending, Some(raw)) => {
            let admission: RebuildAdmission = decode_step(raw)?;
            (Some(admission.rebuild), admission.check_runs)
        }
        _ => (None, Vec::new()),
    };
    Ok(TaskIntegrationStep {
        id: id.to_owned(),
        phase,
        candidate: decode_step(&row.2)?,
        transport: decode_step(&row.3)?,
        new_oid: row.4,
        rebuild,
        rebuild_checks,
        sender_boot: row.5,
        sender_armed: row.6,
        sender_process: row.7.as_deref().map(decode_step).transpose()?,
        sender_started: row.8,
        updated_at: row.10,
        origin_wait_expired: row.11,
    })
}

fn integration_deadline(conn: &Connection, step: &TaskIntegrationStep) -> Result<i64> {
    let raw: String = db!(conn.query_row(
        "SELECT definition FROM accepted_definitions WHERE kind='workflow' AND revision=?1",
        [step.candidate.workflow_rev],
        |row| row.get(0),
    ));
    let workflow: core::api::WorkflowDefinition = decode_step(&raw)?;
    let ttl = i64::try_from(workflow.limits.integrate_ttl_min)
        .unwrap_or(i64::MAX)
        .saturating_mul(60_000);
    Ok(step.updated_at.saturating_add(ttl))
}

fn insert_step(
    tx: &Transaction<'_>,
    id: &str,
    kind: &str,
    input: &TaskPublicationCandidate,
    transport: &FrozenGitFetch,
    new_oid: Option<&str>,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,transport,new_oid,updated_at)
         VALUES (?1,?2,?3,?4,?5,?6,'planned',?7,?8,?9,?10)",
        params![id,input.author.task,input.author.rev,input.author.r#gen,transport.common_dir,
            kind,encode_json(input)?,encode_json(transport)?,new_oid,now],
    ));
    Ok(())
}

fn integration_event(
    tx: &Transaction<'_>,
    task: &str,
    id: &str,
    kind: &str,
    now: i64,
) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        kind,
        "task",
        None,
        None,
        json!({"task_id":task,"step_id":id}),
    )
}

fn require_sender_write(count: usize) -> Result<()> {
    if count == 1 {
        Ok(())
    } else {
        Err(stale("Publication sender lost its custody intent"))
    }
}

fn decode_step<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid retained IntegrationStep",
        )
    })
}

fn stale(message: &str) -> Error {
    Error::new(ErrorCode::StaleSubject, message)
}

mod cleanup {
    //! Terminal Workspace effects use the integration journal without a publication ticket.

    use super::*;
    use crate::task_attempts::{
        TASK_WORKSPACE_CLEANUPS, settle_task_cleanup_workspace_tx, task_cleanup_workspace_on,
    };
    use eliot_core::api::{OwnerWait, is_git_oid};

    #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum TaskCleanupEffect {
        Archive,
        RemoveWorktree,
        RemoveBranch,
    }

    #[derive(Clone, Copy, Serialize, Deserialize)]
    struct CleanupAdmission {
        effect: TaskCleanupEffect,
        workflow_rev: Option<i64>,
    }

    #[derive(Serialize, Deserialize)]
    struct CleanupInput {
        scope: CommandScope,
    }

    pub struct TaskCleanupStep {
        pub id: String,
        pub workspace: TaskWorkspaceCustody,
        pub quiescent: bool,
        pub archive_tip: Option<String>,
        pub tip: Option<String>,
        pub effect: TaskCleanupEffect,
        pub reconciling: bool,
        pub sender_boot: Option<String>,
        pub sender_armed: bool,
        pub sender_process: Option<ProcessIdentity>,
        task_rev: i64,
        admission: CleanupAdmission,
    }

    impl Store {
        pub fn has_due_task_cleanup(&self, task: &str, now: i64) -> Result<bool> {
            self.ensure_committed_reads()?;
            Ok(db!(self.connection.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM ({TASK_WORKSPACE_CLEANUPS}) WHERE task_id=?1 AND deadline<=?2)"),
                params![task, now], |row| row.get(0),
            )))
        }

        pub fn plan_task_cleanup(
            &mut self,
            task: &str,
            now: i64,
        ) -> Result<Option<TaskCleanupStep>> {
            self.ensure_task_control_durable()?;
            self.task_write(|tx| {
                let row = db!(tx.query_row(
                    &format!("SELECT scope_json,id,state,rev FROM ({TASK_WORKSPACE_CLEANUPS})
                         WHERE task_id=?1 AND deadline<=?2 ORDER BY deadline,scope_json LIMIT 1"),
                    params![task, now],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?, row.get::<_, i64>(3)?)),
                ).optional());
                let Some((scope, id, state, rev)) = row else { return Ok(None) };
                if let Some(id) = id && state.as_deref() != Some("failed") {
                    return read_cleanup(tx, &id).map(Some);
                }
                let scope: CommandScope = decode_step(&scope)?;
                let (workspace, archive, _) = task_cleanup_workspace_on(tx, &scope)?;
                let preparation = workspace.preparation.ok_or_else(cleanup_integrity)?;
                let id = ulid::Ulid::new().to_string();
                let admission = CleanupAdmission { effect: TaskCleanupEffect::Archive, workflow_rev: None };
                let generation = scope.r#gen;
                db!(tx.execute(
                    "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,transport,admissions,new_oid,updated_at)
                     VALUES (?1,?2,?3,?4,?5,'cleanup','planned',?6,'null',?7,?8,?9)",
                    params![id,task,rev,generation,preparation.repo_common_dir,
                        encode_json(&CleanupInput { scope })?,encode_json(&admission)?,archive,now],
                ));
                read_cleanup(tx, &id).map(Some)
            })
        }

        pub fn task_cleanup_step(&self, id: &str) -> Result<TaskCleanupStep> {
            self.ensure_committed_reads()?;
            read_cleanup(&self.connection, id)
        }

        pub fn begin_task_cleanup_effect(
            &mut self,
            id: &str,
            tip: &str,
            boot: &str,
            now: i64,
        ) -> Result<()> {
            self.ensure_task_control_durable()?;
            self.task_write(|tx| {
                let mut step = read_cleanup(tx, id)?;
                if step.reconciling || !is_git_oid(tip) || step.tip.as_deref().is_some_and(|saved| saved != tip) {
                    return Err(cleanup_integrity());
                }
                require_cleanup_workspace_tx(tx, &step)?;
                require_cleanup_writers_closed(tx, &step)?;
                if step.effect != TaskCleanupEffect::Archive {
                    if step.archive_tip.as_deref() != Some(tip) {
                        return Err(cleanup_integrity());
                    }
                    let (rev, workflow) = budget_workflow(tx)?;
                    if workflow.gate.cleanup != "auto" {
                        return Err(Error::new(ErrorCode::NotAllowed, "The cleanup Gate requires Owner approval"));
                    }
                    step.admission.workflow_rev = Some(rev);
                }
                db!(tx.execute(
                    "UPDATE integration_steps SET state='sending',new_oid=?2,admissions=?3,sender_boot=?4,
                       outcome=NULL,updated_at=?5 WHERE id=?1",
                    params![id,tip,encode_json(&step.admission)?,boot,now],
                ));
                Ok(())
            })
        }

        pub fn require_task_cleanup_effect(&mut self, id: &str) -> Result<()> {
            self.ensure_task_control_durable()?;
            self.task_write(|tx| require_cleanup_sender_tx(tx, id))
        }

        pub fn settle_task_cleanup_effect(
            &mut self,
            id: &str,
            applied: bool,
            now: i64,
        ) -> Result<Vec<Event>> {
            self.ensure_task_control_durable()?;
            self.task_write(|tx| {
                let step = read_cleanup(tx, id)?;
                require_cleanup_workspace_tx(tx, &step)?;
                if !step.reconciling {
                    return Err(cleanup_integrity());
                }
                let tip = step.tip.as_deref().filter(|tip| is_git_oid(tip)).ok_or_else(cleanup_integrity)?;
                let scope = &step.workspace.scope;
                if !applied {
                    db!(tx.execute(
                        "UPDATE integration_steps SET state='failed',outcome='not_sent',sender_armed=0,
                         sender_process=NULL,updated_at=?2 WHERE id=?1", params![id,now],
                    ));
                    return wait_cleanup_tx(tx, &step, "effect_absent", now, true);
                }
                let (state, effect, event) = match step.effect {
                    TaskCleanupEffect::Archive => {
                        settle_task_cleanup_workspace_tx(tx, scope, tip, false, now)?;
                        ("planned", TaskCleanupEffect::RemoveWorktree, "task.workspace_archived")
                    }
                    TaskCleanupEffect::RemoveWorktree => {
                        ("planned", TaskCleanupEffect::RemoveBranch, "task.workspace_checkout_removed")
                    }
                    TaskCleanupEffect::RemoveBranch => {
                        settle_task_cleanup_workspace_tx(tx, scope, tip, true, now)?;
                        ("done", TaskCleanupEffect::RemoveBranch, "task.workspace_removed")
                    }
                };
                db!(tx.execute(
                    "UPDATE integration_steps SET state=?2,admissions=?3,sender_boot=NULL,sender_armed=0,
                     sender_started=0,sender_process=NULL,outcome=CASE WHEN ?2='done' THEN 'ok' END,
                     observed_oid=?4,updated_at=?5 WHERE id=?1",
                    params![id,state,encode_json(&CleanupAdmission { effect, workflow_rev: None })?,tip,now],
                ));
                super::super::coordination::sync_owner_wait_tx(tx, &wait_key(&step), None, now)?;
                Ok(vec![integration_event(tx, &scope.task, id, event, now)?])
            })
        }

        pub fn defer_task_cleanup(
            &mut self,
            id: &str,
            reason: &str,
            now: i64,
        ) -> Result<Vec<Event>> {
            self.task_write(|tx| {
                let step = read_cleanup(tx, id)?;
                wait_cleanup_tx(tx, &step, reason, now, false)
            })
        }
    }

    fn read_cleanup(conn: &Connection, id: &str) -> Result<TaskCleanupStep> {
        let (input, admission, state, tip, boot, armed, process, rev, common) = db!(conn.query_row(
            "SELECT input,admissions,state,new_oid,sender_boot,sender_armed,sender_process,rev,common_dir
             FROM integration_steps WHERE id=?1 AND kind='cleanup' AND state IN ('planned','sending','unknown')",
            [id], |row| Ok((row.get::<_, String>(0)?,row.get::<_, String>(1)?,row.get::<_, String>(2)?,
                row.get(3)?,row.get(4)?,row.get(5)?,row.get::<_, Option<String>>(6)?,row.get(7)?,row.get::<_, String>(8)?)),
        ));
        let input: CleanupInput = decode_step(&input)?;
        let admission: CleanupAdmission = decode_step(&admission)?;
        let (workspace, archive_tip, quiescent) = task_cleanup_workspace_on(conn, &input.scope)?;
        if workspace
            .preparation
            .as_ref()
            .is_none_or(|workspace| workspace.repo_common_dir != common)
        {
            return Err(cleanup_integrity());
        }
        Ok(TaskCleanupStep {
            id: id.to_owned(),
            workspace,
            quiescent,
            archive_tip,
            tip,
            effect: admission.effect,
            reconciling: state != "planned",
            sender_boot: boot,
            sender_armed: armed,
            sender_process: process.as_deref().map(decode_step).transpose()?,
            task_rev: rev,
            admission,
        })
    }

    pub(super) fn require_cleanup_sender_tx(conn: &Transaction<'_>, id: &str) -> Result<()> {
        let cleanup: bool = db!(conn.query_row(
            "SELECT kind='cleanup' FROM integration_steps WHERE id=?1",
            [id],
            |row| row.get(0)
        ));
        if !cleanup {
            return Ok(());
        }
        let step = read_cleanup(conn, id)?;
        require_cleanup_workspace_tx(conn, &step)?;
        require_cleanup_writers_closed(conn, &step)?;
        if !step.reconciling {
            return Err(cleanup_integrity());
        }
        if step.effect != TaskCleanupEffect::Archive {
            let (rev, workflow) = budget_workflow(conn)?;
            if step.admission.workflow_rev != Some(rev) || workflow.gate.cleanup != "auto" {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "The cleanup Gate changed before the effect",
                ));
            }
        }
        Ok(())
    }

    fn require_cleanup_workspace_tx(conn: &Connection, step: &TaskCleanupStep) -> Result<()> {
        let scope = &step.workspace.scope;
        let eligible: bool = db!(conn.query_row(
            "SELECT status IN ('done','cancelled') AND rev=?2 FROM tasks WHERE id=?1",
            params![scope.task, step.task_rev],
            |row| row.get(0),
        ));
        if !eligible || !step.quiescent {
            return Err(Error::new(
                ErrorCode::AgentNotQuiescent,
                "Terminal Workspace needs confirmed writer exit",
            ));
        }
        Ok(())
    }

    fn require_cleanup_writers_closed(tx: &Transaction<'_>, step: &TaskCleanupStep) -> Result<()> {
        let workspace = &step
            .workspace
            .preparation
            .as_ref()
            .ok_or_else(cleanup_integrity)?
            .worktree_path;
        crate::work_truth::require_no_checkpoint_restore(tx, workspace)?;
        crate::work_truth::require_restore_workspace_idle(tx, workspace)
    }

    fn wait_key(step: &TaskCleanupStep) -> String {
        format!("task-cleanup:{}", step.workspace.scope.attempt_id)
    }

    fn wait_cleanup_tx(
        tx: &Transaction<'_>,
        step: &TaskCleanupStep,
        reason: &str,
        now: i64,
        absent: bool,
    ) -> Result<Vec<Event>> {
        let previous: Option<String> = db!(tx.query_row(
            "SELECT outcome FROM integration_steps WHERE id=?1",
            [&step.id],
            |row| row.get(0),
        ));
        if !absent {
            db!(tx.execute(
                "UPDATE integration_steps SET state=CASE WHEN state='sending' THEN 'unknown' ELSE state END,
                 outcome=?2,updated_at=?3 WHERE id=?1", params![step.id,reason,now],
            ));
        }
        let (next_step, owner_action) = match reason {
            "cleanup_gate" => (
                "Swarm will recheck the current cleanup policy.",
                Some("Keep the archive or set the workflow cleanup Gate to auto."),
            ),
            "dirty_workspace" => (
                "Swarm will recheck the archived Workspace.",
                Some("Preserve or remove uncommitted files before cleanup can proceed."),
            ),
            "effect_absent" => (
                "Swarm will plan a fresh cleanup after confirming Workspace custody.",
                None,
            ),
            _ if step.reconciling => (
                "Swarm will read the Workspace and refs again before authorizing any further effect.",
                None,
            ),
            _ => (
                "Swarm will probe Workspace identity and writer custody again.",
                None,
            ),
        };
        super::super::coordination::sync_owner_wait_tx(
            tx,
            &wait_key(step),
            Some(&OwnerWait {
                reason: format!("task_cleanup_{reason}"),
                next_step: next_step.to_owned(),
                next_at_ms: Some(now.saturating_add(30000)),
                owner_action: owner_action.map(str::to_owned),
            }),
            now,
        )?;
        if !absent && previous.as_deref() == Some(reason) {
            return Ok(Vec::new());
        }
        let scope = &step.workspace.scope;
        Ok(vec![insert_daemon_event(
            tx,
            now,
            "task.workspace_cleanup_wait",
            "task",
            None,
            None,
            json!({"task_id":scope.task,"step_id":step.id,"workspace_id":scope.attempt_id,"reason":reason}),
        )?])
    }

    fn cleanup_integrity() -> Error {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Cleanup IntegrationStep does not match its retained Workspace",
        )
    }
}

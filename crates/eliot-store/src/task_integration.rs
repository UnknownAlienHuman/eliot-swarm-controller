//! Durable preparation and publication of an exact Task candidate.

use super::check_runs::{
    TaskCheckOutcome, TaskCheckReceipt, TaskCheckRun, TaskCheckStep, begin_frozen_check_tx,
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
    pub access_unknown: bool,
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
    AccessUnknown,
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
            "SELECT id FROM integration_steps WHERE state IN ('planned','sending','unknown')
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

    pub fn verify_integration_target(&self, step: &TaskIntegrationStep) -> Result<()> {
        self.ensure_committed_reads()?;
        let summary = task_summary(&self.connection, &step.candidate.author.task)?;
        verify_publication_target(&self.connection, &summary.project_id, &step.transport)
    }

    pub fn wait_for_publication_preflight(
        &mut self,
        candidate: &TaskPublicationCandidate,
        reason: &str,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            let task = &candidate.author.task;
            if task_summary(tx, task)?.status == TaskStatus::Queued
                && current_candidate(tx, task)? == *candidate
            {
                sync_task_wait_tx(tx, task, Some(reason), now)?;
            }
            Ok(())
        })
    }

    pub fn requalify_unpublished_integration(
        &mut self,
        id: &str,
        reason: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if matches!(step.phase, IntegrationPhase::PushSending | IntegrationPhase::PushUnknown) {
                return Err(stale("An authorized push requires publication readback"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            let task = &step.candidate.author.task;
            let state = load_task_execution_state_on(tx, task)?;
            if state.rev != step.candidate.author.rev || state.r#gen != step.candidate.author.r#gen {
                return Err(stale("Task changed while requalifying its publish target"));
            }
            let outcome = if step.origin_wait_expired {
                IntegrationTaskOutcome::NotSent
            } else {
                IntegrationTaskOutcome::Rebased { review: false }
            };
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationSettled { outcome })?;
            db!(tx.execute(
                "UPDATE integration_steps SET state='failed',outcome='requalification_required',updated_at=?2 WHERE id=?1",
                params![id, now],
            ));
            supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            let event = integration_event(tx, task, id, "task.integration_requalification_required", now)?;
            // An origin-expired step no longer owns a queue ticket.
            if step.origin_wait_expired {
                set_publication_result_tx(tx, task, event.seq, None)?;
            }
            sync_task_wait_tx(tx, task, Some(reason), now)?;
            Ok(vec![event])
        })
    }

    pub fn wait_for_integration_origin(
        &mut self,
        id: &str,
        reason: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if matches!(step.phase, IntegrationPhase::PushSending | IntegrationPhase::PushUnknown) {
                return Err(stale("An authorized push requires publication readback"));
            }
            let task = &step.candidate.author.task;
            if step.origin_wait_expired {
                sync_task_wait_tx(tx, task, Some(reason), now)?;
                return Ok(Vec::new());
            }
            let deadline = integration_deadline(tx, &step)?;
            if now < deadline {
                sync_timed_task_wait_tx(tx, task, Some(reason), Some(deadline), now)?;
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
            if reason != "integration_origin_unreadable" {
                sync_task_wait_tx(tx, task, Some(reason), now)?;
            }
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
        transport.validate()?;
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
            step.candidate.workflow_rev,
        )
    }

    pub fn begin_integration_check(
        &mut self,
        id: &str,
        run: &TaskCheckRun,
        environment_digest: &str,
        receipt: &TaskCheckReceipt,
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
            let current = integration_check_work_on(tx, &rebuild_scope(&step), &step.rebuild_checks, step.candidate.workflow_rev)?;
            if !matches!(current, TaskCheckStep::Run(current) if current.id == run.id && current.subject_key == run.subject_key && !current.running) {
                return Ok(None);
            }
            begin_frozen_check_tx(tx, run, environment_digest, receipt, now)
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
            let current = integration_check_work_on(tx, &rebuild_scope(&step), &step.rebuild_checks, step.candidate.workflow_rev)?;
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
        qualified: (&FrozenGitFetch, &str, Option<&str>),
        scan: &SecretScanKey,
        sender_boot: &str,
        now: i64,
    ) -> Result<()> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::PushPlanned
                || &step.transport != qualified.0
                || step.candidate.base != qualified.1
                || step.transport.hardened.is_some() != qualified.2.is_some()
                || qualified.2.is_some_and(|receipt| {
                    receipt.len() != 64 || !receipt.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
                || step.new_oid.as_deref() != Some(scan.tip.as_str())
                || step.candidate.base != scan.base
                || step.candidate.tree != scan.tree
            {
                return Err(stale(
                    "Target qualification or secret scan does not match the prepared publication",
                ));
            }
            let mut admissions = verify_admission(tx, &step.candidate, &step.transport)?;
            admissions["target_read"] = json!({
                "binding":core::task_revision_digest(encode_json(&step.transport)?.as_bytes()),
                "old_oid":qualified.1,
            });
            if let Some(receipt) = qualified.2 {
                admissions["hardened_github"] = json!(receipt);
            }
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
            let count = db!(tx.execute(
                "UPDATE integration_steps SET sender_armed=1,sender_started=1 WHERE id=?1 AND kind='push_main'
                   AND state='sending' AND sender_boot IS NOT NULL AND sender_armed=0",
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
                 WHERE id=?1 AND state='sending' AND sender_armed=1",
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
                (Published | NotSent | Unknown | OriginUnreadable | AccessUnknown, IntegrationPhase::PushSending | IntegrationPhase::PushUnknown)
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
            if matches!(outcome, Unknown | OriginUnreadable | AccessUnknown) {
                if state.status == TaskStatus::Held {
                    db!(tx.execute(
                        "UPDATE integration_steps SET observed_oid=?2,updated_at=?3,
                         outcome=CASE WHEN ?4 THEN 'access_unknown' ELSE outcome END WHERE id=?1",
                        params![id, observed_oid, now, outcome == AccessUnknown],
                    ));
                    if outcome == AccessUnknown {
                        sync_task_wait_tx(tx, task, Some("integration_sender_access"), now)?;
                    }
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
                AccessUnknown => ("unknown", "access_unknown", "task.step_unknown", IntegrationTaskOutcome::Unknown),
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
            if !matches!(outcome, Published | Unknown | OriginUnreadable | AccessUnknown) && integration_control_pending(tx, task)? {
                return finish_cancelled_preparation(tx, &step, now);
            }
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationSettled { outcome: result })?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            if outcome == AccessUnknown {
                sync_task_wait_tx(tx, task, Some("integration_sender_access"), now)?;
            }
            let event = integration_event(tx, task, id, event_kind, now)?;
            supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
            if result == IntegrationTaskOutcome::NotSent && transition.state.status == TaskStatus::Integrating {
                insert_step(tx, &ulid::Ulid::generate().to_string(), "push_main", &step.candidate, &step.transport, step.new_oid.as_deref(), now)?;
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
    let checked = if step.rebuild.is_some() && !step.rebuild_checks.is_empty() {
        match integration_check_work_on(
            tx,
            &rebuild_scope(step),
            &step.rebuild_checks,
            step.candidate.workflow_rev,
        )? {
            TaskCheckStep::Run(run) if run.running => return Ok(None),
            TaskCheckStep::Empty => true,
            _ => false,
        }
    } else {
        false
    };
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
           AND NOT EXISTS(SELECT 1 FROM integration_steps s WHERE s.common_dir=p.repo_common_dir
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
    if pending || !dependencies_done {
        return Err(stale(
            "Publication is blocked by a dependency or owner control",
        ));
    }
    verify_publication_target(conn, &summary.project_id, transport)?;
    let (workflow_rev, workflow) = budget_workflow(conn)?;
    if workflow.gate.merge != "auto" {
        return Err(
            stale("The current workflow requires owner approval for merge")
                .with_where("publication.admission.owner_gate"),
        );
    }
    if workflow_rev != candidate.workflow_rev {
        let pinned = super::definitions::workflow_at_revision(conn, candidate.workflow_rev)?;
        let compatible = pinned.is_some_and(|pinned| {
            pinned.checks == workflow.checks
                && pinned.review == workflow.review
                && pinned.merge == workflow.merge
                && pinned.limits.check_ttl_min == workflow.limits.check_ttl_min
                && pinned.limits.check_output_max_mib == workflow.limits.check_output_max_mib
        });
        if !compatible {
            return Err(stale(
                "The current publication policy requires new check or review evidence",
            )
            .with_where("publication.admission.workflow"));
        }
    }
    let checks = publication_check_receipts_on(
        conn,
        &candidate.author,
        candidate.workflow_rev,
        &candidate.check_runs,
    )?;
    let review = publication_review_on(conn, candidate)?.map(|review| review.receipt);
    let review_required = summary.review || checks.is_empty();
    if review_required && review.is_none() {
        return Err(stale(
            "Publication requires an accepted Verdict for the exact Candidate",
        ));
    }
    Ok(json!({
        "workflow_rev":workflow_rev,"merge_gate":"auto",
        "check_workflow_rev":candidate.workflow_rev,"checks":checks,"review":review,
    }))
}

fn verify_publication_target(
    conn: &Connection,
    project_id: &str,
    transport: &FrozenGitFetch,
) -> Result<()> {
    let project = super::projects::project_registration_tx(conn, project_id)?.ok_or_else(|| {
        stale("Publication project registration is unavailable")
            .with_where("publication.target.registration")
    })?;
    let git = project.git.as_ref();
    let publication = git.and_then(|git| git.publication.as_ref());
    let hardened = publication.and_then(|publication| publication.hardened.as_ref());
    if project.id != transport.repository
        || project.revision != transport.registration_revision
        || project.checkout != transport.canonical_checkout
        || project.repo_common_dir != transport.common_dir
        || transport.source_ref != "refs/heads/main"
        || hardened != transport.hardened.as_ref().map(|binding| &binding.policy)
        || (hardened.is_some()
            && publication.and_then(|publication| publication.github_cli.as_ref())
                != transport.hardened.as_ref().map(|binding| &binding.cli))
        || git
            .and_then(|git| git.credential_helper)
            .filter(|_| hardened.is_none())
            != transport
                .credential_helper
                .as_ref()
                .map(|_| core::api::GitCredentialHelper::Manager)
        || publication.and_then(|publication| publication.remotes.get(&transport.remote))
            != Some(&transport.endpoint)
    {
        return Err(
            stale("Publication target or its registered authority changed")
                .with_where("publication.target.registration"),
        );
    }
    Ok(())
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
                COALESCE(outcome='remote_unreadable',0) AND state<>'unknown',
                COALESCE(outcome='access_unknown',0) AND state='unknown'
         FROM integration_steps WHERE id=?1",
        [id], |row| Ok((
            row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
            row.get::<_, String>(3)?, row.get(4)?, row.get(5)?, row.get(6)?,
            row.get::<_, Option<String>>(7)?, row.get(8)?, row.get::<_, Option<String>>(9)?, row.get(10)?, row.get(11)?, row.get(12)?,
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
        access_unknown: row.12,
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

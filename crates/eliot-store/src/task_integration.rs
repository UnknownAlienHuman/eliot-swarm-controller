//! Durable preparation and publication of an exact Task candidate.

use super::check_runs::{
    ExternalCiObservation, ExternalCiProgress, ExternalCiScope, ExternalCiState, TaskCheckOutcome,
    TaskCheckReceipt, TaskCheckRun, TaskCheckStep, begin_frozen_check_tx, ci_stale,
    clean_secret_scan_receipt_on, enqueue_integration_checks, integration_check_work_on,
    passing_external_ci_on, prepare_external_ci_tx, publication_check_receipts_on,
    settle_external_ci_tx, settle_integration_check_tx, supersede_integration_checks_tx,
};
use super::task_attempts::{accepted_code_review_on, load_task_execution_state_on};
use super::tasks::{
    apply_task_execution_state_tx, budget_workflow, set_integration_task_result_tx,
    set_publication_result_tx, settle_deferred_integration_controls_tx, sync_task_wait_tx,
    sync_timed_task_wait_tx, task_owner_wait_on, task_result_on, task_summary,
};
use super::*;
use eliot_core::api::{
    ExternalCiCheck, FrozenGitFetch, ProjectGitHubCliView, ProjectGitPublicationView,
    SecretScanKey, TaskPublicationMode, TaskResult, TaskStatus, TaskVerdictSubject,
};
use eliot_core::{
    AttemptStatus, CommandScope, IntegrationTaskOutcome, ProcessIdentity, TaskExecutionEvent,
    reduce_task_execution,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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
    pub forge: Option<TaskForgeIntent>,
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
    BranchPlanned,
    BranchSending,
    BranchUnknown,
    PrPlanned,
    PrSending,
    PrUnknown,
}

impl IntegrationPhase {
    pub fn effect_pending(self) -> bool {
        matches!(
            self,
            Self::PushSending
                | Self::PushUnknown
                | Self::BranchSending
                | Self::BranchUnknown
                | Self::PrSending
                | Self::PrUnknown
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskForgeIntent {
    Branch {
        head_ref: String,
        old_oid: Option<String>,
    },
    PullRequest {
        github: ProjectGitHubCliView,
        intent: Box<TaskPrIntent>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskPrIntent {
    pub repository_id: u64,
    pub head_ref: String,
    pub head_oid: String,
    pub base_ref: String,
    pub operation_marker: String,
    pub candidate_digest: String,
    pub previous: Option<TaskPrReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskPrReceipt {
    pub repository_id: u64,
    pub id: u64,
    pub number: u64,
    pub head_ref: String,
    pub head_oid: String,
    pub base_ref: String,
    pub operation_marker: String,
    pub candidate_digest: String,
}

#[derive(Debug)]
pub enum TaskForgeOutcome {
    BranchPublished(String),
    PrPublished(TaskPrReceipt),
    NotSent,
    LeaseLost,
    Conflict,
    Unreadable,
    Unknown,
}

pub enum TaskExternalCiWork {
    NotRequired,
    Waiting,
    Probe(Box<TaskExternalCiProbe>),
}

pub struct TaskExternalCiProbe {
    pub github: ProjectGitHubCliView,
    pub requirements: BTreeMap<String, ExternalCiCheck>,
    pub timeout_ms: u64,
    pub expected_repository_id: Option<u64>,
    scope: ExternalCiScope,
    recovery_ms: i64,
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

#[derive(Serialize, Deserialize)]
struct ForgeAdmission {
    forge: TaskForgeIntent,
    queue_ticket: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pr_receipt: Option<TaskPrReceipt>,
    #[serde(flatten)]
    evidence: serde_json::Map<String, Value>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum PrAction {
    Create,
    Update,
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
        verify_publication_target(&self.connection, &summary.project_id, &step.transport)?;
        if step.transport.hardened.is_some()
            && matches!(
                step.phase,
                IntegrationPhase::BranchPlanned | IntegrationPhase::PrPlanned
            )
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "The hardened route authorizes direct main publication only",
            )
            .with_where("publication.hardened.forge_steps"));
        }
        Ok(())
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
            if step.phase.effect_pending() {
                return Err(stale("An authorized push requires publication readback"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            let task = &step.candidate.author.task;
            if reason == "integration_owner_gate" && step.phase == IntegrationPhase::PushPlanned
                && publication_policy(tx, &step)?.task_publication != TaskPublicationMode::Main
            {
                sync_task_wait_tx(tx, task, Some(reason), now)?;
                return Ok(Vec::new());
            }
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
            if step.phase.effect_pending() {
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
            verify_admission(tx, candidate, transport, false)?;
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
            verify_admission(tx, &step.candidate, &step.transport, false)?;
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
            verify_admission(tx, &step.candidate, &step.transport, false)?;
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
            verify_admission(tx, &step.candidate, &step.transport, false)?;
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
            verify_admission(tx, &step.candidate, &step.transport, false)?;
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
            let mode = publication_policy(tx, &step)?.task_publication;
            let kind = match mode {
                TaskPublicationMode::Main => "push_main",
                TaskPublicationMode::Branch | TaskPublicationMode::PullRequest => "push_branch",
            };
            insert_step(tx, push_id, kind, &step.candidate, &step.transport, Some(new_oid), now)?;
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
        ci_observed_at: Option<i64>,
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
            let mut admissions = verify_admission(tx, &step.candidate, &step.transport, true)?;
            verify_forge_predecessor(tx, &step)?;
            if let Some(ci) = external_ci_policy_on(tx, &step)? {
                let timestamp = ci_observed_at
                    .filter(|observed| {
                        now >= *observed
                            && now.saturating_sub(*observed) < ci.recovery_ms.min(60_000)
                    })
                    .ok_or_else(|| ci_stale("External CI requires a current exact readback"))?;
                admissions["ci_check_runs"] = json!(passing_external_ci_on(
                    tx,
                    &step.candidate.author,
                    &ci.scope,
                    &ci.requirements,
                    timestamp,
                )?);
            }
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

    pub fn external_ci_work(&mut self, id: &str, now: i64) -> Result<TaskExternalCiWork> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let task = &step.candidate.author.task;
            let policy = external_ci_policy_on(tx, &step);
            let mut probe = match policy {
                Ok(None) => return Ok(TaskExternalCiWork::NotRequired),
                Ok(Some(probe)) => probe,
                Err(error)
                    if error.failure_where.as_deref()
                        == Some("publication.admission.ci_configuration") =>
                {
                    sync_task_wait_tx(tx, task, Some("integration_ci_configuration"), now)?;
                    return Ok(TaskExternalCiWork::Waiting);
                }
                Err(error)
                    if error.failure_where.as_deref()
                        == Some("publication.admission.ci_hardened") =>
                {
                    sync_task_wait_tx(tx, task, Some("integration_ci_hardened"), now)?;
                    return Ok(TaskExternalCiWork::Waiting);
                }
                Err(error) => return Err(error),
            };
            verify_admission(tx, &step.candidate, &step.transport, false)?;
            let progress = prepare_external_ci_tx(
                tx,
                &step.candidate.author,
                &probe.scope,
                &probe.requirements,
                now.saturating_add(probe.recovery_ms),
                now,
            )?;
            if progress.state != ExternalCiState::Passed {
                sync_external_ci_wait(tx, task, &progress, now)?;
            }
            if now < progress.next_probe_at {
                return Ok(TaskExternalCiWork::Waiting);
            }
            let remaining = progress.deadline_at.saturating_sub(now);
            let bound = if remaining > 0 {
                remaining
            } else {
                probe.recovery_ms
            };
            probe.timeout_ms = u64::try_from(bound.min(60_000)).unwrap_or_default();
            Ok(TaskExternalCiWork::Probe(Box::new(probe)))
        })
    }

    pub fn record_external_ci(
        &mut self,
        id: &str,
        probe: &TaskExternalCiProbe,
        repository_id: Option<u64>,
        observations: &BTreeMap<String, ExternalCiObservation>,
        now: i64,
    ) -> Result<Option<i64>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let Some(current) = external_ci_policy_on(tx, &step)? else {
                return Ok(None);
            };
            if current.scope != probe.scope
                || current.github != probe.github
                || current.requirements != probe.requirements
                || integration_control_pending(tx, &step.candidate.author.task)?
            {
                return Ok(None);
            }
            let progress = settle_external_ci_tx(
                tx,
                &step.candidate.author,
                &current.scope,
                &current.requirements,
                (repository_id, observations),
                current.recovery_ms,
                now,
            )?;
            if progress.state == ExternalCiState::Passed {
                sync_task_wait_tx(
                    tx,
                    &step.candidate.author.task,
                    Some("integration_preparing"),
                    now,
                )?;
                return Ok(Some(now));
            }
            sync_external_ci_wait(tx, &step.candidate.author.task, &progress, now)?;
            Ok(None)
        })
    }

    pub fn integration_branch_plan(&self, id: &str) -> Result<(String, Option<String>)> {
        self.ensure_committed_reads()?;
        branch_plan(&self.connection, &read_step(&self.connection, id)?)
    }

    pub fn integration_pr_config(&self, id: &str) -> Result<ProjectGitHubCliView> {
        self.ensure_committed_reads()?;
        pr_config(&self.connection, &read_step(&self.connection, id)?)
    }

    pub fn integration_pr_plan(&self, id: &str, repository_id: u64) -> Result<TaskPrIntent> {
        self.ensure_committed_reads()?;
        let step = read_step(&self.connection, id)?;
        let github = pr_config(&self.connection, &step)?;
        pr_plan(&self.connection, &step, &github, repository_id)
    }

    pub fn begin_integration_forge(
        &mut self,
        id: &str,
        intent: &TaskForgeIntent,
        observed_main: &str,
        scan: &SecretScanKey,
        sender_boot: &str,
        now: i64,
    ) -> Result<()> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let task = &step.candidate.author.task;
            if step.candidate.base != observed_main || step.new_oid.as_deref() != Some(&scan.tip)
                || step.candidate.base != scan.base || step.candidate.tree != scan.tree
            {
                return Err(stale("Forge publication does not match its frozen outgoing range"));
            }
            match intent {
                TaskForgeIntent::Branch { head_ref, old_oid } => {
                    if branch_plan(tx, &step)? != (head_ref.clone(), old_oid.clone()) {
                        return Err(stale("The recorded owned branch tip changed before sending"));
                    }
                }
                TaskForgeIntent::PullRequest { github, intent } => {
                    if pr_config(tx, &step)? != *github
                        || pr_plan(tx, &step, github, intent.repository_id)? != **intent
                    {
                        return Err(stale("The recorded GitHub repository or PR changed before sending"));
                    }
                }
            }
            let mut evidence = verify_admission(tx, &step.candidate, &step.transport, false)?;
            let policy = evidence.as_object_mut().ok_or_else(|| stale("Invalid publication policy evidence"))?;
            policy.remove("merge_gate");
            if let TaskForgeIntent::PullRequest { intent, .. } = intent {
                let action = if intent.previous.is_some() { PrAction::Update } else { PrAction::Create };
                policy.insert("pr_action".into(), json!(action));
            }
            policy.insert("forge_gate".into(), json!({
                "id": id, "mode": "auto", "candidate_digest": candidate_digest(&step.candidate)?,
                "registration_revision":step.transport.registration_revision,"observed_main":observed_main,
            }));
            policy.insert("secret_scan".into(), json!({
                "key": scan, "receipt": clean_secret_scan_receipt_on(tx, scan)?
                    .ok_or_else(|| stale("Forge publication has no exact clean scan receipt"))?,
            }));
            let queue_ticket = db!(tx.query_row("SELECT queue_ticket FROM tasks WHERE id=?1", [task], |row| row.get(0)));
            let admission = ForgeAdmission { forge: intent.clone(), queue_ticket, pr_receipt: None, evidence: std::mem::take(policy) };
            db!(tx.execute(
                "UPDATE integration_steps SET state='sending',admissions=?2,sender_boot=?3,updated_at=?4 WHERE id=?1",
                params![id, encode_json(&admission)?, sender_boot, now],
            ));
            sync_task_wait_tx(tx, task, Some("integration_forge_readback"), now)
        })
    }

    pub fn settle_integration_forge(
        &mut self,
        id: &str,
        outcome: TaskForgeOutcome,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| settle_forge(tx, &read_step(tx, id)?, outcome, now))
    }

    pub fn arm_task_integration_sender(&mut self, id: &str) -> Result<()> {
        self.task_write(|tx| {
            let count = db!(tx.execute(
                "UPDATE integration_steps SET sender_armed=1,sender_started=1 WHERE id=?1 AND kind IN ('push_main','push_branch','pr')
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
                    | IntegrationPhase::SquashPlanned | IntegrationPhase::SquashSending | IntegrationPhase::PushPlanned
                    | IntegrationPhase::BranchPlanned | IntegrationPhase::PrPlanned) => {}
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

fn publication_policy(
    conn: &Connection,
    step: &TaskIntegrationStep,
) -> Result<ProjectGitPublicationView> {
    let task = task_summary(conn, &step.candidate.author.task)?;
    verify_publication_target(conn, &task.project_id, &step.transport)
}

fn owned_head(step: &TaskIntegrationStep) -> Result<String> {
    let task = ulid::Ulid::from_string(&step.candidate.author.task)
        .map_err(|_| stale("The Task does not identify an owned publication branch"))?;
    Ok(format!("swarm/{task}"))
}

fn candidate_digest(candidate: &TaskPublicationCandidate) -> Result<String> {
    let scope = &candidate.author;
    let snapshot = json!({
        "task_id":scope.task,"rev":scope.rev,"gen":scope.r#gen,
        "base":candidate.base,"tree":candidate.tree,"commit":candidate.commit,
    });
    Ok(core::task_revision_digest(
        encode_json(&snapshot)?.as_bytes(),
    ))
}

fn outgoing_on(step: &TaskIntegrationStep) -> Result<&str> {
    step.new_oid
        .as_deref()
        .filter(|oid| core::api::is_git_oid(oid))
        .ok_or_else(|| stale("Forge step has no frozen outgoing object"))
}

fn last_branch_oid(
    conn: &Connection,
    step: &TaskIntegrationStep,
    head: &str,
) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row(
            "SELECT new_oid FROM integration_steps WHERE task_id=?1 AND kind='push_branch'
         AND state='done' AND outcome='published' AND json_extract(admissions,'$.forge.head_ref')=?2
         AND json_extract(transport,'$.endpoint')=?3
         ORDER BY updated_at DESC,id DESC LIMIT 1",
            params![step.candidate.author.task, head, step.transport.endpoint],
            |row| row.get(0),
        )
        .optional()))
}

fn branch_plan(conn: &Connection, step: &TaskIntegrationStep) -> Result<(String, Option<String>)> {
    if step.phase != IntegrationPhase::BranchPlanned
        || publication_policy(conn, step)?.task_publication == TaskPublicationMode::Main
    {
        return Err(stale("Task has no approved owned branch step"));
    }
    let head = format!("refs/heads/{}", owned_head(step)?);
    let old = last_branch_oid(conn, step, &head)?;
    Ok((head, old))
}

fn pr_config(conn: &Connection, step: &TaskIntegrationStep) -> Result<ProjectGitHubCliView> {
    let policy = publication_policy(conn, step)?;
    if step.phase != IntegrationPhase::PrPlanned
        || policy.task_publication != TaskPublicationMode::PullRequest
    {
        return Err(stale("Task has no approved GitHub pull request step"));
    }
    policy.github_cli.ok_or_else(|| {
        stale("GitHub pull request publication is unconfigured")
            .with_where("publication.target.registration")
    })
}

fn pr_plan(
    conn: &Connection,
    step: &TaskIntegrationStep,
    github: &ProjectGitHubCliView,
    repository_id: u64,
) -> Result<TaskPrIntent> {
    let head = owned_head(step)?;
    let outgoing = outgoing_on(step)?;
    if repository_id == 0
        || last_branch_oid(conn, step, &format!("refs/heads/{head}"))?.as_deref() != Some(outgoing)
    {
        return Err(stale(
            "GitHub pull request requires the published owned head for this OID",
        ));
    }
    let sql_repository_id = i64::try_from(repository_id)
        .map_err(|_| stale("GitHub repository id does not fit the publication journal"))?;
    let previous: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(admissions,'$.pr_receipt') FROM integration_steps
         WHERE task_id=?1 AND kind='pr' AND state='done' AND outcome='published'
           AND json_extract(admissions,'$.pr_receipt.repository_id')=?2
           AND json_extract(admissions,'$.pr_receipt.head_ref')=?3
           AND json_extract(admissions,'$.pr_receipt.base_ref')=?4
           AND json_extract(transport,'$.endpoint')=?5
         ORDER BY updated_at DESC,id DESC LIMIT 1",
            params![
                step.candidate.author.task,
                sql_repository_id,
                head,
                github.base_ref,
                step.transport.endpoint
            ],
            |row| row.get(0),
        )
        .optional());
    Ok(TaskPrIntent {
        repository_id,
        head_ref: head,
        head_oid: outgoing.to_owned(),
        base_ref: github.base_ref.clone(),
        operation_marker: step.id.clone(),
        candidate_digest: candidate_digest(&step.candidate)?,
        previous: previous.as_deref().map(decode_step).transpose()?,
    })
}

fn verify_forge_predecessor(conn: &Connection, step: &TaskIntegrationStep) -> Result<()> {
    let policy = publication_policy(conn, step)?;
    let kind = match policy.task_publication {
        TaskPublicationMode::Main => return Ok(()),
        TaskPublicationMode::Branch => "push_branch",
        TaskPublicationMode::PullRequest => "pr",
    };
    let found: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM integration_steps WHERE task_id=?1 AND kind=?2 AND state='done'
            AND outcome='published' AND input=?3 AND transport=?4 AND new_oid=?5)",
        params![step.candidate.author.task, kind, encode_json(&step.candidate)?,
            encode_json(&step.transport)?, outgoing_on(step)?], |row| row.get(0),
    ));
    if found {
        Ok(())
    } else {
        Err(stale(
            "Main publication has no matching configured forge receipt",
        ))
    }
}

fn external_ci_policy_on(
    conn: &Connection,
    step: &TaskIntegrationStep,
) -> Result<Option<TaskExternalCiProbe>> {
    if step.phase != IntegrationPhase::PushPlanned {
        return Err(ci_stale("External CI requires the planned main step"));
    }
    let (workflow_rev, mut workflow) = budget_workflow(conn)?;
    let Some(requirements) = workflow
        .external_ci
        .remove(&step.transport.repository)
        .filter(|checks| !checks.is_empty())
    else {
        return Ok(None);
    };
    let publication = publication_policy(conn, step)?;
    if publication.hardened.is_some() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "The hardened publication route does not authorize external CI readback",
        )
        .with_where("publication.admission.ci_hardened"));
    }
    let github = publication
        .github_cli
        .filter(|_| publication.task_publication != TaskPublicationMode::Main)
        .ok_or_else(|| {
            stale("External CI requires an approved GitHub repository and a published owned branch")
                .with_where("publication.admission.ci_configuration")
        })?;
    verify_forge_predecessor(conn, step)?;
    let expected_repository_id = if publication.task_publication == TaskPublicationMode::PullRequest
    {
        let raw: String = db!(conn.query_row(
            "SELECT json_extract(admissions,'$.pr_receipt') FROM integration_steps
             WHERE task_id=?1 AND kind='pr' AND state='done' AND outcome='published' AND input=?2 AND transport=?3
               AND new_oid=?4 AND json_type(admissions,'$.pr_receipt')='object'
             ORDER BY updated_at DESC,id DESC LIMIT 1",
            params![step.candidate.author.task,encode_json(&step.candidate)?,encode_json(&step.transport)?,outgoing_on(step)?],
            |row| row.get(0),
        ));
        Some(decode_step::<TaskPrReceipt>(&raw)?.repository_id)
    } else {
        None
    };
    let recovery_ms = i64::try_from(workflow.limits.integrate_ttl_min)
        .unwrap_or(i64::MAX)
        .saturating_mul(60_000);
    let scope = ExternalCiScope {
        step_id: step.id.clone(),
        workflow_rev,
        transport_digest: core::task_revision_digest(encode_json(&step.transport)?.as_bytes()),
        github_repository: format!("{}/{}", github.host, github.repository),
        expected_repository_id,
        base: step.candidate.base.clone(),
        tree: step.candidate.tree.clone(),
        outgoing_oid: outgoing_on(step)?.to_owned(),
    };
    Ok(Some(TaskExternalCiProbe {
        github,
        requirements,
        timeout_ms: 0,
        expected_repository_id,
        scope,
        recovery_ms,
    }))
}

fn sync_external_ci_wait(
    tx: &Transaction<'_>,
    task: &str,
    progress: &ExternalCiProgress,
    now: i64,
) -> Result<()> {
    let reason = if now >= progress.deadline_at {
        "integration_ci_deadline"
    } else {
        match progress.state {
            ExternalCiState::Failed => "integration_ci_failed",
            ExternalCiState::WrongProducer => "integration_ci_producer",
            ExternalCiState::Unreadable => "integration_ci_unreadable",
            ExternalCiState::Missing => "integration_ci_missing",
            ExternalCiState::Pending | ExternalCiState::Passed => "integration_ci_pending",
        }
    };
    let mut wait = task_owner_wait_on(tx, task, reason)?;
    wait.next_at_ms = Some(progress.next_probe_at);
    if let Some(finding) = &progress.finding {
        wait.owner_action = Some(finding.clone());
    }
    super::coordination::sync_owner_wait_tx(tx, &format!("task:{task}"), Some(&wait), now)
}

fn pr_receipt_matches(receipt: &TaskPrReceipt, intent: &TaskPrIntent) -> bool {
    receipt.id > 0
        && receipt.number > 0
        && receipt.repository_id == intent.repository_id
        && receipt.head_ref == intent.head_ref
        && receipt.head_oid == intent.head_oid
        && receipt.base_ref == intent.base_ref
        && receipt.operation_marker == intent.operation_marker
        && receipt.candidate_digest == intent.candidate_digest
        && intent
            .previous
            .as_ref()
            .is_none_or(|previous| receipt.id == previous.id && receipt.number == previous.number)
}

fn settle_forge(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    outcome: TaskForgeOutcome,
    now: i64,
) -> Result<Vec<Event>> {
    use IntegrationPhase::*;
    use TaskForgeOutcome::*;
    let kind = match step.phase {
        BranchPlanned | BranchSending | BranchUnknown => "push_branch",
        PrPlanned | PrSending | PrUnknown => "pr",
        _ => return Err(stale("Outcome is not for a branch or pull request step")),
    };
    let task = &step.candidate.author.task;
    let state = load_task_execution_state_on(tx, task)?;
    if state.rev != step.candidate.author.rev || state.r#gen != step.candidate.author.r#gen {
        return Err(stale(
            "Forge outcome no longer matches the Task revision and generation",
        ));
    }
    let unknown_reason = match outcome {
        Conflict => Some("integration_forge_conflict"),
        Unreadable => Some("integration_forge_unreadable"),
        Unknown => Some("integration_forge_readback"),
        _ => None,
    };
    if let Some(reason) = unknown_reason {
        if !step.phase.effect_pending() {
            if let Some(events) = cancel_preparation_tx(tx, step, now)? {
                return Ok(events);
            }
            sync_task_wait_tx(tx, task, Some(reason), now)?;
            return Ok(Vec::new());
        }
        if matches!(step.phase, BranchSending | PrSending) {
            db!(tx.execute(
                "UPDATE integration_steps SET state='unknown',outcome=?2,updated_at=?3 WHERE id=?1",
                params![step.id, reason, now]
            ));
            apply_task_execution_state_tx(
                tx,
                &reduce_task_execution(
                    &state,
                    &TaskExecutionEvent::IntegrationSettled {
                        outcome: IntegrationTaskOutcome::Unknown,
                    },
                )?
                .state,
                now,
            )?;
            sync_task_wait_tx(tx, task, Some(reason), now)?;
            return Ok(vec![integration_event(
                tx,
                task,
                &step.id,
                "task.step_unknown",
                now,
            )?]);
        }
        db!(tx.execute(
            "UPDATE integration_steps SET outcome=?2,updated_at=?3 WHERE id=?1",
            params![step.id, reason, now]
        ));
        sync_task_wait_tx(tx, task, Some(reason), now)?;
        return Ok(Vec::new());
    }

    let mut admission: Option<ForgeAdmission> = db!(tx.query_row(
        "SELECT admissions FROM integration_steps WHERE id=?1",
        [&step.id],
        |r| r.get::<_, Option<String>>(0)
    ))
    .as_deref()
    .map(decode_step)
    .transpose()?;
    let (journal_state, name, observed, event_kind) = match (&outcome, step.forge.as_ref()) {
        (BranchPublished(oid), Some(TaskForgeIntent::Branch { .. }))
            if core::api::is_git_oid(oid) =>
        {
            (
                "done",
                "published",
                Some(oid.as_str()),
                "task.branch_published",
            )
        }
        (PrPublished(receipt), Some(TaskForgeIntent::PullRequest { intent, .. }))
            if pr_receipt_matches(receipt, intent) =>
        {
            if let Some(admission) = admission.as_mut() {
                admission.pr_receipt = Some(receipt.clone());
            }
            (
                "done",
                "published",
                Some(receipt.head_oid.as_str()),
                "task.pr_published",
            )
        }
        (NotSent, Some(_)) if kind == "push_branch" || !step.sender_started => {
            ("failed", "not_sent", None, "task.forge_not_sent")
        }
        (LeaseLost, _) if kind == "push_branch" => {
            ("failed", "lease_lost", None, "task.branch_lease_lost")
        }
        _ => {
            return Err(stale(
                "Forge readback does not match the committed outgoing intent",
            ));
        }
    };
    let retry = if name == "not_sent" {
        !db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM integration_steps WHERE id<>?1 AND task_id=?2 AND kind=?3
             AND input=?4 AND new_oid=?5 AND state='failed' AND outcome='not_sent')",
            params![
                step.id,
                task,
                kind,
                encode_json(&step.candidate)?,
                outgoing_on(step)?
            ],
            |r| r.get::<_, bool>(0),
        ))
    } else {
        false
    };
    db!(tx.execute(
        "UPDATE integration_steps SET state=?2,outcome=?3,observed_oid=?4,admissions=?5,updated_at=?6 WHERE id=?1",
        params![step.id,journal_state,name,observed,admission.as_ref().map(encode_json).transpose()?,now],
    ));
    let mut state = state;
    if state.status == TaskStatus::Held {
        state = reduce_task_execution(
            &state,
            &TaskExecutionEvent::IntegrationSettled {
                outcome: IntegrationTaskOutcome::ReconciledStep,
            },
        )?
        .state;
        apply_task_execution_state_tx(tx, &state, now)?;
        let ticket = admission
            .as_ref()
            .ok_or_else(|| stale("Reconciled step has no queue ticket"))?
            .queue_ticket;
        set_publication_result_tx(tx, task, ticket, None)?;
    }
    let mut events = vec![integration_event(tx, task, &step.id, event_kind, now)?];
    if integration_control_pending(tx, task)? {
        events.extend(finish_cancelled_preparation(tx, step, now)?);
    } else if name == "published" || retry {
        let next = if retry {
            kind
        } else {
            match publication_policy(tx, step) {
                Ok(policy)
                    if kind == "push_branch"
                        && policy.task_publication == TaskPublicationMode::PullRequest =>
                {
                    "pr"
                }
                Ok(_) => "push_main",
                Err(error)
                    if error.failure_where.as_deref()
                        == Some("publication.target.registration") =>
                {
                    let transition = reduce_task_execution(
                        &state,
                        &TaskExecutionEvent::IntegrationSettled {
                            outcome: IntegrationTaskOutcome::Rebased { review: false },
                        },
                    )?;
                    apply_task_execution_state_tx(tx, &transition.state, now)?;
                    sync_task_wait_tx(tx, task, Some("integration_target_configuration"), now)?;
                    return Ok(events);
                }
                Err(error) => return Err(error),
            }
        };
        insert_step(
            tx,
            &ulid::Ulid::generate().to_string(),
            next,
            &step.candidate,
            &step.transport,
            step.new_oid.as_deref(),
            now,
        )?;
        sync_task_wait_tx(tx, task, Some("integration_preparing"), now)?;
    } else {
        let transition = reduce_task_execution(
            &state,
            &TaskExecutionEvent::IntegrationSettled {
                outcome: IntegrationTaskOutcome::RetryExhausted,
            },
        )?;
        apply_task_execution_state_tx(tx, &transition.state, now)?;
        sync_task_wait_tx(tx, task, Some("integration_forge_failed"), now)?;
    }
    Ok(events)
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
    if step.phase.effect_pending() || !integration_control_pending(tx, &step.candidate.author.task)?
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
    main: bool,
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
    let publication = verify_publication_target(conn, &summary.project_id, transport)?;
    if publication.hardened.is_some() && publication.task_publication != TaskPublicationMode::Main {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "The hardened route authorizes direct main publication only",
        )
        .with_where("publication.hardened.forge_steps"));
    }
    let (workflow_rev, workflow) = budget_workflow(conn)?;
    if (main || publication.task_publication == TaskPublicationMode::Main)
        && workflow.gate.merge != "auto"
    {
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
) -> Result<ProjectGitPublicationView> {
    let project = super::projects::project_registration_tx(conn, project_id)?.ok_or_else(|| {
        stale("Publication project registration is unavailable")
            .with_where("publication.target.registration")
    })?;
    let git = project.git.as_ref();
    let publication = git
        .and_then(|git| git.publication.as_ref())
        .ok_or_else(|| {
            stale("The registered publication policy is unavailable")
                .with_where("publication.target.registration")
        })?;
    let hardened = publication.hardened.as_ref();
    if project.id != transport.repository
        || project.revision != transport.registration_revision
        || project.checkout != transport.canonical_checkout
        || project.repo_common_dir != transport.common_dir
        || transport.source_ref != "refs/heads/main"
        || hardened != transport.hardened.as_ref().map(|binding| &binding.policy)
        || (hardened.is_some()
            && publication.github_cli.as_ref()
                != transport.hardened.as_ref().map(|binding| &binding.cli))
        || git
            .and_then(|git| git.credential_helper)
            .filter(|_| hardened.is_none())
            != transport
                .credential_helper
                .as_ref()
                .map(|_| core::api::GitCredentialHelper::Manager)
        || publication.remotes.get(&transport.remote) != Some(&transport.endpoint)
    {
        return Err(
            stale("Publication target or its registered authority changed")
                .with_where("publication.target.registration"),
        );
    }
    Ok(publication.clone())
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
        ("push_branch", "planned") => IntegrationPhase::BranchPlanned,
        ("push_branch", "sending") => IntegrationPhase::BranchSending,
        ("push_branch", "unknown") => IntegrationPhase::BranchUnknown,
        ("pr", "planned") => IntegrationPhase::PrPlanned,
        ("pr", "sending") => IntegrationPhase::PrSending,
        ("pr", "unknown") => IntegrationPhase::PrUnknown,
        _ => return Err(stale("Task IntegrationStep has already settled")),
    };
    let (rebuild, rebuild_checks) = match (phase, row.9.as_deref()) {
        (IntegrationPhase::MergeTestSending, Some(raw)) => {
            let admission: RebuildAdmission = decode_step(raw)?;
            (Some(admission.rebuild), admission.check_runs)
        }
        _ => (None, Vec::new()),
    };
    let forge = match phase {
        IntegrationPhase::BranchSending
        | IntegrationPhase::BranchUnknown
        | IntegrationPhase::PrSending
        | IntegrationPhase::PrUnknown => {
            let admission: ForgeAdmission = decode_step(
                row.9
                    .as_deref()
                    .ok_or_else(|| stale("Forge publication is missing its committed intent"))?,
            )?;
            Some(admission.forge)
        }
        _ => None,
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
        forge,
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

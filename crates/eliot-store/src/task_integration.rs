//! Durable preparation and publication of an exact Task candidate.

mod merge_gate;

pub(crate) use merge_gate::task_gate_on;
use merge_gate::{
    MERGE_HOLD, OwnerGateAdmission, admit_owner_gate_tx, supersede_gate_tx, workflow_asks_owner,
};

use super::check_runs::{
    ExternalCiObservation, ExternalCiProgress, ExternalCiScope, ExternalCiState, TaskCheckOutcome,
    TaskCheckReceipt, TaskCheckRun, TaskCheckStep, begin_frozen_check_tx, ci_stale,
    clean_secret_scan_receipt_on, enqueue_integration_checks, integration_check_work_on,
    passing_external_ci_on, prepare_external_ci_tx, publication_check_receipts_on,
    restore_unsent_rebuild_checks_tx, retry_interrupted_integration_check_tx,
    settle_external_ci_tx, settle_integration_check_tx, supersede_integration_checks_tx,
};
use super::task_attempts::{accepted_code_review_on, load_task_execution_state_on};
use super::tasks::{
    accepted_task_workflow, apply_task_execution_state_tx, set_integration_task_result_tx,
    set_publication_result_tx, settle_deferred_integration_controls_tx, sync_task_wait_tx,
    sync_timed_task_wait_tx, task_owner_wait_on, task_result_on, task_summary,
};
use super::*;
use eliot_core::api::{
    ExternalCiCheck, FrozenGitFetch, ProjectGitHubCliView, ProjectGitPublicationView,
    SecretScanKey, TaskControlResponse, TaskDefinition, TaskPublicationMode, TaskResult,
    TaskStatus, TaskVerdictSubject,
};
use eliot_core::{
    AttemptStatus, CommandScope, IntegrationTaskOutcome, ProcessIdentity, TaskExecutionEvent,
    reduce_task_execution,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub(crate) use cleanup::task_cleanup_gate_on;
pub use cleanup::{TaskCleanupEffect, TaskCleanupStep};

const ORIGIN_RECOVERY_BACKOFF_MS: i64 = 30_000;
const PR_SENDER_CUSTODY: &str = "integration_lease_v1";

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
    /// Older PRs used a generic process and did not prove step-owned custody.
    pub pr_sender_leased: bool,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<TaskPublicationText>,
    pub previous: Option<TaskPrReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskPublicationText {
    pub title: String,
    pub description: String,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_digest: Option<String>,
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
    Conflict,
    Red,
    Rejected,
    Published,
    LeaseLost,
    NotSent,
    Unknown,
    OriginUnreadable,
    AccessUnknown,
    Unexpected,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

pub enum TaskPushAdmission {
    Sending(Vec<Event>),
    Waiting(Vec<Event>),
    Settled(Vec<Event>),
}

pub enum TaskPublicationWork {
    ApprovedMerge {
        id: String,
        common_dir: String,
        event: Box<Event>,
    },
    Step {
        id: String,
        common_dir: String,
        recovering: bool,
    },
    Candidate {
        task_id: String,
        project_id: String,
        common_dir: String,
    },
}

impl TaskPublicationWork {
    pub fn repository_and_recovery(&self) -> (&str, bool) {
        match self {
            Self::Step {
                common_dir,
                recovering,
                ..
            } => (common_dir, *recovering),
            Self::Candidate { common_dir, .. } | Self::ApprovedMerge { common_dir, .. } => {
                (common_dir, false)
            }
        }
    }
}

pub struct TaskPushTarget<'a> {
    pub transport: &'a FrozenGitFetch,
    pub old_oid: &'a str,
    pub origin_tree: Option<&'a str>,
    pub hardened_receipt: Option<&'a str>,
    /// For an immediate Owner approval wake, never substitute a different
    /// approval or transition to auto mode before the native-effect fence.
    pub expected_merge_decision: Option<&'a str>,
}

enum CiReadback {
    Fresh { observed_at: Option<i64>, now: i64 },
    Retained,
}

// The filter limits repositories, never Tasks, before computing FIFO heads.
macro_rules! publication_queue_heads {
    ($repository_filter:literal) => {
        concat!(
            "WITH heads AS (
             SELECT p.repo_common_dir,MIN(t.queue_ticket) AS ticket
             FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             WHERE t.status IN ('queued','review') AND t.queue_ticket>0
               AND json_extract(t.result,'$.kind')='change' ",
            $repository_filter,
            "
             GROUP BY p.repo_common_dir
         ), queued_publications AS (
         SELECT t.id AS task_id,t.project_id,p.repo_common_dir AS common_dir,t.queue_ticket FROM tasks t
         JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
         JOIN project_registrations p ON p.id=t.project_id
         JOIN heads h ON h.repo_common_dir=p.repo_common_dir AND h.ticket=t.queue_ticket
         WHERE t.status='queued' AND a.status IN ('parked','stopped')
           AND NOT EXISTS(SELECT 1 FROM integration_steps s WHERE s.common_dir=p.repo_common_dir AND s.kind<>'cleanup'
                          AND s.state IN ('planned','sending','unknown'))
         )"
        )
    };
}

impl Store {
    pub fn task_publication_work(&self, after: Option<&str>) -> Result<Vec<TaskPublicationWork>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(&format!(
            "{}, work AS (
                 SELECT common_dir,id AS operation_id,NULL AS project_id FROM integration_steps
                 WHERE kind<>'cleanup' AND state IN ('planned','sending','unknown')
                   AND NOT COALESCE(outcome='remote_unreadable' AND state<>'unknown',0)
                 UNION ALL
                 SELECT common_dir,task_id,project_id FROM queued_publications
             )
             SELECT common_dir,operation_id,project_id FROM work
             ORDER BY (?1 IS NOT NULL AND common_dir<=?1),common_dir,operation_id LIMIT 32",
            publication_queue_heads!("")
        )));
        let rows = db!(statement.query_map([after], |row| Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))));
        rows.map(|row| {
            let (common_dir, id, project_id) = row.map_err(sql_error!())?;
            match project_id {
                Some(project_id) => Ok(TaskPublicationWork::Candidate {
                    task_id: id,
                    project_id,
                    common_dir,
                }),
                None => Ok(TaskPublicationWork::Step {
                    id,
                    common_dir,
                    recovering: false,
                }),
            }
        })
        .collect()
    }

    /// A committed hint can wake only its exact ready FIFO head. Report its
    /// verified repository before checking the head so a busy slot can coalesce it.
    pub fn publication_wake_work(
        &self,
        event: &Event,
        repository_idle: impl FnOnce(&str) -> bool,
    ) -> Result<Option<(TaskPublicationWork, TaskPublicationCandidate, i64)>> {
        if !matches!(
            event.kind.as_str(),
            "task.review_accepted" | "task.checks_green" | "task.owner_resumed"
        ) || event.source != "daemon"
        {
            return Ok(None);
        }
        self.ensure_committed_reads()?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(sql_error!())?;
        let row: Option<String> = db!(tx
            .query_row(
                "SELECT data FROM events
             WHERE seq=?1 AND ts=?2 AND kind=?3 AND family='task' AND source='daemon'",
                params![event.seq, event.ts, event.kind],
                |row| row.get(0),
            )
            .optional());
        let Some(data) = row else {
            return Ok(None);
        };
        let data: Value = decode_step(&data)?;
        if event.data != data {
            return Ok(None);
        }
        let Some(wake) = PublicationWake::read(&event.kind, &data) else {
            return Ok(None);
        };
        let (task, rev, r#gen) = wake.coordinates();
        let wake_ticket = (!matches!(wake, PublicationWake::Review(_))).then_some(event.seq);
        let repository: Option<(String, i64)> = db!(tx.query_row(
            "SELECT p.repo_common_dir,t.queue_ticket FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             WHERE t.id=?1 AND t.rev=?2 AND (?3 IS NULL OR t.gen=?3) AND t.status='queued' AND t.queue_ticket>0
               AND (?4 IS NULL OR t.queue_ticket=?4)",
            params![task, rev, r#gen, wake_ticket],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional());
        let Some((repository, ticket)) = repository else {
            return Ok(None);
        };
        let candidate = match current_candidate(&tx, task) {
            Ok(candidate) => candidate,
            Err(error) if matches!(error.code, ErrorCode::NotFound | ErrorCode::StaleSubject) => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if !wake.matches_candidate(&tx, &candidate)? || !repository_idle(&repository) {
            return Ok(None);
        }

        let mut statement = db!(tx.prepare_cached(&format!(
            "{} SELECT project_id FROM queued_publications WHERE task_id=?2",
            publication_queue_heads!("AND p.repo_common_dir=?1")
        )));
        let project: Option<String> = db!(statement
            .query_row(params![repository, task], |row| row.get(0))
            .optional());
        Ok(project.map(|project_id| {
            (
                TaskPublicationWork::Candidate {
                    task_id: task.to_owned(),
                    project_id,
                    common_dir: repository,
                },
                candidate,
                ticket,
            )
        }))
    }

    /// Snapshot the ticket before driving an already-prepared local rebuild.
    pub fn integration_rebuild_ticket(&self, step: &TaskIntegrationStep) -> Result<Option<i64>> {
        if step.phase != IntegrationPhase::MergeTestSending
            || step.rebuild.is_none()
            || step.origin_wait_expired
            || step.access_unknown
        {
            return Ok(None);
        }
        self.ensure_committed_reads()?;
        let scope = &step.candidate.author;
        Ok(db!(self
            .connection
            .query_row(
                "SELECT queue_ticket FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3
               AND current_attempt_id=?4 AND status='integrating' AND queue_ticket>0",
                params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            )
            .optional()))
    }

    /// Continue only the exact locally rebuilt FIFO head with its original
    /// ticket. Another repository, a review reservation or an open Step
    /// still goes through the ordinary scheduler.
    pub fn publication_after_rebuild(
        &self,
        step_id: &str,
        repository: &str,
        ticket: i64,
    ) -> Result<Option<(String, TaskPublicationCandidate)>> {
        self.ensure_committed_reads()?;
        publication_after_rebuild_on(&self.connection, step_id, repository, ticket)
    }

    /// A confirmed main publication, same-base no-op, or cancelled initial
    /// preparation without a sender can free the next exact repository head.
    pub fn publication_after_released_step(
        &self,
        repository: &str,
        step: &str,
    ) -> Result<Option<(String, TaskPublicationCandidate, i64)>> {
        self.ensure_committed_reads()?;
        publication_ready_head_on(&self.connection, repository, Some(step))
    }

    /// Re-read an exact repository only after a busy slot observed a committed
    /// wake and its candidate worker exited without planning a Step.
    pub fn publication_after_unadmitted_wake(
        &self,
        repository: &str,
    ) -> Result<Option<(String, TaskPublicationCandidate, i64)>> {
        self.ensure_committed_reads()?;
        publication_ready_head_on(&self.connection, repository, None)
    }

    pub fn integration_candidate(&self, task: &str) -> Result<TaskPublicationCandidate> {
        self.ensure_committed_reads()?;
        current_candidate(&self.connection, task)
    }

    pub fn expired_origin_step(
        &self,
        now: i64,
        after: Option<&str>,
    ) -> Result<Option<TaskPublicationWork>> {
        self.ensure_committed_reads()?;
        let due = now.saturating_sub(ORIGIN_RECOVERY_BACKOFF_MS);
        Ok(db!(self.connection.query_row(
            "SELECT id,common_dir FROM integration_steps WHERE kind<>'cleanup' AND state IN ('planned','sending')
               AND outcome='remote_unreadable' AND updated_at<=?1
             ORDER BY (?2 IS NOT NULL AND common_dir<=?2),common_dir,updated_at,id LIMIT 1",
            params![due, after],
            |row| Ok(TaskPublicationWork::Step {
                id: row.get(0)?,
                common_dir: row.get(1)?,
                recovering: true,
            }),
        ).optional()))
    }

    pub fn integration_step(&self, id: &str) -> Result<TaskIntegrationStep> {
        self.ensure_committed_reads()?;
        read_step(&self.connection, id)
    }

    pub fn verify_integration_target(&self, step: &TaskIntegrationStep) -> Result<()> {
        self.ensure_committed_reads()?;
        let summary = task_summary(&self.connection, &step.candidate.author.task)?;
        verify_publication_target(&self.connection, &summary.project_id, &step.transport)?;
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
            let mut events: Vec<_> = supersede_gate_tx(tx, task, now)?.into_iter().collect();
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
            events.push(event);
            Ok(events)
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
                db!(tx.execute(
                    "UPDATE integration_steps SET updated_at=?2 WHERE id=?1",
                    params![id, now],
                ));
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
            let mut events: Vec<_> = supersede_gate_tx(tx, task, now)?.into_iter().collect();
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
            events.push(integration_event(tx, task, id, "task.step_unknown", now)?);
            Ok(events)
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
        wake_ticket: Option<i64>,
        now: i64,
    ) -> Result<Option<Event>> {
        transport.validate()?;
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let task = &candidate.author.task;
            let head = queued_publication_ticket_on(tx, task)?;
            if wake_ticket.is_some() && head != wake_ticket {
                // An old queue hint is no longer a preflight for this Task.
                return Ok(None);
            }
            let state = load_task_execution_state_on(tx, task)?;
            if current_candidate(tx, task)? != *candidate
                || head.is_none()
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
            integration_event(tx, task, id, "task.integration_planned", now).map(Some)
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
    ) -> Result<Option<(Vec<Event>, bool)>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let initial = step.phase == IntegrationPhase::MergeTestPlanned
                && !step.origin_wait_expired
                && !step.sender_armed
                && !step.sender_started
                && step.sender_process.is_none();
            Ok(cancel_preparation_tx(tx, &step, now)?.map(|events| (events, initial)))
        })
    }

    pub fn record_integration_current_base(
        &mut self,
        id: &str,
        next: &str,
        observed: &str,
        now: i64,
    ) -> Result<(Vec<Event>, Option<String>)> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::MergeTestSending || step.candidate.base != observed {
                return Err(stale("Merge test has a different base or state"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok((events, None));
            }
            db!(tx.execute(
                "UPDATE integration_steps SET state='done',outcome='ok',observed_oid=?2,updated_at=?3 WHERE id=?1",
                params![id, observed, now],
            ));
            insert_step(tx, next, "squash", &step.candidate, &step.transport, None, now)?;
            Ok((Vec::new(), Some(next.to_owned())))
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
            let subject = rebuild_check_subject(&scope, &rebuild, workflow_rev);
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
    ) -> Result<(Vec<Event>, bool)> {
        self.task_write(|tx| {
            let mut step = read_step(tx, id)?;
            require_rebuild(&step)?;
            let work = integration_check_work_on(tx, &rebuild_scope(&step), &step.rebuild_checks, step.candidate.workflow_rev)?;
            let TaskCheckStep::Run(current) = work else {
                return Ok((Vec::new(), false));
            };
            if current.id != run.id || current.subject_key != run.subject_key || !current.running {
                return Ok((Vec::new(), false));
            }
            // The caller's Passed is not enough: the retained outcome must
            // match the original job and its resource cleanup must be settled.
            let released_pass = current.local_receipt.as_deref()
                .zip(run.local_receipt.as_deref())
                .is_some_and(|(current, original)| {
                    current.job_id == original.job_id && current.boot_id == original.boot_id
                        && !current.cleanup_pending
                        && matches!(
                            (current.completed.as_ref(), &outcome),
                            (Some(TaskCheckOutcome::Passed { output_digest: Some(saved), cargo_tests_passed: saved_count }),
                             TaskCheckOutcome::Passed { output_digest: Some(observed), cargo_tests_passed: observed_count })
                                if saved == observed && saved_count == observed_count
                        )
                });
            let Some(passed) = settle_integration_check_tx(tx, run, outcome, now)? else {
                return Ok((Vec::new(), false));
            };
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok((events, false));
            }
            let retry = retry_rebuild_check(tx, &mut step, &run.id, now)?;
            let continue_checks = passed
                && released_pass
                && retry.is_none()
                && !step.origin_wait_expired
                && !step.access_unknown
                && !integration_control_pending(tx, &step.candidate.author.task)?;
            Ok((retry.into_iter().collect(), continue_checks))
        })
    }

    /// Reopen a rebuild that an older release held after resolving the
    /// interrupted local check. An edited, superseded or occupied subject stays held.
    pub fn recover_held_rebuilds(&mut self, now: i64) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        let candidates = {
            let mut statement = db!(self.connection.prepare_cached(
                "SELECT s.id,t.id,c.id FROM integration_steps s JOIN tasks t ON t.id=s.task_id
                 JOIN json_each(s.admissions,'$.check_runs') r
                 JOIN check_runs c ON c.id=r.value AND c.task_id=t.id AND c.rev=t.rev AND c.gen=t.gen
                 WHERE s.kind='merge_test' AND s.state='failed' AND s.outcome='unexpected'
                   AND t.status='held' AND t.held_reason='integration_unexpected'
                   AND s.rev=t.rev AND s.gen=t.gen AND s.updated_at=t.updated_at
                   AND c.detector_fingerprint='integration' AND c.status='error' AND c.reason=?1
                   AND json_extract(c.local_receipt,'$.cleanup_pending')=0
                   AND json_extract(c.local_receipt,'$.completed.Error')=?1
                   AND NOT EXISTS (SELECT 1 FROM integration_steps newer
                       WHERE newer.task_id=s.task_id AND newer.rev=s.rev AND newer.gen=s.gen AND newer.id>s.id)
                   AND NOT EXISTS (SELECT 1 FROM integration_steps active WHERE active.common_dir=s.common_dir
                       AND active.kind<>'cleanup' AND active.state IN ('planned','sending','unknown'))
                 ORDER BY s.updated_at,s.id LIMIT 32",
            ));
            let rows = db!(
                statement.query_map([super::check_runs::CHECK_INTERRUPTED], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })
            );
            db!(rows.collect::<rusqlite::Result<Vec<_>>>())
        };
        let mut events = Vec::new();
        for (id, task, interrupted) in candidates {
            let recovered = self.task_write(|tx| {
                let state = load_task_execution_state_on(tx, &task)?;
                let active = db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM integration_steps active, integration_steps original
                     WHERE original.id=?1 AND active.common_dir=original.common_dir AND active.kind<>'cleanup'
                       AND active.state IN ('planned','sending','unknown'))",
                    [&id], |row| row.get::<_, bool>(0),
                ));
                if active || integration_control_pending(tx, &task)? {
                    return Ok(None);
                }
                let transition = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationChecksRecovered)?;
                apply_task_execution_state_tx(tx, &transition.state, now)?;
                db!(tx.execute("UPDATE integration_steps SET state='sending',outcome=NULL WHERE id=?1", [&id]));
                let mut step = read_step(tx, &id)?;
                verify_admission(tx, &step.candidate, &step.transport)?;
                restore_unsent_rebuild_checks_tx(tx, &rebuild_scope(&step), &step.rebuild_checks, &interrupted)?;
                retry_rebuild_check(tx, &mut step, &interrupted, now)?
                    .map(Some).ok_or_else(|| stale("The interrupted rebuild check has no settled custody"))
            });
            match recovered {
                Ok(Some(event)) => events.push(event),
                Ok(None) => {}
                Err(error)
                    if matches!(
                        error.code,
                        ErrorCode::StaleSubject
                            | ErrorCode::NotAllowed
                            | ErrorCode::NotFound
                            | ErrorCode::Unsupported
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(events)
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
            let event = insert_task_event(tx, now, "task.step_rebased", &scope.task, json!({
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
    ) -> Result<(Vec<Event>, Option<String>)> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::SquashSending || !core::api::is_git_oid(new_oid) {
                return Err(stale("Task squash has no matching preparation intent"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok((events, None));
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
            Ok((Vec::new(), Some(push_id.to_owned())))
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
        qualified: TaskPushTarget<'_>,
        scan: &SecretScanKey,
        sender_boot: &str,
        ci_observed_at: Option<i64>,
        now: i64,
    ) -> Result<TaskPushAdmission> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::PushPlanned
                || &step.transport != qualified.transport
                || step.candidate.base != qualified.old_oid
                || step.transport.hardened.is_some() != qualified.hardened_receipt.is_some()
                || qualified.hardened_receipt.is_some_and(|receipt| {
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
            let task = &step.candidate.author.task;
            let (_, owner_mode) = workflow_asks_owner(tx)?;
            if qualified.expected_merge_decision.is_some() && !owner_mode {
                return Err(stale("Triggered merge approval no longer authorizes this Step"));
            }
            let mut admissions = push_evidence(tx, &step, scan, CiReadback::Fresh { observed_at: ci_observed_at, now }, owner_mode)?;
            let mut events = Vec::new();
            if owner_mode {
                // The workflow can become owner-mode after the worker's mode read.
                // The next pass obtains an exact origin tree through the frozen transport.
                let Some(origin_tree) = qualified.origin_tree.filter(|oid| core::api::is_git_oid(oid)) else {
                    return Ok(TaskPushAdmission::Waiting(events));
                };
                match admit_owner_gate_tx(tx, &step, &admissions, scan, &qualified, now)? {
                    OwnerGateAdmission::Approved(decision) => admissions["merge_gate"] = decision,
                    OwnerGateAdmission::Waiting(events) => return Ok(TaskPushAdmission::Waiting(events)),
                }
                if origin_tree == step.candidate.tree {
                    admissions["target_read"] = json!({
                        "binding":core::task_revision_digest(encode_json(&step.transport)?.as_bytes()),
                        "old_oid":qualified.old_oid,
                        "tree":origin_tree,
                    });
                    if let Some(receipt) = qualified.hardened_receipt {
                        admissions["hardened_github"] = json!(receipt);
                    }
                    return settle_empty_squash_tx(tx, &step, &admissions, now).map(TaskPushAdmission::Settled);
                }
            } else {
                events.extend(supersede_gate_tx(tx, task, now)?);
            }
            admissions["target_read"] = json!({
                "binding":core::task_revision_digest(encode_json(&step.transport)?.as_bytes()),
                "old_oid":qualified.old_oid,
            });
            if let Some(receipt) = qualified.hardened_receipt {
                admissions["hardened_github"] = json!(receipt);
            }
            db!(tx.execute(
                "UPDATE integration_steps
                 SET state='sending',admissions=?2,sender_boot=?3,updated_at=?4 WHERE id=?1",
                params![id, encode_json(&admissions)?, sender_boot, now],
            ));
            sync_task_wait_tx(tx, task, Some("integration_readback"), now)?;
            Ok(TaskPushAdmission::Sending(events))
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
            verify_admission(tx, &step.candidate, &step.transport)?;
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
                let task = &step.candidate.author.task;
                let owner_wait = task_gate_on(tx, task)?
                    .is_some_and(|gate| gate.state == core::api::TaskGateState::Open);
                sync_task_wait_tx(
                    tx,
                    task,
                    Some(if owner_wait {
                        MERGE_HOLD
                    } else {
                        "integration_preparing"
                    }),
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

    pub fn integration_pr_plan(
        &self,
        id: &str,
        repository_id: u64,
        text: TaskPublicationText,
    ) -> Result<TaskPrIntent> {
        self.ensure_committed_reads()?;
        let step = read_step(&self.connection, id)?;
        let github = pr_config(&self.connection, &step)?;
        pr_plan(&self.connection, &step, &github, repository_id, text)
    }

    pub fn integration_squash_text_inputs(
        &self,
        id: &str,
    ) -> Result<(TaskDefinition, Option<String>, Vec<String>)> {
        self.ensure_committed_reads()?;
        let step = read_step(&self.connection, id)?;
        if !matches!(
            step.phase,
            IntegrationPhase::SquashPlanned | IntegrationPhase::SquashSending
        ) {
            return Err(stale(
                "Task publication text requires the exact squash phase",
            ));
        }
        verify_admission(&self.connection, &step.candidate, &step.transport)?;
        let required = self.required_task_checks_for_workflow(step.candidate.workflow_rev)?;
        let check_names = required.into_iter().map(|(name, _)| name).collect();
        let (definition, done) = squash_prose(&self.connection, &step.candidate.author)?;
        Ok((definition, done, check_names))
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
                    let Some(text) = intent.text.clone() else {
                        return Err(stale(
                            "New PR publication requires frozen title and description",
                        ));
                    };
                    if pr_config(tx, &step)? != *github
                        || pr_plan(tx, &step, github, intent.repository_id, text)? != **intent
                    {
                        return Err(stale(
                            "The recorded GitHub repository or PR changed before sending",
                        ));
                    }
                }
            }
            let mut evidence = verify_admission(tx, &step.candidate, &step.transport)?;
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
    ) -> Result<(Vec<Event>, Option<String>)> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| settle_forge(tx, &read_step(tx, id)?, outcome, now))
    }

    pub fn arm_task_integration_sender(&mut self, id: &str) -> Result<()> {
        self.task_write(|tx| {
            cleanup::require_cleanup_sender_tx(tx, id)?;
            // One open sender at a time: a closed sender (armed=0, process
            // cleared) may arm again for the next effect on the same step.
            // Each effect is proven before the next arms, and a crash leaves
            // the sender open, which reconcile treats as unsettled.
            let count = db!(tx.execute(
                "UPDATE integration_steps SET sender_armed=1,sender_started=1,
                   admissions=CASE WHEN kind='pr' THEN json_set(admissions,'$.sender_custody',?2)
                                   ELSE admissions END
                 WHERE id=?1 AND kind IN ('push_main','push_branch','pr','cleanup')
                   AND state='sending' AND sender_boot IS NOT NULL AND sender_armed=0
                   AND (kind<>'pr' OR json_type(admissions)='object')",
                params![id, PR_SENDER_CUSTODY],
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

    /// A reconciler observed this exact retained sender closed. A current
    /// different sender or receipt may not inherit that observation.
    pub fn close_observed_pr_sender(
        &mut self,
        id: &str,
        boot: &str,
        process: Option<&ProcessIdentity>,
    ) -> Result<bool> {
        self.task_write(|tx| {
            let process = process.map(encode_json).transpose()?;
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET sender_armed=0,sender_process=NULL
                 WHERE id=?1 AND kind='pr' AND state IN ('sending','unknown')
                   AND sender_armed=1 AND sender_boot=?2 AND sender_process IS ?3
                   AND json_extract(admissions,'$.sender_custody')=?4",
                params![id, boot, process, PR_SENDER_CUSTODY],
            )) == 1)
        })
    }

    pub fn settle_task_integration(
        &mut self,
        id: &str,
        outcome: IntegrationOutcome,
        observed_oid: Option<&str>,
        detail: Option<&str>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            use IntegrationOutcome::*;
            let step = read_step(tx, id)?;
            match (outcome, step.phase) {
                (Conflict, IntegrationPhase::MergeTestSending) if step.rebuild.is_none()
                    && observed_oid.is_some_and(|oid| core::api::is_git_oid(oid)
                        && oid.len() == step.candidate.base.len() && oid != step.candidate.base) => {}
                (Red, IntegrationPhase::MergeTestSending)
                    if step.rebuild.as_ref().is_some_and(|r| observed_oid == Some(&r.base)) => {}
                (Published | NotSent | Unknown | OriginUnreadable | AccessUnknown, IntegrationPhase::PushSending | IntegrationPhase::PushUnknown)
                | (LeaseLost, IntegrationPhase::PushPlanned | IntegrationPhase::PushSending | IntegrationPhase::PushUnknown)
                | (Unexpected | Rejected, IntegrationPhase::MergeTestPlanned | IntegrationPhase::MergeTestSending
                    | IntegrationPhase::SquashPlanned | IntegrationPhase::SquashSending | IntegrationPhase::PushPlanned
                    | IntegrationPhase::BranchPlanned | IntegrationPhase::PrPlanned) => {}
                _ => return Err(stale("Publication outcome does not match its journal state")),
            }
            let task = &step.candidate.author.task;
            let mut gate_events = Vec::new();
            if !step.phase.effect_pending() {
                gate_events.extend(supersede_gate_tx(tx, task, now)?);
            }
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
                Conflict | Red | Rejected => {
                    let reason = match outcome {
                        Conflict => "conflict",
                        Red => "red",
                        _ => "rejected",
                    };
                    ("failed", reason, "task.step_rejected", IntegrationTaskOutcome::Rejected)
                }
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
                gate_events.extend(finish_cancelled_preparation(tx, &step, now)?);
                return Ok(gate_events);
            }
            let settlement = if outcome == Red {
                let (_, definition) = super::tasks::task_definition_on(tx, task)?;
                let resume = super::task_attempts::task_held_resume_on(
                    tx, &state, &definition, format!("rebuild-rejected-{id}"),
                    &format!("Integration checks failed. Correct the result on this Task branch and submit again. {}",
                        detail.unwrap_or_default()),
                )?;
                TaskExecutionEvent::IntegrationChecksRejected { resume }
            } else {
                TaskExecutionEvent::IntegrationSettled { outcome: result }
            };
            let transition = reduce_task_execution(&state, &settlement)?;
            let mut data = json!({"task_id":task,"step_id":id});
            if let Some(detail) = detail.or((outcome == Conflict).then_some("merge_test conflict")) {
                data["detail"] = json!(detail);
            }
            let event = insert_task_event(tx, now, event_kind, task, data)?;
            if outcome == Red {
                gate_events.extend(super::task_attempts::persist_task_result_transition_tx(tx, &transition, now)?);
            } else {
                apply_task_execution_state_tx(tx, &transition.state, now)?;
            }
            if outcome == AccessUnknown {
                sync_task_wait_tx(tx, task, Some("integration_sender_access"), now)?;
            }
            supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
            if result == IntegrationTaskOutcome::NotSent && transition.state.status == TaskStatus::Integrating {
                insert_step(tx, &ulid::Ulid::generate().to_string(), "push_main", &step.candidate, &step.transport, step.new_oid.as_deref(), now)?;
            } else {
                let ticket = if transition.state.status == TaskStatus::Queued { event.seq } else { 0 };
                let merged = if outcome == Published { step.new_oid.as_deref() } else { None };
                set_publication_result_tx(tx, task, ticket, merged)?;
            }
            if result == IntegrationTaskOutcome::Rejected {
                set_integration_task_result_tx(tx, task, None)?;
            }
            gate_events.push(event);
            if outcome == Published {
                gate_events.extend(settle_deferred_integration_controls_tx(tx, task, true, now)?);
            }
            Ok(gate_events)
        })
    }
}

fn push_evidence(
    conn: &Connection,
    step: &TaskIntegrationStep,
    scan: &SecretScanKey,
    readback: CiReadback,
    owner_mode: bool,
) -> Result<Value> {
    let mut admissions = verify_admission(conn, &step.candidate, &step.transport)?;
    let predecessor = verify_forge_predecessor(conn, step)?;
    if owner_mode {
        admissions["merge_forge_step"] = json!(predecessor);
    }
    if let Some(ci) = external_ci_policy_on(conn, step)? {
        let timestamp = match readback {
            CiReadback::Retained => None,
            CiReadback::Fresh { observed_at, now } => Some(
                observed_at
                    .filter(|observed| {
                        now >= *observed
                            && now.saturating_sub(*observed) < ci.recovery_ms.min(60_000)
                    })
                    .ok_or_else(|| ci_stale("External CI requires a current exact readback"))?,
            ),
        };
        let checks = passing_external_ci_on(
            conn,
            &step.candidate.author,
            &ci.scope,
            &ci.requirements,
            timestamp,
        )?;
        admissions["ci_check_runs"] =
            json!(checks.iter().map(|check| &check.id).collect::<Vec<_>>());
        if owner_mode {
            admissions["merge_ci_receipts"] = json!(checks);
        }
    }
    admissions["secret_scan"] = json!({
        "key":scan, "receipt":clean_secret_scan_receipt_on(conn, scan)?
            .ok_or_else(|| stale("Outgoing range has no clean secret scan receipt"))?,
    });
    Ok(admissions)
}

fn reject_main_step_tx(tx: &Transaction<'_>, id: &str, now: i64) -> Result<()> {
    require_sender_write(db!(tx.execute(
        "UPDATE integration_steps SET state='cancelled',outcome='gate_rejected',updated_at=?2
         WHERE id=?1 AND kind='push_main' AND state='planned'",
        params![id, now],
    )))
}

fn postpone_main_gate_probe_tx(tx: &Transaction<'_>, id: &str, now: i64) -> Result<()> {
    require_sender_write(db!(tx.execute(
        "UPDATE integration_steps SET updated_at=?2 WHERE id=?1 AND kind='push_main' AND state='planned'",
        params![id, now],
    )))
}

fn settle_empty_squash_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    admissions: &Value,
    now: i64,
) -> Result<Vec<Event>> {
    let task = &step.candidate.author.task;
    let observed = &step.candidate.base;
    db!(tx.execute(
        "UPDATE integration_steps SET state='done',outcome='empty_squash',new_oid=?2,
         observed_oid=?2,admissions=?3,updated_at=?4 WHERE id=?1",
        params![step.id, observed, encode_json(admissions)?, now],
    ));
    let state = load_task_execution_state_on(tx, task)?;
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::IntegrationSettled {
            outcome: IntegrationTaskOutcome::Published,
        },
    )?;
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    set_publication_result_tx(tx, task, 0, Some(observed))?;
    sync_task_wait_tx(tx, task, None, now)?;
    let mut events = vec![integration_event(
        tx,
        task,
        &step.id,
        "task.step_empty_squash",
        now,
    )?];
    events.extend(settle_deferred_integration_controls_tx(
        tx, task, true, now,
    )?);
    Ok(events)
}

fn publication_policy(
    conn: &Connection,
    step: &TaskIntegrationStep,
) -> Result<ProjectGitPublicationView> {
    let task = task_summary(conn, &step.candidate.author.task)?;
    verify_publication_target(conn, &task.project_id, &step.transport)
}

fn owned_head(step: &TaskIntegrationStep) -> Result<String> {
    let scope = &step.candidate.author;
    ulid::Ulid::from_string(&scope.task)
        .map_err(|_| stale("The Task does not identify an owned publication branch"))?;
    Ok(scope.workspace_branch(core::AttemptRole::Executor))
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
    text: TaskPublicationText,
) -> Result<TaskPrIntent> {
    let head = owned_head(step)?;
    let outgoing = outgoing_on(step)?;
    // An upgrade may find a PR already planned for a pre-generation push.
    let published: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(admissions,'$.forge.head_ref') FROM integration_steps
         WHERE task_id=?1 AND kind='push_branch' AND state='done' AND outcome='published'
           AND input=?2 AND transport=?3 AND new_oid=?4 ORDER BY updated_at DESC,id DESC LIMIT 1",
            params![
                step.candidate.author.task,
                encode_json(&step.candidate)?,
                encode_json(&step.transport)?,
                outgoing
            ],
            |row| row.get(0),
        )
        .optional());
    let head = published
        .as_deref()
        .and_then(|s| s.strip_prefix("refs/heads/"))
        .filter(|s| *s == head || *s == format!("swarm/{}", step.candidate.author.task))
        .ok_or_else(|| stale("The PR has no matching owned branch publication"))?
        .to_owned();
    if repository_id == 0
        || step
            .transport
            .hardened
            .as_ref()
            .is_some_and(|binding| binding.policy.repository_id != repository_id)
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
        text: Some(text),
        previous: previous.as_deref().map(decode_step).transpose()?,
    })
}

fn verify_forge_predecessor(
    conn: &Connection,
    step: &TaskIntegrationStep,
) -> Result<Option<String>> {
    let policy = publication_policy(conn, step)?;
    let kind = match policy.task_publication {
        TaskPublicationMode::Main => return Ok(None),
        TaskPublicationMode::Branch => "push_branch",
        TaskPublicationMode::PullRequest => "pr",
    };
    let predecessor: Option<String> = db!(conn
        .query_row(
            "SELECT id FROM integration_steps WHERE task_id=?1 AND kind=?2 AND state='done'
            AND outcome='published' AND input=?3 AND transport=?4 AND new_oid=?5
            ORDER BY id DESC LIMIT 1",
            params![
                step.candidate.author.task,
                kind,
                encode_json(&step.candidate)?,
                encode_json(&step.transport)?,
                outgoing_on(step)?
            ],
            |row| row.get(0),
        )
        .optional());
    predecessor
        .map(Some)
        .ok_or_else(|| stale("Main publication has no matching configured forge receipt"))
}

fn external_ci_policy_on(
    conn: &Connection,
    step: &TaskIntegrationStep,
) -> Result<Option<TaskExternalCiProbe>> {
    if step.phase != IntegrationPhase::PushPlanned {
        return Err(ci_stale("External CI requires the planned main step"));
    }
    let (workflow_rev, mut workflow) = accepted_task_workflow(conn)?;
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
        && intent.text.as_ref().is_none_or(|_| {
            receipt
                .text_digest
                .as_deref()
                .is_some_and(valid_text_digest)
        })
        && intent
            .previous
            .as_ref()
            .is_none_or(|previous| receipt.id == previous.id && receipt.number == previous.number)
}

fn valid_text_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn settle_forge(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    outcome: TaskForgeOutcome,
    now: i64,
) -> Result<(Vec<Event>, Option<String>)> {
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
                return Ok((events, None));
            }
            sync_task_wait_tx(tx, task, Some(reason), now)?;
            return Ok((Vec::new(), None));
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
            return Ok((
                vec![integration_event(
                    tx,
                    task,
                    &step.id,
                    "task.step_unknown",
                    now,
                )?],
                None,
            ));
        }
        db!(tx.execute(
            "UPDATE integration_steps SET outcome=?2,updated_at=?3 WHERE id=?1",
            params![step.id, reason, now]
        ));
        sync_task_wait_tx(tx, task, Some(reason), now)?;
        return Ok((Vec::new(), None));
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
            if (step.pr_sender_leased || !step.sender_started)
                && !step.sender_armed
                && step.sender_process.is_none()
                && pr_receipt_matches(receipt, intent) =>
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
    let mut successor = None;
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
                    return Ok((events, None));
                }
                Err(error) => return Err(error),
            }
        };
        let next_id = ulid::Ulid::generate().to_string();
        insert_step(
            tx,
            &next_id,
            next,
            &step.candidate,
            &step.transport,
            step.new_oid.as_deref(),
            now,
        )?;
        // Only a confirmed effect with closed sender custody makes the next
        // stage immediately eligible. A retry stays on the existing backoff.
        if !retry
            && !step.sender_armed
            && step.sender_process.is_none()
            && (kind != "pr" || step.pr_sender_leased)
        {
            successor = Some(next_id);
        }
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
    Ok((events, successor))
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
    let mut events: Vec<_> = supersede_gate_tx(tx, task, now)?.into_iter().collect();
    events.push(integration_event(
        tx,
        task,
        &step.id,
        "task.step_cancelled",
        now,
    )?);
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

fn rebuild_check_subject(
    scope: &CommandScope,
    rebuild: &IntegrationRebuildInput,
    workflow_rev: i64,
) -> Value {
    json!({
        "task":scope.task,"rev":scope.rev,"gen":scope.r#gen,"attempt_id":scope.attempt_id,
        "kind":"change","base":rebuild.base,"tree":rebuild.tree,"commit":rebuild.commit,
        "payload_digest":null,"workflow_rev":workflow_rev,
    })
}

fn retry_rebuild_check(
    tx: &Transaction<'_>,
    step: &mut TaskIntegrationStep,
    id: &str,
    now: i64,
) -> Result<Option<Event>> {
    let rebuild = require_rebuild(step)?;
    let scope = rebuild_scope(step);
    let subject = rebuild_check_subject(&scope, rebuild, step.candidate.workflow_rev);
    let Some(index) = step.rebuild_checks.iter().position(|check| check == id) else {
        return Ok(None);
    };
    let Some(retry) = retry_interrupted_integration_check_tx(tx, &scope, &subject, id)? else {
        return Ok(None);
    };
    step.rebuild_checks[index] = retry.clone();
    db!(tx.execute(
        "UPDATE integration_steps SET admissions=json_set(admissions,'$.check_runs',json(?2)),updated_at=?3
         WHERE id=?1 AND kind='merge_test' AND state='sending'",
        params![step.id, encode_json(&step.rebuild_checks)?, now],
    ));
    insert_task_event(
        tx,
        now,
        "task.rebuild_check_recovered",
        &scope.task,
        json!({"task_id":scope.task,"step_id":step.id,"interrupted_check_id":id,"check_id":retry}),
    )
    .map(Some)
}

/// Name what currently keeps a queued change Task out of `queued_publications`,
/// then check whether its frozen Candidate is readable. None means this
/// repository is eligible for publication work.
pub(crate) fn queued_publication_blocker_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<String>> {
    let Some((ticket, kind, attempt, attempt_status, repository)) = db!(conn
        .query_row(
            "SELECT t.queue_ticket,json_extract(t.result,'$.kind'),a.attempt_id,a.status,p.repo_common_dir
             FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             LEFT JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND t.status='queued'",
            [task],
            |row| Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, String>(4)?,
            )),
        )
        .optional())
    else {
        return Ok(None);
    };
    if kind.as_deref() != Some("change") {
        return Ok(None);
    }
    if ticket <= 0 {
        return Ok(Some(
            "The Task has no publication ticket, so the integrator cannot select it.".to_owned(),
        ));
    }
    let step = db!(conn
        .query_row(
            "SELECT s.id,s.task_id,s.kind,s.state,s.outcome,t.status,t.held_reason
             FROM integration_steps s JOIN tasks t ON t.id=s.task_id
             WHERE s.common_dir=?1 AND s.kind<>'cleanup' AND s.state IN ('planned','sending','unknown')
             ORDER BY s.updated_at,s.id LIMIT 1",
            [&repository],
            |row| {
                let (step, owner, kind, state) = (
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                );
                let outcome = row
                    .get::<_, Option<String>>(4)?
                    .map(|outcome| format!(", {outcome}"))
                    .unwrap_or_default();
                let holder = if owner == task {
                    "This Task".to_owned()
                } else {
                    let held = row
                        .get::<_, Option<String>>(6)?
                        .map(|held| format!(" at {held}"))
                        .unwrap_or_default();
                    format!("Task {owner} ({}{held})", row.get::<_, String>(5)?)
                };
                Ok(format!(
                    "{holder} holds this repository's open {kind} step {step} ({state}{outcome}). \
                     Publication resumes after that step settles."
                ))
            },
        )
        .optional());
    if step.is_some() {
        return Ok(step);
    }
    let head: Option<(String, String, Option<String>)> = db!(conn
        .query_row(
            "SELECT t.id,t.status,json_extract(m.text,'$.reason')
             FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             LEFT JOIN messages m ON m.thread='task:' || t.id AND m.recipient=0
               AND m.owner_wait_closed_at IS NULL
             WHERE p.repo_common_dir=?1 AND t.status IN ('queued','review') AND t.queue_ticket>0
               AND json_extract(t.result,'$.kind')='change'
             ORDER BY t.queue_ticket,t.id LIMIT 1",
            [&repository],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    if let Some((head, status, reason)) = head
        && head != task
    {
        if reason.as_deref() == Some("integration_workflow_changed") {
            return Ok(Some(format!(
                "This repository's publication queue is waiting for the Owner to re-admit Task {head} \
                 after a workflow change. See that Task's owner action."
            )));
        }
        return Ok(Some(format!(
            "Waiting behind Task {head} ({status}) at the head of this repository's publication queue."
        )));
    }
    match (attempt, attempt_status) {
        (Some(_), Some(status)) if matches!(status.as_str(), "parked" | "stopped") => {
            match current_candidate(conn, task) {
                Ok(_) => Ok(None),
                Err(error) if error.code == ErrorCode::StaleSubject => Ok(Some(*error.message)),
                Err(error) => Err(error),
            }
        }
        (Some(attempt), Some(status)) => Ok(Some(format!(
            "Publication waits for Attempt {attempt} to park or stop; it is {status}."
        ))),
        _ => Ok(Some(
            "The Task has no current Attempt, so the integrator cannot select it.".to_owned(),
        )),
    }
}

fn queued_publication_ticket_on(conn: &Connection, task: &str) -> Result<Option<i64>> {
    let mut statement = db!(conn.prepare_cached(&format!(
        "{} SELECT queue_ticket FROM queued_publications WHERE task_id=?1",
        publication_queue_heads!(
            "AND p.repo_common_dir=(
                 SELECT project.repo_common_dir FROM tasks task
                 JOIN project_registrations project ON project.id=task.project_id WHERE task.id=?1
             )"
        )
    )));
    statement
        .query_row([task], |row| row.get(0))
        .optional()
        .map_err(sql_error!())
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
    let (workflow_rev, mut workflow) = accepted_task_workflow(conn)?;
    if workflow_rev != candidate.workflow_rev {
        let pinned = super::definitions::workflow_at_revision(conn, candidate.workflow_rev)?;
        let compatible = pinned.is_some_and(|mut pinned| {
            // Resource reservations affect scheduling only. Compare every other field by default.
            for check in pinned
                .checks
                .values_mut()
                .chain(workflow.checks.values_mut())
            {
                check.exclusive = None;
            }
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
    if !publication.supports_hardened_task_publication() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Hardened Task publication requires main mode or pull-request mode with a GitHub CLI user",
        )
        .with_where("publication.hardened.forge_steps"));
    }
    Ok(publication.clone())
}

enum PublicationWake {
    Review(TaskVerdictSubject),
    OwnerResume(TaskControlResponse),
    InitialCheck {
        scope: CommandScope,
        id: String,
        ids: Vec<String>,
    },
}

impl PublicationWake {
    fn read(kind: &str, data: &Value) -> Option<Self> {
        match kind {
            "task.review_accepted" => reviewed_code_candidate(data).map(Self::Review),
            "task.owner_resumed" if data.get("held_reason") == Some(&Value::Null) => {
                let response = serde_json::from_value::<TaskControlResponse>(data.clone()).ok()?;
                validate_ulid(&response.id).ok()?;
                validate_ulid(&response.task_id).ok()?;
                (response.rev > 0
                    && response.status == TaskStatus::Queued
                    && !response.pending
                    && response.held_reason.is_none())
                .then_some(Self::OwnerResume(response))
            }
            "task.checks_green" if data.get("exit_code")?.as_i64() == Some(0) => {
                let scope =
                    serde_json::from_value::<CommandScope>(data.get("scope")?.clone()).ok()?;
                scope.validate().ok()?;
                let id = data.get("check_run_id")?.as_str()?;
                let ids: Vec<String> =
                    serde_json::from_value(data.get("check_run_ids")?.clone()).ok()?;
                ids.iter().any(|run| run == id).then(|| Self::InitialCheck {
                    scope,
                    id: id.to_owned(),
                    ids,
                })
            }
            _ => None,
        }
    }

    fn coordinates(&self) -> (&str, i64, Option<i64>) {
        match self {
            Self::Review(subject) => {
                let (task, rev, generation) = subject.coordinates();
                (task, rev, Some(generation))
            }
            Self::OwnerResume(response) => (&response.task_id, response.rev, None),
            Self::InitialCheck { scope, .. } => (&scope.task, scope.rev, Some(scope.r#gen)),
        }
    }

    fn matches_candidate(
        &self,
        conn: &Connection,
        candidate: &TaskPublicationCandidate,
    ) -> Result<bool> {
        match self {
            Self::Review(subject) => Ok(publication_subject(candidate) == *subject
                && publication_review_on(conn, candidate)?
                    .is_some_and(|evidence| evidence.subject == *subject)),
            Self::OwnerResume(response) => {
                // Delegated receipts may also name "owner", but only local
                // Owner controls retain an acknowledged journal frame here.
                let receipt: Option<String> = db!(conn.query_row(
                    "SELECT a.receipt FROM task_admissions a JOIN tasks t ON t.id=a.task_id
                     WHERE a.id=?1 AND a.task_id=?2 AND a.principal='owner' AND a.method='task.resume'
                       AND a.control_seq>0 AND a.control_record IS NULL
                       AND length(a.control_hash)=64 AND a.control_hash NOT GLOB '*[^0-9a-f]*'
                       AND t.rev=?3 AND t.gen=?4 AND t.held_reason IS NULL
                       AND t.pending_edit_id IS NULL AND json_type(t.pending)='array'
                       AND json_array_length(t.pending)=0",
                    params![response.id, response.task_id, response.rev, candidate.author.r#gen],
                    |row| row.get(0),
                ).optional());
                Ok(receipt
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<TaskControlResponse>(raw).ok())
                    .as_ref()
                    == Some(response))
            }
            Self::InitialCheck { scope, id, ids } => {
                if *scope != candidate.author || *ids != candidate.check_runs {
                    return Ok(false);
                }
                // Only the initial last successful CheckRun can own a green
                // event's queue ticket. Verify that exact retained receipt too.
                match super::check_runs::publication_check_receipts_on(
                    conn,
                    scope,
                    candidate.workflow_rev,
                    ids,
                ) {
                    Ok(receipts) => Ok(receipts.iter().any(|(run, _)| run == id)),
                    Err(error) if error.code == ErrorCode::StaleSubject => Ok(false),
                    Err(error) => Err(error),
                }
            }
        }
    }
}

fn reviewed_code_candidate(data: &Value) -> Option<TaskVerdictSubject> {
    let subject: TaskVerdictSubject = serde_json::from_value(data.get("subject")?.clone()).ok()?;
    let TaskVerdictSubject::CodeCandidate { task_id, .. } = &subject else {
        return None;
    };
    let wrapper = match data.get("decided_by")?.as_str()? {
        "owner" => data.get("task_id")?,
        "auto" => data.pointer("/scope/task")?,
        _ => return None,
    };
    if wrapper.as_str() != Some(task_id)
        || data
            .get("task_id")
            .is_some_and(|task| task.as_str() != Some(task_id))
        || (data.get("scope").is_some()
            && data.pointer("/scope/task").and_then(Value::as_str) != Some(task_id))
    {
        return None;
    }
    Some(subject)
}

fn publication_subject(candidate: &TaskPublicationCandidate) -> TaskVerdictSubject {
    let scope = &candidate.author;
    TaskVerdictSubject::CodeCandidate {
        task_id: scope.task.clone(),
        rev: scope.rev,
        r#gen: scope.r#gen,
        base: candidate.base.clone(),
        tree: candidate.tree.clone(),
        commit: candidate.commit.clone(),
    }
}

fn publication_review_on(
    conn: &Connection,
    candidate: &TaskPublicationCandidate,
) -> Result<Option<ReviewEvidence>> {
    let scope = &candidate.author;
    let subject = publication_subject(candidate);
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

fn publication_after_rebuild_on(
    conn: &Connection,
    step_id: &str,
    repository: &str,
    ticket: i64,
) -> Result<Option<(String, TaskPublicationCandidate)>> {
    let tx = conn.unchecked_transaction().map_err(sql_error!())?;
    let mut statement = db!(tx.prepare_cached(&format!(
        "{} SELECT q.task_id,q.project_id,s.input,s.admissions,s.new_oid
             FROM queued_publications q JOIN integration_steps s ON s.task_id=q.task_id
             JOIN tasks t ON t.id=q.task_id AND t.rev=s.rev AND t.gen=s.gen
             WHERE s.id=?2 AND q.queue_ticket=?3 AND s.common_dir=q.common_dir
               AND s.kind='merge_test' AND s.state='done' AND s.outcome='rebased'
               AND s.admissions IS NOT NULL AND s.new_oid IS NOT NULL
               AND t.held_reason IS NULL AND t.pending_edit_id IS NULL
               AND json_type(t.pending)='array' AND json_array_length(t.pending)=0",
        publication_queue_heads!("AND p.repo_common_dir=?1")
    )));
    let proof = db!(statement
        .query_row(params![repository, step_id, ticket], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .optional());
    let Some((task, project, original, proof, oid)) = proof else {
        return Ok(None);
    };
    let original: TaskPublicationCandidate = decode_step(&original)?;
    let receipt: RebuildAdmission = decode_step(&proof)?;
    let candidate = match current_candidate(&tx, &task) {
        Ok(candidate) => candidate,
        Err(error) if matches!(error.code, ErrorCode::NotFound | ErrorCode::StaleSubject) => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let mut author = original.author;
    author.op_id = step_id.to_owned();
    Ok((candidate.author == author
        && candidate.workflow_rev == original.workflow_rev
        && candidate.commit == oid
        && candidate.commit == receipt.rebuild.commit
        && candidate.base == receipt.rebuild.base
        && candidate.tree == receipt.rebuild.tree
        && candidate.check_runs == receipt.check_runs)
        .then_some((project, candidate)))
}

fn publication_ready_head_on(
    conn: &Connection,
    repository: &str,
    settled_step: Option<&str>,
) -> Result<Option<(String, TaskPublicationCandidate, i64)>> {
    let tx = conn.unchecked_transaction().map_err(sql_error!())?;
    let mut statement = db!(tx.prepare_cached(&format!(
            "{} SELECT q.task_id,q.project_id,q.queue_ticket FROM queued_publications q
               JOIN tasks t ON t.id=q.task_id
               WHERE q.common_dir=?1 AND t.pending_edit_id IS NULL
                 AND t.held_reason IS NULL AND json_type(t.pending)='array' AND json_array_length(t.pending)=0
                 AND (?2 IS NULL OR EXISTS (
                   SELECT 1 FROM integration_steps s WHERE s.id=?2 AND s.common_dir=?1
                   AND s.sender_armed=0 AND s.sender_process IS NULL AND (
                     (s.kind='push_main' AND s.state='done' AND (s.outcome='published' OR (
                       s.outcome='empty_squash' AND s.observed_oid=s.new_oid
                       AND CASE WHEN json_valid(s.input) THEN json_extract(s.input,'$.base') END=s.observed_oid
                     ))) OR (
                       s.kind='merge_test' AND s.state='cancelled' AND s.outcome='cancelled'
                       AND s.sender_started=0 AND s.task_id<>q.task_id AND EXISTS (
                         SELECT 1 FROM tasks prior WHERE prior.id=s.task_id
                           AND NOT (prior.status IN ('integrating','queued','review')
                                    AND COALESCE(prior.queue_ticket,0)>0)
                       )
                     )
                   )
                 ))",
            publication_queue_heads!("AND p.repo_common_dir=?1")
        )));
    let next = db!(statement
        .query_row(params![repository, settled_step], |row| Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
        )))
        .optional());
    match next {
        Some((task, project, ticket)) => match current_candidate(&tx, &task) {
            Ok(candidate) => Ok(Some((project, candidate, ticket))),
            Err(error) if matches!(error.code, ErrorCode::NotFound | ErrorCode::StaleSubject) => {
                Ok(None)
            }
            Err(error) => Err(error),
        },
        None => Ok(None),
    }
}

fn current_candidate(conn: &Connection, task: &str) -> Result<TaskPublicationCandidate> {
    let state = load_task_execution_state_on(conn, task)?;
    let publishing = matches!(state.status, TaskStatus::Queued | TaskStatus::Integrating)
        || (state.status == TaskStatus::Held && state.held_reason.as_deref() == Some(MERGE_HOLD));
    if !publishing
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

fn squash_prose(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<(TaskDefinition, Option<String>)> {
    // Settlement freezes done_seq alongside the result. Rebuilds replace op_id,
    // but preserve the executor fence. Older Stores may have pruned the event.
    let (definition, done): (String, Option<String>) = db!(conn.query_row(
        "SELECT p.definition,json_extract(e.data,'$.request.text')
         FROM tasks t JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev
         LEFT JOIN events e ON e.seq=t.done_seq AND e.source='daemon' AND e.kind='task.done_submitted'
           AND json_extract(e.data,'$.scope.task')=t.id
           AND json_extract(e.data,'$.scope.rev')=t.rev
           AND json_extract(e.data,'$.scope.gen')=t.gen
           AND json_extract(e.data,'$.scope.attempt_id')=?4
         WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    Ok((decode_step(&definition)?, done))
}

fn read_step(conn: &Connection, id: &str) -> Result<TaskIntegrationStep> {
    let row = db!(conn.query_row(
        "SELECT kind,state,input,transport,new_oid,sender_boot,sender_armed,sender_process,sender_started,admissions,updated_at,
                COALESCE(outcome='remote_unreadable',0) AND state<>'unknown',
                COALESCE(outcome='access_unknown',0) AND state='unknown',task_id,rev,gen
         FROM integration_steps WHERE id=?1",
        [id], |row| Ok((
            row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
            row.get::<_, String>(3)?, row.get(4)?, row.get(5)?, row.get(6)?,
            row.get::<_, Option<String>>(7)?, row.get(8)?, row.get::<_, Option<String>>(9)?, row.get(10)?, row.get(11)?, row.get(12)?,
            row.get::<_,String>(13)?, row.get::<_,i64>(14)?, row.get::<_,i64>(15)?,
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
    let (forge, pr_sender_leased) = match phase {
        IntegrationPhase::BranchSending
        | IntegrationPhase::BranchUnknown
        | IntegrationPhase::PrSending
        | IntegrationPhase::PrUnknown => {
            let admission: ForgeAdmission = decode_step(
                row.9
                    .as_deref()
                    .ok_or_else(|| stale("Forge publication is missing its committed intent"))?,
            )?;
            let leased = matches!(admission.forge, TaskForgeIntent::PullRequest { .. })
                && admission
                    .evidence
                    .get("sender_custody")
                    .and_then(Value::as_str)
                    == Some(PR_SENDER_CUSTODY);
            (Some(admission.forge), leased)
        }
        _ => (None, false),
    };
    let candidate: TaskPublicationCandidate = decode_step(&row.2)?;
    let author = &candidate.author;
    if row.13 != author.task || row.14 != author.rev || row.15 != author.r#gen {
        return Err(stale(
            "IntegrationStep does not match its frozen Task author",
        ));
    }
    Ok(TaskIntegrationStep {
        id: id.to_owned(),
        phase,
        candidate,
        transport: decode_step(&row.3)?,
        new_oid: row.4,
        rebuild,
        rebuild_checks,
        sender_boot: row.5,
        sender_armed: row.6,
        sender_process: row.7.as_deref().map(decode_step).transpose()?,
        sender_started: row.8,
        pr_sender_leased,
        updated_at: row.10,
        origin_wait_expired: row.11,
        access_unknown: row.12,
        forge,
    })
}

fn integration_deadline(conn: &Connection, step: &TaskIntegrationStep) -> Result<i64> {
    let workflow = super::definitions::workflow_at_revision(conn, step.candidate.workflow_rev)?
        .ok_or_else(|| stale("Integration workflow revision is missing"))?;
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
    insert_task_event(tx, now, kind, task, json!({"task_id":task,"step_id":id}))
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
        TASK_WORKSPACE_CLEANUPS, TaskRestartCleanReleaseAuthorization,
        settle_task_cleanup_workspace_tx, task_cleanup_workspace_on,
    };
    use eliot_core::api::{
        OwnerWait, TaskGateDecisionRequest, TaskGateState, TaskGateSubject, TaskGateView,
        is_git_oid,
    };

    #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum TaskCleanupEffect {
        Archive,
        RemoveWorktree,
        RemoveBranch,
        RemoveRemoteBranch,
    }

    #[derive(Serialize, Deserialize)]
    struct CleanupAdmission {
        effect: TaskCleanupEffect,
        workflow_rev: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gate: Option<CleanupGate>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        restart_clean_release: Option<TaskRestartCleanReleaseAuthorization>,
    }

    #[derive(Serialize, Deserialize)]
    struct CleanupGate {
        view: TaskGateView,
        writer_basis: String,
        decision_id: Option<String>,
    }

    #[derive(Serialize, Deserialize)]
    struct CleanupInput {
        scope: CommandScope,
    }

    pub struct TaskCleanupStep {
        pub id: String,
        pub workspace: TaskWorkspaceCustody,
        pub quiescent: bool,
        pub archive_ref: String,
        pub archive_tip: Option<String>,
        pub tip: Option<String>,
        pub effect: TaskCleanupEffect,
        pub remote: Option<FrozenGitFetch>,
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
            update_accepted: bool,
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
                let scope: CommandScope = decode_step(&scope)?;
                let terminal = cleanup_task_terminal_on(tx, &scope, rev)?;
                if !terminal && !update_accepted {
                    sync_cleanup_update_wait_tx(tx, &scope, now, true)?;
                    return Ok(None);
                }
                sync_cleanup_update_wait_tx(tx, &scope, now, false)?;
                if let Some(id) = id.as_deref()
                    && state.as_deref() != Some("failed")
                {
                    let step = read_cleanup(tx, id)?;
                    if let Some(authorization) = step.admission.restart_clean_release.as_ref()
                        && !crate::task_attempts::task_restart_clean_release_authorization_valid_on(
                            tx,
                            &step.workspace.scope,
                            authorization,
                        )?
                        && !step.reconciling
                    {
                        cancel_unstarted_cleanup_tx(tx, id, &scope, now)?;
                        return Ok(None);
                    }
                    return Ok(Some(step));
                }

                let inherited_authorization = if let Some(id) = id.as_deref() {
                    let raw: String = db!(tx.query_row(
                        "SELECT admissions FROM integration_steps WHERE id=?1 AND kind='cleanup'",
                        [id],
                        |row| row.get(0),
                    ));
                    decode_step::<CleanupAdmission>(&raw)?.restart_clean_release
                } else {
                    None
                };
                let restart_clean_release = if let Some(authorization) = inherited_authorization {
                    if !crate::task_attempts::task_restart_clean_release_authorization_valid_on(
                        tx,
                        &scope,
                        &authorization,
                    )? {
                        if let Some(id) = id.as_deref() {
                            cancel_unstarted_cleanup_tx(tx, id, &scope, now)?;
                        }
                        return Ok(None);
                    }
                    Some(authorization)
                } else if terminal {
                    None
                } else {
                    crate::task_attempts::task_restart_clean_release_authorization_on(
                        tx, &scope, rev,
                    )?
                };
                if !cleanup_task_eligible_on(
                    tx,
                    &scope,
                    rev,
                    restart_clean_release.as_ref(),
                )? {
                    return Ok(None);
                }
                let (workspace, archive, _) = task_cleanup_workspace_on(tx, &scope)?;
                let preparation = workspace.preparation.ok_or_else(cleanup_integrity)?;
                let id = ulid::Ulid::generate().to_string();
                let admission = CleanupAdmission {
                    effect: TaskCleanupEffect::Archive,
                    workflow_rev: None,
                    gate: None,
                    restart_clean_release,
                };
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
            effect: TaskCleanupEffect,
            tip: &str,
            boot: &str,
            now: i64,
            update_accepted: bool,
        ) -> Result<Change<bool>> {
            self.ensure_task_control_durable()?;
            self.task_write(|tx| {
                let Some(mut step) = read_active_cleanup(tx, id)? else {
                    return Ok(Change::without_events(false));
                };
                if step.reconciling || step.effect != effect {
                    return Ok(Change::without_events(false));
                }
                if !update_accepted
                    && !cleanup_task_terminal_on(tx, &step.workspace.scope, step.task_rev)?
                {
                    let events = wait_cleanup_tx(tx, &step, "update_acceptance", now, false)?;
                    return Ok(Change { value: false, events });
                }
                if !is_git_oid(tip) || step.tip.as_deref().is_some_and(|saved| saved != tip) {
                    return Err(cleanup_integrity());
                }
                if effect == TaskCleanupEffect::RemoveRemoteBranch {
                    require_remote_cleanup(tx, &step)?;
                    db!(tx.execute(
                        "UPDATE integration_steps SET state='sending',sender_boot=?2,outcome=NULL,updated_at=?3 WHERE id=?1",
                        params![id,boot,now],
                    ));
                    return Ok(Change::without_events(true));
                }
                require_cleanup_workspace_tx(tx, &step, false)?;
                require_cleanup_writers_closed(tx, &step)?;
                let mut events = Vec::new();
                if step.effect != TaskCleanupEffect::Archive {
                    if step.archive_tip.as_deref() != Some(tip) {
                        return Err(cleanup_integrity());
                    }
                    let (rev, workflow) = accepted_task_workflow(tx)?;
                    let restart_clean_release =
                        match step.admission.restart_clean_release.as_ref() {
                            Some(authorization) => crate::task_attempts::
                                task_restart_clean_release_authorization_valid_on(
                                    tx,
                                    &step.workspace.scope,
                                    authorization,
                                )?,
                            None => false,
                        };
                    if let Some(gate) = step.admission.gate.take() {
                        if workflow.gate.cleanup == "owner" && cleanup_gate_matches(tx, &step, &gate, rev)? {
                            step.admission.gate = Some(gate);
                        } else {
                            events.push(crate::tasks::task_gate_event(tx, &gate.view, "task.gate_superseded", now)?);
                        }
                    }
                    if workflow.gate.cleanup == "owner"
                        && !restart_clean_release
                        && !cleanup_approved(&step)
                    {
                        if step.admission.gate.is_none() {
                            let gate = open_cleanup_gate(tx, &step, rev)?;
                            events.push(crate::tasks::task_gate_event(tx, &gate.view, "task.gate_opened", now)?);
                            step.admission.gate = Some(gate);
                            db!(tx.execute(
                                "UPDATE integration_steps SET admissions=?2 WHERE id=?1",
                                params![id,encode_json(&step.admission)?],
                            ));
                        }
                        events.extend(wait_cleanup_tx(tx, &step, "gate", now, false)?);
                        return Ok(Change { value: false, events });
                    }
                    if !matches!(workflow.gate.cleanup.as_str(), "auto" | "owner") {
                        return Err(cleanup_integrity());
                    }
                    step.admission.workflow_rev = Some(rev);
                }
                db!(tx.execute(
                    "UPDATE integration_steps SET state='sending',new_oid=?2,admissions=?3,sender_boot=?4,
                       outcome=NULL,updated_at=?5 WHERE id=?1",
                    params![id,tip,encode_json(&step.admission)?,boot,now],
                ));
                Ok(Change { value: true, events })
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
                let mut step = read_cleanup(tx, id)?;
                if !step.reconciling {
                    return Err(cleanup_integrity());
                }
                require_cleanup_workspace_tx(tx, &step, true)?;
                let tip = step.tip.as_deref().filter(|tip| is_git_oid(tip)).ok_or_else(cleanup_integrity)?;
                let scope = &step.workspace.scope;
                let terminal = cleanup_task_terminal_on(tx, scope, step.task_rev)?;
                let release_authorized = match step.admission.restart_clean_release.as_ref() {
                    Some(authorization) => {
                        crate::task_attempts::task_restart_clean_release_authorization_valid_on(
                            tx, scope, authorization,
                        )?
                    }
                    None => terminal,
                };
                let authority_invalid = !terminal
                    && step.admission.restart_clean_release.is_some()
                    && !release_authorized;
                if !applied {
                    if authority_invalid {
                        db!(tx.execute(
                            "UPDATE integration_steps SET state='cancelled',outcome='restart_clean_authority_invalid',updated_at=?2 WHERE id=?1",
                            params![id, now],
                        ));
                        super::super::coordination::sync_owner_wait_tx(
                            tx,
                            &wait_key(&step),
                            None,
                            now,
                        )?;
                        return Ok(vec![integration_event(
                            tx,
                            &scope.task,
                            id,
                            "task.workspace_cleanup_wait",
                            now,
                        )?]);
                    }
                    db!(tx.execute(
                        "UPDATE integration_steps SET state='failed',outcome='not_sent',sender_armed=0,
                         sender_process=NULL,updated_at=?2 WHERE id=?1", params![id,now],
                    ));
                    return wait_cleanup_tx(tx, &step, "effect_absent", now, true);
                }
                if authority_invalid && step.effect != TaskCleanupEffect::RemoveBranch {
                    if step.effect == TaskCleanupEffect::Archive {
                        settle_task_cleanup_workspace_tx(tx, scope, tip, false, now)?;
                    }
                    db!(tx.execute(
                        "UPDATE integration_steps SET state='cancelled',outcome='restart_clean_authority_invalid',
                         sender_boot=NULL,sender_armed=0,sender_started=0,sender_process=NULL,
                         observed_oid=?2,updated_at=?3 WHERE id=?1",
                        params![id, tip, now],
                    ));
                    super::super::coordination::sync_owner_wait_tx(
                        tx,
                        &wait_key(&step),
                        None,
                        now,
                    )?;
                    return Ok(vec![integration_event(
                        tx,
                        &scope.task,
                        id,
                        "task.workspace_cleanup_wait",
                        now,
                    )?]);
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
                    TaskCleanupEffect::RemoveRemoteBranch => return Err(cleanup_integrity()),
                };
                step.admission.effect = effect;
                let workflow_rev = step.admission.workflow_rev.take();
                db!(tx.execute(
                    "UPDATE integration_steps SET state=?2,admissions=?3,sender_boot=NULL,sender_armed=0,
                     sender_started=0,sender_process=NULL,outcome=CASE WHEN ?2='done' THEN 'ok' END,
                     observed_oid=?4,updated_at=?5 WHERE id=?1",
                    params![id,state,encode_json(&step.admission)?,tip,now],
                ));
                super::super::coordination::sync_owner_wait_tx(tx, &wait_key(&step), None, now)?;
                if state == "done" && step.workspace.attempt.role == core::AttemptRole::Executor {
                    plan_remote_cleanup(tx, &step, workflow_rev)?;
                }
                Ok(vec![integration_event(tx, &scope.task, id, event, now)?])
            })
        }

        pub fn verify_remote_cleanup(&self, step: &TaskCleanupStep) -> Result<()> {
            self.ensure_committed_reads()?;
            if step.reconciling {
                // A later workflow revision can revoke writes, not settle a past send.
                let remote = step.remote.as_ref().ok_or_else(cleanup_integrity)?;
                verify_publication_target(&self.connection, &step.workspace.project_id, remote)?;
                return Ok(());
            }
            require_remote_cleanup(&self.connection, step)
        }

        pub fn settle_remote_cleanup(
            &mut self,
            id: &str,
            observed: Option<&str>,
            now: i64,
        ) -> Result<Vec<Event>> {
            self.ensure_task_control_durable()?;
            self.task_write(|tx| {
                let step = read_cleanup(tx, id)?;
                if step.effect != TaskCleanupEffect::RemoveRemoteBranch
                    || observed.is_some_and(|oid| !is_git_oid(oid))
                {
                    return Err(cleanup_integrity());
                }
                if observed.is_some() && observed == step.tip.as_deref() {
                    return wait_cleanup_tx(tx, &step, "remote_unconfirmed", now, false);
                }
                let (state, outcome) = if observed.is_some() {
                    ("cancelled", "remote_tip_changed")
                } else {
                    ("done", "remote_absent")
                };
                db!(tx.execute(
                    "UPDATE integration_steps SET state=?2,outcome=?3,observed_oid=?4,
                     sender_armed=0,sender_process=NULL,updated_at=?5 WHERE id=?1",
                    params![id, state, outcome, observed, now],
                ));
                super::super::coordination::sync_owner_wait_tx(tx, &wait_key(&step), None, now)?;
                if observed.is_some() {
                    return cleanup_wait_event(tx, &step, outcome, now);
                }
                Ok(Vec::new())
            })
        }

        pub fn defer_task_cleanup(
            &mut self,
            id: &str,
            reason: &str,
            now: i64,
        ) -> Result<Vec<Event>> {
            self.task_write(|tx| {
                let Some(step) = read_active_cleanup(tx, id)? else {
                    return Ok(Vec::new());
                };
                if step.effect == TaskCleanupEffect::RemoveRemoteBranch && !step.reconciling && reason == "remote_unverified" {
                    db!(tx.execute(
                        "UPDATE integration_steps SET state='cancelled',outcome=?2,updated_at=?3 WHERE id=?1",
                        params![id,reason,now],
                    ));
                    super::super::coordination::sync_owner_wait_tx(tx, &wait_key(&step), None, now)?;
                    return cleanup_wait_event(tx, &step, reason, now);
                }
                wait_cleanup_tx(tx, &step, reason, now, false)
            })
        }
    }

    // Keep the completed local Step intact. Only a PR and main publication of
    // the exact same frozen candidate can nominate a branch for retirement.
    fn plan_remote_cleanup(
        tx: &Transaction<'_>,
        step: &TaskCleanupStep,
        workflow_rev: Option<i64>,
    ) -> Result<()> {
        db!(tx.execute(
            "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,
                                          transport,new_oid,admissions,updated_at)
             SELECT ?1,c.task_id,c.rev,c.gen,c.common_dir,'cleanup','planned',c.input,
                    b.transport,b.new_oid,json_object('effect','remove_remote_branch','workflow_rev',?3,
                        'local_step',c.id,'branch_step',b.id,'head_ref',json_extract(b.admissions,'$.forge.head_ref')),c.updated_at
             FROM integration_steps c
             JOIN tasks t ON t.id=c.task_id AND t.status='done' AND t.rev=c.rev AND t.gen=c.gen
             JOIN integration_steps b ON b.task_id=c.task_id AND b.rev=c.rev AND b.gen=c.gen
                AND b.common_dir=c.common_dir AND b.kind='push_branch' AND b.state='done' AND b.outcome='published'
                AND b.new_oid=t.merged_oid
                AND json_extract(b.input,'$.author.attempt_id')=json_extract(c.input,'$.scope.attempt_id')
             JOIN integration_steps p ON p.task_id=b.task_id AND p.kind='pr' AND p.state='done'
                AND p.outcome='published' AND p.input=b.input AND p.transport=b.transport AND p.new_oid=b.new_oid
                AND json_extract(p.admissions,'$.pr_receipt.head_oid')=b.new_oid
                AND 'refs/heads/' || json_extract(p.admissions,'$.pr_receipt.head_ref')=json_extract(b.admissions,'$.forge.head_ref')
             JOIN integration_steps m ON m.task_id=b.task_id AND m.kind='push_main' AND m.state='done'
                AND m.outcome='published' AND m.input=b.input AND m.transport=b.transport AND m.new_oid=b.new_oid
             WHERE c.id=?2 ORDER BY b.updated_at DESC,b.id DESC LIMIT 1",
            params![ulid::Ulid::generate().to_string(),step.id,workflow_rev],
        ));
        Ok(())
    }

    fn require_remote_cleanup(conn: &Connection, step: &TaskCleanupStep) -> Result<()> {
        let scope = &step.workspace.scope;
        let remote = step.remote.as_ref().ok_or_else(cleanup_integrity)?;
        let (rev, _) = accepted_task_workflow(conn)?;
        let head = format!(
            "refs/heads/{}",
            scope.workspace_branch(core::AttemptRole::Executor)
        );
        if step.workspace.state != "removed"
            || step.workspace.attempt.role != core::AttemptRole::Executor
            || step.admission.workflow_rev != Some(rev)
            || !db!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM integration_steps c
                 JOIN tasks t ON t.id=c.task_id AND t.status='done' AND t.rev=c.rev AND t.gen=c.gen
                 JOIN integration_steps b ON b.id=json_extract(c.admissions,'$.branch_step')
                 JOIN integration_steps l ON l.id=json_extract(c.admissions,'$.local_step')
                 WHERE c.id=?1 AND json_extract(c.admissions,'$.head_ref')=?2
                   AND l.kind='cleanup' AND l.state='done' AND l.outcome='ok' AND l.input=c.input
                   AND b.task_id=c.task_id AND b.gen=c.gen AND b.rev=c.rev AND b.new_oid=t.merged_oid
                   AND b.kind='push_branch' AND b.state='done' AND b.outcome='published'
                   AND json_extract(b.admissions,'$.forge.head_ref')=?2
                   AND b.sender_started=1 AND b.sender_armed=0 AND b.sender_process IS NULL
                   AND b.observed_oid=b.new_oid AND b.new_oid=c.new_oid AND b.transport=c.transport)",
                params![step.id,head], |r| r.get::<_,bool>(0),
            ))
        {
            return Err(cleanup_integrity());
        }
        verify_publication_target(conn, &step.workspace.project_id, remote)?;
        Ok(())
    }

    pub(crate) fn task_cleanup_gate_on(
        conn: &Connection,
        task: &str,
        workspace: Option<&str>,
    ) -> Result<Option<TaskGateView>> {
        let (rev, workflow) = accepted_task_workflow(conn)?;
        if workflow.gate.cleanup != "owner" {
            return Ok(None);
        }
        let mut statement = db!(conn.prepare(
            "SELECT id FROM integration_steps
             WHERE task_id=?1 AND kind='cleanup' AND state='planned'
               AND json_extract(admissions,'$.gate.view.workflow_rev')=?2
               AND (?3 IS NULL OR json_extract(input,'$.scope.attempt_id')=?3)
             ORDER BY CASE json_extract(admissions,'$.gate.view.state') WHEN 'open' THEN 0 ELSE 1 END,id",
        ));
        let mut rows = db!(statement.query(params![task, rev, workspace]));
        while let Some(row) = db!(rows.next()) {
            let id: String = db!(row.get(0));
            let mut step = read_cleanup(conn, &id)?;
            if let Some(gate) = step.admission.gate.take()
                && cleanup_gate_matches(conn, &step, &gate, rev)?
            {
                return Ok(Some(gate.view));
            }
        }
        Ok(None)
    }

    pub(super) fn decide_cleanup_gate_tx(
        tx: &Transaction<'_>,
        request: &TaskGateDecisionRequest,
        now: i64,
    ) -> Result<bool> {
        let id: Option<String> = db!(tx
            .query_row(
                "SELECT id FROM integration_steps
             WHERE task_id=?1 AND kind='cleanup' AND state='planned'
               AND json_extract(admissions,'$.gate.view.id')=?2",
                params![request.task_id, request.gate_id],
                |row| row.get(0),
            )
            .optional());
        let Some(id) = id else { return Ok(false) };
        let mut step = read_cleanup(tx, &id)?;
        let mut gate = step.admission.gate.take().ok_or_else(cleanup_integrity)?;
        let (rev, workflow) = accepted_task_workflow(tx)?;
        crate::tasks::require_open_task_gate(request, &gate.view)?;
        if workflow.gate.cleanup != "owner" || !cleanup_gate_matches(tx, &step, &gate, rev)? {
            return Err(stale(
                "Cleanup Gate changed. Read the current Workspace Gate.",
            ));
        }
        let (state, outcome) = if request.reject.is_some() {
            gate.view.state = TaskGateState::Rejected;
            ("cancelled", Some("gate_rejected"))
        } else {
            require_cleanup_workspace_tx(tx, &step, false)?;
            require_cleanup_writers_closed(tx, &step)?;
            gate.view.state = TaskGateState::Approved;
            ("planned", None)
        };
        gate.decision_id = Some(request.id.clone());
        step.admission.gate = Some(gate);
        db!(tx.execute(
            "UPDATE integration_steps SET state=?2,outcome=?3,admissions=?4,updated_at=?5 WHERE id=?1",
            params![id,state,outcome,encode_json(&step.admission)?,now],
        ));
        super::super::coordination::sync_owner_wait_tx(tx, &wait_key(&step), None, now)?;
        Ok(true)
    }

    fn open_cleanup_gate(
        conn: &Connection,
        step: &TaskCleanupStep,
        rev: i64,
    ) -> Result<CleanupGate> {
        let task = &step.workspace.scope.task;
        let summary = task_summary(conn, task)?;
        Ok(CleanupGate {
            view: crate::tasks::open_task_gate_on(conn, &summary, rev, cleanup_subject(step)?)?,
            writer_basis: cleanup_writer_basis(step)?,
            decision_id: None,
        })
    }

    fn cleanup_subject(step: &TaskCleanupStep) -> Result<TaskGateSubject> {
        Ok(TaskGateSubject::Cleanup {
            step_id: step.id.clone(),
            workspace_id: step.workspace.scope.attempt_id.clone(),
            archive_ref: step.archive_ref.clone(),
            archive_oid: step.archive_tip.clone().ok_or_else(cleanup_integrity)?,
        })
    }

    fn cleanup_writer_basis(step: &TaskCleanupStep) -> Result<String> {
        let workspace = &step.workspace;
        Ok(core::task_revision_digest(
            encode_json(&(
                &workspace.scope,
                &workspace.preparation,
                &workspace.workspace_process,
                &workspace.stop_proof,
            ))?
            .as_bytes(),
        ))
    }

    fn cleanup_gate_matches(
        conn: &Connection,
        step: &TaskCleanupStep,
        gate: &CleanupGate,
        workflow_rev: i64,
    ) -> Result<bool> {
        let task = &step.workspace.scope.task;
        let summary = task_summary(conn, task)?;
        Ok(
            matches!(summary.status, TaskStatus::Done | TaskStatus::Cancelled)
                && &gate.view.task_id == task
                && gate.view.rev == summary.rev
                && gate.view.rev == step.task_rev
                && gate.view.r#gen == summary.r#gen
                && gate.view.workflow_rev == workflow_rev
                && gate.view.policy_rev == crate::tasks::task_gate_policy_revision(conn, task)?
                && step.effect != TaskCleanupEffect::Archive
                && gate.view.subject == cleanup_subject(step)?
                && gate.writer_basis == cleanup_writer_basis(step)?,
        )
    }

    fn cleanup_approved(step: &TaskCleanupStep) -> bool {
        step.admission.gate.as_ref().is_some_and(|gate| {
            gate.view.state == TaskGateState::Approved && gate.decision_id.is_some()
        })
    }

    fn read_cleanup(conn: &Connection, id: &str) -> Result<TaskCleanupStep> {
        read_active_cleanup(conn, id)?.ok_or_else(|| stale("Cleanup Step is no longer active"))
    }

    fn read_active_cleanup(conn: &Connection, id: &str) -> Result<Option<TaskCleanupStep>> {
        let row = db!(conn.query_row(
            "SELECT input,admissions,state,new_oid,sender_boot,sender_armed,sender_process,rev,common_dir,transport
             FROM integration_steps WHERE id=?1 AND kind='cleanup' AND state IN ('planned','sending','unknown')",
            [id], |row| Ok((row.get::<_, String>(0)?,row.get::<_, String>(1)?,row.get::<_, String>(2)?,
                row.get(3)?,row.get(4)?,row.get(5)?,row.get::<_, Option<String>>(6)?,row.get(7)?,row.get::<_, String>(8)?,row.get::<_, String>(9)?)),
        ).optional());
        let Some((input, admission, state, tip, boot, armed, process, rev, common, transport)) =
            row
        else {
            return Ok(None);
        };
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
        let branch = workspace.scope.workspace_branch(workspace.attempt.role);
        let suffix = branch
            .strip_prefix("swarm/")
            .ok_or_else(cleanup_integrity)?;
        Ok(Some(TaskCleanupStep {
            id: id.to_owned(),
            workspace,
            quiescent,
            archive_ref: format!("refs/swarm/archive/{suffix}"),
            archive_tip,
            tip,
            effect: admission.effect,
            remote: decode_step(&transport)?,
            reconciling: state != "planned",
            sender_boot: boot,
            sender_armed: armed,
            sender_process: process.as_deref().map(decode_step).transpose()?,
            task_rev: rev,
            admission,
        }))
    }

    pub(super) fn require_cleanup_sender_tx(conn: &Transaction<'_>, id: &str) -> Result<()> {
        let (cleanup, sending): (bool, bool) = db!(conn.query_row(
            "SELECT kind='cleanup',state='sending' FROM integration_steps WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ));
        if !cleanup {
            return Ok(());
        }
        if !sending {
            return Err(cleanup_integrity());
        }
        let step = read_cleanup(conn, id)?;
        if step.effect == TaskCleanupEffect::RemoveRemoteBranch {
            return require_remote_cleanup(conn, &step);
        }
        require_cleanup_workspace_tx(conn, &step, false)?;
        require_cleanup_writers_closed(conn, &step)?;
        if step.effect != TaskCleanupEffect::Archive {
            let (rev, workflow) = accepted_task_workflow(conn)?;
            let restart_clean_release = match step.admission.restart_clean_release.as_ref() {
                Some(authorization) => {
                    crate::task_attempts::task_restart_clean_release_authorization_valid_on(
                        conn,
                        &step.workspace.scope,
                        authorization,
                    )?
                }
                None => false,
            };
            let authorized = match workflow.gate.cleanup.as_str() {
                "auto" => step.admission.gate.is_none(),
                "owner" if restart_clean_release => true,
                "owner" => match &step.admission.gate {
                    Some(gate) if cleanup_approved(&step) => {
                        cleanup_gate_matches(conn, &step, gate, rev)?
                    }
                    _ => false,
                },
                _ => false,
            };
            if step.admission.workflow_rev != Some(rev) || !authorized {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "The cleanup Gate changed before the effect",
                ));
            }
        }
        Ok(())
    }

    fn require_cleanup_workspace_tx(
        conn: &Connection,
        step: &TaskCleanupStep,
        allow_reconciled_effect: bool,
    ) -> Result<()> {
        let scope = &step.workspace.scope;
        let eligible = cleanup_task_eligible_on(
            conn,
            scope,
            step.task_rev,
            step.admission.restart_clean_release.as_ref(),
        )?;
        let settling_previous_effect = allow_reconciled_effect
            && step.reconciling
            && step.admission.restart_clean_release.is_some();
        if !(eligible || settling_previous_effect) || !step.quiescent {
            return Err(Error::new(
                ErrorCode::AgentNotQuiescent,
                "Terminal Workspace needs confirmed writer exit",
            ));
        }
        Ok(())
    }

    fn cleanup_task_eligible_on(
        conn: &Connection,
        scope: &CommandScope,
        task_rev: i64,
        restart_clean_release: Option<&TaskRestartCleanReleaseAuthorization>,
    ) -> Result<bool> {
        if cleanup_task_terminal_on(conn, scope, task_rev)? {
            return Ok(true);
        }
        let Some(authorization) = restart_clean_release else {
            return Ok(false);
        };
        crate::task_attempts::task_restart_clean_release_authorization_valid_on(
            conn,
            scope,
            authorization,
        )
    }

    fn cleanup_task_terminal_on(
        conn: &Connection,
        scope: &CommandScope,
        task_rev: i64,
    ) -> Result<bool> {
        Ok(db!(conn.query_row(
            "SELECT status IN ('done','cancelled') AND rev=?2 FROM tasks WHERE id=?1",
            params![scope.task, task_rev],
            |row| row.get(0),
        )))
    }

    fn cancel_unstarted_cleanup_tx(
        tx: &Transaction<'_>,
        id: &str,
        scope: &CommandScope,
        now: i64,
    ) -> Result<()> {
        db!(tx.execute(
            "UPDATE integration_steps SET state='cancelled',outcome='restart_clean_authority_invalid',updated_at=?2
             WHERE id=?1 AND kind='cleanup' AND state IN ('planned','failed')",
            params![id, now],
        ));
        super::super::coordination::sync_owner_wait_tx(
            tx,
            &format!("task-cleanup:{}", scope.attempt_id),
            None,
            now,
        )?;
        Ok(())
    }

    fn require_cleanup_writers_closed(tx: &Transaction<'_>, step: &TaskCleanupStep) -> Result<()> {
        let workspace = &step
            .workspace
            .preparation
            .as_ref()
            .ok_or_else(cleanup_integrity)?
            .worktree_path;
        crate::cleanup::require_cache_workspace_unreserved(tx, workspace)?;
        crate::work_truth::require_workspace_agents_idle(tx, workspace, None)?;
        if Store::has_open_git_sources_within_on(tx, workspace)? {
            return Err(Error::new(
                ErrorCode::AgentNotQuiescent,
                "A Git source in the Task Workspace is still open",
            ));
        }
        Ok(())
    }

    fn wait_key(step: &TaskCleanupStep) -> String {
        format!("task-cleanup:{}", step.workspace.scope.attempt_id)
    }

    fn sync_cleanup_update_wait_tx(
        tx: &Transaction<'_>,
        scope: &CommandScope,
        now: i64,
        blocked: bool,
    ) -> Result<()> {
        let key = format!("task-cleanup:{}", scope.attempt_id);
        let reason: Option<String> = db!(tx
            .query_row(
                "SELECT json_extract(text,'$.reason') FROM messages
             WHERE recipient=0 AND thread=?1 AND owner_wait_closed_at IS NULL",
                [&key],
                |row| row.get(0),
            )
            .optional());
        if blocked {
            super::super::coordination::sync_owner_wait_tx(
                tx,
                &key,
                Some(&OwnerWait {
                    reason: "task_cleanup_update_acceptance".to_owned(),
                    next_step: "Swarm will retry Workspace cleanup after this daemon update is accepted and rollback is no longer possible.".to_owned(),
                    next_at_ms: Some(now.saturating_add(30000)),
                    owner_action: Some("If this wait persists, inspect the update health decision and retained rollback backup.".to_owned()),
                }),
                now,
            )?;
        } else if reason.as_deref() == Some("task_cleanup_update_acceptance") {
            super::super::coordination::sync_owner_wait_tx(tx, &key, None, now)?;
        }
        Ok(())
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
            "remote_unconfirmed" | "remote_unreadable" => (
                "Swarm will read the published branch again. An attempted deletion will not be repeated.",
                None,
            ),
            "remote_unverified" => (
                "Swarm kept the remote branch and will recheck its publication and cleanup authority.",
                None,
            ),
            "gate" => (
                "Swarm will preserve the archive and recheck the cleanup policy and Workspace custody.",
                Some("Approve Workspace removal or reject it to keep the archived Workspace."),
            ),
            "dirty_workspace" => (
                "Swarm will recheck the archived Workspace.",
                Some("Preserve or remove uncommitted files before cleanup can proceed."),
            ),
            "effect_absent" => (
                "Swarm will plan a fresh cleanup after confirming Workspace custody.",
                None,
            ),
            "update_acceptance" => (
                "Swarm will retry Workspace cleanup after this daemon update is accepted and rollback is no longer possible.",
                Some(
                    "If this wait persists, inspect the update health decision and retained rollback backup.",
                ),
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
        cleanup_wait_event(tx, step, reason, now)
    }

    fn cleanup_wait_event(
        tx: &Transaction<'_>,
        step: &TaskCleanupStep,
        reason: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        let scope = &step.workspace.scope;
        Ok(vec![insert_task_event(
            tx,
            now,
            "task.workspace_cleanup_wait",
            &scope.task,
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

#[cfg(test)]
mod rebuild_fifo_tests {
    use super::*;

    #[test]
    fn continuation_requires_original_fifo_head_and_exact_rebuilt_candidate() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE project_registrations(id TEXT, repo_common_dir TEXT);
             INSERT INTO project_registrations VALUES ('project','repo');
             CREATE TABLE tasks(id TEXT, project_id TEXT, rev INTEGER, gen INTEGER, status TEXT,
                 queue_ticket INTEGER, result TEXT, counters TEXT, current_attempt_id TEXT,
                 held_reason TEXT, pending_edit_id TEXT, pending TEXT);
             CREATE TABLE task_attempts(task_id TEXT, attempt_id TEXT, gen INTEGER,
                 authorized_rev INTEGER, role TEXT, n INTEGER, status TEXT, budget_charge TEXT,
                 native_work TEXT, deadline_ms INTEGER, route_binding_json TEXT, independence TEXT);
             CREATE TABLE integration_steps(id TEXT, task_id TEXT, rev INTEGER, gen INTEGER,
                 common_dir TEXT, kind TEXT, state TEXT, outcome TEXT, input TEXT, admissions TEXT,
                 new_oid TEXT);",
        )
        .unwrap();

        let author = CommandScope {
            op_id: "original-op".into(),
            task: "task".into(),
            rev: 1,
            r#gen: 1,
            attempt_id: "attempt".into(),
        };
        let original = TaskPublicationCandidate {
            author: author.clone(),
            base: "old-base".into(),
            tree: "old-tree".into(),
            commit: "old-commit".into(),
            workflow_rev: 1,
            check_runs: vec![],
        };
        let admission = RebuildAdmission {
            rebuild: IntegrationRebuildInput {
                base: "rebuilt-base".into(),
                tree: "rebuilt-tree".into(),
                commit: "rebuilt".into(),
                original_patch: None,
                rebuilt_patch: None,
            },
            check_runs: vec!["check".into()],
            carried_review: None,
        };
        let mut author = author;
        author.op_id = "step".into();
        let outcome = TaskResult::Change {
            scope: author.clone(),
            base: admission.rebuild.base.clone(),
            tree: admission.rebuild.tree.clone(),
            commit: admission.rebuild.commit.clone(),
            workflow_rev: 1,
            check_run_ids: Some(admission.check_runs.clone()),
            check_run_id: None,
            secret_scan: None,
        };
        db.execute(
            "INSERT INTO tasks VALUES ('task','project',1,1,'queued',7,?1,
                 '{\"launch_failures\":0,\"false_done\":0}', 'attempt',NULL,NULL,'[]')",
            [encode_json(&outcome).unwrap()],
        )
        .unwrap();
        db.execute(
            "INSERT INTO task_attempts VALUES
             ('task','attempt',1,1,'executor',1,'parked','spent','observed',0,?1,NULL)",
            [json!({"route_id":"route","routes_rev":1,"harness":"fixture","verified_version":"1",
                "model":"model","account_id":"account","process_profile_id":"profile",
                "process_profile_rev":"revision"}).to_string()],
        ).unwrap();
        db.execute(
            "INSERT INTO integration_steps VALUES
             ('step','task',1,1,'repo','merge_test','done','rebased',?1,?2,'rebuilt')",
            params![
                encode_json(&original).unwrap(),
                encode_json(&admission).unwrap()
            ],
        )
        .unwrap();

        let select =
            |step, repo, ticket| publication_after_rebuild_on(&db, step, repo, ticket).unwrap();
        let (project, rebuilt) = select("step", "repo", 7).unwrap();
        assert_eq!(project, "project");
        assert_eq!(rebuilt.author, author);
        assert_eq!(rebuilt.commit, "rebuilt");
        assert!(select("step", "repo", 8).is_none());
        assert!(select("step", "other-repo", 7).is_none());
        assert!(select("other-step", "repo", 7).is_none());

        db.execute_batch(
            "INSERT INTO tasks VALUES ('earlier','project',1,1,'review',6,
                 '{\"kind\":\"change\"}','{}',NULL,NULL,NULL,'[]');",
        )
        .unwrap();
        assert!(select("step", "repo", 7).is_none());
        db.execute_batch(
            "DELETE FROM tasks WHERE id='earlier';
             UPDATE tasks SET pending_edit_id='pending-edit';",
        )
        .unwrap();
        assert!(select("step", "repo", 7).is_none());
        db.execute_batch(
            "UPDATE tasks SET pending_edit_id=NULL;
             UPDATE integration_steps SET new_oid='another-commit';",
        )
        .unwrap();
        assert!(select("step", "repo", 7).is_none());
        db.execute_batch(
            "UPDATE integration_steps SET new_oid='rebuilt';
             INSERT INTO integration_steps VALUES
                ('open','other',1,1,'repo','push_main','unknown',NULL,NULL,NULL,NULL);",
        )
        .unwrap();
        assert!(select("step", "repo", 7).is_none());
    }
}

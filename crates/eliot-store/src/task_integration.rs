//! Durable preparation and publication of an exact Task candidate.

mod cleanup;
mod forge;
mod holds;
use holds::*;
mod merge_gate;
mod queue;
mod settlement;
mod train;
use crate::projects::{
    publication_registration_unavailable, publication_target_if_registered,
    verify_finished_pr_readback_target, verify_publication_target,
};
use forge::*;
pub(crate) use queue::queued_publication_blocker_on;
use queue::*;
use settlement::{push_evidence, settle_integration_tx};
use train::*;

pub(crate) use merge_gate::task_gate_on;
use merge_gate::{
    MERGE_HOLD, OwnerGateAdmission, admit_owner_gate_tx, supersede_gate_tx, workflow_asks_owner,
};

use super::check_runs::{
    ExternalCiObservation, ExternalCiProgress, ExternalCiScope, ExternalCiState, TaskCheckOutcome,
    TaskCheckReceipt, TaskCheckRun, TaskCheckStep, begin_frozen_check_tx, ci_stale,
    clean_secret_scan_receipt_on, enqueue_integration_checks, integration_check_work_on,
    passing_external_ci_on, prepare_external_ci_tx, publication_check_receipts_on,
    retry_frozen_check_tx, settle_external_ci_tx, settle_integration_check_tx,
    supersede_integration_checks_tx,
};
use super::task_attempts::{accepted_code_review_on, load_task_execution_state_on};
use super::tasks::{
    accepted_task_workflow, apply_task_execution_state_tx, integration_control_pending,
    set_integration_task_result_tx, set_publication_result_tx,
    settle_deferred_integration_controls_tx, sync_task_wait_tx, task_owner_wait_on, task_result_on,
    task_summary,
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

pub use super::task_attempts::checkpoint::{
    TaskCheckpointDisposition, TaskCheckpointInput, TaskCheckpointPhase, TaskCheckpointStep,
};
use super::task_attempts::checkpoint::{checkpoint_authorized, checkpoint_step_on};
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    train: Option<Train>,
}

pub struct PreparedIntegrationRebuild {
    id: String,
    transport: FrozenGitFetch,
    head: TaskPublicationCandidate,
    input: String,
    rebuild: IntegrationRebuildInput,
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
    #[allow(
        dead_code,
        reason = "Step row keeps its write stamp; reads use phase and outcome."
    )]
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

// The journal also owns cleanup, which reuses a step for successive effects.
// Only a proved cleanup effect can return an in-flight row to planned.
#[derive(Clone, Copy, PartialEq)]
enum StepFrom {
    LocalPlanned,
    LocalSending,
    Unsent,
    MainPlanned,
    MainPending,
    ForgePlanned,
    ForgePending,
    CleanupPlanned,
    CleanupPending,
    CleanupUnstarted,
    LegacyRemote,
}

impl StepFrom {
    fn guard(self, next: &str) -> Result<&'static str> {
        use StepFrom::*;
        Ok(match (self, next) {
            (LocalPlanned, "sending") => "kind IN ('merge_test','squash') AND state='planned'",
            (LocalSending, "done") => "kind IN ('merge_test','squash') AND state='sending'",
            (Unsent, "failed" | "cancelled") => {
                "kind NOT IN ('cleanup','checkpoint_branch') AND
                (state='planned' OR (kind IN ('merge_test','squash') AND state='sending'))"
            }
            (MainPlanned, "sending") => {
                "kind='push_main' AND state='planned' AND outcome IS NOT 'gate_wait'"
            }
            (MainPlanned, "done" | "cancelled") => "kind='push_main' AND state='planned'",
            (MainPending, "unknown" | "done" | "failed") => {
                "kind='push_main' AND state IN ('sending','unknown')"
            }
            (ForgePlanned, "sending") => "kind IN ('push_branch','pr') AND state='planned'",
            (ForgePending, "unknown") => "kind IN ('push_branch','pr') AND state='sending'",
            (ForgePending, "done" | "failed") => {
                "kind IN ('push_branch','pr') AND state IN ('sending','unknown')"
            }
            (CleanupPlanned, "planned" | "sending" | "cancelled" | "done") => {
                "kind='cleanup' AND state='planned'"
            }
            (CleanupPending, "unknown" | "planned" | "done" | "cancelled" | "failed") => {
                "kind='cleanup' AND state IN ('sending','unknown')"
            }
            (CleanupUnstarted, "cancelled") => "kind='cleanup' AND state IN ('planned','failed')",
            (LegacyRemote, "cancelled") => {
                "kind='cleanup' AND state IN ('planned','sending','unknown')
                AND json_extract(admissions,'$.effect')='remove_remote_branch'"
            }
            _ => return Err(stale("Invalid IntegrationStep transition")),
        })
    }
}

/// Only the legacy migration addresses a set of rows. All live transitions
/// must win the guarded write before their Task or Workspace can advance.
fn advance(
    tx: &Transaction<'_>,
    from: StepFrom,
    next: &str,
    columns: &'static str,
    values: &[&dyn rusqlite::ToSql],
) -> Result<()> {
    let guard = from.guard(next)?;
    let subject = if from == StepFrom::LegacyRemote {
        ""
    } else {
        "id=?1 AND "
    };
    let sql = format!(
        "UPDATE integration_steps SET state=?{}, {columns} WHERE {subject}({guard})",
        values.len() + 1
    );
    let count = db!(tx.execute(
        &sql,
        rusqlite::params_from_iter(values.iter().chain(params![next]))
    ));
    if from != StepFrom::LegacyRemote && count != 1 {
        return Err(stale(
            "IntegrationStep no longer matches its expected state",
        ));
    }
    Ok(())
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
    PrAdopted(TaskPrReceipt),
    PrPublished(TaskPrReceipt),
    NotSent,
    LeaseLost,
    Conflict,
    Unreadable,
    Unknown,
}

pub enum TaskExternalCiWork {
    NotRequired,
    Settled(Vec<Event>),
    Waiting,
    Probe(Box<TaskExternalCiProbe>),
}

pub struct TaskExternalCiProbe {
    pub github: ProjectGitHubCliView,
    pub requirements: BTreeMap<String, ExternalCiCheck>,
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
    Adopt,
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
    },
    Checkpoint {
        id: String,
        common_dir: String,
    },
    Candidate {
        task_id: String,
        project_id: String,
        common_dir: String,
    },
}

impl TaskPublicationWork {
    pub fn repository(&self) -> &str {
        match self {
            Self::Step { common_dir, .. }
            | Self::Checkpoint { common_dir, .. }
            | Self::Candidate { common_dir, .. }
            | Self::ApprovedMerge { common_dir, .. } => common_dir,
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

impl Store {
    pub fn requalify_unpublished_integration(
        &mut self,
        id: &str,
        reason: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| requalify_tx(tx, id, reason, now))
    }
}

fn requalify_tx(tx: &Transaction<'_>, id: &str, reason: &str, now: i64) -> Result<Vec<Event>> {
    let step = read_step(tx, id)?;
    if step.phase.effect_pending() {
        return Err(stale("An authorized push requires publication readback"));
    }
    if step.phase == IntegrationPhase::PushPlanned {
        crate::check_runs::close_external_ci_tx(tx, &step.candidate.author.task, id, now, false)?;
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
        IntegrationTaskOutcome::OriginRestored
    } else {
        IntegrationTaskOutcome::Rebased { review: false }
    };
    let transition =
        reduce_task_execution(&state, &TaskExecutionEvent::IntegrationSettled { outcome })?;
    advance(
        tx,
        StepFrom::Unsent,
        "failed",
        "outcome='requalification_required',updated_at=?2",
        params![id, now],
    )?;
    supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    let event = integration_event(
        tx,
        task,
        id,
        "task.integration_requalification_required",
        now,
    )?;
    // Both parked gates and expired origin waits released their tickets.
    crate::tasks::record_task_queue_ticket_tx(tx, task, event.seq)?;
    sync_task_wait_tx(tx, task, Some(reason), now)?;
    events.push(event);
    Ok(events)
}

impl Store {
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
            db!(tx.execute(
                "UPDATE integration_steps SET updated_at=?2 WHERE id=?1",
                params![id, now],
            ));
            sync_task_wait_tx(tx, task, Some(reason), now)?;
            Ok(Vec::new())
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
                return Err(stale(
                    "Origin readback does not match the unsent IntegrationStep",
                ));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            let task = &step.candidate.author.task;
            let state = load_task_execution_state_on(tx, task)?;
            if state.status != TaskStatus::Held
                || state.held_reason.as_deref() != Some("integration_unknown")
                || state.rev != step.candidate.author.rev
                || state.r#gen != step.candidate.author.r#gen
            {
                return Err(stale("Task changed while awaiting origin"));
            }
            advance(
                tx,
                StepFrom::Unsent,
                "failed",
                "outcome='remote_unreadable',observed_oid=?2,updated_at=?3",
                params![id, observed, now],
            )?;
            supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::IntegrationSettled {
                    outcome: IntegrationTaskOutcome::OriginRestored,
                },
            )?;
            apply_task_execution_state_tx(tx, &transition.state, now)?;
            let event = integration_event(tx, task, id, "task.integration_origin_restored", now)?;
            set_publication_result_tx(tx, task, event.seq, None, now)?;
            Ok(vec![event])
        })
    }

    /// A follower conflicting even without the speculative stack needs the
    /// same rework as the head. Record a terminal local observation, never
    /// another open repository lease or a speculative OID as the rework base.
    pub fn reject_conflicting_follower(
        &mut self,
        head_id: &str,
        ticket: i64,
        candidate: &TaskPublicationCandidate,
        main: &str,
        detail: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let head = read_step(tx, head_id)?;
            let source = &candidate.author;
            let task = &source.task;
            let state = load_task_execution_state_on(tx, task)?;
            if head.phase != IntegrationPhase::MergeTestSending
                || head.rebuild.is_some()
                || head.origin_wait_expired
                || head.candidate.train.is_some()
                || workflow_asks_owner(tx)?.1
                || !core::api::is_git_oid(main)
                || main.len() != candidate.base.len()
                || main == candidate.base
                || state.status != TaskStatus::Queued
                || ticket <= ticket_on(tx, &head.candidate.author.task)?
                || ticket_on(tx, task)? != ticket
                || integration_control_pending(tx, &head.candidate.author.task)?
                || integration_control_pending(tx, task)?
            {
                return Ok(Vec::new());
            }
            let mut transport = head.transport;
            transport.advertised_oid.clone_from(&candidate.base);
            transport.validate()?;
            verify_admission(tx, candidate, &transport)?;
            let started = reduce_task_execution(&state, &TaskExecutionEvent::IntegrationStarted)?;
            let id = ulid::Ulid::generate().to_string();
            db!(tx.execute(
                "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,transport,outcome,observed_oid,updated_at)
                 VALUES (?1,?2,?3,?4,?5,'merge_test','failed',?6,?7,'conflict',?8,?9)",
                params![id,task,source.rev,source.r#gen,transport.common_dir,
                    encode_json(candidate)?,encode_json(&transport)?,main,now],
            ));
            settlement::reject_for_rework_tx(tx, &started.state, &id, source, detail, now)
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
                advance(
                    tx,
                    StepFrom::LocalPlanned,
                    "sending",
                    "updated_at=?2",
                    params![id, now],
                )?;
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
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(Some((events, initial)));
            }
            Ok(discard_changed_train_tx(tx, &step, now)?.map(|events| (events, false)))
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
            advance(
                tx,
                StepFrom::LocalSending,
                "done",
                "outcome='ok',observed_oid=?2,updated_at=?3",
                params![id, observed, now],
            )?;
            insert_step(
                tx,
                next,
                "squash",
                &step.candidate,
                &step.transport,
                None,
                now,
            )?;
            Ok((Vec::new(), Some(next.to_owned())))
        })
    }

    /// Bind the prepared tree and every required CheckRun before checking it.
    pub fn record_integration_rebuild(
        &mut self,
        prepared: PreparedIntegrationRebuild,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        let PreparedIntegrationRebuild {
            id,
            transport,
            mut head,
            input,
            rebuild,
        } = prepared;
        let train = head.train.take();
        let id = id.as_str();
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            if step.phase != IntegrationPhase::MergeTestSending
                || step.rebuild.is_some()
                || step.candidate != head
                || step.transport != transport
            {
                return Err(stale("Merge test changed after preparation"));
            }
            if let Some(events) = cancel_preparation_tx(tx, &step, now)? {
                return Ok(events);
            }
            // Binding the range admits no sender. Recheck the exact sources
            // here, then require full live evidence at check and send admission.
            if let Some(train) = &train && !train.current(tx)? {
                return Ok(Vec::new());
            }
            verify_admission(tx, &head, &transport)?;
            let scope = rebuild_scope(&step);
            let workflow_rev = step.candidate.workflow_rev;
            let subject = rebuild_check_subject(&scope, &rebuild, workflow_rev);
            let check_runs = enqueue_integration_checks(tx, &scope, &subject, workflow_rev)?;
            let admission = RebuildAdmission { rebuild, check_runs, carried_review: None };
            db!(tx.execute(
                "UPDATE integration_steps SET admissions=?2,new_oid=?3,observed_oid=?4,updated_at=?5,input=?6 WHERE id=?1",
                params![id, encode_json(&admission)?, admission.rebuild.commit, admission.rebuild.base, now, input],
            ));
            Ok(vec![integration_event(tx, &scope.task, id, "task.integration_rebuild_prepared", now)?])
        })
    }

    /// The Step already owns the repository. A scan does not change its phase.
    /// Check admission and completion still validate under the writer.
    pub fn verify_integration_rebuild(&self, id: &str) -> Result<()> {
        let step = self.integration_step(id)?;
        require_rebuild(&step)?;
        verify_admission(&self.connection, &step.candidate, &step.transport)?;
        Ok(())
    }

    pub fn integration_check_work(&self, step: &TaskIntegrationStep) -> Result<TaskCheckStep> {
        self.ensure_committed_reads()?;
        step.check_work(&self.connection)
    }

    pub fn begin_integration_check(
        &mut self,
        id: &str,
        run: &TaskCheckRun,
        environment_digest: &str,
        diagnostic_digest: &str,
        receipt: &mut TaskCheckReceipt,
        now: i64,
    ) -> Result<Option<String>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let rebuild = require_rebuild(&step)?;
            if integration_control_pending(tx, &step.candidate.author.task)? {
                return Ok(None);
            }
            verify_admission(tx, &step.candidate, &step.transport)?;
            let current = step.check_work(tx)?;
            if !matches!(current, TaskCheckStep::Run(current) if current.id == run.id && current.subject_key == run.subject_key && !current.running) {
                return Ok(None);
            }
            let scope = rebuild_scope(&step);
            let subject = rebuild_check_subject(&scope, rebuild, step.candidate.workflow_rev);
            receipt.failure_series = crate::check_runs::check_failure_series_on(
                tx, run, &scope, &subject, diagnostic_digest,
            )?;
            begin_frozen_check_tx(tx, run, &step.rebuild_checks, environment_digest, receipt, now)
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
            let TaskCheckStep::Run(current) = step.check_work(tx)? else {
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
            if !passed {
                let retry = retry_rebuild_check(tx, &mut step, now)?;
                return Ok((retry.into_iter().collect(), false));
            }
            let continue_checks = released_pass
                && !step.origin_wait_expired
                && !step.access_unknown
                && !integration_control_pending(tx, &step.candidate.author.task)?;
            Ok((Vec::new(), continue_checks))
        })
    }

    const APPROVED_MERGE: &str = "SELECT s.id,s.common_dir
        FROM integration_steps s JOIN tasks t ON t.id=s.task_id
        WHERE s.kind='push_main' AND s.state='planned' AND s.outcome='gate_wait'
          AND t.status='integrating' AND t.held_reason IS NULL
          AND json_extract(t.gate_wait,'$.state')='approved'
          AND NOT EXISTS (SELECT 1 FROM integration_steps a
            WHERE a.common_dir=s.common_dir AND a.kind<>'cleanup'
              AND a.state IN ('planned','sending','unknown')
              AND NOT (a.kind='push_main' AND a.state='planned' AND a.outcome IS 'gate_wait'))";

    pub fn approved_merge_repositories(&self, task: Option<&str>) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let filter = if task.is_some() {
            "AND s.task_id=?1"
        } else {
            ""
        };
        let mut statement = db!(self.connection.prepare_cached(&format!(
            "{} {filter} GROUP BY s.common_dir",
            Self::APPROVED_MERGE
        )));
        let rows = db!(statement.query_map(rusqlite::params_from_iter(task), |row| row.get(1)));
        Ok(db!(rows.collect::<rusqlite::Result<Vec<_>>>()))
    }

    /// Only the oldest still-approved send may claim this free repository slot.
    pub fn activate_approved_merge_gate(
        &mut self,
        repository: &str,
    ) -> Result<Option<TaskPublicationWork>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let mut statement = db!(tx.prepare_cached(&format!(
                "UPDATE integration_steps SET outcome=NULL WHERE id=(
                    SELECT id FROM ({} AND s.common_dir=?1 ORDER BY s.updated_at,s.id LIMIT 1)
                 ) RETURNING id,common_dir",
                Self::APPROVED_MERGE
            )));
            Ok(db!(statement
                .query_row([repository], |row| {
                    Ok(TaskPublicationWork::Step {
                        id: row.get(0)?,
                        common_dir: row.get(1)?,
                    })
                })
                .optional()))
        })
    }

    pub fn finish_integration_rebuild(
        &mut self,
        id: &str,
        scan: &SecretScanKey,
        now: i64,
    ) -> Result<(Vec<Event>, Option<String>)> {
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
                advance(tx, StepFrom::LocalSending, "done", "outcome='rebased',updated_at=?2", params![id, now])?;
                return Ok((finish_cancelled_preparation(tx, &step, now)?,None));
            }
            if let Some(events)=discard_changed_train_tx(tx,&step,now)? {
                return Ok((events,None));
            }
            verify_admission(tx, &step.candidate, &step.transport)?;
            if step.candidate.train.is_some() {
                let mut stack = step.candidate.clone();
                stack.base.clone_from(&rebuild.base);
                stack.tree.clone_from(&rebuild.tree);
                stack.commit.clone_from(&rebuild.commit);
                stack.train.as_mut().expect("train").checked=Some(step.rebuild_checks.clone());
                let mut target = step.transport.clone();
                target.advertised_oid.clone_from(&stack.base);
                target.validate()?;
                let next=ulid::Ulid::generate().to_string();
                let kind=match publication_policy(tx,&step)?.task_publication {
                    TaskPublicationMode::Main=>"push_main",
                    _=>"push_branch",
                };
                advance(tx, StepFrom::LocalSending, "done", "outcome='train_checked',updated_at=?2", params![id, now])?;
                insert_step(tx,&next,kind,&stack,&target,Some(&stack.commit),now)?;
                return Ok((Vec::new(),Some(next)));
            }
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
            advance(tx, StepFrom::LocalSending, "done", "outcome='rebased',admissions=?2,updated_at=?3", params![id, encode_json(&admission)?, now])?;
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
            Ok((vec![event],None))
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
            advance(
                tx,
                StepFrom::LocalSending,
                "done",
                "outcome='ok',new_oid=?2,updated_at=?3",
                params![id, new_oid, now],
            )?;
            let mode = publication_policy(tx, &step)?.task_publication;
            let kind = match mode {
                TaskPublicationMode::Main => "push_main",
                TaskPublicationMode::Branch | TaskPublicationMode::PullRequest => "push_branch",
            };
            insert_step(
                tx,
                push_id,
                kind,
                &step.candidate,
                &step.transport,
                Some(new_oid),
                now,
            )?;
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
            advance(tx, StepFrom::MainPlanned, "sending", "admissions=?2,sender_boot=?3,updated_at=?4",
                params![id, encode_json(&admissions)?, sender_boot, now],
            )?;
            if let Some(train) = &step.candidate.train {
                for member in train.members.iter().skip(1) {
                    let follower=&member.candidate.author.task;
                    let state=load_task_execution_state_on(tx,follower)?;
                    let transition=reduce_task_execution(&state,&TaskExecutionEvent::IntegrationStarted)?;
                    apply_task_execution_state_tx(tx,&transition.state,now)?;
                    sync_task_wait_tx(tx,follower,Some("integration_readback"),now)?;
                    events.push(integration_event(tx,follower,id,"task.integration_planned",now)?);
                }
            }
            sync_task_wait_tx(tx, task, Some("integration_readback"), now)?;
            Ok(TaskPushAdmission::Sending(events))
        })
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
                 WHERE id=?1 AND kind<>'checkpoint_branch' AND state='sending' AND sender_armed=1 AND sender_process IS NULL",
                params![id, encode_json(process)?],
            ));
            require_sender_write(count)
        })
    }

    pub fn close_task_integration_sender(&mut self, id: &str) -> Result<()> {
        self.task_write(|tx| {
            let count = db!(tx.execute(
                "UPDATE integration_steps SET sender_armed=0,sender_process=NULL
                 WHERE id=?1 AND kind<>'checkpoint_branch' AND state IN ('sending','unknown') AND sender_armed=1",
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
        self.task_write(|tx| settle_integration_tx(tx, id, outcome, observed_oid, detail, now))
    }
}

fn discard_changed_train_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    now: i64,
) -> Result<Option<Vec<Event>>> {
    let Some(train) = &step.candidate.train else {
        return Ok(None);
    };
    if step.phase.effect_pending() || step.origin_wait_expired || train.current(tx)? {
        return Ok(None);
    }
    if step.rebuild.is_some()
        && matches!(step.check_work(tx)?, TaskCheckStep::Run(run) if run.running)
    {
        return Ok(None);
    }
    release_train_tx(tx, step, false, None, now).map(Some)
}

fn release_train_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    split: bool,
    detail: Option<&str>,
    now: i64,
) -> Result<Vec<Event>> {
    let members = &step
        .candidate
        .train
        .as_ref()
        .ok_or_else(|| stale("Missing train"))?
        .members;
    let task = &step.candidate.author.task;
    let (outcome, event) = if split {
        ("train_split", "task.integration_train_split")
    } else {
        ("train_withdrawn", "task.integration_train_withdrawn")
    };
    let left_end = members[(members.len() - 1) / 2].ticket;
    advance(tx, StepFrom::Unsent, "failed", "outcome=?2,updated_at=?3,
         admissions=json_set(COALESCE(admissions,'{}'),'$.first_ticket',?4,'$.left_end',?5,'$.right_end',?6)",
         params![step.id,outcome,now,members[0].ticket,left_end,members[members.len()-1].ticket])?;
    if integration_control_pending(tx, task)? {
        return finish_cancelled_preparation(tx, step, now);
    }
    supersede_integration_checks_tx(tx, &step.rebuild_checks, now)?;
    let state = load_task_execution_state_on(tx, task)?;
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::IntegrationSettled {
            outcome: IntegrationTaskOutcome::Rebased { review: false },
        },
    )?;
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    Ok(vec![insert_task_event(
        tx,
        now,
        event,
        task,
        json!({"task_id":task,"step_id":step.id,"members":members.len(),"left_end":left_end,"detail":detail}),
    )?])
}

/// A receipt is terminal at insertion. Only the parent Step can authorize a sender.
fn train_receipt_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    member: &Member,
    now: i64,
) -> Result<String> {
    let id = ulid::Ulid::generate().to_string();
    let source = &member.candidate;
    db!(tx.execute(
        "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,transport,new_oid,admissions,outcome,observed_oid,updated_at)
         SELECT ?2,?3,?4,?5,common_dir,'push_main','done',?6,transport,?7,
                json_object('train_step',id,'tip',new_oid,'parent',?8,'tree',?9),'published',observed_oid,?10
         FROM integration_steps WHERE id=?1 AND state='done'",
        params![step.id,id,source.author.task,source.author.rev,source.author.r#gen,encode_json(source)?,
            member.squash.commit,member.squash.base,member.squash.tree,now]
    ));
    Ok(id)
}

fn reject_main_step_tx(tx: &Transaction<'_>, id: &str, now: i64) -> Result<()> {
    advance(
        tx,
        StepFrom::MainPlanned,
        "cancelled",
        "outcome='gate_rejected',updated_at=?2",
        params![id, now],
    )
}

fn postpone_main_gate_probe_tx(tx: &Transaction<'_>, id: &str, now: i64) -> Result<()> {
    require_sender_write(db!(tx.execute(
        "UPDATE integration_steps SET outcome='gate_wait',updated_at=?2 WHERE id=?1 AND kind='push_main' AND state='planned'",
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
    advance(
        tx,
        StepFrom::MainPlanned,
        "done",
        "outcome='empty_squash',new_oid=?2,
         observed_oid=?2,admissions=?3,updated_at=?4",
        params![step.id, observed, encode_json(admissions)?, now],
    )?;
    let state = load_task_execution_state_on(tx, task)?;
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::IntegrationSettled {
            outcome: IntegrationTaskOutcome::Published,
        },
    )?;
    apply_task_execution_state_tx(tx, &transition.state, now)?;
    set_publication_result_tx(tx, task, 0, Some(observed), now)?;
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
        match step.check_work(tx)? {
            TaskCheckStep::Run(run) if run.running => return Ok(None),
            TaskCheckStep::Empty => true,
            _ => false,
        }
    } else {
        false
    };
    let (from, state, outcome) = if checked {
        (StepFrom::LocalSending, "done", "rebased")
    } else {
        (StepFrom::Unsent, "cancelled", "cancelled")
    };
    advance(
        tx,
        from,
        state,
        "outcome=?2,updated_at=?3",
        params![step.id, outcome, now],
    )?;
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

impl TaskIntegrationStep {
    fn check_work(&self, conn: &Connection) -> Result<TaskCheckStep> {
        require_rebuild(self)?;
        integration_check_work_on(
            conn,
            &rebuild_scope(self),
            &self.rebuild_checks,
            self.candidate.workflow_rev,
        )
    }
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
    now: i64,
) -> Result<Option<Event>> {
    let rebuild = require_rebuild(step)?;
    let scope = rebuild_scope(step);
    let subject = rebuild_check_subject(&scope, rebuild, step.candidate.workflow_rev);
    let Some((index, retry)) = retry_frozen_check_tx(
        tx,
        &scope,
        &subject,
        &step.rebuild_checks,
        step.candidate.workflow_rev,
    )?
    else {
        return Ok(None);
    };
    let id = std::mem::replace(&mut step.rebuild_checks[index], retry.clone());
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

// Keep all integration_steps writes in the journal owner.
fn plan_cleanup_tx(tx: &Connection, values: impl rusqlite::Params) -> Result<()> {
    db!(tx.execute("INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,transport,admissions,new_oid,updated_at)
                 VALUES (?1,?2,?3,?4,?5,'cleanup','planned',?6,'null',?7,?8,?9)",values));
    Ok(())
}

fn retain_cleanup_admission_tx(tx: &Connection, values: impl rusqlite::Params) -> Result<()> {
    db!(tx.execute(
        "UPDATE integration_steps SET admissions=?2 WHERE id=?1",
        values
    ));
    Ok(())
}

/// The ledger owns scheduling and process custody. The publication owner
/// authenticates the exact receipt and rechecks workflow authority at send.
fn publication_removal_on(conn: &Connection, row: &GitResource) -> Result<PublicationRemovalRead> {
    let task = row
        .task
        .as_deref()
        .ok_or_else(|| stale("Missing publication owner"))?;
    let (_, workflow) = accepted_task_workflow(conn)?;
    let pr = row
        .pr
        .map(i64::try_from)
        .transpose()
        .map_err(|_| stale("Invalid PR number"))?;
    let raw=db!(conn.query_row(
        "SELECT CASE WHEN p.task_id=t.id THEN json_extract(p.input,'$.author')
                   ELSE json_extract(p.input,'$.train.members[#-1].candidate.author') END AS owner,
                p.transport,t.project_id
         FROM artifacts a JOIN integration_steps p ON p.id=json_extract(a.body,'$.op_id')
         JOIN tasks t ON t.id=json_extract(a.body,'$.task')
         JOIN task_attempts x ON x.task_id=t.id AND x.gen=a.generation AND x.role='executor'
           AND x.attempt_id=CASE WHEN p.task_id=t.id THEN json_extract(p.input,'$.author.attempt_id')
                    ELSE json_extract(p.input,'$.train.members[#-1].candidate.author.attempt_id') END
         JOIN task_attempt_custody c ON c.task_id=x.task_id AND c.gen=x.gen AND c.attempt_id=x.attempt_id
         JOIN workspaces w ON w.id=c.workspace_id AND w.agent IS NULL AND w.repo_common_dir=p.common_dir
         WHERE a.id=?1 AND p.id=?2 AND t.id=?3 AND p.new_oid=?4 AND p.observed_oid=p.new_oid
           AND x.status IN ('stopped','parked','lost') AND w.target_generation=a.generation
           AND (x.status<>'lost' OR x.native_work='confirmed_absent')
           AND NOT EXISTS (SELECT 1 FROM task_runtime_intents i WHERE i.task_id=x.task_id
                AND i.gen=x.gen AND i.attempt_id=x.attempt_id AND i.state IN ('planned','sending','unknown'))
           AND p.state='done' AND p.outcome='published' AND p.sender_armed=0 AND p.sender_process IS NULL
           AND (a.generation<t.gen OR t.status IN ('done','cancelled'))
           AND (?7 OR (w.phase='removed' AND EXISTS (
             SELECT 1 FROM integration_steps l WHERE l.task_id=t.id AND l.kind='cleanup'
               AND json_extract(l.input,'$.scope.attempt_id')=x.attempt_id AND l.state='done' AND l.outcome='ok'
               AND json_extract(l.admissions,'$.gate.view.state')='approved')))
           AND ((?6 IS NULL AND p.kind='push_branch' AND json_extract(p.admissions,'$.forge.head_ref')=?5
                 AND (p.sender_started=1 OR json_extract(p.admissions,'$.forge.old_oid')=p.new_oid))
             OR (p.kind='pr' AND json_extract(p.admissions,'$.pr_receipt.number')=?6
                 AND 'refs/heads/'||json_extract(p.admissions,'$.pr_receipt.head_ref')=?5
                 AND json_extract(p.admissions,'$.pr_receipt.head_oid')=?4
                 AND json_extract(p.admissions,'$.pr_receipt.repository_id')=json_extract(a.body,'$.repository_id')))",
        params![row.id,row.op_id,task,row.oid,row.reference,pr,workflow.gate.cleanup=="auto"],
        |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?))).optional())
        .ok_or_else(||stale("Publication custody or cleanup approval is missing"))?;
    let scope: CommandScope = decode_step(&raw.0)?;
    scope.validate()?;
    let transport: FrozenGitFetch = decode_step(&raw.1)?;
    if scope.task != task
        || (row.reference
            != format!(
                "refs/heads/{}",
                scope.workspace_branch(core::AttemptRole::Executor)
            )
            && row.reference != format!("refs/heads/swarm/{task}"))
    {
        return Err(stale("Publication owner changed"));
    }
    let Some(publication) = publication_target_if_registered(conn, &raw.2, &transport)? else {
        return Ok(PublicationRemovalRead::RegistrationMissing { project: raw.2 });
    };
    let github = match publication.task_publication {
        TaskPublicationMode::Branch if pr.is_none() => None,
        TaskPublicationMode::PullRequest => Some(
            publication
                .github_cli
                .ok_or_else(|| stale("Missing GitHub binding"))?,
        ),
        _ => return Err(stale("Publication mode changed")),
    };
    Ok(PublicationRemovalRead::Ready(
        scope,
        Box::new(transport),
        github,
    ))
}

fn missing_cleanup_registration_on(
    conn: &Connection,
    row: &GitResource,
    project: &str,
) -> Result<bool> {
    if !can_park_missing_cleanup_registration(row) {
        return Ok(false);
    }
    match publication_removal_on(conn, row) {
        Ok(PublicationRemovalRead::RegistrationMissing { project: current }) => Ok(current == project),
        Ok(PublicationRemovalRead::Ready(..)) => Ok(false),
        Err(error) if error.code == ErrorCode::StaleSubject => Ok(false),
        Err(error) => Err(error),
    }
}

pub fn can_park_missing_cleanup_registration(row: &GitResource) -> bool {
    row.kind == "remote_branch"
        && row.state == "retained"
        && row.task.is_some()
        && row.pr.is_none()
        && row.remote.is_none()
        && row.removal.is_none()
        && row.boot.is_none()
        && row.process.is_none()
        && !row.armed
}

/// Committed publication cleanup evidence before starting Git. The missing
/// registration case carries the exact Task project key, not a repository path.
pub enum PublicationRemovalRead {
    Ready(
        CommandScope,
        Box<FrozenGitFetch>,
        Option<ProjectGitHubCliView>,
    ),
    RegistrationMissing {
        project: String,
    },
}

impl PublicationRemovalRead {
    fn require_ready(self) -> Result<(CommandScope, FrozenGitFetch, Option<ProjectGitHubCliView>)> {
        match self {
            Self::Ready(scope, transport, github) => Ok((scope, *transport, github)),
            Self::RegistrationMissing { .. } => Err(publication_registration_unavailable()),
        }
    }
}

/// Frozen proof target for observing a finished Task's retained PR, not a
/// deletion permit. Keep the receipt binding through the final Store write.
#[derive(PartialEq, Eq)]
pub struct FinishedTaskPrReadback {
    pub transport: FrozenGitFetch,
    pub github: ProjectGitHubCliView,
    pub receipt: TaskPrReceipt,
    pr_step: String,
    publication_since: i64,
    task_rev: i64,
    task_gen: i64,
    owner: CommandScope,
}

pub(crate) fn finished_task_pr_readback_on(
    conn: &Connection,
    row: &GitResource,
) -> Result<Option<FinishedTaskPrReadback>> {
    let Some(task) = row.task.as_deref() else {
        return Ok(None);
    };
    let branch = can_park_missing_cleanup_registration(row)
        && row.repository_id.is_none()
        && row.branch.is_none();
    if !branch
        && (row.kind != "pull_request"
            || row.state != "retained"
            || row.pr.is_none()
            || row.repository_id.is_none())
    {
        return Ok(None);
    }
    // The FIFO leader owns both steps; the last member can own the ref.
    // Match the frozen publication as in pr_plan, ignoring only timeout_ms.
    let raw = db!(conn
        .query_row(
            "SELECT t.project_id,t.rev,t.gen,p.transport,json_extract(p.admissions,'$.pr_receipt'),
                a.generation,CASE WHEN p.task_id=t.id THEN json_extract(p.input,'$.author')
                     ELSE json_extract(p.input,'$.train.members[#-1].candidate.author') END,p.id
         FROM artifacts a
         JOIN tasks t ON t.id=json_extract(a.body,'$.task')
         LEFT JOIN integration_steps p ON p.id=CASE WHEN ?11='pull_request' THEN ?3 ELSE (
             SELECT MIN(pr.id) FROM integration_steps b JOIN integration_steps pr
               ON pr.task_id=b.task_id AND pr.rev=b.rev AND pr.gen=b.gen
              AND pr.kind='pr' AND pr.state='done' AND pr.outcome='published'
              AND pr.input=b.input AND pr.new_oid=b.new_oid
              AND json_remove(pr.transport,'$.timeout_ms')=json_remove(b.transport,'$.timeout_ms')
             WHERE b.id=?3 AND b.common_dir=?6
               AND b.kind='push_branch' AND b.state='done' AND b.outcome='published'
               AND b.new_oid=?4 AND b.observed_oid=b.new_oid
               AND b.sender_armed=0 AND b.sender_process IS NULL
               AND (b.sender_started=1 OR json_extract(b.admissions,'$.forge.old_oid')=b.new_oid)
               AND json_extract(b.admissions,'$.forge.head_ref')=?5
             HAVING COUNT(*)=1) END
           AND p.kind='pr' AND p.state='done' AND p.outcome='published'
           AND p.new_oid=?4 AND p.observed_oid=p.new_oid
           AND p.common_dir=?6 AND p.sender_armed=0 AND p.sender_process IS NULL
         WHERE a.id=?1 AND a.agent IS NULL AND a.cleanup_state='retained'
           AND t.id=?2 AND t.status IN ('done','cancelled')
           AND json_extract(a.body,'$.op_id')=?3 AND json_extract(a.body,'$.oid')=?4
           AND json_extract(a.body,'$.reference')=?5 AND json_extract(a.body,'$.common')=?6
           AND json_extract(a.body,'$.repo')=?7 AND json_extract(a.body,'$.kind')=?11
           AND json_extract(a.body,'$.pr') IS ?8 AND json_extract(a.body,'$.repository_id') IS ?9
           AND json_extract(a.body,'$.removal') IS ?10
           AND (?11='pull_request' OR (json_extract(a.body,'$.remote') IS NULL
               AND json_extract(a.body,'$.branch') IS NULL AND json_extract(a.body,'$.boot') IS NULL
               AND json_extract(a.body,'$.process') IS NULL))
           AND COALESCE(json_extract(a.body,'$.armed'),0)=0",
            params![
                row.id,
                task,
                row.op_id,
                row.oid,
                row.reference,
                row.common,
                row.repo,
                row.pr
                    .map(i64::try_from)
                    .transpose()
                    .map_err(|_| stale("Invalid PR number"))?,
                row.repository_id
                    .map(i64::try_from)
                    .transpose()
                    .map_err(|_| stale("Invalid PR repository"))?,
                row.removal,
                row.kind
            ],
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, Option<String>>(7)?
            ))
        )
        .optional());
    let Some((project, task_rev, task_gen, transport, receipt, generation, owner, pr_step)) = raw
    else {
        return Ok(None);
    };
    let invalid = || stale("Original PR publication receipt is missing or no longer exact");
    let owner: CommandScope = decode_step(&owner.ok_or_else(invalid)?)?;
    owner.validate()?;
    if owner.task != task
        || owner.r#gen != generation
        || (row.reference
            != format!(
                "refs/heads/{}",
                owner.workspace_branch(core::AttemptRole::Executor)
            )
            && row.reference != format!("refs/heads/swarm/{task}"))
    {
        return Err(invalid());
    }
    let receipt: TaskPrReceipt = decode_step(&receipt.ok_or_else(invalid)?)?;
    if receipt.id == 0
        || row.pr.is_some_and(|n| receipt.number != n)
        || row
            .repository_id
            .is_some_and(|id| receipt.repository_id != id)
        || (branch && (receipt.number == 0 || receipt.repository_id == 0))
        || row.reference != format!("refs/heads/{}", receipt.head_ref)
        || receipt.head_oid != row.oid
        || receipt.base_ref != "main"
    {
        return Err(invalid());
    }
    let transport: FrozenGitFetch = decode_step(&transport.ok_or_else(invalid)?)?;
    if transport.canonical_checkout != row.repo || transport.common_dir != row.common {
        return Err(invalid());
    }
    let (publication, publication_since) =
        verify_finished_pr_readback_target(conn, &project, &transport)?;
    if branch && transport.registration_revision >= publication_since {
        return Ok(None);
    }
    if publication.task_publication != TaskPublicationMode::PullRequest {
        return Err(invalid());
    }
    let github = publication.github_cli.ok_or_else(invalid)?;
    Ok(Some(FinishedTaskPrReadback {
        transport,
        github,
        receipt,
        pr_step: pr_step.ok_or_else(invalid)?,
        publication_since,
        task_rev,
        task_gen,
        owner,
    }))
}

pub(crate) fn retire_legacy_remote_steps_tx(tx: &Transaction<'_>) -> Result<()> {
    // An old cleanup may have inferred ownership from a candidate alone.
    // Never promote that inference into permission to delete a ref or PR.
    let mut stmt = db!(tx.prepare(
        "SELECT c.id,c.task_id,c.updated_at FROM integration_steps c
         WHERE c.kind='cleanup' AND json_extract(c.admissions,'$.effect')='remove_remote_branch'
           AND c.state IN ('planned','sending','unknown')
           AND NOT EXISTS (SELECT 1 FROM artifacts a WHERE a.agent IS NULL AND json_valid(a.body)
             AND a.generation=c.gen AND json_extract(a.body,'$.task')=c.task_id
             AND json_extract(a.body,'$.reference')=json_extract(c.admissions,'$.head_ref')
             AND (c.state='planned' OR json_extract(a.body,'$.removal')=c.id))"
    ));
    let mut rows = db!(stmt.query([]));
    while let Some(row) = db!(rows.next()) {
        let id: String = db!(row.get(0));
        let task: String = db!(row.get(1));
        crate::coordination::sync_owner_wait_tx(
            tx,
            &format!("git:retention:{id}"),
            Some(&core::api::OwnerWait {
                reason: format!("Task {task} has no verified receipt for remote cleanup {id}"),
                next_step: "Keep the remote publication until ownership can be established.".into(),
                next_at_ms: None,
                owner_action: Some(
                    "Inspect the original publication and its sender custody.".into(),
                ),
            }),
            db!(row.get(2)),
        )?;
    }
    advance(
        tx,
        StepFrom::LegacyRemote,
        "cancelled",
        "outcome='migrated_to_artifacts'",
        &[],
    )
}

impl Store {
    pub fn settle_git_removal(
        &mut self,
        row: &GitResource,
        outcome: &GitRemovalOutcome,
        now: i64,
    ) -> Result<Option<Event>> {
        self.settle_git_removal_when(row, outcome, now, |tx| match outcome {
            // The writer closure runs inside the same transaction as the
            // park. If registration won, preserve the existing deadline.
            GitRemovalOutcome::RegistrationMissing { project, .. } => {
                missing_cleanup_registration_on(tx, row, project)
            }
            _ => Ok(true),
        })
    }

    pub fn begin_git_removal(&mut self, row: &GitResource, op: &str, boot: &str) -> Result<()> {
        if let Some(branch) = &row.branch
            && row.remote.is_some()
            && !self.cleanup_agent_quiescent(branch)?
        {
            return Err(Error::new(
                ErrorCode::AgentNotQuiescent,
                "Agent custody changed",
            ));
        }
        self.task_write(|tx| {
            if row.task.is_some() && matches!(row.kind.as_str(), "remote_branch" | "pull_request") {
                publication_removal_on(tx, row)?.require_ready()?;
            }
            Self::begin_git_removal_tx(tx, row, op, boot)
        })
    }

    pub fn publication_removal(
        &self,
        row: &GitResource,
    ) -> Result<(CommandScope, FrozenGitFetch, Option<ProjectGitHubCliView>)> {
        self.publication_removal_read(row)?.require_ready()
    }

    pub fn publication_removal_read(&self, row: &GitResource) -> Result<PublicationRemovalRead> {
        self.ensure_committed_reads()?;
        publication_removal_on(&self.connection, row)
    }

    pub fn finished_task_pr_readback(
        &self,
        row: &GitResource,
    ) -> Result<Option<FinishedTaskPrReadback>> {
        self.ensure_committed_reads()?;
        finished_task_pr_readback_on(&self.connection, row)
    }

    pub fn settle_finished_task_pr(
        &mut self,
        row: &GitResource,
        proof: &FinishedTaskPrReadback,
        now: i64,
    ) -> Result<Option<Event>> {
        self.settle_git_removal_when(row, &crate::GitRemovalOutcome::Removed, now, |tx| {
            Ok(finished_task_pr_readback_on(tx, row)?.as_ref() == Some(proof))
        })
    }

    pub fn claim_task(
        &mut self,
        input: &TaskClaimInput,
        now: i64,
    ) -> Result<Change<TaskClaimOutcome>> {
        validate_ulid(&input.op_id)?;
        validate_ulid(&input.attempt_id)?;
        let digest = canonical::digest_serializable(input)?;
        self.ensure_committed_reads()?;
        if let Some(value) = Self::replay_task_claim_on(&self.connection, input, &digest)? {
            return Ok(Change::without_events(value));
        }
        self.task_write(|tx| Self::claim_task_tx(tx, input, now, &digest))
    }
}

fn refresh_forge_tx(tx: &Connection, values: impl rusqlite::Params) -> Result<()> {
    db!(tx.execute(
        "UPDATE integration_steps SET outcome=?2,updated_at=?3 WHERE id=?1",
        values
    ));
    Ok(())
}

fn observe_held_push_tx(tx: &Connection, values: impl rusqlite::Params) -> Result<()> {
    db!(tx.execute(
        "UPDATE integration_steps SET observed_oid=?2,updated_at=?3,
                         outcome=CASE WHEN ?4 THEN 'access_unknown' ELSE outcome END WHERE id=?1",
        values
    ));
    Ok(())
}

impl Store {
    pub fn task_checkpoint_step(&self, id: &str) -> Result<Option<TaskCheckpointStep>> {
        self.ensure_committed_reads()?;
        checkpoint_step_on(&self.connection, id)
    }

    /// Reserve the same slot as final publication. A read of the Workspace
    /// only proposes this intent; current authority is checked again here.
    pub fn plan_task_checkpoint(
        &mut self,
        input: &TaskCheckpointInput,
        transport: &FrozenGitFetch,
        tip: &str,
        now: i64,
    ) -> Result<bool> {
        input.validate(tip, transport)?;
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let id = &input.scope.op_id;
            if let Some(saved) = checkpoint_step_on(tx, id)? {
                if saved.input == *input && saved.transport == *transport && saved.tip == tip {
                    return Ok(true);
                }
                return Err(stale("Checkpoint operation already has a different intent"));
            }
            if !checkpoint_authorized(tx, input, transport)?
                || tip == input.workspace.comparison_base
            {
                return Ok(false);
            }
            if checkpoint_repository_busy_on(tx, &transport.common_dir)? {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "Checkpoint is queued behind repository publication",
                )
                .with_where("task.checkpoint.repository_slot"));
            }
            if checkpoint_owns_old_tip(tx, &input.scope, transport, &input.workspace.head_ref, tip)?
            {
                return Ok(false);
            }
            db!(tx.execute(
                "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,
                    transport,new_oid,admissions,updated_at)
                 VALUES(?1,?2,?3,?4,?5,'checkpoint_branch','planned',?6,?7,?8,?9,?10)",
                params![
                    id,
                    input.scope.task,
                    input.scope.rev,
                    input.scope.r#gen,
                    transport.common_dir,
                    encode_json(input)?,
                    encode_json(transport)?,
                    tip,
                    encode_json(&TaskCheckpointPhase::Pin)?,
                    now
                ],
            ));
            Ok(true)
        })
    }

    pub fn checkpoint_repository_busy(&self, repository: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        checkpoint_repository_busy_on(&self.connection, repository)
    }

    /// The pin uses its own exact lease; an old Candidate sender cannot arm,
    /// record, or close it by supplying the Step ID.
    pub fn arm_checkpoint_pin(&mut self, id: &str, boot: &str, now: i64) -> Result<bool> {
        require_nonempty(boot, "checkpoint sender boot")?;
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(step) = checkpoint_step_on(tx, id)? else {
                return Ok(false);
            };
            if step.phase != TaskCheckpointPhase::Pin
                || step.sender_started
                || !checkpoint_authorized(tx, &step.input, &step.transport)?
            {
                return Ok(false);
            }
            arm_checkpoint_effect(tx, &step, boot, now)
        })
    }

    pub fn record_checkpoint_pin_process(
        &mut self,
        id: &str,
        boot: &str,
        process: &ProcessIdentity,
        now: i64,
    ) -> Result<bool> {
        self.record_checkpoint_process(id, boot, process, CheckpointEffect::Pin, now)
    }

    /// Called only after the exact local sender is closed and authoritative
    /// readback proves that its literal pin names the frozen tip.
    pub fn settle_checkpoint_pin(
        &mut self,
        id: &str,
        boot: &str,
        process: &ProcessIdentity,
        observed_tip: &str,
        now: i64,
    ) -> Result<bool> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET state='planned',admissions=?4,sender_boot=NULL,
                 sender_process=NULL,sender_armed=0,updated_at=?6
             WHERE id=?1 AND kind='checkpoint_branch' AND state='sending'
               AND admissions=?7 AND sender_boot=?2 AND sender_process=?3
               AND sender_armed=1 AND new_oid=?5",
                params![
                    id,
                    boot,
                    encode_json(process)?,
                    encode_json(&TaskCheckpointPhase::Pinned)?,
                    observed_tip,
                    now,
                    encode_json(&TaskCheckpointPhase::Pin)?
                ],
            )) == 1)
        })
    }

    /// Release only an unchanged, exact pin lease after proven absence.
    /// None denotes an explicit no-spawn result from the process supervisor;
    /// an unknown spawn or a live sender must keep the journal row fenced.
    pub fn refuse_checkpoint_pin(
        &mut self,
        id: &str,
        boot: &str,
        closed_process: Option<&ProcessIdentity>,
        now: i64,
    ) -> Result<bool> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET state='failed',admissions=?4,outcome=?5,
                 sender_boot=NULL,sender_process=NULL,sender_armed=0,updated_at=?6
             WHERE id=?1 AND kind='checkpoint_branch' AND state='sending'
               AND admissions=?7 AND sender_boot=?2 AND sender_process IS ?3 AND sender_armed=1",
                params![
                    id,
                    boot,
                    closed_process.map(encode_json).transpose()?,
                    encode_json(&TaskCheckpointPhase::PinFailed)?,
                    if closed_process.is_some() {
                        "pin_absent"
                    } else {
                        "pin_not_spawned"
                    },
                    now,
                    encode_json(&TaskCheckpointPhase::Pin)?
                ],
            )) == 1)
        })
    }

    /// Freeze the exact remote observation and durable scanner receipt. The
    /// caller must establish fast-forward eligibility with the registered
    /// Git transport before entering this phase. No process is armed here.
    pub fn prepare_task_checkpoint_send(
        &mut self,
        id: &str,
        expected_old: Option<&str>,
        scan_key: &SecretScanKey,
        now: i64,
    ) -> Result<bool> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(step) = checkpoint_step_on(tx, id)? else { return Ok(false); };
            if step.phase != TaskCheckpointPhase::Pinned
                || expected_old.is_some_and(|old| !core::api::is_git_oid(old)
                    || old.len() != step.tip.len() || old == step.tip
                    || old.bytes().all(|byte| byte == b'0'))
                || !checkpoint_scan_matches(&step, scan_key)
                || !checkpoint_authorized(tx, &step.input, &step.transport)?
                || crate::check_runs::local_scan_custody_open_on(tx, &step.input.scope)?
            {
                return Ok(false);
            }
            if let Some(old) = expected_old
                && !checkpoint_owns_old_tip(tx, &step.input.scope, &step.transport, &step.input.workspace.head_ref, old)?
            {
                return Ok(false);
            }
            let Some(scan_receipt) = clean_secret_scan_receipt_on(tx, scan_key)? else {
                return Ok(false);
            };
            let phase = TaskCheckpointPhase::Send {
                expected_old: expected_old.map(str::to_owned),
                scan_key: scan_key.clone(),
                scan_receipt,
            };
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET admissions=?2,sender_started=0,updated_at=?3
                 WHERE id=?1 AND kind='checkpoint_branch' AND state='planned'
                   AND admissions=?4 AND sender_boot IS NULL AND sender_armed=0 AND sender_process IS NULL",
                params![id,encode_json(&phase)?,now,encode_json(&TaskCheckpointPhase::Pinned)?],
            )) == 1)
        })
    }

    /// Revalidate the registered authority and the same passed scan receipt at
    /// the exact native send boundary. A readback does not call this again.
    pub fn arm_task_checkpoint_send(
        &mut self,
        id: &str,
        boot: &str,
        installed_scan_key: &SecretScanKey,
        now: i64,
    ) -> Result<bool> {
        require_nonempty(boot, "checkpoint sender boot")?;
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(step) = checkpoint_step_on(tx, id)? else {
                return Ok(false);
            };
            let TaskCheckpointPhase::Send {
                scan_key,
                scan_receipt,
                ..
            } = &step.phase
            else {
                return Ok(false);
            };
            if step.sender_started
                || scan_key != installed_scan_key
                || !checkpoint_authorized(tx, &step.input, &step.transport)?
                || !checkpoint_scan_matches(&step, scan_key)
                || !db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM check_runs
                     WHERE id=?1 AND check_id='secret_scan' AND status='passed' AND command=?2)",
                    params![scan_receipt, encode_json(scan_key)?],
                    |row| row.get::<_, bool>(0),
                ))
            {
                return Ok(false);
            }
            arm_checkpoint_effect(tx, &step, boot, now)
        })
    }

    pub fn record_task_checkpoint_send_process(
        &mut self,
        id: &str,
        boot: &str,
        process: &ProcessIdentity,
        now: i64,
    ) -> Result<bool> {
        self.record_checkpoint_process(id, boot, process, CheckpointEffect::Send, now)
    }

    /// The native supervisor proved that no child was ever dispatched.
    /// An uncertain spawn cannot return the step to its pinned phase.
    pub fn reset_unspawned_task_checkpoint_send(
        &mut self,
        id: &str,
        boot: &str,
        now: i64,
    ) -> Result<bool> {
        self.task_write(|tx| {
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET state='planned',admissions=?3,sender_armed=0,
                 sender_started=1,sender_boot=NULL,updated_at=?4
             WHERE id=?1 AND kind='checkpoint_branch' AND state='sending'
               AND json_extract(admissions,'$.phase')='send'
               AND sender_boot=?2 AND sender_armed=1 AND sender_process IS NULL",
                params![id, boot, encode_json(&TaskCheckpointPhase::Pinned)?, now],
            )) == 1)
        })
    }

    /// Readback proves that the original remote ref names the exact tip.
    /// When the exact value is proved and the recorded sender is already closed,
    /// only local pin release remains. Do not requalify a changed registration
    /// or dispatch a retry based on the absence of remote proof.
    pub fn settle_task_checkpoint_send(
        &mut self,
        expected: &TaskCheckpointStep,
        observed_tip: &str,
        now: i64,
    ) -> Result<bool> {
        self.ensure_task_control_durable()?;
        if !matches!(&expected.phase, TaskCheckpointPhase::Send { .. })
            || !expected.sender_armed
            || !expected.sender_started
            || expected.sender_process.is_none()
            || observed_tip != expected.tip
        {
            return Ok(false);
        }
        self.task_write(|tx| {
            let id = &expected.input.scope.op_id;
            if checkpoint_step_on(tx, id)?.as_ref() != Some(expected) { return Ok(false); }
            let phase = TaskCheckpointPhase::Release { observed_tip: observed_tip.to_owned() };
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET state='planned',admissions=?2,observed_oid=?3,
                     sender_boot=NULL,sender_process=NULL,sender_armed=0,sender_started=0,updated_at=?4
                 WHERE id=?1 AND kind='checkpoint_branch' AND state IN ('sending','unknown')
                   AND admissions=?5 AND sender_boot IS ?6 AND sender_process IS ?7 AND sender_armed=1",
                params![id,encode_json(&phase)?,observed_tip,now,encode_json(&expected.phase)?,
                    expected.sender_boot,expected.sender_process.as_ref().map(encode_json).transpose()?],
            )) == 1)
        })
    }

    /// A definite native no-effect result closes only the recorded sender;
    /// the caller must have proved its native family quiescent. It is not
    /// a publication receipt, even if another actor set the same tip.
    pub fn settle_unsent_checkpoint_push(
        &mut self,
        expected: &TaskCheckpointStep,
        reason: TaskCheckpointDisposition,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        let outcome = match reason {
            TaskCheckpointDisposition::LeaseRejected => "checkpoint_lease_rejected",
            TaskCheckpointDisposition::AlreadyPresent => "checkpoint_already_present",
            _ => return Ok(Vec::new()),
        };
        if !matches!(expected.phase, TaskCheckpointPhase::Send { .. })
            || !expected.sender_armed
            || !expected.sender_started
            || expected.sender_process.is_none()
        {
            return Ok(Vec::new());
        }
        self.task_write(|tx| {
            let id = &expected.input.scope.op_id;
            if checkpoint_step_on(tx, id)?.as_ref() != Some(expected) {
                return Ok(Vec::new());
            }
            let phase = TaskCheckpointPhase::Retained { reason };
            let changed = db!(tx.execute(
                "UPDATE integration_steps SET state='failed',outcome=?7,
                    admissions=?2,observed_oid=NULL,updated_at=?3,sender_boot=NULL,sender_process=NULL,sender_armed=0
                 WHERE id=?1 AND kind='checkpoint_branch' AND state IN ('sending','unknown')
                   AND admissions=?4 AND sender_boot IS ?5 AND sender_process IS ?6 AND sender_armed=1",
                params![id,encode_json(&phase)?,now,encode_json(&expected.phase)?,
                    expected.sender_boot,expected.sender_process.as_ref().map(encode_json).transpose()?,outcome],
            ));
            if changed != 1 { return Ok(Vec::new()); }
            Ok(vec![insert_task_event(tx, now, "task.checkpoint_disposition", &expected.input.scope.task,
                json!({"step_id":id, "tip":expected.tip, "disposition":phase}))?])
        })
    }

    /// After remote readback, this lease may only remove the exact local pin.
    pub fn arm_task_checkpoint_release(&mut self, id: &str, boot: &str, now: i64) -> Result<bool> {
        require_nonempty(boot, "checkpoint release boot")?;
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(step) = checkpoint_step_on(tx, id)? else {
                return Ok(false);
            };
            if !matches!(step.phase, TaskCheckpointPhase::Release { .. })
                || step.sender_started
                || crate::check_runs::local_scan_custody_open_on(tx, &step.input.scope)?
            {
                return Ok(false);
            }
            arm_checkpoint_effect(tx, &step, boot, now)
        })
    }

    /// No release child was ever dispatched. The recorded remote proof
    /// remains ready for a later local attempt.
    pub fn reset_unspawned_task_checkpoint_release(
        &mut self,
        id: &str,
        boot: &str,
        now: i64,
    ) -> Result<bool> {
        self.task_write(|tx| {
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET state='planned',sender_started=0,sender_armed=0,
                 sender_boot=NULL,updated_at=?3
             WHERE id=?1 AND kind='checkpoint_branch' AND state='sending'
               AND json_extract(admissions,'$.phase')='release'
               AND sender_boot=?2 AND sender_armed=1 AND sender_process IS NULL",
                params![id, boot, now],
            )) == 1)
        })
    }

    pub fn record_task_checkpoint_release_process(
        &mut self,
        id: &str,
        boot: &str,
        process: &ProcessIdentity,
        now: i64,
    ) -> Result<bool> {
        self.record_checkpoint_process(id, boot, process, CheckpointEffect::Release, now)
    }

    /// Caller has closed this exact sender and verified the literal pin absent.
    pub fn settle_task_checkpoint_release(
        &mut self,
        id: &str,
        boot: &str,
        process: &ProcessIdentity,
        now: i64,
    ) -> Result<bool> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(step) = checkpoint_step_on(tx, id)? else { return Ok(false); };
            let TaskCheckpointPhase::Release { observed_tip } = &step.phase else { return Ok(false); };
            if crate::check_runs::local_scan_custody_open_on(tx, &step.input.scope)? {
                return Ok(false);
            }
            let phase = TaskCheckpointPhase::Released { observed_tip: observed_tip.clone() };
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET state='done',admissions=?4,outcome='checkpoint_published',
                     sender_boot=NULL,sender_process=NULL,sender_armed=0,updated_at=?5
                 WHERE id=?1 AND kind='checkpoint_branch' AND state='sending'
                   AND sender_boot=?2 AND sender_process=?3 AND sender_armed=1 AND admissions=?6",
                params![id,boot,encode_json(process)?,encode_json(&phase)?,now,encode_json(&step.phase)?],
            )) == 1)
        })
    }

    /// Stop a provably unsent checkpoint or finish a published checkpoint
    /// whose local pin cannot be removed safely. This transaction never
    /// drops the pin and cannot close an armed remote sender.
    pub fn retain_task_checkpoint(
        &mut self,
        expected: &TaskCheckpointStep,
        closed_local_sender: Option<&ProcessIdentity>,
        reason: TaskCheckpointDisposition,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        let custody_closed = if expected.sender_armed {
            closed_local_sender.is_some() && expected.sender_process.as_ref() == closed_local_sender
        } else {
            closed_local_sender.is_none() && expected.sender_process.is_none()
        };
        if !custody_closed {
            return Ok(Vec::new());
        }
        let (state, outcome, phase) = match &expected.phase {
            TaskCheckpointPhase::Pin if !expected.sender_started => (
                "cancelled",
                "checkpoint_unsent",
                TaskCheckpointPhase::Skipped { reason },
            ),
            TaskCheckpointPhase::Pin | TaskCheckpointPhase::Pinned => (
                "failed",
                "checkpoint_retained",
                TaskCheckpointPhase::Retained { reason },
            ),
            TaskCheckpointPhase::Send { .. } if !expected.sender_started => (
                "failed",
                "checkpoint_retained",
                TaskCheckpointPhase::Retained { reason },
            ),
            TaskCheckpointPhase::Release { observed_tip } => (
                "done",
                "checkpoint_published",
                TaskCheckpointPhase::PublishedRetained {
                    observed_tip: observed_tip.clone(),
                    reason,
                },
            ),
            _ => return Ok(Vec::new()),
        };
        self.task_write(|tx| {
            let id = &expected.input.scope.op_id;
            if checkpoint_step_on(tx, id)?.as_ref() != Some(expected)
                || crate::check_runs::local_scan_custody_open_on(tx, &expected.input.scope)?
            {
                return Ok(Vec::new());
            }
            let changed = db!(tx.execute(
                "UPDATE integration_steps SET state=?2,outcome=?3,admissions=?4,updated_at=?5,
                    sender_boot=NULL,sender_process=NULL,sender_armed=0
                 WHERE id=?1 AND kind='checkpoint_branch' AND state IN ('planned','sending','unknown')
                   AND admissions=?6 AND sender_boot IS ?7 AND sender_process IS ?8",
                params![id,state,outcome,encode_json(&phase)?,now,encode_json(&expected.phase)?,
                    expected.sender_boot,closed_local_sender.map(encode_json).transpose()?],
            ));
            if changed == 0 { return Ok(Vec::new()); }
            Ok(vec![insert_task_event(tx, now, "task.checkpoint_disposition", &expected.input.scope.task,
                json!({"step_id":id, "tip":expected.tip, "disposition":phase}))?])
        })
    }

    fn record_checkpoint_process(
        &mut self,
        id: &str,
        boot: &str,
        process: &ProcessIdentity,
        effect: CheckpointEffect,
        now: i64,
    ) -> Result<bool> {
        if process.pid == 0 || process.start_time == 0 || process.host_boot_id.is_empty() {
            return Err(Error::invalid_field(
                "process",
                "exact checkpoint sender identity",
            ));
        }
        self.task_write(|tx| {
            Ok(db!(tx.execute(
                "UPDATE integration_steps SET sender_process=?3,updated_at=?4
             WHERE id=?1 AND kind='checkpoint_branch' AND state='sending'
               AND json_extract(admissions,'$.phase')=?5 AND sender_boot=?2
               AND sender_armed=1 AND sender_process IS NULL",
                params![id, boot, encode_json(process)?, now, effect.name()],
            )) == 1)
        })
    }
}

enum CheckpointEffect {
    Pin,
    Send,
    Release,
}

impl CheckpointEffect {
    fn name(self) -> &'static str {
        match self {
            Self::Pin => "pin",
            Self::Send => "send",
            Self::Release => "release",
        }
    }
}

fn arm_checkpoint_effect(
    conn: &Connection,
    step: &TaskCheckpointStep,
    boot: &str,
    now: i64,
) -> Result<bool> {
    Ok(db!(conn.execute(
        "UPDATE integration_steps SET state='sending',sender_boot=?2,
            sender_armed=1,sender_started=1,updated_at=?3
         WHERE id=?1 AND kind='checkpoint_branch' AND state='planned' AND admissions=?4
           AND sender_boot IS NULL AND sender_armed=0 AND sender_started=0 AND sender_process IS NULL",
        params![step.input.scope.op_id,boot,now,encode_json(&step.phase)?],
    )) == 1)
}

fn checkpoint_repository_busy_on(conn: &Connection, repository: &str) -> Result<bool> {
    let active = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM integration_steps
         WHERE common_dir=?1 AND kind<>'cleanup' AND state IN ('planned','sending','unknown')
           AND NOT (kind='push_main' AND state='planned' AND outcome IS 'gate_wait'))",
        [repository],
        |row| row.get::<_, bool>(0),
    ));
    Ok(active || publication_ready_head_on(conn, repository, None)?.is_some())
}

fn checkpoint_scan_matches(step: &TaskCheckpointStep, key: &SecretScanKey) -> bool {
    key.base == step.input.workspace.comparison_base
        && key.tree == step.input.tree
        && key.tip == step.tip
}

/// Only a closed checkpoint with its exact publication receipt can prove
/// ownership of a later final publication's observed old ref.
pub(crate) fn checkpoint_owns_old_tip(
    conn: &Connection,
    owner: &CommandScope,
    current: &FrozenGitFetch,
    head: &str,
    observed: &str,
) -> Result<bool> {
    let id: Option<String> = db!(conn.query_row(
        "SELECT id FROM integration_steps
         WHERE task_id=?1 AND gen=?2 AND kind='checkpoint_branch'
           AND state='done' AND outcome='checkpoint_published' AND new_oid=?3 AND observed_oid=new_oid
           AND sender_armed=0 AND sender_boot IS NULL AND sender_process IS NULL
           AND common_dir=?4 AND json_extract(input,'$.scope.attempt_id')=?5
           AND json_extract(input,'$.workspace.head_ref')=?6 AND json_extract(transport,'$.repository')=?7
           AND json_extract(transport,'$.endpoint')=?8
           AND json_extract(admissions,'$.phase') IN ('released','published_retained')
           AND json_extract(admissions,'$.observed_tip')=new_oid
         ORDER BY updated_at DESC,id DESC LIMIT 1",
        params![owner.task,owner.r#gen,observed,current.common_dir,owner.attempt_id,head,current.repository,current.endpoint],
        |row| row.get(0),
    ).optional());
    let Some(id) = id else {
        return Ok(false);
    };
    let Some(saved) = checkpoint_step_on(conn, &id)? else {
        return Ok(false);
    };
    if saved.input.scope.task != owner.task
        || saved.input.scope.r#gen != owner.r#gen
        || saved.input.scope.attempt_id != owner.attempt_id
        || saved.transport.common_dir != current.common_dir
        || saved.transport.canonical_checkout != current.canonical_checkout
        || saved.transport.repository != current.repository
        || saved.transport.endpoint != current.endpoint
        || saved.input.workspace.head_ref != head
        || saved.tip != observed
        || !matches!(&saved.phase, TaskCheckpointPhase::Released { observed_tip }
            | TaskCheckpointPhase::PublishedRetained { observed_tip, .. } if observed_tip == observed)
    {
        return Ok(false);
    }
    match verify_publication_target(conn, &current.repository, &saved.transport) {
        Ok(_) => Ok(true),
        Err(error) if matches!(error.code, ErrorCode::StaleSubject | ErrorCode::Unsupported) => {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

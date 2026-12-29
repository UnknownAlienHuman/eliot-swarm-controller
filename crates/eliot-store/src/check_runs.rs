//! Durable Task check intents and their fenced settlement.

use super::definitions::workflow_at_revision;
use super::task_attempts::{
    REMOTE_IMPORT_WORK, TaskIntegrationRework, TaskRemoteImportBinding, enter_task_analysis_tx,
    load_remote_runtime_on, load_task_execution_state_on, persist_task_execution_transition_tx,
    persist_task_result_transition_tx, task_check_continuation_on, task_integration_rework_on,
};
use super::tasks::{
    PENDING_TASK_DONE, SUPERSEDED_CHECK_WRITER, TASK_DONE_DISPATCHABLE, TASK_DONE_DUE,
    bind_task_secret_scan_tx, record_report_gate_tx, record_task_queue_ticket_tx,
    replace_task_check_result_tx, settle_task_submission_tx, task_summary,
};
use super::*;
use eliot_core::api::{
    CheckEvidence, ProjectPolicyCheck, SecretScanKey, TaskKind, TaskReportScope, TaskResult,
    TaskStatus, WorkflowDefinition,
};
use eliot_core::{
    AttemptStatus, CommandScope, TaskCheckTransition, TaskExecutionEvent, TaskFactRequest,
    TaskResultTransition, WorkspacePreparationInput, reduce_task_execution,
};
use std::num::NonZeroU64;

mod scan_scope;
pub(crate) use scan_scope::local_secret_scan_hold_on;
use scan_scope::{first_scan_id, scan_scope_is_ready, scan_scope_is_ready_on};

pub(super) const MISSING_REPORT_DETAIL: &str = "Swarm found no report content in this submission. Submit the complete report that addresses the Task criteria in task.done text. Include the findings themselves so Swarm can retain them as the report artifact.";

const READY_CHECK: &str = "
    FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
    WHERE t.status='checking' AND a.status IN ('parked','stopped')
      AND json_extract(t.result,'$.scope.rev')=t.rev
      AND json_extract(t.result,'$.scope.gen')=t.gen
      AND json_extract(t.result,'$.scope.attempt_id')=a.attempt_id";

const LOCAL_SCAN_RETRY: &str = "
    FROM check_runs r JOIN tasks t ON t.id=r.task_id
    JOIN task_admissions a ON a.id=substr(r.id,length('secret-scan-retry-')+1) AND a.task_id=t.id
    WHERE r.check_id='secret_scan' AND r.id GLOB 'secret-scan-retry-*'
      AND t.status='held' AND t.held_reason=r.reason AND t.rev=r.rev AND t.gen=r.gen
      AND t.current_attempt_id=r.attempt_id AND t.pending_edit_id IS NULL
      AND json_type(t.pending)='array' AND json_array_length(t.pending)=0
      AND a.principal='owner' AND a.control_seq>0 AND a.control_record IS NULL
      AND length(a.control_hash)=64 AND a.control_hash NOT GLOB '*[^0-9a-f]*'
      AND ((a.method='task.resume' AND r.reason='blocked:secret_scan')
           OR (a.method='task.infra_fixed' AND r.reason='infra:secret_scan'))
      AND NOT EXISTS (
          SELECT 1 FROM task_admissions later WHERE later.task_id=t.id AND later.control_seq>a.control_seq
            AND later.method IN ('task.stop','task.cancel','task.edit')
      )";

const STALE_CHECK: &str = "
    FROM check_runs r JOIN tasks t ON t.id=r.task_id
    WHERE r.status IN ('queued','running') AND
       (t.rev<>r.rev OR t.gen<>r.gen OR t.status='cancelled'
        OR (r.ci_receipt IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM integration_steps s
            WHERE s.id=json_extract(r.ci_receipt,'$.subject.step_id') AND s.task_id=r.task_id
              AND s.kind='push_main' AND s.state='planned'
        ))
        OR (r.ci_receipt IS NULL AND (
        (t.status='held' AND t.held_reason='blocked:owner_stop' AND t.prev_status='checking'
         AND EXISTS(SELECT 1 FROM json_each(t.result,'$.check_run_ids') ids WHERE ids.value=r.id))
        OR
        (t.current_attempt_id IS NOT r.attempt_id AND NOT EXISTS (
            SELECT 1 FROM integration_steps s
            WHERE s.task_id=r.task_id AND s.rev=r.rev AND s.gen=r.gen
              AND s.kind='merge_test' AND s.state IN ('planned','sending','unknown')
              AND json_type(s.admissions,'$.check_runs')='array'
              AND EXISTS (
                  SELECT 1 FROM json_each(s.admissions,'$.check_runs') ids
                  WHERE ids.value=r.id
              )
        ))
        OR (r.id NOT GLOB 'secret-scan-*' AND NOT EXISTS (
            SELECT 1 FROM json_each(t.result,'$.check_run_ids') ids WHERE ids.value=r.id
        ) AND NOT EXISTS (
            SELECT 1 FROM integration_steps s
            WHERE s.task_id=r.task_id AND s.rev=r.rev AND s.gen=r.gen
              AND s.kind='merge_test' AND s.state IN ('planned','sending','unknown')
              AND json_type(s.admissions,'$.check_runs')='array'
              AND EXISTS (
                  SELECT 1 FROM json_each(s.admissions,'$.check_runs') ids
                  WHERE ids.value=r.id
              )
        )))))";

const LOCAL_SCAN_WRITER: &str = "FROM check_runs r WHERE r.check_id='secret_scan'
    AND (r.id GLOB 'secret-scan-retry-*' OR r.id GLOB 'secret-scan-first-*')
    AND r.status IN ('running','superseded')
    AND r.local_receipt IS NOT NULL";

pub struct TaskDoneSubmission {
    pub scope: CommandScope,
    pub seq: i64,
    pub request: TaskFactRequest,
}

pub enum TaskDoneObservation {
    Change {
        base: String,
        tree: String,
        commit: String,
        detector_fingerprint: String,
        verification_rejection: Option<String>,
    },
    MissingChange(String),
    MissingReport,
    Report,
    Rejected {
        code: ErrorCode,
        detail: String,
    },
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub struct TaskCheckRun {
    pub id: String,
    pub check_id: String,
    pub subject_key: String,
    pub command: ProjectPolicyCheck,
    pub running: bool,
    pub local_receipt: Option<Box<TaskCheckReceipt>>,
    pub output_limit: u64,
    pub shared_cargo: bool,
    pub evidence: Option<CheckEvidence>,
    last: bool,
}

/// The input and readback of one local CheckRun, bound before a writer is armed.
#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub struct TaskCheckReceipt {
    pub job_id: String,
    pub boot_id: String,
    pub deadline_at: i64,
    #[serde(default)]
    pub cargo_cache_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_series: Option<TaskCheckFailureSeries>,
    #[serde(default)]
    pub cleanup_pending: bool,
    #[serde(default)]
    pub armed: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub detached_worker: bool,
    #[serde(default)]
    pub process: Option<ProcessIdentity>,
    #[serde(default)]
    pub completed: Option<TaskCheckOutcome>,
}

/// Compare failure inputs separately from the Candidate. Neither grants a pass.
#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub struct TaskCheckFailureSeries {
    key: String,
    submission_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    candidate: Option<String>,
}

pub enum TaskCheckStep {
    Run(TaskCheckRun),
    Empty,
    Rejected(String),
    Missing(String),
}

#[derive(Clone, PartialEq, Eq)]
pub struct LocalSecretScanRetry {
    pub id: String,
    pub result: TaskResult,
    pub input: WorkspacePreparationInput,
    reason: String,
}

pub enum ScanLaunch {
    First { id: String, scope: CommandScope },
    Retry(Box<LocalSecretScanRetry>),
}

impl ScanLaunch {
    fn id(&self) -> &str {
        match self {
            Self::First { id, .. } => id,
            Self::Retry(retry) => &retry.id,
        }
    }
}

/// Identity-only view of an interrupted local scanner. Its exit proves
/// nothing about the scan result, so recovery can only record Unavailable.
#[derive(Clone)]
pub struct LocalScanWriter {
    pub id: String,
    pub task: String,
    pub subject_key: String,
    pub receipt: TaskCheckReceipt,
    pub restored_unknown: bool,
}

pub struct TaskCheckWork {
    pub result: TaskResult,
    pub step: TaskCheckStep,
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub enum TaskCheckOutcome {
    Passed {
        output_digest: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cargo_tests_passed: Option<NonZeroU64>,
    },
    Failed {
        exit_code: i32,
        findings: String,
        output_digest: Option<String>,
    },
    Rejected(String),
    Error(String),
}

const CHECK_INTERRUPTED: &str =
    "The check process family stopped without a complete result receipt.";

impl TaskCheckOutcome {
    pub fn interrupted_without_receipt() -> Self {
        Self::Error(CHECK_INTERRUPTED.to_owned())
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum SecretScanOutcome {
    Passed,
    Finding(String),
    Unavailable,
}

impl SecretScanOutcome {
    fn finding(&self) -> Option<&str> {
        match self {
            Self::Finding(detail) => Some(detail),
            _ => None,
        }
    }
}

pub enum SecretScanWork {
    Settled(SecretScanOutcome),
    Run(String),
    Interrupted(String),
}

impl super::tasks::TaskControlReader<'_> {
    fn has_local_check_receipts(&self) -> Result<bool> {
        // Pre-upgrade rollback snapshots are read without migrations. Before
        // this column existed, the image could not retain a scanner receipt.
        Ok(db!(self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('check_runs') WHERE name='local_receipt')",
            [],
            |row| row.get::<_, bool>(0),
        )))
    }

    pub fn pending_detached_check_task(&self) -> Result<Option<String>> {
        if !self.has_local_check_receipts()? {
            return Ok(None);
        }
        self.0
            .query_row(
                "SELECT task_id FROM check_runs WHERE status IN ('running','superseded')
               AND json_extract(local_receipt,'$.detached_worker')=1
               AND json_extract(local_receipt,'$.armed')=1
               AND json_extract(local_receipt,'$.completed') IS NULL
             LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }
}

impl Store {
    /// Admit a verified provider commit as the current Attempt's Candidate.
    /// The provider terminal receipt and the already-passed scan are both
    /// rechecked before the result and required checks enter the ordinary lane.
    #[allow(
        clippy::too_many_arguments,
        reason = "Candidate admission verifies the observed base, tree and commit against the scan receipt."
    )]
    pub fn record_remote_task_result(
        &mut self,
        binding: &TaskRemoteImportBinding,
        base: &str,
        tree: &str,
        commit: &str,
        detector_fingerprint: &str,
        verification_rejection: Option<&str>,
        scan_key: &SecretScanKey,
        now: i64,
    ) -> Result<Change<bool>> {
        let scope = &binding.runtime.scope;
        let runtime = &binding.runtime;
        let (Some(task_id), Some(session_id), Some(terminal_id)) = (
            runtime.task_id.as_deref(),
            runtime.session_id.as_deref(),
            runtime.terminal_id.as_deref(),
        ) else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Cloud Candidate provider receipt is incomplete",
            ));
        };
        let vendor = runtime.vendor.as_str();
        let repository_id = runtime.repository_id;
        let branch = binding.branch.as_str();
        let oid = binding.oid.as_str();
        scope.validate()?;
        if !core::api::is_git_oid(oid)
            || oid != commit
            || !core::api::is_git_oid(base)
            || !core::api::is_git_oid(tree)
            || scan_key.base != base
            || scan_key.tree != tree
            || scan_key.tip != commit
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Cloud Candidate is not bound to its pinned commit and scan",
            ));
        }
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some(provider_binding) = load_remote_runtime_on(tx, scope)? else {
                return Ok(Change { value: false, events: Vec::new() });
            };
            if provider_binding.vendor != vendor
                || provider_binding.repository_id != repository_id
                || provider_binding.task_id.as_deref() != Some(task_id)
                || provider_binding.session_id.as_deref() != Some(session_id)
                || provider_binding.terminal_id.as_deref() != Some(terminal_id)
                || provider_binding.result_branch.as_deref() != Some(branch)
                || provider_binding.result_oid.as_deref() != Some(oid)
                || provider_binding.state_class != crate::RemoteProviderStateClass::TerminalOk
                || provider_binding.orphan
            {
                return Ok(Change { value: false, events: Vec::new() });
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if !scope_is_current(&state, scope) || !state.accepts_remote_result() {
                return Ok(Change { value: false, events: Vec::new() });
            }
            let receipt = clean_secret_scan_receipt_on(tx, scan_key)?;
            if receipt.is_none() {
                return Err(Error::new(ErrorCode::NotAllowed, "Cloud Candidate requires a passed secret scan receipt"));
            }
            let task = task_summary(tx, &scope.task)?;
            if task.kind != TaskKind::Change {
                return Err(Error::new(ErrorCode::SourceIntegrity, "Cloud result is not a change Task"));
            }
            let verification_rejection = if let Some(rework) = task_integration_rework_on(tx, scope)?
                && (base != rework.required_base || commit == rework.rejected_commit)
            {
                Some("Cloud Candidate does not satisfy the rejected integration base")
            } else {
                verification_rejection
            };
            let workflow_rev = db!(tx.query_row(
                "SELECT COALESCE(workflow_rev,creation_workflow_rev) FROM tasks WHERE id=?1",
                [&scope.task], |row| row.get::<_, i64>(0),
            ));
            let subject = json!({
                "task":scope.task,"rev":scope.rev,"gen":scope.r#gen,"attempt_id":scope.attempt_id,
                "kind":"change","base":base,"tree":tree,"commit":commit,
                "workflow_rev":workflow_rev,
            });
            let required = if let Some(finding) = verification_rejection {
                Err(Error::new(ErrorCode::SourceIntegrity, finding))
            } else {
                initial_checks(tx, &scope.task, workflow_rev, task.review, None)
            };
            let checks = match required {
                Ok(checks) => checks,
                Err(error) if matches!(error.code, ErrorCode::Unsupported | ErrorCode::SourceIntegrity) => {
                    let result_transition = reduce_task_execution(&state, &TaskExecutionEvent::RemoteResultSubmitted { scope: scope.clone() })?;
                    let repeated = repeated_result_issue(tx, scope, "task.remote_result_rejected", &error.message)?;
                    let outcome = if repeated { TaskCheckTransition::RepeatedRed } else { TaskCheckTransition::Red };
                    let check_transition = reduce_task_execution(&result_transition.state, &TaskExecutionEvent::ChecksSettled {
                        scope: scope.clone(), outcome, continuation: None,
                    })?;
                    let mut events = persist_task_result_transition_tx(tx, &result_transition, now)?;
                    let event = insert_task_event(tx, now, "task.remote_result_rejected", &scope.task, json!({
                        "scope":scope,"provider":vendor,"repository_id":repository_id,"task_id":task_id,
                        "session_id":session_id,"terminal_id":terminal_id,"branch":branch,"oid":oid,
                        "base":base,"tree":tree,"detail":error.message,
                    }))?;
                    events.extend(persist_task_result_transition_tx(tx, &check_transition, now)?);
                    if repeated {
                        events.extend(enter_task_analysis_tx(tx, scope, &event, now)?);
                    }
                    events.push(event);
                    events.sort_unstable_by_key(|event| event.seq);
                    return Ok(Change { value: false, events });
                }
                Err(error) => return Err(error),
            };
            let mut check_run_ids = Vec::with_capacity(checks.len());
            for (check_id, command) in checks {
                check_run_ids.push(insert_check_run(tx, scope, &subject, &check_id, &command, detector_fingerprint)?);
            }
            let result = TaskResult::Change {
                scope: scope.clone(), base: base.to_owned(), tree: tree.to_owned(), commit: commit.to_owned(),
                workflow_rev, check_run_ids: Some(check_run_ids), check_run_id: None, secret_scan: Some(Box::new(scan_key.clone())),
            };
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::RemoteResultSubmitted { scope: scope.clone() })?;
            if transition.state.status != TaskStatus::Checking {
                return Err(Error::new(ErrorCode::SourceIntegrity, "Remote Candidate did not enter ordinary checking"));
            }
            replace_task_check_result_tx(tx, &scope.task, &result)?;
            let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
            events.push(insert_task_event(tx, now, "task.result_change", &scope.task, json!({
                "scope":scope,"source":vendor,"vendor":vendor,"repository_id":repository_id,
                "provider_task_id":task_id,"provider_session_id":session_id,"terminal_id":terminal_id,
                "branch":branch,"base":base,"tree":tree,"oid":oid,
            }))?);
            events.sort_unstable_by_key(|event| event.seq);
            Ok(Change { value: true, events })
        })
    }

    /// Resolve the same required check set used by Task result admission.
    pub fn required_task_checks_for_workflow(
        &self,
        revision: i64,
    ) -> Result<Vec<(String, ProjectPolicyCheck)>> {
        self.ensure_committed_reads()?;
        required_task_checks(&self.connection, revision)
    }

    pub fn task_result_work_keys(&self, now: i64) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let remote_import_work = format!("{REMOTE_IMPORT_WORK} AND rr.next_poll_at_ms<=?1");
        let sql = format!(
            "SELECT t.id {READY_CHECK}
             UNION SELECT t.id {STALE_CHECK}
             UNION SELECT r.task_id {SUPERSEDED_CHECK_WRITER}
             UNION SELECT r.task_id {LOCAL_SCAN_WRITER}
             UNION SELECT t.id {remote_import_work}
             UNION SELECT r.task_id {LOCAL_SCAN_RETRY} AND r.status='queued'"
        );
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let rows = db!(statement.query_map([now], |row| row.get(0)));
        let mut keys = rows
            .collect::<rusqlite::Result<Vec<String>>>()
            .map_err(sql_error!())?;
        keys.sort();
        keys.dedup();
        Ok(keys)
    }

    pub fn has_task_result_work(&self, task: &str, now: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        let remote_import_work = format!("{REMOTE_IMPORT_WORK} AND rr.next_poll_at_ms<=?2");
        let sql = format!(
            "SELECT EXISTS(SELECT 1 {PENDING_TASK_DONE} {TASK_DONE_DISPATCHABLE} AND t.id=?1 AND {TASK_DONE_DUE}<=?2
             UNION ALL SELECT 1 {READY_CHECK} AND t.id=?1
             UNION ALL SELECT 1 {STALE_CHECK} AND t.id=?1
             UNION ALL SELECT 1 {SUPERSEDED_CHECK_WRITER} AND r.task_id=?1
             UNION ALL SELECT 1 {LOCAL_SCAN_WRITER} AND r.task_id=?1
             UNION ALL SELECT 1 {remote_import_work} AND t.id=?1)"
        );
        let pending: bool = db!(self
            .connection
            .query_row(&sql, params![task, now], |row| row.get(0)));
        Ok(pending || read_local_secret_scan_retry_on(&self.connection, task)?.is_some())
    }

    /// Identify the persisted operation and phase that would be selected by
    /// the Result dispatcher. The discriminator changes when that dispatch
    /// advances to another phase or check, allowing callers to detect a
    /// dispatch that left the same durable state in place.
    pub fn task_result_dispatch(&self, task: &str, now: i64) -> Result<Option<(String, String)>> {
        self.ensure_committed_reads()?;
        let remote = format!("{REMOTE_IMPORT_WORK} AND rr.next_poll_at_ms<=?2");
        let sql = format!(
            "SELECT op_id,phase FROM (
               SELECT r.id AS op_id,'stale_check:'||r.check_id||':'||r.status AS phase,0 AS priority,r.started_at AS sort
                 {STALE_CHECK} AND t.id=?1
               UNION ALL SELECT r.id,'local_scan_writer',1,r.started_at {LOCAL_SCAN_WRITER} AND r.task_id=?1
               UNION ALL SELECT rr.op_id,'remote_import:'||rr.state_class,2,rr.next_poll_at_ms {remote} AND t.id=?1
               UNION ALL SELECT r.id,'superseded_check_writer:'||r.check_id,3,r.started_at {SUPERSEDED_CHECK_WRITER} AND r.task_id=?1
               UNION ALL SELECT json_extract(e.data,'$.scope.op_id'),'done_submission:'||e.seq,4,-e.seq
                 {PENDING_TASK_DONE} {TASK_DONE_DISPATCHABLE} AND t.id=?1 AND {TASK_DONE_DUE}<=?2
               UNION ALL SELECT json_extract(t.result,'$.scope.op_id'),'ready_check',5,0 {READY_CHECK} AND t.id=?1
             ) ORDER BY priority,sort,op_id LIMIT 1"
        );
        let candidate: Option<(String, String)> = db!(self
            .connection
            .query_row(&sql, params![task, now], |row| Ok((
                row.get(0)?,
                row.get(1)?
            )))
            .optional());
        if let Some((op_id, phase)) = candidate {
            if phase == "ready_check"
                && let Some(work) = read_check_work(&self.connection, task)?
            {
                let phase = match work.step {
                    TaskCheckStep::Run(run) => {
                        return Ok(Some((
                            run.id,
                            format!(
                                "check:{}:{}",
                                run.check_id,
                                if run.running { "running" } else { "queued" }
                            ),
                        )));
                    }
                    TaskCheckStep::Empty => "empty",
                    TaskCheckStep::Rejected(_) => "rejected",
                    TaskCheckStep::Missing(_) => "missing",
                };
                return Ok(Some((op_id, phase.to_owned())));
            }
            return Ok(Some((op_id, phase)));
        }
        Ok(read_local_secret_scan_retry_on(&self.connection, task)?
            .map(|retry| (retry.id, "local_scan_retry".to_owned())))
    }

    /// A queued or unarmed scanner in the restored SQLite image may have started
    /// after the backup cut. It needs the same quarantine as a replayed
    /// Owner admission, not another scanner launch.
    pub fn quarantine_restored_local_scans(&mut self) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE check_runs SET status='running',reason='restore_custody_unknown'
                 WHERE check_id='secret_scan' AND (id GLOB 'secret-scan-retry-*' OR id GLOB 'secret-scan-first-*')
                   AND (status='queued' OR (status='running' AND local_receipt IS NOT NULL
                        AND json_extract(local_receipt,'$.armed')=0))",
                [],
            ));
            Ok(())
        })
    }

    pub fn local_secret_scan_retry(&self, task: &str) -> Result<Option<LocalSecretScanRetry>> {
        self.ensure_task_control_durable()?;
        read_local_secret_scan_retry_on(&self.connection, task)
    }

    pub fn begin_local_secret_scan_retry(
        &mut self,
        retry: &LocalSecretScanRetry,
        key: &SecretScanKey,
        receipt: &TaskCheckReceipt,
        now: i64,
    ) -> Result<bool> {
        self.ensure_task_control_durable()?;
        let (scope, base, tree, commit) = local_retry_range(retry)?;
        if (&key.base, &key.tree, &key.tip) != (base, tree, commit) {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "The retry scan key is outside its frozen result",
            ));
        }
        self.task_write(|tx| {
            let Some(current) = read_local_secret_scan_retry_on(tx, &scope.task)? else {
                return Ok(false);
            };
            if current != *retry {
                return Ok(false);
            }
            let subject = secret_scan_subject_key(key)?;
            let changed = db!(tx.execute(
                "UPDATE check_runs SET status='running',started_at=?2,subject_key=?3,command=?4,local_receipt=?5,
                 attempt_n=(SELECT COALESCE(MAX(old.attempt_n),0)+1 FROM check_runs old WHERE
                     old.task_id=check_runs.task_id AND old.rev=check_runs.rev AND old.gen=check_runs.gen
                     AND old.subject_key=?3 AND old.check_id='secret_scan' AND old.id<>?1)
                 WHERE id=?1 AND status='queued' AND check_id='secret_scan'",
                params![retry.id,now,subject,encode_json(key)?,encode_json(receipt)?],
            ));
            Ok(changed == 1)
        })
    }

    pub fn local_scan_retry_is_current(
        &self,
        retry: &LocalSecretScanRetry,
        key: &SecretScanKey,
    ) -> Result<bool> {
        // This is a revocation probe, not dispatch. An unrelated Owner
        // record awaiting its journal ACK cannot revoke this exact scan.
        self.ensure_committed_reads()?;
        local_scan_retry_is_current_on(&self.connection, retry, key)
    }

    pub fn arm_local_secret_scan(
        &mut self,
        launch: &ScanLaunch,
        key: &SecretScanKey,
        publication: Option<&TaskCheckReceipt>,
    ) -> Result<()> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            require_scan_authority(tx, launch, key, publication.is_some())?;
            write_check_receipt_tx(tx, launch.id(), &secret_scan_subject_key(key)?, |receipt| {
                if let Some(next) = publication {
                    // Only the live runner can advance after the range process drained.
                    if !receipt.armed
                        || receipt.process.is_none()
                        || !matches!(launch, ScanLaunch::First {id, scope} if *id == first_scan_id(scope,receipt))
                    {
                        return Err(Error::new(
                            ErrorCode::CustodyUnproven,
                            "Missing original range scanner",
                        ));
                    }
                    *receipt = next.clone();
                }
                arm_check_receipt(receipt)
            })
        })
    }

    pub fn record_local_secret_scan_process(
        &mut self,
        launch: &ScanLaunch,
        key: &SecretScanKey,
        process: &ProcessIdentity,
    ) -> Result<()> {
        #[cfg(windows)]
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            #[cfg(windows)]
            require_scan_authority(tx, launch, key, false)?;
            write_check_receipt_tx(tx, launch.id(), &secret_scan_subject_key(key)?, |receipt| {
                record_check_process(receipt, process)
            })
        })
    }

    pub fn retained_local_scan_writer(&self, task: &str) -> Result<Option<LocalScanWriter>> {
        self.ensure_task_control_durable()?;
        let row: Option<(String, String, String, bool)> = db!(self
            .connection
            .query_row(
                &format!(
                    "SELECT r.id,r.subject_key,r.local_receipt,
                       COALESCE(r.reason='restore_custody_unknown',0) {LOCAL_SCAN_WRITER}
                       AND r.task_id=?1 ORDER BY r.started_at,r.id LIMIT 1"
                ),
                [task],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional());
        row.map(|(id, subject_key, receipt, restored_unknown)| {
            Ok(LocalScanWriter {
                id,
                task: task.to_owned(),
                subject_key,
                receipt: decode(&receipt)?,
                restored_unknown,
            })
        })
        .transpose()
    }

    /// Only after exact process custody is closed. No recovery here ever
    /// interprets a process exit as a successful scan or replays a launch.
    pub fn settle_interrupted_local_scan(
        &mut self,
        writer: &LocalScanWriter,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            match db!(tx.execute(
                "UPDATE check_runs SET status=CASE WHEN status='running' THEN 'error' ELSE status END,
                 reason=CASE WHEN status='running' THEN 'scanner_exit_without_result' ELSE NULL END,
                 local_receipt=NULL,finished_at=COALESCE(finished_at,?5)
                 WHERE id=?1 AND task_id=?2 AND subject_key=?3 AND local_receipt=?4
                   AND check_id='secret_scan' AND status IN ('running','superseded')",
                params![writer.id,writer.task,writer.subject_key,encode_json(&writer.receipt)?,now],
            )) {
                0 => return Ok(Vec::new()),
                _ => sync_check_custody_wait_tx(tx, &writer.id, false, now)?,
            }
            if writer.id.starts_with("secret-scan-first-") {
                if let Some(TaskResult::Change { scope, base, tree, commit, .. }) = super::tasks::task_result_on(tx, &writer.task)?
                    && writer.id == first_scan_id(&scope, &writer.receipt)
                    && db!(tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM check_runs r JOIN tasks t ON t.id=r.task_id
                         WHERE r.id=?1 AND r.status='error' AND t.status='checking'
                           AND r.rev=t.rev AND r.gen=t.gen AND r.attempt_id=t.current_attempt_id
                           AND json_extract(r.command,'$.base')=?2 AND json_extract(r.command,'$.tree')=?3
                           AND json_extract(r.command,'$.tip')=?4)",
                        params![writer.id,base,tree,commit], |row| row.get::<_,bool>(0)
                    ))
                {
                    return Self::hold_task_secret_scan_tx(tx, &scope, SecretScanOutcome::Unavailable, now);
                }
                return Ok(Vec::new());
            }
            Ok(vec![insert_task_event(tx,now,"task.secret_scan_retry_interrupted",&writer.task,
                json!({"task_id":writer.task,"check_run_id":writer.id}))?])
        })
    }

    pub fn settle_local_secret_scan_retry(
        &mut self,
        retry: &LocalSecretScanRetry,
        key: Option<&SecretScanKey>,
        outcome: SecretScanOutcome,
        diagnostic: Option<(&str, &str)>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        let (scope, base, tree, commit) = local_retry_range(retry)?;
        let malformed = match key {
            Some(key) => (&key.base, &key.tree, &key.tip) != (base, tree, commit),
            None => outcome != SecretScanOutcome::Unavailable || diagnostic.is_none(),
        };
        if malformed || (outcome != SecretScanOutcome::Unavailable && diagnostic.is_some()) {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "The retry receipt is outside its frozen result",
            ));
        }
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let qualified = local_scan_retry_authorized_on(tx, &state, retry, scope)?;
            let (expected_status, command) = match key {
                Some(key) => ("running", encode_json(key)?),
                None => ("queued", encode_json(&retry.result)?),
            };
            let (status, exit, reason) = match (qualified, &outcome, diagnostic) {
                (false, _, _) => ("superseded", None, None),
                (_, SecretScanOutcome::Passed, _) => ("passed", Some(0), None),
                (_, SecretScanOutcome::Finding(..), _) => {
                    ("failed", Some(42), Some("secret_found".to_owned()))
                }
                (_, SecretScanOutcome::Unavailable, detail) => (
                    "error",
                    None,
                    Some(detail.map_or_else(
                        || "scanner_unavailable".to_owned(),
                        |(code, reason)| format!("{code}: {reason}"),
                    )),
                ),
            };
            let changed = db!(tx.execute(
                "UPDATE check_runs SET status=?8,exit_code=?9,reason=?10,finished_at=?11,local_receipt=NULL,findings=?12
                 WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5 AND status=?6
                   AND command=?7 AND check_id='secret_scan'",
                params![
                    retry.id,
                    scope.task,
                    scope.rev,
                    scope.r#gen,
                    scope.attempt_id,
                    expected_status,
                    command,
                    status,
                    exit,
                    reason,
                    now,
                    outcome.finding()
                ],
            ));
            if changed != 1 {
                if key.is_some() {
                    settle_superseded_scanner_exit_tx(tx, scope, &retry.id, &command, now)?;
                }
                return Ok(Vec::new());
            }
            if !qualified {
                return Ok(Vec::new());
            }
            let mut events = Vec::new();
            if let Some(key) = key.filter(|_| outcome == SecretScanOutcome::Passed) {
                let operation = retry.id.strip_prefix("secret-scan-retry-").ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "The retry has no Owner operation",
                    )
                })?;
                retry_task_checks_tx(tx, &scope.task, operation, now)?;
                let transition = reduce_task_execution(
                    &state,
                    &TaskExecutionEvent::SecretScanRecovered {
                        scope: scope.clone(),
                    },
                )?;
                events = persist_task_result_transition_tx(tx, &transition, now)?;
                bind_task_secret_scan_tx(tx, scope, key)?;
            }
            events.push(insert_task_event(
                tx,
                now,
                "task.secret_scan_retry_settled",
                &scope.task,
                json!({"scope":scope,"check_run_id":retry.id,"status":status,"error":reason}),
            )?);
            Ok(events)
        })
    }

    /// Return an authorized, immutable provider result awaiting Candidate
    /// admission for this task. Existing Candidates are excluded so ordinary
    /// checks and review retain priority after import.
    pub fn pending_remote_task_import(
        &self,
        task: &str,
        now: i64,
    ) -> Result<Option<TaskRemoteImportBinding>> {
        let Some(runtime) = self.next_task_remote_import(task, now)? else {
            return Ok(None);
        };
        let scope = &runtime.scope;
        let (Some(task_id), Some(session_id), Some(terminal_id), Some(branch), Some(oid)) = (
            runtime.task_id.as_deref(),
            runtime.session_id.as_deref(),
            runtime.terminal_id.as_deref(),
            runtime.result_branch.as_deref(),
            runtime.result_oid.as_deref(),
        ) else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Pending Remote result receipt is incomplete",
            ));
        };
        let binding = self.authorize_task_remote_import(
            scope,
            &runtime.vendor,
            runtime.repository_id,
            task_id,
            session_id,
            terminal_id,
            branch,
            oid,
        )?;
        Ok(Some(binding))
    }

    pub fn superseded_check_writer(&self, task: &str) -> Result<Option<TaskCheckRun>> {
        self.ensure_committed_reads()?;
        let row = db!(self
            .connection
            .query_row(
                &format!(
                    "SELECT r.id,r.check_id,r.subject_key,r.command,r.local_receipt
             {SUPERSEDED_CHECK_WRITER} AND r.task_id=?1 ORDER BY r.started_at,r.id LIMIT 1"
                ),
                [task],
                |row| Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?
                )),
            )
            .optional());
        row.map(|(id, check_id, subject_key, command, receipt)| {
            Ok(TaskCheckRun {
                id,
                check_id,
                subject_key,
                command: decode(&command)?,
                local_receipt: Some(Box::new(decode(&receipt)?)),
                running: true,
                output_limit: 0,
                shared_cargo: false,
                evidence: None,
                last: false,
            })
        })
        .transpose()
    }

    pub fn next_task_done_submission(
        &self,
        task: &str,
        now: i64,
    ) -> Result<Option<TaskDoneSubmission>> {
        self.ensure_committed_reads()?;
        read_submission(&self.connection, task, now)
    }

    /// Read the Workspace for an already frozen result using its check base.
    pub fn task_result_workspace(&self, scope: &CommandScope) -> Result<WorkspacePreparationInput> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, &scope.task)?;
        if !scope_is_current(&state, scope) {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task result scope is no longer current",
            ));
        }
        task_scope_workspace_on(&self.connection, scope)
    }

    /// Use the main OID from a rejected merge test when observing a fresh submission.
    pub fn task_submission_workspace(
        &self,
        scope: &CommandScope,
    ) -> Result<(WorkspacePreparationInput, Option<TaskIntegrationRework>)> {
        let mut input = self.task_result_workspace(scope)?;
        let rework = task_integration_rework_on(&self.connection, scope)?;
        if let Some(rework) = &rework {
            input.base_oid.clone_from(&rework.required_base);
        }
        Ok((input, rework))
    }

    pub fn record_task_done_observation(
        &mut self,
        submission: &TaskDoneSubmission,
        observation: TaskDoneObservation,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let scope = &submission.scope;
            let Some(current) = read_submission(tx, &scope.task, now)? else {
                return Ok(Vec::new());
            };
            if current.scope != *scope || current.seq != submission.seq || current.request != submission.request {
                return Ok(Vec::new());
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let task = task_summary(tx, &scope.task)?;
            let mut result = None;
            let mut rejected = false;
            let mut failure_code = None;
            let (disposition, event_kind, detail) = match observation {
                TaskDoneObservation::Change { base, tree, commit, detector_fingerprint, verification_rejection } if task.kind == TaskKind::Change => {
                    if let Some(rework) = task_integration_rework_on(tx, scope)?
                        && (base != rework.required_base || commit == rework.rejected_commit)
                    {
                        return Err(Error::new(ErrorCode::SourceIntegrity,
                            "Task result does not match the rejected merge test's continuation"));
                    }
                    let explanation = if submission.request.no_change && verification_rejection.is_none() {
                        if base != commit {
                            return Err(Error::new(ErrorCode::SourceIntegrity, "No-change observation differs from the frozen base"));
                        }
                        Some(submission.request.text.as_ref().filter(|text| !text.trim().is_empty())
                            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "No-change submission has no explanation"))?)
                    } else {
                        None
                    };
                    let payload_digest = explanation.map(|text| core::task_revision_digest(text.as_bytes()));
                    let (kind, transition, event_kind) = if explanation.is_some() {
                        ("no_change", TaskResultTransition::NoChange, "task.result_no_change")
                    } else {
                        ("change", TaskResultTransition::Change, "task.result_change")
                    };
                    let workflow_rev = db!(tx.query_row(
                        "SELECT COALESCE(workflow_rev,creation_workflow_rev) FROM tasks WHERE id=?1",
                        [&scope.task], |row| row.get::<_, i64>(0),
                    ));
                    let subject = json!({
                            "task": scope.task, "rev": scope.rev, "gen": scope.r#gen, "attempt_id": scope.attempt_id,
                            "kind": kind, "base": base, "tree": tree, "commit": commit, "payload_digest": payload_digest,
                            "workflow_rev": workflow_rev,
                    });
                    let (check_run_ids, detail) = if let Some(finding) = verification_rejection {
                        rejected = true;
                        (None, Some(finding))
                    } else {
                        match initial_checks(tx, &scope.task, workflow_rev, task.review && explanation.is_none(), None) {
                            Ok(checks) => {
                                let mut ids = Vec::with_capacity(checks.len());
                                for (check_id, command) in checks {
                                    ids.push(insert_check_run(tx, scope, &subject, &check_id, &command, &detector_fingerprint)?);
                                }
                                (Some(ids), None)
                            }
                            Err(error) if matches!(error.code, ErrorCode::Unsupported | ErrorCode::SourceIntegrity) => {
                                (None, Some(*error.message))
                            }
                            Err(error) => return Err(error),
                        }
                    };
                    result = Some(if let Some((explanation, payload_digest)) = explanation.zip(payload_digest) {
                        TaskResult::NoChange {
                            scope: scope.clone(), base_oid: base, tree, explanation: explanation.clone(),
                            payload_digest, workflow_rev, check_run_ids,
                        }
                    } else {
                        TaskResult::Change {
                            scope: scope.clone(), base, tree, commit, workflow_rev,
                            check_run_ids, check_run_id: None, secret_scan: None,
                        }
                    });
                    (transition, event_kind, detail)
                }
                TaskDoneObservation::MissingChange(detail) if task.kind == TaskKind::Change => {
                    // A legacy submission or a checkout moved after admission.
                    // Consume only this submission. The executor keeps its turn.
                    settle_task_submission_tx(tx, scope, submission.seq, None)?;
                    let mut events = vec![insert_task_event(tx, now, "task.result_rejected", &scope.task,
                        json!({"scope":scope,"submission_seq":submission.seq,"detail":detail,
                            "code":ErrorCode::Invalid.as_str()}))?];
                    events.extend(crate::task_attempts::settle_unreported_turn_tx(tx, scope, now)?);
                    return Ok(events);
                }
                TaskDoneObservation::MissingReport if task.kind == TaskKind::Report => {
                    let repeated = repeated_result_issue(tx, scope, "task.false_done", MISSING_REPORT_DETAIL)?;
                    (TaskResultTransition::MissingReport { repeated }, "task.false_done", Some(MISSING_REPORT_DETAIL.to_owned()))
                }
                TaskDoneObservation::Report if task.kind == TaskKind::Report => {
                    let artifact = submission.request.text.as_ref().filter(|text| !text.trim().is_empty())
                        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task report has no stored artifact"))?;
                    let payload_digest = core::task_revision_digest(artifact.as_bytes());
                    let disposition = if task.review {
                        TaskResultTransition::Report
                    } else {
                        record_report_gate_tx(tx, scope, &payload_digest)?;
                        TaskResultTransition::ReportOwnerGate
                    };
                    result = Some(TaskResult::Report { scope: TaskReportScope::Attempt(scope.clone()), artifact: artifact.clone(), payload_digest });
                    (disposition, "task.result_report", None)
                }
                TaskDoneObservation::Rejected { code, detail } => {
                    failure_code = Some(code);
                    (TaskResultTransition::Rejected, "task.result_rejected", Some(detail))
                }
                _ => return Err(Error::new(ErrorCode::SourceIntegrity, "Observed Task result does not match its kind")),
            };
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::ResultSubmitted {
                scope: scope.clone(),
                result: disposition,
                park_op_id: format!("result-park-{}", scope.op_id),
            })?;
            settle_task_submission_tx(tx, scope, submission.seq, result.as_ref())?;
            let mut data = json!({
                "scope":scope,"submission_seq":submission.seq,"detail":detail,"verification_rejected":rejected,
            });
            if let Some(code) = failure_code {
                data["code"] = json!(code.as_str());
            }
            let event = insert_task_event(tx, now, event_kind, &scope.task, data)?;
            let mut events = persist_task_execution_transition_tx(tx, &transition, now)?;
            if transition.state.held_reason.as_deref() == Some("analysis") {
                events.extend(enter_task_analysis_tx(tx, scope, &event, now)?);
            }
            events.push(event);
            events.sort_unstable_by_key(|event| event.seq);
            Ok(events)
        })
    }

    pub fn supersede_stale_task_checks(&mut self, task: &str, now: i64) -> Result<()> {
        let sql = format!("SELECT EXISTS(SELECT 1 {STALE_CHECK} AND t.id=?1)");
        if db!(self
            .connection
            .query_row(&sql, [task], |row| row.get::<_, bool>(0)))
        {
            self.task_write(|tx| supersede_stale_task_checks_tx(tx, task, now))?;
        }
        Ok(())
    }

    pub fn task_check_work(&self, task: &str) -> Result<Option<TaskCheckWork>> {
        self.ensure_committed_reads()?;
        read_check_work(&self.connection, task)
    }

    pub fn begin_task_check(
        &mut self,
        task: &str,
        run: &mut TaskCheckRun,
        environment_digest: &str,
        diagnostic_digest: &str,
        mut receipt: TaskCheckReceipt,
        now: i64,
    ) -> Result<bool> {
        self.ensure_task_control_durable()?;
        let binding = self.task_write(|tx| {
            let Some(TaskCheckWork {
                step: TaskCheckStep::Run(current),
                result,
            }) = read_check_work(tx, task)?
            else {
                return Ok(None);
            };
            if current.running || !same_check(&current, run) {
                return Ok(None);
            }
            let (scope, ids) = match &result {
                TaskResult::Change {
                    scope,
                    check_run_ids: Some(ids),
                    ..
                }
                | TaskResult::NoChange {
                    scope,
                    check_run_ids: Some(ids),
                    ..
                } => (scope, ids),
                _ => return Ok(None),
            };
            receipt.failure_series = check_failure_series_on(
                tx,
                run,
                scope,
                &check_result_subject(&result),
                diagnostic_digest,
            )?;
            begin_frozen_check_tx(tx, run, ids, environment_digest, &receipt, now)
        })?;
        if let Some(key) = binding {
            run.subject_key = key;
            run.local_receipt = Some(Box::new(receipt));
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn task_check_is_current(&self, run: &TaskCheckRun) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM check_runs r JOIN tasks t ON t.id=r.task_id
             WHERE r.id=?1 AND r.subject_key=?2 AND r.status='running' AND t.rev=r.rev AND t.gen=r.gen
               AND ((t.status='checking' AND t.current_attempt_id=r.attempt_id AND EXISTS(
                   SELECT 1 FROM json_each(t.result,'$.check_run_ids') WHERE value=r.id))
                 OR (t.status='integrating' AND t.pending_edit_id IS NULL AND NOT EXISTS(
                   SELECT 1 FROM json_each(t.pending)
                    WHERE CASE WHEN type='object' THEN json_extract(value,'$.kind') ELSE value END
                       IN ('cancel','owner_stop')) AND EXISTS(
                   SELECT 1 FROM integration_steps s, json_each(s.admissions,'$.check_runs') ids
                    WHERE s.task_id=t.id AND s.rev=r.rev AND s.gen=r.gen AND s.kind='merge_test'
                      AND s.state='sending' AND ids.value=r.id))))",
            params![run.id, run.subject_key],
            |row| row.get(0),
        )))
    }

    pub fn arm_detached_task_check(
        &mut self,
        run: &TaskCheckRun,
        process: &ProcessIdentity,
    ) -> Result<()> {
        self.ensure_task_control_durable()?;
        if !self.task_check_is_current(run)? {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "CheckRun authority changed before worker release",
            ));
        }
        self.write_local_check_receipt(run, |receipt| {
            if !receipt.detached_worker {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "CheckRun has no detached worker",
                ));
            }
            arm_check_receipt(receipt)?;
            record_check_process(receipt, process)
        })
    }

    pub fn record_local_check_outcome(
        &mut self,
        run: &TaskCheckRun,
        outcome: TaskCheckOutcome,
        now: i64,
    ) -> Result<()> {
        self.write_local_check_receipt(run, |receipt| {
            if receipt.completed.is_none() {
                receipt.completed = Some(require_check_evidence(run, outcome));
            }
            Ok(())
        })?;
        self.set_check_custody_wait(&run.id, false, now)
    }

    pub fn local_check_receipt(&self, run: &TaskCheckRun) -> Result<Option<TaskCheckReceipt>> {
        self.ensure_committed_reads()?;
        let raw: Option<String> = db!(self.connection.query_row(
            "SELECT local_receipt FROM check_runs WHERE id=?1 AND subject_key=?2",
            params![run.id, run.subject_key],
            |row| row.get(0),
        ));
        raw.as_deref().map(decode).transpose()
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub fn detached_check_shutdown_receipts(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<Vec<(String, TaskCheckReceipt)>> {
        self.ensure_committed_reads()?;
        let mut stmt = db!(self.connection.prepare(
            "SELECT id, local_receipt FROM check_runs WHERE id>?1 AND status IN ('running','superseded')
               AND json_extract(local_receipt,'$.detached_worker')=1
               AND json_extract(local_receipt,'$.armed')=1
               AND json_extract(local_receipt,'$.completed') IS NULL
             ORDER BY id LIMIT ?2",
        ));
        let rows = db!(stmt.query_map(params![after, limit], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        }));
        rows.map(|row| {
            let (id, receipt) = db!(row);
            Ok((id, decode(&receipt)?))
        })
        .collect()
    }

    pub fn cargo_check_target_has_writer(&self, cache_key: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM check_runs
             WHERE status IN ('running','superseded')
               AND json_extract(local_receipt,'$.cargo_cache_key')=?1
               AND json_extract(local_receipt,'$.completed') IS NULL)",
            [cache_key],
            |row| row.get(0),
        )))
    }

    pub fn finish_local_check_cleanup(&mut self, run: &TaskCheckRun) -> Result<()> {
        self.write_local_check_receipt(run, |receipt| {
            receipt.cleanup_pending = false;
            Ok(())
        })
    }

    pub fn set_check_custody_wait(&mut self, id: &str, waiting: bool, now: i64) -> Result<()> {
        self.task_write(|tx| sync_check_custody_wait_tx(tx, id, waiting, now))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "Stall evidence is a flat Owner-visible fact row."
    )]
    pub fn record_task_check_stall(
        &mut self,
        id: &str,
        check_id: &str,
        quiet_ms: u64,
        cpu_time_ns: u64,
        read_bytes: u64,
        written_bytes: u64,
        output_bytes: u64,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            sync_check_stall_wait_tx(
                tx,
                id,
                Some((
                    check_id,
                    quiet_ms,
                    cpu_time_ns,
                    read_bytes,
                    written_bytes,
                    output_bytes,
                )),
                now,
            )
        })
    }

    pub fn clear_task_check_stall(&mut self, id: &str, now: i64) -> Result<()> {
        self.task_write(|tx| sync_check_stall_wait_tx(tx, id, None, now))
    }

    pub fn set_check_cleanup_wait(
        &mut self,
        run: &TaskCheckRun,
        detail: &str,
        now: i64,
    ) -> Result<()> {
        let wait = core::api::OwnerWait {
            reason: "check_resource_cleanup".to_owned(),
            next_step: format!(
                "Swarm will retry releasing resources for CheckRun {}. {detail}",
                run.id
            ),
            next_at_ms: Some(now.saturating_add(Self::TASK_RECHECK_MS)),
            owner_action: None,
        };
        self.task_write(|tx| {
            crate::tasks::sync_task_notice_tx(
                tx,
                &format!("task-check:{}", run.id),
                Some(&wait),
                now,
            )
        })
    }

    fn write_local_check_receipt(
        &mut self,
        run: &TaskCheckRun,
        update: impl FnOnce(&mut TaskCheckReceipt) -> Result<()>,
    ) -> Result<()> {
        self.task_write(|tx| write_check_receipt_tx(tx, &run.id, &run.subject_key, update))
    }

    pub fn settle_task_check(
        &mut self,
        task: &str,
        completed: Option<(&TaskCheckRun, TaskCheckOutcome)>,
        scan: Option<&SecretScanKey>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            let Some(work) = read_check_work(tx, task)? else {
                return Ok(Vec::new());
            };
            let (scope, check_run_ids, force_review) = match &work.result {
                TaskResult::Change { scope, check_run_ids, .. } => (scope, check_run_ids, false),
                TaskResult::NoChange { scope, check_run_ids, .. } => (scope, check_run_ids, true),
                TaskResult::Report { .. } => return Err(Error::new(ErrorCode::SourceIntegrity, "A report has no CheckRun")),
            };
            let (run, outcome) = match (work.step, completed) {
                (TaskCheckStep::Run(current), Some((run, outcome))) if same_check(&current, run) => {
                    let outcome = require_check_evidence(&current, outcome);
                    (Some(current), outcome)
                }
                (TaskCheckStep::Empty, None) if force_review || scan.is_some() => (None, TaskCheckOutcome::Passed { output_digest: None, cargo_tests_passed: None }),
                (TaskCheckStep::Rejected(detail), None) if scan.is_none() => (None, TaskCheckOutcome::Rejected(detail)),
                (TaskCheckStep::Missing(reason), None) if scan.is_none() => (None, TaskCheckOutcome::Error(reason)),
                _ => return Ok(Vec::new()),
            };
            let state = load_task_execution_state_on(tx, task)?;
            let task_summary = task_summary(tx, task)?;
            let (status, exit_code, findings, reason, output_digest, mut disposition, event_kind) = match outcome {
                TaskCheckOutcome::Passed { output_digest, .. } => (
                    "passed", Some(0), None, None, output_digest,
                    if run.is_some() && !task_summary.review && !force_review { TaskCheckTransition::GreenQueue } else { TaskCheckTransition::GreenReview },
                    "task.checks_green",
                ),
                TaskCheckOutcome::Failed { exit_code, findings, output_digest } => (
                    "failed", Some(exit_code), Some(findings), None, output_digest,
                    TaskCheckTransition::Red, "task.checks_red",
                ),
                // A missing build product can be temporary. Only a repeated
                // pre-spawn refusal on the same frozen check warrants rework.
                TaskCheckOutcome::Rejected(detail) => match &run {
                    Some(run) if repeated_spawn_refusal(tx, run)? => (
                        "failed", None, Some(detail), None, None, TaskCheckTransition::Red, "task.checks_red",
                    ),
                    Some(_) => (
                        "error", None, None, Some(detail), None, TaskCheckTransition::Error, "task.check_infra",
                    ),
                    None => (
                        "failed", None, Some(detail), None, None, TaskCheckTransition::Red, "task.checks_red",
                    ),
                },
                TaskCheckOutcome::Error(reason) => (
                    "error", None, None, Some(reason), None, TaskCheckTransition::Error, "task.check_infra",
                ),
            };
            if status == "passed" && let TaskResult::Change { base, tree, commit, .. } = &work.result {
                let scan = scan.filter(|scan| &scan.base == base && &scan.tree == tree && &scan.tip == commit)
                    .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Task result has no exact secret scan key"))?;
                if clean_secret_scan_receipt_on(tx, scan)?.is_none() {
                    return Err(Error::new(ErrorCode::SourceIntegrity, "Task result has no clean secret scan receipt"));
                }
                bind_task_secret_scan_tx(tx, scope, scan)?;
            }
            if let Some(run) = &run {
                let changed = db!(tx.execute(
                    "UPDATE check_runs SET status=?3,exit_code=?4,output_digest=?5,findings=?6,reason=?7,finished_at=?8
                     WHERE id=?1 AND subject_key=?2 AND status='running'",
                    params![run.id,run.subject_key,status,exit_code,output_digest,findings,reason,now],
                ));
                if changed != 1 {
                    return Ok(Vec::new());
                }
                if disposition == TaskCheckTransition::Error {
                    super::task_attempts::retain_infra_failure_tx(
                        tx, task, scope.rev, super::tasks::InfraRetryKind::Checking, now,
                    )?;
                }
                if status == "passed" && !run.last {
                    return Ok(Vec::new());
                }
            }
            if disposition == TaskCheckTransition::GreenReview
                && let TaskResult::Change { workflow_rev, .. } = &work.result
                && super::tasks::recheck_review_on(tx, scope, *workflow_rev)?.is_some()
            {
                disposition = TaskCheckTransition::GreenQueue;
            }
            if status != "passed" && let Some(ids) = check_run_ids {
                db!(tx.execute(
                    "UPDATE check_runs SET status='superseded',finished_at=?2
                     WHERE task_id=?1 AND status IN ('queued','running')
                       AND id IN (SELECT value FROM json_each(?3))",
                    params![task, now, encode_json(ids)?],
                ));
            }
            let prior_check = if disposition == TaskCheckTransition::Red
                && let (Some(run), Some(exit)) = (run.as_ref(), exit_code)
            {
                prior_matching_check_failure_on(tx, run, exit, output_digest.as_deref())?
            } else {
                None
            };
            let repeated = match (run.as_ref(), findings.as_deref()) {
                (None, Some(detail)) => repeated_result_issue(tx, scope, event_kind, detail)?,
                _ => prior_check.is_some(),
            };
            if repeated {
                disposition = TaskCheckTransition::RepeatedRed;
            }
            let continuation = findings.as_ref().filter(|_| !repeated && state.current_attempt.as_ref().is_some_and(
                |attempt| attempt.status == AttemptStatus::Parked
            )).map(|findings| task_check_continuation_on(
                tx,
                task,
                format!("result-resume-{}",scope.op_id),
                super::task_attempts::rework_instructions_on(tx, scope)?.unwrap_or_else(||
                    format!("Swarm could not accept the Task result. Address the findings in this workspace, then submit done again.\n\n{findings}")),
            )).transpose()?;
            let transition = reduce_task_execution(&state, &TaskExecutionEvent::ChecksSettled {
                scope: scope.clone(), outcome: disposition, continuation,
            })?;
            let mut data = json!({
                "scope":scope,"check_run_id":run.as_ref().map(|run| &run.id),"check_run_ids":check_run_ids,
                "exit_code":exit_code,"reason":reason,"detail":findings,
            });
            if let Some(prior) = prior_check {
                data["prior_check_run_id"] = json!(prior);
            }
            if disposition != TaskCheckTransition::Error
                && super::tasks::task_infra_retry_on(tx, task)?.is_some_and(|r| r.kind == super::tasks::InfraRetryKind::Checking)
            {
                super::tasks::write_task_infra_retry_tx(tx, task, None)?;
            }
            let event = insert_task_event(tx, now, event_kind, &scope.task, data)?;
            let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
            if transition.state.status == TaskStatus::Queued {
                record_task_queue_ticket_tx(tx, task, event.seq)?;
            }
            if transition.state.held_reason.as_deref() == Some("analysis") {
                events.extend(enter_task_analysis_tx(tx, scope, &event, now)?);
            }
            events.push(event);
            events.sort_unstable_by_key(|event| event.seq);
            Ok(events)
        })
    }
    /// Admit the analyst and read its scan receipt under the same write fence.
    pub fn admit_task_analyst(
        &mut self,
        subject: &core::AnalysisSubject,
        scan: &SecretScanKey,
        choices: &[TaskAnalysisRoute],
        attempt_id: &str,
        start_op_id: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        self.task_write(|tx| {
            let Some(receipt) = clean_secret_scan_receipt_on(tx, scan)? else {
                return Ok(Change {
                    value: false,
                    events: Vec::new(),
                });
            };
            Self::admit_task_analyst_tx(
                tx,
                subject,
                (scan, &receipt),
                choices,
                attempt_id,
                start_op_id,
                now,
            )
        })
    }

    pub fn begin_secret_scan(
        &mut self,
        scope: &CommandScope,
        key: &SecretScanKey,
        receipt: &TaskCheckReceipt,
        now: i64,
    ) -> Result<Option<SecretScanWork>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if !scan_scope_is_ready_on(tx, &state, scope, key)? {
                return Ok(None);
            }
            if let Some(id) = super::tasks::unresolved_scanner_on(tx, &scope.task)? {
                // Publication has no local Task retry transition. Keep the
                // unsent Step fenced and surface its original writer by ID.
                if matches!(state.status, TaskStatus::Queued | TaskStatus::Integrating)
                {
                    sync_check_custody_wait_tx(tx, &id, true, now)?;
                }
                return Ok(Some(SecretScanWork::Interrupted(id)));
            }
            if clean_secret_scan_receipt_on(tx, key)?.is_some() {
                return Ok(Some(SecretScanWork::Settled(SecretScanOutcome::Passed)));
            }
            let subject_key = secret_scan_subject_key(key)?;
            let previous: Option<(String, bool, Option<String>)> = db!(tx.query_row(
                "SELECT status,reason IS 'scanner_exit_without_result',findings FROM check_runs
                 WHERE check_id='secret_scan' AND task_id=?1 AND rev=?2 AND gen=?3 AND attempt_id=?4
                   AND subject_key=?5 AND command=?6 AND status IN ('failed','error')
                 ORDER BY attempt_n DESC LIMIT 1",
                params![scope.task,scope.rev,scope.r#gen,scope.attempt_id,subject_key,encode_json(key)?],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
            ).optional());
            if let Some((status, interrupted, detail)) = previous {
                let cloud_retry = !interrupted && status == "error"
                    && state.status == TaskStatus::Held
                    && state.held_reason.as_deref() == Some("infra:cloud_import");
                if !cloud_retry {
                    return Ok(Some(SecretScanWork::Settled(if status == "failed" {
                        SecretScanOutcome::Finding(detail.unwrap_or_else(|| "Remove the secret from the frozen range before resubmitting.".into()))
                    } else {
                        SecretScanOutcome::Unavailable
                    })));
                }
            }
            validate_ulid(&receipt.job_id)?;
            let id = first_scan_id(scope, receipt);
            db!(tx.execute(
                "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,started_at,local_receipt)
                 SELECT ?1,?2,?3,?4,?5,?6,'secret_scan',COALESCE(MAX(attempt_n),0)+1,'running',?7,?8,?9
                 FROM check_runs WHERE task_id=?2 AND rev=?3 AND gen=?4 AND subject_key=?6 AND check_id='secret_scan'",
                params![id,scope.task,scope.rev,scope.r#gen,scope.attempt_id,subject_key,encode_json(key)?,now,encode_json(receipt)?],
            ));
            Ok(Some(SecretScanWork::Run(id)))
        })
    }

    pub fn settle_secret_scan(
        &mut self,
        scope: &CommandScope,
        key: &SecretScanKey,
        id: &str,
        outcome: SecretScanOutcome,
        now: i64,
    ) -> Result<(bool, Vec<Event>)> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            if !scan_scope_is_ready_on(tx, &state, scope, key)? {
                return Ok((false, Vec::new()));
            }
            let (status, exit, reason) = match outcome {
                SecretScanOutcome::Passed => ("passed", Some(0), None),
                SecretScanOutcome::Finding(..) => ("failed", Some(42), Some("secret_found")),
                SecretScanOutcome::Unavailable => {
                    ("error", None, Some("scanner_unavailable_or_unknown"))
                }
            };
            let changed = db!(tx.execute(
                "UPDATE check_runs SET status=?7,exit_code=?8,reason=?9,finished_at=?10,local_receipt=NULL,findings=?12
                 WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5
                   AND subject_key=?6 AND check_id='secret_scan' AND status='running'
                   AND id GLOB 'secret-scan-first-*' AND command=?11 AND local_receipt IS NOT NULL",
                params![
                    id,
                    scope.task,
                    scope.rev,
                    scope.r#gen,
                    scope.attempt_id,
                    secret_scan_subject_key(key)?,
                    status,
                    exit,
                    reason,
                    now,
                    encode_json(key)?,
                    outcome.finding()
                ],
            ));
            let events = if changed == 1 && state.status == TaskStatus::Checking {
                Self::hold_task_secret_scan_tx(tx, scope, outcome, now)?
            } else {
                Vec::new()
            };
            Ok((changed == 1, events))
        })
    }

    pub fn hold_task_secret_scan(
        &mut self,
        scope: &CommandScope,
        outcome: SecretScanOutcome,
        preparation_error: Option<&str>,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| {
            if let Some(detail) = preparation_error
                && let Some(result @ TaskResult::Change { .. }) = super::tasks::task_result_on(tx, &scope.task)?
                && matches!(&result, TaskResult::Change { scope: current, .. } if current == scope)
            {
                // Preparation has no verified scanner key. Bind the diagnostic
                // to the frozen result, never to a reusable scanner subject.
                let command = encode_json(&result)?;
                let subject = core::task_revision_digest(command.as_bytes());
                db!(tx.execute(
                    "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,finished_at,reason)
                     SELECT ?1,?2,?3,?4,?5,?6,'secret_scan',COALESCE(MAX(attempt_n),0)+1,'error',?7,?8,?9
                     FROM check_runs WHERE task_id=?2 AND rev=?3 AND gen=?4 AND subject_key=?6 AND check_id='secret_scan'",
                    params![format!("secret-scan-preparation-{}",ulid::Ulid::generate()),scope.task,scope.rev,
                        scope.r#gen,scope.attempt_id,subject,command,now,detail],
                ));
            }
            Self::hold_task_secret_scan_tx(tx, scope, outcome, now)
        })
    }

    fn hold_task_secret_scan_tx(
        tx: &Transaction<'_>,
        scope: &CommandScope,
        outcome: SecretScanOutcome,
        now: i64,
    ) -> Result<Vec<Event>> {
        let (disposition, event_kind) = match outcome {
            SecretScanOutcome::Passed => return Ok(Vec::new()),
            SecretScanOutcome::Finding(..) => {
                (TaskCheckTransition::SecretFound, "task.secret_scan_finding")
            }
            SecretScanOutcome::Unavailable => (
                TaskCheckTransition::SecretScannerUnavailable,
                "task.secret_scan_unavailable",
            ),
        };
        let state = load_task_execution_state_on(tx, &scope.task)?;
        if scope_is_current(&state, scope)
            && scan_scope_is_ready(&state)
            && matches!(state.status, TaskStatus::Checking | TaskStatus::Held)
        {
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::ChecksSettled {
                    scope: scope.clone(),
                    outcome: disposition,
                    continuation: None,
                },
            )?;
            let mut events = persist_task_result_transition_tx(tx, &transition, now)?;
            db!(tx.execute(
                "UPDATE check_runs SET status='superseded',finished_at=?2
                 WHERE task_id=?1 AND status IN ('queued','running') AND id IN (
                     SELECT value FROM tasks,json_each(tasks.result,'$.check_run_ids') WHERE tasks.id=?1
                 )",
                params![scope.task, now],
            ));
            events.push(insert_task_event(
                tx,
                now,
                event_kind,
                &scope.task,
                json!({"scope":scope,"detail":outcome.finding()}),
            )?);
            Ok(events)
        } else {
            Ok(Vec::new())
        }
    }
}

fn sync_check_custody_wait_tx(
    tx: &Transaction<'_>,
    id: &str,
    waiting: bool,
    now: i64,
) -> Result<()> {
    let wait = waiting.then(|| core::api::OwnerWait {
        reason: "check_custody_unproven".to_owned(),
        next_step: format!(
            "Swarm will recheck the process writer before starting or settling CheckRun {id}."
        ),
        next_at_ms: Some(now.saturating_add(Store::TASK_RECHECK_MS)),
        owner_action: None,
    });
    crate::tasks::sync_task_notice_tx(tx, &format!("task-check:{id}"), wait.as_ref(), now)
}

fn sync_check_stall_wait_tx(
    tx: &Transaction<'_>,
    id: &str,
    evidence: Option<(&str, u64, u64, u64, u64, u64)>,
    now: i64,
) -> Result<()> {
    let wait = evidence.map(
        |(check_id, quiet_ms, cpu_time_ns, read_bytes, written_bytes, output_bytes)| {
            core::api::OwnerWait {
                reason: core::limits::NATIVE_PROGRESS_STALLED_REASON.to_owned(),
                next_step: format!(
                    "Check {check_id} had no CPU/IO or output growth for {} seconds (quiet {quiet_ms} ms, cpu {cpu_time_ns} ns, read {read_bytes} B, written {written_bytes} B, output {output_bytes} B). The process keeps running; Swarm will accept its exit.",
                    quiet_ms / 1000,
                ),
                next_at_ms: None,
                owner_action: None,
            }
        },
    );
    super::coordination::sync_owner_wait_tx(
        tx,
        &format!("task-check-stall:{id}"),
        wait.as_ref(),
        now,
    )
}

pub(super) fn secret_scan_subject_key(key: &SecretScanKey) -> Result<String> {
    Ok(core::task_revision_digest(encode_json(key)?.as_bytes()))
}

/// Local retention can record a failure but never grants a clean receipt.
pub(crate) fn record_wip_finding_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    wip: &TaskWip,
) -> Result<()> {
    let Some(detail) = &wip.finding else {
        return Ok(());
    };
    db!(tx.execute(
        "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,exit_code,reason,findings,finished_at)
         SELECT ?1,?2,?3,?4,?5,?6,'secret_scan',COALESCE(MAX(attempt_n),0)+1,'failed',?7,42,'secret_found',?8,CAST(unixepoch('subsec')*1000 AS INTEGER)
         FROM check_runs WHERE task_id=?2 AND rev=?3 AND gen=?4 AND subject_key=?6 AND check_id='secret_scan'",
        params![format!("secret-scan-wip-{}",ulid::Ulid::generate()),scope.task,scope.rev,scope.r#gen,
            scope.attempt_id,secret_scan_subject_key(&wip.scan)?,encode_json(&wip.scan)?,detail],
    ));
    Ok(())
}

pub(crate) fn clean_secret_scan_receipt_on(
    conn: &Connection,
    key: &SecretScanKey,
) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row(
            "SELECT id FROM check_runs WHERE check_id='secret_scan' AND subject_key=?1
           AND command=?2 AND status='passed' ORDER BY finished_at DESC,id DESC LIMIT 1",
            params![secret_scan_subject_key(key)?, encode_json(key)?],
            |row| row.get(0),
        )
        .optional()))
}

/// The live runner only settles after exact process quiescence. If an
/// intervening cancel superseded this row, record that closure without
/// admitting its scan outcome or altering any newer Task state.
fn settle_superseded_scanner_exit_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    id: &str,
    command: &str,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE check_runs SET reason=NULL,finished_at=?6,local_receipt=NULL
         WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5
           AND command=?7 AND check_id='secret_scan'
           AND status='superseded' AND started_at IS NOT NULL
           AND reason IN ('blocked:secret_scan','infra:secret_scan')",
        params![
            id,
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            now,
            command
        ],
    ));
    Ok(())
}

/// A local scan runs in the retained Workspace, independently of the
/// executor's native stop proof. Superseding the CheckRun is not process exit.
pub(crate) fn local_scan_custody_open_on(conn: &Connection, scope: &CommandScope) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM check_runs
           WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
             AND check_id='secret_scan' AND id GLOB 'secret-scan-*'
             AND (status='running' OR (status='superseded' AND (
                  local_receipt IS NOT NULL OR reason='restore_custody_unknown'
                  OR (started_at IS NOT NULL AND id NOT GLOB 'secret-scan-retry-*'
                      AND id NOT GLOB 'secret-scan-first-*')
                  OR (started_at IS NOT NULL AND reason IN ('blocked:secret_scan','infra:secret_scan'))
             ))))",
        params![scope.task, scope.r#gen, scope.attempt_id],
        |row| row.get(0),
    )))
}

pub(super) fn supersede_stale_task_checks_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<()> {
    let sql = format!(
        "UPDATE check_runs SET status='superseded',finished_at=?2
         WHERE id IN (SELECT r.id {STALE_CHECK} AND t.id=?1)"
    );
    db!(tx.execute(&sql, params![task, now]));
    Ok(())
}

fn decode<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored Task result evidence is invalid",
        )
    })
}

pub(crate) fn task_scope_workspace_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<WorkspacePreparationInput> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT workspace_json FROM task_custody_with_workspace
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='ready'",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    let stored: super::task_attempts::TaskWorkspaceReadback = decode(
        &raw.ok_or_else(|| Error::new(ErrorCode::Unavailable, "Task Workspace is unavailable"))?,
    )?;
    let mut preparation = stored.preparation;
    if let Some(handoff) = stored.handoff {
        preparation.base_oid = handoff.comparison_base;
    }
    // A rebuild replaces the result range without moving the executor
    // worktree. Only recheck the exact journaled output on that new base.
    if let Some(base) = db!(conn
        .query_row(
            "SELECT s.observed_oid FROM integration_steps s JOIN tasks t ON t.id=s.task_id
         WHERE s.id=?1 AND s.task_id=?2 AND s.rev=?3 AND s.gen=?4
           AND s.kind='merge_test' AND s.state='done' AND s.outcome='rebased'
           AND t.status='checking' AND t.rev=s.rev AND t.gen=s.gen
           AND json_extract(t.result,'$.scope.op_id')=s.id
           AND json_extract(t.result,'$.commit')=s.new_oid
           AND json_extract(t.result,'$.tree')=json_extract(s.admissions,'$.rebuild.tree')
           AND json_extract(t.result,'$.base')=s.observed_oid",
            params![scope.op_id, scope.task, scope.rev, scope.r#gen],
            |row| row.get::<_, String>(0),
        )
        .optional())
    {
        preparation.base_oid = base;
    }
    if let Some(rework) = task_integration_rework_on(conn, scope)? {
        if core::workspace_path_key(&preparation.repo_common_dir)
            != core::workspace_path_key(&rework.common_dir)
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Task Workspace is outside the rejected merge test repository",
            ));
        }
        let result = super::tasks::task_result_on(conn, &scope.task)?;
        let frozen_base = match result {
            Some(TaskResult::Change {
                scope: author,
                base,
                ..
            })
            | Some(TaskResult::NoChange {
                scope: author,
                base_oid: base,
                ..
            }) if author.task == scope.task
                && author.rev == scope.rev
                && author.r#gen == scope.r#gen
                && author.attempt_id == scope.attempt_id =>
            {
                Some(base)
            }
            _ => None,
        };
        if let Some(base) = frozen_base {
            preparation.base_oid = base;
        } else if preparation.base_oid == rework.rejected_commit {
            preparation.base_oid = rework.original_base;
        }
    }
    Ok(preparation)
}

fn read_submission(conn: &Connection, task: &str, now: i64) -> Result<Option<TaskDoneSubmission>> {
    let sql = format!(
        "SELECT e.seq,e.data {PENDING_TASK_DONE} {TASK_DONE_DISPATCHABLE} AND t.id=?1 AND {TASK_DONE_DUE}<=?2 ORDER BY e.seq DESC LIMIT 1"
    );
    let row: Option<(i64, String)> = db!(conn
        .query_row(&sql, params![task, now], |row| Ok((
            row.get(0)?,
            row.get(1)?
        )),)
        .optional());
    row.map(|(seq, raw)| {
        #[derive(serde::Deserialize)]
        struct Submission {
            scope: CommandScope,
            request: TaskFactRequest,
        }
        let Submission { scope, request } = decode(&raw)?;
        if scope.task != task || scope.op_id != request.id {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task submission identity is inconsistent",
            ));
        }
        Ok(TaskDoneSubmission {
            seq,
            scope,
            request,
        })
    })
    .transpose()
}

fn required_task_checks(conn: &Connection, rev: i64) -> Result<Vec<(String, ProjectPolicyCheck)>> {
    let workflow = workflow_at_revision(conn, rev)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            format!("Accepted workflow revision {rev} is missing. Restore it or submit the Task with an available revision."),
        )
    })?;
    workflow.validate().map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            format!("Accepted workflow revision {rev} is invalid."),
        )
    })?;
    workflow.checks.into_iter().map(|(id, check)| {
        let argv = core::split_windows_command_line(&check.run);
        // Stage 3 runs direct argv. Shell constructs could turn an incomplete
        // invocation into a successful exit without executing the whole check.
        if !matches!(check.gate.as_str(), "merge" | "accept_review")
            || check.exclusive.as_deref().is_some_and(|resource| resource != "cargo")
            || check.run.contains(['\'', '&', '|', '<', '>', ';', '$', '`', '%', '\r', '\n', '\0'])
            || check.run.contains(r#"\""#)
            || !check.run.matches('"').count().is_multiple_of(2)
            || argv.first().is_none_or(|program| program.trim().is_empty())
        {
            return Err(Error::new(ErrorCode::Unsupported, format!(
                "Required check {id} in workflow revision {rev} needs a supported verification gate, a direct command, and a supported exclusive resource if one is specified."
            )));
        }
        Ok((id, ProjectPolicyCheck {
            argv,
            deadline_ms: None,
            check_timeout_retry_safe: false,
            at_turn_end: None,
        }))
    }).collect()
}

pub(super) fn required_result_checks(
    conn: &Connection,
    task: &str,
    workflow_rev: i64,
) -> Result<Vec<(String, ProjectPolicyCheck)>> {
    // The caller supplies the result's frozen workflow, including on rebuild.
    let mut current = required_task_checks(conn, workflow_rev)?;
    let launch_check = super::tasks::task_launch_check_binding_on(conn, task)?;
    if let Some(binding) = &launch_check {
        let Some(_) = current
            .iter()
            .find(|(id, command)| id == &binding.check_id && command.argv == binding.command.argv)
        else {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Restore the bound Goal check name and argv before accepting this Task result.",
            ));
        };
        if let Some((_, command)) = current.iter_mut().find(|(id, _)| id == &binding.check_id) {
            *command = binding.command.clone();
            command.deadline_ms = None;
            command.check_timeout_retry_safe = false;
        }
    }
    let intake_check: Option<(i64, Option<String>)> = conn
        .query_row(
            "SELECT t.creation_workflow_rev,json_extract(p.definition,'$.checks[0]')
         FROM tasks t LEFT JOIN export_pending p ON p.task_id=t.id AND p.rev=1
         WHERE t.id=?1 AND (
             EXISTS (SELECT 1 FROM assignment_admissions source WHERE source.task_id=t.id)
             OR EXISTS (SELECT 1 FROM task_admissions source
                 WHERE source.id=t.id AND source.method IN (?2,?3))
         )",
            params![
                task,
                super::tasks::LAUNCH_TASK_CREATE_METHOD,
                super::tasks::BOUND_LAUNCH_TASK_CREATE_METHOD,
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    if let Some((original_revision, check)) = intake_check {
        let required = required_task_checks(conn, original_revision)?;
        if !required.iter().any(|entry| {
            check.as_ref() == Some(&entry.0)
                && current.iter().any(|(id, command)| {
                    id == &entry.0
                        && (command.argv == entry.1.argv
                            || launch_check.as_ref().is_some_and(|binding| {
                                id == &binding.check_id && command.argv == entry.1.argv
                            }))
                })
        }) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Restore the original required Goal check command before accepting this Task result.",
            ));
        }
    }
    Ok(current)
}

// Only reviewed changes have a later mandatory integration check. No-change
// and unreviewed submissions still need their full original evidence.
pub(super) fn initial_checks(
    conn: &Connection,
    task: &str,
    revision: i64,
    reviewed_change: bool,
    frozen: Option<&[String]>,
) -> Result<Vec<(String, ProjectPolicyCheck)>> {
    let mut checks = required_result_checks(conn, task, revision)?;
    // Retain the full set for pre-upgrade submissions and completed rebases.
    if reviewed_change && frozen.is_none_or(|ids| ids.len() != checks.len()) {
        let workflow = workflow_at_revision(conn, revision)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing frozen workflow"))?;
        checks.retain(|(name, _)| workflow.checks[name].gate == "accept_review");
    }
    Ok(checks)
}

pub(crate) fn publication_check_receipts_on(
    conn: &Connection,
    scope: &CommandScope,
    workflow_rev: i64,
    ids: &[String],
) -> Result<Vec<(String, String)>> {
    check_receipts_on(
        conn,
        scope,
        ids,
        required_result_checks(conn, &scope.task, workflow_rev)?,
    )
}

pub(super) fn check_receipts_on(
    conn: &Connection,
    scope: &CommandScope,
    ids: &[String],
    required: Vec<(String, ProjectPolicyCheck)>,
) -> Result<Vec<(String, String)>> {
    let refuse = || {
        Error::new(
            ErrorCode::StaleSubject,
            "Publication requires every exact frozen CheckRun to pass",
        )
        .with_where("publication.admission.checks")
    };
    if required.len() != ids.len() {
        return Err(refuse());
    }
    let mut receipts = Vec::with_capacity(required.len());
    for (check, command) in required {
        receipts
            .push(passed_result_check_on(conn, scope, ids, &check, &command)?.ok_or_else(refuse)?);
    }
    Ok(receipts)
}

// A prior workflow change or interruption can already have a restart ID.
// Give this submission and workflow one stable publication retry of their own.
fn publication_retry_id(scope: &CommandScope, revision: i64) -> Result<String> {
    let digest = canonical::digest(&json!(["publication.checks", scope, revision]))?;
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    Ok(format!(
        "{}-restart-{}",
        scope.op_id,
        Ulid::from_bytes(bytes)
    ))
}

pub(super) fn stale_frozen_check_on(
    conn: &Connection,
    scope: &CommandScope,
    revision: i64,
    ids: &[String],
    required: Vec<(String, ProjectPolicyCheck)>,
) -> Result<Option<(String, ProjectPolicyCheck)>> {
    // Admission may have refused a different member of this train. Recheck
    // the exact frozen IDs here, never the latest pass for a check name.
    let retry = publication_retry_id(scope, revision)?;
    let mut stale = None;
    for (check, command) in required {
        if passed_result_check_on(conn, scope, ids, &check, &command)?.is_some() {
            continue;
        }
        if db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM check_runs WHERE id=?1)",
            [format!("{retry}-{check}")],
            |row| row.get::<_, bool>(0),
        )) {
            return Ok(None);
        }
        stale.get_or_insert((check, command));
    }
    if stale.is_none() {
        return Ok(None);
    }
    let released = db!(conn.query_row(
        "SELECT NOT EXISTS(
           SELECT 1 FROM json_each(?1) frozen JOIN check_runs c ON c.id=frozen.value
           WHERE (c.status='passed' AND COALESCE(json_extract(c.local_receipt,'$.cleanup_pending'),0)=0
              OR (c.status='error' AND c.id=?6 || '-' || c.check_id
                  AND c.task_id=?2 AND c.rev=?3 AND c.gen=?4 AND c.attempt_id=?5
                  AND c.reason=json_extract(c.local_receipt,'$.completed.Error')
                  AND json_extract(c.local_receipt,'$.cleanup_pending')=0)) IS NOT TRUE)",
        params![
            encode_json(&ids)?,
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            scope.op_id
        ],
        |row| row.get::<_, bool>(0),
    ));
    Ok(stale.filter(|_| released))
}

fn passed_result_check_on(
    conn: &Connection,
    scope: &CommandScope,
    ids: &[String],
    check: &str,
    command: &ProjectPolicyCheck,
) -> Result<Option<(String, String)>> {
    // Search only the IDs attached to this frozen result. The submission
    // (or rebuild) operation identifies one range, including across retries.
    let Some(id) = ids
        .iter()
        .find(|id| result_check_id_matches(id, scope, check))
    else {
        return Ok(None);
    };
    let receipt: Option<(String, String)> = db!(conn
        .query_row(
            "SELECT subject_key,command FROM check_runs WHERE id=?1 AND task_id=?2
               AND rev=?3 AND gen=?4 AND attempt_id=?5 AND check_id=?6
               AND status='passed' AND exit_code=0
               AND length(output_digest)=64 AND output_digest NOT GLOB '*[^0-9a-f]*'",
            params![
                id,
                scope.task,
                scope.rev,
                scope.r#gen,
                scope.attempt_id,
                check
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    let Some((key, stored)) = receipt else {
        return Ok(None);
    };
    // Retired timeout fields change the encoding, not the executed command.
    Ok((key.len() == 64
        && key.bytes().all(|byte| byte.is_ascii_hexdigit())
        && decode::<ProjectPolicyCheck>(&stored)?.argv == command.argv)
        .then(|| (id.clone(), key)))
}

// No CheckRun exists for a rejected result. Compare the last settled
// submission, not the number of callbacks or attempts at observing it.
fn repeated_result_issue(
    conn: &Connection,
    scope: &CommandScope,
    kind: &str,
    detail: &str,
) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE((SELECT kind=?3 AND json_extract(data,'$.detail')=?4
              AND json_extract(data,'$.scope.op_id')<>?5 AND json_extract(data,'$.check_run_id') IS NULL
           FROM events WHERE source='daemon' AND kind IN ('task.false_done','task.result_report',
              'task.checks_red','task.checks_green','task.remote_result_rejected','task.analysis_requested')
             AND json_extract(data,'$.scope.task')=?1 AND json_extract(data,'$.scope.rev')=?2
           ORDER BY seq DESC LIMIT 1),0)",
        params![scope.task, scope.rev, kind, detail, scope.op_id],
        |row| row.get(0),
    )))
}

fn repeated_spawn_refusal(tx: &Transaction<'_>, run: &TaskCheckRun) -> Result<bool> {
    // A retry of a different check, or a prior timeout/permission error,
    // supplies no evidence about this executable. Compare typed receipts.
    Ok(db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM check_runs cur JOIN check_runs prior
           ON prior.task_id=cur.task_id AND prior.rev=cur.rev AND prior.gen=cur.gen
          AND prior.attempt_id=cur.attempt_id AND prior.subject_key=cur.subject_key
          AND prior.check_id=cur.check_id AND prior.attempt_n=cur.attempt_n-1
         WHERE cur.id=?1 AND cur.status='running' AND prior.status='error'
           AND json_extract(prior.local_receipt,'$.completed.Rejected')=
                json_extract(cur.local_receipt,'$.completed.Rejected')
           AND json_extract(prior.local_receipt,'$.process') IS NULL
           AND json_extract(cur.local_receipt,'$.process') IS NULL)",
        [&run.id],
        |row| row.get(0)
    )))
}

fn result_check_id_matches(id: &str, scope: &CommandScope, check: &str) -> bool {
    let Some(suffix) = id
        .strip_prefix(&scope.op_id)
        .and_then(|rest| rest.strip_prefix('-'))
    else {
        return false;
    };
    suffix == check
        || suffix
            .strip_prefix("infra-")
            .or_else(|| suffix.strip_prefix("restart-"))
            .and_then(|rest| rest.split_once('-'))
            .is_some_and(|(operation, name)| name == check && validate_ulid(operation).is_ok())
}

/// Retain immutable receipts for unchanged inputs. Only new runs get the
/// new workflow revision in their subject key.
pub(super) fn recheck_change_tx(
    tx: &Transaction<'_>,
    task: &str,
    revision: i64,
    previous: Option<&WorkflowDefinition>,
    workflow: &WorkflowDefinition,
) -> Result<(TaskResult, bool)> {
    let mut result = super::tasks::task_result_on(tx, task)?
        .ok_or_else(|| Error::new(ErrorCode::StaleSubject, "Missing queued result"))?;
    let TaskResult::Change {
        scope,
        workflow_rev,
        check_run_ids,
        check_run_id,
        base,
        tree,
        commit,
        secret_scan,
    } = &mut result
    else {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Expected a queued change",
        ));
    };
    let required = initial_checks(tx, task, revision, task_summary(tx, task)?.review, None)?;
    let same_workflow = *workflow_rev == revision;
    *workflow_rev = revision;
    let subject = change_check_subject(scope, base, tree, commit, revision);
    let scan_proven = if let Some(key) = secret_scan
        && key.base == *base
        && key.tree == *tree
        && key.tip == *commit
    {
        clean_secret_scan_receipt_on(tx, key)?.is_some()
    } else {
        false
    };
    let retry = CommandScope {
        op_id: if same_workflow {
            publication_retry_id(scope, revision)?
        } else {
            format!("{}-restart-{}", scope.op_id, ulid::Ulid::generate())
        },
        ..scope.clone()
    };
    let previous = previous.filter(|old| {
        (same_workflow || scan_proven)
            && old.limits.check_output_max_mib == workflow.limits.check_output_max_mib
    });
    let mut ids = Vec::with_capacity(required.len());
    let mut complete = scan_proven;
    for (check, command) in required {
        // The receipt covers effective argv including Goal bindings.
        // The runner also reads these inputs from the workflow.
        if let Some(before) = previous.and_then(|old| old.checks.get(&check))
            && let Some(after) = workflow.checks.get(&check)
            && before.exclusive == after.exclusive
            && before.evidence == after.evidence
            && before.gate == after.gate
            && let Some((id, _)) = passed_result_check_on(
                tx,
                scope,
                check_run_ids.as_deref().unwrap_or_default(),
                &check,
                &command,
            )?
        {
            ids.push(id);
        } else {
            ids.push(insert_check_run(
                tx, &retry, &subject, &check, &command, "",
            )?);
            complete = false;
        }
    }
    *check_run_ids = Some(ids);
    *check_run_id = None;
    Ok((result, complete))
}

pub(super) fn retry_task_checks_tx(
    tx: &Transaction<'_>,
    task: &str,
    operation: &str,
    now: i64,
) -> Result<()> {
    let mut result = super::tasks::task_result_on(tx, task)?.ok_or_else(|| {
        Error::new(
            ErrorCode::StaleSubject,
            "The infrastructure hold has no frozen check subject",
        )
    })?;
    let subject = check_result_subject(&result);
    let reviewed_change =
        matches!(result, TaskResult::Change { .. }) && task_summary(tx, task)?.review;
    let (scope, ids, workflow_rev) = match &mut result {
        TaskResult::Change {
            scope,
            check_run_ids,
            workflow_rev,
            ..
        }
        | TaskResult::NoChange {
            scope,
            check_run_ids,
            workflow_rev,
            ..
        } => (&*scope, check_run_ids, *workflow_rev),
        TaskResult::Report { .. } => {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "A report has no CheckRun subject",
            ));
        }
    };
    let mut fresh = Vec::new();
    let retry = CommandScope {
        op_id: format!("{}-infra-{operation}", scope.op_id),
        ..scope.clone()
    };
    for (check, command) in initial_checks(tx, task, workflow_rev, reviewed_change, ids.as_deref())?
    {
        let old = ids
            .iter()
            .flatten()
            .find(|id| result_check_id_matches(id, scope, &check));
        let retained = match old {
            Some(id) => db!(tx.query_row(
                "SELECT local_receipt,detector_fingerprint FROM check_runs
                 WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5 AND check_id=?6",
                params![id,task,scope.rev,scope.r#gen,scope.attempt_id,check],
                |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, String>(1)?)),
            ).optional()),
            None => None,
        };
        let mut detector = String::new();
        if let Some((receipt, fingerprint)) = retained {
            if let Some(receipt) = receipt
                .as_deref()
                .map(decode::<TaskCheckReceipt>)
                .transpose()?
                && (receipt.cleanup_pending || (receipt.armed && receipt.completed.is_none()))
            {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "The previous CheckRun still has unsettled custody",
                ));
            }
            if let Some((id, _)) = passed_result_check_on(
                tx,
                scope,
                ids.as_deref().unwrap_or_default(),
                &check,
                &command,
            )? {
                fresh.push(id);
                continue;
            }
            detector = fingerprint;
        }
        fresh.push(insert_check_run(
            tx, &retry, &subject, &check, &command, &detector,
        )?);
    }
    supersede_integration_checks_tx(tx, ids.as_deref().unwrap_or_default(), now)?;
    *ids = Some(fresh);
    super::tasks::replace_task_check_result_tx(tx, task, &result)
}

pub(super) fn enqueue_integration_checks(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    subject: &serde_json::Value,
    workflow_rev: i64,
) -> Result<Vec<String>> {
    required_result_checks(tx, &scope.task, workflow_rev)?
        .into_iter()
        .map(|(check_id, command)| {
            insert_check_run(tx, scope, subject, &check_id, &command, "integration")
        })
        .collect()
}

fn change_check_subject(
    scope: &CommandScope,
    base: &str,
    tree: &str,
    commit: &str,
    workflow_rev: i64,
) -> Value {
    json!({
        "task":scope.task,"rev":scope.rev,"gen":scope.r#gen,"attempt_id":scope.attempt_id,
        "kind":"change","base":base,"tree":tree,"commit":commit,"payload_digest":null,"workflow_rev":workflow_rev,
    })
}

fn check_result_subject(result: &TaskResult) -> serde_json::Value {
    match result {
        TaskResult::Change {
            scope,
            workflow_rev,
            base,
            tree,
            commit,
            ..
        } => change_check_subject(scope, base, tree, commit, *workflow_rev),
        TaskResult::NoChange {
            scope,
            workflow_rev,
            base_oid,
            tree,
            payload_digest,
            ..
        } => json!({
            "task":scope.task,"rev":scope.rev,"gen":scope.r#gen,"attempt_id":scope.attempt_id,
            "kind":"no_change","base":base_oid,"tree":tree,"commit":base_oid,
            "payload_digest":payload_digest,"workflow_rev":workflow_rev,
        }),
        TaskResult::Report { .. } => Value::Null,
    }
}

pub(super) fn retry_frozen_check_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    subject: &Value,
    ids: &[String],
    revision: i64,
) -> Result<Option<(usize, String)>> {
    // A replacement has a restart ID even if its environment changed and
    // attempt_n started over. Never re-arm that replacement.
    let original = db!(tx
        .query_row(
            "SELECT frozen.key,check_id,local_receipt,COALESCE(detector_fingerprint,'')
         FROM json_each(?1) frozen JOIN check_runs c ON c.id=frozen.value
         WHERE task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5
           AND status='error' AND detector_fingerprint='integration'
           AND c.id=?6 || '-' || check_id AND reason=json_extract(local_receipt,'$.completed.Error')",
            params![
                encode_json(&ids)?,
                scope.task,
                scope.rev,
                scope.r#gen,
                scope.attempt_id,
                scope.op_id
            ],
            |row| Ok((
                row.get::<_, u32>(0)? as usize,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?
            )),
        )
        .optional());
    let Some((index, check, raw, detector)) = original else {
        // A pre-upgrade pass may refer to a retired command. Rebuild the
        // same tree with the required command, preserving the other receipts.
        let required = required_result_checks(tx, &scope.task, revision)?;
        if let Some((check, command)) = stale_frozen_check_on(tx, scope, revision, ids, required)?
            && let Some(index) = ids
                .iter()
                .position(|id| result_check_id_matches(id, scope, &check))
        {
            let retry = CommandScope {
                op_id: publication_retry_id(scope, revision)?,
                ..scope.clone()
            };
            let id = insert_check_run(tx, &retry, subject, &check, &command, "integration")?;
            return Ok(Some((index, id)));
        }
        return Ok(None);
    };
    let receipt: TaskCheckReceipt = decode(&raw)?;
    if receipt.cleanup_pending {
        return Ok(None);
    }
    validate_ulid(&receipt.job_id)?;
    // Use the same effective command as admission, even if the interrupted
    // receipt predates retirement of the old timeout fields.
    let required = match required_result_checks(tx, &scope.task, revision) {
        Err(error) if error.code == ErrorCode::Unsupported => return Ok(None),
        result => result?,
    };
    let Some((_, command)) = required.into_iter().find(|(name, _)| *name == check) else {
        return Ok(None);
    };
    let retry = CommandScope {
        op_id: format!("{}-restart-{}", scope.op_id, receipt.job_id),
        ..scope.clone()
    };
    insert_check_run(tx, &retry, subject, &check, &command, &detector).map(|id| Some((index, id)))
}

pub(super) fn integration_check_work_on(
    conn: &Connection,
    scope: &CommandScope,
    ids: &[String],
    workflow_rev: i64,
) -> Result<TaskCheckStep> {
    let work = read_required_run(conn, scope, ids, workflow_rev, true)?;
    if matches!(work, TaskCheckStep::Empty)
        && let Err(error) = publication_check_receipts_on(conn, scope, workflow_rev, ids)
    {
        if error.code == ErrorCode::StaleSubject {
            return Ok(TaskCheckStep::Missing(*error.message));
        }
        return Err(error);
    }
    Ok(work)
}

pub(super) fn check_failure_series_on(
    conn: &Connection,
    run: &TaskCheckRun,
    scope: &CommandScope,
    subject: &Value,
    diagnostic_digest: &str,
) -> Result<Option<TaskCheckFailureSeries>> {
    if !valid_output_digest(diagnostic_digest) {
        return Ok(None);
    }
    let binding = super::tasks::task_launch_check_binding_on(conn, &scope.task)?;
    let inputs = binding
        .as_ref()
        .filter(|binding| binding.check_id == run.check_id)
        .map(|binding| &binding.check_inputs);
    let key = core::task_revision_digest(
        encode_json(&json!({
            "base":subject["base"],"workflow_rev":subject["workflow_rev"],"check_id":run.check_id,
            "command":run.command,"inputs":inputs,"environment":diagnostic_digest,
        }))?
        .as_bytes(),
    );
    // The integrator can mint a new commit for the same tree and parent.
    // Compare the check range, not the job, Attempt or commit timestamp.
    let candidate = core::task_revision_digest(
        encode_json(&json!([
            subject["kind"],
            subject["base"],
            subject["tree"],
            subject["payload_digest"],
            subject["workflow_rev"],
            binding,
            diagnostic_digest
        ]))?
        .as_bytes(),
    );
    Ok(Some(TaskCheckFailureSeries {
        key,
        submission_id: scope.op_id.clone(),
        candidate: Some(candidate),
    }))
}

fn prior_matching_check_failure_on(
    conn: &Connection,
    run: &TaskCheckRun,
    exit_code: i32,
    output_digest: Option<&str>,
) -> Result<Option<String>> {
    let Some(digest) = output_digest.filter(|digest| valid_output_digest(digest)) else {
        return Ok(None);
    };
    let Some(series) = run
        .local_receipt
        .as_ref()
        .and_then(|receipt| receipt.failure_series.as_ref())
    else {
        return Ok(None);
    };
    Ok(db!(conn
        .query_row(
            "SELECT p.id,p.status,p.exit_code,p.output_digest,p.local_receipt FROM check_runs p
          JOIN check_runs c ON p.task_id=c.task_id AND p.rev=c.rev AND p.check_id=c.check_id
          WHERE c.id=?1 AND p.id<>c.id AND p.finished_at<=c.started_at
            AND p.status IN ('passed','failed','error')
          ORDER BY p.finished_at DESC,p.started_at DESC,p.id DESC LIMIT 1",
            [&run.id],
            |row| Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<i32>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?
            )),
        )
        .optional())
    .map(
        |(id, status, exit, output, raw)| -> Result<Option<String>> {
            if status != "failed" || exit != Some(exit_code) || output.as_deref() != Some(digest) {
                return Ok(None);
            }
            let receipt: Option<TaskCheckReceipt> = raw.as_deref().map(decode).transpose()?;
            Ok(receipt
                .and_then(|r| r.failure_series)
                .filter(|prior| {
                    prior.key == series.key && prior.submission_id != series.submission_id
                })
                .map(|_| id))
        },
    )
    .transpose()?
    .flatten())
}

pub(super) fn begin_frozen_check_tx(
    tx: &Transaction<'_>,
    run: &TaskCheckRun,
    ids: &[String],
    environment_digest: &str,
    receipt: &TaskCheckReceipt,
    now: i64,
) -> Result<Option<String>> {
    // Refuse the set before repeating its green prefix. Only a failed
    // check still required with the same command and inputs can reject it.
    if let Some(series) = &receipt.failure_series
        && let Some((unused, prior)) = db!(tx
            .query_row(
                "SELECT c.id,p.id FROM json_each(?1) ids JOIN check_runs c ON c.id=ids.value
             JOIN check_runs p ON p.task_id=c.task_id AND p.rev=c.rev
               AND p.check_id=c.check_id AND p.command=c.command
             WHERE c.status='queued' AND p.status='failed' AND p.exit_code IS NOT NULL
               AND json_extract(p.local_receipt,'$.failure_series.candidate')=?2
             ORDER BY p.finished_at DESC,p.id DESC LIMIT 1",
                params![encode_json(&ids)?, series.candidate],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional())
    {
        db!(tx.execute(
            "UPDATE check_runs SET status='superseded',reason='duplicate:'||?2,finished_at=?3 WHERE id=?1",
            params![unused, prior, now],
        ));
        return Ok(None);
    }
    let key =
        core::task_revision_digest(format!("{}:{environment_digest}", run.subject_key).as_bytes());
    let changed = db!(tx.execute(
        "UPDATE check_runs AS run SET status='running',started_at=?3,subject_key=?4,local_receipt=?5,
              attempt_n=(SELECT COALESCE(MAX(prior.attempt_n),0)+1 FROM check_runs prior
                 WHERE prior.task_id=run.task_id AND prior.rev=run.rev AND prior.gen=run.gen
                   AND prior.subject_key=?4 AND prior.check_id=run.check_id)
         WHERE id=?1 AND subject_key=?2 AND status='queued'",
        params![run.id, run.subject_key, now, key, encode_json(receipt)?],
    ));
    Ok((changed == 1).then_some(key))
}

pub(super) fn settle_integration_check_tx(
    tx: &Transaction<'_>,
    run: &TaskCheckRun,
    outcome: TaskCheckOutcome,
    now: i64,
) -> Result<Option<bool>> {
    let (status, exit_code, findings, reason, output_digest) =
        match require_check_evidence(run, outcome) {
            TaskCheckOutcome::Passed { output_digest, .. } => {
                ("passed", Some(0), None, None, output_digest)
            }
            TaskCheckOutcome::Failed {
                exit_code,
                findings,
                output_digest,
            } => (
                "failed",
                Some(exit_code),
                Some(findings),
                None,
                output_digest,
            ),
            TaskCheckOutcome::Rejected(findings) => ("failed", None, Some(findings), None, None),
            TaskCheckOutcome::Error(reason) => ("error", None, None, Some(reason), None),
        };
    let changed = db!(tx.execute(
        "UPDATE check_runs SET status=?3,exit_code=?4,output_digest=?5,findings=?6,reason=?7,finished_at=?8
         WHERE id=?1 AND subject_key=?2 AND status='running'",
        params![run.id, run.subject_key, status, exit_code, output_digest, findings, reason, now],
    ));
    Ok((changed == 1).then_some(status == "passed"))
}

fn require_check_evidence(run: &TaskCheckRun, outcome: TaskCheckOutcome) -> TaskCheckOutcome {
    match outcome {
        TaskCheckOutcome::Passed {
            ref output_digest, ..
        } if !output_digest.as_deref().is_some_and(valid_output_digest) => {
            TaskCheckOutcome::Error("The check has no complete output evidence.".to_owned())
        }
        TaskCheckOutcome::Passed {
            cargo_tests_passed: None,
            ..
        } if run.evidence == Some(CheckEvidence::CargoTests) => {
            TaskCheckOutcome::Error("The required Cargo test evidence is missing.".to_owned())
        }
        _ => outcome,
    }
}

fn valid_output_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(super) fn supersede_integration_checks_tx(
    tx: &Transaction<'_>,
    ids: &[String],
    now: i64,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    db!(tx.execute(
        "UPDATE check_runs SET status='superseded',finished_at=?1
         WHERE status IN ('queued','running')
           AND id IN (SELECT value FROM json_each(?2))",
        params![now, encode_json(&ids)?],
    ));
    Ok(())
}

fn insert_check_run(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    subject: &serde_json::Value,
    check_id: &str,
    command: &ProjectPolicyCheck,
    detector_fingerprint: &str,
) -> Result<String> {
    let id = format!("{}-{check_id}", scope.op_id);
    let key_payload = match super::tasks::task_launch_check_binding_on(tx, &scope.task)?
        .filter(|binding| binding.check_id == check_id)
    {
        Some(binding) => json!({
            "subject":subject,"check_id":check_id,"command":command,
            "check_inputs":binding.check_inputs,
        }),
        None => json!({"subject":subject,"check_id":check_id,"command":command}),
    };
    let subject_key = core::task_revision_digest(encode_json(&key_payload)?.as_bytes());
    db!(tx.execute(
        "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,detector_fingerprint)
         SELECT ?1,?2,?3,?4,?5,?6,?7,COALESCE(MAX(attempt_n),0)+1,'queued',?8,?9
         FROM check_runs WHERE task_id=?2 AND rev=?3 AND gen=?4 AND subject_key=?6 AND check_id=?7",
        params![id,scope.task,scope.rev,scope.r#gen,scope.attempt_id,subject_key,check_id,encode_json(command)?,detector_fingerprint],
    ));
    Ok(id)
}

fn read_check_work(conn: &Connection, task: &str) -> Result<Option<TaskCheckWork>> {
    let sql = format!("SELECT t.result {READY_CHECK} AND t.id=?1");
    let raw: Option<String> = db!(conn.query_row(&sql, [task], |row| row.get(0)).optional());
    let Some(raw) = raw else { return Ok(None) };
    let result: TaskResult = decode(&raw)?;
    let (scope, check_run_ids, workflow_rev) = match &result {
        TaskResult::Change {
            scope,
            check_run_ids,
            workflow_rev,
            ..
        }
        | TaskResult::NoChange {
            scope,
            check_run_ids,
            workflow_rev,
            ..
        } => (scope, check_run_ids, *workflow_rev),
        TaskResult::Report { .. } => {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "A report has no CheckRun",
            ));
        }
    };
    let step = match check_run_ids {
        None => match captured_result_issue(conn, scope)? {
            Some((true, detail)) => TaskCheckStep::Rejected(detail),
            Some((false, detail)) => TaskCheckStep::Missing(detail),
            None => TaskCheckStep::Missing(
                "The frozen Task result has no required check set.".to_owned(),
            ),
        },
        Some(ids) if ids.is_empty() => TaskCheckStep::Empty,
        Some(ids) => read_required_run(conn, scope, ids, workflow_rev, false)?,
    };
    Ok(Some(TaskCheckWork { result, step }))
}

pub(super) fn captured_result_issue(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<(bool, String)>> {
    Ok(db!(conn
        .query_row(
            "SELECT COALESCE(json_extract(e.data,'$.verification_rejected'),0),json_extract(e.data,'$.detail')
         FROM tasks t JOIN events e ON e.seq>t.done_seq
         WHERE t.id=?1 AND e.source='daemon' AND e.kind IN ('task.result_change','task.result_no_change')
           AND json_extract(e.data,'$.submission_seq')=t.done_seq
           AND json_extract(e.data,'$.scope.op_id')=?2
           AND json_extract(e.data,'$.scope.attempt_id')=?3
           AND json_extract(e.data,'$.scope.rev')=?4 AND json_extract(e.data,'$.scope.gen')=?5
           AND json_extract(e.data,'$.scope.task')=t.id
           AND json_extract(e.data,'$.detail') IS NOT NULL",
            params![
                scope.task,
                scope.op_id,
                scope.attempt_id,
                scope.rev,
                scope.r#gen
            ],
            |row| Ok((row.get(0)?,row.get(1)?)),
        )
        .optional()))
}

fn read_required_run(
    conn: &Connection,
    scope: &CommandScope,
    ids: &[String],
    workflow_rev: i64,
    integration: bool,
) -> Result<TaskCheckStep> {
    let mut statement = db!(conn.prepare_cached(
        "SELECT check_id,subject_key,command,status,output_digest,local_receipt,reason FROM check_runs
         WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5"
    ));
    let mut next = None;
    let mut pending = 0;
    for id in ids {
        let row = db!(statement
            .query_row(
                params![id, scope.task, scope.rev, scope.r#gen, scope.attempt_id],
                |row| Ok((
                    row.get::<_, String>(0)?,
                    row.get(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, Option<String>>(6)?
                )),
            )
            .optional());
        let Some((check_id, subject_key, command, status, output_digest, local_receipt, reason)) =
            row
        else {
            return Ok(TaskCheckStep::Missing(format!(
                "Required CheckRun {id} is missing."
            )));
        };
        match status.as_str() {
            "passed" if output_digest.as_deref().is_some_and(valid_output_digest) => {}
            "queued" | "running" => {
                pending += 1;
                if next.is_none() {
                    let workflow = workflow_at_revision(conn, workflow_rev)?.ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "CheckRun workflow revision is missing",
                        )
                    })?;
                    let definition = workflow.checks.get(&check_id);
                    next = Some(TaskCheckRun {
                        id: id.clone(),
                        shared_cargo: definition
                            .is_some_and(|check| check.exclusive.as_deref() == Some("cargo")),
                        evidence: definition.and_then(|check| check.evidence),
                        check_id,
                        subject_key,
                        command: decode(&command)?,
                        running: status == "running",
                        local_receipt: local_receipt.as_deref().map(decode).transpose()?,
                        output_limit: workflow.limits.check_output_max_mib * 1024 * 1024,
                        last: false,
                    });
                }
            }
            "superseded"
                if let Some(prior) =
                    reason.as_deref().and_then(|r| r.strip_prefix("duplicate:")) =>
            {
                return Ok(TaskCheckStep::Rejected(format!(
                    "Unchanged candidate and inputs for failed CheckRun {prior}."
                )));
            }
            "failed" if integration => {
                return Ok(TaskCheckStep::Rejected(format!(
                    "Required CheckRun {id} failed."
                )));
            }
            "error" if integration => {
                return Ok(TaskCheckStep::Missing(match reason {
                    Some(reason) if !reason.is_empty() => {
                        format!("Required CheckRun {id} ended without passing evidence. {reason}")
                    }
                    _ => format!("Required CheckRun {id} ended without passing evidence."),
                }));
            }
            _ => {
                return Ok(TaskCheckStep::Missing(format!(
                    "Required CheckRun {id} has no usable passing evidence."
                )));
            }
        }
    }
    Ok(match next {
        Some(mut run) => {
            run.last = pending == 1;
            TaskCheckStep::Run(run)
        }
        None if integration => TaskCheckStep::Empty,
        None => TaskCheckStep::Missing(
            "Required CheckRuns finished without a Task settlement.".to_owned(),
        ),
    })
}

fn local_retry_range(
    retry: &LocalSecretScanRetry,
) -> Result<(&CommandScope, &String, &String, &String)> {
    match &retry.result {
        TaskResult::Change {
            scope,
            base,
            tree,
            commit,
            ..
        } => Ok((scope, base, tree, commit)),
        _ => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Secret scan has no change result",
        )),
    }
}

fn read_local_secret_scan_retry_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<LocalSecretScanRetry>> {
    let row: Option<(String, String, String)> = db!(conn
        .query_row(
            &format!("SELECT r.id,r.command,r.reason {LOCAL_SCAN_RETRY} AND r.status='queued' AND r.task_id=?1"),
            [task],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    let Some((id, frozen, reason)) = row else {
        return Ok(None);
    };
    let state = load_task_execution_state_on(conn, task)?;
    let Some((result, input)) = local_secret_scan_hold_on(conn, &state, &reason)? else {
        return Ok(None);
    };
    Ok(
        (encode_json(&result)? == frozen).then_some(LocalSecretScanRetry {
            id,
            result,
            input,
            reason,
        }),
    )
}

fn require_scan_authority(
    tx: &Transaction<'_>,
    launch: &ScanLaunch,
    key: &SecretScanKey,
    publication: bool,
) -> Result<()> {
    let current = match launch {
        ScanLaunch::Retry(retry) => !publication && local_scan_retry_is_current_on(tx, retry, key)?,
        ScanLaunch::First { id, scope } => {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            scan_scope_is_ready_on(tx, &state, scope, key)?
                && db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM check_runs WHERE id=?1 AND task_id=?2
                            AND rev=?3 AND gen=?4 AND attempt_id=?5 AND status='running'
                            AND check_id='secret_scan' AND command=?6 AND reason IS NULL)",
                    params![
                        id,
                        scope.task,
                        scope.rev,
                        scope.r#gen,
                        scope.attempt_id,
                        encode_json(key)?
                    ],
                    |row| row.get::<_, bool>(0),
                ))
        }
    };
    if !current {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Scanner authority changed before spawn",
        ));
    }

    Ok(())
}

fn local_scan_retry_is_current_on(
    conn: &Connection,
    retry: &LocalSecretScanRetry,
    key: &SecretScanKey,
) -> Result<bool> {
    let (scope, _, _, _) = local_retry_range(retry)?;
    let state = load_task_execution_state_on(conn, &scope.task)?;
    if !local_scan_retry_authorized_on(conn, &state, retry, scope)? {
        return Ok(false);
    }
    Ok(db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM check_runs WHERE id=?1 AND task_id=?2
            AND status='running' AND check_id='secret_scan' AND command=?3)",
        params![retry.id, scope.task, encode_json(key)?],
        |row| row.get(0),
    )))
}

fn local_scan_retry_authorized_on(
    conn: &Connection,
    state: &core::TaskExecutionState,
    retry: &LocalSecretScanRetry,
    scope: &CommandScope,
) -> Result<bool> {
    Ok(local_secret_scan_hold_on(conn, state, &retry.reason)?
        .is_some_and(|(result, input)| result == retry.result && input == retry.input)
        && local_scan_retry_ack_current_on(conn, retry, scope)?)
}

fn local_scan_retry_ack_current_on(
    conn: &Connection,
    retry: &LocalSecretScanRetry,
    scope: &CommandScope,
) -> Result<bool> {
    let sql = format!("SELECT EXISTS(SELECT 1 {LOCAL_SCAN_RETRY} AND r.id=?1 AND r.task_id=?2)");
    Ok(db!(conn.query_row(
        &sql,
        params![retry.id, scope.task],
        |row| row.get(0)
    )))
}

/// An Owner admission reserves one existing CheckRun; no hold is cleared
/// here and no scanner may run before the admission is acknowledged.
pub(crate) fn reserve_local_secret_scan_retry_tx(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    reason: &str,
    owner_operation: &str,
) -> Result<()> {
    let Some((result, _)) = local_secret_scan_hold_on(tx, state, reason)? else {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "This hold does not retain a proven local secret scan subject",
        ));
    };
    let TaskResult::Change { scope, .. } = &result else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Secret scan has no change result",
        ));
    };
    let frozen = encode_json(&result)?;
    let restoring = super::tasks::task_control_replay_active(tx)?;
    // A later control can invalidate an unstarted reservation without
    // converting an earlier running scanner into confirmed process exit.
    db!(tx.execute(
        "UPDATE check_runs AS stale SET status='superseded'
         WHERE stale.task_id=?1 AND stale.rev=?2 AND stale.gen=?3 AND stale.attempt_id=?4
           AND stale.check_id='secret_scan' AND stale.id GLOB 'secret-scan-retry-*'
           AND stale.status='queued'
           AND (stale.command<>?5 OR stale.reason<>?6 OR EXISTS (
               SELECT 1 FROM task_admissions old JOIN task_admissions later
                  ON later.task_id=old.task_id AND later.control_seq>old.control_seq
               WHERE old.task_id=stale.task_id AND stale.id='secret-scan-retry-'||old.id
                 AND later.method IN ('task.stop','task.cancel','task.edit')
           ))",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            frozen,
            reason
        ],
    ));
    let unsettled = db!(tx.query_row(
        "SELECT EXISTS (
           SELECT 1 FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3 AND attempt_id=?4 AND
             ((check_id='secret_scan' AND status IN ('queued','running')
                 AND NOT (?5 AND reason IS 'restore_custody_unknown'))
              OR (local_receipt IS NOT NULL AND (
                    json_extract(local_receipt,'$.cleanup_pending')=1
                    OR (json_extract(local_receipt,'$.armed')=1
                        AND json_type(local_receipt,'$.completed') IS NOT 'object')
              )))
         )",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            restoring
        ],
        |row| row.get::<_, bool>(0),
    ));
    if unsettled {
        return Err(Error::new(
            ErrorCode::Busy,
            "A previous CheckRun is still pending or its process custody is unresolved",
        ));
    }
    let subject =
        core::task_revision_digest(format!("owner-secret-scan-retry/v1\n{frozen}").as_bytes());
    let run = format!("secret-scan-retry-{owner_operation}");
    // Replaying an admitted command cannot establish whether its former
    // scanner started or ended after the restored SQLite image.
    let (status, recorded_reason) = if restoring {
        ("running", "restore_custody_unknown")
    } else {
        ("queued", reason)
    };
    db!(tx.execute(
        "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,reason)
         SELECT ?1,?2,?3,?4,?5,?6,'secret_scan',COALESCE(MAX(attempt_n),0)+1,?9,?7,?8
         FROM check_runs WHERE task_id=?2 AND rev=?3 AND gen=?4 AND subject_key=?6 AND check_id='secret_scan'",
        params![run,scope.task,scope.rev,scope.r#gen,scope.attempt_id,subject,frozen,recorded_reason,status],
    ));
    Ok(())
}

fn arm_check_receipt(receipt: &mut TaskCheckReceipt) -> Result<()> {
    if receipt.armed || receipt.completed.is_some() {
        return Err(Error::new(
            ErrorCode::CustodyUnproven,
            "CheckRun is already armed or complete",
        ));
    }
    receipt.armed = true;
    Ok(())
}

fn record_check_process(receipt: &mut TaskCheckReceipt, process: &ProcessIdentity) -> Result<()> {
    if !receipt.armed
        || receipt.process.is_some()
        || (!cfg!(windows) && receipt.boot_id != process.host_boot_id)
    {
        return Err(Error::new(
            ErrorCode::CustodyUnproven,
            "CheckRun process identity changed",
        ));
    }
    receipt.process = Some(process.clone());
    Ok(())
}

fn write_check_receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    subject: &str,
    update: impl FnOnce(&mut TaskCheckReceipt) -> Result<()>,
) -> Result<()> {
    let raw: String = db!(tx.query_row(
        "SELECT local_receipt FROM check_runs WHERE id=?1 AND subject_key=?2
             AND status IN ('running','superseded')",
        params![id, subject],
        |row| row.get(0),
    ));
    let mut receipt = decode(&raw)?;
    update(&mut receipt)?;
    db!(tx.execute(
        "UPDATE check_runs SET local_receipt=?3 WHERE id=?1 AND subject_key=?2",
        params![id, subject, encode_json(&receipt)?]
    ));
    Ok(())
}

fn same_check(current: &TaskCheckRun, run: &TaskCheckRun) -> bool {
    current.id == run.id && current.subject_key == run.subject_key
}

fn scope_is_current(state: &core::TaskExecutionState, scope: &CommandScope) -> bool {
    state.rev == scope.rev
        && state
            .current_attempt
            .as_ref()
            .is_some_and(|attempt| scope.validate_for(attempt).is_ok())
}
/// Normalized evidence returned by the read-only forge adapter. Raw forge
/// output and credential-bearing URLs are outside this receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalCiState {
    Missing,
    Pending,
    Failed,
    Passed,
    Unreadable,
    WrongProducer,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExternalCiObservation {
    pub state: ExternalCiState,
    pub native_id: Option<u64>,
    pub producer_id: Option<u64>,
    pub result: Option<String>,
}

impl ExternalCiObservation {
    pub fn unreadable() -> Self {
        Self {
            state: ExternalCiState::Unreadable,
            native_id: None,
            producer_id: None,
            result: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct ExternalCiScope {
    pub step_id: String,
    pub workflow_rev: i64,
    pub transport_digest: String,
    pub github_repository: String,
    pub expected_repository_id: Option<u64>,
    pub base: String,
    pub tree: String,
    pub outgoing_oid: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ExternalCiReceipt {
    subject: ExternalCiScope,
    check: eliot_core::api::ExternalCiCheck,
    deadline_at: i64,
    next_probe_at: i64,
    observed_at: Option<i64>,
    repository_id: Option<u64>,
    observation: Option<ExternalCiObservation>,
}

pub(super) struct ExternalCiProgress {
    pub next_probe_at: i64,
    pub state: ExternalCiState,
    pub finding: Option<String>,
}

type ExternalCiRequirements = std::collections::BTreeMap<String, eliot_core::api::ExternalCiCheck>;
type ExternalCiObservations = std::collections::BTreeMap<String, ExternalCiObservation>;

impl ExternalCiProgress {
    pub(super) fn terminal(&self, _now: i64) -> bool {
        self.state == ExternalCiState::Failed
    }
}

pub(super) fn close_external_ci_tx(
    tx: &Transaction<'_>,
    task: &str,
    step: &str,
    now: i64,
    _expired: bool,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE check_runs SET status=CASE
            WHEN json_extract(ci_receipt,'$.observation.state') IN ('missing','wrong_producer') THEN 'failed'
            ELSE 'superseded' END,
         reason=NULL, finished_at=?3
         WHERE task_id=?1 AND status='queued' AND json_extract(ci_receipt,'$.subject.step_id')=?2",
        params![task, step, now],
    ));
    Ok(())
}

pub(super) fn prepare_external_ci_tx(
    tx: &Transaction<'_>,
    author: &CommandScope,
    scope: &ExternalCiScope,
    requirements: &ExternalCiRequirements,
    deadline_at: i64,
    now: i64,
) -> Result<ExternalCiProgress> {
    db!(tx.execute(
        "UPDATE check_runs SET status='superseded',finished_at=?4
         WHERE task_id=?1 AND status='queued' AND json_extract(ci_receipt,'$.subject.step_id')=?2
           AND json_extract(ci_receipt,'$.subject.workflow_rev')<>?3",
        params![author.task, scope.step_id, scope.workflow_rev, now],
    ));
    let mut rows = Vec::with_capacity(requirements.len());
    for (key, check) in requirements {
        let row = match external_ci_on(tx, author, scope, key, check)? {
            Some((_, status, receipt)) => (key, status, receipt),
            None => (
                key,
                String::new(),
                new_ci_receipt(scope, check, deadline_at, now),
            ),
        };
        rows.push(row);
    }
    let progress =
        external_ci_progress(rows.iter().map(|(_, _, row)| row), &scope.outgoing_oid, now)?;
    if progress.next_probe_at <= now && !progress.terminal(now) {
        for (key, status, previous) in rows {
            if status == "queued" {
                continue;
            }
            let receipt = new_ci_receipt(scope, &previous.check, previous.deadline_at, now);
            db!(tx.execute(
                "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command,ci_receipt)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,1 + COALESCE((SELECT MAX(attempt_n) FROM check_runs
                     WHERE task_id=?2 AND rev=?3 AND gen=?4 AND subject_key=?6 AND check_id=?7),0),'queued',?8,?9)",
                params![ulid::Ulid::generate().to_string(), author.task, author.rev, author.r#gen, author.attempt_id,
                    ci_subject_key(scope, &receipt.check)?, key, encode_json(&json!({"source":"ci"}))?, encode_json(&receipt)?],
            ));
        }
    }
    Ok(progress)
}

fn new_ci_receipt(
    scope: &ExternalCiScope,
    check: &eliot_core::api::ExternalCiCheck,
    _deadline_at: i64,
    now: i64,
) -> ExternalCiReceipt {
    ExternalCiReceipt {
        subject: scope.clone(),
        check: check.clone(),
        deadline_at: i64::MAX,
        next_probe_at: now,
        observed_at: None,
        repository_id: None,
        observation: None,
    }
}

pub(super) fn settle_external_ci_tx(
    tx: &Transaction<'_>,
    author: &CommandScope,
    scope: &ExternalCiScope,
    requirements: &ExternalCiRequirements,
    repo_and_results: (Option<u64>, &ExternalCiObservations),
    recovery_ms: i64,
    now: i64,
) -> Result<ExternalCiProgress> {
    let mut rows = Vec::with_capacity(requirements.len());
    let repository = repo_and_results.0.filter(|id| {
        *id > 0
            && scope
                .expected_repository_id
                .is_none_or(|expected| *id == expected)
    });
    for (key, check) in requirements {
        let (id, status, mut receipt) = external_ci_on(tx, author, scope, key, check)?
            .ok_or_else(|| ci_stale("The CI observation has no committed CheckRun intent"))?;
        if status != "queued" {
            return Err(ci_stale(
                "The CI observation belongs to an already settled CheckRun",
            ));
        }
        let observation = repo_and_results
            .1
            .get(key)
            .filter(|_| repository.is_some())
            .cloned()
            .unwrap_or_else(ExternalCiObservation::unreadable);
        if observation.state == ExternalCiState::Passed && !ci_positive(&observation, check) {
            return Err(ci_stale(
                "Passing CI result differs from the required identity or producer",
            ));
        }
        let status = match observation.state {
            ExternalCiState::Passed => "passed",
            ExternalCiState::Failed => "failed",
            _ => "queued",
        };
        let finding = ci_finding(check, &observation, &scope.outgoing_oid);
        receipt.repository_id = repository;
        receipt.observed_at = Some(now);
        receipt.next_probe_at = now.saturating_add(recovery_ms);
        receipt.observation = Some(observation);
        db!(tx.execute(
            "UPDATE check_runs SET status=?2,ci_receipt=?3,findings=?4,reason=NULL,
               finished_at=CASE WHEN ?2='queued' THEN NULL ELSE ?5 END
             WHERE id=?1 AND ci_receipt IS NOT NULL AND status='queued'",
            params![id, status, encode_json(&receipt)?, finding, now],
        ));
        rows.push(receipt);
    }
    external_ci_progress(rows.iter(), &scope.outgoing_oid, now)
}

#[derive(serde::Serialize)]
pub(super) struct ExternalCiAdmission {
    pub id: String,
    repository_id: Option<u64>,
    native_id: Option<u64>,
    producer_id: Option<u64>,
}

pub(super) fn passing_external_ci_on(
    conn: &Connection,
    author: &CommandScope,
    scope: &ExternalCiScope,
    requirements: &ExternalCiRequirements,
    observed_at: Option<i64>,
) -> Result<Vec<ExternalCiAdmission>> {
    requirements
        .iter()
        .map(|(key, check)| {
            let (id, status, receipt) = external_ci_on(conn, author, scope, key, check)?
                .ok_or_else(|| ci_stale("Required external CI receipt is missing"))?;
            if status != "passed"
                || observed_at.is_some_and(|at| receipt.observed_at != Some(at))
                || !receipt.repository_id.is_some_and(|id| {
                    id > 0
                        && scope
                            .expected_repository_id
                            .is_none_or(|expected| id == expected)
                })
                || !receipt
                    .observation
                    .as_ref()
                    .is_some_and(|result| ci_positive(result, check))
            {
                return Err(ci_stale(
                    "Required external CI is not passing for the prepared OID",
                ));
            }
            Ok(ExternalCiAdmission {
                id,
                repository_id: receipt.repository_id,
                native_id: receipt
                    .observation
                    .as_ref()
                    .and_then(|observation| observation.native_id),
                producer_id: receipt
                    .observation
                    .and_then(|observation| observation.producer_id),
            })
        })
        .collect()
}

fn external_ci_on(
    conn: &Connection,
    author: &CommandScope,
    scope: &ExternalCiScope,
    key: &str,
    check: &eliot_core::api::ExternalCiCheck,
) -> Result<Option<(String, String, ExternalCiReceipt)>> {
    let row: Option<(String, String, String)> = db!(conn.query_row(
        "SELECT id,status,ci_receipt FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3
         AND attempt_id=?4 AND subject_key=?5 AND check_id=?6 AND status<>'superseded' AND ci_receipt IS NOT NULL
         ORDER BY attempt_n DESC LIMIT 1",
        params![author.task,author.rev,author.r#gen,author.attempt_id,ci_subject_key(scope,check)?,key],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).optional());
    row.map(|(id, status, raw)| {
        let receipt: ExternalCiReceipt = serde_json::from_str(&raw)
            .map_err(|_| ci_stale("Malformed CheckRun external CI receipt"))?;
        if receipt.subject != *scope || receipt.check != *check {
            return Err(ci_stale(
                "CheckRun external CI receipt differs from its subject",
            ));
        }
        Ok((id, status, receipt))
    })
    .transpose()
}

fn ci_subject_key(
    scope: &ExternalCiScope,
    check: &eliot_core::api::ExternalCiCheck,
) -> Result<String> {
    let value = encode_json(&(scope, check))?;
    Ok(eliot_core::task_revision_digest(value.as_bytes()))
}

fn ci_positive(
    observation: &ExternalCiObservation,
    check: &eliot_core::api::ExternalCiCheck,
) -> bool {
    observation.state == ExternalCiState::Passed
        && observation.result.as_deref() == Some("success")
        && observation.native_id.is_some_and(|id| id > 0)
        && check
            .producer_id
            .is_none_or(|expected| observation.producer_id == Some(expected))
}

fn external_ci_progress<'a>(
    rows: impl Iterator<Item = &'a ExternalCiReceipt> + Clone,
    oid: &str,
    now: i64,
) -> Result<ExternalCiProgress> {
    use ExternalCiState::*;
    fn severity(state: ExternalCiState) -> u8 {
        match state {
            Failed => 6,
            WrongProducer => 5,
            Unreadable => 4,
            Missing => 3,
            Pending => 2,
            Passed => 1,
        }
    }
    if rows.clone().next().is_none() {
        return Err(ci_stale("CI policy has no requirements"));
    }
    let next_probe_at = rows
        .clone()
        .map(|row| row.next_probe_at)
        .max()
        .unwrap_or(now);
    let worst = rows
        .max_by_key(|row| {
            severity(
                row.observation
                    .as_ref()
                    .map_or(Pending, |observation| observation.state),
            )
        })
        .ok_or_else(|| ci_stale("CI policy has no requirements"))?;
    let state = worst
        .observation
        .as_ref()
        .map_or(Pending, |observation| observation.state);
    let finding = worst
        .observation
        .as_ref()
        .and_then(|obs| ci_finding(&worst.check, obs, oid));
    Ok(ExternalCiProgress {
        next_probe_at,
        state,
        finding,
    })
}

fn ci_finding(
    check: &eliot_core::api::ExternalCiCheck,
    observation: &ExternalCiObservation,
    oid: &str,
) -> Option<String> {
    match observation.state {
        ExternalCiState::Failed => Some(format!(
            "Inspect and rerun external CI '{}' for {oid}. GitHub reported {} (result {}).",
            check.name,
            observation.result.as_deref().unwrap_or("failure"),
            observation.native_id.unwrap_or_default()
        )),
        ExternalCiState::Missing => Some(format!(
            "Required external CI '{}' is missing for {oid}.",
            check.name
        )),
        ExternalCiState::WrongProducer => Some(format!(
            "Check the external CI producer configured for '{}' and rerun it for {oid}.",
            check.name
        )),
        _ => None,
    }
}

pub(super) fn ci_stale(message: &str) -> Error {
    Error::new(ErrorCode::BadState, message).with_where("publication.admission.external_ci")
}

#[cfg(test)]
#[test]
fn repeated_check_diagnosis_uses_distinct_candidates_and_exact_failure_evidence() {
    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut store = Store::open(&root.join("eliot.db")).unwrap();
    let mut workflow = core::api::WorkflowDefinition::default();
    workflow.gate.claim = "owner".into();
    workflow.checks.insert(
        "verify".into(),
        core::api::CheckDefinition {
            run: "check".into(),
            gate: "merge".into(),
            artifact: "subject.commit".into(),
            exclusive: None,
            evidence: None,
        },
    );
    store
        .bootstrap_definitions(Some(&workflow), None, false, None)
        .unwrap();
    let tx = store.connection.transaction().unwrap();
    let binding = serde_json::json!({
        "route_id":"fixture","routes_rev":1,"harness":core::api::SUPPORTED_HARNESSES[0],
        "verified_version":"1","model":"fixture","account_id":"fixture",
        "process_profile_id":"fixture","process_profile_rev":"fixture",
    });
    tx.execute_batch(
        "INSERT INTO tasks(id,rev,status,gen,request,scope,kind,mode,review,depends,
             budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,
             created_at,updated_at,current_attempt_id)
         VALUES ('fixture',1,'checking',1,'{}','[]','change','direct',0,'[]',
             'fixture',1,1,0,'{}',1,1,'executor');",
    )
    .unwrap();
    tx.execute(
        "UPDATE tasks SET counters=?1 WHERE id='fixture'",
        [super::tasks::initial_task_counters().unwrap()],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
             budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
         VALUES ('fixture',1,'executor',1,'executor',1,'parked','spent','observed',0,?1,1,1)",
        [binding.to_string()],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,
           native_scope,native_ref,stop_proof_json,updated_at)
         VALUES ('fixture',1,'executor','task','fixture','fixture','{}',1)",
        [],
    )
    .unwrap();
    tx.commit().unwrap();
    let receipt = TaskCheckReceipt {
        job_id: "fixture".into(),
        boot_id: "fixture".into(),
        deadline_at: i64::MAX,
        cargo_cache_key: None,
        failure_series: None,
        cleanup_pending: false,
        armed: false,
        detached_worker: false,
        process: None,
        completed: None,
    };
    let command = ProjectPolicyCheck {
        argv: vec!["check".into()],
        deadline_ms: None,
        check_timeout_retry_safe: false,
        at_turn_end: None,
    };
    let mut selected = Vec::new();
    for (n, submission, commit, env) in [
        (1, "done-a", "a", "f"),
        (2, "done-b", "b", "e"),
        (3, "done-c", "c", "e"),
    ] {
        // Native continuation and the next submission are fixtures. Each
        // check still freezes and settles through the production Store paths.
        let tx = store.connection.transaction().unwrap();
        tx.execute_batch(
            "UPDATE tasks SET status='checking',held_reason=NULL WHERE id='fixture';
             UPDATE task_attempts SET status='parked' WHERE attempt_id='executor';
             UPDATE task_attempt_custody SET stop_proof_json='{}' WHERE attempt_id='executor';
             UPDATE task_runtime_intents SET state='applied',source_state='closed'
               WHERE attempt_id='executor' AND kind='start' AND state='planned';",
        )
        .unwrap();
        let scope = CommandScope {
            task: "fixture".into(),
            rev: 1,
            r#gen: 1,
            attempt_id: "executor".into(),
            op_id: submission.into(),
        };
        let id = format!("{submission}-verify");
        let result = TaskResult::Change {
            scope: scope.clone(),
            base: "0".repeat(40),
            tree: commit.repeat(40),
            commit: commit.repeat(40),
            workflow_rev: 1,
            check_run_ids: Some(vec![id.clone()]),
            check_run_id: None,
            secret_scan: None,
        };
        tx.execute(
            "UPDATE tasks SET result=?1 WHERE id='fixture'",
            [encode_json(&result).unwrap()],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,attempt_n,status,command)
             VALUES (?1,'fixture',1,1,'executor',?2,'verify',1,'queued',?3)",
            params![id,commit,encode_json(&command).unwrap()],
        ).unwrap();
        let mut run = TaskCheckRun {
            id,
            check_id: "verify".into(),
            subject_key: commit.into(),
            command: command.clone(),
            running: false,
            local_receipt: None,
            output_limit: 1024,
            shared_cargo: false,
            evidence: None,
            last: true,
        };
        tx.commit().unwrap();
        assert!(
            store
                .begin_task_check(
                    "fixture",
                    &mut run,
                    &commit.repeat(64),
                    &env.repeat(64),
                    receipt.clone(),
                    n * 10,
                )
                .unwrap()
        );
        let tx = store.connection.transaction().unwrap();
        let digest = "d".repeat(64);
        let prior = prior_matching_check_failure_on(&tx, &run, 7, Some(&digest)).unwrap();
        assert_eq!(prior.as_deref(), (n == 3).then_some("done-b-verify"));
        if n == 3 {
            let original = run
                .local_receipt
                .as_mut()
                .unwrap()
                .failure_series
                .as_mut()
                .unwrap();
            original.submission_id = "done-b".into();
            assert_eq!(
                prior_matching_check_failure_on(&tx, &run, 7, Some(&digest)).unwrap(),
                None
            );
            run.local_receipt
                .as_mut()
                .unwrap()
                .failure_series
                .as_mut()
                .unwrap()
                .submission_id = submission.into();
        }
        assert_eq!(
            prior_matching_check_failure_on(&tx, &run, 8, Some(&digest)).unwrap(),
            None
        );
        assert_eq!(
            prior_matching_check_failure_on(&tx, &run, 7, Some(&"c".repeat(64))).unwrap(),
            None
        );
        tx.commit().unwrap();
        let outcome = TaskCheckOutcome::Failed {
            exit_code: 7,
            findings: "same required verification failure".into(),
            output_digest: Some(digest),
        };
        let events = store
            .settle_task_check("fixture", Some((&run, outcome.clone())), None, n * 10 + 1)
            .unwrap();
        let red = events
            .iter()
            .find(|event| event.kind == "task.checks_red")
            .unwrap();
        let state = load_task_execution_state_on(&store.connection, "fixture").unwrap();
        assert_eq!(
            state.status,
            if n == 3 {
                TaskStatus::Held
            } else {
                TaskStatus::Running
            }
        );
        assert_eq!(state.current_attempt.unwrap().id, "executor");
        if n == 3 {
            assert_eq!(red.data["prior_check_run_id"], "done-b-verify");
            assert_eq!(
                events
                    .iter()
                    .filter(|event| event.kind == "task.analysis_requested")
                    .count(),
                1
            );
            assert!(store.task_analysis_subject("fixture").unwrap().is_some());
        } else {
            assert!(red.data.get("prior_check_run_id").is_none());
            assert!(store.task_analysis_subject("fixture").unwrap().is_none());
        }
        assert!(
            store
                .settle_task_check("fixture", Some((&run, outcome)), None, n * 10 + 2)
                .unwrap()
                .is_empty()
        );
        selected.push(run.subject_key);
    }
    assert_ne!(selected[1], selected[2]);
    drop(store);
    temp.close().unwrap();
}

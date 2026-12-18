//! The local execution and receipt path shared by both Task check phases.

use super::{Router, now_ms};
use crate::git_actions::task_publication::{self, PublicationGit};
use crate::git_integration::{boot_id, sender_closed};

#[cfg(windows)]
pub(crate) mod worker;
use crate::rpc_latency::StoreChecks as _;
use crate::scripts::process::{
    CheckProcessLease, CheckProcessOwner, ProcessCapture, ProcessFailure, ProcessLease,
    ProcessOutcome, TASK_BASE_ENV, run_check_process,
};
use eliot_core::api::CheckEvidence;
use eliot_core::{Error, ErrorCode, Result};
#[cfg(any(windows, target_os = "linux"))]
use eliot_plugin::sync::LockExt;
use eliot_store::{Store, TaskCheckOutcome, TaskCheckReceipt, TaskCheckRun};
use sha2::{Digest, Sha256};
use std::{num::NonZeroU64, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{OwnedMutexGuard, watch};

pub(super) enum CheckPhase<'a> {
    Initial(&'a str),
    Rebuild(&'a str),
}

pub(super) struct FrozenCheckInput<'a> {
    pub(super) checkout: &'a str,
    pub(super) common_dir: &'a str,
    pub(super) base: &'a str,
    pub(super) tree: &'a str,
    pub(super) commit: &'a str,
}

struct CargoCheckTarget {
    key: String,
    path: PathBuf,
    permit: Arc<OwnedMutexGuard<()>>,
}

impl CargoCheckTarget {
    async fn prepare(&self) -> Result<()> {
        let path = self.path.clone();
        let permit = self.permit.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            task_publication::prepare_check_cargo_target(&path)
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::WorkerTaskFailed,
                "Cargo check target preparation worker stopped",
            )
        })?
    }
}

impl Router {
    pub(super) fn check_process_lease(&self, owner: CheckProcessOwner) -> ProcessLease {
        ProcessLease::Check(CheckProcessLease {
            store: self.inner.store.clone(),
            data_root: self.inner.data_root.clone(),
            secrets: self.inner.secrets.clone(),
            owner,
        })
    }

    pub(super) async fn execute_frozen_check(
        &self,
        phase: CheckPhase<'_>,
        run: &mut TaskCheckRun,
        input: FrozenCheckInput<'_>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<TaskCheckOutcome>> {
        if run.running {
            return self.recover_frozen_check(run).await;
        }
        // Defer through the caller's retry path before arming the CheckRun.
        // An empty successful result would immediately requeue Task work.
        if let Some(detail) = self
            .disk_reserve_blocker(Some(std::path::Path::new(input.checkout)))
            .await?
        {
            return Err(Error::new(ErrorCode::InsufficientDiskSpace, detail));
        }
        let root = &self.inner.data_root;
        let cargo = if run.shared_cargo {
            let key = eliot_core::api::inference::sha256_hex(
                eliot_core::workspace_path_key(input.common_dir).as_bytes(),
            );
            let target = self.lock_check_cargo_target(key).await?;
            let mut store = self.inner.store.admission().await;
            if store.cargo_check_target_has_writer(&target.key)? {
                store.set_check_custody_wait(&run.id, true, now_ms())?;
                return match phase {
                    CheckPhase::Initial(_) => Err(Error::new(
                        ErrorCode::CustodyUnproven,
                        "Cargo check target still has an unsettled writer",
                    )),
                    CheckPhase::Rebuild(_) => Ok(None),
                };
            }
            store.set_check_custody_wait(&run.id, false, now_ms())?;
            Some(target)
        } else {
            None
        };
        let job_id = ulid::Ulid::generate().to_string();
        let mut environment = PublicationGit::check_process_environment(
            root,
            &job_id,
            cargo.as_ref().map(|target| target.path.as_path()),
        )?;
        environment.set(TASK_BASE_ENV, input.base);
        let now = now_ms();
        let receipt = TaskCheckReceipt {
            job_id,
            boot_id: boot_id()?,
            deadline_at: i64::MAX,
            cargo_cache_key: cargo.as_ref().map(|target| target.key.clone()),
            cleanup_pending: true,
            armed: false,
            detached_worker: cfg!(windows),
            process: None,
            completed: None,
        };
        let environment_digest = environment.digest();
        {
            let (mut store, _admission) = self.lock_after_task_controls(false).await?;
            match phase {
                CheckPhase::Initial(task) => {
                    if !store.begin_task_check(
                        task,
                        run,
                        &environment_digest,
                        receipt.clone(),
                        now,
                    )? {
                        return Ok(None);
                    }
                }
                CheckPhase::Rebuild(step) => {
                    let Some(key) = store.begin_integration_check(
                        step,
                        run,
                        &environment_digest,
                        &receipt,
                        now,
                    )?
                    else {
                        return Ok(None);
                    };
                    run.subject_key = key;
                    run.local_receipt = Some(Box::new(receipt.clone()));
                }
            }
        }
        run.running = true;
        #[cfg(windows)]
        {
            self.execute_detached_check(
                phase,
                run,
                input,
                shutdown,
                cargo.as_ref(),
                environment_digest,
            )
            .await
        }
        #[cfg(not(windows))]
        {
            self.execute_inline_check(phase, run, input, shutdown, cargo.as_ref(), environment)
                .await
        }
    }

    #[cfg(not(windows))]
    async fn execute_inline_check(
        &self,
        phase: CheckPhase<'_>,
        run: &TaskCheckRun,
        input: FrozenCheckInput<'_>,
        shutdown: watch::Receiver<bool>,
        cargo: Option<&CargoCheckTarget>,
        environment: crate::scripts::process::LocalProcessEnvironment,
    ) -> Result<Option<TaskCheckOutcome>> {
        let receipt = run.local_receipt.as_deref().ok_or_else(missing_receipt)?;
        let policy = self.secret_policy_snapshot();
        let root = &self.inner.data_root;
        let outcome: Result<Option<TaskCheckOutcome>> = async {
            if policy.contains_value(&serde_json::json!(run.command.argv)) {
                return Ok(Some(TaskCheckOutcome::Error(
                    "The check command contains a known credential.".to_owned(),
                )));
            }
            if let Some(cargo) = cargo {
                cargo.prepare().await?;
            }
            let checkout = PublicationGit::prepare_check_checkout(
                root,
                &receipt.job_id,
                (input.checkout, input.common_dir),
                input.base,
                input.tree,
                input.commit,
                shutdown.clone(),
            )
            .await?;
            let (program, args) = run.command.argv.split_first().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "The frozen check command has no executable",
                )
            })?;
            let mut command = environment.command(program);
            command.args(args).current_dir(checkout.check_worktree()?);
            let (cancel, cancellation) = watch::channel(*shutdown.borrow());
            let (stall_tx, mut stall_rx) = tokio::sync::mpsc::channel(1);
            let execution = run_check_process(
                command,
                Vec::new(),
                policy.clone(),
                cancellation,
                Some(self.check_process_lease(CheckProcessOwner::Policy(Arc::new(run.clone())))),
                Some(stall_tx),
            );
            let monitor = self
                .watch_check_authority(shutdown.clone(), |store| store.task_check_is_current(run));
            tokio::pin!(execution);
            tokio::pin!(monitor);
            let result = loop {
                tokio::select! {
                    result = &mut execution => break result,
                    () = &mut monitor => {
                        cancel.send_replace(true);
                        break execution.await;
                    }
                    stalled = stall_rx.recv() => {
                        if let Some(evidence) = stalled {
                            let id = run.id.clone();
                            let check_id = run.check_id.clone();
                            let _ = self
                                .inner
                                .store
                                .record_task_check_stall(
                                    &id,
                                    &check_id,
                                    evidence.quiet_ms,
                                    evidence.cpu_time_ns,
                                    evidence.read_bytes,
                                    evidence.written_bytes,
                                    evidence.output_bytes,
                                )
                                .await;
                        }
                    }
                }
            };
            let _ = self.inner.store.clear_task_check_stall(&run.id).await;
            let stopping = *shutdown.borrow();
            let capture = match classify_check_run(
                result,
                stopping,
                matches!(phase, CheckPhase::Initial(_)),
                run,
                &policy,
            ) {
                Ok(capture) => capture,
                Err(outcome) => return Ok(outcome),
            };
            checkout
                .verify_check_checkout(input.base, input.tree, input.commit)
                .await?;
            retain_check_output(root, receipt, run, capture, &policy).map(Some)
        }
        .await;
        match outcome {
            Ok(Some(outcome)) => self.finish_frozen_check(run, receipt, outcome, cargo).await,
            Ok(None) => self.recover_check_outcome(run, cargo).await,
            Err(error) => {
                let outcome = TaskCheckOutcome::Error(policy.redact_bounded(&error.message, 4096));
                self.finish_frozen_check(run, receipt, outcome, cargo).await
            }
        }
    }

    fn cargo_target_path_and_lock(
        &self,
        key: &str,
    ) -> Result<(PathBuf, Arc<tokio::sync::Mutex<()>>)> {
        let path = task_publication::check_cargo_target(&self.inner.data_root, key)?;
        let target_path = path.to_str().ok_or_else(|| {
            Error::new(ErrorCode::Invalid, "Cargo check target path is not UTF-8")
        })?;
        let lock = self.inner.workspaces.check_lock(target_path);
        Ok((path, lock))
    }

    async fn lock_check_cargo_target(&self, key: String) -> Result<CargoCheckTarget> {
        let (path, lock) = self.cargo_target_path_and_lock(&key)?;
        let permit = Arc::new(lock.lock_owned().await);
        Ok(CargoCheckTarget { key, path, permit })
    }

    /// Explicit Owner maintenance only. A busy or uncertain writer is not a
    /// candidate; the normal runner and cleanup share the same target lock.
    #[cfg(any(windows, target_os = "linux"))]
    pub(super) async fn maintain_check_cargo_targets(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        if tokio::time::Instant::now() >= deadline {
            return Ok(());
        }
        const MAX_ENTRIES_PER_PASS: usize = 64;
        let cursor = Arc::clone(
            &self
                .inner
                .automatic_cleanup
                .lock_recover()
                .check_cargo_targets,
        );
        let policy = self.secret_policy_snapshot();
        let mut remaining = MAX_ENTRIES_PER_PASS;
        while remaining > 0 && tokio::time::Instant::now() < deadline {
            let root = self.inner.data_root.clone();
            let cursor = cursor.clone();
            let (target, budget) = tokio::task::spawn_blocking(move || {
                let mut cursor = match cursor.try_lock() {
                    Ok(cursor) => cursor,
                    Err(std::sync::TryLockError::WouldBlock) => {
                        return Ok::<_, Error>((None, remaining));
                    }
                    Err(std::sync::TryLockError::Poisoned(cursor)) => cursor.into_inner(),
                };
                let target = cursor.next(&root, deadline.into_std(), &mut remaining)?;
                Ok::<_, Error>((target, remaining))
            })
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::WorkerTaskFailed,
                    "Cargo cache inventory worker stopped",
                )
            })??;
            remaining = budget;
            let Some((key, root_identity)) = target else {
                break;
            };
            let (path, lock) = self.cargo_target_path_and_lock(&key)?;
            let Ok(permit) = lock.try_lock_owned() else {
                continue;
            };
            let Ok(has_writer) = tokio::time::timeout_at(
                deadline,
                self.read_snapshot(move |store| store.cargo_check_target_has_writer(&key)),
            )
            .await
            else {
                break;
            };
            if has_writer? {
                continue;
            }
            // Keep custody until the blocking operation settles even if the
            // caller cancels its wait for maintenance.run.
            let result = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                task_publication::maintain_check_cargo_target(
                    &path,
                    &root_identity,
                    deadline.into_std(),
                )
            })
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::WorkerTaskFailed,
                    "Cargo cache cleanup worker stopped",
                )
            })?;
            if let Err(error) = result {
                crate::logging::record(
                    &policy,
                    "daemon.check_cargo_maintenance_failed",
                    &[("code", error.code.as_str())],
                    None,
                );
            }
        }
        Ok(())
    }

    pub(super) async fn watch_check_authority(
        &self,
        mut shutdown: watch::Receiver<bool>,
        current: impl Fn(&Store) -> Result<bool>,
    ) {
        let mut events = self.inner.bus.subscribe();
        let mut probes = tokio::time::interval(Duration::from_secs(1));
        probes.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => return,
                event = events.recv() => {
                    if event.is_ok_and(|event| !event.kind.starts_with("task.")) {
                        continue;
                    }
                }
                _ = probes.tick() => {}
            }
            if !matches!(self.inner.store.read(&current), Ok(true)) {
                return;
            }
        }
    }

    pub(super) async fn recover_frozen_check(
        &self,
        run: &TaskCheckRun,
    ) -> Result<Option<TaskCheckOutcome>> {
        let saved = self
            .inner
            .store
            .read(|snapshot| snapshot.local_check_receipt(run))?;
        let cargo = match saved.and_then(|receipt| receipt.cargo_cache_key) {
            Some(key) => Some(self.lock_check_cargo_target(key).await?),
            None => None,
        };
        self.recover_check_outcome(run, cargo.as_ref()).await
    }

    async fn recover_check_outcome(
        &self,
        run: &TaskCheckRun,
        cargo: Option<&CargoCheckTarget>,
    ) -> Result<Option<TaskCheckOutcome>> {
        let saved = self
            .inner
            .store
            .read(|snapshot| snapshot.local_check_receipt(run))?;
        if let Some(receipt) = saved {
            if let Some(outcome) = receipt.completed.clone() {
                return self
                    .release_check_resources(run, &receipt, outcome, cargo)
                    .await;
            }
            #[cfg(windows)]
            if receipt.detached_worker {
                self.observe_detached_check(run, &receipt).await?;
            }
            let permit = cargo.map(|target| target.permit.clone());
            if matches!(self.check_writer_stopped(&receipt, permit).await, Ok(true)) {
                #[cfg(windows)]
                let worker_result = if receipt.detached_worker && receipt.armed {
                    match self.read_detached_check_result(run, &receipt) {
                        Ok(result) => result,
                        Err(error) => Some(TaskCheckOutcome::Error(*error.message)),
                    }
                } else {
                    None
                };
                #[cfg(not(windows))]
                let worker_result: Option<TaskCheckOutcome> = None;
                let settled = {
                    let mut store = self.inner.store.admission().await;
                    if let Some(current) = store.local_check_receipt(run)?
                        && same_check_writer(&receipt, &current)
                    {
                        let outcome = if let Some(outcome) = current.completed.clone() {
                            outcome
                        } else {
                            let outcome =
                                if worker_result.is_some() && store.task_check_is_current(run)? {
                                    worker_result
                                } else {
                                    None
                                }
                                .unwrap_or_else(TaskCheckOutcome::interrupted_without_receipt);
                            store.record_local_check_outcome(run, outcome.clone(), now_ms())?;
                            outcome
                        };
                        Some((current, outcome))
                    } else {
                        None
                    }
                };
                if let Some((current, outcome)) = settled {
                    return self
                        .release_check_resources(run, &current, outcome, cargo)
                        .await;
                }
            }
        }
        self.inner
            .store
            .set_check_custody_wait(&run.id, true)
            .await?;
        Ok(None)
    }

    async fn finish_frozen_check(
        &self,
        run: &TaskCheckRun,
        receipt: &TaskCheckReceipt,
        outcome: TaskCheckOutcome,
        cargo: Option<&CargoCheckTarget>,
    ) -> Result<Option<TaskCheckOutcome>> {
        self.inner
            .store
            .record_local_check_outcome(run, outcome.clone())
            .await?;
        self.release_check_resources(run, receipt, outcome, cargo)
            .await
    }

    async fn release_check_resources(
        &self,
        run: &TaskCheckRun,
        receipt: &TaskCheckReceipt,
        outcome: TaskCheckOutcome,
        cargo: Option<&CargoCheckTarget>,
    ) -> Result<Option<TaskCheckOutcome>> {
        let root = self.inner.data_root.clone();
        let job = receipt.job_id.clone();
        let released = async {
            tokio::task::spawn_blocking(move || {
                task_publication::cleanup_check_checkout(&root, &job)
            })
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::WorkerTaskFailed,
                    "Check scratch cleanup worker stopped",
                )
            })??;
            if let Some(cargo) = cargo
                && self
                    .inner
                    .store
                    .read(|snapshot| snapshot.cargo_check_target_has_writer(&cargo.key))?
            {
                return Err(Error::new(
                    ErrorCode::CustodyUnproven,
                    "Cargo check target still has an unsettled writer",
                ));
            }
            Ok(())
        }
        .await;
        let mut store = self.inner.store.admission().await;
        if let Err(error) = released {
            let detail = self
                .secret_policy_snapshot()
                .redact_bounded(&error.message, 2048);
            store.set_check_cleanup_wait(run, &detail, now_ms())?;
            return Ok(None);
        }
        store.finish_local_check_cleanup(run)?;
        store.set_check_custody_wait(&run.id, false, now_ms())?;
        Ok(Some(outcome))
    }

    #[cfg(windows)]
    pub(crate) async fn force_detached_checks(&self) -> Result<()> {
        let mut after = String::new();
        loop {
            let page = self
                .read_snapshot(move |store| store.detached_check_shutdown_receipts(&after, 64))
                .await?;
            let Some((last, _)) = page.last() else {
                return Ok(());
            };
            after = last.clone();
            // Force has already closed admission. Old receipts can only
            // settle, never be rebound to another worker under this job ID.
            let mut jobs = tokio::task::JoinSet::new();
            for (id, receipt) in page {
                jobs.spawn_blocking(move || (id, check_writer_stopped_now(&receipt)));
            }
            while let Some(outcome) = jobs.join_next().await {
                let (id, result) = outcome.map_err(|_| {
                    Error::new(
                        ErrorCode::WorkerTaskFailed,
                        "Check shutdown custody worker failed",
                    )
                })?;
                if !matches!(result, Ok(true)) {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.check_stop_unconfirmed",
                        &[("check_run", &id)],
                        result.err().as_ref(),
                    );
                }
            }
        }
    }

    pub(super) async fn check_writer_stopped(
        &self,
        receipt: &TaskCheckReceipt,
        cargo_permit: Option<Arc<OwnedMutexGuard<()>>>,
    ) -> Result<bool> {
        ulid::Ulid::from_string(&receipt.job_id)
            .map_err(|_| Error::new(ErrorCode::CustodyUnproven, "Invalid check writer job"))?;
        // This is a logical key in the existing lock inventory, not a
        // directory opened or created on disk.
        let key = self
            .inner
            .data_root
            .join(".check-writer-custody")
            .join(&receipt.job_id);
        let key = key.to_str().ok_or_else(|| {
            Error::new(
                ErrorCode::CustodyUnproven,
                "Check writer job key is not UTF-8",
            )
        })?;
        let lane = self.inner.workspaces.check_lock(key);
        let Ok(job_permit) = lane.try_lock_owned() else {
            return Ok(false);
        };
        blocking_check_writer_stopped(receipt.clone(), job_permit, cargo_permit).await
    }
}

fn same_check_writer(left: &TaskCheckReceipt, right: &TaskCheckReceipt) -> bool {
    left.job_id == right.job_id
        && left.boot_id == right.boot_id
        && left.armed == right.armed
        && left.detached_worker == right.detached_worker
        && left.process == right.process
        && left.cargo_cache_key == right.cargo_cache_key
        && left.deadline_at == right.deadline_at
}

async fn blocking_check_writer_stopped(
    receipt: TaskCheckReceipt,
    job_permit: OwnedMutexGuard<()>,
    cargo_permit: Option<Arc<OwnedMutexGuard<()>>>,
) -> Result<bool> {
    tokio::task::spawn_blocking(move || {
        // Keep both permits through readback even if the async recovery
        // worker is stopped while the OS call is in flight.
        let _job_permit = job_permit;
        let _cargo_permit = cargo_permit;
        check_writer_stopped_now(&receipt)
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Unknown, "Check writer custody worker stopped"))?
}

fn check_writer_stopped_now(receipt: &TaskCheckReceipt) -> Result<bool> {
    if receipt.detached_worker && receipt.armed && receipt.process.is_none() {
        return Err(Error::new(
            ErrorCode::CustodyUnproven,
            "Detached CheckRun has no process identity",
        ));
    }
    let observed = || {
        sender_closed(
            &receipt.job_id,
            &receipt.boot_id,
            receipt.armed,
            receipt.process.as_ref(),
        )
    };
    if observed()? {
        return Ok(true);
    }
    #[cfg(windows)]
    {
        let name = crate::platform::custody::agent_custody_name("integration", &receipt.job_id, 1);
        if receipt.detached_worker {
            // A worker can be stopped between identity commit and joining its
            // Job. Kill its exact recorded birth even if the Job did not exist.
            if let Some(process) = &receipt.process {
                crate::platform::windows::terminate_recorded_process(
                    process.pid,
                    process.start_time,
                )?;
            }
        }
        crate::platform::windows::terminate_named_generation_job(&name)?;
    }
    #[cfg(target_os = "linux")]
    if let Some(process) = &receipt.process
        && boot_id()? == receipt.boot_id
        && eliot_client::platform::linux_process::recorded_process_alive(
            process.pid,
            process.start_time,
        )?
    {
        crate::platform::unix::terminate_recorded_task_group(process.pid, process.start_time)?;
    }
    observed()
}

fn missing_receipt() -> Error {
    Error::new(ErrorCode::SourceIntegrity, "CheckRun has no local receipt")
}

fn classify_check_run(
    result: ProcessOutcome,
    stopping: bool,
    initial: bool,
    run: &TaskCheckRun,
    policy: &eliot_core::SecretPolicy,
) -> std::result::Result<ProcessCapture, Option<TaskCheckOutcome>> {
    let error = match result {
        ProcessOutcome::Completed(capture)
        | ProcessOutcome::Failed {
            reason: ProcessFailure::Exit,
            capture: Some(capture),
        } if capture.custody_proven() => return Ok(capture),
        ProcessOutcome::Completed(_)
        | ProcessOutcome::Unknown {
            quiescent: false, ..
        } => return Err(None),
        ProcessOutcome::ProgramUnrunnable(error) if initial => TaskCheckOutcome::Rejected(format!(
            "Required check {} cannot start. {}",
            run.check_id,
            policy.redact_bounded(&error.message, 4096),
        )),
        ProcessOutcome::NotSpawned(error) | ProcessOutcome::ProgramUnrunnable(error) => {
            TaskCheckOutcome::Error(policy.redact_bounded(&error.message, 4096))
        }
        ProcessOutcome::Failed {
            reason: ProcessFailure::Cancelled,
            ..
        } if stopping => {
            return Err(None);
        }
        ProcessOutcome::Unknown { reason, .. } => TaskCheckOutcome::Error(format!(
            "Check outcome unavailable: {}",
            reason.stable_code(),
        )),
        ProcessOutcome::Failed { reason, .. } => {
            TaskCheckOutcome::Error(format!("Check execution ended: {reason:?}"))
        }
    };
    Err(Some(error))
}

fn retain_check_output(
    root: &std::path::Path,
    receipt: &TaskCheckReceipt,
    run: &TaskCheckRun,
    capture: ProcessCapture,
    policy: &eliot_core::SecretPolicy,
) -> Result<TaskCheckOutcome> {
    let incomplete = || {
        Error::new(
            ErrorCode::SourceIntegrity,
            "The check has no complete, bounded output evidence",
        )
    };
    let stderr = capture
        .check_stderr
        .as_deref()
        .filter(|_| capture.stdout_complete)
        .ok_or_else(incomplete)?;
    let stdout =
        policy.redact_text(std::str::from_utf8(&capture.stdout).map_err(|_| incomplete())?);
    let stderr = policy.redact_text(std::str::from_utf8(stderr).map_err(|_| incomplete())?);
    if stdout.len().saturating_add(stderr.len()) as u64 > run.output_limit {
        return Err(incomplete());
    }
    task_publication::write_check_output(
        root,
        &receipt.job_id,
        stdout.as_bytes(),
        stderr.as_bytes(),
    )?;
    let mut digest = Sha256::new();
    digest.update(b"eliot-task-check-output-v1\0");
    for stream in [&stdout, &stderr] {
        digest.update((stream.len() as u64).to_le_bytes());
        digest.update(stream.as_bytes());
    }
    let output_digest = Some(
        digest
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    );
    Ok(match capture.status.code() {
        Some(0) => {
            let cargo_tests_passed = match run.evidence {
                Some(CheckEvidence::CargoTests) => {
                    let Some(passed) = cargo_tests_passed(&stdout) else {
                        return Ok(TaskCheckOutcome::Error(
                            "The required Cargo check did not report a passing test. Use the plain libtest summary and run at least one test.".to_owned(),
                        ));
                    };
                    Some(passed)
                }
                None => None,
            };
            TaskCheckOutcome::Passed {
                output_digest,
                cargo_tests_passed,
            }
        }
        Some(exit_code) if stdout.is_empty() && stderr.is_empty() => {
            let executable = capture.check_executable.as_deref().unwrap_or("unavailable");
            let requested = run.command.argv.first().map_or("missing", String::as_str);
            TaskCheckOutcome::Error(policy.redact_bounded(
                &format!(
                    "Required check {} exited with status {} (code {exit_code}) without stdout or stderr; resolved executable: {executable:?}; requested program: {requested:?}. Verify the executable and environment; there are no findings for the executor to address.",
                    run.check_id, capture.status
                ),
                4096,
            ))
        }
        Some(exit_code) => {
            let tail = |text: &str| text.ceil_char_boundary(text.len().saturating_sub(2048));
            let findings = format!(
                "[stdout]\n{}\n[stderr]\n{}",
                &stdout[tail(&stdout)..],
                &stderr[tail(&stderr)..]
            );
            TaskCheckOutcome::Failed {
                exit_code,
                findings,
                output_digest,
            }
        }
        None => TaskCheckOutcome::Error("The check exited without an exit code.".to_owned()),
    })
}

fn cargo_tests_passed(stdout: &str) -> Option<NonZeroU64> {
    stdout.lines().find_map(|line| {
        let counts = line.strip_prefix("test result: ok. ")?;
        let (passed, _) = counts.split_once(" passed; 0 failed;")?;
        passed.parse().ok()
    })
}

#[cfg(all(test, windows))]
#[tokio::test]
#[ignore = "requires the built CLI in SWARM_CHECK_WORKER_TEST_EXE"]
async fn detached_check_stop_before_bootstrap_eof() {
    use std::process::Stdio;

    let exe = std::env::var_os("SWARM_CHECK_WORKER_TEST_EXE").expect("exact built swarm.exe");
    let boot = boot_id().unwrap();
    let mut command = crate::scripts::process::local_process_command(exe).unwrap();
    command
        .arg(worker::CHECK_WORKER_ARG)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let (mut child, identity) = crate::platform::windows::runtime::spawn_detached(command, &boot)
        .map_err(crate::platform::custody::AgentSpawnError::into_error)
        .unwrap();
    let bootstrap = child.stdin.take().expect("open bootstrap, no EOF");
    let receipt = TaskCheckReceipt {
        job_id: ulid::Ulid::generate().to_string(),
        boot_id: boot,
        deadline_at: now_ms() + 10_000,
        cargo_cache_key: None,
        cleanup_pending: false,
        armed: true,
        detached_worker: true,
        process: Some(identity),
        completed: None,
    };

    // Keep stdin open so the real worker cannot join its Job or start a check.
    // Exercise the same process-exit path used for Stop and forced shutdown.
    let before = child.try_wait();
    let stopped = check_writer_stopped_now(&receipt);
    let exit = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    if !matches!(exit, Ok(Ok(_))) {
        let _ = child.kill().await;
    }
    drop(bootstrap);
    assert!(before.unwrap().is_none(), "worker exited before Stop");
    assert!(stopped.unwrap(), "exact recorded worker was not closed");
    assert!(!exit.unwrap().unwrap().success(), "worker exited without Stop");
}

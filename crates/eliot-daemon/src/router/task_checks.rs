//! Local execution shared by both Task check phases.

use super::{Router, now_ms};
use crate::git_actions::task_publication::{self, PublicationGit};
use crate::scripts::process::{
    ProcessCapture, ProcessFailure, ProcessLease, ProcessOutcome, run_check_process,
    wait_for_cancellation,
};
use eliot_core::api::CheckEvidence;
use eliot_core::{Error, ErrorCode, Result};
use eliot_store::{TaskCheckOutcome, TaskCheckReceipt, TaskCheckRun};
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
    pub(super) async fn execute_frozen_check(
        &self,
        phase: CheckPhase<'_>,
        run: &mut TaskCheckRun,
        input: FrozenCheckInput<'_>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<Option<TaskCheckOutcome>> {
        if let Some(detail) = self
            .disk_reserve_blocker(Some(std::path::Path::new(input.checkout)))
            .await?
        {
            return Err(Error::new(ErrorCode::InsufficientDiskSpace, detail));
        }
        let root = &self.inner.data_root;
        let cargo = if run.shared_cargo {
            let key = eliot_core::api::sha256_hex(
                eliot_core::workspace_path_key(input.common_dir).as_bytes(),
            );
            // The target mutex is FIFO. Initial waiters already ahead of a
            // rebuild yield the permit, then join behind it.
            let priority = self
                .inner
                .workspaces
                .check_lock(&format!(".integration-cargo/{key}"));
            let rebuild = match phase {
                CheckPhase::Rebuild(_) => Some(priority.lock().await),
                CheckPhase::Initial(_) => None,
            };
            let target = loop {
                let target = self.lock_check_cargo_target(key.clone()).await?;
                if rebuild.is_some() || priority.try_lock().is_ok() {
                    break target;
                }
                drop(target);
                drop(priority.lock().await);
            };
            drop(rebuild);
            let mut store = self.inner.store.admission().await;
            if store.read()?.cargo_check_target_has_writer(&target.key)? {
                store.write(|s, now| s.set_check_custody_wait(&run.id, true, now))?;
                return match phase {
                    CheckPhase::Initial(_) => Err(Error::new(
                        ErrorCode::CustodyUnproven,
                        "Cargo check target still has an unsettled writer",
                    )),
                    CheckPhase::Rebuild(_) => Ok(None),
                };
            }
            store.write(|s, now| s.set_check_custody_wait(&run.id, false, now))?;
            Some(target)
        } else {
            None
        };
        let job_id = ulid::Ulid::generate().to_string();
        let (environment, diagnostic_digest) = PublicationGit::check_process_environment(
            root,
            &job_id,
            cargo.as_ref().map(|target| target.path.as_path()),
            input.base,
        )?;
        let now = now_ms();
        let mut receipt = TaskCheckReceipt {
            job_id,
            cargo_cache_key: cargo.as_ref().map(|target| target.key.clone()),
            failure_series: None,
            cleanup_pending: true,
            process: None,
            completed: None,
        };
        let environment_digest = environment.digest();
        {
            let mut store = self.inner.store.control_admission().await;
            match phase {
                CheckPhase::Initial(task) => {
                    if !store.write(|s, _| {
                        s.begin_task_check(
                            task,
                            run,
                            &environment_digest,
                            &diagnostic_digest,
                            receipt.clone(),
                            now,
                        )
                    })? {
                        return Ok(None);
                    }
                }
                CheckPhase::Rebuild(step) => {
                    let Some(key) = store.write(|s, _| {
                        s.begin_integration_check(
                            step,
                            run,
                            &environment_digest,
                            &diagnostic_digest,
                            &mut receipt,
                            now,
                        )
                    })?
                    else {
                        return Ok(None);
                    };
                    run.subject_key = key;
                    run.local_receipt = Some(Box::new(receipt.clone()));
                }
            }
        }
        let policy = self.secret_policy_snapshot();
        let checked: Result<Option<TaskCheckOutcome>> = async {
            if policy.contains_value(&serde_json::json!(run.command.argv)) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "The check command contains a known credential.",
                ));
            }
            if let Some(cargo) = &cargo {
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
            let (program, args) = run
                .command
                .argv
                .split_first()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "The check command is empty."))?;
            let mut command = environment.command(program);
            command.args(args).current_dir(checkout.check_worktree()?);
            if !self.inner.store.read(|s| s.task_check_is_current(run))? {
                return Ok(None);
            }
            let (cancel, stop) = watch::channel(false);
            let (stall_tx, mut stalls) = tokio::sync::mpsc::channel(1);
            let execution = run_check_process(
                command,
                Vec::new(),
                policy.clone(),
                stop,
                Some(ProcessLease::Check {
                    output_limit: run.output_limit,
                    #[cfg(target_os = "linux")]
                    store: self.inner.store.clone(),
                    #[cfg(target_os = "linux")]
                    run: Box::new(run.clone()),
                }),
                Some(stall_tx),
            );
            tokio::pin!(execution);
            let observe = async {
                let period = Duration::from_secs(1);
                let mut tick =
                    tokio::time::interval_at(tokio::time::Instant::now() + period, period);
                loop {
                    tokio::select! {
                        Some(stall) = stalls.recv() => {
                            self.inner.store.write(|s, now| s.record_task_check_stall(&run.id, &run.check_id, stall.quiet_ms, stall.cpu_time_ns,
                                stall.read_bytes, stall.written_bytes, stall.output_bytes, now))?;
                        }
                        _ = wait_for_cancellation(&mut shutdown) => return Ok(()),
                        _ = tick.tick() => {
                            if !self.inner.store.read(|s| s.task_check_is_current(run))? {
                                return Ok(());
                            }
                        }
                    }
                }
            };
            let result = tokio::select! {
                result = &mut execution => result,
                stopped = observe => {
                    cancel.send_replace(true);
                    execution.await;
                    return stopped.map(|()| None);
                }
            };
            let capture = match classify_check_run(
                result,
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
            retain_check_output(root, &receipt, run, capture, &policy).map(Some)
        }
        .await;
        // Leave an interrupted run to the normal running/superseded dispatcher.
        // It releases the checkout after the process group is gone.
        if *shutdown.borrow() || shutdown.has_changed().is_err() {
            return Ok(None);
        }
        let Some(outcome) = checked.unwrap_or_else(|error| {
            Some(TaskCheckOutcome::Error(
                policy.redact_bounded(&error.message, 4096),
            ))
        }) else {
            return Ok(None);
        };
        self.inner
            .store
            .write(|s, _| s.record_local_check_outcome(run, outcome.clone()))?;
        self.release_check_resources(run, &receipt).await?;
        Ok(Some(outcome))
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

    pub(super) fn idle_check_targets(&self, cutoff: Option<i64>) -> Result<Vec<(String, PathBuf)>> {
        let root = self.inner.data_root.join("task-check-target");
        let mut items = Vec::new();
        let Ok(entries) = std::fs::read_dir(&root) else {
            return Ok(items);
        };
        let store = self.inner.store.readers().snapshot()?;
        for entry in entries.flatten() {
            let Ok(key) = entry.file_name().into_string() else {
                continue;
            };
            let Ok(m) = entry.metadata() else { continue };
            if !m.is_dir()
                || crate::platform::is_reparse_point(&m)
                || !eliot_core::is_lowercase_hex(&key, 64)
            {
                continue;
            }
            if let Some(before) = cutoff
                && m.modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .is_none_or(|age| age.as_millis() >= before as u128)
            {
                continue;
            }
            if !store.cargo_check_target_has_writer(&key)? {
                items.push((key, entry.path()));
            }
        }
        Ok(items)
    }

    pub(super) async fn remove_check_target(&self, key: &str) -> Result<()> {
        let (path, lock) = self.cargo_target_path_and_lock(key)?;
        let busy = || Error::new(ErrorCode::Busy, "check target is in use");
        let permit = lock.try_lock_owned().map_err(|_| busy())?;
        if self
            .inner
            .store
            .read(|s| s.cargo_check_target_has_writer(key))?
        {
            return Err(busy());
        }
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            crate::platform::script_file::cleanup::remove_dir_all(
                path.parent().expect("cache root"),
                &path,
            )
        })
        .await
        .map_err(|e| Error::new(ErrorCode::Internal, e.to_string()))?
        .map_err(|e| Error::new(ErrorCode::PlatformIo, e.to_string()))
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(super) async fn maintain_check_cargo_targets(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        let cutoff = now_ms().saturating_sub(crate::common::parse_positive_duration_ms(
            &config.auto_cleanup_after,
        )?);
        for (key, _) in self.idle_check_targets(Some(cutoff))? {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            let _ = self.remove_check_target(&key).await;
        }
        Ok(())
    }

    pub(super) async fn recover_frozen_check(
        &self,
        run: &TaskCheckRun,
    ) -> Result<Option<TaskCheckOutcome>> {
        let receipt = run.local_receipt.as_deref().ok_or_else(missing_receipt)?;
        let _cargo = match &receipt.cargo_cache_key {
            Some(key) => Some(self.lock_check_cargo_target(key.clone()).await?),
            None => None,
        };
        if receipt.completed.is_none()
            && let Some(process) = &receipt.process
        {
            // Linux process groups, unlike kill-on-close Jobs, can survive the daemon.
            #[cfg(target_os = "linux")]
            if crate::platform::exact_process_alive(process)? {
                let group = crate::platform::unix::capture_process_group_identity(process.pid)?;
                if group.identity()? == *process {
                    crate::platform::unix::terminate_process_group(&group)?;
                }
            }
            #[cfg(windows)]
            if crate::platform::exact_process_alive(process)? {
                crate::platform::windows::terminate_recorded_process(
                    process.pid,
                    process.start_time,
                )?;
            }
            if !crate::git_integration::sender_closed(
                &receipt.job_id,
                &process.host_boot_id,
                true,
                Some(process),
            )? {
                self.inner
                    .store
                    .write(|s, now| s.set_check_custody_wait(&run.id, true, now))?;
                return Err(Error::new(
                    ErrorCode::CustodyUnproven,
                    "Waiting for the check process group to exit",
                ));
            }
        }
        self.release_check_resources(run, receipt).await?;
        Ok(receipt.completed.clone())
    }

    async fn release_check_resources(
        &self,
        run: &TaskCheckRun,
        receipt: &TaskCheckReceipt,
    ) -> Result<()> {
        let root = self.inner.data_root.clone();
        let job = receipt.job_id.clone();
        let released = tokio::task::spawn_blocking(move || {
            task_publication::cleanup_check_checkout(&root, &job)
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::WorkerTaskFailed,
                "Check scratch cleanup worker stopped",
            )
        })?;
        let mut store = self.inner.store.admission().await;
        if let Err(error) = released {
            let detail = self
                .secret_policy_snapshot()
                .redact_bounded(&error.message, 2048);
            store.write(|s, now| s.set_check_cleanup_wait(run, &detail, now))?;
            return Err(Error::new(ErrorCode::CustodyUnproven, detail));
        }
        store.write(|s, now| s.finish_local_check_cleanup(run, now))
    }
}

fn missing_receipt() -> Error {
    Error::new(ErrorCode::SourceIntegrity, "CheckRun has no local receipt")
}

fn classify_check_run(
    result: ProcessOutcome,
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
    let output_digest = Some(eliot_core::hex_digest(&digest.finalize()));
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

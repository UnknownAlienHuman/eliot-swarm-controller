//! Local execution shared by both Task check phases.

use super::{Router, now_ms};
use crate::git_actions::task_publication::{self, PublicationGit};
use crate::scripts::process::{
    ProcessCapture, ProcessFailure, ProcessLease, ProcessOutcome, run_check_process,
};
use eliot_core::api::CheckEvidence;
use eliot_core::{Error, ErrorCode, Result};
use eliot_store::{CheckJob, TaskCheckOutcome, TaskCheckRun};
use std::{num::NonZeroU32, path::PathBuf, sync::Arc};
use tokio::sync::{OwnedMutexGuard, watch};

pub(super) enum CheckPhase<'a> {
    Initial,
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
    _permit: OwnedMutexGuard<()>,
}

impl Router {
    pub(super) async fn execute_frozen_check(
        &self,
        phase: CheckPhase<'_>,
        run: &TaskCheckRun,
        input: FrozenCheckInput<'_>,
        shutdown: watch::Receiver<bool>,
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
                CheckPhase::Initial => None,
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
            // Only Linux can have a surviving writer outside this daemon's mutex.
            #[cfg(target_os = "linux")]
            if self
                .inner
                .store
                .read(|s| s.cargo_check_target_has_writer(&key))?
            {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "Cargo check target still has an unsettled writer",
                ));
            }
            Some(target)
        } else {
            None
        };
        let job = CheckJob {
            id: ulid::Ulid::generate().to_string(),
            cargo_target: cargo.as_ref().map(|target| target.key.clone()),
            process: None,
        };
        let started = self
            .inner
            .store
            .control_admission()
            .await
            .write(|s, now| match phase {
                CheckPhase::Initial => s.begin_task_check(run, &job, now),
                CheckPhase::Rebuild(step) => s.begin_integration_check(step, run, &job, now),
            })?;
        if !started {
            return Ok(None);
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
                task_publication::prepare_check_cargo_target(&cargo.path)?;
            }
            let checkout = PublicationGit::prepare_check_checkout(
                root,
                &job.id,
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
            let target = cargo.as_ref().map(|c| c.path.as_path());
            let mut command = PublicationGit::check_command(program, root, &job.id, target, input.base)?;
            command.args(args).current_dir(checkout.check_worktree()?);
            if !self.inner.store.read(|s| s.task_check_is_current(run))? {
                return Ok(None);
            }
            let lease = ProcessLease::Check { store: self.inner.store.clone(), run: Box::new(run.clone()) };
            let result = run_check_process(command, Vec::new(), policy.clone(), shutdown.clone(), Some(lease), None).await;
            use ProcessOutcome::*;
            let capture = match result {
                Completed(capture) | Failed { reason: ProcessFailure::Exit, capture: Some(capture) } => capture,
                Unknown { quiescent: false, .. } | Failed { reason: ProcessFailure::Cancelled, .. } => return Ok(None),
                ProgramUnrunnable(error) if matches!(phase, CheckPhase::Initial) => {
                    let detail = format!("Required check {} cannot start {program}: {}", run.check_id, error.message);
                    return Ok(Some(TaskCheckOutcome::Rejected(policy.redact_bounded(&detail, 4096))));
                }
                NotSpawned(error) | ProgramUnrunnable(error) => return Err(error),
                Unknown { reason, .. } => return Err(Error::new(ErrorCode::Failed, reason)),
                Failed { reason: ProcessFailure::OutputLimit, .. } => {
                    let mib = run.output_limit / 1024 / 1024;
                    return Err(Error::new(ErrorCode::OutputTooLarge,
                        format!("Check {} stopped: stdout and stderr exceeded the {mib} MiB output limit.", run.check_id)));
                }
                Failed { reason, .. } => return Err(Error::new(ErrorCode::Failed, format!("Check stopped: {reason:?}"))),
            };
            checkout
                .verify_check_checkout(input.base, input.tree, input.commit)
                .await?;
            retain_check_output(root, &job.id, run, capture, &policy).map(Some)
        }
        .await;
        if *shutdown.borrow() || shutdown.has_changed().is_err() {
            return Ok(None);
        }
        let outcome = match checked {
            Ok(None) => return Ok(None),
            Ok(Some(outcome)) => outcome,
            Err(error) => TaskCheckOutcome::Error(policy.redact_bounded(&error.message, 4096)),
        };
        self.cleanup_check(&job.id).await?;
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
        Ok(CargoCheckTarget {
            key,
            path,
            _permit: lock.lock_owned().await,
        })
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

    pub(super) async fn recover_frozen_check(&self, id: &str, job: &CheckJob) -> Result<()> {
        let _cargo = match &job.cargo_target {
            Some(key) => Some(self.lock_check_cargo_target(key.clone()).await?),
            None => None,
        };
        // Windows kills the Job when the daemon exits. Linux groups can survive.
        #[cfg(target_os = "linux")]
        if let Some(process) = &job.process {
            stop_check_group(&job.id, process)
                .await
                .map_err(|e| e.with_code(ErrorCode::Busy))?;
        }
        self.cleanup_check(&job.id).await?;
        self.inner
            .store
            .write(|s, now| s.interrupt_task_check(id, now))
    }

    async fn cleanup_check(&self, id: &str) -> Result<()> {
        let root = self.inner.data_root.clone();
        let job = id.to_owned();
        tokio::task::spawn_blocking(move || task_publication::cleanup_check_checkout(&root, &job))
            .await
            .map_err(|e| Error::new(ErrorCode::Busy, e.to_string()))?
            .map_err(|e| e.with_code(ErrorCode::Busy))
    }
}

#[cfg(target_os = "linux")]
async fn stop_check_group(job: &str, process: &eliot_core::ProcessIdentity) -> Result<()> {
    use tokio::time::{Duration, Instant};
    if crate::platform::exact_process_alive(process)? {
        let group = crate::platform::unix::capture_process_group_identity(process.pid)?;
        if group.identity()? == *process {
            crate::platform::unix::terminate_process_group(&group)?;
        }
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while !crate::git_integration::sender_closed(job, &process.host_boot_id, true, Some(process))? {
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::new(
                ErrorCode::Busy,
                "Check process group is still running",
            ));
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "Bounded wait for the killed check group."
        )]
        tokio::time::sleep((deadline - now).min(Duration::from_millis(50))).await;
    }
    Ok(())
}

fn retain_check_output(
    root: &std::path::Path,
    job_id: &str,
    run: &TaskCheckRun,
    capture: ProcessCapture,
    policy: &eliot_core::SecretPolicy,
) -> Result<TaskCheckOutcome> {
    let redact = |bytes: &[u8]| policy.redact_text(&String::from_utf8_lossy(bytes));
    let stdout = redact(&capture.stdout);
    let stderr = redact(
        capture
            .check_stderr
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::ProcessPipes, "Check stderr was not captured"))?,
    );
    task_publication::write_check_output(root, job_id, stdout.as_bytes(), stderr.as_bytes())?;
    Ok(match capture.status.code() {
        Some(0) if run.evidence == Some(CheckEvidence::CargoTests) => {
            match cargo_tests_passed(&stdout) {
                Some(n) => TaskCheckOutcome::Passed(Some(n)),
                None => TaskCheckOutcome::Error(
                    "Expected at least one passed test in the Cargo libtest summary on stdout."
                        .into(),
                ),
            }
        }
        Some(0) => TaskCheckOutcome::Passed(None),
        Some(exit_code) if stdout.is_empty() && stderr.is_empty() => {
            let executable = capture.check_executable.as_deref().unwrap_or("unavailable");
            let requested = run.command.argv.first().map_or("missing", String::as_str);
            let detail = format!(
                "Required check {} exited with code {exit_code} without output; requested {requested:?}, resolved {executable:?}.",
                run.check_id
            );
            TaskCheckOutcome::Failed {
                exit_code,
                findings: policy.redact_bounded(&detail, 4096),
            }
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
            }
        }
        None => TaskCheckOutcome::Error("The check exited without an exit code.".to_owned()),
    })
}

fn cargo_tests_passed(stdout: &str) -> Option<NonZeroU32> {
    let passed = stdout
        .lines()
        .filter_map(|line| {
            let counts = line.strip_prefix("test result: ok. ")?;
            let (passed, _) = counts.split_once(" passed; 0 failed;")?;
            passed.parse::<u32>().ok()
        })
        .try_fold(0u32, u32::checked_add)?;
    NonZeroU32::new(passed)
}

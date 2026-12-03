//! The local execution and receipt path shared by both Task check phases.

use super::{Router, now_ms};
use crate::git_actions::task_publication::{self, PublicationGit};
use crate::git_integration::{boot_id, sender_closed};
use crate::scripts::process::{
    CheckProcessLease, ProcessCapture, ProcessFailure, ProcessOutcome, TASK_BASE_ENV,
    run_check_process,
};
use eliot_core::{Error, ErrorCode, Result};
use eliot_store::{TaskCheckOutcome, TaskCheckReceipt, TaskCheckRun};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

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

impl Router {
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
        let root = &self.inner.data_root;
        let job_id = ulid::Ulid::new().to_string();
        let mut environment = PublicationGit::check_process_environment(root, &job_id)?;
        environment.set(TASK_BASE_ENV, input.base);
        let now = now_ms();
        let receipt = TaskCheckReceipt {
            job_id,
            boot_id: boot_id()?,
            deadline_at: now.saturating_add(run.command.fixed_deadline_ms()),
            armed: false,
            process: None,
            completed: None,
        };
        let environment_digest = environment.digest();
        {
            let mut store = self.inner.store.lock().await;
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
        let policy = self.secret_policy_snapshot();
        let outcome = async {
            if policy.contains_value(&serde_json::json!(run.command.argv)) {
                return Ok(Some(TaskCheckOutcome::Error(
                    "The check command contains a known credential.".to_owned(),
                )));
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
            let timeout =
                Duration::from_millis(receipt.deadline_at.saturating_sub(now_ms()).max(0) as u64);
            let (cancel, cancellation) = watch::channel(*shutdown.borrow());
            let execution = run_check_process(
                command,
                timeout,
                policy.clone(),
                cancellation,
                CheckProcessLease {
                    store: self.inner.store.clone(),
                    run: Arc::new(run.clone()),
                },
            );
            let monitor = self.watch_frozen_check(run, shutdown);
            tokio::pin!(execution);
            let result = tokio::select! {
                result = &mut execution => result,
                () = monitor => {
                    cancel.send_replace(true);
                    execution.await
                }
            };
            let capture = match result {
                ProcessOutcome::Completed(capture)
                | ProcessOutcome::Failed {
                    reason: ProcessFailure::Exit,
                    capture: Some(capture),
                } if capture.custody_proven() => capture,
                ProcessOutcome::Completed(_)
                | ProcessOutcome::Unknown {
                    quiescent: false, ..
                } => return Ok(None),
                ProcessOutcome::NotSpawned(error) | ProcessOutcome::ProgramUnrunnable(error) => {
                    return Err(error);
                }
                ProcessOutcome::Unknown { reason, .. } => {
                    return Ok(Some(TaskCheckOutcome::Error(format!(
                        "Check outcome unavailable: {}",
                        reason.stable_code()
                    ))));
                }
                ProcessOutcome::Failed { reason, .. } => {
                    return Ok(Some(TaskCheckOutcome::Error(format!(
                        "Check execution ended: {reason:?}"
                    ))));
                }
            };
            checkout
                .verify_check_checkout(input.base, input.tree, input.commit)
                .await?;
            let result = retain_check_output(root, &receipt, run.output_limit, capture, &policy)?;
            Ok(Some(result))
        }
        .await;
        match outcome {
            Ok(Some(outcome)) => self
                .finish_frozen_check(run, &receipt, outcome)
                .await
                .map(Some),
            Ok(None) => self.recover_frozen_check(run).await,
            Err(error) => {
                let outcome = TaskCheckOutcome::Error(policy.redact_bounded(&error.message, 4096));
                self.finish_frozen_check(run, &receipt, outcome)
                    .await
                    .map(Some)
            }
        }
    }

    async fn watch_frozen_check(&self, run: &TaskCheckRun, mut shutdown: watch::Receiver<bool>) {
        let mut events = self.subscribe_rule_events();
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
            if !matches!(
                self.inner.store.lock().await.task_check_is_current(run),
                Ok(true)
            ) {
                return;
            }
        }
    }

    pub(super) async fn recover_frozen_check(
        &self,
        run: &TaskCheckRun,
    ) -> Result<Option<TaskCheckOutcome>> {
        let saved = self.inner.store.lock().await.local_check_receipt(run)?;
        if let Some(receipt) = saved {
            if let Some(outcome) = receipt.completed {
                task_publication::cleanup(&self.inner.data_root, &receipt.job_id);
                return Ok(Some(outcome));
            }
            if matches!(check_writer_stopped(&receipt), Ok(true)) {
                let outcome = TaskCheckOutcome::Error(
                    "The check process family stopped without a complete result receipt."
                        .to_owned(),
                );
                return self
                    .finish_frozen_check(run, &receipt, outcome)
                    .await
                    .map(Some);
            }
        }
        self.inner
            .store
            .lock()
            .await
            .set_check_custody_wait(run, true, now_ms())?;
        Ok(None)
    }

    async fn finish_frozen_check(
        &self,
        run: &TaskCheckRun,
        receipt: &TaskCheckReceipt,
        outcome: TaskCheckOutcome,
    ) -> Result<TaskCheckOutcome> {
        self.inner
            .store
            .lock()
            .await
            .record_local_check_outcome(run, outcome.clone(), now_ms())?;
        task_publication::cleanup(&self.inner.data_root, &receipt.job_id);
        Ok(outcome)
    }
}

fn check_writer_stopped(receipt: &TaskCheckReceipt) -> Result<bool> {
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

fn retain_check_output(
    root: &std::path::Path,
    receipt: &TaskCheckReceipt,
    limit: u64,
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
    if stdout.len().saturating_add(stderr.len()) as u64 > limit {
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
        Some(0) => TaskCheckOutcome::Passed { output_digest },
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

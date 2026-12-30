//! Detached CheckRun process owner. Store remains the only Task authority.

use super::*;
use crate::common::{scoped_mac, secure_eq};
use crate::daemon_process::CheckStallEvidence;
use crate::platform::data_dir::{read_private_bytes, replace_private_file};
#[cfg(target_os = "linux")]
use crate::platform::unix::supervisor::spawn_detached;
#[cfg(windows)]
use crate::platform::windows::{Job, runtime::spawn_detached};
use crate::scripts::process::local_process_command;
use eliot_core::{SecretPolicy, limits::MAX_FRAME_BYTES};
use eliot_plugin::sync::LockExt;
use std::{path::Path, process::Stdio};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

const RESULT: &str = "result";
const STALL: &str = "stall";
const RESULT_DOMAIN: &[u8] = b"eliot.check-result.v1\n";
const STALL_DOMAIN: &[u8] = b"eliot.check-stall.v1\n";
pub const CHECK_WORKER_ARG: &str = "--check-worker";

#[derive(serde::Serialize, serde::Deserialize)]
struct Request {
    root: PathBuf,
    run: TaskCheckRun,
    initial: bool,
    checkout: String,
    common_dir: String,
    worktree: String,
    base: String,
    tree: String,
    commit: String,
    cargo_target: Option<PathBuf>,
    environment: String,
    key: String,
    redactions: Vec<String>,
}

impl Request {
    fn input(&self) -> FrozenCheckInput<'_> {
        FrozenCheckInput {
            checkout: &self.checkout,
            common_dir: &self.common_dir,
            base: &self.base,
            tree: &self.tree,
            commit: &self.commit,
        }
    }
}

fn worker_io(error: std::io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("Check worker: {error}"))
}

fn unobserved_worker() -> Error {
    Error::new(ErrorCode::CustodyUnproven, "Check worker exit is unproven")
}

fn invalid_evidence() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "Invalid CheckRun worker evidence",
    )
}

fn write_evidence(
    job: &Path,
    name: &str,
    domain: &[u8],
    key: &str,
    value: &impl serde::Serialize,
) -> Result<()> {
    let payload = serde_json::to_vec(value).map_err(|_| invalid_evidence())?;
    let mut signed = scoped_mac(key, domain, &payload).into_bytes();
    signed.extend_from_slice(&payload);
    replace_private_file(job, name, &signed)
}

fn read_evidence<T: serde::de::DeserializeOwned>(
    job: &Path,
    name: &str,
    domain: &[u8],
    key: &str,
) -> Result<Option<T>> {
    let file = job.join(name);
    if !file.try_exists().map_err(worker_io)? {
        return Ok(None);
    }
    let bytes = read_private_bytes(&file, 32 * 1024)?;
    let (tag, payload) = bytes.split_at_checked(64).ok_or_else(invalid_evidence)?;
    if !secure_eq(
        std::str::from_utf8(tag).map_err(|_| invalid_evidence())?,
        &scoped_mac(key, domain, payload),
    ) {
        return Err(invalid_evidence());
    }
    serde_json::from_slice(payload)
        .map(Some)
        .map_err(|_| invalid_evidence())
}

impl Router {
    pub(super) async fn execute_detached_check(
        &self,
        phase: CheckPhase<'_>,
        run: &TaskCheckRun,
        input: FrozenCheckInput<'_>,
        shutdown: watch::Receiver<bool>,
        cargo: Option<&CargoCheckTarget>,
        environment: String,
    ) -> Result<Option<TaskCheckOutcome>> {
        let receipt = run.local_receipt.as_deref().ok_or_else(missing_receipt)?;
        let policy = self.secret_policy_snapshot();
        if policy.contains_value(&serde_json::json!(run.command.argv)) {
            return self
                .finish_frozen_check(
                    run,
                    receipt,
                    TaskCheckOutcome::Error(
                        "The check command contains a known credential.".into(),
                    ),
                    cargo,
                )
                .await;
        }
        let prepared = async {
            if let Some(cargo) = cargo {
                cargo.prepare().await?;
            }
            let checkout = PublicationGit::prepare_check_checkout(
                &self.inner.data_root,
                &receipt.job_id,
                (input.checkout, input.common_dir),
                input.base,
                input.tree,
                input.commit,
                shutdown.clone(),
            )
            .await?;
            let request = Request {
                root: self.inner.data_root.clone(),
                run: run.clone(),
                initial: matches!(phase, CheckPhase::Initial(_)),
                checkout: input.checkout.to_owned(),
                common_dir: input.common_dir.to_owned(),
                worktree: checkout.check_worktree()?,
                base: input.base.to_owned(),
                tree: input.tree.to_owned(),
                commit: input.commit.to_owned(),
                cargo_target: cargo.map(|target| target.path.clone()),
                environment,
                key: self.check_worker_key(run, receipt),
                redactions: self.inner.secrets.lock_recover().iter().cloned().collect(),
            };
            self.start_check_worker(run, &request, shutdown).await
        }
        .await;
        if let Err(error) = prepared {
            return self
                .finish_frozen_check(
                    run,
                    receipt,
                    TaskCheckOutcome::Error(policy.redact_bounded(&error.message, 4096)),
                    cargo,
                )
                .await;
        }
        self.recover_check_outcome(run, cargo).await
    }

    async fn start_check_worker(
        &self,
        run: &TaskCheckRun,
        request: &Request,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let bytes = serde_json::to_vec(request).map_err(|_| invalid_evidence())?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Check worker input is too large",
            ));
        }
        let mut command = local_process_command(std::env::current_exe().map_err(worker_io)?)?;
        command
            .kill_on_drop(false)
            .arg(CHECK_WORKER_ARG)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        // The process is inert until it reads the entire input and EOF.
        #[cfg(windows)]
        let (mut child, identity) = spawn_detached(command, &boot_id()?)
            .map_err(crate::platform::custody::AgentSpawnError::into_error)?;
        #[cfg(target_os = "linux")]
        let (mut child, identity) = {
            let (child, group) = spawn_detached(command)?;
            let identity = group.ok_or_else(unobserved_worker)?.identity()?;
            (child, identity)
        };
        let mut stdin = child.stdin.take().ok_or_else(invalid_evidence)?;
        {
            let mut store = self.inner.store.control_admission().await;
            if *shutdown.borrow() {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "Check launch was stopped",
                ));
            }
            store.arm_detached_task_check(run, &identity)?;
        }
        // A lost or partial response now belongs to the recorded worker. Do
        // not release its resources or claim failure from this pipe alone.
        // Neither the control guard nor Store writer is held across pipe I/O.
        tokio::spawn(async move {
            let _ = stdin.write_all(&bytes).await;
            drop(stdin);
            let _ = child.wait().await;
        });
        Ok(())
    }

    /// False hands observation to the replacement daemon without stopping the worker.
    pub(super) async fn observe_detached_check(
        &self,
        run: &TaskCheckRun,
        receipt: &TaskCheckReceipt,
    ) -> Result<bool> {
        let process = receipt.process.as_ref().ok_or_else(unobserved_worker)?;
        let job = PublicationGit::check_directory(&self.inner.data_root, &receipt.job_id)?;
        let key = self.check_worker_key(run, receipt);
        let mut shutdown = self.operation_cancellation_receiver();
        let pinned = crate::platform::pin_process(process);
        let mut stall_recorded = false;
        let observation_period = Duration::from_secs(1);
        let mut observe = tokio::time::interval_at(
            tokio::time::Instant::now() + observation_period,
            observation_period,
        );
        observe.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if self.is_restart_requested() {
                return Ok(false);
            }
            if *shutdown.borrow()
                || !self
                    .inner
                    .store
                    .read(|store| store.task_check_is_current(run))?
            {
                break;
            }
            if let Some(pinned) = &pinned {
                match pinned.poll_exit().0 {
                    eliot_core::ProcessState::Exited => break,
                    eliot_core::ProcessState::Running => {}
                    _ => return Err(unobserved_worker()),
                }
            } else if !crate::platform::exact_process_alive(process)? {
                break;
            }
            if !stall_recorded
                && let Ok(Some(stall)) =
                    read_evidence::<CheckStallEvidence>(&job, STALL, STALL_DOMAIN, &key)
            {
                self.inner
                    .store
                    .record_task_check_stall(
                        &run.id,
                        &run.check_id,
                        stall.quiet_ms,
                        stall.cpu_time_ns,
                        stall.read_bytes,
                        stall.written_bytes,
                        stall.output_bytes,
                    )
                    .await?;
                stall_recorded = true;
            }
            tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => break,
                _ = observe.tick() => {}
            }
        }
        self.inner.store.clear_task_check_stall(&run.id).await?;
        Ok(true)
    }

    fn check_worker_key(&self, run: &TaskCheckRun, receipt: &TaskCheckReceipt) -> String {
        scoped_mac(
            &self.inner.owner_token,
            b"eliot.check-worker.v1\n",
            format!("{}\0{}\0{}", run.id, run.subject_key, receipt.job_id).as_bytes(),
        )
    }

    pub(super) fn read_detached_check_result(
        &self,
        run: &TaskCheckRun,
        receipt: &TaskCheckReceipt,
    ) -> Result<Option<TaskCheckOutcome>> {
        let job = PublicationGit::check_directory(&self.inner.data_root, &receipt.job_id)?;
        read_evidence(
            &job,
            RESULT,
            RESULT_DOMAIN,
            &self.check_worker_key(run, receipt),
        )
    }
}

/// Private process entry point. It does not open the Store or advance a Task.
pub async fn run_check_worker() -> Result<()> {
    let mut bytes = Vec::new();
    tokio::io::stdin()
        .take((MAX_FRAME_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(worker_io)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(invalid_evidence());
    }
    let request: Request = serde_json::from_slice(&bytes).map_err(|_| invalid_evidence())?;
    bytes.fill(0);
    let receipt = request
        .run
        .local_receipt
        .as_deref()
        .ok_or_else(missing_receipt)?;
    let job = PublicationGit::check_directory(&request.root, &receipt.job_id)?;
    #[cfg(windows)]
    {
        let name = crate::platform::custody::agent_custody_name("integration", &receipt.job_id, 1);
        let custody = Job::new_named_kill_on_close(&name)?;
        custody.assign_current_process()?;
        // Keep the handle until process exit, after the result is sealed.
        std::mem::forget(custody);
    }
    #[cfg(target_os = "linux")]
    let _custody = crate::platform::unix::retain_worker_group()?;
    let policy = Arc::new(SecretPolicy::new(&request.redactions));
    let outcome = match run_prepared_check(&request, &job, &policy).await {
        Ok(Some(outcome)) => outcome,
        Ok(None) => return Ok(()),
        Err(error) => TaskCheckOutcome::Error(policy.redact_bounded(&error.message, 4096)),
    };
    write_evidence(&job, RESULT, RESULT_DOMAIN, &request.key, &outcome)
}

async fn run_prepared_check(
    request: &Request,
    job: &Path,
    policy: &Arc<SecretPolicy>,
) -> Result<Option<TaskCheckOutcome>> {
    let input = request.input();
    let receipt = request
        .run
        .local_receipt
        .as_deref()
        .ok_or_else(missing_receipt)?;
    let (environment, _) = PublicationGit::check_process_environment(
        &request.root,
        &receipt.job_id,
        request.cargo_target.as_deref(),
        input.base,
    )?;
    if environment.digest() != request.environment {
        return Err(invalid_evidence());
    }
    let (_cancel, shutdown) = watch::channel(false);
    let checkout_shutdown = shutdown.clone();
    let (program, args) = request
        .run
        .command
        .argv
        .split_first()
        .ok_or_else(invalid_evidence)?;
    let mut command = environment.command(program);
    command.args(args).current_dir(&request.worktree);
    let (stall_tx, mut stall_rx) = mpsc::channel(1);
    let execution = run_check_process(
        command,
        Vec::new(),
        policy.clone(),
        shutdown,
        Some(ProcessLease::DetachedCheck {
            output_limit: request.run.output_limit,
            deadline_at: receipt.deadline_at,
        }),
        Some(stall_tx),
    );
    tokio::pin!(execution);
    let result = loop {
        tokio::select! {
            result = &mut execution => break result,
            Some(stall) = stall_rx.recv() => {
                let _ = write_evidence(job, STALL, STALL_DOMAIN, &request.key, &stall);
            }
        }
    };
    let capture = match classify_check_run(result, request.initial, &request.run, policy) {
        Ok(capture) => capture,
        Err(outcome) => return Ok(outcome),
    };
    let checkout = PublicationGit::open_prepared_check(
        job,
        (input.checkout, input.common_dir),
        checkout_shutdown,
    )
    .await?;
    checkout
        .verify_check_checkout(input.base, input.tree, input.commit)
        .await?;
    retain_check_output(&request.root, receipt, &request.run, capture, policy).map(Some)
}

#[cfg(test)]
#[test]
fn detached_check_rejects_cross_job_and_partial_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let root = crate::platform::data_dir::ensure_private_data_dir(dir.path().join("data")).unwrap();
    let exact_key = scoped_mac(
        "fixture-owner",
        b"eliot.check-worker.v1\n",
        b"run\0subject\0job",
    );
    let other_key = scoped_mac(
        "fixture-owner",
        b"eliot.check-worker.v1\n",
        b"run\0subject\0other",
    );
    assert!(
        read_evidence::<u32>(&root, RESULT, RESULT_DOMAIN, &exact_key)
            .unwrap()
            .is_none()
    );
    write_evidence(&root, RESULT, RESULT_DOMAIN, &exact_key, &7_u32).unwrap();
    assert_eq!(
        read_evidence::<u32>(&root, RESULT, RESULT_DOMAIN, &exact_key).unwrap(),
        Some(7)
    );
    for (domain, key) in [(RESULT_DOMAIN, &other_key), (STALL_DOMAIN, &exact_key)] {
        assert_eq!(
            read_evidence::<u32>(&root, RESULT, domain, key)
                .unwrap_err()
                .code,
            ErrorCode::SourceIntegrity
        );
    }
    replace_private_file(&root, RESULT, b"partial").unwrap();
    assert_eq!(
        read_evidence::<u32>(&root, RESULT, RESULT_DOMAIN, &exact_key)
            .unwrap_err()
            .code,
        ErrorCode::SourceIntegrity
    );
    dir.close().unwrap();
}

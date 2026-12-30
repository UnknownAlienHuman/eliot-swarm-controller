//! Bound Git commands for planning and retiring local branches.

use crate::git_monitor::GitBinding;
use eliot_core::{Error, ErrorCode, Result};
use std::path::Path;
use tokio::{sync::watch, time::Instant};

/// How a Git resource removal attempt ended. A foreign tip is final: the
/// ref belongs to someone else now and must be preserved, never deleted.
pub(crate) enum GitRemovalFailure {
    ForeignTip(Error),
    Failed(Error),
    PublicationRegistrationMissing(String),
}

impl From<Error> for GitRemovalFailure {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

/// Strict branch names for local retirement and cleanup transport.
pub(crate) fn valid_cleanup_branch(branch: &str) -> bool {
    !branch.is_empty()
        && branch.len() <= 256
        && !branch.contains('\0')
        && !branch.starts_with('-')
        && !branch.chars().any(char::is_control)
        && !branch.contains([' ', '~', '^', ':', '?', '*', '[', '\\'])
        && !branch.contains("..")
        && !branch.ends_with('/')
        && !branch.ends_with(".lock")
}

/// An archive is often the only surviving copy of a pre-squash commit.
/// Verify independent reachability and both tips in the same ref transaction.
pub(crate) async fn retire_pin(
    row: &eliot_store::GitResource,
    cancellation: watch::Receiver<bool>,
    authorize: impl AsyncFnOnce() -> Result<()>,
) -> std::result::Result<(), GitRemovalFailure> {
    let failed = GitRemovalFailure::Failed;
    let reference = &row.reference;
    let oid = &row.oid;
    if !valid_cleanup_branch(reference)
        || !eliot_core::api::is_git_oid(oid)
        || ![
            "refs/eliot/archive/",
            "refs/eliot/retired/commits/",
            "refs/swarm/archive/",
            "refs/swarm/cloud/",
        ]
        .iter()
        .any(|prefix| reference.starts_with(prefix))
    {
        return Err(failed(Error::new(
            ErrorCode::InvalidBranch,
            "Unrecognized retained ref",
        )));
    }
    let probe = crate::git_monitor::GitProbe::new()?;
    let common = Path::new(&row.common);
    let read = |name| cleanup_ref_oid(&probe, &row.repo, common, name, None);
    let Some(observed) = read(reference).await? else {
        // Only a committed removal can explain absence. Losing an archive
        // before dispatch may mean losing the only copy of an unmerged tip.
        return if row.removal.is_some() {
            Ok(())
        } else {
            Err(failed(Error::new(
                ErrorCode::BranchAbsent,
                "Retained Git pin disappeared before retirement",
            )))
        };
    };
    if observed != *oid {
        // Someone else holds this ref now. Preserve it; our pin is gone.
        return Err(GitRemovalFailure::ForeignTip(Error::new(
            ErrorCode::IdentityChanged,
            "Retained ref moved",
        )));
    }
    let keep = || {
        failed(Error::new(
            ErrorCode::MergeProofUnavailable,
            "Commit is not proven reachable from local main",
        ))
    };
    let main = read("refs/heads/main").await?.ok_or_else(keep)?;
    if probe
        .workspace_command_bound(
            Path::new(&row.repo),
            &[
                "--no-replace-objects",
                "merge-base",
                "--is-ancestor",
                oid,
                &main,
            ],
            GitBinding {
                git_dir: common,
                common_dir: common,
            },
            None,
        )
        .await?
        .code
        != 0
    {
        return Err(keep());
    }
    authorize().await?;
    let transaction = format!(
        "start\noption no-deref\nverify refs/heads/main {main}\noption no-deref\ndelete {reference} {oid}\nprepare\ncommit\n"
    );
    run_branch_ref_transaction(&probe, &row.repo, common, &transaction, cancellation).await?;
    if read(reference).await?.is_some() {
        return Err(failed(Error::new(
            ErrorCode::BranchDeleteRefused,
            "Retained ref still present",
        )));
    }
    Ok(())
}

/// A Task branch tip on the origin is deleted only while a local ref holds
/// it: main or an archive. Only those two count; a local Task branch, WIP,
/// checkpoint or cloud ref does not. When nothing holds the tip, archive
/// it through the ledger first so an unmerged commit is never lost with
/// the branch.
pub(crate) async fn ensure_task_tip_held(
    row: &eliot_store::GitResource,
    cancellation: watch::Receiver<bool>,
    reserve_archive: impl AsyncFnOnce() -> Result<()>,
) -> std::result::Result<(), GitRemovalFailure> {
    let failed = GitRemovalFailure::Failed;
    let leaf = row
        .reference
        .strip_prefix("refs/heads/swarm/")
        .ok_or_else(|| {
            failed(Error::new(
                ErrorCode::InvalidBranch,
                "Not a Task branch ref",
            ))
        })?;
    if !eliot_core::api::is_git_oid(&row.oid) {
        return Err(failed(Error::new(
            ErrorCode::InvalidBranch,
            "Invalid retained object id",
        )));
    }
    let probe = crate::git_monitor::GitProbe::new()?;
    let common = Path::new(&row.common);
    let holders = probe
        .workspace_command_bound(
            Path::new(&row.repo),
            &[
                "--no-replace-objects",
                "for-each-ref",
                "--count=1",
                "--contains",
                row.oid.as_str(),
                "--format=%(refname)",
                "refs/heads/main",
                "refs/swarm/archive",
            ],
            GitBinding {
                git_dir: common,
                common_dir: common,
            },
            None,
        )
        .await
        .map_err(|_| {
            failed(Error::new(
                ErrorCode::BranchReadFailed,
                "Holder refs are unreadable",
            ))
        })?;
    if holders.code != 0 {
        // The object itself is absent locally: nothing proves what it was.
        // Park and keep the origin branch.
        return Err(failed(Error::new(
            ErrorCode::MergeProofUnavailable,
            "Retained commit is absent locally",
        )));
    }
    if holders
        .stdout
        .iter()
        .any(|byte| !byte.is_ascii_whitespace())
    {
        return Ok(());
    }
    reserve_archive().await?;
    let archive = format!("refs/swarm/archive/{leaf}-{}", row.op_id);
    let transaction = format!(
        "start\noption no-deref\ncreate {archive} {oid}\nprepare\ncommit\n",
        oid = row.oid
    );
    let unreadable = || {
        failed(Error::new(
            ErrorCode::Unknown,
            "Task tip archive could not be confirmed",
        ))
    };
    let _refusal =
        run_branch_ref_transaction(&probe, &row.repo, common, &transaction, cancellation)
            .await
            .map_err(|_| unreadable())?;
    let archived = cleanup_ref_oid(&probe, &row.repo, common, &archive, None)
        .await
        .map_err(|_| unreadable())?;
    if archived.as_deref() != Some(row.oid.as_str()) {
        return Err(unreadable());
    }
    Ok(())
}

async fn cleanup_ref_oid(
    probe: &crate::git_monitor::GitProbe,
    repo: &str,
    common: &Path,
    reference: &str,
    deadline: Option<Instant>,
) -> Result<Option<String>> {
    let binding = GitBinding {
        git_dir: common,
        common_dir: common,
    };
    let root = Path::new(repo);
    let output = probe
        .workspace_command_bound(
            root,
            &[
                "for-each-ref",
                "--format=%(refname)%00%(objectname)%00%(symref)",
                reference,
            ],
            binding,
            deadline,
        )
        .await
        .map_err(|_| Error::new(ErrorCode::BranchReadFailed, "Git ref could not be read"))?;
    if output.code != 0 {
        return Err(Error::new(
            ErrorCode::BranchReadFailed,
            "Git ref could not be read",
        ));
    }
    for line in output.stdout.split(|byte| *byte == b'\n') {
        let mut fields = line
            .strip_suffix(b"\r")
            .unwrap_or(line)
            .split(|byte| *byte == 0);
        if fields.next() != Some(reference.as_bytes()) {
            continue;
        }
        let oid = fields
            .next()
            .and_then(|field| std::str::from_utf8(field).ok())
            .filter(|oid| eliot_core::api::is_git_oid(oid))
            .ok_or_else(|| {
                Error::new(ErrorCode::BranchReadFailed, "Git ref object id is invalid")
            })?;
        if fields.next() != Some(b"") {
            return Err(Error::new(
                ErrorCode::BranchReadFailed,
                "branch retirement requires direct Git refs",
            ));
        }
        return Ok(Some(oid.to_owned()));
    }
    Ok(None)
}

/// Return a known Git refusal only for a quiescent nonzero exit.
/// The caller must read the refs to classify the effect.
async fn run_branch_ref_transaction(
    probe: &crate::git_monitor::GitProbe,
    repo: &str,
    common: &Path,
    transaction: &str,
    cancellation: watch::Receiver<bool>,
) -> Result<Option<String>> {
    use crate::scripts::process::{ProcessFailure, ProcessOutcome};
    let binding = GitBinding {
        git_dir: common,
        common_dir: common,
    };
    let command = probe
        .prepare_workspace_command(Path::new(repo), &["update-ref", "--stdin"], binding, None)
        .await?;
    match crate::scripts::process::run_check_process(
        command,
        transaction.as_bytes().to_vec(),
        std::sync::Arc::new(eliot_core::SecretPolicy::default()),
        cancellation,
        None,
        None,
    )
    .await
    {
        ProcessOutcome::Completed(capture) if capture.status.success() => Ok(None),
        ProcessOutcome::Completed(capture)
        | ProcessOutcome::Failed {
            reason: ProcessFailure::Exit,
            capture: Some(capture),
        } => {
            let stderr = capture.stderr.text.trim();
            let detail = stderr
                .lines()
                .find(|line| line.starts_with("fatal:"))
                .unwrap_or(stderr);
            Ok(Some(if detail.is_empty() {
                format!("Git update-ref exited with {}", capture.status)
            } else {
                eliot_core::SecretPolicy::default().redact_bounded(detail, 1024)
            }))
        }
        ProcessOutcome::Failed {
            reason: ProcessFailure::Exit,
            capture: None,
        } => Ok(Some("Git update-ref exited unsuccessfully".to_owned())),
        ProcessOutcome::NotSpawned(error) | ProcessOutcome::ProgramUnrunnable(error) => Err(error),
        ProcessOutcome::Unknown {
            quiescent: false, ..
        } => Err(Error::new(
            ErrorCode::Unknown,
            "local branch retirement process custody is uncertain",
        )),
        _ => Ok(None),
    }
}

/// The exact refs of one checkpoint. This value describes a local Git
/// transaction; the integration step and sender lease still own permission.
pub(crate) struct CheckpointPin {
    source: String,
    pin: String,
    tip: String,
}

#[derive(Clone, Copy)]
pub(crate) enum CheckpointPinAction {
    Create,
    Release,
}

impl CheckpointPin {
    pub(crate) fn new(step: &str, scope: &eliot_core::CommandScope, tip: &str) -> Result<Self> {
        scope.validate()?;
        let canonical =
            |value: &str| ulid::Ulid::from_string(value).is_ok_and(|id| id.to_string() == value);
        if step != scope.op_id
            || !canonical(step)
            || !canonical(&scope.task)
            || scope.r#gen <= 0
            || !eliot_core::api::is_git_oid(tip)
            || tip.bytes().all(|b| b == b'0')
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid checkpoint ref binding",
            ));
        }
        Ok(Self {
            source: format!(
                "refs/heads/{}",
                scope.workspace_branch(eliot_core::AttemptRole::Executor)
            ),
            pin: format!("refs/eliot-checkpoint/{step}"),
            tip: tip.to_owned(),
        })
    }

    /// Send no commit instruction until Git has prepared and locked the
    /// transaction and the caller confirms an exact, literal direct-ref read.
    /// Reads before prepare are insufficient: an equal-OID symbolic
    /// substitution can also satisfy Git's old-OID test.
    pub(crate) async fn drive_prepared(
        &self,
        action: CheckpointPinAction,
        mut input: impl tokio::io::AsyncWrite + Unpin,
        mut output: impl tokio::io::AsyncRead + Unpin,
        confirm_direct_ref: impl AsyncFnOnce(&str, &str) -> Result<bool>,
    ) -> Result<bool> {
        use tokio::io::AsyncWriteExt as _;
        let Self { source, pin, tip } = self;
        let (commands, required_ref) = match action {
            CheckpointPinAction::Create => (
                format!(
                    "start\noption no-deref\nverify {source} {tip}\noption no-deref\ncreate {pin} {tip}\nprepare\n"
                ),
                source,
            ),
            CheckpointPinAction::Release => (
                format!("start\noption no-deref\ndelete {pin} {tip}\nprepare\n"),
                pin,
            ),
        };
        let pipe = |_| Error::new(ErrorCode::Unknown, "checkpoint ref transaction pipe failed");
        input.write_all(commands.as_bytes()).await.map_err(pipe)?;
        input.flush().await.map_err(pipe)?;
        ref_transaction_ack(&mut output, b"start: ok").await?;
        ref_transaction_ack(&mut output, b"prepare: ok").await?;
        let allowed = confirm_direct_ref(required_ref, tip).await;
        let commit = matches!(&allowed, Ok(true));
        let (command, ack) = if commit {
            (b"commit\n".as_slice(), b"commit: ok".as_slice())
        } else {
            (b"abort\n".as_slice(), b"abort: ok".as_slice())
        };
        input.write_all(command).await.map_err(pipe)?;
        input.flush().await.map_err(pipe)?;
        ref_transaction_ack(&mut output, ack).await?;
        allowed
    }
}

/// Create the private pin through the existing bounded Git process supervisor.
/// An existing same-OID pin cannot prove that this sender created it. An
/// ambiguous acknowledgement retains the ref for exact recovery, not release.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) async fn run_task_checkpoint_ref(
    store: &crate::rpc_latency::StoreHandle,
    step: &eliot_store::TaskCheckpointStep,
    action: CheckpointPinAction,
    boot: &str,
    mut cancellation: watch::Receiver<bool>,
    deadline: Instant,
) -> Result<()> {
    use crate::git_monitor::GitProbe;
    use crate::scripts::process::{CheckpointRefEffect, GitProcess, git_output};
    use std::time::Duration;

    let unsettled = || {
        Error::new(
            ErrorCode::Unknown,
            "Task checkpoint pin requires exact readback",
        )
    };
    if !matches!(
        (action, &step.phase),
        (
            CheckpointPinAction::Create,
            eliot_store::TaskCheckpointPhase::Pin
        ) | (
            CheckpointPinAction::Release,
            eliot_store::TaskCheckpointPhase::Release { .. }
        )
    ) {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Task checkpoint local effect phase changed",
        ));
    }
    let id = &step.input.scope.op_id;
    let pin = CheckpointPin::new(id, &step.input.scope, &step.tip)?;
    let common = Path::new(&step.transport.common_dir);
    let repo = step.transport.canonical_checkout.as_str();
    let probe = GitProbe::new()?;
    let command = probe
        .prepare_workspace_command(
            Path::new(repo),
            &["update-ref", "--stdin"],
            GitBinding {
                git_dir: common,
                common_dir: common,
            },
            deadline,
        )
        .await?;
    if *cancellation.borrow() || cancellation.has_changed().is_err() || Instant::now() >= deadline {
        return Err(Error::new(
            ErrorCode::Cancelled,
            "Task checkpoint pin was not dispatched",
        ));
    }
    let effect = match action {
        CheckpointPinAction::Create => CheckpointRefEffect::Pin,
        CheckpointPinAction::Release => CheckpointRefEffect::Release,
    };
    let (mut child, sender) =
        GitProcess::start_checkpoint_ref(command, store, id, boot, effect).await?;
    let captured = child
        .capture_protocol(
            Some(deadline),
            Some(&mut cancellation),
            8192,
            Duration::from_secs(2),
            |stdin, mut stdout| async {
                let stdin = stdin.ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProcessPipes,
                        "Checkpoint pin stdin is unavailable",
                    )
                })?;
                let updated = pin
                    .drive_prepared(action, stdin, &mut stdout, async |reference, tip| {
                        Ok(
                            cleanup_ref_oid(&probe, repo, common, reference, Some(deadline))
                                .await?
                                .as_deref()
                                == Some(tip),
                        )
                    })
                    .await?;
                git_output(stdout, 8192, "git.checkpoint.stdout").await?;
                Ok(updated)
            },
        )
        .await;
    if captured.quiescence_class.is_some() {
        return Err(unsettled());
    }
    let observed = cleanup_ref_oid(
        &probe,
        repo,
        common,
        &pin.pin,
        Some(Instant::now() + Duration::from_secs(2)),
    )
    .await?;
    if matches!(action, CheckpointPinAction::Release) {
        return if observed.is_none()
            && store
                .settle_task_checkpoint_release(id, boot, &sender)
                .await?
        {
            Ok(())
        } else {
            Err(unsettled())
        };
    }
    if observed.is_none() {
        if !store.refuse_checkpoint_pin(id, boot, Some(&sender)).await? {
            return Err(unsettled());
        }
        return Err(captured.result.err().unwrap_or_else(|| {
            Error::new(
                ErrorCode::IdentityChanged,
                "Task checkpoint pin did not bind the observed commit",
            )
        }));
    }
    if !matches!(captured.result, Ok((status, true, _)) if status.success())
        || observed.as_deref() != Some(step.tip.as_str())
        || !store
            .settle_checkpoint_pin(id, boot, &sender, &step.tip)
            .await?
    {
        return Err(unsettled());
    }
    Ok(())
}

#[cfg(any(windows, target_os = "linux"))]
pub(crate) async fn task_checkpoint_pin_oid(
    step: &eliot_store::TaskCheckpointStep,
) -> Result<Option<String>> {
    let id = &step.input.scope.op_id;
    let pin = CheckpointPin::new(id, &step.input.scope, &step.tip)?;
    cleanup_ref_oid(
        &crate::git_monitor::GitProbe::new()?,
        &step.transport.canonical_checkout,
        Path::new(&step.transport.common_dir),
        &pin.pin,
        Some(Instant::now() + std::time::Duration::from_secs(2)),
    )
    .await
}

async fn ref_transaction_ack(
    output: &mut (impl tokio::io::AsyncRead + Unpin),
    expected: &[u8],
) -> Result<()> {
    use tokio::io::AsyncReadExt as _;
    let invalid = || {
        Error::new(
            ErrorCode::Unknown,
            "checkpoint ref transaction acknowledgement invalid",
        )
    };
    for &byte in expected {
        if output.read_u8().await.map_err(|_| invalid())? != byte {
            return Err(invalid());
        }
    }
    match output.read_u8().await.map_err(|_| invalid())? {
        b'\n' => Ok(()),
        b'\r' if output.read_u8().await.map_err(|_| invalid())? == b'\n' => Ok(()),
        _ => Err(invalid()),
    }
}

//! Bound Git commands for planning and retiring local branches.

use crate::git_monitor::GitBinding;
use eliot_core::api::CleanupGitBinding;
use eliot_core::{Error, ErrorCode, Result};
use std::{path::Path, time::Duration};
use tokio::time::Instant;

/// How a Git resource removal attempt ended. A foreign tip is final: the
/// ref belongs to someone else now and must be preserved, never deleted.
pub(crate) enum GitRemovalFailure {
    ForeignTip(Error),
    Failed(Error),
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

/// Pin a local branch tip for retirement without an upstream containment
/// scan. The archive ref collision check is local and never contacts a remote.
pub(crate) async fn pin_local_branch_tip(
    repo: &str,
    common: &Path,
    branch: &str,
    deadline: Instant,
) -> Result<String> {
    if !valid_cleanup_branch(branch) {
        return Err(Error::new(
            ErrorCode::InvalidBranch,
            "branch name is not admissible",
        ));
    }
    let probe = crate::git_monitor::GitProbe::new()?;
    let branch_ref = format!("refs/heads/{branch}");
    let archive_ref = format!("refs/eliot/archive/{branch}");
    // Both ref reads are independent: joining them keeps the same
    // commands and the same error precedence as the sequential reads.
    let (branch, archive) = tokio::join!(
        cleanup_ref_oid(&probe, repo, common, &branch_ref, deadline),
        cleanup_ref_oid(&probe, repo, common, &archive_ref, deadline)
    );
    let tip =
        branch?.ok_or_else(|| Error::new(ErrorCode::BranchAbsent, "local branch is absent"))?;
    if archive?.is_some_and(|archived| archived != tip) {
        return Err(Error::new(
            ErrorCode::ArchiveCollision,
            "local branch archive ref already names a different tip",
        ));
    }
    Ok(tip)
}

/// Atomically create or verify the local archive ref and CAS-delete the
/// branch ref. Checkout guards and the plan's pinned local tip are checked
/// immediately before each transaction.
pub(crate) async fn delete_local_branch(
    git: &CleanupGitBinding,
    expected_tip: &str,
    reserve: impl AsyncFnOnce(bool) -> Result<()>,
) -> Result<()> {
    if !valid_cleanup_branch(&git.branch) {
        return Err(Error::new(
            ErrorCode::InvalidBranch,
            "branch name is not admissible",
        ));
    }
    if !eliot_core::api::is_git_oid(expected_tip) {
        return Err(Error::new(
            ErrorCode::InvalidBranch,
            "branch tip is invalid",
        ));
    }
    let repo = git.repo.as_str();
    let common = Path::new(&git.common);
    let probe = crate::git_monitor::GitProbe::new()?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let branch_ref = format!("refs/heads/{}", git.branch);
    let archive_ref = format!("refs/eliot/archive/{}", git.branch);
    let branch_tip = cleanup_ref_oid(&probe, repo, common, &branch_ref, deadline).await?;
    let archive_tip = cleanup_ref_oid(&probe, repo, common, &archive_ref, deadline).await?;
    if archive_tip
        .as_deref()
        .is_some_and(|archived| archived != expected_tip)
    {
        return Err(Error::new(
            ErrorCode::ArchiveCollision,
            "local branch archive ref already names a different tip",
        ));
    }
    match branch_tip.as_deref() {
        Some(tip) if tip != expected_tip => {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "branch tip moved since planning",
            ));
        }
        None if archive_tip.as_deref() == Some(expected_tip) => return Ok(()),
        None => {
            return Err(Error::new(
                ErrorCode::BranchAbsent,
                "local branch is absent",
            ));
        }
        Some(_) => {}
    }
    ensure_branch_detached(&probe, repo, common, &git.branch, deadline).await?;
    reserve(archive_tip.is_none()).await?;
    let archive = match archive_tip {
        Some(_) => format!("verify {archive_ref} {expected_tip}"),
        None => format!("create {archive_ref} {expected_tip}"),
    };
    let transaction = format!(
        "start\noption no-deref\n{archive}\noption no-deref\ndelete {branch_ref} {expected_tip}\nprepare\ncommit\n"
    );
    let refusal = run_branch_ref_transaction(&probe, repo, common, &transaction, deadline).await?;
    let unknown = || {
        Error::new(
            ErrorCode::Unknown,
            "exact local branch retirement could not be confirmed",
        )
    };
    let branch_after = cleanup_ref_oid(&probe, repo, common, &branch_ref, deadline)
        .await
        .map_err(|_| unknown())?;
    let archive_after = cleanup_ref_oid(&probe, repo, common, &archive_ref, deadline)
        .await
        .map_err(|_| unknown())?;
    if archive_after.as_deref() == Some(expected_tip) && branch_after.is_none() {
        return Ok(());
    }
    if let Some(refusal) = refusal
        && branch_after == branch_tip
        && archive_after == archive_tip
    {
        // Git is run with LC_ALL=C. This D/F conflict includes the
        // blocking ref and the exact archive ref Git tried to create.
        let conflict = format!("' exists; cannot create '{archive_ref}'");
        if let Some((before, _)) = refusal.split_once(&conflict)
            && let Some((_, blocking_ref)) = before.rsplit_once(": '")
        {
            return Err(Error::new(
                ErrorCode::ArchiveCollision,
                format!("Git could not create the archive because {blocking_ref} already exists"),
            ));
        }
        return Err(Error::new(ErrorCode::BranchDeleteRefused, refusal));
    }
    Err(unknown())
}

/// An archive is often the only surviving copy of a pre-squash commit.
/// Verify independent reachability and both tips in the same ref transaction.
pub(crate) async fn retire_pin(
    row: &eliot_store::GitResource,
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
    let deadline = Instant::now() + Duration::from_secs(30);
    let probe = crate::git_monitor::GitProbe::new()?;
    let common = Path::new(&row.common);
    let read = |name| cleanup_ref_oid(&probe, &row.repo, common, name, deadline);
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
            deadline,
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
    run_branch_ref_transaction(&probe, &row.repo, common, &transaction, deadline).await?;
    if read(reference).await?.is_some() {
        return Err(failed(Error::new(
            ErrorCode::BranchDeleteRefused,
            "Retained ref still present",
        )));
    }
    Ok(())
}

async fn ensure_branch_detached(
    probe: &crate::git_monitor::GitProbe,
    repo: &str,
    common: &Path,
    branch: &str,
    deadline: Instant,
) -> Result<()> {
    let binding = GitBinding {
        git_dir: common,
        common_dir: common,
    };
    let worktrees = probe
        .workspace_command_bound(
            Path::new(repo),
            &["worktree", "list", "--porcelain", "-z"],
            binding,
            deadline,
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::BranchReadFailed,
                "worktree attachments are unreadable",
            )
        })?;
    if worktrees.code != 0 {
        return Err(Error::new(
            ErrorCode::BranchReadFailed,
            "worktree attachments are unreadable",
        ));
    }
    let attached = format!("branch refs/heads/{branch}");
    if worktrees
        .stdout
        .split(|byte| *byte == 0)
        .any(|field| field == attached.as_bytes())
    {
        return Err(Error::new(
            ErrorCode::BranchCheckedOut,
            "branch is checked out in a live worktree",
        ));
    }
    Ok(())
}

pub(crate) async fn confirm_retirement(git: &CleanupGitBinding, oid: &str) -> Result<()> {
    let probe = crate::git_monitor::GitProbe::new()?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let common = Path::new(&git.common);
    let branch = format!("refs/heads/{}", git.branch);
    let archive = format!("refs/eliot/archive/{}", git.branch);
    if cleanup_ref_oid(&probe, &git.repo, common, &branch, deadline)
        .await?
        .is_some()
        || cleanup_ref_oid(&probe, &git.repo, common, &archive, deadline)
            .await?
            .as_deref()
            != Some(oid)
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "Local branch retirement is not confirmed",
        ));
    }
    Ok(())
}

async fn cleanup_ref_oid(
    probe: &crate::git_monitor::GitProbe,
    repo: &str,
    common: &Path,
    reference: &str,
    deadline: Instant,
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
    deadline: Instant,
) -> Result<Option<String>> {
    use crate::scripts::process::{ProcessFailure, ProcessOutcome};
    let binding = GitBinding {
        git_dir: common,
        common_dir: common,
    };
    let command = probe
        .prepare_workspace_command(
            Path::new(repo),
            &["update-ref", "--stdin"],
            binding,
            deadline,
        )
        .await?;
    let timeout = deadline.saturating_duration_since(Instant::now());
    if timeout.is_zero() {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "branch retirement deadline elapsed",
        ));
    }
    let (_keep_open, cancellation) = tokio::sync::watch::channel(false);
    match crate::scripts::process::run_owned_process(
        command,
        transaction.as_bytes().to_vec(),
        timeout,
        std::sync::Arc::new(eliot_core::SecretPolicy::default()),
        cancellation,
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

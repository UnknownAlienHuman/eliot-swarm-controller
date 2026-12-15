//! Fresh remote ancestry and branch classification for cleanup.

use super::{CleanupTransportOp, prove_remote_cleanup_ancestry, run_cleanup_transport};
use crate::{
    git_monitor::GitProbe,
    workspace_git::{
        WorkspaceGit,
        branch_retirement::valid_cleanup_branch,
        containment::{branch_rev_parse, merge_check_failed, proof_command, prove_containment},
    },
};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, WorkspacePreparation, api::is_git_oid};
use std::path::Path;
use tokio::{sync::watch, time::Instant};

/// Require the remote merge proof between the Workspace Git identity checks.
pub(crate) async fn require_early_reclaim_merge(
    git: &WorkspaceGit,
    data_root: &Path,
    preparation: &WorkspacePreparation,
    expected_tip: &str,
    deadline: Instant,
) -> Result<()> {
    git.require_early_reclaim_merge(
        preparation,
        expected_tip,
        deadline,
        |probe, common_dir| async move {
            prove_default_remote_ancestry(
                &probe,
                data_root,
                &preparation.repo_path,
                &common_dir,
                expected_tip,
                deadline,
            )
            .await
        },
    )
    .await
}

/// Require fresh remote ancestry between the stopped worktree identity checks.
pub(crate) async fn require_stopped_worktree_retirement(
    git: &WorkspaceGit,
    data_root: &Path,
    preparation: &WorkspacePreparation,
    expected_tip: &str,
    deadline: Instant,
) -> Result<()> {
    git.require_stopped_worktree_retirement(
        preparation,
        expected_tip,
        deadline,
        |probe, common_dir, branch| async move {
            let default = prove_default_remote_ancestry(
                &probe,
                data_root,
                &preparation.repo_path,
                &common_dir,
                expected_tip,
                deadline,
            )
            .await;
            if let Err(default_error) = default {
                let branch = branch
                    .as_deref()
                    .and_then(|reference| reference.strip_prefix("refs/heads/"))
                    .ok_or(default_error)?;
                prove_pushed_worktree_tip(
                    &probe,
                    data_root,
                    &preparation.repo_path,
                    &common_dir,
                    branch,
                    expected_tip,
                    deadline,
                )
                .await?;
            }
            Ok(())
        },
    )
    .await
}

pub(crate) struct BranchClassification {
    pub(crate) present: bool,
    pub(crate) remote: String,
    pub(crate) url: String,
    pub(crate) tip: String,
}

async fn prove_default_remote_ancestry(
    probe: &GitProbe,
    data_root: &Path,
    checkout: &str,
    common: &Path,
    tip: &str,
    deadline: Instant,
) -> Result<()> {
    // Match the project default readback: origin's default branch, resolved
    // at the remote itself instead of through the local origin/HEAD ref.
    let remote = "origin";
    let url = branch_remote_url(probe, common, remote, deadline).await?;
    let (branch, advertised) = branch_default(data_root, checkout, remote, &url, None).await?;
    prove_remote_cleanup_ancestry(
        data_root,
        checkout,
        common,
        &url,
        (&branch, &advertised),
        tip,
        deadline,
    )
    .await
}

/// Prove the exact worktree tip on the branch advertised by its upstream.
async fn prove_pushed_worktree_tip(
    probe: &GitProbe,
    data_root: &Path,
    checkout: &str,
    common: &Path,
    branch: &str,
    tip: &str,
    deadline: Instant,
) -> Result<()> {
    let local_ref = format!("refs/heads/{branch}");
    let remote = branch_upstream_remote(probe, common, &local_ref, deadline).await?;
    let url = branch_remote_url(probe, common, &remote, deadline).await?;
    let upstream = proof_command(
        probe,
        common,
        &["for-each-ref", "--format=%(upstream:remoteref)", &local_ref],
        deadline,
    )
    .await?;
    if upstream.code != 0 {
        return Err(merge_check_failed());
    }
    let upstream = std::str::from_utf8(&upstream.stdout)
        .map_err(|_| merge_check_failed())?
        .trim();
    let branch = match upstream {
        "" => branch,
        name => name
            .strip_prefix("refs/heads/")
            .ok_or_else(merge_check_failed)?,
    };
    if !valid_cleanup_branch(branch) {
        return Err(merge_check_failed());
    }
    let remote_ref = format!("refs/heads/{branch}");
    let heads = run_cleanup_transport(
        data_root,
        checkout,
        &remote,
        &url,
        Some(branch),
        CleanupTransportOp::ListHeads,
        None,
    )
    .await?;
    if heads.interrupted || !heads.quiescent || heads.exit_code != Some(0) {
        return Err(merge_check_failed());
    }
    let output = std::str::from_utf8(&heads.stdout).map_err(|_| merge_check_failed())?;
    let advertised = output
        .lines()
        .find_map(|line| {
            let (oid, name) = line.split_once('\t')?;
            (name == remote_ref && is_git_oid(oid)).then_some(oid)
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Ahead,
                "the stopped checkout has no matching advertised upstream branch",
            )
        })?;
    prove_remote_cleanup_ancestry(
        data_root,
        checkout,
        common,
        &url,
        (branch, advertised),
        tip,
        deadline,
    )
    .await
}

/// Preserve the upstream safety gate for explicit remote deletion.
pub(crate) async fn classify_branch(
    data_root: &Path,
    checkout: &str,
    common: &Path,
    branch: &str,
    cancellation: watch::Receiver<bool>,
) -> Result<BranchClassification> {
    if !valid_cleanup_branch(branch) {
        return Err(Error::new(
            ErrorCode::InvalidBranch,
            "branch name is not admissible",
        ));
    }
    let repo = common;
    let probe = GitProbe::new()?;
    let branch_ref = format!("refs/heads/{branch}");
    let remote = branch_upstream_remote(&probe, repo, &branch_ref, None).await?;
    let url = branch_remote_url(&probe, repo, &remote, None).await?;
    let default_tip = fetch_default_tip(
        &probe,
        data_root,
        checkout,
        repo,
        &remote,
        &url,
        cancellation.clone(),
    )
    .await?;
    let tip = branch_rev_parse(&probe, repo, &branch_ref, ErrorCode::BranchAbsent, None).await?;
    let upstream = branch_upstream_tip(&probe, repo, &branch_ref, &remote, branch).await?;
    let unpushed = match upstream.as_deref() {
        Some(upstream) => {
            let count = probe
                .workspace_command(
                    repo,
                    &["rev-list", "--max-count=1", &format!("{upstream}..{tip}")],
                    None,
                )
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::BranchReadFailed,
                        "branch ahead check is unavailable",
                    )
                })?;
            if count.code != 0 {
                return Err(Error::new(
                    ErrorCode::BranchReadFailed,
                    "branch ahead check did not complete",
                ));
            }
            !count.stdout.is_empty()
        }
        None => false,
    };
    if unpushed {
        return Err(Error::new(
            ErrorCode::Ahead,
            "branch carries commits its upstream tracking ref lacks",
        ));
    }
    prove_containment(&probe, repo, &tip, &default_tip, None).await?;
    let remote_heads = run_cleanup_transport(
        data_root,
        checkout,
        &remote,
        &url,
        Some(branch),
        CleanupTransportOp::ListHeads,
        Some(cancellation),
    )
    .await
    .map_err(|_| {
        Error::new(
            ErrorCode::RemoteCheckFailed,
            "branch remote check is unavailable",
        )
    })?;
    if remote_heads.interrupted || !remote_heads.quiescent || remote_heads.exit_code != Some(0) {
        return Err(Error::new(
            ErrorCode::RemoteCheckFailed,
            "branch remote check did not complete",
        ));
    }
    if upstream.is_none() && !remote_heads.stdout.is_empty() {
        return Err(Error::new(
            ErrorCode::RemoteCheckFailed,
            "remote branch exists without a freshly resolved tracking tip",
        ));
    }
    let present = super::parse_remote_ref(&remote_heads.stdout, &branch_ref)?.is_some();
    Ok(BranchClassification {
        remote,
        url,
        tip,
        present,
    })
}

async fn fetch_default_tip(
    probe: &GitProbe,
    data_root: &Path,
    checkout: &str,
    repo: &Path,
    remote: &str,
    url: &str,
    cancellation: watch::Receiver<bool>,
) -> Result<String> {
    // A fresh fetch through the same isolated transport as the approved
    // fetch action: private view, isolated HOME and config, no
    // credentials, only file/HTTPS/HTTP/git. It updates remote-tracking
    // refs but never deletes a branch; deletion happens only at apply.
    // No classification is trusted without this fetch completing.
    let fetch = run_cleanup_transport(
        data_root,
        checkout,
        remote,
        url,
        None,
        CleanupTransportOp::FetchPrune,
        Some(cancellation.clone()),
    )
    .await
    .map_err(|error| match error.code.as_str() {
        "unsupported" => Error::new(
            ErrorCode::RemoteTransportUnsupported,
            "upstream transport is not file, HTTPS, HTTP or git",
        ),
        "invalid_remote" | "invalid" => Error::new(
            ErrorCode::InvalidRemote,
            "upstream remote is not admissible",
        ),
        _ => Error::new(
            ErrorCode::FetchFailed,
            format!("branch upstream fetch failed: {}", error.message),
        ),
    })?;
    if fetch.interrupted || !fetch.quiescent || fetch.exit_code != Some(0) {
        return Err(Error::new(
            ErrorCode::FetchFailed,
            "branch upstream fetch did not complete",
        ));
    }
    let (default_name, advertised_tip) =
        branch_default(data_root, checkout, remote, url, Some(cancellation)).await?;
    let default_ref = format!("refs/remotes/{remote}/{default_name}");
    let default_tip =
        branch_rev_parse(probe, repo, &default_ref, ErrorCode::NoDefaultBranch, None).await?;
    if default_tip != advertised_tip {
        return Err(Error::new(
            ErrorCode::NoDefaultBranch,
            "upstream HEAD changed since the fetch",
        ));
    }
    Ok(default_tip)
}

async fn branch_upstream_remote(
    probe: &crate::git_monitor::GitProbe,
    repo: &Path,
    branch_ref: &str,
    deadline: impl Into<Option<Instant>>,
) -> Result<String> {
    let deadline = deadline.into();
    let remote = probe
        .workspace_command(
            repo,
            &[
                "for-each-ref",
                "--format=%(upstream:remotename)",
                branch_ref,
            ],
            deadline,
        )
        .await
        .map_err(|_| Error::new(ErrorCode::BranchReadFailed, "branch upstream is unreadable"))?;
    if remote.code != 0 {
        return Err(Error::new(
            ErrorCode::BranchReadFailed,
            "branch upstream is unreadable",
        ));
    }
    let name = String::from_utf8(remote.stdout).map_err(|_| {
        Error::new(
            ErrorCode::BranchReadFailed,
            "branch upstream is not Unicode",
        )
    })?;
    let name = name.trim();
    if !name.is_empty() {
        return Ok(name.to_owned());
    }
    let origin = probe
        .workspace_command(repo, &["remote", "get-url", "origin"], deadline)
        .await
        .map_err(|_| Error::new(ErrorCode::NoUpstreamRemote, "branch has no upstream remote"))?;
    if origin.code != 0 {
        return Err(Error::new(
            ErrorCode::NoUpstreamRemote,
            "branch has no upstream remote",
        ));
    }
    Ok("origin".to_owned())
}

/// Read the exact remote URL from local repository config. The URL is
/// validated as an endpoint by the isolated transport before any network
/// use; only file/HTTPS/HTTP/git transports are admitted.
pub(crate) async fn branch_remote_url(
    probe: &crate::git_monitor::GitProbe,
    repo: &Path,
    remote: &str,
    deadline: impl Into<Option<Instant>>,
) -> Result<String> {
    let deadline = deadline.into();
    let key = format!("remote.{remote}.url");
    let configured = probe
        .workspace_command(repo, &["config", "--get", &key], deadline)
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::NoUpstreamRemote,
                "branch remote URL is unreadable",
            )
        })?;
    if configured.code != 0 {
        return Err(Error::new(
            ErrorCode::NoUpstreamRemote,
            "branch has no configured upstream remote",
        ));
    }
    let url = String::from_utf8(configured.stdout).map_err(|_| {
        Error::new(
            ErrorCode::NoUpstreamRemote,
            "branch remote URL is not Unicode",
        )
    })?;
    let url = url.trim().to_owned();
    if url.is_empty() || url.len() > 4096 || url.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::NoUpstreamRemote,
            "branch remote URL is not admissible",
        ));
    }
    Ok(url)
}

pub(crate) async fn branch_default(
    data_root: &Path,
    checkout: &str,
    remote: &str,
    url: &str,
    cancellation: Option<watch::Receiver<bool>>,
) -> Result<(String, String)> {
    // The upstream HEAD symref is read fresh from the remote through the
    // isolated transport; a stale local remote-HEAD pointer alone never
    // decides the default branch.
    if let Ok(symref) = run_cleanup_transport(
        data_root,
        checkout,
        remote,
        url,
        None,
        CleanupTransportOp::ListSymrefHead,
        cancellation,
    )
    .await
        && symref.exit_code == Some(0)
        && symref.quiescent
        && !symref.interrupted
    {
        let output = String::from_utf8_lossy(&symref.stdout);
        let head = output
            .lines()
            .find_map(|line| line.strip_suffix("\tHEAD").filter(|oid| is_git_oid(oid)));
        for line in output.lines() {
            if let Some(head) = head
                && let Some(rest) = line.strip_prefix("ref: ")
                && rest.split_whitespace().nth(1) == Some("HEAD")
                && let Some(name) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|reference| reference.strip_prefix("refs/heads/"))
                && valid_cleanup_branch(name)
            {
                return Ok((name.to_owned(), head.to_owned()));
            }
        }
    }
    Err(Error::new(
        ErrorCode::NoDefaultBranch,
        "upstream default branch is unreadable",
    ))
}

async fn branch_upstream_tip(
    probe: &crate::git_monitor::GitProbe,
    repo: &Path,
    branch_ref: &str,
    remote: &str,
    branch: &str,
) -> Result<Option<String>> {
    let upstream = probe
        .workspace_command(
            repo,
            &["for-each-ref", "--format=%(upstream)", branch_ref],
            None,
        )
        .await
        .map_err(|_| Error::new(ErrorCode::BranchReadFailed, "branch upstream is unreadable"))?;
    if upstream.code != 0 {
        return Err(Error::new(
            ErrorCode::BranchReadFailed,
            "branch upstream is unreadable",
        ));
    }
    let name = std::str::from_utf8(&upstream.stdout).map_err(|_| {
        Error::new(
            ErrorCode::BranchReadFailed,
            "branch upstream is not Unicode",
        )
    })?;
    let name = name.trim();
    let same_name = format!("refs/remotes/{remote}/{branch}");
    // A configured ref can disappear during the fresh prune. In that case
    // still check the remote branch with the same name as the local branch.
    for reference in [name, same_name.as_str()]
        .into_iter()
        .filter(|name| !name.is_empty())
    {
        match branch_rev_parse(probe, repo, reference, ErrorCode::BranchAbsent, None).await {
            Ok(oid) => return Ok(Some(oid)),
            Err(error) if error.code == ErrorCode::BranchAbsent => {}
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

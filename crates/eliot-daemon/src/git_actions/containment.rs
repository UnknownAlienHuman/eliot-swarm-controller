use super::{CleanupTransportOp, run_cleanup_transport};
use crate::workspace_git::branch_retirement::valid_cleanup_branch;
use eliot_core::{Error, ErrorCode, Result, api::is_git_oid};
use std::path::Path;
use tokio::{sync::watch, time::Instant};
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
    checkout: &str,
    remote: &str,
    url: &str,
    cancellation: Option<watch::Receiver<bool>>,
) -> Result<(String, String)> {
    // Read the remote HEAD, not the cached upstream pointer.
    if let Ok(symref) = run_cleanup_transport(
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

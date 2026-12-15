//! Local Git content proof and branch readback.

use crate::git_monitor::{Captured, GitProbe};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, api::is_git_oid};
use std::{collections::BTreeMap, path::Path, time::Duration};
use tokio::time::Instant;

const CONTENT_TIME: Duration = Duration::from_secs(6);

pub(crate) async fn prove_containment(
    probe: &GitProbe,
    repo: &Path,
    tip: &str,
    default_tip: &str,
    deadline: impl Into<Option<Instant>>,
) -> Result<()> {
    let deadline = deadline
        .into()
        .map(|at| at.min(Instant::now() + CONTENT_TIME));
    if repo
        .join("info/grafts")
        .try_exists()
        .map_err(|_| merge_check_failed())?
    {
        return Err(merge_check_failed());
    }
    match proof_command(
        probe,
        repo,
        &["merge-base", "--is-ancestor", tip, default_tip],
        deadline,
    )
    .await?
    .code
    {
        0 => return Ok(()),
        1 => {}
        _ => return Err(merge_check_failed()),
    }

    let shallow = proof_command(
        probe,
        repo,
        &["rev-parse", "--is-shallow-repository"],
        deadline,
    )
    .await?;
    if shallow.code != 0 || !matches!(shallow.stdout.as_slice(), b"false\n" | b"false\r\n") {
        return Err(merge_check_failed());
    }
    let base = proof_command(
        probe,
        repo,
        &["merge-base", "--all", tip, default_tip],
        deadline,
    )
    .await?;
    match base.code {
        0 => {}
        1 => return Err(content_not_at_tip()),
        _ => return Err(merge_check_failed()),
    }
    let base = std::str::from_utf8(&base.stdout)
        .ok()
        .map(str::trim)
        .filter(|oid| is_git_oid(oid))
        .ok_or_else(merge_check_failed)?;

    let delta = tree_delta(probe, repo, base, tip, deadline).await?;
    let expected = raw_entries(&delta)?;
    if !expected.is_empty()
        && delta_matches(probe, repo, base, default_tip, &expected, deadline).await?
    {
        return Ok(());
    }
    Err(content_not_at_tip())
}

async fn delta_matches(
    probe: &GitProbe,
    repo: &Path,
    base: &str,
    commit: &str,
    expected: &BTreeMap<&[u8], &[u8]>,
    deadline: Option<Instant>,
) -> Result<bool> {
    let delta = tree_delta(probe, repo, base, commit, deadline).await?;
    let actual = raw_entries(&delta)?;
    Ok(expected
        .iter()
        .all(|(path, entry)| actual.get(path) == Some(entry)))
}

// Compare the whole branch's net delta at one upstream commit. Raw entries
// include modes and full object IDs; no attributes, merge drivers or rename
// heuristics participate, and other upstream paths may differ.
async fn tree_delta(
    probe: &GitProbe,
    repo: &Path,
    base: &str,
    tip: &str,
    deadline: Option<Instant>,
) -> Result<Vec<u8>> {
    let result = proof_command(
        probe,
        repo,
        &[
            "diff-tree",
            "--raw",
            "--no-commit-id",
            "--no-abbrev",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "--ignore-submodules=none",
            "-r",
            "-z",
            base,
            tip,
            "--",
        ],
        deadline,
    )
    .await?;
    if result.code != 0 {
        return Err(merge_check_failed());
    }
    Ok(result.stdout)
}

fn raw_entries(bytes: &[u8]) -> Result<BTreeMap<&[u8], &[u8]>> {
    if bytes.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut fields = bytes
        .strip_suffix(b"\0")
        .ok_or_else(merge_check_failed)?
        .split(|byte| *byte == 0);
    let mut entries = BTreeMap::new();
    while let Some(entry) = fields.next() {
        let path = fields.next().ok_or_else(merge_check_failed)?;
        if !entry.starts_with(b":") || path.is_empty() || entries.insert(path, entry).is_some() {
            return Err(merge_check_failed());
        }
    }
    Ok(entries)
}

pub(crate) async fn proof_command(
    probe: &GitProbe,
    repo: &Path,
    args: &[&str],
    deadline: impl Into<Option<Instant>>,
) -> Result<Captured> {
    let deadline = deadline.into();
    probe
        .workspace_command(repo, args, deadline)
        .await
        .map_err(|_| {
            if deadline.is_some_and(|at| Instant::now() >= at) {
                Error::new(
                    ErrorCode::MergeScanDeadline,
                    "upstream content scan timed out",
                )
            } else {
                merge_check_failed()
            }
        })
}

pub(crate) fn merge_check_failed() -> Error {
    Error::new(
        ErrorCode::MergeCheckFailed,
        "exact upstream containment is unavailable",
    )
}

fn content_not_at_tip() -> Error {
    Error::new(
        ErrorCode::ContentNotAtTip,
        "branch changes are absent from the current upstream default tip",
    )
}

pub(crate) async fn branch_rev_parse(
    probe: &crate::git_monitor::GitProbe,
    repo: &Path,
    reference: &str,
    missing_code: ErrorCode,
    deadline: impl Into<Option<Instant>>,
) -> Result<String> {
    let parsed = probe
        .workspace_command(repo, &["rev-parse", "--verify", reference], deadline)
        .await
        .map_err(|_| Error::new(ErrorCode::BranchReadFailed, "branch tip is unreadable"))?;
    if parsed.code != 0 {
        return Err(Error::new(missing_code, "branch reference is absent"));
    }
    let oid = String::from_utf8(parsed.stdout)
        .map_err(|_| Error::new(ErrorCode::BranchReadFailed, "branch tip is not Unicode"))?;
    let oid = oid.trim().to_owned();
    if !eliot_core::api::is_git_oid(&oid) {
        return Err(Error::new(
            ErrorCode::BranchReadFailed,
            "branch tip is not an object id",
        ));
    }
    Ok(oid)
}

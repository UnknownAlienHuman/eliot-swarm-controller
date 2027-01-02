//! The daemon's own Task records live in a daemon-owned bare repository
//! outside the project's Git common directory.

use crate::git_monitor::GitProbe;
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, SecretPolicy};
use serde_json::Value;
use std::path::Path;
use tokio::time::Instant;

mod task_inputs;
pub(crate) mod task_record_reads;
pub(crate) use task_inputs::{render_task_definition, render_task_input_context};

const CONTRACT_MAIL: &str = "\nBefore `swarm task done`, read your unread contract mail with `swarm msg inbox` \
    and settle any overlap with the named Task via `swarm msg send --to task:<id> --thread contract:<name>`.\n";
const COORDINATION: &str = "See edits with `swarm who <path>`, announce plans with `swarm claim set <glob>`, share project facts with `swarm var set/get/list`.\n";
const ROUTING: &str = "Do not ask what the architecture already decides: if a model is exhausted, use the next allowed route.\n";
pub(crate) const COMMIT_GUIDANCE: &str = "\nCommit your changes on this branch before `swarm task done`; \
    this Task authorizes those commits, but only the integrator may push or merge. \
    If you need an answer, use `swarm task blocked` because nobody answers dialogs during a Task.\n";

// The comparison base belongs to the Workspace, not the exported Task revision.
pub(crate) fn workspace_card_guidance(
    role: eliot_core::AttemptRole,
    base: &str,
    kind: eliot_core::api::TaskKind,
) -> String {
    if role != eliot_core::AttemptRole::Executor {
        return String::new();
    }
    let commits = match kind {
        eliot_core::api::TaskKind::Change => COMMIT_GUIDANCE,
        eliot_core::api::TaskKind::Report => "",
    };
    format!(
        "\n# Task branch\nFrozen base: `{base}`\n{CONTRACT_MAIL}{COORDINATION}{commits}{ROUTING}"
    )
}

pub(crate) fn matches_workspace_card(
    workspace: &eliot_store::TaskWorkspaceCustody,
    revision: i64,
    definition: &eliot_core::api::TaskDefinition,
    history: Option<&eliot_store::TaskRequestHistory>,
    actual: &[u8],
) -> Result<bool> {
    // Older generated cards predate required reading and included a rebase instruction.
    const REBASE: &str = "\nDo not merge newer main into this branch or rebase onto newer main. \
        The integrator rebuilds the result on fresh main. If the integrator requests \
        rework, integrate only the exact main commit it specifies.\n";
    let Ok(actual) = std::str::from_utf8(actual) else {
        return Ok(false);
    };
    let editor = history.map(|entry| entry.editor.as_str());
    let original = history.and_then(|entry| entry.original.as_deref());
    for (editor, original) in [(editor, original), (editor, None), (None, None)] {
        let card = task_inputs::render_card(
            &workspace.scope.task,
            revision,
            definition,
            editor,
            original,
            actual.contains(task_inputs::READING),
        )?;
        let Some(suffix) = actual.strip_prefix(&card) else {
            continue;
        };
        if suffix.is_empty() {
            return Ok(true);
        }
        if let Some(base) = workspace.comparison_base() {
            let current = workspace_card_guidance(workspace.attempt.role, base, definition.kind);
            if let Some((branch, _)) = current.split_once(CONTRACT_MAIL)
                && let Some(notes) = suffix.strip_prefix(branch)
            {
                let notes = notes.strip_prefix(REBASE).unwrap_or(notes);
                let guidance = &current[branch.len()..];
                let prior = guidance.replace(COORDINATION, "");
                return Ok(notes.is_empty()
                    || notes == CONTRACT_MAIL
                    || [guidance, &prior]
                        .into_iter()
                        .any(|g| notes == g || Some(notes) == g.strip_suffix(ROUTING)));
            }
        }
    }
    Ok(false)
}

/// A stored record can predate a registered secret. Mask before JSON escaping.
pub(crate) fn mask_record(value: &mut Value, policy: &SecretPolicy) {
    match value {
        Value::String(text) => {
            let safe = policy.payload_text(text);
            if safe != text {
                *text = safe.to_owned();
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|item| mask_record(item, policy)),
        Value::Object(fields) if fields.keys().any(|key| policy.contains_native_secret(key)) => {
            *value = Value::String(eliot_core::api::REDACTION_MARKER.into());
        }
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|item| mask_record(item, policy)),
        _ => {}
    }
}

pub(crate) fn check_record(value: &Value, policy: &SecretPolicy) -> Result<()> {
    if policy.contains_payload_secret(value) {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "Task record contains a credential",
        ));
    }
    Ok(())
}

fn first_line(output: &[u8]) -> Result<String> {
    std::str::from_utf8(output)
        .ok()
        .and_then(|text| text.lines().next())
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| Error::new(ErrorCode::Unavailable, "Git returned no value"))
}

async fn read_line(
    git: &GitProbe,
    root: &Path,
    args: &[&str],
    deadline: Instant,
) -> Result<String> {
    let output = git.workspace_command(root, args, deadline).await?;
    if output.code != 0 {
        return Err(Error::new(ErrorCode::Unavailable, "Git readback failed"));
    }
    first_line(&output.stdout)
}

async fn task_commit(
    git: &GitProbe,
    root: &Path,
    task_ref: &str,
    deadline: Instant,
) -> Option<String> {
    let target = format!("{task_ref}^{{commit}}");
    read_line(
        git,
        root,
        &["rev-parse", "--verify", "--quiet", &target],
        deadline,
    )
    .await
    .ok()
}

/// Whether this profile needs additional Git roots for staging.
/// This profile gate is separate from the worktree and branch checks below.
pub(crate) fn needs_commit_roots(harness: &str, profile: &Value) -> bool {
    eliot_core::api::HarnessCapabilities::of(harness).workspace_write_commit_roots
        && profile
            .get("permissions")
            .and_then(Value::as_str)
            .unwrap_or("workspace-write")
            == "workspace-write"
}

pub(crate) const REF_WRITE_REFUSAL: &str = "Managed workspace-write permits editing and staging. Git branch updates, including commits, are refused because granting the lock directory would expose other branches.";

/// Only the linked worktree index and object database are needed to stage
/// changes. Never grant a ref or reflog parent, even if it is empty today.
pub(crate) async fn commit_roots(workspace: &str, common: &str) -> Result<Vec<String>> {
    let git = crate::workspace_git::WorkspaceGit::new()?;
    let repo = git.repository(workspace, None).await?;
    let objects = repo.common_dir.join("objects");
    if !crate::workspace_git::git_path_matches(&repo.common_dir, Path::new(common))
        || repo.git_dir.parent() != Some(repo.common_dir.join("worktrees").as_path())
    {
        return Err(Error::new(
            ErrorCode::NativeNotDispatched,
            "Not a linked project worktree",
        ));
    }
    crate::git_monitor::reject_links(&objects)?;
    Ok([repo.git_dir, objects]
        .iter()
        .map(|p| eliot_core::display_path(&p.to_string_lossy()))
        .collect())
}

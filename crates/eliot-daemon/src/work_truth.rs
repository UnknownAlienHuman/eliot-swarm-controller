//! The daemon's own Task records live in a daemon-owned bare repository
//! outside the project's Git common directory.

use crate::git_monitor::{GitProbe, canonical_root};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, SecretPolicy, workspace_path_key};
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::Instant;

mod task_inputs;
pub(crate) mod task_record_reads;
pub(crate) use task_inputs::{render_task_definition, render_task_input_context};

const CONTRACT_MAIL: &str = "\nBefore `swarm task done`, read your unread contract mail with `swarm msg inbox` \
    and settle any overlap with the named Task via `swarm msg send --to task:<id> --thread contract:<name>`.\n";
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
        "\n# Task branch\nFrozen base: `{base}`\n\n\
         Do not merge newer main into this branch or rebase onto newer main. \
         The integrator rebuilds the result on fresh main. If the integrator requests \
         rework, integrate only the exact main commit it specifies.\n{CONTRACT_MAIL}{commits}"
    )
}

pub(crate) fn matches_workspace_card(
    workspace: &eliot_store::TaskWorkspaceCustody,
    revision: i64,
    definition: &eliot_core::api::TaskDefinition,
    history: Option<&eliot_store::TaskRequestHistory>,
    actual: &[u8],
) -> Result<bool> {
    // Policy may have changed since dispatch. Reproduce the full, omitted-original
    // and legacy cards from Store, never from file text.
    let editor = history.map(|entry| entry.editor.as_str());
    let original = history.and_then(|entry| entry.original.as_deref());
    for (editor, original) in [(editor, original), (editor, None), (None, None)] {
        let card = task_inputs::render_card(
            &workspace.scope.task,
            revision,
            definition,
            editor,
            original,
        )?;
        if actual == card.as_bytes()
            || workspace.comparison_base().is_some_and(|base| {
                let Some(suffix) = actual.strip_prefix(card.as_bytes()) else {
                    return false;
                };
                // Reproduce both earlier releases by removing whole generated paragraphs.
                let current =
                    workspace_card_guidance(workspace.attempt.role, base, definition.kind);
                let previous = current.strip_suffix(COMMIT_GUIDANCE).unwrap_or(&current);
                let legacy = previous.strip_suffix(CONTRACT_MAIL).unwrap_or(previous);
                [current.as_str(), previous, legacy]
                    .iter()
                    .any(|s| suffix == s.as_bytes())
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

const IDENTITY: [&str; 6] = [
    "-c",
    "user.name=Eliot Swarm",
    "-c",
    "user.email=swarm@eliot.invalid",
    "-c",
    "commit.gpgSign=false",
];
const GIT_TIME: Duration = Duration::from_secs(30);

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

async fn input_line(
    git: &GitProbe,
    root: &Path,
    args: &[&str],
    input: &[u8],
    deadline: Instant,
) -> Result<String> {
    let output = git
        .workspace_input_command(root, args, input, deadline)
        .await?;
    if output.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Git task record step failed",
        ));
    }
    first_line(&output.stdout)
}

async fn write_blob(
    git: &GitProbe,
    root: &Path,
    bytes: &[u8],
    deadline: Instant,
) -> Result<String> {
    input_line(
        git,
        root,
        &["hash-object", "-w", "--stdin", "--no-filters"],
        bytes,
        deadline,
    )
    .await
}

/// Keep oversized refusal evidence reachable across private Git GC. A blob's
/// name is its content identity, so repeated observations share one pin.
pub(crate) async fn retain_main_history(data_root: &Path, history: &str) -> Result<String> {
    let _lane = crate::work_truth_repo::write_lane().await;
    let root = crate::work_truth_repo::open_without_workspace(data_root, true)
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                "Task evidence repository is missing",
            )
        })?;
    let git = GitProbe::new()?;
    let deadline = Instant::now() + GIT_TIME;
    let oid = write_blob(&git, &root, history.as_bytes(), deadline).await?;
    if !eliot_core::api::is_git_oid(&oid) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid Task evidence blob",
        ));
    }
    let reference = format!("refs/eliot/main-history/{oid}");
    let created = git
        .workspace_command(
            &root,
            &["update-ref", "--no-deref", &reference, &oid, ""],
            deadline,
        )
        .await;
    if !created.is_ok_and(|output| output.code == 0)
        && read_line(
            &git,
            &root,
            &["show-ref", "--verify", "--hash", &reference],
            Instant::now() + GIT_TIME,
        )
        .await?
            != oid
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task evidence pin changed",
        ));
    }
    Ok(oid)
}

async fn write_tree(
    git: &GitProbe,
    root: &Path,
    entries: &[(String, String, String, String)],
    deadline: Instant,
) -> Result<String> {
    let mut input = Vec::new();
    for (mode, kind, oid, name) in entries {
        input.extend_from_slice(format!("{mode} {kind} {oid}\t{name}").as_bytes());
        input.push(0);
    }
    input_line(git, root, &["mktree", "-z"], &input, deadline).await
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

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TaskExportOutcome {
    Published(String),
    Conflict(&'static str),
}

enum TaskDefinitionRef {
    Absent,
    Oid(String),
    Unexpected,
}

/// Publish one Store task-definition revision into its private, parented Git
/// history. The ref is deliberately separate from the legacy task refs above.
pub(crate) async fn export_task_revision(
    data_root: &Path,
    task_id: &str,
    rev: i64,
    parent_rev: Option<i64>,
    parent_oid: Option<&str>,
    text: &str,
) -> Result<TaskExportOutcome> {
    let parsed = ulid::Ulid::from_string(task_id)
        .map_err(|_| Error::new(ErrorCode::Invalid, "task definition id is invalid"))?;
    if parsed.to_string() != task_id || rev < 1 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "task definition metadata is invalid",
        ));
    }
    if parent_rev != (rev > 1).then_some(rev - 1)
        || parent_rev.is_some() != parent_oid.is_some()
        || parent_oid.is_some_and(|oid| !eliot_core::api::is_git_oid(oid))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "task definition parent is invalid",
        ));
    }
    let _write_lane = crate::work_truth_repo::write_lane().await;
    let Some(root) =
        crate::work_truth_repo::open_without_workspace(data_root, parent_oid.is_none()).await?
    else {
        return Ok(TaskExportOutcome::Conflict(
            "Task definition repository is missing.",
        ));
    };
    let git = GitProbe::new()?;
    let deadline = Instant::now() + GIT_TIME;
    let reference = format!("refs/eliot/task-definitions/{task_id}");
    // An empty normal CAS value requires a nonexistent ref in either object format.
    let expected_parent = parent_oid.unwrap_or("");
    let path = format!("tasks/{task_id}/task.md");
    let digest = eliot_core::api::sha256_hex(text.as_bytes());
    let parent = parent_rev.map_or_else(|| "none".to_owned(), |value| value.to_string());
    let message = format!(
        "eliot task definition\ntask: {task_id}\nrev: {rev}\nparent-rev: {parent}\nparent-oid: {}\ncontent-sha256: {digest}",
        parent_oid.unwrap_or("none"),
    );
    let identity = TaskRevisionIdentity {
        parent_oid,
        message: &message,
        path: &path,
        digest: &digest,
    };

    match read_task_definition_ref(&git, &root, &reference, deadline).await? {
        TaskDefinitionRef::Oid(oid) if oid == expected_parent => {}
        TaskDefinitionRef::Oid(oid) => {
            if task_definition_matches(&git, &root, &oid, &identity, deadline).await? {
                return Ok(TaskExportOutcome::Published(oid));
            }
            return Ok(TaskExportOutcome::Conflict(
                "Task definition ref has an unexpected tip.",
            ));
        }
        TaskDefinitionRef::Absent if parent_oid.is_some() => {
            return Ok(TaskExportOutcome::Conflict(
                "Task definition parent ref is missing.",
            ));
        }
        TaskDefinitionRef::Absent => {}
        TaskDefinitionRef::Unexpected => {
            return Ok(TaskExportOutcome::Conflict(
                "Task definition ref has an unexpected type.",
            ));
        }
    }

    let blob = write_blob(&git, &root, text.as_bytes(), deadline).await?;
    let task_tree = write_tree(
        &git,
        &root,
        &[(
            "100644".to_owned(),
            "blob".to_owned(),
            blob,
            "task.md".to_owned(),
        )],
        deadline,
    )
    .await?;
    let id_tree = write_tree(
        &git,
        &root,
        &[(
            "040000".to_owned(),
            "tree".to_owned(),
            task_tree,
            task_id.to_owned(),
        )],
        deadline,
    )
    .await?;
    let tree = write_tree(
        &git,
        &root,
        &[(
            "040000".to_owned(),
            "tree".to_owned(),
            id_tree,
            "tasks".to_owned(),
        )],
        deadline,
    )
    .await?;
    let mut commit_args = IDENTITY.to_vec();
    commit_args.extend(["commit-tree", tree.as_str(), "--no-gpg-sign"]);
    if let Some(parent) = parent_oid {
        commit_args.extend(["-p", parent]);
    }
    commit_args.extend(["-m", message.as_str()]);
    let commit = input_line(&git, &root, &commit_args, &[], deadline).await?;
    let updated = git
        .workspace_input_command(
            &root,
            &[
                "update-ref",
                "--no-deref",
                &reference,
                &commit,
                expected_parent,
            ],
            &[],
            deadline,
        )
        .await;
    if updated.is_ok_and(|reply| reply.code == 0) {
        return Ok(TaskExportOutcome::Published(commit));
    }

    let deadline = Instant::now() + GIT_TIME;
    match read_task_definition_ref(&git, &root, &reference, deadline).await? {
        TaskDefinitionRef::Oid(oid)
            if oid != expected_parent
                && task_definition_matches(&git, &root, &oid, &identity, deadline).await? =>
        {
            Ok(TaskExportOutcome::Published(oid))
        }
        TaskDefinitionRef::Oid(oid) if oid == expected_parent => Err(Error::new(
            ErrorCode::Unavailable,
            "Task definition export CAS did not publish",
        )),
        TaskDefinitionRef::Absent if parent_oid.is_none() => Err(Error::new(
            ErrorCode::Unavailable,
            "Task definition export CAS did not publish",
        )),
        _ => Ok(TaskExportOutcome::Conflict(
            "Task definition ref changed during publication.",
        )),
    }
}

async fn read_task_definition_ref(
    git: &GitProbe,
    root: &Path,
    reference: &str,
    deadline: Instant,
) -> Result<TaskDefinitionRef> {
    let result = git
        .workspace_command(
            root,
            &[
                "for-each-ref",
                "--count=1",
                "--format=%(refname)%00%(objectname)%00%(symref)%00%(objecttype)",
                reference,
            ],
            deadline,
        )
        .await?;
    if result.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "task definition ref read failed",
        ));
    }
    if result.stdout.is_empty() {
        return Ok(TaskDefinitionRef::Absent);
    }
    let raw = first_line(&result.stdout)?;
    let mut fields = raw.split('\0');
    match (fields.next(), fields.next(), fields.next(), fields.next()) {
        (Some(name), Some(oid), Some(""), Some("commit"))
            if name == reference && eliot_core::api::is_git_oid(oid) =>
        {
            Ok(TaskDefinitionRef::Oid(oid.to_owned()))
        }
        _ => Ok(TaskDefinitionRef::Unexpected),
    }
}

struct TaskRevisionIdentity<'a> {
    parent_oid: Option<&'a str>,
    message: &'a str,
    path: &'a str,
    digest: &'a str,
}

async fn task_definition_matches(
    git: &GitProbe,
    root: &Path,
    oid: &str,
    identity: &TaskRevisionIdentity<'_>,
    deadline: Instant,
) -> Result<bool> {
    let show = git
        .workspace_command(root, &["show", "-s", "--format=%P%x00%B", oid], deadline)
        .await?;
    if show.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "task definition read failed",
        ));
    }
    let body = std::str::from_utf8(&show.stdout)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "task definition read failed"))?;
    let (parents, message) = body
        .split_once('\0')
        .ok_or_else(|| Error::new(ErrorCode::Unavailable, "task definition read failed"))?;
    if parents != identity.parent_oid.unwrap_or("")
        || message.trim_end_matches(['\r', '\n']) != identity.message
    {
        return Ok(false);
    }
    let path = format!("{oid}:{}", identity.path);
    let tree = git
        .workspace_command(root, &["cat-file", "blob", &path], deadline)
        .await?;
    Ok(tree.code == 0 && eliot_core::api::sha256_hex(&tree.stdout) == identity.digest)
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
pub(crate) async fn commit_roots(
    workspace: &str,
    branch: &str,
    original_branch: &str,
) -> Result<Vec<String>> {
    if branch != original_branch {
        return Err(Error::new(
            ErrorCode::NativeNotDispatched,
            "workspace-write refused after a verified branch switch: Git writes cannot be confined to the new branch. Your checkout is preserved. Save your work and return to the original managed branch before resuming",
        ));
    }
    staging_roots(workspace, original_branch).await.ok_or_else(|| {
        Error::new(
            ErrorCode::NativeNotDispatched,
            "workspace-write refused: cannot verify the managed branch and Git staging directories",
        )
    })
}

async fn staging_roots(workspace: &str, branch: &str) -> Option<Vec<String>> {
    let git = GitProbe::new().ok()?;
    let root = canonical_root(workspace).ok()?;
    let deadline = Instant::now() + GIT_TIME;
    let full_ref = format!("refs/heads/{branch}");
    let head = read_line(
        &git,
        &root,
        &["symbolic-ref", "--no-recurse", "-q", "HEAD"],
        deadline,
    )
    .await
    .ok()?;
    if head != full_ref {
        return None;
    }
    let verified = git
        .workspace_command(
            &root,
            &["show-ref", "--verify", "--quiet", &full_ref],
            deadline,
        )
        .await
        .ok()?;
    if verified.code != 0 {
        return None;
    }
    let paths = git
        .workspace_command(
            &root,
            &[
                "rev-parse",
                "--path-format=absolute",
                "--git-dir",
                "--git-common-dir",
            ],
            deadline,
        )
        .await
        .ok()?;
    if paths.code != 0 {
        return None;
    }
    let text = String::from_utf8(paths.stdout).ok()?;
    let mut lines = text.lines();
    let admin = PathBuf::from(lines.next()?);
    let common = PathBuf::from(lines.next()?);
    let canonical_admin = fs::canonicalize(&admin).ok()?;
    let canonical_common = fs::canonicalize(&common).ok()?;
    if lines.next().is_some()
        || !same_workspace_path(&canonical_admin, &admin)
        || !same_workspace_path(&canonical_common, &common)
        || !same_workspace_path(admin.parent()?, &common.join("worktrees"))
        || !plain_directory(&common.join("worktrees"))
        || !plain_file(&admin.join("HEAD"))
        || !plain_directory(&admin)
        || !plain_directory(&common)
    {
        return None;
    }
    let objects = common.join("objects");
    if !plain_directory(&objects) {
        return None;
    }

    // Objects remain shared. Neither directory contains the repository's
    // branch refs, their locks, packed-refs, or branch reflogs.
    Some(
        [admin, objects]
            .iter()
            .map(|path| {
                path.components()
                    .collect::<PathBuf>()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect(),
    )
}

#[cfg(windows)]
fn single_link(path: &Path, _metadata: &fs::Metadata) -> bool {
    crate::platform::windows::file_has_single_link(path)
}

#[cfg(unix)]
fn single_link(_path: &Path, metadata: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    metadata.nlink() == 1
}

fn plain_file(path: &Path) -> bool {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return false;
    };
    metadata.is_file() && !is_reparse_point(&metadata) && single_link(path, &metadata)
}

fn plain_directory(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .is_ok_and(|metadata| metadata.is_dir() && !is_reparse_point(&metadata))
}

#[cfg(windows)]
fn is_reparse_point(metadata: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

#[cfg(not(windows))]
fn is_reparse_point(metadata: &fs::Metadata) -> bool {
    metadata.file_type().is_symlink()
}

fn same_workspace_path(left: &Path, right: &Path) -> bool {
    left.to_str()
        .zip(right.to_str())
        .is_some_and(|(left, right)| workspace_path_key(left) == workspace_path_key(right))
}

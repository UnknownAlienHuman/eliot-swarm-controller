//! The daemon's own Task records live in a daemon-owned bare repository
//! outside the project's Git common directory.

use crate::git_monitor::{GitProbe, canonical_root};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, SecretPolicy, workspace_path_key};
use eliot_store::TaskInputs;
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::Instant;

mod task_inputs;
pub(crate) mod task_record_reads;
pub(crate) use task_inputs::{
    read_handoff_task, record_task_inputs, render_task_definition, render_task_input_context,
};

const GIT_TIME: Duration = Duration::from_secs(30);
const MAX_JOURNAL_BYTES: usize = 128 * 1024;
const JOURNAL_LEDGER_HEADER: &str = "eliot agent journal v1";
const LEGACY_JOURNAL_BYTES: &str = "legacy-bytes ";
const TRUNCATED_JOURNAL: &str = "[older journal entries removed]\n";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LegacyJournalMatch {
    Absent,
    Ambiguous,
    Exact,
}
const MAX_FACT_BYTES: usize = 6 * 1024;
const MAX_PATCH_BYTES: usize = 8 * 1024;
const IDENTITY: [&str; 6] = [
    "-c",
    "user.name=Eliot Swarm",
    "-c",
    "user.email=swarm@eliot.invalid",
    "-c",
    "commit.gpgSign=false",
];

pub(crate) struct TaskRecord {
    pub(crate) task_ref: String,
    pub(crate) text: String,
    pub(crate) card: Value,
    pub(crate) sources: Vec<TaskSource>,
    pub(crate) inputs: TaskInputs,
}

/// A task file saved with the record, already redacted.
pub(crate) struct TaskSource {
    pub(crate) name: String,
    pub(crate) text: String,
}

pub(crate) static CREDENTIAL_PATTERN: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(
    || {
        regex::Regex::new(concat!(
            r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----",
            r"|\b(?:sk-|gh[pousr]_|github_pat_|xox[baprs]-)[A-Za-z0-9_-]{16,}",
            r"|\b(?:AKIA|ASIA)[A-Z0-9]{16}\b",
            r#"|(?i:\b(?:authorization["']?\s*:\s*["']?bearer\s+|(?:[A-Z0-9]+_)*(?:api_key|access_key|token|password|secret)["']?\s*[:=]\s*["']?)[A-Za-z0-9_./+=-]{16,})"#,
        ))
        .expect("credential pattern is valid")
    },
);

/// Replace text shaped like a credential, for records no literal policy knows.
fn redact_credential_shapes(text: &str) -> String {
    static PRIVATE_KEY: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
            r"(?s)-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----.*?(?:-----END (?:[A-Z0-9]+ )*PRIVATE KEY-----|\z)",
        )
        .expect("private key pattern is valid")
    });
    let marker = regex::NoExpand(eliot_core::api::REDACTION_MARKER);
    let text = PRIVATE_KEY.replace_all(text, marker);
    CREDENTIAL_PATTERN
        .replace_all(&text, regex::NoExpand(eliot_core::api::REDACTION_MARKER))
        .into_owned()
}

/// Task text and report text as stored in Git: known secrets and anything
/// shaped like a credential are replaced.
pub(crate) fn redact_record(text: &str, policy: &SecretPolicy) -> String {
    redact_credential_shapes(&policy.redact_text(text))
}

pub(crate) fn redact_record_value(value: &mut Value, policy: &SecretPolicy) {
    match value {
        Value::String(text) => *text = redact_record(text, policy),
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| redact_record_value(value, policy)),
        Value::Object(values) => values
            .values_mut()
            .for_each(|value| redact_record_value(value, policy)),
        _ => {}
    }
}

pub(crate) fn task_ref(command: &eliot_core::Command) -> String {
    let identity = format!(
        "{}\0{}\0{}\0{}",
        command.target.as_deref().unwrap_or_default(),
        command.generation.unwrap_or_default(),
        command.id,
        command.created_at
    );
    let digest = eliot_core::api::inference::sha256_hex(identity.as_bytes());
    format!("refs/eliot/tasks/{digest}")
}

pub(crate) fn is_credential_path(path: &str) -> bool {
    let normalized = path.replace('\\', "/").to_ascii_lowercase();
    let components: Vec<_> = normalized.split('/').collect();
    let name = components.last().copied().unwrap_or_default();
    let public_env = [".env.example", ".env.sample", ".env.template", ".env.dist"];
    let env_file = name == ".env" || (name.starts_with(".env.") && !public_env.contains(&name));
    let credential_token = name
        .split(|character: char| !character.is_ascii_alphanumeric())
        .any(|token| {
            matches!(
                token,
                "secret"
                    | "secrets"
                    | "credential"
                    | "credentials"
                    | "token"
                    | "tokens"
                    | "key"
                    | "keys"
                    | "apikey"
                    | "privatekey"
            )
        });
    env_file
        || credential_token
        || components.iter().any(|part| {
            matches!(
                *part,
                ".ssh" | ".aws" | ".gnupg" | "secrets" | "credentials" | "tokens"
            )
        })
        || matches!(
            name,
            ".netrc" | ".npmrc" | ".pypirc" | "credentials" | "credentials.json"
        )
        || [".pem", ".p12", ".pfx", ".key", ".jks", ".keystore"]
            .iter()
            .any(|extension| name.ends_with(extension))
        || [
            "id_rsa",
            "id_ed25519",
            "id_ecdsa",
            "id_dsa",
            "private_key",
            "privatekey",
        ]
        .iter()
        .any(|needle| name.contains(needle))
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

/// The current branch, or `None` for a directory outside Git or a detached HEAD.
pub(crate) async fn current_branch(workspace: &str) -> Option<String> {
    let git = GitProbe::new().ok()?;
    let root = canonical_root(workspace).ok()?;
    let deadline = Instant::now() + GIT_TIME;
    read_line(
        &git,
        &root,
        &["symbolic-ref", "--quiet", "--short", "HEAD"],
        deadline,
    )
    .await
    .ok()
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

async fn publish_task(
    git: &GitProbe,
    root: &Path,
    task_ref: &str,
    tree: &str,
    old: &str,
    message: Option<&str>,
    deadline: Instant,
) -> Result<()> {
    // Compare-and-swap a parentless snapshot against the previous tip.
    let mut args = IDENTITY.to_vec();
    args.extend(["commit-tree", tree, "--no-gpg-sign", "-F", "-"]);
    let previous = if message.is_none() && !old.is_empty() {
        Some(task_message(git, root, old, deadline).await?)
    } else {
        None
    };
    let message = message
        .or(previous.as_deref())
        .unwrap_or("eliot task record");
    let commit = input_line(git, root, &args, message.as_bytes(), deadline).await?;
    let updated = git
        .workspace_input_command(root, &["update-ref", task_ref, &commit, old], &[], deadline)
        .await?;
    if updated.code != 0 {
        return Err(Error::new(ErrorCode::Unavailable, "task record ref moved"));
    }
    Ok(())
}

async fn task_message(git: &GitProbe, root: &Path, oid: &str, deadline: Instant) -> Result<String> {
    let output = git
        .workspace_command(root, &["show", "-s", "--format=format:%B", oid], deadline)
        .await?;
    String::from_utf8(output.stdout)
        .ok()
        .filter(|_| output.code == 0)
        .ok_or_else(|| Error::new(ErrorCode::Unavailable, "task record metadata is unreadable"))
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
    let digest = eliot_core::api::inference::sha256_hex(text.as_bytes());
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
    Ok(tree.code == 0 && eliot_core::api::inference::sha256_hex(&tree.stdout) == identity.digest)
}

/// Write the task record once. A successor on the same branch reuses it.
pub(crate) async fn ensure_task(
    data_root: &Path,
    workspace: &str,
    record: &TaskRecord,
) -> Result<()> {
    let git = GitProbe::new()?;
    let root = crate::work_truth_repo::open(data_root, workspace).await?;
    let _write_lane = crate::work_truth_repo::write_lane().await;
    let deadline = Instant::now() + GIT_TIME;
    if task_commit(&git, &root, &record.task_ref, deadline)
        .await
        .is_some()
    {
        return Ok(());
    }
    let blob = |mode: &str, oid: String, name: &str| {
        (mode.to_owned(), "blob".to_owned(), oid, name.to_owned())
    };
    let card = serde_json::to_vec_pretty(&record.card)
        .map_err(|_| Error::new(ErrorCode::Internal, "task card cannot be encoded"))?;
    let inputs = encode_task_inputs(&record.inputs)?;
    let mut entries = vec![
        blob(
            "100644",
            write_blob(&git, &root, &card, deadline).await?,
            "card.json",
        ),
        blob(
            "100644",
            write_blob(&git, &root, b"", deadline).await?,
            "journal.md",
        ),
        blob(
            "100644",
            write_blob(&git, &root, record.text.as_bytes(), deadline).await?,
            "task.md",
        ),
        blob(
            "100644",
            write_blob(&git, &root, &inputs, deadline).await?,
            "instructions.json",
        ),
    ];
    if !record.sources.is_empty() {
        let mut files = Vec::with_capacity(record.sources.len());
        for source in &record.sources {
            let oid = write_blob(&git, &root, source.text.as_bytes(), deadline).await?;
            files.push(blob("100644", oid, &source.name));
        }
        let sources = write_tree(&git, &root, &files, deadline).await?;
        entries.push((
            "040000".to_owned(),
            "tree".to_owned(),
            sources,
            "sources".to_owned(),
        ));
    }
    let tree = write_tree(&git, &root, &entries, deadline).await?;
    publish_task(&git, &root, &record.task_ref, &tree, "", None, deadline).await
}

fn encode_task_inputs(inputs: &TaskInputs) -> Result<Vec<u8>> {
    serde_json::to_vec(inputs)
        .map_err(|_| Error::new(ErrorCode::Internal, "task instructions cannot be encoded"))
}

/// Whether this profile runs in a sandbox that needs Git roots to commit.
/// This profile gate is separate from the worktree and branch checks below.
pub(crate) fn needs_commit_roots(harness: &str, profile: &Value) -> bool {
    eliot_core::api::HarnessCapabilities::of(harness).workspace_write_commit_roots
        && profile
            .get("permissions")
            .and_then(Value::as_str)
            .unwrap_or("workspace-write")
            == "workspace-write"
}

/// Git metadata roots needed by a sandboxed Codex Agent in a managed worktree.
/// Native Git needs the ref and reflog parent to create sibling lock files.
/// An unchanged branch may use its exclusive parent namespace for Git lock
/// files. A verified checkout to another branch uses its parent when it holds
/// only that branch and the original managed sibling. A one-component branch
/// needs the heads roots themselves. Hooks, repository config and packed-refs
/// stay out.
pub(crate) async fn commit_roots(
    workspace: &str,
    branch: &str,
    original_branch: &str,
) -> Option<Vec<String>> {
    let switched = branch != original_branch;
    if !safe_branch_path(branch) {
        return None;
    }
    let branch_parent = branch.rsplit_once('/').map(|(parent, _)| parent);
    if !switched && branch_parent.is_none() {
        return None;
    }
    let original_sibling = original_branch
        .rsplit_once('/')
        .filter(|(parent, _)| {
            Some(*parent) == branch_parent
                && safe_branch_path(original_branch)
                && workspace_path_key(original_branch) != workspace_path_key(branch)
        })
        .map(|(_, leaf)| leaf);
    let original_sibling_ref = original_sibling.map(|_| format!("refs/heads/{original_branch}"));
    let git = GitProbe::new().ok()?;
    let root = canonical_root(workspace).ok()?;
    let deadline = Instant::now() + GIT_TIME;
    let full_ref = format!("refs/heads/{branch}");
    let valid = git
        .workspace_command(&root, &["check-ref-format", &full_ref], deadline)
        .await
        .ok()?;
    if valid.code != 0 {
        return None;
    }
    let head = git
        .workspace_command(&root, &["symbolic-ref", "-q", "HEAD"], deadline)
        .await
        .ok()?;
    if head.code != 0
        || String::from_utf8_lossy(&head.stdout).trim() != format!("refs/heads/{branch}")
    {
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
        || same_workspace_path(&canonical_admin, &canonical_common)
        || !plain_directory(&admin)
        || !plain_directory(&common)
    {
        return None;
    }
    let objects = common.join("objects");
    if !plain_directory(&objects) {
        return None;
    }

    // The common object store is required for staging and object creation. It
    // remains a shared integrity boundary; a broker would be needed to make
    // these writes per-Agent.
    let mut paths = vec![admin, objects];
    let mut refs = common.join("refs").join("heads");
    let mut logs = common.join("logs").join("refs").join("heads");
    for component in branch.split('/') {
        refs.push(component);
        logs.push(component);
    }
    let ref_parent = refs.parent()?;
    let log_parent = logs.parent()?;
    let leaf = branch.rsplit('/').next()?;
    if !ensure_plain_directory_tree(&common, ref_parent)
        || !ensure_plain_directory_tree(&common, log_parent)
        || (switched
            && (!exact_plain_file(ref_parent, leaf) || !exact_plain_file(log_parent, leaf)))
    {
        return None;
    }
    let parent_exclusive = if let Some(parent) = branch_parent {
        branch_ref_is_confined(
            &git,
            &root,
            Some(parent),
            &full_ref,
            original_sibling_ref.as_deref().filter(|_| switched),
            deadline,
        )
        .await
            && contains_only_optional_files(ref_parent, leaf, original_sibling.filter(|_| switched))
            && contains_only_optional_files(log_parent, leaf, original_sibling.filter(|_| switched))
    } else {
        false
    };
    if !parent_exclusive
        && !branch_ref_is_confined(&git, &root, None, &full_ref, None, deadline).await
    {
        return None;
    }
    if !switched || parent_exclusive || branch_parent.is_none() {
        paths.push(ref_parent.to_path_buf());
        paths.push(log_parent.to_path_buf());
    } else {
        // An unrecognized sibling may belong to another Agent, so this
        // checkout keeps only its file grants and cannot create Git locks.
        if !exact_plain_file(ref_parent, leaf) || !exact_plain_file(log_parent, leaf) {
            return None;
        }
        paths.push(refs);
        paths.push(logs);
    }

    Some(
        paths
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

fn safe_branch_path(branch: &str) -> bool {
    branch.split('/').all(|component| {
        !component.is_empty()
            && component != "."
            && component != ".."
            && !component.contains(['\\', ':'])
    })
}

async fn branch_ref_is_confined(
    git: &GitProbe,
    root: &Path,
    exclusive_parent: Option<&str>,
    full_ref: &str,
    allowed_sibling: Option<&str>,
    deadline: Instant,
) -> bool {
    let Ok(refs) = git
        .workspace_command(root, &["for-each-ref", "--format=%(refname)"], deadline)
        .await
    else {
        return false;
    };
    if refs.code != 0 {
        return false;
    }
    let Ok(refs) = String::from_utf8(refs.stdout) else {
        return false;
    };
    let parent_ref = exclusive_parent.map(|parent| format!("refs/heads/{parent}"));
    let nested_prefix = parent_ref
        .as_ref()
        .map(|parent_ref| format!("{parent_ref}/"));
    let full_ref_key = workspace_path_key(full_ref);
    let parent_ref_key = parent_ref.as_deref().map(workspace_path_key);
    let nested_prefix_key = nested_prefix.as_deref().map(workspace_path_key);
    let mut current_found = false;
    for name in refs.lines() {
        if name == full_ref {
            current_found = true;
            continue;
        }
        if Some(name) == allowed_sibling {
            continue;
        }
        let name_key = workspace_path_key(name);
        if name_key == full_ref_key
            || parent_ref_key
                .as_ref()
                .is_some_and(|parent| name_key == *parent)
            || nested_prefix_key
                .as_ref()
                .is_some_and(|prefix| name_key.starts_with(prefix.as_ref()))
        {
            // A directory grant must exclude even packed siblings. Both grant
            // forms reject case-only aliases of the selected ref on Windows.
            return false;
        }
    }
    current_found
}

fn exact_plain_file(directory: &Path, expected: &str) -> bool {
    let Ok(entries) = fs::read_dir(directory) else {
        return false;
    };
    let mut found = false;
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return false;
        };
        if workspace_path_key(name) != workspace_path_key(expected) {
            continue;
        }
        if name != expected || found {
            return false;
        }
        let Ok(metadata) = fs::symlink_metadata(entry.path()) else {
            return false;
        };
        if !metadata.is_file()
            || is_reparse_point(&metadata)
            || !single_link(&entry.path(), &metadata)
            || !fs::canonicalize(entry.path())
                .ok()
                .is_some_and(|canonical| same_workspace_path(&canonical, &entry.path()))
        {
            return false;
        }
        found = true;
    }
    found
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

fn ensure_plain_directory_tree(root: &Path, path: &Path) -> bool {
    let Ok(relative) = path.strip_prefix(root) else {
        return false;
    };
    let mut current = root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        let metadata = match fs::symlink_metadata(&current) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let _ = fs::create_dir(&current);
                let Ok(metadata) = fs::symlink_metadata(&current) else {
                    return false;
                };
                metadata
            }
            Err(_) => return false,
        };
        if !plain_directory_metadata(&metadata) {
            return false;
        }
    }
    fs::canonicalize(path)
        .ok()
        .is_some_and(|canonical| same_workspace_path(&canonical, path))
}

fn contains_only_optional_files(directory: &Path, expected: &str, sibling: Option<&str>) -> bool {
    let Ok(entries) = fs::read_dir(directory) else {
        return false;
    };
    let mut found = false;
    let mut sibling_found = false;
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let name = entry.file_name();
        match name.to_str() {
            Some(name) if name == expected && !found => found = true,
            Some(name) if Some(name) == sibling && !sibling_found => sibling_found = true,
            _ => return false,
        }
        let Ok(metadata) = fs::symlink_metadata(entry.path()) else {
            return false;
        };
        if !metadata.is_file()
            || is_reparse_point(&metadata)
            || !single_link(&entry.path(), &metadata)
            || !fs::canonicalize(entry.path())
                .ok()
                .is_some_and(|canonical| same_workspace_path(&canonical, &entry.path()))
        {
            return false;
        }
    }
    true
}

fn plain_directory(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| plain_directory_metadata(&metadata))
}

fn plain_directory_metadata(metadata: &fs::Metadata) -> bool {
    metadata.is_dir() && !is_reparse_point(metadata)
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

/// The task text kept in the record, for when the Store no longer has it.
pub(crate) async fn task_record_text(
    data_root: &Path,
    workspace: &str,
    task_ref: &str,
) -> Option<String> {
    let git = GitProbe::new().ok()?;
    let root = crate::work_truth_repo::open(data_root, workspace)
        .await
        .ok()?;
    let text = task_inputs::task_blob(&git, &root, task_ref, "task.md", Instant::now() + GIT_TIME)
        .await
        .ok()?;
    (!text.trim().is_empty()).then_some(text)
}

fn journal_metadata<'a>(journal: &str, message: &'a str) -> Result<(Vec<&'a str>, usize)> {
    let mut lines = message.trim_end().lines();
    match lines.next() {
        Some(JOURNAL_LEDGER_HEADER) => {
            let legacy = lines
                .clone()
                .next()
                .and_then(|line| line.strip_prefix(LEGACY_JOURNAL_BYTES));
            let n = if let Some(legacy) = legacy {
                lines.next();
                legacy
                    .parse::<usize>()
                    .ok()
                    .filter(|n| journal.get(..*n).is_some())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "legacy journal boundary is invalid",
                        )
                    })?
            } else {
                0
            };
            Ok((lines.collect(), n))
        }
        Some("eliot task record") => Ok((Vec::new(), journal.len())),
        _ => Err(Error::new(
            ErrorCode::Unavailable,
            "task record metadata is unexpected",
        )),
    }
}

/// Match the legacy writer's exact text suffix, including later members of its batch.
pub(crate) async fn legacy_journal_contains(
    data_root: &Path,
    references: &[String],
    entries: &[String],
    entry: &str,
    heading_may_be_report_text: bool,
) -> Result<LegacyJournalMatch> {
    let mut batch = String::new();
    let ends: Vec<_> = entries
        .iter()
        .map(|entry| {
            batch.push_str(entry);
            batch.len()
        })
        .take_while(|end| *end <= MAX_JOURNAL_BYTES)
        .collect();
    if ends.is_empty() {
        return Ok(LegacyJournalMatch::Absent);
    }
    let git = GitProbe::new()?;
    let root = crate::work_truth_repo::existing(data_root).await?;
    let mut ambiguous = false;
    for reference in references {
        let deadline = Instant::now() + GIT_TIME;
        let _lane = crate::work_truth_repo::read_lane(deadline).await?;
        let oid = match read_task_definition_ref(&git, &root, reference, deadline).await? {
            TaskDefinitionRef::Absent => continue,
            TaskDefinitionRef::Oid(oid) => oid,
            TaskDefinitionRef::Unexpected => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "legacy journal ref is invalid",
                ));
            }
        };
        let journal = task_inputs::task_blob(&git, &root, &oid, "journal.md", deadline).await?;
        let message = task_message(&git, &root, &oid, deadline).await?;
        let (_, legacy_bytes) = journal_metadata(&journal, &message)?;
        if ends
            .iter()
            .any(|&end| journal[..legacy_bytes].ends_with(&batch[..end]))
        {
            return Ok(LegacyJournalMatch::Exact);
        }
        match legacy_cutover_match(&journal[..legacy_bytes], entry, heading_may_be_report_text) {
            LegacyJournalMatch::Exact => return Ok(LegacyJournalMatch::Exact),
            LegacyJournalMatch::Ambiguous => ambiguous = true,
            LegacyJournalMatch::Absent => {}
        }
    }
    Ok(if ambiguous {
        LegacyJournalMatch::Ambiguous
    } else {
        LegacyJournalMatch::Absent
    })
}

/// Publish one ordinary Agent turn and its readback key in the same Git ref update.
pub(crate) async fn append_journal(
    data_root: &Path,
    task_ref: &str,
    entry: &str,
    key: &str,
    legacy_covered: bool,
    legacy_heading_may_be_report_text: Option<bool>,
    ambiguous_legacy_reference: bool,
) -> Result<()> {
    let git = GitProbe::new()?;
    let root = crate::work_truth_repo::existing(data_root).await?;
    let _write_lane = crate::work_truth_repo::write_lane().await;
    let deadline = Instant::now() + GIT_TIME;
    let Some(parent) = task_commit(&git, &root, task_ref, deadline).await else {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "bound Git task record is unreadable",
        ));
    };
    let mut journal = task_inputs::task_blob(&git, &root, &parent, "journal.md", deadline).await?;
    let previous_message = task_message(&git, &root, &parent, deadline).await?;
    let (mut keys, mut legacy_bytes) = journal_metadata(&journal, &previous_message)?;
    if keys.contains(&key) {
        return Ok(());
    }
    // The old writer appended batches. Compare a complete entry inside its retained
    // tail so any member of an acknowledged or unacknowledged batch can be adopted.
    let legacy = &journal[..legacy_bytes];
    let cutover_match = legacy_heading_may_be_report_text
        .map(|may_be_report_text| legacy_cutover_match(legacy, entry, may_be_report_text))
        .unwrap_or(LegacyJournalMatch::Absent);
    let in_legacy = legacy_record_at_boundary(legacy, entry)
        || (legacy_covered
            && legacy_heading_identity(entry).is_some_and(|identity| {
                legacy
                    .lines()
                    .filter_map(legacy_heading_identity)
                    .any(|old| old == identity)
            }))
        || cutover_match == LegacyJournalMatch::Exact;
    if !in_legacy && (ambiguous_legacy_reference || cutover_match == LegacyJournalMatch::Ambiguous)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Legacy Agent journal entry cannot be distinguished from report text",
        ));
    }
    if !in_legacy {
        journal.push_str(entry);
    }
    if !in_legacy && journal.len() > MAX_JOURNAL_BYTES {
        let start = journal.ceil_char_boundary(journal.len() - MAX_JOURNAL_BYTES);
        legacy_bytes = if legacy_bytes > start {
            TRUNCATED_JOURNAL.len() + legacy_bytes - start
        } else {
            0
        };
        journal = format!("{TRUNCATED_JOURNAL}{}", &journal[start..]);
    }
    keys.push(key);
    // Every rendered record is over 32 bytes. Keep enough keys for the bounded journal.
    let first_key = keys.len().saturating_sub(MAX_JOURNAL_BYTES / 32 + 1);
    let blob = write_blob(&git, &root, journal.as_bytes(), deadline).await?;
    let mut tree_entries = task_inputs::entries(&git, &root, &parent, deadline).await?;
    let journal = tree_entries
        .iter_mut()
        .find(|entry| entry.3 == "journal.md")
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "task journal is missing"))?;
    journal.2 = blob;
    let tree = write_tree(&git, &root, &tree_entries, deadline).await?;
    let message = format!(
        "{JOURNAL_LEDGER_HEADER}\n{LEGACY_JOURNAL_BYTES}{legacy_bytes}\n{}\n",
        keys[first_key..].join("\n")
    );
    publish_task(
        &git,
        &root,
        task_ref,
        &tree,
        &parent,
        Some(&message),
        deadline,
    )
    .await
}

fn legacy_record_at_boundary(legacy: &str, record_prefix: &str) -> bool {
    let legacy = legacy.strip_prefix(TRUNCATED_JOURNAL).unwrap_or(legacy);
    legacy.match_indices(record_prefix).any(|(offset, _)| {
        legacy[..offset].ends_with("\n\n") || legacy[..offset].trim_matches('\n').is_empty()
    })
}

// Git can contain an unacknowledged legacy write. Redaction can change the
// report on restart, but the full writer-generated heading remains stable.
fn legacy_cutover_match(
    legacy: &str,
    entry: &str,
    heading_may_be_report_text: bool,
) -> LegacyJournalMatch {
    let heading = entry
        .split_once('\n')
        .expect("journal entry has a heading")
        .0;
    if !legacy_record_at_boundary(legacy, &entry[..heading.len() + 1]) {
        return LegacyJournalMatch::Absent;
    }
    if heading_may_be_report_text {
        return LegacyJournalMatch::Ambiguous;
    }
    LegacyJournalMatch::Exact
}

fn legacy_heading_identity(entry: &str) -> Option<&str> {
    let heading = entry.lines().next()?.strip_prefix("## ")?;
    let (_, identity) = heading.split_once(' ')?;
    identity
        .strip_suffix(')')
        .and_then(|text| text.rsplit_once(" (").map(|(identity, _)| identity))
}

/// Redact before bounding, so a cut cannot leave part of a known secret.
fn bounded_text(bytes: &[u8], limit: usize, policy: &SecretPolicy) -> String {
    let text = redact_record(&String::from_utf8_lossy(bytes), policy);
    let text = text.trim_end();
    if text.len() <= limit {
        return text.to_owned();
    }
    format!(
        "{}\n[truncated: {} bytes omitted]",
        &text[..text.floor_char_boundary(limit)],
        text.len() - limit
    )
}

async fn fact(
    git: &GitProbe,
    root: &Path,
    args: &[&str],
    limit: usize,
    policy: &SecretPolicy,
) -> String {
    let deadline = Instant::now() + GIT_TIME;
    match git.workspace_command(root, args, deadline).await {
        Ok(output) if output.code == 0 => {
            let text = bounded_text(&output.stdout, limit, policy);
            if text.is_empty() {
                "(none)".to_owned()
            } else {
                text
            }
        }
        _ => "(unavailable)".to_owned(),
    }
}

/// What a successor needs to know, read from Git and the file system now.
pub(crate) async fn handoff_facts(
    workspace: &str,
    base: Option<&str>,
    task: Option<&str>,
    policy: &SecretPolicy,
) -> Result<(String, String)> {
    let git = GitProbe::new()?;
    let root = canonical_root(workspace)?;
    let status = fact(
        &git,
        &root,
        &[
            "status",
            "--branch",
            "--porcelain=v1",
            "--untracked-files=all",
        ],
        MAX_FACT_BYTES,
        policy,
    )
    .await;
    let head = fact(&git, &root, &["rev-parse", "HEAD"], 128, policy).await;
    let branch = status
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("## "))
        .unwrap_or("(unavailable)");
    let dirt = match (branch, status.lines().nth(1)) {
        ("(unavailable)", _) => "unavailable",
        (_, None) => "clean",
        (_, Some(_)) => "dirty",
    };
    let range = base.map_or_else(|| "HEAD".to_owned(), |base| format!("{base}..HEAD"));
    let log = fact(
        &git,
        &root,
        &["log", "--format=%h %s", "-n", "20", &range],
        MAX_FACT_BYTES,
        policy,
    )
    .await;
    let from = base.unwrap_or("HEAD");
    let stat = fact(
        &git,
        &root,
        &[
            "-c",
            "core.safecrlf=false",
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--stat=120",
            from,
        ],
        MAX_FACT_BYTES,
        policy,
    )
    .await;
    // Tracked changes only. The brief is persisted, so new files, which may
    // be anything, are named in the status and stay in the worktree.
    let patch = fact(
        &git,
        &root,
        &[
            "-c",
            "core.safecrlf=false",
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "HEAD",
        ],
        MAX_PATCH_BYTES,
        policy,
    )
    .await;
    let task = if task.is_some() {
        "The private work-truth repository holds the task record. This brief includes retained task text and saved source excerpts. The card records source hashes and the journal keeps earlier turn reports."
    } else {
        "Task record: none"
    };
    let summary = format!(
        "Worktree: {workspace}\nCurrent Git branch: {branch}\nHEAD: {head}\nWorking tree: {dirt}\nBase: {}\n{task}\n\nRecent commits from the task base (newest first):\n{log}",
        base.unwrap_or("not recorded"),
    );
    let detail = format!(
        "Status (uncommitted files are listed here):\n{status}\n\nDiff from base, including uncommitted tracked files:\n{stat}\n\nUncommitted patch of tracked files (new files are listed in the status):\n{patch}"
    );
    Ok((summary, detail))
}

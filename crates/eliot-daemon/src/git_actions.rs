//! Git operations for Task publication, merge previews and branch cleanup.

pub(crate) mod containment;
pub(crate) mod task_publication;

#[cfg(not(any(windows, unix)))]
use self::{
    unsupported_private_git_directory as create_private_directory_new,
    unsupported_private_git_directory as ensure_private_root,
    unsupported_private_git_directory as validate_private_root,
};

#[cfg(any(windows, unix))]
use crate::platform::data_dir::{ensure_private_file, ensure_private_root};
use crate::{
    git_monitor::{
        GitBinding, GitProbe, canonical_root, endpoint::endpoint_protocol, git_path_argument,
        reject_links,
    },
    platform::script_file::cleanup::remove_dir_all,
    scripts::process::{GitProcess, git_output},
    workspace_git::{Repository, WorkspaceGit, branch_retirement::valid_cleanup_branch},
};
#[cfg(any(windows, unix))]
use eliot_client::data_dir::validate_private_root;
use eliot_core::ErrorCode;
use eliot_core::api::is_git_oid;
use eliot_core::{
    Error, Result,
    api::{ProjectRegistrationView, PublicationTarget},
};
use serde_json::Value;
use std::{
    collections::HashSet,
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};
#[expect(
    clippy::disallowed_types,
    reason = "The Git action owner builds child commands for admitted fetch and publish effects."
)]
use tokio::process::Command;
use tokio::{sync::watch, time::Instant};

use ulid::Ulid;

const GIT_CLEANUP_TIME: Duration = Duration::from_secs(2);
pub(crate) struct ProcessResult {
    pub(crate) exit_code: Option<i32>,
    pub(crate) stdout: Vec<u8>,
    pub(crate) access_denied: bool,
    pub(crate) quiescent: bool,
    pub(crate) interrupted: bool,
}

// These Git client diagnostics inform the owner wait only. They never prove
// that an authorized remote mutation did not take effect.
fn git_access_denied(stderr: &[u8]) -> bool {
    String::from_utf8_lossy(stderr).lines().any(|line| {
        line.starts_with("fatal: Authentication failed for ")
            || line.starts_with("fatal: could not read Username for ")
            || line.starts_with("fatal: could not read Password for ")
            || (line.starts_with("fatal: unable to access ")
                && (line.ends_with("The requested URL returned error: 401")
                    || line.ends_with("The requested URL returned error: 403")))
    })
}

impl ProcessResult {
    fn interrupted(quiescence_class: Option<&'static str>) -> Self {
        Self {
            exit_code: None,
            stdout: Vec::new(),
            access_denied: false,
            quiescent: quiescence_class.is_none(),
            interrupted: true,
        }
    }
}

struct GitProcessContext {
    git: GitProbe,
    protocol: &'static str,
    check: Option<PathBuf>,
    integration_sender: Option<(
        crate::git_integration::IntegrationLease,
        std::sync::Arc<eliot_core::SecretPolicy>,
    )>,
    commit_date: Option<String>,
}

impl GitProcessContext {
    fn new(protocol: &'static str) -> Result<Self> {
        Ok(Self {
            git: GitProbe::new()?,
            protocol,
            check: None,
            integration_sender: None,
            commit_date: None,
        })
    }
}

fn parse_remote_ref(bytes: &[u8], expected_ref: &str) -> Result<Option<String>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Git remote ref readback is not UTF-8",
        )
    })?;
    let records = text.strip_suffix('\n').ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Git remote ref readback is truncated",
        )
    })?;
    let mut lines = records.lines();
    let line = lines.next().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Git remote ref readback is empty",
        )
    })?;
    if lines.next().is_some() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git remote ref readback has multiple refs",
        ));
    }
    let (oid, found_ref) = line.split_once('\t').ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Git remote ref readback is malformed",
        )
    })?;
    if found_ref != expected_ref || !is_git_oid(oid) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git remote ref readback does not match its requested ref",
        ));
    }
    Ok(Some(oid.to_owned()))
}

/// Parse every advertised head of one origin read. Any malformed line
/// fails the whole read: an incomplete view must never close a record.
pub(crate) fn parse_remote_heads(bytes: &[u8]) -> Result<HashSet<String>> {
    if bytes.is_empty() {
        return Ok(HashSet::new());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Git remote heads readback is not UTF-8",
        )
    })?;
    let table = text.strip_suffix('\n').ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Git remote heads readback is truncated",
        )
    })?;
    let mut heads = HashSet::new();
    for line in table.lines() {
        let (oid, found) = line.split_once('\t').ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Git remote heads readback is malformed",
            )
        })?;
        if !is_git_oid(oid) || !found.starts_with("refs/heads/") || !heads.insert(found.to_owned())
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Git remote heads readback is invalid",
            ));
        }
    }
    Ok(heads)
}

pub(crate) fn cleanup_after_settlement(data_root: &Path, view: &Path) {
    let Ok(root) = canonical_root(data_root.to_str().unwrap_or_default()) else {
        return;
    };
    let base = root.join("git-fetch");
    let Ok(parent) = crate::platform::script_file::Directory::open(&base) else {
        return;
    };
    if view.parent() != Some(base.as_path())
        || fs::symlink_metadata(view)
            .map(|metadata| crate::platform::is_reparse_point(&metadata))
            .unwrap_or(true)
        || ensure_no_reparse_tree(view).is_err()
    {
        return;
    }
    let _ = remove_dir_all(&parent, view);
}

/// Merge the pinned commits in a private bare directory. The source object
/// database is an alternate and never receives the preview's objects.
pub(crate) async fn preview_conflicting_paths(
    data_root: &Path,
    git: &GitProbe,
    common: &Path,
    upstream: &str,
    head: &str,
    deadline: Instant,
) -> Result<Vec<String>> {
    if !is_git_oid(upstream) || !is_git_oid(head) || upstream.len() != head.len() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid Git merge preview commits",
        ));
    }
    let view = private_view_path(data_root, &Ulid::generate().to_string())?;
    create_private_environment_root(&view)?;
    let result = async {
        populate_private_object_view(&view, common, head.len() == 64)?;
        write_private_file_new(&view.join(".eliot-empty-global"), b"")?;
        let output = git.preview_merge(&view, upstream, head, deadline).await?;
        if output.code == 0 {
            return Ok(Vec::new());
        }
        let invalid = || unavailable("Git merge preview could not verify the conflicting paths");
        if output.code != 1 || output.stdout.last() != Some(&0) {
            return Err(invalid());
        }
        let mut records = output.stdout.split(|byte| *byte == 0);
        records
            .next()
            .and_then(|tree| std::str::from_utf8(tree).ok())
            .filter(|tree| is_git_oid(tree))
            .ok_or_else(invalid)?;
        let mut paths = Vec::new();
        for record in records {
            if record.is_empty() {
                if paths.is_empty() {
                    return Err(invalid());
                }
                paths.sort_unstable();
                paths.dedup();
                return Ok(paths);
            }
            paths.push(
                std::str::from_utf8(record)
                    .map_err(|_| invalid())?
                    .to_owned(),
            );
        }
        Err(invalid())
    }
    .await;
    cleanup_after_settlement(data_root, &view);
    result
}

fn populate_private_object_view(view: &Path, common: &Path, sha256: bool) -> Result<()> {
    let objects = git_path_argument(&shared_object_directory(common)?)?;
    if objects.contains(['\n', '\r']) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid Git object directory",
        ));
    }
    for directory in ["refs", "objects", "objects/info"] {
        create_private_directory_new(&view.join(directory))?;
    }
    write_private_file_new(&view.join("HEAD"), b"ref: refs/heads/preview\n")?;
    let config = if sha256 {
        "[core]\n\trepositoryformatversion = 1\n\tbare = true\n[extensions]\n\tobjectformat = sha256\n"
    } else {
        "[core]\n\trepositoryformatversion = 0\n\tbare = true\n"
    };
    write_private_file_new(&view.join("config"), config.as_bytes())?;
    write_private_file_new(
        &view.join("objects/info/alternates"),
        format!("{objects}\n").as_bytes(),
    )
}

/// Use the advertised commit, not a possibly stale tracking branch.
pub(crate) async fn prove_remote_cleanup_ancestry(
    checkout: &str,
    common: &Path,
    endpoint: &str,
    (branch, advertised): (&str, &str),
    tip: &str,
    deadline: Instant,
) -> Result<()> {
    let unavailable = || {
        Error::new(
            ErrorCode::MergeProofUnavailable,
            "remote merge proof is unavailable",
        )
    };
    if !valid_cleanup_branch(branch)
        || !is_git_oid(advertised)
        || !is_git_oid(tip)
        || tip.len() != advertised.len()
    {
        return Err(unavailable());
    }
    let common = common.to_str().ok_or_else(unavailable)?;
    let repo = repository_binding(checkout, common).await?;
    let git = GitProbe::new()?;
    let ancestry = ["merge-base", "--is-ancestor", tip, advertised];
    let mut proof = git
        .workspace_command(&repo.root, &ancestry, deadline)
        .await?;
    if !matches!(proof.code, 0 | 1) {
        let process = GitProcessContext::new(endpoint_protocol(endpoint)?)?;
        let native = native_endpoint_argument(endpoint)?;
        let args = fetch_args(&native, advertised);
        let fetched = run_owned_git(&process, &repo.root, &args, &[], None).await?;
        if !fetched.quiescent || fetched.interrupted || fetched.exit_code != Some(0) {
            return Err(unavailable());
        }
        proof = git
            .workspace_command(&repo.root, &ancestry, deadline)
            .await?;
    }
    match proof.code {
        0 => Ok(()),
        1 => Err(Error::new(
            ErrorCode::Unmerged,
            "worktree tip is outside the remote default branch",
        )),
        _ => Err(unavailable()),
    }
}

// Fetch the exact object observed by ls-remote without touching shared FETCH_HEAD.
fn fetch_args<'a>(endpoint: &'a str, oid: &'a str) -> [&'a str; 6] {
    [
        "fetch",
        "--no-tags",
        "--no-write-fetch-head",
        "--no-recurse-submodules",
        endpoint,
        oid,
    ]
}

fn native_endpoint_argument(endpoint: &str) -> Result<String> {
    if Path::new(endpoint).is_absolute() {
        return git_path_argument(Path::new(endpoint));
    }
    Ok(endpoint.to_owned())
}

async fn repository_binding(checkout: &str, common_dir: &str) -> Result<Repository> {
    repository_binding_at(checkout, common_dir, None).await
}

async fn repository_binding_at(
    checkout: &str,
    common_dir: &str,
    deadline: Option<Instant>,
) -> Result<Repository> {
    let repo = WorkspaceGit::new()?.repository(checkout, deadline).await?;
    let (canonical_checkout, canonical_common) = repo.checkout_and_common()?;
    if canonical_checkout != checkout || canonical_common != common_dir {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git checkout differs from its registered repository",
        ));
    }
    Ok(repo)
}

/// Local evidence for moving an existing registration, never a transport
/// authorization. The caller owns the old registration and its revision fence.
pub(crate) async fn verify_moved_checkout(
    input: &eliot_store::ProjectRegistrationInput,
    archives: &[(String, String)],
    published_main: Option<&str>,
) -> Result<crate::workspace_git::ProjectMoveStamp> {
    let deadline = Instant::now() + Duration::from_secs(20);
    let git = GitProbe::new()?;
    let publication = input.git.as_ref().and_then(|git| git.publication.as_ref());
    if published_main.is_some() && publication.is_none_or(|p| !p.remotes.contains_key("origin")) {
        return Err(not_allowed("published main has no approved origin"));
    }
    let repo =
        repository_binding_at(&input.checkout, &input.repo_common_dir, Some(deadline)).await?;
    let stamp = crate::workspace_git::ProjectMoveStamp::read(
        &input.checkout,
        &input.repo_common_dir,
        archives,
    )?;
    let binding = GitBinding {
        git_dir: &repo.git_dir,
        common_dir: &repo.common_dir,
    };
    if let Some(publication) = publication {
        for (remote, endpoint) in &publication.remotes {
            let push = verify_fetch_urls(&git, &repo, remote, endpoint, Some(deadline)).await?;
            // An included or inherited pushurl can itself be rewritten. Check
            // its raw value even when the repository has no local pushurl.
            let push_key = format!("remote.{remote}.pushurl");
            let all_push =
                read_config_values(&git, &repo, "--includes", &push_key, Some(deadline)).await?;
            // Without pushurl Git uses url, but pushInsteadOf can still rewrite it.
            let effective = git
                .workspace_command_bound(
                    &repo.root,
                    &["remote", "get-url", "--push", "--all", remote],
                    binding,
                    deadline,
                )
                .await?;
            if [push, all_push]
                .iter()
                .any(|urls| !urls.is_empty() && urls.as_slice() != std::slice::from_ref(endpoint))
                || effective.code != 0
                || one_line(&effective.stdout)? != *endpoint
            {
                return Err(not_allowed("project push URL differs from its approval"));
            }
        }
    }
    // A successful integration does not advance the user's local main
    // or origin/main. Check the exact published commit, not those caches.
    let commits: Vec<_> = stamp
        .present
        .iter()
        .map(|&index| archives[index].1.as_str())
        .chain(published_main)
        .collect();
    verify_moved_commits(&git, &repo, &commits, deadline).await?;
    Ok(stamp)
}

/// A 40-hex input can abbreviate a SHA-256 object. Require the full name
/// and the exact type, not a tag that merely peels to a commit.
async fn verify_moved_commits(
    git: &GitProbe,
    repo: &Repository,
    commits: &[&str],
    deadline: Instant,
) -> Result<()> {
    let git_dir = format!("--git-dir={}", git_path_argument(&repo.git_dir)?);
    let args = [
        git_dir.as_str(),
        "cat-file",
        "--batch-check=%(objectname) %(objecttype)",
    ];
    let mut input = commits.join("\n");
    input.push('\n');
    let output = git
        .workspace_input_command(&repo.root, &args, input.as_bytes(), deadline)
        .await?;
    let rows = line_records(&output.stdout)?;
    if output.code != 0
        || rows.len() != commits.len()
        || rows
            .iter()
            .zip(commits)
            .any(|(row, oid)| row.strip_suffix(" commit") != Some(*oid))
    {
        return Err(not_allowed(
            "recorded project commit missing or not a commit",
        ));
    }
    Ok(())
}

fn one_line(bytes: &[u8]) -> Result<String> {
    let value = std::str::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Git readback is not UTF-8"))?;
    let value = value.strip_suffix('\n').ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Git readback omitted its terminator",
        )
    })?;
    if value.contains('\n') || value.contains('\r') || value.contains('\0') {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git readback is not one record",
        ));
    }
    Ok(value.to_owned())
}

async fn read_config_values(
    git: &GitProbe,
    repo: &Repository,
    scope: &str,
    key: &str,
    deadline: Option<Instant>,
) -> Result<Vec<String>> {
    let args = ["config", scope, "--null", "--get-all", key];
    let binding = GitBinding {
        git_dir: &repo.git_dir,
        common_dir: &repo.common_dir,
    };
    let output = git
        .workspace_command_bound(&repo.root, &args, binding, deadline)
        .await?;
    if output.code == 1 && output.stdout.is_empty() {
        return Ok(Vec::new());
    }
    if output.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "local Git remote config is unavailable",
        ));
    }
    nul_values(&output.stdout)
}

fn nul_values(bytes: &[u8]) -> Result<Vec<String>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if bytes.last() != Some(&0) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git config readback is truncated",
        ));
    }
    bytes[..bytes.len() - 1]
        .split(|byte| *byte == 0)
        .map(|record| {
            let value = std::str::from_utf8(record).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "Git config value is not UTF-8")
            })?;
            if value.chars().any(char::is_control) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "Git remote config contains controls",
                ));
            }
            Ok(value.to_owned())
        })
        .collect()
}

async fn verify_fetch_urls(
    git: &GitProbe,
    repo: &Repository,
    remote: &str,
    approved_endpoint: &str,
    deadline: Option<Instant>,
) -> Result<Vec<String>> {
    let fetch_key = format!("remote.{remote}.url");
    let push_key = format!("remote.{remote}.pushurl");
    let fetch_urls = read_config_values(git, repo, "--local", &fetch_key, deadline).await?;
    let push_urls = read_config_values(git, repo, "--local", &push_key, deadline).await?;
    if fetch_urls.len() != 1 || fetch_urls[0] != approved_endpoint {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "raw fetch URL differs from its owner-approved direct endpoint",
        ));
    }
    let binding = GitBinding {
        git_dir: &repo.git_dir,
        common_dir: &repo.common_dir,
    };
    let effective = git
        .workspace_command_bound(
            &repo.root,
            &["remote", "get-url", "--all", remote],
            binding,
            deadline,
        )
        .await?;
    if effective.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "effective fetch URL cannot be read",
        ));
    }
    let effective_urls = line_records(&effective.stdout)?;
    if effective_urls.len() != 1 || effective_urls[0] != approved_endpoint {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "fetch URL rewrite is not the approved direct endpoint",
        ));
    }
    Ok(push_urls)
}

fn line_records(bytes: &[u8]) -> Result<Vec<String>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Git URL readback is not UTF-8"))?;
    let text = text
        .strip_suffix('\n')
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Git URL readback is truncated"))?;
    text.split('\n')
        .map(|line| {
            if line.is_empty() || line.contains('\r') || line.contains('\0') {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Git URL readback is malformed",
                ));
            }
            Ok(line.to_owned())
        })
        .collect()
}

fn private_view_path(data_root: &Path, command_id: &str) -> Result<PathBuf> {
    Ulid::from_string(command_id)
        .map_err(|_| Error::new(ErrorCode::Invalid, "Git job id is not a canonical ULID"))?;
    let root = canonical_root(
        data_root
            .to_str()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "data directory path is not UTF-8"))?,
    )?;
    Ok(root.join("git-fetch").join(command_id))
}

fn create_private_environment_root(root: &Path) -> Result<()> {
    let base = root
        .parent()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "Git private view has no parent"))?;
    ensure_private_root(base)?;
    if fs::symlink_metadata(root).is_ok() {
        return Err(Error::new(
            ErrorCode::BadState,
            "Git private view already exists and will not be reused",
        ));
    }
    create_private_directory_new(root)
}

#[cfg(any(windows, unix))]
fn create_private_directory_new(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "private Git directory has no parent"))?;
    validate_private_root(parent)?;
    #[cfg(windows)]
    if !crate::platform::windows::create_private_directory(path)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "private Git directory already exists and will not be reused",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        builder
            .create(path)
            .map_err(|_| unavailable("private Git directory could not be created"))?;
    }
    validate_private_root(path)
}

#[cfg(not(any(windows, unix)))]
fn unsupported_private_git_directory(_: &Path) -> Result<()> {
    Err(Error::new(
        ErrorCode::Unsupported,
        "private Git directories are unsupported on this platform",
    ))
}

fn ensure_no_reparse_tree(view: &Path) -> Result<()> {
    let bare_paths = [
        view.to_owned(),
        view.join("config"),
        view.join("HEAD"),
        view.join("objects"),
        view.join("objects").join("info"),
        view.join("objects").join("pack"),
        view.join("refs"),
        view.join(".eliot-empty-global"),
    ];
    for path in bare_paths {
        if fs::symlink_metadata(&path).is_ok() {
            ensure_no_reparse_path(&path)?;
        }
    }
    Ok(())
}

fn ensure_no_reparse_path(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "private Git path disappeared"))?;
    if metadata.file_type().is_symlink() || crate::platform::is_reparse_point(&metadata) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "private Git path is a symbolic link or reparse point",
        ));
    }
    Ok(())
}

#[cfg(any(windows, unix))]
fn write_private_file_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "private Git file has no parent"))?;
    validate_private_root(parent)?;
    #[cfg(windows)]
    let mut file = crate::platform::windows::create_private_file_new(path)
        .map_err(|_| unavailable("private Git file could not be created"))?;
    #[cfg(unix)]
    let mut file = {
        use std::os::unix::fs::OpenOptionsExt;
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true).mode(0o600);
        options
            .open(path)
            .map_err(|_| unavailable("private Git file could not be created"))?
    };
    file.write_all(bytes)
        .map_err(|_| unavailable("private Git file could not be written"))?;
    file.sync_all()
        .map_err(|_| unavailable("private Git file could not be flushed"))?;
    ensure_private_file(path)
}

#[cfg(not(any(windows, unix)))]
fn write_private_file_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let _ = (path, bytes);
    Err(Error::new(
        ErrorCode::Unsupported,
        "private Git files are unsupported on this platform",
    ))
}

fn shared_object_directory(common_dir: &Path) -> Result<PathBuf> {
    let path = common_dir.join("objects");
    reject_links(&path)?;
    let canonical =
        canonical_root(path.to_str().ok_or_else(|| {
            Error::new(ErrorCode::Invalid, "repository object path is not UTF-8")
        })?)?;
    if !canonical.is_dir() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "registered Git common directory has no object database",
        ));
    }
    reject_links(&canonical)?;
    Ok(canonical)
}

async fn run_owned_git(
    context: &GitProcessContext,
    cwd: &Path,
    args: &[&str],
    input: &[u8],
    mut cancellation: Option<watch::Receiver<bool>>,
) -> Result<ProcessResult> {
    if cancellation
        .as_ref()
        .is_some_and(|receiver| *receiver.borrow())
    {
        return Ok(ProcessResult::interrupted(None));
    }
    let mut command = context.git.transfer_command(cwd, context.protocol);
    if let Some(job) = &context.check {
        command
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env(
                "GIT_CONFIG_GLOBAL",
                git_path_argument(&job.join(".eliot-empty-global"))?,
            )
            .env("GIT_DIR", git_path_argument(&cwd.join(".git"))?)
            .env("GIT_WORK_TREE", git_path_argument(cwd)?);
    }
    command.args(args);

    if let Some(date) = &context.commit_date {
        command
            .env("GIT_AUTHOR_DATE", date)
            .env("GIT_COMMITTER_DATE", date);
    }

    if let Some((lease, policy)) = &context.integration_sender {
        let cancellation = cancellation
            .ok_or_else(|| unavailable("Publication sender requires a shutdown signal"))?;
        return task_publication::run_sender(command, policy.clone(), cancellation, lease.clone())
            .await;
    }
    let mut child = GitProcess::start(command, true, Some(input))?;
    let capture = child
        .capture(
            None,
            cancellation.as_mut(),
            eliot_core::MAX_STDERR_BYTES,
            GIT_CLEANUP_TIME,
            |stdout| git_output(stdout, eliot_core::limits::MAX_FRAME_BYTES, "git.stdout"),
        )
        .await;
    match capture.result {
        Ok((status, stdout, stderr)) => Ok(ProcessResult {
            exit_code: status.code(),
            stdout,
            access_denied: git_access_denied(&stderr),
            quiescent: true,
            interrupted: false,
        }),
        Err(error)
            if capture.quiescence_class.is_none()
                && error.code == ErrorCode::OutputTooLarge
                && args.first() == Some(&"diff") =>
        {
            Err(error)
        }
        Err(_) => Ok(ProcessResult::interrupted(capture.quiescence_class)),
    }
}

fn not_allowed(message: &str) -> Error {
    Error::new(ErrorCode::NotAllowed, message)
}

fn unavailable(message: &str) -> Error {
    Error::new(ErrorCode::Unavailable, message)
}

fn valid_cleanup_remote(remote: &str) -> bool {
    !remote.is_empty()
        && remote.len() <= 128
        && remote
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "._-".contains(character))
        && !remote.starts_with('-')
        && !remote.starts_with('.')
        && !remote.ends_with('.')
        && !remote.contains("..")
}

/// One network git operation for cleanup branch verification and deletion.
pub(crate) enum CleanupTransportOp {
    /// Update remote-tracking refs for every head, pruning deleted ones.
    FetchPrune,
    /// Read the upstream HEAD symref and its object id.
    ListSymrefHead,
    /// List remote heads: the named branch when given, every head otherwise.
    ListHeads,
}

pub(crate) async fn run_cleanup_transport(
    checkout: &str,
    remote: &str,
    endpoint: &str,
    branch: Option<&str>,
    op: CleanupTransportOp,
    cancellation: Option<watch::Receiver<bool>>,
) -> Result<ProcessResult> {
    if !valid_cleanup_remote(remote) {
        return Err(Error::new(
            ErrorCode::InvalidRemote,
            "cleanup remote name is not admissible",
        ));
    }
    if let Some(branch) = branch
        && !valid_cleanup_branch(branch)
    {
        return Err(Error::new(
            ErrorCode::InvalidBranch,
            "branch name is not admissible",
        ));
    }
    let protocol = endpoint_protocol(endpoint)?;
    let native = native_endpoint_argument(endpoint)?;
    let checkout = canonical_root(checkout)?;
    let process = GitProcessContext::new(protocol)?;
    let refspec;
    let args: &[&str] = match op {
        CleanupTransportOp::FetchPrune => {
            refspec = format!("+refs/heads/*:refs/remotes/{remote}/*");
            &[
                "fetch",
                "--prune",
                "--no-write-fetch-head",
                &native,
                &refspec,
            ]
        }
        CleanupTransportOp::ListSymrefHead => &["ls-remote", "--symref", &native, "HEAD"],
        CleanupTransportOp::ListHeads => match branch {
            Some(branch) => &["ls-remote", "--heads", "--refs", &native, branch],
            None => &["ls-remote", "--heads", "--refs", &native],
        },
    };
    run_owned_git(&process, &checkout, args, &[], cancellation).await
}

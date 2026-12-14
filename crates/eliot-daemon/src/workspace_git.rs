//! Workspace Git identity and command preparation. Only the manager executes
//! worktree mutations, under its durable cancellation/spawn gate and ordinary custody.

use crate::git_monitor::{GitBinding, GitProbe, canonical_root, git_path_argument, reject_links};
use crate::platform::script_file::Directory;
#[cfg(windows)]
use crate::platform::script_file::DirectoryLock;
use eliot_core::ErrorCode;
use eliot_core::api::{is_git_oid, validate_integration_branch};
use eliot_core::{
    Error, Result, WorkspaceCreationOutcome, WorkspacePhase, WorkspacePreparation,
    WorkspaceRemovalOutcome, workspace_path_key,
};
#[cfg(windows)]
use eliot_store::WorktreeScratchBinding;
use std::{
    collections::BTreeSet,
    fmt::Write as _,
    fs,
    io::Read,
    path::{Component, Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
#[expect(
    clippy::disallowed_types,
    reason = "Workspace Git prepares native commands for authorized worktree effects."
)]
use tokio::process::Command;
use tokio::time::{Instant, sleep_until, timeout_at};

pub(crate) mod branch_retirement;
pub(crate) mod containment;
mod readback;
#[cfg(any(windows, target_os = "linux"))]
pub(crate) use readback::checkout_git_dirs;
#[cfg(windows)]
pub(crate) use readback::linked_watch_admin;
pub(crate) use readback::{CheckoutReadStamp, DiffCheckout};
pub(crate) use readback::{
    ProjectReadCache, ProjectReadbackEvent, ProjectReadbackReporter, watch_checkout,
};

const READ_TIME: Duration = Duration::from_secs(15);
const UNTRACKED_ARGS: &[&str] = &["ls-files", "--others", "--exclude-standard", "-z"];
const IGNORED_ARGS: &[&str] = &[
    "ls-files",
    "--others",
    "--ignored",
    "--exclude-standard",
    "-z",
];
/// Shared Git command budget for a project readback.
const ORIGIN_READ_TIME: Duration = Duration::from_secs(3);
const METADATA_BYTES: u64 = 64 * 1024;
const CLEANUP_REFLOG_BYTES: u64 = 256 * 1024;
const RETIREMENT_REF_PREFIX: &str = "refs/eliot/retired/commits/";
// Bound the argument list even with 64-digit OIDs on Windows.
const RETIREMENT_REF_BATCH: usize = 256;
const ABSENCE_GRACE: Duration = Duration::from_secs(15);

#[derive(Clone, Debug)]
pub(crate) struct FrozenWorkspaceGit {
    pub repo_path: String,
    pub repo_common_dir: String,
    pub requested_branch: String,
    pub base_oid: String,
    pub worktree_path: String,
}

struct CheckoutReflogEntry {
    from: String,
    to: String,
    at_ms: i64,
    head: String,
    record: String,
}

impl CheckoutReflogEntry {
    fn matches_time(&self, started_at_ms: i64, completed_at_ms: i64) -> bool {
        started_at_ms <= completed_at_ms
            && self.at_ms >= started_at_ms.saturating_sub(1_000)
            && self.at_ms <= completed_at_ms.saturating_add(1_000)
    }
}

fn read_checkout_evidence(worktree: &Repository, start: &str) -> Result<String> {
    let key = eliot_core::api::inference::sha256_hex(start.as_bytes());
    let path = worktree.git_dir.join(format!("swarm-checkouts-{key}"));
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(String::new()),
        Ok(metadata) if metadata.is_file() => {}
        _ => {
            return Err(problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "cannot read workspace checkout evidence",
            ));
        }
    }
    let mut evidence = String::new();
    fs::File::open(path)
        .and_then(|file| file.take(METADATA_BYTES + 1).read_to_string(&mut evidence))
        .map_err(|_| {
            problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "cannot read workspace checkout evidence",
            )
        })?;
    if evidence.len() as u64 > METADATA_BYTES {
        return Err(problem(
            ErrorCode::WorkspaceBranchUnattributed,
            "workspace checkout evidence exceeds its read bound",
        ));
    }
    Ok(evidence)
}

/// Git removes this worktree-local reflog with the worktree. Check both sides
/// of each entry, since the first retained entry can name an otherwise
/// unreachable old HEAD.
fn cleanup_head_reflog(worktree: &Repository) -> Result<BTreeSet<String>> {
    let path = worktree.git_dir.join("logs").join("HEAD");
    let unavailable = || {
        problem(
            ErrorCode::MergeProofUnavailable,
            "worktree HEAD reflog is missing, invalid, or exceeds its read bound",
        )
    };
    reject_links(&path).map_err(|_| unavailable())?;
    let mut raw = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(CLEANUP_REFLOG_BYTES + 1).read_to_end(&mut raw))
        .map_err(|_| unavailable())?;
    if raw.len() as u64 > CLEANUP_REFLOG_BYTES || !raw.ends_with(b"\n") {
        return Err(unavailable());
    }
    let mut commits = BTreeSet::new();
    for entry in raw[..raw.len() - 1].split(|byte| *byte == b'\n') {
        let mut fields = entry.splitn(3, |byte| *byte == b' ');
        for oid in fields.by_ref().take(2) {
            let oid = std::str::from_utf8(oid)
                .ok()
                .filter(|oid| is_git_oid(oid))
                .ok_or_else(unavailable)?;
            if !oid.bytes().all(|byte| byte == b'0') {
                commits.insert(oid.to_owned());
            }
        }
        if fields.next().is_none() {
            return Err(unavailable());
        }
    }
    Ok(commits)
}

fn owned_checkout(
    owned: &str,
    reflog: &[CheckoutReflogEntry],
    checkout: &CheckoutReflogEntry,
) -> bool {
    owned
        .lines()
        .any(|line| line.split_once('\t') == Some((&checkout.to, &checkout.record)))
        && reflog
            .iter()
            .filter(|entry| entry.record == checkout.record)
            .count()
            == 1
}

fn checkout_endpoint(value: &str, commit: &str) -> String {
    let value = value.strip_prefix("refs/heads/").unwrap_or(value);
    if value == "HEAD" && is_git_oid(commit)
        || (4..=64).contains(&value.len())
            && value.bytes().all(|byte| byte.is_ascii_hexdigit())
            && commit.starts_with(value)
    {
        commit.to_owned()
    } else {
        value.to_owned()
    }
}

/// Resolve the old side of one checkout from Git's raw HEAD reflog. The
/// formatted reflog gives only the new commit, but exact detached ancestry
/// requires binding the transition's source to the previously verified OID.
fn checkout_old_head(
    worktree: &Repository,
    checkout: &CheckoutReflogEntry,
) -> Result<Option<String>> {
    const MAX_HEAD_REFLOG_BYTES: u64 = 4 * 1024 * 1024;
    let path = worktree.git_dir.join("logs").join("HEAD");
    reject_links(&path).map_err(|_| {
        problem(
            ErrorCode::WorkspaceBranchUnattributed,
            "workspace HEAD reflog cannot be safely read",
        )
    })?;
    let mut raw = Vec::new();
    match fs::File::open(path) {
        Ok(file) => file
            .take(MAX_HEAD_REFLOG_BYTES + 1)
            .read_to_end(&mut raw)
            .map_err(|_| {
                problem(
                    ErrorCode::WorkspaceBranchUnattributed,
                    "workspace HEAD reflog cannot be read",
                )
            })?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "workspace HEAD reflog cannot be read",
            ));
        }
    };
    if raw.len() as u64 > MAX_HEAD_REFLOG_BYTES {
        return Err(problem(
            ErrorCode::WorkspaceBranchUnattributed,
            "workspace HEAD reflog exceeds its read bound",
        ));
    }
    let expected_subject = checkout.record.split('\t').next().unwrap_or_default();
    let mut found = None;
    for line in raw
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let Some(separator) = line.iter().position(|byte| *byte == b'\t') else {
            continue;
        };
        let (metadata, subject_with_tab) = line.split_at(separator);
        let subject = &subject_with_tab[1..];
        if subject != expected_subject.as_bytes() {
            continue;
        }
        let Ok(metadata) = std::str::from_utf8(metadata) else {
            continue;
        };
        let fields = metadata.split_whitespace().collect::<Vec<_>>();
        if fields.len() < 4
            || fields[1] != checkout.head
            || fields[fields.len() - 2]
                .parse::<i64>()
                .ok()
                .and_then(|seconds| seconds.checked_mul(1000))
                != Some(checkout.at_ms)
            || !is_git_oid(fields[0])
        {
            continue;
        }
        if found.is_some() {
            return Ok(None);
        }
        found = Some(fields[0].to_owned());
    }
    Ok(found)
}

#[derive(Clone)]
pub(crate) struct WorkspaceGit {
    git: GitProbe,
}

pub(crate) struct Repository {
    pub(crate) root: PathBuf,
    pub(crate) git_dir: PathBuf,
    pub(crate) common_dir: PathBuf,
}

impl Repository {
    pub(crate) fn checkout_and_common(&self) -> Result<(String, String)> {
        Ok((path_text(&self.root)?, path_text(&self.common_dir)?))
    }

    fn same_identity(&self, other: &Self) -> bool {
        git_path_matches(&self.root, &other.root)
            && git_path_matches(&self.git_dir, &other.git_dir)
            && git_path_matches(&self.common_dir, &other.common_dir)
    }
}

fn git_path_matches(left: &Path, right: &Path) -> bool {
    left == right
        || left
            .to_str()
            .zip(right.to_str())
            .is_some_and(|(left, right)| workspace_path_key(left) == workspace_path_key(right))
}

fn prior_ready_branch(preparation: &WorkspacePreparation) -> Option<String> {
    prior_ready_result(preparation)?
        .get("branch")?
        .as_str()
        .map(str::to_owned)
}

fn prior_ready_result(preparation: &WorkspacePreparation) -> Option<&serde_json::Value> {
    let outcome = preparation
        .outcome
        .as_ref()?
        .get("resume_previous")?
        .get("outcome")?;
    let stage_creation_result = outcome
        .get("stage")
        .and_then(serde_json::Value::as_str)
        .filter(|stage| *stage == "creation")
        .and_then(|_| outcome.get("result"))
        .filter(|result| result.is_object());
    stage_creation_result
        .or_else(|| outcome.get("verified_creation"))
        .or_else(|| outcome.get("result"))
}

fn prior_ready_head_identity(
    preparation: &WorkspacePreparation,
) -> Option<eliot_core::WorkspaceHeadIdentity> {
    let outcome = serde_json::from_value::<WorkspaceCreationOutcome>(
        prior_ready_result(preparation)?.clone(),
    )
    .ok()?;
    match outcome {
        WorkspaceCreationOutcome::Verified { branch, head, .. } if is_git_oid(&head) => {
            Some(eliot_core::WorkspaceHeadIdentity::Symbolic { branch, head })
        }
        WorkspaceCreationOutcome::VerifiedDetached { head, .. } if is_git_oid(&head) => {
            Some(eliot_core::WorkspaceHeadIdentity::Detached { head })
        }
        _ => None,
    }
}

fn prior_detached_drift(
    preparation: &WorkspacePreparation,
) -> Option<eliot_core::WorkspaceDetachedDrift> {
    prior_ready_result(preparation)?
        .get("checkout_drift")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

fn prior_identity_head(identity: &eliot_core::WorkspaceHeadIdentity) -> &str {
    match identity {
        eliot_core::WorkspaceHeadIdentity::Symbolic { head, .. }
        | eliot_core::WorkspaceHeadIdentity::Detached { head } => head,
    }
}

fn verify_source_common_dir(source: &Repository, preparation: &WorkspacePreparation) -> Result<()> {
    if !git_path_matches(
        &source.common_dir,
        &canonical_root(&preparation.repo_common_dir)?,
    ) {
        return Err(problem(
            ErrorCode::SourceIntegrity,
            "source repository common directory differs from the frozen identity",
        ));
    }
    Ok(())
}

#[derive(Clone)]
struct WorktreeEntry {
    path: PathBuf,
    branch: Option<String>,
    head: Option<String>,
    detached: bool,
    incomplete: bool,
    prunable: bool,
    locked: bool,
}

pub(crate) struct MissingWorktreeRemoval {
    pub(crate) parent: Directory,
    pub(crate) branch_tip: Option<String>,
    #[expect(
        clippy::disallowed_types,
        reason = "The worktree owner dispatches the prepared exact Git removal command."
    )]
    pub(crate) command: Option<Command>,
}

pub(crate) enum RemovalBranch<'a> {
    Retained,
    At(&'a str),
    Absent,
    Observed(Option<&'a str>),
}

struct Subject {
    source: Repository,
    target: Repository,
    branch: Option<String>,
    head: String,
}

struct TerminalCleanup {
    subject: Subject,
    launch_tip: String,
    #[cfg(windows)]
    caches: Option<TerminalCleanupCaches>,
}

#[cfg(windows)]
pub(crate) struct TerminalCleanupCaches {
    pub(crate) git: CacheGitCheck,
    pub(crate) directories: Vec<(PathBuf, String)>,
}

#[cfg(windows)]
pub(crate) struct TaskCleanupCaches {
    pub(crate) git: CacheGitCheck,
    pub(crate) directories: Vec<(
        PathBuf,
        String,
        crate::platform::script_file::CacheTreeSnapshot,
    )>,
}

pub(crate) struct TaskRemovalCandidates {
    pub(crate) files: Vec<PathBuf>,
    #[cfg(windows)]
    pub(crate) caches: Option<TaskCleanupCaches>,
}

pub(crate) struct TerminalCleanupCommand {
    pub(crate) launch_tip: String,
    #[expect(
        clippy::disallowed_types,
        reason = "The workspace owner dispatches the checked Git cleanup command."
    )]
    pub(crate) command: Command,
    #[cfg(windows)]
    pub(crate) caches: Option<TerminalCleanupCaches>,
}

pub(crate) struct WorktreeRetirement {
    #[expect(
        clippy::disallowed_types,
        reason = "The workspace owner runs the prepared retirement ref transaction."
    )]
    pub(crate) command: Command,
    pub(crate) input: String,
    pub(crate) commits: BTreeSet<String>,
}

/// Stop-time WIP coverage for Task worktree removal: the checkout keeps the
/// executor's archived dirt by design, so removal proves coverage by the
/// scanned WIP `commit` instead of cleanliness against the `parent` tip.
pub(crate) struct WipCoverage<'a> {
    pub commit: &'a str,
    pub parent: &'a str,
}

/// Disposable `read-tree` target for WIP coverage checks, inside the
/// worktree's own git dir (invisible to status and diffs). Best-effort
/// removed on drop, including a stale lock sibling.
struct WipCheckIndex {
    index: PathBuf,
}

impl WipCheckIndex {
    fn create(git_dir: &Path) -> Result<Self> {
        let name = format!("swarm-wip-check-{}.index", ulid::Ulid::generate());
        Ok(Self {
            index: git_dir.join(name),
        })
    }

    fn path(&self) -> &Path {
        &self.index
    }
}

impl Drop for WipCheckIndex {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.index);
        let _ = std::fs::remove_file(self.index.with_extension("lock"));
    }
}

/// WIP excludes the generated task card and removal deletes it separately.
fn is_generated_task_card(path: &[u8]) -> bool {
    path == b".swarm/task.md" || cfg!(windows) && path.eq_ignore_ascii_case(b".swarm/task.md")
}

#[cfg(windows)]
pub(crate) struct ScratchReclaimScan {
    subject: Subject,
    pub(crate) git: std::sync::Arc<CacheGitCheck>,
    pub(crate) directories: Vec<PathBuf>,
}

#[cfg(windows)]
pub(crate) struct CacheGitCheck {
    checkout: DiffCheckout,
    stamp: CheckoutReadStamp,
    index_identity: eliot_plugin::FileIdentity,
}

#[cfg(windows)]
impl CacheGitCheck {
    pub(crate) fn require_scratch_binding(&self, binding: &WorktreeScratchBinding) -> Result<()> {
        match binding {
            WorktreeScratchBinding::Creation(identity) => self.require_creation_identity(identity),
            WorktreeScratchBinding::Registration {
                artifact,
                ready_at_ms,
            } => self
                .checkout
                .require_scratch_registration(artifact, *ready_at_ms),
        }
    }

    pub(crate) fn require_creation_identity(&self, expected: &str) -> Result<()> {
        if self.checkout.root.creation_identity()? != expected {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Git checkout differs from the created worktree",
            ));
        }
        Ok(())
    }

    pub(crate) fn lock_for_removal(&self) -> Result<(Vec<DirectoryLock>, fs::File)> {
        let locks = self.checkout.lock_cache_metadata(&self.stamp)?;
        Ok((locks, self.confirm_with_index_pin()?))
    }

    pub(crate) fn confirm(&self) -> Result<()> {
        self.confirm_with_index_pin().map(drop)
    }

    fn confirm_with_index_pin(&self) -> Result<fs::File> {
        let checkout = DiffCheckout::open(
            &path_text(&self.checkout.root.path)?,
            Some(&path_text(self.checkout.binding().common_dir)?),
        )?;
        let (index_identity, index_pin) = checkout.pin_cache_index()?;
        if index_identity != self.index_identity || checkout.read_stamp()? != self.stamp {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Git checkout changed before cache reclaim",
            ));
        }
        Ok(index_pin)
    }
}

impl WorkspaceGit {
    pub(crate) fn new() -> Result<Self> {
        Ok(Self {
            git: GitProbe::new()?,
        })
    }

    /// Read the exact canonical checkout and repository common-directory identity.
    /// This is a bounded, read-only Git preflight and performs no Store work.
    pub(crate) async fn repository_identity(&self, path: &str) -> Result<(String, String)> {
        self.repository(path, Instant::now() + READ_TIME)
            .await?
            .checkout_and_common()
    }

    /// The repository name of `common_dir`'s `origin` remote
    /// ([`eliot_core::api::repository_name_from_url`]): one bounded
    /// `git config --get remote.origin.url` run in the common directory with
    /// the probe's sanitized environment (no inherited `GIT_*`). `None`
    /// without an origin, for a missing directory, or when Git cannot read
    /// it. The URL itself, which may embed credentials, never leaves here.
    pub(crate) async fn origin_name(&self, common_dir: &str, deadline: Instant) -> Option<String> {
        self.project_origin(common_dir, deadline)
            .await
            .ok()
            .flatten()
    }

    async fn project_origin(&self, common_dir: &str, deadline: Instant) -> Result<Option<String>> {
        let root = canonical_root(common_dir)?;
        let output = self
            .git
            .project_git_metadata(
                &root,
                &[
                    "config",
                    "--local",
                    "--no-includes",
                    "--get",
                    "remote.origin.url",
                ],
                Some(GitBinding {
                    git_dir: &root,
                    common_dir: &root,
                }),
                deadline,
            )
            .await?;
        match output.code {
            0 => Ok(eliot_core::api::repository_name_from_url(
                std::str::from_utf8(&output.stdout)
                    .map_err(|_| problem(ErrorCode::Unavailable, "Git origin is not UTF-8"))?,
            )),
            1 => Ok(None),
            _ => Err(problem(
                ErrorCode::Unavailable,
                "Git origin could not be read",
            )),
        }
    }

    /// Discover the canonical checkout containing an Owner-opened directory.
    /// Unlike `repository_identity`, this accepts a path below the Git root.
    pub(crate) async fn discover_repository_identity(
        &self,
        path: &str,
    ) -> Result<(String, String, bool)> {
        let requested = canonical_root(path)?;
        let deadline = Instant::now() + READ_TIME;
        let bytes = self
            .read(
                &requested,
                &[
                    "rev-parse",
                    "--path-format=absolute",
                    "--show-toplevel",
                    "--absolute-git-dir",
                    "--git-common-dir",
                ],
                deadline,
            )
            .await?;
        let (top, git_dir, common_dir) = identity_lines(&bytes)?;
        let checkout = canonical_root(&top)?;
        if !requested.starts_with(&checkout) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "Git checkout does not contain the requested workspace",
            ));
        }
        let common_dir = canonical_root(&common_dir)?;
        let linked = canonical_root(&git_dir)? != common_dir;
        Ok((path_text(&checkout)?, path_text(&common_dir)?, linked))
    }

    pub(crate) async fn freeze(
        &self,
        repo_path: &str,
        branch: &str,
        base_ref: Option<&str>,
        base_repo_path: Option<&str>,
        target: &str,
        require_parent_ancestry: bool,
    ) -> Result<FrozenWorkspaceGit> {
        let deadline = Instant::now() + READ_TIME;
        let source_is_parent_workspace = require_parent_ancestry && base_repo_path.is_none();
        let source = self
            .workspace_repository(repo_path, !source_is_parent_workspace, deadline)
            .await?;
        let base_source = match base_repo_path {
            Some(path) => {
                let base = self
                    .workspace_repository(path, !require_parent_ancestry, deadline)
                    .await?;
                if !git_path_matches(&base.common_dir, &source.common_dir) {
                    return Err(problem(
                        ErrorCode::SourceIntegrity,
                        "workspace base repository differs from project checkout",
                    ));
                }
                Some(base)
            }
            None => None,
        };
        if require_parent_ancestry {
            validate_integration_branch(branch)?;
        }
        self.validate_branch(&source.root, branch, deadline).await?;
        self.require_branch_namespace_free(&source.root, branch, deadline)
            .await?;
        let destination = destination_path(target)?;
        separate_target(&source, &destination)?;
        require_absent(&destination)?;
        if self
            .branch_oid(&source.root, branch, deadline)
            .await?
            .is_some()
        {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace branch must be unused",
            ));
        }
        let entries = self.entries(&source.root, deadline).await?;
        let full_ref = branch_ref(branch);
        if entries.iter().any(|entry| {
            entry.path == destination || entry.branch.as_deref() == Some(full_ref.as_str())
        }) {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace path or branch is already registered",
            ));
        }
        let base_root = base_source.as_ref().map_or(&source.root, |repo| &repo.root);
        let base_oid = if require_parent_ancestry {
            self.child_base_oid(base_root, base_ref, deadline).await?
        } else {
            self.worktree_commit(base_root, base_ref.unwrap_or("HEAD"), deadline)
                .await?
        };
        let verified = self
            .workspace_repository(repo_path, !source_is_parent_workspace, deadline)
            .await?;
        if !source.same_identity(&verified) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "source repository identity changed during freeze",
            ));
        }
        if let (Some(base), Some(base_path)) = (base_source.as_ref(), base_repo_path) {
            let verified_base = self
                .workspace_repository(base_path, !require_parent_ancestry, deadline)
                .await?;
            if !base.same_identity(&verified_base) {
                return Err(problem(
                    ErrorCode::SourceIntegrity,
                    "base workspace identity changed during freeze",
                ));
            }
        }
        Ok(FrozenWorkspaceGit {
            repo_path: path_text(&source.root)?,
            repo_common_dir: path_text(&source.common_dir)?,
            requested_branch: branch.to_owned(),
            base_oid,
            worktree_path: path_text(&destination)?,
        })
    }

    async fn worktree_commit(
        &self,
        root: &Path,
        reference: &str,
        deadline: Instant,
    ) -> Result<String> {
        if reference.is_empty() || reference.contains('\0') {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace base reference is empty or malformed",
            ));
        }
        let commit = format!("{reference}^{{commit}}");
        let base_oid = self
            .read_line(
                root,
                &["rev-parse", "--verify", "--end-of-options", &commit],
                deadline,
            )
            .await?;
        if !is_git_oid(&base_oid) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "resolved workspace base is not a full commit id",
            ));
        }
        Ok(base_oid)
    }

    async fn child_base_oid(
        &self,
        root: &Path,
        base_ref: Option<&str>,
        deadline: Instant,
    ) -> Result<String> {
        let head = self
            .git
            .workspace_command(root, &["symbolic-ref", "--quiet", "HEAD"], deadline)
            .await?;
        if head.code == 1 {
            return Err(problem(
                ErrorCode::NotAllowed,
                "parent workspace has a detached HEAD",
            ));
        }
        if head.code != 0 {
            return Err(problem(
                ErrorCode::Unavailable,
                "parent workspace branch cannot be read",
            ));
        }
        let branch = line(&head.stdout)?;
        if !branch.starts_with("refs/heads/") {
            return Err(problem(
                ErrorCode::NotAllowed,
                "parent workspace HEAD must name a local branch",
            ));
        }
        let tip = self.worktree_commit(root, &branch, deadline).await?;
        let Some(reference) = base_ref else {
            return Ok(tip);
        };
        let base = self.worktree_commit(root, reference, deadline).await?;
        if base == tip {
            return Ok(base);
        }
        let ancestry = self
            .git
            .workspace_command(
                root,
                &["merge-base", "--is-ancestor", &base, &tip],
                deadline,
            )
            .await?;
        match ancestry.code {
            0 => Ok(base),
            1 => Err(problem(
                ErrorCode::NotAllowed,
                "child worktree base is outside the parent's current branch history",
            )),
            _ => Err(problem(
                ErrorCode::Unavailable,
                "child worktree base ancestry could not be verified",
            )),
        }
    }

    /// A requested branch must not collide with the branch namespace: an
    /// existing branch `atlas/a1` blocks `atlas/a1/work` (Git cannot create
    /// a ref under an existing ref), and an existing `atlas/a1/work` blocks
    /// a new `atlas/a1`. The conflict is refused before admission.
    async fn require_branch_namespace_free(
        &self,
        root: &Path,
        branch: &str,
        deadline: Instant,
    ) -> Result<()> {
        let mut prefix = String::new();
        for component in branch.split('/') {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(component);
            if prefix.len() == branch.len() {
                break;
            }
            if self.branch_oid(root, &prefix, deadline).await?.is_some() {
                return Err(problem(
                    ErrorCode::AlreadyExists,
                    "workspace branch conflicts with an existing branch",
                ));
            }
        }
        let pattern = format!("refs/heads/{branch}/");
        let output = self
            .git
            .workspace_command(
                root,
                &["for-each-ref", "--format=%(refname)", &pattern],
                deadline,
            )
            .await?;
        if output.code != 0 {
            return Err(problem(
                ErrorCode::Unknown,
                "branch namespace check did not complete",
            ));
        }
        if !output.stdout.is_empty() {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace branch conflicts with an existing branch namespace",
            ));
        }
        Ok(())
    }

    /// Requires the manager's durable `creating` intent. This never spawns the
    /// returned mutator and cannot repair/replay a partial previous creation.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the Git command for an admitted worktree creation."
    )]
    pub(crate) async fn prepare_create(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<Command> {
        if preparation.phase != WorkspacePhase::Creating {
            return Err(problem(
                ErrorCode::BadState,
                "workspace create requires its creating marker",
            ));
        }
        let deadline = Instant::now() + READ_TIME;
        let source = self.source(preparation, deadline).await?;
        self.validate_branch(&source.root, &preparation.requested_branch, deadline)
            .await?;
        let target = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target)?;
        require_absent(&target)?;
        #[cfg(windows)]
        create_private_worktree_parents(&target)?;
        if self
            .branch_oid(&source.root, &preparation.requested_branch, deadline)
            .await?
            .is_some()
        {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace branch already exists; inspect instead of replaying create",
            ));
        }
        let full_ref = branch_ref(&preparation.requested_branch);
        if self
            .entries(&source.root, deadline)
            .await?
            .iter()
            .any(|entry| entry.path == target || entry.branch.as_deref() == Some(full_ref.as_str()))
        {
            return Err(problem(
                ErrorCode::AlreadyExists,
                "workspace registration already exists; inspect instead of replaying create",
            ));
        }
        let commit = format!("{}^{{commit}}", preparation.base_oid);
        let actual = self
            .read_line(
                &source.root,
                &["rev-parse", "--verify", "--end-of-options", &commit],
                deadline,
            )
            .await?;
        if actual != preparation.base_oid {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "frozen base commit cannot be read exactly",
            ));
        }
        let target_text = git_path_argument(&target)?;
        let mut command = self
            .git
            .prepare_workspace_command(
                &source.root,
                &[
                    "-c",
                    "core.sparseCheckout=false",
                    "-c",
                    "index.sparse=false",
                    "-c",
                    "core.logAllRefUpdates=always",
                    "-c",
                    "worktree.useRelativePaths=false",
                    "worktree",
                    "add",
                    "--no-guess-remote",
                    "-b",
                    &preparation.requested_branch,
                    "--",
                    &target_text,
                    &preparation.base_oid,
                ],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                deadline,
            )
            .await?;
        command.env("GIT_COMMITTER_NAME", creation_committer(preparation));
        command.env("GIT_COMMITTER_EMAIL", "worktree@eliot.invalid");
        Ok(command)
    }

    /// Git can leave its new branch after a failed checkout has removed its
    /// registration and directory. Authorize deletion only for our own ref.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares rollback of the branch left by a failed checkout."
    )]
    pub(crate) async fn prepare_failed_checkout_rollback(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<Option<Command>> {
        let deadline = Instant::now() + READ_TIME;
        let source = self.source(preparation, deadline).await?;
        let target = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target)?;
        let branch = branch_ref(&preparation.requested_branch);
        if !absent(&target)?
            || self
                .entries(&source.root, deadline)
                .await?
                .iter()
                .any(|entry| {
                    entry.path == target || entry.branch.as_deref() == Some(branch.as_str())
                })
        {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace path or Git registration remains",
            ));
        }
        let Some(branch_tip) = self
            .branch_oid(&source.root, &preparation.requested_branch, deadline)
            .await?
        else {
            return Ok(None);
        };
        if branch_tip != preparation.base_oid {
            return Err(problem(
                ErrorCode::WorkspaceCommits,
                "remaining branch tip differs from the frozen base; preserving the branch",
            ));
        }
        if !self
            .creation_branch_is_owned(preparation, &source, deadline)
            .await?
        {
            return Err(problem(
                ErrorCode::WorkspaceBranchPreserved,
                "remaining branch does not match the launch's creation marker; preserving it",
            ));
        }
        self.git
            .prepare_workspace_command(
                &source.root,
                &[
                    "update-ref",
                    "--no-deref",
                    "-d",
                    &branch,
                    &preparation.base_oid,
                ],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                deadline,
            )
            .await
            .map(Some)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This prepares removal of a worktree created by the failed launch."
    )]
    pub(crate) async fn prepare_created_worktree_rollback(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<Option<Command>> {
        if absent(&destination_path(&preparation.worktree_path)?)? {
            return Ok(None);
        }
        let deadline = Instant::now() + READ_TIME;
        let subject = self.subject(preparation, deadline).await?;
        if subject.head != preparation.base_oid {
            return Err(problem(
                ErrorCode::WorkspaceCommits,
                "created worktree contains commits beyond the frozen base; preserving it",
            ));
        }
        if !self
            .creation_branch_is_owned(preparation, &subject.source, deadline)
            .await?
        {
            return Err(problem(
                ErrorCode::WorkspaceBranchPreserved,
                "worktree branch does not match the launch's creation marker; preserving it",
            ));
        }
        self.require_created_clean(&subject, deadline).await?;
        self.confirm_subject(preparation, &subject, deadline)
            .await?;
        let target = git_path_argument(&subject.target.root)?;
        self.git
            .prepare_workspace_command_with_config_roots(
                &subject.source.root,
                &["worktree", "remove", "--", &target],
                GitBinding {
                    git_dir: &subject.source.git_dir,
                    common_dir: &subject.source.common_dir,
                },
                &[&subject.target.root],
                deadline,
            )
            .await
            .map(Some)
    }

    async fn creation_branch_is_owned(
        &self,
        preparation: &WorkspacePreparation,
        source: &Repository,
        deadline: Instant,
    ) -> Result<bool> {
        if self
            .branch_oid(&source.root, &preparation.requested_branch, deadline)
            .await?
            .as_deref()
            != Some(preparation.base_oid.as_str())
        {
            return Ok(false);
        }
        let branch = branch_ref(&preparation.requested_branch);
        let provenance = self
            .read_line(
                &source.root,
                &["reflog", "show", "-n", "1", "--format=%gn;%ge;%H", &branch],
                deadline,
            )
            .await?;
        let expected = format!(
            "{};worktree@eliot.invalid;{}",
            creation_committer(preparation),
            preparation.base_oid,
        );
        Ok(provenance == expected)
    }

    /// Call only after the manager confirms the previous mutator is quiescent.
    pub(crate) async fn inspect(
        &self,
        preparation: &WorkspacePreparation,
    ) -> WorkspaceCreationOutcome {
        self.inspect_created(preparation)
            .await
            .unwrap_or_else(unknown_workspace_readback)
    }

    /// Identity-only readback for an already accepted workspace. Dirty files and
    /// legitimate branch advancement are allowed; this cannot prove initial
    /// creation/population or authorize setup replay. Prior mutators must be quiescent.
    pub(crate) async fn inspect_retained(
        &self,
        preparation: &WorkspacePreparation,
    ) -> WorkspaceCreationOutcome {
        let readback = async {
            let deadline = Instant::now() + READ_TIME;
            // A registry scan visits every sibling worktree. Bracket one full
            // registration check with two reads of this checkout's identity.
            // Creation and removal still check registration on both sides of IO.
            let (source, path) = self.checkout_paths(preparation, deadline).await?;
            let subject = self
                .linked_checkout(preparation, source, &path, deadline, false)
                .await?;
            self.confirm_subject(preparation, &subject, deadline)
                .await?;
            Ok::<_, Error>(WorkspaceCreationOutcome::Verified {
                repo_path: path_text(&subject.source.root)?,
                repo_common_dir: path_text(&subject.source.common_dir)?,
                worktree_path: path_text(&subject.target.root)?,
                branch: preparation.requested_branch.clone(),
                head: subject.head,
                worktree_identity: None,
                branch_drift: None,
            })
        }
        .await;
        readback.unwrap_or_else(unknown_workspace_readback)
    }

    /// Capture only work that belongs in the stopped writer's WIP. Use the
    /// same tag and index/HEAD checks as cleanup without removing anything.
    pub(crate) async fn task_wip_paths(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<(PathBuf, String, BTreeSet<String>)> {
        let subject = self.subject(preparation, deadline).await?;
        let mut state = self.git.scope_state(&preparation.worktree_path).await?;
        if state.root != subject.target.root || state.head.as_ref() != Some(&subject.head) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task WIP Workspace changed",
            ));
        }
        state
            .changed
            .retain(|path| !is_generated_task_card(path.as_bytes()));
        #[cfg(windows)]
        if !state.changed.is_empty()
            && let Some(caches) = self.verified_tagged_caches(&subject, deadline).await?
        {
            state.changed.retain(|path| {
                let path = state.root.join(path);
                !caches
                    .directories
                    .iter()
                    .any(|(dir, _)| path.starts_with(dir))
            });
        }
        self.confirm_subject(preparation, &subject, deadline)
            .await?;
        Ok((state.root, subject.head, state.changed))
    }

    /// Resume-only readback. A clean changed checkout must agree with its Git
    /// registration and have native evidence for each switch from the prior branch.
    /// The frozen branch remains the cleanup identity.
    pub(crate) async fn inspect_resume_retained<F>(
        &self,
        preparation: &WorkspacePreparation,
        prior_drift: Option<&eliot_core::WorkspaceBranchDrift>,
        lookup: impl Fn(String, i64) -> F,
    ) -> WorkspaceCreationOutcome
    where
        F: std::future::Future<Output = Result<Vec<eliot_store::NativeBranchSwitchCandidate>>>,
    {
        let readback = async {
            let deadline = Instant::now() + READ_TIME;
            let subject = self.subject_inner(preparation, deadline, true).await?;
            if subject.branch.is_none() {
                let prior_identity = prior_ready_head_identity(preparation).ok_or_else(|| {
                    problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "prior generation has no exact verified HEAD identity",
                    )
                })?;
                return self
                    .inspect_resume_detached(
                        preparation,
                        &subject,
                        &prior_identity,
                        prior_detached_drift(preparation).as_ref(),
                        &lookup,
                        deadline,
                    )
                    .await;
            }
            let branch = subject.branch.as_deref().ok_or_else(|| {
                problem(ErrorCode::SourceIntegrity, "workspace HEAD is not a local branch")
            })?;
            let observed = branch
                .strip_prefix("refs/heads/")
                .ok_or_else(|| problem(ErrorCode::SourceIntegrity, "workspace HEAD is not a local branch"))?
                .to_owned();
            let prior_identity = prior_ready_head_identity(preparation);
            let prior_label = prior_identity.as_ref().map(|identity| match identity {
                eliot_core::WorkspaceHeadIdentity::Symbolic { branch, .. } => branch.clone(),
                eliot_core::WorkspaceHeadIdentity::Detached { head } => head.clone(),
            });
            let prior_branch = prior_label.or_else(|| prior_ready_branch(preparation)).or_else(|| {
                let prior_was_elsewhere = prior_drift.is_some_and(|drift| {
                    drift.observed_branch != preparation.requested_branch
                });
                (!prior_was_elsewhere).then(|| preparation.requested_branch.clone())
            }).ok_or_else(|| {
                problem(ErrorCode::WorkspaceBranchUnattributed,
                    &format!(
                        "prior generation branch is unavailable; original '{}' and observed '{}'",
                        preparation.requested_branch, observed
                    ),
                )
            })?;
            let branch_drift = if observed == prior_branch {
                if observed == preparation.requested_branch {
                    None
                } else {
                    let prior_drift = prior_drift
                        .filter(|drift| drift.observed_branch == observed)
                        .ok_or_else(|| {
                            problem(ErrorCode::WorkspaceBranchUnattributed,
                                &format!(
                                    "prior branch identity lacks validated native evidence; original '{}' and observed '{}'",
                                    preparation.requested_branch, observed
                                ),
                            )
                        })?;
                    self.verify_checkout_reflog(&subject.target, prior_drift, deadline).await?;
                    let mut retained = prior_drift.clone();
                    retained.prior_generation_branch = Some(prior_branch.clone());
                    Some(retained)
                }
            } else {
                let unattributed = || {
                    problem(ErrorCode::WorkspaceBranchUnattributed,
                        &format!(
                            "external or unattributed branch change: original '{}' and observed '{}'",
                            prior_branch, observed
                        ),
                    )
                };
                let checkouts = self.checkout_reflog(&subject.target, deadline).await?;
                let prior_generation = preparation.target_generation.saturating_sub(1);
                let prior_start = preparation.outcome.as_ref()
                    .and_then(|outcome| outcome["resume_previous"]["start_command_id"].as_str());
                let owned = prior_start.map(|start| read_checkout_evidence(&subject.target, start))
                    .transpose()?.unwrap_or_default();
                let mut expected_to = observed.as_str();
                let mut before_seq = i64::MAX;
                let mut drift = None;
                for checkout in &checkouts {
                    if checkout.to != expected_to {
                        return Err(unattributed());
                    }
                    let candidates = lookup(checkout.to.clone(), checkout.at_ms)
                        .await
                        .map_err(|mut error| {
                            error.message = Box::new(format!(
                                "{}; original '{}' and observed '{}'",
                                error.message, prior_branch, observed
                            ));
                            error
                        })?;
                    let mut matched = candidates.iter().filter(|candidate| {
                        checkout.matches_time(candidate.started_at_ms, candidate.completed_at_ms)
                    });
                    let mut others = matched
                        .clone()
                        .filter(|candidate| candidate.agent != preparation.agent);
                    if let Some(other) = others.next() {
                        if others.next().is_some() {
                            return Err(unattributed());
                        }
                        return Err(problem(ErrorCode::WorkspaceBranchOtherAgent,
                            &format!(
                                "branch change is attributed to Agent {} generation {}; original '{}' and observed '{}'",
                                other.agent, other.generation, prior_branch, observed
                            ),
                        ));
                    }
                    let evidence = matched
                        .find(|candidate| {
                            candidate.generation == prior_generation
                                && candidate.terminal_seq < before_seq
                        });
                    if checkout.from == prior_branch
                        && let Some(eliot_core::WorkspaceHeadIdentity::Detached { head }) =
                            prior_identity.as_ref()
                        && checkout_old_head(&subject.target, checkout)?.as_deref() != Some(head)
                    {
                        return Err(unattributed());
                    }
                    let git_checkout = prior_start.filter(|_| owned_checkout(&owned, &checkouts, checkout))
                        .map(|start| eliot_core::WorkspaceGitCheckout {
                            start_command_id: start.to_owned(),
                            head: checkout.head.clone(),
                            at_ms: checkout.at_ms,
                        });
                    if git_checkout.is_none() && evidence.is_none() {
                        return Err(unattributed());
                    }
                    if let Some(evidence) = evidence {
                        before_seq = evidence.start_seq;
                    }
                    drift.get_or_insert_with(|| eliot_core::WorkspaceBranchDrift {
                        original_branch: preparation.requested_branch.clone(),
                        observed_branch: observed.clone(),
                        prior_generation_branch: (!matches!(
                            prior_identity.as_ref(),
                            Some(eliot_core::WorkspaceHeadIdentity::Detached { .. })
                        ))
                        .then(|| prior_branch.clone()),
                        native_from_branch: Some(checkout.from.clone()),
                        git_checkout,
                        native_event_seq: evidence.map(|evidence| evidence.terminal_seq),
                        native_start_seq: evidence.map(|evidence| evidence.start_seq),
                        native_generation: Some(prior_generation),
                        native_at_ms: evidence.map(|evidence| evidence.completed_at_ms),
                        native_started_at_ms: evidence.map(|evidence| evidence.started_at_ms),
                    });
                    expected_to = &checkout.from;
                    if expected_to == prior_branch {
                        break;
                    }
                }
                if expected_to != prior_branch {
                    return Err(unattributed());
                }
                drift
            };
            if branch_drift.is_some() {
                self.require_workspace_clean(&subject, deadline, true)
                    .await
                    .map_err(|mut error| {
                        error.message = format!(
                            "{}; original branch '{}' and observed branch '{}'",
                            error.message, preparation.requested_branch, observed
                        )
                        .into();
                        error
                    })?;
            }
            self.confirm_subject_mode(preparation, &subject, deadline, true)
                .await?;
            Ok::<_, Error>(WorkspaceCreationOutcome::Verified {
                repo_path: path_text(&subject.source.root)?,
                repo_common_dir: path_text(&subject.source.common_dir)?,
                worktree_path: path_text(&subject.target.root)?,
                branch: observed,
                head: subject.head,
                worktree_identity: None,
                branch_drift: branch_drift.map(Box::new),
            })
        }
        .await;
        readback.unwrap_or_else(unknown_workspace_readback)
    }

    async fn inspect_resume_detached<F, Fut>(
        &self,
        preparation: &WorkspacePreparation,
        subject: &Subject,
        prior: &eliot_core::WorkspaceHeadIdentity,
        prior_proof: Option<&eliot_core::WorkspaceDetachedDrift>,
        lookup: &F,
        deadline: Instant,
    ) -> Result<WorkspaceCreationOutcome>
    where
        F: Fn(String, i64) -> Fut,
        Fut: std::future::Future<Output = Result<Vec<eliot_store::NativeBranchSwitchCandidate>>>,
    {
        let target_head = &subject.head;
        let prior_label = match prior {
            eliot_core::WorkspaceHeadIdentity::Symbolic { branch, head } => {
                if branch.is_empty() || !is_git_oid(head) {
                    return Err(problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "prior symbolic HEAD identity is malformed",
                    ));
                }
                branch.as_str()
            }
            eliot_core::WorkspaceHeadIdentity::Detached { head } => {
                if !is_git_oid(head) {
                    return Err(problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "prior detached HEAD identity is malformed",
                    ));
                }
                head.as_str()
            }
        };

        let proof = if let (eliot_core::WorkspaceHeadIdentity::Detached { head }, Some(proof)) =
            (prior, prior_proof)
        {
            self.verify_detached_checkout_reflog(
                &subject.target,
                proof,
                &proof.reflog_to,
                deadline,
            )
            .await?;
            if head != target_head {
                let start = preparation
                    .outcome
                    .as_ref()
                    .and_then(|outcome| outcome["resume_previous"]["start_command_id"].as_str())
                    .ok_or_else(|| {
                        problem(
                            ErrorCode::WorkspaceBranchUnattributed,
                            "prior detached generation has no start-bound commit evidence",
                        )
                    })?;
                self.verify_detached_commit_chain(
                    &subject.target,
                    start,
                    head,
                    target_head,
                    deadline,
                )
                .await?;
            }
            proof.clone()
        } else {
            let checkouts = self.checkout_reflog(&subject.target, deadline).await?;
            let prior_generation = preparation.target_generation.saturating_sub(1);
            let prior_start = preparation
                .outcome
                .as_ref()
                .and_then(|outcome| outcome["resume_previous"]["start_command_id"].as_str());
            let owned = prior_start
                .map(|start| read_checkout_evidence(&subject.target, start))
                .transpose()?
                .unwrap_or_default();
            let checkout_head = checkouts.first().map(|checkout| checkout.head.as_str());
            if let Some(checkout_head) = checkout_head
                && checkout_head != target_head
            {
                let start = prior_start.ok_or_else(|| {
                    problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "prior generation has no start-bound commit evidence",
                    )
                })?;
                self.verify_detached_commit_chain(
                    &subject.target,
                    start,
                    checkout_head,
                    target_head,
                    deadline,
                )
                .await?;
            }
            let mut expected_to = checkout_head.unwrap_or(target_head).to_owned();
            let mut before_seq = i64::MAX;
            let mut newest_proof = None;
            let mut reached_prior = false;

            for checkout in &checkouts {
                if checkout.to != expected_to
                    || !is_git_oid(&checkout.head)
                    || (is_git_oid(&checkout.to) && checkout.head != checkout.to)
                {
                    return Err(problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        &format!(
                            "detached checkout reflog does not continue the verified HEAD chain; original '{}' and observed detached HEAD '{}'",
                            preparation.requested_branch, target_head
                        ),
                    ));
                }
                let candidates =
                    lookup(checkout.to.clone(), checkout.at_ms)
                        .await
                        .map_err(|mut error| {
                            error.message = Box::new(format!(
                                "{}; original '{}' and observed detached HEAD '{}'",
                                error.message, preparation.requested_branch, target_head
                            ));
                            error
                        })?;
                let mut matched = candidates.iter().filter(|candidate| {
                    checkout.matches_time(candidate.started_at_ms, candidate.completed_at_ms)
                });
                let mut others = matched
                    .clone()
                    .filter(|candidate| candidate.agent != preparation.agent);
                if let Some(other) = others.next() {
                    if others.next().is_some() {
                        return Err(problem(
                            ErrorCode::WorkspaceBranchUnattributed,
                            "detached checkout transition has ambiguous native ownership",
                        ));
                    }
                    return Err(problem(
                        ErrorCode::WorkspaceBranchOtherAgent,
                        &format!(
                            "detached checkout is attributed to Agent {} generation {}",
                            other.agent, other.generation
                        ),
                    ));
                }
                let evidence = matched.find(|candidate| {
                    candidate.generation == prior_generation && candidate.terminal_seq < before_seq
                });
                let git_checkout = prior_start
                    .filter(|_| owned_checkout(&owned, &checkouts, checkout))
                    .map(|start| eliot_core::WorkspaceGitCheckout {
                        start_command_id: start.to_owned(),
                        head: checkout.head.clone(),
                        at_ms: checkout.at_ms,
                    });
                if git_checkout.is_none() && evidence.is_none() {
                    return Err(problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "detached checkout transition has no native candidate or start-bound hook receipt",
                    ));
                }
                if let Some(evidence) = evidence {
                    before_seq = evidence.start_seq;
                }

                let old_head = checkout_old_head(&subject.target, checkout)?.ok_or_else(|| {
                    problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "detached checkout reflog entry has no unique raw HEAD predecessor",
                    )
                })?;
                if checkout.from == prior_label && old_head == prior_identity_head(prior) {
                    reached_prior = true;
                }
                newest_proof.get_or_insert_with(|| eliot_core::WorkspaceDetachedDrift {
                    original_branch: preparation.requested_branch.clone(),
                    prior: prior.clone(),
                    reflog_from: checkout.from.clone(),
                    reflog_to: checkout.to.clone(),
                    git_checkout,
                    native_event_seq: evidence.map(|evidence| evidence.terminal_seq),
                    native_start_seq: evidence.map(|evidence| evidence.start_seq),
                    native_generation: Some(prior_generation),
                    native_at_ms: evidence.map(|evidence| evidence.completed_at_ms),
                    native_started_at_ms: evidence.map(|evidence| evidence.started_at_ms),
                });

                if reached_prior {
                    break;
                }
                expected_to = checkout.from.clone();
            }

            if !reached_prior {
                return Err(problem(
                    ErrorCode::WorkspaceBranchUnattributed,
                    &format!(
                        "detached checkout chain does not reach the exact prior verified HEAD; original '{}' and observed detached HEAD '{}'",
                        preparation.requested_branch, target_head
                    ),
                ));
            }
            newest_proof.ok_or_else(|| {
                problem(
                    ErrorCode::WorkspaceBranchUnattributed,
                    "detached HEAD has no attributed checkout transition",
                )
            })?
        };

        self.require_workspace_clean(subject, deadline, true)
            .await
            .map_err(|mut error| {
                error.message = format!(
                    "{}; original branch '{}' and observed detached HEAD '{}'",
                    error.message, preparation.requested_branch, target_head
                )
                .into();
                error
            })?;
        self.confirm_subject_mode(preparation, subject, deadline, true)
            .await?;
        Ok(WorkspaceCreationOutcome::VerifiedDetached {
            repo_path: path_text(&subject.source.root)?,
            repo_common_dir: path_text(&subject.source.common_dir)?,
            worktree_path: path_text(&subject.target.root)?,
            head: subject.head.clone(),
            worktree_identity: None,
            checkout_drift: Some(Box::new(proof)),
        })
    }

    async fn verify_detached_checkout_reflog(
        &self,
        worktree: &Repository,
        proof: &eliot_core::WorkspaceDetachedDrift,
        head: &str,
        deadline: Instant,
    ) -> Result<()> {
        let checkouts = self.checkout_reflog(worktree, deadline).await?;
        let valid = if let Some(entry) = checkouts.first() {
            let owner_valid = if let Some(git_checkout) = &proof.git_checkout {
                entry.at_ms == git_checkout.at_ms
                    && entry.head == git_checkout.head
                    && owned_checkout(
                        &read_checkout_evidence(worktree, &git_checkout.start_command_id)?,
                        &checkouts,
                        entry,
                    )
            } else if let (Some(started), Some(completed)) =
                (proof.native_started_at_ms, proof.native_at_ms)
            {
                entry.matches_time(started, completed)
            } else {
                false
            };
            entry.from == proof.reflog_from
                && entry.to == proof.reflog_to
                && entry.to == head
                && entry.head == head
                && owner_valid
        } else {
            false
        };
        if !valid {
            return Err(problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "latest detached checkout reflog no longer matches the retained proof",
            ));
        }
        Ok(())
    }

    /// A commit advances detached HEAD without a checkout transition. Each
    /// ordinary single-parent commit needs a receipt from the exact prior
    /// Runtime's Git hook; reset, rebase, and checkout records hold.
    async fn verify_detached_commit_chain(
        &self,
        worktree: &Repository,
        start: &str,
        prior: &str,
        head: &str,
        deadline: Instant,
    ) -> Result<()> {
        const MAX_HEAD_REFLOG_BYTES: u64 = 4 * 1024 * 1024;
        const MAX_COMMITS: usize = 32;
        let invalid = || {
            problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "detached HEAD did not advance solely through retained commits",
            )
        };
        let path = worktree.git_dir.join("logs").join("HEAD");
        reject_links(&path).map_err(|_| invalid())?;
        let mut raw = Vec::new();
        fs::File::open(path)
            .and_then(|file| file.take(MAX_HEAD_REFLOG_BYTES + 1).read_to_end(&mut raw))
            .map_err(|_| invalid())?;
        if raw.len() as u64 > MAX_HEAD_REFLOG_BYTES || !raw.ends_with(b"\n") {
            return Err(invalid());
        }
        let owned = read_checkout_evidence(worktree, start)?;
        let mut chain = Vec::new();
        let mut expected = head;
        for line in raw[..raw.len() - 1].rsplit(|byte| *byte == b'\n') {
            if expected == prior {
                break;
            }
            if chain.len() == MAX_COMMITS {
                return Err(invalid());
            }
            let separator = line
                .iter()
                .position(|byte| *byte == b'\t')
                .ok_or_else(invalid)?;
            let (metadata, subject_with_tab) = line.split_at(separator);
            let subject = &subject_with_tab[1..];
            let subject = std::str::from_utf8(subject).map_err(|_| invalid())?;
            if !subject.starts_with("commit: ") || subject.contains(['\t', '\r', '\n']) {
                return Err(invalid());
            }
            let metadata = std::str::from_utf8(metadata).map_err(|_| invalid())?;
            let fields = metadata.split_whitespace().collect::<Vec<_>>();
            if fields.len() < 5 {
                return Err(invalid());
            }
            let (old, new) = (fields[0], fields[1]);
            if !is_git_oid(old) || !is_git_oid(new) || new != expected {
                return Err(invalid());
            }
            let at = fields[fields.len() - 2]
                .parse::<i64>()
                .map_err(|_| invalid())?;
            let receipt = format!("commit:{old}:{new}\t{subject}\tHEAD@{{{at}}}\t{new}");
            if owned.lines().filter(|line| *line == receipt).count() != 1 {
                return Err(invalid());
            }
            chain.push((new.to_owned(), old.to_owned()));
            expected = old;
        }
        if expected != prior || chain.is_empty() {
            return Err(invalid());
        }
        let mut args = vec!["rev-list", "--parents", "--no-walk=unsorted"];
        args.extend(chain.iter().map(|(oid, _)| oid.as_str()));
        let parents = self.read(&worktree.root, &args, deadline).await?;
        let parents = std::str::from_utf8(&parents).map_err(|_| invalid())?;
        let mut seen = BTreeSet::new();
        for line in parents.lines() {
            let mut fields = line.split_whitespace();
            let oid = fields.next().ok_or_else(invalid)?;
            let parent = fields.next().ok_or_else(invalid)?;
            if fields.next().is_some()
                || !chain.iter().any(|(new, old)| new == oid && old == parent)
                || !seen.insert(oid)
            {
                return Err(invalid());
            }
        }
        if seen.len() != chain.len() {
            return Err(invalid());
        }
        Ok(())
    }

    async fn verify_checkout_reflog(
        &self,
        worktree: &Repository,
        drift: &eliot_core::WorkspaceBranchDrift,
        deadline: Instant,
    ) -> Result<()> {
        let checkouts = self.checkout_reflog(worktree, deadline).await?;
        let prior_branch = drift.native_from_branch.as_deref().unwrap_or("");
        let observed_branch = &drift.observed_branch;
        let valid = if let Some(entry) = checkouts
            .first()
            .filter(|entry| entry.from == prior_branch && &entry.to == observed_branch)
        {
            if let Some(proof) = &drift.git_checkout {
                entry.at_ms == proof.at_ms
                    && entry.head == proof.head
                    && owned_checkout(
                        &read_checkout_evidence(worktree, &proof.start_command_id)?,
                        &checkouts,
                        entry,
                    )
            } else {
                entry.matches_time(
                    drift.native_started_at_ms.unwrap_or_default(),
                    drift.native_at_ms.unwrap_or_default(),
                )
            }
        } else {
            false
        };
        if !valid {
            return Err(problem(
                ErrorCode::WorkspaceBranchUnattributed,
                &format!(
                    "latest checkout reflog does not match the native operation; original '{}' and observed '{}'",
                    prior_branch, observed_branch
                ),
            ));
        }
        Ok(())
    }

    async fn checkout_reflog(
        &self,
        worktree: &Repository,
        deadline: Instant,
    ) -> Result<Vec<CheckoutReflogEntry>> {
        let output = self
            .read(
                &worktree.root,
                &[
                    "reflog",
                    "show",
                    "--date=unix",
                    "--format=%gs%x09%gD%x09%H",
                    "-n",
                    "32",
                    "HEAD",
                ],
                deadline,
            )
            .await?;
        let text = std::str::from_utf8(&output).map_err(|_| {
            problem(
                ErrorCode::SourceIntegrity,
                "HEAD checkout reflog is not UTF-8",
            )
        })?;
        // Git returns newest first. A current-branch rename also changes HEAD.
        let checkouts = text.lines().filter_map(|line| {
            let (subject, rest) = line.split_once('\t')?;
            let (selector, head) = rest.split_once('\t')?;
            let epoch = selector.strip_prefix("HEAD@{")?.strip_suffix('}')?;
            let (from, to) = if let Some(checkout) = subject.strip_prefix("checkout: moving from ")
            {
                checkout.split_once(" to ")?
            } else {
                let (from, to) = subject
                    .strip_prefix("Branch: renamed ")?
                    .split_once(" to ")?;
                (
                    from.strip_prefix("refs/heads/")?,
                    to.strip_prefix("refs/heads/")?,
                )
            };
            Some((from, to, epoch, head, line))
        });
        checkouts
            .filter(|(from, to, ..)| from != to)
            .map(|(from, to, epoch, head, line)| {
                let at_ms = epoch
                    .parse::<i64>()
                    .ok()
                    .and_then(|seconds| seconds.checked_mul(1000))
                    .ok_or_else(|| {
                        problem(
                            ErrorCode::SourceIntegrity,
                            "checkout reflog time is invalid",
                        )
                    })?;
                let mut entry = CheckoutReflogEntry {
                    from: from.to_owned(),
                    to: to.to_owned(),
                    at_ms,
                    head: head.to_owned(),
                    record: line.to_owned(),
                };
                if let Some(old_head) = checkout_old_head(worktree, &entry).ok().flatten() {
                    entry.from = checkout_endpoint(from, &old_head);
                }
                entry.to = checkout_endpoint(to, &entry.head);
                Ok(entry)
            })
            .collect()
    }

    pub(crate) async fn creation_is_absent(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<bool> {
        let deadline = Instant::now() + READ_TIME;
        let source = self.source(preparation, deadline).await?;
        let target = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target)?;
        let branch = branch_ref(&preparation.requested_branch);
        let entries = self.entries(&source.root, deadline).await?;
        Ok(!entries
            .iter()
            .any(|entry| entry.path == target || entry.branch.as_deref() == Some(branch.as_str()))
            && absent(&target)?
            && self
                .branch_oid(&source.root, &preparation.requested_branch, deadline)
                .await?
                .is_none())
    }

    async fn inspect_created(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<WorkspaceCreationOutcome> {
        let deadline = Instant::now() + READ_TIME;
        if self.creation_is_absent(preparation).await? {
            return Ok(WorkspaceCreationOutcome::Failed {
                code: "not_created".to_owned(),
                message: "no workspace path, branch, or registration exists".to_owned(),
                failure_where: Some("store.dispatch.workspace_gate".to_owned()),
                origin: Some(eliot_core::FailureOrigin::Swarm),
                origin_evidence: Some(
                    "managed workspace preparation gate found no subject".to_owned(),
                ),
            });
        }
        let subject = self.subject(preparation, deadline).await?;
        if subject.head != preparation.base_oid {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "created workspace HEAD differs from the frozen base",
            ));
        }
        self.require_created_clean(&subject, deadline).await?;
        self.confirm_subject(preparation, &subject, deadline)
            .await?;
        Ok(WorkspaceCreationOutcome::Verified {
            repo_path: path_text(&subject.source.root)?,
            repo_common_dir: path_text(&subject.source.common_dir)?,
            worktree_path: path_text(&subject.target.root)?,
            branch: preparation.requested_branch.clone(),
            head: subject.head,
            worktree_identity: None,
            branch_drift: None,
        })
    }

    async fn require_created_clean(&self, subject: &Subject, deadline: Instant) -> Result<()> {
        let status = self
            .read(
                &subject.target.root,
                &[
                    "status",
                    "--porcelain=v2",
                    "--untracked-files=all",
                    "--ignored=matching",
                    "--ignore-submodules=none",
                    "-z",
                ],
                deadline,
            )
            .await?;
        if !status.is_empty() {
            return Err(problem(
                ErrorCode::Dirty,
                "created workspace has tracked, untracked, or ignored changes",
            ));
        }
        Ok(())
    }

    /// Read-only full preflight. The manager holds its removing/cancellation gate
    /// before deleting returned regular files individually; never delete a scratch
    /// directory recursively or use this list as authority for tracked files.
    pub(crate) async fn removal_candidates(
        &self,
        preparation: &WorkspacePreparation,
        scratch: &[String],
        expected_tip: Option<&str>,
        deadline: Instant,
    ) -> Result<(String, Vec<PathBuf>)> {
        let (head, candidates) = self
            .removal_candidates_inner(preparation, scratch, expected_tip, None, false, deadline)
            .await?;
        Ok((head, candidates.files))
    }

    /// Task removal admits only exact generated scratch and verified tagged
    /// caches. A covered WIP still needs its exact index/tree proof; ignored
    /// files are never WIP-covered. The caller clears caches under its
    /// journaled removal gate.
    pub(crate) async fn task_removal_candidates(
        &self,
        preparation: &WorkspacePreparation,
        scratch: &[String],
        expected_tip: Option<&str>,
        covered: Option<&WipCoverage<'_>>,
        deadline: Instant,
    ) -> Result<TaskRemovalCandidates> {
        let (_, candidates) = self
            .removal_candidates_inner(preparation, scratch, expected_tip, covered, true, deadline)
            .await?;
        Ok(candidates)
    }

    async fn removal_candidates_inner(
        &self,
        preparation: &WorkspacePreparation,
        scratch: &[String],
        expected_tip: Option<&str>,
        covered: Option<&WipCoverage<'_>>,
        tagged_caches: bool,
        deadline: Instant,
    ) -> Result<(String, TaskRemovalCandidates)> {
        let subject = self.subject(preparation, deadline).await?;
        if expected_tip.is_some_and(|tip| tip != subject.head) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved since the plan",
            ));
        }
        let root = &subject.target.root;
        if scratch.is_empty() {
            self.require_tracked_or_covered(&subject, covered, &[], deadline)
                .await?;
            if self.has_extra_files(root, deadline, false).await? {
                return Err(problem(
                    ErrorCode::NotAllowed,
                    "untracked or ignored file lies outside allowed scratch",
                ));
            }
            self.confirm_subject(preparation, &subject, deadline)
                .await?;
            return Ok((
                subject.head,
                TaskRemovalCandidates {
                    files: Vec::new(),
                    #[cfg(windows)]
                    caches: None,
                },
            ));
        }
        let mut allowed = BTreeSet::new();
        for prefix in scratch {
            if Instant::now() >= deadline {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "scratch preflight deadline elapsed",
                ));
            }
            let relative = scratch_relative(prefix)?;
            let prefix = destination_path(&path_text(&root.join(relative))?)?;
            if prefix == *root || !prefix.starts_with(root) {
                return Err(problem(
                    ErrorCode::NotAllowed,
                    "scratch prefix escapes the exact worktree",
                ));
            }
            allowed.insert(prefix);
        }

        let other = self.scratch_listing(root, UNTRACKED_ARGS, deadline).await?;
        let ignored = self.scratch_listing(root, IGNORED_ARGS, deadline).await?;
        #[cfg(windows)]
        let caches = if tagged_caches && (!other.is_empty() || !ignored.is_empty()) {
            self.verified_tagged_caches(&subject, deadline).await?
        } else {
            None
        };
        #[cfg(windows)]
        let cache_roots: Vec<_> = caches
            .iter()
            .flat_map(|c| &c.directories)
            .map(|(path, _)| path.clone())
            .collect();
        #[cfg(not(windows))]
        let cache_roots = {
            let _ = tagged_caches;
            Vec::new()
        };
        self.require_tracked_or_covered(&subject, covered, &cache_roots, deadline)
            .await?;
        if other.is_empty() && ignored.is_empty() {
            self.confirm_subject(preparation, &subject, deadline)
                .await?;
            return Ok((
                subject.head,
                TaskRemovalCandidates {
                    files: Vec::new(),
                    #[cfg(windows)]
                    caches: None,
                },
            ));
        }
        let cached = scratch_paths(self.git.cached_index_paths(root, deadline).await?)?;
        let mut tracked = BTreeSet::new();
        for relative in &cached {
            if Instant::now() >= deadline {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "scratch preflight deadline elapsed",
                ));
            }
            let path = root.join(relative);
            let metadata = match fs::symlink_metadata(&path) {
                Ok(metadata) => metadata,
                // A deletion recorded in the WIP has no live file to alias.
                Err(error) if covered.is_some() && error.kind() == std::io::ErrorKind::NotFound => {
                    continue;
                }
                Err(_) => {
                    return Err(problem(
                        ErrorCode::Unavailable,
                        "tracked scratch preflight metadata is unavailable",
                    ));
                }
            };
            if metadata.file_type().is_file() {
                // Canonical file names also prevent case aliases of clean tracked
                // files on Windows from becoming scratch deletion candidates.
                tracked.insert(destination_path(&path_text(&path)?)?);
            }
        }
        let mut candidates = BTreeSet::new();
        for relative in other.union(&ignored) {
            if Instant::now() >= deadline {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "scratch preflight deadline elapsed",
                ));
            }
            // The handle-relative cache scan checks every component and pins
            // every entry twice. Avoid canonicalizing each Cargo output and
            // all its ancestors individually within the Git deadline.
            let candidate = root.join(relative);
            if cache_roots.iter().any(|dir| candidate.starts_with(dir)) {
                continue;
            }
            let path = destination_path(&path_text(&candidate)?)?;
            if path == *root || !path.starts_with(root) {
                return Err(problem(
                    ErrorCode::NotAllowed,
                    "scratch candidate escapes the exact worktree",
                ));
            }
            let metadata = fs::symlink_metadata(&path).map_err(|_| {
                problem(
                    ErrorCode::Unavailable,
                    "scratch candidate metadata is unavailable",
                )
            })?;
            if !metadata.file_type().is_file() {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "scratch coverage includes a directory, symlink, or nonregular file",
                ));
            }
            if tracked.contains(&path) {
                continue;
            }
            if !allowed.iter().any(|prefix| path.starts_with(prefix)) {
                // Covered mode proved every worktree file against the WIP tree
                // just above (and proves it again at readback), so an untracked
                // path here is covered; ignored paths are never covered.
                if covered.is_some() && other.contains(relative) {
                    continue;
                }
                return Err(problem(
                    ErrorCode::NotAllowed,
                    "untracked or ignored file lies outside allowed scratch",
                ));
            }
            candidates.insert(path);
        }

        // Capture the exact cache entries before the final tracked and listing
        // readback. A file moved into a cache after this point is not eligible
        // for deletion even if its directory and Git metadata stay unchanged.
        #[cfg(windows)]
        let caches = match caches {
            Some(caches) => Some(Self::snapshot_task_cleanup_caches(caches, deadline).await?),
            None => None,
        };
        self.require_tracked_or_covered(&subject, covered, &cache_roots, deadline)
            .await?;
        let cached_readback = scratch_paths(self.git.cached_index_paths(root, deadline).await?)?;
        if cached != cached_readback
            || other != self.scratch_listing(root, UNTRACKED_ARGS, deadline).await?
            || ignored != self.scratch_listing(root, IGNORED_ARGS, deadline).await?
        {
            return Err(problem(
                ErrorCode::Unavailable,
                "scratch/index coverage changed during preflight",
            ));
        }
        self.confirm_subject(preparation, &subject, deadline)
            .await?;
        Ok((
            subject.head,
            TaskRemovalCandidates {
                files: candidates.into_iter().collect(),
                #[cfg(windows)]
                caches,
            },
        ))
    }

    async fn require_tracked_or_covered(
        &self,
        subject: &Subject,
        covered: Option<&WipCoverage<'_>>,
        cache_roots: &[PathBuf],
        deadline: Instant,
    ) -> Result<()> {
        match covered {
            None => self.require_tracked_clean(subject, deadline).await,
            Some(coverage) => {
                self.require_tracked_covered_by_wip(subject, coverage, Some(cache_roots), deadline)
                    .await
            }
        }
    }

    pub(crate) async fn terminal_cleanup_tip(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<String> {
        let cleanup = self
            .terminal_cleanup_subject(preparation, None, deadline)
            .await?;
        Ok(cleanup.subject.head)
    }

    /// Screen the checkout under the same reciprocal Git registration checks
    /// used by removal. The launch ref is the receipt identity, while the
    /// checkout tip may now belong to a different branch or be detached.
    async fn terminal_cleanup_subject(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: Option<&str>,
        deadline: Instant,
    ) -> Result<TerminalCleanup> {
        let subject = self.subject_inner(preparation, deadline, true).await?;
        if expected_tip.is_some_and(|tip| tip != subject.head) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved since the cleanup plan",
            ));
        }
        self.require_tracked_clean(&subject, deadline).await?;
        let mut untracked_args = UNTRACKED_ARGS.to_vec();
        untracked_args.extend(["--directory", "--no-empty-directory"]);
        let untracked = !self
            .read(&subject.target.root, &untracked_args, deadline)
            .await?
            .is_empty();
        let mut ignored_args = IGNORED_ARGS.to_vec();
        ignored_args.extend(["--directory", "--no-empty-directory"]);
        let ignored = !self
            .read(&subject.target.root, &ignored_args, deadline)
            .await?
            .is_empty();
        #[cfg(windows)]
        let caches = if untracked || ignored {
            Some(
                self.terminal_cleanup_caches(&subject, &untracked_args, deadline)
                    .await?,
            )
        } else {
            None
        };
        #[cfg(not(windows))]
        if untracked || ignored {
            return Err(terminal_untracked());
        }
        let launch_tip = self
            .branch_oid(
                &subject.source.root,
                &preparation.requested_branch,
                deadline,
            )
            .await?
            .ok_or_else(|| {
                problem(
                    ErrorCode::SourceIntegrity,
                    "recorded launch branch is missing; cannot certify its removal receipt",
                )
            })?;
        self.confirm_subject_mode(preparation, &subject, deadline, true)
            .await?;
        Ok(TerminalCleanup {
            subject,
            launch_tip,
            #[cfg(windows)]
            caches,
        })
    }

    #[cfg(windows)]
    async fn verified_tagged_caches(
        &self,
        subject: &Subject,
        deadline: Instant,
    ) -> Result<Option<TerminalCleanupCaches>> {
        use crate::platform::script_file::{
            CACHE_TAG_NAME, protected_cleanup_name, valid_cache_tag,
        };
        let root = &subject.target.root;
        let mut tags = self
            .scratch_listing(root, crate::git_monitor::WORKTREE_CACHE_TAG_ARGS, deadline)
            .await?;
        tags.extend(
            self.scratch_listing(
                root,
                crate::git_monitor::WORKTREE_IGNORED_CACHE_TAG_ARGS,
                deadline,
            )
            .await?,
        );
        let mut directories = BTreeSet::new();
        let mut identities = std::collections::BTreeMap::new();
        for tag in tags {
            let Some(relative) = tag.parent().filter(|path| !path.as_os_str().is_empty()) else {
                continue;
            };
            if relative
                .components()
                .any(|part| protected_cleanup_name(&part.as_os_str().to_string_lossy()))
            {
                continue;
            }
            let path = root.join(relative);
            if directories.iter().any(|parent| path.starts_with(parent)) {
                continue;
            }
            let directory = Directory::open_shared(&path)?;
            if directory
                .shared_file(CACHE_TAG_NAME)
                .is_ok_and(|mut file| valid_cache_tag(&mut file))
            {
                identities.insert(path.clone(), directory.identity()?);
                directories.insert(path);
            }
        }
        if directories.is_empty() {
            return Ok(None);
        }
        let git = self
            .screen_cache_directories(
                root,
                &path_text(&subject.target.common_dir)?,
                &mut directories,
                deadline,
            )
            .await?;
        let directories = identities
            .into_iter()
            .filter(|(path, _)| directories.contains(path))
            .collect();
        Ok(Some(TerminalCleanupCaches { git, directories }))
    }

    #[cfg(windows)]
    async fn snapshot_task_cleanup_caches(
        caches: TerminalCleanupCaches,
        deadline: Instant,
    ) -> Result<TaskCleanupCaches> {
        use crate::platform::script_file::CleanupTree;
        tokio::task::spawn_blocking(move || {
            let mut directories = Vec::with_capacity(caches.directories.len());
            for (directory, identity) in caches.directories {
                let (parent, path) = Directory::open(&directory)?.into_parent()?;
                let tree = CleanupTree::open_task_cache(
                    std::sync::Arc::new(parent),
                    &path,
                    deadline.into_std(),
                )?;
                if tree.identity != identity || tree.contains_daemon_lock {
                    return Err(problem(
                        ErrorCode::IdentityChanged,
                        "tagged Task cache changed during preflight",
                    ));
                }
                directories.push((directory, identity, tree.into_cache_snapshot()?));
            }
            Ok(TaskCleanupCaches {
                git: caches.git,
                directories,
            })
        })
        .await
        .map_err(|_| problem(ErrorCode::Unavailable, "Task cache scan did not settle"))?
    }

    #[cfg(windows)]
    async fn terminal_cleanup_caches(
        &self,
        subject: &Subject,
        untracked_args: &[&str],
        deadline: Instant,
    ) -> Result<TerminalCleanupCaches> {
        let caches = self
            .verified_tagged_caches(subject, deadline)
            .await?
            .ok_or_else(terminal_untracked)?;
        let root = &subject.target.root;
        let directories: BTreeSet<_> = caches
            .directories
            .iter()
            .map(|(path, _)| path.clone())
            .collect();
        let excluded: Vec<String> = directories
            .iter()
            .map(|path| {
                let relative = path.strip_prefix(root).map_err(|_| terminal_untracked())?;
                let path = git_path_argument(relative)?;
                let mut pattern = String::from("--exclude=/");
                for ch in path.chars() {
                    if matches!(ch, '\\' | '*' | '?' | '[') {
                        pattern.push('\\');
                    }
                    pattern.push(ch);
                }
                pattern.push('/');
                Ok(pattern)
            })
            .collect::<Result<_>>()?;
        let args: Vec<_> = untracked_args
            .iter()
            .copied()
            .chain(excluded.iter().map(String::as_str))
            .collect();
        if !self.read(root, &args, deadline).await?.is_empty() {
            return Err(terminal_untracked());
        }
        // Adding an exclude pattern would classify more paths as ignored.
        // Check the actual ignored files against the verified directories.
        for path in self.scratch_listing(root, IGNORED_ARGS, deadline).await? {
            let path = root.join(path);
            if !directories
                .iter()
                .any(|directory| path.starts_with(directory))
            {
                return Err(terminal_untracked());
            }
        }
        Ok(caches)
    }

    /// Each index entry must be preserved by the parent or the scanned WIP.
    /// A partially staged file can contain a third version. Keep it unless
    /// its index entry matches one of those commits. Separately prove that
    /// every worktree file matches the WIP tree except the generated card
    /// and verified untracked caches. Final removal allows neither exception.
    async fn require_tracked_covered_by_wip(
        &self,
        subject: &Subject,
        coverage: &WipCoverage<'_>,
        preflight_caches: Option<&[PathBuf]>,
        deadline: Instant,
    ) -> Result<()> {
        if !is_git_oid(coverage.commit) || !is_git_oid(coverage.parent) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "archived WIP identity is invalid",
            ));
        }
        let root = &subject.target.root;
        let mut staged = BTreeSet::new();
        for tree in [coverage.parent, coverage.commit] {
            let paths = self
                .read(
                    root,
                    &[
                        "diff",
                        "--cached",
                        "--name-only",
                        "--no-renames",
                        "--ignore-submodules=none",
                        "-z",
                        tree,
                        "--",
                    ],
                    deadline,
                )
                .await?;
            if paths.is_empty() {
                break;
            }
            for path in paths
                .split(|byte| *byte == 0)
                .filter(|path| !path.is_empty())
            {
                if !staged.insert(path.to_vec()) {
                    return Err(problem(
                        ErrorCode::Dirty,
                        "Task Workspace has staged changes outside the archived WIP",
                    ));
                }
            }
        }
        let index = WipCheckIndex::create(&subject.source.git_dir)?;
        let overrides = self.git.batch_overrides(root, deadline).await?;
        let seeded = self
            .git
            .workspace_input_with(
                root,
                &["read-tree", coverage.commit],
                &overrides,
                Some(index.path()),
                &[],
                deadline,
            )
            .await?;
        if seeded.code != 0 {
            return Err(problem(
                ErrorCode::Unavailable,
                "archived WIP tree could not be read",
            ));
        }
        let status = self
            .git
            .workspace_input_with(
                root,
                &[
                    "status",
                    "--porcelain=v1",
                    "-z",
                    "--untracked-files=all",
                    "--ignore-submodules=none",
                    "--no-ahead-behind",
                    "--no-renames",
                ],
                &overrides,
                Some(index.path()),
                &[],
                deadline,
            )
            .await?;
        if status.code != 0 {
            return Err(problem(
                ErrorCode::Unavailable,
                "WIP coverage status could not be read",
            ));
        }
        // The staged (X) column compares the WIP tree against the parent HEAD
        // by construction; only the worktree (Y) column proves coverage.
        for record in status.stdout.split(|byte| *byte == 0) {
            if record.is_empty() || record.starts_with(b"#") {
                continue;
            }
            let Some(worktree) = record.get(1).filter(|_| record.get(2) == Some(&b' ')) else {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "WIP coverage status is malformed",
                ));
            };
            if let Some(cache_roots) = preflight_caches
                && record.starts_with(b"?? ")
                && let Ok(relative) = std::str::from_utf8(&record[3..])
                && let Ok(relative) = scratch_relative(relative)
                && (is_generated_task_card(&record[3..])
                    || cache_roots
                        .iter()
                        .any(|dir| root.join(&relative).starts_with(dir)))
            {
                continue;
            }
            if *worktree != b' ' {
                return Err(problem(
                    ErrorCode::Dirty,
                    "Task Workspace differs from its archived WIP",
                ));
            }
        }
        Ok(())
    }

    /// Exclude cache directories that overlap paths in the exact index or HEAD.
    #[cfg(windows)]
    pub(crate) async fn screen_cache_directories(
        &self,
        root: &Path,
        common_dir: &str,
        directories: &mut BTreeSet<PathBuf>,
        deadline: Instant,
    ) -> Result<CacheGitCheck> {
        let checkout = DiffCheckout::open(&path_text(root)?, Some(common_dir))?;
        // Git lists a missing index as empty. Keep the stamped index in place
        // while Git lists its paths, including staged-only files.
        let (index_identity, _index_pin) = checkout.pin_cache_index()?;
        let stamp = checkout.read_stamp()?;
        let tracked = self
            .git
            .tracked_workspace_paths(root, checkout.binding(), &stamp.head, deadline)
            .await?;
        exclude_tracked_directories(root, directories, &tracked, deadline)?;
        let check = CacheGitCheck {
            checkout,
            stamp,
            index_identity,
        };
        check.confirm()?;
        Ok(check)
    }

    /// Admit only frozen scratch directories outside the tracked Git paths.
    #[cfg(windows)]
    pub(crate) async fn scratch_reclaim_scan(
        &self,
        preparation: &WorkspacePreparation,
        scratch: &[String],
        binding: &WorktreeScratchBinding,
        deadline: Instant,
    ) -> Result<ScratchReclaimScan> {
        let subject = self.subject_inner(preparation, deadline, true).await?;
        let root = &subject.target.root;
        let mut directories = BTreeSet::new();
        for name in scratch {
            let path = root.join(scratch_relative(name)?);
            match fs::symlink_metadata(&path) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => {
                    return Err(problem(
                        ErrorCode::Unavailable,
                        "scratch directory cannot be inspected",
                    ));
                }
                Ok(_) => {}
            }
            let path = canonical_root(&path_text(&path)?)?;
            let relative = path.strip_prefix(root).map_err(|_| {
                problem(
                    ErrorCode::NotAllowed,
                    "scratch directory escapes the managed worktree",
                )
            })?;
            if relative.as_os_str().is_empty()
                || relative.components().any(|part| {
                    crate::platform::script_file::protected_cleanup_name(
                        &part.as_os_str().to_string_lossy(),
                    )
                })
            {
                return Err(problem(
                    ErrorCode::NotAllowed,
                    "scratch directory overlaps a protected path",
                ));
            }
            directories.insert(path);
        }
        let git = self
            .screen_cache_directories(
                root,
                &preparation.repo_common_dir,
                &mut directories,
                deadline,
            )
            .await?;
        git.require_scratch_binding(binding)?;
        let mut selected: Vec<PathBuf> = Vec::new();
        for directory in directories {
            if !selected
                .iter()
                .any(|ancestor| directory.starts_with(ancestor))
            {
                selected.push(directory);
            }
        }
        Ok(ScratchReclaimScan {
            subject,
            git: std::sync::Arc::new(git),
            directories: selected,
        })
    }

    #[cfg(windows)]
    pub(crate) async fn confirm_scratch_reclaim(
        &self,
        preparation: &WorkspacePreparation,
        scan: &ScratchReclaimScan,
        deadline: Instant,
    ) -> Result<()> {
        self.confirm_subject_mode(preparation, &scan.subject, deadline, true)
            .await?;
        scan.git.confirm()
    }

    async fn scratch_listing(
        &self,
        root: &Path,
        args: &[&str],
        deadline: Instant,
    ) -> Result<BTreeSet<PathBuf>> {
        scratch_paths(
            self.git
                .workspace_path_listing(root, args, deadline)
                .await?,
        )
    }

    async fn require_tracked_clean(&self, subject: &Subject, deadline: Instant) -> Result<()> {
        let path = path_text(&subject.target.root)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|value| i64::try_from(value.as_millis()).ok())
            .ok_or_else(|| {
                problem(
                    ErrorCode::Unavailable,
                    "scratch observation clock is unavailable",
                )
            })?;
        let snapshot = timeout_at(deadline, self.git.probe_cleanup(&path, &subject.head, now))
            .await
            .map_err(|_| problem(ErrorCode::Unavailable, "scratch Git coverage timed out"))??;
        if !snapshot.complete
            || snapshot.head.as_deref() != Some(subject.head.as_str())
            || snapshot.branch.as_deref()
                != subject
                    .branch
                    .as_deref()
                    .and_then(|branch| branch.strip_prefix("refs/heads/"))
        {
            return Err(problem(
                ErrorCode::Unavailable,
                "scratch Git coverage is incomplete or changed identity",
            ));
        }
        if !snapshot.dirty.is_empty() {
            return Err(problem(
                ErrorCode::Dirty,
                &format!(
                    "worktree contains staged or unstaged tracked changes at {}; commit or stash them before retrying",
                    subject.target.root.display()
                ),
            ));
        }
        Ok(())
    }

    /// Only prepares ordinary, non-force removal. The manager removes explicitly
    /// allowed scratch after committing `removing`, before calling this method.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized non-force worktree removal command."
    )]
    pub(crate) async fn prepare_remove(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        deadline: Instant,
    ) -> Result<Command> {
        self.prepare_remove_inner(preparation, verified_tip, None, deadline)
            .await
    }

    /// Removal command for a checkout covered by a scanned stop-time WIP
    /// commit. Coverage replaces git's own dirt guard, so the command forces
    /// removal only after the coverage proof below succeeds.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the WIP-coverage-proven forced worktree removal command."
    )]
    pub(crate) async fn prepare_remove_covered_by_wip(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        coverage: &WipCoverage<'_>,
        deadline: Instant,
    ) -> Result<Command> {
        self.prepare_remove_inner(preparation, verified_tip, Some(coverage), deadline)
            .await
    }

    /// Recheck content under the Agent removal gate and return the exact launch
    /// branch tip for the retained receipt, independently of the checkout tip.
    pub(crate) async fn prepare_terminal_cleanup(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<TerminalCleanupCommand> {
        if preparation.phase != WorkspacePhase::Removing {
            return Err(problem(
                ErrorCode::BadState,
                "workspace remove requires its removing marker",
            ));
        }
        let cleanup = self
            .terminal_cleanup_subject(preparation, Some(expected_tip), deadline)
            .await?;
        let command = self
            .prepare_remove_command(&cleanup.subject, false, deadline)
            .await?;
        Ok(TerminalCleanupCommand {
            launch_tip: cleanup.launch_tip,
            command,
            #[cfg(windows)]
            caches: cleanup.caches,
        })
    }

    /// The caller owns the repository write reservation and has cleared any
    /// verified caches. Recheck before either the archive or removal can run.
    pub(crate) async fn confirm_reserved_terminal_cleanup(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        launch_tip: &str,
        deadline: Instant,
    ) -> Result<()> {
        let cleanup = self
            .terminal_cleanup_subject(preparation, Some(expected_tip), deadline)
            .await?;
        if cleanup.launch_tip != launch_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "launch branch moved before the removal reservation",
            ));
        }
        #[cfg(windows)]
        if cleanup.caches.is_some() {
            return Err(problem(
                ErrorCode::Dirty,
                "tagged cache contents changed before removal",
            ));
        }
        Ok(())
    }

    /// Pin every worktree-local history root, including both sides of each
    /// retained reflog entry. Ordinary refs can be pruned by external Git.
    pub(crate) async fn prepare_retirement(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<WorktreeRetirement> {
        let subject = self.subject_inner(preparation, deadline, true).await?;
        let commits = Self::retirement_commits(&subject, expected_tip)?;
        let refs: Vec<_> = commits
            .iter()
            .map(|oid| format!("{RETIREMENT_REF_PREFIX}{oid}"))
            .collect();
        let binding = GitBinding {
            git_dir: &subject.source.git_dir,
            common_dir: &subject.source.common_dir,
        };
        let invalid = || {
            problem(
                ErrorCode::ArchiveCollision,
                "worktree retirement refs are invalid",
            )
        };
        let mut verified = BTreeSet::new();
        // Read only pins this checkout needs. The common namespace can grow
        // independently of the bounded worktree HEAD reflog.
        for batch in refs.chunks(RETIREMENT_REF_BATCH) {
            let args: Vec<_> = [
                "for-each-ref",
                "--format=%(refname)%09%(objectname)%09%(symref)",
            ]
            .into_iter()
            .chain(batch.iter().map(String::as_str))
            .collect();
            let existing = self
                .git
                .workspace_command_bound(&subject.source.root, &args, binding, deadline)
                .await?;
            if existing.code != 0 {
                return Err(invalid());
            }
            for entry in std::str::from_utf8(&existing.stdout)
                .map_err(|_| invalid())?
                .lines()
            {
                let (name, value) = entry.split_once('\t').ok_or_else(invalid)?;
                let oid = name
                    .strip_prefix(RETIREMENT_REF_PREFIX)
                    .ok_or_else(invalid)?;
                let (target, symbolic) = value.split_once('\t').ok_or_else(invalid)?;
                if target != oid || !symbolic.is_empty() || !commits.contains(oid) {
                    return Err(invalid());
                }
                verified.insert(oid.to_owned());
            }
        }
        // One transaction handles retries and refuses collisions without
        // replacing any ref. A successful exit proves all pins were installed.
        let mut input = String::new();
        for oid in &commits {
            let action = if verified.contains(oid.as_str()) {
                "verify"
            } else {
                "create"
            };
            writeln!(
                input,
                "option no-deref\n{action} {RETIREMENT_REF_PREFIX}{oid} {oid}"
            )
            .expect("writing to a String is infallible");
        }
        let command = self
            .git
            .prepare_workspace_command(
                &subject.source.root,
                &["-c", "core.fsync=reference", "update-ref", "--stdin"],
                binding,
                deadline,
            )
            .await?;
        Ok(WorktreeRetirement {
            command,
            input,
            commits,
        })
    }

    pub(crate) async fn confirm_retired_history(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        commits: &BTreeSet<String>,
        deadline: Instant,
    ) -> Result<()> {
        let subject = self.subject_inner(preparation, deadline, true).await?;
        if Self::retirement_commits(&subject, expected_tip)? != *commits {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree HEAD reflog changed during retirement",
            ));
        }
        Ok(())
    }

    fn retirement_commits(subject: &Subject, expected_tip: &str) -> Result<BTreeSet<String>> {
        if subject.head != expected_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved during retirement",
            ));
        }
        let mut commits = cleanup_head_reflog(&subject.target)?;
        commits.insert(subject.head.clone());
        Ok(commits)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized worktree removal command for both modes."
    )]
    async fn prepare_remove_inner(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        covered: Option<&WipCoverage<'_>>,
        deadline: Instant,
    ) -> Result<Command> {
        if preparation.phase != WorkspacePhase::Removing {
            return Err(problem(
                ErrorCode::BadState,
                "workspace remove requires its removing marker",
            ));
        }
        self.prepare_remove_checked(preparation, verified_tip, covered, deadline)
            .await
    }

    pub(crate) async fn require_stopped_worktree_retirement<Fut>(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
        prove: impl FnOnce(GitProbe, PathBuf, Option<String>) -> Fut,
    ) -> Result<()>
    where
        Fut: std::future::Future<Output = Result<()>>,
    {
        let cleanup = self
            .terminal_cleanup_subject(preparation, Some(expected_tip), deadline)
            .await?;
        let subject = &cleanup.subject;
        let private_refs = self
            .read(
                &subject.target.root,
                &[
                    "for-each-ref",
                    "--count=1",
                    "--format=%(refname)",
                    "refs/worktree/",
                    "refs/bisect/",
                    "refs/rewritten/",
                ],
                deadline,
            )
            .await?;
        if !private_refs.is_empty() {
            return Err(problem(
                ErrorCode::Busy,
                "the checkout contains worktree-private Git refs",
            ));
        }
        prove(
            self.git.clone(),
            subject.source.common_dir.clone(),
            subject.branch.clone(),
        )
        .await?;
        self.confirm_subject_mode(preparation, subject, deadline, true)
            .await
    }

    pub(crate) async fn require_early_reclaim_merge<Fut>(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
        prove: impl FnOnce(GitProbe, PathBuf) -> Fut,
    ) -> Result<()>
    where
        Fut: std::future::Future<Output = Result<()>>,
    {
        let subject = self.subject_inner(preparation, deadline, true).await?;
        if subject.head != expected_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved before remote merge proof",
            ));
        }
        prove(self.git.clone(), subject.source.common_dir.clone()).await?;
        self.confirm_subject_mode(preparation, &subject, deadline, true)
            .await
    }

    pub(crate) async fn early_reclaim_archive_matches(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<bool> {
        let source = self.source(preparation, deadline).await?;
        let archive_ref = format!("refs/eliot/archive/{}", preparation.requested_branch);
        let output = self
            .git
            .workspace_command_bound(
                &source.root,
                &[
                    "for-each-ref",
                    "--format=%(refname)%00%(objectname)%00%(symref)",
                    &archive_ref,
                ],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                deadline,
            )
            .await?;
        if output.code != 0 {
            return Err(problem(
                ErrorCode::BranchReadFailed,
                "worktree archive ref is unreadable",
            ));
        }
        for line in output.stdout.split(|byte| *byte == b'\n') {
            let mut fields = line
                .strip_suffix(b"\r")
                .unwrap_or(line)
                .split(|byte| *byte == 0);
            if fields.next() == Some(archive_ref.as_bytes()) {
                if fields.next() == Some(expected_tip.as_bytes()) && fields.next() == Some(b"") {
                    return Ok(true);
                }
                return Err(problem(
                    ErrorCode::ArchiveCollision,
                    "worktree archive ref already identifies different work",
                ));
            }
        }
        Ok(false)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "Workspace Git prepares the fenced archive ref write."
    )]
    pub(crate) async fn prepare_early_reclaim_archive(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<Command> {
        let source = self.source(preparation, deadline).await?;
        let archive_ref = format!("refs/eliot/archive/{}", preparation.requested_branch);
        self.git
            .prepare_workspace_command(
                &source.root,
                &[
                    "update-ref",
                    "--no-deref",
                    &archive_ref,
                    expected_tip,
                    &"0".repeat(expected_tip.len()),
                ],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                deadline,
            )
            .await
    }

    /// Prove against an independent branch ref in the frozen source, without
    /// fetching or changing any refs. Recheck both object IDs after ancestry.
    pub(crate) async fn require_automatic_removal_merge(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: &str,
        deadline: Instant,
    ) -> Result<()> {
        let source = self.source(preparation, deadline).await?;
        let candidate = branch_ref(&preparation.requested_branch);
        let unproven = || {
            problem(
                ErrorCode::MergeProofUnavailable,
                "local merge proof is unavailable",
            )
        };
        if !is_git_oid(expected_tip)
            || source
                .common_dir
                .join("info/grafts")
                .try_exists()
                .map_err(|_| unproven())?
        {
            return Err(unproven());
        }

        let base_name = if let Some(base) = preparation
            .base_ref
            .as_deref()
            .filter(|base| *base != "HEAD" && !is_git_oid(base))
        {
            self.read_line(
                &source.root,
                &[
                    "rev-parse",
                    "--symbolic-full-name",
                    "--verify",
                    "--end-of-options",
                    base,
                ],
                deadline,
            )
            .await
        } else {
            self.read_line(&source.root, &["symbolic-ref", "--quiet", "HEAD"], deadline)
                .await
        }
        .map_err(|_| unproven())?;
        if base_name == candidate
            || !["refs/heads/", "refs/remotes/"]
                .iter()
                .any(|prefix| base_name.starts_with(prefix))
        {
            return Err(unproven());
        }
        let read_oid = async |reference: &str| {
            self.read_line(
                &source.root,
                &["rev-parse", "--verify", "--end-of-options", reference],
                deadline,
            )
            .await
        };
        let base = read_oid(&base_name).await?;
        if !is_git_oid(&base) {
            return Err(unproven());
        }
        let result = self
            .git
            .workspace_command(
                &source.root,
                &["merge-base", "--is-ancestor", expected_tip, &base],
                deadline,
            )
            .await?;
        if read_oid(&candidate).await? != expected_tip || read_oid(&base_name).await? != base {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree or base ref moved during merge proof",
            ));
        }
        match result.code {
            0 => Ok(()),
            1 => Err(problem(
                ErrorCode::Unmerged,
                "managed branch has commits outside its local base",
            )),
            _ => Err(unproven()),
        }
    }

    /// A hand-deleted directory has no contents left to guard. Only a unique,
    /// unlocked, prunable registration of the frozen path and branch may be
    /// passed to Git's non-force removal. Never prune unrelated worktrees.
    pub(crate) async fn prepare_missing_remove(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: Option<&str>,
        deadline: Instant,
    ) -> Result<Option<MissingWorktreeRemoval>> {
        let path = Path::new(&preparation.worktree_path);
        let Some(parent) = observe_worktree_absence(path)? else {
            return Ok(None);
        };
        let target = destination_path(&preparation.worktree_path)?;
        if !git_path_matches(path, &target) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "missing worktree path changed during observation",
            ));
        }
        let (source, missing_source_parent) = self.removal_source(preparation, deadline).await?;
        separate_target(&source, &target)?;
        let branch_tip = self
            .branch_oid(&source.root, &preparation.requested_branch, deadline)
            .await?;
        if expected_tip.is_some_and(|tip| branch_tip.as_deref() != Some(tip)) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "missing worktree branch tip moved since the plan",
            ));
        }
        confirm_worktree_absence_after_grace(path, &parent, deadline).await?;
        let entries = self.entries(&source.root, deadline).await?;
        let mut matches = entries
            .iter()
            .filter(|entry| git_path_matches(&entry.path, &target));
        let Some(entry) = matches.next() else {
            confirm_missing_source(preparation, missing_source_parent.as_ref())?;
            confirm_worktree_absence(path, &parent)?;
            return Ok(Some(MissingWorktreeRemoval {
                parent,
                branch_tip,
                command: None,
            }));
        };
        if entry.locked {
            return Err(problem(
                ErrorCode::WorktreeLocked,
                "missing worktree still has a locked Git registration",
            ));
        }
        let branch = branch_ref(&preparation.requested_branch);
        if matches.next().is_some()
            || !entry.prunable
            || entry.branch.as_deref() != Some(branch.as_str())
            || entry.head.is_none()
        {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "missing worktree's Git registration does not match its managed path and branch",
            ));
        }
        if branch_tip != entry.head {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "missing worktree registration and retained branch tip disagree",
            ));
        }
        let target_arg = git_path_argument(&entry.path)?;
        let command = self
            .git
            .prepare_workspace_command_with_config_roots(
                &source.root,
                &["worktree", "remove", "--", &target_arg],
                GitBinding {
                    git_dir: &source.git_dir,
                    common_dir: &source.common_dir,
                },
                &[],
                deadline,
            )
            .await?;
        confirm_worktree_absence(path, &parent)?;
        confirm_missing_source(preparation, missing_source_parent.as_ref())?;
        Ok(Some(MissingWorktreeRemoval {
            parent,
            branch_tip,
            command: Some(command),
        }))
    }

    /// Non-force worktree removal command for an offline private stand whose
    /// daemon lock is held exclusively by cleanup.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized non-force worktree removal command for stand cleanup."
    )]
    pub(crate) async fn prepare_stand_worktree_remove(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        deadline: Instant,
    ) -> Result<Command> {
        self.prepare_remove_checked(preparation, verified_tip, None, deadline)
            .await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This prepares the authorized non-force worktree removal command."
    )]
    async fn prepare_remove_checked(
        &self,
        preparation: &WorkspacePreparation,
        verified_tip: &str,
        covered: Option<&WipCoverage<'_>>,
        deadline: Instant,
    ) -> Result<Command> {
        let subject = self.subject(preparation, deadline).await?;
        if subject.head != verified_tip {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved before removal",
            ));
        }
        match covered {
            None => self.require_clean(&subject, deadline).await?,
            Some(coverage) => {
                self.require_tracked_covered_by_wip(&subject, coverage, None, deadline)
                    .await?;
                self.require_no_ignored_files(&subject.target.root, deadline)
                    .await?;
            }
        }
        self.confirm_subject(preparation, &subject, deadline)
            .await?;
        self.prepare_remove_command(&subject, covered.is_some(), deadline)
            .await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This builds a Git worktree removal command after exact checkout verification."
    )]
    async fn prepare_remove_command(
        &self,
        subject: &Subject,
        force: bool,
        deadline: Instant,
    ) -> Result<Command> {
        let target = git_path_argument(&subject.target.root)?;
        let mut argv = vec!["worktree", "remove"];
        if force {
            argv.push("--force");
        }
        argv.extend(["--", &target]);
        self.git
            .prepare_workspace_command_with_config_roots(
                &subject.source.root,
                &argv,
                GitBinding {
                    git_dir: &subject.source.git_dir,
                    common_dir: &subject.source.common_dir,
                },
                &[&subject.target.root],
                deadline,
            )
            .await
    }

    /// Ignored files are never covered: capture cannot see them, so no
    /// archive proves them.
    async fn require_no_ignored_files(&self, root: &Path, deadline: Instant) -> Result<()> {
        let mut args = IGNORED_ARGS.to_vec();
        args.extend(["--directory", "--no-empty-directory"]);
        let output = self.git.workspace_command(root, &args, deadline).await?;
        if output.code != 0 {
            return Err(problem(ErrorCode::Unavailable, "Git path listing failed"));
        }
        if !output.stdout.is_empty() {
            return Err(problem(
                ErrorCode::Dirty,
                "workspace contains ignored files after scratch cleanup",
            ));
        }
        Ok(())
    }

    /// Call only after confirmed mutator quiescence. Present/partial/conflicting
    /// state remains Unknown; an exit status alone is never a removal proof.
    pub(crate) async fn inspect_removal(
        &self,
        preparation: &WorkspacePreparation,
        branch: RemovalBranch<'_>,
    ) -> WorkspaceRemovalOutcome {
        match self.inspect_removed(preparation, branch).await {
            Ok(outcome) => outcome,
            Err(error) => WorkspaceRemovalOutcome::Unknown {
                code: error.code.as_str().to_owned(),
                message: *error.message,
            },
        }
    }

    /// Owner readback of a legacy removal that never dispatched Git.
    pub(crate) async fn verify_absent_removal(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<WorkspaceRemovalOutcome> {
        let path = Path::new(&preparation.worktree_path);
        let Some(parent) = observe_worktree_absence(path)? else {
            return Err(problem(
                ErrorCode::BadState,
                "the managed worktree directory exists",
            ));
        };
        confirm_worktree_absence_after_grace(
            path,
            &parent,
            Instant::now() + READ_TIME + ABSENCE_GRACE,
        )
        .await?;
        let outcome = self
            .inspect_removed(preparation, RemovalBranch::Absent)
            .await?;
        confirm_worktree_absence(path, &parent)?;
        Ok(outcome)
    }

    /// Read back the exact outcome of a removal for which the ledger proves
    /// no Git write was dispatched. A stale registration supplies no proof.
    pub(crate) async fn reconcile_unwritten_removal(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: Option<&str>,
    ) -> Result<Option<eliot_store::RemovalEvidence>> {
        let deadline = Instant::now() + READ_TIME + ABSENCE_GRACE;
        let path = Path::new(&preparation.worktree_path);
        if let Some(parent) = observe_worktree_absence(path)? {
            confirm_worktree_absence_after_grace(path, &parent, deadline).await?;
            let outcome = self
                .inspect_removed(preparation, RemovalBranch::Observed(expected_tip))
                .await?;
            confirm_worktree_absence(path, &parent)?;
            return Ok(Some(eliot_store::RemovalEvidence::Absent(outcome)));
        }
        let repository = self
            .repository(&preparation.worktree_path, deadline)
            .await?;
        verify_source_common_dir(&repository, preparation)?;
        let entries = self.entries(&repository.root, deadline).await?;
        let mut matches = entries
            .iter()
            .filter(|entry| git_path_matches(&entry.path, path));
        let branch = branch_ref(&preparation.requested_branch);
        let intact = matches.next().is_some_and(|entry| {
            !entry.incomplete
                && !entry.prunable
                && entry.head.is_some()
                && entry.branch.as_deref() == Some(branch.as_str())
        }) && matches.next().is_none();
        Ok(intact.then_some(eliot_store::RemovalEvidence::Present))
    }

    async fn inspect_removed(
        &self,
        preparation: &WorkspacePreparation,
        branch: RemovalBranch<'_>,
    ) -> Result<WorkspaceRemovalOutcome> {
        let deadline = Instant::now() + READ_TIME;
        let (source, missing_source_parent) = self.removal_source(preparation, deadline).await?;
        let target = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target)?;
        let Some(parent) = observe_worktree_absence(&target)? else {
            return Err(problem(
                ErrorCode::Unknown,
                "worktree path still exists after removal",
            ));
        };
        if self
            .entries(&source.root, deadline)
            .await?
            .iter()
            .any(|entry| git_path_matches(&entry.path, &target))
        {
            return Err(problem(
                ErrorCode::Unknown,
                "workspace removal is incomplete; no repair or replay was attempted",
            ));
        }
        let branch_tip = self
            .branch_oid(&source.root, &preparation.requested_branch, deadline)
            .await?;
        let branch_matches = match branch {
            RemovalBranch::Retained => branch_tip.is_some(),
            RemovalBranch::At(tip) => branch_tip.as_deref() == Some(tip),
            RemovalBranch::Absent => branch_tip.is_none(),
            RemovalBranch::Observed(expected) => branch_tip
                .as_deref()
                .is_none_or(|tip| expected.is_none_or(|expected| expected == tip)),
        };
        if !branch_matches {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "removed workspace branch does not match its expected state",
            ));
        }
        confirm_worktree_absence(&target, &parent)?;
        confirm_missing_source(preparation, missing_source_parent.as_ref())?;
        Ok(WorkspaceRemovalOutcome::Removed {
            repo_common_dir: path_text(&source.common_dir)?,
            worktree_path: path_text(&target)?,
            branch: preparation.requested_branch.clone(),
            branch_retained: branch_tip.is_some(),
            directory_absent_before_remove: matches!(
                branch,
                RemovalBranch::Absent | RemovalBranch::Observed(_)
            ),
            branch_absent_before_remove: branch_tip.is_none()
                && matches!(branch, RemovalBranch::Absent | RemovalBranch::Observed(_)),
        })
    }

    /// Removal readback may outlive the source checkout that originally
    /// supplied the repository identity. If that exact path is now absent,
    /// use the surviving common directory's main checkout and verify that Git
    /// still reports the frozen common-directory identity. Keep the pinned
    /// source parent so callers can confirm the path stayed absent throughout
    /// their registry and branch reads.
    async fn removal_source(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<(Repository, Option<Directory>)> {
        if !is_git_oid(&preparation.base_oid) {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace preparation omitted its exact frozen base",
            ));
        }
        match self.source(preparation, deadline).await {
            Ok(source) => Ok((source, None)),
            Err(original_error) => {
                let source_path = Path::new(&preparation.repo_path);
                let Some(parent) = observe_worktree_absence(source_path)? else {
                    return Err(original_error);
                };
                let common_dir = canonical_root(&preparation.repo_common_dir)?;
                let common_root = common_dir.parent().ok_or_else(|| {
                    problem(
                        ErrorCode::SourceIntegrity,
                        "frozen repository common directory has no checkout parent",
                    )
                })?;
                let source = self.repository(&path_text(common_root)?, deadline).await?;
                verify_source_common_dir(&source, preparation)?;
                confirm_worktree_absence(source_path, &parent)?;
                Ok((source, Some(parent)))
            }
        }
    }

    async fn source(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<Repository> {
        if !is_git_oid(&preparation.base_oid) {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace preparation omitted its exact frozen base",
            ));
        }
        let source = self.repository(&preparation.repo_path, deadline).await?;
        verify_source_common_dir(&source, preparation)?;
        Ok(source)
    }

    /// Observe one canonical layout of an exact checkout, without mutating it.
    pub(crate) async fn repository(&self, path: &str, deadline: Instant) -> Result<Repository> {
        self.workspace_repository(path, true, deadline).await
    }

    async fn workspace_repository(
        &self,
        path: &str,
        require_root: bool,
        deadline: Instant,
    ) -> Result<Repository> {
        let workspace = canonical_root(path)?;
        // Use one metadata-only rev-parse for toplevel, git dir and common dir.
        let bytes = self
            .read(
                &workspace,
                &[
                    "rev-parse",
                    "--path-format=absolute",
                    "--show-toplevel",
                    "--absolute-git-dir",
                    "--git-common-dir",
                ],
                deadline,
            )
            .await?;
        let (actual_root, git_dir, common_dir) = identity_lines(&bytes)?;
        let root = canonical_root(&actual_root)?;
        let root_text = path_text(&root)?;
        let workspace_text = path_text(&workspace)?;
        let root_key = workspace_path_key(&root_text);
        let workspace_key = workspace_path_key(&workspace_text);
        if (require_root && workspace_key != root_key)
            || !Path::new(workspace_key.as_ref()).starts_with(Path::new(root_key.as_ref()))
        {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace path is not the exact repository root",
            ));
        }
        Ok(Repository {
            root,
            git_dir: canonical_root(&git_dir)?,
            common_dir: canonical_root(&common_dir)?,
        })
    }

    async fn subject(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<Subject> {
        self.subject_inner(preparation, deadline, false).await
    }

    async fn subject_inner(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
        allow_branch_drift: bool,
    ) -> Result<Subject> {
        let (source, target_path) = self.checkout_paths(preparation, deadline).await?;
        let entries = self.entries(&source.root, deadline).await?;
        let mut matches = entries.iter().filter(|entry| entry.path == target_path);
        let entry = matches.next().ok_or_else(|| {
            problem(
                ErrorCode::Unknown,
                "workspace registration is absent or partial",
            )
        })?;
        if matches.next().is_some() || entry.incomplete || (entry.detached && !allow_branch_drift) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace registration is duplicate, locked, prunable, or incomplete",
            ));
        }
        let subject = self
            .linked_checkout(
                preparation,
                source,
                &target_path,
                deadline,
                allow_branch_drift,
            )
            .await?;
        if entry.head.as_deref() != Some(subject.head.as_str()) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace HEAD or registration head disagree",
            ));
        }
        if entry.branch != subject.branch || entry.detached != subject.branch.is_none() {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                &format!(
                    "registered branch '{}' differs from observed HEAD branch '{}'",
                    entry.branch.as_deref().unwrap_or("<detached>"),
                    subject.branch.as_deref().unwrap_or("<detached>")
                ),
            ));
        }
        Ok(subject)
    }

    async fn checkout_paths(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<(Repository, PathBuf)> {
        let source = self.source(preparation, deadline).await?;
        let target_path = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target_path)?;
        Ok((source, target_path))
    }

    async fn linked_checkout(
        &self,
        preparation: &WorkspacePreparation,
        source: Repository,
        target_path: &Path,
        deadline: Instant,
        allow_branch_drift: bool,
    ) -> Result<Subject> {
        let target = self.repository(&path_text(target_path)?, deadline).await?;
        let registry_root = canonical_root(&path_text(&source.common_dir.join("worktrees"))?)?;
        if target.common_dir != source.common_dir
            || target.git_dir.parent() != Some(registry_root.as_path())
        {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace is not linked to the frozen source repository",
            ));
        }
        let back_pointer = metadata_line(&target.git_dir.join("gitdir"))?;
        if destination_path(&back_pointer)? != target.root.join(".git") {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace Git registration is not reciprocal",
            ));
        }
        let symbolic = self
            .git
            .workspace_command(&target.root, &["symbolic-ref", "--quiet", "HEAD"], deadline)
            .await?;
        let branch = match symbolic.code {
            0 => Some(line(&symbolic.stdout)?),
            1 if allow_branch_drift && symbolic.stdout.is_empty() => None,
            _ => {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "workspace HEAD branch cannot be read",
                ));
            }
        };
        let head = self
            .read_line(
                &target.root,
                &["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"],
                deadline,
            )
            .await?;
        if !is_git_oid(&head) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace HEAD is malformed",
            ));
        }
        let full_ref = branch_ref(&preparation.requested_branch);
        if !allow_branch_drift && branch.as_deref() != Some(full_ref.as_str()) {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                &format!(
                    "workspace branch differs: original '{}' and observed '{}' at {}; preserve the current work and switch back to '{}' before retrying",
                    preparation.requested_branch,
                    branch
                        .as_deref()
                        .and_then(|branch| branch.strip_prefix("refs/heads/"))
                        .unwrap_or("<detached>"),
                    target.root.display(),
                    preparation.requested_branch,
                ),
            ));
        }
        Ok(Subject {
            source,
            target,
            branch,
            head,
        })
    }

    async fn require_clean(&self, subject: &Subject, deadline: Instant) -> Result<()> {
        self.require_workspace_clean(subject, deadline, false).await
    }

    async fn require_workspace_clean(
        &self,
        subject: &Subject,
        deadline: Instant,
        resume: bool,
    ) -> Result<()> {
        self.require_tracked_clean(subject, deadline).await?;
        if self
            .has_extra_files(&subject.target.root, deadline, resume)
            .await?
        {
            return Err(problem(
                ErrorCode::Dirty,
                "workspace contains untracked or ignored files after scratch cleanup",
            ));
        }
        Ok(())
    }

    async fn has_extra_files(&self, root: &Path, deadline: Instant, resume: bool) -> Result<bool> {
        for args in [UNTRACKED_ARGS, IGNORED_ARGS] {
            // Only presence matters. An ignored build directory does not need
            // a path record for every file to keep the checkout.
            let mut args = args.to_vec();
            args.extend(["--directory", "--no-empty-directory"]);
            let output = self.git.workspace_command(root, &args, deadline).await?;
            if output.code != 0 {
                return Err(problem(ErrorCode::Unavailable, "Git path listing failed"));
            }
            if output.stdout.split(|byte| *byte == 0).any(|path| {
                !path.is_empty() && !(resume && args.contains(&"--ignored") && path == b"target/")
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn confirm_subject(
        &self,
        preparation: &WorkspacePreparation,
        before: &Subject,
        deadline: Instant,
    ) -> Result<()> {
        self.confirm_subject_mode(preparation, before, deadline, false)
            .await
    }

    async fn confirm_subject_mode(
        &self,
        preparation: &WorkspacePreparation,
        before: &Subject,
        deadline: Instant,
        allow_branch_drift: bool,
    ) -> Result<()> {
        let after = self
            .subject_inner(preparation, deadline, allow_branch_drift)
            .await?;
        if before.source.root != after.source.root
            || before.source.git_dir != after.source.git_dir
            || before.source.common_dir != after.source.common_dir
            || before.target.git_dir != after.target.git_dir
            || before.target.root != after.target.root
            || before.branch != after.branch
            || before.head != after.head
        {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "workspace identity changed during readback",
            ));
        }
        Ok(())
    }

    async fn validate_branch(&self, root: &Path, branch: &str, deadline: Instant) -> Result<()> {
        if branch.is_empty() || branch == "HEAD" || branch.starts_with('-') || branch.contains('\0')
        {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace branch is empty, reserved, or malformed",
            ));
        }
        let full_ref = branch_ref(branch);
        let output = self
            .git
            .workspace_command(root, &["check-ref-format", &full_ref], deadline)
            .await?;
        if output.code != 0 {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace branch is not a valid local branch name",
            ));
        }
        Ok(())
    }

    async fn branch_oid(
        &self,
        root: &Path,
        branch: &str,
        deadline: Instant,
    ) -> Result<Option<String>> {
        let full_ref = branch_ref(branch);
        let output = self
            .git
            .workspace_command(
                root,
                &["show-ref", "--verify", "--quiet", &full_ref],
                deadline,
            )
            .await?;
        match output.code {
            1 => Ok(None),
            0 => {
                let oid = self
                    .read_line(
                        root,
                        &["show-ref", "--verify", "--hash", &full_ref],
                        deadline,
                    )
                    .await?;
                if !is_git_oid(&oid) {
                    return Err(problem(
                        ErrorCode::SourceIntegrity,
                        "workspace branch object id is malformed",
                    ));
                }
                Ok(Some(oid))
            }
            _ => Err(problem(
                ErrorCode::Unavailable,
                "workspace branch presence cannot be read",
            )),
        }
    }

    async fn entries(&self, root: &Path, deadline: Instant) -> Result<Vec<WorktreeEntry>> {
        let bytes = self
            .read(root, &["worktree", "list", "--porcelain", "-z"], deadline)
            .await?;
        Self::parse_worktree_entries(&bytes)
    }

    fn parse_worktree_entries(bytes: &[u8]) -> Result<Vec<WorktreeEntry>> {
        let text = std::str::from_utf8(bytes)
            .map_err(|_| problem(ErrorCode::Unavailable, "worktree registry is not UTF-8"))?;
        if !text.ends_with("\0\0") {
            return Err(problem(
                ErrorCode::SourceIntegrity,
                "worktree registry is truncated",
            ));
        }
        let mut entries = Vec::new();
        for record in text.split("\0\0").filter(|record| !record.is_empty()) {
            let mut fields = record.split('\0');
            let path = fields
                .next()
                .and_then(|field| field.strip_prefix("worktree "))
                .ok_or_else(|| {
                    problem(
                        ErrorCode::SourceIntegrity,
                        "worktree registry omitted its path",
                    )
                })?;
            let mut entry = WorktreeEntry {
                path: destination_path(path)?,
                branch: None,
                head: None,
                detached: false,
                incomplete: false,
                prunable: false,
                locked: false,
            };
            for field in fields {
                if let Some(branch) = field.strip_prefix("branch ") {
                    if entry.branch.replace(branch.to_owned()).is_some() {
                        return Err(problem(
                            ErrorCode::SourceIntegrity,
                            "worktree registry repeats its branch",
                        ));
                    }
                } else if let Some(head) = field.strip_prefix("HEAD ") {
                    if !is_git_oid(head) || entry.head.replace(head.to_owned()).is_some() {
                        return Err(problem(
                            ErrorCode::SourceIntegrity,
                            "worktree registry HEAD is malformed",
                        ));
                    }
                } else if field == "detached" {
                    if std::mem::replace(&mut entry.detached, true) {
                        return Err(problem(
                            ErrorCode::SourceIntegrity,
                            "worktree registry repeats detached HEAD",
                        ));
                    }
                } else if matches!(field, "bare" | "locked" | "prunable")
                    || field.starts_with("locked ")
                    || field.starts_with("prunable ")
                {
                    entry.incomplete = true;
                    entry.locked |= field == "locked" || field.starts_with("locked ");
                    entry.prunable |= field == "prunable" || field.starts_with("prunable ");
                }
            }
            entries.push(entry);
        }
        Ok(entries)
    }

    async fn read(&self, root: &Path, args: &[&str], deadline: Instant) -> Result<Vec<u8>> {
        let output = self.git.workspace_command(root, args, deadline).await?;
        if output.code != 0 {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("Git {} exited with code {}", args[0], output.code),
            ));
        }
        Ok(output.stdout)
    }

    async fn read_line(&self, root: &Path, args: &[&str], deadline: Instant) -> Result<String> {
        let bytes = self.read(root, args, deadline).await?;
        line(&bytes)
    }
}

fn unknown_workspace_readback(error: Error) -> WorkspaceCreationOutcome {
    let origin = error.origin_or_unknown();
    WorkspaceCreationOutcome::Unknown {
        code: error.code.as_str().to_owned(),
        message: *error.message,
        failure_where: Some(
            error
                .failure_where
                .map(String::from)
                .unwrap_or_else(|| "store.dispatch.workspace_gate".to_owned()),
        ),
        origin: Some(origin),
        origin_evidence: error.origin_evidence.map(String::from),
    }
}

fn branch_ref(branch: &str) -> String {
    format!("refs/heads/{branch}")
}

fn creation_committer(preparation: &WorkspacePreparation) -> String {
    format!("Eliot workspace {}", preparation.start_command_id)
}

#[cfg(windows)]
fn exclude_tracked_directories<'a>(
    root: &Path,
    directories: &mut BTreeSet<PathBuf>,
    tracked: impl IntoIterator<Item = &'a String>,
    deadline: Instant,
) -> Result<()> {
    for tracked in tracked {
        if directories.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            return Err(problem(
                ErrorCode::Unavailable,
                "scratch preflight deadline elapsed",
            ));
        }
        let path = root.join(scratch_relative(tracked)?);
        let key = workspace_path_key(&path_text(&path)?).into_owned();
        // Resolve Windows aliases when the tracked path exists.
        let resolved = fs::canonicalize(&path)
            .ok()
            .and_then(|path| path_text(&path).ok())
            .map(|path| workspace_path_key(&path).into_owned());
        directories.retain(|directory| {
            let directory = directory.to_string_lossy();
            let directory = workspace_path_key(&directory);
            let directory = Path::new(directory.as_ref());
            [Some(key.as_str()), resolved.as_deref()]
                .into_iter()
                .flatten()
                .all(|tracked| {
                    let tracked = Path::new(tracked);
                    !tracked.starts_with(directory) && !directory.starts_with(tracked)
                })
        });
    }
    Ok(())
}

fn scratch_relative(path: &str) -> Result<PathBuf> {
    let path = Path::new(path);
    if path.as_os_str().is_empty()
        || path.is_absolute()
        || !path
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(problem(
            ErrorCode::Invalid,
            "scratch path must be a nonempty relative component path without traversal",
        ));
    }
    Ok(path.to_path_buf())
}

fn scratch_paths(paths: BTreeSet<String>) -> Result<BTreeSet<PathBuf>> {
    paths
        .into_iter()
        .map(|path| {
            scratch_relative(&path).map_err(|_| {
                problem(
                    ErrorCode::Unavailable,
                    "scratch Git listing contains an invalid relative path",
                )
            })
        })
        .collect()
}

fn require_absent(path: &Path) -> Result<()> {
    if absent(path)? {
        Ok(())
    } else {
        Err(problem(
            ErrorCode::AlreadyExists,
            "workspace target must not already exist",
        ))
    }
}

fn absent(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(_) => Err(problem(
            ErrorCode::Unavailable,
            "workspace path presence cannot be read",
        )),
    }
}

/// Observe a missing leaf from a readable parent. Windows keeps that parent
/// and its ancestors pinned while the caller retains the returned guard.
async fn confirm_worktree_absence_after_grace(
    path: &Path,
    parent: &Directory,
    deadline: Instant,
) -> Result<()> {
    wait_for_absence_grace(deadline).await?;
    confirm_worktree_absence(path, parent)
}

pub(crate) async fn wait_for_absence_grace(deadline: Instant) -> Result<()> {
    timeout_at(deadline, sleep_until(Instant::now() + ABSENCE_GRACE))
        .await
        .map_err(|_| {
            problem(
                ErrorCode::Unavailable,
                "directory absence observation deadline elapsed",
            )
        })
}

pub(crate) fn observe_worktree_absence(path: &Path) -> Result<Option<Directory>> {
    if !absent(path)? {
        return Ok(None);
    }
    let parent = path
        .parent()
        .ok_or_else(|| problem(ErrorCode::Invalid, "worktree has no parent directory"))?;
    let unreadable = |_| {
        problem(
            ErrorCode::Unavailable,
            "worktree parent directory is unavailable or unreadable",
        )
    };
    let guard = Directory::open(parent).map_err(unreadable)?;
    let list_error = |_| {
        problem(
            ErrorCode::Unavailable,
            "worktree parent directory cannot be listed",
        )
    };
    for entry in fs::read_dir(parent).map_err(list_error)? {
        if git_path_matches(&entry.map_err(list_error)?.path(), path) {
            return Ok(None);
        }
    }
    Ok(absent(path)?.then_some(guard))
}

#[cfg(windows)]
pub(crate) fn worktree_directory_identity(preparation: &WorkspacePreparation) -> Result<String> {
    let directory = Directory::open(Path::new(&preparation.worktree_path))?;
    directory.creation_identity()
}

pub(crate) fn confirm_worktree_absence(path: &Path, previous: &Directory) -> Result<()> {
    let Some(current) = observe_worktree_absence(path)? else {
        return Err(problem(
            ErrorCode::WorktreePresent,
            "worktree reappeared during absence verification",
        ));
    };
    if current.identity()? != previous.identity()? {
        return Err(problem(
            ErrorCode::IdentityChanged,
            "worktree parent changed during absence verification",
        ));
    }
    Ok(())
}

fn confirm_missing_source(
    preparation: &WorkspacePreparation,
    parent: Option<&Directory>,
) -> Result<()> {
    if let Some(parent) = parent {
        confirm_worktree_absence(Path::new(&preparation.repo_path), parent)?;
    }
    Ok(())
}

fn separate_target(source: &Repository, target: &Path) -> Result<()> {
    if target == source.root
        || source.root.starts_with(target)
        || target.starts_with(&source.common_dir)
        || source.common_dir.starts_with(target)
    {
        return Err(problem(
            ErrorCode::Invalid,
            "workspace target overlaps protected repository identity",
        ));
    }
    Ok(())
}

/// Windows paths (including the trailing NUL) stay under 260 characters;
/// the complete destination is budgeted before admission so generated
/// names are always launchable.
const MAX_DESTINATION_LEN: usize = 260;

fn destination_path(path: &str) -> Result<PathBuf> {
    let path = Path::new(path);
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
    {
        return Err(problem(
            ErrorCode::Invalid,
            "workspace path must be absolute without parent traversal",
        ));
    }
    if path
        .to_str()
        .is_none_or(|text| text.len() >= MAX_DESTINATION_LEN)
    {
        return Err(problem(
            ErrorCode::Invalid,
            "workspace path exceeds the Windows length limit",
        ));
    }
    #[cfg(windows)]
    for part in path.components() {
        if let Component::Prefix(prefix) = part
            && matches!(
                prefix.kind(),
                std::path::Prefix::DeviceNS(_) | std::path::Prefix::Verbatim(_)
            )
        {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace path uses a device namespace",
            ));
        }
        if let Component::Normal(name) = part {
            let name = name
                .to_str()
                .ok_or_else(|| problem(ErrorCode::Invalid, "workspace path is not UTF-8"))?;
            let stem = name.split('.').next().unwrap_or("").to_ascii_uppercase();
            if name.contains(':')
                || matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
                || (stem.len() == 4
                    && (stem.starts_with("COM") || stem.starts_with("LPT"))
                    && stem.as_bytes()[3].is_ascii_digit())
            {
                return Err(problem(
                    ErrorCode::Invalid,
                    "workspace path contains an alternate stream or device",
                ));
            }
        }
    }
    reject_links(path)?;
    let mut parent = path.to_path_buf();
    let mut missing = Vec::new();
    loop {
        match fs::symlink_metadata(&parent) {
            Ok(metadata) => {
                if !missing.is_empty() && !metadata.is_dir() {
                    return Err(problem(
                        ErrorCode::Invalid,
                        "workspace ancestor is not a directory",
                    ));
                }
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                missing.push(
                    parent
                        .file_name()
                        .ok_or_else(|| {
                            problem(ErrorCode::Invalid, "workspace has no existing ancestor")
                        })?
                        .to_owned(),
                );
                if !parent.pop() {
                    return Err(problem(
                        ErrorCode::Invalid,
                        "workspace ancestor cannot be resolved",
                    ));
                }
            }
            Err(_) => {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "workspace ancestor cannot be inspected",
                ));
            }
        }
    }
    let mut canonical = fs::canonicalize(parent).map_err(|_| {
        problem(
            ErrorCode::Unavailable,
            "workspace path cannot be canonicalized",
        )
    })?;
    for component in missing.into_iter().rev() {
        canonical.push(component);
    }
    Ok(canonical)
}

/// Pre-create the daemon-owned `worktrees/` and `worktrees/<project>/`
/// parents with the protected DACL so `git worktree add` inherits only safe
/// entries. Only these two managed levels are claimed, never anything above
/// them. Existing parents stay the timer's repair job.
#[cfg(windows)]
fn create_private_worktree_parents(target: &Path) -> Result<()> {
    let project = target
        .parent()
        .ok_or_else(|| problem(ErrorCode::Invalid, "managed worktree has no parent"))?;
    let root = project
        .parent()
        .ok_or_else(|| problem(ErrorCode::Invalid, "managed worktree has no project parent"))?;
    if root.file_name().and_then(|name| name.to_str()) != Some("worktrees") {
        return Err(problem(
            ErrorCode::Invalid,
            "managed worktree is outside the managed worktree root",
        ));
    }
    for parent in [root, project] {
        match fs::symlink_metadata(parent) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // A raced creation reports success without adoption; the
                // checks above own admission.
                if let Err(error) = crate::platform::windows::create_private_directory(parent) {
                    return Err(problem(
                        ErrorCode::Unavailable,
                        &format!("managed worktree parent cannot be created: {error}"),
                    ));
                }
            }
            Err(_) => {
                return Err(problem(
                    ErrorCode::Unavailable,
                    "managed worktree parent cannot be inspected",
                ));
            }
        }
    }
    Ok(())
}

fn metadata_line(path: &Path) -> Result<String> {
    reject_links(path)?;
    if !fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_file()) {
        return Err(problem(
            ErrorCode::Unavailable,
            "workspace Git metadata is not a regular file",
        ));
    }
    let mut bytes = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(METADATA_BYTES + 1).read_to_end(&mut bytes))
        .map_err(|_| {
            problem(
                ErrorCode::Unavailable,
                "workspace Git backlink cannot be read",
            )
        })?;
    if bytes.len() as u64 > METADATA_BYTES {
        return Err(problem(
            ErrorCode::Unavailable,
            "workspace Git backlink exceeds its bound",
        ));
    }
    line(&bytes)
}

fn line(bytes: &[u8]) -> Result<String> {
    let text = std::str::from_utf8(bytes).map_err(|_| {
        problem(
            ErrorCode::Unavailable,
            "workspace Git readback is not UTF-8",
        )
    })?;
    let text = text
        .strip_suffix('\n')
        .filter(|text| !text.is_empty() && !text.contains('\0'))
        .ok_or_else(|| {
            problem(
                ErrorCode::SourceIntegrity,
                "workspace Git readback omitted its exact record",
            )
        })?;
    Ok(text.to_owned())
}

fn identity_lines(bytes: &[u8]) -> Result<(String, String, String)> {
    let text = std::str::from_utf8(bytes).map_err(|_| {
        problem(
            ErrorCode::Unavailable,
            "workspace Git readback is not UTF-8",
        )
    })?;
    let text = text.strip_suffix('\n').ok_or_else(|| {
        problem(
            ErrorCode::SourceIntegrity,
            "workspace Git readback omitted its exact record",
        )
    })?;
    let mut lines = text.split('\n');
    match (lines.next(), lines.next(), lines.next(), lines.next()) {
        (Some(toplevel), Some(git_dir), Some(common_dir), None)
            if [toplevel, git_dir, common_dir]
                .iter()
                .all(|line| !line.is_empty() && !line.contains('\0')) =>
        {
            Ok((
                toplevel.to_owned(),
                git_dir.to_owned(),
                common_dir.to_owned(),
            ))
        }
        _ => Err(problem(
            ErrorCode::SourceIntegrity,
            "workspace Git readback omitted its exact record",
        )),
    }
}

fn path_text(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| problem(ErrorCode::Unavailable, "workspace path is not UTF-8"))
}

fn problem(code: ErrorCode, message: &str) -> Error {
    Error::new(code, message)
}

fn terminal_untracked() -> Error {
    problem(
        ErrorCode::Dirty,
        "worktree contains untracked or ignored files outside verified tagged caches",
    )
}

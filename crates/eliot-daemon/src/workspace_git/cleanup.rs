//! Screen tracked changes, WIP coverage, scratch files, and caches before removal.

use super::repository::{Subject, WorkspaceGit, destination_path, path_text, problem};
#[cfg(windows)]
use super::{CheckoutReadStamp, DiffCheckout};
#[cfg(windows)]
use crate::git_monitor::{canonical_root, git_path_argument};
#[cfg(windows)]
use crate::platform::script_file::{Directory, DirectoryLock};
use eliot_core::api::is_git_oid;
#[cfg(windows)]
use eliot_core::workspace_path_key;
use eliot_core::{Error, ErrorCode, Result, WorkspacePreparation};
#[cfg(windows)]
use eliot_store::WorktreeScratchBinding;
use std::{
    collections::BTreeSet,
    fs,
    path::{Component, Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, timeout_at};

const UNTRACKED_ARGS: &[&str] = &["ls-files", "--others", "--exclude-standard", "-z"];
const IGNORED_ARGS: &[&str] = &[
    "ls-files",
    "--others",
    "--ignored",
    "--exclude-standard",
    "-z",
];

pub(super) struct TerminalCleanup {
    pub(super) subject: Subject,
    pub(super) launch_tip: String,
    #[cfg(windows)]
    pub(super) caches: Option<TerminalCleanupCaches>,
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
    /// Capture only work that belongs in the stopped writer's WIP. Use the
    /// same tag and index/HEAD checks as cleanup without removing anything.
    pub(crate) async fn task_wip_paths(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<(PathBuf, String, BTreeSet<String>)> {
        let subject = self.subject(preparation, Some(deadline)).await?;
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
        self.confirm_subject(preparation, &subject, Some(deadline))
            .await?;
        Ok((state.root, subject.head, state.changed))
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
        let subject = self.subject(preparation, Some(deadline)).await?;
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
            if self.has_extra_files(root, Some(deadline), false).await? {
                return Err(problem(
                    ErrorCode::NotAllowed,
                    "untracked or ignored file lies outside allowed scratch",
                ));
            }
            self.confirm_subject(preparation, &subject, Some(deadline))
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
            self.confirm_subject(preparation, &subject, Some(deadline))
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
        self.confirm_subject(preparation, &subject, Some(deadline))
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
            None => self.require_tracked_clean(subject, Some(deadline)).await,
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
    pub(super) async fn terminal_cleanup_subject(
        &self,
        preparation: &WorkspacePreparation,
        expected_tip: Option<&str>,
        deadline: Instant,
    ) -> Result<TerminalCleanup> {
        let subject = self
            .subject_inner(preparation, Some(deadline), true)
            .await?;
        if expected_tip.is_some_and(|tip| tip != subject.head) {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "worktree tip moved since the cleanup plan",
            ));
        }
        self.require_tracked_clean(&subject, Some(deadline)).await?;
        let mut untracked_args = UNTRACKED_ARGS.to_vec();
        untracked_args.extend(["--directory", "--no-empty-directory"]);
        let untracked = !self
            .read(&subject.target.root, &untracked_args, Some(deadline))
            .await?
            .is_empty();
        let mut ignored_args = IGNORED_ARGS.to_vec();
        ignored_args.extend(["--directory", "--no-empty-directory"]);
        let ignored = !self
            .read(&subject.target.root, &ignored_args, Some(deadline))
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
                Some(deadline),
            )
            .await?
            .ok_or_else(|| {
                problem(
                    ErrorCode::SourceIntegrity,
                    "recorded launch branch is missing; cannot certify its removal receipt",
                )
            })?;
        self.confirm_subject_mode(preparation, &subject, Some(deadline), true)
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
        if !self.read(root, &args, Some(deadline)).await?.is_empty() {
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
    pub(super) async fn require_tracked_covered_by_wip(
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
                    Some(deadline),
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
        let subject = self
            .subject_inner(preparation, Some(deadline), true)
            .await?;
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
        self.confirm_subject_mode(preparation, &scan.subject, Some(deadline), true)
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

    async fn require_tracked_clean(
        &self,
        subject: &Subject,
        deadline: Option<Instant>,
    ) -> Result<()> {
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
        let probe = self.git.probe_cleanup(&path, &subject.head, now);
        let snapshot = match deadline {
            Some(at) => timeout_at(at, probe)
                .await
                .map_err(|_| problem(ErrorCode::Unavailable, "scratch Git coverage timed out"))??,
            None => probe.await?,
        };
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

    /// Ignored files are never covered: capture cannot see them, so no
    /// archive proves them.
    pub(super) async fn require_no_ignored_files(
        &self,
        root: &Path,
        deadline: Instant,
    ) -> Result<()> {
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

    pub(super) async fn require_clean(&self, subject: &Subject, deadline: Instant) -> Result<()> {
        self.require_workspace_clean(subject, Some(deadline), false)
            .await
    }

    pub(super) async fn require_workspace_clean(
        &self,
        subject: &Subject,
        deadline: Option<Instant>,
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

    async fn has_extra_files(
        &self,
        root: &Path,
        deadline: Option<Instant>,
        resume: bool,
    ) -> Result<bool> {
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

fn terminal_untracked() -> Error {
    problem(
        ErrorCode::Dirty,
        "worktree contains untracked or ignored files outside verified tagged caches",
    )
}

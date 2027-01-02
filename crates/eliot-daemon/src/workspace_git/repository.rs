//! Repository and worktree identity, registration, and Git reads.

use crate::git_monitor::{GitBinding, GitProbe, canonical_root, reject_links};
use eliot_core::api::is_git_oid;
use eliot_core::{Error, ErrorCode, Result, WorkspacePreparation, workspace_path_key};
use std::{
    fs,
    io::Read,
    path::{Component, Path, PathBuf},
};
use tokio::time::Instant;

pub(super) const METADATA_BYTES: u64 = 64 * 1024;

#[derive(Clone)]
pub(crate) struct WorkspaceGit {
    pub(super) git: GitProbe,
    // Only the Task cleanup owner may substitute an archived, detached
    // reviewer HEAD for the launch branch in strict checkout verification.
    detached_cleanup: Option<String>,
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

    pub(super) fn same_identity(&self, other: &Self) -> bool {
        git_path_matches(&self.root, &other.root)
            && git_path_matches(&self.git_dir, &other.git_dir)
            && git_path_matches(&self.common_dir, &other.common_dir)
    }
}

pub(crate) fn git_path_matches(left: &Path, right: &Path) -> bool {
    left == right
        || left
            .to_str()
            .zip(right.to_str())
            .is_some_and(|(left, right)| workspace_path_key(left) == workspace_path_key(right))
}

pub(super) fn verify_source_common_dir(
    source: &Repository,
    preparation: &WorkspacePreparation,
) -> Result<()> {
    if !git_path_matches(
        &source.common_dir,
        &canonical_root(&preparation.repo_common_dir)?,
    ) {
        return Err(problem(
            ErrorCode::IdentityChanged,
            "source repository common directory differs from the frozen identity",
        ));
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct WorktreeEntry {
    pub(crate) path: PathBuf,
    pub(crate) branch: Option<String>,
    pub(super) head: Option<String>,
    pub(super) detached: bool,
    pub(super) incomplete: bool,
    pub(super) prunable: bool,
    pub(super) locked: bool,
}

pub(super) struct Subject {
    pub(super) source: Repository,
    pub(super) target: Repository,
    pub(super) branch: Option<String>,
    pub(super) head: String,
}

impl WorkspaceGit {
    pub(crate) fn new() -> Result<Self> {
        Ok(Self {
            git: GitProbe::new()?,
            detached_cleanup: None,
        })
    }

    pub(crate) async fn reviewer_head(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Instant,
    ) -> Result<Option<String>> {
        let subject = self
            .subject_inner(preparation, Some(deadline), true)
            .await?;
        if subject.branch.is_some() {
            return Ok(None);
        }
        self.confirm_subject_mode(preparation, &subject, Some(deadline), true)
            .await?;
        Ok(Some(subject.head))
    }

    pub(crate) fn pin_detached_cleanup(&mut self, head: String) {
        self.detached_cleanup = Some(head);
    }

    pub(crate) fn detached_cleanup(&self) -> Option<&str> {
        self.detached_cleanup.as_deref()
    }

    /// Read the exact canonical checkout and repository common-directory identity.
    /// This read-only Git preflight performs no Store work.
    pub(crate) async fn repository_identity(&self, path: &str) -> Result<(String, String)> {
        self.repository(path, None).await?.checkout_and_common()
    }

    /// The repository name of `common_dir`'s `origin` remote
    /// ([`eliot_core::api::repository_name_from_url`]): one
    /// `git config --get remote.origin.url` run in the common directory with
    /// the probe's sanitized environment (no inherited `GIT_*`). `None`
    /// without an origin, for a missing directory, or when Git cannot read
    /// it. The URL itself, which may embed credentials, never leaves here.
    pub(crate) async fn origin_name(&self, common_dir: &str) -> Option<String> {
        self.project_origin(common_dir).await.ok().flatten()
    }

    pub(super) async fn project_origin(&self, common_dir: &str) -> Result<Option<String>> {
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
                None,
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

    pub(crate) async fn source(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Option<Instant>,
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
    pub(crate) async fn repository(
        &self,
        path: &str,
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Repository> {
        self.workspace_repository(path, true, deadline.into()).await
    }

    pub(super) async fn workspace_repository(
        &self,
        path: &str,
        require_root: bool,
        deadline: Option<Instant>,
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
                ErrorCode::IdentityChanged,
                "workspace path is not the exact repository root",
            ));
        }
        Ok(Repository {
            root,
            git_dir: canonical_root(&git_dir)?,
            common_dir: canonical_root(&common_dir)?,
        })
    }

    // The result reader compares this registered branch tip with git status.
    // No workspace mutation here needs a second checkout inspection.
    pub(crate) async fn task_result_head(
        &self,
        preparation: &WorkspacePreparation,
    ) -> Result<String> {
        Ok(self.subject(preparation, None).await?.head)
    }

    pub(super) async fn subject(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Option<Instant>,
    ) -> Result<Subject> {
        self.subject_inner(preparation, deadline, false).await
    }

    pub(super) async fn subject_inner(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Option<Instant>,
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
        if matches.next().is_some()
            || entry.incomplete
            || (!allow_branch_drift && entry.detached != self.detached_cleanup.is_some())
        {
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
                ErrorCode::IdentityChanged,
                "workspace HEAD or registration head disagree",
            ));
        }
        if entry.branch != subject.branch || entry.detached != subject.branch.is_none() {
            return Err(problem(
                ErrorCode::IdentityChanged,
                &format!(
                    "registered branch '{}' differs from observed HEAD branch '{}'",
                    entry.branch.as_deref().unwrap_or("<detached>"),
                    subject.branch.as_deref().unwrap_or("<detached>")
                ),
            ));
        }
        Ok(subject)
    }

    pub(super) async fn checkout_paths(
        &self,
        preparation: &WorkspacePreparation,
        deadline: Option<Instant>,
    ) -> Result<(Repository, PathBuf)> {
        let source = self.source(preparation, deadline).await?;
        let target_path = destination_path(&preparation.worktree_path)?;
        separate_target(&source, &target_path)?;
        Ok((source, target_path))
    }

    pub(super) async fn linked_checkout(
        &self,
        preparation: &WorkspacePreparation,
        source: Repository,
        target_path: &Path,
        deadline: Option<Instant>,
        allow_branch_drift: bool,
    ) -> Result<Subject> {
        let target = self.repository(&path_text(target_path)?, deadline).await?;
        let registry_root = canonical_root(&path_text(&source.common_dir.join("worktrees"))?)?;
        if target.common_dir != source.common_dir
            || target.git_dir.parent() != Some(registry_root.as_path())
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "workspace is not linked to the frozen source repository",
            ));
        }
        let back_pointer = metadata_line(&target.git_dir.join("gitdir"))?;
        if destination_path(&back_pointer)? != target.root.join(".git") {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "workspace Git registration is not reciprocal",
            ));
        }
        let symbolic = self
            .git
            .workspace_command(&target.root, &["symbolic-ref", "--quiet", "HEAD"], deadline)
            .await?;
        let branch = match symbolic.code {
            0 => Some(line(&symbolic.stdout)?),
            1 if symbolic.stdout.is_empty() => None,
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
        let matches = match &self.detached_cleanup {
            Some(expected) => branch.is_none() && head == *expected,
            None => branch.as_deref() == Some(full_ref.as_str()),
        };
        if !allow_branch_drift && !matches {
            return Err(problem(
                ErrorCode::IdentityChanged,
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

    pub(super) async fn confirm_subject(
        &self,
        preparation: &WorkspacePreparation,
        before: &Subject,
        deadline: Option<Instant>,
    ) -> Result<()> {
        self.confirm_subject_mode(preparation, before, deadline, false)
            .await
    }

    pub(super) async fn confirm_subject_mode(
        &self,
        preparation: &WorkspacePreparation,
        before: &Subject,
        deadline: Option<Instant>,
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
                ErrorCode::IdentityChanged,
                "workspace identity changed during readback",
            ));
        }
        Ok(())
    }

    pub(super) async fn validate_branch(&self, root: &Path, branch: &str) -> Result<()> {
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
            .workspace_command(root, &["check-ref-format", &full_ref], None)
            .await?;
        if output.code != 0 {
            return Err(problem(
                ErrorCode::Invalid,
                "workspace branch is not a valid local branch name",
            ));
        }
        Ok(())
    }

    pub(crate) async fn branch_oid(
        &self,
        root: &Path,
        branch: &str,
        deadline: Option<Instant>,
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

    pub(crate) async fn entries(
        &self,
        root: &Path,
        deadline: Option<Instant>,
    ) -> Result<Vec<WorktreeEntry>> {
        let bytes = self
            .read(root, &["worktree", "list", "--porcelain", "-z"], deadline)
            .await?;
        Self::parse_worktree_entries(&bytes)
    }

    pub(crate) fn parse_worktree_entries(bytes: &[u8]) -> Result<Vec<WorktreeEntry>> {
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

    pub(super) async fn read(
        &self,
        root: &Path,
        args: &[&str],
        deadline: Option<Instant>,
    ) -> Result<Vec<u8>> {
        let output = self.git.workspace_command(root, args, deadline).await?;
        if output.code != 0 {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("Git {} exited with code {}", args[0], output.code),
            ));
        }
        Ok(output.stdout)
    }

    pub(super) async fn read_line(
        &self,
        root: &Path,
        args: &[&str],
        deadline: Option<Instant>,
    ) -> Result<String> {
        let bytes = self.read(root, args, deadline).await?;
        line(&bytes)
    }
}
pub(super) fn branch_ref(branch: &str) -> String {
    format!("refs/heads/{branch}")
}

pub(super) fn require_absent(path: &Path) -> Result<()> {
    if absent(path)? {
        Ok(())
    } else {
        Err(problem(
            ErrorCode::AlreadyExists,
            "workspace target must not already exist",
        ))
    }
}

pub(super) fn absent(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(_) => Err(problem(
            ErrorCode::Unavailable,
            "workspace path presence cannot be read",
        )),
    }
}

pub(super) fn separate_target(source: &Repository, target: &Path) -> Result<()> {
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

pub(super) fn destination_path(path: &str) -> Result<PathBuf> {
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

pub(super) fn metadata_line(path: &Path) -> Result<String> {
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

pub(super) fn line(bytes: &[u8]) -> Result<String> {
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

pub(super) fn path_text(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| problem(ErrorCode::Unavailable, "workspace path is not UTF-8"))
}

pub(super) fn problem(code: ErrorCode, message: &str) -> Error {
    Error::new(code, message)
}

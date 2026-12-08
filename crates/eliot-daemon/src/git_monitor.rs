//! Local, bounded Git readback. Wire formats follow the official Git 2.55
//! git-status (porcelain v2/-z), git-ls-files, git-log and git-check-ignore docs.
//! No donor application code, shell, or network reads. Reads require leaf
//! custody; the publication path uses the separate scoped effect runner below.

use crate::platform::{OwnedChild, is_reparse_point};
use eliot_core::ErrorCode;
use eliot_core::api::{MAX_WHO_PATHS, is_git_oid};
use eliot_core::{Error, GitBaseline, GitCommit, GitPathStatus, GitSnapshot, GitWorkProbe, Result};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::Read,
    path::{Component, Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::Duration,
};
#[expect(
    clippy::disallowed_types,
    reason = "Git monitoring prepares native commands for bounded workspace observation."
)]
use tokio::process::Command;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::ChildStdout,
    time::{Instant, timeout_at},
};

pub(crate) mod endpoint;
mod work_commit;

const OUTPUT_BYTES: usize = 1024 * 1024;
const STDERR_BYTES: usize = 32 * 1024;
const INPUT_BYTES: usize = 32 * 1024;
const CONFIG_PAIRS: usize = 256;
const CONFIG_BYTES: usize = 16 * 1024;
const HISTORY_COMMITS: usize = 64;
const WORK_MAX_COMMITS_AHEAD: u64 = 10_000;
/// Streaming fingerprint reads hold one chunk per file. Dirty-path and
/// content digests take no count or size cap: every dirty path is hashed,
/// so large workspaces stay verifiable instead of refusing their check.
const DIGEST_CHUNK_BYTES: usize = 64 * 1024;
const PROBE_TIME: Duration = Duration::from_secs(15);
const CLEANUP_TIME: Duration = Duration::from_secs(2);
const INDEX_ARGS: &[&str] = &["ls-files", "--stage", "-v", "-z"];
const NUL_LISTING_RECORDS: usize = 100_000;
const NUL_LISTING_RECORD_BYTES: usize = 32 * 1024;
const NUL_LISTING_TOTAL_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const GIT_LISTING_LIMIT: &str = "git_listing_limit";
const ATTRIBUTE_BATCH_BYTES: usize = OUTPUT_BYTES / 4;
pub(crate) const WORKTREE_CACHE_TAG_ARGS: &[&str] = &[
    "ls-files",
    "--others",
    "--exclude-standard",
    "-z",
    "--",
    ":(glob)**/CACHEDIR.TAG",
];
pub(crate) const WORKTREE_IGNORED_CACHE_TAG_ARGS: &[&str] = &[
    "ls-files",
    "--others",
    "--ignored",
    "--exclude-standard",
    "-z",
    "--",
    ":(glob)**/CACHEDIR.TAG",
];

/// These exact built-ins inspect refs or repository metadata. They cannot use
/// worktree filters, executable aliases or merge drivers.
fn is_metadata_read(args: &[&str]) -> bool {
    match args {
        [
            "config",
            "--local",
            "--no-includes",
            "--get",
            "remote.origin.url",
        ]
        | ["worktree", "list", "--porcelain", "-z"]
        | ["ls-tree", "-r", "--name-only", "-z", "HEAD"]
        | ["symbolic-ref", "--quiet", "--no-recurse", "HEAD"]
        | ["symbolic-ref", "--quiet", "HEAD"]
        | [
            "rev-parse",
            "--path-format=absolute",
            "--show-toplevel",
            "--absolute-git-dir",
            "--git-common-dir",
        ] => true,
        ["rev-parse", "--verify", "--end-of-options", reference] => {
            reference.ends_with("^{commit}") || reference.ends_with("^{tree}")
        }
        ["show-ref", "--verify", "--quiet" | "--hash", reference] => {
            reference.starts_with("refs/heads/") || reference.starts_with("refs/remotes/")
        }
        ["for-each-ref", "--format=%(refname)", reference] | ["check-ref-format", reference] => {
            reference.starts_with("refs/heads/")
        }
        ["merge-base", "--is-ancestor", base, tip] => is_git_oid(base) && is_git_oid(tip),
        _ => false,
    }
}

#[derive(Clone, Copy)]
enum Gitlinks<'a> {
    Reject,
    RequireUnpopulated(&'a Path),
    NamesOnly,
}

fn status_args(untracked: &'static str) -> [&'static str; 8] {
    [
        "status",
        "--porcelain=v2",
        "--branch",
        "-z",
        untracked,
        "--ignore-submodules=none",
        "--no-ahead-behind",
        "--renames",
    ]
}

/// A Goal's change scope lists a rename as both of its paths. A changed
/// submodule is reported, so its record makes the change set unverified
/// instead of hiding edits inside it.
const SCOPE_STATUS_ARGS: &[&str] = &[
    "status",
    "--porcelain=v2",
    "--branch",
    "-z",
    "--untracked-files=all",
    "--ignore-submodules=none",
    "--no-ahead-behind",
    "--no-renames",
];

#[derive(Clone)]
pub(crate) struct GitHistoryCursor {
    from: Option<String>,
    through: String,
    offset: usize,
}

#[derive(Clone)]
pub(crate) struct GitProbe {
    program: PathBuf,
}

pub(crate) struct Captured {
    pub code: i32,
    pub stdout: Vec<u8>,
}

#[derive(Clone, Copy)]
pub(crate) struct GitBinding<'a> {
    pub git_dir: &'a Path,
    pub common_dir: &'a Path,
}

/// The change an independent review looks at: a zero-context diff from the
/// base (or HEAD) to the worktree, plus untracked paths.
pub(crate) struct PatchRead {
    pub root: PathBuf,
    pub base: Option<String>,
    pub head: Option<String>,
    /// The worktree fingerprint from the same status/content snapshot, when requested.
    pub diff: String,
    pub untracked: Vec<String>,
    /// False when the diff exceeded the read bound and was left out.
    pub complete: bool,
}

/// HEAD and the paths that differ from it in a Task checkout.
pub(crate) struct ScopeState {
    pub root: PathBuf,
    pub head: Option<String>,
    pub changed: BTreeSet<String>,
}

pub(crate) struct WorkObservation {
    pub(crate) fingerprint: Result<String>,
}

struct Status {
    head: Option<String>,
    branch: Option<String>,
    dirty: Vec<GitPathStatus>,
    staged_index: BTreeMap<String, Vec<String>>,
    renamed_from: BTreeSet<String>,
}

impl GitProbe {
    /// Resolve only absolute PATH entries, never the implicit Windows/CWD search.
    pub(crate) fn new() -> Result<Self> {
        let search = env::var_os("PATH").ok_or_else(|| unavailable("Git PATH is unavailable"))?;
        for directory in env::split_paths(&search).filter(|path| path.is_absolute()) {
            let candidate = directory.join(if cfg!(windows) { "git.exe" } else { "git" });
            let Ok(metadata) = fs::metadata(&candidate) else {
                continue;
            };
            if !metadata.is_file() {
                continue;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if metadata.permissions().mode() & 0o111 == 0 {
                    continue;
                }
            }
            let program = fs::canonicalize(candidate)
                .map_err(|_| unavailable("Git executable cannot be resolved"))?;
            #[cfg(windows)]
            let program = resolve_windows_git(program)?;
            return Ok(Self { program });
        }
        Err(unavailable(
            "Git executable was not found on absolute PATH entries",
        ))
    }

    pub(crate) async fn probe(
        &self,
        workspace: &str,
        baseline: Option<&GitBaseline>,
        base_oid: Option<&str>,
        edited_paths: &[String],
        now: i64,
    ) -> Result<GitSnapshot> {
        self.probe_history_page(workspace, baseline, base_oid, edited_paths, now, None)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    pub(crate) async fn probe_history_page(
        &self,
        workspace: &str,
        baseline: Option<&GitBaseline>,
        base_oid: Option<&str>,
        edited_paths: &[String],
        now: i64,
        cursor: Option<&GitHistoryCursor>,
    ) -> Result<(GitSnapshot, Option<GitHistoryCursor>)> {
        self.probe_with_gitlinks(
            workspace,
            baseline,
            base_oid,
            edited_paths,
            now,
            false,
            cursor,
        )
        .await
    }

    pub(crate) async fn probe_cleanup(
        &self,
        workspace: &str,
        base_oid: &str,
        now: i64,
    ) -> Result<GitSnapshot> {
        self.probe_with_gitlinks(workspace, None, Some(base_oid), &[], now, true, None)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "One bounded Git observation includes its history position"
    )]
    async fn probe_with_gitlinks(
        &self,
        workspace: &str,
        baseline: Option<&GitBaseline>,
        base_oid: Option<&str>,
        edited_paths: &[String],
        now: i64,
        for_cleanup: bool,
        cursor: Option<&GitHistoryCursor>,
    ) -> Result<(GitSnapshot, Option<GitHistoryCursor>)> {
        let edit_root = eliot_plugin::edit_path::CanonicalEditRoot::new(workspace)?;
        let root = edit_root.as_path();
        let root_text = root
            .to_str()
            .ok_or_else(|| unavailable("workspace is not UTF-8"))?;
        let deadline = Instant::now() + PROBE_TIME;
        let overrides = self.safe_overrides(root, deadline).await?;
        self.require_exact_root(root, &overrides, deadline).await?;

        let gitlinks = if for_cleanup {
            Gitlinks::RequireUnpopulated(root)
        } else {
            Gitlinks::Reject
        };
        // Cleanup streams untracked and ignored paths separately.
        let mut status_args = status_args(if for_cleanup {
            "--untracked-files=no"
        } else {
            "--untracked-files=all"
        })
        .to_vec();
        if for_cleanup {
            status_args.push("--no-ahead-behind");
        }
        let (index_digest, index) = self
            .index_snapshot(root, &overrides, deadline, gitlinks)
            .await?;
        let (status, status_digest) = self
            .status_snapshot(root, &status_args, &overrides, deadline)
            .await?;

        let mut edited = BTreeSet::new();
        let mut input = Vec::new();
        let mut hint_bytes = 0;
        #[cfg(windows)]
        let hint_root = (!edited_paths.is_empty())
            .then(|| crate::platform::script_file::Directory::open(root).ok())
            .flatten();
        for path in edited_paths {
            if Instant::now() >= deadline {
                return Err(unavailable("Git observation deadline elapsed"));
            }
            #[cfg(windows)]
            let path = if let Some(anchor) = &hint_root
                && let Some(relative) = anchor.canonical_edit_hint(path)?
            {
                git_path(&relative)?
            } else {
                git_path(&edit_root.normalize(path)?)?
            };
            #[cfg(not(windows))]
            let path = git_path(&edit_root.normalize(path)?)?;
            if edited.insert(path.clone()) {
                hint_bytes += path.len() + 1;
                if hint_bytes > INPUT_BYTES {
                    return Err(unavailable(
                        "edited-path input exceeds the observation bound",
                    ));
                }
                // By default Git check-ignore excludes paths in the index.
                // The final index/status read still checks the same snapshot.
                if !index.contains_key(&path) {
                    input.extend_from_slice(path.as_bytes());
                    input.push(0);
                }
            }
        }
        if !edited_paths.is_empty() && canonical_root(workspace)? != root {
            return Err(unavailable("Git worktree root changed during hint read"));
        }
        #[cfg(windows)]
        drop(hint_root);
        let ignored = if input.is_empty() {
            BTreeSet::new()
        } else {
            let output = self
                .run(
                    root,
                    &["check-ignore", "--stdin", "-z"],
                    &overrides,
                    &input,
                    deadline,
                )
                .await?;
            if !matches!(output.code, 0 | 1) {
                return Err(unavailable("Git ignore readback failed"));
            }
            parse_paths(&output.stdout)?.into_iter().collect()
        };
        let mut attribute_paths: BTreeSet<String> = index.keys().cloned().collect();
        attribute_paths.extend(edited.iter().cloned());
        for dirty in &status.dirty {
            attribute_paths.insert(dirty.path.clone());
            attribute_paths.extend(dirty.original_path.iter().cloned());
        }
        let filter_affected = self
            .filter_attributes(root, &overrides, attribute_paths, deadline)
            .await?;
        // Disabling executable conversions can differ from the owner's normal
        // comparison. Publish bounded raw status as partial, never normal-Git
        // clean coverage, when an applicable filter attribute is present.
        let complete = filter_affected.is_empty() && index.values().all(|covered| *covered);
        let mut clean_paths = Vec::new();
        for path in edited {
            if ignored.contains(&path)
                || status
                    .dirty
                    .iter()
                    .any(|dirty| related_path(&dirty.path, &path))
                || status
                    .renamed_from
                    .iter()
                    .any(|original| related_path(original, &path))
            {
                continue;
            }
            match index.get(&path) {
                Some(true) if !filter_affected.contains(&path) => clean_paths.push(path),
                Some(true) => {}
                Some(false) => {} // assume-unchanged/skip-worktree/unmerged is not proof.
                None => match fs::symlink_metadata(root.join(&path)) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        clean_paths.push(path)
                    }
                    Ok(_) => {}
                    Err(_) => return Err(unavailable("edited-path existence is unavailable")),
                },
            }
        }

        let (commits, history_complete, history_gap, next_history) = self
            .history(
                root,
                baseline,
                status.head.as_deref(),
                &overrides,
                deadline,
                cursor,
            )
            .await?;
        let (committed_paths, base_complete, work) = if for_cleanup {
            // Cleanup only consumes tracked cleanliness and checkout identity.
            (Vec::new(), false, None)
        } else {
            let (paths, base_complete) = self
                .committed_paths(root, base_oid, status.head.as_deref(), &overrides, deadline)
                .await?;
            let work = self
                .work_probe(
                    root,
                    base_oid,
                    status.head.as_deref(),
                    &status,
                    complete,
                    &overrides,
                    deadline,
                )
                .await?;
            (paths, base_complete, Some(work))
        };
        // Do not clear attribution from a poll that crossed a checkout/index/status
        // change. The history commands themselves use immutable object IDs.
        let (final_index_digest, _) = self
            .index_snapshot(root, &overrides, deadline, gitlinks)
            .await?;
        let (_, final_status_digest) = self
            .status_snapshot(root, &status_args, &overrides, deadline)
            .await?;
        if index_digest != final_index_digest || status_digest != final_status_digest {
            return Err(unavailable("Git worktree changed during observation"));
        }
        if !complete || !base_complete {
            clean_paths.clear();
        } else {
            clean_paths.retain(|path| {
                !committed_paths
                    .iter()
                    .any(|changed| related_path(changed, path))
            });
        }
        let snapshot = GitSnapshot {
            workspace: root_text.to_owned(),
            head: status.head,
            branch: status.branch,
            dirty: status.dirty,
            commits,
            clean_paths,
            observed_at: now,
            complete,
            history_complete,
            history_gap,
            base_oid: base_oid.map(str::to_owned),
            committed_paths,
            base_complete,
            upstream: None,
            upstream_dependency: None,
            work,
        };
        Ok((snapshot, next_history))
    }

    async fn index_snapshot(
        &self,
        root: &Path,
        overrides: &[(String, String)],
        deadline: Instant,
        gitlinks: Gitlinks<'_>,
    ) -> Result<([u8; 32], BTreeMap<String, bool>)> {
        let command = self.build_command(root, INDEX_ARGS, overrides, None)?;
        let (code, index) = Self::capture_git(command, &[], deadline, |stdout| {
            read_index(stdout, gitlinks)
        })
        .await?;
        if code != 0 {
            return Err(unavailable("Git index readback failed"));
        }
        Ok(index)
    }

    pub(crate) async fn cached_index_paths(
        &self,
        root: &Path,
        deadline: Instant,
    ) -> Result<BTreeSet<String>> {
        let (_, index) = self
            .index_snapshot(root, &[], deadline, Gitlinks::NamesOnly)
            .await?;
        Ok(index.into_keys().collect())
    }

    async fn filter_attributes(
        &self,
        root: &Path,
        overrides: &[(String, String)],
        paths: BTreeSet<String>,
        deadline: Instant,
    ) -> Result<BTreeSet<String>> {
        let mut affected = BTreeSet::new();
        let mut input = Vec::new();
        let mut batch = BTreeSet::new();
        let args = ["check-attr", "--stdin", "-z", "filter"];
        for path in paths {
            if !input.is_empty() && input.len() + path.len() + 1 > ATTRIBUTE_BATCH_BYTES {
                let output = self
                    .checked(root, &args, overrides, &input, deadline)
                    .await?;
                affected.extend(parse_filter_attributes(&output, &batch)?);
                batch.clear();
                input.clear();
            }
            input.extend_from_slice(path.as_bytes());
            input.push(0);
            batch.insert(path);
        }
        if !input.is_empty() {
            let output = self
                .checked(root, &args, overrides, &input, deadline)
                .await?;
            affected.extend(parse_filter_attributes(&output, &batch)?);
        }
        Ok(affected)
    }

    async fn safe_overrides(
        &self,
        root: &Path,
        deadline: Instant,
    ) -> Result<Vec<(String, String)>> {
        self.safe_overrides_for(root, deadline, None).await
    }

    async fn safe_overrides_for(
        &self,
        root: &Path,
        deadline: Instant,
        binding: Option<GitBinding<'_>>,
    ) -> Result<Vec<(String, String)>> {
        // Read keys only: filter/alias command values may contain credentials.
        let output = self
            .run_scoped(
                root,
                &[
                    "config",
                    "--null",
                    "--name-only",
                    "--get-regexp",
                    "^(filter\\..*|alias\\..*|merge\\..*\\.driver)$",
                ],
                &[],
                &[],
                deadline,
                binding,
            )
            .await?;
        if !matches!(output.code, 0 | 1) {
            return Err(unavailable("Git configuration is unavailable"));
        }
        let mut filters = BTreeSet::new();
        let mut overrides = BTreeMap::new();
        for key in nul_records(&output.stdout)? {
            if key.starts_with("alias.") {
                overrides.insert(key.to_owned(), String::new());
            } else if key.starts_with("merge.") && key.ends_with(".driver") {
                // Repository attributes can name arbitrary configured merge
                // drivers; blank their executable command before local merges.
                overrides.insert(key.to_owned(), String::new());
            } else if let Some((prefix, _)) = key.rsplit_once('.')
                && prefix.starts_with("filter.")
            {
                filters.insert(prefix.to_owned());
            }
        } // Git 2.55 convert.c apply_filter explicitly requires a nonempty command
        // before starting either a single-file or long-running filter. All three
        // command fields must be blank; process takes precedence over clean/smudge.
        for filter in filters {
            // check-attr uses these strings for absent/disabled attributes too.
            // Do not mistake a literal driver with the same name for no filter.
            if matches!(filter.as_str(), "filter.unset" | "filter.unspecified") {
                return Err(unavailable(
                    "Git filter name is ambiguous in attribute readback",
                ));
            }
            for command in ["clean", "smudge", "process"] {
                overrides.insert(format!("{filter}.{command}"), String::new());
            }
            overrides.insert(format!("{filter}.required"), "false".to_owned());
        }
        if overrides.len() > CONFIG_PAIRS
            || overrides
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>()
                > CONFIG_BYTES
        {
            return Err(unavailable(
                "Git executable configuration exceeds the observation bound",
            ));
        }
        Ok(overrides.into_iter().collect())
    }

    async fn history(
        &self,
        root: &Path,
        baseline: Option<&GitBaseline>,
        head: Option<&str>,
        overrides: &[(String, String)],
        deadline: Instant,
        cursor: Option<&GitHistoryCursor>,
    ) -> Result<(Vec<GitCommit>, bool, bool, Option<GitHistoryCursor>)> {
        let Some(baseline) = baseline else {
            return Ok((Vec::new(), false, true, None));
        };
        if baseline.head.as_deref() == head {
            return Ok((Vec::new(), true, false, None));
        }
        let Some(head) = head else {
            return Ok((Vec::new(), false, baseline.head.is_some(), None));
        };
        if !is_git_oid(head) {
            return Err(unavailable("Git HEAD is malformed"));
        }
        let mut gap = false;
        let range = if let Some(previous) = baseline.head.as_deref() {
            if !is_git_oid(previous) {
                return Err(unavailable("stored Git baseline is malformed"));
            }
            let ancestor = self
                .run(
                    root,
                    &["merge-base", "--is-ancestor", previous, head],
                    overrides,
                    &[],
                    deadline,
                )
                .await?;
            match ancestor.code {
                0 => format!("{previous}..{head}"),
                1 => {
                    gap = true;
                    format!("{previous}..{head}")
                }
                // Only exit 1 proves non-ancestry. A failed read must retry
                // rather than permanently gapping otherwise intact history.
                _ => return Err(unavailable("Git ancestry readback failed")),
            }
        } else {
            head.to_owned()
        };
        let offset = cursor
            .filter(|cursor| !gap && baseline.head == cursor.from && cursor.through == head)
            .map_or(0, |cursor| cursor.offset);
        let skip = format!("--skip={offset}");
        let limit = format!("--max-count={}", HISTORY_COMMITS + 1);
        let output = self
            .checked(
                root,
                &[
                    "log",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-decorate",
                    "--no-notes",
                    "--no-show-signature",
                    "--format=%H",
                    "-z",
                    &skip,
                    &limit,
                    &range,
                    "--",
                ],
                overrides,
                &[],
                deadline,
            )
            .await?;
        let ids = nul_records(&output)?;
        if ids.iter().any(|oid| !is_git_oid(oid)) {
            return Err(unavailable("Git history contains a malformed object id"));
        }
        let mut complete = ids.len() <= HISTORY_COMMITS;
        let mut commits = Vec::new();
        let history_deadline = deadline
            .checked_sub(Duration::from_secs(2))
            .unwrap_or(deadline);
        for oid in ids.into_iter().take(HISTORY_COMMITS) {
            if Instant::now() >= history_deadline {
                complete = false;
                break;
            }
            let paths = match self
                .checked(
                    root,
                    &[
                        "diff-tree",
                        "--no-ext-diff",
                        "--no-textconv",
                        "--no-commit-id",
                        "--name-only",
                        "-z",
                        "-r",
                        "-m",
                        "--root",
                        "--no-renames",
                        oid,
                        "--",
                    ],
                    overrides,
                    &[],
                    history_deadline,
                )
                .await
            {
                Ok(paths) => parse_paths(&paths)?,
                Err(error) if error.code == ErrorCode::GitLeafFenceUnavailable => {
                    return Err(error);
                }
                Err(_) => {
                    complete = false;
                    break;
                }
            };
            commits.push(GitCommit {
                oid: oid.to_owned(),
                paths: paths
                    .into_iter()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            });
        }
        let next = (!complete && !gap).then(|| GitHistoryCursor {
            from: baseline.head.clone(),
            through: head.to_owned(),
            offset: offset + commits.len(),
        });
        Ok((commits, complete && !gap, gap, next))
    }

    async fn committed_paths(
        &self,
        root: &Path,
        base: Option<&str>,
        head: Option<&str>,
        overrides: &[(String, String)],
        deadline: Instant,
    ) -> Result<(Vec<String>, bool)> {
        let (Some(base), Some(head)) = (base, head) else {
            return Ok((Vec::new(), false));
        };
        if !is_git_oid(base) || !is_git_oid(head) {
            return Err(unavailable(
                "committed-path comparison requires exact object ids",
            ));
        }
        if head == base {
            return Ok((Vec::new(), true));
        }
        let read_deadline = deadline
            .checked_sub(Duration::from_secs(2))
            .unwrap_or(deadline);
        let output = match self
            .run(
                root,
                &[
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--name-only",
                    "--no-renames",
                    "-z",
                    base,
                    head,
                    "--",
                ],
                overrides,
                &[],
                read_deadline,
            )
            .await
        {
            Ok(output) if output.code == 0 => output,
            Err(error) if error.code == ErrorCode::GitLeafFenceUnavailable => return Err(error),
            _ => return Ok((Vec::new(), false)),
        };
        let paths = parse_paths(&output.stdout)?;
        Ok((
            paths
                .into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            true,
        ))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The operation's distinct inputs remain explicit at its established call boundary."
    )]
    async fn work_probe(
        &self,
        root: &Path,
        base: Option<&str>,
        head: Option<&str>,
        status: &Status,
        complete: bool,
        overrides: &[(String, String)],
        deadline: Instant,
    ) -> Result<GitWorkProbe> {
        let dirty = status.dirty.as_slice();
        let unavailable_work =
            |error: &str, dirty_digest: Option<String>, has_changes: bool| GitWorkProbe {
                available: false,
                error: Some(error.to_owned()),
                commits_ahead: None,
                files_changed: None,
                insertions: None,
                deletions: None,
                diff_digest: None,
                dirty_digest,
                has_changes,
            };
        if !complete {
            return Ok(unavailable_work("partial_status", None, !dirty.is_empty()));
        }
        let dirty_result = dirty_worktree_digest(root, dirty, &status.staged_index, deadline);
        let dirty_digest = dirty_result.as_ref().ok().map(|(digest, _)| digest.clone());
        let Some(base) = base else {
            return Ok(unavailable_work(
                "no_base_oid",
                dirty_digest,
                !dirty.is_empty(),
            ));
        };
        let Some(head) = head else {
            return Ok(unavailable_work(
                "unborn_head",
                dirty_digest,
                !dirty.is_empty(),
            ));
        };
        if !is_git_oid(base) || !is_git_oid(head) {
            return Ok(unavailable_work(
                "invalid_oid",
                dirty_digest,
                !dirty.is_empty(),
            ));
        }
        let (dirty_digest, untracked_lines) = match dirty_result {
            Ok(value) => value,
            Err(reason) => {
                return Ok(unavailable_work(reason, None, !dirty.is_empty()));
            }
        };
        if head == base && dirty.is_empty() {
            return Ok(GitWorkProbe {
                available: true,
                error: None,
                commits_ahead: Some(0),
                files_changed: Some(0),
                insertions: Some(0),
                deletions: Some(0),
                diff_digest: Some(hex_digest(&Sha256::digest([]))),
                dirty_digest: Some(dirty_digest),
                has_changes: false,
            });
        }
        let read_deadline = deadline
            .checked_sub(Duration::from_secs(2))
            .unwrap_or(deadline);
        let commits_ahead = if head == base {
            0_u64
        } else {
            let unavailable =
                |reason| unavailable_work(reason, Some(dirty_digest.clone()), !dirty.is_empty());
            let max_arg = format!("--max-count={}", WORK_MAX_COMMITS_AHEAD + 1);
            let range = format!("{base}...{head}");
            let output = match self
                .run(
                    root,
                    &[
                        "rev-list",
                        "--left-right",
                        "--count",
                        &max_arg,
                        &range,
                        "--",
                    ],
                    overrides,
                    &[],
                    read_deadline,
                )
                .await
            {
                Ok(output) => output,
                Err(error) if error.code == ErrorCode::GitLeafFenceUnavailable => {
                    return Err(error);
                }
                Err(_) => return Ok(unavailable("git_unavailable")),
            };
            let ahead = if output.code == 0 {
                let counts = std::str::from_utf8(&output.stdout).ok().and_then(|text| {
                    let mut counts = text.split_ascii_whitespace();
                    let left = counts.next()?.parse::<u64>().ok()?;
                    let right = counts.next()?.parse::<u64>().ok()?;
                    counts.next().is_none().then_some((left, right))
                });
                match counts {
                    Some((0, count)) => Some(count),
                    Some(_) => return Ok(unavailable("diverged_from_base")),
                    None => return Ok(unavailable("git_unavailable")),
                }
            } else {
                None
            };
            if let Some(count) = ahead.filter(|&count| count <= WORK_MAX_COMMITS_AHEAD) {
                count
            } else {
                // A saturated walk may stop before visiting a left-side
                // commit. A failed walk also leaves ancestry undetermined.
                let ancestor = match self
                    .run(
                        root,
                        &["merge-base", "--is-ancestor", base, head],
                        overrides,
                        &[],
                        read_deadline,
                    )
                    .await
                {
                    Ok(output) => output,
                    Err(error) if error.code == ErrorCode::GitLeafFenceUnavailable => {
                        return Err(error);
                    }
                    Err(_) => return Ok(unavailable("git_unavailable")),
                };
                let reason = if ancestor.code != 0 {
                    "diverged_from_base"
                } else if ahead.is_some() {
                    "cap_exceeded"
                } else {
                    "git_unavailable"
                };
                return Ok(unavailable(reason));
            }
        };
        let diff_out = match self
            .run(
                root,
                &[
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--numstat",
                    "--no-renames",
                    "-z",
                    base,
                    "--",
                ],
                overrides,
                &[],
                read_deadline,
            )
            .await
        {
            Ok(output) if output.code == 0 => output,
            Err(error) if error.code == ErrorCode::GitLeafFenceUnavailable => return Err(error),
            _ => {
                return Ok(unavailable_work(
                    "git_unavailable",
                    Some(dirty_digest),
                    !dirty.is_empty() || commits_ahead > 0,
                ));
            }
        };
        let mut changed_paths = BTreeSet::new();
        let mut insertions = 0_u64;
        let mut deletions = 0_u64;
        let mut diff_hasher = Sha256::new();
        let records = match nul_records(&diff_out.stdout) {
            Ok(records) => records,
            Err(_) => {
                return Ok(unavailable_work(
                    "git_unavailable",
                    Some(dirty_digest),
                    !dirty.is_empty() || commits_ahead > 0,
                ));
            }
        };
        for record in records {
            let mut parts = record.splitn(3, '\t');
            let (Some(added), Some(removed), Some(raw_path)) =
                (parts.next(), parts.next(), parts.next())
            else {
                return Ok(unavailable_work(
                    "git_unavailable",
                    Some(dirty_digest),
                    !dirty.is_empty() || commits_ahead > 0,
                ));
            };
            let Ok(path) = git_path(raw_path) else {
                return Ok(unavailable_work(
                    "git_unavailable",
                    Some(dirty_digest),
                    !dirty.is_empty() || commits_ahead > 0,
                ));
            };
            changed_paths.insert(path.clone());
            if added != "-" {
                let Ok(value) = added.parse::<u64>() else {
                    return Ok(unavailable_work(
                        "git_unavailable",
                        Some(dirty_digest),
                        true,
                    ));
                };
                insertions = insertions.saturating_add(value);
            }
            if removed != "-" {
                let Ok(value) = removed.parse::<u64>() else {
                    return Ok(unavailable_work(
                        "git_unavailable",
                        Some(dirty_digest),
                        true,
                    ));
                };
                deletions = deletions.saturating_add(value);
            }
            hash_digest_part(&mut diff_hasher, b"diff");
            hash_digest_part(&mut diff_hasher, path.as_bytes());
            hash_digest_part(&mut diff_hasher, added.as_bytes());
            hash_digest_part(&mut diff_hasher, removed.as_bytes());
        }
        for (path, lines) in untracked_lines {
            if !changed_paths.contains(&path) {
                changed_paths.insert(path.clone());
                insertions = insertions.saturating_add(lines);
                hash_digest_part(&mut diff_hasher, b"untracked");
                hash_digest_part(&mut diff_hasher, path.as_bytes());
                hash_digest_part(&mut diff_hasher, &lines.to_le_bytes());
            }
        }
        let files_changed = changed_paths.len() as u64;
        let diff_digest = hex_digest(diff_hasher.finalize().as_slice());
        Ok(GitWorkProbe {
            available: true,
            error: None,
            commits_ahead: Some(commits_ahead),
            files_changed: Some(files_changed),
            insertions: Some(insertions),
            deletions: Some(deletions),
            diff_digest: Some(diff_digest),
            dirty_digest: Some(dirty_digest),
            has_changes: files_changed > 0 || !dirty.is_empty(),
        })
    }

    async fn require_exact_root(
        &self,
        root: &Path,
        overrides: &[(String, String)],
        deadline: Instant,
    ) -> Result<()> {
        let top = self
            .checked(
                root,
                &["rev-parse", "--path-format=absolute", "--show-toplevel"],
                overrides,
                &[],
                deadline,
            )
            .await?;
        let top = std::str::from_utf8(&top).map_err(|_| unavailable("Git root is not UTF-8"))?;
        // rev-parse adds exactly one record terminator; do not trim valid spaces.
        let top = top
            .strip_suffix('\n')
            .ok_or_else(|| unavailable("Git root omitted its terminator"))?;
        if canonical_root(top)? != root {
            return Err(unavailable("workspace must be the exact Git worktree root"));
        }
        Ok(())
    }

    /// Take a fresh, stable Git snapshot and derive the shared event facts.
    pub(crate) async fn capture_worktree(
        &self,
        workspace: &str,
        base_oid: &str,
        now: i64,
    ) -> Result<WorktreeCapture> {
        if !is_git_oid(base_oid) {
            return Err(unavailable("workspace base is unavailable"));
        }
        let snapshot = self
            .probe(workspace, None, Some(base_oid), &[], now)
            .await?;
        let capture = worktree_capture_from_snapshot(&snapshot)?;
        if self.work_fingerprint(workspace).await? != capture.fingerprint {
            return Err(unavailable("workspace changed during completion capture"));
        }
        Ok(capture)
    }
    /// A Goal's no-progress fingerprint, read now: HEAD and the monitor's
    /// content `dirty_digest` over the dirty set. A read past the monitor's
    /// caps or of a workspace that is not an exact Git root fails.
    pub(crate) async fn work_fingerprint(&self, workspace: &str) -> Result<String> {
        self.work_observation(workspace).await?.fingerprint
    }

    /// Capture the Task detector's F component from the bounded Git pipeline.
    ///
    /// The digest includes only the HEAD tree identity and the dirty-content
    /// digest produced by the status/content pipeline.  Commit metadata such
    /// as branch names and messages is intentionally excluded, and so is the
    /// generated task card, which the done cleanliness check also ignores; a
    /// clean submitted tree then has the CheckRun fingerprint.  An unborn
    /// HEAD is incomplete evidence, while readback failures remain errors so
    /// callers can retry instead of treating them as progress.
    pub(crate) async fn task_turn_fingerprint(&self, root: &Path) -> Result<Option<String>> {
        let workspace = root
            .to_str()
            .ok_or_else(|| unavailable("workspace is not UTF-8"))?;
        let root = canonical_root(workspace)?;
        let deadline = Instant::now() + PROBE_TIME;
        let overrides = self.safe_overrides(&root, deadline).await?;
        self.require_exact_root(&root, &overrides, deadline).await?;
        let (status, dirty_result) = self
            .bounded_status_dirty(&root, &overrides, deadline, true)
            .await?;
        let dirty_digest = dirty_result?;
        let Some(head) = status.head.as_deref() else {
            return Ok(None);
        };
        let tree = self
            .checked(
                &root,
                &["rev-parse", "--verify", "--end-of-options", "HEAD^{tree}"],
                &overrides,
                &[],
                deadline,
            )
            .await?;
        let tree = std::str::from_utf8(&tree)
            .map_err(|_| unavailable("Git HEAD tree is not UTF-8"))?
            .strip_suffix('\n')
            .ok_or_else(|| unavailable("Git HEAD tree omitted its terminator"))?;
        if !is_git_oid(tree) {
            return Err(unavailable("Git HEAD tree is malformed"));
        }
        let (final_status, final_dirty_result) = self
            .bounded_status_dirty(&root, &overrides, deadline, true)
            .await?;
        let final_dirty_digest = final_dirty_result?;
        if final_status.head.as_deref() != Some(head)
            || final_status.dirty != status.dirty
            || final_dirty_digest != dirty_digest
        {
            return Err(unavailable(
                "Git worktree changed during Task fingerprint capture",
            ));
        }
        Ok(Some(work_fingerprint_from_parts(Some(tree), &dirty_digest)))
    }

    /// A failed content digest leaves the successful status facts available.
    pub(crate) async fn work_observation(&self, workspace: &str) -> Result<WorkObservation> {
        let root = canonical_root(workspace)?;
        let deadline = Instant::now() + PROBE_TIME;
        let overrides = self.safe_overrides(&root, deadline).await?;
        self.require_exact_root(&root, &overrides, deadline).await?;
        let (status, dirty_result) = self
            .bounded_status_dirty(&root, &overrides, deadline, false)
            .await?;
        let fingerprint = dirty_result
            .map(|dirty_digest| work_fingerprint_from_parts(status.head.as_deref(), &dirty_digest));
        Ok(WorkObservation { fingerprint })
    }

    async fn bounded_status_dirty(
        &self,
        root: &Path,
        overrides: &[(String, String)],
        deadline: Instant,
        skip_task_card: bool,
    ) -> Result<(Status, Result<String>)> {
        let (status, _) = self
            .status_snapshot(
                root,
                &status_args("--untracked-files=all"),
                overrides,
                deadline,
            )
            .await?;
        let dirty: Vec<_> = status
            .dirty
            .iter()
            .filter(|entry| {
                !(skip_task_card && entry.original_path.is_none() && is_task_card(&entry.path))
            })
            .cloned()
            .collect();
        let dirty_digest = dirty_worktree_digest(root, &dirty, &status.staged_index, deadline)
            .map(|(digest, _)| digest)
            .map_err(|reason| unavailable(&format!("workspace content digest: {reason}")));
        Ok((status, dirty_digest))
    }

    /// HEAD and the changed paths of a Task checkout.
    pub(crate) async fn scope_state(&self, workspace: &str) -> Result<ScopeState> {
        let root = canonical_root(workspace)?;
        let deadline = Instant::now() + PROBE_TIME;
        let overrides = self.safe_overrides(&root, deadline).await?;
        self.require_exact_root(&root, &overrides, deadline).await?;
        let (status, _) = self
            .status_snapshot(&root, SCOPE_STATUS_ARGS, &overrides, deadline)
            .await?;
        let mut changed = BTreeSet::new();
        for entry in status.dirty {
            changed.extend(entry.original_path);
            changed.insert(entry.path);
        }
        Ok(ScopeState {
            root,
            head: status.head,
            changed,
        })
    }

    pub(crate) async fn diff_output(
        &self,
        root: &Path,
        binding: GitBinding<'_>,
        base: &str,
        paths: &[&str],
    ) -> Result<(Vec<u8>, bool)> {
        let mut args = vec![
            "diff",
            "--raw",
            "-z",
            "--patch",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--find-renames",
            "--no-relative",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--submodule=short",
            "--unified=3",
            base,
            "--",
        ];
        // The common builder enables literal pathspecs before the subcommand.
        args.extend_from_slice(paths);
        let deadline = Instant::now() + Duration::from_secs(5);
        // The command cannot spawn even when repository config changes between
        // binding and execution. The leaf capture refuses Git diagnostics.
        let command = self.build_command(
            root,
            &args,
            &[("core.quotepath".to_owned(), "false".to_owned())],
            Some(binding),
        )?;
        let (status, bytes) =
            Self::capture_git_status(command, &[], deadline, false, |stdout| async move {
                let mut bytes = Vec::new();
                stdout
                    .take((OUTPUT_BYTES + 1) as u64)
                    .read_to_end(&mut bytes)
                    .await
                    .map_err(|_| unavailable("Git diff output could not be read"))?;
                Ok(bytes)
            })
            .await?;
        let truncated = bytes.len() > OUTPUT_BYTES;
        if !(status.success()
            || truncated && (status.code().is_some() || git_stdout_broken_pipe(status)))
        {
            return Err(unavailable("Git could not read the workspace diff"));
        }
        Ok((bytes, truncated))
    }

    /// The patch of a workspace against the supplied base or HEAD.
    pub(crate) async fn patch_read(
        &self,
        workspace: &str,
        base: Option<&str>,
    ) -> Result<PatchRead> {
        let root = canonical_root(workspace)?;
        let deadline = Instant::now() + PROBE_TIME;
        // rev-parse uses no filters or aliases. Resolve the root and the
        // overrides concurrently before starting the status and diff reads.
        let (overrides, exact_root) = tokio::join!(
            self.safe_overrides(&root, deadline),
            self.require_exact_root(&root, &[], deadline),
        );
        let overrides = overrides?;
        exact_root?;
        let base = base.filter(|oid| is_git_oid(oid)).map(ToOwned::to_owned);
        let status_read = self.status_snapshot(&root, SCOPE_STATUS_ARGS, &overrides, deadline);
        let (snapshot, prefetched_patch) = if let Some(from) = base.as_deref() {
            let (status, patch) = tokio::join!(
                status_read,
                self.read_tracked_patch(&root, from, &overrides, deadline),
            );
            (status?, Some(patch))
        } else {
            (status_read.await?, None)
        };
        let (status, _) = snapshot;
        let untracked = status
            .dirty
            .iter()
            .filter(|entry| entry.status == "??")
            .map(|entry| entry.path.clone())
            .collect();
        let from = base
            .clone()
            .or_else(|| status.head.clone())
            .ok_or_else(|| unavailable("the patch needs a base commit or a HEAD"))?;
        let (diff, complete) = match prefetched_patch {
            Some(patch) => patch?,
            None => {
                self.read_tracked_patch(&root, &from, &overrides, deadline)
                    .await?
            }
        };
        Ok(PatchRead {
            root,
            base,
            head: status.head,
            diff,
            untracked,
            complete,
        })
    }

    async fn read_tracked_patch(
        &self,
        root: &Path,
        from: &str,
        overrides: &[(String, String)],
        deadline: Instant,
    ) -> Result<(String, bool)> {
        // Non-ASCII paths stay readable instead of octal-quoted.
        let mut overrides = overrides.to_vec();
        overrides.push(("core.quotepath".to_owned(), "false".to_owned()));
        let (diff, complete) = match self
            .run(
                root,
                &[
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-color",
                    "--no-renames",
                    "-U0",
                    from,
                    "--",
                ],
                &overrides,
                &[],
                deadline,
            )
            .await
        {
            Ok(output) if output.code == 0 => {
                (String::from_utf8_lossy(&output.stdout).into_owned(), true)
            }
            Ok(_) => return Err(unavailable("Git could not diff the patch")),
            Err(error) if error.code == ErrorCode::GitLeafFenceUnavailable => return Err(error),
            Err(_) => (String::new(), false),
        };
        let mut diff = diff;
        if !complete {
            // Over the bound: keep the changed paths so the digest still
            // names every file and package.
            // Even the name list may exceed the bound: then no paths.
            if let Ok(names) = self
                .checked(
                    root,
                    &["diff", "--name-only", "--no-renames", "-z", from, "--"],
                    &overrides,
                    &[],
                    deadline,
                )
                .await
            {
                for path in parse_paths(&names)? {
                    diff.push_str(&format!("diff --git a/{path} b/{path}\n"));
                }
            }
        }
        Ok((diff, complete))
    }

    /// Paths whose content differs between two commits of a Goal's workspace.
    pub(crate) async fn scope_committed(
        &self,
        root: &Path,
        base: &str,
        head: &str,
    ) -> Result<Vec<String>> {
        let deadline = Instant::now() + PROBE_TIME;
        let overrides = self.safe_overrides(root, deadline).await?;
        match self
            .committed_paths(root, Some(base), Some(head), &overrides, deadline)
            .await?
        {
            (paths, true) => Ok(paths),
            (_, false) => Err(unavailable(
                "Git could not compare the starting commit with HEAD",
            )),
        }
    }

    /// Read actual workspace identity without masking it with frozen bindings.
    pub(crate) async fn workspace_command(
        &self,
        root: &Path,
        args: &[&str],
        deadline: Instant,
    ) -> Result<Captured> {
        if is_metadata_read(args) {
            return self.run(root, args, &[], &[], deadline).await;
        }
        let overrides = self.safe_overrides(root, deadline).await?;
        self.run(root, args, &overrides, &[], deadline).await
    }

    /// Return path evidence only when the exact retained object carries the
    /// expected Task and generation trailers in the registered repository.
    pub(crate) async fn task_commit_attribution(
        &self,
        root: &Path,
        common_dir: &Path,
        oid: &str,
        task: &str,
        generation: i64,
        deadline: Instant,
    ) -> Result<Option<(GitCommit, bool)>> {
        if !is_git_oid(oid) || generation <= 0 || task.trim().is_empty() {
            return Ok(None);
        }
        let common_dir_output = self
            .workspace_command(root, &["rev-parse", "--git-common-dir"], deadline)
            .await?;
        if common_dir_output.code != 0 {
            return Ok(None);
        }
        let reported = String::from_utf8(common_dir_output.stdout)
            .map_err(|_| unavailable("Git common directory is not UTF-8"))?;
        let reported = PathBuf::from(reported.trim());
        let reported = if reported.is_absolute() {
            reported
        } else {
            root.join(reported)
        };
        let (Ok(reported), Ok(expected)) =
            (fs::canonicalize(reported), fs::canonicalize(common_dir))
        else {
            return Ok(None);
        };
        if reported != expected {
            return Ok(None);
        }
        let binding = GitBinding {
            git_dir: &expected,
            common_dir: &expected,
        };
        let headers = self
            .workspace_command_bound(
                root,
                &[
                    "show",
                    "-s",
                    "--format=%H%x00%(trailers:only,unfold)",
                    "--no-show-signature",
                    oid,
                    "--",
                ],
                binding,
                deadline,
            )
            .await?;
        if headers.code != 0 {
            return Ok(None);
        }
        let headers = std::str::from_utf8(&headers.stdout)
            .map_err(|_| unavailable("Git commit trailers are not UTF-8"))?;
        let Some((actual_oid, trailers)) = headers.split_once('\0') else {
            return Ok(None);
        };
        let has_exact_trailer = |name: &str, expected: &str| {
            // Git treats trailer keys case-insensitively, including duplicates.
            let mut matching = trailers.lines().filter(|line| {
                line.split_once(':')
                    .is_some_and(|(key, _)| key.eq_ignore_ascii_case(name))
            });
            matching.next() == Some(expected) && matching.next().is_none()
        };
        if actual_oid != oid
            || !has_exact_trailer("Swarm-Task", &format!("Swarm-Task: {task}"))
            || !has_exact_trailer("Swarm-Gen", &format!("Swarm-Gen: {generation}"))
        {
            return Ok(None);
        }
        let paths = self
            .workspace_command_bound(
                root,
                &[
                    "diff-tree",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-commit-id",
                    "--name-only",
                    "-z",
                    "-r",
                    "-m",
                    "--root",
                    "--no-renames",
                    oid,
                    "--",
                ],
                binding,
                deadline,
            )
            .await?;
        if paths.code != 0 {
            return Ok(None);
        }
        let mut paths = parse_paths(&paths.stdout)?
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let truncated = paths.len() > MAX_WHO_PATHS;
        paths.truncate(MAX_WHO_PATHS);
        Ok(Some((
            GitCommit {
                oid: oid.to_owned(),
                paths,
            },
            truncated,
        )))
    }

    /// Collect the daemon-owned bare repository under its exclusive write lane.
    pub(crate) async fn gc_private_repository(&self, root: &Path, deadline: Instant) -> Result<()> {
        let overrides = self.safe_overrides(root, deadline).await?;
        let command = self.build_command(
            root,
            &["gc", "--quiet", "--no-detach", "--prune=now"],
            &overrides,
            None,
        )?;
        let (code, _) = Self::capture_git_with_helpers(command, &[], deadline, true, |stdout| {
            bounded_read(stdout, OUTPUT_BYTES)
        })
        .await?;
        if code != 0 {
            return Err(unavailable("private Git garbage collection failed"));
        }
        Ok(())
    }

    /// Read exactly the already-sized blob, under the caller's byte
    /// limit rather than the status command's smaller output limit.
    pub(crate) async fn workspace_blob(
        &self,
        root: &Path,
        oid: &str,
        bytes: usize,
        deadline: Instant,
    ) -> Result<Vec<u8>> {
        if !eliot_core::api::is_git_oid(oid) {
            return Err(unavailable("Git blob identity is invalid"));
        }
        let overrides = self.safe_overrides(root, deadline).await?;
        let command = self.build_command(root, &["cat-file", "blob", oid], &overrides, None)?;
        let (code, content) =
            Self::capture_git(command, &[], deadline, |stdout| bounded_read(stdout, bytes)).await?;
        if code != 0 || content.len() != bytes {
            return Err(unavailable("Git blob readback differs from its bound size"));
        }
        Ok(content)
    }

    /// Read a complete NUL-delimited path listing under the shared listing
    /// bounds. Each path is validated before it is retained for cleanup.
    pub(crate) async fn workspace_path_listing(
        &self,
        root: &Path,
        args: &[&str],
        deadline: Instant,
    ) -> Result<BTreeSet<String>> {
        if args.first() != Some(&"ls-files") || !args.contains(&"-z") {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workspace path listing requires git ls-files -z",
            ));
        }
        self.read_path_listing(root, args, None, deadline).await
    }

    #[cfg(windows)]
    pub(crate) async fn tracked_workspace_paths(
        &self,
        root: &Path,
        binding: GitBinding<'_>,
        head: &str,
        deadline: Instant,
    ) -> Result<BTreeSet<String>> {
        let mut tracked = self
            .read_path_listing(
                root,
                &["ls-files", "--cached", "-z"],
                Some(binding),
                deadline,
            )
            .await?;
        tracked.extend(
            self.read_path_listing(
                root,
                &["ls-tree", "-r", "--name-only", "-z", head],
                Some(binding),
                deadline,
            )
            .await?,
        );
        Ok(tracked)
    }

    async fn read_path_listing(
        &self,
        root: &Path,
        args: &[&str],
        binding: Option<GitBinding<'_>>,
        deadline: Instant,
    ) -> Result<BTreeSet<String>> {
        let overrides = self.safe_overrides(root, deadline).await?;
        let command = self.build_command(root, args, &overrides, binding)?;
        let (code, paths) = Self::capture_git(command, &[], deadline, read_path_listing).await?;
        if code != 0 {
            return Err(unavailable("Git path listing failed"));
        }
        Ok(paths)
    }

    /// Run one local plumbing command that reads `input` on stdin.
    pub(crate) async fn workspace_input_command(
        &self,
        root: &Path,
        args: &[&str],
        input: &[u8],
        deadline: Instant,
    ) -> Result<Captured> {
        let overrides = self.safe_overrides(root, deadline).await?;
        self.run(root, args, &overrides, input, deadline).await
    }

    /// Read task ref metadata in the private work-truth repository.
    pub(crate) async fn work_truth_task_refs(
        &self,
        root: &Path,
        deadline: Instant,
    ) -> Result<Vec<u8>> {
        let overrides = self.safe_overrides(root, deadline).await?;
        let command = self.build_command(
            root,
            &[
                "for-each-ref",
                "--format=%(refname)%09%(objectname)%09%(objecttype)%09%(symref)%09%(contents:lines=2)%00",
                "refs/eliot/tasks/",
            ],
            &overrides,
            None,
        )?;
        let (code, output) = Self::capture_git(command, &[], deadline, |stdout| {
            bounded_read(stdout, NUL_LISTING_TOTAL_BYTES)
        })
        .await?;
        if code != 0 {
            return Err(unavailable("work-truth task ref inventory failed"));
        }
        Ok(output)
    }

    /// The sanitized configuration for a batch of plumbing commands.
    pub(crate) async fn batch_overrides(
        &self,
        root: &Path,
        deadline: Instant,
    ) -> Result<Vec<(String, String)>> {
        self.safe_overrides(root, deadline).await
    }

    /// One plumbing command of a batch, optionally bound to a private index.
    pub(crate) async fn workspace_input_with(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        index_file: Option<&Path>,
        input: &[u8],
        deadline: Instant,
    ) -> Result<Captured> {
        let command = self.build_command_with_index(root, args, overrides, None, index_file)?;
        let (code, stdout) = Self::capture_git(command, input, deadline, |stdout| {
            bounded_read(stdout, OUTPUT_BYTES)
        })
        .await?;
        Ok(Captured { code, stdout })
    }

    /// Read using one explicitly scoped index file, without inheriting any
    /// caller-provided Git index override.
    pub(crate) async fn workspace_command_with_index(
        &self,
        root: &Path,
        args: &[&str],
        index_file: &Path,
        deadline: Instant,
    ) -> Result<Captured> {
        let overrides = self.safe_overrides(root, deadline).await?;
        let command =
            self.build_command_with_index(root, args, &overrides, None, Some(index_file))?;
        let (code, stdout) = Self::capture_git(command, &[], deadline, |stdout| {
            bounded_read(stdout, OUTPUT_BYTES)
        })
        .await?;
        Ok(Captured { code, stdout })
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This prepares a Git effect command with its private index binding."
    )]
    pub(crate) async fn prepare_workspace_effect_with_index(
        &self,
        root: &Path,
        args: &[&str],
        index_file: &Path,
        deadline: Instant,
    ) -> Result<Command> {
        let overrides = self.safe_overrides(root, deadline).await?;
        if Instant::now() >= deadline {
            return Err(unavailable("Git effect preparation deadline elapsed"));
        }
        self.build_command_with_index(root, args, &overrides, None, Some(index_file))
    }

    /// Read from the captured Git repository binding, even if the checkout's
    /// `.git` pointer changes after identity was established.
    pub(crate) async fn workspace_command_bound(
        &self,
        root: &Path,
        args: &[&str],
        binding: GitBinding<'_>,
        deadline: Instant,
    ) -> Result<Captured> {
        let overrides = self
            .safe_overrides_for(root, deadline, Some(binding))
            .await?;
        if Instant::now() >= deadline {
            return Err(unavailable(
                "bound workspace command preparation deadline elapsed",
            ));
        }
        self.run_scoped(root, args, &overrides, &[], deadline, Some(binding))
            .await
    }

    /// These built-in metadata reads do not run filters, aliases, or merge
    /// drivers. Use the ordinary owned leaf and deadlines without inventorying
    /// executable configuration for each repository and checkout.
    pub(crate) async fn project_git_metadata(
        &self,
        root: &Path,
        args: &[&str],
        binding: Option<GitBinding<'_>>,
        deadline: Instant,
    ) -> Result<Captured> {
        if !is_metadata_read(args) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "unsupported project Git metadata read",
            ));
        }
        self.run_scoped(root, args, &[], &[], deadline, binding)
            .await
    }

    /// Run merge-tree with output objects confined to the private view.
    pub(crate) async fn preview_merge(
        &self,
        view: &Path,
        upstream: &str,
        head: &str,
        deadline: Instant,
    ) -> Result<Captured> {
        let args = [
            "merge-tree",
            "--write-tree",
            "--name-only",
            "-z",
            "--",
            upstream,
            head,
        ];
        let mut command = self.build_command(
            view,
            &args,
            &[],
            Some(GitBinding {
                git_dir: view,
                common_dir: view,
            }),
        )?;
        command
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env(
                "GIT_CONFIG_GLOBAL",
                git_path_argument(&view.join(".eliot-empty-global"))?,
            )
            .env("GIT_ATTR_NOSYSTEM", "1");
        let (code, stdout) = Self::capture_git(command, &[], deadline, |stdout| {
            bounded_read(stdout, OUTPUT_BYTES)
        })
        .await?;
        Ok(Captured { code, stdout })
    }

    /// Build, but never execute, an explicitly authorized workspace mutation.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares one authorized workspace Git command."
    )]
    pub(crate) async fn prepare_workspace_command(
        &self,
        root: &Path,
        args: &[&str],
        binding: GitBinding<'_>,
        deadline: Instant,
    ) -> Result<Command> {
        let overrides = self
            .safe_overrides_for(root, deadline, Some(binding))
            .await?;
        if Instant::now() >= deadline {
            return Err(unavailable(
                "workspace command preparation deadline elapsed",
            ));
        }
        self.build_command(root, args, &overrides, Some(binding))
    }

    /// Prepare a workspace mutation with executable Git configuration disabled
    /// for both the command checkout and every checkout whose configuration Git
    /// may consult while performing the mutation.
    #[expect(
        clippy::disallowed_types,
        reason = "This prepares workspace Git with executable config disabled for all roots."
    )]
    pub(crate) async fn prepare_workspace_command_with_config_roots(
        &self,
        root: &Path,
        args: &[&str],
        binding: GitBinding<'_>,
        additional_roots: &[&Path],
        deadline: Instant,
    ) -> Result<Command> {
        let overrides = self
            .workspace_overrides(root, Some(binding), additional_roots, deadline)
            .await?;
        if Instant::now() >= deadline {
            return Err(unavailable(
                "workspace command preparation deadline elapsed",
            ));
        }
        self.build_command(root, args, &overrides, Some(binding))
    }

    async fn workspace_overrides(
        &self,
        root: &Path,
        binding: Option<GitBinding<'_>>,
        additional_roots: &[&Path],
        deadline: Instant,
    ) -> Result<Vec<(String, String)>> {
        let mut merged = BTreeMap::new();
        for (config_root, config_binding) in std::iter::once((root, binding))
            .chain(additional_roots.iter().map(|path| (*path, None)))
        {
            for (key, value) in self
                .safe_overrides_for(config_root, deadline, config_binding)
                .await?
            {
                merged.insert(key, value);
            }
        }
        if merged.len() > CONFIG_PAIRS
            || merged
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>()
                > CONFIG_BYTES
        {
            return Err(unavailable(
                "Git executable configuration exceeds the observation bound",
            ));
        }
        Ok(merged.into_iter().collect())
    }

    async fn checked(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        input: &[u8],
        deadline: Instant,
    ) -> Result<Vec<u8>> {
        let output = self.run(root, args, overrides, input, deadline).await?;
        if output.code != 0 {
            return Err(unavailable("Git local readback failed"));
        }
        Ok(output.stdout)
    }

    /// Stream one `git status --porcelain=v2 -z` capture into its parsed
    /// form plus the SHA-256 of the exact raw byte stream, which stability
    /// checks compare instead of the bytes. No record-count or byte cap:
    /// only the shared capture deadline bounds the read, so large
    /// workspaces stay observable instead of refusing their check.
    async fn status_snapshot(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        deadline: Instant,
    ) -> Result<(Status, [u8; 32])> {
        let command = self.build_command(root, args, overrides, None)?;
        let (code, snapshot) = Self::capture_git(command, &[], deadline, |stdout| async move {
            parse_status_stream(stdout).await
        })
        .await?;
        if code != 0 {
            return Err(unavailable("Git local readback failed"));
        }
        Ok(snapshot)
    }

    async fn run(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        input: &[u8],
        deadline: Instant,
    ) -> Result<Captured> {
        self.run_scoped(root, args, overrides, input, deadline, None)
            .await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This builds the configured Git command for monitored workspace work."
    )]
    fn build_command(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        binding: Option<GitBinding<'_>>,
    ) -> Result<Command> {
        self.build_command_with_index(root, args, overrides, binding, None)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This builds the Git command with the workspace index and explicit environment."
    )]
    fn build_command_with_index(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        binding: Option<GitBinding<'_>>,
        index_file: Option<&Path>,
    ) -> Result<Command> {
        #[expect(
            clippy::disallowed_methods,
            reason = "This statement constructs a process owned by this module."
        )]
        let mut command = Command::new(&self.program);
        command.current_dir(root).env_clear();
        if let Some(binding) = binding {
            command
                .env("GIT_DIR", git_path_argument(binding.git_dir)?)
                .env("GIT_COMMON_DIR", git_path_argument(binding.common_dir)?)
                .env("GIT_WORK_TREE", git_path_argument(root)?);
        }
        if let Some(index_file) = index_file {
            command.env("GIT_INDEX_FILE", git_path_argument(index_file)?);
        }
        // Only the executable's trusted directory is searched by Git's own helpers.
        let executable_dir = self
            .program
            .parent()
            .ok_or_else(|| unavailable("Git executable has no absolute parent"))?;
        command.env("PATH", git_path_argument(executable_dir)?);
        // Preserve normal ignore/normalization configuration, but never inherit
        // GIT_* routing, execution, trace, index, or configuration overrides.
        for name in [
            "SystemRoot",
            "WINDIR",
            "TEMP",
            "TMP",
            "HOME",
            "USERPROFILE",
            "HOMEDRIVE",
            "HOMEPATH",
            "XDG_CONFIG_HOME",
        ] {
            if let Some(value) = env::var_os(name) {
                command.env(name, value);
            }
        }
        for (name, value) in [
            ("GIT_OPTIONAL_LOCKS", "0"),
            ("GIT_NO_LAZY_FETCH", "1"),
            ("GIT_NO_REPLACE_OBJECTS", "1"),
            ("GIT_TERMINAL_PROMPT", "0"),
            ("GIT_ASKPASS", ""),
            ("SSH_ASKPASS", ""),
            ("GIT_EDITOR", ""),
            ("GIT_SEQUENCE_EDITOR", ""),
            ("GIT_PAGER", ""),
            ("PAGER", ""),
            ("GIT_EXTERNAL_DIFF", ""),
            ("GIT_ALLOW_PROTOCOL", ""),
            ("GIT_PROTOCOL_FROM_USER", "0"),
            ("LC_ALL", "C"),
        ] {
            command.env(name, value);
        }
        // Environment key/value pairs avoid -c's ambiguous '=' split in driver names.
        command.env("GIT_CONFIG_COUNT", overrides.len().to_string());
        for (index, (key, value)) in overrides.iter().enumerate() {
            command.env(format!("GIT_CONFIG_KEY_{index}"), key);
            command.env(format!("GIT_CONFIG_VALUE_{index}"), value);
        }
        command.args(["--no-pager", "--no-optional-locks"]);
        // check-ignore --stdin -z consumes pathnames and rejects literal
        // pathspec magic. env_clear above also removes inherited pathspec flags.
        // The cache probe uses a fixed built-in glob. All caller-supplied
        // paths still use literal pathspecs.
        if args.first() != Some(&"check-ignore")
            && args != WORKTREE_CACHE_TAG_ARGS
            && args != WORKTREE_IGNORED_CACHE_TAG_ARGS
        {
            command
                .arg("--literal-pathspecs")
                .env("GIT_LITERAL_PATHSPECS", "1");
        }
        for (key, value) in [
            ("core.fsmonitor", "false"),
            ("core.preloadIndex", "false"),
            ("index.threads", "1"),
            ("checkout.workers", "1"),
            ("core.hooksPath", null_device()),
            ("core.untrackedCache", "false"),
            ("submodule.recurse", "false"),
            ("protocol.allow", "never"),
            ("log.showSignature", "false"),
            ("core.alternateRefsCommand", ""),
            ("gc.auto", "0"),
            ("maintenance.auto", "false"),
            ("color.ui", "false"),
            // Under core.autocrlf a dirty LF file makes Git warn on stderr,
            // which the leaf fence reads as a failure. safecrlf only checks
            // index check-ins, which no command built here performs.
            ("core.safecrlf", "false"),
        ] {
            command.arg("-c").arg(format!("{key}={value}"));
        }
        // A status read can otherwise omit a tracked long path while Git
        // exits successfully with a warning. Use the same path support for
        // observation and the later worktree mutation.
        #[cfg(windows)]
        command.args(["-c", "core.longpaths=true"]);
        command
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok(command)
    }

    async fn run_scoped(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        input: &[u8],
        deadline: Instant,
        binding: Option<GitBinding<'_>>,
    ) -> Result<Captured> {
        let command = self.build_command(root, args, overrides, binding)?;
        let (code, stdout) = Self::capture_git(command, input, deadline, |stdout| {
            bounded_read(stdout, OUTPUT_BYTES)
        })
        .await?;
        Ok(Captured { code, stdout })
    }
    #[expect(
        clippy::disallowed_types,
        reason = "This capture path takes ownership of the prepared Git child command."
    )]
    async fn capture_git<T, F: Future<Output = Result<T>>>(
        command: Command,
        input: &[u8],
        deadline: Instant,
        read_stdout: impl FnOnce(ChildStdout) -> F,
    ) -> Result<(i32, T)> {
        Self::capture_git_with_helpers(command, input, deadline, false, read_stdout).await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This capture path takes ownership of the prepared Git child command."
    )]
    async fn capture_git_with_helpers<T, F: Future<Output = Result<T>>>(
        command: Command,
        input: &[u8],
        deadline: Instant,
        allow_helpers: bool,
        read_stdout: impl FnOnce(ChildStdout) -> F,
    ) -> Result<(i32, T)> {
        let (status, stdout) =
            Self::capture_git_status(command, input, deadline, allow_helpers, read_stdout).await?;
        Ok((git_exit_code(status)?, stdout))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This capture path takes ownership of the prepared Git child command."
    )]
    async fn capture_git_status<T, F: Future<Output = Result<T>>>(
        command: Command,
        input: &[u8],
        deadline: Instant,
        allow_helpers: bool,
        read_stdout: impl FnOnce(ChildStdout) -> F,
    ) -> Result<(ExitStatus, T)> {
        if Instant::now() >= deadline {
            return Err(unavailable("Git observation deadline elapsed"));
        }
        let child = if allow_helpers {
            OwnedChild::spawn(command)?
        } else {
            OwnedChild::spawn_leaf(command).map_err(|error| {
                if error.code == ErrorCode::Unavailable {
                    Error::new(ErrorCode::GitLeafFenceUnavailable, *error.message)
                } else {
                    error
                }
            })?
        };
        Box::pin(Self::capture_git_child(child, input, deadline, read_stdout))
            .await
            .map_err(|error| {
                if error.code == ErrorCode::GitCleanupUnconfirmed {
                    unavailable(&error.message)
                } else {
                    error
                }
            })
    }

    async fn capture_git_child<T, F: Future<Output = Result<T>>>(
        mut child: OwnedChild,
        input: &[u8],
        deadline: Instant,
        read_stdout: impl FnOnce(ChildStdout) -> F,
    ) -> Result<(ExitStatus, T)> {
        let result = {
            let capture = async {
                let stdout = child
                    .take_stdout()
                    .ok_or_else(|| unavailable("Git stdout is unavailable"))?;
                let stderr = child
                    .take_stderr()
                    .ok_or_else(|| unavailable("Git stderr is unavailable"))?;
                let mut stdin = child
                    .take_stdin()
                    .ok_or_else(|| unavailable("Git stdin is unavailable"))?;
                let write = async move {
                    if !input.is_empty() {
                        stdin
                            .write_all(input)
                            .await
                            .map_err(|_| unavailable("Git stdin failed"))?;
                    }
                    stdin
                        .shutdown()
                        .await
                        .map_err(|_| unavailable("Git stdin close failed"))?;
                    drop(stdin);
                    Ok::<_, Error>(())
                };
                let (stdout, stderr, (), status) = tokio::try_join!(
                    read_stdout(stdout),
                    bounded_read(stderr, STDERR_BYTES),
                    write,
                    child.wait(),
                )?;
                // Optional filters may swallow a denied child spawn and return
                // success. Never turn their diagnostics into a successful poll.
                // Retain neither the diagnostic text nor possible command secrets.
                if matches!(status.code(), Some(0 | 1)) && !stderr.is_empty() {
                    return Err(unavailable(
                        "Git emitted diagnostics under the leaf process fence",
                    ));
                }
                Ok::<_, Error>((status, stdout))
            };
            timeout_at(deadline, capture).await
        };
        // On timeout/cap/error, stop only this owned family and bound cleanup.
        // wait() remains leader-only; Windows separately confirms its Job empty.
        let _ = child.terminate();
        let cleanup = Instant::now() + CLEANUP_TIME;
        if !matches!(timeout_at(cleanup, child.wait()).await, Ok(Ok(_))) {
            return Err(Error::new(
                ErrorCode::GitCleanupUnconfirmed,
                "Git process cleanup is unconfirmed",
            ));
        }
        #[cfg(windows)]
        if !matches!(
            child
                .wait_family_empty(cleanup.saturating_duration_since(Instant::now()))
                .await,
            Ok(true)
        ) {
            return Err(Error::new(
                ErrorCode::GitCleanupUnconfirmed,
                "Git family cleanup is unconfirmed",
            ));
        }
        result.map_err(|_| unavailable("Git observation timed out"))?
    }
}

fn git_exit_code(status: ExitStatus) -> Result<i32> {
    status
        .code()
        .ok_or_else(|| unavailable("Git exit code is unknown"))
}

#[cfg(unix)]
fn git_stdout_broken_pipe(status: ExitStatus) -> bool {
    use std::os::unix::process::ExitStatusExt;
    status.signal() == Some(libc::SIGPIPE)
}

#[cfg(not(unix))]
fn git_stdout_broken_pipe(_: ExitStatus) -> bool {
    false
}

#[cfg(windows)]
fn resolve_windows_git(program: PathBuf) -> Result<PathBuf> {
    let parent = program
        .parent()
        .ok_or_else(|| unavailable("Git executable has no parent"))?;
    let directory = parent
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    let launcher = directory.eq_ignore_ascii_case("cmd");
    let mut selected = program.clone();
    if (launcher || directory.eq_ignore_ascii_case("bin"))
        && let Some(root) = parent.parent()
    {
        // Git for Windows cmd/bin entry points may be launchers. Resolve a real
        // installed executable once, before any fenced read; never retry a failed
        // command with a launcher, different executable, or weaker custody.
        for architecture in ["ucrt64", "mingw64", "mingw32", "clangarm64"] {
            let native = root.join(architecture).join("bin").join("git.exe");
            if fs::metadata(&native).is_ok_and(|metadata| metadata.is_file()) {
                selected = fs::canonicalize(native)
                    .map_err(|_| unavailable("installed native Git cannot be resolved"))?;
                break;
            }
        }
    }
    if launcher && selected == program {
        return Err(unavailable(
            "Git launcher has no installed native sibling for leaf execution",
        ));
    }
    if !fs::metadata(&selected).is_ok_and(|metadata| metadata.is_file()) {
        return Err(unavailable("resolved Git executable is not a regular file"));
    }
    Ok(selected)
}

async fn bounded_read<R: AsyncRead + Unpin>(mut reader: R, cap: usize) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut buffer = vec![0u8; 8192];
    loop {
        let read = reader
            .read(&mut buffer)
            .await
            .map_err(|_| unavailable("Git capture failed"))?;
        if read == 0 {
            return Ok(output);
        }
        if output.len().saturating_add(read) > cap {
            return Err(unavailable("Git capture exceeds the observation bound"));
        }
        output.extend_from_slice(&buffer[..read]);
    }
}

async fn parse_status_stream(stdout: ChildStdout) -> Result<(Status, [u8; 32])> {
    let mut reader = stdout;
    let mut digest = Sha256::new();
    let mut buffer = vec![0u8; 8192];
    let mut record: Vec<u8> = Vec::new();
    let mut builder = StatusBuilder::new();
    loop {
        let read = reader
            .read(&mut buffer)
            .await
            .map_err(|_| unavailable("Git status read failed"))?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
        for byte in buffer[..read].split_inclusive(|byte| *byte == 0) {
            if let Some(payload) = byte.strip_suffix(&[0]) {
                record.extend_from_slice(payload);
                let text = std::str::from_utf8(&record)
                    .map_err(|_| unavailable("Git output contains non-UTF-8 data"))?;
                if text.is_empty() {
                    return Err(unavailable("Git output contains an empty record"));
                }
                builder.push(text)?;
                record.clear();
            } else {
                record.extend_from_slice(byte);
            }
        }
    }
    if !record.is_empty() {
        return Err(unavailable("Git NUL record is truncated"));
    }
    let status = builder.finish()?;
    Ok((status, digest.finalize().into()))
}

struct StatusBuilder {
    head: Option<String>,
    branch: Option<String>,
    seen_head: bool,
    seen_branch: bool,
    dirty: Vec<GitPathStatus>,
    staged_index: BTreeMap<String, Vec<String>>,
    renamed_from: BTreeSet<String>,
    pending_rename: Option<PendingRename>,
}

struct PendingRename {
    status: String,
    mode_head: String,
    mode_index: String,
    oid_head: String,
    oid_index: String,
    score: String,
    path: String,
}

impl StatusBuilder {
    fn new() -> Self {
        Self {
            head: None,
            branch: None,
            seen_head: false,
            seen_branch: false,
            dirty: Vec::new(),
            staged_index: BTreeMap::new(),
            renamed_from: BTreeSet::new(),
            pending_rename: None,
        }
    }

    fn push(&mut self, record: &str) -> Result<()> {
        if let Some(pending) = self.pending_rename.take() {
            let original = git_path(record)?;
            if pending.score.starts_with('R') {
                self.renamed_from.insert(original.clone());
            }
            let path = git_path(&pending.path)?;
            if pending.mode_head != pending.mode_index || pending.oid_head != pending.oid_index {
                self.staged_index
                    .insert(path.clone(), vec![pending.mode_index, pending.oid_index]);
            }
            self.dirty.push(GitPathStatus {
                path,
                status: pending.status,
                original_path: Some(original),
            });
            return Ok(());
        }
        if let Some(oid) = record.strip_prefix("# branch.oid ") {
            if self.seen_head || (oid != "(initial)" && !is_git_oid(oid)) {
                return Err(unavailable("Git branch header is malformed"));
            }
            self.seen_head = true;
            self.head = (oid != "(initial)").then(|| oid.to_owned());
        } else if let Some(name) = record.strip_prefix("# branch.head ") {
            if self.seen_branch || name.is_empty() {
                return Err(unavailable("Git branch name is malformed"));
            }
            self.seen_branch = true;
            self.branch = (name != "(detached)").then(|| name.to_owned());
        } else if record.starts_with("# ") {
            // Other headers carry no observation facts.
        } else if let Some((kind, path)) = record
            .split_once(' ')
            .filter(|(kind, _)| matches!(*kind, "?" | "!"))
        {
            // Git can report a directory as one opaque untracked or ignored
            // entry. The trailing slash marks its type in porcelain output.
            let path = git_path(path.strip_suffix('/').unwrap_or(path))?;
            if kind == "?" {
                self.dirty.push(GitPathStatus {
                    path,
                    status: "??".to_owned(),
                    original_path: None,
                });
            }
        } else {
            let fields = match record.as_bytes().first() {
                Some(b'1') => 9,
                Some(b'2') => 10,
                Some(b'u') => 11,
                _ => return Err(unavailable("Git status contains an unsupported record")),
            };
            let parts: Vec<_> = record.splitn(fields, ' ').collect();
            if parts.len() != fields
                || !matches!(parts[0], "1" | "2" | "u")
                || parts[1].len() != 2
                || !parts[1].is_ascii()
            {
                return Err(unavailable("Git tracked status is malformed"));
            }
            if parts[2].starts_with('S') || parts[3..fields - 1].contains(&"160000") {
                return Err(unavailable(
                    "Git submodule status is not covered by this local probe",
                ));
            }
            if parts[0] == "2" {
                parts[8]
                    .strip_prefix('R')
                    .or_else(|| parts[8].strip_prefix('C'))
                    .and_then(|score| score.parse::<u8>().ok())
                    .filter(|score| *score <= 100)
                    .ok_or_else(|| unavailable("Git rename/copy score is malformed"))?;
                self.pending_rename = Some(PendingRename {
                    status: parts[1].to_owned(),
                    mode_head: parts[3].to_owned(),
                    mode_index: parts[4].to_owned(),
                    oid_head: parts[6].to_owned(),
                    oid_index: parts[7].to_owned(),
                    score: parts[8].to_owned(),
                    path: parts[9].to_owned(),
                });
                return Ok(());
            }
            let path = git_path(parts[fields - 1])?;
            // Keep the old digest for an index entry identical to HEAD. A
            // staged mode or blob change can change a check that reads Git.
            let index_identity = if parts[0] == "u" {
                Some(
                    [parts[3], parts[4], parts[5], parts[7], parts[8], parts[9]]
                        .into_iter()
                        .map(str::to_owned)
                        .collect(),
                )
            } else if parts[3] != parts[4] || parts[6] != parts[7] {
                Some(vec![parts[4].to_owned(), parts[7].to_owned()])
            } else {
                None
            };
            if let Some(identity) = index_identity {
                self.staged_index.insert(path.clone(), identity);
            }
            self.dirty.push(GitPathStatus {
                path,
                status: parts[1].to_owned(),
                original_path: None,
            });
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Status> {
        if self.pending_rename.is_some() {
            return Err(unavailable("Git rename omitted its original path"));
        }
        if !self.seen_head || !self.seen_branch {
            return Err(unavailable("Git status omitted its exact HEAD/branch"));
        }
        self.dirty.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(Status {
            head: self.head,
            branch: self.branch,
            dirty: self.dirty,
            staged_index: self.staged_index,
            renamed_from: self.renamed_from,
        })
    }
}

async fn read_index(
    stdout: ChildStdout,
    gitlinks: Gitlinks<'_>,
) -> Result<([u8; 32], BTreeMap<String, bool>)> {
    let mut index = BTreeMap::<String, bool>::new();
    let digest = read_nul_records(stdout, |record| {
        add_index_record(&mut index, record, gitlinks)
    })
    .await?;
    Ok((digest, index))
}

async fn read_path_listing(stdout: ChildStdout) -> Result<BTreeSet<String>> {
    let mut paths = BTreeSet::new();
    read_nul_records(stdout, |record| {
        let path = std::str::from_utf8(record)
            .map_err(|_| unavailable("Git path listing contains non-UTF-8 data"))?;
        paths.insert(git_path(path)?);
        Ok(())
    })
    .await?;
    Ok(paths)
}

/// Stream NUL records into a caller-owned reducer. Bounds are shared by index
/// and workspace path listings; the digest covers the exact raw byte stream.
async fn read_nul_records(
    mut stdout: ChildStdout,
    mut on_record: impl FnMut(&[u8]) -> Result<()>,
) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    let mut buffer = vec![0u8; 8192];
    let mut record = Vec::new();
    let mut records = 0usize;
    let mut bytes = 0usize;
    loop {
        // Read no more than one byte past the total bound so the reported size
        // is precise and an over-limit child is terminated promptly.
        let read_limit = (NUL_LISTING_TOTAL_BYTES - bytes + 1).min(buffer.len());
        let read = stdout
            .read(&mut buffer[..read_limit])
            .await
            .map_err(|_| unavailable("Git NUL listing capture failed"))?;
        if read == 0 {
            break;
        }
        bytes += read;
        if bytes > NUL_LISTING_TOTAL_BYTES {
            return Err(listing_limit(
                records,
                bytes,
                &format!("the {NUL_LISTING_TOTAL_BYTES}-byte limit"),
            ));
        }
        digest.update(&buffer[..read]);
        for chunk in buffer[..read].split_inclusive(|byte| *byte == 0) {
            let observed_record_bytes = record.len() + chunk.len();
            if observed_record_bytes > NUL_LISTING_RECORD_BYTES {
                return Err(listing_limit(
                    records,
                    bytes,
                    &format!(
                        "the {NUL_LISTING_RECORD_BYTES}-byte record limit with a record of at least {observed_record_bytes} bytes"
                    ),
                ));
            }
            if let Some(payload) = chunk.strip_suffix(&[0]) {
                records += 1;
                if records > NUL_LISTING_RECORDS {
                    return Err(listing_limit(
                        records,
                        bytes,
                        &format!("the {NUL_LISTING_RECORDS}-record limit"),
                    ));
                }
                record.extend_from_slice(payload);
                on_record(&record)?;
                record.clear();
            } else {
                record.extend_from_slice(chunk);
            }
        }
    }
    if !record.is_empty() {
        return Err(unavailable("Git NUL record is truncated"));
    }
    Ok(digest.finalize().into())
}

fn listing_limit(records: usize, bytes: usize, limit: &str) -> Error {
    Error::new(
        ErrorCode::GitListingLimit,
        format!("Git listing reached {records} records and {bytes} bytes and exceeded {limit}"),
    )
}

fn add_index_record(
    index: &mut BTreeMap<String, bool>,
    record: &[u8],
    gitlinks: Gitlinks<'_>,
) -> Result<()> {
    let record = std::str::from_utf8(record)
        .map_err(|_| unavailable("Git index record contains non-UTF-8 data"))?;
    let (metadata, path) = record
        .split_once('\t')
        .ok_or_else(|| unavailable("Git index record is malformed"))?;
    let fields: Vec<_> = metadata.split(' ').collect();
    if fields.len() != 4 || fields[0].len() != 1 || !is_git_oid(fields[2]) {
        return Err(unavailable("Git index metadata is malformed"));
    }
    let path = git_path(path)?;
    if fields[1] == "160000" {
        match gitlinks {
            Gitlinks::Reject => {
                return Err(unavailable(
                    "Git submodule worktrees are not covered by this local probe",
                ));
            }
            Gitlinks::RequireUnpopulated(root) => {
                require_unpopulated_gitlink(root, Path::new(&path))?
            }
            Gitlinks::NamesOnly => {}
        }
    }
    let clean_eligible = fields[0] == "H" && fields[3] == "0";
    index
        .entry(path)
        .and_modify(|eligible| *eligible &= clean_eligible)
        .or_insert(clean_eligible);
    Ok(())
}

fn require_unpopulated_gitlink(root: &Path, relative: &Path) -> Result<()> {
    if relative
        .components()
        .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(unavailable(
            "Git submodule path is not a normal relative path",
        ));
    }
    let path = root.join(relative);
    reject_links(&path)?;
    let mut entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => {
            return Err(unavailable(
                "Git submodule directory could not be inspected",
            ));
        }
    };
    if entries.next().is_some() {
        return Err(unavailable(
            "populated Git submodule directories prevent worktree cleanup",
        ));
    }
    Ok(())
}

fn nul_records(bytes: &[u8]) -> Result<Vec<&str>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| unavailable("Git output contains non-UTF-8 data"))?;
    let text = text
        .strip_suffix('\0')
        .ok_or_else(|| unavailable("Git NUL record is truncated"))?;
    let records: Vec<_> = text.split('\0').collect();
    if records.iter().any(|record| record.is_empty()) {
        return Err(unavailable("Git output contains an empty record"));
    }
    Ok(records)
}

fn parse_paths(bytes: &[u8]) -> Result<Vec<String>> {
    nul_records(bytes)?.into_iter().map(git_path).collect()
}

fn parse_filter_attributes(bytes: &[u8], expected: &BTreeSet<String>) -> Result<BTreeSet<String>> {
    let records = nul_records(bytes)?;
    if records.len() != expected.len() * 3 {
        return Err(unavailable("Git filter attribute coverage is incomplete"));
    }
    let mut seen = BTreeSet::new();
    let mut affected = BTreeSet::new();
    for entry in records.as_chunks::<3>().0 {
        let path = git_path(entry[0])?;
        if entry[1] != "filter" || !expected.contains(&path) || !seen.insert(path.clone()) {
            return Err(unavailable("Git filter attribute identity is malformed"));
        }
        if !matches!(entry[2], "unspecified" | "unset") {
            affected.insert(path);
        }
    }
    Ok(affected)
}

fn related_path(left: &str, right: &str) -> bool {
    left == right
        || left
            .strip_prefix(right)
            .is_some_and(|tail| tail.starts_with('/'))
        || right
            .strip_prefix(left)
            .is_some_and(|tail| tail.starts_with('/'))
}

fn git_path(path: &str) -> Result<String> {
    if path.is_empty()
        || path.starts_with('/')
        || path.contains('\0')
        || path
            .split('/')
            .any(|part| part.is_empty() || matches!(part, "." | ".."))
    {
        return Err(unavailable("Git path is not a canonical relative path"));
    }
    Ok(path.to_owned())
}

pub(crate) fn normalize_hint(workspace: &str, path: &str) -> Result<String> {
    git_path(&eliot_plugin::edit_path::normalize(workspace, path)?)
}

/// Git's path parser does not accept Windows verbatim prefixes in its own
/// routing values. Keep OS paths opaque and convert only at the Git boundary.
pub(crate) fn git_path_argument(path: &Path) -> Result<String> {
    let text = path
        .to_str()
        .ok_or_else(|| unavailable("Git-facing path is not UTF-8"))?;
    #[cfg(windows)]
    {
        let text = text.replace('\\', "/");
        if let Some(share) = text.strip_prefix("//?/UNC/") {
            return Ok(format!("//{share}"));
        }
        Ok(text.strip_prefix("//?/").unwrap_or(&text).to_owned())
    }
    #[cfg(not(windows))]
    {
        Ok(text.to_owned())
    }
}

pub(crate) use eliot_plugin::edit_path::{canonical_root, reject_links};

fn null_device() -> &'static str {
    if cfg!(windows) {
        "//./NUL"
    } else {
        "/dev/null"
    }
}

fn unavailable(message: &str) -> Error {
    Error::new(ErrorCode::Unavailable, message)
}

/// A fingerprint failure that must stay pending and retried instead of
/// refused: the content walk ran out of time, or a status capture hit the
/// shared observation deadline. Genuine read failures stay refused.
pub(crate) fn is_fingerprint_deadline_exceeded(error: &Error) -> bool {
    error.code == ErrorCode::Unavailable
        && matches!(
            error.message.as_str(),
            "workspace content digest: deadline_elapsed"
                | "Git observation deadline elapsed"
                | "Git observation timed out"
        )
}

fn dirty_worktree_digest(
    root: &Path,
    dirty: &[GitPathStatus],
    staged_index: &BTreeMap<String, Vec<String>>,
    deadline: Instant,
) -> std::result::Result<(String, BTreeMap<String, u64>), &'static str> {
    // No file-count or byte caps: every dirty path is folded into the
    // digest in bounded memory, so large workspaces stay verifiable.
    // Only the shared observation deadline can interrupt the walk.
    let mut hasher = Sha256::new();
    let mut untracked_lines = BTreeMap::new();
    for entry in dirty {
        if Instant::now() >= deadline {
            return Err("deadline_elapsed");
        }
        hash_dirty_entry(&mut hasher, entry);
        if let Some(identity) = staged_index.get(&entry.path) {
            hash_digest_part(&mut hasher, b"index");
            for part in identity {
                hash_digest_part(&mut hasher, part.as_bytes());
            }
        }
        match read_path_digest(root, &entry.path, deadline)? {
            PathContent::Link(target) => {
                hash_digest_part(&mut hasher, b"symlink");
                hash_digest_part(&mut hasher, target.to_string_lossy().as_bytes());
                if entry.status == "??" {
                    untracked_lines.insert(entry.path.clone(), 0);
                }
            }
            PathContent::File(digest) => {
                hash_file_digest(&mut hasher, digest.len, &digest.sha256);
                if entry.status == "??" {
                    untracked_lines.insert(entry.path.clone(), digest.text_lines);
                }
            }
            PathContent::Other => {
                hash_digest_part(&mut hasher, b"other");
                if entry.status == "??" {
                    untracked_lines.insert(entry.path.clone(), 0);
                }
            }
            PathContent::Missing => hash_digest_part(&mut hasher, b"missing"),
        }
    }
    Ok((hex_digest(hasher.finalize().as_slice()), untracked_lines))
}

/// Content of one Git path under `root`, read without following a link or
/// non-directory among its parents.
pub(crate) enum PathContent {
    Missing,
    Link(PathBuf),
    File(FileContentDigest),
    Other,
}

/// Streaming digest of one file: byte length, SHA-256 over the content,
/// and the text line count (zero for binary content). It matches the
/// former whole-file reads exactly while holding one chunk in memory.
pub(crate) struct FileContentDigest {
    len: u64,
    sha256: [u8; 32],
    text_lines: u64,
}

pub(crate) fn read_path_digest(
    root: &Path,
    path: &str,
    deadline: Instant,
) -> std::result::Result<PathContent, &'static str> {
    let mut current = root.to_path_buf();
    let parts: Vec<&str> = path.split('/').collect();
    for (index, part) in parts.iter().enumerate() {
        current.push(part);
        let meta = match fs::symlink_metadata(&current) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(PathContent::Missing);
            }
            Err(_) => return Err("unavailable"),
        };
        let link = meta.file_type().is_symlink() || is_reparse_point(&meta);
        if index + 1 < parts.len() {
            if link || !meta.is_dir() {
                return Err("unavailable");
            }
            continue;
        }
        if link {
            return fs::read_link(&current)
                .map(PathContent::Link)
                .map_err(|_| "unavailable");
        }
        if !meta.is_file() {
            return Ok(PathContent::Other);
        }
        let mut file = fs::File::open(&current).map_err(|_| "unavailable")?;
        let mut file_hasher = Sha256::new();
        let mut chunk = vec![0_u8; DIGEST_CHUNK_BYTES];
        let mut len = 0_u64;
        let mut newlines = 0_u64;
        let mut binary = false;
        let mut last = 0_u8;
        loop {
            if Instant::now() >= deadline {
                return Err("deadline_elapsed");
            }
            let read = file.read(&mut chunk).map_err(|_| "unavailable")?;
            if read == 0 {
                break;
            }
            let bytes = &chunk[..read];
            file_hasher.update(bytes);
            len += read as u64;
            binary |= bytes.contains(&0);
            newlines += bytes.iter().filter(|byte| **byte == b'\n').count() as u64;
            last = bytes[read - 1];
        }
        let text_lines = if binary || len == 0 {
            0
        } else if last == b'\n' {
            newlines
        } else {
            newlines.saturating_add(1)
        };
        return Ok(PathContent::File(FileContentDigest {
            len,
            sha256: file_hasher.finalize().into(),
            text_lines,
        }));
    }
    Err("unavailable")
}

fn hash_digest_part(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

fn hash_file_digest(hasher: &mut Sha256, len: u64, sha256: &[u8]) {
    hash_digest_part(hasher, b"file");
    hash_digest_part(hasher, &len.to_le_bytes());
    hash_digest_part(hasher, sha256);
}

fn hash_dirty_entry(hasher: &mut Sha256, entry: &GitPathStatus) {
    hash_digest_part(hasher, b"entry");
    hash_digest_part(hasher, entry.path.as_bytes());
    hash_digest_part(hasher, entry.status.as_bytes());
    if let Some(original) = &entry.original_path {
        hash_digest_part(hasher, original.as_bytes());
    }
}

pub(crate) fn work_fingerprint_from_snapshot(snapshot: &GitSnapshot) -> Result<String> {
    let dirty_digest = snapshot
        .work
        .as_ref()
        .and_then(|work| work.dirty_digest.as_deref())
        .ok_or_else(|| unavailable("workspace dirty fingerprint is unavailable"))?;
    Ok(work_fingerprint_from_parts(
        snapshot.head.as_deref(),
        dirty_digest,
    ))
}

/// Worktree identity and bounded diff size for one complete probe against its
/// frozen base. Missing Git coverage is an error, never a zero-sized change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WorktreeCapture {
    pub base: String,
    pub fingerprint: String,
    pub files: u64,
    pub lines: u64,
}

pub(crate) fn worktree_capture_from_snapshot(snapshot: &GitSnapshot) -> Result<WorktreeCapture> {
    if !snapshot.complete
        || !snapshot.base_complete
        || snapshot
            .base_oid
            .as_deref()
            .is_none_or(|base| !is_git_oid(base))
    {
        return Err(unavailable(
            "workspace change size is not complete against its base",
        ));
    }
    let work = snapshot
        .work
        .as_ref()
        .filter(|work| work.available)
        .ok_or_else(|| unavailable("workspace change size is unavailable"))?;
    let (Some(files), Some(insertions), Some(deletions)) =
        (work.files_changed, work.insertions, work.deletions)
    else {
        return Err(unavailable("workspace change size is incomplete"));
    };
    let lines = insertions
        .checked_add(deletions)
        .ok_or_else(|| unavailable("workspace change size exceeds its counter bound"))?;
    Ok(WorktreeCapture {
        base: snapshot
            .base_oid
            .clone()
            .ok_or_else(|| unavailable("workspace base is unavailable"))?,
        fingerprint: work_fingerprint_from_snapshot(snapshot)?,
        files,
        lines,
    })
}

fn work_fingerprint_from_parts(head: Option<&str>, dirty_digest: &str) -> String {
    let mut hasher = Sha256::new();
    hash_digest_part(&mut hasher, head.unwrap_or("").as_bytes());
    hash_digest_part(&mut hasher, dirty_digest.as_bytes());
    hex_digest(hasher.finalize().as_slice())
}

/// The generated Task card, with Windows case folding, as the done
/// cleanliness check and Task WIP capture exclude it.
fn is_task_card(path: &str) -> bool {
    path == ".swarm/task.md" || cfg!(windows) && path.eq_ignore_ascii_case(".swarm/task.md")
}

pub(crate) fn clean_task_turn_fingerprint(tree: &str) -> String {
    work_fingerprint_from_parts(Some(tree), &hex_digest(&Sha256::digest([])))
}

fn hex_digest(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

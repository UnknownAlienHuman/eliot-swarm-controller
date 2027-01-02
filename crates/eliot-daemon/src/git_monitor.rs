//! Worktree observations use Git status, log and diff. Integration separately
//! binds its commands to the selected repository and index.
use crate::platform::is_reparse_point;
use crate::scripts::process::{GitProcess, GitStdout, git_output};
use eliot_core::api::{MAX_WHO_PATHS, is_git_oid};
use eliot_core::{
    Error, ErrorCode, GitCommit, GitPathStatus, GitSnapshot, GitWorkProbe, Result, hex_digest,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::Read,
    path::{Component, Path, PathBuf},
    process::ExitStatus,
    time::Duration,
};
#[expect(
    clippy::disallowed_types,
    reason = "Git monitoring prepares native commands for bounded workspace observation."
)]
use tokio::process::Command;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader},
    time::Instant,
};

pub(crate) mod endpoint;
mod work_commit;

const OUTPUT_BYTES: usize = 1024 * 1024;
const STDERR_BYTES: usize = 32 * 1024;
const CONFIG_PAIRS: usize = 256;
const CONFIG_BYTES: usize = 16 * 1024;
/// Streaming fingerprint reads hold one chunk per file. Dirty-path and
/// content digests take no count or size cap: every dirty path is hashed,
/// so large workspaces stay verifiable instead of refusing their check.
const DIGEST_CHUNK_BYTES: usize = 64 * 1024;
const CLEANUP_TIME: Duration = Duration::from_secs(2);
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

fn sorted_unique_paths(paths: Vec<String>) -> Vec<String> {
    paths
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn diff_tree_name_only_args(oid: &str) -> [&str; 12] {
    [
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
    ]
}

fn bounded_config(pairs: BTreeMap<String, String>) -> Result<Vec<(String, String)>> {
    if pairs.len() > CONFIG_PAIRS
        || pairs
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>()
            > CONFIG_BYTES
    {
        return Err(unavailable(
            "Git executable configuration exceeds the observation bound",
        ));
    }
    Ok(pairs.into_iter().collect())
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
    pub tracked_dirty: bool,
}

#[derive(Default)]
struct Status {
    head: Option<String>,
    branch: Option<String>,
    dirty: Vec<GitPathStatus>,
    staged_index: BTreeMap<String, Vec<String>>,
}

pub(crate) enum GitEnvironment {
    Read,
    Local,
    Transport,
}

#[expect(
    clippy::disallowed_types,
    reason = "All Git commands start with an explicit environment."
)]
pub(crate) fn git_command(program: &Path, root: &Path, environment: GitEnvironment) -> Command {
    #[expect(
        clippy::disallowed_methods,
        reason = "Git uses the selected executable and a scoped helper path."
    )]
    let mut command = Command::new(program);
    command.current_dir(root).env_clear();
    // Remote operations use the owner's normal Git configuration and login.
    let extra: &[&str] = match environment {
        GitEnvironment::Local => {
            command.env("GIT_ALLOW_PROTOCOL", "");
            &["HOME", "XDG_CONFIG_HOME"]
        }
        GitEnvironment::Read | GitEnvironment::Transport => {
            command.env("GCM_INTERACTIVE", "Never");
            &[
                "HOME",
                "XDG_CONFIG_HOME",
                "PATH",
                "APPDATA",
                "LOCALAPPDATA",
                "ProgramData",
                "COMSPEC",
                "DBUS_SESSION_BUS_ADDRESS",
                "XDG_RUNTIME_DIR",
            ]
        }
    };
    for name in [
        "SystemRoot",
        "WINDIR",
        "TEMP",
        "TMP",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
    ]
    .into_iter()
    .chain(extra.iter().copied())
    {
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
        ("GIT_PROTOCOL_FROM_USER", "0"),
        ("LC_ALL", "C"),
    ] {
        command.env(name, value);
    }

    command.args(["--no-pager", "--no-optional-locks"]);
    if matches!(environment, GitEnvironment::Read) {
        #[cfg(windows)]
        command.args(["-c", "core.longpaths=true"]);
        return command;
    }
    for setting in [
        "core.fsmonitor=false",
        "core.preloadIndex=false",
        "core.untrackedCache=false",
        "submodule.recurse=false",
        "protocol.allow=never",
        "core.alternateRefsCommand=",
        "gc.auto=0",
        "maintenance.auto=false",
    ] {
        command.args(["-c", setting]);
    }
    command
}

#[expect(
    clippy::disallowed_types,
    reason = "Git receives explicit indexed configuration overrides."
)]
pub(crate) fn git_config(
    command: &mut Command,
    overrides: &[(impl AsRef<std::ffi::OsStr>, String)],
) {
    // Environment key/value pairs avoid -c's ambiguous '=' split in driver names.
    command.env("GIT_CONFIG_COUNT", overrides.len().to_string());
    for (index, (key, value)) in overrides.iter().enumerate() {
        command.env(format!("GIT_CONFIG_KEY_{index}"), key);
        command.env(format!("GIT_CONFIG_VALUE_{index}"), value);
    }
}

impl GitProbe {
    #[expect(
        clippy::disallowed_types,
        reason = "Git uses the same selected executable for local work and publication."
    )]
    pub(crate) fn transfer_command(&self, root: &Path, protocol: &str) -> Command {
        let mut command = git_command(&self.program, root, GitEnvironment::Transport);
        command
            .arg("-c")
            .arg(format!("protocol.{protocol}.allow=always"))
            .arg("-c")
            .arg(format!("core.hooksPath={}", null_device()));
        command
    }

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

    /// Worktree reads use the owner's normal Git settings, including filters.
    /// Publication and workspace mutations still use their own bound commands.
    async fn read<T, F: Future<Output = Result<T>>>(
        &self,
        root: &Path,
        args: &[&str],
        read_stdout: impl FnOnce(GitStdout) -> F,
    ) -> Result<T> {
        let mut command = git_command(&self.program, root, GitEnvironment::Read);
        command.args(args);
        let (status, value) =
            Self::capture_git_status(command, &[], None, true, read_stdout).await?;
        require_git_success(git_exit_code(status)?, "Git worktree read failed")?;
        Ok(value)
    }

    async fn output(&self, root: &Path, args: &[&str]) -> Result<Vec<u8>> {
        self.read(root, args, |stdout| bounded_read(stdout, OUTPUT_BYTES))
            .await
    }

    pub(crate) async fn probe(
        &self,
        workspace: &str,
        base_oid: Option<&str>,
        task_main: Option<&str>,
        previous: Option<Option<String>>,
        now: i64,
    ) -> Result<GitSnapshot> {
        let root = canonical_root(workspace)?;
        // Task worktrees have their own .git file. Pin status there instead of
        // running rev-parse, leaving the same process budget for Task history.
        let args = status_args("--untracked-files=all");
        let status = if task_main.is_some() {
            self.read(
                &root,
                &[&["--git-dir=.git"][..], &args].concat(),
                parse_status_stream,
            )
            .await?
        } else {
            self.require_exact_root(&root).await?;
            self.read(&root, &args, parse_status_stream).await?
        };
        let base = base_oid;
        let (ahead, commits, committed_paths, base_complete) =
            match (base, status.head.as_deref(), task_main) {
                (Some(base), Some(head), _) if base == head => (0, vec![], vec![], true),
                (Some(base), Some(head), Some(main)) => {
                    // Exact globs also work when either local main ref is absent.
                    let paths = self
                        .output(
                            &root,
                            &[
                                "log",
                                "--format=",
                                "--no-show-signature",
                                "--no-notes",
                                "--no-merges",
                                "--name-only",
                                "--no-renames",
                                "-z",
                                head,
                                "--not",
                                base,
                                main,
                                "--glob=refs/heads/mai[n]",
                                "--glob=refs/remotes/origin/mai[n]",
                                "--",
                            ],
                        )
                        .await?;
                    (0, vec![], sorted_unique_paths(parse_paths(&paths)?), true)
                }
                (Some(base), Some(head), None) => {
                    let range = format!("{base}..{head}");
                    let (ahead, commits) = self
                        .read(
                            &root,
                            &[
                                "log",
                                "--format=%x00%H",
                                "--no-show-signature",
                                "--no-notes",
                                "--name-only",
                                "--no-renames",
                                "--diff-merges=first-parent",
                                "-z",
                                &range,
                                "--",
                            ],
                            read_commits,
                        )
                        .await?;
                    let paths = self.scope_committed(&root, base, head).await?;
                    (ahead, commits, paths, true)
                }
                _ => (0, vec![], vec![], false),
            };
        let new_commits = match (previous, status.head.as_deref()) {
            (Some(old), Some(head)) if old.as_deref() != Some(head) => {
                let range = old.map_or_else(|| head.to_owned(), |oid| format!("{oid}..{head}"));
                let output = self
                    .output(
                        &root,
                        &["log", "--format=%H", "-z", "--max-count=64", &range, "--"],
                    )
                    .await?;
                nul_records(&output)?
                    .into_iter()
                    .map(str::to_owned)
                    .collect()
            }
            _ => Vec::new(),
        };
        let work = self
            .work_probe(&root, base.filter(|_| task_main.is_none()), &status, ahead)
            .await;
        Ok(GitSnapshot {
            workspace: workspace.to_owned(),
            base_oid: base.map(str::to_owned),
            head: status.head,
            branch: status.branch,
            dirty: status.dirty,
            commits,
            new_commits,
            committed_paths,
            base_complete,
            observed_at: now,
            complete: true,
            upstream: None,
            upstream_dependency: None,
            work,
        })
    }

    async fn work_probe(
        &self,
        root: &Path,
        base: Option<&str>,
        status: &Status,
        commits: u64,
    ) -> GitWorkProbe {
        let mut work = GitWorkProbe::default();
        let (digest, untracked) =
            match dirty_worktree_digest(root, &status.dirty, &status.staged_index) {
                Ok(result) => result,
                Err(reason) => {
                    work.error = Some(reason.to_owned());
                    return work;
                }
            };
        work.dirty_digest = Some(digest);
        let Some(base) = base else {
            work.error = Some("no_base_oid".into());
            return work;
        };
        let mut paths = BTreeSet::new();
        let (mut insertions, mut deletions) = (0, 0);
        if !status.dirty.is_empty() || status.head.as_deref() != Some(base) {
            let output = self
                .output(
                    root,
                    &["diff", "--numstat", "--no-renames", "-z", base, "--"],
                )
                .await;
            let Some(records) = output
                .as_deref()
                .ok()
                .and_then(|output| nul_records(output).ok())
            else {
                work.error = Some("git_unavailable".into());
                return work;
            };
            for record in records {
                let mut fields = record.splitn(3, '\t');
                // Git reports '-' rather than a line count for binary files.
                insertions += fields
                    .next()
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
                deletions += fields
                    .next()
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
                if let Some(path) = fields.next() {
                    paths.insert(path.to_owned());
                }
            }
        }
        for (path, lines) in untracked {
            if paths.insert(path) {
                insertions += lines;
            }
        }
        work.available = true;
        work.commits_ahead = Some(commits);
        work.files_changed = Some(paths.len() as u64);
        work.insertions = Some(insertions);
        work.deletions = Some(deletions);
        work
    }

    /// Cleanup handles untracked files separately and cannot discard hidden index entries.
    pub(crate) async fn tracked_clean(&self, workspace: &str) -> Result<bool> {
        let root = canonical_root(workspace)?;
        self.require_exact_root(&root).await?;
        self.read(
            &root,
            &["ls-files", "--stage", "-v", "-z"],
            |stdout| async {
                let mut entries = BufReader::new(stdout).split(0);
                while let Some(record) = entries
                    .next_segment()
                    .await
                    .map_err(|_| unavailable("Git index read failed"))?
                {
                    let entry = std::str::from_utf8(&record)
                        .map_err(|_| unavailable("Git path is not UTF-8"))?;
                    let (meta, path) = entry
                        .split_once('\t')
                        .ok_or_else(|| unavailable("Invalid Git index entry"))?;
                    if !meta.starts_with("H ") || !meta.ends_with(" 0") {
                        return Err(unavailable(
                            "Cannot inspect hidden or unmerged index entries",
                        ));
                    }
                    if meta.starts_with("H 160000 ") {
                        require_unpopulated_gitlink(&root, Path::new(path))?;
                    }
                }
                Ok(())
            },
        )
        .await?;
        let status = self
            .read(
                &root,
                &status_args("--untracked-files=no"),
                parse_status_stream,
            )
            .await?;
        Ok(status.dirty.is_empty())
    }

    async fn safe_overrides(
        &self,
        root: &Path,
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Vec<(String, String)>> {
        self.safe_overrides_for(root, deadline, None).await
    }

    async fn safe_overrides_for(
        &self,
        root: &Path,
        deadline: impl Into<Option<Instant>>,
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
        bounded_config(overrides)
    }

    async fn require_exact_root(&self, root: &Path) -> Result<()> {
        let top = self
            .output(
                root,
                &["rev-parse", "--path-format=absolute", "--show-toplevel"],
            )
            .await?;
        let top = std::str::from_utf8(&top).map_err(|_| unavailable("Git root is not UTF-8"))?;
        // rev-parse adds exactly one record terminator; do not trim valid spaces.
        let top = top
            .strip_suffix('\n')
            .ok_or_else(|| unavailable("Git root omitted its terminator"))?;
        if canonical_root(top)? != root {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "workspace must be the exact Git worktree root",
            ));
        }
        Ok(())
    }

    /// HEAD and the changed paths of a Task checkout.
    pub(crate) async fn scope_state(&self, workspace: &str) -> Result<ScopeState> {
        let root = canonical_root(workspace)?;
        self.require_exact_root(&root).await?;
        let status = self
            .read(&root, SCOPE_STATUS_ARGS, parse_status_stream)
            .await?;
        let mut changed = BTreeSet::new();
        let mut tracked_dirty = false;
        for entry in status.dirty {
            tracked_dirty |= entry.status != "??";
            changed.extend(entry.original_path);
            changed.insert(entry.path);
        }
        Ok(ScopeState {
            root,
            head: status.head,
            changed,
            tracked_dirty,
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
        // The command cannot spawn even when repository config changes between
        // binding and execution. The leaf capture refuses Git diagnostics.
        let command = self.build_command(
            root,
            &args,
            &[("core.quotepath".to_owned(), "false".to_owned())],
            Some(binding),
        )?;
        let (status, bytes) =
            Self::capture_git_status(command, &[], None, false, |stdout| async move {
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

        self.require_exact_root(&root).await?;
        let base = base.filter(|oid| is_git_oid(oid)).map(ToOwned::to_owned);
        let status = self
            .read(&root, SCOPE_STATUS_ARGS, parse_status_stream)
            .await?;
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

        let (diff, complete) = self.read_tracked_patch(&root, &from).await?;
        Ok(PatchRead {
            root,
            base,
            head: status.head,
            diff,
            untracked,
            complete,
        })
    }

    async fn read_tracked_patch(&self, root: &Path, from: &str) -> Result<(String, bool)> {
        // Non-ASCII paths stay readable instead of octal-quoted.
        let overrides = [("core.quotepath".to_owned(), "false".to_owned())];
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
                None,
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
        // Over the bound: keep the changed paths so the digest still
        // names every file and package.
        // Even the name list may exceed the bound: then no paths.
        if !complete
            && let Ok(names) = self
                .output(
                    root,
                    &["diff", "--name-only", "--no-renames", "-z", from, "--"],
                )
                .await
        {
            for path in parse_paths(&names)? {
                diff.push_str(&format!("diff --git a/{path} b/{path}\n"));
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
        let paths = self
            .output(
                root,
                &[
                    "diff",
                    "--name-only",
                    "--no-renames",
                    "-z",
                    base,
                    head,
                    "--",
                ],
            )
            .await?;
        Ok(sorted_unique_paths(parse_paths(&paths)?))
    }
    /// Read actual workspace identity without masking it with frozen bindings.
    pub(crate) async fn workspace_command(
        &self,
        root: &Path,
        args: &[&str],
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Captured> {
        self.run(root, args, &[], &[], deadline).await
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
            .workspace_command_bound(root, &diff_tree_name_only_args(oid), binding, deadline)
            .await?;
        if paths.code != 0 {
            return Ok(None);
        }
        let mut paths = sorted_unique_paths(parse_paths(&paths.stdout)?);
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

    /// Collect the daemon-owned bare repository on explicit maintenance.
    pub(crate) async fn gc_private_repository(&self, root: &Path, deadline: Instant) -> Result<()> {
        let overrides = self.safe_overrides(root, deadline).await?;
        let command = self.build_command(
            root,
            &[
                // The common builder disables opportunistic GC. Only this
                // explicit maintenance call re-enables Git's usual threshold.
                "-c",
                "gc.auto=6700",
                "-c",
                "gc.pruneExpire=2.weeks.ago",
                "gc",
                "--auto",
                "--quiet",
                "--no-detach",
            ],
            &overrides,
            None,
        )?;
        let (status, _) = Self::capture_git_status(command, &[], Some(deadline), true, |stdout| {
            bounded_read(stdout, OUTPUT_BYTES)
        })
        .await?;
        require_git_success(
            git_exit_code(status)?,
            "private Git garbage collection failed",
        )?;
        Ok(())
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
    ) -> Result<Captured> {
        let overrides = self.safe_overrides(root, None).await?;
        let command =
            self.build_command_with_index(root, args, &overrides, None, Some(index_file))?;
        let (code, stdout) = Self::capture_git(command, &[], None, |stdout| {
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
    ) -> Result<Command> {
        let overrides = self.safe_overrides(root, None).await?;
        self.build_command_with_index(root, args, &overrides, None, Some(index_file))
    }

    /// Read from the captured Git repository binding, even if the checkout's
    /// `.git` pointer changes after identity was established.
    pub(crate) async fn workspace_command_bound(
        &self,
        root: &Path,
        args: &[&str],
        binding: GitBinding<'_>,
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Captured> {
        self.run_scoped(root, args, &[], &[], deadline, Some(binding))
            .await
    }

    pub(crate) async fn project_git_metadata(
        &self,
        root: &Path,
        args: &[&str],
        binding: Option<GitBinding<'_>>,
    ) -> Result<Captured> {
        self.run_scoped(root, args, &[], &[], None, binding).await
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
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Command> {
        self.prepare_workspace_command_with_config_roots(root, args, binding, &[], deadline)
            .await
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
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Command> {
        let deadline = deadline.into();
        let overrides = self
            .workspace_overrides(root, Some(binding), additional_roots, deadline)
            .await?;
        if deadline.is_some_and(|at| Instant::now() >= at) {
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
        deadline: Option<Instant>,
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
        bounded_config(merged)
    }

    async fn run(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        input: &[u8],
        deadline: impl Into<Option<Instant>>,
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
        let mut command = git_command(&self.program, root, GitEnvironment::Local);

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
        git_config(&mut command, overrides);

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
            ("index.threads", "1"),
            ("checkout.workers", "1"),
            ("core.hooksPath", null_device()),
            ("log.showSignature", "false"),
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
        command.args(args);

        Ok(command)
    }

    async fn run_scoped(
        &self,
        root: &Path,
        args: &[&str],
        overrides: &[(String, String)],
        input: &[u8],
        deadline: impl Into<Option<Instant>>,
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
        deadline: impl Into<Option<Instant>>,
        read_stdout: impl FnOnce(GitStdout) -> F,
    ) -> Result<(i32, T)> {
        let (status, stdout) =
            Self::capture_git_status(command, input, deadline.into(), false, read_stdout).await?;

        Ok((git_exit_code(status)?, stdout))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "This capture path takes ownership of the prepared Git child command."
    )]
    async fn capture_git_status<T, F: Future<Output = Result<T>>>(
        command: Command,
        input: &[u8],
        deadline: Option<Instant>,
        allow_helpers: bool,
        read_stdout: impl FnOnce(GitStdout) -> F,
    ) -> Result<(ExitStatus, T)> {
        if deadline.is_some_and(|at| Instant::now() >= at) {
            return Err(unavailable("Git observation deadline elapsed"));
        }
        let mut child = GitProcess::start(command, allow_helpers, Some(input))?;
        let capture =
            Box::pin(child.capture(deadline, None, STDERR_BYTES, CLEANUP_TIME, read_stdout)).await;
        if capture.quiescence_class.is_some() {
            return Err(unavailable("Git process cleanup is unconfirmed"));
        }
        let (status, stdout, stderr) = capture.result.map_err(|error| match error.code {
            ErrorCode::Timeout | ErrorCode::ProcessPipes | ErrorCode::OutputTooLarge => {
                unavailable(&error.message)
            }
            _ => error,
        })?;
        // Optional filters may swallow a denied child spawn and return success.
        // Never retain the diagnostics or possible command secrets.
        if !allow_helpers && matches!(status.code(), Some(0 | 1)) && !stderr.is_empty() {
            return Err(unavailable(
                "Git emitted diagnostics under the leaf process fence",
            ));
        }
        Ok((status, stdout))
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

async fn bounded_read<R: AsyncRead + Unpin>(reader: R, cap: usize) -> Result<Vec<u8>> {
    git_output(reader, cap, "git.stdout")
        .await
        .map_err(|error| unavailable(&error.message))
}

async fn read_commits(stdout: GitStdout) -> Result<(u64, Vec<GitCommit>)> {
    // Count the full range but keep only a recent preview in observation rows.
    const HISTORY_COMMITS: u64 = 64;
    let mut ahead = 0;
    let mut path_bytes = 0;
    // --format=%x00%H -z separates commits by an empty record. Git prefixes
    // the first path after each object ID with a single line feed.
    let mut records = BufReader::new(stdout).split(0);
    let mut commits: Vec<GitCommit> = Vec::new();
    let mut header = false;
    while let Some(record) = records
        .next_segment()
        .await
        .map_err(|_| unavailable("Git log read failed"))?
    {
        if record.is_empty() {
            ahead += 1;
            header = true;
            continue;
        }
        if ahead > HISTORY_COMMITS {
            continue;
        }
        let text =
            std::str::from_utf8(&record).map_err(|_| unavailable("Git history is not UTF-8"))?;
        if header {
            commits.push(GitCommit {
                oid: text.to_owned(),
                paths: Vec::new(),
            });
            header = false;
        } else if let Some(commit) = commits.last_mut() {
            let path = if commit.paths.is_empty() {
                text.strip_prefix('\n').unwrap_or(text)
            } else {
                text
            };
            path_bytes += path.len() + 3;
            if path_bytes <= eliot_core::limits::MAX_EVENT_BYTES {
                commit.paths.push(git_path(path)?);
            }
        }
    }
    Ok((ahead, commits))
}

async fn parse_status_stream(stdout: GitStdout) -> Result<Status> {
    let mut records = BufReader::new(stdout).split(0);
    let mut result = Status::default();
    let read_error = |_| unavailable("Git status read failed");
    while let Some(record) = records.next_segment().await.map_err(read_error)? {
        let record =
            std::str::from_utf8(&record).map_err(|_| unavailable("Git status is not UTF-8"))?;
        if let Some(oid) = record.strip_prefix("# branch.oid ") {
            result.head = (oid != "(initial)").then(|| oid.to_owned());
        } else if let Some(name) = record.strip_prefix("# branch.head ") {
            result.branch = (name != "(detached)").then(|| name.to_owned());
        } else if let Some(path) = record.strip_prefix("? ") {
            result.dirty.push(GitPathStatus {
                path: git_path(path.trim_end_matches('/'))?,
                status: "??".into(),
                original_path: None,
            });
        } else if !record.starts_with("# ") {
            let fields = match record.as_bytes().first() {
                Some(b'1') => 9,
                Some(b'2') => 10,
                Some(b'u') => 11,
                _ => return Err(unavailable("Unsupported Git status record")),
            };
            let parts: Vec<_> = record.splitn(fields, ' ').collect();
            if parts.len() != fields || parts[2].starts_with('S') {
                return Err(unavailable("Cannot read Git status or nested submodule"));
            }
            let path = git_path(parts[fields - 1])?;
            let original_path = if parts[0] == "2" {
                let name = records
                    .next_segment()
                    .await
                    .map_err(read_error)?
                    .ok_or_else(|| unavailable("Git rename omitted its original path"))?;
                Some(git_path(
                    std::str::from_utf8(&name)
                        .map_err(|_| unavailable("Git rename is not UTF-8"))?,
                )?)
            } else {
                None
            };
            // A check can read staged content even when the file on disk did not change.
            if parts[0] == "u" {
                result.staged_index.insert(
                    path.clone(),
                    [3, 4, 5, 7, 8, 9].map(|i| parts[i].to_owned()).into(),
                );
            } else if parts[3] != parts[4] || parts[6] != parts[7] {
                result
                    .staged_index
                    .insert(path.clone(), vec![parts[4].to_owned(), parts[7].to_owned()]);
            }
            result.dirty.push(GitPathStatus {
                path,
                status: parts[1].to_owned(),
                original_path,
            });
        }
    }
    result.dirty.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(result)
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
    Ok(text.to_owned())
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

fn require_git_success(code: i32, message: &str) -> Result<()> {
    if code != 0 {
        return Err(unavailable(message));
    }
    Ok(())
}

fn dirty_worktree_digest(
    root: &Path,
    dirty: &[GitPathStatus],
    staged_index: &BTreeMap<String, Vec<String>>,
) -> std::result::Result<(String, BTreeMap<String, u64>), &'static str> {
    // No file-count or byte caps: every dirty path is folded into the
    // digest in bounded memory, so large workspaces stay verifiable.
    let mut hasher = Sha256::new();
    let mut untracked_lines = BTreeMap::new();
    for entry in dirty {
        hash_dirty_entry(&mut hasher, entry);
        if let Some(identity) = staged_index.get(&entry.path) {
            hash_digest_part(&mut hasher, b"index");
            for part in identity {
                hash_digest_part(&mut hasher, part.as_bytes());
            }
        }
        match read_path_digest(root, &entry.path)? {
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

/// The generated Task card, with Windows case folding, as the done
/// cleanliness check and Task WIP capture exclude it.
pub(crate) fn is_task_card(path: &[u8]) -> bool {
    path == b".swarm/task.md" || cfg!(windows) && path.eq_ignore_ascii_case(b".swarm/task.md")
}

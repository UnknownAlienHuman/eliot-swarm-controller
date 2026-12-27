use super::*;
use eliot_core::api::is_git_oid;

const WIP_TIME: Duration = Duration::from_secs(60);

/// Snapshot changed Task files into an attributed commit without changing the
/// checkout's index, worktree or branch. The caller must prove writer exit and
/// journal the returned OID on this Attempt's Stop or cleanup Step.
pub(crate) async fn prepare_task_wip(
    workspace: &TaskWorkspaceCustody,
    (expected_branch, bound): (String, bool),
    data_root: &Path,
    policy: Arc<SecretPolicy>,
    shutdown: watch::Receiver<bool>,
) -> Result<Option<eliot_store::TaskWip>> {
    let scope = &workspace.scope;
    let input = workspace
        .preparation
        .as_ref()
        .ok_or_else(wip_identity_changed)?;
    let scan_base = workspace
        .comparison_base()
        .ok_or_else(wip_identity_changed)?;
    scope.validate()?;
    if input.requested_branch != expected_branch
        || !task_workspace_path_matches(
            data_root,
            scope,
            workspace.attempt.role,
            &input.worktree_path,
            bound,
        )
        || !is_git_oid(&input.base_oid)
        || !is_git_oid(scan_base)
    {
        return Err(unavailable(
            "Task WIP Workspace does not match its frozen scope",
        ));
    }

    let preparation = input.clone().bind(
        scope.execution_scope(),
        &scope.op_id,
        WorkspacePhase::Ready,
        0,
    );
    let deadline = Instant::now() + WIP_TIME;
    let (root, head, changed) = WorkspaceGit::new()?
        .task_wip_paths(&preparation, deadline)
        .await
        .map_err(|error| {
            let path = Path::new(&preparation.worktree_path);
            if error.code == ErrorCode::Unavailable
                && let Ok(Some(parent)) = observe_worktree_absence(path)
                && matches!(frozen_worktree_repository_absent(&preparation), Ok(true))
                && confirm_worktree_absence(path, &parent).is_ok()
            {
                return unavailable("The frozen Task WIP checkout and repository are absent")
                    .with_where(WorkspaceManager::MISSING_WIP_SOURCE);
            }
            error
        })?;
    if !is_git_oid(&head) {
        return Err(unavailable("Task WIP parent commit is invalid"));
    }

    let root = root.as_path();
    let mut paths = Vec::new();
    for path in changed {
        paths.extend_from_slice(path.as_bytes());
        paths.push(0);
    }
    if paths.is_empty() {
        return Ok(None);
    }
    let git = GitProbe::new()?;
    let overrides = git.batch_overrides(root, deadline).await?;
    if overrides
        .iter()
        .any(|(name, _)| name.starts_with("filter."))
    {
        let attributes = git
            .workspace_input_with(
                root,
                &["check-attr", "-z", "--stdin", "filter"],
                &overrides,
                None,
                &paths,
                deadline,
            )
            .await?;
        require_git_success(
            attributes.code,
            "Task WIP filter attributes could not be read",
        )?;
        let records = attributes
            .stdout
            .strip_suffix(&[0])
            .ok_or_else(|| unavailable("Invalid Task WIP filter attributes"))?;
        let mut fields = records.split(|byte| *byte == 0);
        for path in paths[..paths.len() - 1].split(|byte| *byte == 0) {
            if fields.next() != Some(path)
                || fields.next() != Some(b"filter")
                || !matches!(fields.next(), Some(b"unspecified" | b"unset"))
            {
                return Err(unavailable(
                    "Task WIP includes a path with a Git filter attribute",
                ));
            }
        }
        if fields.next().is_some() {
            return Err(unavailable("Invalid Task WIP filter attributes"));
        }
    }
    let scratch = WipIndex::create(data_root)?;
    let initialized = git
        .workspace_input_with(
            root,
            &["read-tree", &head],
            &overrides,
            Some(&scratch.index),
            &[],
            deadline,
        )
        .await?;
    require_git_success(
        initialized.code,
        "Task WIP private index could not be initialized",
    )?;

    let staged = git
        .workspace_input_with(
            root,
            &[
                "add",
                "-A",
                "-f",
                "--pathspec-from-file=-",
                "--pathspec-file-nul",
            ],
            &overrides,
            Some(&scratch.index),
            &paths,
            deadline,
        )
        .await?;
    require_git_success(staged.code, "Task WIP files could not be captured")?;

    let tree = git
        .workspace_input_with(
            root,
            &["write-tree"],
            &overrides,
            Some(&scratch.index),
            &[],
            deadline,
        )
        .await?;
    require_git_success(tree.code, "Task WIP tree could not be written")?;
    let tree = parse_oid(&tree.stdout, "Task WIP tree is invalid")?;
    let parent_tree = git
        .workspace_command(
            root,
            &["rev-parse", "--verify", &format!("{head}^{{tree}}")],
            deadline,
        )
        .await?;
    require_git_success(parent_tree.code, "Task WIP parent tree could not be read")?;
    if tree == parse_oid(&parent_tree.stdout, "Task WIP parent tree is invalid")? {
        return Ok(None);
    }

    let message = format!(
        "Preserve stopped Task work\n\nSwarm-Task: {}\nSwarm-Gen: {}\n",
        scope.task, scope.r#gen
    );
    let commit = git
        .workspace_input_with(
            root,
            &[
                "-c",
                "user.name=Eliot Swarm",
                "-c",
                "user.email=eliot@localhost",
                "commit-tree",
                &tree,
                "-p",
                &head,
                "--no-gpg-sign",
                "-m",
                &message,
            ],
            &overrides,
            Some(&scratch.index),
            &[],
            deadline,
        )
        .await?;
    require_git_success(commit.code, "Task WIP commit could not be created")?;
    let commit = parse_oid(&commit.stdout, "Task WIP commit is invalid")?;
    verify_commit(&git, root, &commit, &head, &tree, scope, deadline).await?;

    let prepared = crate::git_integration::prepare_secret_scan(
        &input.worktree_path,
        scan_base,
        &tree,
        &commit,
    )
    .await?;
    match prepared.run(policy, shutdown).await {
        eliot_store::SecretScanOutcome::Passed => {}
        eliot_store::SecretScanOutcome::Finding => {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task WIP commit contains a secret finding",
            ));
        }
        eliot_store::SecretScanOutcome::Unavailable => {
            return Err(unavailable("Task WIP commit secret scan is unavailable"));
        }
    }

    Ok(Some(eliot_store::TaskWip {
        parent: head,
        commit,
        scan: prepared.key,
    }))
}

struct WipIndex {
    directory: PathBuf,
    index: PathBuf,
}

impl WipIndex {
    fn create(data_root: &Path) -> Result<Self> {
        let parent = data_root.join("task-wip-indexes");
        crate::platform::data_dir::ensure_private_root(&parent)?;
        let id = ulid::Ulid::generate().to_string();
        let directory = parent.join(id);
        crate::platform::data_dir::ensure_private_root(&directory)?;
        Ok(Self {
            index: directory.join("index"),
            directory,
        })
    }
}

impl Drop for WipIndex {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.index);
        let _ = fs::remove_file(self.index.with_extension("lock"));
        let _ = fs::remove_dir(&self.directory);
    }
}

async fn verify_commit(
    git: &GitProbe,
    root: &Path,
    commit: &str,
    parent: &str,
    tree: &str,
    scope: &CommandScope,
    deadline: Instant,
) -> Result<()> {
    let result = git
        .workspace_command(
            root,
            &["rev-parse", "--verify", &format!("{commit}^{{tree}}")],
            deadline,
        )
        .await?;
    require_git_success(result.code, "Task WIP commit tree readback failed")?;
    if parse_oid(&result.stdout, "Task WIP commit tree readback failed")? != tree {
        return Err(unavailable("Task WIP commit tree readback failed"));
    }
    let metadata = git
        .workspace_command(root, &["show", "-s", "--format=%P%x00%B", commit], deadline)
        .await?;
    require_git_success(metadata.code, "Task WIP commit metadata readback failed")?;
    let metadata = String::from_utf8(metadata.stdout)
        .map_err(|_| unavailable("Task WIP commit metadata is invalid"))?;
    let (actual_parent, message) = metadata
        .split_once('\0')
        .ok_or_else(|| unavailable("Task WIP commit metadata is malformed"))?;
    if actual_parent.trim() != parent
        || !message
            .lines()
            .any(|line| line == format!("Swarm-Task: {}", scope.task))
        || !message
            .lines()
            .any(|line| line == format!("Swarm-Gen: {}", scope.r#gen))
    {
        return Err(unavailable("Task WIP commit attribution readback failed"));
    }
    Ok(())
}

fn require_git_success(code: i32, message: &'static str) -> Result<()> {
    if code == 0 {
        Ok(())
    } else {
        Err(unavailable(message))
    }
}

fn parse_oid(bytes: &[u8], message: &'static str) -> Result<String> {
    let text = std::str::from_utf8(bytes).map_err(|_| unavailable(message))?;
    let oid = text.trim();
    if is_git_oid(oid) {
        Ok(oid.to_owned())
    } else {
        Err(unavailable(message))
    }
}

fn unavailable(message: &'static str) -> Error {
    Error::new(ErrorCode::Unavailable, message)
}

//! Git cleanup of a released Task Workspace.

use super::*;
use crate::platform::script_file::Directory;
use crate::workspace_git::git_path_matches;

impl WorkspaceManager {
    pub(super) async fn cleanup_task_git(
        &self,
        workspace: &TaskWorkspaceCustody,
        discard: bool,
        shutdown: watch::Receiver<bool>,
    ) -> Result<bool> {
        let preparation = workspace.git_preparation()?;
        let scope = &workspace.scope;
        let role = workspace.attempt.role;
        let (branch, bound) = self.task_workspace_branch(scope, role).await?;
        let path = Path::new(&preparation.worktree_path);
        if preparation.project != workspace.project_id
            || preparation.requested_branch != branch
            || !task_workspace_path_matches(
                &self.inner.data_root,
                scope,
                role,
                &preparation.worktree_path,
                bound,
            )
        {
            return Err(problem(
                ErrorCode::IdentityChanged,
                "Task checkout or branch changed",
            ));
        }
        prove_task_workspace_mutator_exit(scope, workspace.workspace_process.as_ref()).await?;
        let mut git = WorkspaceGit::new()?;
        let source = git.source(&preparation, None).await?;
        let entries = git.entries(&source.root, None).await?;
        let registered = entries
            .iter()
            .any(|entry| git_path_matches(&entry.path, path));
        let branch_ref = format!("refs/heads/{branch}");
        let branch_tip = git.branch_oid(&source.root, &branch, None).await?;
        if entries.iter().any(|entry| {
            entry.branch.as_ref() == Some(&branch_ref) && !git_path_matches(&entry.path, path)
        }) {
            return Err(problem(
                ErrorCode::Busy,
                "Task branch is in use by another checkout",
            ));
        }
        if observe_worktree_absence(path)?.is_none() {
            require_managed_cleanup_path(&self.inner.data_root, path)?;
            if !registered || observe_worktree_absence(&path.join(".git"))?.is_some() {
                // Git can lose .git or unregister the checkout before deleting all files.
                // Without a preserved tip, only the Owner can discard unknown files.
                if !discard && workspace.archive_oid.is_none() {
                    std::fs::remove_dir(path).map_err(|_| {
                        problem(
                            ErrorCode::Dirty,
                            "Files remain in a Task folder without a checkout",
                        )
                    })?;
                } else {
                    crate::workspace_git::remove_worktree_residue(
                        &self.inner.data_root,
                        &preparation.worktree_path,
                    )?;
                }
            } else {
                let deadline = Instant::now()
                    + Duration::from_secs(crate::config::external_timings().git_secs);
                if role == eliot_core::AttemptRole::Reviewer
                    && let Some(head) = git.reviewer_head(&preparation, deadline).await?
                {
                    git.pin_detached_cleanup(head);
                }
                let (_, _, changed) = git.task_wip_paths(&preparation, deadline).await?;
                if !discard {
                    if let Some(file) = changed.first() {
                        return Err(problem(
                            ErrorCode::Dirty,
                            &format!("Uncommitted changes: {file}"),
                        ));
                    }
                    if path.join(".swarm/task.md").exists() {
                        let dir = Directory::open(&path.join(".swarm"))?;
                        let bytes = crate::platform::script_file::read(&mut dir.file("task.md")?)?;
                        if !self.matches_retained_task_card(workspace, &bytes)? {
                            return Err(problem(
                                ErrorCode::Dirty,
                                "Task card has uncommitted edits",
                            ));
                        }
                    }
                }
            }
        }
        let own = scope.workspace_branch(role);
        let archive = format!("refs/swarm/archive/{}", own.trim_start_matches("swarm/"));
        let mut tip = branch_tip.as_deref();
        if let Some(wip) = &workspace.wip {
            require_task_wip(&preparation, wip, tip.unwrap_or(&wip.parent)).await?;
            tip = Some(&wip.commit);
        }
        let archived = if let Some(oid) = tip {
            self.archive_task_tip(workspace, &archive, oid).await?
        } else {
            false
        };
        if let Some(head) = git.detached_cleanup() {
            self.archive_task_tip(workspace, &format!("{archive}-detached"), head)
                .await?;
        }
        if registered {
            let target = crate::git_monitor::git_path_argument(path)?;
            let mut args = vec!["worktree", "remove"];
            if discard {
                args.push("--force");
            }
            args.extend(["--", &target]);
            // Worktree removal runs a child Git status; it is not a leaf probe.
            let command = GitProbe::new()?
                .prepare_workspace_command_with_config_roots(
                    &source.root,
                    &args,
                    GitBinding {
                        git_dir: &source.git_dir,
                        common_dir: &source.common_dir,
                    },
                    if path.exists() {
                        std::slice::from_ref(&path)
                    } else {
                        &[]
                    },
                    None,
                )
                .await?;
            use crate::scripts::process::{ProcessOutcome, run_check_process};
            match run_check_process(
                command,
                Vec::new(),
                Arc::new(SecretPolicy::default()),
                shutdown,
                None,
                None,
            )
            .await
            {
                ProcessOutcome::Completed(capture) if capture.status.success() => {}
                ProcessOutcome::Completed(capture)
                | ProcessOutcome::Failed {
                    capture: Some(capture),
                    ..
                } => {
                    return Err(problem(
                        ErrorCode::Unavailable,
                        &format!("git worktree remove: {}", capture.stderr.text.trim()),
                    ));
                }
                ProcessOutcome::NotSpawned(error) | ProcessOutcome::ProgramUnrunnable(error) => {
                    return Err(error);
                }
                _ => {
                    return Err(problem(
                        ErrorCode::Unavailable,
                        "git worktree remove interrupted",
                    ));
                }
            }
        }
        if let Some(oid) = branch_tip.as_deref() {
            let gate = self
                .inner
                .store
                .allow_task_branch_removal(
                    scope,
                    archived.then_some(archive.as_str()),
                    tip.unwrap_or(oid),
                )
                .await?;
            self.inner.bus.publish(&gate.events);
            if !gate.value {
                return Ok(false);
            }
            cleanup_git(
                &preparation,
                &["update-ref", "--no-deref", "-d", &branch_ref, oid],
            )
            .await?;
        }
        Ok(true)
    }

    pub(super) async fn archive_task_tip(
        &self,
        workspace: &TaskWorkspaceCustody,
        reference: &str,
        oid: &str,
    ) -> Result<bool> {
        let preparation = workspace.git_preparation()?;
        let holders = cleanup_git(
            &preparation,
            &[
                "for-each-ref",
                "--contains",
                oid,
                "--format=%(refname)",
                "refs/heads/main",
                "refs/swarm/archive",
            ],
        )
        .await?;
        let archived = holders.is_empty()
            || String::from_utf8_lossy(&holders)
                .lines()
                .any(|line| line == reference);
        if holders.is_empty() {
            cleanup_git(
                &preparation,
                &["update-ref", "--no-deref", reference, oid, ""],
            )
            .await?;
        }
        self.inner
            .store
            .track_task_archive(workspace, archived.then_some(reference), oid)
            .await?;
        Ok(archived)
    }

    fn matches_retained_task_card(
        &self,
        workspace: &TaskWorkspaceCustody,
        bytes: &[u8],
    ) -> Result<bool> {
        let scope = &workspace.scope;
        // Use the card's revision only as a lookup key. The card was rendered
        // from the exported definition of that revision; the Attempt's
        // retained copy of the same revision can have moved on since (a
        // definition updated in place), so either copy may reproduce it.
        let revision = std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.strip_prefix("+++\n"))
            .and_then(|text| text.split_once("\n+++\n"))
            .and_then(|(header, _)| toml::from_str::<toml::Table>(header).ok())
            .and_then(|header| header.get("rev").and_then(toml::Value::as_integer))
            .unwrap_or(workspace.attempt.authorized_rev);
        self.inner.store.read(|snapshot| {
            let exported = snapshot.task_cleanup_card_definition(scope, revision)?;
            let history = snapshot.task_request_history(&scope.task, revision)?;
            let retained = workspace
                .task_definition
                .as_ref()
                .filter(|_| revision == workspace.attempt.authorized_rev);
            for definition in retained.into_iter().chain(exported.as_ref()) {
                if crate::work_truth::matches_workspace_card(
                    workspace,
                    revision,
                    definition,
                    history.as_ref(),
                    bytes,
                )? {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }
}

async fn cleanup_git(preparation: &WorkspacePreparation, args: &[&str]) -> Result<Vec<u8>> {
    let output = task_repo_git(preparation, args).await?;
    if output.code != 0 {
        return Err(problem(
            ErrorCode::Unavailable,
            &format!("Git {} failed with exit code {}", args[0], output.code),
        ));
    }
    Ok(output.stdout)
}

//! Durable project-check publication effects.
//!
//! Rule admission and Store dispatch own idempotency. This module consumes only
//! the dedicated passing-check receipt, confirms its managed worktree snapshot,
//! commits locally once, then performs explicitly configured push/PR effects.

use crate::{
    automation,
    common::now_ms,
    git_actions,
    git_monitor::{GitProbe, scope_digests, work_fingerprint_from_snapshot},
    workspace_git::WorkspaceGit,
};
use eliot_core::ErrorCode;
use eliot_core::{
    Agent, CommandState, Error, GitSnapshot, Result, SecretPolicy, WorkspacePreparation,
    api::{
        FrozenGitPublish, GitPublishOutcome, GitPublishTrigger, ProjectGitHubCliView,
        ProjectRegistrationView, is_git_oid,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
#[expect(
    clippy::disallowed_types,
    reason = "Publication prepares the GitHub CLI command for explicitly configured effects."
)]
use tokio::process::Command;
use tokio::{sync::watch, time::Instant};

use crate::scripts::process::{
    ProcessFailure, ProcessOutcome, local_process_command, run_owned_process,
};

pub(crate) struct GitPublishExecution {
    pub state: CommandState,
    pub outcome: Value,
    pub cleanup_view: Option<PathBuf>,
}

pub(crate) struct GitPublishExecutionContext<'a> {
    pub router: &'a crate::router::Router,
    pub data_root: &'a Path,
    pub command_id: &'a str,
    pub frozen: &'a FrozenGitPublish,
    pub registration: &'a ProjectRegistrationView,
    pub agent: &'a Agent,
    pub workspace: &'a WorkspacePreparation,
    pub cancellation: watch::Receiver<bool>,
    pub secret_policy: Arc<SecretPolicy>,
}

pub(crate) struct TemporaryGitIndex {
    directory: PathBuf,
    index_file: PathBuf,
}

impl TemporaryGitIndex {
    pub(crate) fn create(data_root: &Path) -> Result<Self> {
        Self::create_with_prefix(data_root, "publish-index")
    }

    pub(crate) fn create_with_prefix(data_root: &Path, prefix: &str) -> Result<Self> {
        let data_root = fs::canonicalize(data_root).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "private Git publication data root cannot be resolved",
            )
        })?;
        let directory = data_root.join(format!("{prefix}-{}", ulid::Ulid::generate()));
        #[cfg(unix)]
        let create = {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(&directory)
        };
        #[cfg(not(unix))]
        let create = fs::create_dir(&directory);
        create.map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "private Git publication index cannot be created",
            )
        })?;
        Ok(Self {
            index_file: directory.join("index"),
            directory,
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.index_file
    }
}

impl Drop for TemporaryGitIndex {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.index_file.with_extension("lock"));
        let _ = fs::remove_file(&self.index_file);
        let _ = fs::remove_dir(&self.directory);
    }
}

struct PublishCommitContext<'a> {
    router: &'a crate::router::Router,
    data_root: &'a Path,
    command_id: &'a str,
    frozen: &'a FrozenGitPublish,
    registration: &'a ProjectRegistrationView,
    git: &'a GitProbe,
    root: &'a Path,
    commit_oid: String,
    commit_subject: String,
    committed: bool,
    index_file: Option<&'a Path>,
    cancellation: watch::Receiver<bool>,
    secret_policy: Arc<SecretPolicy>,
}

/// Freeze one qualified check event against the current owner registration and
/// exact Store-managed worktree. No mutation occurs during this preparation.
pub(crate) async fn freeze(
    registration: &ProjectRegistrationView,
    agent: &Agent,
    workspace: &WorkspacePreparation,
    trigger: GitPublishTrigger,
) -> Result<FrozenGitPublish> {
    registration.validate()?;
    trigger.validate()?;
    verify_managed_workspace(registration, agent, workspace, &trigger)?;

    let (canonical_workspace, common_dir) = WorkspaceGit::new()?
        .repository_identity(&trigger.workspace)
        .await?;
    if canonical_workspace != trigger.workspace || common_dir != registration.repo_common_dir {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project check workspace Git identity changed",
        ));
    }
    let snapshot = capture_workspace_snapshot(&trigger.workspace).await?;
    let fingerprint = work_fingerprint_from_snapshot(&snapshot)?;
    if fingerprint != trigger.check.fingerprint {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "project check fingerprint no longer matches its worktree",
        ));
    }
    let head_oid = snapshot
        .head
        .clone()
        .filter(|head| is_git_oid(head))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                "project check worktree has no exact HEAD",
            )
        })?;
    let branch = snapshot
        .branch
        .clone()
        .filter(|branch| !branch.is_empty())
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "project check worktree is detached"))?;
    if !is_git_oid(&workspace.base_oid) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "managed project worktree has no exact base OID",
        ));
    }
    verify_base_ancestor(&trigger.workspace, &workspace.base_oid, &head_oid).await?;
    if branch != workspace.requested_branch {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project check branch differs from its managed worktree",
        ));
    }
    reject_unmerged_paths(&snapshot)?;

    let mut endpoint = None;
    let mut github_cli = None;
    let mut credential_helper = None;
    if let Some(remote) = trigger.remote.as_deref() {
        let git = registration.git.as_ref().ok_or_else(|| {
            Error::new(ErrorCode::NotAllowed, "project has no publication approval")
        })?;
        let publication = git.publication.as_ref().ok_or_else(|| {
            Error::new(ErrorCode::NotAllowed, "project has no publication approval")
        })?;
        if publication.hardened.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Hardened GitHub publication requires the journaled Task route",
            ));
        }
        let approved_endpoint = publication.remotes.get(remote).ok_or_else(|| {
            Error::new(ErrorCode::NotAllowed, "publication remote is not approved")
        })?;
        git_actions::validate_approved_endpoint(approved_endpoint)?;
        endpoint = Some(approved_endpoint.clone());
        if trigger.create_pr {
            let gh = publication.github_cli.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "GitHub CLI integration is not configured",
                )
            })?;
            verify_github_integration(gh, approved_endpoint)?;
            github_cli = Some(gh.clone());
        }
        if git.credential_helper == Some(eliot_core::api::GitCredentialHelper::Manager) {
            credential_helper = Some(
                git_actions::resolve_publication_helper(
                    &registration.checkout,
                    &registration.repo_common_dir,
                )
                .await?,
            );
        }
    }

    let frozen = FrozenGitPublish {
        repository: registration.id.clone(),
        registration_revision: registration.revision,
        canonical_checkout: registration.checkout.clone(),
        common_dir: registration.repo_common_dir.clone(),
        workspace: trigger.workspace,
        agent: agent.id.clone(),
        generation: agent.generation,
        source_event_seq: trigger.source_event_seq,
        check: trigger.check,
        head_oid,
        base_oid: workspace.base_oid.clone(),
        branch,
        remote: trigger.remote,
        endpoint,
        create_pr: trigger.create_pr,
        github_cli,
        credential_helper,
        timeout_ms: trigger.timeout_ms,
    };
    frozen.validate()?;
    Ok(frozen)
}

/// Execute local commit and optional owner-approved publication. The Router
/// settles this result durably before acknowledging or cleaning a transport view.
pub(crate) async fn execute(context: GitPublishExecutionContext<'_>) -> GitPublishExecution {
    let GitPublishExecutionContext {
        router,
        data_root,
        command_id,
        frozen,
        registration,
        agent,
        workspace,
        cancellation,
        secret_policy,
    } = context;
    if frozen.validate().is_err()
        || verify_frozen_registration(frozen, registration).is_err()
        || verify_managed_workspace(registration, agent, workspace, &trigger_from_frozen(frozen))
            .is_err()
        || workspace.base_oid != frozen.base_oid
        || router.verify_git_publish_state(frozen).await.is_err()
        || automation::verify_project_registration(data_root, registration)
            .await
            .is_err()
    {
        return execution(
            CommandState::Rejected,
            "native_not_dispatched",
            json!({}),
            None,
        );
    }
    if verify_github_snapshot(frozen).is_err() {
        return execution(
            CommandState::Rejected,
            "native_not_dispatched",
            json!({}),
            None,
        );
    }
    let snapshot = match capture_workspace_snapshot(&frozen.workspace).await {
        Ok(snapshot) => snapshot,
        Err(_) => {
            return execution(
                CommandState::Rejected,
                "git_publish_snapshot_unavailable",
                json!({}),
                None,
            );
        }
    };
    if snapshot_matches_frozen(&snapshot, frozen).is_err() {
        return execution(
            CommandState::Rejected,
            "git_publish_snapshot_changed",
            json!({}),
            None,
        );
    }
    if verify_base_ancestor(&frozen.workspace, &frozen.base_oid, &frozen.head_oid)
        .await
        .is_err()
    {
        return execution(
            CommandState::Rejected,
            "git_publish_branch_not_based_on_managed_base",
            json!({"code":"git_publish_branch_not_based_on_managed_base"}),
            None,
        );
    }
    if snapshot.dirty.is_empty() && (frozen.remote.is_none() || frozen.head_oid == frozen.base_oid)
    {
        return execution(
            CommandState::Applied,
            "git_publish_no_changes",
            json!({"code":"git_publish_no_changes"}),
            None,
        );
    }

    let git = match GitProbe::new() {
        Ok(git) => git,
        Err(_) => {
            return execution(
                CommandState::Rejected,
                "native_not_dispatched",
                json!({}),
                None,
            );
        }
    };
    let root = Path::new(&frozen.workspace);
    let timeout = Duration::from_millis(frozen.timeout_ms as u64);
    let existing_commit = snapshot.dirty.is_empty();
    let existing_commit_subject = if existing_commit {
        let Some(deadline) = Instant::now().checked_add(timeout) else {
            return execution(
                CommandState::Rejected,
                "git_publish_timeout_unrepresentable",
                json!({"code":"git_publish_timeout_unrepresentable"}),
                None,
            );
        };
        match read_git_line(&git, root, &["log", "-1", "--format=%s"], deadline).await {
            Ok(subject) if eliot_core::api::validate_git_publish_subject(&subject).is_ok() => {
                Some(subject)
            }
            Ok(_) => {
                return execution(
                    CommandState::Rejected,
                    "git_publish_existing_commit_subject_invalid",
                    json!({"code":"git_publish_existing_commit_subject_invalid"}),
                    None,
                );
            }
            Err(_) => {
                return execution(
                    CommandState::Rejected,
                    "git_publish_existing_commit_readback_failed",
                    json!({"code":"git_publish_existing_commit_readback_failed"}),
                    None,
                );
            }
        }
    } else {
        None
    };
    let checked_contents = if existing_commit {
        None
    } else {
        match changed_contents(root, &snapshot) {
            Ok(contents)
                if git
                    .work_fingerprint(&frozen.workspace)
                    .await
                    .ok()
                    .as_deref()
                    == Some(frozen.check.fingerprint.as_str()) =>
            {
                Some(contents)
            }
            _ => {
                return execution(
                    CommandState::Rejected,
                    "git_publish_snapshot_changed",
                    json!({}),
                    None,
                );
            }
        }
    };
    let private_index = if existing_commit {
        None
    } else {
        match TemporaryGitIndex::create(data_root) {
            Ok(index) => Some(index),
            Err(_) => {
                return execution(
                    CommandState::Rejected,
                    "native_not_dispatched",
                    json!({}),
                    None,
                );
            }
        }
    };
    let index_file = private_index.as_ref().map(TemporaryGitIndex::path);
    if let Some(index_file) = index_file {
        for args in [["read-tree", frozen.head_oid.as_str()], ["add", "--all"]] {
            let staged = match git
                .workspace_effect_command_with_index(
                    root,
                    &args,
                    index_file,
                    timeout,
                    Arc::clone(&secret_policy),
                    cancellation.clone(),
                )
                .await
            {
                Ok(outcome) => outcome,
                Err(_) => {
                    return execution(
                        CommandState::Rejected,
                        "native_not_dispatched",
                        json!({}),
                        None,
                    );
                }
            };
            match effect_exit(&staged) {
                Some(0) if effect_quiescent(&staged) => {}
                _ if effect_failed_definitely(&staged) => {
                    return execution(
                        CommandState::Failed,
                        "git_publish_stage_failed",
                        json!({"code":"git_publish_stage_failed"}),
                        None,
                    );
                }
                _ => {
                    return execution(
                        CommandState::Unknown,
                        "git_publish_stage_outcome_unknown",
                        json!({"code":"git_publish_stage_outcome_unknown"}),
                        None,
                    );
                }
            }
        }

        let staged_diff = match git
            .workspace_effect_command_with_index(
                root,
                &["diff", "--cached", "--quiet"],
                index_file,
                timeout,
                Arc::clone(&secret_policy),
                cancellation.clone(),
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(_) => {
                return execution(
                    CommandState::Rejected,
                    "native_not_dispatched",
                    json!({}),
                    None,
                );
            }
        };
        match effect_exit(&staged_diff) {
            Some(0) if effect_quiescent(&staged_diff) => {
                return execution(
                    CommandState::Applied,
                    "git_publish_no_changes",
                    json!({"code":"git_publish_no_changes"}),
                    None,
                );
            }
            Some(1) if effect_quiescent(&staged_diff) => {}
            _ if effect_failed_definitely(&staged_diff) => {
                return execution(
                    CommandState::Failed,
                    "git_publish_index_read_failed",
                    json!({"code":"git_publish_index_read_failed"}),
                    None,
                );
            }
            _ => {
                return execution(
                    CommandState::Unknown,
                    "git_publish_index_read_unknown",
                    json!({"code":"git_publish_index_read_unknown"}),
                    None,
                );
            }
        }
    }

    if !matches!(
        read_branch_and_head(&git, root, timeout).await,
        Ok((branch, head)) if branch == frozen.branch && head == frozen.head_oid
    ) {
        return execution(
            CommandState::Failed,
            "git_publish_head_changed_before_commit",
            json!({"code":"git_publish_head_changed_before_commit"}),
            None,
        );
    }
    if router.verify_git_publish_state(frozen).await.is_err() {
        return execution(
            CommandState::Failed,
            "git_publish_state_changed_before_commit",
            json!({"code":"git_publish_state_changed_before_commit"}),
            None,
        );
    }
    if *cancellation.borrow() {
        return execution(
            CommandState::Failed,
            "git_publish_cancelled_before_commit",
            json!({"code":"git_publish_cancelled_before_commit"}),
            None,
        );
    }
    if router.verify_git_publish_state(frozen).await.is_err()
        || automation::verify_project_registration(data_root, registration)
            .await
            .is_err()
    {
        return execution(
            CommandState::Failed,
            "git_publish_authority_changed_before_commit",
            json!({"code":"git_publish_authority_changed_before_commit"}),
            None,
        );
    }
    if existing_commit {
        let commit_oid = frozen.head_oid.clone();
        let commit_subject = existing_commit_subject.unwrap_or_default();
        return publish_commit(PublishCommitContext {
            router,
            data_root,
            command_id,
            frozen,
            registration,
            git: &git,
            root,
            commit_oid,
            commit_subject,
            committed: false,
            index_file: None,
            cancellation,
            secret_policy,
        })
        .await;
    }

    let Some(contents) = checked_contents.as_ref() else {
        return execution(
            CommandState::Failed,
            "git_publish_contents_unavailable",
            json!({}),
            None,
        );
    };
    let Some(index_file) = index_file else {
        return execution(
            CommandState::Failed,
            "git_publish_temporary_index_missing",
            json!({}),
            None,
        );
    };
    let tree = match checked_commit_tree(&git, root, frozen, contents, index_file, timeout).await {
        Ok(tree) => tree,
        Err(_) => {
            return execution(
                CommandState::Failed,
                "git_publish_staged_tree_changed",
                json!({"code":"git_publish_staged_tree_changed"}),
                None,
            );
        }
    };
    let subject = frozen.check.subject.as_str();
    let commit_args = [
        "-c",
        "commit.gpgSign=false",
        "commit-tree",
        tree.as_str(),
        "-p",
        frozen.head_oid.as_str(),
        "--no-gpg-sign",
        "-m",
        subject,
    ];
    let committed = match git
        .workspace_effect_command_with_index(
            root,
            &commit_args,
            index_file,
            timeout,
            Arc::clone(&secret_policy),
            cancellation.clone(),
        )
        .await
    {
        Ok(outcome) => outcome,
        Err(_) => {
            return execution(
                CommandState::Rejected,
                "native_not_dispatched",
                json!({}),
                None,
            );
        }
    };
    let commit_object = match &committed {
        ProcessOutcome::Completed(capture) if capture.stdout_complete => {
            std::str::from_utf8(&capture.stdout).ok().map(str::trim)
        }
        _ => None,
    };
    let Some(commit_object) = commit_object.filter(|oid| is_git_oid(oid)) else {
        let state = if effect_failed_definitely(&committed) {
            CommandState::Failed
        } else {
            CommandState::Unknown
        };
        return execution(state, "git_publish_commit_object_unproven", json!({}), None);
    };
    if router.verify_git_publish_state(frozen).await.is_err()
        || automation::verify_project_registration(data_root, registration)
            .await
            .is_err()
        || *cancellation.borrow()
    {
        return execution(
            CommandState::Failed,
            "git_publish_authority_changed_before_ref",
            json!({}),
            None,
        );
    }
    let branch_ref = format!("refs/heads/{}", frozen.branch);
    let updated = match git
        .workspace_effect_command_with_index(
            root,
            &[
                "update-ref",
                "--no-deref",
                &branch_ref,
                commit_object,
                &frozen.head_oid,
            ],
            index_file,
            timeout,
            Arc::clone(&secret_policy),
            cancellation.clone(),
        )
        .await
    {
        Ok(outcome) if effect_quiescent(&outcome) => outcome,
        _ => {
            return execution(
                CommandState::Unknown,
                "git_publish_commit_ref_unknown",
                json!({}),
                None,
            );
        }
    };
    let commit_oid = match verify_commit_readback(&git, root, frozen, index_file, timeout).await {
        Ok(Some(oid)) if oid == commit_object => oid,
        Ok(None) if effect_failed_definitely(&updated) => {
            return execution(
                CommandState::Failed,
                "git_publish_commit_failed",
                json!({"code":"git_publish_commit_failed"}),
                None,
            );
        }
        _ => {
            return execution(
                CommandState::Unknown,
                "git_publish_commit_readback_unknown",
                json!({"code":"git_publish_commit_outcome_unknown"}),
                None,
            );
        }
    };

    publish_commit(PublishCommitContext {
        router,
        data_root,
        command_id,
        frozen,
        registration,
        git: &git,
        root,
        commit_oid,
        commit_subject: frozen.check.subject.clone(),
        committed: true,
        index_file: Some(index_file),
        cancellation,
        secret_policy,
    })
    .await
}

async fn publish_commit(context: PublishCommitContext<'_>) -> GitPublishExecution {
    let PublishCommitContext {
        router,
        data_root,
        command_id,
        frozen,
        registration,
        git,
        root,
        commit_oid,
        commit_subject,
        committed,
        index_file,
        cancellation,
        secret_policy,
    } = context;
    let timeout = Duration::from_millis(frozen.timeout_ms as u64);
    if router.verify_git_publish_state(frozen).await.is_err()
        || verify_committed_workspace(git, root, &frozen.branch, &commit_oid, timeout, index_file)
            .await
            .is_err()
        || automation::verify_project_registration(data_root, registration)
            .await
            .is_err()
    {
        return execution(
            CommandState::Failed,
            "git_publish_state_changed_after_commit",
            json!({"code":"git_publish_state_changed_after_commit","commit_oid":commit_oid}),
            None,
        );
    }

    let mut remote_ref = None;
    let mut cleanup_view = None;
    if frozen.remote.is_some() {
        let pushed = git_actions::push_project_publish(
            data_root,
            command_id,
            frozen,
            registration,
            &commit_oid,
            cancellation.clone(),
        )
        .await;
        if pushed.state != CommandState::Applied {
            let state = if pushed.state == CommandState::Unknown {
                CommandState::Unknown
            } else {
                CommandState::Failed
            };
            return execution(
                state,
                pushed.code,
                json!({"code":pushed.code,"commit_oid":commit_oid}),
                pushed.cleanup_view,
            );
        }
        remote_ref = pushed.remote_ref;
        cleanup_view = pushed.cleanup_view;
    }

    let mut pull_request_url = None;
    if frozen.create_pr {
        let Some(gh) = frozen.github_cli.as_ref() else {
            return execution(
                CommandState::Failed,
                "git_publish_pr_integration_missing",
                json!({"code":"git_publish_pr_integration_missing","commit_oid":commit_oid}),
                cleanup_view,
            );
        };
        if *cancellation.borrow() {
            return execution(
                CommandState::Failed,
                "git_publish_cancelled_before_pr",
                json!({"code":"git_publish_cancelled_before_pr","commit_oid":commit_oid,"remote_ref":remote_ref}),
                cleanup_view,
            );
        }
        if router.verify_git_publish_state(frozen).await.is_err()
            || verify_committed_workspace(
                git,
                root,
                &frozen.branch,
                &commit_oid,
                timeout,
                index_file,
            )
            .await
            .is_err()
            || automation::verify_project_registration(data_root, registration)
                .await
                .is_err()
            || verify_github_snapshot(frozen).is_err()
        {
            return execution(
                CommandState::Failed,
                "git_publish_pr_authority_changed_before_create",
                json!({"code":"git_publish_pr_authority_changed_before_create","commit_oid":commit_oid,"remote_ref":remote_ref}),
                cleanup_view,
            );
        }
        match lookup_pull_request(
            gh,
            &frozen.branch,
            &frozen.workspace,
            &secret_policy,
            timeout,
            cancellation.clone(),
        )
        .await
        {
            Ok(Some(url)) => pull_request_url = Some(url),
            Ok(None) => {
                let created = match create_pull_request(
                    gh,
                    &frozen.branch,
                    &frozen.workspace,
                    &frozen.check.subject,
                    &secret_policy,
                    timeout,
                    cancellation.clone(),
                )
                .await
                {
                    Ok(outcome) => outcome,
                    Err(_) => {
                        return execution(
                            CommandState::Failed,
                            "git_publish_pr_spawn_failed",
                            json!({"code":"git_publish_pr_spawn_failed","commit_oid":commit_oid,"remote_ref":remote_ref}),
                            cleanup_view,
                        );
                    }
                };
                if !effect_quiescent(&created) {
                    return execution(
                        CommandState::Unknown,
                        "git_publish_pr_quiescence_unknown",
                        json!({"code":"git_publish_pr_outcome_unknown","commit_oid":commit_oid,"remote_ref":remote_ref}),
                        None,
                    );
                }
                if automation::verify_project_registration(data_root, registration)
                    .await
                    .is_err()
                    || verify_github_snapshot(frozen).is_err()
                {
                    return execution(
                        CommandState::Unknown,
                        "git_publish_pr_authority_readback_unknown",
                        json!({"code":"git_publish_pr_outcome_unknown","commit_oid":commit_oid,"remote_ref":remote_ref}),
                        None,
                    );
                }
                match lookup_pull_request(
                    gh,
                    &frozen.branch,
                    &frozen.workspace,
                    &secret_policy,
                    timeout,
                    cancellation,
                )
                .await
                {
                    Ok(Some(url)) => pull_request_url = Some(url),
                    _ => {
                        return execution(
                            CommandState::Unknown,
                            "git_publish_pr_readback_unknown",
                            json!({"code":"git_publish_pr_outcome_unknown","commit_oid":commit_oid,"remote_ref":remote_ref}),
                            None,
                        );
                    }
                }
            }
            Err(_) => {
                return execution(
                    CommandState::Failed,
                    "git_publish_pr_lookup_failed",
                    json!({"code":"git_publish_pr_lookup_failed","commit_oid":commit_oid,"remote_ref":remote_ref}),
                    cleanup_view,
                );
            }
        }
    }

    let outcome = GitPublishOutcome {
        commit_oid,
        commit_subject,
        committed,
        remote_ref,
        pull_request_url,
    };
    if outcome.validate_for(frozen).is_err() {
        return execution(
            CommandState::Unknown,
            "git_publish_result_binding_invalid",
            json!({"code":"git_publish_result_binding_invalid"}),
            None,
        );
    }
    execution(
        CommandState::Applied,
        "git_publish_applied",
        serde_json::to_value(outcome)
            .unwrap_or_else(|_| json!({"code":"git_publish_result_encode_failed"})),
        cleanup_view,
    )
}

fn execution(
    state: CommandState,
    code: &str,
    mut outcome: Value,
    cleanup_view: Option<PathBuf>,
) -> GitPublishExecution {
    if !outcome.is_object() {
        outcome = json!({});
    }
    if let Some(object) = outcome.as_object_mut() {
        object
            .entry("code")
            .or_insert_with(|| Value::String(code.to_owned()));
    }
    GitPublishExecution {
        state,
        outcome,
        cleanup_view: if state == CommandState::Unknown {
            None
        } else {
            cleanup_view
        },
    }
}

fn verify_managed_workspace(
    registration: &ProjectRegistrationView,
    agent: &Agent,
    workspace: &WorkspacePreparation,
    trigger: &GitPublishTrigger,
) -> Result<()> {
    if agent.id != trigger.agent
        || agent.generation != trigger.generation
        || agent.active_turn.is_some()
        || agent.workspace.as_deref() != Some(trigger.workspace.as_str())
        || workspace.agent != agent.id
        || workspace.target_generation != agent.generation
        || workspace.phase != eliot_core::WorkspacePhase::Ready
        || workspace.worktree_path != trigger.workspace
        || workspace.worktree_path == registration.checkout
        || workspace.project != registration.checkout
        || workspace.repo_path != registration.checkout
        || workspace.repo_common_dir != registration.repo_common_dir
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.publish requires the exact ready managed worktree generation",
        ));
    }
    Ok(())
}

fn verify_frozen_registration(
    frozen: &FrozenGitPublish,
    registration: &ProjectRegistrationView,
) -> Result<()> {
    registration.validate()?;
    if !frozen.matches_registration(registration) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.publish registration snapshot is stale",
        ));
    }
    let trigger = trigger_from_frozen(frozen);
    verify_git_approval(registration, &trigger, frozen)?;
    Ok(())
}

fn verify_git_approval(
    registration: &ProjectRegistrationView,
    trigger: &GitPublishTrigger,
    frozen: &FrozenGitPublish,
) -> Result<()> {
    let approved = registration
        .git
        .as_ref()
        .and_then(|git| git.publication.as_ref());
    match (&frozen.remote, &frozen.endpoint) {
        (Some(remote), Some(endpoint))
            if approved.and_then(|approved| approved.remotes.get(remote)) == Some(endpoint) => {}
        (None, None) if !frozen.create_pr => {}
        _ => {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.publish remote is no longer approved",
            ));
        }
    }
    if frozen.create_pr
        && approved.and_then(|approved| approved.github_cli.as_ref()) != frozen.github_cli.as_ref()
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.publish GitHub CLI integration is no longer approved",
        ));
    }
    let helper_approved = frozen.remote.is_some()
        && registration
            .git
            .as_ref()
            .and_then(|git| git.credential_helper)
            == Some(eliot_core::api::GitCredentialHelper::Manager);
    if helper_approved != frozen.credential_helper.is_some() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.publish credential helper approval changed",
        ));
    }
    if trigger.check != frozen.check
        || trigger.repository != frozen.repository
        || trigger.agent != frozen.agent
        || trigger.generation != frozen.generation
        || trigger.workspace != frozen.workspace
        || trigger.source_event_seq != frozen.source_event_seq
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.publish check binding changed",
        ));
    }
    Ok(())
}

fn trigger_from_frozen(frozen: &FrozenGitPublish) -> GitPublishTrigger {
    GitPublishTrigger {
        repository: frozen.repository.clone(),
        remote: frozen.remote.clone(),
        create_pr: frozen.create_pr,
        timeout_ms: frozen.timeout_ms,
        source_event_seq: frozen.source_event_seq,
        check: frozen.check.clone(),
        agent: frozen.agent.clone(),
        generation: frozen.generation,
        workspace: frozen.workspace.clone(),
    }
}

async fn capture_workspace_snapshot(workspace: &str) -> Result<GitSnapshot> {
    let snapshot = GitProbe::new()?
        .probe(workspace, None, None, &[], now_ms())
        .await?;
    if !snapshot.complete {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Git cannot provide a complete publication snapshot",
        ));
    }
    Ok(snapshot)
}

async fn verify_base_ancestor(workspace: &str, base_oid: &str, head_oid: &str) -> Result<()> {
    if !is_git_oid(base_oid) || !is_git_oid(head_oid) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "publication base or HEAD is not an exact OID",
        ));
    }
    let root = Path::new(workspace);
    let git = GitProbe::new()?;
    let deadline = Instant::now() + Duration::from_secs(15);
    let result = git
        .workspace_command(
            root,
            &["merge-base", "--is-ancestor", base_oid, head_oid],
            deadline,
        )
        .await?;
    match result.code {
        0 => Ok(()),
        1 => Err(Error::new(
            ErrorCode::NotAllowed,
            "managed publication branch no longer descends from its frozen base",
        )),
        _ => Err(Error::new(
            ErrorCode::Unavailable,
            "Git could not verify the managed publication base",
        )),
    }
}

fn snapshot_matches_frozen(snapshot: &GitSnapshot, frozen: &FrozenGitPublish) -> Result<()> {
    let fingerprint = work_fingerprint_from_snapshot(snapshot)?;
    if fingerprint != frozen.check.fingerprint
        || snapshot.head.as_deref() != Some(frozen.head_oid.as_str())
        || snapshot.branch.as_deref() != Some(frozen.branch.as_str())
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "managed worktree differs from the passed project check snapshot",
        ));
    }
    reject_unmerged_paths(snapshot)
}

fn reject_unmerged_paths(snapshot: &GitSnapshot) -> Result<()> {
    if snapshot
        .dirty
        .iter()
        .any(|path| path.status.chars().take(2).any(|state| state == 'U'))
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "git.publish does not commit an unmerged worktree",
        ));
    }
    Ok(())
}

pub(crate) fn verify_github_integration(gh: &ProjectGitHubCliView, endpoint: &str) -> Result<()> {
    gh.validate()?;
    validate_github_paths(gh)?;
    if !endpoint_matches_github(endpoint, gh)? {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "publication remote does not match its Owner-selected GitHub repository",
        ));
    }
    Ok(())
}

fn verify_github_snapshot(frozen: &FrozenGitPublish) -> Result<()> {
    if let Some(gh) = &frozen.github_cli {
        let endpoint = frozen
            .endpoint
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "GitHub publication has no remote"))?;
        verify_github_integration(gh, endpoint)?;
    }
    Ok(())
}

fn endpoint_matches_github(endpoint: &str, gh: &ProjectGitHubCliView) -> Result<bool> {
    let url = reqwest::Url::parse(endpoint).map_err(|_| {
        Error::new(
            ErrorCode::NotAllowed,
            "GitHub publication remote must be a direct URL",
        )
    })?;
    if url.scheme() != "https"
        || url.username() != ""
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !url
            .host_str()
            .is_some_and(|host| host.eq_ignore_ascii_case(&gh.host))
    {
        return Ok(false);
    }
    let mut path = url.path().trim_matches('/').to_owned();
    if let Some(without_git) = path.strip_suffix(".git") {
        path = without_git.to_owned();
    }
    Ok(path == gh.repository)
}

fn changed_contents(root: &Path, snapshot: &GitSnapshot) -> Result<BTreeMap<String, String>> {
    let contents = scope_digests(
        root,
        snapshot.dirty.iter().flat_map(|entry| {
            std::iter::once(entry.path.as_str()).chain(entry.original_path.as_deref())
        }),
    )?;
    if contents.values().any(|digest| digest == "other") {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "publication contains a non-file change",
        ));
    }
    Ok(contents)
}

async fn checked_commit_tree(
    git: &GitProbe,
    root: &Path,
    frozen: &FrozenGitPublish,
    contents: &BTreeMap<String, String>,
    index_file: &Path,
    timeout: Duration,
) -> Result<String> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "git.publish timeout is out of range"))?;
    let tree = read_git_line_with_index(git, root, &["write-tree"], index_file, deadline).await?;
    if !is_git_oid(&tree) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git staged tree is invalid",
        ));
    }
    let snapshot = capture_workspace_snapshot(&frozen.workspace).await?;
    let diff = git
        .workspace_command_with_index(
            root,
            &["diff", "--quiet", &tree, "--"],
            index_file,
            deadline,
        )
        .await?;
    if diff.code != 0
        || snapshot.head.as_deref() != Some(frozen.head_oid.as_str())
        || snapshot.branch.as_deref() != Some(frozen.branch.as_str())
        || changed_contents(root, &snapshot)? != *contents
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Git staged tree differs from the checked worktree",
        ));
    }
    Ok(tree)
}

async fn read_branch_and_head(
    git: &GitProbe,
    root: &Path,
    timeout: Duration,
) -> Result<(String, String)> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "git.publish timeout is out of range"))?;
    let branch = read_git_line(
        git,
        root,
        &["symbolic-ref", "--quiet", "--short", "HEAD"],
        deadline,
    )
    .await?;
    let head = read_git_line(git, root, &["rev-parse", "--verify", "HEAD"], deadline).await?;
    if !is_git_oid(&head) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "git.publish HEAD readback is invalid",
        ));
    }
    Ok((branch, head))
}

async fn verify_commit_readback(
    git: &GitProbe,
    root: &Path,
    frozen: &FrozenGitPublish,
    index_file: &Path,
    timeout: Duration,
) -> Result<Option<String>> {
    let (branch, head) = read_branch_and_head(git, root, timeout).await?;
    if head == frozen.head_oid {
        return Ok(None);
    }
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "git.publish timeout is out of range"))?;
    let parent = read_git_line(git, root, &["rev-parse", "--verify", "HEAD^"], deadline).await?;
    let subject = read_git_line(git, root, &["log", "-1", "--format=%s"], deadline).await?;
    let worktree_diff = git
        .workspace_command_with_index(
            root,
            &["diff", "--quiet", head.as_str(), "--"],
            index_file,
            deadline,
        )
        .await?;
    let untracked = git
        .workspace_command_with_index(
            root,
            &["ls-files", "--others", "--exclude-standard", "-z"],
            index_file,
            deadline,
        )
        .await?;
    if branch != frozen.branch
        || parent != frozen.head_oid
        || subject != frozen.check.subject
        || worktree_diff.code != 0
        || untracked.code != 0
        || !untracked.stdout.is_empty()
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "git.publish commit readback does not prove the exact checked tree",
        ));
    }
    Ok(Some(head))
}

async fn verify_committed_workspace(
    git: &GitProbe,
    root: &Path,
    branch: &str,
    commit_oid: &str,
    timeout: Duration,
    index_file: Option<&Path>,
) -> Result<()> {
    let (actual_branch, actual_head) = read_branch_and_head(git, root, timeout).await?;
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "git.publish timeout is out of range"))?;
    let diff_args = ["diff", "--quiet", commit_oid, "--"];
    let untracked_args = ["ls-files", "--others", "--exclude-standard", "-z"];
    let (worktree_diff, untracked) = match index_file {
        Some(index_file) => (
            git.workspace_command_with_index(root, &diff_args, index_file, deadline)
                .await?,
            git.workspace_command_with_index(root, &untracked_args, index_file, deadline)
                .await?,
        ),
        None => (
            git.workspace_command(root, &diff_args, deadline).await?,
            git.workspace_command(root, &untracked_args, deadline)
                .await?,
        ),
    };
    if actual_branch != branch
        || actual_head != commit_oid
        || worktree_diff.code != 0
        || untracked.code != 0
        || !untracked.stdout.is_empty()
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "managed worktree changed after its publication commit",
        ));
    }
    Ok(())
}

async fn read_git_line(
    git: &GitProbe,
    root: &Path,
    args: &[&str],
    deadline: Instant,
) -> Result<String> {
    let output = git.workspace_command(root, args, deadline).await?;
    parse_git_line(output.code, &output.stdout)
}

async fn read_git_line_with_index(
    git: &GitProbe,
    root: &Path,
    args: &[&str],
    index_file: &Path,
    deadline: Instant,
) -> Result<String> {
    let output = git
        .workspace_command_with_index(root, args, index_file, deadline)
        .await?;
    parse_git_line(output.code, &output.stdout)
}

fn parse_git_line(code: i32, stdout: &[u8]) -> Result<String> {
    if code != 0 {
        return Err(Error::new(ErrorCode::Unavailable, "Git readback failed"));
    }
    let text = std::str::from_utf8(stdout)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Git readback is not UTF-8"))?;
    let line = text.trim_end_matches(['\r', '\n']);
    if line.is_empty()
        || line
            .chars()
            .any(|character| matches!(character, '\r' | '\n'))
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git readback is malformed",
        ));
    }
    Ok(line.to_owned())
}

fn effect_exit(outcome: &ProcessOutcome) -> Option<i32> {
    match outcome {
        ProcessOutcome::Completed(capture) => capture.status.code(),
        ProcessOutcome::Failed {
            capture: Some(capture),
            ..
        } => capture.status.code(),
        ProcessOutcome::Failed { capture: None, .. }
        | ProcessOutcome::NotSpawned(_)
        | ProcessOutcome::ProgramUnrunnable(_)
        | ProcessOutcome::Unknown { .. } => None,
    }
}

fn effect_quiescent(outcome: &ProcessOutcome) -> bool {
    match outcome {
        ProcessOutcome::Completed(_)
        | ProcessOutcome::NotSpawned(_)
        | ProcessOutcome::ProgramUnrunnable(_) => true,
        ProcessOutcome::Failed {
            capture: Some(_), ..
        } => true,
        ProcessOutcome::Failed { capture: None, .. } => false,
        ProcessOutcome::Unknown { quiescent, .. } => *quiescent,
    }
}

fn effect_failed_definitely(outcome: &ProcessOutcome) -> bool {
    matches!(
        outcome,
        ProcessOutcome::NotSpawned(_)
            | ProcessOutcome::ProgramUnrunnable(_)
            | ProcessOutcome::Failed {
                reason: ProcessFailure::Exit,
                capture: Some(_),
            }
    )
}

async fn lookup_pull_request(
    gh: &ProjectGitHubCliView,
    branch: &str,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<Option<String>> {
    let repo = format!("{}/{}", gh.host, gh.repository);
    let args = [
        "pr",
        "list",
        "--repo",
        repo.as_str(),
        "--head",
        branch,
        "--base",
        gh.base_ref.as_str(),
        "--state",
        "open",
        "--json",
        "url,headRefName,baseRefName",
        "--limit",
        "2",
    ];
    let outcome = run_gh(gh, &args, workspace, policy, timeout, cancellation).await?;
    let capture = match outcome {
        ProcessOutcome::Completed(capture)
            if capture.status.success() && capture.stdout_complete =>
        {
            capture
        }
        _ => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "GitHub PR readback failed",
            ));
        }
    };
    let rows: Vec<Value> = serde_json::from_slice(&capture.stdout).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR readback is malformed",
        )
    })?;
    if rows.len() > 1 {
        return Err(Error::new(
            ErrorCode::BadState,
            "multiple open PRs match the publication branch",
        ));
    }
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    if row.get("headRefName").and_then(Value::as_str) != Some(branch)
        || row.get("baseRefName").and_then(Value::as_str) != Some(gh.base_ref.as_str())
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR readback binding differs",
        ));
    }
    let url = row
        .get("url")
        .and_then(Value::as_str)
        .filter(|url| url.starts_with("https://"))
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "GitHub PR URL is invalid"))?;
    Ok(Some(url.to_owned()))
}

async fn create_pull_request(
    gh: &ProjectGitHubCliView,
    branch: &str,
    workspace: &str,
    subject: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<ProcessOutcome> {
    let repo = format!("{}/{}", gh.host, gh.repository);
    let args = [
        "pr",
        "create",
        "--repo",
        repo.as_str(),
        "--head",
        branch,
        "--base",
        gh.base_ref.as_str(),
        "--title",
        subject,
        "--body",
        "",
    ];
    let command = build_gh_command(gh, &args, workspace)?;
    Ok(run_owned_process(
        command,
        Vec::new(),
        timeout,
        Arc::clone(policy),
        cancellation,
    )
    .await)
}

pub(crate) async fn run_gh(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<ProcessOutcome> {
    let command = build_gh_command(gh, args, workspace)?;
    Ok(run_owned_process(
        command,
        Vec::new(),
        timeout,
        Arc::clone(policy),
        cancellation,
    )
    .await)
}

#[expect(
    clippy::disallowed_types,
    reason = "This builder freezes the GitHub CLI child command for one publication effect."
)]
fn build_gh_command(gh: &ProjectGitHubCliView, args: &[&str], workspace: &str) -> Result<Command> {
    let mut command = local_process_command(&gh.program)?;
    command
        .current_dir(workspace)
        .env("GH_CONFIG_DIR", &gh.config_dir)
        .env("GH_HOST", &gh.host)
        .env("GH_PROMPT_DISABLED", "1")
        .env("GH_NO_UPDATE_NOTIFIER", "1")
        .env("GH_PAGER", "")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .args(args);
    Ok(command)
}

const TASK_PR_TIMEOUT: Duration = Duration::from_secs(60);
const TASK_PR_API_VERSION: &str = "X-GitHub-Api-Version: 2026-03-10";

pub(crate) enum TaskPrRead {
    Match(eliot_store::TaskPrReceipt),
    Absent,
    Prior,
    Conflict,
}

/// Resolve the native repository id through the Owner-selected GitHub CLI.
/// The endpoint check is deliberately performed before any forge effect.
pub(crate) async fn task_pr_repository(
    gh: &ProjectGitHubCliView,
    endpoint: &str,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<u64> {
    task_github_repository(
        gh,
        endpoint,
        workspace,
        policy,
        TASK_PR_TIMEOUT,
        cancellation,
    )
    .await
}

pub(crate) async fn task_github_repository(
    gh: &ProjectGitHubCliView,
    endpoint: &str,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<u64> {
    verify_github_integration(gh, endpoint)?;
    let path = format!("repos/{}", gh.repository);
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        "GET",
        "-H",
        TASK_PR_API_VERSION,
        path.as_str(),
    ];
    let value = task_gh_json(
        gh,
        &args,
        Vec::new(),
        workspace,
        policy,
        timeout,
        cancellation,
    )
    .await?;
    value
        .get("id")
        .and_then(Value::as_u64)
        .filter(|id| *id != 0)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "GitHub repository id is invalid",
            )
        })
}

/// Read the configured external CI evidence for one immutable outgoing OID.
///
/// The forge response is deliberately reduced to the Store's observation
/// shape.  No remote URL, raw response, or unrecognised provider literal is
/// retained.  A malformed or incomplete probe is unreadable for every
/// requirement of that kind; an empty, complete result is missing.
pub(crate) async fn read_task_external_ci(
    gh: &ProjectGitHubCliView,
    oid: &str,
    requirements: &BTreeMap<String, eliot_core::api::ExternalCiCheck>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> BTreeMap<String, eliot_store::ExternalCiObservation> {
    use eliot_core::api::ExternalCiKind::{CheckRun, CommitStatus};
    use eliot_store::ExternalCiObservation;

    if !is_git_oid(oid)
        || timeout.is_zero()
        || gh.validate().is_err()
        || validate_github_paths(gh).is_err()
    {
        return requirements
            .keys()
            .map(|key| (key.clone(), ExternalCiObservation::unreadable()))
            .collect();
    }
    let fetch = |kind, cancellation| async move {
        if !requirements.values().any(|check| check.kind == kind) {
            return None;
        }
        let route = match kind {
            CheckRun => "check-runs",
            CommitStatus => "statuses",
        };
        let path = format!("repos/{}/commits/{oid}/{route}", gh.repository);
        let mut args = vec![
            "api",
            "--hostname",
            &gh.host,
            "--method",
            "GET",
            "-H",
            TASK_PR_API_VERSION,
            "--paginate",
            "--slurp",
            "-f",
            "per_page=100",
            &path,
        ];
        if kind == CheckRun {
            args.extend(["-f", "filter=latest"]);
        }
        task_gh_json(
            gh,
            &args,
            Vec::new(),
            workspace,
            policy,
            timeout,
            cancellation,
        )
        .await
        .ok()
    };
    let (check_runs, statuses) = tokio::join!(
        fetch(CheckRun, cancellation.clone()),
        fetch(CommitStatus, cancellation)
    );
    let check_runs = check_runs.as_ref().and_then(github_check_rows);
    let statuses = statuses.as_ref().and_then(github_status_rows);

    requirements
        .iter()
        .map(|(key, check)| {
            let observation = match check.kind {
                CheckRun => check_runs
                    .as_deref()
                    .and_then(|rows| observe_check_run(rows, oid, check)),
                CommitStatus => statuses
                    .as_deref()
                    .and_then(|rows| observe_commit_status(rows, check)),
            }
            .unwrap_or_else(ExternalCiObservation::unreadable);
            (key.clone(), observation)
        })
        .collect()
}

fn github_check_rows(value: &Value) -> Option<Vec<&Value>> {
    let pages = value.as_array()?.as_slice();
    let expected = usize::try_from(pages.first()?.get("total_count")?.as_u64()?).ok()?;
    let mut rows = Vec::new();
    for page in pages {
        if page.get("total_count")?.as_u64()? != expected as u64 {
            return None;
        }
        rows.extend(page.get("check_runs")?.as_array()?);
    }
    (rows.len() == expected).then_some(rows)
}

fn github_status_rows(value: &Value) -> Option<Vec<&Value>> {
    let pages = value.as_array()?;
    if pages.is_empty() {
        return None;
    }
    let mut rows = Vec::new();
    for page in pages {
        rows.extend(page.as_array()?);
    }
    Some(rows)
}

fn observe_check_run(
    rows: &[&Value],
    oid: &str,
    check: &eliot_core::api::ExternalCiCheck,
) -> Option<eliot_store::ExternalCiObservation> {
    use eliot_store::ExternalCiState::*;
    let mut selected = None;
    let mut wrong_producer = None;
    for row in rows.iter().copied() {
        if row.get("head_sha")?.as_str()? != oid {
            return None;
        }
        if row.get("name")?.as_str()? != check.name {
            continue;
        }
        let id = native_ci_id(row.get("id"))?;
        let producer = native_ci_id(row.get("app").and_then(|app| app.get("id")));
        if check
            .producer_id
            .is_some_and(|expected| producer != Some(expected))
        {
            wrong_producer = Some(ci_observation(WrongProducer, Some(id), producer, None));
            continue;
        }
        if selected.replace((row, id, producer)).is_some() {
            return None;
        }
    }
    let Some((row, id, producer)) = selected else {
        return wrong_producer.or_else(|| Some(ci_observation(Missing, None, None, None)));
    };
    let (state, result) = match row.get("status")?.as_str()? {
        "completed" => match row.get("conclusion")?.as_str()? {
            "success" => (Passed, "success"),
            code @ ("failure" | "neutral" | "cancelled" | "skipped" | "timed_out"
            | "action_required" | "startup_failure" | "stale") => (Failed, code),
            _ => return None,
        },
        status @ ("queued" | "in_progress" | "requested" | "waiting" | "pending") => {
            (Pending, status)
        }
        _ => return None,
    };
    Some(ci_observation(state, Some(id), producer, Some(result)))
}

fn observe_commit_status(
    rows: &[&Value],
    check: &eliot_core::api::ExternalCiCheck,
) -> Option<eliot_store::ExternalCiObservation> {
    use eliot_store::ExternalCiState::*;
    // GitHub returns the newest status first for a case-insensitive context.
    for row in rows {
        if !row
            .get("context")?
            .as_str()?
            .eq_ignore_ascii_case(&check.name)
        {
            continue;
        }
        let id = native_ci_id(row.get("id"))?;
        let producer = native_ci_id(row.get("creator").and_then(|creator| creator.get("id")));
        if check
            .producer_id
            .is_some_and(|expected| producer != Some(expected))
        {
            return Some(ci_observation(WrongProducer, Some(id), producer, None));
        }
        let (state, result) = match row.get("state")?.as_str()? {
            "success" => (Passed, "success"),
            "pending" => (Pending, "pending"),
            code @ ("failure" | "error") => (Failed, code),
            _ => return None,
        };
        return Some(ci_observation(state, Some(id), producer, Some(result)));
    }
    Some(ci_observation(Missing, None, None, None))
}

fn native_ci_id(value: Option<&Value>) -> Option<u64> {
    value.and_then(Value::as_u64).filter(|id| *id > 0)
}

fn ci_observation(
    state: eliot_store::ExternalCiState,
    native_id: Option<u64>,
    producer_id: Option<u64>,
    result: Option<&str>,
) -> eliot_store::ExternalCiObservation {
    eliot_store::ExternalCiObservation {
        state,
        native_id,
        producer_id,
        result: result.map(str::to_owned),
    }
}

pub(crate) async fn read_task_pr(
    gh: &ProjectGitHubCliView,
    intent: &eliot_store::TaskPrIntent,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<TaskPrRead> {
    gh.validate()?;
    validate_github_paths(gh)?;
    let owner = gh.repository.split('/').next().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "GitHub repository must contain an owner",
        )
    })?;
    let head = format!("{owner}:{}", intent.head_ref);
    let head_query = format!("head={head}");
    let base_query = format!("base={}", intent.base_ref);
    let path = format!("repos/{}/pulls", gh.repository);
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        "GET",
        "-H",
        TASK_PR_API_VERSION,
        "--paginate",
        "--slurp",
        "-f",
        "state=all",
        "-f",
        "per_page=100",
        "-f",
        head_query.as_str(),
        "-f",
        base_query.as_str(),
        path.as_str(),
    ];
    let value = task_gh_json(
        gh,
        &args,
        Vec::new(),
        workspace,
        policy,
        TASK_PR_TIMEOUT,
        cancellation,
    )
    .await?;
    let pages = value.as_array().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR readback is not paginated JSON",
        )
    })?;
    let mut match_receipt = None;
    let mut prior_receipt = None;
    let mut conflict = false;
    for page in pages {
        let rows = page.as_array().ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "GitHub PR page is not an array")
        })?;
        for row in rows {
            if !task_pr_row_has_refs(row, intent) {
                continue;
            }
            let receipt = match task_pr_receipt(row, intent.repository_id) {
                Ok(Some(receipt)) => receipt,
                Err(_) => {
                    conflict = true;
                    continue;
                }
                Ok(None) => {
                    conflict = true;
                    continue;
                }
            };
            if receipt.head_oid != intent.head_oid
                || intent.previous.as_ref().is_some_and(|previous| {
                    receipt.id != previous.id || receipt.number != previous.number
                })
            {
                conflict = true;
                continue;
            }
            let current = receipt.operation_marker == intent.operation_marker
                && receipt.candidate_digest == intent.candidate_digest;
            let prior = intent.previous.as_ref().is_some_and(|previous| {
                receipt.operation_marker == previous.operation_marker
                    && receipt.candidate_digest == previous.candidate_digest
                    && row.get("body").and_then(Value::as_str)
                        == Some(
                            task_pr_body(&previous.operation_marker, &previous.candidate_digest)
                                .as_str(),
                        )
            });
            if current {
                if match_receipt.is_some() {
                    conflict = true;
                } else {
                    match_receipt = Some(receipt);
                }
                continue;
            }
            if prior && row.get("state").and_then(Value::as_str) == Some("open") {
                if prior_receipt.is_some() {
                    conflict = true;
                } else {
                    prior_receipt = Some(receipt);
                }
            } else {
                conflict = true;
            }
        }
    }
    if conflict || (match_receipt.is_some() && prior_receipt.is_some()) {
        return Ok(TaskPrRead::Conflict);
    }
    if let Some(receipt) = match_receipt {
        return Ok(TaskPrRead::Match(receipt));
    }
    if prior_receipt.is_some() {
        return Ok(TaskPrRead::Prior);
    }
    Ok(TaskPrRead::Absent)
}

fn task_pr_row_has_refs(row: &Value, intent: &eliot_store::TaskPrIntent) -> bool {
    let Some(head) = row.get("head") else {
        return false;
    };
    let Some(base) = row.get("base") else {
        return false;
    };
    head.get("ref").and_then(Value::as_str) == Some(intent.head_ref.as_str())
        && base.get("ref").and_then(Value::as_str) == Some(intent.base_ref.as_str())
}

pub(crate) async fn send_task_pr(
    gh: &ProjectGitHubCliView,
    intent: &eliot_store::TaskPrIntent,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<()> {
    gh.validate()?;
    validate_github_paths(gh)?;
    let body = task_pr_body(&intent.operation_marker, &intent.candidate_digest);
    let payload = if intent.previous.is_some() {
        json!({"body": body})
    } else {
        json!({"title": "Swarm task publication", "body": body, "head": intent.head_ref, "base": intent.base_ref})
    };
    let path = match &intent.previous {
        Some(previous) => format!("repos/{}/pulls/{}", gh.repository, previous.number),
        None => format!("repos/{}/pulls", gh.repository),
    };
    let method = if intent.previous.is_some() {
        "PATCH"
    } else {
        "POST"
    };
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        method,
        "-H",
        TASK_PR_API_VERSION,
        "--input",
        "-",
        path.as_str(),
    ];
    let outcome = task_gh_process(
        gh,
        &args,
        serde_json::to_vec(&payload)
            .map_err(|_| Error::new(ErrorCode::Invalid, "PR payload cannot be encoded"))?,
        workspace,
        policy,
        TASK_PR_TIMEOUT,
        cancellation,
    )
    .await?;
    match outcome {
        ProcessOutcome::Completed(capture)
            if capture.status.success() && capture.stdout_complete =>
        {
            Ok(())
        }
        _ => Err(Error::new(
            ErrorCode::Unavailable,
            "GitHub PR mutation failed",
        )),
    }
}

fn task_pr_body(marker: &str, digest: &str) -> String {
    format!("<!-- swarm-pr:{marker}:{digest} -->\n\nManaged by Swarm.")
}

fn task_pr_receipt(row: &Value, repository_id: u64) -> Result<Option<eliot_store::TaskPrReceipt>> {
    let Some(head) = row.get("head") else {
        return Ok(None);
    };
    let Some(base) = row.get("base") else {
        return Ok(None);
    };
    let Some(head_repo) = head.get("repo") else {
        return Ok(None);
    };
    let Some(base_repo) = base.get("repo") else {
        return Ok(None);
    };
    if head_repo.get("id").and_then(Value::as_u64) != Some(repository_id)
        || base_repo.get("id").and_then(Value::as_u64) != Some(repository_id)
    {
        return Ok(None);
    }
    let (Some(id), Some(number), Some(head_ref), Some(head_oid), Some(base_ref)) = (
        row.get("id").and_then(Value::as_u64),
        row.get("number").and_then(Value::as_u64),
        head.get("ref").and_then(Value::as_str),
        head.get("sha").and_then(Value::as_str),
        base.get("ref").and_then(Value::as_str),
    ) else {
        return Ok(None);
    };
    if id == 0 || number == 0 {
        return Ok(None);
    }
    let Some((operation_marker, candidate_digest)) = task_pr_marker(row)? else {
        return Ok(None);
    };
    Ok(Some(eliot_store::TaskPrReceipt {
        repository_id,
        id,
        number,
        head_ref: head_ref.to_owned(),
        head_oid: head_oid.to_owned(),
        base_ref: base_ref.to_owned(),
        operation_marker: operation_marker.to_owned(),
        candidate_digest: candidate_digest.to_owned(),
    }))
}

fn task_pr_marker(row: &Value) -> Result<Option<(&str, &str)>> {
    let Some(body) = row.get("body").and_then(Value::as_str) else {
        return Ok(None);
    };
    let markers: Vec<_> = body
        .lines()
        .filter(|line| line.starts_with("<!-- swarm-pr:"))
        .collect();
    if markers.is_empty() {
        return Ok(None);
    }
    if markers.len() != 1 || !markers[0].ends_with(" -->") {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR marker is duplicated or malformed",
        ));
    }
    let marker = markers[0];
    let inner = marker
        .strip_prefix("<!-- swarm-pr:")
        .and_then(|s| s.strip_suffix(" -->"))
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "GitHub PR marker is malformed"))?;
    let (operation_marker, candidate_digest) = inner
        .split_once(':')
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "GitHub PR marker is malformed"))?;
    if operation_marker.is_empty() || candidate_digest.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR marker is empty",
        ));
    }
    Ok(Some((operation_marker, candidate_digest)))
}

fn validate_github_paths(gh: &ProjectGitHubCliView) -> Result<()> {
    for (path, is_dir) in [
        (Path::new(&gh.program), false),
        (Path::new(&gh.config_dir), true),
    ] {
        let metadata = fs::symlink_metadata(path).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "configured GitHub CLI path is unavailable",
            )
        })?;
        if metadata.file_type().is_symlink()
            || crate::platform::is_reparse_point(&metadata)
            || metadata.is_dir() != is_dir
            || (!is_dir && !metadata.is_file())
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "configured GitHub CLI path is not an approved file or directory",
            ));
        }
    }
    let canonical_program = fs::canonicalize(&gh.program).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "configured GitHub CLI is unavailable",
        )
    })?;
    let canonical_config = fs::canonicalize(&gh.config_dir).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "configured GitHub auth directory is unavailable",
        )
    })?;
    if !canonical_program.is_absolute() || !canonical_config.is_absolute() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "configured GitHub CLI paths are not canonical absolute paths",
        ));
    }
    Ok(())
}

async fn task_gh_json(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    stdin: Vec<u8>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<Value> {
    let outcome =
        task_gh_process(gh, args, stdin, workspace, policy, timeout, cancellation).await?;
    let ProcessOutcome::Completed(capture) = outcome else {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "GitHub API readback failed",
        ));
    };
    if !capture.status.success() || !capture.stdout_complete {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "GitHub API readback failed",
        ));
    }
    serde_json::from_slice(&capture.stdout).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub API response is malformed",
        )
    })
}

async fn task_gh_process(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    stdin: Vec<u8>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<ProcessOutcome> {
    let mut command = build_gh_command(gh, args, workspace)?;
    for variable in [
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
    ] {
        command.env_remove(variable);
    }
    Ok(run_owned_process(command, stdin, timeout, Arc::clone(policy), cancellation).await)
}

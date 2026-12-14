use super::*;
use crate::git_actions::containment::{
    BranchClassification, classify_branch, require_early_reclaim_merge,
    require_stopped_worktree_retirement,
};
use crate::platform::script_file::measurement::disk_directory_bytes;
use crate::rpc_latency::StoreChecks as _;
use crate::workspace_git::branch_retirement::{pin_local_branch_tip, valid_cleanup_branch};

pub(super) const EARLY_RECLAIM: &str = "merged_into_remote_default";

pub(super) fn check_worktree_binding<'a>(
    artifact: &'a ArtifactView,
    workspace: &eliot_core::WorkspacePreparation,
) -> Result<&'a CleanupGitBinding> {
    let git = artifact
        .git
        .as_ref()
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "worktree Git binding absent"))?;
    // The workspace row passed in is the live binding loaded by agent, so
    // its paths and branch prove the current tree. Its target generation
    // advances past the artifact's creation-time fence on resume,
    // restart-resume and switch; that drift is stale metadata, not a
    // changed binding.
    if workspace.worktree_path != artifact.path
        || workspace.worktree_path != git.worktree
        || workspace.repo_path != git.repo
        || workspace.repo_common_dir != git.common
        || workspace.requested_branch != git.branch
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "worktree binding changed",
        ));
    }
    Ok(git)
}

fn check_worktree_artifact(
    artifact: &ArtifactView,
    workspace: &eliot_core::WorkspacePreparation,
) -> Result<()> {
    let git = check_worktree_binding(artifact, workspace)?;
    if directory_identity(Path::new(&artifact.path))? != artifact.identity
        || directory_identity(Path::new(&git.admin))? != git.admin_identity
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "worktree binding changed",
        ));
    }
    Ok(())
}

impl Router {
    pub(super) async fn classify_worktree(
        &self,
        candidate: &mut CleanupCandidate,
        automatic: bool,
        measure: bool,
        early_reclaim: bool,
        deadline: Instant,
    ) {
        let measure_bytes = measure && !automatic;
        if candidate.artifact.state != "registered" {
            candidate.reason = candidate.artifact.state.clone();
            return;
        }
        let preflight = self
            .worktree_cleanup_preflight(&candidate.artifact, !automatic, deadline)
            .await;
        match preflight {
            Ok(None) => {
                candidate.verdict = "safe".to_owned();
                candidate.reason = "already_absent".to_owned();
                candidate.bytes = Some(0);
            }
            Ok(Some(tip)) => {
                if early_reclaim
                    && let Err(error) = self
                        .early_reclaim_worktree_merged(&candidate.artifact, &tip)
                        .await
                {
                    candidate.reason = error.code.as_str().to_owned();
                    candidate.detail = Some(
                        self.secret_policy_snapshot()
                            .redact_bounded(&error.message, 512),
                    );
                    if measure_bytes {
                        candidate.bytes = self.cleanup_worktree_bytes(&candidate.artifact).await;
                    }
                    return;
                }
                if !early_reclaim
                    && let Err(error) = self
                        .clean_worktree_push_proof(&candidate.artifact, &tip)
                        .await
                {
                    candidate.reason = error.code.as_str().to_owned();
                    candidate.detail = Some(
                        self.secret_policy_snapshot()
                            .redact_bounded(&error.message, 512),
                    );
                    if measure_bytes {
                        candidate.bytes = self.cleanup_worktree_bytes(&candidate.artifact).await;
                    }
                    return;
                }
                if let Some(git) = candidate.artifact.git.as_mut() {
                    git.planned_tip = Some(tip);
                }
                candidate.verdict = "safe".to_owned();
                candidate.reason = if early_reclaim {
                    EARLY_RECLAIM
                } else {
                    "clean_worktree"
                }
                .to_owned();
                if measure_bytes {
                    candidate.bytes = self.cleanup_worktree_bytes(&candidate.artifact).await;
                }
            }
            Err(error) => {
                candidate.detail = Some(
                    self.secret_policy_snapshot()
                        .redact_bounded(&error.message, 512),
                );
                candidate.reason = if !measure
                    && error.code == ErrorCode::Unavailable
                    && Instant::now() >= deadline
                {
                    candidate.verdict = "unmeasured".to_owned();
                    PREFLIGHT_UNMEASURED.to_owned()
                } else {
                    error.code.as_str().to_owned()
                };
                if measure_bytes {
                    candidate.bytes = self.cleanup_worktree_bytes(&candidate.artifact).await;
                }
            }
        }
    }

    async fn cleanup_worktree_bytes(&self, artifact: &ArtifactView) -> Option<u64> {
        let path = self.current_managed_worktree_path(&artifact.path).ok()?;
        let identity = artifact.identity.clone();
        tokio::task::spawn_blocking(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            disk_directory_bytes(&path, &identity, deadline).ok()
        })
        .await
        .ok()
        .flatten()
    }

    pub(super) async fn stopped_retirement_plan(
        &self,
        request: &CleanupPlanRequest,
        cutoff: i64,
    ) -> Result<CleanupPlan> {
        let (binding, after) = stopped_worktree_cursor(request)?;
        let (rows, more) = {
            let store = self.inner.store.readers().snapshot()?;
            let (rows, more) = store.stopped_workspaces_page(
                after.as_deref(),
                request.project.as_deref(),
                Some(cutoff),
                2,
            )?;
            let rows = rows
                .into_iter()
                .map(|workspace| {
                    let artifact = store.known_artifact_path(&workspace.worktree_path)?;
                    Ok((workspace, artifact))
                })
                .collect::<Result<Vec<_>>>()?;
            (rows, more)
        };
        let continuation = stopped_worktree_continuation(
            binding,
            rows.last().map(|(workspace, _)| workspace.agent.as_str()),
            more,
        )?;
        let mut plan = empty_cleanup_plan();
        plan.truncated = more;
        plan.continuation = continuation;
        let policy = self.secret_policy_snapshot();
        for (workspace, artifact) in rows {
            let Some(artifact) = artifact.filter(|artifact| {
                artifact.kind == ArtifactKind::Worktree && artifact.agent == workspace.agent
            }) else {
                plan.inventory_issues.push(CleanupInventoryIssue {
                    agent: workspace.agent,
                    generation: workspace.target_generation,
                    path: Some(policy.redact_bounded(&workspace.worktree_path, 4096)),
                    reason: "checkout_custody_unverified".to_owned(),
                    detail: "The registered checkout does not belong to this stopped Agent."
                        .to_owned(),
                });
                continue;
            };
            let mut candidate = CleanupCandidate {
                native_cascade: None,
                stopped_retirement: None,
                artifact,
                bytes: None,
                verdict: "keep".to_owned(),
                reason: "unverified_retirement".to_owned(),
                detail: None,
            };
            if let Some(git) = candidate.artifact.git.as_mut() {
                git.planned_tip = None;
            }
            let deadline = Instant::now() + Duration::from_secs(12);
            let outcome = timeout_at(deadline, async {
                let tip = self
                    .worktree_cleanup_preflight(&candidate.artifact, false, deadline)
                    .await?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "checkout is absent"))?;
                self.verify_stopped_retirement(&workspace, &tip, deadline)
                    .await?;
                let retirement = StoppedWorktreeRetirement {
                    generation: workspace.target_generation,
                    tip,
                };
                let store = self.inner.store.readers().snapshot()?;
                let current = store.workspace_removal_eligibility(&workspace.agent, now_ms())?;
                require_stopped_retirement(&store, &candidate.artifact, &current, &retirement)?;
                Ok::<_, Error>(retirement)
            })
            .await;
            match outcome {
                Ok(Ok(retirement)) => {
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = "stopped_worktree_retirement".to_owned();
                    candidate.stopped_retirement = Some(retirement);
                }
                Ok(Err(error)) => {
                    candidate.detail = Some(policy.redact_bounded(&error.message, 512));
                    cleanup_plan_refusal(&mut candidate, false, error);
                }
                Err(_) => candidate.reason = PREFLIGHT_UNMEASURED.to_owned(),
            }
            plan.items.push(candidate);
        }
        if !plan.items.is_empty() {
            self.inner
                .store
                .retain_cleanup_plan_page("owner", &plan, None)
                .await?;
        }
        Ok(plan)
    }

    async fn verify_stopped_retirement(
        &self,
        workspace: &eliot_core::WorkspacePreparation,
        tip: &str,
        deadline: Instant,
    ) -> Result<()> {
        let git = crate::workspace_git::WorkspaceGit::new()?;
        require_stopped_worktree_retirement(&git, &self.inner.data_root, workspace, tip, deadline)
            .await
    }

    /// Retention-aged worktree removal still requires proof that the tip is
    /// merged into the remote default branch or pushed upstream, so an
    /// unpushed commit keeps the worktree with a report instead of deleting
    /// it. Same proof as stopped retirement, applied to every worktree
    /// verdict past retention.
    async fn clean_worktree_push_proof(
        &self,
        artifact: &ArtifactView,
        expected_tip: &str,
    ) -> Result<()> {
        let agent = artifact.agent.clone();
        let preparation = self
            .read_snapshot(move |store| store.workspace_removal_eligibility(&agent, now_ms()))
            .await?;
        check_worktree_artifact(artifact, &preparation)?;
        let git = crate::workspace_git::WorkspaceGit::new()?;
        let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
        require_stopped_worktree_retirement(
            &git,
            &self.inner.data_root,
            &preparation,
            expected_tip,
            deadline,
        )
        .await
    }

    /// Reclaiming a worktree before its retention period still requires a
    /// fresh proof against the remote default branch.
    async fn early_reclaim_worktree_merged(
        &self,
        artifact: &ArtifactView,
        expected_tip: &str,
    ) -> Result<()> {
        let owner = artifact.agent.clone();
        let generation = artifact.generation;
        let preparation = self
            .read_snapshot(move |store| {
                if !store.get_agent(&owner)?.is_some_and(|agent| {
                    agent.generation == generation && agent.state == AgentState::Stopped
                }) {
                    return Err(Error::new(
                        ErrorCode::RetentionAge,
                        "early reclaim requires a stopped Agent generation",
                    ));
                }
                store.workspace_removal_eligibility(&owner, now_ms())
            })
            .await?;
        check_worktree_artifact(artifact, &preparation)?;
        let git = crate::workspace_git::WorkspaceGit::new()?;
        let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
        require_early_reclaim_merge(
            &git,
            &self.inner.data_root,
            &preparation,
            expected_tip,
            deadline,
        )
        .await
    }

    pub(super) async fn worktree_cleanup_preflight(
        &self,
        artifact: &ArtifactView,
        observe_missing: bool,
        deadline: Instant,
    ) -> Result<Option<String>> {
        self.require_cleanup_ownership(artifact).await?;
        crate::workspaces::require_worktree_removal_support()?;
        let candidate = artifact.clone();
        let preparation = self
            .read_snapshot(move |store| {
                let preparation =
                    store.workspace_removal_eligibility(&candidate.agent, now_ms())?;
                if !store.cleanup_agent_quiescent(&candidate)? {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "workspace owner is not quiescent",
                    ));
                }
                Ok(preparation)
            })
            .await?;
        if observe_missing
            && crate::workspace_git::observe_worktree_absence(Path::new(&artifact.path))?.is_some()
        {
            check_worktree_binding(artifact, &preparation)?;
            return Ok(None);
        }
        check_worktree_artifact(artifact, &preparation)?;
        let git = crate::workspace_git::WorkspaceGit::new()?;
        git.terminal_cleanup_tip(&preparation, deadline)
            .await
            .map(Some)
    }

    /// Reconcile disappearance independently of the retention cleanup policy.
    /// The ordinary removal command binds generation and rechecks absence.
    pub(crate) async fn reconcile_missing_worktrees(
        &self,
        after: &mut Option<String>,
        in_flight: &mut Option<String>,
    ) -> Result<()> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(());
        }
        let (workspaces, _, more) = {
            let store = self.inner.store.readers().snapshot()?;
            if let Some(id) = in_flight.as_deref()
                && store.get_command(id)?.is_some_and(|command| {
                    !command.state.is_terminal() && command.state != CommandState::Unknown
                })
            {
                return Ok(());
            }
            *in_flight = None;
            store.list_managed_workspaces(after.as_deref(), 64)?
        };
        for workspace in workspaces {
            *after = Some(workspace.agent.clone());
            if workspace.phase == WorkspacePhase::Unknown {
                let command = match workspace.outcome.as_ref() {
                    Some(marker)
                        if let Some(id) = marker["command_id"].as_str()
                            && eliot_store::Store::is_no_write_unknown_removal(marker, id) =>
                    {
                        self.inner.store.read(|snapshot| snapshot.get_command(id))?
                    }
                    _ => None,
                };
                if let Some(command) = command.filter(|command| {
                    command.verb == "worktree.remove"
                        && command.state == CommandState::Unknown
                        && command.outcome.as_ref().is_some_and(|outcome| {
                            eliot_store::Store::is_no_write_unknown_removal(outcome, &command.id)
                        })
                }) && self
                    .inner
                    .workspaces
                    .reconcile_no_write_removal(&command, &workspace)
                    .await?
                {
                    self.signal_progress();
                }
                continue;
            }
            if workspace.phase != WorkspacePhase::Ready
                || !matches!(
                    crate::workspace_git::observe_worktree_absence(Path::new(
                        &workspace.worktree_path
                    )),
                    Ok(Some(_))
                )
            {
                continue;
            }
            let mut request =
                SubmitCommand::new(ulid::Ulid::generate().to_string(), "worktree.remove");
            request.target = Some(workspace.agent);
            request.expected_generation = Some(workspace.target_generation);
            request.args = json!({"observe_missing": true});
            let admission = {
                let mut store = self.inner.store.admission().await;
                match self.admit_prepared_submission(
                    &mut store,
                    "owner",
                    PreparedSubmission {
                        request,
                        workspace: None,
                        owner_rules: None,
                        disk_available: None,
                    },
                    SubmissionContext::default(),
                ) {
                    Ok(admission) => {
                        self.publish_locked(&admission.events);
                        admission
                    }
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "busy" | "bad_state" | "not_found" | "invalid"
                        ) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            };
            *in_flight = Some(admission.command.id.clone());
            self.schedule_admission(&admission);
            self.signal_progress();
            return Ok(());
        }
        if !more {
            *after = None;
        }
        Ok(())
    }

    pub(super) async fn cleanup_check_git(
        &self,
        agent: &Agent,
        path: &Path,
        independent: bool,
    ) -> Result<()> {
        let canonical = std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "artifact directory unavailable"))?;
        let path = canonical.as_path();
        let workspace = if independent {
            None
        } else {
            let workspace = agent.workspace.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Unavailable, "artifact Agent has no workspace")
            })?;
            let retained = self
                .inner
                .store
                .read(|snapshot| snapshot.get_workspace(&agent.id))?;
            let root = if Path::new(workspace).is_dir() {
                workspace.to_owned()
            } else {
                retained
                    .as_ref()
                    .map(|w| w.repo_path.as_str())
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Unavailable, "artifact Git workspace unavailable")
                    })?
                    .to_owned()
            };
            Some(root)
        };
        let probe = crate::git_monitor::GitProbe::new()?;
        let deadline = Instant::now() + Duration::from_secs(10);
        // Check both the retained workspace and the candidate's actual containing
        // repository. Another checkout's tracked descendants are protected too.
        // Both locations are checked with their own rev-parse identity and
        // root-protection verdict at decision time. Only the `ls-files`
        // tracked-content listing is reused: for one repository and one
        // absolute pathspec its emptiness (the only verdict the caller reads,
        // alongside the exit code) cannot depend on which directory of that
        // repository the query runs in, so a second location under an
        // already-checked top reuses that listing instead of spawning the
        // same query again.
        let mut prior_ls_files: Option<(PathBuf, i32, Vec<u8>)> = None;
        for (location, required) in workspace
            .as_deref()
            .map(|root| (Path::new(root), !agent.chat))
            .into_iter()
            .chain(std::iter::once((path, false)))
        {
            // The identity and tracked-content probes are independent reads:
            // the pathspec depends only on the artifact path, so both spawn
            // together and the verdict logic below reads the joined results
            // in the same order as the former sequential probes.
            let argument = crate::git_monitor::git_path_argument(path)?;
            let rev_args = ["rev-parse", "--path-format=absolute", "--show-toplevel"];
            let ls_args = ["ls-files", "-z", "--", argument.as_str()];
            let (top, files) = tokio::join!(
                probe.workspace_command(location, &rev_args, deadline),
                probe.workspace_command(location, &ls_args, deadline)
            );
            let top = top?;
            if top.code != 0 {
                if !required && top.code == 128 {
                    continue;
                }
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "artifact Git identity unavailable",
                ));
            }
            let top = std::str::from_utf8(&top.stdout)
                .map_err(|_| Error::new(ErrorCode::Unavailable, "Git path unavailable"))?
                .trim_end_matches(['\r', '\n']);
            let top = std::fs::canonicalize(top)
                .map_err(|_| Error::new(ErrorCode::Unavailable, "Git root unavailable"))?;
            if path == top || top.starts_with(path) {
                return Err(Error::new(
                    ErrorCode::TrackedContent,
                    "repository root is protected",
                ));
            }
            if path.starts_with(&top) {
                let (code, stdout) = if let Some((prior_top, code, stdout)) =
                    prior_ls_files.as_ref()
                    && *prior_top == top
                {
                    (*code, stdout.clone())
                } else {
                    let files = files?;
                    prior_ls_files = Some((top.clone(), files.code, files.stdout.clone()));
                    (files.code, files.stdout)
                };
                if code != 0 {
                    return Err(Error::new(
                        ErrorCode::Unavailable,
                        "tracked content check unavailable",
                    ));
                }
                if !stdout.is_empty() {
                    return Err(Error::new(
                        ErrorCode::TrackedContent,
                        "artifact contains tracked source",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) async fn cleanup_remove_worktree(
        &self,
        principal: &str,
        item: &CleanupCandidate,
        apply_id: &str,
        automatic: bool,
    ) -> Result<u64> {
        let artifact = &item.artifact;
        let retired = if let Some(retirement) = &item.stopped_retirement {
            if principal != "owner" {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stopped retirement requires the Owner",
                ));
            }
            let workspace = {
                let store = self.inner.store.readers().snapshot()?;
                let workspace = store.workspace_removal_eligibility(&artifact.agent, now_ms())?;
                require_stopped_retirement(&store, artifact, &workspace, retirement)?;
                workspace
            };
            let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
            self.verify_stopped_retirement(&workspace, &retirement.tip, deadline)
                .await?;
            Some(workspace)
        } else {
            None
        };
        let mut progress = self.progress_receiver();
        let admission = {
            let mut store = self.inner.store.admission().await;
            if !store.cleanup_authorized(principal, artifact)?
                || !store.cleanup_agent_quiescent(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "worktree authority changed",
                ));
            }
            let preparation = store.workspace_removal_eligibility(&artifact.agent, now_ms())?;
            if let Some(retirement) = &item.stopped_retirement {
                require_stopped_retirement(&store, artifact, &preparation, retirement)?;
                if retired.as_ref() != Some(&preparation) {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "checkout custody changed during retirement proof",
                    ));
                }
            }
            let id = eliot_store::cleanup_worktree_command_id(apply_id, &artifact.id)?;
            let mut request = SubmitCommand::new(id, "worktree.remove");
            request.target = Some(artifact.agent.clone());
            // The removal targets the live workspace binding, not the
            // artifact's creation-time fence: resume, restart-resume and
            // switch advance the generation without rolling that fence
            // forward.
            request.expected_generation = Some(preparation.target_generation);
            request.args = if item.reason == "already_absent" {
                let git = check_worktree_binding(artifact, &preparation)?;
                match std::fs::symlink_metadata(&git.admin) {
                    Ok(_) if directory_identity(Path::new(&git.admin))? != git.admin_identity => {
                        return Err(Error::new(
                            ErrorCode::IdentityChanged,
                            "worktree administration identity changed",
                        ));
                    }
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(Error::new(
                            ErrorCode::PlatformIo,
                            format!("inspect worktree administration: {error}"),
                        ));
                    }
                    _ => {}
                }
                json!({"observe_missing": true})
            } else {
                check_worktree_artifact(artifact, &preparation)?;
                let tip = item
                    .stopped_retirement
                    .as_ref()
                    .map(|proof| &proof.tip)
                    .or_else(|| {
                        artifact
                            .git
                            .as_ref()
                            .and_then(|git| git.planned_tip.as_ref())
                    })
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "worktree cleanup plan has no tip",
                        )
                    })?;
                if automatic {
                    json!({"expected_tip": tip, "cleanup_mode": if item.reason == EARLY_RECLAIM {
                        "automatic_early"
                    } else {
                        "automatic"
                    }})
                } else {
                    json!({"expected_tip": tip})
                }
            };
            let admission = if principal == "owner" {
                self.admit_prepared_submission(
                    &mut store,
                    principal,
                    PreparedSubmission {
                        request,
                        workspace: None,
                        owner_rules: None,
                        disk_available: None,
                    },
                    SubmissionContext::default(),
                )?
            } else {
                self.check_command_admission_mode(&request.verb)?;
                store.submit_manager_worktree_cleanup(
                    principal,
                    apply_id,
                    &artifact.id,
                    &request,
                    now_ms(),
                )?
            };
            self.publish_locked(&admission.events);
            admission
        };
        self.schedule_admission(&admission);
        self.signal_progress();
        let unknown = || {
            Error::new(
                ErrorCode::Unknown,
                format!(
                    "worktree removal {} has no exact settlement",
                    admission.command.id
                ),
            )
        };
        timeout(Duration::from_secs(90), async {
            loop {
                let command = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.get_command(&admission.command.id))
                    .map_err(|_| unknown())?
                    .ok_or_else(unknown)?;
                match command.state {
                    CommandState::Applied => return Ok(0),
                    CommandState::Unknown => return Err(unknown()),
                    state if state.is_terminal() => {
                        if state == CommandState::Failed
                            && command
                                .outcome
                                .as_ref()
                                .is_some_and(eliot_store::Store::worktree_failure_may_have_effect)
                        {
                            return Err(unknown());
                        }
                        let refusal = command
                            .outcome
                            .as_ref()
                            .map(|outcome| outcome.get("result").unwrap_or(outcome));
                        let code = refusal
                            .and_then(|outcome| outcome.get("code"))
                            .and_then(Value::as_str)
                            .unwrap_or("worktree_remove_refused");
                        let code = ErrorCode::decode_wire(code).ok_or_else(|| {
                            Error::new(ErrorCode::InvalidReply, "stored error code exceeds limit")
                        })?;
                        let message = refusal
                            .and_then(|outcome| outcome.get("message"))
                            .and_then(Value::as_str)
                            .unwrap_or("worktree removal settled without a recorded reason");
                        let error = Error::new(code, message);
                        return Err(
                            match refusal.and_then(|outcome| outcome["where"].as_str()) {
                                Some(location) => error.with_where(location),
                                None => error,
                            },
                        );
                    }
                    _ => {}
                }
                progress.changed().await.map_err(|_| unknown())?;
            }
        })
        .await
        .map_err(|_| unknown())?
    }

    pub(super) async fn cleanup_branch_classification(
        &self,
        artifact: &ArtifactView,
        git: &CleanupGitBinding,
    ) -> Result<BranchClassification> {
        let workspace = self
            .inner
            .store
            .read(|snapshot| snapshot.get_workspace(&artifact.agent))?;
        if workspace.is_some_and(|workspace| {
            workspace.phase != WorkspacePhase::Removed
                && workspace.requested_branch == git.branch
                && workspace.repo_common_dir == git.common
        }) {
            return Err(Error::new(
                ErrorCode::WorktreeAttached,
                "the retained worktree still uses this branch",
            ));
        }
        classify_branch(
            &self.inner.data_root,
            &git.repo,
            Path::new(&git.common),
            &git.branch,
            Instant::now() + Duration::from_secs(60),
        )
        .await
    }

    pub(super) async fn classify_cleanup_branch(
        &self,
        candidate: &mut CleanupCandidate,
        deadline: Instant,
    ) -> Result<()> {
        let artifact = &mut candidate.artifact;
        let git = artifact
            .git
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "branch Git binding absent"))?;
        let tip = self.cleanup_branch_tip(artifact, git, deadline).await?;
        if tip != artifact.identity {
            self.inner
                .store
                .refresh_cleanup_branch_tip(artifact, &tip)
                .await?;
            artifact.identity = tip;
        }
        candidate.verdict = "safe".to_owned();
        candidate.reason = "local_branch_retirement".to_owned();
        candidate.bytes = Some(0);
        Ok(())
    }

    pub(super) async fn cleanup_branch_tip(
        &self,
        artifact: &ArtifactView,
        git: &CleanupGitBinding,
        deadline: Instant,
    ) -> Result<String> {
        let workspace = self
            .inner
            .store
            .read(|snapshot| snapshot.get_workspace(&artifact.agent))?;
        if workspace.is_some_and(|workspace| {
            workspace.phase != WorkspacePhase::Removed
                && workspace.requested_branch == git.branch
                && workspace.repo_common_dir == git.common
        }) {
            return Err(Error::new(
                ErrorCode::WorktreeAttached,
                "the retained worktree still uses this branch",
            ));
        }
        pin_local_branch_tip(&git.repo, Path::new(&git.common), &git.branch, deadline).await
    }

    /// Owner-only remote deletion after the local branch is already gone. The
    /// push runs through the isolated transport and the remote branch is
    /// verified absent before and after the push.
    pub(super) async fn delete_remote_branch(
        data_root: &Path,
        git: &CleanupGitBinding,
        remote: &str,
        url: &str,
    ) -> Result<()> {
        use crate::git_actions::{CleanupTransportOp, run_cleanup_transport};
        if !valid_cleanup_branch(&git.branch) {
            return Err(Error::new(
                ErrorCode::InvalidBranch,
                "branch name is not admissible",
            ));
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        if Self::remote_branch_present(data_root, git, remote, url, deadline).await? {
            let push = run_cleanup_transport(
                data_root,
                &git.repo,
                remote,
                url,
                Some(&git.branch),
                CleanupTransportOp::PushDelete,
                deadline,
            )
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::RemoteDeleteFailed,
                    format!("remote branch deletion is unavailable: {}", error.message),
                )
            })?;
            if push.interrupted || !push.quiescent || push.exit_code != Some(0) {
                return Err(Error::new(
                    ErrorCode::RemoteDeleteFailed,
                    "remote branch deletion did not complete",
                ));
            }
        }
        if Self::remote_branch_present(data_root, git, remote, url, deadline).await? {
            return Err(Error::new(
                ErrorCode::RemoteDeleteFailed,
                "remote branch is still present after deletion",
            ));
        }
        Ok(())
    }

    async fn remote_branch_present(
        data_root: &Path,
        git: &CleanupGitBinding,
        remote: &str,
        url: &str,
        deadline: Instant,
    ) -> Result<bool> {
        use crate::git_actions::{CleanupTransportOp, run_cleanup_transport};
        let heads = run_cleanup_transport(
            data_root,
            &git.repo,
            remote,
            url,
            Some(&git.branch),
            CleanupTransportOp::ListHeads,
            deadline,
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::RemoteCheckFailed,
                "branch remote check is unavailable",
            )
        })?;
        if heads.interrupted || !heads.quiescent || heads.exit_code != Some(0) {
            return Err(Error::new(
                ErrorCode::RemoteCheckFailed,
                "branch remote check did not complete",
            ));
        }
        Ok(!heads.stdout.is_empty())
    }
}

fn require_stopped_retirement(
    store: &impl crate::rpc_latency::StoreChecks,
    artifact: &ArtifactView,
    workspace: &eliot_core::WorkspacePreparation,
    retirement: &StoppedWorktreeRetirement,
) -> Result<()> {
    if workspace.target_generation != retirement.generation
        || !store.get_agent(&artifact.agent)?.is_some_and(|agent| {
            agent.generation == retirement.generation && agent.state == AgentState::Stopped
        })
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "retirement no longer owns the stopped generation",
        ));
    }
    check_worktree_artifact(artifact, workspace)
}

pub(super) fn stopped_worktree_cursor(
    request: &CleanupPlanRequest,
) -> Result<(String, Option<String>)> {
    let binding = cleanup_plan_request_binding("owner", request, false, false)?;
    let Some(token) = request.continuation.as_deref() else {
        return Ok((binding, None));
    };
    let page = PlanContinuation::decode(token)?;
    if page.request_binding.as_ref() != Some(&binding) || page.backfill_after.is_none() {
        return Err(Error::invalid_field(
            "continuation",
            "stopped worktree cursor",
        ));
    }
    Ok((binding, page.backfill_after))
}

pub(super) fn stopped_worktree_continuation(
    binding: String,
    last: Option<&str>,
    more: bool,
) -> Result<Option<String>> {
    if !more {
        return Ok(None);
    }
    let last = last.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stopped worktree page has no cursor",
        )
    })?;
    PlanContinuation {
        backfill_after: Some(last.to_owned()),
        request_binding: Some(binding),
        ..Default::default()
    }
    .encode()
    .map(Some)
}

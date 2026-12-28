use super::*;
use crate::git_actions::containment::{
    BranchClassification, classify_branch, require_early_reclaim_merge,
    require_stopped_worktree_retirement,
};
use crate::platform::script_file::measurement::disk_directory_bytes;
use crate::rpc_latency::StoreChecks as _;
use crate::workspace_git::branch_retirement::read_local_branch_state;

pub(super) const EARLY_RECLAIM: &str = "merged_into_remote_default";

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

pub(super) struct WorktreeProbe {
    pub workspace: eliot_core::WorkspacePreparation,
    pub early_reclaim: bool,
    pub stopped: bool,
}

impl Router {
    pub(super) async fn classify_worktree(
        &self,
        candidate: &mut CleanupCandidate,
        automatic: Option<&WorktreeProbe>,
        deadline: Instant,
    ) {
        let measure_bytes = automatic.is_none();
        if candidate.artifact.state != "registered" {
            candidate.reason = candidate.artifact.state.clone();
            return;
        }
        let preflight = match automatic {
            Some(probe) => {
                Self::worktree_tip(&candidate.artifact, &probe.workspace, false, deadline).await
            }
            None => {
                self.worktree_cleanup_preflight(&candidate.artifact, true, deadline)
                    .await
            }
        };
        match preflight {
            Ok(None) => {
                candidate.verdict = "safe".to_owned();
                candidate.reason = "already_absent".to_owned();
                candidate.bytes = Some(0);
            }
            Ok(Some(tip)) => {
                if let Err(error) = self
                    .worktree_push_proof(&candidate.artifact, &tip, automatic)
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
                candidate.reason = if automatic.is_some_and(|probe| probe.early_reclaim) {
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
                candidate.reason = error.code.as_str().to_owned();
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
    async fn worktree_push_proof(
        &self,
        artifact: &ArtifactView,
        expected_tip: &str,
        automatic: Option<&WorktreeProbe>,
    ) -> Result<()> {
        let current;
        let preparation = if let Some(probe) = automatic {
            &probe.workspace
        } else {
            let agent = artifact.agent.clone();
            current = self
                .read_snapshot(move |store| store.workspace_removal_eligibility(&agent, now_ms()))
                .await?;
            &current
        };
        check_worktree_artifact(artifact, preparation)?;
        let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
        if let Some(probe) = automatic.filter(|probe| probe.early_reclaim) {
            if !probe.stopped {
                return Err(Error::new(
                    ErrorCode::RetentionAge,
                    "early reclaim requires a stopped Agent generation",
                ));
            }
            let git = crate::workspace_git::WorkspaceGit::new()?;
            require_early_reclaim_merge(
                &git,
                &self.inner.data_root,
                preparation,
                expected_tip,
                deadline,
            )
            .await
        } else {
            self.verify_stopped_retirement(preparation, expected_tip, deadline)
                .await
        }
    }

    pub(super) fn worktree_preparation(
        store: &eliot_store::Store,
        artifact: &ArtifactView,
        next_check: &mut Option<i64>,
    ) -> Result<eliot_core::WorkspacePreparation> {
        crate::workspaces::require_worktree_removal_support()?;
        let preparation = store.workspace_removal_check(&artifact.agent, now_ms(), next_check)?;
        if !store.cleanup_agent_quiescent(artifact)? {
            return Err(Error::new(
                ErrorCode::AgentNotQuiescent,
                "workspace owner is not quiescent",
            ));
        }
        Ok(preparation)
    }

    pub(super) async fn worktree_cleanup_preflight(
        &self,
        artifact: &ArtifactView,
        observe_missing: bool,
        deadline: Instant,
    ) -> Result<Option<String>> {
        self.require_cleanup_ownership(artifact)?;
        let candidate = artifact.clone();
        let preparation = self
            .read_snapshot(move |store| Self::worktree_preparation(store, &candidate, &mut None))
            .await?;
        Self::worktree_tip(artifact, &preparation, observe_missing, deadline).await
    }

    async fn worktree_tip(
        artifact: &ArtifactView,
        preparation: &eliot_core::WorkspacePreparation,
        observe_missing: bool,
        deadline: Instant,
    ) -> Result<Option<String>> {
        if observe_missing
            && crate::workspace_git::observe_worktree_absence(Path::new(&artifact.path))?.is_some()
        {
            check_worktree_binding(artifact, preparation)?;
            return Ok(None);
        }
        check_worktree_artifact(artifact, preparation)?;
        let git = crate::workspace_git::WorkspaceGit::new()?;
        git.terminal_cleanup_tip(preparation, deadline)
            .await
            .map(Some)
    }

    /// Read both bindings together, independently of retention cleanup.
    /// Returns what this Agent's wait needs next: an event, an exact
    /// instant, or a re-observation of its parent directory.
    pub(crate) async fn reconcile_worktree(&self, agent: &str) -> Result<WorktreeWait> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(WorktreeWait::Event);
        }
        let (artifact, workspace) = {
            let store = self.inner.store.readers().snapshot()?;
            let Some(artifact) = store.worktree_for_observation(agent)? else {
                return Ok(WorktreeWait::Event);
            };
            let Some(workspace) = store.get_workspace(agent)? else {
                return Ok(WorktreeWait::Event);
            };
            if check_worktree_binding(&artifact, &workspace).is_err() {
                return Ok(WorktreeWait::Event);
            }
            // A failed removal with an uncertain Git effect already fences
            // this workspace. The Owner can inspect that exact command.
            if workspace.phase == WorkspacePhase::Ready
                && artifact.state == "registered"
                && store.failed_worktree_removal(&workspace)?.is_some()
            {
                return Ok(WorktreeWait::Event);
            }
            (artifact, workspace)
        };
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
            return Ok(WorktreeWait::Event);
        }
        // An unreadable parent proves nothing, so it settles nothing on its
        // own. The observed-missing removal below records that failure on
        // the workspace receipt once; the match after it waits for a changed
        // fact instead of resubmitting while the parent stays unreadable.
        let absence =
            crate::workspace_git::observe_worktree_absence(Path::new(&workspace.worktree_path));
        if artifact.state != "registered"
            || workspace.phase != WorkspacePhase::Ready
            || matches!(&absence, Ok(None))
        {
            return Ok(WorktreeWait::Event);
        }
        // Read the current receipt once: a failed removal for this start
        // and generation. One match replaces the per-cause guards.
        let receipt = workspace.outcome.as_ref().and_then(|marker| {
            (marker["stage"] == "removal"
                && marker["start_command_id"].as_str() == Some(workspace.start_command_id.as_str())
                && marker["generation"].as_i64() == Some(workspace.target_generation)
                && marker["result"]["state"] == "failed")
                .then(|| marker["result"].clone())
        });
        let receipt_where = receipt.as_ref().and_then(|result| result["where"].as_str());
        // Frozen is matched by stored code, then re-verified: a restored
        // repository must let one removal through.
        if receipt.as_ref().is_some_and(|result| {
            result["code"] == crate::workspace_git::WORKTREE_FROZEN_REPOSITORY_ABSENT
        }) && matches!(
            crate::workspace_git::frozen_worktree_repository_absent(&workspace),
            Ok(true)
        ) {
            return Ok(WorktreeWait::Event);
        }
        let parent = Path::new(&workspace.worktree_path)
            .parent()
            .map(Path::to_path_buf);
        match receipt_where {
            Some("daemon.workspace.remove.worktree_parent") if absence.is_err() => {
                return Ok(parent.map_or(WorktreeWait::Event, WorktreeWait::Parent));
            }
            Some("daemon.workspace.remove.writer_custody") => {
                match self
                    .inner
                    .store
                    .readers()
                    .snapshot()?
                    .workspace_removal_owner(&workspace.agent)
                {
                    // Cleared, or a changed custody block: fall through and
                    // record the new state with one new receipt.
                    Ok(_) => {}
                    Err(error)
                        if matches!(
                            error.code,
                            ErrorCode::CustodyUnproven | ErrorCode::NativeSessionKept
                        ) =>
                    {
                        let same = receipt.as_ref().is_some_and(|result| {
                            error.code.as_str() == result["code"].as_str().unwrap_or_default()
                                && self
                                    .secret_policy_snapshot()
                                    .redact_bounded(&error.message, 1024)
                                    == result["message"].as_str().unwrap_or_default()
                        });
                        if same {
                            return Ok(WorktreeWait::Event);
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
            _ => {}
        }
        // Only a missing wait with no blocking Store clock submits now: a
        // future deadline re-reads this Agent once, at that instant.
        if receipt_where.is_none()
            || matches!(
                receipt_where,
                Some(
                    "daemon.workspace.remove.worktree_parent"
                        | "daemon.workspace.remove.writer_custody"
                )
            )
        {
            match self
                .inner
                .store
                .readers()
                .snapshot()?
                .missing_worktree_deadline(&workspace.agent, now_ms())
            {
                Ok(Some(instant)) => return Ok(WorktreeWait::At(instant)),
                Ok(None) => {}
                // A nonterminal borrower overlaps this path; it raises no
                // event for this Agent.
                Err(error) if error.code == ErrorCode::Busy => {
                    return Ok(WorktreeWait::Event);
                }
                Err(error) => return Err(error),
            }
        }
        let mut request = SubmitCommand::new(ulid::Ulid::generate().to_string(), "worktree.remove");
        request.target = Some(workspace.agent.clone());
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
                    // A submitted or refused command waits for its own wake.
                    return Ok(WorktreeWait::Event);
                }
                Err(error) => return Err(error),
            }
        };
        self.schedule_admission(&admission);
        self.signal_progress();
        // A submitted command waits for its settle event.
        Ok(WorktreeWait::Event)
    }

    pub(super) fn cleanup_git_workspace(
        store: &eliot_store::Store,
        agent: &Agent,
        independent: bool,
    ) -> Result<Option<(String, bool)>> {
        if independent {
            Ok(None)
        } else {
            let workspace = agent.workspace.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Unavailable, "artifact Agent has no workspace")
            })?;
            let root = if Path::new(workspace).is_dir() {
                workspace.to_owned()
            } else {
                store
                    .get_workspace(&agent.id)?
                    .map(|w| w.repo_path)
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Unavailable, "artifact Git workspace unavailable")
                    })?
            };
            Ok(Some((root, !agent.chat)))
        }
    }

    pub(super) async fn check_cleanup_git_paths(
        path: &Path,
        workspace: Option<(String, bool)>,
    ) -> Result<()> {
        let canonical = std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "artifact directory unavailable"))?;
        let path = canonical.as_path();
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
            .as_ref()
            .map(|(root, required)| (Path::new(root), *required))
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
            if self.is_force_requested() {
                return Err(unknown());
            }
            progress.changed().await.map_err(|_| unknown())?;
        }
    }

    pub(super) fn require_detached_cleanup_branch(
        &self,
        artifact: &ArtifactView,
        git: &CleanupGitBinding,
    ) -> Result<()> {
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
        Ok(())
    }

    pub(super) async fn cleanup_branch_classification(
        &self,
        git: &CleanupGitBinding,
    ) -> Result<BranchClassification> {
        classify_branch(
            &self.inner.data_root,
            &git.repo,
            Path::new(&git.common),
            &git.branch,
            self.operation_cancellation_receiver(),
        )
        .await
    }

    pub(super) async fn classify_cleanup_branch(
        &self,
        candidate: &mut CleanupCandidate,
    ) -> Result<()> {
        let artifact = &mut candidate.artifact;
        let git = artifact
            .git
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "branch Git binding absent"))?;
        candidate.reason = if let Some(tip) = self.cleanup_branch_tip(artifact, git).await? {
            if tip != artifact.identity {
                self.inner
                    .store
                    .refresh_cleanup_branch_tip(artifact, &tip)
                    .await?;
                artifact.identity = tip;
            }
            "local_branch_retirement"
        } else {
            "already_absent"
        }
        .to_owned();
        candidate.verdict = "safe".to_owned();
        candidate.bytes = Some(0);
        Ok(())
    }

    pub(super) async fn cleanup_branch_tip(
        &self,
        artifact: &ArtifactView,
        git: &CleanupGitBinding,
    ) -> Result<Option<String>> {
        self.require_detached_cleanup_branch(artifact, git)?;
        Ok(
            read_local_branch_state(&git.repo, Path::new(&git.common), &git.branch, None)
                .await?
                .branch,
        )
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

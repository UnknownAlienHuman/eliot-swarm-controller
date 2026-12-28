use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_core::api::{
    ProjectAssignmentClaimRequest, ProjectAssignmentGetRequest, ProjectAssignmentLaunchRequest,
    ProjectAssignmentOutcome, ProjectAssignmentReleaseRequest, ProjectAssignmentUsageRequest,
    ProjectManagerIdentity, ProjectTransferAction, ProjectTransferOutcome, ProjectTransferRequest,
    ProjectTransferResult,
};

impl Router {
    pub(super) async fn project_owner_policy_current(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectOwnerDecisionsCurrent>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectOwnerDecisionPage>> {
        if !matches!(principal, Principal::Agent { .. }) {
            require_owner(principal)?;
        }
        let request = params.decode()?;
        let name = principal_name(principal);
        let page = self
            .inner
            .store
            .read(|store| store.current_project_decisions(&name, &request))?;
        if matches!(principal, Principal::Agent { .. }) {
            let policy = self.secret_policy_snapshot();
            for decision in &page.decisions {
                crate::config::settings::validate_owner_rules_text(&decision.document, &policy)?;
                crate::config::settings::validate_owner_rules_text(&decision.words, &policy)?;
            }
        }
        encode_assignment(page)
    }

    pub(super) async fn project_owner_policy_get(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectOwnerDecisionGet>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectOwnerDecision>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        let decision = self
            .inner
            .store
            .read(|store| {
                store.project_owner_decision_at(
                    "owner",
                    &request.project,
                    &request.decision_id,
                    request.rev,
                )
            })?
            .ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "Owner decision revision was not found")
            })?;
        encode_assignment(decision)
    }

    pub(super) async fn project_owner_policy_edit(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectOwnerDecisionEdit>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectOwnerDecisionRevision>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        crate::config::settings::validate_owner_rules_text(&request.words, &policy)?;
        crate::config::settings::validate_owner_rules_text(&request.document, &policy)?;
        let mut store = self.inner.store.admission().await;
        let receipt = store.edit_project_owner_decision("owner", &request, &policy, now_ms())?;
        encode_assignment(receipt)
    }

    pub(super) async fn project_transfer(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectTransferRequest>,
        principal: &Principal,
        owner_process: Option<&OwnerProcess>,
    ) -> Result<RpcReply<eliot_core::api::ProjectTransferResult>> {
        require_owner(principal)?;
        let request: ProjectTransferRequest = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        let source = {
            let store = self.inner.store.readers().snapshot()?;
            if let Some(retained) = self.replay_project_transfer(&store, &request)? {
                return encode_assignment(retained);
            }
            if let ProjectTransferAction::Launch { intent, .. } = &request.action {
                Some(store.project_transfer_launch_source(&request, intent)?)
            } else {
                None
            }
        };
        let prepared = match (&request.action, source) {
            (ProjectTransferAction::Launch { profile, .. }, Some(source)) => Some(
                async {
                    self.check_command_admission_mode("launch")?;
                    let workspace = source.workspace.as_deref().ok_or_else(|| {
                        Error::new(ErrorCode::BadState, "source workspace is missing")
                    })?;
                    let mut launch =
                        SubmitCommand::new(ulid::Ulid::generate().to_string(), "launch");
                    launch.args = json!({"workspace": workspace, "profile": profile});
                    normalize_launch(&mut launch, principal)?;
                    launch.args["project"] = json!(source.project_scope());
                    launch.args["registered_project"] = json!(source.project);
                    self.freeze_launch_profile(
                        principal,
                        &mut launch,
                        routing::LaunchRouting::default(),
                    )
                    .await?;
                    if policy.contains_payload_secret(&launch.args) {
                        return Err(Error::new(
                            ErrorCode::SecretInPayload,
                            "replacement launch contains a known credential",
                        ));
                    }
                    let available = self.launch_disk_available(&launch).await?;
                    Ok(CommandSubmission::from(launch).with_launch_inputs(None, Some(available)))
                }
                .await,
            ),
            _ => None,
        };
        let change = {
            let _settings = self.inner.store.settings.read().await;
            let managers = matches!(
                request.action,
                ProjectTransferAction::Commit {
                    destination: ProjectManagerIdentity::Remote { .. },
                    ..
                }
            )
            .then(|| crate::config::load_remote_manager_grants(&self.inner.data_root));
            let mut store = self.inner.store.admission_with_managers(managers).await;
            if let Some(retained) = self.replay_project_transfer(&store, &request)? {
                return encode_assignment(retained);
            }
            if !matches!(request.action, ProjectTransferAction::Cancel { .. })
                && self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
            {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "drain prevents new project transfer actions",
                ));
            }
            let change = store.project_transfer(
                &request,
                prepared,
                &policy,
                self.inner.mail.limits(),
                owner_process,
                now_ms(),
            )?;
            self.publish_locked(&change.events);
            if !change.events.is_empty()
                && change.value.outcome == ProjectTransferOutcome::LaunchAdmitted
                && let Some(id) = &change.value.launch_command
            {
                self.schedule_command(id.clone(), None);
            }
            if let Some(handoff) = &change.value.handoff {
                self.queue_handoff_task_card(&mut store, handoff, &change.events, None);
                for child in &handoff.children {
                    self.schedule_command(child.clone(), None);
                }
            }
            change
        };
        let wake_recipient = change.events.iter().find_map(|event| {
            (event.kind == "mail.delivered")
                .then_some(event.agent.as_deref())
                .flatten()
        });
        self.signal_progress();
        self.signal_launch_wake();
        if let Some(recipient) = wake_recipient {
            self.offer_notice(recipient).await;
        }
        encode_assignment(change.value)
    }

    fn replay_project_transfer(
        &self,
        store: &impl crate::rpc_latency::StoreChecks,
        request: &ProjectTransferRequest,
    ) -> Result<Option<ProjectTransferResult>> {
        let retained = store.replay_project_transfer(request, now_ms())?;
        if self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN
            && !store.is_write_faulted()
            && let Some(handoff) = retained.as_ref().and_then(|value| value.handoff.as_ref())
        {
            // Use the same accepted/queued filter as startup recovery. The
            // Store still gates dispatch by command state and generation.
            for id in &handoff.children {
                if let Some(admission) = store.recover_accepted_admission(id)? {
                    self.schedule_admission(&admission);
                }
            }
        }
        Ok(retained)
    }

    pub(super) async fn project_assignment_get(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectAssignmentGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectAssignment>> {
        let request: ProjectAssignmentGetRequest = params.decode()?;
        request.validate()?;
        let name = principal_name(principal);
        encode_assignment(
            self.read_snapshot(move |store| store.project_assignment(&name, &request.project))
                .await?,
        )
    }

    pub(super) async fn project_assignment_claim(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectAssignmentClaimRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectAssignmentResult>> {
        let request: ProjectAssignmentClaimRequest = params.decode()?;
        let _settings = self.inner.store.settings.read().await;
        let managers = matches!(request.manager, Some(ProjectManagerIdentity::Remote { .. }))
            .then(|| crate::config::load_remote_manager_grants(&self.inner.data_root));
        let mut store = self.inner.store.admission_with_managers(managers).await;
        let name = principal_name(principal);
        let change = if matches!(
            request.manager.as_ref(),
            Some(ProjectManagerIdentity::Remote { .. })
        ) {
            store.claim_remote_project_manager(&name, &request, now_ms())?
        } else {
            store.claim_project_manager(&name, &request, now_ms())?
        };
        self.publish_locked(&change.events);
        self.signal_progress();
        self.signal_launch_wake();
        if change.value.outcome == ProjectAssignmentOutcome::Claimed {
            self.signal_task_assignment(&request.project);
        }
        encode_assignment(change.value)
    }

    pub(super) async fn project_assignment_usage(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectAssignmentUsageRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectAssignmentUsageResponse>> {
        require_owner(principal)?;
        let request: ProjectAssignmentUsageRequest = params.decode()?;
        let response = self
            .read_snapshot(move |store| {
                let response = store.read_project_assignment_usage(&request)?;
                request.validate_response(&response)?;
                Ok(response)
            })
            .await?;
        RpcReply::encode_internal(response, "project assignment usage could not be encoded")
    }

    pub(super) async fn project_assignment_release(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectAssignmentReleaseRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectAssignmentResult>> {
        let request: ProjectAssignmentReleaseRequest = params.decode()?;

        let change = self
            .inner
            .store
            .release_project_manager(&principal_name(principal), &request)
            .await?;
        self.publish_locked(&change.events);
        self.signal_progress();
        self.signal_launch_wake();
        if change.value.outcome == ProjectAssignmentOutcome::Released {
            self.signal_task_assignment(&request.project);
        }
        encode_assignment(change.value)
    }

    pub(super) async fn project_assignment_launch(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectAssignmentLaunchRequest>,
        principal: &Principal,
        owner_process: Option<&OwnerProcess>,
    ) -> Result<RpcReply<eliot_core::api::ProjectAssignmentResult>> {
        require_owner(principal)?;
        let request: ProjectAssignmentLaunchRequest = params.decode()?;
        request.validate()?;
        let registration = {
            let store = self.inner.store.readers().snapshot()?;
            if let Some(result) = store.replay_project_manager_launch(&request, now_ms())? {
                return encode_assignment(result);
            }
            store
                .get_project_registration("owner", &request.project)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "project registration was not found")
                })?
        };
        let prepared = async {
            self.check_command_admission_mode("launch")?;
            let mut launch = SubmitCommand::new(request.id.clone(), "launch");
            launch.args = json!({
                "workspace": request.adopt_worktree.as_deref().unwrap_or(&registration.checkout),
                "profile": request.profile,
            });
            if let Some(reason) = &request.no_policy {
                launch.args["no_policy"] = json!(reason);
            }
            if let Some(goal) = &request.goal {
                launch.args["goal"] = json!(goal);
            }
            if request.adopt_worktree.is_none() {
                launch.args["worktree"] = json!("");
            }
            normalize_launch(&mut launch, principal)?;
            launch.args["registered_project"] = json!(request.project);
            if super::goals::launch::resolve_task_launch_goal(self, &launch.args, principal)
                .await?
                .is_some()
            {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "A Project manager lease cannot own a managed Goal. Create a Task and use task.manager.start to plan it.",
                ));
            }
            if !registration.profiles.contains(&request.profile) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "manager launch profile is not approved for this project",
                ));
            }
            crate::project_registration::verify_project_registration(
                &self.inner.data_root,
                &registration,
            ).await?;
            // A manager launch always runs in a project worktree. Without an
            // explicit adoption the daemon prepares a fresh standard worktree
            // (`<project>/<agent>-manager`) from the frozen base OID and runs
            // the existing preparation and setup chain before native dispatch.
            // The branch is finalized with the admitted Agent ID, never from
            // the launch operation ID. An explicit adoption names an existing
            // checkout of the same repository; the daemon never adopts
            // automatically, and an adopted checkout keeps its environment
            // with no setup side effects.
            let preparation = if request.adopt_worktree.is_some() {
                let canonical = required_text(&launch.args, "workspace")?;
                let git = crate::workspace_git::WorkspaceGit::new()?;
                let (adopt_checkout, adopt_common) = git.repository_identity(canonical).await?;
                if adopt_checkout != canonical || adopt_common != registration.repo_common_dir {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "adopted checkout is outside this project repository",
                    ));
                }
                self.freeze_launch_profile(principal, &mut launch, routing::LaunchRouting::default()).await?;
                self.freeze_project_command_guards(&mut launch).await?;
                None
            } else {
                // The hint carries the resolved logical name (display name,
                // else origin, else main checkout folder), never the
                // registration ID.
                let logical = super::project_logical_name(
                    &self.inner.data_root,
                    Some(request.project.as_str()),
                    registration.checkout.as_str(),
                )
                .await?;
                launch.args["auto_worktree"] =
                    json!({"project": logical, "task": "manager"});
                let input = self
                    .freeze_launch_admission(principal, &mut launch, false, None, routing::LaunchRouting::default())
                    .await?;
                Some(input.ok_or_else(|| {
                    Error::new(ErrorCode::Internal, "manager worktree was not frozen")
                })?)
            };
            launch.args["registered_project"] = json!(registration.id);
            self.reject_secret_command_args(&launch)?;
            let owner_rules = self.prepare_launch_owner_rules(&mut launch)?;
            let available = self.launch_disk_available(&launch).await?;
            Ok((CommandSubmission::from(launch).with_launch_inputs(owner_rules, Some(available)), preparation))
        }
        .await;
        let _settings = self.inner.store.settings.read().await;
        let mut store = self.inner.store.admission().await;
        let prepared = prepared.and_then(|(launch, preparation)| {
            self.check_command_admission_mode("launch")?;
            if !store
                .get_project_registration("owner", &request.project)?
                .is_some_and(|current| current.revision == registration.revision)
            {
                return Err(Error::new(
                    ErrorCode::StaleAssignment,
                    "manager launch registration changed",
                ));
            }
            Ok((launch, preparation))
        });
        let (change, linked_id) =
            store.launch_project_manager(&request, prepared, owner_process, now_ms())?;
        if !change.events.is_empty() {
            self.publish_locked(&change.events);
            if let Some(id) = &change.value.command_id {
                self.schedule_command(id.clone(), linked_id);
            }
        }
        self.signal_progress();
        self.signal_launch_wake();
        if change.value.outcome == ProjectAssignmentOutcome::LaunchAdmitted {
            self.signal_task_assignment(&request.project);
        }
        encode_assignment(change.value)
    }
}

fn encode_assignment<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode_internal(value, "assignment result could not be encoded")
}

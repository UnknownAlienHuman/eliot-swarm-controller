//! Switch is a stop and a normal launch followed by an ordinary handoff.
use super::routing::HandoffRoute;
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    HandoffReason, SWITCH_BLANK_SCOPE_ARG, SWITCH_PROJECT_REVISION_ARG, SwitchRequest,
    SwitchResponse,
};
use eliot_store::SwitchWork;
async fn switch_source_clean(source: &eliot_core::Agent) -> Option<bool> {
    let Some(workspace) = source.workspace.as_deref() else {
        return Some(true);
    };
    let snapshot = crate::git_monitor::GitProbe::new()
        .ok()?
        .probe(workspace, None, source.base_oid.as_deref(), &[], now_ms())
        .await
        .ok()?;
    snapshot.complete.then_some(snapshot.dirty.is_empty())
}

/// Carry selectors from the source generation without copying route authority.
pub(super) fn carry_launch_selection(
    args: &mut Value,
    routing: super::routing::LaunchRouting<'_>,
    harness: &str,
    profile: &str,
) -> Result<LaunchCommandArgs> {
    if let Some(source) = routing.switch_source
        && source.harness == harness
        && (source.profile == profile || routing.switch_allows_other_profiles)
    {
        let snapshot = &source.profile_snapshot;
        let previous_effort = snapshot["launch_selection"].get("effort");
        let explicit_effort = snapshot["effort_source"] == "launch"
            || (snapshot["launch_selection"].is_object()
                && snapshot.get("effort") != previous_effort);
        for (key, selected) in [
            ("model", snapshot["model_source"] == "launch"),
            ("effort", explicit_effort),
        ] {
            if selected && args.get(key).is_none() && snapshot[key].is_string() {
                args[key] = snapshot[key].clone();
            }
        }
    }
    LaunchCommandArgs::read(args)
}

impl Router {
    pub(crate) async fn run_provider_switches(
        &self,
        mut receiver: broadcast::Receiver<Event>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        loop {
            tokio::select! {
                _ = shutdown.changed() => return Ok(()),
                event = receiver.recv() => {
                    match event {
                        Ok(event)
                            if event.kind == eliot_store::PROVIDER_SWITCH_QUEUED
                                =>
                        {
                            if let Some(id) = event.data["switch_command"].as_str() {
                                self.schedule_command(id.to_owned(), None);
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            let mut after = String::new();
                            loop {
                                let switches = self.inner.store.read(|store| store.accepted_provider_switches(&after))?;
                                let Some(last) = switches.last() else {
                                    break;
                                };
                                after.clone_from(last);
                                for id in switches {
                                    self.schedule_command(id, None);
                                }
                                tokio::task::yield_now().await;
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => return Ok(()),
                        Ok(_) => {}
                    }
                }
            }
        }
    }

    pub(super) async fn swarm_switch(
        &self,
        params: RpcParams<'_, SwitchRequest>,
        principal: &Principal,
        owner_process: Option<&OwnerProcess>,
    ) -> Result<RpcReply<SwitchResponse>> {
        if !matches!(principal, Principal::Owner | Principal::Agent { .. }) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "only the Owner or a manager may switch Agents",
            ));
        }
        let request = params.decode()?;
        if self
            .secret_policy_snapshot()
            .contains_payload_secret(params.as_value())
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "switch contains a known secret",
            ));
        }
        let mut store = self.inner.store.admission().await;
        self.check_command_admission_mode("launch")?;
        let change = store.write(|s, now| {
            s.queue_switch(&principal_name(principal), &request, owner_process, now)
        })?;
        self.publish_locked(&change.events);
        if !change.events.is_empty() {
            self.schedule_command(request.id, None);
        }
        RpcReply::encode_internal(change.value, "cannot encode switch")
    }

    pub(super) async fn process_switch(&self, id: &str) {
        let dispatch = self
            .inner
            .store
            .admission()
            .await
            .write(|s, now| s.dispatch(id, now));
        let command = match dispatch {
            Ok(change) => {
                self.publish_locked(&change.events);
                change.value
            }
            Err(error) => {
                if error.code != ErrorCode::BadState {
                    self.reject_undispatched_error(id, &error).await;
                }
                return;
            }
        };
        if let Err(error) = self.run_switch(&command).await {
            let policy = self.secret_policy_snapshot();
            let mut store = self.inner.store.admission().await;
            match store.write(|s, now| s.fail_switch(id, &error, &policy, now)) {
                Ok(change) => self.publish_locked(&change.events),
                Err(err) => {
                    crate::logging::record(&policy, "switch.failed", &[("command", id)], Some(&err))
                }
            }
        }
        self.signal_progress();
        self.signal_launch_wake();
    }

    async fn run_switch(&self, command: &Command) -> Result<()> {
        let work = self
            .inner
            .store
            .read(|store| store.switch_inputs(command))?;
        let SwitchWork {
            request,
            source,
            plan,
            allowed_profiles,
            target,
            ..
        } = &work;
        let continuation = work.continuation;
        let provider_failure = work.provider_failure;
        let mut owner_automation = work.owner_automation;
        let handoff_route = if let Some(value) = continuation {
            Some(HandoffRoute {
                reason: value.reason,
                kind: value.kind,
                withheld_fresh_session: value.withheld_fresh_session,
                role: None,
                allowed: None,
            })
        } else if let (Some(allowed), Some(role)) =
            (allowed_profiles.as_ref(), request.launch.role.as_deref())
        {
            Some(HandoffRoute {
                reason: HandoffReason::Routing,
                kind: None,
                withheld_fresh_session: false,
                role: Some(role.to_owned()),
                allowed: Some(allowed.clone()),
            })
        } else {
            None
        };
        let provider_route = if let Some(route) = &handoff_route {
            Some(self.route_handoff(source, route).await?)
        } else if let Some(failure) = provider_failure {
            owner_automation |= source
                .profile_choice
                .as_ref()
                .is_some_and(|choice| choice.owner_automation);
            Some(
                self.route_provider_switch(source, failure, owner_automation)
                    .await?,
            )
        } else {
            None
        }
        .map(|(route, choice)| {
            (
                route.name,
                choice,
                routing::switch_account_identity(&route.snapshot),
            )
        });
        self.check_command_admission_mode("launch")?;
        if let Some(target) = target
            && target.id != source.project
            && super::goals::launch::resolve_task_launch_goal(
                self,
                &json!({"registered_project": target.id}),
                &Principal::Owner,
            )
            .await?
            .is_some()
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Switching into a Project with a Goal check requires a Task in that Project.",
            ));
        }
        let mut launch = SubmitCommand::new(&plan.launch_command, "launch");
        let workspace = request
            .launch
            .workspace
            .as_deref()
            .or_else(|| target.as_ref().map(|p| p.checkout.as_str()))
            .or(source.workspace.as_deref())
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "switch requires a workspace"))?;
        launch.args = request.launch.args(workspace)?;
        if let Some((name, _, _)) = &provider_route {
            if let Some(args) = launch.args.as_object_mut() {
                args.remove("role");
            }
            launch.args["profile"] = json!(name);
        }
        if target.is_some() && request.launch.worktree.is_none() {
            launch.args["worktree"] = json!("");
        }
        let scope = source.project_scope().to_owned();
        if let Some(registration) = target {
            let git = crate::workspace_git::WorkspaceGit::new()?;
            let (checkout, common_dir) = git.repository_identity(workspace).await?;
            if checkout != registration.checkout || common_dir != registration.repo_common_dir {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "switch workspace is outside the target project repository",
                ));
            }
        }
        let mut prepared = self
            .prepare_submission_with_routing(
                launch,
                &Principal::Owner,
                false,
                super::SubmissionScope::Verify,
                routing::LaunchRouting {
                    owner_automation,
                    provider_source: provider_failure
                        .is_some()
                        .then_some(&source.profile_snapshot),
                    switch_source: Some(source),
                    // A targeted continuation always prepares a new worktree.
                    switch_reuse_source_checkout: target.is_none()
                        && request.launch.workspace.is_none()
                        && request.launch.worktree.is_none(),
                    switch_allows_other_profiles: allowed_profiles.is_none()
                        && provider_route.is_none()
                        && request.launch.profile.is_some(),
                    ..Default::default()
                },
            )
            .await?;
        if let Some((_, choice, identity)) = provider_route {
            if routing::switch_account_identity(&prepared.request.args["profile_snapshot"])
                != identity
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "provider switch account changed during launch preparation",
                ));
            }
            prepared.request.args["profile_choice"] = json!(choice);
        }
        prepared.request.args["project"] = json!(scope);
        if let Some(target) = target {
            prepared.request.args["registered_project"] = json!(target.id);
            prepared.request.args[SWITCH_PROJECT_REVISION_ARG] = json!(target.revision);
        } else {
            prepared.request.args["registered_project"] = json!(source.project);
        }
        if target
            .as_ref()
            .is_none_or(|target| target.id == source.project)
            && let Some(reason) = &source.policy_opt_out_reason
        {
            prepared.request.args["no_policy"] = json!(reason);
        }
        if scope.is_empty() {
            prepared.request.args[SWITCH_BLANK_SCOPE_ARG] = json!(true);
        }
        if self
            .secret_policy_snapshot()
            .contains_payload_secret(&prepared.request.args)
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "switch launch contains a known secret",
            ));
        }
        if work.manager.is_none()
            && (prepared.workspace.is_some() || Some(workspace) != source.workspace.as_deref())
            && switch_source_clean(source).await != Some(true)
        {
            return Err(Error::new(
                ErrorCode::Dirty,
                "save uncommitted changes before moving to a different checkout",
            ));
        }
        if let Some((manager, epoch)) = &work.manager {
            prepared.request.args["project"] = json!(manager.project_scope());
            prepared.request.args["parent"] = json!(manager.id);
            prepared.request.args["assignment_epoch"] = json!(epoch);
            prepared
                .request
                .args
                .as_object_mut()
                .unwrap()
                .remove(SWITCH_BLANK_SCOPE_ARG);
        }
        if (allowed_profiles.is_some() || continuation.is_some())
            && let Some(reason) = eliot_core::handoff_authority_refusal(
                &source.profile_snapshot,
                &prepared.request.args["profile_snapshot"],
            )
        {
            return Err(Error::new(ErrorCode::NotAllowed, reason));
        }

        // A standalone Owner Stop interrupts a live turn and settles custody
        // even for a Failed or Lost generation. Never delete the native session.
        let mut stop = SubmitCommand::new(ulid::Ulid::generate().to_string(), "stop");
        stop.target = Some(source.id.clone());
        stop.expected_generation = Some(source.generation);
        let admission = self
            .inner
            .store
            .admission()
            .await
            .write(|s, now| s.submit("owner", stop, now))?;
        self.publish_locked(&admission.events);
        self.run_switch_command(admission.command.id).await?;
        let facts = self.prepare_handoff_facts(source).await?;
        let launch = {
            let _settings = self.inner.store.settings.read().await;
            let mut store = self.inner.store.admission().await;
            self.check_command_admission_mode("launch")?;
            self.admit_prepared_submission(
                &mut store,
                "owner",
                prepared,
                SubmissionContext::default(),
            )?
        };
        self.publish_locked(&launch.events);
        self.run_switch_command(launch.command.id).await?;
        let policy = self.secret_policy_snapshot();
        let change = self
            .inner
            .store
            .admission()
            .await
            .write(|s, now| s.finish_switch(&work, &facts, &policy, now))?;
        self.publish_locked(&change.events);
        if let Some(handoff) = change.value.handoff {
            for child in handoff.children {
                self.schedule_command(child, None);
            }
            self.notify_claim_conflicts(
                &handoff.to,
                &handoff.claims,
                &handoff.claim_conflicts,
                None,
            )
            .await;
        }
        Ok(())
    }

    async fn run_switch_command(&self, id: String) -> Result<()> {
        self.clone().process_command(id.clone(), None).await;
        let command = self
            .inner
            .store
            .read(|s| s.get_command(&id))?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "switch command missing"))?;
        if command.state != CommandState::Applied {
            let outcome = command.outcome.unwrap_or_default();
            let message = outcome["message"]
                .as_str()
                .or_else(|| outcome["reason"].as_str())
                .unwrap_or(command.state.as_str());
            return Err(Error::new(
                ErrorCode::BadState,
                format!("{}: {message}", command.verb),
            ));
        }
        if command.verb == "stop" {
            return Ok(());
        }
        let id = command
            .target
            .ok_or_else(|| Error::new(ErrorCode::LaunchNotReady, "launch returned no Agent"))?;
        let mut progress = self.inner.progress.subscribe();
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(agent) = self.inner.store.read(|s| s.get_agent(&id))? {
                if agent.state == eliot_core::AgentState::Idle {
                    return Ok(());
                }
                if agent.is_terminal() || progress.changed().await.is_err() {
                    break;
                }
            }
            Err(Error::new(
                ErrorCode::LaunchNotReady,
                format!("{id} exited during launch"),
            ))
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::LaunchNotReady,
                "replacement session did not become ready",
            )
        })?
    }
}

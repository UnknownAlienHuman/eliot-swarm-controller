use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::LaunchWaitReason;
use eliot_core::api::{
    LaunchIntentGetRequest, LaunchQueueListRequest, LaunchQueueRequest, ManagerBudgetRequest,
};
use eliot_store::{DirectLaunchArbitration, PendingLaunch};

pub(super) const PLAIN_AGENT_LAUNCH: &str = "plain_agent_launch";

pub(super) fn reject_launch_derived_keys(args: &Value) -> Result<()> {
    let args = args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    if args.contains_key("profile_snapshot") {
        return Err(Error::new(
            ErrorCode::Invalid,
            "omit profile_snapshot for launch; the daemon freezes it from the named profile (Agent children reuse the parent snapshot or name a child_profiles entry)",
        ));
    }
    for reserved in [
        "registered_project",
        eliot_core::PROJECT_CHECK_GOAL_ARG,
        eliot_core::PROJECT_POLICY_APPLIED_ARG,
        "admission_mode",
        "auto_worktree",
        PLAIN_AGENT_LAUNCH,
        "project_assignment_launch",
        eliot_core::api::PROJECT_MANAGER_TASK_AUTHORITY_ARG,
        "project_transfer_launch",
        "profile_choice",
        "goal_audit_source",
        "instruction_sources",
        sources::RETAINED_SOURCE_SNAPSHOT,
        sources::LAUNCH_OWNER_RULES,
        eliot_store::STAND_CHAT_PARENT_IDENTITY_ARG,
        "source_plan",
        "target_environment",
        "workspace_preparation",
        "repo_common_dir",
        "base_oid",
        "worktree_path",
        "frozen_setup",
        "setup",
        "target_generation",
        "switch_reuse_source_checkout",
        // Switch-only markers the worker sets after preparation; a launch
        // caller can never carry a verified target revision or a retained
        // blank scope past admission.
        SWITCH_PROJECT_REVISION_ARG,
        SWITCH_BLANK_SCOPE_ARG,
    ] {
        if args.contains_key(reserved) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("launch field {reserved} is resolved by the daemon"),
            ));
        }
    }
    Ok(())
}

impl Router {
    // With no older work there is no ordering decision to defer. Test this
    // under the same writer guard as the reservation and cursor advance.
    pub(super) async fn try_direct_launch(
        &self,
        principal: &Principal,
        submission: CommandSubmission,
        workspace: Option<WorkspacePreparationInput>,
        context: SubmissionContext<'_>,
    ) -> Result<Option<Admission>> {
        let admission = {
            let mut store = self.inner.store.lock().await;
            if store.has_pending_launches()? {
                return Ok(None);
            }
            let args = &submission.request().args;
            let project = args["registered_project"]
                .as_str()
                .or_else(|| args["project"].as_str())
                .unwrap_or_default()
                .to_owned();
            let admission = self.admit_submission(
                &mut store,
                &principal_name(principal),
                submission,
                workspace,
                SubmissionContext {
                    direct_launch: Some(DirectLaunchArbitration {
                        project: &project,
                        blocked_scopes: &HashSet::new(),
                    }),
                    ..context
                },
            )?;
            self.publish_locked(&admission.events);
            admission
        };
        if admission.is_new {
            self.schedule_admission(&admission);
        }
        Ok(Some(admission))
    }

    pub(super) async fn defer_direct_launch(
        &self,
        original: &SubmitCommand,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        reject_launch_derived_keys(&original.args)?;
        self.reject_secret_command_args(original)?;
        original.validate()?;
        if original.selector.is_some() {
            return Err(Error::new(ErrorCode::Invalid, "launch takes no selector"));
        }
        if let Some(text) = original.args.get("text").and_then(Value::as_str) {
            eliot_core::validate_persisted_command_text_len(text.len())?;
        }
        let result = self
            .persist_launch_intent(principal, original, original.clone(), context, true)
            .await;
        match result {
            Ok(view) => self.direct_launch_result(view).await,
            Err(error) => {
                // A concurrent fast admission can win during project discovery.
                let mut retry = original.clone();
                let replay = self
                    .replay_command_submission(&mut retry, principal, context.remote)
                    .await;
                super::command_admission::settle_admission_reply(error, replay)
            }
        }
    }

    pub(super) async fn direct_launch_result(
        &self,
        view: eliot_core::api::LaunchIntentView,
    ) -> Result<Value> {
        use eliot_core::api::LaunchIntentState;
        let state = match view.state {
            LaunchIntentState::Admitted => {
                let store = self.inner.store.lock().await;
                let command = store.get_command(&view.id)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "retained launch command is no longer available",
                    )
                })?;
                return self.retained_command_result(Admission {
                    command,
                    linked_command: store.get_linked_send(&view.id)?,
                    is_new: false,
                    events: Vec::new(),
                });
            }
            LaunchIntentState::Queued => CommandState::Queued,
            LaunchIntentState::Rejected => CommandState::Rejected,
        };
        Ok(json!(CommandSubmitResponse {
            command_id: view.id.clone(),
            agent: None,
            generation: None,
            state,
            outcome: Some(json!({"launch_intent": view})),
            linked_command: None,
        }))
    }

    pub(super) async fn enqueue_launch(
        &self,
        params: RpcParams<'_, eliot_core::api::LaunchQueueRequest>,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<RpcReply<eliot_core::api::LaunchIntentView>> {
        let mut original: LaunchQueueRequest = params.decode()?;
        original.validate()?;
        // The intake flag selects the scheduler. Strip it from the
        // retained request so an old Agent intent still replays exactly.
        let task_intake = take_task_launch_intake(&mut original.args, principal);
        let mut request = original.command();
        let caller = principal_name(principal);
        // A matching Task admission already exists in both branches below.
        let task_intent_reply = |store: &eliot_store::Store| {
            store
                .launch_intent(&caller, &original.id)
                .and_then(encode)
                .map_err(|error| error.with_code(ErrorCode::AdmissionUnknown))
        };
        {
            let store = self.inner.store.lock().await;
            if task_intake && store.launch_task_receipt(&request)?.is_some() {
                return task_intent_reply(&store);
            }
            if let Some(view) = store.replay_launch_intent(&caller, &original)? {
                return encode(view);
            }
            hierarchy::authorize_agent_submit(&store, principal)?;
        }
        authorize_command(principal, &mut request)?;
        self.check_command_admission_mode("launch")?;
        reject_launch_derived_keys(&request.args)?;
        super::goals::launch::validate_launch_inputs(
            &request.args,
            matches!(principal, Principal::Owner),
        )?;
        if contains_known_secret_including_keys(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "queued launch contains a known credential",
            ));
        }
        self.authorize_submission_scope(&mut request, principal)
            .await?;
        if self
            .admit_managed_goal_launch(&request, principal, task_intake)
            .await?
            .is_some()
        {
            let store = self.inner.store.lock().await;
            return task_intent_reply(&store);
        }
        let view = self
            .persist_launch_intent(principal, &original.command(), request, context, false)
            .await?;
        encode(view)
    }

    async fn persist_launch_intent(
        &self,
        principal: &Principal,
        original: &SubmitCommand,
        mut request: SubmitCommand,
        context: SubmissionContext<'_>,
        direct: bool,
    ) -> Result<eliot_core::api::LaunchIntentView> {
        let caller = principal_name(principal);
        if request.args.get("chat") != Some(&Value::Bool(true)) {
            let store = self.inner.store.lock().await;
            hierarchy::default_child_workspace(&store, &mut request)?;
            drop(store);
            normalize_launch(&mut request, principal)?;
        } else {
            require_owner(principal)?;
        }
        let project = self.queued_launch_project(&request).await?;
        // Task classification was made at admission. A Project policy edit
        // while this waits must not reinterpret the request at dispatch.
        request.args[PLAIN_AGENT_LAUNCH] = Value::Bool(true);
        if direct {
            // Reserved input also makes a pre-upgrade arbiter fail closed
            // instead of assigning a second, unrelated command ID.
            request.args["admission_mode"] = json!("arbitrated_direct");
        }
        let view = {
            let mut store = self.inner.store.lock().await;
            check_binding(&store)?;
            self.check_command_admission_mode("launch")?;
            store.enqueue_launch(&caller, original, request, &project, context, now_ms())?
        };
        self.signal_progress();
        self.signal_launch_arbitration();
        Ok(view)
    }

    pub(super) async fn read_launch_intent(
        &self,
        params: RpcParams<'_, eliot_core::api::LaunchIntentGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::LaunchIntentView>> {
        let request: LaunchIntentGetRequest = params.decode()?;
        request.validate()?;
        let name = principal_name(principal);
        encode(
            self.read_snapshot(move |store| store.launch_intent(&name, &request.id))
                .await?,
        )
    }

    pub(super) async fn read_launch_queue(
        &self,
        params: RpcParams<'_, eliot_core::api::LaunchQueueListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::LaunchQueueView>> {
        let request: LaunchQueueListRequest = params.decode()?;
        request.validate()?;
        let name = principal_name(principal);
        encode(
            self.read_snapshot(move |store| store.launch_queue(&name, &request))
                .await?,
        )
    }

    pub(super) async fn set_manager_budget(
        &self,
        params: RpcParams<'_, eliot_core::api::ManagerBudgetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ManagerBudgetView>> {
        let request: ManagerBudgetRequest = params.decode()?;
        request.validate()?;
        let view = {
            let mut store = self.inner.store.lock().await;
            let limits = crate::config::load_scope_limits(&self.inner.data_root)?;
            store.set_manager_budget(&principal_name(principal), &request, &limits, now_ms())?
        };
        self.signal_progress();
        self.signal_launch_arbitration();
        encode(view)
    }

    pub(crate) async fn queued_launch_project(&self, request: &SubmitCommand) -> Result<String> {
        if let Some(parent) = request.args.get("parent").and_then(Value::as_str) {
            return self
                .inner
                .store
                .lock()
                .await
                .get_agent(parent)?
                .map(|agent| agent.project)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::StaleGeneration,
                        "queued launch parent disappeared",
                    )
                });
        }
        if request.args.get("chat") == Some(&Value::Bool(true)) {
            return Ok(String::new());
        }
        let workspace = std::path::Path::new(required_text(&request.args, "workspace")?);
        let workspace = std::fs::canonicalize(workspace).map_err(|_| {
            Error::new(
                ErrorCode::WorkspaceUnavailable,
                "queued launch workspace is unavailable",
            )
        })?;
        let resolved = super::project_discovery::discover_project(
            &self.inner.data_root,
            &self.inner.store,
            &workspace,
            &self.secret_policy_snapshot(),
        )
        .await?;
        // Match the normal launch identity for unregistered workspaces.
        Ok(resolved
            .project
            .map(|p| p.id)
            .unwrap_or_else(|| workspace.to_string_lossy().into_owned()))
    }

    pub(crate) async fn launch_arbitration(
        &self,
    ) -> Result<(Option<String>, HashMap<String, u8>, Vec<(String, i64, i64)>)> {
        let limits = crate::config::load_scope_limits(&self.inner.data_root);
        let store = self.inner.store.lock().await;
        let priorities = match limits {
            Ok(limits) => store.arbitration_priorities(&limits)?,
            // Invalid source is reported by settings reload. Keep the timer
            // worker alive so later corrected settings can be applied.
            Err(_) => HashMap::new(),
        };
        Ok((
            store.arbitration_cursor()?,
            priorities,
            store.launch_projects()?,
        ))
    }

    pub(crate) async fn pending_launch(
        &self,
        project: &str,
        through: i64,
    ) -> Result<Option<(PendingLaunch, SubmitCommand)>> {
        self.inner
            .store
            .lock()
            .await
            .pending_launch(project, through)
    }

    async fn prepare_arbitrated_launch(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        owner_automation: bool,
    ) -> Result<PreparedSubmission> {
        if request
            .args
            .get("workspace")
            .and_then(Value::as_str)
            .is_some_and(|path| !std::path::Path::new(path).is_dir())
        {
            return Err(Error::new(
                ErrorCode::WorkspaceUnavailable,
                "queued launch workspace is unavailable",
            ));
        }
        if let Some(args) = request.args.as_object_mut() {
            args.remove(PLAIN_AGENT_LAUNCH);
        }
        self.prepare_submission_with_routing(
            request,
            principal,
            false,
            super::SubmissionScope::Verify,
            routing::LaunchRouting {
                arbitrated: true,
                owner_automation,
                ..Default::default()
            },
        )
        .await
    }

    pub(crate) async fn prepare_launch_intent(
        &self,
        intent: &PendingLaunch,
        mut frozen_request: SubmitCommand,
    ) -> Result<PreparedSubmission> {
        let principal = if intent.principal == "owner" {
            Principal::Owner
        } else {
            let (id, generation) = intent
                .principal
                .strip_prefix("agent:")
                .and_then(|value| value.split_once(':'))
                .and_then(|(id, generation)| Some((id, generation.parse().ok()?)))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "queued launch principal is malformed",
                    )
                })?;
            Principal::Agent {
                id: id.to_owned(),
                generation,
            }
        };
        if intent.direct
            && let Some(args) = frozen_request.args.as_object_mut()
        {
            args.remove("admission_mode");
        }
        if frozen_request.args.get("sources").is_some()
            && frozen_request
                .args
                .get(super::sources::RETAINED_SOURCE_SNAPSHOT)
                .is_none()
        {
            let candidate = self
                .capture_queued_source_snapshot(&frozen_request)
                .await?
                .ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "source snapshot is missing")
                })?
                .to_value()?;
            if self.secret_policy_snapshot().contains_value(&candidate) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "queued source contains a known credential",
                ));
            }
            let retained = self
                .inner
                .store
                .lock()
                .await
                .retain_launch_source_snapshot(&intent.view.id, &candidate)?;
            frozen_request.args[super::sources::RETAINED_SOURCE_SNAPSHOT] = retained;
        }
        let prepared = self
            .prepare_arbitrated_launch(frozen_request, &principal, intent.owner_automation)
            .await?;
        let project = if prepared.request.args.get("parent").is_some() {
            self.queued_launch_project(&prepared.request).await?
        } else {
            prepared.request.args["registered_project"]
                .as_str()
                .or_else(|| prepared.request.args["project"].as_str())
                .unwrap_or_default()
                .to_owned()
        };
        if project != intent.view.project {
            return Err(Error::new(
                ErrorCode::BadState,
                "queued launch project identity changed",
            ));
        }
        Ok(prepared)
    }

    pub(crate) async fn try_launch_intent_in_pass(
        &self,
        intent: &PendingLaunch,
        prepared: Result<PreparedSubmission>,
        blocked_scopes: &HashSet<String>,
    ) -> Result<LaunchArbitrationAttempt> {
        let mut route = intent.route.clone();
        let automatic = intent.owner_automation || intent.principal.starts_with("agent:");
        let outcome = async {
            let prepared = prepared?;
            route = checked_route(&prepared.request, route.as_deref(), automatic)?;
            let mut store = self.inner.store.lock().await;
            self.check_command_admission_mode("launch")?;
            let snapshot = &prepared.request.args["profile_snapshot"];
            if let Some(harness) = snapshot["harness"].as_str()
                && self.harness_auth_applies(harness, snapshot)
                && store.harness_auth_held(harness)?
            {
                return Err(Error::new(
                    ErrorCode::AuthRequired,
                    "vendor sign-in is pending",
                ));
            }
            let admission = store.admit_launch_intent(
                intent,
                CommandSubmission::from(prepared.request)
                    .with_launch_owner_rules(prepared.owner_rules),
                prepared.workspace,
                blocked_scopes,
                now_ms(),
            )?;
            self.publish_locked(&admission.events);
            Ok(admission)
        }
        .await;
        match outcome {
            Ok(admission) => {
                self.schedule_admission(&admission);
                self.signal_progress();
                self.signal_launch_arbitration();
                Ok(LaunchArbitrationAttempt::Admitted)
            }
            Err(error) if error.code == ErrorCode::ArbitrationRetry => {
                Ok(LaunchArbitrationAttempt::RetryPass)
            }
            Err(error)
                if error.code == ErrorCode::DaemonUpdateInProgress
                    || (error.code == ErrorCode::Unavailable
                        && self.inner.mode.load(Ordering::SeqCst) != super::MODE_OPEN) =>
            {
                Ok(LaunchArbitrationAttempt::Other)
            }
            Err(error) if let Some(wait) = launch_wait_reason(&error, intent.owner_automation) => {
                let capacity_scope =
                    (wait.code == "capacity_unavailable").then(|| wait.scope.clone());
                if intent.view.reason.as_ref() != Some(&wait) || intent.route != route {
                    self.inner.store.lock().await.note_launch_wait(
                        intent,
                        wait.clone(),
                        route.as_deref(),
                        false,
                    )?;
                }
                Ok(match capacity_scope {
                    Some(scope) => LaunchArbitrationAttempt::CapacityWait(scope),
                    None => LaunchArbitrationAttempt::Other,
                })
            }
            Err(error)
                if eliot_core::is_deterministic_pre_admission_rejection(error.code.as_str()) =>
            {
                self.inner.store.lock().await.note_launch_wait(
                    intent,
                    LaunchWaitReason {
                        code: error.code.as_str().to_owned(),
                        scope: "launch".into(),
                        changed_by: "caller".into(),
                    },
                    None,
                    true,
                )?;
                self.signal_progress();
                Ok(LaunchArbitrationAttempt::Rejected)
            }
            Err(error) => {
                let mut store = self.inner.store.lock().await;
                if store.is_write_faulted() {
                    return Err(error);
                }
                let reason = LaunchWaitReason {
                    code: error.code.as_str().to_owned(),
                    scope: "launch".into(),
                    changed_by: "owner".into(),
                };
                if intent.view.reason.as_ref() != Some(&reason) || intent.route != route {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "launch.intent_wait",
                        &[("intent", &intent.view.id)],
                        Some(&error),
                    );
                    store.note_launch_wait(intent, reason, route.as_deref(), false)?;
                }
                Ok(LaunchArbitrationAttempt::Other)
            }
        }
    }
}

pub(crate) enum LaunchArbitrationAttempt {
    Rejected,
    Admitted,
    CapacityWait(String),
    RetryPass,
    Other,
}

pub(crate) fn checked_route(
    request: &SubmitCommand,
    previous: Option<&str>,
    automatic: bool,
) -> Result<Option<String>> {
    if automatic && request.args.get("profile_choice").is_some() {
        return Ok(None);
    }
    let mut snapshot = request.args["profile_snapshot"].clone();
    if let Some(scopes) = snapshot["capacity_scopes"].as_array_mut() {
        for scope in scopes {
            if let Some(object) = scope.as_object_mut() {
                object.remove("max_live");
            }
        }
    }
    let mut workspace = request.args.get("workspace_preparation").cloned();
    if let Some(object) = workspace.as_mut().and_then(Value::as_object_mut) {
        // Preparation chooses a fresh unused destination on each probe.
        // The repository, frozen base, naming inputs and setup must still match.
        object.remove("worktree_path");
        if object
            .get("generated")
            .and_then(|generated| generated.get("branch"))
            .and_then(Value::as_str)
            .is_none()
        {
            object.remove("requested_branch");
        }
    }
    let digest = eliot_core::canonical_json_sha256(&json!({
        "profile":request.args["profile"],"snapshot":snapshot,"workspace":workspace,
    }))
    .map_err(|_| Error::new(ErrorCode::Internal, "cannot bind queued launch route"))?;
    let digest = digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let profile = request
        .args
        .get("profile_choice")
        .and_then(|_| request.args["profile"].as_str());
    let route = profile.map_or_else(|| digest.clone(), |profile| format!("{profile}:{digest}"));
    if previous.is_some_and(|previous| previous != route && previous != digest) {
        return Err(Error::new(
            ErrorCode::BadState,
            "queued launch route changed; submit a new intent",
        ));
    }
    Ok(Some(route))
}

fn encode<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode_internal(value, "cannot encode launch arbitration readback")
}

fn launch_wait_reason(
    error: &eliot_core::Error,
    owner_automation: bool,
) -> Option<LaunchWaitReason> {
    let scope = match error.code.as_str() {
        "capacity_unavailable" => error
            .message
            .strip_prefix("configured capacity bound ")
            .and_then(|text| {
                text.rsplit_once(" max_live=")
                    .or_else(|| text.rsplit_once(" max_busy="))
            })
            .map_or("reservation", |(scope, _)| scope),
        "provider_held" => error
            .message
            .strip_prefix("provider scope ")
            .and_then(|text| text.split_once(" is held"))
            .map_or("profile", |(scope, _)| scope),
        "quota_reserve" | "quota_unknown" => "profile",
        "transfer_in_progress" => "transfer",
        "workspace_unavailable" => "workspace",
        _ => return None,
    };
    Some(LaunchWaitReason {
        code: error.code.as_str().to_owned(),
        scope: scope.to_owned(),
        changed_by: if owner_automation {
            "owner"
        } else if scope.starts_with("manager_assignment:")
            && error
                .message
                .ends_with("; current manager can change the delegated limit")
        {
            "owner_or_delegated_manager"
        } else {
            "owner"
        }
        .to_owned(),
    })
}

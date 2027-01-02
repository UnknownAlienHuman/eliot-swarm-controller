//! Command submission, preparation and retained admission readback.

use super::*;

pub(crate) struct PreparedSubmission {
    pub(crate) request: SubmitCommand,
    pub(crate) workspace: Option<WorkspacePreparationInput>,
    pub(super) owner_rules: Option<eliot_store::OwnerRulesSnapshot>,
    pub(super) disk_available: Option<u64>,
}

impl Router {
    pub(super) async fn rpc_command_submit(
        &self,
        params: RpcParams<'_, CommandSubmitRequest>,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<RpcReply<CommandSubmitResponse>> {
        let result = self
            .submit_decoded(params.decode()?, principal, context)
            .await
            .map_err(eliot_core::AdmissionRefusal::at_preflight);
        if let Err(error) = &result
            && eliot_core::AdmissionRefusal::of(error).is_some()
            && let Some(id) = params.as_value().get("id").and_then(Value::as_str)
            && ulid::Ulid::from_string(id).is_ok()
        {
            let log_principal = diagnostic_principal(principal);
            crate::logging::record(
                &self.secret_policy_snapshot(),
                crate::logging::ADMISSION_REFUSAL_CODE,
                &[
                    ("principal", log_principal.as_str()),
                    ("method", "command.submit"),
                    ("command", id),
                ],
                Some(error),
            );
        }
        RpcReply::from_stored(result?)
    }

    pub(super) async fn submit(
        &self,
        params: &Value,
        principal: &Principal,
        _method: &'static str,
    ) -> Result<Value> {
        self.submit_bound(params, principal, SubmissionContext::default())
            .await
    }

    pub(super) async fn submit_bound(
        &self,
        params: &Value,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        let request = eliot_core::api::discovery::decode_params(params.clone())?;
        self.submit_decoded(request, principal, context).await
    }

    pub(super) async fn submit_decoded(
        &self,
        mut request: CommandSubmitRequest,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        authorize_command(principal, &mut request)?;
        if is_attachment_verb(&request.verb) || request.verb == "worktree.remove" {
            require_owner(principal)?;
        }
        let launch = request.verb == "launch";
        let task_intake = launch && take_task_launch_intake(&mut request.args, principal);
        // A retry must not need the original checkout, profile or source files.
        let task_configure = request.verb == "configure" && request.args.get("scope").is_some();
        if matches!(
            request.verb.as_str(),
            "launch" | "git.integrate" | "worktree.remove" | "steer" | "attach"
        ) || request.args.get("sources").is_some()
            || task_configure
            || self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
        {
            let caller = principal_name(principal);
            let store = self.inner.store.readers().snapshot()?;
            if task_configure && let Some(value) = store.task_configure_replay(&request)? {
                return Ok(json!(value));
            }
            if let Some(admission) = store.replay_command_submission(&caller, &request.id)? {
                return self.retained_command_result(admission);
            }
            if launch && let Some(intent) = store.direct_launch_intent(&caller, &request.id)? {
                return self.direct_launch_result(intent);
            }
            // A hook-delivered steer needs a runtime advertising this capability.
            if request.verb == "steer"
                && request.args["interrupt"] != true
                && let Some(id) = request.target.as_deref()
                && let Some(agent) = store.get_agent(id)?
            {
                self.inner.plugin_host.check_steer_target(&agent)?;
            }
        }
        if [
            sources::RETAINED_SOURCE_SNAPSHOT,
            eliot_store::SEND_SOURCE_BASE_BYTES_ARG,
        ]
        .iter()
        .any(|key| request.args.get(key).is_some())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "source delivery metadata is daemon-owned",
            ));
        }
        let _cleanup = match (request.verb.as_str(), request.target.as_deref()) {
            ("worktree.remove" | "resume", Some(agent)) => {
                Some(self.worktree_cleanup_lock(agent).await)
            }
            _ => None,
        };
        if request.verb == "worktree.remove"
            && let Some(target) = request.target.as_deref()
            && let Some(workspace) = self.inner.store.read(|store| store.get_workspace(target))?
            && workspace.phase == eliot_core::WorkspacePhase::Failed
        {
            self.inner
                .workspaces
                .recheck_removal_custody(&workspace)
                .await?;
        }
        if launch
            && let Some(receipt) = self
                .admit_managed_goal_launch(&request, principal, task_intake)
                .await?
        {
            return Ok(task_launch_submit_result(receipt));
        }
        let original = launch.then(|| request.clone());
        let result = async {
            let prepared = self
                .prepare_submission_with_routing(
                    request,
                    principal,
                    routing::LaunchRouting {
                        owner_automation: context.owner_automation,
                        ..Default::default()
                    },
                )
                .await?;
            self.admit_grouped_submission(principal, prepared, context)
                .await
        }
        .await;
        let admission = match result {
            Ok(admission) => admission,
            Err(error)
                if let Some(original) = original
                    && let Some(reason) = eliot_store::account_wait(&error) =>
            {
                return self
                    .defer_direct_launch(&original, principal, context, reason)
                    .await;
            }
            Err(error) => return Err(error),
        };
        crate::logging::record_debug(
            &self.secret_policy_snapshot(),
            "command.admitted",
            &[
                ("command_id", &admission.command.id),
                ("verb", &admission.command.verb),
            ],
            &[],
        );
        self.retained_command_result(admission)
    }

    pub(super) fn admit_prepared_submission(
        &self,
        store: &mut crate::store_lock::StoreAdmission<'_>,
        principal: &str,
        prepared: PreparedSubmission,
        context: SubmissionContext<'_>,
    ) -> Result<Admission> {
        check_binding(store.read()?)?;
        self.check_command_admission_mode(&prepared.request.verb)?;
        crate::rpc_latency::measure_admission(|| {
            store.write(|s, now| {
                s.submit_with_context(
                    principal,
                    CommandSubmission::from(prepared.request)
                        .with_launch_inputs(prepared.owner_rules, prepared.disk_available),
                    prepared.workspace,
                    context,
                    now,
                )
            })
        })
    }

    pub(super) async fn admit_prepared_owner_submission(
        &self,
        prepared: PreparedSubmission,
    ) -> Result<Admission> {
        let admission = {
            let _settings = self.inner.store.settings.read().await;
            let mut store = self.inner.store.admission().await;
            let admission = self.admit_prepared_submission(
                &mut store,
                "owner",
                prepared,
                SubmissionContext::default(),
            )?;
            self.publish_locked(&admission.events);
            admission
        };
        self.note_and_schedule_admission(&admission);
        self.signal_progress();
        Ok(admission)
    }

    /// Admit one prepared submission, grouping it with already-ready
    /// submissions under a single COMMIT when the writer is contended. The
    /// fast path commits alone exactly like the previous single admission;
    /// queued items share one group COMMIT and each caller is acknowledged
    /// only with its own outcome, after that COMMIT.
    async fn admit_grouped_submission(
        &self,
        principal: &Principal,
        prepared: PreparedSubmission,
        context: SubmissionContext<'_>,
    ) -> Result<Admission> {
        let _settings = self.inner.store.settings.read().await;
        let queue = &self.inner.command_submits;
        let queued_at = std::time::Instant::now();
        // A ready Owner Stop competes for the writer directly, not for
        // leadership of an ordinary submission batch.
        if let Some((mut store, flush)) =
            if matches!(principal, Principal::Owner) && prepared.request.verb == "stop" {
                Some((self.inner.store.control_admission().await, None))
            } else {
                queue
                    .try_immediate(&self.inner.store)
                    .map(|(store, flush)| (store, Some(flush)))
            }
        {
            let principal = principal_name(principal);
            let admission =
                self.admit_prepared_submission(&mut store, &principal, prepared, context)?;
            if !admission.events.is_empty() {
                self.publish_locked(&admission.events);
            }
            drop(store);
            drop(flush);
            self.note_and_schedule_admission(&admission);
            self.signal_progress();
            return Ok(admission);
        }
        // The elected leader may belong to a different RPC.
        let owner_decision = crate::store_lock::command_submissions::current_binding();
        let (reply, mut received) = oneshot::channel();
        let _waiter = queue.register(PendingCommandSubmission {
            item: eliot_store::CommandSubmitGroupItem {
                principal: principal_name(principal),
                submission: CommandSubmission::from(prepared.request)
                    .with_launch_inputs(prepared.owner_rules, prepared.disk_available),
                workspace: prepared.workspace,
                remote: context.remote.cloned(),
                owner_process: context.owner_process.cloned(),
                owner_automation: context.owner_automation,
            },
            owner_decision,
            queued_at: crate::rpc_latency::observes_admission().then_some(queued_at),
            reply,
        });
        loop {
            // One live RPC leads. If it is cancelled while acquiring the
            // writer, another waiter takes over with the same ready FIFO.
            let _flush = tokio::select! {
                biased;
                receipt = &mut received => {
                    let receipt = receipt
                        .map_err(|_| {
                            Error::new(
                                ErrorCode::Unknown,
                                "command admission result was not delivered",
                            )
                        })??;
                    if let Some(commit) = receipt.commit {
                        // The group leader boundary is this admission's writer
                        // wait: queueing until the leader acquires the writer
                        // for the group.
                        crate::rpc_latency::record_admission(
                            commit,
                            receipt.writer_wait,
                            receipt.writer_wait,
                        );
                    }
                    return Ok(receipt.admission);
                }
                guard = queue.flush.lock() => guard,
            };
            self.flush_command_submissions().await;
        }
    }

    fn note_and_schedule_admission(&self, admission: &Admission) {
        if admission.is_new && command_needs_worker(&admission.command) {
            self.schedule_admission(admission);
        }
    }

    async fn flush_command_submissions(&self) {
        let deliveries = self
            .inner
            .store
            .flush_command_submissions(
                &self.inner.command_submits,
                CommandBatchContext {
                    mode: Arc::clone(&self.inner.mode),
                    bus: self.inner.bus.clone(),
                },
            )
            .await;
        if deliveries.is_empty() {
            return;
        }
        self.signal_progress();
        for delivery in &deliveries {
            if let Ok(receipt) = &delivery.outcome {
                self.note_and_schedule_admission(&receipt.admission);
            }
        }
        for delivery in deliveries {
            let _ = delivery.reply.send(delivery.outcome);
        }
    }

    pub(super) fn check_command_admission_mode(&self, verb: &str) -> Result<()> {
        check_command_admission_mode(&self.inner.mode, verb)
    }

    pub(super) fn retained_command_result(&self, admission: Admission) -> Result<Value> {
        self.signal_progress();
        Ok(json!(submit_result(
            &admission.command,
            admission.linked_command.as_ref()
        )))
    }

    async fn prepare_git_integrate(
        &self,
        request: &mut SubmitCommand,
        principal: &Principal,
    ) -> Result<()> {
        let definition: eliot_core::api::GitIntegrateDefinitionArgs =
            eliot_core::api::discovery::decode_params_at(request.args.clone(), "params.args")?;
        let registration = self
            .inner
            .store
            .read(|s| s.get_project_registration("owner", &definition.repository))?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "Git integration repository is not registered",
                )
            })?;
        let caller = match principal {
            Principal::Owner => None,
            Principal::Agent { id, generation } => {
                let agent = self.inner.store.read(|s| s.get_agent(id))?.ok_or_else(|| {
                    Error::new(ErrorCode::StaleGeneration, "manager Agent is absent")
                })?;
                Some(eliot_core::api::GitIntegrateCaller {
                    agent: id.clone(),
                    generation: *generation,
                    project_scope: agent.project_scope().to_owned(),
                    workspace: agent.workspace.ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "manager has no workspace")
                    })?,
                    control: agent.control,
                })
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "git.integrate requires Owner or manager authority",
                ));
            }
        };
        request.args =
            json!(crate::git_integration::freeze(&registration, &definition, caller).await?);
        Ok(())
    }

    pub(super) async fn prepare_submission(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
    ) -> Result<PreparedSubmission> {
        authorize_command(principal, &mut request)?;
        self.prepare_submission_with_routing(request, principal, Default::default())
            .await
    }

    pub(super) async fn prepare_submission_with_routing(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<PreparedSubmission> {
        let queued_source_snapshot = request
            .args
            .as_object_mut()
            .and_then(|args| args.remove(sources::RETAINED_SOURCE_SNAPSHOT));
        let mut workspace = None;
        let mut owner_rules = None;
        if request.verb == "launch" {
            self.inner
                .store
                .read(|s| hierarchy::default_child_workspace(s, &mut request))?;
            let chat = match request.args.get("chat") {
                None => false,
                Some(Value::Bool(value)) => *value,
                _ => {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "launch chat must be a boolean",
                    ));
                }
            };
            if chat {
                require_owner(principal)?;
                if ["workspace", "worktree", "base", "parent", "project"]
                    .iter()
                    .any(|key| request.args.get(*key).is_some())
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "chat launch omits workspace, project, parent and worktree",
                    ));
                }
                let configured = crate::config::load_daemon_config(&self.inner.data_root)?;
                let root = crate::config::validate_chats_location(
                    &self.inner.data_root,
                    configured.chats_root.as_deref(),
                )?;
                // Same repair rule as the data-root start: the probe
                // and the start share one check and one repair.
                // Report before propagating: a repair must not be
                // lost to a later refusal.
                let (root, removed) = cleanup::private_chat_root(&root)?;
                self.report_acl_repairs(
                    &self.secret_policy_snapshot(),
                    &self.inner.data_root,
                    removed,
                )
                .await;
                let data = std::fs::canonicalize(&self.inner.data_root)
                    .map_err(|_| Error::new(ErrorCode::Unavailable, "data root unavailable"))?;
                if (root.starts_with(&data) || data.starts_with(&root))
                    && crate::config::stand_store_root(&data)?.is_none()
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "chats_root must be outside the daemon data directory",
                    ));
                }
                request.args["workspace"] = json!(root.to_string_lossy());
            }
            normalize_launch(&mut request, principal)?;
            let parent_workspace = {
                let store = self.inner.store.readers().snapshot()?;
                hierarchy::inherit_launch_project_scope(&store, &mut request)?
            };
            let resolve_project = !chat && request.args.get("parent").is_none();
            workspace = self
                .freeze_launch_admission(
                    principal,
                    &mut request,
                    resolve_project,
                    parent_workspace.as_deref(),
                    routing,
                )
                .await?;
            owner_rules = self.prepare_launch_owner_rules(&mut request)?;
        } else if request.verb == "git.integrate" {
            self.prepare_git_integrate(&mut request, principal).await?;
        } else if request.verb == "attach" {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Live Agent attachment has retired. Use swarm discover for inventory or swarm task adopt for controlled work",
            ));
        } else if matches!(
            request.verb.as_str(),
            "send" | "steer" | "inject" | "interrupt" | "approve" | "deny" | "answer"
        ) {
            validate_plugin_command_args(&request)?;
        }
        // Required sources are read and delivered before the secret check, so
        // their redacted text is checked like any other input text.
        if matches!(request.verb.as_str(), "launch" | "send") {
            if let Some(snapshot) = queued_source_snapshot {
                request.args[sources::RETAINED_SOURCE_SNAPSHOT] = snapshot;
            }
            let delivered = self
                .deliver_sources(&mut request, owner_rules.as_ref())
                .await?;
            if request.verb == "launch" && !delivered.is_empty() {
                request.args["instruction_sources"] = json!(delivered);
            }
        }
        self.reject_secret_command_args(&request)?;
        let policy = self.secret_policy_snapshot();
        if [&request.request_id, &request.expected_turn_id]
            .into_iter()
            .flatten()
            .any(|value| policy.contains_native_secret(value))
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "durable command binding contains a known credential",
            ));
        }
        if matches!(request.verb.as_str(), "launch" | "resume" | "send")
            && let Some(text) = request.args.get("text").and_then(Value::as_str)
        {
            eliot_core::validate_persisted_command_text_len(text.len())?;
        }

        let disk_available = if request.verb == "launch" {
            Some(self.launch_disk_available(&request).await?)
        } else {
            None
        };
        Ok(PreparedSubmission {
            request,
            workspace,
            owner_rules,
            disk_available,
        })
    }

    pub(super) fn reject_secret_command_args(&self, request: &SubmitCommand) -> Result<()> {
        if contains_known_secret_including_keys(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "durable command text contains a known credential",
            ));
        }
        Ok(())
    }

    pub(super) async fn resolve_launch_project(
        &self,
        principal: &Principal,
        workspace: &std::path::Path,
    ) -> Result<Option<eliot_core::api::ProjectRegistrationView>> {
        if matches!(principal, Principal::Owner) {
            let response = super::project_discovery::discover_project(self, workspace).await?;
            return Ok(response.project);
        }
        super::project_discovery::resolve_registered_project(self, workspace).await
    }

    pub(super) async fn freeze_launch_admission(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        resolve_project: bool,
        parent_workspace: Option<&str>,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<Option<WorkspacePreparationInput>> {
        self.freeze_launch_profile(principal, request, routing)
            .await?;
        let launch = LaunchCommandArgs::read(&request.args)?;
        let workspace = required_text(&request.args, "workspace")?.to_owned();
        let registration = if resolve_project {
            let project = self
                .resolve_launch_project(principal, std::path::Path::new(&workspace))
                .await?;
            if let Some(project) = &project {
                request.args["registered_project"] = json!(project.id);
            }
            project
        } else if let Some(id) = launch
            .registered_project
            .as_deref()
            .filter(|id| !id.is_empty())
        {
            Some(
                self.inner
                    .store
                    .read(|s| s.get_project_registration("owner", id))?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotFound, "registered project is unavailable")
                    })?,
            )
        } else {
            None
        };
        self.freeze_project_command_guards(request, registration.as_ref())?;
        if routing.switch_source.is_some() && routing.switch_reuse_source_checkout {
            return Ok(None);
        }
        let requested = launch
            .worktree
            .as_deref()
            .filter(|branch| !branch.is_empty());
        let child_worktree = routing.switch_source.is_none() && launch.parent.is_some();
        let explicit = child_worktree
            || launch.worktree.is_some()
            || request.args.get("auto_worktree").is_some();
        // Subdirectory launches stay shared, even for an automatic worktree project.
        let automatic = !explicit
            && matches!(principal, Principal::Owner)
            && launch.parent.is_none()
            && launch.chat != Some(true)
            && registration
                .as_ref()
                .is_some_and(|project| !project.shared_workspace)
            && crate::workspace_git::WorkspaceGit::new()?
                .repository_identity(&workspace)
                .await
                .is_ok_and(|(root, _)| root == workspace);
        if !explicit && !automatic {
            let shares_parent =
                parent_workspace.is_some() && parent_workspace == launch.workspace.as_deref();
            if !shares_parent
                && request
                    .args
                    .get("profile_snapshot")
                    .and_then(|profile| profile.get("setup"))
                    .and_then(Value::as_array)
                    .is_some_and(|setup| !setup.is_empty())
            {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "profile setup requires --worktree",
                ));
            }
            return Ok(None);
        }
        let (project_slug, task_slug) = generated_naming(&self.inner.data_root, request).await?;
        let snapshot = &request.args["profile_snapshot"];
        let mut registered_checkout = registration.map(|project| project.checkout);
        let requested_workspace = workspace.as_str();
        let base_workspace = if child_worktree {
            parent_workspace.ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "launch parent has no retained checkout",
                )
            })?
        } else {
            requested_workspace
        };
        if child_worktree && registered_checkout.is_none() {
            registered_checkout = Some(
                self.inner
                    .store
                    .read(|snapshot| snapshot.get_workspace_by_path(base_workspace))?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::NotAllowed,
                            "a new child requires a registered or managed parent Git checkout",
                        )
                    })?
                    .repo_path,
            );
        }
        let freeze_repo = registered_checkout
            .as_deref()
            .filter(|checkout| !checkout.trim().is_empty())
            .unwrap_or(base_workspace);
        let base_repo = (freeze_repo != base_workspace).then_some(base_workspace);
        let input = self
            .inner
            .workspaces
            .freeze_launch(
                request.args["registered_project"]
                    .as_str()
                    .or(launch.project.as_deref())
                    .unwrap_or_default(),
                freeze_repo,
                requested,
                launch.base.as_deref(),
                base_repo,
                child_worktree,
                &project_slug,
                &task_slug,
                snapshot,
            )
            .await?;
        if child_worktree
            && eliot_core::workspace_path_key(requested_workspace)
                != eliot_core::workspace_path_key(base_workspace)
        {
            let (_, common_dir) = crate::workspace_git::WorkspaceGit::new()?
                .repository_identity(requested_workspace)
                .await?;
            if eliot_core::workspace_path_key(&common_dir)
                != eliot_core::workspace_path_key(&input.repo_common_dir)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "child workspace is outside the parent's repository",
                ));
            }
        }
        request.args["workspace_preparation"] = json!(input);
        Ok(Some(input))
    }

    /// Freeze the native catalogue default only when the adapter requires it.
    pub(super) async fn resolve_launch_default(
        &self,
        harness: &str,
        cache_label: &str,
        snapshot: &mut Value,
        deadline: std::time::Instant,
    ) -> Result<()> {
        if HarnessCapabilities::of(harness).launch_default_policy
            == eliot_core::api::harness::LaunchDefaultPolicy::None
        {
            return Ok(());
        }
        if !snapshot["route_binding"].is_object()
            && ["model", "daemon_model"]
                .iter()
                .all(|key| snapshot[*key].as_str().is_none_or(|s| s.trim().is_empty()))
            && let Ok(response) = self
                .launch_catalogue(harness, snapshot.clone(), cache_label, deadline)
                .await
            && let Some(model) = catalog::launch_model_default(harness, &response)?
        {
            snapshot["daemon_model"] = Value::String(model);
        }
        Ok(())
    }

    pub(super) fn freeze_project_command_guards(
        &self,
        request: &mut SubmitCommand,
        project: Option<&ProjectRegistrationView>,
    ) -> Result<()> {
        use crate::command_guard::SNAPSHOT_FIELD;
        if request.args["profile_snapshot"]
            .get(SNAPSHOT_FIELD)
            .is_some()
        {
            return Ok(());
        }
        let guards = if let Some(project) = project {
            project.command_guards.clone()
        } else if let Some(parent) = request.args["parent"].as_str() {
            self.inner
                .store
                .read(|s| s.get_agent(parent))?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "launch parent was not found"))?
                .profile_snapshot[SNAPSHOT_FIELD]
                .clone()
        } else {
            return Ok(());
        };
        if guards.as_array().is_some_and(|guards| !guards.is_empty()) {
            request.args["profile_snapshot"][SNAPSHOT_FIELD] = guards;
        }
        Ok(())
    }

    pub(super) async fn freeze_launch_profile(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<()> {
        let launch = LaunchCommandArgs::read(&request.args)?;
        // Ad-hoc Owner launch: freeze a profile-equivalent snapshot from built-in
        // per-harness defaults plus flags. Agents follow the profile rules.
        if let Some(harness) = &launch.harness {
            require_owner(principal)?;
            let harness = crate::adhoc::validate_adhoc_harness(harness)?;
            let profile_name = crate::adhoc::adhoc_profile_name(&harness);
            let launch = switch::carry_launch_selection(
                &mut request.args,
                routing,
                &harness,
                &profile_name,
            )?;
            let explicit_model = launch.model.is_some();
            let explicit_effort = launch.effort.is_some();
            let candidate = crate::adhoc::resolve_profile_command(
                &profile_name,
                &harness,
                launch.cmd.as_deref(),
            )
            .await?;
            let deadline = std::time::Instant::now() + crate::adhoc::discovery_budget();
            let discovery_harness = harness.clone();
            let mut snapshot = crate::adhoc::blocking_discovery(deadline, move || {
                crate::adhoc::adhoc_snapshot(
                    &discovery_harness,
                    launch.model.as_deref(),
                    launch.effort.as_deref(),
                    Some(candidate.cmd),
                    crate::adhoc::AdhocAuth::Resolve(launch.auth.as_deref()),
                    launch.access.as_deref(),
                )
            })
            .await??;
            if explicit_model {
                snapshot["model_source"] = json!("launch");
            } else if snapshot.get("model").is_some() {
                snapshot["model_source"] = json!("default");
            }
            if explicit_effort {
                snapshot["effort_source"] = json!("launch");
            }
            let mut snapshot = self.capture_launch_inputs(snapshot)?;
            request.args["profile"] = Value::String(profile_name);
            // The catalogue caches ad-hoc reads under `adhoc`, never
            // `adhoc-<harness>`: the freeze shares that key.
            self.resolve_launch_default(&harness, "adhoc", &mut snapshot, deadline)
                .await?;
            install_frozen_profile(request, &harness, snapshot)?;
            return Ok(());
        }

        if request.args.get("profile").is_none() {
            let (
                routing::AvailableRoute {
                    name,
                    harness,
                    mut snapshot,
                },
                decision,
            ) = self
                .route_launch_profile(
                    principal,
                    request,
                    routing,
                    &crate::config::load_routing_config(&self.inner.data_root)?,
                )
                .await?;
            request.args["profile_choice"] = json!(decision);
            request.args["profile"] = Value::String(name.clone());
            let deadline = std::time::Instant::now() + crate::adhoc::discovery_budget();
            self.resolve_launch_default(&harness, &name, &mut snapshot, deadline)
                .await?;
            if routing.switch_source.is_some() {
                let launch =
                    switch::carry_launch_selection(&mut request.args, routing, &harness, &name)?;
                self.resolve_launch_selection(&harness, &name, &mut snapshot, &launch, deadline)
                    .await?;
            }
            install_frozen_profile(request, &harness, snapshot)?;
            return Ok(());
        }

        // A child keeps its parent's frozen credentials even if the named
        // profile changed since the parent started.
        let name = required_text(&request.args, "profile")?.to_owned();
        let parent = match principal {
            Principal::Agent { id, .. } => {
                Some(self.inner.store.read(|s| s.get_agent(id))?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "launch parent was not found")
                })?)
            }
            _ => None,
        };
        let reused = parent.as_ref().is_some_and(|parent| parent.profile == name);
        let mut snapshot = if let Some(parent) = &parent {
            if reused {
                let mut saved = parent.profile_snapshot.clone();
                if launch.has_selection() {
                    LaunchCommandArgs::restore_saved_selectors(&mut saved);
                }
                saved
            } else {
                if !parent.profile_snapshot["child_profiles"]
                    .as_array()
                    .is_some_and(|profiles| profiles.iter().any(|p| p == &name))
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "launch profile is not in the parent's child_profiles",
                    ));
                }
                let mut saved = self.resolved_launch_snapshot(&name)?;
                hierarchy::inherit_child_launch_bindings(&mut saved, parent);
                saved
            }
        } else {
            self.resolved_launch_snapshot(&name)?
        };
        let harness = required_text(&snapshot, "harness")?.to_owned();
        let inherited = parent.as_ref().filter(|parent| parent.harness == harness);
        let source = inherited
            .map(|parent| &parent.profile_snapshot)
            .or(routing.provider_source);
        if let Some(source) = source
            && !reused
        {
            crate::adhoc::inherit_profile_command(&mut snapshot, source, &harness)?;
            if parent.is_none()
                && !eliot_core::provider_failover_authority_matches(source, &snapshot)?
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "profile authority differs from the source generation",
                ));
            }
        }
        let launch = if routing.switch_source.is_some() {
            switch::carry_launch_selection(&mut request.args, routing, &harness, &name)?
        } else {
            launch
        };
        if matches!(principal, Principal::Agent { .. }) {
            launch.check_delegated_selectors(&snapshot)?;
        }
        if source.is_some() {
            let cmd = crate::adhoc::explicit_profile_command(&snapshot, &harness);
            if crate::adhoc::has_ranked_install_candidates(&harness) && cmd.is_none() {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "inherited Claude snapshot has no frozen executable path",
                ));
            }
            if let Some(cmd) = cmd
                && !crate::adhoc::profile_command_exists(cmd)
            {
                return Err(crate::adhoc::missing_profile_command_refusal(
                    &name, &harness, cmd,
                ));
            }
        } else if let Some(candidate) = routing.harness_check_candidate {
            let version = candidate.version.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Unavailable, "installed version is unavailable")
            })?;
            if harness_check::check_model_rank(&snapshot).is_none() {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "the check profile has no cheap model",
                ));
            }
            harness_check::configure_check_snapshot(&mut snapshot, &harness, version);
            crate::adhoc::write_profile_command_snapshot(&mut snapshot, candidate.clone())?;
        } else {
            self.freeze_launch_executable(
                &name,
                &harness,
                &mut snapshot,
                std::time::Instant::now() + crate::adhoc::discovery_budget(),
            )
            .await?;
        }
        // Reused parent snapshots already carry their frozen default; only
        // freshly resolved child snapshots need a freeze. The label matches
        // the catalogue's named-profile key.
        let deadline = std::time::Instant::now() + crate::adhoc::discovery_budget();
        if !reused {
            self.resolve_launch_default(&harness, &name, &mut snapshot, deadline)
                .await?;
        }
        self.resolve_launch_selection(&harness, &name, &mut snapshot, &launch, deadline)
            .await?;
        if routing.automatic(principal)
            && let Some(error) = self.quota_reserve_wait(&name, &snapshot, deadline).await
        {
            return Err(error);
        }
        install_frozen_profile(request, &harness, snapshot)?;
        {
            let store = self.inner.store.readers().snapshot()?;
            hierarchy::check_agent_launch_authority(&store, principal, request)?;
        }
        self.check_automatic_harness_admission(principal, routing, &harness)
            .await?;
        Ok(())
    }
}

async fn generated_naming(
    data_root: &std::path::Path,
    request: &SubmitCommand,
) -> Result<(String, String)> {
    if let Some(hint) = request.args.get("auto_worktree") {
        let project = hint
            .get("project")
            .and_then(Value::as_str)
            .filter(|project| !project.trim().is_empty())
            .ok_or_else(|| Error::new(ErrorCode::Internal, "auto worktree hint has no project"))?;
        let task = hint
            .get("task")
            .and_then(Value::as_str)
            .unwrap_or("manager");
        // A hint already carries the resolved logical name (manager
        // launches resolve it before hinting). An opaque auto-discovered id
        // that reaches here anyway falls back to the checkout folder.
        if is_auto_project_id(project)
            && let Some(folder) = request
                .args
                .get("workspace")
                .and_then(Value::as_str)
                .and_then(workspace_folder_name)
        {
            return Ok((folder, task.to_owned()));
        }
        return Ok((project.to_owned(), task.to_owned()));
    }
    let workspace = request
        .args
        .get("workspace")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let registered = request
        .args
        .get("registered_project")
        .and_then(Value::as_str);
    let project = project_logical_name(data_root, registered, workspace).await?;
    let task = request
        .args
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Ok((project, task))
}

pub(super) fn normalize_launch(request: &mut SubmitCommand, principal: &Principal) -> Result<()> {
    reject_launch_derived_keys(&request.args)?;
    goals::launch::validate_launch_inputs(&request.args, matches!(principal, Principal::Owner))?;
    let launch = LaunchCommandArgs::read(&request.args)?;
    check_named_launch_selectors(&request.args, &launch, principal)?;
    let args = &mut request.args;
    if args.get("role").is_some() {
        crate::config::validate_routing_role(required_text(args, "role")?)?;
        if args.get("profile").is_some() || args.get("harness").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch role requires an omitted profile and harness",
            ));
        }
    }
    if args.get("worktree").is_some()
        && launch
            .worktree
            .as_deref()
            .is_none_or(|branch| !branch.is_empty() && branch.trim().is_empty())
    {
        return Err(Error::invalid_field(
            "args.worktree",
            "a branch name or an empty string",
        ));
    }
    if args.get("base").is_some() {
        required_text(args, "base")?;
        if launch.worktree.is_none() {
            return Err(Error::new(ErrorCode::Invalid, "base requires worktree"));
        }
    }
    if args.get("harness").is_some() {
        if args.get("parent").is_some() || args.get("profile").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "ad-hoc launch takes neither profile nor parent",
            ));
        }
        required_text(args, "harness")?;
        for key in ["model", "effort", "auth", "access", "cmd"] {
            if args.get(key).is_some() {
                required_text(args, key)?;
            }
        }
        if let Some(access) = launch.access.as_deref() {
            eliot_core::api::harness::AdhocAccess::parse(access)?;
        }
    } else {
        if args.get("auth").is_some() || args.get("access").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "auth and access require an ad-hoc harness",
            ));
        }
        if args.get("profile").is_some() {
            required_text(args, "profile")?;
        } else if let Some(field) = eliot_core::PROVIDER_LAUNCH_OVERRIDE_FIELDS
            .iter()
            .find(|field| args.get(**field).is_some())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("launch {field} requires an ad-hoc harness or saved role profile"),
            ));
        }
    }
    let workspace = std::fs::canonicalize(required_text(args, "workspace")?)
        .ok()
        .filter(|path| path.is_dir())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "launch workspace must be an existing directory",
            )
        })?;
    let workspace = workspace
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "workspace path is not valid UTF-8"))?;
    args["workspace"] = json!(workspace);
    args["project"] = json!(if launch.chat == Some(true) {
        ""
    } else {
        workspace
    });
    Ok(())
}

pub(super) fn check_named_launch_selectors(
    args: &Value,
    launch: &LaunchCommandArgs,
    principal: &Principal,
) -> Result<()> {
    if args.get("harness").is_some() && args.get("profile_model").is_none() {
        return Ok(());
    }
    if ["model", "profile_model", "effort"]
        .into_iter()
        .all(|field| args.get(field).is_none())
    {
        return Ok(());
    }
    if !(matches!(principal, Principal::Agent { .. })
        || matches!(principal, Principal::Owner) && args.get("parent").is_none())
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "model and effort selection requires a parentless Owner or an authorized Agent",
        ));
    }
    if args.get("harness").is_some()
        || args.get("role").is_some()
        || launch
            .profile
            .as_deref()
            .is_none_or(|profile| profile.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "named launch model and effort selection requires an explicit profile",
        ));
    }
    if args.get("model").is_some() && launch.profile_model.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "model and profile_model are mutually exclusive",
        ));
    }
    for (field, model) in [
        ("model", launch.model.as_deref()),
        ("profile_model", launch.profile_model.as_deref()),
    ] {
        if args.get(field).is_some() && !model.is_some_and(crate::config::valid_model_selector) {
            return Err(Error::invalid_field(
                format!("args.{field}"),
                "an exact model ID",
            ));
        }
    }
    if args.get("effort").is_some()
        && !launch.effort.as_deref().is_some_and(|effort| {
            !effort.is_empty() && effort == effort.trim() && !effort.chars().any(char::is_control)
        })
    {
        return Err(Error::invalid_field(
            "args.effort",
            "an exact reasoning effort",
        ));
    }
    if let Some(field) = eliot_core::PROVIDER_LAUNCH_OVERRIDE_FIELDS
        .iter()
        .copied()
        .filter(|field| !matches!(*field, "model" | "effort"))
        .chain(["local_provider"])
        .find(|field| args.get(*field).is_some())
    {
        return Err(Error::invalid_field(
            format!("args.{field}"),
            "omit route and native overrides on a saved profile model selection",
        ));
    }
    Ok(())
}

fn validate_plugin_command_args(request: &SubmitCommand) -> Result<()> {
    let args = request
        .args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "command args must be an object"))?;
    for reserved in ["expected_turn_id", "turn_id", "request_id", "context_items"] {
        if args.contains_key(reserved) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("command field {reserved} is captured by the daemon or Store"),
            ));
        }
    }
    Ok(())
}

pub(super) fn install_frozen_profile(
    request: &mut SubmitCommand,
    harness: &str,
    snapshot: Value,
) -> Result<()> {
    if snapshot["harness"] != harness {
        return Err(Error::new(
            ErrorCode::Invalid,
            "resolved profile harness does not match its snapshot",
        ));
    }
    let value = &snapshot["pass_env"];
    let names = value.as_array().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "profile pass_env must be an array of names",
        )
    })?;
    for name in names {
        let name = name
            .as_str()
            .filter(|name| valid_environment_name(name))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "profile pass_env entries must be environment variable names",
                )
            })?;
        if crate::config::reserved_eliot_environment_name(name) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "profile pass_env cannot include reserved ELIOT_* names",
            ));
        }
    }
    request.args["harness"] = json!(harness);
    request.args["profile_snapshot"] = snapshot;
    Ok(())
}

pub(super) fn take_task_launch_intake(args: &mut Value, principal: &Principal) -> bool {
    args.as_object_mut()
        .and_then(|args| args.remove("task_intake"))
        .is_some_and(|flag| flag == Value::Bool(true))
        && matches!(principal, Principal::Owner)
}

pub(super) fn task_launch_submit_result(receipt: eliot_core::api::TaskMutationResponse) -> Value {
    json!(CommandSubmitResponse {
        command_id: receipt.id.clone(),
        agent: None,
        generation: None,
        state: CommandState::Applied,
        outcome: Some(json!({ "task": receipt })),
        linked_command: None,
    })
}

fn submit_result(command: &Command, linked: Option<&Command>) -> CommandSubmitResponse {
    CommandSubmitResponse {
        command_id: command.id.clone(),
        agent: command.target.clone(),
        generation: command.generation,
        state: command.state,
        outcome: command.outcome.clone(),
        linked_command: linked.map(|command| command.id.clone()),
    }
}

//! Command submission, preparation and retained admission readback.

use super::*;

fn git_integrate_timeout_ms(timeout: Option<&str>) -> Result<i64> {
    let value = match timeout {
        Some(timeout) => crate::common::parse_positive_duration_ms(timeout)?,
        None => eliot_core::api::DEFAULT_GIT_INTEGRATE_TIMEOUT_MS,
    };
    if !(1_000..=eliot_core::api::DEFAULT_GIT_INTEGRATE_TIMEOUT_MS).contains(&value) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "git.integrate timeout must be between 1000 and 600000 ms",
        ));
    }
    Ok(value)
}

pub(crate) struct PreparedSubmission {
    pub(crate) request: SubmitCommand,
    pub(crate) workspace: Option<WorkspacePreparationInput>,
    pub(super) owner_rules: Option<eliot_store::OwnerRulesSnapshot>,
}

pub(super) enum SubmissionScope {
    Verify,
    Verified,
    DirectRpc,
}

#[derive(Clone, Copy)]
enum GitSubmission {
    Fetch,
    Integrate,
}

impl Router {
    pub(super) async fn rpc_command_submit(
        &self,
        params: RpcParams<'_, CommandSubmitRequest>,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<RpcReply<CommandSubmitResponse>> {
        let request = params.decode();
        let result = match request {
            Ok(request) => self.submit_decoded(request, principal, context, None).await,
            Err(error) => Err(error),
        };
        // Mark a preflight refusal only when this exact ID was never admitted.
        let result = match result {
            Err(error) => Err(self
                .mark_admission_preflight(params.as_value(), error)
                .await),
            ok => ok,
        };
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

    /// Mark a refused submission as an admission preflight refusal only when
    /// the Store proves no command exists under the caller's exact ID.
    async fn mark_admission_preflight(&self, params: &Value, error: Error) -> Error {
        let Some(id) = params
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| ulid::Ulid::from_string(id).is_ok())
        else {
            return error;
        };
        let admitted = !matches!(self.inner.store.lock().await.get_command(id), Ok(None));
        if admitted {
            error
        } else {
            eliot_core::AdmissionRefusal::at_preflight(error)
        }
    }

    pub(super) async fn submit_bound(
        &self,
        params: &Value,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        let request = eliot_core::api::discovery::decode_params(params.clone())?;
        self.submit_decoded(request, principal, context, None).await
    }

    pub(super) async fn submit_decoded(
        &self,
        mut request: CommandSubmitRequest,
        principal: &Principal,
        context: SubmissionContext<'_>,
        notice: Option<eliot_store::NoticeClaim>,
    ) -> Result<Value> {
        if let Some(scope) = request.task_configure_scope()? {
            require_owner(principal)?;
            self.reject_secret_command_args(&request)?;
            let effort = {
                let store = self.inner.store.lock().await;
                if let Some(value) = store.task_configure_replay(&request)? {
                    return Ok(json!(value));
                }
                self.check_command_admission_mode("configure")?;
                store.task_configure_effort(&scope, &request)?
            };
            self.inner
                .plugin_host
                .check_task_effort(&scope, &effort)
                .await?;
            let change = {
                let mut store = self.inner.store.lock().await;
                check_binding(&store)?;
                self.check_command_admission_mode("configure")?;
                let change = store.apply_task_config(&scope, &request, &effort, now_ms())?;
                self.publish_locked(&change.events);
                change
            };
            return Ok(json!(change.value));
        }
        let git_submission = match request.verb.as_str() {
            "git.fetch" => Some(GitSubmission::Fetch),
            "git.integrate" => Some(GitSubmission::Integrate),
            _ => None,
        };
        if let Some(kind) = git_submission {
            return self
                .submit_git_command(kind, request, principal, context)
                .await;
        }
        let remote = context.remote;
        // The internal attention verb is admitted only through
        // `submit_attention_event`; the public path never carries it.
        if request.verb == "attention.emit" {
            return Err(Error::new(
                ErrorCode::Invalid,
                "attention.emit is reserved for the internal attention producer",
            ));
        }

        if let Some(flag) = request.args.get("owner_override") {
            require_owner(principal)?;
            if flag != &Value::Bool(true) || request.verb != "launch" {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "owner_override is an explicit Owner launch flag",
                ));
            }
        }
        authorize_command(principal, &mut request)?;
        self.authorize_submission_scope(&mut request, principal)
            .await?;
        let task_intake =
            request.verb == "launch" && take_task_launch_intake(&mut request.args, principal);
        let replay_request = request.clone();
        match self
            .replay_command_submission(&mut request, principal, remote)
            .await
        {
            Ok(Some(result)) => return Ok(result),
            Ok(None) => {}
            Err(error) if task_intake && error.code == ErrorCode::IdConflict => {
                let receipt = self
                    .inner
                    .store
                    .lock()
                    .await
                    .launch_task_receipt(&replay_request)?;
                return receipt.map(task_launch_submit_result).ok_or(error);
            }
            Err(error) => return Err(error),
        }
        if request.verb == "launch"
            && let Some(receipt) = self
                .admit_managed_goal_launch(&replay_request, principal, task_intake)
                .await?
        {
            return Ok(task_launch_submit_result(receipt));
        }
        let (submission, workspace) = match async {
            if is_user_event_verb(&request.verb) {
                request.validate_no_agent_bindings(
                    "notify/emit must be targetless and have no Agent or request bindings",
                )?;
                let submission = CommandSubmission::user_event(request)?;
                self.check_command_admission_mode(&submission.request().verb)?;
                self.reject_secret_command_args(submission.request())?;
                Ok((submission, None))
            } else if request.verb == "resume"
                && request
                    .args
                    .get(eliot_core::CONTINUE_FROM_STOP_ARG)
                    .is_some()
            {
                require_owner(principal)?;
                self.check_command_admission_mode("resume")?;
                self.reject_secret_command_args(&request)?;
                let agent = request.target.as_deref().ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "continuation Resume requires an Agent target",
                    )
                })?;
                let generation = request.expected_generation.ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "continuation Resume requires an exact generation",
                    )
                })?;
                let stop = eliot_core::ResumeContinuationArgs::read(&request.args)?;
                let turn = self.inner.store.lock().await.continuation_stop_turn(
                    agent,
                    generation,
                    stop.continue_from_stop,
                )?;
                let text = self
                    .continuation_brief(agent, generation, Some(&turn), &request.id)
                    .await?;
                Ok((CommandSubmission::resume_continuation(request, text)?, None))
            } else {
                let PreparedSubmission {
                    request,
                    workspace,
                    owner_rules,
                } = self
                    .prepare_submission_with_routing(
                        request,
                        principal,
                        false,
                        if context.direct_command_rpc {
                            SubmissionScope::DirectRpc
                        } else {
                            SubmissionScope::Verified
                        },
                        routing::LaunchRouting::default(),
                    )
                    .await?;
                Ok((
                    CommandSubmission::from(request).with_launch_owner_rules(owner_rules),
                    workspace,
                ))
            }
        }
        .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                let mut retry = replay_request.clone();
                if let Some(result) = self
                    .replay_command_submission(&mut retry, principal, remote)
                    .await?
                {
                    return Ok(result);
                }
                return Err(error);
            }
        };
        let submission = match notice {
            Some(claim) => submission.with_notice(claim),
            None => submission,
        };
        let direct_launch = submission.request().verb == "launch"
            && submission.request().args["owner_override"] != true;
        let submitted = if direct_launch {
            self.arbitrate_direct_launch(principal, submission, workspace, context)
                .await
        } else {
            self.admit_grouped_submission(principal, submission, workspace, context)
                .await
        };
        let admission = match submitted {
            Ok(admission) => admission,
            Err(error) => {
                let mut retry = replay_request;
                let replay = self
                    .replay_command_submission(&mut retry, principal, remote)
                    .await;
                return settle_admission_reply(error, replay);
            }
        };
        // Grouped admission already published, noted, scheduled and
        // signalled; the repeats below are idempotent, like the direct
        // launch path that never scheduled here.
        self.inner.bus.note_unknown_command(&admission.command);
        self.signal_progress();
        crate::logging::record_debug(
            &self.secret_policy_snapshot(),
            "command.admitted",
            &[
                ("command_id", &admission.command.id),
                ("verb", &admission.command.verb),
            ],
            &[],
        );
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "command admission result could not be encoded",
            )
        })
    }

    // Caller holds the writer used by shutdown to change mode. Retained reads
    // precede both the shutdown gate and Store's writer-health check, including
    // when an identical admission won during asynchronous preparation.
    pub(super) fn admit_prepared_submission(
        &self,
        store: &mut eliot_store::Store,
        principal: &str,
        prepared: PreparedSubmission,
        context: SubmissionContext<'_>,
    ) -> Result<Admission> {
        let PreparedSubmission {
            request,
            workspace,
            owner_rules,
        } = prepared;
        self.admit_submission(
            store,
            principal,
            CommandSubmission::from(request).with_launch_owner_rules(owner_rules),
            workspace,
            context,
        )
    }

    pub(super) async fn admit_prepared_owner_submission(
        &self,
        prepared: PreparedSubmission,
    ) -> Result<Admission> {
        let admission = {
            let mut store = self.inner.store.lock().await;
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

    pub(super) fn admit_submission(
        &self,
        store: &mut eliot_store::Store,
        principal: &str,
        submission: CommandSubmission,
        workspace: Option<WorkspacePreparationInput>,
        context: SubmissionContext<'_>,
    ) -> Result<Admission> {
        let request = submission.request();
        let preflight = self.preflight_command_submission(store, principal, request, context)?;
        if let Some(admission) = preflight.retained {
            return Ok(admission);
        }
        crate::rpc_latency::measure_admission(|| {
            store.submit_with_context(
                principal,
                submission,
                workspace,
                SubmissionContext {
                    restart_send: preflight.restart_send.as_deref(),
                    ..context
                },
                now_ms(),
            )
        })
    }

    pub(super) fn preflight_command_submission(
        &self,
        store: &eliot_store::Store,
        principal: &str,
        request: &SubmitCommand,
        context: SubmissionContext<'_>,
    ) -> Result<CommandSubmissionPreflight> {
        let binding = crate::rpc_latency::command_submissions::current_binding();
        preflight_command_submission(
            store,
            principal,
            request,
            context,
            &self.inner.mode,
            &self.inner.restart_lease,
            binding.as_ref(),
        )
    }

    /// Admit one prepared submission, grouping it with already-ready
    /// submissions under a single COMMIT when the writer is contended. The
    /// fast path commits alone exactly like the previous single admission;
    /// queued items share one group COMMIT and each caller is acknowledged
    /// only with its own outcome, after that COMMIT.
    async fn admit_grouped_submission(
        &self,
        principal: &Principal,
        submission: CommandSubmission,
        workspace: Option<WorkspacePreparationInput>,
        context: SubmissionContext<'_>,
    ) -> Result<Admission> {
        use eliot_store::MAX_COMMAND_SUBMIT_QUEUE;

        let queue = &self.inner.command_submits;
        let immediate = {
            let pending = queue.pending.lock_recover();
            // Reserve the writer before unlocking the queue. A ready
            // submission already in the FIFO always precedes this one.
            if pending.is_empty() {
                self.inner.store.try_lock().ok()
            } else {
                None
            }
        };
        if let Some(mut store) = immediate {
            let principal = principal_name(principal);
            let admission =
                self.admit_submission(&mut store, &principal, submission, workspace, context)?;
            if !admission.events.is_empty() {
                self.publish_locked(&admission.events);
            }
            drop(store);
            self.note_and_schedule_admission(&admission);
            self.signal_progress();
            return Ok(admission);
        }
        let queued_at = std::time::Instant::now();
        // The elected leader may belong to a different RPC.
        let owner_decision = crate::rpc_latency::command_submissions::current_binding();
        let (reply, mut received) = oneshot::channel();
        {
            let mut pending = queue.pending.lock_recover();
            pending.retain(|write| !write.reply.is_closed());
            if pending.len() >= MAX_COMMAND_SUBMIT_QUEUE {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "command admission queue is full; nothing admitted",
                ));
            }
            pending.push_back(PendingCommandSubmission {
                item: eliot_store::CommandSubmitGroupItem {
                    principal: principal_name(principal),
                    submission,
                    workspace,
                    remote: context.remote.cloned(),
                    owner_process: context.owner_process.cloned(),
                    owner_automation: context.owner_automation,
                    direct_command_rpc: context.direct_command_rpc,
                    restart_send: None,
                },
                owner_decision,
                queued_at: crate::rpc_latency::observes_admission().then_some(queued_at),
                reply,
            });
        }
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
        self.inner.bus.note_unknown_command(&admission.command);
        if admission.is_new && command_needs_worker(&admission.command) {
            self.schedule_admission(admission);
        }
    }

    async fn flush_command_submissions(&self) {
        let deliveries = self
            .inner
            .store
            .flush_command_submissions(
                Arc::clone(&self.inner.command_submits.pending),
                CommandBatchContext {
                    mode: Arc::clone(&self.inner.mode),
                    restart_lease: Arc::clone(&self.inner.restart_lease),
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
        check_command_admission_mode(&self.inner.mode, &self.inner.restart_lease, verb)
    }

    pub(super) fn lossless_quiescing(&self) -> bool {
        lossless_quiescing(&self.inner.mode, &self.inner.restart_lease)
    }

    async fn replay_command_submission(
        &self,
        request: &mut SubmitCommand,
        principal: &Principal,
        remote: Option<&eliot_core::RemoteCallContext>,
    ) -> Result<Option<Value>> {
        let has_daemon_owned_source = [
            sources::RETAINED_SOURCE_SNAPSHOT,
            eliot_store::SEND_SOURCE_BASE_BYTES_ARG,
        ]
        .iter()
        .any(|key| request.args.get(key).is_some());
        if is_user_event_verb(&request.verb)
            && !request.has_agent_bindings()
            && request.selector.is_none()
            && !has_daemon_owned_source
        {
            // Targetless event replay needs only committed rows. Admission
            // rechecks a miss under the writer before creating a command.
            let readers = Arc::clone(&self.inner.projection_readers);
            let request = request.clone();
            let principal = principal_name(principal);
            let remote = remote.cloned();
            let admission = tokio::task::spawn_blocking(move || {
                readers.read(|store| {
                    store.replay_command_submission(&principal, &request, remote.as_ref())
                })
            })
            .await
            .map_err(|_| {
                Error::new(ErrorCode::Internal, "command replay snapshot reader failed")
            })??;
            return admission
                .map(|admission| self.retained_command_result(admission))
                .transpose();
        }
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        if has_daemon_owned_source {
            return Err(Error::new(
                ErrorCode::Invalid,
                "source delivery metadata is daemon-owned",
            ));
        }
        // A same-ID retry of a launch or send with `sources` replays the text
        // its first admission delivered, when that text is this request's
        // prompt plus the delivered block.
        if matches!(request.verb.as_str(), "launch" | "send")
            && request.args.get("sources").is_some()
            && let Some(retained) = store.get_command(&request.id)?
            && let Some(stored) = eliot_store::input_before_owner_rules(&retained)
            && sources::is_delivery_of(
                stored,
                request
                    .args
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            )
        {
            request.args["text"] = json!(stored);
            if let Some(args) = request.args.as_object_mut() {
                args.remove("sources");
            }
        }
        match request.verb.as_str() {
            "launch" => {
                reject_launch_derived_keys(&request.args)?;
                if let Some(retained) = retained_launch_profile(&store, request)? {
                    if request.args.get("chat") == Some(&Value::Bool(true))
                        && request.args.get("workspace").is_none()
                    {
                        if let Some(workspace) = retained.workspace.clone() {
                            request.args["workspace"] = workspace;
                        }
                        request.args["project"] = json!("");
                    }
                    align_retained_workspace_alias(request, retained.workspace.as_ref());
                    install_retained_profile(request, retained)?;
                }
            }
            "attach" => {
                normalize_attach(request)?;
                install_retained_attach_profile(&store, request)?;
            }
            "detach" => Self::hydrate_detach_generation_from_store(&store, request)?,
            "resume" => normalize_resume(request)?,
            _ => {}
        }

        let admission =
            store.replay_command_submission(&principal_name(principal), request, remote)?;
        admission
            .map(|admission| self.retained_command_result(admission))
            .transpose()
    }

    fn retained_command_result(&self, admission: Admission) -> Result<Value> {
        let Admission {
            mut command,
            linked_command,
            ..
        } = admission;
        self.inner.bus.note_unknown_command(&command);
        self.signal_progress();
        self.adjust_command_for_read(&mut command);
        serde_json::to_value(submit_result(&command, linked_command.as_ref())).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "retained command result could not be encoded",
            )
        })
    }

    async fn submit_git_command(
        &self,
        kind: GitSubmission,
        mut request: CommandSubmitRequest,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<Value> {
        request.validate()?;
        let timeout_ms = match kind {
            GitSubmission::Fetch => {
                let definition = eliot_core::api::discovery::decode_params_at::<
                    GitFetchDefinitionArgs,
                >(request.args.clone(), "params.args")?;
                definition.validate()?;
                crate::git_actions::git_fetch_timeout_ms(definition.timeout.as_deref())?
            }
            GitSubmission::Integrate => {
                let definition = eliot_core::api::discovery::decode_params_at::<
                    eliot_core::api::GitIntegrateDefinitionArgs,
                >(request.args.clone(), "params.args")?;
                definition.validate()?;
                let timeout_ms = git_integrate_timeout_ms(definition.timeout.as_deref())?;
                authorize_command(principal, &mut request)?;
                self.authorize_submission_scope(&mut request, principal)
                    .await?;
                timeout_ms
            }
        };
        if let Some(response) = self
            .retained_git_submit(kind, principal, &request, timeout_ms)
            .await?
        {
            return Ok(response);
        }

        let prepared_request = request.clone();
        let prepared = match kind {
            GitSubmission::Fetch => {
                self.prepare_git_fetch_submission(prepared_request, principal, None)
                    .await
            }
            GitSubmission::Integrate => {
                self.prepare_git_integrate_submission(prepared_request, principal, None)
                    .await
            }
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Some(response) = self
                    .retained_git_submit(kind, principal, &request, timeout_ms)
                    .await?
                {
                    return Ok(response);
                }
                return Err(error);
            }
        };
        let saved_principal = principal_name(principal);
        let admission = {
            let mut store = self.inner.store.lock().await;
            self.admit_prepared_submission(&mut store, &saved_principal, prepared, context)
                .inspect(|admission| self.publish_locked(&admission.events))
        };
        let admission = match admission {
            Ok(admission) => admission,
            Err(error) => {
                let replay = self
                    .retained_git_submit(kind, principal, &request, timeout_ms)
                    .await;
                return settle_admission_reply(error, replay);
            }
        };
        self.inner.bus.note_unknown_command(&admission.command);
        if admission.is_new {
            self.schedule_command(admission.command.id.clone(), None);
        }
        self.signal_progress();
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                format!("{} admission result could not be encoded", request.verb),
            )
        })
    }

    async fn retained_git_submit(
        &self,
        kind: GitSubmission,
        principal: &Principal,
        request: &CommandSubmitRequest,
        timeout_ms: i64,
    ) -> Result<Option<Value>> {
        let admission = {
            let store = self.inner.store.lock().await;
            let principal = principal_name(principal);
            match kind {
                GitSubmission::Fetch => {
                    store.replay_git_fetch_submission(&principal, request, timeout_ms)
                }
                GitSubmission::Integrate => {
                    store.replay_git_integrate_submission(&principal, request, timeout_ms)
                }
            }
        }?;
        let Some(admission) = admission else {
            return Ok(None);
        };
        self.inner.bus.note_command_events(&admission.events);
        self.inner.bus.note_unknown_command(&admission.command);
        self.signal_progress();
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map(Some)
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                format!("retained {} result could not be encoded", request.verb),
            )
        })
    }

    async fn prepare_git_integrate_submission(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        expected_registration: Option<&ProjectRegistrationView>,
    ) -> Result<PreparedSubmission> {
        if request.verb != "git.integrate"
            || request.selector.is_some()
            || request.has_agent_bindings()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "git.integrate must be targetless and have no Agent command bindings",
            ));
        }
        authorize_command(principal, &mut request)?;
        if contains_known_secret(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "git.integrate request contains a known credential",
            ));
        }
        let definition = eliot_core::api::discovery::decode_params_at::<
            eliot_core::api::GitIntegrateDefinitionArgs,
        >(request.args.clone(), "params.args")?;
        definition.validate()?;
        let timeout_ms = git_integrate_timeout_ms(definition.timeout.as_deref())?;
        let caller = match principal {
            Principal::Owner => None,
            Principal::Agent { id, generation } => {
                let (agent, registration) = {
                    let store = self.inner.store.lock().await;
                    let agent = store.get_agent(id)?.ok_or_else(|| {
                        Error::new(ErrorCode::StaleGeneration, "manager Agent is absent")
                    })?;
                    let registration = store
                        .get_project_registration("owner", &definition.repository)?
                        .ok_or_else(|| {
                            Error::new(
                                ErrorCode::NotAllowed,
                                "git.integrate repository is not registered",
                            )
                        })?;
                    (agent, registration)
                };
                if agent.generation != *generation
                    || agent.is_terminal()
                    || agent.observe_only
                    || !matches!(
                        agent.control,
                        eliot_core::AgentControl::Tree | eliot_core::AgentControl::Project
                    )
                    || expected_registration.is_some_and(|expected| expected != &registration)
                    || !registration
                        .actions
                        .iter()
                        .any(|action| action == "git.integrate")
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "git.integrate requires a current manager in its approved registered project",
                    ));
                }
                let retained_workspace = agent.workspace.as_deref().ok_or_else(|| {
                    Error::new(ErrorCode::NotAllowed, "manager has no retained workspace")
                })?;
                let (canonical, common_dir) = crate::workspace_git::WorkspaceGit::new()?
                    .repository_identity(retained_workspace)
                    .await?;
                if canonical != retained_workspace || common_dir != registration.repo_common_dir {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "manager workspace is outside the registered Git repository",
                    ));
                }
                if let Some(target) = &definition.fast_forward_to
                    && agent.branch.as_deref() != Some(target.as_str())
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "git.integrate fast-forward target must be the manager's own branch",
                    ));
                }
                Some(eliot_core::api::GitIntegrateCaller {
                    agent: id.clone(),
                    generation: *generation,
                    workspace: retained_workspace.to_owned(),
                    project_scope: agent.project_scope().to_owned(),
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
        self.check_command_admission_mode(&request.verb)?;
        let registration = match principal {
            Principal::Owner => self
                .inner
                .store
                .lock()
                .await
                .get_project_registration("owner", &definition.repository)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "Git integration repository is not registered",
                    )
                })?,
            Principal::Agent { .. } => self
                .inner
                .store
                .lock()
                .await
                .get_project_registration("owner", &definition.repository)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotAllowed,
                        "git.integrate repository was removed",
                    )
                })?,
            _ => unreachable!(),
        };
        if expected_registration.is_some_and(|expected| expected != &registration) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.integrate registration differs from its saved project principal",
            ));
        }
        registration.validate()?;
        crate::project_registration::verify_project_registration(
            &self.inner.data_root,
            &registration,
        )
        .await?;
        self.reconcile_git_integrations(Some(&registration.repo_common_dir))
            .await?;
        let frozen =
            crate::git_integration::freeze(&registration, &definition, caller, timeout_ms).await?;
        request.args = serde_json::to_value(frozen).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "frozen git.integrate intent cannot be encoded",
            )
        })?;
        self.prepare_submission_after_authorization(request, principal, true, false)
            .await
    }

    /// Submit one internal attention event command (verb `attention.emit`).
    /// Only the attention producer calls this; the public `submit` path
    /// rejects the verb so a public emit can never acquire the bound commit.
    pub(crate) async fn submit_attention_event(&self, params: &Value) -> Result<Value> {
        let mut request: CommandSubmitRequest =
            eliot_core::api::discovery::decode_params(params.clone())?;
        if request.verb != "attention.emit" {
            return Err(Error::new(
                ErrorCode::Invalid,
                "attention submission requires the attention.emit verb",
            ));
        }
        authorize_command(&Principal::Owner, &mut request)?;
        self.authorize_submission_scope(&mut request, &Principal::Owner)
            .await?;
        let prepared = self
            .prepare_submission_after_authorization(request, &Principal::Owner, false, true)
            .await?;
        let submitted = {
            let mut store = self.inner.store.lock().await;
            let submitted = self.admit_prepared_submission(
                &mut store,
                &principal_name(&Principal::Owner),
                prepared,
                SubmissionContext::default(),
            );
            match submitted {
                Ok(admission) => {
                    if !admission.events.is_empty() {
                        self.publish_locked(&admission.events);
                    }
                    Ok(admission)
                }
                Err(error) => Err(error),
            }
        };
        let admission = submitted?;
        self.note_and_schedule_admission(&admission);
        self.signal_progress();
        serde_json::to_value(submit_result(
            &admission.command,
            admission.linked_command.as_ref(),
        ))
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "command admission result could not be encoded",
            )
        })
    }

    async fn prepare_git_fetch_submission(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        expected_registration: Option<&ProjectRegistrationView>,
    ) -> Result<PreparedSubmission> {
        if request.verb != "git.fetch" || request.has_agent_bindings() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "git.fetch must be targetless and have no Agent or request bindings",
            ));
        }
        authorize_command(principal, &mut request)?;
        if contains_known_secret(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "git.fetch request contains a known credential",
            ));
        }
        let definition = eliot_core::api::discovery::decode_params_at::<GitFetchDefinitionArgs>(
            request.args.clone(),
            "params.args",
        )?;
        definition.validate()?;
        let timeout_ms = crate::git_actions::git_fetch_timeout_ms(definition.timeout.as_deref())?;
        let _binding_args = definition.binding_args(timeout_ms)?;
        self.check_command_admission_mode(&request.verb)?;

        let registration = match principal {
            Principal::Owner => self
                .inner
                .store
                .lock()
                .await
                .get_project_registration("owner", &definition.repository)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "Git fetch repository is not registered",
                    )
                })?,
            _ => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "git.fetch requires the Owner principal",
                ));
            }
        };
        if expected_registration.is_some_and(|expected| expected != &registration) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.fetch registration changed before preparation",
            ));
        }
        let frozen =
            crate::git_actions::prepare_fetch(&self.inner.data_root, &registration, &definition)
                .await?;
        request.args = serde_json::to_value(frozen).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "frozen git.fetch intent could not be encoded",
            )
        })?;
        self.prepare_submission_after_authorization(request, principal, true, false)
            .await
    }

    pub(super) async fn prepare_submission(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
    ) -> Result<PreparedSubmission> {
        authorize_command(principal, &mut request)?;
        self.prepare_submission_after_authorization(request, principal, false, false)
            .await
    }

    pub(super) async fn authorize_submission_scope(
        &self,
        request: &mut SubmitCommand,
        principal: &Principal,
    ) -> Result<()> {
        if is_attachment_verb(request.verb.as_str()) {
            require_owner(principal)?;
        }
        if request.verb == "worktree.remove" {
            require_owner(principal)?;
        }
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        hierarchy::authorize_agent_submit_scope(&store, principal, request)
    }

    async fn prepare_submission_after_authorization(
        &self,
        request: SubmitCommand,
        principal: &Principal,
        project_authority_preverified: bool,
        submission_scope_preverified: bool,
    ) -> Result<PreparedSubmission> {
        self.prepare_submission_with_routing(
            request,
            principal,
            project_authority_preverified,
            if submission_scope_preverified {
                SubmissionScope::Verified
            } else {
                SubmissionScope::Verify
            },
            routing::LaunchRouting::default(),
        )
        .await
    }

    pub(super) async fn prepare_submission_with_routing(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        project_authority_preverified: bool,
        submission_scope: SubmissionScope,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<PreparedSubmission> {
        let queued_source_snapshot = request
            .args
            .as_object_mut()
            .and_then(|args| args.remove(sources::RETAINED_SOURCE_SNAPSHOT));
        if request
            .args
            .get(eliot_core::PROVIDER_PROBE_LAUNCH_ARG)
            .is_some()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "provider probe launch metadata is daemon-owned",
            ));
        }
        if request.probe && request.verb != "send" {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "only an explicit send may probe a provider hold",
            ));
        }
        if matches!(submission_scope, SubmissionScope::Verify) {
            self.authorize_submission_scope(&mut request, principal)
                .await?;
        }
        if !project_authority_preverified {
            self.verify_native_control_target(&request).await?;
        }
        self.check_safe_point_steer_target(&request).await?;
        if !(matches!(submission_scope, SubmissionScope::DirectRpc)
            && request.verb == "send"
            && self.lossless_quiescing())
        {
            self.check_command_admission_mode(&request.verb)?;
        }
        if request.verb == "detach" {
            self.hydrate_detach_generation(&mut request).await?;
        }
        let mut workspace = None;
        let mut owner_rules = None;
        if request.verb == "launch" {
            reject_launch_derived_keys(&request.args)?;
            if self.hydrate_retained_launch(&mut request).await? {
                workspace = retained_preparation(&request.args)?;
            } else {
                let frozen = async {
                    {
                        let store = self.inner.store.lock().await;
                        hierarchy::authorize_agent_submit(&store, principal)?;
                        hierarchy::default_child_workspace(&store, &mut request)?;
                    }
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
                    let stand_parent_identity = if chat {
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
                        let (root, stand_parent_identity) = cleanup::prepare_chat_root(
                            &self.inner.data_root,
                            &root,
                            configured.chats_root.is_none(),
                        )?;
                        let data = std::fs::canonicalize(&self.inner.data_root).map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "data root unavailable")
                        })?;
                        if root.starts_with(&data) || data.starts_with(&root) {
                            return Err(Error::new(
                                ErrorCode::Invalid,
                                "chats_root must be outside the daemon data directory",
                            ));
                        }
                        request.args["workspace"] = json!(root.to_string_lossy());
                        stand_parent_identity
                    } else {
                        None
                    };
                    normalize_launch(&mut request, principal)?;
                    if let Some(identity) = stand_parent_identity {
                        request.args[eliot_store::STAND_CHAT_PARENT_IDENTITY_ARG] = json!(identity);
                    }
                    let parent_workspace = {
                        let store = self.inner.store.lock().await;
                        hierarchy::inherit_launch_project_scope(&store, &mut request)?
                    };
                    let resolve_project = !chat && request.args.get("parent").is_none();
                    let input = self
                        .freeze_launch_admission(
                            principal,
                            &mut request,
                            resolve_project,
                            parent_workspace.as_deref(),
                            routing,
                        )
                        .await?;
                    Ok(input)
                }
                .await;
                workspace = match frozen {
                    Ok(input) => {
                        owner_rules = self.prepare_launch_owner_rules(&mut request)?;
                        input
                    }
                    Err(error) => {
                        // Another identical admission can win while config/Git
                        // readback is in flight. Reuse its original frozen input.
                        if self.hydrate_retained_launch(&mut request).await? {
                            retained_preparation(&request.args)?
                        } else {
                            return Err(error);
                        }
                    }
                };
            }
        } else if request.verb == "attach" {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Live Agent attachment has retired. Use swarm discover for inventory or swarm task adopt for controlled work",
            ));
        } else if request.verb == "resume" {
            normalize_resume(&mut request)?;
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
        if let Some(input) = &workspace {
            let metadata = serde_json::to_value(input).map_err(|_| {
                Error::new(ErrorCode::Internal, "workspace input could not be encoded")
            })?;
            if contains_known_secret(&metadata, &self.inner.secrets) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "workspace input contains a known credential",
                ));
            }
        }
        if request.request_id.as_deref().is_some_and(|value| {
            contains_known_secret(&Value::String(value.to_owned()), &self.inner.secrets)
        }) || request.expected_turn_id.as_deref().is_some_and(|value| {
            contains_known_secret(&Value::String(value.to_owned()), &self.inner.secrets)
        }) {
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

        self.refresh_model_hold_for_submission(&request, principal)
            .await;
        Ok(PreparedSubmission {
            request,
            workspace,
            owner_rules,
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

    async fn verify_native_control_target(&self, request: &SubmitCommand) -> Result<()> {
        if is_native_control_verb(&request.verb)
            && let Some(target) = request.target.as_deref()
        {
            let store = self.inner.store.lock().await;
            // Preserve idempotent command retries; Store checks new controls
            // transactionally after resolving an existing command binding.
            if store.get_command(&request.id)?.is_none() {
                let agent = store.get_agent(target)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, format!("Agent {target} was not found"))
                })?;
                if agent.observe_only {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "native control is unavailable for an observe-only Agent",
                    ));
                }
            }
        }
        Ok(())
    }

    /// A safe-point steer waits in Store for a hook, so a live runtime that
    /// cannot take it is refused before acceptance (#906). Stale generation
    /// and turn bindings keep their Store errors; direct-RPC steers settle
    /// from their plugin. A read failure here refuses nothing: Store admission
    /// still owns the decision.
    async fn check_safe_point_steer_target(&self, request: &SubmitCommand) -> Result<()> {
        if request.verb != "steer" {
            return Ok(());
        }
        let Some(target) = request.target.as_deref() else {
            return Ok(());
        };
        let agent = {
            let store = self.inner.store.lock().await;
            if !matches!(store.get_command(&request.id), Ok(None)) {
                return Ok(());
            }
            let Ok(Some(agent)) = store.get_agent(target) else {
                return Ok(());
            };
            agent
        };
        if request
            .expected_generation
            .is_none_or(|expected| expected == agent.generation)
            && matches!(agent.state, AgentState::Busy | AgentState::Waiting)
            && agent.active_turn.as_deref().is_some_and(|turn| {
                request
                    .expected_turn_id
                    .as_deref()
                    .is_none_or(|expected| expected == turn)
            })
        {
            self.inner.plugin_host.check_steer_target(&agent)?;
        }
        Ok(())
    }

    async fn hydrate_retained_launch(&self, request: &mut SubmitCommand) -> Result<bool> {
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        if let Some(retained) = retained_launch_profile(&store, request)? {
            if request.args.get("chat") == Some(&Value::Bool(true))
                && request.args.get("workspace").is_none()
            {
                if let Some(workspace) = retained.workspace.clone() {
                    request.args["workspace"] = workspace;
                }
                request.args["project"] = json!("");
            }
            align_retained_workspace_alias(request, retained.workspace.as_ref());
            install_retained_profile(request, retained)?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn hydrate_detach_generation(&self, request: &mut SubmitCommand) -> Result<()> {
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        Self::hydrate_detach_generation_from_store(&store, request)
    }

    fn hydrate_detach_generation_from_store(
        store: &eliot_store::Store,
        request: &mut SubmitCommand,
    ) -> Result<()> {
        if let Some(command) = store.get_command(&request.id)? {
            if command.verb != "detach" {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "mutation id is already bound to another command",
                ));
            }
            if request.expected_generation.is_none() {
                request.expected_generation = command.expected_generation;
            }
            return Ok(());
        }
        if request.expected_generation.is_none() {
            let target = request
                .target
                .as_deref()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "detach requires an Agent target"))?;
            let agent = store.get_agent(target)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {target} was not found"))
            })?;
            request.expected_generation = Some(agent.generation);
        }
        Ok(())
    }

    /// Whether a top-level launch gets its own prepared worktree without any
    /// flag: Owner launches in a registered project whose `workspace` setting
    /// is not `shared` (the default for registered projects). Child preparation
    /// is handled separately; chats never mint a worktree.
    async fn auto_worktree_for_top_level(
        &self,
        principal: &Principal,
        request: &SubmitCommand,
    ) -> Result<bool> {
        if !matches!(principal, Principal::Owner) {
            return Ok(false);
        }
        if request.args.get("parent").is_some() {
            return Ok(false);
        }
        if request.args.get("chat") == Some(&Value::Bool(true)) {
            return Ok(false);
        }
        let Some(project) = request
            .args
            .get("registered_project")
            .and_then(Value::as_str)
        else {
            return Ok(false);
        };
        let mode = crate::config::load_project_registration_config(&self.inner.data_root)
            .map(|registrations| {
                registrations
                    .into_iter()
                    .find(|registration| registration.id == project)
                    .map(|registration| registration.workspace)
            })
            .unwrap_or(None);
        if matches!(mode, Some(crate::config::ProjectWorkspaceMode::Shared)) {
            return Ok(false);
        }
        // Auto preparation needs the exact repository root as its source: a
        // subdirectory launch keeps its shared workspace instead of failing
        // the freeze.
        let workspace = required_text(&request.args, "workspace")?;
        let identity = crate::workspace_git::WorkspaceGit::new()?
            .repository_identity(workspace)
            .await;
        Ok(identity.is_ok_and(|(root, _)| root == workspace))
    }

    pub(super) async fn resolve_launch_project(
        &self,
        principal: &Principal,
        workspace: &std::path::Path,
    ) -> Result<Option<eliot_core::api::ProjectRegistrationView>> {
        if matches!(principal, Principal::Owner) {
            return Ok(super::project_discovery::discover_project(
                &self.inner.data_root,
                &self.inner.store,
                workspace,
                &self.secret_policy_snapshot(),
            )
            .await?
            .project);
        }
        let Some(project) =
            super::project_discovery::resolve_registered_project(&self.inner.data_root, workspace)
                .await?
        else {
            return Ok(None);
        };
        self.inner
            .store
            .lock()
            .await
            .get_project_registration("owner", &project)
    }

    pub(super) async fn freeze_launch_admission(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        resolve_project: bool,
        parent_workspace: Option<&str>,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<Option<WorkspacePreparationInput>> {
        if matches!(principal, Principal::Agent { .. })
            && request.args.get("base").is_some()
            && request.args.get("worktree").is_none()
        {
            return Err(Error::new(ErrorCode::Invalid, "base requires worktree"));
        }
        let retained_profile = self
            .freeze_launch_profile(principal, request, routing)
            .await?;
        if request.args["profile_snapshot"]["harness"] == "copilot" {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Copilot is available only as a remote Task executor",
            ));
        }
        if retained_profile {
            self.freeze_project_command_guards(request).await?;
            return retained_preparation(&request.args);
        }
        let launch = LaunchCommandArgs::read(&request.args)?;
        let profile = LaunchCommandArgs::required_text(launch.profile.as_deref(), "profile")?;
        self.refresh_model_hold(profile, &request.args["profile_snapshot"])
            .await;
        self.freeze_launch_workspace(
            principal,
            request,
            launch,
            resolve_project,
            parent_workspace,
            routing,
        )
        .await
    }

    async fn freeze_launch_workspace(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        launch: LaunchCommandArgs,
        resolve_project: bool,
        parent_workspace: Option<&str>,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<Option<WorkspacePreparationInput>> {
        // A switch that requests neither a workspace nor a branch keeps its
        // source checkout: reuse was selected before preparation, so no
        // worktree is minted even under the automatic policy.
        if routing.switch_source.is_some() && routing.switch_reuse_source_checkout {
            self.freeze_project_command_guards(request).await?;
            return Ok(None);
        }
        let mut registered_checkout = None;
        if resolve_project {
            let workspace = std::path::Path::new(LaunchCommandArgs::required_text(
                launch.workspace.as_deref(),
                "workspace",
            )?);
            let registration = self.resolve_launch_project(principal, workspace).await?;
            if let Some(project) = registration {
                request.args["registered_project"] = json!(project.id);
                registered_checkout = Some(project.checkout);
            }
        } else if let Some(project) = launch
            .registered_project
            .as_deref()
            .filter(|project| !project.trim().is_empty())
        {
            let store = self.inner.store.lock().await;
            registered_checkout = store
                .get_project_registration("owner", project)?
                .map(|registration| registration.checkout);
        }
        self.freeze_project_command_guards(request).await?;
        // A requested branch name always wins, but even an explicit branch
        // lands in the standard directory. A bare `--worktree` (an empty
        // value), a top-level launch in a `worktree`-mode project, or a fresh
        // writer child generates the standard branch instead. The retained
        // parent checkout is the child's base source, never its destination.
        let requested = launch
            .worktree
            .as_deref()
            .filter(|branch| !branch.is_empty());
        // Admission retains the actual preparation, not a synthesized
        // caller argument. Old and new same-ID retries use retained input.
        let child_worktree = routing.switch_source.is_none() && launch.parent.is_some();
        if !child_worktree
            && launch.worktree.is_none()
            && request.args.get("auto_worktree").is_none()
            && !self.auto_worktree_for_top_level(principal, request).await?
        {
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
        if contains_known_secret(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "durable launch contains a known credential",
            ));
        }
        let snapshot = request
            .args
            .get("profile_snapshot")
            .ok_or_else(|| Error::new(ErrorCode::Internal, "launch profile was not frozen"))?;
        let base = launch.base.as_deref();
        // When launching or switching from a retained linked worktree of a
        // registered project, resolve the base commit from that worktree while
        // freezing the new worktree against the project's registered checkout.
        let requested_workspace =
            LaunchCommandArgs::required_text(launch.workspace.as_deref(), "workspace")?;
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
                    .lock()
                    .await
                    .get_workspace_by_path(base_workspace)?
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
                freeze_repo,
                requested,
                base,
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
        let metadata = serde_json::to_value(&input)
            .map_err(|_| Error::new(ErrorCode::Internal, "workspace input could not be encoded"))?;
        request
            .args
            .as_object_mut()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?
            .insert("workspace_preparation".to_owned(), metadata);
        Ok(Some(input))
    }

    /// Freeze the daemon-owned launch default for a Codex or Muse snapshot
    /// that omits its model: resolve the native default through the
    /// existing shared catalogue read, then retain it
    /// separately from the caller's omitted request, so the plugins
    /// translate an already-decided launch. `requested.model` stays null;
    /// the effective model is the frozen `daemon_model` (Codex) or the
    /// server default (Muse). Muse defers to the server default, so only
    /// an empty catalogue refuses there. A read failure leaves the
    /// snapshot untouched for the plugin's native admission. Explicit
    /// models, routed Codex profiles (the Responses route requires an
    /// explicit model id) and other harnesses pass through untouched.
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
        // Routed Codex profiles keep their own rule: the Responses route
        // requires an explicit model id, enforced by the plugin at launch.
        if snapshot.get("route_binding").is_some_and(Value::is_object) {
            return Ok(());
        }
        let omitted = snapshot
            .get("model")
            .and_then(Value::as_str)
            .is_none_or(|model| model.trim().is_empty());
        if !omitted {
            return Ok(());
        }
        if snapshot
            .get("daemon_model")
            .and_then(Value::as_str)
            .is_some_and(|model| !model.trim().is_empty())
        {
            return Ok(());
        }
        // Ad-hoc launches share the catalogue's executable/version/route
        // key and its `adhoc` label.
        let response = match self
            .launch_catalogue(harness, snapshot.clone(), cache_label, deadline)
            .await
        {
            Ok(response) => response,
            Err(_) => return Ok(()),
        };
        if let Some(model) = catalog::launch_model_default(harness, &response)? {
            snapshot["daemon_model"] = Value::String(model);
        }
        Ok(())
    }

    pub(super) async fn freeze_project_command_guards(
        &self,
        request: &mut SubmitCommand,
    ) -> Result<()> {
        if request
            .args
            .get("profile_snapshot")
            .and_then(|snapshot| snapshot.get(crate::command_guard::SNAPSHOT_FIELD))
            .is_some()
        {
            return Ok(());
        }
        let project_id = request
            .args
            .get("registered_project")
            .and_then(Value::as_str)
            .filter(|project| !project.trim().is_empty())
            .map(str::to_owned);
        let guards = if let Some(project_id) = project_id {
            let registrations =
                crate::config::load_project_registration_config(&self.inner.data_root)?;
            let registration = registrations
                .iter()
                .find(|registration| registration.id == project_id)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "registered project command guard policy is unavailable",
                    )
                })?;
            serde_json::to_value(&registration.command_guards).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "project command guards could not be frozen",
                )
            })?
        } else if let Some(parent_id) = request.args.get("parent").and_then(Value::as_str) {
            let store = self.inner.store.lock().await;
            let parent = store
                .get_agent(parent_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "launch parent was not found"))?;
            parent
                .profile_snapshot
                .get(crate::command_guard::SNAPSHOT_FIELD)
                .cloned()
                .unwrap_or_else(|| Value::Array(Vec::new()))
        } else {
            request
                .args
                .get("profile_snapshot")
                .and_then(|snapshot| snapshot.get(crate::command_guard::SNAPSHOT_FIELD))
                .cloned()
                .unwrap_or_else(|| Value::Array(Vec::new()))
        };
        let snapshot = request
            .args
            .get_mut("profile_snapshot")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Internal,
                    "launch profile snapshot is not an object",
                )
            })?;
        if guards.as_array().is_some_and(|guards| !guards.is_empty()) {
            snapshot.insert(crate::command_guard::SNAPSHOT_FIELD.to_owned(), guards);
        }
        Ok(())
    }

    pub(super) async fn freeze_launch_profile(
        &self,
        principal: &Principal,
        request: &mut SubmitCommand,
        routing: routing::LaunchRouting<'_>,
    ) -> Result<bool> {
        if self.hydrate_retained_launch(request).await? {
            return Ok(true);
        }

        let launch = LaunchCommandArgs::read(&request.args)?;
        check_named_launch_selectors(&request.args, &launch, principal)?;

        // Ad-hoc Owner launch: freeze a profile-equivalent snapshot from
        // built-in per-harness defaults plus flags. Agent principals keep
        // the profile and child_profiles rules; they cannot ad-hoc launch.
        if request.args.get("harness").is_some() {
            if !matches!(principal, Principal::Owner) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "ad-hoc launch requires the Owner principal",
                ));
            }
            let harness = launch.harness.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "launch harness must be a non-empty string",
                )
            })?;
            let harness = crate::adhoc::validate_adhoc_harness(harness)?;
            let profile_name = crate::adhoc::adhoc_profile_name(&harness);
            let launch = switch::carry_launch_selection(
                &mut request.args,
                routing,
                &harness,
                &profile_name,
            )?;
            let model = launch.model;
            let effort = launch.effort;
            let explicit_model = model.is_some();
            let explicit_effort = effort.is_some();
            for (field, parsed, message) in [
                (
                    "auth",
                    &launch.auth,
                    "launch auth must be an integration selector string",
                ),
                (
                    "cmd",
                    &launch.cmd,
                    "launch cmd must be an executable path string",
                ),
                (
                    "access",
                    &launch.access,
                    "launch access must be ask, auto or full",
                ),
            ] {
                if parsed.is_none() && request.args.get(field).is_some() {
                    return Err(Error::new(ErrorCode::Invalid, message));
                }
            }
            let auth = launch.auth;
            let access = launch.access;
            let explicit_cmd = launch.cmd;
            // An explicit `--cmd` pins the native executable (e.g. a Muse
            // binary version the launcher no longer marks current);
            // otherwise the installed executable is discovered on the
            // blocking pool. Shape is validated with the frozen snapshot
            // below.
            let install = eliot_plugin::install::discovery_for(&harness)?;
            let (cmd, selected_version) = match explicit_cmd.as_deref() {
                selector if crate::adhoc::uses_qualified_executable(&harness) => {
                    let candidate = self
                        .resolve_launch_executable(
                            &profile_name,
                            &harness,
                            selector,
                            std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
                        )
                        .await?;
                    (Some(candidate.cmd), candidate.version)
                }
                Some(cmd)
                    if matches!(
                        install.strategy,
                        eliot_plugin::install::InstallStrategy::MetadataVersion(_)
                    ) =>
                {
                    let cmd = crate::adhoc::validate_native_cmd(&profile_name, cmd)?;
                    let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
                    let (cmd, version) =
                        crate::adhoc::reader_executable(&cmd, &harness, deadline).await?;
                    (Some(cmd), version)
                }
                Some(_) if !crate::adhoc::has_ranked_install_candidates(&harness) => {
                    (explicit_cmd, None)
                }
                selector => {
                    let candidate =
                        crate::adhoc::resolve_profile_command(&profile_name, &harness, selector)
                            .await?;
                    (Some(candidate.cmd), candidate.version)
                }
            };
            let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
            let mut snapshot = crate::adhoc::blocking_discovery(deadline, move || {
                crate::adhoc::adhoc_snapshot(
                    &harness,
                    model.as_deref(),
                    effort.as_deref(),
                    cmd,
                    crate::adhoc::AdhocAuth::Resolve(auth.as_deref()),
                    access.as_deref(),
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
            crate::config::capture_native_store_inputs(
                &mut snapshot,
                self.inner.stand_store_root.as_deref(),
            )?;
            crate::config::capture_build_inputs(&mut snapshot, |name| std::env::var_os(name))?;
            let harness = snapshot
                .get("harness")
                .and_then(Value::as_str)
                .filter(|harness| !harness.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "resolved profile must name its harness")
                })?
                .to_owned();
            if let Some(version) = selected_version {
                snapshot["cmd_version"] = Value::String(version);
            }
            let profile_name = crate::adhoc::adhoc_profile_name(&harness);
            // Keep the requested harness/model/effort/cmd/auth/access beside
            // the frozen snapshot: same-ID retries bind the exact requested
            // payload (a changed model is id_conflict), while the frozen
            // snapshot stays the replay-stable source for dispatch.
            if let Some(args) = request.args.as_object_mut() {
                args.insert("profile".to_owned(), Value::String(profile_name.clone()));
            }
            // The catalogue caches ad-hoc reads under `adhoc`, never
            // `adhoc-<harness>`: the freeze shares that key.
            self.resolve_launch_default(&harness, "adhoc", &mut snapshot, deadline)
                .await?;
            install_frozen_profile(request, &harness, snapshot, true)?;
            {
                let store = self.inner.store.lock().await;
                hierarchy::check_agent_launch_authority(&store, principal, request)?;
            }
            return Ok(false);
        }

        if request.args.get("profile").is_none() {
            let (name, harness, mut snapshot) = self
                .route_launch_profile(principal, request, routing)
                .await?;
            request.args["profile"] = Value::String(name.clone());
            let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
            self.resolve_launch_default(&harness, &name, &mut snapshot, deadline)
                .await?;
            if routing.switch_source.is_some() {
                let launch =
                    switch::carry_launch_selection(&mut request.args, routing, &harness, &name)?;
                self.validate_named_launch_selection(&harness, &name, &snapshot, &launch, deadline)
                    .await?;
                launch.freeze_saved_selectors(&mut snapshot);
            }
            install_frozen_profile(request, &harness, snapshot, true)?;
            let store = self.inner.store.lock().await;
            hierarchy::check_agent_launch_authority(&store, principal, request)?;
            return Ok(false);
        }

        // Agent-principal child launches default to the parent profile and
        // reuse the parent's frozen snapshot verbatim (including the
        // dispatch-derived `native_store_binding` the parent gained at its
        // own dispatch, which a fresh resolve would lack). A named profile
        // that differs from the parent's must be in the parent snapshot's
        // captured `child_profiles`; the captured list governs, so a later
        // config edit cannot widen an already-running manager. The allowed
        // child profile resolves now, before any native effect, and must use
        // its own harness policy. Same-harness children retain the existing
        // credential and model-only confinement; cross-harness children use
        // the Owner-approved profile's bindings and inherit capacity bounds.
        let agent_child_snapshot = if matches!(principal, Principal::Agent { .. })
            && request.args.get("parent").is_some()
        {
            let parent_id = launch.parent.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Invalid, "launch parent must be an Agent id")
            })?;
            let parent = {
                let store = self.inner.store.lock().await;
                store.get_agent(parent_id)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        format!("Agent {parent_id} was not found"),
                    )
                })?
            };
            if !parent.profile_snapshot.is_object() {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "retained parent profile snapshot is malformed",
                ));
            }
            let requested = launch.profile.as_deref();
            if requested.is_some_and(|name| name != parent.profile) {
                let name = requested
                    .ok_or_else(|| Error::new(ErrorCode::Internal, "launch profile vanished"))?;
                let allowed = parent
                    .profile_snapshot
                    .get("child_profiles")
                    .and_then(Value::as_array)
                    .is_some_and(|allowed| {
                        allowed.iter().any(|entry| entry.as_str() == Some(name))
                    });
                if !allowed {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        format!(
                            "Agent children of {parent_id} may only use the parent profile or its frozen child_profiles"
                        ),
                    ));
                }
                let mut snapshot = self.resolve_profile_cached(name)?;
                crate::config::capture_native_store_inputs(
                    &mut snapshot,
                    self.inner.stand_store_root.as_deref(),
                )?;
                crate::config::capture_build_inputs(&mut snapshot, |name| std::env::var_os(name))?;
                let harness = snapshot
                    .get("harness")
                    .and_then(Value::as_str)
                    .filter(|harness| !harness.trim().is_empty())
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "resolved profile must name its harness")
                    })?
                    .to_owned();
                hierarchy::inherit_child_launch_bounds(&mut snapshot, &parent)?;
                let command_bound = harness == parent.harness;
                if command_bound {
                    crate::adhoc::inherit_profile_command(
                        &mut snapshot,
                        &parent.profile_snapshot,
                        &harness,
                    )?;
                }
                Some((name.to_owned(), snapshot, harness, command_bound, false))
            } else {
                let mut snapshot = parent.profile_snapshot.clone();
                if launch.has_selection() {
                    LaunchCommandArgs::restore_saved_selectors(&mut snapshot);
                }
                Some((parent.profile, snapshot, parent.harness, true, true))
            }
        } else {
            None
        };
        let (name, mut snapshot, harness, command_bound, reused) = match agent_child_snapshot {
            Some(selected) => selected,
            None => {
                let profile_name = launch.profile.as_deref().ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "profile must be a non-empty string")
                })?;
                let mut snapshot = self.resolve_profile_cached(profile_name)?;
                crate::config::capture_native_store_inputs(
                    &mut snapshot,
                    self.inner.stand_store_root.as_deref(),
                )?;
                crate::config::capture_build_inputs(&mut snapshot, |name| std::env::var_os(name))?;
                let harness = snapshot
                    .get("harness")
                    .and_then(Value::as_str)
                    .filter(|harness| !harness.trim().is_empty())
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "resolved profile must name its harness")
                    })?
                    .to_owned();
                let command_bound = if let Some(source) = routing.provider_source {
                    crate::adhoc::inherit_profile_command(&mut snapshot, source, &harness)?;
                    let authority_matches = if routing.growth_switch {
                        eliot_core::growth_switch_authority_matches(source, &snapshot)?
                    } else if routing.provider_failover {
                        eliot_core::provider_failover_authority_matches(source, &snapshot)?
                    } else {
                        eliot_core::provider_switch_authority(&snapshot)?
                            == eliot_core::provider_switch_authority(source)?
                    };
                    if !authority_matches {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "profile authority differs from the source generation",
                        ));
                    }
                    true
                } else {
                    false
                };
                (
                    profile_name.to_owned(),
                    snapshot,
                    harness,
                    command_bound,
                    false,
                )
            }
        };
        // The retained wire shape keeps the named profile so Store admission
        // can bind the child row to the parent's profile without guessing.
        if let Some(args) = request.args.as_object_mut() {
            args.insert("profile".to_owned(), Value::String(name.clone()));
        }
        let launch = if routing.switch_source.is_some() {
            switch::carry_launch_selection(&mut request.args, routing, &harness, &name)?
        } else {
            launch
        };
        if matches!(principal, Principal::Agent { .. }) {
            launch.check_delegated_selectors(&snapshot)?;
            install_frozen_profile(request, &harness, snapshot.clone(), true)?;
            let store = self.inner.store.lock().await;
            hierarchy::check_agent_launch_authority(&store, principal, request)?;
        }
        if command_bound {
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
                    &name, &harness, cmd, None,
                ));
            }
        } else {
            let candidate = if let Some(candidate) = routing.harness_check_candidate {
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
                candidate.clone()
            } else {
                let selector = snapshot.get("cmd").and_then(Value::as_str);
                self.resolve_launch_executable(
                    &name,
                    &harness,
                    selector,
                    std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
                )
                .await?
            };
            crate::adhoc::write_profile_command_snapshot(&mut snapshot, candidate)?;
        }
        // Reused parent snapshots already carry their frozen default; only
        // freshly resolved child snapshots need a freeze. The label matches
        // the catalogue's named-profile key.
        let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        if !reused {
            self.resolve_launch_default(&harness, &name, &mut snapshot, deadline)
                .await?;
        }
        self.validate_named_launch_selection(&harness, &name, &snapshot, &launch, deadline)
            .await?;
        launch.freeze_saved_selectors(&mut snapshot);
        install_frozen_profile(request, &harness, snapshot, true)?;
        {
            let store = self.inner.store.lock().await;
            hierarchy::check_agent_launch_authority(&store, principal, request)?;
        }
        self.check_automatic_harness_admission(principal, routing, &harness)
            .await?;
        Ok(false)
    }
}

fn normalize_attach(request: &SubmitCommand) -> Result<()> {
    if request.target.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "attach does not take an Agent target",
        ));
    }
    if request.request_id.is_some() || request.expected_turn_id.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "observe attach does not take a native request or turn binding",
        ));
    }
    reject_unknown_keys(
        &request.args,
        &[
            "mode",
            "profile",
            "harness",
            "native_scope",
            "native_ref",
            "project",
        ],
        "attach args",
    )?;
    if required_text(&request.args, "mode")? != "observe" {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "attach supports observe mode only",
        ));
    }
    for field in ["profile", "harness", "native_scope", "native_ref"] {
        let value = required_text(&request.args, field)?;
        if value.chars().any(char::is_control) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("attach {field} contains a control character"),
            ));
        }
    }
    let _ = optional_text(&request.args, "project")?;
    Ok(())
}

/// Naming parts for a standard worktree directory: the project's logical
/// name (display name, else origin, else main checkout folder) and the
/// prompt text the Store slugs into the worktree path leaf
/// `<agent>-<task-slug>`.
/// A daemon-set `auto_worktree` hint (manager launches) wins when present.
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
    if request.verb != "launch" {
        return Ok(());
    }
    reject_launch_derived_keys(&request.args)?;
    goals::launch::validate_launch_inputs(&request.args, matches!(principal, Principal::Owner))?;
    let launch = LaunchCommandArgs::read(&request.args)?;
    check_named_launch_selectors(&request.args, &launch, principal)?;
    if request.args.get("role").is_some() {
        let role = launch
            .role
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch role must be a name"))?;
        crate::config::validate_routing_role(role)?;
        if request.args.get("profile").is_some() || request.args.get("harness").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch role requires an omitted profile and harness",
            ));
        }
    }
    if request.args.get("worktree").is_some() {
        let Some(branch) = launch.worktree.as_deref() else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "worktree must name a new branch",
            ));
        };
        // A bare `--worktree` carries an empty value and means "generate the
        // standard branch". Any other blank value is rejected.
        if !branch.is_empty() && branch.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "worktree must name a new branch",
            ));
        }
    } else if request.args.get("base").is_some() {
        return Err(Error::new(ErrorCode::Invalid, "base requires worktree"));
    }
    if request.args.get("base").is_some()
        && launch
            .base
            .as_deref()
            .is_none_or(|base| base.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "base must be a nonempty local ref",
        ));
    }
    let workspace = launch
        .workspace
        .as_deref()
        .filter(|workspace| !workspace.trim().is_empty())
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch requires a workspace path"))?;
    let workspace = std::fs::canonicalize(workspace).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "launch workspace must be an existing directory",
        )
    })?;
    if !workspace.is_dir() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "launch workspace must be a directory",
        ));
    }
    let workspace = workspace
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "workspace path is not valid UTF-8"))?
        .to_owned();
    let args = request
        .args
        .as_object_mut()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    // Owner launches without a harness may omit the profile; the freeze step
    // resolves their single configured routing.default candidate. Agent
    // children may also omit it to inherit the parent's frozen profile.
    // Ad-hoc Owner launch names a harness instead of a profile.
    if args.contains_key("harness") {
        let Some(name) = launch
            .harness
            .as_deref()
            .filter(|name| !name.trim().is_empty())
        else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch harness must be a non-empty string",
            ));
        };
        crate::adhoc::validate_adhoc_harness(name)?;
        if args.get("profile").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch profile and harness are mutually exclusive",
            ));
        }
        if args.get("parent").is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "ad-hoc launch cannot have a parent",
            ));
        }
        for (field, value) in [
            ("model", launch.model.as_deref()),
            ("effort", launch.effort.as_deref()),
            ("auth", launch.auth.as_deref()),
            ("access", launch.access.as_deref()),
        ] {
            if args.contains_key(field) && value.is_none_or(|text| text.trim().is_empty()) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("launch {field} must be a non-empty string"),
                ));
            }
        }
        if let Some(access) = launch.access.as_deref() {
            eliot_core::api::harness::AdhocAccess::parse(access)?;
        }
    } else {
        for field in ["auth", "access"] {
            if args.get(field).is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("launch {field} requires a harness for ad-hoc launch"),
                ));
            }
        }
        if !args.contains_key("profile")
            && let Some(field) = eliot_core::PROVIDER_LAUNCH_OVERRIDE_FIELDS
                .iter()
                .find(|field| args.contains_key(**field))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("launch {field} requires an ad-hoc harness or saved role profile"),
            ));
        }
        if args.contains_key("profile")
            && launch
                .profile
                .as_deref()
                .is_none_or(|name| name.trim().is_empty())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch profile must be a non-empty string",
            ));
        }
    }
    args.insert("workspace".to_owned(), Value::String(workspace.clone()));
    args.insert(
        "project".to_owned(),
        Value::String(if launch.chat == Some(true) {
            String::new()
        } else {
            workspace
        }),
    );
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

fn normalize_resume(request: &mut SubmitCommand) -> Result<()> {
    let args = request
        .args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "resume args must be an object"))?;
    for reserved in [
        "profile",
        "harness",
        "profile_snapshot",
        "workspace",
        "project",
        "source_plan",
        "target_environment",
        "resume_from",
        "native_scope",
        "native_ref",
        "prompt",
        "worktree",
        "base",
        "workspace_preparation",
        "repo_common_dir",
        "base_oid",
        "worktree_path",
        "frozen_setup",
        "setup",
        "target_generation",
    ] {
        if args.contains_key(reserved) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("resume field {reserved} is retained by the Agent or Store"),
            ));
        }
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

struct RetainedLaunchProfile {
    harness: String,
    snapshot: Value,
    command_has_harness: bool,
    command_has_snapshot: bool,
    profile: String,
    profile_choice: Option<Value>,
    workspace: Option<Value>,
    project: Option<Value>,
    registered_project: Option<Value>,
    preparation: Option<Value>,
    agent_child: bool,
}

fn install_retained_attach_profile(
    store: &eliot_store::Store,
    request: &mut SubmitCommand,
) -> Result<bool> {
    let Some(command) = store.get_command(&request.id)? else {
        return Ok(false);
    };
    if command.verb != "attach" {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "mutation id is already bound to another command",
        ));
    }
    let snapshot = command
        .args
        .get("profile_snapshot")
        .filter(|snapshot| snapshot.is_object())
        .cloned();
    let snapshot = match snapshot {
        Some(snapshot) => snapshot,
        None => command
            .target
            .as_deref()
            .map(|target| store.get_agent(target))
            .transpose()?
            .flatten()
            .map(|agent| agent.profile_snapshot)
            .filter(Value::is_object)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::BadState,
                    "retained observe attach has no frozen profile",
                )
            })?,
    };
    request
        .args
        .as_object_mut()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "attach args must be an object"))?
        .insert("profile_snapshot".to_owned(), snapshot);
    Ok(true)
}

fn retained_launch_profile(
    store: &eliot_store::Store,
    request: &SubmitCommand,
) -> Result<Option<RetainedLaunchProfile>> {
    let Some(command) = store.get_command(&request.id)? else {
        return Ok(None);
    };
    if command.verb != "launch" {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "mutation id is bound to another command",
        ));
    }

    let command_has_harness = command.args.get("harness").is_some();
    let command_has_snapshot = command.args.get("profile_snapshot").is_some();
    let stored_profile = command
        .args
        .get("profile")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let profile_choice = command
        .args
        .get("profile_choice")
        .filter(|choice| choice.is_object())
        .cloned();
    let workspace = command.args.get("workspace").cloned();
    let project = command.args.get("project").cloned();
    let registered_project = command.args.get("registered_project").cloned();
    let preparation = command.args.get("workspace_preparation").cloned();
    let agent_child =
        command.principal.starts_with("agent:") && command.args.get("parent").is_some();
    let stored_snapshot = command
        .args
        .get("profile_snapshot")
        .filter(|snapshot| snapshot.is_object())
        .cloned();
    let stored_harness = command
        .args
        .get("harness")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    if let (Some(harness), Some(snapshot)) = (stored_harness, stored_snapshot) {
        // Profile was required on every admitted launch, so a missing or
        // non-string field on a retained command is malformed, never a
        // legacy shape to repair from the Agent row.
        let profile = stored_profile.ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "retained launch profile field is missing or malformed",
            )
        })?;
        return Ok(Some(RetainedLaunchProfile {
            harness,
            snapshot,
            command_has_harness,
            command_has_snapshot,
            profile,
            profile_choice,
            workspace,
            project,
            registered_project,
            preparation,
            agent_child,
        }));
    }

    // Older L1 admissions did not keep the resolved route in command.args. Their
    // Agent row is already the retained source of truth, so reuse it without a
    // config read and preserve the original command payload for Store id binding.
    if let Some(target) = command.target.as_deref()
        && let Some(agent) = store.get_agent(target)?
    {
        let profile = stored_profile.ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "retained launch profile field is missing or malformed",
            )
        })?;
        return Ok(Some(RetainedLaunchProfile {
            harness: agent.harness,
            snapshot: agent.profile_snapshot,
            command_has_harness,
            command_has_snapshot,
            profile,
            profile_choice,
            workspace,
            project,
            registered_project,
            preparation,
            agent_child,
        }));
    }

    Err(Error::new(
        ErrorCode::BadState,
        "retained launch has no frozen profile on its Agent row",
    ))
}

pub(super) fn install_frozen_profile(
    request: &mut SubmitCommand,
    harness: &str,
    snapshot: Value,
    require_snapshot_harness: bool,
) -> Result<()> {
    if !is_supported_harness(harness) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            format!("unsupported launch harness {harness}"),
        ));
    }
    let Some(snapshot_object) = snapshot.as_object() else {
        return Err(Error::new(
            ErrorCode::Invalid,
            "resolved profile snapshot must be a JSON object",
        ));
    };
    match snapshot_object.get("harness").and_then(Value::as_str) {
        Some(snapshot_harness) if snapshot_harness != harness => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "resolved profile harness does not match its snapshot",
            ));
        }
        None if require_snapshot_harness => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "resolved profile snapshot must include its harness",
            ));
        }
        _ => {}
    }
    validate_pass_env_references(snapshot_object, require_snapshot_harness)?;
    let args = request
        .args
        .as_object_mut()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    args.insert("harness".to_owned(), Value::String(harness.to_owned()));
    args.insert("profile_snapshot".to_owned(), snapshot);
    Ok(())
}

fn install_retained_profile(
    request: &mut SubmitCommand,
    retained: RetainedLaunchProfile,
) -> Result<()> {
    let RetainedLaunchProfile {
        harness,
        snapshot,
        command_has_harness,
        command_has_snapshot,
        profile,
        profile_choice,
        workspace,
        project,
        registered_project,
        preparation,
        agent_child,
    } = retained;
    let same_workspace = match (
        request.args.get("workspace").and_then(Value::as_str),
        workspace.as_ref().and_then(Value::as_str),
    ) {
        (Some(requested), Some(stored)) => same_retained_workspace(requested, stored),
        (None, Some(_))
            if agent_child && matches!(request.args.get("workspace"), None | Some(Value::Null)) =>
        {
            true
        }
        _ => false,
    };
    // Match the exact payload shape that Store admitted. This keeps retries of
    // pre-snapshot L1 commands bound to their original caller arguments.
    let args = request
        .args
        .as_object_mut()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    if command_has_harness {
        args.insert("harness".to_owned(), Value::String(harness));
    } else {
        args.remove("harness");
    }
    if command_has_snapshot {
        args.insert("profile_snapshot".to_owned(), snapshot);
    } else {
        args.remove("profile_snapshot");
    }
    // Restore the admitted profile only when the retry omits it, so a
    // no-profile retry hashes to the persisted digest and an explicitly
    // changed profile stays untouched for the canonical id_conflict check.
    if !args.contains_key("profile") {
        args.insert("profile".to_owned(), Value::String(profile));
        if let Some(choice) = profile_choice {
            args.insert("profile_choice".to_owned(), choice);
        }
    }
    if let Some(preparation) = preparation {
        args.insert("workspace_preparation".to_owned(), preparation);
    } else {
        args.remove("workspace_preparation");
    }
    // An Agent child's omitted workspace inherits the retained workspace,
    // without consulting a changed parent or the filesystem on exact replay.
    // Normalize only the same caller workspace without touching the filesystem.
    // A changed path/branch/base/text stays in the payload for Store's id_conflict.
    if same_workspace {
        if let Some(workspace) = workspace {
            args.insert("workspace".to_owned(), workspace);
        }
        if let Some(project) = project {
            args.insert("project".to_owned(), project);
        }
        if let Some(project) = registered_project {
            args.insert("registered_project".to_owned(), project);
        } else {
            args.remove("registered_project");
        }
    }
    Ok(())
}

fn retained_preparation(args: &Value) -> Result<Option<WorkspacePreparationInput>> {
    args.get("workspace_preparation")
        .map(|input| {
            serde_json::from_value(input.clone())
                .map_err(|_| Error::new(ErrorCode::Internal, "retained workspace input is invalid"))
        })
        .transpose()
}

fn same_retained_workspace(requested: &str, stored: &str) -> bool {
    if requested.trim().is_empty() || stored.is_empty() {
        return false;
    }
    let (Ok(requested), Ok(stored)) = (std::path::absolute(requested), std::path::absolute(stored))
    else {
        return false;
    };
    #[cfg(windows)]
    {
        let normalized = |path: &std::path::Path| {
            let path = path.to_string_lossy().replace('\\', "/");
            match path.strip_prefix("//?/UNC/") {
                Some(rest) => format!("//{rest}"),
                None => path.strip_prefix("//?/").unwrap_or(&path).to_owned(),
            }
            .trim_end_matches('/')
            .to_owned()
        };
        normalized(&requested).eq_ignore_ascii_case(&normalized(&stored))
    }
    #[cfg(not(windows))]
    {
        requested == stored
    }
}

// Retained-ID hydration precedes normalize_launch. Resolve only mismatched
// spellings of an existing workspace; the lexical fast path still works when
// a previously admitted workspace has since been removed.
fn align_retained_workspace_alias(request: &mut SubmitCommand, stored: Option<&Value>) {
    let Some(stored) = stored.and_then(Value::as_str).map(str::to_owned) else {
        return;
    };
    let Some(requested) = request
        .args
        .get("workspace")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        return;
    };
    if same_retained_workspace(&requested, &stored) {
        return;
    }

    let (Ok(requested_path), Ok(stored_path)) = (
        std::fs::canonicalize(&requested),
        std::fs::canonicalize(&stored),
    ) else {
        return;
    };
    let (Some(requested_path), Some(stored_path)) = (requested_path.to_str(), stored_path.to_str())
    else {
        return;
    };
    if !same_retained_workspace(requested_path, stored_path) {
        return;
    }

    // normalize_launch stores the canonical path. Align an existing alias to
    // that retained spelling so Store sees the original same-ID payload.
    if let Some(args) = request.args.as_object_mut() {
        args.insert("workspace".to_owned(), Value::String(stored));
    }
}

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
        launch_queue::PLAIN_AGENT_LAUNCH,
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

fn validate_pass_env_references(
    snapshot: &serde_json::Map<String, Value>,
    required: bool,
) -> Result<()> {
    let Some(value) = snapshot.get("pass_env") else {
        if required {
            return Err(Error::new(
                ErrorCode::Invalid,
                "resolved profile must store pass_env references",
            ));
        }
        return Ok(());
    };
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
    Ok(())
}

fn is_native_control_verb(verb: &str) -> bool {
    matches!(
        verb,
        "send"
            | "steer"
            | "inject"
            | "interrupt"
            | "abort"
            | "approve"
            | "deny"
            | "answer"
            | "stop"
            | "resume"
            | "configure"
            | "compact"
            | "fork"
            | "background"
    )
}

pub(super) fn take_task_launch_intake(args: &mut Value, principal: &Principal) -> bool {
    args.as_object_mut()
        .and_then(|args| args.remove("task_intake"))
        .is_some_and(|flag| flag == Value::Bool(true))
        && matches!(principal, Principal::Owner)
}

fn settle_admission_reply(admission_error: Error, replay: Result<Option<Value>>) -> Result<Value> {
    match replay {
        Ok(receipt) => receipt.ok_or(admission_error),
        // A failed read cannot resolve an unconfirmed admission.
        Err(_)
            if matches!(
                admission_error.code,
                ErrorCode::Unknown | ErrorCode::AdmissionUnknown
            ) =>
        {
            Err(admission_error)
        }
        Err(error) => Err(error),
    }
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

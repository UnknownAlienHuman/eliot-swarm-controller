use super::*;

const EXECUTOR_REPORTING: &str = r#"Call the managed Swarm tool `swarm_run` with one of these arguments:
- Progress: `{"command":"task.note","args":{"rev":1,"text":"<progress>"}}`
- Completion: `{"command":"task.done","args":{"rev":1,"text":"<summary>"}}`
- Blocker: `{"command":"task.blocked","args":{"rev":1,"text":"<reason>"}}`

Replace the example revision 1 with the Task revision you received and worked on. After a Task edit, use the revision acknowledged by your current turn, not the previous revision or an unacknowledged edit.
The tool inherits this Attempt's authority. Keep the returned receipt and operation ID. The equivalent CLI commands are `swarm task note`, `swarm task done`, and `swarm task blocked` with `--rev` set to the same revision."#;

fn task_reporting_instructions(role: Option<eliot_core::AttemptRole>) -> &'static str {
    use eliot_core::AttemptRole;
    match role {
        Some(AttemptRole::Executor) => EXECUTOR_REPORTING,
        Some(AttemptRole::Reviewer) => {
            "Before ending the turn, call swarm_run with command=task.verdict and args containing id, kind=review, the exact assigned subject, verdict=accept or reject, and evidence. Keep the mutation id and receipt. If the outcome is uncertain, check it using the same id; do not automatically retry."
        }
        Some(AttemptRole::Analyst) => {
            "Before ending the turn, call swarm_run with command=task.verdict and args containing id, kind=analysis, the exact assigned subject, verdict, and evidence. For verdict=split, include split_plan. For verdict=edit, include an edit object with source_request, goal and criteria. Keep the mutation id and receipt. If the outcome is uncertain, check it using the same id; do not automatically retry."
        }
        Some(AttemptRole::Manager) => {
            "Before ending the turn, call swarm_run with command=task.plan and args containing id, the assigned task_id, rev, gen, attempt_id, and full_next_child_set. Keep the mutation id and receipt. If the outcome is uncertain, check it using the same id; do not automatically retry."
        }
        None => {
            "Use swarm_run to submit the result explicitly required by the Task assignment. The report method depends on your assigned role. Keep the returned receipt."
        }
    }
}

/// A TaskAttempt native session retains its original start fence across a
/// revision change. The native source publishes under that Runtime identity.
pub(super) struct TaskSession {
    /// Immutable owner identity and original start operation. Revision
    /// changes never rewrite this fence; it is used for start readback.
    pub(super) start_scope: CommandScope,
    /// Current authorized scope. The next first-business send must use this
    /// exact scope, including its operation id.
    pub(super) authorized_scope: CommandScope,
    pub(super) native_scope: String,
    pub(super) native_ref: String,
    pub(super) selected_model: String,
    pub(super) selected_effort: Option<String>,
    pub(super) cyber_access_program: Option<CyberAccessProgram>,
    pub(super) native: NativeProcess,
    pub(super) client: NativeClient,
    pub(super) event_turn: watch::Sender<TaskEventTurn>,
    pub(super) completed_turn: watch::Receiver<Option<String>>,
    deadline_dispatch_closed: watch::Receiver<bool>,
    pub(super) event_actor: Option<JoinHandle<Result<()>>>,
    pub(super) fact_sink: std::sync::Arc<TaskFactSink>,
}

impl TaskSession {
    pub(super) fn require_deadline_turn_authority(&self) -> Result<()> {
        if self.event_actor.is_none() || *self.deadline_dispatch_closed.borrow() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Task Runtime dispatch is closed while deadline or journal custody is resolved",
            ));
        }
        Ok(())
    }

    pub(super) async fn terminate_native(&mut self, force: bool, deadline: Instant) -> Result<()> {
        self.native.terminate(force, deadline).await.map(|_| ())
    }
    pub(super) async fn settle_turn_for_shutdown(&mut self, stop: &CommandScope) -> Result<()> {
        let TaskEventTurn::Bound { scope, turn_id, .. } = self.event_turn.borrow().clone() else {
            return Ok(());
        };
        if self.completed_turn.borrow().as_ref() != Some(&turn_id) {
            let until = Instant::now() + RPC_TIMEOUT;
            let params = json!({"threadId":self.native_ref,"turnId":turn_id});
            self.fact_sink
                .retain(
                    &scope,
                    eliot_plugin::peer::task_source::shutdown_interrupt(stop, &turn_id),
                )
                .await?;
            if self
                .fact_sink
                .begin_interrupt(&stop.op_id, stop.rev, &params)
                .await?
            {
                let _ = self.client.call("turn/interrupt", params, until).await;
            }
            timeout_at(
                until,
                self.completed_turn
                    .wait_for(|id| id.as_ref() == Some(&turn_id)),
            )
            .await
            .map_err(|_| Error::new(ErrorCode::Timeout, "Codex interrupt timed out"))?
            .map_err(runtime_connection_closed)?;
        }
        self.fact_sink.publisher.require_settled("Codex").await
    }
}

impl CodexPlugin {
    /// Open the native Codex thread for a TaskAttempt without entering the
    /// Agent start/event path. The exact session binding is returned before
    /// the daemon is allowed to call `task.initial_send`.
    pub(super) async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        if self.task_session.is_some() || self.session.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "Codex plugin already owns a controlled native session",
            ));
        }
        let params: TaskAttemptStartParams =
            decode(raw, "Codex TaskAttempt start params are invalid")?;
        let start_scope = &params.scope;
        params.validate()?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        let attachment = self.attachment.clone();
        attachment.deadlines.send_replace(params.deadlines);
        let journal = self.open_journal(Binding::from(start_scope)).await?;
        let mut worker = Worker::new(
            &params.profile,
            Some(&params.target_environment),
            PathBuf::from(&params.workspace),
            initialized,
        )?;
        worker.target.variables.retain(|(key, _)| {
            !key.to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("ELIOT_")
        });
        worker.target.secrets.push(params.task_credential.clone());
        if !params.task_stop_secret.is_empty() {
            worker.target.secrets.push(params.task_stop_secret.clone());
        }
        let server = format!(
            "eliot_task_{}",
            params.scope.attempt_id.to_ascii_lowercase()
        );
        let mut launch = worker.launch(&server).await?;
        let mut args = Vec::new();
        use crate::route::push_override;
        push_override(
            &mut args,
            &format!("mcp_servers.{server}"),
            format!(
                r#"{{ command = {}, args = ["mcp","--require-attempt"], env_vars = ["ELIOT_TASK_CREDENTIAL","ELIOT_TASK_DATA_SCOPE","ELIOT_HOME"], tools = {{ swarm_run = {{ approval_mode = "approve" }} }} }}"#,
                json!(worker.executable)
            ),
        );
        push_override(&mut args, "notify", "[]".into());
        push_override(
            &mut args,
            "shell_environment_policy.set.ELIOT_TASK_STOP_SECRET",
            r#""""#.into(),
        );
        launch.args.splice(..0, args);
        let hook_config = cfg!(windows).then(HookConfig::candidate);
        // An observation-only thread must not be able to use
        // a callback even if a resumed or user-supplied hook invokes it.
        let stop_secret = if hook_config.as_ref().is_some_and(HookConfig::can_block) {
            params.task_stop_secret.as_str()
        } else {
            ""
        };
        for (name, value) in [
            ("ELIOT_TASK_ID", params.scope.task.as_str()),
            ("ELIOT_TASK_OP_ID", params.scope.op_id.as_str()),
            ("ELIOT_TASK_ATTEMPT_ID", params.scope.attempt_id.as_str()),
            ("ELIOT_TASK_CREDENTIAL", params.task_credential.as_str()),
            ("ELIOT_TASK_STOP_SECRET", stop_secret),
            ("ELIOT_TASK_DATA_SCOPE", params.task_data_scope.as_str()),
            ("ELIOT_HOME", params.task_data_root.as_str()),
        ] {
            launch.environment.push((name.into(), value.into()));
        }
        let mut native = NativeProcess::spawn_backpressured(
            launch,
            SecretPolicy::new(worker.target.secrets.iter()),
        )
        .await?;
        let frames = native.take_frames()?;
        let client = native.client();
        let selected = worker.initialize(&client).await?;
        let Worker {
            fields,
            route,
            workspace,
            store,
            cyber_access_program,
            target,
            mcp_policy,
            mcp_allow,
            ..
        } = worker;
        let native_scope = store.native_scope;
        let developer_instructions = format!(
            "Use this Attempt's MCP server `{server}`. In Code Mode the tool is `mcp__{server}__swarm_run`.\n\n{}",
            task_reporting_instructions(params.role)
        );
        let resume = if let Some(session) = &params.native_session {
            session.validate()?;
            if session.native_scope != native_scope {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "TaskAttempt resume session is outside the authenticated Codex scope",
                ));
            }
            Some(session.native_ref.as_str())
        } else {
            None
        };
        let (thread_method, mut thread_params) = fields.thread_params(
            &route,
            &workspace,
            &selected,
            Some(&developer_instructions),
            resume,
        );
        if let Some(config) = &hook_config {
            config.configure(&mut thread_params);
        }
        let response = client
            .call(thread_method, thread_params, Instant::now() + RPC_TIMEOUT)
            .await?;

        let thread = fields.check_thread(&response, &selected, &route, &workspace, resume)?;
        let native_ref = &thread.thread.id;
        let hooks = if let Some(config) = &hook_config {
            Some(TaskHooks::read(&client, native_ref, config).await)
        } else {
            None
        };
        // The native shell sandbox can deny local IPC. Verify that the
        // separate managed reporting path is usable before sending Task input.
        // Concurrent launches can leave the stdio bridge starting for several
        // seconds. Use the shared inventory settle cap within the RPC budget.
        settle_readiness(Instant::now() + RPC_TIMEOUT, async |deadline| {
            // The final settle observation may land exactly at the cap. Keep
            // the pending evidence instead of dispatching an expired RPC.
            if Instant::now() >= deadline {
                return Readiness::Unavailable;
            }
            let status = Self::read_mcp_status(
                &client,
                native_ref,
                (mcp_policy == McpPolicy::Minimal).then_some(mcp_allow.as_slice()),
                Some(&server),
                &["swarm_search", "swarm_run"],
                &target.metadata_secrets,
                Some(deadline),
            )
            .await;
            if status
                .as_ref()
                .is_err_and(|error| error.code == ErrorCode::Busy)
            {
                Readiness::Pending(status)
            } else {
                Readiness::Settled(status)
            }
        })
        .await
        .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex MCP did not become ready"))??;
        let (event_turn, turns) = watch::channel(TaskEventTurn::Idle);
        let (commit_boundary, completed_turn) = watch::channel(None);
        let (close_deadline_dispatch, deadline_dispatch_closed) = watch::channel(false);
        let (publisher, mut worker) = eliot_plugin::peer::task_source::TaskPublisher::start(
            journal,
            initialized.credential.clone(),
            peer.clone(),
            attachment.peer.clone(),
            RPC_TIMEOUT,
            "Codex",
        );
        let fact_sink = std::sync::Arc::new(TaskFactSink {
            scope: params.scope.clone(),
            attachment,
            publisher,
            secrets: SecretPolicy::new(target.secrets.iter()),
            completed_turn: commit_boundary,
            deadline_dispatch_closed: close_deadline_dispatch,
            credential: initialized.credential.clone(),
        });
        let observe = serve_task_facts(
            frames,
            client.clone(),
            native_ref.clone(),
            turns,
            fact_sink.clone(),
            hooks,
        );
        let event_actor = Some(tokio::spawn(async move {
            tokio::select! {
                result=&mut worker=>result.map_err(|_|Error::new(ErrorCode::Unknown,"Task publisher stopped"))?,
                result=observe=>result,
            }
        }));
        let result = json!({"native_scope":native_scope,"native_ref":native_ref});
        self.task_session = Some(TaskSession {
            start_scope: start_scope.clone(),
            authorized_scope: params.scope.clone(),
            native_scope,
            native_ref: native_ref.clone(),
            selected_model: selected.id,
            selected_effort: selected.effort,
            cyber_access_program,
            native,
            client,
            event_turn,
            completed_turn,
            deadline_dispatch_closed,
            event_actor,
            fact_sink,
        });
        Ok(result)
    }
    pub(super) fn task_start_subject(&self, binding: &Binding) -> Option<&TaskSession> {
        self.task_session
            .as_ref()
            .filter(|s| &Binding::from(&s.start_scope) == binding)
    }
}
pub(super) fn validate_task_owner_scope(start: &CommandScope, scope: &CommandScope) -> Result<()> {
    if start.task != scope.task
        || start.r#gen != scope.r#gen
        || start.attempt_id != scope.attempt_id
    {
        return Err(Error::new(
            ErrorCode::ScopeMismatch,
            "Codex Task revision scope does not match its immutable Attempt owner",
        ));
    }
    Ok(())
}

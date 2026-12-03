//! Per-verb execution of Store-dispatched commands and their settlement.

use super::{
    Router,
    command::{
        ObserverAction, RunWorkerStart, classify_start_result, coordination_commit_error_state,
        validate_observer_command_result,
    },
    plugin_host::{OWNER_INTERRUPT_TIMEOUT, PendingCommand},
};
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::{
    Agent, Command, CommandState, Error, Event, FailureOrigin, Result, TurnOutcome, TurnState,
    api::{FrozenGitFetch, ProjectRegistrationView},
};
use eliot_plugin::session::native_no_write;
use eliot_store::{PreparedRuleCoordination, UserEventDispatch};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    sync::broadcast,
    time::{Instant, timeout, timeout_at},
};

const STOP_TURN_GRACE: Duration = Duration::from_secs(5);

pub(super) fn update_stop_settle_wait() -> Duration {
    // Include the interruption, turn proof, Host Stop phases, and time to
    // submit the Stops and read their committed receipts.
    OWNER_INTERRUPT_TIMEOUT
        + STOP_TURN_GRACE
        + super::PluginHost::stop_reply_budget()
        + Duration::from_secs(11)
}

impl Router {
    /// Run a dispatched `run` command to worker completion, or settle the
    /// pre-start cancellation when Force was requested first.
    pub(super) async fn execute_run_command(&self, dispatched: Command) {
        let run_id = dispatched.id.clone();
        match self.start_run_worker(dispatched) {
            RunWorkerStart::Started | RunWorkerStart::AlreadyActive => {
                self.wait_run_worker(&run_id).await;
            }
            RunWorkerStart::ForceRequested => {
                self.settle_run_cancelled_before_start(&run_id).await;
            }
        }
        self.signal_progress();
    }

    /// Execute one frozen local branch integration and settle its short typed result.
    pub(super) async fn execute_git_integrate_command(
        &self,
        id: &str,
        dispatched: Command,
        registration: Option<ProjectRegistrationView>,
    ) {
        let Some(registration) = registration else {
            self.settle(
                id,
                CommandState::Rejected,
                Some(json!({"code":"git_integrate_registration_missing"})),
            )
            .await;
            self.signal_progress();
            return;
        };
        let frozen = match serde_json::from_value::<eliot_core::api::FrozenGitIntegrate>(
            dispatched.args.clone(),
        ) {
            Ok(frozen) if frozen.validate().is_ok() => frozen,
            _ => {
                self.settle(
                    id,
                    CommandState::Rejected,
                    Some(json!({"code":"git_integrate_frozen_intent_invalid"})),
                )
                .await;
                self.signal_progress();
                return;
            }
        };
        let execution = crate::git_integration::execute(
            &self.inner.data_root,
            &self.inner.store,
            id,
            &frozen,
            &registration,
            self.run_cancellation_receiver(),
            self.secret_policy_snapshot(),
        )
        .await;
        self.settle(
            id,
            execution.state,
            super::SettlementPayload::Git(Box::new(execution.outcome)),
        )
        .await;
        self.signal_progress();
    }

    pub(crate) async fn reconcile_git_integrations(&self, common_dir: Option<&str>) -> Result<()> {
        let _guard = self.inner.integration_cleanup.lock().await;
        let records = self
            .inner
            .store
            .lock()
            .await
            .recoverable_integration_custody(common_dir)?;
        let policy = self.secret_policy_snapshot();
        for record in records {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                match crate::git_integration::reconcile(
                    &self.inner.store,
                    &self.inner.data_root,
                    &record,
                )
                .await
                {
                    Ok(()) => {
                        self.signal_progress();
                        crate::logging::record(
                            &policy,
                            "git.integrate.cleanup_recovered",
                            &[("command", &record.command_id)],
                            None,
                        );
                        break;
                    }
                    Err(error)
                        if error.code == ErrorCode::Busy
                            && tokio::time::Instant::now() < deadline =>
                    {
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "Daemon integration cleanup polls exact process custody with a bounded delay"
                        )]
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    Err(error) => {
                        crate::logging::record(
                            &policy,
                            "git.integrate.cleanup_pending",
                            &[("command", &record.command_id)],
                            Some(&error),
                        );
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// Execute a dispatched `git.fetch` against its registration and settle
    /// the recorded outcome, cleaning up only after a durable match.
    pub(super) async fn execute_git_fetch_command(
        &self,
        id: &str,
        dispatched: Command,
        registration: Option<ProjectRegistrationView>,
    ) {
        let Some(registration) = registration else {
            let error = self.sanitized_failure(
                &Error::new(
                    ErrorCode::NotAllowed,
                    "git.fetch execution needs its project registration",
                )
                .with_where("router.dispatch.git_fetch_gate")
                .with_origin(
                    FailureOrigin::Swarm,
                    "git.fetch execution gate: project registration missing",
                ),
                "router.dispatch.git_fetch_gate",
            );
            self.settle(
                id,
                CommandState::Rejected,
                Some(self.command_error_outcome(&error, "code")),
            )
            .await;
            return;
        };
        let frozen = match serde_json::from_value::<FrozenGitFetch>(dispatched.args.clone()) {
            Ok(frozen) => frozen,
            Err(_) => {
                let error = self.sanitized_failure(
                    &Error::new(
                        ErrorCode::Invalid,
                        "git.fetch args are not a valid frozen fetch",
                    )
                    .with_where("router.dispatch.git_fetch_gate")
                    .with_origin(
                        FailureOrigin::Swarm,
                        "git.fetch execution gate: frozen fetch args failed validation",
                    ),
                    "router.dispatch.git_fetch_gate",
                );
                self.settle(
                    id,
                    CommandState::Rejected,
                    Some(self.command_error_outcome(&error, "code")),
                )
                .await;
                return;
            }
        };
        let mut execution = crate::git_actions::execute(
            &self.inner.data_root,
            id,
            &frozen,
            &registration,
            self.inner.run_cancellation.subscribe(),
        )
        .await;
        self.redact_native_value(&mut execution.outcome);
        let state = execution.state;
        let expected_outcome = execution.outcome.clone();
        let cleanup_view = execution.cleanup_view.take();
        let settled = self.settle(id, state, Some(execution.outcome)).await;
        let durable_match = settled.as_ref().is_some_and(|command| {
            command.id == id
                && command.verb == "git.fetch"
                && command.state == state
                && state != CommandState::Unknown
                && command.outcome.as_ref() == Some(&expected_outcome)
        });
        if durable_match && let Some(view) = cleanup_view {
            crate::git_actions::cleanup_after_settlement(&self.inner.data_root, &view);
        }
        self.signal_progress();
    }

    /// Execute one frozen project-check publication and settle its ordinary
    /// command. A retained unknown is never executed again.
    pub(super) async fn execute_git_publish_command(
        &self,
        id: &str,
        dispatched: Command,
        registration: Option<ProjectRegistrationView>,
    ) {
        let Some(registration) = registration else {
            self.settle(
                id,
                CommandState::Rejected,
                Some(json!({"code":"git_publish_registration_missing"})),
            )
            .await;
            self.signal_progress();
            return;
        };
        let frozen = match serde_json::from_value::<eliot_core::api::FrozenGitPublish>(
            dispatched.args.clone(),
        ) {
            Ok(frozen) if frozen.validate().is_ok() => frozen,
            _ => {
                self.settle(
                    id,
                    CommandState::Rejected,
                    Some(json!({"code":"git_publish_frozen_intent_invalid"})),
                )
                .await;
                self.signal_progress();
                return;
            }
        };
        let binding = {
            let store = self.inner.store.lock().await;
            match (
                store.get_agent(&frozen.agent),
                store.get_workspace(&frozen.agent),
            ) {
                (Ok(Some(agent)), Ok(Some(workspace))) => Ok((agent, workspace)),
                (Ok(_), Ok(_)) => Err("git_publish_managed_workspace_missing"),
                _ => Err("git_publish_workspace_read_failed"),
            }
        };
        let (agent, workspace) = match binding {
            Ok(binding) => binding,
            Err(code) => {
                self.settle(id, CommandState::Rejected, Some(json!({"code":code})))
                    .await;
                self.signal_progress();
                return;
            }
        };
        let mut execution =
            crate::publication::execute(crate::publication::GitPublishExecutionContext {
                router: self,
                data_root: &self.inner.data_root,
                command_id: id,
                frozen: &frozen,
                registration: &registration,
                agent: &agent,
                workspace: &workspace,
                cancellation: self.run_cancellation_receiver(),
                secret_policy: self.secret_policy_snapshot(),
            })
            .await;
        self.redact_native_value(&mut execution.outcome);
        let state = execution.state;
        let expected_outcome = execution.outcome.clone();
        let cleanup_view = execution.cleanup_view.take();
        let settled = self.settle(id, state, Some(execution.outcome)).await;
        let durable_match = settled.as_ref().is_some_and(|command| {
            command.id == id
                && command.verb == "git.publish"
                && command.state == state
                && state != CommandState::Unknown
                && command.outcome.as_ref() == Some(&expected_outcome)
        });
        if durable_match && let Some(view) = cleanup_view {
            crate::git_actions::cleanup_after_settlement(&self.inner.data_root, &view);
        }
        self.signal_progress();
    }

    /// Publish the local event only after Store commits its settlement.
    pub(super) async fn execute_user_event_command(&self, id: &str, verb: &str) {
        let committed = {
            let mut store = self.inner.store.lock().await;
            let result =
                store.commit_user_event(id, |data| self.redact_native_value(data), now_ms());
            if let Ok(UserEventDispatch::Applied(events)) = &result
                && !events.is_empty()
            {
                self.publish_locked(events);
            }
            result
        };
        match committed {
            Ok(UserEventDispatch::Applied(_)) => {}
            Ok(UserEventDispatch::Rejected(error)) => {
                let location = if verb == "attention.emit" {
                    "router.dispatch.attention_gate"
                } else {
                    "router.dispatch.user_event_gate"
                };
                let error = self.sanitized_failure(&error, location);
                self.settle(
                    id,
                    CommandState::Rejected,
                    Some(self.command_error_outcome(&error, "code")),
                )
                .await;
            }
            Err(error) => {
                self.settle(
                    id,
                    CommandState::Unknown,
                    Some(json!({"code": error.code, "cause": "user_event_commit_failed"})),
                )
                .await;
            }
        }
        self.signal_progress();
    }

    /// Publish the committed effect and settlement before waking recipients.
    pub(super) async fn execute_rule_coordination(&self, command: &Command) {
        let id = &command.id;
        let verb = &command.verb;
        let prepared = match PreparedRuleCoordination::decode(command) {
            Ok(prepared) => prepared,
            Err(error) => {
                self.settle(
                    id,
                    CommandState::Rejected,
                    Some(json!({"code": error.code})),
                )
                .await;
                self.signal_progress();
                return;
            }
        };
        let committed = {
            let mut store = self.inner.store.lock().await;
            let result =
                store.commit_rule_coordination(prepared, self.inner.mail.limits(), now_ms());
            if let Ok(change) = &result
                && !change.events.is_empty()
            {
                self.publish_locked(&change.events);
            }
            result
        };
        match committed {
            Ok(change) => {
                for recipient in &change.mail_recipients {
                    self.offer_notice(recipient).await;
                }
            }
            Err(error) => {
                let cause = if verb == "mail.send" {
                    "mail_commit_failed"
                } else {
                    "var_commit_failed"
                };
                self.settle(
                    id,
                    coordination_commit_error_state(error.code.as_str()),
                    Some(json!({"code": error.code, "cause": cause})),
                )
                .await;
            }
        }
        self.signal_progress();
    }

    /// Attach an observer through the owned plugin and settle the validated
    /// snapshot.
    pub(super) async fn execute_attach_command(
        &self,
        id: &str,
        agent: &Agent,
        dispatched: Command,
    ) {
        match self
            .inner
            .plugin_host
            .attach_observer(agent.clone(), dispatched.clone(), None)
            .await
        {
            Ok(mut value) => {
                self.redact_native_value(&mut value);
                let failed = value["state"] == "failed";
                let failed_closed = failed && value["reader_closed"].as_bool() == Some(true);
                let expected_state = if failed { "failed" } else { "attached" };
                match validate_observer_command_result(value, agent, &dispatched, expected_state) {
                    Ok(snapshot) => {
                        if failed {
                            let reason = snapshot["reason"]
                                .as_str()
                                .unwrap_or("observer_start_failed");
                            let _ = self
                                .settle(id, CommandState::Failed, Some(json!({"reason": reason})))
                                .await;
                            self.inner
                                .plugin_host
                                .observer_unavailable(agent, "observer_start_failed", true)
                                .await;
                        } else {
                            self.settle_observer(id, snapshot, ObserverAction::Attach)
                                .await;
                        }
                    }
                    Err(error) => {
                        self.settle_plugin_error(id, &error).await;
                        if failed_closed {
                            self.inner
                                .plugin_host
                                .observer_unavailable(agent, "observer_start_failed", true)
                                .await;
                        }
                    }
                }
            }
            Err(error) => {
                self.settle_plugin_error(id, &error).await;
            }
        }
    }

    /// Remove a managed worktree and settle a removal failure.
    pub(super) async fn execute_worktree_remove_command(&self, id: &str, dispatched: Command) {
        // Capture what is on disk while it still exists. A failed capture is
        // recorded and does not change the removal's own safety checks.
        let directory_gone = dispatched.args.get("observe_missing") == Some(&Value::Bool(true));
        if let Some(target) = dispatched.target.as_deref().filter(|_| !directory_gone) {
            let generation = self
                .inner
                .store
                .lock()
                .await
                .get_agent(target)
                .ok()
                .flatten()
                .map(|agent| agent.generation);
            if let Some(generation) = generation
                && let Err(error) = self
                    .checkpoint_work_in_lane(target, generation, "worktree_remove", None, Some(id))
                    .await
            {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.removal_checkpoint_failed",
                    &[("command", id)],
                    Some(&error),
                );
            }
        }
        match self.inner.workspaces.remove(&dispatched).await {
            Ok(_) => {}
            Err(error) => {
                self.settle_plugin_error(id, &error).await;
            }
        }
    }

    /// Start a launched or resumed Agent through the owned plugin, settle
    /// ready, and schedule the linked input if there is one. A plugin
    /// `"failed"` start state proves the generation did not become ready.
    pub(super) async fn execute_start_command(
        &self,
        id: &str,
        agent: Agent,
        dispatched: Command,
        resume_source_state: Option<Value>,
        linked_id: Option<String>,
    ) {
        if let Err(error) = self.prepare_agent_artifact_root(&agent).await {
            let refused = super::cleanup::swarm_preparation_failure(
                error,
                "router.dispatch.prepare_artifact_root",
                "Swarm's Agent artifact root preparation refused the start before dispatch",
            );
            self.settle_unspawned_start(id, &refused).await;
            return;
        }
        let artifact_agent = agent.id.clone();
        let harness = agent.harness.clone();
        let start = self
            .inner
            .plugin_host
            .start(agent, dispatched.clone(), resume_source_state)
            .await;
        match start {
            Ok(mut value) => {
                if value["state"] == "unknown" {
                    self.note_harness_auth_required(&harness, value["code"].as_str())
                        .await;
                    self.redact_native_value(&mut value);
                    let _ = self.settle(id, CommandState::Unknown, Some(value)).await;
                } else if classify_start_result(&value) == CommandState::Failed {
                    self.note_harness_auth_required(&harness, value["code"].as_str())
                        .await;
                    let native_start_refused = value.get("native_ref").is_none();
                    self.redact_native_value(&mut value);
                    Self::ensure_outcome_failure_fields(
                        &mut value,
                        &format!("plugin.{harness}.command.start"),
                    );
                    value["native_start_refused"] = Value::Bool(native_start_refused);
                    // A bound `failed` response with no native subject proves
                    // that start was refused before a session existed. Keep a
                    // typed reason/location on the durable command outcome so
                    // Store can select only this safe Resume recovery case.
                    if native_start_refused
                        && dispatched.verb == "resume"
                        && let Some(reason) = value
                            .get("code")
                            .or_else(|| value.get("reason"))
                            .and_then(Value::as_str)
                            .filter(|value| !value.trim().is_empty())
                    {
                        let reason = reason.to_owned();
                        let location = value
                            .get("where")
                            .and_then(Value::as_str)
                            .filter(|value| !value.trim().is_empty())
                            .unwrap_or("plugin.start.native_refusal")
                            .to_owned();
                        value["restart_resume_refusal"] = json!({
                            "reason": reason,
                            "where": location,
                        });
                    }
                    let _ = self.settle(id, CommandState::Failed, Some(value)).await;
                } else {
                    let artifact_snapshot =
                        self.inner.store.lock().await.get_agent(&artifact_agent);
                    if let Ok(Some(agent)) = artifact_snapshot {
                        let _ = self.record_agent_artifacts(&agent).await;
                    }
                    let _ = self
                        .settle(id, CommandState::Applied, Some(json!({"state": "ready"})))
                        .await;
                    if dispatched.verb == "resume"
                        && let Some(generation) = dispatched.generation
                    {
                        self.queue_resume_task_card(&artifact_agent, generation)
                            .await;
                    }
                    if let Some(linked_id) = linked_id {
                        self.schedule_command(linked_id, None);
                    }
                }
            }
            Err(crate::router::plugin_host::StartError::NotSpawned(error)) => {
                self.note_harness_auth_required(&harness, Some(error.code.as_str()))
                    .await;
                self.settle_unspawned_start(id, &error).await;
            }
            Err(crate::router::plugin_host::StartError::Uncertain(error)) => {
                self.note_harness_auth_required(&harness, Some(error.code.as_str()))
                    .await;
                self.settle_plugin_error(id, &error).await;
            }
        }
    }

    /// Send one turn through the owned plugin and settle its outcome,
    /// requiring a committed turn association for an applied send. Returns
    /// whether the caller must send the trailing progress signal.
    pub(super) async fn execute_send_command(
        &self,
        id: &str,
        agent: &Agent,
        response: Result<Value>,
    ) -> bool {
        match response {
            Ok(value) => {
                let response_state = value.get("state").and_then(Value::as_str);
                if response_state == Some("queued")
                    && value["turn_id"]
                        .as_str()
                        .is_some_and(|id| !id.trim().is_empty())
                {
                    // The native harness owns this input now. Keep the send
                    // dispatched until its exact turn.started associates it.
                    return true;
                }
                if let Some(state) = match response_state {
                    Some("rejected") => Some(CommandState::Rejected),
                    Some("failed") => Some(CommandState::Failed),
                    Some("unknown") => Some(CommandState::Unknown),
                    _ => None,
                } {
                    let mut value = value;
                    if state == CommandState::Unknown
                        && let Some(cause) = self
                            .inner
                            .plugin_host
                            .take_late_batch_cause(&agent.id, agent.generation)
                    {
                        value["cause"] = Value::String(cause);
                    }
                    self.redact_native_value(&mut value);
                    let _ = self.settle(id, state, Some(value.clone())).await;
                    return false;
                }
                if response_state != Some("applied") {
                    let error = Error::new(
                        ErrorCode::Unknown,
                        "plugin send response omitted its command outcome",
                    );
                    self.settle_plugin_error(id, &error).await;
                    return false;
                }
                let expected_turn = value
                    .get("turn_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let current = {
                    let store = self.inner.store.lock().await;
                    store.get_command(id)
                };
                match current {
                    Ok(Some(command))
                        if command.state == CommandState::Applied
                            && command.turn_id.as_deref() == Some(expected_turn) => {}
                    Ok(Some(command)) if command.state == CommandState::Unknown => {}
                    Ok(Some(_)) => {
                        let error = Error::new(
                            ErrorCode::Unknown,
                            "plugin returned without committed turn association",
                        );
                        self.settle_plugin_error(id, &error).await;
                    }
                    Ok(None) => {}
                    Err(_) => {}
                }
            }
            Err(error) => {
                self.settle_plugin_error(id, &error).await;
            }
        }
        true
    }

    /// Run one native control (steer, interrupt, or a request reply) through
    /// the owned plugin and settle its outcome. Returns whether the caller
    /// must send the trailing progress signal.
    pub(super) async fn execute_control_command(
        &self,
        id: &str,
        agent: &Agent,
        response: Result<Value>,
    ) -> bool {
        match response {
            Ok(mut value) => {
                let state = match value.get("state").and_then(Value::as_str) {
                    Some("applied") => CommandState::Applied,
                    Some("rejected") => CommandState::Rejected,
                    Some("failed") => CommandState::Failed,
                    Some("unknown") => CommandState::Unknown,
                    _ => {
                        let error = Error::new(
                            ErrorCode::Unknown,
                            "plugin command response omitted its outcome",
                        );
                        self.settle_plugin_error(id, &error).await;
                        return false;
                    }
                };
                if state == CommandState::Unknown
                    && let Some(cause) = self
                        .inner
                        .plugin_host
                        .take_late_batch_cause(&agent.id, agent.generation)
                {
                    value["cause"] = Value::String(cause);
                }
                self.redact_native_value(&mut value);
                let _ = self.settle(id, state, Some(value.clone())).await;
            }
            Err(error) => {
                self.settle_plugin_error(id, &error).await;
            }
        }
        true
    }

    pub(super) async fn execute_owner_interrupt(
        &self,
        command: &Command,
        pending: Result<(Agent, PendingCommand)>,
    ) {
        let mut events = self.inner.bus.subscribe();
        let runtime_unavailable = pending.is_err()
            && command
                .target
                .as_deref()
                .zip(command.generation)
                .is_some_and(|(agent, generation)| {
                    !self
                        .inner
                        .plugin_host
                        .controls_generation(agent, generation)
                });
        let until = pending
            .as_ref()
            .ok()
            .and_then(|(_, pending)| pending.interrupt_deadline)
            .unwrap_or_else(|| Instant::now() + OWNER_INTERRUPT_TIMEOUT);
        let native = match pending {
            Ok((_, pending)) => timeout_at(until, pending.wait()).await.unwrap_or_else(|_| {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "Harness did not acknowledge interrupt within 10 seconds",
                ))
            }),
            Err(error) => Err(error),
        };
        if !runtime_unavailable {
            match &native {
                Err(error) if native_no_write(error.code.as_str()) => {
                    self.settle_plugin_error(
                        &command.id,
                        &error.clone().with_code(ErrorCode::NativeNotDispatched),
                    )
                    .await;
                    return;
                }
                Ok(value) if matches!(value["state"].as_str(), Some("rejected" | "failed")) => {
                    let state = if value["state"] == "rejected" {
                        CommandState::Rejected
                    } else {
                        CommandState::Failed
                    };
                    let mut outcome = value.clone();
                    if outcome["message"].as_str().is_none() {
                        outcome["message"] = json!(
                            value["reason"]
                                .as_str()
                                .unwrap_or("Harness refused the interrupt")
                        );
                    }
                    self.redact_native_value(&mut outcome);
                    let _ = self.settle(&command.id, state, Some(outcome)).await;
                    return;
                }
                _ => {}
            }
        }
        let ack = native.as_ref().is_ok_and(|value| {
            value["state"] == "applied"
                && value["command_id"].as_str() == Some(command.id.as_str())
                && value["turn_id"].as_str() == command.turn_id.as_deref()
        });
        let confirmed = ack
            && native
                .as_ref()
                .is_ok_and(|value| value["interrupt_confirmed"] == true);
        let read_terminal = || self.owner_interrupt_terminal(command);
        let wait_terminal = async {
            loop {
                if let Some(outcome) = read_terminal().await? {
                    return Ok::<_, Error>(Some(outcome));
                }
                if confirmed && command.turn_id.is_none() {
                    return Ok(None);
                }
                loop {
                    match events.recv().await {
                        Ok(event)
                            if event.agent == command.target
                                && event.generation == command.generation
                                && (event.kind.starts_with("turn.")
                                    || event.kind.starts_with("agent.")
                                    || event.kind == "session.ended") =>
                        {
                            break;
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => break,
                        Err(broadcast::error::RecvError::Closed) => return Ok(None),
                    }
                }
            }
        };
        // Read once after expiry even if the native reply used the whole budget.
        let evidence = if runtime_unavailable {
            read_terminal().await
        } else {
            match timeout_at(until, wait_terminal).await {
                Ok(result) => result,
                Err(_) => read_terminal().await,
            }
        };
        if let Err(error) = evidence.as_ref() {
            self.settle_plugin_error(&command.id, error).await;
            return;
        }
        let terminal = evidence.ok().flatten();
        if terminal.is_some() || confirmed {
            let reason = match terminal {
                Some(TurnOutcome::Interrupted) if ack => "interrupted_by_owner",
                None if command.turn_id.is_none() => "session_interrupt_confirmed",
                None => "interrupt_confirmed",
                _ => "turn_ended",
            };
            let _ = self
                .settle(
                    &command.id,
                    CommandState::Applied,
                    Some(json!({
                        "command_id": command.id, "turn_id": command.turn_id, "reason": reason,
                    })),
                )
                .await;
            return;
        }
        let dispatched_stop = {
            let mut store = self.inner.store.lock().await;
            store
                .dispatch_interrupt_stop(&command.id, runtime_unavailable, now_ms())
                .map(|change| {
                    change.map(|change| {
                        self.publish_locked(&change.events);
                        change.value
                    })
                })
        };
        let fallback = match dispatched_stop {
            Ok(Some((agent, stop))) => {
                let id = stop.id.clone();
                self.execute_stop_command(&id, &agent, stop).await;
                Some(id)
            }
            Ok(None) => {
                if let Ok(Some(outcome)) = read_terminal().await {
                    let reason = if outcome == TurnOutcome::Interrupted && ack {
                        "interrupted_by_owner"
                    } else {
                        "turn_ended"
                    };
                    let _ = self.settle(&command.id, CommandState::Applied, Some(json!({
                        "command_id": command.id, "turn_id": command.turn_id, "reason": reason,
                    }))).await;
                    return;
                }
                None
            }
            Err(error) => {
                self.settle_plugin_error(&command.id, &error).await;
                return;
            }
        };
        let native_message = match &native {
            Err(error) => error.message.as_str(),
            Ok(value) if !ack => value["message"]
                .as_str()
                .or(value["reason"].as_str())
                .unwrap_or("Harness declined to confirm the interrupt"),
            Ok(_) => "Harness did not confirm that the turn ended within 10 seconds",
        };
        let message = match fallback.as_deref() {
            Some(_) => format!(
                "{native_message}. Swarm could not prove that the fallback stopped the Agent."
            ),
            None if command.turn_id.is_none() => {
                format!("{native_message}. The interrupt has no captured turn for fallback stop.")
            }
            None => format!(
                "{native_message}. The captured Agent or turn changed before fallback stop."
            ),
        };
        let mut outcome = json!({
            "reason": "interrupt_unconfirmed",
            "message": message,
            "fallback_stop_id": fallback,
        });
        self.redact_native_value(&mut outcome);
        // The linked stop applies this interrupt atomically if custody proof
        // commits. Otherwise the unconfirmed native outcome remains visible.
        let _ = self
            .settle(&command.id, CommandState::Unknown, Some(outcome))
            .await;
    }

    async fn owner_interrupt_terminal(&self, command: &Command) -> Result<Option<TurnOutcome>> {
        let (Some(agent), Some(generation), Some(turn_id)) = (
            command.target.as_deref(),
            command.generation,
            command.turn_id.as_deref(),
        ) else {
            return Ok(None);
        };
        let store = self.inner.store.lock().await;
        store.ensure_committed_reads()?;
        Ok(store
            .get_turn(agent, generation, turn_id)?
            .filter(|turn| turn.state == TurnState::Completed)
            .and_then(|turn| turn.outcome))
    }

    /// Apply a dispatched `configure`: store the model/effort overlay, then
    /// settle applied with the requested and effective values, the assigned
    /// revision and the application point. Codex stays Store-only here (no
    /// native I/O runs; the next send carries the effective values in its
    /// native turn request), as does a Muse effort-only configure. A model
    /// switch on OpenCode, Antigravity, Claude or Muse first switches the
    /// live native session through the owned plugin and proves the switch
    /// with the native echo or readback before the Router stores anything:
    /// the outcome carries the native `model_verified` (and, where the
    /// harness proves it, `effort_verified`) flags, set only from that
    /// proof, and an unverified or refused switch never stores an overlay.
    /// Settlement happens only after the Store commit, so an applied
    /// configure always has a retained row to read back.
    pub(super) async fn execute_configure_command(&self, id: &str, agent: &Agent) {
        let outcome = {
            let mut store = self.inner.store.lock().await;
            store.apply_agent_config(id, now_ms())
        };
        match outcome {
            Ok(config) => {
                let outcome = json!({
                    "state": "applied",
                    "requested": {
                        "model": config.requested_model,
                        "effort": config.requested_effort,
                    },
                    "effective": {
                        "model": config.model,
                        "effort": config.effort,
                    },
                    "config_revision": config.revision,
                    "application": config.application,
                    "harness": agent.harness,
                });
                let _ = self.settle(id, CommandState::Applied, Some(outcome)).await;
            }
            Err(error) => {
                let error = self.sanitized_failure(
                    &error.with_where("store.dispatch.config_apply").with_origin(
                        FailureOrigin::Swarm,
                        "agent config Store gate refused the command",
                    ),
                    "store.dispatch.config_apply",
                );
                let _ = self
                    .settle(
                        id,
                        CommandState::Rejected,
                        Some(self.command_error_outcome(&error, "reason")),
                    )
                    .await;
            }
        }
    }

    /// Apply a dispatched `configure` on a sticky-session harness: switch
    /// the live native session through the owned plugin, prove the switch
    /// with the native echo or `GET`, then store the verified overlay and
    /// settle applied with the native verification flags. A refused switch
    /// settles the plugin's verdict and stores nothing; an ambiguous or
    /// unproven outcome settles unknown and stores nothing, so no
    /// unverified application is ever claimed or retained.
    pub(super) async fn execute_native_configure_command(
        &self,
        id: &str,
        agent: &Agent,
        response: Result<Value>,
    ) {
        let proven = match response {
            Ok(value) => match value.get("state").and_then(Value::as_str) {
                Some("applied") => Some(value),
                Some("rejected") | Some("failed") => {
                    let mut value = value;
                    self.redact_native_value(&mut value);
                    self.normalize_configure_failure(&mut value, &agent.harness);
                    let state = if value.get("state").and_then(Value::as_str) == Some("failed") {
                        CommandState::Failed
                    } else {
                        CommandState::Rejected
                    };
                    let _ = self.settle(id, state, Some(value)).await;
                    return;
                }
                Some("unknown") => {
                    let mut value = value;
                    if let Some(cause) = self
                        .inner
                        .plugin_host
                        .take_late_batch_cause(&agent.id, agent.generation)
                    {
                        value["cause"] = Value::String(cause);
                    }
                    self.redact_native_value(&mut value);
                    self.normalize_configure_failure(&mut value, &agent.harness);
                    let _ = self.settle(id, CommandState::Unknown, Some(value)).await;
                    self.try_native_configure_readback(id, agent).await;
                    return;
                }
                _ => None,
            },
            Err(error) => {
                self.settle_plugin_error(id, &error).await;
                if !native_no_write(error.code.as_str()) {
                    self.try_native_configure_readback(id, agent).await;
                }
                return;
            }
        };
        let Some(proven) = proven else {
            self.settle_plugin_error(
                id,
                &Error::new(
                    ErrorCode::Unknown,
                    "plugin configure response omitted its command outcome",
                )
                .with_where(format!("plugin.{}.command.configure", agent.harness))
                .with_origin(
                    FailureOrigin::Harness,
                    "plugin configure reply omitted its command outcome frame",
                ),
            )
            .await;
            self.try_native_configure_readback(id, agent).await;
            return;
        };
        let capabilities = eliot_core::api::HarnessCapabilities::of(&agent.harness);
        let native_model = proven
            .get(if capabilities.configure_reports_accepted_model {
                "accepted_model"
            } else {
                "model"
            })
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let native_effort = proven
            .get("effort")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let model_verified = proven
            .get("model_verified")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let effort_verified = proven
            .get("effort_verified")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let outcome = {
            let mut store = self.inner.store.lock().await;
            store.apply_agent_config_native(id, now_ms(), native_model, native_effort)
        };
        match outcome {
            Ok(config) => {
                let mut outcome = json!({
                    "state": "applied",
                    "requested": {
                        "model": config.requested_model,
                        "effort": config.requested_effort,
                    },
                    "effective": {
                        "model": config.model,
                        "effort": config.effort,
                    },
                    "config_revision": config.revision,
                    "application": config.application,
                    "harness": agent.harness,
                    "model_verified": model_verified,
                });
                if proven.get("catalogue_omits_model").and_then(Value::as_bool) == Some(true) {
                    outcome["catalogue_omits_model"] = Value::Bool(true);
                }
                if capabilities.configure_reports_accepted_model {
                    outcome["accepted_model"] = json!(config.model);
                    outcome["effective"]["model"] = Value::Null;
                }
                if capabilities.configure_reports_effort_verification {
                    outcome["effort_verified"] = json!(effort_verified);
                }
                let _ = self.settle(id, CommandState::Applied, Some(outcome)).await;
            }
            Err(error) => {
                let error = self.sanitized_failure(
                    &Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "Native configure may have applied; overlay commit failed: {}",
                            error.message
                        ),
                    )
                    .with_where("store.dispatch.config_apply")
                    .with_origin(
                        FailureOrigin::Swarm,
                        "Store did not confirm the overlay commit",
                    ),
                    "store.dispatch.config_apply",
                );
                let _ = self
                    .settle(
                        id,
                        CommandState::Unknown,
                        Some(self.command_error_outcome(&error, "code")),
                    )
                    .await;
            }
        }
    }

    async fn try_native_configure_readback(&self, id: &str, agent: &Agent) {
        let capabilities = eliot_core::api::HarnessCapabilities::of(&agent.harness);
        if !capabilities.configure_resolution_readback {
            return;
        }
        let Some(proof) = self.configure_readback(agent, id).await else {
            return;
        };
        let config = self
            .inner
            .store
            .lock()
            .await
            .apply_unknown_native_configure(&proof, now_ms());
        if let Ok(config) = config {
            let mut outcome = json!({
                "state": "applied",
                "requested": {"model": config.requested_model, "effort": config.requested_effort},
                "effective": {"model": config.model, "effort": config.effort},
                "config_revision": config.revision,
                "application": config.application,
                "harness": agent.harness,
                "resolution_source": "native_readback",
            });
            if capabilities.configure_reports_accepted_model {
                outcome["accepted_model"] = json!(config.model);
                outcome["effective"]["model"] = Value::Null;
            }
            let _ = self.settle(id, CommandState::Applied, Some(outcome)).await;
        }
    }

    fn normalize_configure_failure(&self, value: &mut Value, harness: &str) {
        if value.get("message").is_none()
            && let Some(reason) = value.get("reason").and_then(Value::as_str)
        {
            value["message"] = json!(reason);
        }
        if value.get("code").is_none() {
            value["code"] = json!(
                value
                    .get("state")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
            );
        }
        Self::ensure_outcome_failure_fields(value, &format!("plugin.{harness}.command.configure"));
    }

    /// Stop an Agent: a latched preparation cancel settles through the
    /// Store, otherwise the owned plugin stops natively and the summary is
    /// settled. Returns whether the caller must send the trailing progress
    /// signal.
    pub(super) async fn execute_stop_command(
        &self,
        id: &str,
        agent: &Agent,
        dispatched: Command,
    ) -> bool {
        // Store dispatch atomically latches a preparation cancel before
        // the manager signals its custody. Otherwise this is native stop.
        match self.inner.workspaces.cancel(id).await {
            Ok(true) => {
                self.signal_progress();
                return false;
            }
            Ok(false) => {}
            Err(error) => {
                self.settle_plugin_error(id, &error).await;
                self.signal_progress();
                return false;
            }
        }
        #[cfg(windows)]
        if agent.state == eliot_core::AgentState::Failed
            && self
                .terminal_stop_noop_summary(id, agent, &dispatched)
                .await
                .is_none()
        {
            let _ = self
                .inner
                .plugin_host
                .prove_failed_generation_exit(agent)
                .await;
        }
        if let Some(summary) = self
            .terminal_stop_noop_summary(id, agent, &dispatched)
            .await
        {
            if self
                .settle_stop_with_proof(id, summary)
                .await
                .is_some_and(|command| command.state == CommandState::Applied)
            {
                self.retire_assignment_cleanup(&agent.id, agent.generation)
                    .await;
            }
            return true;
        }
        let force = eliot_core::StopCommandArgs::retained(&dispatched.args)
            .force
            .unwrap_or(false);
        if !force && (dispatched.principal == "owner" || agent.active_turn.is_some()) {
            self.interrupt_before_stop(agent, id).await;
        }
        match self
            .inner
            .plugin_host
            .stop(agent, dispatched.clone(), force)
            .await
        {
            Ok((value, force_stop)) => {
                let mut summary = json!({
                    "state": "applied",
                    "custody": value.get("custody").cloned().unwrap_or(Value::Null),
                    "graceful": value.get("graceful").cloned().unwrap_or(Value::Bool(false)),
                    "process_custody_exit_proven": value.get("process_custody_exit_proven").cloned().unwrap_or(Value::Bool(false)),
                    "native_source_drain_proven": value.get("native_source_drain_proven").cloned().unwrap_or(Value::Bool(false)),
                    "native_session_end_observed": value.get("native_session_end_observed").cloned().unwrap_or(Value::Bool(false)),
                });
                if let Some(reason) = value.get("native_stop_reason") {
                    summary["native_stop_reason"] = reason.clone();
                }
                if let Some(code) = value.get("native_stop_error_code") {
                    summary["native_stop_error_code"] = code.clone();
                }
                if let Some(diagnostics) = value.get("diagnostics") {
                    summary["diagnostics"] = diagnostics.clone();
                }
                self.redact_native_value(&mut summary);
                if self
                    .settle_stop_with_proof(id, summary)
                    .await
                    .is_some_and(|command| command.state == CommandState::Applied)
                {
                    // Assignment retirement runs inline in this stop worker,
                    // never in a second executor. Best effort: refused items
                    // stay registered.
                    self.retire_assignment_cleanup(&agent.id, agent.generation)
                        .await;
                    if let Some(guard) = force_stop {
                        guard.finish();
                    }
                }
            }
            Err(error) => {
                // Actor loss may already have moved this exact stop to Unknown.
                // Recheck the committed facts in the settlement transaction.
                let summary = json!({
                    "state": "applied",
                    "stop_basis": "owned_process_exit",
                    "native_stop_error_code": error.code,
                });
                if let Some(command) = self.settle_stop_with_proof(id, summary).await {
                    if command.state == CommandState::Applied {
                        self.retire_assignment_cleanup(&agent.id, agent.generation)
                            .await;
                    }
                    return true;
                }
                self.settle_plugin_error(id, &error).await;
            }
        }
        true
    }

    async fn interrupt_before_stop(&self, agent: &Agent, stop_id: &str) {
        let events = self.inner.bus.subscribe();
        let (id, turn_id, pending) = {
            let mut store = self.inner.store.lock().await;
            if self.check_command_admission_mode("interrupt").is_err() {
                return;
            }
            // A missing prelude (including a turn that ended after capture)
            // leaves the dispatched stop responsible for session closure.
            let Ok(change) = store.dispatch_stop_interrupt(stop_id, now_ms()) else {
                return;
            };
            self.publish_locked(&change.events);
            let id = change.value.id.clone();
            let turn_id = change.value.turn_id.clone();
            let pending = self
                .inner
                .plugin_host
                .enqueue_command(agent, change.value, Vec::new());
            (id, turn_id, pending)
        };
        let response = match pending {
            Ok(pending) => pending.wait().await,
            Err(error) => {
                self.settle_plugin_error(&id, &error).await;
                return;
            }
        };
        let refused = response
            .as_ref()
            .is_err_and(|error| error.code == ErrorCode::NativeNotDispatched);
        if self.execute_control_command(&id, agent, response).await {
            self.signal_progress();
        }
        // A pre-dispatch refusal sent no interrupt. Stop can proceed directly
        // to session closure without waiting for an interrupt-driven terminal.
        if !refused && let Some(turn_id) = turn_id.as_deref() {
            let _ = self.wait_for_stop_turn(agent, turn_id, events).await;
        }
    }

    async fn wait_for_stop_turn(
        &self,
        agent: &Agent,
        turn_id: &str,
        mut events: broadcast::Receiver<Event>,
    ) -> Result<()> {
        // An interrupt acknowledgment does not prove the turn ended. The
        // budget expiring permits session closure without inventing a result.
        timeout(STOP_TURN_GRACE, async {
            loop {
                {
                    let store = self.inner.store.lock().await;
                    store.ensure_committed_reads()?;
                    if store.get_agent(&agent.id)?.is_none_or(|current| {
                        current.generation != agent.generation || current.is_terminal()
                    }) || store
                        .get_turn(&agent.id, agent.generation, turn_id)?
                        .is_none_or(|turn| turn.state != TurnState::Running)
                    {
                        return Ok(());
                    }
                }
                loop {
                    match events.recv().await {
                        Ok(event)
                            if event.agent.as_deref() == Some(agent.id.as_str())
                                && event.generation == Some(agent.generation)
                                && (matches!(
                                    event.kind.as_str(),
                                    "agent.lost"
                                        | "agent.failed"
                                        | "agent.stopped"
                                        | "session.ended"
                                ) || (matches!(
                                    event.kind.as_str(),
                                    "turn.completed" | "turn.unknown"
                                ) && event
                                    .data
                                    .get("turn_id")
                                    .and_then(Value::as_str)
                                    == Some(turn_id))) =>
                        {
                            break;
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => break,
                        Err(broadcast::error::RecvError::Closed) => return Ok(()),
                    }
                }
            }
        })
        .await
        .unwrap_or(Ok(()))
    }

    /// Applied summary for a generation with no owned runtime and committed
    /// process/source exit proof. This also closes the race where the plugin
    /// disappears after the initial check but before Stop reaches its actor.
    async fn terminal_stop_noop_summary(
        &self,
        id: &str,
        agent: &Agent,
        dispatched: &Command,
    ) -> Option<Value> {
        if dispatched.verb != "stop"
            || dispatched.id != id
            || dispatched.target.as_deref() != Some(agent.id.as_str())
            || dispatched.generation != Some(agent.generation)
            || dispatched.state != CommandState::Dispatched
            || agent.observe_only
        {
            return None;
        }
        if self
            .inner
            .plugin_host
            .controls_generation(&agent.id, agent.generation)
        {
            return None;
        }
        let store = timeout(Duration::from_secs(2), self.inner.store.lock())
            .await
            .ok()?;
        let current = match store.get_agent(&agent.id) {
            Ok(Some(current)) => current,
            _ => return None,
        };
        if Some(current.generation) != dispatched.generation
            || current.generation != agent.generation
            || current.observe_only
        {
            return None;
        }
        match store.get_command(id) {
            Ok(Some(command))
                if command.verb == "stop"
                    && command.state == CommandState::Dispatched
                    && command.target.as_deref() == Some(agent.id.as_str())
                    && command.generation == Some(agent.generation) => {}
            _ => return None,
        }
        let proof = store.owned_exit_proof(&agent.id, agent.generation).ok()?;
        let failed_basis = store
            .failed_generation_exit_basis(&agent.id, agent.generation)
            .ok()?;
        if !proof.is_complete() && failed_basis.is_none() {
            return None;
        }
        Some(json!({
            "state": "applied",
            "stop_basis": failed_basis.as_deref().unwrap_or("owned_process_exit"),
            "process_custody_exit_proven": proof.process_custody_exited,
            "native_source_drain_proven": proof.native_source_drained,
            "native_session_end_observed": false,
            "native_stop_reason": "native_session_end_unobserved",
        }))
    }

    /// Detach an observer through the owned plugin and settle the validated
    /// outcome.
    pub(super) async fn execute_detach_command(
        &self,
        id: &str,
        agent: &Agent,
        dispatched: Command,
    ) {
        match self
            .inner
            .plugin_host
            .detach_observer(agent, dispatched.clone())
            .await
        {
            Ok(value) => {
                match validate_observer_command_result(value, agent, &dispatched, "detached") {
                    Ok(outcome) => {
                        self.settle_observer(id, outcome, ObserverAction::Detach)
                            .await;
                    }
                    Err(error) => {
                        self.settle_plugin_error(id, &error).await;
                    }
                }
            }
            Err(error) => {
                self.settle_plugin_error(id, &error).await;
            }
        }
    }
}

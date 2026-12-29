//! TaskAttempt commands over the existing Muse session and event stream.

use super::*;
use eliot_core::api::{TaskTurnAction, TaskTurnCommand, TaskTurnControlState};
use eliot_core::{CommandScope, TaskAttemptInitialSendParams};

pub(super) struct TaskSession {
    pub(super) scope: CommandScope,
}

impl TaskSession {
    pub(super) fn new(scope: CommandScope) -> Self {
        Self { scope }
    }

    // A late live start and a view repair advance the same input binding.
    // Keep the original Runtime scope intact across definition edits.
    // The scope that authorizes a turn control is the scope that retains
    // its receipt: the live input's recorded scope once its turn started,
    // else the original Runtime scope.
    fn live_input_scope(&self, session: &AgentSession) -> CommandScope {
        session
            .events
            .status()
            .input
            .filter(|input| input.turn_id.is_some())
            .and_then(|input| input.input_scope)
            .unwrap_or_else(|| self.scope.clone())
    }

    fn require_attempt(&self, scope: &CommandScope, session: &AgentSession) -> Result<()> {
        self.require_attempt_identity(scope)?;
        if scope.rev != self.live_input_scope(session).rev {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task command differs from its authorized Attempt revision",
            ));
        }
        Ok(())
    }

    pub(super) fn require_attempt_identity(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if scope.execution_scope() != self.scope.execution_scope() {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task command differs from its authorized Attempt",
            ));
        }
        Ok(())
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct InitialReadback {
    scope: CommandScope,
    op_id: String,
    previous_turn_id: String,
}

impl MusePlugin {
    pub(super) async fn task_dispatch(
        &mut self,
        method: &str,
        raw: &Value,
        deadline: Instant,
    ) -> Result<Value> {
        if self.task.is_none() {
            return if method.ends_with("readback") {
                Ok(Value::Null)
            } else {
                Err(Error::new(
                    ErrorCode::BadState,
                    "Muse Task has no retained native session",
                ))
            };
        };

        match method {
            "task.start_readback" => {
                let scope: CommandScope = decode(raw, "invalid Muse Task start readback")?;
                scope.validate()?;
                self.runtime_start_readback(&json!(Binding::from(&scope)))
            }
            "task.input_ready" => self.task_input_ready(raw, deadline).await,
            "task.initial_send" => self.send_task_initial(raw, deadline).await,
            "task.initial_readback" => self.read_task_initial(raw, deadline).await,
            "task.turn_control" => self.control_task_turn(raw, deadline).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Muse Task operation is unsupported",
            )),
        }
    }

    /// Prove that the retained native Task turn is still the exact idle
    /// boundary before the daemon reserves a correction input.
    async fn task_input_ready(&self, raw: &Value, deadline: Instant) -> Result<Value> {
        let scope: CommandScope = decode(raw, "invalid Muse Task input readiness scope")?;
        scope.validate()?;
        let task = self.task.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Muse Task has no retained native session",
            )
        })?;
        task.require_attempt_identity(&scope)?;
        let Some(session) = self.session.as_ref() else {
            return Ok(json!({"ready": false}));
        };
        if scope.rev <= task.live_input_scope(session).rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Muse Task input readiness requires a newer Attempt revision",
            ));
        }
        if session.phase != SessionPhase::Ready {
            return Ok(json!({"ready": false}));
        }
        let Some(session_id) = session.session_id.as_deref().filter(|id| {
            self.start_response
                .as_ref()
                .is_some_and(|start| start["native_ref"] == *id)
        }) else {
            return Ok(json!({"ready": false}));
        };
        if !session_read_proves_owned_idle(&session.native_client, session_id, deadline).await {
            return Ok(json!({"ready": false}));
        }
        session.events.require_task_source_settled().await?;
        let status = session.events.status();
        if status.active_turn_id.is_some()
            || status.send_queued
            || status.source_unknown
            || status.batch_unknown
            || status.view_unavailable
        {
            return Ok(json!({"ready": false}));
        }
        Ok(json!({"ready": true}))
    }

    async fn send_task_initial(&mut self, raw: &Value, deadline: Instant) -> Result<Value> {
        let request: TaskAttemptInitialSendParams = decode(raw, "invalid Muse Task input")?;
        request.validate()?;
        let task = self.task.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Muse Task has no retained native session",
            )
        })?;
        task.require_attempt_identity(&request.scope)?;
        if request.config.effort_override.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Muse Task effort overrides require a qualified per-turn profile binding",
            ));
        }
        let session = self.session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "Muse Task session is not retained",
            )
        })?;
        let events = &session.events;
        let operation_id = events.task_input_operation(&request.scope, raw).await?;
        if request
            .next_turn_op_id
            .as_ref()
            .is_some_and(|op| op != &operation_id)
            || request
                .corrections
                .as_ref()
                .is_some_and(|input| input.operation_id != operation_id)
        {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Muse input differs from its journaled operation",
            ));
        }
        let status = events.status();
        if let Some(input) = status
            .input
            .as_ref()
            .filter(|input| input.command_id == operation_id)
        {
            return session
                .read_input(input, deadline)
                .await?
                .map(|turn| json!({"turn_id":turn}))
                .ok_or_else(|| {
                    Error::new(ErrorCode::Unknown, "Muse input outcome remains unresolved")
                });
        }
        let revision = task.live_input_scope(session).rev;
        if request.scope.rev < revision
            || (request.scope.rev > revision && request.corrections.is_none())
        {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Muse Task input differs from the authorized revision",
            ));
        }
        let prior_turn = status
            .input
            .as_ref()
            .and_then(|input| input.turn_id.as_ref());
        if session.phase != SessionPhase::Ready
            || status.active_turn_id.is_some()
            || status.send_queued
            || status.source_unknown
            || status.batch_unknown
            || status.view_unavailable
            || request.previous_turn_id.as_ref() != prior_turn
            || self
                .start_response
                .as_ref()
                .is_none_or(|start| start["native_ref"].as_str() != session.session_id.as_deref())
            || events.require_task_source_settled().await.is_err()
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Muse Task input requires the settled, exact native boundary",
            ));
        }
        let cli = std::env::current_exe().map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "Muse Task could not locate the scoped Swarm CLI",
            )
        })?;
        let text = format!(
            "{}\n\nUse the Attempt-scoped Swarm CLI at `{}` for Task operations such as `task done`, `task note`, and `task blocked`. For methods without a CLI subcommand, run the same executable as `mcp --require-attempt` and use `swarm_search` or `swarm_run` over stdio.",
            request.text,
            eliot_core::display_path(&cli.to_string_lossy())
        );
        events.start_task_turn_clock()?;
        let command = AgentCommandParams {
            agent_id: session.agent_id.clone(),
            generation: session.generation,
            command_id: operation_id,
            verb: AgentCommandVerb::Send,
            owner_control: false,
            args: json!({"text": text}),
            turn_id: None,
            request_id: None,
            context: Vec::new(),
            model_override: None,
            effort_override: None,
            config_revision: None,
        };
        let result = self.send_command(command, Some(request), deadline).await?;
        match result["state"].as_str() {
            Some("applied") => Ok(json!({"turn_id": result["turn_id"]})),
            Some("rejected") => Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Muse rejected the Task input before starting a turn",
            )),
            _ => Err(Error::new(
                ErrorCode::Unknown,
                "Muse Task input has no confirmed turn start",
            )),
        }
    }

    async fn read_task_initial(&mut self, raw: &Value, deadline: Instant) -> Result<Value> {
        let request: InitialReadback = decode(raw, "invalid Muse Task input readback")?;
        let Some(task) = &self.task else {
            return Ok(Value::Null);
        };
        task.require_attempt_identity(&request.scope)?;
        eliot_core::validate_command_id(&request.op_id)?;
        if request.previous_turn_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Muse Task readback requires a previous turn ID",
            ));
        }
        let Some(session) = &self.session else {
            return Ok(Value::Null);
        };
        let Some(input) = session.events.status().input.filter(|input| {
            input.command_id == request.op_id
                && input.input_scope.as_ref() == Some(&request.scope)
                && input.previous_turn_id.as_ref() == Some(&request.previous_turn_id)
        }) else {
            return Ok(Value::Null);
        };
        let Some(turn) = session.read_input(&input, deadline).await? else {
            return Ok(Value::Null);
        };
        Ok(json!({"turn_id":turn}))
    }

    async fn control_task_turn(&mut self, raw: &Value, _deadline: Instant) -> Result<Value> {
        let command: TaskTurnCommand = decode(raw, "invalid Muse Task turn control")?;
        command.validate()?;
        let task = self.task.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Muse Task has no retained native session",
            )
        })?;
        if command.runtime_id != task.scope.op_id {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task turn control names a different Runtime",
            ));
        }
        // RuntimeEffect already fenced the original control. The journal
        // owns its receipt, including readback after a lost plugin response.
        let session = self.session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Muse Task session is not retained",
            )
        })?;
        task.require_attempt(&command.scope, session)?;
        // The scope that authorizes this control retains its receipt: clone
        // it, with the other session facts the native commands need, before
        // those commands borrow the plugin mutably.
        let live_scope = task.live_input_scope(session);
        let events = session.events.clone();
        let agent_id = session.agent_id.clone();
        let generation = session.generation;
        let phase = session.phase;
        let session_id = session.session_id.clone();
        // A Task steer runs the same native turn/steer as a chat steer:
        // the exact expected turn is sent once. Every proven non-admission
        // settles Unsupported, like a Codex inactive turn, so the Store
        // keeps the Owner text for the next eligible input instead of
        // dropping it; only an unproven outcome stays Unknown.
        let state = if let TaskTurnAction::Steer { text } = &command.action {
            match self
                .steer_command(AgentCommandParams {
                    agent_id,
                    generation,
                    command_id: command.scope.op_id.clone(),
                    verb: AgentCommandVerb::Steer,
                    owner_control: false,
                    args: json!({"text": text}),
                    turn_id: Some(command.turn_id.clone()),
                    request_id: None,
                    context: Vec::new(),
                    model_override: None,
                    effort_override: None,
                    config_revision: None,
                })
                .await
            {
                Ok(result) => match result["state"].as_str() {
                    // Task Store joins this admission receipt with the exact terminal.
                    Some("applied") => TaskTurnControlState::Applied,
                    Some("rejected") => TaskTurnControlState::Unsupported,
                    // Proven unsent before any native write (turn-gate or
                    // encode failure): undispatched answers carry
                    // absorbed=false, while every post-send unknown leaves
                    // it null. Queueing is safe either way the turn went,
                    // since the native side never received the text.
                    _ if result["absorbed"].as_bool() == Some(false) => {
                        TaskTurnControlState::Unsupported
                    }
                    _ => TaskTurnControlState::Unknown,
                },
                // Proven before any native write, like the Codex Task path:
                // nothing was sent. A credential stays refused so the text
                // is not queued for the next input.
                Err(error) if error.code == ErrorCode::SecretInPayload => {
                    TaskTurnControlState::Refused
                }
                Err(error) => return Err(error),
            }
        } else if phase != SessionPhase::Ready {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Muse Task session is not ready",
            ));
        } else if !events.check_turn(&command.turn_id).await? {
            TaskTurnControlState::Refused
        } else {
            let session_id = session_id.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse Task native session ID is unresolved",
                )
            })?;
            let source = self.runtime_source().await?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse Task journal is unavailable",
                )
            })?;
            // Restore verifies the shared interrupt subject in this vocabulary.
            let params = json!({"threadId": session_id, "turnId": command.turn_id});
            if !source
                .journal
                .begin_task_interrupt(command.scope.op_id.clone(), command.scope.rev, &params)
                .await?
            {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Muse Task interrupt was already journaled. Read back the original operation.",
                ));
            }
            let result = self
                .interrupt_command(AgentCommandParams {
                    agent_id,
                    generation,
                    command_id: command.scope.op_id.clone(),
                    verb: AgentCommandVerb::Interrupt,
                    owner_control: false,
                    args: Value::Null,
                    turn_id: Some(command.turn_id.clone()),
                    request_id: None,
                    context: Vec::new(),
                    model_override: None,
                    effort_override: None,
                    config_revision: None,
                })
                .await?;
            match result["state"].as_str() {
                // Task Store joins this admission receipt with the exact terminal.
                Some("acknowledged") => TaskTurnControlState::Applied,
                Some("rejected") => TaskTurnControlState::Refused,
                _ => TaskTurnControlState::Unknown,
            }
        };
        eliot_plugin::peer::task_source::control_receipt(command, state, async |event| {
            events
                .retain_task_event(&live_scope, &event.kind, event.native_id, event.data)
                .await
        })
        .await
    }
}

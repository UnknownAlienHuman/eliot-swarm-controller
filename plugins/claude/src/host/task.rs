//! Task RPCs over the same Claude session, actor and native control stream.
use super::*;
use eliot_core::{
    CommandScope, TaskAttemptInitialSendParams,
    api::{TaskTurnAction, TaskTurnCommand, TaskTurnControlReceipt, TaskTurnControlState},
};

fn reporting_instruction(role: Option<eliot_core::AttemptRole>) -> &'static str {
    use eliot_core::AttemptRole;
    match role {
        Some(AttemptRole::Executor) => {
            "Use the managed eliot-swarm MCP tool swarm_run to submit task.done with rev and text for the revision you worked on, or task.blocked with the reason. Keep the receipt and operation ID."
        }
        Some(AttemptRole::Reviewer) => {
            "Use eliot-swarm MCP swarm_run to submit task.verdict with kind=review, the exact assigned subject, verdict=accept or reject, and evidence. Keep the receipt and operation ID."
        }
        _ => {
            "Use eliot-swarm MCP swarm_run to submit the result required by your assigned role. Keep the receipt and operation ID."
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct InputReadback {
    scope: CommandScope,
    op_id: String,
    previous_turn_id: String,
}

impl ClaudePlugin {
    pub(super) fn start_readback(&self, request: &RpcRequest) -> Result<Value> {
        let binding = if request.method == "task.start_readback" {
            let scope: CommandScope = decode(&request.params, "Invalid Claude Task readback")?;
            scope.validate()?;
            Binding::from(&scope)
        } else {
            decode(&request.params, "Invalid Claude Runtime readback")?
        };
        if self.runtime.as_ref().map(|(bound, _)| bound) != Some(&binding) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Claude readback names another Runtime",
            ));
        }
        let (Some(session), Some(init), Some(start)) =
            (&self.session, &self.initialized, &self.start_response)
        else {
            return Ok(Value::Null);
        };
        if session.phase == SessionPhase::Stopped {
            return Ok(Value::Null);
        }
        Ok(json!({
            "native_scope": start["native_scope"], "native_ref": start["native_ref"],
            "instance_dir": init.instance_dir, "manifest": claude_manifest().with_protocol(init.protocol),
        }))
    }

    pub(super) async fn task_dispatch(&mut self, request: &RpcRequest) -> Result<Value> {
        let Some(session) = &self.session else {
            return Err(Error::new(
                ErrorCode::BadState,
                "Claude Task session is not retained",
            ));
        };
        let task = session
            .task
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::ScopeMismatch, "Claude session is not a Task"))?;
        let raw = &request.params;
        let status = session.events.status();
        let revision = status
            .task_input
            .as_ref()
            .map_or(task.scope.rev, |input| input.scope.rev);
        match request.method.as_str() {
            "task.initial_readback" => {
                let read: InputReadback = decode(raw, "Invalid Claude input readback")?;
                task.check_scope(&read.scope)?;
                if status.task_input.as_ref().is_some_and(|input| {
                    input.scope == read.scope
                        && input.previous_turn_id.as_deref() == Some(&read.previous_turn_id)
                }) && let Some(turn) = status.turn_for(&read.op_id)
                {
                    return Ok(json!({"turn_id": turn}));
                }
                Ok(Value::Null)
            }
            "task.initial_send" => {
                let input: TaskAttemptInitialSendParams = decode(raw, "Invalid Claude Task input")?;
                input.validate()?;
                task.check_scope(&input.scope)?;
                let op = task
                    .publisher
                    .journal
                    .task_input_operation(&input.scope, raw)
                    .await?;
                if input.next_turn_op_id.as_ref().is_some_and(|id| id != &op)
                    || input
                        .corrections
                        .as_ref()
                        .is_some_and(|c| c.operation_id != op)
                {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Claude input differs from its journaled operation",
                    ));
                }
                if let Some(turn) = status.turn_for(&op) {
                    return Ok(json!({"turn_id":turn}));
                }
                if input.config.effort_override.is_some() {
                    return Err(Error::new(
                        ErrorCode::Unsupported,
                        "Claude effort is fixed at launch",
                    ));
                }
                if input.scope.rev < revision
                    || (input.scope.rev > revision && input.corrections.is_none())
                {
                    return Err(Error::new(
                        ErrorCode::StaleRevision,
                        "Claude input names another revision",
                    ));
                }
                if check_send_ready(session).is_err()
                    || status.source_unknown
                    || status.batch_unknown
                    || status.active_turn_id.is_some()
                    || status.native_drained
                    || status
                        .last_turn
                        .as_ref()
                        .is_some_and(|last| !last.terminal || last.write_pending)
                    || input.previous_turn_id.as_ref()
                        != status.last_turn.as_ref().map(|last| &last.turn_id)
                    || task.publisher.require_settled("Claude").await.is_err()
                {
                    return Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Claude Task input requires a settled native turn boundary",
                    ));
                }
                let text = std::iter::once(input.text)
                    .chain(input.correction_texts)
                    .chain([reporting_instruction(task.role).to_owned()])
                    .collect::<Vec<_>>()
                    .join("\n\n");
                if text.len() > MAX_TEXT_BYTES {
                    return Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Claude Task input exceeds 512 KiB",
                    ));
                }
                let binding = events::TaskInput {
                    scope: input.scope,
                    previous_turn_id: input.previous_turn_id,
                    corrections: input.corrections,
                };
                let result = dispatch_send(session, &op, text, Vec::new(), Some(binding)).await?;
                match result["state"].as_str() {
                    Some("applied") => Ok(json!({"turn_id":result["turn_id"]})),
                    Some("rejected") => Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Claude Task input was rejected before dispatch",
                    )),
                    _ => Err(Error::new(
                        ErrorCode::Unknown,
                        "Claude Task input has no confirmed native turn",
                    )),
                }
            }
            "task.turn_control" => {
                let command: TaskTurnCommand = decode(raw, "Invalid Claude Task control")?;
                command.validate()?;
                task.check_scope(&command.scope)?;
                if command.runtime_id != task.scope.op_id || command.scope.rev != revision {
                    return Err(Error::new(
                        ErrorCode::ScopeMismatch,
                        "Claude control names another Runtime or revision",
                    ));
                }
                let state = match command.action {
                    TaskTurnAction::Steer { .. } => TaskTurnControlState::Unsupported,
                    TaskTurnAction::Interrupt => {
                        self.task_interrupt(&task, &command.scope, &command.turn_id)
                            .await?
                    }
                };
                let receipt = TaskTurnControlReceipt {
                    scope: command.scope,
                    turn_id: command.turn_id,
                    state,
                    terminal_outcome: None,
                };
                if state != TaskTurnControlState::Unknown {
                    task.retain(
                        "turn.notice",
                        receipt.native_id(),
                        receipt.source_data()?,
                        None,
                    )
                    .await?;
                }
                Ok(json!(receipt))
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Unsupported Claude Task operation",
            )),
        }
    }

    async fn task_interrupt(
        &mut self,
        task: &events::TaskSource,
        scope: &CommandScope,
        turn: &str,
    ) -> Result<TaskTurnControlState> {
        let session = self
            .session
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Claude Task session is missing"))?;
        if session.events.turn_interrupt_status(turn).await?.is_none() {
            return Ok(TaskTurnControlState::Refused);
        }
        let subject = json!({"threadId":session.session_id, "turnId":turn});
        if !task
            .publisher
            .journal
            .begin_task_interrupt(scope.op_id.clone(), scope.rev, &subject)
            .await?
        {
            return Ok(TaskTurnControlState::Unknown);
        }
        let result = self
            .interrupt_command(AgentCommandParams {
                agent_id: scope.task.clone(),
                generation: scope.r#gen,
                command_id: scope.op_id.clone(),
                verb: AgentCommandVerb::Interrupt,
                owner_control: false,
                args: Value::Null,
                turn_id: Some(turn.to_owned()),
                request_id: None,
                context: Vec::new(),
                model_override: None,
                effort_override: None,
                config_revision: None,
            })
            .await?;
        Ok(match result["state"].as_str() {
            Some("acknowledged") => TaskTurnControlState::Applied,
            Some("rejected") => TaskTurnControlState::Refused,
            _ => TaskTurnControlState::Unknown,
        })
    }

    pub(super) async fn shutdown(&mut self, raw: &Value) -> Result<Value> {
        if let Some((binding, _)) = &self.runtime
            && matches!(binding.scope, ExecutionScope::TaskAttempt { .. })
        {
            let scope: CommandScope = decode(raw, "Invalid Claude Task Stop")?;
            scope.validate()?;
            if scope.execution_scope() != binding.scope {
                return Err(Error::new(
                    ErrorCode::ScopeMismatch,
                    "Claude Stop names another Attempt",
                ));
            }
            if let Some(session) = &self.session
                && let Some(task) = session.task.clone()
                && let Some(turn) = session.events.status().active_turn_id
            {
                task.retain(
                    "turn.notice",
                    scope.op_id.clone(),
                    json!({"code":"task_shutdown_interrupt","turn_id":turn,"stop":scope}),
                    None,
                )
                .await?;
                let deadline = Instant::now() + SEND_TIMEOUT;
                self.task_interrupt(&task, &scope, &turn).await?;
                if let Some(session) = &self.session
                    && !session.events.wait_for_terminal(&turn, deadline).await
                {
                    self.shutdown_paths(false).await?;
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Claude Task Stop could not prove the captured turn terminal",
                    ));
                }
            }
        }
        self.shutdown_paths(false).await
    }
}

impl EventStatus {
    fn turn_for(&self, op: &str) -> Option<&str> {
        if self.failure.is_some() || self.source_unknown {
            return None;
        }
        if self.active_command_id.as_deref() == Some(op) {
            return self.active_turn_id.as_deref();
        }
        self.last_turn
            .as_ref()
            .filter(|last| last.command_id.as_deref() == Some(op))
            .map(|last| last.turn_id.as_str())
    }
}

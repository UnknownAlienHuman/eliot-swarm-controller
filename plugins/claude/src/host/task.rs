//! Task RPCs use the same input and interrupt paths as Agent turns.
use super::*;
use crate::events::TaskInput;
use eliot_core::{
    CommandScope, TaskAttemptInitialSendParams,
    api::{TaskTurnAction, TaskTurnCommand, TaskTurnControlState},
};
use eliot_plugin::peer::task_source;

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

impl Session {
    pub(super) async fn task_dispatch(
        &mut self,
        r: &RpcRequest,
        reply: Reply,
    ) -> Result<Option<Value>> {
        let e = &mut self.events;
        let task = e
            .task
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::ScopeMismatch, "Not a Claude Task"))?;
        let raw = &r.params;
        let rev = e
            .task_input
            .as_ref()
            .map_or(task.scope.rev, |i| i.scope.rev);
        match r.method.as_str() {
            "task.initial_readback" => {
                let read: InputReadback = decode(raw, "Invalid Claude input binding")?;
                task.check_scope(&read.scope)?;
                let turn = e
                    .turn
                    .as_ref()
                    .filter(|t| t.command.as_ref() == Some(&read.op_id))
                    .map(|t| t.id.as_str())
                    .or_else(|| {
                        e.last["turn_id"]
                            .as_str()
                            .filter(|_| e.last["command_id"] == read.op_id)
                    });
                if e.task_input.as_ref().is_some_and(|i| {
                    i.scope == read.scope
                        && i.previous_turn_id.as_ref() == Some(&read.previous_turn_id)
                }) && let Some(id) = turn
                {
                    return Ok(Some(json!({"turn_id":id})));
                }
                Ok(Some(Value::Null))
            }
            "task.initial_send" => {
                let input: TaskAttemptInitialSendParams = decode(raw, "Invalid Claude Task input")?;
                input.validate()?;
                task.check_scope(&input.scope)?;
                if input.config.effort_override.is_some() {
                    return Err(Error::new(
                        ErrorCode::Unsupported,
                        "Claude effort is fixed at launch",
                    ));
                }
                if input.scope.rev < rev || (input.scope.rev > rev && input.corrections.is_none()) {
                    return Err(Error::new(
                        ErrorCode::StaleRevision,
                        "Wrong Claude Task revision",
                    ));
                }
                if !e.idle() || input.previous_turn_id.as_deref() != e.last["turn_id"].as_str() {
                    return Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Claude Task is not at the requested turn boundary",
                    ));
                }
                task.publisher.require_settled("Claude").await?;
                let op = task
                    .publisher
                    .journal
                    .task_input_operation(&input.scope, raw)
                    .await?;
                let text = std::iter::once(input.text)
                    .chain(input.correction_texts)
                    .chain([reporting_instruction(task.role).to_owned()])
                    .collect::<Vec<_>>()
                    .join("\n\n");
                if text.len() > eliot_plugin::MAX_TEXT_BYTES {
                    return Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Claude Task input exceeds 512 KiB",
                    ));
                }
                let binding = TaskInput {
                    scope: input.scope,
                    previous_turn_id: input.previous_turn_id,
                    corrections: input.corrections,
                };
                e.send(op, text, false, Some(binding), reply).await
            }
            _ => {
                let command: TaskTurnCommand = decode(raw, "Invalid Claude Task control")?;
                command.validate()?;
                task.check_scope(&command.scope)?;
                if command.runtime_id != task.scope.op_id || command.scope.rev != rev {
                    return Err(Error::new(
                        ErrorCode::ScopeMismatch,
                        "Wrong Claude Runtime or revision",
                    ));
                }
                let state = match command.action {
                    TaskTurnAction::Steer { .. } => TaskTurnControlState::Unsupported,
                    TaskTurnAction::Interrupt => {
                        self.task_interrupt(&command.scope, &command.turn_id)
                            .await?
                    }
                };
                task_source::control_receipt(command, state, async |event| {
                    task.retain(&event.kind, event.native_id, event.data, None)
                        .await
                })
                .await
                .map(Some)
            }
        }
    }

    async fn task_interrupt(
        &mut self,
        scope: &CommandScope,
        turn: &str,
    ) -> Result<TaskTurnControlState> {
        let e = &mut self.events;
        if e.turn.as_ref().is_none_or(|t| t.id != turn) {
            return Ok(TaskTurnControlState::Refused);
        }
        let subject = json!({"threadId":e.id,"turnId":turn});
        if !e
            .task
            .as_ref()
            .unwrap()
            .publisher
            .journal
            .begin_task_interrupt(scope.op_id.clone(), scope.rev, &subject)
            .await?
        {
            return Ok(TaskTurnControlState::Interrupted);
        }
        Ok(match e.interrupt(turn).await {
            Ok(_) => TaskTurnControlState::Applied,
            Err(err) if session::native_no_write(err.code.as_str()) => {
                TaskTurnControlState::Refused
            }
            Err(_) => TaskTurnControlState::Interrupted,
        })
    }

    pub(super) async fn stop_task(&mut self, scope: &CommandScope) -> Result<()> {
        let Some(turn) = self.events.turn.as_ref().map(|t| t.id.clone()) else {
            return Ok(());
        };
        let notice = task_source::shutdown_interrupt(scope, &turn);
        self.events
            .task
            .as_ref()
            .unwrap()
            .retain(&notice.kind, notice.native_id, notice.data, None)
            .await?;
        self.task_interrupt(scope, &turn).await?;
        let until = deadline();
        while self.events.turn.is_some() {
            let Ok(Some(frame)) = tokio::time::timeout_at(until, self.native.frames.recv()).await
            else {
                self.close(true).await?;
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Claude stopped without a terminal result",
                ));
            };
            self.events.handle(frame).await?;
        }
        Ok(())
    }
}

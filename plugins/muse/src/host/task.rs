//! TaskAttempt commands over the existing Muse session and event stream.

use super::*;
use eliot_core::api::{
    TaskTurnAction, TaskTurnCommand, TaskTurnControlReceipt, TaskTurnControlState,
};
use eliot_core::{
    CommandScope, TaskAttemptInitialSendParams, TaskInputCorrections, TaskRevisionAck,
    TaskRevisionChangedParams, task_revision_digest,
};
use std::{collections::HashMap, io::Read as _, path::PathBuf};

#[derive(Clone)]
pub(super) struct TaskSession {
    pub(super) scope: CommandScope,
    pub(super) workspace: PathBuf,
    pub(super) native_scope: Option<String>,
    pub(super) native_ref: Option<String>,
    pub(super) initial: Option<InitialTurn>,
    continuation: Option<InitialTurn>,
    inputs: HashMap<String, InitialTurn>,
    pub(super) control: Option<TaskTurnControlReceipt>,
    pub(super) revision: Option<TaskRevisionAck>,
}

#[derive(Clone)]
pub(super) struct InitialTurn {
    pub(super) scope: CommandScope,
    pub(super) operation_id: String,
    pub(super) digest: [u8; 32],
    pub(super) turn_id: Option<String>,
    pub(super) native_command_id: String,
    previous_turn_id: Option<String>,
    pub(super) corrections: Option<TaskInputCorrections>,
}

pub(super) struct TaskInputSend<'a> {
    pub(super) input: &'a InitialTurn,
    pub(super) correction_texts: Vec<String>,
}

impl TaskSession {
    pub(super) fn new(scope: CommandScope, workspace: PathBuf) -> Self {
        Self {
            scope,
            workspace,
            native_scope: None,
            native_ref: None,
            initial: None,
            continuation: None,
            inputs: HashMap::new(),
            control: None,
            revision: None,
        }
    }

    fn input_slot(&mut self, continuation: bool) -> &mut Option<InitialTurn> {
        if continuation {
            &mut self.continuation
        } else {
            &mut self.initial
        }
    }

    pub(super) fn bind_native_session(&mut self, native_scope: String, native_ref: String) {
        self.native_scope = Some(native_scope);
        self.native_ref = Some(native_ref);
    }

    pub(super) fn require_scope(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if scope != &self.scope {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task command differs from its authorized Attempt scope",
            ));
        }
        Ok(())
    }

    pub(super) fn require_attempt(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if scope.task != self.scope.task
            || scope.r#gen != self.scope.r#gen
            || scope.attempt_id != self.scope.attempt_id
            || scope.rev != self.scope.rev
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task command differs from its authorized Attempt revision",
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
        let Some(task) = self.task.as_ref() else {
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
                task.require_scope(&scope)?;
                match (&task.native_scope, &task.native_ref) {
                    (Some(native_scope), Some(native_ref))
                        if self.session.as_ref().is_some_and(|session| {
                            session.phase == SessionPhase::Ready
                                && session.session_id.as_deref() == Some(native_ref.as_str())
                        }) =>
                    {
                        Ok(json!({
                            "native_scope": native_scope,
                            "native_ref": native_ref,
                            "instance_dir": self.initialized.as_ref().map(|i| &i.instance_dir),
                            "manifest": muse_manifest(),
                        }))
                    }
                    _ => Ok(Value::Null),
                }
            }
            "task.revision_ready" => {
                let scope: CommandScope = decode(raw, "invalid Muse Task revision readiness")?;
                task.require_scope(&scope)?;
                let Some(session) = self.session.as_mut() else {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse Task native session is not retained",
                    ));
                };
                if session.phase != SessionPhase::Ready {
                    return Ok(json!(false));
                }
                let Some(native_ref) = session.session_id.clone() else {
                    return Ok(json!(false));
                };
                let status = session.events.status();
                if status.active_turn_id.is_some()
                    || status.source_unknown
                    || status.batch_unknown
                    || status.view_unavailable
                {
                    return Ok(json!(false));
                }
                Ok(json!(
                    session_read_proves_owned_idle(&session.native_client, &native_ref, deadline,)
                        .await
                ))
            }
            "task.revision_readback" => {
                let request: TaskRevisionChangedParams =
                    decode(raw, "invalid Muse Task revision readback")?;
                request.validate()?;
                task.require_scope(&request.scope)?;
                match &task.revision {
                    Some(ack)
                        if ack.scope == request.scope
                            && ack.task_md_digest == request.task_md_digest =>
                    {
                        serde_json::to_value(ack).map_err(|_| {
                            Error::new(
                                ErrorCode::Internal,
                                "Muse Task revision receipt encoding failed",
                            )
                        })
                    }
                    _ => Ok(Value::Null),
                }
            }
            "task.revision_changed" => {
                let request: TaskRevisionChangedParams = decode(raw, "invalid Muse Task revision")?;
                request.validate()?;
                task.require_scope(&request.scope)?;
                let path = task.workspace.join(".swarm").join("task.md");
                let digest = tokio::task::spawn_blocking(move || {
                    let mut bytes = Vec::new();
                    std::fs::File::open(path)?
                        .take(eliot_core::limits::MAX_FRAME_BYTES as u64 + 1)
                        .read_to_end(&mut bytes)?;
                    Ok::<_, std::io::Error>(bytes)
                })
                .await
                .map_err(|_| Error::new(ErrorCode::Internal, "Muse Task card read did not finish"))?
                .map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse Task card could not be read",
                    )
                })?;
                if digest.len() > eliot_core::limits::MAX_FRAME_BYTES
                    || task_revision_digest(&digest) != request.task_md_digest
                {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Muse Task card differs from its authorized revision",
                    ));
                }
                let ack = TaskRevisionAck {
                    scope: request.scope,
                    task_md_digest: request.task_md_digest,
                };
                self.task.as_mut().expect("Task was checked").revision = Some(ack.clone());
                serde_json::to_value(ack).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Muse Task revision receipt encoding failed",
                    )
                })
            }
            "task.initial_send" => self.send_task_initial(raw, deadline).await,
            "task.initial_readback" => self.read_task_initial(raw, deadline).await,
            "task.turn_control" => self.control_task_turn(raw, deadline).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "Muse Task operation is unsupported",
            )),
        }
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
        task.require_attempt(&request.scope)?;
        if request.config.effort_override.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Muse Task effort overrides require a qualified per-turn profile binding",
            ));
        }
        let digest = journal::digest(raw)?;
        let continuing = request.next_turn_op_id.is_some();
        let operation_id = request
            .next_turn_op_id
            .as_deref()
            .or_else(|| {
                request
                    .corrections
                    .as_ref()
                    .map(|input| input.operation_id.as_str())
            })
            .unwrap_or(&request.scope.op_id)
            .to_owned();
        let is_correction = request.corrections.is_some();
        if is_correction {
            let previous = self
                .task
                .as_ref()
                .expect("Task was checked")
                .inputs
                .get(&operation_id)
                .cloned();
            if let Some(previous) = previous {
                if previous.digest != digest || previous.scope != request.scope {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Muse Task correction ID was reused with different content",
                    ));
                }
                let turn_id = self
                    .read_retained_task_input(previous, deadline)
                    .await?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "Muse Task correction outcome remains unresolved",
                        )
                    })?;
                self.task.as_mut().expect("Task was checked").scope = request.scope;
                return Ok(json!({"turn_id": turn_id}));
            }
        }
        let previous = if continuing {
            &task.continuation
        } else {
            &task.initial
        };
        if !is_correction && let Some(previous) = previous {
            if previous.operation_id == operation_id {
                if previous.digest != digest {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "Muse Task input differs from its retained original operation",
                    ));
                }
                return self
                    .read_retained_task_input(previous.clone(), deadline)
                    .await?
                    .map(|turn_id| json!({"turn_id":turn_id}))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "Muse Task input outcome remains unresolved",
                        )
                    });
            }
            if !continuing
                || previous.turn_id.is_none()
                || previous.turn_id != request.previous_turn_id
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Muse Task input does not follow its retained native turn",
                ));
            }
        }
        if request.scope.rev < self.task.as_ref().expect("Task was checked").scope.rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Muse Task input revision is older than the acknowledged revision",
            ));
        }
        let (agent_id, generation, events) = {
            let session = self.session.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse Task session is not retained",
                )
            })?;
            session.events.require_task_source_settled().await?;
            let status = session.events.status();
            let prior_turn = session
                .current_turn
                .as_ref()
                .map(|(_, turn_id)| turn_id.as_str());
            if session.phase != SessionPhase::Ready
                || status.active_turn_id.is_some()
                || status.source_unknown
                || status.batch_unknown
                || status.view_unavailable
                || request.previous_turn_id.as_deref() != prior_turn
            {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Muse Task session has not proved an idle native boundary",
                ));
            }
            (
                session.agent_id.clone(),
                session.generation,
                session.events.clone(),
            )
        };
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
        let input = InitialTurn {
            scope: request.scope.clone(),
            operation_id: operation_id.to_owned(),
            digest,
            turn_id: None,
            native_command_id: new_command_id(),
            previous_turn_id: request.previous_turn_id,
            corrections: request.corrections,
        };
        if is_correction {
            self.task
                .as_mut()
                .expect("Task was checked")
                .inputs
                .insert(operation_id.clone(), input.clone());
        } else {
            *self
                .task
                .as_mut()
                .expect("Task was checked")
                .input_slot(continuing) = Some(input.clone());
        }
        let command = AgentCommandParams {
            agent_id,
            generation,
            command_id: input.operation_id.clone(),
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
        let result = self
            .send_command(
                command,
                Some(TaskInputSend {
                    input: &input,
                    correction_texts: request.correction_texts,
                }),
                deadline,
            )
            .await?;
        if result["state"] == "rejected" {
            if is_correction {
                self.task
                    .as_mut()
                    .expect("Task was checked")
                    .inputs
                    .remove(&operation_id);
            } else {
                *self
                    .task
                    .as_mut()
                    .expect("Task was checked")
                    .input_slot(continuing) = None;
            }
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Muse rejected the Task input before starting a turn",
            ));
        }
        if result["state"] != "applied" {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse Task input has no confirmed turn start",
            ));
        }
        let turn_id = result
            .get("turn_id")
            .and_then(Value::as_str)
            .filter(|turn| !turn.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "Muse Task input returned no exact native turn identity",
                )
            })?
            .to_owned();
        let task = self.task.as_mut().expect("Task was checked");
        if is_correction {
            task.inputs
                .get_mut(&operation_id)
                .expect("correction intent was retained")
                .turn_id = Some(turn_id.clone());
        } else {
            task.input_slot(continuing)
                .as_mut()
                .expect("initial intent was retained")
                .turn_id = Some(turn_id.clone());
        }
        task.scope = request.scope;
        Ok(json!({"turn_id": turn_id}))
    }

    async fn read_task_initial(&mut self, raw: &Value, deadline: Instant) -> Result<Value> {
        let request: InitialReadback = decode(raw, "invalid Muse Task input readback")?;
        let Some(task) = &self.task else {
            return Ok(Value::Null);
        };
        request.scope.validate()?;
        if request.scope.task != task.scope.task
            || request.scope.r#gen != task.scope.r#gen
            || request.scope.attempt_id != task.scope.attempt_id
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task readback names another Attempt",
            ));
        }
        eliot_core::validate_command_id(&request.op_id)?;
        if request.previous_turn_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Muse Task readback requires a previous turn ID",
            ));
        }
        let Some(input) = task
            .inputs
            .get(&request.op_id)
            .or(task.continuation.as_ref())
            .filter(|input| {
                input.operation_id == request.op_id
                    && input.scope == request.scope
                    && input.previous_turn_id.as_deref() == Some(request.previous_turn_id.as_str())
            })
            .cloned()
        else {
            return Ok(Value::Null);
        };
        Ok(self
            .read_retained_task_input(input, deadline)
            .await?
            .map_or(Value::Null, |turn_id| json!({"turn_id":turn_id})))
    }

    async fn read_retained_task_input(
        &mut self,
        input: InitialTurn,
        deadline: Instant,
    ) -> Result<Option<String>> {
        if input.turn_id.is_some() {
            return Ok(input.turn_id);
        }
        let session = self.session.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Muse Task session is not retained",
            )
        })?;
        let Some(session_id) = session.session_id.as_deref().filter(|id| {
            self.task
                .as_ref()
                .and_then(|task| task.native_ref.as_deref())
                == Some(*id)
        }) else {
            return Ok(None);
        };
        let Some(turn_id) = read_start_by_command(
            &session.native_client,
            session_id,
            &input.native_command_id,
            deadline,
        )
        .await
        else {
            return Ok(None);
        };
        if let Some(corrections) = &input.corrections {
            let next = session.events.retain_task_turn_correction(
                &input.scope,
                session_id,
                &input.operation_id,
                &turn_id,
                corrections,
            );
            tokio::time::timeout_at(deadline, next)
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::Unknown, "Muse Task correction readback expired")
                })??;
        }
        let continuing = input.previous_turn_id.is_some();
        let task = self.task.as_mut().expect("Task was checked");
        if let Some(retained) = task.inputs.get_mut(&input.operation_id) {
            retained.turn_id = Some(turn_id.clone());
        } else {
            task.input_slot(continuing)
                .as_mut()
                .expect("Task input was retained")
                .turn_id = Some(turn_id.clone());
        }
        task.scope = input.scope;
        Ok(Some(turn_id))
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
        task.require_attempt(&command.scope)?;
        if command.runtime_id != task.scope.op_id {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task turn control names a different Runtime",
            ));
        }
        if let Some(previous) = &task.control
            && previous.scope == command.scope
            && previous.turn_id == command.turn_id
        {
            return serde_json::to_value(previous).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse Task control receipt encoding failed",
                )
            });
        }
        if !matches!(command.action, TaskTurnAction::Interrupt) {
            let events = self
                .session
                .as_ref()
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse Task session is not retained",
                    )
                })?
                .events
                .clone();
            let receipt = TaskTurnControlReceipt {
                scope: command.scope,
                turn_id: command.turn_id,
                state: TaskTurnControlState::Unsupported,
                terminal_outcome: None,
            };
            events
                .retain_task_event("turn.notice", receipt.native_id(), receipt.source_data()?)
                .await?;
            self.task.as_mut().expect("Task was checked").control = Some(receipt.clone());
            return serde_json::to_value(receipt).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse Task control receipt encoding failed",
                )
            });
        }
        let (agent_id, generation, events, session_id) = {
            let session = self.session.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse Task session is not retained",
                )
            })?;
            let session_id = session.session_id.clone().ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse Task native session ID is unresolved",
                )
            })?;
            if session.phase != SessionPhase::Ready {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Muse Task session is not ready",
                ));
            }
            (
                session.agent_id.clone(),
                session.generation,
                session.events.clone(),
                session_id,
            )
        };
        if !events.check_turn(&command.turn_id).await? {
            // The turn finished before the interrupt arrived: nothing was
            // sent natively, so retain a Refused receipt (like the steer
            // branch and the other adapters) instead of stranding the
            // operation as Unknown.
            let receipt = TaskTurnControlReceipt {
                scope: command.scope,
                turn_id: command.turn_id,
                state: TaskTurnControlState::Refused,
                terminal_outcome: None,
            };
            events
                .retain_task_event("turn.notice", receipt.native_id(), receipt.source_data()?)
                .await?;
            self.task.as_mut().expect("Task was checked").control = Some(receipt.clone());
            return serde_json::to_value(receipt).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse Task control receipt encoding failed",
                )
            });
        }
        let source = self.runtime_source().await?.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Task journal is unavailable",
            )
        })?;
        // The runtime journal schema is shared across adapters: Codex's
        // {threadId, turnId} vocabulary, which update_backup verifies.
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
        let state = match result.get("state").and_then(Value::as_str) {
            Some("applied") => TaskTurnControlState::Applied,
            Some("queued") => TaskTurnControlState::Queued,
            Some("rejected") => TaskTurnControlState::Refused,
            _ => TaskTurnControlState::Unknown,
        };
        let receipt = TaskTurnControlReceipt {
            scope: command.scope,
            turn_id: command.turn_id,
            state,
            terminal_outcome: None,
        };
        if state != TaskTurnControlState::Unknown {
            events
                .retain_task_event("turn.notice", receipt.native_id(), receipt.source_data()?)
                .await?;
        }
        self.task.as_mut().expect("Task was checked").control = Some(receipt.clone());
        serde_json::to_value(receipt).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse Task control receipt encoding failed",
            )
        })
    }
}

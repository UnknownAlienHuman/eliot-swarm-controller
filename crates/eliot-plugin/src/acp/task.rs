//! Scoped Task source receipts and the ACP Task operation state.

use crate::{
    PeerClient,
    peer::{
        journal::{self, Journal},
        task_source::{self, TaskPublisher},
    },
    session::decode,
};
use eliot_core::api::{TaskTurnAction, TaskTurnCommand, TaskTurnControlState};
use eliot_core::{
    CommandScope, ErrorCode, NativeEvent, Result, SecretPolicy, TaskAttemptInitialSendParams,
    TaskNativeSession,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::{sync::watch, task::JoinHandle};

use super::vendor::error;

struct TaskScopes {
    rev: i64,
    inputs: HashMap<String, CommandScope>,
    turns: HashMap<String, CommandScope>,
}

#[derive(Clone)]
pub(crate) struct TaskSource {
    scope: CommandScope,
    scopes: Arc<Mutex<TaskScopes>>,
    publisher: TaskPublisher,
    secrets: SecretPolicy,
}

impl TaskSource {
    pub(crate) async fn open(
        scope: CommandScope,
        root: &std::path::Path,
        credential: String,
        task_credential: String,
        peer: PeerClient,
        daemon: watch::Receiver<Option<PeerClient>>,
    ) -> Result<(Self, JoinHandle<Result<()>>)> {
        let binding = crate::peer::journal::Binding::from(&scope);
        let journal = Journal::open(binding.path(root)?, binding, false)
            .await?
            .ok_or_else(|| {
                error(
                    ErrorCode::SourceIntegrity,
                    "Task Runtime journal is missing",
                )
            })?;
        let (source_publisher, publisher) = TaskPublisher::start(
            journal,
            credential.clone(),
            peer,
            daemon,
            super::host::TIMEOUT,
            super::vendor::label(),
        );
        let rev = scope.rev;
        let source = Self {
            scopes: Arc::new(Mutex::new(TaskScopes {
                rev,
                inputs: HashMap::new(),
                turns: HashMap::new(),
            })),
            scope,
            publisher: source_publisher,
            secrets: SecretPolicy::new([credential, task_credential]),
        };
        Ok((source, publisher))
    }

    pub(crate) async fn retain(
        &self,
        kind: &str,
        native_id: String,
        mut data: Value,
    ) -> Result<()> {
        task_source::redact(&self.secrets, &native_id, &mut data)?;
        let scope = self.event_scope(
            data.get("command_id").and_then(Value::as_str),
            data.get("turn_id").and_then(Value::as_str),
        )?;
        self.publisher
            .retain(
                scope,
                vec![NativeEvent {
                    kind: kind.into(),
                    native_id,
                    data,
                    ts: None,
                }],
            )
            .await
    }

    pub(crate) fn event_scope(
        &self,
        command: Option<&str>,
        turn: Option<&str>,
    ) -> Result<CommandScope> {
        if command.is_none() && turn.is_none() {
            return Ok(self.scope.clone());
        }
        let scopes = self.lock()?;
        command
            .and_then(|command| scopes.inputs.get(command))
            .or_else(|| turn.and_then(|turn| scopes.turns.get(turn)))
            .cloned()
            .ok_or_else(|| {
                error(
                    ErrorCode::SourceIntegrity,
                    "Task event has no exact input scope binding",
                )
            })
    }

    fn lock(&self) -> Result<MutexGuard<'_, TaskScopes>> {
        self.scopes
            .lock()
            .map_err(|_| error(ErrorCode::SourceIntegrity, "Task scope is unavailable"))
    }

    fn current_rev(&self) -> Result<i64> {
        Ok(self.lock()?.rev)
    }

    fn same_attempt(&self, scope: &CommandScope) -> bool {
        scope.task == self.scope.task
            && scope.r#gen == self.scope.r#gen
            && scope.attempt_id == self.scope.attempt_id
    }

    fn register_input(&self, operation_id: &str, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if !self.same_attempt(scope) {
            return Err(error(
                ErrorCode::ScopeMismatch,
                "Task input does not name this Attempt",
            ));
        }
        self.lock()?
            .inputs
            .insert(operation_id.to_owned(), scope.clone());
        Ok(())
    }

    fn confirm_turn(&self, scope: &CommandScope, operation_id: &str, turn_id: &str) -> Result<()> {
        let mut scopes = self.lock()?;
        if scope.rev < scopes.rev {
            return Err(error(
                ErrorCode::ScopeMismatch,
                "Task input revision is older than the acknowledged revision",
            ));
        }
        scopes.turns.insert(turn_id.to_owned(), scope.clone());
        scopes.inputs.insert(operation_id.to_owned(), scope.clone());
        scopes.rev = scope.rev;
        Ok(())
    }

    async fn retain_correction(
        &self,
        corrections: &eliot_core::TaskInputCorrections,
        turn_id: &str,
    ) -> Result<()> {
        let scope = self
            .lock()?
            .inputs
            .get(&corrections.operation_id)
            .cloned()
            .ok_or_else(|| {
                error(
                    ErrorCode::SourceIntegrity,
                    "correction scope was not registered",
                )
            })?;
        self.publisher
            .retain(
                scope,
                vec![task_source::correction_receipt(corrections, turn_id)],
            )
            .await
    }

    pub(crate) async fn require_settled(&self) -> Result<()> {
        self.publisher.require_settled(super::vendor::label()).await
    }
}

pub(crate) struct TaskRuntime {
    pub(crate) scope: CommandScope,
    pub(crate) native: Option<TaskNativeSession>,
    pub(crate) start_digest: [u8; 32],
    pub(crate) source: TaskSource,
    pub(crate) publisher: JoinHandle<Result<()>>,
    pub(crate) initial_send: HashMap<String, TaskSendReceipt>,
    pub(crate) current_turn: Option<String>,
    pub(crate) session: super::session::Session,
}

pub(crate) struct TaskSendReceipt {
    digest: [u8; 32],
    scope: CommandScope,
    turn_id: Option<String>,
    corrections: Option<eliot_core::TaskInputCorrections>,
}

impl Drop for TaskRuntime {
    fn drop(&mut self) {
        self.publisher.abort();
    }
}

impl TaskRuntime {
    pub(crate) fn readback(&self, scope: &CommandScope) -> Result<Value> {
        if scope != &self.scope {
            return Ok(Value::Null);
        }
        serde_json::to_value(&self.native).map_err(|_| {
            error(
                ErrorCode::Internal,
                "Task session readback could not be encoded",
            )
        })
    }

    pub(crate) async fn start_receipt(&self) -> Result<Value> {
        self.source.require_settled().await?;
        if self.native.is_none() {
            return Err(error(
                ErrorCode::Unknown,
                "Task session start outcome is unknown",
            ));
        }
        self.readback(&self.scope)
    }

    pub(crate) async fn send(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskAttemptInitialSendParams = decode(
            raw,
            &format!("invalid {} Task input", super::vendor::label()),
        )?;
        params.validate()?;
        let current_rev = self.source.current_rev()?;
        if !self.source.same_attempt(&params.scope)
            || (params.scope.rev > current_rev && params.corrections.is_none())
        {
            return Err(error(
                ErrorCode::ScopeMismatch,
                "Task input differs from its current Attempt revision",
            ));
        }
        if params.config.effort_override.is_some() {
            return Err(error(
                ErrorCode::Unsupported,
                "Task detector steer is unsupported",
            ));
        }
        let digest = journal::digest(raw)?;
        let operation_id = params
            .next_turn_op_id
            .as_deref()
            .or(params
                .corrections
                .as_ref()
                .map(|input| input.operation_id.as_str()))
            .unwrap_or(&params.scope.op_id)
            .to_owned();
        if let Some(previous) = self.initial_send.get(&operation_id) {
            if previous.digest != digest || previous.scope != params.scope {
                return Err(error(
                    ErrorCode::IdConflict,
                    "Task input ID was reused with different content",
                ));
            }
            let turn_id = match &previous.turn_id {
                Some(turn) => turn.clone(),
                None => self
                    .session
                    .task_read_turn(&operation_id)
                    .await
                    .ok_or_else(|| error(ErrorCode::Unknown, "Task input outcome is unresolved"))?,
            };
            return self.confirm_input(&operation_id, turn_id).await;
        }
        if params.scope.rev < current_rev {
            return Err(error(
                ErrorCode::StaleRevision,
                "Task input revision is older than the acknowledged revision",
            ));
        }
        self.source
            .require_settled()
            .await
            .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        if !self.session.task_is_idle().await {
            return Err(error(
                ErrorCode::NativeNotDispatched,
                "Task session is not proven idle",
            ));
        }
        if params.previous_turn_id.as_deref() != self.current_turn.as_deref() {
            return Err(error(
                ErrorCode::NativeNotDispatched,
                "Task input does not follow the exact retained turn boundary",
            ));
        }
        self.initial_send.insert(
            operation_id.clone(),
            TaskSendReceipt {
                digest,
                scope: params.scope.clone(),
                turn_id: None,
                corrections: params.corrections,
            },
        );
        self.source.register_input(&operation_id, &params.scope)?;
        let text = std::iter::once(params.text.as_str())
            .chain(params.correction_texts.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join("\n\n");
        let response = match self.session.task_send(&operation_id, &text).await {
            Ok(response) => response,
            Err(error) if error.code == ErrorCode::NativeNotDispatched => {
                self.initial_send.remove(&operation_id);
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let turn_id = response
            .get("turn_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                error(
                    ErrorCode::NativeReadback,
                    "Task input omitted its turn identity",
                )
            })?
            .to_owned();
        self.confirm_input(&operation_id, turn_id).await
    }

    async fn confirm_input(&mut self, operation_id: &str, turn_id: String) -> Result<Value> {
        let receipt = self
            .initial_send
            .get_mut(operation_id)
            .expect("send receipt was retained");
        receipt.turn_id = Some(turn_id.clone());
        if let Some(corrections) = &receipt.corrections {
            self.source.retain_correction(corrections, &turn_id).await?;
        }
        self.source
            .confirm_turn(&receipt.scope, operation_id, &turn_id)?;
        self.current_turn = Some(turn_id.clone());
        Ok(json!({"turn_id": turn_id}))
    }

    pub(crate) async fn control(&mut self, raw: &Value) -> Result<Value> {
        let command: TaskTurnCommand = decode(
            raw,
            &format!("invalid {} Task turn control", super::vendor::label()),
        )?;
        command.validate()?;
        let current_rev = self.source.current_rev()?;
        if !self.source.same_attempt(&command.scope)
            || command.scope.rev != current_rev
            || command.runtime_id != self.scope.op_id
        {
            return Err(error(
                ErrorCode::ScopeMismatch,
                "Task control names another Runtime",
            ));
        }
        let state = match command.action {
            TaskTurnAction::Steer { .. } => TaskTurnControlState::Unsupported,
            TaskTurnAction::Interrupt => {
                let operation_id = self
                    .initial_send
                    .iter()
                    .find(|(_, receipt)| receipt.turn_id.as_deref() == Some(&command.turn_id))
                    .map(|(operation_id, _)| operation_id.as_str())
                    .unwrap_or(&self.scope.op_id);
                if self.session.task_read_turn(operation_id).await.as_deref()
                    != Some(&command.turn_id)
                {
                    TaskTurnControlState::Refused
                } else {
                    match self
                        .session
                        .task_interrupt(operation_id, &command.turn_id)
                        .await
                    {
                        Ok(value)
                            if value["state"] == "applied" || value["state"] == "interrupted" =>
                        {
                            TaskTurnControlState::Applied
                        }
                        Ok(value)
                            if value["state"] == "refused" || value["state"] == "rejected" =>
                        {
                            TaskTurnControlState::Refused
                        }
                        Ok(_) => TaskTurnControlState::Interrupted,
                        Err(error) if error.code == ErrorCode::NativeRejected => {
                            TaskTurnControlState::Refused
                        }
                        Err(_) => TaskTurnControlState::Interrupted,
                    }
                }
            }
        };
        task_source::control_receipt(command, state, async |event| {
            self.source
                .retain(&event.kind, event.native_id, event.data)
                .await
        })
        .await
    }

    pub(crate) async fn initial_readback(&self, raw: &Value) -> Result<Value> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            scope: CommandScope,
            op_id: String,
            previous_turn_id: String,
        }
        let request: Request = decode(
            raw,
            &format!("invalid {} Task input readback", super::vendor::label()),
        )?;
        if request.scope != self.scope || request.op_id != self.scope.op_id {
            return Ok(Value::Null);
        }
        if let Some(turn_id) = self.session.task_read_turn(&request.op_id).await
            && (request.previous_turn_id.is_empty() || request.previous_turn_id != turn_id)
        {
            return Ok(json!({"turn_id": turn_id}));
        }
        Ok(Value::Null)
    }
}

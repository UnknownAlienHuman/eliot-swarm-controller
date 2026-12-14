//! Scoped Task source receipts and the ACP Task operation state.

use crate::{
    CommitSink, PeerClient,
    peer::{
        journal::{self, Journal},
        task_source::{self, PublicationErrors},
    },
};
use eliot_core::api::{
    TaskTurnAction, TaskTurnCommand, TaskTurnControlReceipt, TaskTurnControlState,
};
use eliot_core::{
    CommandScope, Error, ErrorCode, NativeEvent, Result, SecretPolicy,
    TaskAttemptInitialSendParams, TaskNativeSession, TaskSourceBatch,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::{sync::watch, task::JoinHandle};

#[derive(Clone)]
pub(crate) struct TaskSource {
    scope: CommandScope,
    input_scopes: Arc<Mutex<HashMap<String, CommandScope>>>,
    turn_scopes: Arc<Mutex<HashMap<String, CommandScope>>>,
    current_rev: Arc<Mutex<i64>>,
    journal: Journal,
    sink: Arc<CommitSink>,
    retained: watch::Sender<u64>,
    published: watch::Receiver<bool>,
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
                Error::new(
                    ErrorCode::SourceIntegrity,
                    format!("{} Task Runtime journal is missing", super::vendor::label()),
                )
            })?;
        let (retained, retained_rx) = watch::channel(0_u64);
        let (published, published_rx) = watch::channel(false);
        let source = Self {
            current_rev: Arc::new(Mutex::new(scope.rev)),
            scope,
            input_scopes: Arc::new(Mutex::new(HashMap::new())),
            turn_scopes: Arc::new(Mutex::new(HashMap::new())),
            journal: journal.clone(),
            sink: Arc::new(CommitSink::new(peer, credential.clone())),
            retained,
            published: published_rx,
            secrets: SecretPolicy::new([credential.clone(), task_credential]),
        };
        let publisher = tokio::spawn(task_source::publish(
            journal,
            credential,
            retained_rx,
            daemon,
            published,
            super::host::TIMEOUT,
            PublicationErrors {
                attachment_closed: super::vendor::static_text(format!(
                    "{} Runtime attachment closed",
                    super::vendor::label()
                )),
                non_task_frame: super::vendor::static_text(format!(
                    "{} Task journal contains a non-Task frame",
                    super::vendor::label()
                )),
            },
        ));
        Ok((source, publisher))
    }

    pub(crate) async fn retain(
        &self,
        kind: &str,
        native_id: String,
        mut data: Value,
    ) -> Result<()> {
        self.secrets.redact_values(&mut data);
        if self.secrets.contains_native_secret(&native_id)
            || self.secrets.contains_native_key(&data)
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                format!(
                    "{} Task source contains a secret binding",
                    super::vendor::label()
                ),
            ));
        }
        let command_scope = if let Some(command_id) = data.get("command_id").and_then(Value::as_str)
        {
            self.input_scopes
                .lock()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        format!("{} Task input scope is unavailable", super::vendor::label()),
                    )
                })?
                .get(command_id)
                .cloned()
        } else {
            None
        };
        let turn_scope = if command_scope.is_none() {
            if let Some(turn_id) = data.get("turn_id").and_then(Value::as_str) {
                self.turn_scopes
                    .lock()
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            format!("{} Task turn scope is unavailable", super::vendor::label()),
                        )
                    })?
                    .get(turn_id)
                    .cloned()
            } else {
                None
            }
        } else {
            None
        };
        let has_turn_binding = data.get("command_id").and_then(Value::as_str).is_some()
            || data.get("turn_id").and_then(Value::as_str).is_some();
        let scope = command_scope.or(turn_scope).map_or_else(
            || {
                if has_turn_binding {
                    Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        format!(
                            "{} Task event has no exact input scope binding",
                            super::vendor::label()
                        ),
                    ))
                } else {
                    Ok(self.scope.clone())
                }
            },
            Ok,
        )?;
        self.retain_scoped(scope, kind, native_id, data).await
    }

    async fn retain_scoped(
        &self,
        scope: CommandScope,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<()> {
        let batch = TaskSourceBatch {
            batch_id: eliot_core::task_revision_digest(
                format!("{}\0{native_id}", scope.op_id).as_bytes(),
            ),
            scope,
            cursor: Some(native_id.clone()),
            events: vec![NativeEvent {
                kind: kind.to_owned(),
                native_id,
                data,
                ts: None,
            }],
        };
        self.sink.retain_task(batch, &self.journal).await?;
        self.retained
            .send_modify(|sequence| *sequence = sequence.wrapping_add(1));
        Ok(())
    }

    fn register_input(&self, operation_id: &str, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if scope.task != self.scope.task
            || scope.r#gen != self.scope.r#gen
            || scope.attempt_id != self.scope.attempt_id
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                format!(
                    "{} Task input does not name this Attempt",
                    super::vendor::label()
                ),
            ));
        }
        self.input_scopes
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    format!("{} Task input scope is unavailable", super::vendor::label()),
                )
            })?
            .insert(operation_id.to_owned(), scope.clone());
        Ok(())
    }

    fn confirm_turn(&self, scope: &CommandScope, operation_id: &str, turn_id: &str) -> Result<()> {
        let mut revision = self.current_rev.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                format!("{} Task revision is unavailable", super::vendor::label()),
            )
        })?;
        if scope.rev < *revision {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                format!(
                    "{} Task input revision is older than the acknowledged revision",
                    super::vendor::label()
                ),
            ));
        }
        self.turn_scopes
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    format!("{} Task turn scope is unavailable", super::vendor::label()),
                )
            })?
            .insert(turn_id.to_owned(), scope.clone());
        self.input_scopes
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    format!("{} Task input scope is unavailable", super::vendor::label()),
                )
            })?
            .insert(operation_id.to_owned(), scope.clone());
        *revision = scope.rev;
        Ok(())
    }

    async fn retain_correction(
        &self,
        corrections: &eliot_core::TaskInputCorrections,
        turn_id: &str,
    ) -> Result<()> {
        let scope = self
            .input_scopes
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    format!("{} Task input scope is unavailable", super::vendor::label()),
                )
            })?
            .get(&corrections.operation_id)
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    format!(
                        "{} correction scope was not registered",
                        super::vendor::label()
                    ),
                )
            })?;
        self.retain_scoped(
            scope,
            "turn.notice",
            corrections.native_id(),
            json!({"code":"task_correction_receipt", "input":corrections, "turn_id":turn_id}),
        )
        .await
    }

    pub(crate) async fn require_settled(&self) -> Result<()> {
        task_source::require_settled(
            &self.journal,
            self.published.clone(),
            super::host::TIMEOUT,
            super::vendor::static_text(format!(
                "{} Task source has unacknowledged facts",
                super::vendor::label()
            )),
        )
        .await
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
        if scope == &self.scope {
            self.native
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map(|value| value.unwrap_or(Value::Null))
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        format!(
                            "{} Task session readback could not be encoded",
                            super::vendor::label()
                        ),
                    )
                })
        } else {
            Ok(Value::Null)
        }
    }

    pub(crate) async fn start_receipt(&self) -> Result<Value> {
        self.source.require_settled().await?;
        if self.native.is_none() {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "{} Task session start outcome is unknown",
                    super::vendor::label()
                ),
            ));
        }
        self.readback(&self.scope)
    }

    pub(crate) async fn send(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskAttemptInitialSendParams =
            serde_json::from_value(raw.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    format!("invalid {} Task input", super::vendor::label()),
                )
            })?;
        params.validate()?;
        let current_rev = *self.source.current_rev.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                format!("{} Task scope is unavailable", super::vendor::label()),
            )
        })?;
        if params.scope.task != self.scope.task
            || params.scope.r#gen != self.scope.r#gen
            || params.scope.attempt_id != self.scope.attempt_id
            || (params.scope.rev > current_rev && params.corrections.is_none())
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                format!(
                    "{} Task input differs from its current Attempt revision",
                    super::vendor::label()
                ),
            ));
        }
        if params.config.effort_override.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!(
                    "{} Task detector steer is unsupported",
                    super::vendor::label()
                ),
            ));
        }
        let digest = journal::digest(raw)?;
        let operation_id = params
            .next_turn_op_id
            .as_deref()
            .or_else(|| {
                params
                    .corrections
                    .as_ref()
                    .map(|input| input.operation_id.as_str())
            })
            .unwrap_or(&params.scope.op_id)
            .to_owned();
        if let Some(previous) = self.initial_send.get(&operation_id) {
            if previous.digest != digest || previous.scope != params.scope {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    format!(
                        "{} Task input ID was reused with different content",
                        super::vendor::label()
                    ),
                ));
            }
            let turn_id = match &previous.turn_id {
                Some(turn) => turn.clone(),
                None => self
                    .session
                    .task_read_turn(&operation_id)
                    .await
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            format!(
                                "{} Task input outcome is unresolved",
                                super::vendor::label()
                            ),
                        )
                    })?,
            };
            return self.confirm_input(&operation_id, turn_id).await;
        }
        if params.scope.rev < current_rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                format!(
                    "{} Task input revision is older than the acknowledged revision",
                    super::vendor::label()
                ),
            ));
        }
        self.source
            .require_settled()
            .await
            .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
        if !self.session.task_is_idle().await {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!("{} Task session is not proven idle", super::vendor::label()),
            ));
        }
        if params.previous_turn_id.as_deref() != self.current_turn.as_deref() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!(
                    "{} Task input does not follow the exact retained turn boundary",
                    super::vendor::label()
                ),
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
                Error::new(
                    ErrorCode::NativeReadback,
                    format!(
                        "{} Task input omitted its turn identity",
                        super::vendor::label()
                    ),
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
        let command: TaskTurnCommand = serde_json::from_value(raw.clone()).map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                format!("invalid {} Task turn control", super::vendor::label()),
            )
        })?;
        command.validate()?;
        let current_rev = *self.source.current_rev.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                format!("{} Task revision is unavailable", super::vendor::label()),
            )
        })?;
        if command.scope.task != self.scope.task
            || command.scope.r#gen != self.scope.r#gen
            || command.scope.attempt_id != self.scope.attempt_id
            || command.scope.rev != current_rev
            || command.runtime_id != self.scope.op_id
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                format!(
                    "{} Task control names another Runtime",
                    super::vendor::label()
                ),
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
                        Ok(_) => TaskTurnControlState::Unknown,
                        Err(error) if error.code == ErrorCode::NativeRejected => {
                            TaskTurnControlState::Refused
                        }
                        Err(_) => TaskTurnControlState::Unknown,
                    }
                }
            }
        };
        let receipt = TaskTurnControlReceipt {
            scope: command.scope,
            turn_id: command.turn_id,
            state,
            terminal_outcome: None,
        };
        if state != TaskTurnControlState::Unknown {
            self.source
                .retain("turn.notice", receipt.native_id(), receipt.source_data()?)
                .await?;
        }
        serde_json::to_value(receipt).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                format!(
                    "{} Task control receipt could not be encoded",
                    super::vendor::label()
                ),
            )
        })
    }

    pub(crate) async fn initial_readback(&self, raw: &Value) -> Result<Value> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            scope: CommandScope,
            op_id: String,
            previous_turn_id: String,
        }
        let request: Request = serde_json::from_value(raw.clone()).map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                format!("invalid {} Task input readback", super::vendor::label()),
            )
        })?;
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

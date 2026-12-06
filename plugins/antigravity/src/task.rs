//! Scoped Task source receipts and the Antigravity Task operation state.

use eliot_core::api::{
    TaskTurnAction, TaskTurnCommand, TaskTurnControlReceipt, TaskTurnControlState,
};
use eliot_core::{
    CommandScope, Error, ErrorCode, NativeEvent, Result, SecretPolicy,
    TaskAttemptInitialSendParams, TaskNativeSession, TaskRevisionAck, TaskRevisionChangedParams,
    TaskSourceBatch,
};
use eliot_plugin::{
    CommitSink, PeerClient,
    peer::journal::{self, Journal},
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::{sync::watch, task::JoinHandle, time::Instant};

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
        let binding = eliot_plugin::peer::journal::Binding::from(&scope);
        let journal = Journal::open(binding.path(root)?, binding, false)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity Task Runtime journal is missing",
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
        let publisher = tokio::spawn(publish_task_source(
            journal,
            credential,
            retained_rx,
            daemon,
            published,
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
                "Antigravity Task source contains a secret binding",
            ));
        }
        let command_scope = if let Some(command_id) = data.get("command_id").and_then(Value::as_str)
        {
            self.input_scopes
                .lock()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Antigravity Task input scope is unavailable",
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
                            "Antigravity Task turn scope is unavailable",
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
                        "Antigravity Task event has no exact input scope binding",
                    ))
                } else {
                    Ok(self.scope.clone())
                }
            },
            Ok,
        )?;
        let batch = TaskSourceBatch {
            scope: scope.clone(),
            batch_id: eliot_core::task_revision_digest(
                format!("{}\0{native_id}", scope.op_id).as_bytes(),
            ),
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
                "Antigravity Task input does not name this Attempt",
            ));
        }
        self.input_scopes
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity Task input scope is unavailable",
                )
            })?
            .insert(operation_id.to_owned(), scope.clone());
        Ok(())
    }

    fn confirm_turn(&self, scope: &CommandScope, operation_id: &str, turn_id: &str) -> Result<()> {
        let mut revision = self.current_rev.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity Task revision is unavailable",
            )
        })?;
        if scope.rev < *revision {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Antigravity Task input revision is older than the acknowledged revision",
            ));
        }
        self.turn_scopes
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity Task turn scope is unavailable",
                )
            })?
            .insert(turn_id.to_owned(), scope.clone());
        self.input_scopes
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity Task input scope is unavailable",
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
                    "Antigravity Task input scope is unavailable",
                )
            })?
            .get(&corrections.operation_id)
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity correction scope was not registered",
                )
            })?;
        let native_id = corrections.native_id();
        let event = NativeEvent {
            kind: "turn.notice".to_owned(),
            native_id: native_id.clone(),
            data: json!({"code":"task_correction_receipt", "input":corrections, "turn_id":turn_id}),
            ts: None,
        };
        let batch = TaskSourceBatch {
            scope: scope.clone(),
            batch_id: eliot_core::task_revision_digest(
                format!("{}\0{native_id}", scope.op_id).as_bytes(),
            ),
            cursor: Some(native_id),
            events: vec![event],
        };
        self.sink.retain_task(batch, &self.journal).await?;
        self.retained
            .send_modify(|sequence| *sequence = sequence.wrapping_add(1));
        Ok(())
    }

    pub(crate) async fn require_settled(&self) -> Result<()> {
        let mut published = self.published.clone();
        let until = Instant::now() + crate::host::TIMEOUT;
        loop {
            if self.journal.pending().await?.is_empty() {
                return Ok(());
            }
            if tokio::time::timeout_at(until, published.changed())
                .await
                .is_err()
                || published.has_changed().is_err()
            {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Antigravity Task source has unacknowledged facts",
                ));
            }
        }
    }
}

async fn publish_task_source(
    journal: Journal,
    credential: String,
    mut retained: watch::Receiver<u64>,
    mut daemon: watch::Receiver<Option<PeerClient>>,
    published: watch::Sender<bool>,
) -> Result<()> {
    loop {
        let client = daemon
            .wait_for(|peer| peer.as_ref().is_some_and(|peer| !peer.is_retired()))
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::TransportClosed,
                    "Antigravity Runtime attachment closed",
                )
            })?
            .clone()
            .expect("attachment checked");
        let sink = CommitSink::new(client.clone(), credential.clone());
        retained.borrow_and_update();
        let result = tokio::select! {
            biased;
            changed = daemon.changed() => {
                changed.map_err(|_| Error::new(ErrorCode::TransportClosed, "Antigravity Runtime attachment closed"))?;
                continue;
            }
            result = async {
                for (frame, digest, batch) in journal.pending().await? {
                    let journal::Batch::Task(batch) = batch else {
                        return Err(Error::new(ErrorCode::SourceIntegrity, "Antigravity Task journal contains a non-Task frame"));
                    };
                    sink.publish_retained_task(batch, frame, digest, &journal, Instant::now() + crate::host::TIMEOUT).await?;
                    published.send_modify(|value| *value = !*value);
                }
                Ok::<_, Error>(())
            } => result,
        };
        if let Err(error) = result {
            if client.is_retired()
                || matches!(
                    error.code,
                    ErrorCode::TransportClosed | ErrorCode::TransportWrite
                )
            {
                daemon.changed().await.map_err(|_| {
                    Error::new(
                        ErrorCode::TransportClosed,
                        "Antigravity Runtime attachment closed",
                    )
                })?;
                continue;
            }
            return Err(error);
        }
        tokio::select! {
            changed = daemon.changed() => {
                if changed.is_err() { return Ok(()); }
            }
            changed = retained.changed() => {
                if changed.is_err() { return Ok(()); }
            }
        }
    }
}

pub(crate) struct TaskRuntime {
    pub(crate) scope: CommandScope,
    pub(crate) native: Option<TaskNativeSession>,
    pub(crate) start_digest: [u8; 32],
    pub(crate) source: TaskSource,
    pub(crate) publisher: JoinHandle<Result<()>>,
    pub(crate) initial_send: HashMap<String, TaskSendReceipt>,
    pub(crate) revision: Option<eliot_core::TaskRevisionAck>,
    pub(crate) current_turn: Option<String>,
    pub(crate) session: crate::session::Session,
    pub(crate) workspace: std::path::PathBuf,
}

#[derive(Clone)]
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
                        "Antigravity Task session readback could not be encoded",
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
                "Antigravity Task session start outcome is unknown",
            ));
        }
        self.readback(&self.scope)
    }

    pub(crate) async fn send(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskAttemptInitialSendParams = serde_json::from_value(raw.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "invalid Antigravity Task input"))?;
        params.validate()?;
        let current_rev = *self.source.current_rev.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity Task scope is unavailable",
            )
        })?;
        if params.scope.task != self.scope.task
            || params.scope.r#gen != self.scope.r#gen
            || params.scope.attempt_id != self.scope.attempt_id
            || (params.scope.rev > current_rev && params.corrections.is_none())
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Antigravity Task input differs from its current Attempt revision",
            ));
        }
        if params.config.effort_override.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity Task detector steer is unsupported",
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
        if let Some(previous) = self.initial_send.get(&operation_id).cloned() {
            if previous.digest != digest || previous.scope != params.scope {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Antigravity Task input ID was reused with different content",
                ));
            }
            let turn_id = previous
                .turn_id
                .clone()
                .or(self.session.task_read_turn(&operation_id).await)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "Antigravity Task input outcome is unresolved",
                    )
                })?;
            self.initial_send
                .get_mut(&operation_id)
                .expect("receipt was checked")
                .turn_id = Some(turn_id.clone());
            if let Some(corrections) = &previous.corrections {
                self.source.retain_correction(corrections, &turn_id).await?;
            }
            self.source
                .confirm_turn(&previous.scope, &operation_id, &turn_id)?;
            self.current_turn = Some(turn_id.clone());
            return Ok(json!({"turn_id": turn_id}));
        }
        if params.scope.rev < current_rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Antigravity Task input revision is older than the acknowledged revision",
            ));
        }
        self.source.require_settled().await?;
        if !self.session.task_is_idle().await {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Antigravity Task session is not proven idle",
            ));
        }
        if params.previous_turn_id.as_deref() != self.current_turn.as_deref() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Antigravity Task input does not follow the exact retained turn boundary",
            ));
        }
        self.initial_send.insert(
            operation_id.clone(),
            TaskSendReceipt {
                digest,
                scope: params.scope.clone(),
                turn_id: None,
                corrections: params.corrections.clone(),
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
                    "Antigravity Task input omitted its turn identity",
                )
            })?
            .to_owned();
        self.initial_send
            .get_mut(&operation_id)
            .expect("send receipt was retained")
            .turn_id = Some(turn_id.clone());
        if let Some(corrections) = &params.corrections {
            self.source.retain_correction(corrections, &turn_id).await?;
        }
        self.source
            .confirm_turn(&params.scope, &operation_id, &turn_id)?;
        self.current_turn = Some(turn_id.clone());
        Ok(json!({"turn_id": turn_id}))
    }

    pub(crate) async fn control(&mut self, raw: &Value) -> Result<Value> {
        let command: TaskTurnCommand = serde_json::from_value(raw.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "invalid Antigravity Task turn control"))?;
        command.validate()?;
        let current_rev = *self.source.current_rev.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity Task revision is unavailable",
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
                "Antigravity Task control names another Runtime",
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
                "Antigravity Task control receipt could not be encoded",
            )
        })
    }

    pub(crate) async fn revision_ready(&self, scope: &CommandScope) -> Result<Value> {
        self.require_attempt(scope)?;
        if scope.rev != self.scope.rev {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity Task revision update requires a new Attempt",
            ));
        }
        self.source.require_settled().await?;
        Ok(Value::Bool(self.session.task_is_idle().await))
    }

    pub(crate) async fn revision(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskRevisionChangedParams = serde_json::from_value(raw.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "invalid Antigravity Task revision"))?;
        params.validate()?;
        self.require_attempt(&params.scope)?;
        if params.scope != self.scope {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity Task revision update requires a new Attempt",
            ));
        }
        if !self.session.task_is_idle().await {
            return Err(Error::new(
                ErrorCode::BadState,
                "Antigravity Task has no terminal turn boundary",
            ));
        }
        let path = self.workspace.join(".swarm").join("task.md");
        let expected = params.task_md_digest.clone();
        let matches = tokio::task::spawn_blocking(move || {
            use std::io::Read as _;
            let file = std::fs::File::open(path)?;
            let mut bytes = Vec::new();
            file.take(eliot_core::limits::MAX_FRAME_BYTES as u64 + 1)
                .read_to_end(&mut bytes)?;
            Ok::<_, std::io::Error>(
                bytes.len() <= eliot_core::limits::MAX_FRAME_BYTES
                    && eliot_core::task_revision_digest(&bytes) == expected,
            )
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Task card read did not finish"))?
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "Antigravity Task card could not be read",
            )
        })?;
        if !matches {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity Task card differs from its authorized revision",
            ));
        }
        let ack = TaskRevisionAck {
            scope: params.scope,
            task_md_digest: params.task_md_digest,
        };
        self.revision = Some(ack.clone());
        serde_json::to_value(ack).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Task revision ACK could not be encoded",
            )
        })
    }

    pub(crate) fn revision_readback(&self, request: &TaskRevisionChangedParams) -> Result<Value> {
        if self.revision.as_ref().is_some_and(|ack| {
            ack.scope == request.scope && ack.task_md_digest == request.task_md_digest
        }) {
            serde_json::to_value(self.revision.as_ref()).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Task revision ACK could not be encoded",
                )
            })
        } else {
            Ok(Value::Null)
        }
    }

    fn require_attempt(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if scope.task != self.scope.task
            || scope.r#gen != self.scope.r#gen
            || scope.attempt_id != self.scope.attempt_id
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Antigravity Task command names another Attempt",
            ));
        }
        Ok(())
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
                "invalid Antigravity Task input readback",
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

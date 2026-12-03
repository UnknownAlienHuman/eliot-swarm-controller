//! TaskAttempt binding for the same OpenCode server and event reader.

use super::*;
use eliot_core::api::{
    TaskTurnAction, TaskTurnCommand, TaskTurnControlReceipt, TaskTurnControlState,
};
use eliot_core::{
    CommandScope, NativeEvent, RuntimeDeadlines, TaskAttemptInitialSendParams,
    TaskAttemptStartParams, TaskNativeSession, TaskRevisionAck, TaskRevisionChangedParams,
    TaskSourceBatch,
};
use eliot_plugin::CommitSink;
use std::io::Read as _;
use tokio::task::JoinHandle;

#[derive(Clone)]
pub(crate) struct TaskSource {
    scope: CommandScope,
    journal: Journal,
    sink: std::sync::Arc<CommitSink>,
    retained: watch::Sender<u64>,
    published: watch::Receiver<bool>,
    secrets: SecretPolicy,
    activity: watch::Sender<TaskActivity>,
    interrupt_guard: std::sync::Arc<tokio::sync::Mutex<()>>,
}

impl TaskSource {
    pub(crate) async fn retain(
        &self,
        kind: &str,
        native_id: String,
        mut data: Value,
    ) -> Result<()> {
        if kind == "turn.completed"
            && let Some((started, _)) = self.activity.borrow().turn
            && let Some(elapsed) = started.elapsed_ms()?
        {
            data["active_elapsed_ms"] = json!(elapsed);
        }
        self.secrets.redact_values(&mut data);
        if self.secrets.contains_native_key(&data)
            || self.secrets.contains_native_secret(&native_id)
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "OpenCode Task source contains a secret binding",
            ));
        }
        let tool = data["item_id"].as_str().map(str::to_owned);
        let batch = TaskSourceBatch {
            scope: self.scope.clone(),
            batch_id: eliot_core::task_revision_digest(
                format!("{}\0{native_id}", self.scope.op_id).as_bytes(),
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
        match (kind, tool) {
            ("tool.started", Some(id)) => {
                let now = ActiveInstant::now()?;
                self.activity.send_modify(|activity| {
                    activity.tools.insert(id, now);
                });
            }
            ("tool.completed", Some(id)) => {
                self.activity.send_modify(|activity| {
                    activity.tools.remove(&id);
                });
            }
            ("turn.completed", _) => {
                self.activity.send_replace(TaskActivity::default());
            }
            _ => {}
        }
        self.retained
            .send_modify(|retained| *retained = retained.wrapping_add(1));
        Ok(())
    }

    pub(crate) async fn require_settled(&self) -> Result<()> {
        let mut published = self.published.clone();
        let until = Instant::now() + RPC_TIMEOUT;
        loop {
            if self.journal.pending().await?.is_empty() {
                return Ok(());
            }
            if timeout_at(until, published.changed()).await.is_err()
                || published.has_changed().is_err()
            {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode Task source has unacknowledged facts",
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
                    "OpenCode Runtime attachment closed",
                )
            })?
            .clone()
            .expect("attachment was checked");
        let sink = CommitSink::new(client, credential.clone());
        retained.borrow_and_update();
        let result = tokio::select! {
            biased;
            changed = daemon.changed() => {
                changed.map_err(|_| Error::new(ErrorCode::TransportClosed, "OpenCode Runtime attachment closed"))?;
                continue;
            }
            result = async {
                for (frame, digest, batch) in journal.pending().await? {
                    let journal::Batch::Task(batch) = batch else {
                        return Err(Error::new(ErrorCode::SourceIntegrity, "OpenCode Task source has a non-Task frame"));
                    };
                    sink.publish_retained_task(batch, frame, digest, &journal, Instant::now() + RPC_TIMEOUT).await?;
                    published.send_modify(|value| *value = !*value);
                }
                Ok::<_, Error>(())
            } => result,
        };
        if let Err(error) = result {
            if sink.peer_retired()
                || matches!(
                    error.code,
                    ErrorCode::TransportClosed | ErrorCode::TransportWrite
                )
            {
                daemon.changed().await.map_err(|_| {
                    Error::new(
                        ErrorCode::TransportClosed,
                        "OpenCode Runtime attachment closed",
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

#[derive(Clone, Copy)]
pub(super) struct ActiveInstant {
    #[cfg(windows)]
    since: u64,
    #[cfg(not(windows))]
    since: std::time::Instant,
}

impl ActiveInstant {
    pub(super) fn now() -> Result<Self> {
        #[cfg(windows)]
        let since = eliot_plugin::native_transport::process_birth_boundary()?;
        #[cfg(not(windows))]
        let since = std::time::Instant::now();
        Ok(Self { since })
    }

    pub(super) fn elapsed_ms(self) -> Result<Option<u64>> {
        let now = Self::now()?;
        #[cfg(windows)]
        return Ok(now
            .since
            .checked_sub(self.since)
            .map(|ticks| ticks / 10_000));
        #[cfg(not(windows))]
        Ok(now
            .since
            .checked_duration_since(self.since)
            .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok()))
    }

    pub(super) fn time_left(self, limit: u64) -> Result<u64> {
        self.elapsed_ms()?
            .map(|elapsed| limit.saturating_sub(elapsed))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "OpenCode Runtime active clock regressed",
                )
            })
    }
}

#[derive(Clone, Default)]
struct TaskActivity {
    turn: Option<(ActiveInstant, u64)>,
    tools: std::collections::BTreeMap<String, ActiveInstant>,
}

impl TaskActivity {
    fn work_deadline(
        &self,
        limits: RuntimeDeadlines,
    ) -> Result<Option<(u64, &'static str, Option<&str>)>> {
        let Some((started, budget)) = self.turn else {
            return Ok(None);
        };
        let mut deadline = if budget < limits.turn_ms {
            (started.time_left(budget)?, "wall", None)
        } else {
            (started.time_left(limits.turn_ms)?, "turn", None)
        };
        for (id, started) in &self.tools {
            let left = started.time_left(limits.tool_ms)?;
            if left < deadline.0 {
                deadline = (left, "tool", Some(id.as_str()));
            }
        }
        Ok(Some(deadline))
    }
}

fn worker_exit(result: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    result.map_err(|_| Error::new(ErrorCode::Unknown, "OpenCode Task Runtime worker closed"))?
}

async fn watch_deadlines(
    source: TaskSource,
    limits: RuntimeDeadlines,
    events: EventHandle,
    http: OpenCodeHttp,
    session_id: String,
    mut daemon: watch::Receiver<Option<PeerClient>>,
) -> Result<()> {
    let mut activity = source.activity.subscribe();
    let mut offline = None;
    loop {
        if daemon
            .borrow_and_update()
            .as_ref()
            .is_some_and(|peer| !peer.is_retired())
        {
            offline = None;
        } else if offline.is_none() {
            offline = Some(ActiveInstant::now()?);
        }
        let snapshot = activity.borrow_and_update().clone();
        let work = snapshot.work_deadline(limits)?;
        let loss = offline
            .map(|since| since.time_left(limits.daemon_loss_ms))
            .transpose()?;
        if let Some((_, reason, tool)) = work
            .filter(|(left, _, _)| *left == 0)
            .or_else(|| (loss == Some(0)).then_some((0, "daemon_loss", None)))
        {
            let _guard = source.interrupt_guard.lock().await;
            let status = events.current_status().await?;
            let turn = status.active_turn_id.as_deref();
            let notice = eliot_core::task_revision_digest(
                format!(
                    "opencode-deadline\0{}\0{}\0{reason}\0{}",
                    source.scope.op_id,
                    turn.unwrap_or_default(),
                    tool.unwrap_or_default()
                )
                .as_bytes(),
            );
            source
                .retain(
                    "turn.notice",
                    notice.clone(),
                    json!({
                        "code":"runtime_deadline", "deadline":reason, "turn_id":turn, "item_id":tool
                    }),
                )
                .await?;
            if let Some(turn) = turn
                && events.check_turn(turn).await?
            {
                // This evidence uses the common deadline journal receipt, with
                // the native session in the thread identity slot.
                source
                    .journal
                    .begin(
                        notice,
                        Some(source.scope.rev),
                        "turn/interrupt",
                        &json!({"threadId":session_id,"turnId":turn}),
                    )
                    .await?;
                let until = Instant::now() + RPC_TIMEOUT;
                let _ = http.interrupt(&session_id, until).await;
                events.await_terminal(turn, until).await?;
            } else if reason != "daemon_loss" && status.last_turn.is_none() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode Task deadline elapsed before its native turn was bound",
                ));
            }
            if reason == "daemon_loss" {
                return Err(Error::new(
                    ErrorCode::TransportClosed,
                    "OpenCode Task daemon-loss deadline elapsed",
                ));
            }
        }
        let next = work
            .map(|(left, _, _)| left)
            .into_iter()
            .chain(loss)
            .min()
            .map(|ms| Instant::now() + std::time::Duration::from_millis(ms));
        tokio::select! {
            change = daemon.changed() => {
                change.map_err(|_| Error::new(ErrorCode::TransportClosed, "OpenCode Task attachment closed"))?;
            }
            change = activity.changed() => {
                change.map_err(|_| Error::new(ErrorCode::TransportClosed, "OpenCode Task event observer closed"))?;
            }
            () = eliot_plugin::retry::wait_until(next) => {}
        }
    }
}

struct TurnReceipt {
    digest: [u8; 32],
    turn_id: Option<String>,
}

pub(super) struct TaskSession {
    scope: CommandScope,
    native: TaskNativeSession,
    workspace: PathBuf,
    pub(super) server: OwnedServer,
    pub(super) events: EventHandle,
    source: TaskSource,
    publisher: JoinHandle<Result<()>>,
    watchdog: JoinHandle<Result<()>>,
    turn: Option<TurnReceipt>,
    revision: Option<TaskRevisionAck>,
}

impl Drop for TaskSession {
    fn drop(&mut self) {
        self.publisher.abort();
        self.watchdog.abort();
    }
}

impl TaskSession {
    pub(super) async fn wait_for_exit(&mut self) -> Result<()> {
        tokio::select! {
            () = self.server.wait_for_process_exit() => Ok(()),
            result = &mut self.publisher => worker_exit(result),
            result = &mut self.watchdog => worker_exit(result),
        }
    }

    pub(super) fn runtime_start_readback(&self, initialized: Option<&Initialized>) -> Value {
        json!({
            "native_scope": self.native.native_scope,
            "native_ref": self.native.native_ref,
            "instance_dir": initialized.map(|instance| &instance.instance_dir),
            "manifest": opencode_manifest(),
        })
    }

    fn require_owner(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if self.scope.execution_scope() != scope.execution_scope() {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task control names a different Attempt",
            ));
        }
        Ok(())
    }

    async fn is_idle(&self) -> Result<bool> {
        let status = self.events.current_status().await?;
        Ok(status.ready
            && status.failure.is_none()
            && status.active_turn_id.is_none()
            && (self.turn.is_none() || status.last_turn.as_ref().is_some_and(|turn| turn.terminal)))
    }

    async fn send(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskAttemptInitialSendParams = decode(raw, "invalid OpenCode Task input")?;
        params.validate()?;
        if params.scope != self.scope {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task input differs from the authorized start scope",
            ));
        }
        if params.next_turn_op_id.is_some() || params.config.effort_override.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode Task detector steer and per-send effort override are unsupported",
            ));
        }
        if self.source.secrets.contains_native_secret(&params.text) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "OpenCode Task input contains a Runtime credential",
            ));
        }
        let digest = journal::digest(raw)?;
        if let Some(previous) = &self.turn {
            if previous.digest != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "OpenCode Task input was already bound to different content",
                ));
            }
            return previous
                .turn_id
                .as_ref()
                .map(|turn_id| json!({"turn_id":turn_id}))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unknown,
                        "OpenCode Task input has no proven native delivery",
                    )
                });
        }
        if !self.is_idle().await? || self.publisher.is_finished() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "OpenCode Task source or execution lane is unavailable",
            ));
        }
        let until = Instant::now() + RPC_TIMEOUT;
        let started = ActiveInstant::now()?;
        self.source
            .activity
            .send_modify(|activity| activity.turn = Some((started, params.budget_ms)));
        self.turn = Some(TurnReceipt {
            digest,
            turn_id: None,
        });
        let inbox = self
            .server
            .http()
            .prompt_with_delivery(&self.native.native_ref, &params.text, Some("queue"), until)
            .await
            .map_err(native_effect_error)?;
        if inbox.session_id != self.native.native_ref {
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode Task input answered for another native session",
            ));
        }
        self.events
            .associate_inbox(self.scope.op_id.clone(), inbox.id, Vec::new())
            .await?;
        let turn_id = self
            .events
            .await_association(&self.scope.op_id, until)
            .await?;
        self.turn.as_mut().expect("original input retained").turn_id = Some(turn_id.clone());
        Ok(json!({"turn_id":turn_id}))
    }

    async fn revision(&mut self, raw: &Value) -> Result<Value> {
        let params: TaskRevisionChangedParams = decode(raw, "invalid OpenCode Task revision")?;
        params.validate()?;
        self.require_owner(&params.scope)?;
        if let Some(ack) = &self.revision
            && ack.scope.op_id == params.scope.op_id
        {
            if ack.scope != params.scope || ack.task_md_digest != params.task_md_digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "OpenCode Task revision differs from its retained ACK",
                ));
            }
            return encode(ack);
        }
        if params.scope != self.scope {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode Task in-place revision and credential rotation are unsupported",
            ));
        }
        if !self.is_idle().await? {
            return Err(Error::new(
                ErrorCode::BadState,
                "OpenCode Task has no proven terminal turn boundary",
            ));
        }
        let path = self.workspace.join(".swarm").join("task.md");
        let card = tokio::task::spawn_blocking(move || {
            let file = std::fs::File::open(path)?;
            let mut card = Vec::new();
            file.take(eliot_core::limits::MAX_FRAME_BYTES as u64 + 1)
                .read_to_end(&mut card)?;
            Ok::<_, std::io::Error>(card)
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "OpenCode Task card read did not finish",
            )
        })?
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeReadback,
                "OpenCode Task card could not be read",
            )
        })?;
        if card.len() > eliot_core::limits::MAX_FRAME_BYTES
            || eliot_core::task_revision_digest(&card) != params.task_md_digest
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "OpenCode Task card differs from its authorized revision",
            ));
        }
        let ack = TaskRevisionAck {
            scope: params.scope,
            task_md_digest: params.task_md_digest,
        };
        let response = encode(&ack)?;
        self.revision = Some(ack);
        Ok(response)
    }

    async fn control(&self, raw: &Value) -> Result<Value> {
        let command: TaskTurnCommand = decode(raw, "invalid OpenCode Task turn control")?;
        command.validate()?;
        self.require_owner(&command.scope)?;
        if command.scope.rev != self.scope.rev || command.runtime_id != self.scope.op_id {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task turn control does not match its Runtime revision",
            ));
        }
        let _guard = self.source.interrupt_guard.lock().await;
        let state = match command.action {
            TaskTurnAction::Steer { .. } => TaskTurnControlState::Unsupported,
            TaskTurnAction::Interrupt if self.events.check_turn(&command.turn_id).await? => {
                match self
                    .server
                    .http()
                    .interrupt(&self.native.native_ref, Instant::now() + RPC_TIMEOUT)
                    .await
                {
                    Ok(true) => TaskTurnControlState::Applied,
                    Ok(false)
                    | Err(HttpOutcome::Rejected { .. } | HttpOutcome::NotDispatched { .. }) => {
                        TaskTurnControlState::Refused
                    }
                    Err(HttpOutcome::Unknown { .. }) => TaskTurnControlState::Unknown,
                }
            }
            TaskTurnAction::Interrupt => TaskTurnControlState::Refused,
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
        encode(&receipt)
    }

    pub(super) async fn shutdown(&mut self, best_effort: bool) -> Result<Value> {
        let until = Instant::now() + RPC_TIMEOUT;
        let settled = async {
            let _guard = self.source.interrupt_guard.lock().await;
            let status = self.events.current_status().await?;
            if let Some(turn_id) = status.active_turn_id
                && self.events.check_turn(&turn_id).await?
            {
                let _ = self
                    .server
                    .http()
                    .interrupt(&self.native.native_ref, until)
                    .await;
                self.events.await_terminal(&turn_id, until).await?;
            }
            if !self.is_idle().await? {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode Task shutdown lacks exact terminal evidence",
                ));
            }
            self.server
                .http()
                .get_session(&self.native.native_ref, until)
                .await?;
            self.events.drain_stop().await?;
            Ok(())
        }
        .await;
        if settled.is_ok() || best_effort {
            self.server.terminate_leader(best_effort, until).await?;
            self.events.close().await;
        }
        settled?;
        Ok(json!({"state":"shutdown"}))
    }
}

impl OpenCodePlugin {
    pub(super) async fn task_dispatch(&mut self, method: &str, raw: &Value) -> Result<Value> {
        let Some(task) = self.task.as_mut() else {
            return if method.ends_with("readback") {
                Ok(Value::Null)
            } else {
                Err(Error::new(
                    ErrorCode::BadState,
                    "OpenCode Task has no retained native session",
                ))
            };
        };
        match method {
            "task.start_readback" => {
                let scope: CommandScope = decode(raw, "invalid OpenCode Task start readback")?;
                if scope == task.scope {
                    encode(&task.native)
                } else {
                    Ok(Value::Null)
                }
            }
            "task.revision_ready" => {
                let scope: CommandScope = decode(raw, "invalid OpenCode Task revision readiness")?;
                task.require_owner(&scope)?;
                if scope.rev == task.scope.rev {
                    Ok(json!(task.is_idle().await?))
                } else {
                    Err(Error::new(
                        ErrorCode::Unsupported,
                        "OpenCode Task in-place revision is unsupported",
                    ))
                }
            }
            "task.revision_readback" => {
                let request: TaskRevisionChangedParams =
                    decode(raw, "invalid OpenCode Task revision readback")?;
                task.require_owner(&request.scope)?;
                if let Some(receipt) = &task.revision
                    && receipt.scope == request.scope
                    && receipt.task_md_digest == request.task_md_digest
                {
                    return encode(receipt);
                }
                Ok(Value::Null)
            }
            "task.revision_changed" => {
                // The daemon carries the optional credential beside the revision.
                let mut params = raw.clone();
                if let Some(fields) = params.as_object_mut() {
                    fields.remove("task_credential");
                }
                task.revision(&params).await
            }
            "task.initial_send" => task.send(raw).await,
            "task.initial_readback" => Ok(Value::Null),
            "task.turn_control" => task.control(raw).await,
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode Task operation is unsupported",
            )),
        }
    }

    pub(super) async fn task_start(&mut self, raw: &Value, peer: &PeerClient) -> Result<Value> {
        let params: TaskAttemptStartParams = decode(raw, "invalid OpenCode Task start")?;
        params.validate()?;
        let binding = Binding::from(&params.scope);
        if self.binding.as_ref() != Some(&binding) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task requires its authenticated Runtime binding",
            ));
        }
        let digest = journal::digest(raw)?;
        if let Some(original) = self.original_start {
            if original != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "OpenCode Task start was already bound to different input",
                ));
            }
            return self
                .task
                .as_ref()
                .map(|session| encode(&session.native))
                .unwrap_or_else(|| {
                    Err(Error::new(
                        ErrorCode::Unknown,
                        "OpenCode Task start has no retained native session",
                    ))
                });
        }
        self.original_start = Some(digest);
        let session = self.launch_task(params, peer).await?;
        let response = encode(&session.native)?;
        self.task = Some(session);
        Ok(response)
    }

    async fn launch_task(
        &self,
        params: TaskAttemptStartParams,
        peer: &PeerClient,
    ) -> Result<TaskSession> {
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("OpenCode"))?;
        let profile = params.profile.as_object().ok_or_else(|| {
            Error::new(ErrorCode::ProfileError, "OpenCode Task profile is missing")
        })?;
        if profile.get("harness").and_then(Value::as_str) != Some("opencode")
            || profile.get("native_subagents").and_then(Value::as_str) == Some("allow")
            || profile.get("goal_audit_read_only").and_then(Value::as_bool) == Some(true)
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode Task requires OpenCode with native subagents denied",
            ));
        }
        let workspace = PathBuf::from(&params.workspace);
        let program = open_code_program(profile)?;
        let data_root = PathBuf::from(&params.task_data_root);
        if !workspace.is_absolute()
            || !workspace.is_dir()
            || !data_root.is_absolute()
            || data_root.join("plugins") != Path::new(&initialized.store_root)
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "OpenCode Task workspace or data root differs from the owned Runtime",
            ));
        }
        let executable = std::env::current_exe().map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "OpenCode Task could not locate the Swarm executable",
            )
        })?;
        let hostname = eliot_core::parse_snapshot_cloud_hostname(profile);
        refuse_owner_project_mcp(&workspace, &executable, hostname.as_deref())?;
        let (requested_model, model_ref, _) = start_model_ref(profile)?;
        let model_ref = model_ref.ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "OpenCode Task requires a frozen model",
            )
        })?;
        let local_provider = start_local_provider(profile)?;
        let auth =
            start_auth_selector(profile, local_provider.is_some())?.map(|selector| AuthSetup {
                selector,
                reuse_existing: params.native_session.is_some(),
            });
        let TargetEnvironment {
            variables,
            mut secrets,
        } = target_environment(
            Some(&params.target_environment),
            profile.get("pass_env"),
            "OpenCode",
        )?;
        let mut environment: Vec<_> = variables
            .into_iter()
            .filter(|(key, _)| {
                !key.to_string_lossy()
                    .to_ascii_uppercase()
                    .starts_with("ELIOT_")
            })
            .collect();
        for (name, value) in [
            ("ELIOT_HOME", params.task_data_root.as_str()),
            ("ELIOT_TASK_CREDENTIAL", params.task_credential.as_str()),
            ("ELIOT_TASK_DATA_SCOPE", params.task_data_scope.as_str()),
            ("ELIOT_TASK_ID", params.scope.task.as_str()),
            ("ELIOT_TASK_ATTEMPT_ID", params.scope.attempt_id.as_str()),
            ("ELIOT_TASK_OP_ID", params.scope.op_id.as_str()),
        ] {
            environment.push((name.into(), value.into()));
        }
        secrets.extend([initialized.credential.clone(), params.task_credential]);
        let (journal, daemon) = self
            .runtime_source(Path::new(&initialized.store_root))
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "OpenCode Task journal is missing",
                )
            })?;
        let native_store = crate::native::server::stable_store_dir(
            Path::new(&initialized.store_root),
            &params.scope.attempt_id,
        )?;
        let native_scope = opencode_scope(&native_store);
        if params
            .native_session
            .as_ref()
            .is_some_and(|retained| retained.native_scope != native_scope || !native_store.is_dir())
        {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "OpenCode retained Task session belongs to a different native store",
            ));
        }
        let until = Instant::now() + START_ENVELOPE;
        let server = OwnedServer::spawn(
            ServerLaunch {
                program,
                workspace: workspace.clone(),
                instance_dir: initialized.instance_dir.clone().into(),
                store_root: initialized.store_root.clone().into(),
                agent_id: params.scope.attempt_id.clone(),
                environment,
                model: requested_model,
                auth,
                local_provider,
                owner_rules: None,
                frozen_pass_env: profile.get("pass_env").cloned(),
                swarm_executable: executable.clone(),
                swarm_data_dir: data_root,
                swarm_environment: Vec::new(),
                remote_mcp: None,
                native_subagents: Some("deny".to_owned()),
                goal_audit_read_only: false,
                task_scope: true,
            },
            &secrets,
            until,
            &mut None,
        )
        .await?;
        let http = server.http().clone();
        let (frames, stream) = http.subscribe(phase_deadline(until, RPC_TIMEOUT)).await?;
        let (_, connected, inventory) =
            observe_mcp_servers(&http, phase_deadline(until, RPC_TIMEOUT)).await;
        gate_mcp_inventory(inventory.as_deref(), McpPolicy::Minimal)?;
        let documents = http.get_config(phase_deadline(until, RPC_TIMEOUT)).await?;
        let mut argv = vec![executable.to_string_lossy().into_owned()];
        argv.extend(crate::native::server::managed_mcp_args(
            &params.task_data_root,
            true,
        ));
        refuse_effective_owner_mcp(
            &documents,
            executable.to_str(),
            hostname.as_deref(),
            Some(&argv),
        )?;
        if !connected
            || !winning_managed_mcp_server(&documents).is_some_and(|entry| {
                entry.command.as_ref() == Some(&argv)
                    && entry.url.is_none()
                    && entry.environment.as_ref().is_none_or(|env| env.is_empty())
            })
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode Task MCP did not prove its exact Attempt transport",
            ));
        }

        let (native_ref, resumed) = match params.native_session {
            Some(retained) => {
                let resume_until = phase_deadline(until, RPC_TIMEOUT);
                let (queued, permissions, forms) = tokio::try_join!(
                    http.list_inbox(&retained.native_ref, resume_until),
                    http.list_permissions(&retained.native_ref, resume_until),
                    http.list_forms(&retained.native_ref, resume_until),
                )?;
                if !queued.is_empty() || !permissions.is_empty() || !forms.is_empty() {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "OpenCode retained Task session is not idle",
                    ));
                }
                (retained.native_ref, true)
            }
            None => {
                let permissions = Self::subagent_deny_permissions();
                let created = http
                    .create_session(
                        &format!("eliot-task-{}", params.scope.attempt_id),
                        Some(&model_ref),
                        &workspace.to_string_lossy(),
                        Some(&permissions),
                        phase_deadline(until, RPC_TIMEOUT),
                        &mut None,
                    )
                    .await
                    .map_err(native_effect_error)?;
                (created.id, false)
            }
        };
        let session = http
            .get_session(&native_ref, phase_deadline(until, RPC_TIMEOUT))
            .await?;
        let (model_matches, _) = launch_model_readback(
            Some(&format!("{}/{}", model_ref.provider_id, model_ref.id)),
            session.model.as_ref(),
        );
        let verified = if session.id != native_ref || session.parent_id.is_some() {
            Err("session identity")
        } else if !model_matches
            || model_ref.variant.as_ref().is_some_and(|variant| {
                session
                    .model
                    .as_ref()
                    .and_then(|model| model.variant.as_ref())
                    != Some(variant)
            })
        {
            Err("model and effort")
        } else if !session.location.as_ref().is_some_and(|loc| {
            !loc.directory.trim().is_empty() && paths_equal(Path::new(&loc.directory), &workspace)
        }) {
            Err("workspace")
        } else if !OpenCodeHttp::session_subagent_deny_verified(&session) {
            Err("native subagent denial")
        } else {
            Ok(())
        };
        if let Err(field) = verified {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                format!("OpenCode Task session did not prove its {field}"),
            ));
        }
        let native = TaskNativeSession {
            native_scope,
            native_ref,
        };
        let (retained, retained_rx) = watch::channel(0);
        let (published, published_rx) = watch::channel(false);
        let (activity, _) = watch::channel(TaskActivity::default());
        let source = TaskSource {
            scope: params.scope.clone(),
            journal: journal.clone(),
            sink: std::sync::Arc::new(CommitSink::new(
                peer.clone(),
                initialized.credential.clone(),
            )),
            retained,
            published: published_rx,
            secrets: SecretPolicy::new(&secrets),
            activity,
            interrupt_guard: std::sync::Arc::new(tokio::sync::Mutex::new(())),
        };
        let publisher = tokio::spawn(publish_task_source(
            journal,
            initialized.credential.clone(),
            retained_rx,
            daemon.clone(),
            published,
        ));
        let events = crate::events::spawn(
            frames,
            stream,
            http.clone(),
            peer.clone().following(daemon.clone()),
            EventConfig {
                credential: initialized.credential.clone(),
                agent_id: params.scope.attempt_id.clone(),
                generation: params.scope.r#gen,
                secrets,
                runtime_source: None,
                task_source: Some(source.clone()),
            },
        );
        let watchdog = tokio::spawn(watch_deadlines(
            source.clone(),
            params.deadlines,
            events.clone(),
            http,
            native.native_ref.clone(),
            daemon,
        ));
        let task = TaskSession {
            scope: params.scope,
            native,
            workspace,
            server,
            events,
            source,
            publisher,
            watchdog,
            turn: None,
            revision: None,
        };
        if resumed {
            task.events
                .resume_ready(
                    task.native.native_scope.clone(),
                    task.native.native_ref.clone(),
                    json!({}),
                )
                .await?;
        } else {
            task.events
                .ready(
                    task.native.native_scope.clone(),
                    task.native.native_ref.clone(),
                    json!({}),
                )
                .await?;
        }
        Ok(task)
    }
}

fn encode(value: &impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "OpenCode Task receipt could not be encoded",
        )
    })
}

fn native_effect_error(outcome: HttpOutcome) -> Error {
    match outcome {
        HttpOutcome::NotDispatched { reason } => Error::new(ErrorCode::NativeNotDispatched, reason),
        HttpOutcome::Rejected { reason, .. } => Error::new(ErrorCode::NativeRejected, reason),
        HttpOutcome::Unknown { reason } => Error::new(ErrorCode::Unknown, reason),
    }
}

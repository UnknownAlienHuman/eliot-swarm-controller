use super::*;

const TASK_TERMINAL_READBACK_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub(super) enum TaskEventTurn {
    Idle,
    Pending,
    Bound {
        scope: CommandScope,
        turn_id: String,
        started_at: events::TaskClock,
    },
}

struct TaskParentTurnBinding {
    scope: CommandScope,
    thread_id: String,
    turn_id: String,
    started_retained: bool,
}

pub(super) struct TaskFactRuntime {
    pub(super) scope: CommandScope,
    pub(super) limits: RuntimeDeadlines,
    pub(super) daemon_peer: watch::Receiver<Option<PeerClient>>,
    pub(super) journal: eliot_plugin::peer::journal::Journal,
    pub(super) secrets: SecretPolicy,
    pub(super) codex_home: PathBuf,
    pub(super) model_secrets: Vec<String>,
    pub(super) progress: eliot_plugin::runtime_progress::RuntimeProgressPulse,
    pub(super) completed_turn: watch::Sender<Option<String>>,
    pub(super) deadline_dispatch_closed: watch::Sender<bool>,
    pub(super) network_permission_revoked: watch::Sender<bool>,
}

pub(super) struct TaskFactSink {
    pub(super) runtime: std::sync::Arc<TaskFactRuntime>,
    pub(super) sink: std::sync::Arc<eliot_plugin::CommitSink>,
    pub(super) credential: String,
    pub(super) retained: watch::Sender<bool>,
}

pub(super) async fn serve_task_facts(
    frames: NativeFrameReceiver<NativeFrame>,
    stream: watch::Receiver<StreamState>,
    native: NativeClient,
    thread_id: String,
    turns: watch::Receiver<TaskEventTurn>,
    source: std::sync::Arc<TaskFactSink>,
    hooks: Option<TaskHooks>,
) -> Result<()> {
    let available = source.retained.subscribe();
    let observe = async {
        let result =
            observe_task_facts(frames, stream, native, thread_id, turns, &source, hooks).await;
        source.retained.send_replace(true);
        result
    };
    tokio::try_join!(observe, source.publish(available)).map(|_| ())
}

async fn observe_task_facts(
    mut frames: NativeFrameReceiver<NativeFrame>,
    mut stream: watch::Receiver<StreamState>,
    native: NativeClient,
    thread_id: String,
    mut turns: watch::Receiver<TaskEventTurn>,
    source: &TaskFactSink,
    mut hooks: Option<TaskHooks>,
) -> Result<()> {
    let mut daemon = source.runtime.daemon_peer.clone();
    let mut lost_at = None;
    let mut daemon_expired = false;
    // A notification may precede the turn/start response. Hold it while the
    // exact turn ID is unknown and release it only after binding succeeds.
    let mut pending: VecDeque<(TaskNotification, usize)> = VecDeque::new();
    let mut pending_bytes = 0_usize;
    let mut fact_state: Option<events::TaskFactState> = None;
    let mut bound_turn: Option<(CommandScope, String)> = None;
    let mut previous_terminal = None;
    let mut child_usage = events::TaskChildUsageTracker::new(thread_id.clone());
    let mut parent_binding: Option<TaskParentTurnBinding> = None;
    let mut overflowed = false;
    // A full pre-bind buffer drops later facts; the bound turn's terminal
    // then comes from native readback, as after a transport overflow.
    let mut prebind_gap = false;
    let mut prebind_usage_incomplete = false;
    let mut turn_readback = false;
    let mut next_terminal_probe = Instant::now();
    loop {
        overflowed |= *stream.borrow_and_update() == StreamState::Overflow;
        let turn = turns.borrow_and_update().clone();
        if let TaskEventTurn::Bound {
            scope,
            turn_id,
            started_at,
            ..
        } = &turn
        {
            if bound_turn
                .as_ref()
                .is_none_or(|(bound_scope, bound_id)| bound_scope != scope || bound_id != turn_id)
            {
                if let (Some((scope, turn_id)), Some(state)) =
                    (bound_turn.take(), fact_state.take())
                    && state.terminal
                {
                    previous_terminal = Some((scope, turn_id, state));
                }
                bound_turn = Some((scope.clone(), turn_id.clone()));
                turn_readback = false;
                fact_state = Some(events::TaskFactState::new(*started_at));
                parent_binding = Some(TaskParentTurnBinding {
                    scope: scope.clone(),
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    started_retained: false,
                });
            }
            let facts = fact_state.as_mut().expect("task fact state initialized");
            if !facts.terminal {
                facts.usage_incomplete |= overflowed || prebind_usage_incomplete;
            }
            prebind_usage_incomplete = false;
            while let Some((frame, _)) = pending.pop_front() {
                let (pending_method, pending_params, _) = &frame;
                pulse_task_progress(
                    source,
                    scope,
                    turn_id,
                    &thread_id,
                    pending_method,
                    pending_params,
                );
                retain_task_notification(
                    source,
                    scope,
                    (&thread_id, turn_id),
                    facts,
                    hooks.as_mut(),
                    frame.clone(),
                )
                .await?;
                if let Some(parent_binding) = parent_binding.as_mut() {
                    track_task_child_binding(
                        source,
                        &native,
                        &mut child_usage,
                        parent_binding,
                        pending_method,
                        pending_params,
                    )
                    .await?;
                }
            }
            pending_bytes = 0;
            turn_readback |= std::mem::take(&mut prebind_gap);
        } else if matches!(&turn, TaskEventTurn::Idle) {
            pending.clear();
            pending_bytes = 0;
            prebind_gap = false;
            prebind_usage_incomplete = false;
        }
        let now = events::task_clock_now()?;
        let connected = daemon.borrow_and_update().is_some();
        if !connected && lost_at.is_none() {
            lost_at = Some(now);
        }
        let active = match &turn {
            TaskEventTurn::Idle => false,
            TaskEventTurn::Pending => true,
            TaskEventTurn::Bound { .. } => fact_state.as_ref().is_some_and(|facts| !facts.terminal),
        };
        let mut daemon_wait = lost_at
            .map(|at| runtime_deadline_left(at, now, source.runtime.limits.daemon_loss_ms))
            .transpose()?;
        if !daemon_expired && daemon_wait == Some(0) {
            daemon_expired = true;
            source.runtime.deadline_dispatch_closed.send_replace(true);
        }
        if connected && !daemon_expired {
            lost_at = None;
            daemon_wait = None;
        }
        let daemon_wait = daemon_wait.filter(|_| !active || !daemon_expired);
        if daemon_wait == Some(0) {
            let (scope, turn_id) = match &turn {
                TaskEventTurn::Bound { scope, turn_id, .. } => (scope, Some(turn_id.as_str())),
                _ => (&source.runtime.scope, None),
            };
            source
                .retain_deadline(scope, turn_id, "daemon_loss", None)
                .await?;
            return Ok(());
        }
        let wake = daemon_wait
            .map(|remaining| {
                Instant::now()
                    .checked_add(Duration::from_millis(remaining))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Invalid,
                            "Task daemon-loss deadline is outside the local timer range",
                        )
                    })
            })
            .transpose()?;
        // Overflow keeps replies flowing but drops all further notifications.
        // Consume the queued prefix first so live terminal facts keep priority.
        let terminal_probe = ((overflowed || turn_readback)
            && active
            && matches!(turn, TaskEventTurn::Bound { .. })
            && frames.is_empty()
            && !frames.is_closed())
        .then_some(next_terminal_probe);
        let frame = tokio::select! {
            biased;
            result = turns.changed() => {
                if result.is_err() {
                    return Ok(());
                }
                continue;
            }
            changed = daemon.changed(), if !daemon_expired => {
                changed.map_err(|_| Error::new(ErrorCode::TransportClosed, "Task daemon connection monitor closed"))?;
                continue;
            }
            () = eliot_plugin::retry::wait_until(wake) => continue,
            Ok(()) = stream.changed(), if !overflowed => continue,
            () = eliot_plugin::retry::wait_until(terminal_probe) => {
                let TaskEventTurn::Bound { scope, turn_id, .. } = &turn else {
                    unreachable!("terminal readback requires a bound turn");
                };
                let until = Instant::now() + TASK_TERMINAL_READBACK_INTERVAL;
                if let Ok(Some(turn)) = find_owned_turn(&native, &thread_id, turn_id, until).await
                    && matches!(turn["status"].as_str(), Some("completed" | "failed" | "interrupted"))
                {
                    retain_task_notification(
                        source,
                        scope,
                        (&thread_id, turn_id),
                        fact_state.as_mut().expect("task fact state initialized"),
                        None,
                        ("turn/completed".to_owned(), json!({"threadId":thread_id,"turn":turn}), None),
                    )
                    .await?;
                }
                next_terminal_probe = Instant::now() + TASK_TERMINAL_READBACK_INTERVAL;
                continue;
            }
            frame = frames.recv() => frame,
        };
        let Some(frame) = frame else {
            return if pending.is_empty() {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "Task native turn closed before fact binding",
                ))
            };
        };
        let (method, params, gap) = match frame {
            NativeFrame::Request { id, method, params } => {
                let response = match method.as_str() {
                    "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                        json!({"decision": "decline"})
                    }
                    "item/tool/requestUserInput" => {
                        let answers = params
                            .get("questions")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                            .filter_map(|question| question.get("id").and_then(Value::as_str))
                            .map(|id| (id.to_owned(), json!({"answers": []})))
                            .collect::<serde_json::Map<_, _>>();
                        json!({"answers": answers})
                    }
                    _ => json!({}),
                };
                native
                    .reply_server_request(id, response, Instant::now() + RPC_TIMEOUT)
                    .await?;
                continue;
            }
            NativeFrame::Notification { method, params } => (method, params, false),
            NativeFrame::BestEffortNotification {
                method,
                params,
                gap,
            } => (method, params, gap),
        };
        if let TaskEventTurn::Bound { scope, turn_id, .. } = &turn {
            pulse_task_progress(source, scope, turn_id, &thread_id, &method, &params);
        }
        if method == "hook/completed" {
            if let Some(hooks) = hooks.as_mut() {
                match &turn {
                    TaskEventTurn::Pending => hooks.observe(&params, &thread_id, None),
                    TaskEventTurn::Bound { turn_id, .. }
                        if fact_state.as_ref().is_some_and(|facts| !facts.terminal) =>
                    {
                        hooks.observe(&params, &thread_id, Some(turn_id));
                    }
                    _ => {}
                }
            }
            continue;
        }
        if !matches!(
            method.as_str(),
            "turn/started"
                | "turn/completed"
                | "item/started"
                | "item/completed"
                | "thread/tokenUsage/updated"
                | "model/rerouted"
                | "error"
        ) {
            continue;
        }
        if gap {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task native fact stream has a gap",
            ));
        }
        let observed_at = matches!(method.as_str(), "turn/completed" | "item/started")
            .then(events::task_clock_now)
            .transpose()?;
        let observed_thread = params
            .get("threadId")
            .or_else(|| params.pointer("/thread/id"))
            .and_then(Value::as_str);
        if let Some(child_thread) = observed_thread.filter(|id| *id != thread_id) {
            retain_task_child_observation(
                source,
                &native,
                &mut child_usage,
                vec![events::TaskChildFrame {
                    thread: child_thread.to_owned(),
                    method,
                    params,
                }],
            )
            .await?;
            continue;
        }
        if method == "thread/tokenUsage/updated" && params["threadId"] == thread_id {
            let observed_turn = params["turnId"].as_str();
            let original = match (bound_turn.as_ref(), fact_state.as_mut()) {
                (Some((scope, id)), Some(state))
                    if state.terminal && observed_turn == Some(id.as_str()) =>
                {
                    Some((scope, id.as_str(), state))
                }
                _ => previous_terminal.as_mut().and_then(|(scope, id, state)| {
                    (observed_turn == Some(id.as_str())).then_some((&*scope, id.as_str(), state))
                }),
            };
            if let Some((scope, id, state)) = original {
                retain_task_notification(
                    source,
                    scope,
                    (&thread_id, id),
                    state,
                    None,
                    (method, params, observed_at),
                )
                .await?;
                continue;
            }
        }
        match turn {
            TaskEventTurn::Idle => {}
            TaskEventTurn::Pending => {
                let bytes = serde_json::to_vec(&params)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task native fact could not be encoded",
                        )
                    })?
                    .len();
                let structural = events::is_structural_frame(&method);
                if structural {
                    while !task_prebind_has_room(pending.len(), pending_bytes, bytes) {
                        let Some(index) = pending
                            .iter()
                            .position(|((method, _, _), _)| !events::is_structural_frame(method))
                        else {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "Task native structural facts exceeded the pre-bind buffer",
                            ));
                        };
                        let ((dropped, _, _), size) = pending.remove(index).expect("pending index");
                        pending_bytes -= size;
                        prebind_gap = true;
                        prebind_usage_incomplete |= dropped == "thread/tokenUsage/updated";
                    }
                }
                if task_prebind_has_room(pending.len(), pending_bytes, bytes) {
                    pending_bytes += bytes;
                    pending.push_back(((method, params, observed_at), bytes));
                } else {
                    prebind_gap = true;
                    prebind_usage_incomplete |= method == "thread/tokenUsage/updated";
                }
            }
            TaskEventTurn::Bound {
                ref scope,
                ref turn_id,
                ..
            } => {
                let method_for_child = method.clone();
                let params_for_child = params.clone();
                retain_task_notification(
                    source,
                    scope,
                    (&thread_id, turn_id),
                    fact_state.as_mut().expect("task fact state initialized"),
                    hooks.as_mut(),
                    (method, params, observed_at),
                )
                .await?;
                if let Some(parent_binding) = parent_binding.as_mut() {
                    track_task_child_binding(
                        source,
                        &native,
                        &mut child_usage,
                        parent_binding,
                        &method_for_child,
                        &params_for_child,
                    )
                    .await?;
                }
            }
        }
    }
}

type TaskNotification = (String, Value, Option<events::TaskClock>);

fn task_prebind_has_room(frames: usize, bytes: usize, incoming: usize) -> bool {
    frames < 128 && bytes.saturating_add(incoming) <= eliot_core::limits::MAX_SOURCE_BATCH_BYTES
}

fn pulse_task_progress(
    source: &TaskFactSink,
    scope: &CommandScope,
    turn_id: &str,
    thread_id: &str,
    method: &str,
    params: &Value,
) {
    if method == "turn/completed"
        || params.get("threadId").and_then(Value::as_str) != Some(thread_id)
        || params.get("turnId").and_then(Value::as_str) != Some(turn_id)
    {
        return;
    }
    let Some(peer) = source.runtime.daemon_peer.borrow().clone() else {
        return;
    };
    let Ok(scope) = serde_json::to_value(scope) else {
        return;
    };
    source
        .runtime
        .progress
        .pulse(Some(peer), turn_id, &source.credential, Some(scope));
}

async fn retain_task_notification(
    source: &TaskFactSink,
    scope: &CommandScope,
    binding: (&str, &str),
    fact_state: &mut events::TaskFactState,
    mut hooks: Option<&mut TaskHooks>,
    frame: TaskNotification,
) -> Result<()> {
    let (thread_id, turn_id) = binding;
    let (method, params, observed_at) = frame;
    if let Some(hooks) = hooks.as_mut()
        && method == "item/completed"
        && params["threadId"] == thread_id
        && params["turnId"] == turn_id
        && params["item"]["type"] == "contextCompaction"
        && !fact_state.terminal
    {
        hooks.compacted();
    }
    if let Some(mut event) = events::task_native_fact(
        fact_state,
        &method,
        &params,
        thread_id,
        turn_id,
        observed_at,
        &source.runtime.secrets,
    )? {
        if event.kind == "turn.completed"
            && params["turn"]["status"] == "failed"
            && params["turn"]["error"]["message"].as_str().map(str::trim)
                == Some(NETWORK_PERMISSION_REVOKED)
        {
            source.runtime.network_permission_revoked.send_replace(true);
        }
        if event.kind == "turn.completed"
            && let Some(hooks) = hooks
        {
            let completed = event.data["native_status"] == "completed";
            event.data["task_hook_diagnostics"] = hooks.finish_turn(turn_id, completed);
        }
        source.retain(scope, event).await?;
    }
    Ok(())
}

async fn track_task_child_binding(
    source: &TaskFactSink,
    native: &NativeClient,
    tracker: &mut events::TaskChildUsageTracker,
    parent: &mut TaskParentTurnBinding,
    method: &str,
    params: &Value,
) -> Result<()> {
    if matches!(method, "turn/started" | "turn/completed")
        && params.get("threadId").and_then(Value::as_str) == Some(parent.thread_id.as_str())
        && params.pointer("/turn/id").and_then(Value::as_str) == Some(parent.turn_id.as_str())
    {
        parent.started_retained = true;
    }
    if !parent.started_retained {
        return Ok(());
    }
    let released = tracker.confirm_spawn(
        &parent.thread_id,
        &parent.turn_id,
        (&parent.scope, &parent.turn_id),
        method,
        params,
    );
    retain_task_child_observation(source, native, tracker, released).await
}

async fn retain_task_child_observation(
    source: &TaskFactSink,
    native: &NativeClient,
    tracker: &mut events::TaskChildUsageTracker,
    frames: Vec<events::TaskChildFrame>,
) -> Result<()> {
    let mut pending = VecDeque::from(frames);
    while let Some(frame) = pending.pop_front() {
        pending.extend(tracker.confirm_descendants(&frame));
        let events::TaskChildFrame {
            thread,
            method,
            params,
        } = frame;
        let Some(mut event) = tracker.observe(&thread, &method, params)? else {
            continue;
        };
        if method == "turn/completed"
            && event.data.get("effective_model").is_none()
            && let Some(turn) = event.data["child_turn_id"].as_str()
            && let Some(model) = events::read_child_turn_model(
                native,
                &source.runtime.codex_home,
                &thread,
                &thread,
                turn,
                &source.runtime.model_secrets,
            )
            .await
            && let Some(updated) = tracker.set_model_readback(&thread, turn, model)?
        {
            event = updated;
        }
        if let Some(scope) = tracker.scope(&thread) {
            source.retain(scope, event).await?;
        }
    }
    Ok(())
}
impl TaskFactSink {
    pub(super) async fn retain_correction_receipt(
        &self,
        scope: &CommandScope,
        corrections: Option<&eliot_core::TaskInputCorrections>,
        turn_id: &str,
    ) -> Result<()> {
        if let Some(input) = corrections {
            self.retain(scope, eliot_core::NativeEvent {
                kind: "turn.notice".to_owned(),
                native_id: input.native_id(),
                data: json!({"code":"task_correction_receipt", "input":input, "turn_id":turn_id}),
                ts: None,
            }).await?;
        }
        Ok(())
    }

    pub(super) async fn begin_interrupt(
        &self,
        operation: &str,
        rev: i64,
        params: &Value,
    ) -> Result<bool> {
        let recorded = tokio::time::timeout(
            RPC_TIMEOUT,
            self.runtime
                .journal
                .begin_task_interrupt(operation.to_owned(), rev, params),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "Task Runtime could not establish a durable interrupt intent",
            )
        })?;
        match recorded {
            Ok(send) => Ok(send),
            Err(error) => Err(self.report_journal_error(error).await),
        }
    }

    async fn retain_deadline(
        &self,
        scope: &CommandScope,
        turn: Option<&str>,
        reason: &str,
        tool: Option<&str>,
    ) -> Result<String> {
        let id = eliot_core::api::inference::sha256_hex(
            format!(
                "task-deadline\0{}\0{}\0{reason}\0{}",
                scope.op_id,
                turn.unwrap_or_default(),
                tool.unwrap_or_default()
            )
            .as_bytes(),
        );
        self.retain(scope, eliot_core::NativeEvent {
            kind: "turn.notice".to_owned(),
            native_id: id.clone(),
            data: json!({"code":"runtime_deadline", "deadline":reason, "turn_id":turn,"item_id":tool}),
            ts: None,
        }).await?;
        Ok(id)
    }

    pub(super) async fn retain(
        &self,
        scope: &CommandScope,
        mut event: eliot_core::NativeEvent,
    ) -> Result<()> {
        self.runtime.secrets.redact_values(&mut event.data);
        if self.runtime.secrets.contains_native_key(&event.data)
            || self
                .runtime
                .secrets
                .contains_native_secret(&event.native_id)
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task native fact has a secret source binding",
            ));
        }
        let batch_id = eliot_core::api::inference::sha256_hex(
            format!("{}\0{}", scope.op_id, event.native_id).as_bytes(),
        );
        let batch = TaskSourceBatch {
            scope: scope.clone(),
            batch_id,
            cursor: Some(event.native_id.clone()),
            events: vec![event],
        };
        let retained = tokio::time::timeout(
            RPC_TIMEOUT,
            self.sink.retain_task(batch, &self.runtime.journal),
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "Task Runtime source journal did not confirm storage before the deadline",
            )
        })?;
        if let Err(error) = retained {
            return Err(self.report_journal_error(error).await);
        }
        self.retained.send_replace(false);
        Ok(())
    }

    async fn report_journal_error(&self, error: Error) -> Error {
        self.runtime.deadline_dispatch_closed.send_replace(true);
        let peer = self.runtime.daemon_peer.borrow().clone();
        if error.failure_where.as_deref() == Some(eliot_plugin::peer::journal::CAPACITY_LOCATION)
            && let Some(peer) = peer
        {
            let _ = peer
                .call(
                    eliot_plugin::peer::journal::CAPACITY_REPORT,
                    json!({"credential": self.credential}),
                    Instant::now() + RPC_TIMEOUT,
                )
                .await;
        }
        error
    }

    async fn publish(&self, mut retained: watch::Receiver<bool>) -> Result<()> {
        let mut connection = self.runtime.daemon_peer.clone();
        loop {
            let peer = connection.borrow_and_update().clone();
            if let Some(peer) = peer {
                let sink = eliot_plugin::CommitSink::new(peer, self.credential.clone());
                let delivered = tokio::select! {
                    biased;
                    changed = connection.changed() => {
                        changed.map_err(runtime_connection_closed)?;
                        continue;
                    }
                    result = self.publish_connected(&sink, &mut retained) => result?,
                };
                if delivered {
                    return Ok(());
                }
            }
            // Reoffer the same frame only to the next authenticated attachment.
            tokio::select! {
                changed = connection.changed() => changed.map_err(runtime_connection_closed)?,
                _ = retained.wait_for(|finished| *finished) => return Ok(()),
            }
        }
    }

    async fn publish_connected(
        &self,
        sink: &eliot_plugin::CommitSink,
        retained: &mut watch::Receiver<bool>,
    ) -> Result<bool> {
        let journal = &self.runtime.journal;
        loop {
            let finished = *retained.borrow_and_update();
            for (frame, digest, batch) in journal.pending().await? {
                let eliot_plugin::peer::journal::Batch::Task(batch) = batch else {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task journal contains a different source",
                    ));
                };
                let terminal = batch
                    .events
                    .iter()
                    .enumerate()
                    .find(|(_, event)| event.kind == "turn.completed")
                    .and_then(|(index, event)| {
                        Some((index, event.data["turn_id"].as_str()?.to_owned()))
                    });
                let ack = match sink
                    .publish_retained_task(
                        batch,
                        frame,
                        digest,
                        journal,
                        Instant::now() + RPC_TIMEOUT,
                    )
                    .await
                {
                    Ok(ack) => ack,
                    Err(error)
                        if (error.code == ErrorCode::Unknown && sink.peer_retired())
                            || matches!(
                                error.code,
                                ErrorCode::TransportClosed | ErrorCode::TransportWrite
                            ) =>
                    {
                        return Ok(false);
                    }
                    Err(error) => return Err(self.report_journal_error(error).await),
                };
                if let Some((index, turn_id)) = terminal
                    && ack.first_seq > 0
                    && !ack.refused_native_fields.contains(&index)
                {
                    self.runtime.completed_turn.send_replace(Some(turn_id));
                }
            }
            if finished {
                return Ok(true);
            }
            retained.changed().await.map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Task source journal notification closed",
                )
            })?;
        }
    }
}

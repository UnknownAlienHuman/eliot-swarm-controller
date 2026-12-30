use super::*;
use eliot_plugin::peer::task_source;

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

pub(super) struct TaskFactSink {
    pub(super) publisher: task_source::TaskPublisher,
    pub(super) credential: String,
    pub(super) scope: CommandScope,
    pub(super) attachment: eliot_plugin::peer::RuntimeAttachment,
    pub(super) secrets: SecretPolicy,
    pub(super) completed_turn: watch::Sender<Option<String>>,
    pub(super) deadline_dispatch_closed: watch::Sender<bool>,
}

pub(super) async fn serve_task_facts(
    mut frames: NativeFrameReceiver<NativeFrame>,
    native: NativeClient,
    thread_id: String,
    mut turns: watch::Receiver<TaskEventTurn>,
    source: std::sync::Arc<TaskFactSink>,
    mut hooks: Option<TaskHooks>,
) -> Result<()> {
    let mut child_usage = events::TaskChildUsageTracker::default();
    let mut facts = None;
    let mut expired = false;
    let progress = eliot_plugin::runtime_progress::RuntimeProgressPulse::default();
    loop {
        let turn = turns.borrow_and_update().clone();
        let idle = match &turn {
            TaskEventTurn::Idle => true,
            TaskEventTurn::Pending => false,
            TaskEventTurn::Bound { turn_id, .. } => {
                source.completed_turn.borrow().as_ref() == Some(turn_id)
            }
        };
        if expired && idle {
            let (scope, id) = match &turn {
                TaskEventTurn::Bound { scope, turn_id, .. } => (scope, Some(turn_id)),
                _ => (&source.scope, None),
            };
            let notice = eliot_core::NativeEvent {
                kind: "turn.notice".into(),
                native_id: ulid::Ulid::generate().to_string(),
                ts: None,
                data: json!({"code":"runtime_deadline","deadline":"daemon_loss","turn_id":id,"item_id":null}),
            };
            return source.retain(scope, notice).await;
        }
        // Native replies are routed separately; leave early frames in the transport until turn/start binds.
        let frame = tokio::select! {
            biased;
            changed = turns.changed() => {
                if changed.is_err() { return Ok(()); }
                facts = None;
                continue;
            }
            result = source.attachment.wait_for_loss(), if !expired => {
                result?;
                expired = true;
                source.deadline_dispatch_closed.send_replace(true);
                continue;
            }
            frame = frames.recv(), if !matches!(turn, TaskEventTurn::Pending) => frame,
        };
        let Some(frame) = frame else {
            return source.publisher.require_settled("Codex").await;
        };
        let (method, params) = match frame {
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

            NativeFrame::Notification { method, params }
            | NativeFrame::BestEffortNotification { method, params, .. } => (method, params),
        };
        let TaskEventTurn::Bound {
            scope,
            turn_id,
            started_at,
        } = turn
        else {
            continue;
        };
        if let Some((origin, event)) =
            child_usage.observe(&thread_id, &scope, &turn_id, &method, &params)
        {
            source.retain(&origin, event).await?;
        }
        if params["threadId"] != thread_id {
            continue;
        }
        let state = facts.get_or_insert_with(events::TaskFactState::default);
        if params["turnId"] == turn_id && !state.terminal {
            let peer = source.attachment.peer.borrow().clone();
            progress.pulse(peer, &turn_id, &source.credential, Some(json!(scope)));
        }
        if let Some(hooks) = hooks.as_mut() {
            if method == "hook/completed" {
                hooks.observe(&params, &turn_id);
            }
            if method == "item/completed" && params["item"]["type"] == "contextCompaction" {
                hooks.compacted();
            }
        }
        if let Some(mut event) =
            state.observe(&method, &params, &turn_id, started_at, &source.secrets)?
        {
            let terminal = event.kind == "turn.completed";
            if terminal && let Some(hooks) = hooks.as_mut() {
                event.data["task_hook_diagnostics"] =
                    hooks.finish_turn(event.data["native_status"] == "completed");
            }
            source.retain(&scope, event).await?;
            if terminal {
                source.completed_turn.send_replace(Some(turn_id));
            }
        }
    }
}

impl TaskFactSink {
    pub(super) async fn retain_correction_receipt(
        &self,
        scope: &CommandScope,
        corrections: Option<&eliot_core::TaskInputCorrections>,
        turn_id: &str,
    ) -> Result<()> {
        if let Some(input) = corrections {
            self.retain(scope, task_source::correction_receipt(input, turn_id))
                .await?;
        }
        Ok(())
    }

    pub(super) async fn begin_interrupt(
        &self,
        operation: &str,
        rev: i64,
        params: &Value,
    ) -> Result<bool> {
        self.publisher
            .journal
            .begin_task_interrupt(operation.to_owned(), rev, params)
            .await
    }
    pub(super) async fn retain(
        &self,
        scope: &CommandScope,
        mut event: eliot_core::NativeEvent,
    ) -> Result<()> {
        task_source::redact(&self.secrets, &event.native_id, &mut event.data)?;
        self.publisher.retain(scope.clone(), vec![event]).await
    }
}

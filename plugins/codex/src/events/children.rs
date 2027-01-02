use super::*;
#[derive(Default)]
pub(super) struct ChildState {
    agent_id: String,
    generation: i64,
    writes_blocked: bool,
    gap_reported: bool,
    gap_number: u64,
    source_unknown: bool,
    batch_unknown: bool,
    failure: Option<String>,
    final_text: Option<String>,
    pub(super) thread_model: Option<String>,
    active_turn: Option<String>,
    turn_usage: Option<TurnUsageSnapshots>,
}

impl ChildState {
    fn stream_source<'a>(
        &'a mut self,
        sink: &'a mut CommitSink,
        host: &'a PeerClient,
        credential: &'a str,
    ) -> StreamSource<'a> {
        StreamSource {
            sink,
            host,
            credential,
            agent_id: &self.agent_id,
            generation: self.generation,
            harness: "Codex",
            id_prefix: "codex",
            families: crate::capabilities::NATIVE_CHILD_FAMILIES,
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.source_unknown,
            batch_unknown: &mut self.batch_unknown,
            failure: &mut self.failure,
        }
    }
}

// Spawn items can carry the configured model even when thread/started omits it.
pub(super) fn spawned_threads(item: &Value) -> impl Iterator<Item = &str> {
    let activity = (item["type"] == "subAgentActivity" && item["kind"] == "started")
        .then(|| item["agentThreadId"].as_str())
        .flatten();
    let receivers = (item["type"] == "collabAgentToolCall" && item["tool"] == "spawnAgent")
        .then(|| item["receiverThreadIds"].as_array())
        .flatten();
    activity
        .into_iter()
        .chain(receivers.into_iter().flatten().filter_map(Value::as_str))
}

impl EventProcessor {
    pub(super) fn is_child(&self, p: &Value) -> bool {
        self.status.ready
            && p["threadId"]
                .as_str()
                .is_some_and(|id| Some(id) != self.status.thread_id.as_deref())
    }
    pub(super) async fn observe_thread_started(&mut self, p: &Value) -> Result<()> {
        let thread = &p["thread"];
        let Some(id) = thread["id"].as_str() else {
            return Ok(());
        };
        if Some(id) == self.status.thread_id.as_deref() {
            return Ok(());
        }
        if let Some(parent) = thread["parentThreadId"].as_str().or_else(|| {
            thread
                .pointer("/source/subAgent/thread_spawn/parent_thread_id")?
                .as_str()
        }) {
            self.register_thread(parent, id, thread["model"].as_str())
                .await?;
        }
        Ok(())
    }
    async fn register_thread(&mut self, parent: &str, id: &str, model: Option<&str>) -> Result<()> {
        if let Some(state) = self.child_states.get_mut(id) {
            if let Some(model) = model {
                state.thread_model = Some(model.into());
            }
            return Ok(());
        }
        let (agent, generation, turn) = if Some(parent) == self.status.thread_id.as_deref() {
            (
                &self.agent_id,
                self.generation,
                self.status.active_turn_id.clone(),
            )
        } else if let Some(p) = self.child_states.get(parent) {
            (&p.agent_id, p.generation, p.active_turn.clone())
        } else {
            return Ok(());
        };
        let registration = eliot_core::ChildRegistration {
            registration_id: format!("codex:spawn:{id}"),
            parent_id: agent.clone(),
            parent_generation: generation,
            parent_turn_id: turn,
            parent_native_ref: parent.to_owned(),
            native_scope: self.native_scope.clone(),
            native_ref: id.to_owned(),
        };
        let child = register_child(&self.host, &self.credential, registration)
            .await?
            .agent;
        let mut state = ChildState {
            agent_id: child.id,
            generation: child.generation,
            thread_model: model.map(str::to_owned),
            ..Default::default()
        };
        state
            .stream_source(&mut self.sink, &self.host, &self.credential)
            .commit_event(
                "session.ready",
                format!("codex:{id}:session.ready"),
                json!({"native_scope":self.native_scope,"native_ref":id}),
            )
            .await?;
        self.child_states.insert(id.to_owned(), state);
        Ok(())
    }
    pub(super) async fn spawn_item(&mut self, parent: &str, item: &Value) -> Result<()> {
        for id in spawned_threads(item) {
            self.register_thread(parent, id, item["model"].as_str())
                .await?;
        }
        Ok(())
    }
    pub(super) async fn child_event(&mut self, method: &str, p: &Value) -> Result<()> {
        let Some(id) = p["threadId"].as_str() else {
            return Ok(());
        };
        if method == "item/started" || method == "item/completed" {
            self.spawn_item(id, &p["item"]).await?;
        }
        let Some(state) = self.child_states.get_mut(id) else {
            return Ok(());
        };
        let Some(turn) = p["turnId"].as_str().or_else(|| p["turn"]["id"].as_str()) else {
            return Ok(());
        };
        let policy = SecretPolicy::new(self.secrets.iter());
        let (kind, data) = match method {
            "turn/started" => {
                state.active_turn = Some(turn.to_owned());
                state.final_text = None;
                state.turn_usage = None;
                ("turn.started", json!({"turn_id":turn}))
            }
            "model/rerouted" => {
                state.thread_model = p["toModel"].as_str().map(str::to_owned);
                return Ok(());
            }
            "thread/tokenUsage/updated" => {
                let Ok(report) = serde_json::from_value(p["tokenUsage"].clone()) else {
                    return Ok(());
                };
                if observe_turn_usage(&mut state.turn_usage, &report)
                    && state.active_turn.is_none()
                    && let Some(usage) = state
                        .turn_usage
                        .as_ref()
                        .and_then(TurnUsageSnapshots::expenditure)
                {
                    let (key, data) = late_turn_report(id, turn, &usage)?;
                    state
                        .stream_source(&mut self.sink, &self.host, &self.credential)
                        .commit_event("turn.usage", key, data)
                        .await?;
                }
                return Ok(());
            }
            "item/completed" if p["item"]["type"] == "agentMessage" => {
                let item = &p["item"];
                let Some(text) = item["text"].as_str() else {
                    return Ok(());
                };
                let text = policy.redact_text(text);
                let mut data = json!({"turn_id":turn,"text":text});
                if let Some(phase) = native_message_phase(item) {
                    data["phase"] = json!(phase);
                }
                if item["phase"] != "commentary" {
                    state.final_text = Some(text);
                }
                let key = event_id(
                    id,
                    turn,
                    item["id"].as_str().unwrap_or(turn),
                    "message.completed",
                )?;
                state
                    .stream_source(&mut self.sink, &self.host, &self.credential)
                    .commit_message(key, data)
                    .await?;
                return Ok(());
            }
            "turn/completed" => {
                let n: NativeTurnCompletedNotification =
                    eliot_plugin::session::decode(p, "Invalid child turn")?;
                let status = turn_status(&n.turn.status);
                let mut data =
                    json!({"turn_id":turn,"status":status,"outcome":turn_outcome(&n.turn.status)});
                attach_native_error(&mut data, n.turn.error.as_ref(), &policy);
                if let Some(model) = &state.thread_model {
                    data["effective_model"] = json!(model);
                }
                if let Some(usage) = state
                    .turn_usage
                    .as_ref()
                    .and_then(TurnUsageSnapshots::expenditure)
                {
                    data["usage"] = json!(usage);
                }
                if let Some(text) = state.final_text.take() {
                    attach_final_text(&mut data, &text);
                }
                state.active_turn = None;
                ("turn.completed", data)
            }
            _ => return Ok(()),
        };
        state
            .stream_source(&mut self.sink, &self.host, &self.credential)
            .commit_event(kind, event_id(id, turn, turn, kind)?, data)
            .await
    }
}

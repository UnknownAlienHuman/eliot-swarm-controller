use super::*;

const CHILD_USAGE_GAP: &str = "child/usageGap";

/// Exact native child turn evidence retained by the TaskAttempt observer.
/// Spawn confirmation is supplied by the parent observer; frames seen before
/// that point are kept in a small bounded queue and replayed only for a
/// receiver named by the exact parent spawn item.
pub(crate) struct TaskChildUsageTracker {
    root_thread: String,
    confirmed: HashMap<String, (eliot_core::CommandScope, String)>,
    pending: HashMap<String, Vec<(String, Value, usize)>>,
    pending_bytes: usize,
    pending_frames: usize,
    lost_turns: HashSet<(String, String)>,
    loss_fallback: bool,
    turns: BTreeMap<(String, String), TaskChildTurnUsage>,
}

pub(crate) struct TaskChildFrame {
    pub(crate) thread: String,
    pub(crate) method: String,
    pub(crate) params: Value,
}

struct TaskChildTurnUsage {
    state: &'static str,
    outcome: Option<&'static str>,
    effective_model: Option<String>,
    usage: Option<TurnUsageSnapshots>,
    usage_incomplete: bool,
}

impl TaskChildUsageTracker {
    const MAX_THREADS: usize = 256;
    const MAX_PENDING_FRAMES: usize = 128;
    const MAX_PENDING_BYTES: usize = 256 * 1024;
    const MAX_LOST_TURNS: usize = 1024;
    const MAX_TURNS: usize = 1024;

    pub(crate) fn new(root_thread: String) -> Self {
        Self {
            root_thread,
            confirmed: HashMap::new(),
            pending: HashMap::new(),
            pending_bytes: 0,
            pending_frames: 0,
            lost_turns: HashSet::new(),
            loss_fallback: false,
            turns: BTreeMap::new(),
        }
    }

    pub(crate) fn scope(&self, child: &str) -> Option<&eliot_core::CommandScope> {
        self.confirmed.get(child).map(|(scope, _)| scope)
    }

    /// Release early frames once an exact parent-turn spawn item names its child.
    pub(crate) fn confirm_spawn(
        &mut self,
        parent_thread: &str,
        parent_turn: &str,
        origin: (&eliot_core::CommandScope, &str),
        method: &str,
        params: &Value,
    ) -> Vec<TaskChildFrame> {
        if params.get("threadId").and_then(Value::as_str) != Some(parent_thread)
            || params.get("turnId").and_then(Value::as_str) != Some(parent_turn)
            || !matches!(method, "item/started" | "item/completed")
        {
            return Vec::new();
        }
        let item = &params["item"];
        let receivers = if let Some(child) = children::started_child(item) {
            vec![child.to_owned()]
        } else if method == "item/completed"
            && let Some((_, children)) = children::spawn_call(item)
        {
            children
        } else {
            return Vec::new();
        };
        let mut released = Vec::new();
        for receiver in receivers {
            if !valid_identity(&receiver)
                || receiver == parent_thread
                || receiver == self.root_thread
                || self.confirmed.len() >= Self::MAX_THREADS
                || self.confirmed.contains_key(&receiver)
            {
                continue;
            }
            self.confirmed
                .insert(receiver.clone(), (origin.0.clone(), origin.1.to_owned()));
            let mut gap_turns: BTreeSet<String> = self
                .lost_turns
                .extract_if(|(thread, _)| thread == &receiver)
                .map(|(_, turn)| turn)
                .collect();
            if self.loss_fallback
                && let Some(frames) = self.pending.get(&receiver)
            {
                gap_turns.extend(
                    frames
                        .iter()
                        .filter_map(|(_, params, _)| frame_turn(params))
                        .filter(|turn| valid_identity(turn))
                        .map(str::to_owned),
                );
            }
            for turn in gap_turns {
                released.push(TaskChildFrame {
                    thread: receiver.clone(),
                    method: CHILD_USAGE_GAP.to_owned(),
                    params: json!({"threadId": receiver.clone(), "turnId": turn}),
                });
            }
            if let Some(frames) = self.pending.remove(&receiver) {
                for (method, params, size) in frames {
                    self.pending_bytes -= size;
                    self.pending_frames -= 1;
                    released.push(TaskChildFrame {
                        thread: receiver.clone(),
                        method,
                        params,
                    });
                }
            }
        }
        released
    }

    pub(crate) fn confirm_descendants(&mut self, frame: &TaskChildFrame) -> Vec<TaskChildFrame> {
        if !matches!(frame.method.as_str(), "item/started" | "item/completed") {
            return Vec::new();
        }
        let Some((scope, origin_turn)) = self.confirmed.get(&frame.thread).cloned() else {
            return Vec::new();
        };
        let Some(turn) = frame.params["turnId"].as_str() else {
            return Vec::new();
        };
        if !self
            .turns
            .contains_key(&(frame.thread.clone(), turn.to_owned()))
        {
            return Vec::new();
        }
        self.confirm_spawn(
            &frame.thread,
            turn,
            (&scope, &origin_turn),
            &frame.method,
            &frame.params,
        )
    }

    pub(crate) fn observe(
        &mut self,
        thread: &str,
        method: &str,
        params: Value,
    ) -> Result<Option<eliot_core::NativeEvent>> {
        if !valid_identity(thread) {
            return Ok(None);
        }
        if !self.confirmed.contains_key(thread) {
            let bytes = serde_json::to_vec(&params).map_or(usize::MAX, |bytes| bytes.len());
            if bytes > Self::MAX_PENDING_BYTES {
                self.mark_lost(thread, &params);
                return Ok(None);
            }
            while is_structural_frame(method)
                && !self.pending_has_room(bytes)
                && self.evict_pending_delta()
            {}
            if self.pending_has_room(bytes) {
                self.pending_bytes += bytes;
                self.pending_frames += 1;
                self.pending.entry(thread.to_owned()).or_default().push((
                    method.to_owned(),
                    params,
                    bytes,
                ));
            } else {
                self.mark_lost(thread, &params);
            }
            return Ok(None);
        }
        if method == CHILD_USAGE_GAP {
            let Some(turn) = params.get("turnId").and_then(Value::as_str) else {
                return Ok(None);
            };
            if !valid_identity(turn) {
                return Ok(None);
            }
            let key = (thread.to_owned(), turn.to_owned());
            let gap = TaskChildTurnUsage {
                state: "unknown",
                outcome: None,
                effective_model: None,
                usage: None,
                usage_incomplete: true,
            };
            if self.turns.len() >= Self::MAX_TURNS && !self.turns.contains_key(&key) {
                return self.child_usage_fact(thread, turn, &gap).map(Some);
            }
            self.turns
                .entry(key.clone())
                .and_modify(|child| child.usage_incomplete = true)
                .or_insert(gap);
            return self.snapshot(&key).map(Some);
        }
        let Some(turn) = frame_turn(&params)
            .filter(|turn| valid_identity(turn))
            .map(str::to_owned)
        else {
            return Ok(None);
        };
        let key = (thread.to_owned(), turn.clone());
        match method {
            "turn/started" => {
                if params.get("threadId").and_then(Value::as_str) != Some(thread)
                    || params.pointer("/turn/id").and_then(Value::as_str) != Some(turn.as_str())
                    || self.turns.len() >= Self::MAX_TURNS && !self.turns.contains_key(&key)
                {
                    return Ok(None);
                }
                match self.turns.get_mut(&key) {
                    Some(child) if child.state == "completed" => return Ok(None),
                    Some(child) => child.state = "running",
                    None => {
                        self.turns.insert(
                            key.clone(),
                            TaskChildTurnUsage {
                                state: "running",
                                outcome: None,
                                effective_model: None,
                                usage: None,
                                usage_incomplete: self.loss_fallback,
                            },
                        );
                    }
                }
            }
            "turn/completed" => {
                if params.get("threadId").and_then(Value::as_str) != Some(thread)
                    || params.pointer("/turn/id").and_then(Value::as_str) != Some(turn.as_str())
                {
                    return Ok(None);
                }
                let status = params
                    .pointer("/turn/status")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if self
                    .turns
                    .get(&key)
                    .is_some_and(|child| child.state == "completed")
                {
                    return Ok(None);
                }
                let (state, outcome) = match status {
                    "completed" => ("completed", Some("success")),
                    "failed" => ("completed", Some("failure")),
                    "interrupted" => ("completed", Some("interrupted")),
                    _ => ("unknown", Some("unknown")),
                };
                if self.turns.len() >= Self::MAX_TURNS && !self.turns.contains_key(&key) {
                    return Ok(None);
                }
                let child = self.turns.entry(key.clone()).or_insert(TaskChildTurnUsage {
                    state: "unknown",
                    outcome: None,
                    effective_model: None,
                    usage: None,
                    usage_incomplete: self.loss_fallback,
                });
                child.state = state;
                child.outcome = outcome;
            }
            "model/rerouted" => {
                if params.get("threadId").and_then(Value::as_str) != Some(thread) {
                    return Ok(None);
                }
                let from_model = params.get("fromModel").and_then(Value::as_str);
                let reason = params.get("reason").and_then(Value::as_str);
                if let (Some(from_model), Some(model)) = (
                    from_model.filter(|value| {
                        crate::native::turn_model::valid_model_evidence(value, &[])
                    }),
                    params
                        .get("toModel")
                        .and_then(Value::as_str)
                        .filter(|value| {
                            crate::native::turn_model::valid_model_evidence(value, &[])
                        }),
                ) && reason == Some("highRiskCyberActivity")
                    && !from_model.is_empty()
                    && let Some(child) = self.turns.get_mut(&key)
                    && child.state == "running"
                {
                    child.effective_model = Some(model.to_owned());
                }
            }
            "thread/tokenUsage/updated" => {
                let Ok(notification) = serde_json::from_value::<
                    NativeThreadTokenUsageUpdatedNotification,
                >(params.clone()) else {
                    return Ok(None);
                };
                if notification.thread_id != thread || notification.turn_id != turn {
                    return Ok(None);
                }
                if self.turns.len() >= Self::MAX_TURNS && !self.turns.contains_key(&key) {
                    return Ok(None);
                }
                let child = self.turns.entry(key.clone()).or_insert(TaskChildTurnUsage {
                    state: "unknown",
                    outcome: None,
                    effective_model: None,
                    usage: None,
                    usage_incomplete: self.loss_fallback,
                });
                if !observe_turn_usage(&mut child.usage, &notification.token_usage) {
                    return Ok(None);
                }
            }
            _ => return Ok(None),
        }
        if self.loss_fallback
            && let Some(child) = self.turns.get_mut(&key)
        {
            child.usage_incomplete = true;
        }
        self.snapshot(&key).map(Some)
    }

    fn mark_lost(&mut self, thread: &str, params: &Value) {
        let Some(turn) = frame_turn(params).filter(|turn| valid_identity(turn)) else {
            self.loss_fallback = true;
            return;
        };
        let key = (thread.to_owned(), turn.to_owned());
        if self.lost_turns.contains(&key) {
            return;
        }
        if self.lost_turns.len() >= Self::MAX_LOST_TURNS {
            self.loss_fallback = true;
        } else {
            self.lost_turns.insert(key);
        }
    }

    fn pending_has_room(&self, bytes: usize) -> bool {
        self.pending_frames < Self::MAX_PENDING_FRAMES
            && self.pending_bytes.saturating_add(bytes) <= Self::MAX_PENDING_BYTES
    }

    fn evict_pending_delta(&mut self) -> bool {
        let evicted = self.pending.iter_mut().find_map(|(thread, frames)| {
            let index = frames
                .iter()
                .position(|(method, _, _)| !is_structural_frame(method))?;
            let (_, params, bytes) = frames.remove(index);
            Some((thread.clone(), params, bytes, frames.is_empty()))
        });
        let Some((thread, params, bytes, empty)) = evicted else {
            return false;
        };
        if empty {
            self.pending.remove(&thread);
        }
        self.pending_bytes -= bytes;
        self.pending_frames -= 1;
        self.mark_lost(&thread, &params);
        true
    }

    pub(crate) fn set_model_readback(
        &mut self,
        thread: &str,
        turn: &str,
        model: String,
    ) -> Result<Option<eliot_core::NativeEvent>> {
        let key = (thread.to_owned(), turn.to_owned());
        let Some(child) = self.turns.get_mut(&key) else {
            return Ok(None);
        };
        child.effective_model = Some(model);
        self.snapshot(&key).map(Some)
    }

    fn snapshot(&self, key: &(String, String)) -> Result<eliot_core::NativeEvent> {
        let (thread, turn) = key;
        let child = self.turns.get(key).ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Codex child usage snapshot has no tracked turn",
            )
        })?;
        self.child_usage_fact(thread, turn, child)
    }

    fn child_usage_fact(
        &self,
        thread: &str,
        turn: &str,
        child: &TaskChildTurnUsage,
    ) -> Result<eliot_core::NativeEvent> {
        let mut data = json!({
            "turn_id": self.confirmed.get(thread).ok_or_else(|| Error::new(
                ErrorCode::BadState, "Codex child usage snapshot has no spawn binding",
            ))?.1,
            "child_session_id": thread,
            "child_turn_id": turn,
            "state": child.state,
        });
        if let Some(outcome) = child.outcome {
            data["outcome"] = json!(outcome);
        }
        if let Some(model) = &child.effective_model {
            data["effective_model"] = json!(model);
        }
        if child.usage_incomplete {
            data["usage_incomplete"] = json!(true);
        } else if let Some(usage) = child
            .usage
            .as_ref()
            .and_then(TurnUsageSnapshots::expenditure)
        {
            data["usage"] = serde_json::to_value(usage).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Codex child usage could not be encoded",
                )
            })?;
        }
        let fingerprint = crate::discovery::fingerprint(json!({"data": data}))?;
        Ok(eliot_core::NativeEvent {
            kind: "turn.native_child_usage".to_owned(),
            native_id: event_id(thread, turn, &fingerprint, "turn.native_child_usage")?,
            data,
            ts: None,
        })
    }
}

fn frame_turn(params: &Value) -> Option<&str> {
    params
        .get("turnId")
        .or_else(|| params.pointer("/turn/id"))
        .and_then(Value::as_str)
}

pub(crate) fn is_structural_frame(method: &str) -> bool {
    matches!(
        method,
        "item/started" | "item/completed" | "turn/started" | "turn/completed" | "error"
    )
}

fn valid_identity(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

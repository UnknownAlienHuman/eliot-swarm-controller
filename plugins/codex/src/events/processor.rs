use super::*;

pub(crate) struct EventProcessor {
    pub(super) task_attempt: bool,
    pub(super) native: NativeClient,
    pub(super) host: PeerClient,
    preview: eliot_plugin::turn_preview::PreviewSender,
    pub(super) sink: CommitSink,
    pub(crate) compaction: Option<watch::Sender<Value>>,
    pub(crate) stopping: bool,
    pub(super) credential: String,
    pub(super) agent_id: String,
    pub(super) generation: i64,
    pub(super) secrets: Vec<String>,
    pub(crate) status: EventStatus,
    pub(super) pending_requests: HashMap<String, PendingNativeRequest>,
    gap_number: u64,
    pub(super) writes_blocked: bool,
    pub(super) gap_reported: bool,
    pub(super) final_text: Option<String>,
    pub(super) open_tools: BTreeMap<String, String>,
    pub(super) pending_reads: Option<BTreeMap<String, (String, Value)>>,
    pub(super) turn_has_work_or_uncertain_effects: bool,
    pub(super) turn_usage: Option<TurnUsageSnapshots>,
    pub(super) late_turn_usage: Option<(String, Option<TurnUsageSnapshots>)>,
    pub(super) first_call_usage: FirstCallUsage,
    thread_model: Option<String>,
    pub(super) usage_window: ContextWindowTracker,
    pub(super) session_usage: Option<SessionUsage>,
    pub(super) session_usage_turn: Option<String>,
    pub(super) notice_seq: u64,
    pub(super) unclassified_deduper: UnclassifiedDeduper,
    pub(super) publish_account_quota: bool,
    pub(super) last_quota: Option<eliot_core::api::harness::QuotaObservation>,
    pub(super) native_scope: String,
    pub(super) child_states: HashMap<String, ChildState>,
    progress: eliot_plugin::runtime_progress::RuntimeProgressPulse,
}

impl EventProcessor {
    pub(super) fn new(native: NativeClient, mut host: PeerClient, config: EventConfig) -> Self {
        let mut sink = CommitSink::new(host.clone(), config.credential.clone());
        let (journal, attachment) = config.runtime_source;
        sink.bind_agent_journal(
            journal,
            attachment.clone(),
            SecretPolicy::new(config.secrets.iter()),
        );
        host = host.following(attachment);
        let preview = eliot_plugin::turn_preview::PreviewSender::new(
            host.clone(),
            config.credential.clone(),
            config.agent_id.clone(),
            config.generation,
        );
        Self {
            task_attempt: config.task_attempt,
            native,
            host,
            preview,
            sink,
            stopping: false,
            compaction: None,
            credential: config.credential,
            agent_id: config.agent_id,
            generation: config.generation,
            secrets: config.secrets,
            status: EventStatus::default(),
            pending_requests: HashMap::new(),
            gap_number: 0,
            writes_blocked: false,
            gap_reported: false,
            final_text: None,
            turn_has_work_or_uncertain_effects: false,
            open_tools: BTreeMap::new(),
            pending_reads: config.read_hook.then(BTreeMap::new),
            turn_usage: None,
            late_turn_usage: None,
            first_call_usage: FirstCallUsage::default(),
            thread_model: None,
            usage_window: ContextWindowTracker::default(),
            session_usage: None,
            session_usage_turn: None,
            notice_seq: 0,
            unclassified_deduper: UnclassifiedDeduper::default(),
            publish_account_quota: config.publish_account_quota,
            last_quota: None,
            native_scope: config.native_scope.clone(),
            child_states: HashMap::new(),
            progress: eliot_plugin::runtime_progress::RuntimeProgressPulse::default(),
        }
    }

    pub(super) async fn health(&self, health: &str) {
        let params = json!({
            "credential":self.credential,"agent_id":self.agent_id,"generation":self.generation,
            "source":"stream","health":health
        });
        let _ = self
            .host
            .call("source.health", params, Instant::now() + EVENT_DEADLINE)
            .await;
    }
    pub(super) async fn frame(&mut self, frame: NativeFrame) -> Result<()> {
        match frame {
            NativeFrame::BestEffortNotification {
                method,
                params,
                gap,
            } => {
                if method
                    == crate::settings::load_or_defaults()
                        .protocol
                        .best_effort_notification
                    && params["threadId"].as_str() == self.status.thread_id.as_deref()
                    && let (Some(turn), Some(message), Some(text)) = (
                        params["turnId"].as_str(),
                        params["itemId"].as_str(),
                        params["delta"].as_str(),
                    )
                    && self.status.active_turn_id.as_deref() == Some(turn)
                {
                    self.progress
                        .pulse(Some(self.host.clone()), turn, &self.credential, None);
                    if gap {
                        self.preview.gap(turn, message);
                    }
                    self.preview.offer(turn, message, text);
                }
                Ok(())
            }
            NativeFrame::Request { id, method, params } => {
                self.process_request(id, method, params).await
            }
            NativeFrame::Notification { method, params } => {
                if let Some(compact) = &self.compaction
                    && params["threadId"].as_str() == self.status.thread_id.as_deref()
                {
                    match method.as_str() {
                        "turn/started" => {
                            compact.send_replace(params["turn"].clone());
                        }
                        "item/completed" if params["item"]["type"] == "contextCompaction" => {
                            self.commit_context_compacted(
                                params["threadId"].as_str().unwrap_or_default(),
                                params["turnId"].as_str().unwrap_or_default(),
                                params["item"]["id"].as_str().unwrap_or_default(),
                            )
                            .await?;
                        }
                        "turn/completed" if compact.borrow()["id"] == params["turn"]["id"] => {
                            compact.send_replace(params["turn"].clone());
                            self.compaction = None;
                        }
                        "thread/tokenUsage/updated" => self.note_token_usage(&params).await?,
                        _ => {}
                    }
                    return Ok(());
                }
                self.process_notification(&method, params).await
            }
        }
    }

    pub(crate) async fn ready(
        &mut self,
        native_scope: String,
        thread_id: String,
        effective: Value,
    ) -> Result<()> {
        self.native_scope = native_scope.clone();
        self.status.thread_id = Some(thread_id.clone());
        self.thread_model = effective["model"].as_str().map(str::to_owned);
        let (native_id, data) =
            eliot_plugin::session::ready_event("codex", native_scope, thread_id, effective);
        self.commit_event("session.ready", native_id, data).await?;
        self.status.ready = true;
        Ok(())
    }
    pub(crate) async fn associate_turn(
        &mut self,
        command_id: String,
        turn_id: String,
        model: Option<String>,
        effort: Option<String>,
    ) -> Result<BoxFuture<'static, Result<()>>> {
        self.status.active_command_id = Some(command_id.clone());
        self.status.active_turn_id = Some(turn_id.clone());
        self.final_text = None;
        self.turn_has_work_or_uncertain_effects = false;
        self.turn_usage = None;
        self.first_call_usage.associate_turn(&turn_id);
        self.usage_window
            .associate_turn(&turn_id, model.as_deref().or(self.thread_model.as_deref()));
        let thread_id = self.status.thread_id.as_deref().unwrap_or_default();
        let native_id = event_id(thread_id, &turn_id, &turn_id, "turn.started")?;
        // Report the model/effort the native turn request actually carried,
        // so the Store readback shows the carried values instead of the
        // overlay's absent overrides. Omitted when unknown: nothing is
        // invented.
        let mut data = json!({"command_id": command_id, "turn_id": turn_id});
        if let Some(model) = model.as_deref().filter(|model| !model.trim().is_empty()) {
            data["model"] = json!(model);
        }
        if let Some(effort) = effort.as_deref().filter(|effort| !effort.trim().is_empty()) {
            data["effort"] = json!(effort);
        }
        self.commit_event("turn.started", native_id, data).await?;
        // SEND waits for this exact prefix on the command side. Later facts
        // can already be retained while the daemon is disconnected.

        Ok(Box::pin(self.sink.publication_barrier()))
    }
    pub(super) async fn commit_context_compacted(
        &mut self,
        thread_id: &str,
        turn_id: &str,
        item_id: &str,
    ) -> Result<()> {
        validate_thread_and_turn(&self.status, thread_id, turn_id)?;
        let native_id = event_id(thread_id, turn_id, item_id, "session.context.compacted")?;
        let mut data = json!({"native_turn_id": turn_id});
        if self.status.active_turn_id.as_deref() == Some(turn_id) {
            data["turn_id"] = json!(turn_id);
        }
        self.commit_event("session.context.compacted", native_id, data)
            .await
    }

    pub(super) async fn commit_event(
        &mut self,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<()> {
        self.stream_source()
            .commit_event(kind, native_id, data)
            .await
    }

    pub(super) async fn record_gap(&mut self, reason: &str) -> Result<()> {
        self.stream_source().record_gap(reason).await
    }

    pub(super) fn stream_source(&mut self) -> StreamSource<'_> {
        StreamSource {
            sink: &mut self.sink,
            host: &self.host,
            credential: &self.credential,
            agent_id: &self.agent_id,
            generation: self.generation,
            harness: "Codex",
            id_prefix: "codex",
            families: &["session", "turn", "message", "tool", "request"],
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.status.source_unknown,
            batch_unknown: &mut self.status.batch_unknown,
            failure: &mut self.status.failure,
        }
    }
}

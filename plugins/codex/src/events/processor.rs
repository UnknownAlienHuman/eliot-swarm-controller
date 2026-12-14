use super::*;

pub(super) struct EventProcessor {
    pub(super) native: NativeClient,
    pub(super) host: PeerClient,
    preview: eliot_plugin::turn_preview::PreviewSender,
    pub(super) sink: CommitSink,
    publication: Option<watch::Receiver<eliot_plugin::peer::AgentPublicationState>>,
    pub(super) credential: String,
    pub(super) agent_id: String,
    pub(super) generation: i64,
    pub(super) secrets: Vec<String>,
    pub(super) status: EventStatus,
    buffer: EarlyEventBuffer<BufferedNativeFrame>,
    pub(super) pending_requests: HashMap<String, PendingNativeRequest>,
    pub(super) transport_requests: HashMap<String, String>,
    pub(super) resolved_transport_ids: HashSet<String>,
    pub(super) resolved_transport_order: VecDeque<String>,
    gap_number: u64,
    pub(super) accept_frames: bool,
    pub(super) loss_reason: Option<String>,
    stop_drain: StopDrain,
    restart_readback: Option<RestartReadback>,
    pub(super) writes_blocked: bool,
    pub(super) gap_reported: bool,
    pub(super) final_text: Option<String>,
    pub(super) open_tools: BTreeMap<String, String>,
    pub(super) turn_has_work_or_uncertain_effects: bool,
    /// Usage baseline and latest cumulative snapshot for the exact active
    /// turn, from `thread/tokenUsage/updated`. The baseline is the cumulative
    /// `total` minus the first observed per-response `last` (the thread total
    /// as the turn started); the latest is the newest cumulative `total`.
    /// The terminal `turn.completed` reports latest-minus-baseline, so a
    /// repeated notification cannot double count and raw `last` values are
    /// never summed.
    pub(super) turn_usage: Option<TurnUsageSnapshots>,
    pub(super) late_turn_usage: Option<(String, Option<TurnUsageSnapshots>)>,
    pub(super) first_call_usage: FirstCallUsage,
    thread_model: Option<String>,
    pub(super) usage_window: ContextWindowTracker,
    /// Latest merged session-scoped snapshot from
    /// `thread/tokenUsage/updated`: the cumulative per-thread `total` and
    /// `modelContextWindow` capacity. Never turn expenditure; reported to the
    /// live projection on every newer update.
    pub(super) session_usage: Option<SessionUsage>,
    /// Exact active turn that supplied the latest sample, if any.
    pub(super) session_usage_turn: Option<String>,
    /// Unique native id sequence for transient retry/error notices.
    pub(super) notice_seq: u64,
    pub(super) unclassified_deduper: UnclassifiedDeduper,
    pub(super) warnings: warnings::Warnings,
    pub(super) publish_account_quota: bool,
    pub(super) last_quota: Option<eliot_core::api::harness::QuotaObservation>,
    pub(super) native_scope: String,
    pub(super) codex_home: Option<std::path::PathBuf>,
    pub(super) child_bindings: HashMap<String, ChildBinding>,
    pub(super) child_states: HashMap<String, ChildState>,
    pub(super) child_buffers: HashMap<String, VecDeque<BufferedNativeFrame>>,
    pub(super) child_buffer_bytes: usize,
    pub(super) unavailable_children: HashMap<String, UnavailableChild>,
    pub(super) child_early_lost: HashSet<String>,
    pub(super) child_pending: HashMap<String, ChildRegistration>,
    pub(super) child_readbacks: JoinSet<ChildReadback>,
    pub(super) child_terminal_readbacks: HashSet<String>,
    pub(super) children: ChildThreads,
    /// The native transport itself was lost (queue overflow, unplanned close,
    /// malformed frame, unplanned reader end): facts may be missing, so the source
    /// is marked `stale` once drained, alongside any recorded gap.
    /// Semantic/normalization gaps never set this.
    pub(super) transport_loss: bool,
    /// The one accompanying `stale` update was attempted (never replayed).
    source_health_attempted: bool,
    pub(super) deadline_activity: Option<watch::Sender<AgentDeadlineActivity>>,
    progress: eliot_plugin::runtime_progress::RuntimeProgressPulse,
}

pub(super) struct RestartReadback {
    pub(super) replacement: NativeClient,
    pub(super) retiring: watch::Receiver<bool>,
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
            native,
            host,
            preview,
            sink,
            publication: None,
            credential: config.credential,
            agent_id: config.agent_id,
            generation: config.generation,
            secrets: config.secrets,
            status: EventStatus::default(),
            buffer: EarlyEventBuffer::new(),
            pending_requests: HashMap::new(),
            transport_requests: HashMap::new(),
            resolved_transport_ids: HashSet::new(),
            resolved_transport_order: VecDeque::new(),
            gap_number: 0,
            accept_frames: true,
            loss_reason: None,
            stop_drain: StopDrain::default(),
            restart_readback: None,
            writes_blocked: false,
            gap_reported: false,
            final_text: None,
            turn_has_work_or_uncertain_effects: false,
            open_tools: BTreeMap::new(),
            turn_usage: None,
            late_turn_usage: None,
            first_call_usage: FirstCallUsage::default(),
            thread_model: None,
            usage_window: ContextWindowTracker::default(),
            session_usage: None,
            session_usage_turn: None,
            notice_seq: 0,
            unclassified_deduper: UnclassifiedDeduper::default(),
            warnings: warnings::Warnings::default(),
            publish_account_quota: config.publish_account_quota,
            last_quota: None,
            native_scope: config.native_scope.clone(),
            codex_home: config.codex_home,
            child_bindings: HashMap::new(),
            child_states: HashMap::new(),
            child_buffers: HashMap::new(),
            child_buffer_bytes: 0,
            unavailable_children: HashMap::new(),
            child_early_lost: HashSet::new(),
            child_pending: HashMap::new(),
            child_readbacks: JoinSet::new(),
            child_terminal_readbacks: HashSet::new(),
            children: ChildThreads::default(),
            transport_loss: false,
            source_health_attempted: false,
            deadline_activity: config.deadline_activity,
            progress: eliot_plugin::runtime_progress::RuntimeProgressPulse::default(),
        }
    }

    async fn handle_control(&mut self, control: Control) -> bool {
        match control {
            Control::CodexHome { path, reply } => {
                self.codex_home = Some(path);
                let _ = reply.send(Ok(()));
                true
            }
            Control::Ready {
                native_scope,
                thread_id,
                effective,
                reply,
            } => {
                let result = self.ready(native_scope, thread_id, effective).await;
                let _ = reply.send(result);
                true
            }
            Control::AssociateTurn {
                command_id,
                turn_id,
                context,
                model,
                effort,
                reply,
            } => {
                let result = self
                    .associate_turn(command_id, turn_id, context, model, effort)
                    .await;
                let _ = reply.send(result);
                true
            }
            Control::CurrentStatus { reply } => {
                let _ = reply.send(self.status.clone());
                true
            }
            Control::SettleReadback {
                thread_id,
                turn,
                final_text,
                reply,
            } => {
                let result = self.settle_readback(&thread_id, turn, final_text).await;
                let _ = reply.send(result);
                true
            }
            Control::BeginCompaction {
                command_id,
                baseline_turn_id,
                reply,
            } => {
                let result = self.begin_compaction(command_id, baseline_turn_id);
                let _ = reply.send(result);
                true
            }
            Control::AcceptCompaction { command_id, reply } => {
                let result = self.accept_compaction(&command_id).await;
                let _ = reply.send(result);
                true
            }
            Control::ClearCompaction { command_id, reply } => {
                let result = self.clear_compaction(&command_id).await;
                let _ = reply.send(result);
                true
            }
            Control::BeginStop { reply } => {
                self.stop_drain.begin();
                let _ = reply.send(Ok(()));
                true
            }
            Control::BeginRestart { .. } | Control::ReplaceTransport { .. } => {
                unreachable!("handled by the transport loop")
            }
            Control::EndStop { reply } => {
                if let StopRequest::Ready(receipt) = self.stop_drain.request(
                    reply,
                    ErrorCode::BadState,
                    "Codex stop is already waiting for native output drain",
                ) {
                    receipt.finish(self.finish_stop().await);
                }
                true
            }
            Control::ReplyRequest {
                command_id,
                request_id,
                turn_id,
                verb,
                args,
                reply,
            } => {
                let result = self
                    .reply_request(&command_id, &request_id, &turn_id, &verb, &args)
                    .await;
                let _ = reply.send(result);
                true
            }
            Control::Close { reply } => {
                self.stop_drain.fail_pending("Codex");
                let _ = reply.send(());
                false
            }
        }
    }

    fn require_idle_restart(&self) -> Result<()> {
        if let Some(reason) = self.status.failure.as_ref().or(self.loss_reason.as_ref()) {
            return Err(Error::new(ErrorCode::NativeNotDispatched, reason.clone()));
        }
        if !self.status.ready
            || self.status.active_turn_id.is_some()
            || self.status.active_command_id.is_some()
            || self.status.compaction.is_some()
            || self.status.source_unknown
            || !self.pending_requests.is_empty()
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex event source has no confirmed idle restart boundary",
            ));
        }
        Ok(())
    }

    async fn qualify_restart_items(
        &mut self,
        frames: &NativeFrameReceiver<NativeFrame>,
    ) -> Result<bool> {
        self.require_idle_restart()?;
        if !frames.is_empty() || self.status.pending_late_item_readbacks != 0 {
            return Ok(false);
        }
        self.qualify_buffered_items().await;
        self.require_idle_restart()?;
        // A frame can arrive during normalization. Keep processing the live
        // queue and readback completions before authorizing the close.
        Ok(frames.is_empty() && self.status.pending_late_item_readbacks == 0)
    }

    pub(super) fn restart_readback(&self) -> Option<&NativeClient> {
        self.restart_readback
            .as_ref()
            .filter(|readback| *readback.retiring.borrow())
            .map(|readback| &readback.replacement)
    }

    async fn qualify_buffered_items(&mut self) {
        // No turn/start is awaiting association at this boundary. Check the
        // buffered items for exact terminal proof.
        while let Some(BufferedNativeFrame::Notification { method, params }) =
            self.buffer.take_first(|frame| {
                matches!(frame, BufferedNativeFrame::Notification { method, params }
                    if matches!(method.as_str(), "item/started" | "item/completed")
                        && params["threadId"].as_str() == self.status.thread_id.as_deref())
            })
        {
            self.normalize_owned_notification(&method, params).await;
        }
    }

    async fn handle_stream_state(&mut self, current: StreamState) {
        if self.restart_readback().is_some() {
            self.stop_drain.begin();
        }
        if current == StreamState::Open {
            return;
        }
        match current {
            StreamState::Closed => {
                if !self.stop_drain.is_planned() {
                    self.defer_gap("Codex app-server event stream closed");
                    self.transport_loss = true;
                }
            }
            StreamState::Overflow => {
                self.defer_gap("Codex app-server event queue overflowed");
                self.transport_loss = true;
            }
            StreamState::Malformed(fault) => {
                self.defer_gap(format!(
                    "Codex app-server stream contained an invalid frame ({})",
                    fault.describe()
                ));
                self.transport_loss = true;
            }
            StreamState::Open => {}
        }
    }

    async fn handle_frame(&mut self, frame: Option<NativeFrame>) {
        match frame {
            Some(NativeFrame::BestEffortNotification {
                method,
                params,
                gap,
            }) => {
                if method.starts_with("item/")
                    && method != "item/completed"
                    && let (Some(thread), Some(turn)) =
                        (params["threadId"].as_str(), params["turnId"].as_str())
                    && self.status.ready
                    && self.status.thread_id.as_deref() == Some(thread)
                    && self.status.active_turn_id.as_deref() == Some(turn)
                {
                    self.progress
                        .pulse(Some(self.host.clone()), turn, &self.credential, None);
                }
                if method == "item/agentMessage/delta"
                    && let (Some(thread), Some(turn), Some(message), Some(text)) = (
                        params["threadId"].as_str(),
                        params["turnId"].as_str(),
                        params["itemId"].as_str(),
                        params["delta"].as_str(),
                    )
                    && self.status.ready
                    && self.status.thread_id.as_deref() == Some(thread)
                {
                    if gap || self.status.active_turn_id.as_deref() != Some(turn) {
                        self.preview.gap(turn, message);
                    }
                    if self.status.active_turn_id.as_deref() == Some(turn) {
                        self.preview.offer(turn, message, text);
                    }
                }
            }
            Some(NativeFrame::Request { id, method, params }) => {
                if self.take_child_frame(&params, true) {
                    self.reject_child_request(id, &method, &params).await;
                } else if !self.status.ready || self.status.active_turn_id.is_none() {
                    self.buffer.push(
                        BufferedNativeFrame::Request { id, method, params },
                        &mut self.loss_reason,
                    );
                } else if let Err(error) = self.process_request(id, method, params).await {
                    self.stream_source()
                        .note_event_failure(&error, "Codex native request could not be normalized")
                        .await;
                }
            }
            Some(NativeFrame::Notification { method, params }) => {
                if self.take_child_frame(&params, known_notification(&method)) {
                    self.handle_child_notification(&method, params).await;
                    return;
                }
                if self.handle_late_sub_agent_activity(&method, &params) {
                    return;
                }
                self.handle_owned_notification(method, params).await;
            }
            None => {
                self.accept_frames = false;
                if self.restart_readback().is_some() {
                    // Finish anything buffered between preparation and the host
                    // committing to retirement. The old stdin is now closed.
                    self.qualify_buffered_items().await;
                }
                // The pump has failed pending RPCs before closing the queue.
                // Settle readbacks before allowing replacement.
                while let Some(readback) = self.child_readbacks.join_next().await {
                    self.apply_child_readback(readback).await;
                }
                self.stop_drain.mark_drained();
                if !self.stop_drain.is_planned() {
                    // Unplanned reader end: the transport is over.
                    self.transport_loss = true;
                }
                if !self.buffer.is_empty() {
                    self.buffer.clear();
                    self.defer_gap("Codex native events remained unassociated at stream end");
                }
                if !self.pending_requests.is_empty() {
                    self.defer_gap("Codex native requests remained unresolved at stream end");
                }
                if !self.stop_drain.is_planned() && self.loss_reason.is_none() {
                    self.defer_gap("Codex native event reader closed");
                }
                self.settle_child_tracking();
                self.report_gap_if_queue_empty(true).await;
                if let Some(receipt) = self.stop_drain.take_ready() {
                    receipt.finish(self.finish_stop().await);
                }
            }
        }
    }

    pub(super) async fn handle_owned_notification(&mut self, method: String, params: Value) {
        // Only a non-retrying error for the owned thread itself
        // can corroborate a SEND without an exact native turn ID.
        // Turn-scoped notices may belong to an earlier request.
        if method == "error"
            && self.status.ready
            && self.status.thread_id.as_deref().is_some_and(|thread| {
                params["threadId"].as_str() == Some(thread)
                    && params["turnId"].is_null()
                    && params["willRetry"] == false
                    && params["error"]["message"]
                        .as_str()
                        .is_some_and(crate::native::types::history_missing_tool_output)
            })
        {
            self.status.session_history_failure_at = Some(Instant::now());
        }
        if self.should_buffer(&method, &params) {
            self.buffer.push(
                BufferedNativeFrame::Notification { method, params },
                &mut self.loss_reason,
            );
        } else {
            self.normalize_owned_notification(&method, params).await;
        }
    }

    async fn normalize_owned_notification(&mut self, method: &str, params: Value) {
        if let Err(error) = self.process_notification(method, params).await {
            // Method and error code only: no native payload text.
            let reason = format!(
                "Codex {method} notification could not be normalized ({})",
                error.code
            );
            self.stream_source()
                .note_event_failure(&error, &reason)
                .await;
        }
    }

    async fn apply_child_readback(
        &mut self,
        readback: std::result::Result<ChildReadback, JoinError>,
    ) {
        match readback {
            Ok(readback) => self.handle_child_readback(readback).await,
            Err(_) => self.defer_gap("Codex child readback worker ended without a receipt"),
        }
    }

    pub(super) fn defer_gap(&mut self, reason: impl Into<String>) {
        if self.loss_reason.is_none() {
            self.loss_reason = Some(reason.into());
        }
    }

    async fn report_gap_if_queue_empty(&mut self, queue_empty: bool) {
        if queue_empty
            && self.transport_loss
            && !self.source_health_attempted
            && !self.writes_blocked
            && let (Some(turn), Some(command)) = (
                self.status.active_turn_id.clone(),
                self.status.active_command_id.clone(),
            )
        {
            // Drain known completions first. The lost reader can no longer
            // prove the outcome of anything still open.
            let _ = self.close_open_tools(&turn, &command).await;
        }
        if queue_empty
            && !self.gap_reported
            && !self.writes_blocked
            && let Some(reason) = self.loss_reason.clone()
        {
            let _ = self.record_gap(&reason).await;
        }
        if queue_empty && self.transport_loss {
            self.report_native_transport_loss().await;
        }
    }

    /// One explicit `stale` health update for a lost native transport, through the
    /// existing `source.health` mechanism. Attempted once and never replayed.
    async fn report_native_transport_loss(&mut self) {
        if self.source_health_attempted {
            return;
        }
        self.source_health_attempted = true;
        let request = json!({
            "credential": self.credential.clone(),
            "agent_id": self.agent_id.clone(),
            "generation": self.generation,
            "source": "stream",
            "health": "stale",
        });
        let _ = self
            .host
            .call("source.health", request, Instant::now() + EVENT_DEADLINE)
            .await;
    }

    fn should_buffer(&self, method: &str, params: &Value) -> bool {
        if self.is_repeated_terminal(method, params) {
            return false;
        }
        // During retirement there is no new association to wait for. Outside
        // retirement, only the last settled turn can bypass idle buffering.
        if matches!(method, "item/started" | "item/completed")
            && self.status.ready
            && params.get("threadId").and_then(Value::as_str) == self.status.thread_id.as_deref()
            && (self.restart_readback().is_some()
                || params
                    .get("turnId")
                    .and_then(Value::as_str)
                    .is_some_and(|turn| self.is_last_terminal_turn(turn)))
        {
            return false;
        }
        if method == "serverRequest/resolved"
            && params
                .get("requestId")
                .and_then(|id| transport_key(id).ok())
                .is_some_and(|key| self.resolved_transport_ids.contains(&key))
        {
            return false;
        }
        // Session-scoped usage is never held for a turn: once ready it is
        // folded and committed immediately, even while idle.
        if method == "thread/tokenUsage/updated" {
            return !self.status.ready;
        }
        if method == "account/rateLimits/updated" {
            return self.publish_account_quota && !self.status.ready;
        }
        if method == "warning" {
            return !self.status.ready && params.get("threadId").is_some_and(Value::is_string);
        }
        if method == "mcpServer/startupStatus/updated" {
            return !self.status.ready
                && params.get("status").and_then(Value::as_str) == Some("failed")
                && params.get("threadId").is_some_and(Value::is_string);
        }
        if self.compaction_notification_matches(method, params) {
            return false;
        }
        (matches!(
            method,
            "turn/started"
                | "turn/completed"
                | "item/started"
                | "item/completed"
                | "serverRequest/resolved"
                | "error"
        ) || (known_notification(method) && turn_activity_notification(method)))
            && (!self.status.ready || self.status.active_turn_id.is_none())
    }

    async fn ready(
        &mut self,
        native_scope: String,
        thread_id: String,
        effective: Value,
    ) -> Result<()> {
        if self.status.ready || thread_id.trim().is_empty() || !effective.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex readiness requires one exact thread and effective settings",
            ));
        }
        if self
            .status
            .thread_id
            .as_deref()
            .is_some_and(|observed| observed != thread_id)
        {
            self.record_gap("Codex thread/start response disagreed with thread/started")
                .await?;
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Codex thread identity did not match its start notification",
            ));
        }
        if self.writes_blocked {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex event source acknowledgement is unresolved",
            ));
        }
        if let Some(failure) = &self.status.failure {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("Codex event source failed before readiness: {failure}"),
            ));
        }
        self.native_scope = native_scope.clone();
        self.status.thread_id = Some(thread_id.clone());
        self.thread_model = effective["model"].as_str().map(str::to_owned);
        let native_id = format!("codex:{thread_id}:session.ready");
        self.commit_event(
            "session.ready",
            native_id,
            json!({
                "native_scope": native_scope,
                "native_ref": thread_id,
                "effective": effective,
            }),
        )
        .await?;
        self.status.ready = true;
        self.flush_buffer().await?;
        if self.status.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex event stream has an unresolved gap",
            ));
        }
        Ok(())
    }

    async fn associate_turn(
        &mut self,
        command_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        model: Option<String>,
        effort: Option<String>,
    ) -> Result<BoxFuture<'static, Result<()>>> {
        if !self.status.ready
            || self.status.thread_id.is_none()
            || command_id.trim().is_empty()
            || turn_id.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Codex turn association requires a ready exact thread and turn",
            ));
        }
        if self.status.active_turn_id.is_some() {
            return Err(Error::new(
                ErrorCode::Busy,
                "Codex already has an associated active turn",
            ));
        }
        if self.writes_blocked {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Codex event source acknowledgement is unresolved",
            ));
        }
        if !self.open_tools.is_empty() {
            let previous = self.status.last_turn.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex open tools have no previous turn binding",
                )
            })?;
            let (turn, command) = (previous.turn_id.clone(), previous.command_id.clone());
            self.close_open_tools(&turn, &command).await?;
        }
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
        let data = turn_started_data(
            &command_id,
            &turn_id,
            model.as_deref(),
            effort.as_deref(),
            &next_input_outcomes(&context, &command_id),
        );
        self.commit_event("turn.started", native_id, data).await?;
        // SEND waits for this exact prefix on the command side. Later facts
        // can already be retained while the daemon is disconnected.
        let receipt = self.sink.publication_barrier();
        self.flush_buffer().await?;
        Ok(Box::pin(receipt))
    }

    pub(super) async fn flush_buffer(&mut self) -> Result<()> {
        while let Some(frame) = self.buffer.front() {
            let should_buffer = match frame {
                BufferedNativeFrame::Notification { method, params } => {
                    self.should_buffer(method, params)
                }
                BufferedNativeFrame::Request { .. } => {
                    !self.status.ready || self.status.active_turn_id.is_none()
                }
            };
            if should_buffer {
                break;
            }
            let frame = self.buffer.pop_front().expect("buffer head was checked");
            let child = match &frame {
                BufferedNativeFrame::Notification { method, params } => {
                    self.take_child_frame(params, known_notification(method))
                }
                BufferedNativeFrame::Request { params, .. } => self.take_child_frame(params, true),
            };
            if child {
                match frame {
                    BufferedNativeFrame::Request { id, method, params } => {
                        self.reject_child_request(id, &method, &params).await;
                    }
                    BufferedNativeFrame::Notification { method, params } => {
                        self.handle_child_notification(&method, params).await;
                    }
                }
                continue;
            }
            let result = match frame {
                BufferedNativeFrame::Notification { method, params } => {
                    if self.handle_late_sub_agent_activity(&method, &params) {
                        continue;
                    }
                    self.process_notification(&method, params).await
                }
                BufferedNativeFrame::Request { id, method, params } => {
                    self.process_request(id, method, params).await
                }
            };
            if let Err(error) = result {
                return Err(self
                    .stream_source()
                    .buffered_failure(error, "Buffered Codex native frame could not be normalized")
                    .await);
            }
            if self.writes_blocked {
                break;
            }
        }
        Ok(())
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

pub(super) async fn run(
    mut frames: NativeFrameReceiver<NativeFrame>,
    mut stream: watch::Receiver<StreamState>,
    mut processor: EventProcessor,
    mut controls: mpsc::Receiver<Control>,
    status_tx: watch::Sender<EventStatus>,
) {
    processor.publication = processor.sink.start_agent_publication(EVENT_DEADLINE);
    let mut input_failure_reported = false;
    let mut restart = None::<(RestartReadback, oneshot::Sender<Result<()>>)>;
    loop {
        let accept_frames = processor.accept_frames;
        tokio::select! {
            error = async {
                match processor.publication.as_mut() {
                    Some(publication) => eliot_plugin::peer::AgentPublicationState::wait_for_failure(publication).await,
                    None => std::future::pending::<Error>().await,
                }
            } => {
                processor.publication = None;
                processor.writes_blocked = true;
                processor.status.source_unknown = true;
                processor.status.batch_unknown |= error.failure_where.as_deref() != Some("plugin.events.put");
                processor.status.failure.get_or_insert_with(|| (*error.message).clone());
            }
            changed = stream.changed(), if accept_frames => {
                let current = match changed {
                    Ok(()) => *stream.borrow_and_update(),
                    Err(_) => StreamState::Closed,
                };
                processor.handle_stream_state(current).await;
            }
            control = controls.recv() => {
                match control {
                    Some(Control::BeginRestart { readback, reply }) => {
                        if restart.as_ref().is_some_and(|(_, pending)| !pending.is_closed()) {
                            let _ = reply.send(Err(Error::new(
                                ErrorCode::NativeNotDispatched,
                                "Codex idle restart is already being prepared",
                            )));
                        } else {
                            restart = Some((readback, reply));
                        }
                    }
                    Some(Control::ReplaceTransport { native, frames: replacement, stream: replacement_stream, reply }) => {
                        let result = if processor.stop_drain.is_drained() {
                            processor.require_idle_restart()
                        } else {
                            Err(Error::new(ErrorCode::Unknown, "Codex old event stream has not drained"))
                        };
                        if result.is_ok() {
                            frames = replacement;
                            stream = replacement_stream;
                            processor.native = native;
                            processor.stop_drain = StopDrain::default();
                            processor.restart_readback = None;
                            processor.accept_frames = true;
                            processor.status.network_permission_revoked = false;
                            processor.resolved_transport_ids.clear();
                            processor.resolved_transport_order.clear();
                            processor.status.native_drained = false;
                            let _ = status_tx.send(processor.status.clone());
                        }
                        let _ = reply.send(result);
                    }
                    Some(control) => {
                        if !processor.handle_control(control).await {
                            break;
                        }
                    }
                    None => break,
                }
            }
            Some(readback) = processor.child_readbacks.join_next(), if !processor.child_readbacks.is_empty() => {
                processor.apply_child_readback(readback).await;
            }
            frame = frames.recv(), if accept_frames => {
                if frame.is_none() {
                    let current = *stream.borrow_and_update();
                    processor.handle_stream_state(current).await;
                }
                processor.handle_frame(frame).await;
            }
        }
        if frames.is_empty() {
            // Give any already queued spawn announcements first claim on the
            // early frames, then resolve remaining ancestry by native readback.
            processor.reconcile_unannounced_children(&frames);
            processor
                .report_gap_if_queue_empty(
                    frames.is_empty() && processor.child_readbacks.is_empty(),
                )
                .await;
        }
        if let Some((readback, reply)) = restart.take()
            && !reply.is_closed()
        {
            match processor.qualify_restart_items(&frames).await {
                Ok(false) => restart = Some((readback, reply)),
                Ok(true) => {
                    if reply.send(Ok(())).is_ok() {
                        processor.restart_readback = Some(readback);
                    }
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                }
            }
        }
        // Full gaps close the Store gate when committed. A batch failure can
        // latch input locally without such a gap. Report that before exposing
        // the latch to the command actor.
        if processor.status.failure.is_some()
            && (!processor.gap_reported || processor.status.batch_unknown)
            && !input_failure_reported
        {
            input_failure_reported = true;
            let request = json!({
                "credential": processor.credential,
                "agent_id": processor.agent_id,
                "generation": processor.generation,
                "source": "stream",
                "health": "error",
            });
            let _ = processor
                .host
                .call("source.health", request, Instant::now() + EVENT_DEADLINE)
                .await;
        }
        processor.status.native_drained = processor.stop_drain.is_drained();
        let _ = status_tx.send(processor.status.clone());
    }
}

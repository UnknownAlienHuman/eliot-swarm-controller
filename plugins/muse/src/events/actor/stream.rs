use super::*;

impl EventProcessor {
    pub(super) async fn handle_stream_state(&mut self, current: StreamState) {
        if current == StreamState::Open {
            return;
        }
        match current {
            StreamState::Closed => {
                if !self.stop_drain.is_planned() {
                    self.defer_gap("Muse session host event stream closed");
                    self.transport_loss = true;
                }
            }
            StreamState::Overflow => {
                self.defer_gap("Muse session host event queue overflowed");
                self.transport_loss = true;
            }
            StreamState::Malformed(fault) => {
                self.defer_gap(format!(
                    "Muse session host stream fault ({})",
                    fault.describe()
                ));
                self.transport_loss = true;
            }
            StreamState::Open => {}
        }
    }

    pub(super) fn bind_view_session(&mut self, session_id: &str) -> Result<()> {
        if session_id.trim().is_empty()
            || self
                .status
                .session_id
                .as_deref()
                .is_some_and(|owned| owned != session_id)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse view-health readback named another session",
            ));
        }
        self.status.session_id = Some(session_id.to_owned());
        Ok(())
    }

    pub(super) fn reestablish_idle(&mut self, session_id: &str) -> Result<bool> {
        if self.status.session_id.as_deref() != Some(session_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse idle readback named another session",
            ));
        }
        if self.writes_blocked {
            return Ok(false);
        }
        let had_turn = self.status.active_turn_id.take().is_some();
        self.status.active_command_id = None;
        self.active_native_command_id = None;
        self.turn_completion_usage = None;
        if had_turn {
            self.pending_requests.clear();
            self.observe();
        }
        let cleared = self.status.clear_stale_idle_latch();
        let gate_held = std::mem::replace(&mut self.status.needs_idle_proof, false);
        if cleared {
            self.gap_reported = false;
            self.view_stale_reported = false;
        }
        Ok(had_turn || cleared || gate_held)
    }

    /// Record the native projection gap (E46). Recovery, retries and turn
    /// settlement are daemon responsibilities; this translator only latches
    /// the native evidence loss and keeps subsequent snapshot reads truthful.
    pub(super) async fn view_unavailable(
        &mut self,
        session_id: &str,
        reason: NativeHistoryNoneReason,
    ) -> Result<()> {
        if self.status.session_id.as_deref() != Some(session_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse view-health readback named another session",
            ));
        }
        let new_episode = !self.status.view_unavailable;
        let reason_label = format!("{reason:?}");
        self.status.view_unavailable = true;
        self.status.view_unavailable_reason = Some(reason);
        self.status.source_unknown = true;
        if new_episode && !self.writes_blocked {
            // The projection failure is distinct from an earlier transport gap.
            self.gap_reported = false;
            self.record_gap(&format!(
                "{} ({reason_label})",
                crate::capabilities::VIEW_UNAVAILABLE_REASON_PREFIX
            ))
            .await?;
        }
        self.report_view_stale().await;
        Ok(())
    }

    pub(super) async fn handle_frame(&mut self, frame: Option<NativeFrame>) -> bool {
        match frame {
            Some(NativeFrame::BestEffortNotification { .. }) => {}
            Some(NativeFrame::Request { id, method, params }) => {
                if !self.status.ready || self.status.active_turn_id.is_none() {
                    self.buffer.push(
                        BufferedNativeFrame::Request { id, method, params },
                        &mut self.loss_reason,
                    );
                } else if let Err(error) = self.process_request(id, method, params).await {
                    self.status.source_unknown = true;
                    if !self.gap_reported
                        && !self.writes_blocked
                        && error.failure_where.as_deref() != Some("plugin.events.put")
                    {
                        let _ = self
                            .record_gap("Muse native request could not be normalized")
                            .await;
                    }
                    if self.status.failure.is_none() {
                        self.status.failure = Some(*error.message);
                    }
                }
            }
            Some(NativeFrame::Notification { method, params }) => {
                if let Err(error) = self.intake_notification(&method, params).await {
                    self.status.source_unknown = true;
                    if !self.gap_reported
                        && !self.writes_blocked
                        && error.failure_where.as_deref() != Some("plugin.events.put")
                    {
                        // Method and error code only: no native payload text.
                        // The rejection diagnostics name the method so the
                        // next send names the failing frame instead of an
                        // empty snapshot.
                        let reason = format!(
                            "Muse {method} notification could not be normalized ({})",
                            error.code
                        );
                        let _ = self.record_gap(reason.as_str()).await;
                    }
                    if self.status.failure.is_none() {
                        self.status.failure = Some(*error.message);
                    }
                }
            }
            None => {
                self.stop_drain.mark_drained();
                self.accept_frames = false;
                if !self.buffer.is_empty() {
                    self.buffer.clear();
                    self.defer_gap("Muse native events remained unassociated at stream end");
                }
                if !self.pending_requests.is_empty() {
                    self.defer_gap("Muse native requests remained unresolved at stream end");
                }
                if !self.stop_drain.is_planned() && self.loss_reason.is_none() {
                    self.defer_gap("Muse native event reader closed");
                }
                if !self.stop_drain.is_planned() {
                    self.transport_loss = true;
                }
                self.report_gap_if_queue_empty(true).await;
                if let Some(receipt) = self.stop_drain.take_ready() {
                    receipt.finish(self.finish_stop().await);
                }
            }
        }
        true
    }

    async fn intake_notification(&mut self, method: &str, params: Value) -> Result<()> {
        if method == "view/gap"
            && !self.status.view_unavailable
            && !self.writes_blocked
            && let Ok(gap) = serde_json::from_value::<crate::native::types::NativeViewGapNotification>(
                params.clone(),
            )
            && self.status.session_id.as_ref() == Some(&gap.session_id)
            && let Some(events) = self
                .inbox
                .await_reply(crate::host::read_view_gap(
                    &self.native,
                    &gap,
                    Instant::now() + EVENT_DEADLINE,
                ))
                .await
        {
            for event in events {
                self.intake_fact(event.method, event.params).await?;
            }
            return Ok(());
        }
        self.intake_fact(method.to_owned(), params).await
    }

    async fn intake_fact(&mut self, method: String, params: Value) -> Result<()> {
        if method == "log/record" && model::signal(&params).is_none() {
            return Ok(());
        }
        if self.should_buffer(&method, &params) {
            self.buffer.push(
                BufferedNativeFrame::Notification { method, params },
                &mut self.loss_reason,
            );
            return Ok(());
        }
        self.process_notification(method, params).await
    }

    pub(super) fn defer_gap(&mut self, reason: impl Into<String>) {
        if self.loss_reason.is_none() {
            self.loss_reason = Some(reason.into());
        }
    }

    pub(super) async fn report_gap_if_queue_empty(&mut self, queue_empty: bool) {
        if queue_empty
            && !self.gap_reported
            && !self.writes_blocked
            && let Some(reason) = self.loss_reason.clone()
        {
            let _ = self.record_gap(&reason).await;
        }
        if queue_empty && self.transport_loss {
            self.report_view_stale().await;
        }
    }

    fn should_buffer(&self, method: &str, params: &Value) -> bool {
        if method == "session/viewHealthChanged" {
            return self.status.session_id.is_none();
        }
        if matches!(method, "turn/started" | "turn/modelAttemptStarted") {
            if !self.status.ready {
                return true;
            }
            return params["commandId"]
                .as_str()
                .is_some_and(|id| self.pending_command(id))
                || native_notification_turn_id(params)
                    .is_some_and(|id| self.pending_native_turn_matches(id));
        }
        if native_notification_turn_id(params)
            .is_some_and(|turn_id| self.uncertain_native_turns.contains(turn_id))
        {
            return false;
        }
        matches!(
            method,
            "turn/completed"
                | "log/record"
                | "item/started"
                | "item/updated"
                | "item/completed"
                | "approval/resolved"
                | "approval/updated"
                | "userInput/settled"
        ) && (!self.status.ready
            || native_notification_turn_id(params)
                .is_some_and(|id| self.pending_native_turn_matches(id)))
    }

    pub(super) fn pending_native_turn_matches(&self, turn_id: &str) -> bool {
        // Before the acknowledgement a fresh MSP turn derives its id from
        // the caller's UUID. The exact acknowledged id supersedes that.
        self.pending_send.as_ref().is_some_and(|send| {
            send.binding.turn_id.as_ref().unwrap_or(&send.binding.native_command_id) == turn_id
                || self.buffer.iter().any(|frame| matches!(frame,
                    BufferedNativeFrame::Notification { method, params }
                    if method == "turn/started" && params["commandId"] == send.binding.native_command_id
                        && params["turnId"] == turn_id && params["sessionId"].as_str() == self.status.session_id.as_deref()))
        })
    }

    pub(super) async fn ready(
        &mut self,
        native_scope: String,
        session_id: String,
        effective: Value,
    ) -> Result<()> {
        if self.status.ready || session_id.trim().is_empty() || !effective.is_object() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Muse readiness requires one exact session and effective settings",
            ));
        }
        if self
            .status
            .session_id
            .as_deref()
            .is_some_and(|observed| observed != session_id)
        {
            self.record_gap("Muse start response disagreed with session/started")
                .await?;
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse session identity did not match its start notification",
            ));
        }
        if self.writes_blocked {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse event source acknowledgement is unresolved",
            ));
        }
        self.status.session_id = Some(session_id.clone());
        self.flush_buffered_health().await?;
        if self.status.view_unavailable {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse native view is unavailable before readiness",
            ));
        }
        self.provider_subscription = Some(
            self.inbox
                .await_reply(model::subscribe(
                    &self.native,
                    &session_id,
                    Instant::now() + Duration::from_secs(5),
                ))
                .await?,
        );
        let native_id = format!("muse:{session_id}:session.ready");
        self.commit_event(
            "session.ready",
            native_id,
            json!({
                "native_scope": native_scope,
                "native_ref": session_id,
                "effective": effective,
            }),
        )
        .await?;
        self.status.ready = true;
        if self.status.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse event source is incomplete before readiness",
            ));
        }
        self.flush_buffer().await?;
        if self.status.failure.is_some() {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Muse event stream has an unresolved gap",
            ));
        }
        Ok(())
    }

    pub(super) async fn flush_buffer(&mut self) -> Result<()> {
        self.flush_buffered_health().await?;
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
            // Buffered flushes already run inside frame/control processing,
            // so they must not re-enter the live queues.
            self.process_buffered_frame(frame).await?;
            if self.writes_blocked {
                break;
            }
        }
        Ok(())
    }

    /// Session health is independent of turn association. Keep every request
    /// and other deferred frame in its original order, including on errors.
    pub(super) async fn flush_buffered_health(&mut self) -> Result<()> {
        if self.status.session_id.is_none() {
            return Ok(());
        }
        while let Some(frame) = self.buffer.take_first(|frame| {
            matches!(
                frame, BufferedNativeFrame::Notification { method, .. }
                    if method == "session/viewHealthChanged"
            )
        }) {
            // Buffered flushes already run inside frame/control processing,
            // so they must not re-enter the live queues.
            self.process_buffered_frame(frame).await?;
            if self.writes_blocked {
                break;
            }
        }
        Ok(())
    }

    async fn process_buffered_frame(&mut self, frame: BufferedNativeFrame) -> Result<()> {
        // Method and error code only: no native payload text.
        let label = match &frame {
            BufferedNativeFrame::Notification { method, .. } => {
                format!("Buffered Muse {method} notification could not be normalized")
            }
            BufferedNativeFrame::Request { method, .. } => {
                format!("Buffered Muse {method} request could not be normalized")
            }
        };
        let result = match frame {
            BufferedNativeFrame::Notification { method, params } => {
                self.process_notification(method, params).await
            }
            BufferedNativeFrame::Request { id, method, params } => {
                self.process_request(id, method, params).await
            }
        };
        if let Err(error) = result {
            let reason = format!("{label} ({})", error.code);
            return Err(self.stream_source().buffered_failure(error, &reason).await);
        }
        Ok(())
    }
}

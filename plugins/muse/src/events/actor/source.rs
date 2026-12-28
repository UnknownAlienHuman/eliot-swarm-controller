use super::*;

impl EventProcessor {
    pub(super) async fn record_unclassified_native(
        &mut self,
        site: &'static str,
        native_tag: &str,
    ) -> Result<()> {
        let native_id = format!("muse-unclassified:{}", ulid::Ulid::generate());
        self.commit_event(
            UNCLASSIFIED_NATIVE_EVENT,
            native_id,
            unclassified(site, native_tag),
        )
        .await
    }

    pub(super) async fn commit_event(
        &mut self,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<()> {
        if let Some(source) = &self.task {
            if eliot_core::TaskSourceBatch::is_progress_kind(kind) {
                return Ok(());
            }
            if self.writes_blocked {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse Task source coverage is unresolved",
                ));
            }
            return source
                .retain(self.status.task_input_scope.as_ref(), kind, native_id, data)
                .await;
        }
        self.stream_source()
            .commit_event(kind, native_id, data)
            .await
    }

    pub(super) async fn report_view_stale(&mut self) {
        if self.task.is_some() {
            return;
        }
        if !std::mem::replace(&mut self.view_stale_reported, true) {
            self.set_source_health("stale", Instant::now() + EVENT_DEADLINE)
                .await;
        }
    }

    async fn set_source_health(&mut self, health: &str, deadline: Instant) -> bool {
        let update =
            SourceHealthUpdate::new(self.agent_id.clone(), self.generation, "stream", health);
        let Ok(mut request) = serde_json::to_value(&update) else {
            self.status.source_unknown = true;
            return false;
        };
        if update.validate().is_err() {
            self.status.source_unknown = true;
            return false;
        }
        request["credential"] = json!(self.credential);
        let acknowledgement = self.host.call("source.health", request, deadline).await;
        if acknowledgement.as_ref().is_ok_and(|value| {
            serde_json::from_value::<SourceHealthUpdate>(value.clone())
                .is_ok_and(|ack| ack == update)
        }) {
            return true;
        }

        self.status.source_unknown = true;
        false
    }

    pub(super) async fn record_gap(&mut self, reason: &str) -> Result<()> {
        if let Some(source) = &self.task {
            if !self.gap_reported
                && let Some(turn) = self.status.active_turn_id.as_deref()
            {
                let session = self.status.session_id.as_deref().unwrap_or_default();
                let id = event_id(session, turn, turn, "turn.unknown")?;
                source
                    .retain(
                        self.status.task_input_scope.as_ref(),
                        "turn.unknown",
                        id,
                        json!({"turn_id": turn, "reason": reason}),
                    )
                    .await?;
            }
            self.gap_reported = true;
            self.writes_blocked = true;
            self.status.source_unknown = true;
            self.status.failure = Some(reason.to_owned());
            return Err(Error::new(ErrorCode::SourceIntegrity, reason));
        }
        self.stream_source().record_gap(reason).await
    }

    pub(super) async fn record_coverage_gap(
        &mut self,
        reason: &str,
        families: &[&str],
    ) -> Result<()> {
        if self.task.is_some() {
            return self.record_gap(reason).await;
        }
        self.stream_source()
            .record_coverage_gap(reason, families)
            .await
    }

    /// The shared stream-commit half of this processor.
    pub(super) fn stream_source(&mut self) -> StreamSource<'_> {
        self.stream_source_and_messages().0
    }

    pub(super) fn stream_source_and_messages(&mut self) -> (StreamSource<'_>, &mut TurnMessages) {
        let source = StreamSource {
            sink: &mut self.sink,
            host: &self.host,
            credential: &self.credential,
            agent_id: &self.agent_id,
            generation: self.generation,
            harness: "Muse",
            id_prefix: "muse",
            families: &["session", "turn", "message", "tool", "request"],
            writes_blocked: &mut self.writes_blocked,
            gap_reported: &mut self.gap_reported,
            gap_number: &mut self.gap_number,
            source_unknown: &mut self.status.source_unknown,
            batch_unknown: &mut self.status.batch_unknown,
            failure: &mut self.status.failure,
        };
        (source, &mut self.messages)
    }
}

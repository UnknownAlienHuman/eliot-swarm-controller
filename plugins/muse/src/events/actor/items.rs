use super::*;

impl EventProcessor {
    /// Ordinary lifecycle items can commit only against their active turn.
    /// A different exact turn requires a terminal receipt from this session.
    pub(super) async fn admit_ordinary_item(
        &mut self,
        site: &'static str,
        session_id: &str,
        item: &NativeItem,
    ) -> Result<bool> {
        if self.status.session_id.as_deref() != Some(session_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse notification did not belong to the owned native session",
            ));
        }
        let Some(turn_id) = item.turn_id.as_deref() else {
            // Idle turn-less view items have no turn binding to normalize.
            return Ok(self.status.active_turn_id.is_some());
        };
        if turn_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse notification did not belong to the owned native session",
            ));
        }
        if self.status.active_turn_id.as_deref() == Some(turn_id) {
            return Ok(true);
        }
        if item.item_id.trim().is_empty()
            || item.kind.trim().is_empty()
            || item.status.trim().is_empty()
            || item.revision <= 0
        {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                "Muse late item did not carry a valid identity and revision",
            ));
        }
        if self.proves_terminal_item_turn(session_id, turn_id).await {
            self.record_unclassified_native(site, &item.kind).await?;
            return Ok(false);
        }
        Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Muse item was outside the exact active turn and its turn was not proven terminal",
        ))
    }

    async fn proves_terminal_item_turn(&mut self, session_id: &str, turn_id: &str) -> bool {
        if self
            .status
            .last_turn
            .as_ref()
            .is_some_and(|last| last.turn_id == turn_id && last.terminal)
        {
            return true;
        }
        if self.status.view_unavailable {
            return false;
        }
        let readback = crate::host::prove_owned_terminal_turn(
            &self.native,
            session_id,
            turn_id,
            &self.secrets,
        );
        self.inbox
            .await_reply(tokio::time::timeout_at(
                Instant::now() + EVENT_DEADLINE,
                readback,
            ))
            .await
            .is_ok_and(|result| result.unwrap_or(false))
    }

    /// A compaction item can finish after the run it summarizes has settled.
    /// Accept only the exact active or most recently completed native turn;
    /// a mismatched native turn must not be attached to the current input.
    pub(super) fn validate_compaction_binding(
        &self,
        session_id: &str,
        native_turn_id: Option<&str>,
    ) -> Result<bool> {
        if self.status.session_id.as_deref() != Some(session_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse compaction item did not belong to the owned native session",
            ));
        }
        let Some(native_turn_id) = native_turn_id else {
            return Ok(false);
        };
        if native_turn_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse compaction item carried an empty native turn id",
            ));
        }
        if self.status.active_turn_id.as_deref() == Some(native_turn_id) {
            return Ok(true);
        }
        if self
            .status
            .last_turn
            .as_ref()
            .is_some_and(|turn| turn.turn_id == native_turn_id)
        {
            return Ok(false);
        }
        Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Muse compaction item did not match the active or latest completed native turn",
        ))
    }

    /// Only the authoritative terminal compaction item with outcome
    /// `compacted` proves that context changed. The session/compact reply is
    /// admission only; its exact item UUID and trigger arrive here through the
    /// durable view lifecycle for both manual and automatic compactions.
    pub(super) async fn complete_compaction(
        &mut self,
        session_id: &str,
        item: &NativeItem,
    ) -> Result<()> {
        let active_turn = self.validate_compaction_binding(session_id, item.turn_id.as_deref())?;
        let outcome = match item.outcome.as_deref() {
            Some("compacted") => ManualCompactionOutcome::Compacted,
            Some("noop") => ManualCompactionOutcome::Noop,
            Some("failed") => ManualCompactionOutcome::Failed,
            Some("cancelled") => ManualCompactionOutcome::Cancelled,
            Some(outcome) => {
                return self
                    .record_unclassified_native("muse.compaction.outcome", outcome)
                    .await;
            }
            None => {
                return self
                    .record_gap("Muse terminal compaction item omitted its outcome")
                    .await;
            }
        };
        if item.item_id.trim().is_empty() {
            return self
                .record_gap("Muse compaction item omitted its exact item id")
                .await;
        }
        let native_turn_id = item.turn_id.as_deref();
        let identity_turn = native_turn_id.unwrap_or("session");
        let native_id = event_id(
            session_id,
            identity_turn,
            &item.item_id,
            "session.context.compacted",
        )?;
        if outcome == ManualCompactionOutcome::Compacted {
            let mut data = json!({});
            if let Some(native_turn_id) = native_turn_id {
                data["native_turn_id"] = json!(native_turn_id);
                if active_turn {
                    data["turn_id"] = json!(native_turn_id);
                }
            }
            if let Some(trigger) = item.trigger.as_deref() {
                if !matches!(trigger, "manual" | "auto") {
                    self.record_unclassified_native("muse.compaction.trigger", trigger)
                        .await?;
                }
                data["trigger"] = json!(trigger);
            }
            self.commit_event("session.context.compacted", native_id.clone(), data)
                .await?;
        }
        if !active_turn
            && item.trigger.as_deref() == Some("manual")
            && let Some(turn_id) = native_turn_id
        {
            self.status.last_manual_compaction = Some(ManualCompaction {
                turn_id: turn_id.to_owned(),
                receipt_id: native_id,
                outcome,
            });
        }
        Ok(())
    }

    /// Retain each child as an observation on its original parent turn. A
    /// workflow may still emit revisions after that turn has completed.
    pub(super) async fn observe_workflow_item(
        &mut self,
        method: &str,
        params: Value,
    ) -> Result<()> {
        let notification: NativeWorkflowItemNotification =
            serde_json::from_value(params).map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse workflow item schema is invalid",
                )
            })?;
        let session = &notification.session_id;
        if self.status.session_id.as_ref() != Some(session) {
            return self
                .record_gap("Muse workflow update named another native session")
                .await;
        }
        let item = &notification.item;
        if item.children.is_empty() {
            return Ok(());
        }
        let Some(turn) = item.turn_id.as_deref().filter(|id| !id.trim().is_empty()) else {
            return self
                .record_unclassified_native("muse.workflow.parent", "missing")
                .await;
        };
        if !self.observed_turn_starts.contains(turn) {
            return self
                .record_unclassified_native("muse.workflow.parent", "unproven")
                .await;
        }

        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        let mut invalid_child = false;
        for child in &item.children {
            let mut data = json!({
                "session_id": session,
                "turn_id": turn,
                "workflow_run_id": item.workflow_run_id,
                "item_id": item.item_id,
                "revision": item.revision,
                "child_id": child.child_id,
                "attempt": child.attempt,
                "status": child.status,
            });
            if let Some(terminal) = child.terminal.as_deref() {
                data["terminal"] = json!(terminal);
            }
            if eliot_core::workflow_child_parent(&data).is_err() {
                invalid_child = true;
                continue;
            }
            policy.redact_values(&mut data);
            let message = data.to_string();
            if message.len() > eliot_core::MAX_NATIVE_WARNING_BYTES {
                invalid_child = true;
                continue;
            }
            let identity = json!([
                method,
                notification.view_cursor,
                session,
                turn,
                item.item_id,
                item.revision,
                item.workflow_run_id,
                child.child_id,
                child.attempt,
            ]);
            let native_id = format!(
                "muse-workflow:{}",
                eliot_core::task_revision_digest(identity.to_string().as_bytes()),
            );
            // Use the existing advisory envelope so a disconnected Runtime
            // can retain this observation even across a daemon downgrade.
            self.commit_event(
                eliot_core::NATIVE_WARNING_EVENT,
                native_id,
                json!({
                    "thread_id": session,
                    "code": eliot_core::MUSE_WORKFLOW_CHILD_CODE,
                    "count": 1,
                    "message": message,
                    "truncated": false,
                }),
            )
            .await?;
        }
        if invalid_child {
            return self
                .record_unclassified_native("muse.workflow.child", "invalid_or_oversized")
                .await;
        }
        Ok(())
    }
}

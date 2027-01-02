use super::*;

pub(crate) enum SettlementPayload {
    Native(Option<Value>),
    Git(Box<eliot_core::api::GitIntegrateOutcome>),
}

impl From<Option<Value>> for SettlementPayload {
    fn from(outcome: Option<Value>) -> Self {
        Self::Native(outcome)
    }
}

impl Router {
    pub(crate) fn schedule_command(&self, id: String, linked_id: Option<String>) {
        tokio::spawn(self.clone().process_command(id, linked_id));
    }

    pub(crate) async fn settle(
        &self,
        id: &str,
        state: CommandState,
        outcome: impl Into<SettlementPayload>,
    ) -> Option<Command> {
        let mut outcome = match outcome.into() {
            SettlementPayload::Native(outcome) => outcome,
            SettlementPayload::Git(outcome) => {
                let mut value = serde_json::to_value(outcome)
                    .unwrap_or_else(|_| json!({"code":"git_integrate_result_encode_failed"}));
                self.redact_native_value(&mut value);
                Some(value)
            }
        };
        if let Some(outcome) = outcome.as_mut() {
            if state == CommandState::Interrupted && outcome["state"] == "unknown" {
                outcome["state"] = json!(state);
            }
            let envelope = json!({"command_id": id, "state": state, "outcome": null});
            let overhead = serde_json::to_vec(&envelope)
                .map_or(usize::MAX, |bytes| bytes.len().saturating_sub(4));
            let outcome_budget = MAX_EVENT_BYTES.saturating_sub(overhead);
            crate::redaction::bound_outcome_diagnostics(outcome, outcome_budget);
        }
        let result = {
            let mut store = self.inner.store.admission().await;
            let result = store.write(|s, now| match s.get_command(id)? {
                Some(command) if command.state.is_terminal() => Ok(eliot_store::Change {
                    value: command,
                    events: Vec::new(),
                }),
                _ => s.settle(id, state, outcome, now),
            });
            if let Ok(change) = &result {
                self.publish_locked(&change.events);
            }
            result
        };
        self.finish_settlement(id, result).await
    }

    pub(crate) async fn settle_stop_with_proof(
        &self,
        id: &str,
        mut outcome: Value,
    ) -> Option<Command> {
        let envelope = json!({"command_id": id, "state": CommandState::Applied, "outcome": null});
        let overhead =
            serde_json::to_vec(&envelope).map_or(usize::MAX, |bytes| bytes.len().saturating_sub(4));
        let outcome_budget = MAX_EVENT_BYTES.saturating_sub(overhead);
        crate::redaction::bound_outcome_diagnostics(&mut outcome, outcome_budget);
        let result = {
            let mut store = self.inner.store.admission().await;
            let result = store.write(|s, now| s.settle_stop_after_proven_exit(id, outcome, now));
            if let Ok(change) = &result {
                self.publish_locked(&change.events);
            }
            result
        };
        self.finish_settlement(id, result).await
    }

    pub(super) async fn finish_settlement(
        &self,
        id: &str,
        result: Result<eliot_store::Change<Command>>,
    ) -> Option<Command> {
        match result {
            Ok(change) => {
                if change.value.state.is_terminal()
                    && let (Some(agent), Some(generation)) =
                        (change.value.target.as_deref(), change.value.generation)
                {
                    self.forget_token_if_revoked(agent, generation);
                }
                let command = change.value;
                self.signal_progress();
                Some(command)
            }
            Err(error) => {
                self.log_command_error(id, None, &error);
                self.signal_progress();
                None
            }
        }
    }

    fn forget_token_if_revoked(&self, agent: &str, generation: i64) {
        let token = self
            .inner
            .store
            .read(|s| s.get_agent_token(agent, generation));
        if matches!(token, Ok(None)) {
            plugin_host::forget_revoked_agent_token(
                &self.inner.agent_credentials,
                &self.inner.secrets,
                &(agent.to_owned(), generation),
            );
        }
    }

    pub(super) fn publish_locked(&self, events: &[Event]) {
        self.inner.bus.publish_commands(events);
        for event in events {
            if event.kind == "command.restart_released"
                && let Some(command) = event.data["command_id"].as_str()
            {
                self.schedule_command(command.to_owned(), None);
            }
        }
    }
}

pub(super) fn command_needs_worker(command: &Command) -> bool {
    command.verb != "inject"
        || eliot_core::decode_retained_inject_args(&command.args)
            .is_ok_and(|args| args.point == eliot_core::InjectPoint::ActiveTurn)
}

pub(super) fn attention_inject_point(agent: &Agent) -> Option<eliot_core::InjectPoint> {
    let points = agent
        .effective
        .as_ref()?
        .get("context_points")?
        .as_array()?;
    [
        ("turn_safe_point", eliot_core::InjectPoint::TurnSafePoint),
        ("active_turn", eliot_core::InjectPoint::ActiveTurn),
    ]
    .into_iter()
    .find_map(|(name, point)| points.iter().any(|value| value == name).then_some(point))
}

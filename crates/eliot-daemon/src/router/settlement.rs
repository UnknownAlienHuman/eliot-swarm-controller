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
        #[cfg(test)]
        if let Some(test) = &self.wake_test {
            test.send(wake::WakeTestEvent::Command(id)).unwrap();
            return;
        }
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
            let envelope = json!({"command_id": id, "state": state, "outcome": null});
            let overhead = serde_json::to_vec(&envelope)
                .map_or(usize::MAX, |bytes| bytes.len().saturating_sub(4));
            let outcome_budget = MAX_EVENT_BYTES.saturating_sub(overhead);
            crate::redaction::bound_outcome_diagnostics(outcome, outcome_budget);
        }
        let persistence_cause = outcome
            .as_ref()
            .and_then(|value| value.get("cause"))
            .and_then(Value::as_str)
            .unwrap_or("store_settlement_failed")
            .to_owned();
        let (result, write_faulted) = {
            let mut store = self.inner.store.lock().await;
            // A source batch may have settled this command after the error
            // handler's initial read. Retain that outcome under the writer lock.
            let result = match store.get_command(id) {
                Ok(Some(command)) if command.state.is_terminal() => Ok(eliot_store::Change {
                    value: command,
                    events: Vec::new(),
                }),
                Ok(_) => store.settle(id, state, outcome, now_ms()),
                Err(error) => Err(error),
            };
            if let Ok(change) = &result {
                self.publish_locked(&change.events);
            }
            (result, store.is_write_faulted())
        };
        if let Ok(change) = &result
            && !change.events.is_empty()
        {}
        self.finish_settlement(id, result, write_faulted, &persistence_cause, true)
            .await
    }

    /// Read back generation custody and the captured turn before settling a
    /// dispatched or unknown stop.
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
        let (result, write_faulted) = {
            let mut store = self.inner.store.lock().await;
            let result = store.settle_stop_after_proven_exit(id, outcome, now_ms());
            if let Ok(change) = &result {
                self.publish_locked(&change.events);
            }
            (result, store.is_write_faulted())
        };
        self.finish_settlement(
            id,
            result,
            write_faulted,
            "stop_process_source_proof_missing",
            true,
        )
        .await
    }

    pub(super) async fn finish_settlement(
        &self,
        id: &str,
        result: Result<eliot_store::Change<Command>>,
        write_faulted: bool,
        persistence_cause: &str,
        external_effect_may_be_uncertain: bool,
    ) -> Option<Command> {
        match result {
            Ok(change) => {
                if change.value.state.is_terminal() {
                    self.inner.bus.clear_unknown_id(id);
                    if let (Some(agent), Some(generation)) =
                        (change.value.target.as_deref(), change.value.generation)
                    {
                        self.forget_token_if_revoked(agent, generation).await;
                    }
                }
                let command = change.value;
                self.signal_progress();
                Some(command)
            }
            Err(_) => {
                if write_faulted && external_effect_may_be_uncertain {
                    self.note_unknown_if_uncertain(id, persistence_cause).await;
                }
                self.signal_progress();
                None
            }
        }
    }

    async fn forget_token_if_revoked(&self, agent: &str, generation: i64) {
        let token = {
            let store = self.inner.store.lock().await;
            store.get_agent_token(agent, generation)
        };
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

    pub(crate) async fn note_unknown_if_uncertain(&self, id: &str, cause: &str) {
        let store = self.inner.store.lock().await;
        match store.get_command(id) {
            Ok(Some(command))
                if matches!(
                    command.state,
                    CommandState::Dispatched | CommandState::Unknown
                ) =>
            {
                self.inner.bus.note_unknown_id(id, cause);
            }
            Err(_) => self.inner.bus.note_unknown_id(id, cause),
            Ok(Some(_)) | Ok(None) => {}
        }
    }

    pub(crate) async fn clear_terminal_unknown_cache(&self) {
        let mut ids = self.inner.bus.unknown_ids();
        if ids.is_empty() {
            return;
        }
        let store = self.inner.store.lock().await;
        self.clear_terminal_unknowns_on(&store, &mut ids);
    }

    pub(super) fn clear_terminal_unknowns_on(
        &self,
        store: &eliot_store::Store,
        ids: &mut Vec<String>,
    ) {
        ids.retain(|id| {
            let terminal = store
                .get_command(id)
                .ok()
                .flatten()
                .is_some_and(|command| command.state.is_terminal());
            if terminal {
                self.inner.bus.clear_unknown_id(id);
            }
            !terminal
        });
    }

    pub(super) fn mask_unknown_turns(
        &self,
        store: &eliot_store::Store,
        agent: &str,
        turns: &mut [Turn],
    ) -> Result<()> {
        let mut memory_unknown = self.inner.bus.unknown_ids();
        self.clear_terminal_unknowns_on(store, &mut memory_unknown);
        if turns.is_empty() {
            return Ok(());
        }
        let turn_keys = turns
            .iter()
            .map(|turn| (turn.generation, turn.turn_id.clone()))
            .collect::<Vec<_>>();
        let unknown_turns =
            store.turns_with_unknown_commands_for_page(agent, &turn_keys, &memory_unknown)?;
        for turn in turns {
            if unknown_turns.contains(&(turn.generation, turn.turn_id.clone())) {
                turn.state = TurnState::Unknown;
                turn.status = None;
            }
        }
        Ok(())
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

use super::*;
use eliot_core::ErrorCode;
use eliot_core::is_start_verb;

impl Store {
    /// Install the native plan before starting the harness. Monitor owners stay untouched.
    pub fn install_plugin_sources(
        &mut self,
        agent: &str,
        generation: i64,
        start_command_id: &str,
        plan: &BTreeMap<String, String>,
        now: i64,
    ) -> Result<()> {
        self.commit_source_batch(|tx| {
            for (family, mechanism) in plan {
                if !source_handoff::is_native_family(family) {
                    return Err(Error::new(
                        ErrorCode::Unsupported,
                        format!("plugin source family {family} is not a common native family"),
                    ));
                }
                if mechanism != INITIAL_SOURCE {
                    return Err(Error::new(
                        ErrorCode::Unsupported,
                        "plugin source plan mechanism must be stream",
                    ));
                }
            }
            validate_ulid(start_command_id)?;
            let agent_num = parse_agent_id(agent)?;
            let current = load_agent_by_num(tx, agent_num)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
            })?;
            observer::require_controlled(&current)?;
            if current.generation != generation || current.state != AgentState::Starting {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "install_plugin_sources requires the current Starting generation",
                ));
            }
            let record = load_command_record(tx, start_command_id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "plugin start command was not found")
            })?;
            if record.state != CommandState::Dispatched
                || record.target != Some(agent_num)
                || !is_start_verb(record.command.verb.as_str())
                || record.command.generation != Some(generation)
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "plugin source plan does not match the dispatched start command generation",
                ));
            }
            let mut existing = source_handoff::owner_bindings(tx, agent_num, generation)?;
            existing.retain(|o| source_handoff::is_native_family(&o.family));
            let source = load_source_state(tx, agent_num, generation, INITIAL_SOURCE)?;
            if source.as_ref().is_some_and(|state| state.state != "open") {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "plugin stream is closed",
                ));
            }
            if !existing.is_empty() {
                if source.is_some()
                    && existing.len() == plan.len()
                    && existing.iter().all(|o| {
                        o.source == INITIAL_SOURCE && plan.get(&o.family) == Some(&o.mechanism)
                    })
                {
                    return Ok(());
                }
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "conflicting plugin source plan",
                ));
            }
            if let Some(state) = source {
                if state.last_batch_id.is_some()
                    || state.last_store_seq.is_some()
                    || state.cursor.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "native facts already committed",
                    ));
                }
            } else {
                db!(source_state::open_source(
                    tx,
                    agent_num,
                    generation,
                    INITIAL_SOURCE,
                    now
                ));
            }
            for (family, mechanism) in plan {
                db!(insert_manifest_source_owner_tx(
                    tx,
                    ManifestSourceOwner {
                        agent: agent_num,
                        generation,
                        family,
                        mechanism,
                    },
                ));
            }
            Ok(())
        })
    }
}

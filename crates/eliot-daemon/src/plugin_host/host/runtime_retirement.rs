//! Stop one recorded Runtime. The caller retains drain ownership when it
//! supplies an already checked namespace or has an attached actor.
use super::*;

#[derive(PartialEq)]
pub(super) enum RecordedStop {
    Refused,
    #[cfg(windows)]
    RootOnly(Option<String>),
    #[cfg(windows)]
    Detached,
}

impl PluginHost {
    pub(super) async fn stop_recorded_agent_runtime(
        &self,
        agent: &Agent,
        stop: RecordedStop,
    ) -> Result<bool> {
        if !self.detached_runtime_enabled(&agent.harness) {
            return Ok(false);
        }
        let refused = stop == RecordedStop::Refused;
        if refused {
            // The source reader starts during attachment, before the actor owns it.
            let key = AgentKey {
                id: agent.id.clone(),
                generation: agent.generation,
            };
            fence_command_routing(&self.state, &key);
            if let Some(reader) = self.state.source_readers.lock_recover().remove(&key) {
                reader.reader.abort();
            }
        }
        let identity = match self.agent_plugin_identity(agent).await {
            Ok(Some(identity)) => identity,
            Ok(None) => return Ok(false),
            Err(error) if refused && error.code == ErrorCode::ProcessIdentity => return Ok(false),
            Err(error) => return Err(error),
        };
        #[cfg(target_os = "linux")]
        if !runtime_platform::is_retained_runtime(&identity) {
            return Ok(false);
        }
        let id = &agent.id;
        let generation = agent.generation;
        let namespace = match &stop {
            RecordedStop::Refused => {
                let local = self
                    .state
                    .store
                    .read(|snapshot| snapshot.custody_namespace())?;
                let mut store = self.state.store.admission().await;
                if !store.write(|s, _| s.fence_refused_runtime(id, generation, &local))? {
                    return Ok(false);
                }
                local
            }
            #[cfg(windows)]
            RecordedStop::RootOnly(Some(namespace)) => namespace.clone(),
            #[cfg(windows)]
            _ => {
                let Some(recorded) = self
                    .state
                    .store
                    .read(|snapshot| snapshot.process_custody_namespace(id, generation))?
                else {
                    return Ok(false);
                };
                recorded
            }
        };
        let scope = ExecutionScope::AgentGeneration {
            agent_id: id.clone(),
            generation,
        };
        let result = self
            .terminate_detached_runtime(&scope, &namespace, id, generation, &identity)
            .await;
        if let Err(error) = result {
            // The stop path already opened the scope's wait. Only custody
            // readback may release it. A failed Store write still fails boot.
            if !refused || error.is_persistence_failure() {
                return Err(error);
            }
            crate::logging::record(
                &SecretPolicy::default(),
                "daemon.runtime_retirement_failed",
                &[("agent", id)],
                Some(&error),
            );
            return Ok(false);
        }
        #[cfg(windows)]
        if matches!(stop, RecordedStop::RootOnly(_)) {
            return Ok(true);
        }
        if let Err(error) = self.drain_retired_runtime(id, generation).await {
            self.report_runtime_custody(&scope, &identity, &error)
                .await?;
            return Err(error);
        }
        Ok(true)
    }

    pub(crate) async fn drain_retired_runtime(&self, agent: &str, generation: i64) -> Result<()> {
        replay_agent_source(
            &self.state,
            agent,
            generation,
            AgentSourceReplay::ProducerExited,
        )
        .await?;
        Ok(())
    }
}

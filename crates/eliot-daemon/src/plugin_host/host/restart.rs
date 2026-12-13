use super::*;

impl PluginHost {
    pub(crate) fn close_startup_admission(&self) {
        self.state.startup_closed.store(true, Ordering::SeqCst);
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn restart_groups(&self) -> Vec<crate::platform::unix::ProcessGroupIdentity> {
        self.state.agent_custodies.restart_groups()
    }

    #[cfg(windows)]
    async fn force_detached_agents(&self) -> Result<()> {
        let mut after = None;
        loop {
            let (agents, _) = self
                .state
                .store
                .lock()
                .await
                .list_agents(after.as_deref(), 64)?;
            if agents.is_empty() {
                return Ok(());
            }
            after = agents.last().map(|agent| agent.id.clone());
            for agent in agents {
                if agent.observe_only || agent.generation == 0 {
                    continue;
                }
                if let Err(error) = self.force_detached_agent(&agent).await {
                    crate::logging::record(
                        &SecretPolicy::default(),
                        "daemon.detached_agent_stop_unconfirmed",
                        &[("agent", &agent.id)],
                        Some(&error),
                    );
                }
            }
        }
    }

    #[cfg(windows)]
    async fn force_detached_agent(&self, agent: &Agent) -> Result<()> {
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let attached = self.controls_generation(&key.id, key.generation);
        let Some(identity) = self.stop_recorded_agent_runtime(agent).await? else {
            return Ok(());
        };
        if attached {
            // The attached reader has the exact source and owns its drain.
            return Ok(());
        }
        let replay = replay_agent_source(
            &self.state,
            &key.id,
            key.generation,
            AgentSourceReplay::ProducerExited,
        )
        .await;
        if let Err(error) = &replay {
            self.report_runtime_custody(&key.execution_scope(), &identity, error)
                .await?;
        }
        replay?;
        let mut store = self.state.store.lock().await;
        let events = store.mark_lost_with_exit(
            &key.id,
            key.generation,
            now_ms(),
            "daemon_force_exit_without_session_terminal",
            &AgentLossEvidence::default(),
        )?;
        self.state.bus.publish(&events);
        let events = store.release_restart_closed_generation(
            &key.id,
            key.generation,
            "windows_job_closed",
            false,
            now_ms(),
        )?;
        self.state.bus.publish(&events);
        Ok(())
    }

    pub(crate) async fn force_all(&self, restart: bool) {
        self.close_startup_admission();
        let entries: Vec<_> = {
            let _startup = self.state.startup_gate.lock().await;
            self.state
                .running
                .lock_recover()
                .agents()
                .map(|(key, entry)| (key, entry.sender.clone()))
                .collect()
        };
        #[cfg(windows)]
        if !restart && let Err(error) = self.force_detached_agents().await {
            crate::logging::record(
                &SecretPolicy::default(),
                "daemon.detached_agent_inventory_failed",
                &[],
                Some(&error),
            );
        }
        if !self.cancel_discoveries().await {
            crate::logging::record(
                &SecretPolicy::default(),
                "daemon.metadata_reader_cleanup_unconfirmed",
                &[("source", "discovery")],
                None,
            );
        }
        for (key, sender) in entries {
            let until = Instant::now() + RPC_DEADLINE + STOP_GRACE + STOP_GRACE + RPC_GRACE;
            let error = match await_daemon_force_reply(&sender, restart, until).await {
                Ok(()) => continue,
                Err(error) if error.code == ErrorCode::TransportClosed => {
                    self.mark_reader_unavailable(&key).await;
                    continue;
                }
                Err(error) => error,
            };
            crate::logging::record(
                &SecretPolicy::default(),
                "daemon.force_mailbox_unsettled",
                &[
                    ("agent", &key.id),
                    ("generation", &key.generation.to_string()),
                ],
                Some(&error),
            );
        }
    }

    pub(crate) fn live_count(&self) -> usize {
        self.state.running.lock_recover().0.len()
    }

    /// Exact generations whose native readers are currently owned by this host.
    /// The Store validates each generation and its committed source owners when
    /// the planned-restart coverage gaps are written.
    pub(crate) fn live_source_generations(&self) -> Vec<(String, i64)> {
        let running = self.state.running.lock_recover();
        let mut generations = running
            .agents()
            .map(|(key, _)| (key.id, key.generation))
            .collect::<Vec<_>>();
        generations.sort_unstable();
        generations
    }

    pub(crate) fn try_restart_startup_gate(&self) -> Result<tokio::sync::MutexGuard<'_, ()>> {
        self.state.startup_gate.try_lock().map_err(|_| {
            Error::new(
                ErrorCode::RestartBusy,
                "owned Runtime startup is still running",
            )
        })
    }

    pub(crate) fn restart_owned_generations(&self) -> Vec<(String, i64)> {
        let mut owned = self.live_source_generations();
        // A reader can still be draining after the route has been removed.
        let readers = self.state.source_readers.lock_recover();
        owned.extend(
            readers
                .iter()
                .filter(|(_, reader)| {
                    !reader.reader.is_finished()
                        || reader
                            .owner
                            .as_ref()
                            .is_some_and(|owner| !owner.is_finished())
                })
                .map(|(key, _)| (key.id.clone(), key.generation)),
        );
        owned
    }

    pub(crate) async fn replay_exited_restart_sources(
        &self,
        exited: &[(String, i64)],
    ) -> Result<()> {
        for (agent, generation) in exited {
            replay_agent_source(
                &self.state,
                agent,
                *generation,
                AgentSourceReplay::RestartSeal,
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) fn controls_generation(&self, agent: &str, generation: i64) -> bool {
        let key = AgentKey {
            id: agent.to_owned(),
            generation,
        };
        self.state.running.lock_recover().contains_key(&key)
    }

    pub(crate) fn set_planned_restart_cutoff(&self, cutoff: &str) {
        *self.state.planned_restart_cutoff.lock_recover() = Some(cutoff.to_owned());
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn planned_restart_attempt(&self) -> Option<String> {
        self.state.planned_restart_cutoff.lock_recover().clone()
    }
}

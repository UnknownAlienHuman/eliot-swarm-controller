use super::*;

impl PluginHost {
    pub(crate) fn close_startup_admission(&self) {
        self.state.startup_closed.store(true, Ordering::SeqCst);
    }

    #[cfg(windows)]
    async fn force_detached_agents(
        &self,
        attached: &HashMap<AgentKey, mpsc::Sender<RuntimeControl>>,
        until: Instant,
    ) {
        use futures_util::{StreamExt, stream};

        // Only the inventory cursor is serial. A pending stop or source drain
        // must not hold up later pages, or take over a snapshot reader's drain.
        stream::unfold(None::<String>, |after| async move {
            let read = crate::common::read_snapshot(self.state.store.readers(), move |store| {
                store.list_agents(after.as_deref(), 64)
            });
            let page = match timeout_at(until, read).await {
                Ok(page) if Instant::now() < until => page,
                _ => Err(Error::new(
                    ErrorCode::Busy,
                    "daemon force inventory timed out",
                )),
            };
            match page {
                Ok((agents, _)) => {
                    let after = agents.last()?.id.clone();
                    Some((agents, Some(after)))
                }
                Err(error) => {
                    crate::logging::record(
                        &SecretPolicy::default(),
                        "daemon.detached_agent_inventory_failed",
                        &[],
                        Some(&error),
                    );
                    None
                }
            }
        })
        .flat_map(stream::iter)
        .for_each_concurrent(None, |agent| async move {
            if agent.observe_only || agent.generation == 0 {
                return;
            }
            let key = AgentKey {
                id: agent.id.clone(),
                generation: agent.generation,
            };
            if !attached.contains_key(&key) {
                self.force_windows_agent(&key, Some(agent), until).await;
            }
        })
        .await;
    }

    #[cfg(windows)]
    async fn force_windows_agent(&self, key: &AgentKey, detached: Option<Agent>, until: Instant) {
        let stop = async {
            if let Some(agent) = detached {
                return self.force_detached_agent(key, &agent).await;
            }
            // The attached actor waits for the recorded root to exit and
            // owns its source drain. Stop only this exact generation first.
            let agent = self
                .state
                .store
                .read(|snapshot| snapshot.get_agent(&key.id))?;
            if let Some(agent) = agent
                && !agent.observe_only
                && agent.generation == key.generation
            {
                self.stop_recorded_agent_runtime(&agent, RecordedStop::RootOnly(None))
                    .await?;
            }
            Ok(())
        };
        if let Err(error) = timeout_at(until, stop).await.unwrap_or_else(|_| {
            Err(Error::new(
                ErrorCode::Unknown,
                "daemon force runtime stop timed out",
            ))
        }) {
            crate::logging::record(
                &SecretPolicy::default(),
                "daemon.detached_agent_stop_unconfirmed",
                &[
                    ("agent", &key.id),
                    ("generation", &key.generation.to_string()),
                ],
                Some(&error),
            );
        }
    }

    #[cfg(windows)]
    async fn force_detached_agent(&self, key: &AgentKey, agent: &Agent) -> Result<()> {
        if !self
            .stop_recorded_agent_runtime(agent, RecordedStop::Detached)
            .await?
        {
            return Ok(());
        }
        let mut store = self.state.store.admission().await;
        let events = store.write(|s, now| {
            s.mark_lost_with_exit(
                &key.id,
                key.generation,
                now,
                "daemon_force_exit_without_session_terminal",
                &AgentLossEvidence::default(),
            )
        })?;
        self.state.bus.publish(&events);
        let events = store.write(|s, now| {
            s.release_restart_closed_generation(
                &key.id,
                key.generation,
                "windows_job_closed",
                false,
                now,
            )
        })?;
        self.state.bus.publish(&events);
        Ok(())
    }

    pub(crate) async fn force_all(&self) {
        self.close_startup_admission();
        let entries: HashMap<_, _> = {
            let _startup = self.state.startup_gate.lock().await;
            self.state
                .running
                .lock_recover()
                .agents()
                .map(|(key, entry)| (key, entry.control.clone()))
                .collect()
        };
        let until = Instant::now() + rpc_deadline() + STOP_GRACE + STOP_GRACE + rpc_grace();
        let signals = entries.iter().map(|(key, sender)| async move {
            #[cfg(windows)]
            self.force_windows_agent(key, None, until).await;
            match await_daemon_force_reply(sender, until).await {
                Ok(()) => {}
                Err(error) if error.code == ErrorCode::TransportClosed => {
                    self.mark_reader_unavailable(key).await;
                }
                Err(error) => crate::logging::record(
                    &SecretPolicy::default(),
                    "daemon.force_mailbox_unsettled",
                    &[
                        ("agent", &key.id),
                        ("generation", &key.generation.to_string()),
                    ],
                    Some(&error),
                ),
            }
        });
        let (_, closed, ()) = tokio::join!(
            futures_util::future::join_all(signals),
            self.cancel_discoveries(),
            async {
                #[cfg(windows)]
                self.force_detached_agents(&entries, until).await;
            },
        );
        if !closed {
            crate::logging::record(
                &SecretPolicy::default(),
                "daemon.metadata_reader_cleanup_unconfirmed",
                &[("source", "discovery")],
                None,
            );
        }
    }

    pub(crate) fn live_count(&self) -> usize {
        self.state.running.lock_recover().0.len()
    }

    pub(crate) fn controls_generation(&self, agent: &str, generation: i64) -> bool {
        let key = AgentKey {
            id: agent.to_owned(),
            generation,
        };
        self.state.running.lock_recover().contains_key(&key)
    }
}

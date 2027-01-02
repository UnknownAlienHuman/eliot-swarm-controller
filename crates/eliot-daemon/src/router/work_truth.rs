//! Managed Task export worker and brief Git facts for Agent transitions.
use super::routing::HandoffRoute;
use super::*;
use eliot_core::api::HandoffReason;
use eliot_store::{AutomaticHandoff, BriefFacts};

pub(crate) async fn run_task_exports(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    router.note_worker_task_running("task_exports");
    loop {
        let mut after = String::new();
        while !*shutdown.borrow()
            && let Some(item) = router
                .inner
                .store
                .checked_read(|s| s.next_task_export(&after))?
        {
            let policy = router.secret_policy_snapshot();
            match crate::work_truth_repo::export(&router.inner.data_root, &item, &policy).await {
                Ok(oid) => router
                    .inner
                    .store
                    .write(|s, _| s.record_task_export(&item, &oid))?,
                Err(error) => {
                    crate::logging::record(
                        &policy,
                        "daemon.task_export_failed",
                        &[("task_id", &item.task_id), ("rev", &item.rev.to_string())],
                        Some(&error),
                    );
                    after = item.task_id;
                }
            }
        }
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
            _ = router.inner.bus.task_exports.notified() => {}
        }
    }
}

impl Router {
    pub(super) async fn prepare_handoff_facts(&self, source: &Agent) -> Result<BriefFacts> {
        let Some(workspace) = source.workspace.as_deref() else {
            return Ok(BriefFacts::default());
        };
        let snapshot = match crate::git_monitor::GitProbe::new() {
            Ok(git) => git.probe(workspace, None, None, None, now_ms()).await.ok(),
            Err(_) => None,
        };
        let git = snapshot.map_or_else(
            || "Git state unavailable".to_owned(),
            |snapshot| {
                let head = snapshot.head.as_deref().unwrap_or("(unborn)");
                let branch = snapshot.branch.as_deref().unwrap_or("(detached)");
                let paths = snapshot
                    .dirty
                    .iter()
                    .take(8)
                    .map(|path| path.path.as_str())
                    .collect::<Vec<_>>();
                let extra = snapshot.dirty.len().saturating_sub(paths.len());
                let dirty = if paths.is_empty() {
                    "clean".to_owned()
                } else {
                    format!(
                        "{}{}",
                        paths.join(", "),
                        if extra == 0 {
                            String::new()
                        } else {
                            format!(", +{extra} more")
                        }
                    )
                };
                format!("branch {branch}; HEAD {head}; {dirty}")
            },
        );
        Ok(BriefFacts { git })
    }

    /// Move owed work off a held or ended session or a withheld response.
    /// Nothing is reserved until a successor is actually eligible.
    pub(crate) async fn automatic_handoff_sources(
        &self,
    ) -> Result<Vec<eliot_store::AutomaticHandoffSource>> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(Vec::new());
        }
        let routing = crate::config::load_routing_config(&self.inner.data_root)?;
        let mut sources = self.inner.store.read(|snapshot| {
            snapshot.automatic_handoff_sources(
                self.inner.started_at_ms,
                now_ms(),
                routing.auto_handoff(),
            )
        })?;
        sources.retain(|source| match source.reason {
            HandoffReason::ProviderHold => self.attention_config().provider_refusal.enabled,
            // Check the route even when automation is disabled so the
            // Owner sees the outstanding provider decision.
            HandoffReason::ProviderResponseWithheld | HandoffReason::CyberPolicy => true,
            _ => self.attention_config().agent_lost.enabled,
        });
        Ok(sources)
    }

    pub(crate) async fn admit_automatic_handoff(
        &self,
        source: eliot_store::AutomaticHandoffSource,
    ) -> Result<()> {
        let Some(candidate) = self
            .inner
            .store
            .read(|snapshot| snapshot.automatic_handoff_candidate(source, now_ms()))?
        else {
            return Ok(());
        };
        let candidate = &candidate;
        let mut route = HandoffRoute {
            reason: candidate.reason,
            kind: candidate.kind,
            withheld_fresh_session: candidate.reason == HandoffReason::ProviderResponseWithheld
                && self.inner.store.read(|snapshot| {
                    snapshot.withheld_fresh_session_available(&candidate.agent, now_ms())
                })?,
            role: None,
            allowed: None,
        };
        let mut selected = self.route_handoff(&candidate.agent, &route).await;
        if route.withheld_fresh_session
            && selected
                .as_ref()
                .is_err_and(|error| error.routing.is_some())
        {
            route.withheld_fresh_session = false;
            selected = self.route_handoff(&candidate.agent, &route).await;
        }
        let target = match selected {
            Ok((route, _)) => route.name,
            Err(error) => {
                let Some((message, blocked)) =
                    super::routing::handoff_waiting_message(&error, candidate.reason)
                else {
                    return Err(error);
                };

                let events = self.inner.store.write(|s, now| {
                    s.record_handoff_waiting(
                        candidate,
                        &message,
                        blocked,
                        super::routing::handoff_fallback_empty(&error),
                        now,
                    )
                })?;
                self.publish_locked(&events);
                return Ok(());
            }
        };
        let reserved = {
            let mut store = self.inner.store.admission().await;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(());
            }
            let change = store.write(|s, now| {
                s.queue_automatic_handoff(candidate, route.withheld_fresh_session, now)
            })?;
            self.publish_locked(&change.events);
            if let Some(value) = &change.value {
                self.schedule_command(value.id.clone(), None);
            }
            change.value.is_some()
        };
        if reserved {
            self.signal_progress();
            self.signal_launch_wake();
            if candidate.reason == HandoffReason::CyberPolicy {
                self.notify_agent_cyber_policy_reroute(candidate, &target)
                    .await?;
            }
        }
        Ok(())
    }

    async fn notify_agent_cyber_policy_reroute(
        &self,
        candidate: &AutomaticHandoff,
        target: &str,
    ) -> Result<()> {
        let Some(seq) = candidate.refusal_event_seq else {
            return Ok(());
        };
        let Some((refused_at, refusal)) = self
            .inner
            .store
            .read(|snapshot| snapshot.cyber_policy_refusal_event(seq))?
        else {
            return Ok(());
        };
        let agent = &candidate.agent;
        let message = format!(
            "Agent {} (generation {}) on route {}: the provider refused turn {} with its structured cyber_policy refusal (\"{}\"). Swarm is moving the work to {} with a handoff brief. A refusal there is final.",
            agent.id,
            agent.generation,
            refusal["route_id"].as_str().unwrap_or(&agent.profile),
            refusal["turn_id"].as_str().unwrap_or("unknown"),
            refusal["message"].as_str().unwrap_or("no message"),
            target,
        );
        self.notify_cyber_policy_reroute(
            &json!(["agent", agent.id, agent.generation, seq]),
            refused_at,
            &message,
        )
        .await
    }
}

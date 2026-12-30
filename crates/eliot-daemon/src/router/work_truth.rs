//! Managed Task export worker and brief Git facts for Agent transitions.
use super::routing::HandoffRoute;
use super::*;
use crate::rpc_latency::StoreChecks as _;
use crate::work_truth;
use eliot_core::ErrorCode;
use eliot_core::api::HandoffReason;
use eliot_store::{AutomaticHandoff, BriefFacts};
use std::time::Duration;
use tokio::sync::broadcast;

pub(crate) async fn run_task_exports(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut events = router.inner.bus.subscribe();
    let mut retry = tokio::time::interval(Duration::from_secs(2));
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    router.note_worker_task_running("task_exports");
    // At startup recheck a blocked ref once, in case the Owner restored its parent.
    let mut retry_blocked = true;
    loop {
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
            _ = retry.tick() => {},
            event = events.recv() => match event {
                Ok(event) if matches!(event.kind.as_str(), "task.created" | "task.edited") => {},
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => {},
                Err(broadcast::error::RecvError::Closed) => return Err(Error::new(
                    ErrorCode::Unavailable, "Task export event bus is closed",
                )),
            }
        }
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
            result = router.drain_task_exports(retry_blocked) => result?,
        };
        retry_blocked = false;
    }
}

impl Router {
    async fn drain_task_exports(&self, retry_blocked: bool) -> Result<()> {
        let mut after = String::new();
        loop {
            let store = &self.inner.store;
            if !store.last_write_faulted()
                && store
                    .read(|snapshot| snapshot.task_exports_exhausted(&after, retry_blocked))
                    .is_ok_and(|exhausted| exhausted)
            {
                break;
            }
            let Some(pending) = store
                .admission()
                .await
                .next_task_export(&after, retry_blocked)?
            else {
                break;
            };
            let result = match work_truth::render_task_definition(
                &pending.task_id,
                pending.rev,
                &pending.definition,
                pending.history.as_ref(),
                &self.secret_policy_snapshot(),
            ) {
                Ok(text) => {
                    work_truth::export_task_revision(
                        &self.inner.data_root,
                        &pending.task_id,
                        pending.rev,
                        pending.parent_rev,
                        pending.parent_oid.as_deref(),
                        &text,
                    )
                    .await
                }
                Err(error) => Err(error),
            };
            match result {
                Ok(work_truth::TaskExportOutcome::Published(oid)) => {
                    self.inner
                        .store
                        .record_task_export(&pending.task_id, pending.rev, &oid)
                        .await?;
                }
                Ok(work_truth::TaskExportOutcome::Conflict(reason)) => {
                    let id = ulid::Ulid::generate().to_string();
                    self.inner
                        .store
                        .block_task_export(&pending.task_id, pending.rev, reason, &id)
                        .await?;
                }
                Err(error) => {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.task_export_failed",
                        &[
                            ("task_id", &pending.task_id),
                            ("rev", &pending.rev.to_string()),
                        ],
                        Some(&error),
                    );
                }
            }
            after = pending.task_id;
        }
        self.deliver_task_export_notices().await
    }

    async fn deliver_task_export_notices(&self) -> Result<()> {
        let mut after = String::new();
        loop {
            let notice = self
                .inner
                .store
                .read(|snapshot| snapshot.next_task_export_notice(&after))?;
            let Some(notice) = notice else { return Ok(()) };
            let message = format!(
                "Git export paused for Task {} revision {}. {} The committed definition is still available from the Store. Restore the expected Task ref and restart the daemon to recheck it.",
                notice.task_id, notice.rev, notice.reason,
            );
            match self
                .report_daemon_attention_with_id(&notice.id, message)
                .await
            {
                Ok(()) => {
                    self.inner
                        .store
                        .acknowledge_task_export_notice(&notice)
                        .await?
                }
                Err(error) => crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.task_export_notice_failed",
                    &[("task_id", &notice.task_id)],
                    Some(&error),
                ),
            }
            after = notice.task_id;
        }
    }
}

impl Router {
    pub(super) async fn prepare_handoff_facts(&self, source: &Agent) -> Result<BriefFacts> {
        let Some(workspace) = source.workspace.as_deref() else {
            return Ok(BriefFacts::default());
        };
        let snapshot = match crate::git_monitor::GitProbe::new() {
            Ok(git) => git.probe(workspace, None, None, &[], now_ms()).await.ok(),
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

    pub(super) async fn continuation_brief(
        &self,
        agent: &str,
        generation: i64,
        turn: Option<&str>,
    ) -> Result<String> {
        let source = self
            .inner
            .store
            .read(|snapshot| snapshot.get_agent(agent))?
            .filter(|source| source.generation == generation)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "restart source generation changed",
                )
            })?;
        let facts = self.prepare_handoff_facts(&source).await?;
        self.inner.store.readers().with_reader(|snapshot| {
            snapshot.prepare_restart_brief(&source, turn, &facts, &self.secret_policy_snapshot())
        })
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
            HandoffReason::ProviderHold => self.inner.attention.provider_refusal.enabled,
            // Check the route even when automation is disabled so the
            // Owner sees the outstanding provider decision.
            HandoffReason::ProviderResponseWithheld | HandoffReason::CyberPolicy => true,
            _ => self.inner.attention.agent_lost.enabled,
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

                let events = self
                    .inner
                    .store
                    .record_handoff_waiting(
                        candidate,
                        &message,
                        blocked,
                        super::routing::handoff_fallback_empty(&error),
                    )
                    .await?;
                self.publish_locked(&events);
                return Ok(());
            }
        };
        let reserved = {
            let mut store = self.inner.store.admission().await;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(());
            }
            let change =
                store.queue_automatic_handoff(candidate, route.withheld_fresh_session, now_ms())?;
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

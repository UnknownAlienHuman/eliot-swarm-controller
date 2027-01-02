//! Runtime turn progress, native recovery and direct notifications.
mod sweep;

use super::Router;
use crate::{
    common::now_ms,
    monitor::{decode_source_states, native_sources_healthy},
};
use eliot_core::{
    Agent, AgentState, ErrorCode, Result,
    api::{MailMode, MailSendRequest, NotifyDefinitionArgs},
};
use std::time::Duration;
use sweep::{Check, Checks, Scan, discover};
use tokio::{
    sync::{broadcast, watch},
    task::JoinSet,
    time::{MissedTickBehavior, interval},
};

const SWEEP_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct AgentKey {
    agent: String,
    generation: i64,
}

pub(crate) async fn run_attention(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
    reporter: super::WorkerReporter,
) -> Result<()> {
    let mut events = router.inner.bus.subscribe();
    let mut ticks = interval(SWEEP_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut liveness_ticks = interval(Duration::from_secs(180));
    liveness_ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut previous_stuck = eliot_store::StuckStates::new();
    let mut liveness = JoinSet::new();
    let mut checks = Checks::default();
    let mut settings = router.attention_config_receiver();
    let mut tasks = JoinSet::new();
    let mut scans = JoinSet::new();
    let mut lagged = false;

    ticks.tick().await;
    scans.spawn(discover(router.clone(), Scan::Startup));
    reporter.running("attention");

    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            received = events.recv() => match received {
                Ok(event) => match (
                    event.kind.as_str(),
                    event.agent.as_deref(),
                    event.generation,
                ) {
                    (kind, Some(agent), Some(generation)) if attention_transition_event(kind) =>
                        checks.launch(&router,&mut tasks,AgentKey { agent: agent.to_owned(), generation }),
                    _ => {}
                },
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    // Only a bus gap calls for a full scan. Coalesce further
                    // gaps during discovery without resetting its cursor.
                    lagged = true;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
            _ = settings.changed() => ticks.reset_immediately(),
            _ = ticks.tick(), if scans.is_empty() => {
                scans.spawn(discover(router.clone(), Scan::Periodic));
            }
            Some(result) = scans.join_next(), if !scans.is_empty() => {
                match result {
                    Ok(due) => checks.dispatch(&router, &mut tasks, due),
                    Err(_) => crate::logging::record(
                        &eliot_core::SecretPolicy::default(), "daemon.attention_scan_failed", &[], None,
                    ),
                }
            }
            _ = liveness_ticks.tick(), if liveness.is_empty() => {
                let router = router.clone();
                liveness.spawn(async move { router.sweep_liveness().await });
            }
            Some(result) = liveness.join_next(), if !liveness.is_empty() => {
                let result = result.unwrap_or_else(|_| Err(eliot_core::Error::new(
                    ErrorCode::Internal, "owner inbox sweep ended without a sample",
                )));
                match result {
                    Ok(current) => {
                        let confirmed = router.publish_liveness(current, &mut previous_stuck);
                        let router = router.clone();
                        tasks.spawn(async move {
                            router.notify_stuck_command_issuers(&confirmed).await;
                        });
                    }
                    Err(error) => {
                        previous_stuck.clear();
                        crate::logging::record(
                            &router.secret_policy_snapshot(),
                            "daemon.liveness_sweep_failed",
                            &[],
                            Some(&error),
                        );
                    }
                }
            }
            joined = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(Err(_)) = joined {
                    crate::logging::record(
                        &eliot_core::SecretPolicy::default(),
                        "daemon.attention_check_failed",
                        &[],
                        None,
                    );
                }
            }
        }
        if lagged && scans.is_empty() {
            lagged = false;
            scans.spawn(discover(router.clone(), Scan::Lagged));
        }
    }

    scans.shutdown().await;
    liveness.shutdown().await;
    tasks.shutdown().await;
    Ok(())
}

fn attention_transition_event(kind: &str) -> bool {
    matches!(kind, "source.health" | "source.gap" | "source.closed")
        || matches!(
            kind,
            "agent.lost"
                | "message.completed"
                | "git.changed"
                | "turn.started"
                | "turn.completed"
                | "request.opened"
                | "request.resolved"
                | "request.closed"
                | "tool.started"
                | "tool.completed"
                | "session.ended"
                | "capacity.released"
        )
}

async fn inspect_agent(router: &Router, key: &AgentKey, check: &mut Check) -> Result<()> {
    let config = router.attention_config();
    let monitoring = router.monitoring();
    let subject = key.clone();
    let Some((agent, sources, progress, children)) = router
        .read_snapshot(move |store| {
            let Some(agent) = store
                .get_agent(&subject.agent)?
                .filter(|a| a.generation == subject.generation && !a.observe_only)
            else {
                return Ok(None);
            };
            let sources =
                decode_source_states(store.list_source_states(&agent.id, agent.generation)?)?;
            let progress = if native_sources_healthy(&sources) == Some(true) {
                due_warning(store, &agent, config, monitoring.last_turn_pulse(&agent))?
            } else {
                None
            };
            let children = if config.children_unattended.enabled {
                store.unattended_children(
                    &agent,
                    now_ms(),
                    config.children_unattended.threshold_secs * 1000,
                )?
            } else {
                Vec::new()
            };
            Ok(Some((agent, sources, progress, children)))
        })
        .await?
    else {
        *check = Check::default();
        return Ok(());
    };

    let runtime = &router.inner.plugin_host;
    if let Some((binding, outcome)) = runtime.read_active_turn_recovery(&agent, &sources).await? {
        let mut store = router.inner.store.admission().await;
        if !runtime.terminal_write_in_flight(&agent, &binding.turn_id) {
            let events =
                store.write(|s, now| s.settle_recovered_turn(&agent, &binding, outcome, now))?;
            if !events.is_empty() {
                router.publish_locked(&events);
                router.signal_progress();
                return Ok(());
            }
        }
    }
    let healthy = native_sources_healthy(&sources);
    let lost = agent.state == AgentState::Lost;
    let unhealthy = config.source_unhealthy.enabled
        && !agent.is_terminal()
        && healthy == Some(false)
        && !sources.iter().any(|s| {
            s.gap_id
                .as_deref()
                .is_some_and(|id| id.starts_with("host-root-exit:"))
        });
    let child_notice = (!children.is_empty()).then(|| {
        let list = children
            .iter()
            .map(|(id, activity)| {
                let state = if *activity == eliot_core::NativeChildActivityState::Lost {
                    "lost contact"
                } else {
                    "silent"
                };
                format!("{id} ({state})")
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("has unfinished subagents: {list}.")
    });
    check.open = unhealthy || child_notice.is_some();
    router
        .attention(
            &agent,
            "children_unattended",
            child_notice.as_deref(),
            Some(&agent.id),
        )
        .await?;
    router
        .attention(
            &agent,
            "source_unhealthy",
            unhealthy.then_some("has lost contact with its native session."),
            agent.parent.as_deref(),
        )
        .await?;

    let now = now_ms();
    router.check_progress(&agent, check, progress).await?;
    // session.ended can pass through Lost during an ordinary Stop.
    if lost
        && config.agent_lost.enabled
        && let Some(seq) = router
            .inner
            .store
            .read(|s| s.latest_lost_event_seq(&agent.id, agent.generation))?
    {
        router
            .attention(
                &agent,
                "agent_lost",
                Some("lost its native session."),
                agent.parent.as_deref(),
            )
            .await?;
        if check.retry_loss_after.is_some_and(|at| now < at) {
            return Ok(());
        }
        check.retry_loss_after = None;
        if let Err(error) = router
            .resume_after_process_loss(&agent.id, agent.generation, seq)
            .await
        {
            if !matches!(
                error.code,
                ErrorCode::CapacityUnavailable | ErrorCode::ProviderHeld
            ) {
                return Err(error);
            }
            check.retry_loss_after = Some(
                error
                    .launch_wait()
                    .and_then(|wait| wait.retry_at)
                    .unwrap_or(0),
            );
        }
    }
    Ok(())
}

struct Warning {
    reason: &'static str,
    since: i64,
    window: i64,
    fact: eliot_core::Event,
}

// A silent turn takes precedence over the optional reminder about edits.
// Both use the same question and notice, never two concurrent timers.
fn due_warning(
    store: &eliot_store::Store,
    agent: &Agent,
    config: crate::config::AttentionConfig,
    pulse: Option<i64>,
) -> Result<Option<Warning>> {
    let now = now_ms();
    let window = config.no_progress.threshold_secs * 1000;
    let cutoff = if config.no_code_progress.enabled {
        now
    } else if config.no_progress.enabled {
        now.saturating_sub(window)
    } else {
        return Ok(None);
    };
    let Some(fact) = store.turn_activity(agent, cutoff)? else {
        return Ok(None);
    };
    let since = fact.ts.max(pulse.unwrap_or_default());
    if config.no_progress.enabled && now.saturating_sub(since) >= window {
        if store.active_tool(agent)? {
            return Ok(None);
        }
        return Ok(Some(Warning {
            reason: "no_progress",
            since,
            window,
            fact,
        }));
    }
    let window = config.no_code_progress.threshold_secs * 1000;
    if config.no_code_progress.enabled
        && let Some(since) = store.last_code_activity(agent)?
        && now.saturating_sub(since) >= window
    {
        return Ok(Some(Warning {
            reason: "no_code_progress",
            since,
            window,
            fact,
        }));
    }
    Ok(None)
}

impl Router {
    async fn check_progress(
        &self,
        agent: &Agent,
        check: &mut Check,
        warning: Option<Warning>,
    ) -> Result<()> {
        for reason in ["no_progress", "no_code_progress"] {
            if let Some(at) = self
                .inner
                .store
                .read(|s| s.attention_opened_at(agent, reason))?
            {
                if warning
                    .as_ref()
                    .is_some_and(|w| w.reason == reason && at >= w.since)
                {
                    check.open = true;
                    return Ok(());
                }
                self.attention(agent, reason, None, None).await?;
            }
        }
        let Some(Warning {
            reason,
            since,
            window,
            mut fact,
        }) = warning
        else {
            check.asked = None;
            return Ok(());
        };
        let now = now_ms();
        let asked = check
            .asked
            .filter(|(kind, basis, _)| *kind == reason && *basis == since);
        if asked.is_some_and(|(_, _, at)| now.saturating_sub(at) < window) {
            return Ok(());
        }
        let silent = reason == "no_progress";
        let config = self.attention_config();
        {
            let mut store = self.inner.store.admission().await;
            let snapshot = store.read()?;
            // Native probes and admission can take time. Don't ask over a fresh reply.
            if due_warning(
                snapshot,
                agent,
                config,
                self.monitoring().last_turn_pulse(agent),
            )?
            .is_none_or(|w| w.reason != reason || w.since != since)
                || (!silent && snapshot.active_tool(agent)?)
            {
                return Ok(());
            }
            let Some((_, _, asked_at)) = asked else {
                check.asked = Some((reason, since, now));
                if super::attention_inject_point(agent).is_some() {
                    fact.data["turn_id"] = serde_json::json!(agent.active_turn);
                    let question = if silent {
                        "If you are waiting, what are you waiting for? Otherwise please continue."
                    } else {
                        "There have been no worktree changes yet. How is the work going?"
                    };
                    self.publish_fact_note(
                        store.write(|s, now| s.queue_fact_note(&fact, reason, question, now)),
                    )?;
                }
                return Ok(());
            };
            let interrupt = silent
                && config.no_progress.interrupt
                && !snapshot.owner_input_since(agent, asked_at)?;
            let time = jiff::Timestamp::from_millisecond(since)
                .expect("event time")
                .to_zoned_datetime(jiff::tz::TimeZone::system());
            let status = if silent {
                "has been silent"
            } else {
                "has made no worktree changes"
            };
            let text = format!("{status} since {}.", time.strftime("%F %T %Z"));
            let events = store
                .write(|s, now| s.record_agent_attention(agent, reason, Some(&text), true, now))?;
            self.publish_locked(&events);
            check.open = true;
            if !interrupt {
                return Ok(());
            }
        }
        let mut request = eliot_core::api::CommandSubmitRequest::new(
            ulid::Ulid::generate().to_string(),
            "interrupt",
        );
        request.target = Some(agent.id.clone());
        request.expected_generation = Some(agent.generation);
        request.expected_turn_id = agent.active_turn.clone();
        self.submit_decoded(request, &super::Principal::Owner, Default::default())
            .await?;
        Ok(())
    }

    async fn attention(
        &self,
        agent: &Agent,
        reason: &str,
        message: Option<&str>,
        parent: Option<&str>,
    ) -> Result<()> {
        if self
            .inner
            .store
            .read(|s| s.attention_opened_at(agent, reason))?
            .is_some()
            == message.is_some()
        {
            return Ok(());
        }
        let (request, change) = {
            let mut store = self.inner.store.admission().await;
            let Some(current) = store.read()?.get_agent(&agent.id)? else {
                return Ok(());
            };
            if current.generation != agent.generation
                || current.active_turn != agent.active_turn
                || current.state != agent.state
            {
                return Ok(());
            }
            let recipient = parent
                .map(|id| store.read()?.get_agent(id))
                .transpose()?
                .flatten()
                .filter(|p| {
                    !p.observe_only
                        && matches!(
                            p.state,
                            AgentState::Idle | AgentState::Busy | AgentState::Waiting
                        )
                });
            let events = store.write(|s, now| {
                s.record_agent_attention(agent, reason, message, recipient.is_none(), now)
            })?;
            self.publish_locked(&events);
            if message.is_some()
                && let Some(recipient) = recipient
            {
                let request = MailSendRequest {
                    wake: true,
                    id: ulid::Ulid::generate().to_string(),
                    to: vec![recipient.id],
                    mode: MailMode::Queue,
                    text: events[0].data["data"]["message"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    thread: Some(reason.into()),
                    reply_to_delivery: None,
                };
                let change = self.service_mail_locked(&mut store, &request)?;
                (request, change)
            } else {
                return Ok(());
            }
        };
        self.mail_send_finish(&request, change).await?;
        Ok(())
    }

    pub(crate) async fn report_daemon_attention(&self, message: String) -> Result<()> {
        let notice = NotifyDefinitionArgs {
            title: Some("Daemon attention".into()),
            message: self.secret_policy_snapshot().redact_text(&message),
        };
        let mut store = self.inner.store.admission().await;
        let event = store.write(|s, now| s.commit_daemon_notice(&notice, now))?;
        self.publish_locked(&[event]);
        Ok(())
    }
}

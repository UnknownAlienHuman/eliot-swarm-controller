//! Automatic Agent diagnosis and active-turn recovery. Native snapshots are
//! generation-bound, read-only, and always run after releasing the Store lock.

mod delivery;
mod incidents;
mod observe;
mod steps;
mod sweep;

use super::Router;
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::api::{
    AttentionThreshold, AttentionThresholdPair, AttentionThresholdsResponse, SourceState,
};
use eliot_core::{Agent, AgentState, Result};
use eliot_store::{AttentionVersionReader, CodeProgressState};
use incidents::{
    activity_context, child_attention_activity, deliver_active_incident, desired_incident,
    freeze_loss_report, freeze_report, incident_id, loss_incident_id, loss_report_already_complete,
    persist_loss_report, report_cleared_incidents,
};
use observe::{
    build_report, capture_agent, child_capture_is_current, probe_native_status,
    process_observation, revalidate_probe,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use sweep::{CheckGuard, Checks, Scan, discover};
use tokio::{
    sync::{broadcast, oneshot, watch},
    task::JoinSet,
    time::{MissedTickBehavior, interval},
};

const SWEEP_INTERVAL: Duration = Duration::from_secs(15);
const ATTENTION_THRESHOLD_FLOOR_SECS: i64 = eliot_core::api::MIN_ATTENTION_THRESHOLD_SECS;
const ATTENTION_THRESHOLD_CACHE_MAX: usize = eliot_core::api::MAX_ATTENTION_THRESHOLD_PAIRS;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum IncidentKind {
    SourceUnhealthy,
    NoProgress,
    CodeProgress,
    ChildrenUnattended,
}

impl IncidentKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::SourceUnhealthy => "source_unhealthy",
            Self::NoProgress => "no_progress",
            Self::CodeProgress => "no_code_progress",
            Self::ChildrenUnattended => "children_unattended",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ReportPhase {
    Incident,
    Recovery,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct IncidentKey {
    agent: String,
    generation: i64,
    kind: IncidentKind,
    turn_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct AgentKey {
    agent: String,
    generation: i64,
}

#[derive(Default)]
struct AttentionState {
    active: HashMap<IncidentKey, ActiveIncident>,
    in_flight: bool,
    pending: Option<Trigger>,
    sweep_waiter: Option<oneshot::Sender<()>>,
    // A blocked resume needs a new signal or sweep, not a self-triggered retry.
    retry_loss_seq: Option<i64>,
    config: crate::config::AttentionConfig,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct AttentionPairKey {
    profile: String,
    project: String,
}

#[derive(Clone, Copy)]
struct CachedAttentionThresholds {
    thresholds: PairAttentionThresholds,
    refreshed_at: Instant,
}

#[derive(Default)]
pub(super) struct ThresholdCache {
    reader: Option<AttentionVersionReader>,
    version: Option<i64>,
    pairs: HashMap<AttentionPairKey, CachedAttentionThresholds>,
}

impl ThresholdCache {
    fn synchronize(&mut self) -> Result<i64> {
        let version = self.reader.as_ref().unwrap().version()?;
        if self.version != Some(version) {
            self.pairs.clear();
            self.version = Some(version);
        }
        Ok(version)
    }
}

#[derive(Clone, Copy)]
struct PairAttentionThresholds {
    no_progress: AttentionThreshold,
    no_code_progress: AttentionThreshold,
}

#[derive(Clone)]
struct ActiveIncident {
    incident_id: String,
    baseline_progress_at: Option<i64>,
    baseline_model_progress_at: Option<i64>,
    incident_delivery: Option<FrozenReport>,
    recovery_delivery: Option<FrozenReport>,
    /// A loss delivery is terminal. No recovery follows a lost Agent.
    is_loss: bool,
}

#[derive(Clone)]
struct FrozenReport {
    report: AttentionReport,
    emit_command_id: String,
    supervisor_mail_id: String,
    owner_notify_id: String,
}

struct ReportContext {
    phase: ReportPhase,
    incident_id: String,
    activity: String,
    observed_at: i64,
    suspicion_window: Option<Duration>,
    threshold_basis: Option<AttentionThreshold>,
    trigger_event_seq: Option<i64>,
    native_status: NativeStatus,
    process_observation: ProcessObservation,
}

#[derive(Clone)]
struct CapturedAgent {
    agent: Agent,
    source_states: Vec<SourceState>,
    source_healthy: Option<bool>,
    unhealthy_source_seq: Option<i64>,
    last_model_progress_at: Option<i64>,
    progress_basis_at: Option<i64>,
    progress_age_ms: Option<i64>,
    turn_command_id: Option<String>,
    self_started_turn: bool,
    tool_coverage: eliot_store::ActiveToolCoverage,
    pending_kinds: Vec<String>,
    pending_kinds_truncated: bool,
    children: eliot_store::NativeChildrenAttention,
    children_revision: Option<i64>,
    manager_progress_at: Option<i64>,
    code_progress: Option<CodeProgressState>,
    /// The active turn's start: a turn's code progress is measured from
    /// it when the worktree has no later write or commit.
    turn_started_at: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AttentionReport {
    schema: u32,
    incident_id: String,
    phase: ReportPhase,
    reason: String,
    agent_id: String,
    generation: i64,
    agent_state: String,
    turn_id: Option<String>,
    parent_agent: Option<String>,
    observed_at: i64,
    suspicion_window_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    observed_quiet_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    normal_quiet_gap_p90_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threshold_configured_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threshold_baseline_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threshold_history_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threshold_fallback: Option<bool>,
    last_model_progress_at: Option<i64>,
    progress_basis_at: Option<i64>,
    progress_age_ms: Option<i64>,
    source_health: Option<bool>,
    activity: String,
    children: eliot_store::NativeChildrenAttention,
    pending_kinds: Vec<String>,
    pending_kinds_truncated: bool,
    tool_coverage: String,
    active_tool_count: Option<usize>,
    sources: Vec<SourceFact>,
    sources_truncated: bool,
    process_observation: ProcessObservation,
    native_status: NativeStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    trigger_event_seq: Option<i64>,
    /// `no_code_progress` only: when the turn last made code progress (the
    /// later of the last write or commit and the turn's start), and the
    /// turn's tool calls and messages.
    #[serde(skip_serializing_if = "Option::is_none")]
    code_progress_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_calls: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    messages: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ProcessObservation {
    basis: String,
    available: bool,
    sampled_at: Option<i64>,
    sample_age_ms: Option<i64>,
    complete: Option<bool>,
    coverage: String,
    clock_regressed: Option<bool>,
    record_count: usize,
    records_truncated: bool,
    records: Vec<ProcessFact>,
    error_code: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ProcessFact {
    role: String,
    pid: u32,
    start_time: u64,
    state: String,
    exit_code: Option<i32>,
    updated_at: i64,
    age_ms: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SourceFact {
    source: String,
    families: Vec<String>,
    state: String,
    health: String,
    last_store_seq: Option<i64>,
    gap_id: Option<String>,
    gap_seq: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NativeStatus {
    probe_requested: bool,
    freshness: String,
    basis: String,
    state: Option<String>,
    active_turn: Option<String>,
    source_unknown: Option<bool>,
    batch_unknown: Option<bool>,
    process_exited: Option<bool>,
    binding_matches: bool,
    error_code: Option<String>,
}

#[derive(Clone, Copy)]
enum Trigger {
    Sweep,
    SourceEvent { event_seq: i64, recovery_due: bool },
    AgentLost { event_seq: i64 },
}

fn attention_duration(threshold_secs: Option<i64>) -> Duration {
    Duration::from_secs(threshold_secs.unwrap_or(15 * 60) as u64)
}

fn attention_threshold(samples_ms: &[i64], configured_secs: Option<i64>) -> AttentionThreshold {
    let configured_secs = configured_secs
        .unwrap_or(ATTENTION_THRESHOLD_FLOOR_SECS)
        .max(1);
    let baseline_secs = configured_secs.max(ATTENTION_THRESHOLD_FLOOR_SECS);
    let mut samples = samples_ms
        .iter()
        .copied()
        .filter(|sample| *sample >= 0)
        .take(eliot_core::api::MAX_ATTENTION_HISTORY)
        .collect::<Vec<_>>();
    samples.sort_unstable();
    let history_count = samples.len();
    let fallback = history_count < eliot_core::api::MIN_ATTENTION_HISTORY;
    let normal_p90_secs = if fallback {
        None
    } else {
        let nearest_rank = (history_count * 90).div_ceil(100);
        let p90_ms = samples[nearest_rank - 1];
        Some(
            p90_ms
                .saturating_add(999)
                .checked_div(1_000)
                .unwrap_or(0)
                .min(i64::MAX / 1_000),
        )
    };
    let threshold_secs = baseline_secs
        .max(normal_p90_secs.unwrap_or_default())
        .min(i64::MAX / 1_000);
    AttentionThreshold {
        threshold_secs,
        configured_secs,
        baseline_secs,
        normal_p90_secs,
        history_count,
        fallback,
    }
}

fn pair_attention_thresholds(
    native_gaps_ms: &[i64],
    git_gaps_ms: &[i64],
    config: crate::config::AttentionConfig,
) -> PairAttentionThresholds {
    PairAttentionThresholds {
        no_progress: attention_threshold(native_gaps_ms, config.no_progress.threshold_secs),
        no_code_progress: attention_threshold(git_gaps_ms, config.no_code_progress.threshold_secs),
    }
}

async fn pair_thresholds_for_agent(
    router: &Router,
    agent: &Agent,
    config: crate::config::AttentionConfig,
) -> Result<PairAttentionThresholds> {
    let key = AttentionPairKey {
        profile: agent.profile.clone(),
        project: agent.project.clone(),
    };
    let router = router.clone();
    tokio::task::spawn_blocking(move || {
        let path = router.inner.data_root.join("eliot.db");
        let shared = &router.inner.attention_threshold_cache;
        let version = {
            let mut cache = shared.lock().unwrap_or_else(|error| error.into_inner());
            if cache.reader.is_none() {
                drop(cache);
                let reader = AttentionVersionReader::open(&path)?;
                cache = shared.lock().unwrap_or_else(|error| error.into_inner());
                cache.reader.get_or_insert(reader);
            }
            let version = cache.synchronize()?;
            if let Some(cached) = cache.pairs.get(&key) {
                return Ok(cached.thresholds);
            }
            version
        };
        let (native_gaps_ms, git_gaps_ms) = router.inner.projection_readers.read(|store| {
            let include_git = store.attention_pair_code_eligible(&key.profile, &key.project)?;
            store.attention_quiet_gaps(&key.profile, &key.project, include_git)
        })?;
        let thresholds = pair_attention_thresholds(&native_gaps_ms, &git_gaps_ms, config);
        // The sampled data version must also cover the completed read snapshot.
        let mut cache = shared.lock().unwrap_or_else(|error| error.into_inner());
        if cache.synchronize()? == version && !cache.pairs.contains_key(&key) {
            if cache.pairs.len() >= ATTENTION_THRESHOLD_CACHE_MAX
                && let Some(oldest) = cache
                    .pairs
                    .iter()
                    .min_by_key(|(_, cached)| cached.refreshed_at)
                    .map(|(key, _)| key.clone())
            {
                cache.pairs.remove(&oldest);
            }
            cache.pairs.insert(
                key,
                CachedAttentionThresholds {
                    thresholds,
                    refreshed_at: Instant::now(),
                },
            );
        }
        Ok(thresholds)
    })
    .await
    .map_err(|_| eliot_core::Error::new(ErrorCode::Internal, "attention threshold reader failed"))?
}

impl Router {
    /// Current profile and project thresholds for doctor.
    pub(super) async fn attention_thresholds(&self) -> Result<AttentionThresholdsResponse> {
        let config = self.inner.attention;
        let readers = Arc::clone(&self.inner.projection_readers);
        let (pairs, truncated) = tokio::task::spawn_blocking(move || {
            readers.read(|store| {
                let mut profile_pairs = store
                    .attention_profile_pairs(eliot_core::api::MAX_ATTENTION_THRESHOLD_PAIRS + 1)?;
                let truncated =
                    profile_pairs.len() > eliot_core::api::MAX_ATTENTION_THRESHOLD_PAIRS;
                profile_pairs.truncate(eliot_core::api::MAX_ATTENTION_THRESHOLD_PAIRS);
                let mut pairs = Vec::with_capacity(profile_pairs.len());
                for (profile, project, code_eligible) in profile_pairs {
                    let (native_gaps_ms, git_gaps_ms) =
                        store.attention_quiet_gaps(&profile, &project, code_eligible)?;
                    let thresholds =
                        pair_attention_thresholds(&native_gaps_ms, &git_gaps_ms, config);
                    pairs.push(AttentionThresholdPair {
                        profile,
                        project,
                        no_progress: thresholds.no_progress,
                        no_code_progress: thresholds.no_code_progress,
                    });
                }
                Ok((pairs, truncated))
            })
        })
        .await
        .map_err(|_| {
            eliot_core::Error::new(ErrorCode::Internal, "attention thresholds reader failed")
        })??;
        let response = AttentionThresholdsResponse { pairs, truncated };
        response.validate()?;
        Ok(response)
    }
}

pub(crate) async fn run_attention(
    router: Router,
    attention_config: crate::config::AttentionConfig,
    mut shutdown: watch::Receiver<bool>,
    reporter: super::WorkerReporter,
) -> Result<()> {
    let mut events = router.inner.bus.subscribe();
    let mut ticks = interval(SWEEP_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut liveness_ticks = interval(Duration::from_secs(180));
    liveness_ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut previous_stuck = eliot_store::StuckStates::new();
    let mut liveness_result: Option<oneshot::Receiver<Result<eliot_store::StuckStates>>> = None;
    let suspicion_window = attention_duration(attention_config.no_progress.threshold_secs);
    let mut checks = Checks::new(attention_config, suspicion_window);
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
                    ("agent.lost", Some(agent), Some(generation)) => checks.launch(
                        &router,
                        &mut tasks,
                        AgentKey { agent: agent.to_owned(), generation },
                        Trigger::AgentLost {
                            event_seq: event.seq,
                        },
                    ),
                    (kind, Some(agent), Some(generation))
                        if attention_transition_event(kind) =>
                    {
                        checks.launch(
                            &router,
                            &mut tasks,
                            AgentKey { agent: agent.to_owned(), generation },
                            Trigger::SourceEvent {
                                event_seq: event.seq,
                                recovery_due: matches!(kind, "source.gap" | "source.health" | "source.closed" | "turn.started"),
                            },
                        )
                    }
                    _ => {}
                },
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    // Only a bus gap calls for a full scan. Coalesce further
                    // gaps during discovery without resetting its cursor.
                    lagged = true;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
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
            _ = liveness_ticks.tick(), if liveness_result.is_none() => {
                let (sender, receiver) = oneshot::channel();
                let router = router.clone();
                tasks.spawn(async move {
                    let _ = sender.send(router.sweep_liveness().await);
                });
                liveness_result = Some(receiver);
            }
            result = async { liveness_result.as_mut().expect("pending sweep").await },
                if liveness_result.is_some() =>
            {
                liveness_result = None;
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
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    Ok(())
}

fn attention_transition_event(kind: &str) -> bool {
    matches!(kind, "source.health" | "source.gap" | "source.closed")
        || matches!(
            kind,
            "turn.started"
                | "turn.completed"
                | "turn.unknown"
                | "request.opened"
                | "request.resolved"
                | "request.closed"
                | "tool.started"
                | "tool.completed"
                | "session.ended"
                | "capacity.released"
        )
}

async fn inspect_agent(
    router: &Router,
    check: &CheckGuard,
    agent_id: &str,
    generation: i64,
    suspicion_window: Duration,
    trigger: Trigger,
) -> Result<()> {
    let state = &check.state;
    let config = state
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .config;
    let children_window = attention_duration(config.children_unattended.threshold_secs);
    let trigger_event_seq = match trigger {
        Trigger::SourceEvent { event_seq, .. } => Some(event_seq),
        Trigger::Sweep | Trigger::AgentLost { .. } => None,
    };

    let Some(captured) =
        capture_agent(router, check, agent_id, generation, children_window).await?
    else {
        return Ok(());
    };
    if captured.agent.observe_only {
        return Ok(());
    }
    let runtime = &router.inner.plugin_host;
    if matches!(
        trigger,
        Trigger::Sweep
            | Trigger::SourceEvent {
                recovery_due: true,
                ..
            }
    ) && let Some((binding, outcome)) = runtime
        .read_active_turn_recovery(
            &captured.agent,
            &captured.source_states,
            captured.progress_basis_at,
            suspicion_window,
        )
        .await?
    {
        let mut store = router.inner.store.admission().await;
        // The adapter's terminal write may have reached the host while the
        // readback was in flight. Let that write settle the original turn.
        if !runtime.terminal_write_in_flight(&captured.agent, &binding.turn_id) {
            let events =
                store.settle_recovered_turn(&captured.agent, &binding, outcome, now_ms())?;
            if !events.is_empty() {
                router.publish_locked(&events);
                router.signal_progress();
                return Ok(());
            }
        }
    }
    // A lost Agent always reports under its deterministic loss identity, no
    // matter which trigger found it: a sweep that minted a random incident
    // id would fork the identity, and a later restart re-report would mint
    // the loss id again. Non-loss triggers re-page the retained `agent.lost`
    // sequence; rows whose evidence was pruned are skipped, never
    // synthesized. A manager with unfinished children takes the child
    // attention path unless this is recovery of its own active turn.
    if captured.agent.state == AgentState::Lost {
        let unattended_children = child_attention_activity(&captured, children_window).is_some();
        let event_seq = match trigger {
            Trigger::AgentLost { event_seq } => Some(event_seq),
            Trigger::Sweep | Trigger::SourceEvent { .. } => {
                let store = router.inner.store.readers().snapshot()?;
                store.latest_lost_event_seq(&captured.agent.id, captured.agent.generation)?
            }
        };
        if let Some(event_seq) = event_seq {
            let process_loss_turn = router
                .inner
                .store
                .read(|snapshot| snapshot.process_loss_turn(agent_id, generation, event_seq))?;
            if process_loss_turn.is_some() || !unattended_children {
                return inspect_lost_agent(
                    router,
                    check,
                    agent_id,
                    generation,
                    event_seq,
                    children_window,
                    process_loss_turn,
                )
                .await;
            }
        } else if !unattended_children {
            return Ok(());
        }
    }
    // Native recovery and deterministic loss reports do not use learned
    // progress thresholds. Read the historical turns only on the path that
    // evaluates or clears progress incidents.
    let thresholds = {
        let _slot = check.read_slot().await;
        pair_thresholds_for_agent(router, &captured.agent, config).await?
    };
    let no_progress_window = Duration::from_secs(thresholds.no_progress.threshold_secs as u64);
    let no_code_progress_window =
        Duration::from_secs(thresholds.no_code_progress.threshold_secs as u64);
    let desired = desired_incident(
        &captured,
        &config,
        no_progress_window,
        no_code_progress_window,
    );
    report_cleared_incidents(router, state, &captured, thresholds).await?;

    let Some((key, _activity)) = desired else {
        return Ok(());
    };
    if key.kind == IncidentKind::SourceUnhealthy && owned_exit_source(&captured) {
        return Ok(());
    }
    if deliver_active_incident(router, state, &key).await? {
        if matches!(
            key.kind,
            IncidentKind::NoProgress | IncidentKind::CodeProgress
        ) {
            steps::advance_time_ladder(router, state, &key, &captured, config, no_progress_window)
                .await?;
        }
        return Ok(());
    }
    let process_observation = process_observation(router, &captured.agent).await;
    let native_status = if key.kind == IncidentKind::ChildrenUnattended {
        NativeStatus::not_requested()
    } else {
        probe_native_status(router, &captured).await
    };
    let Some(after_probe) =
        revalidate_probe(router, check, &captured, key.kind, children_window).await?
    else {
        return Ok(());
    };
    // A source probe may race the transition to Lost. The retained loss
    // trigger owns that report, including when the source check began earlier.
    if after_probe.agent.state == AgentState::Lost && key.kind != IncidentKind::ChildrenUnattended {
        return Ok(());
    }
    let Some((still_key, still_activity)) = desired_incident(
        &after_probe,
        &config,
        no_progress_window,
        no_code_progress_window,
    ) else {
        return Ok(());
    };
    if still_key != key
        || (key.kind == IncidentKind::SourceUnhealthy && owned_exit_source(&after_probe))
    {
        return Ok(());
    }
    let report = build_report(
        &after_probe,
        key.kind,
        ReportContext {
            phase: ReportPhase::Incident,
            incident_id: incident_id(&after_probe, key.kind, still_activity.as_str()),
            activity: still_activity,
            observed_at: now_ms(),
            suspicion_window: match key.kind {
                IncidentKind::NoProgress => Some(no_progress_window),
                IncidentKind::CodeProgress => Some(no_code_progress_window),
                IncidentKind::ChildrenUnattended => Some(children_window),
                IncidentKind::SourceUnhealthy => None,
            },
            threshold_basis: match key.kind {
                IncidentKind::NoProgress => Some(thresholds.no_progress),
                IncidentKind::CodeProgress => Some(thresholds.no_code_progress),
                IncidentKind::ChildrenUnattended | IncidentKind::SourceUnhealthy => None,
            },
            trigger_event_seq,
            native_status,
            process_observation,
        },
    );
    let frozen = freeze_report(report);
    let incident_id = frozen.report.incident_id.clone();
    let baseline_progress_at = frozen.report.progress_basis_at;
    let baseline_model_progress_at = frozen.report.last_model_progress_at;
    {
        let child_guard = if key.kind == IncidentKind::ChildrenUnattended {
            Some(router.inner.store.admission().await)
        } else {
            None
        };
        if let Some(store) = child_guard.as_ref()
            && !child_capture_is_current(store, &after_probe)?
        {
            return Ok(());
        }
        state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .active
            .insert(
                key.clone(),
                ActiveIncident {
                    incident_id,
                    baseline_progress_at,
                    baseline_model_progress_at,
                    incident_delivery: Some(frozen),
                    recovery_delivery: None,
                    is_loss: false,
                },
            );
    }
    let _ = deliver_active_incident(router, state, &key).await?;
    if matches!(
        key.kind,
        IncidentKind::NoProgress | IncidentKind::CodeProgress
    ) {
        steps::advance_time_ladder(
            router,
            state,
            &key,
            &after_probe,
            config,
            no_progress_window,
        )
        .await?;
    }
    Ok(())
}

fn owned_exit_source(captured: &CapturedAgent) -> bool {
    captured.source_states.iter().any(|source| {
        source
            .gap_id
            .as_deref()
            .is_some_and(|id| id.starts_with("host-root-exit:"))
    })
}

async fn inspect_lost_agent(
    router: &Router,
    check: &CheckGuard,
    agent_id: &str,
    generation: i64,
    event_seq: i64,
    children_window: Duration,
    process_loss_turn: Option<String>,
) -> Result<()> {
    let state = &check.state;
    let Some(captured) =
        capture_agent(router, check, agent_id, generation, children_window).await?
    else {
        return Ok(());
    };
    if captured.agent.observe_only || captured.agent.state == AgentState::Stopped {
        return Ok(());
    }
    // One incident per exact loss event: the id is anchored only on the
    // retained `agent.lost` sequence, so a post-restart re-report maps to the
    // same incident and its deterministic mutation ids make it a no-op.
    let incident_id = loss_incident_id(agent_id, generation, event_seq);
    // The deterministic mutation ids below derive from this timestamp. When
    // the evidence was pruned between the trigger and this read, there is
    // nothing to anchor on: skip rather than synthesize an event identity.
    let loss_ts = {
        let store = router.inner.store.readers().snapshot()?;
        store.daemon_event_timestamp(event_seq)?
    };
    let Some(loss_ts) = loss_ts else {
        return Ok(());
    };
    if let Some(turn_id) = process_loss_turn {
        let turn = router
            .inner
            .store
            .read(|snapshot| snapshot.historical_unknown_turn(agent_id, generation, &turn_id))?;
        if let Some(turn) = turn {
            router.reconcile_historical_turn(&turn).await?;
        }
    }
    if loss_report_already_complete(router, &incident_id, loss_ts, &captured.agent).await? {
        let resumed = router
            .resume_after_process_loss(agent_id, generation, event_seq, &incident_id)
            .await;
        if resumed.as_ref().is_err_and(|error| {
            matches!(
                error.code,
                ErrorCode::CapacityUnavailable | ErrorCode::ProviderHeld
            )
        }) {
            state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .retry_loss_seq = Some(event_seq);
        }
        return resumed;
    }
    let key = IncidentKey {
        agent: agent_id.to_owned(),
        generation,
        kind: IncidentKind::SourceUnhealthy,
        turn_id: None,
    };
    if let Some(existing_id) = {
        let state = state.lock().unwrap_or_else(|error| error.into_inner());
        state
            .active
            .get(&key)
            .map(|incident| incident.incident_id.clone())
    } {
        if existing_id == incident_id {
            // Already tracking this exact loss: settle any remaining
            // delivery through the loss path, then return. A durably
            // complete re-report no-ops above; a restart finds the same
            // deterministic identity instead of a second one.
            persist_loss_report(router, state, &key).await?;
            return Ok(());
        }
        // A generic incident occupies the loss key: settle its pending
        // delivery, then drop it so the deterministic loss report is still
        // persisted. The Agent is lost (terminal); no recovery follows a
        // generic source incident for it. Returning here would swallow the
        // loss identity, and a restart would then report it under a second
        // identity.
        deliver_active_incident(router, state, &key).await?;
        {
            let mut state = state.lock().unwrap_or_else(|error| error.into_inner());
            if state
                .active
                .get(&key)
                .is_some_and(|incident| incident.incident_id == existing_id)
            {
                state.active.remove(&key);
            }
        }
    }
    let process_observation = process_observation(router, &captured.agent).await;
    let native_status = probe_native_status(router, &captured).await;
    let Some(after_probe) = revalidate_probe(
        router,
        check,
        &captured,
        IncidentKind::SourceUnhealthy,
        children_window,
    )
    .await?
    else {
        return Ok(());
    };
    let loss_turn_id = {
        let store = router.inner.store.readers().snapshot()?;
        store.attention_loss_turn_id(agent_id, generation, event_seq)?
    };
    let mut report = build_report(
        &after_probe,
        IncidentKind::SourceUnhealthy,
        ReportContext {
            phase: ReportPhase::Incident,
            incident_id: incident_id.clone(),
            activity: activity_context(&after_probe),
            observed_at: now_ms(),
            suspicion_window: None,
            threshold_basis: None,
            trigger_event_seq: Some(event_seq),
            native_status,
            process_observation,
        },
    );
    if let Some(turn_id) = loss_turn_id {
        report.turn_id = Some(turn_id);
    }
    report.reason = "agent_lost".to_owned();
    let frozen = freeze_loss_report(report, loss_ts);
    let incident_id = frozen.report.incident_id.clone();
    let baseline_progress_at = frozen.report.progress_basis_at;
    let baseline_model_progress_at = frozen.report.last_model_progress_at;
    state
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .active
        .insert(
            key.clone(),
            ActiveIncident {
                incident_id,
                baseline_progress_at,
                baseline_model_progress_at,
                incident_delivery: Some(frozen),
                recovery_delivery: None,
                is_loss: true,
            },
        );
    persist_loss_report(router, state, &key).await
}

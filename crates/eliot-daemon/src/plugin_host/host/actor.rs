//! Agent actor lifecycle and stop handling.
//!
//! Owns the live run_agent_inner message loop: start sequencing, steer and
//! snapshot fan-out, queued-stop admission and force settlement. Shared
//! ordering and generation ownership stay with super; this module only
//! hosts the loop so host.rs no longer concentrates it alongside
//! authenticated source-request intake.

use super::super::connection::{MAX_PENDING_CALLS, PLUGIN_TRANSPORT_WHERE};
use super::{
    AgentActorConfig, MAX_PENDING_SNAPSHOT_READS, PendingFailure, PendingSnapshotFuture,
    PendingSteerFuture, PluginClient, PluginCommandCompletion, PluginSnapshotCompletion, RPC_GRACE,
    RuntimeEffect, RuntimeMessage, STOP_GRACE, SnapshotWait, agent_command_params, cleanup_actor,
    cleanup_startup, complete_plugin_command, custody_label, drain_owned_source_reader,
    fence_command_routing, fence_runtime_generation, initialize_agent, is_failed_start_result,
    mark_lost_state, mark_lost_state_with_exit, record_plugin_error, redact_native_error,
    resolve_commit_roots, resolve_resume_config, resolve_send_config, retire_failed_start,
    settle_drained_source_exit, settle_owned_source_exit, shutdown_and_wait_child, snapshot_future,
    validate_applied, validate_start_result, wait_child, wait_for_stop_exit_proof, wait_stop_child,
};
use crate::common::OrJsonError;
use crate::monitor::Monitoring;
use crate::platform::OwnedChild;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_core::{Agent, AgentStartParams, AgentState, CommandState, Error, FailureOrigin, Result};
use eliot_plugin::protocol::{AgentStartBlocker, ArchivedResumeBinding};
use eliot_plugin::start_classification::{StartFailureFact, is_proven_no_effect};
use eliot_plugin::{StderrCapture, StderrView};
use eliot_store::AgentLossEvidence;
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde_json::{Value, json};
#[cfg(windows)]
use std::time::Duration;
use std::{
    collections::VecDeque,
    sync::{Arc, Weak},
};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

/// Linux spontaneous root-exit observation only: report the plugin process
/// exit without reaping while its birth identity still anchors group
/// signals. The `select!` caller fences routing once this wins, then runs
/// the bounded group drain and the reap to completion outside the select so
/// a queued message cannot cancel the drain and restart the grace period.
/// Never signals a bare reused PGID: every group signal goes through the
/// birth-checked leader identity.
#[cfg(target_os = "linux")]
async fn spontaneous_root_wait(
    child: &mut OwnedChild,
    _monitoring: &Monitoring,
    _agent: &Agent,
) -> Result<()> {
    child.wait_exit_unreaped().await
}

/// Non-Linux spontaneous root-exit wait: plain reap; group proof stays with
/// the platform observer (Windows Job) or is unavailable (other Unix).
#[cfg(not(target_os = "linux"))]
async fn spontaneous_root_wait(
    child: &mut OwnedChild,
    _: &Monitoring,
    _: &Agent,
) -> (Result<std::process::ExitStatus>, bool) {
    (child.wait().await, false)
}

/// Arbitrate a finished reader against an observed root exit: an exit the OS
/// already reported wins over EOF or task failure, so the reader arm never
/// masks spontaneous-exit evidence with `stream_eof_without_session_terminal`.
/// Returns the source-gap reason and whether the shared root-exit settlement
/// path must run instead of the reader-loss path.
pub(super) fn arbitrate_reader_close(root_exited: bool, reader_ok: bool) -> (&'static str, bool) {
    if root_exited {
        ("root_exit_without_session_terminal", true)
    } else if reader_ok {
        ("stream_eof_without_session_terminal", false)
    } else {
        ("stream_task_failed", false)
    }
}

/// The monitor may prove Job exit after the actor's bounded wait. The event
/// only wakes the Store readback for the exact generation.
#[cfg(windows)]
async fn wait_for_late_family_exit(
    state: &Weak<super::HostState>,
    key: &super::AgentKey,
) -> Option<eliot_store::OwnedExitProof> {
    let host = state.upgrade()?;
    let mut events = host.bus.subscribe();
    drop(host);
    loop {
        {
            let host = state.upgrade()?;
            let store = host.store.admission().await;
            if !matches!(store.get_agent(&key.id), Ok(Some(agent))
                if agent.generation == key.generation && !agent.is_terminal())
            {
                return None;
            }
            match store.owned_exit_proof(&key.id, key.generation) {
                Ok(proof) if proof.process_custody_exited => return Some(proof),
                Ok(_) => {}
                Err(_) => return None,
            }
        }
        loop {
            match events.recv().await {
                Ok(event) if event.agent.as_deref() == Some(key.id.as_str()) => break,
                Ok(_) => {}
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => break,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

async fn settle_unplanned_source_exit(
    state: &Weak<super::HostState>,
    key: &super::AgentKey,
    drained: bool,
    exited: bool,
    reason: &'static str,
) -> Result<()> {
    let initial = settle_drained_source_exit(state, key, drained, exited, reason).await;
    #[cfg(windows)]
    if drained
        && !exited
        && let Some(proof) = wait_for_late_family_exit(state, key).await
    {
        if proof.native_source_drained {
            return Ok(());
        }
        // Producer-owned frames can need exit proof before they can be replayed.
        return settle_drained_source_exit(state, key, true, true, reason).await;
    }
    initial
}

/// Shared spontaneous root-exit settlement: custody drain, then source and
/// loss settlement with the `root_exited` cause and its exit evidence. Linux
/// keeps #702's drain-before-reap order: the leader stays unreaped while the
/// owned group drains, and only the bounded reap clears the birth-checked
/// identity. Both the spontaneous-exit arm and the reader-EOF arbitration run
/// this path only when no stop was planned, so EOF cannot mask root exit.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
pub(super) async fn settle_observed_root_exit(
    state: &Weak<super::HostState>,
    key: &super::AgentKey,
    child: &mut OwnedChild,
    monitoring: &Monitoring,
    agent: &Agent,
    event_task: &mut tokio::task::JoinHandle<()>,
    completed_reader: Option<std::result::Result<(), tokio::task::JoinError>>,
    stderr: &StderrView,
) {
    // Fence routing before the bounded cleanup so no racing dispatch enters.
    if let Some(state) = state.upgrade() {
        fence_command_routing(&state, key);
    }
    // Linux: observe without reaping while the birth identity still anchors
    // group signals, then run the bounded group drain and the reap to
    // completion outside the select so a queued message cannot cancel the
    // drain and restart the grace period. Never signals a bare reused PGID:
    // every group signal goes through the birth-checked leader identity.
    #[cfg(target_os = "linux")]
    let (status, _group_drained) = {
        let observed = child.try_wait_exit_unreaped();
        let _ = monitoring.sample_generation(agent).await;
        // A failed observation proves nothing about the group: still
        // terminate and drain before reaping so surviving descendants get a
        // signal, then report unknown via drained=false below.
        let group_drained = if observed.is_ok_and(|exited| exited) {
            super::linux_drain_owned_group(child, STOP_GRACE).await
        } else {
            let _ = child.terminate();
            let _ = super::linux_drain_owned_group(child, STOP_GRACE).await;
            false
        };
        if group_drained {
            let _ = monitoring.sample_generation(agent).await;
        }
        // Reap only after the bounded cleanup: the numeric PGID cannot be
        // reused between the final observation and this reap because the
        // exited leader is still unreaped. The reap itself is bounded: a
        // failed observation may leave the child live (/proc loss also
        // defeats birth-checked termination), and an unbounded wait would
        // hang before source settlement. A timeout keeps status Err so the
        // unknown-custody settlement below reports it.
        (child.wait_bounded(STOP_GRACE).await, group_drained)
    };
    #[cfg(not(target_os = "linux"))]
    let (status, _group_drained) = (child.wait().await, false);
    // The plugin process exit is process evidence: its numeric code (and
    // NTSTATUS for crash statuses) with the redacted stderr tail is recorded
    // on `agent.lost` below. A killed process has no code; the tail still
    // says what it last reported.
    let exit = eliot_core::ProcessExit::from_code(
        status
            .as_ref()
            .ok()
            .and_then(|status| child.reported_exit_code(*status)),
    );
    let stderr_tail = stderr.snapshot().text;
    if status.is_ok() {
        let _ = monitoring.sample_generation(agent).await;
    }
    // Keep source authorization intact throughout the bounded drain. A reader
    // arm that already consumed the JoinHandle result passes it here so this
    // path never polls the completed handle a second time (Tokio panics on
    // poll-after-completion). Only a still-pending reader is awaited.
    let (gap_reason, drained) = match completed_reader {
        Some(Ok(())) => ("root_exit_without_session_terminal", true),
        Some(Err(_)) => ("root_exit_source_failed", true),
        None => match timeout_at(Instant::now() + STOP_GRACE, &mut *event_task).await {
            Ok(Ok(())) => ("root_exit_without_session_terminal", true),
            Ok(Err(_)) => ("root_exit_source_failed", true),
            Err(_) => {
                event_task.abort();
                let drained = timeout_at(Instant::now() + RPC_GRACE, event_task)
                    .await
                    .is_ok();
                ("root_exit_drain_timeout", drained)
            }
        },
    };
    #[cfg(windows)]
    let control_gone = match child.wait_family_empty(Duration::ZERO).await {
        Ok(true) => true,
        Ok(false) => {
            let _ = child.terminate();
            matches!(child.wait_family_empty(STOP_GRACE).await, Ok(true))
        }
        Err(_) => false,
    };
    // Unix custody remains degraded: leader exit proves native control loss,
    // not that every descendant has been contained.
    #[cfg(all(unix, not(target_os = "linux")))]
    let control_gone = status.is_ok();
    #[cfg(target_os = "linux")]
    let control_gone = status.is_ok() && _group_drained;
    if control_gone {
        let _ = monitoring.sample_generation(agent).await;
    }
    let source_settled =
        settle_unplanned_source_exit(state, key, drained, control_gone, gap_reason)
            .await
            .is_ok();
    if source_settled {
        // A crash report bound to this spawn attributes the exit to Swarm.
        let crash = super::plugin_crash_marker(&stderr_tail, stderr.crash_line_prefix());
        if let Some(marker) = crash.as_ref() {
            super::record_plugin_crash(state, marker);
        }
        mark_lost_state_with_exit(
            state,
            key,
            eliot_core::PLUGIN_ROOT_EXITED_REASON,
            AgentLossEvidence {
                exit: Some(exit),
                stderr_tail: Some(stderr_tail),
                origin: crash.as_ref().map(|_| FailureOrigin::Swarm),
                origin_evidence: crash.map(|marker| marker.summary()),
            },
        )
        .await;
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
pub(super) async fn run_agent_inner(
    actor: AgentActorConfig,
    mut child: Option<OwnedChild>,
    client: PluginClient,
    mut event_task: tokio::task::JoinHandle<()>,
    mut messages: mpsc::Receiver<RuntimeMessage>,
    started: oneshot::Sender<Result<Value>>,
    stderr_capture: &mut Option<StderrCapture>,
    pending_failure: &mut Option<PendingFailure>,
) {
    // Drop order is load-bearing: every handle stays owned by this frame and
    // the phase helpers only borrow it. Locals drop in reverse declaration
    // order, so a surviving child drops after the command receiver, event
    // task, monitor and client, exactly as before the split. The child is
    // taken only where the inline code moved or dropped it.
    let mut stashed = Vec::new();
    if !run_agent_startup(
        &actor,
        &client,
        &mut child,
        &mut event_task,
        started,
        stderr_capture,
        pending_failure,
        &mut messages,
        &mut stashed,
    )
    .await
    {
        return;
    }
    let ready = ReadyAgentActor {
        state: actor.state,
        monitoring: actor.monitoring,
        key: actor.key,
        agent: actor.agent,
        journal: actor.journal,
        plugin_credential: actor.plugin_credential,
        source_credentials: actor.source_credentials,
        stderr: actor.stderr,
    };
    *pending_failure = run_ready_agent(ready, child, client, event_task, messages, stashed).await;
}

pub(super) struct ReadyAgentActor {
    pub state: Weak<super::HostState>,
    pub monitoring: super::Monitoring,
    pub key: super::AgentKey,
    pub agent: super::Agent,
    pub journal: eliot_plugin::peer::journal::Journal,
    pub plugin_credential: String,
    pub source_credentials: Arc<[String]>,
    pub stderr: super::StderrView,
}

pub(super) async fn run_ready_agent(
    actor: ReadyAgentActor,
    mut child: Option<OwnedChild>,
    client: PluginClient,
    mut event_task: tokio::task::JoinHandle<()>,
    mut messages: mpsc::Receiver<RuntimeMessage>,
    stashed: Vec<RuntimeMessage>,
) -> Option<PendingFailure> {
    let ReadyAgentActor {
        state,
        monitoring,
        key,
        agent,
        journal,
        plugin_credential,
        source_credentials,
        stderr,
    } = actor;
    let mut failure = None;
    let mut pending_steers: FuturesUnordered<PendingSteerFuture> = FuturesUnordered::new();
    let mut pending_snapshots: FuturesUnordered<PendingSnapshotFuture> = FuturesUnordered::new();
    drive_agent_dispatch(AgentDispatch {
        state: &state,
        monitoring: &monitoring,
        key: &key,
        agent: &agent,
        journal: &journal,
        source_credentials: &source_credentials,
        stderr: &stderr,
        client: &client,
        child: &mut child,
        event_task: &mut event_task,
        messages: &mut messages,
        pending_steers: &mut pending_steers,
        pending_snapshots: &mut pending_snapshots,
        pending_failure: &mut failure,
        deferred: VecDeque::from(stashed),
    })
    .await;
    settle_agent_actor(
        &state,
        &key,
        &plugin_credential,
        &mut pending_steers,
        pending_snapshots,
        &client,
        &agent,
        &stderr,
        &source_credentials,
        &mut failure,
    )
    .await;
    failure
}

/// Borrowed dispatch-loop handles. Every handle stays owned by
/// `run_agent_inner` so the drop order there never moves; the loop only
/// borrows, and takes `child` exactly where the inline code dropped it.
struct AgentDispatch<'a> {
    state: &'a Weak<super::HostState>,
    monitoring: &'a super::Monitoring,
    key: &'a super::AgentKey,
    agent: &'a super::Agent,
    journal: &'a eliot_plugin::peer::journal::Journal,
    source_credentials: &'a Arc<[String]>,
    stderr: &'a super::StderrView,
    client: &'a PluginClient,
    child: &'a mut Option<OwnedChild>,
    event_task: &'a mut tokio::task::JoinHandle<()>,
    messages: &'a mut mpsc::Receiver<RuntimeMessage>,
    pending_steers: &'a mut FuturesUnordered<PendingSteerFuture>,
    pending_snapshots: &'a mut FuturesUnordered<PendingSnapshotFuture>,
    pending_failure: &'a mut Option<PendingFailure>,
    deferred: VecDeque<RuntimeMessage>,
}

/// One startup RPC raced against actor control messages.
enum StartupStep<T> {
    /// The RPC finished; handle its outcome normally.
    Done(T),
    /// Stop/daemon-force (or channel close) arrived; unwind the startup.
    /// Boxed: the message dwarfs the RPC outcome.
    Cancel(Option<Box<RuntimeMessage>>),
}

/// Drive the startup RPC while draining actor control messages.
/// Command and snapshot traffic waits in `stashed` for the dispatch loop;
/// Stop and daemon-force cancel the step so the caller unwinds. A full
/// stash refuses further commands like the dispatch loop instead of
/// growing without bound behind a hung start.
async fn select_startup_step<T>(
    step: impl std::future::Future<Output = T>,
    messages: &mut mpsc::Receiver<RuntimeMessage>,
    stashed: &mut Vec<RuntimeMessage>,
) -> StartupStep<T> {
    tokio::pin!(step);
    loop {
        tokio::select! {
            biased;
            output = &mut step => return StartupStep::Done(output),
            message = messages.recv() => match message {
                Some(control @ (RuntimeMessage::Stop { .. } | RuntimeMessage::DaemonForce { .. })) => {
                    return StartupStep::Cancel(Some(Box::new(control)));
                }
                Some(message) => {
                    if stashed.len() < MAX_PENDING_CALLS {
                        stashed.push(message);
                    } else {
                        let error =
                            Error::new(ErrorCode::Busy, "Agent plugin command queue is full");
                        match message {
                            RuntimeMessage::Command { reply, .. }
                            | RuntimeMessage::Snapshot { reply, .. } => {
                                let _ = reply.send(Err(error));
                            }
                            RuntimeMessage::Stop { .. } | RuntimeMessage::DaemonForce { .. } => {
                                unreachable!("control messages return above")
                            }
                        }
                    }
                }
                None => return StartupStep::Cancel(None),
            },
        }
    }
}

/// Unwind a hung startup after Stop/daemon-force (or channel close): reap
/// the starting child exactly like a failed start, fail readiness as
/// cancelled, and answer the control message. Always returns false: the
/// actor ends. The cancelled RPC may have dispatched, so the launch
/// settles Unknown-with-cause and the Stop reconciles from exit proofs.
async fn cancel_agent_startup(
    actor: &AgentActorConfig,
    child: &mut Option<OwnedChild>,
    event_task: &mut tokio::task::JoinHandle<()>,
    started: oneshot::Sender<Result<Value>>,
    stderr_capture: &mut Option<StderrCapture>,
    pending_failure: &mut Option<PendingFailure>,
    message: Option<Box<RuntimeMessage>>,
) -> bool {
    let message = message.map(|message| *message);
    let exit_proved = cleanup_startup(
        actor,
        child
            .take()
            .expect("actor owns the starting child until cleanup"),
        event_task,
        stderr_capture,
        pending_failure,
        false,
        None,
    )
    .await;
    let _ = started.send(Err(Error::new(
        ErrorCode::Cancelled,
        "Agent start was cancelled before readiness was established",
    )));
    match message {
        Some(RuntimeMessage::Stop { reply, .. }) => {
            let _ = reply.send(Err(Error::new(
                ErrorCode::Cancelled,
                "Agent start was cancelled before readiness was established",
            )));
        }
        Some(RuntimeMessage::DaemonForce { reply, .. }) => {
            let _ = reply.send(if exit_proved {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "daemon force could not confirm startup custody termination",
                ))
            });
        }
        Some(_) => unreachable!("startup select only surfaces control messages"),
        None => {}
    }
    false
}

/// Start sequencing: initialize the native source, resolve resume overlays,
/// and run the `agent.start` handshake. Every handle is borrowed: the child
/// is taken only where the inline code moved it into cleanup, so a cancelled
/// startup drops the handles in the actor frame's original order. Success
/// leaves the live child and event task in place; every failure path answers
/// `started` and cleans up exactly as before, returning `false`.
/// The two unbounded RPC phases race actor control messages: Stop and
/// daemon-force cancel a hung start, while other traffic waits in `stashed`
/// for the dispatch loop.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
async fn run_agent_startup(
    actor: &AgentActorConfig,
    client: &PluginClient,
    child: &mut Option<OwnedChild>,
    event_task: &mut tokio::task::JoinHandle<()>,
    started: oneshot::Sender<Result<Value>>,
    stderr_capture: &mut Option<StderrCapture>,
    pending_failure: &mut Option<PendingFailure>,
    messages: &mut mpsc::Receiver<RuntimeMessage>,
    stashed: &mut Vec<RuntimeMessage>,
) -> bool {
    let initialize_started = Instant::now();
    let initialized = select_startup_step(initialize_agent(actor, client), messages, stashed).await;
    let source_plan = match initialized {
        StartupStep::Done(Ok(source_plan)) => source_plan,
        StartupStep::Done(Err(error)) => {
            let proven_no_dispatch = error.code == ErrorCode::NativeNotDispatched;
            let origin = startup_loss_origin(&error);
            cleanup_startup(
                actor,
                child
                    .take()
                    .expect("actor owns the starting child until cleanup"),
                &mut *event_task,
                stderr_capture,
                pending_failure,
                proven_no_dispatch,
                origin,
            )
            .await;
            let _ = started.send(Err(error));
            return false;
        }
        StartupStep::Cancel(message) => {
            return cancel_agent_startup(
                actor,
                child,
                event_task,
                started,
                stderr_capture,
                pending_failure,
                message,
            )
            .await;
        }
    };
    let initialized_at = Instant::now();
    // A resume that inherited a `configure` overlay carries its effective
    // values as the native realignment target: the retained session
    // already runs them, so the plugin must prove them instead of
    // reverting to the frozen snapshot.
    let config = async {
        let resume = resolve_resume_config(actor).await?;
        let roots = resolve_commit_roots(actor).await?;
        Ok::<_, Error>((resume, roots))
    };
    let (resume_config, commit_roots) = match config.await {
        Ok(config) => config,
        Err(error) => {
            let origin = startup_loss_origin(&error);
            cleanup_startup(
                actor,
                child
                    .take()
                    .expect("actor owns the starting child until cleanup"),
                &mut *event_task,
                stderr_capture,
                pending_failure,
                true,
                origin,
            )
            .await;
            let _ = started.send(Err(error));
            return false;
        }
    };
    let (model_override, effort_override, config_revision) = match resume_config {
        Some((model, effort, revision)) => (model, effort, Some(revision)),
        None => (None, None, None),
    };
    let mut owner_rules = actor.owner_rules.clone();
    if !commit_roots.is_empty() {
        let rules = owner_rules.get_or_insert_default();
        if !rules.is_empty() {
            rules.push_str("\n\n");
        }
        rules.push_str(crate::work_truth::REF_WRITE_REFUSAL);
    }
    let start_params = AgentStartParams {
        agent_id: actor.agent.id.clone(),
        generation: actor.agent.generation,
        agent_mcp_url: actor
            .state
            .upgrade()
            .and_then(|state| state.agent_mcp_url.clone()),
        command_id: actor.start_command.id.clone(),
        deadlines: actor.deadlines,
        owner_rules,
        profile: Some(super::start_wire_profile(&actor.agent)),
        workspace: actor.agent.workspace.clone(),
        target_environment: Some(actor.target_environment.clone()),
        mcp_environment: actor.mcp_environment.clone(),
        pass_agent_identity_to_shell: Some(actor.pass_agent_identity_to_shell),
        note: None,
        source_plan: Some(source_plan),
        source_state: actor.source_state.clone(),
        resume_from: actor.resume_from.clone(),
        initial: None,
        model_override,
        effort_override,
        config_revision,
        commit_roots,
    };
    let native_started = Instant::now();
    // PluginClient validates the exact completed RPC frame, including its
    // allocated request ID and newline, before any bytes reach the writer.
    let start = match serde_json::to_value(start_params).or_json_error(
        ErrorCode::Internal,
        "agent.start params could not be encoded",
    ) {
        Ok(params) => {
            match select_startup_step(
                start_with_archive_recovery(actor, client, params),
                messages,
                stashed,
            )
            .await
            {
                StartupStep::Done(start) => start,
                StartupStep::Cancel(message) => {
                    return cancel_agent_startup(
                        actor,
                        child,
                        event_task,
                        started,
                        stderr_capture,
                        pending_failure,
                        message,
                    )
                    .await;
                }
            }
        }
        Err(error) => Err(error),
    };
    crate::logging::record_debug(
        &eliot_core::SecretPolicy::new(actor.source_credentials.iter()),
        "agent.handshake_timing",
        &[
            ("agent_id", &actor.agent.id),
            ("command_id", &actor.start_command.id),
        ],
        &[
            (
                "initialize_ms",
                (initialized_at - initialize_started)
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
            ),
            (
                "start_prepare_ms",
                (native_started - initialized_at)
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
            ),
            (
                "native_start_ms",
                native_started
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
            ),
        ],
    );
    match start {
        Ok(mut value)
            if validate_start_result(&value, &actor.agent, &actor.start_command).is_ok() =>
        {
            if value["state"] == "start_failure" {
                let evidence = decode_start_failure(actor, &value);
                let custody_error = match &evidence {
                    Ok(fact) => record_start_failure_custody(actor, fact).await.err(),
                    Err(_) => None,
                };
                let no_effect = evidence
                    .as_ref()
                    .is_ok_and(|fact| is_proven_no_effect(fact.point));
                if let Some(state) = actor.state.upgrade() {
                    fence_command_routing(&state, &actor.key);
                }
                let exit_proved = cleanup_startup(
                    actor,
                    child
                        .take()
                        .expect("actor owns the starting child until cleanup"),
                    event_task,
                    stderr_capture,
                    pending_failure,
                    no_effect,
                    None,
                )
                .await;
                let response = evidence.map(|_| {
                    value["state"] = json!(if no_effect && exit_proved {
                        "failed"
                    } else {
                        "unknown"
                    });
                    if let Some(error) = custody_error {
                        value["cause"] = json!("startup_native_custody_unrecorded");
                        value["custody_error"] = json!(error.code);
                    } else if !exit_proved {
                        value["cause"] = json!("startup_custody_exit_unconfirmed");
                    } else if !no_effect {
                        value["cause"] = json!("native_start_effect_unknown");
                    }
                    value
                });
                let _ = started.send(response);
                return false;
            }
            if is_failed_start_result(&value) {
                // The plugin proved the generation did not become ready.
                // Retire and drain this exact
                // plugin actor and process tree first so Store sees the
                // generation's processes exit and the owned-exit proof path
                // releases the capacity reservation, then deliver the
                // authoritative Failed outcome. No re-dispatch.
                retire_failed_start(
                    client,
                    child
                        .as_mut()
                        .expect("actor owns the starting child until retire"),
                    &mut *event_task,
                    actor,
                    pending_failure,
                )
                .await;
                let _ = started.send(Ok(value));
                return false;
            }
            let _ = started.send(Ok(value));
        }
        Ok(_) => {
            let error = Error::new(
                ErrorCode::Unknown,
                "plugin start did not prove session readiness",
            );
            let _ = started.send(Err(error));
        }
        Err(error) => {
            let error = redact_native_error(error, &actor.source_credentials);
            let native_endpoint_exited =
                error.code.as_str() == eliot_plugin::native_stdio::NATIVE_ENDPOINT_EXITED;
            let error = if native_endpoint_exited {
                // Endpoint death settles Agent lifecycle, not the dispatched
                // native effect: the caller still receives Unknown.
                error.with_code(ErrorCode::Unknown)
            } else {
                error
            };
            let uncertain = error.code == ErrorCode::Unknown;
            let proven_no_dispatch = error.code == ErrorCode::NativeNotDispatched;
            let origin = startup_loss_origin(&error);
            let _ = started.send(Err(error));
            if !uncertain || native_endpoint_exited {
                cleanup_startup(
                    actor,
                    child
                        .take()
                        .expect("actor owns the starting child until cleanup"),
                    &mut *event_task,
                    stderr_capture,
                    pending_failure,
                    proven_no_dispatch,
                    origin,
                )
                .await;
                return false;
            }
        }
    }
    true
}

fn decode_start_failure(actor: &AgentActorConfig, value: &Value) -> Result<StartFailureFact> {
    let invalid = || Error::new(ErrorCode::Unknown, "invalid native start failure evidence");
    let fact: StartFailureFact =
        serde_json::from_value(value["start_failure"].clone()).map_err(|_| invalid())?;
    if fact.phase.is_empty()
        || fact.phase.len() > 64
        || !fact
            .phase
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
        || fact.native_pid == Some(0)
    {
        return Err(invalid());
    }
    if let Some(subject) = &fact.native_subject {
        let policy = eliot_core::SecretPolicy::new(actor.source_credentials.iter());
        let valid_identity = |value: &str| {
            !value.is_empty()
                && value.len() <= 1024
                && value.trim() == value
                && !value.chars().any(char::is_control)
                && !policy.contains_native_secret(value)
        };
        if is_proven_no_effect(fact.point)
            || !valid_identity(&subject.native_scope)
            || !valid_identity(&subject.native_ref)
        {
            return Err(invalid());
        }
    }
    Ok(fact)
}

async fn record_start_failure_custody(
    actor: &AgentActorConfig,
    fact: &StartFailureFact,
) -> Result<()> {
    let Some(subject) = &fact.native_subject else {
        return Ok(());
    };
    let state = actor.state.upgrade().ok_or_else(|| {
        Error::new(
            ErrorCode::Unavailable,
            "daemon stopped before retaining startup custody",
        )
    })?;
    let artifact = crate::router::cleanup::native_session_custody(
        &actor.agent,
        &subject.native_scope,
        &subject.native_ref,
    );
    let result = state
        .store
        .record_startup_native_session(&actor.start_command.id, artifact)
        .await;
    if let Err(error) = &result {
        // The command outcome remains the primary readback. Keep the exact
        // binding in the existing daemon log if the Store writer also fails.
        let generation = actor.agent.generation.to_string();
        crate::logging::record(
            &eliot_core::SecretPolicy::new(actor.source_credentials.iter()),
            "agent.start_custody_failed",
            &[
                ("agent_id", &actor.agent.id),
                ("generation", &generation),
                ("command_id", &actor.start_command.id),
                ("native_scope", &subject.native_scope),
                ("native_ref", &subject.native_ref),
                ("error_code", error.code.as_str()),
            ],
            None,
        );
    }
    result
}

/// The actor owns one recovery decision for this dispatched Resume. Neither
/// an uncertain restore nor a second refusal can trigger another native write.
async fn start_with_archive_recovery(
    actor: &AgentActorConfig,
    client: &PluginClient,
    params: Value,
) -> Result<Value> {
    let start = RuntimeEffect::prepare(
        &actor.journal,
        &actor.start_command.id,
        None,
        "agent.start",
        params,
    )
    .await?
    .dispatch(client)
    .await?;
    if start["state"] != "native_session_archived" {
        return Ok(start);
    }
    let Ok(AgentStartBlocker::NativeSessionArchived(binding)) = serde_json::from_value(start)
    else {
        return Err(Error::new(
            ErrorCode::Unknown,
            "native archive refusal has no exact binding",
        ));
    };
    if actor.start_command.verb != "resume"
        || binding.agent_id != actor.agent.id
        || binding.generation != actor.agent.generation
        || binding.command_id != actor.start_command.id
        || binding.native_ref.trim().is_empty()
        || actor
            .resume_from
            .as_ref()
            .and_then(|subject| subject["native_ref"].as_str())
            != Some(binding.native_ref.as_str())
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "native archive refusal does not match the dispatched Resume",
        ));
    }
    let request = serde_json::to_value(&binding).or_json_error(
        ErrorCode::NativeNotDispatched,
        "archive restore binding could not be encoded",
    )?;
    if !archive_resume_is_current(actor).await? {
        return Err(Error::new(
            ErrorCode::NativeNotDispatched,
            "archived Resume is no longer current",
        ));
    }
    actor
        .journal
        .begin(
            actor.start_command.id.clone(),
            None,
            "native.unarchive",
            &request,
        )
        .await?;
    let restored = client.call("native.unarchive", request.clone()).await
        .map_err(|error| {
            if error.code == ErrorCode::NativeNotDispatched {
                error.with_message(format!("Native restoration was refused for {}. Restore that session in its retained harness store before retrying Resume.", binding.native_ref))
            } else {
                error.with_code(ErrorCode::Unknown)
            }
        })?;
    if serde_json::from_value::<ArchivedResumeBinding>(restored)
        .ok()
        .as_ref()
        != Some(&binding)
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "archive restore did not acknowledge the exact Resume binding",
        ));
    }
    if !archive_resume_is_current(actor)
        .await
        .map_err(|error| error.with_code(ErrorCode::Unknown))?
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "native archive restored after the Resume binding changed",
        ));
    }
    RuntimeEffect::prepare(
        &actor.journal,
        &actor.start_command.id,
        None,
        "agent.start.continue",
        request,
    )
    .await?
    .dispatch(client)
    .await
    .map_err(|error| {
        if error.code == ErrorCode::NativeNotDispatched {
            error.with_code(ErrorCode::Unknown).with_message(
                "native archive was restored but Resume continuation was not dispatched",
            )
        } else {
            error
        }
    })
}

async fn archive_resume_is_current(actor: &AgentActorConfig) -> Result<bool> {
    let state = actor.state.upgrade().ok_or_else(|| {
        Error::new(
            ErrorCode::Unknown,
            "plugin host stopped during archived Resume",
        )
    })?;
    let agent = actor.agent.clone();
    let start = actor.start_command.id.clone();
    crate::common::read_snapshot(&state.projection_readers, move |store| {
        let current = store.get_agent(&agent.id)?.is_some_and(|current| {
            current.generation == agent.generation
                && current.state == AgentState::Starting
                && !current.archived
                && current.native_ref == agent.native_ref
                && current.native_scope == agent.native_scope
        });
        Ok(current
            && store.get_command(&start)?.is_some_and(|command| {
                command.state == CommandState::Dispatched
                    && command.generation == Some(agent.generation)
            })
            && !store.generation_has_open_stop(&agent.id, agent.generation)?)
    })
    .await
}

fn startup_loss_origin(error: &Error) -> Option<FailureOrigin> {
    // The daemon's RPC classification describes the broken pipe. The loss
    // event describes the owned plugin process and keeps its own evidence.
    if error.failure_where.as_deref() == Some(PLUGIN_TRANSPORT_WHERE) {
        None
    } else {
        error.origin
    }
}

fn defer_pending_agent_message(deferred: &mut VecDeque<RuntimeMessage>, message: RuntimeMessage) {
    if deferred.len() >= MAX_PENDING_CALLS {
        // An abandoned read must not hold a queue slot behind a long command.
        deferred.retain(|message| {
            !matches!(message, RuntimeMessage::Snapshot { wait, reply, .. }
                if wait.expired() || reply.is_closed())
        });
    }
    if deferred.len() < MAX_PENDING_CALLS {
        deferred.push_back(message);
    } else {
        let error = Error::new(ErrorCode::Busy, "Agent plugin command queue is full");
        match message {
            RuntimeMessage::Command { reply, .. } | RuntimeMessage::Snapshot { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            _ => unreachable!(),
        }
    }
}

/// Typed process/source/control message handling: supervise the plugin child,
/// source stream, and queued commands, stops, snapshots, and daemon force
/// until the loop exits. Every
/// handle is borrowed from the actor frame; `child` is taken only where the
/// inline code dropped it.
async fn drive_agent_dispatch(dispatch: AgentDispatch<'_>) {
    let AgentDispatch {
        state,
        monitoring,
        key,
        agent,
        journal,
        source_credentials,
        stderr,
        client,
        child: child_slot,
        event_task,
        messages,
        pending_steers,
        pending_snapshots,
        pending_failure,
        mut deferred,
    } = dispatch;
    let mut command_pending = false;
    // while_let_loop does not apply: the child borrow must end before
    // take() on break paths, which a while-let condition cannot express.
    #[allow(
        clippy::while_let_loop,
        reason = "A while-let borrow would overlap the required take on loop exit."
    )]
    loop {
        let Some(child) = child_slot.as_mut() else {
            // take() below only runs on break paths; the loop never re-enters
            // without a child.
            break;
        };
        tokio::select! {
            _ = spontaneous_root_wait(child, monitoring, agent) => {
                // The exit observation alone won the select. The reader is
                // still pending, so settlement awaits it below.
                settle_observed_root_exit(state, key, child, monitoring, agent, event_task, None, stderr).await;
                break;
            }
            event_result = &mut *event_task => {
                if let Some(state) = state.upgrade() {
                    fence_command_routing(&state, key);
                }
                // Arbitration: a root exit the OS already reported wins over
                // EOF or task failure, so this arm never masks
                // spontaneous-exit evidence with a stream gap reason. The
                // select already consumed the JoinHandle result; passing it
                // avoids polling the completed handle again inside settlement.
                let (gap_reason, is_root_exit) =
                    arbitrate_reader_close(child.try_observe_root_exit(), event_result.is_ok());
                if is_root_exit {
                    settle_observed_root_exit(state, key, child, monitoring, agent, event_task, Some(event_result), stderr).await;
                    break;
                }
                // A Runtime can exit between the EOF check and termination.
                // Read back the family even when the signal reports an error.
                let _ = child.terminate();
                let control_gone = wait_child(&mut *child, STOP_GRACE, monitoring, agent).await;
                let source_settled = settle_unplanned_source_exit(
                    state, key, true, control_gone, gap_reason,
                ).await.is_ok();
                if source_settled {
                    mark_lost_state(state, key, gap_reason).await;
                }
                break;
            }
            completion = pending_snapshots.next(), if !pending_snapshots.is_empty() => {
                if let Some(completion) = completion {
                    if let Err(error) = &completion.result {
                        record_plugin_error(
                            error,
                            &completion.agent_id,
                            completion.generation,
                            &completion.command_id,
                            source_credentials,
                        );
                    }
                    let _ = completion.reply.send(completion.result);
                }
            }
            completion = pending_steers.next(), if !pending_steers.is_empty() => {
                if let Some(completion) = completion {
                    if completion.command.verb != "steer" {
                        command_pending = false;
                    }
                    complete_plugin_command(
                        completion,
                        agent,
                        stderr,
                        source_credentials,
                        pending_failure,
                        client.reader_closed(),
                    );
                }
            }
            message = async {
                if !command_pending && let Some(message) = deferred.pop_front() {
                    return Some(message);
                }
                messages.recv().await
            } => {
                let Some(message) = message else {
                    let _ = child.terminate();
                    let exited = wait_child(&mut *child, STOP_GRACE, monitoring, agent).await;
                    let (reason, drained) = drain_owned_source_reader(
                        event_task, "plugin_owner_closed_without_session_terminal",
                    ).await;
                    if settle_unplanned_source_exit(state, key, drained, exited, reason).await.is_ok() {
                        mark_lost_state(state, key, "plugin_owner_closed_without_session_terminal").await;
                    }
                    break;
                };
                let message = match message {
                    RuntimeMessage::Snapshot { wait, reply, .. } if wait.expired() || reply.is_closed() => {
                        let _ = reply.send(Err(SnapshotWait::busy()));
                        continue;
                    }
                    message => message,
                };
                if command_pending && matches!(message, RuntimeMessage::Command { .. } | RuntimeMessage::Snapshot { .. }) {
                    defer_pending_agent_message(&mut deferred, message);
                    continue;
                }
                match message {
                    RuntimeMessage::Command {
                        command,
                        context,
                        interrupt_deadline,
                        reply,
                    } => {
                        if interrupt_deadline.is_some_and(|until| Instant::now() >= until) {
                            let _ = reply.send(Err(Error::new(
                                ErrorCode::NativeNotDispatched,
                                "Owner interrupt reached the plugin queue after its deadline",
                            )));
                            continue;
                        }
                        let config = match resolve_send_config(state, &command).await {
                            Ok(config) => config,
                            Err(error) => {
                                complete_plugin_command(
                                    PluginCommandCompletion {
                                        command,
                                        reply,
                                        result: Err(error),
                                    },
                                    agent,
                                    stderr,
                                    source_credentials,
                                    pending_failure,
                                    client.reader_closed(),
                                );
                                continue;
                            }
                        };
                        let effect = async {
                            let params = agent_command_params(agent, &command, context, config.as_ref())?;
                            RuntimeEffect::prepare(journal, &command.id, None, "agent.command", params).await
                        }.await;
                        match effect {
                            Err(error) => complete_plugin_command(
                                PluginCommandCompletion {
                                    command,
                                    reply,
                                    result: Err(error),
                                },
                                agent,
                                stderr,
                                source_credentials,
                                pending_failure,
                                client.reader_closed(),
                            ),
                            Ok(effect) if command.verb == "steer" => {
                                let pending_steer_limit =
                                    MAX_PENDING_CALLS.saturating_sub(pending_snapshots.len() + 1);
                                if pending_steers.len() >= pending_steer_limit {
                                    complete_plugin_command(
                                        PluginCommandCompletion {
                                            command,
                                            reply,
                                            result: Err(Error::new(
                                                ErrorCode::NativeNotDispatched,
                                                "plugin has reached its bounded in-flight request limit",
                                            )),
                                        },
                                        agent,
                                        stderr,
                                        source_credentials,
                                        pending_failure,
                                        client.reader_closed(),
                                    );
                                } else {
                                    let (method, params) = effect.into_request();
                                    match client
                                        .begin_call(method, params)
                                        .await
                                    {
                                        Ok(pending_call) => {
                                            pending_steers.push(Box::pin(async move {
                                                let result = pending_call.finish().await;
                                                PluginCommandCompletion {
                                                    command,
                                                    reply,
                                                    result,
                                                }
                                            }));
                                        }
                                        Err(error) => complete_plugin_command(
                                            PluginCommandCompletion {
                                                command,
                                                reply,
                                                result: Err(error),
                                            },
                                            agent,
                                            stderr,
                                            source_credentials,
                                            pending_failure,
                                            client.reader_closed(),
                                        ),
                                    }
                                }
                            }
                            Ok(effect) => {
                                command_pending = true;
                                let client = client.clone();
                                pending_steers.push(Box::pin(async move {
                                    let result = effect.dispatch(&client).await;
                                    PluginCommandCompletion { command, reply, result }
                                }));
                            }
                        }
                    }
                    RuntimeMessage::Snapshot { agent_id, generation, command_id, turn_id, wait, reply } => {
                        if pending_snapshots.len() >= MAX_PENDING_SNAPSHOT_READS {
                            let _ = reply.send(Err(Error::new(
                                ErrorCode::Busy,
                                "Agent status snapshot is already in flight",
                            )));
                        } else {
                            pending_snapshots.push(snapshot_future(
                                client.clone(),
                                turn_id,
                                wait,
                                stderr.clone(),
                                Arc::clone(source_credentials),
                                PluginSnapshotCompletion {
                                    agent_id,
                                    generation,
                                    command_id,
                                    reply,
                                    // Identity pre-built by the caller; the future
                                    // fills the diagnosed result before resolving.
                                    result: Err(Error::new(ErrorCode::Internal, "snapshot result unset")),
                                },
                            ));
                        }
                    }
                    RuntimeMessage::Stop { command, force, deadlines, reply } => {
                        let guarantee = child.guarantee();
                        let (native, graceful, exited) = if force {
                            // Windows force goes directly to the named Job. The
                            // actor provides the equivalent weaker Unix custody.
                            if Instant::now() >= deadlines.queued_until {
                                let _ = reply.send(Err(Error::new(
                                    ErrorCode::NativeNotDispatched,
                                    "stop queue deadline elapsed before custody termination",
                                )));
                                continue;
                            }
                            let exited = child.terminate().is_ok()
                                && wait_stop_child(child, monitoring, agent, deadlines.custody_until).await;
                            (Ok(None), false, exited)
                        } else {
                            let params = json!({
                                "agent_id": agent.id,
                                "generation": agent.generation,
                                "command_id": command.id,
                            });
                            let stop = match RuntimeEffect::prepare(journal, &command.id, None, "agent.stop", params).await {
                                Ok(effect) => effect,
                                Err(error) => {
                                    let _ = reply.send(Err(error));
                                    continue;
                                }
                            };
                            if Instant::now() >= deadlines.queued_until {
                                let _ = reply.send(Err(Error::new(
                                    ErrorCode::NativeNotDispatched,
                                    "stop queue deadline elapsed before native dispatch",
                                )));
                                continue;
                            }
                            let native = stop.dispatch(client).await
                                .map_err(|error| redact_native_error(error, source_credentials))
                                .and_then(validate_applied)
                                .map(Some);
                            match native {
                                Ok(_) => {
                                    let (graceful, exited) = shutdown_and_wait_child(
                                        client, child, monitoring, agent, deadlines,
                                    ).await;
                                    (native, graceful, exited)
                                }
                                Err(ref error) if error.code == ErrorCode::Unknown || client.reader_closed() => {
                                    // The effect is uncertain. Retire owned custody
                                    // without calling the plugin again.
                                    let _ = child.terminate();
                                    let exited =
                                        wait_stop_child(child, monitoring, agent, deadlines.custody_until).await;
                                    (native, false, exited)
                                }
                                Err(error) => {
                                    let _ = reply.send(Err(error));
                                    continue;
                                }
                            }
                        };
                        if !exited {
                            drop(child_slot.take());
                        }
                        let source_exit = settle_owned_source_exit(
                            state, key, Some(&mut *event_task), exited,
                            if force {
                                "force_stop_exit_without_session_terminal"
                            } else {
                                "stop_exit_without_session_terminal"
                            },
                        ).await;
                        if let Some(state) = state.upgrade() {
                            fence_runtime_generation(&state, key);
                        }
                        let source_error = source_exit.err();
                        // A failed teardown step is provisional. The observer may
                        // already have committed exit, and source settlement can
                        // fail after its proof commits (for example, on child cleanup).
                        let proof = wait_for_stop_exit_proof(state, agent, deadlines.source_until)
                            .await;
                        let (native_result, native_stop_error_code) = match native {
                            Ok(native_result) => (native_result, None),
                            Err(error) => (None, Some(error.code)),
                        };
                        let native_session_end_observed = native_result.is_some();
                        let result = match proof {
                            Ok(proof) => Ok(json!({
                                    "state": "applied",
                                    "custody": custody_label(guarantee),
                                    "graceful": graceful,
                                    "native": native_result,
                                    "native_session_end_observed": native_session_end_observed,
                                    "native_stop_error_code": native_stop_error_code,
                                    "native_stop_reason": if native_session_end_observed {
                                        Value::Null
                                    } else {
                                        json!("native_session_end_unobserved")
                                    },
                                    "process_custody_exit_proven": proof.process_custody_exited,
                                    "native_source_drain_proven": proof.native_source_drained,
                            })),
                            Err(error) => {
                                let error = if let Some(source) = source_error {
                                    let message = format!("{}; {}", error.message, source.message);
                                    error.with_message(message)
                                } else {
                                    error
                                };
                                Err(error)
                            }
                        };
                        if result.is_err() {
                            // The actor is exiting and control is fenced even if cleanup
                            // could not prove exit. Loss does not attest custody closure.
                            let reason = if exited {
                                "stop_exit_without_session_terminal"
                            } else {
                                "stop_process_exit_unproven"
                            };
                            mark_lost_state(state, key, reason).await;
                        }
                        let _ = reply.send(result);
                        break;
                    }
                    RuntimeMessage::DaemonForce { restart, reply } => {
                        if restart && child.is_detached_runtime() {
                            let _ = reply.send(Ok(()));
                            event_task.abort();
                            break;
                        }
                        let guarantee = child.guarantee();
                        // Detached roots are signalled only from the Store sweep.
                        let terminated = child.is_detached_runtime() || child.terminate().is_ok();
                        let exited = wait_child(&mut *child, STOP_GRACE, monitoring, agent).await;
                        if restart && terminated && exited {
                            // Preserve the generation projection and its custody reservation.
                            // Boot recovery proves the prior generation's exit before
                            // it decides whether this session can continue.
                            let _ = reply.send(Ok(()));
                            break;
                        }
                        if !terminated || !exited {
                            drop(child_slot.take());
                            let _ = settle_owned_source_exit(
                                state, key, Some(&mut *event_task), false,
                                "daemon_force_exit_without_session_terminal",
                            ).await;
                            if let Some(state) = state.upgrade() {
                                fence_runtime_generation(&state, key);
                            }
                            let _ = reply.send(Err(Error::new(
                                ErrorCode::Unknown,
                                format!(
                                    "daemon force could not confirm owned custody termination ({})",
                                    custody_label(guarantee)
                                ),
                            )));
                            break;
                        }
                        let source_exit = settle_owned_source_exit(
                            state, key, Some(&mut *event_task), true,
                            "daemon_force_exit_without_session_terminal",
                        ).await;
                        if let Err(error) = source_exit {
                            if let Some(state) = state.upgrade() {
                                fence_runtime_generation(&state, key);
                            }
                            let _ = reply.send(Err(error));
                            break;
                        }
                        mark_lost_state(state, key, "daemon_force_exit_without_session_terminal").await;
                        let _ = reply.send(Ok(()));
                        break;
                    }
                }
            }
        }
    }
}

/// Final family settlement: drop pending snapshot reads, clean up the actor,
/// then drain retained steer responses within bounded waits. Every handle is
/// borrowed from the actor frame, so the drop order there never moves; the
/// snapshot set moves in only to be dropped first, exactly as before.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
async fn settle_agent_actor(
    state: &Weak<super::HostState>,
    key: &super::AgentKey,
    plugin_credential: &str,
    pending_steers: &mut FuturesUnordered<PendingSteerFuture>,
    pending_snapshots: FuturesUnordered<PendingSnapshotFuture>,
    client: &PluginClient,
    agent: &super::Agent,
    stderr: &super::StderrView,
    source_credentials: &Arc<[String]>,
    pending_failure: &mut Option<PendingFailure>,
) {
    // These read-only futures are actor-owned. Dropping them cancels every
    // pending snapshot RPC before actor cleanup; they cannot outlive the child.
    drop(pending_snapshots);
    cleanup_actor(state, key, plugin_credential);
    if !pending_steers.is_empty() {
        // Stop/force/source custody above owns teardown. Only then wait for the
        // transport to close and settle the retained correlated responses.
        let _ = timeout_at(Instant::now() + STOP_GRACE, client.wait_closed()).await;
        // A response may already have been routed even if the close signal
        // misses its bounded wait. Drain ready completions either way.
        let drain_until = Instant::now() + RPC_GRACE;
        while !pending_steers.is_empty() {
            let completion = match timeout_at(drain_until, pending_steers.next()).await {
                Ok(Some(completion)) => completion,
                Ok(None) | Err(_) => break,
            };
            complete_plugin_command(
                completion,
                agent,
                stderr,
                source_credentials,
                pending_failure,
                client.reader_closed(),
            );
        }
    }
}

#[cfg(test)]
mod deferred_admission_tests {
    use super::*;

    fn snapshot(
        id: &str,
        wait: SnapshotWait,
    ) -> (RuntimeMessage, oneshot::Receiver<Result<Value>>) {
        let (reply, response) = oneshot::channel();
        (
            RuntimeMessage::Snapshot {
                agent_id: "a1".to_owned(),
                generation: 1,
                command_id: id.to_owned(),
                turn_id: None,
                wait,
                reply,
            },
            response,
        )
    }

    fn command(id: &str) -> (RuntimeMessage, oneshot::Receiver<Result<Value>>) {
        let (reply, response) = oneshot::channel();
        (
            RuntimeMessage::Command {
                command: eliot_core::Command {
                    id: id.to_owned(),
                    principal: "owner".to_owned(),
                    method: "command.submit".to_owned(),
                    verb: "send".to_owned(),
                    target: Some("a1".to_owned()),
                    selector: None,
                    expected_generation: Some(1),
                    generation: Some(1),
                    args: json!({}),
                    state: CommandState::Accepted,
                    turn_id: None,
                    request_id: None,
                    outcome: None,
                    created_at: 0,
                    updated_at: 0,
                    probe: false,
                    config_revision: 0,
                    config: None,
                },
                context: Vec::new(),
                interrupt_deadline: None,
                reply,
            },
            response,
        )
    }

    #[tokio::test]
    async fn full_deferred_queue_reclaims_only_abandoned_snapshot_slots() {
        let mut queue = VecDeque::new();
        let (first, closed_command) = command("first");
        defer_pending_agent_message(&mut queue, first);
        drop(closed_command);

        let (old, expired_response) = snapshot("expired", SnapshotWait::new());
        defer_pending_agent_message(&mut queue, old);
        // Make the admitted read expire deterministically, without sleeping.
        let Some(RuntimeMessage::Snapshot { wait, .. }) = queue.back_mut() else {
            panic!("expected admitted snapshot");
        };
        wait.deadline = Instant::now();
        let expired = wait.clone();

        let (second, _second_response) = command("second");
        defer_pending_agent_message(&mut queue, second);
        let (cancelled, closed_response) = snapshot("cancelled", SnapshotWait::new());
        defer_pending_agent_message(&mut queue, cancelled);
        drop(closed_response);

        let mut live_responses = Vec::new();
        for index in 4..MAX_PENDING_CALLS {
            let (message, response) = snapshot(&format!("live-{index}"), SnapshotWait::new());
            defer_pending_agent_message(&mut queue, message);
            live_responses.push(response);
        }
        assert_eq!(queue.len(), MAX_PENDING_CALLS);

        let (fresh, _fresh_response) = command("fresh");
        defer_pending_agent_message(&mut queue, fresh);
        assert_eq!(queue.len(), MAX_PENDING_CALLS - 1);
        let timeout = expired
            .receive(expired_response, "unexpected snapshot peer close")
            .await
            .unwrap_err();
        assert_eq!(timeout.code, ErrorCode::Busy);

        let (last, _last_response) = snapshot("last", SnapshotWait::new());
        defer_pending_agent_message(&mut queue, last);
        let (excess, excess_response) = command("excess");
        defer_pending_agent_message(&mut queue, excess);
        let error = excess_response.await.unwrap().unwrap_err();
        assert_eq!(error.code, ErrorCode::Busy);

        let order: Vec<&str> = queue
            .iter()
            .map(|message| match message {
                RuntimeMessage::Command { command, .. } => command.id.as_str(),
                RuntimeMessage::Snapshot { command_id, .. } => command_id.as_str(),
                _ => unreachable!(),
            })
            .collect();
        let expected: Vec<String> = ["first".to_owned(), "second".to_owned()]
            .into_iter()
            .chain((4..MAX_PENDING_CALLS).map(|index| format!("live-{index}")))
            .chain(["fresh".to_owned(), "last".to_owned()])
            .collect();
        assert_eq!(
            order,
            expected.iter().map(String::as_str).collect::<Vec<_>>()
        );
        assert_eq!(queue.len(), MAX_PENDING_CALLS);
        assert_eq!(live_responses.len(), MAX_PENDING_CALLS - 4);
    }
}

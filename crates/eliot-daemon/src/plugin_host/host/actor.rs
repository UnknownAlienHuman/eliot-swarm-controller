//! One process owner per execution. Control stays selectable while startup or ordinary work waits on I/O.

use super::super::connection::{MAX_PENDING_CALLS, PLUGIN_TRANSPORT_WHERE};
use super::task_runtime::TaskContext;
use super::{
    AgentActorConfig, MAX_PENDING_SNAPSHOT_READS, PendingCommandFuture, PendingFailure,
    PendingSnapshotFuture, PluginClient, PluginCommandCompletion, PluginSnapshotCompletion,
    RPC_GRACE, RuntimeControl, RuntimeEffect, RuntimeInbox, RuntimeMessage, STOP_GRACE,
    SnapshotWait, agent_command_params, cleanup_actor, cleanup_startup, complete_plugin_command,
    custody_label, fence_command_routing, fence_runtime_generation, initialize_agent,
    is_failed_start_result, mark_lost_state, mark_lost_state_with_exit, record_plugin_error,
    redact_native_error, resolve_commit_roots, resolve_resume_config, resolve_send_config,
    retire_failed_start, settle_drained_source_exit, settle_owned_source_exit,
    shutdown_and_wait_child, snapshot_future, validate_applied, validate_start_result, wait_child,
    wait_for_stop_exit_proof, wait_stop_child,
};
use crate::common::OrJsonError;
use crate::platform::OwnedChild;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_core::{AgentStartParams, AgentState, CommandState, Error, FailureOrigin, Result};
use eliot_plugin::StderrCapture;
use eliot_plugin::protocol::{AgentStartBlocker, ArchivedResumeBinding};
use eliot_plugin::start_classification::{StartFailureFact, is_proven_no_effect};
use eliot_store::AgentLossEvidence;
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde_json::{Value, json};
use std::sync::{Arc, Weak};
#[cfg(windows)]
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

/// On Linux keep the leader unreaped until group drain so that its
/// birth identity still anchors signals. Never await a drain in select!.
async fn spontaneous_root_wait(child: &mut OwnedChild) {
    #[cfg(target_os = "linux")]
    let _ = child.wait_exit_unreaped().await;
    #[cfg(not(target_os = "linux"))]
    let _ = child.wait().await;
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

async fn abort_reader(reader: &mut tokio::task::JoinHandle<()>) -> bool {
    reader.abort();
    timeout_at(Instant::now() + RPC_GRACE, reader).await.is_ok()
}

/// Reader EOF fences routing before the reader task returns, so channel
/// closure is a wakeup, not evidence of how the process died.
async fn settle_observed_root_exit(
    actor: &ReadyAgentActor,
    child: &mut OwnedChild,
    event_task: &mut tokio::task::JoinHandle<()>,
    root_observed: bool,
    mut completed_reader: Option<std::result::Result<(), tokio::task::JoinError>>,
) {
    let ReadyAgentActor {
        state,
        key,
        agent,
        monitoring,
        stderr,
        ..
    } = actor;
    if let Some(state) = state.upgrade() {
        fence_command_routing(&state, key);
    }
    if !root_observed {
        if completed_reader.is_none() {
            completed_reader = timeout_at(Instant::now() + STOP_GRACE, &mut *event_task)
                .await
                .ok();
        }
        if !child.try_observe_root_exit() {
            let _ = child.terminate();
            let exited = wait_child(child, STOP_GRACE, monitoring, agent).await;
            let (reason, drained) = match completed_reader {
                Some(Ok(())) => ("stream_eof_without_session_terminal", true),
                Some(Err(_)) => ("stream_task_failed", true),
                None => ("owned_exit_source_timeout", abort_reader(event_task).await),
            };
            if settle_unplanned_source_exit(state, key, drained, exited, reason)
                .await
                .is_ok()
            {
                mark_lost_state(state, key, reason).await;
            }
            return;
        }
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
    // The root arm has not polled the reader. A closed route or EOF has
    // already consumed that wait, including its single grace period.
    if root_observed {
        completed_reader = timeout_at(Instant::now() + STOP_GRACE, &mut *event_task)
            .await
            .ok();
    }
    let (gap_reason, drained) = match completed_reader {
        Some(Ok(())) => ("root_exit_without_session_terminal", true),
        Some(Err(_)) => ("root_exit_source_failed", true),
        None => ("root_exit_drain_timeout", abort_reader(event_task).await),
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
    mut messages: RuntimeInbox,
    started: oneshot::Sender<Result<Value>>,
    stderr_capture: &mut Option<StderrCapture>,
    pending_failure: &mut Option<PendingFailure>,
) {
    // Drop order is load-bearing: every handle stays owned by this frame and
    // the phase helpers only borrow it. Locals drop in reverse declaration
    // order, so a surviving child drops after the command receiver, event
    // task, monitor and client, exactly as before the split. The child is
    // taken only where the inline code moved or dropped it.
    if !run_agent_startup(
        &actor,
        &client,
        &mut child,
        &mut event_task,
        started,
        stderr_capture,
        pending_failure,
        &mut messages.control,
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
    *pending_failure = run_runtime(
        RuntimeOwner::Agent(Box::new(ready)),
        child,
        client,
        event_task,
        messages,
    )
    .await;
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

/// Unwind a hung startup after Stop/daemon-force: reap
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
    message: RuntimeControl,
) -> bool {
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
        RuntimeControl::Stop { reply, .. } => {
            let _ = reply.send(Err(Error::new(
                ErrorCode::Cancelled,
                "Agent start was cancelled before readiness was established",
            )));
        }
        RuntimeControl::DaemonForce { reply, .. } => {
            let _ = reply.send(if exit_proved {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "daemon force could not confirm startup custody termination",
                ))
            });
        }
        RuntimeControl::TaskStop { .. } | RuntimeControl::LaunchError(_) => {
            unreachable!("Agent startup route")
        }
    }
    false
}

/// Work stays in its bounded mailbox until native readiness. Stop also
/// preempts configuration lookup and the start journal sync.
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
    control: &mut mpsc::Receiver<RuntimeControl>,
) -> bool {
    let handshake = async {
        let initialize_started = Instant::now();
        let source_plan = initialize_agent(actor, client).await.map_err(|error| {
            let unsent = error.code == ErrorCode::NativeNotDispatched;
            (error, unsent)
        })?;
        let initialized_at = Instant::now();
        let resume_config = resolve_resume_config(actor).await.map_err(|e| (e, true))?;
        let commit_roots = resolve_commit_roots(actor).await.map_err(|e| (e, true))?;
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
            Ok(params) => start_with_archive_recovery(actor, client, params).await,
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
        // Only a native start outcome can keep an uncertain session alive.
        Ok(start)
    };
    let start = tokio::select! {
        biased;
        Some(message) = control.recv() => return cancel_agent_startup(
            actor, child, event_task, started, stderr_capture, pending_failure, message,
        ).await,
        result = handshake => match result {
            Ok(start) => start,
            Err((error, unsent)) => {
                cleanup_startup(
                    actor,
                    child.take().expect("actor owns the starting child until cleanup"),
                    event_task,
                    stderr_capture,
                    pending_failure,
                    unsent,
                    startup_loss_origin(&error),
                ).await;
                let _ = started.send(Err(error));
                return false;
            }
        }
    };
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

pub(super) enum RuntimeOwner {
    Agent(Box<ReadyAgentActor>),
    Task(Box<TaskContext>, StderrCapture),
}

/// Start and adoption converge here. The child never leaves this task.
/// Task exit remains queryable until its controller commits Workspace proof.
pub(super) async fn run_runtime(
    owner: RuntimeOwner,
    mut child_slot: Option<OwnedChild>,
    client: PluginClient,
    mut event_task: tokio::task::JoinHandle<()>,
    mut messages: RuntimeInbox,
) -> Option<PendingFailure> {
    let (agent_actor, task, mut capture) = match owner {
        RuntimeOwner::Agent(actor) => (Some(actor), None, None),
        RuntimeOwner::Task(task, capture) => (None, Some(task), Some(capture)),
    };
    let actor = agent_actor.as_deref();
    let task = task.as_deref();
    let mut failure = None;
    let mut pending_commands = FuturesUnordered::new();
    {
        let client = &client;
        let event_task = &mut event_task;
        let mut launch_error = None;
        let mut shutdown_requested = false;
        let mut exit_code = None;
        let mut closed = false;
        let mut observed = false;
        let mut notify = false;
        let mut work = Some(Box::pin(drive_dispatch(
            actor,
            task,
            client,
            messages.work,
            &mut pending_commands,
            &mut failure,
        )));
        loop {
            let child = child_slot.as_mut().expect("child is taken only on exit");
            let mut reader_result = None;
            let mut family_exit = false;
            let message = tokio::select! {
                biased;
                message = messages.control.recv() => message,
                () = async {
                    if let Some(task) = task {
                        task.wait_for_family(child).await;
                    } else {
                        spontaneous_root_wait(child).await;
                    }
                }, if !observed && !closed => {
                    if let Some(actor) = actor {
                        settle_observed_root_exit(actor, child, event_task, true, None).await;
                        break;
                    }
                    observed = true;
                    family_exit = true;
                    notify = true;
                    None
                }
                () = async {
                    if let Some(task) = task && let Some(state) = task.state.upgrade() {
                        let _ = state.task_exits.send((task.scope.clone(),task.identity.clone())).await;
                    }
                }, if notify => {
                    notify = false;
                    continue;
                }
                event_result = &mut *event_task, if actor.is_some() => {
                    reader_result = Some(event_result);
                    None
                }
                () = async { work.as_mut().unwrap().await }, if work.is_some() => None,
            };
            if let Some(task) = task {
                let (shutdown, reply) = match message {
                    Some(RuntimeControl::LaunchError(error)) => {
                        launch_error = Some(*error);
                        continue;
                    }
                    Some(RuntimeControl::TaskStop { shutdown, reply }) => {
                        work.take();
                        (shutdown, Some(reply))
                    }
                    None if family_exit => (None, None),
                    _ => break,
                };
                // EOF alone is not a custody proof. Only an explicit Stop
                // can signal the family, and detached Linux uses its supervisor.
                let mut termination = Ok(());
                if !closed {
                    if let Some(scope) = shutdown.as_deref() {
                        if !client.reader_closed() {
                            shutdown_requested = true;
                            task.shutdown(scope).await;
                        }
                    } else if reply.is_some()
                        && !(cfg!(target_os = "linux") && child.is_detached_runtime())
                    {
                        termination = child.terminate();
                    }
                    let (exited, status) =
                        super::wait_owned_plugin_exit(child, STOP_GRACE, STOP_GRACE, None).await;
                    exit_code = status
                        .and_then(|exit| exit.exit_code)
                        .and_then(|code| i32::try_from(code).ok())
                        .or(exit_code);
                    closed = exited;
                    if closed && let Some(capture) = capture.take() {
                        task.log_exit(capture, launch_error.take(), shutdown_requested, exit_code)
                            .await;
                    }
                }
                if let Some(reply) = reply {
                    let result = if closed || shutdown.is_some() {
                        Ok(exit_code)
                    } else {
                        Err(termination.err().unwrap_or_else(|| {
                            super::diagnose_error(
                                Error::new(
                                    ErrorCode::ProcessCustodyUnproven,
                                    "Task plugin process family exit has not been proved",
                                ),
                                &task.endpoint.stderr,
                                &task.endpoint.source_credentials,
                            )
                        }))
                    };
                    let _ = reply.send(result);
                }
                continue;
            }
            let actor = actor.expect("Agent control route");
            let Some(message) = message else {
                settle_observed_root_exit(actor, child, event_task, false, reader_result).await;
                break;
            };
            let ReadyAgentActor {
                state,
                monitoring,
                key,
                agent,
                journal,
                source_credentials,
                ..
            } = actor;
            match message {
                RuntimeControl::TaskStop { .. } | RuntimeControl::LaunchError(_) => continue,
                RuntimeControl::Stop {
                    command_id,
                    force,
                    deadlines,
                    reply,
                } => {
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
                            && wait_stop_child(child, monitoring, agent, deadlines.custody_until)
                                .await;
                        (Ok(None), false, exited)
                    } else {
                        let params = json!({
                            "agent_id": agent.id,
                            "generation": agent.generation,
                            "command_id": command_id,
                        });
                        let stop = match RuntimeEffect::prepare(
                            journal,
                            &command_id,
                            None,
                            "agent.stop",
                            params,
                        )
                        .await
                        {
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
                        let native = stop
                            .dispatch(client)
                            .await
                            .map_err(|error| redact_native_error(error, source_credentials))
                            .and_then(validate_applied)
                            .map(Some);
                        match native {
                            Ok(_) => {
                                let (graceful, exited) = shutdown_and_wait_child(
                                    client, child, monitoring, agent, deadlines,
                                )
                                .await;
                                (native, graceful, exited)
                            }
                            Err(ref error)
                                if error.code == ErrorCode::Unknown || client.reader_closed() =>
                            {
                                // The effect is uncertain. Retire owned custody
                                // without calling the plugin again.
                                let _ = child.terminate();
                                let exited = wait_stop_child(
                                    child,
                                    monitoring,
                                    agent,
                                    deadlines.custody_until,
                                )
                                .await;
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
                        state,
                        key,
                        Some(&mut *event_task),
                        exited,
                        if force {
                            "force_stop_exit_without_session_terminal"
                        } else {
                            "stop_exit_without_session_terminal"
                        },
                    )
                    .await;
                    if let Some(state) = state.upgrade() {
                        fence_runtime_generation(&state, key);
                    }
                    let source_error = source_exit.err();
                    // A failed teardown step is provisional. The observer may
                    // already have committed exit, and source settlement can
                    // fail after its proof commits (for example, on child cleanup).
                    let proof =
                        wait_for_stop_exit_proof(state, agent, deadlines.source_until).await;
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
                RuntimeControl::DaemonForce { restart, reply } => {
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
                            state,
                            key,
                            Some(&mut *event_task),
                            false,
                            "daemon_force_exit_without_session_terminal",
                        )
                        .await;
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
                        state,
                        key,
                        Some(&mut *event_task),
                        true,
                        "daemon_force_exit_without_session_terminal",
                    )
                    .await;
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
    if let Some(actor) = actor {
        settle_agent_actor(actor, &mut pending_commands, &client, &mut failure).await;
    }
    failure
}

/// Keep chat frame admission FIFO. Task calls have independent frozen
/// command fences; their acknowledgements may arrive in any order.
async fn drive_dispatch(
    actor: Option<&ReadyAgentActor>,
    task: Option<&TaskContext>,
    client: &PluginClient,
    mut messages: mpsc::Receiver<RuntimeMessage>,
    pending_commands: &mut FuturesUnordered<PendingCommandFuture>,
    pending_failure: &mut Option<PendingFailure>,
) {
    let chat = || actor.expect("Agent message requires an Agent binding");
    let mut calls = FuturesUnordered::new();
    let mut pending_snapshots: FuturesUnordered<PendingSnapshotFuture> = FuturesUnordered::new();
    let mut command_pending = false;
    loop {
        let message = tokio::select! {
            biased;
            _ = calls.next(), if !calls.is_empty() => continue,
            completion = pending_snapshots.next(), if !pending_snapshots.is_empty() => {
                if let Some(completion) = completion {
                    if let Err(error) = &completion.result {
                        record_plugin_error(
                            error,
                            &completion.agent_id,
                            completion.generation,
                            &completion.command_id,
                            &chat().source_credentials,
                        );
                    }
                    let _ = completion.reply.send(completion.result);
                }
                continue;
            }
            completion = pending_commands.next(), if !pending_commands.is_empty() => {
                if let Some(completion) = completion {
                    if completion.command.verb != "steer" {
                        command_pending = false;
                    }
                    complete_plugin_command(
                        completion,
                        &chat().agent,
                        &chat().stderr,
                        &chat().source_credentials,
                        pending_failure,
                        client.reader_closed(),
                    );
                }
                continue;
            }
            message = messages.recv(), if !command_pending && calls.len() < MAX_PENDING_CALLS => message,
        };
        match message {
            None => return,
            Some(RuntimeMessage::Task {
                scope,
                op_id,
                method,
                params,
                mut reply,
            }) => {
                let task = task.expect("Task message requires an Attempt binding");
                calls.push(async move {
                    tokio::select! {
                        biased;
                        () = reply.closed() => {}
                        result = task.dispatch(&scope, &op_id, method, params) => {let _ = reply.send(result);}
                    }
                });
            }
            Some(RuntimeMessage::Command {
                command,
                context,
                interrupt_deadline,
                reply,
            }) => {
                let ReadyAgentActor {
                    state,
                    agent,
                    journal,
                    stderr,
                    source_credentials,
                    ..
                } = chat();
                let command = *command;
                if interrupt_deadline.is_some_and(|until| Instant::now() >= until) {
                    let _ = reply.send(Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        "Owner interrupt reached the plugin queue after its deadline",
                    )));
                    continue;
                }
                let effect = async {
                    let config = resolve_send_config(state, &command).await?;
                    let params = agent_command_params(agent, &command, context, config.as_ref())?;
                    RuntimeEffect::prepare(journal, &command.id, None, "agent.command", params)
                        .await
                }
                .await;
                let error = match effect {
                    Err(error) => error,
                    Ok(effect) if command.verb == "steer" => {
                        // Leave a transport slot free when admitting a steer.
                        if pending_commands.len() + pending_snapshots.len() + 1 >= MAX_PENDING_CALLS
                        {
                            Error::new(
                                ErrorCode::NativeNotDispatched,
                                "plugin has reached its bounded in-flight request limit",
                            )
                        } else {
                            let (method, params) = effect.into_request();
                            match client.begin_call(method, params).await {
                                Ok(call) => {
                                    pending_commands.push(Box::pin(async move {
                                        let result = call.finish().await;
                                        PluginCommandCompletion {
                                            command,
                                            reply,
                                            result,
                                        }
                                    }));
                                    continue;
                                }
                                Err(error) => error,
                            }
                        }
                    }
                    Ok(effect) => {
                        command_pending = true;
                        let client = client.clone();
                        pending_commands.push(Box::pin(async move {
                            let result = effect.dispatch(&client).await;
                            PluginCommandCompletion {
                                command,
                                reply,
                                result,
                            }
                        }));
                        continue;
                    }
                };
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
            }
            Some(RuntimeMessage::Snapshot {
                agent_id,
                generation,
                command_id,
                turn_id,
                wait,
                reply,
            }) => {
                let ReadyAgentActor {
                    stderr,
                    source_credentials,
                    ..
                } = chat();
                if wait.expired() || reply.is_closed() {
                    let _ = reply.send(Err(SnapshotWait::busy()));
                } else if pending_snapshots.len() >= MAX_PENDING_SNAPSHOT_READS {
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
        }
    }
}

/// The work future and its snapshot reads are already dropped. Drain
/// retained command replies only after process and source settlement.
async fn settle_agent_actor(
    actor: &ReadyAgentActor,
    pending_commands: &mut FuturesUnordered<PendingCommandFuture>,
    client: &PluginClient,
    pending_failure: &mut Option<PendingFailure>,
) {
    let ReadyAgentActor {
        state,
        key,
        plugin_credential,
        agent,
        stderr,
        source_credentials,
        ..
    } = actor;
    cleanup_actor(state, key, plugin_credential);
    if !pending_commands.is_empty() {
        // Stop/force/source custody above owns teardown. Only then wait for the
        // transport to close and settle the retained correlated responses.
        let _ = timeout_at(Instant::now() + STOP_GRACE, client.wait_closed()).await;
        // A response may already have been routed even if the close signal
        // misses its bounded wait. Drain ready completions either way.
        let drain_until = Instant::now() + RPC_GRACE;
        while !pending_commands.is_empty() {
            let completion = match timeout_at(drain_until, pending_commands.next()).await {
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

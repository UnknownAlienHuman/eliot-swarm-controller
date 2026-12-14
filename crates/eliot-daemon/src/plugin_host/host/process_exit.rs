use super::*;
use crate::rpc_latency::StoreChecks as _;

pub(super) const STOP_GRACE: Duration = Duration::from_secs(5);
/// After the plugin leader exited on its own, how long the rest of its
/// family (native descendants) may take to follow before the generation's
/// Job is terminated. Ordinary children exit with their parent well within
/// this; a detached daemon a native tool started (`git fsmonitor--daemon`)
/// never does, and waiting the full `STOP_GRACE` for it held every graceful
/// stop, and so `agent.delete`, for 5 s.
const FAMILY_GRACE: Duration = Duration::from_secs(1);

pub(super) async fn wait_child(
    child: &mut OwnedChild,
    duration: Duration,
    monitoring: &Monitoring,
    agent: &Agent,
) -> bool {
    wait_child_family_with_exit(child, duration, duration, monitoring, agent)
        .await
        .0
}

/// Wait `leader` for the plugin process, then `family` for its Job to
/// empty; false when either does not happen in time.
async fn wait_child_family(
    child: &mut OwnedChild,
    leader: Duration,
    family: Duration,
    monitoring: &Monitoring,
    agent: &Agent,
) -> bool {
    wait_child_family_with_exit(child, leader, family, monitoring, agent)
        .await
        .0
}

async fn wait_child_family_with_exit(
    child: &mut OwnedChild,
    leader: Duration,
    family: Duration,
    monitoring: &Monitoring,
    agent: &Agent,
) -> (bool, Option<eliot_core::ProcessExit>) {
    wait_owned_plugin_exit(child, leader, family, Some((monitoring, agent))).await
}

async fn sample_plugin_exit(agent_sample: Option<(&Monitoring, &Agent)>) {
    if let Some((monitoring, agent)) = agent_sample {
        let _ = monitoring.sample_generation(agent).await;
    }
}

pub(super) async fn wait_owned_plugin_exit(
    child: &mut OwnedChild,
    leader: Duration,
    family: Duration,
    agent_sample: Option<(&Monitoring, &Agent)>,
) -> (bool, Option<ProcessExit>) {
    #[cfg(target_os = "linux")]
    {
        linux_wait_child_family(child, leader, family, agent_sample).await
    }
    #[cfg(not(target_os = "linux"))]
    {
        legacy_wait_child_family(child, leader, family, agent_sample).await
    }
}

/// Linux family wait: observe the leader exit without reaping while its birth
/// identity still anchors the group signal, drain the owned group, terminate
/// what remains, verify the group is empty except the leader, and only then
/// reap. Returns false unless the leader exited and the group drained; the
/// caller then terminates and retries. Never signals a bare reused PGID:
/// every group signal goes through the birth-checked leader identity, which
/// `wait()` clears only after the group is proven empty.
#[cfg(target_os = "linux")]
async fn linux_wait_child_family(
    child: &mut OwnedChild,
    leader: Duration,
    family: Duration,
    agent_sample: Option<(&Monitoring, &Agent)>,
) -> (bool, Option<eliot_core::ProcessExit>) {
    if !matches!(
        timeout_at(Instant::now() + leader, child.wait_exit_unreaped()).await,
        Ok(Ok(()))
    ) {
        return (false, None);
    }
    sample_plugin_exit(agent_sample).await;
    if !linux_drain_owned_group(child, family).await {
        return (false, None);
    }
    sample_plugin_exit(agent_sample).await;
    // Reap only after the group is proven empty except the leader: the
    // numeric PGID cannot be reused between the final observation and this
    // reap because the exited leader is still unreaped.
    match timeout_at(Instant::now() + family, child.wait()).await {
        Ok(Ok(status)) => (
            true,
            Some(eliot_core::ProcessExit::from_code(
                child.reported_exit_code(status),
            )),
        ),
        _ => (false, None),
    }
}

/// Linux owned-group drain after the leader exit was observed without
/// reaping: bounded drain, terminate leftovers while the unreaped leader
/// anchors the birth-checked group signal, verify the group is empty except
/// the leader, and close the fork race with one more birth-checked signal
/// plus a zero-delay observation. Escaped descendants (setsid) stay
/// degraded/orphan_possible at settlement; only the still-owned ordinary
/// group is cleaned here.
#[cfg(target_os = "linux")]
pub(super) async fn linux_drain_owned_group(child: &mut OwnedChild, family: Duration) -> bool {
    let mut group_empty = matches!(child.wait_group_empty_except_leader(family).await, Ok(true));
    if !group_empty {
        let _ = child.terminate();
        group_empty = matches!(child.wait_group_empty_except_leader(family).await, Ok(true));
    }
    if group_empty {
        // An empty observation grants no signal authority by itself. Reuse
        // the retained leader's birth check, then observe the group again
        // pre-reap.
        let _ = child.terminate();
        group_empty = matches!(
            child.wait_group_empty_except_leader(Duration::ZERO).await,
            Ok(true)
        );
    }
    group_empty
}

#[cfg(not(target_os = "linux"))]
async fn legacy_wait_child_family(
    child: &mut OwnedChild,
    leader: Duration,
    family: Duration,
    agent_sample: Option<(&Monitoring, &Agent)>,
) -> (bool, Option<eliot_core::ProcessExit>) {
    let Ok(Ok(status)) = timeout_at(Instant::now() + leader, child.wait()).await else {
        return (false, None);
    };
    let exit = eliot_core::ProcessExit::from_code(child.reported_exit_code(status));
    sample_plugin_exit(agent_sample).await;
    #[cfg(windows)]
    {
        if matches!(child.wait_family_empty(family).await, Ok(true)) {
            // Consume the OS observer's verified-empty certificate before the
            // owning Job is dropped; exited database rows alone are not proof.
            sample_plugin_exit(agent_sample).await;
            (true, Some(exit))
        } else {
            (false, Some(exit))
        }
    }
    #[cfg(not(windows))]
    {
        let _ = family;
        (true, Some(exit))
    }
}

pub(super) async fn wait_stop_child(
    child: &mut OwnedChild,
    monitoring: &Monitoring,
    agent: &Agent,
    until: Instant,
) -> bool {
    timeout_at(until, wait_child(child, STOP_GRACE, monitoring, agent))
        .await
        .unwrap_or(false)
}

pub(super) async fn terminate_child(
    mut child: OwnedChild,
    monitoring: &Monitoring,
    agent: &Agent,
) -> bool {
    let exited =
        child.terminate().is_ok() && wait_child(&mut child, STOP_GRACE, monitoring, agent).await;
    drop(child);
    exited
}

pub(super) async fn terminate_child_with_exit(
    mut child: OwnedChild,
    monitoring: &Monitoring,
    agent: &Agent,
) -> (bool, Option<eliot_core::ProcessExit>) {
    #[cfg(not(target_os = "linux"))]
    let early_exit = child.try_root_exit_if_finished();
    #[cfg(target_os = "linux")]
    let early_exit = None;
    let terminated = child.terminate().is_ok();
    let (exited, waited_exit) = if terminated {
        wait_child_family_with_exit(&mut child, STOP_GRACE, STOP_GRACE, monitoring, agent).await
    } else {
        (false, None)
    };
    drop(child);
    (exited, early_exit.or(waited_exit))
}

/// Private shutdown, input close, then graceful wait with one
/// terminate-and-wait fallback. Returns (graceful, exited); callers settle
/// sources, fence, and reply.
pub(super) async fn shutdown_and_wait_child(
    client: &PluginClient,
    child: &mut OwnedChild,
    monitoring: &Monitoring,
    agent: &Agent,
    deadlines: StopDeadlines,
) -> (bool, bool) {
    let shutdown = if Instant::now() < deadlines.rpc_until {
        match tokio::time::timeout_at(
            deadlines.rpc_deadline(RPC_DEADLINE),
            client.call("shutdown", json!({})),
        )
        .await
        {
            Ok(result) => result.and_then(validate_shutdown),
            Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                "stop RPC deadline elapsed during shutdown",
            )),
        }
    } else {
        Err(Error::new(
            ErrorCode::Unknown,
            "stop RPC deadline elapsed before shutdown",
        ))
    };
    if shutdown.is_ok() {
        let _ = client
            .close_input((Instant::now() + STOP_GRACE).min(deadlines.custody_until))
            .await;
    }
    // The harness's own exit gets the full grace; what it leaves behind
    // gets `FAMILY_GRACE`, then the Job terminate below ends it.
    let graceful = timeout_at(
        deadlines.custody_until,
        wait_child_family(child, STOP_GRACE, FAMILY_GRACE, monitoring, agent),
    )
    .await
    .unwrap_or(false);
    let mut exited = graceful;
    if !exited {
        let _ = child.terminate();
        exited = wait_stop_child(child, monitoring, agent, deadlines.custody_until).await;
    }
    (graceful, exited)
}

pub(super) fn custody_label(guarantee: crate::platform::CustodyGuarantee) -> &'static str {
    match guarantee {
        #[cfg(windows)]
        crate::platform::CustodyGuarantee::Exact => "exact",
        #[cfg(unix)]
        crate::platform::CustodyGuarantee::Degraded => "degraded",
        #[cfg(not(windows))]
        crate::platform::CustodyGuarantee::Unknown => "unknown",
    }
}

/// Mark an agent generation lost with its truthful cause: a spontaneous
/// plugin root exit records `root_exited`, never `owner_marked_lost`, which
/// is reserved for an explicit Owner/host assertion of loss.
pub(super) async fn mark_lost_state(state: &Weak<HostState>, key: &AgentKey, reason: &'static str) {
    mark_lost_state_with_exit(state, key, reason, AgentLossEvidence::default()).await;
}

/// The one owned plugin crash marker in this stderr snapshot, if any. Only
/// the exact owned process pipe is read, and only a line carrying that
/// spawn's prefix (argv nonce and owned PID) counts, so forwarded native
/// output, other processes and disk files cannot override a failure origin.
pub(super) fn plugin_crash_marker(
    stderr: &str,
    crash_line_prefix: Option<&str>,
) -> Option<eliot_core::api::CrashMarker> {
    let prefix = crash_line_prefix?;
    stderr
        .lines()
        .filter_map(|line| line.strip_prefix(prefix))
        .filter_map(|json| serde_json::from_str::<eliot_core::api::CrashMarker>(json).ok())
        .find(|marker| marker.code == "plugin.panicked" && marker.validate().is_ok())
}

/// Record one verified plugin crash in this daemon's own crash directory so
/// `daemon.status` reports it; plugins never write data-directory files.
pub(super) fn record_plugin_crash(state: &Weak<HostState>, marker: &eliot_core::api::CrashMarker) {
    if let Some(state) = state.upgrade() {
        crate::crash::write_marker(&crate::crash::crash_dir(&state.data_root), marker);
    }
}

/// Mark an agent generation lost with its process exit evidence: the
/// numeric exit code, the Windows NTSTATUS hex for crash statuses, and the
/// bounded redacted stderr tail recorded on the `agent.lost` event. Exit
/// evidence comes from the observed plugin process wait; the tail is the
/// already-redacted capture snapshot.
pub(super) async fn mark_lost_state_with_exit(
    state: &Weak<HostState>,
    key: &AgentKey,
    reason: &'static str,
    evidence: AgentLossEvidence,
) {
    let Some(state) = state.upgrade() else {
        return;
    };
    fence_runtime_generation(&state, key);
    {
        let mut store = state.store.admission().await;
        // A force command owns this generation's settlement: retain the
        // observed cause with its exit status and stderr tail together for
        // the guard to replay. First-writer-wins keeps an independently
        // observed root exit ahead of the planned force-stop label.
        if let Some(deferred) = state.planned_stops.lock_recover().get(key) {
            let mut slot = deferred.lock_recover();
            if slot.is_none() {
                *slot = Some(DeferredLoss { reason, evidence });
            }
            return;
        }
        if let Ok(events) =
            store.mark_lost_with_exit(&key.id, key.generation, now_ms(), reason, &evidence)
        {
            state.bus.publish(&events);
            state.bus.note_lost_commands(&events);
        }
    }
    forget_if_revoked(&state, key).await;
    signal_progress(&state);
}

pub(super) fn signal_progress(state: &HostState) {
    state.progress.send_modify(|value| {
        *value = value.wrapping_add(1);
    });
}

async fn forget_if_revoked(state: &HostState, key: &AgentKey) {
    let token = {
        let store = state.store.admission().await;
        store.get_agent_token(&key.id, key.generation)
    };
    if matches!(token, Ok(None)) {
        forget_revoked_agent_token(
            &state.agent_credentials,
            &state.secrets,
            &(key.id.clone(), key.generation),
        );
    }
}

pub(super) fn cleanup_actor(state: &Weak<HostState>, key: &AgentKey, plugin_credential: &str) {
    let Some(state) = state.upgrade() else {
        return;
    };
    fence_runtime_generation(&state, key);
    let mut secrets = state.secrets.lock_recover();
    if !plugin_credential.is_empty() {
        secrets.remove(plugin_credential);
    }
}

// Stop new command routing without revoking authorization for buffered source facts.
pub(super) fn fence_command_routing(state: &HostState, key: &AgentKey) {
    state
        .running
        .lock_recover()
        .0
        .remove(&key.execution_scope());
}

pub(super) fn fence_runtime_generation(state: &HostState, key: &AgentKey) {
    fence_command_routing(state, key);
    let credential = state
        .agent_credentials
        .lock_recover()
        .remove(&(key.id.clone(), key.generation));
    if let Some(credential) = credential {
        state.secrets.lock_recover().remove(&credential);
    }
}

pub(crate) fn forget_revoked_agent_token(
    credentials: &AgentCredentials,
    secrets: &SecretSet,
    key: &(String, i64),
) {
    let removed = credentials.lock_recover().remove(key);
    let Some(token) = removed else {
        return;
    };
    secrets.lock_recover().remove(&token);
}

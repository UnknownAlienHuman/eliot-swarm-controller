use super::*;

pub(super) const STOP_GRACE: Duration = Duration::from_secs(5);
/// After the plugin leader exited on its own, how long the rest of its
/// family (native descendants) may take to follow before the generation's
/// Job is terminated. Ordinary children exit with their parent well within
/// this; a detached daemon a native tool started (`git fsmonitor--daemon`)
/// never does, and waiting the full `STOP_GRACE` for it held every graceful
/// stop, and so `agent.delete`, for 5 s.
const FAMILY_GRACE: Duration = Duration::from_secs(1);

/// A Stop reply has a deadline, but the actor still owns the terminated Job.
/// Keep the child and its reader until late exit permits producer replay.
pub(super) async fn wait_terminated_child(
    child: &mut OwnedChild,
    monitoring: &Monitoring,
    agent: &Agent,
    until: Option<Instant>,
) -> (bool, Option<ProcessExit>) {
    let wait = wait_child_family_with_exit(child, STOP_GRACE, STOP_GRACE, monitoring, agent);
    let outcome = match until {
        Some(until) => timeout_at(until, wait).await.unwrap_or_default(),
        None => wait.await,
    };
    #[cfg(windows)]
    if !outcome.0
        && let Ok(status) = child.wait().await
        && child.wait_job_empty().await.is_ok()
    {
        let code = child.reported_exit_code(status);
        let _ = monitoring.finish_generation(agent, code).await;
        return (true, Some(ProcessExit::from_code(code)));
    }
    outcome
}

/// Linux keeps the leader unreaped until the process group drains.
/// Windows waits for the leader and then its entire Job.
async fn wait_child_family_with_exit(
    child: &mut OwnedChild,
    leader: Duration,
    family: Duration,
    monitoring: &Monitoring,
    agent: &Agent,
) -> (bool, Option<eliot_core::ProcessExit>) {
    #[cfg(target_os = "linux")]
    {
        if !matches!(
            timeout_at(Instant::now() + leader, child.wait_exit_unreaped()).await,
            Ok(Ok(()))
        ) {
            return (false, None);
        }
        if !linux_drain_owned_group(child, family).await {
            return (false, None);
        }
    }
    #[cfg(target_os = "linux")]
    let leader = family;
    let Ok(Ok(status)) = timeout_at(Instant::now() + leader, child.wait()).await else {
        return (false, None);
    };
    let code = child.reported_exit_code(status);
    let exit = Some(ProcessExit::from_code(code));
    #[cfg(windows)]
    {
        if !matches!(child.wait_family_empty(family).await, Ok(true)) {
            return (false, exit);
        }
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    let _ = family;
    let _ = monitoring.finish_generation(agent, code).await;
    (true, exit)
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

pub(super) async fn wait_stop_child(
    child: &mut OwnedChild,
    monitoring: &Monitoring,
    agent: &Agent,
    until: Instant,
) -> bool {
    wait_terminated_child(child, monitoring, agent, Some(until))
        .await
        .0
}

pub(super) async fn terminate_child(
    mut child: OwnedChild,
    monitoring: &Monitoring,
    agent: &Agent,
) -> bool {
    // Pre-actor setup still holds the global startup gate.
    child.terminate().is_ok()
        && wait_child_family_with_exit(&mut child, STOP_GRACE, STOP_GRACE, monitoring, agent)
            .await
            .0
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
        wait_terminated_child(&mut child, monitoring, agent, None).await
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
            deadlines.rpc_deadline(rpc_deadline()),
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
        wait_child_family_with_exit(child, STOP_GRACE, FAMILY_GRACE, monitoring, agent),
    )
    .await
    .unwrap_or_default()
    .0;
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
        if let Ok(events) = store
            .write(|s, now| s.mark_lost_with_exit(&key.id, key.generation, now, reason, &evidence))
        {
            state.bus.publish(&events);
        }
    }
    forget_if_revoked(&state, key);
    signal_progress(&state);
}

pub(super) fn signal_progress(state: &HostState) {
    state.progress.send_modify(|value| {
        *value = value.wrapping_add(1);
    });
}

fn forget_if_revoked(state: &HostState, key: &AgentKey) {
    let token = state
        .store
        .read(|s| s.get_agent_token(&key.id, key.generation));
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

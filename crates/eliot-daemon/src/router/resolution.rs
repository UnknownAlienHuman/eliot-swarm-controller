//! Owner resolution of unknown commands and turns.
//!
//! Both RPCs validate once through a shared request gate, then resolve
//! through the one Store writer. A replayed turn-resolution write id returns
//! its stored response before any plugin readback. Otherwise turn resolution
//! on a live generation first reads the exact native turn back through the
//! owned plugin; only a readback proving the turn inactive becomes a
//! resolution proof. Native I/O runs outside the Store lock; the resolving
//! transaction re-checks the stored terminality and the proof binding.
use super::{Principal, Router, contains_known_secret_including_keys, require_owner};
use super::{RpcParams, RpcReply};
use crate::common::now_ms;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_core::{
    Agent, Error, Result,
    api::{
        CommandResolveRequest, FailedCustodyResolveRequest, SettleStoppedRequest,
        TurnResolveRequest,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::{HistoricalTurn, HistoricalTurnCursor, TurnInactiveProof};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

/// Worker-local invalidation only. Neither an inconclusive read nor a watch
/// notification changes the Store's unknown turn or its reason.
#[derive(Default)]
pub(crate) struct HistoryScan {
    waiting: Arc<Mutex<HashMap<HistoricalTurnCursor, HistoryWait>>>,
    #[cfg(any(windows, target_os = "linux"))]
    roots: HashMap<std::path::PathBuf, Option<crate::fs_invalidation::WorkspaceInvalidation>>,
}

struct HistoryWait {
    revision: Option<[i64; 4]>,
    #[cfg(any(windows, target_os = "linux"))]
    source: Option<(String, Vec<std::path::PathBuf>)>,
}

impl HistoryScan {
    // Subscribe before native I/O. Only a completed probe can suppress a
    // future one, and only if no notification removed its entry meanwhile.
    fn observe(
        &mut self,
        key: &HistoricalTurnCursor,
        revision: [i64; 4],
        turn: Option<&HistoricalTurn>,
    ) {
        #[cfg(any(windows, target_os = "linux"))]
        let source = turn.map(|turn| {
            let roots = super::PluginHost::history_roots(turn);
            for root in &roots {
                self.watch(root);
            }
            (turn.native_ref.clone(), roots)
        });
        self.waiting.lock_recover().insert(
            key.clone(),
            HistoryWait {
                revision: turn.is_none().then_some(revision),
                #[cfg(any(windows, target_os = "linux"))]
                source,
            },
        );
    }

    #[cfg(any(windows, target_os = "linux"))]
    fn watch(&mut self, root: &std::path::Path) -> bool {
        use crate::fs_invalidation::{WatchChange, WorkspaceInvalidation};
        use notify::{EventKind, event::ModifyKind};
        if self.roots.contains_key(root) {
            return false;
        }
        let waiting = self.waiting.clone();
        let path = root.to_owned();
        let watch = tokio::task::block_in_place(|| {
            if !root.is_dir() {
                return None;
            }
            WorkspaceInvalidation::watch_paths(
                vec![(root.to_owned(), notify::RecursiveMode::Recursive)],
                || {},
                move |file, kind| {
                    // A restored subtree need not report individual files.
                    if file == path
                        || matches!(kind, EventKind::Modify(ModifyKind::Name(_))) && file.is_dir()
                    {
                        return WatchChange::Rebind;
                    }
                    let name = file.to_string_lossy();
                    waiting.lock_recover().retain(|_, wait| {
                        !wait.source.as_ref().is_some_and(|(id, roots)| {
                            roots.contains(&path) && name.contains(id.as_str())
                        })
                    });
                    WatchChange::Ignore
                },
            )
            .ok()
        });
        let connected = watch.is_some();
        self.roots.insert(root.to_owned(), watch);
        connected
    }

    #[cfg(any(windows, target_os = "linux"))]
    fn refresh(&mut self) {
        let roots: HashSet<_> = self
            .waiting
            .lock_recover()
            .values()
            .filter_map(|wait| wait.source.as_ref())
            .flat_map(|(_, roots)| roots.iter().cloned())
            .collect();
        self.roots.retain(|root, _| roots.contains(root));
        for root in roots {
            // A lost watch or restoration of a missing directory leaves a
            // gap. Rebind before reading so changes during I/O stay pending.
            let lost = match self.roots.get(&root) {
                Some(Some(watch)) if watch.revision().is_some() => continue,
                Some(Some(_)) => true,
                _ => false,
            };
            self.roots.remove(&root);
            if self.watch(&root) || lost {
                self.waiting.lock_recover().retain(|_, wait| {
                    !wait
                        .source
                        .as_ref()
                        .is_some_and(|(_, roots)| roots.contains(&root))
                });
            }
        }
    }
}

/// Interpret one `agent.snapshot` response as proof that the exact requested
/// turn is inactive: the snapshot must bind this Agent generation, name the
/// turn as its last turn with `terminal: true` and a terminal status, and not
/// report it as still active. Anything else — including a contradictory
/// readback, a failed readback, or an unknown snapshot — proves nothing.
fn turn_inactive_proof(
    snapshot: &Value,
    agent_id: &str,
    generation: i64,
    turn_id: &str,
) -> Option<TurnInactiveProof> {
    if snapshot.get("agent_id").and_then(Value::as_str) != Some(agent_id) {
        return None;
    }
    if snapshot.get("generation").and_then(Value::as_i64) != Some(generation) {
        return None;
    }
    let last_turn = snapshot.get("last_turn")?;
    if last_turn.get("turn_id").and_then(Value::as_str) != Some(turn_id) {
        return None;
    }
    // Explicit terminality only: the flag and the status must agree that
    // the turn is terminal. A contradictory readback — terminal:false with a
    // terminal status, or terminal:true with a running status — proves
    // nothing, and neither does a terminal status without the explicit flag.
    let status_terminal = matches!(
        last_turn.get("status").and_then(Value::as_str),
        Some("completed" | "failed" | "interrupted")
    );
    let flag_terminal = last_turn.get("terminal").and_then(Value::as_bool) == Some(true);
    if !(status_terminal && flag_terminal) {
        return None;
    }
    if snapshot.get("active_turn").and_then(Value::as_str) == Some(turn_id) {
        return None;
    }
    Some(TurnInactiveProof {
        turn_id: turn_id.to_owned(),
    })
}

impl Router {
    fn decode_resolution<T: DeserializeOwned + schemars::JsonSchema>(
        &self,
        params: RpcParams<'_, T>,
        principal: &Principal,
        noun: &str,
        validate: fn(&T) -> Result<()>,
    ) -> Result<T> {
        require_owner(principal)?;
        if contains_known_secret_including_keys(params.as_value(), &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                format!("{noun} contains a known credential"),
            ));
        }
        let request = params.decode()?;
        validate(&request)?;
        Ok(request)
    }

    pub(crate) async fn reconcile_historical_turn_evidence(&self) -> Result<()> {
        // Owner maintenance explicitly asks for a fresh read.
        self.scan_historical_turns(None).await
    }

    pub(crate) async fn scan_historical_turns(
        &self,
        mut scan: Option<&mut HistoryScan>,
    ) -> Result<()> {
        use std::sync::atomic::Ordering;
        let mut after = None;
        let mut live = HashSet::new();
        #[cfg(any(windows, target_os = "linux"))]
        if let Some(scan) = scan.as_mut() {
            scan.refresh();
        }
        let mut readers = tokio::task::JoinSet::new();
        let mut failure = None;
        while self.inner.mode.load(Ordering::SeqCst) == super::MODE_OPEN {
            let keys = self
                .inner
                .store
                .read(|snapshot| snapshot.historical_unknown_turn_keys(after.as_ref()));
            let keys = match keys {
                Ok(keys) => keys,
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            };
            let Some(last) = keys.last() else { break };
            after = Some(last.0.clone());
            for (key, revision) in keys {
                if let Some(scan) = scan.as_ref() {
                    live.insert(key.clone());
                    if scan
                        .waiting
                        .lock_recover()
                        .get(&key)
                        .is_some_and(|wait| wait.revision == Some(revision))
                    {
                        continue;
                    }
                }
                let turn = match self
                    .inner
                    .store
                    .read(|snapshot| snapshot.historical_unknown_turn_at(&key))
                {
                    Ok(turn) => turn,
                    Err(error) => {
                        failure.get_or_insert(error);
                        continue;
                    }
                };
                if let Some(scan) = scan.as_mut() {
                    scan.observe(&key, revision, turn.as_ref());
                }
                let Some(turn) = turn else { continue };
                let router = self.clone();
                readers.spawn(async move {
                    router.reconcile_historical_turn(&turn).await?;
                    Ok::<_, Error>((key, revision))
                });
                // Binding lookup is synchronous. Let sibling maintenance
                // workers and shutdown run during a large startup pass.
                tokio::task::yield_now().await;
            }
        }
        if let Some(scan) = scan.as_ref()
            && failure.is_none()
            && self.inner.mode.load(Ordering::SeqCst) == super::MODE_OPEN
        {
            scan.waiting
                .lock_recover()
                .retain(|key, _| live.contains(key));
        }
        while let Some(result) = readers.join_next().await {
            match result.unwrap_or_else(|error| {
                Err(crate::maintenance::maintenance_join_error(
                    "turn history",
                    &error,
                ))
            }) {
                Ok((key, revision)) => {
                    if let Some(scan) = scan.as_ref()
                        && self.inner.mode.load(Ordering::SeqCst) == super::MODE_OPEN
                        && let Some(wait) = scan.waiting.lock_recover().get_mut(&key)
                    {
                        wait.revision = Some(revision);
                    }
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    pub(super) async fn reconcile_historical_turn(&self, turn: &HistoricalTurn) -> Result<()> {
        use eliot_core::api::harness::TurnHistoryReadback;
        use std::sync::atomic::Ordering;
        if self.inner.mode.load(Ordering::SeqCst) != super::MODE_OPEN {
            return Ok(());
        }
        let reader =
            eliot_core::api::HarnessCapabilities::of(&turn.agent.harness).turn_history_readback;
        let status = if let Some((_, status)) = turn.retained_terminal {
            Some(status)
        } else if reader == Some(TurnHistoryReadback::HistoryFile) {
            let result = self.inner.plugin_host.historical_turn_evidence(turn).await;
            self.historical_readback(turn, "native.turn_evidence", result)
                .flatten()
        } else if reader == Some(TurnHistoryReadback::OwnedSnapshot)
            && turn.agent.generation == turn.generation
            && turn.agent.native_scope.as_deref() == Some(turn.native_scope.as_str())
            && turn.agent.native_ref.as_deref() == Some(turn.native_ref.as_str())
            && let Some(command) = turn.command_id.as_deref()
        {
            // The owned reader binds the exact inbox input through the
            // adapter's shared turn readback. A retired reader proves nothing.
            let result = self
                .inner
                .plugin_host
                .snapshot_turn(&turn.agent, command, &turn.turn_id)
                .await;
            self.historical_readback(turn, "agent.snapshot", result)
                .filter(|snapshot| {
                    snapshot["command_id"].as_str() == Some(command)
                        && snapshot["last_turn"]["command_id"].as_str() == Some(command)
                        && snapshot["native_ref"].as_str() == Some(turn.native_ref.as_str())
                        && turn_inactive_proof(
                            snapshot,
                            &turn.agent.id,
                            turn.generation,
                            &turn.turn_id,
                        )
                        .is_some()
                })
                .and_then(|snapshot| {
                    eliot_core::api::TurnResolveStatus::parse(
                        snapshot["last_turn"]["status"].as_str()?,
                    )
                    .ok()
                })
        } else {
            None
        };
        if let Some(status) = status {
            let mut store = self.inner.store.admission().await;
            if self.inner.mode.load(Ordering::SeqCst) != super::MODE_OPEN {
                return Ok(());
            }
            let events = store.settle_historical_turn(turn, status, now_ms())?;
            self.publish_locked(&events);
            if !events.is_empty() {
                self.signal_progress();
            }
        }
        Ok(())
    }

    fn historical_readback<T>(
        &self,
        turn: &HistoricalTurn,
        method: &str,
        read: Result<T>,
    ) -> Option<T> {
        match read {
            Ok(result) => Some(result),
            Err(error) => {
                let policy = self.secret_policy_snapshot();
                let detail = eliot_plugin::turn_readback::history_failure_for_log(&error);
                crate::logging::record(
                    &policy,
                    "daemon.turn_history_readback_failed",
                    &[
                        ("agent", &turn.agent.id),
                        ("generation", &turn.generation.to_string()),
                        ("turn_id", &turn.turn_id),
                        ("method", method),
                        (
                            "error_code",
                            &policy.redact_bounded(error.code.as_str(), 64),
                        ),
                    ],
                    detail.as_ref(),
                );
                None
            }
        }
    }

    pub(super) async fn failed_custody_resolve(
        &self,
        params: RpcParams<'_, eliot_core::api::FailedCustodyResolveRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::FailedCustodyResolveResponse>> {
        let request = self.decode_resolution(
            params,
            principal,
            "failed custody resolution",
            FailedCustodyResolveRequest::validate,
        )?;
        let change = self
            .inner
            .plugin_host
            .resolve_failed_custody(&request)
            .await?;
        self.publish_locked(&change.events);
        self.signal_progress();
        self.signal_launch_wake();
        RpcReply::encode_internal(change.value, "custody resolution could not be encoded")
    }

    pub(super) async fn command_settle_stopped(
        &self,
        params: RpcParams<'_, eliot_core::api::SettleStoppedRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::SettleStoppedResponse>> {
        let request = self.decode_resolution(
            params,
            principal,
            "stop settlement",
            SettleStoppedRequest::validate,
        )?;
        let (change, restart_ids) = {
            let mut store = self.inner.store.admission().await;
            super::check_binding(&store)?;
            let change = store.settle_stopped(&request, now_ms())?;
            self.publish_locked(&change.events);
            let mut restart_ids = std::collections::BTreeSet::new();
            if !change.events.is_empty() {
                for stop in &change.value.stops {
                    if let Some(command) = store.get_command(&stop.command_id)?
                        && let Some(restart_id) =
                            command.args[eliot_core::UPDATE_STOP_PREPARATION_ARG].as_str()
                    {
                        restart_ids.insert(restart_id.to_owned());
                    }
                }
            }
            (change, restart_ids)
        };
        for restart_id in restart_ids {
            self.spawn_update_stop_recovery(Some(restart_id));
        }
        if change.value.applied {
            self.signal_progress();
        }
        RpcReply::encode_internal(change.value, "stop settlement could not be encoded")
    }

    pub(super) async fn command_resolve(
        &self,
        params: RpcParams<'_, eliot_core::api::CommandResolveRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::CommandResolveResponse>> {
        let request = self.decode_resolution(
            params,
            principal,
            "command resolution",
            CommandResolveRequest::validate,
        )?;
        let command = {
            let store = self.inner.store.readers().snapshot()?;
            if let Some(value) = store.stored_command_resolution("owner", &request)? {
                return RpcReply::encode_internal(value, "command resolution could not be encoded");
            }
            store.get_command(&request.command_id)?
        };
        if let Some(command) = command.as_ref().filter(|command| {
            command.state == eliot_core::CommandState::Unknown
                && ((request.resolution == eliot_core::api::CommandResolution::Failed
                    && command.verb == "launch"
                    && command.generation == Some(0)
                    && command
                        .outcome
                        .as_ref()
                        .is_some_and(|outcome| outcome["stage"] == "workspace"))
                    || (request.resolution == eliot_core::api::CommandResolution::Applied
                        && command.verb == "worktree.remove"
                        && command.outcome.as_ref().is_some_and(|outcome| {
                            eliot_store::Store::is_legacy_missing_branch_removal(
                                outcome,
                                &command.id,
                            )
                        })))
        }) {
            let target = command
                .target
                .as_deref()
                .ok_or_else(|| Error::new(ErrorCode::BadState, "workspace command has no Agent"))?;
            let preparation = self
                .inner
                .store
                .read(|snapshot| snapshot.get_workspace(target))?
                .ok_or_else(|| {
                    Error::new(ErrorCode::BadState, "command has no workspace to read back")
                })?;
            let value = self
                .inner
                .workspaces
                .resolve_workspace_resolution(&request, &preparation)
                .await?;
            self.signal_progress();
            return RpcReply::encode_internal(value, "command resolution could not be encoded");
        }
        let live_agent = if request.resolution == eliot_core::api::CommandResolution::Applied {
            let store = self.inner.store.readers().snapshot()?;
            match command {
                Some(command)
                    if command.verb == "configure"
                        && command.state == eliot_core::CommandState::Unknown =>
                {
                    match command.target.as_deref() {
                        Some(target) => store.get_agent(target)?.filter(|agent| {
                            eliot_core::api::HarnessCapabilities::of(&agent.harness)
                                .configure_resolution_readback
                                && Some(agent.generation) == command.generation
                                && agent.state == eliot_core::AgentState::Idle
                                && eliot_core::api::configure_uses_native_session(
                                    &agent.harness,
                                    &command.args,
                                )
                        }),
                        None => None,
                    }
                }
                _ => None,
            }
        } else {
            None
        };
        let readback = match live_agent {
            Some(agent) => self.configure_readback(&agent, &request.command_id).await,
            None => None,
        };
        let change = {
            let mut store = self.inner.store.admission().await;
            super::check_binding(&store)?;
            let change = store.resolve_command_with_readback(
                "owner",
                &request,
                readback.as_ref(),
                now_ms(),
            )?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        RpcReply::encode_internal(change.value, "command resolution could not be encoded")
    }

    pub(super) async fn configure_readback(
        &self,
        agent: &eliot_core::Agent,
        operation_id: &str,
    ) -> Option<eliot_store::ConfigureReadback> {
        let snapshot = self
            .inner
            .plugin_host
            .probe_snapshot_for_command(agent, operation_id)
            .await
            .ok()?;
        if snapshot["agent_id"].as_str() != Some(agent.id.as_str())
            || snapshot["command_id"].as_str() != Some(operation_id)
            || snapshot["generation"].as_i64() != Some(agent.generation)
            || snapshot["state"].as_str() != Some("idle")
            || !snapshot.get("active_turn").is_some_and(Value::is_null)
            || snapshot["native_scope"].as_str() != agent.native_scope.as_deref()
            || snapshot["native_ref"].as_str() != agent.native_ref.as_deref()
        {
            return None;
        }
        Some(eliot_store::ConfigureReadback {
            agent: agent.id.clone(),
            operation_id: operation_id.to_owned(),
            generation: agent.generation,
            native_scope: snapshot["native_scope"].as_str()?.to_owned(),
            native_ref: snapshot["native_ref"].as_str()?.to_owned(),
            model: snapshot["native_model"].as_str()?.to_owned(),
        })
    }

    pub(super) async fn turn_resolve(
        &self,
        params: RpcParams<'_, eliot_core::api::TurnResolveRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::TurnResolveResponse>> {
        let request = self.decode_resolution(
            params,
            principal,
            "turn resolution",
            TurnResolveRequest::validate,
        )?;
        // Replay first: a write id already bound to this exact assertion
        // returns its stored response without any plugin readback. A
        // conflicting binding fails here exactly as the resolving
        // transaction would report it.
        let replay = {
            let store = self.inner.store.readers().snapshot()?;
            store.stored_turn_resolution("owner", &request)?
        };
        if let Some(value) = replay {
            self.signal_progress();
            return RpcReply::encode_internal(value, "turn resolution could not be encoded");
        }
        // Read the stored generation and the readback binding first; the
        // resolving transaction below re-checks terminality and the proof.
        let (agent, readback) = {
            let store = self.inner.store.readers().snapshot()?;
            let agent = store.get_agent(&request.agent)?;
            let readback = match &agent {
                Some(agent)
                    if !agent.state.is_terminal() && agent.generation == request.generation =>
                {
                    let bound = store.turn_readback_command(
                        &request.agent,
                        request.generation,
                        &request.turn_id,
                    )?;
                    if let Some(command_id) = bound {
                        Some((command_id, false))
                    } else if store
                        .get_turn(&request.agent, request.generation, &request.turn_id)?
                        .is_some_and(|turn| turn.native_trigger.is_some())
                    {
                        self.inner
                            .plugin_host
                            .session_start_command(agent)
                            .map(|id| (id, true))
                    } else {
                        None
                    }
                }
                _ => None,
            };
            (agent, readback)
        };
        let proof = match (agent, readback) {
            (Some(agent), Some((command_id, self_started))) => {
                self.snapshot_turn_proof(&agent, &command_id, &request.turn_id, self_started)
                    .await
            }
            _ => None,
        };
        let change = {
            let mut store = self.inner.store.admission().await;
            super::check_binding(&store)?;
            let change = store.resolve_turn("owner", &request, proof.as_ref(), now_ms())?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        RpcReply::encode_internal(change.value, "turn resolution could not be encoded")
    }

    /// Prove one turn inactive through the owned plugin. Any readback
    /// failure — no runtime, timeout, unknown snapshot — yields no proof,
    /// and the Store then refuses the live generation with `bad_state`.
    async fn snapshot_turn_proof(
        &self,
        agent: &Agent,
        command_id: &str,
        turn_id: &str,
        self_started: bool,
    ) -> Option<TurnInactiveProof> {
        let snapshot = self
            .inner
            .plugin_host
            .snapshot_turn(agent, command_id, turn_id)
            .await
            .ok()?;
        if snapshot["command_id"].as_str() != Some(command_id)
            || (self_started && !snapshot["last_turn"]["command_id"].is_null())
        {
            return None;
        }
        turn_inactive_proof(&snapshot, &agent.id, agent.generation, turn_id)
    }
}

//! Agent-owned programmatic wake conditions (#833 item 3).

use super::{
    Principal, Router, WaitScope, coordination::decode_coordination_request, principal_name,
};
use super::{RpcParams, RpcReply};
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::{
    Command, CommandState, Error, ProcessState, Result,
    api::{AgentWakeCondition, AgentWakeRequest, SwarmWaitRequest, WaitTurnRef},
};
use eliot_store::{
    AgentWakeRecord, AgentWakeTurnReadiness, BackgroundWakeRecord, agent_wake_delivery_args,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    fs,
    path::{Component, Path},
};
use tokio::{
    sync::watch,
    task::{AbortHandle, JoinSet},
    time::{Duration, Instant, sleep_until},
};

const WAKE_ERROR_RETRY_MS: i64 = 250;
const WAKE_PRUNE_INTERVAL_MS: i64 = 60_000;
const WAKE_PRUNE_LIMIT: usize = 128;

impl Router {
    pub(super) async fn agent_wake(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentWakeRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentWakeResponse>> {
        let request: AgentWakeRequest = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "agent.wake",
                AgentWakeRequest::validate,
            )
        })?;
        let Principal::Agent { id, generation } = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "agent.wake is Agent-only",
            ));
        };
        let name = principal_name(principal);
        let response = {
            let mut store = self.inner.store.lock().await;
            store.agent_wake_arm(&name, &request, now_ms())?
        };
        // Arming a self-wake cancelled any waiting automatic wake; close its handle.
        self.inner
            .monitoring
            .release_background_wake_pin(id, *generation);
        if !matches!(request.condition, AgentWakeCondition::Seconds { .. }) {
            self.inner.monitoring.note_armed_wake(request.id);
        }
        self.signal_progress();
        RpcReply::encode_internal(response, "Agent wake acknowledgement could not be encoded")
    }

    async fn process_agent_wake(&self, wake: &AgentWakeRecord) -> Result<()> {
        let now = now_ms();
        let equal_seconds_deadline = seconds_condition_is_deadline(wake);
        if wake.state == "waiting" && now >= wake.expires_at && !equal_seconds_deadline {
            let _ =
                self.inner
                    .store
                    .lock()
                    .await
                    .agent_wake_expire(&wake.id, wake.generation, now)?;
            self.signal_progress();
            return Ok(());
        }
        if wake.state == "waiting" {
            let fact = self.agent_wake_condition_fact(wake, now).await?;
            // A queued file probe can cross expiry. Its start time is not
            // evidence that the exact file was present before the deadline.
            let now = if matches!(wake.condition, AgentWakeCondition::FileAppears { .. }) {
                now_ms()
            } else {
                now
            };
            match fact {
                WakeFact::Pending => {
                    if now >= wake.expires_at {
                        let _ = self.inner.store.lock().await.agent_wake_expire(
                            &wake.id,
                            wake.generation,
                            now,
                        )?;
                        self.signal_progress();
                    }
                    return Ok(());
                }
                WakeFact::Unknown => {
                    let _ = self.inner.store.lock().await.agent_wake_mark_unknown(
                        &wake.id,
                        wake.generation,
                        None,
                        now,
                    )?;
                    self.signal_progress();
                    return Ok(());
                }
                WakeFact::Stale => {
                    let _ = self.inner.store.lock().await.agent_wake_mark_stale(
                        &wake.id,
                        wake.generation,
                        now,
                    )?;
                    self.signal_progress();
                    return Ok(());
                }
                WakeFact::Satisfied(fact) => {
                    let changed = self.inner.store.lock().await.agent_wake_satisfy(
                        &wake.id,
                        wake.generation,
                        &fact,
                        now,
                        equal_seconds_deadline,
                    )?;
                    self.signal_progress();
                    if changed {
                        let mut satisfied = wake.clone();
                        satisfied.state = "satisfied".to_owned();
                        satisfied.fact = Some(fact);
                        return self.process_agent_wake_delivery(&satisfied, now).await;
                    }
                    return Ok(());
                }
            }
        }
        self.process_agent_wake_delivery(wake, now).await
    }

    async fn agent_wake_condition_fact(
        &self,
        wake: &AgentWakeRecord,
        now: i64,
    ) -> Result<WakeFact> {
        let readiness = self.inner.store.lock().await.agent_wake_turn_readiness(
            &wake.agent,
            wake.generation,
            &wake.turn_id,
        )?;
        if readiness == AgentWakeTurnReadiness::Stale {
            return Ok(WakeFact::Stale);
        }
        match &wake.condition {
            AgentWakeCondition::FileAppears { path } => {
                let workspace = {
                    let store = self.inner.store.lock().await;
                    let Some(agent) = store.get_agent(&wake.agent)? else {
                        return Ok(WakeFact::Stale);
                    };
                    if agent.generation != wake.generation || agent.is_terminal() {
                        return Ok(WakeFact::Stale);
                    }
                    let Some(workspace) = store.get_workspace(&wake.agent)? else {
                        return Ok(WakeFact::Stale);
                    };
                    if workspace.target_generation != wake.generation
                        || workspace.phase != eliot_core::WorkspacePhase::Ready
                        || agent.workspace.as_deref() != Some(workspace.worktree_path.as_str())
                        || agent.workspace_phase != Some(eliot_core::WorkspacePhase::Ready)
                    {
                        return Ok(WakeFact::Stale);
                    }
                    workspace
                };
                let relative = path.clone();
                let exists = tokio::task::spawn_blocking(move || {
                    file_exists_in_workspace(&workspace.worktree_path, &relative)
                })
                .await
                .map_err(|_| Error::new(ErrorCode::Internal, "wake file check failed"))?;
                #[cfg(test)]
                if let (Some(test), Ok(present)) = (&self.wake_test, &exists) {
                    test.send(WakeTestEvent::Read(*present, Instant::now()))
                        .unwrap();
                }
                match exists {
                    Ok(true) => Ok(WakeFact::Satisfied(format!("file appeared: {path}"))),
                    Ok(false) => Ok(WakeFact::Pending),
                    Err(error) if error.code == ErrorCode::StaleGeneration => Ok(WakeFact::Stale),
                    Err(error) => Err(error),
                }
            }
            AgentWakeCondition::ProcessExit { identity } => {
                let record = self.inner.store.lock().await.agent_wake_process(
                    &wake.agent,
                    wake.generation,
                    identity,
                )?;
                let Some(record) = record else {
                    return Ok(WakeFact::Pending);
                };
                if record.state != ProcessState::Exited {
                    return Ok(WakeFact::Pending);
                }
                Ok(WakeFact::Satisfied(format!(
                    "process {} (pid {}, start {}) exited with code {:?}",
                    identity.host_boot_id, identity.pid, identity.start_time, record.exit_code
                )))
            }
            AgentWakeCondition::ArgvExit0 { .. } => Err(Error::new(
                ErrorCode::Unsupported,
                "legacy Run wake evaluation is retired",
            )),
            AgentWakeCondition::ChildCompletion { turn } => {
                self.child_completion_fact(wake, turn).await
            }
            AgentWakeCondition::Seconds { seconds } => {
                let elapsed_ms = i64::try_from(*seconds)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(1_000);
                if wake.created_at.saturating_add(elapsed_ms) <= now {
                    Ok(WakeFact::Satisfied(format!("{seconds} seconds elapsed")))
                } else {
                    Ok(WakeFact::Pending)
                }
            }
        }
    }

    async fn child_completion_fact(
        &self,
        wake: &AgentWakeRecord,
        child_turn: &WaitTurnRef,
    ) -> Result<WakeFact> {
        let marks = self.wait_unknown_marks().await;
        let request = SwarmWaitRequest::new(Vec::new(), vec![child_turn.clone()], "all", 0);
        let snapshot = {
            let store = self.inner.store.lock().await;
            let Some(parent) = store.get_agent(&wake.agent)? else {
                return Ok(WakeFact::Stale);
            };
            if parent.generation != wake.generation || parent.is_terminal() {
                return Ok(WakeFact::Stale);
            }
            let Some(child) = store.get_agent(&child_turn.agent)? else {
                return Ok(WakeFact::Stale);
            };
            if child.parent.as_deref() != Some(wake.agent.as_str())
                || child.generation != child_turn.generation
            {
                return Ok(WakeFact::Stale);
            }
            Self::wait_snapshot_locked(
                &store,
                &request,
                &Principal::Agent {
                    id: wake.agent.clone(),
                    generation: wake.generation,
                },
                None,
                WaitScope::default(),
                &marks,
            )?
        };
        let Some(result) = snapshot.results.first() else {
            return Ok(WakeFact::Unknown);
        };
        match result.status.as_str() {
            "still_running" => Ok(WakeFact::Pending),
            "unknown" => Ok(WakeFact::Pending),
            "not_found" | "not_visible" => Ok(WakeFact::Stale),
            status => Ok(WakeFact::Satisfied(format!(
                "child {}#{} turn {} finished with status {status}",
                child_turn.agent, child_turn.generation, child_turn.turn_id
            ))),
        }
    }

    async fn process_agent_wake_delivery(&self, wake: &AgentWakeRecord, now: i64) -> Result<()> {
        let command_id = wake.delivery_command_id.as_str();
        let existing = self.inner.store.lock().await.get_command(command_id)?;
        if let Some(command) = existing {
            if !matches_wake_delivery(&command, wake) {
                let _ = self.inner.store.lock().await.agent_wake_mark_unknown(
                    &wake.id,
                    wake.generation,
                    Some(command_id),
                    now,
                )?;
                return Ok(());
            }
            self.record_wake_delivery_state(wake, command_id, command.state, now)
                .await?;
            return Ok(());
        }
        if wake.state == "delivery_pending" {
            let _ = self.inner.store.lock().await.agent_wake_mark_unknown(
                &wake.id,
                wake.generation,
                Some(command_id),
                now,
            )?;
            return Ok(());
        }
        // Read back any admitted command first. Only an initial seconds
        // delivery due exactly at expiry may still be submitted at that edge.
        if now >= wake.expires_at
            && (wake.delivery_attempts != 0
                || now < wake.delivery_next_at
                || !seconds_condition_is_deadline(wake))
        {
            self.inner
                .store
                .lock()
                .await
                .agent_wake_expire(&wake.id, wake.generation, now)?;
            self.signal_progress();
            return Ok(());
        }
        let readiness = self.inner.store.lock().await.agent_wake_turn_readiness(
            &wake.agent,
            wake.generation,
            &wake.turn_id,
        )?;
        match readiness {
            AgentWakeTurnReadiness::Waiting => {
                if now >= wake.expires_at {
                    let _ = self.inner.store.lock().await.agent_wake_expire(
                        &wake.id,
                        wake.generation,
                        now,
                    )?;
                    self.signal_progress();
                }
                return Ok(());
            }
            AgentWakeTurnReadiness::Stale => {
                let _ = self.inner.store.lock().await.agent_wake_mark_stale(
                    &wake.id,
                    wake.generation,
                    now,
                )?;
                self.signal_progress();
                return Ok(());
            }
            AgentWakeTurnReadiness::Ready => {}
        }
        if now < wake.delivery_next_at {
            return Ok(());
        }
        let Some(fact) = wake.fact.as_deref() else {
            let _ = self.inner.store.lock().await.agent_wake_mark_unknown(
                &wake.id,
                wake.generation,
                None,
                now,
            )?;
            return Ok(());
        };
        let params = json!({
            "id": command_id,
            "target": wake.agent,
            "verb": "send",
            "expected_generation": wake.generation,
            "args": agent_wake_delivery_args(fact),
        });
        let submitted = self
            .submit(&params, &Principal::Owner, "command.submit")
            .await;
        let command = self.inner.store.lock().await.get_command(command_id)?;
        if let Some(command) = command {
            self.record_wake_delivery_state(wake, command_id, command.state, now)
                .await?;
            return Ok(());
        }
        let Err(error) = submitted else {
            // An acknowledged admission without its retained row is an
            // integrity gap, so its effect remains unknown.
            self.inner.store.lock().await.agent_wake_mark_unknown(
                &wake.id,
                wake.generation,
                Some(command_id),
                now,
            )?;
            self.signal_progress();
            return Ok(());
        };
        // Store commits admission before native dispatch. With an error and no
        // command row, this is a definite pre-admission refusal; retry only
        // this case and retain the same stable command id.
        let error_text = self
            .secret_policy_snapshot()
            .redact_bounded(&format!("{}: {}", error.code, error.message), 384);
        let failure_reason = error_text
            .chars()
            .map(|character| {
                if character.is_control() {
                    ' '
                } else {
                    character
                }
            })
            .collect::<String>();
        let _ = self
            .inner
            .store
            .lock()
            .await
            .agent_wake_delivery_pre_admission_failure(
                &wake.id,
                wake.generation,
                now,
                &failure_reason,
            )?;
        self.signal_progress();
        Ok(())
    }

    async fn record_wake_delivery_state(
        &self,
        wake: &AgentWakeRecord,
        command_id: &str,
        state: CommandState,
        now: i64,
    ) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        match state {
            CommandState::Applied => {
                let _ = store.agent_wake_finish(
                    &wake.id,
                    wake.generation,
                    Some(command_id),
                    "delivered",
                    now,
                )?;
            }
            CommandState::Accepted | CommandState::Queued | CommandState::Dispatched => {
                if wake.state == "delivery_pending" {
                    return Ok(());
                }
                let _ = store.agent_wake_mark_delivery_pending(
                    &wake.id,
                    wake.generation,
                    command_id,
                )?;
            }
            CommandState::Unknown => {
                let _ = store.agent_wake_mark_unknown(
                    &wake.id,
                    wake.generation,
                    Some(command_id),
                    now,
                )?;
            }
            CommandState::Rejected | CommandState::Failed | CommandState::Cancelled => {
                let _ = store.agent_wake_finish(
                    &wake.id,
                    wake.generation,
                    Some(command_id),
                    "failed",
                    now,
                )?;
            }
        }
        self.signal_progress();
        Ok(())
    }

    async fn prune_agent_wakes(&self, now: i64) -> Result<()> {
        self.inner
            .store
            .lock()
            .await
            .agent_wake_prune(now, WAKE_PRUNE_LIMIT)?;
        Ok(())
    }
}

enum WakeFact {
    Pending,
    Satisfied(String),
    Unknown,
    Stale,
}

#[cfg(test)]
#[derive(Debug)]
pub(super) enum WakeTestEvent {
    Read(bool, Instant),
    Command(String),
}

#[derive(Default)]
struct AgentWakes {
    explicit: Vec<AgentWakeRecord>,
    background: Vec<BackgroundWakeRecord>,
}

impl AgentWakes {
    fn ids(self) -> impl Iterator<Item = String> {
        self.explicit
            .into_iter()
            .map(|wake| wake.id)
            .chain(self.background.into_iter().map(|wake| wake.id))
    }

    // Leave this Agent's remaining wakes for a fresh read on error.
    async fn process(self, router: Router, agent: String) -> (String, Option<Self>) {
        for wake in &self.explicit {
            if let Err(error) = router.process_agent_wake(wake).await {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.agent_wake_process_failed",
                    &[],
                    Some(&error),
                );
                return (agent, Some(self));
            }
        }
        let result = router.process_background_wakes(&self.background).await;
        (agent, result.is_err().then_some(self))
    }
}

struct WakeBatch {
    agents: HashMap<String, AgentWakes>,
    cursor: i64,
    deadline: Option<i64>,
}

// Pin due rows, the first future key and the event cursor together. Keep all
// discovery (including JSON decoding) off the shared Store writer.
// #2365 lock budget, 5,000 open waits with 10 due and no background rows:
// eed8d762b held the writer for 40 pages of 128 plus two empty reads every
// 250 ms. This snapshot takes zero writer time. With 8 of 4,988 timers and
// 2 of 12 retries due, completed turns and no retained commands, readiness
// reads fall from 4,988 + 20 to 8 + 10. Only the 10 due Agents do work.
async fn collect_wakes(
    router: &Router,
    now: i64,
    cursor: Option<i64>,
    mut recheck: HashSet<String>,
) -> Result<WakeBatch> {
    let readers = router.inner.projection_readers.clone();
    let (workspaces, processes) = router.inner.monitoring.take_wake_hints(&mut recheck);
    tokio::task::spawn_blocking(move || {
        readers.read(|store| {
            let mut agents = HashMap::<String, AgentWakes>::new();
            // Resolve each coalesced path through the unique workspace index
            // in this snapshot, even if bindings changed since registration.
            let mut files = HashSet::new();
            for path in workspaces {
                if let Some(workspace) = store.get_workspace_by_path(&path)? {
                    files.insert(eliot_core::parse_agent_id(&workspace.agent)?);
                }
            }
            for wake in store.due_agent_wakes(now, cursor, &files, &processes, &recheck)? {
                agents
                    .entry(wake.agent.clone())
                    .or_default()
                    .explicit
                    .push(wake);
            }
            for wake in store.due_background_wakes(now, cursor, &processes, &recheck)? {
                agents
                    .entry(wake.agent.clone())
                    .or_default()
                    .background
                    .push(wake);
            }
            let explicit = store.next_agent_wake(now)?;
            let background = store.next_background_wake(now)?;
            Ok(WakeBatch {
                agents,
                cursor: store.high_water()?,
                deadline: explicit.into_iter().chain(background).min(),
            })
        })
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Internal, "wake discovery reader failed"))?
}

pub(crate) async fn run_agent_wakes(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
    reporter: super::WorkerReporter,
) -> Result<()> {
    // Subscribe before the initial recovery read. Progress covers arming
    // (which has no Event), and the bus also carries monitor process exits.
    let mut progress = router.progress_receiver();
    router.inner.store.lock().await.ensure_wake_indexes()?;
    let mut tasks = JoinSet::new();
    let mut busy = HashMap::<String, AbortHandle>::new();
    let mut cursor = None;
    let mut retry_at = None;
    let mut prune_at = now_ms().saturating_add(WAKE_PRUNE_INTERVAL_MS);
    let mut recheck = HashSet::new();
    let mut skipped = HashMap::<String, HashSet<String>>::new();
    reporter.running("agent_wake");
    while !*shutdown.borrow() {
        let now = now_ms();
        if now >= prune_at {
            if let Err(error) = router.prune_agent_wakes(now).await {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.agent_wake_prune_failed",
                    &[],
                    Some(&error),
                );
            }
            if let Err(error) = router.prune_background_wakes(now).await {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.background_wake_prune_failed",
                    &[],
                    Some(&error),
                );
            }
            prune_at = now.saturating_add(WAKE_PRUNE_INTERVAL_MS);
        }

        if retry_at.is_some_and(|at| now >= at) {
            retry_at = None;
        }
        let mut wake_at = retry_at.map_or(prune_at, |at| prune_at.min(at));
        // Coalesce the previous burst. The snapshot includes all commits
        // before this subscription, including events missed through lag.
        let mut events = router.inner.bus.subscribe();
        progress.borrow_and_update();
        match collect_wakes(&router, now, cursor, std::mem::take(&mut recheck)).await {
            Ok(batch) => {
                cursor = Some(batch.cursor);
                if let Some(deadline) = batch.deadline {
                    wake_at = wake_at.min(deadline);
                }
                for (agent, wakes) in batch.agents {
                    if let Entry::Vacant(entry) = busy.entry(agent.clone()) {
                        entry.insert(tasks.spawn(wakes.process(router.clone(), agent)));
                    } else {
                        skipped.entry(agent).or_default().extend(wakes.ids());
                    }
                }
            }
            Err(error) => {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.agent_wake_read_failed",
                    &[],
                    Some(&error),
                );
                // The failed snapshot consumed hints. Rebuild on recovery.
                cursor = None;
                let at = now.saturating_add(WAKE_ERROR_RETRY_MS);
                retry_at = Some(at);
                wake_at = wake_at.min(at);
            }
        }
        loop {
            let delay = Duration::from_millis(wake_at.saturating_sub(now_ms()).max(0) as u64);
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        tasks.shutdown().await;
                        return Ok(());
                    }
                }
                _ = sleep_until(Instant::now() + delay) => break,
                _ = progress.changed() => break,
                _ = router.inner.monitoring.wake_hint() => break,
                event = events.recv() => {
                    if event.is_err() || event.is_ok_and(|e| {
                        e.kind.starts_with("agent.") || e.kind.starts_with("turn.")
                            || e.kind.starts_with("command.") || matches!(e.kind.as_str(), "process.exited" | "session.ended")
                    }) {
                        break;
                    }
                }
                result = tasks.join_next(), if !tasks.is_empty() => {
                    let mut joined = result;
                    let mut reread = false;
                    while let Some(result) = joined {
                        let (agent, success) = match result {
                            Ok((agent, failed)) => {
                                let success = failed.is_none();
                                if let Some(wakes) = failed {
                                    recheck.extend(wakes.ids());
                                }
                                (Some(agent), success)
                            }
                            Err(error) => {
                                cursor = None;
                                crate::logging::record(
                                    &eliot_core::SecretPolicy::default(),
                                    "daemon.agent_wake_process_failed",
                                    &[],
                                    None,
                                );
                                let agent = busy.iter().find(|(_, task)| task.id() == error.id());
                                (agent.map(|(agent, _)| agent.clone()), false)
                            }
                        };
                        if let Some(agent) = agent {
                            busy.remove(&agent);
                            if let Some(ids) = skipped.remove(&agent) {
                                recheck.extend(ids);
                                reread = true;
                            }
                        }
                        if !success {
                            let at = now_ms().saturating_add(WAKE_ERROR_RETRY_MS);
                            retry_at = Some(retry_at.map_or(at, |old| old.min(at)));
                            wake_at = wake_at.min(at);
                        }
                        joined = tasks.try_join_next();
                    }
                    if reread {
                        // Reread a busy Agent after completion, never dispatch a stale snapshot.
                        break;
                    }
                }
            }
        }
    }
    tasks.shutdown().await;
    Ok(())
}

fn file_exists_in_workspace(root: &str, relative: &str) -> Result<bool> {
    let root_path = Path::new(root);
    let root_metadata = fs::symlink_metadata(root_path).map_err(|_| {
        Error::new(
            ErrorCode::StaleGeneration,
            "Agent managed worktree is unavailable",
        )
    })?;
    if !root_metadata.is_dir()
        || root_metadata.file_type().is_symlink()
        || crate::platform::is_reparse_point(&root_metadata)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Agent managed worktree identity changed",
        ));
    }
    let canonical_root = fs::canonicalize(root_path).map_err(|_| {
        Error::new(
            ErrorCode::StaleGeneration,
            "Agent worktree could not be resolved",
        )
    })?;
    let mut current = canonical_root.clone();
    let components: Vec<_> = Path::new(relative).components().collect();
    if components.is_empty() {
        return Err(Error::new(ErrorCode::Invalid, "wake target path is empty"));
    }
    for (index, component) in components.iter().enumerate() {
        let Component::Normal(part) = component else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "wake path is not a safe relative path",
            ));
        };
        current.push(part);
        let metadata = match fs::symlink_metadata(&current) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "wake path could not be inspected",
                ));
            }
        };
        if metadata.file_type().is_symlink() || crate::platform::is_reparse_point(&metadata) {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "wake path contains a link or reparse point",
            ));
        }
        if index + 1 == components.len() {
            if !metadata.is_file() {
                return Ok(false);
            }
            let canonical_target = fs::canonicalize(&current).map_err(|_| {
                Error::new(ErrorCode::Unavailable, "wake target could not be resolved")
            })?;
            if !canonical_target.starts_with(&canonical_root) {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "wake target escaped the Agent worktree",
                ));
            }
            return Ok(true);
        }
        if !metadata.is_dir() {
            return Ok(false);
        }
    }
    Ok(false)
}

fn matches_wake_delivery(command: &Command, wake: &AgentWakeRecord) -> bool {
    let Some(fact) = wake.fact.as_deref() else {
        return false;
    };
    command.id == wake.delivery_command_id
        && command.principal == "owner"
        && command.method == "command.submit"
        && command.verb == "send"
        && command.target.as_deref() == Some(wake.agent.as_str())
        && command.expected_generation == Some(wake.generation)
        && command
            .args
            .get("text")
            .and_then(Value::as_str)
            .is_some_and(|text| {
                agent_wake_delivery_args(fact)["text"].as_str() == Some(text)
                    || text == format!("Wake condition met: {fact}")
            })
}

fn seconds_condition_is_deadline(wake: &AgentWakeRecord) -> bool {
    let AgentWakeCondition::Seconds { seconds } = &wake.condition else {
        return false;
    };
    let due_at = wake.created_at.saturating_add(
        i64::try_from(*seconds)
            .unwrap_or(i64::MAX)
            .saturating_mul(1_000),
    );
    due_at == wake.expires_at
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bus::Bus,
        platform::script_file::{Directory, cleanup::remove_dir_all},
        router::WorkerReporter,
        rpc_latency::StoreLock,
    };
    use eliot_core::api::{
        HarnessCapabilities, SUPPORTED_HARNESSES, native_profile::NativeSubagentsPolicy,
        register_harness_capabilities,
    };
    use std::{path::PathBuf, sync::Arc};
    use tokio::{sync::mpsc, time::timeout};

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let parent = Directory::open(self.0.parent().unwrap()).unwrap();
            remove_dir_all(&parent, &self.0).unwrap();
        }
    }

    #[tokio::test]
    #[cfg_attr(
        not(any(windows, target_os = "linux")),
        ignore = "requires native checkout notifications"
    )]
    async fn file_appears_before_git_sample() {
        // Store requires capability declarations even though no adapter runs.
        let mut inert = HarnessCapabilities {
            documentation_section: Some("inert"),
            ..Default::default()
        };
        inert.profile.native_subagents_policy = Some(NativeSubagentsPolicy::deny_by_default());
        let mut adapters = SUPPORTED_HARNESSES
            .iter()
            .map(|&name| (name, inert))
            .collect::<Vec<_>>();
        adapters[0].1.instruction_inventory = &[eliot_core::api::InstructionInventoryPath {
            path: "instructions.md",
            inventory_rank: 0,
            primary_rank: 0,
        }];
        register_harness_capabilities(adapters).unwrap();
        for early in [true, false] {
            timeout(Duration::from_secs(15), file_case(early))
                .await
                .unwrap();
        }
    }

    async fn file_case(early: bool) {
        let root = std::env::temp_dir().join(format!("wake-{}", ulid::Ulid::generate()));
        fs::create_dir(&root).unwrap();
        let scratch = Scratch(root);
        let checkout = scratch.0.join("checkout");
        fs::create_dir_all(checkout.join(".git")).unwrap();
        let path = checkout.to_str().unwrap();
        let mut db = eliot_store::Store::open(&scratch.0.join("eliot.db")).unwrap();
        db.seed_file_wake_test(path);
        let store = Arc::new(StoreLock::new(db));
        let (mut router, _) = Router::new(
            scratch.0.clone(),
            "inert-owner".into(),
            store.clone(),
            Bus::new(128),
            Default::default(),
            &Default::default(),
            None,
        )
        .unwrap();
        let (tx, mut events) = mpsc::unbounded_channel();
        router.wake_test = Some(tx);
        let (_held, notification) = router.inner.monitoring.hold_git_sample(path).await;
        let request = AgentWakeRequest {
            id: ulid::Ulid::generate().to_string(),
            condition: AgentWakeCondition::FileAppears {
                path: "target".into(),
            },
            timeout_secs: 1,
        };
        let armed = Instant::now();
        let start = now_ms();
        let ack = store
            .lock()
            .await
            .agent_wake_arm("agent:a1:1", &request, start)
            .unwrap();
        let (stop, shutdown) = watch::channel(false);
        let reporter = WorkerReporter::new(router.clone(), Arc::default());
        let worker = tokio::spawn(run_agent_wakes(router.clone(), shutdown, reporter));
        // The initial recovery snapshot consumes the armed row. No progress
        // signal or Git sample can prompt a second read before native delivery.
        let Some(WakeTestEvent::Read(false, absent)) = events.recv().await else {
            panic!("initial arm probe did not see absence");
        };
        store.lock().await.complete_file_wake_test_turn();
        let mut progress = router.progress_receiver();
        if !early {
            sleep_until(armed + Duration::from_millis(1050)).await;
        }
        let created = Instant::now();
        assert_eq!(now_ms() < start + 1000, early);
        fs::write(checkout.join("target"), b"ready").unwrap();
        let notified = notification.await.unwrap();
        assert!(armed <= absent && absent <= created && created <= notified);
        let command_id = &ack.delivery_command_id;
        if early {
            let Some(WakeTestEvent::Read(true, observed)) = events.recv().await else {
                panic!("missing exact positive observation");
            };
            assert!(notified <= observed && observed < armed + Duration::from_secs(1));
            let Some(WakeTestEvent::Command(id)) = events.recv().await else {
                panic!("missing wake delivery");
            };
            assert_eq!(&id, command_id);
            // Hold the native receipt separately from the observation.
            sleep_until(Instant::now() + Duration::from_millis(30)).await;
            store
                .lock()
                .await
                .acknowledge_file_wake_test_send(&id, now_ms());
            let applied = Instant::now();
            router.signal_progress();
            eprintln!(
                "early: absent {:?}, create {:?}, notify {:?}, notify to read {:?}, notify to applied {:?}",
                absent - armed,
                created - armed,
                notified - armed,
                observed - notified,
                applied - notified
            );
        }
        let expected = if early { "delivered" } else { "expired" };
        loop {
            let db = store.lock().await;
            let (state, fact) = db.file_wake_test_state(&request.id);
            if state == expected {
                let command = db.get_command(command_id).unwrap();
                if early {
                    assert_eq!(fact.as_deref(), Some("file appeared: target"));
                    assert_eq!(command.unwrap().state, CommandState::Applied);
                    assert!(now_ms() < start + 1000);
                } else {
                    assert!(fact.is_none() && command.is_none());
                }
                eprintln!(
                    "{state} at {:?}, file created {:?} after arm",
                    armed.elapsed(),
                    created - armed
                );
                break;
            }
            assert!(
                matches!(state.as_str(), "waiting" | "satisfied" | "delivery_pending"),
                "{state}"
            );
            drop(db);
            progress.changed().await.unwrap();
        }
        stop.send(true).unwrap();
        worker.await.unwrap().unwrap();
    }
}

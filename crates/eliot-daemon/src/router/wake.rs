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
    collections::HashMap,
    fs,
    path::{Component, Path},
};
use tokio::{
    sync::watch,
    task::{AbortHandle, JoinSet},
    time::{Duration, MissedTickBehavior, interval},
};

const WAKE_POLL_INTERVAL: Duration = Duration::from_millis(250);
const WAKE_PRUNE_INTERVAL_MS: i64 = 60_000;
const WAKE_PAGE_SIZE: usize = 128;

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
        self.signal_progress();
        RpcReply::encode_internal(response, "Agent wake acknowledgement could not be encoded")
    }

    async fn agent_wake_page(&self, after: Option<(i64, String)>) -> Result<Vec<AgentWakeRecord>> {
        self.inner
            .store
            .lock()
            .await
            .agent_wake_page(after, WAKE_PAGE_SIZE)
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
            match self.agent_wake_condition_fact(wake, now).await? {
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
            .agent_wake_prune(now, WAKE_PAGE_SIZE)?;
        Ok(())
    }
}

enum WakeFact {
    Pending,
    Satisfied(String),
    Unknown,
    Stale,
}

#[derive(Default)]
struct AgentWakes {
    explicit: Vec<AgentWakeRecord>,
    background: Vec<BackgroundWakeRecord>,
}

impl AgentWakes {
    // On a row error, leave this Agent's remaining wakes for a fresh Store
    // read next poll. This includes background wakes after an explicit error.
    async fn process(self, router: Router) {
        for wake in self.explicit {
            if let Err(error) = router.process_agent_wake(&wake).await {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.agent_wake_process_failed",
                    &[],
                    Some(&error),
                );
                return;
            }
        }
        router.process_background_wakes_tick(self.background).await;
    }
}

// Keep Store pages short, but carry each Agent's order across page boundaries.
// An Agent busy at the start of the scan must get a fresh snapshot next time.
async fn collect_wakes(
    router: &Router,
    busy: &HashMap<String, AbortHandle>,
) -> HashMap<String, AgentWakes> {
    let mut agents = HashMap::<String, AgentWakes>::new();
    let mut after = None;
    loop {
        let page = match router.agent_wake_page(after).await {
            Ok(page) => page,
            Err(error) => {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.agent_wake_page_failed",
                    &[],
                    Some(&error),
                );
                return agents;
            }
        };
        let Some(last) = page.last() else { break };
        after = Some((last.created_at, last.id.clone()));
        for wake in page {
            if !busy.contains_key(&wake.agent) {
                agents
                    .entry(wake.agent.clone())
                    .or_default()
                    .explicit
                    .push(wake);
            }
        }
    }
    let mut after = None;
    loop {
        let page = match router.background_wake_page(after).await {
            Ok(page) => page,
            Err(error) => {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.background_wake_tick_failed",
                    &[],
                    Some(&error),
                );
                break;
            }
        };
        let Some(last) = page.last() else { break };
        after = Some((last.created_at, last.id.clone()));
        for wake in page {
            if !busy.contains_key(&wake.agent) {
                agents
                    .entry(wake.agent.clone())
                    .or_default()
                    .background
                    .push(wake);
            }
        }
    }
    agents
}

pub(crate) async fn run_agent_wakes(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
    reporter: super::WorkerReporter,
) -> Result<()> {
    let mut ticks = interval(WAKE_POLL_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut tasks = JoinSet::new();
    let mut busy = HashMap::<String, AbortHandle>::new();
    let mut last_prune = now_ms();
    reporter.running("agent_wake");
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    tasks.shutdown().await;
                    return Ok(());
                }
            }
            _ = ticks.tick() => {}
        }
        // A scan can outlast a tick. Reap all completed work even when the
        // next tick is already ready.
        while let Some(result) = tasks.try_join_next() {
            if result.is_err() {
                crate::logging::record(
                    &eliot_core::SecretPolicy::default(),
                    "daemon.agent_wake_process_failed",
                    &[],
                    None,
                );
            }
        }
        busy.retain(|_, task| !task.is_finished());
        for (agent, wakes) in collect_wakes(&router, &busy).await {
            busy.insert(agent, tasks.spawn(wakes.process(router.clone())));
        }
        let now = now_ms();
        if now.saturating_sub(last_prune) >= WAKE_PRUNE_INTERVAL_MS {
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
            last_prune = now;
        }
    }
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

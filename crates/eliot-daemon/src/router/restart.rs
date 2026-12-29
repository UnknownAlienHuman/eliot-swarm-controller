use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::api::{
    DaemonShutdownRequest, DaemonShutdownResponse, ShutdownMode, WindowRequest, WindowResponse,
};

#[cfg(windows)]
use eliot_client::platform::windows as win;

#[cfg(windows)]
#[derive(Default)]
pub(super) struct Windows {
    peers: HashMap<u32, win::ProcessHandle>,
    idle: Option<Instant>,
    stop_work: bool,
}

#[derive(Default)]
struct Work {
    active: bool,
    names: Vec<String>,
    stops: Vec<Value>,
    tasks: Vec<Value>,
}

impl Router {
    fn drain_work(&self, details: bool) -> Result<Work> {
        let s = self.inner.store.readers().snapshot()?;
        use eliot_core::AttemptStatus::{Running, Starting, Stopping};
        use eliot_store::TaskPublicationWork::*;
        let mut work = Work::default();
        let mut tasks = std::collections::BTreeMap::new();
        for id in s.task_result_work_keys()? {
            tasks.insert(id, "Check");
        }
        let (steps, _) = s.task_publication_work(now_ms(), &mut HashMap::new())?;
        for step in steps {
            let id = match step {
                Candidate { .. } => continue,
                Step { id, .. } => s.integration_step(&id)?.candidate.author.task,
                Checkpoint { id, .. } => match s.task_checkpoint_step(&id)? {
                    Some(c) => c.input.scope.task,
                    None => continue,
                },
            };
            tasks.insert(id, "Integration");
        }
        let active = s.has_active_work()?;
        for c in s.restart_command_blockers(i64::MAX)? {
            if c.state != "dispatched" && (c.verb == "send" || is_start_verb(&c.verb)) {
                let target = c.agent.unwrap_or_default();
                work.names
                    .push(format!("Queued {} · {target} · {}", c.verb, c.id));
            }
        }
        work.active = active || !work.names.is_empty() || !tasks.is_empty();
        if !details {
            return Ok(work);
        }
        let policy = self.secret_policy_snapshot();
        let mut agents = s.list_nonterminal_agents(PAGE_MAX)?;
        let total = s.count_nonterminal_agents()? as usize;
        let mut after = agents.last().map(|a| a.id.clone());
        while agents.len() < total {
            let (page, _) = s.list_agents(after.as_deref(), PAGE_MAX)?;
            let Some(last) = page.last() else { break };
            after = Some(last.id.clone());
            agents.extend(page.into_iter().filter(|a| {
                !a.state.is_terminal() && !a.observe_only && a.state != AgentState::Unknown
            }));
        }
        for a in agents {
            if active && a.state != AgentState::Idle {
                let name = policy.payload_text(a.name.as_deref().unwrap_or(&a.harness));
                let state = if a.state == AgentState::Waiting {
                    "waiting for your approval"
                } else {
                    "working"
                };
                let turn = a.active_turn.as_deref().unwrap_or_default();
                let (id, generation) = (&a.id, a.generation);
                work.names
                    .push(format!("{name} · {id} #{generation} {state} {turn}"));
            }
            if !s.agent_has_active_stop(&a.id, a.generation)? {
                work.stops.push(json!({"id":ulid::Ulid::generate().to_string(),"verb":"stop","target":a.id,
                    "expected_generation":a.generation,"expected_turn_id":a.active_turn,"args":{"force":false}}));
            }
        }
        if active {
            let root = crate::workspaces::task_cleanup_root_key(&self.inner.data_root);
            let mut scopes = s.task_runtime_recovery_intents()?;
            for id in s.task_controller_keys(now_ms(), &root)? {
                if let Some((scope, _)) = s.next_task_runtime_intent(&id, i64::MAX)? {
                    scopes.push(scope);
                }
            }
            for scope in scopes {
                if let Some(i) = s.task_runtime_intent(&scope)?
                    && matches!(i.attempt.status, Starting | Running | Stopping)
                    && (!i.owner_wait || i.process_identity.is_some())
                {
                    tasks.insert(scope.task, "Attempt");
                }
            }
            if tasks.is_empty() && work.names.is_empty() {
                work.names
                    .push("Turn or Attempt awaiting confirmation".into());
            }
        }
        for (id, kind) in tasks {
            let (mut task, def) = s.task_definition(&id)?;
            task.set_title(&def.goal, &policy);
            let (title, rev, generation) = (task.title.unwrap_or_default(), task.rev, task.r#gen);
            work.names
                .push(format!("{kind} · {title} · Task {id} r{rev} #{generation}"));
            // Store withdraws Stop as soon as a pause is pending, even
            // while integration is still reconciling the external effect.
            if s.task_decisions(&id, now_ms())?
                .iter()
                .flat_map(|g| &g.choices)
                .any(|a| a.method == "task.stop")
            {
                work.tasks.push(json!({"id":ulid::Ulid::generate().to_string(),"task_id":id,
                    "expected_rev":task.rev,"reason":"Stopped by the Owner on close. Resume the Task to continue."}));
            }
        }
        Ok(work)
    }

    pub(super) async fn window(
        &self,
        params: RpcParams<'_, WindowRequest>,
        peer: Option<&OwnerProcess>,
    ) -> Result<RpcReply<WindowResponse>> {
        #[cfg(not(windows))]
        {
            let _ = (params, peer);
            Err(Error::new(ErrorCode::Unsupported, "Windows only"))
        }
        #[cfg(windows)]
        {
            let pid = peer
                .and_then(|p| p.pid)
                .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "Missing desktop peer"))?;
            let reply = self.visit_windows(Some((pid, params.decode()?))).await?;
            RpcReply::encode_internal(reply, "Invalid window response")
        }
    }

    #[cfg(windows)]
    pub(crate) async fn visit_windows(
        &self,
        request: Option<(u32, WindowRequest)>,
    ) -> Result<WindowResponse> {
        use WindowRequest::*;
        let (owned, startup) = *DESKTOP.get().expect("daemon startup");
        let mut reply = WindowResponse::default();
        let root = &self.inner.data_root;
        let mut windows = match self.inner.windows.try_lock() {
            Ok(w) => w,
            Err(_) if request.is_none() => return Ok(reply),
            Err(_) => self.inner.windows.lock().await,
        };
        windows.peers.retain(|_, p| {
            win::observed_process_state(p).ok() != Some(eliot_core::ProcessState::Exited)
        });
        let mode = self.inner.mode.load(Ordering::SeqCst);
        reply.draining = matches!(mode, MODE_DRAIN | MODE_FORCE | MODE_RESTART);
        match request {
            Some((_, Startup(set))) => reply.startup = startup(root, set).await?,
            None if owned && mode == MODE_DRAIN && windows.peers.is_empty() => {
                // A launch admitted just before the drain can leave another idle Agent.
                let work = self.drain_work(true)?;
                if windows.stop_work || !work.active {
                    self.stop_window_work(work).await?;
                }
            }
            _ if !owned || reply.draining => (),
            Some((pid, Open)) => {
                let (process, ..) = win::open_observed_process(pid)?;
                windows.peers.insert(pid, process);
                windows.idle = None;
            }
            _ if mode != MODE_OPEN => (),
            Some((pid, _)) if windows.peers.len() > 1 => {
                windows.peers.remove(&pid);
            }
            Some((pid, _)) if !windows.peers.contains_key(&pid) => (),
            None if !windows.peers.is_empty() => (),
            _ => {
                let Ok(_update) = self.inner.restart_writes.try_read() else {
                    return Ok(reply);
                };
                let idle = windows.idle.get_or_insert_with(Instant::now);
                let due = request.is_some() || idle.elapsed() >= Duration::from_secs(30);
                let work = self.drain_work(due)?;
                if work.active || due {
                    windows.idle = None;
                }
                if !due || startup(root, None).await? {
                    return Ok(reply);
                }
                let stop = matches!(&request, Some((_, Stop(names))) if *names == work.names);
                if work.active && !stop {
                    reply.work = work.names;
                } else {
                    let drain = json!({"id":ulid::Ulid::generate().to_string(),"mode":"drain"});
                    self.shutdown(RpcParams::new(&drain), &Principal::Owner)
                        .await?;
                    // The tick reads again after the drain fence, including
                    // work admitted between the dialog and the receipt.
                    windows.stop_work = stop;
                    windows.peers.clear();
                    if request.is_none() {
                        self.response_finished(true);
                    }
                    reply.ending = true;
                }
            }
        }
        Ok(reply)
    }

    #[cfg(windows)]
    async fn stop_window_work(&self, work: Work) -> Result<()> {
        for task in work.tasks {
            self.task_stop(RpcParams::new(&task), &Principal::Owner)
                .await?;
        }
        for stop in work.stops {
            Box::pin(self.submit(&stop, &Principal::Owner, "daemon.window")).await?;
        }
        Ok(())
    }
}

const RESTART_LEASE: Duration = Duration::from_secs(120);
const RESTART_SEAL_GRACE: Duration = Duration::from_secs(10);
const RESTART_WRITES_BUSY: &str = "an admitted mutation is still running";

// A cancelled RPC can drop the future while it queues for the seal fence.
struct PendingBackup<'a>(Option<(&'a std::path::Path, &'a str)>);

impl Drop for PendingBackup<'_> {
    fn drop(&mut self) {
        if let Some((root, id)) = self.0 {
            let _ = crate::update_backup::discard_update_backup(root, id);
        }
    }
}

impl RestartLease {
    fn holds(&self, id: &str, now: tokio::time::Instant) -> bool {
        self.id == id && self.active(now)
    }

    fn new(id: String, drain_seconds: Option<u64>) -> Self {
        let now = tokio::time::Instant::now();
        let deadline = now
            + drain_seconds.map_or(RESTART_LEASE, |seconds| {
                Duration::from_secs(seconds)
                    + command_verbs::update_stop_settle_wait()
                    + RESTART_SEAL_GRACE
            });
        Self {
            id,
            lossless: drain_seconds.is_some(),
            expires: (now + RESTART_LEASE).min(deadline),
            deadline,
        }
    }

    fn refresh(&mut self, now: tokio::time::Instant) {
        if self.lossless && self.active(now) {
            self.expires = (now + RESTART_LEASE).min(self.deadline);
        }
    }
}

impl Router {
    /// A direct Owner restart can begin a backup without the CLI's operator
    /// lock. Let the maintenance worker defer orphan cleanup instead of
    /// racing that backup or waiting behind it.
    pub(crate) fn try_update_sidecar_cleanup(
        &self,
    ) -> Result<tokio::sync::RwLockReadGuard<'_, ()>> {
        self.inner
            .restart_writes
            .try_read()
            .map_err(|_| Error::new(ErrorCode::RestartBusy, RESTART_WRITES_BUSY))
    }

    pub(super) async fn rpc_restart_status(
        &self,
        params: RpcParams<'_, eliot_core::api::DaemonRestartStatusRequest>,
    ) -> Result<RpcReply<eliot_core::api::DaemonRestartStatusResponse>> {
        let request = params.decode()?;
        let response = self.restart_status(&request.restart_id)?;
        RpcReply::encode_internal(response, "restart status could not be encoded")
    }

    pub(crate) fn response_finished(&self, shutdown_requested: bool) {
        if shutdown_requested && self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            self.inner.shutdown_ready.store(true, Ordering::SeqCst);
        }
        self.signal_progress();
    }

    pub(crate) async fn request_force(&self) {
        self.inner.plugin_host.close_discovery_admission();
        let _mode = self.inner.store.mode_change().await;
        self.inner.mode.store(MODE_FORCE, Ordering::SeqCst);
        self.inner.workspaces.close_startup_admission();
        self.inner.plugin_host.close_startup_admission();
        self.inner.operation_cancellation.send_replace(true);
        self.inner.shutdown_ready.store(true, Ordering::SeqCst);
        drop(_mode);
        self.signal_progress();
    }

    pub(crate) fn is_force_requested(&self) -> bool {
        self.inner.mode.load(Ordering::SeqCst) == MODE_FORCE
    }

    pub(crate) fn is_restart_requested(&self) -> bool {
        self.inner.mode.load(Ordering::SeqCst) == MODE_RESTART
    }

    pub(crate) async fn stop_for_restart(&self) {
        #[cfg(target_os = "linux")]
        if std::env::var_os("ELIOT_CONTAINER_SUPERVISOR").is_some()
            && let Some(attempt) = self.inner.plugin_host.planned_restart_attempt()
            && let Err(error) =
                crate::platform::unix::supervisor::commit_update(&self.inner.data_root, &attempt)
                    .await
        {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.container_update_handoff_failed",
                &[],
                Some(&error),
            );
        }
        self.inner.workspaces.stop_all(true).await;
        self.inner.plugin_host.force_all(true).await;
    }

    /// Arm only after the restart receipt commits. An independent thread
    /// can enforce the exit bound even if worker or reply shutdown stalls.
    fn prepare_restart_exit_watchdog(&self) -> Result<std::sync::mpsc::Sender<()>> {
        let (commit, armed) = std::sync::mpsc::channel();
        #[cfg(target_os = "linux")]
        let groups = self.inner.plugin_host.restart_groups();
        std::thread::Builder::new()
            .name("swarm-restart-exit".to_owned())
            .spawn(move || {
                if armed.recv().is_err() {
                    return;
                }
                // Leave time for the update client's independent 120s exit check.
                std::thread::sleep(Duration::from_secs(110));
                #[cfg(target_os = "linux")]
                for group in groups {
                    let _ = crate::platform::unix::terminate_process_group(&group);
                }
                // Windows closes the daemon's kill-on-close Job handles on exit.
                // The sealed Store is reopened only by the replacement process.
                std::process::exit(1);
            })
            .map_err(|error| {
                Error::new(
                    ErrorCode::RestartWatchdog,
                    format!("start restart exit watchdog: {error}"),
                )
            })?;
        Ok(commit)
    }

    pub(crate) async fn should_exit(&self) -> Result<bool> {
        match self.inner.mode.load(Ordering::SeqCst) {
            MODE_FORCE | MODE_RESTART => Ok(self.inner.shutdown_ready.load(Ordering::SeqCst)),
            MODE_DRAIN if self.inner.shutdown_ready.load(Ordering::SeqCst) => {
                // The exit gate repeats the bounded status checks so a
                // blocker omitted from the response cannot end the drain.
                Ok(!self.drain_work(false)?.active
                    && self.status_blockers().await?.is_empty()
                    && !self.inference_workers_active()
                    && self.inner.cleanup_worker.lock_recover().is_none())
            }
            _ => Ok(false),
        }
    }

    pub(crate) async fn force_owned_processes(&self) {
        self.stop_inference_workers().await;
        self.inner.mode.fetch_max(MODE_FORCE, Ordering::SeqCst);
        self.inner.operation_cancellation.send_replace(true);
        self.inner.workspaces.stop_all(true).await;
        self.inner.plugin_host.force_all(false).await;
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut progress = self.progress_receiver();
        let _ = timeout_at(deadline, async {
            while self.inner.cleanup_worker.lock_recover().is_some() {
                progress.changed().await?;
            }
            Ok::<(), tokio::sync::watch::error::RecvError>(())
        })
        .await;
    }

    pub(crate) fn background_admission_open(&self) -> bool {
        self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN
    }

    // Update quiescence keeps its own lossless handoff policy.
    pub(super) fn task_admission_open(&self) -> bool {
        matches!(
            self.inner.mode.load(Ordering::SeqCst),
            MODE_OPEN | MODE_QUIESCE
        )
    }

    pub(super) async fn shutdown(
        &self,
        params: RpcParams<'_, eliot_core::api::DaemonShutdownRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::DaemonShutdownResponse>> {
        require_owner(principal)?;
        let request: DaemonShutdownRequest = params.decode()?;
        request.validate()?;
        let mode = request.mode;
        if matches!(
            mode,
            ShutdownMode::PrepareRestart | ShutdownMode::CancelRestart | ShutdownMode::Restart
        ) {
            return self.restart_shutdown(request, principal).await;
        }
        let id = request.id.to_owned();
        // Drain is a pure read-side report: no effects run before the
        // shutdown-ID claim, so an exact retry replays the retained reply
        // with no duplicate effects to guard.
        let result = if mode == ShutdownMode::Force {
            DaemonShutdownResponse {
                state: CommandState::Dispatched,
                mode,
                blockers: None,
                drain: None,
                store_write_faulted: None,
            }
        } else {
            let (blockers, drain) = self.blockers_and_drain().await?;
            DaemonShutdownResponse {
                state: if blockers.is_empty() {
                    CommandState::Applied
                } else {
                    CommandState::Dispatched
                },
                mode,
                blockers: Some(blockers),
                drain: Some(drain),
                store_write_faulted: None,
            }
        };
        let result = serde_json::to_value(result)
            .map_err(|_| Error::new(ErrorCode::Internal, "shutdown result could not be encoded"))?;
        let write = {
            let (mut store, _mode) = self.inner.store.mode_change().await;
            if matches!(
                self.inner.mode.load(Ordering::SeqCst),
                MODE_QUIESCE | MODE_RESTART
            ) {
                return Err(Error::new(
                    ErrorCode::OperatorBusy,
                    "a planned restart owns daemon admission",
                ));
            }
            let payload = json!({"mode": mode.as_str()});
            let write = match store.record_write(
                &id,
                &principal_name(principal),
                "daemon.shutdown",
                &payload,
                &result,
                now_ms(),
            ) {
                Ok(write) => Some(write.result),
                Err(_error) if mode == ShutdownMode::Force && store.is_write_faulted() => None,
                Err(error) => return Err(error),
            };
            // Command and trigger admissions share the mode fence until
            // their final check and mutation have completed.
            self.inner.mode.fetch_max(
                if mode == ShutdownMode::Force {
                    MODE_FORCE
                } else {
                    MODE_DRAIN
                },
                Ordering::SeqCst,
            );
            self.inner.shutdown_ready.store(false, Ordering::SeqCst);
            if mode == ShutdownMode::Force {
                self.inner.workspaces.close_startup_admission();
                self.inner.plugin_host.close_startup_admission();
                self.inner.operation_cancellation.send_replace(true);
            }
            write
        };
        // The Owner asked: a desktop must not start this daemon again
        // on its own (a crash leaves no marker and is restarted).
        if let Err(error) = crate::platform::data_dir::mark_owner_stop(&self.inner.data_root) {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.owner_stop_mark_failed",
                &[
                    ("principal", diagnostic_principal(principal).as_str()),
                    ("method", "daemon.shutdown"),
                ],
                Some(&error),
            );
        }
        // Decode the retained receipt, never replace it with the newly computed
        // candidate. A bad receipt must not undo an already admitted shutdown.
        let response = match write {
            Some(value) => serde_json::from_value::<DaemonShutdownResponse>(value).map_err(|_| {
                Error::new(ErrorCode::Internal, "retained shutdown result is invalid")
            }),
            None => Ok(DaemonShutdownResponse {
                state: CommandState::Dispatched,
                mode: ShutdownMode::Force,
                blockers: None,
                drain: None,
                store_write_faulted: Some(true),
            }),
        };
        self.inner.plugin_host.close_discovery_admission();
        self.inner.store.finish_var_writes().await;
        self.signal_progress();
        RpcReply::encode_internal(response?, "shutdown result could not be encoded")
    }

    fn restart_status(
        &self,
        restart_id: &str,
    ) -> Result<eliot_core::api::DaemonRestartStatusResponse> {
        let lossless = {
            let mut current = self.inner.restart_lease.lock_recover();
            let now = tokio::time::Instant::now();
            let lease = current
                .as_mut()
                .filter(|lease| {
                    self.inner.mode.load(Ordering::SeqCst) == MODE_QUIESCE
                        && lease.holds(restart_id, now)
                })
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::BadState,
                        "the update admission fence is no longer held",
                    )
                })?;
            lease.refresh(now);
            lease.lossless
        };
        // The readback is advisory. Probe the barrier without holding it
        // across the Store check. The seal reacquires both and rechecks.
        let blocker = if self.inner.restart_writes.try_write().is_err() {
            Some(RESTART_WRITES_BUSY.to_owned())
        } else if let Ok(store) = self.inner.store.try_admission() {
            let exited = if lossless {
                store.restart_exited_agents(&self.inner.plugin_host.restart_owned_generations())?
            } else {
                Vec::new()
            };
            self.restart_blocker(&store, lossless, &exited)?
        } else {
            Some("an admitted Store operation is still running".to_owned())
        };
        Ok(eliot_core::api::DaemonRestartStatusResponse {
            blocker,
            interrupt_settle_seconds: lossless
                .then(|| command_verbs::update_stop_settle_wait().as_secs()),
        })
    }

    fn restart_blocker(
        &self,
        store: &impl crate::rpc_latency::StoreChecks,
        lossless: bool,
        exited: &[(String, i64)],
    ) -> Result<Option<String>> {
        if self.boot_probes_pending() {
            return Ok(Some(
                "boot custody reconciliation is still running".to_owned(),
            ));
        }
        if self.inner.cleanup_worker.lock_recover().is_some() {
            return Ok(Some("admitted cleanup is still running".to_owned()));
        }
        if !store.has_restart_work(lossless, exited)?
            && !self.inner.workspaces.has_owned_processes()
            && !self.inference_workers_active()
        {
            return Ok(None);
        }
        let commands = store.restart_command_blockers(17)?;
        if commands.is_empty() {
            return Ok(Some("admitted work is still running".to_owned()));
        }
        let mut blockers = commands
            .iter()
            .take(16)
            .map(|command| {
                format!(
                    "{} {} ({}, stage {})",
                    command.verb, command.id, command.state, command.stage
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        if commands.len() > 16 {
            blockers.push_str(", and more");
        }
        let mut report = format!("commands still blocking restart: {blockers}");
        for command in commands.iter().take(16) {
            if !matches!(command.verb.as_str(), "launch" | "resume")
                || !matches!(command.state.as_str(), "accepted" | "queued")
                || !matches!(
                    command.stage.as_str(),
                    "workspace.creating"
                        | "workspace.setup_ready"
                        | "workspace.setup_running"
                        | "workspace.ready"
                )
            {
                continue;
            }
            if let Some(stop) = &command.workspace_stop {
                report.push_str(&format!("\nWorkspace cancellation is in progress. Read its receipt with swarm cmd show {stop}."));
            } else if let Some(agent) = &command.agent {
                report.push_str(&format!("\nWorkspace settlement required. Let {} finish or run swarm stop {agent} to cancel it, then retry the update.", command.id));
            }
        }
        Ok(Some(report))
    }

    async fn restart_shutdown(
        &self,
        request: DaemonShutdownRequest,
        principal: &Principal,
    ) -> Result<RpcReply<DaemonShutdownResponse>> {
        // Older updaters use bound restart attempts as their heartbeat.
        let lossless_commit = {
            let mut lease = self.inner.restart_lease.lock_recover();
            if request.mode == ShutdownMode::Restart
                && let Some(lease) = lease.as_mut()
                && request.restart_id.as_deref() == Some(lease.id.as_str())
            {
                let now = tokio::time::Instant::now();
                lease.refresh(now);
                lease.lossless && lease.active(now)
            } else {
                false
            }
        };
        // In-flight RPC mutations may write settings as well as the Store.
        // Keep the backup behind their completion boundary.
        let _write_barrier = if request.backup || request.drain_seconds.is_some() {
            Some(
                self.inner
                    .restart_writes
                    .try_write()
                    .map_err(|_| Error::new(ErrorCode::RestartBusy, RESTART_WRITES_BUSY))?,
            )
        } else {
            None
        };
        // Freeze startup ownership through journal readback and seal. The
        // Store writer is acquired only after the readback has finished.
        let (_startup, exited) = if lossless_commit {
            let startup = self.inner.plugin_host.try_restart_startup_gate()?;
            let exited = self.inner.store.read(|snapshot| {
                snapshot.restart_exited_agents(&self.inner.plugin_host.restart_owned_generations())
            })?;
            self.inner
                .plugin_host
                .replay_exited_restart_sources(&exited)
                .await?;
            (Some(startup), exited)
        } else {
            (None, Vec::new())
        };
        let action = request.mode;
        let validate = |store: &crate::rpc_latency::StoreAdmission<'_>,
                        lease: &Option<RestartLease>|
         -> Result<bool> {
            let mode = self.inner.mode.load(Ordering::SeqCst);
            let action = request.mode;
            let holds_preparation = || {
                mode == MODE_QUIESCE
                    && lease
                        .as_ref()
                        .is_some_and(|lease| lease.holds(&request.id, tokio::time::Instant::now()))
            };
            if action == ShutdownMode::PrepareRestart {
                if mode != MODE_OPEN && !holds_preparation() {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "daemon admission is already closed",
                    ));
                }
            } else if mode != MODE_QUIESCE
                || lease.as_ref().is_none_or(|lease| {
                    request.restart_id.as_deref() != Some(lease.id.as_str())
                        || (action == ShutdownMode::Restart
                            && !lease.active(tokio::time::Instant::now()))
                })
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "the update admission fence is no longer held",
                ));
            }
            let lossless = lease.as_ref().is_some_and(|lease| lease.lossless);
            if action == ShutdownMode::Restart
                && let Some(blocker) = self.restart_blocker(store, lossless, &exited)?
            {
                return Err(Error::new(ErrorCode::RestartBusy, blocker));
            }

            Ok(lossless)
        };
        let watchdog = if action == ShutdownMode::Restart {
            Some(self.prepare_restart_exit_watchdog()?)
        } else {
            None
        };
        let result = json!({"state": "applied", "mode": action});
        let mut pending = PendingBackup(None);
        if request.backup {
            {
                let (store, _mode) = self.inner.store.mode_change().await;
                validate(&store, &self.inner.restart_lease.lock_recover())?;
            }
            // The projection pins one WAL snapshot through the last backup
            // step and page-count check. Keep the RPC and startup barriers,
            // but let background writers advance while we copy and hash it.
            self.inner.store.read(|snapshot| {
                crate::update_backup::check_store_readback(snapshot)?;
                crate::update_backup::create(&self.inner.data_root, &request.id, snapshot)?;
                // Releasing the projection can still fail after publication.
                pending.0 = Some((&self.inner.data_root, &request.id));
                Ok(())
            })?;
        }
        // Queue behind any in-flight writer, then check current readiness
        // under the fence. An unrelated commit cannot invalidate a snapshot.
        let (mut store, mode_change) = self.inner.store.mode_change().await;
        let mut lease = self.inner.restart_lease.lock_recover();
        let lossless = validate(&store, &lease);
        // No further suspension. The seal outcome now owns backup cleanup.
        pending.0 = None;
        drop(pending);
        let lossless = match lossless {
            Err(error) if request.backup => {
                drop(lease);
                drop(store);
                drop(mode_change);
                crate::update_backup::discard_update_backup(&self.inner.data_root, &request.id)?;
                return Err(error);
            }
            result => result?,
        };
        let owner = principal_name(principal);
        let mut payload =
            json!({"mode": action, "restart_id": request.restart_id, "backup": request.backup});
        if let Some(seconds) = request.drain_seconds {
            payload["drain_seconds"] = json!(seconds);
        }
        if lossless && action == ShutdownMode::Restart {
            payload["lossless_drain"] = json!(true);
        }
        let outcome = if action == ShutdownMode::Restart {
            store.record_restart_and_seal(
                &request.id,
                &owner,
                &payload,
                &result,
                now_ms(),
                eliot_store::RestartSources {
                    live: &self.inner.plugin_host.live_source_generations(),
                    exited: &exited,
                },
            )
        } else {
            store
                .record_write(
                    &request.id,
                    &owner,
                    "daemon.shutdown",
                    &payload,
                    &result,
                    now_ms(),
                )
                .map(|admission| (admission, Vec::new()))
        };
        let (admission, restart_events) = match outcome {
            Ok(admission) => admission,
            Err(error) => {
                let discard = request.backup && !store.is_write_faulted();
                drop(lease);
                drop(store);
                drop(mode_change);
                if discard
                    && let Err(cleanup) = crate::update_backup::discard_update_backup(
                        &self.inner.data_root,
                        &request.id,
                    )
                {
                    return Err(Error::new(
                        error.code,
                        format!("{}; Store backup cleanup failed: {cleanup}", error.message),
                    ));
                }
                return Err(error);
            }
        };
        // A retained preparation receipt proves only the original mutation.
        // Do not report a live fence after expiry, cancellation, or restart.
        if action == ShutdownMode::PrepareRestart
            && !admission.is_new
            && !(self.inner.mode.load(Ordering::SeqCst) == MODE_QUIESCE
                && lease
                    .as_ref()
                    .is_some_and(|lease| lease.holds(&request.id, tokio::time::Instant::now())))
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "the retained restart preparation no longer holds the admission fence; use a new preparation ID",
            ));
        }
        self.publish_locked(&restart_events);
        // Reopening after quiesce re-arms the removal rows it parked. The
        // re-arm runs after the guards below drop: it needs the writer.
        let mut rearm_parked = false;
        if admission.is_new {
            match action {
                ShutdownMode::PrepareRestart => {
                    let prepared = RestartLease::new(request.id.clone(), request.drain_seconds);
                    let expires = prepared.expires;
                    *lease = Some(prepared);
                    self.inner.mode.store(MODE_QUIESCE, Ordering::SeqCst);
                    let router = self.clone();
                    tokio::spawn(async move {
                        router.expire_restart_lease(&request.id, expires).await;
                    });
                }
                ShutdownMode::CancelRestart => {
                    *lease = None;
                    self.inner.mode.store(MODE_OPEN, Ordering::SeqCst);
                    self.signal_launch_wake();
                    self.spawn_update_stop_recovery(request.restart_id);
                    rearm_parked = true;
                }
                ShutdownMode::Restart => {
                    // A definite pre-seal failure leaves native intake live.
                    // Only publish the cutoff when the restart has committed.
                    self.inner
                        .plugin_host
                        .set_planned_restart_cutoff(&request.id);
                    self.inner.shutdown_ready.store(false, Ordering::SeqCst);
                    self.inner.mode.store(MODE_RESTART, Ordering::SeqCst);
                    *lease = None;
                    if let Some(watchdog) = watchdog {
                        let _ = watchdog.send(());
                    }
                }
                _ => unreachable!("ordinary shutdown handled separately"),
            }
        }
        // The guards above are not Send: re-arm detached. The task signals
        // after the re-arm lands, so discovery re-reads past it. A failed
        // re-arm leaves the rows parked for the next save or boot.
        if rearm_parked {
            let router = self.clone();
            tokio::spawn(async move {
                if let Err(error) = router
                    .inner
                    .store
                    .rearm_parked_git_resources(None, eliot_store::GitParkReason::NotAllowed)
                    .await
                {
                    let policy = router.secret_policy_snapshot();
                    let error = error.sanitized(&policy);
                    crate::logging::record(
                        &policy,
                        "resource.rearm_failed",
                        &[("parked", "not_allowed")],
                        Some(&error),
                    );
                }
                router.signal_progress();
            });
        }
        self.signal_progress();
        RpcReply::from_stored(admission.result)
    }

    async fn expire_restart_lease(&self, id: &str, mut expires: tokio::time::Instant) {
        enum ExpiryStep {
            Return,
            Wait(tokio::time::Instant),
            Expired(Option<Error>),
        }
        loop {
            tokio::time::sleep_until(expires).await;
            // The lease and admission guards never cross an await: the
            // guarded section computes one step and drops them first.
            let step = {
                let (mut store, mode_change) = self.inner.store.mode_change().await;
                let mut current = self.inner.restart_lease.lock_recover();
                let step = if self.inner.mode.load(Ordering::SeqCst) != MODE_QUIESCE {
                    ExpiryStep::Return
                } else if let Some(lease) = current.as_ref().filter(|lease| lease.id == id) {
                    if lease.active(tokio::time::Instant::now()) {
                        ExpiryStep::Wait(lease.expires)
                    } else {
                        let unpark_error = if lease.lossless {
                            match store.expire_parked_restart(id, now_ms()) {
                                Ok(change) => {
                                    self.publish_locked(&change.events);
                                    change.value
                                }
                                Err(error) => Some(error),
                            }
                        } else {
                            None
                        };
                        *current = None;
                        self.inner.mode.store(MODE_OPEN, Ordering::SeqCst);
                        ExpiryStep::Expired(unpark_error)
                    }
                } else {
                    ExpiryStep::Return
                };
                drop(current);
                drop(store);
                drop(mode_change);
                step
            };
            let unpark_error = match step {
                ExpiryStep::Return => return,
                ExpiryStep::Wait(next) => {
                    expires = next;
                    continue;
                }
                ExpiryStep::Expired(unpark_error) => unpark_error,
            };
            // The expired lease restores open mode: re-arm the rows quiesce
            // parked. A failed re-arm only logs; they stay parked.
            if let Err(error) = self
                .inner
                .store
                .rearm_parked_git_resources(None, eliot_store::GitParkReason::NotAllowed)
                .await
            {
                let policy = self.secret_policy_snapshot();
                let error = error.sanitized(&policy);
                crate::logging::record(
                    &policy,
                    "resource.rearm_failed",
                    &[("parked", "not_allowed")],
                    Some(&error),
                );
            }
            self.signal_launch_wake();
            self.signal_progress();
            if let Some(error) = unpark_error {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.restart_lease_expired",
                    &[("command_id", id)],
                    Some(&error),
                );
            }
            self.spawn_update_stop_recovery(Some(id.to_owned()));
            return;
        }
    }

    pub(super) fn spawn_update_stop_recovery(&self, restart_id: Option<String>) {
        let router = self.clone();
        tokio::spawn(async move {
            router.recover_update_stops(restart_id.as_deref()).await;
        });
    }

    /// A committed or cancelled update owns its exact admitted Stops across
    /// daemon boot and a lost updater reply. Ordinary Stops stay out of recovery.
    async fn recover_update_stops(&self, restart_id: Option<&str>) {
        if let Err(error) = self.continue_update_stops(restart_id).await {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.update_stop_recovery_failed",
                &[],
                Some(&error),
            );
        }
    }

    async fn continue_update_stops(&self, restart_id: Option<&str>) -> Result<()> {
        if crate::config::load_daemon_config(&self.inner.data_root)?.on_restart == OnRestart::Hold {
            return Ok(());
        }
        let mut workers = tokio::task::JoinSet::new();
        let scan = self.scan_update_stops(restart_id, &mut workers).await;
        let mut failure = scan.err();
        while let Some(result) = workers.join_next().await {
            if let Err(error) = result.unwrap_or_else(|error| {
                Err(crate::maintenance::maintenance_join_error(
                    "update Stop",
                    &error,
                ))
            }) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn scan_update_stops(
        &self,
        restart_id: Option<&str>,
        workers: &mut tokio::task::JoinSet<Result<()>>,
    ) -> Result<()> {
        let mut cursor = None;
        let mut order = recovery::ResumeOrder::default();
        loop {
            let page = self.inner.store.read(|snapshot| {
                snapshot.settled_update_stops(restart_id, cursor, STATUS_BLOCKER_MAX)
            })?;
            let Some((last, _)) = page.last() else {
                return Ok(());
            };
            cursor = Some(*last);
            for ((depth, _), stop) in page {
                let agent = stop.target.as_deref().ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "update Stop target is missing")
                })?;
                let generation = stop
                    .expected_generation
                    .or(stop.generation)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "update Stop generation is missing",
                        )
                    })?;
                let (parents, done) = order.register(self, agent, generation, depth).await?;
                let router = self.clone();
                workers.spawn(async move {
                    let ready = recovery::ResumeOrder::ready(parents).await;
                    let resumed = router.continue_update_stop(&stop, ready).await?;
                    done.send_replace(resumed);
                    Ok(())
                });
            }
        }
    }

    async fn continue_update_stop(&self, stop: &Command, parent_ready: bool) -> Result<bool> {
        let (Some(agent), Some(generation)) = (stop.target.as_deref(), stop.expected_generation)
        else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "update Stop scope is missing",
            ));
        };
        let resume_id = stop.args[eliot_core::UPDATE_STOP_RESUME_ARG]
            .as_str()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "update Resume id is missing"))?;
        let mut changed = self.progress_receiver();
        let readback_wait = Duration::from_secs(120);
        let result = async {
            if !parent_ready {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "the interrupted parent still needs recovery",
                ));
            }
            let should_resume = tokio::time::timeout(readback_wait, async {
                loop {
                    let (current, receipt) = {
                        let store = self.inner.store.readers().snapshot()?;
                        (store.get_agent(agent)?, store.get_command(&stop.id)?)
                    };
                    if current
                        .is_none_or(|current| current.generation != generation || current.archived)
                    {
                        return Ok(false);
                    }
                    let receipt = receipt.ok_or_else(|| {
                        Error::new(
                            ErrorCode::NotFound,
                            "original update Stop receipt is unavailable",
                        )
                    })?;
                    match receipt.state {
                        CommandState::Applied => return Ok(true),
                        CommandState::Rejected | CommandState::Cancelled => return Ok(false),
                        CommandState::Failed => {
                            return Err(Error::new(
                                ErrorCode::BadState,
                                "original update Stop failed",
                            ));
                        }
                        _ => changed.changed().await.map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "update Stop readback closed")
                        })?,
                    }
                }
            })
            .await
            .map_err(|_| {
                Error::new(ErrorCode::Unknown, "the original update Stop is unresolved")
            })??;
            if !should_resume {
                return Ok(());
            }
            tokio::time::timeout(readback_wait, async {
                let mut receipt = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.get_command(resume_id))?;
                // An older daemon may have admitted this ID with a text continuation.
                if receipt.is_none() {
                    let mut resume = SubmitCommand::new(resume_id, "resume");
                    resume.target = Some(agent.to_owned());
                    resume.expected_generation = Some(generation);
                    resume.args = json!({(eliot_core::CONTINUE_FROM_STOP_ARG): stop.id});
                    let params = serde_json::to_value(resume).map_err(|_| {
                        Error::new(ErrorCode::Internal, "cannot encode update Resume")
                    })?;
                    let submitted =
                        Box::pin(self.submit(&params, &Principal::Owner, "daemon.update_recovery"))
                            .await;
                    receipt = self
                        .inner
                        .store
                        .read(|snapshot| snapshot.get_command(resume_id))?;
                    if receipt.is_none() {
                        submitted?;
                    }
                }
                loop {
                    let command = receipt.ok_or_else(|| {
                        Error::new(ErrorCode::NotFound, "update Resume receipt is unavailable")
                    })?;
                    if command.verb != "resume"
                        || command.principal != "owner"
                        || command.target.as_deref() != Some(agent)
                        || command.expected_generation != Some(generation)
                    {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "update Resume receipt binding changed",
                        ));
                    }
                    match command.state {
                        CommandState::Applied => return Ok(()),
                        state if state.is_terminal() => {
                            return Err(Error::new(
                                ErrorCode::ResumeRejected,
                                "update Resume did not apply",
                            ));
                        }
                        _ => changed.changed().await.map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "update Resume readback closed")
                        })?,
                    }
                    receipt = self
                        .inner
                        .store
                        .read(|snapshot| snapshot.get_command(resume_id))?;
                }
            })
            .await
            .map_err(|_| Error::new(ErrorCode::Unknown, "the update Resume is unresolved"))?
        }
        .await;
        let error = match result {
            Ok(()) => {
                self.inner
                    .store
                    .sync_update_stop_wait(&stop.id, None)
                    .await?;
                return Ok(true);
            }
            Err(error) => error,
        };
        let wait = eliot_core::api::OwnerWait {
            reason: format!("Update could not restore {agent} generation {generation}"),
            next_step: format!(
                "Read the original Stop {} and its custody proof ({}) before continuing.",
                stop.id,
                error.code.as_str()
            ),
            next_at_ms: None,
            owner_action: Some(format!(
                "Run swarm cmd show {}. Preserve the original Runtime and its journal while the outcome is unknown. After Stop is proven, inspect Resume {resume_id} before resuming {agent}.",
                stop.id
            )),
        };
        self.inner
            .store
            .sync_update_stop_wait(&stop.id, Some(&wait))
            .await?;
        Ok(false)
    }

    pub(super) fn mode_name(&self) -> &'static str {
        match self.inner.mode.load(Ordering::SeqCst) {
            MODE_QUIESCE => "quiescing",
            MODE_RESTART => "restarting",
            MODE_DRAIN => "draining",
            MODE_FORCE => "forcing",
            _ => "open",
        }
    }
}

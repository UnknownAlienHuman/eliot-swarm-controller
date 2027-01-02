use super::*;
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
        for c in s.queued_inputs()? {
            let target = c.agent.unwrap_or_default();
            work.names
                .push(format!("Queued {} · {target} · {}", c.verb, c.id));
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
        // Live Task execution is represented by its Agent row and is already
        // included in the ordinary Agent stop list above. Only Task-owned
        // publication/check work remains a separate shutdown concern here.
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
        reply.draining = mode != MODE_OPEN;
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
            Some((pid, _)) if windows.peers.len() > 1 => {
                windows.peers.remove(&pid);
            }
            Some((pid, _)) if !windows.peers.contains_key(&pid) => (),
            None if !windows.peers.is_empty() => (),
            _ => {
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

impl Router {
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
        self.inner.supervisor_restart.get().is_some()
    }

    pub(crate) async fn should_exit(&self) -> Result<bool> {
        match self.inner.mode.load(Ordering::SeqCst) {
            MODE_FORCE => Ok(self.inner.shutdown_ready.load(Ordering::SeqCst)),
            MODE_DRAIN if self.inner.shutdown_ready.load(Ordering::SeqCst) => {
                // The exit gate repeats the bounded status checks so a
                // blocker omitted from the response cannot end the drain.
                Ok(!self.drain_work(false)?.active && self.status_blockers().await?.is_empty())
            }
            _ => Ok(false),
        }
    }

    pub(crate) async fn force_owned_processes(&self) {
        self.inner.mode.fetch_max(MODE_FORCE, Ordering::SeqCst);
        self.inner.operation_cancellation.send_replace(true);
        self.inner.workspaces.stop_all(true).await;
        self.inner.plugin_host.force_all().await;
        #[cfg(target_os = "linux")]
        if std::env::var_os("ELIOT_CONTAINER_SUPERVISOR").is_some()
            && let Some(attempt) = self.inner.supervisor_restart.get()
            && let Err(error) =
                crate::platform::unix::supervisor::commit_update(&self.inner.data_root, attempt)
                    .await
        {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.container_update_handoff_failed",
                &[],
                Some(&error),
            );
        }
    }

    pub(crate) fn background_admission_open(&self) -> bool {
        self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN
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
        let force = mode != ShutdownMode::Drain;
        let id = request.id.to_owned();
        // Drain is a pure read-side report: no effects run before the
        // shutdown-ID claim, so an exact retry replays the retained reply
        // with no duplicate effects to guard.
        let result = if force {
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
            let payload = json!({"mode": mode.as_str()});
            let write = match store.write(|s, now| {
                s.record_write(
                    &id,
                    &principal_name(principal),
                    "daemon.shutdown",
                    &payload,
                    &result,
                    now,
                )
            }) {
                Ok(write) => Some(write.result),
                Err(_error) if force && store.is_write_faulted() => None,
                Err(error) => return Err(error),
            };
            // Command and trigger admissions share the mode fence until
            // their final check and mutation have completed.
            if mode == ShutdownMode::Restart {
                let _ = self.inner.supervisor_restart.set(id);
            }
            self.inner.mode.fetch_max(
                if force { MODE_FORCE } else { MODE_DRAIN },
                Ordering::SeqCst,
            );
            self.inner.shutdown_ready.store(false, Ordering::SeqCst);
            if force {
                self.inner.workspaces.close_startup_admission();
                self.inner.plugin_host.close_startup_admission();
                self.inner.operation_cancellation.send_replace(true);
            }
            write
        };
        // The Owner asked: a desktop must not start this daemon again
        // on its own (a crash leaves no marker and is restarted).
        if mode != ShutdownMode::Restart
            && let Err(error) = crate::platform::data_dir::mark_owner_stop(&self.inner.data_root)
        {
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
                mode,
                blockers: None,
                drain: None,
                store_write_faulted: Some(true),
            }),
        };
        self.inner.plugin_host.close_discovery_admission();
        self.signal_progress();
        RpcReply::encode_internal(response?, "shutdown result could not be encoded")
    }

    pub(super) fn mode_name(&self) -> &'static str {
        match self.inner.mode.load(Ordering::SeqCst) {
            MODE_DRAIN => "draining",
            MODE_FORCE => "forcing",
            _ => "open",
        }
    }
}

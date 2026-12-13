use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionPhase {
    Ready,
    Unknown,
    ReplacingTransport,
    Stopped,
}

pub(super) struct AgentSession {
    pub(super) agent_id: String,
    pub(super) generation: i64,
    pub(super) start_command_id: String,
    pub(super) phase: SessionPhase,
    pub(super) thread_id: Option<String>,
    pub(super) native_scope: String,
    /// Native-selected model id (requested or the `isDefault` native
    /// default): what thread and turn wire fields actually carry. The
    /// requested value (present or absent) is reported once in the start
    /// result; the effective value is this selection plus native readback.
    pub(super) selected_model: String,
    /// Pinned reasoning effort, or `None` when the profile omitted it and
    /// the native/provider default is preserved by omitting the wire field.
    pub(super) selected_effort: Option<String>,
    pub(super) cyber_access_program: Option<CyberAccessProgram>,
    /// Actual native readback effort from thread start/resume. Used only to
    /// preserve the native selection through the full collaboration-settings
    /// replacement when the profile effort is omitted; `requested` stays
    /// absent and the normal turn `effort` field stays omitted.
    pub(super) native_effort: Option<String>,
    pub(super) collaboration_mode: Option<NativeCollaborationModeKind>,
    pub(super) secrets: Vec<String>,
    pub(super) native: NativeProcess,
    pub(super) native_client: NativeClient,
    pub(super) launch: NativeLaunch,
    pub(super) principal: Option<CodexPrincipal>,
    pub(super) restart: Option<Box<AgentRestart>>,
    pub(super) events: EventHandle,
    pub(super) deadlines: Option<AgentDeadlineGuard>,
    pub(super) current_turn: Option<(String, String)>,
    pub(super) stop_command_id: Option<String>,
}

pub(super) struct AgentRestart {
    pub(super) params: AgentStartParams,
    pub(super) plan: ValidatedStartPlan,
}

pub(super) struct AgentDeadlineGuard {
    pub(super) activity: watch::Sender<events::AgentDeadlineActivity>,
    pub(super) dispatch_closed: watch::Receiver<bool>,
    pub(super) worker: JoinHandle<Result<()>>,
}

impl Drop for AgentDeadlineGuard {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl AgentDeadlineGuard {
    pub(super) fn begin_turn(&self, command_id: &str) -> Result<()> {
        if *self.dispatch_closed.borrow() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Agent Runtime deadline closed dispatch",
            ));
        }
        if self.activity.send_if_modified(|activity| {
            if !matches!(activity, events::AgentDeadlineActivity::Idle) {
                return false;
            }
            *activity = events::AgentDeadlineActivity::Pending {
                command_id: command_id.to_owned(),
            };
            true
        }) {
            Ok(())
        } else {
            Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Codex Agent has an unresolved native turn",
            ))
        }
    }

    pub(super) fn refuse_turn(&self, command_id: &str) {
        self.activity.send_if_modified(|activity| {
            if matches!(activity, events::AgentDeadlineActivity::Pending { command_id: pending, .. } if pending == command_id) {
                *activity = events::AgentDeadlineActivity::Idle;
                true
            } else {
                false
            }
        });
    }

    pub(super) fn bind_turn(&self, command_id: &str, turn_id: &str) {
        self.activity.send_if_modified(|activity| {
            let events::AgentDeadlineActivity::Pending {
                command_id: pending,
            } = activity
            else {
                return false;
            };
            if pending != command_id {
                return false;
            }
            *activity = events::AgentDeadlineActivity::Turn {
                turn_id: turn_id.to_owned(),
            };
            true
        });
    }
}

pub(super) async fn drain_agent_runtime(session: &mut AgentSession) -> Result<()> {
    eliot_plugin::native_lifecycle::drain_native_exit(&mut session.native.transport, async {
        session.events.drain_native().await?;
        session.events.close().await;
        Ok(())
    })
    .await
}

pub(super) async fn retire_agent_runtime(session: &mut AgentSession) -> Result<()> {
    session
        .native
        .terminate(true, Instant::now() + RPC_TIMEOUT)
        .await?;
    drain_agent_runtime(session).await
}

pub(super) fn runtime_deadline_left(
    started: events::TaskClock,
    now: events::TaskClock,
    limit_ms: u64,
) -> Result<u64> {
    let elapsed = events::task_active_elapsed_ms(started, now)
        .ok_or_else(|| Error::new(ErrorCode::Unknown, "Active Runtime clock regressed"))?;
    Ok(limit_ms.saturating_sub(elapsed))
}

async fn watch_agent_runtime(
    limits: RuntimeDeadlines,
    start_op_id: String,
    journal: eliot_plugin::peer::journal::Journal,
    mut activity: watch::Receiver<events::AgentDeadlineActivity>,
    mut daemon: watch::Receiver<Option<PeerClient>>,
    dispatch_closed: &watch::Sender<bool>,
) -> Result<()> {
    use events::AgentDeadlineActivity::Idle;

    let mut lost_at = None;
    let mut daemon_expired = false;
    let mut retirement_planned = false;
    loop {
        let now = events::task_clock_now()?;
        let current = activity.borrow_and_update().clone();
        let connected = daemon.borrow_and_update().is_some();
        if !connected && lost_at.is_none() {
            lost_at = Some(now);
        }
        let mut daemon_wait = lost_at
            .map(|at| runtime_deadline_left(at, now, limits.daemon_loss_ms))
            .transpose()?;
        if daemon_wait == Some(0) {
            daemon_expired = true;
            dispatch_closed.send_replace(true);
        } else if connected && !daemon_expired {
            lost_at = None;
            daemon_wait = None;
        }
        if daemon_expired && matches!(current, Idle) {
            if !retirement_planned {
                record_agent_runtime_intent(
                    &journal,
                    &start_op_id,
                    "runtime.deadline.daemon_loss",
                    &json!({}),
                )
                .await?;
                retirement_planned = true;
            }
            if matches!(&*activity.borrow(), Idle) {
                return Ok(());
            }
            continue;
        }
        let wait = daemon_wait.filter(|_| !daemon_expired);
        let wake = wait
            .map(|remaining| {
                Instant::now()
                    .checked_add(Duration::from_millis(remaining))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Invalid,
                            "Agent Runtime daemon-loss bound is outside the local timer range",
                        )
                    })
            })
            .transpose()?;
        tokio::select! {
            changed = activity.changed() => changed.map_err(|_| Error::new(ErrorCode::Unknown, "Codex Agent activity source closed"))?,
            changed = daemon.changed(), if !daemon_expired => changed.map_err(runtime_connection_closed)?,
            () = eliot_plugin::retry::wait_until(wake) => {},
        }
    }
}

async fn record_agent_runtime_intent(
    journal: &eliot_plugin::peer::journal::Journal,
    op_id: &str,
    method: &str,
    params: &Value,
) -> Result<()> {
    tokio::time::timeout(
        RPC_TIMEOUT,
        journal.begin(op_id.to_owned(), None, method, params),
    )
    .await
    .map_err(|_| {
        Error::new(
            ErrorCode::PlatformIo,
            "Codex Agent could not establish a durable deadline intent",
        )
    })?
}

pub(super) fn runtime_connection_closed(_: watch::error::RecvError) -> Error {
    Error::new(
        ErrorCode::TransportClosed,
        "Codex daemon connection monitor closed",
    )
}

impl CodexPlugin {
    pub(super) async fn start_agent_runtime_monitor(
        &self,
        params: &AgentStartParams,
        retained: Option<eliot_plugin::peer::journal::Journal>,
    ) -> Result<Option<AgentDeadlineGuard>> {
        let Some(limits) = params.deadlines else {
            return Ok(None);
        };
        let journal = match retained {
            Some(journal) => journal,
            None => self.open_agent_runtime_journal(params).await?,
        };
        let daemon = self.daemon_peer.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::TransportClosed,
                "Codex daemon connection monitor is missing",
            )
        })?;
        let (activity, observed) = watch::channel(events::AgentDeadlineActivity::Idle);
        let (closed, dispatch_closed) = watch::channel(false);
        let start_op_id = params.command_id.clone();
        let worker = tokio::spawn(async move {
            let result =
                watch_agent_runtime(limits, start_op_id, journal, observed, daemon, &closed).await;
            closed.send_replace(true);
            result
        });
        Ok(Some(AgentDeadlineGuard {
            activity,
            dispatch_closed,
            worker,
        }))
    }

    pub(super) async fn open_agent_runtime_journal(
        &self,
        params: &AgentStartParams,
    ) -> Result<eliot_plugin::peer::journal::Journal> {
        let root = self
            .initialized
            .as_ref()
            .and_then(|value| value.journal_root.as_deref())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex Agent deadline journal root is missing",
                )
            })?;
        let binding = eliot_plugin::peer::journal::Binding {
            scope: eliot_core::ExecutionScope::AgentGeneration {
                agent_id: params.agent_id.clone(),
                generation: params.generation,
            },
            start_op_id: params.command_id.clone(),
            start_rev: None,
        };
        eliot_plugin::peer::journal::Journal::open(binding.path(root)?, binding, false)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Codex Agent deadline journal is missing",
                )
            })
    }

    pub(super) async fn snapshot(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentSnapshotParams = decode(raw, "Codex agent.snapshot params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "Codex Agent session is not retained")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        if session.stop_command_id.as_deref() == Some(params.command_id.as_str())
            && session.phase == SessionPhase::Stopped
            && params.turn_id.is_none()
        {
            let event_status = session.events.status();
            let native_ref = session
                .thread_id
                .clone()
                .or_else(|| event_status.thread_id.clone());
            return Ok(json!({
                "agent_id": params.agent_id,
                "generation": params.generation,
                "command_id": params.command_id,
                "state": "stopped",
                "native_scope": session.native_scope,
                "native_ref": native_ref,
                "active_turn": null,
                "last_turn": event_status.last_turn,
                "batch_unknown": event_status.batch_unknown,
                "source_unknown": event_status.source_unknown,
                "unbound_warnings_dropped": event_status.unbound_warnings_dropped,
                "malformed_warnings_dropped": event_status.malformed_warnings_dropped,
            }));
        }
        let event_status = session.events.status();
        // The daemon binds an explicit requested turn in Store. If the
        // association acknowledgement was lost, the adapter can still
        // translate its one current native turn for the exact command.
        let turn_id = params.turn_id.clone().or_else(|| {
            session
                .current_turn
                .as_ref()
                .filter(|(command, _)| command == &params.command_id)
                .map(|(_, turn)| turn.clone())
        });
        if turn_id.is_none()
            && session.start_command_id != params.command_id
            && session.stop_command_id.as_deref() != Some(params.command_id.as_str())
        {
            return unknown_snapshot(&params, "Codex command identity is not retained");
        }
        if session.phase == SessionPhase::Stopped {
            return unknown_snapshot(
                &params,
                "Codex native process is stopped; native readback is unavailable",
            );
        }
        let Some(thread_id) = session
            .thread_id
            .as_deref()
            .or(event_status.thread_id.as_deref())
        else {
            return unknown_snapshot(&params, "Codex thread identity was not acknowledged");
        };
        let thread = match read_owned_thread(&session.native_client, thread_id).await {
            Ok(thread) => thread,
            Err(_) => {
                return unknown_snapshot(
                    &params,
                    "Codex thread/read did not prove the exact owned thread",
                );
            }
        };
        let native_state = thread_state(&thread);
        let last_turn = if let Some(turn_id) = turn_id.as_deref() {
            match read_owned_turn(
                &session.native_client,
                thread_id,
                turn_id,
                &params.command_id,
                &session.secrets,
            )
            .await
            {
                Ok(Some(facts)) => Some(facts),
                _ => {
                    return unknown_snapshot(
                        &params,
                        "Codex readback did not prove the exact requested turn",
                    );
                }
            }
        } else {
            None
        };
        let result_known = last_turn
            .as_ref()
            .is_some_and(|turn| turn.final_text.is_some());
        // This is a fresh, read-only native proof for the exact binding. The
        // daemon may use the marker as evidence provenance; it is never a
        // settlement signal and carries no retained plugin projection.
        let turn_evidence = last_turn.as_ref().map(|turn| {
            if turn.terminal && turn.provider_response_withheld_fact.is_none() {
                "thread/read+thread/turns/list+thread/items/list"
            } else {
                "thread/read+thread/turns/list"
            }
        });
        Ok(json!({
            "agent_id": params.agent_id,
            "generation": params.generation,
            "command_id": params.command_id,
            "state": native_state,
            "native_scope": session.native_scope,
            "native_ref": thread_id,
            "active_turn": last_turn.as_ref().filter(|turn| !turn.terminal).map(|turn| turn.turn_id.clone()),
            "last_turn": last_turn,
            "batch_unknown": event_status.batch_unknown,
            "source_unknown": event_status.source_unknown,
            "unbound_warnings_dropped": event_status.unbound_warnings_dropped,
            "malformed_warnings_dropped": event_status.malformed_warnings_dropped,
            "result_known": result_known,
            "turn_evidence": turn_evidence,
        }))
    }

    pub(super) async fn stop(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentStopParams = decode(raw, "Codex agent.stop params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "Codex Agent session is not retained")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        // Latch once before native I/O. The router owns interrupt/wait and
        // daemon force custody; this adapter only performs the graceful
        // native close and verifies the event/source drain.
        if begin_stop(
            &mut session.stop_command_id,
            session.phase == SessionPhase::Stopped,
            &params.command_id,
            "Codex",
        )? {
            return Ok(json!({"state": "applied"}));
        }
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::Unknown, "stop lost its retained native session")
        })?;
        terminate_session(session, false).await?;
        Ok(json!({"state": "applied"}))
    }

    pub(super) async fn shutdown(&mut self, raw: &Value) -> Result<Value> {
        let stop = if let Some(session) = &self.task_session {
            let scope: CommandScope =
                decode(raw, "Codex Task shutdown requires the original Stop scope")?;
            scope.validate()?;
            validate_task_owner_scope(&session.start_scope, &scope)?;
            Some(scope)
        } else {
            None
        };
        self.shutdown_all(stop.as_ref(), false).await
    }

    pub(super) async fn shutdown_all(
        &mut self,
        stop: Option<&CommandScope>,
        best_effort: bool,
    ) -> Result<Value> {
        if let Some(session) = self.task_session.as_mut() {
            if let Some(stop) = stop
                && let Err(error) = session.settle_turn_for_shutdown(stop).await
            {
                // A hung or unacknowledged turn must not keep the native
                // process alive past shutdown: escalate to a forceful
                // terminate, but keep single-writer custody unless the
                // process death is confirmed.
                let until = Instant::now() + RPC_TIMEOUT;
                if session.terminate_native(true, until).await.is_ok() {
                    self.task_session = None;
                }
                return Err(error);
            }
            let until = Instant::now() + RPC_TIMEOUT;
            let result = session.terminate_native(best_effort, until).await;
            if !best_effort {
                result.map_err(|error| {
                    Error::new(
                        error.code,
                        "Codex Task native process or output did not settle during shutdown",
                    )
                })?;
                if let Some(actor) = session.event_actor.as_mut() {
                    let drained = tokio::time::timeout_at(until, wait_task_events(Some(actor)))
                        .await
                        .map_err(|_| {
                            Error::new(ErrorCode::Unknown, "Task fact source did not drain")
                        })?;
                    session.event_actor = None;
                    drained.map_err(|error| {
                        Error::new(error.code, "Codex Task fact source failed during shutdown")
                    })?;
                }
            }
            self.task_session = None;
        }
        eliot_plugin::session::shutdown_session(
            self.session.as_mut(),
            best_effort,
            async |session: &mut AgentSession| {
                if session.phase == SessionPhase::Stopped {
                    Ok(())
                } else {
                    terminate_session(session, true).await
                }
            },
            async |session: &mut AgentSession| {
                session.events.close().await;
            },
        )
        .await
    }
}

async fn terminate_session(session: &mut AgentSession, force: bool) -> Result<()> {
    let events = &session.events;
    let native = &mut session.native;
    let begin = events.begin_stop();
    let native_result = async move {
        let process_deadline = Instant::now() + RPC_TIMEOUT;
        let process_exit = if force {
            // Startup/plugin-shutdown cleanup retains its separate forceful path.
            native.terminate(true, process_deadline).await
        } else {
            // Agent stop must never escalate to a child kill; daemon Job custody
            // owns force termination after this graceful close is unresolved.
            native
                .transport
                .close_gracefully(process_deadline, true)
                .await
        };
        let drained = native
            .await_output_drained(Instant::now() + RPC_TIMEOUT)
            .await;
        (process_exit, drained)
    };
    let end = events.end_stop();
    let result =
        eliot_plugin::session::stop_owned_session("Codex", None, begin, native_result, end).await;
    session.phase = if result.is_ok() {
        SessionPhase::Stopped
    } else {
        SessionPhase::Unknown
    };
    result
}

async fn discard_unstarted(session: &mut AgentSession) {
    session.events.close().await;
    session.phase = match session
        .native
        .terminate(true, Instant::now() + RPC_TIMEOUT)
        .await
    {
        Ok(_) => SessionPhase::Stopped,
        Err(_) => SessionPhase::Unknown,
    };
}

pub(super) async fn discard_failed_start(session: &mut AgentSession, error: Error) -> Error {
    discard_unstarted(session).await;
    session.native_client.diagnostic_error(error)
}

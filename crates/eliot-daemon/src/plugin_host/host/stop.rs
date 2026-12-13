use super::*;

#[derive(Clone, Copy)]
pub(super) struct StopDeadlines {
    pub(super) queued_until: Instant,
    pub(super) rpc_until: Instant,
    pub(super) custody_until: Instant,
    pub(super) source_until: Instant,
    reply_until: Instant,
}

impl StopDeadlines {
    pub(super) fn new(now: Instant) -> Self {
        let queued_until = now + RPC_DEADLINE;
        // agent.stop + shutdown. The router has already waited for the turn.
        let rpc_until = queued_until + RPC_DEADLINE + RPC_DEADLINE;
        // close_input, then two attempts, each with leader and family waits.
        let custody_until = rpc_until + STOP_GRACE + (STOP_GRACE + STOP_GRACE) * 2;
        // Callback drain/abort-join and one bounded Store settlement.
        let source_until = custody_until + STOP_GRACE + RPC_GRACE + RPC_DEADLINE;
        let reply_until = source_until + RPC_GRACE;
        Self {
            queued_until,
            rpc_until,
            custody_until,
            source_until,
            reply_until,
        }
    }

    pub(super) fn rpc_deadline(self, budget: Duration) -> Instant {
        self.rpc_deadline_at(Instant::now(), budget)
    }

    fn rpc_deadline_at(self, now: Instant, budget: Duration) -> Instant {
        (now + budget).min(self.rpc_until)
    }
}

/// Read back the independent process-custody and native-source facts that
/// make a stop applied. Allow one final Store read after the sampling budget
/// so lock contention at the deadline cannot hide already committed proof.
pub(super) async fn wait_for_stop_exit_proof(
    state: &Weak<HostState>,
    agent: &Agent,
    until: Instant,
) -> Result<OwnedExitProof> {
    let state = state.upgrade().ok_or_else(|| {
        Error::new(
            ErrorCode::Unknown,
            "plugin host is unavailable for stop proof",
        )
    })?;
    let read_until = until + RPC_GRACE;
    let last = loop {
        let proof = timeout_at(read_until, state.store.lock())
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "final stop proof Store readback timed out",
                )
            })?
            .owned_exit_proof(&agent.id, agent.generation)
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!("stop proof readback failed: {}", error.message),
                )
            })?;
        if proof.is_complete() {
            return Ok(proof);
        }
        #[cfg(windows)]
        if proof.process_custody_exited
            && !proof.native_source_drained
            && settle_orphaned_source_reader(&state, agent, until).await
        {
            continue;
        }
        if Instant::now() >= until {
            break proof;
        }
        if !proof.process_custody_exited {
            #[cfg(windows)]
            if matches!(
                timeout_at(until, state.monitoring.close_exited_generation_job(agent)).await,
                Ok(Ok(true))
            ) {
                continue;
            }
            // A single sampling failure does not invalidate independent
            // proof from the OS observer or the host's final sample.
            let _ = timeout_at(until, state.monitoring.sample_generation(agent)).await;
        }
        tokio::time::sleep_until((Instant::now() + Duration::from_millis(50)).min(until)).await;
    };
    Err(Error::new(
        ErrorCode::Unknown,
        format!(
            "stop proof deadline elapsed: {}",
            last.missing_reason()
                .unwrap_or("process/source proof is incomplete"),
        ),
    ))
}

/// The observed loss evidence deferred while a force command settles: the
/// truthful cause with its process exit status and stderr tail together.
/// Retention is first-writer-wins so an independently observed root exit is
/// never overwritten by a later planned force-stop label.
pub(super) struct DeferredLoss {
    pub(super) reason: &'static str,
    pub(super) evidence: AgentLossEvidence,
}

/// Own loss suppression until the force command's Store settlement commits.
/// Actor teardown may finish first, so retain its proven loss for cancellation.
pub(crate) struct ForceStopGuard {
    state: Weak<HostState>,
    key: AgentKey,
    deferred_loss: Arc<Mutex<Option<DeferredLoss>>>,
    committed: bool,
}

impl ForceStopGuard {
    // Caller holds the Store lock, also used by mark_lost_state.
    #[cfg(windows)]
    fn new(state: &Arc<HostState>, key: AgentKey, _reason: &'static str) -> Result<Self> {
        let deferred_loss = Arc::new(Mutex::new(None));
        let mut planned = state.planned_stops.lock_recover();
        if planned.contains_key(&key) {
            return Err(Error::new(
                ErrorCode::Unknown,
                "force-stop is already settling",
            ));
        }
        planned.insert(key.clone(), Arc::clone(&deferred_loss));
        Ok(Self {
            state: Arc::downgrade(state),
            key,
            deferred_loss,
            committed: false,
        })
    }

    pub(crate) fn finish(mut self) {
        self.committed = true;
    }
}

impl Drop for ForceStopGuard {
    fn drop(&mut self) {
        let Some(state) = self.state.upgrade() else {
            return;
        };
        // Clear synchronously even when the enclosing future is cancelled.
        // Only this attempt owns the entry; actor cleanup must not remove it.
        state.planned_stops.lock_recover().remove(&self.key);
        let deferred = self.deferred_loss.lock_recover().take();
        // Replay the retained observation, never the planned force-stop label:
        // a force-stop that fails or is cancelled without any observed exit
        // leaves no loss behind, and an independently observed root exit keeps
        // its own cause, exit status and stderr tail.
        if !self.committed
            && let Some(deferred) = deferred
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let key = self.key.clone();
            runtime.spawn(async move {
                mark_lost_state_with_exit(
                    &Arc::downgrade(&state),
                    &key,
                    deferred.reason,
                    deferred.evidence,
                )
                .await;
            });
        }
        // Without a runtime, the persisted exit/drain facts remain available
        // to restart reconciliation; Drop must not panic trying to spawn.
    }
}

impl PluginHost {
    pub(crate) fn stop_reply_budget() -> Duration {
        let now = Instant::now();
        StopDeadlines::new(now).reply_until.duration_since(now) + RPC_GRACE
    }

    pub(crate) async fn stop(
        &self,
        agent: &Agent,
        command: Command,
        force: bool,
    ) -> Result<(Value, Option<ForceStopGuard>)> {
        if command.verb != "stop"
            || command.target.as_deref() != Some(agent.id.as_str())
            || command.generation != Some(agent.generation)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "stop does not match the owned Agent generation",
            ));
        }
        let deadlines = StopDeadlines::new(Instant::now());
        #[cfg(windows)]
        if force {
            let until = Instant::now() + RPC_DEADLINE + STOP_GRACE + RPC_GRACE;
            return timeout_at(
                until + RPC_GRACE,
                self.force_stop_generation(agent, &command, until),
            )
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "force-stop custody settlement timed out",
                )
            })?;
        }
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let (sender, stderr, credentials) = match self.sender(&key, "stop") {
            Ok(sender) => sender,
            Err(error) => {
                let mut value = self
                    .reconcile_stop_error(agent, error, deadlines.reply_until)
                    .await?;
                value["stop_basis"] = json!("runtime_already_exited");
                return Ok((value, None));
            }
        };
        let (reply, response) = oneshot::channel();
        if let Err(error) = enqueue_stop(
            &sender,
            RuntimeMessage::Stop {
                command,
                force,
                deadlines,
                reply,
            },
            deadlines.queued_until,
        )
        .await
        {
            let error = diagnose_error(error, &stderr, &credentials);
            let value = self
                .reconcile_stop_error(agent, error, deadlines.reply_until)
                .await?;
            return Ok((value, None));
        }
        let result = match timeout_at(deadlines.reply_until, response).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(Error::new(
                ErrorCode::Unknown,
                "Agent plugin ended before stop custody was settled",
            )),
            Err(_) => Err(Error::new(
                ErrorCode::Unknown,
                "Agent plugin stop exceeded its absolute deadline",
            )),
        };
        match result {
            Ok(mut value) => {
                let proof = wait_for_stop_exit_proof(
                    &Arc::downgrade(&self.state),
                    agent,
                    deadlines.reply_until,
                )
                .await?;
                if let Some(fields) = value.as_object_mut() {
                    fields.insert(
                        "process_custody_exit_proven".to_owned(),
                        Value::Bool(proof.process_custody_exited),
                    );
                    fields.insert(
                        "native_source_drain_proven".to_owned(),
                        Value::Bool(proof.native_source_drained),
                    );
                }
                Ok((value, None))
            }
            Err(error) => {
                let error = diagnose_error(error, &stderr, &credentials);
                self.reconcile_stop_error(agent, error, deadlines.reply_until)
                    .await
                    .map(|value| (value, None))
            }
        }
    }

    async fn reconcile_stop_error(
        &self,
        agent: &Agent,
        native_error: Error,
        until: Instant,
    ) -> Result<Value> {
        // A fenced actor may still be waiting on its family and draining its
        // event task. Keep that work within the original stop deadline.
        let runtime_gone = !self.controls_generation(&agent.id, agent.generation);
        let grace =
            if runtime_gone || matches!(native_error.code.as_str(), "unknown" | "unavailable") {
                STOP_GRACE * 3 + RPC_GRACE
            } else {
                RPC_GRACE
            };
        let proof_until = (Instant::now() + grace).min(until);
        match wait_for_stop_exit_proof(&Arc::downgrade(&self.state), agent, proof_until).await {
            Ok(proof) => Ok(json!({
                "state": "applied",
                "process_custody_exit_proven": proof.process_custody_exited,
                "native_source_drain_proven": proof.native_source_drained,
                "native_session_end_observed": false,
                "native_stop_error_code": native_error.code.as_str(),
                "native_stop_reason": "native_session_end_unobserved",
                "graceful": false,
            })),
            Err(proof_error) => {
                let message = format!("{}; {}", native_error.message, proof_error.message);
                let error = native_error.with_message(message);
                if runtime_gone || !self.controls_generation(&agent.id, agent.generation) {
                    Err(error.with_code(ErrorCode::Unknown))
                } else {
                    Err(error)
                }
            }
        }
    }

    pub(crate) async fn resolve_failed_custody(
        &self,
        request: &eliot_core::api::FailedCustodyResolveRequest,
    ) -> Result<eliot_store::Change<eliot_core::api::FailedCustodyResolveResponse>> {
        // Serialize with owned generation startup until the Store accepts the
        // observed identities. The platform probe never holds the Store.
        let _startup = self.state.startup_gate.lock().await;
        #[cfg(target_os = "linux")]
        let boot_id = crate::platform::unix::host_boot_id()?;
        let mut retry = true;
        loop {
            let snapshot = {
                let store = self.state.store.lock().await;
                if let Some(value) = store.replay_failed_custody_resolution(request)? {
                    return Ok(eliot_store::Change {
                        value,
                        events: Vec::new(),
                    });
                }
                if self.controls_generation(&request.agent, request.generation) {
                    return Err(Error::new(
                        ErrorCode::Busy,
                        "the daemon still controls this generation; stop it first",
                    ));
                }
                let snapshot = store.failed_generation_exit_snapshot(
                    &request.agent,
                    request.generation,
                    #[cfg(target_os = "linux")]
                    &boot_id,
                )?;
                #[cfg(windows)]
                crate::platform::custody::require_local_namespace(
                    &store,
                    snapshot.retained.custody_namespace.as_deref(),
                )?;
                snapshot
            };
            let snapshot = tokio::task::spawn_blocking(move || {
                crate::platform::custody::check_failed_exit_assertion(&snapshot)?;
                Ok::<_, Error>(snapshot)
            })
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unavailable,
                    "failed custody observation did not return",
                )
            })??;
            let result = self.state.store.lock().await.resolve_failed_custody(
                request,
                &snapshot,
                now_ms(),
                #[cfg(windows)]
                crate::platform::custody::recheck_failed_job,
            );
            if retry
                && result
                    .as_ref()
                    .is_err_and(|error| error.code == ErrorCode::ProcessCustodyChanged)
            {
                retry = false;
                continue;
            }
            return result;
        }
    }

    #[cfg(windows)]
    pub(crate) async fn prove_failed_generation_exit(&self, agent: &Agent) -> Result<()> {
        let _startup = self.state.startup_gate.lock().await;
        if self.controls_generation(&agent.id, agent.generation) {
            return Err(Error::new(
                ErrorCode::Busy,
                "the daemon still controls this generation",
            ));
        }
        let snapshot = {
            let store = self.state.store.lock().await;
            let snapshot = store.failed_generation_exit_snapshot(&agent.id, agent.generation)?;
            crate::platform::custody::require_local_namespace(
                &store,
                snapshot.retained.custody_namespace.as_deref(),
            )?;
            snapshot
        };
        if self.detached_runtime_enabled(&agent.harness)
            && let Some(identity) = self.agent_plugin_identity(agent).await?
        {
            let key = AgentKey {
                id: agent.id.clone(),
                generation: agent.generation,
            };
            let namespace = snapshot
                .retained
                .custody_namespace
                .as_deref()
                .unwrap_or_default();
            self.terminate_detached_runtime(
                &key.execution_scope(),
                namespace,
                &key.id,
                key.generation,
                &identity,
                None,
            )
            .await?;
        }
        let snapshot = tokio::task::spawn_blocking(move || {
            let generation = &snapshot.retained;
            if generation.processes_truncated {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "retained process identities exceed the readback bound",
                ));
            }
            let namespace = generation.custody_namespace.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "failed generation has no named Job",
                )
            })?;
            let name = crate::platform::custody::agent_custody_name(
                namespace,
                &generation.agent,
                generation.generation,
            );
            if !crate::platform::windows::named_job_closed(&name)? {
                crate::platform::windows::terminate_named_generation_job(&name)?;
            }
            match crate::platform::restart_custody(generation)? {
                crate::platform::RestartCustody::Closed {
                    orphan_possible: false,
                    ..
                } => Ok(snapshot),
                _ => Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "failed generation Job or retained process is still live",
                )),
            }
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "failed generation Job verification did not return",
            )
        })??;
        let events = self
            .state
            .store
            .lock()
            .await
            .commit_failed_generation_job_exit(
                &snapshot,
                now_ms(),
                crate::platform::custody::recheck_failed_job,
            )?;
        self.state.bus.publish(&events);
        Ok(())
    }

    /// Force is a custody operation, independent of the plugin command queue.
    /// Keep startup serialized through closure so a missing routing entry cannot
    /// race a newly created Job. A fenced actor still drains its source after
    /// the kernel terminates its family; neither EOF nor an absent name alone
    /// permits an Applied result or capacity release.
    #[cfg(windows)]
    async fn force_stop_generation(
        &self,
        agent: &Agent,
        command: &Command,
        until: Instant,
    ) -> Result<(Value, Option<ForceStopGuard>)> {
        let _startup = self.state.startup_gate.lock().await;
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let (namespace, guard) = {
            let store = self.state.store.lock().await;
            let current = store
                .get_agent(&agent.id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "force-stop Agent was not found"))?;
            let retained = store.get_command(&command.id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "force-stop command was not found")
            })?;
            if current.generation != agent.generation
                || current.observe_only
                || retained.verb != "stop"
                || retained.target.as_deref() != Some(agent.id.as_str())
                || retained.generation != Some(agent.generation)
                || eliot_core::StopCommandArgs::retained(&retained.args).force != Some(true)
                || !matches!(
                    retained.state,
                    eliot_core::CommandState::Dispatched | eliot_core::CommandState::Unknown
                )
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "force-stop binding is no longer current",
                ));
            }
            // Source EOF can remove routing before the actor finishes draining.
            // Publish planned exit under the same Store lock used by loss
            // settlement so it cannot turn this stop Unknown in that race.
            let namespace = store
                .generation_custody_namespace(&agent.id, agent.generation)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeNotDispatched,
                        "generation custody namespace was not recorded",
                    )
                })?;
            crate::platform::custody::require_local_namespace(&store, Some(&namespace))?;
            let guard = ForceStopGuard::new(
                &self.state,
                key,
                "daemon_force_exit_without_session_terminal",
            )?;
            (namespace, guard)
        };
        let already_exited = self
            .state
            .monitoring
            .close_exited_generation_job(agent)
            .await?;
        if !already_exited {
            if self.detached_runtime_enabled(&agent.harness)
                && let Some(identity) = self.agent_plugin_identity(agent).await?
            {
                let scope = ExecutionScope::AgentGeneration {
                    agent_id: agent.id.clone(),
                    generation: agent.generation,
                };
                self.terminate_detached_runtime(
                    &scope,
                    &namespace,
                    &agent.id,
                    agent.generation,
                    &identity,
                    None,
                )
                .await?;
            } else {
                let name = crate::platform::custody::agent_custody_name(
                    &namespace,
                    &agent.id,
                    agent.generation,
                );
                tokio::task::spawn_blocking(move || {
                    crate::platform::windows::terminate_named_generation_job(&name)
                })
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::Unknown, "force-stop Job termination task failed")
                })?
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "force-stop could not verify an empty generation Job",
                    )
                })?;
            }
        }
        wait_for_stop_exit_proof(&Arc::downgrade(&self.state), agent, until).await?;
        let mut outcome = json!({
            "state": "applied", "custody": "exact", "terminated": true,
            "graceful": false,
            "process_custody_exit_proven": true,
            "native_source_drain_proven": true,
            "native_session_end_observed": false,
            "native_stop_reason": "native_session_end_unobserved",
        });
        if already_exited {
            outcome["stop_basis"] = json!("runtime_already_exited");
        }
        Ok((outcome, Some(guard)))
    }
}

async fn enqueue_stop(
    sender: &mpsc::Sender<RuntimeMessage>,
    message: RuntimeMessage,
    until: Instant,
) -> Result<()> {
    // Cancelling pending mpsc::send cannot enqueue its value. SendError likewise
    // returns an unreceived value; neither path can have reached native I/O.
    timeout_at(until, sender.send(message))
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "stop was not enqueued before its queue deadline",
            )
        })?
        .map_err(|_| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "stop queue closed before admission",
            )
        })
}

pub(super) fn prepare_queued_stop_call(
    client: &PluginClient,
    params: Value,
    deadlines: StopDeadlines,
) -> Result<impl std::future::Future<Output = Result<Value>> + '_> {
    if Instant::now() >= deadlines.queued_until {
        return Err(Error::new(
            ErrorCode::NativeNotDispatched,
            "stop queue deadline elapsed before native dispatch",
        ));
    }
    Ok(client.call("agent.stop", params))
}

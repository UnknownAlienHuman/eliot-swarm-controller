use super::*;

pub(super) const RPC_DEADLINE: Duration = Duration::from_secs(30);
pub(crate) const OWNER_INTERRUPT_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const RPC_GRACE: Duration = Duration::from_secs(2);

/// Dropping queued work or cancelling journal preparation proves this
/// request never reached transport. After handoff a lost reply is Unknown.
pub(super) struct QueuedReply(Option<oneshot::Sender<Result<Value>>>);

impl QueuedReply {
    pub(super) fn new(reply: oneshot::Sender<Result<Value>>) -> Self {
        Self(Some(reply))
    }

    pub(super) fn into_sender(mut self) -> oneshot::Sender<Result<Value>> {
        self.0.take().expect("queued reply is consumed once")
    }

    pub(super) async fn closed(&mut self) {
        self.0
            .as_mut()
            .expect("reply is still queued")
            .closed()
            .await;
    }
}

impl Drop for QueuedReply {
    fn drop(&mut self) {
        if let Some(reply) = self.0.take() {
            let _ = reply.send(Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "Runtime stopped before native dispatch",
            )));
        }
    }
}

pub(super) enum RuntimeMessage {
    Task {
        scope: Box<eliot_core::CommandScope>,
        op_id: String,
        method: &'static str,
        params: Value,
        reply: QueuedReply,
    },
    Command {
        command: Box<Command>,
        context: Vec<ContextItem>,
        interrupt_deadline: Option<Instant>,
        reply: QueuedReply,
    },
}

pub(super) struct RuntimeInbox {
    pub(super) work: mpsc::Receiver<RuntimeMessage>,
    pub(super) snapshot: Arc<Semaphore>,
    pub(super) control: mpsc::Receiver<RuntimeControl>,
}

pub(super) enum RuntimeControl {
    TaskStop {
        shutdown: Option<Box<eliot_core::CommandScope>>,
        reply: oneshot::Sender<Result<Option<i32>>>,
    },
    LaunchError(Box<Error>),
    Stop {
        command_id: String,
        force: bool,
        deadlines: StopDeadlines,
        reply: oneshot::Sender<Result<Value>>,
    },
    DaemonForce {
        restart: bool,
        reply: oneshot::Sender<Result<()>>,
    },
}

/// One budget to reserve capacity and receive the actor reply. Neither a
/// mailbox timeout nor completion of this wait is proof of native exit.
pub(super) async fn await_daemon_force_reply(
    sender: &mpsc::Sender<RuntimeControl>,
    restart: bool,
    until: Instant,
) -> Result<()> {
    let permit = match timeout_at(until, sender.reserve()).await {
        Ok(Ok(permit)) if Instant::now() < until => permit,
        Ok(Err(_)) => {
            return Err(Error::new(
                ErrorCode::TransportClosed,
                "daemon force mailbox was closed before queue admission",
            ));
        }
        _ => {
            return Err(Error::new(
                ErrorCode::Busy,
                "daemon force was not queued before its deadline",
            ));
        }
    };
    let (reply, response) = oneshot::channel();
    permit.send(RuntimeControl::DaemonForce { restart, reply });
    match timeout_at(until, response).await {
        Ok(Ok(Ok(()))) if Instant::now() < until => Ok(()),
        Ok(Ok(Err(_))) if Instant::now() < until => Err(Error::new(
            ErrorCode::Unknown,
            "daemon force actor could not confirm its custody result",
        )),
        Ok(Err(_)) => Err(Error::new(
            ErrorCode::Unknown,
            "daemon force reply channel closed after queue admission",
        )),
        _ => Err(Error::new(
            ErrorCode::Unknown,
            "daemon force was queued without a timely custody reply",
        )),
    }
}

pub(crate) struct PendingCommand {
    response: oneshot::Receiver<Result<Value>>,
    stderr: StderrView,
    credentials: Arc<[String]>,
    pub(crate) interrupt_deadline: Option<Instant>,
}

impl PendingCommand {
    pub(crate) async fn wait(self) -> Result<Value> {
        let result = self.response.await;
        result
            .unwrap_or_else(|_| {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "Agent plugin ended before the command outcome was returned",
                ))
            })
            .map_err(|error| diagnose_error(error, &self.stderr, &self.credentials))
    }
}

impl PluginHost {
    /// Enqueue under the router's Store writer lock, immediately after commit.
    /// The actor performs all native I/O after this nonblocking handoff.
    pub(crate) fn enqueue_command(
        &self,
        agent: &Agent,
        command: Command,
        context: Vec<ContextItem>,
    ) -> Result<PendingCommand> {
        if matches!(command.verb.as_str(), "send" | "compact") {
            crate::platform::assert_turn_power();
        }
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        if command.target.as_deref() != Some(agent.id.as_str())
            || command.generation != Some(agent.generation)
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "command does not match the owned Agent generation",
            ));
        }
        match command.verb.as_str() {
            "steer" | "interrupt" if command.turn_id.is_none() && !command.is_owner_interrupt() => {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "turn control requires the captured active turn",
                ));
            }
            "approve" | "deny" | "answer"
                if command.request_id.is_none() || command.turn_id.is_none() =>
            {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "request reply requires its captured request and turn ids",
                ));
            }
            _ => {}
        }
        let (sender, stderr, credentials) =
            self.sender(&key, Some(&command.verb), |entry| entry.work.clone())?;
        let (reply, response) = oneshot::channel();
        let interrupt_deadline = command
            .is_owner_interrupt()
            .then(|| Instant::now() + OWNER_INTERRUPT_TIMEOUT);
        sender
            .try_send(RuntimeMessage::Command {
                command: Box::new(command),
                context,
                interrupt_deadline,
                reply: QueuedReply::new(reply),
            })
            .map_err(|error| {
                let message = match error {
                    mpsc::error::TrySendError::Full(_) => "Agent plugin command queue is full",
                    mpsc::error::TrySendError::Closed(_) => "Agent plugin command queue is closed",
                };
                Error::new(ErrorCode::NativeNotDispatched, message)
            })?;
        Ok(PendingCommand {
            response,
            stderr,
            credentials,
            interrupt_deadline,
        })
    }

    /// Read one exact native turn through the owned plugin (`agent.snapshot`
    /// with a turn id). A readback, not a dispatched verb: it never mutates
    /// native state and carries no outcome semantics of its own.
    pub(crate) async fn snapshot_turn(
        &self,
        agent: &Agent,
        command_id: &str,
        turn_id: &str,
    ) -> Result<Value> {
        self.snapshot(agent, Some(command_id), Some(turn_id), true)
            .await
    }

    /// The start command of the owned generation. A self-started native turn
    /// has no send, so its exact-turn readback binds to this command.
    pub(crate) fn session_start_command(&self, agent: &Agent) -> Option<String> {
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let running = self.state.running.lock_recover();
        running
            .get(&key)
            .map(|entry| entry.start_command_id.clone())
    }

    /// Low-priority read-only status probe. A full runtime queue returns
    /// `busy` immediately so a diagnosis cannot delay a user control.
    pub(crate) async fn probe_snapshot(
        &self,
        agent: &Agent,
        turn: Option<(&str, &str)>,
    ) -> Result<Value> {
        self.snapshot(agent, turn.map(|t| t.0), turn.map(|t| t.1), false)
            .await
    }

    /// Low-priority status probe bound to an already-retained operation id.
    /// Unlike the ordinary probe, this never substitutes the generation's
    /// start command id, so a configure readback cannot be detached from the
    /// operation whose native acknowledgement is being recovered.
    pub(crate) async fn probe_snapshot_for_command(
        &self,
        agent: &Agent,
        command_id: &str,
    ) -> Result<Value> {
        self.snapshot(agent, Some(command_id), None, false).await
    }

    /// A read owns its reservation, not a message stuck behind startup or
    /// a slow command. Dropping the caller releases both slots immediately.
    async fn snapshot(
        &self,
        agent: &Agent,
        command: Option<&str>,
        turn: Option<&str>,
        wait: bool,
    ) -> Result<Value> {
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let ((work, slot, client, command), stderr, credentials) =
            self.sender(&key, None, |entry| {
                (
                    entry.work.clone(),
                    Arc::clone(&entry.snapshot),
                    entry.endpoint.client.clone(),
                    command.unwrap_or(&entry.start_command_id).to_owned(),
                )
            })?;
        let until = deadline();
        let busy = || Error::new(ErrorCode::Busy, "Agent snapshot read slot is busy");
        let closed = || {
            Error::new(
                ErrorCode::Unknown,
                "owned Agent plugin is no longer available",
            )
        };
        let reservation = if wait {
            timeout_at(until, work.reserve())
                .await
                .map_err(|_| busy())?
                .map_err(|_| closed())?
        } else {
            work.try_reserve().map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => busy(),
                mpsc::error::TrySendError::Closed(_) => closed(),
            })?
        };
        let _read = if wait {
            tokio::select! {
                biased;
                () = work.closed() => return Err(closed()),
                () = sleep_until(until) => return Err(busy()),
                permit = slot.acquire() => permit.map_err(|_| closed())?,
            }
        } else {
            slot.try_acquire().map_err(|_| busy())?
        };
        drop(reservation);
        let params = json!({
            "agent_id": agent.id,
            "generation": agent.generation,
            "command_id": command,
            "turn_id": turn,
        });
        if Instant::now() >= until {
            return Err(busy());
        }
        let expired = || {
            Error::new(
                ErrorCode::Unknown,
                "Agent plugin snapshot was not returned before its deadline",
            )
        };
        let result = tokio::select! {
            biased;
            () = work.closed() => Err(closed()),
            () = sleep_until(until) => Err(expired()),
            result = client.call("agent.snapshot", params) => if Instant::now() < until { result } else { Err(expired()) },
        }
        .map(|mut value| {
            crate::redaction::redact_outcome(&mut value, &credentials);
            value
        });
        let result = diagnose_result(result, &stderr, &credentials);
        if let Err(error) = &result {
            record_plugin_error(error, &agent.id, agent.generation, &command, &credentials);
        }
        result
    }

    /// Whether this Agent generation's own terminal write for the exact turn
    /// reached the host and intake has not finished it. Shared recovery
    /// defers while it is, for every adapter.
    pub(crate) fn terminal_write_in_flight(&self, agent: &Agent, turn_id: &str) -> bool {
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        self.state
            .running
            .lock_recover()
            .get(&key)
            .is_some_and(|entry| {
                entry
                    .endpoint
                    .client
                    .terminal_write_in_flight(&agent.id, agent.generation, turn_id)
            })
    }

    pub(crate) async fn agent_models(
        &self,
        agent_id: &str,
        generation: i64,
    ) -> Result<ModelCatalogue> {
        let key = AgentKey {
            id: agent_id.to_owned(),
            generation,
        };
        let (client, credentials) = {
            let running = self.state.running.lock_recover();
            let entry = running.get(&key).ok_or_else(|| {
                Error::new(
                    ErrorCode::Unavailable,
                    "OpenCode Agent has no live plugin for this generation",
                )
            })?;
            if !entry.verbs.contains("models") {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "owned plugin has not advertised model reads",
                ));
            }
            (
                entry.endpoint.client.clone(),
                Arc::clone(&entry.endpoint.source_credentials),
            )
        };
        let binding = AgentModelsParams {
            agent_id: key.id.clone(),
            generation,
        };
        let params = serde_json::to_value(&binding)
            .map_err(|_| Error::new(ErrorCode::Internal, "agent.models params encoding failed"))?;
        let result = client
            .call("agent.models", params)
            .await
            .map_err(|error| redact_native_error(error, &credentials))?;
        if !self.state.running.lock_recover().contains_key(&key) {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "OpenCode Agent stopped during its model read",
            ));
        }
        if SecretPolicy::new(credentials.iter()).contains_value(&result) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "agent.models returned reserved credentials",
            ));
        }
        ModelCatalogue::decode(result, Some(&binding))
    }

    pub(crate) fn check_steer_target(&self, agent: &Agent) -> Result<()> {
        if !agent.steers_at_turn_safe_point() {
            return Ok(());
        }
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let running = self.state.running.lock_recover();
        let Some(entry) = running.get(&key) else {
            return Err(Error::new(
                ErrorCode::BadState,
                "Agent has no live runtime to receive steer",
            ));
        };
        if !entry.verbs.contains("steer") {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("{} Agent does not support steer", agent.harness),
            ));
        }
        Ok(())
    }

    /// Only host snapshot reads bypass the advertised verb check.
    pub(super) fn sender<T>(
        &self,
        key: &AgentKey,
        verb: Option<&str>,
        select: impl FnOnce(&RuntimeEntry) -> T,
    ) -> Result<(T, StderrView, Arc<[String]>)> {
        let running = self.state.running.lock_recover();
        let entry = running.get(key).ok_or_else(|| {
            Error::new(
                if verb.is_some() {
                    ErrorCode::NativeNotDispatched
                } else {
                    ErrorCode::NotFound
                },
                format!(
                    "no owned plugin exists for {} generation {}",
                    key.id, key.generation
                ),
            )
        })?;
        if let Some(verb) = verb
            && !entry.verbs.contains(verb)
        {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                format!("Agent plugin does not advertise {verb}"),
            ));
        }
        Ok((
            select(entry),
            entry.endpoint.stderr.clone(),
            Arc::clone(&entry.endpoint.source_credentials),
        ))
    }

    pub(super) fn install_runtime_verbs(
        state: &Weak<HostState>,
        key: &AgentKey,
        verbs: HashSet<String>,
    ) -> Result<()> {
        let state = state.upgrade().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "plugin host stopped during initialization",
            )
        })?;
        let mut running = state.running.lock_recover();
        let entry = running.get_mut(key).ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Agent plugin ownership changed during initialization",
            )
        })?;
        entry.verbs = verbs;
        Ok(())
    }
}

pub(super) fn deadline() -> Instant {
    Instant::now() + RPC_DEADLINE
}

#[cfg(test)]
mod daemon_force_mailbox_tests {
    use super::*;

    #[tokio::test]
    async fn full_mailbox_reports_no_admission_and_closed_mailbox_is_distinct() {
        let (sender, mut receiver) = mpsc::channel(1);
        let (reply, _response) = oneshot::channel();
        assert!(
            sender
                .try_send(RuntimeControl::DaemonForce {
                    restart: false,
                    reply
                })
                .is_ok()
        );
        let limit = Instant::now() + Duration::from_millis(25);
        assert_eq!(
            await_daemon_force_reply(&sender, true, limit)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Busy
        );
        let original = receiver.try_recv().unwrap();
        assert!(matches!(
            original,
            RuntimeControl::DaemonForce { restart: false, .. }
        ));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        drop(receiver);
        let limit = Instant::now() + Duration::from_secs(2);
        assert_eq!(
            await_daemon_force_reply(&sender, true, limit)
                .await
                .unwrap_err()
                .code,
            ErrorCode::TransportClosed
        );
    }

    #[tokio::test]
    async fn queued_force_distinguishes_missing_reply_and_actor_result() {
        let (sender, mut receiver) = mpsc::channel(1);
        let limit = Instant::now() + Duration::from_millis(25);
        let timed_out = await_daemon_force_reply(&sender, true, limit).await;
        assert_eq!(timed_out.unwrap_err().code, ErrorCode::Unknown);
        let Ok(RuntimeControl::DaemonForce { restart, reply }) = receiver.try_recv() else {
            panic!("the first force must have been queued");
        };
        assert!(restart);
        assert!(reply.send(Ok(())).is_err(), "late receipt has no waiter");

        let limit = Instant::now() + Duration::from_secs(2);
        let (missing, ()) = tokio::join!(await_daemon_force_reply(&sender, false, limit), async {
            let queued = timeout_at(limit, receiver.recv()).await.unwrap().unwrap();
            drop(queued);
        });
        assert_eq!(missing.unwrap_err().code, ErrorCode::Unknown);

        for actor_refuses in [false, true] {
            let limit = Instant::now() + Duration::from_secs(2);
            let (result, ()) =
                tokio::join!(await_daemon_force_reply(&sender, false, limit), async {
                    let Some(RuntimeControl::DaemonForce { restart, reply }) =
                        timeout_at(limit, receiver.recv()).await.unwrap()
                    else {
                        panic!("expected new force request");
                    };
                    assert!(!restart);
                    let actor_result = if actor_refuses {
                        Err(Error::new(
                            ErrorCode::TransportClosed,
                            "actor fixture failure",
                        ))
                    } else {
                        Ok(())
                    };
                    assert!(reply.send(actor_result).is_ok());
                });
            if actor_refuses {
                assert_eq!(result.unwrap_err().code, ErrorCode::Unknown);
            } else {
                result.unwrap();
            }
        }
    }
}

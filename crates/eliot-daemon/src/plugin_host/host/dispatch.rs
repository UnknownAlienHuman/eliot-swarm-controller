use super::*;

pub(super) const RPC_DEADLINE: Duration = Duration::from_secs(30);
pub(crate) const OWNER_INTERRUPT_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const RPC_GRACE: Duration = Duration::from_secs(2);

pub(super) const MAX_PENDING_SNAPSHOT_READS: usize = 1;

pub(super) enum RuntimeMessage {
    Command {
        command: Command,
        context: Vec<ContextItem>,
        interrupt_deadline: Option<Instant>,
        reply: oneshot::Sender<Result<Value>>,
    },
    Snapshot {
        agent_id: String,
        generation: i64,
        command_id: String,
        turn_id: Option<String>,
        wait: SnapshotWait,
        reply: oneshot::Sender<Result<Value>>,
    },
    Stop {
        command: Command,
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
    sender: &mpsc::Sender<RuntimeMessage>,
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
    permit.send(RuntimeMessage::DaemonForce { restart, reply });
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

/// One budget from admission through the exact read, with a single claim
/// shared by the caller deadline and the actor's first RPC poll.
#[derive(Clone)]
pub(super) struct SnapshotWait {
    pub(super) deadline: Instant,
    phase: Arc<AtomicU8>,
}

impl SnapshotWait {
    const QUEUED: u8 = 0;
    const READING: u8 = 1;
    const EXPIRED: u8 = 2;

    pub(super) fn new() -> Self {
        Self {
            deadline: Instant::now() + RPC_DEADLINE,
            phase: Arc::new(AtomicU8::new(Self::QUEUED)),
        }
    }

    pub(super) fn expired(&self) -> bool {
        Instant::now() >= self.deadline
    }

    pub(super) fn busy() -> Error {
        Error::new(
            ErrorCode::Busy,
            "Agent plugin snapshot did not enter the read slot before its deadline",
        )
    }

    fn unknown() -> Error {
        Error::new(
            ErrorCode::Unknown,
            "Agent plugin snapshot was not returned before its deadline",
        )
    }

    fn claim(&self, next: u8) -> std::result::Result<u8, u8> {
        self.phase
            .compare_exchange(Self::QUEUED, next, Ordering::AcqRel, Ordering::Acquire)
    }

    fn expired_reply(&self) -> Error {
        if self.claim(Self::EXPIRED) == Err(Self::READING) {
            Self::unknown()
        } else {
            Self::busy()
        }
    }

    fn read_deadline(&self) -> Error {
        if self.phase.load(Ordering::Acquire) == Self::READING {
            Self::unknown()
        } else {
            Self::busy()
        }
    }

    pub(super) async fn receive(
        &self,
        response: oneshot::Receiver<Result<Value>>,
        closed: &'static str,
    ) -> Result<Value> {
        tokio::select! {
            biased;
            () = sleep_until(self.deadline) => Err(self.expired_reply()),
            result = response => {
                if self.expired() {
                    Err(self.expired_reply())
                } else {
                    result.unwrap_or_else(|_| Err(Error::new(ErrorCode::Unknown, closed)))
                }
            },
        }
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
        let (sender, stderr, credentials) = self.sender(&key, &command.verb)?;
        let (reply, response) = oneshot::channel();
        let interrupt_deadline = command
            .is_owner_interrupt()
            .then(|| Instant::now() + OWNER_INTERRUPT_TIMEOUT);
        sender
            .try_send(RuntimeMessage::Command {
                command,
                context,
                interrupt_deadline,
                reply,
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
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let (sender, stderr, credentials) = self.runtime_sender(&key)?;
        let wait = SnapshotWait::new();
        let (reply, response) = oneshot::channel();
        timeout_at(
            wait.deadline,
            sender.send(RuntimeMessage::Snapshot {
                agent_id: agent.id.clone(),
                generation: agent.generation,
                command_id: command_id.to_owned(),
                turn_id: Some(turn_id.to_owned()),
                wait: wait.clone(),
                reply,
            }),
        )
        .await
        .map_err(|_| Error::new(ErrorCode::Busy, "Agent plugin command queue is full"))?
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "owned Agent plugin is no longer available",
            )
        })?;
        wait.receive(
            response,
            "Agent plugin ended before the turn snapshot was returned",
        )
        .await
        .map_err(|error| diagnose_error(error, &stderr, &credentials))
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
        self.probe_snapshot_with_command(agent, None, turn).await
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
        self.probe_snapshot_with_command(agent, Some(command_id), None)
            .await
    }

    async fn probe_snapshot_with_command(
        &self,
        agent: &Agent,
        command_id_override: Option<&str>,
        turn: Option<(&str, &str)>,
    ) -> Result<Value> {
        let key = AgentKey {
            id: agent.id.clone(),
            generation: agent.generation,
        };
        let (sender, command_id, stderr, credentials) = {
            let running = self.state.running.lock_recover();
            let entry = running.get(&key).ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    format!(
                        "no owned plugin exists for {} generation {}",
                        key.id, key.generation
                    ),
                )
            })?;
            (
                entry.sender.clone(),
                command_id_override
                    .map(str::to_owned)
                    .or_else(|| turn.map(|(command_id, _)| command_id.to_owned()))
                    .unwrap_or_else(|| entry.start_command_id.clone()),
                entry.endpoint.stderr.clone(),
                Arc::clone(&entry.endpoint.source_credentials),
            )
        };
        let wait = SnapshotWait::new();
        let (reply, response) = oneshot::channel();
        sender
            .try_send(RuntimeMessage::Snapshot {
                agent_id: agent.id.clone(),
                generation: agent.generation,
                command_id,
                turn_id: turn.map(|(_, turn_id)| turn_id.to_owned()),
                wait: wait.clone(),
                reply,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => {
                    Error::new(ErrorCode::Busy, "Agent plugin command queue is full")
                }
                mpsc::error::TrySendError::Closed(_) => Error::new(
                    ErrorCode::Unknown,
                    "owned Agent plugin is no longer available",
                ),
            })?;
        wait.receive(
            response,
            "Agent plugin ended before the status snapshot was returned",
        )
        .await
        .map_err(|error| diagnose_error(error, &stderr, &credentials))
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

    pub(super) fn sender(
        &self,
        key: &AgentKey,
        verb: &str,
    ) -> Result<(mpsc::Sender<RuntimeMessage>, StderrView, Arc<[String]>)> {
        self.state
            .running
            .lock_recover()
            .get(key)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeNotDispatched,
                    format!(
                        "no owned plugin exists for {} generation {}",
                        key.id, key.generation
                    ),
                )
            })
            .and_then(|entry| {
                if entry.verbs.contains(verb) {
                    Ok((
                        entry.sender.clone(),
                        entry.endpoint.stderr.clone(),
                        Arc::clone(&entry.endpoint.source_credentials),
                    ))
                } else {
                    Err(Error::new(
                        ErrorCode::NativeNotDispatched,
                        format!("Agent plugin does not advertise {verb}"),
                    ))
                }
            })
    }

    /// Channel to an owned plugin runtime without a harness-verb gate, for
    /// host-level readback (`agent.snapshot`) rather than dispatched verbs.
    fn runtime_sender(
        &self,
        key: &AgentKey,
    ) -> Result<(mpsc::Sender<RuntimeMessage>, StderrView, Arc<[String]>)> {
        self.state
            .running
            .lock_recover()
            .get(key)
            .map(|entry| {
                (
                    entry.sender.clone(),
                    entry.endpoint.stderr.clone(),
                    Arc::clone(&entry.endpoint.source_credentials),
                )
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    format!(
                        "no owned plugin exists for {} generation {}",
                        key.id, key.generation
                    ),
                )
            })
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

pub(super) fn snapshot_future(
    client: PluginClient,
    turn_id: Option<String>,
    wait: SnapshotWait,
    stderr: StderrView,
    source_credentials: Arc<[String]>,
    mut completion: PluginSnapshotCompletion,
) -> PendingSnapshotFuture {
    Box::pin(async move {
        let params = json!({
            "agent_id": completion.agent_id.clone(),
            "generation": completion.generation,
            "command_id": completion.command_id.clone(),
            "turn_id": turn_id,
        });
        let result = tokio::select! {
            biased;
            () = completion.reply.closed() => Err(wait.read_deadline()),
            () = sleep_until(wait.deadline) => Err(wait.read_deadline()),
            result = async {
                if wait.expired() || wait.claim(SnapshotWait::READING).is_err() {
                    return Err(SnapshotWait::busy());
                }
                if wait.expired() {
                    return Err(wait.read_deadline());
                }
                let result = client.call("agent.snapshot", params).await;
                if wait.expired() { Err(wait.read_deadline()) } else { result }
            } => result,
        }
        .map_err(|error| redact_native_error(error, &source_credentials))
        .map(|mut value| {
            crate::redaction::redact_outcome(&mut value, &source_credentials);
            value
        });
        completion.result = diagnose_result(result, &stderr, &source_credentials);
        completion
    })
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
                .try_send(RuntimeMessage::DaemonForce {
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
            RuntimeMessage::DaemonForce { restart: false, .. }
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
        let Ok(RuntimeMessage::DaemonForce { restart, reply }) = receiver.try_recv() else {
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
                    let Some(RuntimeMessage::DaemonForce { restart, reply }) =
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

use super::*;

const CONTROL_QUEUE: usize = 16;

pub(crate) struct EventConfig {
    pub credential: String,
    pub agent_id: String,
    pub generation: i64,
    pub secrets: Vec<String>,
    pub model_hold_settings_path: Option<PathBuf>,
    pub task: Option<task::TaskSource>,
}

#[derive(Clone)]
pub(crate) struct EventHandle {
    actor: EventActor<Control, EventStatus>,
    task: Option<task::TaskSource>,
}

pub(super) enum Control {
    RetainUnknownTurn {
        turn_id: String,
        reply: oneshot::Sender<()>,
    },
    RetainedTurnStart(String),
    ViewReadback {
        session_id: String,
        reason: Option<NativeHistoryNoneReason>,
        reply: oneshot::Sender<Result<EventStatus>>,
    },
    Ready {
        native_scope: String,
        session_id: String,
        effective: Value,
        expected_model: Option<String>,
        reply: oneshot::Sender<Result<()>>,
    },
    ExpectedModel {
        model: String,
        reply: oneshot::Sender<Result<()>>,
    },
    AssociateTurn {
        send: SendAssociation,
        queued: bool,
        reply: oneshot::Sender<Result<bool>>,
    },
    ExpectTurnStart {
        command_id: String,
        native_command_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    RejectTurnStart {
        native_command_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    UnknownTurnStart {
        native_command_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    ReplyRequest {
        command_id: String,
        request_id: String,
        turn_id: String,
        verb: String,
        args: Value,
        reply: oneshot::Sender<Result<Value>>,
    },
    CheckTurn {
        turn_id: String,
        reply: oneshot::Sender<bool>,
    },
    AdoptPulled {
        entries: Vec<PendingRequest>,
        expected: Vec<String>,
        capture: u64,
        snapshot_had_undecodable: bool,
        reply: oneshot::Sender<Result<()>>,
    },
    BeginStop {
        reply: oneshot::Sender<Result<()>>,
    },
    EndStop {
        reply: oneshot::Sender<Result<()>>,
    },
    RecordNativeExit {
        text: String,
        reply: oneshot::Sender<()>,
    },
    ReestablishIdle {
        session_id: String,
        reply: oneshot::Sender<Result<bool>>,
    },
    Close {
        reply: oneshot::Sender<()>,
    },
}

pub(crate) struct SendAssociation {
    pub command_id: String,
    pub native_command_id: String,
    pub turn_id: String,
    pub context: Vec<ContextItem>,
    pub effort: Option<String>,
    pub corrections: Option<eliot_core::TaskInputCorrections>,
    pub input_scope: Option<CommandScope>,
}

pub(crate) fn spawn(
    frames: NativeFrameReceiver<NativeFrame>,
    stream: watch::Receiver<StreamState>,
    native: NativeClient,
    host: PeerClient,
    sink: CommitSink,
    config: EventConfig,
) -> EventHandle {
    let task = config.task.clone();
    let processor = EventProcessor::new(native, frames, host, sink, config);
    let actor = EventActor::spawn(
        CONTROL_QUEUE,
        EventStatus::default(),
        move |control_rx, status_tx| async move {
            run(stream, processor, control_rx, status_tx).await;
        },
    );
    EventHandle { actor, task }
}

impl EventHandle {
    pub(crate) async fn require_task_source_settled(&self) -> Result<()> {
        self.task
            .as_ref()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ScopeMismatch,
                    "Muse events do not belong to a Task Attempt",
                )
            })?
            .require_settled()
            .await
    }

    pub(crate) fn start_task_turn_clock(&self) -> Result<()> {
        self.task
            .as_ref()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ScopeMismatch,
                    "Muse events do not belong to a Task Attempt",
                )
            })?
            .start_turn_clock()
    }

    pub(crate) async fn retain_task_turn_correction(
        &self,
        scope: &CommandScope,
        session_id: &str,
        command_id: &str,
        turn_id: &str,
        input: &eliot_core::TaskInputCorrections,
    ) -> Result<()> {
        let source = self.task.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::ScopeMismatch,
                "Muse events do not belong to a Task Attempt",
            )
        })?;
        let native_id = event_id(session_id, turn_id, turn_id, "turn.started")?;
        source
            .retain_turn_correction(
                scope,
                native_id,
                json!({"command_id":command_id, "turn_id":turn_id}),
                input,
            )
            .await?;
        self.actor
            .deliver(Control::RetainedTurnStart(turn_id.to_owned()))
            .await;
        Ok(())
    }

    pub(crate) async fn wait_for_terminal(&self, turn: &str, deadline: Instant) -> bool {
        let mut status = self.actor.watch().clone();
        tokio::time::timeout_at(
            deadline,
            status.wait_for(|status| {
                status.native_drained
                    || status
                        .last_turn
                        .as_ref()
                        .is_some_and(|fact| fact.turn_id == turn && fact.terminal)
            }),
        )
        .await
        .is_ok_and(|result| {
            result.is_ok_and(|status| {
                status
                    .last_turn
                    .as_ref()
                    .is_some_and(|fact| fact.turn_id == turn && fact.terminal)
            })
        })
    }

    pub(crate) async fn retain_task_event(
        &self,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<()> {
        let source = self.task.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::ScopeMismatch,
                "Muse events do not belong to a Task Attempt",
            )
        })?;
        source.retain(kind, native_id, data).await
    }

    pub async fn wait_for_containment(&self) {
        wait_for_containment_stop(self.actor.watch().clone(), |state| state.turn_stop_at).await;
    }

    pub async fn view_readback(
        &self,
        session_id: String,
        reason: Option<NativeHistoryNoneReason>,
    ) -> Result<EventStatus> {
        self.send(|reply| Control::ViewReadback {
            session_id,
            reason,
            reply,
        })
        .await
    }

    /// Budget-bound `view_readback` (k167b): the queue wait and the outcome
    /// wait share the caller's request `deadline` instead of minting a
    /// fresh event deadline, so proof reads cannot outlive the budget
    /// reserved for the typed rejection.
    pub async fn view_readback_at(
        &self,
        session_id: String,
        reason: Option<NativeHistoryNoneReason>,
        deadline: Instant,
    ) -> Result<EventStatus> {
        self.send_at(
            |reply| Control::ViewReadback {
                session_id,
                reason,
                reply,
            },
            deadline,
        )
        .await
    }

    /// Budget-bound `reestablish_idle` (k167b): same shared-deadline
    /// contract as `view_readback_at`.
    pub async fn reestablish_idle_at(&self, session_id: String, deadline: Instant) -> Result<bool> {
        self.send_at(
            |reply| Control::ReestablishIdle { session_id, reply },
            deadline,
        )
        .await
    }

    pub async fn ready(
        &self,
        native_scope: String,
        session_id: String,
        effective: Value,
        expected_model: Option<String>,
    ) -> Result<()> {
        self.send(|reply| Control::Ready {
            native_scope,
            session_id,
            effective,
            expected_model,
            reply,
        })
        .await
    }

    pub async fn remember_expected_model(&self, model: String) -> Result<()> {
        self.send(|reply| Control::ExpectedModel { model, reply })
            .await
    }

    pub async fn associate_turn(&self, send: SendAssociation, queued: bool) -> Result<bool> {
        self.send(|reply| Control::AssociateTurn {
            send,
            queued,
            reply,
        })
        .await
    }

    pub async fn expect_turn_start(
        &self,
        command_id: String,
        native_command_id: String,
    ) -> Result<()> {
        self.send(|reply| Control::ExpectTurnStart {
            command_id,
            native_command_id,
            reply,
        })
        .await
    }

    pub async fn reject_turn_start(&self, native_command_id: String) -> Result<()> {
        self.send(|reply| Control::RejectTurnStart {
            native_command_id,
            reply,
        })
        .await
    }

    pub async fn unknown_turn_start(&self, native_command_id: String) -> Result<()> {
        self.send(|reply| Control::UnknownTurnStart {
            native_command_id,
            reply,
        })
        .await
    }

    pub async fn reply_request(
        &self,
        command_id: String,
        request_id: String,
        turn_id: String,
        verb: String,
        args: Value,
    ) -> Result<Value> {
        self.actor
            .call(|reply| Control::ReplyRequest {
                command_id,
                request_id,
                turn_id,
                verb,
                args,
                reply,
            })
            .await?
    }

    /// Authoritative exact-turn gate for steer/interrupt: the check runs
    /// on the event task, serialized behind the terminal commit, so a
    /// control that arrives after the terminal batch always sees the
    /// finished turn even though the watch snapshot still lags it.
    pub async fn check_turn(&self, turn_id: &str) -> Result<bool> {
        self.actor
            .call(|reply| Control::CheckTurn {
                turn_id: turn_id.to_owned(),
                reply,
            })
            .await
    }

    pub async fn adopt_pulled(
        &self,
        entries: Vec<PendingRequest>,
        expected: Vec<String>,
        capture: u64,
        snapshot_had_undecodable: bool,
    ) -> Result<()> {
        self.send(|reply| Control::AdoptPulled {
            entries,
            expected,
            capture,
            snapshot_had_undecodable,
            reply,
        })
        .await
    }

    pub async fn begin_stop(&self) -> Result<()> {
        self.send(|reply| Control::BeginStop { reply }).await
    }

    pub async fn end_stop(&self) -> Result<()> {
        self.send(|reply| Control::EndStop { reply }).await
    }

    pub async fn close(&self) {
        let _ = self.actor.call(|reply| Control::Close { reply }).await;
    }

    /// Record the retained generation's `unknown` turn before readiness:
    /// its late native facts name expected history for a turn that stays
    /// unknown for Owner resolution. Best effort: a closing queue has no
    /// frames left to protect.
    pub async fn retain_unknown_turn(&self, turn_id: String) {
        let _ = self
            .actor
            .call(|reply| Control::RetainUnknownTurn { turn_id, reply })
            .await;
    }

    pub async fn drain_native(&self) -> Result<()> {
        eliot_plugin::native_lifecycle::wait_for_native_tail(self.actor.watch(), |s| {
            s.native_drained
        })
        .await
    }

    /// Retain one confirmed native endpoint exit for the readback. Only the
    /// first death wins; terminality is never manufactured here. Best effort:
    /// a closing queue drops the record instead of failing the shutdown.
    pub async fn record_native_exit(&self, text: String) {
        let _ = self
            .actor
            .call(|reply| Control::RecordNativeExit { text, reply })
            .await;
    }

    pub fn status(&self) -> EventStatus {
        self.actor.watch().borrow().clone()
    }

    pub async fn wait_manual_compaction(
        &self,
        turn_id: &str,
        previous: Option<&ManualCompaction>,
        deadline: Instant,
    ) -> Option<ManualCompaction> {
        let mut status = self.actor.watch().clone();
        let terminal = tokio::time::timeout_at(
            deadline,
            status.wait_for(|status| {
                status.native_drained
                    || status.source_unknown
                    || status
                        .last_manual_compaction
                        .as_ref()
                        .is_some_and(|fact| fact.turn_id == turn_id && Some(fact) != previous)
            }),
        )
        .await
        .ok()?
        .ok()?;
        terminal
            .last_manual_compaction
            .as_ref()
            .filter(|fact| fact.turn_id == turn_id && Some(*fact) != previous)
            .cloned()
    }

    async fn send<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<Result<T>>) -> Control,
    ) -> Result<T> {
        self.actor.call(build).await?
    }

    async fn send_at<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<Result<T>>) -> Control,
        deadline: Instant,
    ) -> Result<T> {
        self.actor.call_by(deadline, build).await?
    }
}

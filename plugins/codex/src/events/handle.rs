use super::*;

#[derive(Clone)]
pub(crate) enum AgentDeadlineActivity {
    Idle,
    Pending { command_id: String },
    Turn { turn_id: String },
}

const CONTROL_QUEUE: usize = 16;

#[derive(Clone, Debug, Default)]
pub(crate) struct EventStatus {
    pub native_drained: bool,
    pub ready: bool,
    pub thread_id: Option<String>,
    pub active_command_id: Option<String>,
    pub active_turn_id: Option<String>,
    pub last_turn: Option<TurnFacts>,
    pub pending_late_item_readbacks: usize,
    pub failure: Option<String>,
    pub batch_unknown: bool,
    pub source_unknown: bool,
    pub unbound_warnings_dropped: u64,
    pub malformed_warnings_dropped: u64,
    pub stopped: bool,
    pub session_history_failure_at: Option<Instant>,
    pub compaction: Option<CompactionProgress>,
    pub network_permission_revoked: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct CompactionProgress {
    pub command_id: String,
    pub baseline_turn_id: Option<String>,
    pub accepted: bool,
    pub turn_id: Option<String>,
    pub item_id: Option<String>,
    pub item_started: bool,
    pub item_completed: bool,
    pub terminal_status: Option<String>,
    pub history_missing_tool_output: bool,
    pub(super) native_error: Option<(String, String)>,
}

impl CompactionProgress {
    pub(crate) fn native_error_for(&self, command_id: &str) -> Option<&str> {
        let (turn_id, message) = self.native_error.as_ref()?;
        (self.accepted && self.command_id == command_id && self.turn_id.as_deref() == Some(turn_id))
            .then_some(message.as_str())
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct TurnFacts {
    pub command_id: String,
    pub turn_id: String,
    pub status: Option<String>,
    pub final_text: Option<String>,
    pub terminal: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_error: Option<Value>,
    /// The failed terminal's classification, identical on live completion
    /// and on readback.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<eliot_core::FailureOrigin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin_evidence: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_response_withheld_evidence: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_response_withheld_fact: Option<eliot_core::api::ProviderResponseWithheldFact>,
}

pub(crate) struct EventConfig {
    pub credential: String,
    pub agent_id: String,
    pub generation: i64,
    pub secrets: Vec<String>,
    pub native_scope: String,
    pub codex_home: Option<std::path::PathBuf>,
    pub publish_account_quota: bool,
    pub deadline_activity: Option<watch::Sender<AgentDeadlineActivity>>,
    pub runtime_source: (
        eliot_plugin::peer::journal::Journal,
        watch::Receiver<Option<PeerClient>>,
    ),
}

pub(crate) struct EventHandle {
    actor: EventActor<Control, EventStatus>,
}

pub(super) enum Control {
    CodexHome {
        path: std::path::PathBuf,
        reply: oneshot::Sender<Result<()>>,
    },
    Ready {
        native_scope: String,
        thread_id: String,
        effective: Value,
        reply: oneshot::Sender<Result<()>>,
    },
    AssociateTurn {
        command_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        model: Option<String>,
        effort: Option<String>,
        reply: oneshot::Sender<Result<BoxFuture<'static, Result<()>>>>,
    },
    CurrentStatus {
        reply: oneshot::Sender<EventStatus>,
    },
    SettleReadback {
        thread_id: String,
        turn: Value,
        final_text: Option<String>,
        reply: oneshot::Sender<Result<()>>,
    },
    BeginCompaction {
        command_id: String,
        baseline_turn_id: Option<String>,
        reply: oneshot::Sender<Result<()>>,
    },
    AcceptCompaction {
        command_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    ClearCompaction {
        command_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    BeginStop {
        reply: oneshot::Sender<Result<()>>,
    },
    BeginRestart {
        readback: RestartReadback,
        reply: oneshot::Sender<Result<()>>,
    },
    ReplaceTransport {
        native: NativeClient,
        frames: NativeFrameReceiver<NativeFrame>,
        stream: watch::Receiver<StreamState>,
        reply: oneshot::Sender<Result<()>>,
    },
    EndStop {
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
    Close {
        reply: oneshot::Sender<()>,
    },
}

pub(crate) fn spawn(
    frames: NativeFrameReceiver<NativeFrame>,
    stream: watch::Receiver<StreamState>,
    native: NativeClient,
    host: PeerClient,
    config: EventConfig,
) -> EventHandle {
    let processor = EventProcessor::new(native, host, config);
    let actor = EventActor::spawn(
        CONTROL_QUEUE,
        EventStatus::default(),
        move |control_rx, status_tx| async move {
            run(frames, stream, processor, control_rx, status_tx).await;
        },
    );
    EventHandle { actor }
}

impl EventHandle {
    pub(crate) async fn set_codex_home(&self, path: std::path::PathBuf) -> Result<()> {
        self.actor
            .call(|reply| Control::CodexHome { path, reply })
            .await?
    }

    pub(crate) async fn current_status(&self, deadline: Instant) -> Result<EventStatus> {
        self.actor
            .call_by(deadline, |reply| Control::CurrentStatus { reply })
            .await
    }

    pub(crate) async fn settle_readback(
        &self,
        thread_id: String,
        turn: Value,
        final_text: Option<String>,
        deadline: Instant,
    ) -> Result<()> {
        self.actor
            .call_by(deadline, |reply| Control::SettleReadback {
                thread_id,
                turn,
                final_text,
                reply,
            })
            .await?
    }
    pub async fn ready(
        &self,
        native_scope: String,
        thread_id: String,
        effective: Value,
    ) -> Result<()> {
        self.send(|reply| Control::Ready {
            native_scope,
            thread_id,
            effective,
            reply,
        })
        .await
    }

    pub async fn associate_turn(
        &self,
        command_id: String,
        turn_id: String,
        context: Vec<ContextItem>,
        model: Option<String>,
        effort: Option<String>,
    ) -> Result<()> {
        let deadline = Instant::now() + EVENT_DEADLINE;
        let receipt = self
            .actor
            .call_by(deadline, |reply| Control::AssociateTurn {
                command_id,
                turn_id,
                context,
                model,
                effort,
                reply,
            })
            .await??;
        tokio::time::timeout_at(deadline, receipt)
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Codex turn association receipt timed out",
                )
            })?
    }

    pub async fn begin_compaction(
        &self,
        command_id: String,
        baseline_turn_id: Option<String>,
    ) -> Result<()> {
        self.send(|reply| Control::BeginCompaction {
            command_id,
            baseline_turn_id,
            reply,
        })
        .await
    }

    pub async fn accept_compaction(&self, command_id: String) -> Result<()> {
        self.send(|reply| Control::AcceptCompaction { command_id, reply })
            .await
    }

    pub async fn clear_compaction(&self, command_id: String) -> Result<()> {
        self.send(|reply| Control::ClearCompaction { command_id, reply })
            .await
    }

    pub async fn wait_compaction(&self, command_id: &str) -> Result<CompactionProgress> {
        let mut status = self.actor.watch().clone();
        loop {
            let snapshot = status.borrow().clone();
            if let Some(progress) = snapshot.compaction
                && progress.command_id == command_id
                && progress.terminal_status.is_some()
            {
                return Ok(progress);
            }
            if snapshot.source_unknown || snapshot.failure.is_some() {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Codex event source became uncertain during compaction",
                ));
            }
            if snapshot.stopped || snapshot.native_drained {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Codex compaction ended before its boundary was observed",
                ));
            }
            status.changed().await.map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "Codex event status stream closed during compaction",
                )
            })?;
        }
    }

    pub async fn begin_stop(&self) -> Result<()> {
        self.send(|reply| Control::BeginStop { reply }).await
    }

    pub(crate) async fn begin_restart(
        &self,
        replacement: NativeClient,
    ) -> Result<watch::Sender<bool>> {
        let (retire, retiring) = watch::channel(false);
        self.send(|reply| Control::BeginRestart {
            readback: RestartReadback {
                replacement,
                retiring,
            },
            reply,
        })
        .await?;
        Ok(retire)
    }

    pub(crate) async fn replace_transport(
        &self,
        native: NativeClient,
        frames: NativeFrameReceiver<NativeFrame>,
        stream: watch::Receiver<StreamState>,
    ) -> Result<()> {
        self.send(|reply| Control::ReplaceTransport {
            native,
            frames,
            stream,
            reply,
        })
        .await
    }

    pub async fn end_stop(&self) -> Result<()> {
        self.send(|reply| Control::EndStop { reply }).await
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
            .call_with_dispatch(|reply| Control::ReplyRequest {
                command_id,
                request_id,
                turn_id,
                verb,
                args,
                reply,
            })
            .await?
    }

    pub async fn close(&self) {
        let _ = self.actor.call(|reply| Control::Close { reply }).await;
    }

    pub async fn drain_native(&self) -> Result<()> {
        eliot_plugin::native_lifecycle::wait_for_native_tail(self.actor.watch(), |s| {
            s.native_drained
        })
        .await
    }

    pub fn status(&self) -> EventStatus {
        self.actor.watch().borrow().clone()
    }

    async fn send(&self, build: impl FnOnce(oneshot::Sender<Result<()>>) -> Control) -> Result<()> {
        self.actor.call(build).await?
    }
}

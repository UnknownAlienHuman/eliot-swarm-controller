use super::*;
use std::sync::Arc;
use tokio::{sync::Mutex, task::JoinHandle};

#[derive(Clone, Debug, Default)]
pub(crate) struct EventStatus {
    pub ready: bool,
    pub thread_id: Option<String>,
    pub active_command_id: Option<String>,
    pub active_turn_id: Option<String>,
    pub last_turn: Value,
    pub failure: Option<String>,
    pub batch_unknown: bool,
    pub source_unknown: bool,
    pub unbound_warnings_dropped: u64,
    pub malformed_warnings_dropped: u64,
    pub stopped: bool,
}

pub(crate) struct EventConfig {
    pub task_attempt: bool,
    pub read_hook: bool,
    pub credential: String,
    pub agent_id: String,
    pub generation: i64,
    pub secrets: Vec<String>,
    pub native_scope: String,
    pub publish_account_quota: bool,
    pub attachment: eliot_plugin::peer::RuntimeAttachment,
    pub start_id: String,
    pub runtime_source: (
        eliot_plugin::peer::journal::Journal,
        watch::Receiver<Option<PeerClient>>,
    ),
}

pub(crate) struct EventHandle {
    pub state: Arc<Mutex<EventProcessor>>,
    pub worker: JoinHandle<Result<()>>,
}

pub(crate) fn spawn(
    mut frames: NativeFrameReceiver<NativeFrame>,
    stream: watch::Receiver<StreamState>,
    native: NativeClient,
    host: PeerClient,
    config: EventConfig,
) -> EventHandle {
    let attachment = config.attachment.clone();
    let start_id = config.start_id.clone();
    let journal = config.runtime_source.0.clone();
    let mut events = EventProcessor::new(native, host, config);
    let mut publication = events.sink.start_agent_publication(EVENT_DEADLINE);
    let state = Arc::new(Mutex::new(events));
    let worker = tokio::spawn({
        let state = state.clone();
        async move {
            let mut lost = false;
            loop {
                let frame = tokio::select! {
                    error = async {
                        match &mut publication {
                            Some(p) => eliot_plugin::peer::AgentPublicationState::wait_for_failure(p).await,
                            None => std::future::pending().await,
                        }
                    } => {
                        let mut events = state.lock().await;
                        events.status.failure = Some(error.message.to_string());
                        events.status.source_unknown = true;
                        events.health("error").await;
                        return Err(error);
                    }
                    result = attachment.wait_for_loss(), if !lost => {
                        result?;
                        lost = true;
                        if state.lock().await.status.active_turn_id.is_none() { break; }
                        continue;
                    }
                    frame = frames.recv() => frame,
                };
                let mut events = state.lock().await;
                let Some(frame) = frame else {
                    events.compaction = None;
                    if events.stopping {
                        events.finish_stop().await?;
                        return events.sink.publication_barrier().await;
                    }
                    let reason = format!("Codex stream ended: {:?}", *stream.borrow());
                    let _ = events.record_gap(&reason).await;
                    events.health("stale").await;
                    return Err(Error::new(ErrorCode::Unknown, reason));
                };
                if let Err(error) = events.frame(frame).await {
                    let reason = format!("Invalid Codex event: {}", error.code);
                    events
                        .stream_source()
                        .note_event_failure(&error, &reason)
                        .await;
                }
                if lost && events.status.active_turn_id.is_none() {
                    break;
                }
            }
            journal
                .begin(start_id, None, "runtime.deadline.daemon_loss", &json!({}))
                .await
        }
    });
    EventHandle { state, worker }
}
impl EventHandle {
    pub async fn drain_native(&mut self) -> Result<()> {
        (&mut self.worker)
            .await
            .map_err(|_| Error::new(ErrorCode::Unknown, "Codex event reader exited"))?
    }
    pub async fn close(&self) {
        self.worker.abort();
    }
}
impl Drop for EventHandle {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

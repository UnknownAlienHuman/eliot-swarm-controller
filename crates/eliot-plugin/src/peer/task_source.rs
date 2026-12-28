//! Publish durable Task source frames in order across daemon attachments.

use super::{CommitSink, PeerClient, journal};
use eliot_core::api::{TaskTurnCommand, TaskTurnControlReceipt, TaskTurnControlState};
use eliot_core::{
    CommandScope, Error, ErrorCode, NativeEvent, Result, SecretPolicy, TaskInputCorrections,
    TaskSourceBatch,
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};

#[cfg(windows)]
pub type TaskClock = u64;
#[cfg(not(windows))]
pub type TaskClock = std::time::Instant;

pub fn task_clock_now() -> Result<TaskClock> {
    #[cfg(windows)]
    {
        crate::native_transport::process_birth_boundary()
    }
    #[cfg(not(windows))]
    {
        Ok(std::time::Instant::now())
    }
}

pub fn task_active_elapsed_ms(start: TaskClock, end: TaskClock) -> Option<u64> {
    #[cfg(windows)]
    {
        end.checked_sub(start).map(|ticks| ticks / 10_000)
    }
    #[cfg(not(windows))]
    {
        u64::try_from(end.checked_duration_since(start)?.as_millis()).ok()
    }
}

/// Never rewrite a binding. Only string values in the event body can be masked.
pub fn redact(policy: &SecretPolicy, native_id: &str, data: &mut Value) -> Result<()> {
    if policy.contains_native_key(data) || policy.contains_sensitive_output(native_id) {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "Task native fact has a secret source binding",
        ));
    }
    policy.redact_values(data);
    Ok(())
}

/// An unknown native effect is returned to the caller, never retained as a
/// settled control fact. The adapter binds the notice to its input scope.
pub async fn control_receipt(
    command: TaskTurnCommand,
    state: TaskTurnControlState,
    retain: impl AsyncFnOnce(NativeEvent) -> Result<()>,
) -> Result<Value> {
    let receipt = TaskTurnControlReceipt {
        scope: command.scope,
        turn_id: command.turn_id,
        state,
        terminal_outcome: None,
    };
    if state != TaskTurnControlState::Unknown {
        retain(NativeEvent {
            kind: "turn.notice".into(),
            native_id: receipt.native_id(),
            data: receipt.source_data()?,
            ts: None,
        })
        .await?;
    }
    serde_json::to_value(receipt)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task turn receipt encoding failed"))
}

pub fn shutdown_interrupt(stop: &CommandScope, turn_id: &str) -> NativeEvent {
    NativeEvent {
        kind: "turn.notice".into(),
        native_id: stop.op_id.clone(),
        data: json!({"code":"task_shutdown_interrupt", "turn_id":turn_id, "stop":stop}),
        ts: None,
    }
}

pub fn correction_receipt(
    input: &TaskInputCorrections,
    turn_id: impl serde::Serialize,
) -> NativeEvent {
    NativeEvent {
        kind: "turn.notice".into(),
        native_id: input.native_id(),
        data: json!({"code":"task_correction_receipt", "input":input, "turn_id":turn_id}),
        ts: None,
    }
}

pub fn batch(scope: CommandScope, events: Vec<NativeEvent>) -> Result<TaskSourceBatch> {
    let first = events
        .first()
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Empty Task source batch"))?;
    Ok(TaskSourceBatch {
        batch_id: eliot_core::task_revision_digest(
            format!("{}\0{}", scope.op_id, first.native_id).as_bytes(),
        ),
        scope,
        cursor: Some(first.native_id.clone()),
        events,
    })
}

/// One ordered journal publisher per Runtime, shared by native intake and control receipts.
#[derive(Clone)]
pub struct TaskPublisher {
    pub journal: journal::Journal,
    sink: std::sync::Arc<CommitSink>,
    // Watch versions wake the workers; only the journal proves settlement.
    retained: watch::Sender<()>,
    published: watch::Receiver<()>,
    budget: Duration,
}

impl TaskPublisher {
    pub fn start(
        journal: journal::Journal,
        credential: String,
        peer: PeerClient,
        daemon: watch::Receiver<Option<PeerClient>>,
        budget: Duration,
        harness: &str,
    ) -> (Self, tokio::task::JoinHandle<Result<()>>) {
        let (retained, retained_rx) = watch::channel(());
        let (published, published_rx) = watch::channel(());
        let worker = tokio::spawn(publish(
            journal.clone(),
            credential.clone(),
            retained_rx,
            daemon,
            published,
            budget,
            harness.to_owned(),
        ));
        let source = Self {
            journal,
            sink: std::sync::Arc::new(CommitSink::new(peer, credential)),
            retained,
            published: published_rx,
            budget,
        };
        (source, worker)
    }

    pub async fn retain(&self, scope: CommandScope, events: Vec<NativeEvent>) -> Result<()> {
        self.sink
            .retain_task(batch(scope, events)?, &self.journal)
            .await?;
        self.retained.send_replace(());
        Ok(())
    }

    pub async fn require_settled(&self, harness: &str) -> Result<()> {
        require_settled(
            &self.journal,
            self.published.clone(),
            self.budget,
            &format!("{harness} Task source has unacknowledged facts"),
        )
        .await
    }
}

pub async fn require_settled(
    journal: &journal::Journal,
    mut published: watch::Receiver<()>,
    ack_budget: Duration,
    unacknowledged: &str,
) -> Result<()> {
    let until = Instant::now() + ack_budget;
    loop {
        if journal.is_settled().await? {
            return Ok(());
        }
        match timeout_at(until, published.changed()).await {
            Ok(Ok(())) => continue,
            // The final durable ACK can race the notification channel closing.
            // Only an empty journal proves settlement, not sender closure.
            Ok(Err(_)) if journal.is_settled().await? => return Ok(()),
            _ => return Err(Error::new(ErrorCode::Unknown, unacknowledged)),
        }
    }
}

async fn publish(
    journal: journal::Journal,
    credential: String,
    mut retained: watch::Receiver<()>,
    mut daemon: watch::Receiver<Option<PeerClient>>,
    published: watch::Sender<()>,
    ack_budget: Duration,
    harness: String,
) -> Result<()> {
    let attachment_closed = |_| {
        Error::new(
            ErrorCode::TransportClosed,
            format!("{harness} Runtime attachment closed"),
        )
    };
    loop {
        let client = daemon
            .wait_for(|peer| peer.as_ref().is_some_and(|peer| !peer.is_retired()))
            .await
            .map_err(attachment_closed)?
            .clone()
            .expect("attachment checked");
        let sink = CommitSink::new(client, credential.clone());
        retained.borrow_and_update();
        let result = tokio::select! {
            biased;
            changed = daemon.changed() => {
                changed.map_err(attachment_closed)?;
                continue;
            }
            result = async {
                for (frame, digest, batch) in journal.pending().await? {
                    let journal::Batch::Task(batch) = batch else {
                        return Err(Error::new(ErrorCode::SourceIntegrity, format!("{harness} Task journal contains a non-Task frame")));
                    };
                    sink.publish_retained_task(batch, frame, digest, &journal, Instant::now() + ack_budget).await?;
                    published.send_replace(());
                }
                Ok::<_, Error>(())
            } => result,
        };
        if let Err(error) = result {
            if sink.peer_retired()
                || matches!(
                    error.code,
                    ErrorCode::TransportClosed | ErrorCode::TransportWrite
                )
            {
                daemon.changed().await.map_err(attachment_closed)?;
                continue;
            }
            return Err(error);
        }
        tokio::select! {
            changed = daemon.changed() => {
                if changed.is_err() { return Ok(()); }
            }
            changed = retained.changed() => {
                if changed.is_err() { return Ok(()); }
            }
        }
    }
}

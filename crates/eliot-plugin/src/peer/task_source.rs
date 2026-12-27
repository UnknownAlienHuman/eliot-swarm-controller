//! Publish durable Task source frames in order across daemon attachments.

use super::{CommitSink, PeerClient, journal};
use eliot_core::{CommandScope, Error, ErrorCode, NativeEvent, Result, TaskSourceBatch};
use std::{borrow::Cow, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};

pub struct PublicationErrors {
    pub attachment_closed: Cow<'static, str>,
    pub non_task_frame: Cow<'static, str>,
}

/// One ordered journal publisher per Runtime, shared by native intake and control receipts.
#[derive(Clone)]
pub struct TaskPublisher {
    pub journal: journal::Journal,
    sink: std::sync::Arc<CommitSink>,
    retained: watch::Sender<u64>,
    published: watch::Receiver<bool>,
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
        let (retained, retained_rx) = watch::channel(0);
        let (published, published_rx) = watch::channel(false);
        let worker = tokio::spawn(publish(
            journal.clone(),
            credential.clone(),
            retained_rx,
            daemon,
            published,
            budget,
            PublicationErrors {
                attachment_closed: format!("{harness} Runtime attachment closed").into(),
                non_task_frame: format!("{harness} Task journal contains a non-Task frame").into(),
            },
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
        let native_id = events
            .first()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Empty Task source batch"))?
            .native_id
            .clone();
        let batch = TaskSourceBatch {
            batch_id: eliot_core::task_revision_digest(
                format!("{}\0{native_id}", scope.op_id).as_bytes(),
            ),
            scope,
            cursor: Some(native_id),
            events,
        };
        self.sink.retain_task(batch, &self.journal).await?;
        self.retained
            .send_modify(|sequence| *sequence = sequence.wrapping_add(1));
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
    mut published: watch::Receiver<bool>,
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

pub async fn publish(
    journal: journal::Journal,
    credential: String,
    mut retained: watch::Receiver<u64>,
    mut daemon: watch::Receiver<Option<PeerClient>>,
    published: watch::Sender<bool>,
    ack_budget: Duration,
    errors: PublicationErrors,
) -> Result<()> {
    let attachment_closed =
        |_| Error::new(ErrorCode::TransportClosed, errors.attachment_closed.clone());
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
                        return Err(Error::new(ErrorCode::SourceIntegrity, errors.non_task_frame.clone()));
                    };
                    sink.publish_retained_task(batch, frame, digest, &journal, Instant::now() + ack_budget).await?;
                    published.send_modify(|value| *value = !*value);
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

//! Publish durable Task source frames in order across daemon attachments.

use super::{CommitSink, PeerClient, journal};
use eliot_core::{Error, ErrorCode, Result};
use std::{borrow::Cow, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};

pub struct PublicationErrors {
    pub attachment_closed: Cow<'static, str>,
    pub non_task_frame: Cow<'static, str>,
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

//! Publish exact producer-owned Agent source records independently of native intake.

use super::{CommitSink, batch_params, journal};
use eliot_core::{BatchAck, Error, ErrorCode, Result, SourceBatch};
use std::time::Duration;
use tokio::{
    sync::watch,
    time::{Instant, timeout_at},
};

pub(super) struct AgentIngress {
    retained: watch::Sender<u64>,
    progress: AgentPublication,
}

#[derive(Clone)]
pub struct AgentPublication(watch::Receiver<Option<(u64, Result<BatchAck>)>>);

impl AgentPublication {
    /// A later successful acknowledgement proves the settled prefix. An error
    /// is sticky: the publisher does not silently skip the failed record.
    pub fn settled(&self, frame: u64) -> Option<Result<()>> {
        let status = self.0.borrow();
        let (seq, result) = status.as_ref()?;
        if *seq < frame {
            return result.is_err().then(|| Err(lost()));
        }
        if *seq > frame {
            return Some(Ok(()));
        }
        Some(result.as_ref().map(|_| ()).map_err(Clone::clone))
    }

    pub async fn await_prefix(mut self, frame: u64, deadline: Instant) -> Result<()> {
        use tokio::time::timeout_at;
        loop {
            if let Some(settled) = self.settled(frame) {
                return settled;
            }
            if !matches!(timeout_at(deadline, self.changed()).await, Ok(true)) {
                return self.settled(frame).unwrap_or_else(|| Err(lost()));
            }
        }
    }

    pub async fn changed(&mut self) -> bool {
        self.0.changed().await.is_ok()
    }

    pub(super) async fn await_exact(mut self, frame: u64, deadline: Instant) -> Result<BatchAck> {
        timeout_at(deadline, async {
            loop {
                if let Some((seq, result)) = self.0.borrow().as_ref() {
                    if *seq == frame {
                        return result.clone();
                    }
                    if *seq > frame || result.is_err() {
                        return Err(lost());
                    }
                }
                if !self.changed().await {
                    return Err(lost());
                }
            }
        })
        .await
        .map_err(|_| lost())?
    }
}

fn lost() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "Agent source acknowledgement is unresolved",
    )
}

impl CommitSink {
    pub fn agent_progress(&self) -> Option<AgentPublication> {
        self.agent_ingress
            .as_ref()
            .map(|ingress| ingress.progress.clone())
    }

    /// Retain in the bounded producer journal, then wake the single publisher.
    /// The frame number is not a Store ACK.
    pub async fn retain_agent_fact(&self, mut batch: SourceBatch) -> Result<u64> {
        self.check_batch_events(&mut batch.events)?;
        let source = self.agent_journal.as_ref().ok_or_else(lost)?;
        let ingress = self.agent_ingress.as_ref().ok_or_else(lost)?;
        if let Some(Err(error)) = ingress.progress.settled(u64::MAX) {
            return Err(error);
        }
        if ingress.retained.is_closed() {
            return Err(lost());
        }
        let (_, frame, _) = Self::retain_producer_agent_batch(source, batch).await?;
        ingress.retained.send_replace(frame);
        Ok(frame)
    }

    /// Only this publisher sends, acknowledges and rejects Agent source facts.
    pub fn agent_fact_publisher(
        &mut self,
        budget: Duration,
    ) -> Option<impl std::future::Future<Output = Result<()>> + Send + 'static> {
        if self.agent_ingress.is_some() {
            return None;
        }
        let source = self.agent_journal.clone()?;
        let sink = Self::new(self.client.clone(), self.credential.clone());
        let (retained, mut intake) = watch::channel(0);
        let (results, progress) = watch::channel(None);
        self.agent_ingress = Some(AgentIngress {
            retained,
            progress: AgentPublication(progress),
        });
        Some(async move {
            loop {
                if intake.has_changed().is_err() {
                    return Ok(());
                }
                intake.borrow_and_update();
                for (frame, digest, record) in source.journal.pending().await? {
                    if !source.journal.is_producer_source(frame).await? {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Agent publisher cannot send a frame without producer custody",
                        ));
                    }
                    let batch = match record {
                        journal::Batch::Agent { batch, .. }
                        | journal::Batch::Child { batch, .. } => batch,
                        journal::Batch::Task(_) => {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "Agent publisher observed an unrelated Task source frame",
                            ));
                        }
                    };
                    let params = batch_params(&batch)?;
                    if journal::digest(&params)? != digest {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Retained Agent source digest differs",
                        ));
                    }
                    let result = match sink
                        .publish_producer_agent_batch(
                            &source,
                            params,
                            frame,
                            digest,
                            Instant::now() + budget,
                            Some(intake.clone()),
                        )
                        .await
                    {
                        Ok(ack) => {
                            sink.settle_agent_fact(&source.journal, frame, digest, &batch, ack)
                                .await
                        }
                        Err(error) => Err(error),
                    };
                    let failure = result.as_ref().err().cloned();
                    results.send_replace(Some((frame, result)));
                    if let Some(error) = failure {
                        return Err(error);
                    }
                }
                if intake.changed().await.is_err() {
                    return Ok(());
                }
            }
        })
    }

    async fn settle_agent_fact(
        &self,
        journal: &journal::Journal,
        frame: u64,
        digest: [u8; 32],
        batch: &SourceBatch,
        ack: BatchAck,
    ) -> Result<BatchAck> {
        self.validate_agent_ack(
            batch.events.len(),
            batch
                .events
                .iter()
                .filter(|event| event.kind == eliot_core::UNCLASSIFIED_NATIVE_EVENT)
                .count() as i64,
            &batch.cursor,
            &ack,
        )?;
        super::super::session::validate_stream_control_ack(batch, &ack)?;
        journal.ack(frame, digest, &ack).await?;
        if !ack.refused_native_fields.is_empty() {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Store refused an unbindable native event field",
            )
            .with_where("plugin.events.put"));
        }
        Ok(ack)
    }
}

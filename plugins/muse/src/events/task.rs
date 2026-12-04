//! Scoped journal intake for events produced by the MSP session.

use eliot_core::{
    CommandScope, Error, ErrorCode, NativeEvent, Result, SecretPolicy, TaskSourceBatch,
};
use eliot_plugin::{
    CommitSink, PeerClient,
    peer::journal::{Batch, Journal},
};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, timeout_at},
};

const ACK_BUDGET: Duration = Duration::from_secs(25);

#[derive(Clone)]
pub(crate) struct TaskSource(Arc<Source>);

struct Source {
    scope: CommandScope,
    journal: Journal,
    sink: CommitSink,
    policy: SecretPolicy,
    pending: watch::Sender<u64>,
    published: watch::Receiver<()>,
    publisher: JoinHandle<Result<()>>,
    activity: Mutex<Activity>,
}

#[derive(Default)]
struct Activity {
    turn: Option<(ActiveInstant, u64)>,
    tools: HashMap<String, ActiveInstant>,
}

#[derive(Clone, Copy)]
pub(crate) struct ActiveInstant {
    #[cfg(windows)]
    clock: u64,
    #[cfg(not(windows))]
    clock: std::time::Instant,
}

impl ActiveInstant {
    pub(crate) fn now() -> Result<Self> {
        #[cfg(windows)]
        let clock = eliot_plugin::native_transport::process_birth_boundary()?;
        #[cfg(not(windows))]
        let clock = std::time::Instant::now();
        Ok(Self { clock })
    }

    pub(crate) fn elapsed_ms(self) -> Result<u64> {
        let now = Self::now()?;
        #[cfg(windows)]
        let elapsed = now
            .clock
            .checked_sub(self.clock)
            .map(|ticks| ticks / 10_000);
        #[cfg(not(windows))]
        let elapsed = now
            .clock
            .checked_duration_since(self.clock)
            .and_then(|span| u64::try_from(span.as_millis()).ok());
        elapsed.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Runtime active clock regressed",
            )
        })
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.publisher.abort();
    }
}

impl TaskSource {
    pub(crate) fn new(
        scope: CommandScope,
        journal: Journal,
        daemon: watch::Receiver<Option<PeerClient>>,
        peer: PeerClient,
        credential: String,
        policy: SecretPolicy,
    ) -> Self {
        let (pending, retained) = watch::channel(0);
        let (committed, published) = watch::channel(());
        let publisher = tokio::spawn(publish(
            journal.clone(),
            credential.clone(),
            daemon,
            retained,
            committed,
        ));
        Self(Arc::new(Source {
            scope,
            journal,
            sink: CommitSink::new(peer, credential),
            policy,
            pending,
            published,
            publisher,
            activity: Mutex::new(Activity::default()),
        }))
    }

    pub(crate) fn bind_turn_budget(&self, budget: u64) -> Result<()> {
        let mut activity = self.0.activity.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Runtime activity is unavailable",
            )
        })?;
        activity.turn = Some((ActiveInstant::now()?, budget));
        Ok(())
    }

    pub(crate) fn work_time_left(&self, tool_limit: u64) -> Result<Option<u64>> {
        let activity = self.0.activity.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Runtime activity is unavailable",
            )
        })?;
        let Some((turn, turn_limit)) = activity.turn else {
            return Ok(None);
        };
        let mut left = turn_limit.saturating_sub(turn.elapsed_ms()?);
        for clock in activity.tools.values() {
            left = left.min(tool_limit.saturating_sub(clock.elapsed_ms()?));
        }
        Ok(Some(left))
    }

    pub(super) async fn retain(
        &self,
        kind: &str,
        native_id: String,
        mut data: Value,
    ) -> Result<()> {
        if self.0.publisher.is_finished() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Task source publisher ended",
            ));
        }
        let policy = &self.0.policy;
        if policy.contains_native_key(&data) || policy.contains_native_secret(&native_id) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Muse Task event binding contains a credential",
            ));
        }
        {
            let mut activity = self.0.activity.lock().map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse Runtime activity is unavailable",
                )
            })?;
            match (kind, data["item_id"].as_str()) {
                ("tool.started", Some(id)) => {
                    activity
                        .tools
                        .entry(id.to_owned())
                        .or_insert(ActiveInstant::now()?);
                }
                ("tool.completed", Some(id)) => {
                    activity.tools.remove(id);
                }
                ("turn.completed", _) => {
                    if let Some((started, _)) = activity.turn {
                        data["active_elapsed_ms"] = Value::from(started.elapsed_ms()?);
                    }
                    *activity = Activity::default();
                }
                _ => {}
            }
        }
        policy.redact_values(&mut data);
        let scope = &self.0.scope;
        let batch = TaskSourceBatch {
            scope: scope.clone(),
            batch_id: eliot_core::task_revision_digest(
                format!("{}\0{native_id}", scope.op_id).as_bytes(),
            ),
            cursor: Some(native_id.clone()),
            events: vec![NativeEvent {
                kind: kind.to_owned(),
                native_id,
                data,
                ts: None,
            }],
        };
        self.0.sink.retain_task(batch, &self.0.journal).await?;
        self.0
            .pending
            .send_modify(|count| *count = count.wrapping_add(1));
        Ok(())
    }

    pub(super) async fn require_settled(&self) -> Result<()> {
        let mut published = self.0.published.clone();
        let until = Instant::now() + ACK_BUDGET;
        while !self.0.journal.pending().await?.is_empty() {
            if !matches!(timeout_at(until, published.changed()).await, Ok(Ok(()))) {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Muse Task source has unacknowledged facts",
                ));
            }
        }
        Ok(())
    }
}

async fn publish(
    journal: Journal,
    credential: String,
    mut attachment: watch::Receiver<Option<PeerClient>>,
    mut retained: watch::Receiver<u64>,
    committed: watch::Sender<()>,
) -> Result<()> {
    loop {
        let client = attachment
            .wait_for(|client| client.as_ref().is_some_and(|peer| !peer.is_retired()))
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::TransportClosed,
                    "Muse Task source attachment closed",
                )
            })?
            .clone()
            .expect("live attachment checked");
        let sink = CommitSink::new(client, credential.clone());
        retained.borrow_and_update();
        let result = tokio::select! {
            biased;
            changed = attachment.changed() => {
                if changed.is_err() { return Ok(()); }
                continue;
            }
            result = async {
                for (frame, digest, batch) in journal.pending().await? {
                    let Batch::Task(batch) = batch else {
                        return Err(Error::new(ErrorCode::SourceIntegrity, "Muse Task journal contains another source"));
                    };
                    sink.publish_retained_task(batch, frame, digest, &journal, Instant::now() + ACK_BUDGET).await?;
                    committed.send_replace(());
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
                if attachment.changed().await.is_err() {
                    return Ok(());
                }
                continue;
            }
            return Err(error);
        }
        tokio::select! {
            changed = attachment.changed() => { if changed.is_err() { return Ok(()); } }
            changed = retained.changed() => { if changed.is_err() { return Ok(()); } }
        }
    }
}

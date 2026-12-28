//! Scoped journal intake for events produced by the MSP session.

use eliot_core::{
    CommandScope, Error, ErrorCode, NativeEvent, Result, SecretPolicy, TaskInputCorrections,
    TaskSourceBatch,
};
use eliot_plugin::{
    CommitSink, PeerClient,
    peer::{
        journal::Journal,
        task_source::{self, PublicationErrors},
    },
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle};

const ACK_BUDGET: Duration = Duration::from_secs(25);

#[derive(Clone)]
pub(crate) struct TaskSource(Arc<Source>);

struct Source {
    scope: CommandScope,
    journal: Journal,
    sink: CommitSink,
    policy: SecretPolicy,
    pending: watch::Sender<u64>,
    published: watch::Receiver<bool>,
    publisher: JoinHandle<Result<()>>,
    turn_started_at: Mutex<Option<ActiveInstant>>,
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
        let (committed, published) = watch::channel(false);
        let publisher = tokio::spawn(task_source::publish(
            journal.clone(),
            credential.clone(),
            retained,
            daemon,
            committed,
            ACK_BUDGET,
            PublicationErrors {
                attachment_closed: "Muse Task source attachment closed".into(),
                non_task_frame: "Muse Task journal contains another source".into(),
            },
        ));
        Self(Arc::new(Source {
            scope,
            journal,
            sink: CommitSink::new(peer, credential),
            policy,
            pending,
            published,
            publisher,
            turn_started_at: Mutex::new(None),
        }))
    }

    pub(super) fn scope(&self) -> &CommandScope {
        &self.0.scope
    }

    pub(super) async fn input_operation(
        &self,
        scope: &CommandScope,
        raw: &Value,
    ) -> Result<String> {
        self.0.journal.task_input_operation(scope, raw).await
    }

    pub(super) fn start_turn_clock(&self) -> Result<()> {
        let mut started_at = self.0.turn_started_at.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Runtime turn clock is unavailable",
            )
        })?;
        *started_at = Some(ActiveInstant::now()?);
        Ok(())
    }

    pub(super) async fn retain(&self, kind: &str, native_id: String, data: Value) -> Result<()> {
        self.retain_scoped(None, kind, native_id, data).await
    }

    pub(super) async fn retain_scoped(
        &self,
        scope: Option<&CommandScope>,
        kind: &str,
        native_id: String,
        data: Value,
    ) -> Result<()> {
        let event = NativeEvent {
            kind: kind.to_owned(),
            native_id,
            data,
            ts: None,
        };
        self.retain_events_scoped(vec![event], scope).await
    }

    pub(super) async fn retain_turn_correction(
        &self,
        scope: &CommandScope,
        native_id: String,
        data: Value,
        input: &TaskInputCorrections,
    ) -> Result<()> {
        let turn_id = data["turn_id"]
            .as_str()
            .filter(|turn| !turn.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse Task correction requires an exact turn",
                )
            })?;
        if data["command_id"] != input.operation_id {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task correction names a different input",
            ));
        }
        let receipt = NativeEvent {
            kind: "turn.notice".to_owned(),
            native_id: input.native_id(),
            data: json!({"code":"task_correction_receipt", "input":input, "turn_id":turn_id}),
            ts: None,
        };
        let start = NativeEvent {
            kind: "turn.started".to_owned(),
            native_id,
            data,
            ts: None,
        };
        self.retain_events_scoped(vec![start, receipt], Some(scope))
            .await
    }

    async fn retain_events_scoped(
        &self,
        mut events: Vec<NativeEvent>,
        exact_scope: Option<&CommandScope>,
    ) -> Result<()> {
        if self.0.publisher.is_finished() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Task source publisher ended",
            ));
        }
        let policy = &self.0.policy;
        for event in &mut events {
            if policy.contains_native_key(&event.data)
                || policy.contains_native_secret(&event.native_id)
            {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Muse Task event binding contains a credential",
                ));
            }
            if event.kind == "turn.completed" {
                let mut started_at = self.0.turn_started_at.lock().map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Muse Runtime turn clock is unavailable",
                    )
                })?;
                if let Some(started) = *started_at {
                    event.data["active_elapsed_ms"] = Value::from(started.elapsed_ms()?);
                    *started_at = None;
                }
            }
            policy.redact_values(&mut event.data);
        }
        let native_id = events[0].native_id.clone();
        let scope = exact_scope.unwrap_or_else(|| self.scope());
        if scope.task != self.0.scope.task
            || scope.r#gen != self.0.scope.r#gen
            || scope.attempt_id != self.0.scope.attempt_id
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task event names a different Attempt",
            ));
        }
        let batch = TaskSourceBatch {
            scope: scope.clone(),
            batch_id: eliot_core::task_revision_digest(
                format!("{}\0{native_id}", scope.op_id).as_bytes(),
            ),
            cursor: Some(native_id),
            events,
        };
        self.0.sink.retain_task(batch, &self.0.journal).await?;
        self.0
            .pending
            .send_modify(|count| *count = count.wrapping_add(1));
        Ok(())
    }

    pub(super) async fn require_settled(&self) -> Result<()> {
        task_source::require_settled(
            &self.0.journal,
            self.0.published.clone(),
            ACK_BUDGET,
            "Muse Task source has unacknowledged facts",
        )
        .await
    }
}

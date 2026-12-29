//! Scoped journal intake for events produced by the MSP session.

use eliot_core::{
    CommandScope, Error, ErrorCode, NativeEvent, Result, SecretPolicy, TaskInputCorrections,
};
use eliot_plugin::{
    PeerClient,
    peer::{
        journal::Journal,
        task_source::{self, TaskClock, TaskPublisher},
    },
};
use serde_json::Value;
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
    publisher: TaskPublisher,
    policy: SecretPolicy,
    worker: JoinHandle<Result<()>>,
    turn_started_at: Mutex<Option<TaskClock>>,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.worker.abort();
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
        let (publisher, worker) =
            TaskPublisher::start(journal, credential, peer, daemon, ACK_BUDGET, "Muse");
        Self(Arc::new(Source {
            scope,
            policy,
            publisher,
            worker,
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
        self.0
            .publisher
            .journal
            .task_input_operation(scope, raw)
            .await
    }

    pub(super) fn start_turn_clock(&self) -> Result<()> {
        let mut started_at = self.0.turn_started_at.lock().map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Runtime turn clock is unavailable",
            )
        })?;
        *started_at = Some(task_source::task_clock_now()?);
        Ok(())
    }

    pub(super) async fn retain(&self, kind: &str, native_id: String, data: Value) -> Result<()> {
        let event = NativeEvent {
            kind: kind.into(),
            native_id,
            data,
            ts: None,
        };
        self.retain_events(self.scope(), vec![event]).await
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
        let receipt = task_source::correction_receipt(input, turn_id);
        let start = NativeEvent {
            kind: "turn.started".to_owned(),
            native_id,
            data,
            ts: None,
        };
        self.retain_events(scope, vec![start, receipt]).await
    }

    pub(super) async fn retain_events(
        &self,
        scope: &CommandScope,
        mut events: Vec<NativeEvent>,
    ) -> Result<()> {
        if self.0.worker.is_finished() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse Task source publisher ended",
            ));
        }
        for event in &mut events {
            task_source::redact(&self.0.policy, &event.native_id, &mut event.data)?;
            if event.kind == "turn.completed" {
                let mut started_at = self.0.turn_started_at.lock().map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Muse Runtime turn clock is unavailable",
                    )
                })?;
                if let Some(started) = *started_at {
                    let now = task_source::task_clock_now()?;
                    let elapsed =
                        task_source::task_active_elapsed_ms(started, now).ok_or_else(|| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "Muse Runtime active clock regressed",
                            )
                        })?;
                    event.data["active_elapsed_ms"] = Value::from(elapsed);
                    *started_at = None;
                }
            }
        }
        if scope.task != self.0.scope.task
            || scope.r#gen != self.0.scope.r#gen
            || scope.attempt_id != self.0.scope.attempt_id
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Muse Task event names a different Attempt",
            ));
        }
        self.0.publisher.retain(scope.clone(), events).await
    }

    pub(super) async fn require_settled(&self) -> Result<()> {
        self.0.publisher.require_settled("Muse").await
    }
}

mod actor;
mod hooks;

pub(crate) use actor::*;
pub(crate) use hooks::TOOL_HOOK_TIMEOUT_SECONDS;

use eliot_core::{
    CommandScope, Error, ErrorCode, NativeEvent, Result, SecretPolicy, TaskInputCorrections,
};
use eliot_plugin::{
    PeerClient,
    peer::{
        journal::Journal,
        task_source::{self, TaskPublisher},
    },
};
use serde_json::Value;
use std::sync::Arc;

pub(crate) type TaskSource = Arc<Source>;

pub(crate) struct Source {
    pub role: Option<eliot_core::AttemptRole>,
    pub scope: CommandScope,
    pub publisher: TaskPublisher,
    worker: tokio::task::JoinHandle<Result<()>>,
    policy: SecretPolicy,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl Source {
    pub fn start(
        task: &eliot_core::TaskAttemptStartParams,
        journal: Journal,
        credential: String,
        peer: PeerClient,
        daemon: tokio::sync::watch::Receiver<Option<PeerClient>>,
        policy: SecretPolicy,
    ) -> TaskSource {
        let (publisher, worker) = TaskPublisher::start(
            journal,
            credential,
            peer,
            daemon,
            eliot_plugin::session::EVENT_DEADLINE,
            "Claude",
        );
        Arc::new(Self {
            scope: task.scope.clone(),
            role: task.role,
            publisher,
            worker,
            policy,
        })
    }

    pub fn check_scope(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        if scope.execution_scope() != self.scope.execution_scope() {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Claude command names another Attempt",
            ));
        }
        Ok(())
    }

    pub async fn retain(
        &self,
        kind: &str,
        native_id: String,
        mut data: Value,
        input: Option<&TaskInput>,
    ) -> Result<()> {
        if eliot_core::TaskSourceBatch::is_progress_kind(kind) {
            return Ok(());
        }
        if self.worker.is_finished() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Claude Task publisher ended",
            ));
        }
        task_source::redact(&self.policy, &native_id, &mut data)?;
        let mut events = vec![NativeEvent {
            kind: kind.into(),
            native_id,
            data,
            ts: None,
        }];
        if kind == "turn.started"
            && let Some(corrections) = input.and_then(|input| input.corrections.as_ref())
        {
            events.push(task_source::correction_receipt(
                corrections,
                &events[0].data["turn_id"],
            ));
        }
        let scope = input.map_or(&self.scope, |input| &input.scope);
        self.publisher.retain(scope.clone(), events).await
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TaskInput {
    pub scope: CommandScope,
    pub previous_turn_id: Option<String>,
    pub corrections: Option<TaskInputCorrections>,
}

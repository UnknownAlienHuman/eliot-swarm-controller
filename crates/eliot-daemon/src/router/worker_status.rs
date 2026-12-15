//! Worker status and failure reporting through the Router.

use super::Router;
use crate::{logging, workspace_git::ProjectReadbackEvent};
use eliot_core::{
    Error, SecretPolicy,
    api::{WorkerTaskStatus, truncate_bytes},
};
use std::{sync::Arc, time::Duration};

pub(super) const WORKER_NAMES: &[&str] = &[
    "project_operations",
    "trigger_scheduler",
    "maintenance",
    "monitor",
    "git_sampler",
    "attention",
    "mail_reoffer",
    "agent_wake",
    "completion_digest",
    "catalog_refresh",
    "context_notes",
    "work_truth",
    "task_exports",
    Router::TASK_CONTROLLER,
    Router::TASK_PUBLICATION,
    "provider_switch",
    "controller_stalls",
    "task_checkpoints",
];

#[derive(Clone)]
pub(crate) struct WorkerReporter {
    router: Router,
    policy: Arc<SecretPolicy>,
}

impl WorkerReporter {
    pub(crate) fn new(router: Router, policy: Arc<SecretPolicy>) -> Self {
        Self { router, policy }
    }

    pub(crate) fn starting(&self, name: &str) {
        self.router.note_worker_task_starting(name);
    }

    pub(crate) fn running(&self, name: &str) {
        self.router.note_worker_task_running(name);
    }

    pub(crate) fn stopped(&self, name: &str) {
        self.router.note_worker_task_stopped(name);
    }

    pub(crate) fn project_readback(&self, event: ProjectReadbackEvent<'_>) {
        match event {
            ProjectReadbackEvent::Failed { repository, error } => {
                self.project_read_failed(repository, error);
            }
            ProjectReadbackEvent::RevisionSettled { repository, count } => {
                self.project_revision_settled(repository, count);
            }
        }
    }

    fn project_read_failed(&self, repository: &str, error: &Error) {
        logging::record(
            &self.router.secret_policy_snapshot(),
            "daemon.worker_observation_failed",
            &[("worker", "git_sampler"), ("path", repository)],
            Some(error),
        );
    }

    fn project_revision_settled(&self, repository: &str, count: u64) {
        logging::record_debug(
            &self.router.secret_policy_snapshot(),
            "daemon.project_git_revision_settled",
            &[("worker", "git_sampler"), ("path", repository)],
            &[("invalidated_observations", count)],
        );
    }

    pub(crate) fn failed(
        &self,
        name: &str,
        error: &Error,
        restart_count: u32,
        retry_after: Option<Duration>,
    ) {
        let policy = self.router.secret_policy_snapshot();
        let error = error.clone().sanitized(&policy);
        let code = bounded_failure_code(error.code.as_str());
        let cause = format!("{code}: {}", error.message)
            .chars()
            .map(|ch| if ch.is_control() { ' ' } else { ch })
            .collect::<String>();
        let cause = truncate_bytes(&cause, WorkerTaskStatus::MAX_FAILURE_BYTES).0;
        self.router
            .note_worker_task_failed(name, code, cause, restart_count);
        let restart_count = restart_count.to_string();
        let retry_ms = retry_after.map(|delay| delay.as_millis().to_string());
        let mut fields = vec![("worker", name), ("restart_count", restart_count.as_str())];
        if let Some(retry_ms) = retry_ms.as_deref() {
            fields.push(("retry_after_ms", retry_ms));
        }
        logging::record(
            &self.policy,
            if retry_after.is_some() {
                "daemon.worker_restart_scheduled"
            } else {
                "daemon.worker_failed"
            },
            &fields,
            Some(&error),
        );
    }

    pub(crate) async fn attention(&self, name: &str, failures: u32, error: &Error) {
        let code = bounded_failure_code(error.code.as_str());
        let attempt = failures.to_string();
        let fields = [("worker", name), ("attempt", attempt.as_str())];
        logging::record(
            &self.policy,
            "daemon.worker_attention",
            &fields,
            Some(error),
        );
        if let Err(error) = self.router.report_daemon_attention(format!(
            "The {name} worker has failed {failures} times in a row ({code}). Swarm is still retrying. See the daemon log for the failure cause."
        )).await {
            logging::record(&self.policy, "daemon.attention_delivery_failed", &fields, Some(&error));
        }
    }
}

fn bounded_failure_code(code: &str) -> String {
    if code.is_empty() || code.len() > 128 {
        "worker_failed".to_owned()
    } else {
        code.to_owned()
    }
}

//! Copilot's remote Runtime uses the original Store start and Attempt fences.

use super::{Router, now_ms, transient_admission_change};
use crate::git_actions::task_publication::{qualify_cloud_policy, verify_github_integration};
use crate::scripts::process::{ProcessOutcome, local_process_command, run_owned_process};
use eliot_core::api::{ProjectGitHubCliView, ProjectRegistrationView, TaskKind};
use eliot_core::{AttemptRole, CommandScope, Error, ErrorCode, Result, SecretPolicy};
use eliot_store::{
    RemoteProviderStateClass as State, TaskDispatchState, TaskRuntimeIntent, TaskStopProof,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::watch;

pub(super) const HARNESS: &str = "copilot";
const VENDOR: &str = "github-copilot-agent-tasks";
const ACTIVE_POLL_MS: i64 = 5_000;
const UNCONFIRMED_POLL_MS: i64 = 20_000;
const PROVIDER_TIMEOUT: Duration = Duration::from_secs(155);

struct CloudProject {
    owner: String,
    repository: String,
    repository_id: u64,
    credential_locator: String,
    cli: ProjectGitHubCliView,
}

impl CloudProject {
    fn request_binding(&self, scope: &CommandScope) -> Value {
        json!({"scope":scope,"role":"executor","owner":self.owner,"repo":self.repository,
            "repository_id":self.repository_id})
    }

    fn credential(&self) -> Result<String> {
        std::env::var(&self.credential_locator)
            .ok()
            .filter(|value| {
                !value.is_empty() && value.trim() == value && !value.chars().any(char::is_control)
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ProfileError,
                    "The selected Copilot environment SecretRef is unavailable",
                )
            })
    }
}

#[derive(Deserialize)]
struct ProviderReceipt {
    scope: CommandScope,
    op_id: String,
    result: Value,
}

#[derive(Deserialize)]
struct Observation {
    state: String,
    task_id: Option<String>,
    session_id: Option<String>,
    provider_state: Option<String>,
    last_observation: Option<String>,
    head_ref: Option<String>,
    result_oid: Option<String>,
}

impl Router {
    fn cloud_project(&self, project: &ProjectRegistrationView) -> Result<CloudProject> {
        let configured = crate::config::load_project_registration_config(&self.inner.data_root)?
            .into_iter()
            .find(|entry| entry.id == project.id && entry.git == project.git)
            .and_then(|entry| entry.cloud_copilot)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ProfileError,
                    "The Project has no approved cloud_copilot binding",
                )
            })?;
        let publication = project
            .git
            .as_ref()
            .and_then(|git| git.publication.as_ref())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::ProfileError,
                    "The Copilot Project has no approved publication target",
                )
            })?;
        let cli = publication.github_cli.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "The Copilot Project has no approved GitHub CLI",
            )
        })?;
        let endpoint = publication.remotes.get("origin").ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "The Copilot Project has no approved origin",
            )
        })?;
        verify_github_integration(cli, endpoint)?;
        let (owner, repository) = cli
            .repository
            .split_once('/')
            .ok_or_else(provider_unknown)?;
        Ok(CloudProject {
            owner: owner.to_owned(),
            repository: repository.to_owned(),
            repository_id: configured.repository_id,
            credential_locator: configured.credential.locator().to_owned(),
            cli: cli.clone(),
        })
    }

    pub(super) async fn dispatch_cloud_start(
        &self,
        intent: TaskRuntimeIntent,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let scope = &intent.scope;
        if intent.dispatch_state != TaskDispatchState::Planned {
            return self.poll_cloud_runtime(scope, shutdown).await;
        }
        if intent.attempt.role != AttemptRole::Executor || intent.retained_resume {
            return self
                .refuse_task_start(
                    scope,
                    true,
                    None,
                    &Error::new(
                        ErrorCode::Unsupported,
                        "Copilot supports new executor Attempts only",
                    ),
                )
                .await;
        }
        let ready = async {
            if self
                .inner
                .store
                .lock()
                .await
                .task_definition(&scope.task)?
                .1
                .kind
                != TaskKind::Change
            {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "Copilot qualification supports change Tasks only",
                ));
            }
            let (qualification, project, prompt, _) = self.task_start_inputs(&intent).await?;
            let cloud = self.cloud_project(&project)?;
            cloud.credential()?;
            qualify_cloud_policy(
                &project,
                &self.inner.data_root,
                cloud.repository_id,
                self.secret_policy_snapshot(),
                shutdown.clone(),
            )
            .await?;
            if prompt.len() > 32_000 || self.secret_policy_snapshot().contains_text(&prompt) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "The Task card exceeds the cloud prompt bound or contains a secret",
                ));
            }
            Ok::<_, Error>((qualification, project, prompt, cloud))
        }
        .await;
        let (_, project, prompt, cloud) = match ready {
            Ok(input) => input,
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) => return self.refuse_task_start(scope, true, None, &error).await,
        };
        if let Some(detail) = self
            .disk_reserve_blocker(Some(Path::new(&project.checkout)))
            .await?
        {
            return self.defer_task_disk_reserve(scope, detail).await;
        }
        if let Err(error) = self
            .inner
            .workspaces
            .prepare_task_workspace(
                scope,
                AttemptRole::Executor,
                &project,
                intent.workspace.clone(),
                &prompt,
                shutdown.clone(),
            )
            .await
        {
            if transient_admission_change(&error) {
                return Ok(());
            }
            return self.refuse_task_start(scope, false, None, &error).await;
        }
        let marker = format!(
            "swarm:{}:r{}:g{}:executor:{}",
            scope.task, scope.rev, scope.r#gen, scope.attempt_id
        );
        let sending = {
            let mut store = self.inner.store.lock().await;
            store.ensure_task_control_durable()?;
            if !store.executor_start_gate_current(&intent)? {
                drop(store);
                return self
                    .refuse_task_start(
                        scope,
                        true,
                        None,
                        &Error::new(
                            ErrorCode::ProfileError,
                            "Executor Gate basis changed before cloud start",
                        ),
                    )
                    .await;
            }
            store.begin_remote_task_start(
                scope,
                VENDOR,
                &cloud.owner,
                &cloud.repository,
                cloud.repository_id,
                &cloud.credential_locator,
                &marker,
                now_ms(),
            )?
        };
        if !sending {
            return Ok(());
        }
        let reply = self
            .call_copilot(
                &cloud,
                scope,
                "cloud.start",
                json!({"binding": cloud.request_binding(scope), "prompt": prompt}),
                shutdown,
            )
            .await;
        let (observation, status) = match reply {
            Ok(reply) if reply["state"] == "refused" => {
                let mut store = self.inner.store.lock().await;
                let reason = reply["reason"]
                    .as_str()
                    .unwrap_or("Provider refused before create");
                let changed = store.refuse_remote_task_start(scope, reason, now_ms())?;
                self.publish_locked(&changed.events);
                return Ok(());
            }
            Ok(reply) if drop_create_reply(&reply) => (None, "create_reply_dropped"),
            Ok(reply) => (parse_observation(reply), "create_readback_required"),
            Err(_) => (None, "create_outcome_unknown"),
        };
        self.record_cloud_observation(scope, 1, observation, status)
            .await
    }

    pub(super) async fn poll_cloud_runtime(
        &self,
        scope: &CommandScope,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let (runtime, project) = {
            let store = self.inner.store.lock().await;
            store.ensure_task_control_durable()?;
            let Some(runtime) = store.task_remote_runtime(scope)? else {
                return Ok(());
            };
            let intent = store
                .task_runtime_intent(scope)?
                .ok_or_else(provider_unknown)?;
            let project = store.get_project_registration("owner", &intent.project_id)?;
            (runtime, project)
        };
        let cursor = runtime.poll_cursor.saturating_add(1);
        let reply = async {
            let cloud = self.cloud_project(project.as_ref().ok_or_else(provider_unknown)?)?;
            if cloud.repository_id != runtime.repository_id
                || cloud.owner != runtime.repository_owner
                || cloud.repository != runtime.repository_name
                || cloud.credential_locator != runtime.credential_locator
            {
                return Err(provider_unknown());
            }
            let binding = cloud.request_binding(scope);
            let (method, params) = match (&runtime.task_id, &runtime.session_id) {
                (Some(task), Some(session)) => (
                    "cloud.poll",
                    json!({"binding":binding,"task_id":task,"session_id":session}),
                ),
                _ => ("cloud.readback", binding),
            };
            self.call_copilot(&cloud, scope, method, params, shutdown)
                .await
        }
        .await;
        let observation = reply.ok().and_then(parse_observation);
        self.record_cloud_observation(scope, cursor, observation, "provider_readback_unknown")
            .await
    }

    pub(super) async fn stop_cloud_runtime(
        &self,
        intent: &TaskRuntimeIntent,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let (runtime, project) = {
            let store = self.inner.store.lock().await;
            let runtime = store.remote_task_start_for_attempt(
                &intent.scope.task,
                intent.scope.r#gen,
                &intent.scope.attempt_id,
            )?;
            let project = store.get_project_registration("owner", &intent.project_id)?;
            (runtime, project)
        };
        let Some(runtime) = runtime else {
            if intent.intent_kind == eliot_store::TaskIntentKind::Stop {
                let mut store = self.inner.store.lock().await;
                let now = now_ms();
                let stopped = store.record_task_stop_proof(
                    &intent.scope,
                    &TaskStopProof::ConfirmedAbsent {
                        observed_at_ms: now,
                    },
                    None,
                    now,
                )?;
                self.publish_locked(&stopped.events);
            }
            return Ok(());
        };
        if runtime.terminal_id.is_some() {
            return Ok(());
        }
        let mut refused = false;
        if let Some(project) = project
            && let Ok(cloud) = self.cloud_project(&project)
            && cloud.repository_id == runtime.repository_id
            && cloud.owner == runtime.repository_owner
            && cloud.repository == runtime.repository_name
            && cloud.credential_locator == runtime.credential_locator
        {
            // This adapter refuses the request without an external mutation.
            refused = self
                .call_copilot(
                    &cloud,
                    &intent.scope,
                    "cloud.cancel",
                    cloud.request_binding(&intent.scope),
                    shutdown,
                )
                .await
                .is_ok_and(|reply| reply["state"] == "unsupported");
        }
        let detail = if refused {
            "Copilot cancellation is unsupported. Swarm will retain the account slot until exact terminal readback."
        } else {
            "Copilot stop is unconfirmed. Swarm will retain the account slot until exact terminal readback."
        };
        let mut store = self.inner.store.lock().await;
        let now = now_ms();
        let changed = store.mark_remote_task_orphan(&runtime.scope, detail, now, now)?;
        self.publish_locked(&changed.events);
        Ok(())
    }

    async fn record_cloud_observation(
        &self,
        scope: &CommandScope,
        cursor: i64,
        observation: Option<Observation>,
        unknown_state: &str,
    ) -> Result<()> {
        let now = now_ms();
        let mut store = self.inner.store.lock().await;
        let changed = match observation {
            Some(observed) => {
                let state = match observed.state.as_str() {
                    "active" | "created_unresolved" => State::Active,
                    "waiting_input" => State::WaitingInput,
                    "terminal_ok" | "terminal_result_unverified" => State::TerminalOk,
                    "terminal_fail" => State::TerminalFail,
                    "terminal_cancel" => State::TerminalCancel,
                    _ => State::Unknown,
                };
                let changed = store.record_remote_task_observation(
                    scope,
                    observed.task_id.as_deref(),
                    observed.session_id.as_deref(),
                    cursor,
                    observed.last_observation.as_deref(),
                    observed.provider_state.as_deref().or(Some("unmapped")),
                    state,
                    now.saturating_add(ACTIVE_POLL_MS),
                    now,
                )?;
                if state.is_terminal()
                    && let (Some(task), Some(session)) =
                        (observed.task_id.as_deref(), observed.session_id.as_deref())
                {
                    self.publish_locked(&changed.events);
                    let terminal_id = format!("{task}:{session}");
                    let result = observed
                        .head_ref
                        .as_deref()
                        .zip(observed.result_oid.as_deref());
                    store.settle_remote_task_terminal(
                        scope,
                        task,
                        session,
                        &terminal_id,
                        state,
                        result.map(|(branch, _)| branch),
                        result.map(|(_, oid)| oid),
                        now,
                    )?
                } else {
                    changed
                }
            }
            None => store.record_remote_task_observation(
                scope,
                None,
                None,
                cursor,
                None,
                Some(unknown_state),
                State::Unknown,
                now.saturating_add(UNCONFIRMED_POLL_MS),
                now,
            )?,
        };
        self.publish_locked(&changed.events);
        Ok(())
    }

    async fn call_copilot(
        &self,
        cloud: &CloudProject,
        scope: &CommandScope,
        method: &str,
        params: Value,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Value> {
        let program = std::env::current_exe().map_err(|_| provider_unknown())?;
        let secret = cloud.credential()?;
        let secret_policy = Arc::new(SecretPolicy::new([secret.as_str()]));
        let mut command = local_process_command(&program)?;
        command
            .current_dir(&self.inner.data_root)
            .arg("--data-dir")
            .arg(&self.inner.data_root)
            .args(["plugin", "copilot"])
            .env("ELIOT_COPILOT_PROVIDER_TOKEN", &secret)
            .env("ELIOT_COPILOT_GH_PROGRAM", &cloud.cli.program);
        let mut input = Vec::new();
        for (id, method, params) in [
            (
                "initialize",
                "initialize",
                json!({"protocol":"eliot-plugin/1"}),
            ),
            (scope.op_id.as_str(), method, params),
            ("shutdown", "shutdown", json!({})),
        ] {
            serde_json::to_writer(
                &mut input,
                &json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
            )
            .map_err(|_| provider_unknown())?;
            input.push(b'\n');
        }
        match run_owned_process(
            command,
            input,
            PROVIDER_TIMEOUT,
            secret_policy.clone(),
            shutdown,
        )
        .await
        {
            ProcessOutcome::Completed(output)
                if output.custody_proven() && output.stdout_complete =>
            {
                let text = std::str::from_utf8(&output.stdout).map_err(|_| provider_unknown())?;
                if secret_policy.contains_text(text) {
                    return Err(provider_unknown());
                }
                let mut frames = text.lines().map(serde_json::from_str::<Value>);
                let initialize = frames
                    .next()
                    .transpose()
                    .map_err(|_| provider_unknown())?
                    .ok_or_else(provider_unknown)?;
                if initialize["id"] != "initialize"
                    || initialize["result"]["protocol"] != "eliot-plugin/1"
                {
                    return Err(provider_unknown());
                }
                let reply = frames
                    .next()
                    .transpose()
                    .map_err(|_| provider_unknown())?
                    .ok_or_else(provider_unknown)?;
                if reply["id"].as_str() != Some(&scope.op_id) {
                    return Err(provider_unknown());
                }
                let receipt: ProviderReceipt = serde_json::from_value(reply["result"].clone())
                    .map_err(|_| provider_unknown())?;
                if receipt.scope != *scope || receipt.op_id != scope.op_id {
                    return Err(provider_unknown());
                }
                Ok(receipt.result)
            }
            _ => Err(provider_unknown()),
        }
    }
}

fn drop_create_reply(reply: &Value) -> bool {
    cfg!(debug_assertions)
        && reply["state"] == "created"
        && std::env::var("ELIOT_COPILOT_QUALIFICATION_DROP_CREATE_REPLY").as_deref() == Ok("1")
}

fn parse_observation(mut reply: Value) -> Option<Observation> {
    if matches!(reply["state"].as_str(), Some("found" | "created")) {
        reply = reply.get_mut("task")?.take();
    }
    let observation = serde_json::from_value::<Observation>(reply).ok()?;
    (observation.state != "unknown").then_some(observation)
}

fn provider_unknown() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "Copilot provider outcome is unconfirmed",
    )
}

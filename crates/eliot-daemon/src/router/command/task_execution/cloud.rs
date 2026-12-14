//! Copilot's remote Runtime uses the original Store start and Attempt fences.

use super::{Router, now_ms, transient_admission_change};
use crate::git_actions::task_publication::{
    cloud_forge_binding, fetch_cloud_result_branch, qualify_cloud_policy,
};
use crate::rpc_latency::StoreChecks as _;
use crate::scripts::process::{ProcessOutcome, local_process_command, run_owned_process};
use eliot_core::api::{
    HardenedGitHubBinding, ProjectRegistrationView, TaskKind, TaskPublicationMode,
    inference::sha256_hex,
};
use eliot_core::{AttemptRole, CommandScope, Error, ErrorCode, Result};
use eliot_store::{
    RemoteProviderStateClass as State, TaskDispatchState, TaskLaunchRefusal, TaskRuntimeIntent,
    TaskStopProof,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::sync::watch;

pub(super) const HARNESS: &str = "copilot";
const VENDOR: &str = "github-copilot-agent-tasks";
const MAX_PROMPT_BYTES: usize = 32_000;
const ACTIVE_POLL_MS: i64 = 5_000;
const UNCONFIRMED_POLL_MS: i64 = 20_000;
const PROVIDER_TIMEOUT: Duration = Duration::from_secs(155);

struct CloudProject {
    owner: String,
    repository: String,
    forge: HardenedGitHubBinding,
    publication: TaskPublicationMode,
    forge_digest: String,
}

impl CloudProject {
    fn from_registration(project: &ProjectRegistrationView) -> Result<Self> {
        let (forge, publication) = cloud_forge_binding(project)?;
        let (owner, repository) = forge
            .cli
            .repository
            .split_once('/')
            .ok_or_else(provider_unknown)?;
        let encoded = serde_json::to_vec(&forge).map_err(|_| provider_unknown())?;
        Ok(Self {
            owner: owner.to_owned(),
            repository: repository.to_owned(),
            forge,
            publication,
            forge_digest: sha256_hex(&encoded),
        })
    }

    fn request_binding(&self, scope: &CommandScope) -> Value {
        json!({"scope":scope,"role":"executor","owner":self.owner,"repo":self.repository,
            "repository_id":self.forge.policy.repository_id,"actor_id":self.forge.policy.actor_id})
    }

    fn matches_runtime(&self, runtime: &eliot_store::TaskRemoteRuntime) -> bool {
        self.forge.policy.repository_id == runtime.repository_id
            && self.owner == runtime.repository_owner
            && self.repository == runtime.repository_name
            && self.forge_digest == runtime.forge_binding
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
                    TaskLaunchRefusal::Other,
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
                .read(|snapshot| snapshot.task_definition(&scope.task))?
                .1
                .kind
                != TaskKind::Change
            {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "Copilot qualification supports change Tasks only",
                )
                .into());
            }
            let super::TaskStartInputs {
                qualification,
                project,
                task_md: prompt,
                ..
            } = self.task_start_inputs(&intent).await?;
            let cloud = CloudProject::from_registration(&project)?;
            qualify_cloud_policy(
                &cloud.forge,
                cloud.publication,
                &self.inner.data_root,
                self.secret_policy_snapshot(),
                shutdown.clone(),
            )
            .await?;
            if prompt.len() > MAX_PROMPT_BYTES
                || self.secret_policy_snapshot().contains_text(&prompt)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "The Task card exceeds the cloud prompt bound or contains a secret",
                )
                .into());
            }
            Ok::<_, super::TaskStartInputError>((qualification, project, prompt, cloud))
        }
        .await;
        let (qualification, project, mut prompt, cloud) = match ready {
            Ok(input) => input,
            Err(failure) => return self.refuse_task_start_input(scope, failure).await,
        };
        if let Some(detail) = self
            .disk_reserve_blocker(Some(Path::new(&project.checkout)))
            .await?
        {
            return self.defer_task_disk_reserve(scope, detail).await;
        }
        let rework = self
            .inner
            .store
            .read(|snapshot| snapshot.task_integration_rework(scope));
        let rework = match rework {
            Ok(rework) => rework,
            Err(error) => return self.defer_conflict_port(scope, &error).await,
        };
        if let Err(error) = self
            .inner
            .workspaces
            .prepare_task_workspace(&intent, &project, &mut prompt, true, shutdown.clone())
            .await
        {
            if transient_admission_change(&error) {
                return Ok(());
            }
            return self
                .refuse_task_start(scope, TaskLaunchRefusal::Other, None, &error)
                .await;
        }
        // A local pin (including an imported cloud result) says nothing
        // about what the next executor can fetch from its repository.
        if let Some(rework) = rework
            && let Some((port, instructions)) = rework.port_instructions()
        {
            if port
                .repository_id
                .is_some_and(|id| id != cloud.forge.policy.repository_id)
                || fetch_cloud_result_branch(
                    &self.inner.data_root,
                    &project,
                    &port.branch,
                    &port.tip,
                    shutdown.clone(),
                )
                .await
                .is_err()
            {
                let error = Error::new(
                    ErrorCode::Unavailable,
                    format!(
                        "Conflict port blocked: Copilot cannot verify branch {} at {} in {}/{}. Restore that remote ref or use a local executor",
                        port.branch, port.tip, cloud.owner, cloud.repository,
                    ),
                );
                return self.defer_conflict_port(scope, &error).await;
            }
            prompt.push_str("\n\n");
            prompt.push_str(&instructions);
        }
        if prompt.len() > MAX_PROMPT_BYTES || self.secret_policy_snapshot().contains_text(&prompt) {
            return self
                .refuse_task_start(
                    scope,
                    TaskLaunchRefusal::Other,
                    None,
                    &Error::new(
                        ErrorCode::NotAllowed,
                        "The Task card exceeds the cloud prompt bound or contains a secret",
                    ),
                )
                .await;
        }
        let marker = format!(
            "swarm:{}:r{}:g{}:executor:{}",
            scope.task, scope.rev, scope.r#gen, scope.attempt_id
        );
        let sending = {
            let mut store = self.inner.store.admission().await;
            store.ensure_task_control_durable()?;
            if !store
                .get_project_registration("owner", &intent.project_id)?
                .is_some_and(|current| current.revision == project.revision)
            {
                return Ok(());
            }
            store.begin_remote_task_start(
                scope,
                &qualification,
                VENDOR,
                &cloud.owner,
                &cloud.repository,
                cloud.forge.policy.repository_id,
                &cloud.forge_digest,
                &marker,
                now_ms(),
            )
        };
        match sending {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(error) if matches!(error.code, ErrorCode::NotAllowed | ErrorCode::ProfileError) => {
                return self
                    .refuse_task_start(scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
            Err(error) => return Err(error),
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
                let mut store = self.inner.store.admission().await;
                let reason = reply["reason"]
                    .as_str()
                    .unwrap_or("Provider refused before create");
                let changed = store.refuse_remote_task_start(scope, reason, now_ms())?;
                self.publish_locked(&changed.events);
                return Ok(());
            }
            Ok(reply) if drop_create_reply(scope, &reply) => (None, "create_reply_dropped"),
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
            let mut store = self.inner.store.admission().await;
            store.ensure_task_control_durable()?;
            let Some(runtime) = store.task_remote_runtime(scope)? else {
                return Ok(());
            };
            if runtime.terminal_id.is_some() {
                let recovered = store.reconcile_remote_input_terminal(scope, now_ms())?;
                if recovered.value {
                    self.publish_locked(&recovered.events);
                    return Ok(());
                }
            }
            let intent = store
                .task_runtime_intent(scope)?
                .ok_or_else(provider_unknown)?;
            let project = store.get_project_registration("owner", &intent.project_id)?;
            (runtime, project)
        };
        let cursor = runtime.poll_cursor.saturating_add(1);
        let reply = async {
            let cloud =
                CloudProject::from_registration(project.as_ref().ok_or_else(provider_unknown)?)?;
            if !cloud.matches_runtime(&runtime) {
                return Err(provider_unknown());
            }
            let binding = cloud.request_binding(scope);
            let (method, params) = match &runtime.task_id {
                Some(task) => (
                    "cloud.poll",
                    json!({"binding":binding,"task_id":task,"session_id":runtime.session_id}),
                ),
                None => ("cloud.readback", binding),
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
        let scope = intent.scope.clone();
        let project_id = intent.project_id.clone();
        let (runtime, project) = self
            .read_snapshot(move |store| {
                let runtime = store.remote_task_start_for_attempt(
                    &scope.task,
                    scope.r#gen,
                    &scope.attempt_id,
                )?;
                let project = store.get_project_registration("owner", &project_id)?;
                Ok((runtime, project))
            })
            .await?;
        let unstarted = runtime
            .as_ref()
            .is_none_or(|runtime| runtime.terminal_id.is_some() && runtime.task_id.is_none());
        if intent.intent_kind == eliot_store::TaskIntentKind::Stop && unstarted {
            let scope = intent.scope.clone();
            let stop = self
                .read_snapshot(move |store| {
                    store.prepare_task_stop_proof(
                        &scope,
                        &TaskStopProof::ConfirmedAbsent {
                            observed_at_ms: now_ms(),
                        },
                        None,
                    )
                })
                .await?;
            let stopped = self
                .inner
                .store
                .apply(crate::rpc_latency::CloudStop(stop))
                .await?;
            self.publish_locked(&stopped.events);
            return Ok(());
        }
        let Some(runtime) = runtime else {
            return Ok(());
        };
        if runtime.terminal_id.is_some() {
            return self
                .inner
                .store
                .reconcile_remote_terminal_controls(&runtime.scope)
                .await;
        }
        let mut refused = false;
        if let Some(project) = project
            && let Ok(cloud) = CloudProject::from_registration(&project)
            && cloud.matches_runtime(&runtime)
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
        let mut store = self.inner.store.admission().await;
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
        let mut store = self.inner.store.admission().await;
        match observation {
            Some(observed) => {
                let state = match observed.state.as_str() {
                    "active" => State::Active,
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
                    observed.provider_state.as_deref().or(Some(
                        if observed.state == "created_unresolved" {
                            "create_readback_required"
                        } else {
                            "unmapped"
                        },
                    )),
                    state,
                    now.saturating_add(ACTIVE_POLL_MS),
                    now,
                )?;
                self.publish_locked(&changed.events);
                if changed.value
                    && state.is_terminal()
                    && let (Some(task), Some(session)) =
                        (observed.task_id.as_deref(), observed.session_id.as_deref())
                {
                    let terminal_id = format!("{task}:{session}");
                    let result = observed
                        .head_ref
                        .as_deref()
                        .zip(observed.result_oid.as_deref());
                    let settled = store.settle_remote_task_terminal(
                        scope,
                        task,
                        session,
                        &terminal_id,
                        state,
                        result.map(|(branch, _)| branch),
                        result.map(|(_, oid)| oid),
                        now,
                    )?;
                    self.publish_locked(&settled.events);
                }
            }
            None => {
                let changed = store.record_remote_task_observation(
                    scope,
                    None,
                    None,
                    cursor,
                    None,
                    Some(unknown_state),
                    State::Unknown,
                    now.saturating_add(UNCONFIRMED_POLL_MS),
                    now,
                )?;
                self.publish_locked(&changed.events);
            }
        }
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
        let secret_policy = self.secret_policy_snapshot();
        let mut command = local_process_command(&program)?;
        command
            .current_dir(&self.inner.data_root)
            .arg("--data-dir")
            .arg(&self.inner.data_root)
            .args(["plugin", "copilot"]);
        let mut input = Vec::new();
        for (id, method, params) in [
            (
                "initialize",
                "initialize",
                json!({"protocol":"eliot-plugin/1","github_cli":cloud.forge.cli}),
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

fn drop_create_reply(scope: &CommandScope, reply: &Value) -> bool {
    matches!(
        reply["state"].as_str(),
        Some("created" | "created_unresolved")
    ) && std::env::var("ELIOT_COPILOT_QUALIFICATION_DROP_CREATE_REPLY").as_deref()
        == Ok(scope.task.as_str())
}

fn parse_observation(mut reply: Value) -> Option<Observation> {
    if matches!(
        reply["state"].as_str(),
        Some("found" | "created" | "created_unresolved")
    ) {
        reply = reply.get_mut("task")?.take();
    }
    let observation = serde_json::from_value::<Observation>(reply).ok()?;
    // A mapped identity can carry an unknown provider state. An unbound
    // readback failure only advances the polling position.
    (observation.state != "unknown"
        || observation.task_id.is_some() && observation.session_id.is_some())
    .then_some(observation)
}

fn provider_unknown() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "Copilot provider outcome is unconfirmed",
    )
}

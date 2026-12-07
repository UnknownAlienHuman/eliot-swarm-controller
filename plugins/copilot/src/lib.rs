#![forbid(unsafe_code)]

pub mod capabilities;

use eliot_core::{CommandScope, Error, ErrorCode, Result};
use eliot_plugin::{Peer, RpcRequest};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    time::{Instant, timeout},
};

const API_VERSION: &str = "2026-03-10";
const MAX_RESPONSE_BYTES: usize = 1_048_576;
const MAX_LIST_PAGES: usize = 3;
const MAX_PAGE_SIZE: usize = 25;
const MAX_TASK_DETAILS: usize = 150;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const READBACK_TIMEOUT: Duration = Duration::from_secs(90);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(120);

struct ProviderAuth {
    github_cli: eliot_core::api::ProjectGitHubCliView,
}

pub async fn run() -> Result<()> {
    let mut peer = Peer::stdio();
    let client = peer.client();
    let mut provider_auth = None;

    while let Some(request) = peer.next_request().await {
        let shutdown = request.method == "shutdown";
        let result = dispatch(&request, &mut provider_auth).await;
        if client
            .respond(request.id, result, Instant::now() + RESPONSE_TIMEOUT)
            .await
            .is_err()
        {
            return Err(Error::new(
                ErrorCode::TransportClosed,
                "Copilot plugin response transport closed",
            ));
        }
        if shutdown {
            return Ok(());
        }
    }

    Err(Error::new(
        ErrorCode::TransportClosed,
        "Copilot plugin input closed before shutdown",
    ))
}

async fn dispatch(request: &RpcRequest, provider_auth: &mut Option<ProviderAuth>) -> Result<Value> {
    match request.method.as_str() {
        "initialize" => {
            if request.params["protocol"].as_str() != Some("eliot-plugin/1") {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "Copilot plugin requires eliot-plugin/1",
                ));
            }
            let github_cli: eliot_core::api::ProjectGitHubCliView = decode(
                &request.params["github_cli"],
                "Invalid Owner-selected GitHub CLI",
            )?;
            validate_github_cli(&github_cli)?;
            *provider_auth = Some(ProviderAuth { github_cli });
            Ok(json!({
                "protocol": "eliot-plugin/1",
                "name": "copilot",
                "available": true,
                "mode": "remote",
                "operations": ["describe", "start", "readback", "poll", "cancel"],
                "qualified": false,
                "cancel": {"status": "unsupported", "reason": "GitHub Agent Tasks has no stop endpoint"}
            }))
        }
        "cloud.describe" => {
            require_initialized(provider_auth)?;
            Ok(json!({
                "vendor": "github-copilot-agent-tasks",
                "api_version": API_VERSION,
                "protocol": "public-preview",
                "operations": {
                    "start": "implemented_unqualified",
                    "readback": "implemented_unqualified",
                    "poll": "implemented_unqualified",
                    "cancel": "unsupported"
                },
                "capabilities": {
                    "create": {"implemented":true,"qualified":false},
                    "follow_up": {"implemented":false,"qualified":false},
                    "poll": {"implemented":true,"qualified":false},
                    "cancel": {"implemented":false,"qualified":false},
                    "webhook": {"implemented":false,"qualified":false},
                    "max_session_min": null
                },
                "credential": "Owner-selected GitHub CLI native login in isolated forge child",
                "required_repository_permission": "Agent tasks read/write"
            }))
        }
        "cloud.start" => {
            let provider_auth = require_initialized(provider_auth)?;
            let params: StartRequest = decode(&request.params, "Invalid Copilot start")?;
            params.validate()?;
            let marker = params.marker();
            if let Err(error) = verify_repository(provider_auth, &params.binding).await {
                return Ok(scoped_result(
                    &params.binding.scope,
                    json!({"state":"refused","marker":marker,"reason":error.message}),
                ));
            }
            match start_once(provider_auth, &params.binding, &params.prompt, &marker).await {
                Ok(task) => {
                    let state = if task["state"].as_str() == Some("created_unresolved") {
                        "created_unresolved"
                    } else {
                        "created"
                    };
                    Ok(scoped_result(
                        &params.binding.scope,
                        json!({"state":state,"marker":marker,"task":task}),
                    ))
                }
                Err(error) if error.code == ErrorCode::NotAllowed => Ok(scoped_result(
                    &params.binding.scope,
                    json!({"state":"refused","marker":marker,"reason":error.message}),
                )),
                Err(_) => Ok(scoped_result(
                    &params.binding.scope,
                    json!({"state":"unknown","marker":marker,"reason":"create outcome is unknown; use cloud.readback"}),
                )),
            }
        }
        "cloud.readback" => {
            let provider_auth = require_initialized(provider_auth)?;
            let params: BoundRequest = decode(&request.params, "Invalid Copilot readback")?;
            params.validate()?;
            let marker = params.marker();
            match timeout(
                READBACK_TIMEOUT,
                find_by_marker(provider_auth, &params, &marker),
            )
            .await
            {
                Err(_) => Ok(scoped_result(
                    &params.scope,
                    json!({"state":"unknown","marker":marker,"reason":"bounded marker search timed out"}),
                )),
                Ok(Ok(MarkerSearch::Found(task))) => Ok(scoped_result(
                    &params.scope,
                    json!({"state":"found","marker":marker,"task":task}),
                )),
                Ok(Ok(MarkerSearch::Absent)) => Ok(scoped_result(
                    &params.scope,
                    json!({"state":"unknown","marker":marker,"reason":"bounded search found no exact marker"}),
                )),
                Ok(Ok(MarkerSearch::Ambiguous)) => Ok(scoped_result(
                    &params.scope,
                    json!({"state":"unknown","marker":marker,"reason":"multiple exact marker matches"}),
                )),
                Ok(Ok(MarkerSearch::Incomplete)) | Ok(Err(_)) => Ok(scoped_result(
                    &params.scope,
                    json!({"state":"unknown","marker":marker,"reason":"marker search was incomplete or unavailable"}),
                )),
            }
        }
        "cloud.poll" => {
            let provider_auth = require_initialized(provider_auth)?;
            let params: PollRequest = decode(&request.params, "Invalid Copilot poll")?;
            params.validate()?;
            match poll_exact(provider_auth, &params).await {
                Ok(observation) => Ok(scoped_result(&params.binding.scope, observation)),
                Err(_) => Ok(scoped_result(
                    &params.binding.scope,
                    json!({"state":"unknown","reason":"provider readback is unavailable"}),
                )),
            }
        }
        "cloud.cancel" => {
            let provider_auth = require_initialized(provider_auth)?;
            let params: BoundRequest = decode(&request.params, "Invalid Copilot cancel")?;
            params.validate()?;
            params.validate_cli(provider_auth)?;
            Ok(scoped_result(
                &params.scope,
                json!({"state":"unsupported","reason":"GitHub Agent Tasks exposes no cancellation endpoint; keep the remote slot reserved until terminal readback"}),
            ))
        }
        "shutdown" => Ok(json!({"shutdown":true})),
        _ => Err(Error::new(
            ErrorCode::Unsupported,
            "Copilot plugin method is not implemented",
        )),
    }
}

fn require_initialized(provider_auth: &Option<ProviderAuth>) -> Result<&ProviderAuth> {
    provider_auth.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::BadState,
            "Copilot plugin must be initialized before use",
        )
    })
}

fn decode<T: for<'de> Deserialize<'de>>(value: &Value, message: &str) -> Result<T> {
    serde_json::from_value(value.clone()).map_err(|_| Error::new(ErrorCode::Invalid, message))
}

fn scoped_result(scope: &CommandScope, result: Value) -> Value {
    json!({"scope":scope,"op_id":scope.op_id,"result":result})
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BoundRequest {
    scope: CommandScope,
    role: String,
    owner: String,
    repo: String,
    repository_id: u64,
    actor_id: u64,
}

impl BoundRequest {
    fn validate(&self) -> Result<()> {
        self.scope.validate()?;
        validate_repo_part(&self.owner)?;
        validate_repo_part(&self.repo)?;
        validate_role(&self.role)?;
        if self.repository_id == 0 || self.actor_id == 0 {
            return Err(Error::new(ErrorCode::Invalid, "invalid repository binding"));
        }
        Ok(())
    }

    fn validate_cli(&self, auth: &ProviderAuth) -> Result<()> {
        let mut parts = auth.github_cli.repository.split('/');
        let owner = parts.next().unwrap_or_default();
        let repo = parts.next().unwrap_or_default();
        if !owner.eq_ignore_ascii_case(&self.owner) || !repo.eq_ignore_ascii_case(&self.repo) {
            return Err(Error::new(
                ErrorCode::ScopeConflict,
                "Copilot request differs from the Owner-selected GitHub repository",
            ));
        }
        Ok(())
    }

    fn marker(&self) -> String {
        format!(
            "swarm:{}:r{}:g{}:{}:{}",
            self.scope.task, self.scope.rev, self.scope.r#gen, self.role, self.scope.attempt_id
        )
    }

    fn repo_path(&self) -> String {
        format!("repos/{}/{}", self.owner, self.repo)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartRequest {
    binding: BoundRequest,
    prompt: String,
}

impl StartRequest {
    fn validate(&self) -> Result<()> {
        self.binding.validate()?;
        if self.prompt.trim().is_empty() || self.prompt.len() > 32_000 {
            return Err(Error::new(ErrorCode::Invalid, "invalid Copilot prompt"));
        }
        Ok(())
    }

    fn marker(&self) -> String {
        self.binding.marker()
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PollRequest {
    binding: BoundRequest,
    task_id: String,
    session_id: Option<String>,
}

impl PollRequest {
    fn validate(&self) -> Result<()> {
        self.binding.validate()?;
        validate_provider_id(&self.task_id)?;
        if let Some(session_id) = &self.session_id {
            validate_provider_id(session_id)?;
        }
        Ok(())
    }
}

fn validate_repo_part(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 100
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        || value == "."
        || value == ".."
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid GitHub repository binding",
        ));
    }
    Ok(())
}

fn validate_role(value: &str) -> Result<()> {
    if matches!(value, "executor" | "reviewer" | "analyst" | "manager") {
        Ok(())
    } else {
        Err(Error::new(ErrorCode::Invalid, "invalid Task Attempt role"))
    }
}

fn validate_provider_id(value: &str) -> Result<()> {
    if !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::Invalid,
            "invalid GitHub task reference",
        ))
    }
}

async fn start_once(
    auth: &ProviderAuth,
    binding: &BoundRequest,
    prompt: &str,
    marker: &str,
) -> Result<Value> {
    let body = json!({
        "prompt": format!("{marker}\n\n{prompt}"),
        "base_ref": "main",
        "create_pull_request": true
    });
    let path = agent_tasks_path(binding, None);
    let created = gh_api(auth, "POST", &path, Some(body)).await?;
    let task_id = created["id"].as_str().ok_or_else(provider_unavailable)?;
    validate_provider_id(task_id)?;
    if created["repository"]["id"].as_u64() != Some(binding.repository_id) {
        return Err(Error::new(
            ErrorCode::ScopeConflict,
            "Copilot create response identifies another repository",
        ));
    }

    let detail_path = agent_tasks_path(binding, Some(task_id));
    let value = match gh_api(auth, "GET", &detail_path, None).await {
        Ok(detail) => validate_task(auth, binding, &detail, marker, task_id, None).await
            .unwrap_or_else(|_| {
                json!({"state":"created_unresolved","task_id":task_id,"session_id":null,"marker":marker,"result_oid":null})
            }),
        Err(_) => {
            json!({"state":"created_unresolved","task_id":task_id,"session_id":null,"marker":marker,"result_oid":null})
        }
    };
    Ok(value)
}

async fn verify_repository(auth: &ProviderAuth, binding: &BoundRequest) -> Result<()> {
    binding.validate_cli(auth)?;
    let user = gh_api(auth, "GET", "user", None).await?;
    if user["id"].as_u64() != Some(binding.actor_id) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "GitHub CLI native login differs from the Owner-approved publication actor",
        ));
    }
    let repo = gh_api(auth, "GET", &binding.repo_path(), None).await?;
    let expected = format!("{}/{}", binding.owner, binding.repo);
    if repo["id"].as_u64() != Some(binding.repository_id)
        || repo["full_name"]
            .as_str()
            .is_none_or(|actual| !actual.eq_ignore_ascii_case(&expected))
    {
        return Err(Error::new(
            ErrorCode::ScopeConflict,
            "GitHub repository binding changed",
        ));
    }
    if repo["default_branch"].as_str() != Some(auth.github_cli.base_ref.as_str())
        || auth.github_cli.base_ref != "main"
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Copilot repository default branch differs from the approved main publication base",
        ));
    }
    Ok(())
}

fn agent_tasks_path(binding: &BoundRequest, task_id: Option<&str>) -> String {
    match task_id {
        Some(id) => format!("agents/repos/{}/{}/tasks/{id}", binding.owner, binding.repo),
        None => format!("agents/repos/{}/{}/tasks", binding.owner, binding.repo),
    }
}

async fn find_by_marker(
    auth: &ProviderAuth,
    binding: &BoundRequest,
    marker: &str,
) -> Result<MarkerSearch> {
    verify_repository(auth, binding).await?;
    let mut candidates = BTreeSet::new();
    for archived in [false, true] {
        let mut reached_end = false;
        for page in 1..=MAX_LIST_PAGES {
            let path = format!(
                "{}?per_page={MAX_PAGE_SIZE}&page={page}&is_archived={archived}&sort=created_at&direction=asc",
                agent_tasks_path(binding, None)
            );
            let listing = gh_api(auth, "GET", &path, None).await?;
            let rows = listing["tasks"]
                .as_array()
                .ok_or_else(provider_unavailable)?;
            for row in rows {
                let Some(id) = row["id"].as_str() else {
                    return Err(provider_unavailable());
                };
                validate_provider_id(id)?;
                candidates.insert(id.to_owned());
            }
            if rows.len() < MAX_PAGE_SIZE {
                reached_end = true;
                break;
            }
        }
        if !reached_end {
            return Ok(MarkerSearch::Incomplete);
        }
    }

    if candidates.len() > MAX_TASK_DETAILS {
        return Ok(MarkerSearch::Incomplete);
    }

    let mut matches = Vec::new();
    let mut duplicate_sessions = false;
    for task_id in candidates {
        let path = agent_tasks_path(binding, Some(&task_id));
        let task = gh_api(auth, "GET", &path, None).await?;
        if task["id"].as_str() != Some(&task_id)
            || task["repository"]["id"].as_u64() != Some(binding.repository_id)
        {
            return Ok(MarkerSearch::Incomplete);
        }
        let marker_count = exact_marker_count(&task, marker)?;
        if marker_count > 1 {
            duplicate_sessions = true;
        } else if marker_count == 1 {
            matches.push(validate_task(auth, binding, &task, marker, &task_id, None).await?);
        }
    }

    if duplicate_sessions {
        return Ok(MarkerSearch::Ambiguous);
    }

    Ok(match matches.len() {
        0 => MarkerSearch::Absent,
        1 => MarkerSearch::Found(matches.remove(0)),
        _ => MarkerSearch::Ambiguous,
    })
}

fn exact_marker_count(task: &Value, marker: &str) -> Result<usize> {
    let task_id = task["id"].as_str().ok_or_else(provider_unavailable)?;
    let sessions = validated_sessions(task, task_id, None)?;
    Ok(sessions
        .iter()
        .filter(|session| {
            session["prompt"]
                .as_str()
                .is_some_and(|prompt| prompt.lines().next() == Some(marker))
        })
        .count())
}

async fn poll_exact(auth: &ProviderAuth, request: &PollRequest) -> Result<Value> {
    verify_repository(auth, &request.binding).await?;
    let path = agent_tasks_path(&request.binding, Some(&request.task_id));
    let task = gh_api(auth, "GET", &path, None).await?;
    let observation = validate_task(
        auth,
        &request.binding,
        &task,
        &request.binding.marker(),
        &request.task_id,
        request.session_id.as_deref(),
    )
    .await?;
    Ok(observation)
}

async fn validate_task(
    auth: &ProviderAuth,
    binding: &BoundRequest,
    task: &Value,
    marker: &str,
    expected_task_id: &str,
    session_id: Option<&str>,
) -> Result<Value> {
    if task["repository"]["id"].as_u64() != Some(binding.repository_id) {
        return Err(Error::new(
            ErrorCode::ScopeConflict,
            "Copilot task repository binding changed",
        ));
    }
    let task_id = task["id"].as_str().ok_or_else(provider_unavailable)?;
    validate_provider_id(task_id)?;
    if expected_task_id != task_id {
        return Err(Error::new(
            ErrorCode::ScopeConflict,
            "Copilot task identity changed",
        ));
    }
    let sessions = validated_sessions(task, task_id, session_id)?;
    let session = sessions
        .iter()
        .filter(|session| {
            session_id.is_none_or(|expected| session["id"].as_str() == Some(expected))
                && session["prompt"]
                    .as_str()
                    .is_some_and(|prompt| prompt.lines().next() == Some(marker))
        })
        .collect::<Vec<_>>();
    if session.len() != 1 {
        return Err(provider_unavailable());
    }
    let session = session[0];
    let observed_session = session["id"].as_str().ok_or_else(provider_unavailable)?;
    if session_id.is_some_and(|expected| expected != observed_session) {
        return Err(Error::new(
            ErrorCode::ScopeConflict,
            "Copilot session identity changed",
        ));
    }
    let raw_state = task["state"].as_str().ok_or_else(provider_unavailable)?;
    let (task_state, task_unmapped) = classify_state(raw_state);
    let raw_session_state = session["state"].as_str().ok_or_else(provider_unavailable)?;
    let (session_state, session_unmapped) = classify_state(raw_session_state);
    let mut state = if task_state == session_state {
        task_state
    } else {
        "unknown"
    };
    let unmapped = task_unmapped || session_unmapped;
    let head_ref = session["head_ref"].as_str().filter(|value| safe_ref(value));
    let artifacts = task["artifacts"].as_array().map(|items| {
        items
            .iter()
            .filter_map(|item| {
                if item["type"].as_str()? != "pull" || item["provider"].as_str()? != "github" {
                    return None;
                }
                let id = item["data"]["id"].as_u64()?;
                Some(json!({"provider":"github","type":"pull","id":id}))
            })
            .collect::<Vec<_>>()
    });
    let pull_requests = artifacts
        .as_ref()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item["id"].as_u64())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut result_oid = None;
    let mut pull_request = None;
    if state == "terminal_ok" && !pull_requests.is_empty() {
        if pull_requests.len() != 1 || session["base_ref"].as_str() != Some("main") {
            state = "terminal_result_unverified";
        } else if let Some(branch) = session["head_ref"].as_str().filter(|value| safe_ref(value)) {
            match read_terminal_pull_request(auth, binding, pull_requests[0], branch).await {
                Ok((oid, number)) => {
                    result_oid = Some(oid);
                    pull_request = Some(number);
                }
                Err(_) => state = "terminal_result_unverified",
            }
        } else {
            state = "terminal_result_unverified";
        }
    }
    Ok(json!({
        "state":state,
        "provider_state":if unmapped {"unmapped"} else {raw_state},
        "provider_state_unmapped":unmapped,
        "task_id":task_id,
        "session_id":observed_session,
        "pull_request":pull_request,
        "head_ref":head_ref,
        "base_ref":session["base_ref"].as_str().filter(|value| safe_ref(value)),
        "artifacts":artifacts.unwrap_or_default(),
        "last_observation":task["updated_at"].as_str().filter(|value| value.len() <= 64 && !value.chars().any(char::is_control)),
        "result_oid":result_oid,
        "provider_cancel":false
    }))
}

async fn read_terminal_pull_request(
    auth: &ProviderAuth,
    binding: &BoundRequest,
    artifact_id: u64,
    expected_head_ref: &str,
) -> Result<(String, u64)> {
    if !expected_head_ref.starts_with("copilot/") {
        return Err(provider_unavailable());
    }
    // The task artifact carries a numeric ID. Resolve its PR number against
    // the exact provider branch and verify the artifact identity again on GET.
    let list_path = format!(
        "{}/pulls?state=open&base=main&head={}%3A{expected_head_ref}&per_page=2",
        binding.repo_path(),
        binding.owner
    );
    let listing = gh_api(auth, "GET", &list_path, None).await?;
    let number = listing
        .as_array()
        .filter(|items| items.len() == 1)
        .and_then(|items| items[0]["number"].as_u64())
        .ok_or_else(provider_unavailable)?;
    let path = format!("{}/pulls/{number}", binding.repo_path());
    let pull = gh_api(auth, "GET", &path, None).await?;
    if pull["number"].as_u64() != Some(number)
        || (number != artifact_id && pull["id"].as_u64() != Some(artifact_id))
        || pull["base"]["repo"]["id"].as_u64() != Some(binding.repository_id)
        || pull["head"]["repo"]["id"].as_u64() != Some(binding.repository_id)
        || pull["base"]["ref"].as_str() != Some("main")
        || pull["base"]["repo"]["full_name"]
            .as_str()
            .is_none_or(|name| {
                !name.eq_ignore_ascii_case(&format!("{}/{}", binding.owner, binding.repo))
            })
        || pull["head"]["repo"]["full_name"]
            .as_str()
            .is_none_or(|name| {
                !name.eq_ignore_ascii_case(&format!("{}/{}", binding.owner, binding.repo))
            })
        || pull["head"]["ref"].as_str() != Some(expected_head_ref)
        || pull["state"].as_str() != Some("open")
        || pull["merged"].as_bool() != Some(false)
    {
        return Err(provider_unavailable());
    }
    let oid = pull["head"]["sha"]
        .as_str()
        .ok_or_else(provider_unavailable)?;
    if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(provider_unavailable());
    }
    Ok((oid.to_ascii_lowercase(), number))
}

fn validated_sessions<'a>(
    task: &'a Value,
    task_id: &str,
    requested_session: Option<&str>,
) -> Result<&'a [Value]> {
    let sessions = task["sessions"]
        .as_array()
        .ok_or_else(provider_unavailable)?;
    if task["session_count"].as_u64() != Some(sessions.len() as u64) {
        return Err(provider_unavailable());
    }
    let repository_id = task["repository"]["id"].as_u64();
    for session in sessions {
        if session["task_id"].as_str() != Some(task_id)
            || session["repository"]["id"].as_u64() != repository_id
            || session["prompt"].as_str().is_none()
        {
            return Err(provider_unavailable());
        }
        let id = session["id"].as_str().ok_or_else(provider_unavailable)?;
        validate_provider_id(id)?;
    }
    if requested_session.is_some_and(|expected| {
        sessions
            .iter()
            .filter(|session| session["id"].as_str() == Some(expected))
            .count()
            != 1
    }) {
        return Err(provider_unavailable());
    }
    Ok(sessions)
}

fn classify_state(raw_state: &str) -> (&'static str, bool) {
    match raw_state {
        "queued" | "in_progress" | "idle" => ("active", false),
        "waiting_for_user" => ("waiting_input", false),
        "completed" => ("terminal_ok", false),
        "failed" | "timed_out" => ("terminal_fail", false),
        "cancelled" => ("terminal_cancel", false),
        _ => ("unknown", true),
    }
}

fn safe_ref(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'-' | b'_'))
        && !value.contains("..")
        && value
            .split('/')
            .all(|component| !component.is_empty() && !component.starts_with('.'))
        && !value.starts_with('-')
}

enum MarkerSearch {
    Found(Value),
    Absent,
    Ambiguous,
    Incomplete,
}

fn provider_unavailable() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "GitHub Agent Tasks readback is incomplete",
    )
}

async fn gh_api(
    auth: &ProviderAuth,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> Result<Value> {
    let mut command = gh_command(auth);
    command.kill_on_drop(true);
    command
        .arg("api")
        .arg("--include")
        .arg("--hostname")
        .arg("github.com")
        .arg("--method")
        .arg(method)
        .arg("-H")
        .arg(format!("X-GitHub-Api-Version: {API_VERSION}"))
        .arg("-H")
        .arg("Accept: application/vnd.github+json")
        .arg(path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if body.is_some() {
        command.arg("--input").arg("-").stdin(Stdio::piped());
    } else {
        command.stdin(Stdio::null());
    }

    let output = timeout(REQUEST_TIMEOUT, async {
        let mut child = command.spawn().map_err(|_| provider_unavailable())?;
        if let Some(body) = body {
            let encoded = serde_json::to_vec(&body).map_err(|_| provider_unavailable())?;
            if let Some(mut stdin) = child.stdin.take() {
                stdin
                    .write_all(&encoded)
                    .await
                    .map_err(|_| provider_unavailable())?;
            }
        }
        let stdout = child.stdout.take().ok_or_else(provider_unavailable)?;
        let mut bytes = Vec::new();
        stdout
            .take((MAX_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| provider_unavailable())?;
        let status = child.wait().await.map_err(|_| provider_unavailable())?;
        Ok::<_, Error>((status, bytes))
    })
    .await
    .map_err(|_| provider_unavailable())??;
    if output.1.len() > MAX_RESPONSE_BYTES {
        return Err(provider_unavailable());
    }
    let text = std::str::from_utf8(&output.1).map_err(|_| provider_unavailable())?;
    let (headers, body) = text
        .split_once("\r\n\r\n")
        .or_else(|| text.split_once("\n\n"))
        .ok_or_else(provider_unavailable)?;
    let mut status_line = headers
        .lines()
        .next()
        .ok_or_else(provider_unavailable)?
        .split_ascii_whitespace();
    if !status_line
        .next()
        .is_some_and(|version| version.starts_with("HTTP/"))
    {
        return Err(provider_unavailable());
    }
    let status = status_line
        .next()
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or_else(provider_unavailable)?;
    if method == "POST" && matches!(status, 400 | 401 | 403 | 404 | 422) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            format!("GitHub refused Copilot create (HTTP {status})"),
        ));
    }
    let expected_status = if method == "POST" { 201 } else { 200 };
    if !output.0.success() || status != expected_status {
        return Err(provider_unavailable());
    }
    serde_json::from_str(body).map_err(|_| provider_unavailable())
}

fn validate_github_cli(cli: &eliot_core::api::ProjectGitHubCliView) -> Result<()> {
    cli.validate()?;
    if cli.host != "github.com"
        || cli.base_ref != "main"
        || !std::path::Path::new(&cli.program).is_file()
        || !std::path::Path::new(&cli.config_dir).is_dir()
    {
        return Err(provider_unavailable());
    }
    Ok(())
}

#[expect(
    clippy::disallowed_methods,
    reason = "This process uses the configured GitHub CLI for its provider API transport."
)]
#[expect(
    clippy::disallowed_types,
    reason = "The forge child runs the Owner-selected GitHub CLI with only its configured native login."
)]
fn gh_command(auth: &ProviderAuth) -> Command {
    let mut command = Command::new(&auth.github_cli.program);
    command
        .env_clear()
        .envs(auth.github_cli.native_login_environment());
    for variable in [
        "PATH",
        "PATHEXT",
        "SystemRoot",
        "SystemDrive",
        "WINDIR",
        "TEMP",
        "TMP",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "HOME",
        "APPDATA",
        "LOCALAPPDATA",
        "COMSPEC",
        "TMPDIR",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
    ] {
        if let Some(value) = std::env::var_os(variable) {
            command.env(variable, value);
        }
    }
    // The forge child is spawned directly (not through the bounded native
    // readers), so hide its console here; otherwise every provider API call
    // flashes a window on a headless Windows daemon.
    #[cfg(windows)]
    eliot_plugin::native_cli::hide_console(&mut command);
    command
}

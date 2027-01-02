//! The one client module behind the Settings page.
//!
//! Every setting the desktop reads or writes goes through the daemon's
//! unified `settings.read` / `settings.save` (one store, revision-guarded,
//! with author history), including the desktop's own `[desktop]`
//! preferences ([`crate::settings`]). The remaining calls are the runtime
//! reads and file-owned APIs the settings document does not cover:
//! `profile.list` (launchability), `project.list` (resolved registrations),
//! `routing.preview`, accepted trigger reads and edits, `task.get`,
//! `workspace.list` (managed worktrees) and the fleet totals for Usage
//! (`agent.list` counts and the `daemon.status` retention view).
//! Each runs the same request/response validators the CLI runs.

use eliot_core::ErrorCode;
use std::collections::{HashMap, HashSet};
use std::path::Path;

#[cfg(windows)]
use std::{path::PathBuf, time::Duration};

#[cfg(windows)]
use eliot_core::api::{
    SettingsReadRequest,
    desktop_recovery::{
        DESKTOP_RECOVERY_HELPER_PROTOCOL_VERSION, DesktopRecoveryHelperReply,
        DesktopRecoveryHelperRequest, DesktopRecoveryOperation,
        MAX_DESKTOP_RECOVERY_HELPER_FRAME_BYTES,
    },
};

use eliot_core::AgentState;
use eliot_core::api::harness::{
    MAX_CATALOG_LIMIT, ModelsCatalogWatchRequest, ModelsCatalogWatchResponse,
};
use eliot_core::api::{
    AgentListRequest, ArchivedFilter, DaemonStatusRequest, DaemonStatusResponse,
    HarnessQuotaRequest, HarnessQuotaResponse, ManagedWorkspaceView, ModelsCatalogRequest,
    ModelsCatalogResponse, ProfileListRequest, ProfileListResponse, ProjectRegistrationView,
    RetentionView, RoutingPreviewRequest, RoutingPreviewResponse, SettingsReadResponse,
    SettingsSaveRequest, SettingsSaveResponse, TaskGetRequest, TaskGetResponse, TaskListRequest,
    TaskListResponse, TaskResult, WorkspaceListRequest, WorkspaceListResponse,
    discovery::ProjectListViewRequest,
};
use eliot_core::{Error, Result, RoutingDecision};
use serde_json::Value;

use crate::settings::{self, Preferences};

/// Write the `[desktop]` preferences (the window persists at close).
pub async fn save_preferences(
    data_dir: &Path,
    preferences: Preferences,
) -> Result<SettingsSaveResponse> {
    settings::save_preferences(data_dir, preferences).await
}

/// Every settings section, its revision and history.
pub async fn read_settings(data_dir: &Path) -> Result<SettingsReadResponse> {
    settings::read(data_dir).await
}

/// Validate (dry run) or save complete settings sections.
pub async fn save_settings(
    data_dir: &Path,
    request: &SettingsSaveRequest,
) -> Result<SettingsSaveResponse> {
    settings::save(data_dir, request).await
}

#[cfg(windows)]
async fn desktop_recovery(
    data_dir: &Path,
    operation: DesktopRecoveryOperation,
) -> Result<DesktopRecoveryHelperReply> {
    use DesktopRecoveryHelperReply as Reply;
    use DesktopRecoveryOperation as Operation;

    let may_write = match &operation {
        Operation::ReadSettings => false,
        Operation::SaveSettings(request) => !request.dry_run,
        Operation::CreatePrivateDataDirectory | Operation::PersistSelectedDataDirectory => true,
    };
    let request = DesktopRecoveryHelperRequest {
        protocol_version: DESKTOP_RECOVERY_HELPER_PROTOCOL_VERSION,
        data_dir: data_dir.as_os_str().to_owned(),
        operation,
    };
    let uncertain = |error: Error| {
        if may_write && error.code != ErrorCode::Invalid {
            Error::new(
                ErrorCode::Unknown,
                format!(
                    "Desktop recovery outcome is unknown: {}",
                    error.user_message()
                ),
            )
        } else {
            error
        }
    };
    let reply = eliot_client::process::sibling_helper(
        "desktop-recovery-helper",
        &request,
        MAX_DESKTOP_RECOVERY_HELPER_FRAME_BYTES,
        Duration::from_secs(
            crate::settings::external_timings(data_dir)?.recovery_helper_timeout_secs,
        ),
    )
    .await
    .map_err(uncertain)?;
    if let Reply::Error { error } = reply {
        return Err(error);
    }
    let version = match (&request.operation, &reply) {
        (
            Operation::ReadSettings,
            Reply::ReadSettings {
                protocol_version, ..
            },
        )
        | (
            Operation::SaveSettings(_),
            Reply::SaveSettings {
                protocol_version, ..
            },
        )
        | (
            Operation::CreatePrivateDataDirectory,
            Reply::CreatePrivateDataDirectory {
                protocol_version, ..
            },
        )
        | (
            Operation::PersistSelectedDataDirectory,
            Reply::PersistSelectedDataDirectory { protocol_version },
        ) => *protocol_version,
        _ => {
            return Err(uncertain(Error::new(
                ErrorCode::InvalidReply,
                "desktop recovery helper returned a different operation",
            )));
        }
    };
    if version != request.protocol_version {
        return Err(uncertain(Error::new(
            ErrorCode::UnsupportedProtocolVersion,
            "desktop recovery helper reply version differs from the request",
        )));
    }
    Ok(reply)
}

#[cfg(windows)]
pub async fn read_settings_for_repair(data_dir: &Path) -> Result<SettingsReadResponse> {
    let DesktopRecoveryHelperReply::ReadSettings { response, .. } =
        desktop_recovery(data_dir, DesktopRecoveryOperation::ReadSettings).await?
    else {
        return Err(Error::new(
            ErrorCode::InvalidReply,
            "expected settings repair readback",
        ));
    };
    SettingsReadRequest::default().validate_response(&response)?;
    Ok(response)
}

#[cfg(windows)]
pub async fn save_settings_for_repair(
    data_dir: &Path,
    request: &SettingsSaveRequest,
) -> Result<SettingsSaveResponse> {
    request.validate()?;
    let DesktopRecoveryHelperReply::SaveSettings { response, .. } = desktop_recovery(
        data_dir,
        DesktopRecoveryOperation::SaveSettings(request.clone()),
    )
    .await?
    else {
        return Err(Error::new(
            ErrorCode::InvalidReply,
            "expected settings repair save readback",
        ));
    };
    request.validate_response(&response).map_err(|_| {
        Error::new(
            ErrorCode::Unknown,
            "settings save response could not be validated; reread the settings",
        )
    })?;
    Ok(response)
}

#[cfg(windows)]
pub async fn create_private_data_dir(data_dir: &Path) -> Result<PathBuf> {
    let DesktopRecoveryHelperReply::CreatePrivateDataDirectory { data_dir, .. } = desktop_recovery(
        data_dir,
        DesktopRecoveryOperation::CreatePrivateDataDirectory,
    )
    .await?
    else {
        return Err(Error::new(
            ErrorCode::InvalidReply,
            "expected private data directory readback",
        ));
    };
    let data_dir = PathBuf::from(data_dir);
    if !data_dir.is_absolute() {
        return Err(Error::new(
            ErrorCode::Unknown,
            "desktop recovery returned an invalid data directory",
        ));
    }
    Ok(data_dir)
}

#[cfg(windows)]
pub async fn persist_selected_root(data_dir: &Path) -> Result<()> {
    desktop_recovery(
        data_dir,
        DesktopRecoveryOperation::PersistSelectedDataDirectory,
    )
    .await
    .map(drop)
}

/// Unregister projects (Remove project in the sidebar): the `projects`
/// settings section without their ids, through the revision-guarded
/// settings writer. Their folders, Agents and files stay.
pub async fn remove_projects(data_dir: &Path, ids: &[String]) -> Result<SettingsSaveResponse> {
    use eliot_core::api::{SettingsClientSource, SettingsSection};
    let read = settings::read(data_dir).await?;
    let mut projects = read
        .sections
        .get(&SettingsSection::Projects)
        .cloned()
        .unwrap_or_else(|| Value::Object(Default::default()));
    if let Some(map) = projects.as_object_mut() {
        for id in ids {
            map.remove(id);
        }
    }
    let request = SettingsSaveRequest {
        expected_revision: read.revision,
        sections: [(SettingsSection::Projects, projects)].into(),
        dry_run: false,
        client: SettingsClientSource::Desktop,
    };
    settings::save(data_dir, &request).await
}

/// Project registrations for the launch picker. `project.list` returns a bare
/// array (not an object), so it cannot pass the typed object boundary; the
/// rows get the same field validation instead. The desktop opts in to
/// `include_git_state`: a row whose Git observation is pending comes back
/// at once with `git_refreshing` and no Git data, instead of waiting for a
/// live Git read.
pub async fn list_projects(data_dir: &Path) -> Result<Vec<ProjectRegistrationView>> {
    let params = ProjectListViewRequest {
        include_git_state: true,
    };
    let params = serde_json::to_value(&params).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "project.list request could not be encoded",
        )
    })?;
    let mut value = eliot_client::client_call(data_dir, "project.list", params).await?;
    let registrations: Vec<ProjectRegistrationView> =
        eliot_core::api::discovery::decode_reply("project.list", &mut value).map_err(|error| {
            crate::client::invalid_reply("project.list", &format!("its fields: {error}"))
        })?;
    for registration in &registrations {
        registration
            .validate()
            .map_err(|error| crate::client::invalid_reply("project.list", &error.message))?;
    }
    Ok(registrations)
}

/// Pages of `workspace.list` read at most (1,000 rows each).
const WORKSPACE_PAGES: usize = 10;

/// Every managed worktree, page by page, with the daemon's total; `false`
/// when the page bound stopped the read before the end.
pub async fn managed_workspaces(
    data_dir: &Path,
) -> Result<(Vec<ManagedWorkspaceView>, usize, bool)> {
    let mut rows = Vec::new();
    let mut after: Option<String> = None;
    let mut total = 0;
    for _ in 0..WORKSPACE_PAGES {
        let params = WorkspaceListRequest {
            after: after.clone(),
            limit: 1_000,
        };
        let page: WorkspaceListResponse = crate::client::call(data_dir, &params).await?;
        total = page.total;
        let done = page.workspaces.is_empty() || !page.truncated;
        after = page.next.clone();
        rows.extend(page.workspaces);
        if done {
            return Ok((rows, total, true));
        }
    }
    Ok((rows, total, false))
}

/// What each of these Agents worked on and its line ("Codex · Stopped ·
/// 2 h ago"), archived ones included; a Task's Agent is named by its Task.
pub async fn work_names(data_dir: &Path, wanted: &HashSet<String>) -> crate::worktrees::Names {
    let mut agents = Vec::new();
    let mut after = None;
    while agents.len() < wanted.len() {
        let request = AgentListRequest {
            archived: eliot_core::api::ArchivedFilter::Include,
            after,
            limit: 500,
            ..Default::default()
        };
        let Ok(page) = crate::client::call(data_dir, &request).await else {
            break;
        };
        // The list ends with an empty page.
        if page.agents.is_empty() {
            break;
        }
        let rows = page.agents.into_iter().map(|row| row.summary);
        agents.extend(rows.filter(|agent| wanted.contains(&agent.id)));
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    let tasks: HashMap<String, String> = if agents.iter().any(|agent| agent.task_id.is_some()) {
        let tasks = current_tasks(data_dir, 0).await.unwrap_or_default();
        let titles = tasks.into_iter();
        titles
            .filter_map(|task| Some((task.task_id, task.title?)))
            .collect()
    } else {
        HashMap::new()
    };
    let now = crate::handoff::now_ms();
    agents
        .into_iter()
        .map(|agent| {
            let task = agent.task_id.as_ref().and_then(|task| tasks.get(task));
            let title = task
                .cloned()
                .unwrap_or_else(|| crate::nav::summary_title(&agent));
            let line = format!(
                "{} · {} · {} ago",
                crate::picker::harness_label(&agent.harness),
                eliot_core::agent_verdict(agent.state, None).label,
                crate::monitor::elapsed_label(now - agent.updated_at),
            );
            (agent.id, (title, line))
        })
        .collect()
}

/// Complete fleet totals for Settings › Usage: Agents working now or
/// starting, all Agents (archived included), and the retention view.
#[derive(Clone, Debug, PartialEq)]
pub struct FleetTotals {
    pub running: usize,
    pub agents: usize,
    pub retention: Option<RetentionView>,
}

/// Exact counts (`agent.list` `total` per state, one row each) and the
/// `daemon.status` retention view: never a sum over the rows a window
/// happened to load.
pub async fn fleet_totals(data_dir: &Path) -> Result<FleetTotals> {
    let count = |state: Option<AgentState>| {
        let params = AgentListRequest {
            archived: ArchivedFilter::Include,
            limit: 1,
            state,
            ..AgentListRequest::default()
        };
        async move {
            crate::client::call(data_dir, &params)
                .await
                .map(|page| page.total)
        }
    };
    let mut running = 0;
    for state in [AgentState::Busy, AgentState::Starting, AgentState::Created] {
        running += count(Some(state)).await?;
    }
    let agents = count(None).await?;
    let request = DaemonStatusRequest::default();
    let status: DaemonStatusResponse = crate::client::call(data_dir, &request).await?;
    Ok(FleetTotals {
        running,
        agents,
        retention: status.retention,
    })
}

/// The decision routing would record for the next launch of `role`
/// (advisory: admission evaluates again).
pub async fn routing_preview(data_dir: &Path, role: Option<String>) -> Result<RoutingDecision> {
    let params = RoutingPreviewRequest { role };
    let reply: RoutingPreviewResponse = crate::client::call(data_dir, &params).await?;
    Ok(reply.decision)
}

/// Safety bound on `models.catalog` pages one listing reads (100 models
/// each). The daemon's own bound is per response, not per listing, so this
/// only stops a misbehaving daemon from paging forever. Reaching it leaves
/// the returned `next` set: the listing is partial and says so.
const CATALOG_MAX_PAGES: usize = 100;

/// The unified model catalogue for the composer's picker: every installed
/// harness with its version, and the models read page by page until the
/// daemon reports the end (`next` absent). If its snapshot revision changes
/// during paging, restart the listing once; never mix pages from two revisions.
/// The daemon caches and coalesces the native reads.
pub async fn models_catalog(data_dir: &Path) -> Result<ModelsCatalogResponse> {
    match read_models_catalog(data_dir).await {
        Err(error)
            if error.code == ErrorCode::Invalid
                && error
                    .message
                    .contains("catalogue cursor is no longer in the listing") =>
        {
            read_models_catalog(data_dir).await
        }
        result => result,
    }
}

pub async fn models_catalog_watch(
    data_dir: &Path,
    revision: Option<String>,
) -> Result<ModelsCatalogWatchResponse> {
    let params = ModelsCatalogWatchRequest { revision };
    let reply = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

async fn read_models_catalog(data_dir: &Path) -> Result<ModelsCatalogResponse> {
    let mut request = ModelsCatalogRequest {
        query: None,
        after: None,
        limit: Some(MAX_CATALOG_LIMIT),
    };
    let mut whole: Option<ModelsCatalogResponse> = None;
    let mut next = None;
    for _ in 0..CATALOG_MAX_PAGES {
        let page: ModelsCatalogResponse = crate::client::call(data_dir, &request).await?;
        next = page.next.clone();
        match whole.as_mut() {
            Some(whole) => {
                if whole.revision != page.revision {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "catalogue cursor is no longer in the listing; restart from the first page",
                    ));
                }
                whole.models.extend(page.models);
                // Every page repeats the aggregate's failed harnesses.
                whole.failures = page.failures;
                whole.stale |= page.stale;
            }
            None => whole = Some(page),
        }
        let Some(after) = next.clone() else {
            break;
        };
        request.after = Some(after);
    }
    let mut whole =
        whole.ok_or_else(|| Error::new(ErrorCode::Unknown, "no catalogue page was read"))?;
    // `next` is the last page's cursor: `None` for a complete listing, set
    // when the page bound stopped the read (a partial listing).
    whole.next = next;
    Ok(whole)
}

/// Provider-supported quota of one harness under its ad-hoc defaults.
pub async fn harness_quota(data_dir: &Path, harness: &str) -> Result<HarnessQuotaResponse> {
    let params = HarnessQuotaRequest {
        harness: harness.to_owned(),
        profile: None,
    };
    let reply: HarnessQuotaResponse = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// The provider holds (`provider.holds`, owner-only), first page.
pub async fn provider_holds(data_dir: &Path) -> Result<eliot_core::api::ProviderHoldsResponse> {
    let params = eliot_core::api::ProviderHoldsRequest::default();
    let reply: eliot_core::api::ProviderHoldsResponse =
        crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// Clear a provider hold (`provider.clear_hold`).
pub async fn provider_clear_hold(
    data_dir: &Path,
    id: String,
    scope: &str,
) -> Result<eliot_core::api::ProviderClearHoldResponse> {
    let params = eliot_core::api::ProviderClearHoldRequest {
        id,
        scope: scope.to_owned(),
    };
    let reply: eliot_core::api::ProviderClearHoldResponse =
        crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// Sanitized configured-profile summaries for the launch picker.
pub async fn list_profiles(data_dir: &Path) -> Result<ProfileListResponse> {
    let params = ProfileListRequest {};
    let reply: ProfileListResponse = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// A Task and the whole text of its report. The steps of the detail hold
/// only the beginning of a long one.
pub async fn task_detail(
    data_dir: &Path,
    task_id: String,
) -> Result<(TaskGetResponse, Option<String>)> {
    let mut request = TaskGetRequest {
        task_id,
        section: "detail".to_owned(),
        rev: None,
        content_digest: None,
        offset: None,
    };
    let detail = crate::client::call(data_dir, &request).await?;
    request.section = "result".to_owned();
    request.rev = Some(detail.task.rev);
    let mut text = String::new();
    loop {
        let page = crate::client::call(data_dir, &request).await?;
        text.push_str(&page.text);
        request.offset = page.next_offset;
        request.content_digest = Some(page.content_digest);
        if request.offset.is_none() {
            break;
        }
    }
    let result: Option<TaskResult> = serde_json::from_str(&text)
        .map_err(|error| crate::client::invalid_reply("task.get", &error.to_string()))?;
    let report = result.and_then(|result| match result {
        TaskResult::Report { artifact, .. } => Some(artifact),
        TaskResult::NoChange { explanation, .. } => Some(explanation),
        TaskResult::Change { .. } => None,
    });
    Ok((detail, report))
}

pub async fn project_tasks(
    data_dir: &Path,
    project_id: String,
    after: Option<String>,
    limit: usize,
) -> Result<TaskListResponse> {
    crate::client::call(
        data_dir,
        &TaskListRequest {
            limit,
            after,
            project_id: Some(project_id),
            since_ms: None,
        },
    )
    .await
}

/// Every unfinished Task and those finished since `since_ms`.
pub async fn current_tasks(
    data_dir: &Path,
    since_ms: i64,
) -> Result<Vec<eliot_core::api::TaskSummary>> {
    let mut request = TaskListRequest {
        limit: eliot_core::api::MAX_TASK_LIST_ROWS,
        after: None,
        project_id: None,
        since_ms: Some(since_ms),
    };
    let mut tasks = Vec::new();
    loop {
        let page = crate::client::call(data_dir, &request).await?;
        tasks.extend(page.tasks);
        request.after = page.next_after;
        if request.after.is_none() {
            return Ok(tasks);
        }
    }
}

/// Why Tasks stopped at a failed step, by Task: when it stopped, and the
/// words on its page. What is `known` of the same stop is not read again.
pub type StopReasons = HashMap<String, (i64, String)>;

pub async fn stop_reasons(
    data_dir: &Path,
    tasks: &[eliot_core::api::TaskSummary],
    mut known: StopReasons,
) -> StopReasons {
    let mut reasons = HashMap::new();
    for task in tasks {
        if task.held_reason.as_deref() != Some("infra")
            || task.status != eliot_core::api::TaskStatus::Held
        {
            continue;
        }
        let at = task.work.as_ref().map_or(0, |work| work.changed_at_ms);
        if let Some(reason) = known.remove(&task.task_id).filter(|(was, _)| *was == at) {
            reasons.insert(task.task_id.clone(), reason);
            continue;
        }
        let request = TaskGetRequest {
            task_id: task.task_id.clone(),
            section: "detail".to_owned(),
            rev: None,
            content_digest: None,
            offset: None,
        };
        if let Ok(reply) = crate::client::call(data_dir, &request).await
            && let Some(wait) = reply.detail.and_then(|detail| detail.wait)
        {
            reasons.insert(task.task_id.clone(), (at, wait.next_step));
        }
    }
    reasons
}

/// Who works where in one project (`who`): each live Agent's files by
/// Git, its commits against the base and its claims; shared checkouts.
pub async fn who(data_dir: &Path, project: String) -> Result<eliot_core::api::WhoResponse> {
    let params = eliot_core::api::WhoRequest {
        path: None,
        project: Some(project),
        history: None,
    };
    let reply = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

//! The one client module behind the Settings page.
//!
//! Every setting the desktop reads or writes goes through the daemon's
//! unified `settings.read` / `settings.save` (one store, revision-guarded,
//! with author history), including the desktop's own `[desktop]`
//! preferences ([`crate::settings`]). The remaining calls are the runtime
//! reads and file-owned APIs the settings document does not cover:
//! `profile.list` (launchability), `project.list` (resolved registrations),
//! `routing.preview`, `rule.list`, `script.list/read/save`, `timer.run`,
//! `task.get` (folder timer readback), the rule worker's health (`daemon.status`),
//! `workspace.list` (managed worktrees) and the fleet totals for Usage
//! (`agent.list` counts and the `daemon.status` retention view).
//! Each runs the same request/response validators the CLI runs.

use eliot_core::ErrorCode;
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
    RetentionView, RoutingPreviewRequest, RoutingPreviewResponse, RuleListEntry, RuleListRequest,
    RuleListResponse, ScriptListRequest, ScriptListResponse, ScriptReadRequest, ScriptReadResponse,
    ScriptSaveRequest, ScriptSaveResponse, SettingsReadResponse, SettingsSaveRequest,
    SettingsSaveResponse, TaskGetRequest, TaskGetResponse, TaskListRequest, TaskListResponse,
    TimerRunRequest, WorkspaceListRequest, WorkspaceListResponse,
    discovery::ProjectListViewRequest,
};
use eliot_core::{Command, Error, Result, RoutingDecision};
use serde_json::Value;

use crate::settings::{self, Preferences};

/// Write the `[desktop]` preferences (the window persists at close).
pub async fn save_preferences(
    data_dir: &Path,
    preferences: Preferences,
) -> Result<SettingsSaveResponse> {
    settings::save_preferences(data_dir, preferences).await
}

/// Every settings section, its revision and history; imports the legacy
/// per-user preferences file once when `[desktop]` is absent.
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
        Duration::from_secs(60),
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
    let value = eliot_client::client_call(data_dir, "project.list", params).await?;
    let registrations: Vec<ProjectRegistrationView> =
        serde_json::from_value(value).map_err(|error| {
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
            crate::client::list_agents(data_dir, &params)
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

#[derive(Clone, Debug, Default)]
pub enum RuleWorker {
    #[default]
    Unreadable,
    Running,
    Starting,
    Down(String),
}

/// Rule worker health from the daemon's own task status.
pub async fn rule_worker(data_dir: &Path) -> Result<RuleWorker> {
    use eliot_core::api::WorkerTaskHealth;
    let request = DaemonStatusRequest::default();
    let status: DaemonStatusResponse = crate::client::call(data_dir, &request).await?;
    Ok(status
        .automation_tasks
        .iter()
        .find(|task| task.name == "rule_worker")
        .map_or(RuleWorker::Unreadable, |task| match task.health {
            WorkerTaskHealth::Running => RuleWorker::Running,
            WorkerTaskHealth::Starting => RuleWorker::Starting,
            WorkerTaskHealth::Stopped => RuleWorker::Down("stopped".to_owned()),
            WorkerTaskHealth::Failed => RuleWorker::Down(task.failure_code.as_deref().map_or_else(
                || "stopped after an error".to_owned(),
                |code| format!("stopped after an error ({code})"),
            )),
        }))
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

/// Clear a provider hold with the owner's corrective evidence
/// (`provider.clear_hold`): `credentials_updated` after a sign-in,
/// `configuration_updated` after a settings fix, `owner_verified` to clear
/// it anyway.
pub async fn provider_clear_hold(
    data_dir: &Path,
    id: String,
    scope: &str,
    evidence: eliot_core::api::ProviderCorrectiveEvidence,
) -> Result<eliot_core::api::ProviderClearHoldResponse> {
    let params = eliot_core::api::ProviderClearHoldRequest {
        id,
        scope: scope.to_owned(),
        corrective_evidence: evidence,
        expected_probe_command: None,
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

/// Rules of one namespace (global when `project` is absent), paging until
/// an empty page, at most `RULE_PAGES` pages; `true` when more remain.
pub async fn list_rules(
    data_dir: &Path,
    project: Option<String>,
) -> Result<(Vec<RuleListEntry>, bool)> {
    const RULE_PAGES: usize = 5;
    let mut rules = Vec::new();
    let mut after = None;
    for _ in 0..RULE_PAGES {
        let params = RuleListRequest {
            project: project.clone(),
            after: after.clone(),
            limit: 200,
        };
        let reply: RuleListResponse = crate::client::call(data_dir, &params).await?;
        if reply.rules.is_empty() {
            return Ok((rules, false));
        }
        after = reply.next.clone();
        rules.extend(reply.rules);
        if after.is_none() {
            return Ok((rules, false));
        }
    }
    Ok((rules, true))
}

/// Existing script entries under the approved Run roots.
pub async fn list_scripts(data_dir: &Path) -> Result<ScriptListResponse> {
    let mut params = ScriptListRequest::default();
    let mut roots: Vec<eliot_core::api::ScriptRootView> = Vec::new();
    loop {
        let reply: ScriptListResponse = crate::client::call(data_dir, &params).await?;
        for root in reply.roots {
            if let Some(existing) = roots.iter_mut().find(|r| r.project == root.project) {
                existing.entries.extend(root.entries);
                existing.truncated |= root.truncated;
            } else {
                roots.push(root);
            }
        }
        match reply.next_cursor {
            Some(next) => params.cursor = Some(next),
            None => break,
        }
    }
    Ok(ScriptListResponse {
        roots,
        next_cursor: None,
    })
}

/// One script entry's text and revision.
pub async fn read_script(
    data_dir: &Path,
    project: Option<String>,
    path: String,
) -> Result<ScriptReadResponse> {
    let params = ScriptReadRequest { project, path };
    let reply: ScriptReadResponse = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// Validate (dry run) or save one script entry from `expected_revision`.
pub async fn save_script(
    data_dir: &Path,
    project: Option<String>,
    path: String,
    expected_revision: String,
    content: String,
    dry_run: bool,
) -> Result<ScriptSaveResponse> {
    let params = ScriptSaveRequest {
        project,
        path,
        expected_revision,
        content,
        dry_run,
    };
    let reply: ScriptSaveResponse = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// Run one explicit occurrence of a timer (the existing Owner Run path).
pub async fn run_timer(
    data_dir: &Path,
    mutation_id: String,
    project: Option<String>,
    rule: &str,
) -> Result<Command> {
    let request = TimerRunRequest::new(mutation_id, rule);
    let request = match project {
        Some(project) => request.in_project(project),
        None => request,
    };
    let reply: Command = crate::client::call(data_dir, &request).await?;
    Ok(reply)
}

/// Read the live Task projection for a folder timer receipt.
pub async fn get_task(data_dir: &Path, task_id: &str) -> Result<TaskGetResponse> {
    let request = TaskGetRequest {
        task_id: task_id.to_owned(),
        section: "task.md".to_owned(),
        rev: None,
        content_digest: None,
        offset: None,
    };
    crate::client::call(data_dir, &request).await
}

pub async fn task_detail(data_dir: &Path, task_id: String) -> Result<TaskGetResponse> {
    crate::client::call(
        data_dir,
        &TaskGetRequest {
            task_id,
            section: "detail".to_owned(),
            rev: None,
            content_digest: None,
            offset: None,
        },
    )
    .await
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
        },
    )
    .await
}

/// One approved rule source file and its byte revision (`rule.read`).
pub async fn read_rule_file(
    data_dir: &Path,
    project: Option<String>,
    path: String,
) -> Result<eliot_core::api::RuleReadResponse> {
    let params = eliot_core::api::RuleReadRequest { project, path };
    let reply = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// Replace a rule source file against the revision it was read at
/// (`rule.save`); saving never runs anything.
pub async fn save_rule_file(
    data_dir: &Path,
    project: Option<String>,
    path: String,
    expected_revision: Option<String>,
    content: String,
) -> Result<eliot_core::api::RuleSaveResponse> {
    let params = eliot_core::api::RuleSaveRequest {
        project,
        path,
        expected_revision,
        content,
    };
    let reply = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// Remove a rule source file against its revision (`rule.delete`).
pub async fn delete_rule_file(
    data_dir: &Path,
    project: Option<String>,
    path: String,
    expected_revision: String,
) -> Result<eliot_core::api::RuleDeleteResponse> {
    let params = eliot_core::api::RuleDeleteRequest {
        project,
        path,
        expected_revision,
    };
    let reply = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

/// One rule's latest action outcome and latest refusal (`rule.get`).
pub async fn rule_status(
    data_dir: &Path,
    project: Option<String>,
    id: String,
) -> Result<eliot_core::api::RuleShowView> {
    let mut params = eliot_core::api::RuleGetRequest::new(id);
    if let Some(project) = project {
        params = params.in_project(project);
    }
    params.validate()?;
    let reply = eliot_client::client_call_typed(data_dir, "rule.get", &params).await?;
    params
        .validate_show_response(&reply)
        .map_err(|error| crate::client::invalid_reply("rule.get", &error.message))?;
    Ok(reply)
}

/// Who works where in one project (`who`): each live Agent's files by
/// Git, its commits against the base and its claims; shared checkouts.
pub async fn who(data_dir: &Path, project: String) -> Result<eliot_core::api::WhoResponse> {
    let params = eliot_core::api::WhoRequest {
        project: Some(project),
        history: None,
    };
    let reply = crate::client::call(data_dir, &params).await?;
    Ok(reply)
}

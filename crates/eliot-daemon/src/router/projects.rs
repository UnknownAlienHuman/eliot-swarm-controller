use super::*;
use eliot_core::api::{
    ProjectDiscoverRequest,
    discovery::{ProjectGetRequest, ProjectListViewRequest},
};

#[derive(Default)]
pub(super) struct ProjectConfiguration {
    revision: Option<Option<String>>,
    last_error: Option<String>,
}

impl Router {
    /// Route a committed refusal for native requests whose reply cannot carry
    /// text. The synchronous request intake already holds the tool and blocks
    /// approval. Only this live receipt drives the ordinary deny and context.
    pub(crate) async fn deliver_project_guard(&self, event: &Event) -> Result<()> {
        use eliot_core::{
            InjectArgs,
            requests::{ApprovalArgs, ApprovalDecision, ApprovalRequest},
        };

        if event.kind != "request.opened" || event.source != "stream" {
            return Ok(());
        }
        let Some(subject) = &event.subject else {
            return Ok(());
        };
        let Some(point) = HarnessCapabilities::of(&subject.harness).guard_refusal_point else {
            return Ok(());
        };
        let details = &event.data["details"];
        if details.get("guard_refusal").is_none() {
            return Ok(());
        }
        let approval: ApprovalRequest = serde_json::from_value(details.clone()).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "guarded approval details are invalid",
            )
        })?;
        let Some(message) = approval.guard_refusal else {
            return Ok(());
        };
        let Some(agent) = &event.agent else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "guarded request has no Agent",
            ));
        };
        let Some(generation) = event.generation else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "guarded request has no generation",
            ));
        };
        let turn_id = required_text(&event.data, "turn_id")?.to_owned();
        let request_id = required_text(&event.data, "request_id")?.to_owned();
        if !approval
            .choices
            .iter()
            .any(|choice| choice.decision == ApprovalDecision::Deny)
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "guarded request offers no refusal option",
            ));
        }
        let mut deny = SubmitCommand::new(ulid::Ulid::generate().to_string(), "deny");
        deny.target = Some(agent.clone());
        deny.expected_generation = Some(generation);
        deny.expected_turn_id = Some(turn_id.clone());
        deny.request_id = Some(request_id);
        deny.args = serde_json::to_value(ApprovalArgs {
            choice_id: None,
            feedback: None,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "guard reply could not be encoded"))?;
        self.submit(&json!(deny), &Principal::Owner, "command.submit")
            .await?;

        let mut inject = SubmitCommand::new(ulid::Ulid::generate().to_string(), "inject");
        inject.target = Some(agent.clone());
        inject.expected_generation = Some(generation);
        inject.expected_turn_id = Some(turn_id);
        inject.args = json!(InjectArgs {
            text: message,
            point,
            expires_at_ms: Some(now_ms().saturating_add(60_000)),
        });
        self.submit(&json!(inject), &Principal::Owner, "command.submit")
            .await?;
        Ok(())
    }

    pub(super) async fn project_get(
        &self,
        params: RpcParams<'_, eliot_core::api::discovery::ProjectGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectRegistrationView>> {
        require_owner(principal)?;
        let request: ProjectGetRequest = params.decode()?;
        request.validate()?;
        let registration = self
            .read_snapshot(move |store| {
                let mut registration = store
                    .get_project_registration("owner", &request.id)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotFound, "project registration was not found")
                    })?;
                registration.policy_usage =
                    store.project_policy_usage(&registration.id, now_ms())?;
                Ok(registration)
            })
            .await?;
        // project.list retains the row for the desktop's missing-folder view.
        // On project.get, check the specific checkout before consulting shared
        // Git observations: a deleted worktree can still have a healthy common dir.
        crate::project_registration::verify_project_registration(&registration)
            .await
            .map_err(|error| {
                if error.code == ErrorCode::Unavailable {
                    Error::new(
                        ErrorCode::WorkspaceUnavailable,
                        "Project folder is missing or unreadable; move or remove the project.",
                    )
                } else {
                    error
                }
            })?;
        let mut registrations = [registration];
        self.project_git_readbacks(&mut registrations, true, request.include_git_state)
            .await;
        display_project_registration(&mut registrations[0]);
        let [registration] = registrations;
        registration.validate()?;
        RpcReply::encode_internal(registration, "project registration could not be encoded")
    }

    pub(super) async fn project_list(
        &self,
        params: RpcParams<'_, eliot_core::api::discovery::ProjectListViewRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<Vec<eliot_core::api::ProjectRegistrationView>>> {
        require_owner(principal)?;
        let request: ProjectListViewRequest = params.decode()?;
        let mut registrations = self
            .read_snapshot(|store| {
                let mut registrations =
                    store.list_project_registrations("owner", None, PAGE_MAX)?;
                let now = now_ms();
                let projects: Vec<_> = registrations
                    .iter()
                    .map(|registration| registration.id.as_str())
                    .collect();
                let policy_usage = store.project_policy_usage_for_projects(&projects, now)?;
                for (registration, policy_usage) in registrations.iter_mut().zip(policy_usage) {
                    registration.policy_usage = policy_usage;
                }
                Ok(registrations)
            })
            .await?;
        self.project_git_readbacks(&mut registrations, false, request.include_git_state)
            .await;
        for registration in &mut registrations {
            display_project_registration(registration);
        }
        for registration in &registrations {
            registration.validate()?;
        }
        RpcReply::encode_internal(registrations, "project registrations could not be encoded")
    }

    pub(super) async fn project_git_readbacks(
        &self,
        registrations: &mut [ProjectRegistrationView],
        single: bool,
        include_git_state: bool,
    ) {
        let reporter = WorkerReporter::new(self.clone(), self.secret_policy_snapshot());
        self.inner
            .monitoring
            .project_readbacks(registrations, single, include_git_state, &|event| {
                reporter.project_readback(event)
            })
            .await;
    }

    /// Owner page of the worktrees Swarm manages, from the retained
    /// workspace preparations (not from Agent project labels).
    pub(super) async fn workspace_list(
        &self,
        params: RpcParams<'_, eliot_core::api::WorkspaceListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::WorkspaceListResponse>> {
        require_owner(principal)?;
        let request: eliot_core::api::WorkspaceListRequest = params.decode()?;
        request.validate()?;
        let after = request.after.clone();
        let (rows, total, truncated) = self
            .read_snapshot(move |store| {
                store.list_managed_workspaces(after.as_deref(), request.limit)
            })
            .await?;
        let workspaces: Vec<eliot_core::api::ManagedWorkspaceView> = rows
            .into_iter()
            .map(|row| eliot_core::api::ManagedWorkspaceView {
                agent: row.agent,
                project: row.project,
                repo_path: row.repo_path,
                branch: row.requested_branch,
                worktree_path: row.worktree_path,
                phase: row.phase,
                updated_at: row.updated_at,
            })
            .collect();
        let response = eliot_core::api::WorkspaceListResponse {
            next: workspaces.last().map(|row| row.agent.clone()),
            truncated: truncated && !workspaces.is_empty(),
            total,
            workspaces,
        };
        request.validate_response(&response)?;
        RpcReply::encode_internal(response, "workspace.list could not be encoded")
    }

    pub(super) async fn project_discover(
        &self,
        params: RpcParams<'_, eliot_core::api::ProjectDiscoverRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProjectDiscoverResponse>> {
        require_owner(principal)?;
        let request: ProjectDiscoverRequest = params.decode()?;
        request.validate()?;
        let response =
            project_discovery::discover_project(self, std::path::Path::new(&request.workspace))
                .await?;
        request.validate_response(&response)?;
        RpcReply::encode_internal(response, "project discovery could not be encoded")
    }

    // The periodic refresh and the next routing decision take the same edit.
    pub(crate) async fn refresh_project_configuration(&self) {
        let mut accepted = self.inner.project_config.lock().await;
        if let Err(error) = self.reconcile_configured_projects(&mut accepted).await {
            let message = error.message.to_string();
            if accepted.last_error.as_ref() != Some(&message) {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.project_registration_reconciliation_failed",
                    &[("path", "config.toml")],
                    Some(&error),
                );
                accepted.last_error = Some(message);
            }
        } else {
            accepted.last_error = None;
        }
    }

    async fn reconcile_configured_projects(
        &self,
        accepted: &mut ProjectConfiguration,
    ) -> Result<()> {
        let root = &self.inner.data_root;
        let source = crate::config::read_config_source(root)?;
        let revision = source
            .as_deref()
            .map(crate::config::profiles_edit::revision_of);
        if accepted.revision.as_ref() == Some(&revision) {
            return Ok(());
        }
        let configured = source
            .as_deref()
            .map(crate::config::settings::project_configs)
            .transpose()?
            .unwrap_or_default();
        let policy = self.secret_policy_snapshot();
        let mut unavailable = Vec::new();
        let mut inputs =
            crate::project_registration::resolve_registrations(configured, |project, error| {
                crate::logging::record(
                    &policy,
                    "daemon.project_registration_reconciliation_failed",
                    &[("project", &project.id)],
                    Some(&error),
                );
                unavailable.push(project);
                Ok(())
            })
            .await?;
        let rearmed = {
            let _publication = self.inner.store.settings.write().await;
            if crate::config::settings::current_revision(root)? != revision {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "project settings changed during reconciliation",
                ));
            }
            if !unavailable.is_empty() {
                self.inner.store.read(|reader| {
                    crate::project_registration::retain_unavailable(
                        reader,
                        &mut inputs,
                        &unavailable,
                    )
                })?;
            }
            if let Some(source) = source.as_deref()
                && let Some(update) = crate::config::plan_loaded_profile_routes(
                    source,
                    self.inner.store.read(|store| store.routes_definition())?,
                )?
            {
                crate::config::require_definition_safe(&update.definition, &policy)?;
                self.inner.store.write(|store, _| {
                    store.bootstrap_definitions(None, Some(update), false, None)
                })?;
                self.signal_task_policy();
            }
            self.inner
                .store
                .write(|s, now| s.reconcile_project_registrations("owner", &inputs, now))?
        };
        accepted.revision = Some(revision);
        // Registration revisions commit without a Task event.
        self.inner.checkpoint_configuration_changed.notify_one();
        self.inner.publication_wake.notify_one();
        if rearmed {
            self.signal_progress();
        }
        Ok(())
    }
}

/// Whether a registration id was minted by project auto-discovery
/// (`project-<sha256>`): such ids are opaque and never name the standard
/// directory.
pub(super) fn is_auto_project_id(id: &str) -> bool {
    id.len() == "project-".len() + 64
        && id.starts_with("project-")
        && id["project-".len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
}

/// The checkout folder name for a launch workspace path.
pub(super) fn workspace_folder_name(workspace: &str) -> Option<String> {
    std::path::Path::new(workspace)
        .file_name()
        .and_then(|name| name.to_str())
        .map(str::to_owned)
}

/// Owner-facing spelling of one project registration view: `checkout`,
/// `repo_common_dir` and every live checkout path lose the verbatim prefix.
/// Stored registration values and Git identity comparisons stay untouched.
fn display_project_registration(registration: &mut ProjectRegistrationView) {
    registration.checkout = eliot_core::display_path(&registration.checkout);
    registration.repo_common_dir = eliot_core::display_path(&registration.repo_common_dir);
    for checkout in &mut registration.checkouts {
        checkout.path = eliot_core::display_path(&checkout.path);
    }
}

/// A path as the daemon's Git identity compares it: no verbatim prefix, one
/// separator, no trailing separator, case-insensitive on Windows. This is
/// the same spelling the desktop sidebar uses for `project:repo:*` keys.
fn display_path_key(path: &str) -> String {
    let path = if path.starts_with(r"\\?\UNC\") {
        path.to_owned()
    } else {
        path.strip_prefix(r"\\?\").unwrap_or(path).to_owned()
    };
    let unified = path.replace('\\', "/");
    let trimmed = unified.trim_end_matches('/');
    if cfg!(windows) {
        trimmed.to_lowercase()
    } else {
        trimmed.to_owned()
    }
}

/// The repository folder implied by a Git common directory:
/// `<folder>/.git` is checked out at `folder`; any other common directory
/// names itself without a trailing `.git`. Mirrors the desktop sidebar.
fn repository_folder(common_dir: &str) -> Option<String> {
    let shown = if common_dir.starts_with(r"\\?\UNC\") {
        common_dir.to_owned()
    } else {
        common_dir
            .strip_prefix(r"\\?\")
            .unwrap_or(common_dir)
            .to_owned()
    };
    let shown = shown.trim_end_matches(['\\', '/']);
    let mut parts = shown.rsplitn(2, ['\\', '/']);
    let last = parts.next().unwrap_or(shown);
    if last.eq_ignore_ascii_case(".git")
        && let Some(main) = parts.next().filter(|main| !main.is_empty())
    {
        return workspace_folder_name(main);
    }
    let name = last
        .strip_suffix(".git")
        .filter(|name| !name.is_empty())
        .unwrap_or(last);
    (!name.is_empty()).then(|| name.to_owned())
}

/// The project's logical name for a standard worktree directory
/// (docs/spec/configuration.md): the owner's `[desktop] display_names`
/// entry first, else the `origin` repository name read live from Git without
/// credentials, else the main checkout's folder. A registration ID names
/// nothing a person reads and is never used.
pub(super) async fn project_logical_name(
    data_root: &std::path::Path,
    registration_id: Option<&str>,
    workspace: &str,
) -> Result<String> {
    let git = crate::workspace_git::WorkspaceGit::new().ok();
    let mut common_dir: Option<String> = None;
    if let Some(git) = git.as_ref()
        && let Ok((_, common)) = git.repository_identity(workspace).await
    {
        common_dir = Some(common);
    }
    // The owner's display name wins when one names this project.
    {
        let mut keys = Vec::new();
        if let Some(common) = common_dir.as_deref() {
            keys.push(format!("project:repo:{}", display_path_key(common)));
        }
        if let Some(id) = registration_id.filter(|id| !id.trim().is_empty()) {
            keys.push(format!("project:{id}"));
        }
        keys.push(format!("project:folder:{}", display_path_key(workspace)));
        if let Some(name) = crate::config::load_project_display_name(data_root, &keys)
            && !name.trim().is_empty()
        {
            return Ok(name);
        }
    }
    // Else the repository name of the `origin` remote.
    if let (Some(git), Some(common)) = (git.as_ref(), common_dir.as_deref())
        && let Some(origin) = git.origin_name(common).await
        && !origin.trim().is_empty()
    {
        return Ok(origin);
    }
    // Else the main checkout's folder: registration IDs (including
    // configured ones) never name the directory.
    if let Some(common) = common_dir.as_deref()
        && let Some(folder) = repository_folder(common)
        && !folder.trim().is_empty()
    {
        return Ok(folder);
    }
    workspace_folder_name(workspace)
        .filter(|folder| !folder.trim().is_empty())
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch workspace has no project name"))
}

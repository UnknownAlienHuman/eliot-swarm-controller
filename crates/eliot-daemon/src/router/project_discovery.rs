//! Project registration and resolution for Owner requests and launch preparation.

use eliot_core::ErrorCode;
use eliot_core::{
    Error, Result, SecretPolicy,
    api::{ProjectDiscoverResponse, ProjectRegistrationView},
};
use eliot_store::ProjectRegistrationInput;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

/// Read and register an Owner-opened or launched Git checkout. A non-Git
/// directory is a no-op; existing project settings and their allowlists are
/// preserved.
pub(super) async fn discover_project(
    router: &super::Router,
    workspace: &Path,
) -> Result<ProjectDiscoverResponse> {
    use crate::config::settings;

    let Some((checkout, common_dir, linked)) = workspace_identity(workspace).await? else {
        return Ok(ProjectDiscoverResponse { project: None });
    };
    let data_root = &router.inner.data_root;
    let store = &router.inner.store;
    let policy = router.secret_policy_snapshot();
    let (revision, configured) = settings::project_configs_snapshot(data_root)?;
    let matching = matching_project(configured, &checkout, &common_dir, linked).await?;
    let registration_snapshot = if matching.is_none() {
        use eliot_core::api::SettingsSection::{Profiles, Projects};
        Some(settings::read_snapshot(
            data_root,
            Some(&[Profiles, Projects]),
            &policy,
        )?)
    } else {
        None
    };
    let publication = store.settings.write().await;
    if settings::current_revision(data_root)? != revision {
        return Err(Error::new(
            ErrorCode::Conflict,
            "project settings changed during discovery",
        ));
    }
    let (project, rearmed_cleanup) = match matching {
        Some((definition, registered_checkout, registered_common)) => {
            let (project, rearmed) = upsert_discovered_project(
                store,
                definition,
                &registered_checkout,
                &registered_common,
            )
            .await?;
            (Some(project), rearmed)
        }
        None => {
            let snapshot = registration_snapshot.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "project registration settings snapshot is missing",
                )
            })?;
            let registration = register_project(
                data_root,
                store,
                &checkout,
                &common_dir,
                revision.as_deref(),
                &policy,
                snapshot,
            )
            .await;
            if !matches!(registration, Ok((None, _))) {
                router.signal_task_policy();
            }
            registration?
        }
    };
    drop(publication);
    if rearmed_cleanup {
        router.signal_progress();
    }
    Ok(ProjectDiscoverResponse { project })
}

/// Resolve an existing registration for a launch that cannot discover projects.
pub(super) async fn resolve_registered_project(
    data_root: &Path,
    workspace: &Path,
) -> Result<Option<String>> {
    use crate::config::settings;

    let (revision, configured) = settings::project_configs_snapshot(data_root)?;
    if configured.is_empty() {
        return Ok(None);
    }
    let Some((checkout, common_dir, linked)) = workspace_identity(workspace).await? else {
        return Ok(None);
    };
    let matching = matching_project(configured, &checkout, &common_dir, linked).await?;
    if settings::current_revision(data_root)? != revision {
        return Err(Error::new(
            ErrorCode::Conflict,
            "project settings changed during resolution",
        ));
    }
    Ok(matching.map(|(project, _, _)| project.id))
}

async fn matching_project(
    projects: Vec<crate::config::ProjectRegistrationConfig>,
    checkout: &str,
    common_dir: &str,
    linked: bool,
) -> Result<Option<(crate::config::ProjectRegistrationConfig, String, String)>> {
    if projects.is_empty() {
        return Ok(None);
    }
    let git = crate::workspace_git::WorkspaceGit::new()?;
    let mut best = None;
    let mut rank = 0;
    let mut ambiguous = false;
    for project in projects {
        let (registered_checkout, registered_common, registered_linked) =
            match git.discover_repository_identity(&project.path).await {
                Ok(identity) => identity,
                Err(error) if error.code == ErrorCode::Unavailable => continue,
                Err(error) => return Err(error),
            };
        if !same_git_path(&registered_common, common_dir) {
            continue;
        }
        let candidate_rank = if linked && !registered_linked {
            // A legacy worktree entry cannot supersede the repository grant.
            2
        } else if linked || same_git_path(&registered_checkout, checkout) {
            1
        } else {
            continue;
        };
        if candidate_rank > rank {
            best = Some((project, registered_checkout, registered_common));
            rank = candidate_rank;
            ambiguous = false;
        } else if candidate_rank == rank {
            ambiguous = true;
        }
    }
    if ambiguous {
        return Err(Error::new(
            ErrorCode::Conflict,
            "multiple project registrations match the checkout",
        ));
    }
    if let Some((_, registered_checkout, _)) = &best
        && !same_git_path(registered_checkout, checkout)
    {
        crate::project_registration::check_project_checkout(Path::new(registered_checkout))?;
    }
    Ok(best)
}

fn same_git_path(left: &str, right: &str) -> bool {
    #[cfg(windows)]
    {
        // `fs::canonicalize` on Windows yields the verbatim \\?\ form while a
        // Git identity readback reports the drive-letter form. The same checkout
        // must compare equal however each side was produced, or a registration
        // that already matches is refused as changed and discovery fails.
        eliot_core::display_path(left).eq_ignore_ascii_case(&eliot_core::display_path(right))
    }
    #[cfg(not(windows))]
    {
        left == right
    }
}

async fn workspace_identity(workspace: &Path) -> Result<Option<(String, String, bool)>> {
    let path = workspace
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "project workspace path is not UTF-8"))?;
    let git = match crate::workspace_git::WorkspaceGit::new() {
        Ok(git) => git,
        Err(error) if error.code == ErrorCode::Unavailable => return Ok(None),
        Err(error) => return Err(error),
    };
    match git.discover_repository_identity(path).await {
        Ok(identity) => {
            crate::project_registration::check_project_checkout(Path::new(&identity.0))?;
            Ok(Some(identity))
        }
        Err(error) if error.code == ErrorCode::Unavailable => Ok(None),
        Err(error) => Err(error),
    }
}

async fn register_project(
    data_root: &Path,
    store: &crate::rpc_latency::StoreLock,
    checkout: &str,
    common_dir: &str,
    expected_revision: Option<&str>,
    policy: &SecretPolicy,
    snapshot: crate::config::settings::SettingsSnapshot,
) -> Result<(Option<ProjectRegistrationView>, bool)> {
    use crate::config::settings::{self, SettingsAuthor};
    use eliot_core::api::SettingsSection::{Profiles, Projects};

    let read = store.read(|reader| snapshot.into_response(reader))?;
    if read.revision.as_deref() != expected_revision {
        return Err(Error::new(
            ErrorCode::Conflict,
            "project settings changed during discovery",
        ));
    }
    let profiles = read
        .sections
        .get(&Profiles)
        .cloned()
        .unwrap_or_else(|| json!({}));
    let profile_names = profiles
        .as_object()
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "settings profiles are not an object",
            )
        })?
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    if profile_names.is_empty() {
        return Ok((None, false));
    }
    let mut projects = read
        .sections
        .get(&Projects)
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let id = project_id(checkout);
    if projects.contains_key(&id) {
        return Err(Error::new(
            ErrorCode::Conflict,
            "project registration ID already belongs to another checkout",
        ));
    }
    let entry = json!({
        "path": checkout,
        "profiles": profile_names,
        "actions": ["launch", "send"],
    });
    projects.insert(id.clone(), entry);
    let mut sections = BTreeMap::new();
    sections.insert(Projects, Value::Object(projects));
    settings::save_internal(
        data_root,
        store,
        read.revision.as_deref(),
        &sections,
        SettingsAuthor::ProjectDiscovery,
        false,
        policy,
    )
    .await?;

    let definition = crate::config::load_project_registration_config(data_root)?
        .into_iter()
        .find(|project| project.id == id)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "saved project registration disappeared",
            )
        })?;
    upsert_discovered_project(store, definition, checkout, common_dir)
        .await
        .map(|(project, rearmed)| (Some(project), rearmed))
}

async fn upsert_discovered_project(
    store: &crate::rpc_latency::StoreLock,
    definition: crate::config::ProjectRegistrationConfig,
    checkout: &str,
    common_dir: &str,
) -> Result<(ProjectRegistrationView, bool)> {
    let configured_checkout = std::fs::canonicalize(&definition.path).map_err(|_| {
        Error::new(
            ErrorCode::Conflict,
            "project checkout changed during discovery",
        )
    })?;
    if !configured_checkout
        .to_str()
        .is_some_and(|path| same_git_path(path, checkout))
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "project registration changed during discovery",
        ));
    }
    let input = ProjectRegistrationInput {
        id: definition.id,
        checkout: checkout.to_owned(),
        repo_common_dir: common_dir.to_owned(),
        git: definition.git,
        profiles: definition.profiles,
        actions: definition.actions,
    };
    store
        .upsert_project_registration("owner", &input)
        .await
        .map(|change| change.value)
}

fn project_id(checkout: &str) -> String {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(checkout.as_bytes());
    let digest = hasher.finalize();
    let mut id = String::from("project-");
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(id, "{byte:02x}");
    }
    id
}

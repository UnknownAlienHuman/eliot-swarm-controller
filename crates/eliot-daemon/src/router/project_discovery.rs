//! Project registration and resolution for Owner requests and launch preparation.

use eliot_core::{
    Error, Result, SecretPolicy,
    api::{ProjectDiscoverResponse, ProjectRegistrationView},
};
use eliot_core::{ErrorCode, workspace_paths_equal as same_git_path};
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
            let registration =
                register_project(data_root, store, &checkout, &common_dir, &policy).await;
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
    router: &super::Router,
    workspace: &Path,
) -> Result<Option<ProjectRegistrationView>> {
    let Some((checkout, common, linked)) = workspace_identity(workspace).await? else {
        return Ok(None);
    };
    let projects = router
        .inner
        .store
        .read(|store| store.list_project_registrations("owner", None, super::PAGE_MAX))?;
    let mut matches = projects.into_iter().filter(|p| {
        same_git_path(&p.repo_common_dir, &common)
            && (linked || same_git_path(&p.checkout, &checkout))
    });
    let Some(first) = matches.next() else {
        return Ok(None);
    };
    if matches.next().is_none() {
        crate::project_registration::verify_project_registration(&first).await?;
        return Ok(Some(first));
    }
    // When several linked checkouts share one repository prefer its primary grant.
    let configured = crate::config::load_project_registration_config(&router.inner.data_root)?;
    let Some((project, _, _)) = matching_project(configured, &checkout, &common, linked).await?
    else {
        return Ok(None);
    };
    router
        .inner
        .store
        .read(|store| store.get_project_registration("owner", &project.id))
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
    store: &crate::store_lock::StoreLock,
    checkout: &str,
    common_dir: &str,
    policy: &SecretPolicy,
) -> Result<(Option<ProjectRegistrationView>, bool)> {
    use crate::config::settings::{self, SettingsAuthor};
    use eliot_core::api::SettingsSection::{Profiles, Projects};

    let snapshot = settings::read_snapshot(data_root, Some(&[Profiles, Projects]), policy)?;
    let read = store.read(|reader| snapshot.into_response(reader))?;
    let profile_names: Vec<_> = read
        .sections
        .get(&Profiles)
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|entries| entries.keys())
        .collect();
    if profile_names.is_empty() {
        return Ok((None, false));
    }
    let mut projects = read
        .sections
        .get(&Projects)
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let id = format!(
        "project-{}",
        eliot_core::api::sha256_hex(checkout.as_bytes())
    );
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
    let sections = BTreeMap::from([(Projects, Value::Object(projects))]);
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
    store: &crate::store_lock::StoreLock,
    definition: crate::config::ProjectRegistrationConfig,
    checkout: &str,
    common_dir: &str,
) -> Result<(ProjectRegistrationView, bool)> {
    let input = crate::project_registration::registration_input(
        &definition,
        checkout.to_owned(),
        common_dir.to_owned(),
    );
    store
        .write(|s, now| s.upsert_project_registration("owner", &input, now))
        .map(|change| change.value)
}

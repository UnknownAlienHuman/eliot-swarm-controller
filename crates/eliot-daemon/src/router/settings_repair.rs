//! Settings access when a bad config prevents normal daemon startup.
use eliot_core::ErrorCode;
use std::path::Path;

use eliot_core::api::{
    SettingsReadRequest, SettingsReadResponse, SettingsSaveRequest, SettingsSaveResponse,
    SettingsSection,
};
use eliot_core::{Error, Result, SecretPolicy};

use crate::config::{ProjectRegistrationConfig, profiles_edit, settings};
use crate::platform::DataDir;
use crate::platform::data_dir::DaemonLock;
use crate::project_registration::{project_registration_inputs, retained_registration};
use crate::rpc_latency::StoreLock;

/// Read the settings document with the normal validator while the daemon is offline.
pub fn read_settings_for_repair(path: &Path) -> Result<SettingsReadResponse> {
    let (root, _lock, policy) = open_offline(path)?;
    let request = SettingsReadRequest::default();
    let snapshot = settings::read_snapshot(root.path(), None, &policy)?;
    let store = eliot_store::Store::open(&root.path().join("eliot.db"))?;
    let reply = snapshot.into_response(&store)?;
    request.validate_response(&reply)?;
    Ok(reply)
}

/// Validate or save a repair through the same revision-checked writer as settings.save.
pub async fn save_settings_for_repair(
    path: &Path,
    request: &SettingsSaveRequest,
) -> Result<SettingsSaveResponse> {
    request.validate()?;
    let (root, _lock, policy) = open_offline(path)?;
    let projects = resolve_projects_for_save(root.path(), request, &policy).await?;
    let db = root.path().join("eliot.db");
    let store = StoreLock::new(
        eliot_store::Store::open(&db)?,
        eliot_store::ProjectionReaders::new(db),
    );
    // No controller owns this stopped Store. It will read any committed
    // resource deadlines when the daemon starts.
    let (reply, _, _) = save(root.path(), &store, request, &policy, projects).await?;
    request.validate_response(&reply).map_err(|_| {
        Error::new(
            ErrorCode::Unknown,
            "settings save response could not be validated; reread the settings",
        )
    })?;
    Ok(reply)
}

fn open_offline(path: &Path) -> Result<(DataDir, DaemonLock, SecretPolicy)> {
    if !eliot_client::client_is_owner(path)? {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "settings repair requires the local Owner",
        ));
    }
    let root = DataDir::open_existing(path)?;
    let lock = root.acquire_offline_daemon_lock()?;
    let policy = SecretPolicy::new([eliot_client::data_dir::read_existing_owner_token(
        root.path(),
    )?]);
    Ok((root, lock, policy))
}

type PreparedProjects = (settings::ResolvedProjects, Vec<ProjectRegistrationConfig>);

/// Bind any Git resolution to the validated source and candidate revisions.
pub(crate) async fn resolve_projects_for_save(
    data_root: &Path,
    request: &SettingsSaveRequest,
    policy: &SecretPolicy,
) -> Result<Option<PreparedProjects>> {
    if !request.sections.contains_key(&SettingsSection::Projects) {
        return Ok(None);
    }
    let (source, candidate) = settings::prepare_candidate(
        data_root,
        request.expected_revision.as_deref(),
        &request.sections,
        policy,
    )?;
    let (inputs, missing) = project_registration_inputs(
        settings::project_configs_for_settings(&candidate)?,
        request.sections.len() == 1,
    )
    .await?;
    if !missing.is_empty() {
        let previous =
            settings::project_configs_for_settings(source.as_deref().unwrap_or_default())?;
        if missing.iter().any(|project| !previous.contains(project)) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "a new or changed project requires a resolvable checkout",
            ));
        }
    }
    let resolved = settings::ResolvedProjects {
        source_revision: source.as_deref().map(profiles_edit::revision_of),
        candidate_revision: profiles_edit::revision_of(&candidate),
        inputs,
    };
    Ok(Some((resolved, missing)))
}

/// Both callers hold the publication gate or the offline daemon lock. Never
/// carry a Store snapshot across Git resolution or across a settings writer.
pub(super) async fn save(
    data_root: &Path,
    store: &StoreLock,
    request: &SettingsSaveRequest,
    policy: &SecretPolicy,
    mut projects: Option<PreparedProjects>,
) -> Result<(SettingsSaveResponse, Vec<eliot_core::Event>, bool)> {
    if let Some((resolved, missing)) = &mut projects
        && !missing.is_empty()
    {
        if settings::current_revision(data_root)? != resolved.source_revision {
            return Err(Error::new(
                ErrorCode::Conflict,
                "project settings changed during resolution",
            ));
        }
        let reader = store.readers().snapshot()?;
        for project in missing {
            resolved
                .inputs
                .push(retained_registration(project, &reader)?);
        }
    }
    let resolved = projects.as_ref().map(|(resolved, _)| resolved);
    settings::save(data_root, store, request, policy, resolved).await
}

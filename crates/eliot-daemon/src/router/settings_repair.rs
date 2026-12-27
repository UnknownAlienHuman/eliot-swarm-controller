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
use crate::project_registration::{
    missing_checkout, project_registration_inputs, retained_registration,
};
use crate::rpc_latency::StoreLock;
use eliot_core::api::discovery::ProjectMoveRequest;
use eliot_core::workspace_path_key;
use eliot_store::{ProjectMoveEvidence, ProjectRegistrationInput};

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

pub(super) struct PreparedProjects {
    resolved: settings::ResolvedProjects,
    missing: Vec<ProjectRegistrationConfig>,
    relocation: Option<VerifiedMove>,
}

struct VerifiedMove {
    evidence: ProjectMoveEvidence,
    stamp: crate::workspace_git::ProjectMoveStamp,
    startup_through: Option<i64>,
    #[cfg(windows)]
    router: super::Router,
}

/// Build the edit from the Owner's current file. Clients supply no grants,
/// policy, expected Git identities or replacement Project definition.
pub(super) async fn prepare_move(
    router: &super::Router,
    request: &ProjectMoveRequest,
    policy: &SecretPolicy,
) -> Result<(SettingsSaveRequest, PreparedProjects)> {
    let data_root = &router.inner.data_root;
    let store = &router.inner.store;
    let snapshot = settings::read_snapshot(data_root, Some(&[SettingsSection::Projects]), policy)?;
    let mut file = store.read(|reader| snapshot.into_response(reader))?;
    let path = file
        .sections
        .get_mut(&SettingsSection::Projects)
        .and_then(|projects| projects.get_mut(&request.project))
        .and_then(|project| project.get_mut("path"))
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project checkout is not configured"))?;
    let previous = std::mem::replace(path, request.checkout.clone().into());
    let save = SettingsSaveRequest {
        expected_revision: file.revision,
        sections: file.sections,
        dry_run: request.dry_run,
        client: eliot_core::api::SettingsClientSource::Cli,
    };
    save.validate()?;
    let mut projects = resolve_projects_for_save(data_root, &save, policy)
        .await?
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "missing project settings"))?;
    let input = projects
        .resolved
        .inputs
        .iter()
        .find(|row| row.id == request.project)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "new project checkout must resolve"))?;
    #[cfg(windows)]
    let startup_through = store.startup_recovery_through().await?;
    #[cfg(not(windows))]
    let startup_through = None;
    let evidence = store.readers().snapshot()?.project_move_evidence(
        input,
        request.expected_revision,
        startup_through,
    )?;
    let old = &evidence.registration;
    if previous
        .as_str()
        .is_none_or(|path| workspace_path_key(path) != workspace_path_key(&old.checkout))
        || !missing_checkout(&old.checkout)
        || !missing_checkout(&old.repo_common_dir)
        || input.profiles != old.profiles
        || input.actions != old.actions
        || input.git != old.git
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "move requires a missing original repository and unchanged registered authority",
        ));
    }
    let stamp = crate::git_actions::verify_moved_checkout(
        input,
        &evidence.archives,
        evidence.published_main.as_deref(),
    )
    .await?;
    projects.relocation = Some(VerifiedMove {
        evidence,
        stamp,
        startup_through,
        #[cfg(windows)]
        router: router.clone(),
    });
    Ok((save, projects))
}

impl VerifiedMove {
    fn recheck(&self, store: &eliot_store::Store, input: &ProjectRegistrationInput) -> Result<()> {
        let old = &self.evidence.registration;
        if !missing_checkout(&old.checkout)
            || !missing_checkout(&old.repo_common_dir)
            || crate::workspace_git::ProjectMoveStamp::read(
                &input.checkout,
                &input.repo_common_dir,
                &self.evidence.archives,
            )? != self.stamp
            || store.project_move_evidence(input, old.revision, self.startup_through)?
                != self.evidence
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "project move evidence changed; retry verification",
            ));
        }
        #[cfg(windows)]
        for scope in &self.evidence.cancelled_starts {
            self.router.require_cancelled_writer_absent(store, scope)?;
        }
        Ok(())
    }
}

/// Bind any Git resolution to the validated source and candidate revisions.
pub(super) async fn resolve_projects_for_save(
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
    Ok(Some(PreparedProjects {
        resolved,
        missing,
        relocation: None,
    }))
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
    let _admissions = if projects.as_ref().is_some_and(|p| p.relocation.is_some()) {
        Some(store.fence_project_move()?)
    } else {
        None
    };
    if let Some(PreparedProjects {
        resolved,
        missing,
        relocation,
    }) = &mut projects
    {
        if settings::current_revision(data_root)? != resolved.source_revision {
            return Err(Error::new(
                ErrorCode::Conflict,
                "project settings changed during resolution",
            ));
        }
        let reader = store.readers().snapshot()?;
        for input in &resolved.inputs {
            if let Some(moved) = relocation
                .as_ref()
                .filter(|m| m.evidence.registration.id == input.id)
            {
                moved.recheck(&reader, input)?;
            } else if let Some(old) = reader.get_project_registration("owner", &input.id)?
                && (workspace_path_key(&old.repo_common_dir)
                    != workspace_path_key(&input.repo_common_dir)
                    || (workspace_path_key(&old.checkout) != workspace_path_key(&input.checkout)
                        && missing_checkout(&old.checkout)))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "use swarm project move to relocate a missing registered checkout",
                ));
            }
        }
        for project in missing {
            resolved
                .inputs
                .push(retained_registration(project, &reader)?);
        }
    }
    let resolved = projects.as_ref().map(|projects| &projects.resolved);
    settings::save(data_root, store, request, policy, resolved).await
}

//! Owner-registered project authority and workspace validation.
//!
//! Project definitions are read only from the canonical owner-registered checkout.
//! Full project configuration overlays remain unsupported.

use crate::{
    config::{self, ProjectRegistrationConfig},
    git_monitor::{endpoint::validate_approved_endpoint, reject_links},
    workspace_git::WorkspaceGit,
};
use eliot_core::ErrorCode;
use eliot_core::{
    Error, Result,
    api::{ProjectGitView, ProjectRegistrationView},
};
use std::{fs, io::ErrorKind, path::Path};

#[derive(Clone, Debug, PartialEq, Eq)]
struct RegistrationSnapshot {
    pub id: String,
    pub checkout: String,
    pub repo_common_dir: String,
    pub profiles: Vec<String>,
    pub actions: Vec<String>,
    pub git: Option<ProjectGitView>,
}

async fn resolve_registrations(
    configured: Vec<ProjectRegistrationConfig>,
) -> Result<Vec<RegistrationSnapshot>> {
    if configured.is_empty() {
        return Ok(Vec::new());
    }

    let git = WorkspaceGit::new()?;
    let mut registrations = Vec::with_capacity(configured.len());
    for project in configured {
        let registration = resolve_registration(&git, project).await?;
        registrations.push(registration);
    }
    Ok(registrations)
}

pub(crate) async fn check_project_overlays(data_root: &Path) -> Result<()> {
    let configured = config::load_project_registration_config(data_root)?;
    for registration in resolve_registrations(configured).await? {
        let checkout = Path::new(&registration.checkout);
        reject_links(checkout)?;
        reject_unsupported_project_overlay(checkout)?;
    }
    Ok(())
}

/// Re-read owner policy and Git identity before registration-dependent dispatch.
/// A changed or invalid registration fails closed; callers compare this snapshot
/// with the Store readback/revision before allowing an effect.
async fn verify_registration(data_root: &Path, expected: &RegistrationSnapshot) -> Result<()> {
    let configured = config::load_project_registration_config(data_root)?;
    let project = configured
        .into_iter()
        .find(|project| project.id == expected.id)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "project registration is no longer approved",
            )
        })?;
    let git = WorkspaceGit::new()?;
    let current = resolve_registration(&git, project).await?;
    if current != *expected {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration or approved authority changed",
        ));
    }
    Ok(())
}

async fn resolve_registration(
    git: &WorkspaceGit,
    project: ProjectRegistrationConfig,
) -> Result<RegistrationSnapshot> {
    let (checkout, repo_common_dir) = git.repository_identity(&project.path).await?;
    Ok(RegistrationSnapshot {
        id: project.id,
        checkout,
        repo_common_dir,
        profiles: project.profiles,
        actions: project.actions,
        git: project.git,
    })
}

fn reject_unsupported_project_overlay(checkout: &Path) -> Result<()> {
    let config_path = checkout.join(".eliot").join("config.toml");
    reject_links(&config_path)?;
    match fs::symlink_metadata(&config_path) {
        Ok(_) => Err(Error::new(
            ErrorCode::Unsupported,
            "project configuration overlays are not implemented",
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(_) => Err(Error::new(
            ErrorCode::Unavailable,
            "cannot inspect project metadata",
        )),
    }
}

fn project_registration_input(
    registration: &RegistrationSnapshot,
) -> eliot_store::ProjectRegistrationInput {
    eliot_store::ProjectRegistrationInput {
        id: registration.id.clone(),
        checkout: registration.checkout.clone(),
        repo_common_dir: registration.repo_common_dir.clone(),
        git: registration.git.clone(),
        profiles: registration.profiles.clone(),
        actions: registration.actions.clone(),
    }
}

/// Load the canonical project registrations represented by `projects.*` in
/// config.toml for a settings.save reconciliation. Keep this on the same
/// resolver path used by daemon startup and automation reloads. It runs
/// before anything is written, so a candidate that cannot be resolved (a
/// missing folder, no Git) is a definite `invalid`, never `unavailable`:
/// clients read that code as an unknown outcome.
pub(crate) async fn project_registration_inputs(
    configured: Vec<ProjectRegistrationConfig>,
) -> Result<Vec<eliot_store::ProjectRegistrationInput>> {
    let registrations = resolve_registrations(configured)
        .await
        .map_err(|mut error| {
            if error.code == ErrorCode::Unavailable {
                error.code = ErrorCode::Invalid;
                *error.message = format!("project checkout cannot be used: {}", error.message);
            }
            error
        })?;
    for registration in &registrations {
        validate_project_git_endpoints(registration.git.as_ref())?;
    }
    Ok(registrations
        .iter()
        .map(project_registration_input)
        .collect())
}

fn project_registration_snapshot(registration: &ProjectRegistrationView) -> RegistrationSnapshot {
    RegistrationSnapshot {
        id: registration.id.clone(),
        checkout: registration.checkout.clone(),
        repo_common_dir: registration.repo_common_dir.clone(),
        git: registration.git.clone(),
        profiles: registration.profiles.clone(),
        actions: registration.actions.clone(),
    }
}

pub(crate) async fn verify_project_registration(
    data_root: &Path,
    registration: &ProjectRegistrationView,
) -> Result<()> {
    registration.validate()?;
    validate_project_git_endpoints(registration.git.as_ref())?;
    verify_registration(data_root, &project_registration_snapshot(registration)).await
}

fn validate_project_git_endpoints(git: Option<&ProjectGitView>) -> Result<()> {
    if let Some(git) = git {
        for endpoint in git.fetch_remotes.values() {
            validate_approved_endpoint(endpoint)?;
        }
    }
    Ok(())
}

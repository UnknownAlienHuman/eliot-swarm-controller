//! Owner-registered project authority and workspace validation.
//!
//! Project definitions are read only from the canonical owner-registered checkout.
//! Full project configuration overlays remain unsupported.

use crate::{
    config::{self, ProjectRegistrationConfig},
    git_monitor::reject_links,
    workspace_git::WorkspaceGit,
};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, api::ProjectGitView};
use std::{fs, io::ErrorKind, path::Path};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RegistrationSnapshot {
    pub id: String,
    pub checkout: String,
    pub repo_common_dir: String,
    pub profiles: Vec<String>,
    pub actions: Vec<String>,
    pub git: Option<ProjectGitView>,
}

pub(super) async fn resolve_registrations(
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
pub(super) async fn verify_registration(
    data_root: &Path,
    expected: &RegistrationSnapshot,
) -> Result<()> {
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

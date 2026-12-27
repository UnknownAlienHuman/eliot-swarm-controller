//! Owner-registered project authority and workspace validation.
//!
//! Project definitions are read only from the canonical owner-registered checkout.
//! Full project configuration overlays remain unsupported.

use crate::{
    config::{self, ProjectRegistrationConfig},
    git_monitor::{endpoint::validate_approved_endpoint, reject_links},
    workspace_git::WorkspaceGit,
};
use eliot_core::{
    Error, ErrorCode, Result,
    api::{ProjectGitView, ProjectRegistrationView},
};
use eliot_store::ProjectRegistrationInput;
use std::{fs, io::ErrorKind, path::Path};

/// The caller decides which failures can retain an existing registration.
pub(crate) async fn resolve_registrations(
    configured: Vec<ProjectRegistrationConfig>,
    mut unavailable: impl FnMut(ProjectRegistrationConfig, Error) -> Result<()>,
) -> Result<Vec<ProjectRegistrationInput>> {
    if configured.is_empty() {
        return Ok(Vec::new());
    }
    let git = WorkspaceGit::new()?;
    let mut inputs = Vec::with_capacity(configured.len());
    for project in configured {
        match resolve_registration(&git, &project).await {
            Ok(input) => inputs.push(input),
            Err(error) => unavailable(project, error)?,
        }
    }
    Ok(inputs)
}

async fn resolve_registration(
    git: &WorkspaceGit,
    project: &ProjectRegistrationConfig,
) -> Result<ProjectRegistrationInput> {
    let (checkout, repo_common_dir) = git.repository_identity(&project.path).await?;
    check_project_checkout(Path::new(&checkout))?;
    validate_project_git_endpoints(project.git.as_ref())?;
    Ok(ProjectRegistrationInput {
        id: project.id.clone(),
        checkout,
        repo_common_dir,
        profiles: project.profiles.clone(),
        actions: project.actions.clone(),
        git: project.git.clone(),
    })
}

pub(crate) fn check_project_checkout(checkout: &Path) -> Result<()> {
    reject_links(checkout)?;
    fs::read_dir(checkout).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "project checkout is missing or unreadable",
        )
    })?;
    reject_unsupported_project_overlay(checkout)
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

/// A settings candidate is checked before the write. Report definite rejection
/// as invalid because clients interpret unavailable as an unknown outcome.
pub(crate) async fn project_registration_inputs(
    configured: Vec<ProjectRegistrationConfig>,
    projects_only: bool,
) -> Result<(
    Vec<ProjectRegistrationInput>,
    Vec<ProjectRegistrationConfig>,
)> {
    let mut missing = Vec::new();
    let inputs = resolve_registrations(configured, |project, error| {
        if !projects_only
            || error.code != ErrorCode::Unavailable
            || !missing_checkout(&project.path)
        {
            return Err(error);
        }
        validate_project_git_endpoints(project.git.as_ref())?;
        missing.push(project);
        Ok(())
    })
    .await
    .map_err(|mut error| {
        if error.code == ErrorCode::Unavailable {
            error.code = ErrorCode::Invalid;
            *error.message = format!("project checkout cannot be used: {}", error.message);
        }
        error
    })?;
    Ok((inputs, missing))
}

pub(crate) fn missing_checkout(path: &str) -> bool {
    reject_links(Path::new(path)).is_ok()
        && fs::symlink_metadata(path).is_err_and(|error| error.kind() == ErrorKind::NotFound)
}

/// Under the settings publication gate, reuse only the exact approved row.
/// A missing checkout cannot supply a new Git common directory.
pub(crate) fn retained_registration(
    project: &ProjectRegistrationConfig,
    store: &eliot_store::Store,
) -> Result<ProjectRegistrationInput> {
    if let Some(row) = store.get_project_registration("owner", &project.id)?
        && eliot_core::workspace_path_key(&row.checkout)
            == eliot_core::workspace_path_key(&project.path)
        && row.profiles == project.profiles
        && row.actions == project.actions
        && row.git == project.git
        && missing_checkout(&project.path)
        && (row.checkout == project.path || missing_checkout(&row.checkout))
    {
        row.validate()?;
        return Ok(project_registration_snapshot(&row));
    }
    Err(Error::new(
        ErrorCode::Invalid,
        "missing checkout requires an unchanged, approved project registration",
    ))
}

pub(crate) fn project_registration_snapshot(
    registration: &ProjectRegistrationView,
) -> ProjectRegistrationInput {
    ProjectRegistrationInput {
        id: registration.id.clone(),
        checkout: registration.checkout.clone(),
        repo_common_dir: registration.repo_common_dir.clone(),
        git: registration.git.clone(),
        profiles: registration.profiles.clone(),
        actions: registration.actions.clone(),
    }
}

/// Re-read owner policy and Git identity before registration-dependent dispatch.
/// A retained Store row alone never authorizes an effect.
pub(crate) async fn verify_project_registration(
    data_root: &Path,
    registration: &ProjectRegistrationView,
) -> Result<()> {
    let current = current_registration(data_root, registration).await?;
    if current != project_registration_snapshot(registration) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration or approved authority changed",
        ));
    }
    Ok(())
}

pub(crate) async fn verify_publication_registration(
    data_root: &Path,
    registration: &ProjectRegistrationView,
) -> Result<()> {
    let current = current_registration(data_root, registration).await?;
    if !current.matches_publication(registration) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project publication authority changed",
        ));
    }
    Ok(())
}

async fn current_registration(
    data_root: &Path,
    registration: &ProjectRegistrationView,
) -> Result<ProjectRegistrationInput> {
    registration.validate()?;
    let project = config::load_project_registration_config(data_root)?
        .into_iter()
        .find(|project| project.id == registration.id)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "project registration is no longer approved",
            )
        })?;
    resolve_registration(&WorkspaceGit::new()?, &project).await
}

fn validate_project_git_endpoints(git: Option<&ProjectGitView>) -> Result<()> {
    if let Some(git) = git {
        for endpoint in git.fetch_remotes.values() {
            validate_approved_endpoint(endpoint)?;
        }
    }
    Ok(())
}

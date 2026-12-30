//! Owner-registered project authority and workspace validation.
//!
//! Project definitions are read only from the canonical owner-registered checkout.
//! Full project configuration overlays remain unsupported.

use crate::{
    config::ProjectRegistrationConfig, git_monitor::reject_links, workspace_git::WorkspaceGit,
};
use eliot_core::{Error, ErrorCode, Result, api::ProjectRegistrationView};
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
    Ok(registration_input(project, checkout, repo_common_dir))
}

pub(crate) fn registration_input(
    project: &ProjectRegistrationConfig,
    checkout: String,
    repo_common_dir: String,
) -> ProjectRegistrationInput {
    ProjectRegistrationInput {
        id: project.id.clone(),
        name: project.name(&repo_common_dir),
        shared_workspace: project.workspace == crate::config::ProjectWorkspaceMode::Shared,
        command_guards: serde_json::json!(project.command_guards),
        checkout,
        repo_common_dir,
        profiles: project.profiles.clone(),
        actions: project.actions.clone(),
        git: project.git.clone(),
        policy: project.policy.clone(),
    }
}

pub(crate) fn check_project_checkout(checkout: &Path) -> Result<()> {
    reject_links(checkout)?;
    fs::read_dir(checkout).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "project checkout is missing or unreadable",
        )
    })?;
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
) -> Result<(
    Vec<ProjectRegistrationInput>,
    Vec<ProjectRegistrationConfig>,
)> {
    let mut missing = Vec::new();
    let inputs = resolve_registrations(configured, |project, error| {
        if error.code != ErrorCode::Unavailable || !missing_checkout(&project.path) {
            return Err(error);
        }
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

/// A configured folder may be offline. Keep its last known Git identity, not
/// a second copy of the old policy. Never make up a common directory.
pub(crate) fn retain_unavailable(
    store: &eliot_store::Store,
    inputs: &mut Vec<ProjectRegistrationInput>,
    missing: &[ProjectRegistrationConfig],
) -> Result<()> {
    for project in missing {
        if let Some(row) = store.get_project_registration("owner", &project.id)?
            && eliot_core::workspace_paths_equal(&row.checkout, &project.path)
        {
            inputs.push(registration_input(
                project,
                row.checkout,
                row.repo_common_dir,
            ));
        }
    }
    Ok(())
}

/// Check the current Store row and Git identity before registration-dependent dispatch.
pub(crate) async fn verify_project_registration(
    registration: &ProjectRegistrationView,
) -> Result<()> {
    if missing_checkout(&registration.checkout) {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Project folder is missing; move or remove the project.",
        ));
    }
    let git = WorkspaceGit::new()?;
    let (checkout, common) = git.repository_identity(&registration.checkout).await?;
    if checkout != registration.checkout || common != registration.repo_common_dir {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project checkout or Git common directory changed",
        ));
    }
    Ok(())
}

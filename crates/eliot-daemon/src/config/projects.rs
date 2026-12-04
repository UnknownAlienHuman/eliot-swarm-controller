//! Project registrations, approved actions and chat workspace configuration.

use super::{
    FileConfig, MAX_PROFILE_NAME_LEN, MAX_PROFILES, config_error_at, read_config,
    validate_profile_name,
};
use crate::command_guard::ProjectCommandGuard;
use eliot_client::data_dir::{
    chats_root_error, path_comparison_key, resolve_chat_directory, resolve_existing_prefix,
};
use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_core::api::{
    ProjectPolicyConfig, normalize_project_command_argv, normalize_project_policy,
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
};

const MAX_GIT_ENDPOINT_LEN: usize = 4096;
/// Managed-worktree policy for top-level launches in a registered project.
/// `worktree` (the default) prepares one standard worktree per top-level
/// launch without any flag; `shared` keeps sharing the registered checkout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ProjectWorkspaceMode {
    #[default]
    Worktree,
    Shared,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectRegistrationConfig {
    pub id: String,
    pub path: String,
    pub profiles: Vec<String>,
    pub actions: Vec<String>,
    pub git: Option<core::api::ProjectGitView>,
    pub cloud_copilot: Option<ProjectCloudCopilot>,
    pub interpreters: BTreeMap<String, toml::Value>,
    pub run_env: Vec<String>,
    pub format: Vec<String>,
    pub policy: Option<ProjectPolicyConfig>,
    pub command_guards: Vec<ProjectCommandGuard>,
    pub workspace: ProjectWorkspaceMode,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectCloudCopilot {
    pub repository_id: u64,
    pub credential: CopilotSecretRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum CopilotSecretRef {
    Env { locator: String },
}

impl CopilotSecretRef {
    pub(crate) fn locator(&self) -> &str {
        match self {
            Self::Env { locator } => locator,
        }
    }
}

/// The account home: USERPROFILE on Windows; HOME, else the passwd entry,
/// on Unix (cron and system units may start without HOME).
fn user_home() -> Option<std::path::PathBuf> {
    std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from)
        .or_else(fallback_home)
}

#[cfg(unix)]
fn fallback_home() -> Option<std::path::PathBuf> {
    eliot_client::platform::unix::account_home().ok()
}

#[cfg(not(unix))]
fn fallback_home() -> Option<std::path::PathBuf> {
    None
}

fn owner_chats_root() -> core::Result<std::path::PathBuf> {
    let home = user_home().ok_or_else(|| {
        core::Error::new(
            ErrorCode::ProfileError,
            "user home is unavailable for chats_root",
        )
    })?;
    Ok(home.join("Eliot").join("chats"))
}

/// Deterministic per-data-dir fallback beside (never under) the owner's
/// chats tree, for data dirs whose sibling would overlap a protected root.
fn home_namespaced_chats_root(data_root: &Path) -> core::Result<std::path::PathBuf> {
    let home = user_home().ok_or_else(|| {
        core::Error::new(
            ErrorCode::ProfileError,
            "data dir needs an explicit disjoint daemon.chats_root",
        )
    })?;
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in core::display_path(&data_root.to_string_lossy()).bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let raw = data_root
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("data");
    let mut sanitized: String = raw
        .chars()
        .map(|cell| {
            if cell.is_ascii_alphanumeric() {
                cell
            } else {
                '_'
            }
        })
        .take(32)
        .collect();
    if sanitized.is_empty() {
        sanitized.push_str("data");
    }
    Ok(home
        .join("Eliot")
        .join(format!("chats-{sanitized}-{hash:016x}")))
}

fn sibling_chats_root(data_root: &Path) -> Option<std::path::PathBuf> {
    let name = data_root.file_name()?.to_str()?;
    if name.is_empty() {
        return None;
    }
    let parent = data_root
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())?;
    let sibling = parent.join(format!("{name}-chats"));
    // The chat root is created later; a parent this account cannot write
    // (Docker ELIOT_HOME=/data puts the sibling at /data-chats) would fail
    // there with no fallback, so choose the namespaced root instead.
    (sibling.exists() || parent_accepts_new_directory(parent)).then_some(sibling)
}

#[cfg(unix)]
fn parent_accepts_new_directory(parent: &Path) -> bool {
    crate::platform::unix::can_create_in(parent)
}

#[cfg(not(unix))]
fn parent_accepts_new_directory(parent: &Path) -> bool {
    parent.is_dir()
}

/// Resolve an explicit chat root, or choose the Owner's usual root for the
/// default daemon and a disjoint sibling or namespaced fallback otherwise.
pub(crate) fn validate_chats_location(
    data_root: &Path,
    chats_root: Option<&str>,
) -> core::Result<PathBuf> {
    let data_root = resolve_existing_prefix(data_root).map_err(|error| {
        core::Error::new(
            ErrorCode::ProfileError,
            format!("cannot resolve the daemon data root: {error}"),
        )
    })?;
    let owner_default = eliot_client::data_dir::default_data_dir()
        .ok()
        .and_then(|default| resolve_existing_prefix(&default).ok())
        .is_some_and(|default| path_comparison_key(&data_root) == path_comparison_key(&default));
    let explicit = chats_root.map(Path::new);
    let mut protected = protected_paths(&data_root);
    if !owner_default {
        let owner = owner_chats_root()?;
        // Only the explicit choice of the Owner's chat root waives this
        // protection. Configured harness and data roots stay protected.
        if explicit.is_none_or(|root| !same_resolved_path(root, &owner)) {
            protected.push(owner);
        }
    }
    if let Some(root) = explicit {
        return validate_chats_root(root, &protected);
    }
    if owner_default {
        return validate_chats_root(&owner_chats_root()?, &protected);
    }
    if let Some(sibling) = sibling_chats_root(&data_root)
        && let Ok(root) = validate_chats_root(&sibling, &protected)
    {
        return Ok(root);
    }
    validate_chats_root(&home_namespaced_chats_root(&data_root)?, &protected)
}

fn same_resolved_path(left: &Path, right: &Path) -> bool {
    match (
        resolve_existing_prefix(left),
        resolve_existing_prefix(right),
    ) {
        (Ok(left), Ok(right)) => path_comparison_key(&left) == path_comparison_key(&right),
        _ => false,
    }
}

/// Directories every chat root must stay disjoint from, in addition to
/// the Owner's chats where applicable.
fn protected_paths(data_root: &Path) -> Vec<PathBuf> {
    let mut protected = vec![data_root.to_owned()];
    let platform = ["APPDATA", "LOCALAPPDATA"];
    let native_env =
        super::profile_environments().flat_map(|profile| profile.protected_env.iter().copied());
    for name in native_env.chain(platform) {
        if let Some(path) = std::env::var_os(name).filter(|path| !path.is_empty()) {
            protected.push(PathBuf::from(path));
        }
    }
    for name in ["USERPROFILE", "HOME"] {
        if let Some(home) = std::env::var_os(name).filter(|path| !path.is_empty()) {
            let home = PathBuf::from(home);
            let native_paths = super::profile_environments()
                .flat_map(|profile| profile.protected_home_paths.iter().copied());
            for relative in native_paths.chain([".config", ".local/share"]) {
                protected.push(home.join(relative));
            }
            #[cfg(windows)]
            protected.push(home.join("AppData"));
        }
    }
    protected
}

fn validate_chats_root(root: &Path, protected: &[PathBuf]) -> core::Result<PathBuf> {
    let root = resolve_chat_directory(root)?;
    let normalized_root = path_comparison_key(&root);
    for path in protected {
        let protected = resolve_existing_prefix(path).map_err(|error| {
            chats_root_error(&format!("could not verify a protected root: {error}"))
        })?;
        let protected = path_comparison_key(&protected);
        if normalized_root.starts_with(&protected) || protected.starts_with(&normalized_root) {
            return Err(chats_root_error(
                "overlaps a protected data or configuration root",
            ));
        }
    }
    Ok(root)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProjectEntry {
    path: String,
    #[serde(default)]
    profiles: Vec<String>,
    #[serde(default)]
    actions: Vec<String>,
    #[serde(default)]
    git: Option<core::api::ProjectGitView>,
    #[serde(default)]
    cloud_copilot: Option<ProjectCloudCopilot>,
    #[serde(default)]
    interpreters: BTreeMap<String, toml::Value>,
    #[serde(default)]
    run_env: Vec<String>,
    /// Explicit argv run after a debounced file edit to format the Agent worktree.
    #[serde(default)]
    format: Vec<String>,
    /// Legacy #879 input. Settings read/save migrate this into `policy.check.argv`.
    #[serde(default)]
    check: Vec<String>,
    /// Legacy #879 input. Settings read/save migrate this into `policy.check`.
    #[serde(default)]
    check_at_turn_end: bool,
    /// Legacy #879 input. Settings read/save migrate this into `policy.budget`.
    #[serde(default)]
    max_rounds: Option<i64>,
    #[serde(default)]
    policy: Option<ProjectPolicyConfig>,
    #[serde(default)]
    command_guards: Vec<ProjectCommandGuard>,
    /// `workspace = "worktree" | "shared"`, default `worktree`.
    #[serde(default)]
    workspace: ProjectWorkspaceMode,
}

/// Read only owner-configured project registrations. Paths and Git identity are
/// canonicalized by `automation::projects` outside Store transactions.
pub(crate) fn load_project_registration_config(
    data_root: &Path,
) -> core::Result<Vec<ProjectRegistrationConfig>> {
    let Some((config, source)) = read_config(data_root)? else {
        return Ok(Vec::new());
    };
    project_registrations_in(&config, &source)
}

/// Owner display name for a project launch: the first `[desktop]
/// display_names` entry matching `candidate_keys` in order
/// (`project:repo:<common-dir>`, `project:<registration-id>`,
/// `project:folder:<workspace>`). Absent config or no match reads `None`.
pub(crate) fn load_project_display_name(
    data_root: &Path,
    candidate_keys: &[String],
) -> Option<String> {
    let (config, _) = read_config(data_root).ok()??;
    config.desktop_project_name(candidate_keys)
}

/// Project registration validation over already parsed source text (also
/// run on an edited profile draft: a project may not keep naming a profile
/// the draft removed).
pub(super) fn project_registrations_in(
    config: &FileConfig,
    source: &str,
) -> core::Result<Vec<ProjectRegistrationConfig>> {
    if config.projects.is_empty() {
        return Ok(Vec::new());
    }
    if config.profiles.len() > MAX_PROFILES {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "config.toml: profiles: profile count exceeds 256 entries",
        ));
    }

    let global_profiles: HashSet<&str> = config.profiles.keys().map(String::as_str).collect();
    let mut projects = Vec::with_capacity(config.projects.len());
    for (id, spanned) in &config.projects {
        let entry = spanned.get_ref();
        let offset = spanned.span().start;
        if entry.actions.iter().any(|action| action == "run")
            || !entry.interpreters.is_empty()
            || !entry.run_env.is_empty()
        {
            return Err(core::Error::new(
                ErrorCode::Unsupported,
                format!(
                    "project `{id}` has legacy Run authority; move supported work to an accepted Task or message trigger"
                ),
            ));
        }
        if validate_profile_name(id).is_err() {
            return Err(config_error_at(
                source,
                offset,
                &format!("projects.{id}"),
                "invalid project id",
                ErrorCode::ProfileError,
            ));
        }

        let path = entry.path.trim();
        super::validate_absolute_setting_path(path).map_err(|reason| {
            config_error_at(
                source,
                offset,
                &format!("projects.{id}.path"),
                reason,
                ErrorCode::ProfileError,
            )
        })?;

        let profiles = normalize_project_allowlist(
            &entry.profiles,
            source,
            offset,
            id,
            "profiles",
            |profile| global_profiles.contains(profile) && validate_profile_name(profile).is_ok(),
        )?;
        let actions =
            normalize_project_allowlist(&entry.actions, source, offset, id, "actions", |action| {
                action == eliot_core::api::PROJECT_ASSIGNMENT_CLAIM_ACTION
                    || matches!(
                        action,
                        "launch"
                            | "resume"
                            | "stop"
                            | "send"
                            | "git.fetch"
                            | "git.integrate"
                            | "git.publish"
                            | "steer"
                            | "inject"
                            | "interrupt"
                            | "approve"
                            | "deny"
                            | "answer"
                            | "run"
                            | "notify"
                            | "emit"
                            | "mail.send"
                            | "var.set"
                    )
            })?;
        let format = normalize_project_command_argv(&entry.format, source, offset, id, "format")?;
        let policy = normalize_project_policy(
            id,
            entry.policy.clone(),
            &entry.check,
            entry.check_at_turn_end,
            entry.max_rounds,
            source,
            offset,
        )?;
        let git = entry.git.clone();
        if let Some(git) = &git {
            validate_project_git_config(git, source, offset, id)?;
        }
        if let Some(cloud) = &entry.cloud_copilot {
            let locator = cloud.credential.locator();
            if cloud.repository_id == 0
                || !locator.strip_prefix("ELIOT_SECRET_").is_some_and(|suffix| {
                    !suffix.is_empty()
                        && suffix.len() <= 80
                        && suffix.bytes().all(|byte| {
                            byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'
                        })
                })
            {
                return Err(config_error_at(
                    source,
                    offset,
                    &format!("projects.{id}.cloud_copilot"),
                    "requires a repository ID and a dedicated ELIOT_SECRET_ environment SecretRef",
                    ErrorCode::ProfileError,
                ));
            }
        }
        let interpreters = entry.interpreters.clone();
        let run_env = entry.run_env.clone();
        validate_project_command_guards(id, &entry.command_guards, source, offset)?;

        projects.push(ProjectRegistrationConfig {
            id: id.clone(),
            path: path.to_owned(),
            profiles,
            actions,
            git,
            cloud_copilot: entry.cloud_copilot.clone(),
            interpreters,
            run_env,
            format,
            policy,
            command_guards: entry.command_guards.clone(),
            workspace: entry.workspace,
        });
    }
    projects.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(projects)
}

fn validate_project_command_guards(
    project_id: &str,
    entries: &[ProjectCommandGuard],
    source: &str,
    offset: usize,
) -> core::Result<()> {
    let field = format!("projects.{project_id}.command_guards");
    if entries.len() > crate::command_guard::MAX_PROJECT_GUARDS {
        return Err(config_error_at(
            source,
            offset,
            &field,
            "exceeds 64 entries",
            ErrorCode::ProfileError,
        ));
    }
    for entry in entries {
        if entry.pattern.is_empty()
            || entry.pattern.len() > crate::command_guard::MAX_PATTERN_BYTES
            || entry.pattern.chars().any(char::is_control)
            || globset::Glob::new(&entry.pattern).is_err()
        {
            return Err(config_error_at(
                source,
                offset,
                &field,
                "patterns must be valid nonempty globs of at most 1024 bytes",
                ErrorCode::ProfileError,
            ));
        }
        if entry.refusal.trim().is_empty()
            || entry.refusal.len() > crate::command_guard::MAX_REFUSAL_BYTES
            || entry.refusal.chars().any(char::is_control)
        {
            return Err(config_error_at(
                source,
                offset,
                &field,
                "refusal text must be a nonempty single line of at most 512 bytes",
                ErrorCode::ProfileError,
            ));
        }
    }
    Ok(())
}

fn normalize_project_allowlist(
    values: &[String],
    source: &str,
    offset: usize,
    project_id: &str,
    field: &str,
    allowed: impl Fn(&str) -> bool,
) -> core::Result<Vec<String>> {
    let mut normalized = Vec::with_capacity(values.len());
    let mut seen = HashSet::with_capacity(values.len());
    for raw in values {
        let value = raw.trim();
        if value.is_empty() || value.len() > MAX_PROFILE_NAME_LEN || !allowed(value) {
            return Err(config_error_at(
                source,
                offset,
                &format!("projects.{project_id}.{field}"),
                if field == "actions" {
                    "only implemented command and project assignment actions may be approved"
                } else {
                    "must name an existing global profile"
                },
                ErrorCode::ProfileError,
            ));
        }
        if !seen.insert(value.to_owned()) {
            return Err(config_error_at(
                source,
                offset,
                &format!("projects.{project_id}.{field}"),
                "contains a duplicate entry",
                ErrorCode::ProfileError,
            ));
        }
        normalized.push(value.to_owned());
    }
    normalized.sort();
    Ok(normalized)
}

fn validate_project_git_config(
    git: &core::api::ProjectGitView,
    source: &str,
    offset: usize,
    project_id: &str,
) -> core::Result<()> {
    git.validate().map_err(|_| {
        config_error_at(
            source,
            offset,
            &format!("projects.{project_id}.git"),
            "contains an invalid Git fetch approval",
            ErrorCode::ProfileError,
        )
    })?;
    for (remote, endpoint) in &git.fetch_remotes {
        if !is_direct_project_fetch_endpoint(endpoint) {
            return Err(config_error_at(
                source,
                offset,
                &format!("projects.{project_id}.git.fetch_remotes.{remote}"),
                "must be an absolute local path or direct HTTP, HTTPS, Git, or file URL without credentials or helper schemes; SSH is unsupported",
                ErrorCode::ProfileError,
            ));
        }
    }
    if let Some(publication) = &git.publication {
        for (remote, endpoint) in &publication.remotes {
            if !is_direct_project_fetch_endpoint(endpoint) {
                return Err(config_error_at(
                    source,
                    offset,
                    &format!("projects.{project_id}.git.publication.remotes.{remote}"),
                    "must be an absolute local path or direct HTTP, HTTPS, Git, or file URL without credentials or helper schemes; SSH is unsupported",
                    ErrorCode::ProfileError,
                ));
            }
        }
    }
    Ok(())
}

fn is_direct_project_fetch_endpoint(endpoint: &str) -> bool {
    if endpoint.trim() != endpoint
        || endpoint.starts_with('-')
        || endpoint.len() > MAX_GIT_ENDPOINT_LEN
        || endpoint.chars().any(char::is_control)
        || has_git_remote_helper_delimiter(endpoint)
    {
        return false;
    }
    if Path::new(endpoint).is_absolute() {
        return true;
    }
    let Ok(url) = reqwest::Url::parse(endpoint) else {
        return false;
    };
    matches!(url.scheme(), "file" | "git" | "http" | "https")
        && url.username().is_empty()
        && url.password().is_none()
        && !project_git_endpoint_has_userinfo(endpoint)
        && url.query().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "file" || url.host_str().is_some_and(|host| !host.is_empty()))
}

fn project_git_endpoint_has_userinfo(endpoint: &str) -> bool {
    let Some((_, rest)) = endpoint.split_once("://") else {
        return false;
    };
    rest.split(['/', '?', '#'])
        .next()
        .is_some_and(|authority| authority.contains('@'))
}

fn has_git_remote_helper_delimiter(endpoint: &str) -> bool {
    endpoint
        .find("::")
        .is_some_and(|delimiter| endpoint.find("://").is_none_or(|scheme| delimiter < scheme))
}

//! Git transport for journaled Task publication.

pub(crate) mod hardened;

use super::*;
use crate::common::MANAGED_LAUNCH_DEFAULT_GOAL;
use crate::git_integration::IntegrationLease;
use crate::git_monitor::endpoint::validate_approved_endpoint;
#[cfg(any(windows, target_os = "linux"))]
use crate::platform::script_file::cleanup::CLEANUP_PLAN_MAX_PREFLIGHT;
#[cfg(windows)]
use crate::platform::script_file::{
    CleanupTree, directory_identity, measurement::disk_directory_bytes,
};
use crate::platform::script_file::{Directory, cleanup::remove_dir_all};
#[cfg(target_os = "linux")]
use crate::platform::script_file::{
    cleanup::remove_check_cache, measurement::check_cache_directory_bytes,
};
use crate::scripts::process::{
    LocalProcessEnvironment, ProcessFailure, ProcessOutcome, local_process_command,
    run_integration_process, run_integration_process_with_input, run_owned_process,
};
use eliot_core::{
    SecretPolicy,
    api::{ProjectGitHubCliView, TaskDefinition, TaskPublicationMode, inference::sha256_hex},
};
use eliot_store::{
    IntegrationPhase, IntegrationRebuildInput, TaskIntegrationStep, TaskPublicationText,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, LazyLock},
};

const MAIN: &str = "refs/heads/main";
const READBACK_REF: &str = "refs/eliot/readback/main";
const PUBLICATION_TIMEOUT_MS: i64 = 60_000;
#[cfg(any(windows, target_os = "linux"))]
const CHECK_CARGO_TARGET_CAP: u64 = 24 * 1024 * 1024 * 1024;
const PUBLIC_GOAL_MAX_BYTES: usize = 280;

fn local_identity() -> Vec<String> {
    [
        "COMPUTERNAME",
        "HOSTNAME",
        "USERDOMAIN",
        "USERNAME",
        "USER",
        "LOGNAME",
    ]
    .iter()
    .filter_map(|name| std::env::var(name).ok())
    .chain(
        std::env::var_os("USERPROFILE")
            .and_then(|home| Path::new(&home).file_name()?.to_str().map(str::to_owned)),
    )
    .filter(|value| !value.trim().is_empty())
    .collect()
}

fn goal_sentence(goal: &str) -> &str {
    let goal = goal
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default();
    let goal = goal.trim_start_matches(['#', '-', '*', ' ']);
    goal.split_once(". ")
        .map_or(goal, |(first, _)| first)
        .trim_end_matches('.')
}

fn fits_title(text: &str) -> bool {
    text.chars().nth(72).is_none()
}

fn changed_paths_title(paths: &[String]) -> String {
    let Some((first, rest)) = paths.split_first() else {
        return "Update repository files".to_owned();
    };
    if rest.is_empty() {
        return format!("Update {first}");
    }
    let parent = first.rsplit_once('/').map(|(dir, _)| dir);
    let common = std::iter::successors(parent, |dir| dir.rsplit_once('/').map(|(dir, _)| dir))
        .find(|dir| {
            rest.iter().all(|path| {
                path.strip_prefix(*dir)
                    .is_some_and(|tail| tail.starts_with('/'))
            })
        });
    let count = paths.len();
    common.map_or_else(
        || format!("Update {count} files"),
        |dir| format!("Update {count} files in {dir}"),
    )
}

fn automatic_title(paths: &[String], policy: &SecretPolicy) -> String {
    let title = changed_paths_title(paths);
    if fits_title(&title)
        && !CLOSING_REFERENCE.is_match(&title)
        && !title.chars().any(|c| c.is_control() || is_bidi_control(c))
        && !policy.contains_native_secret(&title)
    {
        title
    } else if paths.len() == 1 {
        "Update 1 file".to_owned()
    } else {
        format!("Update {} files", paths.len())
    }
}

fn publication_text(
    definition: &TaskDefinition,
    done: Option<&str>,
    checks: &[String],
    paths: &[String],
    policy: &SecretPolicy,
) -> TaskPublicationText {
    let local_identity = local_identity();
    let files = paths.len();
    let file_summary = if files == 1 {
        "Changed 1 repository file.".to_owned()
    } else {
        format!("Changed {files} repository files.")
    };
    let goal = (definition.goal != MANAGED_LAUNCH_DEFAULT_GOAL)
        .then(|| goal_sentence(&definition.goal))
        .and_then(|goal| public_prose(goal, &local_identity, policy))
        .filter(|goal| goal.len() <= PUBLIC_GOAL_MAX_BYTES);
    let title = goal
        .as_deref()
        .map(|goal| CLOSING_REFERENCE.replace_all(goal, "Refs $1"))
        .filter(|goal| fits_title(goal))
        .map(std::borrow::Cow::into_owned)
        .unwrap_or_else(|| automatic_title(paths, policy));
    let mut description = match goal {
        Some(goal) => format!("{goal}. {file_summary}"),
        None => file_summary,
    };

    let result = policy.redact_text(done.unwrap_or_default());
    let mut separator = "\n\n";
    for line in result.lines() {
        if line.trim().is_empty() {
            separator = "\n\n";
        } else if let Some(line) = public_prose(line, &local_identity, policy) {
            description.push_str(separator);
            description.push_str(&line);
            separator = "\n";
        }
    }
    let names: Vec<String> = checks
        .iter()
        .filter_map(|check| {
            public_prose(check, &local_identity, policy).filter(|value| value.len() <= 64)
        })
        .collect();
    let scrubbed = checks.len() - names.len();
    if checks.is_empty() {
        description.push_str("\n\nNo local checks were required.");
    } else {
        if !names.is_empty() {
            description.push_str(&format!("\n\nChecks passed: {}.", names.join(", ")));
        }
        if scrubbed != 0 {
            description.push_str(&format!("\n\nOther local checks passed: {scrubbed}."));
        }
    }
    // The subject and body both go into the squash commit. Neutralize even
    // references formed by joining screened lines before adding any directives.
    if let std::borrow::Cow::Owned(neutral) = CLOSING_REFERENCE.replace_all(&description, "Refs $1")
    {
        description = neutral;
    }
    append_issue_links(&mut description, definition, &result, policy);
    TaskPublicationText { title, description }
}

// GitHub accepts all nine verbs, optional colons and cross-repository links.
static CLOSING_REFERENCE: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
        r"(?i)\b(?:close[sd]?|fix(?:es|ed)?|resolve[sd]?)\b:?\s*((?:[\w.-]+/[\w.-]+)?#[0-9]+|https?://)",
    )
    .expect("fixed GitHub closing reference")
});

// Only numeric references may leave the private parts of the definition.
fn append_issue_links(
    description: &mut String,
    definition: &TaskDefinition,
    result: &str,
    policy: &SecretPolicy,
) {
    static ISSUE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)\b(?:issue|refs|closes|fixes):?[ \t]+#([1-9][0-9]*)\b")
            .expect("fixed issue reference")
    });
    // Consume examples before looking for clause boundaries inside them.
    // Only an unquoted directive captures an issue number.
    static DIRECTIVE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(concat!(
            r"(?im)(?s:```.*?(?:```|\z)|~~~.*?(?:~~~|\z))|",
            r#"`[^`\n]*`|"[^"\n]*"|\B'[^'\n]*'|“[^”\n]*”|‘[^’\n]*’|«[^»\n]*»|"#,
            r"(?:^|[.:;,!])[ \t]*(?:closes|fixes)[ \t]+#([1-9][0-9]*)\b",
        ))
        .expect("fixed issue directive")
    });
    fn numbers<'a>(pattern: &'a regex::Regex, text: &'a str) -> impl Iterator<Item = u64> + 'a {
        pattern.captures_iter(text).filter_map(|m| {
            let number = m.get(1)?;
            // A redacted suffix must not turn a longer number into a different issue.
            if text[number.end()..].starts_with("[REDACTED]") {
                return None;
            }
            number.as_str().parse().ok()
        })
    }
    let mut references: BTreeSet<_> = numbers(&ISSUE, result).collect();
    let mut closes = BTreeSet::new();
    for text in std::iter::once(&definition.goal).chain(&definition.criteria) {
        let text = policy.redact_text(text);
        closes.extend(numbers(&DIRECTIVE, &text));
        references.extend(numbers(&ISSUE, &text));
    }
    for text in std::iter::once(&definition.source_request).chain(&definition.constraints) {
        references.extend(numbers(&ISSUE, &policy.redact_text(text)));
    }
    for number in numbers(&ISSUE, description) {
        references.remove(&number);
    }
    for number in references.difference(&closes) {
        description.push_str(&format!("\n\nRefs #{number}"));
    }
    for number in closes {
        description.push_str(&format!("\n\nCloses #{number}"));
    }
}

/// Explicit bidirectional controls: rejected alongside Cc controls so a
/// title cannot reorder its own rendering on the forge page.
fn is_bidi_control(c: char) -> bool {
    matches!(
        c,
        '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200E}' | '\u{200F}'
    )
}

fn public_prose(text: &str, local_identity: &[String], policy: &SecretPolicy) -> Option<String> {
    static PRIVATE_SHAPE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(concat!(
            r"(?i)[a-z0-9]\.[a-z0-9]|\b(?:host|hostname|machine|desktop|laptop|workstation|",
            r"account|username|user|tenant|customer|server)[_-][a-z0-9]|",
            r"\b(?:host|hostname|machine|account|username|user|tenant|customer|server)\s*(?::|\bnamed\b)|",
            r"\b(?:on|as|under|for|from)\s+(?:the\s+)?",
            r"(?:host|machine|account|user|tenant|customer|server)\s+",
        ))
        .expect("fixed publication privacy pattern")
    });
    // Safe Unicode prose: at least one letter, no control characters and no
    // bidirectional overrides, plus the sensitive-shape, native-secret and
    // local-identity screens below. Punctuation, symbols and emoji pass.
    if text.trim_start().starts_with("<!-- swarm-pr:")
        || !text.chars().any(|c| c.is_alphabetic())
        || text.chars().any(|c| c.is_control() || is_bidi_control(c))
        || PRIVATE_SHAPE.is_match(text)
        || policy.contains_native_secret(text)
    {
        return None;
    }
    let has_local_identity = text
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
        .any(|word| {
            local_identity
                .iter()
                .any(|identity| word.eq_ignore_ascii_case(identity))
        });
    (!has_local_identity).then(|| text.split_whitespace().collect::<Vec<_>>().join(" "))
}

fn publication_trailers(step: &TaskIntegrationStep) -> String {
    let author = &step.candidate.author;
    format!("Swarm-Task: {}\nSwarm-Gen: {}", author.task, author.r#gen)
}

fn check_cargo_root(root: &Path) -> Result<PathBuf> {
    let root = canonical_root(
        root.to_str()
            .ok_or_else(|| not_allowed("Check data directory is not UTF-8"))?,
    )?;
    Ok(root.join("task-check-target"))
}

pub(crate) fn check_cargo_target(root: &Path, key: &str) -> Result<PathBuf> {
    if !eliot_core::is_lowercase_hex(key, 64) {
        return Err(not_allowed("Cargo check target key is invalid"));
    }
    Ok(check_cargo_root(root)?.join(key))
}

/// Resume direct-entry discovery for explicit maintenance. This cursor is
/// advisory only; every mutation reopens and qualifies its root independently.
#[cfg(any(windows, target_os = "linux"))]
#[derive(Default)]
pub(crate) struct CheckCargoTargets {
    cursor: Option<(String, fs::ReadDir)>,
}

#[cfg(any(windows, target_os = "linux"))]
impl CheckCargoTargets {
    pub(crate) fn next(
        &mut self,
        root: &Path,
        deadline: std::time::Instant,
        remaining: &mut usize,
    ) -> Result<Option<(String, String)>> {
        let root = check_cargo_root(root)?;
        match fs::symlink_metadata(&root) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.cursor = None;
                return Ok(None);
            }
            Err(_) => return Err(unavailable("Cargo check cache root is unavailable")),
            Ok(_) => validate_private_root(&root)?,
        }
        #[cfg(windows)]
        let root = Directory::open_for_measurement(&root)?;
        #[cfg(target_os = "linux")]
        let root = open_linux_check_cargo_root(&root)?;
        let identity = root.identity()?;
        if self
            .cursor
            .as_ref()
            .is_none_or(|(prior, _)| *prior != identity)
        {
            let entries = root
                .entries()
                .map_err(|_| unavailable("Cargo check cache inventory is unavailable"))?;
            self.cursor = Some((identity.clone(), entries));
        }
        let (_, entries) = self.cursor.as_mut().expect("Cargo cache inventory is open");
        while *remaining > 0 && std::time::Instant::now() < deadline {
            let Some(entry) = entries.next() else {
                self.cursor = None;
                break;
            };
            *remaining -= 1;
            let Ok(entry) = entry else { continue };
            if let Ok(key) = entry.file_name().into_string()
                && eliot_core::is_lowercase_hex(&key, 64)
            {
                return Ok(Some((key, identity)));
            }
        }
        Ok(None)
    }
}

pub(crate) fn prepare_check_cargo_target(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .expect("the check Cargo target is a child of its cache root");
    ensure_private_root(parent)?;
    ensure_private_root(path)
}

#[cfg(target_os = "linux")]
fn open_linux_check_cargo_root(root: &Path) -> Result<Directory> {
    let parent = root.parent().expect("cache root has its data directory");
    Directory::open(parent)?.local_child("task-check-target")
}

/// Called under exclusive cache custody, with no unsettled CheckRun writer.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn maintain_check_cargo_target(
    path: &Path,
    expected_root: &str,
    deadline: std::time::Instant,
) -> Result<()> {
    if std::time::Instant::now() >= deadline {
        return Ok(());
    }
    let parent = path
        .parent()
        .expect("the check Cargo target is a child of its cache root");
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(unavailable("Cargo check target identity is unavailable")),
        Ok(_) => {
            validate_private_root(parent)?;
            validate_private_root(path)?;
        }
    }
    #[cfg(target_os = "linux")]
    let parent = open_linux_check_cargo_root(parent)?;
    #[cfg(windows)]
    let parent = Directory::open(parent)?;
    if parent.identity()? != expected_root {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Cargo check cache root changed",
        ));
    }
    #[cfg(target_os = "linux")]
    let key = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|key| eliot_core::is_lowercase_hex(key, 64))
        .ok_or_else(|| not_allowed("Cargo check target key is invalid"))?;
    #[cfg(windows)]
    let path = parent.direct_child_path(path).map_err(|_| {
        Error::new(
            ErrorCode::NotAllowed,
            "Cargo check target is outside its owned root",
        )
    })?;
    #[cfg(windows)]
    let identity = directory_identity(&path)?;
    #[cfg(target_os = "linux")]
    let cache = parent.local_child(key)?;
    #[cfg(target_os = "linux")]
    let identity = cache.identity()?;
    let deadline = deadline.min(std::time::Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT);
    #[cfg(windows)]
    let measured = disk_directory_bytes(&path, &identity, deadline);
    #[cfg(target_os = "linux")]
    let measured = check_cache_directory_bytes(cache, &identity, deadline);
    let bytes = measured.map_err(|reason| {
        Error::new(
            ErrorCode::Unavailable,
            format!("Cargo check target size is unavailable: {reason}"),
        )
    })?;
    if bytes <= CHECK_CARGO_TARGET_CAP {
        return Ok(());
    }
    #[cfg(windows)]
    {
        let tree = CleanupTree::open(Arc::new(parent), &path, deadline, true)?;
        if tree.identity != identity || tree.contains_daemon_lock {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Cargo check target custody changed before cleanup",
            ));
        }
        tree.remove(|| std::time::Instant::now() >= deadline)?;
        Ok(())
    }
    #[cfg(target_os = "linux")]
    remove_check_cache(&parent, key, &identity, deadline)
}

pub(crate) fn cleanup_check_checkout(root: &Path, job_id: &str) -> Result<()> {
    let path = private_view_path(root, job_id)?;
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => {
            return Err(unavailable(
                "Check scratch directory identity is unavailable",
            ));
        }
        Ok(_) => {}
    }
    let parent = path.parent().expect("the check job has an owned parent");
    validate_private_root(parent)?;
    validate_private_root(&path)?;
    remove_dir_all(&Directory::open(parent)?, &path)
        .map_err(|_| unavailable("Check checkout and temporary directory could not be removed"))
}

pub(crate) fn cleanup(root: &Path, id: &str) {
    if let Ok(view) = private_view_path(root, id) {
        cleanup_after_settlement(root, &view);
    }
}

pub(crate) async fn freeze(
    registration: &ProjectRegistrationView,
    base: &str,
) -> Result<FrozenGitFetch> {
    let publication = registration
        .git
        .as_ref()
        .and_then(|git| git.publication.as_ref());
    if publication.is_some_and(|policy| !policy.supports_hardened_task_publication()) {
        return Err(hardened::refuse(
            "forge_steps",
            "Hardened Task publication requires main mode or pull-request mode with a GitHub CLI user",
        ));
    }
    freeze_origin(registration, base).await
}

async fn freeze_origin(
    registration: &ProjectRegistrationView,
    base: &str,
) -> Result<FrozenGitFetch> {
    let git = registration.git.as_ref().ok_or_else(missing_target)?;
    let publication = git.publication.as_ref().ok_or_else(missing_target)?;
    let endpoint = origin_endpoint(registration).ok_or_else(missing_target)?;
    validate_approved_endpoint(endpoint)
        .map_err(|error| error.with_where("publication.target.configuration"))?;
    let hardened = publication
        .hardened
        .as_ref()
        .map(|policy| {
            let cli = publication.github_cli.clone().ok_or_else(|| {
                hardened::refuse(
                    "credential",
                    "An explicit GitHub CLI credential is required for policy readback",
                )
            })?;
            let binding = eliot_core::api::HardenedGitHubBinding {
                policy: policy.clone(),
                cli,
            };
            hardened::require_capabilities(&binding)?;
            Ok::<_, Error>(binding)
        })
        .transpose()?;
    let credential_helper = match git.credential_helper.filter(|_| hardened.is_none()) {
        Some(GitCredentialHelper::Manager) => Some(
            resolve_publication_helper(&registration.checkout, &registration.repo_common_dir)
                .await
                .map_err(|error| error.with_where("publication.target.helper"))?,
        ),
        None => None,
    };
    let transport = FrozenGitFetch {
        repository: registration.id.clone(),
        registration_revision: registration.revision,
        canonical_checkout: registration.checkout.clone(),
        common_dir: registration.repo_common_dir.clone(),
        remote: "origin".to_owned(),
        endpoint: endpoint.clone(),
        source_ref: MAIN.to_owned(),
        advertised_oid: base.to_owned(),
        tracking_ref: "refs/remotes/eliot-publish/main".to_owned(),
        expected_old_oid: None,
        timeout_ms: PUBLICATION_TIMEOUT_MS,
        credential_helper,
        hardened,
    };
    transport.validate().map_err(|error| {
        if transport.hardened.is_some() {
            hardened::refuse(
                "target",
                "The approved origin must match the hardened GitHub repository and main ref",
            )
        } else {
            error
        }
    })?;
    Ok(transport)
}

pub(crate) fn origin_endpoint(registration: &ProjectRegistrationView) -> Option<&String> {
    registration
        .git
        .as_ref()?
        .publication
        .as_ref()?
        .remotes
        .get("origin")
}

/// Fetch one immutable provider result branch through the registered Project
/// transport. The provider's branch name is treated as data and the fetched
/// tip must equal the independently read provider OID before this returns.
pub(crate) async fn fetch_cloud_result_branch(
    root: &Path,
    registration: &ProjectRegistrationView,
    branch: &str,
    expected_oid: &str,
    shutdown: watch::Receiver<bool>,
) -> Result<String> {
    if !is_git_oid(expected_oid) || branch.is_empty() || branch.len() > 240 {
        return Err(not_allowed("Cloud result branch or OID is invalid"));
    }
    let full_ref = format!("refs/heads/{branch}");
    let validator = GitProbe::new()?;
    let valid_ref = validator
        .workspace_command(
            root,
            &["check-ref-format", &full_ref],
            Instant::now() + GIT_CLEANUP_TIME,
        )
        .await?;
    if valid_ref.code != 0 {
        return Err(not_allowed("Cloud result branch or OID is invalid"));
    }
    // Each observation owns its private view and readback namespace, so an
    // earlier attempt cannot satisfy or interfere with this fetch.
    let id = Ulid::generate().to_string();
    // Keep the frozen policy binding on main. Hardened repository policy is
    // main-only, while the private readback itself may fetch the exact agent
    // branch with the same repository-scoped read credential.
    let frozen = freeze_origin(registration, expected_oid).await?;
    let readback = format!("refs/eliot/cloud-readback/{}", Ulid::generate());
    frozen.validate()?;
    let deadline = operation_deadline(frozen.timeout_ms)?;
    let git =
        match PublicationGit::open_transport(root, &id, &frozen, deadline, shutdown, false).await {
            Ok(git) => git,
            Err(error) => {
                if error.code != ErrorCode::Unknown {
                    cleanup(root, &id);
                }
                return Err(error);
            }
        };
    let (tip, quiescent) = git
        .fetch_ref_tip_until(&full_ref, &readback, deadline)
        .await;
    if quiescent {
        cleanup(root, &id);
    }
    let tip = tip?;
    if tip != expected_oid {
        return Err(Error::new(
            ErrorCode::Conflict,
            "Provider result branch moved from its pinned OID",
        ));
    }
    Ok(tip)
}

/// Resolve the approved local GitHub user and repository for a Copilot Attempt.
pub(crate) fn cloud_forge_binding(
    registration: &ProjectRegistrationView,
) -> Result<(eliot_core::api::HardenedGitHubBinding, TaskPublicationMode)> {
    let publication = registration
        .git
        .as_ref()
        .and_then(|git| git.publication.as_ref())
        .ok_or_else(missing_target)?;
    let hardened = publication.hardened.as_ref().ok_or_else(|| {
        hardened::refuse(
            "policy",
            "Cloud execution requires an approved hardened repository policy",
        )
    })?;
    let cli = publication.github_cli.as_ref().ok_or_else(missing_target)?;
    verify_github_integration(
        cli,
        origin_endpoint(registration).ok_or_else(missing_target)?,
    )?;
    if !publication.supports_hardened_task_publication() || cli.base_ref != "main" {
        return Err(hardened::refuse(
            "target",
            "Cloud execution requires approved main or pull-request publication targeting main",
        ));
    }
    if hardened.app.is_some() {
        return Err(hardened::refuse(
            "actor",
            "Copilot requires the approved GitHub CLI user login",
        ));
    }
    let binding = eliot_core::api::HardenedGitHubBinding {
        policy: hardened.clone(),
        cli: cli.clone(),
    };
    binding.validate()?;
    Ok((binding, publication.task_publication))
}

/// Read the configured repository policy before authorizing a cloud create.
pub(crate) async fn qualify_cloud_policy(
    binding: &eliot_core::api::HardenedGitHubBinding,
    publication: TaskPublicationMode,
    root: &Path,
    policy: Arc<SecretPolicy>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let effect = match publication {
        TaskPublicationMode::PullRequest => hardened::Effect::PullRequest,
        TaskPublicationMode::Main => hardened::Effect::Main,
        TaskPublicationMode::Branch => {
            return Err(hardened::refuse(
                "forge_steps",
                "Hardened cloud execution does not support branch-only publication",
            ));
        }
    };
    hardened::qualify(binding, effect, root, policy, shutdown)
        .await
        .map(|_| ())
}

/// Fetch the approved publication base into the registered repository's object
/// database. The private ref belongs only to this observation.
pub(crate) async fn fetch_workspace_base(
    root: &Path,
    registration: &ProjectRegistrationView,
    local_oid: &str,
    shutdown: watch::Receiver<bool>,
) -> Result<String> {
    // The repository's existing OID selects the object format for the transport.
    // The Workspace base comes from the private fetch readback.
    let transport = freeze_origin(registration, local_oid).await?;
    let deadline = operation_deadline(transport.timeout_ms)?;
    let id = Ulid::generate().to_string();
    let git = match PublicationGit::open_transport(root, &id, &transport, deadline, shutdown, false)
        .await
    {
        Ok(git) => git,
        Err(error) => {
            if error.code != ErrorCode::Unknown {
                cleanup(root, &id);
            }
            return Err(error);
        }
    };
    let (tip, quiescent) = git.fetch_ref_tip_until(MAIN, READBACK_REF, deadline).await;
    if quiescent {
        cleanup(root, &id);
    }
    tip.map_err(|error| {
        error.with_message("Swarm could not fetch the Project's approved origin/main")
    })
}

pub(crate) struct PublicationGit {
    process: GitProcessContext,
    view: PathBuf,
    shutdown: watch::Receiver<bool>,
}

#[derive(PartialEq, Eq)]
pub(crate) enum PushReply {
    LeaseLost,
    AccessDenied,
    Other,
}

impl PublicationGit {
    pub(crate) async fn open_cleanup(
        root: &Path,
        id: &str,
        frozen: &FrozenGitFetch,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        let deadline = operation_deadline(frozen.timeout_ms)?;
        Self::open_transport(root, id, frozen, deadline, shutdown, false).await
    }

    pub(crate) async fn open(
        root: &Path,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        Self::open_step(root, step, shutdown, false).await
    }

    /// Inspect the frozen private transport without creating or repairing it.
    pub(crate) async fn open_existing(
        root: &Path,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        Self::open_step(root, step, shutdown, true).await
    }

    async fn open_step(
        root: &Path,
        step: &TaskIntegrationStep,
        shutdown: watch::Receiver<bool>,
        existing_only: bool,
    ) -> Result<Self> {
        let frozen = &step.transport;
        if frozen.source_ref != MAIN || frozen.advertised_oid != step.candidate.base {
            return Err(not_allowed(
                "Task publication target differs from its frozen input",
            ));
        }
        let deadline = operation_deadline(frozen.timeout_ms)?;
        Self::open_transport(root, &step.id, frozen, deadline, shutdown, existing_only).await
    }

    async fn open_transport(
        root: &Path,
        id: &str,
        frozen: &FrozenGitFetch,
        deadline: Instant,
        shutdown: watch::Receiver<bool>,
        existing_only: bool,
    ) -> Result<Self> {
        frozen.validate()?;
        validate_approved_endpoint(&frozen.endpoint)?;
        let git = GitProbe::new()?;
        let repo = repository_binding(&frozen.canonical_checkout, &frozen.common_dir).await?;
        verify_helper_receipt(&git, &repo, frozen.credential_helper.as_ref())
            .await
            .map_err(|error| error.with_where("publication.target.helper"))?;
        if let Err(error) = verify_transport_view(root, id, frozen) {
            if existing_only {
                return Err(error);
            }
            ensure_transport_view(root, id, &git, &repo, frozen, deadline, shutdown.clone())
                .await?;
        }
        let view = private_view_path(root, id)?;
        let object_directory = shared_object_directory(&repo.common_dir)?;
        let mut process = git_process_context(
            &git,
            &repo,
            &transport_environment(&view),
            frozen.credential_helper.as_ref(),
            endpoint_protocol(&frozen.endpoint)?,
            Some(GitProcessBinding {
                git_dir: view.clone(),
                common_dir: view.clone(),
                work_tree: None,
                object_directory: Some(object_directory),
            }),
        )
        .await?;
        process.hardened = frozen.hardened.clone();
        Ok(Self {
            process,
            view,
            shutdown,
        })
    }

    pub(crate) async fn squash(
        &mut self,
        step: &TaskIntegrationStep,
        definition: &TaskDefinition,
        done: Option<&str>,
        checks: &[String],
        policy: &SecretPolicy,
    ) -> Result<String> {
        self.verify_candidate(step).await?;
        let candidate = &step.candidate;
        let paths = self
            .changed_paths(&candidate.base, &candidate.commit)
            .await?;
        let text = publication_text(definition, done, checks, &paths, policy);
        let message = format!(
            "{}\n\n{}\n\n{}\n",
            text.title,
            text.description,
            publication_trailers(step)
        );
        self.commit_tree(
            &step.id,
            &candidate.tree,
            &candidate.base,
            message.as_bytes(),
        )
        .await
    }

    pub(crate) async fn frozen_publication_text(
        &self,
        step: &TaskIntegrationStep,
    ) -> Result<TaskPublicationText> {
        let invalid = || not_allowed("Frozen Task commit has invalid publication text");
        let oid = step
            .new_oid
            .as_deref()
            .filter(|oid| is_git_oid(oid))
            .ok_or_else(invalid)?;
        let object = self.require_success(&["cat-file", "commit", oid]).await?;
        let object = std::str::from_utf8(&object).map_err(|_| invalid())?;
        let (_, message) = object.split_once("\n\n").ok_or_else(invalid)?;
        let trailers = format!("\n\n{}\n", publication_trailers(step));
        let text = message.strip_suffix(&trailers).ok_or_else(invalid)?;
        let (title, description) = text.split_once("\n\n").unwrap_or((text, ""));
        // Older journal steps may already have frozen a trailer-only squash.
        let legacy = description.is_empty()
            && title == format!("Integrate task {}", step.candidate.author.task);
        if !legacy && (description.is_empty() || title.is_empty() || title.contains('\n')) {
            return Err(invalid());
        }
        Ok(TaskPublicationText {
            title: title.to_owned(),
            description: description.to_owned(),
        })
    }

    pub(crate) async fn rebuild(
        &mut self,
        step: &TaskIntegrationStep,
        base: &str,
    ) -> Result<Option<IntegrationRebuildInput>> {
        self.verify_candidate(step).await?;
        let candidate = &step.candidate;
        if !self.ancestor(&candidate.base, base).await? {
            return Err(not_allowed(
                "Origin main no longer descends from the checked base",
            ));
        }
        let merge_base = format!("--merge-base={}", candidate.base);
        let result = self
            .run(&[
                "merge-tree",
                "--write-tree",
                "--no-messages",
                &merge_base,
                base,
                &candidate.commit,
            ])
            .await?;
        if result.quiescent && !result.interrupted && result.exit_code == Some(1) {
            return Ok(None);
        }
        let tree = one_line(&successful(result)?)?;
        if !is_git_oid(&tree) {
            return Err(unavailable("Git rebuild returned an invalid tree"));
        }
        let commit = self
            .commit_tree(&step.id, &tree, base, b"Prepare rebuilt Task candidate\n")
            .await?;
        let (original_patch, rebuilt_patch) = tokio::try_join!(
            self.patch_id(&candidate.base, &candidate.commit),
            self.patch_id(base, &commit),
        )?;
        Ok(Some(IntegrationRebuildInput {
            base: base.to_owned(),
            tree,
            commit,
            original_patch,
            rebuilt_patch,
        }))
    }

    pub(crate) async fn rebuilt_paths(
        &self,
        input: &IntegrationRebuildInput,
    ) -> Result<Vec<String>> {
        self.changed_paths(&input.base, &input.commit).await
    }

    pub(crate) async fn changed_paths(&self, base: &str, commit: &str) -> Result<Vec<String>> {
        let output = self
            .require_success(&[
                "diff",
                "--name-only",
                "-z",
                "--no-renames",
                "--no-ext-diff",
                "--no-textconv",
                base,
                commit,
                "--",
            ])
            .await?;
        let paths = std::str::from_utf8(&output)
            .map_err(|_| not_allowed("Rebuilt paths are not valid UTF-8"))?;
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let paths = paths
            .strip_suffix('\0')
            .ok_or_else(|| unavailable("Rebuilt path listing is incomplete"))?;
        Ok(paths.split('\0').map(str::to_owned).collect())
    }

    pub(crate) async fn prepare_check_checkout(
        root: &Path,
        job_id: &str,
        repository: (&str, &str),
        base: &str,
        tree: &str,
        commit: &str,
        shutdown: watch::Receiver<bool>,
    ) -> Result<PublicationGit> {
        if ![base, tree, commit]
            .into_iter()
            .all(|oid| is_git_oid(oid) && oid.len() == commit.len())
        {
            return Err(not_allowed("Check checkout requires full Git object IDs"));
        }
        let repo = repository_binding(repository.0, repository.1).await?;
        let job = private_view_path(root, job_id)?;
        create_private_environment_root(&job)?;
        let environment = create_transport_environment(&job)?;
        let process =
            git_process_context(&GitProbe::new()?, &repo, &environment, None, "file", None).await?;
        let view = job.join("checkout");
        create_private_directory_new(&view)?;
        create_private_directory_new(&job.join("temporary"))?;
        let mut checkout = Self {
            view,
            shutdown,
            process,
        };
        let dir = checkout.view.join(".git");
        // Git's ordinary mkdir inherits access. The alternates writer
        // requires a directory created with Eliot's private ACL/mode.
        for path in [dir.clone(), dir.join("objects"), dir.join("objects/info")] {
            create_private_directory_new(&path)?;
        }
        let template = format!(
            "--template={}",
            git_path_argument(&checkout.process.environment.template)?
        );
        let object_format = if commit.len() == 64 {
            "--object-format=sha256"
        } else {
            "--object-format=sha1"
        };
        checkout
            .require_success(&["init", "--quiet", &template, object_format])
            .await?;
        let alternate = git_path_argument(&shared_object_directory(&repo.common_dir)?)?;
        if alternate.contains(['\r', '\n']) {
            return Err(not_allowed(
                "Git object store path contains an invalid delimiter",
            ));
        }
        write_private_file_new(
            &dir.join("objects/info/alternates"),
            format!("{alternate}\n").as_bytes(),
        )?;
        checkout.process.binding = Some(GitProcessBinding {
            git_dir: dir.clone(),
            common_dir: dir,
            work_tree: Some(checkout.view.clone()),
            object_directory: None,
        });
        // Checks that compare with main must read the frozen base from this view.
        checkout
            .require_success(&["update-ref", "refs/remotes/origin/main", base])
            .await?;
        checkout
            .require_success(&[
                "checkout",
                "--quiet",
                "--detach",
                "--no-recurse-submodules",
                commit,
            ])
            .await?;
        checkout.verify_check_checkout(base, tree, commit).await?;
        Ok(checkout)
    }

    pub(crate) fn check_process_environment(
        root: &Path,
        job_id: &str,
        cargo_target: Option<&Path>,
    ) -> Result<LocalProcessEnvironment> {
        let job = private_view_path(root, job_id)?;
        let mut environment = LocalProcessEnvironment::capture()?;
        environment.set(
            "GIT_CONFIG_GLOBAL",
            git_path_argument(&transport_environment(&job).global_config)?,
        );
        environment.set("GIT_CONFIG_NOSYSTEM", "1");
        environment.set("GIT_ATTR_NOSYSTEM", "1");
        let temporary = git_path_argument(&job.join("temporary"))?;
        for name in ["TEMP", "TMP", "TMPDIR"] {
            environment.set(name, &temporary);
        }
        let isolated_target = job.join("target");
        let target = git_path_argument(cargo_target.unwrap_or(&isolated_target))?;
        environment.set("CARGO_TARGET_DIR", &target);
        environment.set("CARGO_BUILD_BUILD_DIR", &target);
        Ok(environment)
    }

    pub(crate) fn check_worktree(&self) -> Result<String> {
        git_path_argument(&self.view)
    }

    pub(crate) async fn verify_check_checkout(
        &self,
        base: &str,
        tree: &str,
        commit: &str,
    ) -> Result<()> {
        ensure_no_reparse_path(&self.view)?;
        ensure_no_reparse_path(&self.view.join(".git"))?;
        let verified = self
            .require_success(&[
                "rev-parse",
                "HEAD",
                "HEAD^{tree}",
                "refs/remotes/origin/main",
            ])
            .await?;
        let expected = format!("{commit}\n{tree}\n{base}");
        if std::str::from_utf8(&verified).ok().map(str::trim_end) != Some(expected.as_str())
            || !self
                .require_success(&["status", "--porcelain", "-z", "--untracked-files=no"])
                .await?
                .is_empty()
        {
            return Err(not_allowed("Check workspace differs from its frozen input"));
        }
        Ok(())
    }

    async fn patch_id(&self, base: &str, commit: &str) -> Result<Option<String>> {
        let diff = self
            .require_success(&[
                "diff",
                "-U0",
                "--binary",
                "--no-renames",
                "--no-ext-diff",
                "--no-textconv",
                base,
                commit,
                "--",
            ])
            .await?;
        if diff.is_empty() {
            return Ok(None);
        }
        let args = [OsString::from("patch-id"), OsString::from("--stable")];
        let output = successful(
            run_repository_command(
                &self.process,
                &self.view,
                &args,
                &diff,
                operation_deadline(PUBLICATION_TIMEOUT_MS)?,
                self.shutdown.clone(),
            )
            .await?,
        )?;
        let line = one_line(&output)?;
        let (patch, source) = line
            .split_once(' ')
            .filter(|(patch, source)| is_git_oid(patch) && is_git_oid(source))
            .ok_or_else(|| unavailable("Git could not identify the complete candidate patch"))?;
        if source.bytes().any(|byte| byte != b'0') {
            return Err(unavailable(
                "Git returned a patch ID for an unexpected input",
            ));
        }
        Ok(Some(patch.to_owned()))
    }

    async fn verify_candidate(&self, step: &TaskIntegrationStep) -> Result<()> {
        let candidate = &step.candidate;
        if ![&candidate.base, &candidate.tree, &candidate.commit]
            .into_iter()
            .all(|oid| is_git_oid(oid))
        {
            return Err(not_allowed("Task squash requires full Git object IDs"));
        }
        let tree = format!("{}^{{tree}}", candidate.commit);
        let checked = self
            .require_success(&["rev-parse", "--verify", &tree])
            .await?;
        if one_line(&checked)? != candidate.tree
            || !self.ancestor(&candidate.base, &candidate.commit).await?
        {
            return Err(not_allowed(
                "Task squash input differs from the checked Candidate",
            ));
        }
        Ok(())
    }

    async fn commit_tree(
        &mut self,
        id: &str,
        tree: &str,
        base: &str,
        message: &[u8],
    ) -> Result<String> {
        let id =
            Ulid::from_string(id).map_err(|_| not_allowed("Task squash identity is invalid"))?;
        self.process.commit_date = Some(format!("@{} +0000", id.timestamp_ms() / 1_000));
        let args = [
            "-c",
            "user.name=Eliot Swarm",
            "-c",
            "user.email=eliot@localhost",
            "commit-tree",
            tree,
            "-p",
            base,
            "-F",
            "-",
        ]
        .map(OsString::from);
        let result = run_repository_command(
            &self.process,
            &self.view,
            &args,
            message,
            operation_deadline(PUBLICATION_TIMEOUT_MS)?,
            self.shutdown.clone(),
        )
        .await?;
        let oid = one_line(&successful(result)?)?;
        if !is_git_oid(&oid) || oid == base {
            return Err(unavailable("Task squash returned an invalid commit"));
        }
        Ok(oid)
    }

    pub(crate) async fn ancestor(&self, old_oid: &str, new_oid: &str) -> Result<bool> {
        if !is_git_oid(old_oid) || !is_git_oid(new_oid) {
            return Err(not_allowed(
                "Publication ancestry needs full Git object IDs",
            ));
        }
        let result = self
            .run(&["merge-base", "--is-ancestor", old_oid, new_oid])
            .await?;
        match (result.quiescent, result.interrupted, result.exit_code) {
            (true, false, Some(0)) => Ok(true),
            (true, false, Some(1)) => Ok(false),
            _ => Err(unavailable("Git could not prove publication ancestry")),
        }
    }

    pub(crate) async fn commit_tree_oid(&self, commit: &str) -> Result<String> {
        if !is_git_oid(commit) {
            return Err(not_allowed(
                "Publication tree readback requires a full commit OID",
            ));
        }
        let tree_spec = format!("{commit}^{{tree}}");
        let tree = one_line(&self.require_success(&["rev-parse", &tree_spec]).await?)?;
        if !is_git_oid(&tree) {
            return Err(unavailable("Git returned an invalid publication tree"));
        }
        Ok(tree)
    }

    pub(crate) async fn tip(&self) -> Result<Option<String>> {
        self.remote_tip(MAIN).await
    }

    pub(crate) async fn branch_tip(&self, full_ref: &str) -> Result<Option<String>> {
        validate_publication_branch_ref(full_ref)?;
        self.remote_tip(full_ref).await
    }

    async fn remote_tip(&self, full_ref: &str) -> Result<Option<String>> {
        let output = self
            .require_success(&["ls-remote", "--heads", "--refs", PRIVATE_REMOTE, full_ref])
            .await?;
        parse_remote_ref(&output, full_ref)
    }

    pub(crate) async fn qualify_target(&self) -> Result<String> {
        self.tip().await?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "The approved Git endpoint does not advertise refs/heads/main",
            )
            .with_where("publication.target.ref")
        })
    }

    pub(crate) async fn qualify_hardened(
        &mut self,
        phase: IntegrationPhase,
        policy: Arc<SecretPolicy>,
    ) -> Result<()> {
        if let Some(binding) = &self.process.hardened {
            let effect = if matches!(
                phase,
                IntegrationPhase::BranchPlanned | IntegrationPhase::PrPlanned
            ) {
                hardened::Effect::PullRequest
            } else {
                hardened::Effect::Main
            };
            let receipt =
                hardened::qualify(binding, effect, &self.view, policy, self.shutdown.clone())
                    .await?;
            self.process.hardened_receipt = Some((effect, receipt));
        }
        Ok(())
    }

    pub(crate) fn hardened_receipt(&self) -> Option<&str> {
        self.process
            .hardened_receipt
            .as_ref()
            .map(|(_, receipt)| receipt.as_str())
    }

    pub(crate) async fn reachability(&self, new_oid: &str, tip: &str) -> Result<(String, bool)> {
        if new_oid == tip {
            return Ok((tip.to_owned(), true));
        }
        let observed = self.fetch_tip().await?;
        let reachable = self.ancestor(new_oid, &observed).await?;
        Ok((observed, reachable))
    }

    pub(crate) async fn branch_reachability(
        &self,
        full_ref: &str,
        new_oid: &str,
        tip: &str,
    ) -> Result<(String, bool)> {
        validate_publication_branch_ref(full_ref)?;
        if !is_git_oid(new_oid) || !is_git_oid(tip) {
            return Err(not_allowed(
                "Publication reachability needs full Git object IDs",
            ));
        }
        if new_oid == tip {
            return Ok((tip.to_owned(), true));
        }
        let observed = self.fetch_ref_tip(full_ref).await?;
        let reachable = self.ancestor(new_oid, &observed).await?;
        Ok((observed, reachable))
    }

    pub(crate) async fn fetch_tip(&self) -> Result<String> {
        let deadline = operation_deadline(PUBLICATION_TIMEOUT_MS)?;
        self.fetch_ref_tip_until(MAIN, READBACK_REF, deadline)
            .await
            .0
    }

    async fn fetch_ref_tip(&self, full_ref: &str) -> Result<String> {
        let readback = branch_readback_ref(full_ref)?;
        let deadline = operation_deadline(PUBLICATION_TIMEOUT_MS)?;
        self.fetch_ref_tip_until(full_ref, &readback, deadline)
            .await
            .0
    }

    async fn fetch_ref_tip_until(
        &self,
        full_ref: &str,
        readback_ref: &str,
        deadline: Instant,
    ) -> (Result<String>, bool) {
        let refspec = format!("+{full_ref}:{readback_ref}");
        let fetched = self
            .run_until(
                &[
                    "fetch",
                    "--quiet",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--no-recurse-submodules",
                    PRIVATE_REMOTE,
                    &refspec,
                ],
                deadline,
            )
            .await;
        let quiescent = fetched.as_ref().is_ok_and(|result| result.quiescent);
        let tip = fetched
            .and_then(successful)
            .and_then(|_| read_private_ref(&self.view, readback_ref));
        (tip, quiescent)
    }

    pub(crate) async fn push(
        &mut self,
        old_oid: &str,
        new_oid: &str,
        lease: IntegrationLease,
        policy: Arc<SecretPolicy>,
    ) -> Result<PushReply> {
        if !is_git_oid(old_oid) || !is_git_oid(new_oid) || old_oid == new_oid {
            return Err(not_allowed(
                "Task publication requires distinct, full Git object IDs",
            ));
        }
        self.push_ref(MAIN, Some(old_oid), new_oid, lease, policy)
            .await
    }

    pub(crate) async fn push_branch(
        &mut self,
        scope: &eliot_core::CommandScope,
        full_ref: &str,
        old_oid: Option<&str>,
        new_oid: &str,
        lease: IntegrationLease,
        policy: Arc<SecretPolicy>,
    ) -> Result<PushReply> {
        validate_publication_branch_ref_for_task(scope, full_ref)?;
        if old_oid.is_some_and(|old| !is_git_oid(old)) || !is_git_oid(new_oid) {
            return Err(not_allowed(
                "Task branch publication requires full Git object IDs",
            ));
        }
        if old_oid == Some(new_oid) {
            return Err(not_allowed(
                "Task branch publication requires a changed Git object ID",
            ));
        }
        self.push_ref(full_ref, old_oid, new_oid, lease, policy)
            .await
    }

    pub(crate) async fn delete_branch(
        &mut self,
        scope: &eliot_core::CommandScope,
        full_ref: &str,
        expected: &str,
        lease: IntegrationLease,
        policy: Arc<SecretPolicy>,
    ) -> Result<PushReply> {
        validate_publication_branch_ref_for_task(scope, full_ref)?;
        if !is_git_oid(expected) {
            return Err(not_allowed(
                "Task branch deletion requires its published Git object ID",
            ));
        }
        self.push_ref(full_ref, Some(expected), "", lease, policy)
            .await
    }

    async fn push_ref(
        &mut self,
        full_ref: &str,
        old_oid: Option<&str>,
        new_oid: &str,
        lease: IntegrationLease,
        policy: Arc<SecretPolicy>,
    ) -> Result<PushReply> {
        if self
            .process
            .hardened_receipt
            .as_ref()
            .is_some_and(|(effect, _)| (*effect == hardened::Effect::Main) != (full_ref == MAIN))
        {
            return Err(not_allowed(
                "Git ref differs from the qualified publication effect",
            ));
        }
        let expected = format!(
            "--force-with-lease={full_ref}:{}",
            old_oid.unwrap_or_default()
        );
        let refspec = format!("{new_oid}:{full_ref}");
        self.process.integration_sender = Some((lease, policy));
        let result = self
            .run(&[
                "push",
                "--porcelain",
                "--no-verify",
                "--no-recurse-submodules",
                &expected,
                PRIVATE_REMOTE,
                &refspec,
            ])
            .await;
        self.process.integration_sender = None;
        let result = result?;
        let lease_lost = result.quiescent
            && !result.interrupted
            && result.exit_code == Some(1)
            && std::str::from_utf8(&result.stdout).is_ok_and(|stdout| {
                stdout.lines().any(|line| {
                    let mut parts = line.split('\t');
                    parts.next() == Some("!")
                        && parts.next() == Some(refspec.as_str())
                        && matches!(
                            parts.next(),
                            Some(
                                "[rejected] (stale info)"
                                    | "[remote rejected] (incorrect old value provided)"
                            )
                        )
                })
            });
        Ok(if lease_lost {
            PushReply::LeaseLost
        } else if result.quiescent && !result.interrupted && result.access_denied {
            PushReply::AccessDenied
        } else {
            PushReply::Other
        })
    }

    pub(crate) fn local_endpoint(&self) -> bool {
        self.process.protocol == "file"
    }

    async fn require_success(&self, args: &[&str]) -> Result<Vec<u8>> {
        successful(self.run(args).await?)
    }

    async fn run(&self, args: &[&str]) -> Result<ProcessResult> {
        self.run_until(args, operation_deadline(PUBLICATION_TIMEOUT_MS)?)
            .await
    }

    async fn run_until(&self, args: &[&str], deadline: Instant) -> Result<ProcessResult> {
        let args: Vec<_> = args.iter().copied().map(OsString::from).collect();
        run_transport_command(
            &self.process,
            &self.view,
            &args,
            deadline,
            self.shutdown.clone(),
        )
        .await
    }
}

pub(crate) fn write_check_output(
    root: &Path,
    job_id: &str,
    stdout: &[u8],
    stderr: &[u8],
) -> Result<()> {
    let id =
        Ulid::from_string(job_id).map_err(|_| not_allowed("Task check identity is invalid"))?;
    let output = root.join("task-check-output");
    ensure_private_root(&output)?;
    write_private_file_new(&output.join(format!("{id}.stdout")), stdout)?;
    write_private_file_new(&output.join(format!("{id}.stderr")), stderr)?;
    crate::platform::data_dir::sync_directory(&output)
}

fn successful(result: ProcessResult) -> Result<Vec<u8>> {
    if result.quiescent
        && !result.interrupted
        && result.exit_code != Some(0)
        && result.access_denied
    {
        return Err(Error::new(
            ErrorCode::AuthenticationFailed,
            "Git reported a credential or access refusal",
        ));
    }
    if !result.quiescent || result.interrupted || result.exit_code != Some(0) {
        return Err(unavailable("Git publication observation did not complete"));
    }
    Ok(result.stdout)
}

fn missing_target() -> Error {
    Error::new(
        ErrorCode::Unavailable,
        "Task project has no approved origin publication endpoint",
    )
    .with_where("publication.target.configuration")
}

fn validate_publication_branch_ref(full_ref: &str) -> Result<Ulid> {
    let name = full_ref
        .strip_prefix("refs/heads/swarm/")
        .filter(|name| !name.is_empty() && !name.contains('/'))
        .ok_or_else(|| not_allowed("Task branch publication ref is not an owned branch"))?;
    // Older in-flight steps retain the unsuffixed head for readback only.
    let task = match name.split_once("-g") {
        Some((task, generation))
            if generation
                .parse::<i64>()
                .is_ok_and(|n| n > 0 && n.to_string() == generation) =>
        {
            task
        }
        Some(_) => return Err(not_allowed("Invalid Task publication generation")),
        None => name,
    };
    Ulid::from_string(task)
        .map_err(|_| not_allowed("Task branch publication ref does not contain a valid Task ULID"))
}

fn validate_publication_branch_ref_for_task(
    scope: &eliot_core::CommandScope,
    full_ref: &str,
) -> Result<()> {
    validate_publication_branch_ref(full_ref)?;
    if full_ref
        != format!(
            "refs/heads/{}",
            scope.workspace_branch(eliot_core::AttemptRole::Executor)
        )
    {
        return Err(not_allowed(
            "Task branch publication ref does not match its Task identity",
        ));
    }
    Ok(())
}

fn branch_readback_ref(full_ref: &str) -> Result<String> {
    let task = validate_publication_branch_ref(full_ref)?;
    Ok(format!("refs/eliot/readback/swarm/{task}"))
}

#[expect(
    clippy::disallowed_types,
    reason = "The publication port transfers its frozen Git command to the integration process owner."
)]
pub(super) async fn run_sender(
    command: Command,
    timeout: Duration,
    policy: Arc<SecretPolicy>,
    shutdown: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> Result<ProcessResult> {
    let outcome = run_integration_process(command, timeout, policy, shutdown, lease).await;
    let capture = match outcome {
        ProcessOutcome::Completed(capture)
        | ProcessOutcome::Failed {
            reason: ProcessFailure::Exit,
            capture: Some(capture),
        } => capture,
        _ => return Err(unavailable("Git publication reply is unconfirmed")),
    };
    let quiescent = capture.custody_proven();
    Ok(ProcessResult {
        exit_code: capture.status.code(),
        stdout: capture.stdout,
        stderr_len: 0,
        access_denied: git_access_denied(capture.stderr.text.as_bytes()),
        quiescent,
        quiescence_class: None,
        interrupted: false,
    })
}

pub(crate) fn verify_github_integration(gh: &ProjectGitHubCliView, endpoint: &str) -> Result<()> {
    gh.validate()?;
    validate_github_paths(gh)?;
    if !endpoint_matches_github(endpoint, gh)? {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "publication remote does not match its Owner-selected GitHub repository",
        ));
    }
    Ok(())
}

fn endpoint_matches_github(endpoint: &str, gh: &ProjectGitHubCliView) -> Result<bool> {
    let url = reqwest::Url::parse(endpoint).map_err(|_| {
        Error::new(
            ErrorCode::NotAllowed,
            "GitHub publication remote must be a direct URL",
        )
    })?;
    if url.scheme() != "https"
        || url.username() != ""
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !url
            .host_str()
            .is_some_and(|host| host.eq_ignore_ascii_case(&gh.host))
    {
        return Ok(false);
    }
    let mut path = url.path().trim_matches('/').to_owned();
    if let Some(without_git) = path.strip_suffix(".git") {
        path = without_git.to_owned();
    }
    Ok(path == gh.repository)
}

pub(crate) async fn run_gh(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<ProcessOutcome> {
    let command = build_gh_command(gh, args, workspace)?;
    Ok(run_owned_process(
        command,
        Vec::new(),
        timeout,
        Arc::clone(policy),
        cancellation,
    )
    .await)
}

#[expect(
    clippy::disallowed_types,
    reason = "This builder freezes the GitHub CLI child command for one publication effect."
)]
fn build_gh_command(gh: &ProjectGitHubCliView, args: &[&str], workspace: &str) -> Result<Command> {
    let mut command = local_process_command(&gh.program)?;
    command
        .current_dir(workspace)
        .envs(gh.native_login_environment())
        .args(args);
    Ok(command)
}

const TASK_PR_TIMEOUT: Duration = Duration::from_secs(60);
const TASK_PR_API_VERSION: &str = "X-GitHub-Api-Version: 2026-03-10";

pub(crate) enum TaskPrRead {
    Match(eliot_store::TaskPrReceipt),
    Absent,
    Prior,
    Conflict,
}

/// Resolve the native repository id through the Owner-selected GitHub CLI.
/// The endpoint check is deliberately performed before any forge effect.
pub(crate) async fn task_pr_repository(
    gh: &ProjectGitHubCliView,
    endpoint: &str,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<u64> {
    task_github_repository(
        gh,
        endpoint,
        workspace,
        policy,
        TASK_PR_TIMEOUT,
        cancellation,
    )
    .await
}

pub(crate) async fn task_github_repository(
    gh: &ProjectGitHubCliView,
    endpoint: &str,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<u64> {
    verify_github_integration(gh, endpoint)?;
    let path = format!("repos/{}", gh.repository);
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        "GET",
        "-H",
        TASK_PR_API_VERSION,
        path.as_str(),
    ];
    let value = task_gh_json(
        gh,
        &args,
        Vec::new(),
        workspace,
        policy,
        timeout,
        cancellation,
    )
    .await?;
    value
        .get("id")
        .and_then(Value::as_u64)
        .filter(|id| *id != 0)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "GitHub repository id is invalid",
            )
        })
}

/// Read the configured external CI evidence for one immutable outgoing OID.
///
/// The forge response is deliberately reduced to the Store's observation
/// shape.  No remote URL, raw response, or unrecognised provider literal is
/// retained.  A malformed or incomplete probe is unreadable for every
/// requirement of that kind; an empty, complete result is missing.
pub(crate) async fn read_task_external_ci(
    gh: &ProjectGitHubCliView,
    oid: &str,
    requirements: &BTreeMap<String, eliot_core::api::ExternalCiCheck>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> BTreeMap<String, eliot_store::ExternalCiObservation> {
    use eliot_core::api::ExternalCiKind::{CheckRun, CommitStatus};
    use eliot_store::ExternalCiObservation;

    if !is_git_oid(oid)
        || timeout.is_zero()
        || gh.validate().is_err()
        || validate_github_paths(gh).is_err()
    {
        return requirements
            .keys()
            .map(|key| (key.clone(), ExternalCiObservation::unreadable()))
            .collect();
    }
    let fetch = |kind, cancellation| async move {
        if !requirements.values().any(|check| check.kind == kind) {
            return None;
        }
        let route = match kind {
            CheckRun => "check-runs",
            CommitStatus => "statuses",
        };
        let path = format!("repos/{}/commits/{oid}/{route}", gh.repository);
        let mut args = vec![
            "api",
            "--hostname",
            &gh.host,
            "--method",
            "GET",
            "-H",
            TASK_PR_API_VERSION,
            "--paginate",
            "--slurp",
            "-f",
            "per_page=100",
            &path,
        ];
        if kind == CheckRun {
            args.extend(["-f", "filter=latest"]);
        }
        task_gh_json(
            gh,
            &args,
            Vec::new(),
            workspace,
            policy,
            timeout,
            cancellation,
        )
        .await
        .ok()
    };
    let (check_runs, statuses) = tokio::join!(
        fetch(CheckRun, cancellation.clone()),
        fetch(CommitStatus, cancellation)
    );
    let check_runs = check_runs.as_ref().and_then(github_check_rows);
    let statuses = statuses.as_ref().and_then(github_status_rows);

    requirements
        .iter()
        .map(|(key, check)| {
            let observation = match check.kind {
                CheckRun => check_runs
                    .as_deref()
                    .and_then(|rows| observe_check_run(rows, oid, check)),
                CommitStatus => statuses
                    .as_deref()
                    .and_then(|rows| observe_commit_status(rows, check)),
            }
            .unwrap_or_else(ExternalCiObservation::unreadable);
            (key.clone(), observation)
        })
        .collect()
}

fn github_check_rows(value: &Value) -> Option<Vec<&Value>> {
    let pages = value.as_array()?.as_slice();
    let expected = usize::try_from(pages.first()?.get("total_count")?.as_u64()?).ok()?;
    let mut rows = Vec::new();
    for page in pages {
        if page.get("total_count")?.as_u64()? != expected as u64 {
            return None;
        }
        rows.extend(page.get("check_runs")?.as_array()?);
    }
    (rows.len() == expected).then_some(rows)
}

fn github_status_rows(value: &Value) -> Option<Vec<&Value>> {
    let pages = value.as_array()?;
    if pages.is_empty() {
        return None;
    }
    let mut rows = Vec::new();
    for page in pages {
        rows.extend(page.as_array()?);
    }
    Some(rows)
}

fn observe_check_run(
    rows: &[&Value],
    oid: &str,
    check: &eliot_core::api::ExternalCiCheck,
) -> Option<eliot_store::ExternalCiObservation> {
    use eliot_store::ExternalCiState::*;
    let mut selected = None;
    let mut wrong_producer = None;
    for row in rows.iter().copied() {
        if row.get("head_sha")?.as_str()? != oid {
            return None;
        }
        if row.get("name")?.as_str()? != check.name {
            continue;
        }
        let id = native_ci_id(row.get("id"))?;
        let producer = native_ci_id(row.get("app").and_then(|app| app.get("id")));
        if check
            .producer_id
            .is_some_and(|expected| producer != Some(expected))
        {
            wrong_producer = Some(ci_observation(WrongProducer, Some(id), producer, None));
            continue;
        }
        if selected.replace((row, id, producer)).is_some() {
            return None;
        }
    }
    let Some((row, id, producer)) = selected else {
        return wrong_producer.or_else(|| Some(ci_observation(Missing, None, None, None)));
    };
    let (state, result) = match row.get("status")?.as_str()? {
        "completed" => match row.get("conclusion")?.as_str()? {
            "success" => (Passed, "success"),
            code @ ("failure" | "neutral" | "cancelled" | "skipped" | "timed_out"
            | "action_required" | "startup_failure" | "stale") => (Failed, code),
            _ => return None,
        },
        status @ ("queued" | "in_progress" | "requested" | "waiting" | "pending") => {
            (Pending, status)
        }
        _ => return None,
    };
    Some(ci_observation(state, Some(id), producer, Some(result)))
}

fn observe_commit_status(
    rows: &[&Value],
    check: &eliot_core::api::ExternalCiCheck,
) -> Option<eliot_store::ExternalCiObservation> {
    use eliot_store::ExternalCiState::*;
    // GitHub returns the newest status first for a case-insensitive context.
    for row in rows {
        if !row
            .get("context")?
            .as_str()?
            .eq_ignore_ascii_case(&check.name)
        {
            continue;
        }
        let id = native_ci_id(row.get("id"))?;
        let producer = native_ci_id(row.get("creator").and_then(|creator| creator.get("id")));
        if check
            .producer_id
            .is_some_and(|expected| producer != Some(expected))
        {
            return Some(ci_observation(WrongProducer, Some(id), producer, None));
        }
        let (state, result) = match row.get("state")?.as_str()? {
            "success" => (Passed, "success"),
            "pending" => (Pending, "pending"),
            code @ ("failure" | "error") => (Failed, code),
            _ => return None,
        };
        return Some(ci_observation(state, Some(id), producer, Some(result)));
    }
    Some(ci_observation(Missing, None, None, None))
}

fn native_ci_id(value: Option<&Value>) -> Option<u64> {
    value.and_then(Value::as_u64).filter(|id| *id > 0)
}

fn ci_observation(
    state: eliot_store::ExternalCiState,
    native_id: Option<u64>,
    producer_id: Option<u64>,
    result: Option<&str>,
) -> eliot_store::ExternalCiObservation {
    eliot_store::ExternalCiObservation {
        state,
        native_id,
        producer_id,
        result: result.map(str::to_owned),
    }
}

pub(crate) async fn read_task_pr(
    gh: &ProjectGitHubCliView,
    intent: &eliot_store::TaskPrIntent,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
) -> Result<TaskPrRead> {
    gh.validate()?;
    validate_github_paths(gh)?;
    let owner = gh.repository.split('/').next().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "GitHub repository must contain an owner",
        )
    })?;
    let head = format!("{owner}:{}", intent.head_ref);
    let head_query = format!("head={head}");
    let base_query = format!("base={}", intent.base_ref);
    let path = format!("repos/{}/pulls", gh.repository);
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        "GET",
        "-H",
        TASK_PR_API_VERSION,
        "--paginate",
        "--slurp",
        "-f",
        "state=all",
        "-f",
        "per_page=100",
        "-f",
        head_query.as_str(),
        "-f",
        base_query.as_str(),
        path.as_str(),
    ];
    let value = task_gh_json(
        gh,
        &args,
        Vec::new(),
        workspace,
        policy,
        TASK_PR_TIMEOUT,
        cancellation,
    )
    .await?;
    let pages = value.as_array().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR readback is not paginated JSON",
        )
    })?;
    let mut match_receipt = None;
    let mut prior_receipt = None;
    let mut conflict = false;
    for page in pages {
        let rows = page.as_array().ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "GitHub PR page is not an array")
        })?;
        for row in rows {
            if !task_pr_row_has_refs(row, intent) {
                continue;
            }
            let mut receipt = match task_pr_receipt(row, intent.repository_id) {
                Ok(Some(receipt)) => receipt,
                Err(_) => {
                    conflict = true;
                    continue;
                }
                Ok(None) => {
                    conflict = true;
                    continue;
                }
            };
            if receipt.head_oid != intent.head_oid
                || intent.previous.as_ref().is_some_and(|previous| {
                    receipt.id != previous.id || receipt.number != previous.number
                })
            {
                conflict = true;
                continue;
            }
            let current = receipt.operation_marker == intent.operation_marker
                && receipt.candidate_digest == intent.candidate_digest;
            let title = row.get("title").and_then(Value::as_str);
            let body = row.get("body").and_then(Value::as_str);
            let prior = intent.previous.as_ref().is_some_and(|previous| {
                receipt.operation_marker == previous.operation_marker
                    && receipt.candidate_digest == previous.candidate_digest
                    && match &previous.text_digest {
                        Some(digest) => title.zip(body).is_some_and(|(title, body)| {
                            task_pr_text_digest(title, body) == *digest
                        }),
                        None => {
                            body == Some(
                                task_pr_body(
                                    &previous.operation_marker,
                                    &previous.candidate_digest,
                                    "Managed by Swarm.",
                                )
                                .as_str(),
                            )
                        }
                    }
            });
            if current {
                let exact_text = intent.text.as_ref().is_none_or(|text| {
                    title == Some(text.title.as_str())
                        && body
                            == Some(
                                task_pr_body(
                                    &intent.operation_marker,
                                    &intent.candidate_digest,
                                    &text.description,
                                )
                                .as_str(),
                            )
                });
                if match_receipt.is_some() || !exact_text {
                    conflict = true;
                } else {
                    if intent.text.is_some() {
                        receipt.text_digest = title
                            .zip(body)
                            .map(|(title, body)| task_pr_text_digest(title, body));
                    }
                    match_receipt = Some(receipt);
                }
                continue;
            }
            if prior && row.get("state").and_then(Value::as_str) == Some("open") {
                if prior_receipt.is_some() {
                    conflict = true;
                } else {
                    prior_receipt = Some(receipt);
                }
            } else {
                conflict = true;
            }
        }
    }
    if conflict || (match_receipt.is_some() && prior_receipt.is_some()) {
        return Ok(TaskPrRead::Conflict);
    }
    if let Some(receipt) = match_receipt {
        return Ok(TaskPrRead::Match(receipt));
    }
    if prior_receipt.is_some() {
        return Ok(TaskPrRead::Prior);
    }
    Ok(TaskPrRead::Absent)
}

fn task_pr_row_has_refs(row: &Value, intent: &eliot_store::TaskPrIntent) -> bool {
    let Some(head) = row.get("head") else {
        return false;
    };
    let Some(base) = row.get("base") else {
        return false;
    };
    head.get("ref").and_then(Value::as_str) == Some(intent.head_ref.as_str())
        && base.get("ref").and_then(Value::as_str) == Some(intent.base_ref.as_str())
}

pub(crate) async fn send_task_pr(
    gh: &ProjectGitHubCliView,
    intent: &eliot_store::TaskPrIntent,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> Result<()> {
    gh.validate()?;
    validate_github_paths(gh)?;
    let text = intent.text.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "PR intent is missing frozen publication text",
        )
    })?;
    let body = task_pr_body(
        &intent.operation_marker,
        &intent.candidate_digest,
        &text.description,
    );
    let payload = if intent.previous.is_some() {
        json!({"title": text.title, "body": body})
    } else {
        json!({"title": text.title, "body": body, "head": intent.head_ref, "base": intent.base_ref})
    };
    let path = match &intent.previous {
        Some(previous) => format!("repos/{}/pulls/{}", gh.repository, previous.number),
        None => format!("repos/{}/pulls", gh.repository),
    };
    let method = if intent.previous.is_some() {
        "PATCH"
    } else {
        "POST"
    };
    let args = [
        "api",
        "--hostname",
        gh.host.as_str(),
        "--method",
        method,
        "-H",
        TASK_PR_API_VERSION,
        "--input",
        "-",
        path.as_str(),
    ];
    let command = build_task_gh_command(gh, &args, workspace)?;
    let outcome = run_integration_process_with_input(
        command,
        serde_json::to_vec(&payload)
            .map_err(|_| Error::new(ErrorCode::Invalid, "PR payload cannot be encoded"))?,
        TASK_PR_TIMEOUT,
        Arc::clone(policy),
        cancellation,
        lease,
    )
    .await;
    match outcome {
        ProcessOutcome::Completed(capture)
            if capture.status.success() && capture.stdout_complete =>
        {
            Ok(())
        }
        _ => Err(Error::new(
            ErrorCode::Unavailable,
            "GitHub PR mutation failed",
        )),
    }
}

fn task_pr_body(marker: &str, digest: &str, description: &str) -> String {
    let marker = format!("<!-- swarm-pr:{marker}:{digest} -->");
    if description.is_empty() {
        marker
    } else {
        format!("{marker}\n\n{description}")
    }
}

fn task_pr_text_digest(title: &str, body: &str) -> String {
    sha256_hex(format!("{title}\n\n{body}").as_bytes())
}

fn task_pr_receipt(row: &Value, repository_id: u64) -> Result<Option<eliot_store::TaskPrReceipt>> {
    let Some(head) = row.get("head") else {
        return Ok(None);
    };
    let Some(base) = row.get("base") else {
        return Ok(None);
    };
    let Some(head_repo) = head.get("repo") else {
        return Ok(None);
    };
    let Some(base_repo) = base.get("repo") else {
        return Ok(None);
    };
    if head_repo.get("id").and_then(Value::as_u64) != Some(repository_id)
        || base_repo.get("id").and_then(Value::as_u64) != Some(repository_id)
    {
        return Ok(None);
    }
    let (Some(id), Some(number), Some(head_ref), Some(head_oid), Some(base_ref)) = (
        row.get("id").and_then(Value::as_u64),
        row.get("number").and_then(Value::as_u64),
        head.get("ref").and_then(Value::as_str),
        head.get("sha").and_then(Value::as_str),
        base.get("ref").and_then(Value::as_str),
    ) else {
        return Ok(None);
    };
    if id == 0 || number == 0 {
        return Ok(None);
    }
    let Some((operation_marker, candidate_digest)) = task_pr_marker(row)? else {
        return Ok(None);
    };
    Ok(Some(eliot_store::TaskPrReceipt {
        repository_id,
        id,
        number,
        head_ref: head_ref.to_owned(),
        head_oid: head_oid.to_owned(),
        base_ref: base_ref.to_owned(),
        operation_marker: operation_marker.to_owned(),
        candidate_digest: candidate_digest.to_owned(),
        text_digest: None,
    }))
}

fn task_pr_marker(row: &Value) -> Result<Option<(&str, &str)>> {
    let Some(body) = row.get("body").and_then(Value::as_str) else {
        return Ok(None);
    };
    let markers: Vec<_> = body
        .lines()
        .filter(|line| line.starts_with("<!-- swarm-pr:"))
        .collect();
    if markers.is_empty() {
        return Ok(None);
    }
    if markers.len() != 1 || !markers[0].ends_with(" -->") {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR marker is duplicated or malformed",
        ));
    }
    let marker = markers[0];
    let inner = marker
        .strip_prefix("<!-- swarm-pr:")
        .and_then(|s| s.strip_suffix(" -->"))
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "GitHub PR marker is malformed"))?;
    let (operation_marker, candidate_digest) = inner
        .split_once(':')
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "GitHub PR marker is malformed"))?;
    if operation_marker.is_empty() || candidate_digest.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub PR marker is empty",
        ));
    }
    Ok(Some((operation_marker, candidate_digest)))
}

fn validate_github_paths(gh: &ProjectGitHubCliView) -> Result<()> {
    for (path, is_dir) in [
        (Path::new(&gh.program), false),
        (Path::new(&gh.config_dir), true),
    ] {
        let metadata = fs::symlink_metadata(path).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "configured GitHub CLI path is unavailable",
            )
        })?;
        if metadata.file_type().is_symlink()
            || crate::platform::is_reparse_point(&metadata)
            || metadata.is_dir() != is_dir
            || (!is_dir && !metadata.is_file())
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "configured GitHub CLI path is not an approved file or directory",
            ));
        }
    }
    let canonical_program = fs::canonicalize(&gh.program).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "configured GitHub CLI is unavailable",
        )
    })?;
    let canonical_config = fs::canonicalize(&gh.config_dir).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "configured GitHub auth directory is unavailable",
        )
    })?;
    if !canonical_program.is_absolute() || !canonical_config.is_absolute() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "configured GitHub CLI paths are not canonical absolute paths",
        ));
    }
    Ok(())
}

async fn task_gh_json(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    stdin: Vec<u8>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<Value> {
    let outcome =
        task_gh_process(gh, args, stdin, workspace, policy, timeout, cancellation).await?;
    let ProcessOutcome::Completed(capture) = outcome else {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "GitHub API readback failed",
        ));
    };
    if !capture.status.success() || !capture.stdout_complete {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "GitHub API readback failed",
        ));
    }
    serde_json::from_slice(&capture.stdout).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "GitHub API response is malformed",
        )
    })
}

async fn task_gh_process(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    stdin: Vec<u8>,
    workspace: &str,
    policy: &Arc<SecretPolicy>,
    timeout: Duration,
    cancellation: watch::Receiver<bool>,
) -> Result<ProcessOutcome> {
    let command = build_task_gh_command(gh, args, workspace)?;
    Ok(run_owned_process(command, stdin, timeout, Arc::clone(policy), cancellation).await)
}

#[expect(
    clippy::disallowed_types,
    reason = "The Task Forge runner freezes the same noninteractive credential environment for reads and leased sends."
)]
fn build_task_gh_command(
    gh: &ProjectGitHubCliView,
    args: &[&str],
    workspace: &str,
) -> Result<Command> {
    let mut command = build_gh_command(gh, args, workspace)?;
    for variable in [
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
    ] {
        command.env_remove(variable);
    }
    Ok(command)
}

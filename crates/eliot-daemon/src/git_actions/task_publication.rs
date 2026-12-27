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
    LocalProcessEnvironment, ProcessFailure, ProcessOutcome, TASK_BASE_ENV, local_process_command,
    run_check_process, run_integration_process_with_input,
};
use eliot_core::{
    SecretPolicy,
    api::{ProjectGitHubCliView, TaskDefinition, TaskPublicationMode, inference::sha256_hex},
};
use eliot_store::{
    IntegrationPhase, IntegrationRebuildInput, TaskIntegrationStep, TaskPublicationCandidate,
    TaskPublicationText,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, LazyLock},
};

const MAIN: &str = "refs/heads/main";
#[cfg(any(windows, target_os = "linux"))]
const CHECK_CARGO_TARGET_CAP: u64 = 24 * 1024 * 1024 * 1024;
const PUBLIC_GOAL_MAX_BYTES: usize = 280;
const PUBLIC_TITLE_MAX_CHARS: usize = 72;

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
    .map(|value| value.to_lowercase())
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

/// First sentence of the accepted goal for the squash subject and PR title.
/// Control characters and newlines are removed. A pure function of the goal,
/// so retrying the same operation reproduces the same title instead of
/// a second commit. The caller neutralizes closing references, cuts the
/// result at a word boundary to [`PUBLIC_TITLE_MAX_CHARS`] characters,
/// then screens it before publishing.
fn goal_title(goal: &str) -> String {
    let collapsed: String = goal
        .chars()
        .map(|c| {
            if c.is_control() || is_bidi_control(c) {
                ' '
            } else {
                c
            }
        })
        .collect();
    let collapsed = collapsed.split_whitespace().collect::<Vec<_>>().join(" ");
    let collapsed = collapsed.trim_start_matches(['#', '-', '*', ' ']);
    let sentence = first_sentence(collapsed);
    sentence.trim().trim_end_matches(['.', '!', '?']).to_owned()
}

/// First sentence of the goal with original characters preserved, for the
/// pre-normalization screen: line breaks are folded to spaces, but controls
/// and bidirectional marks are kept so `public_prose` can refuse them
/// instead of watching them laundered into spaces.
fn raw_goal_sentence(goal: &str) -> String {
    let folded = goal.lines().collect::<Vec<_>>().join(" ");
    let folded = folded.trim_start_matches(['#', '-', '*', ' ']);
    let sentence = first_sentence(folded);
    sentence.trim().trim_end_matches(['.', '!', '?']).to_owned()
}

fn first_sentence(text: &str) -> &str {
    let mut end = text.len();
    for (index, c) in text.char_indices() {
        if matches!(c, '.' | '!' | '?')
            && text[index + c.len_utf8()..]
                .chars()
                .next()
                .is_none_or(|next| next.is_whitespace())
        {
            end = index;
            break;
        }
    }
    text[..end].trim_end()
}

fn truncate_words(text: &str, max_chars: usize) -> Option<String> {
    if text.chars().count() <= max_chars {
        return Some(text.to_owned());
    }
    let truncated: String = text.chars().take(max_chars).collect();
    // A cut right before a space already ends at a word boundary: keep the
    // complete word. Otherwise cut back to the previous space; when no
    // whole word fits there is no title to return.
    if text.chars().nth(max_chars).is_none_or(|next| next == ' ') {
        let trimmed = truncated.trim_end();
        return (!trimmed.is_empty()).then(|| trimmed.to_owned());
    }
    match truncated.rfind(' ') {
        Some(index) => {
            let cut = truncated[..index].trim_end();
            (!cut.is_empty()).then(|| cut.to_owned())
        }
        None => None,
    }
}

fn publication_text(
    definition: &TaskDefinition,
    done: Option<&str>,
    checks: &[String],
    paths: &[String],
    policy: &SecretPolicy,
    task: &str,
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
    // Neutralize closing references before the word-boundary cut so the
    // published subject never exceeds the limit. Screen the original first
    // sentence before normalization so controls and bidi marks cannot be
    // laundered into spaces, then screen the full neutralized sentence so
    // a private tail cannot be truncated away to pass. A sentence the
    // screen refuses, or with no whole word inside the limit, becomes
    // `Swarm Task <task id>` instead of failing or stopping a train.
    let raw = raw_goal_sentence(&definition.goal);
    let sentence = goal_title(&definition.goal);
    let neutralized = CLOSING_REFERENCE.replace_all(&sentence, "Refs $1");
    let title = public_prose(&raw, &local_identity, policy)
        .and_then(|_| public_prose(&neutralized, &local_identity, policy))
        .and_then(|screened| truncate_words(&screened, PUBLIC_TITLE_MAX_CHARS))
        .and_then(|short| public_prose(&short, &local_identity, policy))
        .unwrap_or_else(|| format!("Swarm Task {task}"));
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
    // Joining screened lines can form a closing reference across a line break.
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

// A manager can supply the entire child definition. Freezing it proves the
// revision, not approval to close an issue. Export only numeric references.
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
    fn numbers(text: &str) -> impl Iterator<Item = u64> + '_ {
        ISSUE.captures_iter(text).filter_map(|m| {
            let number = m.get(1)?;
            // A redacted suffix must not turn a longer number into a different issue.
            if text[number.end()..].starts_with("[REDACTED]") {
                return None;
            }
            number.as_str().parse().ok()
        })
    }
    let mut references: BTreeSet<_> = numbers(result).collect();
    for text in [&definition.goal, &definition.source_request]
        .into_iter()
        .chain(&definition.criteria)
        .chain(&definition.constraints)
    {
        references.extend(numbers(&policy.redact_text(text)));
    }
    for number in numbers(description) {
        references.remove(&number);
    }
    for number in references {
        description.push_str(&format!("\n\nRefs #{number}"));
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
            // Absolute paths, addresses and private DNS suffixes.
            r"(?i)(?:^|[^\w./-])[/\\]\S|[a-z]:[/\\]|",
            r"[\w.+-]+@[\w.-]+|\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b|",
            r"\b[\w.-]+\.(?:local|localdomain|lan|internal|corp)\b|",
            r"\b(?:host|hostname|machine|desktop|laptop|workstation|",
            r"account|username|user|tenant|customer|server)[_-][a-z0-9]|",
            r"\b(?:host|hostname|machine|account|username|user|tenant|customer|server)\s*(?::|\bnamed\b)|",
            r"\b(?:on|as|under|for|from)\s+(?:the\s+)?",
            r"(?:host|machine|account|user|tenant|customer|server)\s+",
        ))
        .expect("fixed publication privacy pattern")
    });
    if text.trim_start().starts_with("<!-- swarm-pr:")
        || !text.chars().any(|c| c.is_alphabetic())
        || text.chars().any(|c| c.is_control() || is_bidi_control(c))
        || PRIVATE_SHAPE.is_match(text)
        || policy.contains_native_secret(text)
    {
        return None;
    }
    let lower = text.to_lowercase();
    let separator = |c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_');
    let has_local_identity = local_identity.iter().any(|id| {
        (id.contains(separator) && lower.contains(id)) || lower.split(separator).any(|w| w == id)
    });
    (!has_local_identity).then(|| text.split_whitespace().collect::<Vec<_>>().join(" "))
}

fn publication_trailers(step: &TaskIntegrationStep) -> String {
    let author = &step.candidate.author;
    format!("Swarm-Task: {}\nSwarm-Gen: {}", author.task, author.r#gen)
}

mod stack;
pub(crate) use stack::Merge;

mod check_cache;
#[cfg(any(windows, target_os = "linux"))]
pub(crate) use check_cache::CheckCargoTargets;
pub(crate) use check_cache::{
    check_cargo_target, cleanup, cleanup_check_checkout, maintain_check_cargo_target,
    prepare_check_cargo_target,
};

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
    let endpoint = registration
        .require_task_publication_origin()
        .map_err(|error| error.with_where("publication.target.configuration"))?;
    let git = registration.git.as_ref().ok_or_else(missing_target)?;
    let publication = git.publication.as_ref().ok_or_else(missing_target)?;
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
        legacy_timeout_ms: (),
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
    registration.approved_publication_origin()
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
        .workspace_command(root, &["check-ref-format", &full_ref], None)
        .await?;
    if valid_ref.code != 0 {
        return Err(not_allowed("Cloud result branch or OID is invalid"));
    }
    // Each observation owns its private view, so an earlier attempt cannot
    // satisfy or interfere with this fetch.
    let id = Ulid::generate().to_string();
    // Keep the frozen policy binding on main. Hardened repository policy is
    // main-only, while the private transport may fetch the exact agent
    // branch with the same repository-scoped read credential.
    let frozen = freeze_origin(registration, expected_oid).await?;
    frozen.validate()?;
    let git = match PublicationGit::open_transport(root, &id, &frozen, shutdown, false).await {
        Ok(git) => git,
        Err(error) => {
            if error.code != ErrorCode::Unknown {
                cleanup(root, &id);
            }
            return Err(error);
        }
    };
    let (tip, quiescent) = git.fetch_ref_tip_with_quiescence(&full_ref).await;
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
    // The Workspace base comes from the private transport's FETCH_HEAD.
    let transport = freeze_origin(registration, local_oid).await?;
    let id = Ulid::generate().to_string();
    let git = match PublicationGit::open_transport(root, &id, &transport, shutdown, false).await {
        Ok(git) => git,
        Err(error) => {
            if error.code != ErrorCode::Unknown {
                cleanup(root, &id);
            }
            return Err(error);
        }
    };
    let (tip, quiescent) = git.fetch_ref_tip_with_quiescence(MAIN).await;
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
    AlreadyPresent,
    AccessDenied,
    Unsettled,
    Other,
}

// Use only the exact porcelain record for the single requested refspec.
// The caller checks complete, quiescent output from a non-interrupted child.
fn exact_unsent_push_reply(
    exit_code: Option<i32>,
    stdout: &[u8],
    refspec: &str,
) -> Option<PushReply> {
    std::str::from_utf8(stdout).ok()?.lines().find_map(|line| {
        let mut fields = line.split('\t');
        let status = fields.next()?;
        if fields.next() != Some(refspec) {
            return None;
        }
        match (exit_code, status, fields.next()?, fields.next()) {
            (
                Some(1),
                "!",
                "[rejected] (stale info)" | "[remote rejected] (incorrect old value provided)",
                None,
            ) => Some(PushReply::LeaseLost),
            (Some(0), "=", "[up to date]", None) => Some(PushReply::AlreadyPresent),
            _ => None,
        }
    })
}

impl PublicationGit {
    /// Read the exact historical PR head using the Manager approved now.
    /// The proof keeps the original sender binding for Store settlement.
    pub(crate) async fn finished_pr_branch_tip(
        root: &Path,
        id: &str,
        proof: &eliot_store::FinishedTaskPrReadback,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Option<String>> {
        let mut read = proof.transport.clone();
        if read.credential_helper.is_some() {
            read.credential_helper = Some(
                resolve_publication_helper(&read.canonical_checkout, &read.common_dir)
                    .await
                    .map_err(|error| error.with_where("publication.target.helper"))?,
            );
        }
        let git = Self::open_cleanup(root, id, &read, shutdown).await?;
        let head = format!("refs/heads/{}", proof.receipt.head_ref);
        git.branch_tip(&head).await
    }

    pub(crate) async fn open_cleanup(
        root: &Path,
        id: &str,
        frozen: &FrozenGitFetch,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        Self::open_transport(root, id, frozen, shutdown, false).await
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) async fn open_checkpoint(
        root: &Path,
        step: &eliot_store::TaskCheckpointStep,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        if step.transport.source_ref != MAIN
            || step.transport.advertised_oid != step.input.workspace.comparison_base
            || step.transport.hardened.is_some()
        {
            return Err(not_allowed(
                "Checkpoint transport differs from its admitted Project",
            ));
        }
        Self::open_transport(
            root,
            &step.input.scope.op_id,
            &step.transport,
            shutdown,
            false,
        )
        .await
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
        Self::open_transport(root, &step.id, frozen, shutdown, existing_only).await
    }

    async fn open_transport(
        root: &Path,
        id: &str,
        frozen: &FrozenGitFetch,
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
            ensure_transport_view(root, id, &git, &repo, frozen, shutdown.clone()).await?;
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
        let text = publication_text(
            definition,
            done,
            checks,
            &paths,
            policy,
            &step.candidate.author.task,
        );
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

    /// A checkpoint publishes the objects of every newly reachable commit,
    /// not just the final tree. Check paths from the complete exact range.
    pub(crate) async fn checkpoint_history_paths(
        &self,
        base: &str,
        tip: &str,
    ) -> Result<Vec<String>> {
        if !self.ancestor(base, tip).await? {
            return Err(not_allowed(
                "Checkpoint tip does not descend from its admitted range",
            ));
        }
        let range = format!("{base}..{tip}");
        let output = self
            .require_success(&[
                "log",
                "--format=",
                "--no-notes",
                "--no-show-signature",
                "--full-history",
                "--diff-merges=separate",
                "--name-only",
                "-z",
                "--no-renames",
                "--no-ext-diff",
                "--no-textconv",
                &range,
                "--",
            ])
            .await?;
        if output.is_empty() {
            return Ok(Vec::new());
        }
        let paths = std::str::from_utf8(&output)
            .map_err(|_| not_allowed("Checkpoint paths are not valid UTF-8"))?;
        let paths = paths
            .strip_suffix('\0')
            .ok_or_else(|| unavailable("Checkpoint path listing is incomplete"))?;
        let mut paths: Vec<String> = paths
            .split('\0')
            .filter(|path| !path.is_empty())
            .map(str::to_owned)
            .collect();
        paths.sort_unstable();
        paths.dedup();
        Ok(paths)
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

    #[cfg(windows)]
    pub(crate) async fn open_prepared_check(
        job: &Path,
        repository: (&str, &str),
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        validate_private_root(job)?;
        let view = job.join("checkout");
        ensure_no_reparse_path(&view)?;
        let dir = view.join(".git");
        ensure_no_reparse_path(&dir)?;
        let repo = repository_binding(repository.0, repository.1).await?;
        let mut process = git_process_context(
            &GitProbe::new()?,
            &repo,
            &transport_environment(job),
            None,
            "file",
            None,
        )
        .await?;
        process.binding = Some(GitProcessBinding {
            git_dir: dir.clone(),
            common_dir: dir,
            work_tree: Some(view.clone()),
            object_directory: None,
        });
        Ok(Self {
            view,
            shutdown,
            process,
        })
    }

    #[cfg(windows)]
    pub(crate) fn check_directory(root: &Path, job_id: &str) -> Result<PathBuf> {
        private_view_path(root, job_id)
    }

    pub(crate) fn check_process_environment(
        root: &Path,
        job_id: &str,
        cargo_target: Option<&Path>,
        base: &str,
    ) -> Result<(LocalProcessEnvironment, String)> {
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
        environment.set(TASK_BASE_ENV, base);

        // Compare independent launches by the roles of paths we generated, not their
        // job IDs. The exact environment still owns process and recovery binding.
        let mut diagnostic = environment.clone();
        diagnostic.set("GIT_CONFIG_GLOBAL", "<check-job-git-config>");
        for name in ["TEMP", "TMP", "TMPDIR"] {
            diagnostic.set(name, "<check-job-temporary>");
        }
        if cargo_target.is_none() {
            diagnostic.set("CARGO_TARGET_DIR", "<check-job-cargo-target>");
            diagnostic.set("CARGO_BUILD_BUILD_DIR", "<check-job-cargo-target>");
        }
        Ok((environment, diagnostic.digest()))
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
        let diff = match self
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
            .await
        {
            Ok(diff) => diff,
            // Patch IDs only permit carrying a review. An incomplete diff
            // cannot prove equivalence, so use the ordinary recheck path.
            Err(error)
                if error.code == ErrorCode::OutputTooLarge
                    && error.failure_where.as_deref() == Some("git.stdout") =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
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
        self.verify_candidate_input(&step.candidate).await
    }

    async fn verify_candidate_input(&self, candidate: &TaskPublicationCandidate) -> Result<()> {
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

    async fn commit_parent_oid(&self, commit: &str) -> Result<Option<String>> {
        let output = self
            .require_success(&["rev-list", "--parents", "-n", "1", commit])
            .await?;
        let line = one_line(&output)?;
        let mut fields = line.split_ascii_whitespace();
        if fields.next() != Some(commit) {
            return Err(unavailable("Git returned an unexpected rebuilt commit"));
        }
        let parent = fields.next().map(str::to_owned);
        if fields.next().is_some() || parent.as_ref().is_some_and(|oid| !is_git_oid(oid)) {
            return Err(unavailable("Git returned invalid rebuilt commit parents"));
        }
        Ok(parent)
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

    pub(crate) async fn remote_tip(&self, full_ref: &str) -> Result<Option<String>> {
        let output = self
            .require_success(&["ls-remote", "--heads", "--refs", PRIVATE_REMOTE, full_ref])
            .await?;
        parse_remote_ref(&output, full_ref)
    }

    pub(crate) async fn qualify_target(&self) -> Result<String> {
        self.tip().await.map_err(origin_read_error)?.ok_or_else(|| {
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
        self.fetch_ref_tip_with_quiescence(MAIN)
            .await
            .0
            .map_err(origin_read_error)
    }

    async fn fetch_ref_tip(&self, full_ref: &str) -> Result<String> {
        validate_publication_branch_ref(full_ref)?;
        self.fetch_ref_tip_with_quiescence(full_ref).await.0
    }

    async fn fetch_ref_tip_with_quiescence(&self, full_ref: &str) -> (Result<String>, bool) {
        // `GIT_DIR` and `GIT_COMMON_DIR` bind both fetch and readback to this
        // transport's private view, never to the registered checkout's Git dir.
        // A successful fetch replaces this view's FETCH_HEAD before it is read.
        let fetched = self
            .run(&[
                "fetch",
                "--quiet",
                "--no-tags",
                "--no-recurse-submodules",
                PRIVATE_REMOTE,
                full_ref,
            ])
            .await;
        let quiescent = fetched.as_ref().is_ok_and(|result| result.quiescent);
        let tip = fetched.and_then(successful).and_then(|_| {
            let path = self.view.join("FETCH_HEAD");
            let line = one_line(&read_private_file(&path, eliot_core::MAX_STDERR_BYTES)?)?;
            line.split_once('\t')
                .map(|(oid, _)| oid)
                .filter(|oid| is_git_oid(oid))
                .map(str::to_owned)
                .ok_or_else(|| unavailable("Invalid private Git fetch readback"))
        });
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
        scope: Option<&eliot_core::CommandScope>,
        full_ref: &str,
        expected: &str,
        lease: IntegrationLease,
        policy: Arc<SecretPolicy>,
    ) -> Result<PushReply> {
        // Only cleanup can retire a journaled pre-generation publication.
        if let Some(scope) = scope {
            if full_ref != format!("refs/heads/swarm/{}", scope.task) {
                validate_publication_branch_ref_for_task(scope, full_ref)?;
            } else {
                validate_publication_branch_ref(full_ref)?;
            }
        } else if self.process.hardened.is_some()
            || !full_ref
                .strip_prefix("refs/heads/")
                .is_some_and(valid_cleanup_branch)
        {
            return Err(not_allowed("Remote branch ownership is not established"));
        }
        if !is_git_oid(expected) {
            return Err(not_allowed(
                "Branch deletion requires its frozen Git object ID",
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
        Ok(if !result.quiescent {
            PushReply::Unsettled
        } else if let Some(reply) = (!result.interrupted)
            .then(|| exact_unsent_push_reply(result.exit_code, &result.stdout, &refspec))
            .flatten()
        {
            reply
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
        let args: Vec<_> = args.iter().copied().map(OsString::from).collect();
        run_transport_command(&self.process, &self.view, &args, self.shutdown.clone()).await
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

fn origin_read_error(error: Error) -> Error {
    if error.code == ErrorCode::Unavailable {
        error.with_where("publication.origin.read")
    } else {
        error
    }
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

#[expect(
    clippy::disallowed_types,
    reason = "The publication port transfers its frozen Git command to the integration process owner."
)]
pub(super) async fn run_sender(
    command: Command,
    policy: Arc<SecretPolicy>,
    shutdown: watch::Receiver<bool>,
    lease: IntegrationLease,
) -> Result<ProcessResult> {
    let outcome =
        run_integration_process_with_input(command, Vec::new(), policy, shutdown, lease).await;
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

const TASK_PR_API_VERSION: &str = "X-GitHub-Api-Version: 2026-03-10";

pub(crate) enum TaskPrRead {
    Adopt(eliot_store::TaskPrReceipt),
    Match(eliot_store::TaskPrReceipt),
    Absent,
    Prior,
    Conflict,
}

#[cfg(test)]
#[test]
fn check_diagnosis_distinguishes_real_environment_changes_not_job_paths() {
    let root = std::env::temp_dir();
    let first = ulid::Ulid::from(1_u128).to_string();
    let second = ulid::Ulid::from(2_u128).to_string();
    let (launch_a, diagnosis_a) =
        PublicationGit::check_process_environment(&root, &first, None, "base").unwrap();
    let (launch_b, diagnosis_b) =
        PublicationGit::check_process_environment(&root, &second, None, "base").unwrap();
    assert_ne!(launch_a.digest(), launch_b.digest());
    assert_eq!(diagnosis_a, diagnosis_b);

    let (_, different_base) =
        PublicationGit::check_process_environment(&root, &second, None, "new-base").unwrap();
    assert_ne!(diagnosis_a, different_base);
    let target = root.join("shared-check-target");
    let (_, shared_a) =
        PublicationGit::check_process_environment(&root, &first, Some(&target), "base").unwrap();
    let (_, shared_b) =
        PublicationGit::check_process_environment(&root, &second, Some(&target), "base").unwrap();
    assert_eq!(shared_a, shared_b);
    assert_ne!(diagnosis_a, shared_b);
    let alternate = root.join("another-shared-check-target");
    let (_, different_cargo) =
        PublicationGit::check_process_environment(&root, &second, Some(&alternate), "base")
            .unwrap();
    assert_ne!(shared_b, different_cargo);
}

/// Resolve the native repository id through the Owner-selected GitHub CLI.
/// The endpoint check is deliberately performed before any forge effect.
mod forge;
pub(crate) use forge::{
    close_cleanup_pr, read_cleanup_pr, read_task_external_ci, read_task_pr, send_task_pr,
    task_pr_repository, validate_github_paths,
};

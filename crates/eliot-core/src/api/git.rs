//! Typed payloads and pure binding checks for native Git actions.
//!
//! Binding checks compare snapshots supplied by callers. Callers own repository
//! registration, transport construction, process ownership, Store admission,
//! and effect settlement.

use crate::ErrorCode;
use crate::{Error, FrozenSetupFile, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;

pub const MAX_DIFF_TEXT_BYTES: usize = 256 * 1024;
pub const MAX_DIFF_TEXT_FILES: usize = 100;
pub const MAX_DIFF_TEXT_HUNKS: usize = 1_000;

#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "kebab-case")]
pub enum GitDiffSource {
    #[default]
    Uncommitted,
    Branch,
    LastTurn,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentDiffRequest {
    pub id: String,
    #[serde(default)]
    pub generation: Option<i64>,
    #[serde(default)]
    pub source: GitDiffSource,
    #[serde(default)]
    pub path: Option<String>,
}

impl AgentDiffRequest {
    pub fn validate(&self) -> Result<()> {
        crate::parse_agent_id(&self.id)?;
        if self.generation.is_some_and(|generation| generation < 0)
            || self
                .path
                .as_deref()
                .is_some_and(|path| !valid_diff_path(path))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "diff requires a generation and a literal workspace-relative path when supplied",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, response: &AgentDiffResponse) -> Result<()> {
        self.validate()?;
        if response.agent != self.id
            || response.generation < 0
            || self
                .generation
                .is_some_and(|generation| generation != response.generation)
            || response.source != self.source
            || response.path != self.path
            || !is_git_oid(&response.base)
            || !is_git_oid(&response.head)
            || (self.source == GitDiffSource::LastTurn) != response.turn_id.is_some()
            || self.source == GitDiffSource::Uncommitted && response.base != response.head
            || response.files.len() > MAX_DIFF_TEXT_FILES
            || response.files.iter().any(|file| {
                !valid_diff_path(&file.path)
                    || file
                        .original_path
                        .as_deref()
                        .is_some_and(|path| !valid_diff_path(path))
                    || file.hunks > MAX_DIFF_TEXT_HUNKS
                    || file.truncated && !response.truncated
                    || self.path.as_ref().is_some_and(|path| {
                        path != &file.path && file.original_path.as_ref() != Some(path)
                    })
            })
            || response
                .files
                .iter()
                .map(|file| file.text.len())
                .sum::<usize>()
                > MAX_DIFF_TEXT_BYTES
            || response.files.iter().map(|file| file.hunks).sum::<usize>() > MAX_DIFF_TEXT_HUNKS
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "diff reply does not match the requested bounded workspace view",
            ));
        }
        Ok(())
    }
}

pub fn valid_diff_path(path: &str) -> bool {
    path.len() <= super::MAX_PATCH_DIGEST_PATH_BYTES
        && !path.contains(['\\', ':'])
        && !path.chars().any(char::is_control)
        && path
            .split('/')
            .all(|part| !matches!(part, "" | "." | "..") && !part.eq_ignore_ascii_case(".git"))
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDiffResponse {
    pub agent: String,
    pub generation: i64,
    pub source: GitDiffSource,
    pub path: Option<String>,
    pub base: String,
    pub head: String,
    pub turn_id: Option<String>,
    pub files: Vec<GitDiffFile>,
    pub truncated: bool,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitDiffFile {
    pub path: String,
    pub original_path: Option<String>,
    /// Six-digit Git modes, including 000000 for a missing side.
    pub old_mode: String,
    pub new_mode: String,
    pub binary: bool,
    pub hunks: usize,
    pub text: String,
    pub truncated: bool,
}

/// Default for the optional rule-authored fetch timeout.
pub const DEFAULT_GIT_FETCH_TIMEOUT_MS: i64 = 10 * 60 * 1_000;
/// Maximum first line retained as an automated commit subject.
pub const MAX_GIT_PUBLISH_SUBJECT_BYTES: usize = 256;

/// Literal rule input. The Router freezes registration and transport state before
/// admitting a command.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitFetchDefinitionArgs {
    pub repository: String,
    pub remote: String,
    pub source_ref: String,
    pub tracking_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,
}

impl GitFetchDefinitionArgs {
    pub fn validate(&self) -> Result<()> {
        validate_literal(&self.repository, "repository")?;
        validate_literal(&self.remote, "remote")?;
        if self.remote.starts_with('-') || self.remote.chars().any(char::is_whitespace) {
            return Err(invalid("git.fetch remote is not a safe literal name"));
        }
        validate_full_ref(&self.source_ref, "source_ref")?;
        validate_tracking_ref(&self.tracking_ref, "tracking_ref")?;
        if let Some(timeout) = &self.timeout {
            validate_literal(timeout, "timeout")?;
        }
        Ok(())
    }

    /// Build the stable caller payload using the daemon's parsed effective timeout.
    pub fn binding_args(&self, timeout_ms: i64) -> Result<Value> {
        self.validate()?;
        canonical_git_fetch_binding_args(
            &self.repository,
            &self.remote,
            &self.source_ref,
            &self.tracking_ref,
            timeout_ms,
        )
    }
}

/// Frozen nonsecret intent persisted in the ordinary command args before dispatch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenGitFetch {
    pub repository: String,
    pub registration_revision: i64,
    pub canonical_checkout: String,
    pub common_dir: String,
    pub remote: String,
    pub endpoint: String,
    pub source_ref: String,
    pub advertised_oid: String,
    pub tracking_ref: String,
    /// `None` means the tracking ref was absent when the intent was frozen.
    #[serde(deserialize_with = "required_expected_old_oid")]
    pub expected_old_oid: Option<String>,
    pub timeout_ms: i64,
    /// When present, this is the receipt for the explicitly approved manager helper.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_helper: Option<FrozenSetupFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hardened: Option<HardenedGitHubBinding>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HardenedGitHubBinding {
    pub policy: super::agent_views::HardenedGitHubPublication,
    pub cli: super::ProjectGitHubCliView,
}

impl HardenedGitHubBinding {
    pub fn validate(&self) -> Result<()> {
        self.policy.validate()?;
        self.cli.validate()?;
        if self.cli.host != "github.com"
            || self.cli.base_ref != "main"
            || self
                .cli
                .repository
                .split('/')
                .any(|part| matches!(part, "." | ".."))
        {
            return Err(invalid(
                "Hardened publication requires github.com and refs/heads/main",
            ));
        }
        Ok(())
    }
}

impl FrozenGitFetch {
    pub fn validate(&self) -> Result<()> {
        validate_literal(&self.repository, "repository")?;
        validate_literal(&self.remote, "remote")?;
        if self.remote.starts_with('-') || self.remote.chars().any(char::is_whitespace) {
            return Err(invalid("git.fetch remote is not a safe literal name"));
        }
        if self.registration_revision < 0 {
            return Err(invalid(
                "git.fetch registration_revision must be nonnegative",
            ));
        }
        validate_absolute_path(&self.canonical_checkout, "canonical_checkout")?;
        validate_absolute_path(&self.common_dir, "common_dir")?;
        validate_literal(&self.endpoint, "endpoint")?;
        if self.endpoint.starts_with('-') || endpoint_has_userinfo(&self.endpoint) {
            return Err(invalid(
                "git.fetch endpoint cannot be an option or contain URL credentials",
            ));
        }
        validate_full_ref(&self.source_ref, "source_ref")?;
        validate_oid(&self.advertised_oid, "advertised_oid")?;
        validate_tracking_ref(&self.tracking_ref, "tracking_ref")?;
        if let Some(oid) = &self.expected_old_oid {
            validate_oid(oid, "expected_old_oid")?;
        }
        if self.timeout_ms <= 0 {
            return Err(invalid("git.fetch timeout_ms must be positive"));
        }
        if let Some(receipt) = &self.credential_helper {
            validate_setup_file(receipt)?;
        }
        if let Some(hardened) = &self.hardened {
            hardened.validate()?;
            if self.credential_helper.is_some()
                || self.source_ref != "refs/heads/main"
                || !self.endpoint.eq_ignore_ascii_case(&format!(
                    "https://github.com/{}.git",
                    hardened.cli.repository
                ))
            {
                return Err(invalid(
                    "Hardened Git transport requires its exact approved repository, ref and credential source",
                ));
            }
        }
        Ok(())
    }

    /// Project only caller-selected fields; frozen registration and remote
    /// observations remain retained first-admission intent, not the request digest.
    pub fn binding_args(&self) -> Result<Value> {
        self.validate()?;
        canonical_git_fetch_binding_args(
            &self.repository,
            &self.remote,
            &self.source_ref,
            &self.tracking_ref,
            self.timeout_ms,
        )
    }
}

/// Readback after a successful fetch and tracking-ref compare-and-swap.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitFetchOutcome {
    pub tracking_ref: String,
    pub tracking_oid: String,
}

/// Durable receipt emitted only after the exact final project check passed.
/// The event envelope binds this data to one Agent generation and workspace.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectCheckPassed {
    pub project: String,
    pub turn_id: String,
    pub fingerprint: String,
    /// Deadline of the successful attempt. Absent on older receipts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_deadline_ms: Option<i64>,
    /// The first line of the same retained final answer; used verbatim as the
    /// automatic commit subject.
    pub subject: String,
}

impl ProjectCheckPassed {
    pub fn validate(&self) -> Result<()> {
        validate_publish_literal(&self.project, "project", 128)?;
        validate_publish_literal(&self.turn_id, "turn_id", 256)?;
        validate_sha256(&self.fingerprint, "fingerprint")?;
        if self.check_deadline_ms.is_some_and(|deadline| {
            !(super::goals::MIN_GOAL_CHECK_TIMEOUT_MS..=super::goals::MAX_GOAL_CHECK_TIMEOUT_MS)
                .contains(&deadline)
        }) {
            return Err(invalid("publication check deadline is out of bounds"));
        }
        validate_commit_subject(&self.subject)
    }
}

impl GitFetchOutcome {
    pub fn validate(&self) -> Result<()> {
        validate_tracking_ref(&self.tracking_ref, "tracking_ref")?;
        validate_oid(&self.tracking_oid, "tracking_oid")
    }

    /// Prove that the applied readback is the exact frozen fetch target.
    pub fn validate_for(&self, frozen: &FrozenGitFetch) -> Result<()> {
        self.validate()?;
        frozen.validate()?;
        if self.tracking_ref != frozen.tracking_ref || self.tracking_oid != frozen.advertised_oid {
            return Err(invalid(
                "git.fetch readback differs from its frozen tracking target",
            ));
        }
        Ok(())
    }
}

fn validate_literal(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.contains("${") || value.chars().any(char::is_control) {
        return Err(invalid(format!(
            "git.fetch {field} must be nonempty literal text without control characters"
        )));
    }
    Ok(())
}

fn canonical_git_fetch_binding_args(
    repository: &str,
    remote: &str,
    source_ref: &str,
    tracking_ref: &str,
    timeout_ms: i64,
) -> Result<Value> {
    if timeout_ms <= 0 {
        return Err(invalid("git.fetch timeout_ms must be positive"));
    }
    let args = GitFetchDefinitionArgs {
        repository: repository.to_owned(),
        remote: remote.to_owned(),
        source_ref: source_ref.to_owned(),
        tracking_ref: tracking_ref.to_owned(),
        timeout: Some(format!("{timeout_ms}ms")),
    };
    args.validate()?;
    serde_json::to_value(args).map_err(|_| invalid("git.fetch binding args cannot be encoded"))
}

fn validate_absolute_path(value: &str, field: &str) -> Result<()> {
    validate_literal(value, field)?;
    if !Path::new(value).is_absolute() {
        return Err(invalid(format!("git.fetch {field} must be absolute")));
    }
    Ok(())
}

fn validate_full_ref(value: &str, field: &str) -> Result<()> {
    validate_literal(value, field)?;
    let invalid_character = value
        .chars()
        .any(|character| matches!(character, '~' | '^' | ':' | '?' | '*' | '[' | '\\'));
    if !value.starts_with("refs/")
        || value.ends_with('/')
        || value.ends_with('.')
        || value.contains("//")
        || value.contains("..")
        || value.contains("@{")
        || invalid_character
        || value.bytes().any(|byte| byte <= b' ' || byte == 0x7f)
        || value.split('/').any(|component| {
            component.is_empty() || component.starts_with('.') || component.ends_with(".lock")
        })
    {
        return Err(invalid(format!(
            "git.fetch {field} must be a full valid Git ref"
        )));
    }
    Ok(())
}

fn validate_tracking_ref(value: &str, field: &str) -> Result<()> {
    if !value
        .strip_prefix("refs/remotes/")
        .is_some_and(|suffix| !suffix.is_empty())
    {
        return Err(invalid(format!(
            "git.fetch {field} must be under refs/remotes/"
        )));
    }
    validate_full_ref(value, field)
}

fn validate_oid(value: &str, field: &str) -> Result<()> {
    if !is_git_oid(value) {
        return Err(invalid(format!(
            "git.fetch {field} must be an exact Git object ID"
        )));
    }
    Ok(())
}

/// Whether `value` is an exact Git object ID: 40 hex characters (SHA-1) or
/// 64 (SHA-256 repositories).
pub fn is_git_oid(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn validate_setup_file(file: &FrozenSetupFile) -> Result<()> {
    validate_absolute_path(&file.canonical_path, "credential helper receipt path")?;
    if file.sha256.len() != 64 || !file.sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid("git.fetch credential helper receipt is malformed"));
    }
    Ok(())
}

fn endpoint_has_userinfo(endpoint: &str) -> bool {
    if let Some((_, rest)) = endpoint.split_once("://") {
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        return authority.contains('@');
    }
    endpoint
        .split(['/', '\\'])
        .next()
        .is_some_and(|authority| authority.contains('@'))
}

fn validate_publish_literal(value: &str, field: &str, max_bytes: usize) -> Result<()> {
    if value.trim().is_empty()
        || value.len() > max_bytes
        || value.contains("${")
        || value.chars().any(char::is_control)
    {
        return Err(invalid(format!(
            "git.publish {field} is not bounded literal text"
        )));
    }
    Ok(())
}

fn validate_commit_subject(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || value.trim() != value
        || value.len() > MAX_GIT_PUBLISH_SUBJECT_BYTES
        || value
            .chars()
            .any(|character| matches!(character, '\r' | '\n'))
        || value.chars().any(char::is_control)
    {
        return Err(invalid(
            "git.publish subject is not a bounded first answer line",
        ));
    }
    Ok(())
}

pub fn validate_git_publish_subject(value: &str) -> Result<()> {
    validate_commit_subject(value)
}

fn validate_sha256(value: &str, field: &str) -> Result<()> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid(format!(
            "git.publish {field} must be a SHA-256 digest"
        )));
    }
    Ok(())
}

fn required_expected_old_oid<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let oid = Option::<String>::deserialize(deserializer)?;
    if let Some(oid) = &oid {
        validate_oid(oid, "expected_old_oid").map_err(serde::de::Error::custom)?;
    }
    Ok(oid)
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::Invalid, message)
}

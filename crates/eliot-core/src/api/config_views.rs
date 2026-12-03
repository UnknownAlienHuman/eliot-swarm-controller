//! Owner configuration reads and the profile-section save, plus the
//! automation rule list.
//!
//! `profile.list` is a sanitized summary for launch pickers: names, harness,
//! model/effort, authority and route names, never values of secrets or
//! environment. `settings.read` and `settings.save` are the owner paths that
//! carry `[profiles.*]` source, alongside the other settings sections; a save
//! is accepted only after the daemon's own parser and launch resolution accept
//! the result, guarded by the file revision the editor started from.
//! `rule.list` pages the
//! stored rule states with their canonical definitions and timer states.

use crate::ErrorCode;
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value};
use std::path::Path;

use super::{RuleStateView, TimerStateView};
use crate::{Error, Result, is_lowercase_hex};

/// `[desktop] window` bounds: the client size in DIPs and the outer
/// top-left in physical screen pixels. The minimum is also the smallest
/// client size the desktop window can be resized to.
pub const DESKTOP_WINDOW_MIN: (u32, u32) = (640, 480);
const DESKTOP_WINDOW_MAX_SIZE: u32 = 32_768;
const DESKTOP_WINDOW_MAX_COORDINATE: u32 = 32_768;

/// Whether a `[desktop] window` is within bounds: a size from 640 by 480 to
/// 32768 by 32768, coordinates within +-32768. The desktop applies the same
/// check when it reads the file before its window exists.
pub fn desktop_window_in_bounds(width: u32, height: u32, x: Option<i32>, y: Option<i32>) -> bool {
    let size = |value: u32, min: u32| (min..=DESKTOP_WINDOW_MAX_SIZE).contains(&value);
    let coordinate = |value: Option<i32>| {
        value.is_none_or(|value| value.unsigned_abs() <= DESKTOP_WINDOW_MAX_COORDINATE)
    };
    size(width, DESKTOP_WINDOW_MIN.0)
        && size(height, DESKTOP_WINDOW_MIN.1)
        && coordinate(x)
        && coordinate(y)
}

pub fn validate_absolute_setting_path(path: &str) -> std::result::Result<(), &'static str> {
    if path.len() > 4096 {
        return Err("exceeds 4096 bytes");
    }
    if path.chars().any(char::is_control) {
        return Err("contains a control character");
    }
    if !Path::new(path).is_absolute() {
        return Err("must be an absolute path");
    }
    Ok(())
}

pub fn default_attention_suspicion_secs() -> i64 {
    15 * 60
}

pub fn config_error_at(
    source: &str,
    offset: usize,
    key: &str,
    class: &str,
    code: ErrorCode,
) -> Error {
    Error::new(
        code,
        format!("{}: {key}: {class}", source_location(source, Some(offset))),
    )
}
pub fn source_location(source: &str, offset: Option<usize>) -> String {
    let Some(offset) = offset else {
        return "config.toml:unknown location".to_owned();
    };
    let prefix = source.get(..offset.min(source.len())).unwrap_or("");
    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
    let column = prefix.rsplit('\n').next().unwrap_or("").chars().count() + 1;
    format!("config.toml:{line}:{column}")
}
const MAX_PROJECT_CHECK_ROUNDS: i64 = 16;
const DEFAULT_PROJECT_CHECK_ROUNDS: i64 = 3;

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProjectPolicyConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check: Option<ProjectPolicyCheck>,
    pub budget: ProjectPolicyBudget,
    pub scope: Vec<String>,
    pub check_inputs: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectPolicyCheck {
    pub argv: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "project_policy_false")]
    pub check_timeout_retry_safe: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_turn_end: Option<bool>,
}

impl ProjectPolicyCheck {
    /// Project checks outside a Goal round use the fixed default.
    pub fn fixed_deadline_ms(&self) -> i64 {
        self.deadline_ms
            .unwrap_or(super::DEFAULT_GOAL_CHECK_TIMEOUT_MS)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectPolicyBudget {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<i64>,
    #[serde(default = "default_max_audits")]
    pub max_audits: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cost: Option<super::GoalCostLimit>,
}

fn default_max_audits() -> i64 {
    2
}

impl Default for ProjectPolicyBudget {
    fn default() -> Self {
        Self {
            max_rounds: None,
            max_audits: default_max_audits(),
            max_cost: None,
        }
    }
}

impl ProjectPolicyBudget {
    pub const fn effective_max_audits(&self) -> i64 {
        self.max_audits
    }
}

/// The settings boundary also accepts the former top-level #879 fields so it
/// can migrate them into the canonical policy before saving the section.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
struct ProjectPolicySettingsInput {
    policy: Option<ProjectPolicyConfig>,
    check: Vec<String>,
    check_at_turn_end: bool,
    max_rounds: Option<i64>,
}

fn project_policy_false(value: &bool) -> bool {
    !value
}

/// Normalize the canonical policy and the legacy #879 project fields into
/// one typed value. When both forms are present, canonical policy fields win.
pub fn normalize_project_policy(
    id: &str,
    policy: Option<ProjectPolicyConfig>,
    legacy_check: &[String],
    legacy_at_turn_end: bool,
    legacy_max_rounds: Option<i64>,
    source: &str,
    offset: usize,
) -> Result<Option<ProjectPolicyConfig>> {
    let has_legacy = !legacy_check.is_empty() || legacy_at_turn_end || legacy_max_rounds.is_some();
    if policy.is_none() && !has_legacy {
        return Ok(None);
    }

    let policy = policy.unwrap_or_default();
    let legacy_check_used = policy.check.is_none() && !legacy_check.is_empty();
    let mut check = match policy.check {
        Some(mut check) => {
            if check.at_turn_end.is_none() && legacy_at_turn_end {
                check.at_turn_end = Some(true);
            }
            Some(check)
        }
        None if !legacy_check.is_empty() => Some(ProjectPolicyCheck {
            argv: legacy_check.to_vec(),
            deadline_ms: None,
            check_timeout_retry_safe: false,
            at_turn_end: legacy_at_turn_end.then_some(true),
        }),
        None => None,
    };

    if let Some(configured) = &mut check {
        let field = if legacy_check_used {
            "check"
        } else {
            "policy.check.argv"
        };
        if configured.argv.is_empty() {
            return Err(config_error_at(
                source,
                offset,
                &format!("projects.{id}.{field}"),
                "must contain 1 to 32 nonempty arguments",
                ErrorCode::ProfileError,
            ));
        }
        configured.argv =
            normalize_project_command_argv(&configured.argv, source, offset, id, field)?;
        if configured.deadline_ms.is_some_and(|deadline_ms| {
            !(super::MIN_GOAL_CHECK_TIMEOUT_MS..=super::MAX_GOAL_CHECK_TIMEOUT_MS)
                .contains(&deadline_ms)
        }) {
            return Err(config_error_at(
                source,
                offset,
                &format!("projects.{id}.policy.check.deadline_ms"),
                "must be between 1000 and 600000 milliseconds",
                ErrorCode::ProfileError,
            ));
        }
    }

    let legacy_rounds_used = policy.budget.max_rounds.is_none() && legacy_max_rounds.is_some();
    let mut max_rounds = policy.budget.max_rounds.or(legacy_max_rounds);
    if check.is_none() {
        let check_required_by = if legacy_rounds_used {
            Some("max_rounds")
        } else if policy.budget.max_rounds.is_some() {
            Some("policy.budget.max_rounds")
        } else if policy.budget.max_cost.is_some() {
            Some("policy.budget.max_cost")
        } else if !policy.scope.is_empty() {
            Some("policy.scope")
        } else if !policy.check_inputs.is_empty() {
            Some("policy.check_inputs")
        } else {
            None
        };
        if let Some(field) = check_required_by {
            return Err(config_error_at(
                source,
                offset,
                &format!("projects.{id}.{field}"),
                "requires a project check command",
                ErrorCode::ProfileError,
            ));
        }
    }
    if check.is_some() && max_rounds.is_none() {
        max_rounds = Some(DEFAULT_PROJECT_CHECK_ROUNDS);
    }
    if max_rounds.is_some_and(|rounds| !(1..=MAX_PROJECT_CHECK_ROUNDS).contains(&rounds)) {
        let field = if legacy_rounds_used {
            "max_rounds"
        } else {
            "policy.budget.max_rounds"
        };
        return Err(config_error_at(
            source,
            offset,
            &format!("projects.{id}.{field}"),
            "must be between 1 and 16",
            ErrorCode::ProfileError,
        ));
    }

    let max_audits = policy.budget.effective_max_audits();
    if !(0..=8).contains(&max_audits) {
        return Err(config_error_at(
            source,
            offset,
            &format!("projects.{id}.policy.budget.max_audits"),
            "must be between 0 and 8",
            ErrorCode::ProfileError,
        ));
    }

    if let Some(limit) = &policy.budget.max_cost {
        limit.validate().map_err(|error| {
            config_error_at(
                source,
                offset,
                &format!("projects.{id}.policy.budget.max_cost"),
                &error.message,
                ErrorCode::ProfileError,
            )
        })?;
    }

    for (name, globs) in [
        ("scope", &policy.scope),
        ("check_inputs", &policy.check_inputs),
    ] {
        if globs.len() > super::MAX_GOAL_SCOPE_GLOBS
            || globs
                .iter()
                .any(|glob| super::normalize_claim_glob(glob).is_err())
        {
            return Err(config_error_at(
                source,
                offset,
                &format!("projects.{id}.policy.{name}"),
                "must contain at most 32 valid project-relative globs",
                ErrorCode::ProfileError,
            ));
        }
    }

    Ok(Some(ProjectPolicyConfig {
        check,
        budget: ProjectPolicyBudget {
            max_rounds,
            max_audits,
            max_cost: policy.budget.max_cost,
        },
        scope: policy.scope,
        check_inputs: policy.check_inputs,
    }))
}

/// Convert a projects settings value to its one canonical policy shape.
/// Invalid data remains readable for repair, but cannot be saved in legacy
/// form or silently lose fields.
fn canonicalize_project_settings(value: &mut serde_json::Value, strict: bool) -> Result<()> {
    let Some(projects) = value.as_object_mut() else {
        return Err(Error::new(
            ErrorCode::Invalid,
            "projects settings must be an object",
        ));
    };

    for (id, project_value) in projects {
        let input = serde_json::from_value::<ProjectPolicySettingsInput>(project_value.clone());
        let Some(project) = project_value.as_object_mut() else {
            if strict {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    format!("projects.{id} must be a table"),
                ));
            }
            continue;
        };
        let normalized = input
            .map_err(|_| {
                Error::new(
                    ErrorCode::ProfileError,
                    format!("projects.{id} policy fields are invalid"),
                )
            })
            .and_then(|input| {
                normalize_project_policy(
                    id,
                    input.policy,
                    &input.check,
                    input.check_at_turn_end,
                    input.max_rounds,
                    "",
                    0,
                )
            });
        let normalized = match normalized {
            Ok(normalized) => normalized,
            Err(_) if !strict => continue,
            Err(error) => return Err(error),
        };

        project.remove("check");
        project.remove("check_at_turn_end");
        project.remove("max_rounds");
        match normalized {
            Some(policy) => {
                let policy = serde_json::to_value(policy).map_err(|_| {
                    Error::new(ErrorCode::Internal, "project policy could not be encoded")
                })?;
                project.insert("policy".to_owned(), policy);
            }
            None => {
                project.remove("policy");
            }
        }
    }
    Ok(())
}

pub fn normalize_project_command_argv(
    argv: &[String],
    source: &str,
    offset: usize,
    project_id: &str,
    field: &str,
) -> Result<Vec<String>> {
    if argv.is_empty() {
        return Ok(Vec::new());
    }
    if argv.len() > super::MAX_GOAL_CHECK_ARGS
        || argv.iter().any(|arg| {
            arg.is_empty()
                || arg.len() > super::MAX_GOAL_CHECK_ARG_BYTES
                || arg.chars().any(char::is_control)
        })
    {
        return Err(config_error_at(
            source,
            offset,
            &format!("projects.{project_id}.{field}"),
            "must be explicit argv with 1 to 32 nonempty arguments of at most 4 KiB and no control characters",
            ErrorCode::ProfileError,
        ));
    }
    Ok(argv.to_vec())
}

pub fn section_name(section: SettingsSection) -> &'static str {
    match section {
        SettingsSection::Profiles => "profiles",
        SettingsSection::Routing => "routing",
        SettingsSection::Projects => "projects",
        SettingsSection::Daemon => "daemon",
        SettingsSection::Automation => "automation",
        SettingsSection::Mail => "mail",
        SettingsSection::CloudMcp => "cloud_mcp",
        SettingsSection::Desktop => "desktop",
        SettingsSection::Accounts => "accounts",
        SettingsSection::Proxies => "proxies",
        SettingsSection::OwnerRules => "owner_rules",
    }
}

fn empty_object() -> Value {
    Value::Object(JsonMap::new())
}

/// One section of an already-parsed file as the settings reader shows it.
pub fn section_value(parsed: &toml::Table, name: &str) -> Result<Value> {
    let Some(value) = parsed.get(name) else {
        let mut value = match name {
            "routing" => serde_json::json!({"default": [], "auto_handoff": true}),
            "desktop" => desktop_default(),
            _ => empty_object(),
        };
        if name == "daemon" {
            add_attention_settings_defaults(&mut value, default_attention_suspicion_secs());
        }
        return Ok(value);
    };
    let mut value = serde_json::to_value(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "settings section could not be encoded"))?;
    if name == "projects" {
        canonicalize_project_settings(&mut value, false)?;
    }
    if name == "routing" {
        value
            .as_object_mut()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "routing settings are not an object",
                )
            })?
            .entry("auto_handoff")
            .or_insert(Value::Bool(true));
    }
    if name == "daemon" {
        add_attention_settings_defaults(&mut value, default_attention_suspicion_secs());
    }
    if name == "profiles"
        && let Some(profiles) = value.as_object_mut()
    {
        for profile in profiles.values_mut().filter_map(Value::as_object_mut) {
            profile.remove("context_ceiling_tokens");
        }
    }
    if name == "desktop" {
        let object = value.as_object_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "desktop settings are not an object",
            )
        })?;
        // Every field reads with its default, except `theme`, which an
        // older file may omit and the reader keeps verbatim.
        if let Value::Object(defaults) = desktop_default() {
            for (key, default) in defaults {
                if key != "theme" {
                    object.entry(key).or_insert(default);
                }
            }
        }
    }
    if name == "automation" {
        let automation = value.as_object_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "automation settings are not an object",
            )
        })?;
        automation
            .entry("auto_cleanup_after")
            .or_insert(Value::String("7d".to_owned()));
    }
    Ok(value)
}

/// Add the validated effective defaults used by the daemon for attention settings.
fn add_attention_settings_defaults(value: &mut Value, legacy_secs: i64) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    object.remove("session_growth_ratio_permille");
    object.remove("session_file_bytes");
    let legacy_secs = object
        .get("attention_suspicion_secs")
        .and_then(Value::as_i64)
        .unwrap_or(legacy_secs);
    let attention = object
        .entry("attention")
        .or_insert_with(|| serde_json::json!({}));
    let Some(attention) = attention.as_object_mut() else {
        return;
    };
    attention.remove("session_growth");
    for (name, timed) in [
        ("no_progress", true),
        ("no_code_progress", true),
        ("children_unattended", true),
        ("source_unhealthy", false),
        ("agent_lost", false),
        ("provider_refusal", false),
    ] {
        let config = attention
            .entry(name)
            .or_insert_with(|| serde_json::json!({}));
        let Some(config) = config.as_object_mut() else {
            continue;
        };
        config.entry("enabled").or_insert(Value::Bool(true));
        if timed {
            config
                .entry("threshold_secs")
                .or_insert(Value::from(legacy_secs));
        }
    }
    if let Some(no_progress) = attention
        .get_mut("no_progress")
        .and_then(Value::as_object_mut)
    {
        no_progress.entry("interrupt").or_insert(Value::Bool(false));
    }
}
/// The desktop section a file without one reads as.
fn desktop_default() -> Value {
    serde_json::json!({
        "theme": "system",
        "window": null,
        "startup": "new_task",
        "favorite_models": [],
        "recent_models": [],
        "collapsed_projects": [],
        "last_access": null,
        "model_visibility": [],
        "collapsed_model_groups": [],
        "display_names": [],
        "panels": null,
    })
}

fn is_default_section(section: SettingsSection, value: &Value) -> bool {
    match section {
        SettingsSection::Routing => value == &serde_json::json!({"default": []}),
        SettingsSection::OwnerRules => {
            value == &serde_json::json!({}) || value == &serde_json::json!({"text": ""})
        }
        SettingsSection::Desktop => {
            value == &desktop_default()
                || value == &serde_json::json!({"theme": "system", "window": null})
        }
        _ => false,
    }
}

pub const DEFAULT_CHATS_ROOT: &str = "default_chats_root";

/// The displayed path which still represents the implicit default. An edit
/// to chats_root that differs from it requests an explicit path.
fn implicit_chats_root(
    value: &Value,
    equivalent_chat_roots: fn(&str, &str) -> bool,
) -> Option<&Value> {
    let default = value.get(DEFAULT_CHATS_ROOT)?;
    let proposed = value.get("chats_root")?.as_str()?;
    equivalent_chat_roots(proposed, default.as_str()?).then_some(default)
}

/// One section's replacement TOML; empty when the section is removed (an
/// empty or default section reads as its default).
pub fn section_source(
    section: SettingsSection,
    value: &Value,
    desktop_present: bool,
    equivalent_chat_roots: fn(&str, &str) -> bool,
) -> Result<String> {
    if value.as_object().is_none() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "settings sections must be objects",
        ));
    }
    if (is_default_section(section, value)
        && (section != SettingsSection::Desktop || !desktop_present))
        || value.as_object().is_some_and(JsonMap::is_empty)
    {
        return Ok(String::new());
    }
    let mut normalized = value.clone();
    if section == SettingsSection::Daemon {
        let daemon = normalized.as_object_mut().expect("section object checked");
        if daemon
            .remove(DEFAULT_CHATS_ROOT)
            .is_some_and(|value| !value.is_string())
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "daemon.default_chats_root must be a string",
            ));
        }
        if implicit_chats_root(value, equivalent_chat_roots).is_some() {
            daemon.remove("chats_root");
        }
    }
    if section == SettingsSection::Projects {
        canonicalize_project_settings(&mut normalized, true)?;
    }
    if section == SettingsSection::Desktop
        && let Some(object) = normalized.as_object_mut()
    {
        // TOML has no null: omit the optional fields the reader shows as
        // null, so a JSON null round-trips.
        for field in ["window", "last_access", "panels"] {
            if object.get(field).is_some_and(Value::is_null) {
                object.remove(field);
            }
        }
    }
    let section_value = toml::Value::try_from(normalized).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            "settings section contains a non-TOML value",
        )
    })?;
    let name = section_name(section).to_owned();
    let mut root = toml::map::Map::new();
    root.insert(name, section_value);
    toml::to_string(&toml::Value::Table(root)).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            "settings section could not be encoded as TOML",
        )
    })
}

/// A section as the settings reader shows it once a save stored `value`
/// (TOML has no null; an empty or default section reads as its default).
/// An editor compares a read with this to tell its own save from another
/// writer's (the stale-revision rule in `docs/spec/configuration.md`).
/// `None` when `value` cannot be stored. Preserve the draft's default-root
/// display metadata when the draft keeps that root implicit.
pub fn stored_settings_section(
    section: SettingsSection,
    value: &Value,
    equivalent_chat_roots: fn(&str, &str) -> bool,
) -> Option<Value> {
    let source = section_source(section, value, true, equivalent_chat_roots).ok()?;
    let parsed = toml::from_str::<toml::Table>(&source).ok()?;
    let mut stored = section_value(&parsed, section_name(section)).ok()?;
    if section == SettingsSection::Daemon
        && stored.get("chats_root").is_none()
        && value.get("chats_root").is_some()
        && let Some(default) = value.get(DEFAULT_CHATS_ROOT)
    {
        stored["chats_root"] = default.clone();
        stored[DEFAULT_CHATS_ROOT] = default.clone();
    }
    Some(stored)
}

/// Lowercase hexadecimal SHA-256 of the `config.toml` bytes.
pub const CONFIG_REVISION_HEX_LEN: usize = 64;
/// Upper bound on the profile source text (the whole file is 128 KiB).
pub const MAX_PROFILES_SOURCE_BYTES: usize = 128 * 1024;
/// Profiles listed at most (the config loader's own bound).
pub const MAX_LISTED_PROFILES: usize = 256;
/// Marker the daemon's secret policy writes; never accepted back.
pub const REDACTION_MARKER: &str = "[REDACTED]";

fn validate_revision(revision: &Option<String>) -> Result<()> {
    if let Some(revision) = revision
        && !is_lowercase_hex(revision, CONFIG_REVISION_HEX_LEN)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "config revision must be 64 lowercase hexadecimal characters",
        ));
    }
    Ok(())
}

/// Request for `profile.list`. Empty object.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileListRequest {}

impl ProfileListRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }

    pub fn validate_response(&self, reply: &ProfileListResponse) -> Result<()> {
        validate_revision(&reply.revision)?;
        if reply.profiles.len() > MAX_LISTED_PROFILES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "profile list exceeds 256 entries",
            ));
        }
        if !reply.valid && !reply.profiles.is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "an invalid configuration file cannot list profiles",
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for profile in &reply.profiles {
            if profile.name.trim().is_empty() || !seen.insert(profile.name.as_str()) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "profile list names are blank or repeated",
                ));
            }
            if profile.launchable == profile.error.is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "a profile is launchable exactly when it carries no error",
                ));
            }
        }
        Ok(())
    }
}

/// Sanitized summary of one configured profile. Route and credential
/// selectors appear by name only; no environment or secret value is read.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileSummary {
    pub name: String,
    pub harness: String,
    /// Requested model; absent means the harness native default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Exact models the Owner may select when launching on this saved route.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub launch_models: Vec<String>,
    /// Requested effort; absent means the native default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<String>,
    /// Selected proxy name, if any (direct route otherwise).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy: Option<String>,
    /// Selected account name, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_live: Option<u64>,
    #[serde(default)]
    pub child_profiles: Vec<String>,
    /// True when launch-time resolution of this profile succeeds now.
    pub launchable: bool,
    /// The resolution error when not launchable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Response for `profile.list`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileListResponse {
    /// Revision of the file read; absent when `config.toml` does not exist.
    #[serde(default)]
    pub revision: Option<String>,
    /// False when the file does not parse; launches then fail until fixed.
    pub valid: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub profiles: Vec<ProfileSummary>,
}

pub const MAX_OWNER_RULES_BYTES: usize = 64 * 1024;
pub const OWNER_RULES_WARNING_BYTES: usize = 8 * 1024;
pub const PROJECT_RULES_WARNING_BYTES: u64 = 4 * 1024;

/// A complete, allowlisted section of the unified settings document.
#[derive(
    schemars::JsonSchema,
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum SettingsSection {
    Profiles,
    Routing,
    Projects,
    Daemon,
    Automation,
    Mail,
    CloudMcp,
    Desktop,
    Accounts,
    Proxies,
    OwnerRules,
}

impl SettingsSection {
    pub const ALL: [Self; 11] = [
        Self::Profiles,
        Self::Routing,
        Self::Projects,
        Self::Daemon,
        Self::Automation,
        Self::Mail,
        Self::CloudMcp,
        Self::Desktop,
        Self::Accounts,
        Self::Proxies,
        Self::OwnerRules,
    ];
}

/// Which owner-facing client initiated a settings save.
#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum SettingsClientSource {
    #[default]
    Cli,
    Desktop,
}

/// Metadata-only retained settings history; no settings values are stored here.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsHistoryEntry {
    pub revision: i64,
    pub previous_revision: Option<String>,
    pub current_revision: String,
    pub changed_sections: Vec<SettingsSection>,
    pub author: String,
    pub created_at: i64,
    pub status: SettingsHistoryStatus,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettingsHistoryStatus {
    Pending,
    Applied,
    NotApplied,
    Unknown,
}

/// Request for `settings.read`. Omitted sections reads every implemented section.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsReadRequest {
    #[serde(default)]
    pub sections: Option<Vec<SettingsSection>>,
}

impl SettingsReadRequest {
    pub fn validate(&self) -> Result<()> {
        if self.sections.as_ref().is_some_and(|sections| {
            sections.is_empty() || sections.len() > 16 || {
                let unique: std::collections::BTreeSet<_> = sections.iter().collect();
                unique.len() != sections.len()
            }
        }) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings sections are empty, duplicated, or oversized",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &SettingsReadResponse) -> Result<()> {
        validate_revision(&reply.revision)?;
        if reply.history.len() > 100
            || reply.issues.len() > 16
            || reply.warnings.len() > 16
            || reply.sections.values().any(|value| !value.is_object())
            || reply
                .restart_required
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != reply.restart_required.len()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings read response does not match its request",
            ));
        }
        let requested: std::collections::BTreeSet<_> = self
            .sections
            .as_ref()
            .map(|sections| sections.iter().copied().collect())
            .unwrap_or_else(|| SettingsSection::ALL.into_iter().collect());
        if reply
            .sections
            .keys()
            .any(|section| !requested.contains(section))
            || reply.warnings.iter().any(|warning| {
                !requested.contains(&warning.section)
                    || warning.code.is_empty()
                    || warning.code.len() > 128
                    || warning.message.is_empty()
                    || warning.message.len() > 4096
                    || warning.message.contains('\0')
            })
            || reply.issues.iter().any(|issue| {
                issue
                    .section
                    .is_some_and(|section| !requested.contains(&section))
                    || issue.code.is_empty()
                    || issue.code.len() > 128
                    || issue.message.is_empty()
                    || issue.message.len() > 4096
                    || issue.message.contains('\0')
                    || (issue.removable && (issue.section.is_none() || issue.code == "not_allowed"))
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings read response does not match its request",
            ));
        }
        let issue_sections: std::collections::BTreeSet<_> = reply
            .issues
            .iter()
            .filter_map(|issue| issue.section)
            .collect();
        if issue_sections.len()
            != reply
                .issues
                .iter()
                .filter(|issue| issue.section.is_some())
                .count()
            || reply
                .issues
                .iter()
                .filter(|issue| issue.section.is_none())
                .count()
                > 1
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings read response contains duplicate issues",
            ));
        }
        let represented: std::collections::BTreeSet<_> = reply
            .sections
            .keys()
            .copied()
            .chain(issue_sections)
            .collect();
        let has_global_issue = reply.issues.iter().any(|issue| issue.section.is_none());
        if !has_global_issue
            && requested
                .iter()
                .any(|section| !represented.contains(section))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings read response omits a requested section without an issue",
            ));
        }
        Ok(())
    }
}

/// A daemon-owned diagnostic for one invalid or safely withheld section.
/// `section: None` identifies a file-level error that cannot be assigned to a
/// Settings section.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsReadIssue {
    pub section: Option<SettingsSection>,
    pub code: String,
    pub message: String,
    /// The daemon verified a failure in the section itself.
    #[serde(default)]
    pub removable: bool,
}

/// Response for `settings.read`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsReadResponse {
    pub revision: Option<String>,
    pub sections: std::collections::BTreeMap<SettingsSection, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub issues: Vec<SettingsReadIssue>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<SettingsReadWarning>,
    pub restart_required: Vec<SettingsSection>,
    pub history: Vec<SettingsHistoryEntry>,
}

/// Non-blocking settings guidance. Messages contain metadata only, never setting text.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsReadWarning {
    pub section: SettingsSection,
    pub code: String,
    pub message: String,
}

/// Request for `settings.save`. Each supplied section is a complete replacement.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsSaveRequest {
    #[serde(default)]
    pub expected_revision: Option<String>,
    pub sections: std::collections::BTreeMap<SettingsSection, serde_json::Value>,
    #[serde(default)]
    pub dry_run: bool,
    pub client: SettingsClientSource,
}

impl SettingsSaveRequest {
    pub fn validate(&self) -> Result<()> {
        validate_revision(&self.expected_revision)?;
        if self.sections.is_empty() || self.sections.len() > 16 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings save must replace one or more bounded sections",
            ));
        }
        let encoded = serde_json::to_vec(&self.sections).map_err(|_| {
            Error::new(ErrorCode::Invalid, "settings sections are not serializable")
        })?;
        if encoded.len() > MAX_PROFILES_SOURCE_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings sections exceed 128 KiB",
            ));
        }
        for value in self.sections.values() {
            if !value.is_object() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "each settings section must be an object",
                ));
            }
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &SettingsSaveResponse) -> Result<()> {
        validate_revision(&reply.revision)?;
        if (self.dry_run && reply.saved)
            || (reply.saved && (reply.revision.is_none() || reply.history_revision.is_none()))
            || (!reply.saved && reply.history_revision.is_some())
            || (reply.saved && reply.changed_sections.is_empty())
            || reply
                .changed_sections
                .iter()
                .any(|section| !self.sections.contains_key(section))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings save response is inconsistent",
            ));
        }
        Ok(())
    }
}

/// Response for `settings.save`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsSaveResponse {
    pub saved: bool,
    pub revision: Option<String>,
    pub changed_sections: Vec<SettingsSection>,
    pub restart_required: Vec<SettingsSection>,
    pub history_revision: Option<i64>,
}

/// Request for `routing.preview`: the decision the next launch of `role`
/// would record. An omitted role is `default`, as for `launch`.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingPreviewRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

impl RoutingPreviewRequest {
    /// Role syntax only; the daemon owns the configured roles.
    pub fn validate(&self) -> Result<()> {
        if let Some(role) = &self.role
            && (role.is_empty()
                || role.len() > 128
                || !role.chars().all(|character| {
                    character.is_ascii_alphanumeric() || matches!(character, '-' | '_')
                }))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "routing role must be 1..128 letters, digits, hyphens or underscores",
            ));
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &RoutingPreviewResponse) -> Result<()> {
        self.validate()?;
        let role = self.role.as_deref().unwrap_or("default");
        if reply.decision.role != role || reply.decision.skipped.len() > 64 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "routing preview does not match its request",
            ));
        }
        Ok(())
    }
}

/// Response for `routing.preview`: advisory only. Nothing is admitted,
/// frozen or reserved; admission evaluates the candidates again.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingPreviewResponse {
    pub decision: crate::RoutingDecision,
}

/// Request for `rule.list`: one page of a rule namespace.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleListRequest {
    /// Registered project id; absent lists global rules.
    #[serde(default)]
    pub project: Option<String>,
    /// Last rule id of the previous page.
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default = "super::default_limit")]
    pub limit: usize,
}

impl Default for RuleListRequest {
    fn default() -> Self {
        Self {
            project: None,
            after: None,
            limit: super::default_limit(),
        }
    }
}

impl RuleListRequest {
    pub fn validate(&self) -> Result<()> {
        if self.limit == 0 || self.limit > super::MAX_LIMIT {
            return Err(Error::new(
                ErrorCode::Invalid,
                "limit must be 1 through 1000",
            ));
        }
        for value in [&self.project, &self.after].into_iter().flatten() {
            if value.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "project and after must not be blank",
                ));
            }
        }
        Ok(())
    }

    pub fn validate_response(&self, reply: &RuleListResponse) -> Result<()> {
        if reply.rules.len() > self.limit {
            return Err(Error::new(
                ErrorCode::Invalid,
                "rule page exceeds its limit",
            ));
        }
        let mut previous: Option<&str> = self.after.as_deref();
        for entry in &reply.rules {
            entry.state.validate()?;
            if entry.state.project != self.project {
                return Err(Error::new(ErrorCode::Invalid, "rule page mixes namespaces"));
            }
            if previous.is_some_and(|previous| entry.state.id.as_str() <= previous) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "rule page is not ordered by id",
                ));
            }
            if let Some(timer) = &entry.timer
                && (timer.id != entry.state.id || timer.project != entry.state.project)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "timer state names another rule",
                ));
            }
            if let Some(source_file) = &entry.source_file {
                super::RuleReadRequest {
                    project: self.project.clone(),
                    path: source_file.clone(),
                }
                .validate()?;
            }
            if !entry.definition.is_object() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "rule definition must be an object",
                ));
            }
            previous = Some(entry.state.id.as_str());
        }
        match (&reply.next, reply.rules.last()) {
            (Some(next), Some(last)) if *next == last.state.id => Ok(()),
            (None, _) => Ok(()),
            _ => Err(Error::new(
                ErrorCode::Invalid,
                "rule page cursor must be its last id",
            )),
        }
    }
}

/// One stored rule: state, its timer state when it is a timer, and the
/// canonical definition (`on`, `do`, `limit`, `catch_up`).
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RuleListEntry {
    pub state: RuleStateView,
    /// Whether the rule belongs to the reconciled source snapshot.
    #[serde(default = "rule_source_present")]
    pub source_present: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timer: Option<TimerStateView>,
    pub definition: Value,
    /// Top-level TOML filename from the last accepted source snapshot, when file-backed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_file: Option<String>,
}

fn rule_source_present() -> bool {
    true
}

/// Response for `rule.list`.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RuleListResponse {
    pub rules: Vec<RuleListEntry>,
    /// Last id of every nonempty page; continue until an empty page.
    #[serde(default)]
    pub next: Option<String>,
}

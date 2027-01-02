//! Ad-hoc Owner launch: freeze a profile-equivalent snapshot from built-in
//! per-harness defaults plus flags, with deterministic executable discovery.
//! Native subagents follow the same harness defaults as stored profiles.
//!
//! Owning contract: docs/spec/configuration.md (ad-hoc launch) and the five
//! harness pages. Profiles stay the durable explicit record; ad-hoc is the
//! Owner tool that freezes an equivalent snapshot. Broader authority stays
//! profile-only: this module only emits each harness's ordinary safe posture
//! and never widens it.
//!
//! Requested vs effective: an omitted `--model`/`--effort` is frozen as an
//! absent key (requested-absent). The plugin resolves the harness native
//! default at start and reports the effective value through its existing
//! readback; no substitution is ever made for an unavailable requested model.

use crate::harness_capabilities::{
    native_subagents_default, profile_snapshot, validate_executable_name,
};
use crate::platform::minimal_plugin_environment;
use core::api::harness::{AdhocAccess, AdhocModel, HarnessCapabilities, ProfileCapabilities};
use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_plugin::install::{
    InstallDiscovery, InstallStrategy, discovery_for, find_on_path, is_native_executable,
    is_script_wrapper, linux_file_revision, local_roots, native_exe_name, path_search_dirs,
    probe_candidate_paths_with,
};
use eliot_plugin::session::split_provider_model;
use eliot_plugin::sync::LockExt;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

pub(crate) const ADHOC_PROFILE_PREFIX: &str = "adhoc-";

use std::time::{Duration, Instant};

/// Whole budget for discovering installed harness programs; the owner
/// overrides it as `[daemon.external] discovery_budget_secs`.
pub(crate) fn discovery_budget() -> Duration {
    Duration::from_secs(crate::config::external_timings().discovery_budget_secs)
}

/// Base delay between discovery retries (`discovery_retry_secs`).
pub(crate) fn discovery_retry_interval() -> Duration {
    Duration::from_secs(crate::config::external_timings().discovery_retry_secs)
}

/// Cap on the discovery retry delay (`discovery_retry_max_secs`).
pub(crate) fn discovery_retry_max() -> Duration {
    Duration::from_secs(crate::config::external_timings().discovery_retry_max_secs)
}

/// One `<program> --version` probe during discovery (`version_probe_secs`).
fn version_probe_timeout() -> Duration {
    Duration::from_secs(crate::config::external_timings().version_probe_secs)
}

#[derive(Clone)]
pub(crate) struct DiscoveryFailure {
    pub(crate) until: Instant,
    pub(crate) error: core::Error,
    exponent: u8,
}

impl DiscoveryFailure {
    pub(crate) fn next(previous: Option<&Self>, error: core::Error) -> Self {
        let exponent = previous.map_or(0, |failure| failure.exponent.saturating_add(1).min(5));
        Self {
            until: Instant::now()
                + (discovery_retry_interval() * (1 << exponent)).min(discovery_retry_max()),
            exponent,
            error,
        }
    }
}

pub(crate) fn discovery_timeout() -> core::Error {
    core::Error::new(ErrorCode::Timeout, "native discovery deadline elapsed")
}

pub(crate) fn caller_discovery_timed_out(error: &core::Error, deadline: Instant) -> bool {
    error.code == ErrorCode::Timeout && Instant::now() >= deadline
}

fn discovery_remaining(deadline: Instant) -> core::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .ok_or_else(discovery_timeout)
}

pub(crate) fn adhoc_profile_name(harness: &str) -> String {
    format!("{ADHOC_PROFILE_PREFIX}{harness}")
}

pub(crate) fn validate_adhoc_harness(harness: &str) -> core::Result<String> {
    let trimmed = harness.trim();
    if core::api::is_supported_harness(trimmed) {
        Ok(trimmed.to_owned())
    } else {
        Err(core::Error::new(
            ErrorCode::Unsupported,
            format!("unsupported launch harness {harness}"),
        ))
    }
}

fn validate_adhoc_model(model: &str) -> core::Result<String> {
    let trimmed = model.trim();
    if trimmed.is_empty() || trimmed.len() > 256 || trimmed.chars().any(char::is_control) {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "ad-hoc model must be a non-empty string of at most 256 characters with no controls",
        ));
    }
    Ok(trimmed.to_owned())
}

/// Closed Claude Code `--effort` vocabulary, mirroring the profile freeze
/// (`claude_snapshot_from_entry` in config.rs): `claude --help` documents
/// `--effort <level>` and the frozen profile accepts exactly these levels.
pub(crate) fn validate_adhoc_effort(harness: &str, effort: &str) -> core::Result<String> {
    // OpenCode efforts are the installed per-model `Model.Variant` ids
    // (the TUI "Variant" switch), so any well-formed value freezes and the
    // live native catalogue proves membership at launch.
    let adhoc_effort = core::api::HarnessCapabilities::of(harness)
        .adhoc_effort
        .ok_or_else(|| {
            core::Error::new(
                ErrorCode::Unsupported,
                format!("the {harness} slice has no reasoning-effort mapping"),
            )
        })?;
    let trimmed = effort.trim();
    if trimmed.is_empty() || trimmed.len() > 128 || trimmed.chars().any(char::is_control) {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "ad-hoc effort must be non-empty, at most 128 characters and contain no controls",
        ));
    }
    if let core::api::harness::AdhocEffort::Choices { values, refusal } = adhoc_effort
        && !values.contains(&trimmed)
    {
        return Err(core::Error::new(ErrorCode::ProfileError, refusal));
    }
    Ok(trimmed.to_owned())
}

/// Longest accepted ad-hoc auth selector, in bytes. Mirrors the plugin's
/// `IntegrationSelector` rule so the frozen value always passes the
/// profile-side check.
const MAX_AUTH_SELECTOR_BYTES: usize = 128;

/// Only OpenCode maps a native integration selector. The syntax mirrors the
/// profile's `auth_integration` selector.
pub(crate) fn validate_adhoc_auth(harness: &str, auth: &str) -> core::Result<String> {
    if !HarnessCapabilities::of(harness)
        .adhoc_launch
        .is_some_and(|defaults| defaults.model == AdhocModel::ProviderIntegration)
    {
        return Err(core::Error::new(
            ErrorCode::Unsupported,
            format!("the {harness} slice has no auth-integration mapping"),
        ));
    }
    let trimmed = auth.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_AUTH_SELECTOR_BYTES
        || trimmed.starts_with('-')
        || trimmed.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "ad-hoc auth must be a non-empty selector of at most 128 characters with no leading dash or controls",
        ));
    }
    Ok(trimmed.to_owned())
}

/// Whether an ad-hoc snapshot resolves an OpenCode auth selector.
/// Catalogue reads have no selector. Launches freeze an explicit selector when supplied.
#[derive(Clone, Copy)]
pub(crate) enum AdhocAuth<'a> {
    /// Catalogue read: skip auth entirely.
    Skip,
    /// Launch: freeze `auth_integration` from this explicit selector.
    Resolve(Option<&'a str>),
}

/// Build and freeze an ad-hoc snapshot from per-harness safe defaults plus
/// the requested model/effort/auth. `cmd` is the already-discovered absolute
/// native path for harnesses that require one, or `None` for Codex (which
/// launches `codex` by name). An omitted model/effort stays absent so the
/// plugin applies the harness native default and reports it separately.
/// `auth` is OpenCode-only. An omitted selector leaves resolution to OpenCode.
/// Catalogue snapshots (`AdhocAuth::Skip`) never touch auth.
pub(crate) fn adhoc_snapshot(
    harness: &str,
    model: Option<&str>,
    effort: Option<&str>,
    cmd: Option<String>,
    auth: AdhocAuth<'_>,
    access: Option<&str>,
) -> core::Result<Value> {
    let harness = validate_adhoc_harness(harness)?;
    let defaults = HarnessCapabilities::of(&harness)
        .adhoc_launch
        .ok_or_else(|| {
            core::Error::new(
                ErrorCode::Unsupported,
                format!("unsupported launch harness {harness}"),
            )
        })?;
    let model = model
        .filter(|value| !value.trim().is_empty())
        .map(validate_adhoc_model)
        .transpose()?;
    let effort = effort
        .filter(|value| !value.trim().is_empty())
        .map(|value| validate_adhoc_effort(&harness, value))
        .transpose()?;
    // Catalogue snapshots (`AdhocAuth::Skip`) freeze no model: the `agy
    // models` reader needs only the frozen cmd. Launches still require an
    // explicit model.
    let catalogue_only = matches!(auth, AdhocAuth::Skip);
    let auth = match auth {
        AdhocAuth::Skip => None,
        AdhocAuth::Resolve(explicit) => explicit
            .filter(|value| !value.trim().is_empty())
            .map(|value| validate_adhoc_auth(&harness, value))
            .transpose()?,
    };
    if defaults.model == AdhocModel::Explicit && model.is_none() && !catalogue_only {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            format!("ad-hoc {harness} launch requires an explicit model"),
        ));
    }
    if let Some(model) = model.as_deref()
        && defaults.model == AdhocModel::ProviderIntegration
        && split_provider_model(model).is_none()
    {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            format!(
                "ad-hoc {harness} model must be provider/model with non-empty slash segments and no variant suffix"
            ),
        ));
    }

    let access = access
        .filter(|value| !value.trim().is_empty())
        .map(AdhocAccess::parse)
        .transpose()?;
    if catalogue_only && access.is_some() {
        return Err(core::Error::new(
            ErrorCode::Invalid,
            "catalogue reads take no access level",
        ));
    }
    let profile_name = adhoc_profile_name(&harness);
    let mut snapshot = profile_snapshot(&harness, model.as_deref(), effort.as_deref());
    if let Some(cmd) = cmd {
        let validated = validate_profile_cmd(&profile_name, &harness, &cmd)?;
        if let Some(selector) = auth {
            snapshot.insert("auth_integration".to_owned(), Value::from(selector));
        }
        snapshot.insert("cmd".to_owned(), Value::from(validated));
    } else if !catalogue_only
        && !matches!(discovery_for(&harness)?.strategy, InstallStrategy::ByName)
    {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            format!("ad-hoc {harness} launch requires a discovered native cmd"),
        ));
    }
    if let Some(access) = access {
        snapshot.insert("access".to_owned(), Value::from(access.as_str()));
    }
    eliot_plugin::capabilities::apply_adhoc_permissions(
        &mut snapshot,
        access,
        defaults.permissions,
    )
    .map_err(|error| {
        core::Error::new(
            error.code.clone(),
            format!("ad-hoc {profile_name}: {}", error.message),
        )
    })?;
    snapshot.insert("mcp".to_owned(), Value::from(defaults.mcp.as_str()));
    snapshot.insert("mcp_allow".to_owned(), Value::Array(Vec::new()));
    snapshot.insert("child_profiles".to_owned(), Value::Array(Vec::new()));
    let native_subagents = native_subagents_default(&harness).ok_or_else(|| {
        core::Error::new(
            ErrorCode::Unsupported,
            format!("ad-hoc native_subagents has no default mapping for {harness}"),
        )
    })?;
    snapshot.insert(
        "native_subagents".to_owned(),
        Value::String(native_subagents.to_owned()),
    );
    snapshot.insert("pass_env".to_owned(), json!(defaults.pass_env));
    snapshot.insert("scratch".to_owned(), json!(["target/", "node_modules/"]));
    Ok(Value::Object(snapshot))
}

/// Ad-hoc cmd shape: one explicit executable path, never a shell command.
pub(crate) fn validate_native_cmd(profile: &str, cmd: &str) -> core::Result<String> {
    let cmd = validate_executable_name(cmd).map_err(|class| {
        core::Error::new(
            ErrorCode::ProfileError,
            format!("ad-hoc {profile}: cmd {class}"),
        )
    })?;
    if is_script_wrapper(cmd) {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            format!(
                "ad-hoc {profile}: cmd must name one native executable path, not a .cmd/.bat/.ps1/.js wrapper"
            ),
        ));
    }
    Ok(cmd.to_owned())
}

/// Claude cmd rule: absolute native path, never a bare name or wrapper.
/// A wrapper would orphan the real CLI on stop, when only the wrapper PID
/// is owned.
fn validate_profile_cmd(profile: &str, harness: &str, cmd: &str) -> core::Result<String> {
    let cmd = validate_native_cmd(profile, cmd)?;
    if let Some(refusal) = ProfileCapabilities::of(harness).command_refusal
        && let Some(message) = refusal(&cmd)
    {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            format!("ad-hoc {profile}: cmd {message}"),
        ));
    }
    Ok(cmd)
}

/// Resolve an installed command without executing it. Diagnostic version
/// reads are kept in the inventory path, not on the launch path.
pub(crate) async fn discover_cmd_until(
    harness: &str,
    deadline: Instant,
) -> core::Result<Option<String>> {
    let harness = validate_adhoc_harness(harness)?;
    blocking_discovery(deadline, move || {
        discover_cmd_for_harness(&harness, deadline)
    })
    .await?
}

pub(crate) async fn blocking_discovery<T: Send + 'static>(
    deadline: Instant,
    work: impl FnOnce() -> T + Send + 'static,
) -> core::Result<T> {
    discovery_remaining(deadline)?;
    let mut task = tokio::task::spawn_blocking(move || {
        discovery_remaining(deadline)?;
        Ok(work())
    });
    match tokio::time::timeout_at(deadline.into(), &mut task).await {
        Ok(result) => result.map_err(|_| {
            core::Error::new(ErrorCode::Internal, "native discovery was interrupted")
        })?,
        Err(_) => {
            task.abort();
            Err(discovery_timeout())
        }
    }
}

fn discover_cmd_for_harness(harness: &str, deadline: Instant) -> core::Result<Option<String>> {
    discovery_remaining(deadline)?;
    let decl = discovery_for(harness)?;
    match decl.strategy {
        InstallStrategy::ByName => Ok(None),
        InstallStrategy::FirstExisting
        | InstallStrategy::MetadataVersion(_)
        | InstallStrategy::NewestVerified => discover_first_existing(&decl),
    }
}

/// Take the first enumerated candidate that exists. Candidates never run
/// here; existence and naming checks alone decide.
fn discover_first_existing(decl: &InstallDiscovery) -> core::Result<Option<String>> {
    let paths = (decl.candidates)()?;
    for path in &paths {
        let text = path.to_string_lossy().into_owned();
        if path.is_absolute() && path.is_file() && !is_script_wrapper(&text) {
            return Ok(Some(text));
        }
    }
    let searched = (decl.searched)();
    if let (Some(subpath), Some(missing)) = (decl.ide_hint_subpath, decl.ide_missing) {
        for root in local_roots() {
            let mut ide = root;
            for segment in subpath {
                ide = ide.join(segment);
            }
            if ide.is_file() {
                return Err(missing(&ide.to_string_lossy(), &searched));
            }
        }
    }
    Err((decl.not_found)(!paths.is_empty(), &searched))
}

/// Check the presence of an explicit command without probing or executing it.
pub(crate) fn profile_command_exists(cmd: &str) -> bool {
    let path = Path::new(cmd);
    if path.is_absolute() || path.components().count() != 1 {
        return path.is_file();
    }
    let windows_exe = (cfg!(windows) && path.extension().is_none()).then(|| native_exe_name(cmd));
    path_search_dirs().iter().any(|dir| {
        dir.join(path).is_file()
            || windows_exe
                .as_ref()
                .is_some_and(|exe| dir.join(exe).is_file())
    })
}

/// Whether the adapter declares a ranked native install inventory.
pub(crate) fn has_ranked_install_candidates(harness: &str) -> bool {
    discovery_for(harness)
        .is_ok_and(|decl| matches!(decl.strategy, InstallStrategy::NewestVerified))
}

/// Probe all candidates from a ranked adapter, newest and parseable versions
/// first. Failed or unparseable probes remain in the candidate list as
/// unverified entries, matching Claude's existing inventory behavior.
pub(crate) fn discover_ranked_candidates(
    harness: &str,
    deadline: Instant,
) -> Vec<core::api::HarnessCandidate> {
    let Ok(decl) = discovery_for(harness) else {
        return Vec::new();
    };
    if !matches!(decl.strategy, InstallStrategy::NewestVerified) {
        return Vec::new();
    }
    let paths = (decl.candidates)().unwrap_or_default();
    probe_candidate_paths_with(paths, |cmd| {
        probe_native_version(cmd, deadline).ok().flatten()
    })
}

pub(crate) fn is_latest_selector(cmd: &str) -> bool {
    cmd.trim().eq_ignore_ascii_case("latest")
}

pub(crate) fn ranked_candidate_available(harness: &str) -> bool {
    if !has_ranked_install_candidates(harness) {
        return false;
    }
    discovery_for(harness).ok().is_some_and(|decl| {
        (decl.candidates)()
            .unwrap_or_default()
            .iter()
            .any(|path| is_native_executable(path))
    })
}

pub(crate) fn write_profile_command_snapshot(
    snapshot: &mut Value,
    candidate: core::api::HarnessCandidate,
) -> core::Result<()> {
    let profile = snapshot.as_object_mut().ok_or_else(|| {
        core::Error::new(
            ErrorCode::ProfileError,
            "launch profile snapshot must be an object",
        )
    })?;
    profile.insert("cmd".to_owned(), Value::String(candidate.cmd));
    if let Some(version) = candidate.version {
        profile.insert("cmd_version".to_owned(), Value::String(version));
    } else {
        profile.remove("cmd_version");
    }
    Ok(())
}

/// Build one shared refusal for a profile executable that no longer
/// resolves. A bare name failed on the daemon PATH (the headless case);
/// an explicit path went stale, for example a versioned package path
/// replaced by an app update.
pub(crate) fn missing_profile_command_refusal(
    profile: &str,
    harness: &str,
    configured_cmd: &str,
) -> core::Error {
    if Path::new(configured_cmd).components().count() == 1 {
        return core::AdmissionRefusal::ProfileCommand.error(format!(
            "{profile}: {harness} executable {configured_cmd} was not found on the daemon PATH; put the standalone native executable on the daemon process PATH and keep profiles.{profile} without cmd"
        ));
    }
    let fallback = if crate::harness_capabilities::ProfileCapabilities::of(harness).latest_cmd {
        format!(
            "omit cmd from profiles.{profile} to follow the installed version, or use {}",
            claude_latest_settings_command(profile)
        )
    } else {
        format!("omit cmd from profiles.{profile} to follow the installed version")
    };
    core::AdmissionRefusal::ProfileCommand.error(format!(
        "{profile}: configured {harness} executable was not found at {}; {fallback}",
        core::display_path(configured_cmd)
    ))
}

/// Resolve a named profile's configured executable pin, or discover the
/// installed native executable when the profile omits `cmd`. The returned
/// candidate is frozen into the launch snapshot by the caller.
pub(crate) async fn resolve_profile_command(
    profile: &str,
    harness: &str,
    cmd: Option<&str>,
) -> core::Result<core::api::HarnessCandidate> {
    resolve_profile_command_until(profile, harness, cmd, Instant::now() + discovery_budget()).await
}

/// A confined launch keeps the executable authority of the source generation.
/// Check explicit pins by path and carry the frozen command facts without
/// running an executable during authorization.
pub(crate) fn inherit_profile_command(
    snapshot: &mut Value,
    source: &Value,
    harness: &str,
) -> core::Result<()> {
    let source_cmd = source["cmd"].as_str();
    if let Some(cmd) = explicit_profile_command(snapshot, harness)
        && Some(cmd) != source_cmd
        && (source_cmd.is_none()
            || resolve_native_executable(cmd, harness).ok().as_deref() != source_cmd)
    {
        return Err(core::Error::new(
            ErrorCode::NotAllowed,
            "profile executable differs from the frozen launch authority",
        ));
    }
    let profile = snapshot.as_object_mut().ok_or_else(|| {
        core::Error::new(
            ErrorCode::ProfileError,
            "launch profile snapshot must be an object",
        )
    })?;
    for key in ["cmd", "cmd_version"] {
        if let Some(value) = source.get(key) {
            profile.insert(key.to_owned(), value.clone());
        } else {
            profile.remove(key);
        }
    }
    Ok(())
}

pub(crate) fn explicit_profile_command<'a>(snapshot: &'a Value, harness: &str) -> Option<&'a str> {
    snapshot["cmd"].as_str().filter(|cmd| {
        !(crate::harness_capabilities::ProfileCapabilities::of(harness).latest_cmd
            && is_latest_selector(cmd))
    })
}

pub(crate) async fn resolve_profile_command_until(
    profile: &str,
    harness: &str,
    cmd: Option<&str>,
    deadline: Instant,
) -> core::Result<core::api::HarnessCandidate> {
    let profile = profile.to_owned();
    let harness = harness.to_owned();
    let cmd = cmd.map(str::to_owned);
    blocking_discovery(deadline, move || {
        let selected = match cmd.as_deref() {
            Some(cmd)
                if !(ProfileCapabilities::of(&harness).latest_cmd && is_latest_selector(cmd)) =>
            {
                if ProfileCapabilities::of(&harness).script_wrapper_cmd {
                    validate_executable_name(cmd)
                        .map_err(|reason| core::Error::new(ErrorCode::ProfileError, reason))?
                        .to_owned()
                } else {
                    validate_profile_cmd(&profile, &harness, cmd)?
                }
            }
            _ => discover_cmd_for_harness(&harness, deadline)?.unwrap_or_else(|| harness.clone()),
        };
        let cmd = resolve_native_executable(&selected, &harness)
            .map_err(|_| missing_profile_command_refusal(&profile, &harness, &selected))?;
        Ok(core::api::HarnessCandidate { cmd, version: None })
    })
    .await?
}

pub(crate) fn claude_latest_settings_command(profile: &str) -> String {
    format!(
        "swarm settings claude-cmd {} --latest",
        shell_quote_settings_arg(profile)
    )
}

fn shell_quote_settings_arg(value: &str) -> String {
    let apostrophe = char::from(39);
    if cfg!(windows) {
        format!("'{}'", value.replace(apostrophe, "''"))
    } else {
        format!("'{}'", value.replace(apostrophe, "'\\''"))
    }
}

/// Inventory entry derived from the same ranked candidates displayed to the caller.
pub(crate) fn ranked_installation(
    harness: &str,
    candidates: &[core::api::HarnessCandidate],
) -> Value {
    let decl = match discovery_for(harness) {
        Ok(decl) => decl,
        Err(error) => return installation_error(harness, error),
    };
    if !matches!(decl.strategy, InstallStrategy::NewestVerified) {
        return installation_error(
            harness,
            core::Error::new(
                ErrorCode::Unsupported,
                "native install declaration does not rank candidates",
            ),
        );
    }
    if let Some(best) = candidates.first() {
        let version = best.version.clone().map_or(Value::Null, Value::String);
        json!({
            "harness": harness,
            "installed": true,
            "cmd": best.cmd.clone(),
            "version": version,
        })
    } else {
        let error = (decl.not_found)(!candidates.is_empty(), &(decl.searched)());
        installation_error(harness, error)
    }
}
/// Resolve an explicit command or PATH entry without executing it.
fn resolve_native_executable(cmd: &str, harness: &str) -> core::Result<String> {
    let decl = discovery_for(harness)?;
    let input = Path::new(cmd);
    let path = if input.is_absolute() {
        input.to_path_buf()
    } else if input.components().count() == 1 {
        let name = if cfg!(windows) && input.extension().is_none() {
            native_exe_name(cmd)
        } else {
            cmd.to_owned()
        };
        find_on_path(&name)
            .filter(|path| path.is_absolute())
            .ok_or_else(native_cmd_unavailable)?
    } else {
        return Err(native_cmd_unavailable());
    };
    let canonical = std::fs::canonicalize(&path).map_err(|_| native_cmd_unavailable())?;
    if !is_native_executable(&canonical)
        || (!decl.allow_script_wrapper && is_script_wrapper(&canonical.to_string_lossy()))
    {
        return Err(native_cmd_unavailable());
    }
    // Keep ordinary platform path spelling; Windows native CLIs may reject
    // extended-length paths. The canonical target was checked above.
    let resolved = canonical.to_str().ok_or_else(native_cmd_unavailable)?;
    Ok(if cfg!(windows) {
        if let Some(unc) = resolved.strip_prefix(r"\\?\UNC\") {
            format!(r"\\{unc}")
        } else {
            resolved
                .strip_prefix(r"\\?\")
                .unwrap_or(resolved)
                .to_owned()
        }
    } else {
        resolved.to_owned()
    })
}

fn native_cmd_unavailable() -> core::Error {
    core::Error::new(
        ErrorCode::Unsupported,
        "command does not resolve to an installed native executable",
    )
}

fn resolved_profile_reader(
    harness: &str,
    pin: Option<&str>,
    deadline: Instant,
) -> core::Result<String> {
    let discovered;
    let cmd = if let Some(pin) = pin {
        pin
    } else {
        discovered = discover_cmd_for_harness(harness, deadline)?;
        discovered.as_deref().unwrap_or(harness)
    };
    resolve_native_executable(cmd, harness)
}

fn resolved_reader_version(
    cmd: &str,
    harness: &str,
    deadline: Instant,
) -> core::Result<Option<String>> {
    let decl = discovery_for(harness)?;
    let version = match decl.strategy {
        InstallStrategy::MetadataVersion(read) => read(Path::new(cmd)),
        _ => probe_native_version(cmd, deadline).ok().flatten(),
    };
    Ok(version)
}

/// Async `harness_installation` for Tokio handlers: the blocking inventory
/// read runs on the blocking pool. An interrupted pool (runtime shutdown)
/// reports the harness as not installed with its cause, like a failed
/// discovery, instead of stalling the handler.
pub(crate) async fn harness_installation_async(harness: &str) -> Value {
    let owned = harness.to_owned();
    let deadline = Instant::now() + discovery_budget();
    blocking_discovery(deadline, move || harness_installation(&owned, deadline))
        .await
        .unwrap_or_else(|error| installation_error(harness, error))
}

mod check_inventory;
pub(crate) use check_inventory::CheckInventory;

fn installation_error(harness: &str, error: core::Error) -> Value {
    json!({"harness": harness, "installed": false, "cmd": null, "version": null,
        "error": error.message, "code": error.code})
}

/// Blocking inventory. A shared deadline limits each next native probe.
pub(crate) fn harness_installation(harness: &str, deadline: Instant) -> Value {
    let read = || -> core::Result<Value> {
        let cmd = resolved_profile_reader(harness, None, deadline)?;
        let version = resolved_reader_version(&cmd, harness, deadline)?;
        Ok(json!({"harness": harness, "installed": true, "cmd": cmd, "version": version}))
    };
    read().unwrap_or_else(|error| installation_error(harness, error))
}

#[derive(Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct InstallationFingerprint {
    executables: Vec<VersionKey>,
    metadata_version: Option<String>,
}

impl InstallationFingerprint {
    pub(crate) fn first_program(&self) -> Option<&str> {
        self.executables.first().map(|key| key.program.as_str())
    }
}

/// Check the current installation without starting a native CLI. A ranked
/// adapter can change its choice when any of its candidates changes.
pub(crate) fn installation_fingerprint(
    harness: &str,
    deadline: Instant,
) -> Option<InstallationFingerprint> {
    let decl = discovery_for(harness).ok()?;
    let mut metadata_version = None;
    let executables = if matches!(decl.strategy, InstallStrategy::NewestVerified) {
        probe_candidate_paths_with((decl.candidates)().ok()?, |_| None)
            .into_iter()
            .map(|candidate| VersionKey::read(&candidate.cmd))
            .collect::<Option<Vec<_>>>()?
    } else {
        let discovered = discover_cmd_for_harness(harness, deadline).ok()?;
        let cmd =
            resolve_native_executable(discovered.as_deref().unwrap_or(harness), harness).ok()?;
        if let InstallStrategy::MetadataVersion(read) = decl.strategy {
            metadata_version = read(Path::new(&cmd));
        }
        vec![VersionKey::read(&cmd)?]
    };
    Some(InstallationFingerprint {
        executables,
        metadata_version,
    })
}

/// Memoized `<exe> --version` first lines: one passive discovery pass
/// (harness list, catalogue pages, routing checks) reuses the same
/// executable identity instead of relaunching every native CLI per page.
/// Entries expire after `VERSION_CACHE_TTL`; a changed installation is
/// re-probed on the next miss, so the refresh path stays deliberate without
/// starting native CLIs on every cached read.
const VERSION_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(300);
/// Bound on memoized executable identities.
const VERSION_CACHE_MAX: usize = 64;

#[derive(Clone, Hash, PartialEq, Eq, serde::Serialize)]
pub(crate) struct VersionKey {
    program: String,
    modified: Option<std::time::SystemTime>,
    size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    linux_file_revision: Option<(u64, u64, i64, i64)>,
}

impl VersionKey {
    pub(crate) fn for_reader(program: &str, harness: &str) -> Option<Self> {
        Self::read(&resolve_native_executable(program, harness).ok()?)
    }

    pub(crate) fn is_current(&self) -> bool {
        let Ok(metadata) = Path::new(&self.program).metadata() else {
            return false;
        };
        self.modified == metadata.modified().ok()
            && self.size == metadata.len()
            && self.linux_file_revision == linux_file_revision(&metadata)
    }

    pub(crate) fn read(program: &str) -> Option<Self> {
        let metadata = Path::new(program).metadata().ok()?;
        Some(Self {
            program: program.to_owned(),
            modified: metadata.modified().ok(),
            size: metadata.len(),
            linux_file_revision: linux_file_revision(&metadata),
        })
    }
}

type VersionResult = core::Result<Option<String>>;
type VersionCache = std::collections::HashMap<VersionKey, (Option<String>, Instant)>;

#[derive(Default)]
struct VersionProbes {
    cache: VersionCache,
    failures: std::collections::HashMap<VersionKey, DiscoveryFailure>,
    inflight: std::collections::HashMap<VersionKey, std::sync::Arc<InflightVersionProbe>>,
}

static VERSION_PROBES: std::sync::LazyLock<std::sync::Mutex<VersionProbes>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(VersionProbes::default()));

#[derive(Default)]
struct InflightVersionProbe {
    state: std::sync::Mutex<Option<VersionResult>>,
    ready: std::sync::Condvar,
}

enum VersionProbeRole {
    Cached(VersionResult),
    Leader(std::sync::Arc<InflightVersionProbe>),
    Follower(std::sync::Arc<InflightVersionProbe>),
}

fn probe_native_version(program: &str, deadline: Instant) -> VersionResult {
    discovery_remaining(deadline)?;
    let path = Path::new(program);
    if !path.is_absolute() || !is_native_executable(path) {
        return Err(native_cmd_unavailable());
    }
    let key = VersionKey::read(program).ok_or_else(native_cmd_unavailable)?;
    let leader = match version_inflight_join(&key) {
        VersionProbeRole::Cached(result) => return result,
        VersionProbeRole::Leader(probe) => probe,
        VersionProbeRole::Follower(probe) => return version_inflight_wait(&probe, deadline),
    };
    let result = probe_version_uncached(&key, deadline);
    // A caller that used up its own budget should not suppress a later probe.
    // The version command's own timeout still backs off.
    let caller_timed_out = result
        .as_ref()
        .is_err_and(|error| caller_discovery_timed_out(error, deadline));
    version_inflight_finish(key, &leader, result.clone(), caller_timed_out);
    result
}

fn version_inflight_join(key: &VersionKey) -> VersionProbeRole {
    let mut probes = VERSION_PROBES.lock_recover();
    if let Some((version, at)) = probes.cache.get(key)
        && at.elapsed() < VERSION_CACHE_TTL
    {
        return VersionProbeRole::Cached(Ok(version.clone()));
    }
    if let Some(failure) = probes.failures.get(key)
        && Instant::now() < failure.until
    {
        return VersionProbeRole::Cached(Err(failure.error.clone()));
    }
    if let Some(probe) = probes.inflight.get(key) {
        return VersionProbeRole::Follower(probe.clone());
    }
    let probe = std::sync::Arc::new(InflightVersionProbe::default());
    probes.inflight.insert(key.clone(), probe.clone());
    VersionProbeRole::Leader(probe)
}

fn version_inflight_wait(probe: &InflightVersionProbe, deadline: Instant) -> VersionResult {
    let mut state = probe.state.lock_recover();
    loop {
        let remaining = discovery_remaining(deadline)?;
        if let Some(result) = &*state {
            return result.clone();
        }
        let (next, _) = probe
            .ready
            .wait_timeout(state, remaining)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state = next;
    }
}

fn version_inflight_finish(
    key: VersionKey,
    probe: &InflightVersionProbe,
    result: VersionResult,
    caller_timed_out: bool,
) {
    let mut probes = VERSION_PROBES.lock_recover();
    probes.inflight.remove(&key);
    if let Ok(version) = &result {
        probes.failures.remove(&key);
        if probes.cache.len() >= VERSION_CACHE_MAX {
            probes
                .cache
                .retain(|_, (_, at)| at.elapsed() < VERSION_CACHE_TTL);
            if probes.cache.len() >= VERSION_CACHE_MAX {
                probes.cache.clear();
            }
        }
        probes.cache.insert(key, (version.clone(), Instant::now()));
    } else if let Err(error) = &result
        && !caller_timed_out
    {
        let failure = DiscoveryFailure::next(probes.failures.get(&key), error.clone());
        if !probes.failures.contains_key(&key)
            && probes.failures.len() >= VERSION_CACHE_MAX
            && let Some(oldest) = probes
                .failures
                .iter()
                .min_by_key(|(_, failure)| failure.until)
                .map(|(key, _)| key.clone())
        {
            probes.failures.remove(&oldest);
        }
        probes.failures.insert(key, failure);
    }
    *probe.state.lock_recover() = Some(result);
    probe.ready.notify_all();
}

fn probe_version_uncached(key: &VersionKey, deadline: Instant) -> VersionResult {
    let program = &key.program;
    crate::logging::record(
        &core::SecretPolicy::default(),
        "harness.version_probe",
        &[("method", "--version")],
        None,
    );
    let cwd = version_probe_directory(Path::new(program))?;
    let bytes = native_capture(
        program,
        &["--version"],
        Some(&cwd),
        deadline.min(Instant::now() + version_probe_timeout()),
    )?
    .filter(|capture| capture.status.success() && capture.stdout_complete)
    .map(|capture| capture.stdout);
    discovery_remaining(deadline)?;
    Ok(bytes.as_deref().and_then(|bytes| {
        let text = std::str::from_utf8(bytes).ok()?.lines().next()?.trim();
        (!text.is_empty() && text.len() <= 256).then(|| text.to_owned())
    }))
}

fn version_probe_directory(program: &Path) -> core::Result<PathBuf> {
    if let Some(directory) = program.parent().filter(|directory| directory.is_absolute()) {
        return Ok(directory.to_owned());
    }
    #[cfg(windows)]
    let directory = std::env::var_os("SystemRoot")
        .map(PathBuf::from)
        .filter(|root| root.is_absolute())
        .map(|root| root.join("System32"))
        .ok_or_else(|| {
            core::Error::new(
                ErrorCode::PlatformIo,
                "Windows system directory is unavailable",
            )
        })?;
    #[cfg(not(windows))]
    let directory = PathBuf::from("/");
    Ok(directory)
}

#[expect(
    clippy::disallowed_types,
    reason = "This discovery helper captures one native command through bounded custody."
)]
fn native_capture(
    program: &str,
    args: &[&str],
    cwd: Option<&Path>,
    deadline: Instant,
) -> core::Result<Option<crate::scripts::process::ProcessCapture>> {
    use crate::scripts::process::{ProcessFailure, ProcessOutcome, run_check_process};
    if !Path::new(program).is_absolute() || !is_native_executable(Path::new(program)) {
        return Ok(None);
    }
    use std::sync::Arc;

    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("native-discovery".to_owned())
            .spawn_scoped(scope, || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|_| {
                        core::Error::new(
                            ErrorCode::Unavailable,
                            "native discovery runtime could not start",
                        )
                    })?;
                runtime.block_on(async {
                    let budget = discovery_remaining(deadline)?;
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "This statement constructs a process owned by this module."
                    )]
                    let mut command = tokio::process::Command::new(program);
                    command
                        .args(args)
                        .env_clear()
                        .envs(minimal_plugin_environment());
                    if let Some(cwd) = cwd {
                        command.current_dir(cwd);
                    }
                    let (_cancel, cancellation) = tokio::sync::watch::channel(false);
                    match run_check_process(
                        command,
                        Vec::new(),
                        Arc::new(core::SecretPolicy::default()),
                        cancellation,
                        None,
                        Some(budget),
                    )
                    .await
                    {
                        ProcessOutcome::Completed(capture) => Ok(Some(capture)),
                        ProcessOutcome::Failed {
                            reason: ProcessFailure::Timeout,
                            ..
                        } => Err(discovery_timeout()),
                        _ => Ok(None),
                    }
                })
            })
            .ok()?
            .join()
            .ok()
    })
    .unwrap_or(Ok(None))
}

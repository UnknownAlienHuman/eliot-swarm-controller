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

use core::api::harness::{AdhocAccess, AdhocModel, HarnessCapabilities, ProfileCapabilities};
use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_plugin::install::{
    InstallDiscovery, InstallStrategy, discovery_for, find_on_path, is_native_executable,
    is_script_wrapper, linux_file_revision, local_roots, native_exe_name, parse_cli_version,
    path_search_dirs, probe_candidate_paths_with,
};
use eliot_plugin::session::split_provider_model;
use eliot_plugin::sync::LockExt;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

pub(crate) const ADHOC_PROFILE_PREFIX: &str = "adhoc-";

pub(crate) const DISCOVERY_BUDGET: std::time::Duration = std::time::Duration::from_secs(90);
use std::time::{Duration, Instant};

pub(crate) const DISCOVERY_RETRY_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const DISCOVERY_RETRY_MAX: Duration = Duration::from_secs(15 * 60);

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
                + (DISCOVERY_RETRY_INTERVAL * (1 << exponent)).min(DISCOVERY_RETRY_MAX),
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

/// Ad-hoc auth shape: only the OpenCode slice transfers a canonical auth
/// integration, so only it accepts `--auth`. The syntax mirrors the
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
/// Catalogue reads transfer no credential, so they resolve nothing; launches
/// always freeze `auth_integration` (explicit, defaulted, or refused).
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
/// `auth` is OpenCode-only: an explicit selector freezes verbatim, an
/// omitted one defaults to the model provider prefix when the native auth
/// list holds exactly that id, and anything else refuses before spawning.
/// Catalogue snapshots (`AdhocAuth::Skip`) never touch auth.
pub(crate) fn adhoc_snapshot(
    data_dir: &Path,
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
        AdhocAuth::Resolve(explicit) => Some(
            explicit
                .filter(|value| !value.trim().is_empty())
                .map(|value| validate_adhoc_auth(&harness, value))
                .transpose()?,
        ),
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
    let mut snapshot =
        crate::config::profile_snapshot(&harness, model.as_deref(), effort.as_deref());
    if let Some(cmd) = cmd {
        let validated = validate_profile_cmd(&profile_name, &harness, &cmd)?;
        if defaults.model == AdhocModel::ProviderIntegration
            && let Some(explicit) = auth
        {
            let selector = match explicit {
                Some(selector) => selector,
                None => {
                    let ids = core::api::HarnessCapabilities::of(&harness).auth_inventory
                        .and_then(|inventory| native_auth_ids(&validated, inventory, data_dir))
                        .ok_or_else(|| core::Error::new(
                            ErrorCode::ProfileError,
                            format!("ad-hoc {harness} launch needs --auth <integration>; the native auth list could not be read"),
                        ))?;
                    resolve_default_integration(&harness, model.as_deref(), &ids)?
                }
            };
            snapshot.insert("auth_integration".to_owned(), Value::from(selector));
        }
        snapshot.insert("cmd".to_owned(), Value::from(validated));
    } else if !matches!(discovery_for(&harness)?.strategy, InstallStrategy::ByName) {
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
    let native_subagents = crate::config::native_subagents_default(&harness).ok_or_else(|| {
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
    snapshot.insert(
        "capacity_scopes".to_owned(),
        json!([{"scope": format!("profile:{profile_name}")}]),
    );
    Ok(Value::Object(snapshot))
}

/// Ad-hoc cmd shape: one explicit executable path, never a shell command.
pub(crate) fn validate_native_cmd(profile: &str, cmd: &str) -> core::Result<String> {
    let cmd = crate::config::validate_executable_name(cmd).map_err(|class| {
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

/// Async `discover_cmd_for_harness` for Tokio handlers: candidate
/// enumeration plus the bounded `--version` probes runs on the blocking
/// pool, so slow native CLIs never stall async command/event service while
/// cached catalogue data already exists.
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

/// Whether `cmd` satisfies the harness's declared CLI identity gate.
/// Harnesses without an identity gate accept any resolved executable.
/// Adapter-owned declarations are registered in `eliot_plugin::install` by
/// the `eliot` composition root; the daemon holds no per-harness branch.
/// Resolve the installed executable from the owning plugin's declaration.
/// Codex's default launch keeps its native PATH resolution; readers pin the
/// resolved executable before probing.
fn discover_cmd_for_harness(harness: &str, deadline: Instant) -> core::Result<Option<String>> {
    discovery_remaining(deadline)?;
    let decl = discovery_for(harness)?;
    match decl.strategy {
        InstallStrategy::ByName => Ok(None),
        InstallStrategy::FirstExisting | InstallStrategy::MetadataVersion(_) => {
            discover_first_existing(&decl)
        }
        InstallStrategy::NewestVerified => {
            discover_newest_verified(&decl, deadline).map(|candidate| Some(candidate.cmd))
        }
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

/// Probe the enumerated candidates with `--version` and take the newest
/// parseable result. Filesystem hits are cheap, process launches are
/// bounded by the shared candidate cap.
fn discover_newest_verified(
    decl: &InstallDiscovery,
    deadline: Instant,
) -> core::Result<core::api::HarnessCandidate> {
    let paths = (decl.candidates)()?;
    let mut timed_out_version = None;
    let candidates = probe_candidate_paths_with(paths, |cmd| {
        match probe_native_version(cmd, None, deadline) {
            Ok(version) => version,
            Err(error) => {
                if error.code == ErrorCode::Timeout
                    && let Some(label_of) = decl.timeout_label
                    && let Some(labelled) =
                        label_of(cmd).and_then(|label| parse_cli_version(&label))
                {
                    timed_out_version = timed_out_version.max(Some(labelled));
                }
                None
            }
        }
    });
    discovery_remaining(deadline)?;
    let searched = (decl.searched)();
    let best = verified_candidate_from_candidates(&candidates)
        .ok_or_else(|| (decl.not_found)(!candidates.is_empty(), &searched))?;
    let version = best.version.as_deref().and_then(parse_cli_version);
    if let (Some(timeout_newer), Some(version)) = (decl.timeout_newer, version)
        && timed_out_version.is_some_and(|timed_out| timed_out > version)
    {
        return Err(timeout_newer());
    }
    Ok(best.clone())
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
        probe_native_version(cmd, None, deadline).ok().flatten()
    })
}

fn discover_ranked_candidate(
    harness: &str,
    deadline: Instant,
) -> core::Result<core::api::HarnessCandidate> {
    let decl = discovery_for(harness)?;
    if !matches!(decl.strategy, InstallStrategy::NewestVerified) {
        return Err(core::Error::new(
            ErrorCode::Unsupported,
            "native install declaration does not rank candidates",
        ));
    }
    discover_newest_verified(&decl, deadline)
}

fn verified_candidate_from_candidates(
    candidates: &[core::api::HarnessCandidate],
) -> Option<&core::api::HarnessCandidate> {
    // Discovery sorts parseable versions newest-first and leaves failed,
    // timed-out, or unparseable probes at the end. Skip those entries rather
    // than letting one obscure the newest version that was verified.
    candidates.iter().find(|candidate| {
        candidate
            .version
            .as_deref()
            .and_then(parse_cli_version)
            .is_some()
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

/// Build one shared refusal for an explicit pin that no longer resolves.
/// `replacement` is one bounded candidate from the same native discovery path
/// used for launch; the repair always omits `cmd` so future launches follow
/// the installed executable.
pub(crate) fn missing_profile_command_refusal(
    profile: &str,
    harness: &str,
    configured_cmd: &str,
    replacement: Option<&core::api::HarnessCandidate>,
) -> core::Error {
    let fallback = if crate::harness_capabilities::ProfileCapabilities::of(harness).latest_cmd {
        format!(
            "omit cmd from profiles.{profile} to follow the installed version, or use {}",
            claude_latest_settings_command(profile)
        )
    } else {
        format!("omit cmd from profiles.{profile} to follow the installed version")
    };
    let replacement_note = match replacement {
        Some(candidate) => {
            let version = candidate
                .version
                .as_deref()
                .map(|version| format!(" version {version}"))
                .unwrap_or_default();
            format!(
                "an installed native {harness}{version} was found at {}",
                core::display_path(&candidate.cmd)
            )
        }
        None => format!("no installed native {harness} replacement was discovered"),
    };
    core::AdmissionRefusal::ProfileCommand.error(format!(
        "{profile}: configured {harness} executable was not found at {}; {replacement_note}; {fallback}",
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
    resolve_profile_command_until(profile, harness, cmd, Instant::now() + DISCOVERY_BUDGET).await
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
    if crate::harness_capabilities::ProfileCapabilities::of(harness).latest_cmd {
        return resolve_ranked_profile_command_until(profile, harness, cmd, deadline).await;
    }
    let Some(cmd) = cmd else {
        return discover_profile_command_candidate(harness, deadline).await;
    };
    match reader_executable(cmd, harness, deadline).await {
        Ok((cmd, version)) => Ok(core::api::HarnessCandidate { cmd, version }),
        Err(_) if !profile_command_exists(cmd) => {
            let replacement = discover_profile_command_candidate(harness, deadline)
                .await
                .ok();
            Err(missing_profile_command_refusal(
                profile,
                harness,
                cmd,
                replacement.as_ref(),
            ))
        }
        Err(error) => Err(error),
    }
}

async fn discover_profile_command_candidate(
    harness: &str,
    deadline: Instant,
) -> core::Result<core::api::HarnessCandidate> {
    let harness = harness.to_owned();
    blocking_discovery(deadline, move || {
        let cmd = resolved_profile_reader(&harness, None, deadline)?;
        let version = resolved_reader_version(&cmd, &harness, deadline)?;
        Ok(core::api::HarnessCandidate { cmd, version })
    })
    .await?
}

async fn resolve_ranked_profile_command_until(
    profile: &str,
    harness: &str,
    cmd: Option<&str>,
    deadline: Instant,
) -> core::Result<core::api::HarnessCandidate> {
    let profile = profile.to_owned();
    let harness = harness.to_owned();
    let cmd = cmd.map(str::to_owned);
    blocking_discovery(deadline, move || {
        resolve_ranked_profile_command_sync(&profile, &harness, cmd.as_deref(), deadline)
    })
    .await?
}

fn resolve_ranked_profile_command_sync(
    profile: &str,
    harness: &str,
    cmd: Option<&str>,
    deadline: Instant,
) -> core::Result<core::api::HarnessCandidate> {
    if let Some(cmd) = cmd.filter(|cmd| !is_latest_selector(cmd)) {
        let cmd = validate_profile_cmd(profile, harness, cmd)?;
        if is_native_executable(Path::new(&cmd)) {
            return Ok(core::api::HarnessCandidate {
                version: probe_native_version(&cmd, None, deadline).ok().flatten(),
                cmd,
            });
        }
        let candidates = discover_ranked_candidates(harness, deadline);
        let replacement = verified_candidate_from_candidates(&candidates);
        return Err(missing_profile_command_refusal(
            profile,
            harness,
            &cmd,
            replacement,
        ));
    }

    discover_ranked_candidate(harness, deadline)
        .map_err(|error| core::Error::new(error.code, format!("{profile}: {}", error.message)))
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
    if let Some(best) = verified_candidate_from_candidates(candidates) {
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
/// Resolve the target once for the adapter's file proof and subsequent probes.
fn resolve_native_executable(cmd: &str, harness: &str) -> core::Result<String> {
    let decl = discovery_for(harness)?;
    let identity = decl.cli_identity;
    if let Some(matches_name) = identity
        && !matches_name(cmd)
    {
        return Err(decl
            .ide_unsupported
            .map_or_else(native_cmd_unavailable, |refused| refused(cmd)));
    }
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
    if let Some(matches_name) = identity
        && !matches_name(&canonical.to_string_lossy())
    {
        return Err(decl
            .ide_unsupported
            .map_or_else(native_cmd_unavailable, |refused| refused(cmd)));
    }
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

pub(crate) async fn reader_executable(
    cmd: &str,
    harness: &str,
    deadline: Instant,
) -> core::Result<(String, Option<String>)> {
    let cmd = cmd.to_owned();
    let harness = harness.to_owned();
    blocking_discovery(deadline, move || verify_reader(&cmd, &harness, deadline)).await?
}

fn verify_reader(
    cmd: &str,
    harness: &str,
    deadline: Instant,
) -> core::Result<(String, Option<String>)> {
    let cmd = resolved_profile_reader(harness, Some(cmd), deadline)?;
    let version = resolved_reader_version(&cmd, harness, deadline)?;
    Ok((cmd, version))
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

pub(crate) fn profile_executable_identity(
    harness: &str,
    pin: Option<&str>,
    deadline: Instant,
) -> Option<core::api::RouteExecutableIdentity> {
    let cmd = resolved_profile_reader(harness, pin, deadline).ok()?;
    VersionKey::read(&cmd, None)?.identity()
}

pub(crate) fn uses_qualified_executable(harness: &str) -> bool {
    discovery_for(harness).is_ok_and(|decl| {
        decl.version_identity
            .is_some_and(|identity| identity.qualify_file.is_some())
    })
}

fn qualification_required() -> core::Error {
    core::Error::new(
        ErrorCode::ProfileError,
        "the installed executable has no matching Owner qualification; run `swarm routes qualify` for its route",
    )
}

pub(crate) async fn resolve_qualified_executable(
    store: &crate::rpc_latency::StoreLock,
    profile: Option<&str>,
    harness: &str,
    cmd: Option<&str>,
    deadline: Instant,
) -> core::Result<core::api::HarnessCandidate> {
    let bindings = store.lock().await.qualified_executables(harness, profile)?;
    let harness = harness.to_owned();
    let pin = cmd.map(str::to_owned);
    blocking_discovery(deadline, move || {
        let mut current = profile_executable_identity(&harness, pin.as_deref(), deadline)
            .ok_or_else(native_cmd_unavailable)?;
        let binding = bindings
            .into_iter()
            .find(|binding| {
                binding
                    .target
                    .executable
                    .as_ref()
                    .is_some_and(|saved| saved.file_revision_matches(&current))
            })
            .ok_or_else(qualification_required)?;
        record_executable_digest(&mut current, deadline)?;
        if Some(&current) != binding.target.executable.as_ref() {
            return Err(qualification_required());
        }
        Ok(core::api::HarnessCandidate {
            cmd: current.path,
            version: binding.version,
        })
    })
    .await?
}

pub(crate) async fn verify_qualified_executable(
    executable: &core::api::RouteExecutableIdentity,
    deadline: Instant,
) -> core::Result<()> {
    let mut observed = executable.clone();
    let expected = executable
        .sha256
        .clone()
        .ok_or_else(qualification_required)?;
    blocking_discovery(deadline, move || {
        record_executable_digest(&mut observed, deadline)?;
        if observed.sha256.as_deref() != Some(expected.as_str()) {
            return Err(qualification_required());
        }
        Ok(())
    })
    .await?
}

pub(crate) fn record_executable_digest(
    executable: &mut core::api::RouteExecutableIdentity,
    deadline: Instant,
) -> core::Result<()> {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    const MAX_IMAGE_BYTES: u64 = 512 * 1024 * 1024;
    let path = Path::new(&executable.path);
    let canonical = path.canonicalize().map_err(|_| native_cmd_unavailable())?;
    if canonical != path || executable.size > MAX_IMAGE_BYTES {
        return Err(native_cmd_unavailable());
    }
    let read_identity = |metadata: &std::fs::Metadata| {
        VersionKey::from_metadata(&executable.path, None, metadata).identity()
    };
    let matches = |metadata: &std::fs::Metadata| {
        metadata.is_file()
            && read_identity(metadata)
                .is_some_and(|current| executable.file_revision_matches(&current))
    };
    let file = std::fs::File::open(path).map_err(|_| native_cmd_unavailable())?;
    if !file.metadata().is_ok_and(|metadata| matches(&metadata)) {
        return Err(qualification_required());
    }
    let mut reader = file.take(executable.size + 1);
    let mut buffer = [0; 64 * 1024];
    let mut hash = Sha256::new();
    let mut bytes = 0;
    loop {
        discovery_remaining(deadline)?;
        let len = reader
            .read(&mut buffer)
            .map_err(|_| native_cmd_unavailable())?;
        if len == 0 {
            break;
        }
        bytes += len as u64;
        hash.update(&buffer[..len]);
    }
    if bytes != executable.size || !path.metadata().is_ok_and(|metadata| matches(&metadata)) {
        return Err(qualification_required());
    }
    executable.sha256 = Some(
        hash.finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    );
    Ok(())
}

pub(crate) async fn profile_executable_version(
    executable: &core::api::RouteExecutableIdentity,
    harness: &str,
    deadline: Instant,
) -> core::Result<Option<String>> {
    let executable = executable.clone();
    let harness = harness.to_owned();
    blocking_discovery(deadline, move || {
        executable_version(&executable, &harness, deadline)
    })
    .await?
}

fn executable_version(
    executable: &core::api::RouteExecutableIdentity,
    harness: &str,
    deadline: Instant,
) -> core::Result<Option<String>> {
    let is_current = || {
        VersionKey::read(&executable.path, None)
            .and_then(|key| key.identity())
            .is_some_and(|current| executable.file_revision_matches(&current))
    };
    if !is_current() {
        return Err(native_cmd_unavailable());
    }
    let version = if uses_qualified_executable(harness) && executable.sha256.is_some() {
        // The Owner's route doctor verified the same payload against its publisher.
        probe_optional_native_version(&executable.path, None, deadline)?
    } else {
        resolved_reader_version(&executable.path, harness, deadline)?
    };
    if !is_current() {
        return Err(native_cmd_unavailable());
    }
    Ok(version)
}

fn resolved_reader_version(
    cmd: &str,
    harness: &str,
    deadline: Instant,
) -> core::Result<Option<String>> {
    let decl = discovery_for(harness)?;
    let version = match decl.strategy {
        InstallStrategy::MetadataVersion(read) => read(Path::new(cmd)),
        _ => probe_optional_native_version(cmd, Some(&decl), deadline)?,
    };
    if let Some(identity) = decl.version_identity
        && version.is_none()
    {
        return Err(core::Error::new(ErrorCode::Unsupported, identity.refusal));
    }
    Ok(version)
}

/// Resolve the newest verified reader and reuse its observed version.
pub(crate) async fn ranked_reader_executable(
    harness: &str,
    deadline: Instant,
) -> core::Result<core::api::HarnessCandidate> {
    let harness = harness.to_owned();
    blocking_discovery(deadline, move || {
        let best = discover_ranked_candidate(&harness, deadline)?;
        let cmd = resolve_native_executable(&best.cmd, &harness)?;
        Ok(core::api::HarnessCandidate {
            cmd,
            version: best.version.clone(),
        })
    })
    .await?
}

/// Async `harness_installation` for Tokio handlers: the blocking inventory
/// read runs on the blocking pool. An interrupted pool (runtime shutdown)
/// reports the harness as not installed with its cause, like a failed
/// discovery, instead of stalling the handler.
pub(crate) async fn harness_installation_async(harness: &str) -> Value {
    let owned = harness.to_owned();
    let deadline = Instant::now() + DISCOVERY_BUDGET;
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
        let executable = VersionKey::read(&cmd, None)
            .and_then(|key| key.identity())
            .ok_or_else(native_cmd_unavailable)?;
        let version = executable_version(&executable, harness, deadline)?;
        Ok(
            json!({"harness": harness, "installed": true, "cmd": cmd, "version": version,
            "executable": executable}),
        )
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
            .map(|candidate| VersionKey::read(&candidate.cmd, None))
            .collect::<Option<Vec<_>>>()?
    } else {
        let discovered = discover_cmd_for_harness(harness, deadline).ok()?;
        let cmd =
            resolve_native_executable(discovered.as_deref().unwrap_or(harness), harness).ok()?;
        if let InstallStrategy::MetadataVersion(read) = decl.strategy {
            metadata_version = read(Path::new(&cmd));
        }
        vec![VersionKey::read(&cmd, Some(&decl))?]
    };
    Some(InstallationFingerprint {
        executables,
        metadata_version,
    })
}

/// Bound on one `<exe> --version` probe: a hung native executable must not
/// stall `harness.list` for every harness.
const VERSION_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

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
    adapter_verification: Option<&'static str>,
}

impl VersionKey {
    fn identity(self) -> Option<core::api::RouteExecutableIdentity> {
        let modified = self.modified?.duration_since(std::time::UNIX_EPOCH).ok()?;
        Some(core::api::RouteExecutableIdentity {
            path: self.program,
            size: self.size,
            modified: (modified.as_secs(), modified.subsec_nanos()),
            linux_file_revision: self.linux_file_revision,
            sha256: None,
        })
    }

    pub(crate) fn modified_at_ms(&self) -> Option<i64> {
        let since_epoch = self.modified?.duration_since(std::time::UNIX_EPOCH).ok()?;
        i64::try_from(since_epoch.as_millis()).ok()
    }

    pub(crate) fn for_reader(program: &str, harness: &str) -> Option<Self> {
        Self::read(&resolve_native_executable(program, harness).ok()?, None)
    }

    pub(crate) fn is_current(&self) -> bool {
        let Ok(metadata) = Path::new(&self.program).metadata() else {
            return false;
        };
        self.modified == metadata.modified().ok()
            && self.size == metadata.len()
            && self.linux_file_revision == linux_file_revision(&metadata)
    }

    pub(crate) fn read(program: &str, verify: Option<&InstallDiscovery>) -> Option<Self> {
        let metadata = Path::new(program).metadata().ok()?;
        Some(Self::from_metadata(program, verify, &metadata))
    }

    fn from_metadata(
        program: &str,
        verify: Option<&InstallDiscovery>,
        metadata: &std::fs::Metadata,
    ) -> Self {
        Self {
            program: program.to_owned(),
            modified: metadata.modified().ok(),
            size: metadata.len(),
            linux_file_revision: linux_file_revision(metadata),
            adapter_verification: verify
                .filter(|decl| decl.version_identity.is_some())
                .map(|decl| decl.name),
        }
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

fn probe_optional_native_version(
    program: &str,
    verify: Option<&InstallDiscovery>,
    deadline: Instant,
) -> VersionResult {
    match probe_native_version(program, verify, deadline) {
        Err(error) if error.code == ErrorCode::Timeout && Instant::now() < deadline => Ok(None),
        result => result,
    }
}

fn probe_native_version(
    program: &str,
    verify: Option<&InstallDiscovery>,
    deadline: Instant,
) -> VersionResult {
    discovery_remaining(deadline)?;
    let path = Path::new(program);
    if !path.is_absolute() || !is_native_executable(path) {
        return Err(native_cmd_unavailable());
    }
    let key = VersionKey::read(program, verify).ok_or_else(native_cmd_unavailable)?;
    let leader = match version_inflight_join(&key) {
        VersionProbeRole::Cached(result) => return result,
        VersionProbeRole::Leader(probe) => probe,
        VersionProbeRole::Follower(probe) => return version_inflight_wait(&probe, deadline),
    };
    let result = probe_version_uncached(&key, verify, deadline);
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

fn probe_version_uncached(
    key: &VersionKey,
    verify: Option<&InstallDiscovery>,
    deadline: Instant,
) -> VersionResult {
    let program = &key.program;
    let identity = verify.and_then(|decl| decl.version_identity);
    if let Some(identity) = identity {
        let verified = identity
            .matches_file
            .is_some_and(|matches| matches(Path::new(program), deadline));
        discovery_remaining(deadline)?;
        if !verified {
            return Ok(None);
        }
        if !key.is_current() {
            return Err(native_cmd_unavailable());
        }
    }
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
        deadline.min(Instant::now() + VERSION_PROBE_TIMEOUT),
        &[],
    )?
    .filter(|capture| capture.status.success() && capture.stdout_complete)
    .map(|capture| capture.stdout);
    discovery_remaining(deadline)?;
    Ok(bytes.as_deref().and_then(|bytes| {
        let text = std::str::from_utf8(bytes).ok()?.lines().next()?.trim();
        (!text.is_empty()
            && text.len() <= 256
            && (identity.is_none() || parse_cli_version(text).is_some()))
        .then(|| text.to_owned())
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
    environment: &[(std::ffi::OsString, std::ffi::OsString)],
) -> core::Result<Option<crate::scripts::process::ProcessCapture>> {
    use crate::scripts::process::{ProcessFailure, ProcessOutcome, run_owned_process};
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
                        .envs(crate::router::minimal_plugin_environment())
                        .envs(environment.iter().map(|(name, value)| (name, value)));
                    if let Some(cwd) = cwd {
                        command.current_dir(cwd);
                    }
                    let (_cancel, cancellation) = tokio::sync::watch::channel(false);
                    match run_owned_process(
                        command,
                        Vec::new(),
                        budget,
                        Arc::new(core::SecretPolicy::default()),
                        cancellation,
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

/// Bound on one `<exe> auth list` read: a hung native executable must not
/// stall ad-hoc launch admission for every Owner.
const AUTH_LIST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Largest accepted `auth list` document. List output is metadata (hundreds
/// of bytes observed); anything larger is unreadable, never truncated.
const MAX_AUTH_LIST_BYTES: usize = 64 * 1024;

/// Read-only native integration ids from `<exe> auth list --format json
/// --standalone`. Harness capabilities may direct the reader to an Owner
/// login store under this daemon's data directory. Only nonsecret ids leave
/// this function; connection bodies stay unread. `None` when the helper
/// cannot be spawned, times out, exits non-zero, or its document is unreadable.
pub(crate) fn native_auth_ids(
    program: &str,
    inventory: eliot_core::api::harness::NativeAuthInventory,
    data_dir: &Path,
) -> Option<Vec<String>> {
    let environment = inventory
        .environment
        .map_or_else(Vec::new, |environment| environment(data_dir));
    let capture = native_capture(
        program,
        inventory.arguments,
        None,
        Instant::now() + AUTH_LIST_TIMEOUT,
        &environment,
    )
    .ok()
    .flatten()?;
    if !capture.status.success()
        || !capture.stdout_complete
        || capture.stdout.len() > MAX_AUTH_LIST_BYTES
    {
        return None;
    }
    (inventory.decode_ids)(&capture.stdout)
}

/// Human-countable integration list for refusal messages: ids only, no
/// secrets, bounded with a remainder count.
fn describe_integrations(ids: &[String]) -> String {
    const SHOWN: usize = 32;
    if ids.is_empty() {
        return "(none)".to_owned();
    }
    let shown: Vec<&str> = ids.iter().take(SHOWN).map(String::as_str).collect();
    let mut text = shown.join(", ");
    if ids.len() > SHOWN {
        text.push_str(&format!(" (+{} more)", ids.len() - SHOWN));
    }
    text
}

/// Default an omitted ad-hoc OpenCode auth selector to the model provider
/// prefix, but only on an exact native auth-list id match. Never picks
/// another provider's credential: a missing prefix, an absent model, or an
/// unreadable list refuses with a typed error naming `--auth` and the
/// available integration ids.
fn resolve_default_integration(
    harness: &str,
    model: Option<&str>,
    ids: &[String],
) -> core::Result<String> {
    let prefix = model
        .and_then(split_provider_model)
        .map(|(provider, _)| provider.to_owned());
    match prefix {
        Some(prefix) if ids.iter().any(|id| id == &prefix) => Ok(prefix),
        Some(prefix) => Err(core::Error::new(
            ErrorCode::ProfileError,
            format!(
                "ad-hoc {harness} launch needs --auth <integration> for provider '{prefix}'; available integrations: {}",
                describe_integrations(ids)
            ),
        )),
        None => Err(core::Error::new(
            ErrorCode::ProfileError,
            format!(
                "ad-hoc {harness} launch needs --auth <integration>; available integrations: {}",
                describe_integrations(ids)
            ),
        )),
    }
}

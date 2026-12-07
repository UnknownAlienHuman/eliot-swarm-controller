//! Adapter declarations and shared native profile helpers.

pub(crate) use eliot_core::api::HarnessCapabilities;
pub(crate) use eliot_core::api::harness::ProfileCapabilities;
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use serde::Serialize;
use serde_json::{Map as JsonMap, Value, json};

const MAX_CMD_LEN: usize = 1024;

pub(crate) fn profile_environments()
-> impl Iterator<Item = eliot_core::api::harness::ProfileEnvironment> {
    eliot_core::api::HarnessCapabilities::declarations()
        .iter()
        .map(|(_, caps)| caps.profile.environment)
}

pub fn native_subagents_policy(harness: &str) -> Option<NativeSubagentsPolicy> {
    ProfileCapabilities::of(harness).native_subagents_policy
}

/// Default native subagent policy for each supported harness.
pub(crate) fn native_subagents_default(harness: &str) -> Option<&'static str> {
    native_subagents_policy(harness).map(|policy| policy.default_value())
}

/// Start the frozen profile with its validated shared selectors. The wire
/// representation omits unselected model and effort on both launch paths.
pub(crate) fn profile_snapshot(
    harness: &str,
    model: Option<&str>,
    effort: Option<&str>,
) -> JsonMap<String, Value> {
    #[derive(Serialize)]
    struct Selectors<'a> {
        harness: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        model: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        effort: Option<&'a str>,
    }
    let Value::Object(fields) = json!(Selectors {
        harness,
        model,
        effort
    }) else {
        unreachable!("profile selectors serialize as an object");
    };
    fields
}

pub(crate) fn validate_executable_name(cmd: &str) -> Result<&str, &'static str> {
    let cmd = cmd.trim();
    if cmd.is_empty() || cmd.len() > MAX_CMD_LEN {
        return Err("must be 1-1024 characters");
    }
    const BACKSLASH: char = '\\';
    let file = cmd.rsplit(['/', BACKSLASH]).next().unwrap_or(cmd);
    let lower = file.to_ascii_lowercase();
    let stem = lower.strip_suffix(".exe").unwrap_or(&lower);
    const SHELLS: &[&str] = &[
        "sh",
        "bash",
        "dash",
        "zsh",
        "fish",
        "cmd",
        "powershell",
        "pwsh",
    ];
    let has_path_separator = cmd.contains('/') || cmd.contains(BACKSLASH);
    if SHELLS.contains(&stem)
        || (cmd.chars().any(char::is_whitespace)
            && (!has_path_separator || file.chars().any(char::is_whitespace)))
        || cmd.chars().any(char::is_control)
    {
        return Err("must name one executable path, not a shell command");
    }
    Ok(cmd)
}

pub(crate) fn qualification_version(
    harness: &str,
    version: &str,
) -> Option<(String, (u64, u64, u64), bool)> {
    let version = eliot_core::normalize_harness_version(harness, version);
    let (release, build) = version.split_once('+').unwrap_or((&version, ""));
    let (base, prerelease) = release.split_once('-').unwrap_or((release, ""));
    let valid_suffix = |suffix: &str| {
        suffix.split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
    };
    if (version.contains('+') && !valid_suffix(build))
        || (release.contains('-') && !valid_suffix(prerelease))
    {
        return None;
    }
    let number = eliot_plugin::install::parse_cli_version(base)?;
    if base != format!("{}.{}.{}", number.0, number.1, number.2) {
        return None;
    }
    let prerelease = !prerelease.is_empty()
        && !HarnessCapabilities::of(harness)
            .release_build_suffix
            .is_some_and(|is_release| is_release(prerelease));
    Some((version, number, prerelease))
}

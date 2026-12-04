//! Adapter declarations used by the daemon and the offline desktop editor.

pub(crate) use eliot_core::api::HarnessCapabilities;
pub(crate) use eliot_core::api::harness::ProfileCapabilities;
use eliot_core::api::native_profile::NativeSubagentsPolicy;

pub(crate) fn profile_environments()
-> impl Iterator<Item = eliot_core::api::harness::ProfileEnvironment> {
    eliot_core::api::HarnessCapabilities::declarations()
        .iter()
        .map(|(_, caps)| caps.profile.environment)
}

pub fn native_subagents_policy(harness: &str) -> Option<NativeSubagentsPolicy> {
    ProfileCapabilities::of(harness).native_subagents_policy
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

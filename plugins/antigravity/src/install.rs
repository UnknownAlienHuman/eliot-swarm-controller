//! Antigravity install discovery: the `agy` CLI serves both `acp`
//! (launch) and `models` (catalogue). The Electron app path is named only
//! for guidance and is never launched, executed or version-probed.

use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_core::api::harness::QuotaEvidence;
use eliot_plugin::install::{
    InstallDiscovery, InstallStrategy, cli_identity_matches, find_on_path, is_script_wrapper,
    local_roots,
};
use eliot_plugin::{native_transport::NativeLaunch, quota};
use serde_json::{Value, json};
use std::{
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub(crate) fn matches_cli_name(cmd: &str) -> bool {
    let install = crate::settings::load_or_defaults().install;
    cli_identity_matches(cmd, &install.cli_stem)
        // Linux bundles may expose the original archive entry as the canonical path.
        || (cfg!(all(target_os = "linux", target_arch = "x86_64"))
            && Path::new(cmd).is_absolute()
            && Path::new(cmd)
                .file_name()
                .is_some_and(|name| name == install.linux_alias.as_str()))
}

/// Local-roots-relative IDE subpath, named for guidance only when no CLI is
/// found. The IDE is never returned, executed or version-probed. Static
/// copy for the install declaration; keep in step with `install.ide_hint`
/// in `harness-defaults.toml`.
pub const IDE_HINT_SUBPATH: &[&str] = &["Programs", "Antigravity", "Antigravity.exe"];

/// Static copy for the shared quota projection, whose groups type is
/// `&'static`; keep in step with `quota.group_families` /
/// `quota.group_markers` in `harness-defaults.toml`.
const QUOTA_GROUPS: &[(&str, &[&str])] = &[("gemini", &["gemini"]), ("claude", &["claude", "gpt"])];

/// The native executable and platform environment of the accepted Runtime.
/// Callback credentials and arbitrary profile environment stay out of the
/// account metadata process.
pub(crate) struct RuntimeQuotaReader {
    program: OsString,
    environment: Vec<(OsString, OsString)>,
}

impl RuntimeQuotaReader {
    pub(crate) fn for_launch(launch: &NativeLaunch) -> Option<Self> {
        let entries = launch
            .environment
            .iter()
            .filter_map(|(name, value)| Some((name.to_str()?, !value.is_empty())));
        if has_external_route(entries) {
            return None;
        }
        let quota = crate::settings::load_or_defaults().quota;
        let environment = launch
            .environment
            .iter()
            .filter(|(name, _)| {
                let name = name.to_string_lossy();
                quota
                    .probe_env
                    .iter()
                    .chain(quota.probe_env_extra.iter())
                    .any(|allowed| env_name_eq(&name, allowed))
            })
            .cloned()
            .collect();
        Some(Self {
            program: launch.program.clone(),
            environment,
        })
    }

    pub(crate) async fn confirm_exhaustion(
        &self,
        model: &str,
    ) -> Option<core::ProviderRestriction> {
        let reading = read_quota(
            &self.program,
            self.environment
                .iter()
                .map(|(name, value)| (name.as_os_str(), value.as_os_str())),
        )
        .await
        .ok()?;
        let QuotaEvidence::Windows { applicable, .. } =
            quota_evidence(&reading["details"], Some(model))?
        else {
            return None;
        };
        let now = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_millis(),
        )
        .ok()?;
        let mut exhausted = applicable
            .iter()
            .map(|(window, _)| window)
            .filter(|window| {
                window.used_percent == Some(100.0)
                    && window.reset_ms.is_none_or(|reset| reset > now)
            })
            .peekable();
        exhausted.peek()?;
        // All exhausted windows must reset before admitting more work.
        let retry_after =
            exhausted.try_fold(now, |latest, window| Some(latest.max(window.reset_ms?)));
        Some(core::ProviderRestriction {
            kind: core::ProviderRestrictionKind::Quota,
            retry_after,
            code: Some(crate::settings::load_or_defaults().quota.confirmation_code),
            http_status: None,
        })
    }
}

/// Read only the structured Gemini and Claude quota groups returned by the
/// installed Antigravity CLI. The command's response text and invocation
/// telemetry are intentionally ignored.
pub async fn quota_read(raw: &Value) -> core::Result<Value> {
    let params = quota::decode(raw)?;
    let environment = params
        .environment
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(name, value)| value.as_str().map(|value| (name.as_str(), value)));
    if has_external_route(
        environment
            .clone()
            .map(|(name, value)| (name, !value.is_empty())),
    ) {
        return Ok(json!({
            "status":"unsupported",
            "note":"Antigravity external credentials select a different quota route",
            "details":{}
        }));
    }
    let program = params
        .profile
        .get("cmd")
        .and_then(Value::as_str)
        .filter(|cmd| matches_cli_name(cmd))
        .ok_or_else(|| quota::environment("Antigravity native executable is unavailable"))?;
    read_quota(
        OsStr::new(program),
        environment.map(|(name, value)| (OsStr::new(name), OsStr::new(value))),
    )
    .await
}

async fn read_quota<'a>(
    program: &OsStr,
    environment: impl IntoIterator<Item = (&'a OsStr, &'a OsStr)>,
) -> core::Result<Value> {
    let settings = crate::settings::load()?;
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs the bounded Antigravity quota reader."
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "This owned metadata process reads Antigravity quota."
    )]
    let mut command = tokio::process::Command::new(program);
    command
        .args(&settings.quota.args)
        .current_dir(std::env::temp_dir())
        .env_clear()
        .envs(environment)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    eliot_plugin::native_cli::hide_console(&mut command);

    let bytes = eliot_plugin::native_cli::run_bounded(
        command,
        settings.quota.output_limit,
        tokio::time::Instant::now() + Duration::from_secs(settings.quota.timeout_secs),
        &eliot_plugin::native_cli::BoundedReadLabels {
            start: "Antigravity usage reader could not start",
            deadline: "Antigravity usage read timed out",
            unreadable: "Antigravity usage output was unreadable",
            status: "Antigravity usage reader returned an error",
        },
    )
    .await
    .map_err(|error| {
        if error.code == ErrorCode::NativeSpawn {
            quota::environment("Antigravity native usage read is unavailable")
        } else {
            quota::provider("Antigravity native usage read failed")
        }
    })?;

    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| quota::provider("Antigravity usage returned invalid structured data"))?;
    project_quota(&value, &settings)
}

fn has_external_route<'a>(environment: impl IntoIterator<Item = (&'a str, bool)>) -> bool {
    let quota = crate::settings::load_or_defaults().quota;
    environment.into_iter().any(|(name, nonempty)| {
        nonempty
            && (quota
                .external_env_markers
                .iter()
                .any(|marker| env_name_eq(name, marker))
                || name
                    .get(..quota.gateway_env_prefix.len())
                    .is_some_and(|prefix| env_name_eq(prefix, &quota.gateway_env_prefix)))
    })
}

fn env_name_eq(left: &str, right: &str) -> bool {
    if cfg!(windows) {
        left.eq_ignore_ascii_case(right)
    } else {
        left == right
    }
}

fn project_quota(
    value: &Value,
    settings: &crate::settings::AntigravitySettings,
) -> core::Result<Value> {
    let quota_settings = &settings.quota;
    use eliot_core::api::harness::QuotaWindow;

    let command = value
        .get("command")
        .and_then(Value::as_object)
        .ok_or_else(|| quota::provider("Antigravity usage returned no recognized quota groups"))?;
    if command.get("name").and_then(Value::as_str)
        != quota_settings.args.first().map(String::as_str)
    {
        return Err(quota::provider(
            "Antigravity usage returned no recognized quota groups",
        ));
    }
    let groups = command
        .get("data")
        .and_then(|data| data.get("groups"))
        .and_then(Value::as_array)
        .filter(|groups| groups.len() <= quota_settings.max_groups)
        .ok_or_else(|| quota::provider("Antigravity usage returned no recognized quota groups"))?;

    let mut seen = vec![false; quota_settings.group_families.len()];
    let mut windows = Vec::new();
    for group in groups {
        let Some(name) = group.get("name").and_then(Value::as_str) else {
            continue;
        };
        let Some(index) = quota_group_index(name, &quota_settings.group_families) else {
            continue;
        };
        let family = &quota_settings.group_families[index];
        if seen[index] {
            return Err(quota::provider(
                "Antigravity usage returned duplicate quota groups",
            ));
        }
        seen[index] = true;
        let buckets = group
            .get("buckets")
            .and_then(Value::as_array)
            .filter(|buckets| buckets.len() <= quota_settings.max_buckets)
            .ok_or_else(|| quota::provider("Antigravity quota group was malformed"))?;
        let mut periods = [false; 2];
        for bucket in buckets {
            let Some(period) = bucket.get("window").and_then(Value::as_str) else {
                continue;
            };
            let (period_label, period_index, duration) =
                if period.eq_ignore_ascii_case(&quota_settings.weekly_name) {
                    (
                        quota_settings.weekly_label.as_str(),
                        1,
                        Some(quota_settings.weekly_duration_mins),
                    )
                } else if is_short_quota_window(period, quota_settings) {
                    (quota_settings.short_window_label.as_str(), 0, None)
                } else {
                    continue;
                };
            if periods[period_index] {
                return Err(quota::provider(
                    "Antigravity quota group returned a duplicate quota window",
                ));
            }
            let remaining = bucket
                .get("remaining_fraction")
                .and_then(Value::as_f64)
                .filter(|remaining| remaining.is_finite() && (0.0..=1.0).contains(remaining))
                .ok_or_else(|| quota::provider("Antigravity quota window was malformed"))?;
            let reset = quota::reset(bucket.get("reset_time"));
            windows.push(QuotaWindow {
                label: format!("{family} {period_label}"),
                used_percent: (1.0 - remaining) * 100.0,
                resets_at_ms: reset,
                window_duration_mins: duration,
            });
            periods[period_index] = true;
        }
        if !periods.into_iter().all(|present| present) {
            return Err(quota::provider(
                "Antigravity quota group omitted a recognized quota window",
            ));
        }
    }
    if !seen.into_iter().all(|present| present) {
        return Err(quota::provider(
            "Antigravity usage returned no recognized quota groups",
        ));
    }

    let windows = windows
        .into_iter()
        .map(|window| {
            json!({
                "label":window.label,
                "usedPercent":window.used_percent,
                "resetsAtMs":window.resets_at_ms,
                "windowDurationMins":window.window_duration_mins
            })
        })
        .collect();
    // `quota::result` names the source with a `&'static str`; build the
    // label from the settings once and keep it for the process.
    static SOURCE: std::sync::OnceLock<&'static str> = std::sync::OnceLock::new();
    let source = SOURCE.get_or_init(|| {
        Box::leak(
            format!(
                "{} {}",
                settings.install.cli_stem,
                quota_settings.args.join(" ")
            )
            .into_boxed_str(),
        )
    });
    quota::result(windows, source)
}

fn is_short_quota_window(value: &str, quota: &crate::settings::Quota) -> bool {
    let value = value.trim().to_ascii_lowercase();
    value.contains(&quota.short_window_contains)
        || quota
            .short_window_suffix
            .chars()
            .next()
            .is_some_and(|suffix| value.ends_with(suffix))
        || value == quota.short_window_equals
}

/// Upstream group names can include model qualifiers. Retain only the
/// provider family and never expose those raw labels in quota details.
fn quota_group_index(name: &str, families: &[String]) -> Option<usize> {
    let name = name.to_ascii_lowercase();
    let mut matched = None;
    for (index, family) in families.iter().enumerate() {
        if name.contains(family.as_str()) {
            if matched.is_some() {
                return None;
            }
            matched = Some(index);
        }
    }
    matched
}

pub fn quota_evidence(details: &Value, model: Option<&str>) -> Option<QuotaEvidence> {
    let label = crate::settings::load_or_defaults().quota.short_window_label;
    quota::projection::window_evidence(details, QUOTA_GROUPS, &[label.as_str()], model)
}

pub fn quota_usage_windows(
    details: &Value,
    now: i64,
) -> Vec<eliot_core::api::harness::QuotaWindowBounds> {
    let label = crate::settings::load_or_defaults().quota.short_window_label;
    quota::projection::account_usage_windows_with_periods(details, now, &[label.as_str()])
}

/// The Antigravity install declaration read by shared install code.
pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: "antigravity",
        model_hold_revision: None,
        exe_stems: &["agy"],
        strategy: InstallStrategy::FirstExisting,
        allow_script_wrapper: false,
        ide_hint_subpath: Some(IDE_HINT_SUBPATH),
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: Some(ide_missing_error),
    }
}

pub(crate) fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    let install = crate::settings::load()?.install;
    if let Some(found) = find_on_path(&install.cli_file).or_else(|| find_on_path(&install.cli_stem))
    {
        let path = found.to_string_lossy().into_owned();
        if !is_script_wrapper(&path) && Path::new(&path).is_absolute() {
            return Ok(vec![found]);
        }
    }
    Ok(Vec::new())
}

fn searched_locations() -> Vec<String> {
    let install = crate::settings::load_or_defaults().install;
    let mut searched: Vec<String> = vec![format!("{} on PATH", install.cli_file)];
    if cfg!(not(windows)) {
        searched.push(format!("{} on PATH", install.cli_stem));
    }
    // An IDE-only install is reported with actionable guidance: name where
    // the IDE was seen so the message points at the fix without launching it.
    for local in local_roots() {
        let mut native = local;
        for segment in &install.ide_hint {
            native = native.join(segment);
        }
        searched.push(native.to_string_lossy().into_owned());
    }
    searched
}

fn not_found_error(_any_candidates: bool, searched: &[String]) -> core::Error {
    core::Error::new(
        ErrorCode::Unsupported,
        format!(
            "antigravity native executable was not found; searched {}",
            searched.join(", ")
        ),
    )
}

/// Error for an `agy`-less install. The IDE path, when seen, is named for
/// guidance only: it is never returned, executed or version-probed.
fn ide_missing_error(ide: &str, searched: &[String]) -> core::Error {
    core::Error::new(
        ErrorCode::Unsupported,
        format!(
            "antigravity native CLI `agy` was not found on PATH; the Antigravity IDE at {ide} does not implement the required native ACP/model CLI and is never launched for discovery. Install the `agy` CLI and put it on PATH; searched {}",
            searched.join(", ")
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_quota_groups_and_ide_hint_match_settings_defaults() {
        let defaults = crate::settings::defaults();
        let groups: Vec<(&str, Vec<&str>)> = QUOTA_GROUPS
            .iter()
            .map(|(family, markers)| (*family, markers.to_vec()))
            .collect();
        let expected: Vec<(&str, Vec<&str>)> = defaults
            .quota
            .group_families
            .iter()
            .zip(defaults.quota.group_markers.iter())
            .map(|(family, markers)| {
                (
                    family.as_str(),
                    markers.iter().map(String::as_str).collect::<Vec<_>>(),
                )
            })
            .collect();
        assert_eq!(groups, expected);
        assert_eq!(
            defaults
                .install
                .ide_hint
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            IDE_HINT_SUBPATH.to_vec()
        );
    }
}

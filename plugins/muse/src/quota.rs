//! Translation of the vendor's one-shot subscription allowance command.

#[cfg(not(windows))]
use eliot_core::ErrorCode;
use eliot_core::api::harness::{QuotaEvidence, QuotaWindowBounds};
use eliot_plugin::quota;
use serde_json::Value;

pub(crate) fn route_refusal(profile: &Value, environment: &Value) -> Option<&'static str> {
    let settings = crate::settings::load_or_defaults();
    let alternate_route_names: Vec<&str> = settings
        .env
        .alternate_route
        .iter()
        .map(String::as_str)
        .collect();
    let alternate_route = profile.get("api_key_env").is_some_and(Value::is_string)
        || eliot_plugin::quota::has_nonempty_env_marker(environment, &alternate_route_names)
        || environment
            .as_object()
            .into_iter()
            .flatten()
            .any(|(name, value)| {
                name.eq_ignore_ascii_case(&settings.quota.credential_backend_env)
                    && value.as_str().is_some_and(|backend| {
                        !matches!(backend, "")
                            && backend != settings.quota.credential_backend_file_value
                    })
            });
    alternate_route.then_some("Muse allowance requires the profile's native file-backed sign-in")
}

#[cfg(not(windows))]
pub(crate) async fn read(_: eliot_plugin::protocol::QuotaReadParams) -> eliot_core::Result<Value> {
    Err(eliot_core::Error::new(
        ErrorCode::Unsupported,
        "Muse usage --json requires the Windows vendor launcher",
    ))
}

#[cfg(windows)]
pub(crate) async fn read(
    params: eliot_plugin::protocol::QuotaReadParams,
) -> eliot_core::Result<Value> {
    use eliot_plugin::native_cli::{BoundedReadLabels, run_bounded_with_stderr};
    use std::time::Duration;
    use tokio::time::Instant;

    if let Some(reason) = route_refusal(&params.profile, &params.environment) {
        return Err(quota::environment(reason));
    }
    let settings = crate::settings::load()?;
    let quota_settings = &settings.quota;
    let binary = crate::install::verified_quota_binary()?;
    let environment = params
        .environment
        .as_object()
        .ok_or_else(|| quota::environment("Muse quota environment is unavailable"))?;
    #[expect(
        clippy::disallowed_methods,
        reason = "The Muse allowance reader bounds and owns this metadata process."
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "The command is executed within the daemon-owned metadata plugin."
    )]
    let mut command = tokio::process::Command::new(&binary);
    command
        .env_clear()
        .envs(environment.iter().filter_map(|(name, value)| {
            let upper = name.to_ascii_uppercase();
            if quota_settings
                .strip_env_prefixes
                .iter()
                .any(|prefix| upper.starts_with(prefix.as_str()))
            {
                return None;
            }
            value.as_str().map(|value| (name, value))
        }))
        .env(
            &quota_settings.credential_backend_env,
            &quota_settings.credential_backend_file_value,
        )
        .env(&quota_settings.login_env, &quota_settings.login_value)
        .env(
            &quota_settings.no_auto_update_env,
            &quota_settings.no_auto_update_value,
        )
        .args(&quota_settings.args);
    if let Some(channel) = crate::install::installed_channel() {
        command.env(&quota_settings.channel_env, channel);
    }
    let logged_out = quota_settings.logged_out_text.as_str();
    const FAILED_EXIT: &str = "Muse allowance process returned an error";
    match run_bounded_with_stderr(
        command,
        quota_settings.max_output_bytes,
        Instant::now() + Duration::from_secs(quota_settings.timeout_secs),
        &BoundedReadLabels {
            start: "Muse allowance process could not start",
            deadline: "Muse allowance read timed out",
            unreadable: "Muse allowance output was unreadable",
            status: FAILED_EXIT,
        },
        &eliot_core::SecretPolicy::default(),
    )
    .await
    {
        Ok(bytes) => project(&bytes, quota_settings),
        Err(error)
            if error.message.as_str() == FAILED_EXIT
                && error.diagnostics.iter().any(|diagnostic| {
                    diagnostic.snapshot.text.lines().any(|line| {
                        line.trim()
                            .strip_prefix(quota_settings.usage_error_prefix.as_str())
                            == Some(logged_out)
                    })
                }) =>
        {
            Err(unavailable(logged_out, quota_settings))
        }
        Err(mut error) => {
            error.diagnostics.clear();
            Err(error)
        }
    }
}

#[cfg(windows)]
fn project(bytes: &[u8], settings: &crate::settings::Quota) -> eliot_core::Result<Value> {
    use eliot_core::api::harness::QuotaWindow;
    use serde_json::json;

    let usage: Value = serde_json::from_slice(bytes)
        .map_err(|_| quota::provider("Muse returned an invalid allowance response"))?;
    if usage[settings.schema_field.as_str()].as_u64() != Some(settings.schema_version) {
        return Err(quota::provider("Muse returned an unknown allowance schema"));
    }
    let allowance = &usage[settings.allowance_field.as_str()];
    if let Some(reason) = [
        &usage[settings.reason_field.as_str()],
        &allowance[settings.reason_field.as_str()],
    ]
    .into_iter()
    .find(|reason| !reason.is_null())
    {
        let reason = reason
            .as_str()
            .map(str::trim)
            .filter(|text| !text.is_empty());
        return Err(unavailable(
            reason.unwrap_or("Muse reported no subscription allowance"),
            settings,
        ));
    }
    let windows: Vec<_> = settings
        .windows
        .iter()
        .filter_map(|definition| {
            let window = &allowance[definition.key.as_str()];
            let used_percent = window[settings.used_percent_field.as_str()]
                .as_f64()
                .filter(|used| used.is_finite() && *used >= 0.0)?;
            Some(QuotaWindow {
                label: definition.label.clone(),
                used_percent,
                resets_at_ms: window[settings.resets_at_field.as_str()]
                    .as_i64()
                    .filter(|at| *at >= 0),
                window_duration_mins: Some(definition.duration_mins),
            })
        })
        .collect();
    if windows.is_empty() {
        return Err(quota::provider(
            "Muse reported no subscription allowance windows",
        ));
    }
    let source = if allowance[settings.source_field.as_str()].as_str()
        == Some(settings.mint_source.as_str())
    {
        settings.mint_source.as_str()
    } else {
        settings.source_fallback.as_str()
    };
    let mut details = json!({
        "state":"ready", "origin":"provider", "source":source, "windows":windows,
    });
    if let Some(at) = allowance[settings.as_of_field.as_str()]
        .as_i64()
        .filter(|at| *at >= 0)
    {
        details["observedAtMs"] = json!(at);
    }
    if let Some(tier) = allowance[settings.tier_field.as_str()]
        .as_str()
        .filter(|value| {
            !value.trim().is_empty()
                && value.len() <= settings.tier_max_chars
                && !value.chars().any(char::is_control)
        })
    {
        details["tier"] = json!(tier);
    }
    Ok(json!({"details":details}))
}

#[cfg(windows)]
fn unavailable(reason: &str, settings: &crate::settings::Quota) -> eliot_core::Error {
    let normalized = reason.to_ascii_lowercase().replace(['_', '-'], " ");
    if settings
        .logged_out_prefixes
        .iter()
        .any(|prefix| normalized.starts_with(prefix.as_str()))
        || settings.logged_out_words.contains(&normalized)
    {
        return quota::environment("Muse usage requires native sign-in")
            .with_code(eliot_core::ErrorCode::AuthRequired);
    }
    let reason = reason.split_whitespace().collect::<Vec<_>>().join(" ");
    let reason = eliot_core::bound_chars(
        &eliot_core::redact_secret_shapes(&reason),
        settings.reason_max_chars,
    );
    quota::provider("Muse subscription allowance unavailable").with_message(reason)
}

pub(crate) fn quota_evidence(details: &Value, model: Option<&str>) -> Option<QuotaEvidence> {
    let windows = usage_window_set(details)?;
    let complete = windows.len() == 2;
    let applicable = windows
        .into_iter()
        .filter_map(|raw| {
            let (window, mapping) = quota::projection::mapped_window(raw, &[], &[], model)?;
            Some((window, mapping))
        })
        .collect();
    Some(QuotaEvidence::Windows {
        applicable,
        complete,
    })
}

/// Account usage bounds from the live `windows` array; anything else has none.
pub(crate) fn quota_usage_windows(details: &Value, now: i64) -> Vec<QuotaWindowBounds> {
    quota::projection::account_usage_windows(details, now)
}

/// Quota windows from the live `windows` array.
fn usage_window_set(details: &Value) -> Option<Vec<&Value>> {
    let windows = details["windows"]
        .as_array()
        .filter(|windows| !windows.is_empty())?;
    Some(windows.iter().collect())
}

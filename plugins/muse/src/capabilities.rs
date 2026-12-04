//! Muse native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocEffort, LaunchDefaultPolicy, ModelReaderOptions, NativeAccessBounds, NativeAuthCapability,
    NativeAuthCheck, NativeAuthCommand, NativeAuthInvocation, NativeAuthState, NativeQuotaReadback,
    NativeRoute, ProfileCapabilities, ProfileFieldDeclaration, RetainedQuotaReadback,
};
use eliot_core::api::native_profile::{COMMON_EFFORTS, NativeSubagentsPolicy};
use eliot_core::api::{
    ConfigureSessionMode, HarnessCapabilities, OwnerRulesDeliveryMethod, TaskRouteCapability,
};
use eliot_core::{InjectPoint, McpPolicy};
use eliot_plugin::capabilities::{adhoc_launch, quota_readback, sandbox_permissions};
use serde_json::Value;

const ALTERNATE_ROUTE: &[&str] = &[
    "MUSE_AUTH_PATH",
    "MUSE_CONFIG_DIR",
    "MUSE_API_KEY",
    "MUSE_BASE_URL",
    "META_API_KEY",
    "META_BASE_URL",
    "TBH_API_KEY",
    "TBH_BASE_URL",
];
const MUSE_PERMISSION_VALUES: &[&str] = &["workspace-write", "danger-full-access"];

pub(crate) fn route_refusal(profile: &Value, environment: &Value) -> Option<&'static str> {
    let alternate_route = profile.get("api_key_env").is_some_and(Value::is_string)
        || eliot_plugin::quota::has_nonempty_env_marker(environment, ALTERNATE_ROUTE)
        || environment
            .as_object()
            .into_iter()
            .flatten()
            .any(|(name, value)| {
                name.eq_ignore_ascii_case("TBH_CREDENTIAL_BACKEND")
                    && value
                        .as_str()
                        .is_some_and(|backend| !matches!(backend, "" | "file"))
            });
    alternate_route.then_some("Muse allowance requires the profile's native file-backed sign-in")
}

pub fn declaration() -> HarnessCapabilities {
    HarnessCapabilities {
        task_route_minimum: Some([1, 4, 25]),
        task_external_adoption: cfg!(windows),
        task_route_requires_shell_identity: true,
        task_route_qualified_permissions: Some(&["danger-full-access"]),
        task_route_capabilities: &[
            TaskRouteCapability::StartWithExplicitEnvironment,
            TaskRouteCapability::StructuredTurnCompletion,
            TaskRouteCapability::Stop,
            TaskRouteCapability::ReadSessionById,
            TaskRouteCapability::ResumeSessionById,
        ],
        release_build_suffix: Some(is_release_build_suffix),
        catalogue_provider: eliot_core::api::harness::CatalogueProvider::Fixed("meta"),
        instruction_inventory: crate::instructions::INSTRUCTION_INVENTORY,
        model_login_source: Some(eliot_core::api::harness::ModelLoginSource::Files {
            root_env: "XDG_CONFIG_HOME",
            default_root: ".config",
            files: &["muse/auth.json", "muse/settings.json"],
        }),
        model_catalogue_presentation: Some(
            crate::catalog_presentation::model_catalogue_presentation,
        ),
        native_auth: Some(NativeAuthCapability {
            login: Some(NativeAuthCommand {
                resolve: || auth_command(&["login"]),
            }),
            signed_in_check: Some(NativeAuthCheck {
                command: NativeAuthCommand {
                    resolve: || auth_command(&["usage", "--json"]),
                },
                classify: classify_auth_status,
            }),
        }),
        native_route: NativeRoute::FixedCredential("ambient"),
        profile: ProfileCapabilities {
            fields: &[
                ProfileFieldDeclaration {
                    key: "effort",
                    label: "Effort",
                    values: &COMMON_EFFORTS,
                    use_catalogue_efforts: true,
                },
                ProfileFieldDeclaration {
                    key: "approval",
                    label: "Approval",
                    values: &crate::MUSE_APPROVALS,
                    use_catalogue_efforts: false,
                },
                ProfileFieldDeclaration {
                    key: "permissions",
                    label: "Permissions",
                    values: MUSE_PERMISSION_VALUES,
                    use_catalogue_efforts: false,
                },
            ],
            named_profile: Some(crate::profile_config::MAPPING),
            environment: eliot_core::api::harness::ProfileEnvironment {
                auth_scope: &["MUSE_AUTH_PATH", "META_API_KEY"],
                managed_update: &["MUSE_NO_AUTO_UPDATE", "MUSE_UPDATE_INTERVAL_SECONDS"],
                forwarded_update: Some("MUSE_UPDATE_INTERVAL_SECONDS"),
                protected_env: &["MUSE_CONFIG_DIR"],
                protected_home_paths: &[".muse"],
                protected_cleanup_names: &[".muse"],
                ..Default::default()
            },
            approval_field: Some("approval"),
            native_subagents_policy: Some(NativeSubagentsPolicy::allow_by_default()),
            ..ProfileCapabilities::default()
        },
        model_reader: ModelReaderOptions {
            budget_seconds: Some(60),
            ..ModelReaderOptions::default()
        },
        quota_readback: Some(NativeQuotaReadback {
            method: "usage --json",
            unsupported_note: Some(
                "Muse usage --json requires the installed Windows vendor launcher",
            ),
            ..quota_readback(
                crate::quota::quota_evidence,
                crate::quota::quota_usage_windows,
                crate::allowance::source_note,
            )
        }),
        external_route: Some(route_refusal),
        adhoc_effort: Some(AdhocEffort::Freeform),
        adhoc_launch: Some(adhoc_launch(
            sandbox_permissions(
                true,
                "approval",
                ["onRequest", "promptUnmatched", "allowAll"],
            ),
            McpPolicy::Inherit,
        )),
        documentation_section: Some("docs/harnesses/muse.md#usage-attribution"),
        native_access_bounds: Some(native_access_bounds),
        data_root_only_mcp: true,
        owner_rules_delivery: OwnerRulesDeliveryMethod::FirstInput,
        project_instruction_read: crate::instructions::PROJECT_READ,
        defer_harness_check: true, // #949
        resume_config: true,
        resume_previous_turn: true,
        compact: true,
        stream_failure_closes_input: true,
        launch_default_policy: LaunchDefaultPolicy::OmitForServerDefault,
        guard_refusal_point: Some(InjectPoint::ActiveTurn),
        guard_refusal_choice_error: Some("Muse guarded request offers multiple refusal options"),
        configure_invalid_effort: Some("Muse effort is not a supported reasoning tier"),
        allowed_configure_efforts: Some(&crate::native::types::REASONING_EFFORT_TIERS),
        configure_session_mode: ConfigureSessionMode::WhenModelPresent,
        configure_requires_idle_turn: true,
        configure_carries_previous_overlay: true,
        configure_effort_per_turn_overlay: true,
        configure_resolution_readback: true,
        configure_reports_accepted_model: true,
        provider_response_model_verification: true,
        configure_reports_effort_verification: true,
        retained_quota: Some(RetainedQuotaReadback {
            account_key: crate::allowance::account_key,
            source: crate::allowance::STREAM_SOURCE,
            unavailable: crate::allowance::unavailable,
        }),
        view_projection_recovery: Some(eliot_core::api::harness::ViewProjectionRecovery {
            unavailable_prefix: VIEW_UNAVAILABLE_REASON_PREFIX,
            unresolved_reason: "Muse native view recovery did not prove live delivery after the recorded gap",
        }),
        native_child_families: &["turn"],
        native_child_history_refusal: Some(
            "native history is unsupported for Muse child observations",
        ),
        executable_stems: &["muse"],
        version_prefixes: &["muse-code", "muse"],
        session_input_includes_cache_reads: true,
        detached_runtime: true,
        ..HarnessCapabilities::default()
    }
}

fn is_release_build_suffix(suffix: &str) -> bool {
    // The native executable reports released builds as, for example, 1.4.25-R9361.1.
    suffix
        .strip_prefix('r')
        .and_then(|suffix| suffix.split_once('.'))
        .is_some_and(|(build, revision)| {
            [build, revision]
                .into_iter()
                .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
        })
}

#[cfg(windows)]
fn auth_command(args: &[&str]) -> Option<NativeAuthInvocation> {
    use std::path::{Path, PathBuf};

    let launcher = Path::new(crate::install::LAUNCHER_DIR).join(".muse-launcher.ps1");
    // Calling the vendor's launcher directly preserves the subcommand position.
    // The installed CMD shim prepends TUI flags to usage on some installations.
    let powershell = [
        ("ProgramFiles", r"PowerShell\7\pwsh.exe"),
        (
            "SystemRoot",
            r"System32\WindowsPowerShell\v1.0\powershell.exe",
        ),
    ]
    .into_iter()
    .filter_map(|(root, exe)| Some(PathBuf::from(std::env::var_os(root)?).join(exe)))
    .find(|path| path.is_absolute() && path.is_file())?;
    if !launcher.is_file() {
        return None;
    }
    let mut argv = vec![
        "-NoProfile".into(),
        "-File".into(),
        launcher.into_os_string(),
    ];
    argv.extend(args.iter().copied().map(std::ffi::OsString::from));
    Some((powershell, argv))
}

#[cfg(not(windows))]
fn auth_command(args: &[&str]) -> Option<NativeAuthInvocation> {
    let exe = eliot_plugin::install::find_on_path("muse").filter(|path| path.is_absolute())?;
    Some((exe, args.iter().copied().map(Into::into).collect()))
}

fn classify_auth_status(code: Option<i32>, stdout: &[u8], stderr: &[u8]) -> NativeAuthState {
    if code == Some(0)
        && serde_json::from_slice::<Value>(stdout).is_ok_and(|value| value["allowance"].is_object())
    {
        return NativeAuthState::SignedIn;
    }
    if code == Some(1)
        && [stdout, stderr].into_iter().any(|bytes| {
            std::str::from_utf8(bytes).is_ok_and(|text| {
                text.lines()
                    .any(|line| line.trim().starts_with("muse usage: not logged in:"))
            })
        })
    {
        return NativeAuthState::SignedOut;
    }
    NativeAuthState::Unknown
}

fn native_access_bounds(snapshot: &Value) -> Option<NativeAccessBounds> {
    match (
        snapshot["permissions"].as_str()?,
        snapshot["approval"].as_str(),
    ) {
        ("danger-full-access", _) => Some((3, 3)),
        ("workspace-write", Some("onRequest" | "denyUnmatched")) => Some((1, 1)),
        ("workspace-write", Some("promptUnmatched" | "allowAll")) => Some((2, 2)),
        ("workspace-write", None) => Some((1, 2)),
        _ => None,
    }
}

pub(super) const VIEW_UNAVAILABLE_REASON_PREFIX: &str = "Muse native view is unavailable";

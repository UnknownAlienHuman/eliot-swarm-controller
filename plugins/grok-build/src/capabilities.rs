use eliot_core::api::{
    ConfigureSessionMode, HarnessCapabilities,
    harness::{
        AdhocEffort, AdhocLaunchDefaults, AdhocPermissions, CatalogueProvider,
        NativeAuthCapability, NativeAuthCheck, NativeAuthCommand, NativeAuthInvocation,
        NativeAuthState, NativeQuotaReadback, NativeRoute, ProfileCapabilities, ProfileEnvironment,
        ProfileFieldDeclaration,
    },
    native_profile::{NativeProfileMapping, NativeSubagentsPolicy, ProfileEffort},
};
use eliot_core::{ErrorCode, InjectPoint, McpPolicy};
use eliot_plugin::{
    capabilities::{
        absolute_native_command_refusal, adhoc_launch, leak_one, leak_str, leak_strs,
        quota_readback, reject_unmapped_native_fields, validated_native_choice,
    },
    quota::projection,
};
use serde_json::{Value, json};

use crate::{LABEL, install, profile, settings};

const MODES: &[&str] = &["ask", "always-approve"];
const EFFORT_REFUSAL: &str = "select a Grok reasoning effort advertised for the model";

fn auth(login: bool) -> Option<NativeAuthInvocation> {
    let settings = settings::load().ok()?;
    let args = if login {
        settings.login_args
    } else {
        settings.probe_args
    };
    Some(NativeAuthInvocation {
        executable: install::candidates().ok()?.into_iter().next()?,
        args: args.into_iter().map(Into::into).collect(),
        environment: profile::environment(profile::home().ok()?).into(),
    })
}

pub fn declaration(defaults: bool) -> HarnessCapabilities {
    let settings = if defaults {
        settings::defaults()
    } else {
        settings::load().unwrap_or_else(|_| settings::defaults())
    };
    let efforts = leak_strs(&settings.efforts);
    HarnessCapabilities {
        catalogue_provider: CatalogueProvider::Fixed("xai"),
        native_route: NativeRoute::FixedCredential("grok-build-native"),
        native_auth: Some(NativeAuthCapability {
            login: Some(NativeAuthCommand {
                resolve: || auth(true),
            }),
            signed_in_check: Some(NativeAuthCheck {
                command: NativeAuthCommand {
                    resolve: || auth(false),
                },
                classify: |_, stdout, _| {
                    let banner = String::from_utf8_lossy(stdout);
                    if banner.contains("You are not authenticated.") {
                        NativeAuthState::SignedOut
                    } else if banner.contains("You are logged in with ") {
                        NativeAuthState::SignedIn
                    } else {
                        NativeAuthState::Unknown
                    }
                },
            }),
        }),
        quota_readback: Some(NativeQuotaReadback {
            method: leak_str(&settings.billing_method),
            ..quota_readback(
                |details, model| projection::window_evidence(details, &[], &["credits"], model),
                projection::account_usage_windows,
                |_| "Grok Build included credits".into(),
            )
        }),
        profile: ProfileCapabilities {
            fields: Box::leak(Box::new([
                ProfileFieldDeclaration {
                    key: "mode",
                    label: "Permissions",
                    values: MODES,
                    use_catalogue_efforts: false,
                },
                ProfileFieldDeclaration {
                    key: "effort",
                    label: "Effort",
                    values: efforts,
                    use_catalogue_efforts: true,
                },
            ])),
            approval_field: Some("mode"),
            native_subagents_policy: Some(NativeSubagentsPolicy::allow_by_default()),
            command_refusal: Some(absolute_native_command_refusal),
            environment: ProfileEnvironment {
                protected_env: &["GROK_HOME"],
                protected_home_paths: &[".grok"],
                protected_cleanup_names: &[".grok"],
                ..Default::default()
            },
            named_profile: Some(NativeProfileMapping {
                name: LABEL,
                model: None,
                effort: ProfileEffort::Choices {
                    allowed: efforts,
                    refusal: EFFORT_REFUSAL,
                },
                fields: |entry, snapshot| {
                    let reason = "Grok Build uses mode = ask or always-approve";
                    reject_unmapped_native_fields(&[
                        ("approval", entry.approval.is_some(), reason),
                        (
                            "collaboration_mode",
                            entry.collaboration_mode.is_some(),
                            reason,
                        ),
                        ("permissions", entry.permissions.is_some(), reason),
                        ("approval_policy", entry.approval_policy.is_some(), reason),
                        ("auth_integration", entry.auth_integration.is_some(), reason),
                        (
                            "dangerously_skip_permissions",
                            entry.dangerously_skip_permissions.is_some(),
                            reason,
                        ),
                    ])?;
                    let mode = validated_native_choice(
                        "mode",
                        entry.mode,
                        MODES,
                        reason,
                        ErrorCode::ProfileError,
                    )?;
                    snapshot.insert("mode".into(), json!(mode.unwrap_or("ask")));
                    Ok(())
                },
                route: None,
                mcp_minimal: true,
                mcp_allow: false,
                control_before_mcp: false,
            }),
            ..Default::default()
        },
        adhoc_launch: Some(AdhocLaunchDefaults {
            mcp: McpPolicy::Minimal,
            ..adhoc_launch(
                AdhocPermissions::FullFlag("dangerously_skip_permissions"),
                McpPolicy::Minimal,
            )
        }),
        adhoc_effort: Some(AdhocEffort::Choices {
            values: efforts,
            refusal: EFFORT_REFUSAL,
        }),
        native_access_bounds: Some(|snapshot| {
            Some(if full(snapshot.as_object()?) {
                (3, 3)
            } else {
                (1, 2)
            })
        }),
        executable_stems: leak_one(&settings.exe_stem),
        reader_executable_discovery: true,
        detached_runtime: true,
        agent_runtime_deadlines: true,
        effort: true,
        resume_config: true,
        configure_session_mode: ConfigureSessionMode::Always,
        configure_reports_effort_verification: true,
        guard_refusal_point: Some(InjectPoint::TurnSafePoint),
        documentation_section: Some("docs/swarm/implementation/plugins/grok-build.md"),
        ..Default::default()
    }
}

pub(crate) fn full(snapshot: &serde_json::Map<String, Value>) -> bool {
    snapshot.get("mode").and_then(Value::as_str) == Some("always-approve")
        || snapshot
            .get("dangerously_skip_permissions")
            .and_then(Value::as_bool)
            == Some(true)
}

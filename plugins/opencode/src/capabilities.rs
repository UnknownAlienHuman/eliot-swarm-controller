//! Opencode native adapter capability declaration.

use eliot_core::McpPolicy;
use eliot_core::api::harness::{
    AdhocEffort, AdhocLaunchDefaults, AdhocModel, AdhocPermissions, ModelReaderOptions,
    NativeAuthCapability, NativeAuthCheck, NativeAuthCommand, NativeAuthInvocation,
    NativeAuthState, NativeQuotaReadback, NativeRoute, ProfileCapabilities,
};
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities, InputTokenAccounting};
use eliot_plugin::capabilities::{adhoc_launch, leak_one, leak_str, leak_strs, quota_readback};

pub fn declaration(defaults: bool) -> HarnessCapabilities {
    let settings = if defaults {
        crate::settings::defaults()
    } else {
        crate::settings::load_or_defaults()
    };
    let env = &settings.env;
    let files = &settings.files;
    let store_paths = leak_strs([
        env.xdg_config_home.as_str(),
        env.xdg_data_home.as_str(),
        env.xdg_state_home.as_str(),
        env.xdg_cache_home.as_str(),
        env.config.as_str(),
        env.config_dir.as_str(),
    ]);
    let mut reserved: Vec<&str> = env
        .local_provider_overrides
        .iter()
        .map(String::as_str)
        .collect();
    reserved.push(env.password.as_str());
    reserved.push(env.xdg_config_home.as_str());
    reserved.push(env.xdg_data_home.as_str());
    let local_provider_reserved_env = leak_strs(reserved);
    let legacy_captured_paths =
        leak_strs([env.xdg_config_home.as_str(), env.xdg_data_home.as_str()]);
    let auth_scope = leak_strs([
        env.xdg_config_home.as_str(),
        env.xdg_data_home.as_str(),
        env.config_content.as_str(),
    ]);
    let protected_env = leak_strs([
        env.config_dir.as_str(),
        env.xdg_config_home.as_str(),
        env.xdg_data_home.as_str(),
    ]);
    let instructions = crate::instructions::declare(&settings);
    let directories = leak_strs([
        files.private_config_dir.as_str(),
        files.config_dir_name.as_str(),
        files.plugins_dir.as_str(),
    ]);
    HarnessCapabilities {
        discovery_store: Some(|profile, env| {
            if profile.get("local_provider").is_some() {
                return Err(eliot_core::Error::new(
                    eliot_core::ErrorCode::ProfileError,
                    "OpenCode local providers use a private store. Select a native-login profile for external sessions.",
                ));
            }
            let keys = crate::settings::load()?.env;
            Ok(serde_json::json!([
                env[&keys.database],
                env[&keys.xdg_data_home]
            ]))
        }),
        task_caller_identity: Some((
            leak_str(&settings.protocol.session_id_meta),
            leak_str(&env.session_id),
        )),
        windows_powershell_custody: true,
        catalogue_provider: eliot_core::api::harness::CatalogueProvider::ModelPrefix,
        instruction_inventory: instructions.inventory,
        model_catalogue_presentation: Some(
            crate::catalog_presentation::model_catalogue_presentation,
        ),
        native_auth: Some(NativeAuthCapability {
            login: None,
            signed_in_check: Some(NativeAuthCheck {
                command: NativeAuthCommand {
                    resolve: auth_command,
                },
                classify: classify_auth_status,
            }),
        }),
        native_route: NativeRoute::AuthIntegration,
        external_route: None,
        profile: ProfileCapabilities {
            fields: &[],
            named_profile: Some(crate::profile_config::MAPPING),
            launch_model_scope: eliot_core::api::harness::LaunchModelScope::Check(
                crate::profile_config::launch_model_stays_on_route,
            ),
            environment: eliot_core::api::harness::ProfileEnvironment {
                store_paths,
                local_provider_reserved_env,
                legacy_captured_paths,
                auth_scope,
                protected_env,
                protected_cleanup_names: leak_one(&files.project_dir),
                ..Default::default()
            },
            route_scope_secret_names: leak_one(&env.config_content),
            local_provider: Some(crate::local_provider::PROFILE),
            native_subagents_policy: Some(NativeSubagentsPolicy {
                default_allowed: true,
                can_deny: true,
            }),
            ..ProfileCapabilities::default()
        },
        model_reader: ModelReaderOptions {
            separate_variant_reader: true,
            ..ModelReaderOptions::default()
        },
        quota_readback: Some(NativeQuotaReadback {
            runs_profile_command: Some(crate::quota::runs_profile_command),
            adhoc_integration: Some(leak_str(&settings.auth.integration)),
            ..quota_readback(
                crate::quota::quota_evidence,
                eliot_plugin::quota::projection::account_usage_windows,
                |_| {
                    "OpenCode Console workspace budgets and Go allowance; provider read-only values"
                        .into()
                },
            )
        }),
        adhoc_effort: Some(AdhocEffort::Freeform),
        adhoc_launch: Some(AdhocLaunchDefaults {
            model: AdhocModel::ProviderIntegration,
            ..adhoc_launch(
                AdhocPermissions::RefuseFull(
                    "the opencode slice has no full-access permission mapping",
                ),
                McpPolicy::Minimal,
            )
        }),
        documentation_section: Some("docs/harnesses/opencode.md#working-profile"),
        // No frozen permission knob or OS sandbox constrains this range.
        native_access_bounds: Some(|_| Some((1, 3))),
        effort: true,
        owner_rules_delivery: eliot_core::api::OwnerRulesDeliveryMethod::SessionInstructionsFile,
        project_instruction_read: instructions.project_read,
        native_archive: Some(eliot_core::api::harness::NativeArchiveBinding::Workspace),
        native_delete: true,
        // Verbatim native/eliot-context.ts blobs from ebece3895 and 16319c88e.
        retired_instance_file: Some(eliot_core::api::RetiredInstanceFile {
            directories,
            name: "eliot-context.ts",
            sha256: &[
                "dbd738a12f58469e4c673e887b4e8bc3b0f2aabe35839ae7c40a244ffc431290",
                "5c8006f6cc425ea2ceca125f55562813c561de9c94a5673fb487996a99e85e7f",
            ],
        }),
        resume_config: true,
        manifest_extra_verbs: &["models"],
        compact: true,
        compaction_gap_recovery: true,
        goal_audit_read_only: true,
        models_workspace_preview: true,
        models_preview_auth_integrations: true,
        initial_model_refusal_cleanup: true,
        configure_session_mode: ConfigureSessionMode::Always,
        turn_completed_reports_effective_model: true,
        executable_stems: leak_one(&settings.install.exe_stem),
        detached_runtime: true,
        agent_runtime_deadlines: true,
        version_prefixes: leak_strs(&settings.install.version_prefixes),
        input_token_accounting: InputTokenAccounting::ExcludesCacheWrites,
        output_excludes_reasoning: true,
        ..HarnessCapabilities::default()
    }
}

fn auth_command() -> Option<NativeAuthInvocation> {
    let settings = crate::settings::load_or_defaults();
    let exe = crate::install::candidate_paths()
        .ok()?
        .into_iter()
        .find(|path| path.is_absolute())?;
    Some(NativeAuthInvocation {
        executable: exe,
        args: settings
            .auth
            .args
            .iter()
            .map(|arg| arg.as_str().into())
            .collect(),
        environment: Vec::new(),
    })
}

fn classify_auth_status(code: Option<i32>, stdout: &[u8], _: &[u8]) -> NativeAuthState {
    #[derive(serde::Deserialize)]
    struct Integration {
        connections: Vec<Connection>,
    }

    #[derive(serde::Deserialize)]
    struct Connection {
        #[serde(rename = "type")]
        kind: String,
    }

    let credential_type = crate::settings::load_or_defaults().auth.credential_type;
    if code != Some(0) {
        return NativeAuthState::Unknown;
    }
    match serde_json::from_slice::<Vec<Integration>>(stdout) {
        Ok(rows)
            if rows.iter().any(|row| {
                row.connections
                    .iter()
                    .any(|connection| connection.kind == credential_type)
            }) =>
        {
            NativeAuthState::SignedIn
        }
        Ok(_) => NativeAuthState::SignedOut,
        Err(_) => NativeAuthState::Unknown,
    }
}

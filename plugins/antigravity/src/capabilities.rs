//! Antigravity native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocLaunchDefaults, AdhocModel, AdhocPermissions, LegacyPreWriteRefusal, NativeAccessBounds,
    NativeMcpSources, NativeQuotaReadback, NativeRoute, ProfileCapabilities,
    ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities, OwnerRulesDeliveryMethod};
use eliot_core::{CommandVerb, InjectPoint, McpPolicy};
use eliot_plugin::capabilities::{adhoc_launch, leak_str, leak_strs, quota_readback};
use serde_json::Value;

pub fn declaration(defaults: bool) -> HarnessCapabilities {
    let settings = if defaults {
        crate::settings::defaults()
    } else {
        crate::settings::load_or_defaults()
    };
    let modes = leak_strs(&settings.dictionaries.modes);
    let fields: &'static [ProfileFieldDeclaration] = Box::leak(
        vec![ProfileFieldDeclaration {
            key: "mode",
            label: "Mode",
            values: modes,
            use_catalogue_efforts: false,
        }]
        .into_boxed_slice(),
    );
    let read_only_markers: &'static [(&'static str, &'static str)] = match modes.first() {
        Some(plan) => Box::leak(vec![("mode", *plan)].into_boxed_slice()),
        None => &[],
    };
    let steer_turn_refusal = leak_str(&settings.protocol.steer_turn_refusal);
    let legacy_pre_write_refusals: &'static [LegacyPreWriteRefusal] = Box::leak(
        vec![
            LegacyPreWriteRefusal::StaleTurn(
                CommandVerb::Interrupt,
                eliot_plugin::acp::vendor::CANCEL_TURN_REFUSAL,
            ),
            LegacyPreWriteRefusal::StaleTurn(CommandVerb::Steer, steer_turn_refusal),
            LegacyPreWriteRefusal::SendStreamUnresolved("Antigravity stream is unresolved"),
        ]
        .into_boxed_slice(),
    );
    let files = &settings.files;
    let mcp_config_file = leak_str(&files.mcp_config_file);
    let instructions = crate::instructions::declare(&settings);
    HarnessCapabilities {
        discovery_store: Some(|profile, env| {
            if profile["mcp"] == "minimal" {
                return Err(eliot_core::Error::new(
                    eliot_core::ErrorCode::ProfileError,
                    "Antigravity minimal profiles use a private store. Select an inherit profile for external sessions.",
                ));
            }
            let keys = crate::settings::load()?.launch.config_scope_env;
            Ok(Value::Array(
                keys.iter().map(|key| env[key].clone()).collect(),
            ))
        }),
        detached_runtime: true,
        agent_runtime_deadlines: true,
        // Antigravity compacts through native `/compact` prompt text, flagged
        // per turn, instead of a dedicated verb. Explicit `swarm compact`
        // fails with "Agent plugin does not advertise compact".
        compact: false,
        legacy_pre_write_refusals,
        oversized_frame_prefixes: &[
            "Antigravity stream ended on an oversized frame (frame_oversized ",
            "Antigravity stream contained an invalid frame (frame_oversized ",
        ],
        catalogue_provider: eliot_core::api::harness::CatalogueProvider::ModelFamily,
        instruction_inventory: instructions.inventory,
        project_instruction_read: None,
        model_catalogue_presentation: Some(
            crate::catalog_presentation::model_catalogue_presentation,
        ),
        // Installed AGY help exposes neither a standalone sign-in command nor sign-in status.
        native_auth: None,
        native_route: NativeRoute::FixedCredential(leak_str(
            &settings.install.fixed_credential_route,
        )),
        profile: ProfileCapabilities {
            fields,
            read_only_markers,
            named_profile: Some(crate::profile_config::MAPPING),
            environment: eliot_core::api::harness::ProfileEnvironment {
                protected_home_paths: leak_strs(&files.protected_home_paths),
                protected_cleanup_names: leak_strs(&files.protected_cleanup_names),
                ..Default::default()
            },
            command_refusal: Some(|cmd| {
                (!crate::install::matches_cli_name(cmd)).then_some(
                "must name the native `agy` CLI, not the Antigravity IDE executable (which does not implement the ACP/model CLI and is never launched); install the `agy` CLI and put it on PATH",
            )
            }),
            native_subagents_policy: Some(NativeSubagentsPolicy::allow_by_default()),
            ..ProfileCapabilities::default()
        },
        external_route: Some(|_, environment| {
            let markers = crate::settings::load_or_defaults()
                .quota
                .external_env_markers;
            eliot_plugin::quota::has_nonempty_env_marker(
                environment,
                &markers
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
            )
            .then_some(
                "Antigravity profile selects external auth; native keyring quota would describe another route",
            )
        }),
        quota_readback: Some(NativeQuotaReadback {
            method: leak_str(&settings.quota.args.join(" ")),
            ..quota_readback(
                crate::install::quota_evidence,
                crate::install::quota_usage_windows,
                |_| "Antigravity native CLI quota".into(),
            )
        }),
        adhoc_launch: Some(AdhocLaunchDefaults {
            model: AdhocModel::Explicit,
            ..adhoc_launch(
                AdhocPermissions::FullFlag("dangerously_skip_permissions"),
                McpPolicy::Inherit,
            )
        }),
        documentation_section: Some("docs/harnesses/antigravity.md#native-identity-and-transport"),
        native_access_bounds: Some(native_access_bounds),
        effort: true,
        prepared_mcp_config: Some(NativeMcpSources {
            name: leak_str(&files.mcp_name),
            file: mcp_config_file,
            global_dir: leak_str(&files.mcp_global_dir),
            workspace_layers: leak_strs(&files.mcp_workspace_layers),
            workspace_settings: leak_str(&files.mcp_workspace_settings),
            redirected_home_key: leak_str(&files.mcp_redirected_home_key),
            plugins_directory: leak_str(&files.mcp_plugins_directory),
            plugins_manifest: leak_str(&files.mcp_plugins_manifest),
            redirect_keys: leak_strs(&files.mcp_redirect_keys),
            servers_key: leak_str(&files.mcp_servers_key),
            disabled_key: leak_str(&files.mcp_disabled_key),
            http_keys: leak_strs(&files.mcp_http_keys),
        }),
        owner_rules_delivery: OwnerRulesDeliveryMethod::AntigravitySystemPromptAppend,
        reader_executable_discovery: true,
        resume_config: true,
        native_delete: true,
        guard_refusal_point: Some(InjectPoint::TurnSafePoint),
        configure_session_mode: ConfigureSessionMode::Always,
        configure_reports_effort_verification: true,
        executable_stems: leak_strs(&settings.install.exe_stems),
        version_prefixes: leak_strs(&settings.install.version_prefixes),
        ..HarnessCapabilities::default()
    }
}

fn native_access_bounds(snapshot: &Value) -> Option<NativeAccessBounds> {
    let modes = crate::settings::load_or_defaults().dictionaries.modes;
    match (
        snapshot["dangerously_skip_permissions"].as_bool()?,
        snapshot["mode"].as_str(),
    ) {
        (true, _) => Some((3, 3)),
        (false, Some(mode)) if modes.first().is_some_and(|plan| plan == mode) => Some((0, 0)),
        (false, Some(mode)) if modes.iter().skip(1).any(|known| known == mode) => Some((1, 2)),
        (false, None) => Some((1, 2)),
        (false, Some(_)) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declaration_statics_match_settings_defaults() {
        let defaults = crate::settings::defaults();
        let declaration = declaration(false);
        assert_eq!(
            declaration
                .profile
                .fields
                .iter()
                .find(|field| field.key == "mode")
                .expect("mode field")
                .values
                .to_vec(),
            defaults
                .dictionaries
                .modes
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            declaration.profile.read_only_markers.to_vec(),
            vec![(
                "mode",
                defaults
                    .dictionaries
                    .modes
                    .first()
                    .map(String::as_str)
                    .expect("a first mode")
            )]
        );
        assert_eq!(
            declaration.executable_stems.to_vec(),
            defaults
                .install
                .exe_stems
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            declaration.version_prefixes.to_vec(),
            defaults
                .install
                .version_prefixes
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            declaration
                .profile
                .environment
                .protected_home_paths
                .to_vec(),
            defaults
                .files
                .protected_home_paths
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            declaration
                .profile
                .environment
                .protected_cleanup_names
                .to_vec(),
            defaults
                .files
                .protected_cleanup_names
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        let mcp = declaration.prepared_mcp_config.expect("mcp sources");
        assert_eq!(mcp.name, defaults.files.mcp_name);
        assert_eq!(mcp.file, defaults.files.mcp_config_file);
        assert_eq!(mcp.global_dir, defaults.files.mcp_global_dir);
        assert_eq!(
            mcp.workspace_settings,
            defaults.files.mcp_workspace_settings
        );
        assert_eq!(
            mcp.workspace_layers.to_vec(),
            defaults
                .files
                .mcp_workspace_layers
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            mcp.redirected_home_key,
            defaults.files.mcp_redirected_home_key
        );
        assert_eq!(mcp.plugins_directory, defaults.files.mcp_plugins_directory);
        assert_eq!(mcp.plugins_manifest, defaults.files.mcp_plugins_manifest);
        assert_eq!(
            mcp.redirect_keys.to_vec(),
            defaults
                .files
                .mcp_redirect_keys
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        assert_eq!(mcp.servers_key, defaults.files.mcp_servers_key);
        assert_eq!(mcp.disabled_key, defaults.files.mcp_disabled_key);
        assert_eq!(
            mcp.http_keys.to_vec(),
            defaults
                .files
                .mcp_http_keys
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            declaration.instruction_inventory.len(),
            1,
            "the inventory holds only the project file"
        );
        assert_eq!(
            declaration.instruction_inventory[0].path,
            defaults.files.instructions_project_path
        );
        match declaration.native_route {
            NativeRoute::FixedCredential(route) => {
                assert_eq!(route, defaults.install.fixed_credential_route)
            }
            _ => panic!("antigravity route must stay a fixed credential"),
        }
        assert_eq!(
            declaration.quota_readback.expect("quota readback").method,
            defaults.quota.args.join(" ")
        );
    }
}

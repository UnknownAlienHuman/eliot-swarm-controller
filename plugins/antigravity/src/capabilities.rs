//! Antigravity native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocLaunchDefaults, AdhocModel, AdhocPermissions, LegacyPreWriteRefusal, NativeAccessBounds,
    NativeQuotaReadback, NativeRoute, ProfileCapabilities, ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities, OwnerRulesDeliveryMethod};
use eliot_core::{CommandVerb, InjectPoint, McpPolicy};
use eliot_plugin::capabilities::{adhoc_launch, quota_readback};
use serde_json::Value;

/// Mode values for the declaration, read from the same settings the
/// runtime validation reads (`settings::load_or_defaults()`).
/// `HarnessCapabilities` holds `&'static` slices, so the first read is
/// leaked into a process-lifetime cache; later edits apply to the next
/// process, exactly as for the other leaked declaration values.
fn declared_modes() -> &'static [&'static str] {
    static MODES: std::sync::OnceLock<&'static [&'static str]> = std::sync::OnceLock::new();
    MODES.get_or_init(|| {
        let modes = crate::settings::load_or_defaults().dictionaries.modes;
        let leaked: Vec<&'static str> = modes
            .into_iter()
            .map(|mode| &*Box::leak(mode.into_boxed_str()))
            .collect();
        Box::leak(leaked.into_boxed_slice())
    })
}

/// The field slice itself is also `&'static`, so it is built once
/// from `declared_modes` and leaked with it.
fn declared_fields() -> &'static [ProfileFieldDeclaration] {
    static FIELDS: std::sync::OnceLock<&'static [ProfileFieldDeclaration]> =
        std::sync::OnceLock::new();
    FIELDS.get_or_init(|| {
        let fields: Box<[ProfileFieldDeclaration]> = Box::new([ProfileFieldDeclaration {
            key: "mode",
            label: "Mode",
            values: declared_modes(),
            use_catalogue_efforts: false,
        }]);
        Box::leak(fields)
    })
}

/// The read-only marker is the first declared mode, from the same
/// settings read as `declared_modes`.
fn declared_read_only_markers() -> &'static [(&'static str, &'static str)] {
    static MARKERS: std::sync::OnceLock<&'static [(&'static str, &'static str)]> =
        std::sync::OnceLock::new();
    MARKERS.get_or_init(|| match declared_modes().first() {
        Some(plan) => {
            let markers: Box<[(&'static str, &'static str)]> = Box::new([("mode", *plan)]);
            Box::leak(markers)
        }
        None => &[],
    })
}

pub fn declaration() -> HarnessCapabilities {
    let settings = crate::settings::load_or_defaults();
    HarnessCapabilities {
        detached_runtime: true,
        agent_runtime_deadlines: true,
        // Antigravity compacts through native `/compact` prompt text, flagged
        // per turn, instead of a dedicated verb. Explicit `swarm compact`
        // fails with "Agent plugin does not advertise compact".
        compact: false,
        legacy_pre_write_refusals: Box::leak(Box::new([
            LegacyPreWriteRefusal::StaleTurn(
                CommandVerb::Interrupt,
                eliot_plugin::acp::vendor::CANCEL_TURN_REFUSAL,
            ),
            LegacyPreWriteRefusal::StaleTurn(
                CommandVerb::Steer,
                Box::leak(
                    settings
                        .protocol
                        .steer_turn_refusal
                        .clone()
                        .into_boxed_str(),
                ),
            ),
            LegacyPreWriteRefusal::SendStreamUnresolved("Antigravity stream is unresolved"),
        ])),
        oversized_frame_prefixes: &[
            "Antigravity stream ended on an oversized frame (frame_oversized ",
            "Antigravity stream contained an invalid frame (frame_oversized ",
        ],
        catalogue_provider: eliot_core::api::harness::CatalogueProvider::ModelFamily,
        instruction_inventory: crate::instructions::INSTRUCTION_INVENTORY,
        project_instruction_read: crate::instructions::PROJECT_READ,
        model_catalogue_presentation: Some(
            crate::catalog_presentation::model_catalogue_presentation,
        ),
        // Installed AGY help exposes neither a standalone sign-in command nor sign-in status.
        native_auth: None,
        native_route: NativeRoute::FixedCredential("antigravity-cli-keyring"),
        profile: ProfileCapabilities {
            fields: declared_fields(),
            read_only_markers: declared_read_only_markers(),
            named_profile: Some(crate::profile_config::MAPPING),
            environment: eliot_core::api::harness::ProfileEnvironment {
                protected_home_paths: &[".gemini", ".antigravity", ".agy"],
                protected_cleanup_names: &[".antigravity"],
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
            method: "usage --json",
            ..quota_readback(
                crate::install::quota_evidence,
                crate::install::quota_usage_windows,
                |_| "Antigravity native CLI quota",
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
        prepared_mcp_config: Some(eliot_core::api::harness::NativeMcpSources {
            name: "Antigravity",
            file: Box::leak(settings.files.mcp_config_file.clone().into_boxed_str()),
            global_dir: ".gemini/config",
            workspace_layers: &[".agents", ".agent", "_agents", "_agent"],
            workspace_settings: ".gemini/config.json",
            redirected_home_key: "personal_customization_dir",
            plugins_directory: "plugins",
            plugins_manifest: "plugins.json",
            redirect_keys: &["entries", "inherits"],
            servers_key: "mcpServers",
            disabled_key: "disabled",
            http_keys: &["serverUrl", "url", "httpUrl"],
        }),
        owner_rules_delivery: OwnerRulesDeliveryMethod::AntigravitySystemPromptAppend,
        user_instruction_files: crate::instructions::USER_FILES,
        reader_executable_discovery: true,
        resume_config: true,
        native_delete: true,
        guard_refusal_point: Some(InjectPoint::TurnSafePoint),
        configure_session_mode: ConfigureSessionMode::Always,
        configure_reports_effort_verification: true,
        executable_stems: &["agy", "antigravity"],
        version_prefixes: &["antigravity", "agy"],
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
        let declaration = declaration();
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
        let user_files = declaration.user_instruction_files.expect("user files");
        assert_eq!(
            user_files.home_subdir,
            defaults.files.instructions_home_subdir
        );
        assert_eq!(
            user_files.paths.to_vec(),
            defaults
                .files
                .instructions_user_paths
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

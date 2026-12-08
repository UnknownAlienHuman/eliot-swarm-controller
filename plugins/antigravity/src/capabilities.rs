//! Antigravity native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocLaunchDefaults, AdhocModel, AdhocPermissions, LegacyPreWriteRefusal, NativeAccessBounds,
    NativeQuotaReadback, NativeRoute, ProfileCapabilities, ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{
    ConfigureSessionMode, HarnessCapabilities, OwnerRulesDeliveryMethod, TaskRouteCapability,
};
use eliot_core::{CommandVerb, InjectPoint, McpPolicy};
use eliot_plugin::capabilities::{adhoc_launch, quota_readback};
use serde_json::Value;

pub(crate) const CANCEL_TURN_REFUSAL: &str = "cancel does not match a healthy exact native turn";
pub(crate) const STEER_TURN_REFUSAL: &str =
    "Antigravity steer does not match the exact active prompt";

pub fn declaration() -> HarnessCapabilities {
    HarnessCapabilities {
        task_route_minimum: Some([1, 5, 23]),
        task_route_capabilities: &TaskRouteCapability::REQUIRED,
        task_route_capability_probe: Some(crate::install::task_route_capability_probe),
        detached_runtime: true,
        agent_runtime_deadlines: true,
        // Antigravity compacts through native `/compact` prompt text, flagged
        // per turn, instead of a dedicated verb. Explicit `swarm compact`
        // fails with "Agent plugin does not advertise compact".
        compact: false,
        legacy_pre_write_refusals: &[
            LegacyPreWriteRefusal::StaleTurn(CommandVerb::Interrupt, CANCEL_TURN_REFUSAL),
            LegacyPreWriteRefusal::StaleTurn(CommandVerb::Steer, STEER_TURN_REFUSAL),
            LegacyPreWriteRefusal::SendStreamUnresolved("Antigravity stream is unresolved"),
        ],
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
            fields: &[ProfileFieldDeclaration {
                key: "mode",
                label: "Mode",
                values: &crate::ANTIGRAVITY_MODES,
                use_catalogue_efforts: false,
            }],
            read_only_markers: &[("mode", "plan")],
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
            eliot_plugin::quota::has_nonempty_env_marker(
                environment,
                &[
                    "GEMINI_API_KEY",
                    "GOOGLE_API_KEY",
                    "GOOGLE_APPLICATION_CREDENTIALS",
                ],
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
            file: crate::mcp::MCP_CONFIG_FILE,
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
    match (
        snapshot["dangerously_skip_permissions"].as_bool()?,
        snapshot["mode"].as_str(),
    ) {
        (true, _) => Some((3, 3)),
        (false, Some("plan")) => Some((0, 0)),
        (false, Some("auto" | "accept-edits") | None) => Some((1, 2)),
        (false, Some(_)) => None,
    }
}

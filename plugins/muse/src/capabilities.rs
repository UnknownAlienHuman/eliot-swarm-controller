//! Muse native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocEffort, ModelReaderOptions, NativeAccessBounds, NativeQuotaReadback, NativeRoute,
    ProfileCapabilities, ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::{COMMON_EFFORTS, NativeSubagentsPolicy};
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities, OwnerRulesDeliveryMethod};
use eliot_core::{InjectPoint, McpPolicy};
use eliot_plugin::capabilities::{adhoc_launch, quota_readback, sandbox_permissions};
use serde_json::Value;

const MUSE_PERMISSION_VALUES: &[&str] = &["workspace-write", "danger-full-access"];

pub fn declaration() -> HarnessCapabilities {
    HarnessCapabilities {
        interrupt_before_steer: true,
        task_external_adoption: cfg!(windows),
        catalogue_provider: eliot_core::api::harness::CatalogueProvider::Fixed("meta"),
        instruction_inventory: crate::instructions::INSTRUCTION_INVENTORY,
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
        account_wide_quota: true,
        quota_readback: Some(NativeQuotaReadback {
            method: "usage --json",
            unsupported_note: Some(
                "Muse usage --json requires the installed Windows vendor launcher",
            ),
            ..quota_readback(
                crate::quota::quota_evidence,
                crate::quota::quota_usage_windows,
                |_| "Muse subscription allowance from usage --json",
            )
        }),
        external_route: Some(crate::quota::route_refusal),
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
        owner_rules_delivery: OwnerRulesDeliveryMethod::FirstInput,
        project_instruction_read: crate::instructions::PROJECT_READ,
        defer_harness_check: true, // #949
        resume_config: true,
        effort: true,
        compact: true,
        compact_prompt: Some("/compact"),
        guard_refusal_point: Some(InjectPoint::Soonest),
        configure_session_mode: ConfigureSessionMode::Always,
        configure_requires_idle_turn: true,
        configure_effort_refusal: Some(
            "Muse ACP sets reasoning effort at launch; select the effort in the profile",
        ),
        configure_reports_effort_verification: true,
        executable_stems: &["muse"],
        version_prefixes: &["muse-code", "muse"],
        session_input_includes_cache_reads: true,
        detached_runtime: true,
        agent_runtime_deadlines: true,
        ..HarnessCapabilities::default()
    }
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

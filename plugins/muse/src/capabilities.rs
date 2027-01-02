//! Muse native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocEffort, ModelReaderOptions, NativeAccessBounds, NativeQuotaReadback, NativeRoute,
    ProfileCapabilities, ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::{NativeSubagentsPolicy, SandboxPermissions};
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities, OwnerRulesDeliveryMethod};
use eliot_core::{InjectPoint, McpPolicy};
use eliot_plugin::capabilities::{
    adhoc_launch, leak_one, leak_str, leak_strs, quota_readback, sandbox_permissions,
};
use serde_json::Value;

fn profile_fields(settings: &crate::settings::MuseSettings) -> &'static [ProfileFieldDeclaration] {
    let approvals = leak_strs(&settings.dictionaries.approvals);
    let permissions = leak_strs(&settings.dictionaries.permissions);
    let efforts = leak_strs(&settings.dictionaries.efforts);
    Box::leak(
        vec![
            ProfileFieldDeclaration {
                key: "effort",
                label: "Effort",
                values: efforts,
                use_catalogue_efforts: true,
            },
            ProfileFieldDeclaration {
                key: "approval",
                label: "Approval",
                values: approvals,
                use_catalogue_efforts: false,
            },
            ProfileFieldDeclaration {
                key: "permissions",
                label: "Permissions",
                values: permissions,
                use_catalogue_efforts: false,
            },
        ]
        .into_boxed_slice(),
    )
}

pub fn declaration(defaults: bool) -> HarnessCapabilities {
    let settings = if defaults {
        crate::settings::defaults()
    } else {
        crate::settings::load_or_defaults()
    };
    let instructions = crate::instructions::project_read(&settings);
    let adhoc_modes = &settings.dictionaries.adhoc_modes;
    let adhoc = [
        adhoc_modes.first().map(String::as_str).unwrap_or_default(),
        adhoc_modes.get(1).map(String::as_str).unwrap_or_default(),
        adhoc_modes.get(2).map(String::as_str).unwrap_or_default(),
    ];
    let quota_method = settings.quota.args.join(" ");
    HarnessCapabilities {
        steer_next_turn: true,
        discovery_store: Some(|_, env| {
            Ok(env[&crate::settings::load()?.files.data_home_env].clone())
        }),
        catalogue_provider: eliot_core::api::harness::CatalogueProvider::Fixed(leak_str(
            &settings.models.catalogue_provider,
        )),
        instruction_inventory: &[],
        native_route: NativeRoute::FixedCredential("ambient"),
        manual_login: Some("muse login"),
        profile: ProfileCapabilities {
            fields: profile_fields(&settings),
            named_profile: Some(crate::profile_config::MAPPING),
            environment: eliot_core::api::harness::ProfileEnvironment {
                auth_scope: leak_strs(&settings.env.auth_scope),
                managed_update: leak_strs(&settings.env.managed_update),
                forwarded_update: Some(leak_str(&settings.env.forwarded_update)),
                protected_env: leak_strs(&settings.env.protected_env),
                protected_home_paths: leak_one(&settings.files.home_dir),
                protected_cleanup_names: leak_one(&settings.files.home_dir),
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
            method: leak_str(&quota_method),
            unsupported_note: Some(leak_str(&format!(
                "Muse {quota_method} requires the installed Windows vendor launcher"
            ))),
            ..quota_readback(
                crate::quota::quota_evidence,
                crate::quota::quota_usage_windows,
                |_| "Muse subscription allowance from usage --json".into(),
            )
        }),
        external_route: Some(crate::quota::route_refusal),
        adhoc_effort: Some(AdhocEffort::Freeform),
        adhoc_launch: Some(adhoc_launch(
            sandbox_permissions(
                true,
                "approval",
                [leak_str(adhoc[0]), leak_str(adhoc[1]), leak_str(adhoc[2])],
            ),
            McpPolicy::Inherit,
        )),
        documentation_section: Some("docs/harnesses/muse.md#usage-attribution"),
        native_access_bounds: Some(native_access_bounds),
        owner_rules_delivery: OwnerRulesDeliveryMethod::FirstInput,
        project_instruction_read: instructions,
        resume_config: true,
        effort: true,
        compact: true,
        compact_prompt: Some(leak_str(&settings.protocol.compact_command)),
        guard_refusal_point: Some(InjectPoint::Soonest),
        configure_session_mode: ConfigureSessionMode::Always,
        configure_requires_idle_turn: true,
        configure_effort_refusal: Some(
            "Muse ACP sets reasoning effort at launch; select the effort in the profile",
        ),
        configure_reports_effort_verification: true,
        executable_stems: leak_one(&settings.install.exe_stem),
        version_prefixes: leak_strs(&settings.install.version_prefixes),
        session_input_includes_cache_reads: true,
        detached_runtime: true,
        agent_runtime_deadlines: true,
        ..HarnessCapabilities::default()
    }
}

fn native_access_bounds(snapshot: &Value) -> Option<NativeAccessBounds> {
    let dictionaries = crate::settings::load_or_defaults().dictionaries;
    let permissions = snapshot["permissions"].as_str()?;
    if permissions == SandboxPermissions::DangerFullAccess.as_str() {
        return Some((3, 3));
    }
    if permissions != SandboxPermissions::WorkspaceWrite.as_str() {
        return None;
    }
    match snapshot["approval"].as_str() {
        Some(approval) if dictionaries.ask_modes.iter().any(|mode| mode == approval) => {
            Some((1, 1))
        }
        Some(approval) if dictionaries.auto_modes.iter().any(|mode| mode == approval) => {
            Some((2, 2))
        }
        None => Some((1, 2)),
        Some(_) => None,
    }
}

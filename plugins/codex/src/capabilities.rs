//! Codex native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocEffort, LaunchDefaultPolicy, LegacyPreWriteRefusal, NativeAccessBounds,
    NativeQuotaReadback, NativeRoute, ProfileCapabilities, ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::{
    NativeSubagentsPolicy, SandboxApprovalPolicy, SandboxPermissions,
};
use eliot_core::api::{HarnessCapabilities, InputTokenAccounting};
use eliot_core::{InjectPoint, McpPolicy};
use eliot_plugin::capabilities::{
    adhoc_launch, leak_one, leak_str, leak_strs, quota_readback, sandbox_permissions,
};
use serde_json::Value;

const ROUTE_ACCOUNT_KEY: &str = "account";
const ROUTE_BINDING_KEY: &str = "route_binding";
pub(crate) const SEND_SOURCE_GATE_LOCATION: &str = "plugin.codex.command.send";
pub(crate) const SEND_SOURCE_GATE_EVIDENCE: &str = "send gate refused on event-source failure";
const ROUTE_KIND_RESPONSES: &str = "codex_responses";
const ROUTE_KIND_CHATGPT: &str = "codex_chatgpt";

/// Extracts only the nonsecret fields declared above and in Codex's frozen
/// route binding. Core owns canonical serialization and digesting.
fn response_route_identity(snapshot: &Value) -> Option<Value> {
    let account = snapshot[ROUTE_ACCOUNT_KEY].as_str();
    let identity = if let Some(binding) = snapshot.get(ROUTE_BINDING_KEY) {
        let route: eliot_core::RouteBinding = serde_json::from_value(binding.clone()).ok()?;
        route.validate_for("codex").ok()?;
        let (origin, path) =
            eliot_core::RouteBinding::provider_url_identity(&route.provider_base_url)?;
        let key_env = route.client_key_env_name.map(|name| {
            if cfg!(windows) {
                name.to_ascii_uppercase()
            } else {
                name
            }
        });
        serde_json::json!([ROUTE_KIND_RESPONSES, account, origin, path, key_env])
    } else {
        let login_env = crate::settings::load_or_defaults().files.home_env;
        let login_home = snapshot
            .pointer(&format!("/pass_env_values/{login_env}"))
            .and_then(Value::as_str)
            .filter(|path| !path.is_empty())
            .map(eliot_core::workspace_path_key);
        if account.is_none() && login_home.is_none() {
            return None;
        }
        serde_json::json!([ROUTE_KIND_CHATGPT, account, login_home])
    };
    Some(identity)
}

pub(super) fn is_route_selector_env_name(name: &str) -> bool {
    let files = crate::settings::load_or_defaults().files;
    [files.home_env, files.sqlite_home_env]
        .into_iter()
        .any(|selector| {
            if cfg!(windows) {
                name.eq_ignore_ascii_case(&selector)
            } else {
                name == selector
            }
        })
}

fn quota_note(_: &Value) -> &'static str {
    let method = crate::settings::load_or_defaults()
        .protocol
        .rate_limits_method;
    Box::leak(format!("Codex {method}; provider read-only values").into_boxed_str())
}

pub fn declaration(defaults: bool) -> HarnessCapabilities {
    let settings = if defaults {
        crate::settings::defaults()
    } else {
        crate::settings::load_or_defaults()
    };
    let dictionaries = &settings.dictionaries;
    let permissions = leak_strs(&dictionaries.permissions);
    let approval_policies = leak_strs(&dictionaries.approval_policies);
    let efforts = leak_strs(&dictionaries.efforts);
    let plan_mode = leak_str(&dictionaries.collaboration_modes[1]);
    let reserved_providers = leak_strs(&settings.route.reserved_providers);
    let version_prefixes = leak_strs(&settings.install.version_prefixes);
    let env_names = leak_strs([
        settings.files.home_env.as_str(),
        settings.files.sqlite_home_env.as_str(),
    ]);
    let home_paths = leak_one(&settings.files.home_dir);
    let executable_stems = leak_one(&settings.install.exe_stem);
    let endpoint_keys = leak_one(&settings.install.name);
    let account_identity_keys: &'static [(&'static str, &'static str)] = Box::leak(Box::new([
        ("codex_home", leak_str(&settings.files.home_env)),
        (
            "codex_sqlite_home",
            leak_str(&settings.files.sqlite_home_env),
        ),
    ]));
    let catalogue_provider = leak_str(&settings.route.catalogue_provider);
    let private_directory = leak_str(&settings.files.private_directory);
    let guard_file = leak_str(&settings.files.guard_file);
    let state_selector = leak_str(&settings.files.sqlite_home_env);
    let rate_limits_method = leak_str(&settings.protocol.rate_limits_method);
    let unsupported_note = leak_str(&format!(
        "Installed Codex app-server does not support {}",
        settings.protocol.rate_limits_method
    ));
    let fields: &'static [ProfileFieldDeclaration] = Box::leak(
        vec![
            ProfileFieldDeclaration {
                key: "effort",
                label: "Effort",
                values: efforts,
                use_catalogue_efforts: true,
            },
            ProfileFieldDeclaration {
                key: "permissions",
                label: "Permissions",
                values: permissions,
                use_catalogue_efforts: false,
            },
            ProfileFieldDeclaration {
                key: "approval_policy",
                label: "Approval policy",
                values: approval_policies,
                use_catalogue_efforts: false,
            },
        ]
        .into_boxed_slice(),
    );
    let read_only_markers: &'static [(&'static str, &'static str)] =
        Box::leak(vec![("collaboration_mode", plan_mode)].into_boxed_slice());
    let instructions = crate::instructions::declare(&settings);
    HarnessCapabilities {
        task_caller_identity: Some((
            leak_str(&settings.protocol.caller_identity_meta),
            leak_str(&settings.env.thread_id),
        )),
        windows_powershell_custody: true,
        stream_failure_closes_input: true,
        agent_runtime_deadlines: true,
        legacy_pre_write_refusals: &[LegacyPreWriteRefusal::SendSourceGate {
            location: SEND_SOURCE_GATE_LOCATION,
            origin_evidence: SEND_SOURCE_GATE_EVIDENCE,
        }],
        catalogue_provider: eliot_core::api::harness::CatalogueProvider::Fixed(catalogue_provider),
        instruction_inventory: instructions.inventory,
        native_route: NativeRoute::ResponsesProxy {
            endpoint_keys,
            reserved_providers,
        },
        profile: ProfileCapabilities {
            fields,
            read_only_markers,
            named_profile: Some(crate::profile_config::MAPPING),
            launch_model_scope: eliot_core::api::harness::LaunchModelScope::FixedRoute,
            environment: eliot_core::api::harness::ProfileEnvironment {
                auth_scope: env_names,
                cleanup_roots: env_names,
                protected_env: env_names,
                protected_home_paths: home_paths,
                protected_cleanup_names: home_paths,
                ..Default::default()
            },
            script_wrapper_cmd: true,
            project_doc_max_bytes: true,
            cyber_access_program: true,
            native_subagents_policy: Some(NativeSubagentsPolicy {
                default_allowed: true,
                can_deny: true,
            }),
            ..ProfileCapabilities::default()
        },
        quota_readback: Some(NativeQuotaReadback {
            runs_profile_command: Some(|_| true),
            method: rate_limits_method,
            unsupported_note: Some(unsupported_note),
            ..quota_readback(
                crate::discovery::quota_evidence,
                crate::discovery::quota_usage_windows,
                quota_note,
            )
        }),
        external_route: Some(|profile, _| {
            profile
                .get("route_binding")
                .is_some_and(|value| !value.is_null())
                .then_some(
                    "Codex profile routes through an adopted proxy; ChatGPT account limits would describe the direct route",
                )
        }),
        adhoc_effort: Some(AdhocEffort::Freeform),
        adhoc_launch: Some(adhoc_launch(
            sandbox_permissions(
                true,
                "approval_policy",
                [
                    SandboxApprovalPolicy::OnRequest.as_str(),
                    SandboxApprovalPolicy::Never.as_str(),
                    SandboxApprovalPolicy::Never.as_str(),
                ],
            ),
            McpPolicy::Minimal,
        )),
        documentation_section: Some("docs/harnesses/codex.md#sources"),
        native_access_bounds: Some(native_access_bounds),
        workspace_write_commit_roots: true,
        effort: true,
        provider_response_withholding: true,
        turn_completed_reports_effective_model: true,
        provider_response_route_identity: Some(response_route_identity),
        route_client_key_env_selector: Some(is_route_selector_env_name),
        owner_rules_delivery: eliot_core::api::OwnerRulesDeliveryMethod::DeveloperInstructions,
        project_instruction_read: instructions.project_read,
        user_instruction_files: instructions.user_files,
        requires_pass_env: true,
        frozen_store_environment: Some(eliot_core::api::harness::FrozenStoreEnvironment {
            display_name: "Codex",
            selectors: env_names,
            state_selector,
            account_identity_keys,
            private_directory,
            guard_file,
            binding_refusal: "Codex on a private stand requires its stand-owned SQLite root and original home selection; launch a fresh Agent if the retained binding differs",
        }),
        native_discovery: true,
        reconcile_unfinished_tools: true,
        native_archive: Some(eliot_core::api::harness::NativeArchiveBinding::FrozenStore),
        native_delete: true,
        turn_history_readback: true,
        agent_identity_env: true,
        launch_default_policy: LaunchDefaultPolicy::NativeMarkedDefault,
        guard_refusal_point: Some(InjectPoint::ActiveTurn),
        compact: true,
        observed_families: eliot_core::OBSERVED_ROLLOUT_FAMILIES,
        observed_live_families: eliot_core::OBSERVED_ROLLOUT_FAMILIES,
        native_child_families: NATIVE_CHILD_FAMILIES,
        executable_stems,
        detached_runtime: true,
        version_prefixes,
        input_token_accounting: InputTokenAccounting::IncludesCacheReads,
        ..HarnessCapabilities::default()
    }
}

fn native_access_bounds(snapshot: &Value) -> Option<NativeAccessBounds> {
    let permissions = snapshot["permissions"].as_str()?;
    let approval = snapshot["approval_policy"].as_str()?;
    if permissions == SandboxPermissions::ReadOnly.as_str() {
        Some((0, 0))
    } else if permissions == SandboxPermissions::WorkspaceWrite.as_str() {
        if approval == SandboxApprovalPolicy::OnRequest.as_str() {
            Some((1, 1))
        } else if approval == SandboxApprovalPolicy::Never.as_str() {
            Some((2, 2))
        } else {
            None
        }
    } else if permissions == SandboxPermissions::DangerFullAccess.as_str() {
        Some((3, 3))
    } else {
        None
    }
}

pub(super) const NATIVE_CHILD_FAMILIES: &[&str] = &["session", "turn", "message"];

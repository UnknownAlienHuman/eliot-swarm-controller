//! Claude native adapter capability declaration.

use eliot_core::ErrorCode;
use eliot_core::McpPolicy;
use eliot_core::api::harness::{
    AdhocEffort, AdhocLaunchDefaults, DocumentedModelCatalog, LegacyPreWriteRefusal,
    ModelReaderOptions, NativeAccessBounds, NativeRoute, ProfileCapabilities,
    ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities, InputTokenAccounting};
use eliot_plugin::capabilities::{
    adhoc_launch, leak_one, leak_str, leak_strs, sandbox_permissions,
};
use serde_json::Value;

pub fn declaration(defaults: bool) -> HarnessCapabilities {
    let settings = if defaults {
        crate::settings::defaults()
    } else {
        crate::settings::load_or_defaults()
    };
    let dictionaries = &settings.dictionaries;
    let efforts = crate::profile_config::efforts();
    let permission_modes = crate::profile_config::permission_modes();
    let instruction_files = crate::instructions::declare(&settings);
    let adhoc_modes = &dictionaries.adhoc_modes;
    let adhoc = [
        adhoc_modes.first().map(String::as_str).unwrap_or_default(),
        adhoc_modes.get(1).map(String::as_str).unwrap_or_default(),
        adhoc_modes.get(2).map(String::as_str).unwrap_or_default(),
    ];
    let config_env = leak_str(&settings.files.config_dir_env);
    let home_dir = leak_str(&settings.files.home_dir);
    HarnessCapabilities {
        discovery_store: Some(|_, env| {
            let key = crate::settings::load()?.files.config_dir_env;
            Ok(crate::history::claude_scope(env[&key].as_str()).into())
        }),
        legacy_pre_write_refusals: &[LegacyPreWriteRefusal::SteerContextRendering],
        skill_wrapper: Some(eliot_core::api::harness::NativeSkillWrapper {
            directory: leak_str(&settings.files.skill_plugin_dir),
            filename: leak_str(&settings.files.skill_plugin_manifest),
            manifest: skill_manifest,
        }),
        catalogue_provider: eliot_core::api::harness::CatalogueProvider::Fixed(leak_str(
            &settings.models.catalogue_provider,
        )),
        instruction_inventory: instruction_files.inventory,
        native_route: NativeRoute::FixedCredential("claude-cli-oauth"),
        detached_runtime: true,
        agent_runtime_deadlines: true,
        profile: ProfileCapabilities {
            fields: Box::leak(
                vec![
                    ProfileFieldDeclaration {
                        key: "effort",
                        label: "Effort",
                        values: efforts,
                        use_catalogue_efforts: false,
                    },
                    ProfileFieldDeclaration {
                        key: "approval",
                        label: "Permission mode",
                        values: permission_modes,
                        use_catalogue_efforts: false,
                    },
                ]
                .into_boxed_slice(),
            ),
            owner_subscription_reserve: true,
            read_only_markers: Box::leak(
                vec![("permission_mode", leak_str(&dictionaries.read_only_mode))]
                    .into_boxed_slice(),
            ),
            named_profile: Some(crate::profile_config::mapping()),
            launch_model_scope: eliot_core::api::harness::LaunchModelScope::FixedRoute,
            environment: eliot_core::api::harness::ProfileEnvironment {
                store_paths: leak_one(config_env),
                legacy_captured_paths: leak_one(config_env),
                route_values: leak_strs(&settings.env.route_values),
                binary_modes: leak_strs(&settings.env.binary_modes),
                credential_presence: leak_strs(&settings.env.credential_presence),
                model_pins: leak_strs(&settings.env.model_pins),
                credential_directory: Some(config_env),
                auth_scope: leak_one(config_env),
                cleanup_roots: leak_one(config_env),
                protected_env: leak_one(config_env),
                protected_home_paths: leak_one(home_dir),
                protected_cleanup_names: leak_one(home_dir),
                ..Default::default()
            },
            approval_field: Some("permission_mode"),
            route_selectors_resolved: true,
            route_scope_secret_names: leak_strs(&settings.env.route_scope_secret_names),
            latest_cmd: true,
            command_refusal: Some(eliot_plugin::capabilities::absolute_native_command_refusal),
            native_subagents_policy: Some(NativeSubagentsPolicy {
                default_allowed: true,
                can_deny: true,
            }),
            ..ProfileCapabilities::default()
        },
        model_reader: ModelReaderOptions {
            interruption_code: Some(&eliot_core::ErrorCode::Unknown),
            ..ModelReaderOptions::default()
        },
        external_route: Some(external_route),
        documented_models: Some(DocumentedModelCatalog {
            entries: crate::native::models::documented_models,
            note: "Claude native initialize inventory is unavailable for this scope. Entries are documented aliases and full model ids with unknown availability. The CLI default applies when no model is passed.",
            unverified_route: "Claude model catalogue route could not be verified",
            empty_native_inventory: "Claude model.list returned no usable ids in its projected inventory",
        }),
        adhoc_effort: Some(AdhocEffort::Choices {
            values: efforts,
            refusal: crate::profile_config::effort_refusal(),
        }),
        adhoc_launch: Some(AdhocLaunchDefaults {
            mcp: McpPolicy::Minimal,
            pass_env: leak_one(config_env),
            ..adhoc_launch(
                sandbox_permissions(
                    false,
                    "permission_mode",
                    [leak_str(adhoc[0]), leak_str(adhoc[1]), leak_str(adhoc[2])],
                ),
                McpPolicy::Minimal,
            )
        }),
        documentation_section: Some("docs/harnesses/claude-code.md#sources-and-unresolved-facts"),
        native_delete: true,
        turn_completed_reports_effective_model: true,
        configure_effort_refusal: Some(
            "Claude effort applies only at launch and cannot change mid-session (launch_only)",
        ),
        native_access_bounds: Some(native_access_bounds),
        effort: true,
        owner_rules_delivery: eliot_core::api::OwnerRulesDeliveryMethod::AppendSystemPromptFile,
        project_instruction_read: instruction_files.project_read,
        resume_config: true,
        compact: true,
        accepts_send_during_native_turn: true,
        configure_reports_accepted_model: true,
        configure_session_mode: ConfigureSessionMode::WhenModelPresent,
        configure_requires_idle_turn: true,
        executable_stems: leak_one(&settings.install.exe_stem),
        version_prefixes: leak_strs(&settings.install.version_prefixes),
        input_token_accounting: InputTokenAccounting::ExcludesCacheWrites,
        ..HarnessCapabilities::default()
    }
}

fn external_route(_: &Value, environment: &Value) -> Option<&'static str> {
    let markers = crate::settings::load_or_defaults()
        .env
        .external_route_markers;
    let names: Vec<&str> = markers.iter().map(String::as_str).collect();
    eliot_plugin::quota::has_nonempty_env_marker(environment, &names).then_some(
        "Claude profile route is external or ambiguous; CLI OAuth quota would describe an unverified route",
    )
}

fn native_access_bounds(snapshot: &Value) -> Option<NativeAccessBounds> {
    let dictionaries = crate::settings::load_or_defaults().dictionaries;
    let mode = snapshot["permission_mode"].as_str();
    match mode {
        Some(mode) if dictionaries.read_only_mode.as_str() == mode => Some((0, 0)),
        Some(mode) if dictionaries.ask_modes.iter().any(|known| known == mode) => Some((1, 1)),
        Some(mode) if dictionaries.auto_modes.iter().any(|known| known == mode) => Some((2, 2)),
        Some(mode) if dictionaries.full_modes.iter().any(|known| known == mode) => Some((3, 3)),
        // The CLI default can come from settings outside the frozen profile.
        None => Some((1, 3)),
        Some(_) => None,
    }
}

pub(crate) fn terminal_outcome(status: Option<&str>) -> eliot_core::TurnOutcome {
    use eliot_core::TurnOutcome;
    match status.map(str::trim) {
        Some("success" | "completed") => TurnOutcome::Success,
        Some("cancelled" | "interrupted" | "aborted_streaming" | "aborted_tools") => {
            TurnOutcome::Interrupted
        }
        Some("error" | "failed" | "failure") => TurnOutcome::Failure,
        Some(reason)
            if {
                let lower = reason.to_lowercase();
                ["api_error", "error", "failed", "failure"]
                    .iter()
                    .any(|prefix| lower.starts_with(prefix))
            } =>
        {
            TurnOutcome::Failure
        }
        _ => TurnOutcome::Interrupted,
    }
}

fn skill_manifest() -> eliot_core::Result<String> {
    serde_json::to_string_pretty(&serde_json::json!({
        "name": eliot_plugin::skill::SKILL_NAME,
        "version": env!("CARGO_PKG_VERSION"),
        "description": "Eliot Swarm coordination: identity, mail, claims, shared variables, children and handoff.",
        "skills": ["./skills/eliot-swarm"],
    }))
    .map_err(|_| eliot_core::Error::new(ErrorCode::Internal, "skill plugin manifest could not be encoded"))
}

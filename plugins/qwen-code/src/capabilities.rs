//! Qwen Code native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocPermissions, LegacyPreWriteRefusal, NativeAccessBounds, NativeRoute, ProfileCapabilities,
    ProfileEnvironment, ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities, TaskRouteCapability};
use eliot_core::{CommandVerb, InjectPoint, McpPolicy};
use eliot_plugin::capabilities::adhoc_launch;
use serde_json::Value;

use crate::profile::{QWEN_EFFORTS, QWEN_MODES};

pub fn declaration() -> HarnessCapabilities {
    HarnessCapabilities {
        task_route_minimum: Some([0, 30, 0]),
        task_route_capabilities: &TaskRouteCapability::REQUIRED,
        task_route_capability_probe: Some(crate::install::task_route_capability_probe),
        detached_runtime: true,
        agent_runtime_deadlines: true,
        // Qwen Code compacts through native `/compress` prompt text; ACP has
        // no compaction method.
        compact: false,
        legacy_pre_write_refusals: &[
            LegacyPreWriteRefusal::StaleTurn(
                CommandVerb::Interrupt,
                eliot_plugin::acp::vendor::CANCEL_TURN_REFUSAL,
            ),
            LegacyPreWriteRefusal::SendStreamUnresolved("Qwen Code stream is unresolved"),
        ],
        oversized_frame_prefixes: &[
            "Qwen Code stream ended on an oversized frame (frame_oversized ",
            "Qwen Code stream contained an invalid frame (frame_oversized ",
        ],
        native_auth: None,
        native_route: NativeRoute::FixedCredential("qwen-code-native"),
        profile: ProfileCapabilities {
            fields: &[
                ProfileFieldDeclaration {
                    key: "mode",
                    label: "Mode",
                    values: &QWEN_MODES,
                    use_catalogue_efforts: false,
                },
                ProfileFieldDeclaration {
                    key: "effort",
                    label: "Effort",
                    values: &QWEN_EFFORTS,
                    use_catalogue_efforts: true,
                },
            ],
            read_only_markers: &[("mode", "plan")],
            named_profile: Some(crate::profile::MAPPING),
            environment: ProfileEnvironment {
                protected_env: &["QWEN_HOME"],
                protected_home_paths: &[".qwen"],
                protected_cleanup_names: &[".qwen"],
                ..Default::default()
            },
            command_refusal: Some(|cmd| {
                let path = std::path::Path::new(cmd);
                let stem = path.file_stem().and_then(|stem| stem.to_str());
                let extension = path.extension().and_then(|extension| extension.to_str());
                if stem.is_some_and(|stem| stem.eq_ignore_ascii_case("qwen"))
                    || extension.is_some_and(|extension| extension.eq_ignore_ascii_case("js"))
                {
                    return Some(
                        "must name the JavaScript runtime (node or bun) that runs Qwen Code's cli-entry.js, not the qwen shim or the script",
                    );
                }
                crate::install::entry_for(path).is_none().then_some(
                    "must name the runtime inside a Qwen Code install (<root>/node/node or <root>/bun/bun beside <root>/lib/cli-entry.js); a shared runtime cannot name one Qwen Code package",
                )
            }),
            native_subagents_policy: Some(NativeSubagentsPolicy::allow_by_default()),
            ..ProfileCapabilities::default()
        },
        adhoc_launch: Some(adhoc_launch(
            AdhocPermissions::RefuseFull(
                "Qwen Code full access is the yolo mode of a named profile",
            ),
            McpPolicy::Inherit,
        )),
        documentation_section: Some("docs/harnesses/qwen-code.md#native-identity-and-transport"),
        native_access_bounds: Some(native_access_bounds),
        effort: true,
        reader_executable_discovery: true,
        resume_config: true,
        native_delete: false,
        guard_refusal_point: Some(InjectPoint::TurnSafePoint),
        configure_session_mode: ConfigureSessionMode::Always,
        configure_reports_effort_verification: true,
        ..HarnessCapabilities::default()
    }
}

fn native_access_bounds(snapshot: &Value) -> Option<NativeAccessBounds> {
    match snapshot["mode"].as_str() {
        Some("yolo") => Some((3, 3)),
        Some("plan") => Some((0, 0)),
        Some("default" | "auto-edit" | "auto") | None => Some((1, 2)),
        Some(_) => None,
    }
}

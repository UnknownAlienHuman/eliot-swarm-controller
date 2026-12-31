//! Qwen Code native adapter capability declaration.

use eliot_core::api::harness::{
    AdhocPermissions, NativeAccessBounds, NativeRoute, ProfileCapabilities, ProfileEnvironment,
    ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities};
use eliot_core::{InjectPoint, McpPolicy};
use eliot_plugin::capabilities::{adhoc_launch, leak_one, leak_strs};
use serde_json::Value;

pub fn declaration(defaults: bool) -> HarnessCapabilities {
    let settings = if defaults {
        crate::settings::defaults()
    } else {
        crate::settings::load_or_defaults()
    };
    let modes = leak_strs(&settings.dictionaries.modes);
    let efforts = leak_strs(&settings.dictionaries.efforts);
    let fields: &'static [ProfileFieldDeclaration] = Box::leak(
        vec![
            ProfileFieldDeclaration {
                key: "mode",
                label: "Mode",
                values: modes,
                use_catalogue_efforts: false,
            },
            ProfileFieldDeclaration {
                key: "effort",
                label: "Effort",
                values: efforts,
                use_catalogue_efforts: true,
            },
        ]
        .into_boxed_slice(),
    );
    let read_only_markers: &'static [(&'static str, &'static str)] = match modes.first() {
        Some(plan) => Box::leak(vec![("mode", *plan)].into_boxed_slice()),
        None => &[],
    };
    HarnessCapabilities {
        steer_next_turn: true,
        detached_runtime: true,
        agent_runtime_deadlines: true,
        // Qwen Code compacts through native `/compress` prompt text; ACP has
        // no compaction method.
        compact: false,
        legacy_pre_write_refusals: &[],
        oversized_frame_prefixes: &[
            "Qwen Code stream ended on an oversized frame (frame_oversized ",
            "Qwen Code stream contained an invalid frame (frame_oversized ",
        ],
        native_auth: None,
        native_route: NativeRoute::FixedCredential("qwen-code-native"),
        profile: ProfileCapabilities {
            fields,
            read_only_markers,
            named_profile: Some(crate::profile::MAPPING),
            environment: ProfileEnvironment {
                protected_env: leak_one(&settings.files.home_env),
                protected_home_paths: leak_one(&settings.files.home_dir),
                protected_cleanup_names: leak_one(&settings.files.home_dir),
                ..Default::default()
            },
            command_refusal: Some(|cmd| {
                let settings = crate::settings::load_or_defaults();
                let path = std::path::Path::new(cmd);
                let stem = path.file_stem().and_then(|stem| stem.to_str());
                let extension = path.extension().and_then(|extension| extension.to_str());
                let entry_extension = std::path::Path::new(&settings.files.entry_file)
                    .extension()
                    .and_then(|extension| extension.to_str());
                if stem.is_some_and(|stem| stem.eq_ignore_ascii_case(&settings.install.exe_stem))
                    || extension.is_some_and(|extension| {
                        entry_extension.is_some_and(|known| extension.eq_ignore_ascii_case(known))
                    })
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
    // The bounds follow the mode dictionary positions: the first mode
    // is read-only, the last mode is full access, and every other
    // known mode sits in between.
    let modes = crate::settings::load_or_defaults().dictionaries.modes;
    match snapshot["mode"].as_str() {
        Some(mode) if modes.last().is_some_and(|last| last == mode) => Some((3, 3)),
        Some(mode) if modes.first().is_some_and(|first| first == mode) => Some((0, 0)),
        Some(mode) if modes.iter().any(|known| known == mode) => Some((1, 2)),
        None => Some((1, 2)),
        Some(_) => None,
    }
}

//! Qwen Code native adapter capability declaration.

use std::sync::OnceLock;

use eliot_core::api::harness::{
    AdhocPermissions, NativeAccessBounds, NativeRoute, ProfileCapabilities, ProfileEnvironment,
    ProfileFieldDeclaration,
};
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{ConfigureSessionMode, HarnessCapabilities};
use eliot_core::{InjectPoint, McpPolicy};
use eliot_plugin::capabilities::adhoc_launch;
use serde_json::Value;

/// Leak one settings dictionary into a process-lifetime `&'static`
/// slice. `HarnessCapabilities` holds `&'static` slices, so the
/// declaration cannot borrow the settings it reads; the first read is
/// cached and later edits apply to the runtime reads, which re-read
/// the settings file on every use.
fn dictionary_values(values: Vec<String>) -> &'static [&'static str] {
    let strings: &'static [String] = Box::leak(values.into_boxed_slice());
    let refs: Vec<&'static str> = strings.iter().map(String::as_str).collect();
    Box::leak(refs.into_boxed_slice())
}

/// The mode dictionary from the same settings the runtime validates
/// against (`[harness.qwen-code]` in `config.toml`).
fn modes() -> &'static [&'static str] {
    static MODES: OnceLock<&'static [&'static str]> = OnceLock::new();
    MODES.get_or_init(|| dictionary_values(crate::settings::load_or_defaults().dictionaries.modes))
}

/// The effort dictionary from the same settings the runtime validates
/// against (`[harness.qwen-code]` in `config.toml`).
fn efforts() -> &'static [&'static str] {
    static EFFORTS: OnceLock<&'static [&'static str]> = OnceLock::new();
    EFFORTS
        .get_or_init(|| dictionary_values(crate::settings::load_or_defaults().dictionaries.efforts))
}

fn fields() -> &'static [ProfileFieldDeclaration] {
    static FIELDS: OnceLock<&'static [ProfileFieldDeclaration]> = OnceLock::new();
    FIELDS.get_or_init(|| {
        Box::leak(
            vec![
                ProfileFieldDeclaration {
                    key: "mode",
                    label: "Mode",
                    values: modes(),
                    use_catalogue_efforts: false,
                },
                ProfileFieldDeclaration {
                    key: "effort",
                    label: "Effort",
                    values: efforts(),
                    use_catalogue_efforts: true,
                },
            ]
            .into_boxed_slice(),
        )
    })
}

/// The read-only marker names the first dictionary mode (the plan
/// mode in the built-in defaults), in the same leaked shape as the
/// field values.
fn read_only_markers() -> &'static [(&'static str, &'static str)] {
    static MARKERS: OnceLock<&'static [(&'static str, &'static str)]> = OnceLock::new();
    MARKERS.get_or_init(|| match modes().first() {
        Some(plan) => Box::leak(vec![("mode", *plan)].into_boxed_slice()),
        None => &[],
    })
}

pub fn declaration() -> HarnessCapabilities {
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
            fields: fields(),
            read_only_markers: read_only_markers(),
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

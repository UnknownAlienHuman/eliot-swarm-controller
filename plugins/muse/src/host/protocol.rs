use super::*;
use eliot_plugin::PluginManifest;
use eliot_plugin::protocol::stream_sources;
use std::collections::BTreeMap;

pub(super) const RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) const VIEW_PAGE_SIZE: i64 = 1000;
pub(crate) const MAX_VIEW_PAGES: usize = 4;

pub(crate) fn muse_scope(muse_home: &str) -> String {
    let canonical_home = if cfg!(windows) {
        muse_home.to_lowercase()
    } else {
        muse_home.to_owned()
    };
    let hash = eliot_core::fnv1a64(&canonical_home);
    format!("muse-home:{hash:016x}")
}

/// Mint a caller-selected SS3.1.1 idempotency handle. A ULID and a UUIDv7
/// share the same 48-bit unix-millisecond prefix, so setting the version and
/// variant bits on fresh ULID bytes yields a valid UUIDv7 without a new
/// dependency; the randomness comes from the ULID generator.
pub(crate) fn new_command_id() -> String {
    let mut bytes = ulid::Ulid::generate().0.to_be_bytes();
    bytes[6] = (bytes[6] & 0x0F) | 0x70;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

pub(super) fn command_id_from_ulid(value: &str) -> std::result::Result<String, ulid::DecodeError> {
    let mut bytes = ulid::Ulid::from_string(value)?.0.to_be_bytes();
    bytes[6] = (bytes[6] & 0x0F) | 0x70;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32],
    ))
}

pub(super) fn muse_manifest() -> PluginManifest {
    PluginManifest::per_agent(
        "muse",
        env!("CARGO_PKG_VERSION"),
        &[
            "launch",
            "resume",
            "send",
            "configure",
            "compact",
            "steer",
            "interrupt",
            "approve",
            "deny",
            "answer",
            "inject",
            "stop",
        ],
        eliot_plugin::protocol::ManifestFeatures {
            discover: false,
            observe: false,
            start_requires_input: false,
            native_children: false,
            task_live_edits: true,
        },
        BTreeMap::from([(
            "controlled".to_owned(),
            stream_sources(&["message", "request", "session", "tool", "turn"]),
        )]),
        "none",
    )
}

/// Native arguments for `muse serve`. Full access passes `--disable-sandbox`
/// at host startup; default/workspace-write retains host-default sandboxing.
pub(super) fn muse_serve_args(permissions: &str, model: Option<&str>) -> Vec<OsString> {
    let mut args = vec![OsString::from("serve")];
    if let Some(model) = model {
        args.extend([OsString::from("--model"), OsString::from(model)]);
        if is_contributor_model(model) {
            args.extend([OsString::from("--contributor-mode"), OsString::from("on")]);
        }
    }
    if permissions == "danger-full-access" {
        args.push(OsString::from("--disable-sandbox"));
    }
    args
}

//! Exact historical interrupt evidence from Claude's main transcript.

use eliot_core::ErrorCode;
use eliot_core::{Error, Result, api::TurnResolveStatus};
use eliot_plugin::{
    protocol::NativeTurnEvidenceRequest,
    turn_readback::{find_exact_history, is_native_uuid, read_history_records},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::PathBuf,
    time::{Duration, Instant},
};

/// Stable identity of a Claude config directory for evidence binding.
/// Native scope names the CLI config identity: the hashed canonical
/// `CLAUDE_CONFIG_DIR` when the target environment sets one, else the CLI
/// default resolution, which the plugin must not guess at. The raw directory
/// is also a pass_env secret value on the daemon, and committed scope
/// metadata must never collide with it: the daemon rejects secret-bearing
/// immutable metadata, which used to wedge the launch unknown on its very
/// first batch. Same FNV-1a shape as the Codex home scope.
/// Moved from the session host: both launch stamping and readback validation
/// need the same scope, and history must not depend on the host.
pub(crate) fn claude_scope(config_dir: Option<&str>) -> String {
    match config_dir.filter(|dir| !dir.trim().is_empty()) {
        Some(dir) => {
            let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| PathBuf::from(dir));
            let mut canonical = canonical.to_string_lossy().into_owned();
            if cfg!(windows) {
                canonical = canonical.to_lowercase();
            }
            let mut hash = 0xcbf29ce484222325u64;
            for byte in canonical.bytes() {
                hash ^= u64::from(byte);
                hash = hash.wrapping_mul(0x100000001b3);
            }
            format!("claude-config:{hash:016x}")
        }
        None => "claude-config:default".to_owned(),
    }
}

pub(crate) async fn read(raw: &Value) -> Result<Value> {
    let request: NativeTurnEvidenceRequest = serde_json::from_value(raw.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "Invalid Claude history binding"))?;
    tokio::task::spawn_blocking(move || {
        let outcome = interrupted(&request)?;
        Ok(
            json!({"native_scope":request.native_scope,"native_ref":request.native_ref,
            "turn_id":request.turn_id,"outcome":outcome.then_some(TurnResolveStatus::Interrupted)}),
        )
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Unavailable, "Claude history reader stopped"))?
}

/// Compact message link: the interrupt walk follows parent links and matches
/// prompts, so decoded 16-byte ids plus three flags replace the owned
/// strings. UUID comparison is case-insensitive; the harness mints lowercase.
#[derive(Clone, Copy, Default)]
struct Node {
    parent: Option<[u8; 16]>,
    prompt: Option<[u8; 16]>,
    input: bool,
    sdk_input: bool,
    interrupt: bool,
}

fn uuid16(value: &str) -> Option<[u8; 16]> {
    if !is_native_uuid(value) {
        return None;
    }
    let mut out = [0u8; 16];
    let mut hex = value.bytes().filter(|byte| *byte != b'-');
    for slot in out.iter_mut() {
        let high = hex.next().and_then(hex_val)?;
        let low = hex.next().and_then(hex_val)?;
        *slot = high << 4 | low;
    }
    Some(out)
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn interrupted(r: &NativeTurnEvidenceRequest) -> Result<bool> {
    if r.profile["harness"] != "claude"
        || !is_native_uuid(&r.native_ref)
        || !is_native_uuid(&r.turn_id)
    {
        return Ok(false);
    }
    let get_env = |key: &str| r.target_environment[key].as_str().filter(|s| !s.is_empty());
    let config = get_env("CLAUDE_CONFIG_DIR");
    if claude_scope(config) != r.native_scope {
        return Ok(false);
    }
    let roots = if let Some(config) = config {
        vec![PathBuf::from(config)]
    } else {
        ["HOME", "USERPROFILE"]
            .into_iter()
            .filter_map(get_env)
            .map(|home| PathBuf::from(home).join(".claude"))
            .collect()
    };
    let mut roots: Vec<_> = roots
        .into_iter()
        .filter(|r| r.is_absolute())
        .filter_map(|r| r.canonicalize().ok())
        .collect();
    roots.sort();
    roots.dedup();
    let deadline = Instant::now() + Duration::from_secs(5);
    let filename = format!("{}.jsonl", r.native_ref);
    let Some(path) = find_exact_history(
        roots.iter().map(|r| r.join("projects")),
        1,
        |name| name == filename,
        deadline,
    )?
    else {
        return Ok(false);
    };
    let Some(root) = roots
        .iter()
        .find(|root| path.starts_with(root.join("projects")))
    else {
        return Ok(false);
    };
    let mut nodes: HashMap<[u8; 16], Node> = HashMap::new();
    read_history_records(
        &path,
        &root.join("projects"),
        deadline,
        r.native_ref.as_bytes(),
        |record| {
            if record["sessionId"].as_str() != Some(r.native_ref.as_str())
                || record["isSidechain"].as_bool() != Some(false)
            {
                return Ok(());
            }
            let Some(id) = record["uuid"].as_str().and_then(uuid16) else {
                return Ok(());
            };
            let user = record["type"] == "user" && record["message"]["role"] == "user";
            let content = record["message"]["content"].as_array();
            let tool_result = content.is_some_and(|parts| {
                !parts.is_empty() && parts.iter().all(|part| part["type"] == "tool_result")
            });
            let marker=user && record.get("turnOrigin").is_none() && record.get("turnPromptId").is_none()
            && content.is_some_and(|parts| matches!(parts.as_slice(),[part]
                if part["type"]=="text" && matches!(part["text"].as_str(),
                    Some("[Request interrupted by user]" | "[Request interrupted by user for tool use]"))));
            let node = Node {
                parent: record["parentUuid"].as_str().and_then(uuid16),
                prompt: record["promptId"].as_str().and_then(uuid16),
                input: user && !tool_result && !marker,
                sdk_input: record["turnOrigin"] == "sdk"
                    && record["turnPromptId"].as_str().is_some_and(|id| {
                        is_native_uuid(id) && record["promptId"].as_str() == Some(id)
                    }),
                interrupt: marker,
            };
            if nodes.insert(id, node).is_some() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Claude transcript repeats a native message identity",
                ));
            }
            Ok(())
        },
    )?;
    let Some(turn) = uuid16(&r.turn_id) else {
        return Ok(false);
    };
    let Some(input) = nodes
        .get(&turn)
        .filter(|node| node.input && node.sdk_input && node.prompt.is_some())
    else {
        return Ok(false);
    };
    let prompt = input.prompt;
    for marker in nodes
        .values()
        .filter(|node| node.interrupt && node.prompt == prompt)
    {
        let mut parent = marker.parent;
        for _ in 0..nodes.len() {
            if Instant::now() >= deadline {
                return Err(eliot_plugin::turn_readback::history_limit_exceeded());
            }
            let Some(id) = parent else {
                break;
            };
            if id == turn {
                return Ok(true);
            }
            let Some(node) = nodes.get(&id).filter(|node| !node.input) else {
                break;
            };
            parent = node.parent;
        }
    }
    Ok(false)
}

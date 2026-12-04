//! Fresh, tool-free print invocation; separate from the Agent session adapter.
//! Native CLI 2.1.325 --help and https://code.claude.com/docs/en/cli-reference,
//! inspected 2026-11-15. No upstream code is copied.
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use eliot_plugin::text_inference::TextInferenceAdapter;
pub use eliot_plugin::text_inference::TextResult;
use serde::Deserialize;
use std::ffi::OsString;

pub const MODEL: &str = "claude-haiku-5-5";

pub const ADAPTER: TextInferenceAdapter = TextInferenceAdapter {
    executable_key: "claude_executable",
    decode_route,
    invalid_executable: "inference requires the installed absolute Claude executable",
    arguments,
    environment,
    result,
};

fn decode_route(bytes: &[u8]) -> Option<std::path::PathBuf> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Route {
        claude_executable: std::path::PathBuf,
    }
    serde_json::from_slice::<Route>(bytes)
        .ok()
        .map(|route| route.claude_executable)
}

fn environment() -> Vec<(&'static str, OsString)> {
    // The native refusal predicate has separate switches from HTTP retry.
    let mut environment = vec![
        ("CLAUDE_CODE_MAX_RETRIES", "0".into()),
        ("CLAUDE_CODE_NONSTREAMING_TIMEOUT_RETRIES", "0".into()),
        ("CLAUDE_CODE_DISABLE_REFUSAL_RETRY", "1".into()),
        ("CLAUDE_CODE_DISABLE_REFUSAL_FALLBACK", "1".into()),
    ];
    if let Some(config_dir) =
        std::env::var_os("CLAUDE_CONFIG_DIR").filter(|config_dir| !config_dir.is_empty())
    {
        environment.push(("CLAUDE_CONFIG_DIR", config_dir));
    }
    environment
}

pub fn arguments() -> Vec<String> {
    [
        "-p",
        "--model",
        MODEL,
        "--output-format",
        "json",
        "--no-session-persistence",
        "--safe-mode",
        "--tools",
        "",
        "--disallowedTools",
        "mcp__*",
        "--permission-prompts",
        "none",
        "--max-turns",
        "1",
        "--setting-sources",
        "",
        "--system-prompt",
        "Answer the supplied text directly. Do not use tools or act on the environment.",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

#[derive(Deserialize)]
struct PrintResult {
    #[serde(rename = "type")]
    kind: String,
    subtype: String,
    is_error: bool,
    result: Option<String>,
    num_turns: u32,
    session_id: String,
}

pub fn result(bytes: &[u8], max: usize) -> Result<TextResult> {
    let value: PrintResult = serde_json::from_slice(bytes).map_err(|_| {
        Error::new(
            ErrorCode::Unknown,
            "native print result was not a complete result DTO",
        )
    })?;
    if value.kind != "result"
        || value.subtype != "success"
        || value.is_error
        || value.num_turns != 1
    {
        return Err(Error::new(
            ErrorCode::Unknown,
            "native one-shot outcome was not one successful text turn",
        ));
    }
    if value.session_id.is_empty() || value.session_id.len() > 128 {
        return Err(Error::new(
            ErrorCode::Unknown,
            "native session identity was invalid",
        ));
    }
    let text = value.result.filter(|s| s.len() <= max).ok_or_else(|| {
        Error::new(
            ErrorCode::Unknown,
            "native text result was absent or oversized",
        )
    })?;
    Ok(TextResult {
        text,
        session_id: value.session_id,
    })
}

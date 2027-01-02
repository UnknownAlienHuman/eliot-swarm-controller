//! Native extensions to ACP v1 (partial usage samples and tool evidence).
use crate::acp::ConfigOption;
use eliot_core::{SessionCost, SessionUsage, TurnUsage};
use serde::Deserialize;
use serde_json::Value;

/// `session/set_config_option` result: the full echoed option set.
#[derive(Debug, Deserialize)]
pub(crate) struct SetConfigOptionResult {
    #[serde(rename = "configOptions")]
    pub config_options: Vec<ConfigOption>,
}

pub(crate) fn prompt_turn_usage(result: &Value) -> Option<TurnUsage> {
    let usage = result["usage"].as_object()?;
    TurnUsage::from_native(
        "turn",
        TurnUsage {
            input_tokens: eliot_core::usage_counter(usage.get("inputTokens")),
            output_tokens: eliot_core::usage_counter(usage.get("outputTokens")),
            cache_read_tokens: eliot_core::usage_counter(usage.get("cachedReadTokens")),
            cache_write_tokens: eliot_core::usage_counter(usage.get("cachedWriteTokens")),
            thinking_tokens: eliot_core::usage_counter(usage.get("thoughtTokens")),
            total_tokens: eliot_core::usage_counter(usage.get("totalTokens")),
            ..TurnUsage::default()
        },
    )
}

const MAX_TOOL_DIFF_PATHS: usize = 32;
const MAX_TOOL_PATH_BYTES: usize = 4096;

/// ACP often sends the path on tool_call and the output on a later update.
#[derive(Debug, Default)]
pub(crate) struct ToolFiles {
    pub paths: Vec<String>,
    pub overflowed: bool,
    pub read_path: Option<String>,
    pub partial: bool,
    pub output: bool,
}

impl ToolFiles {
    pub fn insert(&mut self, path: &str) {
        if self.paths.iter().any(|known| known == path) {
            return;
        }
        if self.paths.len() == MAX_TOOL_DIFF_PATHS {
            self.overflowed = true;
        } else {
            self.paths.push(path.to_owned());
        }
    }
}

fn tool_path(path: &str) -> Option<&str> {
    // AGY can use the file-URI path spelling for both reads and diffs.
    #[cfg(windows)]
    let path = match path.as_bytes() {
        [b'/', drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic() => &path[1..],
        _ => path,
    };
    (!path.trim().is_empty() && path.len() <= MAX_TOOL_PATH_BYTES && !path.contains('\0'))
        .then_some(path)
}

impl ToolFiles {
    pub fn observe(&mut self, update: &Value) {
        let input = &update["rawInput"];
        let output = &update["rawOutput"];
        let path = ["filePath", "file_path", "path", "Path"]
            .iter()
            .find_map(|k| input[k].as_str().and_then(tool_path))
            .or_else(|| update["locations"][0]["path"].as_str().and_then(tool_path));
        if let Some(path) = path {
            self.read_path = Some(path.to_owned());
        }
        self.partial |= [
            "offset",
            "limit",
            "startLine",
            "endLine",
            "start_line",
            "end_line",
            "StartLine",
            "EndLine",
            "ByteOffset",
        ]
        .iter()
        .any(|k| !input[k].is_null())
            || output["truncated"] == true
            || output["metadata"]["truncated"] == true
            || output["isTruncated"] == true;
        self.output |= !output.is_null()
            || update["content"]
                .as_array()
                .is_some_and(|blocks| blocks.iter().any(|b| b["content"]["text"].is_string()));
        for block in update["content"].as_array().into_iter().flatten() {
            if block["type"] == "diff"
                && let Some(path) = block["path"].as_str().and_then(tool_path)
            {
                self.insert(path);
            }
        }
    }
}

pub(crate) fn session_usage_from_update(
    update: &Value,
    previous: Option<&SessionUsage>,
) -> Option<SessionUsage> {
    let used = eliot_core::usage_counter(update.get("used"));
    let size = eliot_core::usage_counter(update.get("size"));
    let cost = &update["cost"];
    let cost_amount = cost
        .as_f64()
        .or_else(|| {
            ["amount", "value", "total"]
                .iter()
                .find_map(|k| cost[k].as_f64())
        })
        .filter(|n| n.is_finite() && *n >= 0.);
    let cost_unit = ["currency", "unit", "currencyCode"]
        .iter()
        .find_map(|k| cost[k].as_str())
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned);
    let mut merged = previous.cloned().unwrap_or_default();
    let mut changed = false;
    if used.is_some() || size.is_some() {
        let previous_context = (merged.context_used_tokens, merged.context_window_tokens);
        merged.context_used_tokens = used;
        merged.context_window_tokens = size;
        merged.retain_valid_context();
        changed = previous_context != (merged.context_used_tokens, merged.context_window_tokens);
    }
    if let Some(amount) = cost_amount {
        let cost = SessionCost {
            amount: Some(amount),
            unit: cost_unit,
        };
        if merged.cumulative_cost.as_ref() != Some(&cost) {
            merged.cumulative_cost = Some(cost);
            changed = true;
        }
    }
    if !changed {
        return None;
    }
    merged.source = Some(format!("{}:usage_update", super::vendor::vendor().harness));
    merged.observed_at = None;
    Some(merged)
}

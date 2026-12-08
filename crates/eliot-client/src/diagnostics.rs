//! Bounded, redacted startup diagnostics for local callers.
use crate::DataDir;
use eliot_core::{
    Error, FailureOrigin, MAX_STDERR_DIAGNOSTIC_BYTES, SecretPolicy, StderrDiagnostic,
    bound_stderr_diagnostics,
};
use serde_json::Value;
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DaemonStartupFailure {
    pub error_code: String,
    pub ts_ms: u128,
    pub diagnostics: Vec<StderrDiagnostic>,
    /// The source-free config parser issue from a typed Swarm startup failure.
    pub config_diagnostic: Option<String>,
}

const LOG_TAIL_BYTES: u64 = 64 * 1024;
const LOG_TAIL_RECORDS: usize = 64;
const CONFIG_STARTUP_EVIDENCE_BYTES: usize = 512;
const CONFIG_STARTUP_MAX_LINE: u32 = 128 * 1024;
const CONFIG_STARTUP_ISSUES: &[&str] = &[
    "invalid TOML syntax or value",
    "unknown configuration field",
    "unsupported configuration field",
    "daemon configuration could not be loaded",
];

/// The RPC frame bounds the input. Redact each tail before decoding it so the
/// caller can select the newest usable tail per source and cap the output.
pub(crate) fn decode_reply_diagnostics(
    entries: &mut [Value],
    policy: &SecretPolicy,
) -> Vec<StderrDiagnostic> {
    entries
        .iter_mut()
        .filter_map(|entry| {
            if let Some(Value::String(text)) = entry.pointer_mut("/snapshot/text") {
                *text = policy.redact_text(text);
            }
            eliot_core::api::discovery::decode_reply_payload(entry).ok()
        })
        .collect()
}

/// Reduce the config parser's message to fixed issue vocabulary and a line
/// number. Never persist its field text, source line or caret excerpt.
pub fn config_startup_evidence(message: &str) -> String {
    let issue = message
        .strip_prefix("config.toml:")
        .and_then(|location_and_detail| location_and_detail.split_once(": "))
        .and_then(|(location, detail)| {
            let (line, column) = location.split_once(':')?;
            let line = line.parse::<u32>().ok()?;
            let _column = column.parse::<u32>().ok()?;
            if line == 0 || line > CONFIG_STARTUP_MAX_LINE {
                return None;
            }
            let issue = detail.rsplit_once(": ")?.1;
            CONFIG_STARTUP_ISSUES
                .contains(&issue)
                .then(|| format!("config.toml, line {line}: {issue}"))
        })
        .unwrap_or_else(|| {
            "config.toml, line unavailable: daemon configuration could not be loaded".to_owned()
        });
    issue.chars().take(CONFIG_STARTUP_EVIDENCE_BYTES).collect()
}

/// Accept only the fixed evidence format emitted above from private logs.
fn validated_config_startup_diagnostic(evidence: &str) -> Option<String> {
    let (file, remainder) = evidence.split_once(", line ")?;
    if file != "config.toml" {
        return None;
    }
    let (line, issue) = remainder.split_once(": ")?;
    let line = if line == "unavailable" {
        line.to_owned()
    } else {
        let line = line.parse::<u32>().ok()?;
        if line == 0 || line > CONFIG_STARTUP_MAX_LINE {
            return None;
        }
        line.to_string()
    };
    if !CONFIG_STARTUP_ISSUES.contains(&issue) {
        return None;
    }
    let diagnostic = format!("config.toml, line {line}: {issue}");
    (diagnostic.len() <= CONFIG_STARTUP_EVIDENCE_BYTES).then_some(diagnostic)
}

/// Newest `daemon.failed` record in the bounded log tail, if any.
fn last_daemon_failure(data_dir: &Path) -> Option<DaemonStartupFailure> {
    read_log_failures(data_dir).into_iter().next_back()
}

/// Newest `daemon.failed` record at or after `since_ms`, if any. Callers pass
/// the start instant captured before spawning so an old failure is never
/// reported for a new start.
pub fn daemon_failure_since(data_dir: &Path, since_ms: u128) -> Option<DaemonStartupFailure> {
    read_log_failures(data_dir)
        .into_iter()
        .rfind(|failure| failure.ts_ms >= since_ms)
}

/// Newest `daemon.*` startup phase marker in the bounded log tail, if any. A
/// readiness timeout names the phase that stalled; a phase of `daemon.ready`
/// with failing probes means the daemon is up but rejecting the caller.
pub fn last_daemon_phase(data_dir: &Path) -> Option<String> {
    read_log_tail(data_dir).into_iter().rev().find_map(|value| {
        let code = value.get("code")?.as_str()?;
        code.starts_with("daemon.")
            .then(|| code.chars().take(64).collect())
    })
}

/// Bounded parsed records from the private daemon log tail, oldest first.
/// Only the resolved private data dir is ever read. An unvalidated or
/// missing root yields no records rather than an error with paths.
fn read_log_tail(data_dir: &Path) -> Vec<Value> {
    if DataDir::open_existing(data_dir).is_err() {
        return Vec::new();
    }
    let log_path = data_dir.join("logs").join("daemon.log");
    let mut file = match File::open(&log_path) {
        Ok(file) => file,
        Err(_) => return Vec::new(),
    };
    let size = file.metadata().map(|metadata| metadata.len()).unwrap_or(0);
    let offset = size.saturating_sub(LOG_TAIL_BYTES);
    if file.seek(SeekFrom::Start(offset)).is_err() {
        return Vec::new();
    }
    let mut bytes = Vec::new();
    // Bounded tail: at most 64 KiB plus the current line.
    if file
        .take(LOG_TAIL_BYTES.saturating_add(4096))
        .read_to_end(&mut bytes)
        .is_err()
    {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&bytes);
    let start = if offset > 0 {
        // Skip a possible partial first line when seeking into the file.
        text.find('\n').map(|index| index + 1).unwrap_or(text.len())
    } else {
        0
    };
    let tail: Vec<&str> = text[start..].lines().rev().take(LOG_TAIL_RECORDS).collect();
    let mut records = Vec::new();
    for line in tail.into_iter().rev() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Ok(value) = serde_json::from_str::<Value>(line) {
            records.push(value);
        }
    }
    records
}

fn read_log_failures(data_dir: &Path) -> Vec<DaemonStartupFailure> {
    let mut failures = Vec::new();
    for value in read_log_tail(data_dir) {
        if value.get("code").and_then(Value::as_str) != Some("daemon.failed") {
            continue;
        }
        let ts_ms = value
            .get("ts")
            .and_then(Value::as_u64)
            .map(|ts| ts as u128)
            .unwrap_or(0);
        let error_code = value
            .get("error_code")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .chars()
            .take(64)
            .collect::<String>();
        let diagnostics = value
            .get("diagnostics")
            .and_then(|diagnostics| {
                serde_json::from_value::<Vec<StderrDiagnostic>>(diagnostics.clone()).ok()
            })
            .unwrap_or_default();
        let config_diagnostic = (value
            .get("origin")
            .and_then(Value::as_str)
            .and_then(FailureOrigin::parse)
            == Some(FailureOrigin::Swarm)
            && value.get("where").and_then(Value::as_str)
                == Some(crate::startup::CONFIG_STARTUP_LOCATION))
        .then(|| {
            value
                .get("origin_evidence")
                .and_then(Value::as_str)
                .and_then(validated_config_startup_diagnostic)
        })
        .flatten();
        failures.push(DaemonStartupFailure {
            error_code,
            ts_ms,
            diagnostics,
            config_diagnostic,
        });
    }
    failures
}

/// Pick the connect-hint wording for one presence check.
fn presence(is_present: bool, present: &'static str, absent: &'static str) -> &'static str {
    if is_present { present } else { absent }
}

/// Bounded connect hint for an unreachable daemon. Names only lock/log
/// presence and the last sanitized `daemon.failed` code; never secrets.
fn daemon_connect_hint(data_dir: &Path) -> String {
    let metadata = data_dir.join("daemon.json");
    let lock = data_dir.join("daemon.lock");
    let log = data_dir.join("logs").join("daemon.log");
    let metadata_state = presence(
        metadata.is_file(),
        "daemon metadata present",
        "no daemon metadata",
    );
    let lock_state = presence(lock.is_file(), "daemon lock present", "no daemon lock");
    let log_state = presence(log.is_file(), "daemon log present", "no daemon log");
    let failure_state = match last_daemon_failure(data_dir) {
        Some(failure) => format!("last failure {}", failure.error_code),
        None => "no daemon.failed record".to_owned(),
    };
    format!(
        "hint: data_dir={}; {metadata_state}; {lock_state}; {log_state}; {failure_state}",
        data_dir.display()
    )
}

pub(crate) fn with_connect_hint(path: &Path, mut error: Error) -> Error {
    if !crate::startup::unreachable_before_admission(error.code.as_str()) {
        return error;
    }
    let hint = daemon_connect_hint(path);
    if !error.message.contains("hint: data_dir=") {
        error.message = format!("{}; {}", error.message, hint).into();
        bound_stderr_diagnostics(&mut error.diagnostics, MAX_STDERR_DIAGNOSTIC_BYTES);
    }
    error
}

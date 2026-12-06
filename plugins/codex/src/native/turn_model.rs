//! Bounded exact-turn model evidence read from a Codex rollout file.

use eliot_core::ErrorCode;
use eliot_core::{Error, Result, SecretPolicy};
use eliot_plugin::{file_final_path, file_identity};
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom},
    path::Path,
    time::Instant,
};

const MAX_LINE_BYTES: usize = 256 * 1024;
const MAX_HEADER_BYTES: usize = 256 * 1024;
const MAX_SCAN_BYTES: usize = 1024 * 1024;
const MAX_PATH_BYTES: usize = 4096;

/// Read a model only from the turn_context record for this exact native turn.
/// Missing, invalid or ambiguous evidence intentionally remains unknown.
pub(crate) fn read_turn_model(
    path: &Path,
    codex_home: &Path,
    native_ref: &str,
    turn_id: &str,
    secrets: &[String],
    deadline: Instant,
) -> Result<Option<String>> {
    validate_text(native_ref, 256)?;
    validate_text(turn_id, 256)?;
    if !path.is_absolute()
        || path.to_string_lossy().len() > MAX_PATH_BYTES
        || !path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("rollout-") && name.ends_with(".jsonl"))
        || Instant::now() >= deadline
    {
        return Ok(None);
    }

    let mut file = OpenOptions::new()
        .read(true)
        .open(path)
        .map_err(map_io_error)?;
    if !file.metadata().map_err(map_io_error)?.is_file() {
        return Ok(None);
    }
    let _identity = file_identity(&file).map_err(map_io_error)?;
    let final_path = file_final_path(&file).map_err(map_io_error)?;
    verify_final_path(&final_path, codex_home)?;
    let Some((header_bytes, header_end)) =
        read_complete_line(&mut file, 0, MAX_HEADER_BYTES, deadline)?
    else {
        return Ok(None);
    };
    let header = parse_line(&header_bytes)?;
    validate_header(&header, native_ref)?;

    let length = file.metadata().map_err(map_io_error)?.len();
    if length < header_end {
        return Ok(None);
    }
    let start = length.saturating_sub(MAX_SCAN_BYTES as u64).max(header_end);
    let bytes = read_range(&mut file, start, (length - start) as usize, deadline)?;
    let mut offset = if start == header_end {
        0
    } else {
        let Some(first_line) = bytes.iter().position(|byte| *byte == b'\n') else {
            return Ok(None);
        };
        first_line + 1
    };
    let mut found = None;
    while offset < bytes.len() {
        if Instant::now() >= deadline {
            return Ok(None);
        }
        let Some(relative_end) = bytes[offset..].iter().position(|byte| *byte == b'\n') else {
            break;
        };
        let end = offset + relative_end;
        if end - offset > MAX_LINE_BYTES {
            return Ok(None);
        }
        let line = parse_line(&bytes[offset..end])?;
        if line.kind == "turn_context"
            && line.payload.get("turn_id").and_then(Value::as_str) == Some(turn_id)
        {
            let model = line.payload.get("model").and_then(Value::as_str);
            let Some(model) = model.filter(|model| valid_model_evidence(model, secrets)) else {
                return Ok(None);
            };
            if found.as_deref().is_some_and(|previous| previous != model) {
                return Ok(None);
            }
            found = Some(model.to_owned());
        }
        offset = end + 1;
    }
    Ok(found)
}

pub(crate) fn valid_model_evidence(model: &str, secrets: &[String]) -> bool {
    !model.is_empty()
        && model.len() <= 256
        && model.trim() == model
        && !model.chars().any(char::is_control)
        && !SecretPolicy::new(secrets.iter()).contains_text(model)
}

struct RolloutLine {
    timestamp: String,
    kind: String,
    payload: Value,
}

fn parse_line(bytes: &[u8]) -> Result<RolloutLine> {
    std::str::from_utf8(bytes).map_err(|_| unavailable())?;
    let value: Value = serde_json::from_slice(bytes).map_err(|_| unavailable())?;
    let object = value.as_object().ok_or_else(integrity)?;
    let timestamp = object
        .get("timestamp")
        .and_then(Value::as_str)
        .ok_or_else(integrity)?;
    validate_text(timestamp, 128)?;
    let kind = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(integrity)?;
    let payload = object.get("payload").cloned().ok_or_else(integrity)?;
    Ok(RolloutLine {
        timestamp: timestamp.to_owned(),
        kind: kind.to_owned(),
        payload,
    })
}

fn validate_header(line: &RolloutLine, native_ref: &str) -> Result<Value> {
    if line.kind != "session_meta" {
        return Err(integrity());
    }
    let payload = line.payload.as_object().ok_or_else(integrity)?;
    let id = payload
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(integrity)?;
    let version = payload
        .get("cli_version")
        .and_then(Value::as_str)
        .ok_or_else(integrity)?;
    validate_text(id, 256)?;
    validate_text(version, 256)?;
    if id != native_ref {
        return Err(integrity());
    }
    let cwd = payload
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|cwd| !cwd.is_empty());
    if let Some(cwd) = cwd {
        validate_text(cwd, MAX_PATH_BYTES)?;
    }
    Ok(json!({
        "native_ref": id,
        "cli_version": version,
        "created_at": line.timestamp,
        "workspace": cwd,
    }))
}

fn read_complete_line(
    file: &mut File,
    offset: u64,
    max_bytes: usize,
    deadline: Instant,
) -> Result<Option<(Vec<u8>, u64)>> {
    file.seek(SeekFrom::Start(offset)).map_err(map_io_error)?;
    let mut line = Vec::with_capacity(8192);
    let mut chunk = [0u8; 8192];
    loop {
        if Instant::now() >= deadline {
            return Err(read_deadline());
        }
        let remaining = max_bytes.saturating_sub(line.len()).saturating_add(1);
        let read_len = remaining.min(chunk.len());
        let count = file.read(&mut chunk[..read_len]).map_err(map_io_error)?;
        if count == 0 {
            return Ok(None);
        }
        if let Some(newline) = chunk[..count].iter().position(|byte| *byte == b'\n') {
            if line.len().saturating_add(newline) > max_bytes {
                return Err(too_large());
            }
            line.extend_from_slice(&chunk[..newline]);
            let next = offset
                .checked_add(line.len() as u64)
                .and_then(|value| value.checked_add(1))
                .ok_or_else(too_large)?;
            return Ok(Some((line, next)));
        }
        line.extend_from_slice(&chunk[..count]);
        if line.len() > max_bytes {
            return Err(too_large());
        }
    }
}

fn read_range(file: &mut File, offset: u64, length: usize, deadline: Instant) -> Result<Vec<u8>> {
    file.seek(SeekFrom::Start(offset)).map_err(map_io_error)?;
    let mut bytes = vec![0u8; length];
    let mut filled = 0usize;
    while filled < length {
        if Instant::now() >= deadline {
            return Err(read_deadline());
        }
        let read = file.read(&mut bytes[filled..]).map_err(map_io_error)?;
        if read == 0 {
            return Err(unavailable());
        }
        filled += read;
    }
    Ok(bytes)
}

fn verify_final_path(final_path: &Path, codex_home: &Path) -> Result<()> {
    let home = fs::canonicalize(codex_home).map_err(map_io_error)?;
    if !home.is_dir() {
        return Err(unavailable());
    }
    for subdir in ["sessions", "archived_sessions"] {
        let root = match fs::canonicalize(home.join(subdir)) {
            Ok(root) => root,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(map_io_error(error)),
        };
        if !root.is_dir() || !path_within(final_path, &root) {
            continue;
        }
        return Ok(());
    }
    Err(unavailable())
}

fn path_within(path: &Path, root: &Path) -> bool {
    #[cfg(windows)]
    {
        fn normalized(path: &Path) -> String {
            let value = path.to_string_lossy().replace('/', "\\");
            let value = if let Some(tail) = value.strip_prefix("\\\\?\\UNC\\") {
                format!("\\\\{tail}")
            } else if let Some(tail) = value.strip_prefix("\\\\?\\") {
                tail.to_owned()
            } else {
                value
            };
            value.to_lowercase()
        }
        let path = normalized(path);
        let root = normalized(root);
        let root = root.trim_end_matches('\\');
        let prefix = format!("{root}\\");
        path.as_str() == root || path.starts_with(prefix.as_str())
    }
    #[cfg(not(windows))]
    {
        path != root && path.starts_with(root)
    }
}

fn validate_text(value: &str, max_bytes: usize) -> Result<()> {
    if value.trim().is_empty() || value.len() > max_bytes || value.chars().any(char::is_control) {
        return Err(integrity());
    }
    Ok(())
}

fn map_io_error(error: std::io::Error) -> Error {
    if error.kind() == std::io::ErrorKind::Unsupported {
        Error::new(
            ErrorCode::Unsupported,
            "Codex rollout file identity or final-path checks are unsupported on this platform",
        )
    } else {
        unavailable()
    }
}

fn integrity() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "Codex rollout metadata does not match the exact subject or pinned format",
    )
}

fn unavailable() -> Error {
    Error::new(
        ErrorCode::HistoryGap,
        "Codex rollout file is unavailable, replaced, truncated, or outside the selected home",
    )
}

fn read_deadline() -> Error {
    Error::new(
        ErrorCode::HistoryGap,
        "Codex rollout read exceeded its bounded deadline",
    )
}

fn too_large() -> Error {
    Error::new(
        ErrorCode::FrameTooLarge,
        "Codex rollout line, cursor, or page exceeds its configured bound",
    )
}

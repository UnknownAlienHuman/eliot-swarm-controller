use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use serde_json::Value;
use std::{
    fs::File,
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
    time::Instant,
};

const MAX_HISTORY_ENTRIES: usize = 32_768;
const MAX_RECORD_BYTES: u64 = 4 * 1024 * 1024;
/// A line carrying `\u` may decode an id the literal needle misses.
const ESCAPE_PREFIX: &[u8] = b"\\u";

type HistoryFailure = (&'static str, &'static str);

const INVENTORY: HistoryFailure = (
    "native.history.inventory",
    "Native history directory could not be enumerated",
);
const AMBIGUOUS: HistoryFailure = (
    "native.history.ambiguous",
    "More than one history file matches the native session",
);
const LIMIT: HistoryFailure = (
    "native.history.limit",
    "Native history exceeded its search or read budget",
);
const FILE: HistoryFailure = (
    "native.history.file",
    "Native history file could not be opened, read or verified",
);
const RECORD: HistoryFailure = (
    "native.history.record",
    "Native history contains an incomplete or invalid record",
);
const CHANGED: HistoryFailure = (
    "native.history.changed",
    "Native history file changed during readback",
);

fn unavailable((location, cause): HistoryFailure) -> Error {
    Error::new(ErrorCode::NativeReadback, cause).with_where(location)
}

/// Budget failure for a reader whose own evidence walk exceeds the shared
/// deadline. Fails visibly under the same `native.history.limit` location so
/// the reconcile loop logs and retries it like any other budget trip.
pub fn history_limit_exceeded() -> Error {
    unavailable(LIMIT)
}

/// Reconstruct a fixed diagnostic from the reader's failure stage. A plugin
/// reply can carry native text, so never use its message or stderr here.
pub fn history_failure_for_log(error: &Error) -> Option<Error> {
    if error.code != ErrorCode::NativeReadback {
        return None;
    }
    let location = error.failure_where.as_deref()?;
    [INVENTORY, AMBIGUOUS, LIMIT, FILE, RECORD, CHANGED]
        .into_iter()
        .find(|(known, _)| *known == location)
        .map(unavailable)
}

pub fn is_native_uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
}

fn is_link(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        metadata.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    {
        metadata.file_type().is_symlink()
    }
}

/// Search only the selected native store. No links, first-match guesses or
/// partial searches are accepted as proof of an exact subject.
pub fn find_exact_history(
    roots: impl IntoIterator<Item = PathBuf>,
    depth: usize,
    matches: impl Fn(&str) -> bool,
    deadline: Instant,
) -> Result<Option<PathBuf>> {
    let mut pending: Vec<_> = roots.into_iter().map(|root| (root, depth)).collect();
    let mut remaining = MAX_HISTORY_ENTRIES;
    let mut result = None;
    while let Some((dir, left)) = pending.pop() {
        let metadata = match std::fs::symlink_metadata(&dir) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(unavailable(INVENTORY)),
        };
        if is_link(&metadata) || !metadata.is_dir() {
            continue;
        }
        let entries = std::fs::read_dir(&dir).map_err(|_| unavailable(INVENTORY))?;
        for entry in entries {
            remaining = remaining.checked_sub(1).ok_or_else(|| unavailable(LIMIT))?;
            if Instant::now() >= deadline {
                return Err(unavailable(LIMIT));
            }
            let entry = entry.map_err(|_| unavailable(INVENTORY))?;
            let path = entry.path();
            let ty = entry.file_type().map_err(|_| unavailable(INVENTORY))?;
            if ty.is_dir() && left > 0 {
                pending.push((path, left - 1));
            } else if ty.is_file() && entry.file_name().to_str().is_some_and(&matches) {
                let metadata =
                    std::fs::symlink_metadata(&path).map_err(|_| unavailable(INVENTORY))?;
                if !is_link(&metadata) && result.replace(path).is_some() {
                    return Err(unavailable(AMBIGUOUS));
                }
            }
        }
    }
    Ok(result)
}

/// Stream every record of a native history file to `visit`, whatever the file
/// size. Memory stays bounded by the per-record cap; the deadline still
/// bounds a pathological read. Lines after the first that contain neither the
/// requested subject (`needle`, the turn or session id every relevant record
/// carries) nor a `\u` escape skip JSON parsing: a decoded id either appears
/// literally or arrives via `\u` (the only JSON escape that yields UUID
/// characters), so skipped lines cannot change the visitor's verdict, and
/// parsing gigabytes to ignore them is what the old whole-file size gate was
/// for. The first record always parses so header checks keep working, and the
/// per-line size, newline and deadline checks still cover every line.
pub fn read_history_records(
    path: &Path,
    canonical_root: &Path,
    deadline: Instant,
    needle: &[u8],
    mut visit: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    let file = File::open(path).map_err(|_| unavailable(FILE))?;
    let metadata = file.metadata().map_err(|_| unavailable(FILE))?;
    let final_path = crate::file_final_path(&file).map_err(|_| unavailable(FILE))?;
    if !metadata.is_file() || !final_path.starts_with(canonical_root) {
        return Err(unavailable(FILE));
    }
    let mut reader = BufReader::new((&file).take(metadata.len()));
    let mut bytes = Vec::new();
    let mut first = true;
    loop {
        if Instant::now() >= deadline {
            return Err(unavailable(LIMIT));
        }
        bytes.clear();
        let n = (&mut reader)
            .take(MAX_RECORD_BYTES + 1)
            .read_until(b'\n', &mut bytes)
            .map_err(|_| unavailable(FILE))?;
        if n == 0 {
            let latest = file.metadata().map_err(|_| unavailable(FILE))?;
            return if latest.len() == metadata.len()
                && latest.modified().ok() == metadata.modified().ok()
            {
                Ok(())
            } else {
                Err(unavailable(CHANGED))
            };
        }
        if n as u64 > MAX_RECORD_BYTES {
            return Err(unavailable(LIMIT));
        }
        if !bytes.ends_with(b"\n") {
            return Err(unavailable(RECORD));
        }
        let relevant = first || contains(&bytes, needle) || contains(&bytes, ESCAPE_PREFIX);
        first = false;
        if !relevant {
            continue;
        }
        visit(serde_json::from_slice(&bytes).map_err(|_| unavailable(RECORD))?)?;
    }
}

/// Byte substring search without a new dependency. Short-circuits on the
/// first byte like the scan it replaces; the 36-byte UUID needles make the
/// rare full compare cheap.
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    needle.is_empty()
        || haystack.len() >= needle.len()
            && haystack
                .windows(needle.len())
                .any(|window| window == needle)
}

//! Shared daemon primitives. Wall-clock timestamps are not deadline clocks.

use eliot_core::{Error, ErrorCode, parse_elapsed_duration};
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) const PAGE_MAX: usize = 1_000;
pub(crate) const MANAGED_LAUNCH_DEFAULT_GOAL: &str =
    "Complete the assigned project work and satisfy the Goal check.";

pub(crate) async fn read_snapshot<T: Send + 'static>(
    readers: &std::sync::Arc<eliot_store::ProjectionReaders>,
    read: impl FnOnce(&eliot_store::Store) -> eliot_core::Result<T> + Send + 'static,
) -> eliot_core::Result<T> {
    let readers = std::sync::Arc::clone(readers);
    tokio::task::spawn_blocking(move || readers.read(read))
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Store snapshot reader failed"))?
}

/// Map any JSON codec failure to one daemon error. The codec error itself
/// carries no safe detail, so call sites name the value that failed.
/// Only free-standing blocks convert: nested and one-line sites already
/// fit, so they keep the direct form.
pub(crate) trait OrJsonError<T> {
    fn or_json_error(self, code: ErrorCode, message: &str) -> Result<T, Error>;
}

impl<T, E> OrJsonError<T> for Result<T, E> {
    fn or_json_error(self, code: ErrorCode, message: &str) -> Result<T, Error> {
        self.map_err(|_| Error::new(code, message))
    }
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

/// Parses a positive elapsed interval, retaining only exact millisecond
/// periods representable by the persisted signed epoch-millisecond schema.
pub(crate) fn parse_positive_duration_ms(value: &str) -> Result<i64, Error> {
    let invalid = |message| Error::new(ErrorCode::Invalid, message);
    let duration = parse_elapsed_duration(value)
        .ok_or_else(|| invalid("duration must be a positive duration"))?;
    let nanos = duration.as_nanos();
    const NANOS_PER_MILLI: u128 = 1_000_000;
    if nanos == 0 || nanos % NANOS_PER_MILLI != 0 {
        return Err(invalid(
            "duration must be a positive whole number of milliseconds",
        ));
    }
    i64::try_from(nanos / NANOS_PER_MILLI)
        .map_err(|_| invalid("duration is outside signed epoch-millisecond range"))
}

pub(crate) fn secure_eq(left: &str, right: &str) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.bytes()
        .zip(right.bytes())
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

/// The Stop hook secret of one Task Runtime: HMAC-SHA256 keyed by the Owner
/// token over the Runtime's start scope, as lowercase hex. Only the native
/// Stop hook receives it; the daemon re-derives it to authenticate a Stop
/// callback, so nothing is stored and a daemon restart keeps it valid.
pub(crate) fn task_stop_secret(
    owner_token: &str,
    runtime: &eliot_core::CommandScope,
) -> eliot_core::Result<String> {
    // Edits change the authorized revision, not the running process.
    let scope = serde_json::to_vec(&(runtime.execution_scope(), &runtime.op_id)).or_json_error(
        ErrorCode::Internal,
        "Task Runtime scope could not be encoded",
    )?;
    Ok(scoped_mac(
        owner_token,
        b"eliot.task-stop-hook.v1\n",
        &scope,
    ))
}

pub(crate) fn scoped_mac(owner_token: &str, domain: &[u8], scope: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    let mut key = [0_u8; 64];
    if owner_token.len() > key.len() {
        key[..32].copy_from_slice(&Sha256::digest(owner_token.as_bytes()));
    } else {
        key[..owner_token.len()].copy_from_slice(owner_token.as_bytes());
    }
    let mut inner = Sha256::new();
    inner.update(key.map(|byte| byte ^ 0x36));
    inner.update(domain);
    inner.update(scope);
    let mut outer = Sha256::new();
    outer.update(key.map(|byte| byte ^ 0x5c));
    outer.update(inner.finalize());
    let mut secret = String::with_capacity(64);
    for byte in outer.finalize() {
        let _ = write!(secret, "{byte:02x}");
    }
    secret
}

/// Syntax only: trimming, bounds, reserved names and platform key policy belong
/// to callers.
pub(crate) fn valid_environment_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some('_' | 'A'..='Z' | 'a'..='z'))
        && chars.all(|character| character == '_' || character.is_ascii_alphanumeric())
}

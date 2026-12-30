//! Validation of provider scopes and retained Hold keys.

use crate::{Error, ErrorCode, Result};

const MAX_NAME_BYTES: usize = 128;

pub(super) fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_NAME_BYTES
        && value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
}

pub(super) fn invalid_provider_scope() -> Error {
    Error::new(ErrorCode::Invalid, "frozen provider scope is invalid")
}

/// An existing Hold key is opaque for Owner readback and correction.
pub(crate) fn validate_retained_provider_scope(scope: &str) -> Result<()> {
    if scope.is_empty()
        || scope.len() > 256
        || scope
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(invalid_provider_scope());
    }
    Ok(())
}

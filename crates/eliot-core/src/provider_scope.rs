//! Validation of provider scopes and retained Hold keys.

use crate::{Error, ErrorCode, Result};

pub(crate) fn validate_provider_scope(
    scope: &str,
    is_supported_harness: fn(&str) -> bool,
) -> Result<()> {
    if let Some(route) = scope.strip_prefix("route:") {
        return crate::is_lowercase_hex(route, 64)
            .then_some(())
            .ok_or_else(invalid_provider_scope);
    }
    if let Some(account) = scope.strip_prefix("account-id:") {
        return valid_name(account)
            .then_some(())
            .ok_or_else(invalid_provider_scope);
    }
    if let Some(profile) = scope.strip_prefix("model:") {
        return if valid_name(profile) {
            Ok(())
        } else {
            Err(invalid_provider_scope())
        };
    }
    if let Some(account) = scope.strip_prefix("account:")
        && let Some((name, harness)) = account.split_once('.')
    {
        // Profile/account names cannot contain '.', so this delimiter keeps
        // the harness-qualified key disjoint from legacy `account:<name>` keys.
        return if valid_name(name) && is_supported_harness(harness) {
            Ok(())
        } else {
            Err(invalid_provider_scope())
        };
    }

    match scope.split_once(':') {
        Some(("profile" | "account" | "proxy", name)) if valid_name(name) => Ok(()),
        _ => Err(invalid_provider_scope()),
    }
}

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

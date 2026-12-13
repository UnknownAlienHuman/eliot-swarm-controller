//! Canonical identifiers shared by request validators. Event filters retain
//! their separate nonempty-string grammar and do not use this parser.

use crate::{Error, ErrorCode, Result};
use ulid::Ulid;

/// Decoding alone accepts lowercase and truncates overflow.
fn canonical_ulid(id: &str) -> Option<Ulid> {
    Ulid::from_string(id)
        .ok()
        .filter(|value| value.array_to_str(&mut [0; ulid::ULID_LEN]) == id)
}

pub(crate) fn is_canonical_ulid(id: &str) -> bool {
    canonical_ulid(id).is_some()
}

pub(crate) fn validate_ulid(id: &str) -> Result<()> {
    if !is_canonical_ulid(id) {
        return Err(Error::new(ErrorCode::Invalid, "id must be a ULID"));
    }
    Ok(())
}

pub(crate) fn validate_mutation_id(id: &str) -> Result<()> {
    parse_mutation_id(id).map(|_| ())
}

/// Validate a mutation ID and retain its decoded value for Store admission.
pub fn parse_mutation_id(id: &str) -> Result<Ulid> {
    canonical_ulid(id).ok_or_else(Error::invalid_mutation_id)
}

/// Parse the exact `a<positive i64>` representation without normalization.
pub fn parse_agent_id(id: &str) -> Result<i64> {
    let digits = id.strip_prefix('a').ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Agent id must use the a<positive integer> form",
        )
    })?;
    let number = digits.parse::<i64>().map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "Agent id is not a signed 64-bit integer",
        )
    })?;
    if number <= 0 || format!("a{number}") != id {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Agent id must be canonical and positive",
        ));
    }
    Ok(number)
}

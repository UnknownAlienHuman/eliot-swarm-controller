//! Shared hashing primitives and digest formatting.

use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

pub(super) fn empty_object() -> Value {
    Value::Object(serde_json::Map::new())
}

/// Stable, non-cryptographic FNV-1a over UTF-8 bytes, used in persisted scopes.
pub fn fnv1a64(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Lowercase hexadecimal encoding of an already computed digest.
pub fn hex_digest(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Lowercase hexadecimal SHA-256, shared by every digest boundary.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex_digest(&Sha256::digest(bytes))
}

/// Whether the value is lowercase ASCII hex of exactly the requested length.
pub fn is_lowercase_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// SHA-256 of compact serde_json output after recursively sorting object keys.
/// Arrays and scalar representations are unchanged. This is not RFC 8785.
pub fn canonical_json_sha256(value: &Value) -> Result<[u8; 32], serde_json::Error> {
    let bytes = serde_json::to_vec(&canonicalize(value))?;
    Ok(Sha256::digest(bytes).into())
}

fn canonicalize(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = serde_json::Map::new();
            for key in keys {
                if let Some(inner) = map.get(key) {
                    out.insert(key.clone(), canonicalize(inner));
                }
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize).collect()),
        _ => value.clone(),
    }
}

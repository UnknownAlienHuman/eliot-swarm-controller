//! Shared daemon primitives. Wall-clock timestamps are not deadline clocks.

use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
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

/// Syntax only: trimming, bounds, reserved names and platform key policy belong
/// to callers.
pub(crate) fn valid_environment_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some('_' | 'A'..='Z' | 'a'..='z'))
        && chars.all(|character| character == '_' || character.is_ascii_alphanumeric())
}

pub(crate) fn random_256_bit_token() -> String {
    let mut bytes = [0_u8; 32];
    for chunk in bytes.chunks_mut(10) {
        // Ulid::generate uses rand's thread CSPRNG; its low 80 bits are random, independent
        // of the timestamp field. Four fields provide 320 random bits; retain exactly 256.
        let random = ulid::Ulid::generate().random().to_be_bytes();
        let random_bytes = &random[6..];
        let take = chunk.len();
        chunk.copy_from_slice(&random_bytes[..take]);
    }
    lower_hex(&bytes)
}

fn lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

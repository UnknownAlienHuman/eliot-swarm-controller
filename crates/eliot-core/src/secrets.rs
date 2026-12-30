//! Shared complete-text redaction and streaming literal-secret protection.

mod credentials;

use serde_json::Value;
use std::borrow::Cow;

const MARKER: &[u8] = b"[REDACTED]";

#[derive(Clone, Default)]
pub struct SecretPolicy {
    values: Vec<String>,
}

impl SecretPolicy {
    pub fn new<I, S>(values: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut values: Vec<_> = values
            .into_iter()
            .map(|value| value.as_ref().to_owned())
            .filter(|value| !value.is_empty())
            .collect();
        values.sort_by(|left, right| right.len().cmp(&left.len()).then_with(|| left.cmp(right)));
        values.dedup();
        Self { values }
    }

    /// Raw literal detection, including literals inside marker-looking input.
    pub fn contains_text(&self, text: &str) -> bool {
        self.values.iter().any(|secret| text.contains(secret))
    }

    /// Redact recognizable shapes and the scoped set of exact secrets.
    /// Call on complete text before truncation, hashing or persistence.
    pub fn redact_text(&self, text: &str) -> String {
        self.redact_field_text(text, None).into_owned()
    }

    fn redact_field_text<'a>(&self, text: &'a str, field: Option<&str>) -> Cow<'a, str> {
        let shaped = credentials::redact_field(text, field);
        if self.contains_text(&shaped) {
            let (safe, _) = self.redact_prefix(shaped.as_bytes(), true);
            Cow::Owned(String::from_utf8_lossy(&safe).into_owned())
        } else {
            shaped
        }
    }

    /// Redact complete text, then bound it to `max_bytes` at a character
    /// boundary (a progress fact's label, never the whole native payload).
    pub fn redact_bounded(&self, text: &str, max_bytes: usize) -> String {
        let mut safe = self.redact_text(text);
        safe.truncate(safe.floor_char_boundary(max_bytes));
        safe
    }

    /// The string case of contains_payload_secret, including native turn input.
    pub fn contains_native_secret(&self, text: &str) -> bool {
        self.contains_text(text) || credentials::contains_payload_provider(text)
    }

    /// Older records and optional excerpts may predate the current secret set.
    /// Withhold a sensitive field before clipping; never rewrite ordinary input.
    pub fn payload_text<'a>(&self, text: &'a str) -> &'a str {
        if self.contains_native_secret(text) {
            crate::api::REDACTION_MARKER
        } else {
            text
        }
    }

    /// Redact string values with context from explicit secret fields.
    /// Object keys remain intact for the caller's metadata validation.
    pub fn redact_values(&self, value: &mut Value) -> bool {
        self.redact_field(value, None)
    }

    fn redact_field(&self, value: &mut Value, field: Option<&str>) -> bool {
        match value {
            Value::String(text) => {
                let Cow::Owned(safe) = self.redact_field_text(text, field) else {
                    return false;
                };
                if *text == safe {
                    return false;
                }
                *text = safe;
                true
            }
            Value::Array(values) => {
                let mut changed = false;
                for value in values {
                    changed |= self.redact_field(value, field);
                }
                changed
            }
            Value::Object(values) => {
                let mut changed = false;
                for (key, value) in values {
                    changed |= self.redact_field(value, Some(key));
                }
                changed
            }
            _ => false,
        }
    }

    /// Inspect both string keys and string values; other JSON scalars stay typed.
    pub fn contains_value(&self, value: &Value) -> bool {
        match value {
            Value::String(text) => self.contains_text(text),
            Value::Array(values) => values.iter().any(|value| self.contains_value(value)),
            Value::Object(values) => values
                .iter()
                .any(|(key, value)| self.contains_text(key) || self.contains_value(value)),
            _ => false,
        }
    }

    /// Check every string key and value for literal secrets and provider keys.
    pub fn contains_payload_secret(&self, value: &Value) -> bool {
        match value {
            Value::String(text) => self.contains_native_secret(text),
            Value::Array(values) => values
                .iter()
                .any(|value| self.contains_payload_secret(value)),
            Value::Object(values) => values.iter().any(|(key, value)| {
                self.contains_native_secret(key) || self.contains_payload_secret(value)
            }),
            _ => false,
        }
    }

    /// Log identities and public output cannot safely be rewritten in place.
    pub fn contains_sensitive_output(&self, text: &str) -> bool {
        self.contains_text(text) || credentials::contains(text)
    }

    /// Publishing keys is safe only if they are credential-free. Keys carry
    /// schema and must never be silently replaced with another key.
    pub fn contains_native_key(&self, value: &Value) -> bool {
        match value {
            Value::Object(values) => values.iter().any(|(key, value)| {
                self.contains_sensitive_output(key) || self.contains_native_key(value)
            }),
            Value::Array(values) => values.iter().any(|value| self.contains_native_key(value)),
            _ => false,
        }
    }

    /// Prepare an owned display value before applying a caller's size bound.
    pub fn redacted_values(&self, mut value: Value) -> Value {
        self.redact_values(&mut value);
        value
    }

    /// Return safe output and the number of ORIGINAL bytes consumed. The caller
    /// must retain bytes[consumed..] for the next chunk and call with eof=true at
    /// finalization. A possible unfinished literal or marker stays pending;
    /// complete markers are preserved without scanning their contents. Retain/truncate only
    /// the returned safe bytes, never the pending original suffix. At end of
    /// input a trailing fragment that matches the start of a longer secret is
    /// redacted (see [`MIN_TRUNCATED_SECRET_PREFIX`]).
    pub fn redact_prefix(&self, bytes: &[u8], eof: bool) -> (Vec<u8>, usize) {
        let mut safe = Vec::with_capacity(bytes.len());
        let mut consumed = 0;
        while consumed < bytes.len() {
            let rest = &bytes[consumed..];
            if rest.starts_with(MARKER) {
                safe.extend_from_slice(MARKER);
                consumed += MARKER.len();
                continue;
            }
            if !eof && rest.len() < MARKER.len() && MARKER.starts_with(rest) {
                break;
            }
            if !eof
                && self
                    .values
                    .iter()
                    .any(|secret| secret.len() > rest.len() && secret.as_bytes().starts_with(rest))
            {
                break;
            }
            if let Some(secret) = self
                .values
                .iter()
                .find(|secret| rest.starts_with(secret.as_bytes()))
            {
                safe.extend_from_slice(MARKER);
                consumed += secret.len();
            } else {
                safe.push(bytes[consumed]);
                consumed += 1;
            }
        }
        (safe, consumed)
    }
}

const SECRET_MASK: &str = "***";
const SECRET_QUOTES: &[char] = &['"', '\'', '`'];
const SECRET_FLAG_WORDS: &[&str] = &[
    "password",
    "passwd",
    "token",
    "secret",
    "api-key",
    "api_key",
    "apikey",
    "private-key",
];
const SECRET_NAME_WORDS: &[&str] = &["TOKEN", "SECRET", "PASSWORD", "PASSWD", "API_KEY", "APIKEY"];

/// Mask common secret shapes in a command line or output tail: the value of a
/// `--password`, `--token`, `--secret` or `--api-key` style flag (`--flag v` or
/// `--flag=v`), an `Authorization:` header value, a `Bearer` credential, and
/// `NAME=value` where NAME contains TOKEN, SECRET, PASSWORD or API_KEY. This is
/// shape-based and best effort, for command lines and output tails.
pub fn redact_secret_shapes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    enum Next {
        Plain,
        Secret,
        Authorization,
    }
    let mut next = Next::Plain;
    let mut rest = text;
    while !rest.is_empty() {
        let space = rest.len() - rest.trim_start().len();
        out.push_str(&rest[..space]);
        rest = &rest[space..];
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        if end == 0 {
            break;
        }
        let field = rest;
        let token = &field[..end];
        rest = &field[end..];
        let wrapper = token.chars().next().filter(|ch| SECRET_QUOTES.contains(ch));
        let core = token.trim_matches(SECRET_QUOTES).to_ascii_lowercase();
        if !matches!(next, Next::Plain) {
            if (wrapper.is_none() || matches!(next, Next::Authorization)) && is_auth_scheme(token) {
                out.push_str(token);
                continue;
            }
            rest = mask_value(&mut out, field, 0);
            next = Next::Plain;
            continue;
        }
        let flag = core
            .strip_prefix('-')
            .map(|flag| flag.trim_start_matches('-'));
        if core == "bearer" || flag.is_some_and(is_secret_flag) && !core.contains('=') {
            if wrapper.is_some() {
                rest = mask_value(&mut out, field, end);
            } else {
                out.push_str(token);
            }
            if rest.len() == field.len() - end {
                next = Next::Secret;
            }
            continue;
        }
        if let Some(flag) = flag {
            if flag
                .split_once('=')
                .is_some_and(|(name, _)| is_secret_flag(name))
            {
                let at = token.find('=').map_or(token.len(), |index| index + 1);
                rest = mask_value(&mut out, field, at);
            } else {
                out.push_str(token);
            }
            continue;
        }
        if core.starts_with("authorization:") {
            let at = token.find(':').map_or(token.len(), |index| index + 1);
            let raw = &token[at..];
            let complete = match wrapper {
                Some(quote) => raw.strip_suffix(quote),
                None => Some(raw),
            };
            if complete.is_some_and(|value| value.is_empty() || is_auth_scheme(value)) {
                out.push_str(token);
                next = Next::Authorization;
            } else {
                rest = mask_value(&mut out, field, at);
            }
            continue;
        }
        let trimmed = token.trim_start_matches(SECRET_QUOTES);
        if let Some((name, _)) = trimmed.split_once('=')
            && !name.is_empty()
            && name
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
            && SECRET_NAME_WORDS
                .iter()
                .any(|word| name.to_ascii_uppercase().contains(word))
        {
            let at = token.find('=').map_or(token.len(), |index| index + 1);
            rest = mask_value(&mut out, field, at);
            continue;
        }
        out.push_str(token);
    }
    out
}

fn is_auth_scheme(token: &str) -> bool {
    let word = token
        .chars()
        .next()
        .filter(|ch| SECRET_QUOTES.contains(ch))
        .and_then(|quote| token[quote.len_utf8()..].strip_suffix(quote))
        .unwrap_or(token);
    ["bearer", "basic", "token", "digest"]
        .iter()
        .any(|scheme| word.eq_ignore_ascii_case(scheme))
}

fn is_secret_flag(name: &str) -> bool {
    SECRET_FLAG_WORDS.iter().any(|word| name.contains(word))
}

/// Mask one recognized value, keeping its separator and surrounding quotes.
fn mask_value<'a>(out: &mut String, field: &'a str, at: usize) -> &'a str {
    // Walk only this recognized field. Before `at`, detect a possible wrapper
    // around the name. After `at`, whitespace only separates outside quotes.
    let mut quote = None;
    let mut escaped = false;
    let mut value_end = field.len();
    for (index, ch) in field.char_indices() {
        if escaped {
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if let Some(open) = quote {
            if ch == open {
                quote = None;
            }
        } else if SECRET_QUOTES.contains(&ch) {
            quote = Some(ch);
        } else if index >= at && ch.is_whitespace() {
            value_end = index;
            break;
        }
    }
    let (body, tail) = field.split_at(value_end);
    let (prefix, value) = body.split_at(at);
    let bare_value = value.trim_start();
    out.push_str(prefix);
    out.push_str(&value[..value.len() - bare_value.len()]);
    let value = bare_value;
    let lead = value.len() - value.trim_start_matches(SECRET_QUOTES).len();
    let trail = value.len() - value.trim_end_matches(SECRET_QUOTES).len();
    if lead + trail >= value.len() {
        out.push_str(value);
    } else {
        out.push_str(&value[..lead]);
        out.push_str(SECRET_MASK);
        out.push_str(&value[value.len() - trail..]);
    }
    tail
}

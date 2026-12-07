//! Vendor data can grow without a Swarm upgrade. Ignore extra fields, map
//! new enum values to an explicit `Other`, and report those values and new
//! event kinds as unclassified native facts. Keep processing the stream.
//! An unclassified fact carries no lifecycle, authority or outcome evidence.
//! Preserve framing and exact binding checks at their owning boundaries.

pub use eliot_core::UNCLASSIFIED_NATIVE_EVENT;
use eliot_core::is_native_discriminator;
use serde_json::{Value, json};
use std::collections::HashSet;

const MAX_UNCLASSIFIED_KEYS: usize = 64;

/// Bounds repeated unclassified native event diagnostics per native thread.
///
/// Call [`should_emit`](Self::should_emit) before admission and
/// [`note_emitted`](Self::note_emitted) only after successful source acknowledgement. Invalid
/// discriminators are deliberately never deduplicated.
#[derive(Debug, Default)]
pub struct UnclassifiedDeduper {
    scope: Option<String>,
    emitted: HashSet<(String, String)>,
}

impl UnclassifiedDeduper {
    /// Returns false only when this valid discriminator was already emitted
    /// for the same site and current native thread scope.
    pub fn should_emit(&mut self, scope: &str, site: &str, native_tag: &str) -> bool {
        self.select_scope(scope);
        if !is_native_discriminator(native_tag) {
            return true;
        }
        !self
            .emitted
            .contains(&(site.to_owned(), native_tag.to_owned()))
    }

    /// Records an acknowledged occurrence after Store admission was attempted.
    pub fn note_emitted(&mut self, scope: &str, site: &str, native_tag: &str) {
        self.select_scope(scope);
        if is_native_discriminator(native_tag) && self.emitted.len() < MAX_UNCLASSIFIED_KEYS {
            self.emitted
                .insert((site.to_owned(), native_tag.to_owned()));
        }
    }

    fn select_scope(&mut self, scope: &str) {
        if self.scope.as_deref() != Some(scope) {
            self.scope = Some(scope.to_owned());
            self.emitted.clear();
        }
    }
}

/// Preserve a discriminator, never the vendor payload. Omit free-form text
/// and oversized tags. Known secrets are also filtered at daemon intake.
pub fn unclassified(site: &'static str, native_tag: &str) -> Value {
    let native_tag = is_native_discriminator(native_tag).then_some(native_tag);
    json!({ "site": site, "native_tag": native_tag })
}

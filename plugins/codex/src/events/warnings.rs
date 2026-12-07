use eliot_core::ErrorCode;
use eliot_core::{
    Error, MAX_NATIVE_WARNING_BYTES, NativeWarning, Result, SecretPolicy, is_native_discriminator,
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashSet;
use ulid::Ulid;

const MAX_WARNING_CODES: usize = 16;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Notification {
    thread_id: Option<String>,
    code: Option<String>,
    message: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartupStatus {
    thread_id: Option<String>,
    name: String,
    status: String,
    error: Option<String>,
    failure_reason: Option<String>,
}

/// One observed notice with its per-submission batch nonce. The nonce is
/// minted once per notice, so an exact resend carries the same batch identity
/// while a later notice never does.
pub(super) struct WarningBatch {
    pub(super) id: String,
    pub(super) data: Value,
    pub(super) nonce: String,
}

#[derive(Default)]
pub(super) struct Warnings {
    seen_codes: HashSet<String>,
    malformed_dropped: u64,
    unbound_dropped: u64,
}

impl Warnings {
    /// Preserve the presence of opaque experimental moderation metadata as
    /// one counted diagnostic per thread. Its payload has no versioned client
    /// action contract and may contain user content, so do not retain it.
    pub(super) fn observe_moderation_metadata(
        &mut self,
        bound_thread: Option<&str>,
        params: &Value,
        policy: &SecretPolicy,
    ) -> Result<Option<WarningBatch>> {
        // A response's metadata may arrive after its turn terminal. Count it
        // against the owned native thread without claiming a live turn.
        let thread = params.get("threadId").and_then(Value::as_str);
        let turn = params.get("turnId").and_then(Value::as_str);
        if turn.is_none_or(|turn| turn.trim().is_empty()) || params.get("metadata").is_none() {
            self.record_malformed_dropped();
            return Ok(None);
        }
        self.observe_fields(
            bound_thread,
            thread,
            "moderation_metadata_observed",
            "Codex supplied opaque turn moderation metadata; contents were not interpreted",
            policy,
        )
    }

    pub(super) fn observe(
        &mut self,
        bound_thread: Option<&str>,
        params: Value,
        policy: &SecretPolicy,
    ) -> Result<Option<WarningBatch>> {
        let Ok(notification) = serde_json::from_value::<Notification>(params) else {
            self.record_malformed_dropped();
            return Ok(None);
        };
        let code = notification
            .code
            .as_deref()
            .filter(|code| is_native_discriminator(code) && !policy.contains_text(code))
            .unwrap_or("warning");
        self.observe_fields(
            bound_thread,
            notification.thread_id.as_deref(),
            code,
            &notification.message,
            policy,
        )
    }

    pub(super) fn observe_startup_status(
        &mut self,
        bound_thread: Option<&str>,
        params: Value,
        policy: &SecretPolicy,
    ) -> Result<Option<WarningBatch>> {
        let Ok(notification) = serde_json::from_value::<StartupStatus>(params) else {
            self.record_malformed_dropped();
            return Ok(None);
        };
        if notification.status != "failed" {
            return Ok(None);
        }
        let code = if notification.failure_reason.as_deref() == Some("reauthenticationRequired") {
            "mcp_reauthentication_required"
        } else {
            "mcp_server_startup_failed"
        };
        let detail = notification
            .error
            .or(notification.failure_reason)
            .unwrap_or_else(|| "MCP server startup failed".to_owned());
        let message = format!("{}: {detail}", notification.name);
        self.observe_fields(
            bound_thread,
            notification.thread_id.as_deref(),
            code,
            &message,
            policy,
        )
    }

    pub(super) fn unbound_dropped(&self) -> u64 {
        self.unbound_dropped
    }

    pub(super) fn malformed_dropped(&self) -> u64 {
        self.malformed_dropped
    }

    pub(super) fn record_malformed_dropped(&mut self) {
        self.malformed_dropped = self.malformed_dropped.saturating_add(1);
    }

    pub(super) fn record_unbound_dropped(&mut self) {
        self.unbound_dropped = self.unbound_dropped.saturating_add(1);
    }

    fn observe_fields(
        &mut self,
        bound_thread: Option<&str>,
        notification_thread: Option<&str>,
        code: &str,
        source_message: &str,
        policy: &SecretPolicy,
    ) -> Result<Option<WarningBatch>> {
        let Some(thread) = bound_thread.filter(|thread| Some(*thread) == notification_thread)
        else {
            self.record_unbound_dropped();
            return Ok(None);
        };
        if source_message.is_empty() {
            return Ok(None);
        }
        let mut message = policy.redact_text(source_message);
        let truncated = message.len() > MAX_NATIVE_WARNING_BYTES;
        let id = NativeWarning::stable_id_for_fields(thread, code, &message, truncated)?;
        let published_code =
            if !self.seen_codes.contains(code) && self.seen_codes.len() >= MAX_WARNING_CODES - 1 {
                "other"
            } else {
                code
            };
        self.seen_codes.insert(published_code.to_owned());
        if truncated {
            message.truncate(message.floor_char_boundary(MAX_NATIVE_WARNING_BYTES));
        }
        // One notice is one occurrence. The Store counts repeats in the
        // retained row, so the total survives plugin restarts.
        let warning = NativeWarning {
            thread_id: thread.to_owned(),
            code: published_code.to_owned(),
            count: 1,
            message,
            truncated,
            last_batch_id: None,
        };
        let data = serde_json::to_value(warning)
            .map_err(|_| Error::new(ErrorCode::Internal, "Codex warning could not be encoded"))?;
        Ok(Some(WarningBatch {
            id,
            data,
            nonce: Ulid::generate().to_string(),
        }))
    }
}

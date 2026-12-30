use super::*;
use eliot_core::{MAX_NATIVE_WARNING_BYTES, NativeWarning, is_native_discriminator};

impl EventProcessor {
    pub(super) async fn warning(&mut self, method: &str, p: &Value) -> Result<()> {
        if method != "warning" && p["status"] != "failed" {
            return Ok(());
        }
        let Some(thread) = self
            .status
            .thread_id
            .as_deref()
            .filter(|id| p["threadId"] == *id)
        else {
            self.status.unbound_warnings_dropped += 1;
            return Ok(());
        };
        let policy = SecretPolicy::new(self.secrets.iter());
        let (code, mut message) = if method == "warning" {
            let Some(message) = p["message"].as_str() else {
                self.status.malformed_warnings_dropped += 1;
                return Ok(());
            };
            let code = p["code"]
                .as_str()
                .filter(|c| is_native_discriminator(c) && !policy.contains_text(c))
                .unwrap_or("warning");
            (code, policy.redact_text(message))
        } else {
            let code = if p["failureReason"]
                == crate::settings::load_or_defaults()
                    .errors
                    .reauthentication_reason
            {
                "mcp_reauthentication_required"
            } else {
                "mcp_server_startup_failed"
            };
            let reason = p["error"]
                .as_str()
                .or_else(|| p["failureReason"].as_str())
                .unwrap_or("MCP server startup failed");
            (
                code,
                policy.redact_text(&format!(
                    "{}: {reason}",
                    p["name"].as_str().unwrap_or("MCP")
                )),
            )
        };
        if message.is_empty() {
            return Ok(());
        }
        let truncated = message.len() > MAX_NATIVE_WARNING_BYTES;
        let id = NativeWarning::stable_id_for_fields(thread, code, &message, truncated)?;
        if truncated {
            message.truncate(message.floor_char_boundary(MAX_NATIVE_WARNING_BYTES));
        }
        let data = json!(NativeWarning {
            thread_id: thread.into(),
            code: code.into(),
            message,
            count: 1,
            truncated,
            last_batch_id: None
        });
        self.stream_source()
            .commit_singleton_batch(
                NATIVE_WARNING_EVENT,
                id,
                data,
                &ulid::Ulid::generate().to_string(),
            )
            .await
    }
}

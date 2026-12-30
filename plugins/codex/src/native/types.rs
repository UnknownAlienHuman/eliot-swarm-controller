use eliot_core::{
    CyberAccessProgram, ProviderRestriction, ProviderRestrictionKind,
    api::{ProviderResponseWithheldDetection, ProviderResponseWithheldFact},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeInitializeResponse {
    pub codex_home: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeReasoningEffortOption {
    pub reasoning_effort: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeModelAccessPrograms {
    pub cyber: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeModelEntry {
    pub id: String,
    pub display_name: String,
    pub is_default: bool,
    pub default_reasoning_effort: String,
    pub supported_reasoning_efforts: Vec<NativeReasoningEffortOption>,
    pub available_access_programs: Option<NativeModelAccessPrograms>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeModelListResponse {
    pub data: Vec<NativeModelEntry>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ThreadStartReadback {
    pub approval_policy: serde_json::Value,
    pub cwd: String,
    pub model: String,
    pub model_provider: String,
    pub reasoning_effort: Option<String>,
    pub sandbox: serde_json::Value,
    pub thread: ThreadIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadIdentity {
    pub id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NativeThreadListResponse {
    pub data: Vec<NativeDiscoveryThread>,
    pub next_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NativeDiscoveryThread {
    pub id: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub source: serde_json::Value,
    pub ephemeral: bool,
    pub status: NativeDiscoveryStatus,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum NativeDiscoveryStatus {
    NotLoaded,
    Idle,
    SystemError,
    Active {
        #[serde(rename = "activeFlags")]
        active_flags: Vec<String>,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NativeCollaborationSettings {
    pub model: String,
    #[serde(default)]
    pub reasoning_effort: Option<String>,

    #[serde(default)]
    pub developer_instructions: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NativeCollaborationMode {
    pub mode: eliot_core::api::native_profile::CollaborationMode,
    pub settings: NativeCollaborationSettings,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnStartParams {
    pub thread_id: String,
    pub input: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collaboration_mode: Option<NativeCollaborationMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_user_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cyber_access_program: Option<CyberAccessProgram>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NativeTurnStatus {
    Completed,
    Interrupted,
    Failed,
    InProgress,
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnError {
    pub message: String,
    pub codex_error_info: Option<serde_json::Value>,
}

const CYBER_POLICY_ERROR: &str = "cyberPolicy";

const PROVIDER_RESPONSE_WITHHELD_SUFFIX: &str = "re approved for Daybreak Blue, but this response cannot be shown as this session was not authenticated with one of your authorized hardware keys. Please re-authenticate with your hardware key and try your request again.";
pub(crate) const WITHHELD_LEGACY_EVIDENCE: &str = "text_fallback";

pub(crate) fn response_withheld_fact_from_message(
    message: &str,
) -> Option<ProviderResponseWithheldFact> {
    let suffix = message
        .trim()
        .strip_prefix("You")?
        .strip_prefix(['\'', '’'])?;
    (suffix == PROVIDER_RESPONSE_WITHHELD_SUFFIX).then(|| {
        ProviderResponseWithheldFact::new(
            ProviderResponseWithheldDetection::ExactNativeMessage,
            None,
        )
    })
}

pub(crate) fn attach_response_withheld_fact(
    data: &mut serde_json::Value,
    fact: &ProviderResponseWithheldFact,
) {
    data["provider_response_withheld"] = serde_json::Value::Bool(true);
    data["provider_response_withheld_evidence"] = serde_json::json!(WITHHELD_LEGACY_EVIDENCE);
    data["provider_response_withheld_fact"] = serde_json::json!(fact);
}

pub(crate) fn history_missing_tool_output(message: &str) -> bool {
    let Some(call) = message
        .trim()
        .strip_prefix("Custom tool call output is missing for call id ")
    else {
        return false;
    };
    let call = call.trim_end_matches('.');
    (1..=256).contains(&call.len())
        && call
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

impl NativeTurnError {
    pub(crate) fn is_cyber_policy_refusal(&self) -> bool {
        self.code() == Some(CYBER_POLICY_ERROR)
    }

    pub(crate) fn response_withheld_fact(&self) -> Option<ProviderResponseWithheldFact> {
        if self.is_cyber_policy_refusal() {
            return None;
        }
        response_withheld_fact_from_message(&self.message)
    }

    fn code(&self) -> Option<&str> {
        self.codex_error_info.as_ref()?.as_str()
    }

    pub(crate) fn http_failure(&self) -> Option<(&str, u16)> {
        let (kind, data) = self.codex_error_info.as_ref()?.as_object()?.iter().next()?;
        match kind.as_str() {
            "httpConnectionFailed"
            | "responseStreamConnectionFailed"
            | "responseStreamDisconnected"
            | "responseTooManyFailedAttempts" => {
                Some((kind, u16::try_from(data["httpStatusCode"].as_u64()?).ok()?))
            }
            _ => None,
        }
    }

    pub(crate) fn failure_origin(&self) -> eliot_core::FailureOrigin {
        use eliot_core::FailureOrigin::*;
        match self.code() {
            Some(CYBER_POLICY_ERROR) => ProviderPolicy,
            Some(
                "rateLimitExceeded"
                | "usageLimitExceeded"
                | "unauthorized"
                | "modelNotFound"
                | "serverOverloaded"
                | "internalServerError",
            ) => Provider,
            _ if matches!(self.http_failure(), Some((_, 400..600))) => Provider,
            _ => Harness,
        }
    }

    pub(crate) fn ambiguous_response_429(&self) -> bool {
        self.http_failure() == Some(("responseTooManyFailedAttempts", 429))
    }

    pub(crate) fn provider_restriction(&self) -> Option<ProviderRestriction> {
        if let Some((kind, status)) = self.http_failure() {
            if self.ambiguous_response_429() {
                return None;
            }
            return eliot_plugin::quota::confirmed_http_restriction(
                status,
                eliot_plugin::quota::HttpLimitKind::RateLimit,
                None,
                Some(kind.into()),
            );
        }
        let code = self.code()?;
        let kind = match code {
            "rateLimitExceeded" => ProviderRestrictionKind::RateLimit,
            "usageLimitExceeded" => ProviderRestrictionKind::Quota,
            "unauthorized" => ProviderRestrictionKind::Auth,
            _ => return None,
        };
        Some(ProviderRestriction {
            kind,
            retry_after: None,
            code: Some(code.into()),
            http_status: None,
        })
    }

    pub(crate) fn task_provider_restriction(&self) -> Option<ProviderRestriction> {
        if self.code() == Some("modelNotFound") {
            return Some(ProviderRestriction {
                kind: ProviderRestrictionKind::ModelRemoved,
                retry_after: None,
                code: Some("modelNotFound".into()),
                http_status: None,
            });
        }
        self.provider_restriction()
    }

    pub(crate) fn upstream_request_refused(&self) -> bool {
        !matches!(self.http_failure(), Some(("responseStreamDisconnected", _)))
            && self.provider_restriction().is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurn {
    pub id: String,
    pub items: Vec<serde_json::Value>,
    pub status: NativeTurnStatus,
    pub error: Option<NativeTurnError>,
    pub completed_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnCompletedNotification {
    pub thread_id: String,
    pub turn: NativeTurn,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeErrorNotification {
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub turn_id: Option<String>,
    #[serde(default)]
    pub error: Option<NativeTurnError>,
    #[serde(default)]
    pub will_retry: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTokenUsageDelta {
    pub input_tokens: Option<i64>,
    pub cached_input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub reasoning_output_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub cache_write_input_tokens: Option<i64>,
}

impl NativeTokenUsageDelta {
    pub(crate) fn has_response_counters(&self) -> bool {
        [self.input_tokens, self.output_tokens]
            .into_iter()
            .flatten()
            .any(|tokens| tokens > 0)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeThreadTokenUsageUpdatedNotification {
    pub thread_id: String,
    pub turn_id: String,
    pub token_usage: NativeThreadTokenUsage,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeThreadTokenUsage {
    pub last: NativeTokenUsageDelta,
    pub total: Option<NativeTokenUsageDelta>,
    pub model_context_window: Option<i64>,
}

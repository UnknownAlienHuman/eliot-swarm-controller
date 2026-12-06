//! Nonsecret transport provenance, supplied only by the authenticated HTTP bridge.
use crate::ErrorCode;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Public response to a remote authorization refusal. The daemon logs the cause.
pub fn remote_scope_refusal() -> Error {
    Error::new(ErrorCode::NotAllowed, "remote access is not allowed")
}

/// Owner-configured identity binding for a remote manager.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteManagerGrant {
    pub instance: String,
    pub project: String,
    pub audience: String,
    pub subject: String,
    pub revision: i64,
}

/// The owner's current Access Grant for one verified human identity.
#[derive(Clone, PartialEq, Eq)]
pub struct RemoteAccessGrant {
    pub issuer: String,
    pub subject: String,
    pub projects: Vec<String>,
    pub methods: Vec<String>,
    pub revision: u64,
    pub expires_utc_ms: i64,
}

impl RemoteAccessGrant {
    pub fn matches_identity(&self, identity: &RemoteIdentity) -> bool {
        self.issuer == identity.issuer && self.subject == identity.subject
    }

    pub fn allows(&self, method: &str, now_ms: i64) -> bool {
        self.expires_utc_ms > now_ms && self.methods.iter().any(|id| id == method)
    }

    pub fn allows_project(&self, project: &str) -> bool {
        self.projects.iter().any(|id| id == project)
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteIdentity {
    pub issuer: String,
    pub audience: String,
    pub subject: String,
}

impl RemoteIdentity {
    /// SHA-256 of the exact issuer and subject pair. Receipts and audit
    /// Events correlate one Access identity without retaining its values.
    pub fn digest(&self) -> String {
        let key = serde_json::to_string(&(&self.issuer, &self.subject)).unwrap_or_default();
        crate::api::inference::sha256_hex(key.as_bytes())
    }

    /// The principal recorded on this identity's mutation receipts.
    pub fn principal(&self) -> String {
        format!("{REMOTE_ACCESS_PRINCIPAL_PREFIX}{}", self.digest())
    }
}

/// Receipt principal prefix of an Access-authenticated remote manager.
pub const REMOTE_ACCESS_PRINCIPAL_PREFIX: &str = "remote_access:";

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteCallContext {
    pub identity: RemoteIdentity,
    /// Server-generated connection correlation; never a native Agent identity.
    pub connection_id: String,
    pub session_id: Option<String>,
    pub call_id: String,
    pub mcp_request_id: Option<Value>,
    pub expires_at: u64,
}

impl RemoteCallContext {
    pub fn validate(&self) -> Result<()> {
        let bounded =
            |s: &str, max| !s.is_empty() && s.len() <= max && !s.chars().any(char::is_control);
        if !bounded(&self.identity.issuer, 256)
            || !bounded(&self.identity.audience, 256)
            || !bounded(&self.identity.subject, 512)
            || !bounded(&self.connection_id, 128)
            || !bounded(&self.call_id, 128)
            || self.session_id.as_ref().is_some_and(|s| !bounded(s, 256))
            || self.expires_at > i64::MAX as u64 / 1_000
            || self.mcp_request_id.as_ref().is_some_and(|id| match id {
                Value::String(s) => !bounded(s, 256),
                Value::Number(n) => !n.is_i64() && !n.is_u64(),
                _ => true,
            })
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "invalid remote call context",
            ));
        }
        Ok(())
    }
}

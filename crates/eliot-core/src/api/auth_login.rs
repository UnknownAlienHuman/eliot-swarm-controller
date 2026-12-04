//! Local Owner sign-in requests and interactive desktop readback.

use super::harness::NativeAuthState;
use crate::Error;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{ffi::OsString, path::PathBuf};

pub const NATIVE_AUTH_HELPER_PROTOCOL_VERSION: u32 = 2;
pub const MAX_NATIVE_AUTH_HELPER_FRAME_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NativeAuthHelperRequest {
    pub protocol_version: u32,
    pub harness: String,
    pub operation: NativeAuthOperation,
    pub data_dir: PathBuf,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum NativeAuthOperation {
    ResolveLogin,
    Probe,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum NativeAuthHelperReply {
    ResolveLogin {
        protocol_version: u32,
        invocation: Option<NativeAuthInvocationData>,
    },
    Probe {
        protocol_version: u32,
        state: NativeAuthState,
    },
    Error {
        error: Error,
    },
}

/// Serde's OsString encoding preserves Windows UTF-16 units and Unix bytes.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NativeAuthInvocationData {
    #[serde(with = "native_executable")]
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub environment: Vec<(OsString, OsString)>,
}

mod native_executable {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser};
    use std::{
        ffi::OsString,
        path::{Path, PathBuf},
    };

    pub(super) fn serialize<S: Serializer>(path: &Path, serializer: S) -> Result<S::Ok, S::Error> {
        if !path.is_absolute() {
            return Err(ser::Error::custom(
                "native executable path must be absolute",
            ));
        }
        path.as_os_str().serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<PathBuf, D::Error> {
        let path = PathBuf::from(OsString::deserialize(deserializer)?);
        if !path.is_absolute() {
            return Err(de::Error::custom("native executable path must be absolute"));
        }
        Ok(path)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AuthLoginRequest {
    pub harness: String,
    pub revision: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuthLoginStatus {
    Queued,
    Open,
    Cooldown,
    Unknown,
}

impl AuthLoginStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Open => "open",
            Self::Cooldown => "cooldown",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct AuthLoginResponse {
    pub status: AuthLoginStatus,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AuthDesktopPollRequest {}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct AuthDesktopPollResponse {
    pub pending: Vec<AuthDesktopWork>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct AuthDesktopWork {
    pub harness: String,
    pub revision: String,
    pub probe: bool,
    pub can_claim: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AuthDesktopClaimRequest {
    pub harness: String,
    pub revision: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
pub struct AuthDesktopClaimResponse {
    pub attempt: Option<String>,
    pub start_by_ms: Option<i64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AuthConsoleIdentity {
    pub pid: u32,
    pub start_time: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AuthDesktopReportRequest {
    pub harness: String,
    pub revision: String,
    pub attempt: Option<String>,
    pub state: AuthDesktopState,
    pub console: Option<AuthConsoleIdentity>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuthDesktopState {
    SignedIn,
    SignedOut,
    Prepared,
    Open,
    Closed,
    Failed,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
pub struct AuthDesktopReportResponse {
    pub accepted: bool,
}

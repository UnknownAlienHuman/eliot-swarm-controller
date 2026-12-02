//! Local Owner recovery operations for the sibling Swarm executable.

use super::{SettingsReadResponse, SettingsSaveRequest, SettingsSaveResponse};
use crate::Error;
use serde::{Deserialize, Serialize};
use std::ffi::OsString;

pub const DESKTOP_RECOVERY_HELPER_PROTOCOL_VERSION: u32 = 1;
pub const MAX_DESKTOP_RECOVERY_HELPER_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DesktopRecoveryHelperRequest {
    pub protocol_version: u32,
    pub data_dir: OsString,
    pub operation: DesktopRecoveryOperation,
}

#[derive(Debug, Deserialize, Serialize)]
pub enum DesktopRecoveryOperation {
    ReadSettings,
    SaveSettings(SettingsSaveRequest),
    CreatePrivateDataDirectory,
    PersistSelectedDataDirectory,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum DesktopRecoveryHelperReply {
    ReadSettings {
        protocol_version: u32,
        response: SettingsReadResponse,
    },
    SaveSettings {
        protocol_version: u32,
        response: SettingsSaveResponse,
    },
    CreatePrivateDataDirectory {
        protocol_version: u32,
        data_dir: OsString,
    },
    PersistSelectedDataDirectory {
        protocol_version: u32,
    },
    Error {
        error: Error,
    },
}

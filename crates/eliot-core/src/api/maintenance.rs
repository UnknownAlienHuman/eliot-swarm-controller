//! Owner-triggered retention maintenance pass values.
use crate::ErrorCode;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};

/// Empty params for `maintenance.run`: the daemon reloads its retained
/// retention windows and runs the same bounded epochs as the hourly tick.
#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceRunRequest {}

impl MaintenanceRunRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }

    pub fn validate_response(&self, response: &MaintenanceRunResponse) -> Result<()> {
        response.validate()
    }
}

/// Pruned counts for one on-demand maintenance pass. Field names match the
/// tick's `daemon.retention_pruned` log counts; `pruned_through` is the
/// retained-event watermark after the pass.
#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceRunResponse {
    pub events_deleted: i64,
    pub pruned_through: i64,
    pub commands_deleted: i64,
    pub writes_deleted: i64,
    pub mail_deleted: i64,
    pub digests_deleted: i64,
    pub processes_deleted: i64,
}

impl MaintenanceRunResponse {
    pub fn validate(&self) -> Result<()> {
        for (name, value) in [
            ("events_deleted", self.events_deleted),
            ("pruned_through", self.pruned_through),
            ("commands_deleted", self.commands_deleted),
            ("writes_deleted", self.writes_deleted),
            ("mail_deleted", self.mail_deleted),
            ("digests_deleted", self.digests_deleted),
            ("processes_deleted", self.processes_deleted),
        ] {
            if value < 0 {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!("maintenance.run response {name} is negative"),
                ));
            }
        }
        Ok(())
    }
}

/// Proposed windows for an offline SQLite retention preview.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionPreviewRequest {
    pub events_days: Option<i64>,
    pub events_seconds: Option<i64>,
    pub processes_seconds: Option<i64>,
    pub commands_days: Option<i64>,
    pub mail_days: Option<i64>,
}

impl RetentionPreviewRequest {
    pub fn validate(&self) -> Result<()> {
        if self.events_days.is_some() && self.events_seconds.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "set only one event retention window",
            ));
        }
        if [
            self.events_days,
            self.events_seconds,
            self.processes_seconds,
            self.commands_days,
            self.mail_days,
        ]
        .into_iter()
        .flatten()
        .any(|value| value <= 0)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "retention windows must be positive",
            ));
        }
        Ok(())
    }

    pub fn event_window_seconds(&self) -> Option<i64> {
        self.events_seconds
            .or_else(|| self.events_days.map(|days| days.saturating_mul(86_400)))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionPreviewRow {
    pub table: String,
    pub class: String,
    pub would_delete: i64,
    pub kept: i64,
    /// Mutually exclusive reasons for rows held inside the examined window.
    pub protected: std::collections::BTreeMap<String, i64>,
    pub oldest_kept_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionPreviewResponse {
    pub as_of_ms: i64,
    pub rows: Vec<RetentionPreviewRow>,
    pub current_pruned_through: i64,
    /// An explicit event cursor below this value would receive history_gap.
    pub projected_pruned_through: i64,
    pub first_kept_event_seq: Option<i64>,
    pub first_kept_event_ms: Option<i64>,
}

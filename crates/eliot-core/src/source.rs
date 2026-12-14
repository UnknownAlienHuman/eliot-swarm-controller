//! Native event batches, acknowledgements and gap reports.

use crate::{Error, ErrorCode, Result, canonical_json_sha256, parse_agent_id};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NativeEvent {
    pub kind: String,
    pub native_id: String,
    pub data: Value,
    /// Original native epoch milliseconds, when supplied by a verified producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<i64>,
}

impl NativeEvent {
    pub fn semantic_value(&self) -> Value {
        let mut value =
            serde_json::json!({"kind":self.kind,"native_id":self.native_id,"data":self.data});
        if let Some(ts) = self.ts {
            value["ts"] = serde_json::json!(ts);
        }
        value
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceHealthUpdate {
    pub agent_id: String,
    pub generation: i64,
    pub source: String,
    pub health: String,
}

impl SourceHealthUpdate {
    pub fn new(
        agent_id: impl Into<String>,
        generation: i64,
        source: impl Into<String>,
        health: impl Into<String>,
    ) -> Self {
        Self {
            agent_id: agent_id.into(),
            generation,
            source: source.into(),
            health: health.into(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        parse_agent_id(&self.agent_id)?;
        if self.generation < 0
            || self.source.trim().is_empty()
            || !matches!(self.health.as_str(), "ok" | "slow" | "stale" | "error")
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid source health update",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceBatch {
    pub batch_id: String,
    pub agent_id: String,
    pub generation: i64,
    pub source: String,
    pub events: Vec<NativeEvent>,
    pub cursor: Option<String>,
}

impl SourceBatch {
    /// Headers and cursor have their own binding checks; this is exactly the
    /// existing canonical event-array digest retained in source_state.
    pub fn semantic_digest(&self) -> std::result::Result<[u8; 32], serde_json::Error> {
        canonical_json_sha256(&Value::Array(
            self.events
                .iter()
                .map(NativeEvent::semantic_value)
                .collect(),
        ))
    }
}

/// Ephemeral request field carrying a native command to daemon-side guards.
pub const COMMAND_GUARD_CONTEXT_FIELD: &str = "command_guard";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BatchAck {
    pub first_seq: i64,
    pub last_seq: i64,
    pub cursor: Option<String>,
    #[serde(default)]
    pub dropped_unclassified: i64,
    /// Input positions whose native kind or ID could not be bound.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused_native_fields: Vec<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_refusal: Option<PermissionRefusal>,
    /// Stop the exact commandless wake before handling its output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_wake_cancel: Option<NativeWakeCancellation>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeWakeCancellation {
    pub turn_id: String,
    pub reason: String,
    pub message: String,
}

/// Daemon refusal returned with the durable acknowledgement for one exact
/// native permission request. The source batch binds the Agent generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionRefusal {
    pub agent_id: String,
    pub generation: i64,
    pub request_id: String,
    pub turn_id: String,
    pub message: String,
}

/// Stream-loss boundary reported by the Codex producer via `source.gap`.
/// Plain I/O-free data: Store/host writers own the transaction handler.
/// `from`/`to` use the API wire keys as named.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceGap {
    pub gap_id: String,
    pub agent_id: String,
    pub generation: i64,
    pub source: String,
    pub families: Vec<String>,
    pub reason: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

/// Stored stream-loss boundary acknowledgement.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceGapAck {
    pub gap_id: String,
    pub seq: i64,
}

/// Native observations for a reported cursor gap at a compaction terminal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionGapBoundary {
    pub native_ref: String,
    pub start_seq: Option<u64>,
    pub activity: Option<CompactionActivity>,
    pub usage: Option<CompactionUsageEcho>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CompactionActivity {
    Turn { turn_id: String },
    Command { command_id: String },
}

/// The provider figures echoed by the native terminal, without its summary.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionUsageEcho {
    pub cost: f64,
    pub input_tokens: f64,
    pub output_tokens: f64,
    pub reasoning_tokens: f64,
    pub cache_read_tokens: f64,
    pub cache_write_tokens: f64,
}

/// Bounded machine signal for Muse native view-health episodes. The Muse
/// plugin authors these exact reason strings and the readback marker; the
/// three outcomes are exactly countable from the journal (see the Muse
/// harness page). Prefixes (not full reasons) are matched
/// so cursor-bearing suffixes stay free to evolve without breaking the count.
/// Marker key the readback-recovery path attaches to an otherwise unchanged
/// `turn.completed`; its only legal value is [`VIEW_RECOVERY_READBACK`].
pub const VIEW_RECOVERY_MARKER_FIELD: &str = "view_recovery";
pub const VIEW_RECOVERY_READBACK: &str = "readback";

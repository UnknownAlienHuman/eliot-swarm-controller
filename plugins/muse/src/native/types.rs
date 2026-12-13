//! Minimal MSP wire DTOs for the launch/send/stop path (PR1), the resume
//! path (PR2) and the native-request path (A1: approve/deny/answer), derived
//! from the installed host's exported stable schema
//! (`muse schema generate-json-schema`, Muse Code 1.4.0-R4161.1, bundle
//! fingerprint `sha256:36466f63…0d3d7f`, re-verified for A1, for item
//! normalization and for the single bounded `item/readOutput` patch fetch;
//! schema-checked read-only against 1.4.20-R8619.1 on 2026-11-14: every
//! modelled shape is unchanged or additive-optional, and the 1.4.20 export
//! carries no bundle fingerprint field. Schema-only: a live 1.4.20 stdio
//! probe serves an empty `bundledCatalog`, so the exact-model lookup refuses
//! the launch (failed, never unknown) before any `session/start`; the DTO
//! still decodes both versions.
//! Only the session-start, session-resume, turn-start, view-event,
//! stop/close, request/decide/answer, readback, item tool-identity and
//! stored-patch-reference shapes this path uses are modelled. Unknown fields
//! are ignored: the schema rules additive-optional evolution, so a strict DTO
//! would reject valid host frames.
//!
//! No SDK code is copied here; these structs are written from the schema.

use eliot_core::{
    Error, ErrorCode, ProviderRestriction, ProviderRestrictionKind, Result, SessionCost,
    SessionTokenTotals, SessionUsage, TurnUsage,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

// ---------------------------------------------------------------------------
// JSON-RPC envelope
// ---------------------------------------------------------------------------

/// Whether a JSON-RPC request error code proves the command was not admitted:
/// the JSON-RPC pre-admission/validation failures (`-32700` parse, `-32600`
/// invalid request, `-32601` method not found, `-32602` invalid params), the
/// MSP admission-failure kind `-32030 commandRejected` (the SS3.6
/// admission-failure table), and the SS5 request-path validation failures the
/// installed schema defines as not admitted. A decision/answer refused with
/// one of these was never written, so the owner may reply again with
/// corrected values. Schema rows (stable `msp.schema.json`):
/// `ApprovalDecideParams.choiceId` ("One of the current `availableChoices`;
/// else -32052"), `ApprovalDecideParams.requirementId` ("a stale value is
/// -32053"), `UserInputAnswerParams` ("Answers that do not match the prompt
/// fail -32057"), `ErrorData.choiceId` ("Rejected server-minted choice on
/// `approvalChoiceInvalid`") and `ErrorData.currentRequirementId` ("Current
/// stage token on `approvalRequirementStale`" — the retry payload).
/// Everything else — including `-32603` internal, the lookup/state outcomes
/// `-32050`/`-32055` (target gone; the stream or turn end is authoritative),
/// `-32051`/`-32056` (already resolved/settled; the winning outcome travels
/// on the view stream) and `-32054` (reviewer unavailable; the write fate is
/// uncertain) — and unknown future kinds is unknown, never rejected.
pub fn is_not_admitted(code: i64) -> bool {
    matches!(
        code,
        -32700 | -32600 | -32601 | -32602 | -32030 | -32052 | -32053 | -32057
    )
}

// ---------------------------------------------------------------------------
// initialize (SS1.4.1)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeClientInfo {
    pub name: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeClientCapabilities {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_input_dialogs: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub experimental_api: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_capabilities: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeInitializeParams {
    pub client_info: NativeClientInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<NativeClientCapabilities>,
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSchemaInfo {
    /// A diagnostic identifier for the server schema. Fingerprints can differ
    /// across additive optional-field releases and never qualify an operation.
    #[serde(default)]
    pub fingerprint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeInitializeResult {
    #[serde(default)]
    pub granted_capabilities: Vec<String>,
    pub muse_home: String,
    #[serde(default)]
    pub schema: NativeSchemaInfo,
}

// ---------------------------------------------------------------------------
// Session lifecycle (SS2.5.1, SS2.5.5, SS3.8, SS3.10, SS3.21)
// ---------------------------------------------------------------------------

/// `session/start` params. `commandId` is the caller-minted SS2.5 idempotency
/// handle (UUIDv7); the server never mints one. `sessionId` is normally omitted
/// so the server mints the session identity, but a scoped Runtime may retain a
/// caller-minted session identity before dispatch to read back an uncertain
/// start. The adapter inherits the host's MCP configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionStartParams {
    pub command_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_root: Option<String>,
    /// Starting approval mode; the server default rules when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_mode: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionStartResult {
    pub session: NativeSession,
    pub view_cursor: String,
}

/// The session object every lifecycle method returns (SS2.4). Only the fields
/// this path reads back are modelled; the rest are ignored per additive-optional.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSession {
    pub session_id: String,
    pub status: String,
    pub active_turn_id: Option<String>,
    pub model_id: Option<String>,
    pub provider_id: Option<String>,
    pub workspace_root: Option<String>,
    /// The effective approval-mode projection; optional on the session
    /// object, always present on the `session/setApprovalMode` ack.
    #[serde(default)]
    pub approval_mode: Option<NativeEffectiveApprovalModeState>,
    /// Total turns ever started on the session. The resume preflight proves
    /// the retained no-turn case from this counter (`Some(0)`), since a
    /// bounded view scan cannot prove absence; a missing counter refuses that
    /// case rather than guessing.
    #[serde(default)]
    pub turn_count: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionSetReasoningEffortParams {
    pub command_id: String,
    pub reasoning_effort: String,
    pub session_id: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionSetReasoningEffortResult {
    pub command_id: String,
    pub status: String,
}

/// `session/setModel` params (SS3.8): the model-picker gesture. The
/// selection is a `ModelSelection` object: the profile carries no provider,
/// so only the catalog model id travels inside it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionSetModelParams {
    pub command_id: String,
    pub session_id: String,
    pub model: NativeModelSelection,
}

/// A model selection (SS3.8, `ModelSelection`): the exact requested ID
/// plus the provider route. The picker catalogue may hide a valid ID.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeModelSelection {
    pub model_id: String,
    pub provider_id: String,
    pub profile_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionSetModelResult {
    pub command_id: String,
    pub status: String,
}

/// `session/setApprovalMode` params (SS5.12): select a preconfigured approval
/// enforcement mode mid-session; select, never create.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionSetApprovalModeParams {
    pub command_id: String,
    pub session_id: String,
    pub mode: String,
}

/// The effective approval-mode projection (`EffectiveApprovalModeState`,
/// SS5.12): the same object `session/setApprovalMode` returns as
/// `effectiveMode` and the `Session` object carries as `approvalMode`. Only
/// the mode in effect is modelled; source and audit identity are ignored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeEffectiveApprovalModeState {
    pub mode: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionSetApprovalModeResult {
    pub command_id: String,
    pub status: String,
    pub effective_mode: NativeEffectiveApprovalModeState,
}

/// `model/list` params (SS3.10): a query, not a command — no `commandId`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeModelListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeModelListResult {
    #[serde(default)]
    pub models: Vec<NativeModelCatalogEntry>,
    pub provider_id: String,
    pub profile_id: Option<String>,
    /// Where the catalogue came from (`providerCatalog`, `bundledCatalog`,
    /// ...; open enum). Provider profile IDs stay on the native command plane.
    /// An empty `bundledCatalog` means the host has no visible rows in its
    /// snapshot. The exact-model check still applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

impl NativeModelListResult {
    /// Hidden IDs are absent from the picker. An explicit ID can still be
    /// routed through the provider and profile of this catalogue.
    pub fn selection(&self, model_id: &str) -> NativeModelSelection {
        let row = self.models.iter().find(|row| row.model_id == model_id);
        let provider_id = row.map_or(&self.provider_id, |row| &row.provider_id);
        let profile_id = row
            .and_then(|row| row.profile_id.as_ref())
            .or(self.profile_id.as_ref())
            .cloned()
            .or_else(|| {
                (provider_id == "meta" && is_contributor_model(model_id)).then(|| "tbh".to_owned())
            });
        NativeModelSelection {
            model_id: model_id.to_owned(),
            provider_id: provider_id.clone(),
            profile_id,
        }
    }
}

pub(crate) fn is_contributor_model(model: &str) -> bool {
    model.ends_with("-contributor")
}

#[derive(Deserialize)]
pub(crate) struct NativeSettingsReadResult {
    pub values: NativeHostSettings,
}

#[derive(Deserialize)]
pub(crate) struct NativeHostSettings {
    #[serde(default)]
    pub contributor_mode_enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeModelCatalogEntry {
    pub model_id: String,
    pub provider_id: String,
    pub profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_label: Option<String>,
    #[serde(default)]
    pub variants: Option<NativeModelEffortVariants>,
    /// Native default marker (`isDefault`); optional for older hosts.
    /// Absent stays unknown, never invented; the provider may legitimately
    /// return false for every row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_default: Option<bool>,
}

/// Complete ordered selectable efforts, or an explicit unknown capability.
/// The unknown shape is opaque to PR1: when efforts cannot be proven, only
/// the closed tier vocabulary gates the profile value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NativeModelEffortVariants {
    Known(Vec<String>),
    Unknown(serde_json::Value),
}

// ---------------------------------------------------------------------------
// Subscription usage (F15: native quota readback)
// ---------------------------------------------------------------------------

/// The current usage window (the provider's 5-hour-class block): verbatim
/// provider percentages with the reset stamp normalized to epoch
/// milliseconds. Observed live from `muse-bin-1.4.0-R4161.1` (spec 18742
/// US-FR-004, ADR 32563 D2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSubscriptionUsageWindow {
    pub used_percent: i64,
    pub window_duration_mins: i64,
    pub resets_at_ms: i64,
}

/// The rolling weekly block: same semantics as the window without a
/// duration (ADR 32563 D2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSubscriptionUsageWeekly {
    pub used_percent: i64,
    pub resets_at_ms: i64,
}

/// The one usage payload shape: the `usage/read` result's `usage` member
/// and the `usage/changed` params (ADR 32563 D2/D3). Point-in-time provider
/// percentages; `observedAtMs` is the host's arrival stamp, so a client
/// renders "as of", never live data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSubscriptionUsage {
    pub window: NativeSubscriptionUsageWindow,
    pub weekly: NativeSubscriptionUsageWeekly,
    pub tier: String,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionReadParams {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclude_items: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionReadResult {
    pub history: NativeSessionHistory,
    pub session: NativeSession,
    pub view_cursor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn: Option<NativeLastTurn>,
}

/// Terminal summary from the native session fold, even when a view page omits it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeLastTurn {
    pub turn_id: String,
    pub terminal: NativeTurnTerminal,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NativeSessionCompactParams<'a> {
    pub command_id: &'a str,
    pub session_id: &'a str,
    pub turn_id: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NativeSessionCompactResult {
    pub command_id: String,
    pub status: String,
}

/// `session/resume` params (SS2.5.2). `commandId` is the caller-minted SS2.5
/// idempotency handle (UUIDv7): a resume that loads a session writes a
/// durable `SessionResumed` record, so a lost reply is unknown and the write
/// is never repeated. `excludeItems` keeps the served history out of the
/// result; the new generation pages what it needs with `view/page` instead of
/// republishing retained history as new turns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionResumeParams {
    pub command_id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_roots: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclude_items: Option<bool>,
}

/// The served-history envelope shared by `session/resume`, `session/fork`
/// and `session/read` (SS2.5.2). Retain the served mode and its typed none
/// reason; this path never republishes retained items.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionHistory {
    pub mode: String,
    #[serde(default)]
    pub none_reason: Option<NativeHistoryNoneReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NativeHistoryNoneReason {
    Excluded,
    CursorSuffix,
    HistoryBudget,
    ProjectionUnavailable,
    ProjectionReadLimit,
    #[serde(other)]
    Other,
}

impl NativeHistoryNoneReason {
    pub fn label(self) -> &'static str {
        match self {
            Self::Excluded => "excluded",
            Self::CursorSuffix => "cursorSuffix",
            Self::HistoryBudget => "historyBudget",
            Self::ProjectionUnavailable => "projectionUnavailable",
            Self::ProjectionReadLimit => "projectionReadLimit",
            Self::Other => "other",
        }
    }
}

impl NativeSessionHistory {
    /// Explicit exclusions/coverage limits do not establish a broken live
    /// view. Missing or unknown noneReason cannot establish healthy readback.
    pub fn unavailable_reason(&self) -> Option<NativeHistoryNoneReason> {
        if self.mode != "none" {
            return None;
        }
        match self.none_reason {
            Some(
                NativeHistoryNoneReason::Excluded
                | NativeHistoryNoneReason::CursorSuffix
                | NativeHistoryNoneReason::HistoryBudget,
            ) => None,
            reason => Some(reason.unwrap_or(NativeHistoryNoneReason::Other)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionViewHealthChangedNotification {
    pub session_id: String,
    pub health: NativeViewHealth,
    #[serde(default)]
    pub none_reason: Option<NativeHistoryNoneReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NativeViewHealth {
    Unavailable,
    #[serde(other)]
    Other,
}

/// `session/resume` result (SS2.5.2). `pendingRequests` is the late-joiner
/// pointer set: the full payloads arrive as re-issued server-to-client
/// requests right after the resume response, and the event path adopts only
/// ids that still bind to the live turn (guarded by its local observation
/// counter). Entries that belong to the dead generation's turn are
/// receipted-and-dropped orphans, never answered.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionResumeResult {
    pub history: NativeSessionHistory,
    pub pending_requests: Vec<NativePendingRequestPointer>,
    pub session: NativeSession,
    pub view_cursor: String,
}

// ---------------------------------------------------------------------------
// Turns (SS3.2)
// ---------------------------------------------------------------------------

/// One ordered text content part of a turn submission. File mentions stay
/// text (`@relative/path`); no other part type is used in PR1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnInputPart {
    #[serde(rename = "type")]
    pub part_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// `turn/start` params. `commandId` is the caller-minted SS3.1.1 idempotency
/// handle (UUIDv7) and the fresh turn's `turnId` derives from it — this is
/// the exact native turn/command id obtained before the write.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnStartParams {
    pub command_id: String,
    pub session_id: String,
    pub input: Vec<NativeTurnInputPart>,
    pub if_busy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnStartResult {
    pub command_id: String,
    pub disposition: String,
    pub started_new_turn: bool,
    pub status: String,
    pub turn_id: String,
}

/// `turn/cancel` params (SS3.5): plain cancellation of the exact active turn
/// on the normal command lane — halt running, keep queue. `turnId` is
/// schema-optional (omit to target the foreground turn), but this path
/// always names the exact active turn; the foreground fallback is never
/// used. Queued submits are a different object (`turn/unqueue`) and are
/// never touched here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnCancelParams {
    pub command_id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

/// `turn/cancel` result: admission only — the turn is over when its
/// `turn/completed` with terminal `cancelled` folds on the view stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnCancelResult {
    pub command_id: String,
    pub status: String,
    pub turn_id: String,
}

/// `turn/steer` params (SS3.3): inject input into the turn the caller names,
/// failing if that turn is no longer active. `expectedTurnId` is the race
/// guard — input meant for turn A can never leak into turn B — so it always
/// carries the exact active turn. No per-steer tier travels; the session
/// standing default applies.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnSteerParams {
    pub command_id: String,
    pub expected_turn_id: String,
    pub input: Vec<NativeTurnInputPart>,
    pub session_id: String,
}

/// `turn/steer` result: `turnId` names the absorbing turn and must equal the
/// expected one, else the input landed somewhere unexpected.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnSteerResult {
    pub command_id: String,
    pub status: String,
    pub turn_id: String,
}

// ---------------------------------------------------------------------------
// View events (SS4.x)
// ---------------------------------------------------------------------------

/// `turn/started` params. `turnId == commandId` for fresh turns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnStartedNotification {
    pub command_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub view_cursor: String,
}

/// `turn/unqueued` params (SS3.6, SS4.5.1): a queued submit's reclaim
/// durably won; its pre-minted turn never runs. Carries the reclaimed
/// `turnId` and the `commandId` of the `turn/start` that queued it, so the
/// parked send unblocks instead of stranding dispatched forever.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnUnqueuedNotification {
    pub command_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub view_cursor: String,
}

/// Durable MSP model task opening for an exact running turn.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnModelAttemptStartedNotification {
    pub session_id: String,
    pub turn_id: String,
}

/// Durable, nonterminal model retry fact from Muse 1.4.25's session view.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnModelRetryScheduledNotification {
    pub session_id: String,
    pub turn_id: String,
    pub view_cursor: String,
    pub source_range: Value,
    pub attempt: u64,
    pub next_attempt: u64,
    pub max_attempts: u64,
    pub retry_delay_ms: u64,
}

/// Turn terminal vocabulary (SS4.5.1): completed | failed | cancelled.
/// Wire-open: an exact terminal frame can end the turn without proving its outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NativeTurnTerminal {
    Completed,
    Failed,
    Cancelled,
    #[serde(other)]
    Other,
}

impl NativeTurnTerminal {
    /// Swarm status, outcome and safe native tag. Unknown vendor tags are
    /// diagnostic only and never map to success or confirmed cancellation.
    pub fn projection(&self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Completed => ("completed", "success", "completed"),
            Self::Failed => ("failed", "failure", "failed"),
            Self::Cancelled => ("interrupted", "interrupted", "cancelled"),
            Self::Other => ("other", "unknown", "other"),
        }
    }
}

/// The settled turn-failure object, with optional typed quota detail in MSP 1.4.25.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnError {
    pub kind: String,
    pub message: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<NativeQuotaDetail>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeQuotaDetail {
    limit_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resets_at_ms: Option<Value>,
}

impl NativeTurnError {
    /// Project structured auth/quota or Muse's exact provider HTTP error
    /// envelope. Generic text and the retryable hint stay inert.
    pub fn provider_restriction(&self) -> Option<ProviderRestriction> {
        if self.kind == "authRequired" {
            return Some(ProviderRestriction {
                kind: ProviderRestrictionKind::Auth,
                retry_after: None,
                code: None,
                http_status: None,
            });
        }

        let http_quota = muse_api_quota_restriction(&self.message);
        if let Some(quota) = &self.quota {
            let retry_after = quota
                .resets_at_ms
                .as_ref()
                .and_then(|at| {
                    at.as_i64()
                        .filter(|at| *at >= 0)
                        .or_else(|| at.as_u64().map(|_| i64::MAX))
                })
                .or_else(|| http_quota.as_ref()?.retry_after);
            let code = (quota.limit_kind == "tierLimit")
                .then(|| "tierLimit".to_owned())
                .or_else(|| http_quota.as_ref()?.code.clone());
            return Some(ProviderRestriction {
                kind: ProviderRestrictionKind::Quota,
                retry_after,
                code,
                http_status: http_quota.and_then(|restriction| restriction.http_status),
            });
        }

        http_quota
    }
}

fn muse_api_quota_restriction(message: &str) -> Option<ProviderRestriction> {
    let after_status = message.strip_prefix("API error ")?.strip_prefix("429")?;
    let vendor_message = if let Some(after_request_id) = after_status.strip_prefix(" [request_id=")
    {
        let (request_id, vendor_message) = after_request_id.split_once("]: ")?;
        if request_id.is_empty()
            || request_id.len() > 256
            || request_id
                .bytes()
                .any(|byte| byte.is_ascii_control() || byte == b']')
        {
            return None;
        }
        vendor_message
    } else {
        after_status.strip_prefix(": ")?
    };
    let (details, code) = vendor_message
        .rsplit_once(" (")
        .and_then(|(details, code)| {
            let code = code.strip_suffix(')')?;
            (code == "rate_limit_error").then_some((details, Some(code.to_owned())))
        })
        .unwrap_or((vendor_message, None));

    let retry_after = details
        .split_once("Your usage window resets at ")
        .and_then(|(_, reset)| reset.strip_suffix('.'))
        .and_then(|reset| eliot_plugin::quota::reset(Some(&Value::String(reset.to_owned()))));
    eliot_plugin::quota::confirmed_http_restriction(
        429,
        eliot_plugin::quota::HttpLimitKind::Quota,
        retry_after,
        code,
    )
}

/// `turn/completed` params: the run's durable terminal record landed.
/// `usage`, when present, is the installed schema's turn aggregate: the
/// turn's aggregate token usage, summed across the turn's model completions
/// (same shape as `session/tokenUsage.usage`). The per-completion
/// `session/tokenUsage` events (raw counters plus the server-derived
/// counted-once `promptTokens`/`totalTokens` and the session `cumulative`
/// block) and the `session/contextUsage` occupancy triple are session-scoped
/// facts, not turn expenditure, and stay unmapped here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnCompletedNotification {
    pub session_id: String,
    pub terminal: NativeTurnTerminal,
    pub turn_id: String,
    pub view_cursor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<NativeTurnError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<NativeTurnUsage>,
}

impl NativeTurnCompletedNotification {
    pub fn decode(params: &Value, code: ErrorCode) -> Result<Self> {
        let malformed = || {
            Error::new(
                code.clone(),
                "Muse turn/completed did not match the 1.4 schema",
            )
        };
        let completed = Self::deserialize(params).map_err(|_| malformed())?;
        if completed.session_id.trim().is_empty()
            || completed.turn_id.trim().is_empty()
            || completed.view_cursor.trim().is_empty()
            || params["terminal"]
                .as_str()
                .is_none_or(|tag| tag.trim().is_empty())
        {
            return Err(malformed());
        }
        Ok(completed)
    }

    /// A failure without its structured error can be a synthesized view
    /// gap, not an exact terminal receipt.
    pub fn has_terminal_proof(&self) -> bool {
        self.terminal != NativeTurnTerminal::Failed || self.error.is_some()
    }

    /// Project only a failed terminal's structured runtime error. The
    /// free-text reason may echo model output and is display-only.
    pub fn provider_restriction(&self) -> Option<ProviderRestriction> {
        if self.terminal != NativeTurnTerminal::Failed {
            return None;
        }
        self.error.as_ref()?.provider_restriction()
    }
}

/// Installed `TokenUsage` (the runtime's `Usage`, camelCased): raw token
/// counters verbatim from the durable record. `cachedTokens` is
/// provider-convention-dependent (inside or beside `inputTokens`), so it is
/// parsed but never mapped to a cache split; only the explicit
/// `cacheReadTokens`/`cacheWriteTokens` splits project. Unknown fields are
/// ignored per additive-optional evolution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeTurnUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<i64>,
}

/// `session/tokenUsage` params (installed stable schema subset): one event
/// per model completion that reports usage, carrying the raw counters
/// verbatim plus the server-derived counted-once `promptTokens`/`totalTokens`
/// and the session `cumulative` block (running counted-once session totals
/// with the server-computed estimated `cost`). Subagent/workflow-child usage
/// is never folded in. The exact `turnId` and raw per-completion `usage` are
/// retained for the terminal fallback; cumulative fields remain session scoped.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionTokenUsageNotification {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<NativeTurnUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cumulative: Option<NativeCumulativeTokenUsage>,
}

/// Session running totals of counted-once usage (installed 1.4.0 schema
/// subset): the cache splits join the counters, and the server-computed
/// `cost` is the documented estimated exception. All members are optional
/// locally so partial native data stays decodable; unavailable members
/// project as null, never zero.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeCumulativeTokenUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<NativeCumulativeCost>,
}

/// Server-computed session cost member (installed 1.4.0 schema subset):
/// the estimated USD total. `partial` marks legs without price data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeCumulativeCost {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial: Option<bool>,
}

/// `session/contextUsage` params (installed 1.4.0 schema subset): the
/// counted-once context-window occupancy at the latest provider-reported
/// durable fact, joined with the host's pressure basis. `windowTokens` is
/// absent when the basis has no limit and is never invented.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionContextUsageNotification {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_cursor: Option<String>,
}

/// Merge one `session/tokenUsage` cumulative block into the retained session
/// snapshot. `promptTokens` is the counted-once input total, so it projects
/// to `input_tokens`; `outputTokens` and the cache splits project directly.
/// No total is derived (`totalTokens` is the server's per-completion honesty
/// sum, not a session counter). The server-computed `cost.usd` is an
/// estimated USD total and maps to `cumulative_cost` with unit
/// `usd_estimate`, never converted. Yields `None` when the event contributes
/// nothing new. Negative counters and non-finite costs stay null.
pub(crate) fn session_usage_from_token_usage(
    notification: &NativeSessionTokenUsageNotification,
    previous: Option<&SessionUsage>,
) -> Option<SessionUsage> {
    let counter = |value: Option<i64>| value.filter(|value| *value >= 0);
    let mut merged = previous.cloned().unwrap_or_default();
    let mut changed = false;
    if let Some(cumulative) = &notification.cumulative {
        let totals = SessionTokenTotals {
            input_tokens: counter(cumulative.prompt_tokens),
            output_tokens: counter(cumulative.output_tokens),
            cache_read_tokens: counter(cumulative.cache_read_tokens),
            cache_write_tokens: counter(cumulative.cache_write_tokens),
        };
        if (totals.input_tokens.is_some()
            || totals.output_tokens.is_some()
            || totals.cache_read_tokens.is_some()
            || totals.cache_write_tokens.is_some())
            && merged.cumulative_tokens.as_ref() != Some(&totals)
        {
            merged.cumulative_tokens = Some(totals);
            changed = true;
        }
        if let Some(usd) = cumulative.cost.as_ref().and_then(|cost| cost.usd)
            && usd.is_finite()
            && usd >= 0.0
        {
            let cost = SessionCost {
                amount: Some(usd),
                unit: Some("usd_estimate".to_owned()),
            };
            if merged.cumulative_cost.as_ref() != Some(&cost) {
                merged.cumulative_cost = Some(cost);
                changed = true;
            }
        }
    }
    if !changed {
        return None;
    }
    merged.source = Some("muse:session/tokenUsage".to_owned());
    merged.observed_at = None;
    Some(merged)
}

/// Merge one `session/contextUsage` triple into the retained session
/// snapshot: each notification replaces both the counted-once occupancy and
/// the effective window size. Absent or negative members become null and
/// never keep the previous window. Yields `None` when the event contributes
/// nothing new.
pub(crate) fn session_usage_from_context_usage(
    notification: &NativeSessionContextUsageNotification,
    previous: Option<&SessionUsage>,
) -> Option<SessionUsage> {
    let counter = |value: Option<i64>| value.filter(|value| *value >= 0);
    let used = counter(notification.used_tokens);
    let window = counter(notification.window_tokens);
    let mut merged = previous.cloned().unwrap_or_default();
    if merged.context_used_tokens == used && merged.context_window_tokens == window {
        return None;
    }
    merged.context_used_tokens = used;
    merged.context_window_tokens = window;
    merged.source = Some("muse:session/contextUsage".to_owned());
    merged.observed_at = None;
    Some(merged)
}

/// Map one terminal `turn/completed` usage block to turn expenditure at
/// `turn` scope. Only genuinely supplied nonnegative counters are mapped;
/// missing values stay null (never zero, never a sum), and an absent or
/// wholly unusable block yields no usage at all so completion proceeds.
/// `cachedTokens` is never mapped (ambiguous convention) and no total is
/// ever derived. Session cumulative fields are not terminal usage; the event
/// actor may use one exact-turn per-completion sample only when aggregate
/// terminal usage is absent.
pub(crate) fn turn_usage(notification: &NativeTurnCompletedNotification) -> Option<TurnUsage> {
    turn_usage_from_native(notification.usage.as_ref()?)
}

pub(crate) fn turn_usage_from_native(usage: &NativeTurnUsage) -> Option<TurnUsage> {
    TurnUsage::from_native(
        "turn",
        TurnUsage {
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            reasoning_tokens: usage.reasoning_tokens,
            cache_read_tokens: usage.cache_read_tokens,
            cache_write_tokens: usage.cache_write_tokens,
            ..TurnUsage::default()
        },
    )
}

/// One transcript item at one revision. Only the common identity fields, the
/// `agentMessage` text used by PR1, the `toolCall`/`userShell` tool identity,
/// the `toolCall` verbatim argument JSON and the `toolCall` stored-patch
/// reference consumed by item normalization are modelled: `tool` is the
/// `toolCall` tool name (`userShell` carries none and normalizes under its
/// kind), `args` carries the model-authored argument JSON whose inline file
/// target feeds native file-change hints, and `patch_ref` carries only the
/// durable stored-output id (plus its servability flag) behind which a
/// multi-file edit diff waits. Every other per-kind field (`visibleOutput`,
/// `outputRef`, `patchSummary`, `commandText`, ...) stays unparsed, apart from
/// the compaction `trigger` and terminal `outcome` needed to map its durable
/// lifecycle. Unknown fields are ignored, so additive schema evolution never
/// rejects a frame.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeItem {
    pub item_id: String,
    pub kind: String,
    pub revision: i64,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_ref: Option<NativePatchRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

/// Stored structured-patch reference on a `toolCall` item (SS4.5.5, #33025):
/// `kind: "tool_patch"`, `mediaType: "application/json"`, fetched via
/// `item/readOutput` with `patch_ref.id` (never the `uri`, which is
/// display/provenance). Only the fetch identity and the servability flag are
/// modelled: the patch body itself is read once, bounded, and never
/// persisted — only file paths from its headers reach the committed event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativePatchRef {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub availability: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeItemStartedNotification {
    pub item: NativeItem,
    pub session_id: String,
    pub view_cursor: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeItemCompletedNotification {
    pub item: NativeItem,
    pub session_id: String,
    pub view_cursor: String,
}

// ---------------------------------------------------------------------------
// item/readOutput readback (SS4.7.4)
// ---------------------------------------------------------------------------

/// `item/readOutput` params (tdd SS4.7.4): byte-ranged fetch of stored full
/// output the view truncated. `output_ref` is the stored output's durable id
/// (for a patch fetch, `patchRef.id` — never the `uri`); `offset_bytes` and
/// `length_bytes` are stored-byte ranges (default and max 6 MiB). Read-only;
/// works on loaded and unloaded sessions; takes no lease.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeItemReadOutputParams {
    pub session_id: String,
    pub item_id: String,
    pub output_ref: String,
    pub offset_bytes: i64,
    pub length_bytes: i64,
}

/// `item/readOutput` result (tdd SS4.7.4): one stored-byte page. Text media
/// is always served `utf8`; binary media is `base64` (closed vocabulary).
/// Only the decoded `content` headers are ever consumed downstream, and only
/// file paths from them are persisted — never the body itself.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeItemReadOutputResult {
    #[serde(default)]
    pub byte_len: i64,
    pub content: String,
    pub encoding: String,
    #[serde(default)]
    pub eof: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    #[serde(default)]
    pub offset_bytes: i64,
}

/// `session/started` params: the newly loaded session object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionStartedNotification {
    pub session: NativeSession,
}

/// `session/closed` params: the session was unloaded (`idle | hostShutdown`)
/// with the final view cursor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionClosedNotification {
    pub reason: String,
    pub session_id: String,
    pub view_cursor: Option<String>,
}

/// `view/gap` params: push delivery dropped `(after, next)`; delivery
/// continues from `next`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeViewGapNotification {
    pub after: String,
    pub next: String,
    pub session_id: String,
}

/// `session/reasoningEffortChanged` params: a durable session-default
/// reasoning-effort change took effect. The schema's `ReasoningEffortState`
/// (the `ViewSnapshot.state.reasoningEffort` source of truth) is the fold of
/// the same record — "the same pair this notification carries" — so folding
/// the latest such view event reads back the standing default without a
/// second lifecycle write. Only the compared fields are modelled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeSessionReasoningEffortChangedNotification {
    pub reasoning_effort: String,
    pub session_id: String,
}

// ---------------------------------------------------------------------------
// view/page readback (SS4.7.3)
// ---------------------------------------------------------------------------

/// `view/page` params: cursor-paged reads of the session view, 1–1000 events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeViewPageParams {
    pub session_id: String,
    pub limit: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// One page element: the live notification minus `jsonrpc`/`emittedAtMs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NativeUnframedViewEvent {
    pub method: String,
    pub params: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeViewPageResult {
    #[serde(default)]
    pub events: Vec<NativeUnframedViewEvent>,
    pub next_cursor: Option<String>,
}

/// The closed reasoning-effort tier vocabulary (SS3.2), spelled identically
/// on the fresh-turn and steer lanes and in `session/setReasoningEffort`.
pub const REASONING_EFFORT_TIERS: [&str; 8] = [
    "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
];

// ---------------------------------------------------------------------------
// Native requests: approvals and user input (SS5.x)
// ---------------------------------------------------------------------------

/// One offered approval choice. `decision` and `scope` are wire-open: the
/// reply path accepts only the known approve/deny decisions for its verb and
/// never auto-approves an unknown future decision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalChoice {
    pub choice_id: String,
    pub decision: String,
    pub label: String,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepts_feedback: Option<bool>,
}

/// The multi-stage race guard (SS5.4): a decision must carry the approval's
/// current requirement or the host answers `-32053 approvalRequirementStale`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalRequirementRef {
    pub approval_id: String,
    pub source_index: i64,
}

/// Full params shared by `approval/request` and `approval/requested` (SS5.3).
/// Only the bound identity, the offered choices with their current
/// requirement, and the owner-visible provenance are modelled. `rawArgs` is
/// deliberately unmodelled: it is unbounded tool-call JSON, never persisted —
/// the request path records only its byte length from the raw params.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalRequestParams {
    pub approval_id: String,
    pub available_choices: Vec<NativeApprovalChoice>,
    pub current_requirement_id: NativeApprovalRequirementRef,
    pub item_id: String,
    pub session_id: String,
    pub subject: serde_json::Value,
    pub tool_call_id: String,
    pub tool_name: String,
    pub turn_id: String,
    pub view_cursor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge_escalated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protected_write: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_origin: Option<serde_json::Value>,
}

/// `approval/decide` params (SS5.4): a standard SS3 command — session-loaded
/// host, caller-minted `commandId` idempotency handle, durable intake before
/// ack, value-identical replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalDecideParams {
    pub approval_id: String,
    pub choice_id: String,
    pub command_id: String,
    pub requirement_id: NativeApprovalRequirementRef,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feedback: Option<String>,
}

/// `approval/decide` result (SS5.4). `terminal == false` means the choice
/// satisfied one stage while further requirements remain: the approval stays
/// pending and an updated `approval/request` follows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalDecideResult {
    pub approval_id: String,
    pub command_id: String,
    pub status: String,
    pub terminal: bool,
}

/// `approval/resolved` params: the first durable terminal decision. Only the
/// binding fields are modelled, plus the optional native id of the decide
/// command that resolved it: when a reply RPC outcome stays ambiguous, an
/// exact `decidedByCommandId` match against the captured outstanding decide
/// proves this generation's write applied. The decision itself has no Eliot
/// channel (`request.resolved` carries no details by Store contract).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalResolvedNotification {
    pub approval_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub view_cursor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by_command_id: Option<String>,
}

/// `approval/updated` params: the refreshed pending view plus one change.
/// Only the fields that refresh the in-memory offer (choices, requirement)
/// and the binding fields are modelled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalUpdatedNotification {
    pub approval_id: String,
    pub available_choices: Vec<NativeApprovalChoice>,
    pub current_requirement_id: NativeApprovalRequirementRef,
    pub session_id: String,
    pub view_cursor: String,
}

/// `approval/listPending` params (SS5.7): the pull dual of the re-issued
/// requests. A log-fold read — no lease, works on loaded and unloaded
/// sessions, never subscribes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalListPendingParams {
    pub session_id: String,
}

/// `approval/listPending` result (SS5.7): point-in-time, ordered by opening
/// view cursor. Acting on it race-safely is the caller's job — the decision
/// carries the `requirementId` guard regardless of how the client learned the
/// state, and this path additionally guards snapshot adoption with its local
/// observation counter.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeApprovalListPendingResult {
    #[serde(default)]
    pub approvals: Vec<NativeApprovalRequestParams>,
    #[serde(default)]
    pub user_inputs: Vec<NativeUserInputRequestParams>,
}

/// One pending-request late-joiner pointer served by `session/resume`
/// (SS2.5.2). The full payloads arrive as re-issued server-to-client requests
/// right after the resume response; the pointer only names which ids to
/// expect (and to receipt-and-drop as orphans when they belong to the dead
/// generation's turn).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativePendingRequestPointer {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_input_id: Option<String>,
    pub view_cursor: String,
}

impl NativePendingRequestPointer {
    /// The exact native request id this pointer names, or `None` when the
    /// entry carries no id for its kind (accepted by the published schema).
    pub fn request_id(&self) -> Option<&str> {
        match self.kind.as_str() {
            "approval" => self.approval_id.as_deref(),
            "userInput" => self.user_input_id.as_deref(),
            _ => None,
        }
    }
}

/// One offered user-input option: the selected label plus its optional
/// native description (<=240 chars). Previews stay out of the DTO; only
/// the human-readable description is retained for projection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputOption {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// The question's answer shape: closed `single | multiple` plus optional
/// selection bounds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputSelection {
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_selections: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_selections: Option<i64>,
}

/// One offered user-input question (SS5.10).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputQuestion {
    pub header: String,
    pub id: String,
    pub options: Vec<NativeUserInputOption>,
    pub question: String,
    pub selection: NativeUserInputSelection,
}

/// Full params shared by `userInput/request` and `userInput/requested`
/// (SS5.10). Only the bound identity, the offered questions, and the
/// owner-visible provenance are modelled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputRequestParams {
    pub item_id: String,
    pub questions: Vec<NativeUserInputQuestion>,
    pub session_id: String,
    pub tool_call_id: String,
    pub tool_name: String,
    pub turn_id: String,
    pub user_input_id: String,
    pub view_cursor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_resolution_ms: Option<i64>,
}

/// One wire answer (SS5.10.2): `questionId` plus exactly one of
/// `selectedLabel` (single mode), `selectedLabels` (multiple mode, within
/// min/max bounds), or `freeText` (<=500 chars); plus an optional `note`
/// (<=500 chars).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputAnswer {
    pub question_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_labels: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// `userInput/answer` params (SS5.10.2): answer every question.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputAnswerParams {
    pub answers: Vec<NativeUserInputAnswer>,
    pub command_id: String,
    pub session_id: String,
    pub user_input_id: String,
}

/// `userInput/answer` result (SS5.10.2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputAnswerResult {
    pub command_id: String,
    pub status: String,
    pub user_input_id: String,
}

/// `userInput/cancel` params (SS5.10.2): decline to answer; the tool call
/// resolves with a cancelled result the model sees.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputCancelParams {
    pub command_id: String,
    pub session_id: String,
    pub user_input_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `userInput/cancel` result (SS5.10.2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputCancelResult {
    pub command_id: String,
    pub status: String,
    pub user_input_id: String,
}

/// `userInput/settled` params: the first durable prompt settlement. Only the
/// binding fields are modelled; the outcome has no Eliot channel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUserInputSettledNotification {
    pub session_id: String,
    pub user_input_id: String,
    pub view_cursor: String,
}

pub fn is_reasoning_effort_tier(value: &str) -> bool {
    REASONING_EFFORT_TIERS.contains(&value)
}

/// The closed approval-mode vocabulary (`ApprovalMode`, SS5.12): select, never
/// create. Anything outside it is rejected before any native call.
pub const APPROVAL_MODES: [&str; 4] = ["allowAll", "promptUnmatched", "onRequest", "denyUnmatched"];

pub fn is_approval_mode(value: &str) -> bool {
    APPROVAL_MODES.contains(&value)
}

// ---------------------------------------------------------------------------
// Workflow children (installed WorkflowChild schema + wave3b actual wire)
// ---------------------------------------------------------------------------

/// One workflow child lifecycle fact: a `children[]` entry of a `workflow`
/// item. Only the fields retained as parent workflow observations are modeled.
///
/// Installed `WorkflowChild` wire schema (Muse Code 1.4.0, bundle fingerprint
/// `sha256:36466f63…0d3d7f`, wave3b probe receipt; re-verified against
/// 1.4.20-R8619.1, which only adds unmodelled `failureKind`/`failureReason`):
/// `attempt`, `childId`,
/// `durationMs`, `label`, `phase`, `resultRef`, `status`, `terminal`, `usage`.
/// Correlation boundary: keyed strictly by `(childId, attempt)` inside
/// `Item.children` under `workflowRunId` — no `sessionId` or `turnId` exists
/// on the wire for a child. Swarm records the parent turn supplied by the item.
/// Deliberately unmodelled: `durationMs` (a duration, never converted into an
/// invented timestamp), `resultRef` (never dereferenced; no `message.completed`
/// or `session.*` fact is ever synthesized from it), `usage` (provenance and
/// transitive attribution unknown; never totaled), `label`/`phase` (ignored).
/// Unknown fields are ignored per additive-optional evolution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeWorkflowChild {
    pub child_id: String,
    pub attempt: i64,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
}

/// A `workflow` transcript item at one revision: a full re-emission of the
/// child list, never a delta. Only a child terminal describes its outcome.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeWorkflowItem {
    pub item_id: String,
    pub revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub workflow_run_id: String,
    #[serde(default)]
    pub children: Vec<NativeWorkflowChild>,
}

/// `item/started` | `item/updated` | `item/completed` envelope for a workflow
/// item. The view cursor contributes to the fact identity, not to child state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeWorkflowItemNotification {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_cursor: Option<String>,
    pub item: NativeWorkflowItem,
}

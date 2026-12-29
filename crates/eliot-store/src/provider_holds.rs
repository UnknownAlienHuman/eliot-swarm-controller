//! Durable provider restriction holds and exact SEND probe claims.

use super::{
    Change, Error, NoticeClaim, ProviderProbeCandidate, Result, Store, canonical,
    clear_turn_effective_model, command_binding, commit_transaction, decode_json, encode_json,
    insert_write_tx, load_agent_by_num, require_nonempty, validate_id_age, write_binding,
};
use admin::{clear_hold_tx, get, get_many, list_page};
use eliot_core::ErrorCode;

use eliot_core::{
    self as core, Agent, Command, CommandState, ProviderHold, ProviderHoldSource,
    ProviderHoldState, ProviderRestriction, ProviderRestrictionKind, TurnState,
    api::AgentProviderHold,
    api::{ProviderClearHoldRequest, ProviderClearHoldResponse, ProviderHoldsResponse},
    parse_agent_id,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

mod admin;
mod admission;
mod management;
mod probe_policy;
mod recovery;
mod task_outcomes;
mod task_probes;
mod terminal;
mod writes;

pub(super) use admission::{
    HANDOFF_HOLD_KINDS, admit_send_tx, applicable_holds, applicable_scopes, handoff_provider_holds,
    launch_probe, model_hold_scopes, model_scope, profile_held, require_automatic_probe_due_tx,
    require_dispatch_tx, require_model_unheld, require_unheld_tx,
};
use admission::{has_model_holds, model_hold, model_route_scope, probe_hold, route_binding};
pub(super) use management::{close_hold_wait_tx, hold_owner_wait};
use management::{is_retired_text_quota_hold_attribution, sync_hold_wait_tx};
use probe_policy::{
    AUTOMATIC_PROBE_BACKOFF_MS, BACKGROUND_PROBE_DEFER_MS, PROVIDER_HOLD_RELEASE_BATCH,
    automatic_probe_paused, background_probe_due, is_permanent, next_automatic_probe_at,
    supports_turn_probe,
};
pub(super) use probe_policy::{PROBE_DUE, probe_times, recoverable_provider_tasks};
pub use recovery::ProviderHoldRecovery;
use recovery::{RESTORABLE_OUTAGES, UNUSED_ROUTE_HOLD, orphaned_holds, recovery_route_version};
pub(super) use recovery::{recover_removed_route_holds_tx, release_removed_route_holds_tx};
pub(super) use task_outcomes::*;
pub(super) use task_probes::has_actionable as task_probe_work_pending;
pub(super) use terminal::{command_terminal_tx, model_mismatch_tx, terminal_tx};
use writes::{
    RestrictionEvidence, TaskHoldEvidence, clear_hold_after_route_success,
    delete_clearable_hold_tx, pause_unknown_probe_tx, record_restriction_tx, record_task_hold_tx,
    release_probe_claim_tx, release_retired_holds_tx, reschedule_failed_probe_tx,
    reschedule_task_probe_tx, settle_task_provider_probe_tx,
};
pub(super) use writes::{
    arm_task_auth_probes_tx, clear_deleted_probe_claims_tx, delete_verified_auth_holds_tx,
    migrate_legacy_holds, migrate_route_holds_tx, record_task_provider_cursor_tx,
    refresh_unknown_task_probes_tx, release_unsent_task_probe_tx, reserve_task_probe_tx,
};

/// A structured provider refusal decoded from a native error message. The
/// code is the bounded answer stored in the Hold; the message names the
/// refusal for the Owner wait.
pub(super) struct NativeRefusal {
    pub code: String,
    pub message: Option<String>,
}

fn valid_refusal_code(code: &str) -> bool {
    !code.is_empty()
        && code.len() <= 128
        && code
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-.".contains(&byte))
}

/// Decode the structured provider refusal carried in a native error message.
/// Only a JSON body whose `error.type` is the definite invalid-request
/// refusal decodes; anything else – including a refusal that arrives only as
/// plain text – keeps today's probe schedule.
pub(super) fn decode_native_refusal(raw: &str) -> Option<NativeRefusal> {
    let value: Value = serde_json::from_str(raw).ok()?;
    let error = value.get("error")?;
    if error.get("type").and_then(Value::as_str) != Some("invalid_request_error") {
        return None;
    }
    let code = match error.get("code").and_then(Value::as_str) {
        Some(code) if valid_refusal_code(code) => code.to_owned(),
        _ => "invalid_request_error".to_owned(),
    };
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_owned);
    Some(NativeRefusal { code, message })
}

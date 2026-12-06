//! Shared settlement for one native input whose consumption is unproven.
//!
//! An uncertain external effect is never replayed. The command outcome is
//! always `unknown`; only proven removal of the native input lets the session
//! keep serving, and anything less latches the session unknown so no later
//! dispatch can run behind the unresolved input. Each plugin translates its
//! own cancel and readback into the removal proof; the settlement policy and
//! its diagnostic wording live here.

use eliot_core::ErrorCode;
use eliot_core::{Error, ProviderRestrictionKind, TurnOutcome};

pub enum PermissionRefusal<'a> {
    Once(&'a str),
    Standing(&'a str),
}

/// Choose the least-privilege reply for an unpresentable native ask.
/// No refusal option means the adapter must cancel the ask.
pub fn permission_fallback<'a>(
    refusals: impl IntoIterator<Item = PermissionRefusal<'a>>,
) -> Option<&'a str> {
    let mut standing = None;
    for refusal in refusals {
        match refusal {
            PermissionRefusal::Once(id) => return Some(id),
            PermissionRefusal::Standing(id) => {
                standing.get_or_insert(id);
            }
        }
    }
    standing
}

/// Raw model evidence and its adapter-defined canonical identity.
pub struct ObservedModel<'a> {
    pub raw: &'a str,
    pub canonical: &'a str,
}

pub enum ModelDisposition<'a> {
    Unverified,
    Verified(&'a str),
    Contain {
        requested: &'a str,
        reported: &'a str,
    },
}

/// Classify a provider response from a surface that can echo the selection
/// when the actual model is absent. The adapter supplies canonical IDs.
pub fn model_disposition<'a>(
    requested: Option<ObservedModel<'a>>,
    reported: Option<ObservedModel<'a>>,
) -> ModelDisposition<'a> {
    let Some(reported) = reported else {
        return ModelDisposition::Unverified;
    };
    match requested {
        Some(requested) if requested.raw == reported.raw => ModelDisposition::Unverified,
        Some(requested) if requested.canonical != reported.canonical => ModelDisposition::Contain {
            requested: requested.raw,
            reported: reported.raw,
        },
        _ => ModelDisposition::Verified(reported.raw),
    }
}

/// A turn can end normally after a definitive billing/quota refusal. The
/// terminal reason still describes the native lifecycle; the task failed.
pub fn terminal_outcome(
    reported: TurnOutcome,
    restriction: Option<ProviderRestrictionKind>,
) -> TurnOutcome {
    match (reported, restriction) {
        (TurnOutcome::Success, Some(ProviderRestrictionKind::Quota)) => TurnOutcome::Failure,
        _ => reported,
    }
}

/// Classify Claude's successful manual `/compact` result when its native
/// result omits `terminal_reason`. The adapter supplies true only for the
/// exact active turn with a committed manual compaction boundary and a
/// successful native result. No other missing or unknown result is promoted.
pub fn terminal_outcome_with_manual_compaction(
    reported: TurnOutcome,
    restriction: Option<ProviderRestrictionKind>,
    native_success: bool,
    exact_manual_compaction: bool,
) -> TurnOutcome {
    let reported = if reported == TurnOutcome::Unknown && native_success && exact_manual_compaction
    {
        TurnOutcome::Success
    } else {
        reported
    };
    terminal_outcome(reported, restriction)
}

/// One settled unknown outcome for an input whose consumption is unproven.
pub struct UnprovenInputSettlement {
    /// Whether the session must latch unknown because the input was not
    /// proven removed.
    pub latch_unknown: bool,
    /// The always-`unknown` command error.
    pub error: Error,
}

/// Settle an input whose consumption is unproven from its removal proof.
/// `message` is the vendor-translated reason; the latch wording is shared.
pub fn settle_unproven_input(removed: bool, message: &str) -> UnprovenInputSettlement {
    if removed {
        UnprovenInputSettlement {
            latch_unknown: false,
            error: Error::new(ErrorCode::Unknown, message.to_owned()),
        }
    } else {
        UnprovenInputSettlement {
            latch_unknown: true,
            error: Error::new(
                ErrorCode::Unknown,
                format!("{message}; the session is latched unknown behind the unresolved input"),
            ),
        }
    }
}

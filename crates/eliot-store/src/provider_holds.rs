//! Durable provider restriction holds and exact SEND probe claims.

use super::{
    Change, Error, NoticeClaim, ProviderProbeCandidate, Result, Store, canonical,
    clear_turn_effective_model, command_binding, commit_transaction, decode_json, encode_json,
    insert_write_tx, load_agent_by_num, require_nonempty, validate_id_age, write_binding,
};
use eliot_core::ErrorCode;
mod admin;
mod task_probes;
use admin::{clear_hold_tx, get, get_many, list_page};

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

/// A snapshot can nominate retired scopes and compute qualified probe targets.
/// Only the writer can release a Hold or decide that it still needs an Owner.
pub struct ProviderHoldRecovery {
    routes: Option<(i64, i64)>,
    retired: Vec<(String, String)>,
    probe_scopes: String,
}

const RESTORABLE_OUTAGES: &str = "SELECT scope FROM provider_holds
    WHERE kind='outage' AND task_only=0 AND state='held'
      AND probe_profile IS NOT NULL AND task_probe_op IS NULL
      AND retry_after IS NULL AND next_probe_at IS NULL
      AND automatic_probes=0 AND probe_outcome_unknown=0
      AND attention_notified=0
    ORDER BY held_since,scope LIMIT 64";

// Qualification results are write-once and retained. Count settled rows, not
// MAX(rowid), since an older pending request can finish out of order.
fn recovery_route_version(conn: &Connection) -> Result<Option<(i64, i64)>> {
    if !has_route_holds(conn)? {
        return Ok(None);
    }
    let settled = db!(conn.query_row(
        "SELECT count(*) FROM route_qualifications WHERE result IS NOT NULL",
        [],
        |row| row.get(0),
    ));
    Ok(Some((super::definitions::routes_revision(conn)?, settled)))
}

fn orphaned_holds(conn: &Connection, now: i64, probe_scopes: &str) -> Result<Vec<(String, bool)>> {
    let mut statement = conn.prepare_cached(
        "WITH eligible AS (
             SELECT h.*, (h.task_only=1 AND h.retry_after IS NULL
                AND h.probe_outcome_unknown=0
                AND h.kind IN ('rate_limit','quota','outage','breaker')
                AND h.scope NOT IN (SELECT value FROM json_each(?2))
                AND (h.next_probe_at IS NULL OR h.next_probe_at<=?1)) AS missing_target
             FROM provider_holds h WHERE h.state='held' AND h.task_probe_op IS NULL
         ) SELECT h.scope,h.missing_target FROM eligible h
         WHERE
           NOT EXISTS (
             SELECT 1 FROM messages m WHERE m.recipient=0
               AND m.thread='hold:' || h.scope AND m.owner_wait_closed_at IS NULL
               AND (NOT h.missing_target OR json_extract(m.text,'$.reason')='probe_target_unavailable')
           )
           AND NOT EXISTS (
             SELECT 1 FROM tasks t JOIN task_attempts a ON a.task_id=t.id
               AND a.gen=t.gen AND a.authorized_rev=t.rev
               AND a.attempt_id=t.current_attempt_id
             WHERE t.provider_wait_scope=h.scope AND t.status='held'
               AND t.held_reason='provider' AND a.role='executor' AND a.status='parked'
               AND a.native_work='observed'
           )
           AND ((h.task_only=1 AND (
                h.kind IN ('auth','model_removed','model_mismatch')
                OR (h.retry_after IS NULL AND h.next_probe_at IS NULL)
                OR h.missing_target))
             OR (h.task_only=0 AND h.kind='outage' AND h.retry_after IS NULL
                   AND h.next_probe_at IS NULL))
         ORDER BY h.held_since,h.scope LIMIT 64",
    ).map_err(sql_error!())?;
    statement
        .query_map(params![now, probe_scopes], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

const CLEAR_HOLD_METHOD: &str = "provider.clear_hold";
const INTERVENING_RESTRICTION_BATCH: i64 = 64;
const AUTOMATIC_PROBE_BACKOFF_MS: [i64; 3] = [60_000, 300_000, 1_800_000];
const BACKGROUND_PROBE_DEFER_MS: i64 = 300_000;
const PROVIDER_HOLD_RELEASE_BATCH: usize = 64;

// Selection and admission use the same clock and custody fences. A retained
// saturated counter can lack a deadline. An unknown outcome never times out.
// ?1 = now, ?2 = legacy counter ceiling, ?3 = background deferral cutoff.
pub(super) const PROBE_DUE: &str = "h.state='held' AND h.probe_command IS NULL
    AND h.task_probe_op IS NULL AND h.probe_outcome_unknown=0 AND h.retry_after IS NULL
    AND ((h.kind IN ('rate_limit','quota','outage','breaker')
          AND (h.next_probe_at<=?1 OR (h.next_probe_at IS NULL AND h.automatic_probes>=?2
               AND (h.task_only=1 OR h.probe_profile IS NOT NULL)))
          AND (h.updated_at<h.next_probe_at OR h.updated_at<=?3))
      OR (h.task_only=1 AND h.kind='auth' AND h.next_probe_at<=?1))";

pub(super) fn probe_times(now: i64) -> [i64; 3] {
    [
        now,
        i64::from(core::MAX_AUTOMATIC_PROVIDER_PROBES),
        now.saturating_sub(BACKGROUND_PROBE_DEFER_MS),
    ]
}

// Recheck the same eligibility at claim time after releasing the scan lock.
pub(super) fn recoverable_provider_tasks() -> String {
    format!(
        "FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                AND a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev AND a.role='executor'
             LEFT JOIN provider_holds h ON h.scope=t.provider_wait_scope
             WHERE t.status='held' AND t.held_reason='provider'
               AND t.provider_wait_scope IS NOT ?4
               AND ((a.status='parked' AND (h.scope IS NULL OR (h.task_only=1 AND {PROBE_DUE})))
                 OR (a.status='lost' AND a.native_work='confirmed_absent' AND h.scope IS NULL))"
    )
}

fn background_probe_due(conn: &Connection, scope: &str, now: i64) -> Result<bool> {
    let [now, ceiling, cutoff] = probe_times(now);
    conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM provider_holds h WHERE scope=?4 AND kind!='auth' AND {PROBE_DUE})"),
        params![now, ceiling, cutoff, scope],
        |row| row.get(0),
    ).map_err(sql_error!())
}

pub(super) const HANDOFF_HOLD_KINDS: &[ProviderRestrictionKind] = &[
    ProviderRestrictionKind::Quota,
    ProviderRestrictionKind::RateLimit,
    ProviderRestrictionKind::Outage,
];

pub(super) fn clear_deleted_probe_claims_tx(
    tx: &Transaction<'_>,
    now: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE provider_holds SET probe_command=NULL, state='held', updated_at=?1 WHERE probe_command IN (SELECT id FROM deleted_commands)",
        [now],
    )
}

pub(super) fn delete_verified_auth_holds_tx(
    tx: &Transaction<'_>,
    harness: &str,
) -> rusqlite::Result<Vec<String>> {
    let mut statement = tx.prepare(
        "DELETE FROM provider_holds WHERE kind='auth' AND state='held'
                 AND (task_only=0 OR EXISTS (
                     SELECT 1 FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                     WHERE t.provider_wait_scope=provider_holds.scope AND t.status='held'
                       AND (t.held_reason='provider' OR (t.held_reason='blocked:owner_stop'
                            AND t.held_reason_before='provider'))
                       AND a.status='lost' AND a.native_work='confirmed_absent'
                       AND a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev AND a.role='executor'))
                 AND probe_command IS NULL AND task_probe_op IS NULL AND probe_outcome_unknown=0
                 AND json_extract(source, '$.harness')=?1
                 AND (scope, updated_at) IN
                     (SELECT scope, updated_at FROM harness_auth_holds WHERE harness=?1)
             RETURNING scope",
    )?;
    statement
        .query_map([harness], |row| row.get::<_, String>(0))?
        .collect()
}

fn delete_clearable_hold_tx(tx: &Transaction<'_>, scope: &str) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM provider_holds
             WHERE scope = ?1 AND state = 'held' AND probe_command IS NULL AND task_probe_op IS NULL",
        [scope],
    )
}

pub(super) fn hold_owner_wait(hold: &ProviderHold) -> core::api::OwnerWait {
    let harness = hold.source.as_ref().map(|source| source.harness.as_str());
    let auth = hold.kind == ProviderRestrictionKind::Auth;
    let next_step = if hold.probe_outcome_unknown {
        "Read back the existing probe outcome before starting another probe."
    } else if hold.state == ProviderHoldState::Probing {
        "Read the result of the in-flight probe."
    } else if hold.retry_after.is_some() {
        "Lift the Hold when the provider reset is due."
    } else if auth && hold.next_probe_at.is_none() {
        "Verify sign-in for this route before clearing the Hold."
    } else if matches!(
        hold.kind,
        ProviderRestrictionKind::ModelRemoved | ProviderRestrictionKind::ModelMismatch
    ) {
        "Wait for the Owner to correct the route configuration and clear the Hold."
    } else if hold.next_probe_at.is_none() {
        "No automatic probe is scheduled. Verify recovery before clearing this exact Hold."
    } else {
        "Probe the same route."
    };
    core::api::OwnerWait {
        reason: hold.kind.as_str().to_owned(),
        next_step: next_step.to_owned(),
        next_at_ms: hold.next_probe_at.or(hold.retry_after),
        owner_action: match hold.kind {
            ProviderRestrictionKind::Auth
                if hold.state == ProviderHoldState::Held && !hold.probe_outcome_unknown =>
            {
                Some(match harness {
                    Some(harness) => format!(
                        "Sign in through {harness}, then verify and clear the Hold or select another qualified route."
                    ),
                    None => "Sign in to the harness for this Hold, or add another qualified route.".to_owned(),
                })
            }
            ProviderRestrictionKind::Quota | ProviderRestrictionKind::RateLimit => Some(
                harness.map_or_else(
                    || "Add provider quota or configure another qualified route.".to_owned(),
                    |harness| format!(
                        "Add quota to the {harness} account or configure another qualified route."
                    ),
                ),
            ),
            ProviderRestrictionKind::ModelRemoved | ProviderRestrictionKind::ModelMismatch => Some(
                harness.map_or_else(
                    || "Correct the model or configure another qualified route.".to_owned(),
                    |harness| format!(
                        "Correct the model on {harness} or configure another qualified route."
                    ),
                ),
            ),
            _ => Some(harness.map_or_else(
                || "Configure another qualified route for this provider failure.".to_owned(),
                |harness| format!(
                    "Check {harness} availability or configure another qualified route."
                ),
            )),
        },
    }
}

fn sync_hold_wait_tx(
    tx: &Transaction<'_>,
    hold: &ProviderHold,
    route: Option<&core::AcceptedRouteBinding>,
    now: i64,
) -> Result<()> {
    let mut wait = hold_owner_wait(hold);
    if let Some(route) = route.filter(|_| {
        matches!(
            hold.kind,
            ProviderRestrictionKind::ModelRemoved | ProviderRestrictionKind::ModelMismatch
        )
    }) {
        wait.next_step = format!(
            "Route `{}` is held because model `{}` was not found.",
            route.route_id, route.model,
        );
        wait.owner_action = Some(format!(
            "Correct the model in routes.toml and requalify route `{}`, or remove the route. Then run `swarm provider clear-hold {} --corrective-evidence configuration_updated`.",
            route.route_id, hold.scope,
        ));
    } else if let Some(route) = route {
        if hold.kind == ProviderRestrictionKind::Auth && wait.owner_action.is_some() {
            wait.owner_action = Some(format!(
                "Sign in through {}. Swarm will recheck the route after sign-in is verified.",
                route.harness,
            ));
        }
        wait.next_step = format!(
            "{} account `{}`, route `{}`. {}",
            route.harness, route.account_id, route.route_id, wait.next_step,
        );
    }
    super::coordination::sync_owner_wait_tx(tx, &format!("hold:{}", hold.scope), Some(&wait), now)
}

pub(super) fn close_hold_wait_tx(tx: &Transaction<'_>, scope: &str, now: i64) -> Result<()> {
    super::coordination::sync_owner_wait_tx(tx, &format!("hold:{scope}"), None, now)
}

pub(super) fn arm_task_auth_probes_tx(
    tx: &Transaction<'_>,
    harness: &str,
    now: i64,
) -> Result<Vec<core::Event>> {
    let scopes = {
        let mut statement = tx
            .prepare(
                "UPDATE provider_holds SET next_probe_at=?2,updated_at=?2,probe_attempts=0
             WHERE kind='auth' AND task_only=1
               AND state='held' AND task_probe_op IS NULL AND probe_outcome_unknown=0
               AND (scope,updated_at) IN
                 (SELECT scope,updated_at FROM harness_auth_holds WHERE harness=?1)
             RETURNING scope",
            )
            .map_err(sql_error!())?;
        statement
            .query_map(params![harness, now], |row| row.get::<_, String>(0))
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?
    };
    scopes
        .into_iter()
        .map(|scope| {
            super::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_scheduled",
                "provider",
                None,
                None,
                json!({"scope":scope,"kind":"auth","next_probe_at":now,"reason":"login_verified"}),
            )
        })
        .collect()
}

pub(super) fn reserve_task_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    scope: &core::CommandScope,
    now: i64,
) -> Result<()> {
    let [now, ceiling, cutoff] = probe_times(now);
    let changed = tx
        .execute(
            &format!(
                "UPDATE provider_holds AS h SET task_probe_op=?5,next_probe_at=NULL,updated_at=?1
             WHERE h.scope=?4 AND h.task_only=1 AND {PROBE_DUE}"
            ),
            params![now, ceiling, cutoff, hold, scope.op_id],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::Conflict,
            "Task provider probe fence changed",
        ));
    }
    Ok(())
}

pub(super) fn task_route_hold_on(
    conn: &Connection,
    binding: &core::AcceptedRouteBinding,
    command: Option<&core::CommandScope>,
) -> Result<Option<(String, Option<i64>)>> {
    let route = binding.scope()?;
    let account = core::AcceptedRouteBinding::account_scope(&binding.account_id);
    conn.query_row(
        "SELECT scope,retry_after FROM provider_holds
         WHERE (scope IN (?1,?2) OR mapped_scope IN (?1,?2))
           AND NOT EXISTS (
             SELECT 1 FROM task_runtime_intents probe
             JOIN tasks t ON t.id=probe.task_id AND t.rev=probe.rev AND t.gen=probe.gen
                 AND t.current_attempt_id=probe.attempt_id AND t.status='running'
             WHERE probe.op_id=provider_holds.task_probe_op AND probe.scope_json=?3
               AND probe.state IN ('planned','sending','applied')
           )
         ORDER BY CASE WHEN scope=?1 OR mapped_scope=?1 THEN 0 ELSE 1 END,
                  scope LIMIT 1",
        params![route, account, command.map(encode_json).transpose()?],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
    .map_err(sql_error!())
}

pub(super) fn task_probe_scope_on(connection: &Connection, op: &str) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT scope FROM provider_holds WHERE task_probe_op=?1",
            [op],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

pub(super) fn refresh_unknown_task_probes_tx(
    tx: &Transaction<'_>,
    now: i64,
    after: &mut Option<String>,
) -> Result<Change<Vec<(i64, TaskTurnOutcome)>>> {
    let mut events = Vec::new();
    let mut recovered = Vec::new();
    let page = task_probes::readback(tx, after.as_deref().unwrap_or_default())?;
    // Advance past unresolved claims too. The next sweep revisits them.
    *after = page
        .last()
        .filter(|_| page.len() == PROVIDER_HOLD_RELEASE_BATCH)
        .map(|claim| claim.op.clone());
    for task_probes::Claim {
        hold,
        op,
        absent,
        uncertain,
        terminal,
    } in page
    {
        if let Some(turn) = terminal {
            recovered.push(turn);
            continue;
        }
        if absent {
            release_unsent_task_probe_tx(tx, &hold, &op, now)?;
            if let Some(retained) = get(tx, &hold)? {
                sync_hold_wait_tx(tx, &retained, None, now)?;
            }
            events.push(super::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_finished",
                "provider",
                None,
                None,
                json!({"scope":hold, "reason":"task_probe_unsent", "op_id":op}),
            )?);
            continue;
        }
        if uncertain
            && tx
                .execute(
                    "UPDATE provider_holds SET probe_outcome_unknown=1
             WHERE scope=?1 AND task_probe_op=?2 AND probe_outcome_unknown=0",
                    params![hold, op],
                )
                .map_err(sql_error!())?
                == 1
            && let Some(retained) = get(tx, &hold)?
        {
            sync_hold_wait_tx(tx, &retained, None, now)?;
        }
    }
    Ok(Change {
        value: recovered,
        events,
    })
}

pub(super) fn task_probe_policy(connection: &Connection) -> Result<core::api::ProbeDefinition> {
    if let Some(policy) = super::definitions::routes(connection)?
        .definition
        .and_then(|routes| routes.probe)
    {
        return Ok(policy);
    }
    serde_json::from_value(json!({})).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Default provider probe policy is invalid",
        )
    })
}

pub(super) fn task_probe_at(now: i64, failures: u32, policy: &core::api::ProbeDefinition) -> i64 {
    let multiplier = 1_u64.checked_shl(failures).unwrap_or(u64::MAX);
    let minutes = policy
        .probe_min
        .saturating_mul(multiplier)
        .min(policy.probe_max_min);
    now.saturating_add(i64::try_from(minutes.saturating_mul(60_000)).unwrap_or(i64::MAX))
}

#[derive(serde::Deserialize)]
pub(super) struct TaskTurnOutcome {
    pub(super) scope: core::CommandScope,
    runtime_id: String,
    current: bool,
    turn_id: String,
    outcome: core::TurnOutcome,
    origin: Option<String>,
    provider_restriction: Option<ProviderRestriction>,
    #[serde(default)]
    native_error: Option<TaskNativeError>,
}

impl TaskTurnOutcome {
    pub(super) fn successful_current_turn(&self) -> Option<(&str, &str)> {
        (self.current && self.outcome == core::TurnOutcome::Success)
            .then_some((&self.runtime_id, &self.turn_id))
    }
}

/// The bounded diagnostic the adapter attached to a failed native turn.
#[derive(serde::Deserialize)]
pub(super) struct TaskNativeError {
    #[serde(default)]
    pub(super) code: Option<String>,
    #[serde(default)]
    pub(super) message: Option<String>,
}

impl TaskTurnOutcome {
    pub(super) fn turn_id(&self) -> &str {
        &self.turn_id
    }

    /// Only the adapter's structured `cyber_policy` code qualifies; text never does.
    pub(super) fn cyber_policy_refusal(&self) -> Option<&TaskNativeError> {
        self.native_error.as_ref().filter(|error| {
            self.outcome == core::TurnOutcome::Failure
                && error.code.as_deref() == Some(core::CYBER_POLICY_REFUSAL)
        })
    }

    /// A provider policy refusal classifies the request, not the route. A
    /// cyber code recorded under the earlier `provider` origin is the same fact.
    fn provider_policy_refusal(&self) -> bool {
        self.outcome == core::TurnOutcome::Failure
            && (self.origin.as_deref() == Some(core::FailureOrigin::ProviderPolicy.as_str())
                || self.cyber_policy_refusal().is_some())
    }

    fn provider_restriction(&self) -> Option<&ProviderRestriction> {
        self.provider_restriction.as_ref().filter(|restriction| {
            self.origin.as_deref() == Some("provider") && restriction.validate().is_ok()
        })
    }

    fn local_failure(&self) -> bool {
        // A bare Harness origin also labels unmapped native errors.
        self.outcome == core::TurnOutcome::Failure
            && (self.origin.as_deref() == Some("local")
                || matches!(
                    self.origin.as_deref().and_then(core::FailureOrigin::parse),
                    Some(
                        core::FailureOrigin::Swarm
                            | core::FailureOrigin::HarnessContractMismatch
                            | core::FailureOrigin::Environment
                    )
                )
                || self
                    .native_error
                    .as_ref()
                    .and_then(|error| error.code.as_deref())
                    == Some("model_mismatch"))
    }

    fn breaker_failure(&self) -> bool {
        self.outcome == core::TurnOutcome::Failure
            && self.provider_restriction.is_none()
            && self.origin.as_deref() != Some("provider")
            && !self.provider_policy_refusal()
            && !self.local_failure()
    }
}

pub(super) enum TaskProviderTransition {
    Held {
        scope: String,
        attempts: Vec<core::CommandScope>,
    },
    AuxHeld {
        scope: core::CommandScope,
    },
    /// A per-request cyber-policy refusal of a current Task turn. It
    /// says nothing about the route's availability, so no Hold is written.
    CyberRefused {
        scope: core::CommandScope,
        auxiliary_route: Option<String>,
    },
    ProbeSucceeded,
}

// Item 2 admits these immutable facts from an authenticated Runtime. A start
// receipt only identifies the turn to read back. It supplies no outcome.
pub(super) fn read_task_turn_outcomes(
    connection: &Connection,
) -> Result<Vec<(i64, TaskTurnOutcome)>> {
    let after = connection
        .query_row(
            "SELECT seq FROM task_provider_cursor WHERE id=1",
            [],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(sql_error!())?
        .unwrap_or_default();
    let mut statement = connection
        .prepare_cached(
            "SELECT seq,data FROM events WHERE seq>?1 AND kind='turn.completed'
          AND source='runtime' AND task_id IS NOT NULL AND native_id IS NOT NULL
         ORDER BY seq LIMIT 128",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([after], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?;
    rows.map(|row| {
        let (seq, raw) = row.map_err(sql_error!())?;
        let outcome = serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Committed Task turn outcome is invalid",
            )
        })?;
        Ok((seq, outcome))
    })
    .collect()
}

pub(super) fn task_turn_start_receipt_pending(
    tx: &Transaction<'_>,
    turn: &TaskTurnOutcome,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_runtime_intents i
         JOIN task_attempt_custody c ON c.attempt_id=i.attempt_id
         JOIN tasks t ON t.id=i.task_id
         WHERE i.op_id=?1 AND c.turn_start_state='sending' AND c.turn_id IS NULL
           AND t.current_attempt_id=i.attempt_id AND t.rev=?2
           AND c.process_identity_json IS NOT NULL AND c.stop_proof_json IS NULL)",
        params![turn.runtime_id, turn.scope.rev],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

struct TaskHoldEvidence<'a> {
    kind: ProviderRestrictionKind,
    restriction: Option<&'a ProviderRestriction>,
    terminal_seq: Option<i64>,
}

fn record_task_hold_tx(
    tx: &Transaction<'_>,
    scope: &str,
    route: &core::AcceptedRouteBinding,
    evidence: TaskHoldEvidence<'_>,
    policy: &core::api::ProbeDefinition,
    now: i64,
) -> Result<Option<core::Event>> {
    let TaskHoldEvidence {
        kind,
        restriction,
        terminal_seq,
    } = evidence;
    let source = ProviderHoldSource {
        harness: route.harness.clone(),
        code: restriction.and_then(|restriction| restriction.code.clone()),
        http_status: restriction.and_then(|restriction| restriction.http_status),
        model_mismatch: None,
        quota_model: None,
    };
    let until = restriction
        .and_then(|restriction| restriction.retry_after)
        .filter(|at| {
            matches!(
                kind,
                ProviderRestrictionKind::RateLimit
                    | ProviderRestrictionKind::Quota
                    | ProviderRestrictionKind::Outage
            ) && *at > now
                && *at <= now.saturating_add(core::MAX_PROVIDER_RESET_HORIZON_MS)
        });
    let next = (until.is_none() && !is_permanent(kind)).then(|| task_probe_at(now, 0, policy));
    let write_at: i64 = tx
        .query_row(
            "SELECT MAX(?2,COALESCE((SELECT updated_at+1 FROM provider_holds WHERE scope=?1),?2))",
            params![scope, now],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let retained: Option<(String, Option<i64>, Option<i64>, i64)> = tx
        .query_row(
            "INSERT INTO provider_holds(scope,kind,retry_after,state,updated_at,held_since,
             next_probe_at,source,task_only)
         VALUES (?1,?2,?3,'held',?4,?4,?5,?6,1)
         ON CONFLICT(scope) DO UPDATE SET
              kind=CASE WHEN excluded.kind IN ('auth','model_removed')
                              OR excluded.retry_after IS NOT NULL THEN excluded.kind
                       ELSE provider_holds.kind END,
             retry_after=CASE WHEN excluded.kind IN ('auth','model_removed') THEN NULL
                ELSE COALESCE(MAX(provider_holds.retry_after,excluded.retry_after),
                              provider_holds.retry_after,excluded.retry_after) END,
             updated_at=excluded.updated_at,
             next_probe_at=CASE WHEN provider_holds.task_probe_op IS NULL
                                  AND provider_holds.probe_command IS NULL
                                THEN excluded.next_probe_at ELSE NULL END,
              source=CASE WHEN excluded.kind IN ('auth','model_removed')
                                OR excluded.retry_after IS NOT NULL THEN excluded.source
                         ELSE provider_holds.source END
          WHERE (provider_holds.kind='auth' AND excluded.kind='auth')
             OR (provider_holds.kind NOT IN ('auth','model_removed','model_mismatch')
                 AND (excluded.kind IN ('auth','model_removed')
                      OR ((provider_holds.probe_command IS NOT NULL
                           OR provider_holds.task_probe_op IS NOT NULL)
                          AND excluded.kind IN ('rate_limit','quota','outage','breaker'))))
         RETURNING kind,retry_after,next_probe_at,held_since",
            params![
                scope,
                kind.as_str(),
                until,
                write_at,
                next,
                encode_json(&source)?,
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((retained_kind, retry_after, next_probe_at, held_since)) = retained else {
        return Ok(None);
    };
    // Task Holds are staged before the replacement controller evaluates the
    // fallback chain. Publish the Owner wait only after every eligible route
    // has been exhausted, so an available route never creates a false stop.
    super::insert_daemon_event(tx, now, "provider.hold_updated", "provider", None, None, json!({
        "scope":scope,"kind":retained_kind,"source":source,"retry_after":retry_after,"next_probe_at":next_probe_at,
        "held_since":held_since,"task_route":true,"task_terminal_seq":terminal_seq,
    })).map(Some)
}

pub(super) fn record_task_launch_hold_tx(
    tx: &Transaction<'_>,
    route: &core::AcceptedRouteBinding,
    kind: ProviderRestrictionKind,
    now: i64,
) -> Result<Change<String>> {
    let mut scope = route.scope()?;
    if !matches!(
        kind,
        ProviderRestrictionKind::Auth | ProviderRestrictionKind::ModelRemoved
    ) && let Some((blocking, _)) = task_route_hold_on(tx, route, None)?
        && blocking != scope
    {
        let probing_exact_route: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_holds
                           WHERE scope=?1 AND mapped_scope=?2 AND probe_command IS NOT NULL)",
                params![blocking, scope],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !probing_exact_route {
            return Ok(Change {
                value: blocking,
                events: Vec::new(),
            });
        }
        scope = blocking;
    }
    let restriction = ProviderRestriction {
        kind,
        retry_after: None,
        code: Some(kind.as_str().to_owned()),
        http_status: None,
    };
    let policy = task_probe_policy(tx)?;
    let evidence = TaskHoldEvidence {
        kind,
        restriction: Some(&restriction),
        terminal_seq: None,
    };
    let event = record_task_hold_tx(tx, &scope, route, evidence, &policy, now)?;
    Ok(Change {
        value: scope,
        events: event.into_iter().collect(),
    })
}

fn settle_task_provider_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    outcome: &TaskTurnOutcome,
    policy: &core::api::ProbeDefinition,
    now: i64,
) -> Result<Change<Option<TaskProviderTransition>>> {
    let binding = &outcome.runtime_id;
    let mut events = Vec::new();
    if outcome.outcome == core::TurnOutcome::Unknown {
        tx.execute(
            "UPDATE provider_holds SET probe_outcome_unknown=1
             WHERE scope=?1 AND task_probe_op=?2
               AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)",
            params![hold, binding],
        )
        .map_err(sql_error!())?;
        return Ok(Change {
            value: None,
            events,
        });
    }
    if outcome.outcome == core::TurnOutcome::Interrupted {
        // An interrupted trial proves neither recovery nor a new restriction.
        // Release the reservation, retain the Hold and update its retry deadline.
        return Ok(Change {
            value: Some(TaskProviderTransition::Held {
                scope: hold.to_owned(),
                attempts: vec![outcome.scope.clone()],
            }),
            events: vec![reschedule_task_probe_tx(
                tx,
                hold,
                &outcome.scope,
                false,
                policy,
                now,
            )?],
        });
    }
    if outcome.provider_policy_refusal() {
        // A policy check can reject before quota or model service is
        // evaluated, so the refusal says nothing about the held restriction:
        // release the exact probe claim without rescheduling and route this
        // request to its cyber fallback. The remaining Hold stays paused
        // (no probe scheduled); keep it actionable through its scoped Owner
        // wait instead of leaving it silent with next_probe_at NULL.
        tx.execute(
            "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0
             WHERE scope=?1 AND task_probe_op=?2",
            params![hold, binding],
        )
        .map_err(sql_error!())?;
        if let Some(provider_hold) = get(tx, hold)? {
            sync_hold_wait_tx(tx, &provider_hold, None, now)?;
        }
        return Ok(Change {
            value: outcome
                .cyber_policy_refusal()
                .map(|_| TaskProviderTransition::CyberRefused {
                    scope: outcome.scope.clone(),
                    auxiliary_route: None,
                }),
            events,
        });
    }
    let lifted = outcome.outcome == core::TurnOutcome::Success
        && outcome.provider_restriction.is_none()
        && tx
            .execute(
                "DELETE FROM provider_holds
         WHERE scope=?1 AND task_probe_op=?2
           AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)",
                params![hold, binding],
            )
            .map_err(sql_error!())?
            == 1;
    if lifted {
        close_hold_wait_tx(tx, hold, now)?;
        tx.execute("DELETE FROM provider_route_streaks WHERE scope=?1", [hold])
            .map_err(sql_error!())?;
        events.push(super::insert_daemon_event(
            tx,
            now,
            "provider.hold_cleared",
            "provider",
            None,
            None,
            json!({"scope":hold,"reason":"task_probe_succeeded","probe":outcome.scope}),
        )?);
    } else {
        let auth = outcome
            .provider_restriction
            .as_ref()
            .is_some_and(|restriction| {
                outcome.origin.as_deref() == Some("provider")
                    && restriction.kind == ProviderRestrictionKind::Auth
            });
        events.push(reschedule_task_probe_tx(
            tx,
            hold,
            &outcome.scope,
            auth,
            policy,
            now,
        )?);
    }
    let transition = if lifted {
        TaskProviderTransition::ProbeSucceeded
    } else {
        TaskProviderTransition::Held {
            scope: hold.to_owned(),
            attempts: vec![outcome.scope.clone()],
        }
    };
    Ok(Change {
        value: Some(transition),
        events,
    })
}

pub(super) fn release_unsent_task_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    op: &str,
    now: i64,
) -> Result<()> {
    tx.execute(
        "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0,
                task_only=CASE WHEN probe_profile IS NOT NULL THEN 0 ELSE task_only END,
                next_probe_at=CASE WHEN retry_after IS NULL AND
                        (kind IN ('quota','rate_limit','outage','breaker')
                         OR (kind='auth' AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)))
                        THEN ?3 END,
                updated_at=CASE WHEN updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)
                                THEN ?3 ELSE updated_at END
         WHERE scope=?1 AND task_probe_op=?2",
        params![hold, op, now],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn settle_absent_task_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    scope: &core::CommandScope,
    now: i64,
) -> Result<core::Event> {
    reschedule_task_probe_tx(tx, hold, scope, false, &task_probe_policy(tx)?, now)
}

fn reschedule_task_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    scope: &core::CommandScope,
    auth: bool,
    policy: &core::api::ProbeDefinition,
    now: i64,
) -> Result<core::Event> {
    let attempts: u32 = tx
        .query_row(
            "SELECT probe_attempts FROM provider_holds WHERE scope=?1 AND task_probe_op=?2",
            params![hold, &scope.op_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let attempts = attempts.saturating_add(1);
    let next = (!auth).then(|| task_probe_at(now, attempts, policy));
    let claim_is_current: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM provider_holds
         WHERE scope=?1 AND task_probe_op=?2
           AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2))",
            params![hold, &scope.op_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !claim_is_current {
        // The receipt belongs to the old claim; release only that claim and
        // leave newer restriction evidence untouched.
        tx.execute(
            "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0,
                    task_only=CASE WHEN probe_profile IS NOT NULL THEN 0 ELSE task_only END,
                    next_probe_at=CASE WHEN retry_after IS NULL
                                         AND kind IN ('quota','rate_limit','outage','breaker')
                                       THEN ?3 ELSE next_probe_at END
             WHERE scope=?1 AND task_probe_op=?2",
            params![hold, &scope.op_id, next_automatic_probe_at(now, 0),],
        )
        .map_err(sql_error!())?;
        if let Some(retained) = get(tx, hold)? {
            sync_hold_wait_tx(tx, &retained, None, now)?;
        }
        return super::insert_daemon_event(
            tx,
            now,
            "provider.hold_probe_finished",
            "provider",
            None,
            None,
            json!({"scope":hold,"reason":"superseded_evidence","probe":scope}),
        );
    }
    tx.execute(
        "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0,
                kind=CASE WHEN ?5 THEN 'auth' ELSE kind END,
                next_probe_at=CASE WHEN retry_after IS NULL THEN ?3 END,
                probe_attempts=?6,updated_at=?4,
                task_only=CASE WHEN probe_profile IS NOT NULL THEN 0 ELSE task_only END
             WHERE scope=?1 AND task_probe_op=?2
               AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)",
        params![hold, &scope.op_id, next, now, auth, attempts],
    )
    .map_err(sql_error!())?;
    if let Some(provider_hold) = get(tx, hold)?
        && super::coordination::owner_wait_delivery_on(tx, &format!("hold:{hold}"))?.is_some()
    {
        sync_hold_wait_tx(tx, &provider_hold, None, now)?;
    }
    super::insert_daemon_event(
        tx,
        now,
        "provider.hold_probe_finished",
        "provider",
        None,
        None,
        json!({"scope":hold,"reason":"task_probe_failed","next_probe_at":next,"probe":scope}),
    )
}

pub(super) fn apply_task_turn_outcome_tx(
    tx: &Transaction<'_>,
    seq: i64,
    outcome: &TaskTurnOutcome,
    policy: &core::api::ProbeDefinition,
    now: i64,
) -> Result<Change<Option<TaskProviderTransition>>> {
    let scope = &outcome.scope;
    let route: Option<(String, bool, bool, i64, Option<i64>)> = tx.query_row(
        "SELECT a.route_binding_json,
           t.status='running' AND a.role='executor' AND t.rev=?6 AND t.gen=i.gen
             AND t.current_attempt_id IS i.attempt_id AND a.authorized_rev=t.rev,
           a.role IN ('manager','reviewer','analyst') AND t.rev=?6 AND t.gen=i.gen
             AND t.current_attempt_id IS i.attempt_id AND a.authorized_rev=t.rev
             AND a.status='running' AND (
               (a.role='manager' AND t.status='held' AND t.held_reason='children')
               OR (a.role='reviewer' AND t.status='review')
               OR (a.role='analyst' AND t.status='held' AND t.held_reason='analysis')),
           i.created_at,
           (SELECT MIN(e.seq) FROM events e WHERE e.task_id=i.task_id AND e.task_gen=i.gen
            AND e.attempt_id=i.attempt_id AND e.runtime_id=i.op_id AND e.source='runtime'
            AND e.kind='turn.started' AND e.current=1 AND e.native_id IS NOT NULL
            AND json_extract(e.data,'$.turn_id')=?5)
         FROM task_runtime_intents i
         JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
         JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
         JOIN tasks t ON t.id=i.task_id
         WHERE i.op_id=?1 AND i.task_id=?2 AND i.gen=?3 AND i.attempt_id=?4 AND i.kind='start'
           AND ((c.turn_id=?5 AND c.turn_start_state='applied')
             OR (c.turn_id IS NULL AND c.turn_start_state='unknown' AND ?7=i.op_id
               AND EXISTS(SELECT 1 FROM provider_holds WHERE task_probe_op=i.op_id)))",
        params![outcome.runtime_id, scope.task, scope.r#gen, scope.attempt_id,
            outcome.turn_id, scope.rev, scope.op_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
    ).optional().map_err(sql_error!())?;
    let Some((route, current, auxiliary, started_at, start_seq)) = route else {
        return Ok(Change {
            value: None,
            events: Vec::new(),
        });
    };
    let route = decode_task_route(&route)?;
    let route_scope = route.scope()?;
    let trial: Option<String> = tx
        .query_row(
            "SELECT scope FROM provider_holds WHERE task_probe_op=?1 AND task_probe_op=?2",
            params![outcome.runtime_id, outcome.scope.op_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    if let Some(held) = trial {
        return settle_task_provider_probe_tx(tx, &held, outcome, policy, now);
    }
    if !outcome.current || !(current || auxiliary) {
        return Ok(Change {
            value: None,
            events: Vec::new(),
        });
    }
    if outcome.outcome == core::TurnOutcome::Success
        && outcome.provider_restriction.is_none()
        && let Some(start_seq) = start_seq
    {
        let events =
            clear_hold_after_route_success(tx, &route_scope, started_at, start_seq, seq, now)?;
        if !events.is_empty() {
            return Ok(Change {
                value: None,
                events,
            });
        }
    }
    if outcome.provider_policy_refusal() {
        // Never an outage, Hold or breaker failure: other Tasks on this route
        // stay unaffected. Auxiliary roles keep their ordinary failed-turn
        // path; only an executor cyber refusal continues on a fallback.
        return Ok(Change {
            value: outcome
                .cyber_policy_refusal()
                .map(|_| TaskProviderTransition::CyberRefused {
                    scope: scope.clone(),
                    auxiliary_route: auxiliary.then_some(route.route_id),
                }),
            events: Vec::new(),
        });
    }
    if outcome.local_failure() {
        return Ok(Change {
            value: None,
            events: Vec::new(),
        });
    }
    let restriction = outcome.provider_restriction();
    let kind = if outcome.outcome == core::TurnOutcome::Failure
        && outcome.origin.as_deref() == Some("provider")
        && restriction.is_none()
    {
        // An ambiguous failure neither trips nor resets the route breaker.
        ProviderRestrictionKind::inferred_outage(
            outcome
                .native_error
                .as_ref()
                .and_then(|error| error.code.as_deref()),
        )
    } else if outcome.breaker_failure() {
        let count: i64 = tx
            .query_row(
                "INSERT INTO provider_route_streaks(scope,failed_turns) VALUES (?1,1)
             ON CONFLICT(scope) DO UPDATE SET failed_turns=MIN(failed_turns+1,?2)
             RETURNING failed_turns",
                params![
                    route_scope,
                    i64::try_from(policy.breaker_turns).unwrap_or(i64::MAX)
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        (u64::try_from(count).unwrap_or_default() >= policy.breaker_turns)
            .then_some(ProviderRestrictionKind::Breaker)
    } else {
        tx.execute(
            "DELETE FROM provider_route_streaks WHERE scope=?1",
            [&route_scope],
        )
        .map_err(sql_error!())?;
        restriction.map(|restriction| restriction.kind)
    };
    let Some(kind) = kind else {
        return Ok(Change {
            value: None,
            events: Vec::new(),
        });
    };
    let evidence = TaskHoldEvidence {
        kind,
        restriction,
        terminal_seq: Some(seq),
    };
    let event = record_task_hold_tx(tx, &route_scope, &route, evidence, policy, now)?;
    let mut attempts = vec![scope.clone()];
    if kind == ProviderRestrictionKind::Breaker && event.is_some() {
        attempts.extend(failed_task_turns_on_route(
            tx,
            &route,
            &route_scope,
            seq,
            &scope.task,
        )?);
    }
    let transition = if auxiliary {
        TaskProviderTransition::AuxHeld {
            scope: scope.clone(),
        }
    } else {
        TaskProviderTransition::Held {
            scope: route_scope,
            attempts,
        }
    };
    Ok(Change {
        value: Some(transition),
        events: event.into_iter().collect(),
    })
}

pub(super) fn activate_task_provider_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<Vec<core::Event>> {
    let projection: Option<(String, String)> = tx
        .query_row(
            "SELECT t.provider_wait_scope,a.route_binding_json
             FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND t.status='held' AND t.held_reason='provider'
               AND t.provider_wait_scope IS NOT NULL",
            [task],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((scope, route)) = projection else {
        return Ok(Vec::new());
    };
    let Some(hold) = get(tx, &scope)? else {
        return Ok(Vec::new());
    };
    let route = decode_task_route(&route)?;
    sync_hold_wait_tx(tx, &hold, Some(&route), now)?;
    Ok(Vec::new())
}

pub(super) fn activate_task_manager_provider_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<bool> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT a.route_binding_json FROM tasks t JOIN task_attempts a
           ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
         WHERE t.id=?1 AND a.role='manager'",
            [task],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(raw) = raw else {
        return Ok(false);
    };
    let route = decode_task_route(&raw)?;
    let Some((scope, _)) = task_route_hold_on(tx, &route, None)? else {
        return Ok(false);
    };
    let Some(hold) = get(tx, &scope)? else {
        return Ok(false);
    };
    sync_hold_wait_tx(tx, &hold, Some(&route), now)?;
    Ok(true)
}

pub(super) fn activate_task_route_hold_wait_tx(
    tx: &Transaction<'_>,
    scope: &str,
    now: i64,
) -> Result<()> {
    if let Some(hold) = get(tx, scope)? {
        sync_hold_wait_tx(tx, &hold, None, now)?;
    }
    Ok(())
}

impl Store {
    /// Atomically claim a notice if mail is pending and all gates allow a wake.
    /// A qualifying reply or completion skips only the presentation cooldown.
    pub fn notice_claim(
        &mut self,
        recipient: &str,
        notice_command: &str,
        now: i64,
    ) -> Result<Option<NoticeClaim>> {
        self.ensure_writer_healthy()?;
        let result = self.notice_claim_inner(recipient, notice_command, now, |tx, agent| {
            match require_unheld_tx(tx, agent) {
                Ok(()) => Ok(false),
                Err(error) if error.code == ErrorCode::ProviderHeld => Ok(true),
                Err(error) => Err(error),
            }
        });
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn activate_task_manager_provider_wait(&mut self, task: &str, now: i64) -> Result<bool> {
        self.task_write(|tx| activate_task_manager_provider_wait_tx(tx, task, now))
    }
}

fn decode_task_route(raw: &str) -> Result<core::AcceptedRouteBinding> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task Attempt route binding is invalid",
        )
    })
}

// Earlier failures can belong to other live Tasks. Park only Attempts whose
// current, applied turn has already failed on this exact route.
fn failed_task_turns_on_route(
    tx: &Transaction<'_>,
    route: &core::AcceptedRouteBinding,
    route_scope: &str,
    seq: i64,
    triggering_task: &str,
) -> Result<Vec<core::CommandScope>> {
    let mut statement = tx
        .prepare_cached(
            "SELECT json_extract(e.data,'$.scope'),a.route_binding_json
             FROM tasks t
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
                AND a.attempt_id=t.current_attempt_id AND a.authorized_rev=t.rev
             JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
             JOIN events e ON e.seq=(
                SELECT terminal.seq FROM events terminal INDEXED BY events_task_runtime_native
                JOIN task_runtime_intents i ON i.op_id=terminal.runtime_id AND i.kind='start'
                  AND i.task_id=t.id AND i.gen=t.gen AND i.attempt_id=a.attempt_id
                WHERE terminal.task_id=t.id AND terminal.task_gen=t.gen
                  AND terminal.attempt_id=a.attempt_id AND terminal.task_rev=t.rev
                  AND terminal.kind='turn.completed' AND terminal.source='runtime'
                  AND terminal.native_id IS NOT NULL AND terminal.current=1 AND terminal.seq<=?2
                  AND json_extract(terminal.data,'$.turn_id')=c.turn_id
                ORDER BY terminal.seq DESC LIMIT 1
             )
             WHERE t.id<>?3 AND t.status='running' AND a.status='running'
               AND c.turn_start_state='applied'
               AND json_extract(a.route_binding_json,'$.route_id')=?1
               AND json_extract(e.data,'$.outcome')='failure'
               AND (json_extract(e.data,'$.origin') IS NULL
                 OR json_extract(e.data,'$.origin') NOT IN
                   ('swarm','harness_contract_mismatch','environment','local','provider_policy'))
               AND COALESCE(json_extract(e.data,'$.native_error.code'), '')
                   NOT IN ('model_mismatch','cyber_policy')
             ORDER BY t.id",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![route.route_id, seq, triggering_task], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?;
    let mut attempts = Vec::new();
    for row in rows {
        let (scope, binding) = row.map_err(sql_error!())?;
        let binding = decode_task_route(&binding)?;
        if binding.scope()? == route_scope {
            attempts.push(serde_json::from_str(&scope).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Committed Task turn scope is invalid",
                )
            })?);
        }
    }
    Ok(attempts)
}

pub(super) fn record_task_provider_cursor_tx(tx: &Transaction<'_>, seq: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO task_provider_cursor(id,seq) VALUES (1,?1)
         ON CONFLICT(id) DO UPDATE SET seq=excluded.seq",
        [seq],
    )
    .map_err(sql_error!())?;
    Ok(())
}

/// Project only the route evidenced by the refusal that established the
/// uninterrupted legacy Hold. The old scope still fences any admitted probe.
pub(super) fn migrate_route_holds_tx(
    tx: &Transaction<'_>,
    revision: i64,
    routes: &core::api::RoutesDefinition,
) -> Result<()> {
    let mut rows = tx
        .prepare(
            "SELECT h.scope, h.probe_command, e.agent, e.generation
         FROM provider_holds h JOIN events e ON e.seq = (
             SELECT MAX(event.seq) FROM events event
             WHERE event.kind = 'provider.hold_updated'
               AND json_extract(event.data, '$.scope') = h.scope
               AND json_extract(event.data, '$.held_since') = h.held_since
               AND json_type(event.data, '$.turn_id') = 'text'
         )
            WHERE h.scope LIKE 'profile:%' OR h.scope LIKE 'account:%'
               OR h.scope LIKE 'model:%'",
        )
        .map_err(sql_error!())?;
    let attributed = rows
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<i64>>(3)?,
            ))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    for (scope, probe, agent, generation) in attributed {
        let Some(agent) = agent
            .map(|id| load_agent_by_num(tx, id))
            .transpose()?
            .flatten()
        else {
            continue;
        };
        if generation != Some(agent.generation) {
            continue;
        }
        let model_hold = scope.starts_with("model:");
        let original = if model_hold {
            core::model_hold_scope(&agent.profile)
        } else {
            let Ok(attributed) = core::frozen_provider_scope(&agent) else {
                // Legacy snapshots can contain an unusable account key. Keep
                // the original Hold available for exact Owner correction.
                continue;
            };
            attributed
        };
        if scope != original
            && !original
                .strip_suffix(&format!(".{}", agent.harness))
                .is_some_and(|attributed| attributed == scope)
        {
            continue;
        }
        let Ok(binding) = super::definitions::resolve_route(tx, revision, routes, &agent) else {
            continue;
        };
        let mapped = if model_hold {
            model_route_scope(&binding)?
        } else {
            binding.scope()?
        };
        // Auth login and live probes retain exact references to the old key.
        // A projected row still represents one Hold and keeps those receipts.
        let hold = get(tx, &scope)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "migration Hold disappeared"))?;
        let move_row = probe.is_none()
            && hold.kind != ProviderRestrictionKind::Auth
            && !hold.uses_passive_quota_readback()
            && get(tx, &mapped)?.is_none();
        if move_row {
            tx.execute(
                "UPDATE provider_holds SET scope = ?1 WHERE scope = ?2",
                params![mapped, scope],
            )
            .map_err(sql_error!())?;
        } else {
            tx.execute(
                "UPDATE provider_holds SET mapped_scope = ?1 WHERE scope = ?2",
                params![mapped, scope],
            )
            .map_err(sql_error!())?;
        }
    }
    Ok(())
}

fn route_binding(
    connection: &Connection,
    agent: &Agent,
) -> Result<Option<core::AcceptedRouteBinding>> {
    if let Some(binding) = super::definitions::frozen_binding(agent)? {
        return Ok(Some(binding));
    }
    let accepted = super::definitions::routes(connection)?;
    let Some(routes) = accepted.definition else {
        return Ok(None);
    };
    match super::definitions::resolve_route(connection, accepted.routes_rev, &routes, agent) {
        Ok(binding) => Ok(Some(binding)),
        Err(error) if error.code == ErrorCode::ProfileError => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn applicable_holds(
    connection: &Connection,
    agent: &Agent,
) -> Result<BTreeMap<String, ProviderHold>> {
    let mut holds = get_many(connection, &applicable_scopes(connection, agent)?)?;
    holds.retain(|_, hold| hold_applies_to_harness(hold, &agent.harness));
    Ok(holds)
}

fn hold_applies_to_harness(hold: &ProviderHold, harness: &str) -> bool {
    // Only an explicitly shared Account carries authority across harnesses.
    hold.scope.starts_with("account-id:")
        || hold
            .source
            .as_ref()
            .is_none_or(|source| source.harness == harness)
}

pub(super) fn handoff_provider_holds(
    connection: &Connection,
    agent: &Agent,
) -> Result<Vec<ProviderHold>> {
    let mut scopes = applicable_scopes(connection, agent)?;
    if let Some(account) = agent
        .profile_snapshot
        .get("account")
        .and_then(Value::as_str)
    {
        let legacy = format!("account:{account}.{}", agent.harness);
        let unmapped = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_holds
                               WHERE scope = ?1 AND mapped_scope IS NULL)",
                [&legacy],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?;
        if unmapped {
            scopes.push(legacy);
        }
    }
    Ok(get_many(connection, &scopes)?
        .into_values()
        .filter(|hold| {
            HANDOFF_HOLD_KINDS.contains(&hold.kind) && hold_applies_to_harness(hold, &agent.harness)
        })
        .collect())
}

pub(super) fn applicable_scopes(connection: &Connection, agent: &Agent) -> Result<Vec<String>> {
    if let Some(binding) = route_binding(connection, agent)? {
        let mut scopes = vec![
            core::AcceptedRouteBinding::account_scope(&binding.account_id),
            binding.scope()?,
        ];
        if let Some(alias) =
            super::definitions::current_agent_route_alias(connection, agent, &binding)?
        {
            scopes.push(alias.scope()?);
        }
        Ok(scopes)
    } else {
        Ok(vec![format!("profile:{}", agent.profile)])
    }
}

fn model_route_scope(binding: &core::AcceptedRouteBinding) -> Result<String> {
    let scope = binding.scope()?;
    Ok(core::model_hold_scope(scope.trim_start_matches("route:")))
}

pub(super) fn model_scope(connection: &Connection, agent: &Agent) -> Result<String> {
    match route_binding(connection, agent)? {
        Some(binding) => model_route_scope(&binding),
        None => Ok(core::model_hold_scope(&agent.profile)),
    }
}

fn probe_hold(connection: &Connection, command: &str) -> Result<Option<ProviderHold>> {
    let scope: Option<String> = connection
        .query_row(
            "SELECT scope FROM provider_holds WHERE probe_command = ?1 AND state = 'probing'",
            [command],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    match scope {
        Some(scope) => get(connection, &scope),
        None => Ok(None),
    }
}

pub(super) fn migrate_legacy_holds(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "UPDATE provider_holds
         SET retry_after = NULL,
             next_probe_at = CASE WHEN kind IN ('rate_limit', 'quota') AND state = 'held'
                  AND probe_outcome_unknown = 0 AND automatic_probes < ?1
                  THEN updated_at + CASE probe_attempts WHEN 0 THEN ?2 WHEN 1 THEN ?3 ELSE ?4 END END
         WHERE retry_after - updated_at > ?5",
        params![
            core::MAX_AUTOMATIC_PROVIDER_PROBES,
            AUTOMATIC_PROBE_BACKOFF_MS[0],
            AUTOMATIC_PROBE_BACKOFF_MS[1],
            AUTOMATIC_PROBE_BACKOFF_MS[2],
            core::MAX_PROVIDER_RESET_HORIZON_MS,
        ],
    )
    .map_err(sql_error!())?;
    // Only the last refusal on the same uninterrupted hold can attribute a
    // legacy account scope. A probe on the old shared scope may belong to a
    // different harness. Preserve that uncertainty without transferring its claim.
    tx.execute_batch(
        "WITH last_refusals AS (
            SELECT json_extract(data, '$.scope') AS scope, MAX(seq) AS seq
            FROM events
            WHERE kind = 'provider.hold_updated' AND json_type(data, '$.turn_id') = 'text'
              AND json_extract(data, '$.scope') LIKE 'account:%'
            GROUP BY 1
         ), attributable AS (
            SELECT hold.scope, hold.scope || '.' || producer.harness AS new_scope,
                   producer.harness,
                   hold.probe_command IS NOT NULL AND probe_owner.id IS NULL AS foreign_probe
            FROM provider_holds hold
            JOIN last_refusals refusal ON refusal.scope = hold.scope
            JOIN events event ON event.seq = refusal.seq
            JOIN agents producer ON producer.id = event.agent AND producer.generation = event.generation
            LEFT JOIN commands probe ON probe.id = hold.probe_command
            LEFT JOIN agents probe_owner ON probe_owner.id = probe.target
              AND probe_owner.generation = probe.generation AND probe_owner.harness = producer.harness
              AND json_extract(probe_owner.profile_snapshot, '$.account') = substr(hold.scope, 9)
            WHERE json_extract(event.data, '$.held_since') = hold.held_since
              AND json_extract(producer.profile_snapshot, '$.account') = substr(hold.scope, 9)
         )
         UPDATE provider_holds AS hold
         SET scope = attributable.new_scope,
             source = json_object('harness', attributable.harness),
             probe_command = CASE WHEN attributable.foreign_probe THEN NULL ELSE hold.probe_command END,
             state = CASE WHEN attributable.foreign_probe THEN 'held' ELSE hold.state END,
             probe_outcome_unknown = MAX(hold.probe_outcome_unknown, attributable.foreign_probe)
         FROM attributable WHERE hold.scope = attributable.scope;

         UPDATE provider_holds SET next_probe_at = NULL
         WHERE scope LIKE 'account:%' AND instr(substr(scope, 9), '.') = 0;",
    )
    .map_err(sql_error!())?;
    Ok(())
}

impl Store {
    /// Bind the final owner notice to the live hold in the same transaction
    /// that admits its ordinary local notify command.
    pub fn admit_provider_attention_notices(
        &mut self,
        now: i64,
        policy: &core::SecretPolicy,
    ) -> Result<Vec<super::Admission>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let due = {
                let mut query = tx.prepare(
                    "SELECT scope, kind, probe_outcome_unknown FROM provider_holds
                     WHERE attention_notified = 0 AND state = 'held'
                       AND NOT EXISTS (
                         SELECT 1 FROM messages m WHERE m.recipient=0
                           AND m.thread='hold:' || provider_holds.scope
                           AND m.owner_wait_closed_at IS NULL
                       )
                       AND (probe_outcome_unknown = 1 OR (retry_after IS NULL AND automatic_probes >= ?1))
                     ORDER BY held_since, scope LIMIT 4",
                ).map_err(sql_error!())?;
                query
                    .query_map([core::MAX_AUTOMATIC_PROVIDER_PROBES], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, bool>(2)?,
                        ))
                    })
                    .map_err(sql_error!())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            let mut admitted = Vec::with_capacity(due.len());
            for (scope, kind, unknown) in due {
                let reason = if unknown {
                    "last probe is unresolved"
                } else {
                    "probe budget exhausted"
                };
                let mut request =
                    core::SubmitCommand::new(ulid::Ulid::generate().to_string(), "notify");
                let message = policy.redact_text(&format!(
                    "Provider {kind} hold for {} needs attention ({reason}).",
                    core::bound_chars(&scope, 256),
                ));
                request.args = json!({"title": "Provider attention", "message": message});
                let admission = super::admission::submit_tx(
                    &tx,
                    "owner",
                    request,
                    None,
                    now,
                    self.hierarchy_limits,
                    self.capacity_policy.as_deref(),
                )?;
                tx.execute(
                    "UPDATE provider_holds SET attention_notified = 1 WHERE scope = ?1",
                    [&scope],
                )
                .map_err(sql_error!())?;
                admitted.push(admission);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(admitted)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Return the Core-owned bounded page, ordered by the frozen provider scope.
    pub fn list_provider_holds(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<ProviderHoldsResponse> {
        list_page(&self.connection, after, limit)
    }

    /// Read all committed holds for the supplied exact scopes in one query.
    pub fn provider_holds_for_scopes(
        &self,
        scopes: &[String],
    ) -> Result<BTreeMap<String, ProviderHold>> {
        self.ensure_committed_reads()?;
        get_many(&self.connection, scopes)
    }

    pub fn model_mismatch_hold(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &Value,
    ) -> Result<Option<ProviderHold>> {
        self.ensure_committed_reads()?;
        let mut candidate = Agent::new("a1", "", harness, profile, 0);
        candidate.profile_snapshot = snapshot.clone();
        model_hold(&self.connection, &candidate)
    }

    /// Hydrate a target only when its frozen profile has a mismatch hold.
    pub fn model_hold_target(&self, id: &str, generation: Option<i64>) -> Result<Option<Agent>> {
        self.ensure_committed_reads()?;
        let id = parse_agent_id(id)?;
        if has_model_holds(&self.connection)?
            && let Some(agent) = load_agent_by_num(&self.connection, id)?
            && generation.is_none_or(|expected| expected == agent.generation)
            && !agent.observe_only
            && model_hold(&self.connection, &agent)?.is_some()
        {
            return Ok(Some(agent));
        }
        Ok(None)
    }

    /// Check for a held selector member before hydrating the authorized tree.
    /// Admission expands and checks the selector again in its transaction.
    pub fn model_hold_selector_targets(
        &self,
        principal: &str,
        selector: &str,
    ) -> Result<Vec<Agent>> {
        self.ensure_committed_reads()?;
        if !has_model_holds(&self.connection)? {
            return Ok(Vec::new());
        }
        let agents = super::hierarchy::snapshot_selector_members(
            &self.connection,
            principal,
            selector,
            self.hierarchy_limits,
        )?;
        let mut held = Vec::new();
        for agent in agents {
            if !agent.state.is_terminal()
                && !agent.observe_only
                && model_hold(&self.connection, &agent)?.is_some()
            {
                held.push(agent);
            }
        }
        Ok(held)
    }

    /// Refresh only the exact mismatch row read before checking the
    /// installed runtime and settings.
    pub fn clear_changed_model_hold(
        &mut self,
        expected: &ProviderHold,
        revision: &str,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let Some(mismatch) = expected
                .source
                .as_ref()
                .and_then(|source| source.model_mismatch.as_ref())
            else {
                return Ok(Vec::new());
            };
            // A hold observed without readable metadata gets one attempt
            // when a revision becomes available.
            if mismatch.revision.as_deref() == Some(revision) {
                return Ok(Vec::new());
            }
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if get(&tx, &expected.scope)?.as_ref() != Some(expected)
                || !admin::clear_hold_tx(&tx, &expected.scope, None)?
            {
                return Ok(Vec::new());
            }
            close_hold_wait_tx(&tx, &expected.scope, now)?;
            let event = super::insert_daemon_event(
                &tx,
                now,
                "provider.hold_cleared",
                "provider",
                None,
                None,
                json!({"scope": expected.scope, "reason": "model_route_changed"}),
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(vec![event])
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn provider_probe_attention(&self, limit: usize) -> Result<Vec<ProviderHold>> {
        self.ensure_committed_reads()?;
        admin::attention(&self.connection, limit)
    }

    /// Remove stale quota holds from a retired text-warning path. Only an
    /// uninterrupted, attributable hold with no outstanding or unresolved
    /// probe is eligible.
    pub fn clear_retired_text_quota_holds(
        &mut self,
        harness: &str,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let candidates = {
                let mut statement = tx
                    .prepare(
                        "SELECT scope, held_since, source FROM provider_holds
                         WHERE kind = 'quota' AND retry_after IS NULL
                           AND state = 'held' AND probe_command IS NULL
                           AND probe_outcome_unknown = 0
                         ORDER BY held_since, scope",
                    )
                    .map_err(sql_error!())?;
                let rows = statement
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, Option<String>>(2)?,
                        ))
                    })
                    .map_err(sql_error!())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };

            let mut events = Vec::new();
            for (scope, held_since, source) in candidates {
                if !is_retired_text_quota_hold_attribution(
                    &tx,
                    harness,
                    &scope,
                    held_since,
                    source.as_deref(),
                )? {
                    continue;
                }
                let changed = tx
                    .execute(
                        "DELETE FROM provider_holds
                         WHERE scope = ?1 AND held_since = ?2 AND source IS ?3
                           AND kind = 'quota' AND retry_after IS NULL
                           AND state = 'held' AND probe_command IS NULL
                           AND probe_outcome_unknown = 0",
                        params![scope, held_since, source],
                    )
                    .map_err(sql_error!())?;
                if changed == 1 {
                    close_hold_wait_tx(&tx, &scope, now)?;
                    events.push(super::insert_daemon_event(
                        &tx,
                        now,
                        "provider.hold_cleared",
                        "provider",
                        None,
                        None,
                        json!({
                            "scope": scope,
                            "harness": harness,
                            "kind": "quota",
                            "held_since": held_since,
                            "reason": "retired_text_quota_warning",
                        }),
                    )?);
                }
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Keyset page of ended maintenance Agents, independent of the hold
    /// result. Successful probes also need their scratch and session removed.
    pub fn ended_provider_probes(
        &self,
        after: i64,
        page_size: usize,
    ) -> Result<Vec<(i64, String)>> {
        self.ensure_committed_reads()?;
        let harnesses: Vec<_> = core::api::SUPPORTED_HARNESSES
            .iter()
            .copied()
            .filter(|harness| core::api::HarnessCapabilities::of(harness).provider_probe)
            .collect();
        let mut query = self
            .connection
            .prepare(
                "SELECT id FROM agents WHERE id > ?1 AND chat = 1 AND parent IS NULL
               AND observe_only = 0 AND project = ''
               AND harness IN (SELECT value FROM json_each(?2))
               AND state IN ('stopped','failed','lost')
               AND json_extract(profile_snapshot, '$._provider_probe') = 1
             ORDER BY id LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = query
            .query_map(
                params![after, encode_json(&json!(harnesses))?, page_size as i64],
                |row| row.get::<_, i64>(0),
            )
            .map_err(sql_error!())?;
        rows.map(|row| {
            row.map(|id| (id, super::format_agent_id(id)))
                .map_err(sql_error!())
        })
        .collect()
    }

    /// With custody closed, detach the exact interrupted maintenance
    /// claim. A missing terminal fact pauses automation; it is not success.
    pub fn reconcile_ended_provider_probe(
        &mut self,
        agent_id: &str,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let num = parse_agent_id(agent_id)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let Some(agent) = load_agent_by_num(&tx, num)? else {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    "provider probe Agent disappeared",
                ));
            };
            if !agent.is_automatic_provider_probe()
                || !matches!(
                    agent.state,
                    core::AgentState::Stopped | core::AgentState::Failed | core::AgentState::Lost
                )
                || agent.active_turn.is_some()
                || !agent.pending.is_empty()
            {
                return Err(Error::new(ErrorCode::Busy, "provider probe has not ended"));
            }
            if let Some(blocker) = super::agent_custody::custody_blocker_tx(&tx, num, false, None)?
            {
                let code = if blocker.unknown_artifact {
                    ErrorCode::ProviderProbeArtifactUnknown
                } else {
                    ErrorCode::Busy
                };
                return Err(Error::new(
                    code,
                    format!("provider probe cleanup blocked by {}", blocker.detail),
                ));
            }
            let linked: Option<(String, String, i64)> = tx.query_row(
                "SELECT c.id,c.state,c.generation FROM commands c JOIN commands p ON p.id=c.parent_command
                 WHERE c.target=?1 AND c.verb='send' AND c.probe=1 AND c.link_kind='send'
                   AND c.ordinal=0 AND p.target=c.target AND p.verb='launch'
                   AND json_type(p.args,'$._provider_probe')='text'",
                [num], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
            ).optional().map_err(sql_error!())?;
            let mut events = Vec::new();
            if let Some((id, state, generation)) = linked {
                if matches!(state.as_str(), "accepted" | "queued") {
                    super::cancel_pending_command_tx(
                        &tx,
                        num,
                        generation,
                        &id,
                        "provider_probe_agent_ended",
                        now,
                        &mut events,
                    )?;
                }
                if let Some(hold) = probe_hold(&tx, &id)? {
                    events.extend(pause_unknown_probe_tx(
                        &tx,
                        &hold.scope,
                        &id,
                        agent_id,
                        generation,
                        now,
                    )?);
                }
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Pause only the exact linked probe after its generation has ended and
    /// its native custody has drained, or after Owner-proven turn inactivity.
    /// A task-bearing Agent and its commands, turn and workspace stay intact.
    pub fn pause_unresolved_launch_probes(&mut self, now: i64) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self.connection.transaction().map_err(sql_error!())?;
            let candidates = {
                let mut statement = tx
                    .prepare(
                        "SELECT h.scope, c.id, c.target, c.generation
                     FROM provider_holds h
                     JOIN commands c ON c.id = h.probe_command
                     JOIN commands p ON p.id = c.parent_command AND p.target = c.target
                     JOIN agents a ON a.id = c.target
                     WHERE h.state = 'probing' AND c.verb = 'send' AND c.probe = 1
                       AND c.link_kind = 'send' AND c.ordinal = 0 AND c.generation = 1
                       AND p.verb = 'launch' AND p.generation = c.generation
                       AND json_type(p.args, '$._provider_probe') IS NULL
                       AND a.observe_only = 0
                       AND c.state IN ('dispatched','unknown','applied')
                       AND (
                           EXISTS (SELECT 1 FROM turns t WHERE t.agent = a.id
                             AND t.generation = c.generation AND t.turn_id = c.turn_id
                             AND t.state = 'completed' AND t.resolution_source = 'owner')
                           OR (
                               (a.generation > c.generation OR
                                (a.generation = c.generation AND a.active_turn IS NULL
                                 AND a.state IN ('stopped','failed','lost')))
                               AND NOT EXISTS (
                                   SELECT 1 FROM processes o WHERE o.state IN ('running','unknown')
                                   AND o.owner IN ('agent:a'||a.id||'#'||c.generation,
                                                   'workspace:a'||a.id||'#'||c.generation))
                               AND NOT EXISTS (
                                   SELECT 1 FROM source_state s WHERE s.agent = a.id
                                   AND s.generation = c.generation AND s.state = 'open'
                                   AND s.source NOT IN ('daemon','os','git','workspace_process'))
                           )
                       )
                     ORDER BY h.scope LIMIT 64",
                    )
                    .map_err(sql_error!())?;
                let rows = statement
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    })
                    .map_err(sql_error!())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            let mut events = Vec::with_capacity(candidates.len());
            for (scope, id, target, generation) in candidates {
                let agent = super::format_agent_id(target);
                events.extend(pause_unknown_probe_tx(
                    &tx, &scope, &id, &agent, generation, now,
                )?);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Clear known temporary restriction resets in one bounded writer transaction.
    /// Every released scope receives a durable provider event in that commit.
    pub fn release_expired_provider_holds(
        &mut self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let limit = limit.min(PROVIDER_HOLD_RELEASE_BATCH);
            if limit == 0 {
                return Ok(Vec::new());
            }
            let due = {
                let mut statement = self
                    .connection
                    .prepare(
                        "SELECT scope, kind, retry_after FROM provider_holds
                         WHERE state = 'held' AND kind IN ('rate_limit','quota','outage')
                           AND task_probe_op IS NULL AND probe_outcome_unknown=0
                           AND (mapped_scope IS NOT NULL OR NOT (
                              scope LIKE 'account:%' AND instr(substr(scope, 9), '.') = 0
                           ))
                           AND retry_after IS NOT NULL AND retry_after <= ?1
                         ORDER BY retry_after, scope LIMIT ?2",
                    )
                    .map_err(sql_error!())?;
                let rows = statement
                    .query_map(params![now, limit as i64], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    })
                    .map_err(sql_error!())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            if due.is_empty() {
                return Ok(Vec::new());
            }
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let mut events = Vec::with_capacity(due.len());
            for (scope, kind, retry_after) in due {
                let changed = tx
                    .execute(
                        "DELETE FROM provider_holds WHERE scope = ?1 AND state = 'held'
                           AND task_probe_op IS NULL AND probe_outcome_unknown=0
                           AND retry_after = ?2 AND retry_after <= ?3 AND kind=?4",
                        params![scope, retry_after, now, kind],
                    )
                    .map_err(sql_error!())?;
                if changed == 1 {
                    close_hold_wait_tx(&tx, &scope, now)?;
                    events.push(super::insert_daemon_event(
                        &tx,
                        now,
                        "provider.hold_cleared",
                        "provider",
                        None,
                        None,
                        json!({
                            "scope": scope,
                            "kind": kind,
                            "retry_after": retry_after,
                            "reason": "provider_reset_elapsed",
                        }),
                    )?);
                }
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn provider_hold_recovery(&self, now: i64) -> Result<Option<ProviderHoldRecovery>> {
        let _snapshot = self.begin_projection()?;
        let conn = &self.connection;
        let routes = recovery_route_version(conn)?;
        let mut retired = Vec::new();
        let mut probe_scopes = String::from("[]");
        if let Some((revision, _)) = routes
            && let Some(definition) = super::definitions::routes(conn)?.definition
        {
            retired = removed_route_holds(conn, revision, &definition)?;
            let probes = qualified_probe_routes(conn, revision, &definition)?;
            probe_scopes = encode_json(&probes.keys().collect::<Vec<_>>())?;
        }
        if retired.is_empty()
            && !db!(
                conn.query_row(&format!("SELECT EXISTS({RESTORABLE_OUTAGES})"), [], |row| {
                    row.get::<_, bool>(0)
                })
            )
            && orphaned_holds(conn, now, &probe_scopes)?.is_empty()
        {
            return Ok(None);
        }
        Ok(Some(ProviderHoldRecovery {
            routes,
            retired,
            probe_scopes,
        }))
    }

    /// Recheck Hold, Task and open-wait predicates after route projection.
    /// A concurrent route edit or qualification is picked up on the next sweep.
    pub fn prepare_provider_hold_recovery(
        &mut self,
        plan: &ProviderHoldRecovery,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.task_write(|tx| {
            if recovery_route_version(tx)? != plan.routes {
                return Ok(Vec::new());
            }
            let mut events = release_retired_holds_tx(tx, &plan.retired, now)?;
            let restored = {
                let mut statement = db!(tx.prepare_cached(&format!(
                    "UPDATE provider_holds SET next_probe_at=MAX(?1,updated_at+1)
                     WHERE scope IN ({RESTORABLE_OUTAGES}) RETURNING scope,next_probe_at",
                )));
                statement.query_map([now], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)))
                    .map_err(sql_error!())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            let orphaned = orphaned_holds(tx, now, &plan.probe_scopes)?;
            for (scope, next_probe_at) in restored {
                events.push(super::insert_daemon_event(
                    tx, now, "provider.hold_probe_scheduled", "provider", None, None,
                    json!({"scope":scope,"kind":"outage","next_probe_at":next_probe_at,"reason":"retained_outage"}),
                )?);
            }
            for (scope, missing_target) in orphaned {
                if let Some(hold) = get(tx, &scope)? {
                    if missing_target {
                        let mut wait = hold_owner_wait(&hold);
                        wait.reason = "probe_target_unavailable".to_owned();
                        wait.next_step = "No qualified standalone probe targets this Hold. An eligible Task can still trial the exact route.".to_owned();
                        wait.next_at_ms = None;
                        super::coordination::sync_owner_wait_tx(
                            tx, &format!("hold:{scope}"), Some(&wait), now,
                        )?;
                    } else {
                        sync_hold_wait_tx(tx, &hold, None, now)?;
                    }
                    events.push(super::insert_daemon_event(
                        tx, now, "provider.hold_recovery_needs_owner", "provider", None, None,
                        json!({"scope":scope,"kind":hold.kind,"reason":if missing_target {
                            "probe_target_unavailable"
                        } else { "no_eligible_task_or_isolated_probe" }}),
                    )?);
                }
            }
            Ok(events)
        })
    }

    pub fn due_provider_tasks(&self, now: i64) -> Result<Vec<(String, Option<String>)>> {
        self.ensure_committed_reads()?;
        let [now, ceiling, cutoff] = probe_times(now);
        let mut stmt = db!(self.connection.prepare_cached(&format!(
            "SELECT t.id,h.scope {} ORDER BY h.next_probe_at,t.updated_at,t.id",
            recoverable_provider_tasks()
        )));
        let rows = db!(stmt.query_map(
            params![now, ceiling, cutoff, super::tasks::CYBER_POLICY_WAIT],
            |row| Ok((row.get(0)?, row.get(1)?))
        ));
        Ok(db!(rows.collect::<rusqlite::Result<Vec<_>>>()))
    }

    /// Linked SEND admission claims the exact Hold before launch dispatch.
    pub fn due_provider_probes(&self, now: i64) -> Result<Vec<ProviderProbeCandidate>> {
        self.ensure_committed_reads()?;
        let mut routes_by_scope = standalone_probe_routes(&self.connection)?;
        let [now, ceiling, cutoff] = probe_times(now);
        let mut statement = db!(self.connection.prepare_cached(&format!(
            "SELECT scope, probe_profile, task_only FROM provider_holds h
             WHERE {PROBE_DUE} AND kind!='auth' AND (task_only=1 OR probe_profile IS NOT NULL)
             ORDER BY next_probe_at, scope"
        )));
        let mut rows = db!(statement.query(params![now, ceiling, cutoff]));
        let mut due = Vec::new();
        while let Some(row) = db!(rows.next()) {
            let scope: String = db!(row.get(0));
            let route = routes_by_scope.remove(&scope);
            let profile = if db!(row.get::<_, bool>(2)) {
                let Some(binding) = &route else { continue };
                binding.process_profile_id.clone()
            } else {
                db!(row.get::<_, String>(1))
            };
            let route = route.filter(|binding| binding.process_profile_id == profile);
            due.push(ProviderProbeCandidate {
                scope,
                profile,
                route,
            });
        }
        Ok(due)
    }

    /// Find an exact retained Agent route without relying on provider event retention.
    pub fn retained_route_probe_profile(
        &self,
        scope: &str,
        profile: &str,
        harness: &str,
    ) -> Result<Option<(Value, core::AcceptedRouteBinding)>> {
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT id,json_extract(profile_snapshot,'$.accepted_route_binding') FROM agents
             WHERE harness=?1 AND profile=?2 AND observe_only=0
               AND json_type(profile_snapshot,'$.accepted_route_binding')='object'
             ORDER BY id DESC",
            )
            .map_err(sql_error!())?;
        let mut rows = statement
            .query(params![harness, profile])
            .map_err(sql_error!())?;
        while let Some(row) = rows.next().map_err(sql_error!())? {
            let raw: String = row.get(1).map_err(sql_error!())?;
            if let Ok(binding) = serde_json::from_str::<core::AcceptedRouteBinding>(&raw)
                && binding.scope()? == scope
                && let Some(agent) =
                    load_agent_by_num(&self.connection, row.get(0).map_err(sql_error!())?)?
                && !agent.is_automatic_provider_probe()
            {
                return Ok(Some((agent.profile_snapshot, binding)));
            }
        }
        Ok(None)
    }

    /// Read the last refusal's exact generation for a passive quota check.
    pub fn quota_hold_target(&self, hold: &ProviderHold, now: i64) -> Result<Option<Agent>> {
        self.ensure_committed_reads()?;
        if !hold.uses_passive_quota_readback()
            || get(&self.connection, &hold.scope)?.as_ref() != Some(hold)
            || !background_probe_due(&self.connection, &hold.scope, now)?
        {
            return Ok(None);
        }
        let binding: Option<(i64, i64)> = self
            .connection
            .query_row(
                "SELECT agent, generation FROM events
                 WHERE kind='provider.hold_updated' AND ts >= ?1
                   AND json_extract(data,'$.scope')=?2 AND agent IS NOT NULL
                   AND generation IS NOT NULL
                 ORDER BY seq DESC LIMIT 1",
                params![hold.held_since, hold.scope],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((agent, generation)) = binding else {
            return Ok(None);
        };
        let candidate = load_agent_by_num(&self.connection, agent)?;
        if let Some(candidate) = candidate
            && candidate.generation == generation
            && applicable_holds(&self.connection, &candidate)?.contains_key(&hold.scope)
        {
            return Ok(Some(candidate));
        }
        Ok(None)
    }

    /// Commit a passive quota release only against the unchanged held row.
    pub fn clear_observed_quota_hold(
        &mut self,
        expected: &ProviderHold,
        observed_at_ms: i64,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            if !expected.uses_passive_quota_readback()
                || expected.state != ProviderHoldState::Held
                || expected.probe_outcome_unknown
                || observed_at_ms <= expected.updated_at
                || observed_at_ms > now
            {
                return Ok(Vec::new());
            }
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if get(&tx, &expected.scope)?.as_ref() != Some(expected)
                || !background_probe_due(&tx, &expected.scope, now)?
                || !admin::clear_hold_tx(&tx, &expected.scope, None)?
            {
                return Ok(Vec::new());
            }
            close_hold_wait_tx(&tx, &expected.scope, now)?;
            let event = super::insert_daemon_event(
                &tx,
                now,
                "provider.hold_cleared",
                "provider",
                None,
                None,
                json!({
                    "scope": expected.scope, "kind": expected.kind,
                    "reason": "provider_quota_available", "observed_at_ms": observed_at_ms,
                }),
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(vec![event])
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Pace temporary preparation failures, or leave a durable Owner path
    /// when the retained scope has no supported automatic probe target.
    pub fn defer_provider_probe(
        &mut self,
        expected: &ProviderHold,
        now: i64,
        reason: &str,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let scope = &expected.scope;
        let reason = match reason {
            "profile_unavailable"
            | "unsafe_profile"
            | "probe_admission_failed"
            | "quota_unavailable"
            | "probe_unsupported"
            | "quota_target_unavailable" => reason,
            _ => "probe_unavailable",
        };
        let needs_owner = matches!(reason, "probe_unsupported" | "quota_target_unavailable");
        let next_probe_at = (!needs_owner).then(|| now.saturating_add(BACKGROUND_PROBE_DEFER_MS));
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if get(&tx, scope)?.as_ref() != Some(expected)
                || !background_probe_due(&tx, scope, now)?
            {
                return Ok(Vec::new());
            }
            // Retire an unusable standalone target, preserving a parked Task's
            // own trial deadline. A fresh restriction can supply a new target.
            let changed = tx
                .execute(
                    "UPDATE provider_holds SET updated_at=?1,
                         next_probe_at=CASE WHEN task_only=1 AND ?3 IS NULL THEN next_probe_at ELSE ?3 END,
                         probe_profile=CASE WHEN task_only=0 AND ?3 IS NULL THEN NULL ELSE probe_profile END,
                         attention_notified=MAX(attention_notified, ?3 IS NULL)
                     WHERE scope=?2",
                    params![now, scope, next_probe_at],
                )
                .map_err(sql_error!())?;
            let mut events = Vec::new();
            if changed != 0 {
                if let Some(hold) = get(&tx, scope)? {
                    sync_hold_wait_tx(&tx, &hold, None, now)?;
                }
                events.push(super::insert_daemon_event(
                    &tx,
                    now,
                    "provider.hold_probe_deferred",
                    "provider",
                    None,
                    None,
                    json!({
                        "scope": scope,
                        "next_probe_at": next_probe_at,
                        "background_retry_at": next_probe_at,
                        "reason": reason,
                        "owner_attention": needs_owner,
                    }),
                )?);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Resolve the holds for the distinct scopes captured by one status page.
    /// Scope and probe-command identity remain owner-only.
    pub(super) fn agent_provider_holds(
        &self,
        scopes: &[String],
    ) -> Result<BTreeMap<String, AgentProviderHold>> {
        Ok(admin::projected_scopes(&self.connection, scopes)?
            .into_iter()
            .map(|(scope, hold)| {
                (
                    scope,
                    AgentProviderHold {
                        kind: hold.kind,
                        retry_after: hold.retry_after,
                        next_probe_at: hold.next_probe_at,
                        state: hold.state,
                        updated_at: hold.updated_at,
                        held_since: hold.held_since,
                        waiting_for_active_turn: false,
                    },
                )
            })
            .collect())
    }

    /// Clear a hold using the Core request's closed corrective evidence and
    /// compare-and-swap probe binding. The mutation result and delete commit
    /// together so retries return the original outcome.
    pub fn clear_provider_hold(
        &mut self,
        principal: &str,
        request: &ProviderClearHoldRequest,
        now: i64,
    ) -> Result<Change<ProviderClearHoldResponse>> {
        self.ensure_writer_healthy()?;
        let result = self.clear_provider_hold_inner(principal, request, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn clear_provider_hold_inner(
        &mut self,
        principal: &str,
        request: &ProviderClearHoldRequest,
        now: i64,
    ) -> Result<Change<ProviderClearHoldResponse>> {
        request.validate()?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "provider hold correction requires the owner principal",
            ));
        }
        require_nonempty(principal, "principal")?;
        let semantic_payload = json!({
            "scope": request.scope,
            "corrective_evidence": request.corrective_evidence.as_str(),
            "expected_probe_command": request.expected_probe_command,
        });
        let payload_digest = canonical::digest(&semantic_payload)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;

        if command_binding(&tx, &request.id)?.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "provider hold write id is already used by a command",
            ));
        }
        crate::ensure_no_digest_id(
            &tx,
            &request.id,
            "provider hold write id is already used by a completion digest",
        )?;
        if let Some((old_principal, old_method, old_digest, old_result)) =
            write_binding(&tx, &request.id)?
        {
            if old_principal != principal
                || old_method != CLEAR_HOLD_METHOD
                || old_digest != payload_digest
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "provider hold write id is bound to another principal, method, or payload",
                ));
            }
            let value =
                serde_json::from_value::<ProviderClearHoldResponse>(decode_json(&old_result)?)
                    .map_err(|error| Error::new(ErrorCode::Internal, error.to_string()))?;
            request.validate_response(&value)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        validate_id_age(&request.id, now)?;

        let cleared = match clear_hold_tx(
            &tx,
            &request.scope,
            request.expected_probe_command.as_deref(),
        ) {
            Ok(cleared) => cleared,
            Err(error)
                if error.code == ErrorCode::BadState
                    && request.expected_probe_command.is_some()
                    && get(&tx, &request.scope)?.is_none() =>
            {
                false
            }
            Err(error) => return Err(error),
        };
        let value = ProviderClearHoldResponse {
            id: request.id.clone(),
            scope: request.scope.clone(),
            cleared,
        };
        request.validate_response(&value)?;
        let events = if cleared {
            close_hold_wait_tx(&tx, &request.scope, now)?;
            vec![super::insert_daemon_event(
                &tx,
                now,
                "provider.hold_cleared",
                "provider",
                None,
                None,
                json!({
                    "scope": request.scope,
                    "write_id": request.id,
                    "corrective_evidence": request.corrective_evidence.as_str(),
                }),
            )?]
        } else {
            Vec::new()
        };
        let result_json = encode_json(&value)?;
        insert_write_tx(
            &tx,
            &request.id,
            principal,
            CLEAR_HOLD_METHOD,
            &payload_digest,
            &result_json,
            now,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change { value, events })
    }
}

pub(super) fn recover_removed_route_holds_tx(
    tx: &Transaction<'_>,
    now: i64,
) -> Result<Vec<core::Event>> {
    let accepted = super::definitions::routes(tx)?;
    match accepted.definition {
        Some(routes) => release_removed_route_holds_tx(tx, accepted.routes_rev, &routes, now),
        None => Ok(Vec::new()),
    }
}

pub(super) fn release_removed_route_holds_tx(
    tx: &Transaction<'_>,
    revision: i64,
    routes: &core::api::RoutesDefinition,
    now: i64,
) -> Result<Vec<core::Event>> {
    let retired = removed_route_holds(tx, revision, routes)?;
    release_retired_holds_tx(tx, &retired, now)
}

// A Stop proof settles custody. The Attempt still retains its route binding.
const UNUSED_ROUTE_HOLD: &str = "WHERE scope=?1 AND task_only=1 AND mapped_scope IS NULL
               AND kind IN ('outage','breaker','rate_limit','quota') AND state='held'
               AND probe_command IS NULL AND task_probe_op IS NULL AND probe_outcome_unknown=0
               AND NOT EXISTS(SELECT 1 FROM tasks WHERE provider_wait_scope=?1 AND status='held')
               AND NOT EXISTS (SELECT 1 FROM agents a WHERE a.observe_only=0
                   AND (a.capacity_generation IS NOT NULL OR a.state NOT IN ('failed','stopped','lost'))
                   AND json_extract(a.profile_snapshot,'$.accepted_route_binding.route_id')=?2)
               AND NOT EXISTS (SELECT 1 FROM task_attempts
                   WHERE json_extract(route_binding_json,'$.route_id')=?2)";

/// Use retained qualification evidence to recover the exact Hold scopes of
/// routes absent from the accepted definition.
fn removed_route_holds(
    conn: &Connection,
    revision: i64,
    routes: &core::api::RoutesDefinition,
) -> Result<Vec<(String, String)>> {
    let has_route_holds: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM provider_holds WHERE task_only=1
               AND state='held' AND scope GLOB 'route:*' AND probe_outcome_unknown=0)",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !has_route_holds {
        return Ok(Vec::new());
    }
    let route_ids: Vec<_> = routes.route.iter().map(|route| &route.id).collect();
    let mut statement = conn
        .prepare_cached(
            "SELECT DISTINCT route_id,result FROM route_qualifications
             WHERE result IS NOT NULL AND route_id NOT IN (SELECT value FROM json_each(?1))",
        )
        .map_err(sql_error!())?;
    let mut rows = statement
        .query([encode_json(&route_ids)?])
        .map_err(sql_error!())?;
    let mut retired = Vec::new();
    let mut eligible = db!(conn.prepare_cached(&format!(
        "SELECT EXISTS(SELECT 1 FROM provider_holds {UNUSED_ROUTE_HOLD})"
    )));
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let route_id: String = row.get(0).map_err(sql_error!())?;
        let raw: String = row.get(1).map_err(sql_error!())?;
        let qualification: core::api::RouteQualification =
            serde_json::from_str(&raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Retained route qualification is invalid",
                )
            })?;
        if qualification.refusal.is_none()
            && qualification.binding.target.route_id == route_id
            && let Some(route) = qualification.binding.accepted_route(revision)
        {
            let scope = route.scope()?;
            if db!(eligible.query_row(params![scope, route_id], |row| row.get::<_, bool>(0))) {
                retired.push((scope, route_id));
            }
        }
    }
    Ok(retired)
}

fn release_retired_holds_tx(
    tx: &Transaction<'_>,
    retired: &[(String, String)],
    now: i64,
) -> Result<Vec<core::Event>> {
    let mut events = Vec::new();
    for (scope, route_id) in retired {
        if db!(tx.execute(
            &format!("DELETE FROM provider_holds {UNUSED_ROUTE_HOLD}"),
            params![scope, route_id]
        )) == 0
        {
            continue;
        }
        close_hold_wait_tx(tx, scope, now)?;
        db!(tx.execute("DELETE FROM provider_route_streaks WHERE scope=?1", [scope]));
        events.push(super::insert_daemon_event(
            tx,
            now,
            "provider.hold_cleared",
            "provider",
            None,
            None,
            json!({"scope":scope,"reason":"route_retired","route":route_id}),
        )?);
    }
    Ok(events)
}

pub(super) fn require_unheld_tx(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    require_model_unheld(tx, agent)?;
    if let Some(hold) = applicable_holds(tx, agent)?.into_values().next() {
        let scope = hold.scope;
        return Err(Error::new(
            ErrorCode::ProviderHeld,
            format!("provider scope {scope} is held pending owner correction or an eligible probe"),
        ));
    }
    Ok(())
}

fn has_model_holds(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM provider_holds WHERE kind = 'model_mismatch')",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn model_hold(connection: &Connection, agent: &Agent) -> Result<Option<ProviderHold>> {
    let scopes = model_hold_scopes(&applicable_scopes(connection, agent)?, &agent.profile);
    Ok(admin::projected_scopes(connection, &scopes)?
        .into_values()
        .find(|hold| {
            hold.kind == ProviderRestrictionKind::ModelMismatch
                && hold_applies_to_harness(hold, &agent.harness)
        }))
}

pub(super) fn model_hold_scopes(provider_scopes: &[String], profile: &str) -> Vec<String> {
    let mut scopes: Vec<_> = provider_scopes
        .iter()
        .filter_map(|scope| scope.strip_prefix("route:"))
        .map(core::model_hold_scope)
        .collect();
    if scopes.is_empty() {
        scopes.push(core::model_hold_scope(profile));
    }
    scopes
}

pub(super) fn require_model_unheld(connection: &rusqlite::Connection, agent: &Agent) -> Result<()> {
    if let Some(hold) = model_hold(connection, agent)?
        && let Some(mismatch) = hold.source.and_then(|source| source.model_mismatch)
    {
        return Err(Error::new(ErrorCode::ProviderHeld, mismatch.reason())
            .with_where("provider.model_mismatch"));
    }
    Ok(())
}

pub(super) fn require_automatic_probe_due_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    scope: &str,
    now: i64,
) -> Result<()> {
    require_model_unheld(tx, agent)?;
    let holds = applicable_holds(tx, agent)?;
    if holds.len() != 1
        || holds
            .get(scope)
            .is_none_or(ProviderHold::uses_passive_quota_readback)
        || !background_probe_due(tx, scope, now)?
    {
        return Err(provider_held());
    }
    let (probe_profile, task_only): (Option<String>, bool) = tx
        .query_row(
            "SELECT probe_profile,task_only FROM provider_holds WHERE scope = ?1",
            [scope],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?;
    if task_only {
        if !agent.is_automatic_provider_probe()
            || super::definitions::resolve_current_route(tx, agent)?.scope()? != scope
        {
            return Err(provider_held());
        }
    } else if probe_profile.as_deref() != Some(agent.profile.as_str()) {
        return Err(provider_held());
    }
    Ok(())
}

/// Check a fresh launch against its frozen scope. A due time is supplied only
/// when admission can atomically bind the launch's linked SEND as the probe.
pub(super) fn launch_probe(
    connection: &rusqlite::Connection,
    agent: &Agent,
    at: Option<i64>,
) -> Result<bool> {
    require_model_unheld(connection, agent)?;
    let holds = applicable_holds(connection, agent)?;
    if holds.len() > 1 {
        return Err(provider_held());
    }
    match (holds.into_values().next(), at) {
        (None, _) => Ok(false),
        (Some(hold), Some(now))
            if matches!(
                hold.kind,
                ProviderRestrictionKind::RateLimit | ProviderRestrictionKind::Quota
            ) && !hold.uses_passive_quota_readback()
                && background_probe_due(connection, &hold.scope, now)? =>
        {
            Ok(true)
        }
        (Some(_), _) => Err(Error::new(
            ErrorCode::ProviderHeld,
            "provider route is held pending owner correction or an eligible probe",
        )),
    }
}

pub(super) fn profile_held(connection: &rusqlite::Connection, agent: &Agent) -> Result<bool> {
    Ok(
        model_hold(connection, agent)?.is_some()
            || !applicable_holds(connection, agent)?.is_empty(),
    )
}

/// Bind a probe claim only after its accepted command row exists in this same
/// admission transaction. Ordinary sends remain pre-binding rejections.
pub(super) fn admit_send_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    command_id: &str,
    probe: bool,
    automatic_generation: Option<i64>,
    now: i64,
) -> Result<Vec<core::Event>> {
    require_model_unheld(tx, agent)?;
    let automatic = automatic_generation.is_some();
    // A linked launch SEND belongs to the reserved generation even while the
    // Agent projection is still Created at generation zero.
    let generation = automatic_generation.unwrap_or(agent.generation);
    if !automatic
        && agent.profile_snapshot.get(core::PROVIDER_PROBE_LAUNCH_ARG) == Some(&Value::Bool(true))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "provider probe sessions accept only their bound input",
        ));
    }
    let holds = applicable_holds(tx, agent)?;
    if holds.len() > 1 {
        return Err(provider_held());
    }
    let Some(hold) = holds.into_values().next() else {
        return if probe {
            Err(Error::new(
                ErrorCode::BadState,
                "a provider probe requires an eligible hold on the selected scope",
            ))
        } else {
            Ok(Vec::new())
        };
    };

    if !probe {
        return Err(provider_held());
    }
    let scope = &hold.scope;
    if !supports_turn_probe(hold.kind) {
        return Err(provider_held());
    }
    if hold.state != ProviderHoldState::Held || hold.probe_command.is_some() {
        return Err(provider_held());
    }
    if hold
        .retry_after
        .is_some_and(|retry_after| retry_after > now)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "provider probe is not eligible before retry_after",
        ));
    }
    if automatic && (hold.uses_passive_quota_readback() || !background_probe_due(tx, scope, now)?) {
        return Err(Error::new(
            ErrorCode::BadState,
            "automatic provider probe is not due",
        ));
    }

    let agent_num = parse_agent_id(&agent.id)?;
    if !automatic && automatic_probe_paused(&hold) {
        let owner: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM commands WHERE id = ?1 AND principal = 'owner')",
                [command_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !owner {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "this provider hold requires Owner action",
            ));
        }
    }
    let command_is_probe: bool = tx
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands
                 WHERE id = ?1 AND target = ?2 AND generation = ?3 AND verb = 'send'
                   AND probe = 1 AND state IN ('accepted','queued')
             )",
            params![command_id, agent_num, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !command_is_probe {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "provider probe claim is not bound to its admitted SEND",
        ));
    }
    let spent = automatic && hold.automatic_probes + 1 == core::MAX_AUTOMATIC_PROVIDER_PROBES;
    let changed = tx
        .execute(
            "UPDATE provider_holds
             SET state = 'probing', probe_command = ?1, updated_at = ?2,
                 automatic_probes = MIN(automatic_probes + ?4, ?5)
             WHERE scope = ?3 AND kind IN ('rate_limit','quota','outage','breaker')
               AND state = 'held' AND probe_command IS NULL
               AND task_probe_op IS NULL
               AND (retry_after IS NULL OR retry_after <= ?2)
               AND (?4 = 0 OR probe_outcome_unknown = 0)",
            params![
                command_id,
                now,
                scope,
                automatic,
                core::MAX_AUTOMATIC_PROVIDER_PROBES
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(provider_held());
    }
    let mut events = vec![
        super::insert_daemon_event(
            tx,
            now,
            "provider.hold_updated",
            "provider",
            Some(agent_num),
            Some(generation),
            json!({
                "scope": scope,
                "kind": hold.kind.as_str(),
                "state": ProviderHoldState::Probing.as_str(),
                "probe_command": command_id,
            }),
        )?,
        super::insert_daemon_event(
            tx,
            now,
            "provider.hold_probe_started",
            "provider",
            None,
            None,
            json!({
                "scope": scope,
                "probe_command": command_id,
                "automatic": automatic,
            }),
        )?,
    ];
    if spent {
        events.push(super::insert_daemon_event(
            tx,
            now,
            "provider.hold_probe_budget_exhausted",
            "provider",
            None,
            None,
            json!({
                "scope": scope, "automatic_probes": core::MAX_AUTOMATIC_PROVIDER_PROBES,
                "probe_command": command_id, "owner_attention": true,
            }),
        )?);
    }
    Ok(events)
}

/// Recheck current hold state at the effect boundary. A probe must match its
/// already-persisted claim exactly; this function never reacquires a claim.
pub(super) fn require_dispatch_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    command: &Command,
) -> Result<()> {
    require_model_unheld(tx, agent)?;
    let background_launch =
        command.verb == "launch" && command.args.get(core::PROVIDER_PROBE_LAUNCH_ARG).is_some();
    if background_launch && (command.principal != "owner" || !agent.chat) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "provider probe launch lost its daemon-owned chat binding",
        ));
    }
    let mut holds = applicable_holds(tx, agent)?;
    if command.probe
        && let Some(hold) = probe_hold(tx, &command.id)?
    {
        holds.insert(hold.scope.clone(), hold);
    }
    if background_launch
        && let Some(scope) = command.args[core::PROVIDER_PROBE_LAUNCH_ARG].as_str()
        && let Some(hold) = get(tx, scope)?
    {
        holds.insert(hold.scope.clone(), hold);
    }
    if holds.len() > 1 {
        return Err(provider_held());
    }
    let Some(hold) = holds.into_values().next() else {
        if command.probe || background_launch {
            return Err(Error::new(
                ErrorCode::BadState,
                "provider probe lost its durable hold claim",
            ));
        }
        return Ok(());
    };
    if background_launch
        && command.args[core::PROVIDER_PROBE_LAUNCH_ARG].as_str() != Some(hold.scope.as_str())
    {
        return Err(provider_held());
    }

    if hold.state == ProviderHoldState::Probing && supports_turn_probe(hold.kind) {
        if command.probe && hold.probe_command.as_deref() == Some(command.id.as_str()) {
            return Ok(());
        }
        if command.verb == "launch" {
            let owns_probe: bool = tx
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM commands WHERE id = ?1 AND parent_command = ?2
                           AND link_kind = 'send' AND verb = 'send' AND probe = 1
                           AND target = ?3 AND generation = 1 AND state IN ('accepted','queued')
                     )",
                    params![hold.probe_command, command.id, parse_agent_id(&agent.id)?],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if owns_probe {
                return Ok(());
            }
        }
    }
    Err(provider_held())
}

/// Persist structured restrictions only from the exact controlled terminal
/// effect; resolve a probe claim only from its exact terminal command binding.
pub(super) fn terminal_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    effect: &core::Effect,
    native_event: &core::NativeEvent,
    now: i64,
) -> Result<Vec<core::Event>> {
    let core::Effect::TurnTerminal {
        command_id,
        turn_id,
        state,
        status,
        outcome,
        ..
    } = effect
    else {
        return Ok(Vec::new());
    };
    // A live-host projection gap settles the turn unknown with no provider
    // signal: no restriction is recorded and no probe claim resolves.
    if native_event.kind == "turn.unknown"
        || *state == TurnState::Unknown
        || outcome.is_some_and(|outcome| outcome == core::TurnOutcome::Unknown)
        || (outcome.is_none()
            && core::TurnOutcome::classify_legacy_status(status.as_deref())
                == core::TurnOutcome::Unknown)
    {
        return Ok(Vec::new());
    }
    let agent_num = parse_agent_id(&agent.id)?;
    let generation = agent.generation;
    if native_event.kind != "turn.completed"
        || native_event.data.get("command_id").and_then(Value::as_str) != command_id.as_deref()
        || native_event.data.get("turn_id").and_then(Value::as_str) != Some(turn_id.as_str())
        || agent.observe_only
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "provider hold fact is not bound to the controlled terminal turn",
        ));
    }
    // A self-started native turn has no command: its refusal still records
    // the restriction, and only a bound send can resolve a probe claim.
    let command = command_id
        .as_deref()
        .map(|command_id| -> Result<_> {
            let command = super::load_command_record(tx, command_id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "provider hold terminal references an unknown command",
                )
            })?;
            if command.target != Some(agent_num)
                || command.command.generation != Some(generation)
                || command.command.verb != "send"
                || command.command.turn_id.as_deref() != Some(turn_id.as_str())
                || command.state != CommandState::Applied
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "provider hold terminal is not bound to the exact applied SEND",
                ));
            }
            Ok((command_id, command))
        })
        .transpose()?;

    let restriction_value = native_event.data.get("provider_restriction");
    let restriction = restriction_value
        .and_then(|value| serde_json::from_value::<ProviderRestriction>(value.clone()).ok())
        .filter(|restriction| {
            restriction.kind != ProviderRestrictionKind::ModelMismatch
                && restriction.validate().is_ok()
        });
    let mut events = Vec::new();
    let probe_command = command
        .as_ref()
        .filter(|(_, record)| record.command.probe)
        .map(|(id, _)| *id);
    let quota_model = native_event
        .data
        .get("provider_quota_model")
        .and_then(Value::as_str);
    if let Some(restriction) = &restriction
        && let Some(event) = record_restriction_tx(
            tx,
            agent,
            turn_id,
            restriction,
            RestrictionEvidence::QuotaModel(quota_model),
            probe_command,
            now,
        )?
    {
        let reaction = core::AttentionStep {
            incident_id: format!("provider-refusal-{}", event.seq),
            step: "hold_provider".to_owned(),
            outcome: event.data["state"].as_str().unwrap_or("unknown").to_owned(),
            command_id: None,
            turn_id: Some(turn_id.clone()),
        };
        events.push(event);
        events.push(super::attention_steps::insert_attention_step(
            tx, agent_num, generation, &reaction, now,
        )?);
    }

    if probe_command.is_none()
        && *state == TurnState::Completed
        && outcome.unwrap_or_else(|| core::TurnOutcome::classify_legacy_status(status.as_deref()))
            == core::TurnOutcome::Success
        && restriction_value.is_none()
        && let Some(route) = super::definitions::frozen_binding(agent)?
    {
        let scope = route.scope()?;
        let turn_evidence: Option<(i64, i64, Option<i64>)> = tx
            .query_row(
                "SELECT t.started_at,e.seq,
                    (SELECT MIN(s.seq) FROM events s WHERE s.agent=t.agent
                      AND s.generation=t.generation AND s.kind='turn.started'
                      AND s.seq<e.seq AND s.native_id IS NOT NULL
                      AND json_extract(s.data,'$.turn_id')=t.turn_id)
                  FROM turns t JOIN events e
                  ON e.agent=t.agent AND e.generation=t.generation
                 WHERE t.agent=?1 AND t.generation=?2 AND t.turn_id=?3
                   AND t.effective_model=?4 AND t.started_at IS NOT NULL
                   AND e.kind='turn.completed' AND e.native_id=?5
                   AND json_extract(e.data,'$.turn_id')=t.turn_id
                   AND EXISTS (SELECT 1 FROM provider_holds WHERE scope=?6 OR mapped_scope=?6)",
                params![
                    agent_num,
                    generation,
                    turn_id,
                    route.model,
                    native_event.native_id,
                    scope,
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some((started_at, terminal_seq, Some(start_seq))) = turn_evidence {
            let started_at = command.as_ref().map_or(started_at, |(_, record)| {
                started_at.min(record.command.created_at)
            });
            events.extend(clear_hold_after_route_success(
                tx,
                &scope,
                started_at,
                start_seq,
                terminal_seq,
                now,
            )?);
        }
    }

    let Some((command_id, command)) = command else {
        return Ok(events);
    };
    if command.command.probe {
        let Some(hold) = probe_hold(tx, command_id)? else {
            return Ok(events);
        };
        // The probe claim and its SEND use the same admission timestamp.
        // A newer refusal advances the Hold version even in the same tick.
        let admitted_at = command.command.created_at;
        let successful = *state == TurnState::Completed
            && status.as_deref() == Some("completed")
            && restriction_value.is_none()
            && supports_turn_probe(hold.kind)
            && hold.updated_at == admitted_at
            && !has_intervening_same_scope_restriction_tx(
                tx,
                &hold,
                command_id,
                agent_num,
                generation,
                native_event,
            )?;
        let scope = hold.scope;
        if successful {
            let changed = tx
                .execute(
                    "DELETE FROM provider_holds
                     WHERE scope = ?1 AND state = 'probing' AND probe_command = ?2
                       AND updated_at = ?3
                       AND kind IN ('rate_limit','quota','outage','breaker')",
                    params![scope, command_id, admitted_at],
                )
                .map_err(sql_error!())?;
            if changed != 1 {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "provider probe hold changed before successful terminal commit",
                ));
            }
            close_hold_wait_tx(tx, &scope, now)?;
            tx.execute(
                "DELETE FROM provider_route_streaks WHERE scope=?1",
                [&scope],
            )
            .map_err(sql_error!())?;
            events.push(super::insert_daemon_event(
                tx,
                now,
                "provider.hold_cleared",
                "provider",
                None,
                None,
                json!({
                    "scope": scope,
                    "probe_command": command_id,
                    "reason": "probe_succeeded",
                }),
            )?);
            events.push(super::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_finished",
                "provider",
                None,
                None,
                json!({
                    "scope": scope,
                    "probe_command": command_id,
                    "outcome": "succeeded",
                }),
            )?);
        } else {
            if release_probe_claim_tx(tx, command_id, now)? {
                let next_probe_at = reschedule_failed_probe_tx(tx, &scope, now)?;
                events.push(super::insert_daemon_event(
                    tx,
                    now,
                    "provider.hold_updated",
                    "provider",
                    Some(agent_num),
                    Some(generation),
                    json!({
                        "scope": scope,
                        "probe_command": command_id,
                        "state": ProviderHoldState::Held.as_str(),
                        "reason": restriction.as_ref().map_or("probe_terminal", |r| r.kind.as_str()),
                        "next_probe_at": next_probe_at,
                    }),
                )?);
                events.push(super::insert_daemon_event(
                    tx,
                    now,
                    "provider.hold_probe_finished",
                    "provider",
                    None,
                    None,
                    json!({
                        "scope": scope,
                        "probe_command": command_id,
                        "outcome": "held",
                        "next_probe_at": next_probe_at,
                    }),
                )?);
            }
        }
    }
    Ok(events)
}

/// A successful turn on the same frozen route can recover a retained Hold.
/// Use the admitted turn's start, so an older concurrent success cannot
/// override newer restriction evidence. The explicit probe still owns its claim.
fn clear_hold_after_route_success(
    tx: &Transaction<'_>,
    scope: &str,
    started_at: i64,
    start_seq: i64,
    terminal_seq: i64,
    now: i64,
) -> Result<Vec<core::Event>> {
    let holds = get_many(tx, &[scope.to_owned()])?;
    let mut eligible = holds
        .into_values()
        .filter(|hold| {
            hold.state == ProviderHoldState::Held
                && hold.probe_command.is_none()
                && !hold.probe_outcome_unknown
                && !hold.uses_passive_quota_readback()
                && hold.retry_after.is_none()
                && supports_turn_probe(hold.kind)
                && hold.updated_at < started_at
        })
        .peekable();
    if eligible.peek().is_none() {
        return Ok(Vec::new());
    }
    let projected: i64 = tx
        .query_row(
            "SELECT COALESCE((SELECT seq FROM task_provider_cursor WHERE id=1),0)",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let mut events = Vec::new();
    for hold in eligible {
        if has_intervening_task_refusal_tx(tx, &hold, projected.min(start_seq), terminal_seq)?
            || tx
                .execute(
                    "DELETE FROM provider_holds WHERE scope=?1 AND task_probe_op IS NULL",
                    [&hold.scope],
                )
                .map_err(sql_error!())?
                == 0
        {
            continue;
        }
        close_hold_wait_tx(tx, &hold.scope, now)?;
        events.push(super::insert_daemon_event(
            tx,
            now,
            "provider.hold_cleared",
            "provider",
            None,
            None,
            json!({"scope":hold.scope,"reason":"route_turn_succeeded","terminal_seq":terminal_seq}),
        )?);
    }
    if !events.is_empty() {
        tx.execute("DELETE FROM provider_route_streaks WHERE scope=?1", [scope])
            .map_err(sql_error!())?;
    }
    Ok(events)
}

/// A known terminal command result releases only that exact probe claim. An
/// unknown command keeps the claim, and applied sends are resolved by turn fact.
pub(super) fn command_terminal_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    previous: CommandState,
    state: CommandState,
    now: i64,
) -> Result<()> {
    if state == CommandState::Rejected
        || state == CommandState::Failed
        || (state == CommandState::Cancelled
            && matches!(previous, CommandState::Accepted | CommandState::Queued))
    {
        let launch_probe: Option<String> = tx
            .query_row(
                "SELECT id FROM commands WHERE parent_command = ?1 AND link_kind = 'send'
                   AND probe = 1 LIMIT 1",
                [command_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let (probe_id, outcome) = match launch_probe {
            Some(probe_id) => (probe_id, "launch_failed"),
            None => (command_id.to_owned(), "send_failed"),
        };
        let scope: Option<String> = tx
            .query_row(
                "SELECT scope FROM provider_holds WHERE probe_command = ?1 AND state = 'probing'",
                [&probe_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some(scope) = scope
            && release_probe_claim_tx(tx, &probe_id, now)?
        {
            let next_probe_at = reschedule_failed_probe_tx(tx, &scope, now)?;
            super::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_finished",
                "provider",
                None,
                None,
                json!({
                    "scope": scope,
                    "probe_command": probe_id,
                    "outcome": outcome,
                    "next_probe_at": next_probe_at,
                }),
            )?;
        }
    }
    Ok(())
}

pub(super) fn model_mismatch_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    event: &core::NativeEvent,
    now: i64,
) -> Result<Option<core::Event>> {
    let Some(evidence) = event.data.get("model_mismatch") else {
        return Ok(None);
    };
    let turn = event.data["turn_id"]
        .as_str()
        .filter(|turn| Some(*turn) == agent.active_turn.as_deref());
    if agent.observe_only
        || !core::api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification
        || turn.is_none()
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "model mismatch is not bound to the owned turn",
        ));
    }
    let mismatch: core::ProviderModelMismatch = serde_json::from_value(evidence.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "invalid model mismatch hold evidence"))?;
    mismatch.validate()?;
    let turn_id = turn.unwrap_or_default();
    clear_turn_effective_model(tx, parse_agent_id(&agent.id)?, agent.generation, turn_id)
        .map_err(sql_error!())?;
    let restriction = ProviderRestriction {
        kind: ProviderRestrictionKind::ModelMismatch,
        retry_after: None,
        code: Some("model_mismatch".to_owned()),
        http_status: None,
    };
    record_restriction_tx(
        tx,
        agent,
        turn_id,
        &restriction,
        RestrictionEvidence::ModelMismatch(mismatch),
        None,
        now,
    )
}

enum RestrictionEvidence<'a> {
    ModelMismatch(core::ProviderModelMismatch),
    QuotaModel(Option<&'a str>),
}

fn record_restriction_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    turn_id: &str,
    restriction: &ProviderRestriction,
    evidence: RestrictionEvidence<'_>,
    probe_command: Option<&str>,
    now: i64,
) -> Result<Option<core::Event>> {
    let (model_mismatch, quota_model) = match evidence {
        RestrictionEvidence::ModelMismatch(mismatch) => (Some(mismatch), None),
        RestrictionEvidence::QuotaModel(model) => (
            None,
            model
                .filter(|model| {
                    restriction.kind == ProviderRestrictionKind::Quota
                        && !model.trim().is_empty()
                        && model.len() <= 256
                        && !model.chars().any(char::is_control)
                })
                .map(str::to_owned),
        ),
    };
    let mut scope = if model_mismatch.is_some() {
        model_scope(tx, agent)?
    } else if let Some(binding) = route_binding(tx, agent)? {
        binding.scope()?
    } else {
        format!("profile:{}", agent.profile)
    };
    if let Some(command) = probe_command {
        // Update the same Hold if a migrated probe proves the selected
        // route is still restricted. Its original scope fences settlement.
        if let Some(original) = tx
            .query_row(
                "SELECT scope FROM provider_holds
             WHERE mapped_scope = ?1 AND probe_command = ?2 AND state = 'probing'",
                params![scope, command],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
        {
            scope = original;
        }
    }
    let current = get(tx, &scope)?;
    if model_mismatch.is_some() && current.is_some() {
        return Ok(None);
    }
    if let Some(current) = &current
        && is_permanent(current.kind)
        && !is_permanent(restriction.kind)
    {
        // A delayed rate/quota result cannot downgrade a permanent hold.
        return Ok(None);
    }
    let permanent = is_permanent(restriction.kind);
    let latest_reset = now.saturating_add(core::MAX_PROVIDER_RESET_HORIZON_MS);
    let reset_ignored = restriction.retry_after.and_then(|at| {
        if at > latest_reset {
            Some("beyond_horizon")
        } else if at <= now {
            Some("elapsed")
        } else {
            None
        }
    });
    let vendor_reset = restriction.retry_after.filter(|_| reset_ignored.is_none());
    let retry_after = if permanent {
        vendor_reset
    } else {
        // Already-admitted turns may finish after a refusal set a future deadline.
        let active_reset = current
            .as_ref()
            .and_then(|hold| hold.retry_after)
            .filter(|at| *at > now && *at <= latest_reset);
        vendor_reset.max(active_reset)
    };
    let (automatic_probes, probe_outcome_unknown) = current.as_ref().map_or((0, false), |hold| {
        (hold.automatic_probes, hold.probe_outcome_unknown)
    });
    let write_at = current
        .as_ref()
        .map_or(now, |hold| now.max(hold.updated_at.saturating_add(1)));
    let (probe_command, state, attempts, held_since) = match current {
        Some(hold) => {
            let attempts: i64 = tx
                .query_row(
                    "SELECT probe_attempts FROM provider_holds WHERE scope = ?1",
                    [&scope],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            (hold.probe_command, hold.state, attempts, hold.held_since)
        }
        None => (None, ProviderHoldState::Held, 0, now),
    };
    let attempts = if retry_after.is_some() || permanent {
        0
    } else {
        attempts
    };
    let active_task_probe: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM provider_holds WHERE scope=?1 AND task_probe_op IS NOT NULL)",
        [&scope], |row| row.get(0),
    ).map_err(sql_error!())?;
    let next_probe_at = if supports_turn_probe(restriction.kind)
        && retry_after.is_none()
        && state == ProviderHoldState::Held
        && !probe_outcome_unknown
        && !active_task_probe
    {
        Some(next_automatic_probe_at(now, attempts))
    } else {
        None
    };
    let hold = ProviderHold {
        scope: scope.clone(),
        kind: restriction.kind,
        source: Some(ProviderHoldSource {
            harness: agent.harness.clone(),
            code: restriction.code.clone(),
            http_status: restriction.http_status,
            model_mismatch,
            quota_model,
        }),
        retry_after,
        next_probe_at,
        probe_command: probe_command.clone(),
        state,
        updated_at: write_at,
        held_since,
        automatic_probes,
        probe_outcome_unknown,
    };
    hold.validate()?;
    tx.execute(
        "INSERT INTO provider_holds(scope, kind, retry_after, next_probe_at, probe_attempts,
                                    probe_profile, probe_command, state, updated_at, held_since, source)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(scope) DO UPDATE SET kind = excluded.kind,
             retry_after = excluded.retry_after, next_probe_at = excluded.next_probe_at,
             probe_attempts = excluded.probe_attempts,
             probe_profile=CASE WHEN ?12 AND provider_holds.task_only=1
                                THEN provider_holds.probe_profile ELSE excluded.probe_profile END,
             probe_command = excluded.probe_command, state = excluded.state,
             updated_at = excluded.updated_at, held_since = excluded.held_since,
             source = excluded.source,
             task_only=CASE WHEN NOT ?12 AND provider_holds.task_probe_op IS NULL
                            THEN 0 ELSE provider_holds.task_only END
         WHERE provider_holds.kind NOT IN ('auth','model_removed','model_mismatch')
            OR excluded.kind IN ('auth','model_removed','model_mismatch')",
        params![
            hold.scope,
            hold.kind.as_str(),
            hold.retry_after,
            hold.next_probe_at,
            attempts,
            agent.profile,
            hold.probe_command,
            hold.state.as_str(),
            hold.updated_at,
            hold.held_since,
            encode_json(&hold.source)?,
            agent.is_automatic_provider_probe(),
        ],
    )
    .map_err(sql_error!())?;
    sync_hold_wait_tx(tx, &hold, None, write_at)?;
    Ok(Some(super::insert_daemon_event(
        tx,
        write_at,
        "provider.hold_updated",
        "provider",
        Some(parse_agent_id(&agent.id)?),
        Some(agent.generation),
        json!({
            "turn_id": turn_id,
            "scope": hold.scope,
            "kind": hold.kind.as_str(),
            "source": hold.source,
            "retry_after": hold.retry_after,
            "reset_ignored": reset_ignored,
            "next_probe_at": hold.next_probe_at,
            "held_since": hold.held_since,
            "probe_command": hold.probe_command,
            "state": hold.state.as_str(),
        }),
    )?))
}

fn release_probe_claim_tx(tx: &Transaction<'_>, command_id: &str, now: i64) -> Result<bool> {
    let changed = tx
        .execute(
            "UPDATE provider_holds
         SET probe_command = NULL, state = 'held', updated_at = ?1
         WHERE probe_command = ?2 AND state = 'probing'",
            params![now, command_id],
        )
        .map_err(sql_error!())?;
    Ok(changed == 1)
}

fn is_retired_text_quota_hold_attribution(
    tx: &Transaction<'_>,
    expected_harness: &str,
    scope: &str,
    held_since: i64,
    source: Option<&str>,
) -> Result<bool> {
    let source_harness = match source {
        Some(source) => match serde_json::from_str::<ProviderHoldSource>(source) {
            Ok(source) => Some(source.harness),
            Err(_) => return Ok(false),
        },
        None => None,
    };
    if source_harness
        .as_deref()
        .is_some_and(|harness| harness != expected_harness)
    {
        return Ok(false);
    }
    let history = retained_hold_sources(tx, scope, held_since)?;
    let history_harness = history.first().map(String::as_str);
    let Some(harness) = source_harness.as_deref().or(history_harness) else {
        return Ok(
            history.is_empty() && canonical_account_scope_matches_harness(scope, expected_harness)
        );
    };
    Ok(harness == expected_harness
        && !provider_scope_conflicts(scope, harness)
        && history.iter().all(|recorded| recorded == harness))
}

fn canonical_account_scope_matches_harness(scope: &str, harness: &str) -> bool {
    let Some(account) = scope.strip_prefix("account:") else {
        return false;
    };
    let Some((name, scoped_harness)) = account.split_once('.') else {
        return false;
    };
    valid_hold_scope_name(name)
        && core::api::is_supported_harness(scoped_harness)
        && scoped_harness == harness
}

fn valid_hold_scope_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn retained_hold_sources(
    tx: &Transaction<'_>,
    scope: &str,
    held_since: i64,
) -> Result<Vec<String>> {
    let mut statement = tx
        .prepare(
            "SELECT json_extract(data, '$.source.harness') FROM events
             WHERE kind = 'provider.hold_updated'
               AND json_extract(data, '$.scope') = ?1
               AND json_type(data, '$.held_since') = 'integer'
               AND json_extract(data, '$.held_since') = ?2
               AND json_type(data, '$.source.harness') = 'text'
             ORDER BY seq",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![scope, held_since], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

fn provider_scope_conflicts(scope: &str, harness: &str) -> bool {
    if let Some(profile) = scope.strip_prefix("profile:") {
        return profile.is_empty();
    }
    let Some(account) = scope.strip_prefix("account:") else {
        return true;
    };
    match account.split_once('.') {
        Some((name, scoped_harness)) => {
            !valid_hold_scope_name(name)
                || !core::api::is_supported_harness(scoped_harness)
                || scoped_harness != harness
        }
        None => account.is_empty(),
    }
}

fn pause_unknown_probe_tx(
    tx: &Transaction<'_>,
    scope: &str,
    command_id: &str,
    agent_id: &str,
    generation: i64,
    now: i64,
) -> Result<Option<core::Event>> {
    let changed = tx
        .execute(
            "UPDATE provider_holds SET probe_command=NULL, state='held',
             probe_outcome_unknown=1, next_probe_at=NULL, updated_at=?1
             WHERE scope=?2 AND state='probing' AND probe_command=?3",
            params![now, scope, command_id],
        )
        .map_err(sql_error!())?;
    if changed == 0 {
        return Ok(None);
    }
    super::insert_daemon_event(
        tx,
        now,
        "provider.hold_probe_outcome_unknown",
        "provider",
        None,
        None,
        json!({"scope":scope, "probe_command":command_id, "agent":agent_id,
               "generation":generation, "owner_attention":true}),
    )
    .map(Some)
}

fn reschedule_failed_probe_tx(tx: &Transaction<'_>, scope: &str, now: i64) -> Result<Option<i64>> {
    let Some(hold) = get(tx, scope)? else {
        return Ok(None);
    };
    if !supports_turn_probe(hold.kind) || hold.retry_after.is_some() {
        tx.execute(
            "UPDATE provider_holds SET next_probe_at = NULL, probe_attempts = 0,
                 updated_at = ?1 WHERE scope = ?2 AND state = 'held'",
            params![now, scope],
        )
        .map_err(sql_error!())?;
        return Ok(None);
    }
    let attempts: i64 = tx
        .query_row(
            "SELECT probe_attempts FROM provider_holds WHERE scope = ?1",
            [scope],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let attempts = attempts.saturating_add(1);
    let next_probe_at =
        (!automatic_probe_paused(&hold)).then(|| next_automatic_probe_at(now, attempts));
    tx.execute(
        "UPDATE provider_holds SET next_probe_at = ?1, probe_attempts = ?2,
             updated_at = ?3 WHERE scope = ?4 AND state = 'held'",
        params![next_probe_at, attempts, now, scope],
    )
    .map_err(sql_error!())?;
    Ok(next_probe_at)
}

fn automatic_probe_paused(hold: &ProviderHold) -> bool {
    // No probe-count budget: unknown-outcome holds wait for the Owner, but
    // counted probes keep resuming at the capped backoff until reset.
    hold.probe_outcome_unknown
}

fn supports_turn_probe(kind: ProviderRestrictionKind) -> bool {
    matches!(
        kind,
        ProviderRestrictionKind::RateLimit
            | ProviderRestrictionKind::Quota
            | ProviderRestrictionKind::Outage
            | ProviderRestrictionKind::Breaker
    )
}

fn standalone_probe_harnesses() -> Vec<&'static str> {
    core::api::HarnessCapabilities::declarations()
        .iter()
        .filter_map(|(name, capabilities)| capabilities.provider_probe.then_some(*name))
        .collect()
}

fn has_route_holds(conn: &Connection) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM provider_holds WHERE state='held' AND scope GLOB 'route:*')",
        [],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn standalone_probe_routes(
    conn: &Connection,
) -> Result<BTreeMap<String, core::AcceptedRouteBinding>> {
    if has_route_holds(conn)? {
        let accepted = super::definitions::routes(conn)?;
        if let Some(routes) = accepted.definition {
            return qualified_probe_routes(conn, accepted.routes_rev, &routes);
        }
    }
    Ok(BTreeMap::new())
}

fn qualified_probe_routes(
    conn: &Connection,
    revision: i64,
    routes: &core::api::RoutesDefinition,
) -> Result<BTreeMap<String, core::AcceptedRouteBinding>> {
    let mut bindings = BTreeMap::new();
    let harnesses = standalone_probe_harnesses();
    for route in &routes.route {
        if !harnesses.contains(&route.harness.as_str()) || !route.has_task_model() {
            continue;
        }
        if let Some(qualification) = super::definitions::latest_qualification(conn, &route.id)?
            && qualification.refusal.is_none()
            && qualification.binding.target.matches_route(route)
            && let Some(binding) = qualification.binding.accepted_route(revision)
        {
            bindings.insert(binding.scope()?, binding);
        }
    }
    Ok(bindings)
}

fn has_intervening_same_scope_restriction_tx(
    tx: &Transaction<'_>,
    hold: &ProviderHold,
    probe_command: &str,
    probe_agent: i64,
    generation: i64,
    terminal: &core::NativeEvent,
) -> Result<bool> {
    let scope = hold.scope.as_str();
    let accepted_seq: Option<i64> = tx
        .query_row(
            "SELECT MIN(seq) FROM events
             WHERE agent = ?1 AND generation = ?2
               AND (kind = 'command.accepted'
                    OR (kind = 'command.queued' AND json_type(data, '$.parent_command') = 'text'))
               AND json_extract(data, '$.command_id') = ?3",
            params![probe_agent, generation, probe_command],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    // A pruned admission event fails here instead of clearing a hold on
    // incomplete history: pruning deletes a contiguous prefix, so a surviving
    // accepted event means the whole (accepted, terminal] range survives and
    // the scan below is complete.
    let accepted_seq = accepted_seq.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "provider probe has no durable admission event",
        )
    })?;
    let terminal_seq: Option<i64> = tx
        .query_row(
            "SELECT seq FROM events
             WHERE agent = ?1 AND generation = ?2 AND kind = 'turn.completed'
               AND native_id = ?3 AND json_extract(data, '$.command_id') = ?4
               AND json_extract(data, '$.turn_id') = ?5
             ORDER BY seq DESC LIMIT 1",
            params![
                probe_agent,
                generation,
                terminal.native_id,
                probe_command,
                terminal.data.get("turn_id").and_then(Value::as_str),
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let terminal_seq = terminal_seq.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "provider probe terminal event was not stored before settlement",
        )
    })?;
    if has_intervening_task_refusal_tx(tx, hold, accepted_seq, terminal_seq)? {
        return Ok(true);
    }
    let mut after = accepted_seq;
    loop {
        let candidates = {
            let mut statement = tx
                .prepare(
                    "SELECT e.seq, e.agent, json_extract(e.data, '$.command_id'),
                            json_extract(e.data, '$.provider_restriction')
                     FROM events e JOIN agents a ON a.id = e.agent
                     WHERE e.seq > ?1 AND e.seq < ?2 AND e.kind = 'turn.completed'
                       AND e.native_id IS NOT NULL AND a.observe_only = 0
                       AND e.source NOT IN ('daemon','os','git','workspace_process')
                       AND json_type(e.data, '$.provider_restriction') = 'object'
                     ORDER BY e.seq LIMIT ?3",
                )
                .map_err(sql_error!())?;
            let rows = statement
                .query_map(
                    params![after, terminal_seq, INTERVENING_RESTRICTION_BATCH],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .map_err(sql_error!())?;
            let mut candidates = Vec::new();
            for row in rows {
                candidates.push(row.map_err(sql_error!())?);
            }
            candidates
        };
        if candidates.is_empty() {
            return Ok(false);
        }
        for (seq, candidate_agent_num, candidate_command, raw_restriction) in candidates {
            after = seq;
            if candidate_command.as_deref() == Some(probe_command) {
                continue;
            }
            let Some(raw_restriction) = raw_restriction else {
                continue;
            };
            let Ok(restriction) = serde_json::from_str::<ProviderRestriction>(&raw_restriction)
            else {
                continue;
            };
            if restriction.validate().is_err() {
                continue;
            }
            let Some(candidate_agent) = load_agent_by_num(tx, candidate_agent_num)? else {
                continue;
            };
            if super::observer::require_controlled(&candidate_agent).is_ok()
                && applicable_holds(tx, &candidate_agent)?.contains_key(scope)
            {
                return Ok(true);
            }
        }
    }
}

fn has_intervening_task_refusal_tx(
    tx: &Transaction<'_>,
    hold: &ProviderHold,
    accepted_seq: i64,
    terminal_seq: i64,
) -> Result<bool> {
    let scope = hold.scope.as_str();
    let route_scope: String = tx
        .query_row(
            "SELECT COALESCE(mapped_scope,scope) FROM provider_holds WHERE scope=?1",
            [scope],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !route_scope.starts_with("route:") && !scope.starts_with("route:") {
        return Ok(false);
    }
    // Task maintenance may already have projected a refusal or tripped a
    // breaker. Use the original terminal sequence when the fact came from a
    // turn so delayed projection cannot turn older evidence into a new refusal.
    let projected: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM events
         WHERE kind='provider.hold_updated' AND source='daemon'
           AND seq>?1 AND seq<?2 AND json_extract(data,'$.task_route')=1
           AND json_extract(data,'$.scope') IN (?3,?4)
           AND COALESCE(json_extract(data,'$.task_terminal_seq'),seq)>?1)",
            params![accepted_seq, terminal_seq, scope, route_scope],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if projected {
        return Ok(true);
    }
    // A native Task terminal can be committed before the Hold projector
    // sees it. The authenticated event and frozen Attempt bind the refusal
    // to the exact route even in that window.
    let fences_breaker_evidence = matches!(
        hold.kind,
        ProviderRestrictionKind::Breaker | ProviderRestrictionKind::Outage
    );
    let mut statement = tx
        .prepare(
            "SELECT e.data,a.route_binding_json
         FROM events e JOIN task_attempts a
           ON a.task_id=e.task_id AND a.gen=e.task_gen AND a.attempt_id=e.attempt_id
         WHERE e.seq>?1 AND e.seq<?2 AND e.kind='turn.completed'
           AND e.source='runtime' AND e.native_id IS NOT NULL AND e.current=1
           AND (json_extract(e.data,'$.origin')='provider'
                OR (?3 AND json_extract(e.data,'$.outcome')='failure'))",
        )
        .map_err(sql_error!())?;
    let mut rows = statement
        .query(params![accepted_seq, terminal_seq, fences_breaker_evidence])
        .map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let raw_route: String = row.get(1).map_err(sql_error!())?;
        let observed_scope = decode_task_route(&raw_route)?.scope()?;
        if observed_scope != scope && observed_scope != route_scope {
            continue;
        }
        let raw: String = row.get(0).map_err(sql_error!())?;
        let outcome: TaskTurnOutcome = serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Committed Task turn outcome is invalid",
            )
        })?;
        let provider_refusal = outcome.origin.as_deref() == Some("provider")
            && !outcome.local_failure()
            && (outcome.outcome == core::TurnOutcome::Failure
                || outcome.provider_restriction().is_some());
        if !outcome.provider_policy_refusal()
            && (provider_refusal || (fences_breaker_evidence && outcome.breaker_failure()))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn is_permanent(kind: ProviderRestrictionKind) -> bool {
    matches!(
        kind,
        ProviderRestrictionKind::Auth
            | ProviderRestrictionKind::ModelRemoved
            | ProviderRestrictionKind::ModelMismatch
    )
}

fn next_automatic_probe_at(now: i64, completed_probes: i64) -> i64 {
    let delay_index = usize::try_from(completed_probes)
        .unwrap_or(0)
        .min(AUTOMATIC_PROBE_BACKOFF_MS.len() - 1);
    now.saturating_add(AUTOMATIC_PROBE_BACKOFF_MS[delay_index])
}

fn provider_held() -> Error {
    Error::new(
        ErrorCode::ProviderHeld,
        "provider scope is held pending owner correction or an eligible probe",
    )
}

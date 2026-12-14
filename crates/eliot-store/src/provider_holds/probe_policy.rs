//! Shared probe eligibility, timing and backoff.
use super::*;

pub(super) const AUTOMATIC_PROBE_BACKOFF_MS: [i64; 3] = [60_000, 300_000, 1_800_000];
pub(super) const BACKGROUND_PROBE_DEFER_MS: i64 = 300_000;
pub(super) const PROVIDER_HOLD_RELEASE_BATCH: usize = 64;

// Selection and admission use the same clock and custody fences. A retained
// saturated counter can lack a deadline. An unknown outcome never times out.
// ?1 = now, ?2 = legacy counter ceiling, ?3 = background deferral cutoff.
pub(crate) const PROBE_DUE: &str = "h.state='held' AND h.probe_command IS NULL
    AND h.task_probe_op IS NULL AND h.probe_outcome_unknown=0 AND h.retry_after IS NULL
    AND ((h.kind IN ('rate_limit','quota','outage','breaker')
          AND (h.next_probe_at<=?1 OR (h.next_probe_at IS NULL AND h.automatic_probes>=?2
               AND (h.task_only=1 OR h.probe_profile IS NOT NULL)))
          AND (h.updated_at<h.next_probe_at OR h.updated_at<=?3))
      OR (h.task_only=1 AND h.kind='auth' AND h.next_probe_at<=?1))";

pub(crate) fn probe_times(now: i64) -> [i64; 3] {
    [
        now,
        i64::from(core::MAX_AUTOMATIC_PROVIDER_PROBES),
        now.saturating_sub(BACKGROUND_PROBE_DEFER_MS),
    ]
}

// Recheck the same eligibility at claim time after releasing the scan lock.
pub(crate) fn recoverable_provider_tasks() -> String {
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

pub(super) fn background_probe_due(conn: &Connection, scope: &str, now: i64) -> Result<bool> {
    let [now, ceiling, cutoff] = probe_times(now);
    conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM provider_holds h WHERE scope=?4 AND kind!='auth' AND {PROBE_DUE})"),
        params![now, ceiling, cutoff, scope],
        |row| row.get(0),
    ).map_err(sql_error!())
}

pub(super) fn automatic_probe_paused(hold: &ProviderHold) -> bool {
    // No probe-count budget: unknown-outcome holds wait for the Owner, but
    // counted probes keep resuming at the capped backoff until reset.
    hold.probe_outcome_unknown
}

pub(super) fn supports_turn_probe(kind: ProviderRestrictionKind) -> bool {
    matches!(
        kind,
        ProviderRestrictionKind::RateLimit
            | ProviderRestrictionKind::Quota
            | ProviderRestrictionKind::Outage
            | ProviderRestrictionKind::Breaker
    )
}

pub(super) fn is_permanent(kind: ProviderRestrictionKind) -> bool {
    matches!(
        kind,
        ProviderRestrictionKind::Auth
            | ProviderRestrictionKind::ModelRemoved
            | ProviderRestrictionKind::ModelMismatch
    )
}

pub(super) fn next_automatic_probe_at(now: i64, completed_probes: i64) -> i64 {
    let delay_index = usize::try_from(completed_probes)
        .unwrap_or(0)
        .min(AUTOMATIC_PROBE_BACKOFF_MS.len() - 1);
    now.saturating_add(AUTOMATIC_PROBE_BACKOFF_MS[delay_index])
}

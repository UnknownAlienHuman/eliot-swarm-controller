use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::auth_login::{
    AuthConsoleIdentity, AuthDesktopClaimResponse, AuthDesktopReportRequest,
    AuthDesktopReportResponse, AuthDesktopState, AuthDesktopWork, AuthLoginStatus,
};

const COOLDOWN_MS: i64 = 5 * 60 * 1000;
const CLAIM_TIMEOUT_MS: i64 = 15 * 1000;

impl Store {
    /// Stable login identity for reusing catalogue metadata across daemon runs.
    pub fn catalogue_auth_fingerprint(&self) -> Result<String> {
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT harness, revision, phase, first_seen, attempt, signed_out, resolved
                 FROM harness_auth ORDER BY harness",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, bool>(5)?,
                    row.get::<_, bool>(6)?,
                ))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let digest = canonical::digest_serializable(&rows)?;
        Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
    }

    pub fn request_harness_login(
        &mut self,
        harness: &str,
        revision: Option<&str>,
        manual: bool,
        supported: bool,
        now: i64,
    ) -> Result<AuthLoginStatus> {
        self.ensure_writer_healthy()?;
        let result =
            (|| {
                let tx = self.connection.transaction().map_err(sql_error!())?;
                let previous: Option<(String, String, i64, bool)> = tx.query_row(
                "SELECT revision, phase, retry_at, resolved FROM harness_auth WHERE harness=?1",
                [harness],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            ).optional().map_err(sql_error!())?;
                if let Some(revision) = revision
                    && previous
                        .as_ref()
                        .is_none_or(|row| row.0 != revision || row.3)
                {
                    return Err(Error::new(
                        ErrorCode::StaleItem,
                        "harness sign-in item changed or cleared",
                    ));
                }
                let status = match previous {
                    Some((_, phase, _, _)) if phase == "open" => AuthLoginStatus::Open,
                    Some((_, phase, _, false)) if phase == "unknown" => AuthLoginStatus::Unknown,
                    Some((_, phase, _, _)) if matches!(phase.as_str(), "claimed" | "queued") => {
                        AuthLoginStatus::Queued
                    }
                    Some((_, phase, retry_at, resolved))
                        if !resolved && (!manual || retry_at > now) && phase != "unsupported" =>
                    {
                        AuthLoginStatus::Cooldown
                    }
                    previous => {
                        let new_revision = ulid::Ulid::generate().to_string();
                        let reset = previous.is_none_or(|(_, _, _, resolved)| resolved);
                        let phase = if supported { "queued" } else { "unsupported" };
                        tx.execute(
                        "INSERT INTO harness_auth(harness, revision, phase, first_seen, signed_out)
                         VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT(harness) DO UPDATE SET
                             revision=excluded.revision, phase=excluded.phase, attempt=NULL,
                             first_seen=CASE WHEN ?6 THEN excluded.first_seen ELSE first_seen END,
                             signed_out=CASE WHEN ?6 THEN excluded.signed_out
                                             ELSE signed_out OR excluded.signed_out END,
                             claim_until=0, console_pid=NULL, console_start=NULL, recovered=0,
                             resolved=0",
                        params![harness, new_revision, phase, now, !manual, reset],
                    ).map_err(sql_error!())?;
                        AuthLoginStatus::Queued
                    }
                };
                if !manual {
                    tx.execute(
                        "UPDATE harness_auth SET signed_out=1, first_seen=?2
                     WHERE harness=?1 AND resolved=0 AND signed_out=0",
                        params![harness, now],
                    )
                    .map_err(sql_error!())?;
                }
                commit_transaction(tx, &self.write_faulted)?;
                Ok(status)
            })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn harness_auth_pending(&self, now: i64) -> Result<Vec<AuthDesktopWork>> {
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT harness, revision, phase, retry_at FROM harness_auth
             WHERE resolved=0 AND phase!='unsupported' ORDER BY harness",
            )
            .map_err(sql_error!())?;
        statement
            .query_map([], |row| {
                let phase: String = row.get(2)?;
                let retry_at: i64 = row.get(3)?;
                Ok(AuthDesktopWork {
                    harness: row.get(0)?,
                    revision: row.get(1)?,
                    probe: true,
                    can_claim: phase == "queued" && retry_at <= now,
                })
            })
            .map_err(sql_error!())?
            .collect::<std::result::Result<_, _>>()
            .map_err(sql_error!())
    }

    pub fn successful_harness_logins(
        &self,
        agent: Option<&str>,
        applies: impl Fn(&str, &Value) -> bool,
    ) -> Result<Vec<(String, String)>> {
        // Start with unresolved logins, not a scan of every Agent at every turn.
        let mut stmt = db!(self.connection.prepare_cached(
            "SELECT h.harness,h.revision,a.profile_snapshot
             FROM harness_auth h CROSS JOIN agents a ON a.harness=h.harness
             WHERE h.resolved=0 AND h.signed_out=1 AND a.observe_only=0
               AND (?1 IS NULL OR a.id=?1)
               AND EXISTS (SELECT 1 FROM turns t WHERE t.agent=a.id
                 AND t.state='completed' AND t.outcome='success'
                 AND t.started_at>0 AND t.completed_at>=t.started_at AND t.completed_at>h.first_seen)
             ORDER BY h.harness"
        ));
        let mut rows = db!(stmt.query([agent.map(parse_agent_id).transpose()?]));
        let mut logins = Vec::new();
        while let Some(row) = db!(rows.next()) {
            let harness: String = db!(row.get(0));
            if logins.last().is_none_or(|(name, _)| name != &harness)
                && applies(&harness, &decode_typed_json(&db!(row.get::<_, String>(2)))?)
            {
                logins.push((harness, db!(row.get(1))));
            }
        }
        Ok(logins)
    }

    pub fn claim_harness_login(
        &mut self,
        harness: &str,
        revision: &str,
        now: i64,
    ) -> Result<AuthDesktopClaimResponse> {
        self.ensure_writer_healthy()?;
        let attempt = ulid::Ulid::generate().to_string();
        let start_by_ms = now.saturating_add(CLAIM_TIMEOUT_MS);
        let result = self
            .connection
            .execute(
                "UPDATE harness_auth SET phase='claimed', attempt=?3, retry_at=?4,
                         claim_until=?5, recovered=0
             WHERE harness=?1 AND revision=?2 AND resolved=0 AND phase='queued' AND retry_at<=?6",
                params![
                    harness,
                    revision,
                    attempt,
                    now.saturating_add(COOLDOWN_MS),
                    start_by_ms,
                    now
                ],
            )
            .map_err(sql_error!());
        self.fault_on_persistence_error(&result);
        let claimed = result? == 1;
        Ok(AuthDesktopClaimResponse {
            attempt: claimed.then_some(attempt),
            start_by_ms: claimed.then_some(start_by_ms),
        })
    }

    /// Read the recorded identities that need an OS exit observation. The
    /// caller releases the Store before observing them.
    pub fn harness_login_console_candidates(&self, now: i64) -> Result<Vec<AuthConsoleIdentity>> {
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT console_pid, console_start FROM harness_auth
             WHERE console_pid IS NOT NULL AND console_start IS NOT NULL
               AND (phase='open' OR (phase='claimed' AND claim_until<=?1))",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map([now], |row| {
                Ok(AuthConsoleIdentity {
                    pid: row.get(0)?,
                    start_time: row.get(1)?,
                })
            })
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    /// Recover expired claims without replaying an uncertain sign-in effect.
    pub fn recover_harness_logins(
        &mut self,
        now: i64,
        gone: &[AuthConsoleIdentity],
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self.connection.transaction().map_err(sql_error!())?;
            let expired = {
                let mut statement = tx
                    .prepare_cached(
                        "SELECT harness, phase, resolved, console_pid, console_start FROM harness_auth
                     WHERE phase='open' OR (phase='claimed' AND claim_until<=?1)",
                    )
                    .map_err(sql_error!())?;
                let rows = statement
                    .query_map([now], |row| {
                        let pid: Option<u32> = row.get(3)?;
                        let start_time: Option<i64> = row.get(4)?;
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, bool>(2)?,
                            pid.zip(start_time)
                                .map(|(pid, start_time)| AuthConsoleIdentity { pid, start_time }),
                        ))
                    })
                    .map_err(sql_error!())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            let mut events = Vec::new();
            for (harness, phase, resolved, console) in expired {
                if console.is_some_and(|identity| {
                    !gone
                        .iter()
                        .any(|old| old.pid == identity.pid && old.start_time == identity.start_time)
                }) {
                    continue;
                }
                if !resolved && phase == "claimed" {
                    // A claim may have launched before its process identity was
                    // recorded. Expiry or exact process exit cannot prove that
                    // the external sign-in effect never opened.
                    tx.execute(
                        "UPDATE harness_auth SET phase='unknown', recovered=1, claim_until=0,
                             retry_at=0 WHERE harness=?1",
                        [&harness],
                    )
                    .map_err(sql_error!())?;
                    events.push(insert_daemon_event(
                        &tx,
                        now,
                        "x.user.notify",
                        "user",
                        None,
                        None,
                        json!({"title": "Harness sign-in outcome unknown", "message":
                            format!("The {harness} sign-in claim expired without a confirmed result. Complete sign-in through the vendor so Swarm can verify it.")}),
                    )?);
                    continue;
                }
                tx.execute(
                    "UPDATE harness_auth SET phase='closed', recovered=1, attempt=NULL, claim_until=0,
                         console_pid=NULL, console_start=NULL WHERE harness=?1",
                    [&harness],
                )
                .map_err(sql_error!())?;
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn report_harness_login(
        &mut self,
        report: &AuthDesktopReportRequest,
        now: i64,
    ) -> Result<(AuthDesktopReportResponse, bool, Vec<Event>)> {
        use AuthDesktopState::{Closed, Failed, Open, Prepared, SignedIn, SignedOut};
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self.connection.transaction().map_err(sql_error!())?;
            let changed = match (report.state, report.attempt.as_deref(), report.console) {
                (SignedIn | SignedOut, None, None) => tx.execute(
                    "UPDATE harness_auth
                     SET resolved=?3, signed_out=NOT ?3, first_seen=CASE WHEN ?3 THEN first_seen ELSE ?4 END,
                         phase=CASE WHEN ?3 AND phase='queued' THEN 'closed' ELSE phase END
                     WHERE harness=?1 AND revision=?2 AND resolved=0 AND (?3 OR signed_out=0)",
                    params![
                        report.harness,
                        report.revision,
                        matches!(report.state, SignedIn),
                        now
                    ],
                ),
                (Prepared, Some(attempt), Some(console))
                    if console.pid != 0 && console.start_time > 0 =>
                {
                    tx.execute(
                        "UPDATE harness_auth SET console_pid=?4, console_start=?5
                     WHERE harness=?1 AND revision=?2 AND attempt=?3 AND resolved=0
                         AND phase='claimed' AND claim_until>?6 AND console_pid IS NULL",
                        params![
                            report.harness,
                            report.revision,
                            attempt,
                            console.pid,
                            console.start_time,
                            now
                        ],
                    )
                }
                (Open | Closed | Failed, Some(attempt), None) => {
                    let phase = match report.state {
                        Open => "open",
                        Closed => "closed",
                        _ => "failed",
                    };
                    tx.execute(
                        "UPDATE harness_auth SET phase=?4
                         WHERE harness=?1 AND revision=?2 AND attempt=?3 AND resolved=0
                             AND (?4!='open' OR console_pid IS NOT NULL) AND
                             (phase='claimed' OR (phase='open' AND ?4='closed'))",
                        params![report.harness, report.revision, attempt, phase],
                    )
                }
                _ => {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "incomplete sign-in report binding",
                    ));
                }
            }
            .map_err(sql_error!())?;
            let prepared_replay = if changed == 0
                && let (Prepared, Some(attempt), Some(console)) =
                    (report.state, report.attempt.as_deref(), report.console)
            {
                tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM harness_auth
                     WHERE harness=?1 AND revision=?2 AND attempt=?3 AND resolved=0
                       AND phase='claimed' AND claim_until>?6
                       AND console_pid=?4 AND console_start=?5)",
                    params![
                        report.harness,
                        report.revision,
                        attempt,
                        console.pid,
                        console.start_time,
                        now
                    ],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error!())?
            } else {
                false
            };
            let resolved = changed == 1 && matches!(report.state, SignedIn);
            let mut events = if resolved {
                settle_auth_holds(&tx, &report.harness, now)?
            } else {
                Vec::new()
            };
            if changed == 1 && matches!(report.state, Open) {
                let signed_out: bool = tx
                    .query_row(
                        "SELECT signed_out FROM harness_auth WHERE harness=?1",
                        [&report.harness],
                        |row| row.get(0),
                    )
                    .map_err(sql_error!())?;
                let message = if signed_out {
                    format!(
                        "{} is signed out. The sign-in window is open.",
                        report.harness
                    )
                } else {
                    format!("The {} sign-in window is open.", report.harness)
                };
                events.push(insert_daemon_event(
                    &tx,
                    now,
                    "x.user.notify",
                    "user",
                    None,
                    None,
                    json!({"title":"Harness sign-in", "message":message}),
                )?);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok((
                AuthDesktopReportResponse {
                    accepted: changed == 1 || prepared_replay,
                },
                resolved,
                events,
            ))
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn harness_auth_held(&self, harness: &str) -> Result<bool> {
        Ok(self.harness_auth_revision(harness)?.is_some())
    }

    pub fn harness_auth_revision(&self, harness: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT revision FROM harness_auth
                 WHERE harness=?1 AND resolved=0 AND signed_out=1 AND phase!='unsupported'",
                [harness],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }
}

fn settle_auth_holds(tx: &Transaction<'_>, harness: &str, now: i64) -> Result<Vec<Event>> {
    let mut stmt = db!(tx.prepare(
        "SELECT scope FROM provider_holds WHERE kind='auth' AND json_extract(source,'$.harness')=?1"
    ));
    let scopes = db!(
        db!(stmt.query_map([harness], |row| row.get::<_, String>(0)))
            .collect::<rusqlite::Result<Vec<_>>>()
    );
    let mut events = Vec::new();
    for scope in scopes {
        events.extend(super::provider_holds::clear_route_tx(tx, &scope, now)?);
    }
    Ok(events)
}

//! Read launch outcomes and successful turns for the actual executable.
//! No synthetic Agents, background probes or independent verdict history.
use super::*;
use eliot_core::api::{HarnessCheckOutcome as Outcome, HarnessCheckStatus, SUPPORTED_HARNESSES};

pub(super) fn health(
    db: &Connection,
    harness: &str,
    version: Option<&str>,
) -> Result<Option<HarnessCheckStatus>> {
    let mut agents = db!(db.prepare_cached(
        "SELECT id, json_extract(profile_snapshot,'$.cmd_version') FROM agents
         WHERE harness=?1 AND origin='eliot' AND observe_only=0
           AND json_type(profile_snapshot,'$._harness_check') IS NULL
           AND json_extract(profile_snapshot,'$.cmd_version') IS NOT NULL
         ORDER BY id DESC"
    ));
    let mut rows = db!(agents.query([harness]));
    let mut turns = db!(db.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM turns WHERE agent=?1),
                (SELECT max(completed_at) FROM turns WHERE agent=?1 AND state='completed'
                 AND outcome='success' AND started_at>0 AND completed_at>=started_at)"
    ));
    let mut start = db!(db.prepare_cached(
        "SELECT updated_at, CASE WHEN state IN ('failed','interrupted','rejected')
                   AND (outcome->>'origin'='harness_contract_mismatch'
                     OR outcome->>'code' IN ('native_spawn','native_spawn_refused','native_create',
                     'native_protocol','native_process','native_failure','plugin_runtime','unsupported_protocol_version'))
                    THEN outcome->>'code' END, outcome->>'message'
         FROM commands WHERE target=?1 AND verb='launch'
           AND state IN ('failed','interrupted','rejected','applied')
         ORDER BY created_at DESC LIMIT 1"
    ));
    let mut status = HarnessCheckStatus {
        harness: harness.to_owned(),
        version: version.unwrap_or_default().to_owned(),
        outcome: Outcome::NotUsedYet,
        checked_at: None,
        failure_error: None,
    };
    let mut last_failure = None;
    while let Some(row) = db!(rows.next()) {
        let installed: String = db!(row.get(1));
        if status.version.is_empty() {
            status.version = installed;
        } else if installed != status.version
            && !core::same_harness_version(harness, &installed, &status.version)
        {
            continue;
        }
        let agent: i64 = db!(row.get(0));
        let (used, passed): (bool, Option<i64>) =
            db!(turns.query_row([agent], |r| Ok((r.get(0)?, r.get(1)?))));
        if let Some(at) = passed {
            if status.failure_error.is_none() || Some(at) >= status.checked_at {
                status.outcome = Outcome::Works;
                status.failure_error = None;
                status.checked_at = Some(at);
                break;
            }
            continue;
        }
        // A later turn on an older Agent can clear a failure, too.
        if status.failure_error.is_some() {
            continue;
        }
        if used {
            status.outcome = Outcome::Inconclusive;
        }
        let mut starts = db!(start.query([agent]));
        let Some(start) = db!(starts.next()) else {
            continue;
        };
        // Provider limits, credentials and workspace refusals are not version failures.
        let Some(code) = db!(start.get::<_, Option<String>>(1)) else {
            last_failure = None;
            continue;
        };
        status.outcome = Outcome::Inconclusive;
        let message: Option<String> = db!(start.get(2));
        let error = (code, message.unwrap_or_default());
        let at: i64 = db!(start.get(0));
        if let Some((last, when)) = &last_failure
            && last == &error
        {
            status.outcome = Outcome::Failed;
            status.checked_at = Some(*when);
            let detail = if error.1.is_empty() {
                &error.0
            } else {
                &error.1
            };
            status.failure_error = Some(core::bound_chars(detail, 256).replace(['\r', '\n'], " "));
        }
        last_failure = Some((error, at));
    }
    Ok((!status.version.is_empty()).then_some(status))
}

impl Store {
    pub fn harness_health(
        &self,
        harness: &str,
        version: &str,
    ) -> Result<Option<HarnessCheckStatus>> {
        health(&self.connection, harness, Some(version))
    }

    pub fn list_harness_checks(&self) -> Result<Vec<HarnessCheckStatus>> {
        SUPPORTED_HARNESSES
            .iter()
            .filter_map(|h| health(&self.connection, h, None).transpose())
            .collect()
    }

    pub fn harness_account(&self, harness: &str) -> Result<(Option<bool>, Option<i64>)> {
        Ok(db!(self.connection.query_row(
            "SELECT CASE WHEN EXISTS(SELECT 1 FROM provider_holds WHERE kind='auth'
                            AND json_extract(source,'$.harness')=?1) THEN 0
                         ELSE (SELECT CASE WHEN resolved THEN 1 WHEN signed_out THEN 0 END
                               FROM harness_auth WHERE harness=?1) END,
                    (SELECT min(retry_at) FROM provider_holds WHERE kind='quota'
                     AND json_extract(source,'$.harness')=?1)",
            [harness],
            |r| Ok((r.get(0)?, r.get(1)?))
        )))
    }
}

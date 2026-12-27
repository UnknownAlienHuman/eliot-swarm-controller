//! Probe selection, custody reconciliation and retired route recovery.
use super::*;

fn unresolved_launch_probes(conn: &Connection) -> Result<Vec<(String, String, i64, i64)>> {
    let mut statement = conn
        .prepare_cached(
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
        .map_err(sql_error!())
}

/// A snapshot can nominate retired scopes and compute qualified probe targets.
/// Only the writer can release a Hold or decide that it still needs an Owner.
pub struct ProviderHoldRecovery {
    pub(super) routes: Option<(i64, i64)>,
    pub(super) retired: Vec<(String, String)>,
    pub(super) probe_scopes: String,
}

pub(super) const RESTORABLE_OUTAGES: &str = "SELECT scope FROM provider_holds
    WHERE kind='outage' AND task_only=0 AND state='held'
      AND probe_profile IS NOT NULL AND task_probe_op IS NULL
      AND retry_after IS NULL AND next_probe_at IS NULL
      AND automatic_probes=0 AND probe_outcome_unknown=0
      AND attention_notified=0
    ORDER BY held_since,scope LIMIT 64";

// Qualification results are write-once and retained. Count settled rows, not
// MAX(rowid), since an older pending request can finish out of order.
pub(super) fn recovery_route_version(conn: &Connection) -> Result<Option<(i64, i64)>> {
    if !has_route_holds(conn)? {
        return Ok(None);
    }
    let settled = db!(conn.query_row(
        "SELECT count(*) FROM route_qualifications WHERE result IS NOT NULL",
        [],
        |row| row.get(0),
    ));
    Ok(Some((crate::definitions::routes_revision(conn)?, settled)))
}

pub(super) fn orphaned_holds(
    conn: &Connection,
    now: i64,
    probe_scopes: &str,
) -> Result<Vec<(String, bool)>> {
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

fn require_ended_probe(conn: &Connection, num: i64) -> Result<i64> {
    let Some(agent) = load_agent_by_num(conn, num)? else {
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
    if let Some(blocker) = crate::agent_custody::custody_blocker_tx(conn, num, false, None)? {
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
    Ok(agent.generation)
}

fn linked_probe_send(conn: &Connection, num: i64) -> Result<Option<(String, String, i64)>> {
    conn.query_row(
        "SELECT c.id,c.state,c.generation FROM commands c JOIN commands p ON p.id=c.parent_command
         WHERE c.target=?1 AND c.verb='send' AND c.probe=1 AND c.link_kind='send'
           AND c.ordinal=0 AND p.target=c.target AND p.verb='launch'
           AND json_type(p.args,'$._provider_probe')='text'",
        [num],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .optional()
    .map_err(sql_error!())
}

fn probe_git_open(conn: &Connection, num: i64, generation: i64) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM source_state
         WHERE agent=?1 AND generation=?2 AND source='git' AND state='open')",
        params![num, generation],
        |row| row.get(0),
    )))
}

impl Store {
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
            row.map(|id| (id, crate::format_agent_id(id)))
                .map_err(sql_error!())
        })
        .collect()
    }

    /// Discover work on a snapshot. A blocked or already settled probe
    /// needs no writer while the deletion preflight waits for custody.
    pub fn ended_provider_probe_work(&self, agent_id: &str) -> Result<(bool, Option<i64>)> {
        let _snapshot = self.begin_projection()?;
        let conn = &self.connection;
        let num = parse_agent_id(agent_id)?;
        let generation = require_ended_probe(conn, num)?;
        let reconcile = match linked_probe_send(conn, num)? {
            Some((id, state, _)) => {
                matches!(state.as_str(), "accepted" | "queued") || probe_hold(conn, &id)?.is_some()
            }
            None => false,
        };
        Ok((
            reconcile,
            probe_git_open(conn, num, generation)?.then_some(generation),
        ))
    }

    /// A lost probe can retain an open Git observer. Recheck custody and the
    /// exact generation under the single writer before closing it.
    pub fn close_ended_provider_probe_git(
        &mut self,
        agent_id: &str,
        generation: i64,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let num = parse_agent_id(agent_id)?;
        if require_ended_probe(&self.connection, num)? != generation {
            return Err(Error::new(
                ErrorCode::Busy,
                "provider probe generation changed",
            ));
        }
        if !probe_git_open(&self.connection, num, generation)? {
            return Ok(Vec::new());
        }
        self.set_git_source_status(agent_id, generation, "stale", true, now)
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
            require_ended_probe(&tx, num)?;
            let linked = linked_probe_send(&tx, num)?;
            let mut events = Vec::new();
            if let Some((id, state, generation)) = linked {
                if matches!(state.as_str(), "accepted" | "queued") {
                    crate::cancel_pending_command_tx(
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
    pub fn has_unresolved_launch_probes(&self) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(!unresolved_launch_probes(&self.connection)?.is_empty())
    }

    pub fn pause_unresolved_launch_probes(&mut self, now: i64) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self.connection.transaction().map_err(sql_error!())?;
            let candidates = unresolved_launch_probes(&tx)?;
            let mut events = Vec::with_capacity(candidates.len());
            for (scope, id, target, generation) in candidates {
                let agent = crate::format_agent_id(target);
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

    pub fn provider_hold_recovery(&self, now: i64) -> Result<Option<ProviderHoldRecovery>> {
        let _snapshot = self.begin_projection()?;
        let conn = &self.connection;
        let needs_routes = has_route_sensitive_hold(conn)?;
        let restore = db!(conn.query_row(
            &format!("SELECT EXISTS({RESTORABLE_OUTAGES})"),
            [],
            |row| { row.get::<_, bool>(0) }
        ));
        // Only a route-sensitive Hold can retire or match a probe scope.
        // Otherwise check orphans once without parsing qualification history.
        // Every actual writer plan still needs the full scopes for its recheck.
        if !needs_routes && !restore && orphaned_holds(conn, now, "[]")?.is_empty() {
            return Ok(None);
        }
        let routes = recovery_route_version(conn)?;
        let mut retired = Vec::new();
        let mut probe_scopes = String::from("[]");
        if let Some((revision, _)) = routes
            && let Some(definition) = crate::definitions::routes(conn)?.definition
        {
            if needs_routes {
                retired = removed_route_holds(conn, revision, &definition)?;
            }
            let probes = qualified_probe_routes(conn, revision, &definition)?;
            probe_scopes = encode_json(&probes.keys().collect::<Vec<_>>())?;
        }
        if needs_routes
            && retired.is_empty()
            && !restore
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

    pub fn due_provider_tasks(&self, now: i64) -> Result<Vec<(String, Option<String>)>> {
        self.ensure_committed_reads()?;
        let [now, cutoff] = probe_times(now);
        let mut stmt = db!(self.connection.prepare_cached(&format!(
            "SELECT t.id,h.scope {} ORDER BY h.next_probe_at,t.updated_at,t.id",
            recoverable_provider_tasks()
        )));
        let rows = db!(stmt.query_map(
            params![now, cutoff, crate::tasks::CYBER_POLICY_WAIT],
            |row| Ok((row.get(0)?, row.get(1)?))
        ));
        Ok(db!(rows.collect::<rusqlite::Result<Vec<_>>>()))
    }

    /// Linked SEND admission claims the exact Hold before launch dispatch.
    pub fn due_provider_probes(&self, now: i64) -> Result<Vec<ProviderProbeCandidate>> {
        self.ensure_committed_reads()?;
        let [now, cutoff] = probe_times(now);
        let mut statement = db!(self.connection.prepare_cached(&format!(
            "SELECT scope, probe_profile, task_only FROM provider_holds h
             WHERE {PROBE_DUE} AND kind!='auth' AND (task_only=1 OR probe_profile IS NOT NULL)
             ORDER BY next_probe_at, scope"
        )));
        let mut rows = db!(statement.query(params![now, cutoff]));
        let mut due = Vec::new();
        let mut routes_by_scope = None;
        while let Some(row) = db!(rows.next()) {
            let scope: String = db!(row.get(0));
            let routes = match &mut routes_by_scope {
                Some(routes) => routes,
                empty @ None => empty.insert(standalone_probe_routes(&self.connection)?),
            };
            let route = routes.remove(&scope);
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
            let event = crate::insert_daemon_event(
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
}

pub(crate) fn recover_removed_route_holds_tx(
    tx: &Transaction<'_>,
    now: i64,
) -> Result<Vec<core::Event>> {
    let accepted = crate::definitions::routes(tx)?;
    match accepted.definition {
        Some(routes) => release_removed_route_holds_tx(tx, accepted.routes_rev, &routes, now),
        None => Ok(Vec::new()),
    }
}

pub(crate) fn release_removed_route_holds_tx(
    tx: &Transaction<'_>,
    revision: i64,
    routes: &core::api::RoutesDefinition,
    now: i64,
) -> Result<Vec<core::Event>> {
    if !has_route_sensitive_hold(tx)? {
        return Ok(Vec::new());
    }
    let retired = removed_route_holds(tx, revision, routes)?;
    release_retired_holds_tx(tx, &retired, now)
}

// A Stop proof settles custody. The Attempt still retains its route binding.
// A parked Attempt can resume after the route returns. Only an untimed
// outage can retire with history, and only after every writer has settled.
pub(super) const UNUSED_ROUTE_HOLD: &str = "WHERE scope=?1 AND task_only=1 AND mapped_scope IS NULL
               AND kind IN ('outage','breaker','rate_limit','quota') AND state='held'
               AND probe_command IS NULL AND task_probe_op IS NULL AND probe_outcome_unknown=0
               AND NOT EXISTS(SELECT 1 FROM tasks WHERE provider_wait_scope=?1 AND status='held')
               AND NOT EXISTS (SELECT 1 FROM agents a WHERE a.observe_only=0
                   AND (a.capacity_generation IS NOT NULL OR a.state NOT IN ('failed','stopped','lost'))
                   AND json_extract(a.profile_snapshot,'$.accepted_route_binding.route_id')=?2)
               AND NOT EXISTS (SELECT 1 FROM task_attempts a
                   WHERE json_extract(a.route_binding_json,'$.route_id')=?2
                     AND NOT EXISTS (
                       SELECT 1 FROM tasks t JOIN task_attempt_custody c ON c.task_id=t.id
                       WHERE provider_holds.kind='outage' AND provider_holds.retry_after IS NULL
                         AND t.id=a.task_id AND t.status IN ('done','cancelled')
                         AND a.status='stopped' AND c.gen=a.gen AND c.attempt_id=a.attempt_id
                         AND json_extract(c.stop_proof_json,'$.kind') IN ('process_exited','confirmed_absent')
                         AND COALESCE(c.turn_start_state,'') NOT IN ('sending','unknown')
                         AND NOT EXISTS (SELECT 1 FROM task_remote_runtimes r
                             WHERE r.swarm_task_id=t.id AND r.gen=a.gen AND r.attempt_id=a.attempt_id
                               AND r.terminal_id IS NULL)
                         AND NOT EXISTS (SELECT 1 FROM task_runtime_intents i
                             WHERE i.task_id=t.id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                               AND i.state IN ('planned','sending','unknown')
                               AND NOT (t.status='cancelled' AND i.state='planned'
                                   AND i.kind IN ('start','revision_changed')))))";

// Necessary for either UNUSED_ROUTE_HOLD or a qualification-dependent
// missing_target in orphaned_holds. The latter includes mapped Holds.
fn has_route_sensitive_hold(conn: &Connection) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM provider_holds WHERE task_only=1 AND state='held'
           AND scope GLOB 'route:*'
           AND kind IN ('outage','breaker','rate_limit','quota')
           AND task_probe_op IS NULL AND probe_outcome_unknown=0)",
        [],
        |row| row.get(0),
    )))
}

/// Use retained qualification evidence to recover the exact Hold scopes of
/// routes absent from the accepted definition.
fn removed_route_holds(
    conn: &Connection,
    revision: i64,
    routes: &core::api::RoutesDefinition,
) -> Result<Vec<(String, String)>> {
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

#[cfg(test)]
#[test]
fn retired_outage_requires_terminal_custody_again_at_release() {
    crate::store_regression_tests::register_test_harness_metadata();
    let path = std::env::temp_dir().join(format!("swarm-route-{}.db", ulid::Ulid::generate()));
    let mut store = Store::open(&path).unwrap();
    let tx = store.connection.transaction().unwrap();
    let target = json!({"route_id":"old","harness":"fixture","model":"model",
        "account_id":"account","process_profile_id":"profile","process_profile_rev":"rev"});
    let result = json!({"binding":{"target":target,"version":"1"},"checked_at_ms":1});
    let qualification: core::api::RouteQualification =
        serde_json::from_value(result.clone()).unwrap();
    let binding = qualification.binding.accepted_route(1).unwrap();
    let scope = binding.scope().unwrap();
    tx.execute(
        "INSERT INTO route_qualifications(request_id,route_id,target,result) VALUES ('q','old',?1,?2)",
        params![target.to_string(), result.to_string()],
    ).unwrap();
    tx.execute(
        "INSERT INTO provider_holds(scope,kind,state,task_only,updated_at,held_since,next_probe_at)
         VALUES (?1,'outage','held',1,1,1,2)",
        [&scope],
    )
    .unwrap();
    tx.execute_batch(
        "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,project_id,
             budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,created_at,updated_at)
         VALUES ('t',1,1,'cancelled','fixture','[]','change','direct',0,'[]','project','t',1,0,0,'{}',1,1);",
    ).unwrap();
    tx.execute(
        "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
             budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
         VALUES ('t',1,'a',1,'executor',1,'stopped','spent','observed',1,?1,1,1)",
        [encode_json(&binding).unwrap()],
    )
    .unwrap();
    let eligible = || removed_route_holds(&tx, 2, &core::api::RoutesDefinition::default()).unwrap();
    assert!(eligible().is_empty());
    tx.execute_batch(
        r#"INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,stop_proof_json,updated_at)
           VALUES ('t',1,'a','task','{"kind":"confirmed_absent","observed_at_ms":2}',2);
           INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,state,scope_json,created_at,updated_at)
           VALUES ('edit','t',1,1,'a','revision_changed','planned','{}',1,1);"#,
    ).unwrap();
    let plan = eligible();
    assert_eq!(plan, [(scope, "old".to_owned())]);
    for change in [
        "UPDATE task_attempts SET status='parked'",
        "UPDATE task_attempts SET status='stopped'; UPDATE task_runtime_intents SET state='unknown'",
        "UPDATE task_runtime_intents SET state='applied'; UPDATE tasks SET status='running'",
        "UPDATE tasks SET status='done'; UPDATE provider_holds SET kind='quota'",
    ] {
        tx.execute_batch(change).unwrap();
        assert!(eligible().is_empty());
        assert!(release_retired_holds_tx(&tx, &plan, 3).unwrap().is_empty());
    }
    tx.execute_batch("UPDATE provider_holds SET kind='outage'")
        .unwrap();
    let events = release_retired_holds_tx(&tx, &plan, 4).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].data["reason"], "route_retired");
    assert!(release_retired_holds_tx(&tx, &plan, 5).unwrap().is_empty());
    drop(tx);
    drop(store);
    std::fs::remove_file(path).unwrap();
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
        let accepted = crate::definitions::routes(conn)?;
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
        if let Some(qualification) = crate::definitions::latest_qualification(conn, &route.id)?
            && qualification.refusal.is_none()
            && qualification.binding.target.matches_route(route)
            && let Some(binding) = qualification.binding.accepted_route(revision)
        {
            bindings.insert(binding.scope()?, binding);
        }
    }
    Ok(bindings)
}

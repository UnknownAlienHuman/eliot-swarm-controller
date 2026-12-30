//! Usage comes from the turn row, not from counting journal events.
mod assignment;
pub(super) use assignment::send_assignment_usage;

use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::harness::{
    MAX_QUOTA_USAGE_WINDOWS, QuotaUsageSplit, QuotaWindowBounds, QuotaWindowUsage,
};
use eliot_core::api::{
    AgentUsageTurn, FirstCallInput, MAX_FIRST_CALL_TURNS, MAX_NATIVE_CHILD_TURN_MARKERS,
    MAX_USAGE_RECENT_TURNS, NativeChildTurnMarker, PROFILE_FIRST_CALL_WINDOW,
    ProfileFirstCallInput, ProfileNativeChildUsage, ProjectUsageView, SessionCostTotal,
    SessionFacts, TurnCounterTotals, TurnExpenditure, UsageCost, UsageRoleSummary,
    UsageSummaryRequest, UsageSummaryResponse, UsageTurn,
};
use rusqlite::{Connection, params};
use std::collections::BTreeMap;

#[derive(Default)]
struct ProfileNativeChildAccum {
    sampled_turns: usize,
    turns_with_children: usize,
    turns_without_children: usize,
    turns_with_unknown_children: usize,
    tokens_with_children: Vec<i64>,
    tokens_without_children: Vec<i64>,
}

fn median_tokens(tokens: &mut [i64]) -> Option<i64> {
    if tokens.is_empty() {
        return None;
    }
    tokens.sort_unstable();
    let middle = tokens.len() / 2;
    if tokens.len().is_multiple_of(2) {
        Some(((i128::from(tokens[middle - 1]) + i128::from(tokens[middle])) / 2) as i64)
    } else {
        Some(tokens[middle])
    }
}

const QUOTA_ROUTE_MATCH: &str = "
    a.harness = ?1 AND a.profile = ?2 AND a.observe_only = 0
    AND json_extract(a.profile_snapshot, '$.native_route_identity') = ?4
    AND json_extract(a.profile_snapshot, '$.account') IS json_extract(?3, '$.account')
    AND json_extract(a.profile_snapshot, '$.auth_integration') IS json_extract(?3, '$.auth_integration')
    AND json_extract(a.profile_snapshot, '$.route_binding') IS json_extract(?3, '$.route_binding')
    AND json_extract(a.profile_snapshot, '$.local_provider') IS json_extract(?3, '$.local_provider')
    AND json_extract(a.profile_snapshot, '$.proxy') IS json_extract(?3, '$.proxy')
    AND json_extract(a.profile_snapshot, '$.api_key_env') IS json_extract(?3, '$.api_key_env')
    AND json_extract(a.profile_snapshot, '$.cmd') IS json_extract(?3, '$.cmd')";

// Keep the native report for late updates, pricing and turn detail. Normalize
// once per row using the same harness metadata as turn.get.
pub(crate) fn register(conn: &Connection) -> Result<()> {
    use rusqlite::functions::FunctionFlags;
    db!(conn.create_scalar_function(
        "normalized_usage",
        2,
        FunctionFlags::SQLITE_DETERMINISTIC | FunctionFlags::SQLITE_UTF8,
        |ctx| {
            let Some(raw) = ctx.get::<Option<String>>(0)? else {
                return Ok(None::<String>);
            };
            let harness = ctx.get::<String>(1)?;
            let usage = decode_turn_usage(&raw, &harness)
                .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))?;
            serde_json::to_string(&usage)
                .map(Some)
                .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))
        }
    ));
    Ok(())
}

const TOKEN_SUMS: &str = "COUNT(*), COALESCE(MAX(u->>'total_tokens' IS NULL),0),
    SUM(u->>'input_tokens'), SUM(u->>'output_tokens'), SUM(u->>'reasoning_tokens'),
    SUM(u->>'thinking_tokens'), SUM(u->>'cache_read_tokens'), SUM(u->>'cache_write_tokens'),
    SUM(u->>'total_tokens')";

fn read_totals(row: &rusqlite::Row<'_>, i: usize) -> rusqlite::Result<TurnExpenditure> {
    Ok(TurnExpenditure {
        turns_counted: row.get::<_, i64>(i)? as usize,
        unknown: row.get(i + 1)?,
        totals: TurnCounterTotals {
            input_tokens: row.get(i + 2)?,
            output_tokens: row.get(i + 3)?,
            reasoning_tokens: row.get(i + 4)?,
            thinking_tokens: row.get(i + 5)?,
            cache_read_tokens: row.get(i + 6)?,
            cache_write_tokens: row.get(i + 7)?,
            total_tokens: row.get(i + 8)?,
        },
    })
}

pub(crate) fn manager_at_sql(agent: &str, observed_at: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM agents AS child INDEXED BY autonomy_child_creation
                 WHERE child.parent = {agent} AND child.created_at <= {observed_at})"
    )
}

const SCOPED: &str = "FROM json_each(?1) p
    CROSS JOIN turns t ON t.agent = p.value->>0 AND t.generation = p.value->>1
    JOIN agents a ON a.id = t.agent";
const HAS_CHILDREN: &str = "CASE
    WHEN EXISTS (SELECT 1 FROM native_child_registrations r WHERE r.parent=t.agent
        AND r.parent_generation=t.generation AND r.parent_turn_id=t.turn_id) THEN 1
    WHEN NOT EXISTS (SELECT 1 FROM native_child_registrations r WHERE r.parent=t.agent
        AND r.parent_generation=t.generation AND r.parent_turn_id IS NULL) THEN 0 END";

fn turn_totals(conn: &Connection, pairs: &str) -> Result<TurnExpenditure> {
    Ok(db!(conn.query_row(
        &format!(
            "WITH reports AS MATERIALIZED (
            SELECT CASE WHEN t.state='completed' THEN normalized_usage(t.usage,a.harness) END u
            {SCOPED})
         SELECT {TOKEN_SUMS} FROM reports"
        ),
        [pairs],
        |row| read_totals(row, 0)
    )))
}

pub(super) fn overview_project_usage(
    conn: &Connection,
    project: &str,
    bound: i64,
    (root, scope, slf): (Option<i64>, Option<&str>, bool),
) -> Result<ProjectUsageView> {
    let mut query = db!(conn.prepare_cached(&format!(
        "SELECT a.id FROM agents a WHERE a.project=?1 AND {} ORDER BY a.id LIMIT ?2",
        overview::member_sql("a", 3, 4, 5)
    )));
    let mut ids = db!(db!(query
        .query_map(params![project, bound + 1, root, scope, slf], |r| r
            .get::<_, i64>(0)))
    .collect::<rusqlite::Result<Vec<_>>>());
    let truncated = ids.len() as i64 > bound;
    ids.truncate(bound as usize);
    let pairs = generations(conn, &ids)?;
    Ok(ProjectUsageView {
        agents_included: ids.len(),
        generations_included: pairs.len(),
        truncated,
        turns: turn_totals(conn, &encode_json(&pairs)?)?,
    })
}

fn generations(conn: &Connection, ids: &[i64]) -> Result<Vec<(i64, i64)>> {
    let mut stmt = db!(conn.prepare_cached(
        "WITH ids AS (SELECT value FROM json_each(?1))
         SELECT id,generation FROM agents WHERE id IN ids
         UNION SELECT agent,generation FROM turns WHERE agent IN ids
         UNION SELECT agent,generation FROM session_usage WHERE agent IN ids"
    ));
    let rows = db!(stmt.query_map([encode_json(&ids)?], |r| Ok((r.get(0)?, r.get(1)?))));
    Ok(db!(rows.collect::<rusqlite::Result<_>>()))
}

impl Store {
    /// Filter before applying the selector bound. Only the caller's own
    /// generation and an explicitly named generation are pinned.
    pub fn summarize_usage(
        &self,
        scope: UsageSummaryRequest,
        caller: Option<(&str, i64)>,
    ) -> Result<UsageSummaryResponse> {
        scope.validate()?;
        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let caller = caller
            .map(|(id, generation)| {
                let agent = self
                    .get_agent(id)?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "caller not found"))?;
                if agent.generation != generation {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "caller generation changed",
                    ));
                }
                Ok((parse_agent_id(id)?, agent))
            })
            .transpose()?;
        let target = scope
            .agent
            .as_deref()
            .or(scope.root.as_deref())
            .map(parse_agent_id)
            .transpose()?;
        if let Some(id) = target
            && load_agent_record(conn, id)?.is_none()
        {
            return Err(Error::new(
                ErrorCode::NotFound,
                format!("Agent {} was not found", format_agent_id(id)),
            ));
        }
        let bound = self.hierarchy_limits.max_selector_targets as usize;
        let mut ids = if let Some(project) = &scope.project {
            let mut stmt =
                db!(conn.prepare_cached("SELECT id FROM agents WHERE project=?1 ORDER BY id"));
            db!(db!(stmt.query_map([project], |r| r.get(0)))
                .collect::<rusqlite::Result<Vec<i64>>>())
        } else if scope.root.is_some() {
            hierarchy::subtree_member_nums(conn, target.unwrap(), i64::MAX)?
        } else {
            let generation = caller
                .as_ref()
                .filter(|(id, _)| Some(*id) == target)
                .map(|(_, agent)| agent.generation)
                .or(scope.generation);
            let mut stmt = db!(conn.prepare_cached(
                "WITH RECURSIVE native(id) AS (
                    SELECT ?1 UNION SELECT r.child FROM native_child_registrations r
                    JOIN native n ON r.parent=n.id
                    WHERE n.id<>?1 OR ?2 IS NULL OR r.parent_generation=?2)
                 SELECT id FROM native ORDER BY id<>?1, id"
            ));
            db!(
                db!(stmt.query_map(params![target, generation], |r| r.get(0)))
                    .collect::<rusqlite::Result<Vec<i64>>>()
            )
        };
        if let Some((_, agent)) = &caller {
            let mut allowed = Vec::new();
            for id in ids {
                if self.agent_in_scope(agent, &format_agent_id(id))? {
                    allowed.push(id);
                    if allowed.len() > bound {
                        break;
                    }
                }
            }
            ids = allowed;
        }
        let truncated = ids.len() > bound;
        ids.truncate(bound);
        let mut pairs = generations(conn, &ids)?;
        pairs.retain(|(id, generation)| {
            (Some(*id) != target || scope.generation.is_none_or(|g| g == *generation))
                && caller
                    .as_ref()
                    .is_none_or(|(num, agent)| id != num || *generation == agent.generation)
        });
        let encoded = encode_json(&pairs)?;
        let observed_native_agents = db!(conn.query_row(
            "SELECT COUNT(*) FROM agents WHERE id IN (SELECT value FROM json_each(?1))
             AND origin='native' AND observe_only=1",
            [encode_json(&ids)?],
            |r| r.get::<_, i64>(0).map(|n| n as usize)
        ));
        let native_child_registrations_unbound = db!(conn.query_row(
            "SELECT COUNT(*) FROM json_each(?1) p CROSS JOIN native_child_registrations r
             ON r.parent=p.value->>0 AND r.parent_generation=p.value->>1 WHERE r.parent_turn_id IS NULL",
             [&encoded], |r| r.get::<_,i64>(0).map(|n|n as usize)));
        let order = "ORDER BY COALESCE(t.completed_at,t.started_at,0) DESC, t.agent DESC, t.generation DESC, t.turn_id DESC";
        let mut stmt = db!(conn.prepare_cached(&format!(
            "SELECT 'a'||t.agent,t.generation,t.turn_id,t.usage->>'first_call_input_tokens'
             {SCOPED} WHERE t.state='completed' AND t.usage->>'first_call_input_tokens'>=0
             {order} LIMIT ?2"
        )));
        let mut first_calls = db!(db!(stmt.query_map(
            params![encoded, MAX_FIRST_CALL_TURNS as i64 + 1],
            |r| Ok(FirstCallInput {
                agent: r.get(0)?,
                generation: r.get(1)?,
                turn_id: r.get(2)?,
                input_tokens: r.get(3)?,
            })
        ))
        .collect::<rusqlite::Result<Vec<_>>>());
        let first_calls_truncated = first_calls.len() > MAX_FIRST_CALL_TURNS;
        first_calls.truncate(MAX_FIRST_CALL_TURNS);
        let mut stmt = db!(conn.prepare_cached(&format!(
            "SELECT 'a'||t.agent,t.generation,t.turn_id,{HAS_CHILDREN} {SCOPED} {order} LIMIT ?2"
        )));
        let mut native_child_turns = db!(db!(stmt.query_map(
            params![encoded, MAX_NATIVE_CHILD_TURN_MARKERS as i64 + 1],
            |r| Ok(NativeChildTurnMarker {
                agent: r.get(0)?,
                generation: r.get(1)?,
                turn_id: r.get(2)?,
                has_native_children: r.get(3)?,
            })
        ))
        .collect::<rusqlite::Result<Vec<_>>>());
        let native_child_turns_truncated = native_child_turns.len() > MAX_NATIVE_CHILD_TURN_MARKERS;
        native_child_turns.truncate(MAX_NATIVE_CHILD_TURN_MARKERS);
        let mut stmt = db!(conn.prepare_cached(&format!(
            "SELECT 'a'||t.agent,t.generation,t.turn_id,t.state,t.status,t.outcome,t.resolution_source,
                    a.harness,t.effective_model,t.usage,
                    EXISTS(SELECT 1 FROM native_child_registrations r WHERE r.child=t.agent)
             {SCOPED} ORDER BY t.insertion_seq DESC LIMIT ?2")));
        let mut rows = db!(stmt.query(params![encoded, MAX_USAGE_RECENT_TURNS as i64 + 1]));
        let mut recent_turns = Vec::new();
        while let Some(r) = db!(rows.next()) {
            let state = parse_enum(&db!(r.get::<_, String>(3)), "turn state")?;
            let resolution = db!(r.get::<_, Option<String>>(6))
                .as_deref()
                .map(|s| parse_enum(s, "turn resolution source"))
                .transpose()?;
            let usage = db!(r.get::<_, Option<String>>(9))
                .as_deref()
                .map(decode_reported_turn_usage)
                .transpose()?;
            recent_turns.push(AgentUsageTurn {
                agent: db!(r.get(0)),
                generation: db!(r.get(1)),
                native_child: db!(r.get(10)),
                turn: UsageTurn {
                    turn_id: db!(r.get(2)),
                    state,
                    outcome: decode_turn_outcome(
                        &db!(r.get::<_, String>(7)),
                        state,
                        db!(r.get::<_, Option<String>>(4)).as_deref(),
                        db!(r.get::<_, Option<String>>(5)).as_deref(),
                        resolution,
                    )?,
                    model: db!(r.get(8)),
                    tokens: TurnCounterTotals::from_reported(usage.as_ref()),
                    cost: UsageCost::from_reported(usage.as_ref()),
                },
            });
        }
        let recent_turns_truncated = recent_turns.len() > MAX_USAGE_RECENT_TURNS;
        recent_turns.truncate(MAX_USAGE_RECENT_TURNS);
        let (swarm_mcp, swarm_mcp_truncated) = self.swarm_mcp_turn_usage(&pairs)?;
        Ok(UsageSummaryResponse {
            scope,
            agents_included: ids.len(),
            generations_included: pairs.len(),
            observed_native_agents,
            truncated,
            turns: turn_totals(conn, &encoded)?,
            sessions: sessions(conn, &encoded)?,
            by_role: roles(conn, &encoded)?,
            first_calls,
            first_calls_truncated,
            native_child_turns,
            native_child_turns_truncated,
            native_child_registrations_unbound,
            swarm_mcp,
            swarm_mcp_truncated,
            recent_turns,
            recent_turns_truncated,
        })
    }

    /// Attribute retained native turn units to one named profile's frozen
    /// route selectors and current Agent generations. Older generations are
    /// excluded because their immutable route snapshots are not retained.
    pub fn summarize_quota_usage(
        &self,
        harness: &str,
        profile_name: &str,
        snapshot: &serde_json::Value,
        windows: &[QuotaWindowBounds],
    ) -> Result<Vec<QuotaWindowUsage>> {
        self.ensure_committed_reads()?;
        if windows.len() > MAX_QUOTA_USAGE_WINDOWS {
            return Err(eliot_core::Error::new(
                ErrorCode::Invalid,
                "quota usage window count exceeds its bound",
            ));
        }
        for window in windows {
            window.validate()?;
        }
        let route_identity = snapshot
            .get("native_route_identity")
            .and_then(serde_json::Value::as_str)
            .filter(|identity| !identity.trim().is_empty());
        let snapshot_json = encode_json(snapshot)?;
        let sql = format!("WITH RECURSIVE matching_turns AS MATERIALIZED (
                SELECT t.agent, t.turn_id, normalized_usage(t.usage,a.harness) u,
                       c.id command_id, t.native_trigger IS NOT NULL AND t.start_command_id IS NULL native_commandless
                  FROM agents a JOIN turns t ON t.agent=a.id AND t.generation=a.generation
                  LEFT JOIN commands c ON c.id=t.start_command_id AND c.target=t.agent
                    AND c.generation=t.generation AND c.turn_id=t.turn_id AND c.verb='send' AND c.state='applied'
                 WHERE {QUOTA_ROUTE_MATCH} AND t.state='completed'
                   AND t.started_at BETWEEN ?5 AND ?6 AND t.completed_at BETWEEN ?5 AND ?6
                   AND t.started_at<=t.completed_at
            ), chain(agent,turn_id,id,depth) AS (
                SELECT agent,turn_id,command_id,0 FROM matching_turns WHERE command_id IS NOT NULL
                UNION ALL SELECT chain.agent,chain.turn_id,c.parent_command,chain.depth+1
                  FROM chain JOIN commands c ON c.id=chain.id
                 WHERE chain.depth<64 AND c.parent_command IS NOT NULL
            ), origins AS MATERIALIZED (
                SELECT t.agent,t.turn_id,t.u,CASE
                    WHEN t.command_id IS NULL AND t.native_commandless THEN 'automation'
                    WHEN t.command_id IS NULL THEN 'unattributed'
                    WHEN MAX(c.verb IN ('rule','timer.run','rule.catch_up') OR json_extract(c.cause,'$.rule') IS NOT NULL
                        OR (c.verb='switch' AND (json_extract(c.args,'$.owner_automation')=1 OR json_extract(c.args,'$.session_growth_authority') IS NOT NULL)))
                        OR MAX(c.principal LIKE 'agent:%') THEN 'automation'
                    WHEN MAX(c.parent_command IS NULL)=0 THEN 'unattributed'
                    WHEN MAX(CASE WHEN chain.depth=0 THEN c.principal END)='owner' THEN 'owner'
                    ELSE 'other' END origin
                  FROM matching_turns t LEFT JOIN chain USING(agent,turn_id) LEFT JOIN commands c ON c.id=chain.id
                 GROUP BY t.agent,t.turn_id
            ) SELECT origin,{TOKEN_SUMS} FROM origins GROUP BY origin");
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let mut result = Vec::with_capacity(windows.len());
        for window in windows {
            let mut usage = QuotaWindowUsage {
                label: window.label.clone(),
                starts_at_ms: window.starts_at_ms,
                through_ms: window.through_ms,
                by_origin: None,
            };
            if let (Some(start), Some(identity)) = (window.starts_at_ms, route_identity) {
                let mut by_origin = QuotaUsageSplit::default();
                let mut rows = db!(statement.query(params![
                    harness,
                    profile_name,
                    snapshot_json,
                    identity,
                    start,
                    window.through_ms
                ]));
                while let Some(row) = db!(rows.next()) {
                    let origin = db!(row.get::<_, String>(0));
                    let totals = db!(read_totals(row, 1));
                    match origin.as_str() {
                        "owner" => by_origin.owner = totals,
                        "automation" => by_origin.automation = totals,
                        "other" => by_origin.other = totals,
                        _ => by_origin.unattributed = totals,
                    }
                }
                usage.by_origin = Some(by_origin);
            }
            result.push(usage);
        }
        Ok(result)
    }

    /// Compare parent turns over the newest retained profile samples.
    pub fn doctor_usage_summaries(
        &self,
    ) -> Result<(
        Vec<ProfileFirstCallInput>,
        bool,
        Vec<ProfileNativeChildUsage>,
        bool,
    )> {
        let mut query = db!(self.connection.prepare_cached(&format!(
            "SELECT a.profile, a.harness, a.profile_snapshot->>'mcp', t.usage, {HAS_CHILDREN},
                    t.state FROM (SELECT rowid AS seq,agent,generation,turn_id,state,usage
                                  FROM turns ORDER BY rowid DESC LIMIT ?1) t
             LEFT JOIN agents a ON a.id=t.agent AND a.generation=t.generation AND a.origin='eliot'
             ORDER BY t.seq DESC"
        )));
        let mut rows = db!(query.query([PROFILE_FIRST_CALL_WINDOW as i64 + 1]));
        let mut truncated = false;
        let mut by_first_call = BTreeMap::new();
        let mut by_profile = BTreeMap::new();
        for index in 0..=PROFILE_FIRST_CALL_WINDOW {
            let Some(row) = db!(rows.next()) else {
                break;
            };
            if index == PROFILE_FIRST_CALL_WINDOW {
                truncated = true;
                break;
            }
            let Some(profile) = db!(row.get::<_, Option<String>>(0)) else {
                continue;
            };
            if db!(row.get::<_, String>(5)) != "completed" {
                continue;
            }
            let harness = db!(row.get::<_, String>(1));
            let mcp_policy = db!(row.get::<_, Option<String>>(2));
            let has_children = db!(row.get::<_, Option<bool>>(4));
            let usage = db!(row.get::<_, Option<String>>(3))
                .as_deref()
                .map(|u| decode_turn_usage(u, &harness))
                .transpose()?;
            if let Some(input) = usage.as_ref().and_then(|u| u.first_call_input_tokens) {
                let (sum, count) = by_first_call
                    .entry((profile.clone(), harness.clone(), mcp_policy.clone()))
                    .or_insert((0_i128, 0));
                *sum += i128::from(input);
                *count += 1;
            }
            let sample = by_profile
                .entry((profile, harness, mcp_policy))
                .or_insert_with(ProfileNativeChildAccum::default);
            sample.sampled_turns += 1;
            match has_children {
                Some(true) => sample.turns_with_children += 1,
                Some(false) => sample.turns_without_children += 1,
                None => sample.turns_with_unknown_children += 1,
            }
            let Some(usage) = usage else {
                continue;
            };
            if !matches!(usage.scope.as_deref(), Some("turn" | "main_loop_turn")) {
                continue;
            }
            let Some(tokens) = usage.reported_total() else {
                continue;
            };
            match has_children {
                Some(true) => sample.tokens_with_children.push(tokens),
                Some(false) => sample.tokens_without_children.push(tokens),
                None => {}
            }
        }
        let profile_first_calls = by_first_call
            .into_iter()
            .map(
                |((profile, harness, mcp_policy), (sum, count))| ProfileFirstCallInput {
                    profile,
                    harness,
                    mcp_policy,
                    sampled_turns: count,
                    average_input_tokens: (sum / count as i128) as i64,
                },
            )
            .collect();
        let profile_native_child_usage = by_profile
            .into_iter()
            .map(|((profile, harness, mcp_policy), mut sample)| {
                let median_parent_tokens_with_children =
                    median_tokens(&mut sample.tokens_with_children);
                let median_parent_tokens_without_children =
                    median_tokens(&mut sample.tokens_without_children);
                ProfileNativeChildUsage {
                    profile,
                    harness,
                    mcp_policy,
                    sampled_turns: sample.sampled_turns,
                    turns_with_children: sample.turns_with_children,
                    turns_without_children: sample.turns_without_children,
                    turns_with_unknown_children: sample.turns_with_unknown_children,
                    token_samples_with_children: sample.tokens_with_children.len(),
                    median_parent_tokens_with_children,
                    token_samples_without_children: sample.tokens_without_children.len(),
                    median_parent_tokens_without_children,
                }
            })
            .collect();
        Ok((
            profile_first_calls,
            truncated,
            profile_native_child_usage,
            truncated,
        ))
    }
}

fn roles(conn: &Connection, pairs: &str) -> Result<UsageRoleSummary> {
    let mut result = UsageRoleSummary::default();
    let manager = manager_at_sql("t.agent", "COALESCE(t.completed_at,t.started_at,0)");
    let context_role = manager_at_sql("e.agent", "e.ts");
    let mut query = db!(conn.prepare_cached(&format!(
        "WITH turns_by_role AS MATERIALIZED (
             SELECT {manager} AS manager, normalized_usage(t.usage,a.harness) u
             {SCOPED} WHERE t.state='completed'
         ), samples AS (
             SELECT manager, u->>'input_tokens' fresh, u->>'cache_read_tokens' cached,
                    u->>'output_tokens' output, NULL context FROM turns_by_role
             UNION ALL
             SELECT {context_role},NULL,NULL,NULL,e.data->>'$.usage.context_used_tokens'
             FROM json_each(?1) p CROSS JOIN events e
               ON e.agent=p.value->>0 AND e.generation=p.value->>1
             WHERE e.kind='session.usage'
               AND e.data->>'$.usage.context_used_tokens' BETWEEN 0 AND
                   COALESCE(e.data->>'$.usage.context_window_tokens',9223372036854775807)
         )
         SELECT manager, SUM(CASE WHEN fresh IS NOT NULL OR cached IS NOT NULL
                                   THEN COALESCE(fresh,0)+COALESCE(cached,0) END),
                SUM(output), CAST(AVG(context) AS INTEGER)
         FROM samples GROUP BY manager"
    )));
    let mut rows = db!(query.query([pairs]));
    while let Some(row) = db!(rows.next()) {
        let role = if db!(row.get(0)) {
            &mut result.managers
        } else {
            &mut result.executors
        };
        role.input_tokens = db!(row.get(1));
        role.output_tokens = db!(row.get(2));
        role.average_context_tokens = db!(row.get(3));
    }
    Ok(result)
}

// A resumed native session reports cumulative values again. Keep only the
// last value supplied for each counter and unit; never add these to turns.
fn sessions(conn: &Connection, pairs: &str) -> Result<SessionFacts> {
    let mut query = db!(conn.prepare_cached(
        "SELECT s.agent,s.native_scope,s.native_ref,s.snapshot,a.harness
         FROM json_each(?1) p CROSS JOIN session_usage s
           ON s.agent=p.value->>0 AND s.generation=p.value->>1
         JOIN agents a ON a.id=s.agent WHERE s.native_scope IS NOT NULL ORDER BY s.generation"
    ));
    let mut rows = db!(query.query([pairs]));
    let mut tokens = BTreeMap::new();
    let mut costs = BTreeMap::new();
    while let Some(row) = db!(rows.next()) {
        let usage =
            decode_session_usage(&db!(row.get::<_, String>(3)), &db!(row.get::<_, String>(4)))?;
        let mut source = usage.source.unwrap_or_default();
        if let Some(i) = source.find('/') {
            source.truncate(i);
        }
        let key = (
            db!(row.get::<_, i64>(0)),
            db!(row.get::<_, String>(1)),
            db!(row.get::<_, String>(2)),
            source,
        );
        if let Some(cost) = usage.cumulative_cost
            && let (Some(unit), Some(amount)) = (cost.unit, cost.amount)
        {
            costs.insert((unit, key.clone()), amount);
        }
        if let Some(t) = usage.cumulative_tokens {
            let last = tokens.entry(key).or_insert_with(TurnCounterTotals::default);
            last.input_tokens = t.input_tokens.or(last.input_tokens);
            last.output_tokens = t.output_tokens.or(last.output_tokens);
            last.cache_read_tokens = t.cache_read_tokens.or(last.cache_read_tokens);
            last.cache_write_tokens = t.cache_write_tokens.or(last.cache_write_tokens);
        }
    }
    let mut result = SessionFacts::default();
    for t in tokens.values() {
        result.cumulative_tokens.add(t);
    }
    let mut by_unit = BTreeMap::new();
    for ((unit, _), amount) in costs {
        *by_unit.entry(unit).or_insert(0.0) += amount;
    }
    result.cost_by_unit = by_unit
        .into_iter()
        .map(|(unit, total_amount)| SessionCostTotal { unit, total_amount })
        .collect();
    Ok(result)
}

//! Historical Agent Goal readback after the Task cutover.

use super::*;
use eliot_core::api::{
    GoalCounters, GoalDefinition, GoalMarkerState, GoalMode, GoalRoundMarker, GoalStatus, GoalView,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct GoalStatePersist {
    status: GoalStatus,
    #[serde(default)]
    counters: GoalCounters,
    #[serde(default)]
    transferred_turns: i64,
    cadence_anchor_ms: Option<i64>,
    paused_reason: Option<String>,
    blocked_reason: Option<String>,
    scope_base: Option<core::api::GoalScopeBase>,
    cost_base: Option<GoalCostBase>,
}

#[derive(Deserialize)]
struct GoalCostBase {
    observed_at: Option<i64>,
}

struct GoalRow {
    agent_num: i64,
    mode: String,
    generation: i64,
    revision: i64,
    definition: GoalDefinition,
    state: GoalStatePersist,
    last_round_key: Option<String>,
    updated_at: i64,
}

impl Store {
    pub fn goal_get(&self, agent: &str, mode: &str) -> Result<Option<GoalView>> {
        self.ensure_committed_reads()?;
        require_eliot_mode(mode)?;
        let agent_num = parse_agent_id(agent)?;
        load_goal_row(&self.connection, agent_num, mode)?
            .map(|row| goal_view_on(&self.connection, row))
            .transpose()
    }
}

fn goal_view_on(connection: &Connection, row: GoalRow) -> Result<GoalView> {
    let turn_count = count_turns(connection, row.agent_num, row.generation)?;
    let mut counters = row.state.counters.clone();
    counters.turns_used = counters.turns_used.max(
        row.state
            .transferred_turns
            .saturating_add(turn_count.saturating_sub(counters.turns_at_set)),
    );
    let round_marker = display_goal_marker(connection, row.agent_num, &row.mode, row.generation)?;
    let cost_status = goal_cost_status(&row.definition, &counters);
    Ok(GoalView {
        agent: format!("a{}", row.agent_num),
        mode: if row.mode == "eliot" {
            GoalMode::Eliot
        } else {
            GoalMode::Native
        },
        generation: row.generation,
        revision: row.revision,
        cadence_anchor_ms: row.state.cadence_anchor_ms,
        status: row.state.status,
        paused_reason: row.state.paused_reason,
        blocked_reason: row.state.blocked_reason,
        definition: row.definition,
        counters,
        scope_start: row
            .state
            .scope_base
            .as_ref()
            .map(core::api::GoalScopeBase::start),
        cost_status,
        cost_baseline_observed_at: row
            .state
            .cost_base
            .as_ref()
            .and_then(|base| base.observed_at),
        last_round_key: row.last_round_key,
        round_marker,
        updated_at: row.updated_at,
    })
}

/// A retained running marker has no live driver. Its outcome remains unknown.
fn display_goal_marker(
    connection: &Connection,
    agent_num: i64,
    mode: &str,
    generation: i64,
) -> Result<Option<GoalRoundMarker>> {
    let burned: Option<(i64, String, i64, i64)> = connection
        .query_row(
            "SELECT round_key, round_key_kind, revision, updated_at FROM goal_markers
             WHERE agent = ?1 AND mode = ?2 AND generation = ?3
             ORDER BY updated_at DESC, round_key DESC LIMIT 1",
            params![agent_num, mode, generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    Ok(
        burned.map(|(round_key, kind, revision, updated_at)| GoalRoundMarker {
            round_key: format!("{kind}:{round_key}"),
            generation,
            revision,
            state: GoalMarkerState::Unknown,
            updated_at,
        }),
    )
}

fn load_goal_row(connection: &Connection, agent_num: i64, mode: &str) -> Result<Option<GoalRow>> {
    connection
        .query_row(
            "SELECT agent, mode, generation, revision, definition, state,
                    last_round_key, updated_at
             FROM goals WHERE agent = ?1 AND mode = ?2",
            params![agent_num, mode],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, i64>(7)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?
        .map(
            |(agent, mode, generation, revision, definition, state, last_round_key, updated_at)| {
                let definition: GoalDefinition =
                    serde_json::from_str(&definition).map_err(|error| {
                        Error::new(ErrorCode::Internal, format!("invalid stored goal: {error}"))
                    })?;
                let state: GoalStatePersist = serde_json::from_str(&state).map_err(|error| {
                    Error::new(
                        ErrorCode::Internal,
                        format!("invalid stored goal state: {error}"),
                    )
                })?;
                Ok(GoalRow {
                    agent_num: agent,
                    mode,
                    generation,
                    revision,
                    definition,
                    state,
                    last_round_key,
                    updated_at,
                })
            },
        )
        .transpose()
}

fn count_turns(connection: &Connection, agent_num: i64, generation: i64) -> Result<i64> {
    connection
        .query_row(
            "SELECT COUNT(*) FROM turns WHERE agent = ?1 AND generation = ?2",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn goal_cost_status(definition: &GoalDefinition, counters: &GoalCounters) -> String {
    let Some(limit) = &definition.max_cost else {
        return "untracked".to_owned();
    };
    match counters.cost_spent_micros {
        Some(spent) => format!(
            "last recorded cost {}.{:06} {} (accounting only)",
            spent / 1_000_000,
            spent % 1_000_000,
            limit.unit
        ),
        None => "no retained cost observation (accounting only)".to_owned(),
    }
}

fn require_eliot_mode(mode: &str) -> Result<()> {
    if mode != "eliot" {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "native Goal mode is not supported by the installed harness plugins",
        ));
    }
    Ok(())
}

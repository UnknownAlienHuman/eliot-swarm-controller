//! Historical Agent Goal readback after the Task cutover.

mod drain;

use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    GoalCounters, GoalDefinition, GoalMarkerState, GoalMode, GoalRoundCloseRequest,
    GoalRoundCloseResponse, GoalRoundMarker, GoalRoundRequest, GoalRoundResponse, GoalStatus,
    GoalView,
};
use serde::{Deserialize, Serialize};

pub(crate) const COMPLETION_DEFERRAL_LIMIT_REASON: &str = "unsuccessful_turn_deferral_limit";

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
    assignment_cause: Option<core::EventCause>,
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

#[derive(Deserialize)]
struct GoalRoundRecord {
    outcome: StoredGoalRoundOutcome,
}

#[derive(Serialize, Deserialize)]
enum StoredGoalRoundOutcome {
    Running,
    Finished(Box<GoalRoundResponse>),
    Failed(Error),
}

fn goal_set_digest(agent: &str, mode: &str, definition: &GoalDefinition) -> Result<Vec<u8>> {
    canonical::digest(&json!({
        "agent": agent,
        "mode": mode,
        "definition": definition,
    }))
}

fn replay_goal_write<T: serde::de::DeserializeOwned>(
    tx: &Connection,
    id: &str,
    principal: &str,
    method: &str,
    payload_digest: &[u8],
) -> Result<Option<T>> {
    if command_binding(tx, id)?.is_some() {
        return Err(Error::new(
            ErrorCode::IdConflict,
            format!("{method} id is already used by a command"),
        ));
    }
    crate::ensure_no_digest_id(tx, id, "write id is already used by a completion digest")?;
    let Some((old_principal, old_method, old_digest, old_result)) = write_binding(tx, id)? else {
        return Ok(None);
    };
    if old_principal != principal || old_method != method || old_digest != payload_digest {
        return Err(Error::new(
            ErrorCode::IdConflict,
            format!("{method} id is bound to another principal, method, or payload"),
        ));
    }
    let value: T = serde_json::from_value(decode_json(&old_result)?)
        .map_err(|error| Error::new(ErrorCode::Internal, error.to_string()))?;
    Ok(Some(value))
}

/// Retention uses the same serialized variant as the live reservation DTO.
pub(super) fn goal_round_running_outcome_json() -> Result<String> {
    encode_json(&StoredGoalRoundOutcome::Running)
}

fn goal_round_digest(request: &GoalRoundRequest) -> Result<Vec<u8>> {
    canonical::digest(&json!({
        "agent": request.agent, "mode": request.mode.as_str(),
        "idle_seq": request.idle_seq, "slot": request.slot,
    }))
}

impl Store {
    pub fn goal_set_replay(
        &self,
        agent: &str,
        mode: &str,
        id: &str,
        principal: &str,
        definition: &GoalDefinition,
    ) -> Result<Option<GoalView>> {
        self.ensure_committed_reads()?;
        let digest = goal_set_digest(agent, mode, definition)?;
        replay_goal_write(&self.connection, id, principal, "goal.set", &digest)
    }

    pub fn goal_state_replay(
        &self,
        id: &str,
        principal: &str,
        method: &str,
        payload: &Value,
    ) -> Result<Option<GoalView>> {
        self.ensure_committed_reads()?;
        replay_goal_write(
            &self.connection,
            id,
            principal,
            method,
            &canonical::digest(payload)?,
        )
    }

    pub fn goal_round_close_replay(
        &self,
        request: &GoalRoundCloseRequest,
    ) -> Result<Option<GoalRoundCloseResponse>> {
        self.ensure_committed_reads()?;
        let digest = canonical::digest(&json!({
            "agent": request.agent, "round": request.round,
            "generation": request.generation, "revision": request.revision,
        }))?;
        replay_goal_write(
            &self.connection,
            &request.id,
            "owner",
            "goal.round.close",
            &digest,
        )
    }

    pub fn goal_round_replay(
        &self,
        principal: &str,
        request: &GoalRoundRequest,
        now: i64,
    ) -> Result<Option<GoalRoundResponse>> {
        self.ensure_committed_reads()?;
        let Some(record) = replay_goal_write::<GoalRoundRecord>(
            &self.connection,
            &request.id,
            principal,
            "goal.round",
            &goal_round_digest(request)?,
        )?
        else {
            validate_id_age(&request.id, now)?;
            return Ok(None);
        };
        match record.outcome {
            StoredGoalRoundOutcome::Finished(response) => {
                request.validate_response(&response)?;
                Ok(Some(*response))
            }
            StoredGoalRoundOutcome::Failed(error) => Err(error),
            StoredGoalRoundOutcome::Running => Err(Error::new(
                ErrorCode::Unknown,
                "goal round ended without a retained result",
            )),
        }
    }

    pub fn goal_get(&self, agent: &str, mode: &str) -> Result<Option<GoalView>> {
        self.ensure_committed_reads()?;
        require_eliot_mode(mode)?;
        let agent_num = parse_agent_id(agent)?;
        load_goal_row(&self.connection, agent_num, mode)?
            .map(|row| self.goal_view(row))
            .transpose()
    }

    pub fn launch_goal_definition(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<GoalDefinition>> {
        self.ensure_committed_reads()?;
        let agent_num = parse_agent_id(agent)?;
        Ok(
            load_goal_row(&self.connection, agent_num, GoalMode::Eliot.as_str())?
                .filter(|row| row.generation == generation && row.state.assignment_cause.is_some())
                .map(|row| row.definition),
        )
    }

    /// Render one Goal row with a live turn count and its unresolved round
    /// marker (the live in-flight round if any, else this generation's
    /// latest unknown marker).
    fn goal_view(&self, row: GoalRow) -> Result<GoalView> {
        goal_view_on(&self.connection, &self.goal_holder, row)
    }
}

fn goal_view_on(connection: &Connection, goal_holder: &str, row: GoalRow) -> Result<GoalView> {
    let turn_count = count_turns(connection, row.agent_num, row.generation)?;
    let mut counters = row.state.counters.clone();
    counters.turns_used = counters.turns_used.max(
        row.state
            .transferred_turns
            .saturating_add(turn_count.saturating_sub(counters.turns_at_set)),
    );
    let round_marker = display_goal_marker(
        connection,
        goal_holder,
        row.agent_num,
        &row.mode,
        row.generation,
    )?;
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

/// The live in-flight marker if one exists, else this generation's
/// latest unknown marker (crashed `running` rows read as `unknown`).
/// Revision bumps never hide it.
fn display_goal_marker(
    connection: &Connection,
    holder: &str,
    agent_num: i64,
    mode: &str,
    generation: i64,
) -> Result<Option<GoalRoundMarker>> {
    let live: Option<(i64, String, i64, i64, i64)> = connection
        .query_row(
            "SELECT round_key, round_key_kind, generation, revision, updated_at
             FROM goal_markers
             WHERE agent = ?1 AND mode = ?2 AND state = 'running' AND holder = ?3
             LIMIT 1",
            params![agent_num, mode, holder],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?;
    if let Some((round_key, kind, generation, revision, updated_at)) = live {
        return Ok(Some(GoalRoundMarker {
            round_key: format!("{kind}:{round_key}"),
            generation,
            revision,
            state: GoalMarkerState::Running,
            updated_at,
        }));
    }
    let burned: Option<(i64, String, i64, i64)> = connection
        .query_row(
            "SELECT round_key, round_key_kind, revision, updated_at FROM goal_markers
             WHERE agent = ?1 AND mode = ?2 AND generation = ?3
               AND (state = 'unknown' OR holder <> ?4)
             ORDER BY updated_at DESC, round_key DESC LIMIT 1",
            params![agent_num, mode, generation, holder],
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

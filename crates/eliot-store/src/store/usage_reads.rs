use super::*;

/// One heavy episode row for the fleet readback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeavyWindowRow {
    pub agent: String,
    pub generation: i64,
    pub data: Value,
}

pub(crate) const HEAVY_ROLLUP_EPISODES: i64 = 201;

impl Store {
    /// Latest retained `session.usage` snapshot for one Agent generation, or
    /// `None` when no session fact was ever committed. Only the latest
    /// snapshot is retained: older and duplicate snapshots never replace it.
    pub fn get_session_usage(&self, agent: &str, generation: i64) -> Result<Option<SessionUsage>> {
        let agent_num = parse_agent_id(agent)?;
        let snapshot: Option<(String, String)> = self
            .connection
            .query_row(
                "SELECT s.snapshot, a.harness FROM session_usage s JOIN agents a ON a.id = s.agent
                 WHERE s.agent = ?1 AND s.generation = ?2",
                params![agent_num, generation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        snapshot
            .map(|(value, harness)| decode_session_usage(&value, &harness))
            .transpose()
    }
    /// Heavy-work rollup for one Agent generation, or `None` when no heavy
    /// episode was ever recorded. The count is exact; the CPU total sums the
    /// latest 201 episodes so one pathological agent cannot stall a fleet
    /// page. Malformed own-journal data fails loud as internal, never quiet.
    pub fn heavy_rollup(&self, agent: &str, generation: i64) -> Result<Option<HeavySummaryView>> {
        let agent_num = parse_agent_id(agent)?;
        let count: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind = 'activity.heavy' AND agent = ?1 AND generation = ?2",
                params![agent_num, generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if count <= 0 {
            return Ok(None);
        }
        let mut statement = self
            .connection
            .prepare(
                "SELECT data FROM events WHERE kind = 'activity.heavy' AND agent = ?1 AND generation = ?2 ORDER BY seq DESC LIMIT ?3",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, HEAVY_ROLLUP_EPISODES],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        project_heavy_rollup(
            count,
            rows.map(|row| {
                serde_json::from_str(&row.map_err(sql_error!())?).map_err(heavy_rollup_error)
            }),
        )
    }
}

#[derive(serde::Deserialize)]
pub(crate) struct HeavyRollupEpisode {
    category: Option<Value>,
    ended_at: Option<Value>,
    cpu_ms: u64,
}

pub(crate) fn heavy_rollup_error(_: serde_json::Error) -> Error {
    Error::new(ErrorCode::Internal, "heavy episode data is malformed")
}

pub(crate) fn project_heavy_rollup(
    count: i64,
    rows: impl IntoIterator<Item = Result<HeavyRollupEpisode>>,
) -> Result<Option<HeavySummaryView>> {
    if count <= 0 {
        return Ok(None);
    }
    let mut latest_category = None;
    let mut latest_ended_at = None;
    let mut total_cpu_ms: u64 = 0;
    for row in rows {
        let episode = row?;
        if latest_category.is_none() {
            latest_category = episode
                .category
                .as_ref()
                .and_then(Value::as_str)
                .map(str::to_owned);
            latest_ended_at = episode.ended_at.as_ref().and_then(Value::as_i64);
        }
        total_cpu_ms = total_cpu_ms.saturating_add(episode.cpu_ms);
    }
    let Some(category) = latest_category.filter(|category| !category.trim().is_empty()) else {
        return Err(Error::new(
            ErrorCode::Internal,
            "heavy episode data is malformed",
        ));
    };
    Ok(Some(HeavySummaryView {
        episodes: count as u64,
        latest_category: Some(category),
        latest_ended_at,
        total_cpu_ms,
    }))
}

impl Store {
    /// Read only the fresh tail of the quota event index.
    pub fn stream_quotas(
        &self,
        now: i64,
    ) -> Result<std::collections::HashMap<String, core::api::harness::QuotaObservation>> {
        let since = now - core::api::HARNESS_READ_TTL_MS as i64;
        let mut stmt = db!(self.connection.prepare_cached(
            "SELECT e.ts, a.harness, json_extract(e.data,'$.observation')
             FROM events e JOIN agents a ON a.id=e.agent
             WHERE e.kind='quota.observed' ORDER BY e.seq DESC"
        ));
        let mut rows = db!(stmt.query([]));
        let mut quotas = std::collections::HashMap::new();
        while let Some(row) = db!(rows.next()) {
            if db!(row.get::<_, i64>(0)) < since {
                break;
            }
            let harness: String = db!(row.get(1));
            if let std::collections::hash_map::Entry::Vacant(slot) = quotas.entry(harness) {
                let raw: String = db!(row.get(2));
                let q: core::api::harness::QuotaObservation = decode_typed_json(&raw)?;
                if q.observed_at_ms >= since {
                    slot.insert(q);
                }
            }
        }
        Ok(quotas)
    }

    /// Bounded heavy episodes in a window, newest first. The row cap keeps
    /// one pathological fleet from stalling the readback; `truncated` names
    /// the cut. Agent filters carry `"a<num>"` ids validated by the caller.
    pub fn heavy_episodes(
        &self,
        agents: Option<&[String]>,
        generation: Option<i64>,
        since: i64,
        limit: usize,
    ) -> Result<(Vec<HeavyWindowRow>, bool)> {
        let mut sql = String::from(
            "SELECT agent, generation, data FROM events WHERE kind = 'activity.heavy' AND ts >= ?1",
        );
        let mut nums = Vec::new();
        if let Some(agents) = agents {
            if agents.is_empty() {
                return Ok((Vec::new(), false));
            }
            for agent in agents {
                nums.push(parse_agent_id(agent)?);
            }
            let placeholders = nums
                .iter()
                .enumerate()
                .map(|(index, _)| format!("?{}", index + 2))
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" AND agent IN ({placeholders})"));
        }
        let generation_index = nums.len() + 2;
        if generation.is_some() {
            sql.push_str(&format!(" AND generation = ?{generation_index}"));
        }
        sql.push_str(" ORDER BY seq DESC LIMIT ?");
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let mut params: Vec<&dyn rusqlite::ToSql> = vec![&since];
        // `params!` cannot spell a dynamic list; bind positionally instead.
        let mut bound: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
        for num in &nums {
            bound.push(Box::new(*num));
        }
        if let Some(generation) = generation {
            bound.push(Box::new(generation));
        }
        let cap = limit.saturating_add(1);
        bound.push(Box::new(i64::try_from(cap).unwrap_or(i64::MAX)));
        for value in &bound {
            params.push(value.as_ref());
        }
        let rows = statement
            .query_map(params.as_slice(), |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(sql_error!())?;
        let mut episodes = Vec::new();
        for row in rows {
            let (agent, generation, raw) = row.map_err(sql_error!())?;
            let data: Value = serde_json::from_str(&raw)
                .map_err(|_| Error::new(ErrorCode::Internal, "heavy episode data is malformed"))?;
            episodes.push(HeavyWindowRow {
                agent: format_agent_id(agent),
                generation,
                data,
            });
        }
        let truncated = episodes.len() > limit;
        episodes.truncate(limit);
        Ok((episodes, truncated))
    }
}

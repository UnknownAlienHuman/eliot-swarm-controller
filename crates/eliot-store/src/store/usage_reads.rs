use super::*;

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
}

use super::*;

impl Store {
    /// Maximum removed sequence visible to the same filter used for replay.
    /// `None` selects the whole journal; an empty named set matches no Agent.
    pub fn event_replay_floor(
        &self,
        agents: Option<&[i64]>,
        kinds: &[&str],
        sources: &[&str],
        var_scopes: &[&str],
    ) -> Result<i64> {
        let journal_floor = retention::coverage_pruned_through(&self.connection)?;
        if journal_floor == 0 || (agents.is_none() && kinds.is_empty() && sources.is_empty()) {
            return Ok(journal_floor);
        }
        let placeholders = |count: usize| vec!["?"; count].join(",");
        let mut sql = String::from("SELECT COALESCE(MAX(seq), 0) FROM event_prune_coverage WHERE ");
        let mut values = Vec::<rusqlite::types::Value>::new();
        match agents {
            None => sql.push_str("agent = 0"),
            Some(agents) => {
                sql.push_str(&format!("(agent IN ({})", placeholders(agents.len())));
                values.extend(agents.iter().copied().map(Into::into));
                if !var_scopes.is_empty() {
                    sql.push_str(&format!(
                        " OR (agent = -1 AND var_scope IN ({}))",
                        placeholders(var_scopes.len())
                    ));
                    values.extend(var_scopes.iter().map(|scope| (*scope).to_owned().into()));
                }
                sql.push(')');
            }
        }
        for (column, names) in [("kind", kinds), ("source", sources)] {
            if !names.is_empty() {
                sql.push_str(&format!(
                    " AND ({column} = '' OR {column} IN ({}))",
                    placeholders(names.len())
                ));
                values.extend(names.iter().map(|name| (*name).to_owned().into()));
            }
        }
        self.connection
            .query_row(&sql, rusqlite::params_from_iter(values), |row| row.get(0))
            .map_err(sql_error!())
    }
}

/// Retain only the filter keys and highest removed sequence per key. The
/// indexed Agent key 0 summarizes all rows for kind/source-only filters;
/// -1 holds Agent-less variable facts for scoped Agent replay.
pub(super) fn record_event_pruning_tx(
    tx: &Transaction<'_>,
    predicate: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<usize> {
    tx.execute(
        &format!(
            "WITH removed AS MATERIALIZED (
                SELECT agent, kind, source, seq, CASE
                    WHEN agent IS NULL AND kind = 'var.changed'
                    THEN json_extract(data, '$.scope')
                END AS var_scope
                FROM events WHERE {predicate}
             )
             INSERT INTO event_prune_coverage (agent, kind, source, var_scope, seq)
             SELECT 0, kind, source, '', MAX(seq)
             FROM removed GROUP BY kind, source
             UNION ALL
             SELECT COALESCE(agent, -1), kind, source, COALESCE(var_scope, ''), MAX(seq)
             FROM removed WHERE agent IS NOT NULL OR var_scope IS NOT NULL
             GROUP BY agent, kind, source, var_scope
             ON CONFLICT (agent, kind, source, var_scope)
             DO UPDATE SET seq = MAX(event_prune_coverage.seq, excluded.seq)"
        ),
        params,
    )
}

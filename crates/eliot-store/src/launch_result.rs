use super::*;
use eliot_core::ErrorCode;

impl Store {
    /// The author model for the exact successful turn, from its native model
    /// evidence or its retained effective model. Some adapters learn the model
    /// only from assistant messages after the turn starts.
    pub fn review_author_model(&self, event: &Event) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let (Some(agent), Some(generation), Some(turn)) = (
            event.agent.as_deref(),
            event.generation,
            event.data["turn_id"].as_str(),
        ) else {
            return Ok(None);
        };
        let completed = match event.kind.as_str() {
            "turn.completed" => event.seq,
            "project.worktree.check.passed" => {
                let Some(seq) = event.data["completion_seq"].as_i64() else {
                    return Ok(None);
                };
                seq
            }
            _ => return Ok(None),
        };
        if completed <= 0 || completed > event.seq {
            return Ok(None);
        }
        self.connection
            .prepare_cached(
                "SELECT COALESCE((
                     SELECT json_extract(recent.data, '$.model')
                     FROM (
                         SELECT seq, kind, source, data FROM events INDEXED BY owner_inbox_turn_events
                         WHERE agent=?1 AND generation=?2 AND seq<?4
                           AND json_type(data, '$.turn_id')='text'
                           AND CAST(json_extract(data, '$.turn_id') AS TEXT)=?3
                         ORDER BY seq DESC LIMIT 512
                     ) recent
                     WHERE recent.kind IN ('turn.model_observed', 'message.completed')
                       AND recent.source<>'daemon'
                       AND json_type(recent.data, '$.model')='text'
                       AND json_extract(recent.data, '$.model_output') IS NOT 0
                     ORDER BY recent.seq DESC LIMIT 1
                 ), t.effective_model)
                 FROM turns t
                 WHERE t.agent=?1 AND t.generation=?2 AND t.turn_id=?3 AND t.outcome='success'",
            )
            .map_err(sql_error!())?
            .query_row(
                params![parse_agent_id(agent)?, generation, turn, completed],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
            .map_err(sql_error!())
    }

    pub fn pending_project_check_obligations(&self, after: i64, limit: i64) -> Result<Vec<Event>> {
        let mut statement = self.connection.prepare(
            "SELECT e.seq,e.ts,e.kind,e.agent,e.generation,e.source,e.native_id,e.data,e.subject,e.cause
             FROM project_check_obligations o JOIN events e ON e.seq=o.completion_seq
             WHERE o.state='not_started' AND o.completion_seq>?1
             ORDER BY o.completion_seq LIMIT ?2",
        ).map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, limit.clamp(1, 256)], event_record_from_row)
            .map_err(sql_error!())?;
        rows.map(|row| event_from_record(row.map_err(sql_error!())?))
            .collect()
    }

    pub fn claim_project_check_obligation(&mut self, event: &Event) -> Result<bool> {
        self.ensure_writer_healthy()?;
        let changed = self.connection.execute(
            "UPDATE project_check_obligations SET state='checker_started'
             WHERE completion_seq=?1 AND state='not_started' AND agent=(SELECT id FROM agents WHERE id=?2)
               AND generation=?3 AND turn_id=?4 AND fingerprint=?5",
            params![event.seq, parse_agent_id(event.agent.as_deref().unwrap_or_default())?, event.generation.unwrap_or_default(), event.data["turn_id"].as_str().unwrap_or_default(), event.data["worktree"]["fingerprint"].as_str().unwrap_or_default()],
        ).map_err(sql_error!())?;
        Ok(changed == 1)
    }

    pub fn settle_project_check_obligation(
        &mut self,
        event: &Event,
        outcome: &str,
        now: i64,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        if !matches!(outcome, "unknown" | "stale" | "refused" | "passed") {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid project check obligation outcome",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        settle_project_check_obligation_tx(&tx, event, outcome, now)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(())
    }

    pub fn abandon_started_project_check_obligations(&mut self, now: i64) -> Result<()> {
        self.ensure_writer_healthy()?;
        self.connection.execute(
            "UPDATE project_check_obligations SET state='settled',outcome='unknown',settled_at=?1
             WHERE state='checker_started'",
            [now],
        ).map_err(sql_error!())?;
        Ok(())
    }

    pub fn has_project_worktree_check_outcome(&self, event: &Event) -> Result<bool> {
        let (Some(agent), Some(generation)) = (event.agent.as_deref(), event.generation) else {
            return Ok(false);
        };
        worktree_check_outcome_exists(
            &self.connection,
            parse_agent_id(agent)?,
            generation,
            event.seq,
        )
    }

    pub fn project_check_unknown_blocks_fingerprint(
        &self,
        agent: &str,
        generation: i64,
        fingerprint: &str,
    ) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(
               SELECT 1 FROM project_check_obligations o
               WHERE o.agent=?1 AND o.generation=?2 AND o.state='settled'
                 AND o.outcome='unknown' AND o.fingerprint=?3
             )",
                params![parse_agent_id(agent)?, generation, fingerprint],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub fn record_project_worktree_check_outcome(
        &mut self,
        event: &Event,
        project: &str,
        changed_fingerprint: Option<&str>,
        now: i64,
    ) -> Result<Change<()>> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let empty = Change {
            value: (),
            events: Vec::new(),
        };
        let retained = tx
            .query_row(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events WHERE seq=?1",
                [event.seq],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "retained Event was not found"))
            .and_then(event_from_record)?;
        let (Some(agent), Some(generation), Some(turn)) = (
            retained.agent.as_deref(),
            retained.generation,
            retained.data["turn_id"].as_str(),
        ) else {
            return Ok(empty);
        };
        let agent = parse_agent_id(agent)?;
        let Some(current) = load_agent_by_num(&tx, agent)? else {
            return Ok(empty);
        };
        let worktree = &retained.data["worktree"];
        if retained != *event
            || retained.kind != "turn.completed"
            || retained.data["outcome"] != "success"
            || retained.data["project_check"] != "required"
            || current.generation != generation
            || current.project != project
            || current.is_terminal()
            || current.policy_opt_out_reason.is_some()
            || current.base_oid.as_deref() != worktree["base"].as_str()
            || retained
                .subject
                .as_ref()
                .and_then(|subject| subject.workspace.as_deref())
                != current.workspace.as_deref()
        {
            return Ok(empty);
        }
        if worktree_check_outcome_exists(&tx, agent, generation, retained.seq)? {
            return Ok(empty);
        }
        let mut data = json!({"project": project, "turn_id": turn, "worktree": worktree, "completion_seq": retained.seq});
        let kind = if let Some(fingerprint) = changed_fingerprint {
            data["reason"] = json!("fingerprint_changed");
            data["observed_fingerprint"] = json!(fingerprint);
            "project.worktree.check.refused"
        } else {
            "project.worktree.check.passed"
        };
        let mut outcome = DaemonEventInput::new(
            now,
            kind,
            "project_check",
            Some(agent),
            Some(generation),
            data,
        );
        outcome.cause = retained.cause.clone();
        let outcome = insert_daemon_event_input(&tx, outcome)?;
        let obligation_outcome = if changed_fingerprint.is_some() {
            "refused"
        } else {
            "passed"
        };
        if !settle_project_check_obligation_tx(&tx, &retained, obligation_outcome, now)? {
            let obligation_exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM project_check_obligations WHERE completion_seq=?1)",
                    [retained.seq],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if obligation_exists {
                return Ok(empty);
            }
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change {
            value: (),
            events: vec![outcome],
        })
    }
}

fn settle_project_check_obligation_tx(
    tx: &Transaction<'_>,
    event: &Event,
    outcome: &str,
    now: i64,
) -> Result<bool> {
    let (Some(agent), Some(generation), Some(turn)) = (
        event.agent.as_deref(),
        event.generation,
        event.data["turn_id"].as_str(),
    ) else {
        return Ok(false);
    };
    let fingerprint = event.data["worktree"]["fingerprint"]
        .as_str()
        .unwrap_or_default();
    let changed = tx
        .execute(
            "UPDATE project_check_obligations SET state='settled',outcome=?2,settled_at=?3
             WHERE completion_seq=?1 AND agent=?4 AND generation=?5 AND turn_id=?6
               AND fingerprint=?7 AND state IN ('not_started','checker_started')
               AND (?2 != 'passed' OR state='checker_started')",
            params![
                event.seq,
                outcome,
                now,
                parse_agent_id(agent)?,
                generation,
                turn,
                fingerprint
            ],
        )
        .map_err(sql_error!())?;
    Ok(changed == 1)
}

fn worktree_check_outcome_exists(
    connection: &Connection,
    agent: i64,
    generation: i64,
    completion_seq: i64,
) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM events
          WHERE agent = ?1 AND generation = ?2 AND seq > ?3
            AND kind IN ('project.worktree.check.passed', 'project.worktree.check.refused')
            AND json_extract(data, '$.completion_seq') = ?3)",
            params![agent, generation, completion_seq],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

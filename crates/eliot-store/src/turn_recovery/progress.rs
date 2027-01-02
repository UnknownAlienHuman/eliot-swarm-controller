//! Runtime facts for an open turn and transitions shown in the window.
use super::*;
use eliot_core::api::{ATTENTION_EVENT_KIND, OwnerWait};

impl Store {
    pub fn agent_stall(&self, agent: &Agent) -> Result<Option<OwnerWait>> {
        let Some(turn) = &agent.active_turn else {
            return Ok(None);
        };
        let subject = agent_stall_subject(parse_agent_id(&agent.id)?, agent.generation, turn);
        coordination::owner_wait_on(&self.connection, &subject)
    }

    pub fn turn_activity(&self, agent: &Agent, cutoff: i64) -> Result<Option<Event>> {
        let Some(turn) = agent.active_turn.as_ref().filter(|_| {
            agent.state == AgentState::Busy && agent.pending.is_empty() && !agent.observe_only
        }) else {
            return Ok(None);
        };
        let num = parse_agent_id(&agent.id)?;
        let record = db!(self.connection.query_row(
            "SELECT seq,ts,kind,agent,generation,source,native_id,data,subject,cause
             FROM events WHERE ts<=?4 AND seq=(SELECT e.seq FROM turns t JOIN events e INDEXED BY events_agent
               ON e.agent=t.agent AND e.generation=t.generation
             WHERE t.agent=?1 AND t.generation=?2 AND t.turn_id=?3 AND t.state='running'
               AND ((e.kind='git.changed' AND e.ts>=t.started_at)
                    OR (e.native_id IS NOT NULL AND e.family IN ('turn','message','tool','request','session')
                        AND json_extract(e.data,'$.turn_id')=?3))
             ORDER BY e.seq DESC LIMIT 1)", params![num,agent.generation,turn,cutoff], event_record_from_row
        ).optional());
        record.map(event_from_record).transpose()
    }

    pub fn last_code_activity(&self, agent: &Agent) -> Result<Option<i64>> {
        self.connection.query_row(
            "SELECT max(t.started_at,coalesce(w.last_write_at,0),coalesce(w.last_commit_at,0))
             FROM turns t JOIN git_work_state w ON w.workspace=?4
             JOIN source_state s ON s.agent=t.agent AND s.generation=t.generation AND s.source='git'
             WHERE t.agent=?1 AND t.generation=?2 AND t.turn_id=?3 AND t.state='running'
               AND s.state='open' AND s.health IN ('ok','slow') AND s.last_store_seq IS NOT NULL
               AND (w.work_available OR (w.work_error='no_base_oid' AND w.dirty_digest IS NOT NULL))",
            params![parse_agent_id(&agent.id)?,agent.generation,agent.active_turn,agent.workspace],
            |row| row.get(0)
        ).optional().map_err(sql_error!())
    }

    pub fn active_tool(&self, agent: &Agent) -> Result<bool> {
        let Some(turn) = &agent.active_turn else {
            return Ok(false);
        };
        self.turn_has_running_tool(parse_agent_id(&agent.id)?, agent.generation, turn)
    }

    pub fn owner_input_since(&self, agent: &Agent, since: i64) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM commands WHERE target=?1 AND generation=?2
             AND principal='owner' AND parent_command IS NULL AND verb IN ('send','steer')
             AND created_at>=?3 AND state NOT IN ('rejected','cancelled')
             AND coalesce(expected_turn_id,turn_id)=?4)",
                params![
                    parse_agent_id(&agent.id)?,
                    agent.generation,
                    since,
                    agent.active_turn
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub(crate) fn turn_has_running_tool(
        &self,
        agent: i64,
        generation: i64,
        turn: &str,
    ) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM events INDEXED BY events_tool_turn
             WHERE agent=?1 AND generation=?2 AND (kind='tool.started' OR kind='tool.completed')
               AND json_extract(data,'$.turn_id')=?3
             GROUP BY json_extract(data,'$.item_id')
             HAVING MAX(CASE WHEN kind='tool.started' THEN seq ELSE 0 END)
                  > MAX(CASE WHEN kind='tool.completed' THEN seq ELSE 0 END))",
                params![agent, generation, turn],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub fn attention_opened_at(&self, agent: &Agent, reason: &str) -> Result<Option<i64>> {
        Ok(db!(self
            .connection
            .query_row(
                "SELECT CASE WHEN json_extract(data,'$.data.phase')='incident' THEN ts END FROM events
             WHERE agent=?1 AND generation=?2 AND kind='x.user.agent.attention'
               AND json_extract(data,'$.data.reason')=?3 ORDER BY seq DESC LIMIT 1",
                params![parse_agent_id(&agent.id)?, agent.generation, reason],
                |row| row.get(0)
            )
            .optional())
        .flatten())
    }

    /// A single transition feeds the manager rule, the window and (unless
    /// routed to a parent) the local notification stream.
    pub fn record_agent_attention(
        &mut self,
        agent: &Agent,
        reason: &str,
        message: Option<&str>,
        notify: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        let num = parse_agent_id(&agent.id)?;
        let generation = agent.generation;
        self.task_write(|tx| {
            let task: Option<String> = db!(tx.query_row(
                "SELECT task_id FROM agents WHERE id=?1",
                [num],
                |row| row.get(0)
            ));
            let name = agent.name.as_deref().unwrap_or(&agent.id);
            let who = match task.as_ref().filter(|_| message.is_some()) {
                Some(id) => {
                    let (mut task, definition) = tasks::task_definition_on(tx, id)?;
                    task.set_title(&definition.goal, &core::SecretPolicy::default());
                    format!("{name} on Task “{}”", task.title.as_deref().unwrap_or(id))
                }
                None => name.to_owned(),
            };
            let message = message.map(|text| format!("{who} {text}"));
            let phase = if message.is_some() {
                "incident"
            } else {
                "recovery"
            };
            if matches!(reason, "no_progress" | "no_code_progress")
                && let Some(turn) = &agent.active_turn
            {
                let wait = message.as_ref().map(|text| OwnerWait {
                    reason: core::limits::NATIVE_PROGRESS_STALLED_REASON.into(),
                    next_step: text.clone(),
                    next_at_ms: None,
                    owner_action: None,
                });
                coordination::sync_owner_wait_tx(
                    tx,
                    &agent_stall_subject(num, generation, turn),
                    wait.as_ref(),
                    now,
                )?;
            }
            let mut data = json!({"topic":"agent.attention","data":{
                "agent_id":agent.id,"generation":generation,"reason":reason,"phase":phase,
                "message":message,"task_id":task,"turn_id":agent.active_turn
            }});
            if let Some(turn) = &agent.active_turn {
                data["turn_id"] = json!(turn);
            }
            let mut events = vec![insert_daemon_event(
                tx,
                now,
                ATTENTION_EVENT_KIND,
                "user",
                Some(num),
                Some(generation),
                data,
            )?];
            if notify && let Some(message) = message {
                events.push(insert_daemon_event(
                    tx,
                    now,
                    "x.user.notify",
                    "daemon",
                    None,
                    None,
                    json!({"title":"Agent attention","message":message}),
                )?);
            }
            Ok(events)
        })
    }
}

pub(crate) fn agent_stall_subject(agent: i64, generation: i64, turn_id: &str) -> String {
    format!("turn-stall:agent:a{agent}:{generation}:{turn_id}")
}

use super::*;

pub(super) fn build(
    tx: &Connection,
    source: &Agent,
    task: Option<&Command>,
    policy: &core::SecretPolicy,
    context: Option<&BriefFacts>,
    directive: &str,
) -> Result<(String, bool)> {
    let agent = parse_agent_id(&source.id)?;
    let mut text = directive.to_owned();
    let mut truncated = false;
    let mut append = |label: &str, raw: &str, limit: usize| {
        let (body, cut) = core::api::truncate_bytes(policy.payload_text(raw), limit);
        text.push_str(&format!("\n{label}: {body}"));
        if cut {
            text.push('…');
            truncated = true;
        }
    };
    if let Some(task) = task.and_then(input_before_owner_rules) {
        append("Task", task, 4096);
    }
    // A manager moving only its own inputs or an entry into another
    // assignment must not forward the source's private conversation.
    if let Some(facts) = context {
        let goal: Option<String> = db!(tx.query_row(
            "SELECT json_extract(definition,'$.text') FROM goals WHERE agent=?1 AND mode='eliot'",
            [agent],|r|r.get(0)).optional());
        if let Some(goal) = goal {
            append("Goal", &goal, 2048);
        }
        let mut statement = db!(tx.prepare(
            "SELECT label,body FROM (
                SELECT verb AS label,json_extract(args,'$.text') AS body,created_at AS at
                FROM commands WHERE target=?1 AND generation=?2 AND state='applied'
                AND verb IN ('send','steer','inject') AND json_type(args,'$.text')='text'
                AND link_kind IS NOT 'handoff' AND id IS NOT ?3
                UNION ALL
                SELECT 'Agent reply',final_text,completed_at FROM turns
                WHERE agent=?1 AND generation=?2 AND state='completed' AND final_text IS NOT NULL
            ) ORDER BY at DESC LIMIT 6"
        ));
        let rows = db!(statement.query_map(
            params![agent, source.generation, task.map(|c| &c.id)],
            |row| { Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)) }
        ));
        let messages = db!(rows.collect::<rusqlite::Result<Vec<_>>>());
        for (label, body) in messages.into_iter().rev() {
            append(&label, &body, 768);
        }
        append("Git", &facts.git, 2048);
    }
    Ok((policy.redact_text(&text), truncated))
}

#[derive(Default)]
struct LastTurn {
    id: String,
    state: String,
    outcome: Option<String>,
    tool_calls: i64,
}

impl LastTurn {
    fn uncertain(&self) -> bool {
        self.state == "unknown"
            || self.outcome.as_deref() == Some("unknown")
            || (self.tool_calls > 0
                && matches!(self.outcome.as_deref(), Some("failure" | "interrupted")))
    }
}

fn last_turn(tx: &Connection, agent: i64, generation: i64) -> Result<Option<LastTurn>> {
    tx.query_row(
        "SELECT turn_id,state,outcome,tool_calls FROM turns WHERE agent=?1 AND generation=?2
         ORDER BY COALESCE(completed_at,started_at,0) DESC,rowid DESC LIMIT 1",
        params![agent, generation],
        |row| {
            Ok(LastTurn {
                id: row.get(0)?,
                state: row.get(1)?,
                outcome: row.get(2)?,
                tool_calls: row.get(3)?,
            })
        },
    )
    .optional()
    .map_err(sql_error!())
}

pub(crate) fn last_turn_uncertain(tx: &Connection, agent: i64, generation: i64) -> Result<bool> {
    Ok(last_turn(tx, agent, generation)?.is_some_and(|turn| turn.uncertain()))
}

pub(crate) fn last_unfinished_turn(
    tx: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<String>> {
    Ok(last_turn(tx, agent, generation)?
        .filter(|turn| turn.state != "completed" || turn.outcome.as_deref() != Some("success"))
        .map(|turn| turn.id))
}

//! Folder assignment admissions and slots on ordinary launch commands.
use super::*;
use eliot_core::ErrorCode;
use serde::Deserialize;
use std::collections::HashSet;

const UNKNOWN_ASSIGNMENT_HOLD_MS: i64 = 60_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AssignmentLaunch {
    key: String,
    brief: String,
    #[serde(default)]
    include: Option<String>,
    max_busy: u64,
    /// The brief's frozen Goal for Goal-owned work.
    #[serde(default)]
    goal: Option<core::api::GoalDefinition>,
}

fn assignment_legacy_floor(connection: &Connection, key: &str) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT cursor FROM assignment_legacy_floors WHERE assignment_key=?1",
            [key],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

pub(super) fn assignment_task_cutover_on(connection: &Connection, key: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM assignment_legacy_floors
                  WHERE assignment_key=?1 AND task_cutover_at IS NOT NULL
             )",
            [key],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn validate_brief(brief: &str) -> Result<()> {
    if brief.is_empty()
        || brief.len() > 255
        || brief.contains(['/', '\\'])
        || brief.chars().any(char::is_control)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid assignment brief or concurrency",
        ));
    }
    Ok(())
}

pub(super) fn folder_admission_on(
    connection: &Connection,
    key: &str,
    brief: &str,
) -> Result<Option<Option<String>>> {
    connection
        .query_row(
            "SELECT task_id FROM assignment_admissions
              WHERE assignment_key=?1 AND brief=?2",
            params![key, brief],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

pub(super) fn validate_folder_source_on(
    connection: &Connection,
    key: &str,
    brief: &str,
    include: Option<&str>,
) -> Result<()> {
    validate_key(key)?;
    validate_brief(brief)?;
    if include.is_some_and(|included| included != brief) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid assignment brief or concurrency",
        ));
    }
    if folder_admission_on(connection, key, brief)?.is_some() {
        return Err(Error::new(
            ErrorCode::Conflict,
            "folder brief was already admitted",
        ));
    }
    if assignment_legacy_floor(connection, key)?
        .is_some_and(|floor| brief <= floor.as_str() && include != Some(brief))
    {
        return Err(Error::new(
            ErrorCode::BriefRequiresInclude,
            "an older brief requires explicit Owner inclusion",
        ));
    }
    Ok(())
}

pub(super) fn folder_task_blockers_on(
    tx: &Transaction<'_>,
    key: &str,
    max_busy: u64,
) -> Result<Option<(Vec<String>, u64)>> {
    if !(1..=1_000).contains(&max_busy) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid assignment capacity bound",
        ));
    }
    // Count every open Task. Bound the IDs returned for the Owner's Busy message.
    let mut statement = tx
        .prepare_cached(
            "SELECT t.id, COUNT(*) OVER ()
             FROM assignment_admissions a JOIN tasks t ON t.id=a.task_id
             WHERE a.assignment_key=?1 AND t.status NOT IN ('done','cancelled')
             ORDER BY t.id LIMIT 30",
        )
        .map_err(sql_error!())?;
    let mut rows = statement.query([key]).map_err(sql_error!())?;
    let Some(first) = rows.next().map_err(sql_error!())? else {
        return Ok(None);
    };
    let count = first.get::<_, i64>(1).map_err(sql_error!())? as u64;
    if count < max_busy {
        return Ok(None);
    }
    let mut task_ids = vec![first.get(0).map_err(sql_error!())?];
    while let Some(row) = rows.next().map_err(sql_error!())? {
        task_ids.push(row.get(0).map_err(sql_error!())?);
    }
    Ok(Some((task_ids, count)))
}

pub(super) fn record_folder_source_tx(
    tx: &Transaction<'_>,
    key: &str,
    brief: &str,
    task_id: &str,
    now: i64,
) -> Result<()> {
    validate_key(key)?;
    validate_brief(brief)?;
    validate_ulid(task_id)?;
    tx.execute(
        "INSERT INTO assignment_admissions(assignment_key,brief,task_id) VALUES (?1,?2,?3)",
        params![key, brief, task_id],
    )
    .map_err(sql_error!())?;
    tx.execute(
        "INSERT INTO assignment_legacy_floors(assignment_key,cursor,task_cutover_at)
         VALUES (?1,'',?2)
         ON CONFLICT(assignment_key) DO UPDATE SET
           task_cutover_at=COALESCE(assignment_legacy_floors.task_cutover_at,
                                    excluded.task_cutover_at)",
        params![key, now],
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn validate_key(key: &str) -> Result<()> {
    if key.is_empty()
        || key.len() > 128
        || !key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        return Err(Error::new(ErrorCode::Invalid, "invalid assignment key"));
    }
    Ok(())
}

fn require_slot(connection: &Connection, key: &str, max_busy: u64, now_ms: i64) -> Result<()> {
    validate_key(key)?;
    if max_busy == 0 || max_busy > 1_000 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid assignment capacity bound",
        ));
    }
    // Consider only the indexed unresolved launches. The expensive custody
    // check applies only when every remaining reservation is an aged unknown
    // turn on the exact lost generation.
    let mut slots = connection
        .prepare_cached(
            "SELECT l.target, l.generation, (
                l.state IN ('accepted','queued','dispatched','unknown')
                OR NOT EXISTS (
                    SELECT 1 FROM agents a WHERE a.id=l.target
                      AND (a.generation>l.generation
                           OR (a.generation=l.generation AND a.state='lost'))
                )
                OR EXISTS (
                    SELECT 1 FROM commands s
                    LEFT JOIN turns t ON t.agent=s.target AND t.generation=s.generation
                                     AND t.turn_id=s.turn_id
                    WHERE s.parent_command=l.id AND s.link_kind='send'
                      AND (
                        s.state IN ('accepted','queued','dispatched','unknown')
                        OR (s.state='applied' AND (
                            s.turn_id IS NULL
                            OR t.state IN ('starting','running')
                            OR (t.state='unknown' AND (
                                t.completed_at IS NULL OR t.completed_at>?2
                                OR s.target IS NOT l.target OR s.generation IS NOT l.generation
                            ))
                        ))
                      )
                )
             )
             FROM commands l INDEXED BY commands_assignment_busy
             WHERE l.verb='launch' AND l.assignment_busy=1
               AND json_extract(l.args,'$.assignment.key')=?1",
        )
        .map_err(sql_error!())?;
    let cutoff = now_ms.saturating_sub(UNKNOWN_ASSIGNMENT_HOLD_MS);
    let candidates = slots
        .query_map(params![key, cutoff], |row| {
            Ok((
                row.get::<_, Option<i64>>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut busy = 0;
    for candidate in candidates {
        let (agent, generation, still_reserved) = candidate.map_err(sql_error!())?;
        if !still_reserved
            && let (Some(agent), Some(generation)) = (agent, generation)
            && assignment_generation_drained(connection, agent, generation)?
        {
            continue;
        }
        busy += 1;
        if busy >= max_busy {
            return Err(Error::new(
                ErrorCode::CapacityUnavailable,
                format!("configured capacity bound assignment:{key} max_busy={max_busy}"),
            ));
        }
    }
    Ok(())
}

pub(super) fn assignment_generation_drained(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<bool> {
    if capacity::has_owned_exit_and_reader_drain_tx(connection, agent, generation)? {
        return Ok(true);
    }
    // Exited PID rows can be pruned after release. Keep the release effective
    // once the durable owned-exit and closed OS-source facts prove it.
    let owner = format!("agent:{}#{generation}", format_agent_id(agent));
    connection
        .query_row(
            "SELECT EXISTS (
            SELECT 1 FROM agents a
            JOIN owned_exits e ON e.agent=a.id AND e.generation=?2
            JOIN source_state os ON os.agent=a.id AND os.generation=e.generation
                                AND os.source='os' AND os.state='closed'
            WHERE a.id=?1 AND a.capacity_generation IS NOT ?2
              AND NOT EXISTS (SELECT 1 FROM processes p WHERE p.owner=?3 AND p.state!='exited')
         )",
            params![agent, generation, owner],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

impl Store {
    pub fn assignment_task_cutover(&self, key: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        validate_key(key)?;
        assignment_task_cutover_on(&self.connection, key)
    }

    pub fn folder_task_id(&self, key: &str, brief: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        validate_key(key)?;
        validate_brief(brief)?;
        Ok(folder_admission_on(&self.connection, key, brief)?.flatten())
    }

    /// Return the folder-assignment key whose Owner launch created this exact
    /// Agent generation, when exactly one launch claims it. Used by
    /// retirement cleanup after an applied stop; ambiguous or absent
    /// launches retire with no cleanup.
    pub fn assignment_key_for_agent(&self, agent: &str, generation: i64) -> Result<Option<String>> {
        let agent_num = parse_agent_id(agent)?;
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT DISTINCT json_extract(args,'$.assignment.key') FROM commands
                 WHERE verb='launch' AND principal='owner' AND target=?1 AND generation=?2
                   AND json_extract(args,'$.assignment.key') IS NOT NULL LIMIT 2",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![agent_num, generation], |row| {
                row.get::<_, String>(0)
            })
            .map_err(sql_error!())?;
        let mut found: Option<String> = None;
        let mut count = 0;
        for key in rows {
            count += 1;
            found = Some(key.map_err(sql_error!())?);
        }
        if count != 1 {
            return Ok(None);
        }
        let key = found
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "assignment key vanished"))?;
        validate_key(&key)?;
        Ok(Some(key))
    }

    pub fn require_assignment_slot(&self, key: &str, max_busy: u64, now_ms: i64) -> Result<()> {
        self.ensure_committed_reads()?;
        require_slot(&self.connection, key, max_busy, now_ms)
    }

    pub fn unadmitted_briefs(
        &self,
        key: &str,
        briefs: Vec<String>,
        include: Option<&str>,
    ) -> Result<(Vec<String>, bool)> {
        self.ensure_committed_reads()?;
        validate_key(key)?;
        let legacy_floor = assignment_legacy_floor(&self.connection, key)?;
        let mut present = self
            .connection
            .prepare_cached(
                "SELECT 1 FROM assignment_admissions WHERE assignment_key=?1 AND brief=?2",
            )
            .map_err(sql_error!())?;
        let mut unadmitted = Vec::new();
        let mut floor_blocked = false;
        for name in briefs {
            if present.exists(params![key, name]).map_err(sql_error!())? {
                continue;
            }
            if legacy_floor
                .as_deref()
                .is_some_and(|floor| name.as_str() <= floor && include != Some(name.as_str()))
            {
                floor_blocked = true;
                continue;
            }
            unadmitted.push(name);
        }
        Ok((unadmitted, floor_blocked))
    }

    /// Verifies that an event's retained Store cause descends from an Owner
    /// assignment launch for the exact Agent generation and assignment key.
    pub fn is_assignment_event(
        &self,
        seq: i64,
        key: &str,
        agent: &str,
        generation: i64,
    ) -> Result<bool> {
        self.ensure_committed_reads()?;
        validate_key(key)?;
        let agent_num = parse_agent_id(agent)?;
        if seq <= 0 || generation <= 0 {
            return Ok(false);
        }
        let event = self
            .connection
            .query_row(
                "SELECT kind, agent, generation, cause FROM events WHERE seq=?1",
                [seq],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<i64>>(1)?,
                        row.get::<_, Option<i64>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((kind, Some(event_agent), Some(event_generation), Some(cause))) = event else {
            return Ok(false);
        };
        if event_agent != agent_num || event_generation != generation {
            return Ok(false);
        }
        match kind.as_str() {
            // One-turn work retires on its completed turn, unless a
            // Goal-owned assignment Goal still owns this generation's work.
            "turn.completed" => {
                if goals::assignment_goal_open(&self.connection, agent_num, generation)? {
                    return Ok(false);
                }
            }
            // Goal-owned work retires on its Goal's terminal fact.
            "goal.changed" => {}
            _ => return Ok(false),
        }
        let cause: core::EventCause = serde_json::from_str(&cause)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "event cause is malformed"))?;
        let assignment_rule = format!("assignment-{key}");
        if cause.rule.as_deref() != Some(assignment_rule.as_str()) {
            return Ok(false);
        }
        let mut command_id = cause.command_id;
        let mut visited = HashSet::new();
        for _ in 0..=16 {
            if !visited.insert(command_id.clone()) {
                return Ok(false);
            }
            let command = self
                .connection
                .query_row(
                    "SELECT principal, verb, args, target, generation, parent_command
                     FROM commands WHERE id=?1",
                    [&command_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, Option<i64>>(4)?,
                            row.get::<_, Option<String>>(5)?,
                        ))
                    },
                )
                .optional()
                .map_err(sql_error!())?;
            let Some((principal, verb, args, target, command_generation, parent)) = command else {
                break;
            };
            if verb == "launch" {
                let launch_args: Value = decode_json(&args)?;
                let assignment_launch_matches = principal == "owner"
                    && target == Some(agent_num)
                    && command_generation == Some(generation)
                    && launch_args
                        .get("assignment")
                        .and_then(|assignment| assignment.get("key"))
                        .and_then(Value::as_str)
                        == Some(key);
                if !assignment_launch_matches {
                    return Ok(false);
                }
                let Some(parent) = parent else {
                    return Ok(false);
                };
                let parent_command = self
                    .connection
                    .query_row(
                        "SELECT principal, verb, args FROM commands WHERE id=?1",
                        [parent],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                            ))
                        },
                    )
                    .optional()
                    .map_err(sql_error!())?;
                let Some((parent_principal, parent_verb, parent_args)) = parent_command else {
                    return Ok(false);
                };
                let parent_args: Value = decode_json(&parent_args)?;
                return Ok(parent_principal == "owner"
                    && matches!(parent_verb.as_str(), "rule" | "timer.run" | "rule.catch_up")
                    && parent_args.get("rule").and_then(Value::as_str)
                        == Some(assignment_rule.as_str()));
            }
            let Some(parent) = parent else {
                break;
            };
            command_id = parent;
        }
        Ok(false)
    }
}

pub(super) fn launch_goal(request: &SubmitCommand) -> Result<Option<core::api::GoalDefinition>> {
    let Some(value) = request.args.get(core::PROJECT_CHECK_GOAL_ARG) else {
        return Ok(None);
    };
    let definition: core::api::GoalDefinition = serde_json::from_value(value.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "frozen launch Goal is invalid"))?;
    definition.validate()?;
    definition.require_auto_bound()?;
    Ok(Some(definition))
}

/// Record the name inside ordinary launch admission. The insert rolls back with
/// any later admission failure and is visible only after commit. Returns the
/// selected Goal and its launch cause for Goal-owned work.
pub(super) fn record_admission_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    now_ms: i64,
) -> Result<Option<(core::api::GoalDefinition, core::EventCause)>> {
    let Some(value) = request.args.get("assignment") else {
        return Ok(None);
    };
    if principal != "owner" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "folder assignment requires Owner automation",
        ));
    }
    let launch: AssignmentLaunch = serde_json::from_value(value.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "invalid assignment launch"))?;
    validate_key(&launch.key)?;
    if launch.max_busy == 0
        || launch.max_busy > 1_000
        || launch
            .include
            .as_deref()
            .is_some_and(|include| include != launch.brief.as_str())
        || request
            .args
            .get("text")
            .and_then(Value::as_str)
            .is_none_or(|text| text.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid assignment brief or concurrency",
        ));
    }
    validate_brief(&launch.brief)?;
    if assignment_task_cutover_on(tx, &launch.key)? {
        return Err(Error::new(
            ErrorCode::TransitionNotAllowed,
            "folder assignment has switched to Task admission",
        ));
    }
    if assignment_legacy_floor(tx, &launch.key)?.is_some_and(|floor| launch.brief <= floor)
        && launch.include.as_deref() != Some(launch.brief.as_str())
    {
        return Err(Error::new(
            ErrorCode::BriefRequiresInclude,
            "an older brief requires explicit Owner inclusion",
        ));
    }
    require_slot(tx, &launch.key, launch.max_busy, now_ms)?;
    let inserted = tx
        .execute(
            "INSERT INTO assignment_admissions (assignment_key, brief) VALUES (?1,?2)
             ON CONFLICT (assignment_key, brief) DO NOTHING",
            params![launch.key, launch.brief],
        )
        .map_err(sql_error!())?;
    if inserted == 0 {
        return Err(Error::new(
            ErrorCode::Conflict,
            "assignment brief was already admitted",
        ));
    }
    // New admissions provide the resolved Goal separately. Older retained
    // admissions can still carry a complete Goal in the folder assignment.
    Ok(launch_goal(request)?.or(launch.goal).map(|goal| {
        let cause = core::EventCause {
            command_id: request.id.clone(),
            rule: Some(format!("assignment-{}", launch.key)),
            depth: 1,
            remote_call: None,
        };
        (goal, cause)
    }))
}

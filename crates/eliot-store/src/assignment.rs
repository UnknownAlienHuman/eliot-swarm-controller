//! Folder Task source admission and retained legacy launch custody.
use super::*;
use eliot_core::ErrorCode;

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
    pub fn require_legacy_folder_intents_drained(&self) -> Result<()> {
        self.ensure_committed_reads()?;
        let pending: Option<String> = self
            .connection
            .query_row(
                "SELECT id FROM launch_intents
                 WHERE json_type(request,'$.args.assignment') IS NOT NULL
                 ORDER BY id LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some(id) = pending {
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "legacy folder launch intent {id} is still queued. Settle it under its original id on a compatible previous daemon before retrying startup"
                ),
            ));
        }
        Ok(())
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
}

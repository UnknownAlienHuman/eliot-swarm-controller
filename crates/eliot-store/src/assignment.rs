//! Folder Task source admission and retained legacy launch custody.
use super::*;
use eliot_core::ErrorCode;

fn validate_brief(brief: &str) -> Result<()> {
    if brief.is_empty()
        || brief.len() > 255
        || brief.contains(['/', '\\'])
        || brief.chars().any(char::is_control)
    {
        return Err(Error::new(ErrorCode::Invalid, "invalid assignment brief"));
    }
    Ok(())
}

pub(super) fn folder_task_id(
    connection: &Connection,
    key: &str,
    brief: &str,
) -> Result<Option<String>> {
    validate_key(key)?;
    validate_brief(brief)?;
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

impl Store {
    pub fn folder_task_id(&self, key: &str, brief: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        folder_task_id(&self.connection, key, brief)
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

    pub fn unadmitted_briefs(&self, key: &str, briefs: Vec<String>) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        validate_key(key)?;
        let mut present = self
            .connection
            .prepare_cached(
                "SELECT 1 FROM assignment_admissions WHERE assignment_key=?1 AND brief=?2",
            )
            .map_err(sql_error!())?;
        let mut unadmitted = Vec::new();
        for name in briefs {
            if !present.exists(params![key, name]).map_err(sql_error!())? {
                unadmitted.push(name);
            }
        }
        Ok(unadmitted)
    }
}

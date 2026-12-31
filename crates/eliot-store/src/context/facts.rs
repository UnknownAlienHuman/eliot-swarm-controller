use super::*;

const MAX_EDIT_NOTES_PER_TURN: i64 = 4;
const MAX_PATHS_PER_NOTE: usize = 8;

impl Store {
    pub fn context_notes_cursor(&self) -> Result<i64> {
        self.connection
            .query_row(
                "SELECT seq FROM context_notes_cursor WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub fn advance_context_notes_cursor(&mut self, seq: i64) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = self
            .connection
            .execute(
                "UPDATE context_notes_cursor SET seq=MAX(seq, ?1) WHERE id=1",
                [seq],
            )
            .map(|_| ())
            .map_err(sql_error!());
        self.fault_on_persistence_error(&result);
        result
    }

    /// Only the ordered context worker can report a skipped range. The
    /// Owner notice and cursor advance are one durable outcome across restart.
    pub fn skip_context_notes(
        &mut self,
        after: i64,
        through: i64,
        message: &str,
        now: i64,
    ) -> Result<Event> {
        self.task_write(|tx| {
            if db!(tx.execute(
                "UPDATE context_notes_cursor SET seq=?2 WHERE id=1 AND seq=?1 AND seq<?2",
                params![after, through]
            )) != 1
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "context-note cursor changed",
                ));
            }
            insert_daemon_event(
                tx,
                now,
                "x.user.notify",
                "daemon",
                None,
                None,
                json!({"title":"Git notice unavailable","message":message}),
            )
        })
    }
}

pub(super) fn new_note_paths(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    turn: &str,
    paths: &[ContextEditPath],
) -> Result<Vec<ContextEditPath>> {
    let mut query=db!(tx.prepare_cached(
        "SELECT json_extract(e.data,'$.paths') FROM events e INDEXED BY events_agent JOIN commands c ON c.id=json_extract(e.data,'$.command_id')
         WHERE e.agent=?1 AND e.generation=?2 AND e.kind='command.accepted'
           AND json_extract(e.data,'$.note_kind')='outside_worktree' AND c.expected_turn_id=?3 LIMIT ?4"));
    let rows = db!(query.query_map(
        params![agent, generation, turn, MAX_EDIT_NOTES_PER_TURN],
        |row| row.get::<_, String>(0)
    ));
    let mut seen = std::collections::HashSet::new();
    let mut remember = |path: &ContextEditPath| match path {
        ContextEditPath::Relative { path } => seen.insert(path.clone()),
        ContextEditPath::OutsideOrUnverifiable {
            sha256,
            canonical_sha256,
            ..
        } => {
            let fresh = seen.insert(sha256.clone());
            canonical_sha256
                .as_ref()
                .is_none_or(|key| seen.insert(key.clone()))
                && fresh
        }
    };
    for (index, row) in rows.enumerate() {
        if index + 1 >= MAX_EDIT_NOTES_PER_TURN as usize {
            return Ok(vec![]);
        }
        for path in decode_typed_json::<Vec<ContextEditPath>>(&db!(row))? {
            remember(&path);
        }
    }
    Ok(paths
        .iter()
        .filter(|path| remember(path))
        .take(MAX_PATHS_PER_NOTE)
        .cloned()
        .collect())
}

pub(super) fn edit_note_text(paths: &[ContextEditPath]) -> String {
    let mut text = "These edits are outside your managed worktree or could not be verified inside it. Move outside edits into the worktree, or explain why they need to stay outside. Check the location of any unverified path.".to_owned();
    for path in paths {
        text.push_str("\n- ");
        match path {
            ContextEditPath::Relative { path } => text.push_str(path),
            ContextEditPath::OutsideOrUnverifiable {
                sha256,
                basename,
                path,
                canonical_sha256,
                ..
            } => {
                if canonical_sha256.is_some() {
                    text.push_str("verified outside path: ");
                } else {
                    text.push_str("unverified location: ");
                }
                if let Some(path) = path {
                    text.push_str(path);
                } else {
                    text.push_str("full path unavailable; reported file ");
                    text.push_str(basename);
                    text.push_str(" (SHA-256 ");
                    text.push_str(sha256);
                    text.push(')');
                }
            }
        }
    }
    text
}

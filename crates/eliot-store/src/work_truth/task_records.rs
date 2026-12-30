//! Transactional reads of the persisted Git task index.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{BindingListCursor, BindingListItem, BindingListRequest};

pub struct TaskRecordPage {
    pub revision: i64,
    pub tasks: Vec<BindingListItem>,
    pub next_cursor: Option<BindingListCursor>,
}

const BINDINGS: &str = "WITH bindings(task_command,task_ref,principal) AS (
    SELECT json_extract(b.value,'$.task_command'),json_extract(b.value,'$.task_ref'),
           json_extract(b.value,'$.principal')
    FROM agents a JOIN json_each(a.legacy_work,'$.tasks') b
    WHERE a.id=?1 AND json_extract(b.value,'$.generation')=?2
    UNION ALL
    SELECT c.id,'command:' || c.id,c.principal FROM commands c
    WHERE c.target=?1 AND c.generation=?2 AND c.verb='send' AND c.state='applied'
      AND (c.link_kind IS NULL OR c.link_kind IN ('send','handoff'))
      AND NOT EXISTS(SELECT 1 FROM agents a JOIN json_each(a.legacy_work,'$.tasks') b
          ON a.id=?1 WHERE json_extract(b.value,'$.generation')=?2
            AND json_extract(b.value,'$.task_command')=c.id)
)";

impl Store {
    pub fn task_record_list(&self, request: &BindingListRequest) -> Result<TaskRecordPage> {
        request.validate()?;
        let snapshot = self.begin_projection()?;
        let db = &self.connection;
        let agent = parse_agent_id(&request.agent)?;
        let revision: i64 = db
            .query_row(
                &format!("{BINDINGS} SELECT count(*) FROM bindings"),
                params![agent, request.generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let cursor = request.cursor.as_ref();
        if let Some(cursor) = cursor {
            if cursor.revision != revision {
                return Err(Error::new(
                    ErrorCode::StaleCursor,
                    "binding.list changed; restart the list",
                ));
            }
            let exists = db
                .query_row(
                    &format!(
                        "{BINDINGS} SELECT EXISTS(SELECT 1 FROM bindings WHERE task_command=?3)"
                    ),
                    params![agent, request.generation, cursor.after],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error!())?;
            if !exists {
                return Err(Error::new(
                    ErrorCode::InvalidCursor,
                    "binding.list cursor command does not exist",
                ));
            }
        }
        let mut statement = db
            .prepare(
                &format!("{BINDINGS} SELECT * FROM bindings WHERE task_command>?3 ORDER BY task_command LIMIT ?4"),
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    agent,
                    request.generation,
                    cursor.map_or("", |c| c.after.as_str()),
                    (request.limit + 1) as i64
                ],
                |row| {
                    Ok(BindingListItem {
                        task_command: row.get(0)?,
                        task_ref: row.get(1)?,
                        principal: row.get(2)?,
                    })
                },
            )
            .map_err(sql_error!())?;
        let mut tasks = rows
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(sql_error!())?;
        let more = tasks.len() > request.limit;
        if more {
            tasks.truncate(request.limit);
        }
        let next_cursor = if more {
            let cursor = BindingListCursor {
                agent: request.agent.clone(),
                generation: request.generation,
                revision,
                after: tasks.last().expect("non-empty page").task_command.clone(),
            };
            Some(cursor)
        } else {
            None
        };
        drop(statement);
        if let Some(tx) = snapshot {
            tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        }
        Ok(TaskRecordPage {
            revision,
            tasks,
            next_cursor,
        })
    }

    pub fn task_record_binding(
        &self,
        agent: &str,
        generation: i64,
        command: &str,
    ) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                &format!("{BINDINGS} SELECT task_ref FROM bindings WHERE task_command=?3"),
                params![parse_agent_id(agent)?, generation, command],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }
}

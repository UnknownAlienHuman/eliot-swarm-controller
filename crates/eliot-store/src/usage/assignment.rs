//! Turn usage by the assignment that owned a command at dispatch.

use super::*;
use eliot_core::api::{
    MAX_ASSIGNMENT_USAGE_PAGE, ProjectAssignmentUsageRequest, ProjectAssignmentUsageResponse,
};

pub(crate) fn send_assignment_usage(conn: &Connection, agent: &Agent) -> Result<Option<String>> {
    if agent.project.is_empty() || agent.chat || agent.observe_only {
        return Ok(None);
    }
    // The target's retained root is the team subject even for an Owner SEND.
    // Match the manager incarnation recorded by the current assignment.
    conn.query_row(
        "SELECT json_object('project', p.project, 'epoch', p.epoch, 'manager',
                            json_object('kind', 'local', 'agent', 'a' || p.manager,
                                        'generation', p.manager_generation))
         FROM project_assignments p
         JOIN project_registrations r ON r.id = p.project
         JOIN agents m ON m.id = p.manager AND m.generation = p.manager_generation
                       AND m.project = p.project
         WHERE p.project = ?1 AND p.manager = ?2",
        params![agent.project, parse_agent_id(&agent.root)?],
        |row| row.get(0),
    )
    .optional()
    .map_err(sql_error!())
}

impl Store {
    pub fn read_project_assignment_usage(
        &self,
        request: &ProjectAssignmentUsageRequest,
    ) -> Result<ProjectAssignmentUsageResponse> {
        request.validate()?;
        let filter = if request.epoch.is_some() {
            "t.assignment_usage IS NOT NULL AND json_extract(t.assignment_usage,'$.project')=?1
             AND json_extract(t.assignment_usage,'$.epoch')=?2"
        } else {
            "a.project=?1 AND a.observe_only=0 AND t.assignment_usage IS NULL"
        };
        let sql = format!(
            "WITH page AS MATERIALIZED (
                SELECT t.insertion_seq seq,t.assignment_usage->>'manager' manager,
                       CASE WHEN t.state='completed' THEN normalized_usage(t.usage,a.harness) END u
                FROM turns t JOIN agents a ON a.id=t.agent
                WHERE {filter} AND t.insertion_seq>?3 ORDER BY t.insertion_seq LIMIT ?4+1
             )
             SELECT (SELECT manager FROM page LIMIT 1),
                    CASE WHEN (SELECT COUNT(*) FROM page)>?4 THEN MAX(seq) END,
                    {TOKEN_SUMS}
             FROM (SELECT * FROM page ORDER BY seq LIMIT ?4)"
        );
        let (manager, next_after, turns) = db!(self.connection.query_row(
            &sql,
            params![
                request.project,
                request.epoch,
                request.after.unwrap_or_default(),
                MAX_ASSIGNMENT_USAGE_PAGE as i64
            ],
            |row| Ok((
                row.get::<_, Option<String>>(0)?,
                row.get(1)?,
                read_totals(row, 2)?
            ))
        ));
        let manager = manager.as_deref().map(decode_typed_json).transpose()?;
        Ok(ProjectAssignmentUsageResponse {
            project: request.project.clone(),
            epoch: request.epoch,
            manager,
            turns,
            next_after,
        })
    }
}

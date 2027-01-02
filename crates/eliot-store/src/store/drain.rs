use super::*;

/// Legacy subject copies have the daemon's thread and report or recovery
/// envelope for this recipient. A matching thread alone can be ordinary mail.
pub(crate) const LEGACY_ATTENTION_ADVISORY_MAIL_PREDICATE: &str =
    "sender IN ('owner', 'swarm') AND thread GLOB 'attention-*-advisory'
     AND (text GLOB ('Eliot attention report for Agent a' || recipient || ' generation *. Incident *')
          OR text GLOB ('Eliot attention recovery for Agent a' || recipient || ' generation *. Incident *'))
     AND text GLOB '*See the structured x.user.agent.attention event for details.'";

// Older generations and cancelled Tasks cannot consume queued input. A
// future generation may still start, and dispatched work must always settle.
macro_rules! unsettled_commands {
    () => {
        "state IN ('accepted','queued','dispatched') AND NOT (
            state='queued' AND EXISTS (
                SELECT 1 FROM agents a WHERE a.id=commands.target AND (
                    commands.generation<a.generation
                    OR (commands.generation=a.generation AND (
                        a.state IN ('stopped','failed','lost')
                        OR EXISTS(SELECT 1 FROM agent_successors h
                                  WHERE h.agent=a.id AND h.generation=a.generation)))
                    OR EXISTS(SELECT 1 FROM tasks t WHERE t.id=a.task_id AND t.status='cancelled')
                )
            )
        )"
    };
}

const UNSETTLED_COMMANDS_WHERE: &str = concat!(
    unsettled_commands!(),
    " AND NOT ",
    undispatched_swarm_note_sql!()
);
/// Only unsettled commands still awaiting dispatch. Keep the sparse index
/// predicate and all drain exclusions, even for project-scoped overviews.
pub(crate) fn queued_commands(conn: &Connection, project: Option<&str>) -> Result<usize> {
    let sql = format!(
        "SELECT COUNT(*) FROM commands WHERE {UNSETTLED_COMMANDS_WHERE}
         AND state IN ('accepted','queued')
         AND (?1 IS NULL OR EXISTS (
             SELECT 1 FROM agents a WHERE a.id = commands.target AND a.project = ?1))"
    );
    conn.query_row(&sql, [project], |row| row.get::<_, i64>(0))
        .map(|count| count as usize)
        .map_err(sql_error!())
}

pub struct QueuedInput {
    pub id: String,
    pub verb: String,
    pub agent: Option<String>,
}

// Startup scans after Runtime adoption and loss reconciliation. A live Agent
// can recover a deferred SEND for its exact native binding even when
// adoption kept its generation. A process-loss SEND still needs an applied
// Resume admitted after it.
const RECOVER_ACCEPTED_COMMAND_FILTER: &str = "(((
       (((state = 'accepted' AND (principal = 'owner' OR verb = 'send'))
          OR (state = 'queued' AND verb = 'send')) AND parent_command IS NULL
        AND selector IS NULL
        AND NOT EXISTS (SELECT 1 FROM workspaces w
            WHERE w.agent = commands.target AND w.start_command_id = commands.id))
       OR (link_kind = 'handoff' AND state IN ('accepted','queued'))
       OR (link_kind='send' AND state IN ('accepted','queued') AND EXISTS (
           SELECT 1 FROM commands p JOIN agents a ON a.id=p.target AND a.generation=p.generation
           WHERE p.id=commands.parent_command AND p.state='applied' AND a.state IN ('idle','busy','waiting')))
       OR (verb = 'worktree.remove' AND state = 'queued'))
       AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=commands.id))
       OR (verb = 'send' AND state IN ('accepted', 'queued') AND turn_id IS NULL
           AND EXISTS (SELECT 1 FROM restart_deferred_sends d
               JOIN agents a ON a.id=commands.target AND a.generation=commands.generation
                 AND a.state IN ('idle','busy','waiting') AND a.archived=0 AND a.observe_only=0
                 AND a.native_scope=d.native_scope AND a.native_ref=d.native_ref
               WHERE d.command_id=commands.id
                 AND (d.restart_id NOT GLOB 'process-loss:*' OR EXISTS (
                     SELECT 1 FROM commands resumed
                     WHERE resumed.target=a.id AND resumed.generation=a.generation
                       AND resumed.verb='resume' AND resumed.state='applied'
                       AND resumed.rowid>commands.rowid)))))";

// The local event and Applied receipt commit together. A targetless user
// event still in Dispatched has no committed effect and can finish at startup.
pub(super) const RECOVER_DISPATCHED_USER_EVENT_FILTER: &str =
    "state = 'dispatched' AND verb IN ('notify', 'emit') AND target IS NULL AND generation IS NULL";

impl Store {
    pub fn queued_inputs(&self) -> Result<Vec<QueuedInput>> {
        let sql = format!(
            "SELECT id, verb, target FROM commands WHERE {UNSETTLED_COMMANDS_WHERE}
             AND state IN ('accepted','queued') AND verb IN ('send','launch','resume')
             AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=commands.id)
             ORDER BY created_at, id"
        );
        let mut statement = self.connection.prepare_cached(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map([], |row| {
                Ok(QueuedInput {
                    id: row.get(0)?,
                    verb: row.get(1)?,
                    agent: row.get::<_, Option<i64>>(2)?.map(format_agent_id),
                })
            })
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    /// Exact fleet count shared by desktop sidebar and daemon status.
    pub fn count_queued_commands(&self) -> Result<usize> {
        queued_commands(&self.connection, None)
    }

    /// Total unsettled commands ignoring the drain list bound and the page
    /// byte bound. Compare with the bounded list to mark truncation honestly
    /// for any omission reason.
    pub fn count_unsettled_commands(&self) -> Result<i64> {
        let sql = format!("SELECT COUNT(*) FROM commands WHERE {UNSETTLED_COMMANDS_WHERE}");
        self.connection
            .query_row(&sql, [], |row| row.get(0))
            .map_err(sql_error!())
    }

    /// Live custody snapshot from the Store source of truth: distinct process
    /// owners with at least one non-exited (`running`/`unknown`) process
    /// record, ordered by owner. Returns the bounded prefix and the total
    /// distinct owner count; the caller reports truncation as
    /// `owners.len() < total`, so no omission can read back as completeness.
    /// A held workspace operation lock alone writes no process record and
    /// never appears here; only observed live children do.
    /// Pin the live-only index: without statistics SQLite can prefer the
    /// full owner/state index and visit every retained exited incarnation.
    pub fn live_process_owners(&self, limit: usize) -> Result<(Vec<LiveProcessOwner>, usize)> {
        validate_limit(limit)?;
        let total: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(*) FROM (SELECT DISTINCT owner FROM processes INDEXED BY processes_live_owner WHERE state IN ('running','unknown'))",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT DISTINCT owner FROM processes INDEXED BY processes_live_owner WHERE state IN ('running','unknown')
                 ORDER BY owner LIMIT ?1",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], |row| row.get::<_, String>(0))
            .map_err(sql_error!())?;
        let mut owners = Vec::new();
        for row in rows {
            if let Some(owner) = parse_live_process_owner(&row.map_err(sql_error!())?) {
                owners.push(owner);
            }
        }
        Ok((owners, usize::try_from(total.max(0)).unwrap_or(0)))
    }

    /// Last retained-event watermark for status and retention readback: the
    /// same `rule_history_coverage.pruned_through` the event bounds report.
    pub fn retention_watermark(&self) -> Result<i64> {
        retention::coverage_pruned_through(&self.connection)
    }

    /// Return unsettled commands without letting terminal history consume the limit.
    pub fn list_unsettled_commands(&self, limit: usize) -> Result<Vec<Command>> {
        validate_limit(limit)?;
        let sql = format!(
            "{COMMAND_RECORD_SELECT} WHERE {UNSETTLED_COMMANDS_WHERE} ORDER BY created_at, rowid LIMIT ?1"
        );
        let mut statement = self.connection.prepare(&sql).map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], command_record_from_row)
            .map_err(sql_error!())?;
        let mut commands = Vec::new();
        for row in rows {
            commands.push(command_from_raw(row.map_err(sql_error!())?)?.command);
        }
        enforce_page_bytes(&mut commands)?;
        Ok(commands)
    }

    /// Enumerate only boot admissions, in the same order as the per-key
    /// recovery pass. The writer rechecks eligibility before dispatch.
    pub fn boot_admission_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT id FROM commands INDEXED BY commands_boot_admissions
             WHERE (state IN ('accepted','queued') OR ({RECOVER_DISPATCHED_USER_EVENT_FILTER}))
               AND (({RECOVER_ACCEPTED_COMMAND_FILTER}) OR ({RECOVER_DISPATCHED_USER_EVENT_FILTER}))
             ORDER BY created_at, rowid"
        );
        let mut statement = db!(self.connection.prepare(&sql));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    pub fn recover_accepted_admission(&self, id: &str) -> Result<Option<Admission>> {
        self.ensure_writer_healthy()?;
        let eligible = format!(
            "({RECOVER_ACCEPTED_COMMAND_FILTER}) OR ({RECOVER_DISPATCHED_USER_EVENT_FILTER})"
        );
        let Some(row) = load_command_row_if(&self.connection, id, Some(&eligible))? else {
            return Ok(None);
        };
        let command = command_from_raw(row)?.command;
        let linked_command = load_linked_command(&self.connection, id)?
            .filter(|linked| matches!(linked.state, CommandState::Accepted | CommandState::Queued));
        Ok(Some(Admission {
            command,
            linked_command,
            events: Vec::new(),
            is_new: false,
        }))
    }
}

/// One live custody owner: an Agent generation with at least one
/// non-exited process record. `workspace` distinguishes live workspace
/// children (`workspace:` owners) from controlled native children
/// (`agent:` owners).
pub struct LiveProcessOwner {
    pub agent: String,
    pub generation: i64,
    pub workspace: bool,
}

/// Parse a stored process owner (`agent:<id>#<generation>` or
/// `workspace:<id>#<generation>`). Anything else is a corrupt row the drain
/// report must not fabricate custody from.
fn parse_live_process_owner(owner: &str) -> Option<LiveProcessOwner> {
    let (scope, rest) = owner.split_once(':')?;
    let workspace = match scope {
        "agent" => false,
        "workspace" => true,
        _ => return None,
    };
    let (agent, generation) = rest.rsplit_once('#')?;
    let generation = generation.parse::<i64>().ok()?;
    if agent.trim().is_empty() || generation < 0 {
        return None;
    }
    Some(LiveProcessOwner {
        agent: agent.to_owned(),
        generation,
        workspace,
    })
}

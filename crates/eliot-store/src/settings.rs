use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    RoutesDefinition, SettingsHistoryEntry, SettingsHistoryStatus, SettingsSection,
};

pub const SETTINGS_HISTORY_LIMIT: usize = 100;
pub const MAX_CONFIG_BYTES: usize = 128 * 1024;

pub fn read_definition_source(
    data_root: &std::path::Path,
    name: &str,
) -> core::Result<Option<String>> {
    use std::io::Read;
    let file = match std::fs::File::open(data_root.join(name)) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                format!("{name}: cannot read configuration file"),
            ));
        }
    };
    let mut reader = file.take((MAX_CONFIG_BYTES + 1) as u64);
    let mut bytes = Vec::with_capacity(MAX_CONFIG_BYTES + 1);
    reader.read_to_end(&mut bytes).map_err(|_| {
        core::Error::new(
            ErrorCode::ProfileError,
            format!("{name}: cannot read configuration file"),
        )
    })?;
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            format!("{name}: file exceeds the 128 KiB bound"),
        ));
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| core::Error::new(ErrorCode::ProfileError, format!("{name}: invalid UTF-8")))
}

// A settings save reserves its revision before publishing the file. A read
// overlapping publication must never authorize a choice from either side.
pub(super) fn settings_revision(conn: &Connection) -> Result<i64> {
    conn.query_row(
        "SELECT CASE WHEN EXISTS(SELECT 1 FROM settings_history WHERE status='pending')
                     THEN -1 ELSE COALESCE(MAX(revision),0) END FROM settings_history",
        [],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

// One compiled input per open daemon database. The slot never owns admission:
// SQL checks the publication revision again inside the deciding transaction.
// File reads and parsing precede the lock. Readers wait only for the
// in-memory swap; older refreshes cannot undo a newer publication.
#[derive(Default)]
pub(super) struct TaskRouting {
    next: std::sync::atomic::AtomicU64,
    input: std::sync::RwLock<Option<RoutingInput>>,
}

struct RoutingInput {
    ticket: u64,
    revision: i64,
    routing: Result<core::RoutingConfig>,
}

impl TaskRouting {
    pub(super) fn reserve(&self) -> u64 {
        self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    pub(super) fn publish(&self, ticket: u64, revision: i64, routing: Result<core::RoutingConfig>) {
        let mut input = self
            .input
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if input
            .as_ref()
            .is_none_or(|prior| (revision, ticket) > (prior.revision, prior.ticket))
        {
            let previous = input.replace(RoutingInput {
                ticket,
                revision,
                routing,
            });
            drop(input);
            drop(previous);
        }
    }

    pub(super) fn bind(self: &std::sync::Arc<Self>, conn: &Connection) -> Result<()> {
        let input = self.clone();
        conn.create_scalar_function(
            "swarm_task_profiles",
            3,
            rusqlite::functions::FunctionFlags::SQLITE_DIRECTONLY,
            move |args| {
                let revision = args.get::<i64>(0)?;
                let role = args.get::<String>(1)?;
                let after = args.get::<Option<String>>(2)?;
                let slot = input
                    .input
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(accepted) = slot.as_ref() else {
                    return Ok(None);
                };
                if revision < 0 || revision != accepted.revision {
                    return Ok(None);
                }
                let Ok(routing) = &accepted.routing else {
                    return Ok(Some(String::new()));
                };
                Ok(Some(
                    serde_json::to_string(&routing.candidates_after(&role, after.as_deref()))
                        .expect("profile names are strings"),
                ))
            },
        )
        .map_err(sql_error!())
    }
}

pub(super) fn read_task_routing(path: &std::path::Path) -> Result<core::RoutingConfig> {
    let root = path
        .parent()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "Store has no settings directory"))?;
    read_definition_source(root, "config.toml")?
        .as_deref()
        .map(core::RoutingConfig::from_settings)
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(crate) fn prepare_routing_reader(conn: &Connection, path: &std::path::Path) -> Result<()> {
    let input = std::sync::Arc::new(TaskRouting::default());
    input.publish(0, settings_revision(conn)?, read_task_routing(path));
    input.bind(conn)
}

pub(crate) const TASK_ROUTING_INPUT: &str = "settings.task_routing.input";

pub(crate) fn task_profiles_on(
    conn: &Connection,
    role: &str,
    after: Option<&str>,
) -> Result<Option<Vec<String>>> {
    let profiles: Option<String> = conn
        .query_row(
            "SELECT swarm_task_profiles(?1,?2,?3)",
            params![settings_revision(conn)?, role, after],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let profiles = profiles.ok_or_else(|| {
        Error::new(
            ErrorCode::Conflict,
            "Task routing settings changed during admission",
        )
        .with_where(TASK_ROUTING_INPUT)
    })?;
    serde_json::from_str(&profiles).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            "Task routing settings are unavailable",
        )
        .with_where(TASK_ROUTING_INPUT)
    })
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct SettingsRouteUpdate {
    pub expected_rev: i64,
    pub definition: RoutesDefinition,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
enum SettingsChange {
    Sections(Vec<SettingsSection>),
    ProfileRoutes {
        sections: Vec<SettingsSection>,
        routes: SettingsRouteUpdate,
    },
}

impl SettingsChange {
    fn into_sections(self) -> Vec<SettingsSection> {
        match self {
            Self::Sections(sections) | Self::ProfileRoutes { sections, .. } => sections,
        }
    }
}

impl Store {
    /// Persist metadata before publishing a settings file revision. The pending
    /// row makes a crash between filesystem and SQLite effects observable.
    pub fn prepare_settings_history(
        &mut self,
        previous_revision: Option<&str>,
        current_revision: &str,
        changed_sections: &[SettingsSection],
        author: &str,
        created_at: i64,
        route_update: Option<SettingsRouteUpdate>,
    ) -> Result<i64> {
        self.ensure_writer_healthy()?;
        if !valid_revision(current_revision)
            || previous_revision.is_some_and(|revision| !valid_revision(revision))
            || changed_sections.is_empty()
            || changed_sections.len() > 16
            || author.is_empty()
            || author.len() > 256
            || created_at < 0
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings history metadata is invalid",
            ));
        }
        let sections = changed_sections.to_vec();
        let change = match route_update {
            Some(routes) => {
                routes.definition.validate()?;
                SettingsChange::ProfileRoutes { sections, routes }
            }
            None => SettingsChange::Sections(sections),
        };
        let changed_sections_json = encode_json(&change)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        tx.execute(
            "DELETE FROM settings_history
             WHERE status != 'pending' AND revision NOT IN (
                 SELECT revision FROM settings_history WHERE status != 'pending'
                 ORDER BY revision DESC LIMIT ?1
             )",
            [(SETTINGS_HISTORY_LIMIT - 1) as i64],
        )
        .map_err(sql_error!())?;
        let total: i64 = tx
            .query_row("SELECT COUNT(*) FROM settings_history", [], |row| {
                row.get(0)
            })
            .map_err(sql_error!())?;
        if total >= SETTINGS_HISTORY_LIMIT as i64 {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "settings history has unresolved pending entries; reconcile before saving",
            ));
        }
        tx.execute(
            "INSERT INTO settings_history(
                 previous_revision, current_revision, changed_sections, author, status, created_at
             ) VALUES (?1, ?2, ?3, ?4, 'pending', ?5)",
            params![
                previous_revision,
                current_revision,
                changed_sections_json,
                author,
                created_at
            ],
        )
        .map_err(sql_error!())?;
        let revision = tx.last_insert_rowid();
        commit_transaction(tx, &self.write_faulted)?;
        Ok(revision)
    }

    /// Settle one pending file publication. Repeated exact settlement is safe.
    pub fn settle_settings_history(
        &mut self,
        revision: i64,
        status: SettingsHistoryStatus,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let value = history_status(status);
        if status == SettingsHistoryStatus::Pending || revision <= 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings history settlement is invalid",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if !settle_history_tx(&tx, revision, value)? {
            let existing: Option<String> = tx
                .query_row(
                    "SELECT status FROM settings_history WHERE revision = ?1",
                    [revision],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if existing.as_deref() != Some(value) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "settings history row is not pending",
                ));
            }
        }
        commit_transaction(tx, &self.write_faulted)
    }

    /// Reconcile crash-left pending rows against the exact current config hash.
    pub fn reconcile_settings_history(&mut self, current_revision: Option<&str>) -> Result<()> {
        self.ensure_writer_healthy()?;
        if current_revision.is_some_and(|revision| !valid_revision(revision)) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings revision is invalid",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut statement = tx
            .prepare(
                "SELECT revision, previous_revision, current_revision
                 FROM settings_history WHERE status = 'pending' ORDER BY revision",
            )
            .map_err(sql_error!())?;
        let pending = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(sql_error!())?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(sql_error!())?;
        drop(statement);
        for (id, previous, next) in pending {
            let status = if current_revision == Some(next.as_str()) {
                "applied"
            } else if current_revision == previous.as_deref() {
                "not_applied"
            } else {
                "unknown"
            };
            settle_history_tx(&tx, id, status)?;
        }
        commit_transaction(tx, &self.write_faulted)
    }

    /// Return the newest retained settings changes, newest first.
    pub fn list_settings_history(&self, limit: usize) -> Result<Vec<SettingsHistoryEntry>> {
        if limit == 0 || limit > SETTINGS_HISTORY_LIMIT {
            return Err(Error::new(
                ErrorCode::Invalid,
                "settings history limit is out of range",
            ));
        }
        let mut statement = self
            .connection
            .prepare(
                "SELECT revision, previous_revision, current_revision,
                        changed_sections, author, created_at, status
                 FROM settings_history ORDER BY revision DESC LIMIT ?1",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map([limit as i64], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, String>(6)?,
                ))
            })
            .map_err(sql_error!())?;
        rows.map(|row| {
            let (
                revision,
                previous_revision,
                current_revision,
                sections,
                author,
                created_at,
                status,
            ) = row.map_err(sql_error!())?;
            let changed_sections = decode_change(&sections)?.into_sections();
            Ok(SettingsHistoryEntry {
                revision,
                previous_revision,
                current_revision,
                changed_sections,
                author,
                created_at,
                status: parse_history_status(&status)?,
            })
        })
        .collect()
    }
}

fn decode_change(raw: &str) -> Result<SettingsChange> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored settings history sections are invalid",
        )
    })
}

fn settle_history_tx(tx: &Transaction<'_>, revision: i64, status: &str) -> Result<bool> {
    let change: Option<String> = tx.query_row(
        "SELECT changed_sections FROM settings_history WHERE revision = ?1 AND status = 'pending'",
        [revision],
        |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    let Some(change) = change else {
        return Ok(false);
    };
    let sections = match decode_change(&change)? {
        SettingsChange::Sections(sections) => sections,
        SettingsChange::ProfileRoutes { sections, routes } => {
            if status == "applied" {
                definitions::accept_profile_routes_tx(tx, routes.expected_rev, &routes.definition)?;
            }
            sections
        }
    };
    tx.execute(
        "UPDATE settings_history SET status = ?1, changed_sections = ?2
         WHERE revision = ?3 AND status = 'pending'",
        params![status, encode_json(&sections)?, revision],
    )
    .map_err(sql_error!())?;
    Ok(true)
}

fn valid_revision(revision: &str) -> bool {
    revision.len() == 64 && revision.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn history_status(status: SettingsHistoryStatus) -> &'static str {
    match status {
        SettingsHistoryStatus::Pending => "pending",
        SettingsHistoryStatus::Applied => "applied",
        SettingsHistoryStatus::NotApplied => "not_applied",
        SettingsHistoryStatus::Unknown => "unknown",
    }
}

fn parse_history_status(status: &str) -> Result<SettingsHistoryStatus> {
    match status {
        "pending" => Ok(SettingsHistoryStatus::Pending),
        "applied" => Ok(SettingsHistoryStatus::Applied),
        "not_applied" => Ok(SettingsHistoryStatus::NotApplied),
        "unknown" => Ok(SettingsHistoryStatus::Unknown),
        _ => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "stored settings history status is invalid",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_routing_input_marks_unavailable_snapshot_but_not_sql_failure() {
        let conn = Connection::open_in_memory().unwrap();
        // This unit fixture models only the settings revision read. Binding,
        // publication and classification of the SQL result are production code.
        conn.execute_batch(
            "CREATE TABLE settings_history (revision INTEGER PRIMARY KEY, status TEXT NOT NULL);",
        )
        .unwrap();
        let routing = std::sync::Arc::new(TaskRouting::default());
        routing.bind(&conn).unwrap();
        routing.publish(0, 0, Ok(core::RoutingConfig::default()));
        assert_eq!(
            task_profiles_on(&conn, "default", None).unwrap(),
            Some(vec![])
        );

        conn.execute_batch("INSERT INTO settings_history VALUES (1,'pending');")
            .unwrap();
        let pending = task_profiles_on(&conn, "default", None).unwrap_err();
        assert_eq!(pending.code, ErrorCode::Conflict);
        assert_eq!(pending.failure_where.as_deref(), Some(TASK_ROUTING_INPUT));

        conn.execute_batch("UPDATE settings_history SET status='accepted';")
            .unwrap();
        let unpublished = task_profiles_on(&conn, "default", None).unwrap_err();
        assert_eq!(unpublished.code, ErrorCode::Conflict);
        assert_eq!(
            unpublished.failure_where.as_deref(),
            Some(TASK_ROUTING_INPUT)
        );

        routing.publish(1, 1, Ok(core::RoutingConfig::default()));
        assert_eq!(
            task_profiles_on(&conn, "default", None).unwrap(),
            Some(vec![])
        );

        routing.publish(2, 1, Err(Error::new(ErrorCode::ProfileError, "fixture")));
        let invalid = task_profiles_on(&conn, "default", None).unwrap_err();
        assert_eq!(invalid.code, ErrorCode::ProfileError);
        assert_eq!(invalid.failure_where.as_deref(), Some(TASK_ROUTING_INPUT));

        conn.execute_batch("DROP TABLE settings_history;").unwrap();
        let sql = task_profiles_on(&conn, "default", None).unwrap_err();
        assert_ne!(sql.failure_where.as_deref(), Some(TASK_ROUTING_INPUT));
    }
}

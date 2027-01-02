use crate::*;
use eliot_core::ErrorCode;

const BASE: i64 = 252;
// Append one SQL batch per version, starting at BASE + 1. Never edit a shipped step.
const UPGRADES: &[&str] = &[
    include_str!("../migrations/253.sql"),
    include_str!("../migrations/254.sql"),
    include_str!("../migrations/255.sql"),
];

pub(super) fn validate_read_only_schema(connection: &Connection) -> Result<()> {
    checked_schema_version(connection)
        .map(|_| ())
        .map_err(|error| error.with_where("store.open_read_only.schema"))
}

// An existing database is never an initialization target, even with no receipts.
pub(super) fn checked_schema_version(connection: &Connection) -> Result<i64> {
    let has_versions: bool = db!(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
            WHERE type='table' AND name='schema_migrations'
              AND EXISTS(SELECT 1 FROM pragma_table_info('schema_migrations') WHERE name='version'))",
        [], |row| row.get(0),
    ));
    let mut current = 0;
    if has_versions {
        let mut statement = db!(connection.prepare(
            "SELECT CASE WHEN typeof(version)='integer' THEN version ELSE 0 END
             FROM schema_migrations ORDER BY version",
        ));
        let versions = db!(statement.query_map([], |row| row.get::<_, i64>(0)));
        for version in versions {
            let version = db!(version);
            if version > Store::SCHEMA_VERSION {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    format!(
                        "Store schema {version} is newer than this release supports ({}). Use a release that supports schema {version} or select a compatible Store backup.",
                        Store::SCHEMA_VERSION
                    ),
                ));
            }
            // These numbers were never assigned. A gap elsewhere is not permission to replay.
            if version <= current || (current + 1..version).any(|v| !matches!(v, 90 | 93 | 177)) {
                return Err(Error::new(
                    ErrorCode::InvalidStore,
                    format!(
                        "Invalid Store migration receipts at version {version}. Restore a complete backup."
                    ),
                ));
            }
            current = version;
        }
    }
    if current < BASE {
        return Err(Error::new(
            ErrorCode::InvalidStore,
            format!(
                "Store schema {current} is below the supported minimum {BASE}. Restore a backup at schema {BASE} or newer."
            ),
        ));
    }
    if db!(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE recovery_pending<>0)",
        [],
        |row| row.get::<_, bool>(0),
    )) {
        return Err(Error::new(
            ErrorCode::InvalidStore,
            "Store upgrade has pending recovery. Finish startup with the previous release before retrying.",
        ));
    }
    Ok(current)
}

fn initialize_base(conn: &Connection) -> Result<()> {
    // Use exactly the same platform-specific path keys as the organization reads.
    let sql = include_str!("../migrations/252.sql")
        .replace("{checkout}", &organization::checkout_key_sql("checkout"))
        .replace(
            "{common}",
            &organization::checkout_key_sql("repo_common_dir"),
        )
        .replace("{group}", &organization::organization_group());
    db!(conn.execute_batch(&sql));
    db!(conn.execute(
        "INSERT INTO store_identity(singleton,id,since_seq) VALUES(1,?1,0)",
        [Ulid::generate().to_string()],
    ));
    Ok(())
}

impl Store {
    pub const SCHEMA_VERSION: i64 = BASE + UPGRADES.len() as i64;

    pub(super) fn migrate(&mut self, current: i64) -> Result<()> {
        if current == 0 {
            let tx = db!(self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate));
            initialize_base(&tx)?;
            commit_transaction(tx, &self.write_faulted)?;
        }
        for (version, sql) in (BASE + 1..).zip(UPGRADES) {
            if version > current {
                let tx = db!(self
                    .connection
                    .transaction_with_behavior(TransactionBehavior::Immediate));
                db!(tx.execute_batch(&sql.replace("{group}", &organization::organization_group())));
                db!(tx.execute(
                    "INSERT INTO schema_migrations(version) VALUES (?1)",
                    [version]
                ));
                commit_transaction(tx, &self.write_faulted)?;
            }
        }
        Ok(())
    }
}

use crate::*;
use eliot_core::ErrorCode;

const BASE: i64 = 252;
// Append one SQL batch per version, starting at BASE + 1. Never edit a shipped step.
const UPGRADES: &[&str] = &[
    include_str!("../migrations/253.sql"),
    include_str!("../migrations/254.sql"),
    include_str!("../migrations/255.sql"),
    include_str!("../migrations/256.sql"),
    include_str!("../migrations/257.sql"),
    include_str!("../migrations/258.sql"),
    include_str!("../migrations/259.sql"),
    include_str!("../migrations/260.sql"),
    include_str!("../migrations/261.sql"),
    include_str!("../migrations/262.sql"),
    include_str!("../migrations/263.sql"),
    include_str!("../migrations/264.sql"),
    include_str!("../migrations/265.sql"),
    include_str!("../migrations/266.sql"),
    include_str!("../migrations/267.sql"),
    include_str!("../migrations/268.sql"),
    include_str!("../migrations/269.sql"),
    include_str!("../migrations/270.sql"),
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

// Native selection and an explicit Task model can share a profile, but not
// necessarily its account. Convert each pinned route, never look it up by name.
fn migrate_profile_routes(tx: &Transaction<'_>) -> Result<()> {
    use eliot_core::api::{
        NATIVE_DEFAULT_ROUTE_MODEL, profile_account_id, seeded_profile_route_id,
    };
    let mut routes = std::collections::HashMap::new();
    let mut accounts = std::collections::HashMap::new();
    let mut entries = db!(tx.prepare(
        "SELECT DISTINCT j.value->>'id', j.value->>'harness', j.value->>'legacy_profile',
                         j.value->>'account', j.value->>'legacy_account'
         FROM accepted_definitions d, json_each(d.definition,?1) j WHERE d.kind='routes'"
    ));
    for key in ["$.legacy_account", "$.route"] {
        let mut rows = db!(entries.query([key]));
        while let Some(row) = db!(rows.next()) {
            let harness: String = db!(row.get(1));
            let account: String = db!(row.get(3));
            if let Some(name) = db!(row.get::<_, Option<String>>(4)) {
                accounts.insert(account, profile_account_id(&harness, "", Some(&name)));
            } else if let Some(profile) = db!(row.get::<_, Option<String>>(2)) {
                let id: String = db!(row.get(0));
                let account = accounts.get(&account).unwrap_or(&account);
                routes.insert(
                    id,
                    seeded_profile_route_id(
                        &harness,
                        &profile,
                        account,
                        NATIVE_DEFAULT_ROUTE_MODEL,
                    ),
                );
            }
        }
    }
    for (old, new) in routes.iter().chain(&accounts) {
        db!(tx.execute("UPDATE accepted_definitions SET definition=replace(definition,json_quote(?1),json_quote(?2))
            WHERE kind='routes' AND instr(definition,?1)>0", params![old,new]));
    }
    for (old, new) in &accounts {
        db!(tx.execute("UPDATE task_attempts SET route_binding_json=json_set(route_binding_json,'$.account_id',?2)
            WHERE route_binding_json->>'account_id'=?1", params![old,new]));
        db!(tx.execute(
            "UPDATE agents SET routing_account=?2 WHERE routing_account=?1",
            params![old, new]
        ));
        db!(tx.execute(
            "UPDATE route_limits SET scope='account-id:'||?2 WHERE scope='account-id:'||?1",
            params![old, new]
        ));
    }
    let mut agents = db!(tx.prepare(
        "SELECT id,profile_snapshot,profile_snapshot->'accepted_route_binding',task_id
        FROM agents WHERE json_type(profile_snapshot,'$.accepted_route_binding')='object'"
    ));
    let mut rows = db!(agents.query([]));
    while let Some(row) = db!(rows.next()) {
        let id: i64 = db!(row.get(0));
        let mut binding: core::AcceptedRouteBinding =
            decode_typed_json(&db!(row.get::<_, String>(2)))?;
        let scope = binding.scope()?;
        if let Some(route) = routes.get(&binding.route_id) {
            binding.route_id.clone_from(route);
        }
        if let Some(account) = accounts.get(&binding.account_id) {
            binding.account_id.clone_from(account);
        }
        // Task profiles are pinned before executable discovery, not from the Agent snapshot.
        if db!(row.get::<_, Option<String>>(3)).is_none() {
            let profile = decode_json(&db!(row.get::<_, String>(1)))?;
            binding.process_profile_rev = core::api::process_profile_revision(&profile)?;
        }
        let current = binding.scope()?;
        if scope != current {
            db!(tx.execute(
                "UPDATE route_limits SET scope=?1 WHERE scope=?2",
                params![current, scope]
            ));
            db!(tx.execute(
                "UPDATE agents SET profile_snapshot=json_set(profile_snapshot,
                '$.accepted_route_binding',json(?1)) WHERE id=?2",
                params![encode_json(&binding)?, id]
            ));
        }
    }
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
                if version == 256 {
                    migrate_profile_routes(&tx)?;
                }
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

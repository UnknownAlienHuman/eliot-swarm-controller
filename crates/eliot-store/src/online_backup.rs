use eliot_core::Result;
use rusqlite::{Connection, OpenFlags, backup::Backup};
use std::path::Path;

impl super::Store {
    /// Copy a SQLite database without interpreting or migrating its contents.
    /// SQLite's backup API replaces the destination database contents, including
    /// when the destination already exists, and reads committed WAL pages.
    pub fn copy_database(source: &Path, destination: &Path) -> Result<()> {
        #[cfg(windows)]
        let source = eliot_core::verbatim_path(source);
        #[cfg(windows)]
        let destination = eliot_core::verbatim_path(destination);
        let mut source = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(sql_error!())?;
        let mut destination = Connection::open_with_flags(
            destination,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        )
        .map_err(sql_error!())?;
        // BEGIN is deferred. Read once so commits between backup steps can't restart the copy.
        let snapshot = db!(source.transaction());
        db!(snapshot.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(())));
        let backup = Backup::new(&snapshot, &mut destination).map_err(sql_error!())?;
        backup
            .run_to_completion(1024, std::time::Duration::ZERO, None)
            .map_err(sql_error!())?;
        Ok(())
    }
}

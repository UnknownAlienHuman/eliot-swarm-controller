// The call site identifies the statement without logging its SQL or parameters.
macro_rules! sql_site {
    () => {
        concat!(file!(), ":", line!(), ":", column!())
    };
    ($statement:literal) => {
        concat!(sql_site!(), " (", $statement, ")")
    };
}

macro_rules! sql_error {
    () => {
        |error| sql_error!(error)
    };
    (@ $statement:literal) => {
        |error| sql_error!(error, $statement)
    };
    ($error:expr) => {
        $crate::translate_sql_error($error, sql_site!(), false)
    };
    ($error:expr, $statement:literal) => {
        $crate::translate_sql_error(
            $error,
            sql_site!($statement),
            matches!($statement, "COMMIT" | "ROLLBACK"),
        )
    };
}

// Store rows are read by column name so point and page queries share the
// same decoder, including on read-only snapshots from older releases.
macro_rules! stored_row {
    ($record:ident, $read:ident, { $($(#[$meta:meta])* $field:ident: $ty:ty,)* }
        legacy_defaults { $($later:ident: $later_ty:ty,)* }) => {
        pub(crate) struct $record {
            $($(#[$meta])* pub(crate) $field: $ty,)*
            $(pub(crate) $later: $later_ty,)*
        }

        pub(crate) fn $read(row: &rusqlite::Row<'_>) -> rusqlite::Result<$record> {
            Ok($record {
                $($field: row.get(stringify!($field))?,)*
                $($later: match row.get(stringify!($later)) {
                    Err(rusqlite::Error::InvalidColumnName(_)) => Default::default(),
                    value => value?,
                },)*
            })
        }
    };
}

macro_rules! command_record_select {
    () => {
        "SELECT rowid, commands.* FROM commands"
    };
}

// A consumer claim commits the transition to dispatched before native I/O.
macro_rules! undispatched_swarm_note_sql {
    () => {
        "(verb='inject' AND principal GLOB 'swarm_note:*' AND state IN ('accepted','queued'))"
    };
}

macro_rules! db {
    ($expression:expr) => {
        $expression.map_err(sql_error!())?
    };
    ($expression:expr, $statement:literal) => {
        $expression.map_err(sql_error!(@ $statement))?
    };
}

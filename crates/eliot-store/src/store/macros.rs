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

// Keep this projection in the order consumed by command_record_from_row.
macro_rules! command_record_select {
    () => {
        "SELECT id, principal, method, target, expected_generation, generation,
                expected_turn_id, turn_id, request_id, verb, args, state, outcome,
                created_at, updated_at, probe, selector, config_revision FROM commands"
    };
}

// A consumer claim commits the transition to dispatched before native I/O.
macro_rules! undispatched_swarm_note_sql {
    () => {
        "(verb='inject' AND principal GLOB 'swarm_note:*' AND state IN ('accepted','queued'))"
    };
}

// Keep all row readers in exactly the order used by agent_record_from_row.
macro_rules! agent_record_columns {
    () => {
        "agents.id, agents.generation, agents.name, agents.project, agents.harness, agents.profile,
         agents.profile_snapshot, agents.native_scope, agents.native_ref, agents.workspace, agents.effective,
         agents.pending, agents.state, agents.active_turn, agents.created_at, agents.updated_at,
         agents.origin, agents.observe_only, (agents.token IS NOT NULL AND agents.observe_only = 0),
         agents.parent, agents.root, agents.depth, agents.control, agents.profile_inherited,
         agents.profile_choice, agents.archived, agents.chat, agents.project_scope, agents.policy_opt_out_reason"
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

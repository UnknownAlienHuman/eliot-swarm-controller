use super::lifecycle::cancel_unstarted_resume_input_tx;
use super::*;
use eliot_core::ErrorCode;
use eliot_core::is_start_verb;

const WORKSPACE_COLUMNS: &str = "agent, target_generation, start_command_id, project, repo_path,
    repo_common_dir, requested_branch, base_ref, base_oid, worktree_path, frozen_setup,
    phase, setup_index, outcome, updated_at";

/// A Windows ACL undo snapshot includes one path and identity per directory.
/// Leave room for the rest of the workspace row within its 900 KiB readback cap.
pub const MAX_WORKTREE_ACL_JOURNAL_BYTES: usize = 768 * 1024;

pub(super) fn delete_agent_tree_workspaces_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM workspaces WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

/// Find a retained undo journal that the selected rollback release cannot read.
pub fn oversized_worktree_acl_journal(
    store_path: &std::path::Path,
    max_bytes: u32,
) -> Result<Option<(String, i64)>> {
    let connection =
        Connection::open_with_flags(store_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(sql_error!())?;
    // Workspace outcomes are persisted as compact JSON. Measure encoded bytes,
    // as the recovery reader does, including non-ASCII directory paths.
    connection
        .query_row(
            "SELECT agent, journal_bytes FROM (
                 SELECT agent, length(CAST(json_extract(outcome, '$.removal_write_guard') AS BLOB))
                     AS journal_bytes FROM workspaces
             ) WHERE journal_bytes > ?1 ORDER BY agent LIMIT 1",
            [max_bytes],
            |row| Ok((format_agent_id(row.get(0)?), row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())
}

pub(super) fn workspace_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<WorkspacePreparation> {
    let frozen_setup: Vec<core::WorkspaceSetup> = serde_json::from_str(&row.get::<_, String>(10)?)
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                10,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
    let phase = parse_enum(&row.get::<_, String>(11)?, "workspace phase").map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(11, rusqlite::types::Type::Text, Box::new(error))
    })?;
    let outcome = row
        .get::<_, Option<String>>(13)?
        .map(|value| serde_json::from_str(&value))
        .transpose()
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                13,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
    let setup_index = usize::try_from(row.get::<_, i64>(12)?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            12,
            rusqlite::types::Type::Integer,
            Box::new(error),
        )
    })?;
    if setup_index > frozen_setup.len() {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            12,
            rusqlite::types::Type::Integer,
            Box::new(Error::new(
                ErrorCode::Invalid,
                "stored setup index exceeds the frozen setup length",
            )),
        ));
    }
    Ok(WorkspacePreparation {
        agent: format_agent_id(row.get(0)?),
        target_generation: row.get(1)?,
        start_command_id: row.get(2)?,
        project: row.get(3)?,
        repo_path: row.get(4)?,
        repo_common_dir: row.get(5)?,
        requested_branch: row.get(6)?,
        base_ref: row.get(7)?,
        base_oid: row.get(8)?,
        worktree_path: row.get(9)?,
        frozen_setup,
        phase,
        setup_index,
        outcome,
        updated_at: row.get(14)?,
    })
}

pub(super) struct NativeBranchCheckout<'a> {
    pub branch: &'a str,
    pub detached: bool,
    pub cwd: std::borrow::Cow<'a, str>,
    pub started_at_ms: i64,
    pub completed_at_ms: i64,
}

pub(super) fn checkout_target_matches(checkout: &NativeBranchCheckout<'_>, target: &str) -> bool {
    if !checkout.detached {
        return checkout.branch == target;
    }
    matches!(target.len(), 40 | 64)
        && target.bytes().all(|byte| byte.is_ascii_hexdigit())
        && (7..=target.len()).contains(&checkout.branch.len())
        && target
            .get(..checkout.branch.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(checkout.branch))
}

/// Both recovery discovery and the transactional workspace gate use the same
/// retained tool proof. Older events carry the adapter's structured checkout
/// fact. A shell execution receipt carries the native working directory and
/// leaves command interpretation to this shared layer.
pub(super) fn native_branch_checkout<'a>(
    start: &'a Value,
    terminal: &'a Value,
    start_ts: i64,
) -> Option<NativeBranchCheckout<'a>> {
    let item = start["item_id"].as_str().filter(|id| !id.is_empty())?;
    let turn = start["turn_id"].as_str().filter(|id| !id.is_empty())?;
    let tool = start["tool"].as_str()?;
    if terminal["item_id"].as_str() != Some(item)
        || terminal["turn_id"].as_str() != Some(turn)
        || terminal["tool"].as_str() != Some(tool)
        || terminal["command_id"] != start["command_id"]
        || terminal["status"].as_str() != Some("completed")
        || start["native_background"].as_bool() == Some(true)
    {
        return None;
    }

    let fact = &terminal["git_branch_switch"];
    let (branch, detached, cwd, started_at_ms, completed_at_ms) = if !fact.is_null() {
        let cwd = fact["cwd"].as_str()?;
        if tool != "commandExecution"
            || terminal["exit_code"].as_i64() != Some(0)
            || fact["item_id"].as_str() != Some(item)
            || fact["turn_id"].as_str() != Some(turn)
            || core::workspace_path_key(start["cwd"].as_str()?) != core::workspace_path_key(cwd)
        {
            return None;
        }
        (
            fact["branch"].as_str()?,
            false,
            cwd.into(),
            start["native_at_ms"].as_i64().unwrap_or(start_ts),
            fact["native_at_ms"].as_i64()?,
        )
    } else if tool == "commandExecution" {
        // Codex retained the original shell text, cwd and exit code even when
        // its narrow structured switch mapper could not recognize the command.
        let command = start["command"].as_str()?;
        // Older receipts lack a truncation bit. The UTF-8 cap can round down
        // by up to three bytes when it cuts through a character.
        if terminal["exit_code"].as_i64() != Some(0)
            || command.len() >= core::limits::MAX_TOOL_COMMAND_BYTES - 3
        {
            return None;
        }
        let (branch, cwd, detached) = codex_git_checkout(command, start["cwd"].as_str()?)?;
        (
            branch,
            detached,
            cwd,
            start["native_at_ms"].as_i64().unwrap_or(start_ts),
            terminal["native_at_ms"].as_i64()?,
        )
    } else {
        // The adapter attaches shell_execution_cwd to a successful shell
        // terminal. Claude derives that verdict from the native is_error flag.
        if start["tool_kind"].as_str() != Some("shell")
            || terminal["tool_kind"].as_str() != Some("shell")
            || start["command_truncated"].as_bool() != Some(false)
        {
            return None;
        }
        let (branch, cwd, detached) = direct_git_checkout(
            start["command"].as_str()?,
            terminal["shell_execution_cwd"].as_str()?,
        )?;
        (
            branch,
            detached,
            cwd,
            start["native_at_ms"].as_i64()?,
            terminal["native_at_ms"].as_i64()?,
        )
    };
    (std::path::Path::new(cwd.as_ref()).is_absolute()
        && started_at_ms > 0
        && started_at_ms <= completed_at_ms)
        .then_some(NativeBranchCheckout {
            branch,
            detached,
            cwd,
            started_at_ms,
            completed_at_ms,
        })
}

fn codex_git_checkout<'a>(
    command: &'a str,
    native_cwd: &'a str,
) -> Option<(&'a str, std::borrow::Cow<'a, str>, bool)> {
    if !cfg!(windows) {
        return direct_git_checkout(command, native_cwd);
    }

    // A PowerShell tool can fetch before switching and inspect the result
    // afterward. Recognize a literal top-level command only, with a prefix
    // that cannot change its cwd. Stop at any unrecognized statement instead
    // of searching arbitrary shell text for a Git-looking substring.
    for statement in command.split(';').map(str::trim) {
        if let Some(checkout) = direct_git_checkout(statement, native_cwd) {
            return Some(checkout);
        }
        if statement != "if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }"
            && !literal_checkout_words(statement).is_some_and(|words| {
                matches!(words.as_slice(), ["git" | "git.exe", "fetch", remote, reference]
                    if !remote.starts_with('-') && !reference.starts_with('-'))
            })
        {
            return None;
        }
    }
    None
}

/// Read only a direct Git invocation, with an optional literal directory
/// selected by a leading cd or Git's global -C. Never evaluate shell input.
fn direct_git_checkout<'a>(
    command: &'a str,
    native_cwd: &'a str,
) -> Option<(&'a str, std::borrow::Cow<'a, str>, bool)> {
    let words = literal_checkout_words(command)?;
    let mut cwd = std::borrow::Cow::Borrowed(native_cwd);
    let git = match words.as_slice() {
        ["cd", directory, "&&", git @ ..] => {
            cwd = checkout_directory(&cwd, directory)?.into();
            git
        }
        git => git,
    };
    let ["git" | "git.exe", args @ ..] = git else {
        return None;
    };
    let args = match args {
        ["-C", directory, args @ ..] => {
            cwd = checkout_directory(&cwd, directory)?.into();
            args
        }
        args => args,
    };
    let (branch, detached) = match args {
        ["switch" | "checkout", branch]
        | [
            "switch",
            "-c" | "-C" | "--create" | "--force-create" | "--",
            branch,
        ]
        | ["checkout", "-b" | "-B", branch]
        | ["branch", "-m" | "-M" | "--move" | "--force-move", branch] => (*branch, false),
        [
            "switch",
            "-c" | "-C" | "--create" | "--force-create",
            branch,
            start_point,
        ]
        | ["checkout", "-b" | "-B", branch, start_point]
            if !start_point.starts_with('-') =>
        {
            (*branch, false)
        }
        ["switch" | "checkout", "--detach", oid]
            if (7..=64).contains(&oid.len())
                && oid.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            (*oid, true)
        }
        _ => return None,
    };
    if !detached
        && (branch
            .chars()
            .any(|ch| !ch.is_alphanumeric() && !matches!(ch, '.' | '-' | '_' | '/'))
            || core::api::validate_integration_branch(branch).is_err())
    {
        return None;
    }
    Some((branch, cwd, detached))
}

fn literal_checkout_words(mut rest: &str) -> Option<Vec<&str>> {
    let mut words = Vec::new();
    loop {
        rest = rest.trim_start_matches([' ', '\t']);
        let Some(first) = rest.chars().next() else {
            return Some(words);
        };
        if words.len() == 9 {
            return None;
        }
        if let Some(after) = rest.strip_prefix("&&") {
            words.push("&&");
            rest = after;
            continue;
        }
        let quoted = matches!(first, '\'' | '"');
        let word;
        if quoted {
            let content = &rest[1..];
            let end = content.find(first)?;
            (word, rest) = (&content[..end], &content[end + 1..]);
            if (!rest.is_empty() && !rest.starts_with([' ', '\t']) && !rest.starts_with("&&"))
                || (first == '"' && (word.ends_with('\\') || word.contains("\\\\")))
            {
                return None;
            }
        } else {
            let end = rest.find([' ', '\t', '&']).unwrap_or(rest.len());
            (word, rest) = rest.split_at(end);
        }
        if word.is_empty()
            || word.chars().any(|ch| {
                !ch.is_alphanumeric()
                    && !matches!(ch, '.' | '-' | '_' | '/' | ':')
                    && !(quoted && matches!(ch, ' ' | '\\'))
            })
        {
            return None;
        }
        words.push(word);
    }
}

fn checkout_directory(base: &str, directory: &str) -> Option<String> {
    use std::path::{Component, Path, PathBuf};

    let directory = Path::new(directory);
    if directory == Path::new("&&")
        || directory
            .components()
            .any(|part| part == Component::ParentDir)
        || (!directory.is_absolute()
            && (directory.has_root()
                || matches!(directory.components().next(), Some(Component::Prefix(_)))))
    {
        return None;
    }
    let path = Path::new(base).join(directory);
    if !path.is_absolute() {
        return None;
    }
    path.components()
        .collect::<PathBuf>()
        .into_os_string()
        .into_string()
        .ok()
}

struct CheckoutEvidence<'a> {
    target: &'a str,
    git_checkout: Option<&'a core::WorkspaceGitCheckout>,
    native_event_seq: Option<i64>,
    native_start_seq: Option<i64>,
    native_generation: Option<i64>,
    native_at_ms: Option<i64>,
    native_started_at_ms: Option<i64>,
}

fn valid_checkout_evidence(
    tx: &Transaction<'_>,
    agent: i64,
    workspace: &str,
    evidence: CheckoutEvidence<'_>,
) -> Result<bool> {
    if let Some(proof) = evidence.git_checkout {
        validate_git_oid(&proof.head)?;
        let Some(generation) = evidence.native_generation else {
            return Ok(false);
        };
        // The workspace manager matches the live checkout and its reflog to
        // the receipt. Confirm the process that could have emitted the receipt.
        return tx
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM commands
              WHERE id=?1 AND target=?2 AND generation=?3 AND state='applied'
                AND verb IN ('launch','resume') AND created_at<=?4)",
                params![
                    proof.start_command_id,
                    agent,
                    generation,
                    proof.at_ms.saturating_add(999)
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!());
    }
    let (
        Some(terminal_seq),
        Some(start_seq),
        Some(generation),
        Some(completed_at),
        Some(started_at),
    ) = (
        evidence.native_event_seq,
        evidence.native_start_seq,
        evidence.native_generation,
        evidence.native_at_ms,
        evidence.native_started_at_ms,
    )
    else {
        return Ok(false);
    };
    if start_seq >= terminal_seq {
        return Ok(false);
    }
    let pair: Option<(String, i64, String)> = tx
        .query_row(
            "SELECT s.data, s.ts, c.data FROM events s JOIN events c
               ON s.agent = c.agent AND s.generation = c.generation
             WHERE s.seq = ?1 AND c.seq = ?2 AND s.agent = ?3 AND s.generation = ?4
               AND s.source = 'stream' AND c.source = 'stream'
               AND s.native_id IS NOT NULL AND c.native_id IS NOT NULL
               AND s.kind = 'tool.started' AND c.kind = 'tool.completed'",
            params![start_seq, terminal_seq, agent, generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((start, start_ts, terminal)) = pair else {
        return Ok(false);
    };
    let start: Value = serde_json::from_str(&start).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "invalid persisted native tool start",
        )
    })?;
    let terminal: Value = serde_json::from_str(&terminal).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "invalid persisted native tool completion",
        )
    })?;
    Ok(
        native_branch_checkout(&start, &terminal, start_ts).is_some_and(|checkout| {
            checkout_target_matches(&checkout, evidence.target)
                && core::workspace_path_key(&checkout.cwd) == core::workspace_path_key(workspace)
                && checkout.started_at_ms == started_at
                && checkout.completed_at_ms == completed_at
        }),
    )
}

fn valid_branch_switch_evidence(
    tx: &Transaction<'_>,
    agent: i64,
    drift: &core::WorkspaceBranchDrift,
    workspace: &str,
) -> Result<bool> {
    if drift.native_from_branch.as_deref() == Some(drift.observed_branch.as_str()) {
        return Ok(false);
    }
    valid_checkout_evidence(
        tx,
        agent,
        workspace,
        CheckoutEvidence {
            target: &drift.observed_branch,
            git_checkout: drift.git_checkout.as_ref(),
            native_event_seq: drift.native_event_seq,
            native_start_seq: drift.native_start_seq,
            native_generation: drift.native_generation,
            native_at_ms: drift.native_at_ms,
            native_started_at_ms: drift.native_started_at_ms,
        },
    )
}

fn prior_workspace_ready_result(workspace: &WorkspacePreparation) -> Option<&Value> {
    let outcome = workspace
        .outcome
        .as_ref()?
        .get("resume_previous")?
        .get("outcome")?;
    (outcome["stage"] == "creation")
        .then(|| outcome.get("result"))
        .flatten()
        .filter(|result| {
            matches!(
                result["state"].as_str(),
                Some("verified" | "verified_detached")
            )
        })
        .or_else(|| outcome.get("verified_creation"))
}

fn prior_workspace_head_identity(
    workspace: &WorkspacePreparation,
) -> Option<core::WorkspaceHeadIdentity> {
    let result = prior_workspace_ready_result(workspace)?;
    let head = result.get("head")?.as_str()?.to_owned();
    match result.get("state")?.as_str()? {
        "verified" => Some(core::WorkspaceHeadIdentity::Symbolic {
            branch: result.get("branch")?.as_str()?.to_owned(),
            head,
        }),
        "verified_detached" => Some(core::WorkspaceHeadIdentity::Detached { head }),
        _ => None,
    }
}

fn prior_workspace_detached_drift(
    workspace: &WorkspacePreparation,
) -> Option<core::WorkspaceDetachedDrift> {
    let result = prior_workspace_ready_result(workspace)?;
    (result["state"] == "verified_detached")
        .then(|| result.get("checkout_drift"))
        .flatten()
        .and_then(|drift| serde_json::from_value(drift.clone()).ok())
}

fn prior_detached_start_applied(
    tx: &Transaction<'_>,
    agent: i64,
    workspace: &WorkspacePreparation,
) -> Result<bool> {
    let Some(start) = workspace
        .outcome
        .as_ref()
        .and_then(|outcome| outcome["resume_previous"]["start_command_id"].as_str())
    else {
        return Ok(false);
    };
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM commands
         WHERE id=?1 AND target=?2 AND generation=?3 AND state='applied'
           AND verb IN ('launch','resume'))",
        params![start, agent, workspace.target_generation.saturating_sub(1)],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(super) fn load_workspace(
    connection: &Connection,
    agent: i64,
) -> Result<Option<WorkspacePreparation>> {
    connection
        .prepare_cached(&format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE agent = ?1"
        ))
        .map_err(sql_error!())?
        .query_row([agent], workspace_from_row)
        .optional()
        .map_err(sql_error!())
}

pub(super) fn load_workspace_by_path(
    connection: &Connection,
    path: &str,
) -> Result<Option<WorkspacePreparation>> {
    connection
        .prepare_cached(&format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE worktree_path = ?1"
        ))
        .map_err(sql_error!())?
        .query_row([path], workspace_from_row)
        .optional()
        .map_err(sql_error!())
}

/// Resolve a durable, workspace-scoped worktree removal fence. The retained
/// command row catches accepted/queued removals before dispatch has written a
/// workspace marker; the marker preserves exact readback for dispatched and
/// legacy rows.
pub(super) fn workspace_removal_fence_tx(
    connection: &Connection,
    agent_num: i64,
    workspace: &WorkspacePreparation,
) -> Result<Option<String>> {
    if parse_agent_id(&workspace.agent)? != agent_num {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "workspace removal fence belongs to another Agent",
        ));
    }

    let marker = workspace
        .outcome
        .as_ref()
        .filter(|outcome| outcome["stage"] == "removal");
    let marker_command_id = marker
        .and_then(|outcome| outcome["command_id"].as_str())
        .map(str::to_owned);
    if marker.is_some() && marker_command_id.is_none() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "workspace removal marker has no exact command ID",
        ));
    }

    if let Some(command_id) = marker_command_id.as_deref()
        && let Some(command) = load_command_record(connection, command_id)?
    {
        if command.target != Some(agent_num)
            || command.command.verb != "worktree.remove"
            || command
                .command
                .args
                .get("target_generation")
                .is_some_and(|generation| generation.as_i64() != Some(workspace.target_generation))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "workspace removal marker does not match its exact command scope",
            ));
        }
        match command.state {
            CommandState::Accepted
            | CommandState::Queued
            | CommandState::Dispatched
            | CommandState::Unknown => return Ok(Some(command_id.to_owned())),
            CommandState::Applied if workspace.phase == WorkspacePhase::Removed => {
                return Ok(Some(command_id.to_owned()));
            }
            CommandState::Applied => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "applied worktree removal does not match the retained workspace phase",
                ));
            }
            CommandState::Failed
                if command
                    .command
                    .outcome
                    .as_ref()
                    .is_some_and(worktree_failure_may_have_effect)
                    || marker.is_some_and(worktree_failure_may_have_effect) =>
            {
                return Ok(Some(command_id.to_owned()));
            }
            CommandState::Rejected | CommandState::Failed | CommandState::Cancelled
                if matches!(
                    workspace.phase,
                    WorkspacePhase::Removing | WorkspacePhase::Unknown | WorkspacePhase::Removed
                ) =>
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "settled worktree removal does not match the retained workspace phase",
                ));
            }
            CommandState::Rejected | CommandState::Failed | CommandState::Cancelled => {}
        }
    } else if let Some(command_id) = marker_command_id
        && !(matches!(
            workspace.phase,
            WorkspacePhase::Ready | WorkspacePhase::Failed
        ) && marker.is_some_and(|marker| {
            marker["result"]["state"] == "failed" && !worktree_failure_may_have_effect(marker)
        }))
    {
        // A retained marker can prove a refusal after command pruning.
        // Missing or uncertain settlement stays fenced.
        return Ok(Some(command_id));
    }

    let mut statement = connection
        .prepare(
            "SELECT id, generation, args, state, outcome FROM commands
             WHERE target = ?1 AND verb = 'worktree.remove'
               AND state IN ('accepted', 'queued', 'dispatched', 'unknown', 'failed')
             ORDER BY created_at, id",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([agent_num], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        })
        .map_err(sql_error!())?;
    for retained in rows {
        let (command_id, generation, args, state, outcome) = retained.map_err(sql_error!())?;
        if state == "failed" {
            let outcome = outcome.as_deref().map(decode_json).transpose()?;
            if !outcome
                .as_ref()
                .is_some_and(worktree_failure_may_have_effect)
            {
                continue;
            }
        }
        let args: Value = serde_json::from_str(&args).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "retained worktree removal arguments are invalid",
            )
        })?;
        match args.get("target_generation") {
            Some(value) => {
                let target_generation = value.as_i64().ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "retained worktree removal has an invalid target generation",
                    )
                })?;
                if target_generation == workspace.target_generation {
                    return Ok(Some(command_id));
                }
            }
            None if generation == Some(workspace.target_generation) => {
                // Older commands without a target_generation argument are
                // scoped by their retained command generation.
                return Ok(Some(command_id));
            }
            None => {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!("legacy worktree removal {command_id} has no exact workspace scope"),
                ));
            }
        }
    }

    Ok(None)
}

fn worktree_failure_may_have_effect(outcome: &Value) -> bool {
    let dispatched = outcome
        .get("native_git_write_dispatched")
        .and_then(Value::as_bool);
    let result = outcome.get("result").unwrap_or(outcome);
    dispatched == Some(true)
        || (dispatched.is_none()
            && matches!(
                result["code"].as_str(),
                Some("platform_io" | "store_io" | "source_integrity")
            ))
}

impl Store {
    pub fn worktree_failure_may_have_effect(outcome: &Value) -> bool {
        worktree_failure_may_have_effect(outcome)
    }
}

/// Rebind the operational receipt and Git artifacts to the successor's exact
/// generation. Preserve the first preparation identity and all Git/setup facts.
pub(super) fn transfer_workspace_custody(
    tx: &Transaction<'_>,
    path: &str,
    from: &Agent,
    to: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(workspace) = load_workspace_by_path(tx, path)? else {
        return Ok(()); // Adopted checkout without a Swarm preparation.
    };
    if workspace.agent != from.id || workspace.phase != WorkspacePhase::Ready {
        return Ok(()); // The existing owner stays protected from deletion.
    }
    let from_num = parse_agent_id(&from.id)?;
    let to_num = parse_agent_id(&to.id)?;
    let start: Option<String> = tx
        .query_row(
            "SELECT id FROM commands WHERE target=?1 AND generation=?2
             AND verb IN ('launch','resume') AND state='applied'
             ORDER BY created_at DESC,id DESC LIMIT 1",
            params![to_num, to.generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(start) = start else {
        // A long-lived idle destination can outlast command retention. Its
        // assignment may still transfer, but it has no start receipt to bind.
        return Ok(());
    };
    let original = json!({"agent": workspace.agent, "generation": workspace.target_generation,
        "start_command_id": workspace.start_command_id});
    db!(tx.execute(
        "UPDATE workspaces SET agent=?1,target_generation=?2,start_command_id=?3,
         original_preparation=COALESCE(original_preparation,?4) WHERE agent=?5",
        params![
            to_num,
            to.generation,
            start,
            encode_json(&original)?,
            from_num
        ],
    ));
    let ancestry = encode_json(&json!([format!("{}:{}", to.id, to.generation)]))?;
    db!(cleanup::transfer_workspace_artifacts_tx(
        tx,
        cleanup::WorkspaceArtifactTransfer {
            successor_agent: to_num,
            successor_generation: to.generation,
            successor_id: &to.id,
            ancestry_json: &ancestry,
            predecessor_agent: from_num,
            path,
        },
    ));
    close_drained_workspace_process_source(tx, from_num, workspace.target_generation, now, events)?;
    Ok(())
}

pub(super) fn require_workspace_owner_deletable(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    if let Some(workspace) = load_workspace(tx, parse_agent_id(&agent.id)?)?
        && workspace.phase != WorkspacePhase::Removed
    {
        if project_assignment::workspace_path_bound(tx, &workspace.worktree_path)? {
            return Err(Error::new(
                ErrorCode::WorkspacePathBound,
                "worktree is bound to a current project assignment",
            ));
        }
        if workspace_has_borrowers(tx, Some(&agent.id), &workspace.worktree_path)? {
            return Err(Error::new(
                ErrorCode::WorkspaceHasBorrowers,
                "another nonterminal Agent references this worktree or a descendant",
            ));
        }
    }
    Ok(())
}

pub(super) fn workspace_phase_name(phase: WorkspacePhase) -> &'static str {
    match phase {
        WorkspacePhase::Creating => "creating",
        WorkspacePhase::SetupReady => "setup_ready",
        WorkspacePhase::SetupRunning => "setup_running",
        WorkspacePhase::Ready => "ready",
        WorkspacePhase::Unknown => "unknown",
        WorkspacePhase::Failed => "failed",
        WorkspacePhase::Removing => "removing",
        WorkspacePhase::Removed => "removed",
    }
}

pub(super) fn workspace_cancel_requested(workspace: &WorkspacePreparation) -> bool {
    workspace
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("cancel_requested"))
        .and_then(Value::as_bool)
        == Some(true)
}

pub(super) fn require_absolute_workspace_path(path: &str) -> Result<()> {
    let bytes = path.as_bytes();
    let absolute = path.starts_with('/')
        || path.starts_with("\\\\")
        || (bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && matches!(bytes[2], b'/' | b'\\'));
    if !absolute
        || path.contains('\0')
        || path.starts_with("\\\\.\\")
        || path.replace('\\', "/").split('/').any(|part| part == "..")
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "workspace reference must be an absolute non-traversing path",
        ));
    }
    Ok(())
}

pub(super) fn validate_setup_file(file: &FrozenSetupFile) -> Result<()> {
    require_absolute_workspace_path(&file.canonical_path)?;
    if file.size > i64::MAX as u64
        || file.sha256.len() != 64
        || !file.sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid frozen setup file size or SHA-256",
        ));
    }
    Ok(())
}

/// Windows length budget for a managed destination: the complete path,
/// including the trailing NUL, stays under 260 characters so generated
/// names are always launchable. Mirrors the daemon freeze gate.
const MAX_FINAL_PATH_LEN: usize = 260;

/// Finalize a daemon-prepared standard directory with the admitted Agent
/// ID: branch `<project>/<agent>/work`, with path leaf
/// `<agent>-<task-slug>` under the frozen worktrees parent.
/// The Store is the only place that knows both the worktrees root (from the
/// frozen placeholder's parent) and the admitted Agent ID, so the standard
/// is implemented once here and never derives from caller command-id syntax.
/// An explicitly requested branch always wins and is preserved; a `None`
/// branch mints the standard branch. The finalized branch and path are
/// validated here, not the frozen placeholder: the placeholder is short by
/// construction while the finalized leaf carries the task slug.
fn finalize_generated_naming(
    connection: &Connection,
    input: &WorkspacePreparationInput,
    agent_id: &str,
    naming: &core::GeneratedWorktreeNaming,
) -> Result<(String, String)> {
    require_nonempty(&naming.project_slug, "generated project slug")?;
    require_nonempty(&naming.task_slug, "generated task slug")?;
    let branch = match naming.branch.as_deref() {
        Some(explicit) => {
            require_nonempty(explicit, "requested workspace branch")?;
            if explicit.starts_with('-') || explicit.contains('\0') {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "invalid requested workspace branch",
                ));
            }
            explicit.to_owned()
        }
        None => core::standard_branch(&naming.project_slug, agent_id),
    };
    if branch.starts_with('-') || branch.contains('\0') {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid generated workspace branch",
        ));
    }
    require_branch_namespace_free(connection, &input.repo_common_dir, &branch)?;
    let parent = std::path::Path::new(&input.worktree_path)
        .parent()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "generated worktree path has no parent"))?;
    let path = parent.join(core::standard_leaf(agent_id, &naming.task_slug));
    let path = path.to_str().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "generated worktree path is not valid UTF-8",
        )
    })?;
    require_absolute_workspace_path(path)?;
    // The finalized leaf is longer than the frozen placeholder, so the
    // complete destination is budgeted here; device names (such as `aux`)
    // are refused even though the slugs escape them by construction.
    if path.len() >= MAX_FINAL_PATH_LEN {
        return Err(Error::new(
            ErrorCode::Invalid,
            "generated worktree path exceeds the Windows length limit",
        ));
    }
    if path
        .replace('\\', "/")
        .split('/')
        .filter(|part| !part.is_empty())
        .any(|part| {
            let stem = part.split('.').next().unwrap_or(part);
            core::is_windows_device_slug(stem)
        })
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "generated worktree path carries a Windows device name",
        ));
    }
    if path == input.repo_path {
        return Err(Error::new(
            ErrorCode::Invalid,
            "prepared worktree must differ from owner repository",
        ));
    }
    if load_workspace_by_path(connection, path)?.is_some() {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "generated worktree path is already managed",
        ));
    }
    Ok((branch, path.to_owned()))
}

/// The finalized branch must not collide with the managed branch namespace:
/// an existing managed `atlas/a1` blocks a new `atlas/a1/work`, and an
/// existing managed `atlas/a1/work` blocks a new `atlas/a1`. Git-level
/// collisions were already refused at freeze time for the placeholder
/// prefix. A `<project>/aN` ref parent is reserved to one managed worktree so
/// a later explicit sibling cannot enter a sandbox's writable ref directory.
fn require_branch_namespace_free(
    connection: &Connection,
    repo_common_dir: &str,
    branch: &str,
) -> Result<()> {
    let mut statement = connection
        .prepare("SELECT requested_branch FROM workspaces WHERE repo_common_dir = ?1 AND phase <> 'removed'")
        .map_err(sql_error!())?;
    let mut rows = statement.query([repo_common_dir]).map_err(sql_error!())?;
    let mut existing: Vec<String> = Vec::new();
    while let Some(row) = rows.next().map_err(sql_error!())? {
        existing.push(row.get(0).map_err(sql_error!())?);
    }
    if let Some(namespace) = agent_ref_namespace(branch)
        && existing.iter().any(|other| {
            agent_ref_namespace(other).is_some_and(|other_namespace| {
                core::workspace_path_key(other_namespace) == core::workspace_path_key(namespace)
            })
        })
    {
        return Err(Error::new(
            ErrorCode::AlreadyExists,
            "managed worktrees cannot share an Agent branch namespace",
        ));
    }
    let mut prefix = String::new();
    for component in branch.split('/') {
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(component);
        if prefix.len() == branch.len() {
            break;
        }
        if existing.iter().any(|other| other == &prefix) {
            return Err(Error::new(
                ErrorCode::AlreadyExists,
                "generated worktree branch conflicts with an existing branch",
            ));
        }
    }
    let nested = format!("{branch}/");
    if existing.iter().any(|other| other.starts_with(&nested)) {
        return Err(Error::new(
            ErrorCode::AlreadyExists,
            "generated worktree branch conflicts with an existing branch namespace",
        ));
    }
    Ok(())
}

fn agent_ref_namespace(branch: &str) -> Option<&str> {
    let (project, rest) = branch.split_once('/')?;
    let (agent, _) = rest.split_once('/')?;
    if project.is_empty() || !is_agent_id_component(agent) {
        return None;
    }
    Some(&branch[..project.len() + 1 + agent.len()])
}

fn is_agent_id_component(agent: &str) -> bool {
    let Some((&prefix, digits)) = agent.as_bytes().split_first() else {
        return false;
    };
    (prefix == b'a' || (cfg!(windows) && prefix == b'A'))
        && !digits.is_empty()
        && digits.iter().all(u8::is_ascii_digit)
}

pub(super) fn validate_workspace_input(input: &WorkspacePreparationInput) -> Result<()> {
    if encode_json(input)?.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "workspace preparation exceeds its bound",
        ));
    }
    require_nonempty(&input.project, "workspace project")?;
    require_nonempty(&input.requested_branch, "workspace branch")?;
    if input.requested_branch.starts_with('-') || input.requested_branch.contains('\0') {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid requested workspace branch",
        ));
    }
    if let Some(base) = &input.base_ref {
        require_nonempty(base, "workspace base ref")?;
    }
    validate_git_oid(&input.base_oid)?;
    for path in [
        &input.repo_path,
        &input.repo_common_dir,
        &input.worktree_path,
    ] {
        require_absolute_workspace_path(path)?;
    }
    if input.repo_path == input.worktree_path {
        return Err(Error::new(
            ErrorCode::Invalid,
            "prepared worktree must differ from owner repository",
        ));
    }
    for setup in &input.frozen_setup {
        validate_setup_file(&setup.program)?;
        if setup.timeout_ms == 0 || setup.timeout_ms > i64::MAX as u64 {
            return Err(Error::new(ErrorCode::Invalid, "invalid setup timeout"));
        }
        for arg in &setup.args {
            match arg {
                WorkspaceSetupArg::Literal(value) if value.contains('\0') => {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "setup argument contains NUL",
                    ));
                }
                WorkspaceSetupArg::Literal(_) => {}
                WorkspaceSetupArg::File(file) => validate_setup_file(file)?,
            }
        }
    }
    Ok(())
}

pub(super) fn managed_path_contains(root: &str, candidate: &str) -> bool {
    fn normalized(path: &str) -> String {
        #[cfg(windows)]
        {
            let path = path.replace('\\', "/");
            let path = match path.strip_prefix("//?/UNC/") {
                Some(rest) => format!("//{rest}"),
                None => path.strip_prefix("//?/").unwrap_or(&path).to_owned(),
            };
            path.to_ascii_lowercase()
        }
        #[cfg(not(windows))]
        {
            path.to_owned()
        }
    }
    let root = normalized(root);
    let candidate = normalized(candidate);
    let mut candidate = Path::new(&candidate).components();
    Path::new(&root)
        .components()
        .all(|component| candidate.next() == Some(component))
}

pub(super) fn workspace_paths_overlap(first: &str, second: &str) -> bool {
    managed_path_contains(first, second) || managed_path_contains(second, first)
}

pub(super) fn overlaps_task_workspace(
    connection: &Connection,
    path: &str,
    except_attempt: Option<&str>,
) -> Result<bool> {
    let mut statement = db!(connection.prepare_cached(
        "SELECT json_extract(workspace_json,'$.worktree_path') FROM task_attempt_custody
         WHERE workspace_json IS NOT NULL AND workspace_state<>'removed'
           AND attempt_id IS NOT ?1"
    ));
    let paths = db!(statement.query_map([except_attempt], |row| row.get::<_, String>(0)));
    for other in paths {
        if workspace_paths_overlap(path, &other.map_err(sql_error!())?) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn require_no_task_workspace(connection: &Connection, path: &str) -> Result<()> {
    if overlaps_task_workspace(connection, path, None)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "Workspace overlaps a retained Task worktree",
        ));
    }
    Ok(())
}

pub(super) fn require_managed_path_ready(connection: &Connection, path: &str) -> Result<()> {
    require_no_task_workspace(connection, path)?;
    require_managed_path_ready_for(connection, path, None)
}

fn require_managed_path_ready_for(
    connection: &Connection,
    path: &str,
    setup_owner: Option<i64>,
) -> Result<()> {
    cleanup::require_cache_workspace_unreserved(connection, path)?;
    // During unresolved removal an Agent rooted above the worktree can
    // still write into it. Other preparation phases gate only descendants.
    let mut statement = connection
        .prepare(
            "SELECT worktree_path, CASE WHEN phase = 'removing'
                     OR (phase = 'unknown' AND json_extract(outcome, '$.stage') = 'removal')
                     THEN 1 ELSE 0 END
             FROM workspaces
             WHERE (phase <> 'ready' OR json_extract(outcome, '$.cancel_requested') = 1)
               AND (?1 IS NULL OR agent <> ?1)",
        )
        .map_err(sql_error!())?;
    let roots = statement
        .query_map([setup_owner], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
        })
        .map_err(sql_error!())?;
    for root in roots {
        let (root, removing) = root.map_err(sql_error!())?;
        if removing && managed_path_contains(path, &root) {
            return Err(Error::new(
                ErrorCode::BadState,
                "workspace overlaps a worktree whose removal is unresolved",
            ));
        }
        if managed_path_contains(&root, path) {
            return Err(Error::new(
                ErrorCode::BadState,
                "containing managed workspace is not ready or was removed",
            ));
        }
    }
    Ok(())
}

pub(super) fn launch_snapshot_with_native_store(
    agent: &Agent,
    expected: &Agent,
    preparation: &core::ProfileStoreResult,
    command_id: &str,
) -> Result<String> {
    if expected.id != agent.id
        || expected.generation != 0
        || expected.state != AgentState::Created
        || expected.harness != agent.harness
        || expected.profile != agent.profile
        || expected.workspace != agent.workspace
        || expected.profile_snapshot != agent.profile_snapshot
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "launch target changed during native store verification",
        ));
    }
    let binding = &preparation.binding;
    let mut snapshot = agent.profile_snapshot.clone();
    let object = snapshot.as_object_mut().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "frozen profile snapshot must be an object",
        )
    })?;
    if let Some(retained) = object.get("native_store_binding") {
        let retained: NativeStoreBinding =
            serde_json::from_value(retained.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "retained native store binding is invalid",
                )
            })?;
        if retained != *binding {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "retained native store binding cannot be replaced",
            ));
        }
    } else {
        object.insert(
            "native_store_binding".to_owned(),
            serde_json::to_value(binding)
                .map_err(|error| Error::new(ErrorCode::Invalid, error.to_string()))?,
        );
    }
    // A child may inherit its parent's frozen profile, including that
    // parent's launch-only metadata. This fresh generation-zero dispatch
    // binds its own preparation; retained/uncertain commands cannot enter here.
    object.remove("native_launch_metadata");
    if preparation.startup.is_some() || preparation.catalogue_digest.is_some() {
        let mut metadata = json!({"command_id": command_id});
        if let Some(startup) = &preparation.startup {
            metadata["data"] = startup.clone();
        }
        if let Some(digest) = &preparation.catalogue_digest {
            metadata["catalogue_digest"] = json!(digest);
        }
        object.insert("native_launch_metadata".to_owned(), metadata);
    }
    let encoded = encode_json(&snapshot)?;
    let mut start = core::AgentStartParams::new(&agent.id, 1, command_id);
    start.profile = Some(snapshot);
    start.workspace = agent.workspace.clone();
    // Runtime environment/readback are supplied and checked by Host at send.
    check_rpc_frame("agent.start", &start)?;
    Ok(encoded)
}

pub(super) fn gate_workspace_start(
    connection: &Connection,
    agent: &Agent,
    command: &Command,
    target: i64,
) -> Result<()> {
    if let Some(path) = &agent.workspace {
        require_managed_path_ready(connection, path)?;
    }
    if let Some(workspace) = load_workspace(connection, parse_agent_id(&agent.id)?)?
        && (workspace.phase != WorkspacePhase::Ready
            || workspace.target_generation != target
            || workspace.start_command_id != command.id
            || workspace_cancel_requested(&workspace)
            || agent.workspace.as_deref() != Some(workspace.worktree_path.as_str()))
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "native start requires its exact ready workspace preparation",
        ));
    }
    Ok(())
}

pub(super) fn workspace_has_borrowers(
    connection: &Connection,
    owner: Option<&str>,
    path: &str,
) -> Result<bool> {
    workspace_has_writers(connection, owner, path, managed_path_contains)
}

pub(super) fn workspace_has_writers(
    connection: &Connection,
    owner: Option<&str>,
    path: &str,
    conflicts: fn(&str, &str) -> bool,
) -> Result<bool> {
    let mut statement = connection
        .prepare(
            "SELECT workspace FROM agents WHERE (?1 IS NULL OR id <> ?1) AND workspace IS NOT NULL
             AND state IN ('created','starting','idle','busy','waiting','unknown')",
        )
        .map_err(sql_error!())?;
    let borrowers = statement
        .query_map([owner.map(parse_agent_id).transpose()?], |row| {
            row.get::<_, String>(0)
        })
        .map_err(sql_error!())?;
    for borrower in borrowers {
        if conflicts(path, &borrower.map_err(sql_error!())?) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn require_no_unsettled_workspace_writer(connection: &Connection, owner: &Agent) -> Result<()> {
    // A terminal Agent row does not settle retained process or publisher
    // evidence. The existing Git observer drains separately before cleanup.
    if let Some(blocker) = super::agent_custody::custody_blocker_tx(
        connection,
        parse_agent_id(&owner.id)?,
        false,
        None,
    )? && !blocker.unknown_artifact
    {
        // The shared query puts process/source blockers ahead of artifacts.
        return Err(Error::new(ErrorCode::CustodyUnproven, blocker.detail));
    }
    Ok(())
}

pub(super) fn require_workspace_removable(
    connection: &Connection,
    agent: &Agent,
    workspace: &WorkspacePreparation,
    now: i64,
    fresh_refusal: bool,
) -> Result<()> {
    cleanup::require_cache_workspace_unreserved(connection, &workspace.worktree_path)?;
    // A worktree bound to a current project assignment is never removed,
    // borrowed or not: release the assignment first.
    if assignment_overlaps_workspace(connection, &workspace.worktree_path)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "worktree is bound to a current project assignment",
        ));
    }
    if !agent.is_terminal()
        || agent.active_turn.is_some()
        || !matches!(
            workspace.phase,
            WorkspacePhase::Ready | WorkspacePhase::Failed
        )
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "worktree removal requires a terminal owner and a settled preparation",
        ));
    }
    let start = load_command_record(connection, &workspace.start_command_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "workspace start command is missing",
        )
    })?;
    if matches!(start.state, CommandState::Accepted | CommandState::Queued) {
        return Err(Error::new(
            ErrorCode::Busy,
            "cancel the pending start before removing its workspace",
        ));
    }
    require_no_unsettled_workspace_writer(connection, agent)?;
    super::work_truth::require_workspace_agents_idle(
        connection,
        &workspace.worktree_path,
        Some(parse_agent_id(&agent.id)?),
    )?;
    if !fresh_refusal && workspace_quiet_until(connection, agent, workspace)? > now {
        return Err(Error::new(
            ErrorCode::Busy,
            "worktree has not been quiet for the required removal period",
        ));
    }
    let mut sources = connection
        .prepare("SELECT agent,repo_path FROM workspaces WHERE agent <> ?1 AND phase <> 'removed' ORDER BY agent")
        .map_err(sql_error!())?;
    let sources = sources
        .query_map([parse_agent_id(&agent.id)?], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?;
    for source in sources {
        let (dependent, source) = source.map_err(sql_error!())?;
        if managed_path_contains(&workspace.worktree_path, &source) {
            return Err(Error::new(
                ErrorCode::Busy,
                format!(
                    "another retained worktree depends on this source repository; preserve its work and run swarm worktree remove a{dependent} first"
                ),
            ));
        }
    }
    let mut inputs = connection
        .prepare(
            "SELECT w.frozen_setup, w.setup_index FROM workspaces w
         JOIN commands c ON c.id = w.start_command_id
         WHERE w.phase <> 'removed' AND w.setup_index < json_array_length(w.frozen_setup)
           AND c.state IN ('accepted','queued','dispatched','unknown')",
        )
        .map_err(sql_error!())?;
    let inputs = inputs
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })
        .map_err(sql_error!())?;
    for input in inputs {
        let (setup, index) = input.map_err(sql_error!())?;
        let setup: Vec<core::WorkspaceSetup> = serde_json::from_str(&setup).map_err(|error| {
            Error::new(
                ErrorCode::Internal,
                format!("invalid retained setup input: {error}"),
            )
        })?;
        let index = usize::try_from(index)
            .map_err(|_| Error::new(ErrorCode::Internal, "invalid retained setup index"))?;
        if index > setup.len() {
            return Err(Error::new(
                ErrorCode::Internal,
                "retained setup index exceeds input length",
            ));
        }
        for entry in setup.iter().skip(index) {
            let referenced =
                managed_path_contains(&workspace.worktree_path, &entry.program.canonical_path)
                    || entry.args.iter().any(|arg| match arg {
                        WorkspaceSetupArg::File(file) => {
                            managed_path_contains(&workspace.worktree_path, &file.canonical_path)
                        }
                        WorkspaceSetupArg::Literal(_) => false,
                    });
            if referenced {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "pending setup retains a declared input inside this worktree",
                ));
            }
        }
    }
    Ok(())
}

pub(super) const WORKSPACE_REMOVAL_QUIET_MS: i64 = 60_000;

pub(super) fn assignment_overlaps_workspace(connection: &Connection, path: &str) -> Result<bool> {
    let mut statement = connection
        .prepare("SELECT workspace_path FROM project_assignments WHERE workspace_path IS NOT NULL")
        .map_err(sql_error!())?;
    let paths = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    for assignment_path in paths {
        let assignment_path = assignment_path.map_err(sql_error!())?;
        if managed_path_contains(path, &assignment_path)
            || managed_path_contains(&assignment_path, path)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn workspace_quiet_until(
    connection: &Connection,
    owner: &Agent,
    workspace: &WorkspacePreparation,
) -> Result<i64> {
    let mut latest = terminal_agent_ended_at(
        connection,
        parse_agent_id(&owner.id)?,
        owner.generation,
        owner.updated_at,
    )?;
    let mut statement = connection
        .prepare("SELECT id, workspace, state, generation, updated_at FROM agents WHERE id <> ?1 AND workspace IS NOT NULL")
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([parse_agent_id(&owner.id)?], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, path, state, generation, updated_at) = row.map_err(sql_error!())?;
        if managed_path_contains(&workspace.worktree_path, &path)
            || managed_path_contains(&path, &workspace.worktree_path)
        {
            if !matches!(state.as_str(), "stopped" | "failed" | "lost") {
                return Err(Error::new(
                    ErrorCode::Busy,
                    "a borrower has no terminal quiet period",
                ));
            }
            latest = latest.max(terminal_agent_ended_at(
                connection, agent, generation, updated_at,
            )?);
        }
    }
    latest
        .checked_add(WORKSPACE_REMOVAL_QUIET_MS)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "worktree quiet-period timestamp overflowed",
            )
        })
}

fn terminal_agent_ended_at(
    connection: &Connection,
    agent: i64,
    generation: i64,
    updated_at: i64,
) -> Result<i64> {
    // The terminal projection is conservative when retention pruned the end
    // event or the vendor timestamp predates the Store's committed end.
    connection
        .query_row(
            "SELECT MAX(?3, COALESCE(MAX(ts), ?3)) FROM events WHERE agent=?1 AND generation=?2
             AND kind IN ('session.ended','agent.stopped','agent.failed','agent.lost')",
            params![agent, generation, updated_at],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

pub(super) fn require_workspace_sources_ready(
    connection: &Connection,
    repo_path: &str,
    setup: &[core::WorkspaceSetup],
    index: usize,
) -> Result<()> {
    require_workspace_sources_ready_for(
        connection,
        repo_path,
        &setup[index.min(setup.len())..],
        None,
    )
}

fn require_workspace_sources_ready_for(
    connection: &Connection,
    repo_path: &str,
    setup: &[core::WorkspaceSetup],
    setup_owner: Option<i64>,
) -> Result<()> {
    require_managed_path_ready_for(connection, repo_path, setup_owner)?;
    for entry in setup {
        require_managed_path_ready_for(connection, &entry.program.canonical_path, setup_owner)?;
        for arg in &entry.args {
            if let WorkspaceSetupArg::File(file) = arg {
                require_managed_path_ready_for(connection, &file.canonical_path, setup_owner)?;
            }
        }
    }
    Ok(())
}

pub(super) fn persist_workspace(
    tx: &Transaction<'_>,
    old: &WorkspacePreparation,
    next: &WorkspacePreparation,
) -> Result<()> {
    if encode_json(next)?.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "workspace row exceeds readback bound",
        ));
    }
    let changed = tx.execute(
        "UPDATE workspaces SET target_generation = ?1, start_command_id = ?2, phase = ?3, setup_index = ?4, outcome = ?5, updated_at = ?6
         WHERE agent = ?7 AND start_command_id = ?8 AND target_generation = ?9 AND phase = ?10 AND setup_index = ?11 AND outcome IS ?12",
        params![next.target_generation, next.start_command_id, workspace_phase_name(next.phase), next.setup_index as i64,
            next.outcome.as_ref().map(encode_json).transpose()?, next.updated_at, parse_agent_id(&old.agent)?,
            old.start_command_id, old.target_generation, workspace_phase_name(old.phase), old.setup_index as i64,
            old.outcome.as_ref().map(encode_json).transpose()?],
    ).map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "workspace preparation marker changed",
        ));
    }
    Ok(())
}

pub(super) fn workspace_event(
    tx: &Transaction<'_>,
    workspace: &WorkspacePreparation,
    now: i64,
) -> Result<Event> {
    let mut outcome = workspace.outcome.clone();
    if let Some(outcome) = outcome.as_mut().and_then(Value::as_object_mut) {
        outcome.remove("removal_write_guard");
    }
    insert_daemon_event(
        tx,
        now,
        &format!("workspace.{}", workspace_phase_name(workspace.phase)),
        "workspace",
        Some(parse_agent_id(&workspace.agent)?),
        Some(workspace.target_generation),
        json!({"start_command_id": workspace.start_command_id, "phase": workspace.phase,
            "setup_index": workspace.setup_index, "target_generation": workspace.target_generation, "outcome": outcome}),
    )
}

fn last_available_git_observation(
    tx: &Transaction<'_>,
    agent: i64,
    workspace: &WorkspacePreparation,
) -> Result<Value> {
    let observation: Option<(i64, String)> = tx
        .query_row(
            "SELECT ts, data FROM events
             WHERE agent = ?1 AND generation = ?2 AND source = 'git' AND kind = 'git.changed'
               AND json_extract(data, '$.workspace') = ?3
               AND json_extract(data, '$.complete') = 1
             ORDER BY seq DESC LIMIT 1",
            params![agent, workspace.target_generation, workspace.worktree_path],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((observed_at, data)) = observation else {
        return Ok(Value::Null);
    };
    let data: Value = decode_json(&data)?;
    let dirty_path_count = data["dirty"].as_array().map_or(0, Vec::len);
    Ok(json!({
        "observed_at": observed_at,
        "dirty": dirty_path_count > 0,
        "dirty_path_count": dirty_path_count,
        "dirty_digest": data["dirty_digest"],
        "head": data["head"],
    }))
}

pub(super) fn preserve_native_git_write_marker(previous: Option<&Value>, outcome: &mut Value) {
    if let Some(marker) = previous.and_then(|value| value.get("native_git_write_dispatched")) {
        outcome["native_git_write_dispatched"] = marker.clone();
    }
}

fn set_workspace_git_effect_marker(
    workspace: &mut WorkspacePreparation,
    removal_tip: Option<&str>,
    now: i64,
) -> Result<()> {
    let marker = workspace
        .outcome
        .as_mut()
        .and_then(Value::as_object_mut)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "workspace outcome is not an object",
            )
        })?;
    marker.insert("native_git_write_dispatched".to_owned(), Value::Bool(true));
    if let Some(tip) = removal_tip {
        marker.insert("branch_tip_before_remove".to_owned(), json!(tip));
    }
    workspace.updated_at = now;
    Ok(())
}

pub(super) fn preserve_worktree_creation_identity(previous: Option<&Value>, outcome: &mut Value) {
    let prior = previous
        .and_then(|value| value.get("worktree_identity"))
        .and_then(Value::as_str)
        .or_else(|| {
            previous
                .and_then(|value| value.get("result"))
                .and_then(|result| result.get("worktree_identity"))
                .and_then(Value::as_str)
        });
    let current = outcome
        .get("result")
        .and_then(|result| result.get("worktree_identity"))
        .and_then(Value::as_str);
    if let Some(identity) = prior.or(current) {
        outcome["worktree_identity"] = Value::String(identity.to_owned());
    }
}

fn preserve_verified_creation(previous: Option<&Value>, outcome: &mut Value) {
    // Setup receipts replace result; retain the creation readback for later
    // branch-scoped reads and resume verification.
    let current = (outcome["stage"] == "creation")
        .then(|| outcome.get("result"))
        .flatten()
        .filter(|result| {
            matches!(
                result["state"].as_str(),
                Some("verified" | "verified_detached")
            )
        });
    let prior = previous.and_then(|value| {
        (value["stage"] == "creation")
            .then(|| value.get("result"))
            .flatten()
            .filter(|result| {
                matches!(
                    result["state"].as_str(),
                    Some("verified" | "verified_detached")
                )
            })
            .or_else(|| value.get("verified_creation"))
    });
    if let Some(verified) = current.or(prior) {
        outcome["verified_creation"] = verified.clone();
    }
}

pub(super) fn preserve_workspace_stop_id(previous: Option<&Value>, outcome: &mut Value) {
    if let Some(id) = previous.and_then(|value| value["stop_command_id"].as_str()) {
        outcome["stop_command_id"] = json!(id);
    }
}

fn removal_marker(
    tx: &Transaction<'_>,
    agent: i64,
    workspace: &WorkspacePreparation,
    command_id: &str,
    outcome: &WorkspaceRemovalOutcome,
) -> Result<Value> {
    let previous = workspace.outcome.as_ref();
    let mut marker = json!({
        "stage": "removal", "command_id": command_id, "result": outcome,
        "previous_phase": previous.and_then(|value| value.get("previous_phase"))
    });
    if matches!(outcome, WorkspaceRemovalOutcome::Unknown { code, .. }
        if code == "workspace_git_drain_unknown")
    {
        marker["result"]["where"] = json!("workspace.remove.git_drain");
        marker["result"]["origin"] = json!(core::FailureOrigin::Swarm);
    }
    if let Some(tip) = previous.and_then(|value| value.get("branch_tip_before_remove")) {
        marker["branch_tip_before_remove"] = tip.clone();
    }
    if matches!(
        outcome,
        WorkspaceRemovalOutcome::Removed {
            directory_absent_before_remove: true,
            ..
        }
    ) {
        marker["last_available_git_observation"] =
            last_available_git_observation(tx, agent, workspace)?;
    }
    preserve_native_git_write_marker(previous, &mut marker);
    preserve_worktree_creation_identity(previous, &mut marker);
    preserve_workspace_stop_id(previous, &mut marker);
    Ok(marker)
}

fn apply_removed_workspace(
    tx: &Transaction<'_>,
    workspace: &mut WorkspacePreparation,
    outcome: &WorkspaceRemovalOutcome,
) -> Result<()> {
    let WorkspaceRemovalOutcome::Removed {
        repo_common_dir,
        worktree_path,
        branch,
        branch_retained,
        directory_absent_before_remove,
        branch_absent_before_remove,
    } = outcome
    else {
        return Err(Error::new(
            ErrorCode::BadState,
            "workspace removal has no definite readback",
        ));
    };
    let absent_before_remove = !branch_retained
        && *directory_absent_before_remove
        && *branch_absent_before_remove
        && workspace
            .outcome
            .as_ref()
            .is_some_and(|marker| marker["native_git_write_dispatched"].as_bool() == Some(false));
    if repo_common_dir != &workspace.repo_common_dir
        || worktree_path != &workspace.worktree_path
        || branch != &workspace.requested_branch
        || !(*branch_retained && !branch_absent_before_remove || absent_before_remove)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "removal readback must prove exact absence and either retain the branch or prove its prior absence without a Git write",
        ));
    }
    workspace.phase = WorkspacePhase::Removed;
    db!(agent_edits::delete_workspace_edits_tx(
        tx,
        &workspace.worktree_path
    ));
    Ok(())
}

impl Store {
    pub fn is_legacy_missing_branch_removal(outcome: &Value, command_id: &str) -> bool {
        outcome["stage"] == "removal"
            && outcome["command_id"].as_str() == Some(command_id)
            && outcome["native_git_write_dispatched"].as_bool() == Some(false)
            && outcome.get("removal_write_guard").is_none()
            && outcome["result"]["state"] == "unknown"
            && outcome["result"]["code"] == "source_integrity"
            && outcome["result"]["message"] == "removed workspace branch was not retained"
    }
}

pub(super) fn resolve_legacy_removal_tx(
    tx: &Transaction<'_>,
    command: &CommandRecord,
    proof: &WorkspacePreparation,
    outcome: &WorkspaceRemovalOutcome,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Value> {
    let agent_num = parse_agent_id(&proof.agent)?;
    let id = &command.command.id;
    let eligible = |marker: &Value| Store::is_legacy_missing_branch_removal(marker, id);
    if command.target != Some(agent_num)
        || command.command.generation != Some(proof.target_generation)
        || proof.phase != WorkspacePhase::Unknown
        || !command.command.outcome.as_ref().is_some_and(eligible)
        || !proof.outcome.as_ref().is_some_and(eligible)
        || !matches!(
            outcome,
            WorkspaceRemovalOutcome::Removed {
                branch_retained: false,
                directory_absent_before_remove: true,
                branch_absent_before_remove: true,
                ..
            }
        )
        || load_workspace(tx, agent_num)?.as_ref() != Some(proof)
        || !load_agent_by_num(tx, agent_num)?.is_some_and(|agent| {
            agent.generation == proof.target_generation
                && agent.is_terminal()
                && agent.active_turn.is_none()
        })
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "legacy removal no longer matches its exact no-write absence readback",
        ));
    }
    let marker = removal_marker(tx, agent_num, proof, id, outcome)?;
    let mut workspace = proof.clone();
    apply_removed_workspace(tx, &mut workspace, outcome)?;
    workspace.outcome = Some(marker.clone());
    workspace.updated_at = now;
    persist_workspace(tx, proof, &workspace)?;
    events.push(workspace_event(tx, &workspace, now)?);
    close_finished_workspace_process_source(tx, agent_num, proof.target_generation, now, events)?;
    Ok(marker)
}

/// Record an owner-verified work commit proof on the Agent workspace
/// outcome. The caller owns the decision receipt and staleness checks.
pub(crate) fn record_work_commit_outcome_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    proof_json: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE workspaces SET outcome = json_set(outcome, '$.work_in_git', json(?3))
         WHERE agent = ?1 AND target_generation = ?2",
        params![agent, generation, proof_json],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(crate) fn reconcile_no_write_removal_tx(
    tx: &Transaction<'_>,
    proof: &WorkspacePreparation,
    id: &str,
    readback: crate::RemovalEvidence,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<(CommandRecord, CommandState, Value)>> {
    let agent_num = parse_agent_id(&proof.agent)?;
    let Some(record) = load_command_record(tx, id)? else {
        return Ok(None);
    };
    let eligible = |marker: &Value| Store::is_no_write_unknown_removal(marker, id);
    if record.state != CommandState::Unknown
        || record.command.verb != "worktree.remove"
        || record.command.method != "command.submit"
        || record.target != Some(agent_num)
        || record.command.generation != Some(proof.target_generation)
        || proof.phase != WorkspacePhase::Unknown
        || !proof.outcome.as_ref().is_some_and(eligible)
        || !record.command.outcome.as_ref().is_some_and(eligible)
        || load_workspace(tx, agent_num)?.as_ref() != Some(proof)
        || !load_agent_by_num(tx, agent_num)?.is_some_and(|agent| {
            agent.generation == proof.target_generation
                && agent.is_terminal()
                && !agent.observe_only
                && agent.active_turn.is_none()
        })
        || workspace_has_borrowers(tx, Some(&proof.agent), &proof.worktree_path)?
        || repo_git_write_conflicts_tx(tx, id, &proof.repo_common_dir)?
    {
        return Ok(None);
    }
    let mut workspace = proof.clone();
    let (state, outcome) = match readback {
        crate::RemovalEvidence::Present => {
            let previous = proof
                .outcome
                .as_ref()
                .and_then(|marker| marker["previous_phase"].as_str());
            workspace.phase = match previous {
                Some("ready") => WorkspacePhase::Ready,
                Some("failed") => WorkspacePhase::Failed,
                _ => return Ok(None),
            };
            (
                CommandState::Failed,
                WorkspaceRemovalOutcome::Failed {
                    code: "workspace_git_not_dispatched".to_owned(),
                    message: "The checkout is present and no removal write was dispatched."
                        .to_owned(),
                    failure_where: Some("workspace.remove.readback".to_owned()),
                },
            )
        }
        crate::RemovalEvidence::Absent(
            outcome @ WorkspaceRemovalOutcome::Removed {
                directory_absent_before_remove: true,
                ..
            },
        ) => {
            apply_removed_workspace(tx, &mut workspace, &outcome)?;
            (CommandState::Applied, outcome)
        }
        crate::RemovalEvidence::Absent(_) => return Ok(None),
    };
    let marker = removal_marker(tx, agent_num, proof, id, &outcome)?;
    workspace.outcome = Some(marker.clone());
    workspace.updated_at = now;
    persist_workspace(tx, proof, &workspace)?;
    events.push(workspace_event(tx, &workspace, now)?);
    close_finished_workspace_process_source(tx, agent_num, proof.target_generation, now, events)?;
    Ok(Some((record, state, marker)))
}

pub(super) fn admit_workspace_preparation(
    tx: &Transaction<'_>,
    request: &SubmitCommand,
    input: Option<&WorkspacePreparationInput>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let command = load_command_record(tx, &request.id)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "start command disappeared"))?;
    let agent_num = command
        .target
        .ok_or_else(|| Error::new(ErrorCode::Internal, "start has no Agent"))?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "start Agent disappeared"))?;
    let target = agent
        .generation
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorCode::BadState, "generation overflow"))?;
    if request.verb == "launch" {
        let Some(input) = input else {
            return Ok(());
        };
        require_workspace_sources_ready(tx, &input.repo_path, &input.frozen_setup, 0)?;
        // A generated standard is finalized here, where the admitted Agent
        // ID is known. Uniqueness comes from that ID, never from caller
        // command-id syntax; an explicitly requested branch always wins.
        let (requested_branch, worktree_path) = match input.generated.as_ref() {
            Some(naming) => finalize_generated_naming(tx, input, &agent.id, naming)?,
            None => (input.requested_branch.clone(), input.worktree_path.clone()),
        };
        let branch_reserved = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM workspaces
             WHERE repo_common_dir = ?1 AND requested_branch = ?2 AND phase <> 'removed')",
                params![input.repo_common_dir, requested_branch],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?;
        if branch_reserved {
            return Err(Error::new(
                ErrorCode::AlreadyExists,
                "workspace branch is already reserved by a managed worktree in this repository",
            ));
        }
        let workspace = WorkspacePreparation {
            agent: agent.id,
            target_generation: target,
            start_command_id: request.id.clone(),
            project: input.project.clone(),
            repo_path: input.repo_path.clone(),
            repo_common_dir: input.repo_common_dir.clone(),
            requested_branch,
            base_ref: input.base_ref.clone(),
            base_oid: input.base_oid.clone(),
            worktree_path,
            frozen_setup: input.frozen_setup.clone(),
            phase: WorkspacePhase::Creating,
            setup_index: 0,
            outcome: Some(json!({
                "stage": "creation",
                "reuse": false,
                "native_git_write_dispatched": false,
            })),
            updated_at: now,
        };
        if encode_json(&workspace)?.len() > MAX_PAGE_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "workspace row exceeds readback bound",
            ));
        }
        db!(tx.execute(
            "INSERT INTO workspaces(agent,target_generation,start_command_id,project,repo_path,repo_common_dir,requested_branch,base_ref,base_oid,
             worktree_path,frozen_setup,phase,setup_index,outcome,updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'creating',0,?12,?13)",
            params![agent_num, target, workspace.start_command_id, workspace.project, workspace.repo_path, workspace.repo_common_dir,
                workspace.requested_branch, workspace.base_ref, workspace.base_oid, workspace.worktree_path, encode_json(&workspace.frozen_setup)?,
                workspace.outcome.as_ref().map(encode_json).transpose()?, now],
        ));
        if input.generated.is_some() {
            // The admitted Agent row still carries the frozen placeholder;
            // rebind it to the finalized standard worktree so the dispatch
            // gate and `swarm show` readback agree with the workspace row.
            db!(assign_worktree_path(
                tx,
                &workspace.worktree_path,
                agent_num
            ));
        }
        events.push(workspace_event(tx, &workspace, now)?);
    } else if let Some(mut workspace) = load_workspace(tx, agent_num)? {
        if workspace.phase != WorkspacePhase::Ready
            || workspace_cancel_requested(&workspace)
            || workspace.target_generation != agent.generation
            || workspace.setup_index != workspace.frozen_setup.len()
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "resume requires a previously ready retained worktree",
            ));
        }
        if let Some(input) = input {
            let retained: WorkspacePreparationInput = serde_json::from_value(json!(&workspace))
                .map_err(|_| Error::new(ErrorCode::Internal, "invalid retained workspace"))?;
            if *input != retained {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "resume cannot replace frozen workspace inputs",
                ));
            }
        }
        require_workspace_sources_ready(
            tx,
            &workspace.repo_path,
            &workspace.frozen_setup,
            workspace.setup_index,
        )?;
        let old = workspace.clone();
        super::coordination::sync_owner_wait_tx(
            tx,
            &format!("workspace-resume:{}", agent.id),
            None,
            now,
        )?;
        let mut previous_outcome = old.outcome.clone().unwrap_or(Value::Null);
        if let Some(outcome) = previous_outcome.as_object_mut() {
            outcome.remove("resume_previous");
        }
        let resume_previous = json!({
            "start_command_id": old.start_command_id.as_str(),
            "target_generation": old.target_generation,
            "outcome": previous_outcome,
        });
        workspace.start_command_id = request.id.clone();
        workspace.target_generation = target;
        workspace.phase = WorkspacePhase::Creating;
        let mut outcome = json!({
            "stage": "creation",
            "reuse": true,
            "native_git_write_dispatched": false,
            "resume_previous": resume_previous,
        });
        preserve_worktree_creation_identity(old.outcome.as_ref(), &mut outcome);
        workspace.outcome = Some(outcome);
        workspace.updated_at = now;
        persist_workspace(tx, &old, &workspace)?;
        events.push(workspace_event(tx, &workspace, now)?);
        close_finished_workspace_process_source(tx, agent_num, old.target_generation, now, events)?;
    } else if input.is_some() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "resume does not create a replacement for an unmanaged workspace",
        ));
    }
    Ok(())
}

pub(super) fn preparation_command(
    connection: &Connection,
    workspace: &WorkspacePreparation,
) -> Result<(CommandRecord, Agent)> {
    let command = load_command_record(connection, &workspace.start_command_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace start command was not found"))?;
    let agent = load_agent_by_num(connection, parse_agent_id(&workspace.agent)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace Agent was not found"))?;
    if command.target != Some(parse_agent_id(&workspace.agent)?)
        || !is_start_verb(command.command.verb.as_str())
        || agent.generation.checked_add(1) != Some(workspace.target_generation)
        || command.command.generation != Some(agent.generation)
        || agent.active_turn.is_some()
        || command
            .command
            .expected_generation
            .is_some_and(|expected| expected != agent.generation)
        || (command.command.verb == "launch"
            && (agent.generation != 0 || agent.state != AgentState::Created))
        || (command.command.verb == "resume" && !agent.is_terminal())
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "preparation no longer precedes its exact native dispatch",
        ));
    }
    Ok((command, agent))
}

pub(super) fn cancel_workspace_input(
    tx: &Transaction<'_>,
    command: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if let Some(linked) = load_linked_command(tx, command)?
        && matches!(linked.state, CommandState::Accepted | CommandState::Queued)
    {
        let outcome = json!({"stage": "workspace", "reason": "start_not_dispatched"});
        update_command_state(
            tx,
            &linked.id,
            CommandState::Cancelled,
            Some(&outcome),
            None,
            now,
        )?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            "command.cancelled",
            linked.target.as_deref().map(parse_agent_id).transpose()?,
            linked.generation,
            &linked.id,
            json!({"command_id": linked.id, "reason": "workspace_preparation"}),
        )?);
    }
    Ok(())
}

pub(super) fn settle_preparation_command(
    tx: &Transaction<'_>,
    workspace: &WorkspacePreparation,
    state: CommandState,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<WorkspacePreparation>> {
    let (command, agent) = preparation_command(tx, workspace)?;
    if !matches!(
        command.state,
        CommandState::Accepted | CommandState::Queued | CommandState::Unknown
    ) || !core::workspace_preparation_transition_allowed(command.state, state)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "workspace start is already settled or dispatched",
        ));
    }
    let native_dispatched = workspace
        .outcome
        .as_ref()
        .and_then(|value| value.get("native_git_write_dispatched"))
        .and_then(Value::as_bool);
    let mut outcome = json!({"stage": "workspace", "native_dispatched": native_dispatched, "target_generation": workspace.target_generation, "detail": workspace.outcome});
    preserve_worktree_creation_identity(workspace.outcome.as_ref(), &mut outcome);
    if matches!(state, CommandState::Failed | CommandState::Unknown)
        && let Some(result) = workspace
            .outcome
            .as_ref()
            .and_then(|value| value.get("result"))
    {
        for key in [
            "code",
            "message",
            "where",
            "origin",
            "origin_evidence",
            "exit_code",
        ] {
            if let Some(value) = result.get(key).filter(|value| !value.is_null()) {
                outcome[key] = value.clone();
            }
        }
    }
    // preparation_command plus the typed workspace caller prove the pre-native
    // marker/verb/generation exception; ordinary settlement cannot use it.
    write_command_state(tx, &command.command.id, state, Some(&outcome), None, now)?;
    let restored_workspace = if command.command.verb == "resume" && state == CommandState::Cancelled
    {
        // WorkspaceAction::Cancel reaches this branch only after validating the
        // exact dispatched Stop and its confirmed Stopped result.
        Some(
            cancel_unstarted_resume_input_tx(
                tx,
                parse_agent_id(&agent.id)?,
                &command.command.id,
                "workspace_stop_confirmed",
                now,
                events,
                true,
            )?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "confirmed resume cancellation lost its retained workspace",
                )
            })?,
        )
    } else {
        if matches!(state, CommandState::Failed | CommandState::Cancelled) {
            capacity::release_unstarted_tx(
                tx,
                parse_agent_id(&agent.id)?,
                workspace.target_generation,
                &command.command.id,
            )?;
        }
        if command.command.verb == "launch" {
            let next = match state {
                CommandState::Failed => AgentState::Failed,
                CommandState::Cancelled => AgentState::Stopped,
                _ => AgentState::Created,
            };
            db!(set_initial_workspace_state(
                tx,
                agent_state_name(next),
                now,
                parse_agent_id(&agent.id)?
            ));
            if matches!(state, CommandState::Failed | CommandState::Cancelled) {
                project_assignment::clear_failed_preparation(tx, &agent, &command.command.id)?;
            }
        }
        if matches!(state, CommandState::Failed | CommandState::Cancelled) {
            cancel_workspace_input(tx, &command.command.id, now, events)?;
        }
        None
    };
    events.push(insert_daemon_command_event(
        tx,
        now,
        &format!("command.{}", state.as_str()),
        Some(parse_agent_id(&agent.id)?),
        Some(agent.generation),
        &command.command.id,
        json!({"command_id": command.command.id, "outcome": outcome}),
    )?);
    Ok(restored_workspace)
}

enum WorkspaceAction {
    Creation(WorkspaceCreationOutcome),
    Begin(usize),
    Setup(usize, WorkspaceSetupOutcome),
    CancelRequest(String),
    Cancel(String, WorkspaceCancelOutcome),
    Removal(WorkspaceRemovalOutcome),
}

fn workspace_cancel_marker(
    workspace: &WorkspacePreparation,
    stop_id: &str,
    outcome: &WorkspaceCancelOutcome,
) -> Result<Value> {
    let reuse = workspace
        .outcome
        .as_ref()
        .and_then(|value| value.get("reuse"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // Keep creation's repository write fence while its effects are uncertain.
    let stage = if matches!(outcome, WorkspaceCancelOutcome::Unknown { .. })
        && workspace
            .outcome
            .as_ref()
            .is_some_and(|previous| previous["stage"] == "creation")
    {
        "creation"
    } else {
        "cancel"
    };
    let mut marker = json!({"stage": stage, "reuse": reuse, "stop_command_id": stop_id, "cancel_requested": true, "result": outcome});
    preserve_native_git_write_marker(workspace.outcome.as_ref(), &mut marker);
    if reuse
        && let Some(previous) = workspace
            .outcome
            .as_ref()
            .and_then(|value| value.get("resume_previous"))
    {
        marker["resume_previous"] = previous.clone();
    }
    if encode_json(&marker)?.len() > MAX_EVENT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "workspace outcome exceeds its bound",
        ));
    }
    Ok(marker)
}

fn owner_resolved_failure(command: &CommandRecord) -> bool {
    command.state == CommandState::Failed
        && command
            .command
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.get("resolution_source"))
            .and_then(Value::as_str)
            == Some("owner")
}

fn no_git_write_creation(workspace: &WorkspacePreparation) -> bool {
    workspace.outcome.as_ref().is_some_and(|outcome| {
        outcome.get("stage").and_then(Value::as_str) == Some("creation")
            && outcome
                .get("native_git_write_dispatched")
                .and_then(Value::as_bool)
                == Some(false)
    })
}

fn no_git_write_creation_cancel(workspace: &WorkspacePreparation) -> bool {
    no_git_write_creation(workspace) && workspace_cancel_requested(workspace)
}

fn can_settle_workspace_stop(
    workspace: &WorkspacePreparation,
    stop: &CommandRecord,
    stopped: bool,
) -> bool {
    matches!(stop.state, CommandState::Dispatched | CommandState::Unknown)
        || (stop.state == CommandState::Applied
            && stopped
            && workspace.phase == WorkspacePhase::Unknown
            && no_git_write_creation_cancel(workspace))
}

fn settle_workspace_cancel_tx(
    tx: &Transaction<'_>,
    old: &WorkspacePreparation,
    stop_id: &str,
    outcome: &WorkspaceCancelOutcome,
    marker: Value,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<WorkspacePreparation> {
    let (start, agent) = preparation_command(tx, old)?;
    let agent_num = parse_agent_id(&agent.id)?;
    let stop = load_command_record(tx, stop_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "stop command was not found"))?;
    let stopped = matches!(outcome, WorkspaceCancelOutcome::Stopped);
    if !workspace_cancel_requested(old)
        || old
            .outcome
            .as_ref()
            .and_then(|value| value.get("stop_command_id"))
            .and_then(Value::as_str)
            != Some(stop_id)
        || stop.command.verb != "stop"
        || stop.target != Some(agent_num)
        || stop.command.generation != Some(agent.generation)
        || stop.expected_turn_id.is_some()
        || !can_settle_workspace_stop(old, &stop, stopped)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "cancellation is not bound to its dispatched stop command",
        ));
    }

    let pending_start = matches!(
        start.state,
        CommandState::Accepted | CommandState::Queued | CommandState::Unknown
    );
    let owner_resolved_resume = stopped
        && old.phase == WorkspacePhase::Unknown
        && no_git_write_creation_cancel(old)
        && start.command.verb == "resume"
        && owner_resolved_failure(&start);
    if !pending_start && !owner_resolved_resume {
        return Err(Error::new(
            ErrorCode::BadState,
            "workspace cancellation start is already settled",
        ));
    }

    let mut workspace = old.clone();
    workspace.phase = if stopped {
        WorkspacePhase::Failed
    } else {
        WorkspacePhase::Unknown
    };
    workspace.outcome = Some(marker);
    workspace.updated_at = now;
    let result_state = if stopped {
        CommandState::Cancelled
    } else {
        CommandState::Unknown
    };
    let restored_workspace = if pending_start {
        settle_preparation_command(tx, &workspace, result_state, now, events)?
    } else {
        Some(
            cancel_unstarted_resume_input_tx(
                tx,
                agent_num,
                &start.command.id,
                "workspace_stop_confirmed",
                now,
                events,
                true,
            )?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "owner-resolved resume cancellation lost its retained workspace",
                )
            })?,
        )
    };

    // Startup can independently settle the old Agent's Stop from its process
    // exit proof. Finish the workspace cancellation without a second receipt.
    if stop.state != CommandState::Applied {
        let stop_state = if stopped {
            CommandState::Applied
        } else {
            CommandState::Unknown
        };
        let stop_outcome = json!({"stage": "workspace_cancel", "start_command_id": old.start_command_id,
            "target_generation": old.target_generation, "detail": workspace.outcome});
        update_command_state(tx, stop_id, stop_state, Some(&stop_outcome), None, now)?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            &format!("command.{}", stop_state.as_str()),
            Some(agent_num),
            start.command.generation,
            stop_id,
            json!({"command_id": stop_id, "outcome": stop_outcome}),
        )?);
    }

    if let Some(restored) = restored_workspace {
        return Ok(restored);
    }
    persist_workspace(tx, old, &workspace)?;
    events.push(workspace_event(tx, &workspace, now)?);
    Ok(workspace)
}

impl Store {
    /// This generation only reserved a read-only check of its retained checkout.
    pub fn resume_workspace_preflight_unperformed(workspace: &WorkspacePreparation) -> bool {
        matches!(
            workspace.phase,
            WorkspacePhase::Creating | WorkspacePhase::Unknown
        ) && no_git_write_creation(workspace)
            && !workspace_cancel_requested(workspace)
            && workspace.setup_index == workspace.frozen_setup.len()
            && workspace.outcome.as_ref().is_some_and(|outcome| {
                outcome["reuse"].as_bool() == Some(true) && outcome["resume_previous"].is_object()
            })
    }

    pub fn terminal_agent_end_time(&self, agent: &Agent) -> Result<i64> {
        self.ensure_committed_reads()?;
        terminal_agent_ended_at(
            &self.connection,
            parse_agent_id(&agent.id)?,
            agent.generation,
            agent.updated_at,
        )
    }

    /// Return the retained preparation only when its durable Agent facts pass
    /// the same removal eligibility gate used by `worktree.remove` admission.
    pub fn workspace_removal_eligibility(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<WorkspacePreparation> {
        self.ensure_committed_reads()?;
        let id = parse_agent_id(agent)?;
        let preparation = load_workspace(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "managed workspace was not found"))?;
        let owner = load_agent_by_num(&self.connection, id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner was not found"))?;
        if let Some(command_id) = workspace_removal_fence_tx(&self.connection, id, &preparation)? {
            return Err(Error::new(
                ErrorCode::PriorCleanupAttempt,
                format!("worktree removal {command_id} already owns this workspace scope"),
            ));
        }
        require_workspace_removable(&self.connection, &owner, &preparation, now, false)?;
        Ok(preparation)
    }

    pub fn get_workspace(&self, agent: &str) -> Result<Option<WorkspacePreparation>> {
        load_workspace(&self.connection, parse_agent_id(agent)?)
    }

    pub fn child_worktree_branch(&self, agent: &str, generation: i64) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT w.requested_branch FROM workspaces w JOIN agents a ON a.id = w.agent
                 WHERE w.agent = ?1 AND w.target_generation = ?2 AND a.parent IS NOT NULL
                   AND w.phase IN ('ready', 'removing', 'removed')",
                params![parse_agent_id(agent)?, generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn get_workspace_by_path(&self, path: &str) -> Result<Option<WorkspacePreparation>> {
        require_nonempty(path, "managed workspace path")?;
        load_workspace_by_path(&self.connection, path)
    }

    /// Physical cleanup must wait for every containing workspace's Git source to drain.
    pub fn has_open_git_sources_within(&self, worktree_path: &str) -> Result<bool> {
        Self::has_open_git_sources_within_on(&self.connection, worktree_path)
    }

    pub(crate) fn has_open_git_sources_within_on(
        conn: &Connection,
        worktree_path: &str,
    ) -> Result<bool> {
        require_absolute_workspace_path(worktree_path)?;
        let mut statement = conn
            .prepare(
                "SELECT COALESCE(
                 (SELECT json_extract(e.data, '$.workspace') FROM events e
                  WHERE e.agent = s.agent AND e.generation = s.generation
                    AND e.kind = 'source.opened' AND json_extract(e.data, '$.source') = 'git'
                  ORDER BY e.seq DESC LIMIT 1), a.workspace)
             FROM source_state s LEFT JOIN agents a ON a.id = s.agent
             WHERE s.source = 'git' AND s.state = 'open'",
            )
            .map_err(sql_error!())?;
        let paths = statement
            .query_map([], |row| row.get::<_, Option<String>>(0))
            .map_err(sql_error!())?;
        for path in paths {
            let path = path
                .map_err(sql_error!())?
                .filter(|path| !path.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "open Git source has no retained workspace identity",
                    )
                })?;
            if managed_path_contains(worktree_path, &path) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// One page of managed worktrees not yet removed, after the Agent cursor,
    /// with the matching total ignoring the cursor and whether more rows
    /// follow the page (`workspace.list`).
    pub fn list_managed_workspaces(
        &self,
        after_agent: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<WorkspacePreparation>, usize, bool)> {
        validate_limit(limit)?;
        let after = after_agent.map(parse_agent_id).transpose()?.unwrap_or(0);
        let total: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(*) FROM workspaces WHERE phase <> 'removed'",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let mut statement = self
            .connection
            .prepare(&format!(
                "SELECT {WORKSPACE_COLUMNS} FROM workspaces
                 WHERE agent > ?1 AND phase <> 'removed' ORDER BY agent LIMIT ?2"
            ))
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, limit as i64 + 1], workspace_from_row)
            .map_err(sql_error!())?;
        let mut workspaces = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let mut more = workspaces.len() > limit;
        workspaces.truncate(limit);
        let fetched = workspaces.len();
        enforce_page_bytes(&mut workspaces)?;
        more |= workspaces.len() < fetched;
        let total = usize::try_from(total)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "workspace count is invalid"))?;
        Ok((workspaces, total, more))
    }

    /// List stopped owners of retained managed worktrees for cleanup inventory.
    pub fn stopped_workspaces_page(
        &self,
        after: Option<&str>,
        project: Option<&str>,
        stopped_before: Option<i64>,
        limit: usize,
    ) -> Result<(Vec<WorkspacePreparation>, bool)> {
        self.ensure_committed_reads()?;
        validate_limit(limit)?;
        let after = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        let mut stmt = self
            .connection
            .prepare_cached(&format!(
                "SELECT {WORKSPACE_COLUMNS} FROM workspaces
             WHERE agent > ?1 AND phase <> 'removed' AND EXISTS (
                 SELECT 1 FROM agents a WHERE a.id = workspaces.agent AND a.state = 'stopped'
                   AND (?2 IS NULL OR a.project = ?2)
                   AND (?3 IS NULL OR (a.updated_at < ?3 AND NOT EXISTS (
                       SELECT 1 FROM events e WHERE e.agent=a.id AND e.generation=a.generation
                           AND e.kind IN ('session.ended','agent.stopped','agent.failed','agent.lost')
                           AND e.ts >= ?3
                   )))
             ) ORDER BY agent LIMIT ?4"
            ))
            .map_err(sql_error!())?;
        let mut rows = stmt
            .query_map(
                params![after, project, stopped_before, limit as i64 + 1],
                workspace_from_row,
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let mut more = rows.len() > limit;
        rows.truncate(limit);
        let fetched = rows.len();
        enforce_page_bytes(&mut rows)?;
        more |= rows.len() < fetched;
        Ok((rows, more))
    }

    /// Runtime recovery/cleanup candidates only; settled workspace history stays
    /// durable without allocating an operation slot in the daemon.
    pub fn list_pending_workspace_preparations(
        &self,
        after_agent: Option<&str>,
        limit: usize,
    ) -> Result<Vec<WorkspacePreparation>> {
        validate_limit(limit)?;
        let after = after_agent.map(parse_agent_id).transpose()?.unwrap_or(0);
        let mut statement = self
            .connection
            .prepare(&format!(
                "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE agent > ?1
             AND phase <> 'removed' AND (
                 phase IN ('unknown', 'removing') OR EXISTS (
                     SELECT 1 FROM commands c WHERE c.id = workspaces.start_command_id
                     AND c.state IN ('accepted', 'queued', 'unknown')
                 )
             ) ORDER BY agent LIMIT ?2"
            ))
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, limit as i64], workspace_from_row)
            .map_err(sql_error!())?;
        let mut workspaces = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        enforce_page_bytes(&mut workspaces)?;
        Ok(workspaces)
    }
}

/// Stand-owned managed workspace record read offline from a private stand's Store.
pub struct StandWorkspaceRecord {
    pub preparation: WorkspacePreparation,
    pub scratch: Vec<String>,
    /// Frozen Task Attempt custody when this worktree belongs to Task execution.
    /// Stand cleanup uses it to prove the Attempt is stopped and to admit only
    /// the exact generated `.swarm/task.md` file as managed scratch.
    pub task_custody: Option<TaskWorkspaceCustody>,
    pub task_attempt_status: Option<eliot_core::AttemptStatus>,
    pub task_cleanup_pending: bool,
    /// Recorded runtime process of the dispatching start intent, if any.
    /// Stand cleanup uses it to prove no live writer survives the dead daemon.
    pub task_process_identity: Option<core::ProcessIdentity>,
}

fn ensure_stand_workspace_capacity(current: usize) -> Result<()> {
    if current >= 256 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "stand workspace count exceeds cleanup bound",
        ));
    }
    Ok(())
}

impl Store {
    /// Read owned managed workspace records and count foreign rows without
    /// opening the Store writer. The caller supplies the stand's ownership check.
    pub fn list_stand_workspaces_readonly(
        db_path: &Path,
        mut owns_worktree: impl FnMut(&str) -> bool,
    ) -> Result<(Vec<StandWorkspaceRecord>, usize)> {
        if !db_path.exists() {
            return Ok((Vec::new(), 0));
        }
        let connection = Connection::open_with_flags(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(sql_error!())?;
        connection
            .busy_timeout(std::time::Duration::from_secs(5))
            .map_err(sql_error!())?;
        let table_exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='workspaces')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let mut records = Vec::new();
        let mut skipped = 0;
        if table_exists {
            let mut statement = connection
                .prepare(&format!(
                    "SELECT {WORKSPACE_COLUMNS},
                        (SELECT a.profile_snapshot FROM agents a WHERE a.id = workspaces.agent)
                 AS profile_snapshot FROM workspaces ORDER BY agent"
                ))
                .map_err(sql_error!())?;
            let mut rows = statement.query([]).map_err(sql_error!())?;
            while let Some(row) = rows.next().map_err(sql_error!())? {
                let worktree_path: String = row.get("worktree_path").map_err(sql_error!())?;
                if !owns_worktree(&worktree_path) {
                    skipped += 1;
                    continue;
                }
                ensure_stand_workspace_capacity(records.len())?;
                let preparation = workspace_from_row(row).map_err(sql_error!())?;
                let snapshot_text: Option<String> =
                    row.get("profile_snapshot").map_err(sql_error!())?;
                let scratch = snapshot_text
                    .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                    .and_then(|value| value.get("scratch").cloned())
                    .and_then(|value| serde_json::from_value::<Vec<String>>(value).ok())
                    .unwrap_or_default();
                records.push(StandWorkspaceRecord {
                    preparation,
                    scratch,
                    task_custody: None,
                    task_attempt_status: None,
                    task_cleanup_pending: false,
                    task_process_identity: None,
                });
            }
        }

        // Task Attempt worktrees are stored with the Attempt, not in the
        // Agent-owned `workspaces` table. Read them through their owner module
        // on this same read-only connection so private-stand cleanup sees the
        // exact custody that admitted the stand worktree.
        let task_tables_exist = ["task_attempts", "task_attempt_custody"]
            .into_iter()
            .map(|table| {
                connection
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                        [table],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(sql_error!())
            })
            .collect::<Result<Vec<_>>>()?;
        if task_tables_exist[0] != task_tables_exist[1] {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task workspace custody schema is incomplete",
            ));
        }
        if task_tables_exist[0] {
            let has_task_cleanup_journal: bool = db!(connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='integration_steps_workspace_open')",
                [], |row| row.get(0),
            ));
            let export_pending_exists: bool = connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='export_pending')",
                    [],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if !export_pending_exists {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task definition revision schema is missing",
                ));
            }
            let mut after = None;
            loop {
                let page = super::task_attempts::task_workspace_custody_page_on(
                    &connection,
                    after
                        .as_ref()
                        .map(|(task, generation, attempt): &(String, i64, String)| {
                            (task.as_str(), *generation, attempt.as_str())
                        }),
                    None,
                    100,
                )?;
                let Some(last) = page.last() else {
                    break;
                };
                after = Some((
                    last.scope.task.clone(),
                    last.scope.r#gen,
                    last.scope.attempt_id.clone(),
                ));
                for row in page {
                    if row.project_id != row.custody.project_id || row.scope != row.custody.scope {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task workspace page identity does not match its custody",
                        ));
                    }
                    let attempt_status = row.attempt_status;
                    let custody = row.custody;
                    let Some(input) = custody.preparation.as_ref() else {
                        // A non-reserved attempt has no workspace to clean.
                        // Retain malformed/partial custody for the daemon's
                        // fail-closed stand-custody check.
                        if custody.state == "not_reserved" {
                            continue;
                        }
                        ensure_stand_workspace_capacity(records.len())?;
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task Attempt workspace custody has no frozen preparation",
                        ));
                    };
                    if !owns_worktree(&input.worktree_path) {
                        skipped += 1;
                        continue;
                    }
                    let task_cleanup_pending = has_task_cleanup_journal
                        && db!(connection.query_row(
                        "SELECT EXISTS(SELECT 1 FROM integration_steps WHERE task_id=?1 AND gen=?2
                         AND kind='cleanup' AND state IN ('planned','sending','unknown')
                         AND json_extract(input,'$.scope.attempt_id')=?3)",
                        params![custody.scope.task,custody.scope.r#gen,custody.scope.attempt_id],
                        |row| row.get::<_, bool>(0),
                    ));
                    ensure_stand_workspace_capacity(records.len())?;
                    if custody.project_id != input.project
                        || custody
                            .task_definition
                            .as_ref()
                            .is_none_or(|definition| definition.project_id != custody.project_id)
                    {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task Attempt workspace definition does not match its custody",
                        ));
                    }
                    let phase = match (custody.state.as_str(), custody.ready) {
                        ("reserved", false) => WorkspacePhase::Creating,
                        ("ready", true) => WorkspacePhase::Ready,
                        ("removed", _) => WorkspacePhase::Removed,
                        ("unknown", _) | ("reserved", true) | ("ready", false) => {
                            WorkspacePhase::Unknown
                        }
                        _ => {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "Task Attempt workspace state is invalid",
                            ));
                        }
                    };
                    let preparation = WorkspacePreparation {
                        agent: custody.scope.attempt_id.clone(),
                        target_generation: custody.scope.r#gen,
                        start_command_id: custody.scope.op_id.clone(),
                        project: input.project.clone(),
                        repo_path: input.repo_path.clone(),
                        repo_common_dir: input.repo_common_dir.clone(),
                        requested_branch: input.requested_branch.clone(),
                        base_ref: input.base_ref.clone(),
                        base_oid: input.base_oid.clone(),
                        worktree_path: input.worktree_path.clone(),
                        frozen_setup: input.frozen_setup.clone(),
                        phase,
                        setup_index: 0,
                        outcome: None,
                        updated_at: 0,
                    };
                    records.push(StandWorkspaceRecord {
                        preparation,
                        scratch: vec![".swarm".to_owned()],
                        task_custody: Some(custody),
                        task_attempt_status: Some(attempt_status),
                        task_cleanup_pending,
                        task_process_identity: row.process_identity.clone(),
                    });
                }
            }
        }
        Ok((records, skipped))
    }

    /// Retain original filesystem permissions before changing them, using the
    /// same removal row and command identity. Clear after exact ACL restoration.
    pub fn set_workspace_removal_write_guard(
        &mut self,
        expected: &WorkspacePreparation,
        command_id: &str,
        guard: Option<Value>,
    ) -> Result<WorkspacePreparation> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let agent = parse_agent_id(&expected.agent)?;
        let old = load_workspace(&tx, agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace preparation disappeared"))?;
        let mut next = old.clone();
        let outcome = next
            .outcome
            .as_mut()
            .and_then(Value::as_object_mut)
            .ok_or_else(|| Error::new(ErrorCode::BadState, "workspace removal marker is absent"))?;
        if old.target_generation != expected.target_generation
            || old.worktree_path != expected.worktree_path
            || !matches!(
                old.phase,
                WorkspacePhase::Removing | WorkspacePhase::Unknown
            )
            || outcome.get("stage").and_then(Value::as_str) != Some("removal")
            || outcome.get("command_id").and_then(Value::as_str) != Some(command_id)
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "workspace removal marker changed",
            ));
        }
        if let Some(guard) = guard {
            if old.phase != WorkspacePhase::Removing
                || outcome.contains_key("removal_write_guard")
                || encode_json(&guard)?.len() > MAX_WORKTREE_ACL_JOURNAL_BYTES
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace write guard cannot be retained",
                ));
            }
            outcome.insert("removal_write_guard".to_owned(), guard);
        } else {
            outcome.remove("removal_write_guard");
        }
        persist_workspace(&tx, &old, &next)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(next)
    }

    /// Reserve one native managed-worktree Git mutator after read-only preflight.
    /// The durable outcome marker is committed before the caller may spawn Git.
    pub fn begin_workspace_git_effect(
        &mut self,
        command_id: &str,
        expected: &WorkspacePreparation,
        removal_tip: Option<&str>,
        now: i64,
    ) -> Result<WorkspaceGitReservation> {
        self.ensure_writer_healthy()?;
        let result = self.begin_workspace_git_effect_inner(command_id, expected, removal_tip, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn begin_workspace_git_effect_inner(
        &mut self,
        command_id: &str,
        expected: &WorkspacePreparation,
        removal_tip: Option<&str>,
        now: i64,
    ) -> Result<WorkspaceGitReservation> {
        require_nonempty(command_id, "command_id")?;
        validate_ulid(command_id)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let agent_num = parse_agent_id(&expected.agent)?;
        let workspace = load_workspace(&tx, agent_num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "workspace preparation was not found")
        })?;
        if workspace != *expected {
            return Err(Error::new(
                ErrorCode::BadState,
                "workspace preparation changed before native Git reservation",
            ));
        }
        cleanup::require_cache_workspace_unreserved(&tx, &workspace.worktree_path)?;
        let command = load_command_record(&tx, command_id)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "workspace Git command was not found")
        })?;
        if command.target != Some(agent_num) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "workspace Git command targets another Agent",
            ));
        }
        project_assignment::check_dispatch(&tx, &command)?;
        let outcome = workspace.outcome.as_ref();
        let stage = outcome
            .and_then(|value| value.get("stage"))
            .and_then(Value::as_str);
        let reuse = outcome
            .and_then(|value| value.get("reuse"))
            .and_then(Value::as_bool)
            == Some(true);
        let resume_previous = outcome
            .and_then(|value| value.get("resume_previous"))
            .is_some();
        if reuse && resume_previous {
            return Err(Error::new(
                ErrorCode::BadState,
                "retained Resume readback does not start a native Git mutation",
            ));
        }
        let creation_identity = stage == Some("creation")
            && workspace.start_command_id == command_id
            && command.command.verb == "launch"
            && !reuse;
        let removal_identity = stage == Some("removal")
            && outcome
                .and_then(|value| value.get("command_id"))
                .and_then(Value::as_str)
                == Some(command_id)
            && command.command.verb == "worktree.remove";
        if !creation_identity && !removal_identity {
            return Err(Error::new(
                ErrorCode::BadState,
                "native Git reservation requires its exact workspace create or remove",
            ));
        }
        if removal_identity != removal_tip.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "only a removal requires its verified branch tip",
            ));
        }
        if let Some(tip) = removal_tip {
            validate_git_oid(tip)?;
        }

        if removal_identity {
            let agent = load_agent_by_num(&tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner was not found"))?;
            if command.command.generation != Some(agent.generation)
                || workspace.target_generation != agent.generation
                || !agent.is_terminal()
                || agent.active_turn.is_some()
                || command.expected_turn_id.is_some()
                || command.command.request_id.is_some()
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "worktree removal no longer targets its terminal workspace generation",
                ));
            }
            require_no_unsettled_workspace_writer(&tx, &agent)?;
            let cleanup_mode = command.command.args["cleanup_mode"].as_str();
            if cleanup_mode == Some("automatic_early") && agent.state != AgentState::Stopped {
                return Err(Error::new(
                    ErrorCode::AgentNotTerminal,
                    "early reclaim requires a stopped Agent generation",
                ));
            }
            if cleanup_mode == Some("automatic_early") && super::has_unknown_gate(&tx, agent_num)? {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "early reclaim found an unresolved command or turn",
                ));
            }
            if matches!(cleanup_mode, Some("automatic" | "automatic_early")) {
                super::child_cleanup::require_automatic_removal_tx(
                    &tx, &agent, &workspace, command_id, now,
                )?;
            }
        } else {
            if preparation_command(&tx, &workspace)?.0.command.id != command_id {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "workspace start command changed before native Git reservation",
                ));
            }
        }

        let native_phase = matches!(
            workspace.phase,
            WorkspacePhase::Creating | WorkspacePhase::Removing | WorkspacePhase::Unknown
        );
        match outcome
            .and_then(|value| value.get("native_git_write_dispatched"))
            .and_then(Value::as_bool)
        {
            Some(true) if native_phase => {
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(WorkspaceGitReservation::MayHaveBegun);
            }
            None if native_phase => {
                // Old in-flight rows have no explicit no-dispatch proof.
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(WorkspaceGitReservation::MayHaveBegun);
            }
            Some(false) => {}
            Some(true) | None => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace Git marker is outside a native creation/removal phase",
                ));
            }
        }

        let eligible = if creation_identity {
            workspace.phase == WorkspacePhase::Creating
                && matches!(command.state, CommandState::Accepted | CommandState::Queued)
        } else {
            workspace.phase == WorkspacePhase::Removing && command.state == CommandState::Dispatched
        };
        if !eligible {
            return Err(Error::new(
                ErrorCode::BadState,
                "workspace Git command is not at its native mutation boundary",
            ));
        }
        projects::validate_project_command_dispatch_tx(&tx, &command)?;
        if repo_git_write_conflicts_tx(&tx, command_id, &workspace.repo_common_dir)? {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(WorkspaceGitReservation::Deferred);
        }

        // Planned cleanup may have already retired tagged caches. This
        // last-chance no-write veto is for the ordinary removal path.
        if removal_identity
            && command.command.args["cleanup_mode"].is_null()
            && command.command.args["expected_tip"].is_null()
        {
            match super::work_truth::require_workspace_agents_idle(
                &tx,
                &workspace.worktree_path,
                Some(agent_num),
            ) {
                Ok(()) => {}
                Err(error) if error.code == ErrorCode::Busy => {
                    commit_transaction(tx, &self.write_faulted)?;
                    return Ok(WorkspaceGitReservation::OverlappingAgent);
                }
                Err(error) => return Err(error),
            }
        }

        let mut reserved = workspace.clone();
        set_workspace_git_effect_marker(&mut reserved, removal_tip, now)?;
        persist_workspace(&tx, &workspace, &reserved)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(WorkspaceGitReservation::Reserved)
    }

    pub fn settle_workspace_creation(
        &mut self,
        command: &str,
        target_generation: i64,
        outcome: WorkspaceCreationOutcome,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            command,
            target_generation,
            WorkspaceAction::Creation(outcome),
            now,
        )
    }

    /// Withdraw an exact managed resume before native dispatch. This remains
    /// available after Project authority changes because it removes an effect
    /// already admitted; it does not authorize a new effect.
    pub fn reject_workspace_resume(
        &mut self,
        command_id: &str,
        error_outcome: &Value,
        now: i64,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            require_nonempty(command_id, "command_id")?;
            let reason = error_outcome
                .get("reason")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "rejection requires a reason"))?;
            require_nonempty(reason, "reason")?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let record = load_command_record(&tx, command_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace resume was not found"))?;
            if record.command.verb != "resume"
                || !matches!(record.state, CommandState::Accepted | CommandState::Queued)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "only an accepted or queued workspace resume can be withdrawn",
                ));
            }
            let agent_num = record.target.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "workspace resume has no Agent")
            })?;
            let old_generation = record.command.generation.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "workspace resume has no retained generation",
                )
            })?;
            let next_generation = old_generation.checked_add(1).ok_or_else(|| {
                Error::new(ErrorCode::StaleGeneration, "resume generation overflow")
            })?;
            let workspace = load_workspace(&tx, agent_num)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "resume workspace marker is absent",
                )
            })?;
            if workspace.start_command_id != command_id
                || workspace.target_generation != next_generation
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "resume no longer owns the exact next-generation workspace marker",
                ));
            }
            let (prepared, agent) = preparation_command(&tx, &workspace)?;
            if prepared.command.id != command_id
                || prepared.state != record.state
                || agent.generation != old_generation
                || !agent.is_terminal()
                || agent.active_turn.is_some()
                || has_pending_resume_tx(&tx, agent_num, old_generation, command_id)?
                || stop_fences_resume_tx(&tx, agent_num, old_generation)?
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "resume withdrawal requires its retained terminal generation without uncertain custody",
                ));
            }

            let mut outcome = error_outcome.clone();
            outcome["stage"] = json!("workspace_resume_rejected");
            outcome["native_dispatched"] = json!(false);
            outcome["target_generation"] = json!(next_generation);
            if encode_json(&outcome)?.len() > MAX_EVENT_BYTES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    "workspace resume rejection exceeds 64 KiB",
                ));
            }
            update_command_state(
                &tx,
                command_id,
                CommandState::Rejected,
                Some(&outcome),
                None,
                now,
            )?;
            let mut events = vec![insert_daemon_command_event(
                &tx,
                now,
                "command.rejected",
                Some(agent_num),
                Some(old_generation),
                command_id,
                json!({"command_id": command_id, "outcome": outcome}),
            )?];
            let restored = cancel_unstarted_resume_input_tx(
                &tx,
                agent_num,
                command_id,
                reason,
                now,
                &mut events,
                false,
            )?;
            if restored.is_none() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "managed resume withdrawal lost its workspace marker",
                ));
            }
            if record.command.principal == "owner" {
                let agent_id = &agent.id;
                let detail = outcome["message"].as_str().unwrap_or(reason);
                let owner_action = if matches!(
                    reason,
                    "workspace_branch_unattributed" | "workspace_branch_other_agent"
                ) {
                    format!(
                        "In the retained worktree, preserve your changes and switch back to the expected branch. Then run swarm resume {agent_id}."
                    )
                } else {
                    format!(
                        "Inspect the refusal with swarm cmd show {command_id}. Correct the workspace precondition, then run swarm resume {agent_id}."
                    )
                };
                let wait = core::api::OwnerWait {
                    reason: reason.to_owned(),
                    next_step: format!(
                        "Resume for Agent {agent_id} was refused before native dispatch. {}. The daemon will not retry it automatically.",
                        core::bound_chars(detail, 1024).trim_end_matches('.')
                    ),
                    next_at_ms: None,
                    owner_action: Some(owner_action),
                };
                super::coordination::sync_owner_wait_tx(
                    &tx,
                    &format!("workspace-resume:{agent_id}"),
                    Some(&wait),
                    now,
                )?;
            }
            let command = load_command(&tx, command_id)?
                .ok_or_else(|| Error::new(ErrorCode::Internal, "withdrawn resume disappeared"))?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: command,
                events,
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn begin_workspace_setup(
        &mut self,
        command: &str,
        target_generation: i64,
        index: usize,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            command,
            target_generation,
            WorkspaceAction::Begin(index),
            now,
        )
    }

    pub fn settle_workspace_setup(
        &mut self,
        command: &str,
        target_generation: i64,
        index: usize,
        outcome: WorkspaceSetupOutcome,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            command,
            target_generation,
            WorkspaceAction::Setup(index, outcome),
            now,
        )
    }

    pub fn request_workspace_cancel(
        &mut self,
        stop_command: &str,
        start_command: &str,
        target_generation: i64,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            start_command,
            target_generation,
            WorkspaceAction::CancelRequest(stop_command.to_owned()),
            now,
        )
    }

    pub fn settle_workspace_cancel(
        &mut self,
        stop_command: &str,
        start_command: &str,
        target_generation: i64,
        outcome: WorkspaceCancelOutcome,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            start_command,
            target_generation,
            WorkspaceAction::Cancel(stop_command.to_owned(), outcome),
            now,
        )
    }

    pub fn settle_workspace_removal(
        &mut self,
        command: &str,
        target_generation: i64,
        outcome: WorkspaceRemovalOutcome,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            command,
            target_generation,
            WorkspaceAction::Removal(outcome),
            now,
        )
    }

    fn workspace_action(
        &mut self,
        command: &str,
        target: i64,
        action: WorkspaceAction,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.ensure_writer_healthy()?;
        let result = self.workspace_action_inner(command, target, action, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn workspace_action_inner(
        &mut self,
        command_id: &str,
        target: i64,
        action: WorkspaceAction,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let command = load_command_record(&tx, command_id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace command was not found"))?;
        let agent_num = command
            .target
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "workspace command has no Agent"))?;
        let mut workspace = load_workspace(&tx, agent_num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "workspace preparation was not found")
        })?;
        let old = workspace.clone();
        let removal = matches!(&action, WorkspaceAction::Removal(_));
        if workspace.target_generation != target
            || (!removal && workspace.start_command_id != command_id)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "workspace command or target generation changed",
            ));
        }
        let reuse = workspace
            .outcome
            .as_ref()
            .and_then(|value| value.get("reuse"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let resume_previous = workspace
            .outcome
            .as_ref()
            .and_then(|value| value.get("resume_previous"))
            .cloned();
        let action = match action {
            WorkspaceAction::Begin(index) => {
                project_assignment::check_dispatch(&tx, &command)?;
                if workspace.phase == WorkspacePhase::SetupRunning {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "setup entry already has a running marker; never spawn it again",
                    ));
                }
                if workspace.phase != WorkspacePhase::SetupReady
                    || index != workspace.setup_index
                    || index >= workspace.frozen_setup.len()
                    || !matches!(command.state, CommandState::Accepted | CommandState::Queued)
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "setup requires the exact next unperformed entry",
                    ));
                }
                // The exact SetupReady owner can read its own checkout;
                // every other managed ancestor and cache fence still applies.
                match require_workspace_sources_ready_for(
                    &tx,
                    &workspace.repo_path,
                    std::slice::from_ref(&workspace.frozen_setup[index]),
                    Some(agent_num),
                ) {
                    Ok(()) => WorkspaceAction::Begin(index),
                    Err(error) if error.code == ErrorCode::BadState => WorkspaceAction::Setup(
                        index,
                        WorkspaceSetupOutcome::NotStarted {
                            code: "setup_source_not_ready".to_owned(),
                            message: error.message.to_string(),
                        },
                    ),
                    Err(error) => return Err(error),
                }
            }
            other => other,
        };
        let mut marker = match &action {
            WorkspaceAction::Creation(outcome) => {
                json!({"stage": "creation", "reuse": reuse, "result": outcome})
            }
            WorkspaceAction::Begin(index) => json!({"stage": "setup", "index": index}),
            WorkspaceAction::Setup(index, outcome) => {
                json!({"stage": "setup", "index": index, "result": outcome})
            }
            WorkspaceAction::CancelRequest(stop) => {
                json!({"stage": "cancel", "stop_command_id": stop, "cancel_requested": true})
            }
            WorkspaceAction::Cancel(stop, outcome) => {
                workspace_cancel_marker(&workspace, stop, outcome)?
            }
            WorkspaceAction::Removal(outcome) => {
                removal_marker(&tx, agent_num, &workspace, command_id, outcome)?
            }
        };
        preserve_native_git_write_marker(old.outcome.as_ref(), &mut marker);
        preserve_worktree_creation_identity(old.outcome.as_ref(), &mut marker);
        preserve_verified_creation(old.outcome.as_ref(), &mut marker);
        if reuse
            && matches!(
                &action,
                WorkspaceAction::Creation(_) | WorkspaceAction::Cancel(_, _)
            )
            && let Some(previous) = resume_previous
        {
            marker["resume_previous"] = previous;
        }
        if encode_json(&marker)?.len() > MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "workspace outcome exceeds its bound",
            ));
        }
        if workspace.outcome.as_ref() == Some(&marker)
            && !matches!(
                &action,
                WorkspaceAction::Begin(_) | WorkspaceAction::CancelRequest(_)
            )
        {
            let mut events = Vec::new();
            if removal && workspace.phase == WorkspacePhase::Removed {
                close_finished_workspace_process_source(&tx, agent_num, target, now, &mut events)?;
            }
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: workspace,
                events,
            });
        }
        let mut events = Vec::new();
        if let WorkspaceAction::CancelRequest(stop) = &action {
            request_workspace_cancel_tx(&tx, &mut workspace, stop, now, &mut events)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: workspace,
                events,
            });
        }
        if let WorkspaceAction::Cancel(stop_id, outcome) = &action {
            let workspace =
                settle_workspace_cancel_tx(&tx, &old, stop_id, outcome, marker, now, &mut events)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: workspace,
                events,
            });
        }
        let mut result_state = None;
        if removal {
            let agent = load_agent_by_num(&tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner was not found"))?;
            if command.command.verb != "worktree.remove"
                || command.command.generation != Some(agent.generation)
                || !agent.is_terminal()
                || !matches!(
                    command.state,
                    CommandState::Dispatched | CommandState::Unknown
                )
                || !matches!(
                    workspace.phase,
                    WorkspacePhase::Removing | WorkspacePhase::Unknown
                )
                || workspace
                    .outcome
                    .as_ref()
                    .and_then(|value| value.get("stage"))
                    .and_then(Value::as_str)
                    != Some("removal")
                || workspace
                    .outcome
                    .as_ref()
                    .and_then(|value| value.get("command_id"))
                    .and_then(Value::as_str)
                    != Some(command_id)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "removal settlement requires its exact removing/unknown marker",
                ));
            }
        } else {
            preparation_command(&tx, &workspace)?;
            if !matches!(
                command.state,
                CommandState::Accepted | CommandState::Queued | CommandState::Unknown
            ) {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "native start was already dispatched or settled",
                ));
            }
            if workspace_cancel_requested(&workspace)
                && !matches!(&action, WorkspaceAction::Cancel(_, _))
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace cancellation is pending",
                ));
            }
        }
        match action {
            WorkspaceAction::Creation(outcome) => {
                let pending =
                    matches!(command.state, CommandState::Accepted | CommandState::Queued);
                let unknown = matches!(&outcome, WorkspaceCreationOutcome::Unknown { .. });
                let ready_resume_unknown = workspace.phase == WorkspacePhase::Ready
                    && command.command.verb == "resume"
                    && workspace.setup_index == workspace.frozen_setup.len()
                    && pending
                    && unknown;
                let manager_identity_unknown = command.command.verb == "launch"
                    && (command
                        .command
                        .args
                        .get(project_assignment::MANAGER_LAUNCH_ARG)
                        .is_some()
                        || command
                            .command
                            .args
                            .get(core::api::SWITCH_PROJECT_REVISION_ARG)
                            .is_some())
                    && matches!(
                        workspace.phase,
                        WorkspacePhase::Ready | WorkspacePhase::SetupReady
                    )
                    && pending
                    && unknown;
                let creation = workspace
                    .outcome
                    .as_ref()
                    .is_some_and(|value| value["stage"] == "creation");
                if manager_identity_unknown || (ready_resume_unknown && !(reuse && creation)) {
                    // A lost identity after verified creation is distinct
                    // from unknown creation. It cannot reopen setup.
                    marker["stage"] = json!("identity");
                } else if !(matches!(
                    workspace.phase,
                    WorkspacePhase::Creating | WorkspacePhase::Unknown
                ) || ready_resume_unknown)
                    || !creation
                    || workspace.setup_index
                        != if reuse {
                            workspace.frozen_setup.len()
                        } else {
                            0
                        }
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "creation readback cannot resolve an unknown setup/removal",
                    ));
                }
                match outcome {
                    WorkspaceCreationOutcome::Verified {
                        repo_path,
                        repo_common_dir,
                        worktree_path,
                        branch,
                        head,
                        worktree_identity,
                        branch_drift,
                    } => {
                        if worktree_identity
                            .as_deref()
                            .is_some_and(|identity| identity.trim().is_empty())
                            || (reuse && worktree_identity.is_some())
                        {
                            return Err(Error::new(
                                ErrorCode::IdentityChanged,
                                "workspace creation identity is invalid for this readback",
                            ));
                        }
                        validate_git_oid(&head)?;
                        let branch_identity_valid = match branch_drift {
                            Some(drift) => {
                                let owner = load_agent_by_num(&tx, agent_num)?;
                                let prior_generation_branch = workspace
                                    .outcome
                                    .as_ref()
                                    .and_then(|value| value.get("resume_previous"))
                                    .and_then(|value| value.get("outcome"))
                                    .and_then(|value| {
                                        value
                                            .get("verified_creation")
                                            .or_else(|| value.get("result"))
                                    })
                                    .and_then(|value| value.get("branch"))
                                    .and_then(Value::as_str);
                                reuse
                                    && command.command.verb == "resume"
                                    && matches!(
                                        command.state,
                                        CommandState::Accepted | CommandState::Queued
                                    )
                                    && drift.original_branch == workspace.requested_branch
                                    && drift.observed_branch == branch
                                    && drift.prior_generation_branch.as_deref()
                                        == prior_generation_branch
                                    && core::api::validate_integration_branch(
                                        &drift.observed_branch,
                                    )
                                    .is_ok()
                                    && drift.native_generation.is_some_and(|generation| {
                                        generation <= command.command.generation.unwrap_or(-1)
                                    })
                                    && valid_branch_switch_evidence(
                                        &tx,
                                        agent_num,
                                        drift.as_ref(),
                                        &workspace.worktree_path,
                                    )?
                                    && owner.is_some_and(|agent| {
                                        command.command.generation == Some(agent.generation)
                                            && agent.is_terminal()
                                            && agent.active_turn.is_none()
                                            && agent.workspace.as_deref()
                                                == Some(workspace.worktree_path.as_str())
                                    })
                            }
                            None => branch == workspace.requested_branch,
                        };
                        if repo_path != workspace.repo_path
                            || repo_common_dir != workspace.repo_common_dir
                            || worktree_path != workspace.worktree_path
                            || !branch_identity_valid
                            || (!reuse && head != workspace.base_oid)
                        {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                format!(
                                    "worktree readback does not match its frozen identity: original branch '{}' and observed branch '{}'",
                                    workspace.requested_branch, branch
                                ),
                            ));
                        }
                        workspace.phase = if workspace.setup_index == workspace.frozen_setup.len() {
                            WorkspacePhase::Ready
                        } else {
                            WorkspacePhase::SetupReady
                        };
                        if command.state == CommandState::Unknown {
                            if command
                                .command
                                .args
                                .get(project_assignment::MANAGER_LAUNCH_ARG)
                                .is_some()
                                || command
                                    .command
                                    .args
                                    .get(core::api::SWITCH_PROJECT_REVISION_ARG)
                                    .is_some()
                            {
                                project_assignment::check_dispatch(&tx, &command)?;
                            }
                            if !core::workspace_preparation_transition_allowed(
                                command.state,
                                CommandState::Accepted,
                            ) {
                                return Err(Error::new(
                                    ErrorCode::BadState,
                                    "workspace creation readback transition is not allowed",
                                ));
                            }
                            write_command_state(
                                &tx,
                                command_id,
                                CommandState::Accepted,
                                None,
                                None,
                                now,
                            )?;
                            events.push(insert_daemon_command_event(
                                &tx,
                                now,
                                "command.accepted",
                                Some(agent_num),
                                command.command.generation,
                                command_id,
                                json!({"command_id": command_id, "reason": "exact_workspace_creation_readback"}),
                            )?);
                        }
                    }
                    WorkspaceCreationOutcome::VerifiedDetached {
                        repo_path,
                        repo_common_dir,
                        worktree_path,
                        head,
                        worktree_identity,
                        checkout_drift,
                    } => {
                        validate_git_oid(&head)?;
                        let prior = prior_workspace_head_identity(&workspace);
                        let prior_detached_proof = prior_workspace_detached_drift(&workspace);
                        let owner = load_agent_by_num(&tx, agent_num)?;
                        let owner_ready = owner.is_some_and(|agent| {
                            command.command.generation == Some(agent.generation)
                                && agent.is_terminal()
                                && agent.active_turn.is_none()
                                && agent.workspace.as_deref()
                                    == Some(workspace.worktree_path.as_str())
                        });
                        let identity_valid = match checkout_drift {
                            Some(drift) => {
                                let reflog_target = drift.reflog_to.as_bytes();
                                let inherited = matches!(
                                    prior,
                                    Some(core::WorkspaceHeadIdentity::Detached { .. })
                                ) && prior_detached_proof.as_ref() == Some(&drift);
                                let head_valid = if inherited {
                                    match prior.as_ref() {
                                        Some(core::WorkspaceHeadIdentity::Detached {
                                            head: prior_head,
                                        }) => {
                                            head == *prior_head
                                                || prior_detached_start_applied(
                                                    &tx, agent_num, &workspace,
                                                )?
                                        }
                                        _ => false,
                                    }
                                } else {
                                    prior.as_ref() == Some(&drift.prior)
                                        && (head == drift.reflog_to
                                            || prior_detached_start_applied(
                                                &tx, agent_num, &workspace,
                                            )?)
                                        && drift
                                            .git_checkout
                                            .as_ref()
                                            .is_none_or(|proof| proof.head == drift.reflog_to)
                                        && drift.native_generation == command.command.generation
                                };
                                drift.original_branch == workspace.requested_branch
                                    && !drift.reflog_from.is_empty()
                                    && drift.reflog_from != drift.reflog_to
                                    && (7..=64).contains(&reflog_target.len())
                                    && reflog_target.iter().all(u8::is_ascii_hexdigit)
                                    && head_valid
                                    && (!inherited
                                        || drift.native_generation.is_some_and(|generation| {
                                            generation < workspace.target_generation
                                        }))
                                    && valid_checkout_evidence(
                                        &tx,
                                        agent_num,
                                        &workspace.worktree_path,
                                        CheckoutEvidence {
                                            target: &drift.reflog_to,
                                            git_checkout: drift.git_checkout.as_ref(),
                                            native_event_seq: drift.native_event_seq,
                                            native_start_seq: drift.native_start_seq,
                                            native_generation: drift.native_generation,
                                            native_at_ms: drift.native_at_ms,
                                            native_started_at_ms: drift.native_started_at_ms,
                                        },
                                    )?
                            }
                            None => false,
                        };
                        if !reuse
                            || command.command.verb != "resume"
                            || !matches!(
                                command.state,
                                CommandState::Accepted | CommandState::Queued
                            )
                            || !owner_ready
                            || worktree_identity.is_some()
                            || repo_path != workspace.repo_path
                            || repo_common_dir != workspace.repo_common_dir
                            || worktree_path != workspace.worktree_path
                            || !identity_valid
                        {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "detached Workspace readback does not match its retained custody",
                            ));
                        }
                        workspace.phase = WorkspacePhase::Ready;
                    }
                    WorkspaceCreationOutcome::Failed { .. } => {
                        if old.phase == WorkspacePhase::Unknown
                            && (reuse || command.command.verb != "launch")
                        {
                            return Err(Error::new(
                                ErrorCode::Unknown,
                                "reused workspace creation cannot settle absent",
                            ));
                        }
                        workspace.phase = WorkspacePhase::Failed;
                        result_state = Some(CommandState::Failed);
                    }
                    WorkspaceCreationOutcome::Unknown { .. } => {
                        workspace.phase = WorkspacePhase::Unknown;
                        result_state = Some(CommandState::Unknown);
                    }
                }
            }
            WorkspaceAction::Begin(_) => workspace.phase = WorkspacePhase::SetupRunning,
            WorkspaceAction::Setup(index, outcome) => {
                let not_started = matches!(&outcome, WorkspaceSetupOutcome::NotStarted { .. });
                if !(workspace.phase == WorkspacePhase::SetupRunning
                    || not_started && workspace.phase == WorkspacePhase::SetupReady)
                    || index != workspace.setup_index
                    || index >= workspace.frozen_setup.len()
                    || !matches!(command.state, CommandState::Accepted | CommandState::Queued)
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "setup result does not match its live running marker",
                    ));
                }
                match outcome {
                    WorkspaceSetupOutcome::Succeeded => {
                        workspace.setup_index += 1;
                        workspace.phase = if workspace.setup_index == workspace.frozen_setup.len() {
                            WorkspacePhase::Ready
                        } else {
                            WorkspacePhase::SetupReady
                        };
                    }
                    WorkspaceSetupOutcome::Failed { exit_code: 0 } => {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "zero exit code must use succeeded",
                        ));
                    }
                    WorkspaceSetupOutcome::Failed { .. }
                    | WorkspaceSetupOutcome::NotStarted { .. } => {
                        workspace.phase = WorkspacePhase::Failed;
                        result_state = Some(CommandState::Failed);
                    }
                    WorkspaceSetupOutcome::Unknown { .. } => {
                        workspace.phase = WorkspacePhase::Unknown;
                        result_state = Some(CommandState::Unknown);
                    }
                }
            }
            WorkspaceAction::Cancel(_, _) => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace cancellation requires its dedicated settlement path",
                ));
            }
            WorkspaceAction::Removal(outcome) => {
                let write_guard = old
                    .outcome
                    .as_ref()
                    .and_then(|value| value.get("removal_write_guard"));
                if write_guard.is_some()
                    && !matches!(outcome, WorkspaceRemovalOutcome::Unknown { .. })
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "workspace permissions are still unsettled",
                    ));
                }
                let state = match outcome {
                    WorkspaceRemovalOutcome::Removed { .. } => {
                        apply_removed_workspace(&tx, &mut workspace, &outcome)?;
                        CommandState::Applied
                    }
                    WorkspaceRemovalOutcome::Failed { .. } => {
                        let previous = workspace
                            .outcome
                            .as_ref()
                            .and_then(|value| value.get("previous_phase"))
                            .cloned()
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorCode::SourceIntegrity,
                                    "removal has no previous preparation phase",
                                )
                            })?;
                        let previous: WorkspacePhase =
                            serde_json::from_value(previous).map_err(|_| {
                                Error::new(
                                    ErrorCode::SourceIntegrity,
                                    "invalid previous removal phase",
                                )
                            })?;
                        if !matches!(
                            previous,
                            WorkspacePhase::Ready
                                | WorkspacePhase::Failed
                                | WorkspacePhase::Unknown
                        ) {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "removal cannot restore an active or removed preparation",
                            ));
                        }
                        workspace.phase = previous;
                        CommandState::Failed
                    }
                    WorkspaceRemovalOutcome::Unknown { .. } => {
                        workspace.phase = WorkspacePhase::Unknown;
                        CommandState::Unknown
                    }
                };
                update_command_state(&tx, command_id, state, Some(&marker), None, now)?;
                events.push(insert_daemon_command_event(
                    &tx,
                    now,
                    &format!("command.{}", state.as_str()),
                    Some(agent_num),
                    command.command.generation,
                    command_id,
                    json!({"command_id": command_id, "outcome": marker}),
                )?);
                if let Some(write_guard) = write_guard {
                    marker["removal_write_guard"] = write_guard.clone();
                }
            }
            WorkspaceAction::CancelRequest(_) => unreachable!(),
        }
        workspace.outcome = Some(marker);
        workspace.updated_at = now;
        let mut restored_workspace = None;
        if let Some(state) = result_state {
            restored_workspace =
                settle_preparation_command(&tx, &workspace, state, now, &mut events)?;
        }
        if let Some(restored) = restored_workspace {
            workspace = restored;
        } else {
            persist_workspace(&tx, &old, &workspace)?;
            events.push(workspace_event(&tx, &workspace, now)?);
        }
        if removal && workspace.phase == WorkspacePhase::Removed {
            close_finished_workspace_process_source(&tx, agent_num, target, now, &mut events)?;
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change {
            value: workspace,
            events,
        })
    }
}

pub(super) fn pending_workspace_for_stop(
    connection: &Connection,
    agent: &Agent,
) -> Result<Option<WorkspacePreparation>> {
    let Some(workspace) = load_workspace(connection, parse_agent_id(&agent.id)?)? else {
        return Ok(None);
    };
    if agent.generation.checked_add(1) != Some(workspace.target_generation)
        || matches!(
            workspace.phase,
            WorkspacePhase::Removing | WorkspacePhase::Removed | WorkspacePhase::Failed
        )
    {
        return Ok(None);
    }
    let start = load_command_record(connection, &workspace.start_command_id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "workspace start disappeared"))?;
    Ok(matches!(
        start.state,
        CommandState::Accepted | CommandState::Queued | CommandState::Unknown
    )
    .then_some(workspace))
}

pub(super) fn request_workspace_cancel_tx(
    tx: &Transaction<'_>,
    workspace: &mut WorkspacePreparation,
    stop_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if matches!(
        workspace.phase,
        WorkspacePhase::Failed | WorkspacePhase::Removing | WorkspacePhase::Removed
    ) || workspace
        .outcome
        .as_ref()
        .and_then(|value| value.get("stage"))
        .and_then(Value::as_str)
        == Some("removal")
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "workspace cancellation cannot replace removal or terminal preparation",
        ));
    }
    let (start, agent) = preparation_command(tx, workspace)?;
    let stop = load_command_record(tx, stop_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "stop command was not found"))?;
    project_assignment::check_dispatch(tx, &stop)?;
    projects::validate_project_command_dispatch_tx(tx, &stop)?;
    if stop.command.verb != "stop"
        || stop.target != start.target
        || stop.command.generation != Some(agent.generation)
        || stop.expected_turn_id.is_some()
        || !matches!(
            start.state,
            CommandState::Accepted | CommandState::Queued | CommandState::Unknown
        )
        || !matches!(stop.state, CommandState::Accepted | CommandState::Queued)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "preparation cancellation requires its exact undispatched stop",
        ));
    }
    if workspace_cancel_requested(workspace) {
        let message = workspace
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.get("stop_command_id"))
            .and_then(Value::as_str)
            .map_or_else(
                || "A Stop already requested workspace cancellation. Read back the workspace state.".to_owned(),
                |id| format!("Stop {id} already requested workspace cancellation. Read back that command."),
            );
        return Err(Error::new(ErrorCode::Unknown, message)
            .with_where("store.dispatch.workspace_cancel")
            .with_origin(
                core::FailureOrigin::Swarm,
                "workspace cancellation was already committed",
            ));
    }
    let old = workspace.clone();
    let outcome = workspace.outcome.get_or_insert_with(|| json!({}));
    outcome["cancel_requested"] = json!(true);
    outcome["stop_command_id"] = json!(stop_id);
    workspace.updated_at = now;
    persist_workspace(tx, &old, workspace)?;
    let result = json!({"stage": "workspace_cancel", "start_command_id": workspace.start_command_id, "target_generation": workspace.target_generation});
    update_command_state(
        tx,
        stop_id,
        CommandState::Dispatched,
        Some(&result),
        None,
        now,
    )?;
    events.push(workspace_event(tx, workspace, now)?);
    events.push(insert_daemon_command_event(
        tx,
        now,
        "command.dispatched",
        start.target,
        Some(agent.generation),
        stop_id,
        json!({"command_id": stop_id, "verb": "stop", "outcome": result}),
    )?);
    Ok(())
}

pub(super) fn recover_workspaces(
    tx: &Transaction<'_>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let mut statement = tx.prepare(&format!(
        "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE phase IN ('creating','setup_running','removing')
         OR (phase IN ('setup_ready','ready') AND
             CASE WHEN json_valid(outcome) THEN json_extract(outcome, '$.cancel_requested') = 1 END)
         OR (phase = 'unknown' AND CASE WHEN json_valid(outcome) THEN
             json_extract(outcome, '$.reuse') = 1
             AND json_extract(outcome, '$.native_git_write_dispatched') = 0 END)"
    )).map_err(sql_error!())?;
    let rows = statement
        .query_map([], workspace_from_row)
        .map_err(sql_error!())?;
    let workspaces = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    drop(statement);
    for mut workspace in workspaces {
        let old = workspace.clone();
        if Store::resume_workspace_preflight_unperformed(&workspace) {
            let (start, _) = match preparation_command(tx, &workspace) {
                Ok(binding) => binding,
                Err(error)
                    if workspace.phase == WorkspacePhase::Unknown
                        && matches!(
                            error.code,
                            ErrorCode::NotFound | ErrorCode::StaleGeneration
                        ) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            if start.command.verb == "resume"
                && matches!(start.state, CommandState::Accepted | CommandState::Unknown)
            {
                // This resume has never dispatched a Git or native write.
                // Re-enter the ordinary read-only preflight, including its
                // definitive rejection if the checkout no longer verifies.
                if start.state == CommandState::Unknown {
                    write_command_state(
                        tx,
                        &start.command.id,
                        CommandState::Accepted,
                        None,
                        None,
                        now,
                    )?;
                    events.push(insert_daemon_command_event(
                        tx,
                        now,
                        "command.accepted",
                        start.target,
                        start.command.generation,
                        &start.command.id,
                        json!({"command_id": start.command.id, "reason": "workspace_resume_preflight"}),
                    )?);
                }
                if workspace.phase == WorkspacePhase::Unknown {
                    workspace.phase = WorkspacePhase::Creating;
                    workspace.updated_at = now;
                    persist_workspace(tx, &old, &workspace)?;
                    events.push(workspace_event(tx, &workspace, now)?);
                }
                continue;
            }
        }
        if workspace.phase == WorkspacePhase::Unknown {
            continue;
        }
        let removing = workspace.phase == WorkspacePhase::Removing;
        workspace.phase = WorkspacePhase::Unknown;
        let outcome = workspace.outcome.get_or_insert_with(|| json!({}));
        outcome["reason"] = json!("daemon_restart");
        workspace.updated_at = now;
        if !removing {
            let _ = settle_preparation_command(tx, &workspace, CommandState::Unknown, now, events)?;
        }
        persist_workspace(tx, &old, &workspace)?;
        events.push(workspace_event(tx, &workspace, now)?);
    }
    Ok(())
}

pub(super) fn recover_workspace_cancellations(
    tx: &Transaction<'_>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let mut statement = tx
        .prepare(&format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspaces
             WHERE phase = 'unknown' AND CASE WHEN json_valid(outcome) THEN
                 json_extract(outcome, '$.stage') = 'creation'
                 AND json_extract(outcome, '$.cancel_requested') = 1
                 AND json_extract(outcome, '$.native_git_write_dispatched') = 0
             END"
        ))
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, workspace_from_row(row)))
        })
        .map_err(sql_error!())?;
    let workspaces = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    drop(statement);

    for (agent, workspace) in workspaces {
        // The shared settlement can write before discovering a bad retained
        // binding. Keep that row's writes and unpublished events together.
        tx.execute_batch("SAVEPOINT recover_workspace_cancel")
            .map_err(sql_error!())?;
        let event_count = events.len();
        let result = workspace
            .map_err(sql_error!())
            .and_then(|workspace| recover_workspace_cancellation(tx, &workspace, now, events));
        match result {
            Ok(()) => tx
                .execute_batch("RELEASE recover_workspace_cancel")
                .map_err(sql_error!())?,
            Err(error) => {
                tx.execute_batch(
                    "ROLLBACK TO recover_workspace_cancel; RELEASE recover_workspace_cancel",
                )
                .map_err(sql_error!())?;
                events.truncate(event_count);
                events.push(insert_daemon_event(
                    tx,
                    now,
                    "workspace.cancel_recovery_skipped",
                    "workspace",
                    None,
                    None,
                    json!({"agent": format_agent_id(agent), "code": error.code}),
                )?);
            }
        }
    }
    Ok(())
}

fn recover_workspace_cancellation(
    tx: &Transaction<'_>,
    workspace: &WorkspacePreparation,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if !no_git_write_creation_cancel(workspace) {
        return Ok(());
    }
    let (start, agent) = preparation_command(tx, workspace)?;
    let agent_num = parse_agent_id(&agent.id)?;
    let Some(stop_id) = workspace
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("stop_command_id"))
        .and_then(Value::as_str)
    else {
        return Ok(());
    };
    let Some(stop) = load_command_record(tx, stop_id)? else {
        return Ok(());
    };
    let reuse = workspace
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("reuse"))
        .and_then(Value::as_bool)
        == Some(true);
    let exact_creation = if reuse {
        start.command.verb == "resume"
            && workspace.setup_index == workspace.frozen_setup.len()
            && workspace
                .outcome
                .as_ref()
                .and_then(|outcome| outcome.get("resume_previous"))
                .is_some()
    } else {
        start.command.verb == "launch" && workspace.setup_index == 0
    };
    let pending_start = matches!(
        start.state,
        CommandState::Accepted | CommandState::Queued | CommandState::Unknown
    );
    let owner_resolved_resume = start.command.verb == "resume" && owner_resolved_failure(&start);
    if !exact_creation
        || !pending_start && !owner_resolved_resume
        || stop.command.verb != "stop"
        || stop.target != Some(agent_num)
        || stop.command.generation != Some(agent.generation)
        || stop.expected_turn_id.is_some()
        || !can_settle_workspace_stop(workspace, &stop, true)
    {
        return Ok(());
    }
    if let Some(linked) = load_linked_command(tx, &start.command.id)?
        && !matches!(
            linked.state,
            CommandState::Accepted
                | CommandState::Queued
                | CommandState::Rejected
                | CommandState::Cancelled
        )
    {
        return Ok(());
    }
    let marker = workspace_cancel_marker(workspace, stop_id, &WorkspaceCancelOutcome::Stopped)?;
    settle_workspace_cancel_tx(
        tx,
        workspace,
        stop_id,
        &WorkspaceCancelOutcome::Stopped,
        marker,
        now,
        events,
    )?;
    Ok(())
}

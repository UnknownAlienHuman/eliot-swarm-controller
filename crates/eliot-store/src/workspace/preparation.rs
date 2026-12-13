use super::*;
use crate::lifecycle::cancel_unstarted_resume_input_tx;
use eliot_core::is_start_verb;

pub(crate) fn require_absolute_workspace_path(path: &str) -> Result<()> {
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

fn validate_setup_file(file: &FrozenSetupFile) -> Result<()> {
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
pub(super) fn finalize_generated_naming(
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

pub(crate) fn validate_workspace_input(input: &WorkspacePreparationInput) -> Result<()> {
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

pub(crate) fn managed_path_contains(root: &str, candidate: &str) -> bool {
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

pub(crate) fn workspace_paths_overlap(first: &str, second: &str) -> bool {
    managed_path_contains(first, second) || managed_path_contains(second, first)
}

pub(crate) fn overlaps_task_workspace(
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

pub(crate) fn require_no_task_workspace(connection: &Connection, path: &str) -> Result<()> {
    if overlaps_task_workspace(connection, path, None)? {
        return Err(Error::new(
            ErrorCode::Busy,
            "Workspace overlaps a retained Task worktree",
        ));
    }
    Ok(())
}

pub(crate) fn require_managed_path_ready(connection: &Connection, path: &str) -> Result<()> {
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

pub(crate) fn launch_snapshot_with_native_store(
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

pub(crate) fn gate_workspace_start(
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

pub(super) fn require_workspace_sources_ready_for(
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

fn cancel_workspace_input(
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

pub(crate) fn settle_preparation_command(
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

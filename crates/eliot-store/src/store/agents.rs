use super::*;

pub(crate) struct InsertObservedChildArgs<'a> {
    pub(crate) project: &'a str,
    pub(crate) harness: &'a str,
    pub(crate) profile: &'a str,
    pub(crate) profile_snapshot: &'a str,
    pub(crate) native_scope: &'a str,
    pub(crate) native_ref: &'a str,
    pub(crate) parent: i64,
    pub(crate) root: i64,
    pub(crate) depth: i64,
    pub(crate) created_at: i64,
    pub(crate) chat: bool,
    pub(crate) project_scope: Option<&'a str>,
}
pub(crate) struct ResumeGenerationArgs<'a> {
    pub(crate) generation: i64,
    pub(crate) token: &'a str,
    pub(crate) updated_at: i64,
    pub(crate) id: i64,
    pub(crate) previous_generation: i64,
    pub(crate) native_scope: &'a str,
    pub(crate) native_ref: &'a str,
    pub(crate) clear_native: bool,
}
pub(crate) struct CreateAgentArgs<'a> {
    pub(crate) attempt: Option<&'a str>,
    pub(crate) project: &'a str,
    pub(crate) harness: &'a str,
    pub(crate) profile: &'a str,
    pub(crate) profile_snapshot: &'a str,
    pub(crate) workspace: &'a str,
    pub(crate) parent: Option<i64>,
    pub(crate) depth: i64,
    pub(crate) control: &'a str,
    pub(crate) profile_inherited: i64,
    pub(crate) created_at: i64,
    pub(crate) project_scope: Option<&'a str>,
    pub(crate) policy_applied: bool,
    pub(crate) policy_opt_out_reason: Option<&'a str>,
}

pub(crate) fn assign_worktree_path(
    c: &Connection,
    workspace: &str,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET workspace = ?1 WHERE id = ?2",
        params![workspace, id],
    )
}
pub(crate) fn set_initial_workspace_state(
    c: &Connection,
    state: &str,
    updated_at: i64,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents SET state = ?1, updated_at = ?2 WHERE id = ?3 AND generation = 0 AND state = 'created'", params![state, updated_at, id])
}
pub(crate) fn move_agent_tree_node(
    c: &Connection,
    id: i64,
    parent: Option<i64>,
    root: i64,
    depth: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET parent = ?2, root = ?3, depth = ?4 WHERE id = ?1",
        params![id, parent, root, depth],
    )
}
pub(crate) fn unarchive_observer(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET archived = 0, updated_at = ?1
             WHERE id = ?2 AND generation = ?3 AND archived = 1",
        params![updated_at, id, generation],
    )
}
pub(crate) fn advance_observer_generation(
    c: &Connection,
    generation: i64,
    updated_at: i64,
    id: i64,
    previous_generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET generation = ?1, state = 'unknown', token = NULL, updated_at = ?2
        WHERE id = ?3 AND generation = ?4 AND observe_only = 1",
        params![generation, updated_at, id, previous_generation],
    )
}
pub(crate) fn mark_observer_unknown(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents SET state = 'unknown', updated_at = ?1 WHERE id = ?2 AND generation = ?3 AND observe_only = 1", params![updated_at, id, generation])
}
pub(crate) fn clear_native_wake_interruption(
    c: &Connection,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET native_wake_interrupted_generation = NULL
             WHERE id = ?1 AND native_wake_interrupted_generation = ?2",
        params![id, generation],
    )
}
pub(crate) fn insert_observed_child(
    c: &Connection,
    a: InsertObservedChildArgs<'_>,
) -> rusqlite::Result<usize> {
    c.execute(
        "INSERT INTO agents(generation, project, harness, profile, profile_snapshot,
                 native_scope, native_ref, state, origin, observe_only, token,
                 parent, root, depth, control, created_at, updated_at, chat, project_scope)
             VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, 'unknown', 'native', 1, NULL,
                 ?7, ?8, ?9, 'self', ?10, ?10, ?11, ?12)",
        params![
            a.project,
            a.harness,
            a.profile,
            a.profile_snapshot,
            a.native_scope,
            a.native_ref,
            a.parent,
            a.root,
            a.depth,
            a.created_at,
            a.chat,
            a.project_scope
        ],
    )
}
pub(crate) fn stop_observed_child(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET state = 'stopped', active_turn = NULL, pending = '[]', updated_at = ?1
             WHERE id = ?2 AND generation = ?3 AND state = 'unknown'",
        params![updated_at, id, generation],
    )
}
pub(crate) fn clear_custody_namespace(
    c: &Connection,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET custody_namespace=NULL WHERE id=?1 AND generation=?2",
        params![id, generation],
    )
}
pub(crate) fn stop_idle_native(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents AS a SET state = 'stopped', updated_at = ?1
         WHERE a.id = ?2 AND a.generation = ?3 AND a.state = 'idle' AND a.observe_only = 0
           AND TRIM(a.native_scope) <> '' AND TRIM(a.native_ref) <> ''
           AND a.active_turn IS NULL AND a.pending = '[]'
           AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.agent = a.id
               AND t.generation = a.generation AND t.state = 'running')
           AND NOT EXISTS (SELECT 1 FROM pending_requests r WHERE r.agent = a.id
               AND r.generation = a.generation AND r.state = 'pending')
           AND NOT EXISTS (SELECT 1 FROM commands c WHERE c.target=a.id AND c.generation=a.generation
             AND (c.state = 'dispatched' OR (c.state IN ('accepted','queued')
               AND NOT EXISTS (SELECT 1 FROM restart_deferred_sends d WHERE d.command_id=c.id))))", params![updated_at, id, generation])
}
pub(crate) fn mark_lost(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET state = 'lost', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![updated_at, id, generation],
    )
}
pub(crate) fn mark_failed(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET state = 'failed', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![updated_at, id, generation],
    )
}
pub(crate) fn mark_stopped(
    c: &Connection,
    updated_at: i64,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET state = 'stopped', active_turn = NULL, pending = '[]',
                           token = NULL, updated_at = ?1
         WHERE id = ?2 AND generation = ?3",
        params![updated_at, id, generation],
    )
}
pub(crate) fn record_command_stop_seq(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    seq: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE agents SET command_stop_seq=?3 WHERE id=?1 AND generation=?2",
        params![agent, generation, seq],
    )
}
pub(crate) fn start_first_generation(
    c: &Connection,
    token: &str,
    updated_at: i64,
    profile_snapshot: Option<&str>,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents SET generation = 1, state = 'starting', token = ?1,
                                 updated_at = ?2,
                                 custody_namespace = (SELECT namespace FROM custody_binding WHERE singleton = 1),
                                 profile_snapshot = COALESCE(?3, profile_snapshot)
             WHERE id = ?4 AND generation = 0 AND state = 'created'", params![token, updated_at, profile_snapshot, id])
}
pub(crate) fn resume_generation(
    c: &Connection,
    a: ResumeGenerationArgs<'_>,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents
         SET generation = ?1, state = 'starting', active_turn = NULL,
             pending = '[]', token = ?2, updated_at = ?3,
             native_scope = CASE WHEN ?8 THEN NULL ELSE native_scope END,
             native_ref = CASE WHEN ?8 THEN NULL ELSE native_ref END,
             custody_namespace = (SELECT namespace FROM custody_binding WHERE singleton = 1)
         WHERE id = ?4 AND generation = ?5
           AND state IN ('stopped', 'failed', 'lost')
           AND active_turn IS NULL AND native_scope = ?6 AND native_ref = ?7",
        params![
            a.generation,
            a.token,
            a.updated_at,
            a.id,
            a.previous_generation,
            a.native_scope,
            a.native_ref,
            a.clear_native,
        ],
    )
}
pub(crate) fn record_native_wake_interruption(
    c: &Connection,
    generation: i64,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET native_wake_interrupted_generation = ?1 WHERE id = ?2",
        params![generation, id],
    )
}
pub(crate) fn set_legacy_routing_account(
    c: &Connection,
    account: &str,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET routing_account = ?1 WHERE id = ?2",
        params![account, id],
    )
}
pub(crate) fn set_accepted_routing_account(
    c: &Connection,
    account: &str,
    binding: &str,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET routing_account = ?1,
             profile_snapshot = json_set(profile_snapshot, '$.accepted_route_binding', json(?2))
         WHERE id = ?3",
        params![account, binding, id],
    )
}
pub(crate) fn reserve_capacity_generation(
    c: &Connection,
    generation: i64,
    id: i64,
    expected: Option<i64>,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET capacity_generation = ?1
             WHERE id = ?2 AND capacity_generation IS ?3",
        params![generation, id, expected],
    )
}
pub(crate) fn release_capacity_generation(
    c: &Connection,
    id: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET capacity_generation = NULL
         WHERE id = ?1 AND capacity_generation = ?2",
        params![id, generation],
    )
}
pub(crate) fn set_archived(
    c: &Connection,
    archived: bool,
    updated_at: i64,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET archived=?1,updated_at=?2 WHERE id=?3",
        params![archived, updated_at, id],
    )
}
pub(crate) fn clear_deleted_agent_links(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET parent=NULL,root=NULL WHERE id IN (SELECT id FROM deleted_agents)",
        [],
    )
}
pub(crate) fn delete_selected_agents(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "DELETE FROM agents WHERE id IN (SELECT id FROM deleted_agents)",
        [],
    )
}
pub(crate) fn create_agent(c: &Connection, a: CreateAgentArgs<'_>) -> rusqlite::Result<usize> {
    c.execute("INSERT INTO agents(generation, project, harness, profile,
                                profile_snapshot, workspace, state,
                                parent, depth, control, profile_inherited,
                                created_at, updated_at, project_scope, policy_applied, policy_opt_out_reason,attempt_id,task_id,task_role)
             VALUES (0, ?1, ?2, ?3, ?4, ?5, 'created', ?6, ?7, ?8, ?9, ?10, ?10, ?11, ?12, ?13,?14,
                (SELECT task_id FROM task_attempts WHERE attempt_id=?14),
                (SELECT role FROM task_attempts WHERE attempt_id=?14))", params![a.project, a.harness, a.profile, a.profile_snapshot, a.workspace, a.parent, a.depth, a.control, a.profile_inherited, a.created_at, a.project_scope, a.policy_applied, a.policy_opt_out_reason,a.attempt])
}
pub(crate) fn inherit_chat(c: &Connection, id: i64) -> rusqlite::Result<usize> {
    c.execute("UPDATE agents SET chat=1 WHERE id=?1", params![id])
}
pub(crate) fn set_private_chat_workspace(
    c: &Connection,
    workspace: &str,
    id: i64,
) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET chat=1,workspace=?1 WHERE id=?2",
        params![workspace, id],
    )
}
pub(crate) fn set_profile_choice(c: &Connection, choice: &str, id: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET profile_choice=?1 WHERE id=?2",
        params![choice, id],
    )
}
pub(crate) fn set_root(c: &Connection, root: i64, id: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE agents SET root = ?1 WHERE id = ?2",
        params![root, id],
    )
}

/// Candidate `c` is an admitted launch or user SEND, including an explicit
/// Resume's linked input and a handoff brief: the brief is the successor's
/// first Owner task text when its launch carries none. Use the same predicate
/// for admission and backfill. The trim set is Unicode White_Space, matching
/// Rust's command validation.
pub(crate) const FIRST_OWNER_MESSAGE_PREDICATE: &str = "
    c.principal = 'owner'
    AND c.state <> 'rejected'
    AND json_extract(c.cause, '$.rule') IS NULL
    AND c.verb IN ('launch', 'send')
    AND json_type(c.args, '$.text') = 'text'
    AND trim(json_extract(c.args, '$.text'),
             char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,
                  8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)) <> ''
    AND (c.verb = 'launch'
         OR c.verb = 'send' AND json_type(c.args, '$.notice_kind') IS NULL
         AND (c.parent_command IS NULL OR c.link_kind = 'selector'
              OR c.link_kind = 'handoff' AND EXISTS (
                  SELECT 1 FROM commands p WHERE p.id = c.parent_command
                    AND p.verb = 'handoff')
              OR c.link_kind = 'send' AND EXISTS (
                  SELECT 1 FROM commands p WHERE p.id = c.parent_command
                    AND p.verb = 'resume'
                    AND json_type(p.args, '$.continue_from_stop') IS NULL
                    AND NOT EXISTS (SELECT 1 FROM restart_resume_intents r
                                    WHERE r.command_id = p.id))))
";

/// Pin the first Owner input once its command and links have been admitted.
pub(crate) fn pin_first_owner_message_tx(tx: &Transaction<'_>, command: &str) -> Result<()> {
    db!(tx.execute(
        &format!(
            "UPDATE agents SET first_owner_command = ?1 FROM commands c
             WHERE c.id = ?1 AND agents.id = c.target
               AND first_owner_command IS NULL AND (parent IS NULL OR chat = 1)
               AND {FIRST_OWNER_MESSAGE_PREDICATE}"
        ),
        [command],
    ));
    Ok(())
}

/// Freeze the Owner-rules snapshot of `generation` inside the transaction
/// that commits that generation, so the column always describes the Agent's
/// current generation. An unchanged digest keeps the stored receipt, delivery
/// state and input binding; a changed digest stores the pending view, and
/// `None` clears the slot.
pub(crate) fn freeze_generation_owner_rules_tx(
    tx: &rusqlite::Transaction<'_>,
    agent_num: i64,
    generation: i64,
    snapshot: Option<&OwnerRulesSnapshot>,
) -> Result<()> {
    let retained = load_agent_record(tx, agent_num)?
        .filter(|record| record.generation == generation)
        .ok_or_else(|| sql_error!(rusqlite::Error::QueryReturnedNoRows))?
        .owner_rules_delivery;
    let retained = retained
        .as_deref()
        .map(decode_owner_rules_delivery)
        .transpose()?;
    let frozen = match (retained, snapshot) {
        (None, None) => return Ok(()),
        (Some(mut stored), Some(snapshot)) if stored.view.digest == snapshot.view.digest => {
            if stored.view.method != snapshot.view.method
                || stored.view.status == OwnerRulesDeliveryStatus::Delivered
                || stored.first_input.is_some()
                || snapshot.first_input.is_none()
            {
                return Ok(());
            }
            stored.first_input.clone_from(&snapshot.first_input);
            Some(stored)
        }
        (_, snapshot) => snapshot.map(|snapshot| StoredOwnerRulesDelivery {
            view: snapshot.view.clone(),
            input_command_id: None,
            first_input: snapshot.first_input.clone(),
        }),
    };
    let encoded = frozen.as_ref().map(encode_json).transpose()?;
    let changed = db!(tx.execute(
        "UPDATE agents SET owner_rules_delivery = ?1 WHERE id = ?2 AND generation = ?3",
        params![encoded, agent_num, generation],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Agent generation changed before its owner rules were frozen",
        ));
    }
    Ok(())
}

fn decode_owner_rules_delivery(value: &str) -> Result<StoredOwnerRulesDelivery> {
    let stored: StoredOwnerRulesDelivery = serde_json::from_str(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "stored owner rules delivery is invalid",
        )
    })?;
    stored.view.validate()?;
    if let Some(text) = stored.first_input.as_deref() {
        validate_frozen_owner_rules(&stored.view, text)?;
    }
    Ok(stored)
}

fn validate_frozen_owner_rules(view: &OwnerRulesDeliveryView, text: &str) -> Result<()> {
    if view.method != core::api::OwnerRulesDeliveryMethod::FirstInput
        || text.len() > core::api::MAX_OWNER_RULES_BYTES
        || core::api::sha256_hex(text.as_bytes()) != view.digest
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "frozen owner rules do not match their receipt",
        ));
    }
    Ok(())
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct StoredOwnerRulesDelivery {
    pub(crate) view: OwnerRulesDeliveryView,
    input_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_input: Option<String>,
}

/// Private admission material: only the public receipt is projected to clients.
#[derive(Clone)]
pub struct OwnerRulesSnapshot {
    view: OwnerRulesDeliveryView,
    first_input: Option<String>,
}

impl OwnerRulesSnapshot {
    pub fn new(view: OwnerRulesDeliveryView, first_input: Option<String>) -> Result<Self> {
        view.validate()?;
        if let Some(text) = first_input.as_deref() {
            validate_frozen_owner_rules(&view, text)?;
        }
        Ok(Self { view, first_input })
    }

    pub fn view(&self) -> &OwnerRulesDeliveryView {
        &self.view
    }

    pub fn first_input(&self) -> Option<&str> {
        self.first_input.as_deref()
    }
}

impl Store {
    pub fn get_agent_instruction_delivery(
        &self,
        id: &str,
    ) -> Result<Option<InstructionDeliveryView>> {
        self.ensure_committed_reads()?;
        let agent_num = parse_agent_id(id)?;
        load_agent_record(&self.connection, agent_num)?
            .and_then(|record| record.instruction_delivery)
            .map(|value| {
                serde_json::from_str(&value).map_err(|error| {
                    Error::new(
                        ErrorCode::Internal,
                        format!("invalid stored instruction delivery: {error}"),
                    )
                })
            })
            .transpose()
    }

    /// Project only the public receipt; never decode private input bytes here.
    pub fn get_agent_owner_rules_delivery(
        &self,
        id: &str,
    ) -> Result<Option<OwnerRulesDeliveryView>> {
        self.ensure_committed_reads()?;
        #[derive(serde::Deserialize)]
        struct Receipt {
            view: Option<OwnerRulesDeliveryView>,
        }
        let view = load_agent_record(&self.connection, parse_agent_id(id)?)?
            .and_then(|record| record.owner_rules_delivery)
            .as_deref()
            .map(decode_typed_json::<Receipt>)
            .transpose()?
            .and_then(|receipt| receipt.view);
        if let Some(view) = &view {
            view.validate()?;
        }
        Ok(view)
    }

    /// Daemon-only input budgeting. Never use this private snapshot for a DTO.
    pub fn get_agent_owner_rules_input(
        &self,
        id: &str,
        generation: Option<i64>,
    ) -> Result<Option<OwnerRulesSnapshot>> {
        self.ensure_committed_reads()?;
        Ok(
            read_owner_rules_delivery_on(&self.connection, parse_agent_id(id)?, generation)?.map(
                |stored| OwnerRulesSnapshot {
                    view: stored.view,
                    first_input: stored.first_input,
                },
            ),
        )
    }

    /// Freeze delivery metadata even when a launch has no applicable linked input.
    /// A refusal can retain a diagnostic receipt without authorizing native start.
    pub fn record_launch_owner_rules_delivery(
        &mut self,
        command_id: &str,
        view: &OwnerRulesDeliveryView,
    ) -> Result<bool> {
        view.validate()?;
        self.ensure_writer_healthy()?;
        let stored = StoredOwnerRulesDelivery {
            view: view.clone(),
            input_command_id: None,
            first_input: None,
        };
        let result = self
            .connection
            .execute(
                "UPDATE agents SET owner_rules_delivery = ?1 FROM commands c
             WHERE agents.generation = 0 AND owner_rules_delivery IS NULL
               AND agents.id = c.target AND c.id = ?2 AND c.verb = 'launch'
               AND (?3 OR c.state IN ('accepted','queued'))",
                params![
                    encode_json(&stored)?,
                    command_id,
                    view.status == OwnerRulesDeliveryStatus::NotDelivered,
                ],
            )
            .map_err(sql_error!());
        self.fault_on_persistence_error(&result);
        Ok(result? == 1)
    }

    /// Retain the instruction facts and optional automatic primary source before
    /// the launch dispatch can perform native I/O. Replays keep the first capture.
    pub fn record_launch_instruction_delivery(
        &mut self,
        command_id: &str,
        facts: &InstructionDeliveryView,
        expected_text: Option<&str>,
        delivered_text: Option<&str>,
        now: i64,
    ) -> Result<bool> {
        facts.validate()?;
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let Some(launch) = load_command(&tx, command_id)? else {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    "launch command was not found",
                ));
            };
            if launch.verb != "launch"
                || !matches!(launch.state, CommandState::Accepted | CommandState::Queued)
            {
                return Ok(false);
            }
            let target = launch.target.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "launch command has no Agent")
            })?;
            let agent_num = parse_agent_id(target)?;
            let Some(agent) = load_agent_record(&tx, agent_num)? else {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    "launch Agent was not found",
                ));
            };
            if agent.generation != 0 || agent.chat || agent.instruction_delivery.is_some() {
                return Ok(false);
            }
            if facts.source_workspace.as_deref() != agent.workspace.as_deref() {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "instruction workspace changed before launch facts were committed",
                ));
            }

            if let Some(delivered_text) = delivered_text {
                let expected_text = expected_text.ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "instruction delivery has no linked input text",
                    )
                })?;
                let mut linked = load_linked_command(&tx, command_id)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::BadState,
                        "launch input disappeared before instruction delivery",
                    )
                })?;
                if !matches!(linked.state, CommandState::Accepted | CommandState::Queued)
                    || launch.args.get("text").and_then(Value::as_str) != Some(expected_text)
                    || linked.args.get("text").and_then(Value::as_str) != Some(expected_text)
                {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "retained launch and linked input do not share the expected text",
                    ));
                }
                linked.args["text"] = Value::String(delivered_text.to_owned());
                let linked_args = encode_json(&linked.args)?;
                // The frozen launch request and both mutation digests still
                // bind the caller's original request. Only the internal
                // first input gains the automatic source before dispatch.
                let changed = tx
                    .execute(
                        UPDATE_LINKED_INPUT_SQL,
                        params![linked_args, now, linked.id],
                    )
                    .map_err(sql_error!())?;
                if changed != 1 {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "launch input settled before instruction delivery committed",
                    ));
                }
            }
            let encoded = encode_json(facts)?;
            let changed = tx
                .execute(
                    "UPDATE agents SET instruction_delivery = ?1
                     WHERE id = ?2 AND generation = 0 AND instruction_delivery IS NULL",
                    params![encoded, agent_num],
                )
                .map_err(sql_error!())?;
            if changed != 1 {
                return Ok(false);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(true)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

impl Store {
    /// Fence adoption before the external stop. A crash before recover_on_restart
    /// leaves the same generation and recorded custody, but no attachment token.
    pub fn fence_refused_runtime(
        &mut self,
        agent: &str,
        generation: i64,
        namespace: &str,
    ) -> Result<bool> {
        self.ensure_writer_healthy()?;
        let changed = self
            .connection
            .execute(
                "UPDATE agents SET token = NULL WHERE id = ?1 AND generation = ?2
             AND observe_only = 0 AND custody_namespace = ?3 AND capacity_generation = generation",
                params![parse_agent_id(agent)?, generation, namespace],
            )
            .map_err(sql_error!())?;
        Ok(changed == 1)
    }

    pub fn dispatched_send(&self, agent: &Agent) -> Result<Option<String>> {
        let num = parse_agent_id(&agent.id)?;
        self.connection
            .query_row(
                "SELECT id FROM commands WHERE target=?1 AND generation=?2
                 AND verb='send' AND state='dispatched' AND turn_id IS NULL",
                params![num, agent.generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// Keep only the live generations whose authenticated Runtime readback
    /// still matches the committed start and process identities. Settle the
    /// other generations through the existing restart recovery path.
    pub fn recover_on_restart(
        &mut self,
        runtime_readbacks: &[AgentRuntimeReadback],
        sessions: &[RestartSession],
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.recover_on_restart_inner(runtime_readbacks, sessions, now);
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn matches_agent_runtime_start(
        &self,
        agent: &str,
        generation: i64,
        start_op_id: &str,
        process: &ProcessIdentity,
        native_session: (&str, &str),
    ) -> Result<bool> {
        matches_agent_runtime_start(
            &self.connection,
            (parse_agent_id(agent)?, generation),
            start_op_id,
            process,
            native_session,
        )
    }

    pub fn sync_runtime_custody_wait(
        &mut self,
        scope: &eliot_core::ExecutionScope,
        wait: Option<&eliot_core::api::OwnerWait>,
        now: i64,
    ) -> Result<()> {
        scope.validate()?;
        self.task_write(|tx| match scope {
            eliot_core::ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => coordination::sync_owner_wait_tx(
                tx,
                &format!("runtime-adoption:agent:{agent_id}:{generation}"),
                wait,
                now,
            ),
            eliot_core::ExecutionScope::TaskAttempt { attempt_id, .. } => {
                crate::tasks::sync_task_notice_tx(
                    tx,
                    &format!("task-custody:{attempt_id}"),
                    wait,
                    now,
                )
            }
        })
    }

    fn recover_on_restart_inner(
        &mut self,
        runtime_readbacks: &[AgentRuntimeReadback],
        sessions: &[RestartSession],
        now: i64,
    ) -> Result<Vec<Event>> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        crate::task_attempts::close_terminal_analysis_tx(&tx)?;
        restart_queue::close_resolved_update_stop_waits_tx(&tx, None, now)?;
        let mut adopted = BTreeMap::new();
        let mut refusals = BTreeMap::new();
        for readback in runtime_readbacks {
            let Ok(agent) = parse_agent_id(&readback.agent) else {
                continue;
            };
            let key = (agent, readback.generation);
            let refusal = match &readback.outcome {
                RuntimeReadback::Refused(reason) => Some(*reason),
                RuntimeReadback::Verified {
                    start_op_id,
                    process,
                    native_scope,
                    native_ref,
                } => {
                    if matches_agent_runtime_start(
                        &tx,
                        key,
                        start_op_id,
                        process,
                        (native_scope, native_ref),
                    )? {
                        adopted.insert(key, start_op_id);
                        None
                    } else {
                        Some(
                            "The authenticated Runtime does not match the committed start, native session, or process identity",
                        )
                    }
                }
            };
            if let Some(reason) = refusal {
                refusals.insert(key, reason);
            }
        }
        adopted.retain(|key, _| !refusals.contains_key(key));
        let agent_ids = encode_json(&adopted.keys().map(|(agent, _)| agent).collect::<Vec<_>>())?;
        db!(tx.execute(
            "UPDATE agents SET token = NULL WHERE token IS NOT NULL
               AND id NOT IN (SELECT value FROM json_each(?1))",
            [&agent_ids],
        ));
        // A native child that ended with its parent stays ended.
        db!(tx.execute("UPDATE agents SET state = 'unknown', active_turn = NULL, pending = '[]', updated_at = ?1 WHERE observe_only = 1 AND state NOT IN ('stopped', 'failed', 'lost')", [now]));
        db!(source_state::stale_observe_only_at_restart(&tx, now));
        let adopted_process_owners = adopted
            .keys()
            .map(|(agent, generation)| format!("agent:a{agent}#{generation}"))
            .collect::<Vec<_>>();
        processes::mark_unadopted_processes_unknown(&tx, now, &adopted_process_owners)?;
        db!(source_state::stale_native_at_restart(&tx, now, &agent_ids));
        let mut events = Vec::new();
        let mut live_sends = HashSet::new();
        for session in sessions {
            let (agent, command_id, turn_id, outcome, final_text) = match session {
                RestartSession::LiveSend(id) => {
                    live_sends.insert(id);
                    continue;
                }
                RestartSession::MissingSend(id) => {
                    // The live reader can have committed turn.started since the snapshot.
                    let Some((num, generation)) = db!(tx.query_row(
                        "UPDATE commands SET state='queued', updated_at=?2
                        WHERE id=?1 AND state='dispatched' AND turn_id IS NULL RETURNING target,generation",
                        params![id, now], |row| Ok((row.get(0)?, row.get(1)?))
                    ).optional()) else {
                        continue;
                    };
                    db!(tx.execute(
                        "INSERT INTO restart_deferred_sends
                            (command_id,restart_id,native_scope,native_ref,sealed)
                            SELECT ?1,'daemon_restart',native_scope,native_ref,1 FROM agents WHERE id=?2",
                        params![id, num]
                    ));
                    events.push(insert_daemon_command_event(
                        &tx,
                        now,
                        "command.queued",
                        Some(num),
                        Some(generation),
                        id,
                        json!({"command_id":id,"reason":"missing_from_session"}),
                    )?);
                    continue;
                }
                RestartSession::Turn {
                    agent,
                    command_id,
                    turn_id,
                    outcome,
                    final_text,
                } => (agent, command_id, turn_id, outcome, final_text),
            };
            let Some(mut agent) = load_agent_by_num(&tx, parse_agent_id(agent)?)? else {
                continue;
            };
            let mut data = json!({"turn_id":turn_id});
            if let Some(id) = command_id {
                data["command_id"] = json!(id);
            }
            if agent.active_turn.is_none() {
                let start = NativeEvent {
                    kind: "turn.started".into(),
                    native_id: turn_id.clone(),
                    data: data.clone(),
                    ts: None,
                };
                turn_recovery::apply_session_event(&tx, &agent, &start, now, &mut events)?;
                agent.state = AgentState::Busy;
                agent.active_turn = Some(turn_id.clone());
            }
            data["outcome"] = json!(outcome);
            data["status"] = json!(outcome.terminal_status());
            data["final_text"] = json!(final_text);
            core::limits::bound_terminal_text(&mut data, MAX_EVENT_BYTES);
            let end = NativeEvent {
                kind: "turn.completed".into(),
                native_id: turn_id.clone(),
                data,
                ts: None,
            };
            turn_recovery::apply_session_event(&tx, &agent, &end, now, &mut events)?;
        }
        // Match commands_unsettled_created instead of sorting the command history.
        let mut dispatched_statement = tx
            .prepare(&format!(
                "SELECT id, target, generation, verb, outcome FROM commands
                 WHERE state IN ('accepted','queued','dispatched')
                   AND state = 'dispatched' AND NOT ({RECOVER_DISPATCHED_USER_EVENT_FILTER})
                 ORDER BY created_at, rowid"
            ))
            .map_err(sql_error!())?;
        let dispatched_rows = dispatched_statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ))
            })
            .map_err(sql_error!())?;
        let mut dispatched_commands = Vec::new();
        for row in dispatched_rows {
            dispatched_commands.push(row.map_err(sql_error!())?);
        }
        drop(dispatched_statement);

        restart_queue::recover_unsealed(&tx, now, &mut events)?;
        recover_workspaces(&tx, now, &mut events)?;
        let adopted_producers = adopted.keys().copied().collect::<Vec<_>>();
        Self::recover_lost_native_children_tx(&tx, &adopted_producers, now, &mut events)?;
        for (command_id, target, generation, verb, encoded_outcome) in dispatched_commands {
            if live_sends.contains(&command_id)
                && target
                    .zip(generation)
                    .is_some_and(|key| adopted.contains_key(&key))
            {
                continue;
            }
            let previous_outcome = encoded_outcome.as_deref().map(decode_json).transpose()?;
            let outcome = if verb == "switch" {
                let mut value = previous_outcome.unwrap_or_else(|| json!({}));
                // A switch is not resumed on restart. Reject its undispatched
                // launch through ordinary settlement before the startup queues run.
                if let Some(launch) = value["launch_command"].as_str()
                    && let Some(start) = load_command(&tx, launch)?
                    && start.verb == "launch"
                    && matches!(start.state, CommandState::Accepted | CommandState::Queued)
                {
                    events.extend(
                        Self::settle_command_tx(
                            &tx,
                            launch,
                            CommandState::Rejected,
                            Some(json!({"reason":"switch_interrupted"})),
                            now,
                            false,
                        )?
                        .events,
                    );
                    value["launch_state"] = json!(CommandState::Rejected);
                }
                value["state"] = json!(CommandState::Interrupted);
                value["error"] = json!(
                    "Switch interrupted. Check the source and replacement before continuing."
                );
                value["next_action"] = json!("inspect_agents");
                value
            } else {
                json!({"reason": "daemon_restart"})
            };
            update_command_state(
                &tx,
                &command_id,
                CommandState::Interrupted,
                Some(&outcome),
                None,
                now,
            )?;
            events.push(insert_daemon_command_event(
                &tx,
                now,
                "command.interrupted",
                target,
                generation,
                &command_id,
                json!({"command_id": command_id, "reason": "daemon_restart"}),
            )?);
        }
        // A generation-0 Created Agent still has its accepted initial launch:
        // dispatch advances it to Starting and marks that launch dispatched
        // in this same transaction. Ordinary accepted-command recovery
        // handles that pre-effect case; do not classify it as lost.
        let mut statement = tx
            .prepare(
                "SELECT id, generation, state = 'idle' FROM agents
                 WHERE observe_only = 0 AND state IN ('starting', 'idle', 'busy', 'waiting') ORDER BY id",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get(2)?))
            })
            .map_err(sql_error!())?;
        let mut agents = Vec::new();
        for row in rows {
            agents.push(row.map_err(sql_error!())?);
        }
        drop(statement);

        for (agent_num, generation, idle) in agents {
            let key = (agent_num, generation);
            let wait_key = format!("runtime-adoption:agent:a{agent_num}:{generation}");
            if let Some(start) = adopted.get(&key) {
                coordination::sync_owner_wait_tx(&tx, &wait_key, None, now)?;
                // An older daemon could apply a Resume from evidence
                // without rebinding its parked inputs.
                if let Some(record) = load_command_record(&tx, start)?
                    && record.state == CommandState::Applied
                {
                    restart_queue::settle_applied_resume_tx(&tx, &record, now, &mut events)?;
                }
                events.push(insert_daemon_event(
                    &tx,
                    now,
                    "agent.runtime_adopted",
                    "agent",
                    Some(agent_num),
                    Some(generation),
                    json!({"start_op_id":start}),
                )?);
                continue;
            }
            let evidence = AgentLossEvidence {
                origin_evidence: refusals
                    .get(&key)
                    .map(|reason| format!("Runtime adoption refused. {reason}.")),
                ..AgentLossEvidence::default()
            };
            if idle
                && lifecycle::stop_exited_idle_on_restart_tx(
                    &tx,
                    agent_num,
                    generation,
                    now,
                    &mut events,
                )?
            {
                continue;
            }
            lifecycle::transition_lost_tx(
                &tx,
                agent_num,
                generation,
                now,
                core::DAEMON_RESTART_REASON,
                &evidence,
                &mut events,
            )?;
        }
        // Retained children of producer generations that ended before this
        // start (including rows written before this rule existed).
        native_children::end_native_children_with_parent_tx(&tx, None, now, &mut events)?;
        git::recover_ended_git_sources_tx(&tx, now, &mut events)?;
        // Settle only the exact pre-Git creation cancellation after restart
        // has reconciled both dispatched commands and Agent custody.
        workspace::recover_workspace_cancellations(&tx, now, &mut events)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(events)
    }
}

pub enum RestartSession {
    LiveSend(String),
    MissingSend(String),
    Turn {
        agent: String,
        command_id: Option<String>,
        turn_id: String,
        outcome: TurnOutcome,
        final_text: Option<String>,
    },
}

/// Host readback from the exact committed Runtime endpoint for a chat.
pub struct AgentRuntimeReadback {
    pub agent: String,
    pub generation: i64,
    pub outcome: RuntimeReadback,
}

pub enum RuntimeReadback {
    /// Construct after authenticating the peer and checking its OS process
    /// identity against the bound start. Store checks the durable owner.
    Verified {
        start_op_id: String,
        process: ProcessIdentity,
        native_scope: String,
        native_ref: String,
    },
    Refused(&'static str),
}

fn matches_agent_runtime_start(
    tx: &Connection,
    (agent, generation): (i64, i64),
    start_op_id: &str,
    process: &ProcessIdentity,
    (native_scope, native_ref): (&str, &str),
) -> Result<bool> {
    let Ok(start_time) = validate_process_identity(process) else {
        return Ok(false);
    };
    tx.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM agents a JOIN commands c ON c.target = a.id AND c.generation = a.generation
           JOIN processes p ON p.owner = ('agent:a' || a.id || '#' || a.generation)
           WHERE a.id = ?1 AND a.generation = ?2 AND a.capacity_generation = a.generation
             AND a.observe_only = 0 AND a.token IS NOT NULL
             AND a.state IN ('idle','busy','waiting') AND a.native_ref = ?3 AND a.native_scope = ?8
             AND c.id = ?4 AND c.verb IN ('launch','resume') AND c.state = 'applied'
             AND p.role = 'plugin' AND p.state <> 'exited'
             AND (?5 IS NULL OR p.host_boot_id = ?5)
             AND p.pid = ?6 AND p.start_time = ?7
         )",
        params![
            agent,
            generation,
            native_ref,
            start_op_id,
            (!cfg!(windows)).then_some(process.host_boot_id.as_str()),
            process.pid,
            start_time,
            native_scope
        ],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(crate) fn admit_command(
    tx: &Transaction<'_>,
    command: &CommandInsert<'_>,
    event_data: Value,
) -> Result<Event> {
    if event_data.get("command_id").and_then(Value::as_str) != Some(command.id) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "command admission event does not match its command row",
        ));
    }
    let mut cause = ordinary_command_cause(command.id);
    if command.verb == "send" && command.args["notice_kind"] == "mail" {
        // A trigger must not react to the turn its own mail starts.
        let mut paths = db!(tx.prepare_cached(
            "SELECT DISTINCT p.value FROM events e
             JOIN messages m ON m.delivery_id=json_extract(e.data,'$.delivery_id')
             JOIN json_each(e.cause,'$.trigger_path') p
             WHERE e.kind='mail.delivered' AND e.agent=?1
               AND m.read_at IS NULL AND e.cause IS NOT NULL ORDER BY e.seq,p.key"
        ));
        cause.trigger_path = db!(db!(paths.query_map([command.target], |row| row.get(0)))
            .collect::<rusqlite::Result<Vec<_>>>());
    }
    insert_command(tx, command, &cause)?;
    if matches!(command.verb, "send" | "resume" | "steer" | "inject") {
        db!(tx.execute(
            "UPDATE agents SET archived=0,updated_at=?1 WHERE id=?2 AND archived=1",
            params![command.created_at, command.target]
        ));
    }
    insert_daemon_event_input(
        tx,
        DaemonEventInput::new(
            command.created_at,
            &format!("command.{}", command.state.as_str()),
            "command",
            command.target,
            command.generation,
            event_data,
        )
        .with_cause(cause),
    )
}

pub(crate) fn read_owner_rules_delivery_on(
    connection: &Connection,
    agent_num: i64,
    generation: Option<i64>,
) -> Result<Option<StoredOwnerRulesDelivery>> {
    let encoded = load_agent_record(connection, agent_num)?
        .filter(|record| generation.is_none_or(|generation| record.generation == generation))
        .and_then(|record| record.owner_rules_delivery);
    encoded
        .as_deref()
        .map(decode_owner_rules_delivery)
        .transpose()
}

/// Called after the generation and input-order gates pass.
/// Commit the offer with the native dispatch decision so a waiting SEND cannot
/// reserve the rules or inherit a preparation made for an earlier delivery.
pub(crate) fn bind_send_owner_rules_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    command: &mut Command,
    render: &dispatch::RenderOwnerRules<'_>,
    now: i64,
) -> Result<()> {
    let mut retained = read_owner_rules_delivery_on(tx, agent_num, None)?;
    if let Some(stored) = &retained
        && stored.view.status == OwnerRulesDeliveryStatus::Offered
    {
        if stored.input_command_id.as_deref() == Some(&command.id) {
            return Ok(());
        }
        // Older daemons could reserve the rules before checking SEND order.
        // The eligible SEND can replace such a reservation before native I/O.
        let previous = stored
            .input_command_id
            .as_deref()
            .map(|previous| load_command(tx, previous))
            .transpose()?
            .flatten();
        if previous.is_none_or(|previous| {
            matches!(
                previous.state,
                CommandState::Dispatched | CommandState::Applied
            )
        }) {
            return Err(Error::new(
                ErrorCode::OwnerRulesUnavailable,
                "send could not bind the retained owner rules to this input",
            ));
        }
    }
    let mut args_changed = command.args.get(SEND_SOURCE_BASE_BYTES_ARG).is_some();
    if args_changed {
        let input = input_before_owner_rules(command).ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "invalid retained Owner-rules input",
            )
        })?;
        command.args["text"] = json!(input);
        if let Some(args) = command.args.as_object_mut() {
            args.remove(SEND_SOURCE_BASE_BYTES_ARG);
        }
    }
    if let Some(stored) = &mut retained
        && !matches!(
            stored.view.status,
            OwnerRulesDeliveryStatus::Delivered | OwnerRulesDeliveryStatus::Unknown
        )
    {
        if stored.view.method == core::api::OwnerRulesDeliveryMethod::FirstInput {
            let text = core::CommandText::required(&command.args)?.text;
            let prepared = render(&stored.view, stored.first_input.as_deref(), text)?;
            if prepared.len() > MAX_TEXT_BYTES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    "owner rules exceed the input byte budget",
                ));
            }
            command.args[SEND_SOURCE_BASE_BYTES_ARG] = json!(text.len());
            command.args["text"] = json!(prepared);
            args_changed = true;
        }
        stored.view.status = OwnerRulesDeliveryStatus::Offered;
        stored.view.delivered = false;
        stored.input_command_id = Some(command.id.clone());
        db!(tx.execute(
            "UPDATE agents SET owner_rules_delivery = ?1 WHERE id = ?2",
            params![encode_json(stored)?, agent_num],
        ));
    }
    if args_changed {
        db!(tx.execute(
            UPDATE_SEND_ARGS_SQL,
            params![encode_json(&command.args)?, now, command.id],
        ));
    }
    Ok(())
}

pub(super) fn settle_owner_rules_failure_tx(
    tx: &Transaction<'_>,
    row: &CommandRecordRaw,
    state: CommandState,
) -> Result<()> {
    if !matches!(
        state,
        CommandState::Rejected
            | CommandState::Failed
            | CommandState::Cancelled
            | CommandState::Interrupted
    ) {
        return Ok(());
    }
    let status = OwnerRulesDeliveryStatus::NotDelivered;
    let Some(agent_num) = row.target else {
        return Ok(());
    };
    if row.verb == "send" {
        return update_owner_rules_input_status(tx, agent_num, &row.id, status);
    }
    // A definite launch failure can close an unbound receipt for this
    // generation. An uncertain start can still acquire its first input.
    if row.verb == "launch" {
        tx.execute(
            "UPDATE agents SET owner_rules_delivery =
                json_set(owner_rules_delivery, '$.view.status', json(?1))
             WHERE id = ?2 AND generation = ?3
               AND json_extract(owner_rules_delivery, '$.view.status') = 'pending'
               AND json_extract(owner_rules_delivery, '$.input_command_id') IS NULL",
            params![encode_json(&status)?, agent_num, row.generation],
        )
        .map_err(sql_error!())?;
    }
    Ok(())
}

pub(crate) fn update_owner_rules_input_status(
    tx: &Transaction<'_>,
    agent_num: i64,
    command_id: &str,
    status: OwnerRulesDeliveryStatus,
) -> Result<()> {
    let Some(mut stored) = read_owner_rules_delivery_on(tx, agent_num, None)? else {
        return Ok(());
    };
    if stored.input_command_id.as_deref() != Some(command_id) {
        return Ok(());
    }
    stored.view.status = status;
    stored.view.delivered = status == OwnerRulesDeliveryStatus::Delivered;
    if stored.view.delivered {
        // This transition runs only with exact native SEND acceptance. The
        // rendered input is retained in its original command, not re-rendered.
        stored.first_input = None;
    }
    stored.view.validate()?;
    tx.execute(
        "UPDATE agents SET owner_rules_delivery = ?1 WHERE id = ?2",
        params![encode_json(&stored)?, agent_num],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(crate) fn update_agent_projection(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    observer::require_controlled(agent)?;
    let agent_num = parse_agent_id(&agent.id)?;
    let effective = agent.effective.as_ref().map(encode_json).transpose()?;
    let pending = encode_json(&agent.pending)?;
    if agent.pending.len() > MAX_PAGE_ENTRIES || pending.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "Agent pending request projection exceeds its bound",
        ));
    }
    let changed = tx
        .execute(
            "UPDATE agents SET generation = ?1, state = ?2, active_turn = ?3,
                               native_scope = ?4, native_ref = ?5, effective = ?6,
                               pending = ?7, updated_at = ?8,
                               token = CASE WHEN ?9 THEN NULL ELSE token END
             WHERE id = ?10",
            params![
                agent.generation,
                agent_state_name(agent.state),
                agent.active_turn,
                agent.native_scope,
                agent.native_ref,
                effective,
                pending,
                agent.updated_at,
                agent.is_terminal(),
                agent_num,
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::NotFound,
            format!("Agent {} was not found", agent.id),
        ));
    }
    Ok(())
}

pub(crate) fn fail_unstarted_launch_tx(
    tx: &Transaction<'_>,
    agent_num: i64,
    command_id: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let command = load_command_record(tx, command_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "initial launch command was not found"))?;
    if command.target != Some(agent_num)
        || command.command.verb != "launch"
        || command.command.generation != Some(0)
        || !matches!(
            command.state,
            CommandState::Rejected | CommandState::Failed | CommandState::Cancelled
        )
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "initial launch no longer has its exact pre-dispatch binding",
        ));
    }
    let agent = load_agent_record(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "initial launch Agent was not found"))?;
    let state: AgentState = parse_enum(&agent.state, "Agent state")?;
    if agent.generation != 0 || state != AgentState::Created {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "initial launch Agent changed before its pre-dispatch failure was committed",
        ));
    }

    cancel_unstarted_launch_input(tx, command_id, agent_num, now, events)?;
    let changed = tx
        .execute(
            "UPDATE agents SET state = 'failed', active_turn = NULL, pending = '[]',
                               token = NULL, updated_at = ?1
             WHERE id = ?2 AND generation = 0 AND state = 'created'",
            params![now, agent_num],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "initial launch Agent changed before failure settlement",
        ));
    }
    events.push(insert_daemon_event_for_command(
        tx,
        command_id,
        DaemonEventInput::new(
            now,
            "agent.failed",
            "agent",
            Some(agent_num),
            Some(0),
            json!({
                "agent_id": agent.id,
                "command_id": command_id,
                "reason": "launch_not_dispatched"
            }),
        ),
    )?);
    Ok(())
}

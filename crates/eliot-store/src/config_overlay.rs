use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::AgentConfigView;
use eliot_core::{
    AcceptedRouteBinding, CommandScope,
    api::{CommandSubmitRequest, CommandSubmitResponse},
};

pub(super) const TASK_CONFIGURE_METHOD: &str = "task.configure";

pub(super) fn delete_agent_tree_configs_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM agent_config WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

pub(super) struct InheritedAgentConfig<'a> {
    pub(super) agent: i64,
    pub(super) generation: i64,
    pub(super) requested_json: &'a str,
    pub(super) effective_json: &'a str,
    pub(super) command_id: &'a str,
    pub(super) created_at: i64,
}

pub(super) fn inherit_agent_config_tx(
    tx: &Transaction<'_>,
    config: InheritedAgentConfig<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO agent_config(agent, generation, revision, requested, effective, application, provenance, command_id, created_at)
             VALUES (?1, ?2, 1, ?3, ?4, 'next_turn', 'inherited_from', ?5, ?6)",
        params![
            config.agent,
            config.generation,
            config.requested_json,
            config.effective_json,
            config.command_id,
            config.created_at,
        ],
    )
}

pub(super) struct ResolvedAgentEffort<'a> {
    pub(super) agent: i64,
    pub(super) generation: i64,
    pub(super) revision: i64,
    pub(super) effort: &'a str,
}

pub(super) fn record_resolved_agent_effort_tx(
    tx: &Transaction<'_>,
    resolved: ResolvedAgentEffort<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE agent_config SET effective = json_set(effective, '$.effort', ?3)
                 WHERE agent = ?1 AND generation = ?2 AND revision = ?4",
        params![
            resolved.agent,
            resolved.generation,
            resolved.effort,
            resolved.revision,
        ],
    )
}

pub(super) fn require_settled_native_configure(
    conn: &Connection,
    agent: &Agent,
    agent_num: i64,
) -> Result<()> {
    let mut statement = db!(conn.prepare(
        "SELECT id,args FROM commands WHERE target=?1 AND generation=?2
          AND verb='configure' AND state IN ('dispatched','unknown')",
    ));
    let mut rows = db!(statement.query(params![agent_num, agent.generation]));
    while let Some(row) = db!(rows.next()) {
        let id: String = db!(row.get(0));
        let args: String = db!(row.get(1));
        if eliot_core::api::configure_uses_native_session(&agent.harness, &decode_json(&args)?) {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!(
                    "Resume waits for readback of native configure {id} on the original session"
                ),
            ));
        }
    }
    Ok(())
}

impl Store {
    pub fn task_configure_replay(
        &self,
        request: &CommandSubmitRequest,
    ) -> Result<Option<CommandSubmitResponse>> {
        self.ensure_committed_reads()?;
        let digest = canonical::digest(&request.args)?;
        super::tasks::replay(
            &self.connection,
            &request.id,
            "owner",
            TASK_CONFIGURE_METHOD,
            &digest,
        )
    }
}

/// A Store-only configure and its replay receipt commit together.
pub(super) fn apply_task_config_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    request: &CommandSubmitRequest,
    route: &AcceptedRouteBinding,
    qualified_effort: &str,
    now: i64,
) -> Result<Change<CommandSubmitResponse>> {
    let digest = canonical::digest(&request.args)?;
    validate_id_age(&request.id, now)?;
    if command_binding(tx, &request.id)?.is_some() {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Operation ID is already bound to an Agent command",
        ));
    }
    let (requested, effective, application) = task_configure_values(request, route)?;
    if requested["effort"].as_str() != Some(qualified_effort) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task effort did not match its qualification",
        ));
    }
    let previous = task_send_config(tx, scope)?;
    let revision = previous.config_revision + 1;
    let value = CommandSubmitResponse {
        command_id: scope.op_id.clone(),
        agent: None,
        generation: None,
        state: CommandState::Applied,
        outcome: Some(json!({
            "scope": scope,
            "config_revision": revision,
            "requested": requested,
            "effective": effective,
            "application": application,
        })),
        linked_command: None,
    };
    super::tasks::insert_task_admission_tx(
        tx,
        &scope.op_id,
        "owner",
        TASK_CONFIGURE_METHOD,
        &digest,
        &scope.task,
        &value,
        now,
    )?;
    db!(tx.execute(
        "INSERT INTO agent_config(scope_kind,task_id,generation,attempt_id,revision,
                    requested,effective,application,provenance,task_op_id,created_at)
                 VALUES('task_attempt',?1,?2,?3,?4,?5,?6,?7,'configure',?8,?9)",
        params![
            scope.task,
            scope.r#gen,
            scope.attempt_id,
            revision,
            encode_json(&requested)?,
            encode_json(&effective)?,
            application,
            scope.op_id,
            now
        ],
    ));
    let event = insert_daemon_event(
        tx,
        now,
        "task.configured",
        "task",
        None,
        None,
        json!({"scope": scope, "config_revision": revision}),
    )?;
    Ok(Change {
        value,
        events: vec![event],
    })
}

pub(super) fn task_configure_values(
    request: &CommandSubmitRequest,
    route: &eliot_core::AcceptedRouteBinding,
) -> Result<(Value, Value, &'static str)> {
    let mut args = request.args.clone();
    let args_object = args
        .as_object_mut()
        .ok_or_else(|| Error::invalid_field("args", "an object"))?;
    args_object.remove("scope");
    if args_object
        .get("model")
        .is_some_and(|value| !value.is_null())
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Changing the Task model requires a new bounded Attempt",
        ));
    }
    if eliot_core::api::configure_uses_native_session(&route.harness, &args) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "This Task runtime has no qualified mid-session effort capability",
        ));
    }
    admission::resolve_configure(&args, &route.harness, &json!({"model": route.model}))
}

/// Called in each send's dispatch transaction so a later configure can only
/// affect a later send. Revision zero uses the accepted launch snapshot.
pub(super) fn task_send_config(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<eliot_core::TaskSendConfig> {
    conn.query_row(
        "SELECT revision,json_extract(effective,'$.effort') FROM agent_config
         WHERE task_id=?1 AND generation=?2 AND attempt_id=?3
         ORDER BY revision DESC LIMIT 1",
        params![scope.task, scope.r#gen, scope.attempt_id],
        |row| {
            Ok(eliot_core::TaskSendConfig {
                config_revision: row.get(0)?,
                effort_override: row.get(1)?,
            })
        },
    )
    .optional()
    .map(|row| row.unwrap_or_default())
    .map_err(sql_error!())
}

/// Retained model/effort overlay for one Agent generation: the requested
/// values from one `configure` command plus the effective values the next
/// native turn carries. The original profile snapshot is never rewritten;
/// it stays on the Agent row while these rows accumulate per generation.
/// A `resume` starts its new generation by inheriting the previous
/// generation's latest overlay as revision 1 with `provenance` set to
/// `inherited_from`; directly configured rows carry `configure`.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentConfig {
    pub agent: String,
    pub generation: i64,
    pub revision: i64,
    pub requested_model: Option<String>,
    pub requested_effort: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub application: String,
    pub provenance: String,
    pub command_id: String,
    pub created_at: i64,
}

impl Store {
    /// Retained `configure` overlay for one exact revision, or `None` when
    /// the command ran under the frozen snapshot (revision 0). A nonzero
    /// revision without a retained row is corruption, never a silent
    /// snapshot fallback.
    fn get_agent_config(
        &self,
        agent: &str,
        generation: i64,
        revision: i64,
    ) -> Result<Option<AgentConfig>> {
        if revision == 0 {
            return Ok(None);
        }
        let agent_num = parse_agent_id(agent)?;
        self.connection
            .query_row(
                "SELECT revision, requested, effective, application, provenance, command_id, created_at
                 FROM agent_config WHERE agent = ?1 AND generation = ?2 AND revision = ?3",
                params![agent_num, generation, revision],
                |row| agent_config_from_row(agent_num, generation, row),
            )
            .optional()
            .map_err(sql_error!())?
            .map(|config| {
                if config.revision != revision {
                    Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "retained agent_config revision does not match its row",
                    ))
                } else {
                    Ok(config)
                }
            })
            .transpose()
    }

    /// Latest retained `configure` overlay for one Agent generation, or
    /// `None` when no `configure` ever applied to it.
    pub fn get_agent_config_current(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<AgentConfig>> {
        let agent_num = parse_agent_id(agent)?;
        let revision: Option<i64> = self
            .connection
            .query_row(
                "SELECT MAX(revision) FROM agent_config WHERE agent = ?1 AND generation = ?2",
                params![agent_num, generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        revision
            .map(|revision| {
                self.get_agent_config(agent, generation, revision)?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Internal,
                            "newest agent_config revision disappeared",
                        )
                    })
            })
            .transpose()
    }

    /// Effective model/effort for one send command's retained revision, or
    /// `None` when the send runs under the frozen snapshot. Used by the
    /// plugin host before native turn construction and by settlement when
    /// it records what the native request carried. Reads only the retained
    /// revision stamped at dispatch, so a later config-file reload can never
    /// rewrite a pending or unknown command's meaning.
    pub fn send_effective_config(&self, command_id: &str) -> Result<Option<AgentConfig>> {
        self.command_effective_config(command_id, &["send"])
    }

    /// Effective configuration for one retained command's stamped revision,
    /// or `None` when it runs under the frozen snapshot (revision 0). The
    /// revision is read from the retained command row and resolved against
    /// the retained `agent_config` rows only: config-file reloads never
    /// rewrite a retained generation, a pending command, or an
    /// unknown-outcome resolution. `allowed` lists the verbs that may carry
    /// a native configuration (launch, resume, send, configure).
    pub fn command_effective_config(
        &self,
        command_id: &str,
        allowed: &[&str],
    ) -> Result<Option<AgentConfig>> {
        let record = load_command_record(&self.connection, command_id)?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                format!("command {command_id} was not found"),
            )
        })?;
        if !allowed.contains(&record.command.verb.as_str()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "effective configuration resolves only for native commands",
            ));
        }
        let Some(target) = record.target else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "command has no retained Agent target",
            ));
        };
        let generation = record.command.generation.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "command has no retained generation",
            )
        })?;
        let agent = format_agent_id(target);
        self.get_agent_config(&agent, generation, record.config_revision)
    }

    /// Retained configuration view for one command's exact stamped
    /// generation and revision: the requested and effective model/effort,
    /// the revision, the provenance, and the profile name. `None` when the
    /// command runs under the frozen snapshot, has no retained target, or
    /// carries no native configuration. Reads only retained rows, so a
    /// config-file reload never rewrites a retained generation, a pending
    /// command, or an unknown-outcome resolution.
    pub fn command_config_view(&self, command: &Command) -> Result<Option<AgentConfigView>> {
        if !matches!(
            command.verb.as_str(),
            "launch" | "resume" | "send" | "configure"
        ) {
            return Ok(None);
        }
        if command.config_revision == 0 {
            return Ok(None);
        }
        let Some(target) = command.target.as_deref() else {
            return Ok(None);
        };
        let Some(generation) = command.generation else {
            return Ok(None);
        };
        let agent = self.get_agent(target)?.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                format!("command target {target} was not found"),
            )
        })?;
        self.retained_config_view(&agent, generation, command.config_revision)
    }

    /// Retained configuration view for one turn's exact stamped generation
    /// and revision. `None` when the turn ran under the frozen snapshot.
    /// Reads only retained rows, so later revisions never rewrite it.
    pub(super) fn turn_config_view(
        &self,
        agent: &Agent,
        turn: &Turn,
    ) -> Result<Option<AgentConfigView>> {
        if turn.config_revision == 0 {
            return Ok(None);
        }
        self.retained_config_view(agent, turn.generation, turn.config_revision)
    }

    pub fn fill_turn_readback(&self, agent: &Agent, turn: &mut Turn) -> Result<()> {
        turn.config = self.turn_config_view(agent, turn)?;
        self.fill_legacy_turn_readback(agent, turn)
    }

    pub(super) fn fill_legacy_turn_readback(&self, agent: &Agent, turn: &mut Turn) -> Result<()> {
        let capabilities = eliot_core::api::HarnessCapabilities::of(&agent.harness);
        if capabilities.backfill_failed_turn_readback && turn.outcome == Some(TurnOutcome::Failure)
        {
            // Older rows predate the retained failure fields. Recover the
            // exact terminal diagnostic while its event is still available.
            if turn.native_error_message.is_none() {
                turn.native_error_message = self
                    .turn_terminal_event(&turn.agent, turn.generation, &turn.turn_id)?
                    .and_then(|event| {
                        event
                            .data
                            .pointer("/native_error/message")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    });
            }
            if turn.config_revision == 0
                && turn.effective_model.is_none()
                && agent.generation == turn.generation
            {
                turn.effective_model = agent
                    .effective
                    .as_ref()
                    .and_then(|effective| effective.get("model"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
            }
        }
        Ok(())
    }

    /// Build the readback view from the exact retained overlay row. The
    /// profile name, snapshot originals, and launch inheritance come from
    /// the retained Agent row; the revision, provenance, and requested and
    /// effective values come from the retained `agent_config` row. A nonzero
    /// revision without a retained row is corruption, never a silent
    /// snapshot fallback.
    fn retained_config_view(
        &self,
        agent: &Agent,
        generation: i64,
        revision: i64,
    ) -> Result<Option<AgentConfigView>> {
        let Some(overlay) = self.get_agent_config(&agent.id, generation, revision)? else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "retained agent_config revision {revision} for {} generation {generation} is missing",
                    agent.id
                ),
            ));
        };
        Ok(Some(AgentConfigView {
            revision: overlay.revision,
            application: overlay.application.clone(),
            provenance: overlay.provenance.clone(),
            profile: agent.profile.clone(),
            profile_inherited: agent.profile_inherited,
            requested_model: overlay.requested_model.clone(),
            requested_effort: overlay.requested_effort.clone(),
            model: overlay.model.clone(),
            effort: overlay.effort.clone(),
            original_model: agent
                .profile_snapshot
                .get("model")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            original_effort: agent
                .profile_snapshot
                .get("effort")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
        }))
    }

    /// Commit one dispatched `configure` command's overlay and stamp the
    /// command with its assigned revision. The revision is `max + 1` within
    /// the Agent generation, assigned here (not at admission) so concurrent
    /// admissions stay monotonic; `command_id` is unique so a reprocessed
    /// dispatch returns the retained row instead of bumping again.
    /// Settlement to `applied` happens after this returns. A pre-commit
    /// persistence error latches the Store like every other mutation, so
    /// the Router cannot settle the command `rejected` past the fault.
    pub fn apply_agent_config(&mut self, command_id: &str, now: i64) -> Result<AgentConfig> {
        self.ensure_writer_healthy()?;
        let result = self.apply_agent_config_inner(command_id, now, None);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Commit one dispatched `configure` command's overlay with natively
    /// verified effective values (OpenCode/Antigravity): the plugin proved
    /// these against the native echo or `GET` before the Router stored
    /// anything. `requested` still records exactly what the owner asked
    /// (re-resolved from the retained args); each `Some` native value
    /// replaces the resolved fill, while `None` keeps it (a native knob
    /// the harness does not have, such as OpenCode effort). A requested
    /// field without a proven native value stores nothing and reports
    /// `source_integrity`: the Router must only call this after verified
    /// plugin proof, never to paper over an unverified application.
    pub fn apply_agent_config_native(
        &mut self,
        command_id: &str,
        now: i64,
        native_model: Option<String>,
        native_effort: Option<String>,
    ) -> Result<AgentConfig> {
        self.ensure_writer_healthy()?;
        let result =
            self.apply_agent_config_inner(command_id, now, Some((native_model, native_effort)));
        self.fault_on_persistence_error(&result);
        result
    }

    fn apply_agent_config_inner(
        &mut self,
        command_id: &str,
        now: i64,
        native: Option<(Option<String>, Option<String>)>,
    ) -> Result<AgentConfig> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let record = load_command_record(&tx, command_id)?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                format!("command {command_id} was not found"),
            )
        })?;
        if record.state != CommandState::Dispatched {
            return Err(Error::new(
                ErrorCode::BadState,
                "configure applies only after a committed dispatch",
            ));
        }
        let config = apply_agent_config_tx(&tx, &record, native, now)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(config)
    }
}

/// Select the latest explicit effective selector at or before this revision.
/// Older effort-only overlays can have null models. Their starting point is
/// the native session's readiness readback, which is stable across turns.
pub(super) fn retained_provider_selector(
    connection: &Connection,
    agent: &Agent,
    generation: i64,
    revision: i64,
) -> Result<Option<String>> {
    let agent_num = parse_agent_id(&agent.id)?;
    if revision > 0 {
        let model = connection
            .query_row(
                "SELECT json_extract(effective, '$.model') FROM agent_config
                 WHERE agent = ?1 AND generation = ?2 AND revision <= ?3
                   AND json_type(effective, '$.model') = 'text'
                 ORDER BY revision DESC LIMIT 1",
                params![agent_num, generation, revision],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if model.is_some() {
            return Ok(model);
        }
    }
    if generation == agent.generation
        && let Some(model) = agent
            .effective
            .as_ref()
            .and_then(|effective| effective.get("session_admitted_model"))
    {
        return Ok(model.as_str().map(str::to_owned));
    }
    // Existing generations may only have the seed in their readiness event.
    connection
        .query_row(
            "SELECT json_extract(data, '$.effective.model')
             FROM events INDEXED BY events_agent
             WHERE agent = ?1 AND generation = ?2 AND kind = 'session.ready' AND source = 'stream'
             ORDER BY seq DESC LIMIT 1",
            params![agent_num, generation],
            |row| row.get(0),
        )
        .optional()
        .map(|model| model.flatten())
        .map_err(sql_error!())
}

pub(super) fn apply_agent_config_tx(
    tx: &Transaction<'_>,
    record: &CommandRecord,
    native: Option<(Option<String>, Option<String>)>,
    now: i64,
) -> Result<AgentConfig> {
    if record.command.verb != "configure" {
        return Err(Error::new(
            ErrorCode::Invalid,
            "agent configuration applies only to configure commands",
        ));
    }
    let command_id = record.command.id.as_str();
    if let Some(existing) = tx
        .query_row(
            "SELECT agent, generation, revision FROM agent_config WHERE command_id = ?1",
            [command_id],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()
        .map_err(sql_error!())?
    {
        let (agent, generation, revision) = existing;
        return get_agent_config_tx(tx, agent, generation, revision)?.ok_or_else(|| {
            Error::new(ErrorCode::Internal, "retained agent_config row disappeared")
        });
    }
    let agent_num = record.target.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "configure command has no retained Agent target",
        )
    })?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "configure Agent was not found"))?;
    let generation = record.command.generation.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "configure command has no retained generation",
        )
    })?;
    if generation != agent.generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            format!(
                "configure targets generation {generation}, current is {}",
                agent.generation
            ),
        ));
    }
    if agent.is_terminal()
        || !matches!(
            agent.state,
            AgentState::Idle | AgentState::Busy | AgentState::Waiting
        )
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "configure requires a live Agent generation with a native session",
        ));
    }
    let (requested, mut resolved_effective, application) = admission::resolve_configure(
        &record.command.args,
        &agent.harness,
        &agent.profile_snapshot,
    )?;
    let capabilities = eliot_core::api::HarnessCapabilities::of(&agent.harness);
    let previous_revision = current_config_revision_tx(tx, agent_num, generation)?;
    if capabilities.configure_carries_previous_overlay {
        let previous = get_agent_config_tx(tx, agent_num, generation, previous_revision)?;
        if requested["model"].is_null() && capabilities.provider_response_model_verification {
            resolved_effective["model"] = json!(retained_provider_selector(
                tx,
                &agent,
                generation,
                previous_revision,
            )?);
        } else if requested["model"].is_null() {
            let model = previous
                .as_ref()
                .and_then(|config| config.model.as_deref())
                .or_else(|| agent.effective.as_ref()?.get("model")?.as_str());
            if let Some(model) = model {
                resolved_effective["model"] = json!(model);
            }
        }
        if requested["effort"].is_null()
            && let Some(effort) = previous
                .as_ref()
                .and_then(|config| config.effort.as_deref())
        {
            resolved_effective["effort"] = json!(effort);
        }
    }
    // A native proof replaces the resolved fill exactly where the
    // harness proved it; anything else keeps the resolved value (an
    // unrequested field, or a knob the harness does not have, such as
    // OpenCode effort). A requested field without proof stores nothing.
    let effective = match native {
        None => resolved_effective,
        Some((native_model, native_effort)) => {
            if requested.get("model").and_then(Value::as_str).is_some() && native_model.is_none() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "configure stored no proven native model for its requested model",
                ));
            }
            if !capabilities.configure_effort_per_turn_overlay
                && requested.get("effort").and_then(Value::as_str).is_some()
                && native_effort.is_none()
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "configure stored no proven native effort for its requested effort",
                ));
            }
            let model = admission::check_native_effective(
                native_model,
                "model",
                admission::MAX_CONFIGURE_MODEL_LEN,
            )?
            .or_else(|| {
                resolved_effective
                    .get("model")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            });
            let effort = admission::check_native_effective(
                native_effort,
                "effort",
                admission::MAX_CONFIGURE_EFFORT_LEN,
            )?
            .or_else(|| {
                resolved_effective
                    .get("effort")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            });
            json!({"model": model, "effort": effort})
        }
    };
    let revision = previous_revision + 1;
    let requested_json = encode_json(&requested)?;
    let effective_json = encode_json(&effective)?;
    db!(tx.execute(
        "INSERT INTO agent_config(agent, generation, revision, requested, effective, application, provenance, command_id, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'configure', ?7, ?8)",
        params![
            agent_num,
            generation,
            revision,
            requested_json,
            effective_json,
            application,
            command_id,
            now,
        ],
    ));
    db!(set_command_config_revision(tx, revision, command_id));
    get_agent_config_tx(tx, agent_num, generation, revision)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "new agent_config row was not visible"))
}

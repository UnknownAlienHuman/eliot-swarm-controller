use super::*;

/// Server-derived immutable input metadata carried by a prepared launch or send.
pub const LAUNCH_SOURCE_RULES_ARG: &str = "_launch_source_owner_rules";
pub const SEND_SOURCE_BASE_BYTES_ARG: &str = "_owner_rules_base_bytes";
pub const STAND_CHAT_PARENT_IDENTITY_ARG: &str = "_stand_chat_parent_identity";

pub fn input_before_owner_rules(command: &Command) -> Option<&str> {
    let input = command.args.get("text")?.as_str()?;
    match command.args.get(SEND_SOURCE_BASE_BYTES_ARG) {
        Some(bytes) => input.get(..usize::try_from(bytes.as_u64()?).ok()?),
        None => Some(input),
    }
}

pub const MAX_OWNER_SUBMISSION_GROUP: usize = MAX_VAR_WRITE_GROUP;
/// Bounded so one grouped admission hold stays near a single admission hold:
/// a command item costs roughly a millisecond of preflight and transaction
/// body, and rare single-acquisition operations must not wait behind a long
/// atomic group. The shared FULL-WAL COMMIT keeps most of its amortization.
pub const MAX_COMMAND_SUBMIT_GROUP: usize = 8;

fn validate_remote_command_context(
    principal: &str,
    remote: Option<&core::RemoteCallContext>,
) -> Result<()> {
    if let Some(remote) = remote {
        remote.validate()?;
        if principal != "owner" && !remote_managers::is_remote(principal) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote provenance requires the authenticated owner bridge",
            ));
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq)]
pub struct Admission {
    pub command: Command,
    pub linked_command: Option<Command>,
    pub events: Vec<Event>,
    pub is_new: bool,
}

impl Store {
    /// Admit an external launch/send/stop command. Launch allocates its stable
    /// Agent row here; generation 1 is installed only by `dispatch`.
    pub fn submit(
        &mut self,
        principal: &str,
        request: SubmitCommand,
        now: i64,
    ) -> Result<Admission> {
        self.submit_with_context(principal, request, None, SubmissionContext::default(), now)
    }

    /// Admit one internal restart Resume only while its durable restart
    /// candidate remains eligible in this same Store transaction. The request
    /// carries no linked input, or only new linked text: a framed Swarm note
    /// or the exact initial launch input proven undispatched at restart. The
    /// latter is revalidated against its retained command in this transaction.
    pub fn submit_restart_resume(
        &mut self,
        request: SubmitCommand,
        continuation_brief: bool,
        now: i64,
    ) -> Result<Admission> {
        let promptless = request.args == json!({});
        let noted = request
            .args
            .as_object()
            .is_some_and(|args| args.len() == 1 && args.get("text").is_some_and(Value::is_string));
        if request.verb != "resume"
            || request.target.is_none()
            || request.expected_generation.is_none()
            || request.expected_turn_id.is_some()
            || request.request_id.is_some()
            || request.probe
            || request.selector.is_some()
            || !(promptless || noted)
            || (continuation_brief && !noted)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "restart Resume requires one exact-generation Agent request with no input or only new linked text",
            ));
        }
        self.ensure_writer_healthy()?;
        let result = self.submit_restart_resume_inner(request, continuation_brief, now);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Preserve authenticated caller provenance in the original admission transaction.
    /// A retained retry keeps its original provenance and never rewrites history.
    pub fn submit_with_context(
        &mut self,
        principal: &str,
        request: impl Into<CommandSubmission>,
        preparation: Option<WorkspacePreparationInput>,
        context: SubmissionContext<'_>,
        now: i64,
    ) -> Result<Admission> {
        let SubmissionContext {
            remote,
            owner_process,
            direct_launch,
            restart_send,
            ..
        } = context;
        if remote.is_some() || owner_process.is_some() {
            context.validate(principal)?;
        }
        self.ensure_writer_healthy()?;
        let mut submission = request.into();
        if direct_launch.is_some() {
            submission.request.args["admission_mode"] = json!("arbitrated_direct");
        }
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let admission = Self::submit_one_command_tx(
                &tx,
                self.hierarchy_limits,
                self.capacity_policy.as_deref(),
                self.remote_manager_policy.as_deref(),
                principal,
                submission,
                preparation,
                remote,
                owner_process,
                direct_launch,
                restart_send,
                now,
            )?;
            // Immediate direct admission owns this transaction. Deferred
            // launches rotate in settle_intent, together with their receipt.
            if admission.is_new
                && let Some(pass) = direct_launch
            {
                launch_queue::advance_cursor(&tx, pass.project)?;
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(admission)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Admit already-preflighted command submissions under one FULL-WAL commit.
    /// Each item keeps its own idempotency outcome: a known refusal rolls back
    /// only its savepoint, while a persistence failure aborts the whole group
    /// and faults the writer. Nothing is visible before the outer COMMIT; after
    /// an unconfirmed COMMIT every item is resolved by its original id.
    pub fn submit_command_group(
        &mut self,
        items: Vec<CommandSubmitGroupItem>,
        now: i64,
    ) -> Vec<Result<Admission>> {
        if items.is_empty() || items.len() > MAX_COMMAND_SUBMIT_GROUP {
            return items
                .into_iter()
                .map(|_| {
                    Err(Error::new(
                        ErrorCode::Invalid,
                        "command submission group exceeds bound",
                    ))
                })
                .collect();
        }
        let mut validation: Vec<Option<Error>> = Vec::with_capacity(items.len());
        for item in &items {
            let context = SubmissionContext {
                remote: item.remote.as_ref(),
                owner_process: item.owner_process.as_ref(),
                owner_automation: item.owner_automation,
                direct_launch: None,
                direct_command_rpc: item.direct_command_rpc,
                restart_send: item.restart_send.as_deref(),
            };
            validation.push(if item.remote.is_some() || item.owner_process.is_some() {
                context.validate(&item.principal).err()
            } else {
                None
            });
        }
        if validation.iter().all(Option::is_some) {
            return validation
                .into_iter()
                .map(|error| Err(error.expect("a refused grouped submission has an error")))
                .collect();
        }
        let result = (|| {
            self.ensure_writer_healthy()?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let mut changes = Vec::new();
            for (index, item) in items.into_iter().enumerate() {
                if validation[index].is_some() {
                    continue;
                }
                tx.execute_batch("SAVEPOINT command_submit")
                    .map_err(sql_error!())?;
                let outcome = Self::submit_one_command_tx(
                    &tx,
                    self.hierarchy_limits,
                    self.capacity_policy.as_deref(),
                    self.remote_manager_policy.as_deref(),
                    &item.principal,
                    item.submission,
                    item.workspace,
                    item.remote.as_ref(),
                    item.owner_process.as_ref(),
                    None,
                    item.restart_send.as_deref(),
                    now,
                );
                if let Err(error) = &outcome {
                    // A known refusal (id conflict, validation, capacity)
                    // affects only this caller. Persistence and lock failures
                    // abort the group: the transaction may no longer be usable.
                    if error.is_persistence_failure() || error.code == ErrorCode::Busy {
                        return Err(error.clone());
                    }
                    tx.execute_batch("ROLLBACK TO command_submit")
                        .map_err(sql_error!())?;
                }
                tx.execute_batch("RELEASE command_submit")
                    .map_err(sql_error!())?;
                changes.push((index, outcome));
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(changes)
        })();
        self.fault_on_persistence_error(&result);
        match result {
            Ok(changes) => {
                let mut replies: Vec<Option<Result<Admission>>> =
                    validation.into_iter().map(|error| error.map(Err)).collect();
                for (index, change) in changes {
                    replies[index] = Some(change);
                }
                replies
                    .into_iter()
                    .map(|reply| reply.expect("every grouped submission has an outcome"))
                    .collect()
            }
            Err(error) => validation
                .into_iter()
                .map(|refused| Err(refused.unwrap_or_else(|| error.clone())))
                .collect(),
        }
    }

    /// Run one admission inside the caller's transaction. Single and grouped
    /// admission share this body so both see the same checks in the same order.
    #[allow(
        clippy::too_many_arguments,
        reason = "Single and grouped admission share one explicit transaction body."
    )]
    pub(crate) fn submit_one_command_tx(
        tx: &Transaction<'_>,
        hierarchy_limits: core::api::HierarchyLimits,
        capacity_policy: Option<&capacity::PolicyLoader>,
        remote_manager_policy: Option<&remote_managers::PolicyLoader>,
        principal: &str,
        submission: CommandSubmission,
        preparation: Option<WorkspacePreparationInput>,
        remote: Option<&core::RemoteCallContext>,
        owner_process: Option<&OwnerProcess>,
        direct_launch: Option<DirectLaunchArbitration<'_>>,
        restart_send: Option<&str>,
        now: i64,
    ) -> Result<Admission> {
        if let Some(pass) = direct_launch {
            launch_queue::check_arbitrated_project(tx, pass.project)?;
        }
        if restart_send.is_some() {
            restart_queue::validate_new_send(submission.request())?;
        }
        let request = submission.request();
        if remote_managers::is_remote(principal) && (request.selector.is_some() || request.probe) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote managers require a single explicit target",
            ));
        }
        remote_managers::check_command(
            tx,
            remote_manager_policy,
            principal,
            &request.verb,
            request.target.as_deref(),
            request.expected_generation,
            remote,
        )?;
        let previous_command_rowid = remote.map(|_| latest_command_rowid(tx)).transpose()?;
        let mut admission = admission::submit_tx(
            tx,
            principal,
            submission,
            preparation,
            now,
            hierarchy_limits,
            capacity_policy,
        )?;
        if admission.is_new {
            if let Some(restart_id) = restart_send {
                restart_queue::park_new(tx, restart_id, &admission.command.id)?;
            }
            if let Some(pass) = direct_launch {
                let admitted_project = admission
                    .command
                    .target
                    .as_deref()
                    .map(parse_agent_id)
                    .transpose()?
                    .map(|agent| load_agent_by_num(tx, agent))
                    .transpose()?
                    .flatten()
                    .map(|agent| agent.project);
                if admitted_project.as_deref() != Some(pass.project) {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "direct launch project identity changed during arbitration",
                    ));
                }
                capacity::reject_if_uses_blocked_scope_tx(
                    tx,
                    admission.command.target.as_deref(),
                    capacity_policy,
                    pass.blocked_scopes,
                )?;
            }
            if let Some((remote, rowid)) = remote.zip(previous_command_rowid) {
                annotate_remote_submission(tx, &mut admission, remote, rowid)?;
            }
            annotate_owner_events(tx, &mut admission.events, owner_process)?;
        }
        Ok(admission)
    }

    /// Read a retained command binding without entering the writer path.
    /// This remains available after a persistence fault because it performs
    /// no transaction or write. Store write transactions are local to their
    /// call; this refuses reads if commit/rollback leaves one active.
    pub fn replay_command_submission(
        &self,
        principal: &str,
        request: &SubmitCommand,
        remote: Option<&core::RemoteCallContext>,
    ) -> Result<Option<Admission>> {
        require_nonempty(principal, "principal")?;
        validate_remote_command_context(principal, remote)?;
        self.ensure_committed_reads()?;
        let payload_digest = admission::command_payload_digest(request)?;
        if let Some(admission) = admission::replay_command_binding(
            &self.connection,
            principal,
            request,
            &payload_digest,
        )? {
            return Ok(Some(admission));
        }
        if write_exists(&self.connection, &request.id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "mutation id is already used by another write",
            ));
        }
        Ok(None)
    }

    /// Resolve a targetless Git fetch retry using only its caller-authored
    /// selectors and normalized timeout. Frozen remote/OID snapshots are not
    /// consulted until a genuinely new command is prepared.
    pub fn replay_git_fetch_submission(
        &self,
        principal: &str,
        request: &SubmitCommand,
        timeout_ms: i64,
    ) -> Result<Option<Admission>> {
        require_nonempty(principal, "principal")?;
        self.ensure_committed_reads()?;
        request.validate()?;
        validate_ulid(&request.id)?;
        if request.verb != "git.fetch"
            || request.target.is_some()
            || request.expected_generation.is_some()
            || request.expected_turn_id.is_some()
            || request.request_id.is_some()
            || request.probe
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Git fetch replay lookup requires the exact targetless command shape",
            ));
        }
        let definition =
            serde_json::from_value::<core::api::GitFetchDefinitionArgs>(request.args.clone())
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Invalid,
                        "git.fetch definition args are malformed",
                    )
                })?;
        definition.validate()?;
        if encode_json(request)?.len() > MAX_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "command request exceeds 1 MiB",
            ));
        }
        let semantic_args = definition.binding_args(timeout_ms)?;
        let semantic_payload = admission::command_semantic_payload(request, semantic_args)?;
        let payload_digest = canonical::digest(&semantic_payload)?;
        if let Some(admission) = admission::replay_command_binding(
            &self.connection,
            principal,
            request,
            &payload_digest,
        )? {
            let command = &admission.command;
            if command.verb != "git.fetch" || command.target.is_some() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "retained Git fetch binding has another command shape",
                ));
            }
            return Ok(Some(admission));
        }
        if write_exists(&self.connection, &request.id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "command id is already bound to another write",
            ));
        }
        Ok(None)
    }

    /// Resolve an idempotent git.integrate retry from caller-selected names
    /// before reading current branch tips.
    pub fn replay_git_integrate_submission(
        &self,
        principal: &str,
        request: &SubmitCommand,
        timeout_ms: i64,
    ) -> Result<Option<Admission>> {
        require_nonempty(principal, "principal")?;
        self.ensure_committed_reads()?;
        request.validate()?;
        validate_ulid(&request.id)?;
        if request.verb != "git.integrate"
            || request.selector.is_some()
            || request.target.is_some()
            || request.expected_generation.is_some()
            || request.expected_turn_id.is_some()
            || request.request_id.is_some()
            || request.probe
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Git integration replay lookup requires the exact targetless command shape",
            ));
        }
        let definition =
            serde_json::from_value::<core::api::GitIntegrateDefinitionArgs>(request.args.clone())
                .map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "git.integrate definition args are malformed",
                )
            })?;
        let semantic_args = definition.binding_args(timeout_ms)?;
        if encode_json(request)?.len() > MAX_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "command request exceeds 1 MiB",
            ));
        }
        let semantic_payload = admission::command_semantic_payload(request, semantic_args)?;
        let payload_digest = canonical::digest(&semantic_payload)?;
        if let Some(admission) = admission::replay_command_binding(
            &self.connection,
            principal,
            request,
            &payload_digest,
        )? {
            if admission.command.verb != "git.integrate" || admission.command.target.is_some() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "retained Git integration binding has another command shape",
                ));
            }
            return Ok(Some(admission));
        }
        if write_exists(&self.connection, &request.id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "command id is already bound to another write",
            ));
        }
        Ok(None)
    }
    fn submit_restart_resume_inner(
        &mut self,
        request: SubmitCommand,
        continuation_brief: bool,
        now: i64,
    ) -> Result<Admission> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let mut admission = admission::submit_restart_resume_tx(
            &tx,
            request,
            continuation_brief,
            self.startup_recovery.map(|startup| startup.through),
            now,
            self.hierarchy_limits,
            self.capacity_policy.as_deref(),
        )?;
        if admission.is_new
            && let (Some(agent), Some(generation)) = (
                admission.command.target.as_deref(),
                admission.command.generation,
            )
        {
            let step = core::AttentionStep {
                incident_id: format!("restart-{agent}-{generation}"),
                step: "resume_after_restart".to_owned(),
                outcome: "unknown".to_owned(),
                command_id: Some(admission.command.id.clone()),
                turn_id: None,
            };
            admission
                .events
                .push(attention_steps::insert_attention_step(
                    &tx,
                    parse_agent_id(agent)?,
                    generation,
                    &step,
                    now,
                )?);
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(admission)
    }
}

impl Store {
    /// Record an authenticated Owner submission before its handler runs.
    pub fn record_owner_submission(
        &mut self,
        method: &str,
        mutation_id: Option<&str>,
        process: &OwnerProcess,
        now: i64,
    ) -> Result<Event> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let event = owner_submission_event_tx(&tx, method, mutation_id, process, now)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(event)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Commit a bounded group of already-authenticated Owner RPC audit facts.
    /// Each known item refusal is isolated by a savepoint and returned after
    /// the common FULL-WAL commit. An unconfirmed outer commit fails every item.
    pub fn record_owner_submission_group(
        &mut self,
        submissions: &[(String, Option<String>, OwnerProcess)],
        now: i64,
    ) -> Vec<Result<Event>> {
        match submissions {
            [] => return Vec::new(),
            [(method, mutation_id, process)] => {
                return vec![self.record_owner_submission(
                    method,
                    mutation_id.as_deref(),
                    process,
                    now,
                )];
            }
            _ => {}
        }
        if submissions.len() > MAX_OWNER_SUBMISSION_GROUP {
            return submissions
                .iter()
                .map(|_| {
                    Err(Error::new(
                        ErrorCode::Invalid,
                        "Owner submission group exceeds bound",
                    ))
                })
                .collect();
        }

        let result = (|| {
            self.ensure_writer_healthy()?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!(@ "BEGIN IMMEDIATE"))?;
            let mut outcomes = Vec::with_capacity(submissions.len());
            for (method, mutation_id, process) in submissions {
                tx.execute_batch("SAVEPOINT owner_submission")
                    .map_err(sql_error!(@ "SAVEPOINT owner_submission"))?;
                let outcome =
                    owner_submission_event_tx(&tx, method, mutation_id.as_deref(), process, now);
                if let Err(error) = &outcome {
                    if error.code == ErrorCode::Busy
                        || error.code == ErrorCode::Internal
                        || error.is_persistence_failure()
                    {
                        return Err(error.clone());
                    }
                    tx.execute_batch("ROLLBACK TO owner_submission")
                        .map_err(sql_error!(@ "ROLLBACK TO owner_submission"))?;
                }
                tx.execute_batch("RELEASE owner_submission")
                    .map_err(sql_error!(@ "RELEASE owner_submission"))?;
                outcomes.push(outcome);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(outcomes)
        })();
        self.fault_on_persistence_error(&result);
        match result {
            Ok(outcomes) => outcomes,
            Err(error) => submissions.iter().map(|_| Err(error.clone())).collect(),
        }
    }
}

/// OS-reported peer information for an authenticated Owner submission.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct OwnerProcess {
    pub pid: Option<u32>,
    pub image_path: Option<String>,
}

/// One already-preflighted command submission queued for grouped admission,
/// with owned provenance so it can wait for the writer across awaits.
/// Grouped items are never arbitrated launches: arbitration keeps its own
/// single admission through the launch worker.
pub struct CommandSubmitGroupItem {
    pub principal: String,
    pub submission: CommandSubmission,
    pub workspace: Option<WorkspacePreparationInput>,
    pub remote: Option<core::RemoteCallContext>,
    pub owner_process: Option<OwnerProcess>,
    pub owner_automation: bool,
    pub direct_command_rpc: bool,
    pub restart_send: Option<String>,
}

#[derive(Clone, Copy, Default)]
pub struct SubmissionContext<'a> {
    pub remote: Option<&'a core::RemoteCallContext>,
    pub owner_process: Option<&'a OwnerProcess>,
    /// Internal admission provenance for a deferred launch.
    pub owner_automation: bool,
    pub direct_launch: Option<DirectLaunchArbitration<'a>>,
    /// Admission came through the authenticated command submission RPC.
    pub direct_command_rpc: bool,
    /// The Router's live lossless preparation, selected under the Store lock.
    pub restart_send: Option<&'a str>,
}

#[derive(Clone, Copy)]
pub struct DirectLaunchArbitration<'a> {
    pub project: &'a str,
    pub blocked_scopes: &'a std::collections::HashSet<String>,
}

/// A durable envelope with any local event already decoded at preflight.
/// Keeping both private binds the validation to the original digest input.
pub struct CommandSubmission {
    pub(crate) request: SubmitCommand,
    // Only Store's conversion of a retained direct launch can reuse a write ID.
    pub(crate) reserved_launch: bool,
    pub(crate) notice: Option<core::EventCause>,
    pub(crate) event: Option<core::api::UserEventCommand>,
    pub(crate) continuation_text: Option<String>,
    pub(crate) launch_owner_rules: Option<OwnerRulesSnapshot>,
}

impl CommandSubmission {
    pub fn with_notice(mut self, claim: NoticeClaim) -> Self {
        self.notice = Some(claim.cause);
        self
    }

    pub fn user_event(request: SubmitCommand) -> Result<Self> {
        let event = core::api::UserEventCommand::decode(&request.verb, request.args.clone())?;
        event.validate_admission()?;
        Ok(Self {
            request,
            reserved_launch: false,
            event: Some(event),
            notice: None,
            continuation_text: None,
            launch_owner_rules: None,
        })
    }

    pub fn resume_continuation(request: SubmitCommand, text: String) -> Result<Self> {
        if request.kind() != core::CommandVerb::Resume {
            return Err(Error::new(
                ErrorCode::Invalid,
                "continuation Resume requires an exact Stop command ID",
            ));
        }
        core::ResumeContinuationArgs::read(&request.args)?;
        Ok(Self {
            request,
            reserved_launch: false,
            event: None,
            continuation_text: Some(text),
            notice: None,
            launch_owner_rules: None,
        })
    }

    pub fn with_launch_owner_rules(mut self, snapshot: Option<OwnerRulesSnapshot>) -> Self {
        self.launch_owner_rules = snapshot;
        self
    }

    pub fn launch_owner_rules(&self) -> Option<&OwnerRulesSnapshot> {
        self.launch_owner_rules.as_ref()
    }

    pub fn request(&self) -> &SubmitCommand {
        &self.request
    }
}

impl From<SubmitCommand> for CommandSubmission {
    fn from(request: SubmitCommand) -> Self {
        Self {
            request,
            reserved_launch: false,
            event: None,
            notice: None,
            continuation_text: None,
            launch_owner_rules: None,
        }
    }
}

impl SubmissionContext<'_> {
    pub(crate) fn validate(self, principal: &str) -> Result<()> {
        validate_remote_command_context(principal, self.remote)?;
        if (self.owner_process.is_some() || self.owner_automation) && principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Owner provenance requires an Owner submission",
            ));
        }
        Ok(())
    }
}

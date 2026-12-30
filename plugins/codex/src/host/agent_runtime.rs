use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionPhase {
    Ready,
    Unknown,
    Stopped,
}

pub(super) struct AgentSession {
    pub(super) agent_id: String,
    pub(super) generation: i64,
    pub(super) start_command_id: String,
    pub(super) phase: SessionPhase,
    pub(super) thread_id: Option<String>,
    pub(super) native_scope: String,
    pub(super) selected_model: String,
    pub(super) selected_effort: Option<String>,
    pub(super) cyber_access_program: Option<CyberAccessProgram>,
    pub(super) native_effort: Option<String>,
    pub(super) collaboration_mode: Option<CollaborationMode>,
    pub(super) secrets: Vec<String>,
    pub(super) native: NativeProcess,
    pub(super) native_client: NativeClient,
    pub(super) events: EventHandle,
    pub(super) stop_command_id: Option<String>,
}

pub(super) fn runtime_connection_closed(_: watch::error::RecvError) -> Error {
    Error::new(
        ErrorCode::TransportClosed,
        "Codex daemon connection monitor closed",
    )
}

impl CodexPlugin {
    pub(super) async fn open_journal(
        &self,
        binding: Binding,
    ) -> Result<eliot_plugin::peer::journal::Journal> {
        let init = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        let root = init
            .journal_root
            .as_deref()
            .or_else(|| Path::new(&init.instance_dir).parent())
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Missing runtime journal root"))?;
        eliot_plugin::peer::journal::Journal::open(binding.path(root)?, binding, false)
            .await?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing Codex runtime journal"))
    }

    pub(super) async fn snapshot(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentSnapshotParams = decode(raw, "Codex agent.snapshot params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        let session = self.session.as_ref().ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "Codex Agent session is not retained")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        let status = session.events.state.lock().await.status.clone();
        let active = status.active_turn_id.as_ref();
        let (last_turn, evidence) = if status.active_command_id.as_ref() == Some(&params.command_id)
            && active.is_some()
        {
            (
                json!({"command_id":params.command_id,"turn_id":active,"terminal":false,"status":"inProgress"}),
                Some("turn/start"),
            )
        } else if status.last_turn["command_id"] == params.command_id {
            (status.last_turn, Some("turn/completed"))
        } else if session.start_command_id == params.command_id {
            (status.last_turn, None)
        } else if session.stop_command_id.as_ref() == Some(&params.command_id) {
            (Value::Null, None)
        } else {
            return unknown_snapshot(&params, "Codex command is not retained");
        };
        if params
            .turn_id
            .as_ref()
            .is_some_and(|id| last_turn["turn_id"] != *id)
        {
            return unknown_snapshot(&params, "Codex turn is not retained");
        }
        let result_known = last_turn["final_text"].is_string();
        Ok(json!({
            "agent_id": params.agent_id, "generation": params.generation,
            "command_id": params.command_id,
            "state": if session.phase == SessionPhase::Stopped { "stopped" } else if status.active_turn_id.is_some() { "busy" } else { "idle" },
            "native_scope": session.native_scope,
            "native_ref": status.thread_id.or_else(|| session.thread_id.clone()),
            "active_turn": status.active_turn_id,
            "last_turn": last_turn, "turn_evidence": evidence,
            "result_known": result_known,
            "batch_unknown": status.batch_unknown,
            "source_unknown": status.source_unknown,
            "unbound_warnings_dropped": status.unbound_warnings_dropped,
            "malformed_warnings_dropped": status.malformed_warnings_dropped,
        }))
    }
    pub(super) async fn stop(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentStopParams = decode(raw, "Codex agent.stop params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        let session = self.session.as_mut().ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "Codex Agent session is not retained")
        })?;
        validate_binding(
            &session.agent_id,
            session.generation,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        // Latch once before native I/O. The router owns interrupt/wait and
        // daemon force custody; this adapter only performs the graceful
        // native close and verifies the event/source drain.
        if begin_stop(
            &mut session.stop_command_id,
            session.phase == SessionPhase::Stopped,
            &params.command_id,
            "Codex",
        )? {
            return Ok(json!({"state": "applied"}));
        }
        terminate_session(session, false).await?;
        Ok(json!({"state": "applied"}))
    }

    pub(super) async fn shutdown(&mut self, raw: &Value) -> Result<Value> {
        let stop = if let Some(session) = &self.task_session {
            let scope: CommandScope =
                decode(raw, "Codex Task shutdown requires the original Stop scope")?;
            scope.validate()?;
            validate_task_owner_scope(&session.start_scope, &scope)?;
            Some(scope)
        } else {
            None
        };
        if let (Some(scope), Some(mut task)) = (stop, self.task_session.take()) {
            let settled = task.settle_turn_for_shutdown(&scope).await;
            let until = Instant::now() + rpc_timeout();
            task.terminate_native(settled.is_err(), until).await?;
            settled?;
            timeout_at(until, wait_events(task.event_actor.as_mut()))
                .await
                .map_err(|_| Error::new(ErrorCode::Timeout, "Task event drain timed out"))??;
        }
        if let Some(agent) = self.session.as_mut()
            && agent.phase != SessionPhase::Stopped
        {
            terminate_session(agent, true).await?;
        }
        Ok(json!({"state":"applied"}))
    }
}

async fn terminate_session(session: &mut AgentSession, force: bool) -> Result<()> {
    session.events.state.lock().await.stopping = true;
    let until = Instant::now() + rpc_timeout();
    if force {
        session.native.terminate(true, until).await?;
    } else {
        session
            .native
            .transport
            .close_gracefully(until, true)
            .await?;
    }
    let result = timeout_at(until, session.events.drain_native())
        .await
        .map_err(|_| Error::new(ErrorCode::Timeout, "Codex event drain timed out"))?;
    session.phase = SessionPhase::Stopped;
    result
}

async fn discard_unstarted(session: &mut AgentSession) {
    session.events.close().await;
    session.phase = match session
        .native
        .terminate(true, Instant::now() + rpc_timeout())
        .await
    {
        Ok(_) => SessionPhase::Stopped,
        Err(_) => SessionPhase::Unknown,
    };
}

pub(super) async fn discard_failed_start(session: &mut AgentSession, error: Error) -> Error {
    discard_unstarted(session).await;
    session.native_client.diagnostic_error(error)
}

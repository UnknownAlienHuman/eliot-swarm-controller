use super::*;

/// Live command gate: the bound session must be Ready with native I/O open.
fn ready_session<'a>(
    slot: &'a mut Option<AgentSession>,
    params: &AgentCommandParams,
) -> Result<&'a mut AgentSession> {
    let session = slot.as_mut().ok_or_else(|| {
        Error::new(
            ErrorCode::BadState,
            "OpenCode Agent session has not started",
        )
    })?;
    validate_binding(
        &session.agent_id,
        session.generation,
        &params.agent_id,
        params.generation,
        "OpenCode",
    )?;
    if session.phase != SessionPhase::Ready || native_io_blocked(session) {
        return Err(Error::new(
            ErrorCode::Unknown,
            "OpenCode session or event source outcome is unresolved",
        ));
    }
    Ok(session)
}

/// Outcome of the native prompt write: a known rejection, or an admitted
/// inbox entry awaiting its execution association.
enum PromptAdmission {
    Rejected(Value),
    Admitted(InboxUser),
}

impl OpenCodePlugin {
    pub(super) async fn command(&mut self, raw: &Value) -> Result<Value> {
        let params: AgentCommandParams = decode(raw, "OpenCode agent.command params are invalid")?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "OpenCode",
        )?;
        match &params.verb {
            AgentCommandVerb::Send => self.send_command(params).await,
            AgentCommandVerb::Configure => self.configure_command(params).await,
            AgentCommandVerb::Compact => self.compact_command(params).await,
            AgentCommandVerb::Steer => self.steer_command(params).await,
            AgentCommandVerb::Interrupt => self.interrupt_command(params).await,
            AgentCommandVerb::Approve | AgentCommandVerb::Deny | AgentCommandVerb::Answer => {
                self.reply_command(params).await
            }
            _ => Err(Error::new(
                ErrorCode::Unsupported,
                "OpenCode plugin command verb is not implemented",
            )),
        }
    }

    async fn compact_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        if params.turn_id.is_some() {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "OpenCode compaction requires an idle session",
            ));
        }
        let session = ready_session(&mut self.session, &params)?;
        let session_id = session.session_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::NativeNotDispatched,
                "OpenCode session is not bound",
            )
        })?;
        let terminal = session.events.begin_compaction(&params.command_id).await?;
        let deadline = Instant::now() + RPC_TIMEOUT;
        let receipt = match session.server.http().compact(session_id, deadline).await {
            Ok(receipt) => receipt,
            Err(HttpOutcome::Rejected { reason, .. } | HttpOutcome::NotDispatched { reason }) => {
                session.events.refuse_compaction().await?;
                return Ok(json!({"state": "rejected", "reason": reason}));
            }
            Err(HttpOutcome::Unknown { .. }) => {
                session.phase = SessionPhase::Unknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode compaction admission is unconfirmed",
                ));
            }
        };
        if receipt.session_id != session_id
            || receipt.id.trim().is_empty()
            || receipt.kind != "compaction"
            || receipt.delivery != "queue"
        {
            session.phase = SessionPhase::Unknown;
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode compaction receipt differs from the request",
            ));
        }
        let applied = match timeout_at(deadline, terminal).await {
            Ok(Ok((input, applied))) if input == receipt.id => applied,
            _ => {
                // Native message history carries a terminal fact under the
                // inbox id even when the stream leaves the command uncertain.
                if !session.events.current_status().await.is_ok_and(|status| {
                    !status.compaction_in_flight && !status.source_unknown && !status.batch_unknown
                }) {
                    session.phase = SessionPhase::Unknown;
                }
                let Some(outcome) = session
                    .server
                    .http()
                    .compaction_outcome(
                        session_id,
                        &receipt.id,
                        Instant::now() + std::time::Duration::from_secs(5),
                    )
                    .await
                    .unwrap_or(None)
                else {
                    session.phase = SessionPhase::Unknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "OpenCode compaction completion is unconfirmed",
                    ));
                };
                outcome
            }
        };
        Ok(json!({
            "state": if applied { "applied" } else { "failed" },
            "command_id": params.command_id,
            "compaction": {"completed": applied, "receipt_id": receipt.id},
        }))
    }

    /// Native `configure`: switch the retained session's model and/or
    /// effort through the installed `POST /api/session/{id}/model`
    /// setter (the effort selects the documented `Model.Ref.variant`)
    /// and prove the switch with a fresh `session.get`. A requested
    /// model or variant outside the live native catalogue is rejected
    /// before any write, never substituted. A refused write proves no
    /// effect (`rejected`); anything ambiguous after a write may have
    /// been admitted (`unknown`). The session that already runs the
    /// requested model and variant skips the write and verifies by
    /// readback, so a retried configure after an uncertain outcome is
    /// idempotent.
    async fn configure_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = ready_session(&mut self.session, &params)?;
        // Pre-write validation failures reject with proof of no effect
        // (nothing has been written yet), so the settings lane stays free.
        // Only an ambiguous outcome at or after the first write is unknown.
        let requested = match parse_configure_model(&params.args) {
            Ok(request) => request,
            Err(error) if matches!(error.code.as_str(), "invalid" | "unsupported") => {
                return Ok(json!({
                    "state": "rejected",
                    "reason": error.message,
                }));
            }
            Err(error) => return Err(error),
        };
        let session_id = session.session_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "OpenCode session identity is unresolved",
            )
        })?;
        let deadline = Instant::now() + RPC_TIMEOUT;
        // The exact catalogue row supplies effort variants when available.
        let catalogue = session
            .server
            .http()
            .list_native_models(deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeReadback,
                    format!(
                        "OpenCode configure catalogue readback failed ({})",
                        error.message
                    ),
                )
            })?;
        // The same membership rule as the start and resume paths, before
        // either one writes: a model outside the frozen
        // fragment refuses here, never after quiescing or switching.
        if let (Some(provider), Some(model)) =
            (session.local_provider.as_ref(), requested.model.as_deref())
            && !local_provider_contains(provider, model)
        {
            return Ok(json!({
                "state": "rejected",
                "reason": "OpenCode local provider does not declare the requested model",
            }));
        }
        let current = session
            .server
            .http()
            .get_session(&session_id, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode configure session read is unresolved ({})",
                        error.message
                    ),
                )
            })?;
        let current_variant = current
            .model
            .as_ref()
            .and_then(|model| model.variant.clone());
        // The switch target keeps the native fields apart end to end: an
        // explicit request supplies its provider/model pair,
        // while an effort-only configure reuses the retained native ref
        // verbatim. Routing the retained model through a joined
        // `provider/model` string and back would re-split at the first
        // slash, silently changing the selected model when the native
        // provider ID itself contains a slash.
        let Some(target_ref) =
            configure_switch_ref(requested.model.as_deref(), current.model.as_ref())?
        else {
            return Ok(json!({
                "state": "rejected",
                "reason": "OpenCode configure effort needs a session model",
            }));
        };
        // Display form only: messages and the response echo the frozen
        // pair text; the effort gate below, the switch and its echo
        // verification use the native fields, never this string. Joining
        // provider "a/b" plus model "c" into "a/b/c" and re-splitting
        // would look up provider "a", model "b/c" instead.
        let target_model = format!("{}/{}", target_ref.provider_id, target_ref.id);
        let selection = ModelSelection::new(
            &target_model,
            catalogue_entry_for(&catalogue, &target_ref.provider_id, &target_ref.id),
        );
        if let Err(error) = validate_catalogue_effort(&selection, requested.effort.as_deref()) {
            return Ok(json!({"state": "rejected", "reason": error.message}));
        }
        if let (Some(provider), Some(effort)) =
            (session.local_provider.as_ref(), requested.effort.as_deref())
            && !provider.declares_effort(&target_ref.provider_id, &target_ref.id, effort)
        {
            return Ok(json!({
                "state": "rejected",
                "reason": "OpenCode local provider model does not declare the requested effort",
            }));
        }
        // A model switch without an effort runs the server default
        // variant; otherwise the retained variant carries over.
        let target_variant = requested.effort.clone().or(if requested.model.is_some() {
            None
        } else {
            current_variant.clone()
        });
        let switch_needed = current.model.as_ref().is_none_or(|model| {
            model.provider_id != target_ref.provider_id || model.id != target_ref.id
        }) || target_variant.as_deref() != current_variant.as_deref();
        if switch_needed {
            let mut model_ref = target_ref.clone();
            model_ref.variant = target_variant.clone();
            match session
                .server
                .http()
                .switch_model(&session_id, &model_ref, deadline)
                .await
            {
                Ok(()) => {}
                Err(HttpOutcome::Rejected { reason, .. }) => {
                    return Ok(with_model_catalogue_diagnostic(
                        json!({
                            "state": "rejected",
                            "reason": reason,
                            "origin": FailureOrigin::Harness,
                            "origin_evidence": "OpenCode model switch returned a native error",
                            "where": "plugin.opencode.configure.switch_model",
                        }),
                        selection.catalogue_omits_model(),
                    ));
                }
                Err(HttpOutcome::NotDispatched { reason }) => {
                    return Ok(json!({
                        "state": "rejected",
                        "reason": format!("OpenCode model switch was not dispatched ({reason})"),
                    }));
                }
                Err(HttpOutcome::Unknown { reason }) => {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        format!("OpenCode model switch outcome is unresolved ({reason})"),
                    ));
                }
            }
        }
        // The single shared echo verification: only a readback that
        // names the requested model and variant proves the switch.
        Self::readback_session_model(
            session.server.http(),
            &session_id,
            &target_ref,
            target_variant.as_deref(),
            deadline,
            "configure",
        )
        .await?;
        let mut response = json!({
            "state": "applied",
            "model": selection.id,
            "model_verified": true,
        });
        if let Some(effort) = requested.effort {
            response["effort"] = Value::String(effort);
            response["effort_verified"] = Value::Bool(true);
        }
        Ok(with_model_catalogue_diagnostic(
            response,
            selection.catalogue_omits_model(),
        ))
    }

    async fn send_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = ready_session(&mut self.session, &params)?;
        let text = Self::admit_send_command(session, &params).await?;
        let command_id = params.command_id;
        // One deadline for admission plus association: the HTTP 200 only
        // proves inbox admission; the send applies at the exact
        // input-to-execution association on the event stream.
        let deadline = Instant::now() + RPC_TIMEOUT;
        let session_id = session.session_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "OpenCode session identity is unresolved",
            )
        })?;
        let inbox = match Self::prompt_session(session, &session_id, &text, deadline).await? {
            PromptAdmission::Rejected(value) => return Ok(value),
            PromptAdmission::Admitted(inbox) => inbox,
        };
        Self::associate_prompt_turn(
            session,
            command_id,
            &inbox.id,
            params.context.clone(),
            deadline,
        )
        .await
    }

    /// Send phase 1, admission: validate input and check idle state
    /// without native writes. Read the event task's status through the
    /// control queue, serialized behind the terminal commit: the watch
    /// snapshot still shows the finished turn when a send follows its
    /// `turn.completed` immediately.
    async fn admit_send_command(
        session: &mut AgentSession,
        params: &AgentCommandParams,
    ) -> Result<String> {
        let text = params
            .input_text()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "OpenCode send requires args.text"))?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "OpenCode input exceeds 512 KiB",
            ));
        }
        let event_status = session.events.current_status().await.map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "OpenCode event status is unavailable; the send cannot prove the turn idle",
            )
        })?;
        if let Some(reason) = event_status.failure {
            return Err(Error::new(ErrorCode::Unknown, reason));
        }
        if event_status.active_turn_id.is_some() {
            return Err(Error::new(
                ErrorCode::Busy,
                "OpenCode already has an active turn",
            ));
        }
        with_claimed_context(text, &params.context, "OpenCode")
    }

    /// Send phase 2, prompt write: admit one input natively. A known rejection
    /// settles `rejected`; anything uncertain latches the session unknown.
    async fn prompt_session(
        session: &mut AgentSession,
        session_id: &str,
        text: &str,
        deadline: Instant,
    ) -> Result<PromptAdmission> {
        let inbox = match session
            .server
            .http()
            .prompt(session_id, text, deadline)
            .await
        {
            Ok(inbox) => inbox,
            Err(HttpOutcome::Rejected { reason, .. })
            | Err(HttpOutcome::NotDispatched { reason }) => {
                return Ok(PromptAdmission::Rejected(
                    json!({"state": "rejected", "reason": reason}),
                ));
            }
            Err(HttpOutcome::Unknown { .. }) => {
                session.phase = SessionPhase::Unknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode prompt may have applied; the input will not be repeated",
                ));
            }
        };
        if inbox.session_id != session_id || inbox.id.trim().is_empty() {
            session.phase = SessionPhase::Unknown;
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode prompt answered for another session",
            ));
        }
        Ok(PromptAdmission::Admitted(inbox))
    }

    /// Send phase 3, association: bind the admitted inbox entry to its exact
    /// native execution on the event stream. Any failure is unknown: the input
    /// was admitted and is never repeated.
    async fn associate_prompt_turn(
        session: &mut AgentSession,
        command_id: String,
        inbox_id: &str,
        context: Vec<ContextItem>,
        deadline: Instant,
    ) -> Result<Value> {
        if let Err(error) = session
            .events
            .associate_inbox(command_id.clone(), inbox_id.to_owned(), context)
            .await
        {
            // The input was admitted, so a lost association is unknown even
            // when the registration itself was refused.
            let message = if native_no_write(error.code.as_str()) {
                "OpenCode prompt was admitted but its association is unknown".to_owned()
            } else {
                format!(
                    "OpenCode prompt was admitted but its association failed: {}",
                    error.message
                )
            };
            session.events.abandon_association(command_id.clone()).await;
            session.phase = SessionPhase::Unknown;
            return Err(Error::new(ErrorCode::Unknown, message));
        }
        match session
            .events
            .await_association(&command_id, deadline)
            .await
        {
            Ok(turn_id) => Ok(json!({"state": "applied", "turn_id": turn_id})),
            Err(_) => {
                session.events.abandon_association(command_id.clone()).await;
                session.phase = SessionPhase::Unknown;
                Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode prompt was admitted but its execution association is unknown",
                ))
            }
        }
    }

    /// Interrupt the exact active turn: the authoritative event-task gate
    /// binds the command first, then one `session.interrupt` write runs.
    /// `interrupted: true` applies (the `interrupted` terminal settles the
    /// turn on the stream); `false` re-checks the gate — a finished turn is
    /// stale, a still-active one contradicts the server and stays unknown.
    async fn interrupt_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = if params.owner_control {
            let session = retained_session(
                &mut self.session,
                &params.agent_id,
                params.generation,
                &params.command_id,
            )?;
            if session.phase == SessionPhase::Stopped || native_io_blocked(session) {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "OpenCode native session is closed",
                ));
            }
            session
        } else {
            ready_session(&mut self.session, &params)?
        };
        let command_id = params.command_id;
        let Some(turn_id) = params.turn_id.as_deref() else {
            let status = session
                .events
                .current_status()
                .await
                .map_err(|error| error.with_code(ErrorCode::NativeNotDispatched))?;
            return eliot_plugin::session::idle_interrupt_result(
                &command_id,
                params.owner_control
                    && session.phase == SessionPhase::Ready
                    && status.ready
                    && status.connected
                    && !status.stopped
                    && !status.compaction_in_flight
                    && status.active_command_id.is_none()
                    && status.active_turn_id.is_none()
                    && !status.source_unknown
                    && !status.batch_unknown
                    && status.failure.is_none(),
            );
        };
        if !params.owner_control {
            let live = session.events.check_turn(turn_id).await.map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "OpenCode interrupt turn check is unresolved",
                )
            })?;
            if !live {
                return Err(Error::new(
                    ErrorCode::NativeNotDispatched,
                    "OpenCode interrupt named a finished turn",
                ));
            }
        }
        let session_id = session.session_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "OpenCode session identity is unresolved",
            )
        })?;
        let outcome = session
            .server
            .http()
            .interrupt(&session_id, Instant::now() + RPC_TIMEOUT)
            .await;
        Self::finish_interrupt(session, &command_id, turn_id, outcome).await
    }

    /// Settle an interrupt after its one write: applied on
    /// `interrupted: true`, rejected when the session is provably gone,
    /// stale when the turn finished underneath, unknown otherwise. Unknown
    /// never latches the session: the turn lifecycle stays on the stream,
    /// where the snapshot reveals the truth.
    async fn finish_interrupt(
        session: &mut AgentSession,
        command_id: &str,
        turn_id: &str,
        outcome: std::result::Result<bool, HttpOutcome>,
    ) -> Result<Value> {
        match outcome {
            Ok(true) => {
                let result = json!({
                    "state": "applied",
                    "command_id": command_id,
                    "turn_id": turn_id,
                });
                Ok(result)
            }
            Ok(false) => {
                let live = match session.events.check_turn(turn_id).await {
                    Ok(live) => live,
                    // The write went out but the gate is unresolved (the
                    // event task is gone): unknown, never stale.
                    Err(_) => {
                        return Err(Error::new(
                            ErrorCode::Unknown,
                            "OpenCode interrupt turn check is unresolved",
                        ));
                    }
                };
                if live {
                    Err(Error::new(
                        ErrorCode::Unknown,
                        "OpenCode server reports no running execution but the turn is still active",
                    ))
                } else {
                    Ok(json!({
                        "state": "rejected",
                        "command_id": command_id,
                        "turn_id": turn_id,
                        "reason": "OpenCode interrupt named a finished turn",
                    }))
                }
            }
            Err(HttpOutcome::Rejected { reason, .. } | HttpOutcome::NotDispatched { reason }) => {
                let result = json!({
                    "state": "rejected",
                    "command_id": command_id,
                    "turn_id": turn_id,
                    "reason": reason,
                });
                Ok(result)
            }
            Err(HttpOutcome::Unknown { reason }) => Err(Error::new(
                ErrorCode::Unknown,
                format!("OpenCode interrupt outcome is unresolved ({reason})"),
            )),
        }
    }

    /// Steer the exact active turn: one `session.prompt` write with
    /// explicit `delivery: steer`, then the event task proves the input
    /// was delivered while the exact turn stayed active. Native joins
    /// such an input to the running turn at a step boundary; the write
    /// never opens a turn here (no send-lane association) and never emulates
    /// interruption. A finished turn is
    /// stale without a write; anything that cannot prove consumption is
    /// unknown, and a missed input is cancelled by exact id with removal
    /// proven by inbox-list absence plus a stream-observed cancel —
    /// anything unproven latches the session unknown so no later send
    /// dispatches behind the unresolved input.
    async fn steer_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = ready_session(&mut self.session, &params)?;
        let text = match params.input_text() {
            Some(text) => text.to_owned(),
            None => {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "OpenCode steer requires args.text",
                ));
            }
        };
        let command_id = params.command_id;
        let turn_id = params.turn_id;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "OpenCode input exceeds 512 KiB",
            ));
        }
        let Some(turn_id) = turn_id else {
            return Err(Error::new(
                ErrorCode::StaleTurn,
                "OpenCode steer requires the exact turn id",
            ));
        };
        let live = match session.events.check_turn(&turn_id).await {
            Ok(live) => live,
            // The gate itself is unresolved (the event task is gone): the
            // turn may still be live, so this is unknown, never stale.
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode steer turn check is unresolved",
                ));
            }
        };
        if !live {
            return Err(Error::new(
                ErrorCode::NativeNotDispatched,
                "OpenCode steer named a finished turn",
            ));
        }
        let session_id = session.session_id.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "OpenCode session identity is unresolved",
            )
        })?;
        let deadline = Instant::now() + RPC_TIMEOUT;
        let inbox = match session
            .server
            .http()
            .prompt_with_delivery(&session_id, &text, Some("steer"), deadline)
            .await
        {
            Ok(inbox) => {
                if inbox.session_id != session_id || inbox.id.trim().is_empty() {
                    session.phase = SessionPhase::Unknown;
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "OpenCode steer answered for another session",
                    ));
                }
                inbox
            }
            Err(HttpOutcome::Rejected { reason, .. })
            | Err(HttpOutcome::NotDispatched { reason }) => {
                let result = json!({
                    "state": "rejected",
                    "command_id": command_id,
                    "turn_id": turn_id,
                    "reason": reason,
                });
                return Ok(result);
            }
            Err(HttpOutcome::Unknown { reason }) => {
                // The input may have been admitted without an inbox id to
                // watch or cancel: latch unknown like the send path and
                // never re-send (the control binding stays).
                session.phase = SessionPhase::Unknown;
                return Err(Error::new(
                    ErrorCode::Unknown,
                    format!("OpenCode steer outcome is unresolved ({reason})"),
                ));
            }
        };
        let verdict = match session
            .events
            .watch_steer(command_id.clone(), turn_id.clone(), inbox.id.clone())
            .await
        {
            Ok(verdict) => verdict,
            Err(_) => {
                return Err(Self::settle_steer_unproven(
                    session,
                    &session_id,
                    &inbox.id,
                    "OpenCode steer was admitted but its consumption cannot be proven",
                )
                .await);
            }
        };
        match timeout_at(deadline, verdict).await {
            Ok(Ok(SteerVerdict::Applied)) => {
                let result = json!({
                    "state": "applied",
                    "command_id": command_id,
                    "turn_id": turn_id,
                });
                Ok(result)
            }
            Ok(Ok(SteerVerdict::Missed)) => Err(Self::settle_steer_unproven(
                session,
                &session_id,
                &inbox.id,
                "OpenCode steer missed its turn; the input did not join the exact turn",
            )
            .await),
            Ok(Err(_)) | Err(_) => {
                session.events.abandon_steer(command_id.clone()).await;
                Err(Self::settle_steer_unproven(
                    session,
                    &session_id,
                    &inbox.id,
                    "OpenCode steer consumption is unproven",
                )
                .await)
            }
        }
    }

    /// Settle a steer whose exact-turn consumption is unproven: cancel the
    /// exact inbox id (best effort; the native 204 also covers the
    /// no-op), then prove removal before letting the session continue.
    /// Removal is proven only by absence from the inbox-list readback
    /// plus a stream-observed cancel with no delivery. Anything else —
    /// still pending, delivered into later work, failed readback, or an
    /// unanswered stream record — latches the session unknown so the
    /// router cannot dispatch a later send or Goal behind the unresolved
    /// native input. The steer itself is always unknown.
    async fn settle_steer_unproven(
        session: &mut AgentSession,
        session_id: &str,
        inbox_id: &str,
        message: &str,
    ) -> Error {
        let deadline = Instant::now() + RPC_TIMEOUT;
        let _ = session
            .server
            .http()
            .cancel_inbox(session_id, inbox_id, deadline)
            .await;
        let removed = Self::steer_input_removed(session, session_id, inbox_id).await;
        let settlement = settle_unproven_input(removed, message);
        if settlement.latch_unknown {
            session.phase = SessionPhase::Unknown;
        }
        settlement.error
    }

    /// Removal proof for one steered inbox id: absent from the pending
    /// list, never delivered on the stream, and cancelled on the stream.
    /// Every other combination (including any failed read) is unproven.
    async fn steer_input_removed(session: &AgentSession, session_id: &str, inbox_id: &str) -> bool {
        let pending = match session
            .server
            .http()
            .list_inbox(session_id, Instant::now() + RPC_TIMEOUT)
            .await
        {
            Ok(items) => items,
            Err(_) => return false,
        };
        if pending
            .iter()
            .any(|item| item.get("id").and_then(Value::as_str) == Some(inbox_id))
        {
            return false;
        }
        match session.events.check_inbox(inbox_id).await {
            Ok(InboxRecord {
                delivered: false,
                cancelled: true,
            }) => true,
            Ok(_) | Err(_) => false,
        }
    }

    /// Reply to one exact retained native request. The event task stages
    /// the choice against the current offer and performs the native write.
    async fn reply_command(&mut self, params: AgentCommandParams) -> Result<Value> {
        let session = ready_session(&mut self.session, &params)?;
        let (Some(turn_id), Some(request_id)) = (
            params.turn_id,
            params.request_id.filter(|id| !id.is_empty()),
        ) else {
            return Err(Error::new(
                ErrorCode::NotFound,
                "OpenCode reply requires the exact turn and request ids",
            ));
        };
        match session
            .events
            .reply_request(
                params.command_id,
                request_id,
                turn_id,
                params.verb.as_str().to_owned(),
                params.args,
            )
            .await
        {
            Ok(result) => Ok(result),
            Err(error) => {
                // These native offer guards ran before the reply write.
                if matches!(
                    error.code.as_str(),
                    "not_found" | "stale_turn" | "rejected" | "busy"
                ) || native_no_write(error.code.as_str())
                {
                    return Ok(json!({
                        "state": "rejected",
                        "reason": error.code,
                        "message": error.message,
                    }));
                }
                Err(Error::new(
                    ErrorCode::Unknown,
                    format!("OpenCode reply outcome is unresolved ({})", error.message),
                ))
            }
        }
    }
}

use super::*;

/// How the decide RPC settled before view qualification: a clean admission
/// ack still needs view proof, while an ambiguous outcome additionally
/// carries the RPC error code and the reason to keep if unproven.
enum DecideRpcOutcome<'a> {
    Admitted,
    Ambiguous {
        error_code: Option<i64>,
        unproven_reason: &'a str,
    },
}

/// One decide awaiting view qualification: the exact sent binding plus the
/// control identities the result is settled under.
struct DecideQualification<'a> {
    command_id: &'a str,
    request_id: &'a str,
    turn_id: &'a str,
    capture: &'a DecideCapture,
    deadline: Instant,
    rpc: DecideRpcOutcome<'a>,
}

/// Attach the whitelisted decide diagnostics to a control outcome: the
/// numeric native error code when the RPC itself errored, and the
/// resolved-decider booleans when a terminal resolution was observed.
/// Nothing else is ever attached: no raw errors, payloads, or ids.
fn with_decide_diag(mut outcome: Value, error_code: Option<i64>, diag: &DecideViewDiag) -> Value {
    if let Some(fields) = outcome.as_object_mut() {
        if let Some(code) = error_code {
            fields.insert("native_error_code".to_owned(), Value::from(code));
        }
        if diag.resolved_seen {
            fields.insert(
                "resolved_decider_present".to_owned(),
                Value::from(diag.decider_present),
            );
            fields.insert(
                "resolved_decider_match".to_owned(),
                Value::from(diag.decider_match),
            );
        }
    }
    outcome
}

impl EventProcessor {
    /// Pump live native frames through the existing frame path while an
    /// `approval/decide` control result stays unqualified, watching for the
    /// authoritative view proof of this exact decide: a terminal resolution
    /// naming our native command id, or — only after a clean admission ack —
    /// an offer that advanced past our decided requirement. Every drained
    /// frame is processed normally in arrival order (`handle_frame` first);
    /// nothing is dropped and no pre-parse of the frame is consulted.
    /// Proof is recorded only by the owning paths (`resolve_approval`,
    /// `refresh_approval`, `process_request`) after their own successful
    /// validation and required persistence, and read only after that frame
    /// has been handled. A rejected frame, a gap, or a failed persistence
    /// therefore never counts as Applied. Returns true once the decide is
    /// proven applied. The single absolute deadline (captured before the
    /// write, never renewed) and stream EOF both end the wait unproven.
    async fn pump_decide_proof(
        &mut self,
        capture: &DecideCapture,
        deadline: Instant,
        admission_proven: bool,
        diag: &mut DecideViewDiag,
    ) -> bool {
        self.active_decide = Some(capture.clone());
        self.active_decide_admission = admission_proven;
        self.frame_decide_proof = false;
        self.frame_decide_decisive = false;
        self.frame_decide_diag = DecideViewDiag::default();
        let proven = 'outer: loop {
            while Instant::now() < deadline {
                let Some(frame) = self.inbox.try_recv() else {
                    break;
                };
                let frame_proven = self.pump_one_decide_frame(frame, diag).await;
                if frame_proven {
                    break 'outer true;
                }
                if self.frame_decide_decisive {
                    break 'outer false;
                }
            }
            if Instant::now() >= deadline {
                break false;
            }
            match timeout_at(deadline, self.inbox.recv()).await {
                Ok(Some(frame)) => {
                    let frame_proven = self.pump_one_decide_frame(frame, diag).await;
                    if frame_proven {
                        break true;
                    }
                    if self.frame_decide_decisive {
                        break false;
                    }
                }
                _ => break false,
            }
        };
        self.active_decide = None;
        self.active_decide_admission = false;
        self.frame_decide_proof = false;
        self.frame_decide_decisive = false;
        proven
    }

    /// Handle one pumped frame in arrival order and merge any proof/diag
    /// the owning path recorded for that exact frame. Returns true only
    /// when the owning path proved this decide applied.
    async fn pump_one_decide_frame(
        &mut self,
        frame: NativeFrame,
        diag: &mut DecideViewDiag,
    ) -> bool {
        self.frame_decide_proof = false;
        self.frame_decide_decisive = false;
        self.frame_decide_diag = DecideViewDiag::default();
        // Decide pumps already run inside control processing, so the frame
        // path must not re-enter the live queues here.
        let _ = self.handle_frame(Some(frame)).await;
        self.report_gap_if_queue_empty(self.inbox.is_empty()).await;
        if self.frame_decide_diag.resolved_seen {
            diag.resolved_seen = true;
            diag.decider_present = self.frame_decide_diag.decider_present;
            diag.decider_match = self.frame_decide_diag.decider_match;
            diag.resolved_decisive = true;
        }
        self.frame_decide_proof
    }

    /// Record non-terminal offer proof from an owning path: only with
    /// admission proven, on the exact captured session/turn/approval, and
    /// only when the owning refreshed offer is strictly past the decided
    /// requirement. Callers invoke this only after their own successful
    /// validation (and, where they persist, successful persistence).
    pub(super) fn note_decide_offer_proof(
        &mut self,
        session_id: &str,
        turn_id: &str,
        approval_id: &str,
        offer_seq: i64,
    ) {
        let Some(capture) = self.active_decide.clone() else {
            return;
        };
        if !self.active_decide_admission {
            return;
        }
        if capture.session_id != session_id
            || capture.turn_id != turn_id
            || capture.approval_id != approval_id
        {
            return;
        }
        if offer_seq > capture.decided_seq {
            self.frame_decide_proof = true;
        }
    }

    /// Record terminal-resolution proof/diag from `resolve_approval`, only
    /// after its commit succeeded and the entry was removed. A resolution
    /// that does not name our native decide id is decisive the other way.
    pub(super) fn note_decide_resolved(
        &mut self,
        session_id: &str,
        turn_id: &str,
        approval_id: &str,
        decided_by: Option<&str>,
        bound_to_ours: bool,
    ) {
        let Some(capture) = self.active_decide.clone() else {
            return;
        };
        if capture.session_id != session_id
            || capture.turn_id != turn_id
            || capture.approval_id != approval_id
        {
            return;
        }
        self.frame_decide_diag.resolved_seen = true;
        self.frame_decide_diag.decider_present = decided_by.is_some_and(|id| !id.trim().is_empty());
        self.frame_decide_diag.decider_match =
            resolved_decider_matches(decided_by, &capture.native_command_id);
        self.frame_decide_diag.resolved_decisive = true;
        self.frame_decide_decisive = true;
        self.frame_decide_proof = bound_to_ours && self.frame_decide_diag.decider_match;
    }

    pub(super) async fn reply_request(
        &mut self,
        command_id: &str,
        request_id: &str,
        turn_id: &str,
        verb: &str,
        args: &Value,
    ) -> Result<Value> {
        if command_id.trim().is_empty() || request_id.trim().is_empty() || turn_id.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Muse request reply requires exact command, request, and turn ids",
            ));
        }
        let Some(entry) = self.pending_requests.get_mut(request_id) else {
            return Ok(rejected_control("Muse request is no longer pending"));
        };
        if entry.request.turn_id != turn_id {
            return Ok(rejected_control(
                "Muse request reply does not match the captured turn",
            ));
        }
        if self.status.active_turn_id.as_deref() != Some(turn_id) {
            return Ok(rejected_control(
                "Muse request is no longer attached to the active turn",
            ));
        }
        match entry.reply_state {
            NativeReplyState::Writing | NativeReplyState::Unknown => {
                return Ok(unknown_control(
                    "Muse request reply outcome is unresolved and will not be repeated",
                ));
            }
            NativeReplyState::Written => {
                return Ok(rejected_control(
                    "Muse request already has a native decision and awaits resolution",
                ));
            }
            NativeReplyState::Available => {}
        }
        let Some(session_id) = self.status.session_id.clone() else {
            return Ok(rejected_control(
                "Muse request session is no longer writable",
            ));
        };
        if self.status.stopped {
            return Ok(rejected_control(
                "Muse request session is no longer writable",
            ));
        }
        // The native idempotency handle is minted here, before the write: a
        // lost reply leaves the outcome unknown and the decision is never
        // written a second time under another id.
        let native_command_id = crate::host::new_command_id();
        let reply = match reply_for(&entry.request, verb, args, &native_command_id, &session_id) {
            Ok(reply) => reply,
            Err(error) => return Ok(rejected_control(&error.message)),
        };
        let params = reply.params;
        let expected_native_id = match reply.method {
            "approval/decide" => params.get("approvalId").and_then(Value::as_str),
            _ => params.get("userInputId").and_then(Value::as_str),
        }
        .unwrap_or_default()
        .to_owned();
        let decided_offer_seq = (reply.method == "approval/decide")
            .then(|| {
                params
                    .get("requirementId")
                    .and_then(|value| value.get("sourceIndex"))
                    .and_then(Value::as_i64)
            })
            .flatten();
        let is_decide = reply.method == "approval/decide";
        // View qualification needs the exact sent binding. It is read from
        // the same validated values the reply was built from, so it cannot
        // be missing; anything else leaves the request available pre-write.
        let capture: Option<DecideCapture> = if !is_decide {
            None
        } else {
            let (Some(approval_id), Some(sent_session), Some(seq)) = (
                params.get("approvalId").and_then(Value::as_str),
                params.get("sessionId").and_then(Value::as_str),
                decided_offer_seq,
            ) else {
                return Ok(rejected_control(
                    "Muse request reply binding could not be captured",
                ));
            };
            Some(DecideCapture {
                session_id: sent_session.to_owned(),
                turn_id: turn_id.to_owned(),
                approval_id: approval_id.to_owned(),
                decided_seq: seq,
                native_command_id: native_command_id.clone(),
            })
        };
        let request = entry.request.clone();
        entry.reply_state = NativeReplyState::Writing;
        entry.reply_native_command_id = Some(native_command_id.clone());
        if is_decide {
            // The view-wait below may resolve while this RPC is outstanding;
            // the outstanding Eliot command must already be recorded so the
            // resolution can bind it.
            entry.reply_command_id = Some(command_id.to_owned());
        }
        // ONE absolute deadline, captured before the write and carried
        // through the RPC and the view wait alike: never renewed.
        let deadline = Instant::now() + EVENT_DEADLINE;
        let acknowledged = match self
            .inbox
            .await_reply(self.native.call(reply.method, params, deadline))
            .await
        {
            Ok(ack) => ack,
            Err(error)
                if native_no_write(error.code.as_str())
                    || error.code == ErrorCode::NativeRejected =>
            {
                // Proven not admitted (transport never wrote, or a
                // schema-documented pre-admission/validation error): the
                // request stays available for a later reply.
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Available;
                    entry.reply_command_id = None;
                    entry.reply_native_command_id = None;
                }
                return Ok(rejected_control("Muse request reply was not admitted"));
            }
            Err(error) => {
                let error_code = native_error_code(&error);
                if !is_decide {
                    if let Some(entry) = self.pending_requests.get_mut(request_id) {
                        entry.reply_state = NativeReplyState::Unknown;
                        entry.reply_command_id = Some(command_id.to_owned());
                    }
                    return Ok(unknown_control(
                        "Muse request reply may have been dispatched; it will not be repeated",
                    ));
                }
                let Some(capture) = capture else {
                    if let Some(entry) = self.pending_requests.get_mut(request_id) {
                        entry.reply_state = NativeReplyState::Unknown;
                        entry.reply_command_id = Some(command_id.to_owned());
                    }
                    let _ = self
                        .record_gap("Muse decide binding could not be captured")
                        .await;
                    return Ok(unknown_control(
                        "Muse request reply binding is unresolved and will not be repeated",
                    ));
                };
                return self
                    .qualify_decide(
                        DecideQualification {
                            command_id,
                            request_id,
                            turn_id,
                            capture: &capture,
                            deadline,
                            rpc: DecideRpcOutcome::Ambiguous {
                                error_code,
                                unproven_reason:
                                    "Muse request reply may have been dispatched; it will not be repeated",
                            },
                        },
                    )
                    .await;
            }
        };
        // Admission proves nothing by itself (the ack echoes the command
        // id, not the decision): the ack must echo the exact submitted
        // command id, the acceptance status, and the exact decided request
        // id.
        let acked = match reply.method {
            "approval/decide" => serde_json::from_value::<NativeApprovalDecideResult>(acknowledged)
                .ok()
                .is_some_and(|ack| {
                    ack.command_id == native_command_id
                        && ack.status == "accepted"
                        && ack.approval_id == expected_native_id
                }),
            "userInput/answer" => {
                serde_json::from_value::<NativeUserInputAnswerResult>(acknowledged)
                    .ok()
                    .is_some_and(|ack| {
                        ack.command_id == native_command_id
                            && ack.status == "accepted"
                            && ack.user_input_id == expected_native_id
                    })
            }
            _ => serde_json::from_value::<NativeUserInputCancelResult>(acknowledged)
                .ok()
                .is_some_and(|ack| {
                    ack.command_id == native_command_id
                        && ack.status == "accepted"
                        && ack.user_input_id == expected_native_id
                }),
        };
        if !is_decide {
            if !acked {
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Unknown;
                    entry.reply_command_id = Some(command_id.to_owned());
                }
                return Ok(unknown_control(
                    "Muse request reply did not acknowledge the exact submitted command",
                ));
            }
            if let Some(entry) = self.pending_requests.get_mut(request_id) {
                entry.reply_state = NativeReplyState::Written;
                entry.reply_command_id = Some(command_id.to_owned());
                entry.reply_native_command_id = None;
            }
            return Ok(request_reply_applied(
                command_id,
                &request.id,
                &request.turn_id,
            ));
        }
        let Some(capture) = capture else {
            if let Some(entry) = self.pending_requests.get_mut(request_id) {
                entry.reply_state = NativeReplyState::Unknown;
                entry.reply_command_id = Some(command_id.to_owned());
            }
            let _ = self
                .record_gap("Muse decide binding could not be captured")
                .await;
            return Ok(unknown_control(
                "Muse request reply binding is unresolved and will not be repeated",
            ));
        };
        // A decide is Applied only on authoritative view proof, never from
        // the admission ack alone; a malformed ack qualifies like an
        // ambiguous RPC error (a resolution naming our decide still proves
        // the write applied).
        if acked {
            self.qualify_decide(DecideQualification {
                command_id,
                request_id,
                turn_id,
                capture: &capture,
                deadline,
                rpc: DecideRpcOutcome::Admitted,
            })
            .await
        } else {
            self.qualify_decide(
                DecideQualification {
                    command_id,
                    request_id,
                    turn_id,
                    capture: &capture,
                    deadline,
                    rpc: DecideRpcOutcome::Ambiguous {
                        error_code: None,
                        unproven_reason:
                            "Muse request reply did not acknowledge the exact submitted command",
                    },
                },
            )
            .await
        }
    }

    /// Settle one written decide against the authoritative view stream: pump
    /// live frames through the existing frame path until this exact decide is
    /// proven applied, proven otherwise decided, the stream ends, or the
    /// single carried deadline expires. Proven terminal proof removed the
    /// entry via the pumped resolution; proven nonterminal proof only
    /// refreshed it, so the stage is consumed here (mirroring the update
    /// reset, which cannot fire while Writing) and the consumed offer is
    /// persisted for the owner projection and the stage gate; if that
    /// required persistence fails or gaps, the result is Unknown, never
    /// Applied. Unproven outcomes stay honest and fenced: an
    /// admitted-but-unproven write stays Unknown with both the Core and
    /// native bindings retained, so only a late resolution naming this
    /// exact native decide id can bind it (otherwise it closes unbound);
    /// an ambiguous write likewise stays fenced unknown. Never resends,
    /// never rearms Unknown.
    async fn qualify_decide(&mut self, qualification: DecideQualification<'_>) -> Result<Value> {
        let DecideQualification {
            command_id,
            request_id,
            turn_id,
            capture,
            deadline,
            rpc,
        } = qualification;
        let admission_proven = matches!(rpc, DecideRpcOutcome::Admitted);
        let mut diag = DecideViewDiag::default();
        let proven = self
            .pump_decide_proof(capture, deadline, admission_proven, &mut diag)
            .await;
        if proven {
            if let Some(refreshed) = self
                .pending_requests
                .get(request_id)
                .map(|entry| entry.request.clone())
            {
                let live_turn =
                    self.status.active_turn_id.as_deref() == Some(refreshed.turn_id.as_str());
                if live_turn {
                    // The pumped update could not persist while Writing, so
                    // this is the required persistence for non-terminal
                    // proof (terminal proof already removed the entry and
                    // persisted its resolution in the owning path). A
                    // failed or gapped persistence is never Applied.
                    let persisted = matches!(self.commit_offer_update(&refreshed).await, Ok(true));
                    if !persisted {
                        if let Some(entry) = self.pending_requests.get_mut(request_id) {
                            entry.reply_state = NativeReplyState::Unknown;
                            entry.reply_command_id = Some(command_id.to_owned());
                        }
                        let error_code = match rpc {
                            DecideRpcOutcome::Admitted => None,
                            DecideRpcOutcome::Ambiguous { error_code, .. } => error_code,
                        };
                        return Ok(with_decide_diag(
                            unknown_control(
                                "Muse consumed offer update was not persisted; it will not be repeated",
                            ),
                            error_code,
                            &diag,
                        ));
                    }
                }
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Available;
                    entry.reply_command_id = None;
                    entry.reply_native_command_id = None;
                }
            }
            let outcome = json!({
                "state": "applied",
                "command_id": command_id,
                "request_id": request_id,
                "turn_id": turn_id,
                "decided_offer_seq": capture.decided_seq,
            });
            let error_code = match rpc {
                DecideRpcOutcome::Admitted => None,
                DecideRpcOutcome::Ambiguous { error_code, .. } => error_code,
            };
            return Ok(with_decide_diag(outcome, error_code, &diag));
        }
        match rpc {
            DecideRpcOutcome::Admitted => {
                // Unproven after admission: stay Unknown with both the Core
                // command id and the native decide id retained. Storing
                // Written and clearing the native id would let a later
                // missing/foreign `decidedByCommandId` bind this write at
                // resolution time; Unknown requires exact late proof and
                // otherwise closes unbound. Never replayed or rearmed.
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Unknown;
                    entry.reply_command_id = Some(command_id.to_owned());
                }
                Ok(with_decide_diag(
                    unknown_control(
                        "Muse request reply was admitted but its decision is unproven; it will not be repeated",
                    ),
                    None,
                    &diag,
                ))
            }
            DecideRpcOutcome::Ambiguous {
                error_code,
                unproven_reason,
            } => {
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Unknown;
                    entry.reply_command_id = Some(command_id.to_owned());
                }
                Ok(with_decide_diag(
                    unknown_control(unproven_reason),
                    error_code,
                    &diag,
                ))
            }
        }
    }
}

use super::*;

const MAX_PENDING_REQUESTS: usize = 128;

const RESOLVED_REQUEST_HISTORY: usize = 128;

impl EventProcessor {
    /// Server-initiated must-answer requests. `approval/request` and
    /// `userInput/request` are presented (transport receipt `{}`) and opened
    /// durably; the decision/answer travels later as `approval/decide`,
    /// `userInput/answer` or `userInput/cancel` on the command lane. Unknown
    /// methods are rejected with a typed error, never an invented default
    /// reply, and gap the source: the native turn may be waiting on a request
    /// this slice cannot present.
    pub(super) async fn process_request(
        &mut self,
        id: Value,
        method: String,
        params: Value,
    ) -> Result<()> {
        let session_id =
            self.status.session_id.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Unknown, "Muse request has no owned session")
            })?;
        if retained_unknown_exempt(&self.status, &params) {
            // Re-issued request for the retained unknown turn: receipt it
            // and drop it as an orphan. Never answered; the turn stays
            // unknown for Owner resolution.
            if let Some(native_id) = orphan_request_id(&method, &params) {
                self.expected_requests.remove(native_id.as_str());
            }
            let _ = self
                .native
                .reply_server_request(id, json!({}), Instant::now() + EVENT_DEADLINE)
                .await;
            return Ok(());
        }
        let turn_id =
            self.status.active_turn_id.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Unknown, "Muse request has no associated turn")
            })?;
        let session_id_owned = session_id.to_owned();
        let request = match describe_request(&method, &params, session_id, turn_id) {
            Ok(request) => request,
            Err(error) if error.code == ErrorCode::SourceIntegrity => {
                // A scope mismatch for a resume-expected id is a routine
                // orphan (the dead generation's turn): receipt it and drop it
                // instead of gapping the source for another generation's past.
                if let Some(native_id) = orphan_request_id(&method, &params)
                    && self.expected_requests.remove(native_id.as_str())
                {
                    // The receipt is fire-and-forget by protocol: a lost
                    // write just means the host re-issues the orphan later,
                    // which drops the same way.
                    let _ = self
                        .native
                        .reply_server_request(id, json!({}), Instant::now() + EVENT_DEADLINE)
                        .await;
                    return Ok(());
                }
                let gap_reason = native_request_gap_reason(
                    &method,
                    error.code.as_str(),
                    &params,
                    session_id,
                    turn_id,
                    self.status.active_turn_id.is_some(),
                );
                return self
                    .reject_request(id, &method, &params, error, gap_reason)
                    .await;
            }
            Err(error) => {
                let gap_reason = native_request_gap_reason(
                    &method,
                    error.code.as_str(),
                    &params,
                    session_id,
                    turn_id,
                    self.status.active_turn_id.is_some(),
                );
                return self
                    .reject_request(id, &method, &params, error, gap_reason)
                    .await;
            }
        };
        // The receipt acknowledges presentation only (SS5.3.3): it changes no
        // state and the decision travels as a command.
        if self
            .native
            .reply_server_request(id.clone(), json!({}), Instant::now() + EVENT_DEADLINE)
            .await
            .is_err()
        {
            self.defer_gap("Muse native request receipt was not written");
            return Ok(());
        }
        let request_id = request.id.clone();
        if let Some(native_id) = pending_native_id(&request)
            && self.resolved_native_ids.contains(native_id)
        {
            self.observe();
            return self
                .record_gap("Muse native request was re-issued after its resolution")
                .await;
        }
        // Re-issue of a retained open: an identical offer is idempotent, a
        // changed approval offer replaces the in-memory snapshot (the Store
        // keeps the opened snapshot; replies always decide from the refreshed
        // offer and its current requirement).
        let reissued = self.pending_requests.contains_key(&request_id);
        if reissued {
            let policy = SecretPolicy::new(self.secrets.iter().cloned());
            let same = request.kind != "approval"
                || self
                    .pending_requests
                    .get(&request_id)
                    .is_some_and(|existing| {
                        same_approval_offer(&existing.request.details, &params, &policy)
                    });
            let observed = self.observe();
            let (prior, newer) = self
                .pending_requests
                .get(&request_id)
                .map(|existing| {
                    (
                        existing.reply_state,
                        !same && is_newer_approval_requirement(&existing.request.details, &params),
                    )
                })
                .unwrap_or((NativeReplyState::Available, false));
            if same || !newer {
                if let Some(existing) = self.pending_requests.get_mut(&request_id) {
                    existing.observed_at = observed;
                }
                if let Some(native_id) = orphan_request_id(&method, &params) {
                    self.expected_requests.remove(native_id.as_str());
                }
                return Ok(());
            }
            let refreshed = if let Some(existing) = self.pending_requests.get_mut(&request_id) {
                existing.observed_at = observed;
                if refresh_offer_from_raw(&mut existing.request.details, &params).is_err() {
                    None
                } else {
                    if existing.reply_state == NativeReplyState::Written {
                        existing.reply_state = NativeReplyState::Available;
                        existing.reply_command_id = None;
                        existing.reply_native_command_id = None;
                    }
                    Some(existing.request.clone())
                }
            } else {
                None
            };
            let Some(refreshed) = refreshed else {
                return self
                    .record_gap("Muse re-issued approval omitted its refreshed offer")
                    .await;
            };
            if matches!(
                prior,
                NativeReplyState::Available | NativeReplyState::Written
            ) && !self.commit_offer_update(&refreshed).await?
            {
                return Ok(());
            }
            if let (Some(seq), Some(approval_id)) = (
                refreshed.details.get("offer_seq").and_then(Value::as_i64),
                refreshed.details.get("approval_id").and_then(Value::as_str),
            ) {
                self.note_decide_offer_proof(
                    session_id_owned.as_str(),
                    refreshed.turn_id.as_str(),
                    approval_id,
                    seq,
                );
            }
            if let Some(native_id) = orphan_request_id(&method, &params) {
                self.expected_requests.remove(native_id.as_str());
            }
            return Ok(());
        }
        if self.pending_requests.len() >= MAX_PENDING_REQUESTS {
            self.defer_gap("Muse pending native request bound was exceeded");
            return Ok(());
        }
        let command_id = self.status.active_command_id.clone();
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        let Ok((public_kind, public_details)) = public_request_view(&request) else {
            self.defer_gap("Muse public request view could not be normalized");
            return Ok(());
        };
        let mut data = json!({
            "request_id": request.id,
            "turn_id": request.turn_id,
            "kind": public_kind,
            "details": policy.redacted_values(public_details),
        });
        if let Some(command_id) = command_id {
            data["command_id"] = json!(command_id);
        }
        if request.kind == "approval"
            && let Some(raw_args) = params.get("rawArgs").and_then(Value::as_str)
            && let Ok(input) = serde_json::from_str::<Value>(raw_args)
            && let Some(command) = input.get("command").and_then(Value::as_str)
        {
            data[eliot_core::COMMAND_GUARD_CONTEXT_FIELD] = json!({"commands": [command]});
        }
        if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
            self.defer_gap("Muse normalized request exceeded the persisted-event bound");
            return Ok(());
        }
        let native_id = match request_event_id(&request_id, "request.opened", "muse", "Muse") {
            Ok(native_id) => native_id,
            Err(_) => {
                self.defer_gap("Muse native request event identity exceeded its bound");
                return Ok(());
            }
        };
        self.commit_event("request.opened", native_id, data).await?;
        let open_proof: Option<(String, i64, String)> = if request.kind == "approval" {
            match (
                request.details.get("offer_seq").and_then(Value::as_i64),
                request.details.get("approval_id").and_then(Value::as_str),
            ) {
                (Some(seq), Some(approval_id)) => {
                    Some((request.turn_id.clone(), seq, approval_id.to_owned()))
                }
                _ => None,
            }
        } else {
            None
        };
        let observed = self.observe();
        if let Some(native_id) = pending_native_id(&request) {
            self.native_index
                .insert(native_id.to_owned(), request_id.clone());
            self.expected_requests.remove(native_id);
        }
        self.pending_requests.insert(
            request_id.clone(),
            PendingNativeRequest {
                request,
                reply_command_id: None,
                reply_native_command_id: None,
                reply_state: NativeReplyState::Available,
                observed_at: observed,
            },
        );
        if let Some((open_turn, seq, approval_id)) = open_proof {
            self.note_decide_offer_proof(
                session_id_owned.as_str(),
                open_turn.as_str(),
                approval_id.as_str(),
                seq,
            );
        }
        Ok(())
    }

    async fn reject_request(
        &mut self,
        id: Value,
        method: &str,
        params: &Value,
        error: Error,
        gap_reason: String,
    ) -> Result<()> {
        let rejected = self
            .native
            .reject_unsupported_request(id, method, params, Instant::now() + EVENT_DEADLINE)
            .await;
        if error.code == ErrorCode::Unsupported {
            // Unknown request family: rejected with a typed error, and the
            // source gaps — the native turn may be waiting on a request this
            // slice cannot present.
            self.defer_gap("Muse native request method is not connected");
        } else if rejected.is_err() {
            self.defer_gap("Muse native request rejection was not written");
        } else {
            self.defer_gap(gap_reason);
        }
        Ok(())
    }

    /// Adopt pulled snapshot entries. Entries that bind to the live turn are
    /// opened; entries for any other turn are stashed until a turn associates
    /// (then adopted or dropped as orphans). A newer stream resolution always
    /// wins over stale snapshot data: terminally resolved ids are never
    /// re-adopted, and an id dropped after the snapshot capture stays dropped.
    pub(super) async fn adopt_pulled(
        &mut self,
        entries: Vec<PendingRequest>,
        expected: Vec<String>,
        capture: u64,
        snapshot_had_undecodable: bool,
    ) -> Result<()> {
        // The pull landed but at least one entry could not be described: an
        // explicit gap records the missing presentation instead of silently
        // dropping it. Adoption runs after readiness, so this never fails the
        // resume (a gap acknowledgement failure is ignored the same way).
        if snapshot_had_undecodable {
            let _ = self
                .record_gap("Muse pulled request snapshot contained an undecodable entry")
                .await;
        }
        for id in expected.into_iter().take(MAX_PENDING_REQUESTS) {
            if !id.trim().is_empty() {
                self.expected_requests.insert(id);
            }
        }
        for entry in entries {
            if self.pending_requests.contains_key(&entry.id)
                || self.snapshot_superseded(&entry, capture)
            {
                continue;
            }
            if self
                .status
                .active_turn_id
                .as_deref()
                .is_some_and(|active| active == entry.turn_id)
            {
                self.open_pulled_entry(entry).await?;
            } else if self.stashed_entries.len() < MAX_PENDING_REQUESTS {
                self.stashed_entries.push(StashedPending {
                    request: entry,
                    capture,
                });
            }
        }
        Ok(())
    }

    /// Whether a pulled snapshot entry lost to a newer stream observation: a
    /// terminal resolution always wins, and a drop newer than the snapshot
    /// capture wins too.
    fn snapshot_superseded(&self, entry: &PendingRequest, capture: u64) -> bool {
        pending_native_id(entry).is_some_and(|native_id| {
            self.resolved_native_ids.contains(native_id)
                || self
                    .dropped_native_at
                    .get(native_id)
                    .is_some_and(|dropped_at| *dropped_at > capture)
        })
    }

    async fn open_pulled_entry(&mut self, entry: PendingRequest) -> Result<()> {
        if self.pending_requests.len() >= MAX_PENDING_REQUESTS {
            self.defer_gap("Muse pending native request bound was exceeded");
            return Ok(());
        }
        let command_id = self.status.active_command_id.clone();
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        let Ok((public_kind, public_details)) = public_request_view(&entry) else {
            self.defer_gap("Muse public request view could not be normalized");
            return Ok(());
        };
        let mut data = json!({
            "request_id": entry.id,
            "turn_id": entry.turn_id,
            "kind": public_kind,
            "details": policy.redacted_values(public_details),
        });
        if let Some(command_id) = command_id {
            data["command_id"] = json!(command_id);
        }
        if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
            self.defer_gap("Muse pulled request exceeded the persisted-event bound");
            return Ok(());
        }
        let native_id = match request_event_id(&entry.id, "request.opened", "muse", "Muse") {
            Ok(native_id) => native_id,
            Err(_) => {
                self.defer_gap("Muse native request event identity exceeded its bound");
                return Ok(());
            }
        };
        let request_id = entry.id.clone();
        self.commit_event("request.opened", native_id, data).await?;
        let observed = self.observe();
        if let Some(native_id) = pending_native_id(&entry) {
            self.native_index
                .insert(native_id.to_owned(), request_id.clone());
            self.expected_requests.remove(native_id);
        }
        self.pending_requests.insert(
            request_id,
            PendingNativeRequest {
                request: entry,
                reply_command_id: None,
                reply_native_command_id: None,
                reply_state: NativeReplyState::Available,
                observed_at: observed,
            },
        );
        Ok(())
    }

    /// Apply stashed snapshot entries once a turn associates: adopt what binds
    /// to the new turn (guarded again — the stream may have adopted or settled
    /// the id meanwhile), drop the rest as orphans of dead turns.
    pub(super) async fn apply_stashed_entries(&mut self) -> Result<()> {
        let stashed = std::mem::take(&mut self.stashed_entries);
        for stash in stashed {
            let entry = stash.request;
            if self.pending_requests.contains_key(&entry.id)
                || self.snapshot_superseded(&entry, stash.capture)
            {
                continue;
            }
            if self
                .status
                .active_turn_id
                .as_deref()
                .is_some_and(|active| active == entry.turn_id)
            {
                self.open_pulled_entry(entry).await?;
            }
        }
        Ok(())
    }

    fn remember_resolved(&mut self, native_id: String) {
        self.resolved_native_ids.insert(native_id.clone());
        self.resolved_native_order.push_back(native_id);
        while self.resolved_native_order.len() > RESOLVED_REQUEST_HISTORY {
            if let Some(expired) = self.resolved_native_order.pop_front() {
                self.resolved_native_ids.remove(&expired);
            }
        }
    }

    pub(super) fn remember_dropped(&mut self, native_id: String, observed: u64) {
        self.dropped_native_at.insert(native_id.clone(), observed);
        self.dropped_native_order.push_back(native_id);
        while self.dropped_native_order.len() > RESOLVED_REQUEST_HISTORY {
            if let Some(expired) = self.dropped_native_order.pop_front() {
                self.dropped_native_at.remove(&expired);
            }
        }
    }

    pub(super) async fn resolve_approval(&mut self, params: Value) -> Result<()> {
        let notification: NativeApprovalResolvedNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse approval/resolved did not match the 1.4 schema",
                )
            })?;
        let session_id = self.status.session_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Muse approval resolution has no owned session",
            )
        })?;
        if notification.session_id != session_id {
            return self
                .record_gap("Muse approval resolution named another native session")
                .await;
        }
        let native_id = notification.approval_id.as_str();
        if self.resolved_native_ids.contains(native_id) {
            return Ok(());
        }
        let Some(request_id) = self.native_index.get(native_id).cloned() else {
            if self.expected_requests.remove(native_id) {
                // A resume orphan settled before its re-issued open arrived:
                // the stream won, nothing was ever opened, nothing is
                // committed.
                self.observe();
                self.remember_resolved(native_id.to_owned());
                return Ok(());
            }
            if self.dropped_native_at.contains_key(native_id) {
                return Ok(());
            }
            // Terminal close for an approval this generation never retained:
            // the native host may resolve approvals it decided itself without
            // ever opening a request (observed live under the automatic
            // posture). Nothing is retained, so nothing needs protection;
            // remember the id so repeats stay silent instead of wedging input.
            self.observe();
            self.remember_resolved(native_id.to_owned());
            return Ok(());
        };
        let Some(entry) = self.pending_requests.get(&request_id) else {
            return self
                .record_gap("Muse approval resolution lost its pending request")
                .await;
        };
        if entry.request.kind != "approval" {
            return self
                .record_gap("Muse approval resolution did not match a retained open")
                .await;
        }
        // The wire turn must name the exact retained turn before anything
        // is committed, removed, or recorded as proof: a resolution for
        // another turn never qualifies and never mutates this entry.
        if notification.turn_id != entry.request.turn_id {
            return self
                .record_gap("Muse approval resolution named another turn")
                .await;
        }
        let turn_id = entry.request.turn_id.clone();
        // `request.resolved` binds the exact dispatched Eliot reply: an
        // acked decide, or a Writing/Unknown one the resolution itself names
        // via `decidedByCommandId` (resolved-before-qualifying-ACK order,
        // and late proof for an admitted-but-unproven Unknown). Anything
        // else (policy/judge/timeout, another decider, an unnamed resolution,
        // or a reply this generation never wrote) closes without a binding.
        // Writing is reachable here only from inside the decide view-wait,
        // which pumps frames while its own RPC is outstanding; anywhere else
        // the sequential loop keeps Writing and resolution apart.
        let proven_ours = matches!(
            entry.reply_state,
            NativeReplyState::Writing | NativeReplyState::Unknown
        ) && entry.reply_command_id.is_some()
            && entry
                .reply_native_command_id
                .as_deref()
                .is_some_and(|ours| {
                    resolved_decider_matches(notification.decided_by_command_id.as_deref(), ours)
                });
        let command_id = entry
            .reply_command_id
            .as_deref()
            .filter(|_| entry.reply_state == NativeReplyState::Written || proven_ours);
        let (kind, data) = request_settlement_event(&request_id, &turn_id, command_id);
        let commit_id = request_event_id(&request_id, kind, "muse", "Muse")?;
        let bound_to_ours = kind == "request.resolved";
        self.commit_event(kind, commit_id, data).await?;
        self.pending_requests.remove(&request_id);
        self.native_index.remove(native_id);
        self.observe();
        self.remember_resolved(native_id.to_owned());
        // Terminal proof for an active decide is recorded only here, after
        // the owning commit above succeeded. The helper additionally
        // requires an exact decider match, so a bound-but-unnamed or
        // foreign-decider resolution is decisive without being Applied.
        self.note_decide_resolved(
            notification.session_id.as_str(),
            notification.turn_id.as_str(),
            native_id,
            notification.decided_by_command_id.as_deref(),
            bound_to_ours,
        );
        Ok(())
    }

    /// `approval/updated`: one stage was satisfied while further requirements
    /// remain. A genuinely newer requirement replaces the in-memory offer and
    /// is persisted under the exact pending id so the owner projection exposes
    /// the current offer; a consumed reply resets to Available so the next
    /// stage can be decided. Duplicates and stale offers touch nothing but the
    /// observation counter; an uncertain reply is never reset nor persisted.
    pub(super) async fn refresh_approval(&mut self, params: Value) -> Result<()> {
        let raw = params.clone();
        let notification: NativeApprovalUpdatedNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse approval/updated did not match the 1.4 schema",
                )
            })?;
        let session_id = self.status.session_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Muse approval update has no owned session",
            )
        })?;
        if notification.session_id != session_id {
            return self
                .record_gap("Muse approval update named another native session")
                .await;
        }
        let native_id = notification.approval_id.as_str();
        let Some(request_id) = self.native_index.get(native_id).cloned() else {
            if self.resolved_native_ids.contains(native_id)
                || self.expected_requests.contains(native_id)
                || self.dropped_native_at.contains_key(native_id)
            {
                return Ok(());
            }
            // The native host may narrate (reviewing/updated/resolved) an
            // approval it decides itself without ever opening a request
            // (observed live under the automatic posture). The update
            // announces native-tracked pending state: expect its lifecycle
            // instead of gapping. A late request still opens fresh and a
            // resolution closes silently through the expected arm; nothing is
            // committed and no owner decision is fabricated.
            if !native_id.trim().is_empty() {
                self.expected_requests.insert(native_id.to_owned());
            }
            return Ok(());
        };
        let observed = self.observe();
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        let (prior, same, newer) = self
            .pending_requests
            .get(&request_id)
            .map(|entry| {
                (
                    entry.reply_state,
                    same_approval_offer(&entry.request.details, &raw, &policy),
                    is_newer_approval_requirement(&entry.request.details, &raw),
                )
            })
            .unwrap_or((NativeReplyState::Available, false, false));
        if same || !newer {
            if let Some(entry) = self.pending_requests.get_mut(&request_id) {
                entry.observed_at = observed;
            }
            return Ok(());
        }
        let refreshed = if let Some(entry) = self.pending_requests.get_mut(&request_id) {
            entry.observed_at = observed;
            if refresh_offer_from_raw(&mut entry.request.details, &raw).is_err() {
                None
            } else {
                if entry.reply_state == NativeReplyState::Written {
                    entry.reply_state = NativeReplyState::Available;
                    entry.reply_command_id = None;
                    entry.reply_native_command_id = None;
                }
                Some(entry.request.clone())
            }
        } else {
            None
        };
        let Some(refreshed) = refreshed else {
            return self
                .record_gap("Muse approval update omitted its refreshed offer")
                .await;
        };
        if matches!(
            prior,
            NativeReplyState::Available | NativeReplyState::Written
        ) && !self.commit_offer_update(&refreshed).await?
        {
            return Ok(());
        }
        if let Some(seq) = refreshed.details.get("offer_seq").and_then(Value::as_i64) {
            self.note_decide_offer_proof(
                notification.session_id.as_str(),
                refreshed.turn_id.as_str(),
                native_id,
                seq,
            );
        }
        Ok(())
    }

    pub(super) async fn settle_user_input(&mut self, params: Value) -> Result<()> {
        let notification: NativeUserInputSettledNotification = serde_json::from_value(params)
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse userInput/settled did not match the 1.4 schema",
                )
            })?;
        let session_id = self.status.session_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Muse prompt settlement has no owned session",
            )
        })?;
        if notification.session_id != session_id {
            return self
                .record_gap("Muse prompt settlement named another native session")
                .await;
        }
        let native_id = notification.user_input_id.as_str();
        if self.resolved_native_ids.contains(native_id) {
            return Ok(());
        }
        let Some(request_id) = self.native_index.get(native_id).cloned() else {
            if self.expected_requests.remove(native_id) {
                self.observe();
                return Ok(());
            }
            if self.dropped_native_at.contains_key(native_id) {
                return Ok(());
            }
            return self
                .record_gap("Muse prompt settlement did not match a retained open")
                .await;
        };
        let Some(entry) = self.pending_requests.get(&request_id) else {
            return self
                .record_gap("Muse prompt settlement lost its pending request")
                .await;
        };
        if entry.request.kind != "user_input" {
            return self
                .record_gap("Muse prompt settlement did not match a retained open")
                .await;
        }
        let turn_id = entry.request.turn_id.clone();
        let command_id = entry
            .reply_command_id
            .as_deref()
            .filter(|_| entry.reply_state == NativeReplyState::Written);
        let (kind, data) = request_settlement_event(&request_id, &turn_id, command_id);
        let commit_id = request_event_id(&request_id, kind, "muse", "Muse")?;
        self.commit_event(kind, commit_id, data).await?;
        self.pending_requests.remove(&request_id);
        self.native_index.remove(native_id);
        self.observe();
        self.remember_resolved(native_id.to_owned());
        Ok(())
    }

    /// Persist a refreshed offer. Returns `Ok(true)` only after the actual
    /// required `request.opened` commit succeeded. `Ok(false)` means the
    /// call was handled but nothing was persisted (a gap was recorded, or
    /// an oversized envelope was deferred); `Err` carries the write failure.
    /// Callers that need persistence proof must require `Ok(true)`.
    pub(super) async fn commit_offer_update(&mut self, refreshed: &PendingRequest) -> Result<bool> {
        let command_id = self.status.active_command_id.clone();
        let (Some(seq), Some(cursor)) = (
            refreshed.details.get("offer_seq").and_then(Value::as_i64),
            refreshed.details.get("view_cursor").and_then(Value::as_str),
        ) else {
            self.record_gap("Muse refreshed offer omitted its identity")
                .await?;
            return Ok(false);
        };
        if cursor.trim().is_empty() {
            self.record_gap("Muse refreshed offer omitted its identity")
                .await?;
            return Ok(false);
        }
        let native_id = format!("muse-o:{}:s{seq}:{cursor}", refreshed.id);
        if native_id.len() > MAX_COMMAND_ID_BYTES {
            self.record_gap("Muse refreshed offer identity exceeded its bound")
                .await?;
            return Ok(false);
        }
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        let Ok((public_kind, public_details)) = public_request_view(refreshed) else {
            self.record_gap("Muse refreshed public offer could not be normalized")
                .await?;
            return Ok(false);
        };
        let mut data = json!({
            "request_id": refreshed.id,
            "turn_id": refreshed.turn_id,
            "kind": public_kind,
            "details": policy.redacted_values(public_details),
        });
        if let Some(command_id) = command_id {
            data["command_id"] = json!(command_id);
        }
        if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
            self.defer_gap("Muse refreshed offer exceeded the persisted-event bound");
            return Ok(false);
        }
        self.commit_event("request.opened", native_id, data).await?;
        Ok(true)
    }
}

/// Builds a gap reason from fixed classes and boolean comparisons only.
fn native_request_gap_reason(
    method: &str,
    error_code: &str,
    params: &Value,
    expected_session: &str,
    active_turn: &str,
    active_parent_turn_present: bool,
) -> String {
    let method_class = match method {
        "approval/request" => "approval",
        "userInput/request" => "userInput",
        _ => "other",
    };
    let error_class = match error_code {
        "native_protocol" => "native_protocol",
        "source_integrity" => "source_integrity",
        "unsupported" => "unsupported",
        _ => "other",
    };
    let session_id = params.get("sessionId");
    let session_value = session_id.and_then(Value::as_str);
    let turn_id = params.get("turnId");
    let turn_value = turn_id.and_then(Value::as_str);

    format!(
        "Muse native request validation: method_class={method_class} error_code={error_class} active_parent_turn_present={active_parent_turn_present} session_id_present={} session_id_nonblank={} session_id_matches_expected={} turn_id_present={} turn_id_nonblank={} turn_id_matches_active={} subagent_origin_present={}",
        session_id.is_some(),
        session_value.is_some_and(|value| !value.trim().is_empty()),
        session_value.is_some_and(|value| value == expected_session),
        turn_id.is_some(),
        turn_value.is_some_and(|value| !value.trim().is_empty()),
        turn_value.is_some_and(|value| value == active_turn),
        params.get("subagentOrigin").is_some(),
    )
}

/// The native approval/user-input id carried by raw server-request params, if
/// any. Used only to recognize resume-expected orphans; binding still goes
/// through the typed describe path.
fn orphan_request_id(method: &str, params: &Value) -> Option<String> {
    let key = match method {
        "approval/request" => "approvalId",
        "userInput/request" => "userInputId",
        _ => return None,
    };
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

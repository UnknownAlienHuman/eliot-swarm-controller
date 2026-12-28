use super::*;
use crate::chat::SentSteer;
use eliot_core::api::CommandGetRequest;

impl DesktopApp {
    /// Submit one draft action on a worker.
    #[allow(
        clippy::too_many_arguments,
        reason = "The operation's distinct inputs remain explicit at its established call boundary."
    )]
    pub(super) fn spawn_draft(
        &mut self,
        action: DraftAction,
        mutation_id: String,
        ledger_key: String,
        text: String,
        revision: u64,
        blank: bool,
        context: &ComponentContext<Self>,
    ) {
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        // Kept by its command id until it is settled, whichever
        // conversation is open by then.
        if let DraftAction::Steer(bound) = &action
            && !blank
            && let Some(evicted) = self.chat.steers_sent.note(SentSteer {
                command: mutation_id.clone(),
                agent: bound.agent.clone(),
                text: text.clone(),
                at_ms: crate::handoff::now_ms(),
                refused: None,
            })
        {
            self.steer_evicted(&evicted);
        }
        let agent_id = action.agent().to_owned();
        let what = action.label();
        let epoch = self.chat.epoch;
        let _task = context.spawn_background(move |_| {
            Message::Chat(ChatMsg::SendSubmitted(
                epoch,
                client::block_on(async {
                    let id = mutation_id.clone();
                    let submitted = match &action {
                        DraftAction::Send { agent } => {
                            async {
                                client::check_text(&text, eliot_core::limits::MAX_EVENT_BYTES)?;
                                let request = CommandSubmitRequest::submit(
                                    id,
                                    Some(agent.clone()),
                                    "send",
                                    serde_json::json!({ "text": text.as_str() }),
                                );
                                client::call(&data_dir, &request).await
                            }
                            .await
                        }
                        DraftAction::Steer(bound) => {
                            async {
                                client::check_text(&text, eliot_core::limits::MAX_TEXT_BYTES)?;
                                let mut request = CommandSubmitRequest::submit(
                                    id,
                                    Some(bound.agent.clone()),
                                    "steer",
                                    serde_json::json!({ "text": text.as_str() }),
                                );
                                request.expected_generation = Some(bound.generation);
                                request.expected_turn_id =
                                    Some(bound.turn.clone().unwrap_or_default());
                                client::call(&data_dir, &request).await
                            }
                            .await
                        }
                        DraftAction::Resume { agent, generation } => {
                            async {
                                let mut args = serde_json::Map::new();
                                if let Some(text) = (!blank).then_some(text.as_str()) {
                                    client::check_text(text, eliot_core::limits::MAX_EVENT_BYTES)?;
                                    args.insert(
                                        "text".to_owned(),
                                        serde_json::Value::String(text.to_owned()),
                                    );
                                }
                                let mut request = CommandSubmitRequest::submit(
                                    id,
                                    Some(agent.clone()),
                                    "resume",
                                    serde_json::Value::Object(args),
                                );
                                request.expected_generation = Some(*generation);
                                client::call(&data_dir, &request).await
                            }
                            .await
                        }
                    };
                    let (command_id, state, linked, recovered) = match submitted {
                        Ok(reply) => (
                            reply.command_id.clone(),
                            submit_note(&reply),
                            reply.linked_command.clone(),
                            false,
                        ),
                        Err(error) if crate::state::uncertain(&error) => {
                            // Uncertain reply: read back what this mutation id
                            // admitted instead of submitting again under a new id.
                            let (command_id, state, linked) =
                                recover_retained(&action, &mutation_id, blank, async |id: &str| {
                                    client::call(&data_dir, &CommandGetRequest::new(id)).await
                                })
                                .await
                                .map_err(|_| {
                                    SendFailure::new(
                                        &error,
                                        &mutation_id,
                                        &ledger_key,
                                        &text,
                                        revision,
                                        &action,
                                    )
                                })?;
                            (command_id, state, linked, true)
                        }
                        Err(error) => {
                            return Err(SendFailure::new(
                                &error,
                                &mutation_id,
                                &ledger_key,
                                &text,
                                revision,
                                &action,
                            ));
                        }
                    };
                    Ok(SendOutcome {
                        what,
                        agent: agent_id,
                        command_id,
                        linked,
                        draft_rev: revision,
                        text: if blank { String::new() } else { text },
                        state,
                        recovered,
                    })
                }),
            ))
        });
    }

    pub(super) fn send_submitted(&mut self, epoch: u64, outcome: Result<SendOutcome, SendFailure>) {
        let agent = match &outcome {
            Ok(accepted) => accepted.agent.as_str(),
            Err(failure) => failure.action.agent(),
        };
        let current =
            self.chat.epoch == epoch && self.nav.selection.agent.as_deref() == Some(agent);
        if current && self.main == Main::Conversation {
            self.take_focus(FocusTarget::Composer);
        }
        self.settle_mutation(settles(&outcome));
        match outcome {
            Ok(outcome) => {
                // The submission settled: its snapshot (if any) is resolved.
                abandon_retry(
                    &mut self.chat.pending_retry,
                    &mut self.ledger,
                    &outcome.agent,
                );
                // Bound to the submitting Agent and draft revision, not
                // to whatever conversation is open now.
                self.chat
                    .drafts
                    .borrow_mut()
                    .ack(&outcome.agent, outcome.draft_rev);
                if !current {
                    return;
                }
                let harness = self
                    .chat
                    .detail
                    .as_ref()
                    .map(|detail| crate::picker::harness_label(&detail.agent().harness).to_owned())
                    .unwrap_or_else(|| "the Agent".to_owned());
                if let Some(convo) = self.chat.convo.as_mut()
                    && convo.agent() == outcome.agent
                {
                    keep_admitted_input(convo, &outcome, &harness);
                }
                self.rebuild_items();
                self.set_status(format!(
                    "{} {} ({}){}{}.",
                    outcome.what,
                    outcome.state,
                    outcome.command_id,
                    outcome
                        .linked
                        .as_deref()
                        .map(|linked| format!("; its message is {linked}"))
                        .unwrap_or_default(),
                    if outcome.recovered {
                        ", confirmed by reading the retained command"
                    } else {
                        ""
                    }
                ));
            }
            Err(failure) => {
                if current && let Some(convo) = self.chat.convo.as_mut() {
                    convo.forget_local(&failure.mutation_id);
                }
                // A refused steer is never sent on by itself (§9.4): its
                // text goes back to the composer, where Send sends it as
                // the next message once the turn has ended.
                let agent = failure.action.agent().to_owned();
                let restored = self.chat.drafts.borrow_mut().restore(
                    &agent,
                    failure.text.clone(),
                    failure.revision,
                );
                if current {
                    self.rebuild_items();
                }
                if crate::state::uncertain(&failure.error) {
                    // Keep the exact unresolved identity with the draft so
                    // Retry resubmits this snapshot (same action, body,
                    // mutation id and ledger key) instead of reselecting
                    // from the Agent state, which could admit a duplicate
                    // effect under a fresh id. Dead snapshots and
                    // over-cap entries are pruned (keys released) first.
                    if restored {
                        retain_retry(
                            &mut self.chat.pending_retry,
                            &mut self.ledger,
                            &self.chat.drafts.borrow(),
                            &agent,
                            PendingRetry {
                                action: failure.action.clone(),
                                text: failure.text.clone(),
                                revision: failure.revision,
                                mutation_id: failure.mutation_id.clone(),
                                ledger_key: failure.ledger_key.clone(),
                            },
                        );
                    }
                    if !current {
                        return;
                    }
                    self.alert(format!(
                        "Not confirmed (Retry resubmits with the same id): {}",
                        failure.error.user_message()
                    ));
                } else {
                    // A definite refusal settles the action: drop its
                    // snapshot (releasing its key) so a later Send mints
                    // fresh identity. No steer was admitted, so no turn
                    // refuses it later.
                    let kept = self.chat.steers_sent.take(&failure.mutation_id);
                    if self
                        .chat
                        .pending_retry
                        .get(&agent)
                        .is_some_and(|pending| pending.revision == failure.revision)
                    {
                        abandon_retry(&mut self.chat.pending_retry, &mut self.ledger, &agent);
                    }
                    if !current {
                        if let Some(mut steer) = kept
                            && !restored
                        {
                            steer.refused = Some(failure.error.user_message());
                            self.chat.steers_sent.note(steer);
                        }
                        return;
                    }
                    match (&failure.action, kept) {
                        (DraftAction::Steer(_), Some(mut steer)) if !restored => {
                            // No steer row shows an unadmitted steer: its
                            // text waits for an empty composer.
                            steer.refused = Some(failure.error.user_message());
                            self.keep_refused_steer(steer);
                        }
                        (DraftAction::Steer(_), _) => self.alert(steer_refused(
                            &failure.error.user_message(),
                            if restored {
                                SteerText::Composer
                            } else {
                                SteerText::Lost
                            },
                        )),
                        _ => self.alert(format!("Not sent: {}", failure.error.user_message())),
                    }
                }
            }
        }
    }

    /// Steers the turn refused after admitting them (it ended before a
    /// safe point): each is said in words, and its text goes back to an
    /// empty composer for Send, never sent on by itself (§9.4).
    pub(super) fn report_refused_steers(&mut self) {
        let Some(convo) = self.chat.convo.as_mut() else {
            return;
        };
        let agent = convo.agent().to_owned();
        let (refused, applied) = convo.take_settled();
        // An applied steer's text is kept no longer.
        for command in &applied {
            self.chat.steers_sent.take(command);
        }
        for refusal in refused {
            match self.chat.steers_sent.take(&refusal.command) {
                // This window's steer, refused live or found in history on
                // coming back to its chat (said then, once).
                Some(mut steer) => {
                    steer.refused = Some(refusal.reason);
                    if !self.put_back_steer(&steer) {
                        if refusal.steer {
                            // Its turn's steer row shows the text.
                            let reason = steer.refused.unwrap_or_default();
                            self.alert(steer_refused(&reason, SteerText::WorkLog));
                        } else {
                            self.keep_refused_steer(steer);
                        }
                    }
                }
                // Another's steer, refused now: its reason alone.
                None if refusal.steer && refusal.live => self.alert(format!(
                    "Steer not applied: {}.",
                    refusal.reason.trim_end_matches('.')
                )),
                None => {}
            }
        }
        // A refused steer kept while this composer held other text. The
        // draft is read first: its borrow ends before the steer goes back.
        let empty = self
            .chat
            .drafts
            .borrow()
            .text(Some(&agent))
            .trim()
            .is_empty();
        if empty && let Some(steer) = self.chat.steers_sent.take_refused(&agent) {
            self.put_back_steer(&steer);
        }
    }

    /// A refused steer's text back in its Agent's composer when that is
    /// empty (or already holds it, after an unconfirmed reply), said in
    /// words; false, with nothing said, while the composer holds other
    /// text.
    fn put_back_steer(&mut self, steer: &SentSteer) -> bool {
        let restored = {
            let mut drafts = self.chat.drafts.borrow_mut();
            let current = drafts.text(Some(&steer.agent));
            let restored = current.trim().is_empty() || current == steer.text;
            if restored {
                drafts.set(Some(&steer.agent), steer.text.clone());
            }
            restored
        };
        if restored {
            let reason = steer.refused.clone().unwrap_or_default();
            self.alert(steer_refused(&reason, SteerText::Composer));
        }
        restored
    }

    /// A refused steer whose composer holds other text and whose text no
    /// steer row shows: kept until that composer is empty, and said so.
    fn keep_refused_steer(&mut self, steer: SentSteer) {
        let reason = steer.refused.clone().unwrap_or_default();
        self.alert(steer_refused(&reason, SteerText::Kept));
        if let Some(evicted) = self.chat.steers_sent.note(steer) {
            self.steer_evicted(&evicted);
        }
    }

    /// The cap dropped an unsettled steer's text: said, never silent.
    fn steer_evicted(&mut self, steer: &SentSteer) {
        self.alert(format!(
            "The text of the steer sent at {} to \u{201c}{}\u{201d} is no longer kept.",
            crate::monitor::clock(steer.at_ms),
            self.agent_title(&steer.agent)
        ));
    }
}

/// Where a refused steer's text is.
enum SteerText {
    /// Back in the composer.
    Composer,
    /// In its turn's steer row; the composer holds other text.
    WorkLog,
    /// Kept until the composer, which holds other text, is empty.
    Kept,
    /// Nowhere: refused at admission, after the composer changed, with no
    /// kept copy.
    Lost,
}

/// A refused steer in words, and where its text is.
fn steer_refused(reason: &str, place: SteerText) -> String {
    let reason = reason.trim_end_matches('.');
    match place {
        SteerText::Composer => format!(
            "Steer not applied: {reason}. Its text is back in the composer: Send sends it as the next message."
        ),
        SteerText::WorkLog => format!(
            "Steer not applied: {reason}. The composer has other text, so the steer's text stays in the turn's work log."
        ),
        SteerText::Kept => format!(
            "Steer not applied: {reason}. The composer has other text; the steer's text comes back once the composer is empty."
        ),
        SteerText::Lost => format!(
            "Steer not applied: {reason}. The composer has other text, so the steer's text was not kept."
        ),
    }
}

/// What a lost submit reply is read back from, under the same mutation id
/// (never a new submission): the retained command and its state, and for a
/// Resume with a message the exact linked `<id>/send` its admission created
/// in the same transaction (api.md: launch/resume with text). Either read
/// failing leaves the outcome uncertain.
async fn recover_retained(
    action: &DraftAction,
    mutation_id: &str,
    blank: bool,
    read: impl AsyncFn(&str) -> eliot_core::Result<Command>,
) -> eliot_core::Result<(String, String, Option<String>)> {
    let command = read(mutation_id).await?;
    let linked = match action {
        DraftAction::Resume { .. } if !blank => {
            Some(read(&format!("{mutation_id}/send")).await?.id)
        }
        _ => None,
    };
    Ok((
        command.id,
        format!("{:?}", command.state).to_lowercase(),
        linked,
    ))
}

/// The submitted message's local copy once its command is admitted, with
/// what it waits for. A SEND or a steer keeps it under its own command. A
/// resume's own command never starts a turn, so its message moves to the
/// linked SEND, whose failure (with Retry) it then shows; until that SEND
/// is known the copy stays under the resume rather than vanish.
fn keep_admitted_input(convo: &mut Conversation, outcome: &SendOutcome, harness: &str) {
    if outcome.text.is_empty() {
        return;
    }
    let (input, note) = match (outcome.what, outcome.linked.as_deref()) {
        ("Send", _) => (
            outcome.command_id.as_str(),
            format!("Waiting for {harness}…"),
        ),
        ("Steer", _) => (
            outcome.command_id.as_str(),
            "Sent to the running turn".to_owned(),
        ),
        ("Resume", Some(linked)) => (linked, format!("Starting {harness}…")),
        _ => return,
    };
    if input != outcome.command_id {
        convo.forget_local(&outcome.command_id);
    }
    convo.note_local_input(input, &outcome.text);
    convo.set_local_note(input, Some(note));
}

use super::*;
use eliot_core::api::TurnPreviewWatchRequest;

impl DesktopApp {
    /// Invalidate queued messages as well as dropping both IPC reads. The
    /// command ledger lives independently of the selected conversation.
    pub(in crate::ui) fn stop_subscription(&mut self) {
        self.chat.epoch += 1;
        self.configure.loading = None;
        for task in [self.chat.live_task.take(), self.chat.read_task.take()]
            .into_iter()
            .flatten()
        {
            task.cancel();
        }
        self.chat.subscription = feed::Subscription::default();
    }

    fn read_hints(&self, snapshot: bool) -> feed::Hints {
        let convo = self.chat.convo.as_ref();
        feed::Hints {
            panel: self.chat_details_shown(),
            cached: self
                .monitor
                .data
                .cached_detail_generation(convo.map(Conversation::agent), self.monitor.detail_due),
            waiting: convo.map(Conversation::waiting_locals).unwrap_or_default(),
            diagnosed: self
                .chat
                .loss
                .as_ref()
                .map(|(_, generation, _)| *generation),
            check_inbox: snapshot
                || convo.is_some_and(Conversation::has_unconfirmed)
                || self.panel_counts().iter().any(|count| *count > 0),
        }
    }

    /// Start (or restart) the conversation feed: new epoch, cancel the old
    /// live task, capture a cursor and reload the current reads.
    pub(in crate::ui) fn start_snapshot(&mut self, context: &ComponentContext<Self>) {
        let Some(agent) = self
            .chat
            .convo
            .as_ref()
            .map(|convo| convo.agent().to_owned())
        else {
            return;
        };
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        self.stop_subscription();
        if !matches!(self.chat.live, LiveStatus::Stale(_)) {
            self.chat.live = LiveStatus::Loading;
        }
        let epoch = self.chat.epoch;
        let depth = self.chat.depth;
        let hints = self.read_hints(true);
        self.chat.read_task = Some(context.spawn_background(move |cancel| {
            let cancelled = || cancel.is_cancelled();
            let read = feed::snapshot(&data_dir, &agent, depth, hints, &cancelled);
            let result = client::block_on(feed::cancellable(read, &cancelled));
            Message::Chat(ChatMsg::SnapshotLoaded(
                epoch,
                result.map(|r| r.map(Box::new)),
            ))
        }));
    }

    pub(in crate::ui) fn spawn_delivery(
        &mut self,
        context: &ComponentContext<Self>,
        after: i64,
        wake: bool,
    ) {
        let Some(agent) = self
            .chat
            .convo
            .as_ref()
            .map(|convo| convo.agent().to_owned())
        else {
            return;
        };
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let epoch = self.chat.epoch;
        self.chat.live_task = Some(context.spawn_background(move |cancel| {
            let cancelled = || cancel.is_cancelled();
            Message::Chat(ChatMsg::Delivered(
                epoch,
                feed::deliver(&data_dir, &agent, after, wake, &cancelled)
                    .map(|delivery| delivery.map(Box::new)),
            ))
        }));
    }

    pub(in crate::ui) fn spawn_backoff(&mut self, context: &ComponentContext<Self>, delay_ms: u64) {
        let epoch = self.chat.epoch;
        self.chat.live_task = Some(context.spawn_background(move |cancel| {
            let cancelled = || cancel.is_cancelled();
            Message::Chat(ChatMsg::BackoffDone(
                epoch,
                feed::backoff(delay_ms, &cancelled),
            ))
        }));
    }

    /// Coalesce authoritative rereads: at most one in flight; invalidations
    /// that arrive meanwhile merge into the next one.
    pub(in crate::ui) fn queue_reread(
        &mut self,
        invalidation: Invalidation,
        context: &ComponentContext<Self>,
    ) {
        self.chat.subscription.invalidate(invalidation);
        if self.daemon_down() {
            return;
        }
        let (Some(convo), Ok(data_dir)) = (self.chat.convo.as_ref(), self.data_dir.clone()) else {
            return;
        };
        let Some(work) = self.chat.subscription.take() else {
            return;
        };
        let agent = convo.agent().to_owned();
        let deliveries = convo.deliveries();
        let hints = self.read_hints(false);
        let limit = self.chat.depth.result_limit;
        let epoch = self.chat.epoch;
        self.chat.read_task = Some(context.spawn_background(move |cancel| {
            let read = feed::reread(&data_dir, &agent, limit, work, deliveries, hints);
            let result = client::block_on(feed::cancellable(read, &|| cancel.is_cancelled()));
            Message::Chat(ChatMsg::RereadLoaded(
                epoch,
                result.map(|r| r.map(Box::new)),
            ))
        }));
    }

    pub(in crate::ui) fn refresh_chat(&mut self, context: &ComponentContext<Self>) {
        self.queue_reread(
            Invalidation {
                detail: true,
                ..Default::default()
            },
            context,
        );
    }

    pub(super) fn apply_projection(
        &mut self,
        projection: feed::Projection,
        context: &ComponentContext<Self>,
    ) {
        // A request or mutation may have changed while its old revision was
        // being read. The queued refresh replaces that entire projection.
        if self.chat.subscription.detail_invalidated() {
            return;
        }
        let detail = detail_from(&projection.detail.agent);
        let agent = detail.agent();
        let target = ConversationTarget {
            agent: agent.id.clone(),
            generation: agent.generation,
            epoch: self.chat.epoch,
        };
        if self
            .chat
            .detail
            .as_ref()
            .is_some_and(|old| old.agent().generation != agent.generation)
        {
            self.chat.answers.clear();
            self.chat.decide_reason.clear();
            self.chat.decision_at = 0;
        }
        self.chat.answers.retain(|id, _| {
            detail
                .pending
                .iter()
                .any(|request| request.binding.request.as_ref() == Some(id))
        });
        if let Some(summary) = projection.detail.diagnosis().filter(|_| {
            matches!(
                agent.state,
                eliot_core::AgentState::Failed | eliot_core::AgentState::Lost
            )
        }) {
            let words = if agent.state == eliot_core::AgentState::Failed {
                summary
                    .summary
                    .lines()
                    .map(str::trim)
                    .find(|line| !line.is_empty())
                    .map(str::to_owned)
            } else {
                monitor::restart_loss(summary).then(|| "Stopped by a Swarm restart".to_owned())
            };
            self.chat.loss = Some((agent.id.clone(), agent.generation, words));
        }
        if self.chat_details_shown() && self.monitor.selected.as_ref() == Some(&agent.id) {
            self.monitor.detail_due = false;
            self.monitor
                .data
                .take_detail(Ok(projection.detail), crate::handoff::now_ms());
        }
        self.chat.detail = Some(detail);
        self.show_control_failure();
        self.sync_open_agent();
        self.ensure_catalog(context);
        self.apply_decisions(
            target,
            projection.goal,
            projection.decisions,
            projection.holds,
        );
        if let Some(convo) = self.chat.convo.as_mut() {
            let mut error = None;
            for (command, read) in projection.waiting {
                match read {
                    Ok(Some(failure)) => convo.set_local_failure(&command, failure),
                    Ok(None) => {}
                    Err(reason) => error = Some(reason),
                }
            }
            convo.set_wait_error(error);
        }
    }

    pub(in crate::ui) fn follow_next(&mut self, next: Next, context: &ComponentContext<Self>) {
        match next {
            Next::Wake { after } => {
                self.chat.live = LiveStatus::Live;
                self.spawn_delivery(context, after, true);
            }
            Next::Drain { after } => self.spawn_delivery(context, after, false),
            Next::Resnapshot { reason } => {
                if let Some(convo) = self.chat.convo.as_mut() {
                    convo.set_stale(Some(reason.clone()));
                }
                self.chat.live = LiveStatus::Stale(reason);
                self.start_snapshot(context);
            }
            Next::Backoff { reason } => {
                self.stop_subscription();
                let delay_ms = self.chat.pace.fail(0);
                let attempt = self.chat.pace.failures();
                // The daemon is being started again: its reply resumes the
                // feed, and the notice counts its attempts.
                if self.daemon_down() {
                    return;
                }
                self.chat.live = LiveStatus::Reconnecting { attempt, reason };
                self.spawn_backoff(context, delay_ms);
                self.link_suspect(context);
            }
            Next::Stop { reason } => {
                self.stop_subscription();
                self.chat.live = LiveStatus::Stopped(reason);
            }
        }
    }

    /// Why the open Agent ended, above the composer: a lost one's "Stopped
    /// by a Swarm restart" as a service line; a failed one's diagnosis as
    /// the "What went wrong" card with Details. Resume itself is the
    /// composer's one action, never repeated here.
    pub(super) fn loss_notice(&self, context: &mut ViewContext<Self>) -> Option<View> {
        let detail = self.chat.detail.as_ref()?;
        let agent = self.selected_agent_id()?;
        let (read, generation, words) = self.chat.loss.as_ref()?;
        let words = words.as_deref()?;
        if *read != agent || *generation != detail.agent().generation {
            return None;
        }
        let place = Border::new()
            .grid_row(4)
            .column(tokens::layout::READING_WIDTH, tokens::spacing::SM, 0.0)
            .automation_name(words);
        match detail.agent().state {
            eliot_core::AgentState::Lost => Some(
                place
                    .content(controls::row_grid(
                        Some(controls::muted_icon(controls::glyph::RESTART)),
                        controls::secondary(words.to_owned())
                            .text_trimming(TextTrimming::CharacterEllipsis)
                            .into(),
                        None,
                        tokens::spacing::SM,
                    ))
                    .into(),
            ),
            eliot_core::AgentState::Failed => Some(
                place
                    .background(ThemeBrush::SystemCriticalBackground)
                    .corner_radius(tokens::radius::CONTAINER)
                    .padding(Thickness::new(
                        tokens::spacing::INSET,
                        tokens::layout::STRIP_INSET,
                        tokens::layout::STRIP_INSET,
                        tokens::layout::STRIP_INSET,
                    ))
                    .content(
                        Grid::new()
                            .columns([GridLength::Auto, GridLength::STAR, GridLength::Auto])
                            .column_spacing(tokens::spacing::ROW)
                            .children((
                                controls::critical_icon(controls::glyph::ERROR, tokens::icon::ROW),
                                Grid::new()
                                    .grid_column(1)
                                    .columns([GridLength::Auto, GridLength::STAR])
                                    .column_spacing(tokens::spacing::XS)
                                    .vertical_alignment(VerticalAlignment::Center)
                                    .children((
                                        controls::text("What went wrong", tokens::text::BUTTON),
                                        controls::body(words.to_owned())
                                            .grid_column(1)
                                            .text_trimming(TextTrimming::CharacterEllipsis),
                                    )),
                                controls::text_button()
                                    .grid_column(2)
                                    .automation_name("Details")
                                    .on_click(context.message(Message::Monitor(
                                        MonitorMsg::PanelChosen(Panel::Details),
                                    )))
                                    .content(controls::label("Details")),
                            )),
                    )
                    .into(),
            ),
            _ => None,
        }
    }

    /// Retry a local input that definitely did not start: a launch that
    /// never ran starts again as submitted (a new task, new mutation id);
    /// any other input goes back through Send (or Resume) with its text.
    pub(super) fn retry_input(&mut self, command: &str, context: &ComponentContext<Self>) {
        let Some(convo) = self.chat.convo.as_mut() else {
            return;
        };
        let Some(text) = convo.local_text(command) else {
            return;
        };
        let agent = convo.agent().to_owned();
        convo.forget_local(command);
        self.rebuild_items();
        match self.chat.launches.get(&agent).cloned() {
            Some((first, submitted)) if first == command => {
                self.new_task(context);
                self.launch.choice = submitted.choice;
                self.launch.access = Some(submitted.access);
                self.launch.chat = submitted.chat;
                self.launch.workspace = submitted.workspace;
                self.chat.drafts.borrow_mut().set(None, text);
                self.update(Message::Launch(LaunchMsg::LaunchRequested), context);
            }
            _ => {
                // A fresh edit after a definite failure: any unresolved
                // snapshot for this Agent is abandoned (its key released).
                self.store_draft_text(&agent, text);
                if let Some(primary) = self.primary_action() {
                    self.update(primary, context);
                }
            }
        }
    }

    pub(in crate::ui) fn open_conversation(
        &mut self,
        agent: &UiAgent,
        context: &ComponentContext<Self>,
    ) {
        self.nav.selection.select_agent(Some(agent.id.clone()));
        // Configure catalogue and picks for one Agent never carry over.
        self.configure = configure_ui::ConfigureState::default();
        self.chat.convo = Some(Conversation::new(&agent.id));
        self.chat.detail = None;
        self.chat.loss = None;
        self.chat.depth = Depth::default();
        self.chat.pace.reset();
        self.chat.items = Rc::new(Vec::new());
        self.chat.live = LiveStatus::Loading;
        self.chat.confirm_force = None;
        self.chat.goal = None;
        self.chat.goal_error = None;
        self.chat.decisions = None;
        self.chat.answers.clear();
        self.chat.decisions_error = None;
        self.chat.hold_scope = None;
        self.chat.decision_at = 0;
        self.chat.decide_reason.clear();
        self.alert = None;
        if let Some((target, command, text)) = self.chat.pending_local.take() {
            if target == agent.id
                && let Some(convo) = self.chat.convo.as_mut()
            {
                convo.note_local_input(&command, &text);
                convo.set_local_note(&command, self.chat.waiting_label.take());
            } else {
                self.chat.pending_local = Some((target, command, text));
            }
        }
        self.rebuild_items();
        self.set_status(format!("Reading retained history of {}…", agent.id));
        self.start_snapshot(context);
    }
}

/// The exact live turn a draft belongs to: the open Agent's generation and
/// active turn, as its readback has them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::ui) struct PreviewTurn {
    agent: String,
    generation: i64,
    turn_id: String,
}

/// One `turn.preview.watch` reply, with its preview's Markdown.
pub(in crate::ui) type PreviewReply =
    eliot_core::Result<(eliot_core::api::TurnPreviewWatchResponse, Option<Doc>)>;

/// The open running turn's live draft (`turn.preview.watch`: best effort,
/// memory only) and its one watch. The draft is never in the conversation,
/// its items or any store.
#[derive(Default)]
pub(in crate::ui) struct PreviewState {
    /// The turn watched: the visible running turn.
    turn: Option<PreviewTurn>,
    /// The chat epoch the watch belongs to: a newer one drops it.
    epoch: u64,
    /// Counts the calls: only the reply of the latest one is taken.
    call: u64,
    /// The last non-null revision returned.
    revision: Option<u64>,
    /// The call in flight. Cancelling it drops its request, and with it
    /// the request's slot among the daemon's watches.
    task: Option<ComponentTask>,
    /// Failed calls in a row (`busy` included): each waits longer.
    pace: live::Pace,
    /// The daemon said the turn ended: nothing more is asked for it.
    ended: bool,
    draft: Option<ShownDraft>,
}

/// The draft as drawn, with its message's id and text.
struct ShownDraft {
    message_id: String,
    part: crate::chat::Part,
    view: views::Draft,
}

impl DesktopApp {
    /// The open Agent's running turn while its conversation is shown and
    /// the transcript does not hold the turn's end yet.
    fn visible_turn(&self) -> Option<(&str, i64, &str)> {
        let convo = self.chat.convo.as_ref()?;
        let detail = self.chat.detail.as_ref()?.agent();
        let turn_id = detail.active_turn.as_deref()?;
        (self.main == Main::Conversation
            && self.nav.selection.agent.as_deref() == Some(convo.agent())
            && detail.id == convo.agent()
            && !convo.turn_ended(detail.generation, turn_id))
        .then_some((detail.id.as_str(), detail.generation, turn_id))
    }

    /// Keep exactly one watch, for the visible running turn (run after
    /// every message). Another turn, a new chat epoch or a closed chat
    /// cancels the call in flight, so its request is dropped, not just its
    /// reply; the draft goes with its turn. The committed message with the
    /// draft's id, or its turn's committed end, replaces the draft.
    pub(in crate::ui) fn sync_preview(&mut self, context: &ComponentContext<Self>) {
        let visible = self.visible_turn();
        let same = match (&self.chat.preview.turn, visible) {
            (Some(turn), Some((agent, generation, turn_id))) => {
                turn.agent == agent && turn.generation == generation && turn.turn_id == turn_id
            }
            (None, None) => true,
            _ => false,
        };
        let turn = (!same).then(|| {
            visible.map(|(agent, generation, turn_id)| PreviewTurn {
                agent: agent.to_owned(),
                generation,
                turn_id: turn_id.to_owned(),
            })
        });
        let preview = &mut self.chat.preview;
        if turn.is_some() || preview.epoch != self.chat.epoch {
            if let Some(task) = preview.task.take() {
                task.cancel();
            }
            if let Some(turn) = turn {
                preview.turn = turn;
                preview.draft = None;
                preview.ended = false;
                preview.pace.reset();
            }
            // A new epoch can follow a daemon restart: ask for the current
            // state, keeping the draft until it answers.
            preview.revision = None;
            preview.epoch = self.chat.epoch;
        }
        if let (Some(turn), Some(draft), Some(convo)) =
            (&preview.turn, &preview.draft, &self.chat.convo)
            && convo.holds_message(turn.generation, &turn.turn_id, &draft.message_id)
        {
            preview.draft = None;
        }
        if preview.turn.is_some() && preview.task.is_none() && !preview.ended {
            self.watch_preview(context);
        }
    }

    /// One call for the watched turn: the current state first, then a long
    /// poll from the last revision. A failed call waits out its backoff
    /// before its reply returns; leaving the turn cancels it at once.
    fn watch_preview(&mut self, context: &ComponentContext<Self>) {
        let (Some(turn), Ok(data_dir)) = (self.chat.preview.turn.clone(), self.data_dir.clone())
        else {
            return;
        };
        let preview = &mut self.chat.preview;
        preview.call += 1;
        let (epoch, call, revision) = (self.chat.epoch, preview.call, preview.revision);
        let failed_wait = {
            let mut pace = preview.pace;
            pace.fail(0)
        };
        preview.task = Some(context.spawn_background(move |cancel| {
            let cancelled = || cancel.is_cancelled();
            let reply = client::block_on(feed::cancellable(
                client::call(
                    &data_dir,
                    &TurnPreviewWatchRequest {
                        agent: turn.agent.clone(),
                        generation: turn.generation,
                        turn_id: turn.turn_id.clone(),
                        revision,
                    },
                ),
                &cancelled,
            ))
            .map(|reply| {
                if reply.is_err() {
                    let _ = feed::backoff(failed_wait, &cancelled);
                }
                Box::new(reply.map(|reply| {
                    let doc = reply
                        .preview
                        .as_ref()
                        .map(|preview| crate::markdown::parse(&preview.text));
                    (reply, doc)
                }))
            });
            Message::Chat(ChatMsg::PreviewLoaded(epoch, call, turn, reply))
        }));
    }

    /// Apply the latest call's reply: a new revision replaces the draft (or
    /// clears it), a timeout keeps it, an end clears it for good. A failure
    /// (`busy` included) keeps the draft and says nothing: the preview is
    /// best effort, and the next call waits longer.
    pub(super) fn preview_loaded(
        &mut self,
        epoch: u64,
        call: u64,
        turn: PreviewTurn,
        reply: Option<Box<PreviewReply>>,
    ) {
        let preview = &mut self.chat.preview;
        if epoch != self.chat.epoch || call != preview.call || preview.turn.as_ref() != Some(&turn)
        {
            return;
        }
        let Some(reply) = reply else {
            return;
        };
        preview.task = None;
        match *reply {
            Ok((reply, doc)) => {
                preview.pace.reset();
                if reply.ended {
                    preview.ended = true;
                    preview.draft = None;
                } else if reply.revision != preview.revision {
                    preview.revision = reply.revision;
                    preview.draft = reply.preview.zip(doc).map(|(shown, doc)| {
                        let part = crate::chat::Part::draft(&shown.message_id, shown.text);
                        let view = views::Draft {
                            item: crate::chat::turn_item_key(turn.generation, &turn.turn_id),
                            part: views::Shared(Rc::new(views::draft_part(&part, doc))),
                            truncated: shown.truncated,
                        };
                        ShownDraft {
                            message_id: shown.message_id,
                            part,
                            view,
                        }
                    });
                }
            }
            Err(_) => {
                let _ = preview.pace.fail(0);
            }
        }
    }

    /// The open turn's draft as the transcript draws it, for the Agent
    /// whose conversation is shown.
    pub(super) fn shown_draft(&self, conversation: &str) -> Option<views::Draft> {
        let preview = &self.chat.preview;
        preview
            .turn
            .as_ref()
            .filter(|turn| turn.agent == conversation)
            .and(preview.draft.as_ref())
            .map(|draft| draft.view.clone())
    }

    /// A shown part's text for Copy: a transcript part, or the draft.
    pub(super) fn shown_part_text(&self, key: &str) -> Option<String> {
        self.chat
            .convo
            .as_ref()
            .and_then(|convo| convo.part_text(key))
            .or_else(|| {
                self.chat
                    .preview
                    .draft
                    .as_ref()
                    .filter(|draft| draft.part.key == key)
                    .map(|draft| draft.part.text.clone())
            })
    }
}

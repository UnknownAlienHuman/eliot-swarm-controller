//! Conversation-scoped UI state: selection, per-Agent drafts, mutation ids
//! and click-time control bindings.
//!
//! These are the section-4 correctness rules as pure logic, shared by the
//! WinUI screen and unit-tested here:
//!
//! * one ULID per user action; a retry reuses the stored id;
//! * an acknowledgement clears only the draft revision it submitted, so a
//!   late reply can never erase newer text;
//! * every control binds its Agent, generation and turn/request at click
//!   time; a later selection change cannot retarget it;
//! * reopening the app performs no stop and no duplicate submit: selection
//!   and drafts are local only, and nothing here issues commands.

use std::collections::HashMap;

/// Project/Agent/profile selection. Local only; changing it never touches a
/// running Agent.
#[derive(Clone, Debug, Default)]
pub struct Selection {
    /// Selected project registration id.
    pub project: Option<String>,
    /// Selected Agent id.
    pub agent: Option<String>,
    /// Selected profile name for the launch picker.
    pub profile: Option<String>,
}

impl Selection {
    /// Select another Agent. Drafts and transcripts are keyed by Agent id, so
    /// the previous conversation's text is preserved, not moved.
    pub fn select_agent(&mut self, agent: Option<String>) {
        self.agent = agent;
    }
}

/// Identity of the conversation displaying a click-time control.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConversationTarget {
    pub agent: String,
    pub generation: i64,
    pub epoch: u64,
}

impl ConversationTarget {
    pub fn is_current(&self, agent: Option<&str>, generation: Option<i64>, epoch: u64) -> bool {
        agent == Some(self.agent.as_str())
            && generation == Some(self.generation)
            && epoch == self.epoch
    }
}

/// One composer draft per Agent plus a revision counter. The UI submits the
/// revision alongside the text; the submit acknowledgement clears the draft
/// only when the revision still matches.
#[derive(Clone, Debug, Default)]
pub struct DraftStore {
    drafts: HashMap<String, (String, u64)>,
}

impl DraftStore {
    /// Replace the draft for one Agent, bumping its revision.
    pub fn set(&mut self, agent: &str, text: String) -> u64 {
        let revision = self.revision(agent).wrapping_add(1);
        self.drafts.insert(agent.to_owned(), (text, revision));
        revision
    }

    /// Current draft text, empty when the Agent has none.
    pub fn get(&self, agent: &str) -> &str {
        self.drafts
            .get(agent)
            .map(|(text, _)| text.as_str())
            .unwrap_or_default()
    }

    /// Current draft revision, zero when the Agent has no draft.
    pub fn revision(&self, agent: &str) -> u64 {
        self.drafts.get(agent).map(|(_, rev)| *rev).unwrap_or(0)
    }

    /// Give a submission's text back after it did not go through: only
    /// while the draft is still empty at that same revision (nothing typed
    /// since), so a retry keeps the revision and its mutation id.
    pub fn restore(&mut self, agent: &str, text: String, submitted: u64) -> bool {
        if self.revision(agent) == submitted && self.get(agent).is_empty() {
            self.drafts.insert(agent.to_owned(), (text, submitted));
            true
        } else {
            false
        }
    }

    /// Clear the draft only when `submitted` is still the current revision.
    /// Returns true when the draft was cleared. A late reply carrying an
    /// older revision leaves newer text untouched. The revision itself is
    /// kept, so the next draft never reuses a submitted revision (and the
    /// mutation id an uncertain submission of it may still hold).
    pub fn ack(&mut self, agent: &str, submitted: u64) -> bool {
        if self.revision(agent) == submitted {
            self.drafts
                .insert(agent.to_owned(), (String::new(), submitted));
            true
        } else {
            false
        }
    }
}

/// The composer's text: each Agent's draft, and the new task's text with
/// its revision (part of a launch's ledger key). The window and its
/// composer share it: the composer stores a keystroke itself
/// ([`Drafts::typed`]) and redraws alone, without a window render; every
/// change the window makes counts in [`Drafts::version`], so the
/// composer's input differs afterwards and it redraws too.
#[derive(Clone, Debug, Default)]
pub struct Drafts {
    agents: DraftStore,
    launch_text: String,
    launch_rev: u64,
    version: u64,
}

impl Drafts {
    /// Changes made by the window (every change but [`Self::typed`]).
    pub fn version(&self) -> u64 {
        self.version
    }

    /// One Agent's draft, or the new task's text (`None`).
    pub fn text(&self, agent: Option<&str>) -> &str {
        match agent {
            Some(agent) => self.agents.get(agent),
            None => &self.launch_text,
        }
    }

    /// The composer stored an edit: a new revision, `version` unchanged
    /// (the composer redraws itself).
    pub fn typed(&mut self, agent: Option<&str>, text: String) {
        match agent {
            Some(agent) => {
                self.agents.set(agent, text);
            }
            None => {
                self.launch_text = text;
                self.launch_rev = self.launch_rev.wrapping_add(1);
            }
        }
    }

    /// The window replaced the text, bumping its revision.
    pub fn set(&mut self, agent: Option<&str>, text: String) {
        self.typed(agent, text);
        self.version += 1;
    }

    /// One Agent's draft revision ([`DraftStore::revision`]).
    pub fn revision(&self, agent: &str) -> u64 {
        self.agents.revision(agent)
    }

    /// [`DraftStore::restore`].
    pub fn restore(&mut self, agent: &str, text: String, submitted: u64) -> bool {
        self.version += 1;
        self.agents.restore(agent, text, submitted)
    }

    /// [`DraftStore::ack`].
    pub fn ack(&mut self, agent: &str, submitted: u64) -> bool {
        self.version += 1;
        self.agents.ack(agent, submitted)
    }

    /// The new task's text revision.
    pub fn launch_rev(&self) -> u64 {
        self.launch_rev
    }

    /// Give text back to an empty new-task composer; its revision stays.
    pub fn restore_launch(&mut self, text: String) {
        if self.launch_text.is_empty() {
            self.launch_text = text;
            self.version += 1;
        }
    }

    /// Empty the new-task composer; its revision stays, so a retry of an
    /// unconfirmed start reuses its mutation id.
    pub fn clear_launch(&mut self) {
        self.launch_text.clear();
        self.version += 1;
    }
}

/// One mutation id per user action. The first click mints a ULID; a retry of
/// the same action key reuses it, so the daemon can deduplicate instead of
/// admitting a second effect. Completed actions release their key.
#[derive(Clone, Debug, Default)]
pub struct MutationLedger {
    entries: HashMap<String, Mutation>,
}

#[derive(Clone, Debug)]
enum Mutation {
    Id(String),
    /// A settings delta cannot be reconstructed from a later projection.
    Configure {
        request: Box<eliot_core::SubmitCommand>,
        /// Only the original choice can retry a possibly unsent request.
        /// Once admission is known, all further checks are read-only.
        retry: Option<(Option<String>, Option<String>)>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigureAction {
    Submit,
    Read,
    RetryIfMissing,
}

impl Mutation {
    fn id(&self) -> &str {
        match self {
            Self::Id(id) => id,
            Self::Configure { request, .. } => &request.id,
        }
    }
}

impl MutationLedger {
    /// ULID for this action key, minting once and reusing afterwards.
    pub fn id_for(&mut self, key: &str) -> String {
        self.entries
            .entry(key.to_owned())
            .or_insert_with(|| Mutation::Id(crate::client::new_mutation_id()))
            .id()
            .to_owned()
    }

    /// Resolve the previous action for this generation before considering
    /// another choice. Opening another pane does not reset the ledger.
    pub fn configure_for(
        &mut self,
        key: &str,
        choice: (Option<&str>, Option<&str>),
        fresh: impl FnOnce() -> Option<eliot_core::SubmitCommand>,
    ) -> Option<(eliot_core::SubmitCommand, ConfigureAction)> {
        use std::collections::hash_map::Entry;
        match self.entries.entry(key.to_owned()) {
            Entry::Occupied(entry) => match entry.get() {
                Mutation::Configure { request, retry } => {
                    let action = if retry.as_ref().is_some_and(|(model, effort)| {
                        (model.as_deref(), effort.as_deref()) == choice
                    }) {
                        ConfigureAction::RetryIfMissing
                    } else {
                        ConfigureAction::Read
                    };
                    Some((request.as_ref().clone(), action))
                }
                Mutation::Id(_) => None,
            },
            Entry::Vacant(entry) => {
                let request = fresh()?;
                entry.insert(Mutation::Configure {
                    request: Box::new(request.clone()),
                    retry: Some((choice.0.map(str::to_owned), choice.1.map(str::to_owned))),
                });
                Some((request, ConfigureAction::Submit))
            }
        }
    }

    pub fn configure_admitted(&mut self, key: &str) {
        if let Some(Mutation::Configure { retry, .. }) = self.entries.get_mut(key) {
            *retry = None;
        }
    }

    /// Release the key after the command settles. A later action mints fresh.
    pub fn complete(&mut self, key: &str) {
        self.entries.remove(key);
    }

    /// A completion may settle only the id that actually owns the key.
    pub fn owns(&self, key: &str, id: &str) -> bool {
        self.entries.get(key).is_some_and(|known| known.id() == id)
    }

    pub fn contains(&self, key: &str) -> bool {
        self.entries.contains_key(key)
    }

    /// Keep the id when retrying must reconcile an uncertain submission.
    pub fn settle<T>(&mut self, key: &str, result: &eliot_core::Result<T>) {
        if !result.as_ref().is_err_and(uncertain) {
            self.complete(key);
        }
    }
}

/// Keep the original id for readback even when a bad reply stops live reads.
pub fn uncertain(error: &eliot_core::Error) -> bool {
    uncertain_code(&error.code)
}

/// Whether an outcome with this code may have taken effect.
pub fn uncertain_code(code: &eliot_core::ErrorCode) -> bool {
    use crate::live::ErrorClass;
    matches!(
        crate::live::classify(code),
        ErrorClass::Transient | ErrorClass::Unconfirmed
    )
}

/// A command may release its mutation id only on a confirmed terminal
/// readback or a definite refusal of submission.
pub fn command_mutation_settled(
    readback: Result<Option<eliot_core::CommandState>, &eliot_core::Error>,
) -> bool {
    match readback {
        Ok(state) => state.is_some_and(|state| state.is_terminal()),
        Err(error) => {
            error.failure_where.as_deref() == Some("client.rpc.before_send") || !uncertain(error)
        }
    }
}

/// A read's `code: message` error in plain words: a busy daemon says so,
/// anything else keeps its typed code at the end.
pub fn plain_error(error: &str) -> String {
    match error.split_once(": ") {
        Some(("busy", _)) => "Swarm was busy with other reads; Refresh reads again.".to_owned(),
        Some((code, message)) if !code.contains(' ') => {
            format!("{} ({code}).", message.trim().trim_end_matches('.'))
        }
        _ => error.to_owned(),
    }
}

/// [`plain_error`] without the daemon's code, where a person reads only
/// the reason (why Settings › Usage knows no quota).
pub fn plain_reason(error: &str) -> String {
    match error.split_once(": ") {
        Some((code, message)) if code != "busy" && !code.contains(' ') => {
            let message = message.trim().trim_end_matches('.');
            if message.is_empty() {
                format!("{}.", eliot_core::reason_words(code))
            } else {
                format!("{message}.")
            }
        }
        _ => plain_error(error),
    }
}

/// Exact control binding captured at click time. The UI moves these values
/// into the background submission; whatever the selection becomes afterwards
/// cannot change them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundAction {
    /// Target Agent id.
    pub agent: String,
    /// Agent generation observed when the control was armed.
    pub generation: i64,
    /// Turn the control acts on, when the verb needs one.
    pub turn: Option<String>,
    /// Pending request the control answers, when it answers one.
    pub request: Option<String>,
}

impl BoundAction {
    /// A lifecycle control (stop, resume, detach): the Agent and the
    /// generation shown when it was armed.
    pub fn agent_control(agent: &str, generation: i64) -> Self {
        Self {
            agent: agent.to_owned(),
            generation,
            turn: None,
            request: None,
        }
    }

    pub fn turn_control(agent: &str, generation: i64, turn: &str) -> Self {
        Self {
            agent: agent.to_owned(),
            generation,
            turn: Some(turn.to_owned()),
            request: None,
        }
    }

    pub fn request_control(agent: &str, generation: i64, request: &str) -> Self {
        Self {
            agent: agent.to_owned(),
            generation,
            turn: None,
            request: Some(request.to_owned()),
        }
    }
}

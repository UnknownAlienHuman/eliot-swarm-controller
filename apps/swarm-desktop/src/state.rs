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

use eliot_core::{Command, api::AgentGetResponse};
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
        /// Admission or an expiry refusal makes all further checks read-only.
        retry: Option<(Option<String>, Option<String>)>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigureAction {
    Submit,
    /// A different choice cannot retry an ambiguous submission.
    CheckOnly,
    RetryIfMissing,
    /// Admission or expiry is known. A missing receipt cannot be retried.
    Read,
}

#[derive(Clone, Debug)]
pub enum ConfigureResult {
    SubmitFailed(Box<eliot_core::Error>),
    ReadFailed(String),
    Receipt(Result<Box<Command>, String>),
    HistoryUnavailable(Result<Box<AgentGetResponse>, String>),
}

impl ConfigureResult {
    pub fn settled(
        &self,
        ledger: &mut MutationLedger,
        key: &str,
        action: ConfigureAction,
        current: bool,
    ) -> bool {
        if matches!(self, Self::Receipt(_) | Self::HistoryUnavailable(_)) {
            ledger.configure_read_only(key);
        }
        match self {
            Self::Receipt(command) => {
                command_mutation_settled(Ok(command.as_ref().ok().map(|command| command.state)))
            }
            // A refusal of a later retry says nothing about the first send.
            Self::SubmitFailed(error) if action == ConfigureAction::Submit => {
                command_mutation_settled(Err(error))
            }
            Self::HistoryUnavailable(settings) => current && settings.is_ok(),
            _ => false,
        }
    }
}

/// Reconcile the frozen request before evaluating another settings delta.
/// Only the caller performs IO, so the inert Agent fixture follows the
/// same receipt, expiry and settings checks as the background worker.
pub fn reconcile_configure(
    request: &eliot_core::SubmitCommand,
    action: ConfigureAction,
    read: impl Fn(&str) -> eliot_core::Result<Command>,
    submit: impl FnOnce(&eliot_core::SubmitCommand) -> eliot_core::Result<Result<Command, String>>,
    get_agent: impl FnOnce(&str) -> eliot_core::Result<AgentGetResponse>,
    cancelled: &dyn Fn() -> bool,
) -> ConfigureResult {
    use eliot_core::ErrorCode;
    let settings = || -> Result<_, String> {
        let agent = request
            .target
            .as_deref()
            .ok_or("Missing Agent for the previous change.")?;
        let reply = get_agent(agent).map_err(|error| error.to_string())?;
        if reply.agent.id != agent || Some(reply.agent.generation) != request.expected_generation {
            return Err("The Agent generation has changed.".to_owned());
        }
        Ok(Box::new(reply))
    };
    // Store retains open commands, including Unknown. After admission or
    // expiry a miss rules out a pending effect, not a past application.
    let resolve = |receipt: eliot_core::Result<Command>| match receipt {
        Ok(command) => ConfigureResult::Receipt(check_receipt(request, command).map(Box::new)),
        Err(error) if error.code == ErrorCode::NotFound => {
            ConfigureResult::HistoryUnavailable(settings())
        }
        Err(error) => ConfigureResult::Receipt(Err(error.to_string())),
    };
    if action != ConfigureAction::Submit {
        match read(&request.id) {
            // Only the original choice may retry the same frozen request.
            Err(error)
                if action == ConfigureAction::RetryIfMissing
                    && error.code == ErrorCode::NotFound
                    && !cancelled() => {}
            Err(error)
                if action == ConfigureAction::CheckOnly && error.code == ErrorCode::NotFound =>
            {
                return ConfigureResult::ReadFailed(
                    "No receipt was found. Choose the original model or effort to retry that request.".to_owned(),
                );
            }
            Err(error) if action != ConfigureAction::Read => {
                return ConfigureResult::ReadFailed(plain_error(&error.to_string()));
            }
            receipt => return resolve(receipt),
        }
    }
    match submit(request) {
        Ok(observed) => ConfigureResult::Receipt(
            observed
                .and_then(|command| check_receipt(request, command))
                .map(Box::new),
        ),
        Err(error) if error.code == ErrorCode::IdExpired => resolve(read(&request.id)),
        Err(error) => ConfigureResult::SubmitFailed(Box::new(error)),
    }
}

/// A read can settle only the exact command bound at submission, even
/// when the Agent has since changed model or effort again.
fn check_receipt(request: &eliot_core::SubmitCommand, command: Command) -> Result<Command, String> {
    if command.id != request.id
        || command.verb != request.verb
        || command.target != request.target
        || command.generation != request.expected_generation
        || command.args != request.args
    {
        return Err("The command does not match the original change.".to_owned());
    }
    Ok(command)
}

impl Mutation {
    fn id(&self) -> &str {
        match self {
            Self::Id(id) => id,
            Self::Configure { request, .. } => &request.id,
        }
    }
}

/// Mid-run model/effort overlay for the next turn of exactly the generation
/// shown at click time; the daemon refuses harnesses without a verified
/// per-turn mechanism. The ledger holds the built request.
pub fn configure_request(
    agent: &str,
    generation: i64,
    model: Option<String>,
    effort: Option<String>,
) -> eliot_core::Result<eliot_core::SubmitCommand> {
    let mut args = serde_json::Map::new();
    if let Some(model) = model.filter(|model| !model.trim().is_empty()) {
        args.insert("model".to_owned(), serde_json::Value::String(model));
    }
    if let Some(effort) = effort.filter(|effort| !effort.trim().is_empty()) {
        args.insert("effort".to_owned(), serde_json::Value::String(effort));
    }
    if args.is_empty() {
        return Err(eliot_core::Error::new(
            eliot_core::ErrorCode::Invalid,
            "configure needs a model or an effort",
        ));
    }
    let mut request = eliot_core::SubmitCommand::submit(
        crate::client::new_mutation_id(),
        Some(agent.to_owned()),
        "configure",
        serde_json::Value::Object(args),
    );
    request.expected_generation = Some(generation);
    Ok(request)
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
                    let action = match retry {
                        None => ConfigureAction::Read,
                        Some((model, effort))
                            if (model.as_deref(), effort.as_deref()) == choice =>
                        {
                            ConfigureAction::RetryIfMissing
                        }
                        Some(_) => ConfigureAction::CheckOnly,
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

    pub fn configure_read_only(&mut self, key: &str) {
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

/// Exercise Configure with the two successive Agent reads from the inert
/// Desktop detail fixture. No daemon, native turn or UI thread is involved.
#[cfg(test)]
pub fn inert_receipt_recovery(before: &AgentGetResponse, after: &AgentGetResponse) {
    use eliot_core::{CommandState, Error, ErrorCode};
    use std::cell::Cell;

    let agent = &before.agent.id;
    let generation = before.agent.generation;
    let target = ConversationTarget {
        agent: agent.clone(),
        generation,
        epoch: 3,
    };
    let key = &format!("configure:{agent}:{generation}");
    let choice = (Some("two"), Some("high"));
    let fresh =
        || configure_request(agent, generation, Some("two".into()), Some("high".into())).ok();
    let missing = || Error::new(ErrorCode::NotFound, "no retained command");
    let mut current = before.clone();
    current.agent.profile_snapshot = serde_json::json!({"model":"one","effort":"low"});

    for admitted in [false, true] {
        let mut ledger = MutationLedger::default();
        let (original, action) = ledger.configure_for(key, choice, fresh).unwrap();
        assert_eq!(action, ConfigureAction::Submit);
        // A lost submit reply leaves admission uncertain. Losing readback
        // after the acknowledgement must instead disable all further sends.
        let lost = reconcile_configure(
            &original,
            action,
            |_| panic!("read before first submission"),
            |_| {
                if admitted {
                    Ok(Err("lost readback".into()))
                } else {
                    Err(Error::new(ErrorCode::Timeout, "lost reply"))
                }
            },
            |_| panic!("recovered without evidence"),
            &|| false,
        );
        assert!(!lost.settled(&mut ledger, key, action, true));
        if !admitted {
            let (pending, check) = ledger
                .configure_for(key, (None, Some("low")), fresh)
                .unwrap();
            assert_eq!(pending, original);
            let miss = reconcile_configure(
                &pending,
                check,
                |_| Err(missing()),
                |_| panic!("retried a different choice"),
                |_| panic!("absence alone cannot establish expiry"),
                &|| false,
            );
            assert!(!miss.settled(&mut ledger, key, check, true));
        }
        let (request, action) = ledger
            .configure_for(key, choice, || panic!("recomputed delta"))
            .unwrap();
        assert_eq!(request, original);
        let reads = Cell::new(0);
        let result = reconcile_configure(
            &request,
            action,
            |id| {
                assert_eq!(id, original.id);
                reads.set(reads.get() + 1);
                Err(missing())
            },
            |retry| {
                assert!(!admitted, "retired terminal receipt must be read-only");
                assert_eq!(retry, &original);
                assert_eq!(reads.get(), 1);
                Err(Error::new(ErrorCode::IdExpired, "expired before admission"))
            },
            |id| {
                assert_eq!(id, agent);
                assert_eq!(reads.get(), if admitted { 1 } else { 2 });
                Ok(current.clone())
            },
            &|| false,
        );
        let ConfigureResult::HistoryUnavailable(Ok(settings)) = &result else {
            panic!("missing history must leave the past outcome unknown");
        };
        assert_eq!(settings.as_ref(), &current);
        for (generation, epoch) in [(after.agent.generation, 3), (generation, 4)] {
            let visible = target.is_current(Some(agent), Some(generation), epoch);
            assert!(!result.settled(&mut ledger, key, action, visible));
        }
        let (same, read) = ledger
            .configure_for(key, (None, Some("low")), fresh)
            .unwrap();
        assert_eq!(same, original);
        assert_eq!(read, ConfigureAction::Read);
        for reply in [
            Ok(after.clone()),
            Err(Error::new(ErrorCode::Busy, "no settings")),
        ] {
            let failed = reconcile_configure(
                &same,
                read,
                |_| Err(missing()),
                |_| panic!("resubmitted"),
                |_| reply,
                &|| false,
            );
            assert!(!failed.settled(&mut ledger, key, read, true));
        }
        assert!(result.settled(&mut ledger, key, action, true));
        ledger.complete(key);
        let (next, action) = ledger.configure_for(key, choice, fresh).unwrap();
        assert_eq!(action, ConfigureAction::Submit);
        assert_ne!(next.id, original.id);

        // A retained receipt always wins. Never recompute the combined
        // delta or retry the send while the outcome is Unknown.
        for state in [CommandState::Unknown, CommandState::Applied] {
            let (same, retry) = ledger
                .configure_for(key, choice, || panic!("new delta"))
                .unwrap();
            assert_eq!(same, next);
            let command: Command = serde_json::from_value(serde_json::json!({
                "id": next.id, "method": "command.submit", "principal": "owner",
                "verb": "configure", "target": agent, "generation": generation,
                "args": next.args, "state": state, "created_at": 0, "updated_at": 0
            }))
            .unwrap();
            let outcome = reconcile_configure(
                &same,
                retry,
                |id| {
                    assert_eq!(id, next.id);
                    Ok(command.clone())
                },
                |_| panic!("duplicate submission"),
                |_| panic!("ignored retained receipt"),
                &|| false,
            );
            assert_eq!(
                outcome.settled(&mut ledger, key, retry, true),
                state == CommandState::Applied
            );
        }
    }
}

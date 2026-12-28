//! Model and effort of the open Agent: the catalogue read under its own
//! route, and `configure` from the composer's effort popover and model
//! picker. The requested versus effective readback lives in the details
//! panel.

use super::*;
use crate::state::{
    ConfigureAction, ConfigureResult, ConversationTarget, configure_request, reconcile_configure,
};
use eliot_core::api::{AgentGetRequest, CommandGetRequest, HarnessModelsRequest};

/// Reads after which a failed catalogue stops re-reading on every
/// open: further tries need an explicit retry or a refresh (#681).
const MAX_CATALOG_ATTEMPTS: u8 = 3;

/// Whether a catalogue read may start: never over a cached success or a
/// read in flight; a cached failure retries boundedly unless forced.
fn catalog_read_allowed(
    success: bool,
    loading: bool,
    failed_here: bool,
    attempts: u8,
    retry: bool,
) -> bool {
    if success || loading {
        return false;
    }
    if !failed_here {
        return true;
    }
    retry || attempts < MAX_CATALOG_ATTEMPTS
}

#[derive(Clone, Debug)]
pub(super) enum ConfigureMsg {
    /// The catalogue for one read: the request id of the read that asked,
    /// so a reply for an earlier read is dropped (#681).
    CatalogLoaded(u64, Box<configure::Catalog>),
    /// Re-read the open Agent's catalogue after a failure (the effort
    /// error view's Retry, the Agent picker's Retry while it shows the
    /// Agent's route): one more bounded round for the same generation.
    CatalogRetry,
    /// A model and/or effort for the next turn (an effort step, a model
    /// picker row), for the Agent generation shown when the click is
    /// handled; only what differs and the route lists is sent.
    Chosen {
        model: Option<String>,
        effort: Option<String>,
    },
    /// The original command and the evidence available for it.
    ConfigureSettled {
        target: ConversationTarget,
        key: String,
        mutation_id: String,
        action: ConfigureAction,
        result: ConfigureResult,
    },
}

fn run_configure(
    data_dir: &Path,
    request: &eliot_core::SubmitCommand,
    action: ConfigureAction,
    cancelled: &dyn Fn() -> bool,
) -> ConfigureResult {
    reconcile_configure(
        request,
        action,
        |id| client::block_on(client::call(data_dir, &CommandGetRequest::new(id))),
        |original| {
            let reply = client::block_on(client::call(data_dir, original))?;
            Ok(settle_command(data_dir, &reply.command_id, 90, cancelled))
        },
        |agent| client::block_on(client::call(data_dir, &AgentGetRequest::new(agent))),
        cancelled,
    )
}

/// The catalogue of the exact Agent generation and the last `configure`
/// outcome. Successes live in `catalog`; failures in `failed`: a transient
/// error never disables the model/effort actions past its bounded retries,
/// and a refresh drops it while the success (if any) stays.
#[derive(Clone, Debug, Default)]
pub(super) struct ConfigureState {
    pub(super) catalog: Option<configure::Catalog>,
    /// The last failed catalogue read, with its Agent and generation.
    pub(super) failed: Option<configure::Catalog>,
    /// Reads started for the failed generation (bounded by
    /// [`MAX_CATALOG_ATTEMPTS`], reset by success, retry or refresh).
    pub(super) failed_attempts: u8,
    /// The catalogue read in flight: its request id, Agent and
    /// generation. Leaving and reopening the Agent starts a new read
    /// with a new id; the older reply then matches nothing (#681).
    pub(super) loading: Option<(u64, String, i64)>,
    status: Option<(ConversationTarget, String)>,
}

impl ConfigureState {
    pub(super) fn status_for(&self, agent: &str, generation: i64, epoch: u64) -> Option<&str> {
        let (target, status) = self.status.as_ref()?;
        target
            .is_current(Some(agent), Some(generation), epoch)
            .then_some(status.as_str())
    }

    /// Whether a catalogue reply answers the read in flight: its request
    /// id, Agent and generation must all match (#681). A reply for an
    /// earlier read (same Agent and generation, older id) changes nothing.
    fn reply_current(&self, request: u64, agent: &str, generation: i64) -> bool {
        self.loading
            .as_ref()
            .is_some_and(|(pending, pending_agent, pending_generation)| {
                *pending == request && pending_agent == agent && *pending_generation == generation
            })
    }
}

impl DesktopApp {
    pub(super) fn configure_update(&mut self, msg: ConfigureMsg, context: &ComponentContext<Self>) {
        match msg {
            ConfigureMsg::CatalogLoaded(request, catalog) => {
                let catalog = *catalog;
                // An earlier read's reply changes nothing: not the loading
                // state, the catalogue, the failure, or the picker (#681).
                if !self
                    .configure
                    .reply_current(request, &catalog.agent, catalog.generation)
                {
                    return;
                }
                self.configure.loading = None;
                let loaded = (catalog.agent.clone(), catalog.generation);
                let current = self.selected_agent_id().zip(
                    self.chat
                        .detail
                        .as_ref()
                        .map(|detail| detail.agent().generation),
                );
                if current == Some(loaded) {
                    if catalog.reply.is_ok() {
                        self.configure.catalog = Some(catalog);
                        self.configure.failed = None;
                        self.configure.failed_attempts = 0;
                    } else {
                        self.configure.failed = Some(catalog);
                    }
                    match self.launch.open {
                        Some(launch_ui::Pop::Model) if self.popover_agent().is_some() => {
                            if self.agent_model_allowed()
                                || self
                                    .popover_agent()
                                    .is_some_and(|detail| detail.agent().harness == "opencode")
                            {
                                self.keep_highlight();
                            } else {
                                self.launch_update(
                                    LaunchMsg::Toggle(launch_ui::Pop::Effort),
                                    context,
                                );
                            }
                        }
                        Some(launch_ui::Pop::Effort)
                            if self
                                .launch
                                .effort_highlight
                                .as_ref()
                                .is_some_and(|effort| !self.agent_efforts().contains(effort)) =>
                        {
                            self.launch.effort_highlight = None;
                        }
                        _ => {}
                    }
                }
            }
            ConfigureMsg::CatalogRetry => self.retry_catalog(context),
            ConfigureMsg::Chosen { model, effort } => {
                if self.submitting() {
                    return;
                }
                let (Some(agent), Some(detail), Ok(data_dir)) = (
                    self.selected_agent_id(),
                    self.chat.detail.as_ref(),
                    self.data_dir.clone(),
                ) else {
                    return;
                };
                if detail.agent().id != agent {
                    return;
                }
                let generation = detail.agent().generation;
                // An unresolved change owns this generation even if the
                // refreshed settings would now give a different or empty delta.
                let key = format!("configure:{agent}:{generation}");
                let choice = (model.as_deref(), effort.as_deref());
                let Some((request, action)) = self.ledger.configure_for(&key, choice, || {
                    let catalog = self.configure.catalog.as_ref()?;
                    if !catalog.is_for(&agent, generation) {
                        return None;
                    }
                    let (model, effort) = configure::change(
                        catalog.reply.as_ref().ok()?,
                        &detail.settings,
                        choice.0,
                        choice.1,
                    )?;
                    configure_request(&agent, generation, model, effort).ok()
                }) else {
                    return;
                };
                let target = ConversationTarget {
                    agent,
                    generation,
                    epoch: self.chat.epoch,
                };
                self.in_flight_key = Some(key.clone());
                self.alert = None;
                let status = match action {
                    ConfigureAction::Submit => "Changing the model or effort…",
                    _ => "Checking the previous model or effort change…",
                };
                self.configure.status = Some((target.clone(), status.to_owned()));
                let _task = context.spawn_background(move |cancel| {
                    let result =
                        run_configure(&data_dir, &request, action, &|| cancel.is_cancelled());
                    Message::Configure(ConfigureMsg::ConfigureSettled {
                        target,
                        key,
                        mutation_id: request.id,
                        action,
                        result,
                    })
                });
            }
            ConfigureMsg::ConfigureSettled {
                target,
                key,
                mutation_id,
                action,
                result,
            } => {
                if !self.ledger.owns(&key, &mutation_id)
                    || self.in_flight_key.as_deref() != Some(key.as_str())
                {
                    return;
                }
                let current = target.is_current(
                    self.nav.selection.agent.as_deref(),
                    self.chat
                        .detail
                        .as_ref()
                        .filter(|detail| detail.agent().id == target.agent)
                        .map(|detail| detail.agent().generation),
                    self.chat.epoch,
                );
                let settled = result.settled(&mut self.ledger, &key, action, current);
                self.settle_mutation(settled);
                if !current {
                    return;
                }
                let mut alert = true;
                let message = match result {
                    ConfigureResult::HistoryUnavailable(Ok(reply)) => {
                        let settings = configure::Settings::from_reply(&reply);
                        let message = format!(
                            "The previous receipt is unavailable. Its outcome is unknown, but the request is no longer pending. Next turn: {} · {} effort. Choose again to make a change.",
                            settings.next_model().unwrap_or("default model"),
                            settings.next_effort().unwrap_or("default"),
                        );
                        if let Some(detail) = self.chat.detail.as_mut() {
                            detail.settings = settings;
                        }
                        message
                    }
                    ConfigureResult::HistoryUnavailable(Err(error)) => format!(
                        "The previous receipt is unavailable. Could not verify current settings. Choose again to check them. {}",
                        crate::state::plain_error(&error)
                    ),
                    ConfigureResult::Receipt(Ok(command)) if !settled => format!(
                        "The previous change is still {}. Choose again to check it.",
                        command.state.as_str()
                    ),
                    ConfigureResult::Receipt(Ok(command)) => {
                        if command.state != eliot_core::CommandState::Applied {
                            configure::failure_alert(&command, &configure::outcome_words(&command))
                        } else if action != ConfigureAction::Submit {
                            "The previous change was applied. Choose again to make another change."
                                .to_owned()
                        } else {
                            alert = false;
                            configure::outcome_words(&command)
                        }
                    }
                    ConfigureResult::ReadFailed(reason) => {
                        format!("Could not confirm the previous change. {reason}")
                    }
                    ConfigureResult::Receipt(Err(error)) => {
                        format!(
                            "Could not confirm the previous change. Choose again to check it. {}",
                            crate::state::plain_error(&error)
                        )
                    }
                    ConfigureResult::SubmitFailed(error) if !settled => format!(
                        "The change may not have reached Swarm. Choose it again to check and retry if missing. {}",
                        error.user_message()
                    ),
                    ConfigureResult::SubmitFailed(error) => {
                        format!("Model or effort not changed: {}", error.user_message())
                    }
                };
                if alert {
                    self.alert(message.clone());
                }
                self.configure.status = Some((target, message));
                self.refresh_chat(context);
            }
        }
    }

    /// Read the catalogue for the open Agent's exact generation and
    /// route once; a cached failure retries boundedly on opens.
    pub(super) fn ensure_catalog(&mut self, context: &ComponentContext<Self>) {
        self.read_catalog(context, false);
    }

    /// Re-read the catalogue after a failure: one more bounded round for
    /// the same generation.
    pub(super) fn retry_catalog(&mut self, context: &ComponentContext<Self>) {
        self.read_catalog(context, true);
    }

    fn read_catalog(&mut self, context: &ComponentContext<Self>, retry: bool) {
        let (Some(agent), Some(detail), Ok(data_dir)) = (
            self.selected_agent_id(),
            self.chat.detail.as_ref(),
            self.data_dir.clone(),
        ) else {
            return;
        };
        let generation = detail.agent().generation;
        let success = self
            .configure
            .catalog
            .as_ref()
            .is_some_and(|catalog| catalog.is_for(&agent, generation) && catalog.reply.is_ok());
        // A read for this Agent and generation is already in flight when
        // one is loading for them under any request id (#681).
        let loading = self.configure.loading.as_ref().is_some_and(
            |(_, pending_agent, pending_generation)| {
                pending_agent == &agent && *pending_generation == generation
            },
        );
        let failed_here = self
            .configure
            .failed
            .as_ref()
            .is_some_and(|catalog| catalog.is_for(&agent, generation));
        if !failed_here {
            // A failure for another Agent or generation never blocks.
            self.configure.failed = None;
            self.configure.failed_attempts = 0;
        } else if retry {
            self.configure.failed_attempts = 0;
        }
        if !catalog_read_allowed(
            success,
            loading,
            failed_here,
            self.configure.failed_attempts,
            retry,
        ) {
            return;
        }
        self.configure.failed_attempts += 1;
        self.catalog_seq += 1;
        let request = self.catalog_seq;
        self.configure.loading = Some((request, agent.clone(), generation));
        let harness = detail.agent().harness.clone();
        let _task = context.spawn_background(move |_| {
            let reply = client::load(
                &data_dir,
                HarnessModelsRequest {
                    harness,
                    profile: None,
                    agent: Some(agent.clone()),
                    workspace: None,
                },
                |result| result.map_err(|error| error.to_string()),
            );
            Message::Configure(ConfigureMsg::CatalogLoaded(
                request,
                Box::new(configure::Catalog {
                    agent,
                    generation,
                    reply,
                }),
            ))
        });
    }
}

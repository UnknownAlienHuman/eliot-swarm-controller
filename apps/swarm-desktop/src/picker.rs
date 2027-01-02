//! The composer's model picker as data. Pattern (no code copied): OpenCode's
//! model dialog (one "Search models" field over every provider, Recent with
//! the current model checked, then models grouped by provider; ←/→ switch
//! the variant, Ctrl+F marks a favorite) and Antigravity's model menu (the
//! effort inline on each row, a check on the current one, badges). The rows
//! come from `models.catalog` (k76a), the `[desktop]` favorites and recents
//! and the saved presets (configured profiles). No I/O.
//!
//! Every harness group, and each OpenCode provider inside it, collapses
//! (`[desktop] collapsed_model_groups`), and OpenCode's "Manage models"
//! dialog is followed for visibility (pattern only): the picker lists the
//! models `[desktop] model_visibility` shows, while a search still finds a
//! hidden model and marks it hidden.

use std::borrow::Cow;
use std::collections::HashMap;

use eliot_core::api::{
    HarnessEntry, HarnessListResponse, ModelsCatalogEntry, ModelsCatalogFailure,
    ModelsCatalogResponse, ProfileSummary, catalog_matches, harness::HarnessUiCapabilities,
};

use crate::settings::{ModelRef, Preferences};

/// The harness groups, in the order the picker shows them.
pub const HARNESSES: [&str; 6] = [
    "codex",
    "claude",
    "opencode",
    "muse",
    "antigravity",
    "grok-build",
];
/// `models.catalog` availability of a model under a provider hold.
const HELD: &str = eliot_core::api::harness::CATALOG_HELD;

/// Whether a model row can run now, as `models.catalog` knows it
/// (`available`, `held`, `unknown`): a row is Ready only when the catalogue
/// says so, never by default (brand book §8.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Availability {
    Ready,
    /// No quota or hold signal is known (or it is stale).
    Unknown,
    /// A provider hold covers the harness scope.
    Held,
    /// Not a model row (Auto, a preset).
    NotModel,
}

impl Availability {
    fn of(catalog: &str) -> Self {
        match catalog {
            eliot_core::api::harness::CATALOG_AVAILABLE => Self::Ready,
            HELD => Self::Held,
            _ => Self::Unknown,
        }
    }

    /// A row the catalogue does not list (Claude's CLI default, a typed or
    /// remembered id). `models.catalog` reads holds for every profile-less
    /// row of a harness from one scope, that harness's ad-hoc profile
    /// (`profile:<adhoc>`), which a profile-less launch also uses, so a
    /// hold on any such row covers this one. Quota is per model: never
    /// Ready.
    fn unlisted(reply: Option<&ModelsCatalogResponse>, harness: &str) -> Self {
        let held = reply.is_some_and(|reply| {
            reply.models.iter().any(|model| {
                model.harness == harness && model.profile.is_none() && model.availability == HELD
            })
        });
        if held { Self::Held } else { Self::Unknown }
    }

    /// The row's own label for it.
    pub fn label(self) -> Option<&'static str> {
        match self {
            Self::Ready => Some("Ready"),
            Self::Unknown => Some("Quota unknown"),
            Self::Held => Some("On hold"),
            Self::NotModel => None,
        }
    }
}

/// A harness code in the owner's words.
pub fn harness_label(code: &str) -> &str {
    match code {
        "codex" => "Codex",
        "claude" => "Claude Code",
        "opencode" => "OpenCode",
        "muse" => "Muse",
        "antigravity" => "Antigravity",
        "grok-build" => "Grok Build",
        other => other,
    }
}

/// Organization prefixes a model route puts before the model's own name
/// (`baidu-ernie-…`); [`model_short`] drops them.
const MODEL_ORGS: [&str; 7] = [
    "baidu",
    "meta",
    "google",
    "openai",
    "anthropic",
    "mistralai",
    "xai",
];

/// An effective model slug in short, for compact labels. One rule:
/// - drop the route's `provider/` prefix (every segment up to the last
///   `/`) and a `:free` suffix;
/// - then drop the first dash token when the next token starts with it
///   (`qwen-qwen4-max`) or it is a known organization ([`MODEL_ORGS`]);
/// - a Claude id then loses `claude-` and dots its version ([`claude_short`]).
///
/// `nous/qwen-qwen4-max:free` reads `qwen4-max`,
/// `kilo/baidu-ernie-5.5-flash-preview:free` reads `ernie-5.5-flash-preview`
/// (a preview keeps its suffix, so it never shares a label with the stable model);
/// `claude-haiku-5-5` and `anthropic/claude-haiku-5-5` read `haiku 5.5`;
/// `gpt-6.2-sol` stays as it is. A slug with nothing left stays whole.
pub fn model_short(slug: &str) -> Cow<'_, str> {
    let name = slug.rsplit_once('/').map_or(slug, |(_, name)| name);
    let name = name.strip_suffix(":free").unwrap_or(name);
    let name = match name.split_once('-') {
        Some((first, rest))
            if !first.is_empty()
                && !rest.is_empty()
                && (rest.starts_with(first) || MODEL_ORGS.contains(&first)) =>
        {
            rest
        }
        _ => name,
    };
    if name.trim().is_empty() {
        return Cow::Borrowed(slug);
    }
    match name.strip_prefix("claude-").map(claude_short) {
        Some(short) if !short.trim().is_empty() => Cow::Owned(short),
        _ => Cow::Borrowed(name),
    }
}

/// A Claude id's words after `claude-`: its family and its version with
/// dots (`haiku-5-5` reads `haiku 5.5`); a dated snapshot keeps its date
/// (`sonnet-4-5-20250929` reads `sonnet 4.5 20250929`), so it never shares
/// a label with the alias, and a `[1m]` suffix stays as it is.
fn claude_short(rest: &str) -> String {
    let (body, suffix) = rest.find('[').map_or((rest, ""), |at| rest.split_at(at));
    let mut words: Vec<String> = Vec::new();
    // The last word is a version that the next number continues.
    let mut version = false;
    for token in body.split('-').filter(|token| !token.is_empty()) {
        let number = token.len() <= 2 && token.bytes().all(|byte| byte.is_ascii_digit());
        match words.last_mut() {
            Some(last) if number && version => {
                last.push('.');
                last.push_str(token);
            }
            _ => words.push(token.to_owned()),
        }
        version = number;
    }
    // An older id puts its version first (`3-5-sonnet`): the family leads.
    if words.len() > 1
        && words[0].starts_with(|c: char| c.is_ascii_digit())
        && words[1].chars().all(|c| c.is_ascii_alphabetic())
    {
        words.swap(0, 1);
    }
    let mut short = words.join(" ");
    short.push_str(suffix);
    short
}

/// What runs an Agent, as the Monitor rows and the conversation header name
/// it: the harness and, once the harness reported it, the short effective
/// model (`Codex · qwen4-max`, `Claude Code · opus 5.5`).
pub fn harness_model_label(harness: &str, model: Option<&str>) -> String {
    let harness = harness_label(harness);
    match model.map(model_short) {
        Some(model) => format!("{harness} · {model}"),
        None => harness.to_owned(),
    }
}

/// A catalogue provider in the owner's words.
pub fn provider_label(provider: &str) -> String {
    match provider {
        "openai" => "OpenAI".to_owned(),
        "anthropic" => "Anthropic".to_owned(),
        "meta" => "Meta".to_owned(),
        "opencode" => "OpenCode".to_owned(),
        "opencode-go" => "OpenCode".to_owned(),
        "openrouter" => "OpenRouter".to_owned(),
        "deepseek" => "DeepSeek".to_owned(),
        "xai" => "xAI".to_owned(),
        "gpt" => "GPT".to_owned(),
        other => {
            let mut chars = other.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect()
            })
        }
    }
}

/// An effort as the desktop shows it: the wire value, `medium` cut to
/// `med` (`low`, `med`, `high`, `xhigh`, `max`, `ultra`). The wire value
/// itself never changes.
pub fn effort_label(effort: &str) -> &str {
    match effort {
        "medium" => "med",
        other => other,
    }
}

/// A model chip's short words, Home's and the conversation's alike: the
/// model's name ([`model_title`]) and a chosen effort (`Claude Haiku 5.5 · low`),
/// the model alone at its default effort; the full id and the effort in
/// words are the chip's accessible name and tooltip.
pub fn model_effort_label(model: Option<&str>, effort: Option<&str>) -> String {
    let model = model.map_or_else(|| "Default model".to_owned(), |id| model_title("", id));
    match effort {
        Some(effort) => format!("{model} · {}", effort_label(effort)),
        None => model,
    }
}

/// An effort in full words for screen readers: `xhigh` → "extra high",
/// `medium` → "medium".
pub fn effort_name(effort: &str) -> String {
    match effort {
        "xhigh" => "extra high".to_owned(),
        other => other.replace(['_', '-'], " "),
    }
}

/// One harness, model (None: the harness's own default) and effort (None:
/// the model's default).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pick {
    pub harness: String,
    pub model: Option<String>,
    pub effort: Option<String>,
}

impl Pick {
    /// What `[desktop] recent_models` keeps (a pick with a model).
    pub fn model_ref(&self) -> Option<ModelRef> {
        Some(ModelRef {
            harness: self.harness.clone(),
            model: self.model.clone()?,
            effort: self.effort.clone(),
        })
    }
}

/// What a new task launches.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Choice {
    /// Swarm's routing picks at admission (`routing.preview` shows what).
    #[default]
    Auto,
    /// A saved preset: a configured profile.
    Preset(String),
    /// An Owner ad-hoc launch of one harness and model.
    Model(Pick),
}

impl Choice {
    /// The model chip's short words, as the conversation's chip says them
    /// (`haiku 5.5 · low`): the short model and a chosen effort, or the
    /// preset's name; the harness and full words are its accessible name
    /// and tooltip ([`Self::chip_name`]).
    pub fn chip_label(&self, auto_profile: Option<&str>) -> String {
        match self {
            Self::Auto | Self::Preset(_) => {
                self.chip_text(auto_profile, |effort| effort_label(effort).to_owned())
            }
            Self::Model(pick) => model_effort_label(pick.model.as_deref(), pick.effort.as_deref()),
        }
    }

    /// The chip's full words, `Harness · Model · effort` with the effort in
    /// full (its accessible name and tooltip).
    pub fn chip_name(&self, auto_profile: Option<&str>) -> String {
        self.chip_text(auto_profile, effort_name)
    }

    fn chip_text(&self, auto_profile: Option<&str>, effort: impl Fn(&str) -> String) -> String {
        match self {
            Self::Auto => match auto_profile {
                Some(profile) => format!("Auto · {profile}"),
                None => "Auto".to_owned(),
            },
            Self::Preset(name) => format!("Preset · {name}"),
            Self::Model(pick) => format!(
                "{} · {} · {}",
                harness_label(&pick.harness),
                pick.model.as_deref().map_or("default model", short_model),
                pick.effort
                    .as_deref()
                    .map_or_else(|| "default effort".to_owned(), effort)
            ),
        }
    }

    pub fn harness(&self) -> Option<&str> {
        match self {
            Self::Model(pick) => Some(&pick.harness),
            _ => None,
        }
    }
}

/// A model id without its `provider/` prefix (OpenCode ids), for display.
pub fn short_model(id: &str) -> &str {
    id.split_once('/').map_or(id, |(_, model)| model)
}

/// What a choosable row launches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ItemKind {
    Auto,
    Preset(String),
    Model {
        harness: String,
        model: Option<String>,
        profile: Option<String>,
    },
}

/// One choosable row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    /// Unique per row: the highlight and the row's effort follow it.
    pub key: String,
    pub kind: ItemKind,
    pub title: String,
    /// Secondary text: the harness and provider of a favorite or recent
    /// model, a preset's model, Auto's pick and why, or what a Claude Code
    /// row does. A catalogue row under its harness (and provider) heading
    /// has none: its title names the model.
    pub detail: String,
    /// The effort shown inline: what choosing the row launches.
    pub effort: Option<String>,
    /// The efforts ←/→ step through.
    pub efforts: Vec<String>,
    /// The current choice.
    pub current: bool,
    /// The harness's default model.
    pub default: bool,
    pub favorite: bool,
    /// Why the row cannot be chosen (it is greyed), if so.
    pub disabled: Option<String>,
    /// Hidden by Manage models (shown only because a search found it).
    pub hidden: bool,
    /// The model's provider in the owner's words (empty for Auto and a
    /// preset).
    pub provider: String,
    pub availability: Availability,
}

impl Item {
    /// The choice this row makes with its shown effort.
    pub fn choice(&self) -> Choice {
        self.choice_with(self.effort.clone())
    }

    pub fn choice_with(&self, effort: Option<String>) -> Choice {
        match &self.kind {
            ItemKind::Auto => Choice::Auto,
            ItemKind::Preset(name) => Choice::Preset(name.clone()),
            ItemKind::Model {
                harness,
                model,
                profile,
            } => {
                if let Some(profile) = profile {
                    Choice::Preset(profile.clone())
                } else {
                    Choice::Model(Pick {
                        harness: harness.clone(),
                        model: model.clone(),
                        effort,
                    })
                }
            }
        }
    }

    /// The favorite this row marks (a model row with a model id).
    pub fn model_ref(&self) -> Option<ModelRef> {
        match &self.kind {
            ItemKind::Model {
                harness,
                model: Some(model),
                ..
            } => Some(ModelRef {
                harness: harness.clone(),
                model: model.clone(),
                effort: self.effort.clone(),
            }),
            _ => None,
        }
    }

    /// The effort one step left (`forward` false) or right, clamped at the
    /// ends; None when the row has no efforts.
    pub fn step_effort(&self, forward: bool) -> Option<String> {
        if self.efforts.is_empty() {
            return None;
        }
        let at = self
            .effort
            .as_deref()
            .and_then(|effort| self.efforts.iter().position(|known| known == effort));
        let next = match (at, forward) {
            (None, true) => 0,
            (None, false) => self.efforts.len() - 1,
            (Some(at), true) => (at + 1).min(self.efforts.len() - 1),
            (Some(at), false) => at.saturating_sub(1),
        };
        self.efforts.get(next).cloned()
    }
}

/// One row of the picker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Row {
    /// A section title ("Favorites", "Codex") and its note (a version,
    /// "not installed"); a harness group collapses (`group`).
    Heading {
        key: String,
        title: String,
        note: String,
        group: Option<String>,
        collapsed: bool,
    },
    /// A provider inside a harness (OpenCode's providers), collapsible.
    Provider {
        key: String,
        title: String,
        group: String,
        collapsed: bool,
    },
    /// A line that is not a choice: an empty state or a reason.
    Note {
        key: String,
        text: String,
    },
    /// A harness whose catalogue read failed (`models.catalog` failures):
    /// its typed error and a Retry action.
    Failure {
        key: String,
        text: String,
    },
    Choice(Item),
}

impl Row {
    /// The row's item when it can be chosen.
    pub fn choosable(&self) -> Option<&Item> {
        match self {
            Self::Choice(item) if item.disabled.is_none() => Some(item),
            _ => None,
        }
    }
}

/// What the rows are built from.
pub struct Inputs<'a> {
    /// The catalogue read: not yet, failed, or the reply.
    pub catalog: Option<&'a Result<ModelsCatalogResponse, String>>,
    pub query: &'a str,
    /// Favorites, recents, Manage models choices and collapsed groups.
    pub prefs: &'a Preferences,
    /// Only this harness's models (a preset's Model field): no Auto,
    /// favorites, recents or presets.
    pub only_harness: Option<&'a str>,
    /// Presets the selected project allows.
    pub presets: &'a [&'a ProfileSummary],
    pub current: &'a Choice,
    /// Auto's secondary line: what Swarm picks now, and why.
    pub auto_detail: &'a str,
    /// Efforts chosen on rows with ←/→ (row key → effort).
    pub efforts: &'a HashMap<String, String>,
    /// Cached harness UI projection used for presentation and closed effort
    /// vocabularies. The daemon catalogue remains authoritative for matching.
    pub harness_ui: Option<&'a HarnessListResponse>,
    /// The route rejected effort configuration; suppress UI-projection effort
    /// choices while retaining the model rows themselves.
    pub effort_locked: bool,
}

/// The rows the picker shows for `inputs`, filtered by the query
/// (case-insensitive, across harnesses and providers).
pub fn rows(inputs: &Inputs) -> Vec<Row> {
    let query = inputs.query.trim();
    let mut rows = Vec::new();
    let reply = inputs.catalog.and_then(|read| read.as_ref().ok());
    let composer = inputs.only_harness.is_none();

    if composer && (query.is_empty() || text_matches(&["auto", "swarm"], query)) {
        rows.push(Row::Choice(Item {
            key: "auto".to_owned(),
            kind: ItemKind::Auto,
            title: "Auto".to_owned(),
            detail: inputs.auto_detail.to_owned(),
            effort: None,
            efforts: Vec::new(),
            current: *inputs.current == Choice::Auto,
            default: false,
            favorite: false,
            disabled: None,
            hidden: false,
            provider: String::new(),
            availability: Availability::NotModel,
        }));
    }

    let remembered: [(&str, &str, &[ModelRef]); 2] = if composer {
        [
            ("Favorites", "fav", &inputs.prefs.favorites),
            ("Recent", "recent", &inputs.prefs.recents),
        ]
    } else {
        [("Favorites", "fav", &[]), ("Recent", "recent", &[])]
    };
    for (title, prefix, list) in remembered {
        let items: Vec<Item> = list
            .iter()
            .map(|known| {
                let key = format!(
                    "{prefix}:{}:{}:{}",
                    known.harness,
                    known.model,
                    known.effort.as_deref().unwrap_or("")
                );
                remembered_item(inputs, reply, key, known)
            })
            .filter(|item| query.is_empty() || item_matches(item, reply, query))
            .collect();
        if !items.is_empty() {
            rows.push(heading(prefix, title, ""));
            rows.extend(items.into_iter().map(Row::Choice));
        }
    }

    match (inputs.catalog, reply) {
        (None, _) => rows.push(note("loading", "Reading the models…")),
        (Some(Err(error)), _) => rows.push(note("error", &format!("Models not read: {error}"))),
        (_, Some(reply)) => {
            for code in HARNESSES
                .into_iter()
                .filter(|code| inputs.only_harness.is_none_or(|only| only == *code))
            {
                harness_rows(inputs, reply, code, query, &mut rows);
            }
        }
        _ => {}
    }

    let presets: Vec<Item> = inputs
        .presets
        .iter()
        .filter(|_| composer)
        .filter(|preset| {
            query.is_empty()
                || text_matches(
                    &[
                        &preset.name,
                        &preset.harness,
                        harness_label(&preset.harness),
                        preset.model.as_deref().unwrap_or(""),
                        "preset",
                    ],
                    query,
                )
        })
        .map(|preset| Item {
            key: format!("preset:{}", preset.name),
            kind: ItemKind::Preset(preset.name.clone()),
            title: preset.name.clone(),
            detail: format!(
                "{} · {}",
                harness_label(&preset.harness),
                preset.model.as_deref().unwrap_or("default model")
            ),
            effort: preset.effort.clone(),
            efforts: Vec::new(),
            current: *inputs.current == Choice::Preset(preset.name.clone()),
            default: false,
            favorite: false,
            disabled: (!preset.launchable).then(|| {
                preset
                    .error
                    .clone()
                    .unwrap_or_else(|| "cannot start now".to_owned())
            }),
            hidden: false,
            provider: String::new(),
            availability: Availability::NotModel,
        })
        .collect();
    if !presets.is_empty() {
        rows.push(heading("presets", "Presets", ""));
        rows.extend(presets.into_iter().map(Row::Choice));
    }

    if !query.is_empty() && !rows.iter().any(|row| matches!(row, Row::Choice(_))) {
        rows.push(note(
            "no-match",
            &format!("No models match “{query}”. Clear the search to see every model."),
        ));
    }
    // A stale catalogue's quota signal is stale too: never Ready.
    if reply.is_some_and(|reply| reply.stale) {
        for row in &mut rows {
            if let Row::Choice(item) = row
                && item.availability == Availability::Ready
            {
                item.availability = Availability::Unknown;
            }
        }
    }
    rows
}

/// One harness's group: its heading (once "not installed" when absent),
/// then its models (OpenCode under its providers).
fn harness_rows(
    inputs: &Inputs,
    reply: &ModelsCatalogResponse,
    code: &str,
    query: &str,
    rows: &mut Vec<Row>,
) {
    let label = harness_label(code);
    let entry = reply.harnesses.iter().find(|entry| entry.harness == code);
    let named = query.is_empty() || text_matches(&[code, label], query);
    let Some(entry) = entry.filter(|entry| entry.installed) else {
        if named {
            rows.push(heading(code, label, "not installed"));
        }
        return;
    };
    let version = version_note(entry);
    if code == "claude" {
        claude_rows(inputs, reply, entry, query, rows);
        return;
    }
    let searching = !query.is_empty();
    let all: Vec<&ModelsCatalogEntry> = reply
        .models
        .iter()
        .filter(|model| model.harness == code)
        .collect();
    let models: Vec<&ModelsCatalogEntry> = all
        .iter()
        .copied()
        .filter(|model| !searching || catalog_matches(model, query) || named)
        .filter(|model| searching || visible(inputs, model))
        .collect();
    if models.is_empty() {
        if named {
            rows.push(group_heading(inputs, code, label, &version, searching));
            match failure_row(reply, code, label) {
                Some(failure) if all.is_empty() => rows.push(failure),
                failure => rows.extend(failure.into_iter().chain([note(
                    &format!("{code}:none"),
                    if all.is_empty() {
                        "No models reported by this harness right now."
                    } else {
                        "Every model is hidden. Manage models shows them again."
                    },
                )])),
            }
        }
        return;
    }
    let heading = group_heading(inputs, code, label, &version, searching);
    let collapsed = matches!(
        heading,
        Row::Heading {
            collapsed: true,
            ..
        }
    );
    rows.push(heading);
    rows.extend(failure_row(reply, code, label));
    if collapsed {
        return;
    }
    let mut provider: Option<(&str, bool)> = None;
    let mut ordered = models;
    let group_by_provider = code == "opencode" && ui_for(inputs.harness_ui, code).is_some();
    if group_by_provider {
        // Stable within a provider: the daemon sorts by id.
        ordered.sort_by(|left, right| left.provider.cmp(&right.provider));
    }
    for model in ordered {
        if group_by_provider && provider.map(|(name, _)| name) != Some(model.provider.as_str()) {
            let group = format!("{code}/{}", model.provider);
            let collapsed = !searching && inputs.prefs.group_collapsed(&group);
            provider = Some((model.provider.as_str(), collapsed));
            rows.push(Row::Provider {
                key: format!("{code}:provider:{}", model.provider),
                title: provider_label_for(inputs.harness_ui, code, &model.id).unwrap_or_default(),
                group,
                collapsed,
            });
        }
        if provider.is_some_and(|(_, collapsed)| collapsed) {
            continue;
        }
        let key = match model.profile.as_deref() {
            Some(profile) => format!("{code}:profile:{profile}:{}", model.id),
            None => format!("{code}:{}", model.id),
        };
        let mut item = catalog_item(inputs, key, model, None);
        item.hidden = !visible(inputs, model);
        rows.push(Row::Choice(item));
    }
}

/// A harness's failed catalogue read, shown under its own heading even when
/// some of its models were read (a profile's source can fail alone).
fn failure_row(reply: &ModelsCatalogResponse, code: &str, label: &str) -> Option<Row> {
    let failure = reply
        .failures
        .iter()
        .find(|failure| failure.harness == code)?;
    Some(Row::Failure {
        key: format!("failure:{code}"),
        text: failure_text(label, failure),
    })
}

/// A failed harness read in plain words.
pub fn failure_text(label: &str, failure: &ModelsCatalogFailure) -> String {
    let why = match failure.code.as_str() {
        "busy" => "Swarm was busy reading other harnesses".to_owned(),
        _ if failure.message.trim().is_empty() => "the read failed".to_owned(),
        _ => failure.message.trim().trim_end_matches('.').to_owned(),
    };
    format!("{label} models not read: {why}.")
}

/// Whether Manage models shows `model`.
fn visible(inputs: &Inputs, model: &ModelsCatalogEntry) -> bool {
    inputs
        .prefs
        .model_visible(&model.harness, &model.provider, &model.id)
}

fn ui_for<'a>(
    inventory: Option<&'a HarnessListResponse>,
    harness: &str,
) -> Option<&'a HarnessUiCapabilities> {
    inventory?.ui_for(harness)
}

fn provider_label_for(
    inventory: Option<&HarnessListResponse>,
    harness: &str,
    id: &str,
) -> Option<String> {
    ui_for(inventory, harness).map(|ui| provider_label(ui.catalogue_provider.label(harness, id)))
}

fn effort_values(
    inputs: &Inputs,
    harness: &str,
    catalogue_efforts: Option<&[String]>,
) -> Vec<String> {
    if inputs.effort_locked {
        return Vec::new();
    }
    let Some(ui) = ui_for(inputs.harness_ui, harness) else {
        return Vec::new();
    };
    match ui.profile_field("effort") {
        Some(field) if !field.use_catalogue_efforts => field.values.clone(),
        _ => catalogue_efforts.unwrap_or_default().to_vec(),
    }
}

/// A harness heading that collapses; a search shows every group open.
fn group_heading(inputs: &Inputs, code: &str, label: &str, note: &str, searching: bool) -> Row {
    Row::Heading {
        key: format!("heading:{code}"),
        title: label.to_owned(),
        note: note.to_owned(),
        group: Some(code.to_owned()),
        collapsed: !searching && inputs.prefs.group_collapsed(code),
    }
}

/// Claude Code catalogue rows: the frozen documented aliases and full model
/// ids from `models.catalog` (each marked `documented_alias`), plus the CLI
/// default and the model id typed in the search. There is no live native
/// inventory; the typed row still covers ids outside the frozen list.
fn claude_rows(
    inputs: &Inputs,
    reply: &ModelsCatalogResponse,
    entry: &HarnessEntry,
    query: &str,
    rows: &mut Vec<Row>,
) {
    let code = "claude";
    let label = harness_label(code);
    let efforts = effort_values(inputs, code, None);
    let provider = provider_label_for(inputs.harness_ui, code, "").unwrap_or_default();
    let named = query.is_empty() || text_matches(&[code, label, &provider, "default"], query);
    let searching = !query.is_empty();
    let models: Vec<&ModelsCatalogEntry> = reply
        .models
        .iter()
        .filter(|model| model.harness == code)
        .filter(|model| !searching || catalog_matches(model, query))
        .filter(|model| searching || visible(inputs, model))
        .collect();
    let typed = typed_model_id(query);
    if !named && models.is_empty() && typed.is_none() {
        return;
    }
    let heading = group_heading(inputs, code, label, &version_note(entry), searching);
    let collapsed = matches!(
        heading,
        Row::Heading {
            collapsed: true,
            ..
        }
    );
    rows.push(heading);
    rows.extend(failure_row(reply, code, label));
    if collapsed {
        return;
    }
    for model in models {
        let key = format!("{code}:{}", model.id);
        let mut item = catalog_item(inputs, key, model, None);
        item.hidden = !visible(inputs, model);
        rows.push(Row::Choice(item));
    }
    let unlisted = Availability::unlisted(Some(reply), code);
    let item = |key: String, model: Option<String>, title: String, detail: String| {
        let effort = row_effort(inputs, &key, code, model.as_deref(), None, None);
        let provider = provider_label_for(inputs.harness_ui, code, model.as_deref().unwrap_or(""))
            .unwrap_or_default();
        Item {
            current: is_current(inputs.current, code, model.as_deref(), None),
            favorite: model
                .as_deref()
                .is_some_and(|model| is_favorite(&inputs.prefs.favorites, code, model)),
            key,
            kind: ItemKind::Model {
                harness: code.to_owned(),
                model,
                profile: None,
            },
            title,
            detail,
            effort,
            efforts: efforts.clone(),
            default: false,
            disabled: None,
            hidden: false,
            provider,
            availability: unlisted,
        }
    };
    if named {
        // Not `claude:<id>`: a catalogue may list a model whose id is
        // `default`, and two rows must never share a key (the highlight,
        // the row's effort and its native element follow the key).
        rows.push(Row::Choice(item(
            "claude::cli-default".to_owned(),
            None,
            "Default model".to_owned(),
            "the Claude Code CLI picks".to_owned(),
        )));
    }
    if let Some(typed) = typed {
        rows.push(Row::Choice(item(
            format!("claude::typed:{typed}"),
            Some(typed.to_owned()),
            typed.to_owned(),
            "use this model id".to_owned(),
        )));
    } else if query.is_empty() {
        rows.push(note(
            "claude:hint",
            "Type a model id to use one outside this list.",
        ));
    }
}

/// A search that reads as a Claude model id (one word, no spaces).
fn typed_model_id(query: &str) -> Option<&str> {
    let query = query.trim();
    (query.len() >= 3
        && query.len() <= 256
        && query.starts_with("claude")
        && !query.contains(char::is_whitespace)
        && !query.chars().any(char::is_control))
    .then_some(query)
}

/// A favorite or recent model as a row: matched against the catalogue
/// when its harness has one, greyed when it cannot start now.
fn remembered_item(
    inputs: &Inputs,
    reply: Option<&ModelsCatalogResponse>,
    key: String,
    known: &ModelRef,
) -> Item {
    let entry = reply.and_then(|reply| {
        reply
            .models
            .iter()
            .find(|model| model.harness == known.harness && model.id == known.model)
    });
    let installed = reply.map(|reply| {
        reply
            .harnesses
            .iter()
            .any(|entry| entry.harness == known.harness && entry.installed)
    });
    let mut item = match entry {
        Some(model) => catalog_item(inputs, key, model, known.effort.as_deref()),
        None => {
            let efforts = effort_values(inputs, &known.harness, None);
            Item {
                effort: row_effort(
                    inputs,
                    &key,
                    &known.harness,
                    Some(&known.model),
                    known.effort.as_deref(),
                    None,
                ),
                current: is_current(inputs.current, &known.harness, Some(&known.model), None),
                favorite: is_favorite(&inputs.prefs.favorites, &known.harness, &known.model),
                key,
                kind: ItemKind::Model {
                    harness: known.harness.clone(),
                    model: Some(known.model.clone()),
                    profile: None,
                },
                title: short_model(&known.model).to_owned(),
                detail: String::new(),
                efforts,
                default: false,
                disabled: None,
                hidden: false,
                provider: provider_label_for(inputs.harness_ui, &known.harness, &known.model)
                    .unwrap_or_default(),
                availability: Availability::unlisted(reply, &known.harness),
            }
        }
    };
    let harness = harness_label(&known.harness);
    item.detail = if item.provider.is_empty() {
        harness.to_owned()
    } else {
        format!("{harness} · {}", item.provider)
    };
    item.disabled = match installed {
        Some(false) => Some("not installed".to_owned()),
        // Claude Code has no catalogue to check against.
        Some(true) if entry.is_none() && known.harness != "claude" => {
            Some("not in the harness's catalogue now".to_owned())
        }
        _ => item.disabled.take(),
    };
    item
}

fn catalog_item(
    inputs: &Inputs,
    key: String,
    model: &ModelsCatalogEntry,
    remembered: Option<&str>,
) -> Item {
    let named_profile = model.profile.is_some();
    // A named profile is a preset: its frozen effort is display-only and
    // cannot be changed into a launch the profile will not honor.
    let efforts = if named_profile {
        Vec::new()
    } else {
        effort_values(inputs, &model.harness, model.efforts.as_deref())
    };
    Item {
        effort: if named_profile {
            model.default_effort.clone()
        } else {
            row_effort(
                inputs,
                &key,
                &model.harness,
                Some(&model.id),
                remembered,
                model.default_effort.as_deref(),
            )
        },
        current: is_current(
            inputs.current,
            &model.harness,
            Some(&model.id),
            model.profile.as_deref(),
        ),
        favorite: is_favorite(&inputs.prefs.favorites, &model.harness, &model.id),
        kind: ItemKind::Model {
            harness: model.harness.clone(),
            model: Some(model.id.clone()),
            profile: model.profile.clone(),
        },
        title: if model.harness == "opencode" {
            short_model(&model.display_name).to_owned()
        } else {
            model.display_name.clone()
        },
        detail: model
            .profile
            .as_deref()
            .map_or_else(String::new, |profile| format!("Preset · {profile}")),
        efforts,
        default: model.default,
        disabled: (model.availability == HELD)
            .then(|| "on hold: provider limit or outage".to_owned()),
        hidden: false,
        provider: provider_label_for(inputs.harness_ui, &model.harness, &model.id)
            .unwrap_or_default(),
        availability: Availability::of(&model.availability),
        key,
    }
}

/// The effort a row shows: chosen on it with ←/→, else the current
/// choice's (for its model), else the remembered one, else the default.
fn row_effort(
    inputs: &Inputs,
    key: &str,
    harness: &str,
    model: Option<&str>,
    remembered: Option<&str>,
    default: Option<&str>,
) -> Option<String> {
    if let Some(chosen) = inputs.efforts.get(key) {
        return Some(chosen.clone());
    }
    if let Choice::Model(pick) = inputs.current
        && pick.harness == harness
        && pick.model.as_deref() == model
        && remembered.is_none()
        && pick.effort.is_some()
    {
        return pick.effort.clone();
    }
    remembered.or(default).map(str::to_owned)
}

fn is_current(current: &Choice, harness: &str, model: Option<&str>, profile: Option<&str>) -> bool {
    match profile {
        Some(profile) => matches!(current, Choice::Preset(name) if name == profile),
        None => {
            matches!(current, Choice::Model(pick) if pick.harness == harness && pick.model.as_deref() == model)
        }
    }
}

fn is_favorite(favorites: &[ModelRef], harness: &str, model: &str) -> bool {
    favorites
        .iter()
        .any(|known| known.harness == harness && known.model == model)
}

fn item_matches(item: &Item, reply: Option<&ModelsCatalogResponse>, query: &str) -> bool {
    if let (ItemKind::Model { harness, model, .. }, Some(reply)) = (&item.kind, reply)
        && let Some(entry) = reply
            .models
            .iter()
            .find(|entry| &entry.harness == harness && Some(&entry.id) == model.as_ref())
        && catalog_matches(entry, query)
    {
        return true;
    }
    let harness = match &item.kind {
        ItemKind::Model { harness, .. } => harness.as_str(),
        _ => "",
    };
    text_matches(
        &[&item.title, &item.detail, harness, harness_label(harness)],
        query,
    )
}

/// Case-insensitive substring over any of `fields`.
fn text_matches(fields: &[&str], query: &str) -> bool {
    let query = query.to_lowercase();
    fields
        .iter()
        .any(|field| field.to_lowercase().contains(&query))
}

fn version_note(entry: &HarnessEntry) -> String {
    entry.version.clone().unwrap_or_default()
}

fn heading(key: &str, title: &str, note: &str) -> Row {
    Row::Heading {
        key: format!("heading:{key}"),
        title: title.to_owned(),
        note: note.to_owned(),
        group: None,
        collapsed: false,
    }
}

/// One way to reach a model: an agent app, the service behind it and the id
/// the app knows the model by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Way {
    pub harness: String,
    pub provider: String,
    pub id: String,
    pub label: String,
    pub visible: bool,
}

/// One model with every way to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelRow {
    pub title: String,
    pub ways: Vec<Way>,
}

impl ModelRow {
    fn version(&self) -> f64 {
        let mut words = self.title.split(' ').rev();
        words
            .find_map(|word| word.parse().ok().filter(|number| *number < 1000.0))
            .unwrap_or(0.0)
    }
}

/// The models of one maker, those of its own app first, the newest first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Maker {
    pub name: String,
    /// Its own agent app, when installed.
    pub own_app: Option<String>,
    /// How many of the models its own app offers.
    pub own: usize,
    pub models: Vec<ModelRow>,
}

/// The makers with an agent app of their own come first.
const MAKERS: [(&str, &str); 5] = [
    ("OpenAI", "codex"),
    ("Anthropic", "claude"),
    ("Google", "antigravity"),
    ("Meta", "muse"),
    ("xAI", "grok-build"),
];

/// Antigravity lists a model once per effort.
const LEVELS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

/// A model id in its words, without the service, the maker's name before the
/// model's own and what only tells one way from another.
fn model_words(harness: &str, id: &str) -> Vec<String> {
    let name = id.rsplit('/').next().unwrap_or(id).trim_start_matches('~');
    let name = name.split([':', '[']).next().unwrap_or(name);
    let mut words: Vec<String> = Vec::new();
    for word in name.split(['-', '_', ' ']).filter(|word| !word.is_empty()) {
        let short = |word: &str| {
            word.len() <= 2 && !word.starts_with('0') && word.bytes().all(|b| b.is_ascii_digit())
        };
        match words.last_mut() {
            // `opus-5-6` is version 5.6.
            Some(last) if short(word) && last.split('.').all(short) => {
                last.push('.');
                last.push_str(word);
            }
            _ => words.push(word.to_owned()),
        }
    }
    while words.len() > 1
        && words.last().is_some_and(|last| {
            matches!(last.as_str(), "free" | "contributor")
                || (harness == "antigravity" && LEVELS.contains(&last.as_str()))
        })
    {
        words.pop();
    }
    if words.len() > 2 && (MODEL_ORGS.contains(&words[0].as_str()) || words[0] == words[1]) {
        words.remove(0);
    }
    if harness == "claude" && words[0] != "claude" {
        words.insert(0, "claude".to_owned());
    }
    words
}

/// The name people use for a model: "GPT Astra 6.3", "Claude Opus 5.6",
/// "Muse Spark 1.3".
pub fn model_title(harness: &str, id: &str) -> String {
    let mut words = model_words(harness, id);
    let version = |word: &str| word.starts_with(|c: char| c.is_ascii_digit());
    if words.len() > 2
        && matches!(words[0].as_str(), "gpt" | "claude")
        && version(&words[1])
        && !version(&words[2])
    {
        let number = words.remove(1);
        words.push(number);
    }
    words
        .iter()
        .map(|word| match word.to_lowercase().as_str() {
            "gpt" | "glm" | "oss" | "ai" | "vl" => word.to_uppercase(),
            "minimax" => "MiniMax".to_owned(),
            _ if word.ends_with('b') && version(word) => word.to_uppercase(),
            _ => provider_label(word),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// How a model is reached: "Codex", "OpenCode through Kilo, free",
/// "Antigravity, high".
pub fn way_label(harness: &str, provider: &str, id: &str) -> String {
    let mut label = harness_label(harness).to_owned();
    let own = matches!(
        (harness, provider),
        ("codex", "openai") | ("grok-build", "xai") | ("claude" | "antigravity" | "muse", _)
    );
    if !own && provider != harness {
        let service = match provider {
            "commandcode" | "command-code" => "Command Code".to_owned(),
            other => provider_label(other),
        };
        label.push_str(&format!(" through {service}"));
    }
    let name = id.rsplit('/').next().unwrap_or(id);
    if harness == "antigravity"
        && let Some((_, level)) = name.rsplit_once('-')
        && LEVELS.contains(&level)
    {
        label.push_str(&format!(", {}", effort_name(level)));
    }
    for (mark, words) in [
        ("[1m]", ", 1M context"),
        ("free", ", free"),
        ("contributor", ", contributor"),
        (":tee", ", private"),
    ] {
        if name.ends_with(mark) {
            label.push_str(words);
        }
    }
    label
}

fn maker_of(title: &str) -> Option<&'static str> {
    let first = title.split(' ').next().unwrap_or_default();
    Some(match first {
        "GPT" | "Codex" => "OpenAI",
        "Claude" => "Anthropic",
        "Gemini" | "Gemma" => "Google",
        "Muse" | "Llama" => "Meta",
        "Grok" => "xAI",
        "DeepSeek" => "DeepSeek",
        _ if first.starts_with("Qwen") => "Qwen",
        _ => return None,
    })
}

/// The catalogue as people know it: makers, their models, and the ways to
/// each. `query` keeps what matches it.
pub fn makers(reply: &ModelsCatalogResponse, prefs: &Preferences, query: &str) -> Vec<Maker> {
    let mut found: std::collections::BTreeMap<String, (Option<String>, ModelRow)> =
        std::collections::BTreeMap::new();
    let installed = |harness: &str| {
        reply
            .harnesses
            .iter()
            .any(|entry| entry.harness == harness && entry.installed)
    };
    for model in reply
        .models
        .iter()
        .filter(|model| installed(&model.harness))
    {
        let title = model_title(&model.harness, &model.id);
        let (org, row) = found.entry(title.to_lowercase()).or_insert_with(|| {
            let ways = Vec::new();
            (None, ModelRow { title, ways })
        });
        if row
            .ways
            .iter()
            .any(|way| way.harness == model.harness && way.id == model.id)
        {
            continue;
        }
        // `kilo/aion-labs/aion-3.5`: the service, the maker, the model.
        let mut path = model.id.rsplit('/').skip(1);
        if let (Some(maker), Some(_)) = (path.next(), path.next()) {
            org.get_or_insert_with(|| {
                let words: Vec<String> = maker.split('-').map(provider_label).collect();
                words.join(" ")
            });
        }
        row.ways.push(Way {
            label: way_label(&model.harness, &model.provider, &model.id),
            visible: prefs.model_visible(&model.harness, &model.provider, &model.id),
            harness: model.harness.clone(),
            provider: model.provider.clone(),
            id: model.id.clone(),
        });
    }
    let mut makers: Vec<Maker> = MAKERS
        .iter()
        .map(|(name, harness)| Maker {
            name: (*name).to_owned(),
            own_app: installed(harness).then(|| (*harness).to_owned()),
            own: 0,
            models: Vec::new(),
        })
        .collect();
    let query = query.trim();
    for (org, mut row) in found.into_values() {
        let name = maker_of(&row.title)
            .map(str::to_owned)
            .or(org)
            .unwrap_or_else(|| "Others".to_owned());
        let ids = row.ways.iter().map(|way| way.id.as_str());
        let fields: Vec<&str> = ids.chain([name.as_str(), row.title.as_str()]).collect();
        if !query.is_empty() && !text_matches(&fields, query) {
            continue;
        }
        let own = MAKERS.iter().find(|(maker, _)| *maker == name);
        row.ways
            .sort_by_key(|way| own.is_none_or(|(_, harness)| *harness != way.harness));
        match makers.iter_mut().find(|maker| maker.name == name) {
            Some(maker) => maker.models.push(row),
            None => makers.push(Maker {
                name,
                own_app: None,
                own: 0,
                models: vec![row],
            }),
        }
    }
    makers.retain(|maker| !maker.models.is_empty());
    for maker in &mut makers {
        let app = maker.own_app.as_deref();
        let own = |row: &ModelRow| app.is_some_and(|app| row.ways[0].harness == app);
        maker.own = maker.models.iter().filter(|row| own(row)).count();
        maker.models.sort_by(|a, b| {
            (own(b).cmp(&own(a)))
                .then(b.version().total_cmp(&a.version()))
                .then(a.title.cmp(&b.title))
        });
    }
    let rest = makers
        .iter()
        .position(|maker| !MAKERS.iter().any(|(name, _)| *name == maker.name))
        .unwrap_or(makers.len());
    makers[rest..].sort_by_key(|maker| (maker.name == "Others", maker.name.to_lowercase()));
    makers
}

/// The services models come through: harness, service, name, how many
/// models and whether they are shown.
pub fn services(
    reply: &ModelsCatalogResponse,
    prefs: &Preferences,
) -> Vec<(String, String, String, usize, bool)> {
    let mut services: Vec<(String, String, String, usize, bool)> = Vec::new();
    for model in &reply.models {
        match services.iter_mut().find(|(harness, provider, ..)| {
            *harness == model.harness && *provider == model.provider
        }) {
            Some(service) => service.3 += 1,
            None => services.push((
                model.harness.clone(),
                model.provider.clone(),
                way_label(&model.harness, &model.provider, ""),
                1,
                prefs.group_visible(&model.harness, &model.provider),
            )),
        }
    }
    services.sort_by(|a, b| a.2.cmp(&b.2));
    services
}

fn note(key: &str, text: &str) -> Row {
    Row::Note {
        key: format!("note:{key}"),
        text: text.to_owned(),
    }
}

/// The highlight after moving `step` choosable rows from `from` (a row
/// key), clamped; the first choosable row when `from` is not shown.
pub fn moved(rows: &[Row], from: Option<&str>, step: isize) -> Option<String> {
    let keys: Vec<&str> = rows
        .iter()
        .filter_map(Row::choosable)
        .map(|item| item.key.as_str())
        .collect();
    let at = from.and_then(|from| keys.iter().position(|key| *key == from));
    let next = match at {
        None => 0,
        Some(at) => at
            .saturating_add_signed(step)
            .min(keys.len().saturating_sub(1)),
    };
    keys.get(next).map(|key| (*key).to_owned())
}

/// The row the highlight starts on: the current choice, else the first.
pub fn initial(rows: &[Row]) -> Option<String> {
    rows.iter()
        .filter_map(Row::choosable)
        .find(|item| item.current)
        .or_else(|| rows.iter().find_map(Row::choosable))
        .map(|item| item.key.clone())
}

/// The highlighted item, if it is shown and choosable.
pub fn find<'a>(rows: &'a [Row], key: Option<&str>) -> Option<&'a Item> {
    let key = key?;
    rows.iter()
        .filter_map(Row::choosable)
        .find(|item| item.key == key)
}

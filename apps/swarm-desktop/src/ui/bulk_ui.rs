//! Bulk actions (owner request 2026-11-17, k142): remove many project
//! registrations at once, archive every finished task and delete every
//! stopped task tree, for one project, one subproject or everything.
//!
//! Each reads exactly what it would touch first (every `agent.list` page,
//! `project.list`), then asks once, naming the count and what stays and
//! why, then shows progress and a result. Projects leave through one
//! revision-checked settings save (`config_client::remove_projects`, the
//! settings writer); one with a live task is kept with its reason, never
//! forced, and the daemon rechecks usage under the Store lock. Missing
//! registrations go through the stale-project cleanup plan and apply. Tasks go
//! through `agent.archive` / `agent.delete` one tree at a time, each with
//! its own ledger-held mutation id, so a refusal (an `unknown` turn cannot
//! be archived, a tree still stopping) is reported per task and an
//! uncertain outcome keeps its id for the next run. Delete removes records
//! only: folders, files, branches and native store files stay.

use super::*;
use eliot_core::api::{
    AgentArchiveRequest, AgentDeleteRequest, AgentTreeResponse, ArtifactKind, CleanupApplyRequest,
    CleanupApplyResponse, CleanupPlanRequest, CleanupScope,
};

/// What a bulk action does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BulkOp {
    RemoveProjects,
    ArchiveFinished,
    DeleteStopped,
}

impl BulkOp {
    fn verb(self) -> &'static str {
        match self {
            Self::RemoveProjects => "Remove",
            Self::ArchiveFinished => "Archive",
            Self::DeleteStopped => "Delete",
        }
    }

    fn doing(self) -> &'static str {
        match self {
            Self::RemoveProjects => "Removing",
            Self::ArchiveFinished => "Archiving",
            Self::DeleteStopped => "Deleting",
        }
    }

    fn done(self) -> &'static str {
        match self {
            Self::RemoveProjects => "Removed",
            Self::ArchiveFinished => "Archived",
            Self::DeleteStopped => "Deleted",
        }
    }

    fn noun(self, count: usize) -> String {
        match self {
            Self::RemoveProjects => eliot_core::count_words(count as u64, "project", "projects"),
            Self::ArchiveFinished => {
                eliot_core::count_words(count as u64, "finished task", "finished tasks")
            }
            Self::DeleteStopped => {
                eliot_core::count_words(count as u64, "stopped tree", "stopped trees")
            }
        }
    }
}

/// Which registrations or tasks a bulk action reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Pick {
    /// Settings › Projects' checked registrations (their IDs).
    Selected(Vec<String>),
    /// Registrations nothing uses: no live task, and the folder is gone or
    /// no task ever ran there.
    Unused,
    /// One missing registration's one-click remove (no confirmation): the
    /// registration id and the checkout the click targeted. The checkout
    /// travels into planning and is checked against the daemon's artifact
    /// before anything is applied: a repointed id never removes a folder
    /// the click did not target.
    Missing { project: String, checkout: String },
    /// The tasks of one project or subproject (its sidebar key), or of
    /// everything (`None`).
    Tasks(Option<String>),
}

/// One thing a bulk action acts on: a registration or a task tree's root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct BulkItem {
    pub(super) id: String,
    pub(super) name: String,
}

/// What a bulk action would do: the items, and what stays and why.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct BulkPlan {
    pub(super) items: Vec<BulkItem>,
    pub(super) kept: Vec<String>,
    affected_tasks: usize,
    missing_cleanup: Option<MissingCleanup>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct MissingCleanup {
    plan_id: String,
    artifact_id: String,
    /// The checkout the click targeted, verified against the daemon's
    /// cleanup-plan artifact before anything is applied.
    checkout: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Reading,
    Confirm,
    /// Acting; `stopping` once Stop was pressed (the running step ends).
    Running {
        stopping: bool,
    },
    Done,
}

/// The open bulk dialog. `seq` is the dialog's immutable epoch: every
/// read and step carries the epoch of the dialog that started it, so a
/// late reply can never land on a cancelled or replaced dialog (#682).
pub(super) struct BulkDialog {
    pub(super) seq: u64,
    pub(super) op: BulkOp,
    pub(super) pick: Pick,
    /// What it covers, in words ("all projects", "atlas-web").
    pub(super) scope: String,
    pub(super) phase: Phase,
    pub(super) plan: BulkPlan,
    /// A read or the save failed (definite or not).
    pub(super) error: Option<String>,
    /// Per item, in order: its name and how it went.
    pub(super) outcomes: Vec<(String, Outcome)>,
}

/// Done, or why not and whether that is uncertain.
pub(super) type Outcome = Result<(), (bool, String)>;

#[derive(Clone, Debug)]
pub(super) enum BulkMsg {
    /// The Projects label's "…" menu: the action whose key Reactor
    /// reported (`menu_ui::Action::from_key`), if any.
    Menu(Option<super::menu_ui::Action>),
    /// Read what an action would touch (the action, what, its scope).
    Start(BulkOp, Pick, String),
    /// The plan read for one dialog epoch, with the operation and
    /// selection it was read for.
    Planned(u64, BulkOp, Pick, String, Result<BulkPlan, String>),
    /// The confirmation's answer.
    Confirmed(bool),
    /// One task tree settled (its dialog epoch, its index).
    Stepped(u64, usize, MutationResult<usize>),
    /// The registrations' save settled (its dialog epoch): removed names
    /// and what stayed, or the save's error (whether it is uncertain, its
    /// words).
    Removed(u64, Result<(Vec<String>, Vec<String>), (bool, String)>),
    /// Stop after the running step.
    Stop,
    Closed,
}

/// Most names a confirmation lists before "and N more".
const LISTED: usize = 8;
/// `agent.list` pages a bulk read takes at most (1,000 rows each).
const PAGES: usize = 20;

/// Every listed Agent, page by page, under the `archived` filter.
fn read_agents(data_dir: &Path, archived: Option<&str>) -> Result<Vec<UiAgent>, String> {
    let mut agents = Vec::new();
    let mut after = None;
    for _ in 0..PAGES {
        let request = AgentListRequest {
            after: after.clone(),
            limit: 1_000,
            ..Default::default()
        };
        let page = load_agents_blocking(data_dir, &request, archived)?;
        let done = page.rows.is_empty() || page.next.is_none();
        after = page.next;
        agents.extend(page.rows);
        if done {
            return Ok(agents);
        }
    }
    Err("there are more tasks than one bulk action reads; try a single project".to_owned())
}

/// A project's scoped bulk action covers the tasks the daemon reads in that
/// project's organization group (each row's `organization`), exactly what
/// its sidebar section lists; nothing is matched by path here.
fn in_scope(agent: &UiAgent, scope: Option<&str>) -> bool {
    scope.is_none_or(|key| nav::group_key(agent.organization.as_deref()) == key)
}

/// A kept-count line ("3 live tasks stay: …"), or nothing for zero.
fn kept_line(count: usize, one: &str, many: &str, why: &str) -> Option<String> {
    (count > 0).then(|| {
        format!(
            "{} stay{}: {why}",
            eliot_core::count_words(count as u64, one, many),
            if count == 1 { "s" } else { "" }
        )
    })
}

/// Whether a planned read belongs to the open dialog: its epoch,
/// still reading, and the same operation and selection (#682).
fn planned_current(
    dialog: Option<&BulkDialog>,
    seq: u64,
    op: BulkOp,
    pick: &Pick,
    scope: &str,
) -> bool {
    dialog.is_some_and(|dialog| {
        dialog.seq == seq
            && dialog.phase == Phase::Reading
            && dialog.op == op
            && dialog.pick == *pick
            && dialog.scope == scope
    })
}

/// The one-click remove's target: the picked registration, but only when
/// the dialog's plan is bound to exactly that registration and its own
/// cleanup identity. A late plan from a cancelled Selected removal has no
/// cleanup identity and must never auto-apply here (#682).
fn missing_bound(dialog: &BulkDialog) -> Option<(String, MissingCleanup)> {
    let Pick::Missing { project, checkout } = &dialog.pick else {
        return None;
    };
    if dialog.plan.items.len() != 1 || dialog.plan.items[0].id != *project {
        return None;
    }
    dialog
        .plan
        .missing_cleanup
        .clone()
        .filter(|cleanup| same_checkout(&cleanup.checkout, checkout))
        .map(|cleanup| (project.clone(), cleanup))
}

/// What archiving or deleting would touch: the roots of top-level task
/// trees in scope (a tree goes with its root; the daemon refuses one whose
/// worker still runs).
fn plan_tasks(
    data_dir: &Path,
    op: BulkOp,
    scope: Option<&str>,
    show_archived: bool,
) -> Result<BulkPlan, String> {
    let agents = read_agents(data_dir, archived_filter(op, show_archived))?;
    Ok(task_plan(&agents, op, scope))
}

fn archived_filter(op: BulkOp, show_archived: bool) -> Option<&'static str> {
    (op == BulkOp::DeleteStopped || show_archived).then_some("include")
}

fn task_plan(agents: &[UiAgent], op: BulkOp, scope: Option<&str>) -> BulkPlan {
    let mut seen = HashSet::new();
    let roots: Vec<&UiAgent> = agents
        .iter()
        .filter(|agent| {
            agent.parent.is_none()
                && !agent.native_child
                && seen.insert(agent.id.as_str())
                && in_scope(agent, scope)
        })
        .collect();
    let mut plan = BulkPlan::default();
    let count = |keep: &dyn Fn(&UiAgent) -> bool| roots.iter().filter(|agent| keep(agent)).count();
    let item = |agent: &&UiAgent| BulkItem {
        id: agent.id.clone(),
        name: agent.title.clone(),
    };
    match op {
        BulkOp::ArchiveFinished => {
            plan.items = roots
                .iter()
                .filter(|agent| !agent.live() && !agent.archived)
                .map(item)
                .collect();
            plan.kept.extend(kept_line(
                count(&|agent| agent.live()),
                "live task",
                "live tasks",
                "still working, idle or waiting for you",
            ));
        }
        BulkOp::DeleteStopped => {
            use eliot_core::AgentState;
            plan.items = roots
                .iter()
                .filter(|agent| agent.state == AgentState::Stopped)
                .map(item)
                .collect();
            plan.affected_tasks = affected_tasks(agents, &plan.items);
            plan.kept.extend(kept_line(
                count(&|agent| agent.state == AgentState::Failed),
                "failed task",
                "failed tasks",
                "left for you to decide (Resume, Why or Archive)",
            ));
            plan.kept.extend(kept_line(
                count(&|agent| agent.state == AgentState::Lost),
                "lost task",
                "lost tasks",
                "left for Resume or Archive",
            ));
            plan.kept.extend(kept_line(
                count(&|agent| agent.live()),
                "live task",
                "live tasks",
                "still working, idle or waiting; a task is deleted once stopped",
            ));
        }
        BulkOp::RemoveProjects => {}
    }
    plan
}

fn affected_tasks(agents: &[UiAgent], roots: &[BulkItem]) -> usize {
    let mut children: HashMap<&str, Vec<&str>> = HashMap::new();
    for agent in agents {
        if let Some(parent) = agent.parent.as_deref() {
            children.entry(parent).or_default().push(&agent.id);
        }
    }
    let mut pending: Vec<_> = roots.iter().map(|item| item.id.as_str()).collect();
    let mut affected = HashSet::new();
    while let Some(id) = pending.pop() {
        if affected.insert(id)
            && let Some(children) = children.get(id)
        {
            pending.extend(children);
        }
    }
    affected.len()
}

/// Why a registration stays while its Git metadata refreshes.
const GIT_REFRESHING_USE: &str =
    "Git metadata is refreshing, so its tasks in worktrees are not known yet";

/// Each registration's usage, its name and whether its folder is gone.
/// The usage is unknown (`None`) while its Git metadata refreshes: tasks
/// in its linked worktrees are found through checkouts that are not read.
struct Registrations {
    rows: Vec<(String, String, Option<nav::Use>, bool)>,
}

fn read_registrations(data_dir: &Path) -> Result<Registrations, String> {
    let registrations = load_projects_blocking(data_dir)?;
    let agents = read_agents(data_dir, Some("include"))?;
    let checkouts = project_checkouts(&registrations);
    let pairs: Vec<(String, String)> = registrations
        .iter()
        .map(|registration| (registration.id.clone(), registration.workspace.clone()))
        .collect();
    let usage = nav::registration_use(&pairs, &agents, &checkouts);
    Ok(Registrations {
        rows: registrations
            .iter()
            .map(|registration| {
                (
                    registration.id.clone(),
                    nav::place_label(&registration.workspace, &checkouts),
                    (!registration.git_refreshing)
                        .then(|| usage.get(&registration.id).copied().unwrap_or_default()),
                    registration.missing,
                )
            })
            .collect(),
    })
}

/// A registration's use in words, for what stays.
fn use_words(usage: nav::Use) -> String {
    if usage.live > 0 {
        format!(
            "{} working, idle or waiting",
            eliot_core::count_words(usage.live as u64, "task is", "tasks are")
        )
    } else {
        format!(
            "{} ran there",
            eliot_core::count_words(usage.tasks as u64, "task", "tasks")
        )
    }
}

fn plan_projects(data_dir: &Path, pick: &Pick) -> Result<BulkPlan, String> {
    let registrations = read_registrations(data_dir)?;
    let mut plan = BulkPlan::default();
    for (id, name, usage, missing) in registrations.rows {
        let wanted = match pick {
            Pick::Selected(ids) => ids.contains(&id),
            Pick::Unused => true,
            Pick::Missing { .. } | Pick::Tasks(_) => false,
        };
        if !wanted {
            continue;
        }
        let Some(usage) = usage else {
            plan.kept.push(format!("{name}: {GIT_REFRESHING_USE}"));
            continue;
        };
        let removable = usage.live == 0
            && match pick {
                Pick::Unused => missing || usage.tasks == 0,
                _ => true,
            };
        if removable {
            plan.items.push(BulkItem { id, name });
        } else {
            plan.kept.push(format!("{name}: {}", use_words(usage)));
        }
    }
    Ok(plan)
}

fn plan_missing_project(
    data_dir: &Path,
    project: &str,
    name: String,
    checkout: &str,
    retained: Option<MissingCleanup>,
) -> Result<BulkPlan, String> {
    let mut plan = BulkPlan::default();
    let cleanup = if let Some(retained) = retained {
        // A retained identity from an earlier dialog never survives a
        // repoint: the checkout must still be the clicked one.
        if !same_checkout(&retained.checkout, checkout) {
            return Err(format!(
                "The project now points at a different folder; review {name} again."
            ));
        }
        retained
    } else {
        let request = CleanupPlanRequest {
            scope: CleanupScope::Project,
            project: Some(project.to_owned()),
            older_than: None,
            refresh_inventory: false,
            stopped_worktree_holds: false,
            stopped_older_than: None,
            retire_native_store: None,
            worktree_cache_boot: None,
            continuation: None,
        };
        let matches = |item: &eliot_core::api::CleanupCandidate| {
            item.artifact.kind == ArtifactKind::ProjectRegistration
                && item.artifact.project == project
        };
        let reply = client::block_on(client::cleanup_plan_page(data_dir, request, |page| {
            page.items.iter().any(matches)
        }))
        .map_err(|error| error.user_message())?;
        let Some(item) = reply.items.iter().find(|item| matches(item)) else {
            return Err(
                "The daemon did not return this project registration in the cleanup plan."
                    .to_owned(),
            );
        };
        // The id may have been repointed after the click: only the
        // artifact for the clicked checkout may be applied.
        if !same_checkout(&item.artifact.path, checkout) {
            return Err(format!(
                "The project now points at {} instead of {checkout}; review {name} again.",
                item.artifact.path
            ));
        }
        if item.verdict != "safe" {
            plan.kept.push(format!("{name}: {}", item.reason));
            return Ok(plan);
        }
        MissingCleanup {
            plan_id: reply.plan_id,
            artifact_id: item.artifact.id.clone(),
            checkout: checkout.to_owned(),
        }
    };
    plan.items.push(BulkItem {
        id: project.to_owned(),
        name,
    });
    plan.missing_cleanup = Some(cleanup);
    Ok(plan)
}

fn apply_missing_project(
    data_dir: &Path,
    name: &str,
    cleanup: MissingCleanup,
    id: String,
) -> Result<(Vec<String>, Vec<String>), (bool, String)> {
    let request = CleanupApplyRequest {
        id,
        plan_id: cleanup.plan_id,
        delete_remote: false,
        artifacts: Some(vec![cleanup.artifact_id.clone()]),
    };
    let reply: CleanupApplyResponse = client::block_on(eliot_client::client_call_typed(
        data_dir,
        "cleanup.apply",
        &request,
    ))
    .map_err(|error| (crate::state::uncertain(&error), error.user_message()))?;
    let mut matches = reply
        .items
        .iter()
        .filter(|item| item.artifact_id == cleanup.artifact_id);
    let outcome = matches
        .next()
        .filter(|_| reply.plan_id == request.plan_id && matches.next().is_none())
        .ok_or_else(|| {
            (
                true,
                "The cleanup reply did not identify the selected registration.".to_owned(),
            )
        })?;
    let reason = outcome
        .reason
        .as_deref()
        .unwrap_or("cleanup outcome unavailable");
    match outcome.outcome.as_str() {
        "removed" => Ok((vec![name.to_owned()], Vec::new())),
        "skipped" => Ok((Vec::new(), vec![format!("{name}: {reason}")])),
        _ => Err((true, reason.to_owned())),
    }
}

/// Remove the registrations in one settings save, after checking again
/// that none got a live task meanwhile; read back what is gone.
fn remove_checked(
    data_dir: &Path,
    items: &[BulkItem],
) -> Result<(Vec<String>, Vec<String>), (bool, String)> {
    let definite = |error: String| (false, error);
    let now = read_registrations(data_dir).map_err(definite)?;
    let mut kept = Vec::new();
    let mut ids = Vec::new();
    for item in items {
        match now.rows.iter().find(|(id, ..)| *id == item.id) {
            // Its checkout facts are unknown, so it is not taken as unused.
            Some((_, _, None, _)) => kept.push(format!("{}: {GIT_REFRESHING_USE}", item.name)),
            Some((_, _, Some(usage), _)) if usage.live > 0 => kept.push(format!(
                "{}: {} since the review",
                item.name,
                use_words(*usage)
            )),
            Some(_) => ids.push(item.id.clone()),
            None => kept.push(format!("{}: already removed", item.name)),
        }
    }
    if ids.is_empty() {
        return Ok((Vec::new(), kept));
    }
    client::block_on(config_client::remove_projects(data_dir, &ids))
        .map_err(|error| (crate::state::uncertain(&error), error.user_message()))?;
    let after = client::block_on(config_client::list_projects(data_dir)).map_err(|error| {
        (
            true,
            format!("saved, but the project list was not read back: {error}"),
        )
    })?;
    let mut removed = Vec::new();
    for item in items.iter().filter(|item| ids.contains(&item.id)) {
        if after.iter().any(|registration| registration.id == item.id) {
            kept.push(format!("{}: still registered after the save", item.name));
        } else {
            removed.push(item.name.clone());
        }
    }
    Ok((removed, kept))
}

impl DesktopApp {
    pub(super) fn bulk_update(&mut self, msg: BulkMsg, context: &ComponentContext<Self>) {
        match msg {
            // Only an action the Projects label's menu offers runs.
            BulkMsg::Menu(action) => {
                match action.filter(|action| super::sidebar_ui::BULK_MENU.contains(action)) {
                    Some(super::menu_ui::Action::ArchiveAllFinished) => self.start_bulk(
                        BulkOp::ArchiveFinished,
                        Pick::Tasks(None),
                        "all projects".to_owned(),
                        context,
                    ),
                    Some(super::menu_ui::Action::DeleteAllStopped) => self.start_bulk(
                        BulkOp::DeleteStopped,
                        Pick::Tasks(None),
                        "all projects".to_owned(),
                        context,
                    ),
                    Some(super::menu_ui::Action::RemoveUnused) => self.start_bulk(
                        BulkOp::RemoveProjects,
                        Pick::Unused,
                        "all projects".to_owned(),
                        context,
                    ),
                    _ => {}
                }
            }
            BulkMsg::Start(op, pick, scope) => self.start_bulk(op, pick, scope, context),
            BulkMsg::Planned(seq, op, pick, scope, result) => {
                // A late plan from a cancelled or replaced dialog never
                // lands on whatever is open now (#682).
                if !planned_current(self.bulk.as_ref(), seq, op, &pick, &scope) {
                    return;
                }
                // The owner's own names, where they gave one.
                let result = result.map(|mut plan| {
                    for item in &mut plan.items {
                        let name = if op == BulkOp::RemoveProjects {
                            self.nav
                                .projects
                                .iter()
                                .find(|project| project.id == item.id)
                                .map(|project| self.project_label(project))
                        } else {
                            self.prefs
                                .display_name(&format!("agent:{}", item.id))
                                .map(str::to_owned)
                        };
                        if let Some(name) = name {
                            item.name = name;
                        }
                    }
                    plan
                });
                let Some(dialog) = self.bulk.as_mut() else {
                    return;
                };
                match result {
                    Ok(plan) => {
                        dialog.plan = plan;
                        dialog.phase = Phase::Confirm;
                        // The missing folder's one click needs no question.
                        if matches!(dialog.pick, Pick::Missing { .. })
                            && !dialog.plan.items.is_empty()
                        {
                            self.bulk_update(BulkMsg::Confirmed(true), context);
                        }
                    }
                    Err(error) => {
                        dialog.error = Some(error);
                        dialog.phase = Phase::Done;
                    }
                }
            }
            BulkMsg::Confirmed(false) | BulkMsg::Closed => {
                let acted = self
                    .bulk
                    .take()
                    .is_some_and(|dialog| matches!(dialog.phase, Phase::Done));
                if acted {
                    self.after_bulk(context);
                }
            }
            BulkMsg::Confirmed(true) => {
                let Some(dialog) = self.bulk.as_mut() else {
                    return;
                };
                if dialog.phase != Phase::Confirm || dialog.plan.items.is_empty() {
                    return;
                }
                dialog.phase = Phase::Running { stopping: false };
                let seq = dialog.seq;
                if dialog.op == BulkOp::RemoveProjects {
                    let Ok(data_dir) = self.data_dir.clone() else {
                        return;
                    };
                    let missing = matches!(dialog.pick, Pick::Missing { .. });
                    if missing {
                        // The one-click remove runs only for the plan bound
                        // to its exact registration and cleanup identity;
                        // a late Selected plan (no cleanup identity) or a
                        // mismatched one never removes here (#682).
                        let bound = missing_bound(dialog);
                        let Some((project, cleanup)) = bound else {
                            dialog.error = Some(
                                "The removal plan no longer matches this project; review again."
                                    .to_owned(),
                            );
                            dialog.phase = Phase::Done;
                            return;
                        };
                        let name = dialog
                            .plan
                            .items
                            .first()
                            .map(|item| item.name.clone())
                            .unwrap_or_default();
                        self.missing_cleanup
                            .insert(project.clone(), cleanup.clone());
                        let id = self
                            .ledger
                            .id_for(&missing_cleanup_key(&project, &cleanup.checkout));
                        let _task = context.spawn_background(move |_| {
                            Message::Bulk(BulkMsg::Removed(
                                seq,
                                apply_missing_project(&data_dir, &name, cleanup, id),
                            ))
                        });
                    } else {
                        let items = dialog.plan.items.clone();
                        let _task = context.spawn_background(move |_| {
                            Message::Bulk(BulkMsg::Removed(seq, remove_checked(&data_dir, &items)))
                        });
                    }
                } else {
                    self.bulk_step(0, context);
                }
            }
            BulkMsg::Stop => {
                if let Some(dialog) = self.bulk.as_mut()
                    && let Phase::Running { stopping } = &mut dialog.phase
                {
                    *stopping = true;
                }
            }
            BulkMsg::Stepped(seq, index, outcome) => {
                // Only the running step's own reply advances the chain:
                // duplicates and late steps never record twice.
                if !step_current(self.bulk.as_ref(), seq, index) {
                    return;
                }
                self.bulk_stepped(index, outcome, context)
            }
            BulkMsg::Removed(seq, result) => {
                if !removal_current(self.bulk.as_ref(), seq) {
                    return;
                }
                let Some(dialog) = self.bulk.as_mut() else {
                    return;
                };
                if let Pick::Missing { project, checkout } = &dialog.pick
                    && !matches!(&result, Err((true, _)))
                {
                    self.ledger
                        .complete(&missing_cleanup_key(project, checkout));
                    self.missing_cleanup
                        .remove(&missing_cleanup_key(project, checkout));
                }
                match result {
                    Ok((removed, kept)) => {
                        dialog
                            .outcomes
                            .extend(removed.into_iter().map(|name| (name, Ok(()))));
                        dialog.plan.kept.extend(kept);
                    }
                    Err(error) => dialog.error = Some(save_words(error)),
                }
                dialog.phase = Phase::Done;
                let quiet = matches!(dialog.pick, Pick::Missing { .. })
                    && dialog.error.is_none()
                    && dialog.plan.kept.is_empty();
                self.after_bulk(context);
                if quiet {
                    let name = self
                        .bulk
                        .take()
                        .and_then(|dialog| dialog.outcomes.first().map(|(name, _)| name.clone()))
                        .unwrap_or_default();
                    self.set_status(format!("Removed {name}: its folder was gone."));
                }
            }
        }
    }

    /// Open the dialog and read what the action would touch.
    pub(super) fn start_bulk(
        &mut self,
        op: BulkOp,
        pick: Pick,
        scope: String,
        context: &ComponentContext<Self>,
    ) {
        if self.bulk.is_some() {
            return;
        }
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        self.close_menu();
        self.bulk_seq += 1;
        let seq = self.bulk_seq;
        self.bulk = Some(BulkDialog {
            seq,
            op,
            pick: pick.clone(),
            scope: scope.clone(),
            phase: Phase::Reading,
            plan: BulkPlan::default(),
            error: None,
            outcomes: Vec::new(),
        });
        let show_archived = self.nav.show_archived;
        let retained = match &pick {
            Pick::Missing { project, checkout } => self
                .missing_cleanup
                .get(&missing_cleanup_key(project, checkout))
                .cloned(),
            _ => None,
        };
        let _task = context.spawn_background(move |_| {
            let plan = match &pick {
                Pick::Tasks(scope) => plan_tasks(&data_dir, op, scope.as_deref(), show_archived),
                Pick::Missing { project, checkout } => {
                    plan_missing_project(&data_dir, project, scope.clone(), checkout, retained)
                }
                _ => plan_projects(&data_dir, &pick),
            };
            Message::Bulk(BulkMsg::Planned(seq, op, pick, scope, plan))
        });
    }

    /// Archive or delete the plan's task at `index`.
    fn bulk_step(&mut self, index: usize, context: &ComponentContext<Self>) {
        let Some(dialog) = self.bulk.as_ref() else {
            return;
        };
        let Some(item) = dialog.plan.items.get(index) else {
            return;
        };
        let Ok(data_dir) = self.data_dir.clone() else {
            return;
        };
        let op = dialog.op;
        let seq = dialog.seq;
        let agent = item.id.clone();
        let mutation = self.ledger.id_for(&step_key(op, &agent));
        let _task = context.spawn_background(move |_| {
            let outcome = match op {
                BulkOp::ArchiveFinished => client::block_on(async {
                    let request = AgentArchiveRequest {
                        id: mutation.clone(),
                        agent: agent.clone(),
                        archived: true,
                    };
                    request.validate()?;
                    let reply: AgentTreeResponse =
                        eliot_client::client_call_typed(&data_dir, "agent.archive", &request)
                            .await?;
                    Ok(reply.affected)
                }),
                _ => client::block_on(async {
                    let request = AgentDeleteRequest {
                        native_subtree: false,
                        native_subtree_generation: None,
                        id: mutation.clone(),
                        agent: agent.clone(),
                    };
                    request.validate()?;
                    let reply: AgentTreeResponse =
                        eliot_client::client_call_typed(&data_dir, "agent.delete", &request)
                            .await?;
                    Ok(reply.affected)
                }),
            };
            Message::Bulk(BulkMsg::Stepped(seq, index, outcome))
        });
    }

    fn bulk_stepped(
        &mut self,
        index: usize,
        outcome: MutationResult<usize>,
        context: &ComponentContext<Self>,
    ) {
        let Some(dialog) = self.bulk.as_mut() else {
            return;
        };
        let Some(item) = dialog.plan.items.get(index).cloned() else {
            return;
        };
        let key = step_key(dialog.op, &item.id);
        let result = match outcome {
            Ok(_) => Ok(()),
            Err(error) => Err((crate::state::uncertain(&error), error.user_message())),
        };
        // A definite outcome releases the id; an uncertain one keeps it,
        // so the next run asks the daemon about the same request.
        if !matches!(result, Err((true, _))) {
            self.ledger.complete(&key);
        }
        let Some(dialog) = self.bulk.as_mut() else {
            return;
        };
        dialog.outcomes.push((item.name, result));
        let stopping = matches!(dialog.phase, Phase::Running { stopping: true });
        if !stopping && index + 1 < dialog.plan.items.len() {
            self.bulk_step(index + 1, context);
        } else {
            dialog.phase = Phase::Done;
            self.after_bulk(context);
        }
    }

    /// Read what a bulk action changed: projects, settings and the list.
    fn after_bulk(&mut self, context: &ComponentContext<Self>) {
        self.after_settings_saved(context);
        self.shell_update(ShellMsg::RefreshRequested, context);
    }

    /// The bulk dialog: the question, the progress or the result.
    pub(super) fn bulk_dialog(
        &self,
        dialog: &BulkDialog,
        context: &mut ViewContext<Self>,
    ) -> ContentDialog {
        let count = dialog.plan.items.len();
        // Projects are named in the list; tasks say where they are.
        let place = if dialog.op == BulkOp::RemoveProjects {
            String::new()
        } else {
            format!(" in {}", dialog.scope)
        };
        let title = match dialog.phase {
            Phase::Reading => format!("{}: reading {}…", dialog.op.verb(), dialog.scope),
            Phase::Confirm if count == 0 => {
                format!("Nothing to {}{place}", dialog.op.verb().to_lowercase())
            }
            Phase::Confirm if dialog.op == BulkOp::DeleteStopped => format!(
                "Delete {}{place} ({} affected)?",
                dialog.op.noun(count),
                eliot_core::count_words(dialog.plan.affected_tasks as u64, "task", "tasks"),
            ),
            Phase::Confirm => format!("{} {}{place}?", dialog.op.verb(), dialog.op.noun(count)),
            Phase::Running { .. } => format!(
                "{} {} of {}…",
                dialog.op.doing(),
                (dialog.outcomes.len() + 1).min(count),
                count
            ),
            Phase::Done => format!("Done{place}"),
        };
        let mut lines: Vec<KeyedView> = Vec::new();
        let mut line = |key: String, view: View| lines.push(KeyedView::new(key, view));
        match dialog.phase {
            Phase::Reading => line(
                "reading".to_owned(),
                StackPanel::new()
                    .orientation(Orientation::Horizontal)
                    .spacing(tokens::spacing::SM)
                    .children((
                        controls::spinner(),
                        controls::secondary("Reading every task and project…"),
                    ))
                    .into(),
            ),
            Phase::Confirm => {
                for (index, item) in dialog.plan.items.iter().take(LISTED).enumerate() {
                    line(
                        format!("item:{index}"),
                        controls::body(format!("• {}", item.name))
                            .text_trimming(TextTrimming::CharacterEllipsis)
                            .into(),
                    );
                }
                if count > LISTED {
                    line(
                        "more".to_owned(),
                        controls::secondary(format!("and {} more", count - LISTED)).into(),
                    );
                }
                if count > 0 {
                    line(
                    "what".to_owned(),
                    controls::secondary(match dialog.op {
                        BulkOp::RemoveProjects => {
                            "Swarm removes these project registrations. Their checkouts, workspace files, branches and task records stay. You can add a checkout again in Settings › Projects."
                        }
                        BulkOp::ArchiveFinished => {
                            "Archived tasks leave the list; Show archived brings them back, and Unarchive restores one."
                        }
                        BulkOp::DeleteStopped => {
                            "Swarm removes each listed task tree, its records and clean, merged worktrees Swarm created. Project checkouts and Git branches stay on disk. Where allowed, Swarm removes native chats it created. A tree that needs approval to permanently delete spawned native chats stays until you delete it individually. Attached chats are not selected."
                        }
                    })
                    .text_wrapping(TextWrapping::Wrap)
                    .into(),
                );
                }
            }
            Phase::Running { stopping } => line(
                "running".to_owned(),
                StackPanel::new()
                    .orientation(Orientation::Horizontal)
                    .spacing(tokens::spacing::SM)
                    .children((
                        controls::spinner(),
                        controls::secondary(if stopping {
                            "Stopping after this one…"
                        } else {
                            "Each one is checked by Swarm as it goes."
                        }),
                    ))
                    .into(),
            ),
            Phase::Done => {
                let done = dialog
                    .outcomes
                    .iter()
                    .filter(|(_, result)| result.is_ok())
                    .count();
                line(
                    "summary".to_owned(),
                    controls::text(
                        format!("{} {}.", dialog.op.done(), dialog.op.noun(done)),
                        tokens::text::HEADER,
                    )
                    .into(),
                );
                let names: Vec<&String> = dialog
                    .outcomes
                    .iter()
                    .filter(|(_, result)| result.is_ok())
                    .map(|(name, _)| name)
                    .collect();
                for (index, name) in names.iter().take(LISTED).enumerate() {
                    line(
                        format!("done:{index}"),
                        controls::body(format!("• {name}"))
                            .text_trimming(TextTrimming::CharacterEllipsis)
                            .into(),
                    );
                }
                if names.len() > LISTED {
                    line(
                        "done-more".to_owned(),
                        controls::secondary(format!("and {} more", names.len() - LISTED)).into(),
                    );
                }
                let left = count.saturating_sub(dialog.outcomes.len());
                if left > 0 && dialog.error.is_none() && dialog.op != BulkOp::RemoveProjects {
                    line(
                        "left".to_owned(),
                        controls::secondary(format!(
                            "Stopped before the other {}.",
                            eliot_core::count_words(left as u64, "one", "ones")
                        ))
                        .into(),
                    );
                }
                for (index, (name, result)) in dialog.outcomes.iter().enumerate() {
                    if let Err((uncertain, why)) = result {
                        let words = if *uncertain {
                            format!(
                                "{name}: not confirmed ({why}); running it again asks about the same request"
                            )
                        } else {
                            format!("{name}: not {} ({why})", dialog.op.done().to_lowercase())
                        };
                        line(
                            format!("refused:{index}"),
                            controls::body(words)
                                .foreground(ThemeBrush::SystemCritical)
                                .text_wrapping(TextWrapping::Wrap)
                                .is_text_selection_enabled(true)
                                .into(),
                        );
                    }
                }
            }
        }
        if let Some(error) = &dialog.error {
            line(
                "error".to_owned(),
                controls::body(error.clone())
                    .foreground(ThemeBrush::SystemCritical)
                    .text_wrapping(TextWrapping::Wrap)
                    .is_text_selection_enabled(true)
                    .into(),
            );
        }
        if !dialog.plan.kept.is_empty() && dialog.phase != Phase::Reading {
            line(
                "kept-title".to_owned(),
                controls::text("Kept", tokens::text::HEADER).into(),
            );
            for (index, kept) in dialog.plan.kept.iter().enumerate() {
                line(
                    format!("kept:{index}"),
                    controls::secondary(kept.clone())
                        .text_wrapping(TextWrapping::Wrap)
                        .into(),
                );
            }
        }
        let close_label = match dialog.phase {
            Phase::Done => "Close",
            Phase::Running { .. } => "Stop",
            _ => "Cancel",
        };
        let close_message = match dialog.phase {
            Phase::Running { .. } => BulkMsg::Stop,
            Phase::Done => BulkMsg::Closed,
            _ => BulkMsg::Confirmed(false),
        };
        let close = controls::text_button()
            .element_ref(&self.dialog.close)
            .is_enabled(
                !matches!(dialog.phase, Phase::Running { stopping: true })
                    && !(dialog.op == BulkOp::RemoveProjects
                        && matches!(dialog.phase, Phase::Running { .. })),
            )
            .automation_name(format!("{close_label} {}", dialog.op.verb().to_lowercase()))
            .on_click(context.message(Message::Bulk(close_message)))
            .content(controls::label(close_label));
        let primary: Option<View> = if dialog.phase == Phase::Confirm && count > 0 {
            let label = format!("{} {}", dialog.op.verb(), dialog.op.noun(count));
            Some(
                controls::destructive()
                    .element_ref(&self.dialog.primary)
                    .automation_name(format!("Confirm: {label}"))
                    .on_click(context.message(Message::Bulk(BulkMsg::Confirmed(true))))
                    .content(controls::label(&label))
                    .into(),
            )
        } else {
            None
        };
        super::dialog_ui::surface(
            context,
            self.dialog.epoch,
            title,
            StackPanel::new()
                .spacing(tokens::spacing::XS)
                .keyed_children(lines)
                .into(),
            super::dialog_ui::actions(close.into(), primary),
            460.0,
        )
    }
}

/// The ledger key of one bulk step.
fn missing_cleanup_key(project: &str, checkout: &str) -> String {
    format!("cleanup.project:{project}\u{1f}{checkout}")
}

/// Whether two checkout paths name the same folder.
fn same_checkout(left: &str, right: &str) -> bool {
    crate::nav::path_key(left) == crate::nav::path_key(right)
}

/// Whether a stepped reply answers the step the dialog is running: its
/// epoch, the running phase, and the current step index.
fn step_current(dialog: Option<&BulkDialog>, seq: u64, index: usize) -> bool {
    dialog.is_some_and(|dialog| {
        dialog.seq == seq
            && matches!(dialog.phase, Phase::Running { .. })
            && index == dialog.outcomes.len()
    })
}

/// Whether a removal reply answers the dialog's running apply: its epoch
/// and the running phase. The apply is spawned once, on the single
/// Confirm-to-Running transition, so a second reply is always stale.
fn removal_current(dialog: Option<&BulkDialog>, seq: u64) -> bool {
    dialog.is_some_and(|dialog| dialog.seq == seq && matches!(dialog.phase, Phase::Running { .. }))
}

fn step_key(op: BulkOp, agent: &str) -> String {
    match op {
        BulkOp::ArchiveFinished => format!("archive:{agent}:true"),
        _ => format!("delete:{agent}"),
    }
}

/// The settings save's error in words.
fn save_words((uncertain, error): (bool, String)) -> String {
    if uncertain {
        format!("The save was not confirmed: {error}. Review again before removing more.")
    } else {
        format!("Nothing was removed: {error}")
    }
}

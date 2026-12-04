//! Timer schedules, due slots, and manual runs beside their owning rule state.
//!
//! The daemon computes due slots; Store persists the schedule, the slot cursor,
//! and the ordinary firing admission. Event-rule traversal stays in `rules`.

use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::TaskCreateRequest;

pub struct FolderTaskInput {
    pub assignment_key: String,
    pub brief: String,
    pub max_busy: u64,
    pub task: Option<TaskCreateRequest>,
    pub project_id: String,
    pub project_revision: i64,
    pub workflow_revision: i64,
}

struct FolderTimerTask<'a> {
    input: FolderTaskInput,
    secrets: &'a core::SecretPolicy,
}

enum FolderTimerAdmission {
    Admitted(Box<Command>, Vec<Event>),
    AtCapacity {
        max_busy: u64,
        blocking_tasks: Vec<String>,
        count: u64,
    },
}

enum ManualTimerAction<'a> {
    Command(SubmitCommand),
    FolderTask(FolderTimerTask<'a>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimerDefinitionInput {
    pub id: String,
    pub schedule_revision: i64,
    pub schedule: core::api::TimerSchedule,
    pub enabled: bool,
    pub initial_next_due_at: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimerSlotCommit {
    pub scheduled_at_ms: i64,
    pub next_due_at_ms: Option<i64>,
    pub action: Option<SubmitCommand>,
    pub skip_code: Option<String>,
    pub skip_capacity_message: Option<String>,
    pub idle_assignment: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimerSlotAdmission {
    pub state: core::api::TimerStateView,
    pub parent: Option<Command>,
    pub child: Option<Admission>,
    pub events: Vec<Event>,
    pub is_new: bool,
    pub blocked: bool,
}

impl<'a> RuleFiringKey<'a> {
    fn timer(
        principal: &'a str,
        state: &'a core::api::RuleStateView,
        schedule_revision: i64,
        slot_ms: i64,
    ) -> Result<Self> {
        let parent_id =
            derived_timer_id("parent", principal, &state.id, schedule_revision, slot_ms)?;
        let child_id =
            derived_timer_id("action-0", principal, &state.id, schedule_revision, slot_ms)?;
        let mut args = json!({
            "rule": state.id,
            "schedule_revision": schedule_revision,
            "scheduled_at_ms": slot_ms,
        });
        if let Some(project) = &state.project {
            args["project"] = json!(project);
        }
        Ok(Self {
            principal,
            state,
            trigger_cause: None,
            once_per_key: None,
            rate_key: None,
            identity: RuleFiringIdentity::Timer {
                schedule_revision,
                slot_ms,
            },
            verb: "rule",
            args,
            script_context: None,
            run_rate_limit: None,
            parent_digest: None,
            parent_id,
            child_id,
        })
    }

    fn manual(
        principal: &'a str,
        state: &'a core::api::RuleStateView,
        parent_id: &'a str,
        parent_digest: Vec<u8>,
        include: Option<&str>,
    ) -> Result<Self> {
        let mut args = json!({"rule": state.id});
        if let Some(project) = &state.project {
            args["project"] = json!(project);
        }
        if let Some(include) = include {
            args["include"] = json!(include);
        }
        Ok(Self {
            principal,
            state,
            trigger_cause: None,
            once_per_key: None,
            rate_key: None,
            identity: RuleFiringIdentity::Manual,
            verb: "timer.run",
            args,
            script_context: None,
            run_rate_limit: None,
            parent_digest: Some(parent_digest),
            parent_id: parent_id.to_owned(),
            child_id: derived_manual_timer_id(principal, &state.id, parent_id)?,
        })
    }
}

fn derived_timer_id(
    purpose: &str,
    principal: &str,
    rule: &str,
    schedule_revision: i64,
    slot_ms: i64,
) -> Result<String> {
    let digest = canonical::digest(&json!({
        "domain": RULE_COMMAND_ID_DOMAIN,
        "purpose": purpose,
        "principal": principal,
        "rule": rule,
        "schedule_revision": schedule_revision,
        "scheduled_at_ms": slot_ms,
    }))?;
    let bytes: [u8; 16] = digest[..16]
        .try_into()
        .map_err(|_| Error::new(ErrorCode::Internal, "timer command digest is too short"))?;
    Ok(Ulid::from_bytes(bytes).to_string())
}

fn derived_manual_timer_id(principal: &str, rule: &str, mutation_id: &str) -> Result<String> {
    let digest = canonical::digest(&json!({
        "domain": RULE_COMMAND_ID_DOMAIN,
        "purpose": "action-0",
        "principal": principal,
        "rule": rule,
        "mutation_id": mutation_id,
    }))?;
    let bytes: [u8; 16] = digest[..16]
        .try_into()
        .map_err(|_| Error::new(ErrorCode::Internal, "manual timer digest is too short"))?;
    Ok(Ulid::from_bytes(bytes).to_string())
}

impl Store {
    /// Settings-owned pauses fence new admissions without rewriting the
    /// retained rule, schedule or assignment admissions.
    pub fn set_paused_assignment_timers(&mut self, rules: &[String]) -> Result<bool> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let existing = {
                let mut query = tx
                    .prepare("SELECT rule FROM paused_assignment_timers ORDER BY rule")
                    .map_err(sql_error!())?;
                query
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(sql_error!())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            if existing == rules {
                return Ok(false);
            }
            tx.execute("DELETE FROM paused_assignment_timers", [])
                .map_err(sql_error!())?;
            for rule in rules {
                tx.execute("INSERT INTO paused_assignment_timers VALUES (?1)", [rule])
                    .map_err(sql_error!())?;
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(true)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn get_timer_state(
        &self,
        principal: &str,
        id: &str,
    ) -> Result<Option<core::api::TimerStateView>> {
        validate_principal_rule(principal, id)?;
        validate_rule_principal_read(&self.connection, principal)?;
        let mut view = load_timer_state(&self.connection, principal, id)?.map(|timer| timer.view);
        if principal == "owner"
            && let Some(state) = &mut view
            && let Some(key) = id.strip_prefix("assignment-")
            && state
                .last_outcome
                .as_deref()
                .is_none_or(|code| matches!(code, "task_admitted" | "not_found" | "missed"))
        {
            let current: Option<String> = self.connection.query_row(
                "SELECT t.status FROM assignment_admissions a JOIN tasks t ON t.id=a.task_id
                 WHERE a.assignment_key=?1
                 ORDER BY t.status NOT IN ('done','cancelled') DESC,t.created_at DESC,t.id DESC LIMIT 1",
                [key],
                |row| row.get(0),
            ).optional().map_err(sql_error!())?;
            if let Some(status) = current {
                state.last_outcome = Some(format!("task_{status}"));
            }
        }
        Ok(view)
    }

    pub fn rule_has_open_actions(&self, principal: &str, rule: &str) -> Result<bool> {
        has_open_rule_actions(&self.connection, principal, rule)
    }

    pub fn sync_folder_timer_wait(
        &mut self,
        rule: &str,
        wait: Option<&core::api::OwnerWait>,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| sync_folder_timer_wait_tx(tx, rule, wait, now))
    }

    /// Return a bounded page of persisted due timers. The caller computes the
    /// selected slot outside the Store lock and supplies it to [`Self::commit_timer_slot_arbitrated`].
    pub fn list_due_timer_states(
        &self,
        principal: &str,
        after_id: Option<&str>,
        due_by_ms: i64,
        limit: usize,
    ) -> Result<Vec<core::api::TimerStateView>> {
        validate_rule_principal_read(&self.connection, principal)?;
        validate_limit(limit)?;
        if let Some(after_id) = after_id {
            require_nonempty(after_id, "timer cursor")?;
        }
        let mut statement = self
            .connection
            .prepare(
                "SELECT t.principal, t.rule, t.schedule_revision, t.trigger, t.anchor,
                        t.last_key, t.next_due_at, t.catch_up,
                        r.enabled AND p.rule IS NULL, r.paused_reason, t.last_outcome
                 FROM timers t
                 JOIN rule_state r ON r.principal = t.principal AND r.rule = t.rule
                 LEFT JOIN paused_assignment_timers p ON t.principal = 'owner' AND p.rule = t.rule
                 WHERE t.principal = ?1 AND (?2 IS NULL OR t.rule > ?2)
                   AND t.next_due_at IS NOT NULL AND t.next_due_at <= ?3
                   AND r.enabled = 1 AND r.paused_reason IS NULL
                 ORDER BY t.rule LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![principal, after_id, due_by_ms, limit as i64],
                timer_record_from_row,
            )
            .map_err(sql_error!())?;
        let mut timers = Vec::new();
        for row in rows {
            timers.push(timer_view_from_record(row.map_err(sql_error!())?)?);
        }
        enforce_page_bytes(&mut timers)?;
        Ok(timers)
    }

    /// Read a committed timer slot before its caller prepares or freezes an action.
    ///
    /// `state` and `scheduled_at_ms` identify the retained slot only. Current timer
    /// enablement, rate limits and project registration are deliberately not checked
    /// on replay. The returned state is reread from Store so a stale caller snapshot
    /// cannot repeat the timer cursor.
    pub fn replay_timer_slot(
        &self,
        principal: &str,
        state: &core::api::TimerStateView,
        scheduled_at_ms: i64,
    ) -> Result<Option<TimerSlotAdmission>> {
        require_nonempty(principal, "principal")?;
        state.validate()?;
        let parent_id = derived_timer_id(
            "parent",
            principal,
            &state.id,
            state.schedule_revision,
            scheduled_at_ms,
        )?;
        let Some(parent) = load_command(&self.connection, &parent_id)? else {
            return Ok(None);
        };
        if parent.principal != principal
            || parent.verb != "rule"
            || parent.args.get("rule").and_then(Value::as_str) != Some(state.id.as_str())
            || parent.args.get("schedule_revision").and_then(Value::as_i64)
                != Some(state.schedule_revision)
            || parent.args.get("scheduled_at_ms").and_then(Value::as_i64) != Some(scheduled_at_ms)
            || parent.args.get("project").and_then(Value::as_str) != state.project.as_deref()
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "scheduled timer parent does not match its slot identity",
            ));
        }
        let expected_children = recorded_rule_children(&parent).ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "scheduled timer parent has no child set",
            )
        })?;
        let child_id = derived_timer_id(
            "action-0",
            principal,
            &state.id,
            state.schedule_revision,
            scheduled_at_ms,
        )?;
        if expected_children.len() > 1
            || expected_children
                .first()
                .is_some_and(|child| child.as_str() != Some(child_id.as_str()))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "scheduled timer parent has an invalid fixed child set",
            ));
        }
        let child = load_rule_child(&self.connection, &parent.id, &child_id)?;
        if expected_children.is_empty() == child.is_some() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "scheduled timer child rows differ from the retained parent",
            ));
        }
        let state = load_timer_state(&self.connection, principal, &state.id)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "scheduled timer parent has no retained timer state",
                )
            })?
            .view;
        Ok(Some(TimerSlotAdmission {
            state,
            parent: Some(parent),
            child,
            events: Vec::new(),
            is_new: false,
            blocked: false,
        }))
    }

    /// Commit one scheduled slot with its ordinary rule-action child, fixed parent,
    /// action accounting, and numeric cursor in one writer transaction.
    pub fn commit_timer_slot_arbitrated(
        &mut self,
        principal: &str,
        state: &core::api::TimerStateView,
        slot: TimerSlotCommit,
        arbitration: Option<crate::ArbitratedTimer>,
        now: i64,
    ) -> Result<TimerSlotAdmission> {
        self.ensure_writer_healthy()?;
        let result = self.commit_timer_slot_inner(principal, state, slot, arbitration, None, now);
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn commit_folder_timer_slot(
        &mut self,
        state: &core::api::TimerStateView,
        slot: TimerSlotCommit,
        rule_revision: i64,
        folder: FolderTaskInput,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<TimerSlotAdmission> {
        self.ensure_task_control_durable()?;
        self.ensure_writer_healthy()?;
        let task = FolderTimerTask {
            input: folder,
            secrets,
        };
        let result = self.commit_timer_slot_inner(
            "owner",
            state,
            slot,
            None,
            Some((rule_revision, task)),
            now,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    fn commit_timer_slot_inner(
        &mut self,
        principal: &str,
        state: &core::api::TimerStateView,
        slot: TimerSlotCommit,
        arbitration: Option<crate::ArbitratedTimer>,
        folder: Option<(i64, FolderTimerTask<'_>)>,
        now: i64,
    ) -> Result<TimerSlotAdmission> {
        require_nonempty(principal, "principal")?;
        state.validate()?;
        validate_timer_slot(&slot, now)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let rule = load_rule_state(&tx, principal, &state.id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "timer rule was not found"))?;
        let stored = load_timer_state(&tx, principal, &state.id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "timer state was not found"))?;
        let mut key = RuleFiringKey::timer(
            principal,
            &rule.view,
            state.schedule_revision,
            slot.scheduled_at_ms,
        )?;
        if let Some(parent) = load_command(&tx, &key.parent_id)? {
            if !key.matches_parent(&parent, principal) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "timer parent id is bound to another scheduled slot",
                ));
            }
            if stored
                .view
                .last_key
                .is_none_or(|last| last < slot.scheduled_at_ms)
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "timer parent exists before its slot cursor commit",
                ));
            }
            let child = load_rule_child(&tx, &key.parent_id, &key.child_id)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(TimerSlotAdmission {
                state: stored.view,
                parent: Some(parent),
                child,
                events: Vec::new(),
                is_new: false,
                blocked: false,
            });
        }
        if stored
            .view
            .last_key
            .is_some_and(|last| slot.scheduled_at_ms < last)
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer slot is older than the persisted cursor",
            ));
        }
        if stored.view.last_key == Some(slot.scheduled_at_ms) {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(TimerSlotAdmission {
                state: stored.view,
                parent: None,
                child: None,
                events: Vec::new(),
                is_new: false,
                blocked: false,
            });
        }
        validate_rule_principal_tx(&tx, principal)?;
        // An assignment can be paused by settings while the worker prepares
        // this slot outside the writer lock. Keep the cursor and worker alive.
        if rule.view.enabled && rule.view.paused_reason.is_none() && !stored.view.enabled {
            return Ok(TimerSlotAdmission {
                state: stored.view,
                parent: None,
                child: None,
                events: Vec::new(),
                is_new: false,
                blocked: false,
            });
        }
        if stored.view != *state || !stored.view.enabled || !rule.view.enabled {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer state is stale or disabled",
            ));
        }
        if stored.view.schedule_revision != state.schedule_revision
            || stored
                .view
                .next_due_at
                .is_none_or(|due| slot.scheduled_at_ms < due)
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer slot is not at or after the persisted next due time",
            ));
        }
        if slot
            .next_due_at_ms
            .is_some_and(|next| next <= slot.scheduled_at_ms)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "next timer due time must be after its committed slot",
            ));
        }
        if has_open_rule_actions(&tx, principal, &state.id)? {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(TimerSlotAdmission {
                state: stored.view,
                parent: None,
                child: None,
                events: Vec::new(),
                is_new: false,
                blocked: true,
            });
        }

        if folder.is_none()
            && principal == "owner"
            && (arbitration.is_some()
                || slot
                    .action
                    .as_ref()
                    .is_some_and(|action| action.args.get("assignment").is_some()))
            && let Some(key) = state.id.strip_prefix("assignment-")
            && crate::assignment::assignment_task_cutover_on(&tx, key)?
        {
            return Err(Error::new(
                ErrorCode::ArbitrationRetry,
                "Folder timer has switched to Task admission",
            ));
        }

        if let Some(arbitration) = &arbitration
            && let Some(reason) = arbitration.wait.clone()
        {
            crate::launch_queue::write_timer_wait(
                &tx,
                state,
                &arbitration.project,
                &crate::TimerWait {
                    reason,
                    route: arbitration.route.clone(),
                    owner_automation: arbitration.owner_automation,
                },
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(TimerSlotAdmission {
                state: stored.view,
                parent: None,
                child: None,
                events: Vec::new(),
                is_new: false,
                blocked: true,
            });
        }

        let mut events = Vec::new();
        let mut parent = None;
        let mut child = None;
        // What the owner reads back for this slot: the code that skipped or
        // rejected it, or nothing once the action is admitted.
        let mut outcome = None;
        if let Some((revision, task)) = folder {
            if rule.view.revision != revision || slot.action.is_some() {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Folder timer definition changed before admission",
                ));
            }
            tx.execute_batch("SAVEPOINT folder_timer_admission")
                .map_err(sql_error!())?;
            match admit_folder_timer_action_tx(&tx, &mut key, task, None, now) {
                Ok(FolderTimerAdmission::Admitted(receipt, facts)) => {
                    tx.execute_batch("RELEASE folder_timer_admission")
                        .map_err(sql_error!())?;
                    parent = Some(*receipt);
                    events.extend(facts);
                    outcome = Some("task_admitted".to_owned());
                }
                Ok(FolderTimerAdmission::AtCapacity { max_busy, .. }) => {
                    tx.execute_batch("RELEASE folder_timer_admission")
                        .map_err(sql_error!())?;
                    let wait = core::api::OwnerWait {
                        reason: format!("Folder assignment max_busy {max_busy} reached"),
                        next_step:
                            "Swarm will retry this timer slot when a Task slot is available."
                                .to_owned(),
                        next_at_ms: None,
                        owner_action: None,
                    };
                    sync_folder_timer_wait_tx(&tx, &state.id, Some(&wait), now)?;
                    commit_transaction(tx, &self.write_faulted)?;
                    return Ok(TimerSlotAdmission {
                        state: stored.view,
                        parent: None,
                        child: None,
                        events: Vec::new(),
                        is_new: false,
                        blocked: true,
                    });
                }
                Err(error)
                    if error.code != ErrorCode::BadState
                        && core::is_deterministic_pre_admission_rejection(error.code.as_str()) =>
                {
                    tx.execute_batch(
                        "ROLLBACK TO folder_timer_admission; RELEASE folder_timer_admission",
                    )
                    .map_err(sql_error!())?;
                    if let Some(args) = key.args.as_object_mut() {
                        args.remove("task_create");
                    }
                    let (receipt, facts) = reject_timer_fire_tx(&tx, &key, &error, now)?;
                    parent = Some(receipt);
                    events.extend(facts);
                    outcome = Some(error.code.as_str().to_owned());
                }
                Err(error) => return Err(error),
            }
            sync_folder_timer_wait_tx(&tx, &state.id, None, now)?;
        } else if let Some(mut action) = slot.action {
            let action_rejection = if action.verb == "run" {
                let expected_context = expected_timer_script_context(
                    &rule.view,
                    &stored.view,
                    core::api::ScriptTimerInvocation::Scheduled {
                        scheduled_at_ms: slot.scheduled_at_ms,
                    },
                )?;
                match validate_timer_script_run_request(&action, &expected_context) {
                    Ok(()) => {
                        key.script_context = Some(expected_context);
                        None
                    }
                    Err(error)
                        if error.code == ErrorCode::RuleActionBindingInvalid
                            || core::is_deterministic_pre_admission_rejection(
                                error.code.as_str(),
                            ) =>
                    {
                        Some(error.code)
                    }
                    Err(error) => return Err(error),
                }
            } else if !valid_timer_action_request(&action) {
                Some(ErrorCode::RuleActionBindingInvalid)
            } else {
                None
            };
            let rejected = if let Some(code) = action_rejection {
                Some(code)
            } else {
                match validate_project_rule_action_tx(&tx, principal, &action) {
                    Err(error)
                        if core::is_deterministic_pre_admission_rejection(error.code.as_str()) =>
                    {
                        Some(error.code)
                    }
                    Err(error) => return Err(error),
                    Ok(_) => {
                        let limit = rule_action_limit(&rule)?;
                        let (scoped_count, last_action_at, global) = rule_action_counts(
                            &tx,
                            principal,
                            &state.id,
                            action.target.as_deref().map(parse_agent_id).transpose()?,
                            &limit,
                            None,
                            now,
                        )?;
                        if rule_limit_reached(scoped_count, limit.max)
                            || rule_min_interval_reached(last_action_at, &limit, now)
                            || global >= GLOBAL_RULE_ACTION_LIMIT
                        {
                            Some(ErrorCode::RateLimited)
                        } else {
                            None
                        }
                    }
                }
            };
            if let Some(code) = rejected {
                outcome = Some(code.as_str().to_owned());
                let error = Error::new(code.clone(), code.as_str());
                let (rejected_parent, event) = reject_timer_fire_tx(&tx, &key, &error, now)?;
                parent = Some(rejected_parent);
                events.extend(event);
            } else {
                if action.verb == "run" {
                    // Freeze the admission rate policy in the committed timer
                    // parent; output validation must not depend on the rule
                    // definition revision remaining retained.
                    key.run_rate_limit = Some(rule_action_limit(&rule)?);
                }
                let limits = self.hierarchy_limits;
                let policy = self.capacity_policy.as_deref();
                let admission = if let Some(arbitration) = &arbitration {
                    action.args["admission_mode"] = json!("arbitrated");
                    crate::launch_queue::check_arbitrated_project(&tx, &arbitration.project)
                        .and_then(|()| {
                            admit_rule_action_tx(&tx, &key, action, now, limits, policy, None)
                        })
                } else {
                    admit_rule_action_tx(&tx, &key, action, now, limits, policy, None)
                };
                match admission {
                    Ok((admitted_parent, admitted_child, admitted_events)) => {
                        if let Some(arbitration) = &arbitration {
                            if admitted_child.command.verb == "launch" {
                                capacity::reject_if_uses_blocked_scope_tx(
                                    &tx,
                                    admitted_child.command.target.as_deref(),
                                    policy,
                                    &arbitration.blocked_scopes,
                                )?;
                            }
                            crate::launch_queue::advance_cursor(&tx, &arbitration.project)?;
                        }
                        parent = Some(admitted_parent);
                        child = Some(admitted_child);
                        events.extend(admitted_events);
                    }
                    Err(error)
                        if let Some(arbitration) = &arbitration
                            && let Some(wait) = crate::TimerWait::from_error(
                                &error,
                                arbitration.route.clone(),
                                arbitration.owner_automation,
                            ) =>
                    {
                        crate::launch_queue::write_timer_wait(
                            &tx,
                            state,
                            &arbitration.project,
                            &wait,
                        )?;
                        commit_transaction(tx, &self.write_faulted)?;
                        return Ok(TimerSlotAdmission {
                            state: stored.view,
                            parent: None,
                            child: None,
                            events: Vec::new(),
                            is_new: false,
                            blocked: true,
                        });
                    }
                    Err(error)
                        if core::is_deterministic_pre_admission_rejection(error.code.as_str()) =>
                    {
                        outcome = Some(error.code.as_str().to_owned());
                        let (rejected_parent, rejected_events) =
                            reject_timer_fire_tx(&tx, &key, &error, now)?;
                        parent = Some(rejected_parent);
                        events.extend(rejected_events);
                    }
                    Err(error) => return Err(error),
                }
            }
        } else {
            outcome = slot.skip_code.clone();
            // The cursor records every slot. A repeated bare outcome adds
            // nothing to the event history, while capacity diagnostics can
            // carry new detail even when their reason code is unchanged.
            if !slot.idle_assignment
                && (outcome != stored.view.last_outcome || slot.skip_capacity_message.is_some())
            {
                let mut data = json!({
                    "rule": state.id,
                    "schedule_revision": state.schedule_revision,
                    "scheduled_at_ms": slot.scheduled_at_ms,
                    "reason": slot.skip_code,
                });
                if let Some(message) = slot.skip_capacity_message {
                    data["message"] = json!(message);
                    data["where"] = json!("store.admission.capacity");
                }
                events.push(insert_rule_event(&tx, now, "rule.skipped", data)?);
            }
        }

        if arbitration.is_some() {
            tx.execute("DELETE FROM assignment_waits WHERE timer=?1", [&state.id])
                .map_err(sql_error!())?;
        }
        let next_state = update_timer_slot_tx(
            &tx,
            principal,
            &stored,
            slot.scheduled_at_ms,
            slot.next_due_at_ms,
            outcome,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(TimerSlotAdmission {
            state: next_state,
            parent,
            child,
            events,
            is_new: true,
            blocked: false,
        })
    }

    /// Resolve a retained manual timer parent before the Router reevaluates
    /// current timer, mode, or action gates.
    pub fn replay_timer_run(
        &self,
        principal: &str,
        request: &core::api::TimerRunRequest,
    ) -> Result<Option<Command>> {
        require_nonempty(principal, "principal")?;
        request.validate()?;
        validate_ulid(&request.id)?;
        Ok(replay_timer_run_tx(&self.connection, principal, request)?.map(|(parent, _)| parent))
    }

    /// Atomically admit a manual run using the external mutation ULID as its
    /// parent ID. It never advances the scheduled timer cursor.
    pub fn admit_manual_timer_run(
        &mut self,
        principal: &str,
        request: &core::api::TimerRunRequest,
        state: &core::api::TimerStateView,
        expected_rule_revision: i64,
        action: SubmitCommand,
        now: i64,
    ) -> Result<TimerSlotAdmission> {
        self.ensure_writer_healthy()?;
        let result = self.admit_manual_timer_run_inner(
            principal,
            request,
            state,
            expected_rule_revision,
            ManualTimerAction::Command(action),
            now,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn admit_manual_folder_timer_run(
        &mut self,
        request: &core::api::TimerRunRequest,
        state: &core::api::TimerStateView,
        expected_rule_revision: i64,
        input: FolderTaskInput,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<TimerSlotAdmission> {
        self.ensure_task_control_durable()?;
        self.ensure_writer_healthy()?;
        let result = self.admit_manual_timer_run_inner(
            "owner",
            request,
            state,
            expected_rule_revision,
            ManualTimerAction::FolderTask(FolderTimerTask { input, secrets }),
            now,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    fn admit_manual_timer_run_inner(
        &mut self,
        principal: &str,
        request: &core::api::TimerRunRequest,
        state: &core::api::TimerStateView,
        expected_rule_revision: i64,
        action: ManualTimerAction<'_>,
        now: i64,
    ) -> Result<TimerSlotAdmission> {
        require_nonempty(principal, "principal")?;
        request.validate()?;
        validate_ulid(&request.id)?;
        let digest = timer_run_digest(request)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if let Some((parent, child)) = replay_timer_run_tx(&tx, principal, request)? {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(TimerSlotAdmission {
                state: state.clone(),
                parent: Some(parent),
                child,
                events: Vec::new(),
                is_new: false,
                blocked: false,
            });
        }
        let project = validate_rule_principal_tx(&tx, principal)?;
        if request.project.as_deref()
            != project
                .as_ref()
                .map(|registration| registration.id.as_str())
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "timer project does not match its rule principal",
            ));
        }
        let rule = load_rule_state(&tx, principal, &request.rule)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "timer rule was not found"))?;
        if rule.view.revision != expected_rule_revision {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer rule definition changed before manual run admission",
            ));
        }
        state.validate()?;
        if write_exists(&tx, &request.id)? {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "timer mutation id is already used",
            ));
        }
        validate_id_age(&request.id, now)?;
        let command = match &action {
            ManualTimerAction::Command(command) => Some(command),
            ManualTimerAction::FolderTask(_) => None,
        };
        if let Some(command) = command {
            validate_manual_assignment_include(principal, request, command)?;
            if principal == "owner"
                && let Some(key) = command
                    .args
                    .pointer("/assignment/key")
                    .and_then(Value::as_str)
                && crate::assignment::assignment_task_cutover_on(&tx, key)?
            {
                return Err(Error::new(
                    ErrorCode::ArbitrationRetry,
                    "Folder timer switched to Task admission. Retry this timer.run with the same mutation ID.",
                ));
            }
            let valid = if command.verb == "run" {
                valid_targetless_rule_run_request(command)
            } else {
                valid_timer_action_request(command)
            };
            if !valid {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    if command.verb == "run" {
                        "timer Run must be targetless and have no Agent bindings"
                    } else {
                        "timer action is not a valid rule action"
                    },
                ));
            }
            validate_project_rule_action_tx(&tx, principal, command)?;
        }
        if state.id != request.rule {
            return Err(Error::new(
                ErrorCode::Invalid,
                "timer state does not match the request",
            ));
        }
        let timer = load_timer_state(&tx, principal, &request.rule)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "timer state was not found"))?;
        if timer.view.schedule_revision != state.schedule_revision {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer schedule changed before manual run admission",
            ));
        }
        if !timer.view.enabled || !rule.view.enabled {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer is disabled or paused",
            ));
        }
        let timer_context = if let Some(command) = command.filter(|command| command.verb == "run") {
            let expected = expected_timer_script_context(
                &rule.view,
                &timer.view,
                core::api::ScriptTimerInvocation::Manual {
                    parent_command_id: request.id.clone(),
                },
            )?;
            validate_timer_script_run_request(command, &expected)?;
            Some(expected)
        } else {
            None
        };
        if has_open_rule_actions(&tx, principal, &request.rule)? {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(TimerSlotAdmission {
                state: timer.view,
                parent: None,
                child: None,
                events: Vec::new(),
                is_new: false,
                blocked: true,
            });
        }
        let limit = rule_action_limit(&rule)?;
        let (scoped_count, last_action_at, global) = rule_action_counts(
            &tx,
            principal,
            &request.rule,
            command
                .and_then(|command| command.target.as_deref())
                .map(parse_agent_id)
                .transpose()?,
            &limit,
            None,
            now,
        )?;
        if rule_limit_reached(scoped_count, limit.max)
            || rule_min_interval_reached(last_action_at, &limit, now)
            || global >= GLOBAL_RULE_ACTION_LIMIT
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer action rate limit is reached",
            ));
        }

        let mut key = RuleFiringKey::manual(
            principal,
            &rule.view,
            &request.id,
            digest,
            request.include.as_deref(),
        )?;
        let action = match action {
            ManualTimerAction::FolderTask(folder) => {
                let admission = admit_folder_timer_action_tx(
                    &tx,
                    &mut key,
                    folder,
                    request.include.as_deref(),
                    now,
                )?;
                let (parent, events) = match admission {
                    FolderTimerAdmission::Admitted(parent, events) => (parent, events),
                    FolderTimerAdmission::AtCapacity {
                        max_busy,
                        blocking_tasks,
                        count,
                    } => {
                        let mut message = format!(
                            "Folder assignment max_busy {max_busy} reached. Blocking Tasks: {}",
                            blocking_tasks.join(", ")
                        );
                        if count > blocking_tasks.len() as u64 {
                            message.push_str(&format!(
                                " and {} more",
                                count - blocking_tasks.len() as u64
                            ));
                        }
                        return Err(Error::new(ErrorCode::Busy, message));
                    }
                };
                if timer.view.next_due_at.is_none_or(|due| due > now) {
                    sync_folder_timer_wait_tx(&tx, &request.rule, None, now)?;
                }
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(TimerSlotAdmission {
                    state: timer.view,
                    parent: Some(*parent),
                    child: None,
                    events,
                    is_new: true,
                    blocked: false,
                });
            }
            ManualTimerAction::Command(command) => command,
        };
        key.script_context = timer_context;
        if action.verb == "run" {
            // Freeze the admission rate policy in the committed timer parent;
            // output validation must not depend on the rule definition
            // revision remaining retained.
            key.run_rate_limit = Some(limit);
        }
        let limits = self.hierarchy_limits;
        let policy = self.capacity_policy.as_deref();
        match admit_rule_action_tx(&tx, &key, action, now, limits, policy, None) {
            Ok((parent, child, events)) => {
                commit_transaction(tx, &self.write_faulted)?;
                Ok(TimerSlotAdmission {
                    state: timer.view,
                    parent: Some(parent),
                    child: Some(child),
                    events,
                    is_new: true,
                    blocked: false,
                })
            }
            Err(error) if core::is_deterministic_pre_admission_rejection(error.code.as_str()) => {
                let (parent, events) = reject_timer_fire_tx(&tx, &key, &error, now)?;
                commit_transaction(tx, &self.write_faulted)?;
                Ok(TimerSlotAdmission {
                    state: timer.view,
                    parent: Some(parent),
                    child: None,
                    events,
                    is_new: true,
                    blocked: false,
                })
            }
            Err(error) => Err(error),
        }
    }
}

fn sync_folder_timer_wait_tx(
    tx: &Transaction<'_>,
    rule: &str,
    wait: Option<&core::api::OwnerWait>,
    now: i64,
) -> Result<()> {
    crate::coordination::sync_owner_wait_tx(tx, &format!("folder-timer:{rule}"), wait, now)
}

fn admit_folder_timer_action_tx(
    tx: &Transaction<'_>,
    key: &mut RuleFiringKey<'_>,
    folder: FolderTimerTask<'_>,
    include: Option<&str>,
    now: i64,
) -> Result<FolderTimerAdmission> {
    use crate::{assignment, projects, tasks};
    let FolderTimerTask { input, secrets } = folder;
    if key.principal != "owner"
        || key.state.project.is_some()
        || key.state.id != format!("assignment-{}", input.assignment_key)
        || include != key.args.get("include").and_then(Value::as_str)
        || include.is_some_and(|name| name != input.brief)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Folder Task requires its exact Owner timer",
        ));
    }
    if command_binding(tx, &key.parent_id)?.is_some() || write_exists(tx, &key.parent_id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Folder timer operation id is already used",
        ));
    }
    let (task_receipt, mut events) =
        match assignment::folder_admission_on(tx, &input.assignment_key, &input.brief)? {
            Some(Some(task_id)) => (
                tasks::folder_task_create_receipt_on(tx, &task_id)?,
                Vec::new(),
            ),
            Some(None) => {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "A legacy Agent already owns this brief",
                ));
            }
            None => {
                assignment::validate_folder_source_on(
                    tx,
                    &input.assignment_key,
                    &input.brief,
                    include,
                )?;
                let request = input.task.ok_or_else(|| {
                    Error::new(
                        ErrorCode::StaleSubject,
                        "The expected folder Task receipt is missing",
                    )
                })?;
                let registration = projects::project_registration_tx(tx, &input.project_id)?;
                if request.definition.project_id != input.project_id
                    || registration.is_none_or(|project| project.revision != input.project_revision)
                    || request.id == key.parent_id
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "Folder Task project or timer identity changed before admission",
                    ));
                }
                if let Some((blocking_tasks, count)) =
                    assignment::folder_task_blockers_on(tx, &input.assignment_key, input.max_busy)?
                {
                    return Ok(FolderTimerAdmission::AtCapacity {
                        max_busy: input.max_busy,
                        blocking_tasks,
                        count,
                    });
                }
                let created = tasks::create_folder_task_tx(
                    tx,
                    &request,
                    input.workflow_revision,
                    secrets,
                    now,
                )?;
                assignment::record_folder_source_tx(
                    tx,
                    &input.assignment_key,
                    &input.brief,
                    &created.value.task_id,
                    now,
                )?;
                (created.value, created.events)
            }
        };
    key.args["task_create"] = serde_json::to_value(&task_receipt)
        .map_err(|_| Error::new(ErrorCode::Internal, "Folder Task receipt cannot be encoded"))?;
    let (parent, accepted) = insert_rule_parent(tx, key, RuleParentOutcome::FolderTask, now)?;
    events.push(accepted);
    tx.execute(
        "DELETE FROM assignment_waits WHERE timer=?1",
        [&key.state.id],
    )
    .map_err(sql_error!())?;
    Ok(FolderTimerAdmission::Admitted(Box::new(parent), events))
}

pub(super) fn ensure_timer_state_tx(
    tx: &Transaction<'_>,
    principal: &str,
    input: &TimerDefinitionInput,
    registration_ms: i64,
) -> Result<core::api::TimerStateView> {
    require_nonempty(principal, "principal")?;
    if input.schedule_revision <= 0 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "timer schedule revision must be positive",
        ));
    }
    input.schedule.validate()?;
    let trigger = serde_json::to_string(&input.schedule)
        .map_err(|_| Error::new(ErrorCode::Invalid, "timer schedule cannot be encoded"))?;
    let rule = load_rule_state(tx, principal, &input.id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "timer rule was not found"))?;
    let catch_up = rule_catch_up(&rule)?;
    if rule.view.enabled != input.enabled {
        return Err(Error::new(
            ErrorCode::BadState,
            "timer enabled state differs from its rule definition",
        ));
    }

    if let Some(existing) = load_timer_state(tx, principal, &input.id)? {
        if input.schedule_revision < existing.view.schedule_revision {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer schedule revision is stale",
            ));
        }
        if input.schedule_revision == existing.view.schedule_revision {
            if existing.trigger != trigger || existing.catch_up != catch_up {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "timer schedule or catch_up changed without a new schedule revision",
                ));
            }
            return Ok(existing.view);
        }

        validate_timer_definition(input, registration_ms)?;
        let anchor = match &input.schedule {
            core::api::TimerSchedule::Interval {
                anchor: Some(anchor),
                ..
            } => *anchor,
            core::api::TimerSchedule::Interval { anchor: None, .. }
            | core::api::TimerSchedule::Cron { .. }
            | core::api::TimerSchedule::Once { .. } => registration_ms,
        };
        let changed = tx
            .execute(
                "UPDATE timers
                 SET schedule_revision = ?1, trigger = ?2, anchor = ?3,
                     last_key = NULL, next_due_at = ?4, catch_up = ?5,
                     last_outcome = NULL
                 WHERE principal = ?6 AND rule = ?7 AND schedule_revision = ?8",
                params![
                    input.schedule_revision,
                    trigger,
                    anchor,
                    input.initial_next_due_at,
                    catch_up_name(catch_up),
                    principal,
                    input.id,
                    existing.view.schedule_revision,
                ],
            )
            .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::BadState,
                "timer schedule changed concurrently",
            ));
        }
        return Ok(core::api::TimerStateView {
            id: input.id.clone(),
            project: rule_project_id(principal)?,
            schedule_revision: input.schedule_revision,
            schedule: input.schedule.clone(),
            anchor,
            last_key: None,
            next_due_at: input.initial_next_due_at,
            enabled: rule.view.enabled && rule.view.paused_reason.is_none(),
            last_outcome: None,
        });
    }

    validate_timer_definition(input, registration_ms)?;
    let anchor = match &input.schedule {
        core::api::TimerSchedule::Interval {
            anchor: Some(anchor),
            ..
        } => *anchor,
        core::api::TimerSchedule::Interval { anchor: None, .. }
        | core::api::TimerSchedule::Cron { .. }
        | core::api::TimerSchedule::Once { .. } => registration_ms,
    };
    tx.execute(
        "INSERT INTO timers(
             principal, rule, schedule_revision, trigger, anchor,
             last_key, next_due_at, catch_up
         ) VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, ?7)",
        params![
            principal,
            input.id,
            input.schedule_revision,
            trigger,
            anchor,
            input.initial_next_due_at,
            catch_up_name(catch_up),
        ],
    )
    .map_err(sql_error!())?;
    Ok(core::api::TimerStateView {
        id: input.id.clone(),
        project: rule_project_id(principal)?,
        schedule_revision: input.schedule_revision,
        schedule: input.schedule.clone(),
        anchor,
        last_key: None,
        next_due_at: input.initial_next_due_at,
        enabled: rule.view.enabled && rule.view.paused_reason.is_none(),
        last_outcome: None,
    })
}

struct StoredTimerState {
    view: core::api::TimerStateView,
    trigger: String,
    catch_up: core::api::CatchUp,
}

struct TimerRecord {
    principal: String,
    id: String,
    schedule_revision: i64,
    trigger: String,
    anchor: i64,
    last_key: Option<i64>,
    next_due_at: Option<i64>,
    catch_up: String,
    enabled: bool,
    paused_reason: Option<String>,
    last_outcome: Option<String>,
}

fn timer_record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TimerRecord> {
    Ok(TimerRecord {
        principal: row.get(0)?,
        id: row.get(1)?,
        schedule_revision: row.get(2)?,
        trigger: row.get(3)?,
        anchor: row.get(4)?,
        last_key: row.get(5)?,
        next_due_at: row.get(6)?,
        catch_up: row.get(7)?,
        enabled: row.get(8)?,
        paused_reason: row.get(9)?,
        last_outcome: row.get(10)?,
    })
}

fn timer_view_from_record(record: TimerRecord) -> Result<core::api::TimerStateView> {
    parse_catch_up(&record.catch_up)?;
    let schedule = serde_json::from_str(&record.trigger).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored timer schedule is invalid",
        )
    })?;
    let view = core::api::TimerStateView {
        id: record.id,
        project: rule_project_id(&record.principal)?,
        schedule_revision: record.schedule_revision,
        schedule,
        anchor: record.anchor,
        last_key: record.last_key,
        next_due_at: record.next_due_at,
        enabled: record.enabled && record.paused_reason.is_none(),
        last_outcome: record.last_outcome,
    };
    view.validate()
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "stored timer state is invalid"))?;
    Ok(view)
}

fn load_timer_state(
    connection: &Connection,
    principal: &str,
    rule: &str,
) -> Result<Option<StoredTimerState>> {
    let record = connection
        .query_row(
            "SELECT t.principal, t.rule, t.schedule_revision, t.trigger, t.anchor,
                    t.last_key, t.next_due_at, t.catch_up,
                    r.enabled AND p.rule IS NULL, r.paused_reason, t.last_outcome
             FROM timers t
             JOIN rule_state r ON r.principal = t.principal AND r.rule = t.rule
             LEFT JOIN paused_assignment_timers p ON t.principal = 'owner' AND p.rule = t.rule
             WHERE t.principal = ?1 AND t.rule = ?2",
            params![principal, rule],
            timer_record_from_row,
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(record) = record else {
        return Ok(None);
    };
    let trigger = record.trigger.clone();
    let catch_up = parse_catch_up(&record.catch_up)?;
    let view = timer_view_from_record(record)?;
    Ok(Some(StoredTimerState {
        view,
        trigger,
        catch_up,
    }))
}

fn parse_catch_up(value: &str) -> Result<core::api::CatchUp> {
    match value {
        "latest" => Ok(core::api::CatchUp::Latest),
        "none" => Ok(core::api::CatchUp::None),
        _ => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "stored timer catch_up is invalid",
        )),
    }
}

fn replay_timer_run_tx(
    connection: &Connection,
    principal: &str,
    request: &core::api::TimerRunRequest,
) -> Result<Option<(Command, Option<Admission>)>> {
    validate_manual_include_scope(principal, request)?;
    let digest = timer_run_digest(request)?;
    let Some((old_principal, old_method, old_digest)) = command_binding(connection, &request.id)?
    else {
        return Ok(None);
    };
    if old_principal != principal || old_method != COMMAND_METHOD || old_digest != digest {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "timer mutation id is already bound to another request",
        ));
    }
    let parent = load_command(connection, &request.id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::Internal,
            "timer command binding has no command row",
        )
    })?;
    if parent.verb != "timer.run" || request.validate_response(&parent).is_err() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer command binding does not match its retained parent",
        ));
    }
    let child_id = derived_manual_timer_id(principal, &request.rule, &request.id)?;
    let child = load_rule_child(connection, &request.id, &child_id)?;
    if let Some(child) = child.as_ref() {
        let child_include = child
            .command
            .args
            .get("assignment")
            .and_then(|assignment| assignment.get("include"))
            .and_then(Value::as_str);
        if child_include != request.include.as_deref() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "manual timer child assignment include differs from its request",
            ));
        }
    }
    Ok(Some((parent, child)))
}

fn validate_manual_include_scope(
    principal: &str,
    request: &core::api::TimerRunRequest,
) -> Result<()> {
    if request.include.is_some() && (principal != "owner" || request.project.is_some()) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "manual timer include is available only to a global Owner assignment",
        ));
    }
    Ok(())
}

fn validate_manual_assignment_include(
    principal: &str,
    request: &core::api::TimerRunRequest,
    action: &SubmitCommand,
) -> Result<()> {
    validate_manual_include_scope(principal, request)?;
    let child_include = action
        .args
        .get("assignment")
        .and_then(|assignment| assignment.get("include"))
        .and_then(Value::as_str);
    if request.include.as_deref() != child_include {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "manual timer assignment include must match its frozen launch",
        ));
    }
    if request.include.is_some()
        && (action.verb != "launch" || action.args.get("assignment").is_none())
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "manual timer include is available only to a global Owner assignment",
        ));
    }
    Ok(())
}

fn timer_run_digest(request: &core::api::TimerRunRequest) -> Result<Vec<u8>> {
    let mut value = json!({
        "target": null,
        "verb": "timer.run",
        "args": {"rule": request.rule},
        "expected_generation": null,
        "expected_turn_id": null,
    });
    if let Some(project) = &request.project {
        value["args"]["project"] = json!(project);
    }
    if let Some(include) = &request.include {
        value["args"]["include"] = json!(include);
    }
    canonical::digest(&value)
}

fn rule_catch_up(rule: &StoredRuleState) -> Result<core::api::CatchUp> {
    let value: Value = serde_json::from_str(&rule.canonical_definition).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored rule definition is invalid",
        )
    })?;
    match value.get("catch_up") {
        None => Ok(core::api::CatchUp::None),
        Some(Value::String(value)) => parse_catch_up(value),
        Some(_) => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "stored rule catch_up is invalid",
        )),
    }
}

pub(super) fn validate_timer_script_run_admitted_origin_tx(
    tx: &Transaction<'_>,
    run: &Command,
    frozen: &core::api::FrozenScriptRun,
) -> Result<Command> {
    let core::api::FrozenScriptContext::Timer {
        timer: timer_context,
        rule: script_rule,
    } = &frozen.context
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer Run has no frozen timer context",
        ));
    };
    let link: Option<(Option<String>, Option<String>, Option<i64>)> = tx
        .query_row(
            "SELECT parent_command, link_kind, ordinal FROM commands WHERE id = ?1",
            [&run.id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let (Some(parent_id), Some(link_kind), Some(ordinal)) = link.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "timer Run has no stored parent link",
        )
    })?
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer Run has incomplete parent ordering metadata",
        ));
    };
    if link_kind != "rule_action" || ordinal < 0 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer Run is not an ordered rule action",
        ));
    }
    let parent = load_command_record(tx, &parent_id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "timer Run parent is missing"))?;
    if parent.command.principal != run.principal
        || parent.command.state != CommandState::Applied
        || !matches!(parent.command.verb.as_str(), "rule" | "timer.run")
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer Run has an unsupported or differently-authorized parent",
        ));
    }
    let firing_children = recorded_rule_children(&parent.command).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "timer parent has no fixed child set",
        )
    })?;
    if !firing_children
        .iter()
        .any(|child| child.as_str() == Some(run.id.as_str()))
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer Run is absent from its parent fixed child set",
        ));
    }
    let rule = parent
        .command
        .args
        .get("rule")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "timer parent has no rule id"))?
        .to_owned();
    if script_rule.id != rule {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "frozen timer context rule differs from its parent",
        ));
    }
    let stored_context = parent
        .command
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("script_context"))
        .cloned()
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "timer Run parent has no script context",
            )
        })
        .and_then(|value| {
            serde_json::from_value::<core::api::FrozenScriptContext>(value).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "stored timer script context is invalid",
                )
            })
        })?;
    if stored_context != frozen.context {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "frozen timer context differs from its stored parent snapshot",
        ));
    }
    timer_context.validate().map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "frozen timer context is invalid",
        )
    })?;

    let project = rule_project_id(&run.principal)?;
    if parent.command.args.get("project").and_then(Value::as_str) != project.as_deref() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer parent project differs from its stored principal",
        ));
    }
    match parent.command.verb.as_str() {
        "rule" => {
            let schedule_revision = parent
                .command
                .args
                .get("schedule_revision")
                .and_then(Value::as_i64)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "scheduled timer parent has no schedule revision",
                    )
                })?;
            let scheduled_at_ms = parent
                .command
                .args
                .get("scheduled_at_ms")
                .and_then(Value::as_i64)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "scheduled timer parent has no slot key",
                    )
                })?;
            if parent.command.args.get("event_seq").is_some()
                || timer_context.schedule_revision != schedule_revision
                || timer_context.invocation
                    != (core::api::ScriptTimerInvocation::Scheduled { scheduled_at_ms })
                || derived_timer_id(
                    "parent",
                    &run.principal,
                    &rule,
                    schedule_revision,
                    scheduled_at_ms,
                )?
                .as_str()
                    != parent.command.id.as_str()
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "scheduled timer context differs from its stored slot identity",
                ));
            }
        }
        "timer.run" => {
            if timer_context.invocation
                != (core::api::ScriptTimerInvocation::Manual {
                    parent_command_id: parent.command.id.clone(),
                })
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "manual timer context differs from its stored parent identity",
                ));
            }
            let mut request =
                core::api::TimerRunRequest::new(parent.command.id.clone(), rule.clone());
            if let Some(project) = project {
                request = request.in_project(project);
            }
            if let Some(include) = parent.command.args.get("include") {
                let Some(include) = include.as_str() else {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "manual timer include is malformed",
                    ));
                };
                request.include = Some(include.to_owned());
            }
            request.validate_response(&parent.command).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "manual timer parent is invalid")
            })?;
            let digest = timer_run_digest(&request)?;
            let binding = command_binding(tx, &parent.command.id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "manual timer parent binding is absent",
                )
            })?;
            if binding.0 != run.principal || binding.1 != COMMAND_METHOD || binding.2 != digest {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "manual timer parent differs from its request binding",
                ));
            }
        }
        _ => unreachable!("timer parent verb was checked above"),
    }

    let cause = command_cause_tx(tx, &run.id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "timer Run has no stored cause"))?;
    let parent_cause = command_cause_tx(tx, &parent_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "timer parent has no stored cause",
        )
    })?;
    if parent_cause.command_id != parent_id
        || parent_cause.rule.as_deref() != Some(rule.as_str())
        || parent_cause.depth != 1
        || cause.command_id != run.id
        || cause.rule.as_deref() != Some(rule.as_str())
        || cause.depth != parent_cause.depth
        || cause.depth > 5
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer Run cause differs from its verified parent",
        ));
    }

    Ok(parent.command)
}

pub(super) fn resolve_timer_script_run_origin_tx(
    tx: &Transaction<'_>,
    run: &Command,
    frozen: &core::api::FrozenScriptRun,
) -> Result<ScriptRunOrigin> {
    let core::api::FrozenScriptContext::Timer {
        rule: script_rule, ..
    } = &frozen.context
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer Run has no frozen timer context",
        ));
    };
    let parent = validate_timer_script_run_admitted_origin_tx(tx, run, frozen)?;
    if let Some(limit) = script_run_parent_rate_limit(parent.outcome.as_ref())? {
        // The admission froze this Run's rate policy in its committed parent,
        // so successful output stays valid after the timer rule definition is
        // retired or replaced. Provenance and current authority were verified
        // above; the live definition pair is not consulted.
        let cause = command_cause_tx(tx, &run.id)?.ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "timer Run has no stored cause")
        })?;
        return Ok(ScriptRunOrigin {
            principal: run.principal.clone(),
            rule: script_rule.id.clone(),
            cause,
            limit,
            rate_key_digest: None,
        });
    }
    // Rows committed before the parent policy freeze fall back to the retained
    // current/retiring definition pair.
    let stored = load_rule_state(tx, &run.principal, &script_rule.id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "timer rule state was removed"))?;
    let revision = script_rule.revision;
    let definition = if stored.view.revision == revision {
        stored.canonical_definition.as_str()
    } else if stored.view.retiring_revision == Some(revision) {
        stored.retiring_definition.as_deref().ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "retiring timer rule is absent")
        })?
    } else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer rule revision is no longer retained",
        ));
    };
    let limit = rule_action_limit_for_definition(definition)?;
    let cause = command_cause_tx(tx, &run.id)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "timer Run has no stored cause"))?;
    Ok(ScriptRunOrigin {
        principal: run.principal.clone(),
        rule: script_rule.id.clone(),
        cause,
        limit,
        rate_key_digest: None,
    })
}

fn catch_up_name(catch_up: core::api::CatchUp) -> &'static str {
    match catch_up {
        core::api::CatchUp::Latest => "latest",
        core::api::CatchUp::None => "none",
    }
}

fn validate_timer_definition(input: &TimerDefinitionInput, registration_ms: i64) -> Result<()> {
    require_nonempty(&input.id, "timer id")?;
    if input.schedule_revision <= 0 {
        return Err(Error::new(
            ErrorCode::Invalid,
            "timer schedule revision must be positive",
        ));
    }
    input.schedule.validate()?;
    match &input.schedule {
        core::api::TimerSchedule::Interval { period_ms, anchor } => {
            let effective_anchor = anchor.unwrap_or(registration_ms);
            let elapsed = i128::from(registration_ms) - i128::from(effective_anchor);
            let periods = if elapsed < 0 {
                1
            } else {
                elapsed / i128::from(*period_ms) + 1
            };
            let expected = i128::from(effective_anchor) + periods * i128::from(*period_ms);
            let expected = i64::try_from(expected).map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "first timer slot overflows epoch millis",
                )
            })?;
            if input.initial_next_due_at != Some(expected) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "interval timer first due time does not match its captured anchor",
                ));
            }
        }
        core::api::TimerSchedule::Once { at } => {
            let expected = (*at > registration_ms).then_some(*at);
            if input.initial_next_due_at != expected {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "once timer first due time does not match its UTC instant",
                ));
            }
        }
        core::api::TimerSchedule::Cron { .. } => {
            if input
                .initial_next_due_at
                .is_some_and(|due| due <= registration_ms)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "cron timer first due time must be after registration",
                ));
            }
        }
    }
    Ok(())
}

fn validate_timer_slot(slot: &TimerSlotCommit, now: i64) -> Result<()> {
    if slot.scheduled_at_ms > now {
        return Err(Error::new(
            ErrorCode::Invalid,
            "timer slot is in the future",
        ));
    }
    match (&slot.action, &slot.skip_code) {
        (Some(_), None) | (None, Some(_)) => {}
        _ => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "timer slot must contain either one action or one skip reason",
            ));
        }
    }
    if let Some(code) = &slot.skip_code
        && (code.trim().is_empty() || code.len() > 512)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "timer skip reason is invalid",
        ));
    }
    if let Some(message) = &slot.skip_capacity_message
        && (slot.skip_code.as_deref() != Some("capacity_unavailable")
            || message.is_empty()
            || message.len() > 4096
            || message.contains(char::is_control))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "timer capacity skip message is invalid",
        ));
    }
    Ok(())
}

fn valid_timer_action_request(request: &SubmitCommand) -> bool {
    match request.verb.as_str() {
        "launch" => valid_targetless_rule_launch_request(request),
        "git.fetch" => valid_targetless_git_fetch_request(request),
        "git.integrate" => valid_targetless_git_integrate_request(request),
        "notify" | "emit" => valid_targetless_user_event_request(request),
        "mail.send" | "var.set" => valid_targetless_coordination_request(request),
        _ => valid_rule_action_request(request, false),
    }
}

fn expected_timer_script_context(
    rule: &core::api::RuleStateView,
    timer: &core::api::TimerStateView,
    invocation: core::api::ScriptTimerInvocation,
) -> Result<core::api::FrozenScriptContext> {
    if rule.id != timer.id {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "timer and rule state identities differ",
        ));
    }
    let context = core::api::FrozenScriptContext::Timer {
        timer: core::api::ScriptTimerContext {
            schedule_revision: timer.schedule_revision,
            schedule: timer.schedule.clone(),
            anchor: timer.anchor,
            invocation,
        },
        rule: core::api::ScriptRuleContext {
            id: rule.id.clone(),
            revision: rule.revision,
        },
    };
    context.validate().map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored timer script context is invalid",
        )
    })?;
    Ok(context)
}

fn validate_timer_script_run_request(
    request: &SubmitCommand,
    expected: &core::api::FrozenScriptContext,
) -> Result<()> {
    if !valid_targetless_rule_run_request(request) {
        return Err(Error::new(
            ErrorCode::RuleActionBindingInvalid,
            "timer Run must be targetless and have no Agent bindings",
        ));
    }
    let frozen = scripts::decode_frozen_run(&request.args).map_err(|_| {
        Error::new(
            ErrorCode::RuleActionBindingInvalid,
            "timer Run arguments are not a valid frozen script snapshot",
        )
    })?;
    if &frozen.context != expected {
        return Err(Error::new(
            ErrorCode::RuleActionBindingInvalid,
            "frozen timer context differs from its stored firing identity",
        ));
    }
    Ok(())
}

fn update_timer_slot_tx(
    tx: &Transaction<'_>,
    principal: &str,
    stored: &StoredTimerState,
    slot_ms: i64,
    next_due_at_ms: Option<i64>,
    outcome: Option<String>,
) -> Result<core::api::TimerStateView> {
    let changed = tx
        .execute(
            "UPDATE timers SET last_key = ?1, next_due_at = ?2, last_outcome = ?8
             WHERE principal = ?3 AND rule = ?4 AND schedule_revision = ?5
               AND last_key IS ?6 AND next_due_at IS ?7",
            params![
                slot_ms,
                next_due_at_ms,
                principal,
                stored.view.id,
                stored.view.schedule_revision,
                stored.view.last_key,
                stored.view.next_due_at,
                outcome,
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::BadState,
            "timer cursor changed concurrently",
        ));
    }
    let mut view = stored.view.clone();
    view.last_key = Some(slot_ms);
    view.next_due_at = next_due_at_ms;
    view.last_outcome = outcome;
    Ok(view)
}

fn reject_timer_fire_tx(
    tx: &Transaction<'_>,
    key: &RuleFiringKey<'_>,
    error: &Error,
    now: i64,
) -> Result<(Command, Vec<Event>)> {
    let parent_cause = key.command_cause(&key.parent_id)?;
    let (parent, mut parent_event) =
        insert_rule_parent(tx, key, RuleParentOutcome::Rejected { error }, now)?;
    annotate_new_command_cause_tx(tx, &parent.id, &mut parent_event, parent_cause.clone())?;
    let rejected = insert_rule_event_with_cause(
        tx,
        now,
        "rule.rejected",
        key.rejected_data(error),
        Some(parent_cause),
    )?;
    Ok((parent, vec![parent_event, rejected]))
}

//! Timer and event-rule RPC glue: catch-up, manual timer runs, and rule-action admission.
//!
//! `rule.catch_up` replays a retained parent before the current gates, then
//! prepares and admits one bounded catch-up over the rule history without
//! advancing the live cursor. `timer.run` replays an exact external id
//! first, then validates the manual firing against the current timer and
//! registration before admission. `admit_rule_action` is the shared
//! event-rule firing admission also used by the automation driver: retained
//! resume/fetch replays resolve first, then the prepared action is checked
//! against the current registration and admitted through the one Store
//! writer. Scheduling and progress signals stay exactly as before.
use super::{
    EVENT_SCAN_MAX, MODE_OPEN, PreparedSubmission, Principal, Router,
    contains_known_secret_including_keys, require_owner, rule_principal,
    validate_rule_launch_preparation, validate_rule_resume_preparation,
};
use super::{RpcParams, RpcReply};
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::{
    Command, Error, Event, FrozenScriptRun, Result, ScriptTimerInvocation,
    api::{
        FrozenGitFetch, ProjectRegistrationView, RuleCatchUpRequest, RuleStateView,
        TimerRunRequest, TimerStateView,
    },
    is_deterministic_pre_admission_rejection,
};
use eliot_plugin::sync::LockExt;
use eliot_store::{RuleCatchUpAction, RuleCatchUpAdmission, TimerSlotAdmission};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::atomic::Ordering,
};

pub(super) fn timer_readback(
    store: &eliot_store::Store,
    principal: &str,
    id: &str,
) -> Result<Option<TimerStateView>> {
    let Some(mut state) = store.get_timer_state(principal, id)? else {
        return Ok(None);
    };
    if principal == "owner"
        && state.enabled
        && let Some((_, wait)) = store.timer_wait(&state)?
    {
        state.last_outcome = Some(wait.reason.code);
    }
    Ok(Some(state))
}

impl Router {
    pub(crate) async fn folder_task_context(
        &self,
        key: &str,
    ) -> Result<(bool, Result<crate::automation::FolderTaskChecks>, PathBuf)> {
        let store = self.inner.store.lock().await;
        let cutover = store.assignment_task_cutover(key)?;
        let workflow = store.current_workflow_policy().and_then(|policy| {
            let revision = policy.workflow_rev;
            let required = store.required_task_checks_for_workflow(revision)?;
            Ok(crate::automation::FolderTaskChecks { revision, required })
        });
        Ok((cutover, workflow, self.inner.data_root.clone()))
    }

    pub(crate) async fn verify_folder_task_project(
        &self,
        id: &str,
    ) -> Result<ProjectRegistrationView> {
        let registration = self
            .inner
            .store
            .lock()
            .await
            .get_project_registration("owner", id)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unavailable,
                    "Folder Task project is not registered",
                )
            })?;
        crate::automation::verify_project_registration(&self.inner.data_root, &registration)
            .await?;
        let origin = registration
            .git
            .as_ref()
            .and_then(|git| git.publication.as_ref())
            .and_then(|publication| publication.remotes.get("origin"))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Folder Task project needs an approved origin publication target",
                )
            })?;
        crate::git_actions::validate_approved_endpoint(origin)?;
        Ok(registration)
    }

    pub(crate) async fn folder_task_id(&self, key: &str, brief: &str) -> Result<Option<String>> {
        self.inner.store.lock().await.folder_task_id(key, brief)
    }

    pub(crate) async fn sync_folder_timer_wait(
        &self,
        rule: &str,
        wait: Option<&eliot_core::api::OwnerWait>,
    ) -> Result<()> {
        self.inner
            .store
            .lock()
            .await
            .sync_folder_timer_wait(rule, wait, now_ms())
    }

    pub(crate) async fn require_assignment_slot(&self, key: &str, max_busy: u64) -> Result<()> {
        self.inner
            .store
            .lock()
            .await
            .require_assignment_slot(key, max_busy, now_ms())
    }

    pub(crate) async fn unadmitted_briefs(
        &self,
        key: &str,
        briefs: Vec<String>,
        include: Option<&str>,
    ) -> Result<(Vec<String>, bool)> {
        self.inner
            .store
            .lock()
            .await
            .unadmitted_briefs(key, briefs, include)
    }

    pub(crate) fn stable_assignment_briefs(
        &self,
        key: &str,
        folder: &Path,
        versions: &[(String, crate::automation::assignment::BriefVersion)],
    ) -> HashSet<String> {
        self.inner
            .assignment_observations
            .lock_recover()
            .stable_names(key, folder, versions)
    }

    pub(crate) async fn is_assignment_event(&self, event: &Event, key: &str) -> Result<bool> {
        let (Some(agent), Some(generation)) = (event.agent.as_deref(), event.generation) else {
            return Ok(false);
        };
        self.inner
            .store
            .lock()
            .await
            .is_assignment_event(event.seq, key, agent, generation)
    }

    pub(super) async fn rule_catch_up(
        &self,
        params: RpcParams<'_, eliot_core::api::RuleCatchUpRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::Command>> {
        require_owner(principal)?;
        let request: RuleCatchUpRequest = params.decode()?;
        request.validate()?;
        let rule_principal = rule_principal(request.project.as_deref());
        if let Some(parent) = self
            .retained_rule_catch_up(&rule_principal, &request)
            .await?
        {
            return RpcReply::encode(parent).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "rule.catch_up result could not be encoded",
                )
            });
        }
        if contains_known_secret_including_keys(params.as_value(), &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "rule.catch_up request contains a known credential",
            ));
        }
        if !self.rule_firings_open() {
            if let Some(parent) = self
                .retained_rule_catch_up(&rule_principal, &request)
                .await?
            {
                return RpcReply::encode(parent).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "rule.catch_up result could not be encoded",
                    )
                });
            }
            return Err(Error::new(ErrorCode::Unavailable, "automation is draining"));
        }

        let project = match request.project.as_deref() {
            Some(id) => Some(
                self.inner
                    .store
                    .lock()
                    .await
                    .get_project_registration("owner", id)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "project registration is not active")
                    })?,
            ),
            None => None,
        };
        if let Some(project) = &project {
            crate::automation::verify_project_registration(&self.inner.data_root, project).await?;
        }
        let (expected_revision, definition) = self
            .rule_definition(&rule_principal, &request.rule)
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "rule was not found"))?;
        if definition.schedule().is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "timer rules have no event history",
            ));
        }
        let state = self
            .inner
            .store
            .lock()
            .await
            .get_rule_state(&rule_principal, &request.rule)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "rule was not found"))?;
        if state.project != request.project || state.revision != expected_revision {
            return Err(Error::new(
                ErrorCode::BadState,
                "rule definition changed before catch-up preparation",
            ));
        }
        if !state.enabled || state.paused_reason.is_some() || state.retiring_revision.is_some() {
            return Err(Error::new(
                ErrorCode::BadState,
                "rule is not eligible for catch-up",
            ));
        }

        let high_water = self.rule_high_water().await?;
        let through = request.through_seq.unwrap_or(high_water);
        if through > high_water || through > state.current_cursor {
            return Err(Error::new(
                ErrorCode::BadState,
                "catch-up boundary must be at or behind the live rule cursor",
            ));
        }
        if through < request.after_seq {
            return Err(Error::new(
                ErrorCode::Invalid,
                "catch-up boundary precedes after_seq",
            ));
        }
        let events = self
            .read_rule_catch_up_events(request.after_seq, through)
            .await?;
        let actions = crate::automation::prepare_rule_catch_up_actions(
            self,
            &definition,
            state.revision,
            &events,
            project.as_ref(),
        )
        .await?;
        let Some(admission) = self
            .admit_rule_catch_up(
                &rule_principal,
                project.as_ref(),
                &request,
                &state,
                through,
                &actions,
            )
            .await?
        else {
            if let Some(parent) = self
                .retained_rule_catch_up(&rule_principal, &request)
                .await?
            {
                return RpcReply::encode(parent).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "rule.catch_up result could not be encoded",
                    )
                });
            }
            return Err(Error::new(ErrorCode::Unavailable, "automation is draining"));
        };
        request.validate_response(&admission.parent)?;
        RpcReply::encode(admission.parent).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "rule.catch_up result could not be encoded",
            )
        })
    }

    async fn retained_rule_catch_up(
        &self,
        principal: &str,
        request: &RuleCatchUpRequest,
    ) -> Result<Option<Command>> {
        Ok(self
            .inner
            .store
            .lock()
            .await
            .replay_rule_catch_up(principal, request)?
            .map(|admission| admission.parent))
    }

    async fn read_rule_catch_up_events(&self, after: i64, through: i64) -> Result<Vec<Event>> {
        let mut cursor = after;
        let mut events = Vec::new();
        while cursor < through {
            let page = self
                .read_rule_events(cursor, through, crate::automation::RULE_EVENT_PAGE_SIZE)
                .await?;
            if page.is_empty() {
                break;
            }
            let page_len = page.len();
            for event in page {
                if event.seq <= cursor {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "rule history page did not advance",
                    ));
                }
                cursor = event.seq;
                events.push(event);
                if events.len() > EVENT_SCAN_MAX {
                    return Err(Error::new(
                        ErrorCode::FrameTooLarge,
                        "rule.catch_up range exceeds the bounded event scan",
                    ));
                }
            }
            if page_len < crate::automation::RULE_EVENT_PAGE_SIZE {
                break;
            }
        }
        Ok(events)
    }

    pub(super) async fn timer_run(
        &self,
        params: RpcParams<'_, eliot_core::api::TimerRunRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::Command>> {
        require_owner(principal)?;
        let request: TimerRunRequest = params.decode()?;
        request.validate()?;
        let rule_principal = rule_principal(request.project.as_deref());

        // An exact external-ID replay is returned before current timer, mode,
        // or target-generation gates are evaluated again.
        if let Some(parent) = self.replay_timer_run(&rule_principal, &request).await? {
            request.validate_response(&parent)?;
            return RpcReply::encode(parent).map_err(|_| {
                Error::new(ErrorCode::Internal, "timer.run result could not be encoded")
            });
        }
        if contains_known_secret_including_keys(params.as_value(), &self.inner.secrets) {
            return self
                .timer_run_error_after_replay(
                    &rule_principal,
                    &request,
                    Error::new(
                        ErrorCode::SecretInPayload,
                        "timer.run request contains a known credential",
                    ),
                )
                .await;
        }

        if !self.rule_firings_open() {
            return self
                .timer_run_error_after_replay(
                    &rule_principal,
                    &request,
                    Error::new(ErrorCode::Unavailable, "automation is draining"),
                )
                .await;
        }
        let project_view = match request.project.as_deref() {
            Some(project) => {
                let registration = self
                    .inner
                    .store
                    .lock()
                    .await
                    .get_project_registration("owner", project)?;
                match registration {
                    Some(registration) => Some(registration),
                    None => {
                        return self
                            .timer_run_error_after_replay(
                                &rule_principal,
                                &request,
                                Error::new(
                                    ErrorCode::NotAllowed,
                                    "project registration is not active",
                                ),
                            )
                            .await;
                    }
                }
            }
            None => None,
        };
        let Some((expected_rule_revision, definition)) =
            self.rule_definition(&rule_principal, &request.rule)
        else {
            return self
                .timer_run_error_after_replay(
                    &rule_principal,
                    &request,
                    Error::new(ErrorCode::NotFound, "timer rule was not found"),
                )
                .await;
        };
        if definition.schedule().is_none() {
            return self
                .timer_run_error_after_replay(
                    &rule_principal,
                    &request,
                    Error::new(ErrorCode::Unsupported, "rule is not a timer"),
                )
                .await;
        }
        let timer = self
            .inner
            .store
            .lock()
            .await
            .get_timer_state(&rule_principal, &request.rule)?;
        let Some(timer) = timer else {
            return self
                .timer_run_error_after_replay(
                    &rule_principal,
                    &request,
                    Error::new(ErrorCode::NotFound, "timer was not found"),
                )
                .await;
        };
        if !timer.enabled {
            return self
                .timer_run_error_after_replay(
                    &rule_principal,
                    &request,
                    Error::new(ErrorCode::BadState, "timer is disabled or paused"),
                )
                .await;
        }
        if !self.rule_firings_open() {
            return self
                .timer_run_error_after_replay(
                    &rule_principal,
                    &request,
                    Error::new(ErrorCode::Unavailable, "automation is draining"),
                )
                .await;
        }

        let command = match definition.evaluate_timer() {
            Ok(command) => command,
            Err(error) => {
                return self
                    .timer_run_error_after_replay(&rule_principal, &request, error)
                    .await;
            }
        };
        let is_assignment = command.args.get("assignment").is_some();
        if is_assignment && rule_principal == "owner" {
            match crate::automation::assignment::task_source_plan(self, &definition, &command).await
            {
                Ok(Some(plan)) => {
                    let result = self
                        .run_folder_timer(&request, &timer, expected_rule_revision, plan)
                        .await;
                    return match result {
                        Ok(parent) => RpcReply::encode(parent).map_err(|_| {
                            Error::new(ErrorCode::Internal, "timer.run result could not be encoded")
                        }),
                        Err(error) => {
                            self.timer_run_error_after_replay(&rule_principal, &request, error)
                                .await
                        }
                    };
                }
                Ok(None) => {}
                Err(error) => {
                    return self
                        .timer_run_error_after_replay(&rule_principal, &request, error)
                        .await;
                }
            }
        }
        let prepared_result = if request.include.is_some() && !is_assignment {
            Err(Error::new(
                ErrorCode::Invalid,
                "include requires a folder assignment timer",
            ))
        } else if command.verb == "run" {
            self.prepare_timer_rule_run_submission(
                command,
                project_view.as_ref(),
                crate::automation::timer_script_context(
                    &definition.id,
                    expected_rule_revision,
                    &timer,
                    ScriptTimerInvocation::Manual {
                        parent_command_id: request.id.clone(),
                    },
                ),
            )
            .await
        } else if is_assignment {
            if project_view.is_some() {
                Err(Error::new(
                    ErrorCode::NotAllowed,
                    "assignments require an Owner timer",
                ))
            } else {
                match crate::automation::assignment::prepare(
                    self,
                    command,
                    request.include.as_deref(),
                )
                .await
                {
                    Ok(command) => self.prepare_owner_submission(command).await,
                    Err(error) => Err(error),
                }
            }
        } else {
            match project_view.as_ref() {
                Some(project) => self.prepare_project_rule_submission(command, project).await,
                None => self.prepare_owner_submission(command).await,
            }
        };
        let prepared = match prepared_result {
            Ok(prepared) => prepared,
            Err(error) => {
                return self
                    .timer_run_error_after_replay(&rule_principal, &request, error)
                    .await;
            }
        };
        let Some(admission) = self
            .admit_manual_timer_run(
                &rule_principal,
                project_view.as_ref(),
                &request,
                &timer,
                expected_rule_revision,
                prepared,
            )
            .await?
        else {
            return self
                .timer_run_error_after_replay(
                    &rule_principal,
                    &request,
                    Error::new(ErrorCode::Unavailable, "automation is draining"),
                )
                .await;
        };
        if admission.blocked {
            return Err(Error::new(
                ErrorCode::Busy,
                "previous timer action is still open or unknown",
            ));
        }
        let parent = admission.parent.ok_or_else(|| {
            Error::new(
                ErrorCode::Internal,
                "timer.run admission omitted its parent",
            )
        })?;
        request.validate_response(&parent)?;
        RpcReply::encode(parent)
            .map_err(|_| Error::new(ErrorCode::Internal, "timer.run result could not be encoded"))
    }

    async fn run_folder_timer(
        &self,
        request: &TimerRunRequest,
        state: &TimerStateView,
        rule_revision: i64,
        plan: crate::automation::assignment::FolderTaskPlan,
    ) -> Result<Command> {
        if self.rule_has_open_actions("owner", &request.rule).await? {
            self.sync_folder_timer_wait(
                &request.rule,
                Some(&crate::automation::folder_timer_readback_wait()),
            )
            .await?;
            return Err(Error::new(
                ErrorCode::Busy,
                "Waiting for legacy folder timer readback",
            ));
        }
        self.sync_folder_timer_wait(&request.rule, None).await?;
        let task = crate::automation::assignment::prepare_task_source(
            self,
            plan,
            request.include.as_deref(),
        )
        .await?;
        let secrets = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        if !self.rule_firings_open() {
            return Err(Error::new(ErrorCode::Unavailable, "automation is draining"));
        }
        self.flush_task_controls(&mut store)?;
        let admission = store.admit_manual_folder_timer_run(
            request,
            state,
            rule_revision,
            task,
            &secrets,
            now_ms(),
        )?;
        self.publish_locked(&admission.events);
        if admission.is_new {
            self.signal_progress();
        }
        admission
            .parent
            .ok_or_else(|| Error::new(ErrorCode::Busy, "Waiting for legacy folder timer readback"))
    }

    async fn replay_timer_run(
        &self,
        principal: &str,
        request: &TimerRunRequest,
    ) -> Result<Option<Command>> {
        self.inner
            .store
            .lock()
            .await
            .replay_timer_run(principal, request)
    }

    async fn timer_run_error_after_replay(
        &self,
        principal: &str,
        request: &TimerRunRequest,
        error: Error,
    ) -> Result<RpcReply<Command>> {
        let Some(parent) = self.replay_timer_run(principal, request).await? else {
            return Err(error);
        };
        request.validate_response(&parent)?;
        RpcReply::encode(parent)
            .map_err(|_| Error::new(ErrorCode::Internal, "timer.run result could not be encoded"))
    }

    async fn admit_manual_timer_run(
        &self,
        principal: &str,
        project: Option<&ProjectRegistrationView>,
        request: &TimerRunRequest,
        state: &TimerStateView,
        expected_rule_revision: i64,
        prepared: PreparedSubmission,
    ) -> Result<Option<TimerSlotAdmission>> {
        validate_rule_launch_preparation(&prepared)?;
        validate_rule_resume_preparation(&prepared, project)?;
        let PreparedSubmission {
            request: action,
            workspace,
        } = prepared;
        if (action.probe || action.verb == "compact") && principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "provider probes and compact timer actions require the Owner principal",
            ));
        }
        if !matches!(
            action.verb.as_str(),
            "stop"
                | "send"
                | "launch"
                | "resume"
                | "compact"
                | "run"
                | "git.fetch"
                | "git.integrate"
                | "notify"
                | "emit"
                | "mail.send"
                | "var.set"
        ) || (workspace.is_some() && action.verb != "launch")
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "timer firing requires one supported prepared action",
            ));
        }
        if action.verb == "run" {
            if !action.id.is_empty() || action.has_agent_bindings() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "timer Run must be targetless and unbound",
                ));
            }
            let frozen: FrozenScriptRun =
                serde_json::from_value(action.args.clone()).map_err(|_| {
                    Error::new(ErrorCode::Invalid, "manual timer Run args are not frozen")
                })?;
            frozen.validate()?;
            let expected_context = crate::automation::timer_script_context(
                &request.rule,
                expected_rule_revision,
                state,
                ScriptTimerInvocation::Manual {
                    parent_command_id: request.id.clone(),
                },
            );
            if frozen.context != expected_context {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "manual timer Run context does not match its admission",
                ));
            }
        }
        if action.verb == "git.fetch" {
            let frozen: FrozenGitFetch =
                serde_json::from_value(action.args.clone()).map_err(|_| {
                    Error::new(ErrorCode::Invalid, "manual timer Git fetch is not frozen")
                })?;
            frozen.validate()?;
            match project {
                Some(registration) if registration.id == frozen.repository => {}
                Some(_) => {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "manual project timer Git fetch differs from its saved registration",
                    ));
                }
                None if principal == "owner" => {}
                None => {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "global timer Git fetch requires the Owner principal",
                    ));
                }
            }
        }
        let admission = {
            let mut store = self.inner.store.lock().await;
            let replay = store.replay_timer_run(principal, request)?.is_some();
            if !replay && self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(None);
            }
            if !replay && let Some(expected) = project {
                let current = store
                    .get_project_registration("owner", &expected.id)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "project registration was removed")
                    })?;
                if &current != expected {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "project registration changed before timer admission",
                    ));
                }
            }
            let admission = store.admit_manual_timer_run(
                principal,
                request,
                state,
                expected_rule_revision,
                action,
                now_ms(),
            )?;
            self.publish_locked(&admission.events);
            admission
        };
        if admission.is_new
            && let Some(child) = &admission.child
        {
            self.schedule_rule_admission(child);
        }
        if admission.is_new {
            self.signal_progress();
        }
        Ok(Some(admission))
    }

    pub(crate) async fn admit_rule_action(
        &self,
        principal: &str,
        project: Option<&ProjectRegistrationView>,
        state: &RuleStateView,
        revision: i64,
        event: eliot_store::RuleEventInput,
        prepared: PreparedSubmission,
    ) -> Result<Option<eliot_store::RuleEventAdmission>> {
        let event_seq = event.seq;
        if matches!(
            prepared.request.verb.as_str(),
            "resume" | "git.fetch" | "git.integrate" | "git.publish"
        ) && let Some(admission) = self
            .replay_rule_event_action(principal, state, revision, event_seq)
            .await?
        {
            return Ok(Some(admission));
        }
        validate_rule_launch_preparation(&prepared)?;
        validate_rule_resume_preparation(&prepared, project)?;
        // Store admits the validated managed worktree from the frozen launch args.
        let PreparedSubmission { request, .. } = prepared;
        if (request.probe || matches!(request.verb.as_str(), "compact" | "switch"))
            && principal != "owner"
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "provider probes, compact and switch rule actions require the Owner principal",
            ));
        }
        if request.verb == "run" {
            if !request.id.is_empty() || request.has_agent_bindings() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "event Run must be targetless and unbound",
                ));
            }
            let frozen: eliot_core::FrozenScriptRun = serde_json::from_value(request.args.clone())
                .map_err(|_| Error::new(ErrorCode::Invalid, "project Run args are not frozen"))?;
            frozen.validate()?;
            match project {
                Some(registration) => {
                    let expected_principal = format!("project:{}", registration.id);
                    if principal != expected_principal {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "project Run principal does not match its registration",
                        ));
                    }
                    if !registration.actions.iter().any(|action| action == "run") {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "project registration does not approve Run",
                        ));
                    }
                }
                None if principal == "owner" => {
                    let _ = self.verify_global_run(&frozen).await?;
                }
                None => {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "global Run firing requires the Owner rule principal",
                    ));
                }
            }
        } else if request.verb != "launch"
            && request.verb != "resume"
            && request.verb != "git.fetch"
            && request.verb != "git.integrate"
            && request.verb != "git.publish"
            && !matches!(
                request.verb.as_str(),
                "stop"
                    | "send"
                    | "steer"
                    | "interrupt"
                    | "approve"
                    | "deny"
                    | "answer"
                    | "notify"
                    | "emit"
                    | "mail.send"
                    | "var.set"
                    | "inject"
                    | "compact"
                    | "switch"
            )
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "rule firing requires a supported prepared action",
            ));
        }
        if request.verb == "git.publish" {
            let frozen: eliot_core::api::FrozenGitPublish =
                serde_json::from_value(request.args.clone()).map_err(|_| {
                    Error::new(ErrorCode::Invalid, "git.publish args are not frozen")
                })?;
            frozen.validate()?;
            match project {
                Some(registration)
                    if registration.id == frozen.repository
                        && registration.revision == frozen.registration_revision
                        && principal == format!("project:{}", registration.id)
                        && registration
                            .actions
                            .iter()
                            .any(|action| action == "git.publish") => {}
                _ => {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "git.publish needs its current approved project rule",
                    ));
                }
            }
            if frozen.source_event_seq != event_seq {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "git.publish must bind its exact project.check.passed event",
                ));
            }
        }
        let secret_policy = self.secret_policy_snapshot();
        let admission = {
            let mut store = self.inner.store.lock().await;
            let retained_resume = if matches!(
                request.verb.as_str(),
                "resume" | "git.fetch" | "git.integrate" | "git.publish"
            ) {
                store.replay_rule_event_action(principal, state, revision, event_seq)?
            } else {
                None
            };
            let admission = if let Some(admission) = retained_resume {
                admission
            } else {
                if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                    return Ok(None);
                }
                let replay_first_action = matches!(
                    request.verb.as_str(),
                    "launch"
                        | "approve"
                        | "deny"
                        | "answer"
                        | "git.fetch"
                        | "git.integrate"
                        | "git.publish"
                );
                // Store resolves retained launch/reply parents before current gates.
                if !replay_first_action && let Some(expected) = project {
                    let current = store
                        .get_project_registration("owner", &expected.id)?
                        .ok_or_else(|| {
                            Error::new(ErrorCode::NotAllowed, "project registration was removed")
                        })?;
                    if &current != expected {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "project registration changed before rule admission",
                        ));
                    }
                }
                store.admit_rule_action(
                    principal,
                    state,
                    event,
                    request,
                    now_ms(),
                    &secret_policy,
                )?
            };
            self.publish_locked(&admission.events);
            admission
        };
        if admission.is_new
            && let Some(child) = &admission.child
        {
            self.schedule_rule_admission(child);
        }
        self.signal_progress();
        Ok(Some(admission))
    }

    async fn admit_rule_catch_up(
        &self,
        principal: &str,
        project: Option<&ProjectRegistrationView>,
        request: &RuleCatchUpRequest,
        state: &RuleStateView,
        through: i64,
        actions: &[RuleCatchUpAction],
    ) -> Result<Option<RuleCatchUpAdmission>> {
        let retained = {
            let store = self.inner.store.lock().await;
            store.get_command(&request.id)?.is_some()
        };
        let owner_actions = if !retained && principal == "owner" && project.is_none() {
            let mut checked = Vec::with_capacity(actions.len());
            for action in actions {
                if let eliot_store::RuleCatchUpActionOutcome::Command(command) = &action.outcome
                    && command.verb == "run"
                {
                    let frozen: FrozenScriptRun = match serde_json::from_value(command.args.clone())
                    {
                        Ok(frozen) => frozen,
                        Err(_) => {
                            checked.push(RuleCatchUpAction::rejected_with_message(
                                action.event_seq,
                                "invalid",
                                "global Run arguments are not frozen",
                            ));
                            continue;
                        }
                    };
                    match self.verify_global_run(&frozen).await {
                        Ok(_) => checked.push(action.clone()),
                        Err(error)
                            if is_deterministic_pre_admission_rejection(error.code.as_str()) =>
                        {
                            let error = error.sanitized(&self.secret_policy_snapshot());
                            checked.push(RuleCatchUpAction::rejected_with_message(
                                action.event_seq,
                                error.code.as_str().to_owned(),
                                error.message.as_str(),
                            ));
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    checked.push(action.clone());
                }
            }
            Some(checked)
        } else {
            None
        };
        let actions = owner_actions.as_deref().unwrap_or(actions);
        let admission = {
            let mut store = self.inner.store.lock().await;
            let retained = store.get_command(&request.id)?.is_some();
            if !retained && self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(None);
            }
            if !retained && let Some(expected) = project {
                let current = store
                    .get_project_registration("owner", &expected.id)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "project registration was removed")
                    })?;
                if &current != expected {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "project registration changed before catch-up admission",
                    ));
                }
            }
            let admission =
                store.admit_rule_catch_up(principal, request, state, through, actions, now_ms())?;
            self.publish_locked(&admission.events);
            admission
        };
        if admission.is_new {
            if let Some(child) = admission.children.first() {
                self.schedule_rule_admission(child);
            }
            self.signal_progress();
        }
        Ok(Some(admission))
    }
}

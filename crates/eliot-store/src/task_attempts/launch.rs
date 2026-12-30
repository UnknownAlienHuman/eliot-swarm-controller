use super::*;

impl Store {
    pub fn task_agent_work(&self, task: &str) -> Result<Option<(CommandScope, AttemptStatus)>> {
        let conn = &self.connection;
        let row:Option<(String,AttemptStatus,Option<String>)>=db!(conn.query_row(
            "SELECT a.attempt_id,a.status,a.stop_op_id FROM tasks t
             JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
             LEFT JOIN agents g ON g.attempt_id=a.attempt_id
             WHERE t.id=?1 AND (
                (a.status='starting' AND (g.id IS NULL OR (g.state IN ('stopped','failed','lost') AND g.capacity_generation IS NULL)))
                OR (a.status='running' AND (a.start_text IS NOT NULL OR (g.state IN ('failed','lost','stopped') AND g.capacity_generation IS NULL)))
                OR (a.status IN ('stopping','lost') AND a.stop_op_id IS NOT NULL
                   AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.target=g.id AND c.verb='stop'
                      AND c.state IN ('accepted','queued','dispatched'))
                   AND (g.id IS NULL OR g.state NOT IN ('stopped','failed','lost') OR g.capacity_generation IS NULL)))",
            [task], |r|Ok((r.get(0)?,read_task_enum(r,1)?,r.get(2)?))).optional());
        let Some((id, status, stop)) = row else {
            return Ok(None);
        };
        if status == AttemptStatus::Running && detector::pending_done(conn, task)? {
            return Ok(None);
        }
        let mut scope = task_start_scope_on(conn, &id)?;
        if let Some(op) = stop {
            scope.op_id = op;
        }
        Ok(Some((scope, status)))
    }

    pub fn task_start_text(&self, id: &str) -> Result<Option<String>> {
        Ok(db!(self.connection.query_row(
            "SELECT start_text FROM task_attempts WHERE attempt_id=?1",
            [id],
            |row| row.get(0)
        )))
    }

    /// Bind the assignment in the same transaction as ordinary command admission.
    /// Launch allocates the Agent. A parked executor resumes that very Agent.
    pub fn submit_task_agent(
        &mut self,
        scope: &CommandScope,
        mut request: SubmitCommand,
        now: i64,
    ) -> Result<Admission> {
        let limits = self.hierarchy_limits;
        self.task_write(|tx| {
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let attempt = state
                .current_attempt
                .as_ref()
                .ok_or_else(|| Error::new(ErrorCode::StaleGeneration, "Attempt has ended"))?;
            scope.validate_for(attempt)?;
            let stopping = request.verb == "stop";
            let starting = matches!(request.verb.as_str(), "launch" | "resume");
            if stopping {
                if !matches!(
                    attempt.status,
                    AttemptStatus::Stopping | AttemptStatus::Lost
                ) {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "Task stop no longer applies",
                    ));
                }
            } else {
                require_current_task_scope_on(tx, scope)?;
                if starting != (attempt.status == AttemptStatus::Starting) {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "Task assignment changed",
                    ));
                }
            }
            let agent = task_agent_on(tx, &attempt.id)?;
            if request.target.as_ref() != agent.as_ref().map(|a| &a.id) {
                return Err(Error::new(ErrorCode::StaleGeneration, "Task Agent changed"));
            }
            let mut mail = Vec::new();
            if let Some(input) = request.args["text"].as_str() {
                let mut text = input.to_owned();
                let remaining = core::limits::MAX_TEXT_BYTES.saturating_sub(text.len());
                mail = coordination::claim_task_mail_tx(tx, scope, None, remaining)?;
                if !mail.is_empty() {
                    for (_, message) in &mail {
                        text.push_str("\n\n");
                        text.push_str(message);
                    }
                    request.args["text"] = json!(text);
                }
            }
            let admitted = if agent.is_none() {
                admission::admit_task_launch(tx, &attempt.id, request, now, limits)?
            } else {
                admission::submit_tx(tx, "owner", request, None, now, limits)?
            };
            for (delivery, _) in mail {
                coordination::mark_task_mail_read_tx(tx, &delivery, &admitted.command.id, now)?;
            }
            if !stopping {
                transitions::input_admitted_tx(tx, &attempt.id)?;
            }
            Ok(admitted)
        })
    }

    pub fn refuse_task_agent_start(
        &mut self,
        scope: &CommandScope,
        code: &str,
        detail: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.task_write(|tx| agent_start_result_tx(tx, scope, Some((code, detail)), now))
    }

    pub fn task_agent_exited(
        &mut self,
        scope: &CommandScope,
        live_recovery: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        let Some(agent) = self.task_agent(&scope.attempt_id)? else {
            return Ok(Vec::new());
        };
        if !agent.is_terminal()
            || !self.task_writer_stopped(&scope.attempt_id)?
            || capacity::startup_resume_pending(
                &self.connection,
                parse_agent_id(&agent.id)?,
                agent.generation,
                self.startup_recovery.filter(|startup| startup.resume),
            )?
        {
            return Ok(Vec::new());
        }
        if live_recovery
            && let Some(seq) = self.latest_lost_event_seq(&agent.id, agent.generation)?
            && self.process_loss_resume_evidence(&agent.id, agent.generation, seq)?
        {
            return Ok(Vec::new());
        }
        self.task_write(|tx| detector::lost_assignment_tx(tx, scope, false, now))
    }

    pub fn task_writer_stopped(&self, attempt_id: &str) -> Result<bool> {
        task_writer_stopped_on(&self.connection, attempt_id)
    }

    pub fn finish_task_agent(&mut self, scope: &CommandScope, now: i64) -> Result<Vec<Event>> {
        self.task_write(|tx| finish_assignment(tx, scope, now))
    }
}

pub(crate) fn agent_command_failed_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    command: &Command,
    now: i64,
) -> Result<Vec<Event>> {
    let outcome = command.outcome.as_ref().unwrap_or(&Value::Null);
    let code = outcome["code"]
        .as_str()
        .or_else(|| outcome["reason"].as_str())
        .unwrap_or("launch_failed");
    if command.verb == "send" && !auth_refusal(code) {
        return Ok(Vec::new());
    }
    let detail = outcome["message"].as_str().unwrap_or(code);
    agent_start_result_tx(tx, scope, Some((code, detail)), now)
}

fn auth_refusal(code: &str) -> bool {
    matches!(
        code,
        "auth_required" | "authentication_failed" | "provider_unauthorized"
    )
}

/// The Agent owns startup. Admission reserves a generation, not a successful launch.
pub(crate) fn agent_start_result_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    refusal: Option<(&str, &str)>,
    now: i64,
) -> Result<Vec<Event>> {
    use eliot_core::ProviderRestrictionKind as Restriction;
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = state.current_attempt.as_ref().filter(|a| {
        (a.status == AttemptStatus::Starting
            || (a.status == AttemptStatus::Running
                && refusal.is_some_and(|(code, _)| auth_refusal(code))))
            && scope.validate_for(a).is_ok()
            && a.role
                .matches_task(state.status, state.held_reason.as_deref())
    }) else {
        return Ok(Vec::new());
    };
    let mut events = Vec::new();
    let event = if let Some((code, detail)) = refusal {
        let stopped = task_writer_stopped_on(tx, &scope.attempt_id)?;
        let retained = attempt.native_work == NativeWorkEvidence::Observed;
        let kind = match code {
            code if auth_refusal(code) => Some(Restriction::Auth),
            "quota_exhausted" => Some(Restriction::Quota),
            "rate_limited" => Some(Restriction::RateLimit),
            "model_unavailable" | "native_model_unavailable" => Some(Restriction::ModelRemoved),
            "model_mismatch" => Some(Restriction::ModelMismatch),
            "native_spawn_refused" | "native_spawn" => Some(Restriction::Outage),
            _ => None,
        };
        if let Some(kind) = kind {
            let hold = provider_holds::record_task_launch_hold_tx(
                tx,
                &scope.task,
                &attempt.route_binding,
                kind,
                kind == Restriction::Outage,
                now,
            )?;
            if kind == Restriction::Auth {
                crate::auth_login::bind_task_auth_holds_tx(
                    tx,
                    &attempt.route_binding.harness,
                    Some(&hold.value),
                )?;
            }
            events.extend(hold.events);
            if attempt.status == AttemptStatus::Running {
                if attempt.role == AttemptRole::Executor {
                    events.extend(providers::enter_task_provider_hold_tx(
                        tx,
                        scope,
                        &hold.value,
                        now,
                    )?);
                } else {
                    let event = TaskExecutionEvent::Recover {
                        scope: scope.clone(),
                        stop_op_id: Ulid::generate().to_string(),
                    };
                    events.extend(persist_task_execution_transition_tx(
                        tx,
                        &reduce_task_execution(&state, &event)?,
                        now,
                    )?);
                }
                return Ok(events);
            }
            if attempt.role == AttemptRole::Executor {
                tasks::set_provider_wait_tx(tx, &scope.task, Some(&hold.value))?;
            }
        } else {
            use tasks::InfraRetryKind;
            let retry = match attempt.role {
                AttemptRole::Executor if state.status == TaskStatus::Claimed => {
                    Some(InfraRetryKind::Launch)
                }
                AttemptRole::Analyst => Some(InfraRetryKind::Analysis),
                AttemptRole::Manager => Some(InfraRetryKind::Children),
                _ => None,
            };
            let permanent = ErrorCode::decode_wire(code).is_some_and(|code| {
                !code.is_transient()
                    || matches!(code, ErrorCode::UnsupportedEffort | ErrorCode::UnknownModel)
            });
            if stopped
                && !retained
                && permanent
                && let Some(kind) = retry
            {
                tasks::write_task_infra_retry_tx(
                    tx,
                    &scope.task,
                    Some(&tasks::InfraRetry {
                        rev: scope.rev,
                        kind,
                        failures: 0,
                        next_at: None,
                        failed_profile: Some((
                            attempt.route_binding.route_id.clone(),
                            detail.to_owned(),
                        )),
                    }),
                )?;
            } else if state.status == TaskStatus::Claimed {
                infra::retain_infra_failure_tx(
                    tx,
                    &scope.task,
                    scope.rev,
                    InfraRetryKind::Launch,
                    now,
                )?;
            }
        }
        TaskExecutionEvent::LaunchRefused {
            scope: scope.clone(),
            route_failure: kind.is_some(),
            auth_required: stopped && kind == Some(Restriction::Auth) && !retained,
            native_work: if stopped && !retained {
                NativeWorkEvidence::ConfirmedAbsent
            } else {
                NativeWorkEvidence::Unknown
            },
            stop_op_id: Ulid::generate().to_string(),
            gate_superseded: None,
        }
    } else if state.status == TaskStatus::Running {
        TaskExecutionEvent::ResumeApplied {
            scope: scope.clone(),
        }
    } else {
        TaskExecutionEvent::LaunchApplied {
            scope: scope.clone(),
            stop_op_id: Ulid::generate().to_string(),
        }
    };
    let transition = reduce_task_execution(&state, &event)?;
    events.extend(persist_task_execution_transition_tx(tx, &transition, now)?);
    Ok(events)
}

fn finish_assignment(tx: &Transaction<'_>, scope: &CommandScope, now: i64) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, &scope.task)?;
    let Some(attempt) = state.current_attempt.as_ref() else {
        return Ok(Vec::new());
    };
    scope.validate_owner(attempt)?;
    if !matches!(
        attempt.status,
        AttemptStatus::Stopping | AttemptStatus::Lost
    ) || !task_writer_stopped_on(tx, &scope.attempt_id)?
    {
        return Ok(Vec::new());
    }
    let reason: Option<String> = db!(tx.query_row(
        "SELECT stop_reason FROM task_attempts WHERE attempt_id=?1 AND stop_op_id=?2",
        params![scope.attempt_id, scope.op_id],
        |r| r.get(0)
    ));
    let current_scope = CommandScope {
        rev: attempt.authorized_rev,
        ..scope.clone()
    };
    let native_session =
        task_agent_on(tx, &scope.attempt_id)?.is_some_and(|a| a.native_ref.is_some());
    let park = native_session
        && matches!(reason.as_deref(), Some("task_result" | "false_done"))
        && !matches!(
            state.status,
            TaskStatus::Ready | TaskStatus::Cancelled | TaskStatus::Done
        );
    let event = if park {
        TaskExecutionEvent::ResultParked {
            scope: current_scope.clone(),
        }
    } else {
        TaskExecutionEvent::StopConfirmed {
            scope: current_scope.clone(),
            native_work: if native_session {
                NativeWorkEvidence::Observed
            } else {
                NativeWorkEvidence::ConfirmedAbsent
            },
            retry_start_op_id: None,
        }
    };
    let transition = reduce_task_execution(&state, &event)?;
    transitions::writer_ended_tx(tx, &attempt.id, now)?;
    let mut events = persist_task_execution_transition_tx(tx, &transition, now)?;
    if reason.as_deref() == Some("missing_report") {
        if attempt.role==AttemptRole::Analyst {
                    events.extend(analysis::record_analyst_exit_tx(tx,&transition.state,now)?);
                } else if attempt.role==AttemptRole::Manager
                   && let Some(previous)=db!(tx.query_row(
                       "SELECT stop_op_id FROM task_attempts WHERE task_id=?1 AND role='manager'
                          AND stop_reason='missing_report' AND attempt_id<>?2 AND authorized_rev=?3 ORDER BY n DESC LIMIT 1",
                       params![scope.task,attempt.id,scope.rev], |r|r.get::<_,String>(0)).optional())
                   && let Some(stop)=events.iter().find(|e|e.kind=="task.stop_confirmed"){
                    events.extend(analysis::enter_manager_omission_analysis_tx(tx,scope,stop,&previous,now)?);
                }
    }
    if reason.as_deref() == Some("analysis_verdict") {
        events.extend(analysis::resolve_analysis_stop_tx(tx, scope, now)?);
    }
    if reason.as_deref() == Some("review_verdict") {
        events.extend(analysis::resolve_review_stop_tx(tx, scope, now)?);
    }
    if reason.as_deref() == Some("false_done") && transition.state.status == TaskStatus::Running {
        let continuation = park.then(|| {
                    let detail = if task_summary(tx, &scope.task)?.kind == core::api::TaskKind::Report
                    {
                        super::super::check_runs::MISSING_REPORT_DETAIL
                    } else {
                        "Your last turn ended without a Task result. Continue the Task and submit task.done when the result is ready, or report the blocker."
                    };
                    task_check_continuation_on(tx, &scope.task, format!("continue-{}",scope.op_id), detail.to_owned())
                }).transpose()?;
        let next = reduce_task_execution(
            &transition.state,
            &TaskExecutionEvent::ContinueFalseDone {
                scope: current_scope,
                continuation,
            },
        )?;
        events.extend(persist_task_result_transition_tx(tx, &next, now)?);
        events.push(insert_task_event(
            tx,
            now,
            "task.false_done_continuation",
            &scope.task,
            json!({"scope":scope}),
        )?);
    }
    Ok(events)
}

pub(super) fn task_writer_stopped_on(conn: &Connection, attempt_id: &str) -> Result<bool> {
    Ok(db!(conn.query_row("SELECT NOT EXISTS(
       SELECT 1 FROM agents g WHERE g.attempt_id=?1 AND (
          g.state NOT IN ('stopped','failed','lost') OR g.capacity_generation IS NOT NULL OR EXISTS(
             SELECT 1 FROM processes p WHERE p.owner='agent:a'||g.id||'#'||g.generation AND p.state<>'exited')))",
        [attempt_id], |r|r.get(0))))
}

impl Store {
    pub fn task_turn_receipt(
        &self,
        task: &str,
        op: &str,
    ) -> Result<core::api::TaskTurnControlReceipt> {
        use eliot_core::api::{TaskTurnControlReceipt, TaskTurnControlState as State};
        let (raw,turn_id,status): (String,String,String)=db!(self.connection.query_row(
            "SELECT json_extract(e.data,'$.scope'),json_extract(e.data,'$.turn_id'),
                    CASE WHEN c.state IN ('rejected','failed','cancelled') THEN c.state ELSE coalesce(input.state,c.state) END
             FROM commands c LEFT JOIN commands input ON input.parent_command=c.id AND input.link_kind='send'
             JOIN events e ON json_extract(e.data,'$.scope.op_id')=c.id
             WHERE c.id=?1 AND e.kind='task.turn_control' AND json_extract(e.data,'$.scope.task')=?2",
             params![op,task],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional())
             .ok_or_else(||Error::new(ErrorCode::NotFound,"Task turn control not found"))?;
        let state = match status.as_str() {
            "applied" => State::Applied,
            "accepted" | "queued" => State::Queued,
            "dispatched" | "unknown" => State::Unknown,
            _ => State::Refused,
        };
        Ok(TaskTurnControlReceipt {
            scope: tasks::decode(&raw)?,
            turn_id,
            state,
            terminal_outcome: None,
        })
    }

    pub fn control_task_agent(
        &mut self,
        scope: &CommandScope,
        text: Option<(&str, bool)>,
        now: i64,
    ) -> Result<Admission> {
        let limits = self.hierarchy_limits;
        self.task_write(|tx| admit_control(tx, scope, text, limits, now))
    }

    pub fn offer_task_mail(
        &mut self,
        task: &str,
        delivery: &str,
        now: i64,
    ) -> Result<Option<Admission>> {
        let limits = self.hierarchy_limits;
        self.task_write(|tx| {
            let scope = coordination::live_mail_scope(tx, task)?;
            if task_agent_on(tx, &scope.attempt_id)?.is_none_or(|agent| agent.active_turn.is_none())
            {
                return Ok(None);
            }
            let Some((_, text)) = coordination::claim_task_mail_tx(
                tx,
                &scope,
                Some(delivery),
                core::limits::MAX_TEXT_BYTES,
            )?
            .pop() else {
                return Ok(None);
            };
            let admitted = admit_control(tx, &scope, Some((&text, false)), limits, now)?;
            coordination::mark_task_mail_read_tx(tx, delivery, &admitted.command.id, now)?;
            Ok(Some(admitted))
        })
    }
}

fn admit_control(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    text: Option<(&str, bool)>,
    limits: core::api::HierarchyLimits,
    now: i64,
) -> Result<Admission> {
    require_current_task_scope_on(tx, scope)?;
    let agent = task_agent_on(tx, &scope.attempt_id)?
        .ok_or_else(|| Error::new(ErrorCode::StaleGeneration, "No active Task Agent"))?;
    let idle = text.is_some() && agent.state == core::AgentState::Idle;
    let turn = if idle {
        db!(tx.query_row(
            "SELECT turn_id FROM turns WHERE agent=?1 AND generation=?2 ORDER BY rowid DESC LIMIT 1",
            params![parse_agent_id(&agent.id)?, agent.generation],
            |row| row.get(0),
        ).optional())
    } else {
        agent.active_turn
    }
    .ok_or_else(|| Error::new(ErrorCode::StaleTurn, "No live Task turn"))?;
    let (verb, args) = match text {
        None => ("interrupt", json!({})),
        Some((text, _)) if idle => ("send", json!({"text":text})),
        Some((text, false)) => ("steer", json!({"text":text})),
        Some((text, true)) => ("steer", json!({"text":text,"interrupt":true})),
    };
    let request = SubmitCommand {
        id: scope.op_id.clone(),
        target: Some(agent.id),
        expected_generation: Some(agent.generation),
        expected_turn_id: (!idle).then(|| turn.clone()),
        selector: None,
        request_id: None,
        probe: false,
        trusted_review_labels: None,
        verb: verb.into(),
        args,
    };
    let mut admitted = admission::submit_tx(tx, "owner", request, None, now, limits)?;
    if admitted.is_new {
        admitted.events.push(insert_task_event(
            tx,
            now,
            "task.turn_control",
            &scope.task,
            json!({"scope":scope,"turn_id":turn}),
        )?);
    }
    Ok(admitted)
}

#[cfg(test)]
fn assignment(root: &std::path::Path) -> (Store, CommandScope, SubmitCommand) {
    crate::store_regression_tests::register_test_harness_metadata();
    let mut store = Store::open(&root.join("assignment.db")).unwrap();
    let id = || Ulid::generate().to_string();
    let harness = core::api::SUPPORTED_HARNESSES[0];
    let routes=serde_json::from_value(json!({"account":{"a":{"max_live":3,"reserve":0}},
        "route":[{"id":"r","harness":harness,"model":"m","family":"fixture","account":"a","priority":0,
        "fallback":[],"price":"unknown","verified_version":"1"}]})).unwrap();
    store
        .bootstrap_definitions(
            Some(&WorkflowDefinition::default()),
            Some(SettingsRouteUpdate {
                expected_rev: 0,
                definition: routes,
            }),
            false,
            None,
        )
        .unwrap();
    let profile = json!({"model":"m","harness":harness});
    let scope = CommandScope {
        task: id(),
        attempt_id: id(),
        op_id: id(),
        r#gen: 1,
        rev: 1,
    };
    let route = json!({"route_id":"r","routes_rev":1,"account_id":"a","model":"m","harness":harness,
       "verified_version":"1","process_profile_id":"r","process_profile_rev":core::api::process_profile_revision(&profile,None).unwrap()});
    store.connection.execute(
       "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,project_id,
          budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,created_at,updated_at,current_attempt_id)
        VALUES (?1,1,1,'claimed','task','[]','report','direct',0,'[]','project',?1,1,1,0,'{}',1,1,?2)",
        params![scope.task,scope.attempt_id]).unwrap();
    store.connection.execute(
       "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,budget_charge,
          native_work,deadline_ms,route_binding_json,created_at,updated_at,start_op_id)
        VALUES (?1,1,?2,1,'executor',1,'starting','released','not_observed',0,?3,1,1,?4)",
        params![scope.task,scope.attempt_id,route.to_string(),scope.op_id]).unwrap();
    let workspace = root.to_string_lossy();
    store.connection.execute(
        "INSERT INTO workspaces(id,target_generation,project,repo_path,repo_common_dir,requested_branch,
            base_oid,worktree_path,frozen_setup,phase,updated_at) VALUES ('task:'||?1,1,'project',?2,?2,'work','base',?2,'[]','ready',1)",
        params![scope.attempt_id,workspace]).unwrap();
    let mut profile = profile;
    profile[AcceptedRouteBinding::SNAPSHOT_FIELD] = route;
    let request = SubmitCommand::submit(
        id(),
        None,
        "launch",
        json!({"project":"project","profile":"r","harness":harness,
       "profile_snapshot":profile,"workspace":workspace,"text":"Read the task."}),
    );
    (store, scope, request)
}

#[test]
fn task_launch_is_independent_of_project_manager_claim() -> Result<()> {
    use eliot_core::api::{
        ProjectAssignmentClaimRequest, ProjectAssignmentOutcome, ProjectManagerIdentity,
    };
    let id = || Ulid::generate().to_string();
    let now = Ulid::generate().timestamp_ms() as i64;
    for claim_first in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let checkout = tempfile::tempdir().unwrap();
        let (mut store, scope, mut task) = assignment(root.path());
        store.upsert_project_registration(
            "owner",
            &ProjectRegistrationInput {
                id: "project".into(),
                checkout: checkout.path().to_string_lossy().into_owned(),
                repo_common_dir: checkout.path().to_string_lossy().into_owned(),
                profiles: vec!["r".into()],
                ..Default::default()
            },
            now,
        )?;
        task.args["project"] = json!(checkout.path());
        task.args["registered_project"] = json!("project");
        let mut manager = task.clone();
        manager.id = id();
        manager.args["workspace"] = json!(checkout.path());
        manager.args.as_object_mut().unwrap().remove("text");
        let launch = store.submit("owner", manager.clone(), now)?.command;
        store.dispatch(&launch.id, now)?;
        db!(store
            .connection
            .execute("UPDATE agents SET state='idle'", []));
        store.settle(&launch.id, CommandState::Applied, None, now)?;
        let claim = ProjectAssignmentClaimRequest {
            id: id(),
            project: "project".into(),
            manager: Some(ProjectManagerIdentity::Local {
                agent: launch.target.unwrap(),
                generation: 1,
            }),
            expected_revision: Some(0),
        };
        let claim_manager = |store: &mut Store| -> Result<()> {
            let result = store.claim_project_manager("owner", &claim, now)?;
            assert_eq!(result.value.outcome, ProjectAssignmentOutcome::Claimed);
            Ok(())
        };
        if claim_first {
            claim_manager(&mut store)?;
        }
        task.args["profile_snapshot"]["cmd"] = json!("resolved-harness");
        let admitted = store.submit_task_agent(&scope, task, now)?;
        if !claim_first {
            claim_manager(&mut store)?;
        }
        store.dispatch(&admitted.command.id, now)?;
        let mut stop = SubmitCommand::new(id(), "stop");
        stop.target = admitted.command.target;
        stop.expected_generation = Some(1);
        store.submit("owner", stop, now)?;
        let state = load_task_execution_state_on(&store.connection, &scope.task)?;
        assert_eq!(state.held_reason.as_deref(), Some("blocked:owner_stop"));
        assert_eq!(
            state.current_attempt.unwrap().status,
            AttemptStatus::Stopping
        );
        manager.id = id();
        assert_eq!(
            store.submit("owner", manager, now).unwrap_err().code,
            ErrorCode::AssignmentOccupied
        );
    }
    Ok(())
}

#[test]
fn parked_executor_from_before_migration_launches_in_its_workspace() {
    let now = Ulid::generate().timestamp_ms() as i64;
    for reason in ["provider", "blocked:owner_stop"] {
        let root = tempfile::tempdir().unwrap();
        let (mut store, scope, request) = assignment(root.path());
        store
            .connection
            .execute(
                "UPDATE tasks SET status='held',prev_status='running',held_reason=?1,
                 provider_wait_scope=CASE WHEN ?1='provider' THEN 'route:r' END",
                [reason],
            )
            .unwrap();
        store
            .connection
            .execute(
                "UPDATE task_attempts SET status='parked',native_work='observed',
                 stop_proof_json='{}',workspace_id='task:'||attempt_id",
                [],
            )
            .unwrap();
        if reason == "provider" {
            store
                .continue_due_provider_task(&scope.task, None, true, now)
                .unwrap();
        } else {
            let definition = json!({"project_id":"project","source_request":"task","goal":"report",
                "criteria":["C1: report"],"scope":[],"kind":"report"});
            store
                .connection
                .execute(
                    "INSERT INTO export_pending(task_id,rev,definition) VALUES (?1,1,?2)",
                    params![scope.task, definition.to_string()],
                )
                .unwrap();
            let resume = core::api::TaskResumeRequest {
                id: Ulid::generate().to_string(),
                task_id: scope.task.clone(),
                expected_rev: 1,
            };
            store
                .resume_task("owner", &resume, &core::SecretPolicy::default(), now)
                .unwrap();
        }
        let state = load_task_execution_state_on(&store.connection, &scope.task).unwrap();
        assert_eq!(state.status, TaskStatus::Running, "{reason}");
        let (start, status) = store.task_agent_work(&scope.task).unwrap().unwrap();
        assert_eq!(start.attempt_id, scope.attempt_id);
        assert_eq!(status, AttemptStatus::Starting);
        assert!(store.task_agent(&start.attempt_id).unwrap().is_none());
        let admitted = store.submit_task_agent(&start, request, now).unwrap();
        assert_eq!(admitted.command.verb, "launch");
        store.dispatch(&admitted.command.id, now).unwrap();
        let agent = store.task_agent(&start.attempt_id).unwrap().unwrap();
        assert_eq!(
            agent.workspace.as_deref(),
            Some(root.path().to_string_lossy().as_ref())
        );
    }
}

#[test]
fn only_the_reserved_task_start_can_probe_a_held_route() -> Result<()> {
    let id = || Ulid::generate().to_string();
    let now = Ulid::generate().timestamp_ms() as i64;
    for resume in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (mut store, scope, launch) = assignment(root.path());
        let mut other = launch.clone();
        other.id = id();
        let other_workspace = tempfile::tempdir().unwrap();
        other.args["workspace"] = json!(other_workspace.path());
        let request = if resume {
            let first = store.submit_task_agent(&scope, launch, now)?;
            store.dispatch(&first.command.id, now)?;
            db!(store.connection.execute_batch(
                "UPDATE commands SET state='applied';
                 UPDATE agents SET state='stopped',capacity_generation=NULL,
                    native_scope='test',native_ref='session';"
            ));
            let mut request = SubmitCommand::submit(
                id(),
                first.command.target,
                "resume",
                json!({"text":"Continue."}),
            );
            request.expected_generation = Some(1);
            request
        } else {
            launch
        };
        let conn = &store.connection;
        let attempt = load_task_attempt_on(conn, &scope.task, scope.attempt_id)?.unwrap();
        let hold = attempt.route_binding.scope()?;
        db!(conn.execute(
            "UPDATE tasks SET status='held',held_reason='provider',provider_wait_scope=?1",
            [&hold],
        ));
        db!(conn.execute(
            "UPDATE task_attempts SET status='parked',native_work='observed',
             stop_proof_json='{}',workspace_id='task:'||attempt_id",
            [],
        ));
        db!(conn.execute(
            "INSERT INTO provider_holds(scope,kind,state,updated_at,next_probe_at,task_only)
             VALUES (?1,'outage','held',1,2,1)",
            [&hold],
        ));
        store.continue_due_provider_task(&scope.task, Some(&hold), true, now)?;
        let (start, _) = store.task_agent_work(&scope.task)?.unwrap();
        assert_eq!(
            provider_holds::task_probe_scope_on(&store.connection, &start.op_id)?,
            Some(hold)
        );
        assert_eq!(
            store.submit("owner", other, now).unwrap_err().code,
            ErrorCode::ProviderHeld
        );
        let admitted = store.submit_task_agent(&start, request, now)?;
        assert!(admitted.is_new);
        if resume {
            store.dispatch_resume(&admitted.command.id, now, |_| Ok(None))?;
        } else {
            store.dispatch(&admitted.command.id, now)?;
        }
        db!(store
            .connection
            .execute("UPDATE agents SET state='idle'", []));
        store.settle(&admitted.command.id, CommandState::Applied, None, now)?;
        let send = admitted.linked_command.unwrap();
        let dispatched =
            store.dispatch_with_context(&send.id, now, |_, _, text| Ok(text.to_owned()))?;
        assert_eq!(dispatched.value.command.state, CommandState::Dispatched);
    }
    Ok(())
}

#[test]
fn assigned_agent_uses_launch_and_owns_the_writer() {
    let root = tempfile::tempdir().unwrap();
    let (mut store, scope, request) = assignment(root.path());
    let workspace = root.path().to_string_lossy();
    let id = || Ulid::generate().to_string();
    let now = Ulid::generate().timestamp_ms() as i64;
    let admitted = store.submit_task_agent(&scope, request, now).unwrap();
    assert!(
        !admitted
            .events
            .iter()
            .any(|e| e.kind == "task.launch_applied")
    );
    assert_eq!(admitted.linked_command.unwrap().verb, "send");
    let agent = store.task_agent(&scope.attempt_id).unwrap().unwrap();
    assert_eq!(admitted.command.target.as_ref(), Some(&agent.id));
    assert_eq!(agent.workspace.as_deref(), Some(workspace.as_ref()));
    assert_eq!(
        store
            .agent_task_scope(parse_agent_id(&agent.id).unwrap())
            .unwrap()
            .unwrap(),
        scope
    );
    assert!(!store.task_writer_stopped(&scope.attempt_id).unwrap());
    assert!(store.task_agent_work(&scope.task).unwrap().is_none());
    store.dispatch(&admitted.command.id, now).unwrap();
    assert_eq!(
        store
            .task_credential_scope(&format!("{}#1", agent.id))
            .unwrap(),
        scope
    );
    // Exercise the same admitted start with no Owner stop and no native process.
    for (role, task_status, code) in [
        ("executor", "claimed", "native_spawn_refused"),
        ("reviewer", "review", "auth_required"),
        ("executor", "claimed", "profile_error"),
    ] {
        let tx = store.connection.transaction().unwrap();
        if role == "reviewer" {
            tx.execute("UPDATE tasks SET status=?1", [task_status])
                .unwrap();
            tx.execute("UPDATE task_attempts SET role=?1", [role])
                .unwrap();
        }
        let message = "The configured profile is unavailable.";
        let failed = Store::settle_command_tx(
            &tx,
            &admitted.command.id,
            CommandState::Failed,
            Some(json!({"code":code,"message":message})),
            now,
            true,
        )
        .unwrap();
        let state = load_task_execution_state_on(&tx, &scope.task).unwrap();
        assert!(
            failed.events.iter().any(|e| e.kind == "task.launch_failed"),
            "{state:?}"
        );
        assert_eq!(
            state.current_attempt.as_ref().unwrap().status,
            AttemptStatus::Lost
        );
        if code == "profile_error" {
            assert_eq!(state.held_reason.as_deref(), Some("infra"));
            let retry = tasks::task_infra_retry_on(&tx, &scope.task)
                .unwrap()
                .unwrap();
            assert_eq!(retry.failed_profile, Some(("r".into(), message.into())));
            assert_eq!(retry.next_at, None);
            assert!(!tasks::task_infra_due_on(&tx, &scope.task, now + 86_400_000).unwrap());
            continue;
        }
        if role == "executor" {
            assert_eq!(state.held_reason.as_deref(), Some("provider"));
        }
        let binding = &state.current_attempt.unwrap().route_binding;
        assert!(
            provider_holds::task_route_hold_on(&tx, binding, None)
                .unwrap()
                .is_some()
        );
    }
    for (review, unknown, reason) in [
        (false, false, "missing_report"),
        (true, false, "review_runtime_exited"),
        (true, true, "review_turn_unknown"),
    ] {
        let tx = store.connection.transaction().unwrap();
        if review {
            tx.execute("UPDATE tasks SET status='review'", []).unwrap();
            tx.execute("UPDATE task_attempts SET role='reviewer'", [])
                .unwrap();
        }
        let ready = agent_start_result_tx(&tx, &scope, None, now).unwrap();
        assert!(
            ready
                .iter()
                .any(|event| event.kind == "task.launch_applied")
        );
        detector::lost_assignment_tx(&tx, &scope, unknown, now).unwrap();
        let stopped: String = tx
            .query_row(
                "SELECT stop_reason FROM task_attempts WHERE status='stopping'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stopped, reason);
    }
    for interrupt in [false, true] {
        let mut raw = json!({"id":id(),"task_id":scope.task,"expected_rev":1,"gen":1,"attempt_id":scope.attempt_id,"text":"Focus on the failed check."});
        if interrupt {
            raw["interrupt"] = json!(true);
        }
        let steer: core::api::TaskSteerParams = serde_json::from_value(raw).unwrap();
        steer.validate().unwrap();
        assert_eq!(steer.interrupt, interrupt);
        let tx = store.connection.transaction().unwrap();
        tx.execute(
            "UPDATE agents SET state='busy',active_turn='live' WHERE attempt_id=?1",
            [&scope.attempt_id],
        )
        .unwrap();
        let admission = admit_control(
            &tx,
            &steer.request.scope(),
            Some((&steer.request.text, steer.interrupt)),
            store.hierarchy_limits,
            now,
        )
        .unwrap();
        if interrupt {
            assert_eq!(admission.command.verb, "interrupt");
            let send = admission.linked_command.unwrap();
            assert_eq!(send.verb, "send");
            assert_eq!(send.args["text"], steer.request.text);
        } else {
            assert_eq!(admission.command.verb, "send");
            assert_eq!(admission.command.state, CommandState::Queued);
            assert!(admission.linked_command.is_none());
        }
    }
    {
        let tx = store.connection.unchecked_transaction().unwrap();
        agent_start_result_tx(&tx, &scope, None, now).unwrap();
        tx.execute("UPDATE agents SET state='idle'", []).unwrap();
        tx.execute("UPDATE commands SET state='applied'", [])
            .unwrap();
        tx.execute(
            "INSERT INTO turns(agent,generation,turn_id,state,outcome)
             SELECT id,generation,'ended','completed','interrupted' FROM agents",
            [],
        )
        .unwrap();
        let mut steer = scope.clone();
        for interrupt in [false, true] {
            steer.op_id = id();
            let admission = admit_control(
                &tx,
                &steer,
                Some(("Continue.", interrupt)),
                store.hierarchy_limits,
                now,
            )
            .unwrap();
            assert_eq!(admission.command.verb, "send");
            assert_eq!(admission.command.args, json!({"text":"Continue."}));
            assert!(admission.linked_command.is_none());
        }
        let receipt = store.task_turn_receipt(&scope.task, &steer.op_id).unwrap();
        assert_eq!(receipt.turn_id, "ended");
        assert_eq!(receipt.scope, steer);
    }
    let stop = core::api::TaskStopRequest {
        id: id(),
        task_id: scope.task.clone(),
        expected_rev: 1,
        reason: "pause".into(),
    };
    store
        .stop_task("owner", &stop, &core::SecretPolicy::default(), now)
        .unwrap();
    let (stopping, status) = store.task_agent_work(&scope.task).unwrap().unwrap();
    assert_eq!(status, AttemptStatus::Stopping);
    assert_eq!(stopping.op_id, format!("owner-stop-{}", stop.id));
    assert!(store.finish_task_agent(&stopping, now).unwrap().is_empty());
    store.task_controller_keys(now, "").unwrap();
    store
        .task_controller_deadlines(now, &Default::default(), None, &[], "")
        .unwrap();
    store
        .settle_unspawned_start(&admitted.command.id, json!({"code":"cancelled"}), now)
        .unwrap();
    assert!(store.task_writer_stopped(&scope.attempt_id).unwrap());
    store.finish_task_agent(&stopping, now).unwrap();
    assert_eq!(
        store
            .task_current_stop(&scope.task)
            .unwrap()
            .unwrap()
            .proof_at_ms,
        Some(now)
    );
    store.task_attempt_usage(&scope.task).unwrap();
    store.task_attempt_history(&scope.task).unwrap();
}

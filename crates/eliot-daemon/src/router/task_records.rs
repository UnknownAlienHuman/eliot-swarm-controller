use super::task_checks::{CheckPhase, FrozenCheckInput};
use super::*;
use crate::rpc_latency::StoreChecks as _;
use crate::store_task_controls::TaskControlContext;
use eliot_core::ErrorCode;
use eliot_core::api::{
    BindingGetRequest, BindingGetResponse, BindingListRequest, BindingListResponse, SecretScanKey,
    TaskAdoptRequest, TaskAdoptResponse, TaskCancelRequest, TaskControlResponse, TaskCreateRequest,
    TaskEditGetRequest, TaskEditRequest, TaskGateDecisionRequest, TaskGateGetRequest,
    TaskGateGetResponse, TaskGetRequest, TaskGetResponse, TaskInfraFixedRequest,
    TaskInterruptRequest, TaskKind, TaskListRequest, TaskListResponse, TaskManagerStartRequest,
    TaskManagerStartResponse, TaskMoveRequest, TaskMutationResponse, TaskPlanRequest,
    TaskPlanResponse, TaskResult, TaskResumeRequest, TaskStatus, TaskSteerRequest, TaskStopRequest,
    TaskTurnAction, TaskTurnControlGetRequest, TaskTurnControlReceipt, TaskTurnControlState,
    task_plan_section,
};
use eliot_store::{
    LocalSecretScanRetry, SecretScanOutcome, SecretScanWork, Store, TaskCheckOutcome,
    TaskCheckStep, TaskCheckWork, TaskDoneObservation, TaskDoneSubmission, TaskRemoteImportBinding,
    TaskTurnAdmission,
};
use pulldown_cmark::{Event, Parser, Tag, TagEnd};

mod secret_scan;

/// The parts of a launch that an ordinary Task definition cannot express.
struct GoalLaunch<'a> {
    command: &'a SubmitCommand,
    project_policy: Option<eliot_core::api::ProjectPolicyConfig>,
    revisions: (i64, i64),
    binding: Option<eliot_store::TaskLaunchBinding>,
    check_binding: Option<eliot_store::TaskLaunchCheckBinding>,
}

enum TurnControl<'a> {
    Steer(&'a TaskSteerRequest),
    Interrupt(&'a TaskInterruptRequest),
}

enum TaskSecretScan {
    Passed(SecretScanKey),
    Unavailable(Option<String>),
    Finding,
}

// A cancellation receipt can include the preceding hold in its control hash.
// Project it away only in public replies, never in Store or deferred controls.
fn clear_cancelled_held_reason(status: TaskStatus, held_reason: &mut Option<String>) {
    if status == TaskStatus::Cancelled {
        *held_reason = None;
    }
}

impl Router {
    pub(super) async fn task_admission_get(
        &self,
        params: RpcParams<'_, CommandSubmitRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<Option<CommandSubmitResponse>>> {
        require_owner(principal)?;
        let mut request = params.decode()?;
        request.validate()?;
        self.read_snapshot(move |store| {
            let receipt = if request.task_configure_scope()?.is_some() {
                store.task_configure_replay(&request)?
            } else if request.verb == "launch"
                && take_task_launch_intake(&mut request.args, &Principal::Owner)
            {
                if let Some(receipt) = store.launch_task_receipt(&request)? {
                    return RpcReply::from_stored(task_launch_submit_result(receipt));
                }
                if store.get_command(&request.id)?.is_some_and(|command| {
                    command.method == "command.submit" && command.verb == "launch"
                }) {
                    return task_reply(None);
                }
                None
            } else {
                return Err(Error::invalid_field(
                    "params.verb",
                    "the original Task-backed launch or configure submission",
                ));
            };
            let receipt = receipt.ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "Task admission receipt is not retained",
                )
            })?;
            task_reply(Some(receipt))
        })
        .await
    }

    pub(super) async fn task_edit_get(
        &self,
        params: RpcParams<'_, TaskEditGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        self.read_snapshot(move |store| Self::read_task_edit(store, &request))
            .await
    }

    fn read_task_edit(
        store: &Store,
        request: &TaskEditGetRequest,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let receipt = store.task_edit_receipt(&request.id)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "Task edit operation was not admitted")
        })?;
        if receipt.method != "task.edit" {
            return Err(Error::new(
                ErrorCode::IdConflict,
                format!(
                    "mutation {} is already bound to {} for task {}",
                    request.id, receipt.method, receipt.task_id
                ),
            ));
        }
        if receipt.task_id != request.task_id {
            return Err(Error::new(
                ErrorCode::IdConflict,
                format!(
                    "mutation {} is already bound to task.edit for task {}; read the original receipt with task.edit.get for that task",
                    request.id, receipt.task_id
                ),
            ));
        }
        let response = receipt.response.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Task edit receipt has no mutation response",
            )
        })?;
        request.validate_response(response)?;
        store.ensure_task_control_receipt_durable(&request.id)?;
        if let Some(fingerprint) = &request.field_intent {
            receipt.require_field_intent(&request.task_id, fingerprint)?;
        }
        task_reply(response.clone())
    }

    pub(super) async fn read_routed_task<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let readers = self.inner.projection_readers.clone();
        tokio::task::spawn_blocking(move || readers.read_with_task_routing(read))
            .await
            .map_err(|_| Error::new(ErrorCode::Internal, "Task projection reader failed"))?
    }

    // Finish file I/O before entering either admission lane.
    pub(super) async fn prepare_task_routing(&self) -> Result<()> {
        let readers = self.inner.projection_readers.clone();
        tokio::task::spawn_blocking(move || readers.refresh_task_routing())
            .await
            .map_err(|_| Error::new(ErrorCode::Internal, "Task settings reader failed"))?
    }

    pub(super) async fn task_gate_get(
        &self,
        params: RpcParams<'_, TaskGateGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskGateGetResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let (router, principal, params) =
            (self.clone(), principal.clone(), params.as_value().clone());
        self.read_routed_task(move |store| {
            router.reauthorize_task_read_on(
                store,
                &principal,
                "task.gate.get",
                &params,
                &request.task_id,
            )?;
            task_reply(store.task_gate(&request)?)
        })
        .await
    }

    fn reauthorize_task_read_on(
        &self,
        store: &Store,
        principal: &Principal,
        method: &str,
        params: &Value,
        task: &str,
    ) -> Result<()> {
        self.reauthorize_remote_on(store, principal, method, params)?;
        require_local_manager_task_on(store, principal, task)
    }

    pub(super) async fn task_gate_decide(
        &self,
        params: RpcParams<'_, TaskGateDecisionRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let request = params.decode()?;
        let policy = self.secret_policy_snapshot();
        let caller = principal.task_caller();
        self.prepare_task_routing().await?;
        let (change, boundary) = {
            let (mut store, admission) = self.lock_after_task_controls().await?;
            super::check_binding(&store)?;
            require_local_manager_task_on(&store, principal, &request.task_id)?;
            let change = crate::rpc_latency::measure_admission(|| {
                store.decide_task_gate(&caller, &request, &policy, now_ms())
            })?;
            drop(admission);
            let boundary = store.into_task_control_boundary(None);
            (change, boundary)
        };
        self.flush_task_controls(boundary).await?;
        crate::rpc_latency::record_owner_ack();
        self.publish_locked(&change.events);
        self.signal_launch_wake();
        task_reply(change.value)
    }

    pub(super) async fn task_create(
        &self,
        params: RpcParams<'_, TaskCreateRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        task_reply(
            self.admit_task_create(params.decode()?, principal, None)
                .await?,
        )
    }

    async fn admit_task_create(
        &self,
        request: TaskCreateRequest,
        principal: &Principal,
        launch: Option<GoalLaunch<'_>>,
    ) -> Result<TaskMutationResponse> {
        let local_manager = matches!(principal, Principal::Agent { .. });
        let caller = principal.task_caller();
        if local_manager {
            self.inner.store.read(|snapshot| {
                snapshot.require_project_manager_task_project(
                    &principal_name(principal),
                    Some(&request.definition.project_id),
                )
            })?;
        }
        let scope_admission = self.task_scope_admission(&request.definition).await;
        let policy = self.secret_policy_snapshot();
        let (change, boundary) = {
            // Keep launch policy stable through commit. A replay still wins
            // over a failed policy or scope inspection.
            let _settings = if launch.is_some() {
                Some(self.inner.store.settings.read().await)
            } else {
                None
            };
            let verified_policy = (|| {
                if let Some(goal) = &launch
                    && goal.command.args.get("no_policy").is_none()
                    && crate::config::load_project_registration_config(&self.inner.data_root)?
                        .into_iter()
                        .find(|project| project.id == request.definition.project_id)
                        .is_none_or(|project| project.policy != goal.project_policy)
                {
                    return Err(Error::new(
                        ErrorCode::StaleSubject,
                        "Goal launch policy changed before admission",
                    ));
                }
                Ok(())
            })();
            let (mut store, admission) = if local_manager {
                (self.inner.store.admission().await, None)
            } else {
                let (store, admission) = self.lock_after_task_controls().await?;
                (store, Some(admission))
            };
            let scope_admission =
                Self::bind_task_scope(&store, &request.definition, scope_admission);
            // The Store reads the workflow head inside the Task commit, so an
            // unrelated write between admission and commit cannot invalidate it.
            let change = crate::rpc_latency::measure_admission(|| {
                if let Some(goal) = launch {
                    if let Some(receipt) = store.launch_task_receipt(goal.command)? {
                        return Ok(eliot_store::Change::without_events(receipt));
                    }
                    self.check_command_admission_mode("launch")?;
                    verified_policy?;
                    scope_admission?;
                    store.create_task_from_launch(
                        goal.command,
                        request.definition,
                        goal.revisions,
                        goal.binding,
                        goal.check_binding,
                        &policy,
                        now_ms(),
                    )
                } else {
                    store.create_task(&caller, &request, scope_admission, &policy, now_ms())
                }
            })?;

            (
                change,
                admission.map(|admission| {
                    drop(admission);
                    store.into_task_control_boundary(None)
                }),
            )
        };
        if let Some(boundary) = boundary {
            self.flush_task_controls(boundary).await?;
            crate::rpc_latency::record_owner_ack();
        }
        self.publish_locked(&change.events);
        Ok(change.value)
    }

    pub(super) async fn task_adopt(
        &self,
        params: RpcParams<'_, TaskAdoptRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskAdoptResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        let principal = principal_name(principal);
        let policy = self.secret_policy_snapshot();
        let receipt = {
            let (store, _admission) = self.lock_after_task_controls().await?;
            store.task_adoption_receipt(&principal, &request, &policy, now_ms())?
        };
        if let Some(receipt) = receipt {
            return task_reply(receipt);
        }
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Daemon is shutting down",
            ));
        }
        let scope_admission = self.task_scope_admission(&request.definition).await;
        let (project, input) = match self.prepare_external_task_adoption(&request).await {
            Ok(prepared) => prepared,
            Err(error) => {
                let (store, _admission) = self.lock_after_task_controls().await?;
                let receipt =
                    store.task_adoption_receipt(&principal, &request, &policy, now_ms())?;
                return match receipt {
                    Some(receipt) => task_reply(receipt),
                    None => Err(error),
                };
            }
        };
        self.prepare_task_routing().await?;
        let (change, boundary) = {
            let (mut store, admission) = self.lock_after_task_controls().await?;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "Daemon is shutting down",
                ));
            }
            let scope_admission =
                Self::bind_task_scope(&store, &request.definition, scope_admission);
            let change = store.adopt_external_task(
                &principal,
                &request,
                &input,
                &project,
                scope_admission,
                &policy,
                now_ms(),
            )?;
            drop(admission);
            let boundary = store.into_task_control_boundary(None);
            (change, boundary)
        };
        self.flush_task_controls(boundary).await?;
        crate::rpc_latency::record_owner_ack();
        self.publish_locked(&change.events);
        self.signal_launch_wake();
        task_reply(change.value)
    }

    pub(super) async fn task_edit(
        &self,
        params: RpcParams<'_, TaskEditRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let request = params.decode()?;
        if request.field_intent.is_some() {
            require_owner(principal)?;
        }
        let caller = principal.task_caller();
        if matches!(principal, Principal::Agent { .. }) {
            let store = self.inner.store.readers().snapshot()?;
            store.require_project_manager_task_project(
                &principal_name(principal),
                Some(&request.definition.project_id),
            )?;
            require_local_manager_task_on(&store, principal, &request.task_id)?;
        }
        let scope_admission = self.task_scope_admission(&request.definition).await;
        let policy = self.secret_policy_snapshot();
        self.prepare_task_routing().await?;
        let (change, boundary) = {
            let (mut store, admission) = self.lock_after_task_controls().await?;
            super::check_binding(&store)?;
            let scope_admission =
                Self::bind_task_scope(&store, &request.definition, scope_admission);
            let change = crate::rpc_latency::measure_admission(|| {
                store.edit_task(&caller, &request, scope_admission, &policy, now_ms())
            })?;
            drop(admission);
            let boundary = store.into_task_control_boundary(None);
            (change, boundary)
        };
        self.flush_task_controls(boundary).await?;
        crate::rpc_latency::record_owner_ack();
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    /// Apply the editable goal to the revision's full definition. The Inbox
    /// decision freezes the revision and only permits the goal field.
    pub(super) async fn edit_task_goal(
        &self,
        action: &eliot_core::api::OwnerAction,
        principal: &Principal,
    ) -> Result<Value> {
        let id = action.args["id"]
            .as_str()
            .ok_or_else(Error::invalid_mutation_id)?;
        let task_id = action.args["task_id"]
            .as_str()
            .ok_or_else(|| Error::invalid_field("task_id", "Task ID"))?;
        let expected_rev = action.args["expected_rev"]
            .as_i64()
            .ok_or_else(|| Error::invalid_field("expected_rev", "Task revision"))?;
        let goal = action.args["goal"]
            .as_str()
            .ok_or_else(|| Error::invalid_field("goal", "Task goal text"))?;
        let mut definition = {
            let (store, _admission) = self.lock_after_task_controls().await?;
            if let Some(receipt) = store.owner_task_action_receipt(id, action)? {
                return Ok(receipt);
            }
            super::check_binding(&store)?;
            let (task, definition) = store.task_definition(task_id)?;
            if task.rev != expected_rev {
                return Err(Error::new(
                    ErrorCode::StaleRevision,
                    "Task revision changed before edit",
                ));
            }
            definition
        };
        definition.goal = goal.to_owned();
        let request = serde_json::to_value(TaskEditRequest {
            id: id.to_owned(),
            task_id: task_id.to_owned(),
            expected_rev,
            definition,
            field_intent: None,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "Task edit could not be encoded"))?;
        self.task_edit(RpcParams::new(&request), principal)
            .await
            .map(RpcReply::into_value)
    }

    /// A new managed launch either admits a Task or returns a refusal. Only a
    /// launch with no Goal can proceed to Agent admission.
    pub(super) async fn admit_managed_goal_launch(
        &self,
        launch: &SubmitCommand,
        principal: &Principal,
        task_intake: bool,
    ) -> Result<Option<TaskMutationResponse>> {
        use eliot_core::api::{LaunchCommandArgs, TaskDefinition, TaskMode};

        if task_intake
            && let Some(receipt) = self
                .inner
                .store
                .read(|snapshot| snapshot.launch_task_receipt(launch))?
        {
            return Ok(Some(receipt));
        }
        LaunchCommandArgs::require_current_folder_intake(&launch.args)?;
        reject_launch_derived_keys(&launch.args)?;
        self.check_command_admission_mode("launch")?;
        self.reject_secret_command_args(launch)?;
        let mut candidate = launch.clone();
        if candidate.args["chat"] != true {
            if candidate.args.get("parent").is_some() {
                let store = self.inner.store.readers().snapshot()?;
                hierarchy::default_child_workspace(&store, &mut candidate)?;
                hierarchy::inherit_launch_project_scope(&store, &mut candidate)?;
            } else {
                let workspace = required_text(&candidate.args, "workspace")?;
                let registration = self
                    .resolve_launch_project(principal, std::path::Path::new(workspace))
                    .await?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::WorkspaceUnavailable,
                            "Could not resolve a Project for this checkout. Use chat for work without a Project.",
                        )
                    })?;
                candidate.args["registered_project"] = json!(registration.id);
            }
        }
        // Preserve the submitted Goal for exact receipt replay. Its class is
        // a Task field, separate from the native Goal payload.
        let goal_class = candidate
            .args
            .get_mut("goal")
            .and_then(Value::as_object_mut)
            .and_then(|goal| goal.remove("class"))
            .map(|value| {
                serde_json::from_value::<eliot_core::api::TaskClass>(value).map_err(|_| {
                    Error::invalid_field("args.goal.class", "default, heavy or simple")
                })
            })
            .transpose()?;
        let Some((goal, project_policy)) =
            super::goals::launch::resolve_task_launch_goal(self, &candidate.args, principal)
                .await?
        else {
            return Ok(None);
        };
        let unmapped_goal = |detail: &str| {
            Err(Error::new(
                ErrorCode::Unsupported,
                format!(
                    "Managed launch cannot admit a Task: {detail}. Use swarm task create with an approved definition."
                ),
            ))
        };
        if launch.args["chat"] == true {
            return unmapped_goal("a private chat cannot run a managed Goal");
        }
        let Some(project) = candidate.args["registered_project"]
            .as_str()
            .filter(|project| !project.is_empty())
            .map(str::to_owned)
        else {
            return unmapped_goal("the checkout has no registered Git Project");
        };
        if launch.args.get("parent").is_some() {
            return unmapped_goal("the launch is bound to an Agent parent");
        }
        if !task_intake {
            return unmapped_goal("the caller has not opted in to Task launch receipts");
        }
        launch.validate_no_agent_bindings("Task launch omits Agent, turn and request bindings")?;
        let selection = LaunchCommandArgs::read(&launch.args)?;
        super::command_admission::check_named_launch_selectors(
            &launch.args,
            &selection,
            principal,
        )?;
        if ["auth", "access", "cmd"]
            .iter()
            .any(|key| launch.args.get(key).is_some())
            || selection.effort.is_some()
        {
            return unmapped_goal("an explicit launch selector has no exact Task mapping");
        }
        if launch.args.get("role").is_some() && selection.role.is_none() {
            return Err(Error::invalid_field("args.role", "a routing role name"));
        }
        let role = selection
            .role
            .as_deref()
            .map(|role| {
                role.parse()
                    .map_err(|_| Error::invalid_field("args.role", "default, heavy or simple"))
            })
            .transpose()?;
        if role.is_some() && goal_class.is_some() && role != goal_class {
            return unmapped_goal("the launch role conflicts with the Task class");
        }
        let class = goal_class.or(role);

        if let Some((field, _)) = [
            ("max_rounds", goal.max_rounds),
            ("max_turns", goal.max_turns),
            ("max_without_progress", goal.max_without_progress),
        ]
        .into_iter()
        .find(|(_, bound)| bound.is_some())
        {
            return unmapped_goal(&format!(
                "the Task workflow does not enforce the Goal's {field} limit"
            ));
        }
        if goal.check_cwd.is_some()
            || goal.cadence_ms.is_some()
            || goal.max_cost.is_some()
            || goal.escalation.is_some()
            || !goal.policy_scope.is_empty()
        {
            return unmapped_goal("a legacy Goal override has no exact Task mapping");
        }
        let (policy, check, required_check) = {
            let store = self.inner.store.readers().snapshot()?;
            let policy = store.current_workflow_policy()?;
            let checks = store.required_task_checks_for_workflow(policy.workflow_rev)?;
            let mut matching = checks
                .into_iter()
                .filter(|(_, check)| check.argv == goal.check);
            let (name, check) = match (matching.next(), matching.next()) {
                (Some((name, check)), None) => (name, check),
                _ => {
                    return unmapped_goal("the Goal must match one required workflow check");
                }
            };
            (policy, name, check)
        };
        // A Task CheckRun binds the complete frozen commit tree, including all
        // named check inputs.
        let check_binding =
            (!goal.check_inputs.is_empty()).then(|| eliot_store::TaskLaunchCheckBinding {
                check_id: check.clone(),
                command: eliot_core::api::ProjectPolicyCheck {
                    deadline_ms: None,
                    check_timeout_retry_safe: false,
                    ..required_check
                },
                check_inputs: goal.check_inputs.clone(),
            });
        let registration = self.verify_folder_task_project(&project).await?;
        registration.require_task_publication_origin()?;
        let workspace =
            LaunchCommandArgs::required_text(selection.workspace.as_deref(), "workspace")?;
        let requested_checkout = std::fs::canonicalize(workspace).map_err(|_| {
            Error::new(
                ErrorCode::WorkspaceUnavailable,
                "launch checkout is unavailable",
            )
        })?;
        if eliot_core::workspace_path_key(&requested_checkout.to_string_lossy())
            != eliot_core::workspace_path_key(&registration.checkout)
        {
            return unmapped_goal(
                "the requested checkout differs from the registered Task checkout",
            );
        }
        let requested_profile = selection.profile.as_deref();
        let requested_model = selection.selected_model();
        let route_is_explicit =
            selection.harness.is_some() || requested_model.is_some() || requested_profile.is_some();
        if route_is_explicit && class.is_some() {
            return unmapped_goal("a Task class cannot also pin a profile, harness or model");
        }
        let route = if route_is_explicit {
            let store = self.inner.store.readers().snapshot()?;
            let Some((revision, route)) = store.select_bound_task_executor_route(
                &project,
                selection.harness.as_deref(),
                requested_model,
                requested_profile,
            )?
            else {
                return unmapped_goal("the explicit route does not map to one Task executor route");
            };
            Some(self.task_route_binding(&route, revision)?)
        } else {
            None
        };
        let has_worktree = launch.args.get("worktree").is_some();
        if has_worktree && selection.worktree.is_none() {
            return Err(Error::invalid_field(
                "args.worktree",
                "a branch name or empty string",
            ));
        }
        if !has_worktree && selection.base.is_some() {
            return Err(Error::new(ErrorCode::Invalid, "base requires worktree"));
        }
        let branch = selection
            .worktree
            .as_deref()
            .filter(|branch| !branch.trim().is_empty());
        if selection
            .worktree
            .as_deref()
            .is_some_and(|requested| !requested.is_empty() && branch.is_none())
        {
            return Err(Error::invalid_field(
                "args.worktree",
                "a nonblank branch name",
            ));
        }
        let binding_needed = route_is_explicit || selection.base.is_some() || has_worktree;
        let task_branch = format!("swarm/{}-g1", launch.id);
        let binding = if binding_needed {
            let requested_branch = branch.unwrap_or(&task_branch);
            let worktree_path = self.inner.data_root.join("worktrees").join(&task_branch);
            let worktree_path = worktree_path.to_str().ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "managed Task workspace path is not UTF-8",
                )
            })?;
            let git = crate::workspace_git::WorkspaceGit::new()?;
            let (checkout, repo_common_dir) =
                git.repository_identity(&registration.checkout).await?;
            // Pin the base only for an actual --base. A bare --worktree keeps
            // just the requested branch, so the start fetches the publication
            // base instead of silently inheriting the checkout HEAD. The freeze
            // still runs for a bare --worktree to refuse an invalid or used
            // branch at launch.
            let base_oid = if selection.base.is_some() || has_worktree {
                let frozen = git
                    .freeze(
                        &registration.checkout,
                        requested_branch,
                        selection.base.as_deref(),
                        None,
                        worktree_path,
                        false,
                    )
                    .await?;
                selection.base.is_some().then_some(frozen.base_oid)
            } else {
                None
            };
            Some(eliot_store::TaskLaunchBinding {
                checkout,
                repo_common_dir,
                route,
                base_oid,
                branch: has_worktree.then(|| requested_branch.to_owned()),
            })
        } else {
            None
        };
        // Deliver required sources into the candidate copy. The original
        // launch stays authoritative for the Task launch binding and replay.
        if candidate.args["text"]
            .as_str()
            .is_none_or(|text| text.trim().is_empty())
        {
            candidate.args["text"] = json!(goal.text);
        }
        self.deliver_sources(&mut candidate, None).await?;
        self.reject_secret_command_args(&candidate)?;
        let definition = TaskDefinition {
            project_id: project,
            source_request: required_text(&candidate.args, "text")?.to_owned(),
            goal: goal.text,
            criteria: vec![format!("check: {check}")],
            scope: goal.scope,
            constraints: Vec::new(),
            required_sources: selection.sources,
            checks: vec![check],
            kind: TaskKind::Change,
            mode: TaskMode::Direct,
            class,
            review: None,
            depends: Vec::new(),
        };
        definition.validate()?;
        let request = TaskCreateRequest {
            id: launch.id.clone(),
            definition,
        };
        let goal = GoalLaunch {
            command: launch,
            project_policy,
            revisions: (policy.workflow_rev, registration.revision),
            binding,
            check_binding,
        };
        self.admit_task_create(request, principal, Some(goal))
            .await
            .map(Some)
    }

    /// The path inspection precedes admission. Carry its registration fence
    /// into the fresh-write check, never ahead of an existing receipt.
    pub(super) fn bind_task_scope(
        store: &impl crate::rpc_latency::StoreChecks,
        definition: &eliot_core::api::TaskDefinition,
        checked: Result<i64>,
    ) -> Result<()> {
        let revision = checked?;
        if store
            .get_project_registration("owner", &definition.project_id)?
            .is_none_or(|current| current.revision != revision)
        {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "project changed during Task scope inspection",
            ));
        }
        Ok(())
    }

    pub(super) async fn task_scope_admission(
        &self,
        definition: &eliot_core::api::TaskDefinition,
    ) -> Result<i64> {
        let registration = self
            .inner
            .store
            .read(|snapshot| snapshot.get_project_registration("owner", &definition.project_id))?;
        let Some(registration) = registration else {
            return Err(Error::new(
                ErrorCode::NotFound,
                "Task Project ID is not registered",
            ));
        };
        let entries = definition.scope.clone();
        tokio::task::spawn_blocking(move || {
            let checkout = std::path::Path::new(&registration.checkout);
            for entry in entries {
                let literal = eliot_core::api::normalize_claim_glob(&entry)?;
                if literal.contains(['*', '?']) {
                    continue;
                }
                let path = std::path::Path::new(&literal);
                if !path.components().all(|part| matches!(part, std::path::Component::Normal(_))) {
                    return Err(Error::invalid_field("definition.scope", "project-relative path glob"));
                }
                match std::fs::metadata(checkout.join(path)) {
                    Ok(metadata) if metadata.is_dir() => {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            format!(r#"Task write scope entry {entry:?} names a directory. Use "{literal}/**" to include its contents."#),
                        ));
                    }
                    Ok(_) => {}
                    Err(error) if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory) => {}
                    Err(_) => {
                        return Err(Error::new(
                            ErrorCode::Unavailable,
                            format!("Could not inspect Task write scope entry {entry:?} in the registered checkout."),
                        ));
                    }
                }
            }
            Ok(registration.revision)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Task scope inspection did not complete"))?
    }

    pub(super) async fn task_cancel(
        &self,
        params: RpcParams<'_, TaskCancelRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        let caller = principal.task_caller();
        let (change, boundary) = {
            let (mut store, admission) = self.inner.store.lock_task_control_admission().await;
            // Owner cancellation must still reach Store when an earlier journal
            // record is pending. Store sequences the new obligation after it.
            let change = crate::rpc_latency::measure_admission(|| {
                store.cancel_task(&caller, &request, &policy)
            })?;
            drop(admission);
            let boundary = store.into_task_control_boundary(None);
            (change, boundary)
        };
        let durability = self.flush_task_controls(boundary).await;
        if durability.is_ok() {
            crate::rpc_latency::record_owner_ack();
        }
        // Wake the existing Stop dispatcher even if the RPC must return an
        // unknown admission outcome.
        self.publish_locked(&change.events);
        durability?;
        let mut response = change.value;
        clear_cancelled_held_reason(response.status, &mut response.held_reason);
        task_reply(response)
    }

    pub(super) async fn task_stop(
        &self,
        params: RpcParams<'_, TaskStopRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskControlResponse>> {
        task_reply(
            self.inner
                .store
                .commit_task_stop(params.decode()?, self.task_control_context(principal))
                .await?,
        )
    }

    pub(super) async fn task_resume(
        &self,
        params: RpcParams<'_, TaskResumeRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskControlResponse>> {
        let response = self
            .inner
            .store
            .commit_task_resume(params.decode()?, self.task_control_context(principal))
            .await?;
        task_reply(response)
    }

    pub(super) async fn task_move(
        &self,
        params: RpcParams<'_, TaskMoveRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskControlResponse>> {
        let response = self
            .inner
            .store
            .commit_task_move(params.decode()?, self.task_control_context(principal))
            .await?;
        task_reply(response)
    }

    fn task_control_context(&self, principal: &Principal) -> TaskControlContext {
        TaskControlContext {
            caller: principal.task_caller(),
            data_root: self.inner.data_root.clone(),
            secrets: Arc::clone(&self.inner.secrets),
            bus: self.inner.bus.clone(),
        }
    }

    pub(super) async fn task_steer(
        &self,
        params: RpcParams<'_, TaskSteerRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskTurnControlReceipt>> {
        let request = params.decode()?;
        self.refuse_unsupported_remote_turn_control(principal, &request.scope())
            .await?;
        let action = TaskTurnAction::Steer {
            text: request.text.clone(),
        };
        self.submit_task_turn_control(principal, action, TurnControl::Steer(&request))
            .await
    }

    pub(super) async fn task_interrupt(
        &self,
        params: RpcParams<'_, TaskInterruptRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskTurnControlReceipt>> {
        let request = params.decode()?;
        self.refuse_unsupported_remote_turn_control(principal, &request.scope())
            .await?;
        self.submit_task_turn_control(
            principal,
            TaskTurnAction::Interrupt,
            TurnControl::Interrupt(&request),
        )
        .await
    }

    async fn refuse_unsupported_remote_turn_control(
        &self,
        principal: &Principal,
        scope: &eliot_core::CommandScope,
    ) -> Result<()> {
        let store = self.inner.store.readers().snapshot()?;
        require_local_manager_task_on(&store, principal, &scope.task)?;
        let remote = store.task_remote_runtime(scope)?;
        if remote.is_some_and(|runtime| runtime.vendor == "github-copilot-agent-tasks") {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "GitHub Copilot cloud tasks do not support steer or interrupt; use Task stop or cancel, which will report provider cancellation as unsupported if the provider refuses it.",
            ));
        }
        Ok(())
    }

    async fn submit_task_turn_control(
        &self,
        principal: &Principal,
        action: TaskTurnAction,
        request: TurnControl<'_>,
    ) -> Result<RpcReply<TaskTurnControlReceipt>> {
        let caller = principal.task_caller();
        let policy = self.secret_policy_snapshot();
        let change = {
            let (change, boundary) = {
                let (mut store, _admission) = self.lock_after_task_controls().await?;
                let change = match request {
                    TurnControl::Steer(request) => {
                        store.admit_task_steer(&caller, request, &policy, now_ms())
                    }
                    TurnControl::Interrupt(request) => {
                        store.admit_task_interrupt(&caller, request, &policy, now_ms())
                    }
                }?;
                let boundary = store.into_task_control_boundary(None);
                (change, boundary)
            };
            self.flush_task_controls(boundary).await?;
            self.inner
                .store
                .admission()
                .await
                .ensure_task_control_durable()
                .map_err(|error| error.with_code(ErrorCode::AdmissionUnknown))?;
            self.publish_locked(&change.events);
            change
        };
        let admission = change.value;
        if change.events.is_empty() {
            return self
                .read_task_turn_control(move |_| Ok(admission))
                .await
                .and_then(task_reply)
                .map_err(|error| error.with_code(ErrorCode::AdmissionUnknown));
        }
        // Only fresh live controls dispatch here. The transport deadline belongs
        // to the sender. Replay and task.turn_control.get read the later receipt.
        if admission.receipt.state == TaskTurnControlState::Queued {
            return task_reply(admission.receipt);
        }
        // A live steer settles against its exact turn within this call, so
        // answer the admitted operation from the existing receipt path
        // instead of the admission snapshot; a lost answer stays a readback
        // through task.turn_control.get, never a second send. An interrupt
        // keeps the spawned dispatch: its outcome joins the turn's terminal
        // evidence later.
        if matches!(request, TurnControl::Steer(_)) {
            return self
                .submit_task_steer_dispatch(admission, action, &policy)
                .await;
        }
        let receipt = admission.receipt.clone();
        let router = self.clone();
        tokio::spawn(async move {
            let result = async {
                router
                    .inner
                    .store
                    .admission()
                    .await
                    .check_task_turn_dispatch(&admission)?;
                router
                    .inner
                    .plugin_host
                    .dispatch_task_turn_control(&admission, action)
                    .await
            }
            .await;
            if let Err(error) = result {
                crate::logging::record(
                    &policy,
                    "task.turn_control_unconfirmed",
                    &[
                        ("context_id", &admission.receipt.scope.task),
                        ("operation", &admission.receipt.scope.op_id),
                    ],
                    Some(&error),
                );
            }
        });
        task_reply(receipt)
    }

    async fn submit_task_steer_dispatch(
        &self,
        admission: TaskTurnAdmission,
        action: TaskTurnAction,
        policy: &eliot_core::SecretPolicy,
    ) -> Result<RpcReply<TaskTurnControlReceipt>> {
        let dispatch = async {
            self.inner
                .store
                .admission()
                .await
                .check_task_turn_dispatch(&admission)?;
            self.inner
                .plugin_host
                .dispatch_task_turn_control(&admission, action)
                .await
        }
        .await;
        if let Err(error) = dispatch {
            crate::logging::record(
                policy,
                "task.turn_control_unconfirmed",
                &[
                    ("context_id", &admission.receipt.scope.task),
                    ("operation", &admission.receipt.scope.op_id),
                ],
                Some(&error),
            );
        }
        self.read_task_turn_control(move |_| Ok(admission))
            .await
            .and_then(task_reply)
            .map_err(|error| error.with_code(ErrorCode::AdmissionUnknown))
    }

    /// Best-effort daemon interrupt after a refused stale `task.done`.
    ///
    /// The executor ignores the refusal text and keeps submitting, so the
    /// planned revision correction would wait for a turn end that never
    /// comes. The daemon ends that turn itself with the existing turn
    /// interrupt, which carries the live turn's input revision (the latest
    /// applied correction, or the start when there is none); the correction
    /// then follows the ordinary revision path. Every refusal derives the
    /// same request id for one live revision and turn, so admitting replays
    /// instead of duplicating. An already admitted interrupt is read back
    /// through the ordinary receipt path and dispatched only while its
    /// outcome is still unproven; a daemon restart between the refusal and
    /// the send resumes on the next refusal, which finds the same admission.
    pub(super) async fn interrupt_stale_task_turn(&self, credential_digest: String) {
        let policy = self.secret_policy_snapshot();
        let probe = match self
            .read_snapshot({
                let credential_digest = credential_digest.clone();
                move |store| store.stale_done_interrupt_request(&credential_digest)
            })
            .await
        {
            Ok(probe) => probe,
            Err(error) => {
                crate::logging::record(
                    &policy,
                    "task.turn_control_unconfirmed",
                    &[("context_id", &credential_digest)],
                    Some(&error),
                );
                return;
            }
        };
        let Some((request, existed)) = probe else {
            return;
        };
        // The correction can only follow on a Runtime that delivers live
        // edits; otherwise the turn is left for the ordinary stop/resume path.
        if self
            .inner
            .plugin_host
            .task_runtime_lacks_live_edits(&request.scope())
        {
            return;
        }
        if !existed {
            // The shared path admits (replaying a concurrent submit of the
            // same derived id), flushes, publishes, and spawns the dispatch
            // for a fresh admission.
            if let Err(error) = self
                .submit_task_turn_control(
                    &Principal::Owner,
                    TaskTurnAction::Interrupt,
                    TurnControl::Interrupt(&request),
                )
                .await
            {
                crate::logging::record(
                    &policy,
                    "task.turn_control_unconfirmed",
                    &[("context_id", &request.task_id)],
                    Some(&error),
                );
            }
            return;
        }
        let Some(admission) = self
            .read_snapshot({
                let (task_id, op_id) = (request.task_id.clone(), request.id.clone());
                move |store| store.task_turn_admission(&task_id, &op_id)
            })
            .await
            .unwrap_or(None)
        else {
            return;
        };
        // The ordinary receipt path resolves an ended turn (applied when
        // interrupted, refused when it ended on its own) as well as a
        // journaled send; only a still-unknown outcome is dispatched, and
        // the native journal refuses a second interrupt for the same turn.
        let receipt = self
            .read_task_turn_control({
                let admission = admission.clone();
                move |_| Ok(admission)
            })
            .await;
        match receipt {
            Ok(receipt) if receipt.state != TaskTurnControlState::Unknown => {}
            Ok(_) => {
                if let Err(error) = self.dispatch_stale_interrupt(&admission).await {
                    crate::logging::record(
                        &policy,
                        "task.turn_control_unconfirmed",
                        &[
                            ("context_id", &admission.receipt.scope.task),
                            ("operation", &admission.receipt.scope.op_id),
                        ],
                        Some(&error),
                    );
                }
            }
            Err(error) => {
                crate::logging::record(
                    &policy,
                    "task.turn_control_unconfirmed",
                    &[
                        ("context_id", &admission.receipt.scope.task),
                        ("operation", &admission.receipt.scope.op_id),
                    ],
                    Some(&error),
                );
            }
        }
    }

    async fn dispatch_stale_interrupt(
        &self,
        admission: &eliot_store::TaskTurnAdmission,
    ) -> Result<()> {
        self.inner
            .store
            .admission()
            .await
            .check_task_turn_dispatch(admission)?;
        self.inner
            .plugin_host
            .dispatch_task_turn_control(admission, TaskTurnAction::Interrupt)
            .await
    }

    pub(super) async fn task_turn_control_get(
        &self,
        params: RpcParams<'_, TaskTurnControlGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskTurnControlReceipt>> {
        let request = params.decode()?;
        request.validate()?;
        let (router, principal, params) =
            (self.clone(), principal.clone(), params.as_value().clone());
        self.read_task_turn_control(move |store| {
            router.reauthorize_task_read_on(
                store,
                &principal,
                "task.turn_control.get",
                &params,
                &request.task_id,
            )?;
            let admission = store
                .task_turn_admission(&request.task_id, &request.op_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "Task turn control operation was not admitted",
                    )
                })?;
            store.ensure_task_control_receipt_durable(&request.op_id)?;
            Ok(admission)
        })
        .await
        .and_then(task_reply)
    }

    async fn read_task_turn_control(
        &self,
        resolve: impl FnOnce(&Store) -> Result<TaskTurnAdmission> + Clone + Send + 'static,
    ) -> Result<TaskTurnControlReceipt> {
        let initial = resolve.clone();
        let (admission, committed) = self
            .read_snapshot(move |store| {
                let admission = initial(store)?;
                let receipt = store.task_turn_control_receipt(&admission, None)?;
                Ok((admission, receipt))
            })
            .await?;
        if committed.state != TaskTurnControlState::Unknown {
            return Ok(committed);
        }
        let pending = self
            .inner
            .plugin_host
            .read_task_turn_journal(&admission)
            .await?;
        // Intake can move the receipt to Store while reading the journal.
        // Resolve authority and the exact operation again in the new snapshot.
        // An Unsupported notice is an input to the Store decision, not the
        // outcome: intake queues the Owner correction when the scope is still
        // current. Apply the same currency rule here so a pre-intake notice
        // never poses as final; a re-steer with a new ID would otherwise
        // deliver the text twice.
        self.read_snapshot(move |store| {
            let admission = resolve(store)?;
            let mut pending = pending;
            if pending.as_ref().is_some_and(|receipt| {
                receipt.state == TaskTurnControlState::Unsupported
                    && admission
                        .interrupt_turn(&admission.runtime, admission.receipt.scope.rev)
                        .is_none()
            }) {
                match store.check_task_turn_dispatch(&admission) {
                    Ok(()) => {
                        if let Some(receipt) = pending.as_mut() {
                            receipt.state = TaskTurnControlState::Queued;
                        }
                    }
                    Err(error)
                        if matches!(
                            error.code,
                            ErrorCode::StaleRevision
                                | ErrorCode::StaleGeneration
                                | ErrorCode::StaleTurn
                        ) =>
                    {
                        // The scope is no longer current, so intake will not
                        // queue the correction either: leave Unsupported.
                    }
                    Err(error) => return Err(error),
                }
            }
            store.task_turn_control_receipt(&admission, pending)
        })
        .await
    }

    pub(super) async fn task_infra_fixed(
        &self,
        params: RpcParams<'_, TaskInfraFixedRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let request = params.decode()?;
        let policy = self.secret_policy_snapshot();
        let (change, boundary) = {
            let (mut store, admission) = self.lock_after_task_controls().await?;
            let change = store.mark_task_infra_fixed(
                &principal_name(principal),
                &request,
                &policy,
                now_ms(),
            )?;
            drop(admission);
            let boundary = store.into_task_control_boundary(None);
            (change, boundary)
        };
        self.flush_task_controls(boundary).await?;
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    pub(super) async fn task_verdict(
        &self,
        params: RpcParams<'_, eliot_core::api::TaskVerdictRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskMutationResponse>> {
        let Principal::Attempt(scope, credential_digest) = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task verdict requires an Attempt",
            ));
        };
        let request = params.decode()?;
        if self
            .secret_policy_snapshot()
            .contains_payload_secret(params.as_value())
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task verdict contains a credential",
            ));
        }
        let (change, boundary) = {
            let (mut store, admission) = self.lock_after_task_controls().await?;
            let change = crate::rpc_latency::measure_admission(|| {
                store.submit_task_verdict(scope, credential_digest, &request, now_ms())
            })?;
            drop(admission);
            let boundary = store.into_task_control_boundary(None);
            (change, boundary)
        };
        self.flush_task_controls(boundary).await?;
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    pub(super) async fn task_list(
        &self,
        params: RpcParams<'_, TaskListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskListResponse>> {
        let request = params.decode()?;
        let policy = self.secret_policy_snapshot();
        let (router, principal, params) =
            (self.clone(), principal.clone(), params.as_value().clone());
        self.read_snapshot(move |store| {
            let mut page = if let Some(grant) =
                router.reauthorize_remote_on(store, &principal, "task.list", &params)?
            {
                store.list_tasks_scoped(&request, &policy, Some(&grant.projects))?
            } else if matches!(principal, Principal::Agent { .. }) {
                let project = store.require_project_manager_task_project(
                    &principal_name(&principal),
                    request.project_id.as_deref(),
                )?;
                store.list_tasks_scoped(&request, &policy, Some(&[project]))?
            } else {
                store.list_tasks(&request, &policy)?
            };
            for task in &mut page.tasks {
                clear_cancelled_held_reason(task.status, &mut task.held_reason);
            }
            task_reply(page)
        })
        .await
    }

    pub(super) async fn lock_after_task_controls(
        &self,
    ) -> Result<(
        crate::rpc_latency::StoreAdmission<'_>,
        tokio::sync::MutexGuard<'_, ()>,
    )> {
        self.inner
            .store
            .lock_after_task_controls(&self.inner.data_root, &self.inner.secrets)
            .await
    }

    pub(super) async fn flush_task_controls(&self, boundary: Result<Option<i64>>) -> Result<()> {
        self.inner
            .store
            .flush_task_controls(boundary, &self.inner.data_root, &self.inner.secrets, None)
            .await
    }

    pub(super) async fn task_get(
        &self,
        params: RpcParams<'_, TaskGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskGetResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        if matches!(principal, Principal::Attempt(..)) != (request.section == "report") {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only assigned reviewers can read child reports; Attempts cannot read other sections",
            ));
        }
        if task_plan_section(&request.section).is_some()
            && matches!(
                principal,
                Principal::RemoteAccess(..) | Principal::Agent { .. }
            )
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task plan receipts require the Owner",
            ));
        }
        let is_detail = request.section == "detail";
        let (router, principal, params) =
            (self.clone(), principal.clone(), params.as_value().clone());
        let project = move |store: &Store| {
            if let Principal::Attempt(scope, digest) = &principal {
                if store.task_credential_scope(digest)? != *scope {
                    return Err(Error::new(
                        ErrorCode::StaleSubject,
                        "Reviewer assignment changed",
                    ));
                }
                let (task, artifact) = store.task_review_child_report(scope, &request)?;
                if policy.contains_native_secret(&artifact) {
                    return Err(Error::new(
                        ErrorCode::SecretInPayload,
                        "The frozen review payload contains a credential",
                    ));
                }
                return crate::work_truth::task_record_reads::task_section_page(
                    task, None, None, &artifact, &request,
                );
            }
            router.reauthorize_task_read_on(
                store,
                &principal,
                "task.get",
                &params,
                &request.task_id,
            )?;
            let (task, definition) = store.task_definition(&request.task_id)?;
            let (attempt, claim_blocker) = store.task_execution_projection(&request.task_id)?;
            let section_value = if let Some(section) = task_plan_section(&request.section) {
                Some(store.task_plan_receipts(&request.task_id, section)?)
            } else if request.section == "result" {
                Some(json!(store.task_result(&request.task_id)?))
            } else if is_detail {
                store.task_checkpoint_reason(&task)?.map(Value::String)
            } else {
                None
            };
            let detail = if is_detail {
                let mut stop = store.task_current_stop(&request.task_id)?;
                if let Some(reason) = stop.as_mut().and_then(|stop| stop.reason.as_mut()) {
                    *reason = policy.redact_bounded(reason, 4096);
                }
                let gate = if matches!(task.status, TaskStatus::Done | TaskStatus::Cancelled) {
                    None
                } else {
                    store
                        .task_gate(&TaskGateGetRequest {
                            task_id: request.task_id.clone(),
                            workspace_id: None,
                        })?
                        .gate
                };
                Some(eliot_core::api::TaskDetailState {
                    class: definition.class,
                    stop,
                    usage: store.task_attempt_usage(&request.task_id)?,
                    history: store.task_attempt_history(&request.task_id)?,
                    gate,
                    wait: store.task_current_wait(&request.task_id, now_ms())?,
                    decisions: store.task_decisions(&request.task_id, now_ms())?,
                    edit_goal: (definition.goal.len() <= 12 * 1024
                        && !policy.contains_native_secret(&definition.goal))
                    .then(|| definition.goal.clone()),
                })
            } else {
                None
            };
            let mut task = task;
            clear_cancelled_held_reason(task.status, &mut task.held_reason);
            if is_detail {
                task.set_title(&definition.goal, &policy);
            }
            let history = if is_detail || request.section == "task.md" {
                store.task_request_history(&task.task_id, task.rev)?
            } else {
                None
            };
            let mut response = crate::work_truth::task_record_reads::read_task_definition_section(
                task,
                (&definition, history.as_ref()),
                attempt,
                claim_blocker,
                section_value,
                &request,
                &policy,
            )?;
            response.detail = detail;
            Ok(response)
        };
        task_reply(if is_detail {
            self.read_routed_task(project).await?
        } else {
            self.read_snapshot(project).await?
        })
    }

    pub(super) async fn task_manager_start(
        &self,
        params: RpcParams<'_, TaskManagerStartRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskManagerStartResponse>> {
        let request = params.decode()?;
        let response = self.admit_task_manager(principal, &request).await?;
        task_reply(response)
    }

    pub(super) async fn task_plan(
        &self,
        params: RpcParams<'_, TaskPlanRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TaskPlanResponse>> {
        let Principal::Attempt(scope, credential_digest) = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task plan submission requires an Attempt",
            ));
        };
        let request = params.decode()?;
        let policy = self.secret_policy_snapshot();

        let change = self
            .inner
            .store
            .submit_task_plan(scope, credential_digest, &request, &policy)
            .await?;
        self.publish_locked(&change.events);
        task_reply(change.value)
    }

    /// Returns false only when Store has scheduled another observation.
    pub(super) async fn drive_task_result(
        &self,
        task_id: &str,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<bool> {
        let (scan_writer, remote, superseded, submission, work, retry) = {
            let mut store = self.inner.store.admission().await;
            store.ensure_task_control_durable()?;
            store.supersede_stale_task_checks(task_id, now_ms())?;
            (
                store.retained_local_scan_writer(task_id)?,
                store.pending_remote_task_import(task_id, now_ms())?,
                store.superseded_check_writer(task_id)?,
                store.next_task_done_submission(task_id, now_ms())?,
                store.task_check_work(task_id)?,
                store.local_secret_scan_retry(task_id)?,
            )
        };
        if scan_writer.is_some() {
            let _active = self.scan_lane(task_id).lock_owned().await;
            let Some(writer) = self
                .inner
                .store
                .admission()
                .await
                .retained_local_scan_writer(task_id)?
            else {
                return Ok(true);
            };
            // A restored image can predate the arming write. In that
            // case the old unarmed bit is not absence proof.
            let mut receipt = writer.receipt.clone();
            receipt.armed |= writer.restored_unknown;
            let stopped = self.check_writer_stopped(&receipt, None).await;
            if !matches!(stopped, Ok(true)) {
                self.inner
                    .store
                    .set_check_custody_wait(&writer.id, true)
                    .await?;
                stopped?;
                return Err(Error::new(
                    ErrorCode::CustodyUnproven,
                    "Scanner process custody is unresolved",
                ));
            }
            let events = self
                .inner
                .store
                .settle_interrupted_local_scan(&writer)
                .await?;
            self.publish_locked(&events);
        } else if let Some(binding) = remote {
            let outcome = self.import_remote_task_result(&binding, shutdown).await;
            let error = match outcome {
                Ok(Some(SecretScanOutcome::Finding)) => None,
                Ok(Some(SecretScanOutcome::Unavailable)) => Some(ErrorCode::Unavailable),
                Err(error) => Some(error.code),
                Ok(_) => return Ok(true),
            };

            let events = self
                .inner
                .store
                .defer_remote_task_import(&binding, error)
                .await?;
            self.publish_locked(&events);
        } else if let Some(run) = superseded {
            if self.recover_frozen_check(&run).await?.is_none() {
                return Err(Error::new(
                    ErrorCode::CustodyUnproven,
                    "Superseded CheckRun custody is unresolved",
                ));
            }
        } else if let Some(submission) = submission {
            let observation = match self.observe_task_done(&submission).await {
                Ok(observation) => observation,
                Err(error) if error.code.is_transient() => {
                    self.defer_task_submission(task_id, submission.seq, &error)
                        .await?;
                    return Ok(false);
                }
                Err(error) => TaskDoneObservation::Rejected {
                    detail: self.safe_task_check_error(&error),
                    code: error.code,
                },
            };

            let events = self
                .inner
                .store
                .record_task_done_observation(&submission, observation)
                .await?;
            self.publish_locked(&events);
        } else if let Some(work) = work {
            self.drive_task_check(task_id, work, shutdown).await?;
        } else if let Some(retry) = retry {
            self.drive_local_secret_scan_retry(retry, shutdown).await?;
        }
        Ok(true)
    }

    pub(super) async fn defer_task_submission(
        &self,
        task: &str,
        seq: i64,
        error: &Error,
    ) -> Result<()> {
        let detail = format!("{}: {}", error.code, self.safe_task_check_error(error));
        self.inner.store.defer_task_done(task, seq, &detail).await
    }

    async fn drive_local_secret_scan_retry(
        &self,
        retry: LocalSecretScanRetry,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        let TaskResult::Change {
            scope,
            base,
            tree,
            commit,
            ..
        } = &retry.result
        else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Scanner retry has no frozen change",
            ));
        };
        let lane = self
            .inner
            .workspaces
            .check_lock(&retry.input.repo_common_dir);
        let _scan = lane.lock().await;
        let _active = self.scan_lane(&scope.task).lock_owned().await;
        if *shutdown.borrow()
            || !self
                .inner
                .store
                .admission()
                .await
                .local_secret_scan_retry(&scope.task)?
                .is_some_and(|current| current == retry)
        {
            return Ok(());
        }
        let prepared = match crate::git_integration::prepare_secret_scan_bound(
            &retry.input.worktree_path,
            Some(&retry.input.repo_common_dir),
            base,
            tree,
            commit,
        )
        .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                let detail = self.safe_task_check_error(&error);
                let detail = eliot_core::api::truncate_bytes(&detail, 512).0;
                let events = self
                    .inner
                    .store
                    .settle_local_secret_scan_retry(
                        &retry,
                        None,
                        SecretScanOutcome::Unavailable,
                        Some((error.code.as_str(), &detail)),
                    )
                    .await?;
                self.publish_locked(&events);
                return Ok(());
            }
        };
        let now = now_ms();
        let receipt = crate::git_integration::PreparedSecretScan::receipt(now)?;
        if *shutdown.borrow()
            || !self
                .inner
                .store
                .begin_local_secret_scan_retry(&retry, &prepared.key, &receipt, now)
                .await?
        {
            return Ok(());
        }
        let lease = self.check_process_lease(prepared.check_owner(
            eliot_store::ScanLaunch::Retry(Box::new(retry.clone())),
            receipt,
        ));
        let (cancel, cancellation) = tokio::sync::watch::channel(*shutdown.borrow());
        let execution =
            prepared.run_with_custody(self.secret_policy_snapshot(), cancellation, Some(lease));
        tokio::pin!(execution);
        let outcome = tokio::select! {
            outcome = &mut execution => outcome,
            () = self.watch_check_authority(shutdown, |store| {
                store.local_scan_retry_is_current(&retry, &prepared.key)
            }) => {
                cancel.send_replace(true);
                // The process owner still drains; cancellation alone is
                // never proof the scanner stopped.
                execution.await
            }
        };
        let Some(mut outcome) = outcome else {
            return Err(Error::new(
                ErrorCode::CustodyUnproven,
                "The secret scanner did not confirm process exit; retry remains held",
            ));
        };
        let diagnostic = if outcome == SecretScanOutcome::Passed
            && crate::git_integration::secret_scan_repository(
                &retry.input.worktree_path,
                Some(&retry.input.repo_common_dir),
            )
            .await
            .is_err()
        {
            outcome = SecretScanOutcome::Unavailable;
            Some((
                "identity_changed",
                "The live secret scan Workspace or its repository changed",
            ))
        } else {
            None
        };
        let events = {
            // A matching Stop can commit before its journal ACK. Drain the
            // existing control fence before recording the observed exit.
            let (mut store, _admission) = self.lock_after_task_controls().await?;
            store.settle_local_secret_scan_retry(
                &retry,
                Some(&prepared.key),
                outcome,
                diagnostic,
                now_ms(),
            )?
        };
        self.publish_locked(&events);
        Ok(())
    }

    async fn import_remote_task_result(
        &self,
        binding: &TaskRemoteImportBinding,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<Option<SecretScanOutcome>> {
        let runtime = &binding.runtime;
        let scope = &runtime.scope;
        let (intent, definition, input, registration, frozen_check_inputs) = {
            let store = self.inner.store.readers().snapshot()?;
            let intent = store.task_runtime_intent(scope)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::ScopeMismatch,
                    "Remote result Attempt intent is unavailable",
                )
            })?;
            let (_, definition) = store.task_definition(&scope.task)?;
            if definition.kind != TaskKind::Change {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Cloud Agent result requires a change Task",
                ));
            }
            let (input, _) = store.task_submission_workspace(scope)?;
            let frozen_check_inputs = store.task_launch_check_inputs(&scope.task)?;
            let registration = store
                .get_project_registration("owner", &intent.project_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unavailable,
                        "Cloud result Project registration is unavailable",
                    )
                })?;
            (intent, definition, input, registration, frozen_check_inputs)
        };
        if intent.intent_kind != eliot_store::TaskIntentKind::Start
            || input.project != registration.id
            || eliot_core::workspace_path_key(&input.repo_path)
                != eliot_core::workspace_path_key(&registration.checkout)
            || eliot_core::workspace_path_key(&input.repo_common_dir)
                != eliot_core::workspace_path_key(&registration.repo_common_dir)
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Remote result no longer matches its registered Project",
            ));
        }
        let cli = registration
            .git
            .as_ref()
            .and_then(|git| git.publication.as_ref())
            .and_then(|publication| publication.github_cli.as_ref())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Cloud result requires an approved GitHub repository binding",
                )
            })?;
        let repository_id = registration
            .git
            .as_ref()
            .and_then(|git| git.publication.as_ref())
            .and_then(|publication| publication.hardened.as_ref())
            .map(|policy| policy.repository_id);
        let expected_repository =
            format!("{}/{}", runtime.repository_owner, runtime.repository_name);
        if cli.repository != expected_repository || repository_id != Some(runtime.repository_id) {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Provider repository differs from the registered Project",
            ));
        }
        crate::project_registration::verify_project_registration(
            &self.inner.data_root,
            &registration,
        )
        .await?;
        if !self
            .inner
            .workspaces
            .cloud_task_result_is_pinned(scope, &input, &binding.oid)
            .await?
        {
            crate::git_actions::task_publication::fetch_cloud_result_branch(
                &self.inner.data_root,
                &registration,
                &binding.branch,
                &binding.oid,
                shutdown.clone(),
            )
            .await?;
        }
        let pinned = self
            .inner
            .workspaces
            .pin_cloud_task_result(scope, &input, &binding.oid)
            .await?;
        let mut verification_rejection = None;
        if !pinned.rework_complete {
            verification_rejection =
                Some("Cloud result does not include the required publication base.".to_owned());
        } else if pinned.paths.is_empty() {
            verification_rejection = Some("Cloud result contains no committed changes.".to_owned());
        }
        let project = crate::config::load_project_registration_config(&self.inner.data_root)?
            .into_iter()
            .find(|project| project.id == registration.id)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "The Task project is no longer configured",
                )
            })?;
        if verification_rejection.is_none() {
            verification_rejection = self
                .newer_main_result_rejection(
                    std::path::Path::new(&input.repo_path),
                    &input.base_oid,
                    &pinned.commit,
                )
                .await?;
        }
        if verification_rejection.is_none() {
            verification_rejection = super::task_scope::task_result_finding(
                &pinned.paths,
                &definition.scope,
                project.policy.as_ref(),
                frozen_check_inputs.as_deref(),
            )
            .map(|finding| self.secret_policy_snapshot().redact_text(&finding));
        }
        let scan_key = match self
            .read_task_secret_scan(
                scope,
                &input,
                &pinned.tree,
                &pinned.commit,
                shutdown.clone(),
            )
            .await?
        {
            Some(TaskSecretScan::Passed(key)) => key,
            Some(TaskSecretScan::Finding) => return Ok(Some(SecretScanOutcome::Finding)),
            Some(TaskSecretScan::Unavailable(_)) => {
                return Ok(Some(SecretScanOutcome::Unavailable));
            }
            None => return Ok(None),
        };
        let change = self
            .inner
            .store
            .record_remote_task_result(
                binding,
                &input.base_oid,
                &pinned.tree,
                &pinned.commit,
                &crate::git_monitor::clean_task_turn_fingerprint(&pinned.tree),
                verification_rejection.as_deref(),
                &scan_key,
            )
            .await?;
        self.publish_locked(&change.events);
        Ok(None)
    }

    /// Shared frozen-base admission rule for Task results: an ordinary result
    /// must not carry main commits newer than its frozen base. Local
    /// submission inspects the executor worktree; cloud import inspects the
    /// Project repository holding the pinned commit.
    async fn newer_main_result_rejection(
        &self,
        root: &std::path::Path,
        base_oid: &str,
        commit: &str,
    ) -> Result<Option<String>> {
        let Some(newer) = self
            .inner
            .workspaces
            .task_result_newer_main_commits(root, base_oid, commit)
            .await?
        else {
            return Ok(None);
        };
        // Reserve room for the event envelope, including cloud result metadata.
        let commits = if let Some(history) = &newer.history
            && history.len() <= eliot_core::limits::MAX_EVENT_BYTES * 3 / 4
        {
            history.lines().collect::<Vec<_>>().join(", ")
        } else if let Some(history) = &newer.history
            && let Ok(oid) =
                crate::work_truth::retain_main_history(&self.inner.data_root, history).await
        {
            format!(
                "{} ({} total, full OID list in work-truth.git blob {oid}, read from the daemon data directory with `git --git-dir=work-truth.git cat-file blob {oid}`)",
                history.lines().take(3).collect::<Vec<_>>().join(", "),
                history.lines().count(),
            )
        } else {
            format!("{} (full list unavailable)", newer.tips.join(", "))
        };
        Ok(Some(format!(
            "Task result includes newer main commits after its frozen base {base_oid}. \
             Extra commits: {commits}. Reapply only the Task changes onto the frozen base before submitting done."
        )))
    }

    async fn observe_task_done(
        &self,
        submission: &TaskDoneSubmission,
    ) -> Result<TaskDoneObservation> {
        let scope = &submission.scope;
        let (definition, input, registration, rework, frozen_check_inputs) = {
            let store = self.inner.store.readers().snapshot()?;
            let (_, definition) = store.task_definition(&scope.task)?;
            if definition.kind == TaskKind::Report {
                return Ok(
                    if submission
                        .request
                        .text
                        .as_deref()
                        .is_some_and(has_report_content)
                    {
                        TaskDoneObservation::Report
                    } else {
                        TaskDoneObservation::MissingReport
                    },
                );
            }
            let (input, rework) = store.task_submission_workspace(scope)?;
            let frozen_check_inputs = store.task_launch_check_inputs(&scope.task)?;
            let registration = store
                .get_project_registration("owner", &definition.project_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Unavailable,
                        "The Task project registration is unavailable",
                    )
                })?;
            (definition, input, registration, rework, frozen_check_inputs)
        };
        crate::project_registration::verify_project_registration(
            &self.inner.data_root,
            &registration,
        )
        .await?;
        // A worktree dirtied after the acceptance returns the submission to
        // its executor with the reason instead of parking the Task for the
        // owner: dirt is the only Conflict this inspection produces.
        let workspace = match self
            .inner
            .workspaces
            .inspect_task_workspace_result(
                scope,
                eliot_core::AttemptRole::Executor,
                &input,
                true,
                rework.as_ref(),
            )
            .await
        {
            Err(error) if error.code == ErrorCode::Conflict => {
                return Ok(TaskDoneObservation::MissingChange(
                    self.secret_policy_snapshot().redact_text(&error.message),
                ));
            }
            workspace => workspace?,
        };
        // Submit-time admission skips this refusal during a transient Git
        // outage (the failure is unknown, not a proved clean tree), so the
        // authoritative observation must repeat it once Git answers again.
        // Otherwise uncommitted tracked edits would be silently dropped from
        // the frozen result. MissingChange keeps the executor turn with a
        // visible task.result_rejected, matching the submit-time invalid.
        if workspace.tracked_dirty {
            return Ok(TaskDoneObservation::MissingChange(
                "Commit the changes in this worktree and submit task.done again.".to_owned(),
            ));
        }
        if !workspace.rework_complete {
            return Ok(TaskDoneObservation::MissingChange(format!(
                "The Task has no corrected commit on the required publication base {}. Resolve the rejected integration before submitting done.",
                input.base_oid,
            )));
        }
        if !submission.request.no_change && workspace.paths.is_empty() {
            return Ok(TaskDoneObservation::MissingChange(
                "No committed diff against the Workspace base.".to_owned(),
            ));
        }
        let newer_main = self
            .newer_main_result_rejection(
                std::path::Path::new(&input.worktree_path),
                &input.base_oid,
                &workspace.commit,
            )
            .await?;
        let project = crate::config::load_project_registration_config(&self.inner.data_root)?
            .into_iter()
            .find(|project| project.id == registration.id)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "The Task project is no longer configured",
                )
            })?;
        let verification_rejection = newer_main
            .or_else(|| {
                super::task_scope::task_result_finding(
                    &workspace.paths,
                    &definition.scope,
                    project.policy.as_ref(),
                    frozen_check_inputs.as_deref(),
                )
            })
            .map(|finding| self.secret_policy_snapshot().redact_text(&finding))
            .or_else(|| {
                (submission.request.no_change && workspace.commit != input.base_oid).then(|| {
                    "No-change review requires the Workspace at its frozen base commit.".to_owned()
                })
            });
        Ok(TaskDoneObservation::Change {
            base: input.base_oid,
            detector_fingerprint: crate::git_monitor::clean_task_turn_fingerprint(&workspace.tree),
            tree: workspace.tree,
            commit: workspace.commit,
            verification_rejection,
        })
    }

    async fn drive_task_check(
        &self,
        task_id: &str,
        mut work: TaskCheckWork,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        // Resolve retained custody before opening the workspace or waiting
        // for the scanner. Only passing evidence requires a clean scan.
        let recovered = match &work.step {
            TaskCheckStep::Run(run) if run.running => {
                let outcome = self.recover_frozen_check(run).await?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::CustodyUnproven,
                        "Task CheckRun custody is unresolved",
                    )
                })?;
                Some((run, outcome))
            }
            _ => None,
        };
        if matches!(
            work.step,
            TaskCheckStep::Rejected(_) | TaskCheckStep::Missing(_)
        ) || recovered
            .as_ref()
            .is_some_and(|(_, outcome)| !matches!(outcome, TaskCheckOutcome::Passed { .. }))
        {
            let events = self
                .inner
                .store
                .settle_task_check(task_id, recovered, None)
                .await?;
            self.publish_locked(&events);
            return Ok(());
        }
        let (input, base, tree, commit, scan) = match &work.result {
            TaskResult::Change {
                scope,
                base,
                tree,
                commit,
                ..
            } => {
                let input = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.task_result_workspace(scope))?;
                if input.base_oid != *base {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "Task scan Workspace base changed",
                    ));
                }
                let Some(scan) = self
                    .ensure_task_secret_scan(scope, &input, tree, commit, shutdown.clone())
                    .await?
                else {
                    return Ok(());
                };
                (input, base, tree, commit, Some(scan))
            }
            TaskResult::NoChange {
                scope,
                base_oid,
                tree,
                ..
            } => {
                let input = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.task_result_workspace(scope))?;
                if input.base_oid != *base_oid {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "No-change check Workspace base changed",
                    ));
                }
                (input, base_oid, tree, base_oid, None)
            }
            TaskResult::Report { .. } => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "A report has no CheckRun",
                ));
            }
        };
        let recovered = recovered.map(|(_, outcome)| outcome);
        let completed = match (&mut work.step, recovered) {
            (TaskCheckStep::Run(run), Some(outcome)) => Some((&*run, outcome)),
            (TaskCheckStep::Run(run), None) => {
                let Some(outcome) = self
                    .execute_frozen_check(
                        CheckPhase::Initial(task_id),
                        run,
                        FrozenCheckInput {
                            checkout: &input.worktree_path,
                            common_dir: &input.repo_common_dir,
                            base,
                            tree,
                            commit,
                        },
                        shutdown,
                    )
                    .await?
                else {
                    return if run.running {
                        Err(Error::new(
                            ErrorCode::CustodyUnproven,
                            "Task CheckRun custody is unresolved",
                        ))
                    } else {
                        Ok(())
                    };
                };
                Some((&*run, outcome))
            }
            _ => None,
        };

        let events = self
            .inner
            .store
            .settle_task_check(task_id, completed, scan.as_ref())
            .await?;
        self.publish_locked(&events);
        Ok(())
    }
    fn safe_task_check_error(&self, error: &Error) -> String {
        let detail = self.secret_policy_snapshot().redact_text(&error.message);
        eliot_core::api::truncate_bytes(&detail, 4096).0.to_owned()
    }

    pub(super) async fn binding_list(
        &self,
        params: RpcParams<'_, eliot_core::api::BindingListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::BindingListResponse>> {
        let request: BindingListRequest = params.decode()?;
        request.validate()?;
        let principal = principal.clone();
        let response = self
            .read_snapshot(move |store| {
                hierarchy::authorize_retained_work_read(
                    store,
                    &principal,
                    &request.agent,
                    request.generation,
                )?;
                let page = store.task_record_list(&request)?;
                Ok(BindingListResponse {
                    agent: request.agent.clone(),
                    generation: request.generation,
                    revision: page.revision,
                    tasks: page.tasks,
                    next_cursor: page.next_cursor,
                })
            })
            .await?;
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "binding.list response encoding failed"))
    }

    pub(super) async fn binding_get(
        &self,
        params: RpcParams<'_, eliot_core::api::BindingGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::BindingGetResponse>> {
        let request: BindingGetRequest = params.decode()?;
        request.validate()?;
        let offset = request.offset.unwrap_or(0);
        let binding = || {
            let principal = principal.clone();
            let request = request.clone();
            self.read_snapshot(move |store| {
                hierarchy::authorize_retained_work_read(
                    store,
                    &principal,
                    &request.agent,
                    request.generation,
                )?;
                store.task_record_binding(&request.agent, request.generation, &request.task_command)
            })
        };
        let (task_ref, store_revision) = binding()
            .await?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "task record not found"))?;
        let policy = SecretPolicy::new(self.daemon_secrets());
        let (text, next_offset, revision, content_digest) =
            crate::work_truth::task_record_reads::read_task_record_section(
                &self.inner.data_root,
                &task_ref,
                &request,
                &policy,
            )
            .await?;
        if binding()
            .await?
            .is_none_or(|(r, version)| r != task_ref || version != store_revision)
        {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "task record binding changed during read",
            ));
        }
        let response = BindingGetResponse {
            agent: request.agent,
            generation: request.generation,
            task_command: request.task_command,
            section: request.section,
            revision,
            content_digest,
            offset,
            text,
            next_offset,
        };
        RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "binding.get response encoding failed"))
    }
}

fn has_report_content(text: &str) -> bool {
    // Titles, link labels, and paths can point to the report. The body is
    // checked here only for presence. Criteria are checked on the saved result.
    static REFERENCE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)^(?:[a-z][a-z0-9+.-]*://\S+|(?:\.{1,2}[/\\]|[/\\]|[a-z]:[/\\]).+|[^\s]+\.[a-z][a-z0-9]{0,9})$",
        )
        .expect("whole report reference pattern is valid")
    });
    let mut body = String::new();
    let mut reference_depth = 0;
    for event in Parser::new(text) {
        match event {
            Event::Start(Tag::Heading { .. } | Tag::Link { .. } | Tag::Image { .. }) => {
                if reference_depth == 0 {
                    body.push(' ');
                }
                reference_depth += 1;
            }
            Event::End(TagEnd::Heading(_) | TagEnd::Link | TagEnd::Image) => reference_depth -= 1,
            Event::Text(text) if reference_depth == 0 => body.push_str(&text),
            Event::Code(text) if reference_depth == 0 => {
                if REFERENCE.is_match(text.trim()) {
                    body.push(' ');
                } else {
                    body.push_str(&text);
                }
            }
            Event::SoftBreak
            | Event::HardBreak
            | Event::End(TagEnd::Paragraph | TagEnd::Item | TagEnd::CodeBlock)
                if reference_depth == 0 =>
            {
                body.push(' ');
            }
            _ => {}
        }
    }
    body.split_whitespace().any(|word| {
        let word = word.trim_matches([
            '#', '*', '-', '_', '~', '>', '<', '.', ',', ':', ';', '!', '?', '(', ')', '[', ']',
            '"', '\'',
        ]);
        !word.is_empty() && !REFERENCE.is_match(word)
    })
}

fn require_local_manager_task_on(
    store: &impl crate::rpc_latency::StoreChecks,
    principal: &Principal,
    task: &str,
) -> Result<()> {
    if matches!(principal, Principal::Agent { .. }) {
        store.require_project_manager_task(&principal_name(principal), task)?;
    }
    Ok(())
}

fn task_reply<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task response encoding failed"))
}

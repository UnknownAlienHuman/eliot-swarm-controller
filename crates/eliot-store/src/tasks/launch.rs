use super::*;

pub(crate) const LAUNCH_TASK_CREATE_METHOD: &str = "task.create_from_launch";
pub const BOUND_LAUNCH_TASK_CREATE_METHOD: &str = "task.create_from_bound_launch";

/// Immutable launch authority. Task edits replace the definition and can replace
/// a planned Start, but the original Task admission owns this binding.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskLaunchBinding {
    pub checkout: String,
    pub repo_common_dir: String,
    pub route: Option<core::AcceptedRouteBinding>,
    pub base_oid: Option<String>,
    pub branch: Option<String>,
}

impl TaskLaunchBinding {
    fn validate(&self) -> Result<()> {
        if !std::path::Path::new(&self.checkout).is_absolute()
            || !std::path::Path::new(&self.repo_common_dir).is_absolute()
            || self
                .base_oid
                .as_deref()
                .is_some_and(|oid| !core::api::is_git_oid(oid))
            || self
                .branch
                .as_ref()
                .is_some_and(|branch| branch.trim().is_empty())
        {
            return Err(control_error("invalid Task launch binding"));
        }
        Ok(())
    }

    pub fn matches_project(&self, project: &core::api::ProjectRegistrationView) -> bool {
        core::workspace_path_key(&self.checkout) == core::workspace_path_key(&project.checkout)
            && core::workspace_path_key(&self.repo_common_dir)
                == core::workspace_path_key(&project.repo_common_dir)
    }

    pub(crate) fn matches_route(&self, route: &core::AcceptedRouteBinding) -> Result<bool> {
        self.route
            .as_ref()
            .map_or(Ok(true), |bound| Ok(bound.scope()? == route.scope()?))
    }

    pub fn matches_workspace(
        &self,
        input: &core::WorkspacePreparationInput,
        comparison_base: &str,
    ) -> bool {
        core::workspace_path_key(&self.checkout) == core::workspace_path_key(&input.repo_path)
            && core::workspace_path_key(&self.repo_common_dir)
                == core::workspace_path_key(&input.repo_common_dir)
            && self
                .base_oid
                .as_deref()
                .is_none_or(|oid| oid == comparison_base)
            && self
                .branch
                .as_deref()
                .is_none_or(|branch| branch == input.requested_branch)
    }
}

/// Optional frozen Project-policy check admitted with a managed launch Task.
/// Kept inside the launch payload and receipt; a previous control reader can
/// decode the frame, but rollback preflight must reject replay without it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct TaskLaunchCheckBinding {
    pub check_id: String,
    pub command: eliot_core::api::ProjectPolicyCheck,
    pub check_inputs: Vec<String>,
}

impl TaskLaunchCheckBinding {
    pub(crate) fn validate_snapshot(&self) -> Result<()> {
        if self.check_id.trim().is_empty()
            || self.command.argv.is_empty()
            || self.command.argv[0].trim().is_empty()
            || self
                .command
                .deadline_ms
                .is_none_or(|deadline| deadline <= 0)
            || self.command.at_turn_end.is_some()
            || self.check_inputs.len() > core::api::MAX_GOAL_SCOPE_GLOBS
            || self
                .check_inputs
                .iter()
                .any(|glob| core::api::normalize_claim_glob(glob).is_err())
        {
            return Err(control_error("invalid Task launch check binding"));
        }
        Ok(())
    }
}

fn validate_task_launch_check_binding_tx(
    conn: &Connection,
    definition: &TaskDefinition,
    workflow_rev: i64,
    binding: &TaskLaunchCheckBinding,
) -> Result<()> {
    let (accepted_rev, workflow) = accepted_task_workflow(conn)?;
    if accepted_rev != workflow_rev {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Accepted workflow changed before bound Task admission",
        ));
    }
    workflow.validate().map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Accepted workflow revision is invalid",
        )
    })?;
    let Some(check) = workflow.checks.get(&binding.check_id) else {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Bound Goal check is not accepted",
        ));
    };
    let argv = core::split_windows_command_line(&check.run);
    let ttl_ms = (workflow.limits.check_ttl_min * 60_000) as i64;
    if binding.check_id.trim().is_empty()
        || definition
            .checks
            .iter()
            .filter(|name| *name == &binding.check_id)
            .count()
            != 1
        || argv != binding.command.argv
        || !matches!(check.gate.as_str(), "merge" | "accept_review")
        || check
            .exclusive
            .as_deref()
            .is_some_and(|resource| resource != "cargo")
        || binding.command.argv.is_empty()
        || binding.command.argv[0].trim().is_empty()
        || binding
            .command
            .deadline_ms
            .is_none_or(|deadline| deadline <= 0 || deadline > ttl_ms)
        || binding.check_inputs.len() > core::api::MAX_GOAL_SCOPE_GLOBS
        || binding
            .check_inputs
            .iter()
            .any(|input| core::api::normalize_claim_glob(input).is_err())
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Bound Goal check does not match the accepted Task check",
        ));
    }
    Ok(())
}

#[derive(serde::Deserialize, serde::Serialize)]
pub(super) struct LaunchTaskControl {
    id: String,
    launch_digest: Vec<u8>,
    definition: TaskDefinition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<TaskLaunchBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    check_binding: Option<TaskLaunchCheckBinding>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct LaunchTaskReceipt {
    response: TaskMutationResponse,
    launch_digest: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<TaskLaunchBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    check_binding: Option<TaskLaunchCheckBinding>,
}

pub(crate) fn task_launch_check_binding_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskLaunchCheckBinding>> {
    let receipt: Option<String> =
        db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?1 AND method IN (?2,?3)",
            params![task, LAUNCH_TASK_CREATE_METHOD, BOUND_LAUNCH_TASK_CREATE_METHOD],
            |row| row.get(0),
        )
        .optional());
    receipt
        .map(|raw| {
            let receipt: LaunchTaskReceipt = decode(&raw)?;
            let binding = receipt.check_binding;
            if let Some(binding) = &binding {
                binding.validate_snapshot()?;
            }
            Ok(binding)
        })
        .transpose()
        .map(Option::flatten)
}

pub(crate) fn task_launch_binding_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskLaunchBinding>> {
    let receipt: Option<String> = db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?1 AND method=?2",
            params![task, BOUND_LAUNCH_TASK_CREATE_METHOD],
            |row| row.get(0),
        )
        .optional());
    receipt
        .map(|raw| {
            let receipt: LaunchTaskReceipt = decode(&raw)?;
            let binding = receipt
                .binding
                .ok_or_else(|| control_error("Task launch binding is missing"))?;
            binding.validate()?;
            Ok(binding)
        })
        .transpose()
}

impl Store {
    pub fn launch_task_receipt(
        &self,
        launch: &SubmitCommand,
    ) -> Result<Option<TaskMutationResponse>> {
        self.ensure_committed_reads()?;
        let binding: Option<(String, String, String)> = db!(self
            .connection
            .query_row(
                "SELECT principal,method,receipt FROM task_admissions WHERE id=?1",
                [&launch.id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional());
        let Some((principal, method, raw)) = binding else {
            return Ok(None);
        };
        if principal == "owner"
            && matches!(
                method.as_str(),
                LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD
            )
        {
            let receipt: LaunchTaskReceipt = decode(&raw)?;
            if receipt.launch_digest == canonical::digest_serializable(launch)? {
                self.ensure_task_control_receipt_durable(&launch.id)?;
                return Ok(Some(receipt.response));
            }
        }
        Err(Error::new(
            ErrorCode::IdConflict,
            "Launch id is already bound to another Task request",
        ))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Launch authority and its two optional immutable bindings are explicit inputs"
    )]
    pub fn create_task_from_launch(
        &mut self,
        launch: &SubmitCommand,
        definition: TaskDefinition,
        policy: AcceptedWorkflowPolicy,
        binding: Option<TaskLaunchBinding>,
        check_binding: Option<TaskLaunchCheckBinding>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        if secrets.contains_native_value(&launch.args) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task launch contains a credential",
            ));
        }
        let method = if binding.is_some() {
            BOUND_LAUNCH_TASK_CREATE_METHOD
        } else {
            LAUNCH_TASK_CREATE_METHOD
        };
        let control = LaunchTaskControl {
            id: launch.id.clone(),
            launch_digest: canonical::digest_serializable(launch)?,
            definition,
            binding,
            check_binding,
        };
        self.admit_launch_task(method, control, Ok(policy), secrets, now)
    }

    pub fn task_launch_binding(&self, task: &str) -> Result<Option<TaskLaunchBinding>> {
        self.ensure_committed_reads()?;
        task_launch_binding_on(&self.connection, task)
    }

    pub fn task_launch_check_inputs(&self, task: &str) -> Result<Option<Vec<String>>> {
        self.ensure_committed_reads()?;
        Ok(task_launch_check_binding_on(&self.connection, task)?
            .map(|binding| binding.check_inputs))
    }

    pub(super) fn admit_launch_task(
        &mut self,
        method: &str,
        control: LaunchTaskControl,
        policy: Result<AcceptedWorkflowPolicy>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        if control.binding.is_some() != (method == BOUND_LAUNCH_TASK_CREATE_METHOD) {
            return Err(control_error(
                "Task launch binding does not match its control method",
            ));
        }
        let admission =
            TaskAdmission::prepare("owner", &control.id, method, &control, secrets, now)?;
        let request = TaskCreateRequest {
            id: control.id.clone(),
            definition: control.definition,
        };
        self.task_write(|tx| {
            admission.commit_with(tx, |tx, _| {
                if let Some(binding) = &control.binding {
                    binding.validate()?;
                    let registration = crate::projects::project_registration_tx(
                        tx,
                        &request.definition.project_id,
                    )?;
                    if registration
                        .as_ref()
                        .is_none_or(|project| !binding.matches_project(project))
                    {
                        return Err(Error::new(
                            ErrorCode::IdentityChanged,
                            "Task launch Project checkout changed",
                        ));
                    }
                    if let Some(route) = &binding.route {
                        let accepted = crate::definitions::routes(tx)?;
                        let current_route = accepted.definition.as_ref().and_then(|routes| {
                            routes.route.iter().find(|candidate| {
                                candidate.id == route.route_id
                                    && candidate.harness == route.harness
                                    && candidate.model == route.model
                                    && candidate.account == route.account_id
                            })
                        });
                        let qualification =
                            crate::definitions::latest_qualification(tx, &route.route_id)?;
                        let qualified = match &qualification {
                            Some(qualification)
                                if qualification
                                    .binding
                                    .accepted_route(route.routes_rev)
                                    .as_ref()
                                    == Some(route) =>
                            {
                                crate::definitions::check_task_route_qualification(
                                    tx,
                                    &qualification.binding,
                                )? == core::api::RouteQualificationStatus::Qualified
                            }
                            _ => false,
                        };
                        if accepted.routes_rev != route.routes_rev
                            || current_route.is_none()
                            || !qualified
                        {
                            return Err(Error::new(
                                ErrorCode::StaleSubject,
                                "Task launch route qualification changed before admission",
                            ));
                        }
                    }
                }
                if let (Some(check_binding), Some(workflow_rev)) = (
                    &control.check_binding,
                    policy.as_ref().ok().map(|policy| policy.workflow_rev),
                ) {
                    validate_task_launch_check_binding_tx(
                        tx,
                        &request.definition,
                        workflow_rev,
                        check_binding,
                    )?;
                }
                let response = create_task_definition_tx(tx, &request, policy, Ok(()), now)?;
                let receipt = LaunchTaskReceipt {
                    response: response.clone(),
                    launch_digest: control.launch_digest,
                    binding: control.binding,
                    check_binding: control.check_binding,
                };
                Ok(TaskAdmissionOutcome {
                    task_id: response.task_id.clone(),
                    response,
                    receipt: admission_response(&receipt)?,
                    event_kind: "task.created",
                    events: Vec::new(),
                    requeue: false,
                })
            })
        })
    }
}

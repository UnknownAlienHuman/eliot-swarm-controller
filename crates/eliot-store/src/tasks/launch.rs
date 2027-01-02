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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_from: Option<core::TaskNativeSession>,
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
            return Err(receipt_error("invalid Task launch binding"));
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

/// Extra input globs for the task's required workflow check.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct TaskLaunchCheckBinding {
    pub check_id: String,
    pub check_inputs: Vec<String>,
}

#[derive(serde::Serialize)]
struct LaunchTaskRequest {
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
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(receipt,'$.check_binding') FROM task_admissions
         WHERE id=?1 AND task_id=?1 AND method IN (?2,?3)",
            params![
                task,
                LAUNCH_TASK_CREATE_METHOD,
                BOUND_LAUNCH_TASK_CREATE_METHOD
            ],
            |row| row.get(0)
        )
        .optional())
    .flatten();
    raw.as_deref().map(decode).transpose()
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
            let mut binding = receipt
                .binding
                .ok_or_else(|| receipt_error("Task launch binding is missing"))?;
            binding.validate()?;
            // A refused start consumes a generation, not the external session.
            if let Some(session) = &binding.resume_from
                && db!(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_attempts a
                     LEFT JOIN agents g ON g.attempt_id=a.attempt_id
                     WHERE a.task_id=?1 AND a.role='executor'
                       AND COALESCE(g.native_ref,a.history->>'native_ref')=?2)",
                    params![task, session.native_ref],
                    |row| row.get::<_, bool>(0)
                ))
            {
                binding.resume_from = None;
            }
            Ok(binding)
        })
        .transpose()
}

fn session_task(conn: &Connection, session: &str) -> Result<Option<TaskMutationResponse>> {
    let receipt: Option<String> = db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions WHERE method=?1
            AND json_extract(receipt,'$.binding.resume_from.native_ref')=?2",
            params![BOUND_LAUNCH_TASK_CREATE_METHOD, session],
            |row| row.get(0)
        )
        .optional());
    receipt
        .map(|raw| decode::<LaunchTaskReceipt>(&raw).map(|r| r.response))
        .transpose()
}

impl Store {
    pub fn session_launch(
        &self,
        request: &core::api::TaskAdoptRequest,
    ) -> Result<Option<core::api::TaskAdoptResponse>> {
        use eliot_core::api::TaskAdoptResponse;
        if let Some(task) = session_task(&self.connection, &request.session)? {
            if !request.chat {
                return Ok(Some(TaskAdoptResponse::Task {
                    task_id: task.task_id,
                }));
            }
            return Err(Error::new(
                ErrorCode::Conflict,
                "Session already belongs to a Task",
            ));
        }
        let managed = db!(self
            .connection
            .query_row(
                "SELECT id, chat FROM agents WHERE native_ref=?1 OR id IN (
                SELECT target FROM commands WHERE verb='launch'
                AND json_extract(args,'$.resume_from.native_ref')=?1)",
                [&request.session],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?)),
            )
            .optional());
        match managed {
            Some((id, true)) if request.chat => Ok(Some(TaskAdoptResponse::Chat {
                agent: format!("a{id}"),
            })),
            Some(_) => Err(Error::new(
                ErrorCode::Conflict,
                "Session already belongs to a Swarm Agent",
            )),
            None => Ok(None),
        }
    }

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
        expected_revisions: (i64, i64),
        binding: Option<TaskLaunchBinding>,
        check_binding: Option<TaskLaunchCheckBinding>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        if secrets.contains_payload_secret(&launch.args) {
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
        let launch_request = LaunchTaskRequest {
            id: launch.id.clone(),
            launch_digest: canonical::digest_serializable(launch)?,
            definition,
            binding,
            check_binding,
        };
        let (expected_workflow, expected_project) = expected_revisions;
        let admission = TaskAdmission::prepare(
            "owner",
            &launch_request.id,
            method,
            &launch_request,
            secrets,
            now,
        )?;
        let request = TaskCreateRequest {
            id: launch_request.id.clone(),
            definition: launch_request.definition,
        };
        self.task_write(|tx| {
            if let Some(session) = launch_request
                .binding
                .as_ref()
                .and_then(|b| b.resume_from.as_ref())
                && let Some(existing) = session_task(tx, &session.native_ref)?
            {
                return Ok(Change::without_events(existing));
            }
            admission.commit_with(tx, |tx, _| {
                let (workflow_rev, _) = accepted_task_workflow(tx)?;
                let registration =
                    crate::projects::project_registration_tx(tx, &request.definition.project_id)?;
                if workflow_rev != expected_workflow
                    || registration
                        .as_ref()
                        .is_none_or(|p| p.revision != expected_project)
                {
                    return Err(Error::new(
                        ErrorCode::StaleSubject,
                        "Goal launch policy changed before admission",
                    ));
                }
                if let Some(binding) = &launch_request.binding {
                    binding.validate()?;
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
                        if accepted.routes_rev != route.routes_rev
                            || !accepted.definition.is_some_and(|routes| {
                                routes
                                    .route
                                    .iter()
                                    .any(|candidate| candidate.matches_binding(route))
                            })
                        {
                            return Err(Error::new(
                                ErrorCode::StaleSubject,
                                "Task launch route changed before admission",
                            ));
                        }
                    }
                }
                let response = create_task_definition_tx(tx, &request, Ok(()), now)?;
                let receipt = LaunchTaskReceipt {
                    response: response.clone(),
                    launch_digest: launch_request.launch_digest,
                    binding: launch_request.binding,
                    check_binding: launch_request.check_binding,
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

    pub fn task_launch_binding(&self, task: &str) -> Result<Option<TaskLaunchBinding>> {
        self.ensure_committed_reads()?;
        task_launch_binding_on(&self.connection, task)
    }

    pub fn task_launch_check_inputs(&self, task: &str) -> Result<Option<Vec<String>>> {
        self.ensure_committed_reads()?;
        Ok(task_launch_check_binding_on(&self.connection, task)?
            .map(|binding| binding.check_inputs))
    }
}

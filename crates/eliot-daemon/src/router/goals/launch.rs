use super::{Principal, Router};
use eliot_core::{
    Error, ErrorCode, Result,
    api::{GoalDefinition, ProjectPolicyConfig},
};
use serde_json::{Map, Value, json};

pub(in crate::router) async fn resolve_task_launch_goal(
    router: &Router,
    args: &Value,
    principal: &Principal,
) -> Result<Option<(GoalDefinition, Option<ProjectPolicyConfig>)>> {
    let owner = matches!(principal, Principal::Owner);
    validate_launch_inputs(args, owner)?;
    let explicit = args
        .get("goal")
        .or_else(|| args.pointer("/assignment/goal"))
        .and_then(Value::as_object);
    let mut defaults = Map::new();
    let mut project_policy = None;
    let project_id = args
        .get("registered_project")
        .filter(|_| args.get("chat") != Some(&Value::Bool(true)))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty());
    let opted_out = args.get("no_policy").is_some();
    if opted_out && project_id.is_none() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "project policy opt-out requires a registered project",
        ));
    }
    if !opted_out && let Some(project_id) = project_id {
        let registration = router
            .inner
            .store
            .read(|snapshot| snapshot.get_project_registration("owner", project_id))?;
        let registration = registration.ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "Project registration is unavailable for managed launch classification",
            )
        })?;
        if let Some(policy) = registration.policy.as_ref()
            && let Some(check) = policy.check.as_ref()
        {
            crate::project_registration::verify_project_registration(&registration).await?;
            defaults.insert("check".to_owned(), json!(check.argv));
            if policy.budget.max_cost.is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "Task workflow does not enforce a Goal cost limit",
                ));
            }
            if !policy.scope.is_empty() {
                defaults.insert("scope".to_owned(), json!(policy.scope));
            }
            if !policy.check_inputs.is_empty() {
                defaults.insert("check_inputs".to_owned(), json!(policy.check_inputs));
            }
        }
        project_policy = registration.policy;
    }

    if defaults.is_empty() && explicit.is_none() {
        return Ok(None);
    }
    if let Some(explicit) = explicit {
        if !owner && defaults.contains_key("scope") && explicit.contains_key("scope") {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "launch Goal cannot override project scope",
            ));
        }
        defaults.extend(explicit.clone());
    }
    defaults
        .entry("text")
        .or_insert_with(|| json!(crate::common::MANAGED_LAUNCH_DEFAULT_GOAL));
    let mut goal: GoalDefinition = serde_json::from_value(Value::Object(defaults))
        .map_err(|error| Error::new(ErrorCode::Invalid, format!("invalid launch Goal: {error}")))?;
    if let Some(policy) = project_policy.as_ref() {
        // An Owner Goal may add inputs, but cannot remove the Project's
        // protected check inputs from the Task's frozen check binding.
        for input in &policy.check_inputs {
            if !goal.check_inputs.contains(input) {
                goal.check_inputs.push(input.clone());
            }
        }
    }
    goal.validate()?;
    Ok(Some((goal, project_policy)))
}

pub(in crate::router) fn validate_launch_inputs(args: &Value, owner: bool) -> Result<()> {
    if let Some(reason) = args.get("no_policy")
        && !reason
            .as_str()
            .is_some_and(eliot_core::api::valid_project_policy_opt_out_reason)
    {
        return Err(Error::invalid_field(
            "args.no_policy",
            format!(
                "nonblank reason of at most {} bytes without control or invisible format characters",
                eliot_core::api::PROJECT_POLICY_OPT_OUT_REASON_MAX_BYTES
            ),
        ));
    }
    if args.get("no_policy").is_some() && args.get("chat") == Some(&Value::Bool(true)) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "private chats have no project policy to opt out of",
        ));
    }
    if args.get("no_policy").is_some() && !owner {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "only the Owner can grant a project policy opt-out",
        ));
    }
    if let Some(goal) = args.get("goal")
        && (!goal.is_object() || args.pointer("/assignment/goal").is_some())
    {
        return Err(Error::invalid_field(
            "args.goal",
            "Goal object, supplied at only one location",
        ));
    }
    if !owner
        && args
            .get("goal")
            .or_else(|| args.pointer("/assignment/goal"))
            .is_some_and(|goal| goal.get("check").is_some())
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "only the Owner can set launch Goal check",
        ));
    }
    Ok(())
}

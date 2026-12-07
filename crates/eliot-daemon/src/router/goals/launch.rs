use super::{Principal, Router};
use eliot_core::{
    Error, ErrorCode, Result,
    api::{DEFAULT_GOAL_CHECK_TIMEOUT_MS, GoalCostLimit, GoalDefinition, ProjectPolicyConfig},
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
    let mut retry_approval_identity: Option<(Vec<String>, Option<String>)> = None;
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
            .lock()
            .await
            .get_project_registration("owner", project_id)?;
        if registration.is_none() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Project registration is unavailable for managed launch classification",
            ));
        }
        if let Some(registration) = registration {
            let config = crate::config::load_project_registration_config(&router.inner.data_root)?
                .into_iter()
                .find(|project| project.id == project_id)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotAllowed,
                        "project registration is no longer approved",
                    )
                })?;
            project_policy = config.policy;
            if let Some(policy) = project_policy.as_ref()
                && let Some(check) = policy.check.as_ref()
            {
                crate::project_registration::verify_project_registration(
                    &router.inner.data_root,
                    &registration,
                )
                .await?;
                let approved_argv = check.argv.clone();
                defaults.insert("check".to_owned(), json!(check.argv));
                if let Some(deadline_ms) = check.deadline_ms {
                    defaults.insert("check_timeout_ms".to_owned(), json!(deadline_ms));
                }
                if check.check_timeout_retry_safe {
                    defaults.insert("check_timeout_retry_safe".to_owned(), json!(true));
                    retry_approval_identity = Some((approved_argv, None));
                }
                if let Some(max_cost) = policy.budget.max_cost.as_ref() {
                    defaults.insert("max_cost".to_owned(), json!(max_cost));
                }
                if !policy.scope.is_empty() {
                    defaults.insert("scope".to_owned(), json!(policy.scope));
                }
                if !policy.check_inputs.is_empty() {
                    defaults.insert("check_inputs".to_owned(), json!(policy.check_inputs));
                }
            }
        }
    }

    if defaults.is_empty() && explicit.is_none() {
        return Ok(None);
    }
    if let Some(explicit) = explicit {
        if owner || defaults.is_empty() {
            defaults.extend(explicit.clone());
        } else {
            merge_tighter_goal_fields(&mut defaults, explicit)?;
        }
    }
    if retry_approval_identity.is_some_and(|(approved_argv, approved_cwd)| {
        defaults.get("check") != Some(&json!(approved_argv))
            || defaults.get("check_cwd").and_then(Value::as_str) != approved_cwd.as_deref()
    }) && !(owner
        && explicit.is_some_and(|goal| {
            goal.get("check_timeout_retry_safe")
                .and_then(Value::as_bool)
                == Some(true)
        }))
    {
        defaults.remove("check_timeout_retry_safe");
    }
    defaults.entry("text").or_insert_with(|| {
        args.get("text")
            .and_then(Value::as_str)
            .and_then(|prompt| {
                crate::git_actions::task_publication::launch_goal_from_prompt(
                    prompt,
                    &router.secret_policy_snapshot(),
                )
            })
            .map_or_else(
                || json!("Complete the assigned project work and satisfy the Goal check."),
                Value::String,
            )
    });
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

fn merge_tighter_goal_fields(
    defaults: &mut Map<String, Value>,
    explicit: &Map<String, Value>,
) -> Result<()> {
    for (field, value) in explicit {
        let refusal = || {
            Error::new(
                ErrorCode::NotAllowed,
                format!(
                    "launch Goal {field} must tighten project policy; use no_policy with a reason to deviate"
                ),
            )
        };
        match field.as_str() {
            "max_rounds" | "check_timeout_ms" => {
                let requested = value
                    .as_i64()
                    .filter(|limit| *limit > 0)
                    .ok_or_else(refusal)?;
                let baseline = defaults
                    .get(field)
                    .and_then(Value::as_i64)
                    .or((field == "check_timeout_ms").then_some(DEFAULT_GOAL_CHECK_TIMEOUT_MS));
                if baseline.is_some_and(|limit| requested > limit) {
                    return Err(refusal());
                }
            }
            "check" | "check_cwd" if defaults.get(field).unwrap_or(&Value::Null) != value => {
                return Err(refusal());
            }
            "check_timeout_retry_safe" => {
                let requested = value.as_bool().ok_or_else(refusal)?;
                if requested && defaults.get(field).and_then(Value::as_bool) != Some(true) {
                    return Err(refusal());
                }
            }
            "max_cost" => {
                let requested: GoalCostLimit =
                    serde_json::from_value(value.clone()).map_err(|_| refusal())?;
                requested.validate()?;
                if let Some(inherited) = defaults.get(field) {
                    let inherited: GoalCostLimit = serde_json::from_value(inherited.clone())
                        .map_err(|_| {
                            Error::new(ErrorCode::Internal, "invalid project policy cost limit")
                        })?;
                    if requested.unit != inherited.unit
                        || requested.amount_micros > inherited.amount_micros
                    {
                        return Err(refusal());
                    }
                }
            }
            "scope" | "check_inputs" => {
                let requested = value
                    .as_array()
                    .filter(|globs| !globs.is_empty())
                    .ok_or_else(refusal)?;
                if let Some(inherited) = defaults.remove(field) {
                    if field == "scope" {
                        // Each scope is a union of globs. Require membership in both
                        // unions so adding broad globs cannot expand the allowed paths.
                        defaults.insert("policy_scope".to_owned(), inherited);
                    } else if let Value::Array(mut globs) = inherited {
                        for glob in requested {
                            if !globs.contains(glob) {
                                globs.push(glob.clone());
                            }
                        }
                        defaults.insert(field.clone(), Value::Array(globs));
                        continue;
                    }
                }
            }
            "cadence_ms" if !value.is_null() => {
                // Cadenced Goals only run on explicit slots and lose idle driving.
                return Err(refusal());
            }
            _ => {}
        }
        defaults.insert(field.clone(), value.clone());
    }
    Ok(())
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
    if !owner
        && args
            .get("goal")
            .or_else(|| args.pointer("/assignment/goal"))
            .and_then(Value::as_object)
            .and_then(|goal| goal.get("check_timeout_retry_safe"))
            .and_then(Value::as_bool)
            == Some(true)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "only the Owner can approve a Goal check timeout retry",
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
        && let Some(goal) = args
            .get("goal")
            .or_else(|| args.pointer("/assignment/goal"))
            .and_then(Value::as_object)
    {
        if goal.contains_key("policy_scope") {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch Goal policy_scope is resolved by the daemon",
            ));
        }
        if ["check", "check_cwd", "escalation"]
            .iter()
            .any(|field| goal.contains_key(*field))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "only the Owner can set launch Goal check, check_cwd or escalation",
            ));
        }
    }
    Ok(())
}

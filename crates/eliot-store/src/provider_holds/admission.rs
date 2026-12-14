//! Route and model scope selection, launch and SEND admission.
use super::*;

pub(crate) const HANDOFF_HOLD_KINDS: &[ProviderRestrictionKind] = &[
    ProviderRestrictionKind::Quota,
    ProviderRestrictionKind::RateLimit,
    ProviderRestrictionKind::Outage,
];

impl Store {
    /// Atomically claim a notice if mail is pending and all gates allow a wake.
    /// A qualifying reply or completion skips only the presentation cooldown.
    pub fn notice_claim(
        &mut self,
        recipient: &str,
        notice_command: &str,
        now: i64,
    ) -> Result<Option<NoticeClaim>> {
        self.ensure_writer_healthy()?;
        let result = self.notice_claim_inner(recipient, notice_command, now, |tx, agent| {
            match require_unheld_tx(tx, agent) {
                Ok(()) => Ok(false),
                Err(error) if error.code == ErrorCode::ProviderHeld => Ok(true),
                Err(error) => Err(error),
            }
        });
        self.fault_on_persistence_error(&result);
        result
    }
}

pub(super) fn route_binding(
    connection: &Connection,
    agent: &Agent,
) -> Result<Option<core::AcceptedRouteBinding>> {
    if let Some(binding) = crate::definitions::frozen_binding(agent)? {
        return Ok(Some(binding));
    }
    let accepted = crate::definitions::routes(connection)?;
    let Some(routes) = accepted.definition else {
        return Ok(None);
    };
    match crate::definitions::resolve_route(connection, accepted.routes_rev, &routes, agent) {
        Ok(binding) => Ok(Some(binding)),
        Err(error) if error.code == ErrorCode::ProfileError => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn applicable_holds(
    connection: &Connection,
    agent: &Agent,
) -> Result<BTreeMap<String, ProviderHold>> {
    let mut holds = get_many(connection, &applicable_scopes(connection, agent)?)?;
    holds.retain(|_, hold| hold_applies_to_harness(hold, &agent.harness));
    Ok(holds)
}

fn hold_applies_to_harness(hold: &ProviderHold, harness: &str) -> bool {
    // Only an explicitly shared Account carries authority across harnesses.
    hold.scope.starts_with("account-id:")
        || hold
            .source
            .as_ref()
            .is_none_or(|source| source.harness == harness)
}

pub(crate) fn handoff_provider_holds(
    connection: &Connection,
    agent: &Agent,
) -> Result<Vec<ProviderHold>> {
    let mut scopes = applicable_scopes(connection, agent)?;
    if let Some(account) = agent
        .profile_snapshot
        .get("account")
        .and_then(Value::as_str)
    {
        let legacy = format!("account:{account}.{}", agent.harness);
        let unmapped = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_holds
                               WHERE scope = ?1 AND mapped_scope IS NULL)",
                [&legacy],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?;
        if unmapped {
            scopes.push(legacy);
        }
    }
    Ok(get_many(connection, &scopes)?
        .into_values()
        .filter(|hold| {
            HANDOFF_HOLD_KINDS.contains(&hold.kind) && hold_applies_to_harness(hold, &agent.harness)
        })
        .collect())
}

pub(crate) fn applicable_scopes(connection: &Connection, agent: &Agent) -> Result<Vec<String>> {
    if let Some(binding) = route_binding(connection, agent)? {
        let mut scopes = vec![
            core::AcceptedRouteBinding::account_scope(&binding.account_id),
            binding.scope()?,
        ];
        if let Some(alias) =
            crate::definitions::current_agent_route_alias(connection, agent, &binding)?
        {
            scopes.push(alias.scope()?);
        }
        Ok(scopes)
    } else {
        Ok(vec![format!("profile:{}", agent.profile)])
    }
}

pub(super) fn model_route_scope(binding: &core::AcceptedRouteBinding) -> Result<String> {
    let scope = binding.scope()?;
    Ok(core::model_hold_scope(scope.trim_start_matches("route:")))
}

pub(crate) fn model_scope(connection: &Connection, agent: &Agent) -> Result<String> {
    match route_binding(connection, agent)? {
        Some(binding) => model_route_scope(&binding),
        None => Ok(core::model_hold_scope(&agent.profile)),
    }
}

pub(super) fn probe_hold(connection: &Connection, command: &str) -> Result<Option<ProviderHold>> {
    let scope: Option<String> = connection
        .query_row(
            "SELECT scope FROM provider_holds WHERE probe_command = ?1 AND state = 'probing'",
            [command],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    match scope {
        Some(scope) => get(connection, &scope),
        None => Ok(None),
    }
}

pub(crate) fn require_unheld_tx(tx: &Transaction<'_>, agent: &Agent) -> Result<()> {
    require_model_unheld(tx, agent)?;
    if let Some(hold) = applicable_holds(tx, agent)?.into_values().next() {
        let scope = hold.scope;
        return Err(Error::new(
            ErrorCode::ProviderHeld,
            format!("provider scope {scope} is held pending owner correction or an eligible probe"),
        ));
    }
    Ok(())
}

pub(super) fn has_model_holds(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM provider_holds WHERE kind = 'model_mismatch')",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

pub(super) fn model_hold(connection: &Connection, agent: &Agent) -> Result<Option<ProviderHold>> {
    let scopes = model_hold_scopes(&applicable_scopes(connection, agent)?, &agent.profile);
    Ok(admin::projected_scopes(connection, &scopes)?
        .into_values()
        .find(|hold| {
            hold.kind == ProviderRestrictionKind::ModelMismatch
                && hold_applies_to_harness(hold, &agent.harness)
        }))
}

pub(crate) fn model_hold_scopes(provider_scopes: &[String], profile: &str) -> Vec<String> {
    let mut scopes: Vec<_> = provider_scopes
        .iter()
        .filter_map(|scope| scope.strip_prefix("route:"))
        .map(core::model_hold_scope)
        .collect();
    if scopes.is_empty() {
        scopes.push(core::model_hold_scope(profile));
    }
    scopes
}

pub(crate) fn require_model_unheld(connection: &rusqlite::Connection, agent: &Agent) -> Result<()> {
    if let Some(hold) = model_hold(connection, agent)?
        && let Some(mismatch) = hold.source.and_then(|source| source.model_mismatch)
    {
        return Err(Error::new(ErrorCode::ProviderHeld, mismatch.reason())
            .with_where("provider.model_mismatch"));
    }
    Ok(())
}

pub(crate) fn require_automatic_probe_due_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    scope: &str,
    now: i64,
) -> Result<()> {
    require_model_unheld(tx, agent)?;
    let holds = applicable_holds(tx, agent)?;
    if holds.len() != 1
        || holds
            .get(scope)
            .is_none_or(ProviderHold::uses_passive_quota_readback)
        || !background_probe_due(tx, scope, now)?
    {
        return Err(provider_held());
    }
    let (probe_profile, task_only): (Option<String>, bool) = tx
        .query_row(
            "SELECT probe_profile,task_only FROM provider_holds WHERE scope = ?1",
            [scope],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?;
    if task_only {
        if !agent.is_automatic_provider_probe()
            || crate::definitions::resolve_current_route(tx, agent)?.scope()? != scope
        {
            return Err(provider_held());
        }
    } else if probe_profile.as_deref() != Some(agent.profile.as_str()) {
        return Err(provider_held());
    }
    Ok(())
}

/// Check a fresh launch against its frozen scope. A due time is supplied only
/// when admission can atomically bind the launch's linked SEND as the probe.
pub(crate) fn launch_probe(
    connection: &rusqlite::Connection,
    agent: &Agent,
    at: Option<i64>,
) -> Result<bool> {
    require_model_unheld(connection, agent)?;
    let holds = applicable_holds(connection, agent)?;
    if holds.len() > 1 {
        return Err(provider_held());
    }
    match (holds.into_values().next(), at) {
        (None, _) => Ok(false),
        (Some(hold), Some(now))
            if matches!(
                hold.kind,
                ProviderRestrictionKind::RateLimit | ProviderRestrictionKind::Quota
            ) && !hold.uses_passive_quota_readback()
                && background_probe_due(connection, &hold.scope, now)? =>
        {
            Ok(true)
        }
        (Some(_), _) => Err(Error::new(
            ErrorCode::ProviderHeld,
            "provider route is held pending owner correction or an eligible probe",
        )),
    }
}

pub(crate) fn profile_held(connection: &rusqlite::Connection, agent: &Agent) -> Result<bool> {
    Ok(
        model_hold(connection, agent)?.is_some()
            || !applicable_holds(connection, agent)?.is_empty(),
    )
}

/// Bind a probe claim only after its accepted command row exists in this same
/// admission transaction. Ordinary sends remain pre-binding rejections.
pub(crate) fn admit_send_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    command_id: &str,
    probe: bool,
    automatic_generation: Option<i64>,
    now: i64,
) -> Result<Vec<core::Event>> {
    require_model_unheld(tx, agent)?;
    let automatic = automatic_generation.is_some();
    // A linked launch SEND belongs to the reserved generation even while the
    // Agent projection is still Created at generation zero.
    let generation = automatic_generation.unwrap_or(agent.generation);
    if !automatic
        && agent.profile_snapshot.get(core::PROVIDER_PROBE_LAUNCH_ARG) == Some(&Value::Bool(true))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "provider probe sessions accept only their bound input",
        ));
    }
    let holds = applicable_holds(tx, agent)?;
    if holds.len() > 1 {
        return Err(provider_held());
    }
    let Some(hold) = holds.into_values().next() else {
        return if probe {
            Err(Error::new(
                ErrorCode::BadState,
                "a provider probe requires an eligible hold on the selected scope",
            ))
        } else {
            Ok(Vec::new())
        };
    };

    if !probe {
        return Err(provider_held());
    }
    let scope = &hold.scope;
    if !supports_turn_probe(hold.kind) {
        return Err(provider_held());
    }
    if hold.state != ProviderHoldState::Held || hold.probe_command.is_some() {
        return Err(provider_held());
    }
    if hold
        .retry_after
        .is_some_and(|retry_after| retry_after > now)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "provider probe is not eligible before retry_after",
        ));
    }
    if automatic && (hold.uses_passive_quota_readback() || !background_probe_due(tx, scope, now)?) {
        return Err(Error::new(
            ErrorCode::BadState,
            "automatic provider probe is not due",
        ));
    }

    let agent_num = parse_agent_id(&agent.id)?;
    if !automatic && automatic_probe_paused(&hold) {
        let owner: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM commands WHERE id = ?1 AND principal = 'owner')",
                [command_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !owner {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "this provider hold requires Owner action",
            ));
        }
    }
    let command_is_probe: bool = tx
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM commands
                 WHERE id = ?1 AND target = ?2 AND generation = ?3 AND verb = 'send'
                   AND probe = 1 AND state IN ('accepted','queued')
             )",
            params![command_id, agent_num, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !command_is_probe {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "provider probe claim is not bound to its admitted SEND",
        ));
    }
    let spent = automatic && hold.automatic_probes + 1 == core::MAX_AUTOMATIC_PROVIDER_PROBES;
    let changed = tx
        .execute(
            writes::CLAIM_SEND_PROBE,
            params![
                command_id,
                now,
                scope,
                automatic,
                core::MAX_AUTOMATIC_PROVIDER_PROBES
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(provider_held());
    }
    let mut events = vec![
        crate::insert_daemon_event(
            tx,
            now,
            "provider.hold_updated",
            "provider",
            Some(agent_num),
            Some(generation),
            json!({
                "scope": scope,
                "kind": hold.kind.as_str(),
                "state": ProviderHoldState::Probing.as_str(),
                "probe_command": command_id,
            }),
        )?,
        crate::insert_daemon_event(
            tx,
            now,
            "provider.hold_probe_started",
            "provider",
            None,
            None,
            json!({
                "scope": scope,
                "probe_command": command_id,
                "automatic": automatic,
            }),
        )?,
    ];
    if spent {
        events.push(crate::insert_daemon_event(
            tx,
            now,
            "provider.hold_probe_budget_exhausted",
            "provider",
            None,
            None,
            json!({
                "scope": scope, "automatic_probes": core::MAX_AUTOMATIC_PROVIDER_PROBES,
                "probe_command": command_id, "owner_attention": true,
            }),
        )?);
    }
    Ok(events)
}

/// Recheck current hold state at the effect boundary. A probe must match its
/// already-persisted claim exactly; this function never reacquires a claim.
pub(crate) fn require_dispatch_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    command: &Command,
) -> Result<()> {
    require_model_unheld(tx, agent)?;
    let background_launch =
        command.verb == "launch" && command.args.get(core::PROVIDER_PROBE_LAUNCH_ARG).is_some();
    if background_launch && (command.principal != "owner" || !agent.chat) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "provider probe launch lost its daemon-owned chat binding",
        ));
    }
    let mut holds = applicable_holds(tx, agent)?;
    if command.probe
        && let Some(hold) = probe_hold(tx, &command.id)?
    {
        holds.insert(hold.scope.clone(), hold);
    }
    if background_launch
        && let Some(scope) = command.args[core::PROVIDER_PROBE_LAUNCH_ARG].as_str()
        && let Some(hold) = get(tx, scope)?
    {
        holds.insert(hold.scope.clone(), hold);
    }
    if holds.len() > 1 {
        return Err(provider_held());
    }
    let Some(hold) = holds.into_values().next() else {
        if command.probe || background_launch {
            return Err(Error::new(
                ErrorCode::BadState,
                "provider probe lost its durable hold claim",
            ));
        }
        return Ok(());
    };
    if background_launch
        && command.args[core::PROVIDER_PROBE_LAUNCH_ARG].as_str() != Some(hold.scope.as_str())
    {
        return Err(provider_held());
    }

    if hold.state == ProviderHoldState::Probing && supports_turn_probe(hold.kind) {
        if command.probe && hold.probe_command.as_deref() == Some(command.id.as_str()) {
            return Ok(());
        }
        if command.verb == "launch" {
            let owns_probe: bool = tx
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM commands WHERE id = ?1 AND parent_command = ?2
                           AND link_kind = 'send' AND verb = 'send' AND probe = 1
                           AND target = ?3 AND generation = 1 AND state IN ('accepted','queued')
                     )",
                    params![hold.probe_command, command.id, parse_agent_id(&agent.id)?],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if owns_probe {
                return Ok(());
            }
        }
    }
    Err(provider_held())
}

fn provider_held() -> Error {
    Error::new(
        ErrorCode::ProviderHeld,
        "provider scope is held pending owner correction or an eligible probe",
    )
}

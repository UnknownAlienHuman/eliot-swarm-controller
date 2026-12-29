//! Owner waits, hold inspection and corrective actions.
use super::*;

const CLEAR_HOLD_METHOD: &str = "provider.clear_hold";

pub(crate) fn hold_owner_wait(hold: &ProviderHold) -> core::api::OwnerWait {
    let harness = hold.source.as_ref().map(|source| source.harness.as_str());
    let auth = hold.kind == ProviderRestrictionKind::Auth;
    let refused = hold.source.as_ref().and_then(|source| source.code.clone());
    // A Breaker counts as stopped by refusal only when the decoded answer
    // code is recorded in the Hold; without a code the base text applies
    // (for example a Hold paused for an unsupported probe).
    let stopped_code: Option<&str> = if hold.kind == ProviderRestrictionKind::Breaker
        && hold.state == ProviderHoldState::Held
        && hold.next_probe_at.is_none()
        && !hold.probe_outcome_unknown
    {
        refused.as_deref()
    } else {
        None
    };
    let breaker_wait: Option<String> = stopped_code.map(|code| {
        format!(
            "The provider refused this route again ({code}). Change the route or profile, then clear the Hold with corrective evidence."
        )
    });
    let next_step = if hold.probe_outcome_unknown {
        "Read back the existing probe outcome before starting another probe."
    } else if hold.state == ProviderHoldState::Probing {
        "Read the result of the in-flight probe."
    } else if hold.retry_after.is_some() {
        "Lift the Hold when the provider reset is due."
    } else if auth && hold.next_probe_at.is_none() {
        "Verify sign-in for this route before clearing the Hold."
    } else if matches!(
        hold.kind,
        ProviderRestrictionKind::ModelRemoved | ProviderRestrictionKind::ModelMismatch
    ) {
        "Wait for the Owner to correct the route configuration and clear the Hold."
    } else if let Some(refusal) = breaker_wait.as_deref() {
        refusal
    } else if hold.next_probe_at.is_none() {
        "No automatic probe is scheduled. Verify recovery before clearing this exact Hold."
    } else {
        "Probe the same route."
    };
    core::api::OwnerWait {
        reason: hold.kind.as_str().to_owned(),
        next_step: next_step.to_owned(),
        next_at_ms: hold.next_probe_at.or(hold.retry_after),
        owner_action: match hold.kind {
            ProviderRestrictionKind::Auth
                if hold.state == ProviderHoldState::Held && !hold.probe_outcome_unknown =>
            {
                Some(match harness {
                    Some(harness) => format!(
                        "Sign in through {harness}, then run `swarm provider clear-hold {} --corrective-evidence credentials_updated`.",
                        hold.scope,
                    ),
                    None => format!(
                        "Sign in to the harness for this Hold, then run `swarm provider clear-hold {} --corrective-evidence credentials_updated`.",
                        hold.scope,
                    ),
                })
            }
            ProviderRestrictionKind::Quota | ProviderRestrictionKind::RateLimit => {
                Some(harness.map_or_else(
                    || "Add provider quota or configure another route.".to_owned(),
                    |harness| {
                        format!("Add quota to the {harness} account or configure another route.")
                    },
                ))
            }
            ProviderRestrictionKind::ModelRemoved | ProviderRestrictionKind::ModelMismatch => {
                Some(harness.map_or_else(
                    || "Correct the model or configure another route.".to_owned(),
                    |harness| format!("Correct the model on {harness} or configure another route."),
                ))
            }
            ProviderRestrictionKind::Breaker if stopped_code.is_some() => Some(format!(
                "The provider refused this route again ({}). Run `swarm provider clear-hold {} --corrective-evidence configuration_updated` after fixing the cause, or configure another route.",
                stopped_code.unwrap_or("unknown"),
                hold.scope,
            )),
            _ => Some(harness.map_or_else(
                || "Configure another route for this provider failure.".to_owned(),
                |harness| format!("Check {harness} availability or configure another route."),
            )),
        },
    }
}

pub(super) fn sync_hold_wait_tx(
    tx: &Transaction<'_>,
    hold: &ProviderHold,
    route: Option<&core::AcceptedRouteBinding>,
    now: i64,
) -> Result<()> {
    let mut wait = hold_owner_wait(hold);
    if let Some(route) = route.filter(|_| {
        matches!(
            hold.kind,
            ProviderRestrictionKind::ModelRemoved | ProviderRestrictionKind::ModelMismatch
        )
    }) {
        wait.next_step = format!(
            "Route `{}` is held because model `{}` was not found.",
            route.route_id, route.model,
        );
        wait.owner_action = Some(format!(
            "Correct the model for route `{}` in routes.toml, or remove the route. Then run `swarm provider clear-hold {} --corrective-evidence configuration_updated`.",
            route.route_id, hold.scope,
        ));
    } else if let Some(route) = route {
        wait.next_step = format!(
            "{} account `{}`, route `{}`. {}",
            route.harness, route.account_id, route.route_id, wait.next_step,
        );
    }
    crate::coordination::sync_owner_wait_tx(tx, &format!("hold:{}", hold.scope), Some(&wait), now)
}

pub(crate) fn close_hold_wait_tx(tx: &Transaction<'_>, scope: &str, now: i64) -> Result<()> {
    crate::coordination::sync_owner_wait_tx(tx, &format!("hold:{scope}"), None, now)
}

impl Store {
    /// Return the Core-owned bounded page, ordered by the frozen provider scope.
    pub fn list_provider_holds(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<ProviderHoldsResponse> {
        list_page(&self.connection, after, limit)
    }

    /// Read all committed holds for the supplied exact scopes in one query.
    pub fn provider_holds_for_scopes(
        &self,
        scopes: &[String],
    ) -> Result<BTreeMap<String, ProviderHold>> {
        self.ensure_committed_reads()?;
        get_many(&self.connection, scopes)
    }

    pub fn model_mismatch_hold(
        &self,
        profile: &str,
        harness: &str,
        snapshot: &Value,
    ) -> Result<Option<ProviderHold>> {
        self.ensure_committed_reads()?;
        let mut candidate = Agent::new("a1", "", harness, profile, 0);
        candidate.profile_snapshot = snapshot.clone();
        model_hold(&self.connection, &candidate)
    }

    /// Hydrate a target only when its frozen profile has a mismatch hold.
    pub fn model_hold_target(&self, id: &str, generation: Option<i64>) -> Result<Option<Agent>> {
        self.ensure_committed_reads()?;
        let id = parse_agent_id(id)?;
        if has_model_holds(&self.connection)?
            && let Some(agent) = load_agent_by_num(&self.connection, id)?
            && generation.is_none_or(|expected| expected == agent.generation)
            && !agent.observe_only
            && model_hold(&self.connection, &agent)?.is_some()
        {
            return Ok(Some(agent));
        }
        Ok(None)
    }

    /// Check for a held selector member before hydrating the authorized tree.
    /// Admission expands and checks the selector again in its transaction.
    pub fn model_hold_selector_targets(
        &self,
        principal: &str,
        selector: &str,
    ) -> Result<Vec<Agent>> {
        self.ensure_committed_reads()?;
        if !has_model_holds(&self.connection)? {
            return Ok(Vec::new());
        }
        let agents = crate::hierarchy::snapshot_selector_members(
            &self.connection,
            principal,
            selector,
            self.hierarchy_limits,
        )?;
        let mut held = Vec::new();
        for agent in agents {
            if !agent.state.is_terminal()
                && !agent.observe_only
                && model_hold(&self.connection, &agent)?.is_some()
            {
                held.push(agent);
            }
        }
        Ok(held)
    }

    /// Refresh only the exact mismatch row read before checking the
    /// installed runtime and settings.
    pub fn clear_changed_model_hold(
        &mut self,
        expected: &ProviderHold,
        revision: &str,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let Some(mismatch) = expected
                .source
                .as_ref()
                .and_then(|source| source.model_mismatch.as_ref())
            else {
                return Ok(Vec::new());
            };
            // A hold observed without readable metadata gets one attempt
            // when a revision becomes available.
            if mismatch.revision.as_deref() == Some(revision) {
                return Ok(Vec::new());
            }
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if get(&tx, &expected.scope)?.as_ref() != Some(expected)
                || !admin::clear_hold_tx(&tx, &expected.scope, None)?
            {
                return Ok(Vec::new());
            }
            close_hold_wait_tx(&tx, &expected.scope, now)?;
            let event = crate::insert_daemon_event(
                &tx,
                now,
                "provider.hold_cleared",
                "provider",
                None,
                None,
                json!({"scope": expected.scope, "reason": "model_route_changed"}),
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(vec![event])
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn provider_probe_attention(&self, limit: usize) -> Result<Vec<ProviderHold>> {
        self.ensure_committed_reads()?;
        admin::attention(&self.connection, limit)
    }

    /// Resolve the holds for the distinct scopes captured by one status page.
    /// Scope and probe-command identity remain owner-only.
    pub(crate) fn agent_provider_holds(
        &self,
        scopes: &[String],
    ) -> Result<BTreeMap<String, AgentProviderHold>> {
        Ok(admin::projected_scopes(&self.connection, scopes)?
            .into_iter()
            .map(|(scope, hold)| {
                (
                    scope,
                    AgentProviderHold {
                        kind: hold.kind,
                        retry_after: hold.retry_after,
                        next_probe_at: hold.next_probe_at,
                        state: hold.state,
                        updated_at: hold.updated_at,
                        held_since: hold.held_since,
                        waiting_for_active_turn: false,
                    },
                )
            })
            .collect())
    }

    /// Clear a hold using the Core request's closed corrective evidence and
    /// compare-and-swap probe binding. The mutation result and delete commit
    /// together so retries return the original outcome.
    pub fn clear_provider_hold(
        &mut self,
        principal: &str,
        request: &ProviderClearHoldRequest,
        now: i64,
    ) -> Result<Change<ProviderClearHoldResponse>> {
        self.ensure_writer_healthy()?;
        let result = self.clear_provider_hold_inner(principal, request, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn clear_provider_hold_inner(
        &mut self,
        principal: &str,
        request: &ProviderClearHoldRequest,
        now: i64,
    ) -> Result<Change<ProviderClearHoldResponse>> {
        request.validate()?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "provider hold correction requires the owner principal",
            ));
        }
        require_nonempty(principal, "principal")?;
        let semantic_payload = json!({
            "scope": request.scope,
            "corrective_evidence": request.corrective_evidence.as_str(),
            "expected_probe_command": request.expected_probe_command,
        });
        let payload_digest = canonical::digest(&semantic_payload)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;

        if command_binding(&tx, &request.id)?.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "provider hold write id is already used by a command",
            ));
        }
        if let Some((old_principal, old_method, old_digest, old_result)) =
            write_binding(&tx, &request.id)?
        {
            if old_principal != principal
                || old_method != CLEAR_HOLD_METHOD
                || old_digest != payload_digest
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "provider hold write id is bound to another principal, method, or payload",
                ));
            }
            let value =
                serde_json::from_value::<ProviderClearHoldResponse>(decode_json(&old_result)?)
                    .map_err(|error| Error::new(ErrorCode::Internal, error.to_string()))?;
            request.validate_response(&value)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        validate_id_age(&request.id, now)?;

        let cleared = match clear_hold_tx(
            &tx,
            &request.scope,
            request.expected_probe_command.as_deref(),
        ) {
            Ok(cleared) => cleared,
            Err(error)
                if error.code == ErrorCode::BadState
                    && request.expected_probe_command.is_some()
                    && get(&tx, &request.scope)?.is_none() =>
            {
                false
            }
            Err(error) => return Err(error),
        };
        let value = ProviderClearHoldResponse {
            id: request.id.clone(),
            scope: request.scope.clone(),
            cleared,
        };
        request.validate_response(&value)?;
        let events = if cleared {
            close_hold_wait_tx(&tx, &request.scope, now)?;
            vec![crate::insert_daemon_event(
                &tx,
                now,
                "provider.hold_cleared",
                "provider",
                None,
                None,
                json!({
                    "scope": request.scope,
                    "write_id": request.id,
                    "corrective_evidence": request.corrective_evidence.as_str(),
                }),
            )?]
        } else {
            Vec::new()
        };
        let result_json = encode_json(&value)?;
        insert_write_tx(
            &tx,
            &request.id,
            principal,
            CLEAR_HOLD_METHOD,
            &payload_digest,
            &result_json,
            now,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change { value, events })
    }
}

pub(super) fn is_retired_text_quota_hold_attribution(
    tx: &Connection,
    expected_harness: &str,
    scope: &str,
    held_since: i64,
    source: Option<&str>,
) -> Result<bool> {
    let source_harness = match source {
        Some(source) => match serde_json::from_str::<ProviderHoldSource>(source) {
            Ok(source) => Some(source.harness),
            Err(_) => return Ok(false),
        },
        None => None,
    };
    if source_harness
        .as_deref()
        .is_some_and(|harness| harness != expected_harness)
    {
        return Ok(false);
    }
    let history = retained_hold_sources(tx, scope, held_since)?;
    let history_harness = history.first().map(String::as_str);
    let Some(harness) = source_harness.as_deref().or(history_harness) else {
        return Ok(
            history.is_empty() && canonical_account_scope_matches_harness(scope, expected_harness)
        );
    };
    Ok(harness == expected_harness
        && !provider_scope_conflicts(scope, harness)
        && history.iter().all(|recorded| recorded == harness))
}

fn canonical_account_scope_matches_harness(scope: &str, harness: &str) -> bool {
    let Some(account) = scope.strip_prefix("account:") else {
        return false;
    };
    let Some((name, scoped_harness)) = account.split_once('.') else {
        return false;
    };
    valid_hold_scope_name(name)
        && core::api::is_supported_harness(scoped_harness)
        && scoped_harness == harness
}

fn valid_hold_scope_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn retained_hold_sources(tx: &Connection, scope: &str, held_since: i64) -> Result<Vec<String>> {
    let mut statement = tx
        .prepare(
            "SELECT json_extract(data, '$.source.harness') FROM events
             WHERE kind = 'provider.hold_updated'
               AND json_extract(data, '$.scope') = ?1
               AND json_type(data, '$.held_since') = 'integer'
               AND json_extract(data, '$.held_since') = ?2
               AND json_type(data, '$.source.harness') = 'text'
             ORDER BY seq",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![scope, held_since], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

fn provider_scope_conflicts(scope: &str, harness: &str) -> bool {
    if let Some(profile) = scope.strip_prefix("profile:") {
        return profile.is_empty();
    }
    let Some(account) = scope.strip_prefix("account:") else {
        return true;
    };
    match account.split_once('.') {
        Some((name, scoped_harness)) => {
            !valid_hold_scope_name(name)
                || !core::api::is_supported_harness(scoped_harness)
                || scoped_harness != harness
        }
        None => account.is_empty(),
    }
}

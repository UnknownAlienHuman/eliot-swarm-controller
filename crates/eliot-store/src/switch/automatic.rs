//! Automatic replacements select a route for the same ordinary switch.
use super::*;
use eliot_core::ErrorCode;

pub const HANDOFF_QUEUED: &str = "handoff.queued";
pub const HANDOFF_SETTLED: &str = "handoff.settled";
pub const HANDOFF_WAITING: &str = "handoff.waiting";

const LOSS_GRACE_MS: i64 = 20_000;
const WITHHELD_ROUTE_HISTORY_LIMIT: i64 = 32;
const WITHHELD_ROUTE_TTL_MS: i64 = 60 * 60 * 1_000;
const WITHHELD_FRESH_SESSION_WINDOW_MS: i64 = 30 * 60 * 1_000;

#[derive(Clone, Debug)]
pub struct AutomaticHandoff {
    pub agent: Agent,
    pub reason: HandoffReason,
    pub kind: Option<core::ProviderRestrictionKind>,
    task_command: String,
    turn: Option<String>,
    /// The withheld-response or cyber-policy refusal event this handoff answers.
    pub refusal_event_seq: Option<i64>,
}

/// Daemon record of a structured cyber-policy refusal of an Agent's turn.
pub const PROVIDER_CYBER_POLICY_REFUSED: &str = "provider.cyber_policy_refused";
#[derive(Clone, Debug)]
pub(super) struct WithheldProviderEvidence {
    pub route: String,
    pub event_seq: i64,
    pub expires_at: i64,
}

// Follow actual replacements, including a Resume on the same Agent.
const PREVIOUS: &str = "WITH RECURSIVE prior(agent) AS (
    SELECT ?1 UNION SELECT s.agent FROM agent_successors s JOIN prior ON s.successor=prior.agent
)";

pub(super) fn withheld_provider_evidence(
    db: &Connection,
    source: &Agent,
    now: i64,
) -> Result<Vec<WithheldProviderEvidence>> {
    let mut query = db!(db.prepare_cached(&format!("{PREVIOUS}
        SELECT COALESCE(json_extract(e.data,'$.route_key'),'profile:'||json_extract(e.data,'$.profile')),
               e.seq,COALESCE(json_extract(e.data,'$.reset_at'),e.ts+?2) AS expiration
        FROM events e WHERE e.agent IN prior AND e.kind='provider.response_withheld'
          AND expiration>?3 AND NOT EXISTS(
            SELECT 1 FROM events r WHERE r.agent IN prior AND r.kind='provider.response_restored'
              AND json_extract(r.data,'$.evidence_seq')>=e.seq
              AND json_extract(r.data,'$.route_key') IS json_extract(e.data,'$.route_key'))
        ORDER BY e.seq DESC LIMIT ?4")));
    let rows = db!(query.query_map(
        params![
            parse_agent_id(&source.id)?,
            WITHHELD_ROUTE_TTL_MS,
            now,
            WITHHELD_ROUTE_HISTORY_LIMIT
        ],
        |r| Ok(WithheldProviderEvidence {
            route: r.get(0)?,
            event_seq: r.get(1)?,
            expires_at: r.get(2)?
        })
    ));
    Ok(db!(rows.collect::<rusqlite::Result<_>>()))
}

pub(crate) fn provider_response_restored_event_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    turn: &core::NativeEvent,
    terminal_seq: i64,
    now: i64,
) -> Result<Option<Event>> {
    let route = core::provider_response_route_key(&agent.profile_snapshot);
    let Some(previous) = withheld_provider_evidence(tx, agent, now)?
        .into_iter()
        .find(|e| {
            route.as_ref() == Some(&e.route)
                || e.route == core::provider_profile_refusal_marker(&agent.profile)
        })
    else {
        return Ok(None);
    };
    insert_daemon_event(tx,now,"provider.response_restored","provider",Some(parse_agent_id(&agent.id)?),Some(agent.generation),
        json!({"turn_id":turn.data["turn_id"],"terminal_seq":terminal_seq,"route_key":route,"profile":agent.profile,"evidence_seq":previous.event_seq})).map(Some)
}

pub(super) fn may_switch_automatically(db: &Connection, agent: &Agent) -> Result<bool> {
    db.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM agent_successors WHERE agent=?1)
        AND NOT EXISTS(SELECT 1 FROM commands WHERE verb='switch'
           AND json_extract(args,'$.from')=?2 AND json_extract(args,'$.from_generation')=?3
           AND state IN ('accepted','dispatched'))",
        params![parse_agent_id(&agent.id)?, agent.id, agent.generation],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}
/// The handoff wait and its executable inbox action use the same Resume checks.
pub(crate) fn handoff_resume_refusal(
    connection: &Connection,
    agent: &Agent,
) -> Result<Option<String>> {
    let agent_num = parse_agent_id(&agent.id)?;
    let mut resume = SubmitCommand::new(String::new(), "resume");
    resume.expected_generation = Some(agent.generation);
    let checked = admission::require_resume_admission_tx(connection, agent, &resume, true)
        .and_then(|()| {
            config_overlay::require_settled_native_configure(connection, agent, agent_num)
        })
        .and_then(|()| definitions::resolve_current_route(connection, agent).map(|_| ()));
    match checked {
        Ok(()) => Ok(None),
        Err(error) if error.code == ErrorCode::Internal => Err(error),
        Err(error) => Ok(Some(*error.message)),
    }
}
impl Store {
    pub fn withheld_fresh_session_available(&self, source: &Agent, now: i64) -> Result<bool> {
        self.connection
            .query_row(
                &format!(
                    "{PREVIOUS} SELECT NOT EXISTS(
            SELECT 1 FROM commands WHERE verb='switch' AND created_at>?2
              AND json_extract(args,'$.continuation.withheld_fresh_session')=1
              AND json_extract(args,'$.from') IN (SELECT 'a'||agent FROM prior))"
                ),
                params![
                    parse_agent_id(&source.id)?,
                    now - WITHHELD_FRESH_SESSION_WINDOW_MS
                ],
                |r| r.get(0),
            )
            .map_err(sql_error!())
    }
    pub fn withheld_provider_routes(&self, source: &Agent, now: i64) -> Result<HashSet<String>> {
        Ok(withheld_provider_evidence(&self.connection, source, now)?
            .into_iter()
            .map(|e| e.route)
            .collect())
    }

    /// The recorded refusal an automatic cyber-policy handoff answers.
    pub fn cyber_policy_refusal_event(&self, seq: i64) -> Result<Option<(i64, Value)>> {
        self.ensure_committed_reads()?;
        let row: Option<(i64, String)> = self
            .connection
            .query_row(
                "SELECT ts, data FROM events WHERE seq = ?1 AND kind = ?2 AND source = 'daemon'",
                params![seq, PROVIDER_CYBER_POLICY_REFUSED],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        row.map(|(ts, data)| Ok((ts, decode_json(&data)?)))
            .transpose()
    }

    pub fn automatic_handoff_sources(
        &self,
        losses_since: i64,
        now: i64,
        include_ordinary: bool,
    ) -> Result<Vec<AutomaticHandoffSource>> {
        // Refusals are already verified when the native turn is committed.
        // An Attempt gets its replacement from the Task controller.
        let mut stmt = db!(self.connection.prepare_cached(concat!(
            "SELECT a.id,a.generation,e.seq,e.kind,b.id IS NOT NULL,a.state
             FROM agents a
             LEFT JOIN commands b ON b.id=(
                SELECT id FROM commands WHERE target=a.id AND generation=a.generation
                  AND state IN ('interrupted','failed','rejected') AND verb IN ('send','compact')
                  AND json_extract(outcome,'$.native_session_failure')=?6 LIMIT 1)
             LEFT JOIN events e ON e.seq=(
                SELECT MAX(f.seq) FROM events f INDEXED BY events_handoff_refusals
                 WHERE f.agent=a.id AND f.generation=a.generation
                  AND f.kind IN ('provider.response_withheld','provider.cyber_policy_refused')
                  AND f.source='daemon' AND json_extract(f.data,'$.turn_id')=(
                    SELECT t.turn_id FROM turns t WHERE t.agent=a.id AND t.generation=a.generation
                    ORDER BY t.insertion_seq DESC LIMIT 1))
             WHERE a.chat=0 AND a.task_id IS NULL AND a.archived=0 AND a.observe_only=0 AND a.project<>''
               AND a.state IN ('idle','failed','lost')
               AND NOT EXISTS(SELECT 1 FROM agent_successors s WHERE s.agent=a.id)
               AND (e.seq IS NOT NULL OR (?1 AND (
                 b.id IS NOT NULL OR (a.state='idle' AND EXISTS(SELECT 1 FROM provider_holds
                     WHERE kind IN (SELECT value FROM json_each(?5))))
                 OR (a.state IN ('lost','failed') AND (a.updated_at BETWEEN ?2 AND ?3 OR EXISTS(
                   SELECT 1 FROM events l WHERE l.agent=a.id AND l.generation=a.generation
                     AND ((l.kind='agent.lost' AND l.seq<=?4
                           AND json_extract(l.data,'$.reason') IN (",
            capacity::restart_loss_reasons!(),
            "))
                       OR (l.kind='agent.restart_resume_blocked' AND l.seq>?4))))))))"
        )));
        let rows = db!(stmt.query_map(
            params![
                include_ordinary,
                losses_since,
                now - LOSS_GRACE_MS,
                self.startup_recovery.map(|s| s.through),
                encode_json(&provider_holds::HANDOFF_HOLD_KINDS)?,
                core::limits::NATIVE_HISTORY_MISSING_TOOL_OUTPUT
            ],
            |r| {
                let reason = match r.get::<_, Option<String>>(3)?.as_deref() {
                    Some(PROVIDER_CYBER_POLICY_REFUSED) => HandoffReason::CyberPolicy,
                    Some(_) => HandoffReason::ProviderResponseWithheld,
                    None if r.get::<_, bool>(4)? => HandoffReason::SessionBroken,
                    None if r.get::<_, String>(5)? == "idle" => HandoffReason::ProviderHold,
                    None => HandoffReason::SessionLost,
                };
                Ok(AutomaticHandoffSource {
                    agent: r.get(0)?,
                    generation: r.get(1)?,
                    refusal_event_seq: r.get(2)?,
                    reason,
                })
            }
        ));
        Ok(db!(rows.collect::<rusqlite::Result<_>>()))
    }

    pub fn automatic_handoff_candidate(
        &self,
        source: AutomaticHandoffSource,
        now: i64,
    ) -> Result<Option<AutomaticHandoff>> {
        let AutomaticHandoffSource {
            agent: id,
            generation,
            refusal_event_seq,
            reason,
        } = source;
        let db = &self.connection;
        let Some(agent) =
            load_agent_by_num(db, id)?.filter(|a| a.generation == generation && !a.archived)
        else {
            return Ok(None);
        };
        if !may_switch_automatically(db, &agent)? {
            return Ok(None);
        }
        if let Some(parent) = agent.parent.as_deref()
            && self.get_agent(parent)?.is_none_or(|p| p.is_terminal())
        {
            return Ok(None);
        }
        if agent.is_terminal()
            && (capacity::owner_stop_fences_resume_tx(db, id, generation, true)?
                || self.recovery_pending(id, generation, true)?
                || self.startup_recovery.is_some_and(|s| !s.resume)
                    && self
                        .latest_lost_event_seq(&agent.id, generation)?
                        .is_some_and(|seq| self.startup_recovery.is_some_and(|s| seq <= s.through))
                || has_pending_resume_tx(db, id, generation, "")?)
        {
            return Ok(None);
        }
        if reason == HandoffReason::ProviderResponseWithheld
            && !withheld_provider_evidence(db, &agent, now)?
                .iter()
                .any(|e| Some(e.event_seq) == refusal_event_seq)
        {
            return Ok(None);
        }
        let turn = handoff::last_unfinished_turn(db, id, generation)?;
        if refusal_event_seq.is_some() && turn.is_none() {
            return Ok(None);
        }
        let mut kind = None;
        if reason == HandoffReason::ProviderHold {
            let Some(hold) = provider_holds::handoff_provider_holds(db, &agent)?
                .into_iter()
                .min_by_key(|h| h.updated_at)
            else {
                return Ok(None);
            };
            kind = Some(hold.kind);
        }
        if matches!(
            reason,
            HandoffReason::ProviderHold | HandoffReason::SessionLost
        ) {
            let owed = db!(db.query_row("SELECT EXISTS(SELECT 1 FROM goals WHERE agent=?1 AND generation=?2 AND mode='eliot'
             AND json_extract(state,'$.status')='active') OR EXISTS(
             SELECT 1 FROM events WHERE agent=?1 AND generation=?2 AND kind='provider.hold_updated'
               AND json_extract(data,'$.turn_id')=?3)",params![id,generation,turn],|r|r.get::<_,bool>(0)));
            if !(owed || (reason == HandoffReason::SessionLost && turn.is_some()))
                && handoff::switch_transfer_commands(db, &agent, &[], agent.is_terminal())?
                    .is_empty()
            {
                return Ok(None);
            }
        }
        let task_command = turn
            .as_deref()
            .map(|id_turn| load_turn_record(db, id, generation, id_turn))
            .transpose()?
            .flatten()
            .and_then(|t| t.start_command_id)
            .unwrap_or_default();
        Ok(Some(AutomaticHandoff {
            agent,
            reason,
            kind,
            refusal_event_seq,
            turn,
            task_command,
        }))
    }

    pub fn queue_automatic_handoff(
        &mut self,
        candidate: &AutomaticHandoff,
        withheld_fresh_session: bool,
        now: i64,
    ) -> Result<Change<Option<SwitchResponse>>> {
        let agent = &candidate.agent;
        let request = SwitchRequest {
            id: Ulid::generate().to_string(),
            from: agent.id.clone(),
            from_generation: agent.generation,
            task_command: candidate.task_command.clone(),
            commands: Vec::new(),
            launch: SwitchLaunch::default(),
        };
        let mut args = json!(request);
        args[CONTINUATION] = json!({"reason":candidate.reason,"kind":candidate.kind,"withheld_fresh_session":withheld_fresh_session});
        args[OWNER_AUTOMATION] = json!(true);
        self.task_write(|tx| {
            let num = parse_agent_id(&agent.id)?;
            let Some(current) = load_agent_by_num(tx, num)?.filter(|a| {
                a.generation == agent.generation && a.state == agent.state && !a.archived
            }) else {
                return Ok(Change::without_events(None));
            };
            if !may_switch_automatically(tx, &current)?
                || handoff::last_unfinished_turn(tx, num, agent.generation)? != candidate.turn
            {
                return Ok(Change::without_events(None));
            }
            let mut change = queue_switch_tx(tx, &request, args, now)?;
            let data = json!({
                "switch_command":request.id,"task_command":request.task_command,
                "reason":candidate.reason,"kind":candidate.kind,
                "refusal_event_seq":candidate.refusal_event_seq
            });
            change.events.push(insert_daemon_event(
                tx,
                now,
                HANDOFF_QUEUED,
                "handoff",
                Some(num),
                Some(agent.generation),
                data,
            )?);
            Ok(Change {
                value: Some(change.value),
                events: change.events,
            })
        })
    }

    pub fn record_handoff_waiting(
        &mut self,
        candidate: &AutomaticHandoff,
        message: &str,
        withheld_routes_blocked: bool,
        fallback_empty: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        let agent = &candidate.agent;
        if self
            .latest_handoff_event(&agent.id, agent.generation)?
            .is_some_and(|e| {
                e.kind == HANDOFF_WAITING
                    && e.data["reason"] == candidate.reason.as_str()
                    && e.data["message"] == message
                    && e.data["waiting_turn"] == json!(candidate.turn)
            })
        {
            return Ok(vec![]);
        }
        self.task_write(|tx| {
            let mut blocker = None;
            if fallback_empty
                && matches!(
                    candidate.reason,
                    HandoffReason::SessionBroken | HandoffReason::SessionLost
                )
            {
                let refusal = handoff_resume_refusal(tx, agent)?;
                let configure = format!("Configure routing.handoff_fallback for {}.", agent.id);
                let action = if refusal.is_none() {
                    format!("Run swarm resume {}. {configure}", agent.id)
                } else {
                    configure
                };
                let wait = core::api::OwnerWait {
                    reason: refusal.unwrap_or_else(|| message.to_owned()),
                    next_step: "Waiting for a fallback route.".to_owned(),
                    next_at_ms: None,
                    owner_action: Some(action),
                };
                let thread = format!("handoff:agent:{}:{}", agent.id, agent.generation);
                coordination::sync_owner_wait_tx(tx, &thread, Some(&wait), now)?;
                blocker = Some(wait.reason);
            }
            let data = json!({
                "reason":candidate.reason, "kind":candidate.kind,
                "message":core::bound_chars(message,512),
                "withheld_routes_blocked":withheld_routes_blocked, "waiting_turn":candidate.turn,
                "resume_blocker":blocker, "refusal_event_seq":candidate.refusal_event_seq
            });
            let num = parse_agent_id(&agent.id)?;
            Ok(vec![insert_daemon_event(
                tx,
                now,
                HANDOFF_WAITING,
                "handoff",
                Some(num),
                Some(agent.generation),
                data,
            )?])
        })
    }
    /// The newest handoff fact for this exact generation, using the partial
    /// index so an absent handoff needs no scan of the Agent's wider journal.
    pub fn latest_handoff_event(&self, agent: &str, generation: i64) -> Result<Option<Event>> {
        self.ensure_committed_reads()?;
        let row = self
            .connection
            .query_row(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
                 FROM events INDEXED BY events_handoff_generation
                 WHERE agent = ?1 AND generation = ?2
                   AND kind IN ('handoff.queued', 'handoff.settled', 'handoff.waiting')
                 ORDER BY seq DESC LIMIT 1",
                params![parse_agent_id(agent)?, generation],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?;
        row.map(event_from_record).transpose()
    }
}

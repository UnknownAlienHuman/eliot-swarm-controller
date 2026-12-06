use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{AttentionStepReadback, MAX_DIAGNOSE_ATTENTION_STEPS};
use eliot_core::{ATTENTION_STEP_KIND, AttentionStep};

pub(super) fn process_loss_resume_intent_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    command: &str,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM events INDEXED BY events_monitoring_agent
         WHERE agent=?1 AND generation=?2 AND kind='x.user.agent.attention_step'
           AND kind IN ('session.growth', 'x.user.agent.attention_step')
           AND json_extract(data, '$.step')='resume_after_process_loss'
           AND json_extract(data, '$.command_id')=?3)",
        params![agent, generation, command],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(super) fn insert_attention_step(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    step: &AttentionStep,
    now: i64,
) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        ATTENTION_STEP_KIND,
        "observe",
        Some(agent),
        Some(generation),
        json!(step),
    )
}

fn attention_step_claimed_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    reaction: &AttentionStep,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM events
            WHERE agent = ?1 AND generation = ?2 AND kind = ?3
              AND json_extract(data, '$.incident_id') = ?4
              AND json_extract(data, '$.step') = ?5
        )",
        params![
            agent,
            generation,
            ATTENTION_STEP_KIND,
            reaction.incident_id,
            reaction.step
        ],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

impl Store {
    /// Exact command-bound notify evidence; incident text alone is not a
    /// delivery receipt because recovery and incident notices share an id.
    pub fn owner_notify_committed(&self, command_id: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM events
                    WHERE kind = 'x.user.notify'
                      AND json_extract(cause, '$.command_id') = ?1
                )",
                [command_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Read the retained timed step identity and its original incident key.
    /// The LEFT JOIN deliberately keeps the durable claim visible after its
    /// diagnostic event has aged out of event retention.
    pub fn attention_step_binding_for_turn(
        &self,
        agent: &str,
        generation: i64,
        turn: &str,
        step: &str,
        reason: Option<&str>,
    ) -> Result<Option<(Option<String>, Option<String>)>> {
        self.connection
            .query_row(
                "SELECT s.command_id, json_extract(e.data, '$.incident_id')
                 FROM turn_attention_steps s
                 LEFT JOIN events e ON e.seq = s.event_seq
                   AND e.kind = 'x.user.agent.attention_step'
                 WHERE s.agent = ?1 AND s.generation = ?2 AND s.turn_id = ?3
                   AND s.step = ?4 AND (s.incident_kind = ?5 OR s.step = 'question')",
                params![
                    parse_agent_id(agent)?,
                    generation,
                    turn,
                    step,
                    reason.unwrap_or_default()
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn claim_timed_attention_step(
        &mut self,
        agent: &str,
        generation: i64,
        reason: Option<&str>,
        reaction: &AttentionStep,
        after_question: Option<i64>,
        now: i64,
    ) -> Result<Option<Event>> {
        let turn = reaction.turn_id.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "timed attention step requires an exact turn",
            )
        })?;
        if generation < 1 || !reaction.is_bounded() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid timed attention step",
            ));
        }
        let agent = parse_agent_id(agent)?;
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if !load_agent_by_num(&tx, agent)?.is_some_and(|current| {
                current.generation == generation
                    && (reaction.step == "owner_notice"
                        || current.active_turn.as_deref() == Some(turn))
            }) {
                return Ok(None);
            }
            let event = insert_attention_step(&tx, agent, generation, reaction, now)?;
            let claimed = tx
                .execute(
                    "INSERT INTO turn_attention_steps(
                    agent, generation, turn_id, incident_kind, step,
                    event_seq, claimed_at, command_id, after_question_seq
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT DO NOTHING",
                    params![
                        agent,
                        generation,
                        turn,
                        reason.unwrap_or_default(),
                        reaction.step,
                        event.seq,
                        event.ts,
                        reaction.command_id,
                        after_question
                    ],
                )
                .map_err(sql_error!())?;
            if claimed == 0 {
                return Ok(None);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Some(event))
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Reserve one reaction before any command may be sent. A lost response
    /// leaves the retained claim in place, including across daemon restart.
    pub fn claim_attention_step(
        &mut self,
        agent: &str,
        generation: i64,
        reaction: &AttentionStep,
        now: i64,
    ) -> Result<Option<Event>> {
        if generation < 1 || !reaction.is_bounded() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid monitoring reaction",
            ));
        }
        self.ensure_writer_healthy()?;
        let result = (|| {
            let agent = parse_agent_id(agent)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = load_agent_by_num(&tx, agent)?;
            if !current.is_some_and(|current| current.generation == generation)
                || attention_step_claimed_tx(&tx, agent, generation, reaction)?
            {
                return Ok(None);
            }
            let event = insert_attention_step(&tx, agent, generation, reaction, now)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Some(event))
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Admit a reaction's command and record its step in one transaction. A
    /// refused or failed admission leaves no claim, so a later pass retries
    /// with a fresh command; an existing claim or a superseded generation
    /// returns `None` without admitting anything.
    #[allow(
        clippy::too_many_arguments,
        reason = "The admission and its claim keep their distinct inputs explicit."
    )]
    pub fn submit_claimed_attention_command(
        &mut self,
        principal: &str,
        request: SubmitCommand,
        preparation: Option<WorkspacePreparationInput>,
        restart_send: Option<&str>,
        agent: &str,
        generation: i64,
        reaction: &AttentionStep,
        now: i64,
    ) -> Result<Option<(Admission, Event)>> {
        if generation < 1
            || !reaction.is_bounded()
            || reaction.command_id.as_deref() != Some(request.id.as_str())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid monitoring reaction",
            ));
        }
        self.ensure_writer_healthy()?;
        let result = (|| {
            let agent = parse_agent_id(agent)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = load_agent_by_num(&tx, agent)?;
            if !current.is_some_and(|current| current.generation == generation)
                || attention_step_claimed_tx(&tx, agent, generation, reaction)?
            {
                return Ok(None);
            }
            let admission = Store::submit_one_command_tx(
                &tx,
                self.hierarchy_limits,
                self.capacity_policy.as_deref(),
                self.remote_manager_policy.as_deref(),
                principal,
                request.into(),
                preparation,
                None,
                None,
                None,
                restart_send,
                now,
            )?;
            let event = insert_attention_step(&tx, agent, generation, reaction, now)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Some((admission, event)))
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn recent_attention_steps(
        &self,
        agent: &str,
        turn: Option<&str>,
    ) -> Result<Vec<AttentionStepReadback>> {
        let agent_num = parse_agent_id(agent)?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT generation, ts, data FROM events INDEXED BY events_monitoring_agent
                 WHERE agent = ?1 AND generation IS NOT NULL AND kind = ?2
                   AND kind IN ('session.growth', 'x.user.agent.attention_step')
                   AND (?3 IS NULL OR json_extract(data, '$.turn_id') = ?3)
                 ORDER BY seq DESC LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let mut rows = statement
            .query(params![
                agent_num,
                ATTENTION_STEP_KIND,
                turn,
                MAX_DIAGNOSE_ATTENTION_STEPS as i64
            ])
            .map_err(sql_error!())?;
        let mut result = Vec::new();
        while let Some(row) = rows.next().map_err(sql_error!())? {
            let generation = row.get(0).map_err(sql_error!())?;
            let at = row.get(1).map_err(sql_error!())?;
            let data: String = row.get(2).map_err(sql_error!())?;
            let Ok(mut reaction) = serde_json::from_str::<AttentionStep>(&data) else {
                continue;
            };
            if !reaction.is_bounded() {
                continue;
            }
            if let Some(id) = reaction.command_id.as_deref() {
                if reaction.step == "switch_for_session_growth" {
                    if let Ok(result) = self.switch_result(id)
                        && result.from == agent
                        && result.from_generation == generation
                    {
                        reaction.outcome = command_state_name(result.state).to_owned();
                    }
                } else if let Some(command) = self.get_command(id)?
                    && ((command.target.as_deref() == Some(agent)
                        && (command.generation == Some(generation)
                            || (command.verb == "resume"
                                && command.expected_generation == Some(generation))))
                        || (reaction.step == "owner_notice"
                            && command.principal == "owner"
                            && command.verb == "notify"
                            && command.target.is_none()))
                {
                    reaction.outcome = if command.verb == "inject"
                        && command.args["point"] == "turn_safe_point"
                        && command.state == CommandState::Accepted
                    {
                        "queued"
                    } else {
                        command_state_name(command.state)
                    }
                    .to_owned();
                } else if reaction.step == "owner_notice"
                    && write_binding(&self.connection, id)?.is_some_and(
                        |(principal, method, _, _)| principal == "owner" && method == "mail.send",
                    )
                {
                    reaction.outcome = "applied".to_owned();
                }
            }
            result.push(AttentionStepReadback {
                generation,
                at,
                reaction,
            });
        }
        result.reverse();
        Ok(result)
    }
}

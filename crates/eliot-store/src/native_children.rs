//! Native-child registration on an already-authenticated producer connection.
//! The one binding retains retry identity and the producer/child association;
//! Agent and source rows remain authoritative for identity and publication.

use super::*;
use eliot_core::ErrorCode;
use eliot_core::{ChildRegistration, ChildRegistrationAck, native_child_families_for_harness};
use eliot_core::{NativeChildActivity, NativeChildActivityState};
use std::collections::{BTreeMap, BTreeSet};

pub const NATIVE_CHILD_ATTENTION_PAGE_SIZE: usize = 32;

pub(super) fn delete_agent_tree_registrations_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute("DELETE FROM native_child_registrations WHERE producer IN (SELECT id FROM deleted_agents) OR parent IN (SELECT id FROM deleted_agents) OR child IN (SELECT id FROM deleted_agents)",[])
}

macro_rules! native_open_turn_select {
    ($agent:literal, $generation:literal) => {
        concat!(
            "SELECT 1 FROM turns WHERE agent = ",
            $agent,
            " AND generation = ",
            $generation,
            " AND state IN ('running', 'unknown') LIMIT 1"
        )
    };
}
pub(super) use native_open_turn_select;
const OPEN_TURN_SQL: &str = native_open_turn_select!("?1", "?2");
// Newest progress spans all turns in the generation. The time-ordered
// index lets this stop at the first row without sorting turn activity.
macro_rules! native_progress_select {
    ($agent:literal, $generation:literal) => {
        concat!(
            "SELECT ts FROM events INDEXED BY events_native_progress_time WHERE agent = ", $agent,
            " AND generation = ", $generation,
            " AND native_id IS NOT NULL AND source NOT IN ('daemon', 'os', 'git', 'workspace_process')
              AND kind IN ('turn.started', 'turn.completed', 'message.completed',
                           'tool.started', 'tool.completed', 'request.opened', 'request.resolved', 'request.closed')
              ORDER BY ts DESC LIMIT 1"
        )
    };
}
const NATIVE_PROGRESS_SQL: &str = native_progress_select!("?1", "?2");
const NATIVE_PROGRESS_PAGE_SQL: &str = concat!(
    "SELECT (",
    native_progress_select!(
        "json_extract(request.value, '$[0]')",
        "json_extract(request.value, '$[1]')"
    ),
    ") FROM json_each(?1) AS request ORDER BY request.key"
);
const TERMINAL_ACTIVITY_SQL: &str =
    "SELECT status FROM turns WHERE agent = ?1 AND generation = ?2 AND state = 'completed'
    ORDER BY COALESCE(completed_at, started_at, 0) DESC, rowid DESC LIMIT 1";
const CHILDREN_ATTENTION_PAGE_SQL: &str = "SELECT r.child, c.generation, c.origin, c.observe_only,
    c.state IN ('stopped', 'failed', 'lost')
    FROM native_child_registrations r JOIN agents c ON c.id = r.child
    WHERE r.producer = ?1 AND r.producer_generation = ?2 AND r.child > ?3 AND r.child <= ?4
          AND r.parent = ?1 AND r.parent_generation = ?2 AND c.parent = r.parent
    ORDER BY r.child LIMIT ?5";

/// Complete direct-child counts and a bounded sample of stalled or lost children.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct NativeChildrenAttention {
    pub unfinished: usize,
    pub lost: usize,
    pub stalled: usize,
    pub children: Vec<(String, NativeChildActivity)>,
    pub children_truncated: bool,
}

impl NativeChildrenAttention {
    pub fn append(&mut self, page: Self) {
        self.unfinished += page.unfinished;
        self.lost += page.lost;
        self.stalled += page.stalled;
        let remaining = 16usize.saturating_sub(self.children.len());
        self.children
            .extend(page.children.into_iter().take(remaining));
        self.children_truncated = self.lost + self.stalled > self.children.len();
    }
}

pub struct NativeChildrenAttentionPage {
    pub summary: NativeChildrenAttention,
    /// Advances over all registered descendants, including finished/no-facts rows.
    pub next: Option<String>,
}

pub(super) fn activity(
    connection: &Connection,
    child: i64,
    generation: i64,
) -> Result<NativeChildActivity> {
    let stopped = connection
        .query_row(
            "SELECT state = 'stopped' FROM agents WHERE id = ?1 AND generation = ?2",
            params![child, generation],
            |row| row.get::<_, bool>(0),
        )
        .map_err(sql_error!())?;
    let has_open_turn = connection
        .query_row(OPEN_TURN_SQL, params![child, generation], |_| Ok(()))
        .optional()
        .map_err(sql_error!())?
        .is_some();
    let last_progress_at = native_progress(connection, child, generation)?;
    let terminal = if stopped || has_open_turn {
        None
    } else {
        connection
            .query_row(TERMINAL_ACTIVITY_SQL, params![child, generation], |row| {
                row.get(0)
            })
            .optional()
            .map_err(sql_error!())?
    };
    activity_from_facts(
        connection,
        (child, generation),
        stopped,
        has_open_turn,
        last_progress_at,
        terminal
            .as_ref()
            .map(|status: &Option<String>| status.as_deref()),
    )
}

pub(super) fn activity_from_facts(
    connection: &Connection,
    (child, generation): (i64, i64),
    stopped: bool,
    has_open_turn: bool,
    last_progress_at: Option<i64>,
    terminal: Option<Option<&str>>,
) -> Result<NativeChildActivity> {
    let state = if stopped {
        NativeChildActivityState::Stopped
    } else if has_open_turn {
        let binding: Option<(i64, i64, i64, i64)> = connection
            .query_row(
                "SELECT producer, producer_generation, parent, parent_generation
             FROM native_child_registrations WHERE child = ?1",
                [child],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let healthy = source_healthy(connection, child, generation)?
            && match binding {
                Some((producer, producer_generation, parent, parent_generation)) => {
                    source_healthy(connection, producer, producer_generation)?
                        && source_healthy(connection, parent, parent_generation)?
                }
                None => false,
            };
        if healthy {
            NativeChildActivityState::Running
        } else {
            NativeChildActivityState::Lost
        }
    } else {
        match terminal {
            Some(Some("interrupted" | "cancelled")) => NativeChildActivityState::Interrupted,
            Some(_) => NativeChildActivityState::Idle,
            None => NativeChildActivityState::Unknown,
        }
    };
    Ok(NativeChildActivity {
        state,
        has_open_turn,
        last_progress_at,
    })
}

pub(super) fn archive_blocker(connection: &Connection, agent: &Agent) -> Result<Option<String>> {
    use NativeChildActivityState::{Lost, Running, Unknown};
    let Some(state) = agent.activity.as_ref().map(|activity| activity.state) else {
        return Ok(None);
    };
    let detail = match state {
        Running => "has an open native turn. Wait for it to finish",
        Lost => "has an open native turn whose source is unavailable",
        Unknown => "has no confirmed native turn completion",
        _ => return Ok(None),
    };
    let mut message = format!("{} generation {} {detail}", agent.id, agent.generation);
    if matches!(state, Lost | Unknown) {
        let producer: Option<(i64, i64)> = connection
            .query_row(
                "SELECT r.producer, r.producer_generation FROM native_child_registrations r
                 JOIN agents p ON p.id = r.producer AND p.generation = r.producer_generation
                 WHERE r.child = ?1 AND p.state NOT IN ('stopped', 'failed', 'lost')",
                [parse_agent_id(&agent.id)?],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some((producer, generation)) = producer {
            message.push_str(&format!(
                ". To end the observation, run swarm stop {} --generation {generation}",
                format_agent_id(producer)
            ));
        }
    }
    Ok(Some(message))
}

fn source_healthy(connection: &Connection, agent: i64, generation: i64) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM source_owners o JOIN agents a
             ON a.id = o.agent AND a.generation = o.generation
             WHERE o.agent = ?1 AND o.generation = ?2 AND o.family = 'turn')
             AND NOT EXISTS(SELECT 1 FROM source_owners o LEFT JOIN source_state s
             ON s.agent = o.agent AND s.generation = o.generation AND s.source = o.source
             WHERE o.agent = ?1 AND o.generation = ?2
             AND o.family IN ('session', 'turn', 'message', 'tool', 'request')
             AND (s.state IS NULL OR s.state != 'open' OR s.health != 'ok' OR s.gap_id IS NOT NULL))",
            params![agent, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

pub(super) fn native_progress(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<i64>> {
    connection
        .prepare_cached(NATIVE_PROGRESS_SQL)
        .map_err(sql_error!())?
        .query_row(params![agent, generation], |row| row.get(0))
        .optional()
        .map_err(sql_error!())
}

/// Latest native progress for each page key, in the input page's order.
pub(super) fn native_progress_for_page(
    connection: &Connection,
    agents: &[(i64, i64)],
) -> Result<Vec<Option<i64>>> {
    if agents.is_empty() {
        return Ok(Vec::new());
    }
    let encoded = encode_json(&agents)?;
    let mut statement = connection
        .prepare_cached(NATIVE_PROGRESS_PAGE_SQL)
        .map_err(sql_error!())?;
    statement
        .query_map([encoded], |row| row.get(0))
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<_>>()
        .map_err(sql_error!())
}

fn native_delete_family_unknown() -> Error {
    Error::new(
        ErrorCode::NativeScopeUnverified,
        "registered native child cleanup custody is unverified",
    )
}

impl Store {
    /// Read only already-registered collateral artifacts of the frozen
    /// producer; observation never grants a standalone child delete.
    pub fn frozen_native_delete_artifacts(
        &self,
        producer: &Agent,
        reserved: bool,
    ) -> Result<Vec<core::api::CleanupNativeChild>> {
        self.ensure_committed_reads()?;
        let scope = producer
            .native_scope
            .as_deref()
            .ok_or_else(native_delete_family_unknown)?;
        let producer_id = parse_agent_id(&producer.id)?;
        let reference = producer
            .native_ref
            .as_deref()
            .ok_or_else(native_delete_family_unknown)?;
        let root = self
            .known_native_session_artifact(&producer.id, &format!("native:{scope}:{reference}"))?
            .ok_or_else(native_delete_family_unknown)?;
        let current = self
            .get_agent(&producer.id)?
            .ok_or_else(native_delete_family_unknown)?;
        if current.generation != producer.generation
            || current.root != producer.root
            || current.harness != producer.harness
            || current.native_scope != producer.native_scope
            || current.native_ref != producer.native_ref
            || !current.state.is_terminal()
            || current.observe_only
            || current.origin != core::AgentOrigin::Eliot
            || !self.owns_native_session(&root)?
        {
            return Err(native_delete_family_unknown());
        }
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT producer_generation, child, parent, parent_generation, request, ack
             FROM native_child_registrations
             WHERE producer=?1
             ORDER BY producer_generation, child
             LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let entries = statement
            .query_map(
                params![producer_id, core::api::MAX_CLEANUP_ITEMS as i64],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                    ))
                },
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        if entries.len() >= core::api::MAX_CLEANUP_ITEMS {
            return Err(native_delete_family_unknown());
        }
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let member_ids: BTreeSet<_> = entries
            .iter()
            .map(|(_, child, _, _, _, _)| *child)
            .collect();
        let families = native_child_families_for_harness(&producer.harness)
            .ok_or_else(native_delete_family_unknown)?;
        let mut artifacts = Vec::new();
        for (generation, child_id, stored_parent, stored_parent_generation, request, ack) in entries
        {
            if generation != producer.generation || child_id == producer_id {
                return Err(native_delete_family_unknown());
            }
            let request: ChildRegistration = decode_typed_json(&request)?;
            let ack: ChildRegistrationAck = decode_typed_json(&ack)?;
            request.validate_ack(&ack, &producer.harness, families)?;
            let parent_id = parse_agent_id(&request.parent_id)?;
            if request.native_scope != scope
                || parent_id != stored_parent
                || request.parent_generation != stored_parent_generation
                || parse_agent_id(&ack.agent.id)? != child_id
                || (parent_id != producer_id && !member_ids.contains(&parent_id))
                || (parent_id == producer_id
                    && (request.parent_generation != generation
                        || producer.native_ref.as_deref()
                            != Some(request.parent_native_ref.as_str())))
            {
                return Err(native_delete_family_unknown());
            }
            let child = self
                .get_agent(&ack.agent.id)?
                .ok_or_else(native_delete_family_unknown)?;
            require_child_binding(
                &self.connection,
                &child,
                &request,
                matches!(
                    child.state,
                    AgentState::Stopped | AgentState::Failed | AgentState::Lost
                ),
            )?;
            if child.harness != producer.harness
                || child.project != ack.agent.project
                || child.root != producer.root
                || child.depth != ack.agent.depth
                || archive_blocker(&self.connection, &child)?.is_some()
            {
                return Err(native_delete_family_unknown());
            }
            let path = format!("native:{scope}:{}", request.native_ref);
            let mut artifact = self.known_native_session_artifact(&child.id, &path)?;
            if let Some(artifact) = &mut artifact {
                let expected_state = if reserved { "unknown" } else { "registered" };
                if artifact.kind != core::api::ArtifactKind::NativeSession
                    || artifact.generation != child.generation
                    || artifact.agent != child.id
                    || artifact.project != child.project
                    || artifact.path != path
                    || artifact.identity != scope
                    || artifact.purpose != producer.harness
                    || (artifact.state != expected_state && artifact.state != "removed")
                    || !self.owns_native_session(artifact)?
                    || !self.cleanup_agent_quiescent(artifact)?
                {
                    return Err(native_delete_family_unknown());
                }
                if artifact.state == expected_state {
                    artifact.state = "registered".to_owned();
                }
            }
            artifacts.push(core::api::CleanupNativeChild {
                agent: child.id,
                generation: child.generation,
                native_ref: request.native_ref,
                artifact,
            });
        }
        Ok(artifacts)
    }

    /// Direct registered child of the authenticated parent generation.
    pub fn native_child_generation(
        &self,
        parent: &str,
        parent_generation: i64,
        child: &str,
    ) -> Result<Option<i64>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT c.generation FROM native_child_registrations r
                 JOIN agents p ON p.id=r.parent AND p.generation=r.parent_generation
                 JOIN agents c ON c.id=r.child
                 WHERE r.child=?1 AND r.parent=?2 AND r.parent_generation=?3
                       AND c.parent=p.id AND c.origin='native' AND c.observe_only=1",
                params![
                    parse_agent_id(child)?,
                    parse_agent_id(parent)?,
                    parent_generation
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn native_child_archive_blocker(&self, agent: &Agent) -> Result<Option<String>> {
        archive_blocker(&self.connection, agent)
    }

    /// A constant-time stamp for all committed activity changes in this cohort.
    pub fn native_children_revision(&self, manager: &str, generation: i64) -> Result<Option<i64>> {
        self.connection.query_row(
            "SELECT native_child_revision FROM agents WHERE id = ?1 AND generation = ?2 AND observe_only = 0",
            params![parse_agent_id(manager)?, generation], |row| row.get(0),
        ).optional().map_err(sql_error!())
    }

    /// Freeze the finite registration range before a multi-page capture.
    pub fn native_children_attention_end(
        &self,
        manager: &str,
        generation: i64,
    ) -> Result<Option<String>> {
        let end: Option<i64> = self.connection.query_row(
            "SELECT MAX(child) FROM native_child_registrations
             WHERE producer = ?1 AND producer_generation = ?2 AND parent = ?1 AND parent_generation = ?2",
            params![parse_agent_id(manager)?, generation], |row| row.get(0),
        ).map_err(sql_error!())?;
        Ok(end.map(format_agent_id))
    }

    /// One bounded page of direct children of this controlled producer.
    /// The caller releases Store and rechecks its binding between pages.
    pub fn native_children_attention_page(
        &self,
        manager: &str,
        generation: i64,
        after: Option<&str>,
        through: &str,
        now: i64,
        suspicion_ms: i64,
    ) -> Result<NativeChildrenAttentionPage> {
        let mut statement = self
            .connection
            .prepare(CHILDREN_ATTENTION_PAGE_SQL)
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    parse_agent_id(manager)?,
                    generation,
                    after.map(parse_agent_id).transpose()?.unwrap_or(0),
                    parse_agent_id(through)?,
                    NATIVE_CHILD_ATTENTION_PAGE_SIZE as i64
                ],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, bool>(3)?,
                        row.get::<_, bool>(4)?,
                    ))
                },
            )
            .map_err(sql_error!())?;
        let mut summary = NativeChildrenAttention::default();
        let mut count = 0;
        let mut last = None;
        for row in rows {
            let (child, child_generation, origin, observe_only, ended) =
                row.map_err(sql_error!())?;
            count += 1;
            last = Some(format_agent_id(child));
            // A child that ended with its parent is finished work.
            if origin != "native" || !observe_only || ended {
                continue;
            }
            let activity = activity(&self.connection, child, child_generation)?;
            // A no-facts Unknown child never opens a manager incident.
            if !matches!(
                activity.state,
                NativeChildActivityState::Running | NativeChildActivityState::Lost
            ) {
                continue;
            }
            summary.unfinished += 1;
            if !activity.needs_attention(now, suspicion_ms) {
                continue;
            }
            summary.lost += usize::from(activity.state == NativeChildActivityState::Lost);
            summary.stalled += usize::from(activity.state == NativeChildActivityState::Running);
            if summary.children.len() < 16 {
                summary.children.push((format_agent_id(child), activity));
            } else {
                summary.children_truncated = true;
            }
        }
        let next = (count == NATIVE_CHILD_ATTENTION_PAGE_SIZE && last.as_deref() != Some(through))
            .then_some(last)
            .flatten();
        Ok(NativeChildrenAttentionPage { summary, next })
    }

    pub fn native_model_progress(&self, agent: &str, generation: i64) -> Result<Option<i64>> {
        native_progress(&self.connection, parse_agent_id(agent)?, generation)
    }

    /// The host supplies the producer from its private connection, not the wire.
    pub fn register_native_child(
        &mut self,
        producer: &str,
        producer_generation: i64,
        request: ChildRegistration,
        now: i64,
    ) -> Result<Change<ChildRegistrationAck>> {
        self.ensure_writer_healthy()?;
        let result = self.register_native_child_inner(producer, producer_generation, request, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn register_native_child_inner(
        &mut self,
        producer: &str,
        producer_generation: i64,
        request: ChildRegistration,
        now: i64,
    ) -> Result<Change<ChildRegistrationAck>> {
        request.validate()?;
        let request_value = serde_json::to_value(&request).map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                "child registration could not be encoded",
            )
        })?;
        let request_json = encode_json(&request_value)?;
        if request_json.len() > MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "child registration exceeds 64 KiB",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let producer_row = require_producer(&tx, producer, producer_generation)?;
        let parent = require_parent(&tx, &producer_row, &request)?;
        let families = native_child_families_for_harness(&parent.harness).ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                format!(
                    "harness {} does not support native children",
                    parent.harness
                ),
            )
        })?;
        observer::check_nonsecret(&tx, &request_value)?;
        let producer_num = parse_agent_id(producer)?;
        let parent_num = parse_agent_id(&parent.id)?;
        let retained: Option<(String, String)> = tx
            .query_row(
                "SELECT request, ack FROM native_child_registrations
             WHERE parent = ?1 AND parent_generation = ?2 AND registration_id = ?3
                 AND producer = ?4 AND producer_generation = ?5",
                params![
                    parent_num,
                    request.parent_generation,
                    request.registration_id,
                    producer_num,
                    producer_generation
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some((retained_request, retained_ack)) = retained {
            if decode_typed_json::<ChildRegistration>(&retained_request)? != request {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "child registration id changed its binding",
                ));
            }
            let ack: ChildRegistrationAck = decode_typed_json(&retained_ack)?;
            let child =
                load_agent_by_num(&tx, parse_agent_id(&ack.agent.id)?)?.ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "registered child disappeared")
                })?;
            require_grant(
                &tx,
                producer,
                producer_generation,
                &child,
                child.generation,
                INITIAL_SOURCE,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: ack,
                events: Vec::new(),
            });
        }
        let existing: Option<bool> = tx
            .query_row(
                "SELECT c.origin = 'native' AND c.observe_only = 1 AND c.state = 'stopped'
                        AND c.parent IS ?5 AND EXISTS (
                            SELECT 1 FROM native_child_registrations r
                            WHERE r.child = c.id AND r.producer = ?3 AND r.producer_generation < ?4
                              AND r.parent = ?5 AND r.parent_generation < ?6
                        )
                 FROM agents c WHERE c.native_scope = ?1 AND c.native_ref = ?2",
                params![
                    request.native_scope,
                    request.native_ref,
                    producer_num,
                    producer_generation,
                    parent_num,
                    request.parent_generation,
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some(retired) = existing {
            let error = Error::new(
                ErrorCode::IdConflict,
                "native child subject is already registered",
            );
            // A resumed harness may use a child whose earlier observation
            // grant ended. Prove the retained identity without granting writes.
            return Err(if retired {
                error.with_where("store.native_child.retired_producer_generation")
            } else {
                error
            });
        }
        // A delayed registration can cross turn boundaries. Only the
        // producer's exact spawn-turn binding may attribute this child.
        let parent_turn_id: Option<String> = tx
            .query_row(
                "SELECT turn_id FROM turns WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
                params![
                    parent_num,
                    request.parent_generation,
                    request.parent_turn_id
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let root_num = parse_agent_id(&parent.root)?;
        let depth = parent
            .depth
            .checked_add(1)
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "native child depth overflowed"))?;
        // Existing native work is recorded without controller launch/fanout or
        // capacity admission. Shared process custody stays with the producer.
        db!(insert_observed_child(
            &tx,
            InsertObservedChildArgs {
                project: &parent.project,
                harness: &parent.harness,
                profile: &parent.profile,
                profile_snapshot: &encode_json(&parent.profile_snapshot)?,
                native_scope: &request.native_scope,
                native_ref: &request.native_ref,
                parent: parent_num,
                root: root_num,
                depth,
                created_at: now,
                chat: parent.chat,
                project_scope: parent.project_scope.as_deref(),
            },
        ));
        let child_num = tx.last_insert_rowid();
        install_stream_source_plan(&tx, child_num, 1, families, now)?;
        let child = load_agent_by_num(&tx, child_num)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "new native child disappeared"))?;
        let ack = ChildRegistrationAck {
            registration_id: request.registration_id.clone(),
            agent: child,
            source_plan: families
                .iter()
                .map(|family| ((*family).to_owned(), INITIAL_SOURCE.to_owned()))
                .collect::<BTreeMap<_, _>>(),
        };
        request.validate_ack(&ack, &parent.harness, families)?;
        let ack_json = encode_json(&ack)?;
        if ack_json.len() > MAX_PAGE_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "child acknowledgement exceeds 900 KiB",
            ));
        }
        db!(tx.execute(
            "INSERT INTO native_child_registrations
                 (producer, producer_generation, parent, parent_generation,
                  registration_id, child, request, ack, parent_turn_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                producer_num,
                producer_generation,
                parent_num,
                request.parent_generation,
                request.registration_id,
                child_num,
                request_json,
                ack_json,
                parent_turn_id
            ],
        ));
        let event = insert_daemon_event(
            &tx,
            now,
            "agent.created",
            "agent",
            Some(child_num),
            Some(1),
            json!({"agent_id": ack.agent.id, "origin": "native", "observe_only": true,
                "own_identity": false, "parent": ack.agent.parent,
                "root": ack.agent.root, "depth": ack.agent.depth}),
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change {
            value: ack,
            events: vec![event],
        })
    }

    pub fn read_native_child_source_state(
        &self,
        producer: &str,
        producer_generation: i64,
        child: &str,
        generation: i64,
        source: &str,
    ) -> Result<Value> {
        let child_row = self
            .get_agent(child)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "native child was not found"))?;
        require_grant(
            &self.connection,
            producer,
            producer_generation,
            &child_row,
            generation,
            source,
        )?;
        self.read_source_state(child, generation, source)
    }

    /// Record coverage lost on a retained child stream after the host proves
    /// that its producer exited. This grants no publication to that producer.
    pub fn record_unreplayable_child_gap(
        &mut self,
        producer: (&str, i64),
        subject: (&str, i64),
        source: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let child = require_retained_grant(&tx, producer, subject, source)?;
            let mut events = Vec::new();
            record_child_unavailable_gap_tx(
                &tx,
                producer,
                (parse_agent_id(&child.id)?, child.generation, &child.harness),
                "native child batch could not be replayed after producer exit",
                now,
                &mut events,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Retire observation supplied by one exact private producer connection.
    /// The host calls this after draining on producer loss/stop, never merely
    /// because the parent's turn completed. A retained generation can clean up
    /// after its producer became terminal or advanced; this grants no publication.
    pub fn mark_native_children_unavailable(
        &mut self,
        producer: &str,
        producer_generation: i64,
        reason: &str,
        reader_closed: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            require_nonempty(reason, "native child unavailable reason")?;
            let producer_num = parse_agent_id(producer)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = load_agent_by_num(&tx, producer_num)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "native child producer was not found")
            })?;
            if producer_generation <= 0 || producer_generation > current.generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "native child cleanup producer generation does not exist",
                ));
            }
            if native_child_families_for_harness(&current.harness).is_none() {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    format!(
                        "native child producer harness {} is not supported",
                        current.harness
                    ),
                ));
            }
            observer::check_nonsecret(&tx, &json!(reason))?;
            let registrations = {
                let mut statement = tx
                    .prepare(
                        "SELECT child, ack FROM native_child_registrations
                     WHERE producer = ?1 AND producer_generation = ?2 ORDER BY child",
                    )
                    .map_err(sql_error!())?;
                let rows = statement
                    .query_map(params![producer_num, producer_generation], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(sql_error!())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            let mut events = Vec::new();
            for (child_num, ack) in registrations {
                mark_one_native_child_unavailable_tx(
                    &tx,
                    (producer, producer_generation),
                    (child_num, &ack),
                    reason,
                    reader_closed,
                    now,
                    &mut events,
                )?;
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub(crate) fn recover_lost_native_children_tx(
        tx: &Transaction<'_>,
        adopted_producers: &[(i64, i64)],
        now: i64,
        events: &mut Vec<Event>,
    ) -> Result<()> {
        // Only an exact Runtime adoption retains its child observation grant.
        // The old producer connections cannot publish into this daemon, but
        // the adopted Runtime can reattach and replay its retained child frames.
        let keys = {
            let mut statement = tx.prepare("SELECT DISTINCT producer, producer_generation FROM native_child_registrations ORDER BY producer, producer_generation").map_err(sql_error!())?;
            let rows = statement
                .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))
                .map_err(sql_error!())?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?
        };
        for (producer_num, producer_generation) in keys {
            if adopted_producers
                .binary_search(&(producer_num, producer_generation))
                .is_ok()
            {
                continue;
            }
            let producer = format_agent_id(producer_num);
            let registrations = {
                let mut statement = tx.prepare("SELECT child, ack FROM native_child_registrations WHERE producer = ?1 AND producer_generation = ?2 ORDER BY child").map_err(sql_error!())?;
                let rows = statement
                    .query_map(params![producer_num, producer_generation], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(sql_error!())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            for (child_num, ack) in registrations {
                mark_one_native_child_unavailable_tx(
                    tx,
                    (&producer, producer_generation),
                    (child_num, &ack),
                    "daemon_restart",
                    true,
                    now,
                    events,
                )?;
            }
        }
        Ok(())
    }
}

/// The typed reason a native child settles with when its producer generation ends.
pub const ENDED_WITH_PARENT: &str = "ended_with_parent";

/// End a child's observation when its exact producer generation ends.
/// Running turns become `unknown`; the child lifecycle records only the end
/// of observation. The producer's reader retirement closes its source rows.
/// `producer` narrows the sweep to one producer generation; `None` sweeps every
/// retained registration (restart recovery).
pub(crate) fn end_native_children_with_parent_tx(
    tx: &Transaction<'_>,
    producer: Option<(i64, i64)>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let (producer_num, producer_generation) = producer.unzip();
    let rows = {
        let mut statement = tx
            .prepare(
                "SELECT r.child, r.ack, c.generation, r.producer, r.producer_generation, p.generation, p.state
                 FROM native_child_registrations r
                 JOIN agents c ON c.id = r.child
                 JOIN agents p ON p.id = r.producer
                 WHERE c.state = 'unknown' AND c.origin = 'native' AND c.observe_only = 1
                   AND (p.generation != r.producer_generation
                        OR p.state IN ('stopped', 'failed', 'lost'))
                   AND (?1 IS NULL OR (r.producer = ?1 AND r.producer_generation = ?2))
                 ORDER BY r.child",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![producer_num, producer_generation], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, String>(6)?,
                ))
            })
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?
    };
    for (
        child,
        ack_json,
        current_child_generation,
        producer,
        producer_generation,
        current_producer_generation,
        state,
    ) in rows
    {
        let ack: ChildRegistrationAck = decode_typed_json(&ack_json)?;
        let registered_child = parse_agent_id(&ack.agent.id)?;
        if registered_child != child || ack.agent.generation <= 0 {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "native child retirement registration binding changed",
            ));
        }
        let generation = ack.agent.generation;
        // A retained registration must never settle a later generation that
        // happens to reuse the same Agent row.
        if current_child_generation != generation {
            continue;
        }
        // The producer's end of exactly this generation; a later generation
        // says only that this one is over.
        let producer_state = if current_producer_generation == producer_generation {
            state
        } else {
            "superseded".to_owned()
        };
        let running = {
            let mut statement = tx
                .prepare(
                    "SELECT turn_id FROM turns WHERE agent = ?1 AND generation = ?2
                     AND state = 'running' ORDER BY turn_id",
                )
                .map_err(sql_error!())?;
            let rows = statement
                .query_map(params![child, generation], |row| row.get::<_, String>(0))
                .map_err(sql_error!())?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?
        };
        for turn_id in running {
            db!(mark_running_native_child_turn_unknown(
                tx, child, generation, &turn_id
            ));
            events.push(insert_daemon_event(
                tx,
                now,
                "turn.unknown",
                "turn",
                Some(child),
                Some(generation),
                json!({"turn_id": turn_id, "reason": ENDED_WITH_PARENT}),
            )?);
        }
        let changed = db!(stop_observed_child(tx, now, child, generation));
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "native child changed while it ended with its parent",
            ));
        }
        // Source rows stay with the producer's retirement, which owns the
        // reader-closure proof (`mark_native_children_unavailable`).
        events.push(insert_daemon_event(
            tx,
            now,
            "agent.stopped",
            "agent",
            Some(child),
            Some(generation),
            json!({
                "agent_id": format_agent_id(child),
                "reason": ENDED_WITH_PARENT,
                "producer": format_agent_id(producer),
                "producer_generation": producer_generation,
                "producer_state": producer_state,
            }),
        )?);
    }
    Ok(())
}

fn mark_one_native_child_unavailable_tx(
    tx: &Transaction<'_>,
    producer: (&str, i64),
    registration: (i64, &str),
    reason: &str,
    reader_closed: bool,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let (producer, producer_generation) = producer;
    let (child_num, ack_json) = registration;
    let ack: ChildRegistrationAck = decode_typed_json(ack_json)?;
    let child = load_agent_by_num(tx, child_num)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "registered native child disappeared",
        )
    })?;
    if parse_agent_id(&ack.agent.id)? != child_num
        || ack.agent.generation <= 0
        || ack.agent.generation > child.generation
        || child.origin != core::AgentOrigin::Native
        || !child.observe_only
        || child.own_identity
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native child cleanup binding changed",
        ));
    }
    let generation = ack.agent.generation;
    record_child_unavailable_gap_tx(
        tx,
        (producer, producer_generation),
        (child_num, generation, &child.harness),
        reason,
        now,
        events,
    )?;
    let running = {
        let mut statement = tx.prepare("SELECT turn_id FROM turns WHERE agent = ?1 AND generation = ?2 AND state = 'running' ORDER BY turn_id").map_err(sql_error!())?;
        let rows = statement
            .query_map(params![child_num, generation], |row| {
                row.get::<_, String>(0)
            })
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?
    };
    for turn_id in running {
        let changed = db!(mark_running_native_child_turn_unknown(
            tx, child_num, generation, &turn_id
        ));
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "native child running turn changed during unavailable commit",
            ));
        }
        events.push(insert_daemon_event(
            tx,
            now,
            "turn.unknown",
            "turn",
            Some(child_num),
            Some(generation),
            json!({"turn_id":turn_id,"reason":reason}),
        )?);
    }
    events.extend(source_handoff::native_unavailable_tx(
        tx,
        child_num,
        generation,
        reader_closed,
        now,
    )?);
    Ok(())
}

fn record_child_unavailable_gap_tx(
    tx: &Transaction<'_>,
    producer: (&str, i64),
    child: (i64, i64, &str),
    reason: &str,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let (producer, producer_generation) = producer;
    let (child, generation, child_harness) = child;
    let state = load_source_state(tx, child, generation, INITIAL_SOURCE)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "registered child stream disappeared",
        )
    })?;
    let gap_id = format!(
        "native-child-producer-unavailable:{producer}:{producer_generation}:{child}:{generation}"
    );
    if state.gap_id.as_deref() == Some(gap_id.as_str()) {
        if state.gap_seq.is_none_or(|seq| seq <= 0) || state.gap_digest.is_none() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "native child unavailable gap acknowledgement is missing",
            ));
        }
        // The first loss reason/from boundary stays canonical when an unknown
        // reader later becomes confirmed closed, even if its diagnostic changes.
        return Ok(());
    }
    let allowed = native_child_families_for_harness(child_harness).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "native child harness has no observation grant",
        )
    })?;
    let mut families = allowed.to_vec();
    families.sort_unstable();
    let mut data = json!({
        "gap_id":gap_id, "agent_id":format_agent_id(child), "generation":generation,
        "source":INITIAL_SOURCE, "families":families, "reason":reason,
        "from":state.cursor, "to":null,
    });
    if encode_json(&data)?.len() > MAX_EVENT_BYTES {
        // An oversized cursor cannot prevent recording the loss of coverage.
        data["from"] = Value::Null;
        if encode_json(&data)?.len() > MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "native child unavailable gap exceeds 64 KiB",
            ));
        }
    }
    let from = data["from"].as_str().map(str::to_owned);
    let digest = canonical::digest(&data)?;
    let event = insert_daemon_event(
        tx,
        now,
        "source.gap",
        "source",
        Some(child),
        Some(generation),
        data,
    )?;
    let changed = db!(source_state::record_child_gap(
        tx,
        source_state::OpenEndedGap {
            id: &gap_id,
            digest: digest.as_slice(),
            from: from.as_deref(),
            seq: event.seq,
            updated_at: now,
            agent: child,
            generation,
            source: INITIAL_SOURCE,
        }
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native child stream changed during unavailable commit",
        ));
    }
    events.push(event);
    Ok(())
}

fn require_producer(connection: &Connection, producer: &str, generation: i64) -> Result<Agent> {
    let row = load_agent_by_num(connection, parse_agent_id(producer)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "native child producer was not found"))?;
    if generation <= 0 || row.generation != generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "native child producer generation changed",
        ));
    }
    observer::require_controlled(&row)?;
    if native_child_families_for_harness(&row.harness).is_none()
        || !row.own_identity
        || row.is_terminal()
        || row.native_scope.is_none()
        || row.native_ref.is_none()
        || load_source_state(
            connection,
            parse_agent_id(producer)?,
            generation,
            INITIAL_SOURCE,
        )?
        .is_none_or(|state| state.state != "open")
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "native child requires a live bound producer",
        ));
    }
    Ok(row)
}

fn require_parent(
    connection: &Connection,
    producer: &Agent,
    request: &ChildRegistration,
) -> Result<Agent> {
    let parent =
        load_agent_by_num(connection, parse_agent_id(&request.parent_id)?)?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "native child's immediate parent was not found",
            )
        })?;
    if parent.generation != request.parent_generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "native child's immediate parent generation changed",
        ));
    }
    if parent.native_scope.as_deref() != Some(request.native_scope.as_str())
        || producer.native_scope.as_deref() != Some(request.native_scope.as_str())
        || parent.native_ref.as_deref() != Some(request.parent_native_ref.as_str())
        || parent.harness != producer.harness
        || native_child_families_for_harness(&parent.harness).is_none()
        || parent.root != producer.root
        || request.native_ref == producer.native_ref.as_deref().unwrap_or_default()
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native child immediate-parent provenance differs",
        ));
    }
    if parent.id != producer.id {
        let binding =
            registration_for_child(connection, (&producer.id, producer.generation), &parent)?;
        require_child_identity(connection, &parent, &binding)?;
    }
    Ok(parent)
}

fn registration_for_child(
    connection: &Connection,
    producer: (&str, i64),
    child: &Agent,
) -> Result<ChildRegistration> {
    let request: Option<String> = connection
        .query_row(
            "SELECT request FROM native_child_registrations
         WHERE producer = ?1 AND producer_generation = ?2 AND child = ?3",
            params![
                parse_agent_id(producer.0)?,
                producer.1,
                parse_agent_id(&child.id)?
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let request = request.ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "child is not bound to this producer generation",
        )
    })?;
    decode_typed_json(&request)
}

/// Backup receipts can outlive the producer's live grant and open source.
pub(super) fn require_retained_grant(
    connection: &Connection,
    producer: (&str, i64),
    (child_id, generation): (&str, i64),
    source: &str,
) -> Result<Agent> {
    let child = load_agent_by_num(connection, parse_agent_id(child_id)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "retained native child was not found"))?;
    let request = registration_for_child(connection, producer, &child)?;
    if child.origin != core::AgentOrigin::Native
        || !child.observe_only
        || child.generation != generation
        || child.native_scope.as_deref() != Some(&request.native_scope)
        || child.native_ref.as_deref() != Some(&request.native_ref)
        || source != INITIAL_SOURCE
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "retained native child source identity differs",
        ));
    }
    Ok(child)
}

fn require_child_identity(
    connection: &Connection,
    child: &Agent,
    request: &ChildRegistration,
) -> Result<()> {
    require_child_binding(
        connection,
        child,
        request,
        child.state == AgentState::Unknown,
    )
}

fn require_child_binding(
    connection: &Connection,
    child: &Agent,
    request: &ChildRegistration,
    state_matches: bool,
) -> Result<()> {
    let parent =
        load_agent_by_num(connection, parse_agent_id(&request.parent_id)?)?.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "registered native parent disappeared",
            )
        })?;
    if parent.generation != request.parent_generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "registered native parent generation changed",
        ));
    }
    if child.origin != core::AgentOrigin::Native
        || !child.observe_only
        || child.own_identity
        || child.generation != 1
        || !state_matches
        || child.control != AgentControl::Slf
        || child.harness != parent.harness
        || child.native_scope.as_deref() != Some(request.native_scope.as_str())
        || child.native_ref.as_deref() != Some(request.native_ref.as_str())
        || child.parent.as_deref() != Some(parent.id.as_str())
        || child.root != parent.root
        || parent.depth.checked_add(1) != Some(child.depth)
        || parent.native_scope.as_deref() != Some(request.native_scope.as_str())
        || parent.native_ref.as_deref() != Some(request.parent_native_ref.as_str())
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "registered native child identity changed",
        ));
    }
    Ok(())
}

pub(super) fn require_grant(
    connection: &Connection,
    producer: &str,
    producer_generation: i64,
    child: &Agent,
    generation: i64,
    source: &str,
) -> Result<()> {
    let producer = require_producer(connection, producer, producer_generation)?;
    if child.generation != generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "native child source generation changed",
        ));
    }
    let request = registration_for_child(connection, (&producer.id, producer.generation), child)?;
    require_parent(connection, &producer, &request)?;
    require_child_identity(connection, child, &request)?;
    if source != INITIAL_SOURCE {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "native child only publishes its registered stream",
        ));
    }
    let expected_families = native_child_families_for_harness(&child.harness).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "native child harness has no observation grant",
        )
    })?;
    let mut owners = connection
        .prepare(
            "SELECT family, source, mechanism FROM source_owners WHERE agent = ?1 AND generation = ?2",
        )
        .map_err(sql_error!())?;
    let owners = owners
        .query_map(params![parse_agent_id(&child.id)?, generation], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    if owners.len() != expected_families.len()
        || owners.iter().any(|(family, owner, mechanism)| {
            !expected_families.contains(&family.as_str())
                || owner != INITIAL_SOURCE
                || mechanism != "stream"
        })
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native child source plan changed",
        ));
    }
    Ok(())
}

pub(super) fn require_families(families: &[String]) -> Result<()> {
    if families
        .iter()
        .any(|family| !core::api::HarnessCapabilities::is_native_child_family(family))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "family is outside the native child observation grant",
        ));
    }
    Ok(())
}

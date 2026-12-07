//! SQL ownership for durable source-state writes.

use rusqlite::{Connection, Params};

pub(super) enum SourceStateWrite {
    CloseOsAfterCapacityRelease,
    CloseNonNativeForResume,
    CloseOsAfterCustodyResolution,
    RecordGitRestartGap,
    SetGitSourceStatus,
    AdvanceGitCursor,
    RecordGitObservationGap,
    StaleObserveOnlyAtRestart,
    StaleNativeAtRestart,
    OpenProcessSource,
    SetProcessSourceStatus,
    OpenGitSource,
    CloseWorkspaceProcessSource,
    OpenInitialSource,
    OpenStreamSource,
    CloseUnspawnedStartSources,
    CloseLostSources,
    CloseFailedSources,
    CloseStoppedSources,
    RecordChildGap,
    StaleObservedSources,
    UpdateObservedHealth,
    AdvanceProcessSourceSeq,
    RecordSourceGap,
    CommitBatchReceipt,
    RecordHandoffGap,
    OpenHandoffSuccessor,
    RecordHandoffReceipt,
    CloseHandoffPredecessor,
    MarkHandoffSourceStale,
    RecordHandoffUnavailableGap,
    OpenNativeInitialSource,
}

impl SourceStateWrite {
    fn sql(self) -> &'static str {
        match self {
            Self::CloseOsAfterCapacityRelease => "UPDATE source_state SET state = 'closed', updated_at = ?1
                 WHERE agent = ?2 AND generation = ?3 AND source = 'os' AND state = 'open'",
            Self::CloseNonNativeForResume => "UPDATE source_state SET state = 'closed', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND state = 'open' AND source NOT IN ('os', 'git', 'workspace_process')",
            Self::CloseOsAfterCustodyResolution => "UPDATE source_state SET state='closed',updated_at=?1
         WHERE agent=?2 AND generation=?3 AND source='os' AND state='open'",
            Self::RecordGitRestartGap => "UPDATE source_state SET gap_id=?1,gap_digest=?2,gap_from=?3,gap_to=?4,gap_seq=?5
             WHERE agent=?6 AND generation=?7 AND source='git'
               AND gap_id IS NULL AND gap_digest IS NULL AND gap_from IS NULL
               AND gap_to IS NULL AND gap_seq IS NULL",
            Self::SetGitSourceStatus => "UPDATE source_state SET state = ?1, health = ?2, updated_at = ?3
         WHERE agent = ?4 AND generation = ?5 AND source = 'git'",
            Self::AdvanceGitCursor => "UPDATE source_state SET cursor = ?1, last_store_seq = COALESCE(?2, last_store_seq), updated_at = ?3
                 WHERE agent = ?4 AND generation = ?5 AND source = 'git'",
            Self::RecordGitObservationGap => "UPDATE source_state SET gap_id = ?1, gap_digest = ?2, gap_from = ?3,
             gap_to = ?4, gap_seq = ?5 WHERE agent = ?6 AND generation = ?7 AND source = 'git'",
            Self::StaleObserveOnlyAtRestart => "UPDATE source_state SET health = 'stale', updated_at = ?1 WHERE state = 'open'
             AND EXISTS(SELECT 1 FROM agents a WHERE a.id = source_state.agent AND a.observe_only = 1)",
            Self::StaleNativeAtRestart => "UPDATE source_state SET health = 'stale', updated_at = ?1
             WHERE source IN ('os', 'git', 'workspace_process') AND state = 'open'
               AND (source <> 'os' OR agent NOT IN (SELECT value FROM json_each(?2)))",
            Self::OpenProcessSource => "INSERT INTO source_state(agent, generation, source, state, health, updated_at)
                     VALUES (?1, ?2, ?3, 'open', 'ok', ?4)",
            Self::SetProcessSourceStatus => "UPDATE source_state SET state = ?1, health = ?2, updated_at = ?3
                 WHERE agent = ?4 AND generation = ?5 AND source = ?6",
            Self::OpenGitSource => "INSERT INTO source_state(agent, generation, source, state, health, updated_at)
                     VALUES (?1, ?2, 'git', 'open', 'ok', ?3)",
            Self::CloseWorkspaceProcessSource => "UPDATE source_state SET state = ?1, health = ?2, updated_at = ?3
         WHERE agent = ?4 AND generation = ?5 AND source = 'workspace_process' AND state = 'open'",
            Self::OpenInitialSource => "INSERT INTO source_state(agent, generation, source, state, health, updated_at)
         VALUES (?1, ?2, ?3, 'open', 'ok', ?4)",
            Self::OpenStreamSource => "INSERT INTO source_state(agent, generation, source, state, health, updated_at)
         VALUES (?1, ?2, ?3, 'open', 'ok', ?4)",
            Self::CloseUnspawnedStartSources => "UPDATE source_state SET state='closed', health='error', updated_at=?1
                WHERE agent=?2 AND generation=?3 AND source NOT IN ('git','workspace_process')",
            Self::CloseLostSources => "UPDATE source_state SET state = 'closed', health = 'stale', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
            Self::CloseFailedSources => "UPDATE source_state SET state = 'closed', health = 'error', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
            Self::CloseStoppedSources => "UPDATE source_state SET state = 'closed', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
            Self::RecordChildGap => "UPDATE source_state SET gap_id = ?1, gap_digest = ?2, gap_from = ?3,
             gap_to = NULL, gap_seq = ?4, updated_at = ?5
         WHERE agent = ?6 AND generation = ?7 AND source = ?8",
            Self::StaleObservedSources => "UPDATE source_state SET health = 'stale', updated_at = ?1 WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('daemon','os','git','workspace_process') AND state = 'open'",
            Self::UpdateObservedHealth => "UPDATE source_state SET health = ?1, updated_at = ?2
             WHERE agent = ?3 AND generation = ?4 AND source = ?5 AND state = 'open'",
            Self::AdvanceProcessSourceSeq => "UPDATE source_state SET last_store_seq = COALESCE(?1, last_store_seq), updated_at = ?2
             WHERE agent = ?3 AND generation = ?4 AND source = ?5",
            Self::RecordSourceGap => "UPDATE source_state
                 SET gap_id = ?1, gap_digest = ?2, gap_from = ?3, gap_to = ?4,
                     gap_seq = ?5, updated_at = ?6
                 WHERE agent = ?7 AND generation = ?8 AND source = ?9",
            Self::CommitBatchReceipt => "UPDATE source_state
             SET cursor = ?1, last_store_seq = COALESCE(NULLIF(?2, 0), last_store_seq), last_batch_id = ?3,
                 last_batch_digest = ?4, last_batch_first_seq = ?5,
                 last_batch_last_seq = ?6, state = ?7, updated_at = ?8,
                 last_batch_dropped = ?12, last_batch_replay = ?13
             WHERE agent = ?9 AND generation = ?10 AND source = ?11",
            Self::RecordHandoffGap => "UPDATE source_state SET gap_id = ?1, gap_digest = ?2, gap_from = ?3, gap_to = ?4,
                     gap_seq = ?5, updated_at = ?6 WHERE agent = ?7 AND generation = ?8 AND source = ?9",
            Self::OpenHandoffSuccessor => "INSERT INTO source_state(agent,generation,source,state,health,updated_at)
                 VALUES (?1,?2,?3,'open','ok',?4)",
            Self::RecordHandoffReceipt => "UPDATE source_state SET last_handoff_digest = ?1, last_handoff = ?2, updated_at = ?3
             WHERE agent = ?4 AND generation = ?5 AND source = ?6 AND state = 'open'",
            Self::CloseHandoffPredecessor => "UPDATE source_state SET state = 'closed', updated_at = ?1
                 WHERE agent = ?2 AND generation = ?3 AND source = ?4 AND state = 'open'",
            Self::MarkHandoffSourceStale => "UPDATE source_state SET health = 'stale', state = ?1, updated_at = ?2
                 WHERE agent = ?3 AND generation = ?4 AND source = ?5",
            Self::RecordHandoffUnavailableGap => "UPDATE source_state SET gap_id = ?1, gap_digest = ?2, gap_from = ?3,
             gap_to = NULL, gap_seq = ?4, updated_at = ?5
             WHERE agent = ?6 AND generation = ?7 AND source = ?8 AND state = 'open'",
            Self::OpenNativeInitialSource => "INSERT INTO source_state(agent, generation, source, state, health, updated_at)
                 VALUES (?1, ?2, ?3, 'open', 'ok', ?4)",
        }
    }
}

pub(super) fn execute<P: Params>(
    connection: &Connection,
    write: SourceStateWrite,
    params: P,
) -> rusqlite::Result<usize> {
    connection.execute(write.sql(), params)
}

pub(super) fn delete_agent_tree_rows(connection: &Connection) -> rusqlite::Result<usize> {
    connection.execute(
        "DELETE FROM source_state WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

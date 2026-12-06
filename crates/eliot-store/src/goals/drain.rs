//! Read-only retirement gate for the legacy Agent Goal driver.
use super::*;

impl Store {
    /// Read one SQLite snapshot of every durable Goal work source that can
    /// still launch, continue, or retain Goal-owned process custody.
    pub fn goal_retirement_status(&self) -> Result<core::api::GoalRetirementStatus> {
        self.ensure_committed_reads()?;
        // Goal Clear removes the cycle when it admits the auditor's Stop.
        // Use the same frozen profile marker as Agent::is_goal_auditor.
        let row = self
            .connection
            .query_row(
                "WITH
                 goal_auditors AS (
                     SELECT id, state, capacity_generation FROM agents
                      WHERE json_type(profile_snapshot, '$.goal_audit_read_only')='true'
                 ),
                 goal_command_refs(id, kind, require_presence) AS (
                     SELECT json_extract(state, '$.last_continuation_command_id'), 'continuation',
                            CASE WHEN COALESCE(json_extract(state, '$.status'), 'unknown')
                                      NOT IN ('completed','cleared') THEN 1 ELSE 0 END
                       FROM goals
                      WHERE mode='eliot'
                        AND json_type(state, '$.last_continuation_command_id')='text'
                     UNION ALL
                     SELECT json_extract(state, '$.audit_cycle.launch_command'), 'audit', 1
                       FROM goals
                      WHERE mode='eliot'
                        AND json_type(state, '$.audit_cycle.launch_command')='text'
                     UNION ALL
                     SELECT json_extract(state, '$.audit_cycle.stop_command'), 'audit', 1
                       FROM goals
                      WHERE mode='eliot'
                        AND json_type(state, '$.audit_cycle.stop_command')='text'
                     UNION ALL
                     SELECT json_extract(state, '$.audit_cycle.switch_command'), 'audit', 1
                       FROM goals
                      WHERE mode='eliot'
                        AND json_type(state, '$.audit_cycle.switch_command')='text'
                     UNION ALL
                     SELECT c.id, 'audit', 0
                       FROM goal_auditors a JOIN commands c ON c.target=a.id
                      WHERE c.verb='stop'
                        AND c.state IN ('accepted','queued','dispatched','unknown')
                     UNION ALL
                     SELECT json_extract(result, '$.outcome.Finished.command_id'), 'continuation', 0
                       FROM writes
                      WHERE method='goal.round'
                        AND json_type(result, '$.outcome.Finished.command_id')='text'
                 ),
                 counts AS (
                     SELECT
                       (SELECT COUNT(*) FROM launch_intents q
                          LEFT JOIN writes w ON w.id=q.id
                         WHERE (w.id IS NULL
                                OR (w.method='launch.enqueue'
                                    AND COALESCE(json_extract(w.result, '$.state'), 'unknown')
                                        NOT IN ('admitted','rejected')))
                           AND COALESCE(json_extract(q.request, '$.args.plain_agent_launch'), 0) <> 1
                       ) AS legacy_launch_intents_without_plain,
                       (SELECT COUNT(*) FROM commands
                         WHERE verb='launch'
                           AND state IN ('accepted','queued','dispatched','unknown')
                           AND (json_type(args, '$._project_check_goal') IS NOT NULL
                                OR json_type(args, '$.goal') IS NOT NULL
                                OR json_type(args, '$.assignment.goal') IS NOT NULL
                                OR json_type(args, '$.goal_audit_source') IS NOT NULL)
                       ) AS frozen_goal_launch_commands,
                       (SELECT COUNT(*) FROM goals
                         WHERE mode='eliot'
                           AND COALESCE(json_extract(state, '$.status'), 'unknown')
                               NOT IN ('completed','cleared')
                       ) AS live_goals,
                       (SELECT COUNT(*) FROM writes w
                         WHERE w.method='goal.round'
                           AND json_extract(w.result, '$.outcome')='Running'
                           AND NOT EXISTS (
                               SELECT 1 FROM goal_markers m
                                WHERE m.mode='eliot'
                                  AND 'a' || m.agent=json_extract(w.result, '$.request.agent')
                                  AND m.generation=json_extract(w.result, '$.generation')
                                  AND m.revision=json_extract(w.result, '$.revision')
                                  AND m.holder=json_extract(w.result, '$.holder')
                                  AND m.state='unknown' AND m.custody_closed=1
                                  AND ((m.round_key_kind='idle'
                                        AND m.round_key=json_extract(w.result, '$.key.Idle'))
                                    OR (m.round_key_kind='slot'
                                        AND m.round_key=json_extract(w.result, '$.key.Slot')))
                           )
                       ) AS pending_goal_rounds,
                       (SELECT COUNT(*) FROM writes
                         WHERE method='goal.round'
                           AND (json_type(result, '$.outcome') IS NULL
                                OR NOT (json_extract(result, '$.outcome')='Running'
                                        OR (json_type(result, '$.outcome')='object'
                                            AND (json_type(result, '$.outcome.Finished')='object'
                                                 OR json_type(result, '$.outcome.Failed')='object'))))
                       ) AS unknown_goal_round_records,
                       (SELECT COUNT(*) FROM goal_markers m
                         WHERE m.state='running' OR (m.state='unknown' AND (
                             m.custody_closed=0 OR EXISTS (
                                 SELECT 1 FROM processes p
                                  WHERE p.state IN ('running','unknown')
                                    AND p.owner IN ('agent:a' || m.agent || '#' || m.generation,
                                                    'workspace:a' || m.agent || '#' || m.generation)
                             )
                         ))
                       ) AS unsettled_goal_markers,
                       (SELECT COUNT(DISTINCT r.id) FROM goal_command_refs r
                          JOIN commands c ON c.id=r.id
                         WHERE r.kind='continuation'
                           AND c.state IN ('accepted','queued','dispatched','unknown')
                       ) AS goal_continuation_commands,
                       (SELECT COUNT(*) FROM goals
                         WHERE mode='eliot'
                           AND json_extract(state, '$.audit_cycle.phase')
                               IN ('launch_pending','audit_running','audit_complete')
                       ) AS pending_goal_audit_cycles,
                       (SELECT COUNT(*) FROM goals g
                          JOIN agents a ON a.id=g.agent AND a.generation=g.generation
                         WHERE g.mode='eliot'
                           AND json_extract(g.state, '$.status')='blocked'
                           AND json_extract(g.state, '$.blocked_reason')
                               IN ('round_budget','turn_limit','no_progress','escalation_refused')
                           AND json_extract(g.state, '$.audit_cycle.switch_command') IS NULL
                           AND COALESCE(json_extract(g.state, '$.audit_cycle.phase'), 'launch_pending')
                               IN ('launch_pending','audit_running','audit_complete')
                           AND (json_extract(g.state, '$.audit_cycle.generation') IS NULL
                                OR (json_extract(g.state, '$.audit_cycle.generation')=g.generation
                                    AND json_extract(g.state, '$.audit_cycle.revision')=g.revision))
                       ) AS audit_eligible_goals,
                       (SELECT COUNT(DISTINCT r.id) FROM goal_command_refs r
                          JOIN commands c ON c.id=r.id
                         WHERE r.kind='audit'
                           AND c.state IN ('accepted','queued','dispatched','unknown')
                       ) AS goal_audit_commands,
                       (SELECT COUNT(*) FROM goals
                         WHERE mode='eliot'
                           AND (json_type(state, '$.status') IS NULL
                                OR json_extract(state, '$.status') NOT IN
                                   ('active','paused','blocked','completed','cleared')
                                OR (json_type(state, '$.audit_cycle') IS NOT NULL
                                    AND json_type(state, '$.audit_cycle') <> 'object')
                                OR (json_type(state, '$.last_continuation_command_id') IS NOT NULL
                                    AND json_type(state, '$.last_continuation_command_id') <> 'text')
                                OR (json_type(state, '$.audit_cycle.launch_command') IS NOT NULL
                                    AND json_type(state, '$.audit_cycle.launch_command') <> 'text')
                                OR (json_type(state, '$.audit_cycle.stop_command') IS NOT NULL
                                    AND json_type(state, '$.audit_cycle.stop_command') <> 'text')
                                OR (json_type(state, '$.audit_cycle.switch_command') IS NOT NULL
                                    AND json_type(state, '$.audit_cycle.switch_command') <> 'text'))
                       ) AS unknown_goal_states,
                       (SELECT COUNT(*) FROM goal_command_refs r
                          LEFT JOIN commands c ON c.id=r.id
                         WHERE r.require_presence=1 AND c.id IS NULL
                       ) AS missing_goal_commands,
                       (SELECT COUNT(*) FROM goal_auditors a
                         WHERE a.state IN ('starting','idle','busy','waiting')
                            OR a.capacity_generation IS NOT NULL
                            OR EXISTS (
                                SELECT 1 FROM processes p
                                 WHERE p.state IN ('running','unknown')
                                   AND (p.owner GLOB ('agent:a' || a.id || '#*')
                                        OR p.owner GLOB ('workspace:a' || a.id || '#*'))
                            )
                       ) AS goal_auditor_custody
                 )
                 SELECT legacy_launch_intents_without_plain, frozen_goal_launch_commands,
                        live_goals, pending_goal_rounds, unsettled_goal_markers,
                        unknown_goal_round_records,
                        goal_continuation_commands, pending_goal_audit_cycles,
                        audit_eligible_goals, goal_audit_commands, unknown_goal_states,
                        missing_goal_commands, goal_auditor_custody
                   FROM counts",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(7)?,
                        row.get::<_, i64>(8)?,
                        row.get::<_, i64>(9)?,
                        row.get::<_, i64>(10)?,
                        row.get::<_, i64>(11)?,
                        row.get::<_, i64>(12)?,
                    ))
                },
            )
            .map_err(sql_error!())?;
        let counts = [
            row.0, row.1, row.2, row.3, row.4, row.5, row.6, row.7, row.8, row.9, row.10, row.11,
            row.12,
        ];
        let mut status = core::api::GoalRetirementStatus {
            legacy_launch_intents_without_plain: row.0.max(0) as u64,
            frozen_goal_launch_commands: row.1.max(0) as u64,
            live_goals: row.2.max(0) as u64,
            pending_goal_rounds: row.3.max(0) as u64,
            unsettled_goal_markers: row.4.max(0) as u64,
            unknown_goal_round_records: row.5.max(0) as u64,
            goal_continuation_commands: row.6.max(0) as u64,
            pending_goal_audit_cycles: row.7.max(0) as u64,
            audit_eligible_goals: row.8.max(0) as u64,
            goal_audit_commands: row.9.max(0) as u64,
            unknown_goal_states: row.10.max(0) as u64,
            missing_goal_commands: row.11.max(0) as u64,
            goal_auditor_custody: row.12.max(0) as u64,
            drained: false,
        };
        status.drained = counts.iter().all(|count| *count == 0);
        Ok(status)
    }
}

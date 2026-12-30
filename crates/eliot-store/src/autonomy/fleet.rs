use super::coverage_row;
use crate::usage::manager_at_sql;
use eliot_core::ErrorCode;
use eliot_core::api::{
    AutonomyOptOut, AutonomyOwnerWaiting, AutonomyProject, AutonomyProjectPolicy, AutonomyRow,
    AutonomyUsage, AutonomyWaitingItem,
};
use rusqlite::{Connection, params};
use std::collections::BTreeMap;

const INPUT_CAP: usize = 10_000;
const FETCH_LIMIT: i64 = INPUT_CAP as i64 + 1;
const LIST_CAP: usize = 20;

pub(super) struct Fleet {
    pub(super) project_policy: AutonomyRow<AutonomyProjectPolicy>,
    pub(super) owner_waiting: AutonomyRow<AutonomyOwnerWaiting>,
    pub(super) usage: AutonomyRow<AutonomyUsage>,
}

pub(super) fn read(
    tx: &Connection,
    since: i64,
    until: i64,
    confirmed: &crate::StuckStates,
) -> eliot_core::Result<Fleet> {
    if since > until {
        return Err(crate::Error::new(
            ErrorCode::Invalid,
            "autonomy fleet window starts after it ends",
        ));
    }

    Ok(Fleet {
        project_policy: read_project_policy(tx, since, until)?,
        owner_waiting: read_owner_waiting(tx, until, confirmed)?,
        usage: read_usage(tx, since, until)?,
    })
}

pub(super) fn window_changes(tx: &Connection, from: i64, through: i64) -> eliot_core::Result<bool> {
    tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM agents INDEXED BY autonomy_fleet_agents_created_range
                      WHERE origin = 'eliot' AND created_at BETWEEN ?1 AND ?2)
             OR EXISTS(SELECT 1 FROM turns INDEXED BY autonomy_fleet_turn_window
                       WHERE COALESCE(completed_at, started_at, 0) BETWEEN ?1 AND ?2)",
    )
    .map_err(sql_error!())?
    .query_row(params![from, through], |row| row.get(0))
    .map_err(sql_error!())
}

fn read_project_policy(
    tx: &Connection,
    since: i64,
    until: i64,
) -> eliot_core::Result<AutonomyRow<AutonomyProjectPolicy>> {
    let mut statement = tx
        .prepare_cached(
            "SELECT a.id,
                    COALESCE(
                        CASE WHEN json_type(e.data, '$.project') = 'text'
                             THEN json_extract(e.data, '$.project') END,
                        a.project
                    ),
                    a.policy_applied, a.policy_opt_out_reason,
                    e.seq IS NOT NULL AND json_type(e.data, '$.project') = 'text'
             FROM agents AS a INDEXED BY autonomy_fleet_agents_created_range
             LEFT JOIN events AS e ON e.seq = (
                 SELECT created.seq
                 FROM events AS created INDEXED BY autonomy_fleet_agent_created_event
                 WHERE created.agent = a.id AND created.generation = 0
                   AND created.kind = 'agent.created'
                 ORDER BY created.seq
                 LIMIT 1
             )
             WHERE a.origin = 'eliot' AND a.created_at BETWEEN ?1 AND ?2
             ORDER BY a.created_at DESC, a.id DESC
             LIMIT ?3",
        )
        .map_err(sql_error!())?;
    let mut rows = statement
        .query(params![since, until, FETCH_LIMIT])
        .map_err(sql_error!())?;

    let mut created = 0_u64;
    let mut applied = 0_u64;
    let mut opted_out = 0_u64;
    let mut by_project = BTreeMap::<String, (u64, u64, u64)>::new();
    let mut opt_outs = Vec::with_capacity(LIST_CAP);
    let mut opt_out_count = 0_u64;
    let mut examined = 0_usize;
    let mut input_overflow = false;
    let mut missing_creation_evidence = false;

    while let Some(row) = rows.next().map_err(sql_error!())? {
        if examined == INPUT_CAP {
            input_overflow = true;
            break;
        }
        examined += 1;

        let id = row.get::<_, i64>(0).map_err(sql_error!())?;
        let project = row.get::<_, String>(1).map_err(sql_error!())?;
        let policy_applied = row.get::<_, bool>(2).map_err(sql_error!())?;
        let reason = row.get::<_, Option<String>>(3).map_err(sql_error!())?;
        let has_creation_evidence = row.get::<_, bool>(4).map_err(sql_error!())?;

        missing_creation_evidence |= !has_creation_evidence;
        created += 1;
        applied += u64::from(policy_applied);
        opted_out += u64::from(reason.is_some());

        let tally = by_project.entry(project.clone()).or_default();
        tally.0 += 1;
        tally.1 += u64::from(policy_applied);
        tally.2 += u64::from(reason.is_some());

        if let Some(reason) = reason {
            opt_out_count += 1;
            if opt_outs.len() < LIST_CAP {
                opt_outs.push(AutonomyOptOut {
                    agent: crate::format_agent_id(id),
                    project,
                    reason: eliot_core::api::sanitize_project_policy_opt_out_reason(reason),
                });
            }
        }
    }

    let projects_truncated = input_overflow || by_project.len() > LIST_CAP;
    let opt_outs_truncated = input_overflow || opt_out_count > LIST_CAP as u64;
    let projects = by_project
        .into_iter()
        .take(LIST_CAP)
        .map(|(project, (created, applied, opted_out))| AutonomyProject {
            project,
            created,
            applied,
            opted_out,
        })
        .collect();
    let counts = AutonomyProjectPolicy {
        created,
        applied,
        opted_out,
        projects,
        projects_truncated,
        opt_outs,
        opt_outs_truncated,
    };

    let mut reasons = Vec::new();
    if input_overflow {
        reasons.push(format!(
            "creation scan exceeded {INPUT_CAP} retained Agent rows. Counts cover the newest {INPUT_CAP}"
        ));
    }
    if missing_creation_evidence {
        reasons.push(
            "some retained Agents lack an agent.created project record. Their current project labels were used"
                .to_owned(),
        );
    }
    Ok(coverage_row(
        "sqlite:agents.created_at+agent.created",
        reasons,
        counts,
    ))
}

pub(super) fn read_owner_waiting(
    tx: &Connection,
    until: i64,
    confirmed: &crate::StuckStates,
) -> eliot_core::Result<AutonomyRow<AutonomyOwnerWaiting>> {
    let (items, _) = crate::owner_inbox::project(tx, until)?;
    let waiting = items
        .into_iter()
        .filter(|item| {
            item.waiting_over_24h() && crate::owner_decisions::is_reportable(item, until, confirmed)
        })
        .collect::<Vec<_>>();
    let mut by_kind = std::collections::BTreeMap::new();
    for item in &waiting {
        *by_kind.entry(item.kind).or_insert(0_u64) += 1;
    }
    let unknown_commands = waiting
        .iter()
        .filter(|item| item.kind == eliot_core::api::OwnerInboxKind::UnknownCommand)
        .count() as u64;
    let failed_or_lost_agents = waiting
        .iter()
        .filter(|item| item.kind == eliot_core::api::OwnerInboxKind::Agent)
        .count() as u64;
    let provider_holds = waiting
        .iter()
        .filter(|item| item.kind == eliot_core::api::OwnerInboxKind::Hold)
        .count() as u64;
    let mut oldest = waiting
        .iter()
        .map(|item| {
            let kind = match item.kind {
                eliot_core::api::OwnerInboxKind::UnknownCommand => "command.unknown",
                eliot_core::api::OwnerInboxKind::Agent if item.reason.starts_with("lost_agent") => {
                    "agent.lost"
                }
                eliot_core::api::OwnerInboxKind::Agent => "agent.failed",
                eliot_core::api::OwnerInboxKind::Hold => "provider_hold",
                kind => kind.as_str(),
            };
            (
                item.age_ms,
                AutonomyWaitingItem {
                    kind: kind.to_owned(),
                    id: item.subject.clone(),
                    since_ms: until.saturating_sub(item.age_ms),
                },
            )
        })
        .collect::<Vec<_>>();
    oldest.sort_by(|(age_a, a), (age_b, b)| {
        age_b
            .cmp(age_a)
            .then_with(|| a.kind.cmp(&b.kind))
            .then_with(|| a.id.cmp(&b.id))
    });
    let oldest_truncated = oldest.len() > LIST_CAP;
    oldest.truncate(LIST_CAP);
    let oldest = oldest.into_iter().map(|(_, item)| item).collect();
    let counts = AutonomyOwnerWaiting {
        unknown_commands,
        failed_or_lost_agents,
        provider_holds,
        total: waiting.len() as u64,
        by_kind,
        oldest,
        oldest_truncated,
    };
    Ok(coverage_row(
        "sqlite:owner_inbox.project",
        Vec::new(),
        counts,
    ))
}
fn read_usage(
    tx: &Connection,
    since: i64,
    until: i64,
) -> eliot_core::Result<AutonomyRow<AutonomyUsage>> {
    let manager = manager_at_sql("t.agent", "COALESCE(t.completed_at,t.started_at,0)");
    let sql = format!(
        "WITH reports AS MATERIALIZED (
            SELECT {manager} AS manager,
                   CASE WHEN t.state='completed' THEN normalized_usage(t.usage,a.harness) END u
            FROM turns t JOIN agents a ON a.id=t.agent
            WHERE a.origin='eliot' AND COALESCE(t.completed_at,t.started_at,0) BETWEEN ?1 AND ?2
         ), samples AS (
            SELECT manager, u->>'first_call_input_tokens' context,
                   u->>'total_tokens' total, u->>'output_tokens' output,
                   CASE WHEN u->>'input_tokens' IS NOT NULL OR u->>'cache_read_tokens' IS NOT NULL
                        THEN COALESCE(u->>'input_tokens',0)+COALESCE(u->>'cache_read_tokens',0) END input
            FROM reports
         )
         SELECT SUM(input) FILTER (WHERE manager), SUM(input) FILTER (WHERE NOT manager),
                COUNT(context),AVG(context),SUM(CASE WHEN input IS NOT NULL OR output IS NOT NULL
                    THEN COALESCE(input,0)+COALESCE(output,0) END),
                COALESCE(MAX(total IS NULL),0)
         FROM samples");
    let (counts, unknown) = db!(tx.query_row(&sql, params![since, until], |r| {
        let managers = r.get::<_, Option<i64>>(0)?.unwrap_or_default() as u64;
        let executors = r.get::<_, Option<i64>>(1)?.unwrap_or_default() as u64;
        let input = managers + executors;
        Ok((
            AutonomyUsage {
                manager_input_tokens: managers,
                executor_input_tokens: executors,
                manager_input_share: (input > 0).then(|| managers as f64 / input as f64),
                observed_calls: r.get::<_, i64>(2)? as u64,
                average_context_tokens: r.get(3)?,
                observed_tokens: r.get::<_, Option<i64>>(4)?.map(|n| n as u64),
            },
            r.get::<_, bool>(5)?,
        ))
    }));
    let source = "turns: reported tokens and first-call context";
    Ok(if !unknown {
        AutonomyRow::complete(source, counts)
    } else if counts.observed_tokens.is_none() && counts.observed_calls == 0 {
        AutonomyRow::unavailable(source, "unknown")
    } else {
        AutonomyRow::partial(source, "unknown", counts)
    })
}

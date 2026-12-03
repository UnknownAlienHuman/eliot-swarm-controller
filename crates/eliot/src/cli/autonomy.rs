use super::{args::AutonomyArgs, support::Failure};
use eliot_core::api::{AutonomyRequest, AutonomyResponse, AutonomyRow};
use std::{
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

pub(super) async fn run(args: AutonomyArgs, data_dir: &Path, json: bool) -> Result<u8, Failure> {
    let request = AutonomyRequest {
        since_ms: args.since.as_deref().map(parse_since).transpose()?,
    };
    let report: AutonomyResponse =
        crate::cli::support::call_typed(data_dir, "autonomy.get", &request)
            .await
            .map_err(Failure::for_read)?;
    if json {
        let value = serde_json::to_value(&report)
            .map_err(|_| Failure::new(4, "autonomy report could not be encoded"))?;
        super::support::print_value(&value, true);
    } else {
        print_report(&report);
    }
    Ok(0)
}

fn parse_since(value: &str) -> Result<i64, Failure> {
    if let Ok(millis) = value.parse::<i64>() {
        return Ok(millis);
    }
    if let Some(millis) = parse_since_utc(value) {
        return Ok(millis);
    }
    eliot_core::parse_elapsed_duration(value)
        .and_then(|duration| SystemTime::now().checked_sub(duration))
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .ok_or_else(|| {
            Failure::new(
                2,
                "--since expects RFC 3339, Unix milliseconds, or a duration",
            )
        })
}

fn parse_since_utc(value: &str) -> Option<i64> {
    let (date_time, suffix) = value.split_at_checked(19)?;
    if date_time.as_bytes()[10] != b'T' || !(suffix.ends_with('Z') || suffix.ends_with("+00:00")) {
        return None;
    }
    // Preserve the older UTC parser's treatment of an empty fraction and a
    // short suffix beginning and ending with Z.
    let normalized;
    let value = if matches!(suffix, ".Z" | ".+00:00") {
        normalized = format!("{date_time}{}", &suffix[1..]);
        normalized.as_str()
    } else if suffix.starts_with('Z') && (2..=6).contains(&suffix.len()) {
        normalized = format!("{date_time}Z");
        normalized.as_str()
    } else {
        value
    };
    let (nanos, _) = eliot_core::parse_rfc3339_epoch_nanos(value)?;
    let millis = i64::try_from(nanos.div_euclid(1_000_000)).ok()?;
    (millis >= 0).then_some(millis)
}

fn timestamp(millis: i64) -> String {
    super::support::utc_datetime(millis)
        .map_or_else(|| millis.to_string(), |time| format!("{time:.3}Z"))
}

fn row<T>(title: &str, row: &AutonomyRow<T>, print_counts: impl FnOnce(&T)) {
    outln!("{title} [{} | {}]", row.coverage.as_str(), row.source);
    if let Some(counts) = &row.counts {
        print_counts(counts);
    }
    if let Some(reason) = &row.reason {
        outln!("  {reason}");
    }
}

fn print_report(report: &AutonomyResponse) {
    outln!(
        "Swarm autonomy from {} to {}",
        timestamp(report.since_ms),
        timestamp(report.until_ms)
    );
    row("Project policy", &report.project_policy, |counts| {
        outln!(
            "  Policy applied to {} of {} created Agents, {} opted out",
            counts.applied,
            counts.created,
            counts.opted_out
        );
        for project in &counts.projects {
            outln!(
                "  {}  {} of {} applied, {} opted out",
                project.project,
                project.applied,
                project.created,
                project.opted_out
            );
        }
        if counts.projects_truncated {
            outln!("  More projects omitted");
        }
        for opt_out in &counts.opt_outs {
            outln!(
                "  {} ({}) opted out — {}",
                opt_out.agent,
                opt_out.project,
                opt_out.reason
            );
        }
        if counts.opt_outs_truncated {
            outln!("  More opt-outs omitted");
        }
    });
    row("Steers", &report.steer, |counts| {
        outln!("  {} manual, {} Swarm", counts.manual, counts.swarm);
    });
    row("Checks", &report.checks, |counts| {
        outln!("  {} manual, {} Swarm", counts.manual, counts.swarm);
    });
    if let Some(rounds) = report
        .checks
        .counts
        .as_ref()
        .and_then(|checks| checks.goal_rounds.as_ref())
    {
        row("Goal rounds", rounds, |counts| {
            outln!(
                "  {} completed, {} blocked, {} unknown",
                counts.completed,
                counts.blocked,
                counts.unknown
            );
        });
    }
    row("Shell waits", &report.waits, |counts| {
        outln!("  {} calls", counts.calls)
    });
    if let Some(queue) = report
        .waits
        .counts
        .as_ref()
        .and_then(|waits| waits.idle_queue.as_ref())
    {
        row("Interactive launch queue", queue, |counts| {
            outln!(
                "  {} admitted, {} ms total waiting. {} pending, {} ms total waiting",
                counts.admitted,
                counts.admitted_wait_ms,
                counts.pending,
                counts.pending_wait_ms
            );
        });
    }
    row("Swarm fact notes", &report.notes, |counts| {
        outln!(
            "  {} delivered, {} moved, {} cancelled, {} expired",
            counts.delivered,
            counts.moved,
            counts.cancelled,
            counts.expired
        );
        for kind in &counts.by_kind {
            outln!(
                "  {}  {} delivered, {} moved, {} cancelled, {} expired, {} cleared",
                kind.kind,
                kind.delivered,
                kind.moved,
                kind.cancelled,
                kind.expired,
                kind.resolved
            );
        }
    });
    row(
        "Waiting for the owner over 24h",
        &report.owner_waiting,
        |counts| {
            outln!("  {} items", counts.total);
            for (kind, count) in &counts.by_kind {
                if *count > 0 {
                    outln!("  {} {}", count, kind.as_str().replace('_', " "));
                }
            }
            for item in &counts.oldest {
                outln!(
                    "  {} {} since {}",
                    item.kind,
                    item.id,
                    timestamp(item.since_ms)
                );
            }
            if counts.oldest_truncated {
                outln!("  More items omitted");
            }
        },
    );
    row("Normalized usage", &report.usage, |counts| {
        let share = counts.manager_input_share.map_or_else(
            || "unavailable".into(),
            |value| format!("{:.1}%", value * 100.0),
        );
        let context = counts.average_context_tokens.map_or_else(
            || "unavailable".into(),
            |value| format!("{value:.1} tokens"),
        );
        outln!(
            "  Managers {share} of input ({} tokens), executors {} input tokens",
            counts.manager_input_tokens,
            counts.executor_input_tokens
        );
        outln!(
            "  Average context per call {context}, {} observed calls",
            counts.observed_calls
        );
    });
    row("Work in Git", &report.work_in_git, |counts| {
        outln!(
            "  {} of {} finished turns left all work in Git ({} with a checkpoint, {} not recorded)",
            counts.turns_in_git,
            counts.turns,
            counts.snapshots,
            counts.not_in_git
        );
        outln!(
            "  {} handoffs to a successor, {} of them automatic",
            counts.handoffs,
            counts.automatic_handoffs
        );
    });
    if let Some(work) = &report.work_in_git.counts {
        if let Some(unknown) = &work.unknown_turns {
            row("Unknown turns", unknown, |counts| {
                outln!("  {} unknown settlements", counts.unknown);
            });
        }
        if let Some(cost) = &work.accepted_change_cost {
            row("Accepted-change cost", cost, |counts| {
                let total = counts
                    .observed_tokens
                    .map_or_else(|| "unavailable".into(), |total| total.to_string());
                let rate = counts
                    .observed_tokens_per_accepted_change
                    .map_or_else(|| "unavailable".into(), |rate| format!("{rate:.1}"));
                outln!(
                    "  {} accepted changes, {total} observed tokens, {rate} tokens per accepted change",
                    counts.accepted_changes
                );
            });
        }
    }
    row(
        "Executors calling Swarm",
        &report.executor_swarm,
        |counts| {
            if counts.profiles.is_empty() {
                outln!("  No executor activity observed");
            }
            for profile in &counts.profiles {
                outln!(
                    "  {}  {} of {} called Swarm",
                    profile.profile,
                    profile.called_swarm,
                    profile.executors
                );
            }
            if counts.profiles_truncated {
                outln!("  More profiles omitted");
            }
        },
    );
}

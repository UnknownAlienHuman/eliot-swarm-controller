//! Cron parsing and UTC-slot calculation.
//!
//! Croner searches civil occurrences. Swarm resolves them with Jiff using the
//! trigger contract's gap and fold rules.

use croner::Cron;
use eliot_core::{Error, ErrorCode, parse_elapsed_duration};
use jiff::{
    SignedDuration, Timestamp,
    civil::DateTime,
    tz::{AmbiguousOffset, TimeZone, TimeZoneDatabase},
};
use std::str::FromStr;

// Bound gap and overlap searches to the supported time-zone shift range.
const MAX_TIME_ZONE_SHIFT_SECONDS: i64 = 48 * 60 * 60;
const ONE_SECOND: SignedDuration = SignedDuration::from_secs(1);

/// Parses a positive elapsed interval, retaining only exact millisecond
/// periods representable by the persisted signed epoch-millisecond schema.
pub(crate) fn parse_positive_duration_ms(value: &str) -> Result<i64, Error> {
    let duration = parse_elapsed_duration(value)
        .ok_or_else(|| invalid("duration must be a positive duration"))?;
    let nanos = duration.as_nanos();
    const NANOS_PER_MILLI: u128 = 1_000_000;
    if nanos == 0 || nanos % NANOS_PER_MILLI != 0 {
        return Err(invalid(
            "duration must be a positive whole number of milliseconds",
        ));
    }
    i64::try_from(nanos / NANOS_PER_MILLI)
        .map_err(|_| invalid("duration is outside signed epoch-millisecond range"))
}

pub(crate) struct CronSchedule {
    cron: Cron,
    timezone: TimeZone,
}

pub(crate) fn parse_cron(expression: &str, timezone: &str) -> Result<CronSchedule, Error> {
    Ok(CronSchedule {
        cron: parse_cron_expression(expression)?,
        timezone: parse_timezone(timezone)?,
    })
}

/// Find the first UTC epoch-millisecond slot after the committed cursor.
pub(crate) fn next_after(schedule: &CronSchedule, after_utc_ms: i64) -> Result<Option<i64>, Error> {
    next_cron_after(&schedule.cron, &schedule.timezone, after_utc_ms)
}

fn parse_cron_expression(expression: &str) -> Result<Cron, Error> {
    let expression = expression.trim();
    if expression.split_whitespace().count() != 5 {
        return Err(invalid("cron must contain exactly five fields"));
    }
    let cron = if expression.bytes().any(|byte| byte.is_ascii_alphabetic()) {
        parse_legacy_cron_expression(expression)
    } else {
        Cron::from_str(expression)
    };
    cron.map_err(|_| invalid("cron expression is invalid"))
}

fn parse_legacy_cron_expression(expression: &str) -> Result<Cron, croner::errors::CronError> {
    // Croner 4 substituted aliases across all fields and read SUN-SUN as 0-7.
    // Normalize before parsing to retain the slots of persisted expressions.
    let mut normalized = expression.to_uppercase().replace("-SUN", "-7");
    for (index, name) in ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"]
        .into_iter()
        .enumerate()
    {
        normalized = normalized.replace(name, &index.to_string());
    }
    for (index, name) in [
        "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
    ]
    .into_iter()
    .enumerate()
    {
        normalized = normalized.replace(name, &(index + 1).to_string());
    }
    let mut fields: Vec<&str> = normalized.split_whitespace().collect();
    let (modifier, weekday_field) = fields[4]
        .strip_prefix('+')
        .map_or(("", fields[4]), |weekdays| ("+", weekdays));
    let weekdays: Vec<&str> = weekday_field.split(',').collect();
    if !weekdays.contains(&"L") {
        return Cron::from_str(&normalized);
    }

    // Bare L historically selected no weekday. Preserve that empty weekday
    // component when the other days are omitted, including its DOM/DOW OR.
    let days = weekdays
        .into_iter()
        .filter(|day| !matches!(*day, "L" | ""))
        .collect::<Vec<_>>();
    if matches!(days.as_slice(), ["*" | "?"]) {
        return Cron::from_str(&normalized);
    }
    let weekday_field = if days.is_empty() {
        format!("{modifier}1")
    } else {
        format!("{modifier}{}", days.join(","))
    };
    fields[4] = &weekday_field;
    let mut cron = Cron::from_str(&fields.join(" "))?;
    if days.is_empty() {
        cron.pattern.days_of_week = croner::CronPattern::new("").days_of_week;
    }
    Ok(cron)
}

fn parse_timezone(name: &str) -> Result<TimeZone, Error> {
    if name.trim().is_empty() {
        return Err(invalid("cron time zone must be nonempty"));
    }
    TimeZoneDatabase::bundled()
        .get(name)
        .ok()
        .filter(|zone| zone.iana_name() == Some(name))
        .ok_or_else(|| invalid("cron time zone is not a known IANA zone"))
}

fn next_cron_after(cron: &Cron, tz: &TimeZone, after_ms: i64) -> Result<Option<i64>, Error> {
    let local_after = local_at_utc_ms(tz, after_ms)?;
    if matches!(
        tz.to_ambiguous_timestamp(local_after).offset(),
        AmbiguousOffset::Fold { .. }
    ) {
        let bounds = overlap_bounds(tz, local_after)?;
        if let Some(slot) = scan_overlap(cron, tz, bounds, after_ms)? {
            return Ok(Some(slot));
        }
        return next_cron_from_local(cron, tz, bounds.end, true, after_ms).map(Some);
    }
    next_cron_from_local(cron, tz, local_after, false, after_ms).map(Some)
}

fn next_cron_from_local(
    cron: &Cron,
    tz: &TimeZone,
    start: DateTime,
    inclusive: bool,
    after_ms: i64,
) -> Result<i64, Error> {
    let mut candidate = cron
        .find_next_occurrence(&start, inclusive)
        .map_err(|_| invalid("cron has no next occurrence in the supported range"))?;
    check_cron_year(candidate)?;
    loop {
        if let Some(slot) = first_slot_after(resolve_local(tz, candidate)?, after_ms) {
            return Ok(slot);
        }
        let previous = candidate;
        candidate = cron
            .find_next_occurrence(&previous, false)
            .map_err(|_| invalid("cron has no next occurrence in the supported range"))?;
        if candidate <= previous {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Croner returned a non-advancing occurrence",
            ));
        }
        check_cron_year(candidate)?;
    }
}

#[derive(Clone, Copy)]
struct OverlapBounds {
    start: DateTime,
    end: DateTime,
}

fn overlap_bounds(tz: &TimeZone, local: DateTime) -> Result<OverlapBounds, Error> {
    let local = local
        .with()
        .subsec_nanosecond(0)
        .build()
        .map_err(|_| out_of_range())?;
    let AmbiguousOffset::Fold { before, after } = tz.to_ambiguous_timestamp(local).offset() else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "ambiguous local time lost its overlap mapping",
        ));
    };
    let overlap_seconds = i64::from(before.seconds())
        .checked_sub(i64::from(after.seconds()))
        .filter(|seconds| (1..=MAX_TIME_ZONE_SHIFT_SECONDS).contains(seconds))
        .ok_or_else(|| invalid("cron time-zone overlap is outside the supported range"))?;

    // A repeated local interval has the same length as the UTC distance between
    // its two mappings. This brackets its first ambiguous second without relying
    // on a fixed one-hour DST assumption.
    let mut low = local
        .checked_sub(SignedDuration::from_secs(overlap_seconds + 1))
        .map_err(|_| out_of_range())?;
    let mut high = local;
    if !matches!(
        tz.to_ambiguous_timestamp(low).offset(),
        AmbiguousOffset::Unambiguous { .. }
    ) {
        return Err(invalid("cron overlap boundary is outside supported range"));
    }
    while high.duration_since(low).as_secs() > 1 {
        let span = high.duration_since(low).as_secs();
        let middle = low
            .checked_add(SignedDuration::from_secs(span / 2))
            .map_err(|_| out_of_range())?;
        match tz.to_ambiguous_timestamp(middle).offset() {
            AmbiguousOffset::Fold { .. } => high = middle,
            AmbiguousOffset::Unambiguous { .. } => low = middle,
            AmbiguousOffset::Gap { .. } => {
                return Err(invalid("unexpected gap while resolving cron overlap"));
            }
        }
    }
    let end = high
        .checked_add(SignedDuration::from_secs(overlap_seconds))
        .map_err(|_| out_of_range())?;
    if !matches!(
        tz.to_ambiguous_timestamp(end).offset(),
        AmbiguousOffset::Unambiguous { .. }
    ) {
        return Err(invalid("cron overlap end is outside supported range"));
    }
    Ok(OverlapBounds { start: high, end })
}

fn scan_overlap(
    cron: &Cron,
    tz: &TimeZone,
    bounds: OverlapBounds,
    after_ms: i64,
) -> Result<Option<i64>, Error> {
    let mut candidate = match cron.find_next_occurrence(&bounds.start, true) {
        Ok(candidate) => candidate,
        Err(_) => return Ok(None),
    };
    check_cron_year(candidate)?;
    let mut best = None;
    while candidate < bounds.end {
        let resolution = resolve_local(tz, candidate)?;
        match resolution {
            LocalResolution::Single(slot) => consider_fold_slot(slot, after_ms, &mut best),
            LocalResolution::Ambiguous(earlier, later) => {
                consider_fold_slot(earlier, after_ms, &mut best);
                consider_fold_slot(later, after_ms, &mut best);
            }
            LocalResolution::Gap(_) => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "a local time cannot be both in an overlap and a gap",
                ));
            }
        }

        let previous = candidate;
        candidate = match cron.find_next_occurrence(&previous, false) {
            Ok(candidate) => candidate,
            Err(_) => break,
        };
        if candidate <= previous {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Croner returned a non-advancing overlap occurrence",
            ));
        }
        check_cron_year(candidate)?;
    }
    Ok(best)
}

fn consider_fold_slot(slot: i64, after_ms: i64, best: &mut Option<i64>) {
    if slot > after_ms && best.is_none_or(|current| slot < current) {
        *best = Some(slot);
    }
}

#[derive(Clone, Copy)]
enum LocalResolution {
    Single(i64),
    Ambiguous(i64, i64),
    Gap(i64),
}

fn resolve_local(tz: &TimeZone, local: DateTime) -> Result<LocalResolution, Error> {
    check_cron_year(local)?;
    let resolved = tz.to_ambiguous_timestamp(local);
    match resolved.offset() {
        AmbiguousOffset::Unambiguous { .. } => {
            let instant = resolved.unambiguous().map_err(|_| out_of_range())?;
            Ok(LocalResolution::Single(to_epoch_ms(instant)?))
        }
        AmbiguousOffset::Fold { .. } => {
            let first = to_epoch_ms(resolved.earlier().map_err(|_| out_of_range())?)?;
            let second = to_epoch_ms(resolved.later().map_err(|_| out_of_range())?)?;
            Ok(LocalResolution::Ambiguous(
                first.min(second),
                first.max(second),
            ))
        }
        AmbiguousOffset::Gap { .. } => {
            let first_valid = first_valid_after_gap(tz, local)?;
            Ok(LocalResolution::Gap(to_epoch_ms(first_valid)?))
        }
    }
}

fn first_valid_after_gap(tz: &TimeZone, local: DateTime) -> Result<Timestamp, Error> {
    let mut probe = local;
    for _ in 0..MAX_TIME_ZONE_SHIFT_SECONDS {
        probe = probe.checked_add(ONE_SECOND).map_err(|_| out_of_range())?;
        check_cron_year(probe)?;
        let resolved = tz.to_ambiguous_timestamp(probe);
        if !matches!(resolved.offset(), AmbiguousOffset::Gap { .. }) {
            return resolved.earlier().map_err(|_| out_of_range());
        }
    }
    Err(invalid(
        "cron local-time gap exceeds the supported time-zone shift range",
    ))
}

fn first_slot_after(resolution: LocalResolution, after_ms: i64) -> Option<i64> {
    match resolution {
        LocalResolution::Single(slot) | LocalResolution::Gap(slot) if slot > after_ms => Some(slot),
        LocalResolution::Ambiguous(earlier, later) => [earlier, later]
            .into_iter()
            .filter(|slot| *slot > after_ms)
            .min(),
        _ => None,
    }
}

fn local_at_utc_ms(tz: &TimeZone, utc_ms: i64) -> Result<DateTime, Error> {
    let instant = Timestamp::from_millisecond(utc_ms).map_err(|_| out_of_range())?;
    let local = tz.to_datetime(instant);
    check_cron_year(local)?;
    Ok(local)
}

fn to_epoch_ms(instant: Timestamp) -> Result<i64, Error> {
    if instant.subsec_nanosecond() % 1_000_000 != 0 {
        return Err(invalid(
            "cron occurrence is not on a whole-millisecond boundary",
        ));
    }
    Ok(instant.as_millisecond())
}

fn check_cron_year(local: DateTime) -> Result<(), Error> {
    if !(1..5000).contains(&local.year()) {
        return Err(invalid(
            "cron date is outside Croner's supported year range",
        ));
    }
    Ok(())
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorCode::Invalid, message)
}

fn out_of_range() -> Error {
    invalid("timer occurrence is outside the supported date/time range")
}

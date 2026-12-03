//! Pure parsing and UTC-slot calculation for interval, one-shot, and cron timers.
//!
//! Croner searches civil occurrences. Swarm resolves them with Jiff using the
//! timer contract's gap and fold rules.

use croner::Cron;
use eliot_core::{
    Error, ErrorCode, api::TimerSchedule, parse_elapsed_duration, parse_rfc3339_epoch_nanos,
};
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
        .ok_or_else(|| invalid("timer interval must be a positive duration"))?;
    let nanos = duration.as_nanos();
    const NANOS_PER_MILLI: u128 = 1_000_000;
    if nanos == 0 || nanos % NANOS_PER_MILLI != 0 {
        return Err(invalid(
            "timer interval must be a positive whole number of milliseconds",
        ));
    }
    i64::try_from(nanos / NANOS_PER_MILLI)
        .map_err(|_| invalid("timer interval is outside signed epoch-millisecond range"))
}

/// Parses an RFC3339 instant without truncating sub-millisecond precision.
pub(crate) fn parse_rfc3339_epoch_ms(value: &str) -> Result<i64, Error> {
    let (nanos, leap_second) =
        parse_rfc3339_epoch_nanos(value).ok_or_else(|| invalid("timer instant must be RFC3339"))?;
    if leap_second || nanos % 1_000_000 != 0 {
        return Err(invalid(
            "timer instant must have whole-millisecond precision",
        ));
    }
    i64::try_from(nanos / 1_000_000).map_err(|_| out_of_range())
}

/// Builds an interval schedule. An omitted anchor remains unset for Store to
/// capture and persist once at admission.
pub(crate) fn parse_interval(every: &str, anchor: Option<i64>) -> Result<TimerSchedule, Error> {
    let schedule = TimerSchedule::Interval {
        period_ms: parse_positive_duration_ms(every)?,
        anchor,
    };
    validate_schedule(&schedule)?;
    Ok(schedule)
}

/// Builds a one-shot schedule from an exact-millisecond RFC3339 instant.
pub(crate) fn parse_once(at: &str) -> Result<TimerSchedule, Error> {
    let schedule = TimerSchedule::Once {
        at: parse_rfc3339_epoch_ms(at)?,
    };
    validate_schedule(&schedule)?;
    Ok(schedule)
}

/// Builds a five-field cron schedule using the caller's resolved time zone.
/// The owning definition parser supplies `UTC` when `tz` is omitted.
pub(crate) fn parse_cron(expression: &str, tz: &str) -> Result<TimerSchedule, Error> {
    let expression = expression.trim();
    let schedule = TimerSchedule::Cron {
        expression: expression.to_owned(),
        tz: tz.to_owned(),
    };
    validate_schedule(&schedule)?;
    Ok(schedule)
}

/// Validates the full grammar, including Croner's pattern parser and the IANA
/// time-zone name. Core's DTO validator checks only the wire shape.
pub(crate) fn validate_schedule(schedule: &TimerSchedule) -> Result<(), Error> {
    schedule.validate()?;
    match schedule {
        TimerSchedule::Interval { .. } | TimerSchedule::Once { .. } => Ok(()),
        TimerSchedule::Cron { expression, tz } => {
            parse_cron_expression(expression)?;
            parse_timezone(tz)?;
            Ok(())
        }
    }
}

/// Returns the first UTC epoch-millisecond slot strictly after the durable
/// `after_utc_ms` cursor. The cursor is not a wall-clock read; keeping it durable
/// prevents a clock rollback from replaying an already consumed slot.
pub(crate) fn next_after(
    schedule: &TimerSchedule,
    resolved_anchor_ms: i64,
    after_utc_ms: i64,
) -> Result<Option<i64>, Error> {
    match schedule {
        TimerSchedule::Interval { period_ms, anchor } => {
            validate_interval_anchor(*period_ms, *anchor, resolved_anchor_ms)?;
            next_interval_after(*period_ms, resolved_anchor_ms, after_utc_ms).map(Some)
        }
        TimerSchedule::Once { at } => Ok((*at > after_utc_ms).then_some(*at)),
        TimerSchedule::Cron { expression, tz } => {
            let cron = parse_cron_expression(expression)?;
            let tz = parse_timezone(tz)?;
            next_cron_after(&cron, &tz, after_utc_ms)
        }
    }
}

/// Returns the latest slot in `(after_utc_ms, through_utc_ms]`. A reversed or
/// empty range has no due slot, which also makes backwards wall-clock movement
/// unable to replay work.
pub(crate) fn latest_due(
    schedule: &TimerSchedule,
    resolved_anchor_ms: i64,
    after_utc_ms: i64,
    through_utc_ms: i64,
) -> Result<Option<i64>, Error> {
    if after_utc_ms >= through_utc_ms {
        return Ok(None);
    }
    match schedule {
        TimerSchedule::Interval { period_ms, anchor } => {
            validate_interval_anchor(*period_ms, *anchor, resolved_anchor_ms)?;
            latest_interval_due(*period_ms, resolved_anchor_ms, after_utc_ms, through_utc_ms)
        }
        TimerSchedule::Once { at } => {
            Ok((*at > after_utc_ms && *at <= through_utc_ms).then_some(*at))
        }
        TimerSchedule::Cron { expression, tz } => {
            let cron = parse_cron_expression(expression)?;
            let tz = parse_timezone(tz)?;
            latest_cron_due(&cron, &tz, after_utc_ms, through_utc_ms)
        }
    }
}

fn validate_interval_anchor(
    period_ms: i64,
    configured_anchor_ms: Option<i64>,
    resolved_anchor_ms: i64,
) -> Result<(), Error> {
    if period_ms <= 0 {
        return Err(invalid("timer interval period_ms must be positive"));
    }
    if configured_anchor_ms.is_some_and(|anchor| anchor != resolved_anchor_ms) {
        return Err(Error::new(
            ErrorCode::BadState,
            "persisted timer anchor differs from the explicit schedule anchor",
        ));
    }
    Ok(())
}

fn next_interval_after(period_ms: i64, anchor_ms: i64, after_ms: i64) -> Result<i64, Error> {
    let period = i128::from(period_ms);
    let delta = i128::from(after_ms) - i128::from(anchor_ms);
    // Intervals start at k=1. `div_euclid` keeps the calculation correct for
    // negative Unix epochs, and the strict cursor advances an exact slot.
    let k = if delta < period {
        1
    } else {
        delta.div_euclid(period) + 1
    };
    interval_slot(anchor_ms, period_ms, k)
}

fn latest_interval_due(
    period_ms: i64,
    anchor_ms: i64,
    after_ms: i64,
    through_ms: i64,
) -> Result<Option<i64>, Error> {
    if period_ms <= 0 {
        return Err(invalid("timer interval period_ms must be positive"));
    }
    let period = i128::from(period_ms);
    let after_delta = i128::from(after_ms) - i128::from(anchor_ms);
    let through_delta = i128::from(through_ms) - i128::from(anchor_ms);
    let first_k = (after_delta.div_euclid(period) + 1).max(1);
    let last_k = through_delta.div_euclid(period);
    if last_k < first_k {
        return Ok(None);
    }
    interval_slot(anchor_ms, period_ms, last_k).map(Some)
}

fn interval_slot(anchor_ms: i64, period_ms: i64, k: i128) -> Result<i64, Error> {
    let slot = i128::from(anchor_ms) + i128::from(period_ms) * k;
    i64::try_from(slot)
        .map_err(|_| invalid("timer occurrence is outside signed epoch-millisecond range"))
}

fn parse_cron_expression(expression: &str) -> Result<Cron, Error> {
    let expression = expression.trim();
    if expression.split_whitespace().count() != 5 {
        return Err(invalid("timer cron must contain exactly five fields"));
    }
    let cron = if expression.bytes().any(|byte| byte.is_ascii_alphabetic()) {
        parse_legacy_cron_expression(expression)
    } else {
        Cron::from_str(expression)
    };
    cron.map_err(|_| invalid("timer cron expression is invalid"))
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
        return Err(invalid("timer cron time zone must be nonempty"));
    }
    TimeZoneDatabase::bundled()
        .get(name)
        .ok()
        .filter(|zone| zone.iana_name() == Some(name))
        .ok_or_else(|| invalid("timer cron time zone is not a known IANA zone"))
}

fn next_cron_after(cron: &Cron, tz: &TimeZone, after_ms: i64) -> Result<Option<i64>, Error> {
    let local_after = local_at_utc_ms(tz, after_ms)?;
    if matches!(
        tz.to_ambiguous_timestamp(local_after).offset(),
        AmbiguousOffset::Fold { .. }
    ) {
        let bounds = overlap_bounds(tz, local_after)?;
        if let Some(slot) = scan_overlap(cron, tz, bounds, FoldSearch::NextAfter { after_ms })? {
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
        .map_err(|_| invalid("timer cron has no next occurrence in the supported range"))?;
    check_cron_year(candidate)?;
    loop {
        if let Some(slot) = first_slot_after(resolve_local(tz, candidate, false)?, after_ms) {
            return Ok(slot);
        }
        let previous = candidate;
        candidate = cron
            .find_next_occurrence(&previous, false)
            .map_err(|_| invalid("timer cron has no next occurrence in the supported range"))?;
        if candidate <= previous {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Croner returned a non-advancing occurrence",
            ));
        }
        check_cron_year(candidate)?;
    }
}

fn latest_cron_due(
    cron: &Cron,
    tz: &TimeZone,
    after_ms: i64,
    through_ms: i64,
) -> Result<Option<i64>, Error> {
    let local_through = local_at_utc_ms(tz, through_ms)?;
    if matches!(
        tz.to_ambiguous_timestamp(local_through).offset(),
        AmbiguousOffset::Fold { .. }
    ) {
        let bounds = overlap_bounds(tz, local_through)?;
        if let Some(slot) = scan_overlap(
            cron,
            tz,
            bounds,
            FoldSearch::LatestDue {
                after_ms,
                through_ms,
            },
        )? {
            return Ok(Some(slot));
        }
        let before_fold = bounds
            .start
            .checked_sub(ONE_SECOND)
            .map_err(|_| out_of_range())?;
        return latest_cron_before(cron, tz, before_fold, true, after_ms, through_ms);
    }
    latest_cron_before(cron, tz, local_through, true, after_ms, through_ms)
}

fn latest_cron_before(
    cron: &Cron,
    tz: &TimeZone,
    start: DateTime,
    inclusive: bool,
    after_ms: i64,
    through_ms: i64,
) -> Result<Option<i64>, Error> {
    let mut candidate = cron
        .find_previous_occurrence(&start, inclusive)
        .map_err(|_| invalid("timer cron has no previous occurrence in the supported range"))?;
    check_cron_year(candidate)?;
    loop {
        match resolve_local(tz, candidate, true)? {
            LocalResolution::Single(slot) => {
                if slot > after_ms && slot <= through_ms {
                    return Ok(Some(slot));
                }
            }
            LocalResolution::Ambiguous(earlier, later) => {
                let latest = [earlier, later]
                    .into_iter()
                    .filter(|slot| *slot > after_ms && *slot <= through_ms)
                    .max();
                if latest.is_some() {
                    return Ok(latest);
                }
            }
            LocalResolution::Gap {
                slot,
                first_missing,
            } => {
                if slot > after_ms && slot <= through_ms {
                    return Ok(Some(slot));
                }
                // Every cron candidate in this local gap coalesces to one UTC
                // instant. Skip the gap as a range instead of revisiting it.
                let gap_start = first_missing.ok_or_else(|| {
                    Error::new(ErrorCode::Internal, "cron gap boundary was not resolved")
                })?;
                let before_gap = gap_start
                    .checked_sub(ONE_SECOND)
                    .map_err(|_| out_of_range())?;
                candidate = cron
                    .find_previous_occurrence(&before_gap, true)
                    .map_err(|_| {
                        invalid("timer cron has no previous occurrence in the supported range")
                    })?;
                check_cron_year(candidate)?;
                continue;
            }
        }

        let previous = candidate;
        candidate = cron
            .find_previous_occurrence(&previous, false)
            .map_err(|_| invalid("timer cron has no previous occurrence in the supported range"))?;
        if candidate >= previous {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Croner returned a non-retreating occurrence",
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

#[derive(Clone, Copy)]
enum FoldSearch {
    NextAfter { after_ms: i64 },
    LatestDue { after_ms: i64, through_ms: i64 },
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
        .ok_or_else(|| invalid("timer time-zone overlap is outside the supported range"))?;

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
        return Err(invalid("timer overlap boundary is outside supported range"));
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
                return Err(invalid("unexpected gap while resolving timer overlap"));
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
        return Err(invalid("timer overlap end is outside supported range"));
    }
    Ok(OverlapBounds { start: high, end })
}

fn scan_overlap(
    cron: &Cron,
    tz: &TimeZone,
    bounds: OverlapBounds,
    search: FoldSearch,
) -> Result<Option<i64>, Error> {
    let mut candidate = match cron.find_next_occurrence(&bounds.start, true) {
        Ok(candidate) => candidate,
        Err(_) => return Ok(None),
    };
    check_cron_year(candidate)?;
    let mut best = None;
    while candidate < bounds.end {
        let resolution = resolve_local(tz, candidate, false)?;
        match resolution {
            LocalResolution::Single(slot) => consider_fold_slot(slot, search, &mut best),
            LocalResolution::Ambiguous(earlier, later) => {
                consider_fold_slot(earlier, search, &mut best);
                consider_fold_slot(later, search, &mut best);
            }
            LocalResolution::Gap { .. } => {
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

fn consider_fold_slot(slot: i64, search: FoldSearch, best: &mut Option<i64>) {
    match search {
        FoldSearch::NextAfter { after_ms }
            if slot > after_ms && best.is_none_or(|current| slot < current) =>
        {
            *best = Some(slot);
        }
        FoldSearch::LatestDue {
            after_ms,
            through_ms,
        } if slot > after_ms && slot <= through_ms && best.is_none_or(|current| slot > current) => {
            *best = Some(slot);
        }
        _ => {}
    }
}

#[derive(Clone, Copy)]
enum LocalResolution {
    Single(i64),
    Ambiguous(i64, i64),
    Gap {
        slot: i64,
        first_missing: Option<DateTime>,
    },
}

fn resolve_local(
    tz: &TimeZone,
    local: DateTime,
    need_gap_start: bool,
) -> Result<LocalResolution, Error> {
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
            let first_missing = if need_gap_start {
                Some(first_missing_in_gap(tz, local)?)
            } else {
                None
            };
            Ok(LocalResolution::Gap {
                slot: to_epoch_ms(first_valid)?,
                first_missing,
            })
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
        "timer local-time gap exceeds the supported time-zone shift range",
    ))
}

fn first_missing_in_gap(tz: &TimeZone, local: DateTime) -> Result<DateTime, Error> {
    let mut probe = local;
    for _ in 0..MAX_TIME_ZONE_SHIFT_SECONDS {
        probe = probe.checked_sub(ONE_SECOND).map_err(|_| out_of_range())?;
        check_cron_year(probe)?;
        if !matches!(
            tz.to_ambiguous_timestamp(probe).offset(),
            AmbiguousOffset::Gap { .. }
        ) {
            return probe.checked_add(ONE_SECOND).map_err(|_| out_of_range());
        }
    }
    Err(invalid(
        "timer local-time gap start is outside the supported range",
    ))
}

fn first_slot_after(resolution: LocalResolution, after_ms: i64) -> Option<i64> {
    match resolution {
        LocalResolution::Single(slot) if slot > after_ms => Some(slot),
        LocalResolution::Ambiguous(earlier, later) => [earlier, later]
            .into_iter()
            .filter(|slot| *slot > after_ms)
            .min(),
        LocalResolution::Gap { slot, .. } if slot > after_ms => Some(slot),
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
            "timer cron occurrence is not on a whole-millisecond boundary",
        ));
    }
    Ok(instant.as_millisecond())
}

fn check_cron_year(local: DateTime) -> Result<(), Error> {
    if !(1..5000).contains(&local.year()) {
        return Err(invalid(
            "timer cron date is outside Croner's supported year range",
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

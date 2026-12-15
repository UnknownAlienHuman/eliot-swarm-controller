use super::{clean, re, reducer_label};
use crate::Result;
use regex::{Captures, Regex};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

const PENDING: [&str; 3] = ["edit", "cancel", "owner_stop"];
const GATE: [&str; 6] = [
    "claim",
    "accept_review",
    "merge",
    "replace_executor",
    "dependency",
    "analysis_verdict",
];
const VERDICT: [&str; 7] = [
    "continue",
    "edit",
    "mark_hard",
    "replace",
    "restart_clean",
    "split",
    "cancel",
];

fn numbers() -> &'static Regex {
    re!(
        r"(?:(?P<name>[A-Za-z_][\w.]*)\s*(?P<op><=|>=|<|>|==|=)\s*(?P<value>\d+)|\bи\s*(?P<implicit_op><=|>=|<|>|==|=)\s*(?P<implicit_value>\d+))"
    )
}

fn word(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

fn number_matches(text: &str) -> impl Iterator<Item = Captures<'_>> {
    numbers().captures_iter(text).filter(|m| {
        m.name("name").is_none_or(|name| {
            text[..name.start()]
                .chars()
                .next_back()
                .is_none_or(|before| !(word(before) || before == '.'))
        })
    })
}

pub(super) fn numeric_explicit(text: &str) -> impl Iterator<Item = (&str, &str, &str)> {
    number_matches(text).filter_map(|m| {
        Some((
            m.name("name")?.as_str(),
            m.name("op")?.as_str(),
            m.name("value")?.as_str(),
        ))
    })
}

type Numeric<'a> = BTreeMap<&'a str, Vec<(&'a str, i128)>>;
type Categories = BTreeMap<String, BTreeSet<String>>;

fn numeric(text: &str) -> Result<Numeric<'_>> {
    let mut result = Numeric::new();
    let mut previous = None;
    for m in number_matches(text) {
        let (operator, value) = if let Some(name) = m.name("name") {
            previous = Some(name.as_str());
            (m.name("op"), m.name("value"))
        } else {
            (m.name("implicit_op"), m.name("implicit_value"))
        };
        if let (Some(name), Some(operator), Some(value)) = (previous, operator, value) {
            // Keep room for both critical boundary neighbors; malformed bounds fail closed.
            let value = value.as_str().parse::<i128>()?;
            if value == i128::MAX {
                return Err("numeric guard threshold is too large".into());
            }
            result
                .entry(name)
                .or_default()
                .push((operator.as_str(), value));
        }
    }
    Ok(result)
}

fn accepts(value: i128, op: &str, bound: i128) -> bool {
    match op {
        "=" | "==" => value == bound,
        "<" => value < bound,
        "<=" => value <= bound,
        ">" => value > bound,
        ">=" => value >= bound,
        _ => false,
    }
}

fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|ch| !word(ch)).filter(|part| !part.is_empty())
}

fn pending(text: &str, implicit: bool) -> BTreeMap<&'static str, bool> {
    let text = text.to_lowercase();
    let mut result = BTreeMap::new();
    if !text.contains("pending") && !implicit {
        return result;
    }
    if text.contains("pending пуст") {
        result.extend(PENDING.map(|key| (key, false)));
    }
    for (regex, enabled) in [
        (re!(r"не содержит(?:\s+ни)?\s+([^;]+)"), false),
        (re!(r"содержит\s+([^;]+)"), true),
    ] {
        for m in regex.captures_iter(&text) {
            if enabled && text[..m.get(0).expect("whole match").start()].ends_with("не ") {
                continue;
            }
            let properties: BTreeSet<_> = words(&m[1]).collect();
            for key in PENDING {
                if properties.contains(key) {
                    result.insert(key, enabled);
                }
            }
        }
    }
    let markers = [
        (
            "owner_stop",
            re!(r"\bowner_stop\s+есть\b"),
            re!(r"\bowner_stop\s+(?:нет|отсутствует)\b"),
        ),
        (
            "edit",
            re!(r"\bedit\s+(?:есть|присутствует)\b"),
            re!(r"\bedit\s+отсутствует\b"),
        ),
        (
            "cancel",
            re!(r"\bcancel\s+(?:есть|присутствует)\b"),
            re!(r"\bcancel\s+отсутствует\b"),
        ),
    ];
    for (key, yes, no) in markers.iter().take(1) {
        if yes.is_match(&text) {
            result.insert(key, true);
        }
        if no.is_match(&text) {
            result.insert(key, false);
        }
    }
    if implicit {
        for m in re!(r"\b(?:нет|не)\s+((?:edit|cancel|owner_stop)(?:(?:/|,|\s+и\s+|\s+или\s+)(?:edit|cancel|owner_stop))*)").captures_iter(&text) {
            for key in PENDING { if words(&m[1]).any(|word| word==key) { result.insert(key,false); } }
        }
        for (key, yes, no) in markers {
            if yes.is_match(&text)
                || (key == "owner_stop" && re!(r"\bowner_stop\s+присутствует\b").is_match(&text))
            {
                result.insert(key, true);
            }
            if no.is_match(&text) {
                result.insert(key, false);
            }
        }
    }
    result
}

#[derive(Default)]
struct Guard {
    numbers: BTreeMap<String, Vec<(String, i128)>>,
    categories: Categories,
    prose: Vec<String>,
}

fn category(categories: &mut Categories, field: &str, values: &[&str]) {
    match categories.entry(field.into()) {
        std::collections::btree_map::Entry::Occupied(mut prior) => prior
            .get_mut()
            .retain(|value| values.contains(&value.as_str())),
        std::collections::btree_map::Entry::Vacant(new) => {
            new.insert(values.iter().map(|v| (*v).to_owned()).collect());
        }
    }
}

fn explicit(text: &str) -> Result<Guard> {
    let mut guard = Guard::default();
    let normalized = clean(text).to_lowercase();
    for raw in normalized.split(';') {
        let raw = raw.trim();
        if matches!(raw, "" | "—" | "-") {
            continue;
        }
        let nums = numeric(raw)?;
        let mut consumed = !nums.is_empty();
        for (field, predictions) in nums {
            guard.numbers.entry(field.into()).or_default().extend(
                predictions
                    .into_iter()
                    .map(|(op, value)| (op.to_owned(), value)),
            );
        }
        let mut clause = raw.to_owned();
        for found in number_matches(raw).collect::<Vec<_>>().into_iter().rev() {
            let whole = found.get(0).expect("whole match");
            clause.replace_range(whole.range(), " ");
        }
        clause = re!(r"\bпосле этого\b")
            .replace_all(&clause, " ")
            .into_owned();

        let bits = pending(raw, false);
        if !bits.is_empty() {
            for (key, value) in bits {
                category(
                    &mut guard.categories,
                    &format!("pending.{key}"),
                    &[if value { "true" } else { "false" }],
                );
            }
            clause = re!(r"\bpending\b[^;]*")
                .replace_all(&clause, " ")
                .into_owned();
            consumed = true;
        }
        macro_rules! take {
            ($pattern:expr,$field:expr,$values:expr) => {{
                let matcher = $pattern;
                let found: Vec<_> = matcher.captures_iter(&clause).collect();
                if !found.is_empty() {
                    let mut changed = clause.clone();
                    for capture in found.into_iter().rev() {
                        let range = capture.get(0).expect("whole match").range();
                        let apply = $values;
                        apply(&mut guard.categories, $field, &capture);
                        changed.replace_range(range, " ");
                    }
                    clause = changed;
                    consumed = true;
                }
            }};
        }
        let empty = |cats: &mut Categories, field, m: &Captures<'_>| {
            category(
                cats,
                field,
                &[if &m[1] == "пуст" {
                    "empty"
                } else {
                    "nonempty"
                }],
            )
        };
        take!(
            re!(r"\btask\.children\s+(пуст|непуст)\b"),
            "children",
            empty
        );
        take!(
            re!(r"\bqueue_ticket\s+(пуст|непуст)\b"),
            "queue_ticket",
            empty
        );
        if clause.contains("session")
            && ["resumable", "parked", "readback"]
                .iter()
                .any(|term| clause.contains(term))
        {
            category(
                &mut guard.categories,
                "session",
                &[if re!(r"\bнет\b|\bне подтвержд").is_match(&clause) {
                    "not_resumable"
                } else {
                    "resumable"
                }],
            );
            clause.clear();
            consumed = true;
        }
        let selected =
            |cats: &mut Categories, field, m: &Captures<'_>| category(cats, field, &[&m[1]]);
        for (pattern, field) in [
            (re!(r"\btask\.kind\s*=\s*(change|report)\b"), "task_kind"),
            (
                re!(r"\breviewsubject\.kind\s*=\s*(code_candidate|report|no_change)\b"),
                "review_subject_kind",
            ),
            (
                re!(r"\bresult_class\s*=\s*(change|no_change|report|missing|invalid)\b"),
                "result_class",
            ),
            (
                re!(r"\bresult\.kind\s*=\s*(change|no_change|report)\b"),
                "result_class",
            ),
            (
                re!(r"\bprovider_state\s*=\s*(terminal_ok|terminal_fail|terminal_cancel)\b"),
                "provider_state",
            ),
            (
                re!(r"\bimport_outcome\s*=\s*(ready|unavailable|secret_found)\b"),
                "import_outcome",
            ),
            (re!(r"\bclass\s*=\s*(route|other)\b"), "launch_class"),
        ] {
            take!(pattern, field, selected);
        }
        let mut changed = clause.clone();
        for m in re!(r"\bkind\s*=\s*(change|report)\b")
            .captures_iter(&clause)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
        {
            let found = m.get(0).expect("whole match");
            if clause[..found.start()]
                .chars()
                .next_back()
                .is_none_or(|ch| !(word(ch) || ch == '.'))
            {
                category(&mut guard.categories, "task_kind", &[&m[1]]);
                changed.replace_range(found.range(), " ");
                consumed = true;
            }
        }
        clause = changed;
        for (matcher, field, values) in [
            (
                re!(r"\bresult\s*=\s*no_commit/no_change\b"),
                "result_class",
                &["missing"][..],
            ),
            (
                re!(r"\bresult\s*=\s*no_change\b"),
                "result_class",
                &["no_change"][..],
            ),
            (
                re!(r"\bresult\s*!=\s*no_change\b"),
                "result_class",
                &["change", "report", "missing", "invalid"][..],
            ),
            (
                re!("cloud_import_allowed"),
                "cloud_import_allowed",
                &["true"][..],
            ),
        ] {
            take!(
                matcher,
                field,
                |cats: &mut Categories, field, _: &Captures<'_>| category(cats, field, values)
            );
        }
        take!(
            re!(r"\b(?:review_required|review)\s*=\s*(true|false)\b"),
            "review_required",
            selected
        );
        let other = re!(r"blocked reason\s*!=\s*cant|blocked reason не cant");
        if other.is_match(&clause) {
            take!(
                other,
                "blocked_reason",
                |cats: &mut Categories, field, _: &Captures<'_>| category(cats, field, &["other"])
            );
        } else {
            take!(
                re!(r"blocked reason\s*=\s*cant"),
                "blocked_reason",
                |cats: &mut Categories, field, _: &Captures<'_>| category(cats, field, &["cant"])
            );
        }
        if clause.contains("вид") {
            let values: Vec<_> = GATE
                .into_iter()
                .filter(|kind| words(&clause).any(|word| word == *kind))
                .collect();
            if !values.is_empty() {
                category(&mut guard.categories, "gate_kind", &values);
                clause = re!(r"\bвид\b[^;]*").replace_all(&clause, " ").into_owned();
                consumed = true;
            }
        }
        take!(
            re!(r"\bverdict\s*(!=|=)\s*([^;]+)"),
            "verdict",
            |cats: &mut Categories, field, m: &Captures<'_>| {
                let values: Vec<_> = VERDICT
                    .into_iter()
                    .filter(|verdict| words(&m[2]).any(|word| word == *verdict) == (&m[1] == "="))
                    .collect();
                category(cats, field, &values);
            }
        );
        if clause.contains("owner_stop")
            && ["отсутствует", "есть", "нет"]
                .iter()
                .any(|term| clause.contains(term))
        {
            category(
                &mut guard.categories,
                "owner_stop",
                &[if clause.contains("есть") {
                    "true"
                } else {
                    "false"
                }],
            );
            clause = re!(r"\bowner_stop\s+(?:есть|отсутствует|нет)\b")
                .replace_all(&clause, " ")
                .into_owned();
            consumed = true;
        }
        let residue = re!(r"[,:()\s]+").replace_all(&clause, " ");
        if !residue.trim().is_empty() {
            guard.prose.push(residue.trim().into());
        } else if !consumed {
            guard.prose.push(raw.into());
        }
    }
    guard.prose.sort();
    Ok(guard)
}

fn critical<'a>(sets: impl IntoIterator<Item = &'a Guard>, field: &str) -> BTreeSet<i128> {
    let mut values = BTreeSet::from([0]);
    for (_, bound) in sets
        .into_iter()
        .filter_map(|set| set.numbers.get(field))
        .flatten()
    {
        values.extend(
            [bound - 1, *bound, bound + 1]
                .into_iter()
                .filter(|value| *value >= 0),
        );
    }
    values
}

fn compatible(left: &Guard, right: &Guard) -> bool {
    left.prose == right.prose
        && left.categories.iter().all(|(key, values)| {
            right
                .categories
                .get(key)
                .is_none_or(|other| !values.is_disjoint(other))
        })
        && left
            .numbers
            .keys()
            .chain(right.numbers.keys())
            .all(|field| {
                critical([left, right], field).into_iter().any(|value| {
                    left.numbers
                        .get(field)
                        .into_iter()
                        .chain(right.numbers.get(field))
                        .flatten()
                        .all(|(op, bound)| accepts(value, op, *bound))
                })
            })
}

fn add_once(problems: &mut Vec<String>, message: String) {
    if !problems.contains(&message) {
        problems.push(message);
    }
}

fn pending_partition(
    (source, event): (&str, &str),
    expressions: &[&str],
    specs: &[Guard],
    problems: &mut Vec<String>,
) {
    if !matches!(
        event,
        "step_rejected"
            | "step_lease_lost"
            | "step_cancelled"
            | "reconcile_absent"
            | "pending_cancel"
    ) {
        return;
    }
    let parsed: Vec<_> = expressions
        .iter()
        .map(|guard| pending(guard, event == "reconcile_absent"))
        .collect();
    if parsed.iter().all(BTreeMap::is_empty) {
        return;
    }
    if event == "pending_cancel" {
        if expressions.len() != 1
            || !PENDING.into_iter().all(|bit| expressions[0].contains(bit))
            || !expressions[0].contains("или")
        {
            problems.push(format!(
                "pending_cancel должен покрывать cancel, edit или owner_stop: {source} + {event}"
            ));
        }
        return;
    }
    for flags in 0_u8..8 {
        if event == "step_cancelled" && flags == 0 {
            continue;
        }
        let assignment: BTreeMap<_, _> = PENDING
            .into_iter()
            .enumerate()
            .map(|(i, key)| (key, flags & (1 << i) != 0))
            .collect();
        let mut label = PENDING
            .into_iter()
            .filter(|key| assignment[key])
            .map(|key| format!("pending.{key}"))
            .collect::<Vec<_>>()
            .join(",");
        if label.is_empty() {
            label = "empty".into();
        }
        for session in ["resumable", "not_resumable"] {
            let hits = specs
                .iter()
                .zip(&parsed)
                .filter(|(spec, guard)| {
                    !guard.is_empty()
                        && guard.iter().all(|(key, value)| assignment[key] == *value)
                        && spec
                            .categories
                            .get("session")
                            .is_none_or(|states| states.contains(session))
                })
                .count();
            if hits != 1 {
                let kind = if hits == 0 {
                    "дыра"
                } else {
                    "пересечение"
                };
                problems.push(format!(
                    "{kind} pending guard: {source} + {event} ({label})"
                ));
            }
        }
    }
}

fn numeric_required(
    pair: (&str, &str),
) -> &'static [(&'static str, &'static [(&'static str, i128)])] {
    const TWO: &[(&str, i128)] = &[("<", 2), (">=", 2)];
    const THREE: &[(&str, i128)] = &[("<", 3), (">=", 3)];
    match pair {
        ("running", "result_report") | ("checking", "checks_red") => &[("false_done", TWO)],
        ("checking", "check_infra") => &[("CheckRun.error_retries", TWO)],
        ("review", "review_reject") => &[("review_rejects", THREE)],
        ("running", "no_progress") => &[
            ("no_progress_turns", &[(">=", 15), ("<=", 15), (">=", 16)]),
            ("no_progress", TWO),
        ],
        ("running", "blocked") => &[("cant", TWO)],
        ("running", "runtime_died") => &[("restarts_10min", THREE)],
        ("claimed", "launch_failed" | "claim_ttl" | "runtime_died")
        | ("running", "resume_failed") => &[("launch_failures", THREE)],
        ("held", "aux_died") => &[("aux_restarts", THREE)],
        _ => &[],
    }
}

pub(super) fn check_pair(
    name: &str,
    pair @ (source, event): (&str, &str),
    raw: &[&str],
    problems: &mut Vec<String>,
) -> Result<()> {
    let normalized: Vec<_> = raw
        .iter()
        .map(|guard| reducer_label().replace(&clean(guard), "").into_owned())
        .collect();
    let normalized: Vec<_> = normalized.iter().map(String::as_str).collect();
    if normalized.len() > 1 {
        if normalized.iter().collect::<BTreeSet<_>>().len() != normalized.len() {
            problems.push(format!("дублирующийся guard: {name}, {source} + {event}"));
        }
        if normalized
            .iter()
            .any(|guard| matches!(*guard, "—" | "-" | ""))
        {
            problems.push(format!(
                "безусловный guard соседствует с условным: {name}, {source} + {event}"
            ));
        }
    }
    let specs = normalized
        .iter()
        .map(|guard| explicit(guard))
        .collect::<Result<Vec<_>>>()?;
    for (i, left) in specs.iter().enumerate() {
        for right in &specs[i + 1..] {
            if !left.numbers.is_empty() && !right.numbers.is_empty() && compatible(left, right) {
                add_once(
                    problems,
                    format!("пересечение числовых guard: {source} + {event}"),
                );
            }
        }
    }
    let fields: BTreeSet<_> = specs.iter().flat_map(|spec| spec.numbers.keys()).collect();
    if fields.len() == 1
        && pair != ("running", "no_progress")
        && let Some(field) = fields.first()
    {
        let mut scopes: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for spec in &specs {
            if spec.numbers.contains_key(*field) {
                scopes
                    .entry((&spec.prose, &spec.categories))
                    .or_default()
                    .push(spec);
            }
        }
        for scope in scopes.values().filter(|scope| scope.len() >= 2) {
            for value in critical(scope.iter().copied(), field) {
                let hits = scope
                    .iter()
                    .filter(|spec| {
                        spec.numbers[*field]
                            .iter()
                            .all(|(op, bound)| accepts(value, op, *bound))
                    })
                    .count();
                if hits != 1 {
                    let kind = if hits == 0 {
                        "дыра"
                    } else {
                        "пересечение"
                    };
                    add_once(
                        problems,
                        format!("{kind} числового guard: {source} + {event}, {field}={value}"),
                    );
                }
            }
        }
    }
    pending_partition(pair, &normalized, &specs, problems);
    let report = name == "Task" && pair == ("running", "result_report");
    let review: Vec<_> = normalized
        .iter()
        .filter(|guard| !report || !guard.starts_with("Missing report content"))
        .map(|guard| {
            re!(r"(?i)\breview\s*=\s*(true|false)\b")
                .captures(guard)
                .map(|m| m[1].to_lowercase())
        })
        .collect();
    if review.iter().any(Option::is_some) {
        if review.iter().any(Option::is_none) {
            problems.push(format!(
                "неполное разбиение review: {name}, {source} + {event}"
            ));
        } else if review.len() != 2 || review[0] == review[1] {
            problems.push(format!(
                "дыра или пересечение review guard: {name}, {source} + {event}"
            ));
        }
    }
    if name != "Task" {
        return Ok(());
    }
    let has = |term| normalized.iter().any(|guard| guard.contains(term));
    match pair {
        ("running", "result_change") if normalized.len() != 1 || !has("есть новый коммит") => {
            problems.push("result_change требует единственную ветвь с новым коммитом".into())
        }
        ("running", "result_report")
            if normalized.len() != 4 || review.len() != 2 || review.iter().any(Option::is_none) =>
        {
            problems
                .push("result_report требует две ветви пустого отчёта и две ветви review".into())
        }
        ("running", "blocked") => {
            if !has("blocked reason не cant") && !has("blocked reason != cant") {
                problems.push("нет ветви нового типа blocked: running + blocked".into());
            }
            if !has("cant >= 2") {
                problems.push("нет ветви второго cant: running + blocked".into());
            }
        }
        ("review", "review_accept") => {
            for ticket in ["пуст", "непуст"] {
                let term = format!("queue_ticket {ticket}");
                let hits = normalized
                    .iter()
                    .filter(|guard| {
                        [
                            "ReviewSubject.kind = code_candidate",
                            "kind = change",
                            "result != no_change",
                            &term,
                        ]
                        .iter()
                        .all(|term| guard.contains(term))
                    })
                    .count();
                if hits != 1 {
                    let kind = if hits == 0 {
                        "дыра"
                    } else {
                        "пересечение"
                    };
                    problems.push(format!(
                        "{kind} review_accept code_candidate для queue_ticket {ticket}"
                    ));
                }
            }
            if !normalized.iter().any(|guard| {
                ["ReviewSubject.kind = report", "kind = report", "no_change"]
                    .iter()
                    .all(|term| guard.contains(term))
            }) {
                problems.push("дыра review_accept для report/no_change → done".into());
            }
        }
        ("held", "edit") => {
            for branch in [
                "held_reason = blocked:unclear",
                "held_reason = gate:",
                "другие held_reason",
            ] {
                if !has(branch) {
                    problems.push(format!("дыра held + edit: нет ветви {branch}"));
                }
            }
        }
        ("held", "verdict" | "gate_rejected") => {
            let (dimension, label, required) = if event == "verdict" {
                ("verdict", "Verdict", &VERDICT[..])
            } else {
                ("gate_kind", "Gate kind", &GATE[..])
            };
            for (i, left) in specs.iter().enumerate() {
                for right in &specs[i + 1..] {
                    if let (Some(a), Some(b)) = (
                        left.categories.get(dimension),
                        right.categories.get(dimension),
                    ) && !a.is_disjoint(b)
                        && compatible(left, right)
                    {
                        add_once(
                            problems,
                            format!("пересечение {dimension} guard: {source} + {event}"),
                        );
                    }
                }
            }
            let used: BTreeSet<_> = specs
                .iter()
                .filter_map(|spec| spec.categories.get(dimension))
                .flatten()
                .map(String::as_str)
                .collect();
            let missing: Vec<_> = required
                .iter()
                .copied()
                .filter(|needed| !used.contains(needed))
                .collect();
            if !missing.is_empty() {
                problems.push(format!("дыра {label} guard: отсутствуют {missing:?}"));
            }
        }
        _ => (),
    }
    let mut observed = BTreeMap::<_, BTreeSet<_>>::new();
    for guard in normalized {
        for (field, found) in numeric(guard)? {
            observed.entry(field).or_default().extend(found);
        }
    }
    for (field, expected) in numeric_required(pair) {
        let missing: Vec<_> = expected
            .iter()
            .filter(|rule| !observed.get(field).is_some_and(|set| set.contains(rule)))
            .collect();
        if !missing.is_empty() {
            problems.push(format!(
                "дыра numeric guard: {source} + {event} / {field}, нет {missing:?}"
            ));
        }
    }
    Ok(())
}

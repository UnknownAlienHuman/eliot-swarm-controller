mod guards;

use crate::{Result, source, workspace::Workspace};
use regex::Regex;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

macro_rules! re {
    ($value:expr) => {{
        static VALUE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new($value).expect("constant automata pattern"));
        &*VALUE
    }};
}
use re;

const MACHINES: [(&str, &str, &[&str]); 5] = [
    ("Task", "ready", &["done", "cancelled"]),
    ("Attempt", "starting", &["stopped"]),
    ("Delivery", "stored", &["applied", "expired", "rejected"]),
    (
        "IntegrationStep",
        "planned",
        &["done", "failed", "cancelled"],
    ),
    ("Gate", "open", &["rejected", "superseded"]),
];

struct Table {
    columns: Vec<String>,
    rows: Vec<Vec<String>>,
}

type Row<'a> = BTreeMap<&'a str, &'a str>;
type Tables = BTreeMap<String, Vec<Table>>;
type Events = BTreeMap<String, BTreeSet<String>>;
type Edges<'a> = BTreeMap<&'a str, BTreeSet<&'a str>>;

impl Table {
    fn rows(&self) -> impl Iterator<Item = Row<'_>> {
        self.rows.iter().map(|cells| {
            self.columns
                .iter()
                .enumerate()
                .map(|(i, name)| (name.as_str(), cells.get(i).map_or("", String::as_str)))
                .collect()
        })
    }
    fn has(&self, name: &str) -> bool {
        self.columns.iter().any(|column| column == name)
    }
}

fn rows(table: Option<&Table>) -> impl Iterator<Item = Row<'_>> {
    table.into_iter().flat_map(Table::rows)
}

fn cell<'a>(row: &Row<'a>, name: &str) -> &'a str {
    row.get(name).copied().unwrap_or_default()
}

pub(super) fn clean(value: &str) -> String {
    value.replace(r"\_", "_").replace('`', "").trim().to_owned()
}

fn read_tables(md: &str) -> Tables {
    fn divider(row: &str) -> bool {
        row.trim()
            .trim_matches('|')
            .split('|')
            .all(|cell| re!(r"^\s*:?-{3,}:?\s*$").is_match(cell))
    }

    fn fields(row: &str) -> Vec<String> {
        row.trim().trim_matches('|').split('|').map(clean).collect()
    }

    let heading_pattern = re!(r"^#{2,6}\s+(.+?)\s*#*\s*$");
    let mut tables = Tables::new();
    let mut heading = None;
    let mut lines = source::lines(md).peekable();
    while let Some(line) = lines.next() {
        if let Some(title) = heading_pattern.captures(line) {
            heading = Some(title[1].trim().to_owned());
        } else if let Some(title) = &heading
            && line.trim_start().starts_with('|')
        {
            let mut raw = Vec::new();
            while let Some(row) = lines.next_if(|row| row.trim_start().starts_with('|')) {
                raw.push(row);
            }
            if raw.first().is_some_and(|row| divider(row)) {
                tables.entry(title.clone()).or_default().push(Table {
                    columns: fields(line),
                    rows: raw
                        .into_iter()
                        .skip(1)
                        .filter(|row| !divider(row))
                        .map(fields)
                        .collect(),
                });
            }
        }
    }
    tables
}

fn first<'a>(tables: &'a Tables, heading: &str, problems: &mut Vec<String>) -> Option<&'a Table> {
    let found = tables.get(heading).map_or(&[][..], Vec::as_slice);
    match found.len() {
        0 => problems.push(format!("нет таблицы: {heading}")),
        1 => (),
        n => problems.push(format!(
            "ожидалась одна таблица под заголовком {heading}, найдено {n}"
        )),
    }
    found.first()
}

fn states(cell: &str) -> BTreeSet<&str> {
    cell.split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .flat_map(|part| {
            let group: &[&str] = match part {
                "АГЕНТ" => &["claimed", "running", "checking", "review", "queued"],
                "РАБОЧИЕ" => &[
                    "claimed",
                    "running",
                    "checking",
                    "review",
                    "queued",
                    "integrating",
                ],
                "НЕФИНАЛЬНЫЕ" => &[
                    "ready",
                    "claimed",
                    "running",
                    "checking",
                    "review",
                    "queued",
                    "integrating",
                    "held",
                ],
                _ => std::slice::from_ref(&part),
            };
            group.to_vec()
        })
        .collect()
}

fn event_map(table: Option<&Table>, problems: &mut Vec<String>) -> Events {
    let Some(table) = table else {
        return Events::new();
    };
    for column in ["Событие", "Где может прийти"] {
        if !table.has(column) {
            problems.push(format!("таблица События Task: нет колонки {column}"));
            return Events::new();
        }
    }
    let mut result = Events::new();
    for row in table.rows() {
        let event = cell(&row, "Событие");
        if event.is_empty() {
            problems.push("таблица События Task: пустое событие".into());
            continue;
        }
        let states = states(cell(&row, "Где может прийти"));
        if states.is_empty() {
            problems.push(format!(
                "таблица События Task: нет допустимых состояний для {event}"
            ));
        }
        if result
            .insert(
                event.into(),
                states.into_iter().map(str::to_owned).collect(),
            )
            .is_some()
        {
            problems.push(format!("таблица События Task: дубликат события {event}"));
        }
    }
    result
}

fn reach<'a>(start: impl IntoIterator<Item = &'a str>, edges: &Edges<'a>) -> BTreeSet<&'a str> {
    let mut seen: BTreeSet<_> = start.into_iter().collect();
    let mut queue: VecDeque<_> = seen.iter().copied().collect();
    while let Some(current) = queue.pop_front() {
        for target in edges.get(current).into_iter().flatten() {
            if seen.insert(target) {
                queue.push_back(target);
            }
        }
    }
    seen
}

fn analyse(
    (name, initial, finals): (&str, &'static str, &'static [&'static str]),
    table: Option<&Table>,
    events: &Events,
) -> Result<(usize, Vec<String>)> {
    let Some(table) = table else {
        return Ok((0, vec![format!("нет таблицы переходов: {name}")]));
    };
    let mut problems = Vec::new();
    let columns = ["Из", "Событие", "Условие", "В", "Gate"];
    for column in columns {
        if !table.has(column) {
            problems.push(format!("{name}: нет колонки {column}"));
        }
    }
    if columns[..4].iter().any(|column| !table.has(column)) {
        return Ok((0, problems));
    }

    let mut expanded = Vec::new();
    for row in table.rows() {
        let source = states(cell(&row, "Из"));
        if source.is_empty() {
            problems.push(format!("{name}: пустой исходный статус в строке {row:?}"));
        }
        expanded.extend(
            source
                .into_iter()
                .map(|state| {
                    (
                        state,
                        cell(&row, "Событие"),
                        cell(&row, "Условие"),
                        cell(&row, "В"),
                        cell(&row, "Gate"),
                    )
                })
                .collect::<Vec<_>>(),
        );
    }

    let mut known: BTreeSet<_> = finals.iter().copied().chain([initial]).collect();
    let (mut origins, mut gate_targets) = (BTreeSet::new(), BTreeSet::new());
    let mut guards = BTreeMap::<_, Vec<_>>::new();
    let mut edges = Edges::new();
    for &(source, event, guard, destination, gate) in &expanded {
        known.insert(source);
        guards.entry((source, event)).or_default().push(guard);
        if event.is_empty() {
            problems.push(format!("{name}: пустое имя события из {source}"));
        }
        if finals.contains(&source) {
            problems.push(format!(
                "{name}: исходящий переход из финального состояния: {source} + {event}"
            ));
        }
        let gated = !matches!(gate, "—" | "-" | "");
        if destination == "игнор" {
            if gated {
                problems.push(format!(
                    "{name}: игнор не может ждать Gate: {source} + {event}"
                ));
            }
            continue;
        }
        if matches!(destination, "prev" | "gate_wait") {
            if source != "held" {
                problems.push(format!(
                    "{name}: {destination} разрешён только из held, найдено из {source} + {event}"
                ));
            }
        } else {
            let target = if destination == "=" {
                source
            } else if destination.starts_with("held(") {
                "held"
            } else {
                destination
            };
            known.insert(target);
            edges.entry(source).or_default().insert(target);
            if target == "held" && source != "held" || gated {
                origins.insert(source);
            }
            if gated {
                gate_targets.insert(target);
            }
        }
        if gated {
            edges.entry(source).or_default().insert("held");
        }
    }
    for (source, _, _, destination, _) in expanded.iter().copied() {
        let targets = match destination {
            "prev" => &origins,
            "gate_wait" => &gate_targets,
            _ => continue,
        };
        edges.entry(source).or_default().extend(targets);
        known.extend(targets);
    }
    for (&pair, expressions) in &guards {
        guards::check_pair(name, pair, expressions, &mut problems)?;
    }
    if name == "Task" {
        for &(source, event, _, _, _) in &expanded {
            match events.get(event) {
                None => problems.push(format!(
                    "Task: событие не объявлено в таблице событий: {event}"
                )),
                Some(in_states) if !in_states.contains(source) => problems.push(format!(
                    "Task: переход вне разрешённых состояний: {event} из {source}"
                )),
                _ => (),
            }
        }
        for (event, permitted) in events {
            for source in permitted {
                if !finals.contains(&source.as_str())
                    && !guards.contains_key(&(source.as_str(), event.as_str()))
                {
                    problems.push(format!(
                        "Task: нет пары для разрешённого события: {event} из {source}"
                    ));
                }
            }
        }
    }

    let forward = reach([initial], &edges);
    let mut reverse = Edges::new();
    for (source, targets) in &edges {
        for target in targets {
            reverse.entry(target).or_default().insert(source);
        }
    }
    let terminal = reach(finals.iter().copied(), &reverse);
    for state in &known {
        if !forward.contains(state) {
            problems.push(format!("{name}: недостижимо состояние {state}"));
        }
        if !finals.contains(state)
            && !edges
                .get(state)
                .is_some_and(|targets| targets.iter().any(|target| target != state))
        {
            problems.push(format!(
                "{name}: нет выхода из нефинального состояния {state}"
            ));
        }
        if !terminal.contains(state) {
            problems.push(format!(
                "{name}: нефинальное состояние не ведёт к финалу {state}"
            ));
        }
    }
    Ok((known.len(), problems))
}

fn required(
    text: &str,
    terms: &[&str],
    error: impl Fn(&str) -> String,
    problems: &mut Vec<String>,
) {
    for term in terms {
        if !text.contains(term) {
            problems.push(error(term));
        }
    }
}

fn contracts(md: &str, transitions: &[Option<&Table>], problems: &mut Vec<String>) {
    const RULES: &[&str] = &[
        "native_progress_stalled",
        "verified process-family CPU/IO",
        "30 minutes",
        "Owner Envelope",
        "Do not interrupt, retry",
    ];
    required(
        &clean(md),
        RULES,
        |term| format!("нет обязательного правила shared progress detector: {term}"),
        problems,
    );
    for (heading, terms) in [
        (
            "Fencing и scoped outbox команд Runtime",
            &[
                "attempt_id",
                "task_id",
                "rev",
                "gen",
                "op_id",
                "COMMIT",
                "unknown",
                "author_attempt_id",
                "provider_hint",
                "provider_hold",
            ][..],
        ),
        (
            "Счётчики Task",
            &[
                "false_done",
                "review_rejects",
                "stop_blocks",
                "replacements",
                "launch_failures",
                "aux_restarts",
                "no_progress_turns",
                "no_progress",
                "restarts_10min",
                "cant",
            ][..],
        ),
    ] {
        let title = format!("### {heading}");
        let mut lines = source::lines(md);
        if lines.by_ref().any(|line| line.trim_end() == title) {
            let body = lines
                .take_while(|line| !(line.starts_with("### ") || line.starts_with("## ")))
                .collect::<Vec<_>>()
                .join("\n");
            required(
                &clean(&body),
                terms,
                |term| format!("в разделе {heading} нет обязательного поля/правила: {term}"),
                problems,
            );
        } else {
            problems.push(format!("нет нормативного раздела: {heading}"));
        }
    }
    let mut review = String::new();
    for row in rows(transitions[0]) {
        let source = states(cell(&row, "Из"));
        let event = cell(&row, "Событие");
        let guard = cell(&row, "Условие");
        let writes = cell(&row, "Что пишется");
        if source.contains("review") && matches!(event, "review_accept" | "review_reject") {
            if !guard.contains("author_attempt_id")
                || !guard.contains("Verdict.review_subject = Task.review_subject")
            {
                problems.push(format!(
                    "review result is not fenced by author_attempt_id and ReviewSubject: {event}"
                ));
            }
            if event == "review_accept" {
                review.push_str(&format!("{guard} {}\n", cell(&row, "В")));
            }
        }
        if source.contains("held") && event == "verdict" && !guard.contains("author_attempt_id") {
            problems.push("analyst Verdict не привязан к текущему author_attempt_id".into());
        }
        if source.contains("review") && event == "review_ttl" {
            if !writes.contains("отзывается") || !writes.contains("останавливается")
            {
                problems.push("review_ttl должен отозвать и остановить старый reviewer".into());
            }
            if guard.contains("aux_restarts >= 3") {
                if !writes.contains("не назначать") || !writes.contains("infra_fixed") {
                    problems.push("review_ttl на пределе должен оставить Task held(infra) без нового reviewer".into());
                }
            } else if !writes.contains("новый reviewer") || !writes.contains("attempt_id") {
                problems.push(
                    "review_ttl ниже предела должен назначить нового reviewer attempt_id".into(),
                );
            }
        }
        if source == BTreeSet::from(["integrating"])
            && event == "step_merged"
            && (!writes.contains("IntegrationStep.new_oid") || !writes.contains("merged_oid"))
        {
            problems.push(
                "step_merged должен сохранять фактический IntegrationStep.new_oid в merged_oid"
                    .into(),
            );
        }
    }
    if !review.contains("ReviewSubject.kind = code_candidate") || !review.contains("queued") {
        problems.push("review_accept: недостижима ветвь code_candidate → queued".into());
    }
    if !review.contains("ReviewSubject.kind = report")
        || !review.contains("no_change")
        || !review.contains("done")
    {
        problems.push("review_accept: недостижима ветвь report/no_change → done".into());
    }
    for row in rows(transitions[1]) {
        let event = cell(&row, "Событие");
        if matches!(event, "runtime_restarted" | "resume_requested" | "resumed")
            && !cell(&row, "Условие").contains("attempt_id")
            && !cell(&row, "Что пишется").contains("attempt_id")
        {
            problems.push(format!(
                "Attempt {event} не проверяет сохранённый, неотозванный attempt_id"
            ));
        }
    }
    if !md.contains("provider_hint")
        || !md
            .to_lowercase()
            .contains("текст ошибки сам hold не создаёт")
    {
        problems.push(
            "provider_hint должен оставаться информационным: текст ошибки сам Hold не создаёт"
                .into(),
        );
    }
    for row in rows(transitions[3]) {
        let writes = cell(&row, "Что пишется");
        if cell(&row, "Событие") == "ok"
            && (!writes.contains("receipt/OID по step") || !writes.contains("только push_main"))
        {
            problems.push("IntegrationStep.ok должен сохранять receipt по step; только push_main может завершить Task".into());
        }
    }
}

fn counters(
    md: &str,
    tables: &Tables,
    transitions: &[Option<&Table>],
    problems: &mut Vec<String>,
) -> usize {
    const HEADING: &str = "Счётчики Task";
    let inline = re!(r"(?m)^counters\s*=\s*\{([^}]+)\}")
        .captures(md)
        .map_or_else(
            || {
                problems.push("не найдена строка counters в состоянии Task".into());
                BTreeSet::new()
            },
            |found| {
                re!(r"([A-Za-z_][A-Za-z0-9_]*)\s*=")
                    .captures_iter(&clean(&found[1]))
                    .map(|field| field[1].to_owned())
                    .collect()
            },
        );
    let table = first(tables, HEADING, problems);
    let columns = ["Счётчик", "Увеличение", "Сброс / срок действия", "Область"];
    if let Some(table) = table {
        for column in columns {
            if !table.has(column) {
                problems.push(format!("в таблице {HEADING} нет колонки {column}"));
            }
        }
    }
    let mut names = BTreeSet::new();
    let mut duplicate = false;
    for row in rows(table) {
        let name = cell(&row, "Счётчик");
        duplicate |= !name.is_empty() && !names.insert(name.to_owned());
        for column in &columns[1..] {
            if cell(&row, column).is_empty() {
                problems.push(format!(
                    "пусто в {HEADING}: {} / {column}",
                    if name.is_empty() {
                        "(без имени)"
                    } else {
                        name
                    }
                ));
            }
        }
        let evidence: &[&str] = match name.to_lowercase().as_str() {
            "false_done" => &["checks_green", "gen+1"],
            "review_rejects" => &["review_accept", "gen+1"],
            "launch_failures" => &["успешный launch_ok", "infra_fixed"],
            "aux_restarts" => &["вход в новый review/analysis subject"],
            "stop_blocks" => &["f", "k", "оба известны и изменились"],
            "replacements" => &["не сбрасывается"],
            "no_progress_turns" | "no_progress" => &["доказанном прогрессе", "gen+1"],
            "restarts_10min" => &["скользящем 10-минутном окне"],
            "cant" => &["иной тип blocked", "прогресс"],
            _ => &[],
        };
        required(
            &cell(&row, "Сброс / срок действия").to_lowercase(),
            evidence,
            |term| format!("неполное правило сброса counter {name}: нет {term}"),
            problems,
        );
        if name.eq_ignore_ascii_case("aux_restarts")
            && !cell(&row, "Область")
                .to_lowercase()
                .contains("предел 3 после increment")
        {
            problems.push("не указан предел aux_restarts в таблице счётчиков".into());
        }
    }
    if duplicate {
        problems.push("повтор счётчика в таблице сбросов".into());
    }
    if inline != names {
        problems.push(format!(
            "поля counters и таблица правил не совпадают: нет в таблице={:?}, лишние={:?}",
            inline.difference(&names).collect::<Vec<_>>(),
            names.difference(&inline).collect::<Vec<_>>()
        ));
    }
    for table in transitions {
        for row in rows(*table) {
            for found in guards::numeric_explicit(cell(&row, "Условие")) {
                let field = found.0;
                if field != "CheckRun.error_retries" && !names.contains(field) {
                    problems.push(format!(
                        "числовой guard ссылается на неописанный счётчик: {field}"
                    ));
                }
            }
        }
    }
    names.len()
}

#[derive(Debug, Deserialize, Ord, PartialOrd, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct ReducerRow {
    entity: String,
    from: String,
    event: String,
    guard: String,
    to: String,
}

pub(super) fn reducer_label() -> &'static Regex {
    re!(r"\s*<!-- reducer: ([a-z][a-z_0-9]*) -->\s*$")
}

fn compare(
    ws: &Workspace,
    transitions: &[Option<&Table>],
    problems: &mut Vec<String>,
) -> Result<()> {
    let data = ws.capture(
        "cargo",
        &[
            "run",
            "--locked",
            "--quiet",
            "-p",
            "eliot-core",
            "--example",
            "reducer_table",
        ],
    )?;
    let values: Vec<ReducerRow> = serde_json::from_slice(&data)?;
    let mut exported = BTreeSet::new();
    for row in values {
        if !matches!(row.entity.as_str(), "Task" | "Attempt")
            || [&row.from, &row.event, &row.guard, &row.to]
                .iter()
                .any(|part| part.trim().is_empty())
        {
            return Err(format!("invalid transition row {row:?}").into());
        }
        if !exported.insert(row) {
            return Err("duplicate compiled reducer row".into());
        }
    }
    let implemented: BTreeSet<_> = exported
        .iter()
        .map(|row| (row.entity.as_str(), row.from.as_str(), row.event.as_str()))
        .collect();
    let entities: BTreeSet<_> = implemented.iter().map(|&(entity, _, _)| entity).collect();
    if entities != BTreeSet::from(["Task", "Attempt"]) {
        return Err("expected transitions for Task and Attempt".into());
    }
    let mut documented = BTreeSet::new();
    println!("== Admission reducer");
    for (entity, table) in [("Task", transitions[0]), ("Attempt", transitions[1])] {
        let (mut future, mut matched) = (0, 0);
        for row in rows(table) {
            let (event, guard, dest) = (
                cell(&row, "Событие"),
                cell(&row, "Условие"),
                cell(&row, "В"),
            );
            if dest == "игнор" {
                continue;
            }
            let label = reducer_label().captures(guard);
            let guard = label
                .as_ref()
                .and_then(|label| label.get(1))
                .map_or(guard, |value| value.as_str());
            for from in states(cell(&row, "Из")) {
                if (!implemented.contains(&(entity, from, event)) && label.is_none())
                    || (entity == "Task"
                        && from == "held"
                        && matches!(event, "cancel" | "edit")
                        && guard == "integration_owned")
                {
                    future += 1;
                    continue;
                }
                let entry = ReducerRow {
                    entity: entity.into(),
                    from: from.into(),
                    event: event.into(),
                    guard: guard.into(),
                    to: if dest == "=" { from } else { dest }.into(),
                };
                matched += usize::from(exported.contains(&entry));
                if !documented.insert(entry) {
                    problems.push(format!("Duplicate documented reducer row: {entity} {from} + {event} [{guard}] -> {dest}"));
                }
            }
        }
        println!(
            "{entity}: {matched} matching rows, {future} not implemented yet (expanded by source state)"
        );
    }
    for (difference, message) in [
        (
            exported.difference(&documented),
            "Reducer row missing from automata.md",
        ),
        (
            documented.difference(&exported),
            "Documented row differs from the reducer",
        ),
    ] {
        for row in difference {
            problems.push(format!(
                "{message}: {} {} + {} [{}] -> {}",
                row.entity, row.from, row.event, row.guard, row.to
            ));
        }
    }
    println!("Guard labels are compared literally. Equal rows do not prove equal guard semantics.");
    Ok(())
}

pub(crate) fn check(ws: &Workspace, path: &Path, reducer: bool) -> Result<Vec<String>> {
    let md = fs::read_to_string(path)?;
    let tables = read_tables(&md);
    let mut problems = Vec::new();
    let events = event_map(first(&tables, "События Task", &mut problems), &mut problems);
    let transitions: Vec<_> = MACHINES
        .iter()
        .map(|(name, _, _)| first(&tables, &format!("Переходы {name}"), &mut problems))
        .collect();
    contracts(&md, &transitions, &mut problems);
    let count = counters(&md, &tables, &transitions, &mut problems);
    let mut summaries = Vec::new();
    for (machine, table) in MACHINES.into_iter().zip(transitions.iter().copied()) {
        let (states, issues) = analyse(machine, table, &events)?;
        summaries.push((
            machine.0,
            states,
            table.map_or(0, |table| table.rows.len()),
            issues.len(),
        ));
        problems.extend(issues);
    }
    if reducer
        && problems.is_empty()
        && let Err(error) = compare(ws, &transitions, &mut problems)
    {
        problems.push(format!("Reducer table export failed: {error}"));
    }
    println!("== Автоматы");
    for (name, states, rows, issues) in &summaries {
        println!("{name}: состояний {states}, строк {rows}, проблем {issues}");
    }
    println!(
        "Counters: {count} fields verified; total transition rows {}; проблем всего {}",
        summaries.iter().map(|row| row.2).sum::<usize>(),
        problems.len()
    );
    Ok(problems)
}

pub(crate) fn report(path: &Path, reducer: bool) -> Result<()> {
    let ws = Workspace::discover()?;
    let problems = check(&ws, path, reducer)?;
    for problem in &problems {
        println!("  - {problem}");
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err("automata check failed".into())
    }
}

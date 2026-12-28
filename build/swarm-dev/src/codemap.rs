mod refs;

use crate::{
    Result,
    source::{self, Sources},
    workspace::{Metadata, Workspace},
};

pub(crate) const MAP: &str = "docs/swarm/code-map.toml";
pub(crate) const SOURCE_ROOTS: &[&str] = &["crates", "plugins", "apps", "build", "extensions"];
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

macro_rules! re {
    ($pattern:expr) => {{
        static VALUE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new($pattern).expect("constant code-map pattern"));
        &*VALUE
    }};
}
use re;

#[derive(Clone, Copy)]
pub(crate) enum Mode {
    Default,
    Stage(u8),
    OpenStage(u8),
}

impl Mode {
    fn stage(self) -> Option<u8> {
        match self {
            Self::Default => None,
            Self::Stage(n) | Self::OpenStage(n) => Some(n),
        }
    }
}

pub(crate) struct Report {
    pub(crate) errors: Vec<String>,
}

fn text<'a>(record: &'a toml::Value, key: &str) -> Option<&'a str> {
    record.get(key).and_then(toml::Value::as_str)
}
fn list<'a>(record: &'a toml::Value, key: &str) -> impl Iterator<Item = &'a toml::Value> {
    record
        .get(key)
        .and_then(toml::Value::as_array)
        .into_iter()
        .flatten()
}
fn stage(record: &toml::Value) -> Option<u8> {
    u8::try_from(record.get("stage")?.as_integer()?)
        .ok()
        .filter(|n| *n <= 12)
}
fn path_ok(path: &str) -> bool {
    !path.is_empty()
        && !path.contains('\\')
        && !path.starts_with('/')
        && !path.split('/').any(|part| part == "..")
}
fn source_ref(value: &str) -> Option<(&str, usize, usize)> {
    let m = re!(r"^(.+\.rs):([1-9][0-9]*)(?:-([1-9][0-9]*))?$").captures(value)?;
    let file = m.get(1)?.as_str();
    let first = m[2].parse::<usize>().ok()?;
    let last = m
        .get(3)
        .map_or(Some(first), |end| end.as_str().parse::<usize>().ok())?;
    (path_ok(file) && first <= last).then_some((file, first, last))
}

fn entry_checks(
    root: &Path,
    files: &Sources,
    entries: &[toml::Value],
    errors: &mut Vec<String>,
) -> Result<()> {
    const KEYS: &[&str] = &[
        "path",
        "fate",
        "stage",
        "why",
        "take",
        "target",
        "src",
        "edits",
        "whole_file",
    ];
    let mut seen = BTreeSet::new();
    for entry in entries {
        let Some(record) = entry.as_table() else {
            errors.push("code-map entry is not a table".into());
            continue;
        };
        let path = text(entry, "path").unwrap_or_default();
        let context = format!("запись {path}");
        for key in record.keys().filter(|key| !KEYS.contains(&key.as_str())) {
            errors.push(format!("{context}: неизвестный ключ {key:?}"));
        }
        for key in ["path", "fate", "stage", "why", "src"] {
            if !record.contains_key(key) {
                errors.push(format!("{context}: нет поля {key}"));
            }
        }
        if !seen.insert(path) {
            errors.push(format!("{context}: путь повторяется"));
        }
        let fate = text(entry, "fate").unwrap_or_default();
        if !matches!(fate, "keep" | "donor" | "rewrite" | "delete") {
            errors.push(format!("{context}: неверный fate {fate:?}"));
        }
        if !matches!(
            text(entry, "src"),
            Some("reuse-map" | "migration" | "inventory" | "checked" | "inferred")
        ) {
            errors.push(format!("{context}: неверный src"));
        }
        if stage(entry).is_none() {
            errors.push(format!("{context}: stage не целое 0..12"));
        }
        if text(entry, "why").is_none_or(|why| why.trim().is_empty()) {
            errors.push(format!("{context}: why пуст"));
        }
        if (record.contains_key("take") || matches!(fate, "keep" | "donor"))
            && text(entry, "take").is_none_or(|take| take.trim().is_empty())
        {
            errors.push(format!("{context}: нужен непустой take"));
        }
        if let Some(whole) = record.get("whole_file") {
            match whole.as_bool() {
                None => errors.push(format!("{context}: whole_file должен быть true или false")),
                Some(true) if !matches!(fate, "rewrite" | "donor") => errors.push(format!(
                    "{context}: whole_file=true допустим только для rewrite или donor"
                )),
                _ => (),
            }
        }
        if fate == "delete" {
            if record.contains_key("target") {
                errors.push(format!("{context}: у delete не бывает target"));
            }
        } else if let Some(target) = text(entry, "target").filter(|target| path_ok(target)) {
            if !root
                .join("docs/swarm/implementation")
                .join(target)
                .is_file()
            {
                errors.push(format!(
                    "{context}: target {target:?} не файл в docs/swarm/implementation/"
                ));
            }
        } else {
            errors.push(format!("{context}: нужен относительный target без .."));
        }
        if let Some(edits) = record.get("edits") {
            if edits.as_array().is_none_or(Vec::is_empty) {
                errors.push(format!(
                    "{context}: edits должен быть непустым списком таблиц"
                ));
            }
            for edit in list(entry, "edits") {
                let Some(values) = edit.as_table() else {
                    errors.push(format!("{context}: элемент edits не таблица"));
                    continue;
                };
                if values
                    .keys()
                    .any(|key| !matches!(key.as_str(), "stage" | "what" | "refs" | "symbols"))
                    || stage(edit).is_none()
                    || text(edit, "what").is_none_or(|value| value.trim().is_empty())
                {
                    errors.push(format!("{context}: неверные stage, what или ключи edits"));
                }
                for kind in ["refs", "symbols"] {
                    let Some(value) = values.get(kind) else {
                        continue;
                    };
                    let Some(items) = value.as_array().filter(|items| !items.is_empty()) else {
                        errors.push(format!(
                            "{context}: edits.{kind} должен быть непустым списком непустых строк"
                        ));
                        continue;
                    };
                    let mut distinct = BTreeSet::new();
                    for item in items {
                        let valid = item.as_str().is_some_and(|value| match kind {
                            "refs" => source_ref(value).is_some(),
                            _ => re!(r"^(?:r#)?[A-Za-z_]\w*(?:::(?:r#)?[A-Za-z_]\w*)*$")
                                .is_match(value),
                        });
                        if !valid {
                            errors.push(format!("{context}: неверный edits.{kind}: {item:?}"));
                        }
                        if !distinct.insert(item.as_str()) {
                            errors.push(format!("{context}: повторы в edits.{kind}"));
                        }
                    }
                }
            }
        }
        if !path_ok(path) {
            errors.push(format!(
                "{context}: путь должен быть относительным и без .."
            ));
            continue;
        }
        let full = root.join(path);
        let retired = matches!(fate, "delete" | "donor");
        if path.ends_with('/') {
            if !full.is_dir() {
                if !retired {
                    errors.push(format!("{context}: пути нет в дереве (устаревшая запись)"));
                }
            } else if fate == "delete" {
                errors.push(format!(
                    "{context}: у delete путь — файл, каталог не допускается"
                ));
            } else {
                // Reuse indexed development roots and preserve explicit entries outside them.
                let count = if SOURCE_ROOTS
                    .iter()
                    .any(|part| path.starts_with(&format!("{part}/")))
                {
                    files
                        .keys()
                        .any(|candidate| candidate.starts_with(path) && candidate.ends_with(".rs"))
                } else {
                    let extra = source::current(root, &[path])?;
                    extra.keys().any(|candidate| candidate.ends_with(".rs"))
                };
                if !count {
                    errors.push(format!("{context}: каталог без файлов .rs"));
                }
            }
        } else if !full.exists() {
            if !retired {
                errors.push(format!("{context}: пути нет в дереве (устаревшая запись)"));
            }
        } else if !full.is_file() {
            errors.push(format!(
                "{context}: каталог пишется с '/' на конце, файл — без"
            ));
        } else if !path.ends_with(".rs") {
            errors.push(format!("{context}: не файл .rs"));
        }
    }
    Ok(())
}

pub(crate) fn stages(backlog: &str) -> Result<(BTreeSet<u8>, BTreeSet<u8>)> {
    let mut marks = BTreeMap::<u8, Vec<bool>>::new();
    let mut parallel = BTreeSet::new();
    let mut active = None;
    for line in source::lines(backlog) {
        if let Some(m) = re!(r"^#{2,3}\s+Этап\s+([0-9]+)\s*(?:\.|—|:|$)").captures(line) {
            let n = m[1].parse::<u8>()?;
            active = Some(n);
            marks.entry(n).or_default();
            continue;
        }
        if re!(r"^##\s").is_match(line) {
            active = None;
            continue;
        }
        if let Some(n) = active {
            if line == "Open alongside earlier stages." {
                parallel.insert(n);
            }
            if let Some(m) = re!(r"^\s*[-*]\s+\[([ xX])\](?:\s|$)").captures(line) {
                marks.entry(n).or_default().push(&m[1] != " ");
            }
        }
    }
    let done = marks
        .iter()
        .filter(|(_, rows)| !rows.is_empty() && rows.iter().all(|yes| *yes))
        .map(|(&n, _)| n)
        .collect::<BTreeSet<_>>();
    parallel.retain(|n| marks.get(n).is_some_and(|rows| !rows.is_empty()) && !done.contains(n));
    Ok((done, parallel))
}

fn edit_covers(edit: &toml::Value, source: &str, reference: &refs::Reference) -> bool {
    fn normalize(value: &str) -> &str {
        value.strip_prefix("r#").unwrap_or(value)
    }
    let range = list(edit, "refs")
        .filter_map(toml::Value::as_str)
        .filter_map(source_ref)
        .any(|(file, first, last)| file == source && (first..=last).contains(&reference.line));
    let full = normalize(&reference.symbol);
    let tail = full.rsplit("::").next().unwrap_or_default();
    range
        || list(edit, "symbols")
            .filter_map(toml::Value::as_str)
            .map(normalize)
            .any(|symbol| symbol == full || symbol == tail)
}

pub(crate) fn check(
    ws: &Workspace,
    meta: &Metadata,
    files: &Sources,
    entries: &[toml::Value],
    mode: Mode,
) -> Result<Report> {
    if entries.is_empty() {
        return Err("code-map.toml имеет пустой [[entry]]".into());
    }
    let mut errors = Vec::new();
    entry_checks(&ws.root, files, entries, &mut errors)?;
    let mut owned = BTreeMap::new();
    let mut count = BTreeMap::<_, usize>::new();
    let rust: Vec<_> = files
        .keys()
        .filter(|key| key.ends_with(".rs"))
        .map(String::as_str)
        .collect();
    for path in &rust {
        let record = entries
            .iter()
            .filter_map(|record| Some((text(record, "path")?, record)))
            .filter(|(candidate, _)| {
                path == candidate || (candidate.ends_with('/') && path.starts_with(candidate))
            })
            .max_by_key(|(candidate, _)| candidate.len());
        if let Some((_, record)) = record {
            *count
                .entry(text(record, "fate").unwrap_or_default())
                .or_default() += 1;
            owned.insert(*path, record);
        } else {
            errors.push(format!("файл не покрыт манифестом: {path}"));
        }
    }
    let backlog = fs::read_to_string(ws.root.join("docs/swarm/backlog.md"))?;
    let (done, mut open) = stages(&backlog)?;
    let earliest = (0..=12).find(|n| !done.contains(n));
    open.extend(earliest);
    let mut checked = done.union(&open).copied().collect::<BTreeSet<_>>();
    if let Some(stage) = mode.stage() {
        if matches!(mode, Mode::OpenStage(_)) && !open.contains(&stage) {
            errors.push(format!(
                "--open-stage {stage}: следующий незакрытый этап — {earliest:?}"
            ));
        }
        checked.insert(stage);
    }
    for (path, entry) in &owned {
        if let (Some(fate @ ("delete" | "donor")), Some(n)) = (text(entry, "fate"), stage(entry))
            && done.contains(&n)
        {
            errors.push(format!(
                "{path}: этап {n} закрыт в backlog.md, а файл ({fate}) ещё в дереве"
            ));
        }
    }
    let graph = refs::build(meta, files, &rust)?;
    for ((from, to), mut references) in graph {
        let (Some(a), Some(b)) = (owned.get(from), owned.get(to)) else {
            continue;
        };
        let (Some(fate @ ("delete" | "donor")), Some(n)) = (text(b, "fate"), stage(b)) else {
            continue;
        };
        if !checked.contains(&n) {
            continue;
        }
        let a_fate = text(a, "fate").unwrap_or_default();
        if stage(a).is_some_and(|s| s <= n)
            && (a_fate == "delete"
                || (matches!(a_fate, "rewrite" | "donor")
                    && a.get("whole_file").and_then(toml::Value::as_bool) == Some(true)
                    && text(a, "target").is_some()))
        {
            continue;
        }
        references.sort_unstable();
        for reference in references {
            if list(a, "edits").any(|edit| {
                stage(edit).is_some_and(|s| s <= n) && edit_covers(edit, from, &reference)
            }) {
                continue;
            }
            errors.push(format!("{from}:{}: ссылается на {to} ({fate}, этап {n}) [{}: {}]; добавьте edits stage <= {n} с refs или symbols либо whole_file=true для полной замены",reference.line,reference.kind,reference.symbol));
        }
    }
    let inferred = entries
        .iter()
        .filter(|record| text(record, "src") == Some("inferred"))
        .count();
    let counts = count
        .iter()
        .map(|(kind, value)| format!("{kind} {value}"))
        .collect::<Vec<_>>()
        .join(", ");
    println!(
        "записей {}, файлов .rs {}; по файлам: {counts}; записей src = inferred: {inferred}; закрытые этапы: {:?}; open stages: {:?}; проверяются: {:?}",
        entries.len(),
        rust.len(),
        done.into_iter().collect::<Vec<_>>(),
        open.into_iter().collect::<Vec<_>>(),
        checked.into_iter().collect::<Vec<_>>()
    );
    if let Some(selected) = mode.stage() {
        let mut entries_at: Vec<_> = entries
            .iter()
            .filter(|record| stage(record) == Some(selected))
            .collect();
        entries_at.sort_by_key(|record| text(record, "path"));
        for entry in entries_at {
            println!(
                "{:7} {}",
                text(entry, "fate").unwrap_or_default(),
                text(entry, "path").unwrap_or_default()
            );
        }
        for entry in entries {
            for edit in list(entry, "edits").filter(|record| stage(record) == Some(selected)) {
                println!(
                    "edits   {}: {}",
                    text(entry, "path").unwrap_or_default(),
                    text(edit, "what").unwrap_or_default()
                );
            }
        }
    }
    println!(
        "манифест: {} ({} ошибок)",
        if errors.is_empty() {
            "ok"
        } else {
            "провал"
        },
        errors.len()
    );
    Ok(Report { errors })
}

pub(crate) fn report(mode: Mode) -> Result<()> {
    let ws = Workspace::discover()?;
    let meta = ws.metadata()?;
    let sources = source::current(&ws.root, SOURCE_ROOTS)?;
    let map: toml::Table = toml::from_str(&fs::read_to_string(ws.root.join(MAP))?)?;
    let entries = map
        .get("entry")
        .and_then(toml::Value::as_array)
        .ok_or("code-map has no entries")?;
    let report = check(&ws, &meta, &sources, entries, mode)?;
    for error in &report.errors {
        println!("ОШИБКА: {error}");
    }
    if report.errors.is_empty() {
        Ok(())
    } else {
        Err("code-map check failed".into())
    }
}

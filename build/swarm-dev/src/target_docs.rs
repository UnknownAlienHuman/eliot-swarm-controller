use crate::{
    Result, codemap,
    source::{self, Sources},
    workspace::Workspace,
};
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

pub(crate) const DOCS: &str = "docs/swarm";
pub(crate) use codemap::{MAP, SOURCE_ROOTS};

macro_rules! re {
    ($value:expr) => {{
        static VALUE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new($value).expect("constant target-doc checker pattern"));
        &*VALUE
    }};
}

fn array<'a>(data: &'a toml::Value, name: &str) -> impl Iterator<Item = &'a toml::Value> {
    data.get(name)
        .and_then(toml::Value::as_array)
        .into_iter()
        .flatten()
}

fn old_symbols(entries: &[toml::Value], sources: &Sources) -> Result<Vec<String>> {
    let mut symbols = BTreeSet::new();
    let mut take = |entry| {
        for text in array(entry, "symbols")
            .filter_map(toml::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            symbols.insert(text.to_owned());
        }
    };
    for entry in entries {
        take(entry);
        for edit in array(entry, "edits") {
            take(edit);
        }
    }
    for entry in entries {
        for raw in array(entry, "edits")
            .flat_map(|edit| array(edit, "refs"))
            .filter_map(toml::Value::as_str)
        {
            let Some(reference) = re!(r"^(.+\.rs):([1-9][0-9]*)(?:-([1-9][0-9]*))?$").captures(raw)
            else {
                continue;
            };
            let Some(source) = sources.get(&reference[1]) else {
                continue;
            };
            let first = reference[2].parse::<usize>()?;
            let last = reference
                .get(3)
                .map_or(Ok(first), |end| end.as_str().parse::<usize>())?;
            for line in source::lines(&source.raw)
                .skip(first - 1)
                .take(last.saturating_sub(first - 1))
            {
                for qualified in
                    re!(r"(?:crate|self|super|[A-Za-z_]\w*)(?:::[A-Za-z_]\w+)+").find_iter(line)
                {
                    let word = qualified.as_str();
                    let begin = qualified.start();
                    let end = qualified.end();
                    if line[..begin].chars().next_back().is_some_and(word_or_colon)
                        || line[end..].chars().next().is_some_and(word_or_colon)
                    {
                        continue;
                    }
                    let parts: Vec<_> = word.trim_start_matches("r#").split("::").collect();
                    for offset in 0..parts.len() - 1 {
                        symbols.insert(parts[offset..].join("::"));
                    }
                }
            }
        }
    }
    let mut symbols: Vec<_> = symbols.into_iter().collect();
    symbols.sort_by_key(|symbol| (std::cmp::Reverse(symbol.chars().count()), symbol.clone()));
    Ok(symbols)
}

fn word_or_colon(ch: char) -> bool {
    ch == ':' || ch == '_' || ch.is_alphanumeric()
}

type Lines<'a> = &'a [(usize, &'a str)];

fn check_text(
    path: &str,
    lines: Lines<'_>,
    donor: bool,
    symbols: &[String],
    errors: &mut Vec<String>,
) {
    let mut first_donor = None;
    if donor {
        let mut start = 0;
        for paragraph in lines.split(|(_, line)| line.trim().is_empty()) {
            if let Some((line_no, first)) = paragraph.first()
                && paragraph.iter().any(|(_, line)| line.contains("Донор:"))
            {
                if !re!(r"^(?:\*\*Донор:\*\*|Донор:)\s*").is_match(first.trim()) {
                    errors.push(format!(
                        "{path}:{line_no}: Donor: must start a standalone paragraph"
                    ));
                } else if first_donor.is_some() {
                    errors.push(format!("{path}:{line_no}: more than one Donor: paragraph in this implementation block"));
                } else {
                    first_donor = Some(start..start + paragraph.len());
                }
            }
            start += paragraph.len() + 1;
        }
    }
    for (i, (line_no, line)) in lines.iter().enumerate() {
        if first_donor.as_ref().is_some_and(|range| range.contains(&i)) {
            continue;
        }
        let line = line.replace(r"\_", "_");
        for found in re!(r"(?:[A-Za-z0-9_.-]+/)*[A-Za-z0-9_.-]+\.rs\b(?::[0-9]+(?:[-–][0-9]+)?)?")
            .find_iter(&line)
        {
            if line[..found.start()]
                .chars()
                .next_back()
                .is_none_or(|ch| !(ch.is_alphanumeric() || matches!(ch, '_' | '.' | '/' | '-')))
            {
                errors.push(format!(
                    "{path}:{line_no}: current Rust source location in target contract: {}",
                    found.as_str()
                ));
            }
        }
        let line = re!(r"(\bswarm (?:--data-dir \$\w+ )?settings )save([\s`]|$)")
            .replace_all(&line, "$1$2");
        let mut tokens = BTreeSet::new();
        for found in re!(r"(?:r#)?[A-Za-z_]\w*(?:::(?:r#)?[A-Za-z_]\w*)*").find_iter(&line) {
            if line[..found.start()]
                .chars()
                .next_back()
                .is_some_and(word_or_colon)
                || line[found.end()..]
                    .chars()
                    .next()
                    .is_some_and(word_or_colon)
            {
                continue;
            }
            let parts: Vec<_> = found
                .as_str()
                .split("::")
                .map(|part| part.trim_start_matches("r#"))
                .collect();
            for offset in 0..parts.len() {
                tokens.insert(parts[offset..].join("::"));
            }
        }
        for symbol in symbols {
            if tokens.contains(symbol.trim_start_matches("r#")) {
                errors.push(format!(
                    "{path}:{line_no}: old code symbol in target contract: {symbol}"
                ));
            }
        }
    }
}

fn stage_sections(stage: usize, lines: Lines<'_>, errors: &mut Vec<String>) {
    let path = format!("{DOCS}/backlog.md (stage {stage})");
    let labels = [
        "Цель",
        "Что появляется",
        "Что удаляется",
        "Критерии приёмки",
        "Зависимости",
        "На реальной машине",
    ];
    let pattern = re!(
        r"^\s*(?:[-*]\s*)?\*\*(Цель|Что появляется|Что удаляется|Критерии приёмки|Зависимости|На реальной машине)\.\*\*"
    );
    let mut positions = Vec::new();
    let mut counts = BTreeMap::new();
    for (i, (_, line)) in lines.iter().enumerate() {
        if let Some(capture) = pattern.captures(line) {
            let label = capture.get(1).expect("label capture").as_str();
            *counts.entry(label).or_insert(0) += 1;
            positions.push((i, label, capture.get(0).expect("whole match").end()));
        }
    }
    for label in labels {
        match counts.get(label).copied().unwrap_or(0) {
            0 => errors.push(format!("{path}: missing stage section: {label}")),
            1 => (),
            _ => errors.push(format!("{path}: duplicate stage section: {label}")),
        }
    }
    for (ordinal, &(i, label, title)) in positions.iter().enumerate() {
        let end = positions
            .get(ordinal + 1)
            .map_or(lines.len(), |&(next, _, _)| next);
        let body: Vec<_> = lines[i + 1..end]
            .iter()
            .map(|(_, line)| *line)
            .take_while(|line| !re!(r"^#{1,6}\s").is_match(line))
            .collect();
        let text = format!("{}\n{}", &lines[i].1[title..], body.join("\n"));
        let text = re!(r"<!--[\s\S]*?-->").replace_all(&text, "");
        let text = re!(r"(?m)^\s*[-*]\s+\[[ xX]\]\s*").replace_all(&text, "");
        if !text.chars().any(char::is_alphanumeric) {
            errors.push(format!("{path}: empty stage section: {label}"));
        }
    }
}

fn implementation(
    root: &Path,
    dir: &Path,
    symbols: &[String],
    errors: &mut Vec<String>,
) -> Result<()> {
    let mut entries = fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(fs::DirEntry::file_name);
    for entry in entries {
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            implementation(root, &path, symbols, errors)?;
        } else if path.extension().and_then(|value| value.to_str()) == Some("md") {
            let relative = path
                .strip_prefix(root)?
                .to_str()
                .ok_or("non-UTF-8 implementation document path")?;
            document(root, relative, true, symbols, errors)?;
        }
    }
    Ok(())
}

fn document(
    root: &Path,
    name: &str,
    donor: bool,
    symbols: &[String],
    errors: &mut Vec<String>,
) -> Result<()> {
    let text = fs::read_to_string(root.join(name))?;
    let lines: Vec<_> = source::lines(&text)
        .enumerate()
        .map(|(i, line)| (i + 1, line))
        .collect();
    check_text(name, &lines, donor, symbols, errors);
    Ok(())
}

fn status_entries(text: &str) -> Vec<(usize, &str, Vec<&str>)> {
    let mut entries = Vec::new();
    for (i, line) in source::lines(text).enumerate() {
        if re!(r"^ {0,3}#{2,6}[ \t]+").is_match(line) {
            entries.push((i + 1, line, Vec::new()));
        } else if !line.trim().is_empty()
            && let Some((_, _, body)) = entries.last_mut()
        {
            body.push(line);
        }
    }
    entries
}

pub(crate) fn check_status(ws: &Workspace, commit: &str, errors: &mut Vec<String>) -> Result<()> {
    const STATUS: &str = "docs/swarm/STATUS.md";
    let base = ws.capture("git", &["show", &format!("{commit}:{STATUS}")])?;
    // Preserve each historical report or reference table only while it remains unchanged.
    let mut historical: BTreeSet<_> = status_entries(std::str::from_utf8(&base)?)
        .into_iter()
        .map(|(_, heading, body)| (heading, body))
        .collect();
    let current = fs::read_to_string(ws.root.join(STATUS))?;
    for (line, heading, body) in status_entries(&current) {
        if body.len() != 1 && !historical.remove(&(heading, body)) {
            errors.push(format!(
                "{STATUS}:{line}: expected one nonblank line under '{heading}', keep details in the PR"
            ));
        }
    }
    Ok(())
}

pub(crate) fn check(
    root: &Path,
    sources: &Sources,
    entries: &[toml::Value],
) -> Result<Vec<String>> {
    let symbols = old_symbols(entries, sources)?;
    let mut errors = Vec::new();
    document(
        root,
        "docs/swarm/ARCHITECTURE.md",
        false,
        &symbols,
        &mut errors,
    )?;
    document(root, "docs/swarm/GRAPH.md", false, &symbols, &mut errors)?;
    implementation(
        root,
        &root.join("docs/swarm/implementation"),
        &symbols,
        &mut errors,
    )?;
    let backlog = fs::read_to_string(root.join("docs/swarm/backlog.md"))?;
    let (done, _) = codemap::stages(&backlog)?;
    let mut stages = BTreeSet::new();
    let mut active = None;
    let mut lines = Vec::new();
    for (i, line) in source::lines(&backlog)
        .chain(std::iter::once("## end"))
        .enumerate()
    {
        let stage = re!(r"^#{2,3}\s+Этап\s+([0-9]+)\s*(?:\.|—|:|$)").captures(line);
        if stage.is_some() || re!(r"^##\s").is_match(line) {
            if let Some(old @ 1..=12) = active
                && !done.contains(&(old as u8))
            {
                stage_sections(old, &lines, &mut errors);
                check_text(
                    &format!("{DOCS}/backlog.md (stage {old})"),
                    &lines,
                    false,
                    &symbols,
                    &mut errors,
                );
            }
            lines.clear();
            active = stage
                .map(|capture| capture[1].parse::<usize>())
                .transpose()?;
            if let Some(new) = active
                && !stages.insert(new)
            {
                errors.push(format!(
                    "{DOCS}/backlog.md:{}: duplicate stage heading {new}",
                    i + 1
                ));
            }
        } else if matches!(active, Some(1..=12)) {
            lines.push((i + 1, line));
        }
    }
    for stage in 1..=12 {
        if !stages.contains(&stage) {
            errors.push(format!("{DOCS}/backlog.md: missing stage heading {stage}"));
        }
    }
    println!(
        "target-doc guard: {} ({} ошибок; известных символов {})",
        if errors.is_empty() {
            "ok"
        } else {
            "провал"
        },
        errors.len(),
        symbols.len()
    );
    Ok(errors)
}

pub(crate) fn report() -> Result<()> {
    let ws = Workspace::discover()?;
    let files = source::current(&ws.root, SOURCE_ROOTS)?;
    let map: toml::Table = toml::from_str(&fs::read_to_string(ws.root.join(MAP))?)?;
    let entries = map
        .get("entry")
        .and_then(toml::Value::as_array)
        .ok_or("code-map has no entries")?;
    let errors = check(&ws.root, &files, entries)?;
    for error in &errors {
        println!("ОШИБКА: {error}");
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err("target document check failed".into())
    }
}

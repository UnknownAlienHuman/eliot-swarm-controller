use crate::{
    Result,
    source::{self, Sources},
    workspace::Workspace,
};
use regex::Regex;
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;

const STORE: &str = "crates/eliot-store/";
const DAEMON: &str = "crates/eliot-daemon/";
const REGISTRY: &str = "docs/swarm/tools/store-owners.toml";
const NAME: &str = r"[a-z_][a-z_0-9]*";
const SQL_QUOTED: &str = r#"'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`|\[[^\]]*\]"#;
const DELETE_TEMPLATE: &str =
    "DELETE FROM {table} WHERE {column} IN (SELECT id FROM deleted_agents)";

macro_rules! re {
    ($value:expr) => {{
        static VALUE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new($value).expect("constant Store checker pattern"));
        &*VALUE
    }};
}

fn migration_helper(path: &str, function: &str) -> bool {
    matches!(
        (path, function),
        (
            "src/auth_login.rs",
            "migrate_auth_login" | "migrate_auth_login_unknown"
        ) | (
            "src/capacity.rs",
            "create_store_identity_tx" | "migrate_reservations_tx"
        ) | ("src/failed_custody.rs", "migrate_failed_custody")
            | (
                "src/organization/membership.rs",
                "refresh" | "membership_index_migration"
            )
            | ("src/provider_holds.rs", "migrate_legacy_holds")
    )
}

fn without_writer(table: &str) -> Option<&'static str> {
    match table {
        "git_checkpoint_intents"
        | "checkpoint_restore_intents"
        | "agent_result_reads"
        | "assignment_waits"
        | "paused_assignment_timers"
        | "rule_key_usage"
        | "rule_once_keys"
        | "rule_state"
        | "timers"
        | "repeat_failure_alerts"
        | "goal_check_history"
        | "schema_migrations" => Some("src/schema.rs"),
        "assignment_legacy_floors" => Some("src/assignment.rs"),
        "store_identity" => Some("src/capacity.rs"),
        "git_work_task_revisions" => Some("src/work_truth/task_records.rs"),
        "mail_notice_revision" => Some("src/coordination.rs"),
        "organization_membership" => Some("src/organization.rs"),
        _ => None,
    }
}

fn block_end(code: &str, opening: usize) -> Result<usize> {
    let mut depth = 0;
    for (offset, byte) in code.bytes().enumerate().skip(opening) {
        match byte {
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return Ok(offset + 1);
                }
            }
            _ => {}
        }
    }
    Err("unclosed Store Rust block".into())
}

fn decode(value: &str) -> Result<Cow<'_, str>> {
    let Some(first) = value.find('\\') else {
        return Ok(Cow::Borrowed(value));
    };
    let mut output = value[..first].to_owned();
    let mut chars = value[first..].chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            output.push(ch);
            continue;
        }
        match chars.next().ok_or("incomplete Rust literal escape")? {
            '\n' => {
                while chars.peek().is_some_and(|ch| ch.is_whitespace()) {
                    chars.next();
                }
            }
            'x' => {
                let mut bytes = [0; 2];
                for byte in &mut bytes {
                    *byte = chars
                        .next()
                        .and_then(|digit| digit.to_digit(16))
                        .ok_or("invalid Rust hex escape")?;
                }
                output.push(
                    char::from_u32(bytes[0] * 16 + bytes[1]).ok_or("invalid Rust hex value")?,
                );
            }
            'u' => {
                if chars.next() != Some('{') {
                    return Err("invalid Rust Unicode escape".into());
                }
                let mut digits = String::new();
                loop {
                    match chars.next().ok_or("unterminated Rust Unicode escape")? {
                        '}' => break,
                        '_' => (),
                        digit => digits.push(digit),
                    }
                }
                output.push(
                    char::from_u32(u32::from_str_radix(&digits, 16)?)
                        .ok_or("invalid Rust Unicode value")?,
                );
            }
            'n' => output.push('\n'),
            'r' => output.push('\r'),
            't' => output.push('\t'),
            '0' => output.push('\0'),
            other => output.push(other),
        }
    }
    Ok(Cow::Owned(output))
}

fn normalize(path: &Path) -> Result<String> {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => normalized.push(part),
            Component::CurDir => (),
            Component::ParentDir if normalized.pop() => (),
            _ => return Err("SQL include escapes Store sources".into()),
        }
    }
    Ok(normalized
        .to_str()
        .ok_or("non-UTF-8 SQL include path")?
        .replace('\\', "/"))
}

fn delete_tables(
    path: &str,
    raw: &str,
    code: &str,
    start: usize,
    sql: &str,
) -> Result<Vec<String>> {
    if path != "src/agent_lifecycle.rs" || sql != DELETE_TEMPLATE {
        return Ok(Vec::new());
    }
    let function = re!(r"\bfn\s+delete_tree_tx\s*(?:<[^{};]*?>)?\s*\(");
    let item = re!(r"^[^{};]*[;{]");
    let loops = re!(r"\bfor\s*\(\s*table\s*,\s*column\s*\)\s*in\s*\[([^\]]*)\]\s*\{");
    let pair = re!(r#"\s*\(\s*"([a-z_][a-z_0-9]*)"\s*,\s*"[a-z_][a-z_0-9]*"\s*\)\s*,?"#);
    if let Some(function) = function.find(code)
        && let Some(body) = item.find(&code[function.end()..])
        && body.as_str().ends_with('{')
    {
        let from = function.end() + body.end();
        let to = block_end(code, from - 1)?;
        for inner in loops.captures_iter(&code[from..to]) {
            let opening = from + inner.get(0).expect("whole match").end();
            if opening <= start && start < block_end(code, opening - 1)? {
                let data = inner.get(1).expect("pair array capture");
                let pairs = &raw[from + data.start()..from + data.end()];
                if pair.replace_all(pairs, "").trim().is_empty() {
                    return Ok(pair.captures_iter(pairs).map(|m| m[1].to_owned()).collect());
                }
            }
        }
    }
    Ok(Vec::new())
}

struct Sql {
    comments: Regex,
    start: Regex,
    operations: Regex,
    parts: Regex,
}

static SQL: LazyLock<Sql> = LazyLock::new(|| {
    let ident = format!(r"(?:{NAME}|{SQL_QUOTED}|\{{[^}}]*\}})");
    let table = format!(r"{ident}(?:\s*\.\s*{ident})?");
    let conflict = r"(?:OR\s+(?:ROLLBACK|ABORT|FAIL|IGNORE|REPLACE)\s+)?";
    let operations = format!(concat!(
        r"(?i)\b(?:CREATE\s+(?P<temp>TEMP(?:ORARY)?\s+)?(?:VIRTUAL\s+)?TABLE\s+",
        r"(?:IF\s+NOT\s+EXISTS\s+)?(?P<create>{table})|",
        r"DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?P<drop>{table})|",
        r"ALTER\s+TABLE\s+(?P<rename>{table})\s+RENAME\s+TO\s+(?P<new_name>{ident})|",
        r"(?:INSERT\s+{conflict}INTO|REPLACE\s+INTO|DELETE\s+FROM)\b\s*(?P<write>{table})?|",
        r"(?P<update_clause>(?:DO|AFTER|BEFORE|INSTEAD\s+OF)\s+UPDATE\b)|",
        r"UPDATE\s+{conflict}(?P<update>{table})(?:\s+AS\s+{ident})?(?:\s+SET\b|\s*$)|UPDATE\s*(?=$))|",
        r"(?P<quoted>{quoted})"),
        table=table, ident=ident, conflict=conflict, quoted=SQL_QUOTED).replace(r"(?=$)", "$");
    Sql {
        comments: Regex::new(&format!(r"{SQL_QUOTED}|(?P<comment>--[^\n]*|/\*[\s\S]*?\*/)")).expect("constant SQL comment pattern"),
        start: Regex::new(r"(?i)^\s*(?:CREATE|ALTER|DROP|INSERT|UPDATE|DELETE|REPLACE|WITH|SELECT|PRAGMA|BEGIN|COMMIT)\b").expect("constant SQL lead pattern"),
        operations: Regex::new(&operations).expect("constant SQL operation pattern"),
        parts: Regex::new(&format!(r"(?i)^(?:(?P<schema>{ident})\s*\.\s*)?(?P<name>{ident})$")).expect("constant SQL identifier pattern"),
    }
});

fn table_parts(token: Option<&str>) -> (Option<String>, Option<String>) {
    let Some(m) = token
        .filter(|token| !token.contains('{'))
        .and_then(|token| SQL.parts.captures(token))
    else {
        return (None, None);
    };
    let clean = |name| {
        m.name(name).map(|part| {
            part.as_str()
                .trim_matches(['\'', '"', '`', '[', ']'])
                .to_lowercase()
        })
    };
    (
        clean("schema"),
        clean("name").filter(|name| re!(r"^[a-z_][a-z_0-9]*$").is_match(name)),
    )
}

#[derive(Default)]
struct Analysis {
    live: BTreeSet<String>,
    writes: BTreeMap<String, BTreeMap<String, String>>,
    errors: Vec<String>,
}

fn analyze(files: &Sources) -> Result<Analysis> {
    let sources = files
        .iter()
        .filter_map(|(path, raw)| {
            let relative = path.strip_prefix(STORE)?;
            (relative.starts_with("src/") && relative.ends_with(".rs")).then_some((relative, raw))
        })
        .map(|(path, raw)| {
            Ok((
                path,
                source::lex(raw).map_err(|error| format!("{path}: {error}"))?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    if sources.is_empty() {
        return Err("missing Store Rust source".into());
    }
    let item = re!(r"^[^{};]*[;{]");
    let test =
        re!(r"#\s*\[\s*(?:test|(?:tokio\s*::\s*test)(?:\([^\]]*\))?|cfg\s*\(\s*test\s*\))\s*\]");
    let module = re!(r"\bmod\s+(\w+)\s*;$");
    let function = re!(r"\bfn\s+(\w+)\s*(?:<[^{};]*?>)?\s*\(");
    let mut test_modules = BTreeSet::new();
    let mut test_spans = BTreeMap::new();
    for (path, src) in &sources {
        let mut spans = Vec::new();
        for attr in test.find_iter(&src.code) {
            if let Some(leaf) = item.find(&src.code[attr.end()..]) {
                if leaf.as_str().ends_with('{') {
                    spans.push(attr.start()..block_end(&src.code, attr.end() + leaf.end() - 1)?);
                } else if let Some(name) = module.captures(leaf.as_str()) {
                    let path = Path::new(path);
                    let dir = if matches!(
                        path.file_stem().and_then(|v| v.to_str()),
                        Some("lib" | "mod")
                    ) {
                        path.parent()
                            .ok_or("Store source has no parent")?
                            .to_path_buf()
                    } else {
                        path.with_extension("")
                    };
                    test_modules.insert(normalize(&dir.join(&name[1]))?);
                }
            }
        }
        test_spans.insert(*path, spans);
    }

    let (mut created, mut retired, mut temporary) =
        (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    let mut result = Analysis::default();
    for (path, src) in sources {
        if test_modules.iter().any(|m| {
            path.strip_prefix(m)
                .is_some_and(|rest| rest == ".rs" || rest.starts_with('/'))
        }) {
            continue;
        }
        let raw = &files[&format!("{STORE}{path}")];
        let mut migrations = Vec::new();
        for fun in function.captures_iter(&src.code) {
            if migration_helper(path, &fun[1]) {
                let after = fun.get(0).expect("whole match").end();
                if let Some(body) = item.find(&src.code[after..])
                    && body.as_str().ends_with('{')
                {
                    let from = after + body.end();
                    migrations.push(from..block_end(&src.code, from - 1)?);
                }
            }
        }
        for (start, literal, is_raw) in src.strings {
            if test_spans[path].iter().any(|span| span.contains(&start)) {
                continue;
            }
            let location = format!(
                "{path}:{}",
                raw.as_bytes()[..start]
                    .iter()
                    .filter(|&&byte| byte == b'\n')
                    .count()
                    + 1
            );
            let mut sql = if is_raw {
                Cow::Borrowed(literal)
            } else {
                decode(literal)?
            };
            if sql.ends_with(".sql")
                && re!(r"\binclude_str\s*!\s*\(\s*$").is_match(&src.code[..start])
            {
                let include = normalize(
                    &Path::new(path)
                        .parent()
                        .ok_or("Store source has no parent")?
                        .join(sql.as_ref()),
                )?;
                let Some(data) = files.get(&format!("{STORE}{include}")) else {
                    result
                        .errors
                        .push(format!("{location}: SQL include not found: {include}"));
                    continue;
                };
                sql = Cow::Borrowed(data);
            }
            let normalized = SQL.comments.replace_all(&sql, |c: &regex::Captures<'_>| {
                if c.name("comment").is_some() {
                    " ".to_owned()
                } else {
                    c[0].to_owned()
                }
            });
            if !SQL.start.is_match(&normalized) {
                continue;
            }
            let mut ddl = BTreeMap::new();
            for op in SQL.operations.captures_iter(&normalized) {
                let mut is_ddl = false;
                for (action, present) in [
                    ("create", true),
                    ("drop", false),
                    ("rename", false),
                    ("new_name", true),
                ] {
                    if let Some(token) = op.name(action) {
                        is_ddl = true;
                        let (schema, name) = table_parts(Some(token.as_str()));
                        if let Some(name) = name {
                            if op.name("temp").is_some() || schema.as_deref() == Some("temp") {
                                if action == "create" {
                                    temporary.insert(name);
                                }
                            } else {
                                ddl.insert(name, present);
                            }
                        } else {
                            result.errors.push(format!(
                                "{location}: unparsed table DDL: {}",
                                token.as_str()
                            ));
                        }
                    }
                }
                if is_ddl
                    || op.name("quoted").is_some()
                    || op.name("update_clause").is_some()
                    || path == "src/schema.rs"
                    || migrations.iter().any(|span| span.contains(&start))
                {
                    continue;
                }
                let token = op
                    .name("write")
                    .or_else(|| op.name("update"))
                    .map(|t| t.as_str());
                let tables = if let (_, Some(name)) = table_parts(token) {
                    vec![name]
                } else {
                    delete_tables(path, raw, &src.code, start, &sql)?
                };
                if tables.is_empty() {
                    result.errors.push(format!(
                        "{location}: unparsed dynamic writer: {}",
                        op[0].trim()
                    ));
                }
                for table in tables {
                    result
                        .writes
                        .entry(table)
                        .or_default()
                        .entry(path.to_owned())
                        .or_insert_with(|| location.clone());
                }
            }
            for (name, present) in ddl {
                if present {
                    created.insert(name);
                } else {
                    retired.insert(name);
                }
            }
        }
    }
    result.live = created.difference(&retired).cloned().collect();
    result
        .writes
        .retain(|table, _| result.live.contains(table) || !temporary.contains(table));
    Ok(result)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registry {
    table: Vec<Owner>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    name: String,
    owner: String,
    legacy_writers: BTreeSet<String>,
    callers: BTreeSet<String>,
}

fn registry(data: &str) -> Result<BTreeMap<String, Owner>> {
    let mut entries = BTreeMap::new();
    let table: toml::Table = toml::from_str(data)?;
    let list = table
        .get("table")
        .and_then(toml::Value::as_array)
        .ok_or("expected [[table]] entries")?;
    let checked: Registry = toml::from_str(data)?;
    let module = re!(r"^src/(?:[A-Za-z_][A-Za-z_0-9]*/)*[A-Za-z_][A-Za-z_0-9]*\.rs$");
    for (entry, raw) in checked.table.into_iter().zip(list) {
        let name = entry.name.clone();
        if !re!(r"^[a-z_][a-z_0-9]*$").is_match(&name)
            || !module.is_match(&entry.owner)
            || entry.legacy_writers.contains(&entry.owner)
            || [
                ("legacy_writers", &entry.legacy_writers),
                ("callers", &entry.callers),
            ]
            .iter()
            .any(|(key, paths)| {
                paths.iter().any(|p| !module.is_match(p))
                    || raw
                        .get(key)
                        .and_then(toml::Value::as_array)
                        .is_none_or(|raw| raw.len() != paths.len())
            })
            || entries.insert(name.clone(), entry).is_some()
        {
            return Err(format!("invalid or duplicate Store ownership entry {name}").into());
        }
    }
    Ok(entries)
}

pub(crate) fn check(ws: &Workspace, files: &Sources, base: &str) -> Result<(usize, Vec<String>)> {
    let tables = registry(&fs::read_to_string(ws.root.join(REGISTRY))?)?;
    let Analysis {
        live,
        writes,
        mut errors,
    } = analyze(files)?;
    for table in &live {
        if !tables.contains_key(table) {
            errors.push(format!("missing live table in store-owners.toml: {table}"));
        }
    }
    for (table, locations) in &writes {
        let owner = tables.get(table).filter(|_| live.contains(table));
        for (path, location) in locations {
            if !owner
                .is_some_and(|record| &record.owner == path || record.legacy_writers.contains(path))
            {
                errors.push(format!(
                    "{location}: unregistered production writer for table {table}"
                ));
            }
        }
    }
    for (table, record) in &tables {
        if !live.contains(table) {
            errors.push(format!("table is not in the live Store schema: {table}"));
        }
        let actual = writes.get(table);
        if !files.contains_key(&format!("{STORE}{}", record.owner)) {
            errors.push(format!(
                "{table}: owner module does not exist: {}",
                record.owner
            ));
        } else if !actual.is_some_and(|actual| actual.contains_key(&record.owner))
            && (actual.is_some_and(|actual| !actual.is_empty())
                || without_writer(table) != Some(record.owner.as_str()))
        {
            errors.push(format!(
                "{table}: {} is not the production writer",
                record.owner
            ));
        }
        for path in &record.legacy_writers {
            if !actual.is_some_and(|actual| actual.contains_key(path)) {
                errors.push(format!("{table}: remove stale legacy writer {path}"));
            }
        }
        for path in &record.callers {
            if !files.contains_key(&format!("{DAEMON}{path}")) {
                errors.push(format!(
                    "{table}: daemon caller module does not exist: {path}"
                ));
            }
        }
    }

    let found = ws.capture("git", &["ls-tree", base, "--", REGISTRY])?;
    let (old_live, allowed) = if found.is_empty() {
        println!("Initial Store ownership baseline from source at {base}");
        let historical = source::historical(ws, base, &["crates/eliot-store"])?;
        let old = analyze(&historical)?;
        errors.extend(
            old.errors
                .into_iter()
                .map(|error| format!("base {base}: {error}")),
        );
        for (table, record) in &tables {
            if !record.legacy_writers.is_empty()
                && !old
                    .writes
                    .get(table)
                    .is_some_and(|written| written.contains_key(&record.owner))
            {
                errors.push(format!(
                    "new owner in initial multi-writer baseline: {table} / {}",
                    record.owner
                ));
            }
        }
        (
            old.live,
            old.writes
                .into_iter()
                .filter(|(_, locations)| locations.len() > 1)
                .map(|(table, locations)| (table, locations.into_keys().collect()))
                .collect::<BTreeMap<_, _>>(),
        )
    } else {
        let raw = ws.capture("git", &["show", &format!("{base}:{REGISTRY}")])?;
        let old = registry(std::str::from_utf8(&raw)?)?;
        (
            old.keys().cloned().collect(),
            old.into_iter()
                .map(|(table, record)| (table, record.legacy_writers))
                .collect(),
        )
    };
    for (table, record) in &tables {
        if !old_live.contains(table) && !writes.contains_key(table) {
            errors.push(format!(
                "new live table {table} requires a production owner"
            ));
        }
        for path in &record.legacy_writers {
            if !allowed.get(table).is_some_and(|paths| paths.contains(path)) {
                errors.push(format!(
                    "new legacy writer relative to {base}: {table} / {path}"
                ));
            }
        }
    }
    let pairs = tables
        .values()
        .map(|record| record.legacy_writers.len())
        .sum();
    println!("Store tables: {}, legacy writer pairs: {pairs}", live.len());
    Ok((pairs, errors))
}

pub(crate) fn report(base: &str) -> Result<()> {
    let ws = Workspace::discover()?;
    let base_ref = format!("{base}^{{commit}}");
    let resolved = ws.capture(
        "git",
        &["rev-parse", "--verify", "--end-of-options", &base_ref],
    )?;
    let base = std::str::from_utf8(&resolved)?.trim_end();
    let files = source::current(&ws.root, &["crates/eliot-store", "crates/eliot-daemon"])?;
    let (_, errors) = check(&ws, &files, base)?;
    for error in &errors {
        eprintln!("Store ownership: {error}");
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err("Store ownership check failed".into())
    }
}

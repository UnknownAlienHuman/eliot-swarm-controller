use crate::{
    Result, automata, codemap, source, store,
    target_docs::{self, DOCS, MAP, SOURCE_ROOTS},
    workspace::{self, Workspace},
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::{env, fs};

const CONFIG: &str = "docs/swarm/tools/ratchet.toml";

#[derive(Deserialize)]
struct Baseline {
    allowed_violations: Option<Vec<String>>,
    max_cycle: BTreeMap<String, usize>,
    cycle_members: Option<BTreeMap<String, Vec<Vec<String>>>>,
    store_owners: Option<StoreLimits>,
    automata: Automata,
}

#[derive(Deserialize)]
struct StoreLimits {
    max_legacy_writer_pairs: Option<usize>,
}

#[derive(Deserialize)]
struct Automata {
    spec: String,
}

fn baseline_ref(ws: &Workspace) -> Result<String> {
    let branch = env::var("SWARM_RATCHET_BASE_REF")
        .ok()
        .filter(|value| !value.is_empty())
        .or_else(|| {
            env::var("GITHUB_BASE_REF")
                .ok()
                .filter(|value| !value.is_empty())
        })
        .unwrap_or_else(|| "main".into());
    ws.capture("git", &["check-ref-format", "--branch", &branch])
        .map_err(|_| format!("неверная базовая ветка для ratchet: {branch:?}"))?;
    for reference in [
        format!("refs/remotes/origin/{branch}"),
        format!("refs/heads/{branch}"),
        branch.clone(),
    ] {
        if let Ok(raw) = ws.capture(
            "git",
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                "--end-of-options",
                &format!("{reference}^{{commit}}"),
            ],
        ) {
            let commit = std::str::from_utf8(&raw)?.trim_end();
            if matches!(commit.len(), 40 | 64)
                && commit.bytes().all(|byte| byte.is_ascii_hexdigit())
            {
                return Ok(commit.into());
            }
            return Err(format!("invalid Git baseline result for {reference}").into());
        }
    }
    Err(format!(
        "не найдена базовая git-ссылка для ratchet ({branch}); нужен полный checkout истории"
    )
    .into())
}

fn cycles_valid(config: &Baseline, label: &str) -> Result<()> {
    let Some(partition) = &config.cycle_members else {
        return Ok(());
    };
    if !partition.keys().eq(config.max_cycle.keys()) {
        return Err(format!(
            "{label}: cycle_members должен покрывать те же src-dir, что max_cycle"
        )
        .into());
    }
    for (name, components) in partition {
        let mut seen = BTreeSet::new();
        let identifier = |name: &str| {
            name.as_bytes().split_first().is_some_and(|(&first, rest)| {
                (first.is_ascii_alphabetic() || first == b'_')
                    && rest
                        .iter()
                        .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
            })
        };
        if !components.windows(2).all(|rows| rows[0] < rows[1])
            || components.iter().any(|set| {
                set.len() < 2
                    || !set.windows(2).all(|rows| rows[0] < rows[1])
                    || set
                        .iter()
                        .any(|module| !identifier(module) || !seen.insert(module))
            })
        {
            return Err(
                format!("{label}: invalid, duplicated or unsorted SCC members in {name}").into(),
            );
        }
    }
    Ok(())
}

fn map_entries(data: &toml::Table) -> Result<&[toml::Value]> {
    data.get("entry")
        .and_then(toml::Value::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| "code-map.toml не содержит [[entry]]".into())
}

fn removed_map_entries(
    current: &[toml::Value],
    raw: &[u8],
    ws: &Workspace,
    problems: &mut Vec<String>,
) -> Result<()> {
    let old: toml::Table = toml::from_str(std::str::from_utf8(raw)?)?;
    let current: BTreeSet<_> = current
        .iter()
        .filter_map(|record| record.get("path").and_then(toml::Value::as_str))
        .collect();
    for entry in map_entries(&old)? {
        if let Some(path) = entry.get("path").and_then(toml::Value::as_str)
            && !current.contains(path)
        {
            let fate = entry
                .get("fate")
                .and_then(toml::Value::as_str)
                .unwrap_or_default();
            if matches!(fate, "delete" | "donor") {
                problems.push(format!(
                    "запись code-map.toml удалена, а {fate} обязан оставаться: {path}"
                ));
            } else if ws.root.join(path).exists() {
                problems.push(format!(
                    "запись code-map.toml удалена, а путь остался в дереве: {path}"
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn run() -> Result<()> {
    let ws = Workspace::discover()?;
    let commit = baseline_ref(&ws)?;
    let raw = ws.capture("git", &["show", &format!("{commit}:{CONFIG}")])?;
    let base: Baseline = toml::from_str(std::str::from_utf8(&raw)?)?;
    let current: Baseline = toml::from_str(&fs::read_to_string(ws.root.join(CONFIG))?)?;
    cycles_valid(&base, &format!("база {commit}"))?;
    cycles_valid(&current, "ratchet.toml")?;
    let current_allowed = current
        .allowed_violations
        .as_ref()
        .ok_or("ratchet.toml: missing allowed_violations")?;
    let current_writers = current
        .store_owners
        .and_then(|limits| limits.max_legacy_writer_pairs)
        .ok_or("ratchet.toml: missing store_owners.max_legacy_writer_pairs")?;
    let current_members = current
        .cycle_members
        .as_ref()
        .ok_or("ratchet.toml: missing cycle_members")?;
    println!("база порогов: {commit}");

    let meta = ws.metadata()?;
    let files = source::current(&ws.root, SOURCE_ROOTS)?;
    let map: toml::Table = toml::from_str(&fs::read_to_string(ws.root.join(MAP))?)?;
    let entries = map_entries(&map)?;
    let mut problems = Vec::new();
    let mut better = Vec::new();

    let sanctioned: BTreeSet<_> = current_allowed.iter().cloned().collect();
    let past: BTreeSet<_> = base
        .allowed_violations
        .unwrap_or_default()
        .into_iter()
        .collect();
    if sanctioned.len() != current_allowed.len() {
        problems.push("allowed_violations содержит повторы".into());
    }
    for edge in sanctioned.difference(&past) {
        problems.push(format!(
            "ratchet.toml ослабляет allowed_violations относительно базы: {edge}"
        ));
    }
    for edge in past.difference(&sanctioned) {
        better.push(format!("запрещённое ребро снято относительно базы: {edge}"));
    }
    let found = workspace::dependency_violations(&meta);
    println!(
        "крейтов {}, запрещённых рёбер {}",
        meta.members().count(),
        found.len()
    );
    for edge in found.difference(&sanctioned) {
        problems.push(format!("новое запрещённое ребро: {edge}"));
    }
    for edge in sanctioned.difference(&found) {
        problems.push(format!(
            "ребро убрано, удалите из allowed_violations: {edge}"
        ));
    }

    let expected: BTreeSet<_> = meta
        .members()
        .map(|package| {
            let src = package
                .manifest_path
                .parent()
                .ok_or("manifest has no parent")?
                .join("src");
            let path = src
                .strip_prefix(&ws.root)?
                .to_str()
                .ok_or("non-UTF-8 Cargo package source root")?
                .replace('\\', "/");
            if !src.is_dir() {
                return Err(format!("missing Cargo package source directory {path}").into());
            }
            Ok(path)
        })
        .collect::<Result<_>>()?;
    let measured: BTreeSet<_> = current.max_cycle.keys().cloned().collect();
    for path in expected.difference(&measured) {
        problems.push(format!(
            "Cargo workspace source root is missing a ratchet baseline: {path}"
        ));
    }
    for (src, old) in &base.max_cycle {
        match current.max_cycle.get(src) {
            Some(new) if new < old => better.push(format!(
                "max_cycle для {src} снижен относительно базы: {old} → {new}"
            )),
            Some(new) if new > old => problems.push(format!(
                "ratchet.toml ослабляет max_cycle для {src}: {new} > база {old}"
            )),
            None => problems.push(format!("max_cycle порог {src:?} удалён или неверен")),
            _ => (),
        }
    }
    let historical = if base.cycle_members.is_none()
        || !measured.is_subset(&base.max_cycle.keys().cloned().collect())
    {
        Some(source::historical(&ws, &commit, SOURCE_ROOTS)?)
    } else {
        None
    };
    for (src, limit) in &current.max_cycle {
        if !ws.root.join(src).is_dir() {
            problems.push(format!("нет каталога источника {src}"));
            continue;
        }
        let result = source::scc(&files, src)?;
        println!(
            "{src}: модулей {}, рёбер {}, самый большой цикл {}",
            result.modules, result.edges, result.max_cycle
        );
        for cycle in &result.cycles {
            println!("  {}", cycle.join(", "));
        }
        if result.max_cycle != *limit {
            problems.push(format!(
                "цикл модулей в {src}: {} != порога {limit}; исправьте цикл или сузьте предел",
                result.max_cycle
            ));
        }
        let persisted = &current_members[src];
        if &result.cycles != persisted {
            problems.push(format!(
                "cycle_members для {src} не равен наблюдаемому составу SCC"
            ));
        }
        let measured_old;
        let prior = if let Some(list) = base
            .cycle_members
            .as_ref()
            .and_then(|partition| partition.get(src))
        {
            list
        } else {
            let source = historical
                .as_ref()
                .ok_or("historical SCC source was not loaded")?;
            let prefix = format!("{src}/");
            if base.max_cycle.contains_key(src)
                && !source
                    .keys()
                    .any(|path| path.starts_with(&prefix) && path.ends_with(".rs"))
            {
                problems.push(format!(
                    "historical source absent for {src}; cannot verify SCC baseline"
                ));
            }
            measured_old = source::scc(source, src)?.cycles;
            &measured_old
        };
        for group in persisted {
            if !prior.iter().any(|candidate| {
                group
                    .iter()
                    .all(|name| candidate.binary_search(name).is_ok())
            }) {
                problems.push(format!(
                    "новый/расширенный состав SCC относительно базы: {src}: {}",
                    group.join(", ")
                ));
            }
        }
    }
    if base
        .store_owners
        .and_then(|limits| limits.max_legacy_writer_pairs)
        .is_some_and(|old| current_writers > old)
    {
        problems.push("ratchet.toml weakens the Store legacy-writer threshold".into());
    }
    if current.automata.spec != base.automata.spec {
        problems.push(format!(
            "ratchet.toml меняет проверяемую спецификацию автоматов: {:?} → {:?}",
            base.automata.spec, current.automata.spec
        ));
    }
    problems.extend(automata::check(
        &ws,
        &ws.root.join(&current.automata.spec),
        true,
    )?);
    problems.extend(target_docs::check(&ws.root, &files, entries)?);
    problems.extend(codemap::check(&ws, &meta, &files, entries, codemap::Mode::Default)?.errors);
    let base_map = ws.capture("git", &["show", &format!("{commit}:{MAP}")])?;
    removed_map_entries(entries, &base_map, &ws, &mut problems)?;
    let (pairs, store_problems) = store::check(&ws, &files, &commit)?;
    problems.extend(store_problems);
    if pairs > current_writers {
        problems.push(format!(
            "Store legacy-writer budget exceeded: observed {pairs}, maximum {}",
            current_writers
        ));
    }
    for info in better {
        println!("ЛУЧШЕ: {info}");
    }
    for problem in &problems {
        println!("ХУЖЕ: {problem}");
    }
    println!(
        "храповик: {}",
        if problems.is_empty() {
            "ok"
        } else {
            "провал"
        }
    );
    if problems.is_empty() {
        Ok(())
    } else {
        Err(format!("{DOCS}: architecture ratchet failed").into())
    }
}

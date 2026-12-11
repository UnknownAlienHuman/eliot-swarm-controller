use crate::{Result, workspace::Workspace};
use regex::Regex;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Read;
use std::path::Path;
use std::sync::LazyLock;

pub(crate) type Sources = BTreeMap<String, Source>;

pub(crate) struct Source {
    pub(crate) raw: String,
    pub(crate) rust: Option<Lexed>,
}

impl Source {
    pub(crate) fn rust(&self) -> Result<&Lexed> {
        self.rust
            .as_ref()
            .ok_or_else(|| "expected indexed Rust source".into())
    }
}

fn wanted(name: &str) -> bool {
    name.ends_with(".rs")
        || (name.starts_with("crates/eliot-store/migrations/") && name.ends_with(".sql"))
}

fn source_text(name: &str, bytes: Vec<u8>) -> Result<Source> {
    let mut text = String::from_utf8(bytes)?;
    if text.starts_with('\u{feff}') {
        text.drain(..3);
    }
    if text.contains('\r') {
        text = text.replace("\r\n", "\n").replace('\r', "\n");
    }
    let rust = name
        .ends_with(".rs")
        .then(|| lex(&text))
        .transpose()
        .map_err(|error| format!("{name}: {error}"))?;
    Ok(Source { raw: text, rust })
}

fn collect(root: &Path, directory: &Path, files: &mut Sources) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = entry.path();
        let name = path
            .strip_prefix(root)?
            .to_str()
            .ok_or("non-UTF-8 source path")?
            .replace('\\', "/");
        if kind.is_dir() {
            collect(root, &path, files)?;
        } else if (kind.is_file() || kind.is_symlink()) && wanted(&name) {
            let source = source_text(&name, fs::read(path)?)?;
            files.insert(name, source);
        }
    }
    Ok(())
}

pub(crate) fn current(root: &Path, directories: &[&str]) -> Result<Sources> {
    let mut files = Sources::new();
    for directory in directories {
        let path = root.join(directory);
        if path.is_dir() {
            collect(root, &path, &mut files)?;
        }
    }
    Ok(files)
}

pub(crate) fn historical(ws: &Workspace, revision: &str, directories: &[&str]) -> Result<Sources> {
    let mut args = vec!["archive", "--format=tar", revision, "--"];
    args.extend_from_slice(directories);
    let bytes = ws.capture("git", &args)?;
    let mut archive = tar::Archive::new(bytes.as_slice());
    let mut files = Sources::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        let name = std::str::from_utf8(&entry.path_bytes())?.to_owned();
        if entry.header().entry_type().is_file() && wanted(&name) {
            let mut bytes = Vec::new();
            entry.read_to_end(&mut bytes)?;
            let source = source_text(&name, bytes)?;
            files.insert(name, source);
        }
    }
    Ok(files)
}

// The same offset-preserving lexer supplies SCC/code-map code and Store SQL literals.
pub(crate) struct Lexed {
    pub(crate) code: String,
    pub(crate) legacy_disposition_projection: bool,
    pub(crate) strings: Vec<(usize, std::ops::Range<usize>, bool)>,
}

fn lex(text: &str) -> Result<Lexed> {
    static BOUNDARY: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
        r#"//[^\n]*|/\*|(?P<raw>(?:br|cr|r)(?P<hash>#{0,255})")|"|'(?:\\(?:u\{[a-fA-F0-9_]+\}|x[a-fA-F0-9]{2}|.)|[^'\\\n])'"#,
    ).expect("constant lexer pattern")
    });
    let mut code = text.as_bytes().to_vec();
    let mut strings = Vec::new();
    let mut legacy_disposition_projection = false;
    let mut offset = 0;
    while let Some(matched) = BOUNDARY.captures_at(text, offset) {
        let token = matched.get(0).expect("whole match");
        let start = token.start();
        let mut end = token.end();
        if token.as_str() == "/*" {
            let mut depth = 1;
            let bytes = text.as_bytes();
            while depth != 0 {
                let window = bytes
                    .get(end..end + 2)
                    .ok_or("unclosed Rust block comment")?;
                match window {
                    b"/*" => {
                        depth += 1;
                        legacy_disposition_projection = true;
                        end += 2;
                    }
                    b"*/" => {
                        depth -= 1;
                        end += 2;
                    }
                    _ => end += 1,
                }
            }
        } else if let Some(hash) = matched.name("hash") {
            let closing = format!("\"{}", hash.as_str());
            let stop = end
                + text[end..]
                    .find(&closing)
                    .ok_or("unclosed Rust raw string")?;
            let body = &text[end..stop];
            legacy_disposition_projection |= body.contains('"')
                || body.bytes().rev().take_while(|byte| *byte == b'\\').count() % 2 != 0;
            strings.push((start, end..stop, true));
            end = stop + closing.len();
        } else if token.as_str() == "\"" {
            let bytes = text.as_bytes();
            let start_body = end;
            loop {
                match bytes.get(end).ok_or("unclosed Rust string")? {
                    b'\\' => end += 2,
                    b'"' => break,
                    _ => end += 1,
                }
            }
            strings.push((start, start_body..end, false));
            end += 1;
        }
        for byte in &mut code[start..end] {
            if *byte != b'\n' {
                *byte = b' ';
            }
        }
        offset = end;
    }
    Ok(Lexed {
        code: String::from_utf8(code)?,
        legacy_disposition_projection,
        strings,
    })
}

#[derive(Serialize)]
pub(crate) struct Scc {
    pub(crate) modules: usize,
    pub(crate) edges: usize,
    pub(crate) max_cycle: usize,
    pub(crate) cycles: Vec<Vec<String>>,
}

fn visit(node: usize, edges: &[Vec<usize>], seen: &mut [bool], order: &mut Vec<usize>) {
    if !std::mem::replace(&mut seen[node], true) {
        for &next in &edges[node] {
            visit(next, edges, seen, order);
        }
        order.push(node);
    }
}

pub(crate) fn scc(files: &Sources, directory: &str) -> Result<Scc> {
    static ID: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[A-Za-z_][A-Za-z_0-9]*$").expect("constant identifier"));
    static EDGE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\b(crate|super)\s*::\s*(?:(?:r#)?([A-Za-z_][A-Za-z_0-9]*)|(\{))")
            .expect("constant edge pattern")
    });
    static ITEM: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^\s*(?:r#)?([A-Za-z_][A-Za-z_0-9]*)").expect("constant use pattern")
    });
    let prefix = format!("{directory}/");
    let paths: Vec<_> = files
        .iter()
        .filter_map(|(name, text)| {
            let rel = name.strip_prefix(&prefix)?.strip_suffix(".rs")?;
            let (first, single) = match rel.split_once('/') {
                Some((first, rest)) => (first, matches!(rest, "lib" | "mod" | "main")),
                None if matches!(rel, "lib" | "mod" | "main") => return None,
                None => (rel, true),
            };
            Some((name, first, single, text))
        })
        .collect();
    let modules: BTreeSet<_> = paths.iter().map(|&(_, first, _, _)| first).collect();
    let modules: Vec<_> = modules.into_iter().collect();
    if let Some(bad) = modules.iter().find(|name| !ID.is_match(name)) {
        return Err(format!("unsupported top-level Rust module {bad}").into());
    }
    let mut graph = vec![BTreeSet::new(); modules.len()];
    for (name, first, single, text) in paths {
        let node = modules.binary_search(&first).expect("indexed module");
        let code = &text.rust()?.code;
        let mut attach = |target: &str| {
            if let Ok(idx) = modules.binary_search(&target)
                && idx != node
            {
                graph[node].insert(idx);
            }
        };
        for capture in EDGE.captures_iter(code) {
            if &capture[1] == "super" && !single {
                continue;
            }
            if let Some(target) = capture.get(2) {
                attach(target.as_str());
            } else if let Some(open) = capture.get(3) {
                let mut start = open.end();
                let mut depth = 1;
                for (i, byte) in code.bytes().enumerate().skip(start) {
                    match byte {
                        b'{' => depth += 1,
                        b'}' => depth -= 1,
                        _ => {}
                    }
                    if depth == 0 || (depth == 1 && byte == b',') {
                        if let Some(item) = ITEM.captures(&code[start..i]) {
                            attach(&item[1]);
                        }
                        start = i + 1;
                    }
                    if depth == 0 {
                        break;
                    }
                }
                if depth != 0 {
                    return Err(format!("{name}: unclosed grouped module use").into());
                }
            }
        }
    }
    let edges: Vec<Vec<_>> = graph
        .into_iter()
        .map(|set| set.into_iter().collect())
        .collect();
    let mut reverse = vec![Vec::new(); modules.len()];
    for (node, next) in edges.iter().enumerate() {
        for &target in next {
            reverse[target].push(node);
        }
    }
    let mut seen = vec![false; modules.len()];
    let mut order = Vec::new();
    for node in 0..modules.len() {
        visit(node, &edges, &mut seen, &mut order);
    }
    seen.fill(false);
    let mut cycles = Vec::new();
    for node in order.into_iter().rev() {
        let mut component = Vec::new();
        visit(node, &reverse, &mut seen, &mut component);
        if component.len() > 1 {
            component.sort_unstable();
            cycles.push(
                component
                    .into_iter()
                    .map(|idx| modules[idx].to_owned())
                    .collect::<Vec<_>>(),
            );
        }
    }
    cycles.sort();
    Ok(Scc {
        modules: modules.len(),
        edges: edges.iter().map(Vec::len).sum(),
        max_cycle: cycles.iter().map(Vec::len).max().unwrap_or(0),
        cycles,
    })
}

pub(crate) fn report(
    directory: &str,
    limit: usize,
    json: bool,
    revision: Option<&str>,
) -> Result<()> {
    let ws = Workspace::discover()?;
    // Historical analysis can name a directory no longer in the working tree.
    let input = std::path::absolute(directory)?;
    let path = if revision.is_some() && !input.exists() {
        input
            .ancestors()
            .find_map(|ancestor| {
                let retained = ancestor.canonicalize().ok()?;
                Some(retained.join(input.strip_prefix(ancestor).ok()?))
            })
            .ok_or("historical Rust source path has no existing ancestor")?
    } else {
        input.canonicalize()?
    };
    let directory = path
        .strip_prefix(&ws.root)?
        .to_str()
        .ok_or("non-UTF-8 source directory")?
        .replace('\\', "/");
    let files = if let Some(revision) = revision {
        let commit = ws.commit(revision.as_ref())?;
        let found = ws.capture("git", &["cat-file", "-t", &format!("{commit}:{directory}")])?;
        if found != b"tree\n" {
            return Err("historical Rust source must be a directory".into());
        }
        historical(&ws, &commit, &[&directory])?
    } else {
        if !path.is_dir() {
            return Err("Rust source must be a directory".into());
        }
        current(&ws.root, &[&directory])?
    };
    let result = scc(&files, &directory)?;
    if json {
        println!("{}", serde_json::to_string(&result)?);
    } else {
        println!(
            "модулей {}, рёбер {}, самый большой цикл {}",
            result.modules, result.edges, result.max_cycle
        );
        for cycle in &result.cycles {
            println!("  {}", cycle.join(", "));
        }
    }
    if result.max_cycle <= limit {
        Ok(())
    } else {
        Err("Rust module cycle exceeds limit".into())
    }
}

/// Preserve the legacy report coordinate convention, including bare CR.
pub(crate) fn lines(text: &str) -> impl Iterator<Item = &str> {
    static BREAK: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\r\n|[\n\r\x0b\x0c\x1c-\x1e\x85\u{2028}\u{2029}]")
            .expect("constant source line breaks")
    });
    let mut lines = BREAK.split(text).peekable();
    std::iter::from_fn(move || {
        let line = lines.next()?;
        if line.is_empty() && lines.peek().is_none() {
            None
        } else {
            Some(line)
        }
    })
}

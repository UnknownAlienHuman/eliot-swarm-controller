use super::re;
use crate::{
    Result,
    source::{Source, Sources},
    workspace::Metadata,
};
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::sync::LazyLock;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Reference {
    pub(super) line: usize,
    pub(super) kind: &'static str,
    pub(super) symbol: String,
}

type References<'a> = BTreeMap<(&'a str, &'a str), Vec<Reference>>;

struct Import {
    segments: Vec<String>,
    alias: Option<String>,
    glob: bool,
    public: bool,
    line: usize,
}

#[derive(Default)]
struct Info {
    uses: Vec<Import>,
    definitions: BTreeSet<String>,
    macros: BTreeSet<String>,
    exported_macros: BTreeSet<String>,
    methods: BTreeSet<(String, String)>,
    typed: BTreeMap<String, String>,
    method_calls: Vec<(String, String, usize)>,
    calls: Vec<(String, usize)>,
    macro_calls: Vec<(String, usize)>,
    paths: Vec<(String, usize)>,
    path_mods: Vec<(String, String, usize)>,
    modules: Vec<(String, usize)>,
    inline: Vec<String>,
}

fn bare(name: &str) -> &str {
    name.strip_prefix("r#").unwrap_or(name)
}
fn segments(path: &str) -> impl Iterator<Item = &str> {
    path.split("::")
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(bare)
}
fn brace_end(code: &str, opening: usize) -> Result<usize> {
    let mut level = 0;
    for (pos, byte) in code.bytes().enumerate().skip(opening) {
        if byte == b'{' {
            level += 1;
        } else if byte == b'}' {
            level -= 1;
            if level == 0 {
                return Ok(pos + 1);
            }
        }
    }
    Err("unclosed Rust module/import/implementation".into())
}

fn imports(
    out: &mut Vec<Import>,
    input: &str,
    prefix: &[String],
    public: bool,
    line: usize,
) -> Result<()> {
    let input = input.trim();
    if input.is_empty() {
        return Ok(());
    }
    let mut members = prefix.to_vec();
    if let Some(opening) = input.find('{') {
        members.extend(segments(&input[..opening]).map(str::to_owned));
        let end = brace_end(input, opening)? - 1;
        if !input[end + 1..].trim().is_empty() {
            return Err(format!("unsupported grouped use at line {line}: {input}").into());
        }
        let mut start = opening + 1;
        let mut level = 0;
        for (pos, byte) in input.bytes().enumerate().take(end).skip(start) {
            match byte {
                b'{' => level += 1,
                b'}' => level -= 1,
                b',' if level == 0 => {
                    imports(out, &input[start..pos], &members, public, line)?;
                    start = pos + 1;
                }
                _ => (),
            }
        }
        imports(out, &input[start..end], &members, public, line)?;
    } else {
        let rename = re!(r"(?s)^(.*?)(?:\s+as\s+((?:r#)?\w+))?$")
            .captures(input)
            .ok_or("invalid Rust use tree")?;
        members.extend(segments(&rename[1]).map(str::to_owned));
        let glob = members.last().is_some_and(|part| part == "*");
        if members
            .last()
            .is_some_and(|part| matches!(part.as_str(), "*" | "self"))
        {
            members.pop();
        }
        let alias = if glob {
            None
        } else {
            rename
                .get(2)
                .map(|m| bare(m.as_str()).to_owned())
                .or_else(|| members.last().cloned())
        };
        out.push(Import {
            segments: members,
            alias,
            glob,
            public,
            line,
        });
    }
    Ok(())
}

fn precedes(code: &str, offset: usize, exclusions: &str) -> bool {
    code[..offset]
        .chars()
        .next_back()
        .is_some_and(|ch| ch.is_alphanumeric() || ch == '_' || exclusions.contains(ch))
}

fn type_name(raw: &str) -> String {
    let raw = re!(r"\bwhere\b.*$").replace(raw, "");
    let plain = raw.split('<').next().unwrap_or_default().trim();
    re!(r"(?:[A-Za-z_]\w*::)*[A-Za-z_]\w*")
        .find(plain)
        .and_then(|name| segments(name.as_str()).last())
        .unwrap_or_default()
        .into()
}

fn inspect(source: &Source) -> Result<Info> {
    let raw = source.raw.as_str();
    let indexed = source.rust()?;
    // Preserve the donor disposition lens when lexical boundaries differ.
    // SCC and Store use the accurate shared index; only code-map resolution uses this view.
    let projected = if indexed.legacy_disposition_projection {
        let quoted = re!(r#"(?s)//[^\n]*|/\*.*?\*/|'(?:\\.|[^'\\\n])'|"(?:\\.|[^"\\])*""#);
        quoted.replace_all(raw, |m: &regex::Captures<'_>| {
            let token = &m[0];
            if token.starts_with("//") {
                String::new()
            } else if token.starts_with("/*") {
                token
                    .chars()
                    .map(|ch| if ch == '\n' { ch } else { ' ' })
                    .collect()
            } else if token.starts_with('\'') {
                "''".into()
            } else {
                format!(
                    "\"\"{}",
                    "\n".repeat(token.bytes().filter(|byte| *byte == b'\n').count())
                )
            }
        })
    } else {
        std::borrow::Cow::Borrowed(indexed.code.as_str())
    };
    let code = projected.as_ref();
    let newlines: Vec<_> = code.match_indices('\n').map(|(i, _)| i).collect();
    let line = |i| newlines.partition_point(|nl| *nl < i) + 1;
    let mut info = Info::default();
    let mut no_uses = code.as_bytes().to_vec();
    let use_pattern = re!(r"\b(pub(?:\s*\([^)]*\))?\s+)?use\s+([^;]+);");
    for entry in use_pattern.captures_iter(code) {
        let full = entry.get(0).expect("whole match");
        imports(
            &mut info.uses,
            &entry[2],
            &[],
            entry.get(1).is_some(),
            line(full.start()),
        )?;
        for byte in &mut no_uses[full.range()] {
            if *byte != b'\n' {
                *byte = b' ';
            }
        }
    }
    let text = String::from_utf8(no_uses)?;
    for kind in re!(r"\b(fn|struct|enum|trait|type|static|union|mod|const|macro_rules!)")
        .captures_iter(&text)
    {
        let end = kind.get(0).expect("whole match").end();
        let Some(found) = re!(r"^\s+!?\s*((?:r#)?[A-Za-z_]\w*)").captures(&text[end..]) else {
            continue;
        };
        let name = bare(&found[1]);
        if !matches!(name, "fn" | "mut") {
            info.definitions.insert(name.into());
        }
        if &kind[1] == "macro_rules!" {
            info.macros.insert(name.into());
        }
    }
    for m in re!(r"#\[macro_export(?:\([^]]*\))?\]\s*macro_rules!\s*(\w+)").captures_iter(&text) {
        info.exported_macros.insert(m[1].into());
    }
    for implementation in re!(r"\bimpl\s+([^{}]+)\{").captures_iter(&text) {
        let start = implementation.get(0).expect("whole match").end();
        let end = match brace_end(&text, start - 1) {
            Ok(end) => end,
            Err(_) if indexed.legacy_disposition_projection => text.len(),
            Err(error) => return Err(error),
        };
        let name = type_name(
            implementation[1]
                .trim()
                .rsplit("for")
                .next()
                .unwrap_or_default(),
        );
        if name.is_empty() {
            continue;
        }
        for method in re!(r"\bfn\s+((?:r#)?[A-Za-z_]\w*)\s*(?:<[^>{}]*>)?\s*\(")
            .captures_iter(&text[start..end])
        {
            info.methods.insert((name.clone(), bare(&method[1]).into()));
        }
    }
    let mut types = BTreeMap::new();
    for import in &info.uses {
        if let (Some(alias), Some(name)) = (&import.alias, import.segments.last()) {
            types.insert(alias.as_str(), name.as_str());
        }
    }
    for matcher in [
        re!(
            r"(?:\(|,)\s*(?:mut\s+)?([A-Za-z_]\w*)\s*:\s*(?:&\s*(?:'[A-Za-z_]\w*\s*)?(?:mut\s+)?|\*\s*(?:const|mut)\s+)*(?:dyn\s+)?((?:[A-Za-z_]\w*::)*[A-Za-z_]\w*)"
        ),
        re!(
            r"\blet\s+(?:mut\s+)?([A-Za-z_]\w*)\s*:\s*(?:&\s*(?:'[A-Za-z_]\w*\s*)?(?:mut\s+)?|\*\s*(?:const|mut)\s+)*(?:dyn\s+)?((?:[A-Za-z_]\w*::)*[A-Za-z_]\w*)"
        ),
        re!(
            r"\blet\s+(?:mut\s+)?([A-Za-z_]\w*)\s*=\s*(?:[A-Za-z_]\w*::)*([A-Z]\w*)(?:\s*::\s*[A-Za-z_]\w*(?:\s*<[^;()]*>)?\s*\(|\s*\{)"
        ),
    ] {
        for m in matcher.captures_iter(&text) {
            let ty = type_name(&m[2]);
            info.typed.insert(
                m[1].into(),
                types.get(ty.as_str()).copied().unwrap_or(&ty).into(),
            );
        }
    }
    for m in re!(r"([A-Za-z_]\w*)\s*\.\s*((?:r#)?[A-Za-z_]\w*)\s*\(").captures_iter(&text) {
        let start = m.get(0).expect("whole match").start();
        if !precedes(&text, start, ".") {
            info.method_calls
                .push((m[1].into(), bare(&m[2]).into(), line(start)));
        }
    }
    for m in re!(r"((?:r#)?[A-Za-z_]\w*)\s*\(").captures_iter(&text) {
        let start = m.get(0).expect("whole match").start();
        let name = bare(&m[1]);
        if precedes(&text, start, ":.")
            || matches!(
                name,
                "if" | "while" | "for" | "match" | "loop" | "fn" | "sizeof" | "alignof"
            )
        {
            continue;
        }
        let context = text[..start]
            .chars()
            .rev()
            .take(16)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<String>();
        if ["fn", "struct", "enum", "trait", "type", "macro_rules"]
            .iter()
            .any(|term| context.trim_end().ends_with(term))
        {
            continue;
        }
        info.calls.push((name.into(), line(start)));
    }
    let mut macro_pos = BTreeSet::new();
    for m in
        re!(r"((?:r#)?[A-Za-z_]\w*(?:::(?:r#)?[A-Za-z_]\w*)*)\s*!\s*[({\[]").captures_iter(&text)
    {
        let start = m.get(0).expect("whole match").start();
        if !precedes(&text, start, ":.#") {
            macro_pos.insert(start);
            info.macro_calls.push((m[1].into(), line(start)));
        }
    }
    for m in re!(r"((?:crate|self|super|(?:r#)?[A-Za-z_]\w*)(?:::(?:r#)?[A-Za-z_]\w*)+)")
        .captures_iter(&text)
    {
        let start = m.get(0).expect("whole match").start();
        if !macro_pos.contains(&start) && !precedes(&text, start, ":") {
            info.paths.push((m[1].into(), line(start)));
        }
    }
    for m in
        re!(r#"#\[path\s*=\s*"([^"]+)"\]\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+((?:r#)?\w+)\s*;"#)
            .captures_iter(raw)
    {
        info.path_mods.push((
            bare(&m[2]).into(),
            m[1].into(),
            raw.as_bytes()[..m.get(2).expect("module name").start()]
                .iter()
                .filter(|&&byte| byte == b'\n')
                .count()
                + 1,
        ));
    }
    for m in re!(r"(?m)^\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+((?:r#)?\w+)\s*;").captures_iter(code)
    {
        info.modules.push((
            bare(&m[1]).into(),
            line(m.get(1).expect("module name").start()),
        ));
    }
    for m in re!(r"(?m)^\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+((?:r#)?\w+)\s*\{").captures_iter(code)
    {
        info.inline.push(bare(&m[1]).into());
    }
    Ok(info)
}

struct Node<'a> {
    file: &'a str,
    root: usize,
    parent: Option<usize>,
    children: BTreeMap<String, usize>,
}

struct Index<'a> {
    units: BTreeMap<&'a str, Info>,
    nodes: Vec<Node<'a>>,
    primary: BTreeMap<&'a str, usize>,
    external: BTreeMap<String, usize>,
    declarations: BTreeMap<&'a str, Vec<(String, usize, usize)>>,
    macro_exports: BTreeMap<(usize, String), BTreeSet<&'a str>>,
}

fn path_dir(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}
fn path_join(dir: &str, child: &str) -> String {
    let mut values = Vec::new();
    for component in dir.split('/').chain(child.split('/')) {
        match component {
            "" | "." => (),
            ".." => {
                values.pop();
            }
            name => values.push(name),
        }
    }
    values.join("/")
}

impl<'a> Index<'a> {
    fn new(root: &Path, meta: &Metadata, files: &'a Sources, rust: &[&'a str]) -> Result<Self> {
        let units = rust
            .iter()
            .map(|&file| {
                Ok((
                    file,
                    inspect(&files[file]).map_err(|error| format!("{file}: {error}"))?,
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let mut index = Self {
            units,
            nodes: Vec::new(),
            primary: BTreeMap::new(),
            external: BTreeMap::new(),
            declarations: BTreeMap::new(),
            macro_exports: BTreeMap::new(),
        };
        let mut todo = VecDeque::new();
        for package in meta.members() {
            for target in &package.targets {
                let name = target
                    .src_path
                    .strip_prefix(root)?
                    .to_str()
                    .ok_or("non-UTF-8 Cargo target source filename")?
                    .replace('\\', "/");
                let &key = index
                    .units
                    .get_key_value(name.as_str())
                    .ok_or_else(|| {
                        format!(
                            "Cargo target {} source is missing from code-map inventory: {name}",
                            target.name
                        )
                    })?
                    .0;
                let node = index.allocate(key, None);
                if target.kind.iter().any(|kind| {
                    matches!(
                        kind.as_str(),
                        "lib" | "rlib" | "dylib" | "proc-macro" | "cdylib" | "staticlib"
                    )
                }) {
                    index.external.insert(target.name.replace('-', "_"), node);
                }
                todo.push_back((node, key, path_dir(key).to_owned()));
                index.primary.entry(key).or_insert(node);
            }
        }
        let mut visited = BTreeSet::new();
        while let Some((node, file, dir)) = todo.pop_front() {
            if !visited.insert(file) {
                continue;
            }
            let info = &index.units[file];
            let explicit = info.path_mods.clone();
            let declarations = info.modules.clone();
            let inline = info.inline.clone();
            for (name, rel, line) in explicit {
                let path = path_join(path_dir(file), &rel);
                if let Some((&target, _)) = index.units.get_key_value(path.as_str()) {
                    let child = index.child_edge(node, name, target, line);
                    todo.push_back((child, target, path_dir(target).to_owned()));
                }
            }
            for (name, line) in declarations {
                if index.nodes[node].children.contains_key(&name) {
                    continue;
                }
                let flat = path_join(&dir, &format!("{name}.rs"));
                let nested = path_join(&dir, &format!("{name}/mod.rs"));
                if let Some((&target, _)) = index
                    .units
                    .get_key_value(flat.as_str())
                    .or_else(|| index.units.get_key_value(nested.as_str()))
                {
                    let child = index.child_edge(node, name, target, line);
                    let dir = if target.ends_with("/mod.rs") {
                        path_dir(target)
                    } else {
                        target.strip_suffix(".rs").expect("Rust source")
                    };
                    todo.push_back((child, target, dir.to_owned()));
                }
            }
            for name in inline {
                let child = index.allocate(file, Some(node));
                index.nodes[node].children.insert(name, child);
            }
            index.primary.entry(file).or_insert(node);
        }
        for (&file, &node) in &index.primary {
            for name in &index.units[file].exported_macros {
                index
                    .macro_exports
                    .entry((index.nodes[node].root, name.clone()))
                    .or_default()
                    .insert(file);
            }
        }
        Ok(index)
    }

    fn allocate(&mut self, file: &'a str, parent: Option<usize>) -> usize {
        let node = self.nodes.len();
        let root = parent.map_or(node, |parent| self.nodes[parent].root);
        self.nodes.push(Node {
            file,
            root,
            parent,
            children: BTreeMap::new(),
        });
        node
    }
    fn child_edge(&mut self, node: usize, name: String, file: &'a str, line: usize) -> usize {
        let child = self.allocate(file, Some(node));
        self.nodes[node].children.insert(name.clone(), child);
        self.declarations
            .entry(self.nodes[node].file)
            .or_default()
            .push((name, child, line));
        child
    }

    fn walk(&self, path: &[&str], scope: usize) -> Option<(usize, usize)> {
        let (Some(first), rest) = (path.first(), path.get(1..)) else {
            return Some((scope, 0));
        };
        let mut i = 1;
        let mut module = match *first {
            "crate" => self.nodes[scope].root,
            "self" => scope,
            "super" => self.nodes[scope].parent.unwrap_or(scope),
            alias => self
                .external
                .get(alias)
                .copied()
                .or_else(|| self.nodes[scope].children.get(alias).copied())?,
        };
        for name in rest.into_iter().flatten().copied() {
            match name {
                "self" => (),
                "super" => module = self.nodes[module].parent.unwrap_or(module),
                member => {
                    if let Some(node) = self.nodes[module].children.get(member) {
                        module = *node;
                    } else {
                        break;
                    }
                }
            }
            i += 1;
        }
        Some((module, i))
    }
    fn item(
        &self,
        module: usize,
        name: &str,
        depth: u8,
        seen: &[(usize, String)],
        is_macro: bool,
    ) -> BTreeSet<&'a str> {
        if depth > 12
            || seen
                .iter()
                .any(|(node, symbol)| *node == module && symbol == name)
        {
            return BTreeSet::new();
        }
        let mut new_seen = seen.to_vec();
        new_seen.push((module, name.into()));
        let node = &self.nodes[module];
        let info = &self.units[node.file];
        let mut matches = BTreeSet::new();
        if is_macro {
            if info.macros.contains(name) {
                matches.insert(node.file);
            }
            if module == node.root
                && let Some(files) = self.macro_exports.get(&(module, name.into()))
            {
                matches.extend(files);
            }
        } else {
            if let Some(child) = node.children.get(name) {
                return BTreeSet::from([self.nodes[*child].file]);
            }
            if info.definitions.contains(name) {
                return BTreeSet::from([node.file]);
            }
        }
        for import in info
            .uses
            .iter()
            .filter(|entry| entry.public && !entry.glob && entry.alias.as_deref() == Some(name))
        {
            let path: Vec<_> = import.segments.iter().map(String::as_str).collect();
            let found = self.resolve(&path, module, depth + 1, &new_seen, is_macro);
            if !found.is_empty() && !is_macro {
                return found;
            }
            matches.extend(found);
        }
        for import in info.uses.iter().filter(|entry| entry.public && entry.glob) {
            let path: Vec<_> = import.segments.iter().map(String::as_str).collect();
            if let Some((target, used)) = self.walk(&path, module)
                && used == path.len()
            {
                let found = self.item(target, name, depth + 1, &new_seen, is_macro);
                if !found.is_empty() && !is_macro {
                    return found;
                }
                matches.extend(found);
            }
        }
        matches
    }
    fn resolve(
        &self,
        path: &[&str],
        scope: usize,
        depth: u8,
        seen: &[(usize, String)],
        is_macro: bool,
    ) -> BTreeSet<&'a str> {
        if depth > 12 || path.is_empty() {
            return BTreeSet::new();
        }
        let Some((module, used)) = self.walk(path, scope) else {
            return BTreeSet::new();
        };
        if used == path.len() {
            if is_macro {
                BTreeSet::new()
            } else {
                BTreeSet::from([self.nodes[module].file])
            }
        } else if is_macro && used != path.len() - 1 {
            BTreeSet::new()
        } else {
            self.item(module, path[used], depth, seen, is_macro)
        }
    }
}

pub(super) fn build<'a>(
    root: &Path,
    meta: &Metadata,
    files: &'a Sources,
    rust: &[&'a str],
) -> Result<References<'a>> {
    const STANDARD_MACROS: &[&str] = &[
        "assert",
        "assert_eq",
        "assert_ne",
        "cfg",
        "column",
        "compile_error",
        "concat",
        "dbg",
        "debug_assert",
        "debug_assert_eq",
        "debug_assert_ne",
        "env",
        "eprint",
        "eprintln",
        "file",
        "format",
        "format_args",
        "include",
        "include_bytes",
        "include_str",
        "line",
        "matches",
        "module_path",
        "option_env",
        "panic",
        "print",
        "println",
        "stringify",
        "thread_local",
        "todo",
        "unimplemented",
        "unreachable",
        "vec",
        "write",
        "writeln",
    ];
    const COMMON_METHODS: &[&str] = &[
        "append", "as_str", "clear", "clone", "contains", "entry", "extend", "get", "get_mut",
        "insert", "is_empty", "iter", "iter_mut", "len", "mode", "pop", "push", "remove",
        "reserve", "resize", "retain", "sort", "truncate",
    ];
    const STANDARD_RECEIVERS: &[&str] = &[
        "Arc",
        "BTreeMap",
        "BTreeSet",
        "Box",
        "DirBuilder",
        "HashMap",
        "HashSet",
        "Map",
        "Metadata",
        "OpenOptions",
        "Option",
        "Path",
        "PathBuf",
        "Rc",
        "Result",
        "String",
        "Vec",
        "VecDeque",
    ];
    let index = Index::new(root, meta, files, rust)?;
    let mut typed = BTreeMap::<_, BTreeSet<_>>::new();
    let mut methods = BTreeMap::<_, BTreeSet<_>>::new();
    for (&file, info) in &index.units {
        for (ty, name) in &info.methods {
            typed
                .entry((ty.as_str(), name.as_str()))
                .or_default()
                .insert(file);
            methods.entry(name.as_str()).or_default().insert(file);
        }
    }
    let mut graph = References::new();
    for (&file, &scope) in &index.primary {
        let info = &index.units[file];
        let mut emit = |target, line, kind, symbol: String| {
            if file != target {
                graph
                    .entry((file, target))
                    .or_default()
                    .push(Reference { line, kind, symbol });
            }
        };
        let mut aliases = BTreeMap::new();
        let mut globs = Vec::new();
        for entry in &info.uses {
            let path: Vec<_> = entry.segments.iter().map(String::as_str).collect();
            if entry.glob {
                if let Some((target, used)) = index.walk(&path, scope)
                    && used == path.len()
                {
                    globs.push(target);
                    emit(
                        index.nodes[target].file,
                        entry.line,
                        "glob",
                        format!("{}::*", path.join("::")),
                    );
                }
                continue;
            }
            if let Some(alias) = &entry.alias {
                aliases
                    .entry(alias.as_str())
                    .or_insert_with(|| path.clone());
            }
            for target in index.resolve(&path, scope, 0, &[], false) {
                emit(target, entry.line, "use", path.join("::"));
            }
        }
        for (path, line) in &info.paths {
            let mut path: Vec<_> = segments(path).collect();
            if let Some(first) = path.first().copied()
                && !matches!(first, "crate" | "self" | "super")
                && let Some(prefix) = aliases.get(first)
            {
                path.splice(..1, prefix.iter().copied());
            }
            if path
                .first()
                .is_some_and(|member| info.definitions.contains(*member))
            {
                continue;
            }
            let mut targets = index.resolve(&path, scope, 0, &[], false);
            for scope in &globs {
                targets.extend(index.resolve(&path, *scope, 0, &[], false));
            }
            for target in targets {
                emit(target, *line, "path", path.join("::"));
            }
        }
        for (name, line) in &info.calls {
            if info.definitions.contains(name) || aliases.contains_key(name.as_str()) {
                continue;
            }
            for scope in &globs {
                for target in index.item(*scope, name, 0, &[], false) {
                    emit(target, *line, "glob-symbol", name.clone());
                }
            }
        }
        for (path, line) in &info.macro_calls {
            let mut path: Vec<_> = segments(path).collect();
            let Some(name) = path.last().copied() else {
                continue;
            };
            let bare = path.len() == 1;
            if bare && info.macros.contains(name) {
                continue;
            }
            if STANDARD_MACROS.contains(&name)
                && ((bare && !aliases.contains_key(name))
                    || matches!(path[0], "std" | "core" | "alloc"))
            {
                continue;
            }
            let targets = if let Some(prefix) = aliases.get(path[0]) {
                path.splice(..1, prefix.iter().copied());
                index.resolve(&path, scope, 0, &[], true)
            } else if bare {
                globs
                    .iter()
                    .flat_map(|node| index.item(*node, name, 0, &[], true))
                    .collect()
            } else {
                let mut targets = index.resolve(&path, scope, 0, &[], true);
                for node in &globs {
                    targets.extend(index.resolve(&path, *node, 0, &[], true));
                }
                targets
            };
            if targets.len() == 1
                && let Some(target) = targets.first()
            {
                emit(*target, *line, "macro", path.join("::"));
            }
        }
        for (name, node, line) in index.declarations.get(file).into_iter().flatten() {
            emit(index.nodes[*node].file, *line, "mod", name.clone());
        }
        for (receiver, name, line) in &info.method_calls {
            let ty = info.typed.get(receiver).map(String::as_str);
            let common = COMMON_METHODS.contains(&name.as_str());
            if common && ty.is_some_and(|receiver| STANDARD_RECEIVERS.contains(&receiver)) {
                continue;
            }
            let targets = ty
                .and_then(|ty| typed.get(&(ty, name.as_str())))
                .or_else(|| {
                    if common {
                        None
                    } else {
                        methods.get(name.as_str())
                    }
                });
            if let Some(targets) = targets
                && targets.len() == 1
                && let Some(target) = targets.first()
            {
                emit(
                    *target,
                    *line,
                    "method",
                    ty.map_or_else(|| name.clone(), |ty| format!("{ty}::{name}")),
                );
            }
        }
    }
    Ok(graph)
}

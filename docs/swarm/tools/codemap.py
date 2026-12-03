"""Проверка манифеста судьбы старого кода docs/swarm/code-map.toml.

Запуск из корня репозитория: python3 -I docs/swarm/tools/codemap.py
Без аргументов проверяет закрытые этапы и текущий открытый этап (наименьший незакрытый).
--stage N печатает судьбу и edits этапа N и проверяет его как preview.
--open-stage N audits the earliest unfinished stage or an explicitly opened parallel stage.
При неверном аргументе — usage, код 2.

Код 1, если (подробно в README, раздел про codemap):
- запись битая: неизвестный ключ, нет обязательного поля, fate или src не из списка, stage не 0..12, пустой why или take;
- путь записи абсолютный, содержит .., повторяется или не существует; исключение: fate delete/donor с отсутствующим путём
  значит, что исходник удалён после переноса, запись остаётся в манифесте;
- target (кроме delete) не файл внутри docs/swarm/implementation/ (абсолютный путь и .. отвергаются);
- delete у каталога (путь с '/' на конце): удаляется только файл;
- edits — непустой список таблиц { stage = 0..12, what = непустая строка };
- файл .rs в crates/, plugins/, apps/, build/ не покрыт ни одной записью;
- ребро зависимости: файл A ссылается на файл B, B имеет fate delete или donor на проверяемом этапе N,
  а у A нет удаления до N, whole_file замены до N или правки edits с refs/symbols, покрывающей именно эту ссылку;
- этап закрыт в backlog.md (все пункты отмечены), а файл с fate delete или donor этого этапа ещё в дереве.

The scanner resolves calls with lexical evidence. It does not expand macros, follow string paths or perform
Rust type checking.
"""
import bisect, pathlib, re, sys, tomllib
from collections import Counter, defaultdict, deque

# Вывод в UTF-8 независимо от локали: `-I` отключает PYTHONUTF8, а cp1251/cp1252 в Windows
# не кодирует этот текст (в канале падает UnicodeEncodeError).
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="backslashreplace")

root = pathlib.Path.cwd()
docs = root / "docs" / "swarm"
impl = docs / "implementation"
FATES = {"keep", "donor", "rewrite", "delete"}
SRCS = {"reuse-map", "migration", "inventory", "checked", "inferred"}
KEYS = {"path", "fate", "stage", "why", "take", "target", "src", "edits", "whole_file"}
EDIT_KEYS = {"stage", "what"}
EDIT_OPTIONAL_KEYS = {"refs", "symbols"}
SCAN = ("crates", "plugins", "apps", "build")
STAGE_RE = re.compile(r"^#{2,3}\s+Этап\s+([0-9]+)\s*(?:\.|—|:|$)")
SECTION_RE = re.compile(r"^##\s")
BOX_RE = re.compile(r"^\s*[-*]\s+\[([ xX])\](?:\s|$)")


def stage_args():
    """(mode, stage), либо ('bad', None) для неверных аргументов."""
    args = sys.argv[1:]
    if not args:
        return None, None
    if len(args) != 2 or args[0] not in ("--stage", "--open-stage"):
        return "bad", None
    raw = args[1]
    if not re.fullmatch(r"[0-9]+", raw) or not 0 <= int(raw) <= 12:
        return "bad", None
    return ("stage" if args[0] == "--stage" else "open-stage"), int(raw)


def stage_ok(v):
    return isinstance(v, int) and not isinstance(v, bool) and 0 <= v <= 12


# ---------- граф ссылок между файлами (порт deps.py: use, полный путь, mod, #[path], pub use) ----------

TOK = re.compile(r"//[^\n]*|/\*.*?\*/|'(?:\\.|[^'\\\n])'|\"(?:\\.|[^\"\\])*\"", re.S)
USE_RE = re.compile(r"(?<!\w)(pub(?:\s*\([^)]*\))?\s+)?use\s+([^;]+);")
MOD_PATH_RE = re.compile(r'#\[path\s*=\s*"([^"]+)"\]\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+(\w+)\s*;')
MOD_RE = re.compile(r"(?m)^\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+(\w+)\s*;")
INLINE_MOD_RE = re.compile(r"(?m)^\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+(\w+)\s*\{")
DEF_RE = re.compile(r"(?=\b(fn|struct|enum|trait|type|static|union|mod|const|macro_rules!)\s*!?\s*([A-Za-z_]\w*))")
PATH_RE = re.compile(r"(?<![\w:])((?:crate|self|super|[A-Za-z_]\w*)(?:::[A-Za-z_]\w*)+)")
IMPL_RE = re.compile(r"\bimpl\s+([^{}]+)\{")
FN_RE = re.compile(r"\bfn\s+((?:r#)?[A-Za-z_]\w*)\s*(?:<[^>{}]*>)?\s*\(")
TYPE_RE = re.compile(r"(?:[A-Za-z_]\w*::)*[A-Za-z_]\w*")
TYPED_BINDING_RE = re.compile(
    r"(?:\(|,)\s*(?:mut\s+)?([A-Za-z_]\w*)\s*:\s*"
    r"(?:&\s*(?:'[A-Za-z_]\w*\s*)?(?:mut\s+)?|\*\s*(?:const|mut)\s+)*"
    r"(?:dyn\s+)?((?:[A-Za-z_]\w*::)*[A-Za-z_]\w*)"
)
LET_TYPED_RE = re.compile(
    r"\blet\s+(?:mut\s+)?([A-Za-z_]\w*)\s*:\s*"
    r"(?:&\s*(?:'[A-Za-z_]\w*\s*)?(?:mut\s+)?|\*\s*(?:const|mut)\s+)*"
    r"(?:dyn\s+)?((?:[A-Za-z_]\w*::)*[A-Za-z_]\w*)"
)
LET_CONSTRUCT_RE = re.compile(
    r"\blet\s+(?:mut\s+)?([A-Za-z_]\w*)\s*=\s*"
    r"(?:[A-Za-z_]\w*::)*(?P<type>[A-Z]\w*)"
    r"(?:\s*::\s*[A-Za-z_]\w*(?:\s*<[^;()]*>)?\s*\(|\s*\{)"
)
METHOD_CALL_RE = re.compile(r"(?<![\w.])(?P<receiver>self|[A-Za-z_]\w*)\s*\.\s*(?P<method>(?:r#)?[A-Za-z_]\w*)\s*\(")
CALL_RE = re.compile(r"(?<![\w:.])(?P<name>(?:r#)?[A-Za-z_]\w*)\s*\(")
MACRO_CALL_RE = re.compile(r"(?<![\w:.#])((?:r#)?[A-Za-z_]\w*(?:::(?:r#)?[A-Za-z_]\w*)*)\s*!\s*[({\[]")
EXPORTED_MACRO_RE = re.compile(r"#\[macro_export(?:\([^]]*\))?\]\s*macro_rules!\s*(\w+)")
CONTROL_CALLS = {"if", "while", "for", "match", "loop", "fn", "sizeof", "alignof"}
STANDARD_MACROS = {
    "assert", "assert_eq", "assert_ne", "cfg", "column", "compile_error", "concat", "dbg",
    "debug_assert", "debug_assert_eq", "debug_assert_ne", "env", "eprint", "eprintln", "file", "format",
    "format_args", "include", "include_bytes", "include_str", "line", "matches", "module_path",
    "option_env", "panic", "print", "println", "stringify", "thread_local", "todo", "unimplemented",
    "unreachable", "vec", "write", "writeln",
}
COMMON_METHODS = {
    "append", "as_str", "clear", "clone", "contains", "entry", "extend", "get", "get_mut", "insert",
    "is_empty", "iter", "iter_mut", "len", "mode", "pop", "push", "remove", "reserve", "resize",
    "retain", "sort", "truncate",
}
STANDARD_RECEIVERS = {
    "Arc", "BTreeMap", "BTreeSet", "Box", "DirBuilder", "HashMap", "HashSet", "Map", "Metadata",
    "OpenOptions", "Option", "Path", "PathBuf", "Rc", "Result", "String", "Vec", "VecDeque",
}
REF_RE = re.compile(r"^(.+\.rs):([1-9][0-9]*)(?:-([1-9][0-9]*))?$")
SYMBOL_RE = re.compile(r"^(?:r#)?[A-Za-z_]\w*(?:::(?:r#)?[A-Za-z_]\w*)*$")


def brace_end(text, opening):
    """Position after a matching brace in comment/string-stripped Rust text."""
    depth = 0
    for i in range(opening, len(text)):
        if text[i] == "{":
            depth += 1
        elif text[i] == "}":
            depth -= 1
            if depth == 0:
                return i + 1
    return len(text)


def type_name(raw):
    """Bare final identifier of a simple Rust type/path."""
    s = raw.strip()
    s = re.sub(r"\bwhere\b.*$", "", s).strip()
    s = re.sub(r"<.*", "", s).strip()
    match = TYPE_RE.search(s)
    return match.group(0).split("::")[-1].removeprefix("r#") if match else ""


def strip_code(text):
    """Убирает комментарии и строки; переводы строк сохраняются, номера строк остаются верными."""
    def blank(m):
        s = m.group(0)
        if s.startswith("//"):
            return ""
        if s.startswith("/*"):
            return re.sub(r"[^\n]", " ", s)
        if s.startswith("'"):
            return "''"
        return '""' + "\n" * s.count("\n")
    return TOK.sub(blank, text)


def split_top(s):
    parts, depth, cur = [], 0, ""
    for ch in s:
        if ch == "{":
            depth += 1
        if ch == "}":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    parts.append(cur)
    return [p for p in parts if p.strip()]


def expand_use(s, prefix):
    """Разворачивает use-дерево в список (сегменты, алиас, glob)."""
    s = s.strip()
    b = s.find("{")
    if b == -1:
        m = re.match(r"^(.*?)(?:\s+as\s+(\w+))?$", s, re.S)
        segs = [x.strip() for x in m.group(1).split("::") if x.strip()]
        full = prefix + segs
        if segs and segs[-1] == "*":
            return [(full[:-1], None, True)]
        if full and full[-1] == "self":
            full = full[:-1]
        return [(full, m.group(2) or (full[-1] if full else None), False)]
    head = s[:b].strip()
    if head.endswith("::"):
        head = head[:-2]
    np = prefix + [x.strip() for x in head.split("::") if x.strip()]
    depth, close = 0, None
    for j in range(b, len(s)):
        if s[j] == "{":
            depth += 1
        elif s[j] == "}":
            depth -= 1
            if depth == 0:
                close = j
                break
    out = []
    for p in split_top(s[b + 1:close]):
        out += expand_use(p, np)
    return out


def dirof(p):
    return p.rsplit("/", 1)[0] if "/" in p else ""


def norm(p):
    parts = []
    for x in p.split("/"):
        if x in ("", "."):
            continue
        if x == "..":
            if parts:
                parts.pop()
        else:
            parts.append(x)
    return "/".join(parts)


def rel_of(p):
    return str(p.relative_to(root)).replace("\\", "/")


def module_roots():
    """Корни дерева модулей по Cargo.toml: lib, bin, examples, tests, benches, build.rs."""
    members = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8-sig"))["workspace"]["members"]
    roots, extern = {}, {}
    for m in members:
        d = root / m
        c = tomllib.loads((d / "Cargo.toml").read_text(encoding="utf-8-sig"))
        ident = c["package"]["name"].replace("-", "_")
        if (d / "src" / "lib.rs").exists():
            roots["lib:" + ident] = rel_of(d / "src" / "lib.rs")
            extern[ident] = "lib:" + ident
        for b in c.get("bin", []):
            roots["bin:" + b["name"]] = rel_of(d / b.get("path", f"src/bin/{b['name']}.rs"))
        if (d / "src" / "main.rs").exists() and "bin" not in c:
            roots["bin:" + ident] = rel_of(d / "src" / "main.rs")
        for sub in ("src/bin", "examples", "tests", "benches"):
            if (d / sub).is_dir():
                for f in (d / sub).glob("*.rs"):
                    roots[f"{sub}:{ident}:{f.stem}"] = rel_of(f)
        if (d / "build.rs").exists():
            roots["build:" + ident] = rel_of(d / "build.rs")
    return roots, extern


def build_refs(all_files, roots, extern):
    """{файл: {файл-цель: [ссылки]}} для модулей, путей, glob-импортов и вызовов методов."""
    info = {}
    for f in all_files:
        raw = (root / f).read_text(encoding="utf-8", errors="replace")
        t = strip_code(raw)
        nl = [m.start() for m in re.finditer(r"\n", t)]

        def line_of(pos, nl=nl):
            return bisect.bisect_left(nl, pos) + 1
        uses = []
        for m in USE_RE.finditer(t):
            for segs, alias, glob in expand_use(m.group(2), []):
                uses.append({"segs": segs, "alias": alias, "glob": glob, "pub": bool(m.group(1)),
                              "line": line_of(m.start())})
        t2 = USE_RE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), t)
        definitions = DEF_RE.findall(t2)
        defs = {name for _, name in definitions} - {"fn", "mut"}
        macros = {name for kind, name in definitions if kind == "macro_rules!"}
        methods = []
        for im in IMPL_RE.finditer(t2):
            end = brace_end(t2, im.end() - 1)
            head = im.group(1).strip()
            ty = type_name(head.rsplit("for", 1)[-1])
            if not ty:
                continue
            for fm in FN_RE.finditer(t2, im.end(), end):
                methods.append((ty, fm.group(1).removeprefix("r#"), line_of(fm.start(1))))
        type_aliases = {
            u["alias"]: u["segs"][-1].removeprefix("r#")
            for u in uses if not u["glob"] and u["alias"] and u["segs"]
        }
        type_vars = {}
        for pattern in (TYPED_BINDING_RE, LET_TYPED_RE):
            for var, ty in pattern.findall(t2):
                type_vars[var] = type_aliases.get(type_name(ty), type_name(ty))
        for lm in LET_CONSTRUCT_RE.finditer(t2):
            type_vars[lm.group(1)] = type_aliases.get(lm.group("type"), lm.group("type"))
        method_calls = [
            (m.group("receiver"), m.group("method").removeprefix("r#"), line_of(m.start()))
            for m in METHOD_CALL_RE.finditer(t2)
        ]
        calls = []
        for m in CALL_RE.finditer(t2):
            before = t2[max(0, m.start() - 16):m.start()].rstrip()
            name = m.group("name").removeprefix("r#")
            if name in CONTROL_CALLS or before.endswith(("fn", "struct", "enum", "trait", "type", "macro_rules")):
                continue
            calls.append((name, line_of(m.start("name"))))
        macro_calls = {m.start(): m.group(1) for m in MACRO_CALL_RE.finditer(t2)}
        info[f] = {
            "uses": uses,
            "defs": defs,
            "macros": macros,
            "exported_macros": EXPORTED_MACRO_RE.findall(t2),
            "methods": methods,
            "type_vars": type_vars,
            "method_calls": method_calls,
            "calls": calls,
            "macro_calls": [(name, line_of(pos)) for pos, name in macro_calls.items()],
            "paths": [(mm.group(1), line_of(mm.start())) for mm in PATH_RE.finditer(t2)
                      if mm.start() not in macro_calls],
            "mod_path": [(mm.group(2), mm.group(1), line_of(mm.start(2))) for mm in MOD_PATH_RE.finditer(raw)],
            "mod": [(mm.group(1), line_of(mm.start(1))) for mm in MOD_RE.finditer(t)],
            "inline": [mm.group(1) for mm in INLINE_MOD_RE.finditer(t)],
        }
    all_set = set(all_files)

    mod_file, children, parent_of, primary = {}, defaultdict(dict), {}, {}
    queue = deque()
    for key, f in roots.items():
        mt = (key,)
        mod_file[mt] = f
        primary.setdefault(f, mt)
        parent_of[mt] = None
        queue.append((mt, f, dirof(f)))
    mods_of = defaultdict(list)     # файл -> [(модуль-потомок, строка объявления)]
    done_files = set()
    while queue:
        mt, f, cdir = queue.popleft()
        if f in done_files:
            continue
        done_files.add(f)
        fi = info[f]
        for name, cand_rel, line in fi["mod_path"]:
            cand = norm(dirof(f) + "/" + cand_rel) if dirof(f) else norm(cand_rel)
            if cand not in all_set:
                continue
            ct = mt + (name,)
            children[mt][name] = ct
            mod_file[ct] = cand
            parent_of[ct] = mt
            mods_of[f].append((ct, line))
            queue.append((ct, cand, dirof(cand)))
        for name, line in fi["mod"]:
            if name in children[mt]:
                continue
            c1 = norm(cdir + "/" + name + ".rs") if cdir else name + ".rs"
            c2 = norm(cdir + "/" + name + "/mod.rs") if cdir else name + "/mod.rs"
            cand = c1 if c1 in all_set else (c2 if c2 in all_set else None)
            if cand is None:
                continue
            ct = mt + (name,)
            children[mt][name] = ct
            mod_file[ct] = cand
            parent_of[ct] = mt
            mods_of[f].append((ct, line))
            ccd = dirof(cand) if cand.endswith("/mod.rs") else cand[:-3]
            queue.append((ct, cand, ccd))
        for name in fi["inline"]:
            ct = mt + (name,)
            children[mt][name] = ct
            mod_file[ct] = f
            parent_of[ct] = mt
        primary.setdefault(f, mt)

    def child(mt, name):
        return children.get(mt, {}).get(name)

    def walk(segs, scope):
        """(модуль, индекс первого сегмента, не являющегося модулем) или (None, 0) для внешнего пути."""
        if not segs:
            return scope, 0
        first, i, cur = segs[0], 0, scope
        if first == "crate":
            cur, i = (scope[0],), 1
        elif first == "self":
            i = 1
        elif first == "super":
            while i < len(segs) and segs[i] == "super":
                cur = parent_of.get(cur) or cur
                i += 1
        elif first in extern:
            cur, i = (extern[first],), 1
        else:
            c = child(scope, first)
            if c is None:
                return None, 0
            cur, i = c, 1
        while i < len(segs):
            if segs[i] == "self":
                i += 1
                continue
            if segs[i] == "super":
                cur = parent_of.get(cur) or cur
                i += 1
                continue
            c = child(cur, segs[i])
            if c is None:
                break
            cur = c
            i += 1
        return cur, i

    def pub_uses(mt):
        f = mod_file.get(mt)
        return [u for u in info[f]["uses"] if u["pub"]] if f in info else []

    macro_exports = defaultdict(set)
    for f, mt in primary.items():
        for name in info[f]["exported_macros"]:
            macro_exports[(mt[0], name)].add(f)

    def item_files(mt, name, depth, seen, macro=False):
        if depth > 12 or (mt, name) in seen:
            return set()
        seen = seen | {(mt, name)}
        f = mod_file.get(mt)
        if f is None:
            return set()
        matches = set()
        if macro:
            if name in info[f]["macros"]:
                matches.add(f)
            if len(mt) == 1:
                matches.update(macro_exports.get((mt[0], name), ()))
        else:
            c = child(mt, name)
            if c is not None:
                return {mod_file[c]}
            if name in info[f]["defs"]:
                return {f}
        for u in pub_uses(mt):
            if not u["glob"] and u["alias"] == name:
                r = resolve_segs(u["segs"], mt, depth + 1, seen, macro)
                if r and not macro:
                    return r
                matches.update(r)
        for u in pub_uses(mt):
            if u["glob"]:
                T, i = walk(u["segs"], mt)
                if T is not None and i == len(u["segs"]):
                    r = item_files(T, name, depth + 1, seen, macro)
                    if r and not macro:
                        return r
                    matches.update(r)
        return matches

    def resolve_segs(segs, scope, depth=0, seen=frozenset(), macro=False):
        if depth > 12 or not segs:
            return set()
        T, i = walk(segs, scope)
        if T is None:
            return set()
        if i == len(segs):
            return {mod_file[T]} if not macro and T in mod_file else set()
        if macro and i != len(segs) - 1:
            return set()
        return item_files(T, segs[i], depth, seen, macro)

    methods_by_type = defaultdict(set)
    methods_by_name = defaultdict(set)
    for source, fi in info.items():
        for ty, name, _ in fi["methods"]:
            methods_by_type[ty, name].add(source)
            methods_by_name[name].add(source)

    refs = {}
    for f in all_files:
        out = defaultdict(list)
        mt = primary.get(f)
        if mt is not None:
            fi = info[f]
            aliases = {}
            glob_modules = []
            for u in fi["uses"]:
                if u["glob"]:
                    T, i = walk(u["segs"], mt)
                    if T is not None and i == len(u["segs"]):
                        target = mod_file.get(T)
                        glob_modules.append((T, u["line"], "::".join(u["segs"]) + "::*"))
                        if target and target != f:
                            out[target].append({"line": u["line"], "kind": "glob", "symbol": "::".join(u["segs"]) + "::*"})
                    continue
                if u["alias"]:
                    aliases.setdefault(u["alias"], u["segs"])
                for g in resolve_segs(u["segs"], mt):
                    if g != f:
                        out[g].append({"line": u["line"], "kind": "use", "symbol": "::".join(u["segs"])})
            for p, line in fi["paths"]:
                segs = p.split("::")
                if segs[0] in aliases and segs[0] not in ("crate", "self", "super"):
                    segs = aliases[segs[0]] + segs[1:]
                if segs[0] in fi["defs"]:
                    continue
                targets = set(resolve_segs(segs, mt))
                for T, _, _ in glob_modules:
                    targets.update(resolve_segs(segs, T))
                for g in targets:
                    if g != f:
                        out[g].append({"line": line, "kind": "path", "symbol": "::".join(segs)})
            for name, line in fi["calls"]:
                if name in fi["defs"] or name in aliases:
                    continue
                for T, _, _ in glob_modules:
                    for g in item_files(T, name, 0, frozenset()):
                        if g != f:
                            out[g].append({"line": line, "kind": "glob-symbol", "symbol": name})
            for path, line in fi["macro_calls"]:
                segs = [part.removeprefix("r#") for part in path.split("::")]
                name = segs[-1]
                bare = len(segs) == 1
                if bare and name in fi["macros"]:
                    continue
                if name in STANDARD_MACROS and (bare and name not in aliases or segs[0] in {"std", "core", "alloc"}):
                    continue
                if segs[0] in aliases:
                    segs = aliases[segs[0]] + segs[1:]
                    targets = resolve_segs(segs, mt, macro=True)
                elif bare:
                    targets = {g for T, _, _ in glob_modules
                               for g in item_files(T, name, 0, frozenset(), macro=True)}
                else:
                    targets = resolve_segs(segs, mt, macro=True)
                    for T, _, _ in glob_modules:
                        targets.update(resolve_segs(segs, T, macro=True))
                if len(targets) == 1:
                    g = next(iter(targets))
                    if g != f:
                        out[g].append({"line": line, "kind": "macro", "symbol": "::".join(segs)})
            for ct, line in mods_of.get(f, []):
                if mod_file.get(ct) and mod_file[ct] != f:
                    out[mod_file[ct]].append({"line": line, "kind": "mod", "symbol": ct[-1]})
            for receiver, name, line in fi["method_calls"]:
                ty = fi["type_vars"].get(receiver)
                # Generic inference erases the distinction between standard receivers and local trait impls for them.
                if name in COMMON_METHODS and ty in STANDARD_RECEIVERS:
                    continue
                targets = methods_by_type.get((ty, name), ())
                if not targets and name not in COMMON_METHODS:
                    targets = methods_by_name.get(name, ())
                if len(targets) == 1:
                    g = next(iter(targets))
                    if g != f:
                        out[g].append({"line": line, "kind": "method", "symbol": f"{ty}::{name}" if ty else name})
        refs[f] = dict(out)
    return refs


# ---------- проверка манифеста ----------

def check_entries(entries, errors):
    seen = set()
    for e in entries:
        p = e.get("path", "")
        where = f"запись {p or '?'}"
        for k in e:
            if k not in KEYS:
                errors.append(f"{where}: неизвестный ключ {k!r}")
        for k in ("path", "fate", "stage", "why", "src"):
            if k not in e:
                errors.append(f"{where}: нет поля {k}")
        if p in seen:
            errors.append(f"{where}: путь повторяется")
        seen.add(p)
        if e.get("fate") not in FATES:
            errors.append(f"{where}: fate {e.get('fate')!r} не из {sorted(FATES)}")
        if e.get("src") not in SRCS:
            errors.append(f"{where}: src {e.get('src')!r} не из {sorted(SRCS)}")
        if "stage" in e and not stage_ok(e["stage"]):
            errors.append(f"{where}: stage {e['stage']!r} не целое 0..12")
        why = e.get("why")
        if "why" in e and (not isinstance(why, str) or not why.strip()):
            errors.append(f"{where}: why пуст")
        take = e.get("take")
        if "take" in e and (not isinstance(take, str) or not take.strip()):
            errors.append(f"{where}: take пуст")
        if e.get("fate") in ("keep", "donor") and "take" not in e:
            errors.append(f"{where}: у {e.get('fate')} нужен take")
        if "whole_file" in e:
            if not isinstance(e["whole_file"], bool):
                errors.append(f"{where}: whole_file должен быть true или false")
            elif e["whole_file"] and e.get("fate") not in ("rewrite", "donor"):
                errors.append(f"{where}: whole_file=true допустим только для rewrite или donor")
        if "edits" in e:
            check_edits(where, e["edits"], errors)
        if e.get("fate") == "delete":
            if "target" in e:
                errors.append(f"{where}: у delete не бывает target")
        else:
            t = e.get("target")
            if not isinstance(t, str) or not t:
                errors.append(f"{where}: нет target")
            else:
                tp = pathlib.PurePosixPath(t)
                if tp.is_absolute() or ".." in tp.parts:
                    errors.append(f"{where}: target {t!r} должен быть относительным и без ..")
                elif not (impl / t).is_file():
                    errors.append(f"{where}: target {t!r} не файл в docs/swarm/implementation/")
        if not isinstance(p, str) or not p:
            errors.append(f"{where}: путь пуст")
            continue
        pp = pathlib.PurePosixPath(p)
        if p.startswith("/") or pp.is_absolute() or ".." in pp.parts:
            errors.append(f"{where}: путь должен быть относительным и без ..")
            continue
        is_delete = e.get("fate") == "delete"
        removed_source = e.get("fate") in ("delete", "donor")
        t = root / p
        if p.endswith("/"):
            if not t.is_dir():
                if not removed_source:
                    errors.append(f"{where}: пути нет в дереве (устаревшая запись)")
            elif is_delete:
                errors.append(f"{where}: у delete путь — файл, каталог не допускается")
            elif not any(t.rglob("*.rs")):
                errors.append(f"{where}: каталог без файлов .rs")
        elif not t.exists():
            if not removed_source:
                errors.append(f"{where}: пути нет в дереве (устаревшая запись)")
        elif not t.is_file():
            errors.append(f"{where}: каталог пишется с '/' на конце, файл — без")
        elif t.suffix != ".rs":
            errors.append(f"{where}: не файл .rs")


def check_edits(where, edits, errors):
    if not isinstance(edits, list) or not edits:
        errors.append(f"{where}: edits должен быть непустым списком таблиц")
        return
    for x in edits:
        if not isinstance(x, dict):
            errors.append(f"{where}: элемент edits не таблица")
            continue
        if not EDIT_KEYS <= set(x) or set(x) - EDIT_KEYS - EDIT_OPTIONAL_KEYS:
            errors.append(f"{where}: в edits обязательны stage и what; допустимы также refs и symbols; есть {sorted(x)}")
            continue
        if not stage_ok(x["stage"]):
            errors.append(f"{where}: edits.stage {x['stage']!r} не целое 0..12")
        if not isinstance(x["what"], str) or not x["what"].strip():
            errors.append(f"{where}: edits.what пуст")
        for key in ("refs", "symbols"):
            if key not in x:
                continue
            values = x[key]
            if not isinstance(values, list) or not values or any(not isinstance(v, str) or not v.strip() for v in values):
                errors.append(f"{where}: edits.{key} должен быть непустым списком непустых строк")
                continue
            if len(values) != len(set(values)):
                errors.append(f"{where}: повторы в edits.{key}")
            if key == "refs":
                for ref in values:
                    m = REF_RE.fullmatch(ref)
                    if not m or (m.group(3) and int(m.group(3)) < int(m.group(2))):
                        errors.append(f"{where}: edits.refs {ref!r} должен быть путь/файл.rs:строка[-конец]")
                    elif pathlib.PurePosixPath(m.group(1)).is_absolute() or ".." in pathlib.PurePosixPath(m.group(1)).parts:
                        errors.append(f"{where}: edits.refs {ref!r} должен быть относительным путём без ..")
            else:
                for symbol in values:
                    if not SYMBOL_RE.fullmatch(symbol):
                        errors.append(f"{where}: edits.symbols {symbol!r} должен быть Rust-символом или путём имён")


def backlog_stages(path):
    """Read completion checkboxes and explicit permission for parallel stage work."""
    stages, parallel, cur = {}, set(), None
    for line in path.read_text(encoding="utf-8").splitlines():
        m = STAGE_RE.match(line)
        if m:
            cur = int(m.group(1))
            stages.setdefault(cur, [])
            continue
        if SECTION_RE.match(line):
            cur = None
            continue
        if line == "Open alongside earlier stages." and cur is not None:
            parallel.add(cur)
        m = BOX_RE.match(line)
        if m and cur is not None:
            stages[cur].append(m.group(1) in "xX")
    done = {s for s, marks in stages.items() if marks and all(marks)}
    return done, {stage for stage in parallel if stages[stage]} - done


def edit_covers(edit, source, ref):
    """An edit covers an edge only through its declared source location or symbol."""
    for raw in edit.get("refs", []):
        m = REF_RE.fullmatch(raw)
        if not m or m.group(1) != source:
            continue
        first, last = int(m.group(2)), int(m.group(3) or m.group(2))
        if first <= ref["line"] <= last:
            return True
    symbols = {s.removeprefix("r#") for s in edit.get("symbols", [])}
    ref_symbol = ref.get("symbol", "").removeprefix("r#")
    if ref_symbol in symbols:
        return True
    tail = ref_symbol.rsplit("::", 1)[-1]
    return bool(tail and tail in symbols)


def main():
    mode, n = stage_args()
    if mode == "bad":
        print("использование: codemap.py [--stage N | --open-stage N], где N — целое от 0 до 12", file=sys.stderr)
        return 2
    try:
        data = tomllib.loads((docs / "code-map.toml").read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as ex:
        print("ОШИБКА: code-map.toml не разбирается:", ex)
        print("манифест: провал (1 ошибок)")
        return 1
    entries = data.get("entry")
    if not entries:
        print("ОШИБКА: в code-map.toml нет ни одной [[entry]]")
        print("манифест: провал (1 ошибок)")
        return 1
    errors = []
    check_entries(entries, errors)

    def owner(rel):
        best = None
        for e in entries:
            p = e.get("path", "")
            if rel == p or (p.endswith("/") and rel.startswith(p)):
                if best is None or len(p) > len(best["path"]):
                    best = e
        return best

    files = sorted(rel_of(f) for d in SCAN if (root / d).is_dir() for f in (root / d).rglob("*.rs")
                   if f.relative_to(root).parts[:1] != ("target",))
    by_fate, uncovered, owned = Counter(), [], {}
    for rel in files:
        e = owner(rel)
        if e is None:
            uncovered.append(rel)
        else:
            by_fate[e["fate"]] += 1
            owned[rel] = e
    errors += [f"файл не покрыт манифестом: {r}" for r in uncovered]

    done, parallel = backlog_stages(docs / "backlog.md")
    next_open = next((stage for stage in range(13) if stage not in done), None)
    open_stages = parallel | ({next_open} if next_open is not None else set())
    if mode == "open-stage" and n not in open_stages:
        errors.append(f"--open-stage {n}: следующий незакрытый этап — {next_open if next_open is not None else 'нет'}")
    checked_stages = done | open_stages
    if mode in ("stage", "open-stage") and n is not None:
        checked_stages.add(n)
    for rel, e in owned.items():
        if e["fate"] in ("delete", "donor") and e["stage"] in done:
            errors.append(f"{rel}: этап {e['stage']} закрыт в backlog.md, а файл ({e['fate']}) ещё в дереве")

    # Рёбра проверяются только для закрытых этапов, открытого этапа и явного preview.
    roots, extern = module_roots()
    refs = build_refs(files, roots, extern)
    for a in sorted(refs):
        ea = owned.get(a)
        if ea is None:
            continue
        for b, locs in sorted(refs[a].items()):
            eb = owned.get(b)
            if eb is None or eb["fate"] not in ("delete", "donor"):
                continue
            sb = eb["stage"]
            if sb not in checked_stages:
                continue
            source_removed = ea["fate"] == "delete" and ea["stage"] <= sb
            whole_replacement = (ea.get("whole_file") is True and ea["fate"] in ("rewrite", "donor")
                                 and ea["stage"] <= sb and isinstance(ea.get("target"), str))
            if source_removed or whole_replacement:
                continue
            uncovered = []
            for ref in locs:
                covered = any(isinstance(ed, dict) and stage_ok(ed.get("stage")) and ed["stage"] <= sb
                              and edit_covers(ed, a, ref) for ed in ea.get("edits", []))
                if not covered:
                    uncovered.append(ref)
            for ref in sorted(uncovered, key=lambda x: (x["line"], x["kind"], x.get("symbol", ""))):
                errors.append(f"{a}:{ref['line']}: ссылается на {b} ({eb['fate']}, этап {sb}) "
                              f"[{ref['kind']}: {ref.get('symbol', '?')}]; для закрытия ребра добавьте в edits "
                              f"stage <= {sb} с refs=['{a}:{ref['line']}'] или symbols=[...], "
                              f"либо отметьте whole_file=true для полной замены {ea['path']} с target")

    inferred = sum(1 for e in entries if e.get("src") == "inferred")
    print(f"записей {len(entries)}, файлов .rs {len(files)}; по файлам: "
          + ", ".join(f"{k} {by_fate[k]}" for k in sorted(by_fate))
          + f"; записей src = inferred: {inferred}; закрытые этапы: {sorted(done) or 'нет'}; "
          + f"open stages: {sorted(open_stages)}; проверяются: {sorted(checked_stages)}")
    for m in errors:
        print("ОШИБКА:", m)
    if mode in ("stage", "open-stage") and n is not None:
        for e in sorted((e for e in entries if e.get("stage") == n), key=lambda x: x.get("path", "")):
            print(f"{e['fate']:7} {e['path']}")
        for e in entries:
            for ed in e.get("edits", []):
                if isinstance(ed, dict) and ed.get("stage") == n:
                    print(f"edits   {e['path']}: {ed.get('what')}")
    print("манифест:", "провал" if errors else "ok", f"({len(errors)} ошибок)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())

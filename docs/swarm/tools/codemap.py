"""Проверка манифеста судьбы старого кода docs/swarm/code-map.toml.

Запуск из корня репозитория: python3 -I docs/swarm/tools/codemap.py
С --stage N (N — целое 0..12) печатает записи манифеста со stage N (любой fate) и правки edits со stage N.
Без N или с неверным N — usage, код 2.

Код 1, если (подробно в README, раздел про codemap):
- запись битая: неизвестный ключ, нет обязательного поля, fate или src не из списка, stage не 0..12, пустой why или take;
- путь записи абсолютный, содержит .., повторяется или не существует; исключение: fate delete с отсутствующим путём
  значит, что удаление выполнено, запись остаётся в манифесте;
- target (кроме delete) не файл внутри docs/swarm/implementation/ (абсолютный путь и .. отвергаются);
- delete у каталога (путь с '/' на конце): удаляется только файл;
- edits — непустой список таблиц { stage = 0..12, what = непустая строка };
- файл .rs в crates/, plugins/, apps/, build/ не покрыт ни одной записью;
- ребро зависимости: файл A ссылается на файл B (use, полный путь в коде, mod, #[path], pub use), B с fate delete или donor
  на этапе N, и у A нет изменения на этапе не позже N (fate delete, donor или rewrite с stage <= N, или правка edits с stage <= N);
- этап закрыт в backlog.md (все пункты отмечены), а файл с fate delete или donor этого этапа ещё в дереве.

Граница проверки: рёбра через glob-импорт (use x::*) и строковые пути не учитываются; макросы не разбираются.
"""
import bisect, pathlib, re, sys, tomllib
from collections import Counter, defaultdict, deque

root = pathlib.Path.cwd()
docs = root / "docs" / "swarm"
impl = docs / "implementation"
FATES = {"keep", "donor", "rewrite", "delete"}
SRCS = {"reuse-map", "migration", "inventory", "checked", "inferred"}
KEYS = {"path", "fate", "stage", "why", "take", "target", "src", "edits"}
EDIT_KEYS = {"stage", "what"}
SCAN = ("crates", "plugins", "apps", "build")
STAGE_RE = re.compile(r"^#{2,3}\s+Этап\s+([0-9]+)\s*(?:\.|—|:|$)")
SECTION_RE = re.compile(r"^##\s")
BOX_RE = re.compile(r"^\s*[-*]\s+\[([ xX])\](?:\s|$)")


def stage_arg():
    """None, если --stage не задан; целое 0..12; 'bad' при пропущенном или неверном аргументе."""
    if "--stage" not in sys.argv:
        return None
    i = sys.argv.index("--stage")
    raw = sys.argv[i + 1] if i + 1 < len(sys.argv) else ""
    if not re.fullmatch(r"[0-9]+", raw) or not 0 <= int(raw) <= 12:
        return "bad"
    return int(raw)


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
    """{файл: {файл-цель: [(строка, вид)]}} для ссылок use, полный путь в коде, mod, #[path], pub use."""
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
        defs = {x[1] for x in DEF_RE.findall(t2)} - {"fn", "mut"}
        info[f] = {
            "uses": uses,
            "defs": defs,
            "paths": [(mm.group(1), line_of(mm.start())) for mm in PATH_RE.finditer(t2)],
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

    def item_files(mt, name, depth, seen):
        if depth > 12 or (mt, name) in seen:
            return set()
        seen = seen | {(mt, name)}
        f = mod_file.get(mt)
        if f is None:
            return set()
        c = child(mt, name)
        if c is not None:
            return {mod_file[c]}
        if name in info[f]["defs"]:
            return {f}
        for u in pub_uses(mt):
            if not u["glob"] and u["alias"] == name:
                r = resolve_segs(u["segs"], mt, depth + 1, seen)
                if r:
                    return r
        for u in pub_uses(mt):
            if u["glob"]:
                T, i = walk(u["segs"], mt)
                if T is not None and i == len(u["segs"]):
                    r = item_files(T, name, depth + 1, seen)
                    if r:
                        return r
        return set()

    def resolve_segs(segs, scope, depth=0, seen=frozenset()):
        if depth > 12 or not segs:
            return set()
        T, i = walk(segs, scope)
        if T is None:
            return set()
        if i == len(segs):
            return {mod_file[T]} if T in mod_file else set()
        return item_files(T, segs[i], depth, seen)

    refs = {}
    for f in all_files:
        out = defaultdict(list)
        mt = primary.get(f)
        if mt is not None:
            fi = info[f]
            aliases = {}
            for u in fi["uses"]:
                if u["glob"]:
                    continue
                if u["alias"]:
                    aliases.setdefault(u["alias"], u["segs"])
                for g in resolve_segs(u["segs"], mt):
                    if g != f:
                        out[g].append((u["line"], "use"))
            for p, line in fi["paths"]:
                segs = p.split("::")
                if segs[0] in aliases and segs[0] not in ("crate", "self", "super"):
                    segs = aliases[segs[0]] + segs[1:]
                if segs[0] in fi["defs"]:
                    continue
                for g in resolve_segs(segs, mt):
                    if g != f:
                        out[g].append((line, "path"))
            for ct, line in mods_of.get(f, []):
                if mod_file.get(ct) and mod_file[ct] != f:
                    out[mod_file[ct]].append((line, "mod"))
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
        t = root / p
        if p.endswith("/"):
            if not t.is_dir():
                if not is_delete:
                    errors.append(f"{where}: пути нет в дереве (устаревшая запись)")
            elif is_delete:
                errors.append(f"{where}: у delete путь — файл, каталог не допускается")
            elif not any(t.rglob("*.rs")):
                errors.append(f"{where}: каталог без файлов .rs")
        elif not t.exists():
            if not is_delete:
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
        if set(x) != EDIT_KEYS:
            errors.append(f"{where}: в edits нужны ровно поля stage и what, есть {sorted(x)}")
            continue
        if not stage_ok(x["stage"]):
            errors.append(f"{where}: edits.stage {x['stage']!r} не целое 0..12")
        if not isinstance(x["what"], str) or not x["what"].strip():
            errors.append(f"{where}: edits.what пуст")


def done_stages(path):
    """Этап закрыт, если у него есть пункты и все отмечены [x].

    Пункты относятся к последнему заголовку этапа; заголовок '## ...' не из списка этапов прерывает этап.
    """
    stages, cur = {}, None
    for line in path.read_text(encoding="utf-8").splitlines():
        m = STAGE_RE.match(line)
        if m:
            cur = int(m.group(1))
            stages.setdefault(cur, [])
            continue
        if SECTION_RE.match(line):
            cur = None
            continue
        m = BOX_RE.match(line)
        if m and cur is not None:
            stages[cur].append(m.group(1) in "xX")
    return {s for s, marks in stages.items() if marks and all(marks)}


def main():
    n = stage_arg()
    if n == "bad":
        print("использование: codemap.py [--stage N], где N — целое от 0 до 12", file=sys.stderr)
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

    done = done_stages(docs / "backlog.md")
    for rel, e in owned.items():
        if e["fate"] in ("delete", "donor") and e["stage"] in done:
            errors.append(f"{rel}: этап {e['stage']} закрыт в backlog.md, а файл ({e['fate']}) ещё в дереве")

    # ребро: A ссылается на B, B с fate delete или donor на этапе N, а у A нет изменения на этапе не позже N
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
            changed = (ea["fate"] in ("delete", "donor", "rewrite") and ea["stage"] <= sb) or \
                any(ed["stage"] <= sb for ed in ea.get("edits", []) if isinstance(ed, dict) and "stage" in ed)
            if not changed:
                line, kind = min(locs)
                errors.append(f"{a}:{line}: ссылается на {b} ({eb['fate']}, этап {sb}) [{kind}]; "
                              f"у записи {ea['path']} нет правки на этапе не позже {sb} "
                              f"(fate delete/donor/rewrite или edits)")

    inferred = sum(1 for e in entries if e.get("src") == "inferred")
    print(f"записей {len(entries)}, файлов .rs {len(files)}; по файлам: "
          + ", ".join(f"{k} {by_fate[k]}" for k in sorted(by_fate))
          + f"; записей src = inferred: {inferred}; закрытые этапы: {sorted(done) or 'нет'}")
    for m in errors:
        print("ОШИБКА:", m)
    if n is not None:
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

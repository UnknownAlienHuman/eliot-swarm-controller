"""Проверка манифеста судьбы старого кода docs/swarm/code-map.toml.

Запуск из корня репозитория: python3 -I docs/swarm/tools/codemap.py
С --stage N (N — целое 0..12) печатает файлы этапа N с fate delete, donor и rewrite
(полный список того, что этап меняет). Без N или с неверным N — usage, код 2.
Код 1, если:
- запись битая (поле, fate, stage, why, take, target, src);
- путь записи не относительный, содержит .., не существует или повторяется;
- файл .rs в crates/, plugins/, apps/, build/ не покрыт ни одной записью;
- все пункты этапа в backlog.md отмечены, а файл с fate delete или donor этого этапа ещё в дереве.
Печатает сводку по судьбам и число записей src = inferred (их проверяют при взятии этапа).
"""
import pathlib, re, sys, tomllib
from collections import Counter

root = pathlib.Path.cwd()
docs = root / "docs" / "swarm"
impl = docs / "implementation"
FATES = {"keep", "donor", "rewrite", "delete"}
SRCS = {"reuse-map", "migration", "inventory", "checked", "inferred"}
SCAN = ("crates", "plugins", "apps", "build")
STAGE_RE = re.compile(r"^##\s+Этап\s+([0-9]+)\s*(?:\.|—|:|$)")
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

def main():
    n = stage_arg()
    if n == "bad":
        print("использование: codemap.py [--stage N], где N — целое от 0 до 12", file=sys.stderr)
        return 2
    entries = tomllib.loads((docs / "code-map.toml").read_text(encoding="utf-8"))["entry"]
    errors, seen = [], set()
    for e in entries:
        p = e.get("path", "")
        where = f"запись {p or '?'}"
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
        st = e.get("stage")
        if isinstance(st, bool) or not isinstance(st, int) or not 0 <= st <= 12:
            errors.append(f"{where}: stage {st!r} не целое 0..12")
        why = e.get("why")
        if "why" in e and (not isinstance(why, str) or not why.strip()):
            errors.append(f"{where}: why пуст")
        take = e.get("take")
        if "take" in e and (not isinstance(take, str) or not take.strip()):
            errors.append(f"{where}: take пуст")
        if e.get("fate") in ("keep", "donor") and "take" not in e:
            errors.append(f"{where}: у {e.get('fate')} нужен take")
        if e.get("fate") == "delete":
            if "target" in e:
                errors.append(f"{where}: у delete не бывает target")
        else:
            t = e.get("target")
            if not t or not (impl / t).is_file():
                errors.append(f"{where}: target {t!r} не файл в docs/swarm/implementation/")
        if not isinstance(p, str) or not p:
            errors.append(f"{where}: путь пуст")
            continue
        pp = pathlib.PurePosixPath(p)
        if p.startswith("/") or pp.is_absolute() or ".." in pp.parts:
            errors.append(f"{where}: путь должен быть относительным и без ..")
            continue
        t = root / p
        if p.endswith("/"):
            if not t.is_dir():
                errors.append(f"{where}: пути нет в дереве (устаревшая запись)")
            elif not any(t.rglob("*.rs")):
                errors.append(f"{where}: каталог без файлов .rs")
        elif not t.exists():
            errors.append(f"{where}: пути нет в дереве (устаревшая запись)")
        elif not t.is_file():
            errors.append(f"{where}: каталог пишется с '/' на конце, файл — без")
        elif t.suffix != ".rs":
            errors.append(f"{where}: не файл .rs")

    def owner(rel):
        best = None
        for e in entries:
            p = e["path"]
            if rel == p or (p.endswith("/") and rel.startswith(p)):
                if best is None or len(p) > len(best["path"]):
                    best = e
        return best

    def skipped(rel_path):
        # пропускаем только каталог target в корне репозитория
        return rel_path.parts[:1] == ("target",)

    files = sorted(str(f.relative_to(root)).replace("\\", "/")
                   for d in SCAN if (root / d).is_dir() for f in (root / d).rglob("*.rs")
                   if not skipped(f.relative_to(root)))
    by_fate, uncovered = Counter(), []
    owned = {}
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

    inferred = sum(1 for e in entries if e.get("src") == "inferred")
    print(f"записей {len(entries)}, файлов .rs {len(files)}; по файлам: "
          + ", ".join(f"{k} {by_fate[k]}" for k in sorted(by_fate))
          + f"; записей src = inferred: {inferred}; закрытые этапы: {sorted(done) or 'нет'}")
    for m in errors:
        print("ОШИБКА:", m)
    if n is not None:
        for rel, e in sorted(owned.items()):
            if e["stage"] == n and e["fate"] in ("delete", "donor", "rewrite"):
                print(f"{e['fate']:7} {rel}")
    print("манифест:", "провал" if errors else "ok", f"({len(errors)} ошибок)")
    return 1 if errors else 0

def done_stages(path):
    """Этап закрыт, если у него есть пункты и все отмечены [x]."""
    stages, cur = {}, None
    for line in path.read_text(encoding="utf-8").splitlines():
        m = STAGE_RE.match(line)
        if m:
            cur = int(m.group(1))
            stages[cur] = []
            continue
        m = BOX_RE.match(line)
        if m and cur is not None:
            stages[cur].append(m.group(1) in "xX")
    return {s for s, marks in stages.items() if marks and all(marks)}

if __name__ == "__main__":
    sys.exit(main())

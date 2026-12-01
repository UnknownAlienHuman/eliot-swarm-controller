"""Проверка манифеста судьбы старого кода docs/swarm/code-map.toml.

Запуск из корня репозитория: python3 -I docs/swarm/tools/codemap.py
С --stage N печатает файлы с fate delete и donor этапа N (полный список «Удаляется» этапа).
Код 1, если:
- запись битая (поле, fate, stage, target, take);
- путь записи не существует (устаревшая запись) или повторяется;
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

def main():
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
        if not isinstance(st, int) or not 0 <= st <= 12:
            errors.append(f"{where}: stage {st!r} не 0..12")
        if e.get("fate") == "delete":
            if "target" in e:
                errors.append(f"{where}: у delete не бывает target")
        else:
            t = e.get("target")
            if not t or not (impl / t).is_file():
                errors.append(f"{where}: target {t!r} не файл в docs/swarm/implementation/")
        if e.get("fate") in ("keep", "donor") and not e.get("take"):
            errors.append(f"{where}: у {e.get('fate')} нужен take")
        if p and not (root / p).exists():
            errors.append(f"{where}: пути нет в дереве (устаревшая запись)")
        if p.endswith("/") != (root / p).is_dir() and (root / p).exists():
            errors.append(f"{where}: каталог пишется с '/' на конце, файл — без")

    def owner(rel):
        best = None
        for e in entries:
            p = e["path"]
            if rel == p or (p.endswith("/") and rel.startswith(p)):
                if best is None or len(p) > len(best["path"]):
                    best = e
        return best

    files = sorted(str(f.relative_to(root)).replace("\\", "/")
                   for d in SCAN if (root / d).is_dir() for f in (root / d).rglob("*.rs")
                   if "target" not in f.relative_to(root).parts)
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
    if "--stage" in sys.argv:
        n = int(sys.argv[sys.argv.index("--stage") + 1])
        for rel, e in sorted(owned.items()):
            if e["stage"] == n and e["fate"] in ("delete", "donor"):
                print(f"{e['fate']:6} {rel}")
    print("манифест:", "провал" if errors else "ok", f"({len(errors)} ошибок)")
    return 1 if errors else 0

def done_stages(path):
    """Этап закрыт, если у него есть пункты и все отмечены [x]."""
    stages, cur = {}, None
    for line in path.read_text(encoding="utf-8").splitlines():
        m = re.match(r"## Этап (\d+)\.", line)
        if m:
            cur = int(m.group(1))
            stages[cur] = []
        elif cur is not None and re.match(r"- \[[ xX]\] ", line):
            stages[cur].append(line[3] in "xX")
    return {s for s, marks in stages.items() if marks and all(marks)}

if __name__ == "__main__":
    sys.exit(main())

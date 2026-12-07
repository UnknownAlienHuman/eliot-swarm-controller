"""Храповик архитектуры: deps.py, scc.py, check.py, codemap.py, target_docs.py, store_owners.py.

Запуск из корня репозитория: python3 -I docs/swarm/tools/ratchet.py
Код 1 — стало хуже (новое запрещённое ребро, цикл больше порога, проблема в автоматах,
файл без судьбы, незакрытое ребро открытого этапа, старая ссылка в целевых документах
или порог слабее, чем в базовой ветке PR).
"""
import json, pathlib, re, subprocess, sys, tomllib
import os

# Вывод в UTF-8 независимо от локали: `-I` отключает PYTHONUTF8, а cp1251/cp1252 в Windows
# не кодирует этот текст (в канале падает UnicodeEncodeError).
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="backslashreplace")

here = pathlib.Path(__file__).resolve().parent
root = pathlib.Path.cwd()
cfg = tomllib.loads((here / "ratchet.toml").read_text(encoding="utf-8"))
fail, better = [], []

def run(script, *args):
    p = subprocess.run([sys.executable, "-I", "-X", "utf8", str(here / script), *args],
                       capture_output=True, text=True, encoding="utf-8", cwd=root)
    print(f"$ {script} {' '.join(args)}\n{p.stdout.rstrip()}")
    if p.stderr.strip():
        print(p.stderr.rstrip())
    return p


def baseline_config():
    """Load ratchet.toml from the PR base (or local main) without relying on a worktree."""
    branch = os.environ.get("SWARM_RATCHET_BASE_REF") or os.environ.get("GITHUB_BASE_REF") or "main"
    valid = subprocess.run(["git", "check-ref-format", "--branch", branch],
                           capture_output=True, text=True, encoding="utf-8", cwd=root)
    if valid.returncode != 0:
        fail.append(f"неверная базовая ветка для ratchet: {branch!r}")
        return None, branch
    candidates = [f"refs/remotes/origin/{branch}", f"refs/heads/{branch}", branch]
    ref = None
    for candidate in candidates:
        p = subprocess.run(["git", "rev-parse", "--verify", "--quiet", f"{candidate}^{{commit}}"],
                           capture_output=True, text=True, encoding="utf-8", cwd=root)
        if p.returncode == 0:
            ref = candidate
            break
    if ref is None:
        fail.append(f"не найдена базовая git-ссылка для ratchet ({branch}); нужен полный checkout истории")
        return None, branch
    p = subprocess.run(["git", "show", f"{ref}:docs/swarm/tools/ratchet.toml"],
                       capture_output=True, text=True, encoding="utf-8", cwd=root)
    if p.returncode != 0:
        fail.append(f"не удалось прочитать ratchet.toml из базовой ветки {branch}")
        return None, ref
    try:
        return tomllib.loads(p.stdout), ref
    except tomllib.TOMLDecodeError as ex:
        fail.append(f"ratchet.toml в базовой ветке {branch} не разбирается: {ex}")
        return None, ref


def compare_thresholds(current, baseline, ref):
    """Thresholds may tighten in a PR; none may become more permissive than base."""
    new_writer_limit = current.get("store_owners", {}).get("max_legacy_writer_pairs")
    if (not isinstance(new_writer_limit, int) or isinstance(new_writer_limit, bool)
            or new_writer_limit < 0):
        fail.append("store_owners.max_legacy_writer_pairs must be a nonnegative integer")
    if baseline is None:
        return
    print(f"база порогов: {ref}")
    old_allowed = baseline.get("allowed_violations", [])
    new_allowed = current.get("allowed_violations", [])
    if not isinstance(old_allowed, list) or not isinstance(new_allowed, list) or \
            any(not isinstance(x, str) for x in old_allowed + new_allowed):
        fail.append("allowed_violations должен быть списком строк")
    else:
        weakened = sorted(set(new_allowed) - set(old_allowed))
        if weakened:
            fail.append("ratchet.toml ослабляет allowed_violations относительно базы: " + "; ".join(weakened))
        if len(new_allowed) != len(set(new_allowed)):
            fail.append("allowed_violations содержит повторы")
        improved = sorted(set(old_allowed) - set(new_allowed))
        better.extend(f"запрещённое ребро снято относительно базы: {edge}" for edge in improved)

    old_cycles = baseline.get("max_cycle", {})
    new_cycles = current.get("max_cycle", {})
    if not isinstance(old_cycles, dict) or not isinstance(new_cycles, dict):
        fail.append("max_cycle должен быть таблицей")
        old_cycles, new_cycles = {}, {}
    for src, limit in old_cycles.items():
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 0:
            fail.append(f"max_cycle порог в базе неверен: {src!r} = {limit!r}")
    for src, limit in new_cycles.items():
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 0:
            fail.append(f"max_cycle порог неверен: {src!r} = {limit!r}")
    for src, old_limit in old_cycles.items():
        new_limit = new_cycles.get(src)
        if not isinstance(new_limit, int) or isinstance(new_limit, bool):
            fail.append(f"max_cycle порог {src!r} удалён или неверен")
        elif isinstance(old_limit, int) and new_limit > old_limit:
            fail.append(f"ratchet.toml ослабляет max_cycle для {src}: {new_limit} > база {old_limit}")
    for src, new_limit in new_cycles.items():
        if src not in old_cycles:
            better.append(f"добавлен порог max_cycle для {src}: {new_limit}")
        elif isinstance(old_cycles[src], int) and isinstance(new_limit, int) and new_limit < old_cycles[src]:
            better.append(f"max_cycle для {src} снижен относительно базы: {old_cycles[src]} → {new_limit}")

    old_writer_limit = baseline.get("store_owners", {}).get("max_legacy_writer_pairs")
    if isinstance(old_writer_limit, int) and not isinstance(old_writer_limit, bool):
        if not isinstance(new_writer_limit, int) or new_writer_limit > old_writer_limit:
            fail.append("ratchet.toml weakens the Store legacy-writer threshold")
        elif new_writer_limit < old_writer_limit:
            better.append(f"Store legacy-writer threshold: {old_writer_limit} → {new_writer_limit}")
    elif isinstance(new_writer_limit, int):
        better.append(f"Store legacy-writer threshold added: {new_writer_limit}")

    old_spec = baseline.get("automata", {}).get("spec")
    new_spec = current.get("automata", {}).get("spec")
    if old_spec != new_spec:
        fail.append(f"ratchet.toml меняет проверяемую спецификацию автоматов: {old_spec!r} → {new_spec!r}")


def codemap_paths(data, label):
    """{path: fate} from a parsed code-map, or None with a recorded failure."""
    entries = data.get("entry")
    if not isinstance(entries, list):
        fail.append(f"{label} не содержит [[entry]]")
        return None
    result = {}
    for entry in entries:
        if isinstance(entry, dict) and isinstance(entry.get("path"), str):
            result[entry["path"]] = entry.get("fate")
    return result


def check_removed_codemap_entries(ref):
    """Entries present at base but missing now must name a path that is gone.

    delete/donor entries must stay even after their files are removed.
    """
    p = subprocess.run(["git", "show", f"{ref}:docs/swarm/code-map.toml"],
                       capture_output=True, text=True, encoding="utf-8", cwd=root)
    if p.returncode != 0:
        fail.append(f"не удалось прочитать code-map.toml из базовой ветки {ref}")
        return
    try:
        base = codemap_paths(tomllib.loads(p.stdout), f"code-map.toml в базовой ветке {ref}")
    except tomllib.TOMLDecodeError as ex:
        fail.append(f"code-map.toml в базовой ветке {ref} не разбирается: {ex}")
        return
    if base is None:
        return
    try:
        current = codemap_paths(
            tomllib.loads((root / "docs" / "swarm" / "code-map.toml").read_text(encoding="utf-8")),
            "code-map.toml")
    except (OSError, tomllib.TOMLDecodeError):
        return  # codemap.py already reports an unreadable manifest
    if current is None:
        return
    for path in sorted(set(base) - set(current)):
        fate = base[path]
        if fate in ("delete", "donor"):
            fail.append(f"запись code-map.toml удалена, а {fate} обязан оставаться: {path}")
        elif (root / path).exists():
            fail.append(f"запись code-map.toml удалена, а путь остался в дереве: {path}")


def cycle_members(config, label):
    """Validate the stored SCC partition; a missing table is not an empty graph."""
    raw = config.get("cycle_members")
    if not isinstance(raw, dict):
        fail.append(f"{label}: cycle_members должен быть таблицей")
        return {}
    expected = set(config.get("max_cycle", {}))
    if set(raw) != expected:
        fail.append(f"{label}: cycle_members должен покрывать те же src-dir, что max_cycle")
    result = {}
    for src, components in raw.items():
        if not isinstance(components, list):
            fail.append(f"{label}: неверный список SCC для {src}")
            continue
        checked, seen = [], set()
        for component in components:
            if not isinstance(component, list) or len(component) < 2 or any(
                    not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name)
                    for name in component):
                fail.append(f"{label}: SCC {src} должна содержать минимум два имени модулей")
                continue
            if component != sorted(set(component)) or seen.intersection(component):
                fail.append(f"{label}: повтор/неотсортированные участники SCC {src}")
                continue
            seen.update(component)
            checked.append(component)
        if checked != sorted(checked):
            fail.append(f"{label}: список SCC {src} должен быть отсортирован")
        result[src] = checked
    return result


def read_cycles(src, revision=None):
    args = [src, "--json"]
    if revision is not None:
        args += ["--revision", revision]
    p = run("scc.py", *args)
    if p.returncode != 0:
        fail.append(f"scc.py не дал результата для {src} ({revision or 'worktree'})")
        return None
    try:
        result = json.loads(p.stdout)
        cycles = result["cycles"]
        if not isinstance(cycles, list) or result["max_cycle"] != max(map(len, cycles), default=0):
            raise ValueError("inconsistent cycle summary")
        return result
    except (ValueError, KeyError, TypeError) as error:
        fail.append(f"scc.py: неверный результат для {src}: {error}")
        return None


base_cfg, base_ref = baseline_config()
compare_thresholds(cfg, base_cfg, base_ref)
current_members = cycle_members(cfg, "ratchet.toml")
base_members = {}
if base_cfg is not None and "cycle_members" in base_cfg:
    base_members = cycle_members(base_cfg, f"база {base_ref}")
elif base_cfg is not None:
    # The first membership baseline is checked against actual base source,
    # not accepted from an editable table in the same PR.
    print("начальная проверка состава SCC по исходникам базовой ветки")
    for src in base_cfg.get("max_cycle", {}):
        result = read_cycles(src, base_ref)
        if result is not None:
            base_members[src] = result["cycles"]
for src, components in current_members.items():
    old = [set(component) for component in base_members.get(src, [])]
    for component in components:
        if not any(set(component) <= allowed for allowed in old):
            fail.append(f"новый/расширенный состав SCC относительно базы: {src}: {', '.join(component)}")

# 1. Рёбра крейтов
dependency_check = run("deps.py", ".")
out = dependency_check.stdout
dependency_summary = re.search(r"крейтов (\d+), запрещённых рёбер (\d+)", out)
if not dependency_summary or dependency_check.returncode not in (0, 1):
    fail.append("deps.py не дал корректного результата")
found = {l for l in out.splitlines() if l.startswith("запрещено:")}
if dependency_summary and (int(dependency_summary.group(2)) != len(found)
                           or dependency_check.returncode != int(bool(found))):
    fail.append("deps.py: статус и число запрещённых рёбер не согласованы")
allowed = set(cfg["allowed_violations"])
fail += [f"новое запрещённое ребро: {l}" for l in sorted(found - allowed)]
fail += [f"ребро убрано, удалите из allowed_violations: {l}" for l in sorted(allowed - found)]

# 2. Циклы модулей
for src, limit in cfg["max_cycle"].items():
    result = read_cycles(src)
    if result is None:
        continue
    n = result["max_cycle"]
    if n > limit:
        fail.append(f"цикл модулей в {src}: {n} > порога {limit}")
    elif n < limit:
        fail.append(f"цикл модулей в {src}: {n} < порога {limit}, уменьшите max_cycle")
    if result["cycles"] != current_members.get(src):
        fail.append(f"cycle_members для {src} не равен наблюдаемому составу SCC; удалите устаревшие исключения или исправьте новый цикл")

# 3. Автоматы
p = run("check.py", cfg["automata"]["spec"], "--reducer")
if p.returncode != 0:
    fail.append("check.py нашёл проблемы в автоматах")

# 4. Целевая спецификация не содержит ссылок на исходники текущей системы
p = run("target_docs.py")
if p.returncode != 0:
    fail.append("target_docs.py нашёл пути или символы текущего кода в целевых документах")

# 5. Судьба старого кода
p = run("codemap.py")
if p.returncode != 0:
    fail.append("codemap.py нашёл проблемы в code-map.toml")
# Явная запись, бывшая в базе и пропавшая сейчас, — ошибка, если только её путь
# не исчез из дерева (delete/donor обязаны оставаться даже после удаления файла:
# пропавшая запись иначе молча унаследовала бы судьбу каталога).
if base_cfg is not None:
    check_removed_codemap_entries(base_ref)

if base_cfg is not None:
    p = run("store_owners.py", "--base", base_ref)
    if p.returncode != 0:
        fail.append("Store ownership check failed")
    match = re.search(r"legacy writer pairs: (\d+)", p.stdout)
    limit = cfg.get("store_owners", {}).get("max_legacy_writer_pairs")
    if match is None:
        fail.append("Store ownership check did not report a legacy-writer count")
    elif isinstance(limit, int) and not isinstance(limit, bool):
        count = int(match.group(1))
        if count != limit:
            fail.append(f"Store legacy-writer threshold is stale: observed {count}, configured {limit}")

print()
for b in better:
    print("ЛУЧШЕ:", b)
for f in fail:
    print("ХУЖЕ:", f)
print("храповик:", "провал" if fail else "ok")
sys.exit(1 if fail else 0)

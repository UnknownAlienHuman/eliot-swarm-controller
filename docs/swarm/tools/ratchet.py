"""Храповик архитектуры: deps.py, scc.py, check.py, codemap.py и target_docs.py.

Запуск из корня репозитория: python3 -I docs/swarm/tools/ratchet.py
Код 1 — стало хуже (новое запрещённое ребро, цикл больше порога, проблема в автоматах,
файл без судьбы, незакрытое ребро открытого этапа, старая ссылка в целевых документах
или порог слабее, чем в базовой ветке PR).
"""
import pathlib, re, subprocess, sys, tomllib
import os

here = pathlib.Path(__file__).resolve().parent
root = pathlib.Path.cwd()
cfg = tomllib.loads((here / "ratchet.toml").read_text(encoding="utf-8"))
fail, better = [], []

def run(script, *args):
    p = subprocess.run([sys.executable, "-I", str(here / script), *args],
                       capture_output=True, text=True, cwd=root)
    print(f"$ {script} {' '.join(args)}\n{p.stdout.rstrip()}")
    if p.stderr.strip():
        print(p.stderr.rstrip())
    return p


def baseline_config():
    """Load ratchet.toml from the PR base (or local main) without relying on a worktree."""
    branch = os.environ.get("SWARM_RATCHET_BASE_REF") or os.environ.get("GITHUB_BASE_REF") or "main"
    valid = subprocess.run(["git", "check-ref-format", "--branch", branch],
                           capture_output=True, text=True, cwd=root)
    if valid.returncode != 0:
        fail.append(f"неверная базовая ветка для ratchet: {branch!r}")
        return None, branch
    candidates = [f"refs/remotes/origin/{branch}", f"refs/heads/{branch}", branch]
    ref = None
    for candidate in candidates:
        p = subprocess.run(["git", "rev-parse", "--verify", "--quiet", f"{candidate}^{{commit}}"],
                           capture_output=True, text=True, cwd=root)
        if p.returncode == 0:
            ref = candidate
            break
    if ref is None:
        fail.append(f"не найдена базовая git-ссылка для ratchet ({branch}); нужен полный checkout истории")
        return None, branch
    p = subprocess.run(["git", "show", f"{ref}:docs/swarm/tools/ratchet.toml"],
                       capture_output=True, text=True, cwd=root)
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

    old_min = baseline.get("codemap", {}).get("min_entries", 0)
    new_min = current.get("codemap", {}).get("min_entries", 0)
    if not isinstance(old_min, int) or isinstance(old_min, bool) or old_min < 0:
        fail.append("базовый codemap.min_entries должен быть неотрицательным целым")
    if not isinstance(new_min, int) or isinstance(new_min, bool) or new_min < 0:
        fail.append("codemap.min_entries должен быть целым")
    elif isinstance(old_min, int) and new_min < old_min:
        fail.append(f"ratchet.toml ослабляет codemap.min_entries: {new_min} < база {old_min}")
    elif isinstance(old_min, int) and new_min > old_min:
        better.append(f"codemap.min_entries повышен относительно базы: {old_min} → {new_min}")

    old_spec = baseline.get("automata", {}).get("spec")
    new_spec = current.get("automata", {}).get("spec")
    if old_spec != new_spec:
        fail.append(f"ratchet.toml меняет проверяемую спецификацию автоматов: {old_spec!r} → {new_spec!r}")


base_cfg, base_ref = baseline_config()
compare_thresholds(cfg, base_cfg, base_ref)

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
better += [f"ребро убрано, удалите из allowed_violations: {l}" for l in sorted(allowed - found)]

# 2. Циклы модулей
for src, limit in cfg["max_cycle"].items():
    p = run("scc.py", src)
    m = re.search(r"самый большой цикл (\d+)", p.stdout)
    if not m or p.returncode != 0:
        fail.append(f"scc.py не дал результата для {src}")
        continue
    n = int(m.group(1))
    if n > limit:
        fail.append(f"цикл модулей в {src}: {n} > порога {limit}")
    elif n < limit:
        better.append(f"цикл модулей в {src}: {n} < порога {limit}, уменьшите max_cycle")

# 3. Автоматы
p = run("check.py", cfg["automata"]["spec"])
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
# Записи не удаляются (исполненное delete остаётся в манифесте), поэтому их число только растёт:
# пропавшая явная запись иначе молча унаследовала бы судьбу каталога.
m = re.search(r"записей (\d+)", p.stdout)
need = cfg.get("codemap", {}).get("min_entries", 0)
if not m:
    fail.append("codemap.py не напечатал число записей")
elif int(m.group(1)) < need:
    fail.append(f"записей в code-map.toml {m.group(1)} < {need}: явную запись удалили")
elif int(m.group(1)) > need:
    better.append(f"записей в code-map.toml {m.group(1)} > {need}, поднимите codemap.min_entries")

print()
for b in better:
    print("ЛУЧШЕ:", b)
for f in fail:
    print("ХУЖЕ:", f)
print("храповик:", "провал" if fail else "ok")
sys.exit(1 if fail else 0)

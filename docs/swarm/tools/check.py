#!/usr/bin/env python3
"""Check the canonical state-machine tables in automata.md.

Usage: python3 -I docs/swarm/tools/check.py docs/swarm/implementation/automata.md
"""

from __future__ import annotations

import re
import sys
from collections import defaultdict, deque
from dataclasses import dataclass
from pathlib import Path


GROUPS = {
    "АГЕНТ": {"claimed", "running", "checking", "review", "queued"},
    "РАБОЧИЕ": {"claimed", "running", "checking", "review", "queued", "integrating"},
    "НЕФИНАЛЬНЫЕ": {"ready", "claimed", "running", "checking", "review", "queued", "integrating", "held"},
}

MACHINES = {
    "Task": ("ready", {"done", "cancelled"}),
    "Attempt": ("starting", {"stopped"}),
    "Delivery": ("stored", {"applied", "unknown", "expired", "rejected"}),
    "IntegrationStep": ("planned", {"done", "failed", "cancelled"}),
    "Gate": ("open", {"approved", "rejected", "superseded"}),
}

HEADING = {
    "Task": "Переходы Task",
    "Attempt": "Переходы Attempt",
    "Delivery": "Переходы Delivery",
    "IntegrationStep": "Переходы IntegrationStep",
    "Gate": "Переходы Gate",
}

NUMERIC_GUARD = re.compile(r"(?<![\w.])([A-Za-z_][\w.]*)\s*(<=|>=|<|>|==|=)\s*(\d+)")
COUNTERS_HEADING = "Счётчики Task"
TASK_GATE_KINDS = {
    "claim", "accept_review", "merge", "replace_executor",
    "budget_extend", "dependency", "analysis_verdict",
}
VERDICT_KINDS = {"continue", "edit", "mark_hard", "replace", "restart_clean", "split", "cancel", "requeue"}
NON_COUNTER_NUMERIC_FIELDS = {"attempts_left"}


@dataclass
class MarkdownTable:
    columns: list[str]
    rows: list[list[str]]


def clean(value: str) -> str:
    return value.replace("\\_", "_").replace("`", "").strip()


def split_row(line: str) -> list[str]:
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def is_separator(cells: list[str]) -> bool:
    return bool(cells) and all(re.fullmatch(r"\s*:?-{3,}:?\s*", cell) for cell in cells)


def tables(md: str) -> dict[str, list[MarkdownTable]]:
    """Read Markdown tables keyed by the nearest preceding heading."""
    result: dict[str, list[MarkdownTable]] = defaultdict(list)
    heading: str | None = None
    lines = md.splitlines()
    i = 0
    while i < len(lines):
        match = re.match(r"#{2,6}\s+(.+?)\s*#*\s*$", lines[i])
        if match:
            heading = match.group(1).strip()
            i += 1
            continue
        if heading and lines[i].lstrip().startswith("|"):
            raw = [lines[i]]
            i += 1
            while i < len(lines) and lines[i].lstrip().startswith("|"):
                raw.append(lines[i])
                i += 1
            parsed = [split_row(line) for line in raw]
            if parsed and len(parsed) >= 2 and is_separator(parsed[1]):
                columns = [clean(cell) for cell in parsed[0]]
                rows = [
                    [clean(cell) for cell in row]
                    for row in parsed[2:]
                    if row and not is_separator(row)
                ]
                result[heading].append(MarkdownTable(columns, rows))
            continue
        i += 1
    return result


def first_table(all_tables: dict[str, list[MarkdownTable]], heading: str, problems: list[str]) -> MarkdownTable | None:
    matches = all_tables.get(heading, [])
    if not matches:
        problems.append(f"нет таблицы: {heading}")
        return None
    if len(matches) != 1:
        problems.append(f"ожидалась одна таблица под заголовком {heading}, найдено {len(matches)}")
    return matches[0]


def state_set(cell: str) -> set[str]:
    states: set[str] = set()
    for part in clean(cell).split(","):
        item = part.strip()
        if not item:
            continue
        states.update(GROUPS.get(item, {item}))
    return states


def row_dict(table: MarkdownTable, values: list[str]) -> dict[str, str]:
    padded = values + [""] * max(0, len(table.columns) - len(values))
    return {column: padded[index] for index, column in enumerate(table.columns)}


def rows_as_dicts(table: MarkdownTable | None) -> list[dict[str, str]]:
    if table is None:
        return []
    return [row_dict(table, row) for row in table.rows]


def target_states(destination: str, source: str) -> set[str]:
    value = clean(destination)
    if value == "=":
        return {source}
    if value.startswith("held("):
        return {"held"}
    return {value}


def numeric_guards(guard: str) -> list[tuple[str, str, int]]:
    return [(name, op, int(value)) for name, op, value in NUMERIC_GUARD.findall(clean(guard))]


def matches_number(value: int, op: str, threshold: int) -> bool:
    return {
        "=": value == threshold,
        "==": value == threshold,
        "<": value < threshold,
        "<=": value <= threshold,
        ">": value > threshold,
        ">=": value >= threshold,
    }[op]


def check_numeric_partitions(pair: tuple[str, str], guards: list[str], problems: list[str]) -> None:
    by_name: dict[str, list[tuple[int, str, int]]] = defaultdict(list)
    for guard in guards:
        for name, op, value in numeric_guards(guard):
            by_name[name].append((len(guard), op, value))

    for name, predicates in by_name.items():
        if len(predicates) < 2:
            continue
        # Predicate rows may carry other conjuncts. The local numeric partition
        # still has to be disjoint and total over its counter's reachable range.
        ops = [(op, value) for _, op, value in predicates]
        high = max(value for _, value in ops)
        has_upper_cut = any(op in ("<", "<=") for op, _ in ops)
        low = 0 if has_upper_cut else min(value for _, value in ops)
        if any(op in (">", ">=") for op, _ in ops):
            high += 1
        for value in range(low, high + 1):
            hits = sum(matches_number(value, op, threshold) for op, threshold in ops)
            if hits > 1:
                problems.append(f"пересечение числовых guard: {pair[0]} + {pair[1]}, {name}={value}")
            elif hits == 0:
                problems.append(f"дыра числового guard: {pair[0]} + {pair[1]}, {name}={value}")


def pending_constraints(guard: str) -> dict[str, bool] | None:
    text = clean(guard).lower()
    if "pending" not in text:
        return None
    result: dict[str, bool] = {}
    if "pending пуст" in text:
        result.update(edit=False, cancel=False, budget=False)
    if "не содержит ни edit, ни cancel" in text:
        result.update(edit=False, cancel=False)
    if "не содержит edit" in text or "не содержит edit и" in text:
        result["edit"] = False
    if "не содержит cancel" in text:
        result["cancel"] = False
    if re.search(r"(?<!не )содержит edit", text) or "есть edit" in text:
        result["edit"] = True
    if re.search(r"(?<!не )содержит cancel", text) or "есть cancel" in text:
        result["cancel"] = True
    if "budget отсутствует" in text:
        result["budget"] = False
    if "budget присутствует" in text:
        result["budget"] = True
    return result or None


def check_pending_partition(pair: tuple[str, str], guards: list[str], problems: list[str]) -> None:
    parsed = [pending_constraints(guard) for guard in guards]
    if not any(item is not None for item in parsed):
        return

    if pair[1] == "pending_cancel":
        if len(guards) != 1 or not ("cancel" in guards[0] and "edit" in guards[0] and "или" in guards[0]):
            problems.append(f"pending_cancel должен покрывать cancel или edit: {pair[0]} + {pair[1]}")
        return

    valid = []
    for edit in (False, True):
        for cancel in (False, True):
            for budget in (False, True):
                if pair[1] not in {"step_cancelled", "pending_cancel"} or edit or cancel:
                    valid.append({"edit": edit, "cancel": cancel, "budget": budget})
    for assignment in valid:
        hits = 0
        for constraint in parsed:
            if constraint is not None and all(assignment[k] == v for k, v in constraint.items()):
                hits += 1
        key = ",".join(name for name, value in assignment.items() if value) or "empty"
        if hits > 1:
            problems.append(f"пересечение pending guard: {pair[0]} + {pair[1]} ({key})")
        elif hits == 0:
            problems.append(f"дыра pending guard: {pair[0]} + {pair[1]} ({key})")


def check_pair_guards(name: str, pair: tuple[str, str], guard_rows: list[str], problems: list[str]) -> None:
    normalized = [clean(guard) for guard in guard_rows]
    if len(normalized) > 1:
        if len(set(normalized)) != len(normalized):
            problems.append(f"дублирующийся guard: {name}, {pair[0]} + {pair[1]}")
        if "—" in normalized or "-" in normalized or "" in normalized:
            problems.append(f"безусловный guard соседствует с условным: {name}, {pair[0]} + {pair[1]}")
    check_numeric_partitions(pair, normalized, problems)
    check_pending_partition(pair, normalized, problems)

    review_values = [
        re.search(r"\breview\s*=\s*(true|false)\b", guard, re.IGNORECASE)
        for guard in normalized
    ]
    if any(review_values):
        values = [match.group(1).lower() if match else None for match in review_values]
        if any(value is None for value in values):
            problems.append(f"неполное разбиение review: {name}, {pair[0]} + {pair[1]}")
        elif set(values) != {"true", "false"} or len(set(values)) != len(values):
            problems.append(f"дыра или пересечение review guard: {name}, {pair[0]} + {pair[1]}")

    if name == "Task" and pair == ("running", "result_change"):
        has_commit = sum("есть новый коммит" in guard for guard in normalized)
        no_commit = sum("нового коммита нет" in guard for guard in normalized)
        if has_commit != 1 or no_commit != 2:
            problems.append("дыра или overlap ветви нового коммита: running + result_change")

    if name == "Task" and pair == ("running", "blocked"):
        if not any("blocked reason не cant" in guard or "blocked reason != cant" in guard for guard in normalized):
            problems.append("нет ветви нового типа blocked: running + blocked")
        if not any("cant = 2" in guard for guard in normalized):
            problems.append("нет ветви второго cant: running + blocked")

    required_numeric = {
        ("running", "result_change"): {"false_done": {("<", 2), ("=", 2)}},
        ("checking", "checks_red"): {"false_done": {("<", 2), ("=", 2)}},
        ("checking", "check_infra"): {"CheckRun.error_retries": {("=", 1), ("=", 2)}},
        ("review", "review_reject"): {"review_rejects": {("<", 3), ("=", 3)}},
        ("running", "silence"): {"silence": {("<", 2), ("=", 2), ("=", 3)}},
        ("running", "no_progress"): {"no_progress_turns": {("=", 15), ("=", 16)}, "no_progress": {("=", 1), ("=", 2)}},
        ("running", "blocked"): {"cant": {("=", 1), ("=", 2)}},
        ("running", "turn_deadline"): {"turn_deadlines": {("<", 2), ("=", 2)}},
        ("running", "tool_deadline"): {"tool_deadlines": {("<", 2), ("=", 2)}},
        ("running", "runtime_died"): {"restarts_10min": {("<", 3), ("=", 3)}},
    }
    if name == "Task" and pair in required_numeric:
        found: dict[str, set[tuple[str, int]]] = defaultdict(set)
        for guard in normalized:
            for field, operator, value in numeric_guards(guard):
                found[field].add((operator, value))
        for field, expected in required_numeric[pair].items():
            missing = expected - found[field]
            if missing:
                problems.append(f"дыра numeric guard: {pair[0]} + {pair[1]} / {field}, нет {sorted(missing)}")

    if name == "Task" and pair == ("review", "review_accept"):
        valid_inputs = [("change", "change"), ("change", "no_change"), ("report", "report")]
        for kind, result in valid_inputs:
            hits = 0
            for guard in normalized:
                matches = (
                    ("kind = change" in guard and "result != no_change" in guard and kind == "change" and result != "no_change")
                    or ("kind = report" in guard and kind == "report")
                    or ("result = no_change" in guard and result == "no_change")
                )
                hits += int(matches)
            if hits == 0:
                problems.append(f"дыра review_accept для kind={kind}, result={result}")
            elif hits > 1:
                problems.append(f"пересечение review_accept для kind={kind}, result={result}")

    if name == "Task" and pair == ("held", "edit"):
        required_branches = ["held_reason = blocked:unclear", "held_reason = gate:", "другие причины"]
        for branch in required_branches:
            if not any(branch in guard for guard in normalized):
                problems.append(f"дыра held + edit: нет ветви {branch}")

    if name == "Task" and pair == ("held", "verdict"):
        used = [
            {kind for kind in VERDICT_KINDS if re.search(rf"\b{re.escape(kind)}\b", guard)}
            for guard in normalized
        ]
        flattened: set[str] = set()
        for index, kinds in enumerate(used):
            overlap = flattened & kinds
            if overlap:
                problems.append(f"пересечение Verdict guard: {sorted(overlap)}")
            flattened.update(kinds)
        if flattened != VERDICT_KINDS:
            problems.append(f"дыра Verdict guard: отсутствуют {sorted(VERDICT_KINDS - flattened)}")

    if name == "Task" and pair == ("held", "gate_rejected"):
        branch_sets = [
            {kind for kind in TASK_GATE_KINDS if re.search(rf"\b{re.escape(kind)}\b", guard)}
            for guard in normalized
        ]
        flattened: set[str] = set()
        for kinds in branch_sets:
            overlap = flattened & kinds
            if overlap:
                problems.append(f"пересечение Gate kind guard: {sorted(overlap)}")
            flattened.update(kinds)
        if flattened != TASK_GATE_KINDS:
            problems.append(f"дыра Gate kind guard: отсутствуют {sorted(TASK_GATE_KINDS - flattened)}")


def contract_text_check(md: str, problems: list[str]) -> None:
    required = {
        "Fencing и scoped outbox команд Runtime": [
            "attempt_id", "task_id", "rev", "gen", "op_id", "COMMIT", "unknown",
            "author_attempt_id", "provider_hint", "provider_hold",
        ],
        "Счётчики Task": [
            "false_done", "review_rejects", "stop_blocks", "replacements",
            "no_progress_turns", "no_progress", "silence", "restarts_10min",
            "cant", "turn_deadlines", "tool_deadlines", "auto_extends",
        ],
    }
    for heading, terms in required.items():
        match = re.search(rf"^### {re.escape(heading)}\s*$([\s\S]*?)(?=^### |^## |\Z)", md, re.MULTILINE)
        if not match:
            problems.append(f"нет нормативного раздела: {heading}")
            continue
        body = clean(match.group(1))
        for term in terms:
            if term not in body:
                problems.append(f"в разделе {heading} нет обязательного поля/правила: {term}")


def check_counters(
    md: str,
    all_tables: dict[str, list[MarkdownTable]],
    transition_tables: dict[str, MarkdownTable | None],
    problems: list[str],
) -> set[str]:
    match = re.search(r"^counters\s*=\s*\{([^}]+)\}", md, re.MULTILINE)
    if not match:
        problems.append("не найдена строка counters в состоянии Task")
        inline: set[str] = set()
    else:
        inline = set(re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*=", clean(match.group(1))))

    counter_table = first_table(all_tables, COUNTERS_HEADING, problems)
    rows = rows_as_dicts(counter_table)
    names: list[str] = []
    if counter_table is not None:
        expected_columns = ["Счётчик", "Увеличение", "Сброс / срок действия", "Область"]
        for column in expected_columns:
            if column not in counter_table.columns:
                problems.append(f"в таблице {COUNTERS_HEADING} нет колонки {column}")
        for row in rows:
            name = clean(row.get("Счётчик", "")).replace("\\_", "_")
            if name:
                names.append(name)
            for column in expected_columns[1:]:
                if not row.get(column, "").strip():
                    problems.append(f"пусто в {COUNTERS_HEADING}: {name or '(без имени)'} / {column}")

    row_names = set(names)
    if len(names) != len(row_names):
        problems.append("повтор счётчика в таблице сбросов")
    if inline != row_names:
        problems.append(
            "поля counters и таблица правил не совпадают: "
            f"нет в таблице={sorted(inline - row_names)}, лишние={sorted(row_names - inline)}"
        )

    required_reset_evidence = {
        "false_done": ("checks_green", "gen+1"),
        "review_rejects": ("review_accept", "gen+1"),
        "stop_blocks": ("f", "k", "оба известны и изменились"),
        "replacements": ("не сбрасывается",),
        "no_progress_turns": ("доказанном прогрессе", "gen+1"),
        "no_progress": ("доказанном прогрессе", "gen+1"),
        "silence": ("новое событие runtime", "cpu activity"),
        "restarts_10min": ("скользящем 10-минутном окне",),
        "cant": ("иной тип blocked", "прогресс"),
        "turn_deadlines": ("не сбрасывается", "task"),
        "tool_deadlines": ("не сбрасывается", "task"),
        "auto_extends": ("не сбрасывается", "ручное продление не увеличивает"),
    }
    for row in rows:
        name = clean(row.get("Счётчик", "")).lower()
        text = clean(row.get("Сброс / срок действия", "")).lower()
        for evidence in required_reset_evidence.get(name, ()):
            if evidence not in text:
                problems.append(f"неполное правило сброса counter {name}: нет {evidence}")

    declared = row_names
    guard_text = "\n".join(
        row.get("Условие", "")
        for table in transition_tables.values()
        for row in rows_as_dicts(table)
    )
    for field, _, _ in NUMERIC_GUARD.findall(clean(guard_text)):
        if field not in declared and field not in NON_COUNTER_NUMERIC_FIELDS and field != "CheckRun.error_retries":
            problems.append(f"числовой guard ссылается на неописанный счётчик: {field}")
    return declared


def check_transition_contracts(
    task_table: MarkdownTable | None,
    attempt_table: MarkdownTable | None,
    integration_table: MarkdownTable | None,
    md: str,
    problems: list[str],
) -> None:
    review_accept_rows: list[dict[str, str]] = []
    for row in rows_as_dicts(task_table):
        source = state_set(row.get("Из", ""))
        event = clean(row.get("Событие", ""))
        guard = clean(row.get("Условие", ""))
        writes = clean(row.get("Что пишется", ""))
        if "review" in source and event in {"review_accept", "review_reject"}:
            if "author_attempt_id" not in guard or "Verdict.review_subject = Task.review_subject" not in guard:
                problems.append(f"review result is not fenced by author_attempt_id and ReviewSubject: {event}")
            if event == "review_accept":
                review_accept_rows.append(row)
        if "held" in source and event == "verdict" and "author_attempt_id" not in guard:
            problems.append("analyst Verdict не привязан к текущему author_attempt_id")
        if "review" in source and event == "review_ttl":
            if "отзывается" not in writes or "новый reviewer" not in writes or "attempt_id" not in writes:
                problems.append("review_ttl должен отзывать старый reviewer Attempt до нового attempt_id")
        if source == {"integrating"} and event == "step_merged":
            if "IntegrationStep.new_oid" not in writes or "merged_oid" not in writes:
                problems.append("step_merged должен сохранять фактический IntegrationStep.new_oid в merged_oid")

    review_accept_text = "\n".join(
        clean(row.get("Условие", "")) + " " + clean(row.get("В", ""))
        for row in review_accept_rows
    )
    if "ReviewSubject.kind = code_candidate" not in review_accept_text or "queued" not in review_accept_text:
        problems.append("review_accept: недостижима ветвь code_candidate → queued")
    if not (
        "ReviewSubject.kind = report" in review_accept_text
        and "no_change" in review_accept_text
        and "done" in review_accept_text
    ):
        problems.append("review_accept: недостижима ветвь report/no_change → done")

    for row in rows_as_dicts(attempt_table):
        event = clean(row.get("Событие", ""))
        if event in {"runtime_restarted", "resume_requested", "resumed"}:
            guard = clean(row.get("Условие", ""))
            writes = clean(row.get("Что пишется", ""))
            if "attempt_id" not in guard and "attempt_id" not in writes:
                problems.append(f"Attempt {event} не проверяет сохранённый, неотозванный attempt_id")
    if "provider_hint" not in md or "только структурированный hold" not in md.lower():
        problems.append("provider_hint должен оставаться информационным, а provider_hold — структурным событием")

    for row in rows_as_dicts(integration_table):
        if clean(row.get("Событие", "")) == "ok" and "новый OID" not in clean(row.get("Что пишется", "")):
            problems.append("IntegrationStep.ok должен сохранять фактический OID результата")


def analyse(name: str, table: MarkdownTable | None, events: dict[str, set[str]] | None = None) -> tuple[int, list[str]]:
    problems: list[str] = []
    if table is None:
        return 0, [f"нет таблицы переходов: {name}"]

    required_columns = ["Из", "Событие", "Условие", "В", "Gate"]
    for column in required_columns:
        if column not in table.columns:
            problems.append(f"{name}: нет колонки {column}")
    if any(column not in table.columns for column in required_columns[:4]):
        return 0, problems

    initial, finals = MACHINES[name]
    expanded: list[tuple[str, str, str, str, str]] = []
    for row in rows_as_dicts(table):
        sources = state_set(row.get("Из", ""))
        if not sources:
            problems.append(f"{name}: пустой исходный статус в строке {row}")
        for source in sources:
            expanded.append((source, clean(row.get("Событие", "")), clean(row.get("Условие", "")), clean(row.get("В", "")), clean(row.get("Gate", ""))))

    held_origins: set[str] = set()
    gate_targets: set[str] = set()
    edges: dict[str, set[str]] = defaultdict(set)
    handled: set[tuple[str, str]] = set()
    guards_by_pair: dict[tuple[str, str], list[str]] = defaultdict(list)
    states: set[str] = {initial} | set(finals)

    for source, event, guard, destination, gate in expanded:
        states.add(source)
        handled.add((source, event))
        guards_by_pair[(source, event)].append(guard)
        if event == "":
            problems.append(f"{name}: пустое имя события из {source}")
        if destination == "игнор":
            if gate not in ("—", "-", ""):
                problems.append(f"{name}: игнор не может ждать Gate: {source} + {event}")
            continue

        if destination == "prev":
            if source != "held":
                problems.append(f"{name}: prev разрешён только из held, найдено из {source} + {event}")
            targets = held_origins
        elif destination == "gate_wait":
            if source != "held":
                problems.append(f"{name}: gate_wait разрешён только из held, найдено из {source} + {event}")
            targets = gate_targets
        else:
            targets = target_states(destination, source)

        if destination not in ("prev", "gate_wait"):
            if "held" in targets and source != "held":
                held_origins.add(source)
            if gate not in ("—", "-", ""):
                held_origins.add(source)
                gate_targets.update(targets)
                edges[source].add("held")
        for target in targets:
            states.add(target)
            edges[source].add(target)
        if gate not in ("—", "-", ""):
            edges[source].add("held")

    # prev is deliberately resolved after collecting every transition into held.
    for source, event, _, destination, gate in expanded:
        if destination == "prev":
            for target in held_origins:
                edges[source].add(target)
                states.add(target)
        elif destination == "gate_wait":
            for target in gate_targets:
                edges[source].add(target)
                states.add(target)

    for source, event, guard, destination, gate in expanded:
        if source in finals:
            problems.append(f"{name}: исходящий переход из финального состояния: {source} + {event}")
        if event in ("", "—"):
            continue
    for pair, pair_guards in guards_by_pair.items():
        check_pair_guards(name, pair, pair_guards, problems)

    if name == "Task" and events is not None:
        known_events = set(events)
        for source, event, _, _, _ in expanded:
            if event not in known_events:
                problems.append(f"Task: событие не объявлено в таблице событий: {event}")
            elif source not in events[event]:
                problems.append(f"Task: переход вне разрешённых состояний: {event} из {source}")
        for event, allowed in events.items():
            for source in sorted(allowed - finals):
                if (source, event) not in handled:
                    problems.append(f"Task: нет пары для разрешённого события: {event} из {source}")

    seen = {initial}
    queue = deque([initial])
    while queue:
        current = queue.popleft()
        for target in edges[current]:
            if target not in seen:
                seen.add(target)
                queue.append(target)

    reverse: dict[str, set[str]] = defaultdict(set)
    for source, targets in edges.items():
        for target in targets:
            reverse[target].add(source)
    can_finish = set(finals)
    queue = deque(finals)
    while queue:
        current = queue.popleft()
        for source in reverse[current]:
            if source not in can_finish:
                can_finish.add(source)
                queue.append(source)

    problems.extend(f"{name}: недостижимо состояние {state}" for state in sorted(states - seen))
    problems.extend(
        f"{name}: нет выхода из нефинального состояния {state}"
        for state in sorted(states - finals)
        if not (edges[state] - {state})
    )
    problems.extend(f"{name}: нефинальное состояние не ведёт к финалу {state}" for state in sorted(states - can_finish))
    return len(states), problems


def event_map(table: MarkdownTable | None, problems: list[str]) -> dict[str, set[str]]:
    result: dict[str, set[str]] = {}
    if table is None:
        return result
    for column in ("Событие", "Где может прийти"):
        if column not in table.columns:
            problems.append(f"таблица События Task: нет колонки {column}")
            return result
    for row in rows_as_dicts(table):
        event = clean(row.get("Событие", ""))
        where = state_set(row.get("Где может прийти", ""))
        if not event:
            problems.append("таблица События Task: пустое событие")
            continue
        if event in result:
            problems.append(f"таблица События Task: дубликат события {event}")
        if not where:
            problems.append(f"таблица События Task: нет допустимых состояний для {event}")
        result[event] = where
    return result


def main(path: str) -> int:
    md = Path(path).read_text(encoding="utf-8")
    all_tables = tables(md)
    problems: list[str] = []
    contract_text_check(md, problems)
    event_table = first_table(all_tables, "События Task", problems)
    events = event_map(event_table, problems)
    transition_tables = {
        name: first_table(all_tables, HEADING[name], problems)
        for name in MACHINES
    }
    check_transition_contracts(
        transition_tables.get("Task"),
        transition_tables.get("Attempt"),
        transition_tables.get("IntegrationStep"),
        md,
        problems,
    )
    counter_names = check_counters(md, all_tables, transition_tables, problems)
    results: list[tuple[str, int, int, list[str]]] = []
    total = 0
    for name in MACHINES:
        table = transition_tables[name]
        count, machine_problems = analyse(name, table, events if name == "Task" else None)
        results.append((name, count, len(table.rows) if table else 0, machine_problems))
        problems.extend(machine_problems)
        total += len(table.rows) if table else 0

    print("== Автоматы")
    for name, state_count, row_count, machine_problems in results:
        print(f"{name}: состояний {state_count}, строк {row_count}, проблем {len(machine_problems)}")
    print(f"Counters: {len(counter_names)} fields verified; total transition rows {total}; проблем всего {len(problems)}")
    for problem in problems:
        print(f"  - {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__.strip(), file=sys.stderr)
        sys.exit(2)
    sys.exit(main(sys.argv[1]))

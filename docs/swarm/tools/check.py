#!/usr/bin/env python3
"""Check the canonical state-machine tables in automata.md.

Usage: python3 -I docs/swarm/tools/check.py docs/swarm/implementation/automata.md [--reducer]
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from collections import defaultdict, deque
from dataclasses import dataclass
from itertools import product
from pathlib import Path

# Вывод в UTF-8 независимо от локали: `-I` отключает PYTHONUTF8, а cp1251/cp1252 в Windows
# не кодирует этот текст (в канале падает UnicodeEncodeError).
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="backslashreplace")


GROUPS = {
    "АГЕНТ": {"claimed", "running", "checking", "review", "queued"},
    "РАБОЧИЕ": {"claimed", "running", "checking", "review", "queued", "integrating"},
    "НЕФИНАЛЬНЫЕ": {"ready", "claimed", "running", "checking", "review", "queued", "integrating", "held"},
}

MACHINES = {
    "Task": ("ready", {"done", "cancelled"}),
    "Attempt": ("starting", {"stopped"}),
    "Delivery": ("stored", {"applied", "expired", "rejected"}),
    "IntegrationStep": ("planned", {"done", "failed", "cancelled"}),
    "Gate": ("open", {"rejected", "superseded"}),
}

HEADING = {
    "Task": "Переходы Task",
    "Attempt": "Переходы Attempt",
    "Delivery": "Переходы Delivery",
    "IntegrationStep": "Переходы IntegrationStep",
    "Gate": "Переходы Gate",
}

NUMERIC_GUARD = re.compile(r"(?<![\w.])([A-Za-z_][\w.]*)\s*(<=|>=|<|>|==|=)\s*(\d+)")
REDUCER_LABEL = re.compile(r"\s*<!-- reducer: ([a-z][a-z_0-9]*) -->\s*$")
COUNTERS_HEADING = "Счётчики Task"
TASK_GATE_KINDS = {
    "claim", "accept_review", "merge", "replace_executor",
    "budget_extend", "dependency", "analysis_verdict",
}
VERDICT_KINDS = {"continue", "edit", "mark_hard", "replace", "restart_clean", "split", "cancel"}
NON_COUNTER_NUMERIC_FIELDS = {"attempts_left"}

# Only the following named guard dimensions are interpreted by the partition
# checks. Free-form prose is never treated as a machine-proven predicate.
FINITE_DOMAINS: dict[str, tuple[str, ...]] = {
    "children": ("empty", "nonempty"),
    "session": ("resumable", "not_resumable"),
    "queue_ticket": ("empty", "nonempty"),
    "task_kind": ("change", "report"),
    "review_subject_kind": ("code_candidate", "report", "no_change"),
    "result_class": ("change", "no_change", "report", "missing", "invalid"),
    "provider_state": ("terminal_ok", "terminal_fail", "terminal_cancel"),
    "import_outcome": ("ready", "unavailable", "secret_found"),
    "launch_class": ("route", "other"),
    "blocked_reason": ("cant", "other"),
    "owner_stop": ("false", "true"),
    "gate_kind": tuple(sorted(TASK_GATE_KINDS)),
    "verdict": tuple(sorted(VERDICT_KINDS)),
    "pending.edit": ("false", "true"),
    "pending.cancel": ("false", "true"),
    "pending.budget": ("false", "true"),
    "pending.owner_stop": ("false", "true"),
}


@dataclass
class MarkdownTable:
    columns: list[str]
    rows: list[list[str]]


@dataclass
class GuardSpec:
    numbers: dict[str, list[tuple[str, int]]]
    categories: dict[str, set[str]]
    prose: str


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
    token = re.compile(
        r"(?:(?<![\w.])(?P<name>[A-Za-z_][\w.]*)\s*(?P<op><=|>=|<|>|==|=)\s*(?P<value>\d+)"
        r"|\bи\s*(?P<implicit_op><=|>=|<|>|==|=)\s*(?P<implicit_value>\d+))"
    )
    result: list[tuple[str, str, int]] = []
    previous: str | None = None
    for match in token.finditer(clean(guard)):
        if match.group("name"):
            previous = match.group("name")
            result.append((previous, match.group("op"), int(match.group("value"))))
        elif previous:
            result.append((previous, match.group("implicit_op"), int(match.group("implicit_value"))))
    return result


def matches_number(value: int, op: str, threshold: int) -> bool:
    return {
        "=": value == threshold,
        "==": value == threshold,
        "<": value < threshold,
        "<=": value <= threshold,
        ">": value > threshold,
        ">=": value >= threshold,
    }[op]


def _enum_values(value: str, known: set[str]) -> set[str]:
    value = clean(value).lower().replace("или", ",")
    return {item for item in known if re.search(rf"(?<![\w]){re.escape(item)}(?![\w])", value)}


def pending_constraints(guard: str, allow_implicit: bool = False) -> dict[str, str] | None:
    """Read only the four named pending bits; prose outside them is not parsed."""
    text = clean(guard).lower()
    if "pending" not in text and not allow_implicit:
        return None
    result: dict[str, str] = {}
    keys = ("edit", "cancel", "budget", "owner_stop")
    if "pending пуст" in text:
        result.update({key: "false" for key in keys})
    for match in re.finditer(r"не содержит(?:\s+ни)?\s+([^;]+)", text):
        clause = match.group(1).replace("ни ", "")
        result.update({key: "false" for key in keys if re.search(rf"\b{key}\b", clause)})
    for match in re.finditer(r"(?<!не )содержит\s+([^;]+)", text):
        clause = match.group(1)
        result.update({key: "true" for key in keys if re.search(rf"\b{key}\b", clause)})
    if re.search(r"\bowner_stop\s+есть\b", text):
        result["owner_stop"] = "true"
    if re.search(r"\bowner_stop\s+(?:нет|отсутствует)\b", text):
        result["owner_stop"] = "false"
    if allow_implicit:
        for match in re.finditer(
            r"\b(?:нет|не)\s+((?:edit|cancel|budget|owner_stop)(?:(?:/|,|\s+и\s+|\s+или\s+)(?:edit|cancel|budget|owner_stop))*)",
            text,
        ):
            result.update({key: "false" for key in re.findall(r"edit|cancel|budget|owner_stop", match.group(1))})
        for key in ("edit", "cancel", "budget", "owner_stop"):
            if re.search(rf"\b(?:нет|не)\s+{key}\b", text):
                result[key] = "false"
            if re.search(rf"\b{key}\s+(?:есть|присутствует)\b", text):
                result[key] = "true"
            if re.search(rf"\b{key}\s+отсутствует\b", text):
                result[key] = "false"
    if "budget присутствует" in text:
        result["budget"] = "true"
    if "budget отсутствует" in text:
        result["budget"] = "false"
    return result or None


def explicit_guard(guard: str) -> GuardSpec:
    """Extract a closed set of named dimensions; preserve the rest as prose."""
    numbers: dict[str, list[tuple[str, int]]] = defaultdict(list)
    finite: dict[str, set[str]] = {}
    prose: list[str] = []

    def add(name: str, values: set[str]) -> None:
        if name in finite:
            finite[name] &= values
        else:
            finite[name] = values

    def consume(clause: str, pattern: str, dim: str, values) -> str:
        nonlocal consumed
        matches = list(re.finditer(pattern, clause))
        for match in matches:
            add(dim, values(match))
            clause = clause.replace(match.group(0), " ")
            consumed = True
        return clause

    for raw_clause in clean(guard).lower().split(";"):
        clause = raw_clause.strip()
        if not clause or clause in {"—", "-"}:
            continue
        consumed = False
        parsed_numbers = numeric_guards(clause)
        if parsed_numbers:
            consumed = True
        for name, op, value in parsed_numbers:
            numbers[name].append((op, value))
        clause = NUMERIC_GUARD.sub(" ", clause)
        clause = re.sub(r"\bи\s*(?:<=|>=|<|>|==|=)\s*\d+", " ", clause)
        clause = re.sub(r"\bпосле этого\b", " ", clause)

        pending = pending_constraints(raw_clause)
        if pending:
            for key, value in pending.items():
                add(f"pending.{key}", {value})
            clause = re.sub(r"\bpending\b[^;]*", " ", clause)
            consumed = True

        clause = consume(clause, r"\btask\.children\s+(пуст|непуст)\b", "children", lambda m: {"empty" if m.group(1) == "пуст" else "nonempty"})
        clause = consume(clause, r"\bqueue_ticket\s+(пуст|непуст)\b", "queue_ticket", lambda m: {"empty" if m.group(1) == "пуст" else "nonempty"})
        if "session" in clause and any(token in clause for token in ("resumable", "parked", "readback")):
            add("session", {"not_resumable" if re.search(r"\bнет\b|\bне подтвержд", clause) else "resumable"})
            clause = re.sub(r"[^;]*session[^;]*", " ", clause)
            consumed = True

        for pattern, dimension, mapper in (
            (r"\btask\.kind\s*=\s*(change|report)\b", "task_kind", lambda m: {m.group(1)}),
            (r"(?<![.\w])kind\s*=\s*(change|report)\b", "task_kind", lambda m: {m.group(1)}),
            (r"\breviewsubject\.kind\s*=\s*(code_candidate|report|no_change)\b", "review_subject_kind", lambda m: {m.group(1)}),
            (r"\bresult_class\s*=\s*(change|no_change|report|missing|invalid)\b", "result_class", lambda m: {m.group(1)}),
            (r"\bresult\.kind\s*=\s*(change|no_change|report)\b", "result_class", lambda m: {m.group(1)}),
            (r"\bprovider_state\s*=\s*(terminal_ok|terminal_fail|terminal_cancel)\b", "provider_state", lambda m: {m.group(1)}),
            (r"\bimport_outcome\s*=\s*(ready|unavailable|secret_found)\b", "import_outcome", lambda m: {m.group(1)}),
            (r"\bclass\s*=\s*(route|other)\b", "launch_class", lambda m: {m.group(1)}),
        ):
            clause = consume(clause, pattern, dimension, mapper)
        clause = consume(clause, r"\bresult\s*=\s*no_commit/no_change\b", "result_class", lambda m: {"missing"})
        clause = consume(clause, r"\bresult\s*=\s*no_change\b", "result_class", lambda m: {"no_change"})
        clause = consume(clause, r"\bresult\s*!=\s*no_change\b", "result_class", lambda m: set(FINITE_DOMAINS["result_class"]) - {"no_change"})
        clause = consume(clause, r"\b(?:review_required|review)\s*=\s*(true|false)\b", "review_required", lambda m: {m.group(1)})

        if "cloud_import_allowed" in clause:
            add("cloud_import_allowed", {"true"})
            clause = clause.replace("cloud_import_allowed", " ")
            consumed = True
        if "blocked reason" in clause:
            if re.search(r"blocked reason\s*!=\s*cant|blocked reason не cant", clause):
                add("blocked_reason", {"other"})
                clause = re.sub(r"blocked reason\s*!=\s*cant|blocked reason не cant", " ", clause)
                consumed = True
            elif re.search(r"blocked reason\s*=\s*cant", clause):
                add("blocked_reason", {"cant"})
                clause = re.sub(r"blocked reason\s*=\s*cant", " ", clause)
                consumed = True

        gate_names = _enum_values(clause, set(TASK_GATE_KINDS)) if "вид" in clause else set()
        if gate_names:
            add("gate_kind", gate_names)
            clause = re.sub(r"\bвид\b[^;]*", " ", clause)
            consumed = True
        verdict_match = re.search(r"\bverdict\s*(!=|=)\s*([^;]+)", clause)
        if verdict_match:
            operator, values = verdict_match.groups()
            mentioned = _enum_values(values, set(VERDICT_KINDS))
            add("verdict", set(VERDICT_KINDS) - mentioned if operator == "!=" else mentioned)
            clause = clause.replace(verdict_match.group(0), " ")
            consumed = True

        if "owner_stop" in clause and ("отсутствует" in clause or "есть" in clause or "нет" in clause):
            add("owner_stop", {"true" if "есть" in clause else "false"})
            clause = re.sub(r"\bowner_stop\s+(?:есть|отсутствует|нет)\b", " ", clause)
            consumed = True

        leftover = re.sub(r"[,:()\s]+", " ", clause).strip()
        if leftover:
            # If a known expression shared a clause with prose, keep that prose
            # as part of the scope; it is not interpreted as another predicate.
            prose.append(leftover)
        elif not consumed:
            prose.append(raw_clause.strip())

    return GuardSpec(dict(numbers), finite, " ; ".join(sorted(prose)))


def _critical_values(specs: list[GuardSpec], field: str) -> list[int]:
    thresholds = [value for spec in specs for _, value in spec.numbers.get(field, [])]
    values = {0}
    for threshold in thresholds:
        values.update(value for value in (threshold - 1, threshold, threshold + 1) if value >= 0)
    return sorted(values)


def _compatible(left: GuardSpec, right: GuardSpec) -> bool:
    if left.prose != right.prose:
        return False
    for dimension in set(left.categories) & set(right.categories):
        if not left.categories[dimension] & right.categories[dimension]:
            return False
    for field in set(left.numbers) | set(right.numbers):
        predicates = left.numbers.get(field, []) + right.numbers.get(field, [])
        values = _critical_values([left, right], field)
        if not any(all(matches_number(value, op, bound) for op, bound in predicates) for value in values):
            return False
    return True


def check_numeric_partitions(pair: tuple[str, str], guards: list[str], problems: list[str]) -> None:
    """Check numeric boundaries only within equal prose and named dimensions."""
    specs = [explicit_guard(guard) for guard in guards]
    for index, left in enumerate(specs):
        for right in specs[index + 1:]:
            if left.numbers and right.numbers and _compatible(left, right):
                message = f"пересечение числовых guard: {pair[0]} + {pair[1]}"
                if message not in problems:
                    problems.append(message)

    # A one-counter partition can be checked as a complete interval. For
    # multi-counter guards we check conjunctions for overlap, but do not invent
    # reachability between independent or derived counters.
    fields = {field for spec in specs for field in spec.numbers}
    if len(fields) != 1 or pair == ("running", "no_progress"):
        return
    field = next(iter(fields))
    scopes: dict[tuple[str, tuple[tuple[str, tuple[str, ...]], ...]], list[GuardSpec]] = defaultdict(list)
    for spec in specs:
        if field in spec.numbers:
            scope = (spec.prose, tuple(sorted((key, tuple(sorted(values))) for key, values in spec.categories.items())))
            scopes[scope].append(spec)
    for scoped_specs in scopes.values():
        if len(scoped_specs) < 2:
            continue
        for value in _critical_values(scoped_specs, field):
            hits = sum(
                all(matches_number(value, op, bound) for op, bound in spec.numbers[field])
                for spec in scoped_specs
            )
            if hits != 1:
                kind = "дыра" if hits == 0 else "пересечение"
                message = f"{kind} числового guard: {pair[0]} + {pair[1]}, {field}={value}"
                if message not in problems:
                    problems.append(message)


def check_named_partition(pair: tuple[str, str], guards: list[str], dimension: str, problems: list[str]) -> None:
    """Check overlaps for a named enum; callers separately require full coverage."""
    specs = [explicit_guard(guard) for guard in guards]
    for index, left in enumerate(specs):
        left_values = left.categories.get(dimension)
        if not left_values:
            continue
        for right in specs[index + 1:]:
            right_values = right.categories.get(dimension)
            if right_values and left_values & right_values and _compatible(left, right):
                message = f"пересечение {dimension} guard: {pair[0]} + {pair[1]}"
                if message not in problems:
                    problems.append(message)


def check_pending_partition(pair: tuple[str, str], guards: list[str], problems: list[str]) -> None:
    if pair[1] not in {"step_rejected", "step_lease_lost", "step_cancelled", "reconcile_absent", "pending_cancel"}:
        return
    specs = [explicit_guard(guard) for guard in guards]
    pending_keys = ("edit", "cancel", "budget", "owner_stop")
    parsed = [pending_constraints(guard, allow_implicit=pair[1] == "reconcile_absent") or {} for guard in guards]
    if not any(item for item in parsed):
        return

    if pair[1] == "pending_cancel":
        if len(guards) != 1 or not all(bit in guards[0] for bit in ("cancel", "edit", "owner_stop")) or "или" not in guards[0]:
            problems.append(f"pending_cancel должен покрывать cancel, edit или owner_stop: {pair[0]} + {pair[1]}")
        return

    dimensions = [f"pending.{key}" for key in pending_keys]
    if pair[1] in {"step_rejected", "step_lease_lost", "step_cancelled", "reconcile_absent"}:
        dimensions.append("session")
    domains = [FINITE_DOMAINS[dimension] for dimension in dimensions]
    for values in product(*domains):
        assignment = dict(zip(dimensions, values))
        if pair[1] in {"step_cancelled", "pending_cancel"} and not (
            assignment.get("pending.edit") == "true"
            or assignment.get("pending.cancel") == "true"
            or assignment.get("pending.owner_stop") == "true"
        ):
            continue
        hits = 0
        for spec, constraint in zip(specs, parsed):
            if constraint and all(assignment[f"pending.{key}"] == value for key, value in constraint.items()):
                session_constraint = spec.categories.get("session")
                if session_constraint and assignment.get("session") not in session_constraint:
                    continue
                hits += 1
        key = ",".join(name for name, value in assignment.items() if value == "true") or "empty"
        if hits > 1:
            problems.append(f"пересечение pending guard: {pair[0]} + {pair[1]} ({key})")
        elif hits == 0:
            problems.append(f"дыра pending guard: {pair[0]} + {pair[1]} ({key})")


def check_pair_guards(name: str, pair: tuple[str, str], guard_rows: list[str], problems: list[str]) -> None:
    normalized = [REDUCER_LABEL.sub("", clean(guard)) for guard in guard_rows]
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
        if not any("cant >= 2" in guard for guard in normalized):
            problems.append("нет ветви второго cant: running + blocked")

    required_numeric = {
        ("running", "result_change"): {"false_done": {("<", 2), (">=", 2)}},
        ("checking", "checks_red"): {"false_done": {("<", 2), (">=", 2)}},
        ("checking", "check_infra"): {"CheckRun.error_retries": {("<", 2), (">=", 2)}},
        ("review", "review_reject"): {"review_rejects": {("<", 3), (">=", 3)}},
        ("running", "silence"): {"silence": {("<", 2), ("=", 2), (">=", 3)}},
        ("running", "no_progress"): {"no_progress_turns": {(">=", 15), ("<=", 15), (">=", 16)}, "no_progress": {("<", 2), (">=", 2)}},
        ("running", "blocked"): {"cant": {("<", 2), (">=", 2)}},
        ("running", "turn_deadline"): {"turn_deadlines": {("<", 2), (">=", 2)}},
        ("running", "tool_deadline"): {"tool_deadlines": {("<", 2), (">=", 2)}},
        ("running", "runtime_died"): {"restarts_10min": {("<", 3), (">=", 3)}},
        ("claimed", "launch_failed"): {"launch_failures": {("<", 3), (">=", 3)}},
        ("claimed", "claim_ttl"): {"launch_failures": {("<", 3), (">=", 3)}},
        ("claimed", "runtime_died"): {"launch_failures": {("<", 3), (">=", 3)}},
        ("running", "resume_failed"): {"launch_failures": {("<", 3), (">=", 3)}},
        ("review", "review_ttl"): {"aux_restarts": {("<", 3), (">=", 3)}},
        ("review", "aux_died"): {"aux_restarts": {("<", 3), (">=", 3)}},
        ("held", "aux_died"): {"aux_restarts": {("<", 3), (">=", 3)}},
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
        candidate_rows = [
            guard for guard in normalized
            if "ReviewSubject.kind = code_candidate" in guard
            and "kind = change" in guard and "result != no_change" in guard
        ]
        for ticket_value in ("пуст", "непуст"):
            hits = sum(f"queue_ticket {ticket_value}" in guard for guard in candidate_rows)
            if hits != 1:
                outcome = "дыра" if hits == 0 else "пересечение"
                problems.append(f"{outcome} review_accept code_candidate для queue_ticket {ticket_value}")
        if not any("ReviewSubject.kind = report" in guard and "kind = report" in guard and "no_change" in guard for guard in normalized):
            problems.append("дыра review_accept для report/no_change → done")

    if name == "Task" and pair == ("held", "edit"):
        required_branches = ["held_reason = blocked:unclear", "held_reason = gate:", "другие held_reason"]
        for branch in required_branches:
            if not any(branch in guard for guard in normalized):
                problems.append(f"дыра held + edit: нет ветви {branch}")

    if name == "Task" and pair == ("held", "verdict"):
        check_named_partition(pair, normalized, "verdict", problems)
        used = set().union(*(explicit_guard(guard).categories.get("verdict", set()) for guard in normalized))
        if used != VERDICT_KINDS:
            problems.append(f"дыра Verdict guard: отсутствуют {sorted(VERDICT_KINDS - used)}")

    if name == "Task" and pair == ("held", "gate_rejected"):
        check_named_partition(pair, normalized, "gate_kind", problems)
        used = set().union(*(explicit_guard(guard).categories.get("gate_kind", set()) for guard in normalized))
        if used != TASK_GATE_KINDS:
            problems.append(f"дыра Gate kind guard: отсутствуют {sorted(TASK_GATE_KINDS - used)}")


def contract_text_check(md: str, problems: list[str]) -> None:
    required = {
        "Fencing и scoped outbox команд Runtime": [
            "attempt_id", "task_id", "rev", "gen", "op_id", "COMMIT", "unknown",
            "author_attempt_id", "provider_hint", "provider_hold",
        ],
        "Счётчики Task": [
            "false_done", "review_rejects", "stop_blocks", "replacements",
            "launch_failures", "aux_restarts",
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
        "launch_failures": ("успешный launch_ok", "infra_fixed"),
        "aux_restarts": ("вход в новый review/analysis subject",),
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
        if name == "aux_restarts" and "предел 3 после increment" not in clean(row.get("Область", "")).lower():
            problems.append("не указан предел aux_restarts в таблице счётчиков")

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
            if "отзывается" not in writes or "останавливается" not in writes:
                problems.append("review_ttl должен отозвать и остановить старый reviewer")
            if "aux_restarts >= 3" in guard:
                if "не назначать" not in writes or "infra_fixed" not in writes:
                    problems.append("review_ttl на пределе должен оставить Task held(infra) без нового reviewer")
            elif "новый reviewer" not in writes or "attempt_id" not in writes:
                problems.append("review_ttl ниже предела должен назначить нового reviewer attempt_id")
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
    if "provider_hint" not in md or "текст ошибки сам hold не создаёт" not in md.lower():
        problems.append("provider_hint должен оставаться информационным: текст ошибки сам Hold не создаёт")

    for row in rows_as_dicts(integration_table):
        if clean(row.get("Событие", "")) == "ok":
            writes = clean(row.get("Что пишется", ""))
            if "receipt/OID по step" not in writes or "только push_main" not in writes:
                problems.append("IntegrationStep.ok должен сохранять receipt по step; только push_main может завершить Task")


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


REDUCER_FIELDS = ("entity", "from", "event", "guard", "to")


def export_reducer_rows() -> set[tuple[str, str, str, str, str]]:
    root = Path(__file__).resolve().parents[3]
    with tempfile.TemporaryDirectory(prefix="swarm-reducer-") as build_dir:
        exported = subprocess.run(
            ["cargo", "run", "--locked", "--quiet", "-p", "eliot-core",
             "--example", "reducer_table", "--target-dir", build_dir],
            cwd=root, check=True, stdout=subprocess.PIPE, encoding="utf-8",
        )
    data = json.loads(exported.stdout)
    if not isinstance(data, list) or not data:
        raise ValueError("expected a nonempty JSON array")
    rows = set()
    for row in data:
        if (not isinstance(row, dict) or set(row) != set(REDUCER_FIELDS)
                or any(not isinstance(value, str) or not value.strip() for value in row.values())
                or row["entity"] not in ("Task", "Attempt")):
            raise ValueError(f"invalid transition row {row!r}")
        entry = tuple(row[field] for field in REDUCER_FIELDS)
        if entry in rows:
            raise ValueError(f"duplicate transition row {entry!r}")
        rows.add(entry)
    if {row[0] for row in rows} != {"Task", "Attempt"}:
        raise ValueError("expected transitions for Task and Attempt")
    return rows


def compare_reducer(transition_tables: dict[str, MarkdownTable | None], problems: list[str]) -> None:
    try:
        exported = export_reducer_rows()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        problems.append(f"Reducer table export failed: {error}")
        return

    implemented = {row[:3] for row in exported}
    documented = set()
    print("== Admission reducer")
    for entity in ("Task", "Attempt"):
        future = matched = 0
        for row in rows_as_dicts(transition_tables[entity]):
            event, guard, destination = row["Событие"], row["Условие"], row["В"]
            if destination == "игнор":
                continue
            label = REDUCER_LABEL.search(guard)
            guard = label[1] if label else guard
            for source in state_set(row["Из"]):
                pair = (entity, source, event)
                # An integration hold shares the held/cancel pair with ordinary
                # holds. Its pending-cancel branch belongs to the integrator.
                if (pair not in implemented and label is None) or (
                    pair == ("Task", "held", "cancel") and guard == "integration_owned"
                ):
                    future += 1
                    continue
                target = source if destination == "=" else destination
                entry = (*pair, guard, target)
                if entry in documented:
                    problems.append(f"Duplicate documented reducer row: {entry!r}")
                documented.add(entry)
                matched += entry in exported
        print(f"{entity}: {matched} matching rows, {future} not implemented yet (expanded by source state)")

    for rows, message in (
        (exported - documented, "Reducer row missing from automata.md"),
        (documented - exported, "Documented row differs from the reducer"),
    ):
        for entity, source, event, guard, target in sorted(rows):
            problems.append(f"{message}: {entity} {source} + {event} [{guard}] -> {target}")
    print("Guard labels are compared literally. Equal rows do not prove equal guard semantics.")


def main(path: str, reducer: bool = False) -> int:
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

    if reducer and not problems:
        compare_reducer(transition_tables, problems)

    print("== Автоматы")
    for name, state_count, row_count, machine_problems in results:
        print(f"{name}: состояний {state_count}, строк {row_count}, проблем {len(machine_problems)}")
    print(f"Counters: {len(counter_names)} fields verified; total transition rows {total}; проблем всего {len(problems)}")
    for problem in problems:
        print(f"  - {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Check the canonical state-machine tables.")
    parser.add_argument("path")
    parser.add_argument("--reducer", action="store_true", help="compare the compiled admission reducer")
    args = parser.parse_args()
    sys.exit(main(args.path, args.reducer))

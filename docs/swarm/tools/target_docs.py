"""Keep target contracts free of current Rust source locations.

Run from the repository root: python3 -I docs/swarm/tools/target_docs.py.
The scope is backlog stages 1..12, implementation Markdown, ARCHITECTURE.md,
and GRAPH.md. A single standalone Donor paragraph per implementation file may
name current paths and symbols. This is a focused guard over explicit file and
symbol evidence, not a complete parser for Rust identifiers or call graphs.
"""
import pathlib
import re
import sys
import tomllib

# Вывод в UTF-8 независимо от локали: `-I` отключает PYTHONUTF8, а cp1251/cp1252 в Windows
# не кодирует этот текст (в канале падает UnicodeEncodeError).
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="backslashreplace")

root = pathlib.Path.cwd()
docs = root / "docs" / "swarm"
IMPLEMENTATION = docs / "implementation"
STAGE_RE = re.compile(r"^#{2,3}\s+Этап\s+([0-9]+)\s*(?:\.|—|:|$)")
SECTION_RE = re.compile(r"^##\s")
RS_RE = re.compile(r"(?<![\w./-])(?:[A-Za-z0-9_.-]+/)*[A-Za-z0-9_.-]+\.rs(?:\b(?::[0-9]+(?:[-–][0-9]+)?)?)?")
DONOR_START_RE = re.compile(r"^(?:\*\*Донор:\*\*|Донор:)\s*")
DONOR_TOKEN_RE = re.compile(r"Донор:")
IDENT_RE = re.compile(r"(?<![\w:])(?:r#)?[A-Za-z_]\w*(?:::(?:r#)?[A-Za-z_]\w*)*(?![\w:])")
# The public CLI verb is distinct from the old Rust symbol named `save`.
SETTINGS_SAVE_CLI_RE = re.compile(r"(\bswarm (?:--data-dir \$\w+ )?settings )save(?=[\s`]|$)")
QUALIFIED_RE = re.compile(r"(?<![\w:])(?:crate|self|super|[A-Za-z_]\w*)(?:::[A-Za-z_]\w+)+(?![\w:])")
CODE_REF_RE = re.compile(r"^(.+\.rs):([1-9][0-9]*)(?:-([1-9][0-9]*))?$")
STAGE_FIELDS = {
    "Цель": re.compile(r"^\s*(?:[-*]\s*)?\*\*Цель\.\*\*"),
    "Что появляется": re.compile(r"^\s*(?:[-*]\s*)?\*\*Что появляется\.\*\*"),
    "Что удаляется": re.compile(r"^\s*(?:[-*]\s*)?\*\*Что удаляется\.\*\*"),
    "Критерии приёмки": re.compile(r"^\s*(?:[-*]\s*)?\*\*Критерии приёмки\.\*\*"),
    "Зависимости": re.compile(r"^\s*(?:[-*]\s*)?\*\*Зависимости\.\*\*"),
    "На реальной машине": re.compile(r"^\s*(?:[-*]\s*)?\*\*На реальной машине\.\*\*"),
}


def donor_lines(path, lines, errors):
    """Return lines belonging to the one permitted standalone donor paragraph."""
    paragraphs, start, current = [], None, []
    for i, line in enumerate(lines):
        if line.strip():
            if start is None:
                start = i
            current.append((i, line))
        elif current:
            paragraphs.append(current)
            current, start = [], None
    if current:
        paragraphs.append(current)

    donors = []
    for paragraph in paragraphs:
        first = paragraph[0][1].strip()
        has_marker = any(DONOR_TOKEN_RE.search(line) for _, line in paragraph)
        if not has_marker:
            continue
        if not DONOR_START_RE.match(first):
            errors.append(f"{path}:{paragraph[0][0] + 1}: Donor: must start a standalone paragraph")
            continue
        donors.append(paragraph)
    if len(donors) > 1:
        for paragraph in donors[1:]:
            errors.append(f"{path}:{paragraph[0][0] + 1}: more than one Donor: paragraph in this implementation block")
    return {i for paragraph in donors[:1] for i, _ in paragraph}


def selected_documents(errors):
    selected = [(docs / "ARCHITECTURE.md", False), (docs / "GRAPH.md", False)]
    selected.extend((p, True) for p in sorted(IMPLEMENTATION.rglob("*.md")))

    backlog = docs / "backlog.md"
    current_stage, stage_lines = None, []
    stage_counts = {}

    def flush_stage():
        if current_stage is not None and 1 <= current_stage <= 12:
            selected.append((backlog, False, current_stage, list(stage_lines)))

    for line_no, line in enumerate(backlog.read_text(encoding="utf-8").splitlines(), 1):
        m = STAGE_RE.match(line)
        if m:
            flush_stage()
            current_stage = int(m.group(1))
            stage_counts[current_stage] = stage_counts.get(current_stage, 0) + 1
            if stage_counts[current_stage] > 1:
                errors.append(f"{backlog.relative_to(root)}:{line_no}: duplicate stage heading {current_stage}")
            stage_lines = []
            continue
        if SECTION_RE.match(line):
            flush_stage()
            current_stage, stage_lines = None, []
            continue
        if current_stage is not None and 1 <= current_stage <= 12:
            stage_lines.append((line_no, line))
    flush_stage()
    for stage in range(1, 13):
        if stage_counts.get(stage, 0) == 0:
            errors.append(f"{backlog.relative_to(root)}: missing stage heading {stage}")
    return selected


def old_symbols():
    data = tomllib.loads((docs / "code-map.toml").read_text(encoding="utf-8"))
    result = set()
    for entry in data.get("entry", []):
        for symbol in entry.get("symbols", []):
            if isinstance(symbol, str) and symbol.strip():
                result.add(symbol.strip())
        for edit in entry.get("edits", []):
            if isinstance(edit, dict):
                for symbol in edit.get("symbols", []):
                    if isinstance(symbol, str) and symbol.strip():
                        result.add(symbol.strip())
                # Structured refs identify source lines independently of the
                # human-written `what` field. Retain qualified paths visible
                # at those exact locations, including edits in kept files.
                for ref in edit.get("refs", []):
                    m = CODE_REF_RE.fullmatch(ref) if isinstance(ref, str) else None
                    if not m:
                        continue
                    source = root / m.group(1)
                    if not source.is_file():
                        continue
                    lines = source.read_text(encoding="utf-8", errors="replace").splitlines()
                    first, last = int(m.group(2)), int(m.group(3) or m.group(2))
                    for line_no in range(first, min(last, len(lines)) + 1):
                        source_line = lines[line_no - 1]
                        for qualified in QUALIFIED_RE.finditer(source_line):
                            parts = qualified.group(0).removeprefix("r#").split("::")
                            result.update("::".join(parts[start:]) for start in range(len(parts) - 1))
    return sorted(result, key=lambda s: (-len(s), s))


def check_text(path, lines, allow_donor, symbols, errors, line_numbers=None):
    excluded = donor_lines(path, lines, errors) if allow_donor else set()
    for i, line in enumerate(lines):
        if i in excluded:
            continue
        line_no = line_numbers[i] if line_numbers is not None else i + 1
        normalized_line = line.replace("\\_", "_")
        for match in RS_RE.finditer(normalized_line):
            errors.append(f"{path}:{line_no}: current Rust source location in target contract: {match.group(0)}")
        tokens = set()
        for match in IDENT_RE.finditer(SETTINGS_SAVE_CLI_RE.sub(r"\1", normalized_line)):
            token = match.group(0).removeprefix("r#")
            parts = [part.removeprefix("r#") for part in token.split("::")]
            tokens.update("::".join(parts[start:]) for start in range(len(parts)))
        for symbol in symbols:
            normalized = symbol.removeprefix("r#")
            if "::" in normalized:
                if normalized in tokens:
                    errors.append(f"{path}:{line_no}: old code symbol in target contract: {symbol}")
            elif normalized in tokens:
                errors.append(f"{path}:{line_no}: old code symbol in target contract: {symbol}")


def check_stage_sections(path, stage, body, errors):
    positions = []
    for label, pattern in STAGE_FIELDS.items():
        matches = [(i, pattern.match(line)) for i, line in enumerate(body) if pattern.match(line)]
        if not matches:
            errors.append(f"{path} (stage {stage}): missing stage section: {label}")
        elif len(matches) > 1:
            errors.append(f"{path} (stage {stage}): duplicate stage section: {label}")
        positions.extend((i, label, match.end()) for i, match in matches)
    positions.sort()
    for number, (start, label, prefix_end) in enumerate(positions):
        end = positions[number + 1][0] if number + 1 < len(positions) else len(body)
        for i in range(start + 1, end):
            if re.match(r"^#{1,6}\s", body[i]):
                end = i
                break
        content = "\n".join([body[start][prefix_end:], *body[start + 1:end]])
        content = re.sub(r"<!--[\s\S]*?-->", "", content)
        content = re.sub(r"^\s*[-*]\s+\[[ xX]\]\s*", "", content, flags=re.MULTILINE)
        if not re.search(r"[^\W_]", content, re.UNICODE):
            errors.append(f"{path} (stage {stage}): empty stage section: {label}")


def main():
    errors = []
    symbols = old_symbols()
    for item in selected_documents(errors):
        if len(item) == 2:
            path, allow_donor = item
            check_text(path.relative_to(root), path.read_text(encoding="utf-8").splitlines(), allow_donor, symbols, errors)
        else:
            path, _, stage, content = item
            body = [line for _, line in content]
            check_stage_sections(path.relative_to(root), stage, body, errors)
            check_text(f"{path.relative_to(root)} (stage {stage})", [line for _, line in content], False, symbols,
                       errors, [line_no for line_no, _ in content])
    for error in errors:
        print("ОШИБКА:", error)
    print(f"target-doc guard: {'провал' if errors else 'ok'} ({len(errors)} ошибок; известных символов {len(symbols)})")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())

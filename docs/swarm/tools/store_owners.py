"""Check the Store table registry against SQL literals and the Git baseline."""

import argparse
from collections import defaultdict
import io
from pathlib import Path, PurePosixPath
import posixpath
import re
import subprocess
import sys
import tarfile
import tomllib


STORE = Path("crates/eliot-store")
DAEMON = Path("crates/eliot-daemon")
REGISTRY = Path("docs/swarm/tools/store-owners.toml")
NAME = r"[a-z_][a-z_0-9]*"
MODULE = re.compile(r"src/(?:[A-Za-z_][A-Za-z_0-9]*/)*[A-Za-z_][A-Za-z_0-9]*\.rs")

# Migration-only helpers outside schema.rs. Shared runtime helpers still count.
MIGRATION_HELPERS = {
    "src/auth_login.rs": {"migrate_auth_login", "migrate_auth_login_unknown"},
    "src/capacity.rs": {"create_store_identity_tx", "migrate_reservations_tx"},
    "src/failed_custody.rs": {"migrate_failed_custody"},
    "src/organization/membership.rs": {"refresh", "membership_index_migration"},
    "src/provider_holds.rs": {"migrate_legacy_holds"},
}

# These retained tables have no direct Rust production DML. The last three
# are projections maintained by triggers installed during migration.
WITHOUT_DIRECT_WRITER = {
    "git_checkpoint_intents": "src/schema.rs",  # Retained for compatible rollback.
    "checkpoint_restore_intents": "src/schema.rs",  # Retained for legacy reset custody and rollback.
    "agent_result_reads": "src/schema.rs",
    # Pre-cutover automation tables remain available for historical readback.
    "assignment_waits": "src/schema.rs",
    "paused_assignment_timers": "src/schema.rs",
    "rule_key_usage": "src/schema.rs",
    "rule_once_keys": "src/schema.rs",
    "rule_state": "src/schema.rs",
    "timers": "src/schema.rs",
    "assignment_legacy_floors": "src/assignment.rs",
    "repeat_failure_alerts": "src/schema.rs",
    "goal_check_history": "src/schema.rs",  # Historical Agent Goal check timing.
    "schema_migrations": "src/schema.rs",
    "store_identity": "src/capacity.rs",
    "git_work_task_revisions": "src/work_truth/task_records.rs",
    "mail_notice_revision": "src/coordination.rs",
    "organization_membership": "src/organization.rs",
}

RUST_PART = re.compile(
    r'//[^\n]*|/\*|(?P<raw>(?<!\w)(?:br|cr|r)(?P<hash>#{0,255})")'
    r'|"(?:\\[\s\S]|[^"\\])*"|\'(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|.)|[^\'\\\n])\''
)
RUST_ESCAPE = re.compile(r'\\(?:\n\s*|x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)')
RUST_COMMENT_BOUNDARY = re.compile(r"/\*|\*/")
TEST_ATTRIBUTE = re.compile(r"#\s*\[\s*(?:test|(?:tokio\s*::\s*test)(?:\([^\]]*\))?|cfg\s*\(\s*test\s*\))\s*\]")
ITEM_START = re.compile(r"[^{};]*[;{]")
FUNCTION = re.compile(r"\bfn\s+(\w+)\s*(?:<[^{};]*?>)?\s*\(")
INCLUDE = re.compile(r"\binclude_str\s*!\s*\(\s*$")
DELETE_TEMPLATE = "DELETE FROM {table} WHERE {column} IN (SELECT id FROM deleted_agents)"
DELETE_LOOP = re.compile(r"\bfor\s*\(\s*table\s*,\s*column\s*\)\s*in\s*\[([^\]]*)\]\s*\{")
DELETE_PAIR = re.compile(r'\s*\(\s*"(' + NAME + r')"\s*,\s*"(' + NAME + r')"\s*\)\s*,?')

SQL_COMMENT = r"--[^\n]*|/\*[\s\S]*?\*/"
SQL_QUOTED = r"""'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`|\[[^\]]*\]"""
SQL_LITERAL_OR_COMMENT = re.compile(rf"{SQL_QUOTED}|(?P<comment>{SQL_COMMENT})")
IDENT = rf"(?:{NAME}|{SQL_QUOTED}|\{{[^}}]*\}})"
TABLE = rf"{IDENT}(?:\s*\.\s*{IDENT})?"
TABLE_PARTS = re.compile(rf"(?:(?P<schema>{IDENT})\s*\.\s*)?(?P<name>{IDENT})", re.I)
SQL_START = re.compile(
    r"\s*(?:CREATE|ALTER|DROP|INSERT|UPDATE|DELETE|REPLACE|WITH|SELECT|"
    r"PRAGMA|BEGIN|COMMIT)\b", re.I
)
CONFLICT = r"(?:OR\s+(?:ROLLBACK|ABORT|FAIL|IGNORE|REPLACE)\s+)?"
SQL_OPERATIONS = re.compile(
    rf"\b(?:CREATE\s+(?P<temp>TEMP(?:ORARY)?\s+)?(?:VIRTUAL\s+)?TABLE\s+"
    rf"(?:IF\s+NOT\s+EXISTS\s+)?(?P<create>{TABLE})|"
    rf"DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?P<drop>{TABLE})|"
    rf"ALTER\s+TABLE\s+(?P<rename>{TABLE})\s+RENAME\s+TO\s+(?P<new_name>{IDENT})|"
    rf"(?:INSERT\s+{CONFLICT}INTO|REPLACE\s+INTO|DELETE\s+FROM)\b\s*(?P<write>{TABLE})?|"
    rf"(?P<update_clause>(?:DO|AFTER|BEFORE|INSTEAD\s+OF)\s+UPDATE\b)|"
    rf"UPDATE\s+{CONFLICT}(?P<update>{TABLE})"
    rf"(?:\s+AS\s+{IDENT})?(?=\s+SET\b|\s*$)|UPDATE\s*(?=$))|"
    rf"(?P<quoted>{SQL_QUOTED})", re.I
)


def decode_escape(match):
    value = match[0][1:]
    if value.startswith("x"):
        return chr(int(value[1:], 16))
    if value.startswith("u{"):
        return chr(int(value[2:-1].replace("_", ""), 16))
    return {"\n": "", "n": "\n", "r": "\r", "t": "\t", "0": "\0"}.get(value[0], value)


def rust_literals(source):
    """Keep code offsets and line numbers while extracting decoded literals."""
    code, literals, offset = [], [], 0
    while match := RUST_PART.search(source, offset):
        start, end = match.span()
        code.append(source[offset:start])
        if match[0] == "/*":
            depth = 1
            while depth:
                boundary = RUST_COMMENT_BOUNDARY.search(source, end)
                if boundary is None:
                    raise ValueError("unclosed Rust block comment")
                depth += 1 if boundary[0] == "/*" else -1
                end = boundary.end()
        elif match["raw"]:
            closing = '"' + match["hash"]
            stop = source.find(closing, end)
            if stop < 0:
                raise ValueError("unclosed Rust raw string")
            literals.append((start, source[end:stop]))
            end = stop + len(closing)
        elif match[0].startswith('"'):
            literals.append((start, RUST_ESCAPE.sub(decode_escape, match[0][1:-1])))
        code.append(re.sub(r"[^\n]", " ", source[start:end]))
        offset = end
    code.append(source[offset:])
    return "".join(code), literals


def block_end(code, opening):
    depth = 0
    for brace in re.finditer(r"[{}]", code[opening:]):
        depth += 1 if brace[0] == "{" else -1
        if depth == 0:
            return opening + brace.end()
    raise ValueError("unclosed Rust block")


def test_items(path, code):
    for attr in TEST_ATTRIBUTE.finditer(code):
        item = ITEM_START.match(code, attr.end())
        if item is None:
            continue
        if item[0].endswith("{"):
            yield (attr.start(), block_end(code, item.end() - 1)), None
        elif module := re.search(r"\bmod\s+(\w+)\s*;$", item[0]):
            parent = path.parent if path.stem in {"lib", "mod"} else path.with_suffix("")
            yield None, parent / module[1]


def delete_tables(path, source, code, start, sql):
    if path != "src/agent_lifecycle.rs" or sql != DELETE_TEMPLATE:
        return ()
    function = next((fn for fn in FUNCTION.finditer(code) if fn[1] == "delete_tree_tx"), None)
    if function is None:
        return ()
    body = ITEM_START.match(code, function.end())
    if body is None or not body[0].endswith("{"):
        return ()
    for loop in DELETE_LOOP.finditer(code, body.end(), block_end(code, body.end() - 1)):
        if not loop.end() <= start < block_end(code, loop.end() - 1):
            continue
        pairs = source[loop.start(1):loop.end(1)]
        tables = [match[1] for match in DELETE_PAIR.finditer(pairs)]
        if tables and not DELETE_PAIR.sub("", pairs).strip():
            return tables
    return ()


def table_parts(token):
    if token is None or "{" in token:
        return None, None
    parsed = TABLE_PARTS.fullmatch(token)
    schema, name = (value.strip("'\"`[]").lower() if value else None for value in parsed.groups())
    return schema, name if re.fullmatch(NAME, name) else None


def analyze(files):
    """Return live tables, production writer locations and unparsed SQL."""
    sources = {path: rust_literals(data) for path, data in files.items()
               if path.startswith("src/") and path.endswith(".rs")}
    if not sources:
        raise ValueError("missing Store Rust source")
    test_spans, test_modules = {}, set()
    for path, (code, _) in sources.items():
        spans = test_spans[path] = []
        for span, module in test_items(PurePosixPath(path), code):
            if span:
                spans.append(span)
            else:
                test_modules.add(module.as_posix())

    created, retired, temporary = set(), set(), set()
    writes, errors = defaultdict(dict), []
    for path, (code, literals) in sources.items():
        if any(path == module + ".rs" or path.startswith(module + "/")
               for module in test_modules):
            continue
        migrations = []
        for function in FUNCTION.finditer(code):
            if function[1] in MIGRATION_HELPERS.get(path, ()):
                item = ITEM_START.match(code, function.end())
                if item and item[0].endswith("{"):
                    migrations.append((item.end(), block_end(code, item.end() - 1)))
        for start, sql in literals:
            if any(begin <= start < end for begin, end in test_spans[path]):
                continue
            location = f"{path}:{files[path].count(chr(10), 0, start) + 1}"
            if sql.endswith(".sql") and INCLUDE.search(code[max(0, start - 128):start]):
                include = posixpath.normpath(posixpath.join(posixpath.dirname(path), sql))
                if include not in files:
                    errors.append(f"{location}: SQL include not found: {include}")
                    continue
                sql = files[include]
            normalized = SQL_LITERAL_OR_COMMENT.sub(lambda m: " " if m["comment"] else m[0], sql)
            if not SQL_START.match(normalized):
                continue
            ddl = {}
            for op in SQL_OPERATIONS.finditer(normalized):
                for action in ("create", "drop", "rename", "new_name"):
                    if token := op[action]:
                        schema, name = table_parts(token)
                        if name is None:
                            errors.append(f"{location}: unparsed table DDL: {token}")
                        elif op["temp"] or schema == "temp":
                            if action == "create":
                                temporary.add(name)
                        else:
                            ddl[name] = action in {"create", "new_name"}
                if (op["quoted"] or op["update_clause"]
                        or any(op[action] for action in ("create", "drop", "rename", "new_name"))
                        or path == "src/schema.rs"
                        or any(begin <= start < end for begin, end in migrations)):
                    continue
                token = op["write"] or op["update"]
                _, name = table_parts(token)
                tables = (name,) if name else delete_tables(path, files[path], code, start, sql)
                if not tables:
                    errors.append(f"{location}: unparsed dynamic writer: {op[0].strip()}")
                for table in tables:
                    writes[table].setdefault(path, location)
            # Rebuild batches retire their scratch name and keep the restored
            # name. Drops outside a rebuild retire names from older batches.
            created.update(name for name, present in ddl.items() if present)
            retired.update(name for name, present in ddl.items() if not present)
    live = created - retired
    return live, {table: locations for table, locations in writes.items()
                  if table in live or table not in temporary}, errors


def load_registry(data, label):
    records = tomllib.loads(data)
    if set(records) != {"table"} or not isinstance(records["table"], list):
        raise ValueError(f"{label}: expected [[table]] entries")
    tables = {}
    for record in records["table"]:
        if not isinstance(record, dict) or set(record) != {"name", "owner", "legacy_writers", "callers"}:
            raise ValueError(f"{label}: expected name, owner, legacy_writers, callers")
        name, owner = record["name"], record["owner"]
        if not isinstance(name, str) or not re.fullmatch(NAME, name) or name in tables:
            raise ValueError(f"{label}: invalid or duplicate table name {name!r}")
        if not isinstance(owner, str) or not MODULE.fullmatch(owner):
            raise ValueError(f"{label}: {name}: invalid owner {owner!r}")
        for key in ("legacy_writers", "callers"):
            paths = record[key]
            if (not isinstance(paths, list)
                    or any(not isinstance(path, str) or not MODULE.fullmatch(path) for path in paths)
                    or len(paths) != len(set(paths))):
                raise ValueError(f"{label}: {name}: invalid or duplicate {key} paths")
        if owner in record["legacy_writers"]:
            raise ValueError(f"{label}: {name}: owner is also a legacy writer")
        tables[name] = record
    return tables


def worktree_sources():
    return {path.relative_to(STORE).as_posix(): path.read_text(encoding="utf-8-sig")
            for pattern in ("src/**/*.rs", "migrations/**/*.sql") for path in sorted(STORE.glob(pattern))}


def base_sources(commit):
    prefix = STORE.as_posix() + "/"
    data = subprocess.check_output(["git", "archive", "--format=tar", commit, STORE.as_posix()])
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
        return {member.name.removeprefix(prefix): archive.extractfile(member).read().decode("utf-8-sig")
                for member in archive if member.isfile() and member.name.startswith(
                    (prefix + "src/", prefix + "migrations/"))
                and member.name.endswith((".rs", ".sql"))}


def validate(tables, sources, live, writes):
    errors = [f"missing live table in store-owners.toml: {table}" for table in sorted(live - tables.keys())]
    errors += [f"table is not in the live Store schema: {table}" for table in sorted(tables.keys() - live)]
    for table, locations in sorted(writes.items()):
        record = tables.get(table)
        declared = {record["owner"], *record["legacy_writers"]} if record and table in live else set()
        for path, location in sorted(locations.items()):
            if path not in declared:
                errors.append(f"{location}: unregistered production writer for table {table}")
    for table, record in sorted(tables.items()):
        owner, legacy = record["owner"], set(record["legacy_writers"])
        actual = writes.get(table, {})
        if owner not in sources:
            errors.append(f"{table}: owner module does not exist: {owner}")
        elif owner not in actual and (actual or WITHOUT_DIRECT_WRITER.get(table) != owner):
            errors.append(f"{table}: {owner} is not the production writer")
        for path in sorted(legacy - actual.keys()):
            errors.append(f"{table}: remove stale legacy writer {path}")
        for path in record["callers"]:
            if not (DAEMON / path).is_file():
                errors.append(f"{table}: daemon caller module does not exist: {path}")
    return errors


def baseline_errors(tables, writes, ref):
    path = REGISTRY.as_posix()
    commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", f"{ref}^{{commit}}"], text=True, encoding="utf-8"
    ).strip()
    listing = subprocess.check_output(["git", "ls-tree", commit, "--", path])
    errors = []
    if listing:
        raw = subprocess.check_output(["git", "show", f"{commit}:{path}"], text=True, encoding="utf-8")
        base = load_registry(raw, f"base {commit}:{path}")
        old_live = base.keys()
        allowed = {table: set(record["legacy_writers"]) for table, record in base.items()}
    else:
        print(f"Initial Store ownership baseline from source at {commit}")
        old_live, old_writes, source_errors = analyze(base_sources(commit))
        if source_errors:
            return [f"base {commit}: {error}" for error in source_errors]
        allowed = {table: set(locations) for table, locations in old_writes.items() if len(locations) > 1}
        # No established owner exists to compare on first fixation. A table
        # may only retain multiple writers if all of them existed on base.
        for table, record in tables.items():
            owner = record["owner"]
            if record["legacy_writers"] and owner not in old_writes.get(table, {}):
                errors.append(f"new owner in initial multi-writer baseline: {table} / {owner}")
    for table, record in sorted(tables.items()):
        if table not in old_live and not writes.get(table):
            errors.append(f"new live table {table} requires a production owner")
        for path in sorted(set(record["legacy_writers"]) - allowed.get(table, set())):
            errors.append(f"new legacy writer relative to {ref}: {table} / {path}")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True)
    args = parser.parse_args()
    try:
        data = load_registry(REGISTRY.read_text(encoding="utf-8"), REGISTRY.as_posix())
        sources = worktree_sources()
        live, writes, errors = analyze(sources)
        errors.extend(validate(data, sources, live, writes))
        errors.extend(baseline_errors(data, writes, args.base))
    except (OSError, ValueError, subprocess.CalledProcessError, tarfile.TarError) as error:
        print(f"store_owners.py: {error}", file=sys.stderr)
        return 2
    for error in errors:
        print(f"store_owners.py: {error}")
    print(f"Store tables: {len(live)}, legacy writer pairs: "
          f"{sum(len(record['legacy_writers']) for record in data.values())}")
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())

"""Textual cycles between top-level Rust modules; no macro/cfg type resolution.

scc.py <src-dir> [limit] [--json] [--revision <git-ref>]
A revision reads tracked source from Git without creating another worktree.
Exit 1: cycle exceeds limit; exit 2: invalid input/source.
"""
import argparse
import io
import json
import pathlib
import re
import subprocess
import sys
import tarfile

# Вывод в UTF-8 независимо от локали: `-I` отключает PYTHONUTF8, а cp1251/cp1252 в Windows
# не кодирует этот текст (в канале падает UnicodeEncodeError).
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="backslashreplace")

RAW_START = re.compile(r'(?:br|cr|r)(#{0,255})"')
CHAR_LITERAL = re.compile(r"'(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|.)|[^'\\\n])'")


def rust_sources(src, revision):
    if revision is None:
        if not src.is_dir():
            raise ValueError(f"src-dir не существует: {src}")
        return {
            p.relative_to(src).as_posix(): p.read_text(encoding="utf-8-sig", errors="replace")
            for p in sorted(src.rglob("*.rs"))
        }
    root = pathlib.Path(subprocess.check_output(
        ["git", "rev-parse", "--show-toplevel"], text=True, encoding="utf-8").strip())
    rel = src.resolve().relative_to(root.resolve()).as_posix()
    commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", f"{revision}^{{commit}}"], text=True, encoding="utf-8").strip()
    tree = subprocess.check_output(["git", "cat-file", "-t", f"{commit}:{rel}"], text=True, encoding="utf-8").strip()
    if tree != "tree":
        raise ValueError(f"src-dir в {revision} не является каталогом: {rel}")
    archive = subprocess.check_output(["git", "archive", "--format=tar", commit, "--", rel])
    prefix = rel.rstrip("/") + "/"
    result = {}
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as files:
        for member in files:
            if not member.isfile() or not member.name.startswith(prefix) or not member.name.endswith(".rs"):
                continue
            stream = files.extractfile(member)
            if stream is None:
                raise ValueError(f"не удалось прочитать {member.name} из {revision}")
            result[member.name[len(prefix):]] = stream.read().decode("utf-8-sig", errors="replace")
    return result


def modpath(name):
    parts = list(pathlib.PurePosixPath(name).parts)
    stem = parts[-1].removesuffix(".rs")
    return parts[:-1] + ([] if stem in ("mod", "lib", "main") else [stem])


def strip_non_code(text):
    """Blank Rust comments and literals without joining surrounding tokens."""
    out, i = [], 0
    while i < len(text):
        start = i
        if text.startswith("//", i):
            end = text.find("\n", i + 2)
            i = len(text) if end < 0 else end
        elif text.startswith("/*", i):
            depth, i = 1, i + 2
            while i < len(text) and depth:
                if text.startswith("/*", i):
                    depth += 1
                    i += 2
                elif text.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if depth:
                raise ValueError("незакрытый block comment")
        else:
            raw = RAW_START.match(text, i)
            character = CHAR_LITERAL.match(text, i)
            if raw is not None:
                closing = '"' + raw.group(1)
                end = text.find(closing, raw.end())
                if end < 0:
                    raise ValueError("незакрытый raw string")
                i = end + len(closing)
            elif character is not None:
                i = character.end()
            elif text[i] == '"':
                i += 1
                while i < len(text):
                    if text[i] == "\\":
                        i += 2
                    elif text[i] == '"':
                        i += 1
                        break
                    else:
                        i += 1
                else:
                    raise ValueError("незакрытая строка")
            else:
                out.append(text[i])
                i += 1
                continue
        out.append(re.sub(r"[^\n]", " ", text[start:i]))
    return "".join(out)


def braced(text, start):
    depth, i, out, cur = 0, start, [], ""
    while i < len(text):
        c = text[i]
        if c == "{":
            depth += 1
            if depth == 1:
                i += 1
                continue
        elif c == "}":
            depth -= 1
            if depth == 0:
                out.append(cur)
                return out
        if depth == 1 and c == ",":
            out.append(cur)
            cur = ""
        elif depth >= 1:
            cur += c
        i += 1
    return out


def targets(text, path):
    text = strip_non_code(text)
    identifier = r"(?:r#)?([A-Za-z_][A-Za-z_0-9]*)"
    found = set(re.findall(r"\bcrate\s*::\s*" + identifier, text))
    for m in re.finditer(r"\bcrate\s*::\s*\{", text):
        for item in braced(text, m.end() - 1):
            name = re.match(r"\s*" + identifier, item)
            if name:
                found.add(name.group(1))
    if len(path) == 1:
        found |= set(re.findall(r"\bsuper\s*::\s*" + identifier, text))
        for m in re.finditer(r"\bsuper\s*::\s*\{", text):
            for item in braced(text, m.end() - 1):
                name = re.match(r"\s*" + identifier, item)
                if name:
                    found.add(name.group(1))
    return found


def analyze(sources):
    paths = {name: modpath(name) for name in sources}
    mods = {path[0] for path in paths.values() if path}
    unsupported = [name for name in mods if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name)]
    if unsupported:
        raise ValueError("неподдерживаемые имена верхнеуровневых модулей: " + ", ".join(sorted(unsupported)))
    edges = {m: set() for m in mods}
    for name, text in sources.items():
        path = paths[name]
        if path:
            edges[path[0]].update(targets(text, path) & (mods - {path[0]}))
    idx, low, stack, active, components = {}, {}, [], set(), []
    sys.setrecursionlimit(max(10000, len(mods) * 2 + 100))

    def visit(v):
        idx[v] = low[v] = len(idx)
        stack.append(v)
        active.add(v)
        for w in sorted(edges[v]):
            if w not in idx:
                visit(w)
                low[v] = min(low[v], low[w])
            elif w in active:
                low[v] = min(low[v], idx[w])
        if low[v] == idx[v]:
            component = []
            while True:
                w = stack.pop()
                active.remove(w)
                component.append(w)
                if w == v:
                    break
            if len(component) >= 2:
                components.append(sorted(component))

    for v in sorted(mods):
        if v not in idx:
            visit(v)
    components.sort()
    return {
        "modules": len(mods),
        "edges": sum(map(len, edges.values())),
        "max_cycle": max(map(len, components), default=0),
        "cycles": components,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("src", type=pathlib.Path)
    parser.add_argument("limit", nargs="?", type=int, default=10**9)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--revision")
    args = parser.parse_args()
    if args.limit < 0:
        parser.error("предел цикла не может быть отрицательным")
    try:
        result = analyze(rust_sources(args.src, args.revision))
    except (OSError, ValueError, subprocess.CalledProcessError, tarfile.TarError) as error:
        print(f"scc.py: {error}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(result, ensure_ascii=False))
    else:
        print(f"модулей {result['modules']}, рёбер {result['edges']}, самый большой цикл {result['max_cycle']}")
        for cycle in result["cycles"]:
            print("  " + ", ".join(cycle))
    return int(result["max_cycle"] > args.limit)


if __name__ == "__main__":
    sys.exit(main())

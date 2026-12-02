"""Workspace dependency boundaries, including aliases and target-specific sections.

Usage: deps.py <repository-root>. Exit 1: forbidden edge; exit 2: invalid manifest.
Ordinary dev-edges are excluded; single-owner external crates include dev-edges.
"""
import argparse
import glob
import pathlib
import sys
import tomllib

# Вывод в UTF-8 независимо от локали: `-I` отключает PYTHONUTF8, а cp1251/cp1252 в Windows
# не кодирует этот текст (в канале падает UnicodeEncodeError).
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="backslashreplace")

CORE = {"eliot", "eliot-core", "eliot-store", "eliot-plugin", "eliot-daemon", "eliot-client", "swarm-desktop"}
ROOTS = {"eliot"}
ALLOWED = {
    "eliot-core": set(),
    "eliot-store": {"eliot-core"},
    "eliot-plugin": {"eliot-core"},
    "eliot-client": {"eliot-core"},
    "plugin": {"eliot-core", "eliot-plugin"},
    "eliot-daemon": {"eliot-core", "eliot-store", "eliot-plugin", "eliot-client"},
    "swarm-desktop": {"eliot-core", "eliot-client"},
}
ONLY_IN = {"rusqlite": {"eliot-store"}}


def manifest(directory):
    return tomllib.loads((directory / "Cargo.toml").read_text(encoding="utf-8-sig"))


def table(value, name):
    if not isinstance(value, dict):
        raise ValueError(f"{name}: ожидалась таблица")
    return value


def package_name(alias, dependency, workspace):
    if isinstance(dependency, str):
        return alias
    spec = table(dependency, f"dependency {alias}")
    if "workspace" in spec:
        if spec["workspace"] is not True or alias not in workspace:
            raise ValueError(f"dependency {alias}: неразрешимое workspace dependency")
        inherited = workspace[alias]
        if isinstance(inherited, str):
            inherited = {}
        inherited = table(inherited, f"workspace.dependencies.{alias}")
        if "workspace" in inherited:
            raise ValueError(f"workspace.dependencies.{alias}: рекурсивное наследование")
        spec = dict(inherited, **{k: v for k, v in spec.items() if k != "workspace"})
    name = spec.get("package", alias)
    if not isinstance(name, str) or not name:
        raise ValueError(f"dependency {alias}: неверное имя package")
    return name


def collect(root):
    ws = table(manifest(root).get("workspace"), "workspace")
    members = ws.get("members")
    excluded = ws.get("exclude", [])
    if not isinstance(members, list) or not isinstance(excluded, list) or any(
            not isinstance(x, str) or not x for x in members + excluded):
        raise ValueError("workspace.members/exclude: ожидался список непустых путей")
    workspace = table(ws.get("dependencies", {}), "workspace.dependencies")
    exclusions = {pathlib.Path(p).resolve() for pattern in excluded for p in glob.glob(str(root / pattern))}
    directories = set()
    for pattern in members:
        found = {pathlib.Path(p).resolve() for p in glob.glob(str(root / pattern))}
        if not found:
            raise ValueError(f"workspace member не найден: {pattern}")
        directories.update(found - exclusions)
    crates, dev = {}, {}
    for directory in sorted(directories):
        m = manifest(directory)
        name = table(m.get("package"), f"{directory}: package").get("name")
        if not isinstance(name, str) or not name:
            raise ValueError(f"{directory}: неверное имя workspace package")
        if name in crates:
            raise ValueError(f"повтор workspace package: {name}")
        targets = table(m.get("target", {}), f"{name}: target")
        sections = [m] + [table(value, f"{name}: target.{key}") for key, value in targets.items()]
        production, development = set(), set()
        for section in sections:
            for kind, destination in (("dependencies", production), ("build-dependencies", production),
                                      ("dev-dependencies", development)):
                for alias, spec in table(section.get(kind, {}), f"{name}: {kind}").items():
                    destination.add(package_name(alias, spec, workspace))
        crates[name], dev[name] = production, development
    return crates, dev


def violations(crates, dev):
    local = set(crates)
    plugins = local - CORE

    def group(name):
        return "plugin" if name in plugins else name

    bad = set()
    for name, dependencies in crates.items():
        if name not in ROOTS:
            for dependency in dependencies & local:
                if group(dependency) not in ALLOWED.get(group(name), set()):
                    bad.add(f"запрещено: {name} -> {dependency}")
        for external, owners in ONLY_IN.items():
            if external in dependencies | dev[name] and name not in owners:
                bad.add(f"запрещено: {name} -> {external} (разрешено только {', '.join(sorted(owners))})")
    return sorted(bad)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=pathlib.Path)
    args = parser.parse_args()
    try:
        crates, dev = collect(args.root)
        bad = violations(crates, dev)
    except (OSError, ValueError, tomllib.TOMLDecodeError) as error:
        print(f"deps.py: {error}", file=sys.stderr)
        return 2
    if bad:
        print("\n".join(bad))
    print(f"крейтов {len(crates)}, запрещённых рёбер {len(bad)}")
    return int(bool(bad))


if __name__ == "__main__":
    sys.exit(main())

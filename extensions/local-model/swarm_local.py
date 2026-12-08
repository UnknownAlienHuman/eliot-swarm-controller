#!/usr/bin/env python3
"""Swarm owner extension for a local Basalt model server.

Run as `swarm extension run local -- <command>`, or directly:
    python -I swarm_local.py --config FILE <command>
Commands: status, up, down, restart, doctor, harness {opencode,claude,qwen-code}, check.
Standard library only; Python 3.9+.
"""
import argparse
import csv
import glob
import io
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections import deque

WIN = os.name == "nt"
EXIT_OK, EXIT_FAIL, EXIT_DOWN, EXIT_WAIT = 0, 1, 3, 5
STATE_EXIT = {"ready": EXIT_OK, "loading": EXIT_WAIT, "down": EXIT_DOWN, "not_ready": EXIT_FAIL}
UNKNOWN = "unknown"
NO_WINDOW = subprocess.CREATE_NO_WINDOW if WIN else 0
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # localhost never via proxy
PS_PROCS = ("Get-CimInstance Win32_Process | Select-Object ProcessId,ParentProcessId,ExecutablePath,CommandLine"
            " | ConvertTo-Json -Compress")
CONFIG_ARG = re.compile(r'--config(?:=|\s+)(?:"([^"]+)"|([^\s"]+))')
PROBLEM_RULES = [
    ("oom", r"out of memory|cuda error|\boom\b", "raise vram-reserve-mib or lower max-running/max-context"),
    ("ssd", r"experts on ssd", "RAM budget too small: lower ram-reserve-mib or free RAM"),
    ("virtualalloc", r"virtualalloc", 'needs the "Lock pages in memory" privilege; harmless, 4 KiB pages are used'),
    ("stall", r"\bstall", "engine heartbeat stopped; raise stall-seconds or report the request"),
    ("error", r"traceback|error", "unexpected error in log; see the line"),
]
CHECK_TOOLS = [{"type": "function", "function": {
    "name": "read_file", "description": "Read a text file and return its content",
    "parameters": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]}}}]
CHECK_FILE = "api=7443\nadmin=9100\n"


def sh(args, timeout=30):
    """Run a helper command with no console window. Returns (returncode or None, stdout, stderr)."""
    try:
        p = subprocess.run(args, capture_output=True, text=True, errors="replace", timeout=timeout,
                           creationflags=NO_WINDOW)
    except (OSError, subprocess.SubprocessError) as e:
        return None, "", str(e)
    return p.returncode, p.stdout, p.stderr


def http(method, url, timeout, body=None, headers=None):
    """(http_status, parsed_body) or (None, error_text) when no response arrives."""
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with OPENER.open(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8") or "null")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")
    except (OSError, ValueError) as e:
        return None, str(e)


def dig(d, *keys, default=UNKNOWN):
    for k in keys:
        if not isinstance(d, dict) or d.get(k) is None:
            return default
        d = d[k]
    return d


def pair(a, b, unit):
    return UNKNOWN if a == UNKNOWN and b == UNKNOWN else f"{a} / {b} {unit}"


# ---------- config ----------

def load_config(path):
    with open(path, encoding="utf-8") as f:
        cfg = json.load(f)
    for key in ("exe", "config", "log_dir"):
        if not cfg.get(key):
            raise ValueError(f"missing '{key}'")
    cfg.setdefault("backend", "basalt")
    cfg.setdefault("load_timeout_s", 300)
    cfg.setdefault("output_limit", 32768)
    cfg.setdefault("swarm_profile", "opencode-basalt")
    return cfg


def basalt_settings(cfg):
    with open(cfg["config"], encoding="utf-8") as f:
        bc = json.load(f)
    server = bc.get("server") or {}
    model = (bc.get("models") or [{}])[0]
    fields = {"alias": "alias", "max_context": "max-context", "max_running": "max-running", "kv": "kv",
              "conversation_cache_mib": "conversation-cache-mib", "vram_reserve_mib": "vram-reserve-mib",
              "ram_reserve_mib": "ram-reserve-mib", "stall_seconds": "stall-seconds"}
    out = {k: model.get(v, UNKNOWN) for k, v in fields.items()}
    out.update(host=server.get("host", "127.0.0.1"), port=int(server.get("port", 8080)))
    return out


# ---------- processes, ports, GPU ----------

def processes():
    """List of (pid, ppid, exe path, command line); empty when the process table cannot be read."""
    if WIN:
        rc, out, _ = sh(["powershell", "-NoProfile", "-Command", PS_PROCS], 60)
        try:
            data = json.loads(out) if rc == 0 and out.strip() else []
        except ValueError:
            return []
        data = [data] if isinstance(data, dict) else data
        return [(int(p["ProcessId"]), int(p.get("ParentProcessId") or 0), p.get("ExecutablePath") or "",
                 p.get("CommandLine") or "") for p in data]
    result = []
    for entry in glob.glob("/proc/[0-9]*"):
        try:
            path = os.readlink(os.path.join(entry, "exe"))
            with open(os.path.join(entry, "stat")) as f:
                ppid = int(f.read().rsplit(")", 1)[1].split()[1])
            with open(os.path.join(entry, "cmdline"), "rb") as f:
                cmdline = f.read().replace(b"\0", b" ").decode("utf-8", "replace")
        except (OSError, ValueError, IndexError):
            continue
        result.append((int(os.path.basename(entry)), ppid, path, cmdline))
    return result


def pid_alive(pid):
    """Cheap single-pid liveness: on Windows tasklist echoes the pid back, elsewhere os.kill(pid, 0)."""
    if WIN:
        _, out, _ = sh(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"])
        return any(len(row) > 1 and row[1] == str(pid) for row in csv.reader(io.StringIO(out)))
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def serves_config(exe, cmdline, want_exe, want_cfg):
    """True when this process belongs to the server started from the configured file: the launcher
    `<exe> serve --config <file>`, or this install's Python server wrapper; both carry the config path."""
    if want_cfg not in {os.path.normcase(os.path.abspath(m.group(1) or m.group(2)))
                        for m in CONFIG_ARG.finditer(cmdline)}:
        return False
    if exe and os.path.normcase(os.path.abspath(exe)) == want_exe:
        return "serve" in cmdline.split()
    return "serve.server" in cmdline and want_exe in os.path.normcase(cmdline.replace("/", "\\"))


def instance_pids(cfg, bs):
    """(pids, problem, note) of the configured instance: the process tree that serves this config.

    The launcher and the install's Python server wrapper carry the config path in their command
    line; everything below them in the process tree (the engine included) belongs to the instance.
    Ownership is checked against the listener on the configured port: a listener outside the
    instance is reported in `note` and left alone; a listener with no instance behind it, or
    several instance trees for one config, is a `problem` and stops nothing. `pids` is empty when
    no instance runs and `problem` is None.
    """
    want_exe = os.path.normcase(os.path.abspath(cfg["exe"]))
    want_cfg = os.path.normcase(os.path.abspath(cfg["config"]))
    procs = processes()
    by_pid = {pid: ppid for pid, ppid, _, _ in procs}
    children = {}
    for pid, ppid, _, _ in procs:
        children.setdefault(ppid, []).append(pid)
    matches = {pid for pid, _, exe, cmdline in procs if serves_config(exe, cmdline, want_exe, want_cfg)}
    roots = sorted(pid for pid in matches if by_pid.get(pid) not in matches)
    trees = []
    for root in roots:
        members, stack = {root}, [root]
        while stack:
            for child in children.get(stack.pop(), ()):
                if child not in members:
                    members.add(child)
                    stack.append(child)
        trees.append(members)
    lst = port_listener(bs["port"])
    if len(trees) > 1:
        return [], (f"ambiguous: {len(trees)} process trees serve {cfg['config']} "
                    f"(roots {', '.join(map(str, roots))}); nothing stopped"), None
    if not trees:
        if lst:
            return [], (f"port {bs['port']} is held by PID {lst[0]} ({lst[1]}), which is not a "
                        f"process of this config; nothing stopped"), None
        return [], None, None
    note = None
    if lst and lst[0] not in trees[0]:
        note = (f"port {bs['port']} is held by PID {lst[0]} ({lst[1]}), outside this "
                "instance; it is left alone")
    return sorted(trees[0]), None, note


def server_pids(cfg, bs):
    """The configured instance's process pids; empty when no instance runs (see instance_pids)."""
    return instance_pids(cfg, bs)[0]


def port_listener(port):
    """(pid, image) of the process listening on the TCP port, or None."""
    if WIN:
        _, out, _ = sh(["netstat", "-ano", "-p", "TCP"])
        pid = next((int(p[4]) for p in (ln.split() for ln in out.splitlines())
                    if len(p) == 5 and p[0] == "TCP" and p[3] == "LISTENING"
                    and p[1].rsplit(":", 1)[-1] == str(port)), None)
        if pid is None:
            return None
        _, img, _ = sh(["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"])
        row = next(csv.reader(io.StringIO(img)), [])
        return pid, (row[0] if row and not row[0].startswith("INFO") else UNKNOWN)
    _, out, _ = sh(["ss", "-ltnp"])
    for line in out.splitlines():
        m = re.search(r'users:\(\("([^"]+)",pid=(\d+)', line) if re.search(r":%d\s" % port, line) else None
        if m:
            return int(m.group(2)), m.group(1)
    return None


def gpu_info():
    """Rows of nvidia-smi fields, or None when nvidia-smi is absent."""
    rc, out, _ = sh(["nvidia-smi", "--query-gpu=name,driver_version,memory.used,memory.total,utilization.gpu",
                     "--format=csv,noheader"])
    if rc != 0:
        return None
    return [[c.strip() for c in ln.split(",")] for ln in out.splitlines() if ln.strip()]


def newest(pattern):
    files = glob.glob(pattern)
    return max(files, key=os.path.getmtime) if files else None


def engine_log_path(stdout_path):
    """The engine log the server named at start; else the newest one in Basalt's cache folder."""
    try:
        with open(stdout_path, encoding="utf-8", errors="replace") as f:
            for line in f:
                m = re.search(r"\[server\] engine log: (.+)$", line)
                if m:
                    return m.group(1).strip()
    except (OSError, TypeError):
        pass
    return newest(os.path.join(os.path.expanduser("~"), ".cache", "basalt", "*", "engine.log"))


def tail(path, n):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return [ln.rstrip("\r\n") for ln in deque(f, maxlen=n)]
    except (OSError, TypeError):
        return None


# ---------- server state ----------

def probe(bs, want_status=True):
    base = f"http://{bs['host']}:{bs['port']}"
    st = {"url": base, "state": "down", "health": {}, "status": {}}
    code, health = http("GET", base + "/health", 3)
    if code is None:
        return st
    st["health"] = health if isinstance(health, dict) else {}
    h = st["health"]
    if h.get("loading"):
        st["state"] = "loading"
    elif h.get("status") == "ok" and h.get("loaded"):
        st["state"] = "ready"
    else:
        st["state"] = "not_ready"
    if want_status:
        code, status = http("GET", base + "/v1/status", 10)
        if code == 200 and isinstance(status, dict):
            st["status"] = status
    return st


def summarize(st):
    s, h = st["status"], st["health"]
    return {
        "url": st["url"], "state": st["state"],
        "model": dig(s, "model", default=dig(h, "model")),
        "context": dig(s, "context", "native"), "kv_ceiling": dig(s, "context", "elastic_kv_ceiling"),
        "running": dig(s, "concurrency", "running"), "queued": dig(s, "concurrency", "queued"),
        "max": dig(s, "concurrency", "serving"), "preemptions": dig(s, "concurrency", "preemptions"),
        "gpu": pair(dig(s, "machine", "gpu", "used_mib"), dig(s, "machine", "gpu", "total_mib"), "MiB"),
        "ram": pair(dig(s, "machine", "ram", "used_gib"), dig(s, "machine", "ram", "total_gib"), "GiB"),
    }


def print_block(sm, pids):
    rows = [("url", sm["url"]), ("model", sm["model"]), ("state", sm["state"]),
            ("context", f"{sm['context']} (KV ceiling {sm['kv_ceiling']})"),
            ("slots", f"running {sm['running']} / queued {sm['queued']} / max {sm['max']}"),
            ("preemptions", sm["preemptions"]), ("gpu", sm["gpu"]), ("ram", sm["ram"]),
            ("server pids", ", ".join(map(str, pids)) or "none")]
    for k, v in rows:
        print(f"{k:<12} {v}")


def build_report(cfg, bs, lines):
    st = probe(bs)
    sm = summarize(st)
    lst = port_listener(bs["port"])
    pids, problem, note = instance_pids(cfg, bs)
    stdout_path = newest(os.path.join(cfg["log_dir"], "serve-*.log"))
    engine_path = engine_log_path(stdout_path)
    logs = {"stdout": {"path": stdout_path, "tail": tail(stdout_path, lines) if stdout_path else None},
            "engine": {"path": engine_path, "tail": tail(engine_path, lines) if engine_path else None}}
    state = st["state"]
    problems = []
    if problem:
        problems.append(("identity", problem,
                         "resolve which process tree serves this config; down stops nothing until it is clear"))
    elif note:
        problems.append(("port", note, "stop the outside process holding the port, or change server.port "
                         "and the Swarm profile base_url"))
    elif state == "down" and lst:
        problems.append(("port", f"port {bs['port']} held by PID {lst[0]} ({lst[1]}), not answering as this server",
                         "stop that process, or change server.port and the Swarm profile base_url"))
    elif state == "down":
        problems.append(("down", "server is down", "run up"))
    elif state == "loading":
        problems.append(("loading", "model is still loading", "wait, then rerun status"))
    elif state == "not_ready":
        problems.append(("not ready", "server answers but the model is not loaded",
                         "check the engine log; restart if it stays so"))
    if isinstance(sm["preemptions"], int) and sm["preemptions"] > 0:
        problems.append(("preemptions", f"{sm['preemptions']} preemptions", "lower max-running"))
    seen = set()
    for name in ("stdout", "engine"):
        for line in logs[name]["tail"] or []:
            for kind, rx, hint in PROBLEM_RULES:
                if re.search(rx, line, re.I):
                    if (kind, line) not in seen:
                        seen.add((kind, line))
                        problems.append((kind, line[:240], hint))
                    break
    ok = state == "ready" and not problems
    return {
        "ok": ok, "verdict": "OK" if ok else f"PROBLEMS: {len(problems)}", "status": sm,
        "server_pids": pids,
        "listener": {"pid": lst[0], "image": lst[1]} if lst else None,
        "gpu": gpu_info(),
        "config": {"exe": cfg["exe"], "config": cfg["config"], "log_dir": cfg["log_dir"],
                   "output_limit": cfg["output_limit"], **bs},
        "logs": logs,
        "problems": [{"kind": k, "text": t, "hint": h} for k, t, h in problems],
    }


def print_report(rep):
    print("== server")
    print_block(rep["status"], rep["server_pids"])
    print("== process and port")
    lst = rep["listener"]
    print(f"  port {rep['config']['port']} listener: "
          f"{'PID %d (%s)' % (lst['pid'], lst['image']) if lst else 'none'}")
    print("== gpu")
    if rep["gpu"] is None:
        print("  nvidia-smi not available")
    for row in rep["gpu"] or []:
        print("  " + " | ".join(row))
    print("== config")
    for k, v in rep["config"].items():
        print(f"  {k}: {v}")
    print("== logs")
    for name in ("stdout", "engine"):
        lg = rep["logs"][name]
        print(f"  {name}: {lg['path'] or 'not found'}")
        for line in lg["tail"] or []:
            print("    " + line[:300])
    print("== problems")
    if not rep["problems"]:
        print("  none")
    for pr in rep["problems"]:
        print(f"  [{pr['kind']}] {pr['text']}\n      -> {pr['hint']}")
    print("verdict: " + rep["verdict"])


# ---------- lifecycle ----------

def spawn(cfg):
    """Start the server in the background. On Windows it gets its own hidden console, which its Python and
    engine children inherit (DETACHED_PROCESS would make each console child open a visible window), and it
    leaves the caller's Job when allowed, so an Agent's exit does not kill a shared server."""
    os.makedirs(cfg["log_dir"], exist_ok=True)
    log_path = os.path.join(cfg["log_dir"], time.strftime("serve-%Y%m%d-%H%M%S.log"))
    cwd = os.path.dirname(os.path.dirname(os.path.abspath(cfg["exe"])))
    # `swarm extension run` withholds the profile variables (they select harness credential stores);
    # the server only needs its home for its cache folder, which Python derives from HOMEDRIVE/HOMEPATH.
    env = dict(os.environ)
    if WIN and "USERPROFILE" not in env and os.path.expanduser("~") != "~":
        env["USERPROFILE"] = os.path.expanduser("~")
    flags = [0]
    if WIN:
        base = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
        flags = [base | subprocess.CREATE_BREAKAWAY_FROM_JOB, base]
    with open(log_path, "ab") as log:
        for i, flag in enumerate(flags):
            try:
                proc = subprocess.Popen([cfg["exe"], "serve", "--config", cfg["config"]], cwd=cwd, env=env,
                                        stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                        creationflags=flag, close_fds=True)
                break
            except PermissionError:
                if i + 1 == len(flags):
                    raise
                print("note: the caller's Job forbids breakaway; the server stops when that Job ends")
    return proc, log_path


def cmd_up(cfg, bs, no_wait):
    st = probe(bs)
    if st["state"] == "ready":
        print_block(summarize(st), server_pids(cfg, bs))
        return EXIT_OK
    proc = None
    if st["state"] == "down":
        lst = port_listener(bs["port"])
        if lst:
            print(f"port {bs['port']} is held by PID {lst[0]} ({lst[1]}), not this server; "
                  "stop it or change server.port and the Swarm profile base_url")
            return EXIT_FAIL
        proc, log_path = spawn(cfg)
        print(f"started PID {proc.pid}, log {log_path}")
    else:
        print(f"server already answers and is {st['state']}; waiting")
    if no_wait:
        return EXIT_WAIT
    deadline = time.monotonic() + cfg["load_timeout_s"]
    while True:
        st = probe(bs)
        if st["state"] == "ready":
            print_block(summarize(st), server_pids(cfg, bs))
            return EXIT_OK
        if proc is not None and proc.poll() is not None:
            print(f"server process exited early (code {proc.returncode}); doctor report:")
            print_report(build_report(cfg, bs, 60))
            return EXIT_FAIL
        if time.monotonic() >= deadline:
            print(f"not ready after {cfg['load_timeout_s']} s (state {st['state']}); doctor report:")
            print_report(build_report(cfg, bs, 60))
            return EXIT_WAIT
        print(f"  {st['state']}...")
        time.sleep(2)


def stop_tree(pids):
    if WIN:
        for pid in pids:
            sh(["taskkill", "/PID", str(pid), "/T", "/F"])
        return
    children = {}
    for pid, ppid, _, _ in processes():
        children.setdefault(ppid, []).append(pid)
    victims, stack = set(), list(pids)
    while stack:
        pid = stack.pop()
        if pid not in victims:
            victims.add(pid)
            stack.extend(children.get(pid, []))
    for pid in victims:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass


def cmd_down(cfg, bs):
    pids, problem, note = instance_pids(cfg, bs)
    if problem:
        print(problem)
        return EXIT_FAIL
    if note:
        print(f"note: {note}")
    if not pids:
        print(f"not running: no process serves {cfg['config']}")
        return EXIT_OK
    print(f"stopping the instance of {cfg['config']}: pids {', '.join(map(str, pids))}")
    stop_tree(pids)
    wait, deadline = 15, time.monotonic() + 15
    alive = set(pids)
    while alive:
        alive = {pid for pid in alive if pid_alive(pid)}
        if not alive:
            break
        if time.monotonic() >= deadline:
            print(f"still running after {wait} s: pids {', '.join(map(str, sorted(alive)))}; not stopped")
            return EXIT_FAIL
        time.sleep(1)
    st = probe(bs, want_status=False)
    if st["state"] == "down":
        print("stopped; every instance process exited and /health unreachable")
        return EXIT_OK
    print(f"instance processes exited, but {st['url']} still answers (state {st['state']}); port not free")
    return EXIT_FAIL


# ---------- harness ----------

def toml_profile(name, p):
    lp = p["local_provider"]
    m = lp["models"][0]
    efforts = f', efforts = {json.dumps(m["efforts"])}' if m.get("efforts") else ""
    return (f'[profiles.{name}]\nharness = "{p["harness"]}"\nmodel = "{p["model"]}"\n'
            f'[profiles.{name}.local_provider]\nid = "{lp["id"]}"\npackage = "{lp["package"]}"\n'
            f'base_url = "{lp["base_url"]}"\n'
            f'models = [{{ id = "{m["id"]}", context_limit = {m["context_limit"]}, '
            f'output_limit = {m["output_limit"]}{efforts} }}]')


def apply_profile(cfg, name, profile):
    # Under `swarm extension run` the CLI cannot find the default data dir (LOCALAPPDATA is withheld).
    data_dir = ["--data-dir", cfg["swarm_data_dir"]] if cfg.get("swarm_data_dir") else []
    rc, out, err = sh(["swarm", "settings", "read", "--json", *data_dir], 60)
    try:
        data = json.loads(out) if rc == 0 else None
        revision, profiles = data["revision"], data["sections"]["profiles"]
    except (ValueError, KeyError, TypeError):
        print(f"swarm settings read failed: {(err or out).strip()}")
        return EXIT_FAIL
    profiles[name] = profile
    body = {"expected_revision": revision, "sections": {"profiles": profiles}, "client": "cli"}
    fd, path = tempfile.mkstemp(prefix="swarm-local-profiles-", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(body, f)
        for extra in (["--dry-run"], []):
            rc, out, err = sh(["swarm", "settings", "save", path, *extra, *data_dir], 120)
            print(f"$ swarm settings save {' '.join(extra)}".rstrip())
            print((out + err).strip())
            if rc != 0:
                return EXIT_FAIL
        return EXIT_OK
    finally:
        os.remove(path)


def cmd_harness(cfg, bs, args):
    url = f"http://{bs['host']}:{bs['port']}"
    alias, ctx, out = bs["alias"], bs["max_context"], cfg["output_limit"]
    if alias == UNKNOWN or not isinstance(ctx, int):
        print("alias or max-context missing from the Basalt config")
        return EXIT_FAIL
    if args.target == "claude":
        env = [("ANTHROPIC_BASE_URL", url), ("ANTHROPIC_AUTH_TOKEN", "local"), ("ANTHROPIC_MODEL", alias),
               ("ANTHROPIC_DEFAULT_HAIKU_MODEL", alias), ("CLAUDE_CODE_SUBAGENT_MODEL", alias),
               ("CLAUDE_CODE_MAX_CONTEXT_TOKENS", ctx), ("CLAUDE_CODE_MAX_OUTPUT_TOKENS", out),
               ("ENABLE_TOOL_SEARCH", "false"), ("CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS", "1")]
        for k, v in env:
            print(f'$env:{k} = "{v}"' if WIN else f"export {k}={shlex.quote(str(v))}")
        print("# Swarm does not manage the Claude Code route yet.")
        return EXIT_OK
    if args.target == "qwen-code":
        entry = {"id": alias, "baseUrl": url + "/v1", "wireApi": "chat-completions",
                 "generationConfig": {"contextWindowSize": ctx}, "samplingParams": {"max_tokens": out}}
        print("# modelProviders.openai[0]")
        print(json.dumps(entry, indent=2))
        return EXIT_OK
    name, backend = cfg["swarm_profile"], cfg["backend"]
    model = {"id": alias, "context_limit": ctx, "output_limit": out}
    if cfg.get("efforts"):
        model["efforts"] = cfg["efforts"]  # needs a Swarm release whose local_provider accepts efforts
    profile = {"harness": "opencode", "model": f"{backend}/{alias}",
               "local_provider": {"id": backend, "package": "@ai-sdk/openai-compatible", "base_url": url + "/v1",
                                  "models": [model]}}
    print(toml_profile(name, profile))
    print(f'\nlaunch: swarm launch --profile {name} --workspace <dir> -- "<task>"')
    return apply_profile(cfg, name, profile) if args.apply else EXIT_OK


# ---------- qualification ----------

def chat(base, alias, messages):
    body = {"model": alias, "messages": messages, "tools": CHECK_TOOLS,
            "reasoning_effort": "low", "max_tokens": 2048}
    t0 = time.monotonic()
    code, resp = http("POST", base + "/v1/chat/completions", 600, body, {"X-Session-Id": "swarm-local-check"})
    return code, resp, time.monotonic() - t0


def first_message(resp):
    try:
        return resp["choices"][0]["message"]
    except (KeyError, IndexError, TypeError):
        return None


def cmd_check(bs):
    st = probe(bs, want_status=False)
    if st["state"] != "ready":
        print(f"check: FAIL: server is {st['state']} (run status)")
        return EXIT_FAIL
    base, alias = st["url"], bs["alias"]
    messages = [{"role": "user",
                 "content": "Read config/ports.txt with the read_file tool, then reply with the API port number."}]
    code, resp, _ = chat(base, alias, messages)
    msg = first_message(resp) if code == 200 else None
    if msg is None:
        print(f"check: FAIL: round 1 HTTP {code}: {str(resp)[:200]}")
        return EXIT_FAIL
    call = next((c for c in msg.get("tool_calls") or [] if dig(c, "function", "name") == "read_file"), None)
    if call is None:
        print(f"check: FAIL: no read_file tool call; reply: {str(msg.get('content'))[:200]}")
        return EXIT_FAIL
    messages.append({**msg, "role": "assistant"})  # keeps reasoning_content and tool_calls
    messages.append({"role": "tool", "tool_call_id": call.get("id"), "content": CHECK_FILE})
    code, resp, dt = chat(base, alias, messages)
    if code != 200 or not isinstance(resp, dict):
        print(f"check: FAIL: round 2 HTTP {code}: {str(resp)[:200]}")
        return EXIT_FAIL
    answer = str((first_message(resp) or {}).get("content") or "")
    usage = resp.get("usage") or {}
    tps = dig(resp, "timings", "predicted_per_second")
    if tps == UNKNOWN and dt > 0 and usage.get("completion_tokens"):
        tps = f"{usage['completion_tokens'] / dt:.1f} (wall clock)"
    ok = "7443" in answer
    print(("check: PASS" if ok else "check: FAIL: answer lacks 7443"))
    print(f"  tool call: read_file {dig(call, 'function', 'arguments', default='')}")
    print(f"  prompt tokens: {dig(usage, 'prompt_tokens')}  cached: "
          f"{dig(usage, 'prompt_tokens_details', 'cached_tokens', default=dig(usage, 'cached_tokens'))}")
    print(f"  decode tok/s: {tps}")
    print(f"  answer: {answer[:200]!r}")
    return EXIT_OK if ok else EXIT_FAIL


# ---------- entry ----------

def main(argv=None):
    ap = argparse.ArgumentParser(prog="swarm_local.py", description="Local Basalt model server for Swarm.")
    ap.add_argument("--config", help="path to the extension config JSON")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="one compact status block").add_argument("--json", action="store_true")
    sub.add_parser("up", help="start the server and wait until ready").add_argument("--no-wait", action="store_true")
    sub.add_parser("down", help="stop the configured instance's processes")
    sub.add_parser("restart", help="down, then up")
    p = sub.add_parser("doctor", help="report for the Owner or an Agent")
    p.add_argument("--json", action="store_true")
    p.add_argument("--lines", type=int, default=60)
    p = sub.add_parser("harness", help="how to point a harness at this server")
    p.add_argument("target", choices=["opencode", "claude", "qwen-code"])
    p.add_argument("--apply", action="store_true", help="opencode only: save the profile into Swarm settings")
    sub.add_parser("check", help="one real tool-call round trip")
    args = ap.parse_args(argv)

    path = args.config or os.environ.get("SWARM_LOCAL_MODEL_CONFIG") or \
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "local-model.json")
    try:
        cfg = load_config(path)
        bs = basalt_settings(cfg)
    except (OSError, ValueError, KeyError) as e:
        print(f"config error: {path}: {e}")
        return EXIT_FAIL

    if args.cmd == "status":
        st = probe(bs)
        pids, problem, note = instance_pids(cfg, bs)
        sm = summarize(st)
        if args.json:
            out = {"summary": sm, "server_pids": pids}
            if problem:
                out["problem"] = problem
            if note:
                out["note"] = note
            print(json.dumps(out, indent=2))
        else:
            print_block(sm, pids)
            if problem:
                print(f"problem: {problem}")
            if note:
                print(f"note: {note}")
        return STATE_EXIT[st["state"]]
    if args.cmd == "up":
        return cmd_up(cfg, bs, args.no_wait)
    if args.cmd == "down":
        return cmd_down(cfg, bs)
    if args.cmd == "restart":
        rc = cmd_down(cfg, bs)
        return rc if rc != EXIT_OK else cmd_up(cfg, bs, False)
    if args.cmd == "doctor":
        rep = build_report(cfg, bs, max(1, args.lines))
        if args.json:
            print(json.dumps(rep, indent=2))
        else:
            print_report(rep)
        return EXIT_OK if rep["ok"] else EXIT_FAIL
    if args.cmd == "harness":
        if args.apply and args.target != "opencode":
            print("--apply is supported for opencode only")
            return EXIT_FAIL
        return cmd_harness(cfg, bs, args)
    return cmd_check(bs)


if __name__ == "__main__":
    sys.exit(main())

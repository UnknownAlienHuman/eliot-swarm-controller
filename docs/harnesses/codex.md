# Codex app-server

Eliot starts the installed Codex executable with `app-server --listen stdio://`.
The [adapter contract](../swarm/implementation/plugins/codex.md) lists the RPCs.
Use `codex app-server generate-json-schema --experimental --out DIR` to inspect
the local schema. Codex handles sign-in; Eliot never reads its login files.

## First useful path

1. Check `swarm harnesses`, `swarm models --harness codex` and `swarm quota --harness codex`.
2. Run `swarm launch --profile NAME --workspace PATH "prompt"`.
   Check the returned Agent with `swarm show ID` and `swarm result ID`.
3. Use `swarm send` for a new turn, `swarm steer` or active-turn injection for an
   in-flight turn, and `swarm interrupt` to interrupt it. Answer an open request
   with `swarm approve`, `swarm deny` or `swarm answer`.
4. `swarm compact` compacts an idle thread. `swarm stop` ends the process;
   `swarm resume` continues the same thread. The daemon can reconnect to
   a surviving Runtime without sending its prompt again.

## Project trust on private stands

Use a fresh scratch checkout and a read-only profile for a smoke test.
Direct profiles use the existing native login and a private SQLite directory,
not a private login. Codex may persist rollouts under its home and update
project trust for writable workspaces. Proxy stands isolate both directories.
See [private stands](../spec/api.md).

### Headless Windows daemon

An unpinned Codex profile resolves the native executable from the daemon
process PATH at each qualification and launch, so both see the same
executable. A daemon started over SSH inherits a minimal PATH: put the
standalone Codex executable on that daemon PATH and keep the profile
without `cmd`. A pinned versioned package path goes stale on every app
update and fails closed until the pin is updated or omitted. App execution
alias directories stay excluded from the managed child PATH, so a
packaged-only install is not a supported headless setup.

### Commits in a managed worktree

The native sandbox protects Git metadata, so a linked worktree cannot commit by default.
The daemon passes [`commit_roots`](../spec/coordination.md#agent-switch-implemented), and
the adapter maps them to `sandbox_workspace_write.writable_roots` on start and
resume and adds them to the runtime workspace roots on resume. These are directory permissions, not a
restriction to a particular Git command or ref.

### Eliot MCP bridge

Each controlled Agent generation receives one generated server named
`eliot_swarm_<start-command-ulid>`, using the existing authenticated loopback bridge
when its URL is available, no HTTP proxy is configured, and the Agent token is already
in the daemon-provided native launch environment. Codex then uses native streamable
HTTP with `ELIOT_AGENT_TOKEN` as its bearer token environment reference and the exact
Agent id and generation in request headers.
Codex uses the daemon-provided scoped launch environment; the token is never written
into config or argv. Shell access follows the existing
`pass_agent_identity_to_shell` policy. If the listener is absent, a proxy is configured,
or the native environment lacks the token, Codex uses the private stdio server.

Tasks use a dedicated Attempt-scoped bridge. The Task thread receives reporting
instructions, Stop and PostCompact hooks on Windows, and the managed MCP tools.
The bridge checks the calling thread, not the inherited shell identity.

### Worker MCP policy

`minimal` includes the managed server and servers named in `mcp_allow`.
`inherit` retains native servers. Both suppress Owner Swarm transports.
The adapter reads the effective server and plugin configuration with
`config/read` and reports the thread-scoped inventory for minimal profiles.
Project instructions remain native to Codex; `project_doc_max_bytes`
controls their budget. Owner rules are developer instructions. The Agent's
`eliot-swarm` skill root is supplied by `skills/extraRoots/set`.

## Usage attribution

Each turn uses the difference between the latest cumulative counters and
the starting baseline (first total minus first response). Context occupancy
and the context limit are separate from expenditure. Native children report
their own model and counters; `native_subagents = "deny"` disables delegation.
A configured collaboration mode carries its own model and reasoning settings.
The optional cyber access program must be advertised by the selected model.

## Ad-hoc launch

`swarm launch --harness codex [--model M] [--effort E] [--cmd PATH] --workspace W "prompt"`
is Owner-only and freezes a profile-equivalent snapshot from safe defaults
(`workspace-write`, `never`, explicit MCP `inherit`, empty `pass_env`, default scratch,
no child allow-list) plus flags. An omitted `--model` selects the native
`model/list` default entry (`isDefault`); an omitted `--effort` preserves the
native default and reports the effective readback. An unavailable requested
model fails without substitution. An omitted profile `cmd` and an omitted
ad-hoc `--cmd` use the same installed `codex` lookup. Discovery freezes the
selected executable for that launch generation; explicit `--cmd PATH` is the
Owner's one-launch override. `swarm models --harness codex` returns the live
native catalogue.

## Shell identity and command-guard limits

A profile with `approval_policy = "never"` does not ask Eliot for command
approvals. When `pass_agent_identity_to_shell` is false, the thread shell
filters exclude Agent credentials without removing them from managed MCP.

## Access levels (`--access ask|auto|full`)

The snapshot uses the profile names below; effective settings report the
native names from `harness.codex.dictionaries`:
`ask` is `approval_policy=on-request` + `workspace-write` (tool calls produce
pending requests decided with `swarm approve`/`deny`); `auto` is
`approval_policy=never` + `workspace-write`; `full` is
`approval_policy=never` + `danger-full-access`, exactly the current
full-access profiles. Implementation:
[`crates/eliot-daemon/src/adhoc.rs`](../../crates/eliot-daemon/src/adhoc.rs)
(`apply_adhoc_access`).

# Codex app-server

Current harness; see [L2](../roadmap.md#l2--first-useful-harness-codex-with-luna).
Use `plugins/codex`, Rust/built-in, with one plugin/app-server process per controlled
Agent generation.

## Historical verification on Codex 0.161.0

On 2026-10-27, the Windows smoke with Codex 0.161.0 and actual `gpt-6-luna`
completed three native turns: generation 1 created `hello.txt` containing `hello`
and appended `world`; after an exact graceful stop, resume kept the same `native_ref`
in generation 2, which returned exactly `helloworld`. No old turns were replayed.
Live watch observed all three turn results. Final Agent stop and daemon drain succeeded.

Both generations verified provider `openai`, effort `medium` (`effort_verified=true`),
sandbox `workspaceWrite`, and approval policy `never`. Persisted events included five
messages, two tool starts, two tool completions, and three turn completions.

Three further native control exercises passed on 2026-10-27 with Codex 0.161.0,
`gpt-6-luna` and effort `medium`:

- With approval policy `on-request`, two callbacks were observed. Steer and approve
  reached `applied`; retrying the same approval mutation ID returned retained `applied`
  without a second native write. Interrupt while the second callback was pending
  ended the native turn as interrupted and cleared pending requests.
- Deny reached `applied`, the final reply was `DECLINED`, and the denied command did
  not execute.
- With `collaboration_mode = "plan"` and read-only permissions, native
  `request_user_input` opened a question. A reply containing an unoffered question ID
  was rejected; answering the offered question with `Continue` reached `applied`,
  followed by final reply `ACK`.

All three ended with the Agent stopped, daemon exited and sources closed/healthy
(`closed`/`ok`), with zero gaps, duplicate native IDs or workspace files.
File-change approval was not live exercised; file-change requests carrying `grantRoot`
remain unsupported. Full L7 qualification remains pending.
[Roadmap](../roadmap.md) owns milestone status.

In that 0.161.0 verification, a stopped test thread with no turns returned
`thread not loaded` from `thread/read` and `thread/turns/list`; a retained thread with
a completed turn remained readable as `notLoaded`. Resume requires that exact native
readback. An unavailable empty subject fails without creating a replacement thread;
the managed-worktree resume exercise uses a completed turn before stopping.

## Sources

Checked against official documentation on 2026-10-27:

- [app-server transport, initialization, methods and schema generation](https://learn.chatgpt.com/docs/app-server);
- [available model names and rollout caveats](https://learn.chatgpt.com/docs/models);
- [upstream protocol definitions](https://github.com/openai/codex/tree/main/codex-rs/app-server-protocol/src).

The current adapter uses the installed Codex 0.167.1 generated schema for wire
names. Generate it once for the version being integrated and update it when the
version changes:

```text
codex app-server generate-json-schema --out <temporary-schema-directory>
```

Use typed messages for the implemented methods. Do not import the Codex harness/model
loop or make its unstable types part of `eliot-core`.

## Project trust on private stands

In installed Codex 0.167.1 (`rust-v0.167.1`, revision `0a94398fa60c`),
`thread/start` attempts to save `[projects.'<path>']` with `trust_level = "trusted"`
when the request supplies a `cwd`, the project has no explicit trust level, and
the effective config has a project. An explicit `untrusted` level also suppresses
the automatic write. The write targets the resolved Git trust
root or the effective `cwd`, using `CODEX_HOME/config.toml`. Effective disabled
(`danger-full-access`) and external sandboxes qualify. A managed sandbox qualifies
when it can write `cwd`, as with effective `workspace-write`. Effective read-only
does not qualify. Approval policy is independent, so `never` with a writable
`cwd` still permits the write. [Trust decision and reload](https://github.com/openai/codex/blob/0a94398fa60c4fac0e7659e4213a0a36e613dd46/codex-rs/app-server/src/request_processors/thread_processor.rs#L1455-L1530) · [Config write](https://github.com/openai/codex/blob/0a94398fa60c4fac0e7659e4213a0a36e613dd46/codex-rs/core/src/config/edit.rs#L743-L786)

An explicit trust entry can be supplied without persistence using a process
`-c` override for the `projects` table or a `projects` map in `thread/start.config`.
The request entries join the CLI overrides before project trust is resolved.
Put the path inside the table or map as a single key. The CLI override builder
splits dotted override keys. [Request overlay](https://github.com/openai/codex/blob/0a94398fa60c4fac0e7659e4213a0a36e613dd46/codex-rs/app-server/src/config_manager.rs#L695-L719) · [Trust-layer precedence](https://github.com/openai/codex/blob/0a94398fa60c4fac0e7659e4213a0a36e613dd46/codex-rs/config/src/loader/mod.rs#L343-L386) · [Override keys](https://github.com/openai/codex/blob/0a94398fa60c4fac0e7659e4213a0a36e613dd46/codex-rs/config/src/overrides.rs#L9-L25)

[Private stands](../spec/api.md#cli) keep the Owner's native Codex home for
ordinary launches and pin the effective SQLite root to the stand before
metadata reads and Agent startup. Adopted proxy profiles use the stand's
private Codex home as well. Codex v0.174.0 stores native rollout files under
`CODEX_HOME/sessions`, so direct-login stands share that rollout location with
the Owner's CLI. The read-only sandbox used for stand qualification suppresses
Codex's automatic trust write.
[Codex SQLite config](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/config/src/config_toml.rs#L352-L359) · [Rollout location](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/rollout/src/recorder.rs#L1587-L1607)

## First useful path

Use an existing authenticated `CODEX_HOME` and a disposable existing workspace.
No proxy, native Goal, subagent, worktree creation or transcript handoff is needed yet.
Codex owns sign-in through its native CLI; Swarm neither probes login status nor
reads or copies Codex credential files.

1. Spawn `codex app-server --listen stdio://` inside Agent custody and start its reader.
   The Windows plugin and app-server use redirected stdin, stdout, and stderr.
   Each starts with `CREATE_NO_WINDOW`, which gives ordinary tool children a
   windowless console to inherit. The generation Job retains custody of the
   process tree.
2. Send `initialize`, await success, then send `initialized`.
3. Read paginated `model/list`. Select the explicitly configured Luna model and an
   effort supported by that response. Apply the frozen profile effort on start and
   resume. Do not silently substitute another model/account.
4. `thread/start` without a prompt establishes the thread; commit `session.ready`.
5. Submit the linked input with `turn/start`; record the exact returned/notified turn
   id. Input application and terminal turn result are separate facts.
6. Stream text/tool/request events, answer exact native requests, and commit final text
   before the terminal turn. Expose the result through the existing CLI.

Official docs currently name Luna `gpt-6-luna`; availability depends on account/client.
Use that id only if the selected account's catalogue accepts it. This is configuration,
not a hardcoded alias in the plugin. No paid probe or alternate billing route is invented
when the requested model is unavailable.

Example Eliot config in `<data_dir>/config.toml`, using the smoke's effort and policy:

```toml
[profiles.codex-luna]
harness = "codex"
model = "gpt-6-luna"
effort = "medium"
permissions = "workspace-write"
approval_policy = "never"
pass_env = ["CODEX_HOME"]
```

### Cyber access programs

An optional Codex profile may set `cyber_access_program` to one of the exact
native values `standard`, `daybreakBlue`, or `daybreakRed`. Swarm freezes the
selection with the profile and sends it on each `turn/start`. Set `standard`
explicitly to request standard behavior. An omitted setting leaves the field
out of the native request. [Codex app-server guidance](https://help.openai.com/en/articles/20001607-using-daybreak-in-codex-cli).

The exact model must advertise the configured value in
`availableAccessPrograms.cyber`. `swarm doctor` checks the profile model or
the catalogue's native default. `swarm routes qualify` checks the managed
route's model. The Runtime checks the selection at startup and checks a
different per-turn model before dispatching it. Codex still applies its
account and sign-in requirements when processing the turn.

For Daybreak Blue, add `cyber_access_program = "daybreakBlue"` to the named
profile and run `swarm doctor` to check the selected model.

For command approval callbacks, change `approval_policy` to `"on-request"`. For native
questions, add optional `collaboration_mode = "plan"` to the profile; the live question
exercise used `permissions = "read-only"`. The mode also accepts `"default"`; omission
preserves the native default. Model and effort stay pinned, and permissions are configured
independently of the collaboration mode.

### Windows workspace-write

On Windows, Codex CLI 0.167.1 reports its backend readiness through
`windowsSandbox/readiness`. With the backend disabled, Codex returns `notConfigured`
and would select `readOnly` for a `workspace-write` thread request. Incomplete or
stale elevated setup reports `updateRequired`. The Owner configures the Windows
backend in Codex and completes administrator-approved setup when the selected
backend requires it. Swarm leaves that configuration and setup to the Owner.

Before starting or resuming a `workspace-write` thread, the adapter checks native
readiness on the owned app-server. A native setup refusal prevents thread dispatch
and input. After confirmed cleanup, Store records the exact start as failed, with
the native status in the command outcome shown by CLI wait and command readback.
The adapter verifies the thread's effective sandbox before publishing
`session.ready`, even when Codex does not expose the readiness method. The requested
permissions are sent unchanged. `read-only` and `danger-full-access` do not use the
Windows workspace-write readiness check.
With a mismatched native sandbox, confirmed app-server cleanup settles the start
as failed with the sandbox reason and exact native thread in the command outcome.

See the [official Windows sandbox documentation](https://developers.openai.com/codex/windows)
and the [0.167.1 sandbox selection](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/config/src/config_toml.rs)
and [readiness implementation](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/app-server/src/request_processors/windows_sandbox_processor.rs).

### Commits in a managed worktree

The native sandbox protects Git metadata, so a linked worktree cannot commit by default.
The daemon passes [`commit_roots`](../spec/coordination.md#agent-switch-implemented), and
the adapter maps them to `sandbox_workspace_write.writable_roots` on thread start and
resume and requires them in the readback. Git can still print a `packed-refs.lock`
permission error after a successful commit, because `packed-refs` stays outside those
roots. Generated branches use `<project>/<agent>/work`, so their ref and reflog parents
are dedicated to that worktree's `<project>/<aN>` branch parent. Store admission prevents
managed worktrees from sharing the parent, and a successor keeps the roots when it inherits
the branch under a different Agent ID. Explicit and legacy branches keep their names
and receive their actual ref and reflog parents for native commits. Shared parents allow
writes to sibling loose refs and reflogs below them. The common object directory lets
an Agent create, replace, remove or corrupt loose objects or packs used by any ref.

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
or the native environment lacks the token, Codex uses the private stdio server. A
malformed supplied listener URL refuses start before native spawn. Stdio uses the active Swarm
executable, the Agent's owned Eliot data directory, and its selected workspace as cwd.
Either transport exposes only `swarm`, with the installed schema `{ method: string,
params: object }`. Use the advertised Eliot method and its existing params DTO for Eliot
status, control, or coordination. Authentication must not appear in tool arguments.
Use normal Codex tools for workspace work. The per-generation config sets native
`approval_mode` to `approve` for this Swarm tool only, so its calls do not request Codex
MCP approval when the profile policy is `never`. This leaves the profile approval
policy and workspace permissions unchanged; Eliot still authorizes every call as the
exact Agent generation. The managed generated server remains subject to the same
owner-prefix suppression, minimal-policy checks, and thread-scoped inventory readback
before any input is sent.

### Worker MCP policy

The generated Agent MCP override adds one `mcp_servers.<name>` entry; it does
not suppress other native servers. Profiles therefore select a policy
(`mcp = "minimal"` by default, or `"inherit"` as an explicit opt-in) with an
optional `mcp_allow` server list, frozen in the profile snapshot. `inherit`
keeps the additive behavior above, except owner Swarm entries: every
enumerated entry that carries the owner Swarm identity by transport always
takes a transport-carrying disable in both policies, because a worker that
talks to the owner's daemon with the owner's identity is an authority leak
(the owner file-config entry runs plain `swarm mcp` with no
`--require-agent`). Identity is the transport shape, not the entry name
(`eliot_core::is_owner_swarm_server`: a swarm executable -- file name
`swarm`/`swarm.exe` or the controller binary path -- selecting `mcp`
without `--require-agent`, or a URL on the configured `cloud_mcp`
hostname): a renamed owner entry is still suppressed, and the exact owner
names (`eliot_swarm`, `eliot-swarm`) stay covered by synthetic
transport-carrying stubs as backstop. Swarm names can never be
allow-listed in any policy, and an allow-listed name that matches the
identity is rejected before worker spawn (`profile_error`) instead of
re-admitted: minimal fresh launches reject an allow-listed match when the
surface is frozen pre-dispatch, and every other path rejects at launch.
Entries whose argument vector the native layer does not report count as
unknown and fail closed toward suppression; an absent vector means the
entry carries no argv. `minimal` starts only Eliot's
Agent-scoped server plus the explicitly allowed servers:

- For launch, the pre-dispatch `profile.store` reader projects the worker-visible
  `mcp_servers` entries (key plus `command`/`url` transport, except allow-listed
  servers which persist by name only) and `plugins` states
  (id plus `enabled` flag) from the same `config/read` response used for verified
  store selection, using the actual prepared workspace. Store freezes this projection
  with the exact launch command ID alongside the store binding at dispatch. The worker
  consumes only that command's projection; missing or mismatched metadata refuses
  before worker spawn. No configuration cache or ambient reselection is used.
  Resume instead enumerates through a reader pinned to its retained store, verifies
  the pin, and never reuses the old launch projection. Every enumerated
  server outside the allow list keeps its own transport for its
  `-c mcp_servers.<name>.enabled=false` override; a name no `-c` path can
  address (Codex splits override paths on literal dots before decoding), a
  server with no usable transport, or a disable transport carrying a known secret
  fails the start closed instead of silently inheriting. Allow-listed servers
  never freeze or emit a transport, so their transports never trip the secret check. Plugin-backed
  builtin servers never appear in `mcp_servers`, so each suppressed bundled
  plugin (`computer-use`, `unified-computer-use`, `codex-app-tools`) gets
  its own `-c plugins.<id>.enabled=false` override when present and
  enabled; the ChatGPT-backed Apps runtime (`codex_apps`, likewise absent
  from `mcp_servers`) gets a synthetic transport-carrying disable with a
  nonexistent command alongside `enabled=false`. An explicit `mcp_allow`
  entry for a plugin-backed server or `codex_apps` keeps it enabled. The
  MCP policy pins no prompt-surface flags: `include_*`
  instruction/environment text, `agents.enabled` / `features.multi_agent`
  (subagents), `web_search` and the other `features.*` were measured (see
  below) but are deliberately not applied — `mcp = "minimal"` is a
  tool-surface policy and must not silently change worker capabilities or
  safety context.
- After `thread/start` (or `thread/resume`) and before any input, the
  installed `mcpServerStatus/list` inventory is read back scoped to the
  owned thread (`threadId`; names only, secret-checked) and reported as
  `effective.mcp_servers` with `mcp_servers_verified`. The requested `mcp_allow`
can never name a Swarm server, so the readback enforcement doubles as the
authority check: an enabled owner `eliot_swarm` entry would fail `minimal`
closed. Thread scope is
  required: the installed 0.167.1 schema reports per-thread runtime state,
  and without a loaded thread every entry's status is unavailable, so a
  pre-thread read cannot prove the isolated surface. `minimal` fails closed
  when the visible surface cannot be verified, shows a serving unexpected
  server (`connected`, or a missing/null status), shows an unexpected server
  from the enumerated config surface in any non-disabled state, or omits
  the Agent-scoped server (an empty inventory or a disabled own entry proves
  nothing); the empty thread is retained like any stopped Agent's thread
  and never receives input. `inherit` performs no inventory readback and
  reports `null` / unverified. There is no tolerance for unexpected
  servers: the synthetic `codex_apps` disable makes the Apps runtime report
  `disabled` (absent from the inventory like any disabled entry), the
  suppressed bundled plugins leave the inventory the same way, and any
  other unexpected server in any non-disabled state fails the start closed
  — including a newly added owner server that is still starting — as does
  any unexpected server that is serving (`connected`, or a missing/null
  status).

Requested vs observed: `requested` carries `mcp_policy` and `mcp_allow`;
`effective` carries `mcp_policy`, `mcp_servers` (native-readback names, or
`null` when unobserved) and `mcp_servers_verified`. The requested set is
never echoed as observed. Servers added to the owner config between
enumeration and spawn are still suppressed by the per-server overrides only
when they were enumerated; the status/list verification fails the start when
it sees them.

Verified read-only against installed Codex 0.167.1 (`codex --help`,
`codex app-server --help`, `generate-json-schema`): `app-server` has no
`--ignore-user-config` or strict-MCP flag (`exec` has the former, the
app-server does not), `-c mcp_servers={}` merges with file config instead of
replacing it (an isolated-`CODEX_HOME` `mcp list --json` probe still showed
the file server), per-server `-c mcp_servers.<name>.enabled=false` disables
a user-file-config server (probe showed `enabled: false`) only when the
touched table keeps a valid transport: a bare `enabled=false` breaks the
bootstrap for project/plugin-layer or builtin names (`invalid transport in
'mcp_servers.<name>'`), while re-emitting the effective `command`/`url`
alongside `enabled=false` disables those servers cleanly (probes disabled
project-layer `codebase_memory`/`context7`/`rust_lsp` this way).
Plugin-backed builtins (`cua_repl` from the computer-use plugins) are
absent from `mcp_servers`, so a bare `enabled=false` breaks the bootstrap
the same way (`invalid transport in 'mcp_servers.cua_repl'`); disabling
their bundled plugins (`-c plugins.<id>.enabled=false`, verified live:
`cua_repl` leaves the thread-scoped inventory) suppresses them instead,
and the ChatGPT-backed Apps runtime (`codex_apps`, reported by
`mcpServerStatus/list` but by neither `config/read` nor `codex mcp get`)
is suppressed by a synthetic table carrying a nonexistent command plus
`enabled=false` (verified live: the bootstrap accepts it and the inventory
reports `disabled`; the command can never run). `mcpServerStatus/list`
exists in the app-server protocol (v2 schema: `{data: [{name,
runtimeStatus, ...}], nextCursor}`). The owner's global config is never
edited and `auth.json` is never copied.

### Minimal-context measurement (k61, 2026-11-16, debug build SHA256 EB3EDE59...)

Private daemon, identical trivial turn (`Read question.txt ... reply with
exactly 42`), model `gpt-6.1-sol`, effort low, approval never. `inherit`
(explicit): 54,276 turn input tokens; `minimal` (default): 50,148 turn input
tokens with `effective.mcp_servers` verified as exactly the session-owned
`eliot_swarm_*` entry (owner `eliot_swarm` absent). A follow-up turn under
`minimal` called `api.identity` through the `swarm` tool and reported
principal `agent`. Single samples; prompt caching varied between runs.

## Minimal-context measurement (2026-11-14)

Same trivial prompt (`Reply with exactly 42 and nothing else.`), model
`gpt-6.1-sol`, effort `low`, per-turn `input_tokens` from the
`thread/tokenUsage/updated` readback (turn expenditure = latest `total`
minus the turn-start baseline; single-response turns report `last == total`).
Single samples; prompt caching varied between runs (`input_tokens` counts
cached tokens too) and the owner surface below is one machine's, so treat
deltas as indicative, not budgets.

Owner surface at the time: 106 effective config keys, 6 `mcp_servers`
(`node_repl`, `github_oauth`, `cloudflare-api`, `eliot-research-remote`,
`eliot_swarm`, `eliot-search`), 17 enabled `plugins`, 18 installed ChatGPT
account apps (17 enabled), `features.multi_agent/memories` on, all
`include_*` instruction flags on, `project_doc_max_bytes = 32768`.

| Variant | `input_tokens` | Δ vs baseline |
| --- | --- | --- |
| (a) `inherit` via Swarm daemon | 27,060 | — baseline |
| (a′) same prompt, raw app-server (no Eliot tool) | 26,971 | −89 (Eliot's own `swarm` tool schema) |
| 6 MCP servers disabled only, raw probe | 26,840 | −131 |
| 17 plugins disabled only, raw probe (all enumerated plugins) | 25,151 | −1,820 |
| (b) `minimal` via Swarm daemon after this change | 25,046 | −2,014 (MCP servers + 3 bundled plugins + synthetic `codex_apps` disable) |
| Prompt-surface flags only, experimental (5× `include_*=false`, `web_search="disabled"`) | 24,150 | −2,821, not applied by the policy |
| Agent/feature flags only, experimental (`agents.enabled=false`, 5× `features.*=false`) | 20,808 | −6,163, not applied by the policy |
| (c) all of the above combined, experimental (35 `-c` overrides) | 15,386 | −11,585 (−43%), not applied by the policy |

The (c) rows were measured with experimental per-run `-c` overrides through
a raw app-server probe and are deliberately not applied: hiding
`include_permissions_instructions` / `include_environment_context` removes
sandbox, approval and cwd rules from the model, and
`agents.enabled=false` / `features.multi_agent=false` (plus `web_search`
and the other `features.*`) remove capabilities the owner relies on. An MCP
policy must not make those calls.

Before the plugin/Apps suppression (#471), `minimal` could not start on
this surface at all: the thread inventory always shows the `codex_apps`
account-connector aggregator (568 tools, perpetually `starting`) plus the
plugin-contributed `cua_repl` (`connected`), so verification failed closed
with `plugin_outcome_unknown` (`profile_error`: unexpected enabled
server). Asking the model for its `adobe.*` tools returns NONE with and
without the strip, so `codex_apps` contributes zero model-side tokens. The
runtime inventory also explains the 2.2 MB readback that sized the 8 MiB
frame cap: disabled servers report `tools: 0`, while every listed server
embeds its full tool catalogs, dominated by the `codex_apps` entry.

Live proof on the merged code, private daemon (debug build of the merge):
trivial prompt under `minimal` returns `42` with 25,046 input tokens and
`effective.mcp_servers = ["eliot_swarm_<own>"]` (the synthetic disable
makes `codex_apps` report `disabled`, so it is absent like any disabled
entry), `mcp_servers_verified = true`; a real small coding task under
`minimal` (`Create hello.txt containing exactly hello without a newline`,
workspace-write) succeeds with the single Agent-scoped `eliot_swarm`
server present and verified, producing exactly `hello` with no newline.

The [shared 8 MiB inbound frame cap](../spec/plugin-protocol.md#lifecycle-hooks-and-qualification)
covers the minimal-policy
`mcpServerStatus/list` readback (Eliot requests `detail: toolsAndAuthOnly`,
`limit: 100`, scoped to the owned thread): the installed 0.167.1 schema offers only `full` and
`toolsAndAuthOnly`, and both embed every listed server's full tool catalogs
with input/output schemas, so the response scales with the owner's inherited
MCP surface even though Eliot retains names only. Live-observed 2026-11-14: a
minimal-policy inventory response reached 1,990,613 bytes and ended the 1 MiB
stream; 8 MiB covers that readback plus owner variance and envelope overhead.
The inventory must stay a whole-list read: proving no unexpected enabled
server requires seeing every entry, so per-server (`serverName`) reads cannot
replace it. A frame over the cap ends the session with an explicit
`source.gap` carrying the bounded diagnosis (`frame_oversized len=... limit=...
kind=response`); responses carry no method by construction.

Example lifecycle:

```powershell
& $swarm --data-dir $dataDir launch --profile codex-luna --workspace $workspace "Create hello.txt containing exactly hello without a newline." --wait
$agent = 'AGENT_ID_FROM_OUTPUT'
& $swarm --data-dir $dataDir result $agent
& $swarm --data-dir $dataDir send $agent "Append world to hello.txt without adding a newline." --wait
& $swarm --data-dir $dataDir stop $agent
& $swarm --data-dir $dataDir resume $agent "Read hello.txt and reply with exactly its contents." --wait
& $swarm --data-dir $dataDir stop $agent
```

Turn controls require an active turn; request replies require a pending native request.
The native exercises above used this control surface:

```powershell
& $swarm --data-dir $dataDir steer $agent "Adjust course." --generation 1 --turn TURN_ID
& $swarm --data-dir $dataDir interrupt $agent --generation 1 --turn TURN_ID
& $swarm --data-dir $dataDir approve $agent --request REQUEST_ID
& $swarm --data-dir $dataDir deny $agent --request REQUEST_ID
& $swarm --data-dir $dataDir answer $agent --answers-file answers.json --request REQUEST_ID
```

Flags map to `command.submit`: `--generation` to `expected_generation`,
`--turn` to `expected_turn_id`, `--request` to `request_id`.
A missing request is captured only for a single pending native request.
`answer --answers-file` submits the parsed bounded body, not a path, and failures
never echo file contents. `resume --wait` with a prompt follows the new linked
`<id>/send` in generation N+1, without it follows resume readiness. No old input
is replayed.

An empty pending set after interrupt/stop, or a source becoming closed, records cleanup.
Neither proves that an approval or answer was acknowledged. Request application must
be established by the retained command result for that exact request; the interrupted
second callback above was cleared without being answered.

The plugin uses `model/list` internally; a separate model-catalogue product/UI is not
required. Keep the model choice in the profile, outside core types and tests.

## Recipes

For scheduled Tasks and event-triggered Tasks or messages, use the
[accepted trigger configuration](../swarm/implementation/config.md#триггеры-расписание-и-события).

### Bounded Eliot-mode Goal

```powershell
& $swarm --data-dir $dataDir goal set $agent --text "Make the changed package build." --max-rounds 5 --check cargo build --locked -p eliot-daemon --all-targets
```

The daemon rounds automatically on the next idle event. Use a check that exits 0
exactly when the goal holds and says why it failed: both its stdout and stderr
reach the next continuation. Verify with `goal show $agent`.

## Identity, transport and ownership

Native subject is `(canonical Codex store/account scope, exact thread id)`. The native
wire is line-delimited JSON; it does not require a `jsonrpc:"2.0"` field. The Eliot
plugin envelope is separate and includes Agent/generation.

Resume checks the newest native turn against the latest retained turn for the same
Agent. A promptless Resume can leave the latest turn in an earlier generation of
the same thread. The source binding still comes from the immediately preceding
generation, and the native readback must confirm the exact turn is terminal.
If the native thread has a later turn outside the retained stream boundary,
inspect `swarm why AGENT` and settle unknown work before using
`swarm switch AGENT --generation N` to continue from the worktree.

One app-server can host many threads, but per-Agent processes keep environment, Eliot
token, Git identity and custody separate. Native child threads share the parent
process environment and have no independent Eliot CLI principal unless isolation is
actually supported. They are added after the basic path, not emulated in L2.

Native subagents (`[agents]` / `multi_agent` in the owner's Codex config) arrive on
the same stream, verified against installed Codex 0.167.1
(`codex app-server generate-json-schema`). A thread is a child when its
`thread/started` names the owned thread (or a confirmed child) in
`source.subAgent.thread_spawn.parent_thread_id` **or** in the new top-level
`thread.parentThreadId` (set only for subagent threads), when the
owned thread's `item/completed` for a `collabAgentToolCall` `spawnAgent` lists it in
`receiverThreadIds` (v1), or when a `subAgentActivity` item with
`kind: "started"` on the owned thread (or a confirmed child, for depth 2) names it
in `agentThreadId` (v2). A 0.167.1 child's first frames can precede both the spawn
announcement and its own `thread/started`, so any frame naming a present non-owned
thread routes to the child path and is held as unconfirmed in the bounded early
buffer; a non-owned thread's frame is never validated as owned, and overflow drops
the buffered frames with a child gap. Registration uses the shared
[`ChildParams`](../../crates/eliot-plugin/src/protocol.rs) and
[`ChildRegistration`](../../crates/eliot-core/src/native_child.rs) contract, and no
child facts publish until its
[`ChildRegistrationAck`](../../crates/eliot-core/src/native_child.rs) validates. A
registered child is tokenless and observe-only, with no independent Eliot principal and
no child control verbs. Child server requests stay unsupported and are rejected, never
forwarded to control. When the last spawn completes, the turn ends or the stream
closes, a still-unconfirmed thread is a source gap. A `subAgentActivity` item with
any other `kind` (`interacted` | `interrupted` | `completed`) is a lifecycle fact
with no matching transition: it is ignored (no gap, no fabricated terminal), and it
never confirms an unknown thread. The new
`CollabAgentTool` values (`sendMessage`, `followupTask`, `interruptAgent`,
`listAgents`) ride the existing `collabAgentToolCall` tool family; only `spawnAgent`
opens a spawn window, and `wait` items carry no receivers and never confirm.
`world_state` is a rollout-history record only, not a stream
notification, and needs no handling.

Start owns one live stream. It publishes the implemented lifecycle families only; do not
install hooks or tail rollouts in parallel to duplicate those facts. The reader exists
before create/resume/input. A lost native write reply is readback/unknown, never a second
write. A lost Eliot event acknowledgement follows the common last-batch rule.

## Control mapping

| Eliot operation | Native mechanism and result |
| --- | --- |
| launch | `thread/start`; readiness proves a session, not prompt execution |
| send | `turn/start`; bind command to exact turn, then track completion separately |
| steer | `turn/steer` with `expectedTurnId`; stale turn rejects |
| inject | next_input via the next SEND prepend; active_turn via `turn/steer` on the exact captured turn, mechanism `codex.turn/steer`; other points unsupported, never a weaker SEND |
| interrupt | `turn/interrupt` for the captured native turn. With no captured turn, read the owned thread to confirm idle. The [shared interrupt policy](../spec/plugin-protocol.md#host-requests) owns confirmation and escalation |
| stop | for a captured busy turn, send exact-thread/turn `turn/interrupt` once and wait up to the core stop interrupt bound for native `turn/completed`; only the terminal status proves interruption. Then end this Agent's owned session/process; missing evidence retains an unknown turn. Force skips the cooperative window |
| resume | new Eliot generation/app-server plus `thread/resume` of the retained thread. Codex maps an exact archive refusal to a typed native fact. The daemon decides whether to issue `native.unarchive` and continue the same Resume once. An uncertain unarchive fences linked input. |
| approve/deny/answer | reply to the exact offered native request; public details are the shared ApprovalRequest/QuestionRequest, answers are the universal answers map |
| configure | model and effort ride the per-turn `turn/start` fields (`TurnStartParams.model`/`effort`), resolved from the retained revision at send dispatch; the frozen snapshot never changes |
| fork / native Goal / child control | later optional methods verified against installed schema, not advertised until implemented |

Read effective model/provider/cwd/permissions from documented native fields. The
`thread/start`/`thread/resume` request always names the selected model, so its echoed
`model` equal to that selection sets `model_verified`; `effort_verified` needs a
requested effort echoed on the ChatGPT route. When an endpoint/billing fact is not
exposed, report it as unverified rather than inventing readback. An unexpected effective route does not authorize further input.

The direct route uses the native OpenAI catalogue source. A named Responses
route uses the `model_catalog_url` derived from its frozen endpoint. The
Owner may configure `model_catalog_json` to override either catalogue.
At launch dispatch, `profile.store` freezes the effective catalogue digest:
SHA-256 of byte `1` followed by the configured file's exact bytes, or
SHA-256 of byte `0` when no file is set. Replacing a file with identical
contents preserves its identity.

The worker verifies the effective provider route before both launch and
Resume. A catalogue digest change during launch returns
`model_catalogue_changed` with both digests. Resume reads the current catalogue
and resolves the retained selector on the same route. The native reply must
echo the exact model. On an unchanged catalogue, omission of an explicit
profile selector is advisory. A daemon-selected default with frozen effort
requires an exact row advertising that effort. After a catalogue change,
a frozen effort requires the exact resolved row to advertise it. An absent
selector, absent required row, or unsupported effort refuses before opening
the thread. Use Switch with a profile that supplies a supported selector and
effort. A catalogue file read refusal names the cause without exposing the
configured path.

The installed Codex 0.167.1 schemas, generated with
`codex app-server generate-json-schema --out <dir>`, define `thread/unarchive`
in `v2/ThreadUnarchiveParams.json` and `v2/ThreadUnarchiveResponse.json`.
The adapter translates the request's `threadId` and verifies the reply's
`thread.id`. [Upstream protocol definitions](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/app-server-protocol/src/protocol/v2/thread.rs).
If that operation is unavailable, run `codex unarchive THREAD_ID` using
the retained Codex store and exit the TUI before retrying Swarm Resume.
Legacy frozen profiles without a digest keep their existing launch and
resume behavior. The adapter reads the Owner's configuration and catalogue
without writing to them.

Controlled launch resolves the effective native store through a dedicated read-only
`profile.store` reader after workspace preparation, then commits its binding with launch
dispatch, together with the minimal-policy MCP projection from the same config response.
Read-only readers deliver stdin EOF, then require process reap and complete output
and notification drainage within their cleanup deadline; unknown cleanup remains fenced.
An owned stop does the same for the controlled app-server: it drops stdin, and
`codex app-server` exits on EOF in well under a second (flushing alone left it waiting
for the 2 s kill grace on every stop). Descendants it leaves behind get a 1 s family
grace before the generation Job is terminated; a detached `git fsmonitor--daemon`
that a Git command started never exits on its own and is ended there.
The controlled app-server pins and verifies that same store before
`thread/start` or `thread/resume`. Resume reuses the retained binding; a legacy Agent
without one refuses before native control. This does not change admitted command
arguments/digests or replay input. See
[profile binding](../spec/configuration.md#frozen-profile-and-route-binding) and the
[shared binding type](../../crates/eliot-core/src/native_store.rs).

A `native.archive` reader is bound to the same retained store: the daemon sends
the frozen profile's retained store selectors (`CODEX_HOME`/`CODEX_SQLITE_HOME`)
as the call's target environment, and the adapter pins its short-lived reader to
the frozen binding, verifies the archive scope and the initialized store, then
calls `thread/archive` with no turn and no inference.

### Task cards after compaction (A12)

Verified on 2026-11-26 with Codex CLI 0.167.1 and the `codex-dev` profile
on a private Windows stand. Commands used the stand Owner principal and the
profile used the adopted OpenCodex route. Codex reported `gpt-6.2-sol` in the
native turn context.

- Manual (`a1#1`): `swarm compact` settled as applied at sequence 64.
  The completed native `contextCompaction` item committed
  `session.context.compacted` at 63. Swarm queued the task card at 65 and
  delivered it with the next send at 90. The native user input contained
  the original first-input objective, which Codex returned verbatim at 92.
- Automatic (`a4#1`): the stand's private Codex config set
  `model_auto_compact_token_limit = 15000` with scope `total`.
  The first turn used 15,535 input tokens on its first call. Before answering
  the follow-up, Codex compacted automatically and the completed item committed
  at 234. Swarm queued the card at 235 and delivered it as the next native input
  via `codex.turn/steer` at 237. The native user input contained the first-input
  objective and the turn returned its opening sentence at 239.
  [Installed version's config schema](https://github.com/openai/codex/blob/0a94398fa60c4fac0e7659e4213a0a36e613dd46/codex-rs/core/config.schema.json)

The Swarm binary built from `4712d473f0f2c65d8299dfee5072c95005efeb4e`
had SHA-256 `ecc3b3a180feb7371ffa62655d444c4cbb3aa266ee777e29902edf15d9e5d374`.
The Codex executable had SHA-256
`c12aca02de615a9fcb76f955bf005a33f4b10b577f8a1730161953f57a1155b3`.

### Broken native tool history

For the owned thread, the specific native error `Custom tool call output is missing
for call id …` establishes missing history when it is the correlated compaction or
turn-start RPC refusal, the error of a failed bound compaction, or a non-retrying
session-level `error` on the owned thread observed during a turn-start request with
an unknown outcome. A successful turn clears the session-level observation.
Swarm records the classification on that generation. A compact timeout
by itself retains its unknown fence. Native history evidence does not settle an
uncertain send, which remains in the source session and is named in the handoff brief.

### Terminal provider response-withheld signal

Codex 0.167.1's native `TurnError` requires `message` and may include
`additionalDetails`, `codexErrorInfo` and `misalignment` metadata. Its generated
schema has no dedicated provider-withholding code. The adapter falls back to the
failed turn's exact error message after trimming outer whitespace. The captured
native rollout uses U+2019 in “You’re.” The ASCII apostrophe spelling is also
recognized. It applies the
same classification to stream terminals, native turn readback and rollout history.
The adapter uses the
[Codex TurnError matcher](../../plugins/codex/src/native/types.rs#L520)
to translate that case into the shared typed fact.

A match sets `provider_response_withheld: true` and carries the shared typed
`provider_response_withheld_fact` with optional absolute Unix-millisecond
`reset_at`. This Codex response supplies no reset time. The route evidence
expires one hour after recording, or sooner when a successful native turn on
the same route clears it in the task lineage.
The legacy `provider_response_withheld_evidence: "text_fallback"` field remains
for older readers. The stream also records provider origin before optional usage,
native error and final text fields. The withheld classification takes precedence
over ordinary provider holds on that terminal. Native error text uses the shared
redaction and bounded projection.

## Usage attribution

Verified read-only 2026-11-13 against installed Codex 0.167.1
(`codex app-server generate-json-schema`): `turn/completed` carries no usage
field (a Turn has id/items/status/error/timestamps only). Per-turn
expenditure arrives separately as `thread/tokenUsage/updated`
`{threadId, turnId, tokenUsage: {last, total, modelContextWindow}}`.
`tokenUsage.last` reports the latest model response for that exact `turnId`
(`inputTokens`, `cachedInputTokens`, `outputTokens`,
`reasoningOutputTokens`, `totalTokens`, `cacheWriteInputTokens`): usage
flows once per upstream model response inside a turn (the installed
`RawResponseCompletedNotification` is "the exact usage from one upstream
Responses API completion", keyed by turn), so one turn with tool calls sees
several updates. The protocol can also send a synthetic window-fill update
with zero input and output counters. That update contributes no response
expenditure. A prior measured context pair stays available while its window
is unchanged. Turn expenditure is the cumulative `total` of the latest
update in the turn minus the turn-start baseline (`total` minus `last` of
the first update in the turn), computed per counter and mapped to
`TurnUsage` at `turn` scope, bound to the exact thread/generation/turn. Raw
`last` values are never summed, so a repeated notification holds the
difference instead of double counting; a counter present in only one
snapshot (or a backward snapshot) stays null, and a late/stale update for
another turn leaves the turn baseline alone so the terminal keeps null
usage rather than foreign counters; the session snapshot still merges after
exact thread validation. `tokenUsage.total` is a cumulative per-thread
snapshot and `modelContextWindow` is capacity: session-scoped facts, never
turn expenditure, and never mapped to `TurnUsage`. The adapter folds them
into the retained `SessionUsage` snapshot and commits it as `session.usage`
when accepted (source `codex:thread/tokenUsage/updated`), with `observed_at`
captured at acceptance: the cumulative `total` replaces
the retained input/output/cache counters (never a derived total),
`last.totalTokens` projects to context occupancy for a model response
against `modelContextWindow` when it fits in the window. A response without
capacity can reuse a window observed for the same turn or associated model.
The Store removes cache hits from Codex's cache-inclusive
`inputTokens` when projecting usage reads. Account-level
cost/credits (`GetAccountTokenUsage`) stay account scope. Missing per-turn
counters stay null. Idle updates merge and commit without waiting for a
terminal. Registered native child threads use independent baselines bound to
their exact thread and active turn. Their terminal event carries the resulting
delta once into the child's retained turn row.

## Recovery and later capabilities

Installed Codex discovery (0.167.1) uses `initialize`/`initialized` followed by bounded
`thread/list` with `useStateDbOnly=true`, explicit source kinds, updated-time ordering
and `archived` set only from the explicit caller selection (default `false`).
Before listing, a probe reads effective configuration and requirements for its actual
cwd, then closes. Configuration takes precedence over `CODEX_SQLITE_HOME`, then the
Codex home default. A second reader starts with the selected canonical SQLite directory
pinned in process-local argv; readback verifies its home/root and session-flags origin
before listing. Global configuration is unchanged. Unavailable or ambiguous selection,
exact SQLite requirements and higher-precedence legacy managed layers reject explicitly.
This readback does not lock external management policy against transient changes.
The verified default retains its Codex-home scope; another store gets a distinct scope.
It returns metadata without the thread preview. Cursors bind the verified store,
profile, environment and filters; state-DB-only enumeration covers only the SDK-returned
subjects (retained archives for archived selection) and does not claim complete rollout,
raw database/history-row, or capacity coverage.
The reader never calls `thread/resume` or `thread/start` to obtain visibility.

On 2026-11-14, real Windows Swarm observation qualification with installed Codex
0.167.1 rejected a global metadata-startup lock: 448 gated attempts produced 90
unknowns, including 84 lock-wait timeouts and two SQLite-init failures. The ungated
baseline had no unknowns in 443 attempts; a cold home separately reproduced the
initialization failure. The gated debug build's mean cycle was 15.5 seconds versus
4.9 seconds for the release baseline, so that timing includes a build-mode difference.
The lock has been removed. The underlying SQLite/OS error remains unknown; contention
is a hypothesis, and Eliot cannot coordinate other Codex processes sharing the home.

The adapter maps the native initialization error, exit and drained output into a
startup failure fact. The [shared startup retry policy](../../crates/eliot-plugin/src/retry.rs)
may start a fresh metadata reader once after a short randomized backoff, within
the existing read deadline. The owned process must have independently exited
unsuccessfully, and complete stderr must match the state-runtime initialization signature.
The retry boundary owns spawn and initialization: only `initialize` may have been sent
to the failed process; no successful initialization, configuration read, thread/session
request or binding on that process may precede a retry. An earlier selection probe may
have completed its configuration reads, but it never creates or resumes a thread.
Native initialization can touch SQLite internals; this proof is
about absence of session/thread effects, not absence of native database writes.
Cleanup and output drain must be confirmed before retry. An initial failure with a missing
signature, incomplete diagnostics, unexpected native activity or unconfirmed exit/cleanup
retains uncertainty and does not authorize retry. After that one retry, another failed
`initialize` RPC settles definitely only with complete diagnostics, confirmed cleanup and
no native activity or session/thread effect; its diagnostic text may differ. A received
successful initialization response or failed `initialized` notification never qualifies
for retry or this exhausted-start verdict. Later configuration, store verification and
history failures are never retried by this mechanism.

An exhausted eligible retry or a pre-spawn refusal returns a bound failed attachment
result with a short safe reason, settling the attach command definitely failed rather
than unknown. Generic transport loss and uncertain effects retain unknown outcomes.
The second startup and its exact home/root and `sessionFlags` proof remain required.

The subsequent eight-worker release Swarm sample applied 400/400 warm-home attaches,
with all native subject/turn/item history reads and detaches succeeding. A private
cold home copied only authentication and configuration, so its 400 attaches to refs
from the warm store retained 400 `unknown/history_gap` outcomes and 400 applied detaches;
these are absent-subject results, not successful attachment. Neither sample surfaced a
SQLite-init failure. Successful internal retries are not exposed by the settled readback,
so these observations do not prove that the retry branch ran or identify the SQLite cause.
Compare releases by settled attach, exact native history and detach results for
the same verified subjects and reader concurrency. Count absent subjects,
unknown outcomes and startup failures separately. A failure-free warm-home
sample leaves the rare initialization trigger unproven.

The installed stable and experimental schemas expose no passive subscription operation.
`thread/read`, `thread/turns/list` and `thread/items/list` are separate bounded historical
reads; metadata-only empty `turns` and reader-local `notLoaded` are not terminal evidence.

The stdio stream has no assumed replay cursor. If it breaks, mark a gap and use exact
thread/turn/request readback; do not republish old history as live completions. Owned
process loss ends that controlled generation after buffered output is drained.

Observe-only live reading is separate from private `agent.history` pages. It opens only
the exact rollout path returned for the attached `native_ref`, verifies its held-file
identity and `session_meta` header under the selected Codex home's `sessions` or
`archived_sessions` root. The reported CLI version is metadata; rollout records are
selected by their data shape, and an unverified version does not gate observation. It
captures a bounded live-edge baseline. Only after private `source.state` proves
settled `observer_ready` does it commit a gap-backed `observe` to `transcript` handoff
(`rollout_tail`). Store
rechecks readiness, subject and ownership before accepting each observed batch. History
pages never publish events or settle commands.

The live cursor binds the exact Agent generation, native scope/ref and held file identity
to an exclusive byte offset. It advances only past complete newline-terminated records;
a partial tail does not advance and is not a complete/EOF page. Replacement, truncation,
native-ref mismatch, broken framing or a known record with an invalid binding yields an
explicit gap/unavailable result, not an empty-complete page or a newly selected path.
Unknown record and event tags emit `session.native_unclassified` with a bounded
discriminator and continue without changing turn or tool binding. Each page requests at
most one normalized record, with bounded byte scanning and the observation page/cursor
limits; it does not scan the whole file in one call.

For the Codex rollout writer at upstream commit
`979011409de0a60b52f179721948e65531d26144`, task/turn lifecycle uses canonical
`task_started`/`turn_started`, `task_complete`/`turn_complete` and
`task_aborted`/`turn_aborted` records. Persisted usage/thread metadata
(`token_count`, `thread_settings_applied`, `thread_goal_updated`,
`thread_rolled_back`, `item_completed`) and the upstream 0.167.1 persisted
dynamic-tool catalog (`dynamic_tools_updated`, rollout `policy.rs`), legacy
message/tool echoes and legacy-mode records are ignorable without clearing binding; only
lifecycle records mutate binding. A new event or item type emits an unclassified
diagnostic and leaves binding unchanged. The live tail and historical reconciliation
settle an exactly bound abort as interrupted for `interrupted`, `replaced`
(replacement by another native task), `review_ended` (review ended), or
`budget_limited` (the native goal budget stopped the turn). Codex 0.167.1 projects
these abort records to an interrupted turn in [thread history](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/app-server-protocol/src/protocol/thread_history.rs).
An unfamiliar abort reason produces a diagnostic and an unknown outcome. An abort
without a `turn_id` is unclassified in the live tail and supplies no turn fact in
history. A subsequent exact start binds its own turn without settling the older
one. An exactly bound abort releases its turn binding. The app-server stream
closes any still-open tools as `unknown` before settling their turn, ending the
session or reporting drained stream loss. A new turn cannot inherit open tools
from the previous binding.
Only legacy message/tool echoes are otherwise suppressed; `FinalAnswer` and EOF are not terminal evidence.
The outer JSONL record timestamp is retained as epoch milliseconds in `NativeEvent.ts`.
Optional lifecycle `data.started_at` and `data.completed_at` are integer epoch seconds
from the native payload, converted with checked multiplication to epoch milliseconds;
`data.duration_ms` is already milliseconds. Missing values remain absent, never filled
from row time or ingestion time. `TaskComplete.last_agent_message` supplies canonical
turn `final_text`; a present error or explicit abort is nonsuccess. Only a
`message.completed` with phase `final_answer` may fill turn `final_text`; commentary or
missing phase leaves it unknown. Observation never calls resume, fork, Goal or send to
obtain visibility. Parent idle does not prove children completed.

For native JSON-RPC, unknown notification methods publish a compact
`session.native_unclassified` fact and the stream continues. The known high-volume
0.167.1 delta notifications (`item/agentMessage/delta`,
`item/commandExecution/outputDelta`, `item/fileChange/outputDelta`, `item/plan/delta`,
`item/reasoning/summaryPartAdded`, `item/reasoning/summaryTextDelta`, and
`item/reasoning/textDelta`) are skipped before the bounded lossy queue. An unfamiliar
turn status decodes as `Other`, records its bounded native tag, and a `turn/completed`
record yields an explicit `unknown` outcome without inferring success, failure or
interruption. Exact thread/turn binding mismatches and malformed frames remain fatal.
Unknown command and file-change statuses also decode as `Other` and are diagnosed;
they do not produce a guessed `tool.completed`. Unknown message phases do not mark a
final answer, and unknown patch-change kinds do not add an inferred move path.

The installed 0.167.1 schema identifies these items and notifications as known.
The advisory updates add no independent durable fact; an MCP startup failure is
retained as a bounded diagnostic on its exact owned thread.

| Native input | Durable evidence |
| --- | --- |
| `reasoning` item | Keep ordinary item binding and the retained native history projection. No separate reasoning event is persisted. |
| `thread/status/changed` | Exact thread and turn readback or lifecycle events establish state and settlement. |
| `turn/diff/updated` | Keep existing active-turn activity handling. File changes and Git readback supply retained change facts. |
| `item/commandExecution/terminalInteraction` | Keep existing active-turn activity handling, and use the exact tool item for lifecycle and outcome. Terminal input stays native. |
| `mcpServer/startupStatus/updated` | Starting, ready and cancelled updates are silent. `failed` becomes a bounded `session.native_warning` on the exact owned thread, preserving the failure reason or redacted error; an unbound failure is counted as dropped without its text. |
| `model/safetyBuffering/updated` | The advisory supplies no structured outcome or routing decision. Its content stays native. |

`warning` has a required `message`, optional `threadId`, and no turn binding in
the installed 0.167.1 schema. It produces a typed `session.native_warning`
diagnostic only when `threadId` matches the exact owned thread. The adapter
sends one occurrence per notice with a bounded code and redacts the message
before truncating it. The schema has no code field, so uncoded notifications
use `warning`. Identity uses the exact thread, accepted native code before the
bounded display `other` bucket, and the full redacted message before the 1,024
byte display truncation. Its deterministic content digest excludes the
occurrence count; persisted warning fields and credentials are unchanged.
A repeated identical notice adds its unit count to the retained row instead
of writing a second event, so the total survives adapter restarts.
A matching retained warning on the same Agent's `stream` is acknowledged by
its original sequence without a second event, including across generations
when the same native thread is reattached. The lookback ends when the warning
row is pruned by the configured event-retention window; a later identical
notice can then be admitted again. Other
Agents, threads and sources remain separate. Legacy warning IDs keep their
existing behavior. The diagnostic remains thread-scoped and visible in retained events
after the turn ends. Missing or mismatched thread bindings increment
`unbound_warnings_dropped` in the native snapshot; malformed notification or
startup-status payloads increment `malformed_warnings_dropped`. Both discard
the payload text. Codex provides no native ID for these notices. The adapter
names the transport occurrence and Store binds the diagnostic to its batch.
Identical warnings remain separate facts and the adapter does not replay
uncertain writes.

The installed schema describes `account/rateLimits/updated` as a sparse rolling
update. An owned direct account stream translates the primary and secondary
account windows into the shared `quota.observed` fact. Eliot checks the frozen
route and tracked sign-in before using fresher windows to update an existing
`account/rateLimits/read` result. Missing fields preserve readback values. The
update does not supply a model-window table, refresh the full read's timestamp,
or create a provider hold. Those decisions keep their existing evidence rules.

If the Codex stream could not commit its final tool records, exact turn
settlement or generation loss closes retained tool starts as `unknown`.
These daemon events carry the original turn and item and record the absence
of a native tool terminal.

OpenCodex is added as a named provider route in L3, initially attached to an owner-run
service. Do not edit owner global Codex config. Keep client/admin credentials separate
and report only routing facts that native/readback or a real request demonstrates.

Add native Goals with L4 automation, exact native children with L5 hierarchy, and
other native controls only when selected. Hook lifecycle
must not duplicate the already-authoritative stream. Unknown request types receive a
typed error, never an invented default reply.

L7 exercises lost-start/input replies, stale generation/turn/request, final-output vs
exit ordering, requested/effective route, paginated recovery and child limitations.
Do not make that complete campaign a prerequisite to the first useful file edit.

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
## Agent skill delivery (`eliot-swarm`)

After the owned thread is live and before any input is sent, the plugin
calls `skills/extraRoots/set` with the daemon-materialized skill root
(`<data-dir>/skills/skills`). One app-server serves one Agent generation,
so the process-level extra roots are effectively per-session; the checkout
and the global skill locations stay untouched. A failed call fails the
start. Verified against the installed 0.167.1 schema
(`codex app-server generate-json-schema`): `SkillsExtraRootsSetParams`
carries `extraRoots`, the method replaces "the process-level extra roots
used to discover standalone skills without persisting them", and `skills/list`
exposes the catalog per `cwd`. Implementation:
[`plugins/codex/src/host.rs`](../../plugins/codex/src/host.rs)
(`deliver_swarm_skill`).

## Native subagents (`native_subagents` deny)

Verified against installed Codex 0.167.1's generated `ThreadStartParams`
and `ThreadResumeParams` schemas and upstream tag `rust-v0.167.1`
(`0a94398fa60c4fac0e7659e4213a0a36e613dd46`), 2026-11-16.
When the frozen profile carries `native_subagents = "deny"` (the default
when the setting is omitted, independent of `child_profiles`), every
`thread/start` and `thread/resume`
sends dotted keys `agents.enabled=false`, `features.multi_agent=false`
and `features.multi_agent_v2=false` in its `config` object. The same three
overrides precede `app-server` as process `-c` flags, including enumeration
probes. The thread overlay applies even without an explicit effort; an
omitted effort still preserves the native default. `allow` adds no native
subagent overrides and preserves native configuration.

The feature flags alone do not enforce deny: model metadata can select a
multi-agent backend before the legacy `multi_agent` feature is consulted.
[`Config::multi_agent_version_override` and `multi_agent_version_for_model`,
core/src/config/mod.rs:1687-1713](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/core/src/config/mod.rs#L1687-L1713)
force `Disabled` when `agents.enabled=false`, provided v2 is also off.
[`collab_tools_enabled`, core/src/tools/spec_plan.rs:735-748](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/core/src/tools/spec_plan.rs#L735-L748)
then excludes native collaboration tools.

App-server reloads thread configuration with the process overrides retained;
[`ConfigManager::load_with_validation`, app-server/src/config_manager.rs:704-725](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/app-server/src/config_manager.rs#L704-L725)
appends request `config` overrides after those process overrides.
The [config loader's runtime layer, config/src/loader/mod.rs:426-433](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/config/src/loader/mod.rs#L426-L433)
is above user/project configuration, so owner `[features]` values cannot
re-enable these overridden settings. Both protocol requests expose `config`
([start:100](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/app-server-protocol/src/protocol/v2/thread.rs#L100),
[resume:410](https://github.com/openai/codex/blob/rust-v0.167.1/codex-rs/app-server-protocol/src/protocol/v2/thread.rs#L410)).
Implementation: `plugins/codex/src/native/types.rs`
(`NativeThreadConfigOverrides::from_profile`), `host.rs` (both thread
requests), and `route.rs` (`native_subagents_argv`). No vendor code is copied.

## Shell identity and command-guard limits

Verified 2026-11-21 with installed codex-cli 0.167.1 using a private CODEX_HOME and
an environment with credentials cleared. codex execpolicy check --rules <path> <argv>
evaluates a supplied rule file, but codex app-server --help has no rule-file launch
option and the installed app-server schema has no rule-path field. Official
Rules documentation describes startup-loaded files under active config layers,
including trusted project layers; it does not establish a private per-Agent app-server
attachment. Eliot therefore does not claim a guard for Codex profiles with
approval_policy set to never, which do not emit permission requests.

The installed app-server accepts thread config overlays. Official configuration
documentation defines `shell_environment_policy.filters` for variables passed to
spawned commands. When `pass_agent_identity_to_shell` is false, Eliot excludes the
Agent identity variables and keeps a marker that prevents shell CLI calls from
using Owner authority. Its managed MCP server retains the explicitly named Agent
`env_vars`. Live shell filtering remains subject to private-daemon
qualification.

## Access levels (`--access ask|auto|full`)

Ad-hoc mapping, frozen in the snapshot and reported in effective settings:
`ask` is `approval_policy=on-request` + `workspace-write` (tool calls produce
pending requests decided with `swarm approve`/`deny`); `auto` is
`approval_policy=never` + `workspace-write`; `full` is
`approval_policy=never` + `danger-full-access`, exactly the current
full-access profiles. Implementation:
[`crates/eliot-daemon/src/adhoc.rs`](../../crates/eliot-daemon/src/adhoc.rs)
(`apply_adhoc_access`).

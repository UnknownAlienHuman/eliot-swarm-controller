# Claude Code

L6 adapter, after automation/coordination already work on Codex. Owner decision
2026-11-03: a Rust plugin over `claude -p --input-format stream-json
--output-format stream-json --verbose` in one per-Agent plugin/native process
tree; no TypeScript Agent SDK, no Node.

## Sources and unresolved facts

Swarm reports project `AGENTS.md` native-read status as `unknown`. The
stream-json initialization and prelaunch metadata do not prove the loader's
effective settings, precedence or exclusions. Swarm can supply the file through
its normal first-input source delivery. The CLI version is recorded as
provenance. Managed sessions keep the documented native `CLAUDE.md` convention.
Claude's [project memory documentation](https://code.claude.com/docs/en/memory#agents-md)
describes selection settings and `/memory` inspection inside an active session.

The stream-json record shapes were verified against the installed CLI
(`claude -p --input-format stream-json --output-format stream-json --verbose`,
Claude Code 2.1.278): [headless](https://code.claude.com/docs/en/headless),
[hooks](https://code.claude.com/docs/en/hooks),
[CLI](https://code.claude.com/docs/en/cli-reference).
The TypeScript Agent SDK is not used.
The send association was rechecked on 2026-11-15 against installed Claude Code
2.1.325 (`--help` and a real Haiku 5.5 stream-json session), alongside the
official [streaming input documentation](https://code.claude.com/docs/en/agent-sdk/streaming-vs-single-mode).
A UUID-stamped input written while a tool turn was busy emitted its exact
`command_lifecycle.command_uuid` with `queued`, then `started`; the terminal
`result.user_message_uuids` listed both inputs when the CLI consumed the second
inside the running turn. An idle follow-up emitted its own exact lifecycle
and terminal. This observation does not establish that every CLI version or
every busy input will produce that sequence.
On 2026-11-22, a fresh plain Haiku 5.5 stream-json capture on Claude Code 2.1.330
echoed the submitted `user.uuid` in both `result.user_message_uuid` and the sole
entry in `result.user_message_uuids`. The same UUID appeared as
`command_lifecycle.command_uuid` in the `queued`, `started`, and `completed` records.
On 2026-11-15, a real 2.1.325 stream-json turn with 129 native `Read` calls
reproduced the tool telemetry bound: the 129th `tool_result` was reported as
unknown, and later sends to the session were rejected. The repaired path keeps
the first 128 tool IDs/names without eviction, suppresses later tool telemetry
for that turn, and records one acknowledged `tool` coverage gap. An identity
conflict clears the retained bindings and fences telemetry. These coverage
gaps do not change the native terminal result or make the session unavailable.
Unresolved gap or batch acknowledgements, malformed streams, lost send
associations, and session mismatches remain unknown and block fresh sends.
This is a bounded live observation of Claude Code 2.1.325, not a guarantee
about other CLI versions.
These notes do not establish runtime support or a current license approval.
Verified live on Claude Code 2.1.278: with
`--permission-prompt-tool stdio` a tool use arrives as a `control_request`
`{"subtype":"can_use_tool","tool_name","display_name","input","description",
"permission_suggestions","tool_use_id"}`; a `control_response` with
`{"behavior":"allow","updatedInput":<input>}` runs the tool and
`{"behavior":"deny","message":…}` refuses it, each on the same `request_id`.
Live on a resumed session: the unconditional `set_model` realign call and
the resumed CLI's re-announcement of the same retained session id.
With Claude Code 2.1.278 and `claude-agent-sdk` 0.2.180, initialize reported
`current_permission_mode=default`, `set_model("haiku")` succeeded, and the
native `set_permission_mode("manual")` response was `default`. Resume maps
the frozen `manual` intent to native `default` for comparison, setter input
and echo validation only. The requested profile stays `manual`; effective
mode remains the native readback. Other modes stay literal. Lost setter
replies and unexpected echoes remain `unknown`.

## Native identity and generation

Subject is `(hashed canonical CLAUDE_CONFIG_DIR + project/store identity, exact session id)`; the raw directory never enters committed metadata because the daemon also holds that pass_env value as a secret.
Resume uses that session in a new Eliot generation. Late stream-json records belong to
the old generation and cannot affect replacement work. Native subagents normally share parent
environment; no independent Eliot token without actual isolated environment support.
Sidechain assistant/user frames tagged with `parent_tool_use_id` and `agent_id`
are discarded before active-turn/session validation, so they cannot be rebound
to the foreground turn. A `tool_use` with
`input.run_in_background = true` commits `native_background: true` on `tool.started`,
because Claude wakes itself when that task ends. The `task_notification` naming that
`tool_use_id` commits `tool.background_ended` with the turn that started the call.
`tool.started` and `tool.completed` carry the frame `timestamp` as `native_at_ms`.

Claude's self-started turns map to the
[core contract](../spec/core.md#self-started-native-turns). Verified on installed
2.1.330 (2026-11-22) with a background shell and a background subagent: the wake is
`system/task_notification`, then a `system/init` with no `user_message_uuids`, then a
`result` with `origin.kind = "task-notification"`. With no turn active, that notification
and init prove a start with trigger `task-notification` and the init's `uuid` as its turn
id. Claude can announce the notification before the preceding foreground result.
The foreground result still commits. While the notification awaits its init,
the native snapshot reports `waiting` and configure is refused. A send that
overlaps a notification may bind on its exact lifecycle while the
native turn is open, or on the result that names its UUID if that result arrives first.
After the native terminal, a late `queued` frame for that send leaves it pending for
its exact `started` or `cancelled` lifecycle. Once a send is bound, a result settles
it if it names the bound UUID or supplies no input IDs. A result naming only other
inputs accounts for the prefix, regardless of the result origin.
The [native wake gate](../spec/automation.md#automatic-background-process-wake)
can direct an immediate native interrupt. A guarded wake cannot absorb queued
input.

## Transport

Run the installed native `claude` executable with `-p --input-format stream-json
--output-format stream-json --verbose` and an Eliot-minted `--session-id`; pass
`--model` for the frozen profile model, `--permission-mode` when the frozen
profile sets one, `--effort` when the frozen profile sets `effort` (the CLI
vocabulary `low`/`medium`/`high`/`xhigh`/`max`; absent keeps the CLI default), and `--permission-prompt-tool stdio` always so every
permission ask reaches Eliot. Pass `--resume <session-id>` only for explicit
resume, instead of `--session-id`. Speak NDJSON on stdin/stdout: `control_request`
envelopes (`initialize`, `set_model`, `set_permission_mode`, `interrupt`) with
`request_id` correlation, `user` input records whose Eliot-minted `uuid` is the
exact turn association, the `command_lifecycle` / `assistant` / `system` /
`result` stream records, and inbound `can_use_tool` permission asks answered
with a `control_response` carrying the documented SDK `PermissionResult`.
Arm the message reader before input. SessionStart hook lines carry the minted
session id before any input, so the adapter declares no `start_requires_input`.
A resumed CLI re-announces the same retained session id before readiness.
The owned launch supplies a per-invocation SessionStart hook for startup and
resume on every platform and supported CLI version. Claude Code can acknowledge
`initialize` before it emits a session id. The hook runs `exit 0` so the CLI
emits native proof before model input. Readiness requires both the matching id
on the owned stream and successful `initialize` readback. If managed hook policy
disables hooks or excludes the supplied hook, the CLI can omit the session proof
and readiness times out.

Each owned Claude CLI receives a private per-generation `--mcp-config` file
registering the `swarm` tool as `eliot-swarm`. Eligible launches use the
daemon's shared Streamable HTTP listener at `http://127.0.0.1:<port>/mcp`.
The file carries the Agent ID, generation, and a bearer header with a literal
`${ELIOT_CLAUDE_MCP_TOKEN}` reference. Claude expands it from the owned native
process environment. Every request verifies that exact identity through the
local Agent-authenticated API.

A configured proxy, a managed MCP policy, or a native setting that may
redirect or restrict the connection keeps the generation-local
`swarm mcp --require-agent` stdio registration, with the same reference in
its environment mapping. Neither representation stores the credential. The config file is removed
after confirmed stop and drain. Both transports use the same native arguments,
MCP policy, and Agent authority.

### Worker MCP policy

Profiles default to `mcp = "minimal"`, which passes
`--strict-mcp-config` and uses the supplied per-run file. A nonempty
`mcp_allow` is rejected at config load and rechecked at launch. The
explicit `inherit` policy adds the per-run file to native MCP
configuration. Before spawn, Eliot checks project `.mcp.json` and
settings, user settings, and both user and workspace-local `mcpServers`
from `.claude.json`. With `CLAUDE_CONFIG_DIR`, the user files come from
that root. Eliot refuses inherit when it sees a settings redirect, a
server identity field with environment expansion, enabled or installed
plugins, or managed files. It also requires
`ENABLE_CLAUDEAI_MCP_SERVERS=false` in the frozen process environment,
because Claude fetches connector entries itself.

An owner Swarm stdio entry or a URL on the configured `cloud_mcp`
hostname fails preflight with `profile_error` naming the entry and source.
The inherit launch also provides a native URL deny rule for that hostname
on all ports, covering remote servers Claude discovers after the file
scan. Pre-spawn refusal retains a definite failed start. A failure after
spawn has its own classification. Eliot does not write the user config.
[Claude Code MCP scopes](https://code.claude.com/docs/en/mcp#mcp-installation-scopes)
and [managed MCP policy](https://code.claude.com/docs/en/managed-mcp).

Managed MCP release qualification requires a native tool call and the retained
daemon result. For a project variable, verify the value, version, and
generation-bound Agent writer in the Store. A turn using a supplied canonical
method establishes that call path. Unassisted tool and method discovery
requires its own evidence.

Requested vs observed: `requested` carries `mcp_policy` and `mcp_allow`;
`effective` carries `mcp_policy` and the server set. The `initialize`
control reply exposes no MCP inventory record, so the effective set stays
unknown (`null` / unverified) at readiness and the requested set is never
echoed as observed; the applied `--strict-mcp-config` argv is the qualified
startup difference for `minimal`. The first post-input `system`/`init`
stream record carries `mcp_servers` (name plus connection status per
server, verified live on installed 2.1.321); the plugin retains that
observed set (names and statuses only, secret-redacted and bounded) and
attaches it to the turn terminal, where the reducer merges it into the
effective set with `mcp_servers_verified` true. An absent or malformed init
inventory leaves the effective set unknown. The profile effort is retained in
`requested.effort` and passed as `--effort`. Initialize does not report the
applied level, so `effective.effort` is null and `effort_verified` is false.
`CLAUDE_CODE_EFFORT_LEVEL` takes precedence over the flag and native settings
can cap effort through `maxEffortLevel`. A conflicting nonempty
`CLAUDE_CODE_EFFORT_LEVEL` in the frozen process environment refuses the
launch before spawn.
[Claude Code environment variables](https://code.claude.com/docs/en/env-vars).

Resolve Windows executables explicitly; never insert an unrequested shell wrapper.
The Windows Agent plugin and native CLI use redirected stdin, stdout, and stderr
without joining a console. The CLI owns the console policy for its Bash tools and
hooks. The generation Job retains custody of the plugin and its descendants.
Avoid modes that disable required hooks/instructions.

Stop drops the CLI's stdin and kills only that direct child by handle (kill
after a 2 s grace if EOF does not end it). Grandchildren — tool processes
the CLI itself spawns — are reaped by the generation custody the daemon put
the plugin in, not by the plugin: on Windows the plugin starts inside the
generation's named kill-on-close Job (`OwnedChild::spawn_agent` in
`crates/eliot-daemon/src/platform/custody.rs`, via
`PluginHost::spawn_plugin`), so closing the Job kills the whole family; on
Unix the plugin leads its own process group and the daemon group-kills it
(degraded: escapable via setsid).

## Native mapping

The SDK's structured `assistant.error:"billing_error"` on the main assistant
marks a provider billing/quota refusal. If that remains the last main assistant
error at a normal terminal, the turn settles as `failure`, origin `provider`,
with `native_error.code:"quota_exhausted"` and a typed quota restriction (no
reset is invented). A recognized terminal reason stays in `native_status`; an
unrecognized one persists as `other`, with its bounded tag in the diagnostic.
A later normal main-assistant record clears an earlier refusal, so recovered
turns can succeed. Sidechain records do not change this state. Cancelled
reasons map to interruption; unknown terminal reasons keep outcome `unknown`
and are never guessed as success, failure, or interruption. This uses the
[vendor SDKAssistantMessage error field](https://code.claude.com/docs/en/agent-sdk/typescript#sdkassistantmessage),
not error prose.

The adapter maps a native `system` record with subtype `compact_boundary` to
`session.context.compacted`, keyed by its exact session and native UUID. It
includes `turn_id` only when that native boundary is observed during the exact
active Swarm turn. The Claude harness declaration sets Eliot's `compact`
capability true: `swarm compact` on an idle Agent writes the native
`/compact` input and reports only the exact observed `compact_boundary` as
receipt. The input identity is tracked in memory like Codex compaction
progress: its lifecycle echo and terminal match there and start no turn, so
only the boundary evidences compaction. No boundary before the deadline
stays `unknown`; nothing is inferred. A mid-turn attempt is refused with
the existing send-readiness error, as is a second compact while one owns
the single-flight gate. A native manual or automatic operation outside the verb is still
observed when Claude emits this boundary. A bound
boundary queues the task card at the soonest supported context point, which
moves to the next input if the turn ends first. An idle boundary queues it for
the next input directly. The installed Claude Code 2.1.278 help advertises
`--autocompact`; that launch option only changes native automatic compaction
behavior.

Claude Code 2.1.330 supplies `manual` or `auto` in the compact boundary
metadata. A manual boundary bound to the active turn can be followed by a
successful `result` with an empty `terminal_reason`. The adapter accepts that
result only for the owned native session and the exact already-bound turn,
with the native success subtype and `is_error: false`. The completed turn
leaves the next input eligible to receive the task card.

The stream decoder ignores additive fields. Unknown top-level record types,
unconnected `control_request` subtypes, unknown `command_lifecycle.state`
values, and unrecognized terminal reasons are recorded as neutral
`session.native_unclassified` observations with only the site and bounded native
tag, after readiness has matched the observed session id to the exact id minted
for this CLI. Earlier unknown records are discarded. An unrecognized
`control_request` with an exact `request_id` receives a protocol `control_response`
with `subtype: "error"` and a bounded refusal string; no subtype-specific response
payload is guessed. Unknown lifecycle states do not create a turn start or
terminal; an unknown terminal reason preserves outcome `unknown` and persists
terminal status `other`.
Malformed NDJSON and exact session/turn/request binding failures retain their
existing error handling. Version numbers in the capture notes above are
historical evidence snapshots, not exact-version launch gates.

The shared Runtime detector observes bound native activity and CPU/IO growth in
the verified process family. A silent turn stays active while the family
grows. After 30 minutes with neither native events nor family growth, a turn
with no result settles as `unknown` with reason `native_progress_stalled` and
numeric evidence under the exact turn binding. Later bound output is retained,
and an exact native result can resolve the outcome.

| Eliot verb | Mechanism / limitation |
| --- | --- |
| launch/send | stdin `control_request initialize` with the pre-assigned session id, then one stdin `user` record per send; the Eliot-minted `uuid` echoed in `command_lifecycle` is the exact turn association, not local pipe acceptance |
| steer | exact captured turn via the soonest `PreToolUse`, `PostToolUse` or `PostToolUseFailure` response with `additionalContext` (`hook.event` `turn_safe_point` claim, mechanism `claude.<native hook name>.additionalContext` on the applied outcome): admitted only while the runtime is live with `turn_safe_point` support, the native stream is healthy, no stop is in flight, the text fits 512 KiB, and its `#888` Swarm-note frame fits the 1 MiB hook response. Store rechecks the dispatch gates, then claims pending steers in FIFO order on the soonest `before_tool` or `after_tool` hook callback of that exact turn and applies them only after the committed `hook.before_tool` / `hook.after_tool` receipt; if the turn ends first without a safe point, unclaimed steers settle `rejected` (`captured_turn_ended`, never leaked into another turn), and an unconfirmed post-claim write settles `unknown` without replay or masking the turn's native outcome. Permission callbacks are unaffected |
| inject | `next_input` prepended directly inside same user SEND with exact native turn association; `turn_safe_point` uses authenticated HookEvent `before_tool` / `after_tool` → `PreToolUse`/`PostToolUse`/`PostToolUseFailure` `hookSpecificOutput.additionalContext` → confirmed response write + `hook.before_tool` / `hook.after_tool` receipt, captured generation/turn, no drift/replay; `active_turn` inject unsupported for this CLI |
| interrupt | stdin `control_request interrupt` for the bound active turn uuid; an ordinary Agent command acknowledges the original command and turn, and Store settles from the matching terminal event. A bounded valid `still_queued` UUID list is optional queue readback, not confirmation of interruption. An already-marked turn does not send a second native interrupt; unknown is not repeated |
| stop | interrupt the captured busy turn and wait for its native terminal within the core bound, then drop stdin (the CLI exits on EOF) and kill only the direct CLI child by handle; missing terminal evidence retains an unknown turn; grandchildren are reaped by the generation Job on Windows / process group on Unix, not the plugin (see Transport) |
| resume | new plugin/CLI with `--resume` and the exact retained session id; never resend prior prompt; the frozen model (or the inherited `configure` overlay's accepted selector on a resume under an overlay) is re-applied via `set_model` on the idle preflight, and a drifted permission mode via `set_permission_mode` (drift path unverified live: no live resume has drifted yet) |
| approve/deny | exact `can_use_tool` native request id; the public `request.opened` is a common approval with kind `approval`: summary `"<tool> tool permission request; <key>: <value>; ..."` composed from the ask's semantic string arguments (command, description, cwd, file/path targets, flattened in sorted key order as plain text — no native JSON/input/ids in the public details), redacted before the existing event-size decision, and exactly two choices `approve` (decision `approve`) / `deny` (decision `deny`), `feedback_allowed` false; the native tool/input/transport binding stays in private pending state. Before `request.opened`, the adapter preflights the complete allow `control_response` through the shared native encoder, including its terminating newline. If the original input cannot fit, it is preserved and the request receives the supported explicit deny diagnostic instead of an approval. Approval replies validate against that binary offer: an explicit canonical `choice_id` (from the shared `{choice_id, feedback}` args shape) is accepted only when it names the offered id matching the verb; no autochoice beyond the verb itself, no default choice is read from an out-of-offer id, and feedback is rejected. Allow echoes the asked `input` as `updatedInput`, deny sends the fixed message (verified live, 2.1.278) |
| answer | unsupported: the AskUserQuestion shape on the installed CLI is unverified |
| compact | idle session writes native `/compact`, tracks its echo/terminal in memory without starting a turn, and waits for a fresh exact `compact_boundary`; applied only with the boundary receipt, no boundary before the deadline stays unknown, mid-turn or concurrent compact refuses with the existing error |
| configure | Live model selector through the streaming `set_model` control request ([Agent SDK configuration](https://code.claude.com/docs/en/agent-sdk/configuration#change-configuration-mid-session)). Active turns, pending input and native background continuation refuse before the setter. The plugin checks live permission mode before and after the setter. In `auto`, a matching catalogue entry must advertise auto support. If the list omits the selector, the native setter decides and the result carries the catalogue diagnostic. A successful configure commits the accepted selector for subsequent turns and resume. The serving model and its verification come from the next bound, main-thread assistant record (`message.completed` or `turn.model_observed`). A correlated validation refusal includes its reason. Lost or ambiguous replies stay unknown. Effort is launch-only (`--effort`). |
| goal | Managed work uses Swarm Tasks. The adapter has no Goal controls. |

Busy stop first sends the native `interrupt` control once for its captured exact
active turn and waits up to the core stop interrupt bound. The exact
`command_lifecycle` cancellation or native terminal `result` supplies the turn
evidence; the control response alone does not. The terminal commit precedes
native session teardown. Missing evidence keeps the turn unknown; force skips
this cooperative window.
Claude reports `aborted_streaming` or `aborted_tools` when a turn is aborted
during streaming or tool execution. Both map to `interrupted` and preserve
the raw reason as `native_status`. Swarm attributes an Owner interrupt when
the acknowledged control and committed terminal match the
same captured turn. Normal completion retains its native outcome.

### Send admission and uncertainty

The daemon owns the SEND FIFO and normally waits for the previous turn. The
plugin separately refuses a fresh SEND before writing when its session/source
is unavailable, a turn with a bound send is still active, or one prior input still awaits
association. These are authoritative `rejected` replies carrying the actual
reason: a generic `busy` RPC error after daemon dispatch would be classified
`unknown` despite no native input having been written. The event task repeats
the active/pending/source checks when registering the single input waiter, so
a race with a native frame is also a no-write rejection.

Register the command/UUID waiter before the native write. A proven no-write
error withdraws only that exact registration and retains a rejected outcome.
An ambiguous write or association deadline retains `unknown`, its actual
reason and bounded cause, plus the exact outcome receiver; it never resends
the text or sets a session-wide unknown latch. Silence does not free the
pending slot. Native write and association share a 25-second deadline inside
the daemon's 30-second command RPC budget, leaving time to return the native
cause instead of racing the outer timeout. A later exact lifecycle, after its source commit acknowledgement,
can settle the receiver and retire that slot. Reconcile it before same-command
replay, fresh input, and snapshot readback, retaining the original command/turn
binding. An unresolved source gap or lost event task still refuses fresh writes;
an acknowledged turn-scoped tool telemetry coverage gap does not. Resolving
a daemon command alone does not manufacture native evidence or clear an
unassociated plugin input. After exact late association and turn completion,
later distinct sends can proceed without restarting the Agent.

If a turn ends before queued hook context or a queued steer is consumed, do not
deliver the steer to a later turn: the steer settles `rejected`
(`captured_turn_ended`), and the sender can resend with `send` (while
`turn_safe_point` inject moves to `next_input` when supported).
Neither is `active_turn` inject, which stays unsupported for this CLI.

Terminal `result.usage` covers only the current user turn's main loop
(subagents excluded) and maps to `TurnUsage` at `main_loop_turn` scope with
`message_id` null; `result.modelUsage` and `total_cost_usd` are
cumulative/estimated and are never turn expenditure. `result.modelUsage`
sums per model into the retained `SessionUsage` snapshot's
`cumulative_tokens` (`inputTokens`, `outputTokens`, `cacheReadInputTokens`,
`cacheCreationInputTokens`; per-model `costUSD` is ignored because the
session cost authority is `total_cost_usd` below) and `total_cost_usd` maps
to its `cumulative_cost` with unit `usd_estimate`, never converted; both
commit as `session.usage` (source `claude:result`). Only genuinely supplied
nonnegative counters project; missing or wholly malformed usage stays null
so completion proceeds.

Native foreground tool calls arrive as `assistant` message `tool_use` content blocks
(`id` plus tool `name`) with the matching outcome in `user` message
`tool_result` blocks (`tool_use_id` plus the frame's own `is_error`
verdict). The adapter commits `tool.started` per `tool_use` block and
`tool.completed` per matching `tool_result` block, bound to the exact
turn and generation with the native `tool_use.id` as the item id
(`status` `completed`, or `error` when `is_error` is true). A block whose
`input` has a string `command` (Bash, PowerShell) adds it to `tool.started`
as `command`, secret-redacted and bounded (plugin protocol). A successful Bash
completion can also carry `shell_execution_cwd` when its native `is_error`
verdict is false and both bound hooks report the same absolute shell directory.
The fact describes the completion-time shell session directory. The adapter retains this
directory without publishing the hook's command arguments or successful output.
Only
foreground blocks map into this tool table. Ordinary sidechain assistant/user
frames carrying `parent_tool_use_id` and `agent_id` stay out, like sidechain
text. The per-turn hook bound counts all tool IDs observed, not just in-flight
calls. The adapter retains the first 128 tool IDs/names without eviction,
fences later tool telemetry for that turn, and records one acknowledged
`tool`-family coverage gap. An identity conflict clears the retained bindings
and fences telemetry. A foreground `tool_result` with no known
`tool_use` before the bound, or a `tool_use` with no name, is a coverage gap,
never a guessed tool. Acknowledging this telemetry gap leaves the native
terminal outcome and session availability intact, and later turns may send.
Verified against the stream-json
record shapes the installed CLI emits (`--help` stream-json
`--output-format`/`--input-format` surface; shapes per the Agent SDK
`ModelUsage` and message `content[]` `tool_use`/`tool_result` docs,
checked against installed 2.1.325; 129-call reproduction captured 2026-11-16 UTC;
result-frame capture in
`plugins/claude/src/events.rs` `result_terminal_completed_settles_success`).

## Hook tool diagnostics

Each committed `hook.before_tool` fact carries the exact `turn_id` and opaque
`consumer_id` plus optional bounded progress diagnostics taken only from the
native `PreToolUse` input: `tool` (native tool name, 64 chars), `native_tool_id`
(matched `tool_use_id`, 128 chars), `operation` (closed vocabulary from the tool
name only: file readers `Read`/`Glob`/`Grep` map to `read`, file writers
`Edit`/`Write`/`NotebookEdit` to `write`, `Bash` to `exec`; every other tool
carries no operation), and `path` (one workspace-relative file path, 512 chars).
Only the top-level `tool_input` leaves `file_path`/`path` are read; commands,
contents and every other argument are dropped at extraction. Paths use the same
lexical workspace-relative normalization as native file hints, and an
out-of-workspace path is dropped. Every kept field is `SecretPolicy`-redacted
before its cap, and absent native data stays absent, so `on.event` matching is
unchanged. The wire `HookEvent` request shape is untouched.

## Source ownership and recovery

The stream-json stdout stream owns supplied session/turn/message/tool/usage facts.
Foreground `assistant` `tool_use` blocks commit `tool.started` and the
matching foreground `user` `tool_result` blocks commit `tool.completed`,
each bound to the exact active turn with the native `tool_use.id` as the
item id (see Native mapping). The 128-ID telemetry fence and its acknowledged
turn-scoped coverage gap do not alter terminal settlement; unresolved source
uncertainty still blocks fresh sends.
A terminal `result` record's `usage` is mapped, when genuinely supplied as
nonnegative counters, into `turn.completed` `data.usage` at `main_loop_turn`
scope with `message_id` null: with persistent streaming input it covers only
the current user turn's main loop (subagents excluded). Cumulative/estimated
`modelUsage` is never a turn total: it sums per model into the
session-scoped `cumulative_tokens` in `session.usage`; `total_cost_usd`
is persisted only as the session-scoped `cumulative_cost` in `session.usage`,
never as usage or billing. For context occupancy, the adapter binds the latest
main-thread assistant message and reads the finalized usage for that exact
message from the bounded tail of the native transcript. A streamed assistant
frame can report output before the count is final. Occupancy is uncached input plus
cache-read input, cache-creation input, and output tokens. The native cache
counters are nullable, so occupancy requires an explicit value for each counter.
[Anthropic usage type](https://github.com/anthropics/anthropic-sdk-python/blob/main/src/anthropic/types/usage.py).

The adapter pairs occupancy with `contextWindow` from the terminal result's
`modelUsage` entry keyed by the exact model in the assistant message. Missing
capacity leaves the ratio unavailable. An out-of-range sample leaves occupancy
unavailable. [Claude Code `ModelUsage`](https://code.claude.com/docs/en/agent-sdk/typescript.md#modelusage).
The transcript file size (`<config>/projects/*/<session>.jsonl`, found by
exact-filename scan, never a guessed slug) fills `session_file_bytes`.
Unavailable/malformed individual counters stay null
(other valid counters are retained), and no valid native counters means
the corresponding fact is omitted — never blocks or gaps the terminal.
Callbacks own missing permission/question decisions. Main-thread assistant text
after the last tool use supplies `final_text`. Earlier messages remain available
as individual events. A message over the persisted-event bound produces an
acknowledged `message` coverage gap for that message and leaves the turn
running. The shared terminal event budget retains a marked suffix of an
oversized final reply without changing the native terminal status.
Distinguish content blocks/tool ids within a message instead of deduplicating all
blocks by message id.

For the exact active turn, `agent.snapshot` names its `turn_evidence` from the
owned stream-json reader and process waiter. The turn is running while it has no
`result` on a healthy source and a live process. It is terminal from the exact
`result` (universal status, native `terminal_reason` as `native_status`). That
terminal is published before its `turn.completed` write resolves, so a racing send
sees the finished turn; it carries `write_pending` until the write commits or fails.
If a background init is still pending, the snapshot keeps the session `waiting`
and retains the exact foreground result for recovery.
Recovery reports a lost turn after an observed exit drains stdout without a
`result`. If the bounded reads prove no outcome, the daemon settles the turn
`unknown` without reading the transcript.

Transcript JSONL is later observe/recovery data with file identity/offset where valid,
not a parallel live producer. No proven replay cursor means gap + exact current
readback, never full-history republishing. Child completion needs exact tool/task
provenance, not parent idle. Resumed cumulative cost is session scope, not a turn delta.

Claude stdout uses lossless bounded backpressure: when the event queue fills, the
reader holds the current complete frame and waits for queue space while continuing
to honor the existing post-exit drain deadline. If that deadline expires before the
held frame and remaining stdout coverage are delivered, the stream becomes `Overflow`,
pending outcomes become `unknown`, and the consumer records the existing stream gap.
Recovery is a fresh exact current readback where available; transcript inspection is
observation only. With no proven replay cursor, do not resend input or republish
transcript history automatically.

## Login

The standalone CLI uses its own authentication. Before launch or resume,
Eliot runs `claude auth status --json` with the selected executable, workspace,
and frozen environment. An explicit signed-out result settles the start as
failed with `auth_required` before creating a session or sending input.
The CLI and desktop display the exact executable and terminal sign-in command
for the owner to run. Eliot checks status only.
[Claude Code CLI authentication commands](https://code.claude.com/docs/en/cli-reference#cli-commands).

## Proxy and qualification

Use documented base URL/auth/header variables in the frozen profile; exclude unrelated
owner API keys. Report unavailable effective-route facts as unknown. Verify init ordering,
late callbacks, context expiry, request ids, resumed inputs, transcript overlap and actual
proxy/native billing in L7. Common generation/ack/custody rules remain in the plugin spec.

## Ad-hoc launch

`swarm launch --harness claude [--model M] [--effort E] [--cmd PATH] --workspace W "prompt"`
is Owner-only and freezes a profile-equivalent snapshot from safe defaults
(`workspace-write`, `never`, MCP `minimal`) plus flags. Minimal uses
`--strict-mcp-config` with the per-session Swarm MCP config and works when
the Claude install has plugins or cached remote settings. The ad-hoc
profile accepts the daemon's `CLAUDE_CONFIG_DIR` as a route selector,
checking its identity again before dispatch. For a named profile
whose explicit `inherit` preflight is refused, set `mcp = "minimal"`
in that profile or start an ad-hoc Claude chat.

An omitted `--model` omits the native flag so the CLI default applies; the
effective model is read back from initialize/stream. `--effort` maps to the
CLI `--effort` flag in the closed vocabulary `low|medium|high|xhigh|max`
(validated at the same boundary profiles use); an omitted effort keeps the
CLI default.

Discovery probes native Claude executables from versioned vendor roots before
PATH, then orders candidates by the numeric `major.minor.patch` reported by
`--version`, newest first.

On Windows, discovery includes the current installation tree reported in #825:
`%APPDATA%/Claude/claude-code/<version>/<hash>/claude.exe`. It also checks the
native installer tree under `%USERPROFILE%/.local/share/claude/versions/<version>/claude.exe`.
On macOS and Linux, it checks `~/.local/share/claude/versions/<version>/claude`
and the native launcher `~/.local/bin/claude`, plus absolute PATH entries and
`/usr/local/bin/claude`.

Candidates must be absolute native executables; `.cmd`, `.bat` and `.ps1`
wrappers are refused, and Unix binaries must have an ELF or Mach-O header.
Versioned roots are probed before PATH so a stale PATH copy cannot hide a
newer installation. An omitted profile `cmd`, an omitted ad-hoc `--cmd` or the
selector `latest` chooses the newest candidate whose bounded `--version` probe
exits successfully and reports a parseable numeric version.
A timeout on a newer versioned installation refuses automatic selection. Unverified
executables remain in the installation inventory, with the raw `--version`
first line when available, but do not qualify for automatic selection. The
launch generation freezes the selected absolute `cmd` and verified `cmd_version`;
the saved profile stays unset and a later launch discovers again.
An explicit path remains pinned even when its optional version probe fails or
is not parseable. A missing pin names the installed replacement when available
and asks the Owner to omit `cmd`. First-use profiles leave `cmd` unset so later
launches follow installed updates. The setup documentation was checked on
2026-11-21 (last modified
2026-11-20).
[Claude Code setup](https://code.claude.com/docs/en/setup).
`swarm harnesses` shows the selected absolute `cmd` and lists discovered
standalone `candidates`, with verified versions newest first and unverified
entries last. `swarm models --harness claude`
reports the native initialize inventory first when the reader proves one:
selectable values with display names and per-model effort levels, each entry
without a provenance marker. Only when the native read is unavailable does
it fall back to the
frozen documented `--model` aliases (`best`, `fable`, `sonnet`, `opus`,
`haiku`, `sonnet[1m]`, `opus[1m]`, `opusplan`, `opusplan[1m]`) and full model
ids (for example `claude-haiku-5-5`, `claude-opus-5-5`), each fallback entry
marked `source = "documented_alias"` with the CLI effort vocabulary attached
and `unknown` availability. An `unknown` read or cleanup outcome,
`cancelled`, an integrity failure or a
capacity refusal propagates as an error and is never cached as a catalogue.
An omitted `--model` selects the CLI default. Launch and live `configure`
use the selectable id. Effort applies at launch, with choices from native
inventory when available. The
native stream-json `initialize` response includes `models` with selectable
values, display names, resolved model IDs and model-specific effort levels when
the CLI reports them. The plugin private `model.list` method reads that
metadata without a prompt or auto-login, using the installed CLI
`--safe-mode` and strict empty MCP config. The daemon verifies the frozen
store and provider route against the exact private environment it forwards.
Missing or changed route selectors and legacy snapshots without route
capture use the alias fallback and bypass the native catalog cache. The
scope label omits `CLAUDE_CONFIG_DIR` and other private selector values.
Inventory membership leaves account entitlement unknown.
[Claude Agent SDK model information](https://code.claude.com/docs/en/agent-sdk/typescript#modelinfo).
## Agent skill delivery (`eliot-swarm`)

Every owned CLI spawn passes `--plugin-dir <data-dir>/skills`, the
daemon-materialized skill root, which doubles as a Claude Code plugin
directory (`.claude-plugin/plugin.json` beside `skills/eliot-swarm/`).
The flag loads the plugin for that session only (`claude --help`:
"Load a plugin from a directory or .zip ... (repeatable)"); no checkout
or global skill location changes, and resume spawns reuse the same argv.
A missing directory is rejected by Eliot before spawn. A directory that exists
can still fail native plugin loading: current Eliot does not inspect
`system/init.plugins` or `plugin_errors`, so existence is not proof that the
skill was loaded. The target adapter must surface that native diagnostic
without making an optional plugin error block ordinary chat.
Implementation: [`plugins/claude/src/host.rs`](../../plugins/claude/src/host.rs)
(`launch_session`).

## Minimal-context measurement (k61, 2026-11-16)

Private daemon, identical trivial turn, CLI default model (`claude-opus-5`
read back), installed 2.1.278. `inherit` (explicit): 5 connected MCP servers
(`claude.ai` connectors x2, `codebase_memory`, `eliot-search`, `eliot-swarm`)
with turn usage input 4 + cache-read 31,006 + output 85. `minimal` (default):
exactly `eliot-swarm`, verified, with input 4 + cache-read 47,049 +
cache-write 8,287 + output 85 (prompt caching varied between runs; the
cache-write drop from 31,144 reflects the smaller cached surface). A
follow-up turn under `minimal` called `api.identity` through the `swarm` tool
(model used the native `ToolSearch` first, then the call, after one Owner
approval) and reported principal `agent`. The installed binary contains the
`ToolSearch` tool, an `ENABLE_TOOL_SEARCH` env switch and a
`toolSearchEnabled` settings field, so deferred loading is natively
supported; Swarm does not enable it per session because no per-server
scoping exists on 2.1.278 and the strict config already bounds `minimal` to
one server.

## Native subagents (`native_subagents` deny)

Per-session mapping, verified on the installed Claude Code 2.1.278 binary:
`claude --help` exposes `--disallowedTools <tools...>` (comma or
space-separated deny list). The `Task` tool launches subagents (official
subagent docs describe deny via `Agent(name)` / `--disallowedTools`; the
installed help lists the flag). When the frozen profile carries
`native_subagents = "deny"`, the plugin passes `--disallowedTools Task`
on every CLI spawn for the session. Newly resolved profiles with the setting
omitted use `allow`, including ad-hoc launches; this adds no override. Existing
frozen snapshots and explicit saved denial are unchanged.
Implementation: `plugins/claude/src/host.rs` (`native_subagents_argv`,
`StartPlan::native_subagents_deny`, `launch_session`). The brief names
2.1.325; the installed binary in this worktree reports 2.1.278, and the flag
was verified there.

## Access levels (`--access ask|auto|full`)

Ad-hoc mapping to the CLI `--permission-mode` argv, frozen as
`permission_mode` and reported in effective settings: `ask` is `manual`
(`can_use_tool` produces pending requests decided with `swarm approve`/`deny`);
`auto` is `auto`; `full` is `bypassPermissions`, the full-access posture.
Implementation:
[`crates/eliot-daemon/src/adhoc.rs`](../../crates/eliot-daemon/src/adhoc.rs)
(`apply_adhoc_access`).


## Read-only provider quota

`harness.quota` is implemented in `plugins/claude/src/quota.rs`, following
OpenCodex 2.84.0's OAuth usage reader as a pattern only. It refuses external or
ambiguous provider and authentication selectors in the profile environment and
native user settings. The installed CLI's `auth status --json` must confirm a
first-party subscription route in the isolated reader directory. Then it reads
the CLI's own
`CLAUDE_CONFIG_DIR/.credentials.json` (default `~/.claude`) without writes, selects
`claudeAiOauth.accessToken`, and calls Anthropic `/api/oauth/usage` with
`anthropic-beta: oauth-2025-04-20`. It projects `five_hour`, `seven_day`, recognized
model weekly buckets and `limits[kind=weekly_scoped]`, never account identity.
Missing credentials, expiry and provider failures remain supported error states
with explicit origin. No refresh, login, model turn or inference probe is attempted.

Claude's stream-json uses the
[shared 8 MiB inbound frame cap](../spec/plugin-protocol.md#lifecycle-hooks-and-qualification).
`tool_progress` reports elapsed time while a native tool is running. It follows
the matching rule for the active turn's native deadline. The adapter persists
tool starts and completions and leaves progress pulses in the native stream.
A `user` record carrying a
Read tool's image result was observed live at 1,346,894 bytes (2026-11-19) and ended a 1 MiB
stream with `frame_oversized`; Claude accepts images up to 5 MB (about 6.7 MB as base64), so 8 MiB
covers one such result plus its envelope. A larger frame still ends the session with an explicit
`source.gap`. Outbound frames keep the 1 MiB preflight.

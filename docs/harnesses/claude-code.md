# Claude Code

Eliot runs the installed CLI directly. Each Runtime owns one
`claude -p --input-format stream-json --output-format stream-json --verbose`
process. No SDK, external adapter or second transcript reader is needed.
[CLI reference](https://code.claude.com/docs/en/cli-reference) ·
[Streaming input](https://code.claude.com/docs/en/agent-sdk/streaming-vs-single-mode)

## Sources and unresolved facts

Claude loads its own [project instructions](https://code.claude.com/docs/en/memory).
Eliot lists `CLAUDE.md`, `CLAUDE.local.md` and their `.claude/` counterparts.
Native loading of `AGENTS.md` is unknown; it can be delivered as first-input
context. Owner rules use `--append-system-prompt-file`. The Eliot skill is a
session-local `--plugin-dir`. The CLI's `system/init` reports plugin loads,
errors and MCP server statuses. An absent load report means unverified, not failure.

The CLI owns login. Eliot neither reads login files nor calls an OAuth quota API.
Use `CLAUDE_CONFIG_DIR` to select a separate configuration. Its private path is
not published. The native scope and session UUID select the session for resume
and explicit transcript deletion.

## Ad-hoc launch

`swarm launch --harness claude --model haiku --effort low --workspace W "prompt"`

- Omit the model or effort to keep the CLI default. Effort is launch-only.
  `swarm configure` changes an idle session's model with `set_model`; the
  assistant stream reports the serving model.
- `--access ask|auto|full` selects `manual|auto|bypassPermissions`.
  `native_subagents = "deny"` disables the Task tool.
- `swarm harnesses` lists installations. Discovery prefers versioned Claude
  desktop and native installer payloads before PATH and standard locations.
  Pin an executable with `--cmd` or `swarm settings claude-cmd`; use
  `--latest` in settings to restore discovery.
- `swarm models --harness claude` uses a prompt-free native initialize request.
  Documented aliases and IDs are the fallback, not a claim of availability.

## MCP and control

Minimal MCP passes `--strict-mcp-config` with the managed server and any
`mcp_allow` entries from user configuration. Inherit keeps native settings;
use minimal if connectors, plugins, managed settings or an Owner server prevent
isolation. A private config references credentials through environment variables.
Agents use the local HTTP bridge where supported, otherwise stdio. Tasks use
Attempt-scoped stdio and have no interactive approvals.

With `--permission-prompt-tool stdio`, Claude sends `can_use_tool`. Approve
returns the original input as `updatedInput`; deny returns a refusal. Project
command policy can refuse a call. Native cancellation closes its request.
For Agents the next foreground PreToolUse, PostToolUse or PostToolUseFailure
callback takes queued steer and turn-safe notes as `additionalContext`.
Next-input notes travel with the next user message.
[Hooks](https://code.claude.com/docs/en/hooks) ·
[Permissions](https://code.claude.com/docs/en/agent-sdk/user-input)

## Stream and recovery

- Fresh sessions get `--session-id`; explicit resume uses `--resume`.
  A daemon restart reconnects to the existing Runtime and its shared journal.
  It does not start another CLI or send the prompt again.
- The input UUID appears as `command_lifecycle.command_uuid` (queued, started,
  completed) and in the terminal `result.user_message_uuids`. A background
  `task_notification` followed by an input-free init can start a commandless
  turn. A send joining it binds to that turn rather than opening another.
- Foreground assistant text, tool uses, matching user tool results and
  background completions feed the activity view. Native Read image results
  use the shared 8 MiB inbound frame limit. Sidechain text is not a parent
  answer. Interrupted turns use the native cancellation or result, not the
  interrupt acknowledgement. Stop drains the native output.
- Idle `swarm compact` sends `/compact` without opening a user turn.
  Only a native `compact_boundary` confirms compaction. A terminal without
  that boundary leaves the result unknown.
- `result.usage` describes the main loop of the turn. The latest
  [modelUsage](https://code.claude.com/docs/en/agent-sdk/typescript#modelusage)
  sums models including subagents at **session** scope. Do not add successive
  snapshots or treat estimated cost as a bill. Context uses the latest
  foreground call's input, cache and output counters, updated by the streamed
  message delta, and the serving model's context window.
- Structured assistant errors and rejected rate-limit events inform routing.
  A later normal assistant message clears an earlier API error. Free text
  alone never identifies a login or quota failure.

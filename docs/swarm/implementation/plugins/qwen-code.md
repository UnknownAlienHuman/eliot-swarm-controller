# Qwen Code adapter

**Why.** A local harness for Qwen Code, the second vendor of the shared ACP v1 driver. Its priority route is a local model served by Basalt through Qwen Code's own OpenAI-compatible provider settings.

**Owns.** The Qwen Code vendor description: install discovery of the JavaScript runtime and `cli-entry.js`, the frozen launch plan, the session check, configure targets and the provider model catalogue. Session setup, prompts, cancel, permissions, Task receipts and recovery belong to the shared driver in [acp.md](acp.md).

**Input/output.** The common commands in [README.md](README.md). Launch is `<runtime> <cli-entry.js> --acp`; Runtime kind = local.

## Contract

- Install. Qwen Code ships no native executable. Swarm pins its JavaScript runtime (`node` or `bun`) as `cmd` and passes `cli-entry.js` as the first argument; no shell or `.cmd` shim takes part. Only a runtime inside a Qwen Code install is accepted: the standalone layout (also bundled by Qwen Code Desktop) `<root>/node/node(.exe)` or `<root>/bun/bun(.exe)` beside `<root>/lib/cli-entry.js` and an `@qwen-code/qwen-code` `<root>/lib/package.json`. Discovery looks at PATH `qwen` shims' install roots, `QWEN_INSTALL_ROOT`, `%LOCALAPPDATA%\qwen-code` and `%LOCALAPPDATA%\Qwen Code Desktop\runtime\qwen-code`. The entry is derived from the pinned runtime path alone, never from PATH, so the runtime's qualification also binds its package; probe, launch, resume and `model.list` use that one entry, and a missing entry refuses without fallback. A shared runtime, such as the `node` of an npm install, cannot name one package and is refused as `cmd`. The route version is the package `version`. A profile `cmd` that names `qwen`, `qwen.cmd` or a `.js` file is refused.
- Native identity: `(qwen-home:<QWEN_HOME or ~/.qwen>, exact ACP sessionId)`. Resume refuses a session from another native home.
- Task launch adds `--chat-recording`, so the same native session can be resumed after stop or a daemon restart. An ordinary chat keeps the owner's recording setting.
- MCP. Session setup offers the scoped `eliot-swarm` stdio entry. `mcp = "minimal"` adds `--allowed-mcp-server-names` for `eliot-swarm` and each allow-list name; `inherit` adds nothing.
- Selectors. `model` values pass verbatim as Qwen Code advertises them (for example `qwen4-local(openai)`): a Qwen model is a provider, protocol and base URL, so no suffix is parsed. Effort is the `reasoning_effort` option; a value the selected model does not advertise is refused before any write. `mode` is one of `plan`, `default`, `auto-edit`, `auto`, `yolo`; `auto` is Qwen Code's own classifier, not `auto-edit`.
- Model catalogue: `qwen/status/workspace/providers` in a bounded read-only process, without a session.
- Owner rules are delivered as the first input. Steer, hooks, native delete and quota readback are not declared: the shared driver answers agent-to-client requests other than permission with `-32601`, which Qwen Code treats as unsupported.

## Runtime evidence

On 2026-12-14 a private Windows stand ran Qwen Code 0.30.0 (bundled by Qwen Code Desktop) on a local Basalt model `qwen4-local(openai)` with image input on. Agent: send, a Shell tool call, approve and deny of file writes, an `eliot-swarm` MCP call, configure of effort and model with readback (an unadvertised effort was refused before any write), an image read through the file tool, interrupt confirmed by the `cancelled` prompt reply, stop and resume of the same native session, and a daemon kill during a turn: the Runtime was adopted and the same turn completed without a second prompt. Task: the executor wrote and committed a file and submitted `task.done` through `eliot-swarm` MCP under `mcp = "minimal"`; a Qwen reviewer recorded its verdict. Two launch facts came from these runs: Node does not resolve a Windows verbatim (`\\?\`) working directory, and does not start without `SystemRoot`.

## Not yet in this adapter

- Steer through `craft/drainMidTurnQueue` with a native transcript receipt (`mid_turn_user_message`).
- Commandless turns from `_qwencode/start_turn` and `_qwencode/end_turn`.
- Native session delete: `deleteSession` only reaches sessions of the process's own project directory.
- A check that `initialize.agentInfo.version` matches the qualified package version; the effective readiness reports it as `native_version`. A package replaced inside the same install while its runtime file stays identical keeps the qualification until the next `routes qualify`.
- The npm layout: its shared `node` cannot be bound to one package without a second executable identity.

**Depends on.** [acp.md](acp.md), [runtime.md](../runtime.md), [security.md](../security.md).

**Stage.** [Stage 12](../../backlog.md#этап-12-вторая-волна-эксплуатация-и-сокращение).

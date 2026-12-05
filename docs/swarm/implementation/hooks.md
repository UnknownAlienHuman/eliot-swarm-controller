# Hooks и инъекция сообщений

**Зачем.** Доставить durable сообщения в ход харнесса и дать runtime актуальный контекст перед компакцией/остановкой. Hook улучшает доставку и обратную связь; он не является границей полномочий и не может сам обеспечить Stop.

**Owns.** Hook request binding, bounded native replies and callback recovery. The Task controller owns the committed Stop decision and Task counter. The existing Delivery and Runtime journal contracts own input effects and receipts.

**Input and output.** A qualified adapter forwards a bounded native callback to its own Runtime over the authenticated scope binding. The Codex Task Stop hook is a hidden Swarm command that authenticates with the Task Runtime credential it inherits from the app-server environment and calls the daemon's `task.stop_callback` method directly. Replies use the adapter's qualified native form of continue, block or context. The Task callback is new in Stage 8. Today's `hook.event` serves ordinary Agent safe-point context.

**Verification.** On 2026-12-03 the installed binaries reported Claude Code 2.1.335 and Codex 0.172.0. Context7 returned rolling vendor documentation. The tagged references below bound version-specific claims. This opening checks source and documentation. The older Claude 2.1.332 observations keep their original scope.

## Callback binding

- Resolve the immutable ExecutionScope and authorized revision from the authenticated Runtime. Bind the original native session, exact active turn where needed, callback ID, event, digest and deadline before deciding. A retry preserves the original ID and binding. Multiple Stop callbacks can share a turn ID. When neither the harness nor the hook command can distinguish distinct callbacks from retries, the adapter returns continue and leaves decision capability disabled. On Codex the hook command mints the callback ID once per hook process and reuses it for every retry of its own daemon call; a harness-supplied invocation ID replaces it if Codex adds one.
- Forward only the fields needed for the hook. The Store uses the same Task counter and committed F/K evidence as the detector. Ordinary chat retains its AgentGeneration context writer and separate native approvals.

## Correction delivery and compaction

1. Use the existing Envelope and Delivery owners. Commit the immutable recipient, original revision, Attempt and exact Delivery before native input. Pick pending corrections in committed Owner control-journal sequence on the next eligible input. Recheck current authority and use the existing sending record. The Stage 7 exact-turn steer path owns immediate steering.
2. Authenticate the native acceptance before settling its original Delivery. After a lost reply read the original operation. Fallback is available before dispatch or after authoritative proof of absence under the unchanged fence. A hook reply alone leaves Delivery unconfirmed. A late receipt after edit or revoke changes only its original Delivery. Ephemeral observations can be discarded when their buffer is full.
3. A qualified post-compaction context event rereads the current committed Task packet for the authorized revision. Use one context path per route. If the event or bounded response is unavailable, include that packet in the next eligible input before freezing the Store input digest. Journal the same frozen input under its original operation ID. Recheck its revision before release and reread after revision acknowledgement. Preserve native compaction and history. Codex currently prepares Task instructions at start and resume and fences revision changes on a terminal turn. Explicit ordinary Agent compaction retains its own readback.

Codex `PostCompact` reports lifecycle observations on the Task surface. Codex,
OpenCode and Muse use the next admitted continuation input for context. The
first new turn in an exact resumed or adopted session uses the same path. The
daemon renders the packet from the committed definition and current Attempt
evidence, journals it under the original input operation, and rechecks that the
open Runtime source owns the frozen start or acknowledged revision before
dispatch.
[Codex 0.174.0 runtime](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/core/src/hook_runtime.rs#L583-L611)

The installed Muse Code 1.4.25-R9361.1 MSP schema reports context pressure
through `session/contextUsage` and completed compaction through
`item/completed` with `kind=compaction`, `outcome=compacted`, an item ID, and
an `auto` or `manual` trigger. A `session/compact` acknowledgement records
admission. Swarm commits the terminal compaction item on the existing native
source. On the Windows Task stand, a long turn crossed the configured hard
threshold and Muse compacted during the next turn on the same native session.
The following input carried the newly committed revision's packet in that
session. Muse recorded another automatic compaction after that turn completed.

## Bounded Task Stop decision

- A live Task executor callback may request a continuation for actionable committed evidence such as a current red CheckRun with a correction. A Note can supply evidence. The Store validates the frozen scope, evidence and deadline, then commits the decision, its key and digest, and any counter change together. A committed terminal receipt for the exact turn, including native readback and Runtime-exit evidence, releases the callback even while custody is still settling. The existing false-done controller handles submitted results and their continuation.
- Allow up to three unique committed block decisions without a proved change in both F and K. The fourth callback continues to turn completion and the existing detector. Unknown F/K supplies no reset or no-progress evidence. An exact duplicate reads the retained decision, and a different digest conflicts. Apply a native block only to its original live invocation within its deadline. If COMMIT won before the reply was lost or expired, retain its count and receipt. Recovery never executes a late block. [automata.md](automata.md)
- A callback governs only its native reply. Task pause, cancel, interrupt, Runtime exit and publication retain their existing admission and evidence paths.

Codex 0.174.0 provides no invocation ID: its Stop input has no such field, and the app-server handler `run.id` is the same for every execution of one handler. Codex does run each Stop execution once, in its own process, never retries a command hook, and applies that process's reply only to that execution within the handler timeout. The Swarm Stop hook command therefore mints the invocation ID once when its process starts, reuses it for every retry of its daemon call within a one-second share of the two-second budget (PowerShell startup before the command took 240–320 ms on the 2026-12-05 stand), and authenticates with the Task Runtime credential (Owner decision, 2026-12-04). An earlier Windows probe ran three preset Stop blocks followed by continue on one native turn, and the command received byte-identical input on executions two through four. On a private Windows run on 2026-12-04, four Stop executions on two turns differed only in `stop_hook_active`, all carried one `run.id`, and the app-server environment reached each hook process. A private Windows stand on 2026-12-05 with Codex 0.174.0 ran one correction turn to three blocks and a continuing fourth Stop (`stop_blocks` 1, 2, 3, 3), each block reaching the model as the next hook prompt. A same-ID repeat of every call returned the retained decision with one Store row per ID. A daemon abort after a block COMMIT and before its reply left one row and one count after restart, and the hook continued. A harness-supplied invocation ID replaces the minted one if Codex adds it. [Stop input](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/hooks/src/schema.rs#L586-L602) · [Handler ID](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/hooks/src/engine/mod.rs#L228-L235) · [One command run](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/hooks/src/engine/command_runner.rs#L218-L300) · [Lifecycle notifications](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/app-server-protocol/src/protocol/v2/hook.rs)

## Deadlines and recovery

- The Stage 8 Runtime reply budget is two seconds, including its call to the daemon. Qualify the outer timeout with startup allowance. Use the existing frame bounds, elapsed-time deadlines and journal. A missing socket, invalid reply, timeout or unavailable Store takes the bounded native continue fallback and reports the cause. A retained offline observation may replay through its original source binding. It never authorizes a block, advances a local counter or proves delivery.
- Extend the existing route doctor with the effective hook configuration and qualified event behavior for the selected executable, adapter surface and OS. Detect a missing callback only on a boundary that expects one. Requalify changed inputs or a missing required event and preserve the exact resumable session. A missing optional callback uses the ordinary controller and next-input path. A failed required route capability uses the existing reasoned wait and growing probe interval. Process deadlines, source drain and custody remain with Stage 6.
- Provider restrictions use qualified native evidence and the existing Hold writer. Text or callback failure supplies a diagnostic. Usage snapshots and functional rate-limit rejection serve separate decisions. Preserve scoped probes and their original operations.

## Vendor qualification

| Surface | Documented capabilities and Stage 8 use |
| --- | --- |
| Claude Code 2.1.335 | The rolling docs describe Stop continuation, SessionStart with a compact source, context injection, and PostToolBatch. StopFailure supplies API-error evidence. Vendor failure rules are per event. The `onFailure` block setting excludes Stop, SubagentStop and background hooks. Qualify actual timeout and Windows behavior on the selected surface. Swarm currently installs three ordinary Agent tool callbacks. [Claude hooks](https://code.claude.com/docs/en/hooks), [release, 2026-12-03](https://github.com/anthropics/claude-code/releases/tag/v2.1.335) |
| Codex 0.172.0 | The tag lists Stop, SessionStart, PreCompact and PostCompact. Stop carries session and turn IDs and `stop_hook_active`. The tagged registry has no PostToolBatch event. Prove effective trust, invocation and failure behavior on Swarm's managed app-server Runtime. [Release, 2026-11-24](https://github.com/openai/codex/releases/tag/rust-v0.172.0) |
| Other adapters | Keep their existing native signals and ordinary context paths. Qualification is per surface. [Adapter contracts](plugins/README.md) |

The initial Task route uses callbacks for bounded continuation and context recovery. Ordinary Agent callbacks, insertion facts and wake delivery retain their generation binding. Stage 8 leaves PostToolBatch aggregation and tool permission decisions outside this path.

## Acceptance

Walk [scenarios 4, 12, 24 and 26](scenarios.md). On the selected Task Runtime qualify duplicate callbacks, stale revision, real timeout, malformed reply, daemon loss on either side of COMMIT, and requalification with the original native session. Capture Stop and Delivery receipts and native acceptance. Check stale or missing compaction callbacks against the next eligible input and the existing elapsed deadlines. Measure p95 and Task throughput on the same ten-Agent workload and base before changing transport.

**Зависит от.** [runtime.md](runtime.md), [task-controller.md](task-controller.md), [automata.md](automata.md), [core.md](core.md), [plugins/README.md](plugins/README.md), [security.md](security.md).

**Этап.** [Этап 8: хуки](../backlog.md#этап-8-хуки).

**Донор:** проверить текущую доставку/хуки и сопоставления событий до переноса: plugins/{claude,codex,opencode,antigravity}/src/{host.rs,events.rs}; upstream Codex hook schema; текущий Claude StopBlock counter и runtime socket entrypoints. Пути старых файлов не являются target modules.
Stage 8 Scope and existing owners — [source_intake.rs:650](../../../crates/eliot-daemon/src/plugin_host/host/source_intake.rs#L650).
Stage 8 Callback binding — [source_intake.rs:735](../../../crates/eliot-daemon/src/plugin_host/host/source_intake.rs#L735), [host.rs:3107](../../../plugins/codex/src/host.rs#L3107), [detector.rs:192](../../../crates/eliot-store/src/task_attempts/detector.rs#L192), [context.rs:1163](../../../crates/eliot-store/src/context.rs#L1163).
Stage 8 Correction delivery and compaction — [task_runtime.rs:460](../../../crates/eliot-daemon/src/plugin_host/host/task_runtime.rs#L460), [Muse compaction receipt](../../../plugins/muse/src/events/mod.rs#L3416), [journal.rs:220](../../../crates/eliot-plugin/src/peer/journal.rs#L220), [turn_control.rs:55](../../../crates/eliot-store/src/task_attempts/turn_control.rs#L55), [source_intake.rs:814](../../../crates/eliot-daemon/src/plugin_host/host/source_intake.rs#L814), [turn_control.rs:176](../../../crates/eliot-store/src/task_attempts/turn_control.rs#L176), [host.rs:2653](../../../plugins/codex/src/host.rs#L2653), [host.rs:2946](../../../plugins/codex/src/host.rs#L2946), [host.rs:4856](../../../plugins/codex/src/host.rs#L4856).
Stage 8 Bounded Task Stop decision — [detector.rs:211](../../../crates/eliot-store/src/task_attempts/detector.rs#L211), [detector.rs:361](../../../crates/eliot-store/src/task_attempts/detector.rs#L361), [task_attempts.rs:2398](../../../crates/eliot-store/src/task_attempts.rs#L2398), [task_execution.rs:268](../../../crates/eliot-core/src/task_execution.rs#L268), [tasks.rs:4367](../../../crates/eliot-store/src/tasks.rs#L4367), [task_records.rs:381](../../../crates/eliot-daemon/src/router/task_records.rs#L381), [task_attempts.rs:2415](../../../crates/eliot-store/src/task_attempts.rs#L2415).
Stage 8 Deadlines and recovery — [journal.rs:292](../../../crates/eliot-plugin/src/peer/journal.rs#L292), [host.rs:858](../../../plugins/codex/src/host.rs#L858), [host.rs:1418](../../../plugins/codex/src/host.rs#L1418), [task_execution.rs:1814](../../../crates/eliot-daemon/src/router/command/task_execution.rs#L1814), [host.rs:2905](../../../plugins/codex/src/host.rs#L2905), [provider_holds.rs:199](../../../crates/eliot-store/src/provider_holds.rs#L199), [events.rs:1412](../../../plugins/claude/src/events.rs#L1412), [events/mod.rs:1851](../../../plugins/codex/src/events/mod.rs#L1851), [provider_holds.rs:481](../../../crates/eliot-store/src/provider_holds.rs#L481).
Stage 8 Vendor qualification — [host.rs:931](../../../plugins/claude/src/host.rs#L931), [tagged events](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/hooks/src/lib.rs#L26-L42), [Stop input](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/hooks/src/schema.rs#L547-L563), [insertion_facts.rs:16](../../../crates/eliot-daemon/src/router/insertion_facts.rs#L16), [context_notes.rs:242](../../../crates/eliot-daemon/src/router/context_notes.rs#L242), [wake.rs:304](../../../crates/eliot-daemon/src/router/wake.rs#L304).

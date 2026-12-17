# Donors

Use existing code before designing another mechanism. Compare the relevant donor's
current implementation before changing ownership, transport or recovery; a narrow
entry point below does not limit what must be read for that change. Each inspected
entry records its revision and date. Undated entries remain reading pointers, not
claims of verification or plug-compatible code. A reference commit is not a runtime version gate.

**Dependency:** use the maintained library directly. **Extract:** copy the named small
helper into Eliot and remove donor coupling. **Pattern:** implement the narrow contract
with Eliot types; do not import the donor application. Pattern-only is not a claim that
copy-ready code exists for Eliot's wire protocol.

## Source-size comparison and reuse boundaries

Measured from pinned checkouts on 2026-12-08 (America/New_York), with Helicon and
OpenCodex remeasured on 2026-12-10. Counts are tracked physical LF-delimited lines,
including a nonempty final line without LF, comments and blanks, in the source
languages listed below. The filtered column excludes identified tests/support,
Rust test-only AST spans, examples/benchmarks, generated and vendored files.
Build/product tools remain included. These are not SLOC or equivalent product scopes.

| Checkout | All selected source lines | After exclusions |
| --- | ---: | ---: |
| [Eliot Swarm](https://github.com/UnknownAlienHuman/eliot-swarm-controller/tree/f0814bc883a187571dbe0b8be3f8c030710f7134) (`f0814bc8`) | 522 418 | 521 919 |
| [Helicon](https://github.com/HarjjotSinghh/helicon/tree/2bb8267945b5b557e178c12fe1219dd34dac0ec5) (`prod`, manifest 0.23.7, `2bb82679`) | 102 433 | 83 817 |
| [OpenAI Symphony](https://github.com/openai/symphony/tree/be10a1b79df723d6d7612b5651c8522704dafb2e) (`be10a1b7`) | 29 142 | 13 854 |
| [ACPX](https://github.com/openclaw/acpx/tree/86988986991c5af56948ee9dee54fae66cfd7bad) (`86988986`) | 168 386 | 47 974 |
| [Delta Claude plugin](https://github.com/zed-industries/delta-claude/tree/f08f8eb5ef8f55e26f0dc36bd3bb7be6f8eb9059) (`f08f8eb5`) | 36 657 | 20 125 |
| [Waku](https://github.com/egoist/waku/tree/10bcd728c9b2f07d664cfece3c8c870d3418ddd2) (`10bcd728`) | 196 072 | 159 760 |
| [CCCC](https://github.com/ChesterRa/cccc/tree/5390d6c2b9833c62bc6fc837f1d2da764a0d5fb1) (`5390d6c2`) | 866 469 | 439 504 |
| [Paseo](https://github.com/getpaseo/paseo/tree/61361219d1953c6df1b58a32886eac76f6bec888) (`61361219`) | 1 868 469 | 912 861 |
| [Agent Orchestrator](https://github.com/OrchestratorInc/agent-orchestrator/tree/59139c054b74c836ac3465abe7784299361a52dc) (`59139c05`) | 2 184 963 | 1 033 675 |
| [Basalt upstream](https://github.com/jesdga95/basalt/tree/a48a775545bdcb2772f866669ea5b3cc3f93a512) (`a48a7755`) | 530 235 | 370 165 |
| [OpenCodex 2.100.18](https://github.com/lidge-jun/opencodex/tree/95c1fd4b92930f85b7160437a861b2306dd50261) (`95c1fd4b`) | 2 361 880 | 974 105 |
| [OpenCodex 2.100.19](https://github.com/lidge-jun/opencodex/tree/202d93b9593928ba81e0323fbde30926f1449e4f) (`202d93b9`, measured before its release) | 2 377 809 | 979 800 |
| [OpenAI Codex](https://github.com/openai/codex/tree/9eeec3ba020abf53d4b0192ad689ed9c917eb6f8) (`9eeec3ba`) | 2 680 686 | 1 122 914 |

Languages/extensions: `.astro, .bash, .bat, .c, .cc, .cjs, .cmd, .cpp, .cs, .cts, .cu, .cuh, .cxx, .ex, .exs, .go, .h, .hpp, .inc, .java, .js, .jsx, .kt, .kts, .lua, .m, .mjs, .mm, .mts, .php, .proto, .ps1, .py, .pyi, .rb, .rs, .sh, .sql, .svelte, .swift, .ts, .tsx, .vue, .zsh`.
Markdown, JSON/lockfiles, CSS/HTML, declarative build files, build output and installed
dependencies are outside this comparison. Test directories include `testing`,
`test-fixtures` and `test-support`; conventional test/spec filenames and Rust
`*_tests.rs` are excluded. AST extraction uses tree-sitter 0.27.0 and Rust grammar
0.24.2. Eliot has no parse errors; Codex has two expression-attribute grammar errors,
manually checked outside test spans. Non-test does not mean runtime-only or that
all generated code can be detected from names/headers.

Helicon's 146-line MSP host and 669-line session facade total 815, but delegate
transport to the locked Muse SDK 1.4.25 and call a separate server, Store and UI.
Its daemon source totals 2 164 lines; server source 6 280. The filtered whole-tree
count includes 46 120 lines under `landing/`; excluding that site gives 37 697,
a different product boundary, not the number to substitute in the table. Eliot's
Muse plugin totals 16 470 Rust lines, including its 157-line binding to shared
native stdio. Replacing that small binding with the complete SDK is not a proven
reduction. The two OpenCodex release revisions are separate snapshots;
neither is an installed harness qualification.

Use the relevant small mechanism, not the donor's whole source tree:

- Symphony `elixir/lib`: 13 070 lines; AgentRunner 216 and Codex AppServer 1 071.
  The worker starts a fresh native thread; it does not implement adoption of the old process.
- ACPX `src`: 44 029 lines, with session/runtime/ACP totaling 27 666. Its session
  owner and journal are not a second Store/queue to place beside Eliot's Runtime.
- Waku OpenCode service plus driver: 954 + 2 389 non-test lines. Service sharing
  applies only to compatible native home/config/credential/MCP identities.
- Delta Claude recording: 2 352 non-test lines. This public plugin is not the
  source of the Delta application or Claude Managed Agents' hosted model loop.

At that snapshot the Basalt extension had 613 Python lines. Its original commit added 698 lines
across six files and no Rust. Together with local-provider efforts, the two latest
PRs add a net 117 Rust lines, not 100k. Basalt upstream C++/CUDA is not vendored in
Eliot. The main snapshot has only 197 Rust test-only rows and 302 example rows;
its 517 785 Rust physical lines cannot be explained by a large test corpus.

Eliot already has one public METHODS registry. The actionable consolidation is
below it: scope-aware durable Runtime operations for Agent and Task, and one
Workspace record/lifecycle. Supervisor, plugin journal and WorkspaceManager are
already shared; repeated operation/state paths are the consolidation target. Task
admission/revision facts and Task-specific WIP/quarantine remain distinct from
native-effect receipts. A current `keep` label is not a source-size budget: current keep files
alone contain 346 557 physical Rust lines. A 50k goal requires replacing and removing
large current mechanisms, not merely finishing the remaining rewrite labels.

## Eliot Runtime source anchors

Rechecked at `5697d1e2` on 2026-12-08: capability declarations in
[Codex](../../plugins/codex/src/capabilities.rs), [Muse](../../plugins/muse/src/capabilities.rs),
[OpenCode](../../plugins/opencode/src/capabilities.rs), [Antigravity](../../plugins/antigravity/src/capabilities.rs)
and [Claude](../../plugins/claude/src/capabilities.rs); platform selection in
[`detached_runtime_enabled`](../../crates/eliot-daemon/src/plugin_host/host.rs), adapter entry points in
[`run_plugin_command`](../../crates/eliot/src/main.rs). These support the current-path note in
the [Runtime contract](../swarm/implementation/runtime.md#граница-отказа), not completed crash qualification.

## L1–L2 implementation map

Target paths are v2 destinations, not claims that these files already exist.

| Need | Mode and source | Put it in Eliot | Exact boundary |
| --- | --- | --- | --- |
| JSON/NDJSON and async child pipes | **Dependency:** `serde`, `serde_json`, Tokio and `tokio-util::codec::LinesCodec` with a maximum frame length | `eliot-plugin` framing; `eliot-daemon/src/plugin_host/` | Use existing codecs/process I/O. One continuous reader and bounded channels. Do not write a new JSON-RPC transport framework. |
| SQLite and CLI | **Dependency:** bundled `rusqlite`; `clap` | `eliot-store`; `eliot` CLI | One writer connection and normal numbered migrations. Use transactions, not event-sourcing/database frameworks. |
| Process birth and Windows Job ownership | **Extract:** [v1 process_group.rs](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/dc6f70aa08ea5fad3da04624ce50c46d45edd57c/crates/swarm-process/src/process_group.rs), especially `process_creation_filetime`, `process_birth_identity` and the Job OS calls | `eliot-daemon/src/platform/windows.rs` and small custody module | Keep OS handle lifetime, birth checks, Job assignment/termination. Replace v1 JSON/error wrappers with local typed data. Do **not** copy `hash_process_image`, named proof identities, scheduler purposes or `swarm_contracts` dependencies. |
| Bounded output on platforms where Tokio is insufficient | **Extract only if needed:** [v1 capture.rs](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/dc6f70aa08ea5fad3da04624ce50c46d45edd57c/crates/swarm-process/src/capture.rs), `PipeRead`, `PipeWrite`, nonblocking pipe helpers | same process-I/O module | Prefer Tokio first. Do not copy `CaptureReceipt`, SHA archives, 64-MiB spool defaults or the capture-file subsystem. |
| One generation for replacement plugins | **Pattern:** [sandbox-driver supervisor.rs at 5043331e](https://github.com/lithoscomputer/sandbox-driver/blob/5043331e9294bfbc98903d0bf3af675f9768198a/crates/sandbox-driver-protocol/src/supervisor.rs), `PluginGeneration`, `PluginSupervisor::current` | `eliot-daemon/src/plugin_host/` | Single-flight replacement, increasing generation, old handles remain stale, failed call is not replayed. Keep one frozen route. Do not import Sandbox/Volume APIs, executable-checksum policy or the whole supervisor. |
| Pure transition function | **Pattern:** [Petri apply.rs at cfd57a52](https://github.com/lithoscomputer/petri/blob/cfd57a52245e54b702d60321d94144800fdd92c2/crates/core/engine/src/apply.rs), `apply` | `eliot-core/src/reducer.rs` | No I/O/clock/randomness in reduction; return new state and effects. Eliot commits before publication. Do not copy graph/IR/firing/join/middleware code. |
| Codex protocol types and native calls | **Generate/use upstream:** [official app-server](https://learn.chatgpt.com/docs/app-server), installed `codex app-server generate-json-schema --out <dir>`; [upstream protocol source](https://github.com/openai/codex/tree/main/codex-rs/app-server-protocol/src) | `plugins/codex/src/native/` | Generate the installed version's schemas; deserialize the required messages into typed structs. Native types stay in the plugin. Do not hand-invent method/field names or import the Codex model loop. |

## Runtime, workspace and transport mechanisms

These are source-reading entry points. Reuse the mechanism through an existing Eliot
owner; an external application's scheduler or storage model is not a prerequisite.

| Layer / need | Source | Use in Eliot; exclude |
| --- | --- | --- |
| L3 Git/fs observation | **Dependency:** installed [Git status](https://git-scm.com/docs/git-status) and [log](https://git-scm.com/docs/git-log); **pattern:** v1 `crates/swarm-kernel-host/src/workspace.rs` at `dc6f70aa`, `git_path_argument` | Invoke the existing CLI under scoped custody; normalize supported Windows verbatim paths and parse bounded porcelain-v2/NUL output. Git 2.55.0.windows.5 and its GPL-v2 license were checked on 2026-10-27. No Git source is copied or linked, and no v1 Forge/workspace executor is imported. |
| L3 filesystem invalidation | **Dependency:** [`notify` 9.0.0](https://github.com/notify-rs/notify/tree/notify-9.0.0), default features disabled | Coalesce Windows/Linux filesystem wake hints. Keep Git readback authoritative and handle Windows overflow and Linux rescan notices. CC0-1.0 and Rust 1.91 minimum checked against the pinned Rust 1.99.1 toolchain. No notification paths or file contents are retained. |
| L3 opened rollout identity | **Dependency:** existing `windows-sys` 0.61.2; [FileIdInfo](https://learn.microsoft.com/en-us/windows/win32/api/winbase/ns-winbase-file_id_info), `GetFinalPathNameByHandleW`; stable Unix `MetadataExt` and Linux `/proc/self/fd` | Shared safe helpers borrow the same open file for full Windows volume/128-bit file ID and final path, or Unix device/inode. Unsupported calls fail without path/mtime/64-bit fallback. MIT OR Apache-2.0, Rust 1.71 minimum inspected 2026-10-28 against pinned Rust 1.99.1. No donor source copied; Codex retains its unsafe-code prohibition. |
| L2 input vs result | [ACPX shared sessions](https://github.com/openclaw/acpx/blob/main/docs/shared-sessions.md), [watch](https://github.com/openclaw/acpx/blob/main/docs/session-watch.md) | Pattern for queued/admitted/started/terminal outcomes. Target: router/Codex result mapping. No queue/flow graph import. |
| L3 live/history recovery | **Pattern:** Paseo [`fetchUntilCurrent`](https://github.com/getpaseo/paseo/blob/56e1eb334fc0acf2bc537cd9a0cafc966c4cb3cf/packages/app/src/timeline/viewed-timeline-sync.ts#L928), `timeline-sync-plan.ts` and `docs/timeline-sync.md`, source-inspected 2026-12-08. | Live attachment and durable timeline coverage are separate: reconnect uses epoch/sequence and forward pages. The inspected loop has no strict advancing-cursor guard; its overflow path may install the latest tail and mark catch-up complete while older history remains backward-pageable. Use the live/history separation, not a claim of complete recovery. Eliot must preserve explicit gaps and bound pagination in its existing source intake; no timeline database or UI import. |
| L3 persisted session vs live process | **Comparison:** Paseo [`AgentManager`](https://github.com/getpaseo/paseo/blob/56e1eb334fc0acf2bc537cd9a0cafc966c4cb3cf/packages/server/src/server/agent/agent-manager.ts#L3484), [`restart-recovery`](https://github.com/getpaseo/paseo/blob/56e1eb334fc0acf2bc537cd9a0cafc966c4cb3cf/packages/server/src/server/agent/restart-recovery/index.ts), and `daemon-worker.ts`, source-inspected 2026-12-08. | The server owns provider sessions, closes them before persisting closed handles, and exits its worker on supervisor loss. Optional startup continuation defaults off; when enabled it consumes a saved running flag and sends `Resume working.` best-effort. This rehydrates provider sessions; it does not preserve a live process across controller failure. Do not replace Eliot's Runtime adoption with automatic prompt resubmission. |
| L3 native store scope and Codex route override | **Pattern:** Codex 0.161.0 [config manager](https://github.com/openai/codex/blob/979011409de0a60b52f179721948e65531d26144/codex-rs/app-server/src/config_manager_service.rs), config loader, `core/src/config/mod.rs` and named `model_providers` override/readback at `97901140`, inspected 2026-10-28 | Native effective config precedes environment selection; config paths use their layer base, while trimmed environment paths use runtime cwd. Use the installed process-scoped override and effective `config/read` to verify the selected provider; do not rewrite owner config. Bind discovery to the verified canonical home/store and reject unproven selection. No upstream source or config/model executor copied. |
| L3 adopted route readiness and URL validation | **Dependencies:** [reqwest 0.13.5](https://crates.io/crates/reqwest/0.13.5), default features disabled with rustls only; [url 2.5.8](https://crates.io/crates/url/2.5.8). Package manifests inspected 2026-10-29: both MIT OR Apache-2.0; Rust MSRVs 1.85.0 and 1.63 respectively, below pinned workspace Rust 1.99.1. | Use reqwest only for bounded readiness reads of the explicit adopted endpoint/path and url for pure binding validation. No model/provider API call and no source copied. |
| L3 worktrees | **Pattern:** [Kandev worktree.go](https://github.com/kdlbs/kandev/blob/04c4d5d022911e4416f0dfa6a6c67d894268ec16/apps/backend/internal/worktree/worktree.go) and `checkout_identity.go` at `04c4d5d0`, inspected 2026-10-27; **dependency:** installed Git 2.55.0.windows.5 | Preserve canonical repository/common-directory/path/branch identity and reciprocal registration; read back before reuse. Use standard Git worktree mutations in scoped custody. No donor code copied, automatic recreation, remote refresh, branch rollback or Task/Environment/cleanup workflow imported. |
| L3 controller-independent CLI sessions | **Pattern:** CCCC [`session_owner/client.rs`](https://github.com/ChesterRa/cccc/blob/5390d6c2b9833c62bc6fc837f1d2da764a0d5fb1/crates/cccc-daemon/src/session_owner/client.rs#L888), [`transport.rs`](https://github.com/ChesterRa/cccc/blob/5390d6c2b9833c62bc6fc837f1d2da764a0d5fb1/crates/cccc-daemon/src/session_owner/transport.rs#L69), `controller.rs` and `shutdown.rs`, source-inspected 2026-12-08. | On Linux and macOS arm64 a detached owner holds multiple local PTY/headless sessions outside the daemon's process tree. Daemon startup discovers owners and takes control of existing actors; new-code factories leave old actors on their original owner. Owner death is a different failure, and normal shutdown stops actors unless preservation was requested. Apply controller/connection separation to Eliot's existing Runtime; do not add another session manager or copy CCCC's factory registry. |
| L3/L6 native service ownership | **Pattern:** Waku [`shared` / `attached` / `revalidate`](https://github.com/egoist/waku/blob/10bcd728c9b2f07d664cfece3c8c870d3418ddd2/crates/waku-core/src/opencode_service.rs#L538) and `driver/opencode.rs` at `10bcd728`, source-inspected 2026-12-08. | Driver start may invoke native OpenCode 2 `serve --service`; catalog/resume discovery only attaches. One service and SSE reader multiplex sessions by native session ID; endpoint replacement updates that same service object. Dropping subscriptions never stops the native service or rewrites its registration. Compare with Eliot's per-generation `OwnedServer` in `plugins/opencode/src/native/server.rs`: reuse requires compatible native store/config/MCP identity, not just the same executable. No GPL source, service framework or UI copied. |
| L3 continuous native output | **Pattern:** conmon [`read_stdio`](https://github.com/containers/conmon/blob/4ceae7092e55445c37663e6e69cb544999588b7b/src/ctr_stdio.c#L112) and [`write_back_to_remote_consoles`](https://github.com/containers/conmon/blob/4ceae7092e55445c37663e6e69cb544999588b7b/src/conn_sock.c#L315), source-inspected 2026-12-08. | The independent monitor writes logs before nonblocking observer fanout; a slow attach client cannot block the native reader. Apply that separation inside Eliot's existing Runtime and shared `peer.rs` journal: retain locally, publish/replay independently. conmon may drop a live observer message; Eliot's durable events still require replay and Store ACK. This is not a reason to drop command results or import an OCI monitor. |
| L4 bounded Runtime adoption | **Pattern:** containerd [`loadShims` / `loadShim`](https://github.com/containerd/containerd/blob/d0b3e1ff7acbe01a8205ff486abb02fadb536f31/core/runtime/v2/shim_load.go#L62) and `shim.go` at `d0b3e1ff`, source-inspected 2026-12-08. | Reconnect existing shims with bounded parallelism and one deadline per shim load, including nested calls; a live shim does not require its original binary to reconnect. Use Eliot's existing Task Runtime recovery controller and operation deadline. Do not add a recovery service or copy container bundle deletion into Git worktree cleanup. |
| L4 fresh worker and native turn continuation | **Pattern:** Symphony [`AgentRunner`](https://github.com/openai/symphony/blob/be10a1b79df723d6d7612b5651c8522704dafb2e/elixir/lib/symphony_elixir/agent_runner.ex) and [`AppServer`](https://github.com/openai/symphony/blob/be10a1b79df723d6d7612b5651c8522704dafb2e/elixir/lib/symphony_elixir/codex/app_server.ex), source-inspected 2026-12-08 at current `main` (`be10a1b7`, commit 2026-09-15). | One worker starts Codex app-server, initializes one thread and continues turns in it; it rechecks the tracker issue after each normal turn. A replacement worker starts a new thread: there is no implemented `thread/resume` or durable native-session recovery. Keep Eliot's Codex plugin, Store/Task controller and Workspace owner. Importing Symphony's scheduler or directory lifecycle would duplicate them; its reused issue directory is not an automatic Git worktree. |
| L4 restart reconciliation | **Pattern:** [controller-runtime reconcile.go at `1c75cb0185ee6eb2e5571b14fd5724acee5c34d6`](https://github.com/kubernetes-sigs/controller-runtime/blob/1c75cb0185ee6eb2e5571b14fd5724acee5c34d6/pkg/reconcile/reconcile.go), `pkg/internal/controller/controller.go`, inspected 2026-10-29 | Read current state by deduplicated key; implement a small Tokio worker. Pattern only: no source or dependency copied, no Kubernetes dependency and no automatic retry of uncertain writes. |
| L7 remote worker handoff and recovery | **Pattern:** Claude Managed Agents public dispatcher [`handoff.go`](https://github.com/anthropics/anthropic-cli/blob/dff49a81ec66dd44b75fb10e25ffa21d2cbc18b3/sandboxes/dispatcher/internal/dispatcher/handoff.go), `reconcile.go`, `exit.go` at `dff49a81`; SDK [`_worker.py`](https://github.com/anthropics/anthropic-sdk-python/blob/c7000d81a2ebb2c449b4b46d4aa70718e1ee5df5/src/anthropic/lib/environments/_worker.py) and `_lease.py` at `c7000d81`; source-inspected 2026-12-08. | Persist exact receiver identity and post-collection handoff before queue ACK; after restart reconcile the claim with session state and pod UID/restart count. A heartbeat 412 makes the SDK abandon its lease, but also occurs after a lost heartbeat response; it does not prove a second owner. Expiry stops local serving without stopping a possibly transferred item. These are remote tool-worker mechanisms, not the hosted model-loop implementation. Keep Eliot's Store/source-intake and Runtime custody; no local queue, lease database or Kubernetes layer. |
| L7 remote session observation | **Documented contract:** Claude Managed Agents [event stream](https://platform.claude.com/docs/en/managed-agents/events-and-streaming), [session threads](https://platform.claude.com/docs/en/managed-agents/session-threads), and [self-hosted differences](https://platform.claude.com/docs/en/managed-agents/self-hosted/differences), checked 2026-12-08. | A caller observes a service-owned session: open the live stream, list durable history, then deduplicate server event IDs. Disconnecting the observer is distinct from interrupting execution. Self-hosted sandbox workers execute tools; the service still owns the model loop. Stream deduplication does not establish idempotent prompt submission. Put this at the adapter/source-intake boundary, without another local harness or session store. |
| L4 rule matching | **Normal dependencies:** [`globset` 0.4.21](https://crates.io/crates/globset/0.4.21), edition 2024, Unlicense OR MIT, Rust 1.88; [`regex` 1.13.1](https://crates.io/crates/regex/1.13.1), edition 2021, MIT OR Apache-2.0, Rust 1.65. Registry manifests inspected 2026-10-29; both compiled with pinned Rust 1.99.1. | Use globset for `glob:` and regex for `re:` in `eliot-daemon/src/automation/definition.rs`. No dependency source copied; exact, `one_of` and `exists` checks stay local. |
| L4 timer schedules | **Dependencies:** [Croner 5.0.1](https://crates.io/crates/croner/5.0.1), MIT, Rust 1.85, and [Jiff 1.1.0](https://crates.io/crates/jiff/1.1.0), Unlicense OR MIT, Rust 1.85. Package metadata inspected 2026-12-03. | Croner parses five-field expressions and searches civil occurrences. Swarm resolves the configured DST rules with Jiff and preserves its elapsed-duration grammar for saved definitions. |
| L4 native `git.fetch` | **Dependency:** installed Git 2.55.0.windows.5 (GPL-v2 license already checked 2026-10-27); official `git-ls-remote`, `git-fetch`, `git-update-ref` and `git-config` docs at `C:\Program Files\Git\mingw64\share\doc\git-doc` inspected 2026-10-31. **Pattern:** v1 `git_path_argument` at `dc6f70aa08ea5fad3da04624ce50c46d45edd57c`. | Use the installed CLI through the ordinary Router/Store path. Reuse [`WorkspaceGit::repository_identity`](../../crates/eliot-daemon/src/workspace_git.rs), [`git_path_argument`](../../crates/eliot-daemon/src/git_monitor.rs) and [the shared process supervisor](../../crates/eliot-daemon/src/scripts/process.rs) for repository identity, Windows argv paths and scoped process ownership. No Git source copied, crate added or new license/import review. |
| L5 mail | **Pattern:** [CCCC connect_message.rs](https://github.com/ChesterRa/cccc/blob/5390d6c2b9833c62bc6fc837f1d2da764a0d5fb1/crates/cccc-contracts/src/connect_message.rs), `crates/cccc-core/src/connect_delivery.rs` and `connect_transport_delivery.rs`, source-inspected 2026-12-08. [MCP Agent Mail](https://github.com/Dicklesworthstone/mcp_agent_mail_rust) remains a separate reading pointer. | Exact delivery/recipient, content binding and independent acknowledgement; retain the original receipt identity before send and reconcile it before retry. Target: existing coordination/mail owner. This narrow mail entry does not replace the CCCC session-owner comparison above. No ledger, scheduler, identity-discovery or liveness-chatter import. |
| L6 MCP stdio | **Dependency:** official [`rmcp` 3.9.0](https://crates.io/crates/rmcp/3.9.0); Apache-2.0; MSRV 1.88; crate download verified with Rust 1.99.1. | Use the SDK directly; no source copied. |
| L6 HTTP origin authentication | **Dependency:** [`jsonwebtoken` 11.1.0](https://crates.io/crates/jsonwebtoken/11.1.0), MIT, MSRV 1.88, inspected 2026-11-07 with pinned Rust 1.99.1. Reuse the already-locked `aws-lc-rs` backend and `reqwest` 0.13.5; PEM features are disabled. | Verify the signed Cloudflare Access application assertion with fixed configured issuer/JWKS/AUD and bounded refresh. Reuse rmcp request extensions and sessions. No copied crypto, OAuth implementation, new service or identity registry. |

## OpenPhoneUse: mobile client and observation surface

Reviewed 2026-12-10: [v0.0.10 / `550d6d8015b2e3c15abe2e6e6a951a8c21c7057d`](https://github.com/joungminsung/OpenPhoneUse/tree/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d), released 2026-12-02, MIT. **Decision:** reuse the external Android application for on-phone work and mobile-content inspection; assess it as a consumer of Eliot's existing remote MCP. No source import or runtime dependency. The [owning scenario](../swarm/implementation/remote-mcp.md#openphoneuse-работа-на-телефоне-и-управление-с-телефона) separates those uses from an unimplemented phone-worker adapter.

Source anchors: [`AgentLoop`](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/app/src/main/java/com/phoneuse/agent/AgentLoop.kt), [`AccessibilityDeviceController`](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/app/src/main/java/com/phoneuse/service/AccessibilityDeviceController.kt), and [`McpClient`](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/app/src/main/java/com/phoneuse/mcp/McpClient.kt). Local screenshot/tree observation is useful for a mobile acceptance result; the outbound MCP client supports text task control, but flattens remote image/audio results. Compatibility of this client with Eliot's Access/Grant deployment still needs a real call. The source-review date and owner's positive app experience are not a Swarm integration benchmark; evidence stays in [STATUS](../swarm/STATUS.md#openphoneuse-2026-12-10).

## LibreChat: retain only what a real continuation needs

Reviewed 2026-12-17: [`b3701195`](https://github.com/LibreChat-AI/LibreChat/tree/b3701195f68d16235f869d5ad83e0fd2b5adffb7), MIT. **Pattern only, for 1d:** [the lazy saver](https://github.com/LibreChat-AI/LibreChat/blob/b3701195f68d16235f869d5ad83e0fd2b5adffb7/packages/api/src/agents/checkpointer.ts#L226-L259) drops clean ordinary graph checkpoints that no resume needs. A durable pause retains all its pending writes, including markers that prevent completed siblings from running again. Subagents and event actors have different retention rules. This is not a claim of zero application writes or crash-safe execution. In Eliot, keep required Runtime/Store facts and remove duplicate ordinary event payload only after migrating its actual readers. Check writer cost on an ordinary turn and then exercise a pause or recovery on the same path; do not buffer proof of a native effect only in memory.

**Compare, do not import:** [LibreChat job claim](https://github.com/LibreChat-AI/LibreChat/blob/b3701195f68d16235f869d5ad83e0fd2b5adffb7/api/server/controllers/agents/request.js#L1299-L1348) and [pre-registered child completion](https://github.com/LibreChat-AI/LibreChat/blob/b3701195f68d16235f869d5ad83e0fd2b5adffb7/packages/api/src/agents/subagentCompletionWakeup.ts#L842-L888) split work across storage boundaries. Eliot already [admits Task creation atomically](../../crates/eliot-store/src/tasks/admission.rs) and [wakes the accepted parent from committed child state](../../crates/eliot-store/src/tasks/aggregate.rs). Use lost-ack and lost-wake tests at those existing boundaries. No second idempotency store, checkpoint system, scheduler, or automatic tool replay.

## Desktop UI library (D12 M0, 2026-11-25)

**Dependency:** [windows-rs](https://github.com/microsoft/windows-rs) by git on
its default branch, with no `rev`, `tag` or exact version; `Cargo.lock` records
the resolved commit (`5a875c078eb9` on 2026-11-25: `windows-reactor`,
`windows-collections`, `-core`, `-future`, `-reference`, `-time` and `-window`
0.101.0; `windows-threading`, `-link`, `-result` and `-strings` 0.100.1).
MIT OR Apache-2.0, used under MIT; the license texts ship in each crate.
`rust-version` 1.95 at that commit, below the pinned toolchain 1.99.1. Target:
`apps/swarm-desktop`; the library is used directly and no source is copied.

## Provider quota pattern (k92, inspected 2026-11-16)

OpenCodex release 2.84.0, local source
`C:/Development/Rust/projects/opencodex-repair-20261013`: **pattern only**, no
code import or dependency. Claude: `src/providers/quota/vendor-probes-oauth.ts`
and `claude-cli-identity.ts`; Antigravity: `src/providers/quota/antigravity.ts`
and `src/oauth/google-antigravity.ts`; OpenCode: `opencode-go-transport.ts`,
`opencode-zen-rate-limit.ts` and the actual read-only usage reader in
`src/providers/quota/vendor-probes-key.ts`; Muse: `muse-subscription-usage.ts`.
Targets are the owning plugin quota modules. Reuse the fixed read-only endpoint,
window mapping and truthful absence patterns; never import OAuth refresh,
account management, synthetic backoff, the proxy application or its UI. Native
credential locations/schemas were verified against the installed CLI/keyring.

Muse allowance readback uses OpenCodex 2.100.8 (`@bitkyc08/opencodex`, MIT),
`src/providers/muse-key-quota.ts` and `src/providers/muse-subscription-usage.ts`,
as **pattern only** for per-account spacing, in-flight sharing, failure backoff
and stream observations. The Muse adapter invokes the vendor CLI.

## Mechanism comparisons

Each row gives its inspection date and source. The 2026-11-25/26 comparisons used
Eliot `8b90472d`; updates dated 2026-12-08 use `5697d1e2`; the 2026-12-10 review
uses `f0814bc8`. Older observations are
historical until rechecked. These are **pattern** boundaries, not runtime qualification
or measured savings; implementation status belongs in the existing backlog.

| Mechanism / inspected source | Existing Eliot owner | Decision |
| --- | --- | --- |
| Same-key quota read sharing: OpenCodex [`readEntry` / `readProviderApiKeyQuotas`](https://github.com/lidge-jun/opencodex/blob/95c1fd4b92930f85b7160437a861b2306dd50261/src/providers/quota-key-accounts.ts#L117-L178), rechecked at `2.100.18/95c1fd4b` and `dev 202d93b9` on 2026-12-10. A bounded `flights` map joins readers; current identity/epoch fences cache publication. | [`router/catalog.rs`](../../crates/eliot-daemon/src/router/catalog.rs), `quota_for_snapshot`, `CatalogCache`; [`router/quota.rs`](../../crates/eliot-daemon/src/router/quota.rs), `AllowanceReads`. | **P8a1:** ordinary quota cache misses still independently call `plugin_host.quota`; the four interactive reader slots do not merge requests. Add bounded quota in-flight state inside the existing catalog, keyed by verified `ModelSourceIdentity`, using the model-read mechanism without its result type or freshness policy. Preserve caller deadlines, owned native cleanup, current-login/executable checks and uncached Busy. Retained Muse allowance already shares reads and stays with its account owner. Do not copy the donor's API-key identity, HTTP probe, account pool or last-good policy. Duplicate work is source-derived; latency savings are unmeasured. |
| Changed CI feedback: OrchestratorInc [`ciFailureSignature` / `reviewCommentsSignature`](https://github.com/OrchestratorInc/agent-orchestrator/blob/819f5324bbd9ca51f894761a0160a3509923ce08/backend/internal/lifecycle/reactions.go) at `819f5324` (`main`, 2026-11-26). | The retired `pr-checks.py`, `pr-checks.toml` and `red-main.py` used per-head notification dedupe. [Pre-cutover source](https://github.com/UnknownAlienHuman/eliot-swarm-controller/tree/aba7e6dd81e7341ddfee9a07b7179834e399ce50/config/recipes) | A future explicit watch that reports changed checks on the same head needs the canonical result/check identity alongside PR/head. It must preserve ordering and the normal mail receipt boundary for unknown outcomes. |
| Review navigation: Delta [review and sync](https://delta.dev/docs/agents/review-and-sync), documentation checked 2026-12-08. Eliot implementation rechecked at `5697d1e2`. | [`Router::agent_diff`](../../crates/eliot-daemon/src/router/patch_digest/diff_text.rs), [`AgentDiffRequest`](../../crates/eliot-core/src/api/git.rs), desktop [`pane_ui.rs`](../../apps/swarm-desktop/src/ui/pane_ui.rs) and [`diff_ui.rs`](../../apps/swarm-desktop/src/ui/diff_ui.rs); [Fluent Changes contract](../design/fluent-design-system.md#111-changes). | **Already wired:** Changes reads bounded `agent.diff` text, rereads a selected truncated file by path/generation and renders unified/split patches. Eliot's `Last turn` means current changes in files reported by the last completed turn; Delta also documents a historical comparison from a transcript point. Preserve that distinction. No second diff service, snapshot store or donor UI is needed to finish the existing view. |
| External agent integration: Delta [Claude Agent](https://delta.dev/docs/agents/claude-agent) and [Cloud Runners](https://delta.dev/docs/agents/cloud-runners), documentation checked 2026-12-08. | Native harness plugins and their transport/session owners. | Delta connects Anthropic's Claude Agent through ACP; that agent owns its loop and login. This integration runs on desktop; web and Cloud Runners can display its turns but cannot run them. It is distinct from Delta's own agent and from Claude Managed Agents. Use native harness APIs at Eliot's existing adapter boundary; the product docs do not establish Delta's internal process lifetime across crashes. |
| Recording ACK and retry: Delta Claude plugin [`outbox.ts`](https://github.com/zed-industries/delta-claude/blob/f08f8eb5ef8f55e26f0dc36bd3bb7be6f8eb9059/hooks/recording/outbox.ts) and [`delivery.ts`](https://github.com/zed-industries/delta-claude/blob/f08f8eb5ef8f55e26f0dc36bd3bb7be6f8eb9059/hooks/recording/delivery.ts) at `f08f8eb5`, source-inspected 2026-12-08. | [`EventSink::commit`](../../crates/eliot-plugin/src/peer.rs), [`retry.rs`](../../crates/eliot-plugin/src/retry.rs), [`source_intake.rs`](../../crates/eliot-daemon/src/plugin_host/host/source_intake.rs). | **Already owned:** the plugin persists records before delivery, validates append receipts, advances only the contiguous ACK prefix and retries unchanged sequences. Eliot already has the shared Runtime journal and Store commit-ACK boundary. No per-adapter outbox or retry owner. This plugin records an externally running Claude Code session through the Delta CLI; it does not launch Claude or reveal the whole Delta application's runtime. |
| Attach-only checkout reuse: Kandev [`reuseRequiredWorktree`](https://github.com/kdlbs/kandev/blob/fd9c766e85d5c295045109480eed5d841ecbb35f/apps/backend/internal/worktree/manager_lifecycle.go) and [`InspectCheckoutIdentity`](https://github.com/kdlbs/kandev/blob/fd9c766e85d5c295045109480eed5d841ecbb35f/apps/backend/internal/worktree/checkout_identity.go) at `fd9c766e` (`main`, inspected 2026-11-26). | [`workspaces.rs`](../../crates/eliot-daemon/src/workspaces.rs), [`workspace_git.rs`](../../crates/eliot-daemon/src/workspace_git.rs), Store [`workspace.rs`](../../crates/eliot-store/src/workspace.rs). | **Already owned:** reuse preserves an existing checkout; missing/inconsistent identity does not authorize recreation. Eliot also checks reciprocal registration and process custody. Kandev's process-local repository mutex is not a durable lease; no pool/prewarm implementation was found in the inspected creation path. No new lock layer without a demonstrated cross-slot race. |
| Managed checkout storage: Delta [worktrees](https://delta.dev/docs/concepts/worktrees) and [Delta & Git](https://delta.dev/docs/concepts/delta-and-git), documentation checked 2026-12-08. | Existing Git worktrees and the [Git/filesystem work-truth contract](../architecture.md#work-truth-lives-in-git-and-the-file-system). | DeltaDB synchronizes continuous file edits; default managed checkouts are not Git linked worktrees. A thread may also use an existing local checkout or discovered linked Git worktree. Retain Eliot's Git/filesystem authority: copying DeltaDB would add a second work-history and synchronization owner. Review ergonomics can be used independently. |

The OpenCodex source pin is distinct from an installed/npm release version. Delta's
plugin source is open; its application behavior above is documented, not source- or
runtime-verified. This comparison neither imports code nor adds dependencies.

## Helicon and updated OpenCodex, 2026-12-10

Helicon's current inspected release is [0.23.8, `84646d22`](https://github.com/HarjjotSinghh/helicon/tree/84646d227bdd5aa4e80728675c673e1ea2a8bf83),
published 2026-12-10, with Muse SDK 1.4.28. The source-size table retains its earlier
`2bb82679` snapshot. The transport/session/view-tail files below are unchanged between
these two revisions; the server delta reports a failed port bind cleanly. SDK upgrade,
UI/accessibility fixes and packaging do not introduce a new session-recovery mechanism.
The official Muse SDK source remains
[`1.4.28/98e9647d`](https://github.com/meta-models/muse-code-sdk/tree/98e9647d51652e3cc0a8cffc28b360617f14fe2c).
OpenCodex's current release is [2.100.19, `202d93b9`](https://github.com/lidge-jun/opencodex/releases/tag/v2.100.19),
published 2026-12-10 07:30 UTC; this is the same revision previously inspected as `dev`.
The prior 2.100.18/`95c1fd4b` anchors below retain the provenance of their findings.
The inspected changes below are source evidence, not a live qualification of either donor.

| Mechanism / source | Existing Eliot owner and decision |
| --- | --- |
| Helicon [`mspHost.ts`](https://github.com/HarjjotSinghh/helicon/blob/2bb8267945b5b557e178c12fe1219dd34dac0ec5/packages/daemon/src/mspHost.ts#L53-L137) and [`sessions.ts`](https://github.com/HarjjotSinghh/helicon/blob/2bb8267945b5b557e178c12fe1219dd34dac0ec5/packages/daemon/src/sessions.ts#L208-L343): a small SDK transport binding and native method facade. | Muse's native client already aliases shared Rust stdio; P8c removes repeated Agent/Task operation lifecycle, with P8c2 reusing the existing publisher. A Node sidecar or full SDK session loop would add another owner. Native command ACK, terminal outcome and process exit remain separate. |
| Helicon [`hostKey`](https://github.com/HarjjotSinghh/helicon/blob/2bb8267945b5b557e178c12fe1219dd34dac0ec5/packages/server/src/server.ts#L2195-L2203) / [`hostFor`](https://github.com/HarjjotSinghh/helicon/blob/2bb8267945b5b557e178c12fe1219dd34dac0ec5/packages/server/src/server.ts#L3185-L3257): one in-memory local host per account/workspace, with shared startup; SSH uses the remote location and its login. Its [`close`](https://github.com/HarjjotSinghh/helicon/blob/2bb8267945b5b557e178c12fe1219dd34dac0ec5/packages/server/src/server.ts#L899-L929) closes owned hosts. | Keep Eliot's existing Runtime/process owner. Muse Task identity is installed in the native process environment before spawn; account/workspace alone cannot key a shared process across Attempts. Reuse implementation before considering process pooling. Helicon's normal close and persisted sessions do not prove survival of its controller crash or adoption of the old live process. |
| Helicon [`viewTail.ts`](https://github.com/HarjjotSinghh/helicon/blob/2bb8267945b5b557e178c12fe1219dd34dac0ec5/packages/server/src/viewTail.ts#L119-L126): bounded page catch-up, overlap tracking and adaptive rest; the [UI broadcast](https://github.com/HarjjotSinghh/helicon/blob/2bb8267945b5b557e178c12fe1219dd34dac0ec5/packages/server/src/server.ts#L1963-L1993) has no durable downstream ACK. | Native repair belongs in the existing source intake. Preserve explicit gaps and exact event identity; a UI replay window cannot replace the Runtime journal or Store COMMIT ACK. Do not add Helicon's SQLite/UI projection beside the existing Store. |
| OpenCodex #9411 [`acpResumeOwner`](https://github.com/lidge-jun/opencodex/blob/95c1fd4b92930f85b7160437a861b2306dd50261/src/server/responses/replay-owner.ts#L7-L27) and `agy-acp/adapter.ts`: retained native continuation is tied to a live WebSocket connection/conversation and compatible runtime. | P2 already retains exact operation/scope/session; plugin adapters retain native identity. The donor is a provider gateway with temporary connection-owned reuse, not a replacement daemon-independent Runtime. No second replay owner or generic session registry. |
| OpenCodex #9413 [`frame-work.ts`](https://github.com/lidge-jun/opencodex/blob/95c1fd4b92930f85b7160437a861b2306dd50261/src/adapters/cursor/frame-work.ts) with `connect-decompress.ts`: ordered asynchronous compressed Cursor frame handling. | Eliot's stdio and OpenCode SSE readers already parse in order with frame bounds. P1a separates retained intake from Store availability while preserving that order. A Cursor protobuf/decompression queue does not simplify the native protocols Eliot currently consumes. |
| OpenCodex #9442 [`opencode-service.ts`](https://github.com/lidge-jun/opencodex/blob/95c1fd4b92930f85b7160437a861b2306dd50261/src/cli/opencode-service.ts): an attached background service does not inherit a newly launched client's injected config; eligible clients use `--standalone`. | Eliot already uses owned `serve` and standalone metadata CLI reads. P8b must preserve effective home/config/credential/MCP identity before any sharing. Do not add that client flag to `serve` or import another service probe/manager. |

OpenCodex #9410's ten-line bracket-suffix helper is also not a universal model
normalizer: Eliot already carries exact provider/model identity and a separate native
variant. Trimming an opaque selector would change its meaning. The readiness contract
was rechecked separately in [the existing proxy document](../harnesses/opencodex.md).

OpenCodex 2.100.19's [replay-refusal projection](https://github.com/lidge-jun/opencodex/blob/202d93b9593928ba81e0323fbde30926f1449e4f/structure/data-planes/replay-refusals.md#client-projection)
exposes a real boundary bug: Codex 0.175.0 drops the custom reason from a generic
HTTP 429, while Eliot interprets that remaining status as rate-limit and pre-work
evidence. P8a corrects the existing classifier, preserving uncertain effects and
explicit native limit codes. The [Codex contract](../swarm/implementation/plugins/codex.md#инварианты-и-отказы)
records the complete source chain and the unavoidable loss of plain-429 specificity.
No additional replay service or proxy-specific header parser is introduced.

OpenCode [2.5.1/`d98c6c18`](https://github.com/anomalyco/opencode/tree/d98c6c183c72d0f9aa66108721b2a27c04936df2)
adds no reason for another Swarm service: native [MCP connection selection](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/mcp/index.ts#L900-L912)
already owns compatible remote pooling, startup and reconnect. P8b1 removes
ordinary inherit's blocking MCP inventory polling at Eliot's existing adapter boundary.
Effective Swarm transport identity remains distinct from connectivity. Native
[`provider.quota` / `retryAfterMs`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/to-session-error.ts)
already fit Eliot's terminal restriction path; no copied quota parser or retry loop.

## Reuse procedure

For a dependency, add the narrow needed features and use its API. For extraction, copy
only the helper and required support functions, retain license notices, replace old
project types, and connect its caller in the same change. Record repository/commit/path
in a source comment or PR; no donor dossier, receipt, generated inventory or approval
packet is required.

If extraction drags in a scheduler, proof system or several application crates, stop
extracting that route. Use the already-selected library/OS API and the donor's small
behavioral contract instead. A donor is evidence, not an architectural authority.

v1 is preserved on branch `archive/v1-final` at
`dc6f70aa08ea5fad3da04624ce50c46d45edd57c`. Its original notices remain in that tree.
Never import its Task/Attempt/review/acceptance schema, compatibility executors,
per-adapter journals, policy hashes, executable provenance or audit tooling.

# Что проверено и что гипотеза

Каждый замер или наблюдение записывайте одной строкой с меткой «измерено» или «наблюдалось», датой и кратким выводом, а подробности оставляйте в PR.

Команды Python в исторических замерах ниже относятся к указанным Git-ревизиям до P3; текущий запуск описан в [инструментах разработки](tools/README.md).

> История наблюдений v2.6. Числа и внешние сведения ниже относятся к указанным датам/версиям; это не подтверждение реализации нынешних контрактов. Автоматы и проверки изменены 01.12.2026: актуальный результат даёт `swarm-dev automata`; прежнее число строк не служит гарантией полноты. Сводка — [ARCHITECTURE.md](ARCHITECTURE.md).

**Зачем.** Правило 11: механизм попадает в первую волну, только если без него задача не переживает сбой или его эффект измерен. Агент, который опирается на механизм, должен знать, измерен ли он. Не выдавать гипотезу за факт.

**Метки в документах.** «измерено», «доказано в песочнице», «доказано в прототипе» — запуском; «проверено по коду», «вывод по коду» — чтением исходников, запуском нет; «только документация», «по CHANGELOG» — официальные страницы; «гипотеза» — не проверено, указан план замера или этап; «отложено», «убрано» — не в первой волне. Пороги детектора и сроки — стартовые значения.

**Наблюдалось 28.12.2026, Stage `5a630664`, Task `01MAZET4QCFPFM4AJQPHBYCXC0`.** После Stop в 18:12:19.447 EST отправитель сообщил неизвестный исход (.456), а сверка установила отказ запуска (.490). Выданный до запуска credential помешал принять этот отказ: при пустых process/session/turn и готовом Workspace остались неизвестный Stop и живой scratch. Выдача credential не доказывает вызов spawn.

### Agent restart with Task reconstruction stalled, 2026-12-15 UTC (#2519 addendum)

**Measured on Windows at `eab1f5b2a`** with a temporary Rust probe. Reopened a private Store with one accepted Resume and 1,000 unrelated Unknown Stops. The controller handed off only that Resume and stalled immediately before the first Task recovery snapshot. The command stayed Accepted while its custody probe was pending. With Task recovery still stalled and a second Agent’s probe pending, releasing only `a1` generation 1 advanced the original ID to Dispatched in generation 2 in 56.9283 ms, with zero evidence writer pages. Reopening confirmed one `command.dispatched` and all 1,000 Stops unchanged. A separate inventory check preserved creation order, rowid ties and the targetless dispatched user event exception. The probe stopped before native handoff.

### Scoped Agent command readback, 2026-12-15 UTC (#2519)

**Measured on Windows at `ef3526564`** with Rust 1.100.1 and SQLite 3.54.1. A temporary controller probe used private migrated Stores with 0 / 1,000 unrelated eligible Unknown Stops across another Agent and a later generation. With generation 4 holding the reservation, draining generation 1 emitted no capacity event. This drain, a scoped `capacity.released` and an ID-only wake each visited one command index entry (`SQLITE_SCANSTAT_NVISIT`) and used one writer page in both runs. Ready-key insertion to Task reconciliation spawn took 148.1 / 49.0 µs, 56.8 / 54.0 µs and 52.0 / 47.0 µs respectively.

### Coalesced drains and lost wakes, 2026-12-15 UTC (#2519)

**Measured on Windows at `ef3526564`** with 0 / 1,000 unrelated Stops. Duplicate hints for generations 1–3 visited 3 / 3 command rows, used 1 / 1 evidence pages and scheduled the ready Task in 51.3 / 52.5 µs. Overflowing a two-slot channel with three drains forced a rebuild with 3 / 1,003 initial visits, 1 / 16 pages of up to 64 IDs and 66.6 / 52.7 µs to scheduling. Three later ID lookups added no pages. In all five pairs the Task was scheduled before any evidence write, each original Stop became Applied with one `command.resolved` and zero `command.dispatched` events, and unrelated Stops stayed Unknown. These are single scheduling observations without a live harness.

### Missing and malformed command wake keys, 2026-12-15 UTC (#2519)

**Observed on Windows at `3ee2edc8d`** with three eligible commands in a private Store. Feeding `next_task_wake` and `command_controller_keys` a burst containing `a02`, `invalid`, a valid `a1` generation and a separate command ID selected exactly the two valid commands without rebuilding. The ID alone selected one. An unaddressed `source.closed` and a `process.exited` missing its generation each rebuilt all three. An account-only release and a Task turn completion each woke their own key and selected zero Agent commands.

### Ready-to-dispatch path on the #2519 scheduling pass, 2026-12-15 UTC (#2519)

**Checked in source at `d4deb6b`; corrects the earlier one-round bound. Wall-clock ready-to-dispatch timing was not re-run (owner order: no local builds; production tests).** The spawn timers above stop at `reconciles.spawn` (`controller.rs:427`); true dispatch is `workers.spawn` plus `dispatches.insert` (`controller.rs:585-588`), observed via `reconciles.join_next_with_id` (`controller.rs:571`). Each loop pass runs at most one `read_command_wakes` admission round of up to 64 IDs (`controller.rs:436,955-956`) and one snapshot-only `read_resource_wakes` (`controller.rs:463,980`) before `select!` services exactly one ready branch and the loop re-passes — so dispatch observation can follow multiple admission rounds, not one: whenever the completion branch loses to another ready branch (for example `yield_now` while command backlog remains, `controller.rs:501`), the next pass admits the next page first. In the quiet scoped case the single queued page drains on the first pass and later passes skip admission (queue empty), so exactly one round precedes observation unless new wakes arrive; in the forced rebuild all 16 pages admit one per pass, so unlucky select order can put many rounds before first observation. The worker itself is snapshot-only when a Runtime control is already due (`task_execution.rs:191,220-221`) but awaits admission on other actions (`:228,245-254`); the seeded probe action is not retained, so no per-action worker bound is claimed here. Pair-sensitive totals on the whole ready-key-to-`dispatches.insert` path remain only the seek visits and evidence pages, measured as 1/1 visits and 1/1 pages for the no-capacity drain, the scoped event and the ID-only wake; 3/3 visits and 1/1 pages for the cross-generation burst; 3/1,003 visits and 1/16 pages for the forced rebuild. Dispatch fires once per ready key (`controller.rs:397-401,427,432`, single handle at `:571-588` with no await before spawn) and settlement counts stand as measured (each original Stop Applied with one `command.resolved` and zero `command.dispatched` events; unrelated Stops stayed Unknown). Production close-out must time ready-key insertion through `dispatches.insert` on the same ready Task for each pair and report those times with row visits, writer pages and settlement counts; the admission-round count before observation in the rebuild pair is part of that measurement.

### Idle Task result after a Git read failure, 2026-12-14 (#2482)

**Measured on Windows at `22f93a829`** with Git 2.56.1.windows.2 and a disposable Rust caller using the real controller, Store and worktrees. Moving `.git` aside after admission caused one `rev-parse` exit 128. Restoring it without a Task event triggered no immediate work. Operation `01M9VXKXV1ZNY66C6RME7BTVX6` retried once, 12 ms after its two-second deadline. Event 2 settled submission 1 at revision 1 in `checking`.

### Pending results during unrelated Stop and Cancel requests, 2026-12-14 (#2482)

**Measured at `22f93a829`** with four pending submissions and Git unavailable. At 0, 32 and 64 completed controls, the controller had run 9, 89 and 182 iterations, started 4, 8 and 13 observations and acquired 28, 62 and 105 result writer leases. Store recorded 32 pauses and 32 cancellations. After Git returned, result events 75, 70, 69 and 71 settled submissions 1–4 respectively, once each with their original IDs and revision 1.

### Task controller restart during a Git outage, 2026-12-14 (#2482)

**Measured at `22f93a829`** after another 32 Stops and 32 Cancels. Recreating the Router and controller and reopening SQLite during the outage gave 184 cumulative iterations, 20 observation starts and 146 result writer leases before restoration. Result events 71, 75, 69 and 70 settled submissions 1–4 once each. Across both four-Task runs the minimum same-Task interval was 2,038 ms. All nine submissions reached `checking` with matching `done_seq`, cleared waits and no resubmission. Attempts were seeded. Native stop proof and whole-process crash recovery were outside the probe.

### Disk claim receipts and independent model choices, 2026-12-14 (#2491)

**Measured on Windows at `29bfaadf0`**, 201 samples per path with 0 and 1,000 unrelated waiters. Reclaim selected only the current ready and claim-gated disk waits (p99 0.928/7.134 ms). Both expired timers also fired. Independent selection with two models on one permitted profile selected reviewer, aggregate reviewer and analyst (projection p99 0.634/5.676 ms). An independent model on an excluded profile selected none. Both paths took zero writer locks. Shared-profile pairs were supplied directly to the projection because Task routes exclude legacy profiles. Control selection p99 was 0.574/1.461 ms for Stop and 0.882/1.105 ms for Cancel.

### Disk reclaim and project assignment wakes, 2026-12-14 (#2491)

**Measured on Windows at `0d79c3b7d`** with 0 and 1,000 unrelated waiters in private Stores. The cleanup signal selected the sole replacement disk wait. With reserve available, the Store cleared the wait, approved replacement and planned a Start without restart. A local lease claim selected only that project's eligible manager, whose workflow authorized a Start. Release selected no duplicate. With 1,000 waiters, ordinary Agent results and unrelated releases still selected zero keys, a matching release selected one and control selection took zero writer locks. Stop/Cancel p99 after the local build was 13.370/9.687 ms, versus 36.465/11.755 ms during compilation. These timings end at dispatch selection.

### Task wake selection and control latency, 2026-12-14 (#2491)

**Measured on Windows** at `1db576364` and `69b3863af` with 1,000 unrelated waiters. Ordinary Agent results and unrelated releases queued zero keys, a matching release queued one, and lag recovered 1,006 keys across all four roles. Stop/Cancel selection p99 fell from 14.156/18.209 to 9.879/1.684 ms with zero global deadline reads and zero no-op writer acquisitions per control (previously one and eight). At `ab98140f8` manager admission planned a Start on the allowed fallback and required independence excluded same-model routes for all three independent roles.

### Mandatory check progress after root exit, 2026-12-14 (#2513)

**Measured on patched `7481fad59`** in disposable Windows Jobs and unprivileged Linux groups (WSL2), respectively, with an 8 s quiet window and 5 s sampling. Linux initially missed stalls when the exited leader's I/O was unreadable. After retiring its counters, a quiet child with redirected streams triggered one notice at 15.437/15.418 s and ran until natural completion at 26.062/26.046 s. Cancel at 22 s after one notice yielded `Unknown { reason: InterruptedSuccess, quiescent: true }` on both. CPU-active children produced no notices. A stall spanning root exit produced one notice in 36 s per platform. The probe measured runner messages without Store persistence or the production 30-minute wait.

### Merge-train publication under concurrent Owner controls, 2026-12-14

Measured 2026-12-14 (#2358) across four loads. Publication held the writer for at most 78.334 ms per call, and claiming tasks dominated cumulative writer time in load A.

### Windows stack overflows in Codex chat and Owner Inbox, 2026-12-13

**Measured on private Windows x64 stands.** Rust 1.100.1 MSVC, Codex CLI 0.174.0, base `5f8373a7d7a778f13492edd230cddc8e3557afc6`, fix `3e462ab99a7468b03c51da0c10ced3080ada9920`. The patched binaries were built from the working tree before commit. Debug preceded formatting and release reported `0.2.0-dev+g5f8373a7-dirty`.

**Base debug reproduction.** On a fresh stand, `launch --profile qa --chat` exited 4 with `plugin_transport_unknown`. Plugin stderr reported that thread `main` had overflowed its stack. The Owner read the resulting `unknown_command` item with `inbox` and ran `inbox decide unknown_command/<subject>@<revision> failed --arg reason=confirmed_plugin_stack_overflow`. IPC closed before the reply, the CLI exited 4 and the daemon process exited with `0xc00000fd`. Windows Application event 1000 recorded `0xc00000fd` for both the plugin at 09:43:18 UTC and the daemon at 09:44:08 UTC.

**Debug frames.** A disposable Rust reader decoded x64 PE unwind records and resolved symbols on the same host. The executable stack reserve stayed at 2 MiB. These are individual frame sizes in bytes.

| Frame | Base | Fix |
| --- | ---: | ---: |
| `run_plugin_command` poll | 576,960 | 246,720 |
| [Windows detached Codex runtime](../../crates/eliot-daemon/src/platform/windows/runtime.rs#L383) poll | 379,168 | 47,760 |
| [RPC dispatch](../../crates/eliot-daemon/src/router/rpc.rs#L315) | 818,448 per poll, nested twice | 383,472 during construction, then at most 48,880 per generated handler poll |

The Windows runtime pins the adapter before entering the task-local scope and `select!`. The router returns the selected future before polling it, so [the bound Inbox action](../../crates/eliot-daemon/src/router/owner_inbox.rs#L209) can enter `command.resolve` without retaining the outer `owner.decide` dispatch frame.

**Post-fix runs.** Each row used a separate stand with private app-data and Codex homes. On each, the base debug chat crashed with the read-only Codex profile. After `daemon stop --drain` reported zero owned processes, the patched daemon reopened that Store. The Owner checked that the subject and revision matched, ran the same Inbox decision, then started a fresh chat with the same profile. Neither unresolved launch was retried.

| Patched build | Owner decision and readback | Fresh Codex chat and readback |
| --- | --- | --- |
| Debug | Exit 0, original command `failed`, empty inbox, daemon running | Exit 0, `applied` / `ready`, `show` reported `idle` with a native thread |
| Release | Exit 0, original command `failed`, empty inbox, daemon running | Exit 0, `applied` / `ready`, `show` reported `idle` with a native thread |

The private workspace-write profile returned Codex `windowsSandbox/readiness` = `notConfigured` on patched debug. Successful runs cover read-only chat startup without a model turn. All stands were removed.

**Integration check, 2026-12-13 UTC.** Rebuilt the original base, publication commit and merged code on the same Windows host. Each unknown command came from a separate `5f8373a7d` debug launch with Codex CLI 0.174.0, `gpt-6-luna`, read-only permissions and no prompt. All four launches exited 4 with `plugin_transport_unknown` and main-thread stack overflow diagnostics. Windows Application event 1000 recorded `0xc00000fd` at 14:32:49–50. The original daemon crashed on the Inbox decision at 14:33:14 with the same exception. For each other decision, the original daemon drained with zero owned processes and the replacement read the same subject and revision before deciding.

| Binary | Owner Inbox decision | Fresh Codex chat |
| --- | --- | --- |
| Publication `21886dd5c` debug | IPC closed, CLI exit 4, Tokio worker stack overflow, `0xc00000fd` at 14:33:52 | Succeeded on a separate stand, `applied` / `ready` |
| Merge `5adc199c5` debug | Exit 0, `cmd show` confirmed Owner resolution to `failed`, empty Inbox | Exit 0, `applied` / `ready`, idle with native reference |
| Merge `5adc199c5` release | Exit 0, `cmd show` confirmed Owner resolution to `failed`, empty Inbox | Exit 0, `applied` / `ready`, idle with native reference |

Both merged daemons reported `running` and zero unknown commands after chat startup. No unresolved launch was repeated. All stands were removed. Frame sizes above refer to the original pair of builds.

### Queued commands on the project page and in `swarm status`, 2026-12-13

**Measured on private Windows stands, Rust 1.100.1.** On `ddcd165ac98702b726be673267daa68b8db4323a`, an idle Agent with one passive next-input note gave 1 in the desktop's project total and 0 unsettled commands in the CLI. The original production row was not inspected. The earlier single-project Store run (receipt `01M9QX3R3D034G3N5APNV00FX5`) could not distinguish project and fleet scope.

The candidate built before commit `bc4c71f627b4a90bb06b07a47e09788b806cc1dc` had two registered projects. Alpha retained the note. Only Beta received a SEND. A disposable Rust driver called `Store::dispatch` while the Agent was busy and again after it became idle, then supplied the completed turn and command binding before `Store::settle(Applied)`. The desktop's `client::sidebar_status` and `client::chat_organization` and the CLI's text and JSON status calls used real daemon IPC.

| Beta SEND | Alpha project commands | Desktop fleet | CLI queued | CLI unsettled |
|---|---|---|---|---|
| Queued | 0 | 1 | 1 | 1 |
| Dispatched | 0 | 0 | 0 | 1 |
| Applied | 0 | 0 | 0 | 0 |

One pending launch in Alpha gave project work queue 1 and both fleet command counts 0. With 1 accepted and 129 queued SENDs in Beta, both counts were 130 while status showed 64+ unsettled. The candidate clients received no count from the base daemon. Receipt `01M9R3J967F1MX0JJE1AF25AY0`, sequence 762111. WinUI rendering and native harness execution were not exercised.

**Checked in source.** The [project page Fleet row](../../apps/swarm-desktop/src/ui/assignment_ui.rs#L1868) reads the sidebar value. [Sidebar](../../crates/eliot-daemon/src/router/owner_inbox.rs#L73) and [status](../../crates/eliot-daemon/src/router/status.rs#L112) both call [the fleet Store count](../../crates/eliot-store/src/store/drain.rs#L281). Separate refreshes can observe different commits.

### P7d — local rebuild and publication, 2026-12-13

**Compilation on Windows.** At `d51a574fcbbe19282e0edf894a82b6787ddabbd4`, Rust 1.100.1 passed `cargo build --locked -p eliot-daemon` and `cargo clippy --locked -p eliot-daemon --all-targets -- -D warnings` in fresh target directories. The worker source is identical to `a00c1d07f`. The change removed the base revision’s call to `start_publication` at line 557. The [rebuild branch](../../crates/eliot-daemon/src/router/task_publication.rs#L633) awaits `prepare_publication` at line 652 and continues the bounded loop at line 666.

**Measured on Windows, Git 2.56.1.windows.2.** A disposable Rust driver called the [publication worker](../../crates/eliot-daemon/src/router/task_publication.rs#L615) on the same machine at base `77bfe1bcbb309859a9d10407c06e58ff7a06c97e` and code head `a00c1d07f47309f4c7fa2c9ef8fa37e17eda3dbd`. Each run used a fresh SQLite Store, checkout and local bare origin. The driver seeded an accepted candidate on FIFO ticket 7, advanced main independently by one commit and ran `git --version` for each required rebuild check. No Forge or model ran.

Elapsed time starts at first dispatch. The driver allowed a second dispatch at 5 s. Each cell records one run, including Git and scan time.

| Required checks | Base after dispatch 1 | Base after dispatch 2 | Code head after dispatch 1 |
| --- | --- | --- | --- |
| 1 | Passed, `merge_test` still sending at 2.201 s | Published at 8.154 s | Published at 5.197 s |
| 2 | Both passed, `merge_test` still sending at 3.385 s | Published at 8.312 s | Published at 6.965 s |
| 0 | Prepared, still integrating at 0.569 s | Review at 6.192 s | Review at 1.762 s |

**Zero checks (C3).** With task review disabled and matching patch IDs, [rebuild settlement](../../crates/eliot-store/src/task_integration.rs#L957) emitted `task.step_rebased` with `review_required=true` and `carried_review=null` on both revisions. SQLite recorded `planned_tickets=7` then `status=review, queue_ticket=7`. Only the secret scan ran. There was no squash or push step. The bare main OID stayed unchanged in each run.

**Nonempty checks (C4).** Each run planned all four steps on ticket 7 and ended with one published main push. Git readback showed exactly one added commit containing both changes. The code head required no redispatch even when elapsed time exceeded 5 s. These worker timings do not measure a live daemon or a fixed speedup.

**Observed 2026-12-13.** The Windows update readiness RPC queued behind the Store writer. It now reads the fault flag captured when the writer last released the lock.

### Daemon update under concurrent Store writes, 2026-12-15

**Measured on a private Windows stand.** The daemon and CLI at `f372b22a` ran `swarm --data-dir <stand> daemon update <adf52bb2> --wait-seconds 180 --json` with zero turns and a production-sized synthetic Store. A separate SQLite connection inserted one tick about every 100 ms until it saw the backup manifest. Excerpts from the seed and update logs follow.

```text
Store bytes 1818488832
77.6289064s snapshot .eliot.db.update-01M9WJVPJ7SHMAWTVJ1SM19N8T.tmp starts at Some(0), preceding tick 534
sealed tick count and max (534, 534)
140.6446015s manifest published, last tick 1060
200.7488832s updater exit code: 0 backup IDs {".eliot.db.update-01M9WJVPJ7SHMAWTVJ1SM19N8T.tmp"}, commits with backup file 526, during growth 82
first 534 last 1060 live count 1060 max 1060
```

Restart `01M9WJVPJ7QGQN63NRZMB180C4` returned `ready` (PID 49520 → 21780, `backup=null`). The replacement reported `admission=open` and `store_write_faulted=false`. The single snapshot stopped at tick 534 and the live Store retained all 1,060 commits. This run preceded the cleanup guard adjustment and did not exercise rollback.

**Net change.** The original task (`5700b1f71` to `141016788`) added 99 lines and removed 102 (net −3). Main already contained the single-copy path. Against review base `66e4a39b`, the guard in `6e54f148` added 4 and removed 2 (net +2). Including these 17 evidence lines, the resubmission adds 21 and removes 2 (net +19).

### Update readiness C3 — two-Agent private stand, 2026-12-13 UTC

**Windows, historical failure reproduced.** On a private stand running `87508bd6`, stopped Codex a1 generation 1 and removed its clean worktree with Git. The Git operation bypassed Swarm’s removal command. Updating to `1c45e341` returned `partial` (restart `01M9QHN4J5W1Q13VCDPNGFJD89`). The sole resume was refused with `profile_error`, “Codex workspace must be an existing directory”. The stored decision matched the response. Updating that stand again from `1c45e341` to `1686bbbea` returned `ready` with zero probes and one `workspace_removed` exclusion (restart `01M9QHX27ZG0EX6M7VQ42YBHAR`).

**Windows, merged build, 11:16–11:19 UTC.** A separate hidden stand ran `ec8fcc89709baaa5470a771389f828065241f03b`. Launched two promptless Codex CLI 0.174.0 Agents with the `codex-luna` profile (`gpt-6-luna`) and `--workspace <scratch-repo> --worktree --wait`. Both reached idle. After `stop a1` settled and the quiet period elapsed, `worktree remove a1 --generation 1` returned `applied` (command `01M9QHQAQGZVEPXTGZS21WHG2X`, result `removed`, `branch_retained=true`). Git listed only the scratch repository and a2's checkout.

Ran the candidate CLI with `--data-dir <stand> daemon update <candidate> --wait-seconds 90 --json`. The replacement reported `1686bbbea5d7c7f5c91bca40d99ac34a9ff90451` and SHA-256 `57047a220fa62c43aa181e6d8d462e4ccf27ae9406413c401782943ccf075a77`, matching the built executable. The saved `daemon update --health-decision 01M9QHX0GC0Q3JP6D66E40QVG0 --json` and update response agreed on the full `startup_health` object. Selected response fields follow.

```json
{
  "restart_id": "01M9QHX0GC0Q3JP6D66E40QVG0",
  "state": "ready",
  "startup_health": {
    "source": "readiness_probes", "state": "ready", "coverage_complete": true, "requested": 1, "omitted": 0,
    "evidence": [{"state":"ready","subject":{"agent":"a2","binding":"55a89b0e7c0da9f46dbde7cc0cc524bf8b31abaf8f6515ddfa2acb52785a2025","generation":1,"harness":"codex","kind":"resume"}}],
    "exclusions": {
      "terminal": {"count": 0, "examples": []},
      "workspace_removed": {"count": 1, "examples": [{"agent": "a1", "generation": 1}]}
    },
    "summary": {"ready": 1, "refused": 0, "unknown": 0, "not_dispatched": 0}
  }
}
```

Both `ls --json` reads returned `total=2` and `truncated=false`. Directory checks agreed with Git before and after the update.

| Agent | Before update | After update | Worktree before and after |
|---|---|---|---|
| a1, generation 1 | stopped | stopped | absent |
| a2, generation 1 | idle | idle | present |

During shutdown the old daemon logged SQLite code 8 and stayed alive after logging `daemon.stopped`. The updater completed without manual intervention after about two minutes. Replacement `status --json` showed `running`, admission `open` and `store_write_faulted=false`. Both private stands returned `removed` on teardown and their directories were absent. No model turn was sent.

The earlier two-Agent run from `78160d4e` to `16b1e696` also returned `ready` (08:39–08:43 UTC, restart `01M9Q90CM50NBY381TY445X5T1`).

### P10a WinUI 3, 2026-12-13

**Измерено.** Windows, 13.12.2026, приватный стенд на базе `0ea5e2ef4` с изменениями P10a. В WinUI 3 через UI Automation (OpenCode, `opencode/muse-ember-1.1-free`) для a1/g1 выбраны Effort low и Send. `agent.get` вернул ревизию 1, Details различил запрошенный low и подтверждённый OpenCode default. В чате появился ответ `P10A_OK` (turn.completed 53). У a3/g1 кнопка Approve once после события request.opened 147 дала один command.applied 153 и request.resolved 154, панель сменилась ответом `P10A_REQUEST`, ход окончен 158. После выбора medium у a3 и перехода к a1 в a1 остался low. Порядок прихода позднего ответа не форсировался.

**Проверено по коду.** Источники относительно `apps/swarm-desktop/src/` — курсор и проекция `client.rs:650`, `feed.rs:85,139,277`, `chat.rs:1229`, `ui/chat_ui.rs:580,650,689`, `ui/chat_ui/live_feed.rs:151`, `ui/monitor_ui.rs:488`. Привязка действий и исходов — `ui/chat_ui/drafts.rs:118`, `ui/chat_ui.rs:1069,1279,1374`, `ui/configure_ui.rs:77,212`, `state.rs:253`. Удаление скрытых веток и защита от поздней страницы — `nav.rs:252,281`, `ui/shell_ui.rs:1797`. Ветка configure проверяет владельца мутации и совпадение Agent, generation и epoch. Неустановленный исход оставляет прежний ID. Потерю ответа configure в этом запуске не вызывали.

**Измерено отдельным вызовом кода Monitor.** Подписка на отчёты всех Agents использует тот же клиент с отдельным фильтром и курсором (`ui/shell_ui.rs:801,2413`, `monitor.rs:1507,1611,1986`). При потере двух изолированных процессов OpenCode клиент Monitor на реальном IPC прочёл первый `x.user.agent.attention` (181) до курсора 215, освободил a1/g1 по снимку g2 без recovery, затем с 215 получил инцидент a2/g1 (226, next 227) и сохранил его для состояния Lost. Чтение кэша и подписки проверено отдельно от отрисовки свёрнутого окна. Стенд удалён через `stand down`.

### UI-1. Исход мутации в desktop, 2026-12-13 UTC

- **Воспроизведено на Windows.** На main `282e3caef` и `b9fa800d7` после `busy`, `timeout` или `internal` ledger выдавал новый ID для того же ключа, а команда считалась завершённой. В `8f32277f9` все четыре пути сохраняли ID после отказа `frame_too_large`. На `b9fa800d7` и `ab458813e` только Inbox продолжал ждать после `unsupported`, `stale_revision`, `stale_generation` или `stale_turn`.
- **Проверено запуском на `650518d4e`.** Временная Rust-проба без сети проверила 20 кодов, отсутствие квитанции и восемь состояний команды. При первой отправке ledger, команда, Inbox и Task признали все пять отказов окончательными. Запрос в 4 МиБ до добавления перевода строки отклонён до отправки (`crates/eliot-client/src/rpc.rs:1158-1167`). При недоставленном ответе (`unknown`, `crates/eliot-daemon/src/daemon.rs:1998-2004`), `busy`, `timeout` и `internal` все четыре пути сохранили ID.
- **Граница проверки.** Проба использовала общий классификатор `apps/swarm-desktop/src/live.rs:104-117`, `state.rs:230-255` и ветви ошибок из `ui/inbox_ui.rs:147-160` и `ui/task_ui.rs:286-295`. Ошибка чтения квитанции оставила Inbox и Task в ожидании. При повторе Task с прежним ID четыре отказа из ревью также не сняли ожидание. WinUI и демон не запускались, повтор внешнего эффекта на стенде не проверялся.

### Frozen Task base and refusal evidence, 2026-12-13

- **Measured on Windows with Git 2.56.1.windows.2.** A throwaway Rust caller used a temporary SQLite Store and Git repository. The Task branch merged two commits after its frozen base. Local main advanced again, while origin/main pointed to the first included commit.
- **Before.** At `77bfe1bcb`, the generated card omitted the base. The refusal read “Task result includes newer main commits after its frozen base. Reapply only the Task changes onto the frozen base before submitting done.”
- **After.** At `c940225b4`, throwaway Task `01M9PY2H2SH5YGZYNYAYTSPDQG` retained its comparison base through handoff and card refresh. [The workspace writer](../../crates/eliot-daemon/src/workspaces/task.rs#L1337) produced this section in `.swarm/task.md` in the linked worktree.

> Frozen base: `db45bd07b00a0aa039d6b368bc3efce2717a32ca`
>
> Do not merge newer main into this branch or rebase onto newer main. The integrator rebuilds the result on fresh main. If the integrator requests rework, integrate only the exact main commit it specifies.

[The refusal](../../crates/eliot-daemon/src/router/task_records.rs#L1616) for merge `3c75f510` listed each included main commit once.

> Task result includes newer main commits after its frozen base db45bd07b00a0aa039d6b368bc3efce2717a32ca. Extra commits: e6dc575b26675f0e3f842b1c2f298c3078bdf0c6, 89cfc99b89f8c19ab63070a26e360e0f02fece58. Reapply only the Task changes onto the frozen base before submitting done.

The clean Task commit and explicit integration rework passed the gate. Forcing `rev-list` to exit 129 in the throwaway build yielded all 513 expected OIDs inline via `git log`. For 8,193 commits, the saved evidence blob `19a0bfd7f3ab9d278b94a79584d77ef6ae3d8a25` matched the full Git list after private repository garbage collection. These runs exercised daemon functions directly. Live providers and production recovery remain unverified.

### CORE-1 — native stdin, 2026-12-12

- **Measured on Windows.** A throwaway Rust probe ran the `NativeWriter` implementation from each revision with `LinesCodec` and an inert `AsyncWrite` replacing `ChildStdin`. It accepted `abc` from `abcdef\n`, then blocked until the 80 ms send deadline. After `Unknown`, the probe restored writability and called `close_input` through a clone, then `shutdown_input`.
- **Before.** At `87508bd66` and `0c5c1aac6`, close completed the line (3 → 7 bytes, newline received). Blocking from byte zero gave 0 → 7. Injecting a write error in either send path reproduced both results.
- **After.** At `d0393cf17`, all three cases returned `Unknown` and dropped the writer. The receiver stayed at 3 → 3 or 0 → 0 through shutdown, with no newline. A subsequent send returned `NativeNotDispatched`. A deadline before dispatch left a fresh writer usable. Live harness effects remain unverified.
- **Source.** In [native_transport.rs](../../crates/eliot-plugin/src/native_transport.rs#L1628), `send` (1628) and `send_wait` (1681) replaced separate failure branches with `discard_partial_write` (1685) under the same lock (+17/−19 Rust lines, net −2). Stdio, ACP and Claude already called these methods.

### P7b — ordinary Workspace cleanup on Windows, 2026-12-13 UTC

**Measured at 04:44–04:49 UTC on Windows build 26300 with Git 2.56.1.windows.2.** A throwaway Rust caller ran `WorkspaceManager::remove` in a fresh temporary Git repository and SQLite Store per case. Each repository had a linked `topic` worktree. The Store started with a stopped Agent, a dispatched `worktree.remove`, a `removing` Workspace and its directory identity. Readback checked the command and Workspace rows, the files on disk, `git worktree list --porcelain` and the branch ref.

On `77bfe1bcb`, 900 empty directories in a clean checkout caused `busy` with `ACL journal exceeds 64 KiB` before Git dispatch. A small clean tree was removed. Tracked edits survived with `dirty`, and an open writer survived with a Windows sharing violation.

| Case on `fd1bdd376` | Command / Workspace | Native Git removal dispatched | Observed result |
| --- | --- | --- | --- |
| Clean, small and 900-directory cases | `applied` / `removed` | Yes | Both checkout directories and registrations disappeared. Only the main checkout remained registered. Both `topic` refs survived. |
| Tracked edit, direct and pinned-tip cleanup | `failed` / `ready` | No | `dirty`. Both checkouts stayed registered and the file still contained exactly `WIP`. |
| Live writer | `unknown` / `unknown` | No | `workspace_git_custody_unknown`. The probe held a writable file handle and seeded a `running` process record for its own PID. After removal returned, it appended `live` through the same handle. The checkout stayed registered and the appended bytes were present on disk. |

An unknown process and an open runtime stream each kept the checkout with the same custody refusal. Restart recovery of an activated legacy journal restored write access, cleared the journal and returned the Workspace to `ready`. This run exercised the removal worker with seeded custody evidence. It did not exercise live harness shutdown or exclusion of unmanaged same-user writers.

**Rechecked after merging `f2f24e5a1` at `c85d44342`, 07:12 UTC.** On the same Windows and Git versions, five fresh repositories and Stores reproduced the table above (probe exit 0). Both clean cases left one registered checkout. Both dirty cases and the live writer left two. The writer appended `live` through its original handle after the custody refusal and read back `baselive`. All five `topic` refs still pointed to their original commits. No Workspace retained a `removal_write_guard` marker.

### OpenPhoneUse, 2026-12-10

- **Сообщено владельцем:** приложение опробовано и оценено положительно. Это практическое качественное основание использовать его для мобильных сценариев; версия установленного APK, выбранная модель и количественные результаты не сообщены.
- **Проверено по исходникам:** [v0.0.10, `550d6d8015b2e3c15abe2e6e6a951a8c21c7057d`](https://github.com/joungminsung/OpenPhoneUse/tree/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d), релиз 2026-12-02: локальный Android agent loop, Accessibility/screenshot-путь и исходящий Streamable HTTP MCP-клиент. Remote MCP image/audio-блоки превращаются в текстовые заглушки; локальное наблюдение экрана — другой путь.
- **Применение и предел проверки:** [работа на телефоне, пульт Swarm и мобильная приёмка](implementation/remote-mcp.md#openphoneuse-работа-на-телефоне-и-управление-с-телефона). Авторизация OpenPhoneUse в текущем Swarm, создание/завершение Task через него и обратное управление Android из Eliot не запускались. Код продукта и live-настройки не менялись.

### P1b и P2a

**Перенос на `dfb4b83fe`, 13.12.2026 UTC, Windows, Rust 1.100.1, `32f228a81` (task.note № 755976).** Временный Rust-сценарий с извлечёнными проверками Codex и демона и настоящим Store в отдельной SQLite воспроизвёл запись чужого thread на `4010c7265`. После переноса при несовпадении ID readback вернул `null`, подставленный ответ отклонён до записи, пустая custody и время записи не изменились, Store не допустил первый ввод. Для нового и точно возобновлённого thread до готовности доступна identity для custody, повтор start вернул `Unknown`, после готовности — исходный thread. Проверка Agent сохранила чтение подтверждённой сессии при неизвестном SEND и отклонила чужое поколение.

Четыре случая из таблицы ниже повторены через `Peer` в памяти и дисковый `Journal` с EOF и обрывом ACK. В отдельной SQLite после открытия заново оба SEND остались unknown до поздних событий. Повтор source batch не изменил квитанцию. Для Task один `turn.completed` подтвердил первый ход и позволил завершить проверку Stop. Полный запуск демона и вендорского сервиса не проводился.

**Повторная проверка после переноса, 13.12.2026 UTC, Windows, Rust 1.100.1, `816460343` (task.note № 724570).** Временные Rust-сценарии повторили четыре случая из таблицы ниже с настоящими `PluginConnection` и дисковым `Journal`. В отдельной SQLite после миграций проверены оба перехода из unknown в applied, отказ повторной отправки и смены привязанного хода. Для Task проверили требование terminal при Stop, для Agent — чтение terminal по точному ходу.

**Codex, C1, проверка после ревью, 13.12.2026 UTC, Windows, Rust 1.100.1, `bae72fdd4` (task.note № 730003).** Временный сценарий `resume_custody` использовал извлечённые участки обработки ответа, обоих readback, повтора start и проверки демона с настоящим `Store::record_task_native_session` в SQLite после миграций. Вход — пустая custody, ожидаемый ID `other`, ответ `thread`. В `4010c7265` метод `task.start_readback` выдавал чужой thread и Store записывал его. В `bae72fdd4` результат `null`, записей нет, поля сессии, времени и хода не изменились. Возвращённый thread остался локально для остановки. Подставленный чужой ответ отклонён и на границе демона до записи. В обеих версиях проверка готовности не пропустила первый SEND. Пустой слот задан сценарием, обход действующих проверок внешнего усыновления в работе не воспроизводился.

При отказе MCP после создания или точного resume метод `task.start_readback` возвращает связанную сессию. Повтор start сообщает `Unknown` до готовности и возвращает тот же thread после установки обработчика событий. Проверки привязки и готовности — `plugins/codex/src/host.rs:2369–2386,3460–3476`, проверка перед записью — `crates/eliot-daemon/src/plugin_host/host/task_runtime.rs:1144–1168`. Для Agent на `816460343` извлечённое условие допускает чтение подтверждённой сессии при неизвестном SEND, отклоняет повтор start и чужое поколение.

**Проверено на инертном транспорте 13.12.2026 UTC, Windows, Rust 1.100.1, код `7b7eb9332`.** Временные проверки запускались отдельно от штатных тестов. Результаты записаны в Task как `task.note` № 701077 и 701110. После добавления общей проверки готовности для трёх обработчиков повторный запуск подтвердил `NativeNotDispatched` для SEND, проверки effort и interrupt при несовпадении ID и при отказе MCP (№ 701244).

**SEND, C4.** В `review_scoped_wire` два конца канала `PluginConnection` работали через поток в памяти. В каждом запуске получатель прочитал SEND и закрыл канал без ответа (EOF) либо оборвал подготовленный ACK. После открытия того же дискового журнала проверка повторила исходный ID, прочитала сессию по исходной привязке Runtime и вызвала Stop. Пока Stop ждал ответа, получатель передал поздний `turn.completed` через `events.put` и дождался ACK. После Stop проверка снова предъявила исходный ID.

| ExecutionScope | Сбой | Кадров SEND всего | Повтор ID после открытия журнала / после Stop | Readback | Stop | Поздний terminal |
| --- | --- | ---: | --- | --- | --- | --- |
| AgentGeneration | EOF | 1 | Unknown / Unknown | thread | agent.stop | late, ACK |
| AgentGeneration | Потерян ACK | 1 | Unknown / Unknown | thread | agent.stop | late, ACK |
| TaskAttempt | EOF | 1 | Unknown / Unknown | thread | shutdown | late, ACK |
| TaskAttempt | Потерян ACK | 1 | Unknown / Unknown | thread | shutdown | late, ACK |

**Store.** В отдельной проверке `scoped_send_proof` начальные строки заданы в изолированной SQLite после миграций. В обоих scope после повторного открытия базы неизвестный SEND сохранил ID, отмена и повторный dispatch его не заменили. Поздняя квитанция привязала ход `late` один раз. Проверки Stop допускали завершение только после записи terminal для этого хода. Вендорский сервис, аварийное завершение демона и реальная Linux process group в этих сценариях не участвовали.

### Always ON доступ, 2026-12-08

Основания: обезличенный эксплуатационный отчёт, предоставленный владельцем 2026-12-08; отдельные read-only вызовы через подключённый Windows MCP в тот же день; source review Swarm main `632a364ac719ff7f7da92ff793b27e65abccbdea`. Сетевая карта, identity, настройки доступа и исходный отчёт в публичный репозиторий не переносятся.

- **Сообщено владельцем:** stock Home Link уже установлен; Muse использовал LAN/SSH для доступа к ПК; Muse и ChatGPT/Dot вызывали инструменты отдельного Windows MCP; коннектор Swarm проходил MCP discovery. Успешное обновление OAuth после истечения access token в отчёте относится к Windows MCP; оно не доказывает такой же исход каждого другого подключения.
- **Повторно наблюдалось:** `PowerShell` через подключённый Windows MCP, `swarm --version` и `swarm status --json` вернули успешные ответы. Демон и его `cloud_mcp.health` сообщили `running`. Узкое чтение локальной конфигурации показало, что набор Task manager methods шире старого списка из отчёта. Состав Grant — конфигурация, а не доказательство удалённого выполнения этих методов; ни topology, ни значения identity не опубликованы.
- **Проверено по коду:** общий HTTP → `eliot-client` → METHODS/Grant → Store путь уже реализован. Реестр и MCP в `crates/eliot-core/src/api/discovery.rs`, `crates/eliot/src/mcp.rs`; HTTP identity и Grant — `crates/eliot/src/mcp/origin_auth.rs`, `crates/eliot-daemon/src/config.rs`, `crates/eliot-daemon/src/router/auth.rs`. Текущий код предоставляет search/run/read, а `daemon.status` не допускается RemoteManager.
- **Не квалифицировано этим изменением:** выполнение каждой Task mutation через Muse/Dot, отзыв Grant во время сессии, потерянный ответ с readback, полное завершение Task и автоматическое пробуждение клиента. `running`, внешний `401`, наличие tool и принятая Task — разные уровни свидетельства. Не запускались новые Tasks, перезапуск/обновление демона или изменения live Grants.

Рабочий маршрут и инструкция продолжения — [remote-mcp.md](implementation/remote-mcp.md#always-on-вход-менеджера-и-продолжение-задачи); роль устройства — [muse-gadget.md](implementation/plugins/muse-gadget.md). Статус реализации по-прежнему задаёт [backlog](backlog.md), эта запись фиксирует только основания наблюдений.

### Циклы модулей (SCC), 13.12.2026

На `f2f24e5a1` команда `swarm-dev scc <каталог src> --json` для каждого из четырёх крейтов (`eliot-core`, `eliot-daemon`, `eliot-plugin`, `eliot-store`) показала `max_cycle = 0` и `cycles = []`. Результат совпадает с [порогами](tools/ratchet.toml#L14-L17) и [составом циклов](tools/ratchet.toml#L38-L41).

### Реализация этапа 0 после #1270, 01.12.2026

База — `e251d0da`. Удалены Claude/Antigravity quota readers, keyring helpers и OpenCode Go quota export; Console usage сохранён. Memory API проверяет metadata файла входа и узкий payload-фильтр. External route отделён от quota readback и использует собранное окружение запуска; старые no-readback snapshots не применяют квотную политику. Text warning Antigravity сохраняется как Failure с диагностическим hint; старые однозначно атрибутированные Hold очищает Store. Это результат чтения кода и реализации; наличие входа и доступность CLI не подтверждены реальным запуском.

Локально выполнен `SWARM_RATCHET_BASE_REF=origin/main python3 -I docs/swarm/tools/ratchet.py`: 239 строк переходов, 14 counters, 0 проблем; target_docs — 0 ошибок; code-map — 527 записей, 608 Rust-файлов, 0 inferred, 0 ошибок. `git diff --check` — без ошибок. Удалено ребро daemon → rusqlite. На этапе 0 оставались два исключения desktop. В замере SCC для eliot-plugin анализатор перестал учитывать ложное ребро из комментария или литерала. Код цикла не менялся.

Сборочная приёмка точного head SHA — ручной Rust workflow, Linux и Windows, fmt и Clippy; результат хранится в PR реализации. Полные test suites не запускаются до готовности продукта. Windows Memory API с приватным входом и реальные vendor CLI в этой среде не запускались; исходники и Clippy не закрывают эту квалификацию. Доноры и будущие этапы этим срезом повторно целиком не аудированы.

### Проверка плана #1267, 01.12.2026

База — main `c50e7c21`; работа меняет целевые контракты и карту переноса, а не реализует Task/runtime. Независимо разобраны одиннадцать сквозных путей, затем исправлены найденные разрывы: scoped resume после конфликта, provider fallback первого запуска, no_change checks, terminal cloud, aggregate parent review и актуальность Gate перед sending. Дополнительно определены local Windows профиль, очередь повторного review, контрольные команды при перегрузке/полном диске и границы native child/usage. Содержательные решения и источники — [исторический PLAN, раздел 11](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/f0814bc883a187571dbe0b8be3f8c030710f7134/docs/swarm/PLAN.md#результат-смысловой-проверки-на-базе-c50e7c21).

Отдельный свежий агент составил планы этапов 0 и 1 только по документам. Его три пробела закрыты явными контрактами deps/SCC baseline, Store ownership inventory и совместимого ErrorCode; неизвестная wire-строка ограничена прежними 128 символами. Source-аудит карты читает релевантные механизмы/вызывающих; `checked` не означает построчного чтения всех больших файлов. Ни покрытие карты, ни check.py не доказывают работу будущей системы. Живые Windows, cloud и восстановление после сбоя остаются приёмкой соответствующих этапов.

Замер среза #1268 (итог `ddeb54e3`, база `c50e7c21`), 01.12.2026: `SWARM_RATCHET_BASE_REF=origin/main python3 -I docs/swarm/tools/ratchet.py` — ok. Check.py: 231 строка переходов, 14 counters, 0 проблем; target_docs: 0 ошибок; codemap: 525 записей, 610 Rust-файлов, 0 inferred и 0 ошибок. Нынешние Rust-рёбра/циклы не изменились и остаются в baseline. Rust-продукт этим срезом не менялся; Clippy, новые тесты и runtime-прогоны не запускались.

---

### Agent deletion recovery

**Windows recheck on 2026-12-13 after the restore fence landed.** A temporary Rust probe ran 18 SQLite restart cases on `58037531b` and 23 on the port (Store blobs `faa4eeb09`, `7e65d2457`, `96c6e48de` for the files below). Both early exits rolled back on the port. The original ID was admitted once and the next process kept the unresolved attempt fenced. Five cases returned `deleted` twice and 15 retained the Agent with `Unknown` twice. The additional restore check used a different checkout sharing the reserved Git common directory. Both attempts returned `Busy` without leaving a deletion receipt or plan. Swarm notes `01M9R9NXVRQN69PDBCAMMGDA31` (780725) and `01M9R9RHFATTWBB1D2DY7R62VJ` (780905) record the baseline and port results.

**Measured on Windows, 2026-12-13, #2322 and #2323.** Temporary Rust probes ran six cases on base `8e4abb11ab5d71d7f0250199040c6dfaecd740ad` and 27 on the port. Each case used its own SQLite file, a stopped Agent and a registered artifact. After the first process exited, two successive processes reopened the Store and called `inspect_agent_delete` with the original ID and payload. Line references below use the port in `crates/eliot-store/src/` (Git blobs `73a598161` for agent_lifecycle.rs, `e66775dce` for cleanup.rs and `96c6e48de` for cleanup/replay.rs).

| Interruption point | Base on reopen | Implementation on reopen |
| --- | --- | --- |
| Outer pending insert, before retaining the plan (`agent_lifecycle.rs:569`) | `Unknown`, no apply receipt | Forced exit 77. A fresh process found zero writes and zero plans, with the artifact still registered. Store admitted the original ID once. |
| Plan retained, before inner admission (`agent_lifecycle.rs:579–581`) | `Unknown`, no apply receipt | Forced exit 78. The same zero-row and artifact checks passed and Store admitted the original ID once. In both exit cases, another restart after admission returned `Unknown` for the unresolved attempt. |
| Exact `worktree.remove` Applied, workspace removed, inner item still unknown | `Unknown`, item unchanged | `deleted` on both reads. The original inner item became `removed` and the Agent row was gone. |
| Inner item settled by `settle_cleanup_item`, before outer finish (#2279) | `deleted`, item removed | Same result on both reads. |

On the base, exits 77 and 78 followed separate commits. The port used temporary exit hooks inside the transaction that commits at `agent_lifecycle.rs:593`. Both retries that admitted work returned a path reservation and left two receipts and one consumed plan. The other cases used exit 79 after preparing durable state, including seeded command and workspace rows where applicable.

Five of the 27 cases returned `deleted` twice. In addition to the two above, ordinary `cleanup.apply` replay repaired the item without returning a new attempt token, a resumed Agent matched its generation 2 removal marker despite a generation 1 artifact, and a legacy unmarked workspace matched the artifact generation. Both callers use the same proof (`cleanup.rs:2555`, `cleanup/replay.rs:91,116–178`).

All 20 controls retained the Agent and returned `Unknown` twice. The missing command and wrong generation also stayed unresolved on the base.

| Negative controls | Cases |
| --- | ---: |
| Missing command or wrong derived ID, principal, generation, target, verb or state | 7 |
| Wrong workspace branch, command marker, target generation or path, stale command after resume or resume without a marker | 6 |
| Missing apply receipt, missing plan, changed plan digest, unresolved native item or admitted work without a result | 5 |
| Pending snapshot with no inner evidence or with an unconsumed plan and no apply receipt | 2 |

Swarm task notes record the base reproduction in `01M9R46R2SM73ZTR8P187J612V` (764490) and the port results in `01M9R49G36EBJ5Y4K9XM0DC5C8` (764724). The earlier run on `2944e4aa2` is recorded in `01M9QJ0MQPRSYG7RRNQ2X7SWHB` (730238) and `01M9QJ9PN0T9EREQJ2GK9JPHD1` (730596). These are Store restart measurements. No live harness, Git removal or production backup restore ran.

**Measured 2026-12-13.** Moving discovery off the writer reduced the protected-pass writer hold from 480 ms to 3 ms (Store probe, no daemon IPC).

### Store open and migration receipts (STORE-2/6/7), 2026-12-12

Measured on Windows with rusqlite 0.43.0 and SQLite 3.54.1. A temporary Rust probe ran against frozen base `87508bd66` and candidate `a4af6ccb1`. The base's `Store::open` migrated a fresh file to v208 in WAL mode with 205 receipts (90, 93 and 177 are unused). After setting the retention watermark to 17 and closing SQLite, each run used separate copies of that same file. Each deletion removed one row from `schema_migrations`, leaving 204 receipts and a maximum of 208.

| Probe | Base | Candidate |
| --- | --- | --- |
| Delete receipt 1, 42, 56, 95, 121, 138, 169, 176, 186, 199, 206 or 207, one per copy. Open read-only, then writable. | All 12 readers succeeded. Writers silently kept eight gaps, recreated 138 and returned SQL errors for 56, 169 and 186. | All 24 opens returned `InvalidStore` naming the missing version. Each gap and watermark 17 remained intact. Both modes accepted complete v208 and rejected v209 as `Unsupported` (`schema.rs:114,128-166,193`). |
| Abort receipt 56 with a SQLite trigger during migration, remove it and reopen. | Version 58 had already committed. | Last receipt was 55. Both builds resumed to all 205 receipts (`schema.rs:1716-1766`). |
| Keep a reader open while a second connection advances the watermark to 71 and runs a TRUNCATE checkpoint with zero busy timeout. | Reader still saw 17, checkpoint busy=1. | Reader saw 71, busy=0 (`lib.rs:1795-1819`). |
| Request WAL on an immutable DELETE-mode copy and on an in-memory database. | The copy reached a later capacity write error. Memory opened. | Both failed at open with `Unavailable` naming the returned mode, `delete` or `memory` (`lib.rs:1905-1913`). |

Source references are under `crates/eliot-store/src/` at the candidate. The probe used no production data. The Rust diff across nine files was +163/−224 (net −61).

### Interrupted v172 Store recovery (#2299), 2026-12-13

Measured on Windows using throwaway Rust probes and private SQLite copies. A fresh `Store::open` at `3e96e9fcc` failed in migration 173 with SQLite error 1. The original migration order committed 147–172 before reaching 121–146. The file had 144 receipts through v172, including 147 and 172. The later tables `switch_child_id_reservations` and `task_counter_observations` existed. The skipped column `turns.native_followup_pending`, table `checkpoint_restore_intents` and index `usage_daemon_tool_pairs` were absent. No receipts were edited to produce this fixture.

| Input | Observed result |
| --- | --- |
| Original interruption | Frozen base `f2f24e5a1` and main `78160d4eb` both refused read-only and writable opens with `InvalidStore` (“Store migration receipt 121 is missing before version 147.”) and advised restoring a backup. Candidate `4ebb066ca` refused both opens and named the [private-copy procedure](implementation/operations.md#interrupted-v172-initialization-1579). All copies retained 144 receipts. |
| Private copy repaired by `9aca9ace9` | `swarm --operator-check-store` exited 0 at v208 with all 26 skipped receipts restored (205 total). Main `78160d4eb` opened it read-only, migrated it to v209 on writable open and reopened it read-only. The candidate CLI also exited 0 on a separate repaired copy. Both had 206 receipts and `PRAGMA integrity_check` returned `ok`. |
| Complete v208 Store with only receipt 121 deleted | Started with 205 receipts and the migration 121 column present. Main and candidate both returned `InvalidStore` on read-only and writable open (missing 121 before 122). Both kept v208 and 204 receipts, with no repair hint or replay. |

### Direct Store conversion interrupted before publication (#2405), 2026-12-13

Measured on Windows with `swarm.exe --data-dir <private-root> daemon --foreground` and a disposable Store. The debug binary (SHA-256 `5a01a48ab49e3b68d1baa30e1d3a4cd4d5543fd693a8ebbc19443178a3270783`) reported base `0a5800238` and included the changes committed as `da7948836`. The run used synthetic schema fixtures and startup errors. Swarm recorded the results in operation `01M9RPZNTXKXDE7MBH3FEN36Y0` (sequence 820031).

| Step | Observed result |
| --- | --- |
| Start at v210 with an invalid `automation.auto_cleanup_after` duration. | The log showed `daemon.store_migrated`, then `profile_error` before IPC. No `daemon.json` appeared. The live Store reached v211. The backup named by `store-conversion` (`01M9RPSPJ78VK4JJT8WT6AWRTY`) still read v210. |
| Set the original database, control manifest and config snapshot timestamps back 72 hours. Add an equally old orphan and a fresh copy under separate IDs. Write `2405` to the live Store. Retry at v211 with the duration fixed and a legacy folder assignment enabled. | The 24-hour sweep removed the orphan. Startup failed on the assignment before publication. The original database, manifest, config snapshot and marker retained their respective SHA-256 prefixes `25e33548cc9f`, `0c8c5699fb47`, `26b28d767b41` and `713d438be4d5`. |
| Remove the assignment and restart. | The log showed `daemon.ipc_bound` then `daemon.ready`, and `daemon.json` appeared. The marker and all three original files were gone. The three files for `01M9RQ00000000000000000001` retained their hashes. The live Store still read v211 and contained `2405`. Drain shutdown returned `applied`. |
| Separately, start at v209 with an index conflict in migration 211. Remove the conflict and retry from v210 with an invalid duration. | The retry reached v211 before the config failure. The marker hash stayed the same and still named v209 backup `01M9RPXST66Z3KCHAVXXD6GGSC`. No v210 snapshot appeared. |

The disposable directory was removed. This run did not exercise a power failure or production restore.

### Статус механизмов (правило 11)

| Механизм | Статус | Зачем в первой волне или как мерим |
| --- | --- | --- |
| API-1 · Stand native store | Rechecked `audit-87508bd6.md:38,120` on 2026-12-13 UTC against `origin/main` `0c5c1aac6dccd5b7bf30469a884abc6d9b637bcf`. As on `87508bd6`, `crates/eliot-daemon/src/config.rs:319–323` accepted a missing marker before checking `stand_native_store` at line 355. | A temporary Rust probe of the verifier on Windows reproduced `Ok(())` on `87508bd6` and returned `NotAllowed` on `3686ced25` (`config.rs:319–331`). Ordinary profiles and matching stands passed. Wrong selectors still returned `ProfileError`. Source review confirmed that workspace setup (`workspaces.rs:3375`) and adoption (`router/command/task_execution.rs:2191`) now share the check at `config.rs:1778–1786`. No live harness ran. |
| Store: SQLite, WAL, FULL; правда о Task и Attempt | измерено в песочнице: p99 17 мс при 1 тыс. сообщ./с через CLI, 0 потерь после трёх kill -9 | На стенде 07.12.2026 оба порога p99 превышены во всех классах операций при 1, 4 и 16 отправителях. [Этап 9](backlog.md#этап-9-эволюция-писателя-store) требует установить причину задержки до изменения писателя или разделения базы. |
| Store под рабочей нагрузкой | Измерено на production Windows `ec8fcc89` 13.12.2026 за [13:25, 13:38) UTC. В `eliot.db` (SQLite read-only, отбор по `events.ts`) 1 032 события, seq 737893–738924, из них 965 с `task_id`, 7 Task и 10 Attempt. В `task_admissions` по `created_at` 22 записи. В 13:38:51 UTC в `tasks` 4 running, 1 checking, 22 queued и 1 integrating. | В 3 562 записях `daemon.log.1` и `daemon.log` по `ts` нет сообщений SQLITE_BUSY или SQLITE_LOCKED. Три `daemon.retention_pruned` показали 623/623, 47/47 и 94/94 кадров WAL. Только у последнего `checkpoint_busy=1`. Флаг учитывает и отложенный TRUNCATE (`crates/eliot-store/src/retention.rs:422–431`). Единственный `error_code=busy` относится к открытому Windows handle при уборке артефакта. |
| Owner cleanup plan pagination and apply | Measured 2026-12-06 at 10:51–10:54 UTC on two private Windows x64 stands (build 26300). Frozen source `9b3080e99944178974b8e71ac72ddba7d79b3891` includes publication main `78eb95fc6066fa874a64525889c2646a2e03ef95`. Binary `swarm 0.2.0-dev+g9b3080e9`, SHA-256 `453151808decbbaa5a71ae9c91940cf9dac3b0dd81e872a4ed8c4954ede160a8`. The pagination fixture held 1,216 stopped Agents, 130 scratch directories and one managed worktree with a tagged cache. A read handle kept the cache available during the preview. The binary migrated the Store from schema 204 to 205. | `swarm --data-dir <stand> cleanup plan --scope all --json` and subsequent `--after <continuation>` calls returned `(items, worktree_caches, truncated)` of `(64, 1, true)`, `(64, 0, true)` and `(4, 0, false)` in 6.256, 1.349 and 0.123 s. All 132 eligible ledger artifacts appeared exactly once. Peak daemon working set was 72.2 MiB. `cleanup apply 01M95FQ28FN3CAWB8Z31EB4B5X --artifact 01M95FPZGF735QYYBFQA0F25DJ --id 01M95FQ2BE0000000000000G00 --json` and `cleanup status 01M95FQ2BE0000000000000G00 --json` confirmed removal and 26 bytes reclaimed. In the separate 65-Agent fixture, a healthy `--older-than` plan returned 64 items with a continuation. After injecting malformed JSON into the remaining artifact on the offline schema-204 Store and restarting, the fresh all-scope plan and the saved age-filtered continuation both exited 4 with `source_integrity`. `EXPLAIN QUERY PLAN` showed a sequence range in `artifacts_cleanup_corrupt`. `swarm stand down <stand> --json` returned `removed` for both stands, with no force blockers or unusable records. Both stand directories were absent. |
| Task claim, start, edit, resume and cancel on the first harness | measured 2026-12-02 on a real daemon, build 03a154345, Codex 0.172.0 with its native sign-in, one report Task with an empty write scope: one automatic claim and one launch receipt with the same scope; a running edit delivered and acknowledged at rev 2; a daemon restart proved process exit and resumed the same Attempt; cancel confirmed stop and archived the branch. Not measured: claims from two clients at once (no client claim method exists), late output of an old revision | stage 3 repeats it with the controller: completion, checks and continuation of a Task |
| Локальный захват задачи | уже так в коде: work-truth.git локальный, ensure\_task без push (work\_truth.rs:1332) | сохраняем; публикация требует Git remote, который может быть локальным bare-путём, а не обязательно GitHub |
| Запуск и владение worktree | 07.12.2026 на приватном стенде Codex запущена Task с нестандартным профилем, worktree и явной базой. Отдельно P7a1 на временных SQLite и Git с недоступным origin допустил один scope в разных деревьях и отклонил занятый путь | [Сценарий 7](implementation/scenarios.md) требует также проверить итог слияния |
| Stop и результат Task | На стенде 05.12.2026 учёт служебной карточки в отпечатке мешал Stop найти красный CheckRun. 13.12.2026 разобраны две пропущенные блокировки | Сверять квитанцию `task.blocked` с точным ходом и Stop |
| Почта между Task | 13.12.2026 до развёртывания в `swarm msg inbox --json` у двух сообщений во время активного хода оставалось `presented_at: null` | После развёртывания проверить время показа и ответ в том же потоке, отдельно доставку при resume |
| Причина события | На копии SQLite 207→208 проверены записи `task.step_unknown` при ожидании origin, сверке push и ветки forge, повтор ID и цепочка A→B→A после повторного открытия Store | Проверка на копии |
| Ревизия Task и допуск на кандидата | running edit измерен на production 24a719a4 (07.12.2026): report Task rev 1 → 2 продолжилась на том же Runtime/gen 1 и завершилась done после приёмки владельцем (замер ниже). На 88082b0c отдельно измерены edit ready Task и отказ stale revision. Сброс старых Candidate-допусков не проверен | без него merge проходит по устаревшим критериям. Сценарий 12 раздела 15 [↗](implementation/scenarios.md) |
| Узкий реестр команд | эффект измерен подсчётом 27.11.2026 (исторический замер): 144 метода в 4 слоях, дубли диспетчера, ролей и MCP | первая волна по правилу 11 (эффект измерен); CLI-грамматику и обработчики реестр не генерирует |
| Источники CLI | 02.12.2026 прочитаны документация и указанные [участки исходников](implementation/cli-mcp.md#источники-решений). В базе Rust 1.99.1, clap 4.6.7 и Tokio 1.54.1 по lockfile (manifest от 1.53.2) | Без полного аудита доноров и сравнительного замера |
| Интегратор с журналом шагов и проверкой достижимости OID | измерено на трейлерной версии (прототип, прогон 27.11.2026, eliot-swarm-research/2026-11-27-payments): слепой повтор не завершил 29 из 100 merge (заблокированная очередь, не потеря данных Git), журнал с чтением origin — 0 потерь и 0 дублей; достижимость OID — гипотеза | проверку достижимости OID перепрогнать; повторить на настоящем GitHub (этап 4–5) |
| Текст squash и PR | Локальные SQLite и Git подтвердили привязку к принятой сдаче и неизменность текста после повторного открытия транспорта. Для #2303 14.12.2026 временный Rust-драйвер провёл дочернюю Task через `commit_task_plan_tx` и `squash_prose`. На `f515c00d6` цель и критерий менеджера дали две команды закрытия в squash и теле PR. После правки [форматтера](../../crates/eliot-daemon/src/git_actions/task_publication.rs#L116) остались ссылки. В четырёх сценариях до и после правки чтение по OID после изменения цели и критериев вернуло те же байты | Windows, Git 2.56.1.windows.2, без отправки на GitHub |
| Конфликт и красная проверка | 13.12.2026 на временных Git и SQLite замена перенесла отклонённый коммит и опубликовала потомка первого слияния в bare origin. После красной проверки и открытия Store сохранилась сессия. Отдельно Git сохранил локальный pin после сдвига ветки провайдера, локальная ветка поколения с origin не читалась | Runtime был инертным. Облачный запуск не проверен |
| Удаление опубликованной ветки (C4) | 13.12.2026, Git 2.56.1.windows.2, воспроизведён остаток ветки после #2282. На дереве `crates` `d3bacf9ea` совпавший ref удалён, после потери ответа чтение подтвердило `remote_absent`. Сдвиг до проверки или после неё дал `remote_tip_changed`, ветка сохранена. Во всех четырёх случаях main неизменен | Bare origin и SQLite с заданными публикациями. Без GitHub API и полного демона |
| Отсоединённый runtime агента, контракт A | обязателен (проектное решение); в прототипе ребёнок умер через 1 с после kill -9 родителя, но артефакт прототипа не сохранён — гипотеза до замера | без него рестарт демона убивает агентов. Критерий этапа 6 на Linux и Windows; переживание смерти адаптера (контракт B) отложено |
| Обновление и откат демона на Windows | на 88082b0c измерены только preflight/refusal: неверный бинарник отвергнут; попытка с тем же SHA из Agent Job отказала с `process_nested_job` до drain (замер ниже); замена релиза и откат не запускались | Проверить обновление и откат из терминала вне enclosing Job на приватном стенде; не считать отказ проверкой rollback |
| Перенос владения Windows Job в runtime | вывод по коду и документации Microsoft; запуском не проверено | без него смерть runtime оставляет писателей в worktree. Критерий этапа 6 |
| Запуск через Task Scheduler | 06.12.2026, Windows 11 build 26300, `996ce84eb`. Супервизор в Job исчерпал перезапуски до готовности демона. Отдельный запуск из Job вернул `process_nested_job` | Перезапуск по расписанию и breakaway не квалифицированы |
| Очистка на Windows | 07.12.2026 на стенде worktree Task с одним помеченным `target/` удалён, правка отслеживаемого файла после Stop сохранена с `dirty_workspace`. На стенде с Codex 0.174.0 Microsoft Store PowerShell запустился вне Job вопреки запрету breakaway, его build worker пережил Stop | Job не доказывает выход внешних писателей |
| Права Git в Codex (#1927) | 12.12.2026, Windows, Git 2.56.1, Codex 0.174.0. На `633c7f0e9` права охватили соседнюю ветку. С исправлением для обычного и упакованного ref прошёл `git add`, создание lock для commit и обновления соседней ветки отклонено, индекс сохранён. Вне sandbox продвинулась только исходная ветка | С подставными данными переключения получены `native_not_dispatched` и `workspace_branch_unattributed`, HEAD, ветка и файл не изменились. Без полного app-server |
| Остановка старого поколения: отзыв, запрос, подтверждение | вывод из ревью; не измерено | без неё WIP-коммит и handoff гоняются со старым процессом |
| Проверки в отдельном процессе | пустое окружение уже есть (scripts/process.rs:68); сеть не отрезана | local сохраняет обычный доступ к сети для проверки/загрузки зависимостей; сетевое ограничение — только явно выбранный и квалифицированный hardened режим |
| Betterleaks v2 on the frozen commit range before review, analysis, and publication | Windows stand verified the candidate gate with [v2.0.0-rc.16](https://github.com/betterleaks/betterleaks/releases/tag/v2.0.0-rc.16) at `a0b26702d`. | A canary removed in a later commit still blocked review with one owner Envelope. A missing scanner emitted one install Envelope. Identical inputs reused a receipt and a changed tree required a new receipt. |
| P9g · First Task scan | Measured 2026-12-13 on Windows with the daemon Task driver, Windows Jobs, an inert scanner, disposable Git repositories and SQLite. Forced host termination at `5f8373a7d` left a running CheckRun without a writer (Task note 723819). The port retained the armed process receipt. Reader 10 refused rollback and reader 11 accepted it (Task note 724606). | Restart after termination preserved `infra:secret_scan`. A lost reply after exit 42 preserved `blocked:secret_scan`. Each case recorded one start before Owner action. Replaying the same Owner ID reserved one retry and a clean result resumed checking. Legacy and publication scans without proof kept visible waits with zero starts. Linux, live Betterleaks and remote Forge were outside this run. |
| Ревью по каждому критерию | гипотеза | 20 задач с ревью и без, одна модель и бюджет (RUL-10); считаем дефекты после merge |
| Разбор застрявшей задачи другой моделью | требование владельца; польза не измерена | считаем, сколько разборов вернули задачу в работу и сколько закончились заменой |
| Структура автоматов | 01.12.2026: check.py проверяет канонические таблицы, достижимость, разрешённые пары, именованные разбиения условий и правила счётчиков; 0 проблем. Произвольный текст guard не доказан автоматически; прежние числа строк v2.5/v2.6 исторические | этап 2: таблица переходов Task генерируется из reducer, check.py сверяет её со спецификацией ([backlog.md](backlog.md)) |
| Граф и храповик в CI | измерено скриптами на 45c45d8 (01.12.2026): 3 запрещённых ребра крейтов, цикл из 32 модулей демона из 41, циклы в eliot-core, eliot-plugin и eliot-store, 43 из 87 таблиц Store пишут из 2+ файлов eliot-store (с schema.rs; без него 29 из 85) | этап 0: число запрещённых рёбер и размеры/состав SCC не растут; при их уменьшении baseline сужается. Чистая разница строк/файлов отдельно указывается в PR; число записей code-map не уменьшается |
| Performance gate | не включён | три состояния: нет прогона (база не измерена — gate молчит и это видно), база несовместима (другая машина или конфигурация — сравнения нет), применяется (база той же конфигурации, порог задан) |
| Детектор: тишина, no\_progress и 2 дедлайна; ложные срабатывания детектора считаются по вердиктам разбора «продолжить без правки» | гипотеза; 5 мин тишины — как у kandev, остальные пороги наши | пересчитать пороги через 2 недели по записанным причинам остановок |
| Дедлайны Runtime | На `aba7e6dd8` поиск по коду нашёл настройки turn/tool, стартовый дедлайн, native inactivity, два наблюдателя Codex, цикл OpenCode и пределы Store для Task | Чтение исходников до замены детектора, без квалификации платформ |
| Версии hooks | 03.12.2026 установлены Claude Code 2.1.335 и Codex 0.172.0. Сверены исходники и документация | Результаты Claude 2.1.332 относятся только к этой версии |
| Stop в Codex 0.174.0 | Windows, 04–05.12.2026. Четыре вызова на двух ходах имели один `run.id`, отличался лишь `stop_hook_active`. На стенде три блока дошли до модели, четвёртый Stop продолжил ход. Повтор ID возвращал одно решение. После аварии демона между COMMIT и ответом сохранились одна запись и один учёт блока, hook продолжил ход | Старт PowerShell занял 240–320 мс. Время фиксации решения не гарантирует получение ответа |
| Компакция Muse Code 1.4.25-R9361.1 | На Windows после превышения порога Muse выполнил компакцию на следующем ходу той же сессии. Следующий ввод содержал пакет новой ревизии, затем наблюдалась повторная автокомпакция | Проверен путь Task на стенде |
| Claude Code mask для ключа провайдера | по CHANGELOG, запуском не проверено; маска файлов только на Linux и WSL (с 2.1.221), на macOS вместо неё запрет чтения | этап 10: квалифицировать mask по отдельной политике; local native login не блокировать и не объявлять изолированным |
| Шлюз подстановки ключа для остальных харнессов | отложено | после замера, работают ли Codex, OpenCode и Gemini CLI через прокси со своим CA |
| Перенос задачи между машинами, несколько демонов, универсальный outbox внешних эффектов, cache.db | отложено | первая волна: одна машина ведёт задачи; узкие намерения runtime и export_pending обязательны для атомарного перехода |
| Намерения плагина done, sleep, suspend | отложено | после того как узкий eliot-plugin/1 работает на двух харнессах |
| Параллельные попытки разными моделями | отложено | только после сравнения с одной дополнительной попыткой при том же бюджете |
| Ремонтник, выжимка journal.md моделью | убрано | сбой демона — уведомление и обычная задача «починить Swarm» |
| Облачный исполнитель и удалённый MCP | разные направления этапа 11; для входящего MCP есть код, сообщённое discovery и узкие наблюдения 2026-12-08 выше | provider Runtime/Candidate квалифицируется отдельно по [cloud-agents](implementation/plugins/cloud-agents.md); вход менеджера — по [remote-mcp](implementation/remote-mcp.md) |
| Плагин deploy | отложено, notify остаётся | владелец просил уведомления |
| Работа без молчаливых остановок: автоназначение менеджера цели, перенос Verdict по patch-id, предохранитель маршрута и пробный ход, автопереквалификация версии, проба причины для held(infra) | гипотеза в целом; на 88082b0c один ready Task без маршрута показал `claim_blocker` и действие владельца (замер ниже); patch-id диффа без контекста не меняется после чистой пересборки при правке соседней строки, а с контекстом меняется (git 2.56.1, Windows, 02.12.2026); пороги (breaker\_turns, probe\_max\_min) — стартовые | этапы 3, 4 и 8: считаем, сколько задач за прогон дошло до владельца и по каким причинам, сколько повторных ревью снял перенос, сколько ложных срабатываний дал предохранитель |

Строка таблицы без даты наблюдения и команды или файла, которым проверено, считается гипотезой. Производительность «измерено» только с указанием данных, машины и числа прогонов (ADA SYS-D70, SYS-D71).

### CORE-3 / NEW-3 — batch publication deadline, 2026-12-13 UTC

- **Windows sandbox.** A temporary Rust peer answered every `events.put` with `Unavailable` tagged `store.writer_recovering`. Each path used a real `CommitSink`, a temporary file journal, a 1,550 ms budget and a 2,450 ms watchdog. This exercised the transport without inducing a live Store failure.
- **Before (`87508bd66`).** The loops in `crates/eliot-plugin/src/peer.rs:825–861,894–908` renewed the budget. Synchronous Agent, FIFO Agent and Task each sent three requests and were still waiting when the watchdog fired.
- **After (`c538b30ea`).** The same paths at `peer.rs:764,652,898` call `publish_with_recovery` at line 810. Attachment, dispatch and retry use one cutoff (825, 835, 839, 860). Each path sent twice, returned the tagged error in 1,014 / 1,009 / 1,010 ms respectively and kept one pending frame. An exact ACK on the second send cleared each journal.
- **Late attachment.** With a 400 ms deadline and attachment at 650 ms, both Agent paths timed out, sent nothing and retained the frame. The intermediate `b5dfff4b0` sent once after expiry. The final Rust diff against the base is +47/−56 lines (net −9).

### Stand teardown after daemon update, Windows 10.0.26300, 2026-12-13 UTC

- **Before.** Two direct launches of `87508bd6` succeeded. A throwaway Rust probe of the WMI observer from `f2f24e5a1` reproduced the intermittent `Unknown` with a matching image and a running process. The creation FILETIME was `134416193377345415`, above the coarse clock's upper bound of `134416193377258561`. That return skips owner binding. After a private update from PID 3888 to 62320, omitting the binding in the disposable registration reproduced the live-unbound refusal. Restoring it let the same CLI remove the stand.
- **Measured on the Rust tree committed as `7793a46ca`.** The debug CLI and update candidate were the same pre-commit build, `0.2.0-dev+gf2f24e5a-dirty`. Its SHA-256 matched the staged executable, `ec3cfe41cd72c32c94e9ca3bde8439f168751b93b0f36cb0458b53092d6e564a`. The revised observer confirmed 32 hidden inert launches. All stand commands ran outside the Agent Job with `Win32_ProcessStartup.ShowWindow=0`.
- **Live sequence.** `stand up --binary <87508bd6>` returned ready (exit 0, PID 43928). The default model rejected the first chat turn. A separate `launch --harness codex --model gpt-6-luna --access ask --chat` on Codex 0.174.0 returned Agent `a2`, which answered `OK`. After the old process lingered at `daemon.stopped`, `daemon update <candidate>` returned ready (exit 0, restart `01M9Q46MW0JEKEMSHDJ3E7DXQJ`, PID 61448 under `update-images`). Both Agents were idle. `stand down` returned `removed` with `daemon_pid=61448`, `force_blocker=null` and exit 0. Both daemon PIDs, the stand root and chat workspaces were gone.
- **Ownership check.** Before teardown a throwaway Rust caller passed the Windows stand stop guard another live stand's PID 73328 with its real birth, then PID 61448 with a wrong birth. Both calls returned `process_identity` and both processes remained alive. After teardown PID 73328 still served with its original birth and `admission=open`. Its separate teardown succeeded. The successful lifecycle used graceful shutdown. Forced termination of a lingering replacement and rollback were not exercised. Swarm Task note `01M9Q6KGN3ZGBV5TMVVZYXGMN0` (sequence 716232) records the comparison.

### Приватный стенд Windows, установленный релиз 88082b0c (07.12.2026)

Три отдельных стенда на Windows 10.0.26300.0 созданы командой `swarm stand up --root <stand> --binary <installed-swarm> --json` без профиля харнесса. `swarm status --json` подтвердил `swarm 0.2.0-dev+g88082b0c`, Git SHA `88082b0cc0c7261d1d05d8f62ff87b3af33be067`, SHA-256 бинарника `42ca6b8b40479d7e92ca7185088aa46f7bf7d693925f4b06599d84ff6a6876c6`. Все команды замера ниже, кроме `stand up/down`, использовали `swarm --data-dir <stand>`; `swarm stand down <stand> --json` вернул `removed` для каждого стенда, и все три корня отсутствуют.

- **Ready Task и видимость блокировки — измерено узко.** `settings save <private-projects.json>` сохранил регистрацию scratch Project `qa`; `task create --project qa --definition <v1.json> --json` вернул ready/rev 1. `task get --task-id <id> --section detail --json` показал `claim_blocker.reason=definition` из-за отсутствия маршрута и действие владельца. `task edit --task-id <id> --expected-rev 1 --definition <v2.json> --json` вернул ready/rev 2; новая попытка с expected-rev 1 завершилась exit 3 `stale_revision`, затем `task get` сохранил rev 2 и новую цель. Running edit, сброс старых Candidate-допусков и provider failover этим не проверены.
- **Обновление — отрицательный узкий результат.** `daemon update <non-executable-file> --wait-seconds 5 --json` завершился exit 2 `invalid` (Windows error 216); `status --json` после отказа показал running, admission open и тот же SHA, затем `var set qa_after_failed_update ok --scope global --json` подтвердил version 1. `daemon update <same-SHA-staged-swarm.exe> --wait-seconds 5 --json` завершился exit 1 `process_nested_job`; последующий `status` показал running, admission open, 0 unknown и 0 unsettled commands, а `var get` вернул version 1. Успешное обновление и rollback не проверены.
- **Owner variable CAS — измерено узко.** `var set qa_after_failed_update v2 --scope global --expect-version 1 --json` вернул version 2; новая запись с прежним expected version 1 завершилась exit 3 `version_conflict`, а `var get` сохранил value `v2` и version 2.
- **Restart и cleanup — отрицательный и узкий результаты.** `daemon stop --drain --json` вернул applied без blockers; `daemon --json` из вложенного Windows Job отказал с exit 1 `process_nested_job`, поэтому восстановление после рестарта и выживание харнесса не измерены. `cleanup plan --scope all --json` вернул 0 items в пустом стенде; после регистрации `qa` вернул одну запись `keep` с причиной `project_path_present`. Apply, pagination и очистка занятого worktree на этом релизе не прогонялись.

### Возобновление Task после правки профиля (#2281), 2026-12-13

- **Измерено на приватном стенде Windows.** На `f2f24e5a` после запуска Task, правки effort профиля `x` с `medium` на `high`, квалификации и остановки владельцем команда resume оставляла Attempt в `blocked:route_qualification`. Повторная квалификация подтверждала только новый профиль. На `a42e6415` для продолжения всё ещё требовалось восстановить исходный профиль.
- **На `e54a67c6`** тот же сценарий дал `task.stop_confirmed` (21), `task.owner_resumed` (23), `task.resumed` (24) и `turn.started` (25) с тем же Attempt и gen 1. В `thread/resume` и следующем `turn/start` остался `medium` (ревизия `7f813e3d`), при этом `settings.read` показывал `high`, а `routes.qualification` — `qualified` для `5e83f1db`. После второй подтверждённой остановки без доступного исполняемого файла команда отмены из ожидания перевела Task в `cancelled`, Attempt в `stopped`.
- **Граница проверки.** Демон, Store и Git работали на стенде. Вместо провайдера использовался временный инертный транспорт Rust с протоколом Codex app-server 0.173.0. Подключение к реальному прокси не проверялось.

### Production running edit (07.12.2026)

Источник версии: запись владельца о production source SHA `24a719a4` (после `461a2f8f`). Источник поведения: read-only запросы к production Store через Python `sqlite3` с URI `mode=ro` и `PRAGMA query_only=ON`, по Task ID в `tasks`, `task_admissions`, `task_attempts`, `task_runtime_intents` и `events`. `task.create` для report Task `01M98BGCZJN336R3BTY35B5CM7` вернул rev 1. Executor Attempt `01M98BGD2VAB928HHHZGBVSAED` работала на Runtime `01M98BGD2VNZT3PEHTWN6A98JV`, gen 1. Turn 1 (rev 1) начался на Store seq 484628 и завершился на 484944; `task.edit` command `01M98BHZ1ZFMC901JF1BGD3B2Z` был принят во время этого хода и вернул running/rev 2. Применённое намерение `revision_changed` сохранило тот же Runtime/Attempt/gen. `task_correction_receipt` для rev 2 записан на seq 484955, turn 2 начался на 484956 с task_rev 2 на том же Runtime/gen без Stop/Resume между ходами.

Сохранённый результат начинается с `LIVE-EDIT-REV-2` и содержит восемь строк `plugins/`, запрошенных владельцем в rev 2. `task.done_submitted` записан на seq 485046; `task.review_accepted` с `decided_by=owner` — на 485096, `task.done` — на 485097, `task.gate_approved` — на 485098. Итоговая строка Task: status `done`, rev 2. Замер подтверждает доставку running edit и продолжение текущего Runtime; отзыв старого Candidate-допуска и гонки потерянного ACK не проверялись.

## 13а. Что проверено запуском и что остаётся гипотезой

Проверки 27 ноября 2026: прототип v2.2 в песочнице (4 vCPU, ext4, Linux, Claude Code 2.1.332; папка eliot-swarm-research/2026-11-27-v2.2-verify), три прототипа платёжного разбора на Python, git и SQLite (папка eliot-swarm-research/2026-11-27-payments), прототип ревью для отсоединённого процесса, пересчёт по коду репозитория, документация Microsoft и GitHub.

| Утверждение | Статус | Чем проверено |
| --- | --- | --- |
| CLI → демон → SQLite держит 1 тыс. сообщ./с с p99 ≤ 50 мс | доказано в песочнице | прототип на Rust (unix socket, WAL + FULL, транзакция на пакет, подтверждение после COMMIT): новый процесс CLI на каждое сообщение — p50 8,9 мс, p99 17 мс, p99.9 30 мс; постоянное соединение — p99 2,8 мс, до 63 тыс. сообщ./с |
| Процесс CLI на каждое сообщение при больших потоках | ломается выше \~1,8 тыс./с на 4 vCPU | упирается в запуск процессов; большие потоки идут через постоянное соединение runtime |
| kill -9 демона не теряет подтверждённое | доказано в песочнице | 3 убийства под нагрузкой: 218 569 подтверждено, 0 потеряно, integrity\_check ok; от рестарта до первого подтверждения 5 мс |
| Доставка ровно один раз | нет, и не нужна | 54 записи зафиксированы, а подтверждение до клиента не дошло; поэтому id ставит клиент |
| Тот же id с другим телом отличается от повтора | доказано в прототипе | SQLite WAL + FULL: ответы created, exists, exists\_with\_different\_payload, как у TigerBeetle; в коде и в спецификации этот ответ называется id\_conflict |
| Один исполнитель на задачу при конкуренции | доказано в прототипе | 16 процессов × 200 захватов: 3200 попыток, 88 отказов по конфликту, 0 ошибок SQLITE\_BUSY |
| Журнал шагов интегратора и чтение origin | доказано в прототипе, не на GitHub | 10 прогонов × 10 задач, 70 падений в случайной точке: слепой повтор не завершил 29 из 100 merge (застрявшая запись блокировала очередь; данные Git не терялись); журнал + чтение origin/main — 0 потерь, 0 дублей. Локальный bare-репозиторий, без сетевых сбоев. В 2.4 доказательство меняется с трейлера на достижимость OID; прототип по-новому не перепрогнан |
| Харнесс умирает вместе с цепочкой демон → плагин | гипотеза: артефакта прототипа ревью в research нет | проверка на этапе 6: kill -9 родителя и смотрим, жив ли харнесс; от результата зависит, нужен ли отсоединённый runtime на всех ОС |
| Шлюз подстановки ключа и очистка ответа | доказано в прототипе | чужой хост ключ не получил, в окружении агента ключа нет; без очистки ответа агент увидел ключ через отражённый заголовок, с очисткой — нет |
| macOS | не поддерживается | демон отказывает сразу после проверки возможностей с кодом unsupported\_platform (daemon.rs, run\_with\_update): время старта процесса читается только на Linux (platform/unix.rs:390-395, current\_process\_birth); сигналов процессам вне Linux нет (custody.rs:686-690); путь сокета до 107 байт (ipc.rs:75, предел Linux; предел macOS не сверен); сборка на macOS не проверялась; пункт этапа 6 |
| Windows: администратор, неповышенное и повышенное окно | по коду | каталог, созданный из окна администратора, принимается (platform/data\_owner.rs); уровень целостности канала при повышенном демоне и git safe.directory для такого каталога запуском не проверены; core.longpaths не ставится; замена файла (MoveFileExW) повторяется только 2 с |
| Сбой питания, fsync на целевом диске, Windows | не проверено | в песочнице невозможно; критерии этапов 6 и 9 на целевой машине |
| Stop hook Claude Code возвращает агента к работе | доказано для exit 2; ответ JSON-блоком с кодом 0 не проверен | exit 2 с причиной (прототип): модель выполнила 6 заданий хука подряд. Swarm отвечает JSON-блоком decision и кодом 0 по документации; exit 2 с пустым stdout и «No such file» в stderr становится неблокирующим (anthropics/claude-code #99171) |
| Счётчик Stop-блокировок Claude Code сбрасывается вызовом инструмента | доказано локально (2.1.332: сброс и предел при CAP=3); сброс описан в документации хуков (снимок 27.11.2026, hooks-docs.md:2945) | CHANGELOG 2.1.143: предел Stop 8 подряд, переопределяется CLAUDE_CODE_STOP_HOOK_BLOCK_CAP; запись 2.1.333 отдельно о asyncRewake; тот же предел и сброс вызовом инструмента — в документации хуков (снимок 27.11.2026, /mnt/project-files/eliot-swarm-research/2026-11-27-v2.1/hooks-docs.md:2945). Запуском на 2.1.332 при CAP=3: без инструментов ход оборвался после 4-го вызова хука; с инструментом между блокировками — 6 блокировок без обрыва. Значение 8 локально не измерено; поэтому счётчик ведёт демон |
| Сообщение доставляется в текущий ход | доказано для Claude Code | additionalContext из PostToolUse: модель повторила внедрённое кодовое слово |
| SessionStart после компакции и маска Claude Code | документация и CHANGELOG | SessionStart получает source = compact (документация хуков); маска файлов только Linux и WSL; network.tlsTerminate назван экспериментальным; запуском не проверено, критерии этапов 8 и 10 |
| Хуки, steer и interrupt Codex, Gemini CLI, Antigravity CLI, OpenCode; Codex inject\_items во время хода; работа через прокси со своим CA | не проверено; сверено с документацией на 27.11 | их CLI в песочнице нет; только исходники; критерии этапов 8–10 |
| Изоляция сети check runner на Windows и macOS | не проверено | не prerequisite local; обязательна только для явно включённого hardened ограничения, на конкретной ОС |
| Windows breakaway | частично | документация Microsoft: нужен JOB\_OBJECT\_LIMIT\_BREAKAWAY\_OK; что Windows Terminal и VS Code держат процессы в Job, официально не найдено |
| Copilot cloud agent: 59 минут на сессию | не проверено | ссылка на docs.github.com без снимка: жёсткий предел 59 минут; исходников нет; до замера — гипотеза |
| Gemini CLI: 100 ходов | проверено по коду; защита от петли AfterAgent — гипотеза | client.ts:86, 958, 1004: константа 100 на один запрос пользователя; действует ли она на повторы AfterAgent, не запускалось; предел на сессию — model.maxSessionTurns, по умолчанию выключен (config.ts:1258); замена Gemini CLI на Antigravity CLI с 18.06.2026 проверена по баннеру и блогу Google для подписок AI Pro и Ultra (исследование 2026-12-01-r3) |
| 144 метода в 4 слоях | подтверждено 27.11.2026, историческое | каталог discovery.rs 144, диспетчер 144, CLI 112, desktop 76, во всех четырёх 63 |
| Циклы опроса | не воспроизведено | 20 и 18 в eliot-daemon записаны без команды подсчёта (`loop {` даёт 127 совпадений); ещё 36 ограниченных ожиданий внутри операций — тоже без команды |
| Размер кода | 288 тыс. и 421 тыс. строк | непустые строки |
| Пороги детектора и сроки ожиданий | гипотеза | открытые траектории агентов отсюда недоступны; уточняются по причинам остановки на своих задачах (этап 7) |
| Хуки при ×10 нагрузке | гипотеза | вывод из предела \~1,8 тыс. процессов/с; замер этапа 8 |
| Перенос владения Windows Job в runtime | вывод по коду и документации | custody.rs:30-34, windows.rs:1220, 1298-1307; документация Microsoft о KILL\_ON\_JOB\_CLOSE; запуском не проверено, критерий этапа 6 |
| Остановка поколения по трём фактам | вывод | признаки подтверждения у протоколов разные (ACP v1 cancel — уведомление); проверка на каждом харнессе при его плагине |
| Состояния доставки и unknown | частично в коде | клиент при потерянном подтверждении выводится из работы и возвращает unknown (peer.rs:442-445); состояние sending — новое |
| Ожидание писателя Store на production | p99 не установлен. В том же окне три `task.create` дали 16, 9 и 14 мс от `owner.submitted.ts` до `task_admissions.created_at` по `data.mutation_id = id`. Обе метки ставятся внутри RPC до COMMIT создания Task (`ec8fcc89`, `crates/eliot-daemon/src/router.rs:1247` и `router/task_records.rs:193`). | Сравнить по методам p99 `admission_writer_wait_us` и `ingress_to_commit_us` с 10 000 и 50 000 мкс. В `swarm status --json` у Owner гистограммы `rpc_latency.store_admission` накоплены с запуска демона. Окно 300 с и 128 образцов относится к `methods` (`crates/eliot-daemon/src/rpc_latency.rs:348–398,449–464`). |
| onFailure хуков Claude Code | документация и CHANGELOG повторно сверены 01.12.2026; запуском не проверено | command/HTTP с 2.1.295, mcp_tool с 2.1.328; hooks docs дают PreToolUse example и исключают Stop, SubagentStop, TaskCompleted, TeammateIdle и async hooks. Для необязательного Windows hook задаётся поддерживаемое continue; ошибка shell не должна становиться скрытым запретом работы |
| Граф и автоматы | проверено скриптами | deps.py, scc.py, check.py (приложение В [↗](tools/README.md)); check.py читает таблицы раздела 14 [↗](INDEX.md#карта-разделов), структурная проверка не доказывает полноту бизнес-событий, условий или работающий reducer |
| Облачные исполнители | исходники и документация, 2026-12-04 | Для этапа 11 выбран Copilot coding agent с REST Agent Tasks `2026-03-10` public preview. Provider create, поиск marker после потери ответа, production repository policy и импорт Candidate ожидают запуска владельцем на production daemon и зарегистрированном production Project. Copilot должен использовать уже настроенный `git.publication.github_cli` login через отдельный forge process. Новые SecretRef/token не создаются; live login и provider API ещё не проверены. |
| Удалённый MCP через Access и cloudflared | проверка JWT, Grant и Task admission подключены в коде; частичные эксплуатационные основания 2026-12-08 выше | сообщённое подключение Muse/Dot не квалифицирует все методы, другие клиенты, отзыв Grant и восстановление после потери ответа |
| PostToolBatch и onFailure других харнессов | только первоисточники, не live qualification | PostToolBatch подтверждён как native Claude hook в официальной документации 01.12.2026; его нельзя объявлять capability Codex/ACP по аналогии. Codex onFailure Stop и соответствующие возможности OpenCode/Antigravity/Muse требуют квалификации конкретной версии |
| Ключ провайдера на нативном Windows | ключ в файле харнесса | маски файлов на Windows нет; native harness использует свой credential; local работает с явно названным пределом same-user isolation. Mask/шлюз — отдельная отложенная возможность, не gate доступа к проекту |
| KillMode в юните systemd | проверено по коду | linux.rs: Restart=on-failure и StartLimitBurst есть, KillMode нет; пункт этапа 6 |
| Доноры | архивный аудит 61 утверждения; не новый полный прогон | Архив содержит 36 верно, 18 частично, 5 неверно, 1 только CHANGELOG, 1 не найдено ([архив](archive/DONORS.md)). В проверке #1267 повторно прочитаны закреплённые OTP/containerd/kandev/bors/Symphony source paths и Codex steer/error source; актуальная судьба и ограничения — PLAN, раздел 11 |

Вывод: ядро — очередь с идемпотентностью, восстановление после kill -9, журнал интегратора, Stop hook и доставка в Claude Code — работает в прототипах. Удалённый MCP имеет отдельные эксплуатационные основания 2026-12-08, но не полную квалификацию восстановления. Остальные широкие гарантии — харнессы, облачные исполнители, Windows custody, сбой питания, изоляция сети вне Linux, режим маски, интегратор против настоящего GitHub, ожидание писателя Store и пороги детектора — требуют границ и критериев соответствующего этапа; узкие измерения выше их не заменяют.

### Калибровка ревьюеров, первая половина 1k, 28.12.2026 (измерено)

Измерено 28.12.2026, Store production только чтение, окно 27.12.2026 05:00 UTC — 28.12.2026 06:30 UTC, 141 review-вердикт change-Task. <table><tr><th>route</th><th>model</th><th>reviews</th><th>median min</th><th>rejects</th><th>right</th><th>misses</th></tr><tr><td>deepseek</td><td>flash</td><td>81</td><td>9,1</td><td>32 (40%)</td><td>78% (25/32)</td><td>65a6aa62a, 3106180f, 1e37bbfa, e477e13c</td></tr><tr><td>astra</td><td>6.3-astra</td><td>39</td><td>1,9</td><td>30 (77%)</td><td>90% (27/30)</td><td>aa6d93e4</td></tr><tr><td>muse</td><td>spark-1.3</td><td>15</td><td>4,4</td><td>4 (27%)</td><td>75% (3/4)</td><td>80f407fb</td></tr><tr><td>luna</td><td>gpt-6-luna</td><td>2</td><td>1,5</td><td>1 (50%)</td><td>100% (1/1)</td><td>—</td></tr><tr><td>muse-ember</td><td>1.1</td><td>2</td><td>4,7</td><td>1 (50%)</td><td>100% (1/1)</td><td>—</td></tr><tr><td>agy-orchestrator</td><td>neon</td><td>2</td><td>9,1</td><td>0 (0%)</td><td>n/a</td><td>3bbf11d7</td></tr></table> Запросы: Q1 — вердикты (`task.verdict_recorded`, `request.kind='review'`; маршрут/модель из `task_attempts.route_binding_json` автора); Q2 — минуты (`updated_at-created_at` reviewer Attempt); Q3 — правота (следующий `task.review_admitted` той же Task с другим коммитом + `git diff --name-only` содержит файл замечания, иначе undecided); Q4 — промахи (позднейший `task.review_rejected` по тому же коммиту, `checks_red`/`step_rejected` до следующего кандидата либо регресс-фикс со ссылкой на принятый коммит); Q5 — судьба хвостов (`done`/`cancelled`/`step_merged`); критерии отклонений: C1 — 38, C2 — 16, C3 — 6, C4 — 3, C5 — 2, C6 — 1, без критерия — 2, undecided — 11; регрессия из задания в окне: 65a6aa62a (deepseek-принятие e1600d4367 27.12 18:41:01, merge 18:41:38, фикс c3815d4ef 28.12 00:31:35). Оставить требование другой семьи (#2546) и не смягчать ревьюеров: 57 из 68 отклонений подтверждены следующей правкой того же места (84%), у маршрута astra — 27 из 30 (90%) при медиане 1,9 мин. Запретить повторное принятие того же коммита без новой правки: два кандидата (80f407fb, aa6d93e4) сначала приняли, затем отклонили по тому же коммиту, а четыре принятых (3106180f, 1e37bbfa, e477e13c, 3bbf11d7) упали на checks_red/step_rejected. Проверки после принятия находят пропущенное ревьюером (четыре промаха deepseek в двух Task, включая регрессию 65a6aa62a), поэтому нарушения области записи перенести в автоматический допуск до ревьюера, а дорогой маршрут deepseek (медиана 9,1 мин) держать для замечаний по существу.

### Copilot убран, 28.12.2026 (убрано)

Убран Copilot: адаптер, точка входа процесса, диспетчер удалённого запуска, импорт результата и писатели удалённого Store удалены; схема Store и учёт слотов для старых записей сохранены, ни один маршрут, профиль, настройка или документ его больше не предлагает; сохранённый маршрут удалённого харнесса не читается и исчезает со следующей принятой ревизией.

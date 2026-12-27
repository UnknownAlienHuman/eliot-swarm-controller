# Адаптер Antigravity CLI

**Зачем.** Локальный harness для маршрутов Google AI Pro/Ultra, где Antigravity CLI заменил Gemini CLI; общие базовые операции выполняются через ACP.

**Владеет.** Запуском ACP профиля Antigravity, сопоставлением hook-событий, закреплением версии и переводом ошибок в общую схему runtime/routing.

**Вход/выход.** Общие команды [README.md](README.md); внешний профиль использует agy acp. Runtime kind = local.

**Release and ACP evidence.** On 2026-12-04, the official Windows x64 and Linux x64 update manifests both advertised Antigravity CLI `1.5.24`. The installed CLI reported `1.5.23`. In an isolated Windows run, the downloaded `1.5.24` binary matched the published SHA-512 and had a valid Google LLC signature. Its reported binary and ACP agent versions were both `1.5.24`. A standalone `initialize` request using the route doctor's parameters negotiated ACP v1 and returned `loadSession: true`. [Windows manifest](https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/windows_amd64.json), [Linux manifest](https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/linux_amd64.json)

**Runtime execution evidence.** On 2026-12-04, a private Windows stand ran Antigravity CLI `1.5.24` with `gemini-4-hydrogen-low` for AgentGeneration and `claude-sonnet-5-5-low` for TaskAttempt. Both completed a native prompt, observed ACP `cancelled` for the exact interrupted turn, and loaded the same native session after stop. The resumed Task interrupt settled by its original command ID. A replacement daemon reattached both scopes to the original Runtime start, process and native session. Terminating only the owned ACP process during each prompt produced an Agent `turn.unknown` and a Task native source gap on the original turn. The live Task controller recorded the original turn as interrupted from verified Runtime exit, confirmed custody closure, and loaded the same native session for a new continuation. Neither lost prompt had a native terminal reply or was replayed. Live Runtime qualification for the Linux image remains open.

**Windows commandless cancellation evidence.** In private Windows runs with CLI `1.5.24`, both direct ACP `session/cancel` and native Escape stopped a daemon-scheduled run after visible model output and before any tool call. Direct ACP had already returned the scheduling prompt reply and later answered `session/list`. Escape showed an interruption in the native terminal. Neither path supplied a correlated Stop within its observation window. Swarm reproduced the outcome with a real streaming turn at event 52 and recorded `turn.unknown` at event 61. The original ACP request is the response boundary for prompt cancellation. The Stop hook documents `USER_CANCELED` as a possible reason. [ACP prompt cancellation](https://agentclientprotocol.com/protocol/v1/prompt-turn#cancellation) · [Antigravity Stop hooks](https://antigravity.google/docs/hooks)

**Update and MCP evidence.** On Windows with CLI `1.5.24`, a private daemon update reproduced partial startup evidence before the Antigravity startup check was connected. The replacement completed the update with ready startup evidence. Exact probes for Agents using `gemini-pro-orchestrator-neon` and `gemini-4-neon-high` both returned ready. After loading their original native sessions, both Agents used authenticated Swarm MCP calls to read values held only in the private Store. A separate Agent also passed the MCP read before and after an update and exact-session load. The ACP server inventory stayed unverified.

## Контракт API

**Upstream 10.12.2026.** Последний официальный [release 1.5.28](https://github.com/google-antigravity/antigravity-cli/releases/tag/1.5.28) добавляет native `agy login/logout`, `agy login --status` и per-turn fork в ACP; также исправляет возобновление посторонних interrupted conversations при ACP startup, конкурировавшее с явным resume. Это не новая квалификация Swarm: выше подтверждён 1.5.24. Ранее [1.5.26](https://github.com/google-antigravity/antigravity-cli/releases/tag/1.5.26) добавил HTTP MCP в single-process ACP и ленивую загрузку client MCP tools. Пустой/ленивый список tools не доказывает подключение или его отсутствие. Native исправления не требуют своего resume или login loop. Текущий адаптер сохраняет ACP v1, без неявного перехода на [v2](acp.md).

Общие ACP формы уже обслуживаются общей библиотекой. Antigravity system-prompt append и autoReview — vendor metadata и принадлежат адаптеру. Стандартный systemPrompt допускается только при объявленной capability; похожее имя поля не разрешает заменить vendor extension. Optional media/fork/metadata из новых выпусков не требуют новой сущности Swarm или немедленного расширения продукта. Старый workaround удаляется после сопоставления конкретного исправления vendor с поддерживаемыми и ещё живыми версиями, без постоянного второго пути.

Стандартный `session/fork` требует объявленной `sessionCapabilities.fork`; расширение 1.5.28 выбирает конкретный turn через `messageId` и `_meta.jetbrains.air.fork`. Эти пути пока не выставлены и не квалифицированы Swarm. При появлении реального caller используются native IDs и существующая session binding; отдельное состояние ветвления не добавляется.

- Для запуска используется `agy` из профиля или установленная CLI из PATH. Версия, размер, подпись и контрольная сумма файла не участвуют в допуске.
- The Swarm adapter exposes no login/logout/auth-status action. Native CLI 1.5.28 supplies those commands; `agy login --status` is native status UX, not an ACP capability or a start/resume gate. Launch and resume use the native `agy` identity and surface its typed result.
- Antigravity Task steering and native readback of a lost ACP prompt reply are unavailable. A missing native reply leaves native completion unproven.
- Before an update is accepted, Antigravity validates the frozen launch or resume plan, the selected executable, and the scoped MCP entry. The check leaves native sessions and hook configuration untouched.
- start создаёт локальную ACP session; send передаёт Envelope; cancel прерывает prompt через ACP cancel. Итог cancelled подтверждает прерывание хода; mode=stop дополнительно завершает принадлежащие runtime процессы и дочитывает stream по общему контракту. ACP transport находится в eliot-plugin, зависимости на соседний vendor plugin нет.
- Antigravity has no explicit `compact` verb: compaction goes through native `/compact` prompt text, flagged per turn. An explicit compact command fails with "Agent plugin does not advertise compact". Console hiding needs no capability: all spawns hide the console unconditionally.
- An ordinary turn-bound interrupt with unresolved source or batch evidence returns `unknown` before the ACP notification. An exact turn mismatch established by healthy observations returns `native_not_dispatched`.
- Native ACP frames apply bounded backpressure in order, including prompt, load and Stop-barrier responses. An authenticated PreInvocation hook or an exact-session thought chunk can associate a pending input before the first visible reply. Native callbacks still need a process birth strictly later than the input boundary.
- A commandless run settles from an authenticated, correlated Stop hook. `USER_CANCELED` establishes interruption. Native errors and limit reasons establish failure. If terminal evidence is missing, retain `unknown`, fence replay, and settle writer custody before admitting a continuation. A Swarm-issued prompt uses the correlated ACP prompt reply as its terminal evidence. [ACP prompt cancellation](https://agentclientprotocol.com/protocol/v1/prompt-turn#cancellation)
- Interrupt uses one deadline for preparation, cancellation and readback. Stop observes exit and drains the owned process within the Runtime cleanup budget.
- `task.start` закрепляет `ExecutionScope` и исходный ID запуска. Первый prompt передаётся отдельным запросом после записи native ID. Runtime сохраняет коррелированные события под исходной командой и передаёт их после повторного подключения демона. При потере ответа без подтверждения ход остаётся неопределённым до сверки, без повторной отправки.
- During daemon recovery, `runtime.start_readback` confirms an already started AgentGeneration or TaskAttempt only for the original binding and a live ACP session. Its native session identity comes from that retained Runtime. The shared Task exit handler queues original-start recovery after verifying process family exit. The controller drains retained source and closes custody before issuing a continuation. An exact Task interrupt uses the stored Runtime start ID, including IDs derived by Task resume.
- Both scopes use the accepted workflow daemon-loss limit. Reattachment within the limit preserves the original Runtime. Expiry records the deadline in its original journal and ends its owned native process family.
- A Command Guard refusal on an authenticated permission request answers the exact native request with a one-time rejection or cancellation. The approval closes after delivery, and uncertain writes remain fenced.
- The installed-version self-check uses the declared native read-only mode and keeps interactive permission checks enabled. It can select an explicitly configured Gemini 4 Hydrogen Low profile for the unattended scenario.
- A fresh ACP connection uses negotiated `session/resume` for an exact retained session, with `session/load` for agents that only advertise loading. An unresolved dispatched restore retains the original operation.
- Minimal MCP mode disables Antigravity's default customizations. When Antigravity advertises system prompt append, ACP session setup sends frozen Swarm owner rules through that extension. Antigravity continues to own its native sign-in.
- ACP receives the scoped Swarm MCP entry for the AgentGeneration or TaskAttempt. The readiness field `swarm_mcp_offered` records that offer. ACP v1 supplies no connected-server inventory. In the Agent view, a completed authenticated Swarm tool call on an exact generation and turn records the observed `eliot-swarm` connection. `mcp_servers_verified` stays false because the full inventory is unknown. Agent approvals keep their existing path. The adapter refuses interactive Task permission requests without Task approval.
- The ACP entry identifies the Attempt, not the native caller of each tool. No per-call subagent identity is verified; the ACP session ID is not evidence of who called.
- The Stop hook supplies terminal observation. Task Stop-hook continuation decisions are unavailable on this route until callbacks can be bound to a distinct invocation as required by [hooks.md](../hooks.md).
- Документация не описывает onFailure для hooks. До проверки конкретной версии адаптер не рассчитывает на fail-closed реакцию; все обязательные запреты выполняются действиями демона и интегратора.
- An exact individual or third-party quota warning on the bound native terminal keeps the failure and triggers a bounded `agy usage --json` read. An exhausted window for the session's verified model becomes a typed quota restriction on the same terminal receipt. The latest applicable exhausted-window reset controls release. With no confirmed reset, an ordinary Agent Hold uses the existing passive quota check for that same model. Unknown or mismatched evidence leaves only the diagnostic hint. The native CLI owns sign-in. The metadata process receives neither Swarm credentials nor tool output.
- Failure не запускает общий повтор исходного SEND или provider-switch. Сохраняются явные event rules с self/depth/rate ограничениями и фоновое уведомление о завершившемся процессе: не более одного wake на turn, новый wake требует собственного tool.started и отсутствия более нового хода/stop/interrupt. Это отдельные действия существующих владельцев, не квотный cooldown или гарантия отсутствия любых пользовательских повторов.

## Инварианты, пределы и отказы

- Пределы кадров и progress-stall contract заданы [runtime.md](../runtime.md); адаптер не расширяет их.
- Неизвестный hook event, ошибка API или незаявленная capability дают явный unsupported/permanent error, а не тихое продолжение как successful delivery.
- При потерянном ответе на отправку или отмену effect = unknown до сверки; вторая сессия не запускается автоматически.
- The CLI owns authentication. Swarm receives a structured quota response from the CLI without accessing its credential storage. See [security.md](../security.md).

## Внешние факты и проверка

- Google объявил, что Antigravity CLI заменяет Gemini CLI для подписок Google AI Pro и Ultra с 2026-06-18; Enterprise Code Assist сохраняет Gemini CLI. Источник: https://developers.googleblog.com/an-important-update-transitioning-gemini-cli-to-antigravity-cli/, проверено 2026-12-01.
- Документация Antigravity hooks указывает default timeout 30 секунд и Stop decision: continue возвращает агента в цикл, иные значения разрешают остановку; onFailure не найдено. Источник: https://antigravity.google/docs/hooks?tab=cli, сверено 2026-12-01. Версия CLI и фактический запуск не проверялись.
- ACP v1 требует `loadSession` до `session/load`. `session/cancel` отправляет уведомление, а исходный ответ `session/prompt` подтверждает прерывание через `stopReason`. [Session Setup](https://agentclientprotocol.com/protocol/v1/session-setup), [Prompt Turn](https://agentclientprotocol.com/protocol/v1/prompt-turn), сверено 04.12.2026.

## Приёмка

- Проверить запуск Task с установленным `agy` без предварительной проверки версии. При отсутствующей команде проверить причину отказа и переход к следующему профилю класса.
- На настоящем CLI проверены create/prompt/cancel/resume, hook response, таймаут и общий результат error mapping.
- Verify quota Hold creation on a real native terminal and the reset against its matching structured window. The existing Agent handoff and Task continuation policies retain responsibility for subsequent work and its exact custody.
- При ошибке hook mandatory stop всё равно обеспечен revoke/interrupt/Store, а не hook-ответом.

**Зависит от.** [README.md](README.md), [acp.md](acp.md), [runtime.md](../runtime.md), [hooks.md](../hooks.md), [routing.md](../routing.md), [security.md](../security.md).

**Этап.** [Этап 12: вторая волна, эксплуатация и сокращение](../../backlog.md#этап-12-вторая-волна-эксплуатация-и-сокращение).

**Донор:** профиль запуска и границы timeout в `plugins/antigravity/src/{profile.rs,host.rs}`.

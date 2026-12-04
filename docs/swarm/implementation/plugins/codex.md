# Нативный адаптер Codex app-server

**Зачем.** Даёт функции Codex, которых нет в ACP v1: steer активного хода, точный interrupt и добавление элементов в историю треда.

**Владеет.** JSON-RPC транспорт к app-server; привязка native thread/turn ids к Runtime; отображение hooks и ошибок на общий контракт runtime.

**Вход и выход.** Общий контракт из [README.md](README.md). Внешний API использует thread/start или thread/resume, turn/start, turn/steer и turn/interrupt; stream events переводятся в turn/tool/error events.

**Verification.** Private Windows app-server probes with isolated Codex homes read back trusted session-only hook declarations on 0.172.0 and 0.173.0. On 2026-12-04 the 0.173.0 probe read back both hooks on start and after reopening and resuming the exact thread. A private Windows Task stand on 2026-12-04 observed Stop and automatic PostCompact tied to the bound thread and turn on 0.173.0. A Stop command timeout, a nonzero command exit, and disabled optional hooks all allowed the native turn to complete. The surface still lacks an authenticated invocation ID for Task Stop decisions. [0.172.0 release](https://github.com/openai/codex/releases/tag/rust-v0.172.0), [0.173.0 release](https://github.com/openai/codex/releases/tag/rust-v0.173.0)

On Windows with Codex 0.174.0, route qualification reads the effective managed Stop and PostCompact handlers on an ephemeral thread. The Task Runtime checks the recorded configuration digest against its own thread on start and exact-session resume. The native continue command runs before its lifecycle observation is published. Duplicate summaries leave invocation count ambiguous. A missing or mismatched hook configuration leaves normal Task execution available. The Store projects hook diagnostics only for the current Runtime and authorized revision. [0.174.0 release](https://github.com/openai/codex/releases/tag/rust-v0.174.0), [0.174.0 hook notifications](https://github.com/openai/codex/blob/rust-v0.174.0/codex-rs/app-server-protocol/src/protocol/v2/hook.rs#L93-L148)

## Контракт API

- describe публикует resume, steer, interrupt, hooks и inject_items только для закреплённой версии, где каждую возможность подтвердили.
- Native start creates or resumes the thread. Task Runtime start and the first business turn have distinct intents. Bind the first send to its original Envelope, revision and native thread/turn evidence.
- For current-turn steer, send the captured expectedTurnId. The adapter returns the original operation's applied, refused, unsupported or unknown outcome. The controller owns a later next-input continuation only after proven absence under the same Delivery fence. The adapter issues no automatic turn/start on a failed steer.
- turn/interrupt вызывается с {threadId, turnId}. Завершение turn со статусом interrupted и дочитанный event stream подтверждают прерывание хода. Runtime остаётся живым; stopped при mode=stop требует также выхода принадлежащих runtime процессов/custody.
- thread/resume восстанавливает сохранённый тред по thread_id. Возможность продолжения должна быть объявлена; если она исчезла, нужен явный replace_executor, а не новая сессия под старым Attempt.
- Codex uses the native environment and sign-in selected by its owner. Swarm does not inspect `auth.json`, probe login status, start a login command, or refuse a launch when the native identity cannot be read. Before an automatic app-server replacement resumes the exact retained thread, the replacement must prove the retained provider Account: Direct ChatGPT compares the non-secret user+workspace digest from `account/read`, and an adopted Responses route carries its frozen credential-selector marker. A missing or changed principal refuses with `NativeNotDispatched` at the account fence before any thread or input dispatch, without inference on the refused path; for Task Attempts the refusal enters the existing provider Hold and route admission path. Native store selection is still verified against the frozen home and SQLite binding before start/resume, and the exact retained thread is read back on resume. The exact network-permission-revoked terminal failure can request app-server replacement; an already accepted turn keeps its original outcome and is never replayed. Explicit Responses routes still verify their frozen endpoint, authentication mode, and credential selector against Codex's effective configuration before input.
- Direct-launch private stands use the Owner's native Codex home and pin SQLite state to the stand. Codex v0.174.0 keeps rollout files in its native home. Adopted proxy stands use their own Codex home and SQLite state.
- thread/inject_items может добавить записи в историю без нового хода. Поведение при активном ходе в документации не определено; адаптер не использует его для текущей доставки и не объявляет steer на этом основании.
- Stage 8 qualifies and wires Task callbacks through the existing Runtime and [hook contract](../hooks.md). The current Task observer retains native facts on its authenticated source. The existing ordinary Agent hook context admission is a separate scope.

## Инварианты и отказы

- A recognized NoActiveTurn rejection is evidence for the original operation. The same numeric code is used for other errors. Read back unknown effects by the original ID, and require authoritative absence and a current fence before admitting any new input.
- Внешние RPC не повторяются после неопределённого ответа. Классификация provider restriction требует структурированного кода/поля и передаётся в routing; обычный текст даёт Stop с reason = provider_hint и не ставит Hold.
- В схеме Codex CLI 0.174.0, полученной 2026-12-04 командой `codex app-server generate-json-schema --experimental`, `v2/ErrorNotification.json` и `v2/TurnCompletedNotification.json` содержат вариант `CodexErrorInfo` со строкой `cyberPolicy`. У варианта нет поля с требуемым уровнем программы. Адаптер сохраняет код `cyber_policy` и ограниченное, очищенное сообщение ошибки для завершённого неудачного хода Agent или Task Attempt. Сообщение само по себе не даёт этого кода.
- Владелец может явно выбрать профиль для нового защитного запроса через `swarm launch --profile` или настроить маршрут исполнителя проекта перед назначением Task Attempt. В 0.174.0 `model/list` объявляет доступные программы в `availableAccessPrograms.cyber`, а профиль с `cyber_access_program` задаёт `cyberAccessProgram` на каждом `turn/start`. [документация Daybreak](https://help.openai.com/en/articles/20001607-using-daybreak-in-codex-cli)
- Native quota readback uses account/rateLimits/read. The direct ordinary-Agent adapter can publish account/rateLimits/updated as a quota observation. The Task Hold writer takes authenticated terminal restriction evidence.
- Ошибка авторизации или доверия проекта блокирует claim на route через doctor; ожидающий запрос разрешений харнесса не одобряется автоматически ([security.md](../security.md)).
- Ответы JSON-RPC сохраняют effect: none только при явном отклонении до эффекта, applied при подтверждённом принятии, unknown при потерянном ответе.
- Эффективная MCP-конфигурация перечитывается после подготовки: подавленные владельцем серверы не включаются обратно через allowlist, собственный Swarm server имеет Attempt scope. Named Responses route заморожен и проверяется по readback; его секреты не попадают в вывод/Store. Эти механизмы сохраняют выбранную native конфигурацию, а не требуют отключить пользовательские tools/MCP.

## Пределы

Ordinary Agent app-server stdout uses a 64-frame queue. When the queue fills, the pump holds one additional lifecycle frame and pauses reads until the actor drains it. Native child readbacks run outside frame dispatch so their replies can travel through the same stdout stream. Live preview retains its separate best-effort delivery policy.

Общий предел кадра — 8 МиБ от плагина и 1 МиБ от демона. Ограничения RPC и progress-stall правило задаёт [runtime.md](../runtime.md); события steer или hook не меняют привязку наблюдений. Число одновременных ходов на Workspace ограничено общим инвариантом «один живой Runtime на Workspace» в [automata.md](../automata.md).

## Внешние факты и проверка

Документация app-server указывает, что turn/steer требует expectedTurnId и завершается ошибкой, когда активного хода нет; turn/interrupt завершает ход interrupted; thread/resume продолжает thread по id. thread/inject_items добавляет в историю, но работа во время активного хода не описана. Источник: https://learn.chatgpt.com/docs/app-server.md, сверено 2026-12-01; запуском в этой проверке не подтверждено.

Адрес подтверждён переходом с официального [developers.openai.com/codex/app-server](https://developers.openai.com/codex/app-server/), который перенаправляет на ChatGPT Learn. Схемы генерируются установленным `codex app-server generate-json-schema`, как указано в [карте доноров](../../../reference/donors.md); имя поля/error subtype не выводится только из текста старого приложения.

The Windows Task Runtime enables the same Stop and PostCompact adapter for the exact 0.172.0 and 0.173.0 releases. It reads back the session-only declarations after start or exact native resume. These handlers exit successfully with empty output under a two-second native deadline. Correlate each observation with the bound thread, turn and native handler ID from the event, display order and source path. Distinct native completion summaries are retained even when their start times have the same second. Equal summaries leave the diagnostic count incomplete. Task Stop decisions require an authenticated invocation ID preserved across retries. [0.173.0 handler ID](https://github.com/openai/codex/blob/rust-v0.173.0/codex-rs/hooks/src/engine/mod.rs#L212-L234)

Исходники повторно прочитаны 2026-12-01 на `afe555b9d3e95b4f58b247212565070f1555bc5d` (точные ссылки ниже, в источниках донора). Они различают NoActiveTurn/NotIdle, ExpectedTurnMismatch, ServerDraining и ActiveTurnNotSteerable, использующие общий -32600. The distinction informs native error classification. The Swarm adapter returns the exact steer receipt and keeps new input on the controller path.

## Приёмка

- Qualify native steer, interrupt and resume through their existing receipt paths. Exercise refused and uncertain steer without issuing another turn. Qualify Stop and post-compaction callbacks separately., [hooks.md](../hooks.md)
- При потерянном ответе нет второй отправки; общий Delivery остаётся unknown до сверки.
- Расширение capability inject_items допускается только после фактической проверки поведения в активном ходе.
- Проверка доверия/песочницы Codex выполняется до первого claim, как описано в [security.md](../security.md).

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [routing.md](../routing.md), [hooks.md](../hooks.md), [security.md](../security.md).

**Этапы.** [Этап 6: Runtime агента и служба ОС](../../backlog.md#этап-6-runtime-агента-и-служба-ос); [этап 8: хуки](../../backlog.md#этап-8-хуки).

**Донор:** сверить текущую JSON-RPC реализацию и не перенести её ограничения как целевые: plugins/codex/src/host.rs:2727-2787; повторно прочитанный upstream Codex afe555b9d3e95b4f58b247212565070f1555bc5d: [turn processor](https://github.com/openai/codex/blob/afe555b9d3e95b4f58b247212565070f1555bc5d/codex-rs/app-server/src/request_processors/turn_processor.rs), [error codes](https://github.com/openai/codex/blob/afe555b9d3e95b4f58b247212565070f1555bc5d/codex-rs/app-server/src/error_code.rs); hook schema — protocol/src/hooks.rs:152-166. Stage 6 source anchors at the opening base are `crates/eliot-store/src/task_attempts.rs:1562`, `crates/eliot-daemon/src/plugin_host/host/task_runtime.rs:840`. Agent transport backpressure is source-checked at plugins/codex/src/host.rs:4101 and crates/eliot-plugin/src/native_transport.rs:1886. Cyber policy evidence: `NativeTurnError::is_cyber_policy_refusal` in `plugins/codex/src/native/types.rs`, `task_native_fact` and `attach_native_error` in `plugins/codex/src/events/mod.rs`, `require_cyber_access_program` in `plugins/codex/src/host.rs`.
Stage 8 Контракт API — [Task turn control at host.rs:3098](../../../../plugins/codex/src/host.rs#L3098), [ordinary Agent steer at host.rs:5469](../../../../plugins/codex/src/host.rs#L5469), [host.rs:1350](../../../../plugins/codex/src/host.rs#L1350), [source_intake.rs:650](../../../../crates/eliot-daemon/src/plugin_host/host/source_intake.rs#L650).
Stage 8 Инварианты и отказы — [host.rs:3180](../../../../plugins/codex/src/host.rs#L3180), [turn_control.rs:176](../../../../crates/eliot-store/src/task_attempts/turn_control.rs#L176), [host.rs:2071](../../../../plugins/codex/src/host.rs#L2071), [events/mod.rs:1851](../../../../plugins/codex/src/events/mod.rs#L1851), [provider_holds.rs:481](../../../../crates/eliot-store/src/provider_holds.rs#L481).
Stage 8 Внешние факты и проверка — [tagged registry](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/hooks/src/lib.rs#L26-L42), [tagged Stop input](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/hooks/src/schema.rs#L547-L563), [host.rs:3160](../../../../plugins/codex/src/host.rs#L3160), [Task hook adapter](../../../../plugins/codex/src/task_hooks.rs#L14).
Stage 8 Приёмка — [host.rs:3098](../../../../plugins/codex/src/host.rs#L3098).

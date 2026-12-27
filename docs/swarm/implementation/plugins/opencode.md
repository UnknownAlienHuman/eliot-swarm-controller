# Нативный адаптер OpenCode

**Зачем.** Использует HTTP/SSE сервер OpenCode для локальной сессии и доставляет сообщения через его prompt API. Нужен адаптер, потому что доставку, interrupt и состояние серверной сессии нельзя полностью выразить через ACP v1.

**Владеет.** HTTP/SSE клиентом, session id, настройкой prompt delivery, преобразованием серверных событий и ошибками в общий протокол runtime.

**Вход/выход.** Общие команды из [README.md](README.md). Целевые операции: POST prompt для сессии, POST interrupt для текущего хода; результат отправки подтверждается только ответом API или чтением сессии.

**Статус проверки.** OpenCode v2.4.3 completed an ordinary chat and a Task report on a private Windows stand. Each Runtime was adopted after its daemon was forcibly terminated. The original chat command had one native turn and one terminal receipt after its caller lost the reply. The stand also observed an interrupt of an exact active chat turn.

On 2026-12-04, Swarm `0a062d81` qualified the native-login Task path on a private
Windows stand with OpenCode v2.4.4. The `oc-ernie-openrouter` profile selected
`openrouter/baidu/ernie-5.5-flash-preview:free` without an auth selector or
provider environment references. For Task `01M912YY2WKM5TK3AJZEGHSST9`, the
owned Runtime PID 88648 ran `serve` as child PID 53076. The Attempt recorded
session `ses_dbdd06879ffeZOfGlfEy97hsQc` in the native default store and read
back the report `A981_STAGE10_TASK_OK`. Stand teardown reaped the process family.

## Доставка контекста и замена старого сервера

[P6](../../backlog.md#p6-opencode-без-ts-контекстного-плагина) сохраняет Rust HTTP/SSE, подтверждение сессии, prompt и поддержанные native steer/interrupt. В #2170 удалены `native/eliot-context.ts`, его установка и Rust bridge.

Новые поколения OpenCode объявляют NextInput без TurnSafePoint; Goal-аудитор не объявляет точек контекста. NextInput добавляет контекст только к следующему реальному SEND; завершение хода не создаёт новый prompt. Без SEND запрос остаётся queued либо истекает по своему сроку; ограниченное ожидание ответа не считается доставкой. Явный новый запрос turn_safe_point получает unsupported, soonest выбирает NextInput. Mail и background wakes сохраняют существующий durable SEND. Если attention question требует active point, адаптер не обещает её доставку внутрь живого хода; manager notice сохраняется. Возможности других адаптеров не меняются.

Уже запущенные старые экземпляры и их файлы при обновлении демона не трогаются. Старые принятые requests сохраняют digest и точную turn-привязку. После terminal settlement только сохранённый fallback позволяет перейти к NextInput; explicit point получает предусмотренный исход. Dispatched claim без receipt остаётся unknown до обычной сверки. Удаление shim не даёт права объявить его прежний эффект отсутствующим или повторить ввод.

Для замены дождаться известного исхода работы конкретного Agent, выполнить обычный `swarm stop <agent>`, затем `swarm resume <agent>` без ввода. Подтвердить прежние native_scope и native_ref и готовность нового поколения. Перезапуск демона сам по себе оставляет живой server на месте.

После точного resume Store сверяет session.ready прежних поколений, завершение семейства процессов, закрытие источника и отсутствие неизвестных команд и ходов. Следующий точный resume повторяет сверку отложенного экземпляра. Для принятого под управление Task Runtime путь и идентичность каталога берутся при adoption, очистка выполняется после подтверждённого выхода этого процесса.

Проверка на стенде должна подтвердить удаление только `config/opencode/plugins/eliot-context.ts` с одним из двух SHA-256 из декларации адаптера. Изменённый файл, соседние плагины, подменённый каталог и чужой server должны сохраниться. Путь открывается от проверенного каталога экземпляра, содержимое повторно сверяется перед удалением. Точки проверки перечислены в [карте кода](../../code-map.toml). Проверка по коду и Clippy не подтверждают обновление конкретной установки.

## Контракт API

**Upstream 10.12.2026.** Прочитан [server v2.5.1, d98c6c18](https://github.com/anomalyco/opencode/tree/d98c6c183c72d0f9aa66108721b2a27c04936df2), опубликованный 09.12.2026; ранее сверены [Rust terminal client preview.3](https://github.com/anomalyco/opencode/releases/tag/cli-rs-v0.1.0-preview.3) и [API](https://opencode.ai/docs/build/api). Rust client использует тот же server. Прежняя Windows qualification выше остаётся v2.4.4; просмотр нового исходника её не обновляет.

### MCP без обязательного ожидания подключения

Начиная с v2.4.5 native server ведёт подключение/переподключение MCP и может сохранять каталог инструментов при временном разрыве. Настроенные servers запускаются заранее; ожидание первого подключения при подготовке tools ограничено самим OpenCode. Создание session не требует полного MCP inventory. В v2.5.0 добавлен pool совместимых remote connections между directories одного server; identity-based connections исключены, local pooling требует явного выбора и фиксированного cwd. Это не общий pool между процессами Swarm. Источники: [changelog](https://opencode.ai/changelog?area=core), [MCP lifecycle](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/mcp/index.ts), [session handler](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/server/src/handlers/session.ts), [pool](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/mcp/pool.ts).

Цель [P8b1](../../backlog.md#p8-тонкие-адаптеры-и-одна-effective-конфигурация): ordinary Agent с `mcp=inherit` запускается и возобновляется без polling до `connected` и без отказа из-за недоступного MCP inventory. Состояние подключения — необязательная диагностика: unavailable/pending не выдаются за verified. Используются существующие status/events и явный read; отдельного фонового poller нет. Подключение, OAuth, повторы tool call и cached catalog остаются у OpenCode.

Проверка effective configuration решает другой вопрос: с какими полномочиями работает добавленный Swarm bridge. Если он присутствует, его Agent transport должен совпадать с запуском; Owner transport исключается независимо от состояния подключения. Отсутствие или отключение необязательного bridge не блокирует ordinary chat и не получает отметку verified. Явный `minimal`, требуемый MCP-контракт и текущий Task transport сохраняют свои проверки. В Rust-адаптере ordinary inherit не читает inventory при запуске и возобновлении: запись effective начинает с неизвестного статуса подключения. Успешный аутентифицированный вызов Swarm MCP может подтвердить именно этот bridge через существующую проекцию, не выдавая состояние других MCP за известное. Проверка на установленном Windows-харнессе остаётся отдельной квалификацией.

### Native delegation и очистка

OpenCode 2.5.1 передаёт ID вызывающей сессии в `tools/call.params._meta["ai.opencode/sessionID"]` и `OPENCODE_SESSION_ID` команды shell. Источник: установленный Windows `@opencode/cli`, 27.12.2026, проверены формирование MCP-запроса и установка окружения в поставляемом коде, не live-вызов. Сравниваем с ID основной сессии Attempt.

P8g сохраняет native delegation для новых unfrozen запусков и исполняет поддержанный explicit deny. Внутренние дети принадлежат parent ExecutionScope; управляемые Swarm slots и Task для них не создаются. Родитель Task собирает результат до task.done, после чего действуют прежние frozen OID, park и checks.

После проверки покоя ordinary Agent план читает полный native subtree через `native.session_presence`. В `native_cascade` видны IDs и существующие привязки artifacts. Зарегистрированного ребёнка нужно выбрать вместе с root. Для остальных новый artifact не создаётся. Store закрепляет набор в исходной квитанции `cleanup.apply` до первого DELETE. Прежняя версия адаптера отвергает неизвестные параметры. Новая версия отказывает в удалении без закреплённого набора.

Повтор с тем же ID и восстановление без живого worker сверяют тот же store, каталог и каждую оставшуюся привязку. Удаляется только подтверждённый остаток исходного дерева. Расширение дерева, чужая или неизвестная custody и повторное появление ранее удалённого ID останавливают удаление. Store одной транзакцией записывает подтверждённые исходы и оставляет незавершённый каскад в unknown. Одиночный readback не закрывает каскад. Прежние unknown без списка не дают разрешения на повтор.

Восстановление по любому незавершённому участнику обращается к исходному apply. Только один worker может занять слот. Отказ до следующего DELETE сохраняет уже доказанные удаления. Если оставшийся ребёнок не имеет собственного artifact, исходная квитанция остаётся открытой. Неизвестный исход любой native session в дереве или каталоге блокирует удаление workspace независимо от страницы и выбора.

Сценарий для стенда — прервать каскад после удаления parent, одновременно запустить восстановление по ребёнку и повтор исходного apply, сверить оставшиеся IDs и отсутствие второго удаления parent. При смене custody проверить сохранение доказанных удалений и запрет удаления workspace с чужой unknown session. Проверено чтением кода, live-прогон не проводился.

For unknown sessions outside a retained cleanup operation, maintenance and `artifact.reconcile` use the read-only `native.session_presence` method with the retained archive binding. Before starting the server the adapter requires a nonempty database file. It verifies the native database path digest, exact legacy login path or containment in the retained private data directory, then pins the server to that file. The exact session lookup must agree with a complete, nonempty inventory. An empty inventory could come from a fresh database and leaves custody unknown, as do a missing file, an incompatible plugin or conflicting evidence. After the adapter confirms closure the daemon rechecks the artifact and quiescence. Presence restores registration, proven absence retires that session, and only the Owner can release custody without proof. See [code-map](../../code-map.toml).

Retention starts one sweep at a time. Unknown native sessions and ended probes use separate scans that read each page of IDs from a committed Store snapshot. Recovery continues across pages without waiting for earlier items to finish. Plugin calls run outside the Store lock. Only the session scan requests presence for unknown artifacts, including those of ended probes. Probe cleanup can continue on the next retention wake after custody settles.

Verify that interactive discovery can proceed while a presence check is still pending in the recovery scan.

[Удаление сессий в v2.5.1](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session.ts#L425-L438) удаляет parent до children, поэтому каскад не считается атомарным. TaskNativeSession сейчас хранится для Task resume/readback и не вызывает этот Agent archive; P8g не добавляет ей отдельный cleanup lifecycle. Точные callers и единица эффекта — PLAN/P9e.

### Нативные ошибки и повторы

v2.5.1 переводит исчерпанный Claude Agent plan в `provider.quota` с `retryAfterMs`, а structured OpenAI refusal — в `provider.content-filter`. Существующий переводчик Swarm уже принимает quota/reset и сохраняет provider failure отдельно от Hold. Native retry notice не создаёт вторую отправку Swarm; Hold возникает по terminal restriction. Content-filter остаётся ошибкой конкретного запроса и не закрывает весь account. Отдельное чтение квот, парсер текста и повторный retry loop не нужны. Источники: [release](https://github.com/anomalyco/opencode/releases/tag/v2.5.1), [structured error mapping](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/to-session-error.ts).

Проверка v2.4.6 до удаления shim подтвердила наличие upstream context hook; прежний Eliot shim передавал нужные объекты `{type: "text", text}`, поэтому ошибка формы здесь не установлена. Отказ от него в P6 — выбранное уменьшение first-party bridge и возможностей. Native prompt с delivery=steer остаётся user/inbox-вводом. Экспериментальные записи инструкций сохраняют состояние сессии; HTTP 204 и чтение записи не доказывают transient применение в конкретном ходе. Подменять ими удалённый TurnSafePoint нельзя. Отдельный Rust callback для этой точки в просмотренном публичном контракте не найден.

- describe объявляет start, send, interrupt, status и resume только если закреплённая версия server API их поддерживает.
- start создаёт/подбирает session и сохраняет native session id в Runtime.
- send переводит Envelope в prompt payload. Если установленная версия явно поддерживает steer для активного хода и queue для следующего, адаптер выбирает это по состоянию сессии. Неизвестное значение или неоднозначное подтверждение не считается applied.
- cancel при отзыве задачи сначала фиксирует новое поколение/отзыв в Store, затем вызывает interrupt. Поздний prompt, hook или event от старого поколения не может вернуть задачу в работу.
- Экспериментальный idle hook не является средством остановки или обязательной доставки. OpenCode server docs не перечисляют session.idle/experimental.idle как поддержанные события; адаптер не включает их в capabilities без отдельной проверки.
- Если idle hook был включён экспериментально, для явного Stop он отвечает пусто после interrupt/revoke; он не создаёт синтетический prompt, способный перезапустить остановленную сессию.

The detached Runtime keeps the original start binding for `AgentGeneration`
and `TaskAttempt`. Its owned OpenCode server uses the existing bounded HTTP,
SSE and message history readers. A Task Attempt uses Attempt-scoped Swarm
MCP transport and a retained native scope. Task readiness binds the session identity,
Workspace and frozen model before business input. The target uses the frozen profile's
native-subagent policy; only explicit deny needs denial readback. The current hardcoded
Task denial is removed by [P8g](../../backlog.md#p8-тонкие-адаптеры-и-одна-effective-конфигурация).

OpenCode resolves authentication through its CLI and desktop native login and
reports provider failures through its native interfaces. Profiles can omit
`auth_integration`; existing values are label metadata. The adapter uses
foreground `serve`, per-Agent configuration and exact session bindings.
Approved provider `pass_env` routes and the separate local-provider route use
their scoped environments. Retained sessions keep the original database and
native scope, including `opencode-login-store` sessions. The Console uses
native auth-list metadata. Qualification of the Owner login path covers model
discovery, both Runtime scopes and resume from the original database.

Legacy OpenCode login stores live at `plugins/opencode-<agent>/data` or
`native-login/opencode`. Archive the exact retained native sessions through
the ordinary cleanup plan and apply. The Owner can then nominate the Agent
whose session was archived with
`swarm cleanup plan --scope all --retire-native-store <agent>`.
Swarm derives the directory from its local custody and the retained login
route. OpenCode must resolve that database, confirm the exact session is
absent and report an empty inventory. Other retained sessions in the shared
store block nomination. The Owner applies the returned plan with the specific
artifact ID. Apply repeats native verification and uses the existing
filesystem custody checks. A junction or a path containing the Owner's
current native database blocks reclamation.

On Swarm `79a1b84c` with OpenCode v2.4.4, cleanup
`01M915MRJ8NWBNYJ34XB73ZD0X` archived exactly
`ses_dbda62864ffe2Mk6Kiborpfadw`. Native readback confirmed the archive and
found the sibling session in the same database.
[Cleanup and custody map](../../code-map.toml)

On Swarm `cb7c3c25` with OpenCode v2.4.4, Windows cleanup reclaimed a
per-Agent transfer store created by Swarm `9c722403` and a shared login store
created by Swarm `335b1a24`. Cleanup receipts `01M917FVJW6ME6MQQ51G58JV9A`
and `01M917GHKVNGM92QC9Z629J2TZ` confirmed directory removal. The shared
store stayed in place after the first session was archived and the second
session was still present. Both layouts refused a junction substituted after
planning, preserved the private native default, and were torn down.

OpenCode delivers a live Task edit as ordinary inbox input after the prior turn
has settled. The inbox command's native turn carries the original input scope
into the correction receipt and subsequent turn events. An unresolved inbox
send stays Unknown under its original operation. The next edit waits for its
receipt and terminal turn evidence. Task turn steering, per-send effort
overrides and interactive Task-native approval and form handling are unsupported.
Ordinary chat keeps its existing native approvals and settings.
The ordinary OpenCode Runtime uses the shared Runtime progress-stall detector
for Agent and Task turns. Both scopes use the daemon-loss bound supplied
at [Runtime start](../runtime.md).

## Инварианты, пределы и отказы

- Вызов prompt без доступного idempotency key подчиняется автомату Delivery. При потерянном ответе исход unknown; автоматического второго prompt нет.
- Только ответ HTTP/RPC с проверенным структурным статусом может поставить Hold. Ошибка только текстом может дать Stop reason = provider_hint, не Hold.
- Сессия и очередь prompt принадлежат server API. Поведение при рестарте сервера не предполагается; после reconnect адаптер сначала читает status/session state.
- Общие пределы кадров и progress-stall contract: [runtime.md](../runtime.md). Hook timeout и его fail-open путь: [hooks.md](../hooks.md).
- Local provider сохраняет проверку provider/model id, явного URL и имён передаваемого env; config headers сравниваются по digest без экспорта значений. Permission/form replies привязаны к session/turn и предложенным choices, применяются один раз. Неизвестный MCP status не равен connected, неизвестный context limit не равен нулю. Владельческие native approvals и tools проходят обычный native путь без второго Swarm разрешения.

## Внешние факты и проверка

- The [v2.4.3 session protocol](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/protocol/src/groups/session.ts) defines the prompt and interrupt calls used by the Runtime. Prompt admission returns the native inbox identity. SSE events bind that identity to one execution, and bounded native message readback supplies terminal evidence.
- В документации plugin server не найден idle/session.idle/experimental.idle event. Источник: https://opencode.ai/docs/build/plugins/server/, сверено 2026-12-01; отсутствие в перечне не доказывает отсутствие экспериментального API.
- A daemon-only restart can reattach to the same live OpenCode server. Recovery from death of that server requires separate native session readback and the common custody and source proofs.

## Приёмка

- Check both scopes with one-minute and twenty-minute bounds. Reattach before expiry, then verify that the next outage gets the full admitted interval. An older Agent start without deadlines keeps the workflow default.
- Qualify prompt delivery, interrupt, reconnect and retained-session status on the installed version. For daemon reply loss, read back the original operation and verify one native turn. For a lost native HTTP reply, keep uncertainty fenced until native readback proves the exact effect.
- Отмена задачи отзывает поколение до interrupt; старое событие не возобновляет session.
- Потерянный ответ на prompt не создаёт дубль; если нет надёжного чтения состояния, оператор получает unknown.
- Idle hook не используется для enforce stop; если он включён для UX, failure/timeout отдельно квалифицированы по версии.

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [hooks.md](../hooks.md), [routing.md](../routing.md).

**Этапы.** [Stage 6](../../backlog.md#этап-6-runtime-агента-и-служба-ос) uses OpenCode as the second adapter and reuses its bounded prompt, interrupt and retained-session readback. Qualification covers each ExecutionScope on the installed version. [Stage 8](../../backlog.md#этап-8-хуки) covers hooks.

**Донор:** текущие локальные API mapping и SSE живут в plugins/opencode/src/{host.rs,native/client.rs,native/requests.rs,native/server.rs,native/sse.rs}. Переносить проверенные transport/receipt механизмы после сверки установленной схемы. Внутренние TypeScript-модули upstream OpenCode не являются файлами этого репозитория или стабильным публичным контрактом; server restart recovery требует отдельной квалификации. Stage 6 source anchors at the opening base are `plugins/opencode/src/host.rs:1744`, `plugins/opencode/src/host.rs:1918`, `plugins/opencode/src/native/client.rs:590`, `plugins/opencode/src/native/client.rs:647`.
Background recovery across pages is implemented in `crates/eliot-daemon/src/router/cleanup/reconciliation.rs:78`.

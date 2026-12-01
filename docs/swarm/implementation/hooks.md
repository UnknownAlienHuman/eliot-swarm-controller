# Hooks и инъекция сообщений

**Зачем.** Доставить durable сообщения в ход харнесса и дать runtime актуальный контекст перед компакцией/остановкой. Hook улучшает доставку и обратную связь; он не является границей полномочий и не может сам обеспечить Stop.

**Владеет.** Внутренней схемой HookRequest/HookReply, адресацией runtime, fallback доставкой, счётчиком Stop-блокировок и recovery событий хуков.

**Вход.** Нативный hook invocation от харнесса через команду swarm hook <harness> <event>; SWARM_RUNTIME_SOCK задаёт только адрес runtime. Полномочия подтверждаются Attempt-scoped handshake по [runtime.md](runtime.md), а не путём или аргументами CLI.

**Выход.** HookReply в native формате адаптера: allow/continue, block с причиной, либо additionalContext; Event hook_timeout и журнал решения runtime, если демон недоступен.

**Статус проверки.** Claude Code 2.1.332 локально подтвердил Stop response и PostToolUse additionalContext; другие харнессы сверены только по документации/исследованию и не запускались.

## Внутренняя схема

- HookRequest = {event_id, event, native_session_id?, native_turn_id?, native_payload}. native_payload ограничен необходимыми полями; он не задаёт Task, principal или generation.
- HookReply = {event_id, action: allow | block, reason?, additional_context?, task_md_rev?, evidence_ref?}. Адаптер переводит этот ответ в точный native schema закреплённой версии.
- RuntimeBinding = {attempt_id, task_id, gen, runtime_id, socket}. Handshake с выданным данному Attempt credential аутентифицирует вызов; Task/gen, пришедшие аргументами CLI или из payload, игнорируются.
- Счётчик stop_blocks, отпечаток F и ключ исхода K принадлежат Task. Писатель Store один — task controller. Их определения и обновление F/K заданы в [task-controller.md](task-controller.md); переходы Task/Attempt — в [automata.md](automata.md).

## Доставка

1. Отправитель записывает durable Envelope в Store. Delivery привязывает recipient к текущему Attempt при первой попытке; повтор той же Delivery не переадресуется незаметно другому поколению.
2. Перед новым ходом runtime передаёт неистёкшие Envelope по порядку Store sequence. Харнесс подтверждает, что prompt принят; только это даёт delivery.applied. Принятие не означает, что модель прочитала или выполнила сообщение.
3. Во время хода адаптер может дать current-turn delivery только при объявленной и проверенной capability (например, steer или additionalContext). Если capability отсутствует, сообщение остаётся в очереди следующего хода.
4. Потерянный ACK не заменяется новой отправкой: Delivery становится unknown. Сверка/повтор подчиняются общему автомату Delivery; hook response сам по себе не подтверждает доставку.
5. Ephemeral прогресс и подсказки не блокируют Stop и могут быть отброшены при переполнении.

## Stop и восстановление хода

- На Stop runtime проверяет текущий gen, непрочитанные durable Envelope, красные/ошибочные обязательные CheckRun и наличие swarm Note для текущего хода.
- Если gen отозван/устарел, hook возвращает allow/empty. Отмена Task, stop агента или замена исполнителя выполняются записью перехода Store и interrupt/revoke runtime, а не ответом hook.
- Если условие для продолжения есть и stop_blocks < 3, runtime возвращает block с redacted причиной/контекстом, увеличивает счётчик и даёт харнессу ещё один ход. Когда счётчик уже равен 3, очередной Stop разрешается; turn_end передаётся detector как обычно. Отдельного перехода Task для четвёртого вызова нет.
- Прогресс для этого счётчика — изменение и F, и K вместе. Только тогда task controller обнуляет stop_blocks. Одно новое сообщение или косметический commit не считается сбросом.
- Hook на SessionStart(compact) отдаёт task.md текущей ревизии, критерии, последнюю Stop/evidence, невыполненные проверки последнего CheckRun и последнюю Note. Своего компактора и переписывания native history нет. Если харнесс не сообщает событие компакции, runtime вкладывает ту же сводку первым сообщением следующего хода.

## Socket, сроки и отказы

- Unix socket имеет права 0600 в каталоге данных; Windows named pipe имеет ACL только для пользователя. Вызов не доверяет SWARM_TASK/SWARM_GEN, переданным харнессом.
- Hook timeout — проектные 2 секунды на ответ runtime; настройки native hook выставляются явно и должны покрыть timeout плюс запуск процесса. Общий runtime frame предел остаётся 8 МиБ от плагина и 1 МиБ от демона.
- Если демон жив, task controller пишет Stop counter/decision в Store до подтверждения hook. Если демон временно недоступен, runtime использует последний snapshot stop_blocks/F/K и ведёт локальную последовательность решений; каждое решение записывает с runtime sequence и fsync до ответа native hook. После reconnect Store принимает события идемпотентно, затем task controller сворачивает счётчик.
- Если демон недоступен дольше daemon_lost_min, runtime останавливает харнесс по [runtime.md](runtime.md); хуки больше не вызываются.
- Если сокет не найден, runtime не отвечает или таймаут истёк, hook fail-open: native allow/continue, redacted причина в stderr и Event hook_timeout, когда его можно записать. Durable Envelope остаётся pending, обязательный эффект затем подбирает reconcile/detector.
- Любое подтверждение от hook означает только ответ адаптера. Hook не снимает Hold, не одобряет permission request и не разрешает работу в чужом проекте.

## onFailure и поведение продуктов

Нативные форматы/события не унифицируются. Каждый plugin adapter сообщает capability и переводит HookReply отдельно. Claude документирует onFailure для поддерживаемых hook types/version; это поле задаётся только после проверки закреплённой версии и реальной реакции на ошибку/timeout. Оно не заменяет runtime authority, не подтверждает Stop, и не действует на все события. Если конкретная связка не поддерживает это поле, используется явный fallback (обычно allow/continue) и диагностическая запись.

| Харнесс | Подтверждённый путь | Неопределённость на 2026-12-01 |
| --- | --- | --- |
| Claude Code | Документация описывает additionalContext, Stop decision и SessionStart source=compact; onFailure поддержан для command/HTTP начиная с 2.1.295 и mcp_tool с 2.1.328; пример блокировки — PreToolUse | При onFailure:block failure/timeout действует как exit code 2 для конкретного события; исключение PermissionRequest — deny. Поле не действует на Stop/SubagentStop/TaskCompleted/TeammateIdle и async hooks. Локальный запуск 2.1.332 подтвердил PostToolUse additionalContext и Stop response, но не failure/timeout policy |
| Codex app-server | Stop и SessionStart/PostCompact перечислены в документации; turn/steer требует expectedTurnId | onFailure semantics и compaction source mapping не проверены запуском |
| ACP v1 | session/cancel notification, cancel подтверждается итогом исходного prompt | Нет current-turn input в v1; ACP v2 Preview status/replayFrom не подтверждены |
| Antigravity CLI | Документация Stop: decision=continue возвращает в цикл; default hook timeout 30 секунд | onFailure не найдено; error response в реальном CLI не проверен |
| OpenCode | HTTP interrupt endpoint документирован | session.idle/experimental.idle не найден в документированном plugin event list; не используется для Stop |
| Muse Code | Только локальный harness target | MSP hook operations не проверены; capabilities не объявляются |

## Внешние источники и неопределённость

- Claude hooks: https://code.claude.com/docs/en/hooks#block-the-action-when-a-hook-fails; версия/схема сверены 2026-12-01. Документация поддерживает onFailure:block для command/HTTP hooks с 2.1.295 и mcp_tool hooks с 2.1.328, приводит пример PreToolUse и указывает, что failure с block действует как exit code 2 для конкретного события; PermissionRequest отдельно получает deny. Поле не действует на Stop, SubagentStop, TaskCompleted, TeammateIdle и async hooks. Документационный контракт; каждый реальный failure/timeout всё равно квалифицируется на закреплённой версии.
- Codex hooks/app-server: https://learn.chatgpt.com/docs/hooks.md и https://learn.chatgpt.com/docs/app-server.md, сверено 2026-12-01; поведение Codex не запускалось в доступной среде.
- OpenCode server/plugin docs: https://opencode.ai/docs/server/ и https://opencode.ai/docs/build/plugins/server/, сверено 2026-12-01; idle events в проверенном списке не найдены, это не доказывает отсутствия скрытой experimental capability.
- Antigravity hooks: https://antigravity.google/docs/hooks?tab=cli, сверено 2026-12-01; default timeout 30 секунд и Stop decision описаны, failure semantics неизвестны.

## Приёмка

- Знание пути чужого runtime socket не даёт доступа: чужой или отозванный Attempt credential отвергается; подмена Task/gen в payload не даёт чужих полномочий.
- На настоящем Claude Code красные проверки/отсутствующая Note возвращают исполнителя до трёх Stop-блокировок, четвёртый вызов отпускает его detector-у; F/K progress сбрасывает счётчик по контракту task-controller.
- Проверены delivery next-turn, current-turn capability, ACK boundary, lost reply и fallback; потерянный ACK не выдаётся за applied и не создаёт дубликат.
- SessionStart(compact) отдаёт текущую ревизию и остаток работы; для остальных адаптеров capability включается только после version-specific прогона.
- Поведение failure/timeout проверено на версии каждого включённого hook. Неподтверждённая onFailure capability не записывается в конфиг и не считается барьером.
- На стенде с 10 одновременно работающими агентами измеряются задержка и потеря/очередь событий hook относительно записанного baseline этапа 8. Десятикратный прирост throughput не является критерием; оптимизацию постоянным соединением выбирают по измеренному bottleneck.

**Зависит от.** [runtime.md](runtime.md), [task-controller.md](task-controller.md), [automata.md](automata.md), [core.md](core.md), [plugins/README.md](plugins/README.md), [security.md](security.md).

**Этап.** [Этап 8: хуки](../backlog.md#этап-8-хуки).

**Донор:** проверить текущую доставку/хуки и сопоставления событий до переноса: plugins/{claude,codex,opencode,antigravity}/src/{host.rs,events.rs}; upstream Codex hook schema; текущий Claude StopBlock counter и runtime socket entrypoints. Пути старых файлов не являются target modules.

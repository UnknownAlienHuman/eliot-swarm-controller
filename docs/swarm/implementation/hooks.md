# Hooks и инъекция сообщений

**Зачем.** Доставить durable сообщения в ход харнесса и дать runtime актуальный контекст перед компакцией/остановкой. Hook улучшает доставку и обратную связь; он не является границей полномочий и не может сам обеспечить Stop.

**Владеет.** Внутренней схемой HookRequest/HookReply, адресацией runtime, fallback доставкой, счётчиком Stop-блокировок и recovery событий хуков.

**Вход.** Нативный hook invocation от харнесса через команду swarm hook <harness> <event>; SWARM_RUNTIME_SOCK задаёт только адрес runtime. Полномочия подтверждаются ExecutionScope-scoped handshake по [runtime.md](runtime.md), а не путём или аргументами CLI.

**Выход.** HookReply в native формате адаптера: allow/continue, block с причиной, либо additionalContext; Event hook_timeout и журнал решения runtime, если демон недоступен.

**Статус проверки.** Claude Code 2.1.332 локально подтвердил Stop response и PostToolUse additionalContext; другие харнессы сверены только по официальной документации и не запускались. Текущая официальная документация Claude Code описывает native `PostToolBatch`, но локальная проверка 2.1.332 не покрывала его, а минимальную поддерживаемую версию нужно закрепить отдельной квалификацией. В документации Codex этого события нет.

## Внутренняя схема

- HookRequest = {event_id, event, native_session_id?, native_turn_id?, native_payload}. native_payload ограничен необходимыми полями; он не задаёт Task, principal или generation.
- HookReply = {event_id, action: allow | block, reason?, additional_context?, task_md_rev?, evidence_ref?}. Адаптер переводит этот ответ в точный native schema закреплённой версии.
- `tool_batch_complete` — внутреннее имя Swarm для завершённой группы tool calls, если конкретный runtime способен надёжно определить её границы. Claude adapter может отобразить его в native `PostToolBatch` только для закреплённой и квалифицированной версии; у Codex такое native событие не заявляется. Claude `tool_calls` содержит вход и ответ каждого инструмента, а ответ может быть большим: адаптер выбирает нужные поля и применяет лимит до передачи runtime.
- RuntimeBinding фиксирует immutable ExecutionScope owner identity, runtime_id и socket: `AgentGeneration{agent_id,generation}` для обычного чата либо `TaskAttempt{task_id,gen,attempt_id}` для Task. Для Task текущая authorized rev проверяется отдельно; hook invocation/receipt сохраняет её frozen rev fence. Handshake с credential аутентифицирует owner binding; scope из CLI/payload не авторизует вызов.
- Счётчик stop_blocks, отпечаток F и ключ исхода K принадлежат только TaskAttempt. Писатель Store один — task controller; определения и обновление F/K заданы в [task-controller.md](task-controller.md); переходы Task/Attempt — в [automata.md](automata.md). Обычный чат сохраняет существующие native hooks, approvals и настройки харнесса и не получает фиктивные Task counters или gates.

## Доставка

1. Отправитель записывает durable Envelope в Store. Delivery привязывает recipient к текущей ExecutionScope owner identity при первой попытке; TaskAttempt дополнительно сохраняет текущую rev fence. Повтор той же Delivery не переадресуется незаметно другому scope/generation.
2. Перед новым ходом runtime передаёт неистёкшие Envelope по порядку Store sequence. Харнесс подтверждает, что prompt принят; только это даёт delivery.applied. Принятие не означает, что модель прочитала или выполнила сообщение.
3. Во время хода адаптер может дать current-turn delivery только при объявленной и проверенной capability (например, steer или additionalContext). Если capability отсутствует, сообщение остаётся в очереди следующего хода.
4. Потерянный ACK не заменяется новой отправкой: Delivery становится unknown. Сверка/повтор подчиняются общему автомату Delivery; hook response сам по себе не подтверждает доставку.
5. Ephemeral прогресс и подсказки не блокируют Stop и могут быть отброшены при переполнении.

## Stop и восстановление хода

- Для TaskAttempt на Stop runtime проверяет текущие rev/gen, непрочитанные durable Envelope, красные/ошибочные обязательные CheckRun и наличие swarm Note для текущего хода. AgentGeneration использует существующую семантику харнесса и обычного agent chat; Task checks и Notes к нему не приписываются.
- Если ExecutionScope отозван/устарел, hook возвращает allow/empty. Отмена Task, stop агента или смена владельца выполняются записью соответствующего решения и interrupt/revoke Runtime, а не ответом hook.
- Для TaskAttempt, если условие для продолжения есть и stop_blocks < 3, runtime возвращает block с redacted причиной/контекстом, увеличивает счётчик и даёт харнессу ещё один ход. Когда счётчик уже равен 3, очередной Stop разрешается; turn_end передаётся detector как обычно. Отдельного перехода Task для четвёртого вызова нет. AgentGeneration сохраняет native Stop behavior.
- Для TaskAttempt прогресс этого счётчика — изменение и F, и K вместе. Только тогда task controller обнуляет stop_blocks. Одно новое сообщение или косметический commit не считается сбросом. AgentGeneration не имеет этого Task-счётчика.
- Для TaskAttempt SessionStart(compact) отдаёт task.md текущей authorized rev, критерии, последнюю Stop/evidence, невыполненные проверки последнего CheckRun и последнюю Note. AgentGeneration сохраняет существующий native chat context и settings. Своего компактора и переписывания native history нет. Если харнесс не сообщает событие компакции, runtime вкладывает соответствующий scope context первым сообщением следующего хода.

## Socket, сроки и отказы

- Unix socket имеет права 0600 в каталоге данных; Windows named pipe имеет DACL текущего пользователя и `PIPE_REJECT_REMOTE_CLIENTS`. Это ограничивает другие ОС-учётки и удалённых клиентов, но не различает владельца, runtime, hook и agent shell под той же Windows-учёткой. ExecutionScope credential и handshake не являются sandbox от hostile same-user кода.
- Hook timeout — проектные 2 секунды на ответ runtime; настройки native hook выставляются явно и должны покрыть timeout плюс запуск процесса. Общий runtime frame предел остаётся 8 МиБ от плагина и 1 МиБ от демона.
- Для TaskAttempt, если демон и Store доступны, task controller фиксирует Stop counter/decision в Store до ответа hook. При недоступном Store runtime не продвигает локальную копию stop_blocks/F/K и не создаёт второй автомат Task: adapter применяет только явно описанный outage fallback харнесса, а runtime journal может сохранить факт invocation/ответа для reconciliation. Такой ответ не является durable решением Stop; Task result остаётся под Task gates после восстановления Store. AgentGeneration сохраняет native hook/approval outcome и не требует Task reducer или gate.
- Если демон недоступен дольше daemon_lost_min, runtime останавливает харнесс по [runtime.md](runtime.md); хуки больше не вызываются.
- Если сокет не найден, runtime не отвечает или timeout истёк, адаптер следует реальному поведению закреплённого харнесса и записывает `hook_timeout`; отсутствие решения не считается успешным Stop или подтверждением Envelope. TaskAttempt result остаётся под Task reducer/check/review gates; AgentGeneration следует своему native harness outcome. Claude документирует, что `onFailure:block` не меняет поведение `Stop`, поэтому этот параметр сам по себе не делает Stop fail-closed. Envelope остаётся pending.
- При attach/resume адаптер заново проверяет версию харнесса, установленный Stop hook и его конфигурацию. Изменение версии или hook config само работу не останавливает: runtime восстанавливает hook config и повторяет doctor выбранного route (минимальная версия, обязательные capability из describe). Успех записывает новую версию, уведомляет владельца и продолжает работу, в том числе resume прежних сессий. Провал ставит Hold(version) с названной причиной и уведомлением владельца: новые ходы этого харнесса не начинаются, остальные харнессы работают, переквалификация повторяется с растущим интервалом ([routing.md](routing.md#hold-и-квота)).
- Если ожидаемый TaskAttempt Stop callback отсутствует, а runtime получает `turn_end` для этого хода без соответствующего hook invocation/valid reply, он записывает `hook_missing`, один раз восстанавливает hook config и повторяет doctor; повторный `hook_missing` ставит Hold(version) до успешной переквалификации. Это обнаруживает потерю барьера после факта; само по себе не доказывает, что харнесс не завершил ход. Если vendor fail-open завершил ход, Task result всё равно проходит Task reducer/checker и не получает дополнительного доверия. Для AgentGeneration hook failure следует native harness behavior.
- Любое подтверждение от hook означает только ответ адаптера. Hook не снимает Hold, не одобряет permission request и не разрешает работу в чужом проекте.

## onFailure и поведение продуктов

Нативные форматы/события не унифицируются. Каждый plugin adapter сообщает capability и переводит HookReply отдельно. Claude документирует `onFailure:block` для command/HTTP hooks начиная с 2.1.295 и `mcp_tool` hooks начиная с 2.1.328. Поле не меняет поведение `Stop`, `SubagentStop`, `TaskCompleted`, `TeammateIdle` и background hooks. На Windows без Git Bash shell-form `PreToolUse`, `PermissionRequest` или `PreSkillShellCommand` может блокировать действие при ошибке, если `onFailure` не задан. Поэтому generated config явно задаёт `onFailure: continue` optional hook, когда сбой должен только оставить диагностику; для действительно блокирующей проверки задаётся `onFailure: block` и shell/exit-code путь проверяется на поддерживаемой версии. `continue` не ставится на guard, от которого зависит решение. Это поле не заменяет runtime authority и не подтверждает Stop; если связка не поддерживает ожидаемое поведение, capability не включается.

| Харнесс | Подтверждённый путь | Неопределённость на 2026-12-01 |
| --- | --- | --- |
| Claude Code | Официальная документация описывает `PostToolBatch` с полным `tool_calls` batch перед следующим model request, Stop decision и SessionStart source=compact; `onFailure:block` поддержан для command/HTTP с 2.1.295 и mcp_tool с 2.1.328 | Минимальная версия `PostToolBatch` не установлена; локальный 2.1.332 запуском её не проверял. На Windows без Git Bash для shell-form `PreToolUse`, `PermissionRequest` и `PreSkillShellCommand` ошибка без явного `onFailure` может блокировать. `onFailure` не применим к Stop и ряду async/background событий |
| Codex | Официальная документация описывает Stop, SessionStart и PreCompact; `turn_id` используется как turn-scoped поле для подходящих hooks | `onFailure` semantics и связь `PreCompact` с compaction lifecycle не проверены запуском. В документации Codex native `PostToolBatch` не перечислен; capability Swarm не заявляет |
| ACP v1 | session/cancel notification, cancel подтверждается итогом исходного prompt | Нет current-turn input в v1; ACP v2 Preview status/replayFrom не подтверждены |
| Antigravity CLI | Документация Stop: decision=continue возвращает в цикл; default hook timeout 30 секунд | onFailure не найдено; error response в реальном CLI не проверен |
| OpenCode | Официальный Server API документирует prompt и interrupt endpoints и перечисляет `session.idle` среди server events | Это API управления/наблюдения, не синхронный native Stop decision. Их версия и реакция процесса требуют отдельного запуска; они не считаются Stop hook |
| Muse Code | Только локальный harness target | MSP hook operations не проверены; capabilities не объявляются |

## Внешние источники и неопределённость

- Claude hooks: [официальная документация](https://code.claude.com/docs/en/hooks#posttoolbatch), схема сверена 2026-12-01. Она описывает native `PostToolBatch` после разрешения всего параллельного batch до следующего model request, с `tool_calls` и `additionalContext`; фактическая минимальная версия и запуск 2.1.332 не квалифицированы. [Поведение onFailure](https://code.claude.com/docs/en/hooks#block-the-action-when-a-hook-fails) документирует версии 2.1.295/2.1.328 и исключения Stop/background; [отдельный раздел Windows без Git Bash](https://code.claude.com/docs/en/hooks#failed-hooks-on-windows-without-git-bash) говорит, что ошибка shell-form PreToolUse, PermissionRequest и PreSkillShellCommand без явного поля может блокировать действие. Локальный запуск Claude Code 2.1.332 подтвердил PostToolUse additionalContext и Stop response, но не PostToolBatch или failure/timeout policy.
- Codex hooks: [официальная документация](https://developers.openai.com/codex/hooks/) перенаправляет на актуальную страницу Learn. В ней перечислены нативные Stop, SessionStart и PreCompact; `PostToolBatch` не перечислен. Поведение не запускалось в доступной среде.
- OpenCode: [официальный Server API](https://opencode.ai/docs/api) документирует prompt/interrupt и `session.idle`; этот event не является synchronous Stop hook. Документация сверена 2026-12-01; поведение не проверено запуском.
- Antigravity hooks: [официальная документация](https://antigravity.google/docs/hooks) описывает Stop decision и timeout по умолчанию 30 секунд; failure semantics и реальный CLI не проверены запуском.

## Приёмка

- Знание пути чужого runtime socket не даёт доступа: чужой или отозванный Attempt credential отвергается; подмена Task/gen в payload не даёт чужих полномочий.
- На настоящем Claude Code красные проверки/отсутствующая Note возвращают исполнителя до трёх Stop-блокировок, четвёртый вызов отпускает его detector-у; F/K progress сбрасывает счётчик по контракту task-controller.
- Проверены delivery next-turn, current-turn capability, ACK boundary, lost reply и fallback; потерянный ACK не выдаётся за applied и не создаёт дубликат.
- SessionStart(compact) отдаёт текущую ревизию и остаток работы; для остальных адаптеров capability включается только после version-specific прогона.
- Если Stop hook пропал, его config/version изменился или `turn_end` не имеет соответствующей hook invocation, runtime пишет `hook_missing`, восстанавливает hook config и повторяет doctor; при повторе ставит Hold(version) и не делает вид, что барьер продолжает работать.
- `PostToolBatch` включается только для Claude версии, отдельно закреплённой и проверенной по `tool_calls` payload и размерным ограничениям; для Codex он не объявляется native capability.
- Поведение failure/timeout проверено на версии каждого включённого hook. Неподтверждённая onFailure capability не записывается в конфиг и не считается барьером.
- На стенде с 10 одновременно работающими агентами измеряются задержка и потеря/очередь событий hook относительно записанного baseline этапа 8. Десятикратный прирост throughput не является критерием; оптимизацию постоянным соединением выбирают по измеренному bottleneck.

**Зависит от.** [runtime.md](runtime.md), [task-controller.md](task-controller.md), [automata.md](automata.md), [core.md](core.md), [plugins/README.md](plugins/README.md), [security.md](security.md).

**Этап.** [Этап 8: хуки](../backlog.md#этап-8-хуки).

**Донор:** проверить текущую доставку/хуки и сопоставления событий до переноса: plugins/{claude,codex,opencode,antigravity}/src/{host.rs,events.rs}; upstream Codex hook schema; текущий Claude StopBlock counter и runtime socket entrypoints. Пути старых файлов не являются target modules.

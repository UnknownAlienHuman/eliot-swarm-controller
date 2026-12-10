# Нативный адаптер Muse Code (MSP)

Отдельный вариант через Gadget SDK/Home Link — это чат и устройство, не этот MSP harness; см. [оценку Gadget SDK](muse-gadget.md).

**Зачем.** Подключить локальный Muse Code через его MSP JSON-RPC протокол по stdio. Это отдельный harness, не ACP и не hosted cloud agent.

**Владеет.** MSP session lifecycle, native turn ids, cursor-based view events, bounded readback, resume preflight и перевод native errors/events в Runtime, Delivery и Attempt.

**Вход/выход.** Общий контракт [README.md](README.md): describe, start, send, cancel, status и events.put. MSP принимает JSON-RPC-команды; event stream сообщает terminal turn outcomes. Runtime kind = local.

**Статус проверки.** Windows, 03–04.12.2026, Muse Code `1.4.25-R9361.1`, селектор `muse-spark-1.3-contributor`. Проверены обычный чат через native login, принятие исходного Runtime после принудительной остановки демона, interrupt, stop и resume сохранённой сессии. Отдельный прогон на `8ad250b96` подтвердил сверку потерянного ответа `turn/start`. На `1fffc6343` проверены Task Attempt, доставка, interrupt, stop и resume для профиля `danger-full-access` с `allowAll` на приватном Git-проекте.

## Схема и операции

- initialize {clientInfo, capabilities} → {grantedCapabilities, schemaFingerprint}. Сохраняется версия хоста и его schema fingerprint.
- session/start {commandId, workspaceRoot?, approvalMode?} → sessionId. commandId генерирует вызывающая сторона до отправки; потерянный ответ не позволяет автоматически создать вторую session.
- session/resume {commandId, sessionId, modelId?, excludeItems?} → session, history mode, pending request ids, viewCursor. До вызова выполняется readback/preflight точной сессии; новая генерация получает только сохранённую историю, не публикует старые элементы как новые сообщения.
- turn/start {commandId, sessionId, input, ifBusy, reasoningEffort?} → {commandId, disposition, startedNewTurn, status, turnId}. Durable Envelope id связывается с caller-minted commandId.
- turn/steer {commandId, sessionId, expectedTurnId, input} → result with absorbed turnId. Пара sessionId/expectedTurnId обязательна, чтобы поздний steer не попал в следующий ход.
- turn/cancel {commandId, sessionId, turnId} → admission response. Terminal turn/completed и дочитанный view stream устанавливают исход хода; completed/failed не переименовываются в cancelled. Для mode=stop дополнительно подтверждается выход принадлежащих runtime процессов/custody; terminal turn сам по себе не освобождает Workspace.
- view/page и view/readback читают события после сохранённого cursor. Уникальность события и source receipt связывают event stream с commit-before-ack.
- Retained Task corrections travel as text parts in the original scoped turn/start. An exact native start retains the turn fact and correction receipt together in the Task Runtime journal. After a lost response, the adapter reads the original session and command ID. An unresolved read leaves the input pending.
- item/readOutput — read-only запрос диапазона stored output; maximum page size 6 MiB. Сохраняются только безопасные content headers/пути, не полный body инструмента.
- approval/request и userInput/request сохраняют точные session/turn/request id и предложенные choices. Если запрос действительно ждёт человека, Task получает blocked:permission/owner, а владелец отвечает через существующий native reply bridge; разрешённое native policy действие не получает второго Swarm approval. Ответ допускает только предложенные варианты, все обязательные вопросы и one-shot reply. Capability объявляется после квалификации этой схемы; неподдержанный запрос получает явный unsupported, а не поддельное одобрение или молчаливый отказ всей сессии.

## Инварианты и отказы

- A mismatched ordinary `item/started` or `item/completed` becomes an unclassified observation only after an exact terminal receipt for its owned session and turn. Muse uses the last settled turn or bounded `view/page` readback that stops once it finds the receipt. An unexplained turn mismatch gaps the source.
- Коррелированное turn/completed подтверждает завершение native хода и при новом значении открытого terminal enum. Нераспознанный результат сохраняется как unknown, без success или подтверждённой отмены. Live stream и чтение сохранённого события используют одно правило. Завершение Task определяется её результатом; выход процесса подтверждается отдельно. Неполная история или несвязанное событие не доказывают завершения. Живой путь и восстановление используют один разбор точного `turn/completed`. Старый сводный `lastTurn` остаётся доказательством только для известных значений и строго совпадающего хода; неизвестный тег сам по себе не подтверждает завершение.
- Повтор commandId допустим только для MSP write, который гарантирует дедупликацию по тому же id и тому же смыслу. Потерянный ответ иначе даёт Delivery unknown, не новую команду.
- При resume проверяются retained session identity, workspace scope, active turn и состояние view. Несовпадение/неполный readback прекращает запуск до любого нового turn.
- Общая реализация Agent/Task lifecycle не требует общего native процесса. Process environment содержит identity исполнения; разные Attempt не объединяются по одному account/workspace. Совместное использование host должно сохранять effective config, native scope и правильную identity всех CLI/MCP вызовов. Новый pool не является условием P8c.
- Native cursor repair и downstream подписка имеют разные обязанности. Пропуск native фактов восстанавливается ограниченным чтением в существующий source intake; UI stream не подтверждает сохранение фактов в Store. Текущие Runtime journal и commit-before-ack остаются единственным владельцем доставки, без второго SDK session loop или UI outbox.
- Явный modelId передаётся native admission без подмены fallback-моделью; отсутствие его строки в каталоге само по себе не означает отказ провайдера. Текущий адаптер допускает такой selector, затем сверяет effective session/model evidence. Для выбора default без modelId нужен пригодный default catalog; пустой каталог не выдумывает модель. Ошибка чтения каталога и отсутствие строки — разные исходы.
- Ошибка провайдера кодируется по структурированному MSP/RPC error kind/code. Только текст «API error 429» даёт Stop reason = provider_hint; автоматический quota Hold возможен лишь по структурированному ограничению.
- Credential content и token значения не читаются и не экспортируются. Полученный от host auth state не доказывает валидность credential; реальная операция может завершиться auth error.
- Native workflow-child facts связываются с родительскими Attempt/session/turn и source receipt; поздний child не возрождает отозванного родителя. Они наблюдаются в parent Runtime/custody по [runtime.md](../runtime.md), не становятся второй моделью Swarm Task. Дедупликация учитывает полный method/cursor/item/revision/turn, а не один cursor. Потеря projection фиксируется и требует readback до нового send.
- Model-hold revision/settings и allowance path identity переносятся только как метаданные квалифицированного native quota readback; отсутствие такого readback даёт unknown. Они не дают права читать credential content или создавать Hold по тексту.

## Пределы

- MSP frame и общий plugin frame подчиняются пределам [README.md](README.md): максимум 8 МиБ от плагина, 1 МиБ от демона. Oversized output readback режется на страницы не более 6 МиБ.
- Native commandId — UUIDv7 в формате хоста. Пределы RPC и потери демона, очередь сообщений и наблюдение за прогрессом хода наследуются от [runtime.md](../runtime.md).
- Незнакомые дополнительные поля schema могут игнорироваться только при additive-optional изменении. Неизвестная семантика обязательного поля, write operation или terminal status блокирует соответствующую capability.

## Внешние факты и текущая квалификация

**Сверка 09.12.2026.** Официальный MSP/Rust SDK source 1.4.28 опубликован 08.12.2026. Wire envelope version 1 не означает завершённую стабилизацию протокола: MSP ещё до 1.0. Compatibility guide различает additive fingerprint mismatch и объявленные non-additive изменения по compatibilityEpoch; native changelog перечисляет исключения, включая session/delete. Новый optional member или fingerprint сам по себе не должен останавливать известный путь. Изменённый обязательный контракт затронутой операции требует обновления адаптера. Отсутствие epoch в прежнем host не считается нулём и не подтверждает совместимость неизвестной операции.

Текущий адаптер использует собственные DTO поверх общего Rust stdio transport. Task использует общий `peer::task_source` для публикации и ожидания ACK. При закрытии канала неподтверждённые записи остаются в журнале; пустой журнал подтверждает завершение доставки. Применять только нужные поддерживаемые wire types, если это уменьшает сопровождение; копирование всего generated schema или SDK model/session loop не является сокращением. Успешная работа на SDK/source 1.4.28 в этом аудите не проверялась; прежние результаты ниже сохраняют свои версии.

Проводные DTO построены по JSON schema, экспортированной командой muse schema generate-json-schema из Muse Code 1.4.0-R4161.1 (bundle fingerprint sha256:36466f63…0d3d7f). Read-only сравнение с экспортом 1.4.20-R8619.1 от 2026-11-14 показало, что смоделированные формы неизменны или имеют только новые optional поля; у экспорта 1.4.20 нет fingerprint field. Это проверка схемы, не live-совместимость.

Live stdio probe на Muse Code 1.4.20-R8619.1 вернул пустой bundledCatalog; exact-model lookup отказал до session/start. Результат — безопасный отказ, но успешный live launch/resume/turn на этой версии не подтверждён. Пара @muse-code/sdk и версия Muse Code из прежней заметки не является целевой зависимостью: этот адаптер реализует MSP поверх JSON-RPC и не копирует SDK код.

Task route doctor использует минимум `1.4.25` и связывает решение с выбранным исполняемым файлом и принятой ревизией `ProcessProfile`. Сравнение принимает суффикс выпуска Muse `-R<build>.<revision>` на пороге версии и сохраняет полный номер сборки при сверке.

В приватном запуске `8ad250b96` doctor связал этот выпуск с путём `muse-bin-1.4.25-R9361.1.exe` и принятой ревизией профиля. Обычный чат завершил ход с настроенным селектором. Muse сообщил fingerprint `sha256:6bf518067b065a503ea7d4f081a44fc056b532cf4b362a1894024863b25fb2aa`. Провайдер не указал имя модели в ответе. В отдельном запуске диагностический посредник скрыл один успешный ответ настоящего Muse на `turn/start`. Один `view/page` подтвердил тот же session, command и turn ID. Swarm записал один завершённый ход в исходном AgentGeneration и не отправил второй `turn/start`. Остановка этого запуска подтвердила выход Runtime, Muse и наблюдаемых потомков.

Подготовка Task Attempt использует его собственный источник событий. Прямой MSP-прогон на `1.4.25-R9361.1` от 04.12.2026 сохранил native login. Хост открыл сессию с опущенным `config`, с пустым `config` и с пустым `config.mcpServers`. Минимальная и полная записи stdio вернули `-32603` с `data.reason = session_mcp_base_unavailable`. С приватным корнем настроек без native login тот же хост принял запись stdio и показал её в `mcpServer/list`.

Task и обычный чат наследуют нативную конфигурацию MCP при `session/start` и `session/resume`. Task использует scoped Swarm CLI из нативной оболочки. Учётные данные Attempt и привязка к каталогу выдавшего демона поступают в окружение его хоста. Начальный ввод указывает точный исполняемый файл CLI и stdio-вызов `mcp --require-attempt` для методов без подкоманды. Профиль без разрешения передавать identity в оболочку отклоняет Task до запуска. Настроенные разрешения Muse определяют доступ оболочки.

В прогоне Task doctor связал точный исполняемый файл и принятую ревизию профиля. Executor отправил `task.note` через scoped CLI, а в отдельном прогоне — через scoped stdio. Сверка interrupt по исходному id операции подтвердила исход `interrupted` для захваченного native turn. Stop подтвердил выход Runtime и Muse, а resume сохранил исходный Attempt и native session и доставил новый ход продолжения. `task.done` через scoped CLI завершил Task. Прямой вызов оболочки с `workspace-write` на этом Windows-хосте завершился ошибкой инструмента. Операции планирования и вердикта в этих прогонах не вызывались.

Трасса LLDB на `bdcbd4f33` показала первое расхождение после принятия Runtime. При чтении нативного кадра Runtime попытался записать диагностическую строку в stderr, чей читатель завершился вместе с прежним демоном. Rust вызвал панику, повторная запись в panic hook вызвала вторую панику и Windows fail-fast `0xc0000409`, подтип 7. После `5aacdc6a2` обе диагностические записи допускают потерю канала. В приватном прогоне исходные Runtime и Muse сохранили PID и время создания, новый демон записал одно `agent.runtime_adopted` для первоначального AgentGeneration и операции запуска, а исходный native turn дал один `turn.completed`. Interrupt подтвердил native status `cancelled`, stop подтвердил выход обоих процессов, resume в поколении 2 продолжил ту же сохранённую native session.

## Приёмка

- Doctor фиксирует выпуск, wire version, fingerprint, доступный compatibilityEpoch и capability set. Additive несовпадение остаётся диагностикой; неподдержанный обязательный контракт закрывает затронутую операцию. Запускная квалификация сохраняет точный бинарник и модель/провайдера.
- На настоящей поддерживаемой версии проверены create, exact model lookup, send, stream readback, cancel confirmation и resume preflight.
- Потерянный ответ не создаёт вторую session/turn; старые event pages не повторно превращаются в новые действия.
- Неизвестный terminal status, неполный readback и ещё не разрешённый permission request не позволяют результату пройти как successful. Подтверждённый native ответ возобновляет тот же Attempt без повторного разрешения Swarm.
- В журнале не появляются credential values и full tool output; output page не превышает 6 MiB.

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [core.md](../core.md), [routing.md](../routing.md), [security.md](../security.md), [hooks.md](../hooks.md).

**Этап.** [Этап 12: вторая волна, эксплуатация и сокращение](../../backlog.md#этап-12-вторая-волна-эксплуатация-и-сокращение).

**Донор:** сверить MSP host, native DTOs, session start/resume preflight, view event handling, provider error mapping и stored output readback в plugins/muse/src/{host.rs,native/types.rs,native/client.rs,native/requests.rs,events/}, порог Muse в plugins/muse/src/capabilities.rs, сравнение версий в crates/eliot-daemon/src/harness_capabilities.rs и решение doctor в crates/eliot-daemon/src/router/catalog.rs. Окружение Attempt в `plugins/muse/src/host.rs:877`, подсказка CLI в `plugins/muse/src/host/task.rs:279`. Записи stderr в `crates/eliot-plugin/src/debug.rs:107` и `crates/eliot-daemon/src/crash.rs:339`. [MSP session/start](https://meta-models.github.io/muse-code-sdk/1.4/generated/msp/methods/session-start/), [настройки MCP](https://meta-models.github.io/muse-code-sdk/1.4/guides/extend/mcp-servers/). Upstream 09.12.2026: [Rust SDK 1.4.28 source](https://github.com/meta-models/muse-code-sdk/tree/98e9647d51652e3cc0a8cffc28b360617f14fe2c), [Compatibility](https://meta-models.github.io/muse-code-sdk/1.4/compatibility/), [protocol changelog](https://meta-models.github.io/muse-code-sdk/1.4/generated/changelog/).

# Общий ACP-адаптер

**Зачем.** Базовый адаптер для локальных харнессов, реализующих Agent Client Protocol (ACP): создание сессии, отправка prompt, отмена и продолжение сессии.

**Владеет.** Переводом команд runtime в ACP-сообщения; согласованием session capabilities; преобразованием ACP-событий и ошибок в общие события runtime.

**Вход.** Общий контракт плагина из [README.md](README.md): describe, start, send(envelope), cancel, status.

**Выход.** ACP session id, turn events, delivery result, stopped confirmation, общий error.

**Статус проверки.** Сверка 10.12.2026: [schema v1 1.37.0](https://github.com/agentclientprotocol/agent-client-protocol/releases/tag/schema-v1.37.0) и [v2 2.0.0-beta.6](https://github.com/agentclientprotocol/agent-client-protocol/releases/tag/schema-v2.0.0-beta.6), опубликованные 09.12.2026; v2 остаётся Preview. Это версии schema packages, не значение wire protocolVersion и не версия Rust SDK. Действующий Antigravity использует ACP v1; его запускные результаты — в [Antigravity](antigravity.md). Новый v2 этим чтением не квалифицирован.

## Контракт API

- One ACP v1 driver serves every ACP harness: `eliot_plugin::acp` (session setup and resume, ordered prompt fences, permission bridge, cancel, configure, Task source, host RPC, capability probe). A harness contributes only an `AcpVendor`: names, its launch plan, the native vocabulary settings read at initialize, optional command hooks and read-only side commands. Vendors: [Antigravity](antigravity.md), [Qwen Code](qwen-code.md).
- describe сообщает фактическую версию ACP и только объявленные сервером возможности: resume, loadSession, hooks/steer, если они реально доступны.
- start создаёт ACP session и возвращает session_id. Первый durable Envelope становится session/prompt.
- Базовый ACP v1 не задаёт универсального steer для работающего хода. Vendor может поддерживать такой ввод отдельным соглашением: Antigravity документирует повторный prompt во время работы. Это возможность его адаптера, которую нельзя автоматически объявлять для любого ACP peer.
- Общий журнал Runtime принимает сообщения и завершение хода без демона. Подтверждения Store ждёт ответ на SEND, а не чтение ACP.
- cancel отправляет session/cancel. В ACP v1 это уведомление; отмена хода подтверждена только результатом исходного prompt с stopReason = cancelled. Это turn_end(interrupted), а не смерть Runtime. При mode=stop дополнительно нужны завершение принадлежащего Swarm процесса/custody и дочитанный stream; только тогда выдаётся stopped и можно освобождать Workspace.
- resume разрешён лишь при sessionCapabilities.resume. session/load разрешён лишь при loadSession. Отсутствие capability — явный unsupported и повод для doctor, если route требует продолжение.
- ACP initialization and model discovery are capability/selector reads, not sign-in prechecks. A local adapter must not reject start or resume based on a separate login-status probe; native authentication errors remain native operation outcomes.
- ACP v2 меняет смысл операций: ответ session/prompt подтверждает приём; завершение foreground work приходит как state_update с idle. session/cancel становится запросом; session/load заменяется session/resume с replayFrom. Окончание replay обозначается replay_complete. Initialize использует два общих поля: capabilities и обязательное info. Простая замена номера на 2 несовместима с обработкой v1.
- Для текущего v1 сохраняются его формы initialize, load/resume и terminal response. Поддержку v2 добавлять только для реального потребителя отдельным переводом согласованного протокола; не создавать второй Runtime, журнал или очередь. При v2 idle завершает foreground work даже с неизвестной причиной, но не доказывает success, отмену или выход процесса. Native cursor хранится отдельно от Store cursor.
- В свежих schemas стабилизирован optional session title. Он остаётся клиентской metadata и не влияет на запуск Task. Для будущего v2 decoder поля `usage_update.used` и `size` в beta.6 имеют patch-семантику: отсутствие сохраняет значение, null очищает, значение заменяет. В v1 поведение не меняется. Источники: [title](https://github.com/agentclientprotocol/agent-client-protocol/pull/3090), [usage patch](https://github.com/agentclientprotocol/agent-client-protocol/pull/3091).

## Инварианты

- ACP v1 не обещает steer или hook stop. Interrupt текущего prompt выполняется session/cancel с описанным выше подтверждением; принудительная остановка локального процесса принадлежит runtime/custody.
- Недоставленное сообщение остаётся durable в общей очереди; отсутствие текущего хода означает queue-next-turn, а не ложное applied.
- Плагин использует собственный retry только для безопасного запроса API; повтор durable Envelope подчиняется автомату Delivery в [automata.md](../automata.md).
- События Gemini CLI, когда они поддерживаются конкретной версией, адаптируются к общей схеме hook: AfterTool может дать additionalContext, BeforeModel — изменить вход, AfterAgent — вернуть причину продолжения. Это capability отдельного харнесса, не часть ACP.

## Пределы и отказы

- Общие пределы кадра: 8 МиБ от плагина и 1 МиБ от демона; большие данные идут по ссылке на рабочий файл ([runtime.md](../runtime.md)).
- Неподдержанная операция или версия протокола — permanent/unsupported, без изменения внешней сессии.
- Ошибка JSON-RPC в ответе на session/prompt завершает ход как failed. Код, сообщение и данные после очистки попадают в native_error, лимит — в provider_restriction. Потеря ответа остаётся неизвестным исходом.
- Неизвестное значение capability не интерпретируется как true.

## Внешние факты и проверка

- [Миграция v1 → v2](https://agentclientprotocol.com/protocol/v2/migration), [v2 prompt lifecycle](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle) и [v1 schema changelog](https://github.com/agentclientprotocol/agent-client-protocol/blob/5f746c9c4f0dc048b05682a73cafd5083da5ef18/schema/v1/CHANGELOG.md), сверка 09.12.2026. В v1 session/load требует loadSession, session/resume — sessionCapabilities.resume. Несуществующий общий marker sessionCapabilities.load не подменяет loadSession.
- [Официальный Rust SDK](https://agentclientprotocol.com/libraries/rust) позволяет использовать поддерживаемые wire types/transport. Подключение оправдано удалением своей эквивалентной реализации; его process/session driver не добавляется поверх уже существующего владельца. Общий ACP transport уже существует, повторное извлечение того же механизма не нужно.
- Для подписок Google AI Pro и Ultra Google объявил замену Gemini CLI на Antigravity CLI с 2026-06-18; Enterprise Code Assist сохраняет Gemini CLI. Источник: https://developers.googleblog.com/an-important-update-transitioning-gemini-cli-to-antigravity-cli/, проверено 2026-12-01. Это не меняет общий ACP контракт.

## Приёмка

- На установленном харнессе capability negotiation совпадает с фактическими операциями; unsupported не маскируется.
- stopReason = cancelled подтверждает прерванный prompt; stopped локального Runtime требует также выхода процесса и его потомков.
- Повторная отправка после неизвестного исхода не создаёт второй ход.
- Для каждого поддерживаемого ACP-харнесса отдельно фиксируются версия, сценарии продолжения и фактический результат запуска.

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [hooks.md](../hooks.md).

**Этап.** [Stage 12](../../backlog.md#этап-12-вторая-волна-эксплуатация-и-сокращение) qualifies the existing Antigravity ACP route and extracts the common ACP behavior it needs. Stage 6 qualifies a second existing adapter on the shared Runtime. Antigravity already owns its ACP initialization, session load and capability checks.

**Донор:** при извлечении адаптерного поведения сверить ACP-пути Gemini и Antigravity и capability-гейтинг: plugins/antigravity/src/profile.rs; Gemini CLI upstream client.ts и config.ts; реализации ACP-сессии в текущих vendor-плагинах. Эти пути не являются целевой схемой. Stage 6 source anchors at the opening base are `plugins/antigravity/src/session.rs:322`, `plugins/antigravity/src/session.rs:373`, `plugins/antigravity/src/profile.rs:416`.

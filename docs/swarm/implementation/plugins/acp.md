# Общий ACP-адаптер

**Зачем.** Базовый адаптер для локальных харнессов, реализующих Agent Client Protocol (ACP): создание сессии, отправка prompt, отмена и продолжение сессии.

**Владеет.** Переводом команд runtime в ACP-сообщения; согласованием session capabilities; преобразованием ACP-событий и ошибок в общие события runtime.

**Вход.** Общий контракт плагина из [README.md](README.md): describe, start, send(envelope), cancel, status.

**Выход.** ACP session id, turn events, delivery result, stopped confirmation, общий error.

**Статус проверки.** Документы ACP сверены 2026-12-01; ACP/Gemini CLI запуском в этой проверке не подтверждены.

## Контракт API

- describe сообщает фактическую версию ACP и только объявленные сервером возможности: resume, loadSession, hooks/steer, если они реально доступны.
- start создаёт ACP session и возвращает session_id. Первый durable Envelope становится session/prompt.
- send в ACP v1 добавляет сообщение следующим prompt. ACP v1 не имеет подтверждённого пути для ввода в уже работающий ход.
- cancel отправляет session/cancel. В ACP v1 это уведомление; отмена хода подтверждена только результатом исходного prompt с stopReason = cancelled. Это turn_end(interrupted), а не смерть Runtime. При mode=stop дополнительно нужны завершение принадлежащего Swarm процесса/custody и дочитанный stream; только тогда выдаётся stopped и можно освобождать Workspace.
- resume разрешён лишь при sessionCapabilities.resume. session/load разрешён лишь при loadSession. Отсутствие capability — явный unsupported и повод для doctor, если route требует продолжение.
- ACP initialization and model discovery are capability/selector reads, not sign-in prechecks. A local adapter must not reject start or resume based on a separate login-status probe; native authentication errors remain native operation outcomes.
- ACP v2 может дать текущий ход, но его статус Preview, дата/метка Preview и поведение resume с replayFrom не подтверждены по доступной проверке 2026-12-01. До повторной сверки адаптер не объявляет эти возможности.

## Инварианты

- ACP v1 не обещает steer или hook stop. Interrupt текущего prompt выполняется session/cancel с описанным выше подтверждением; принудительная остановка локального процесса принадлежит runtime/custody.
- Недоставленное сообщение остаётся durable в общей очереди; отсутствие текущего хода означает queue-next-turn, а не ложное applied.
- Плагин использует собственный retry только для безопасного запроса API; повтор durable Envelope подчиняется автомату Delivery в [automata.md](../automata.md).
- События Gemini CLI, когда они поддерживаются конкретной версией, адаптируются к общей схеме hook: AfterTool может дать additionalContext, BeforeModel — изменить вход, AfterAgent — вернуть причину продолжения. Это capability отдельного харнесса, не часть ACP.

## Пределы и отказы

- Общие пределы кадра: 8 МиБ от плагина и 1 МиБ от демона; большие данные идут по ссылке на рабочий файл ([runtime.md](../runtime.md)).
- Неподдержанная операция или версия протокола — permanent/unsupported, без изменения внешней сессии.
- Потеря ответа после session/prompt или session/cancel — effect unknown; сначала читается состояние сессии, если API его даёт, иначе автоматического повтора нет.
- Неизвестное значение capability не интерпретируется как true.

## Внешние факты и проверка

- В документации ACP session setup указано, что session/load зависит от loadSession, а session/resume — от sessionCapabilities.resume; RFD о resume помечен Completed 2026-04-22. Источники: https://agentclientprotocol.com/protocol/session-setup и https://agentclientprotocol.com/rfds/session-resume, сверка 2026-12-01; запуском не проверено.
- Для подписок Google AI Pro и Ultra Google объявил замену Gemini CLI на Antigravity CLI с 2026-06-18; Enterprise Code Assist сохраняет Gemini CLI. Источник: https://developers.googleblog.com/an-important-update-transitioning-gemini-cli-to-antigravity-cli/, проверено 2026-12-01. Это не меняет общий ACP контракт.

## Приёмка

- На установленном харнессе capability negotiation совпадает с фактическими операциями; unsupported не маскируется.
- stopReason = cancelled подтверждает прерванный prompt; stopped локального Runtime требует также выхода процесса и его потомков.
- Повторная отправка после неизвестного исхода не создаёт второй ход.
- Для каждого поддерживаемого ACP-харнесса отдельно фиксируются версия, сценарии продолжения и фактический результат запуска.

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [hooks.md](../hooks.md).

**Этап.** [Stage 12](../../backlog.md#этап-12-вторая-волна-эксплуатация-и-сокращение) qualifies the existing Antigravity ACP route and extracts the common ACP behavior it needs. Stage 6 qualifies a second existing adapter on the shared Runtime. Antigravity already owns its ACP initialization, session load and capability checks.

**Донор:** при извлечении адаптерного поведения сверить ACP-пути Gemini и Antigravity и capability-гейтинг: plugins/antigravity/src/profile.rs; Gemini CLI upstream client.ts и config.ts; реализации ACP-сессии в текущих vendor-плагинах. Эти пути не являются целевой схемой. Stage 6 source anchors at the opening base are `plugins/antigravity/src/session.rs:322`, `plugins/antigravity/src/session.rs:373`, `plugins/antigravity/src/profile.rs:416`.

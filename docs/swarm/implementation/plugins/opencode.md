# Нативный адаптер OpenCode

**Зачем.** Использует HTTP/SSE сервер OpenCode для локальной сессии и доставляет сообщения через его prompt API. Нужен адаптер, потому что доставку, interrupt и состояние серверной сессии нельзя полностью выразить через ACP v1.

**Владеет.** HTTP/SSE клиентом, session id, настройкой prompt delivery, преобразованием серверных событий и ошибками в общий протокол runtime.

**Вход/выход.** Общие команды из [README.md](README.md). Целевые операции: POST prompt для сессии, POST interrupt для текущего хода; результат отправки подтверждается только ответом API или чтением сессии.

**Статус проверки.** OpenCode server/plugin docs сверены 2026-12-01, частично; настоящий server и его failure paths не запускались.

## Контракт API

- describe объявляет start, send, interrupt, status и resume только если закреплённая версия server API их поддерживает.
- start создаёт/подбирает session и сохраняет native session id в Runtime.
- send переводит Envelope в prompt payload. Если установленная версия явно поддерживает steer для активного хода и queue для следующего, адаптер выбирает это по состоянию сессии. Неизвестное значение или неоднозначное подтверждение не считается applied.
- cancel при отзыве задачи сначала фиксирует новое поколение/отзыв в Store, затем вызывает interrupt. Поздний prompt, hook или event от старого поколения не может вернуть задачу в работу.
- Экспериментальный idle hook не является средством остановки или обязательной доставки. OpenCode server docs не перечисляют session.idle/experimental.idle как поддержанные события; адаптер не включает их в capabilities без отдельной проверки.
- Если idle hook был включён экспериментально, для явного Stop он отвечает пусто после interrupt/revoke; он не создаёт синтетический prompt, способный перезапустить остановленную сессию.

## Инварианты, пределы и отказы

- Вызов prompt без доступного idempotency key подчиняется автомату Delivery. При потерянном ответе исход unknown; автоматического второго prompt нет.
- Только ответ HTTP/RPC с проверенным структурным статусом может поставить Hold. Ошибка только текстом может дать Stop reason = provider_hint, не Hold.
- Сессия и очередь prompt принадлежат server API. Поведение при рестарте сервера не предполагается; после reconnect адаптер сначала читает status/session state.
- Общие пределы кадров и runtime deadlines: [runtime.md](../runtime.md). Hook timeout и его fail-open путь: [hooks.md](../hooks.md).
- Local provider сохраняет проверку provider/model id, явного URL и имён передаваемого env; config headers сравниваются по digest без экспорта значений. Permission/form replies привязаны к session/turn и предложенным choices, применяются один раз. Неизвестный MCP status не равен connected, неизвестный context limit не равен нулю. Владельческие native approvals и tools проходят обычный native путь без второго Swarm разрешения.

## Внешние факты и проверка

- Официальный адрес [server](https://opencode.ai/docs/server/) перенаправляет на [API](https://opencode.ai/docs/api), где 2026-12-01 повторно проверены POST /api/session/{sessionID}/prompt и POST /api/session/{sessionID}/interrupt. Prompt возвращается после постановки ввода в очередь; завершение читается по session.execution events/wait и сообщениям сессии. Названия старого v1 /message или /abort нельзя смешивать с этой экспериментальной схемой. Версия установленного server и схема закрепляются при квалификации; запросы здесь не запускались.
- В документации plugin server не найден idle/session.idle/experimental.idle event. Источник: https://opencode.ai/docs/build/plugins/server/, сверено 2026-12-01; отсутствие в перечне не доказывает отсутствие экспериментального API.
- Маршруты сервера экспериментальны; фактическое продолжение осиротевшего хода и restart recovery не подтверждены настоящим сервером.

## Приёмка

- На закреплённой версии проверены prompt queue/steer, interrupt, reconnect, status и поведение при неизвестном ответе.
- Отмена задачи отзывает поколение до interrupt; старое событие не возобновляет session.
- Потерянный ответ на prompt не создаёт дубль; если нет надёжного чтения состояния, оператор получает unknown.
- Idle hook не используется для enforce stop; если он включён для UX, failure/timeout отдельно квалифицированы по версии.

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [hooks.md](../hooks.md), [routing.md](../routing.md).

**Этапы.** [Stage 6](../../backlog.md#этап-6-runtime-агента-и-служба-ос) uses OpenCode as the second adapter and reuses its bounded prompt, interrupt and retained-session readback. Qualification covers each ExecutionScope on the installed version. [Stage 8](../../backlog.md#этап-8-хуки) covers hooks.

**Донор:** текущие локальные API mapping и SSE живут в plugins/opencode/src/{host.rs,native/client.rs,native/requests.rs,native/server.rs,native/sse.rs,native/eliot-context.ts}. Переносить проверенные transport/receipt механизмы после сверки установленной схемы. Внутренние TypeScript-модули upstream OpenCode не являются файлами этого репозитория или стабильным публичным контрактом; server restart recovery требует отдельной квалификации. Stage 6 source anchors at the opening base are `plugins/opencode/src/host.rs:1744`, `plugins/opencode/src/host.rs:1918`, `plugins/opencode/src/native/client.rs:590`, `plugins/opencode/src/native/client.rs:647`.

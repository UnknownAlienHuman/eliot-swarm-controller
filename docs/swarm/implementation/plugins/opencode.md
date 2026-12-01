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

## Внешние факты и проверка

- В документации OpenCode server описаны POST /api/session/{sessionID}/prompt и POST /api/session/{sessionID}/interrupt; в проверенном перечне interrupt, а не abort. Источник: https://opencode.ai/docs/server/, сверено 2026-12-01; документация частично прочитана, запросы не запускались.
- В документации plugin server не найден idle/session.idle/experimental.idle event. Источник: https://opencode.ai/docs/build/plugins/server/, сверено 2026-12-01; отсутствие в перечне не доказывает отсутствие экспериментального API.
- Маршруты сервера экспериментальны; фактическое продолжение осиротевшего хода и restart recovery не подтверждены настоящим сервером.

## Приёмка

- На закреплённой версии проверены prompt queue/steer, interrupt, reconnect, status и поведение при неизвестном ответе.
- Отмена задачи отзывает поколение до interrupt; старое событие не возобновляет session.
- Потерянный ответ на prompt не создаёт дубль; если нет надёжного чтения состояния, оператор получает unknown.
- Idle hook не используется для enforce stop; если он включён для UX, failure/timeout отдельно квалифицированы по версии.

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [hooks.md](../hooks.md), [routing.md](../routing.md).

**Этапы.** [Этап 6: Runtime агента и служба ОС](../../backlog.md#этап-6-runtime-агента-и-служба-ос); [этап 8: хуки](../../backlog.md#этап-8-хуки).

**Донор:** сверить текущие API mapping, prompt inbox, experimental hook и server restart logic перед переносом: plugins/opencode/src/{host.rs,session-inbox.ts,plugin/goal.ts,session/execution/restart.ts}; последнее поведение не считать стабильным контрактом без проверки установленной версии.

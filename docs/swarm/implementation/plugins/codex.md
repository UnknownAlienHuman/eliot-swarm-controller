# Нативный адаптер Codex app-server

[Общий интерфейс](README.md) ↔ [Codex app-server](https://developers.openai.com/codex/app-server/) (JSON-RPC, stdio).
Схема установленной версии: `codex app-server generate-json-schema --experimental --out DIR`.

## Контракт API

- Один процесс на Agent или Attempt. После `initialize` / `initialized` адаптер вызывает `thread/start` или `thread/resume`. Ответ задаёт thread, модель, effort, права и рабочую папку. Продолжение архивного thread требует явного `thread/unarchive`.
- Отправка — `turn/start`, уточнение — `turn/steer` с expectedTurnId, прерывание — `turn/interrupt`. Результат приходит в `turn/completed`. Для ручного сжатия `thread/compact/start` запускает отдельный ход, для автоматического достаточно события contextCompaction.
- Решения о командах, файлах и ответы на вопросы отправляются по ID серверного запроса. Инструменты, сообщения, предупреждения и расход переводятся в общие события. Дочерний thread регистрируется у непосредственного родителя; модель берётся из thread и `model/rerouted`.
- Метаданные — `model/list`, `config/read`, `thread/list`, `thread/read`. Вход, архивирование и удаление выполняет Codex.
- К `account/rateLimits/read` добавляем сводку и последние 31 день из `account/usage/read`: полная история превышает лимит ответа в 8 КиБ.

## Инварианты и отказы

Thread привязывается до разбора уведомлений resume, turn — до разбора событий отправки. При переподключении демона Runtime продолжает публикацию из журнала. Без Runtime демон читает `thread/turns/list` по ID хода или `clientUserMessageId` команды. Принятый ввод повторно не отправляется.

Профиль задаёт провайдера, права, инструкции и MCP. Секреты не попадают в аргументы или события. Task использует собственный MCP с `swarm_search` и `swarm_run`; идентификатор вызывающего — `tools/call.params._meta.threadId`, а не общий sessionId. См. [хуки](../hooks.md).

`model/list` сообщает доступные программы в `availableAccessPrograms.cyber`; выбор передаётся как `cyberAccessProgram`. Ошибка `cyberPolicy` означает отказ политики, а не сбой провайдера. Переключение маршрута решает [демон](../routing.md).

## Проверка

На частном стенде проверить диалог, продолжение после stop и Report Task с отправкой результата через MCP. [Настройки и запуск](../../../harnesses/codex.md).

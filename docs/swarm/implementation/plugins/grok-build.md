# Grok Build · xAI

[Общий ACP v1](acp.md), локальный процесс на поколение. Модели Grok относятся к семье `xai` для выбора ревьюера. Пример для автоматического ревью:

```toml
[profiles.grok-review]
harness = "grok-build"
model = "grok-4.7"
mode = "always-approve"
mcp = "minimal"
```

## Установка и вход

- `cmd` — нативный исполняемый файл; поиск `grok` на PATH и в `~/.grok/bin`, в Windows также `grok-native.exe` из [пакета npm](https://unpkg.com/@xai-official/grok@1.0.122/bin/grok-bootstrap.js). Запуск: `grok --no-auto-update agent --no-leader [--always-approve] stdio`. Флаг обновления относится к корневой команде, не к stdio.
- **Accounts / Inbox → Sign in** запускает `grok login` в Windows; `grok models` сообщает состояние входа. Нужен отдельный вход: Swarm задаёт всем этим процессам и читателям один `GROK_HOME` в каталоге данных Swarm, не читает и не копирует личные файлы входа.
- Только `mcp = "minimal"` (по умолчанию), без `mcp_allow`. В отдельном `GROK_HOME` файл `managed_config.toml` разрешает только `eliot-swarm` и отключает управляемые коннекторы. `GROK_MANAGED_CONFIG=false` не даёт параллельным процессам Grok удалить эту политику. ACP передаёт полномочия Agent или Attempt. Нативные подагенты разрешены; их вызовы не отличаются от вызовов родителя.

## Ход

- `initialize._meta.modelState` даёт каталог без сессии. После входа 1.0.122 показал `grok-4.7` (по умолчанию), `grok-4.7-build-fast`, `grok-4.6` (low/medium/high/xhigh) и `grok-4.5` (low/medium/high). Например, `model = "grok-4.6"` и `effort = "high"` применяются через `session/set_config_option` (`model`, `reasoning_effort`) после открытия или возобновления по тому же `sessionId`. Без выбора действуют значения сессии.
- `mode = "ask"` по умолчанию: запросы разрешения обрабатывает ACP, Task их отклоняет. `always-approve` включает одноимённый флаг Grok; это не песочница. Steer отправляет `_x.ai/interject`; ответ `queued` означает приём в очередь текущего хода, не прочтение моделью. Interrupt — `session/cancel`, stop завершает процесс. Расширение `x.ai/hooks` не совместимо с командным Stop hook адаптера, поэтому не зарегистрировано.
- `_x.ai/billing` читает расход включённых кредитов и срок сброса. Нет данных — не ноль. При ACP −32000 или HTTP 401 войдите снова. HTTP 403 — отказ запроса без блокировки входа. Для −32003 или 429 маркер `subscription:free-usage-exhausted` означает исчерпанную квоту, иначе ограничена частота. Дождитесь сброса или [смените маршрут](../routing.md).

## Источники

[Руководство Grok](https://docs.x.ai/build/overview), локальные главы `docs/user-guide` 01–02 (установка, вход), 09 (MCP policy), 14–15 (флаги, ACP и селекторы), 17 (сессии), 22 (разрешения), 26 (managed_mcps).
[Исходники](https://github.com/xai-org/grok-build/tree/main/crates/codegen): `xai-grok-pager/src/app/cli.rs`, `models.rs`; `xai-grok-shell/src/agent/mvp_agent/acp_agent.rs`, `extensions/{billing,interject}.rs`, `sampling/error.rs`; `xai-grok-cloud-config/src/managed_config/store.rs` (очистка политики). Параметры запуска, входа и методов — [harness.grok-build](../../../../plugins/grok-build/src/harness-defaults.toml).

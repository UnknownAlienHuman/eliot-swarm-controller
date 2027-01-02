# Индекс и навигация

> Документация Swarm собрана из целевой архитектуры v2.6 (27.11.2026). Этот индекс правится вручную (решение аудита 01.12.2026).

## Как пользоваться

1. Читай [ARCHITECTURE.md](ARCHITECTURE.md) один раз в начале разговора: суть, роли, правила, модель. Это минимум контекста.
2. Возьми рецепт для своего типа задачи ниже: 1–3 файла блока. Каждый файл начинается со шапки (зачем, владеет, вход, выход, инварианты, зависит от, статус) и дальше описывает целевой контракт. Пути старого кода допустимы в строке «Донор:» и конкретике этапа 0.
3. Ссылка «раздел N» в тексте — номер раздела v2.6; стрелка ↗ рядом ведёт туда, где он теперь. Раздел, разнесённый по нескольким файлам, — в карте разделов ниже.
4. Добавляешь зависимость, таблицу или модуль — сверься с направлением зависимостей в [ARCHITECTURE.md](ARCHITECTURE.md) и существующим кодом. Словарь целевых сущностей — [core.md](implementation/core.md#состояние-и-его-владельцы).
5. Бери первый открытый пункт [плана](backlog.md#текущий-порядок-работ) с выполненными зависимостями.
6. Остальное в `docs/` вне `docs/swarm/` (vision, architecture, decisions, spec, harnesses, reference) описывает **текущий** код до миграции. Где оно расходится с этими документами, правы эти документы; отменённые решения отмечены в `docs/decisions.md`. Контракт desktop — `docs/design/fluent-design-system.md`, он действует.

## Рецепт контекста задачи

Всегда плюс ARCHITECTURE.md. Берите файлы по обязанности; состояния и события задачи — в automata.md. Размеры контекста не фиксируются вручную, поскольку документы меняются.

| Задача | Файлы |
| --- | --- |
| Store: таблица, схема, admission, транзакция | [implementation/store.md](implementation/store.md), [implementation/core.md](implementation/core.md) |
| Переход задачи, детектор, разбор, учёт расхода, gate | [implementation/task-controller.md](implementation/task-controller.md), [implementation/automata.md](implementation/automata.md), [implementation/config.md](implementation/config.md) |
| Супервизия, захват, поколения, сверка | [implementation/daemon.md](implementation/daemon.md), [implementation/store.md](implementation/store.md) |
| Workspace, worktree, чистка | [implementation/workspace.md](implementation/workspace.md), [implementation/integrator.md](implementation/integrator.md) |
| Runtime агента, доставка сообщений | [implementation/runtime.md](implementation/runtime.md), [implementation/core.md](implementation/core.md) |
| Интегратор: merge, проверки, push, чистка | [implementation/integrator.md](implementation/integrator.md), [implementation/plugins/checks.md](implementation/plugins/checks.md), [implementation/plugins/github.md](implementation/plugins/github.md) |
| Хуки и доставка в ход | [implementation/hooks.md](implementation/hooks.md), [implementation/runtime.md](implementation/runtime.md), + плагин харнесса |
| Плагин харнесса X (новый или правка) | [implementation/plugins/README.md](implementation/plugins/README.md), implementation/plugins/<X>.md, [implementation/runtime.md](implementation/runtime.md) |
| Маршруты, квоты, ошибки провайдера, Hold | [implementation/routing.md](implementation/routing.md), + плагин харнесса |
| Облачный исполнитель | [implementation/plugins/cloud-agents.md](implementation/plugins/cloud-agents.md), [implementation/integrator.md](implementation/integrator.md), [implementation/plugins/github.md](implementation/plugins/github.md) |
| Удалённый MCP | [implementation/remote-mcp.md](implementation/remote-mcp.md), [implementation/cli-mcp.md](implementation/cli-mcp.md), [implementation/security.md](implementation/security.md) |
| Always ON менеджер: Muse Agent / ChatGPT Dot | [Вход и восстановление](implementation/remote-mcp.md#always-on-вход-менеджера-и-продолжение-задачи), [Home Link](implementation/plugins/muse-gadget.md), [Grant](implementation/config.md) |
| OpenPhoneUse: работа на Android, управление с телефона, проверка мобильного контента | [Роли и граница интеграции](implementation/remote-mcp.md#openphoneuse-работа-на-телефоне-и-управление-с-телефона) |
| Команда CLI или MCP, реестр | [implementation/cli-mcp.md](implementation/cli-mcp.md) |
| Секреты и права агентов | [implementation/security.md](implementation/security.md), [implementation/integrator.md](implementation/integrator.md) |
| Конфигурация конвейера (workflow, routes, triggers) | [implementation/config.md](implementation/config.md), [implementation/task-controller.md](implementation/task-controller.md) |
| Эксплуатация: наблюдение, учёт, диск, обновление | [implementation/operations.md](implementation/operations.md), [implementation/daemon.md](implementation/daemon.md) |
| Этап миграции | [implementation/migration.md](implementation/migration.md), [backlog.md](backlog.md) |
| Сквозной тест или поведение при сбое | [implementation/scenarios.md](implementation/scenarios.md), + файл блока |
| Решение по архитектуре, новый модуль или сущность | [implementation/decisions.md](implementation/decisions.md) |

## Файлы

| Файл | Что внутри |
| --- | --- |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Swarm: суть и правила |
| [backlog.md](backlog.md) | Единственный список статуса реализации |
| [implementation/automata.md](implementation/automata.md) | Состояния и события задачи |
| [implementation/cli-mcp.md](implementation/cli-mcp.md) | CLI-маршрутизатор, реестр, малый MCP, eliot-client |
| [implementation/config.md](implementation/config.md) | Конфигурация конвейера: workflow.toml, routes.toml, triggers.toml |
| [implementation/core.md](implementation/core.md) | Ядро: модель и сообщения (eliot-core) |
| [implementation/daemon.md](implementation/daemon.md) | Демон: супервизия, захват, сверка (eliot-daemon) |
| [implementation/decisions.md](implementation/decisions.md) | Правила и решения полностью |
| [implementation/hooks.md](implementation/hooks.md) | Hooks и injects: доставка, даже если агент не хочет |
| [implementation/integrator.md](implementation/integrator.md) | Интегратор: очередь merge, squash, push, чистка |
| [implementation/migration.md](implementation/migration.md) | Путь из текущего кода: этапы и удаления |
| [implementation/operations.md](implementation/operations.md) | Эксплуатация: наблюдение, учёт, диск, обновление |
| [implementation/plugins/README.md](implementation/plugins/README.md) | Плагины: общий контракт |
| [implementation/plugins/acp.md](implementation/plugins/acp.md) | Общий ACP-плагин (Gemini CLI, Goose и другие, первая волна) |
| [implementation/plugins/antigravity.md](implementation/plugins/antigravity.md) | Плагин Antigravity CLI (вторая волна) |
| [implementation/plugins/checks.md](implementation/plugins/checks.md) | Проверки и линтеры (cargo, clippy, тесты, любой CLI) |
| [implementation/plugins/claude-code.md](implementation/plugins/claude-code.md) | Плагин Claude Code (нативный, первая волна) |
| [implementation/plugins/cloud-agents.md](implementation/plugins/cloud-agents.md) | Облачные исполнители (cloud agent, вторая волна) |
| [implementation/plugins/codex.md](implementation/plugins/codex.md) | Плагин Codex (нативный, app-server, первая волна) |
| [implementation/plugins/github.md](implementation/plugins/github.md) | Forge-плагин GitHub |
| [implementation/plugins/muse-code.md](implementation/plugins/muse-code.md) | Тонкий мост Muse Code ACP к общему драйверу |
| [implementation/plugins/muse-agent.md](implementation/plugins/muse-agent.md) | Muse Agent забирает и сдаёт Task через локальную оболочку |
| [implementation/plugins/muse-gadget.md](implementation/plugins/muse-gadget.md) | Оценка Muse Gadget SDK/Home Link как отдельного chat/device пути, не harness |
| [implementation/plugins/notify.md](implementation/plugins/notify.md) | Плагин notify (уведомления владельцу) |
| [implementation/plugins/opencode.md](implementation/plugins/opencode.md) | Плагин OpenCode (нативный, первая волна) |
| [implementation/plugins/qwen-code.md](implementation/plugins/qwen-code.md) | Плагин Qwen Code |
| [implementation/plugins/grok-build.md](implementation/plugins/grok-build.md) | Grok Build (xAI): профиль, вход, MCP и лимиты |
| [implementation/remote-mcp.md](implementation/remote-mcp.md) | Удалённый MCP: внешний агент вызывает Swarm |
| [implementation/routing.md](implementation/routing.md) | Маршруты, провайдеры, квоты и Hold |
| [implementation/runtime.md](implementation/runtime.md) | Runtime агента и eliot-plugin |
| [implementation/scenarios.md](implementation/scenarios.md) | Сквозные сценарии отказов |
| [implementation/security.md](implementation/security.md) | Секреты, права агентов и полномочия |
| [implementation/store.md](implementation/store.md) | Store: единственная правда (eliot-store) |
| [implementation/task-controller.md](implementation/task-controller.md) | Task controller: цикл задачи до готовности |
| [implementation/workspace.md](implementation/workspace.md) | Workspace: рабочее дерево Agent, создание, продолжение, удаление |
| [tools/README.md](tools/README.md) | Инструменты проверок |
| `swarm-dev ratchet` | храповик: запрещённые рёбра крейтов |

## Карта разделов

Куда обращаться по историческому номеру v2.6. Это навигация, не требование дословно сохранять устаревший текст; исходная версия — в Git-истории.

| Раздел v2.6 | Где теперь |
| --- | --- |
| 1. Суть: конвейер, а не память | [implementation/decisions.md](implementation/decisions.md) (по нескольку строк: ARCHITECTURE, checks, README, notify, security) |
| 1а. Единая модель состояния и определений | [implementation/core.md](implementation/core.md) (по нескольку строк: routing, remote-mcp) |
| 2. Ядро: передача сообщений | [implementation/core.md](implementation/core.md), [implementation/store.md](implementation/store.md) |
| 3. Супервизия и восстановление | [implementation/daemon.md](implementation/daemon.md), [implementation/runtime.md](implementation/runtime.md) (по нескольку строк: notify, acp) |
| 4. Хранение: что где лежит | [implementation/store.md](implementation/store.md), [implementation/security.md](implementation/security.md), [implementation/config.md](implementation/config.md), [implementation/task-controller.md](implementation/task-controller.md), [implementation/plugins/claude-code.md](implementation/plugins/claude-code.md) (по нескольку строк: github, codex, hooks, opencode, checks, cloud-agents) |
| 5. Цикл задачи до готовности | [implementation/task-controller.md](implementation/task-controller.md) (по нескольку строк: claude-code) |
| 6. Интегратор: ветки, squash, merge, чистка | [implementation/integrator.md](implementation/integrator.md), [implementation/plugins/github.md](implementation/plugins/github.md) (по нескольку строк: checks) |
| 7. Смена провайдера и харнесса | [implementation/routing.md](implementation/routing.md) (по нескольку строк: muse-code, antigravity, claude-code) |
| 8. CLI-маршрутизатор и малый MCP | [implementation/cli-mcp.md](implementation/cli-mcp.md) (по нескольку строк: daemon) |
| 9. Hooks и injects: доставка, даже если агент не хочет | [implementation/hooks.md](implementation/hooks.md), [implementation/plugins/claude-code.md](implementation/plugins/claude-code.md), [implementation/plugins/opencode.md](implementation/plugins/opencode.md), [implementation/plugins/codex.md](implementation/plugins/codex.md), [implementation/plugins/acp.md](implementation/plugins/acp.md) |
| 10. Плагины | [implementation/config.md](implementation/config.md), [implementation/plugins/README.md](implementation/plugins/README.md), [implementation/runtime.md](implementation/runtime.md), [implementation/plugins/checks.md](implementation/plugins/checks.md), [implementation/plugins/cloud-agents.md](implementation/plugins/cloud-agents.md) (по нескольку строк: codex, acp, muse-code, github, notify, antigravity, claude-code) |
| 10а. Облачные агенты и удалённый MCP | [implementation/plugins/cloud-agents.md](implementation/plugins/cloud-agents.md), [implementation/remote-mcp.md](implementation/remote-mcp.md), [implementation/plugins/muse-code.md](implementation/plugins/muse-code.md) (по нескольку строк: github) |
| 11. Ручной и автоматический режим | [implementation/task-controller.md](implementation/task-controller.md) (по нескольку строк: config) |
| 11а. Эксплуатация и возвращённые возможности | [implementation/cli-mcp.md](implementation/cli-mcp.md) |
| — Команды владельца | [implementation/cli-mcp.md](implementation/cli-mcp.md) |
| — Права агентов и харнессов | [implementation/security.md](implementation/security.md) (по нескольку строк: claude-code, codex) |
| — Рамки протокола | [implementation/runtime.md](implementation/runtime.md) |
| — Квоты, маршруты и аккаунты | [implementation/routing.md](implementation/routing.md) (по нескольку строк: claude-code, muse-code, codex, antigravity) |
| — Харнессы: версии, вход, Muse и Antigravity | [implementation/plugins/README.md](implementation/plugins/README.md) (по нескольку строк: muse-code, antigravity, acp) |
| — Дочерние задачи и пробуждение | [implementation/task-controller.md](implementation/task-controller.md) |
| — Триггеры: расписание и события | [implementation/operations.md](implementation/operations.md) (по нескольку строк: config) |
| — Наблюдение и атрибуция | [implementation/operations.md](implementation/operations.md) |
| — Проекты и полномочия | [implementation/security.md](implementation/security.md) (по нескольку строк: config) |
| — Учёт, хранение и диск | [implementation/operations.md](implementation/operations.md) (по нескольку строк: store) |
| — Рестарт, обновление, откат, упаковка | [implementation/operations.md](implementation/operations.md) (по нескольку строк: github) |
| 12. Путь из текущего кода и что удаляется | [implementation/migration.md](implementation/migration.md), [implementation/store.md](implementation/store.md), [implementation/daemon.md](implementation/daemon.md), [implementation/task-controller.md](implementation/task-controller.md), [implementation/security.md](implementation/security.md), [implementation/integrator.md](implementation/integrator.md), [implementation/plugins/claude-code.md](implementation/plugins/claude-code.md), [implementation/cli-mcp.md](implementation/cli-mcp.md) (по нескольку строк: cloud-agents, hooks, runtime, github, remote-mcp, backlog) |
| 13. Принятые допущения | [implementation/decisions.md](implementation/decisions.md) (по нескольку строк: cloud-agents) |
| 13а. Что проверено запуском и что остаётся гипотезой | [implementation/plugins/claude-code.md](implementation/plugins/claude-code.md), [implementation/plugins/acp.md](implementation/plugins/acp.md) (по нескольку строк: cloud-agents, checks, opencode, remote-mcp, codex, antigravity) |
| 13б. Решения, которые меняют старые правила | [implementation/decisions.md](implementation/decisions.md), [implementation/plugins/cloud-agents.md](implementation/plugins/cloud-agents.md) |
| 14. Контракты | [implementation/automata.md](implementation/automata.md) |
| — Модули | [implementation/runtime.md](implementation/runtime.md), [implementation/cli-mcp.md](implementation/cli-mcp.md) (по нескольку строк: daemon, integrator, core, store) |
| — Конверт | [implementation/core.md](implementation/core.md) (по нескольку строк: integrator, automata) |
| — task.md | [implementation/automata.md](implementation/automata.md) (по нескольку строк: integrator) |
| — Состояние задачи (строка Task в Store) | [implementation/automata.md](implementation/automata.md) (по нескольку строк: integrator) |
| — События Task | [implementation/automata.md](implementation/automata.md) |
| — Переходы Task | [implementation/automata.md](implementation/automata.md), [implementation/integrator.md](implementation/integrator.md) (по нескольку строк: cloud-agents, runtime, core, config) |
| — Жизненные циклы остальных сущностей | [implementation/automata.md](implementation/automata.md), [implementation/plugins/cloud-agents.md](implementation/plugins/cloud-agents.md), [implementation/runtime.md](implementation/runtime.md), [implementation/integrator.md](implementation/integrator.md), [implementation/core.md](implementation/core.md) |
| — Проверка автоматов | [implementation/automata.md](implementation/automata.md) |
| — Запись реестра | [implementation/cli-mcp.md](implementation/cli-mcp.md) |
| — Протокол runtime агента (NDJSON по stdio и сокет) | [implementation/runtime.md](implementation/runtime.md) (по нескольку строк: hooks) |
| — API Store для задач и сообщений | [implementation/store.md](implementation/store.md) |
| — Журнал интегратора | [implementation/integrator.md](implementation/integrator.md) (по нескольку строк: automata, core, github) |
| — Stop (причина остановки) | [implementation/automata.md](implementation/automata.md) (по нескольку строк: integrator, core) |
| 14а. Граф: сущности, модули и правила против распада | [implementation/daemon.md](implementation/daemon.md) (по нескольку строк: remote-mcp, core) |
| 15. Сквозные сценарии: проверка v2.6 | [implementation/scenarios.md](implementation/scenarios.md) |
| Приложение В. Инструменты проверок | `swarm-dev ratchet` (по нескольку строк: README) |

# Индекс и навигация

> Документация Swarm собрана из [целевой архитектуры v2.6](archive/spec-v2.6.md) (27.11.2026). Этот индекс правится вручную (решение аудита 01.12.2026).

## Как пользоваться

1. Читай [ARCHITECTURE.md](ARCHITECTURE.md) один раз в начале разговора: суть, роли, правила, модель. Это минимум контекста.
2. Возьми рецепт для своего типа задачи ниже: 1–3 файла блока (контекст этапа в backlog.md — до 5). Каждый файл начинается со шапки (зачем, владеет, вход, выход, инварианты, зависит от, статус) и дальше описывает целевой контракт. Пути старого кода допустимы в строке «Донор:», карте и конкретике этапа 0.
3. Ссылка «раздел N» в тексте — номер раздела v2.6; стрелка ↗ рядом ведёт туда, где он теперь. Раздел, разнесённый по нескольким файлам, — в карте разделов ниже.
4. Добавляешь зависимость, таблицу или модуль — [GRAPH.md](GRAPH.md). Опираешься на механизм — метка в [STATUS.md](STATUS.md). Словарь целевых сущностей — [core.md](implementation/core.md#состояние-и-его-владельцы).
5. Причины решений, Pure Rust и бюджет — [PLAN.md](PLAN.md). Следующая задача реализации — первый допустимый незакрытый пункт [текущей очереди backlog](backlog.md#текущий-порядок-работ) с выполненными зависимостями; там же владельцы, удаляемые пути и приёмка. P1–P10 выполняются внутри явно открытого этапа 12; исторические результаты не сбрасываются. Трогаешь старый код — его судьба и этап в [code-map.toml](code-map.toml). Откуда правило работы агента — [RULES.md](RULES.md) (трассировка agent-development-automation).
6. [archive/](archive/HISTORY.md) — история версий, доноры, инвентаризация старой документации, полный текст спецификации v2.6 ([archive/spec-v2.6.md](archive/spec-v2.6.md)). Исполнителю не нужен.
7. Остальное в `docs/` вне `docs/swarm/` (vision, architecture, roadmap, decisions, spec, harnesses, reference) описывает **текущий** код до миграции. Где оно расходится с этими документами, правы эти документы; отменённые решения отмечены в `docs/decisions.md`. Контракт desktop — `docs/design/fluent-design-system.md`, он действует.

## Рецепт контекста задачи

Всегда плюс ARCHITECTURE.md. Берите файлы по обязанности; таблицы автоматов существуют только в automata.md. Размеры контекста не фиксируются вручную, поскольку документы меняются.

| Задача | Файлы |
| --- | --- |
| Store: таблица, схема, admission, транзакция | [implementation/store.md](implementation/store.md), [implementation/core.md](implementation/core.md), [GRAPH.md](GRAPH.md) |
| Переход задачи, детектор, разбор, учёт расхода, gate | [implementation/task-controller.md](implementation/task-controller.md), [implementation/automata.md](implementation/automata.md), [implementation/config.md](implementation/config.md) |
| Супервизия, захват, поколения, сверка | [implementation/daemon.md](implementation/daemon.md), [implementation/store.md](implementation/store.md) |
| Runtime агента, доставка сообщений | [implementation/runtime.md](implementation/runtime.md), [implementation/core.md](implementation/core.md) |
| Интегратор: merge, проверки, push, чистка | [implementation/integrator.md](implementation/integrator.md), [implementation/plugins/checks.md](implementation/plugins/checks.md), [implementation/plugins/github.md](implementation/plugins/github.md) |
| Хуки и доставка в ход | [implementation/hooks.md](implementation/hooks.md), [implementation/runtime.md](implementation/runtime.md), + плагин харнесса |
| Плагин харнесса X (новый или правка) | [implementation/plugins/README.md](implementation/plugins/README.md), implementation/plugins/<X>.md, [implementation/runtime.md](implementation/runtime.md) |
| Маршруты, квоты, ошибки провайдера, Hold | [implementation/routing.md](implementation/routing.md), + плагин харнесса |
| Облачный исполнитель | [implementation/plugins/cloud-agents.md](implementation/plugins/cloud-agents.md), [implementation/integrator.md](implementation/integrator.md), [implementation/plugins/github.md](implementation/plugins/github.md) |
| Удалённый MCP | [implementation/remote-mcp.md](implementation/remote-mcp.md), [implementation/cli-mcp.md](implementation/cli-mcp.md), [implementation/security.md](implementation/security.md) |
| Always ON менеджер: Muse Agent / ChatGPT Dot | [Вход и восстановление](implementation/remote-mcp.md#always-on-вход-менеджера-и-продолжение-задачи), [Home Link](implementation/plugins/muse-gadget.md), [Grant](implementation/config.md) |
| OpenPhoneUse: работа на Android, управление с телефона, проверка мобильного контента | [Роли и граница интеграции](implementation/remote-mcp.md#openphoneuse-работа-на-телефоне-и-управление-с-телефона), [основания](STATUS.md#openphoneuse-2026-12-10) |
| Команда CLI или MCP, реестр | [implementation/cli-mcp.md](implementation/cli-mcp.md), [GRAPH.md](GRAPH.md) |
| Секреты и права агентов | [implementation/security.md](implementation/security.md), [implementation/integrator.md](implementation/integrator.md) |
| Конфигурация конвейера (workflow, routes, triggers) | [implementation/config.md](implementation/config.md), [implementation/task-controller.md](implementation/task-controller.md) |
| Эксплуатация: наблюдение, учёт, диск, обновление | [implementation/operations.md](implementation/operations.md), [implementation/daemon.md](implementation/daemon.md) |
| Этап миграции N | [backlog.md](backlog.md) (раздел этапа), [STATUS.md](STATUS.md), + файлы из «Контекст» этапа |
| Сквозной тест или поведение при сбое | [implementation/scenarios.md](implementation/scenarios.md), + файл блока |
| Решение по архитектуре, новый модуль или сущность | [GRAPH.md](GRAPH.md), [implementation/decisions.md](implementation/decisions.md), [STATUS.md](STATUS.md) |

## Файлы

| Файл | Что внутри |
| --- | --- |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Swarm: суть и правила |
| [GRAPH.md](GRAPH.md) | Граф: сущности, модули, кто что пишет |
| [STATUS.md](STATUS.md) | Что проверено и что гипотеза |
| [PLAN.md](PLAN.md) | Причины текущих решений, Pure Rust, бюджет и правила выполнения среза |
| [backlog.md](backlog.md) | Единственный список статуса реализации |
| [RULES.md](RULES.md) | Правила agent-development-automation: где покрыты, куда приняты, что отклонено |
| [code-map.toml](code-map.toml) | Судьба каждого файла старого кода: keep, donor, rewrite, delete и этап |
| [implementation/automata.md](implementation/automata.md) | Контракты задачи и автоматы |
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
| [implementation/plugins/muse-code.md](implementation/plugins/muse-code.md) | Плагин Muse Code (локальный харнесс, вторая волна) |
| [implementation/plugins/muse-gadget.md](implementation/plugins/muse-gadget.md) | Оценка Muse Gadget SDK/Home Link как отдельного chat/device пути, не harness |
| [implementation/plugins/notify.md](implementation/plugins/notify.md) | Плагин notify (уведомления владельцу) |
| [implementation/plugins/opencode.md](implementation/plugins/opencode.md) | Плагин OpenCode (нативный, первая волна) |
| [implementation/remote-mcp.md](implementation/remote-mcp.md) | Удалённый MCP: внешний агент вызывает Swarm |
| [implementation/routing.md](implementation/routing.md) | Маршруты, провайдеры, квоты и Hold |
| [implementation/runtime.md](implementation/runtime.md) | Runtime агента и eliot-plugin |
| [implementation/scenarios.md](implementation/scenarios.md) | Сквозные сценарии отказов |
| [implementation/security.md](implementation/security.md) | Секреты, права агентов и полномочия |
| [implementation/store.md](implementation/store.md) | Store: единственная правда (eliot-store) |
| [implementation/task-controller.md](implementation/task-controller.md) | Task controller: цикл задачи до готовности |
| [tools/README.md](tools/README.md) | Скрипты проверок |
| [tools/check.py](tools/check.py) | проверка автоматов по таблицам |
| [tools/codemap.py](tools/codemap.py) | проверка code-map.toml: покрытие, цели, закрытые этапы (храповик) |
| [tools/deps.py](tools/deps.py) | запрещённые рёбра крейтов (храповик) |
| [tools/ratchet.py](tools/ratchet.py) | храповик: граф, автоматы, карта, целевые документы и неослабление порогов |
| [tools/target_docs.py](tools/target_docs.py) | Границы целевых контрактов и состав этапов 1–12 |
| [tools/ratchet.toml](tools/ratchet.toml) | пороги храповика (текущие числа main) |
| [tools/scc.py](tools/scc.py) | самый большой цикл модулей (храповик) |
| [archive/DONORS.md](archive/DONORS.md) | Архив: доноры, проверенные по коду |
| [archive/HISTORY.md](archive/HISTORY.md) | Архив: история версий архитектуры |
| [archive/INVENTORY.md](archive/INVENTORY.md) | Архив: инвентаризация старых возможностей |
| [archive/spec-v2.6.md](archive/spec-v2.6.md) | Eliot Swarm Controller: целевая архитектура v2.6 |

## Карта разделов

Куда обращаться по историческому номеру v2.6. Это навигация, не требование дословно сохранять устаревший текст; исходная версия остаётся в archive/spec-v2.6.md.

| Раздел v2.6 | Где теперь |
| --- | --- |
| 1. Суть: конвейер, а не память | [STATUS.md](STATUS.md), [implementation/decisions.md](implementation/decisions.md) (по нескольку строк: ARCHITECTURE, checks, README, notify, security) |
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
| 13а. Что проверено запуском и что остаётся гипотезой | [STATUS.md](STATUS.md), [implementation/plugins/claude-code.md](implementation/plugins/claude-code.md), [implementation/plugins/acp.md](implementation/plugins/acp.md) (по нескольку строк: cloud-agents, checks, opencode, remote-mcp, codex, antigravity) |
| 13б. Решения, которые меняют старые правила | [implementation/decisions.md](implementation/decisions.md), [implementation/plugins/cloud-agents.md](implementation/plugins/cloud-agents.md) |
| 14. Контракты | [implementation/automata.md](implementation/automata.md) |
| — Модули | [GRAPH.md](GRAPH.md), [implementation/runtime.md](implementation/runtime.md), [implementation/cli-mcp.md](implementation/cli-mcp.md) (по нескольку строк: daemon, integrator, core, store) |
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
| 14а. Граф: сущности, модули и правила против распада | [GRAPH.md](GRAPH.md), [implementation/daemon.md](implementation/daemon.md) (по нескольку строк: remote-mcp, core) |
| 15. Сквозные сценарии: проверка v2.6 | [implementation/scenarios.md](implementation/scenarios.md) |
| Приложение А. Доноры: что проверено по коду и что берём | [archive/DONORS.md](archive/DONORS.md) |
| Приложение Б. История версий | [archive/HISTORY.md](archive/HISTORY.md) |
| Приложение В. Скрипты проверок | [tools/check.py](tools/check.py), [tools/scc.py](tools/scc.py), [tools/deps.py](tools/deps.py) (по нескольку строк: README) |
| Приложение Г. Инвентаризация: старые возможности и их судьба | [archive/INVENTORY.md](archive/INVENTORY.md) |

# Граф: сущности, модули, кто что пишет

> Целевая архитектура v2.6, уточнена 01.12.2026. Модель — [core.md](implementation/core.md), переходы — [automata.md](implementation/automata.md), конкретные переносы — [code-map.toml](code-map.toml).

## Кто что пишет

Store сериализует запись; один модуль Store логически владеет каждой таблицей. Составная транзакция использует операции владельцев, а не прямой SQL чужого модуля. Единственный writer не означает отдельный поток SQL: нынешний writer handle открывает синхронные операции вызывающему async коду. P1/P2 сужают затронутые операции и зависимости, этап 9 выносит read-only расчёты в существующие snapshot readers. Перенос исполнения SQL на отдельный поток определяется измеренной причиной задержки; actor на таблицу и второй Store не требуются.

| Данные/эффект | Владелец | Контракт |
| --- | --- | --- |
| Task, Attempt, Candidate, Verdict, Gate, Stop | task controller через свои операции Store | [task-controller](implementation/task-controller.md), [automata](implementation/automata.md) |
| ProjectAssignment: manager, epoch, revision | владелец через project API; Store проверяет epoch на мутациях | [core](implementation/core.md), [store](implementation/store.md), [Fluent project contract](../design/fluent-design-system.md) |
| Runtime, Hold | harness supervisor через свои операции Store; Runtime закреплён за immutable ExecutionScope | [daemon](implementation/daemon.md), [runtime](implementation/runtime.md), [routing](implementation/routing.md) |
| Envelope, Delivery, Event, Note; квитанции источников | admission/доставка Store; runtime сообщает нативный исход, привязанный к исходному ExecutionScope | [core](implementation/core.md), [store](implementation/store.md), [runtime](implementation/runtime.md) |
| CheckRun | check runner | [checks](implementation/plugins/checks.md) |
| IntegrationStep | интегратор | [integrator](implementation/integrator.md), [checks](implementation/plugins/checks.md) |
| Workspace, резервирование, archive-ref, quarantine, cleanup | workspace; один пишущий ExecutionScope, Task cleanup сохраняет свои quarantine fences | [integrator](implementation/integrator.md), [daemon](implementation/daemon.md) |
| Grant | владелец через конфигурацию; admission читает актуальную проекцию | [remote-mcp](implementation/remote-mcp.md) |
| Project, ProjectPolicy, ProcessProfile, SecretRef | владелец через config API; Store хранит принятую ревизию, секрет хранится отдельно | [config](implementation/config.md), [security](implementation/security.md) |
| Account и Route | владелец через routes API; supervisor пишет только Hold, claim читает ёмкость | [routing](implementation/routing.md), [config](implementation/config.md) |
| Trigger definition / checkpoint | config API принимает определение; scheduler пишет только cursor/pending/disabled через свой Store API | [config](implementation/config.md), [operations](implementation/operations.md) |
| External mutation receipt age fence | Store retention advances the expiry horizon with receipt deletion. Admission checks it for missing IDs and reads back retained bindings by their original identity. | [store](implementation/store.md), [operations](implementation/operations.md) |
| Занятость Account / очередь Project | проекции TaskAttempt/Runtime и Task/IntegrationStep; обычный чат учитывается по Agent key; отдельного изменяемого счётчика нет | [core](implementation/core.md), [routing](implementation/routing.md) |
| Уведомление owner / срабатывание Trigger | обычные Envelope/Delivery и admission receipt; новых Notice/TriggerRun нет | [notify](implementation/plugins/notify.md), [config](implementation/config.md) |
| Определение Task/workflow/routes/triggers и его ревизия | API → Store; Git-экспортёр после COMMIT из export_pending | [store](implementation/store.md), [config](implementation/config.md) |
| Команда runtime | Один Store-владелец durable операции для обоих ExecutionScope; controller допускает действие, Runtime подтверждает native-эффект по исходному op_id | [automata](implementation/automata.md), [runtime](implementation/runtime.md) |
| Remote ref/main | отдельный forge-процесс по допущенному IntegrationStep; local — текущий владелец, hardened — изолированная identity | [integrator](implementation/integrator.md), [github](implementation/plugins/github.md) |
| Remote Runtime binding | Store Task Attempt owner; provider ref, marker and terminal evidence are fenced by the original Runtime start intent | [cloud agents](implementation/plugins/cloud-agents.md) |

Outbox и export_pending — служебные записи атомарного перехода, не новые независимые сущности с собственной политикой. Store не вызывает Git или харнесс в транзакции. Grant и Route не требуют отдельного второго записываемого источника рядом с конфигурацией.

Обобщение Runtime operation сохраняет атомарность: переход Task, соответствующий command intent и admission receipt фиксируются в одной Store-транзакции. Разделение владельцев по смыслу не разрешает COMMIT Task без её операции или операцию без допущенного перехода. Native dispatch происходит после COMMIT; native receipt уточняет исход этой же операции.

### Границы объединения

Это целевой граф. Наличие общего supervisor и WorkspaceManager не доказывает, что все их callers уже используют одно durable состояние. Срезы сокращения в [backlog](backlog.md) переносят оставшиеся параллельные пути и удаляют их после settlement старых операций.

| Объединяется | Сохраняется отдельно по смыслу |
| --- | --- |
| Admission/dispatch/readback/settlement native-операций Agent и Task, общий intake и publisher | Task reducer, rev/gen/attempt fences, результат работы и native turn outcome |
| Одна Workspace-запись и create/recover/archive/cleanup по ExecutionScope | Task handoff, WIP, quarantine и чужой либо ещё живой writer |
| Общие transport, journal, retry и progress в SDK | Native session identity, wire protocol и реально различные capabilities адаптера |
| Одна принятая конфигурация и проекции для CLI/MCP/desktop | Сохранённый запрос, запрошенная настройка и подтверждённое effective значение |

Проверка Git относится к границе операции: создать worktree от локального OID, зафиксировать результат, объединить и опубликовать. Пересечение имён файлов в разных worktree не создаёт общего писателя. Process custody отвечает на другой вопрос — закончил ли прежний процесс писать в тот же Workspace; его Git не заменяет.

## Связи и инварианты

| Связь | Проверяемое условие | Где проверяется |
| --- | --- | --- |
| Task → Attempt | Не более одного текущего executor; его n = Task.gen | Claim/переход Store |
| ProjectAssignment → мутация проекта | Текущий manager epoch обязателен; устаревший manager не может менять assignment/config | Project API и Store |
| Project transfer → Task/session | Переносит назначение менеджера и групповую принадлежность; не удаляет Tasks и session links; receipt отозванной проектной операции уточняет только её исход/cleanup | Project API, Store |
| Task → reviewer/analyst | Ответ принадлежит действующему attempt_id, rev и кандидату | Admission и controller |
| ExecutionScope → Runtime | Одна immutable owner identity на Runtime: AgentGeneration либо TaskAttempt; Task rev и effect receipts имеют отдельные frozen fences и остаются привязаны к своему scope | Harness supervisor, runtime journal |
| External native session → Task adoption receipt | Один `native_scope/native_ref` связан не более чем с одним Task Attempt; receipt pins Project identity, selected route and first start op in the same transaction as Task and Attempt admission. The imported session stays distinct from Swarm-owned process custody until exact Runtime readback. | Task Attempt Store |
| ExecutionScope → Workspace | Не более одного писателя; остановка/отзыв Task gen не равны освобождению Task workspace | Workspace и runtime |
| Task → parent/depends | Нет циклов; глубина и scope ограничены | Task API и Store |
| Candidate → CheckRun/Verdict/Gate | Допуск по rev/gen/base/tree и текущей политике | Controller, интегратор перед эффектом |
| Candidate → IntegrationStep | Source commit и отправляемый squash new_oid различимы | Журнал интегратора |
| Task → done | Для change достижим new_oid шага; для no_change/report/родителя — своё основание | Автоматы и reconcile |
| Envelope → Delivery → ExecutionScope | Адресат и owner identity фиксированы; TaskAttempt дополнительно проверяет frozen rev/gen/attempt_id fence | Admission, runtime |
| Hold → Route / Account | Hold исключает выбранную привязку либо все routes доказанно общего Account; область определена в routing. provider_hint сам Hold не создаёт | Scheduler |
| Route → Account | Общая ёмкость, reserve и незавершённые remote-сессии учтены | Атомарный claim |
| Grant → метод | Principal, remote-флаг, проект/метод Grant и срок разрешают вызов | Admission до handler |

## Крейты: разрешённые зависимости

| Крейт | Внутренние зависимости | Обязанность |
| --- | --- | --- |
| eliot-core | Нет | Типы, reducer, Checked, METHODS, ErrorCode, общие ограничения; без IO |
| eliot-store | eliot-core | Единственный rusqlite, транзакции и чтение состояния |
| eliot-plugin | eliot-core | Общий протокол runtime и транспорт; ограничения берёт из eliot-core |
| Каждый vendor plugin | eliot-core, eliot-plugin | Нативный перевод протокола; не зависит от другого plugin |
| eliot-client | eliot-core | RPC, подключение, безопасное чтение data-dir, запуск демона |
| eliot-daemon | eliot-core, eliot-store, eliot-plugin, eliot-client | Server API, контроллеры, супервизия; общие клиентские проверки не дублируются |
| swarm-desktop | eliot-core, eliot-client | Fluent UI; не открывает Store и не линкует daemon |
| swarm-local | eliot-core, eliot-client | Owner extension для Basalt, отдельный процесс и настройки через клиент |
| eliot (бинарник swarm) | Корень сборки: связывает необходимые крейты | CLI, foreground daemon и запускаемые роли |

Зависимость daemon → client не обратная: client знает только core. Серверная identity peer, ACL создания, lock и listener остаются в daemon; клиентская безопасность чтения общая. Плагины поставляются процессами, а не дают desktop прямой доступ к Store.

## Слои демона

```mermaid
graph TD
  API["API: admission и диспетчер"] --> Controllers["Task, integrator, supervisor, reconcile"]
  Controllers --> Ports["Runtime, Git, checks, notify"]
  Ports --> Base["Platform, config, logging"]
  Controllers --> Store["Типизированный Store API"]
```

Целевые зависимости направлены вниз. Controller читает контракт соседнего блока и обменивается Event, а операция получает только нужные существующие зависимости. Нынешний маршрутизатор остаётся широким контейнером зависимостей; перенос метода в другой файл сам по себе этого не исправляет. Блокирующее IO переносится в имеющийся blocking path без удержания writer на время внешнего ожидания. Это направление P1/P2 и этапа 9, не утверждение, что все callers уже перенесены.

Акторы владеют ограниченными ящиками, ожидающими IO и таймерами; потеря этой памяти восстанавливается из Store. Task controller принимает предметные решения, supervisor наблюдает и восстанавливает процесс, reconcile собирает пропущенные факты и передаёт их владельцу. Reconcile не запускает второй scheduler и не переписывает статусы в обход reducer. Store сериализует решения, но не выбирает модель и не управляет процессом. Это одна цепочка ответственности, а не конкурирующие оркестраторы.

## Как граф удерживается

| Правило | Механизм | Предел утверждения |
| --- | --- | --- |
| Разрешённые зависимости крейтов | `swarm-dev deps`, пороги [ratchet.toml](tools/ratchet.toml) | Структурированное Cargo metadata; текущие ограничения разбора описаны в tools/README |
| Циклы модулей не растут в выбранных roots | `swarm-dev scc`, храповик размера и состава SCC | Все Cargo packages, включая dev-only инструмент; прежние нулевые пороги сохранены, остальные baseline сняты из Git. Статические ссылки не заменяют семантическую архитектуру |
| Порог нельзя ослабить в PR | `swarm-dev ratchet` сравнивает с базовой веткой | Не делает произвольную правку самого скрипта безопасной: нужен review |
| Старый код имеет судьбу и вызывающих | `swarm-dev codemap`; открытый/закрытые этапы строги | Это статический план; динамические вызовы проверяются при открытии этапа |
| Целевой контракт не зависит от старых строк | `swarm-dev target-docs` | Контролирует явные ссылки/известные старые символы, смысл проверяет reviewer |
| Автоматы согласованы | `swarm-dev automata` по единственным таблицам automata | Не доказательство выполнения Rust reducer и нативного эффекта |
| Один владелец таблицы | Реестр владельцев и проверка этапа 1 | Исключения миграции названы и только сокращаются |
| Процесс только через назначенный порт | Clippy restrictions и локальный expect с reason | Runtime/custody квалифицируются реальным запуском |

На исходном `838e07e6` воспроизведены три запрещённых ребра и максимальные циклы core 4, daemon 32, plugin 5, store 4. Это исходный долг, а не целевой граф. Точные текущие числа выдаёт ratchet; историю измерений хранит [STATUS.md](STATUS.md). Снижение порога делается с реализацией, а не после редактирования документа.

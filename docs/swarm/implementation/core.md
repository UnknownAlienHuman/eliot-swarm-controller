# Ядро: модель и сообщения (eliot-core)

> Целевой контракт v2.6, уточнён 02.12.2026. [Архитектура](../ARCHITECTURE.md), [владельцы и зависимости](../GRAPH.md), [автоматы](automata.md). Это требования к реализации; измерения и ограничения — в [STATUS.md](../STATUS.md).

**Зачем.** Общие типы исполнения и один язык сообщений для CLI, runtime, Store и контроллеров; Task-специфичная политика остаётся Task-специфичной.

**Владеет.** Общие типы состояния и определений, Envelope, чистые reducer переходов, Checked, METHODS, ErrorCode и общая классификация ошибок провайдера. eliot-core не делает IO и не зависит от других внутренних крейтов.

**Вход.** Типизированная команда, аутентифицированный principal, снимок состояния и факты для условий перехода.

**Выход.** Принятый переход с изменениями и намерениями эффектов либо типизированный отказ. Store записывает результат; ядро не вызывает Git, харнесс или сеть.

**Инварианты.** Один логический владелец каждой записи; полномочия из соединения; повтор id с другим смыслом — id_conflict; ephemeral не создаёт Delivery; неизвестный исход нативного эффекта не разрешает слепой повтор.

**Зависит от.** Контракты записи — [store.md](store.md), исполнения — [runtime.md](runtime.md). Это связи документации, не зависимости крейта.

**Статус.** Контракт. Прототипные замеры доставки не доказывают отказоустойчивость будущей реализации; границы проверенного — [STATUS.md](../STATUS.md).

Донор: типы и чистые функции `crates/eliot-core/src/`, семантический digest `crates/eliot-store/src/admission.rs`, ограниченный вывод `crates/eliot-daemon/src/router/turn_preview.rs`; конкретная судьба и проверка вызывающих — [code-map.toml](../code-map.toml).

## Состояние и его владельцы

Физический писатель SQLite один. Колонка «Владелец» называет логического владельца, который вызывает соответствующий модуль Store. Grant — определение в конфигурации и проверяемая проекция; новая самостоятельная база Grant не нужна.

| Сущность | Идентичность | Владелец | Обязательное свойство |
| --- | --- | --- | --- |
| Task | id, rev | task controller | Один актуальный запрос, scope, статус и gen; дерево parent/children, depends без циклов |
| Attempt | task, role, n; attempt_id | task controller | n исполнителя равен gen; credential связан с task/attempt_id/gen и стабилен при edit; acknowledged rev отдельно меняется после точной квитанции ordinary correction input; immutable route_binding; usage хранит расход исходного Attempt; effort/config_revision — overlay по routing; resume не создаёт новую попытку |
| ProjectAssignment | project_id, manager_agent_id, epoch, revision | project API / Store | Проектная manager lease/assignment не является brief admission, Task или manager Attempt; любая мутация проверяет текущие epoch и revision |
| ExecutionScope | discriminated immutable owner identity | runtime supervisor | `AgentGeneration{agent_id,generation}` для обычного чата либо `TaskAttempt{task_id,gen,attempt_id}`; common custody, delivery, journal и capacity path |
| Runtime authorization | ExecutionScope + acknowledged Task rev | harness supervisor | Task rev может обновиться без смены Attempt owner identity; acknowledged rev advances only after the exact ordinary-input receipt commits; каждый command, delivery и receipt фиксирует собственный frozen rev fence |
| Runtime | runtime_id | harness supervisor | Один неизменяемый ExecutionScope; local определяется PID, временем старта и boot id, remote — external_ref |
| Envelope | id клиента, ULID | admission Store | Неизменяемый смысл, principal и digest; kind = message или command |
| Delivery | envelope, адресат, номер доставки, ExecutionScope, frozen fence | Store по квитанции адресата | Адресат, owner identity и применимая rev фиксируются при первой отправке; sending после сбоя становится unknown; квитанция закрывает только этот эффект и различает native accepted и owner seen |
| Event | seq | Store | Неизменяемый факт в одной транзакции с переходом; wake не заменяет журнал |
| Candidate | task, rev, gen, base, tree | task controller | Неизменяемый commit и source; проверки и допуски относятся к этому кандидату |
| CheckRun | subject_key, check, n | интегратор | Проверяет Candidate либо базу no_change; passed, failed, error или superseded; пропуск и отсутствие результата не равны passed |
| Verdict | id, subject, author_attempt_id | task controller | review или analysis; ReviewSubject связывает точный Candidate либо неизменяемое свидетельство report/no_change; AnalysisSubject — пакет разбора; оба содержат task/rev/gen; `independence` фиксирует, насколько модель автора вердикта независима от автора результата ([routing.md](routing.md#маршрут-ревьюера-и-разборщика)); поздний ответ снятого Attempt не меняет задачу |
| Gate | id, task, rev, gen, kind, subject, workflow_rev, policy_rev; route_binding для claim/replace | task controller | Решение auto или owner; проверяет условия своего вида; изменение применимого основания или политики снимает допуск |
| Stop | id | task controller | Неизменяемая причина и evidence; классификация разбора записывается отдельным фактом |
| IntegrationStep | task, rev, gen, step, n | интегратор | Намерение до эффекта, sending до вызова, unknown разрешается чтением источника |
| Workspace | id, путь | workspace | Один пишущий ExecutionScope; Task Attempt сохраняет свои quarantine/cleanup fences и место не переиспользуется до сверки |
| Hold | scope, reason | harness supervisor | Scope выбранной route binding либо доказанного общего Account; правила области и снятия — [routing.md](routing.md). Текстовый намёк не создаёт Hold |
| Grant | principal, rev | владелец через конфигурацию | projects, methods, expires; доступ только к разрешённым remote-методам |
| Note | task, n | Store по команде note | Task-specific; источник, применимость, SHA и статус; секреты отсекаются до записи |

Канонические переходы Task, Attempt, Delivery, IntegrationStep и Gate определены **только в [automata.md](automata.md)**; Task-specific gates, subjects, result и generation rules применяются только к `TaskAttempt`. Task revision может меняться в пределах той же Attempt owner identity; новая rev авторизует executor business result только после commit точной квитанции correction input. Результат несёт явную rev после первого edit; уже созданные команды и receipts остаются привязаны к своему frozen rev и не переписываются. Старые `revision.changed` записи допустимы только для replay/readback. Обычный чат использует существующие agent commands и native harness settings/approvals и не создаёт фиктивный Task, Attempt или gate. ProjectAssignment переходы и transfer — отдельный project API контракт; Manager epoch fencing запрещает новые проектные мутации по отозванному назначению; обычный чат сохраняет собственные полномочия. Перенос сохраняет существующие Tasks и session links; receipt отозванной проектной операции уточняет только её исход/cleanup и не возвращает прежнее полномочие. Здесь нет второй копии таблиц переходов.

| Определение или проекция | Источник и владелец | Как используется |
| --- | --- | --- |
| Project: id, common-dir, remote, main, workflow | Версионированная регистрация config; владелец через API | Workspace проверяет путь; интегратор один на common-dir. ProjectAssignment хранит manager assignment; Fluent transfer/grouping и Attach-vs-Continue остаются нормативными. Очередь — выборка queued Task/IntegrationStep |
| Account: id, max_live, reserve | routes.toml; владелец через config API | Занятость — общая проекция резервов и неосвобождённых Runtime; один Attempt учитывается один раз, обычный чат без Task входит по своему Agent key. Claim и повторная проверка своего резерва — [routing.md](routing.md); отдельного счётчика квоты нет |
| Route, workflow, инструкции, ProcessProfile, ProjectPolicy, SecretRef | Принятые ревизии config/work-truth; [config.md](config.md) | Definition задаёт запуск и политику; SecretRef — ссылка, не значение секрета в Git |
| Trigger: id, rev, расписание/фильтр, действие | triggers.toml; владелец через config API | Срабатывание — обычная команда с устойчивым id; scheduler владеет Store checkpoint курсора/pending/disabled по config.md. Повтор подавляет admission, собственного журнала исполнения триггеров нет |
| Уведомление и inbox | Envelope(to=owner) и Delivery; Store | Owner ACK относится к тому же id. Плагин уведомляет о нём; Notice и второй автомат уведомлений не вводятся |

Envelope отвечает «что и кому поручено», Delivery — «подтвердил ли конкретный адресат приём», Event — «что уже произошло», Note — «какое предметное знание сохранено». Stop хранит наблюдение, Verdict — решение уполномоченной роли, Gate — разрешение действия, Hold — доступность route или Account в своей области. Они ссылаются друг на друга по id и не копируют чужой статус. Runtime может меняться при resume одного Attempt; Workspace может пережить оба процесса и хранит право записи, а не состояние Task.

ProjectAssignment сохраняет менеджерскую ответственность за проект отдельно от Task admission. Его существующая agent conversation остаётся AgentGeneration; её нельзя молча переименовать в manager Attempt. Нативная Task-сессия ссылается из Attempt; обычная сессия адресуется AgentGeneration. Attach к проекту меняет только UI grouping; Continue запускает предусмотренное проектное продолжение и не переименовывает историю. Transfer сохраняет session links и задачи. Пакет Task handoff собирается по id из записей; отдельной синхронизируемой копии нет.

## Конверт и полномочия

Ниже — пример durable Envelope для `TaskAttempt`. Поля `task`, `rev`, `gen` и `attempt_id` применяются только к этому scope. Обычный чат использует тот же Envelope/Delivery с `AgentGeneration` и существующей generation-bound адресацией/командами; поле Task ему не нужно.

```toml
id = "01JD..."            # клиент сохраняет id до отправки
kind = "message"          # message | command
class = "durable"         # durable | ephemeral
from = "agent:7"          # адресная метка, не доказательство полномочий
to = "task:T-42"          # TaskAttempt example; ordinary chat may use agent:<id>
task = "T-42"
rev = 5
gen = 3                    # Task executor generation
attempt_id = "A-17"       # для вызова от TaskAttempt, включая reviewer и analyst
ttl_s = 3600              # TTL сообщения; не разрешение повторить неизвестный эффект
body = "текст"
```

Команда содержит типизированные method и params; текст сообщения не интерпретируется как stop, approve или cancel. Сервер выводит principal и ExecutionScope owner identity из аутентифицированного соединения. Для TaskAttempt он также сверяет текущую `rev` для нового эффекта и его frozen rev fence для receipt существующего op_id; `gen` отличает executor generation, а `attempt_id` — роли и конкретные Attempts. Для AgentGeneration действует существующая generation-bound chat authorization без Task полей или reducer. Старый credential и поздний бизнес-ответ не получают новых полномочий. Аутентифицированный runtime/адаптер может подтвердить уже записанный эффект только по его исходному scope, op_id и fence: например, остановку процесса или receipt существующей Delivery. Такой факт уточняет прежнюю операцию, но не авторизует новую работу и не принимает Task.result старой ревизии. Внешний текст передаётся как цитируемые данные, а не как новое поручение владельца.

Адресат разрешается при первой попытке доставки и сохраняется вместе с исходной ExecutionScope identity; для TaskAttempt также замораживается применимая rev fence. Повтор той же Delivery не отправляется другому исполнителю или поколению. Переназначение требует нового решения соответствующего владельца и новой Delivery с явной связью с исходным Envelope.

## Идемпотентность

Digest строится из нормализованного смысла запроса: principal, method, цель, аргументы, ExecutionScope owner identity и применимые к нему expected/frozen fences. Task rev/gen/attempt_id входят для TaskAttempt; обычный AgentGeneration использует свои generation-bound chat поля. Canonical JSON и SHA сохраняют эту проверку; хеш сырых транспортных байтов её не заменяет.

| Ответ | Значение для клиента |
| --- | --- |
| created | Команда принята долговечно; это не подтверждение выполнения харнессом |
| exists(result) | Тот же id и смысл; вернуть сохранённый результат |
| id_conflict | Id уже связан с другим principal, методом или смыслом; не повторять автоматически |
| in_progress | Операция с этим id ещё выполняется либо её запись временно занята; ждать и читать тот же id |
| id_expired | Id старше окна дедупликации; сверить исход, не создавать новый эффект автоматически |
| backlog_full(retry_after) | Очередь не приняла новую работу; повтор возможен с тем же id |
| unavailable(retry_after, degraded) | Store либо резервный вход управления не может принять команду; долговечный результат не подтверждён, клиент сверяет тот же id |

Окно дедупликации — 7 дней, стартовая политика. Истечение TTL доставки и окна id — разные события. Клиентский timeout не отменяет принятую операцию.

## Граница доставки

Durable-сообщения и переходы подтверждаются после COMMIT. Runtime перед нативным вводом пишет sending с fsync; applied требует подтверждения харнесса. Потеря ответа или рестарт в sending дают unknown. Сначала читаются нативная сессия и журнал; повтор разрешён только по проверенной идемпотентности нативного API либо после доказанного отсутствия эффекта. Для неизвестного эффекта без такого доказательства автоматического повтора нет.

Store дедуплицирует события runtime по источнику, курсору и digest пачки и подтверждает курсор после COMMIT. Ни дедупликация очереди, ни повтор ACK не обещают «ровно один раз» для внешнего харнесса.

## Почтовые ящики и обратное давление

- Акторы используют ограниченные ящики. Ephemeral (вывод, прогресс, телеметрия) живёт в памяти; при переполнении удаляется самое старое.
- Durable ограничен числом и байтами на адресата и на весь Store; журнал runtime также имеет предел по байтам. Переполнение возвращает backlog_full, а не ложный успех.
- Owner `task.cancel/stop/resume/unblock` имеют отдельный ограниченный резерв admission и приоритет перед новой работой в том же writer. Заполненная очередь агентов не даёт им backlog_full. Резерв также конечен: занятый резерв или неисправность Store дают unavailable с повтором того же id, без обещания принятия. При невозможности записи stop дополнительно пытается физически остановить известные local runtimes; это аварийный эффект, а не durable ACK ([store.md](store.md)).
- Отправитель не держит транзакцию, ожидая агента. Ответ приходит событием с исходным id.
- Условие допуска новой Task с учётом очереди проверок и интегратора определено в [task-controller.md](task-controller.md#ход-работы).

## Приёмка

Повтор запроса с тем же id даёт один переход; изменённый повтор получает id_conflict; старые rev/gen/attempt_id не меняют бизнес-состояние Task. Поздняя квитанция уже отправленной Delivery закрывает именно её по frozen scope, без нового send. Сбой между COMMIT и ACK не теряет принятую команду. Сбой между нативной отправкой и подтверждением оставляет unknown. Сценарии [1–5, 12, 16–17, 26](scenarios.md); проверка таблиц не заменяет эти прогоны.

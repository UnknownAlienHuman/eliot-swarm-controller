# Store: единственная правда (eliot-store)

> Целевой контракт v2.6, уточнён 02.12.2026. [Модель](core.md), [автоматы](automata.md).

**Зачем.** Принятая задача, команда и её исход переживают потерю процесса; Git и экран не становятся вторым источником состояния.

**Владеет.** SQLite с WAL и synchronous=FULL, один физический писатель, admission, условные переходы, журнал Event, квитанции источников, намерения команд runtime и экспорта, backup и сроки хранения.

**Вход.** submit(Envelope), project assignment mutation с manager epoch/revision, Task transition (rev/gen/attempt_id), атомарный Task claim, events.put, чтение результата по id и выборки с курсором.

**Выход.** Сохранённый результат после COMMIT; Event и долговечные намерения эффекта в той же транзакции; wake после фиксации. Git и runtime вызываются за пределами транзакции.

**Инварианты.** rusqlite только здесь; один логический модуль-владелец таблицы; неизвестный COMMIT закрывает новый dispatch; ожидание сети/LLM/Git не держит писателя; ошибки и пределы очереди не превращаются в ACK.

**Зависит от.** [core.md](core.md). Контроллеры используют API Store, а не SQL.

**Замер writer.** Windows, 40 одновременных Task с локальным ACP-стендом, 20 Stop после старта половины. До и после стартовали 40/40, подтверждён выход 20/20 процессов. К 40-му старту запись курсора context notes заняла writer 624 мс вместо 1980 мс (338 захватов вместо 1128). В самом залпе Stop преобладали аудит и переходы Task. Цель 50/10 мс не достигнута: p99 Stop от RPC до COMMIT и ожидания writer — 82,7/78,9 → 86,5/82,1 мс. Сбой питания не проверен.

Донор: `crates/eliot-store/src/` (admission, события, квитанции источников, backup, пул читателей), `crates/eliot-daemon/src/work_truth.rs` и `work_truth_repo.rs` (экспорт).

## Кто пишет

One writable Store connection serializes business transactions. A single transaction owner holds it until the transaction settles.

Store records controller evidence in the transaction that appends its history. Task waits read the latest blocker per Attempt and reason. A running executor can carry a repeated blocker across an edit, while a held Task shows only its current revision. Dependency authorization uses the original edit admission even after settlement. Manager planning reads child terminal receipts and scoped review and gate rejections from Task rows.

Runtime custody uses a release per Agent generation. A degraded release excludes the legacy Windows fallback. Only an exact restart release can substitute for proof that the native stream drained. A later Stop command fences restart. An interrupt keeps its first ACK on the command and independent native interruption evidence on the turn, so Owner attribution cannot fabricate a native terminal.

An interrupted chat setup can leave the checkout one generation ahead of the Agent. Removal checks each generation against its own admission. The Owner can resolve a removal as failed only when the marker proves Git removal was never dispatched. The same transaction restores the prior settled Workspace phase. Restart repairs older command-only decisions from the exact command and checkout marker. A missing dispatch field is not proof.

Restart and Owner retry check the recorded setup family even after Stop. Windows requires closure of the former daemon’s Job and absence of every recorded process birth; Linux checks the boot, process births and group. Exit releases process custody but does not prove setup succeeded. Never replay interrupted setup.

Stage check: stop one chat during setup and interrupt the daemon during another setup. After restart, verify the original process identities and command outcomes. Retry removal with a clean checkout, a dirty checkout, a foreign branch and a surviving writer; only the first may be removed. Verify that a failed removal decision and its Workspace phase agree after another restart.

### Schema and compatibility

An empty database receives schema 238, its initial rows and the complete migration receipt prefix in one immediate transaction. Later versions advance in order, one transaction per change and receipt. Schema 240 requires all legacy checkout permission changes to be settled. It discards obsolete Agent Goal check timings and route qualification results, not event coverage, Goal markers or checkpoint recovery evidence.

Writable and read-only opens verify the receipt sequence. The minimum supported version is 238. For an older Store, upgrade with 2acf2671 first. If the offline conversion left recovery pending, complete startup with that release before switching. Never replay a gap or open a newer schema with an older release.

Логически Task и Attempt принадлежат task controller, ProjectAssignment — project API, Runtime и Hold — harness supervisor, CheckRun — check runner, IntegrationStep — интегратору, Workspace — workspace. Контроллер передаёт типизированное изменение владельцу таблицы. Межсущностный переход выполняется одной транзакцией через методы владельцев; прямого SQL из демона и вызова соседнего контроллера нет. Task-specific проверки применяются к TaskAttempt; обычный chat сохраняет существующие Agent command semantics.

Реестр «таблица → модуль-владелец → вызывающие» строится по живой схеме и DML при открытии этапа 1. Новые таблицы сразу имеют одного владельца. Старые количества таблиц и функций не задают целевую схему; этап 1 не требует переписать весь Store.

## Транзакция и намерения эффектов

1. Проверить id, principal и digest. Повтор возвращает прежний результат до нового эффекта.
2. Собрать актуальные факты внутри IMMEDIATE-транзакции. Проверить ExecutionScope owner identity; для нового эффекта TaskAttempt дополнительно проверить current authorized rev/gen/attempt_id, а для receipt существующего эффекта — исходную frozen rev fence и op_id. Capacity и применимые Hold проверяются для обоих scope; Task Gate — только для TaskAttempt; ProjectAssignment mutation проверяет текущий manager epoch/revision.
3. Записать переход, Event, результат admission и необходимые намерения. Для claim это Attempt, резерв ёмкости и команда запуска; для применения правки задачи — ревизия и export_pending. Отложенный edit сохраняет полное admission-тело и pending_edit_id по automata.md, не изменяя отправленную ревизию до исхода интеграции.
4. COMMIT. Только затем публиковать wake и исполнять намерения. Потерянный wake восстанавливается чтением незавершённого из Store.

Команда runtime имеет устойчивый op_id, immutable ExecutionScope owner identity, применимую frozen authorization fence, тип, payload и исход. TaskAttempt scope включает task/gen/attempt_id; Task command fence дополнительно включает rev. AgentGeneration scope включает agent_id/generation и использует существующую chat authorization binding. Отправитель после рестарта сверяет прежний op_id с Runtime; тот хранит приём и результат в своём журнале. Task outbox остаётся узким и Task-scoped по [automata.md](automata.md); обычные Agent command intents сохраняют своего существующего владельца. Неподтверждённая отправка прерывается; повтор доступен человеку как Send again.

Export_pending хранит **полный неизменяемый снимок определения** (запрос, критерии, scope, ограничения, источники, тексты проверок), task/rev и родительскую ревизию. Поэтому после сбоя до Git-экспорта определение можно восстановить. task.md в work-truth.git — экспорт, не единственная копия ещё не экспортированной ревизии. Читатель получает текущую ревизию из Store/экспортного снимка, если Git ещё отстаёт.

## API и пределы

| Операция | Контракт |
| --- | --- |
| submit | created, exists(result), id_conflict, id_expired, in_progress, backlog_full или unavailable; смысл ответов и резерв owner control — [core.md](core.md) |
| claim | Идентичность повтора включает Task, rev, principal, метод и привязку запуска; занятая Task — task_busy, временно занятый writer — in_progress |
| project assignment / transfer | Каждая mutation сравнивает manager epoch и revision; transfer атомарно меняет назначение и сохраняет Tasks/session links; receipt отозванной проектной операции подтверждает только её записанный исход/cleanup и не возвращает project authority |
| transition | Один условный переход и все связанные записи либо полный отказ; reducer не делает IO |
| events.put | Курсор, id, digest и диапазон Store Event.seq пачки сохраняются с source receipt; одинаковая пачка возвращает прежнюю квитанцию |
| next / ack | Курсор очереди относится к потребителю; ack очереди не заменяет нативный delivery.applied |
| read result | Достоверный исход по первоначальному id после timeout/неизвестного COMMIT |

Durable-очередь имеет ограничения по числу и байтам на адресата и глобально. Размеры задаёт конфигурация; нет неограниченного буфера перед writer. Читатели используют снимки и не пишут производное состояние обратно.

Для `task.cancel/stop/resume` владельца writer резервирует отдельное ограниченное число запросов и байтов и обслуживает их перед новой работой. Это очередь приёма того же Store, не второй writer и не обход rev/principal/id. Полный агентский backlog не занимает резерв; полный резерв даёт `unavailable(retry_after)`. Между control-командами одной задачи сохраняется порядок принятия; stop и resume нельзя схлопывать в одну команду. Уже принятый запрос читается по id даже при закрытом приёме новых.

Для прямых вызовов CLI владельца аудит обращения и переход Task — отдельные записи, в этом порядке. Готовые Stop и Cancel берут writer в порядке очереди. Делегированные запросы и решения Inbox сохраняют индивидуальную проверку полномочий.

Готовые `command.submit` могут разделить COMMIT без ожидания заполнения группы. У каждой команды свой SAVEPOINT: предметный отказ откатывает только её изменения. Квитанции и отказы возвращаются раздельно после общего COMMIT. Успешный ответ дополнительно ждёт долговечности записи команды в журнале управления. При неизвестном COMMIT вся группа остаётся без подтверждения. До возобновления записи и dispatch Store сверяет исходные привязки (id, владелец, метод и digest). Группа не повторяется автоматически.

В context notes события без действий входят в ближайшую запись курсора на той же странице. Перед Git-уведомлением курсор фиксируется на предыдущем событии. Событие с действием подтверждается отдельно после обработки.

## Ошибки записи

| Наблюдение | Действие |
| --- | --- |
| BUSY / LOCKED | Определить состояние транзакции, откатить незавершённое и повторить с теми же id и ограниченным backoff; не выпускать эффекты |
| FULL / временный IOERR / READONLY / NOMEM / INTERRUPT | Проверить autocommit, откатить оставшуюся транзакцию, ограничить приём записи до успешного пробного COMMIT и сверить исходный id |
| CONSTRAINT / id_conflict | Вернуть предметный отказ, не повторять изменённый запрос автоматически |
| Неустановленный исход COMMIT | Приостановить новые записи до проверки восстановления. Прочитать результат по исходному id; есть — продолжить от него, нет — проверить внешний эффект перед повтором |
| CORRUPT / NOTADB / провал integrity_check | Прекратить durable-запись, уведомить владельца, восстановить backup и журналы; не запускать новые эффекты до сверки |

Успешный recovery COMMIT подтверждает возможность новой записи. Исход прежней операции читается по её id. Повторяется вся транзакция с тем же id. Состояние ошибок и транзакций сверяется с [документацией SQLite](https://www.sqlite.org/lang_transaction.html). Долговечность журнала описана в [WAL](https://www.sqlite.org/wal.html).

При устойчивом FULL/IOERR writer ограничивает новые записи. Постоянный fence предназначен для признаков повреждения. Демон проверяет восстановление на существующем Store ограниченной по частоте попыткой записи. Успешная попытка сохраняет одну запись Owner Inbox на инцидент. До неё состояние writer видно в `daemon.status`, пока доступны чтения. Live Runtime при временном отказе повторяет тот же сохранённый source batch вместе с его id и digest. Внешний эффект с неустановленным исходом по-прежнему требует сверки своего журнала или origin. Физический stop через custody и durable-исход остаются отдельными. Remote cancel без доказательства провайдера остаётся unknown.

## Что где хранится

| Хранилище | Данные и владелец | Восстановление |
| --- | --- | --- |
| Store | ProjectAssignment, Tasks, Attempt usage, scoped команды/доставки, допуски, журнал интегратора; writer | SQLite backup для обновления, журналы Runtime и сверка Git |
| work-truth.git | Ревизии task.md, journal.md, workflow, routes, triggers и инструкций; экспортёр демона | Повтор export_pending; приватный remote — опция |
| Репозиторий проекта | Код, ветки задач и archive-ref; агент коммитит в свой worktree, публикует forge-push | Fetch remote и сверка OID |
| Runtime journal | Durable commands, native outcomes, deliveries and unsent events for an ExecutionScope; supervisor owns the file after process exit | Replay only against the original source binding and start intent; malformed or mismatched journal is set aside and its chat is marked interrupted |
| Память | Ограниченные preview и прогресс | Можно потерять при рестарте |

Секреты и полные транскрипты провайдера не копируются в эти журналы. Нативная сессия остаётся у харнесса.

Команда Task, её результат и события фиксируются одной транзакцией SQLite. После COMMIT можно ответить, запустить работу и экспортировать ревизию. Повтор с тем же ID и запросом читает квитанцию, не повторяя переход. При откате команды после снимка не восстанавливаются (см. [сценарий 34](scenarios.md)).

### Backup and Runtime recovery

Before an update, stop the old daemon and create `eliot.db.backup` with SQLite backup. Keep one copy for rollback. Runtime journals remain independent: replay only records bound to the original source and start intent. If a journal does not match the database, set it aside and show its chat as interrupted and resumable; it cannot block Store startup.

### Work-truth.git

Экспортёр последовательно коммитит ревизии с родителями; сбой между COMMIT Store и Git восстанавливается из export_pending. Проверка текущего task/rev и содержимого не даёт второму исполнению экспортёра добавить дубликат. The exporter publishes revisions in order by compare-and-swap of the Task ref from the commit of the parent revision. After a lost response it reads the ref: a tip with the same task, rev, parent and content digest acknowledges the pending row; a tip still at the parent revision means the export is published again; any other tip keeps the row pending, stops the exporter for this Task and shows the owner the reason. Прямая правка файлов отклоняется сверкой и не меняет задачу. Копия `.swarm/task.md` в worktree односторонняя и исключена из Git проекта.

Workflow и routes имеют один записываемый источник. Их правка проходит проверку схемы и тот же механизм сохранения ревизии. Перенос задачи между машинами и отдельная cache.db отложены до конкретного потребителя.

## Хранение и приёмка

Event — 30 дней; Stop, Verdict and Gate — без срока; финальные Delivery и id дедупликации — 7 дней. Незавершённые команды, outbox и unknown не удаляются по возрасту. Runtime journals очищаются по собственным исходам; переполнение возвращает ошибку и закрывает durable admission до освобождения места.

Приёмка: повтор claim даёт одного исполнителя; COMMIT без ACK возвращает прежний результат; COMMIT без Git-экспорта восстанавливает ту же ревизию; потерянный ответ runtime не создаёт второй запуск; backup не отменяет подтверждённый cancel. Сценарии [2–3, 12, 16, 22–23](scenarios.md). Нагрузку writer меряют на целевом пути и машине, отдельно от прототипа.

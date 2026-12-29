# Store: единственная правда (eliot-store)

> Целевой контракт v2.6, уточнён 02.12.2026. [Модель](core.md), [автоматы](automata.md), [владельцы](../GRAPH.md). Измерения прежнего прототипа — [STATUS.md](../STATUS.md).

**Зачем.** Принятая задача, команда и её исход переживают потерю процесса; Git и экран не становятся вторым источником состояния.

**Владеет.** SQLite с WAL и synchronous=FULL, один физический писатель, admission, условные переходы, журнал Event, квитанции источников, намерения команд runtime и экспорта, backup и сроки хранения.

**Вход.** submit(Envelope), project assignment mutation с manager epoch/revision, Task transition (rev/gen/attempt_id), атомарный Task claim, events.put, чтение результата по id и выборки с курсором.

**Выход.** Сохранённый результат после COMMIT; Event и долговечные намерения эффекта в той же транзакции; wake после фиксации. Git и runtime вызываются за пределами транзакции.

**Инварианты.** rusqlite только здесь; один логический модуль-владелец таблицы; неизвестный COMMIT закрывает новый dispatch; ожидание сети/LLM/Git не держит писателя; ошибки и пределы очереди не превращаются в ACK.

**Зависит от.** [core.md](core.md). Контроллеры используют API Store, а не SQL; границы модулей — [GRAPH.md](../GRAPH.md).

**Статус.** Целевые гарантии требуют прогона. Нагрузка старого прототипа не является замером целевого writer; сбой питания не проверен.

Донор: `crates/eliot-store/src/` (admission, события, квитанции источников, backup, пул читателей), `crates/eliot-daemon/src/work_truth.rs` и `work_truth_repo.rs` (экспорт); судьба конкретных файлов — [code-map.toml](../code-map.toml).

## Кто пишет

One writable Store connection serializes business transactions. A single transaction owner holds it until the transaction settles.

Store records controller evidence in the transaction that appends its history. Task waits read the latest blocker per Attempt and reason. A running executor can carry a repeated blocker across an edit, while a held Task shows only its current revision. Dependency authorization uses the original edit admission even after settlement. Manager planning reads child terminal receipts and scoped review and gate rejections from Task rows.

Runtime custody uses a release per Agent generation. A degraded release excludes the legacy Windows fallback. Only an exact restart release can substitute for proof that the native stream drained. A later Stop command fences restart. An interrupt keeps its first ACK on the command and independent native interruption evidence on the turn, so Owner attribution cannot fabricate a native terminal.

An interrupted chat setup can leave the checkout one generation ahead of the Agent. Removal checks each generation against its own admission. The Owner can resolve a removal as failed only when the marker proves Git removal was never dispatched. The same transaction restores the prior settled Workspace phase. Restart repairs older command-only decisions from the exact command and checkout marker. A missing dispatch field is not proof.

Restart and Owner retry check the recorded setup family even after Stop. Windows requires closure of the former daemon’s Job and absence of every recorded process birth; Linux checks the boot, process births and group. Exit releases process custody but does not prove setup succeeded. Never replay interrupted setup.

Stage check: stop one chat during setup and interrupt the daemon during another setup. After restart, verify the original process identities and command outcomes. Retry removal with a clean checkout, a dirty checkout, a foreign branch and a surviving writer; only the first may be removed. Verify that a failed removal decision and its Workspace phase agree after another restart.

### Schema and compatibility

An empty database receives schema 238, its initial rows and the complete migration receipt prefix in one immediate transaction. Later versions advance in order, one transaction per change and receipt, after the existing backup boundary. Schema 240 requires all legacy checkout permission changes to be settled. It discards obsolete Agent Goal check timings and route qualification results, not event coverage, Goal markers or checkpoint recovery evidence.

Writable and read-only opens verify the receipt sequence. The minimum supported version is 238. For an older Store, upgrade with 2acf2671 first. If the offline conversion left recovery pending, complete startup with that release before switching. Never replay a gap or open a newer schema with an older release. Verify a private update copy with `swarm --operator-check-store` before replacement.

Логически Task и Attempt принадлежат task controller, ProjectAssignment — project API, Runtime и Hold — harness supervisor, CheckRun — check runner, IntegrationStep — интегратору, Workspace — workspace. Контроллер передаёт типизированное изменение владельцу таблицы. Межсущностный переход выполняется одной транзакцией через методы владельцев; прямого SQL из демона и вызова соседнего контроллера нет. Task-specific проверки применяются к TaskAttempt; обычный chat сохраняет существующие Agent command semantics.

Реестр «таблица → модуль-владелец → вызывающие» строится по живой схеме и DML при открытии этапа 1, в store-owners.toml рядом с ratchet. Формат, исключения миграций и правила сравнения — [tools/README.md](../tools/README.md#реестр-владельцев-store-этап-1). Временные исключения — точные пары таблица/модуль, которые после первой фиксации можно только сокращать. Новые таблицы сразу имеют одного владельца. Старые количества таблиц и функций не задают целевую схему; этап 1 не требует переписать весь Store.

## Транзакция и намерения эффектов

1. Проверить id, principal и digest. Повтор возвращает прежний результат до нового эффекта.
2. Собрать актуальные факты внутри IMMEDIATE-транзакции. Проверить ExecutionScope owner identity; для нового эффекта TaskAttempt дополнительно проверить current authorized rev/gen/attempt_id, а для receipt существующего эффекта — исходную frozen rev fence и op_id. Capacity и применимые Hold проверяются для обоих scope; Task Gate — только для TaskAttempt; ProjectAssignment mutation проверяет текущий manager epoch/revision.
3. Записать переход, Event, результат admission и необходимые намерения. Для claim это Attempt, резерв ёмкости и команда запуска; для применения правки задачи — ревизия и export_pending. Отложенный edit сохраняет полное admission-тело и pending_edit_id по automata.md, не изменяя отправленную ревизию до исхода интеграции.
4. COMMIT. Только затем публиковать wake и исполнять намерения. Потерянный wake восстанавливается чтением незавершённого из Store.

Команда runtime имеет устойчивый op_id, immutable ExecutionScope owner identity, применимую frozen authorization fence, тип, payload и исход. TaskAttempt scope включает task/gen/attempt_id; Task command fence дополнительно включает rev. AgentGeneration scope включает agent_id/generation и использует существующую chat authorization binding. Отправитель после рестарта сверяет прежний op_id с Runtime; тот хранит приём и результат в своём журнале. Task outbox остаётся узким и Task-scoped по [automata.md](automata.md); обычные Agent command intents сохраняют своего существующего владельца. Unknown нативного эффекта остаётся unknown, даже если команда записана обеими сторонами.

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

Прямые команды локального владельца могут разделить один COMMIT, если уже ждут допуска. Писатель не ждёт заполнения группы. Сначала обслуживаются готовые Stop и Cancel в порядке очереди, отдельно — Create. Аудит обращения фиксируется до допуска команды. Делегированные запросы и решения Inbox сохраняют индивидуальную проверку полномочий.

В группе каждая команда получает свой SAVEPOINT. Предметный отказ откатывает только её изменения; квитанции и отказы возвращаются раздельно после общего COMMIT. Успешный ответ дополнительно ждёт долговечности записи команды в журнале управления. При неизвестном COMMIT вся группа остаётся без подтверждения. До возобновления записи и dispatch Store сверяет каждую исходную привязку (id, владелец, метод и digest). Группа не повторяется автоматически; повтор команды с той же привязкой возвращает сохранённый результат без второго перехода.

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
| Store | ProjectAssignment, Tasks, Attempt usage, scoped команды/доставки, допуски, журнал интегратора; writer | Online backup с source watermarks, control.log, журналы Runtime и сверка Git |
| work-truth.git | Ревизии task.md, journal.md, workflow, routes, triggers и инструкций; экспортёр демона | Повтор export_pending; приватный remote — опция |
| Репозиторий проекта | Код, ветки задач и archive-ref; агент коммитит в свой worktree, публикует forge-push | Fetch remote и сверка OID |
| Журнал runtime | Команды, нативные исходы, доставки и неотправленные события для любого ExecutionScope; файлом после выхода процесса владеет supervisor | Повтор пачек после backup watermark только при совпадении source/binding с сохранённым Runtime binding/start intent; файл сохраняется до покрытия последнего business source-cursor range и terminal-effect receipt; связанные ACK metadata идут с покрытым диапазоном |
| Память | Ограниченные preview и прогресс | Можно потерять при рестарте |

Секреты и полные транскрипты провайдера не копируются в эти журналы. Нативная сессия остаётся у харнесса.

### Журнал команд владельца и backup

Owner `task.create`, `task.edit`, and `task.cancel` commit a pending journal record in the same transaction as the admission receipt, Event range, and intent. Later owner controls use the same ordered boundary. The append owner takes a bounded prefix of already committed frames without waiting for more. It appends those frames in order, syncs `control.log` once and atomically publishes a separately synced `control.head` with the last sequence, end position and final frame hash. Each frame includes the preceding frame hash and the original command ID, principal, digest, and payload. Only then does the Store acknowledge the entire prefix in one transaction, checking every sequence and hash against the oldest pending obligation. A mismatch rolls back the whole acknowledgement. Replies, Task dispatch, and pending definition exports wait for that boundary. A write failure leaves the command outcome unknown to the caller. A same-ID retry settles the journal without repeating the transition.

For local Owner field edits, a v2 frame retains the original field-intent fingerprint as well as the canonical full definition used to replay. Restore recreates the fingerprint in the same admission receipt; it neither reprojects the patch nor derives its identity from the current definition. A v1 frame cannot prove field intent absent from the snapshot.

Before drain, verify that the running release advertises control compatibility level 14. This level supports frame versions 1–3. Rollback checks the actual frames and Store watermark. The release still advertises the 768 KiB checkout ACL journal limit for older updaters. New updaters do not scan journal sizes.

Successful mutation receipt readback uses the same exact-ID journal boundary as submit. A committed admission whose control record is still pending returns AdmissionUnknown; its existence is not a durable ACK. This includes task.edit.get. A read does not create another journal or repeat the mutation, and a client keeps the original intent until the existing journal owner completes it.

At boot the daemon drains obligations in Store order before workers start. Bytes beyond the head must match an exact prefix of the ordered pending frames, possibly ending inside a frame. Only missing bytes are appended. If the head already covers pending frames, recovery verifies them before acknowledgement. An older release can read settled groups but cannot resume multiple frames beyond the head. Finish recovery with the current release before such a rollback. If the log runs ahead of the Store watermark, boot requires the entire ordered tail through the independent head and a contiguous sequence of original Store Event ranges from the restored snapshot. A frame can cover an immediately preceding `owner.submitted` Event for the same method and mutation ID. A gap in either range, a missing witness, or an admission result that differs from the original keeps dispatch closed. Replay uses the original IDs, timestamps, and revision fences and checks each regenerated admission before committing it. It preserves child membership and scope and retains live Workspace custody until stop is proven. The owner notice names the gap and asks for an unmodified matching Store backup or WAL together with the complete log and head before restart.

The Stage 3 owner journal uses the durable sequence and digest from the copied SQLite snapshot. The update backup manifest binds them and the Store Event high-water to the backup file hash. Runtime source evidence is required for replay across gaps containing other Store events.

Каждый завершённый online backup публикуется с versioned manifest, который содержит hash backup-файла, Store Event.seq high-water, границу control.log и для каждого известного runtime source_id его последний committed `source_cursor`, immutable ExecutionScope owner binding (runtime_id, AgentGeneration{agent_id,generation} либо TaskAttempt{task_id,gen,attempt_id}), текущую authorized rev для TaskAttempt, optional workspace, start_op_id и terminal-effect receipts с исходными frozen fences. Значения source/cursor/binding/fence/receipt снимаются из того же SQLite snapshot. `source_cursor` нумерует только business/event записи `events.put`; он не является физическим `frame_seq` runtime journal. Records beyond the snapshot watermark remain in the replay tail. Pending records included in the snapshot are matched by their original ID and digest. Manifest становится признаком завершённого backup только после fsync backup и manifest и публикации completion marker. Незавершённая копия не продвигает watermark. ACK runtime по-прежнему подтверждает COMMIT и снимает обязанность повторно передать пачку в текущем Store, но не разрешает повтор нативного эффекта и не удаляет кадры напрямую. Compaction watermarks относятся к бизнес/source cursor range; ACK receipt frame является метаданными покрываемого диапазона, не отдельным source event, и compact-ится вместе с ним. Это watermark компактации, а не ещё один event store.

Runtime journals — файлы с возрастающим физическим `frame_seq`, append-only записями и compaction только префикса в каталоге данных с устойчивой идентичностью source/binding; их discovery и удаление принадлежат supervisor и продолжаются после выхода Runtime. Store сообщает новый compaction watermark только после завершения backup. Если старые backup остаются fallback, watermark не превышает наименьший per-source cursor среди всех предлагаемых restore points; для источника, отсутствующего в backup manifest, cursor равен 0. Физический префикс можно обрезать только пока каждый его business/event record покрыт source cursor watermark каждого сохранённого fallback и каждый native effect в префиксе имеет сохранённый terminal receipt/outcome в этих restore points. Незавершённый/unknown effect не даёт обрезать префикс за собой, даже когда более поздние source cursors уже подтверждены. Связанные ACK receipt frames compact-ятся вместе с покрываемым диапазоном и не подлежат повторной отправке/ACK как событие; физические frame_seq остаются только для порядка surviving frames и сами не продлевают retention покрытых записей. Старый backup перестаёт быть fallback только после durable публикации более нового проверенного полного backup. Runtime journal удаляется, только когда все остающиеся restore points покрывают последний business source cursor и terminal effect receipt. До соответствующего watermark кадры сохраняются независимо от ACK. У журнала есть жёсткий байтовый предел; backup запускается до достижения предела, а при его недоступности backpressure закрывает новые durable effects и не даёт ложный ACK. Хранение хвоста поэтому конечно, а отсутствие места не приводит к его молчаливому удалению.

При восстановлении сначала проверяются backup hash/manifest, затем control.log и runtime source tails после своих границ сопоставляются и объединяются по исходному Store Event.seq; после этого сверяются runtime и Git, и лишь затем открывается dispatch. Source-local sequence сохраняет порядок внутри одного Runtime, но не задаёт порядок относительно команд владельца или других Runtime. Поэтому runtime tail replay-ится только если source receipt доказывает исходный диапазон Store Event.seq и snapshot содержит точный ExecutionScope owner binding, per-effect frozen fences и исходный start intent. ACK-loss кадр без сохранённого commit receipt может означать как committed, так и не committed событие; если backup/WAL/receipt не доказывает его исходное положение среди остальных tail-записей, replay не угадывает порядок. Кадр нового Runtime после backup сам по себе не доказывает, что отсутствующий scope или команда запуска были приняты и авторизованы; восстановление не создаёт их из runtime payload. Если tail указывает на scope/binding, которого нет в snapshot и control.log не восстанавливает, отсутствует требуемый кадр/receipt, либо не доказан межпоточный порядок, Store сохраняет журнал, пишет диагностический факт с точным scope/start_op_id/event id и недостающим доказательством, оставляет dispatch закрытым и сообщает владельцу, какое полное backup/WAL/receipt свидетельство требуется. TaskAttempt usage восстанавливается по исходной квитанции с тем же Attempt fence. AgentGeneration accounting восстанавливается только по той же source binding и terminal receipts; неизвестный расход не обнуляет резерв. Ручная сверка не оживляет старое или отозванное поколение. Порядок определяется исходным Store Event.seq, а не временем клиентского ULID.

### Work-truth.git

Экспортёр последовательно коммитит ревизии с родителями; сбой между COMMIT Store и Git восстанавливается из export_pending. Проверка текущего task/rev и содержимого не даёт второму исполнению экспортёра добавить дубликат. The exporter publishes revisions in order by compare-and-swap of the Task ref from the commit of the parent revision. After a lost response it reads the ref: a tip with the same task, rev, parent and content digest acknowledges the pending row; a tip still at the parent revision means the export is published again; any other tip keeps the row pending, stops the exporter for this Task and shows the owner the reason. Прямая правка файлов отклоняется сверкой и не меняет задачу. Копия `.swarm/task.md` в worktree односторонняя и исключена из Git проекта.

Workflow и routes имеют один записываемый источник. Их правка проходит проверку схемы и тот же механизм сохранения ревизии. Перенос задачи между машинами и отдельная cache.db отложены до конкретного потребителя.

## Хранение и приёмка

Event — 30 дней; Stop, Verdict и Gate — без срока; финальные Delivery и id дедупликации — 7 дней. Незавершённые команды, outbox и unknown не удаляются по возрасту. Runtime обрезает физический prefix только когда его business/event records покрыты source-cursor watermark всех предлагаемых restore points и terminal effects в нём имеют сохранённые receipt/outcome; связанные ACK receipt frames обрезаются с покрываемым диапазоном и не задают отдельный watermark. Переполнение возвращает ошибку и закрывает durable admission до освобождения места или успешного backup.

Приёмка: повтор claim даёт одного исполнителя; COMMIT без ACK возвращает прежний результат; COMMIT без Git-экспорта восстанавливает ту же ревизию; потерянный ответ runtime не создаёт второй запуск; backup не отменяет подтверждённый cancel. Сценарии [2–3, 12, 16, 22–23](scenarios.md). Нагрузку writer меряют на целевом пути и машине, отдельно от прототипа.

# Демон: супервизия, захват, сверка (eliot-daemon)

> Целевой контракт v2.6, уточнён 02.12.2026. [Архитектура](../ARCHITECTURE.md), [граф](../GRAPH.md), [сценарии](scenarios.md).

**Зачем.** Падение участника не теряет Task или обычную чат-сессию и не останавливает независимые проекты.

**Владеет.** Дерево супервизии, scheduler, восстановление Runtime для обоих immutable ExecutionScope вариантов (`AgentGeneration` и `TaskAttempt`), дедуплицированная очередь reconcile и эксклюзивное владение каталогом данных. Политикой Task владеет task controller, project assignment — project API, SQL — Store.

**Вход.** События Store и runtime, wake, ближайшие дедлайны, типизированные запросы API.

**Выход.** Условные переходы Store, долговечные команды runtime, работа интегратору и уведомления.

**Инварианты.** Эффект после COMMIT; каждый Runtime и receipt остаётся привязан к исходному ExecutionScope; Task rev/gen/attempt_id и project manager epoch/revision проверяются до соответствующей мутации; неизвестный исход сначала сверяется; контроллеры общаются через Store/Event; блокирующее IO вне исполнительных потоков tokio.

**Зависит от.** [store.md](store.md), [runtime.md](runtime.md), [task-controller.md](task-controller.md), [integrator.md](integrator.md).

**Статус.** Runtime adoption and platform stop evidence are Stage 6 targets. Current boot recovery reads committed Task intents before dispatch and uses the retained custody proof and same-session resume path. The Windows daemon runs as a per-user scheduled task. [Measured status](../STATUS.md).

Донор: `crates/eliot-daemon/src/router/goals.rs`, `automation.rs` (событийное пробуждение), `platform/`, `crates/eliot-client/src/startup.rs`, `workspaces.rs` (платформенные операции); границы переноса — [code-map.toml](../code-map.toml). Stage 6 source anchors at the opening base are `crates/eliot-daemon/src/router/command/task_execution.rs:80`, `crates/eliot-daemon/src/router/command/task_execution.rs:514`, `crates/eliot/src/cli/autostart/windows.rs:96`. Restart exhaustion uses the shared limit at `crates/eliot-daemon/src/crash.rs:114`, the systemd unit at `crates/eliot/src/cli/autostart/linux.rs:320`, the scheduled action at `crates/eliot/src/cli/autostart/windows.rs:28`, and the container exit at `crates/eliot-daemon/src/platform/unix/supervisor.rs:620`. Check the maintenance wake in `crates/eliot-daemon/src/daemon/maintenance_worker.rs:527` and registration and readback in `crates/eliot-daemon/src/daemon/restart_recovery.rs:31` and `crates/eliot-daemon/src/daemon/restart_recovery.rs:162`.
The native Linux installation enables the optional user unit at [autostart/linux.rs:65](../../../crates/eliot/src/cli/autostart/linux.rs#L65) and writes the daemon-only foreground command and retry policy at [autostart/linux.rs:290](../../../crates/eliot/src/cli/autostart/linux.rs#L290). The daemon takes the exclusive data-directory lock at [daemon.rs:236](../../../crates/eliot-daemon/src/daemon.rs#L236).

## Дерево супервизии

| Участник | Что наблюдает | При отказе |
| --- | --- | --- |
| Системная служба, контейнер или локальный супервизор | Процесс демона | Перезапуск с лимитом, запись причины для владельца |
| Демон | Writer, контроллеры, API | Отказ writer закрывает dispatch и завершает демон; прочие акторы перезапускаются независимо |
| Harness supervisor | Actor и Runtime каждого immutable ExecutionScope | Переподключение либо подтверждение смерти и resume |
| Интегратор на репозиторий | Очередь и check runner | Сверка незавершённого шага; чужие репозитории продолжают |
| Runtime вне дерева демона | Харнесс, его процессы и дедлайны | Контракт A: смерть runtime прерывает исполнение, работа остаётся в Task и Git |
| Forge process | Короткий forge/Git вызов | Изолированная Git-конфигурация и явно выбранная auth; ответ или unknown по записанному шагу |

На Windows и Linux самостоятельный демон после публикации endpoint запускает наблюдателя своего instance ID. Чистое завершение закрывает наблюдение явным сигналом. При обрыве канала супервизор проверяет смерть исходного процесса, отметку остановки владельцем и наличие другого демона. Следующий процесс импортирует свидетельство сбоя в Owner Inbox. Запуск через планировщик Windows использует тот же цикл перезапуска. Контейнер и systemd сохраняют управление своими процессами. Источники — [daemon](../../../crates/eliot-daemon/src/daemon.rs#L938), [autostart](../../../crates/eliot/src/cli/autostart.rs#L36).

Раз в минуту отдельный worker читает ожидающие операции Store. После трёх минут без перехода у старейшей операции контроллера он открывает Owner Envelope с кодом, причиной и идентификатором. Запись идёт прямо в Inbox, минуя очередь команд. Исчезновение причины закрывает сообщение. Перечень наблюдаемых очередей — [queries](../../../crates/eliot-store/src/tasks/queries.rs#L146). Проверка по коду, остановка демона на стенде не выполнялась.

On Windows, the Owner CLI uses local Task Scheduler COM for the current user's logon task. The task uses an interactive token with least privilege. A dry run never registers or deletes a task. Update and removal require an exact owned name, description and principal. The CLI reads back the registered properties or confirmed absence and does not retry an uncertain mutation.

In the supported Linux image, the in-container supervisor starts the foreground daemon and detached Runtimes separately. A daemon-only replacement uses the shared readback in [runtime.md](runtime.md#граница-отказа). Docker's restart policy applies to the container as a whole. The optional native Linux installer enables a foreground daemon unit under the user's systemd manager with its default group-wide teardown. [docker/Dockerfile:84](../../../docker/Dockerfile#L84), [docker/README.md:25](../../../docker/README.md#L25), [systemd.kill](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html#KillMode=).

В локальном профиле Runtime и forge process запускаются отдельными процессами под той же учётной записью; отдельная ОС-учётка не требуется и не заявляется как граница. При настроенном App token он остаётся в forge process и не передаётся агенту, но отдельный процесс того же пользователя не защищён от произвольного hostile same-user кода. Hardened deployment может выделить forge process отдельную ОС-учётку. macOS не допускается до платформенной квалификации этапа 6.

Стартовые пределы: агент — не больше 3 падений за скользящие 10 минут. Это политика, не измеренный оптимум. Исчерпание лимита агента даёт Stop restart_limit, Hold cooldown и разбор, а не бесконечный локальный retry.

Daemon supervision shares a limit of four starts in four minutes. The systemd user unit waits 48 seconds after failure so that the request beyond the burst can reach the native limit within the window. With systemd 251 or later, its `OnFailure` service records `start-limit-hit` using the failed invocation ID. The Windows scheduled action supervises its foreground daemon at 60-second intervals and stops after recording exhaustion. The image supervisor keeps its existing backoff and exits nonzero after recording exhaustion in the data volume. Docker then applies the container's restart policy. [systemd service restart scheduling](https://github.com/systemd/systemd/blob/v257/src/core/service.c), [systemd.exec](https://manpages.debian.org/trixie/systemd/systemd.exec.5.en.html).

`swarm daemon install` updates an existing owned Windows task or systemd user unit to use the new reporting path. `swarm status` reads the private record with the reason and recovery action while the daemon is down. On recovery the Store imports one redacted Owner Envelope by the crash identity before Swarm removes the pending file.

### Локальный канал Windows

- CLI подключается к именованному pipe, имя которого определяется выбранным data-dir/экземпляром демона. DACL разрешает подключение текущему владельцу, а `PIPE_REJECT_REMOTE_CLIENTS` отказывает клиентам по сети; права текущей учётки не разделяют владельца, daemon и его агента.
- При соединении стороны сверяют daemon instance и `proto_version`. Для владельческого RPC используется owner principal, для hook/runtime — credential текущей ExecutionScope owner binding. TaskAttempt дополнительно проверяет актуальную rev перед новым действием, а поздний receipt привязывает к исходной frozen rev/gen/attempt_id. Один PID, pipe path, environment marker или SID не доказывает полномочия scope.
- API server проверяет process identity и OS token клиента; CLI проверяет identity listener до доверия его ответам. Windows предоставляет PID клиента и сервера через [GetNamedPipeClientProcessId](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-getnamedpipeclientprocessid) и [GetNamedPipeServerProcessId](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-getnamedpipeserverprocessid). Один PID не доказывает trust; ACL, instance/protocol handshake и credential проверяются на Windows.
- Owner principal задаёт полномочие внутри приложения, но локальная pipe ACL/SID не доказывает присутствие владельца-человека: hostile agent shell под той же учёткой может обращаться к доступному ему CLI/pipe. Это не обещает барьер approval против same-user кода.
- Эти правила защищают от удалённого клиента, чужой учётки и случайной подмены endpoint. Same-user процесс может иметь те же права Windows; это не локальный sandbox.
- Источник флага remote-client: [Microsoft CreateNamedPipeW](https://learn.microsoft.com/en-us/windows/win32/api/namedpipeapi/nf-namedpipeapi-createnamedpipew). Конкретные ACL, handshake и server identity проверяются на Windows; перечисленные настройки сами по себе не являются результатом прогона.

## Захват задачи

До claim демон проверяет запас места на диске. В IMMEDIATE-транзакции Store учитывает результат проверки, проверяет idempotency/admission, статус ready, актуальную rev, зависимости, область записи, ёмкость аккаунта и маршрута, Hold. При допуске та же транзакция фиксирует статус claimed, новый executor Attempt, gen и намерение запуска. Обычный чат идёт через AgentGeneration и тот же supervisor/custody/delivery/capacity путь, без фиктивных Task, Attempt или gates. Project manager mutation проверяет актуальный ProjectAssignment epoch/revision; stale manager epoch отвергается.

Вне транзакции можно читать профиль и Git, но резервирование worktree и нативный запуск выполняются **после** записи намерения. Повтор подготовки по тому же Attempt возвращает тот же Workspace. Сбой между claim и подготовкой не создаёт второй Attempt. Ошибка подготовки завершается фактом launch_failed; claim_ttl отзывает опоздавший запуск по его id. Правила — [automata.md](automata.md).

Start custody. Before the dispatcher marks a start intent `sending`, it records launch custody in the Store: op_id, attempt_id, Workspace and the resolved executable. The process receives attempt_id and op_id in its explicit environment, and its PID with process start time is added to the custody record as soon as it is known. After a restart, a `sending` or `unknown` start is resolved only by authoritative correlation with this op_id or attempt_id. Before the Stage 6 runtime, the plugin host stops a live recorded process whose identity matches, proves its family exited, and resumes the same recorded native session under the same Attempt. Resume does not replay input already sent to that session. Live adoption arrives with the Stage 6 runtime. The same op_id is published again before the claim deadline only when the adapter proves that no process and no native session exist for this op_id. A harness whose session list carries no such correlation cannot prove absence. Any other result stays `unknown`: no retry, bounded stop and reap only for processes whose custody is recorded, the Workspace and the account slot stay held, and the owner gets the reason and the next automatic step. Claim TTL then follows the stopping/readback path of automata.md, and a new claim gets a different Workspace under the quarantine rule.

Claim deadline after a restart. The claim deadline is an absolute UTC time stored in the Attempt at claim. Recovery runs before dispatch resumes, in this order: readback of `sending`/`unknown` starts, then `claim_ttl` for claims whose deadline has passed, then publication of the remaining `planned` starts. A claim whose start was still `planned` (never sent) is not expired by daemon downtime: recovery re-arms its deadline once to now + claim TTL and records that. Readback of a start whose claim deadline has already passed settles evidence and accounting only: a found Runtime does not enter `running` and gets the stop intent of `claim_ttl`. A revoked Attempt keeps its Workspace fenced and its account slot until the process exit is proven; quarantine lets a new executor work in a different Workspace but does not release the old slot.

GitHub для claim не нужен: определения и состояние локальны. В первой волне один каталог Store принадлежит одному демону. Второй демон с тем же каталогом отвергается эксклюзивной блокировкой; отдельный QA-каталог не даёт права управлять рабочими задачами или процессами первого.

### Отказ Store и полный диск

Если durable-запись получает FULL/IOERR или исход COMMIT нельзя установить, демон закрывает admission/dispatch и не выполняет новые external effects. Он не crash-loop-ит ради повторения той же записи и не объявляет неподтверждённый RPC принятым. При явном owner stop, который не удалось durable зафиксировать, демон best-effort физически останавливает известные local runtimes, возвращает `degraded/unavailable` (не accepted) и оставляет запуск закрытым до сверки Store, runtime journal и Git после восстановления места. Для remote sessions без подтверждённого cancel исход остаётся unknown/orphan. Recovery транзакций и журналов принадлежит [store.md](store.md); резервная полоса управления в норме помогает при backlog, но не превращает полный диск в durable ACK. Закрытие dispatch сообщается владельцу вне Store тем же путём, что исчерпание лимита перезапусков (`swarm status` и crash record): причина и что нужно освободить или восстановить.

## Восстановление и смена поколения

Падение actor в демоне означает переподключение к прежнему Runtime. Смерть Runtime означает проверку семейства процессов, затем resume той же нативной сессии и immutable ExecutionScope. Для TaskAttempt смена харнесса или отказ от resume — новый Attempt через gate replace_executor; для AgentGeneration используется существующий chat handoff contract. Ни один из путей не переназначает старые receipts новому владельцу.

Смена поколения имеет три границы:

1. Store отзывает старые полномочия и фиксирует новое поколение/намерение. Task revision update сохраняет Attempt/ExecutionScope owner identity, но меняет authorized rev для новых действий; уже начатые эффекты остаются под исходными frozen fences. Смена owner identity использует новый scope.
2. Runtime получает idempotent cancel/interrupt и сохраняет запрос. Ответ «запрос принят» ещё не подтверждает остановку.
3. Runtime/сверка подтверждает завершённый ход, выход всех подконтрольных процессов и дочитанный поток. Только после этого возможны WIP-коммит и передача Workspace.

После подтверждения выхода и дочитывания источника Workspace сохраняет изменённые файлы executor в WIP через отдельный Git index. Betterleaks сканирует диапазон до точного OID. Store закрепляет OID и ключ сканирования за исходным start перед созданием `refs/swarm/wip/<oid>`. Подтверждённый stop сохраняет тот же OID после чтения ref. Передача следующему executor и `refs/swarm/archive/<task>-g<n>` используют этот OID. Удаление checkout требует отдельной проверки чистоты. При недоступном сканировании, находке или неизвестном исходе ref передача ждёт сверки.

Если остановку нельзя подтвердить, соответствующий Workspace остаётся в quarantine; новый Task executor получает отдельное место от согласованного SHA. Новое поколение любого scope не разрешает повторить неизвестный внешний эффект старого. Для remote вместо PID сверяется external_ref; отсутствие API отмены даёт orphan, а не фиктивную остановку.

The Owner Inbox shows retained restart capacity on the exact stopped or lost Agent generation and links to its inspection. Recovery subscribes before inventory and repeats the same pass on process exit, a matching Store change or missed events. Windows waits on a recorded process or Job member and Linux on a process or group member. Unreadable custody keeps the reservation and one scoped wait. The shared maintenance pass wakes pending generations even if no process is observable or an exit watch failed. A failed inventory leaves the prior subscriptions and pending generations intact. A fresh pass checks custody and arms new exit waits. Release still requires the existing closure and source-drain evidence for that generation. The Inbox item disappears when the reservation is released or transferred.

## Сверка вместо доверия

Watch — сигнал перечитать, а не журнал. Controller держит очередь ключей Task с дедупликацией, читает Store при старте, после отставания и по ближайшему дедлайну. Нет общего actor-фреймворка поверх tokio.

| Инвариант | Действие при расхождении |
| --- | --- |
| Ревизия Task экспортирована | Дописать ту же ревизию из export_pending |
| Успешный push имеет IntegrationStep и done | Прочитать origin, доказать достижимость new_oid шага, затем завершить Task |
| Task done имеет основание | Для change — достижимый merged_oid; для report/no_change/родителя — своё основание из automata; отсутствие основания — тревога |
| Коммит remote известен | Чужой необъяснённый коммит — тревога и разбор; трейлер не доказательство |
| running имеет актуальный runtime | Проверить identity и остановку; resume либо held, не новый gen по одному таймауту |
| claimed без завершённого запуска | claim_ttl/launch_failed по автомату; поздний runtime отвергается, Workspace не освобождается без остановки |
| Шаг/команда с неизвестным исходом | Прочитать origin или runtime по сохранённому id, не отправлять эффект вслепую |

Курсор сверки Git хранится в Store. После восстановления backup сначала применяются подтверждённые команды владельца; replay/adopt runtime tails требует точного исходного scope, source receipt и start intent. Старые поколения не оживают до сверки.

Elapsed timers controller при простое процесса не объявляются истёкшими только по wall clock. После рестарта сначала сверяются runtime, его durable elapsed time и фактические исходы. Сроки, зависящие от календарного времени (Grant, JWT, cron, retention), используют UTC и проверяются после resume/reboot; monotonic counters не сериализуются через reboot. Локальный сон ОС не входит в интервалы runtime по контракту [runtime.md](runtime.md). При подозрительном скачке UTC новые remote-auth действия ждут достоверного времени. Общая классификация сроков и сон описаны в [operations.md](operations.md).

## Слои и API

```mermaid
graph TD
  API["API и проверка полномочий"] --> Controllers["Контроллеры"]
  Controllers --> Ports["Runtime, Git, checks, notify"]
  Ports --> Base["Platform, config, logging"]
  Controllers --> Store["Типизированный Store API"]
```

Контроллеры не вызывают друг друга напрямую; Event и транзакции передают работу. Порты не знают контроллеров. Scheduler обеспечивает справедливость между проектами и принимает ёмкость/Hold из снимка claim.

Дедлайн обработчика RPC по умолчанию 30 секунд. Timeout возвращает id принятой операции; он не отменяет уже зафиксированную команду. Повтор/чтение того же id возвращает результат или in_progress. Блокирующие Git, SQLite и файлы обслуживаются выделенным потоком или spawn_blocking.

## Приёмка

Сценарии [1–3, 6–7, 12, 16, 22–24](scenarios.md): демон переживает отдельный отказ actor; рестарт не заменяет живые Attempt; поздний запуск не пишет в чужое место; независимый репозиторий продолжает при проблеме одного интегратора. Qualify scheduled-task restart and Runtime custody on Windows. In the supported Linux image qualify daemon-only replacement and recovery after container restart.

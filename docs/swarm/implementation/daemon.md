# Демон: супервизия, захват, сверка (eliot-daemon)

> Целевой контракт v2.6, уточнён 02.12.2026. [Архитектура](../ARCHITECTURE.md), [граф](../GRAPH.md), [сценарии](scenarios.md).

**Зачем.** Падение участника не теряет Task или обычную чат-сессию и не останавливает независимые проекты.

**Владеет.** Дерево супервизии, scheduler, восстановление Runtime для обоих immutable ExecutionScope вариантов (`AgentGeneration` и `TaskAttempt`), дедуплицированная очередь reconcile и эксклюзивное владение каталогом данных. Политикой Task владеет task controller, project assignment — project API, SQL — Store.

**Вход.** События Store и runtime, wake, ближайшие дедлайны, типизированные запросы API.

**Выход.** Условные переходы Store, долговечные команды runtime, работа интегратору и уведомления.

**Инварианты.** Эффект после COMMIT; каждый Runtime и receipt остаётся привязан к исходному ExecutionScope; Task rev/gen/attempt_id и project manager epoch/revision проверяются до соответствующей мутации; неизвестный исход сначала сверяется; контроллеры общаются через Store/Event; блокирующее IO вне исполнительных потоков tokio.

**Зависит от.** [store.md](store.md), [runtime.md](runtime.md), [task-controller.md](task-controller.md), [integrator.md](integrator.md).

**Статус.** Runtime adoption and platform stop evidence are Stage 6 targets. Current boot recovery reads committed Task intents before dispatch and uses the retained custody proof and same-session resume path. [Measured status](../STATUS.md).

Донор: событийное пробуждение и платформенные операции — [карта переноса](../code-map.toml).

## Дерево супервизии

| Участник | Что наблюдает | При отказе |
| --- | --- | --- |
| User or container supervisor | Процесс демона | Растущая пауза после сбоя; подтверждённый постоянный отказ ждёт изменения входа |
| Демон | Writer, контроллеры, API | Отказ writer закрывает dispatch и завершает демон; прочие акторы перезапускаются независимо |
| Harness supervisor | Actor и Runtime каждого immutable ExecutionScope | Переподключение либо подтверждение смерти и resume |
| Интегратор на репозиторий | Очередь и check runner | Сверка незавершённого шага; чужие репозитории продолжают |
| Runtime вне дерева демона | Харнесс, его процессы и дедлайны | Контракт A: смерть runtime прерывает исполнение, работа остаётся в Task и Git |
| Forge process | Короткий forge/Git вызов | Изолированная Git-конфигурация и явно выбранная auth; ответ или unknown по записанному шагу |

On Windows the Owner CLI registers one hidden supervisor per canonical data directory under `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`. The value name is `Eliot Swarm ` plus the first 16 characters of the directory hash (28 characters total). Install starts it immediately outside the caller's Job. At user logon (not boot) Windows starts it without the scheduler's Job, which denied breakaway on Windows 11 (27.12.2026, release 25594de9). An entry disabled in Startup Apps stays disabled. Windows ignores the Run value in Safe Mode.

Measured 28.12.2026 on Windows 11 build 26300: the first real logon after a reboot did not start Swarm. The Run value written 27.12 (176-character command, readable and enabled) never appeared in the Microsoft-Windows-Shell-Core/Operational log (events 9705-9708), which showed Explorer starting every enabled neighbour and ending the enumeration without a record for ours. Ours was last and differed from the working neighbours only by its 83-character name against at most 34. An Explorer name limit is a hypothesis, not a documented fact; the short name costs nothing and the next logon tests it. Install writes the short name and deletes the retired 83-character value of the same data directory only after the new value reads back; uninstall removes both.

The logon entry names the installed swarm.exe, never a staged image; the supervisor selection determines which release runs.

Install and uninstall retire the matching legacy task only after checking its identity and principal. The CLI confirms the Run value or its absence; dry-run displays the exact registration without mutation. Uninstall leaves a running daemon alone and its supervisor exits when that daemon stops.

**Срок жизни на Windows.** По умолчанию запуск при входе выключен. Настройка показывает реальную регистрацию этого каталога и использует те же установку и удаление, что CLI. Чужую или непонятную запись не заменяют. При включённом автозапуске демон остаётся работать без окон. Закрытие окна не завершает демон, запущенный отдельно через CLI, стенд или при входе.

Демон, запущенный приложением, сам учитывает открытые окна по локальным процессам. При обновлении или перезапуске продукта замена наследует происхождение запуска, а окна подключаются заново. При закрытии последнего окна без активной работы демон сразу начинает штатный drain. При активной работе владелец видит список и может отменить закрытие, оставить Swarm работать в фоне либо остановить работу и закрыть окно. Остановка использует обычные команды Stop с проверкой целей и доказательствами завершения; остановленные Task остаются на паузе владельца до продолжения.

В фоне, в том числе после сбоя окна, допуск не меняется: демон принимает команды, разбирает очереди, публикует результаты, выполняет повторы и триггеры. Без окон после 30 секунд непрерывного простоя начинается штатный drain. Ходы, принятые и ожидающие отправки сообщения, выполняемые попытки, проверки и интеграции прерывают простой. Ожидание человека, провайдера или срока без исполнения не удерживает демон; работа возобновляется при следующем запуске. Гонку с новой командой решает обычный барьер drain. Открытие окна прерывает отсчёт, а после начала drain окно ждёт выхода прежнего процесса и повторяет запуск. Завершение сеанса не требует диалога.

Обычный drain, в том числе по команде `daemon stop --drain`, не допускает новых попыток ни одной роли и новых публикаций: готовые Task и кандидаты остаются в очереди до следующего запуска. Принятая работа завершается в обычном порядке, если только владелец при закрытии окна не выбрал остановку: тогда демон сначала закрывает допуск, а затем останавливает всю работу, принятую до этого момента. Порядок замены при обновлении не меняется.

In the supported Linux image, the in-container supervisor starts the foreground daemon and detached Runtimes separately. A daemon-only replacement uses the shared readback in [runtime.md](runtime.md#граница-отказа). Docker's restart policy applies to the container as a whole. The native user unit retains systemd’s default group-wide teardown. [docker/Dockerfile:84](../../../docker/Dockerfile#L84), [docker/README.md:25](../../../docker/README.md#L25), [systemd.kill](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html#KillMode=).

В локальном профиле Runtime и forge process запускаются отдельными процессами под той же учётной записью; отдельная ОС-учётка не требуется и не заявляется как граница. При настроенном App token он остаётся в forge process и не передаётся агенту, но отдельный процесс того же пользователя не защищён от произвольного hostile same-user кода. Hardened deployment может выделить forge process отдельную ОС-учётку. macOS не допускается до платформенной квалификации этапа 6.

On Linux install enables and starts the systemd user unit for the user default target. On both platforms only `daemon run-scheduled-daemon` restarts the daemon. It holds `supervisor.lock`, waits out a different daemon holding `daemon.lock`, and checks for a new Owner stop before each launch. While another holder owns the operator transition, the supervisor starts only an open handoff from that transition; a selection made before the transition never starts inside it. Reinstalling a release that is already selected and running keeps its selection; otherwise reinstall writes a new selection, which also releases a Release hold. Installing another release takes effect when the running daemon exits. On demand, CLI and desktop start the installed supervisor detached if its lock is free, never the daemon directly. Runtime only reconnects.

Restart or writer stall exits 75 for a live supervisor. Other crashes retry after a growing delay without a start budget. Three consecutive short runs or failed launches produce one notice, not a stop. On Windows the daemon exits 80 if it is inside a Job. The notice includes the OS launch error or exit code when available, never raw child output. A run lasting the startup window resets the delay.

Configuration refusal (78) and incompatible Store schema (79) wait for a change to the relevant configuration, Store/WAL or release selection. Unverifiable image evidence waits for a new selection. `swarm status` reads the single pending reason and recovery action while offline; recovery imports it by identity as an Owner Envelope. Older exhaustion records remain readable. Verify on Stage per backlog 1a.3, including more than four crashes, an unchanged invalid config followed by correction, and an incompatible Store on a disposable root.

### Локальный канал Windows

- CLI подключается к именованному pipe, имя которого определяется выбранным data-dir/экземпляром демона. DACL разрешает подключение текущему владельцу, а `PIPE_REJECT_REMOTE_CLIENTS` отказывает клиентам по сети; права текущей учётки не разделяют владельца, daemon и его агента.
- При соединении стороны сверяют daemon instance и `proto_version`. Для владельческого RPC используется owner principal, для hook/runtime — credential текущей ExecutionScope owner binding. TaskAttempt дополнительно проверяет актуальную rev перед новым действием, а поздний receipt привязывает к исходной frozen rev/gen/attempt_id. Один PID, pipe path, environment marker или SID не доказывает полномочия scope.
- API server проверяет process identity и OS token клиента; CLI проверяет identity listener до доверия его ответам. Windows предоставляет PID клиента и сервера через [GetNamedPipeClientProcessId](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-getnamedpipeclientprocessid) и [GetNamedPipeServerProcessId](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-getnamedpipeserverprocessid). Один PID не доказывает trust; ACL, instance/protocol handshake и credential проверяются на Windows.
- Owner principal задаёт полномочие внутри приложения, но локальная pipe ACL/SID не доказывает присутствие владельца-человека: hostile agent shell под той же учёткой может обращаться к доступному ему CLI/pipe. Это не обещает барьер approval против same-user кода.
- Эти правила защищают от удалённого клиента, чужой учётки и случайной подмены endpoint. Same-user процесс может иметь те же права Windows; это не локальный sandbox.
- Источник флага remote-client: [Microsoft CreateNamedPipeW](https://learn.microsoft.com/en-us/windows/win32/api/namedpipeapi/nf-namedpipeapi-createnamedpipew). Конкретные ACL, handshake и server identity проверяются на Windows; перечисленные настройки сами по себе не являются результатом прогона.

## Захват задачи

До claim демон проверяет запас места на диске. В IMMEDIATE-транзакции Store учитывает результат проверки, проверяет idempotency/admission, статус ready, актуальную rev, зависимости, область записи, ёмкость аккаунта и маршрута, Hold. При допуске та же транзакция фиксирует статус claimed, новый executor Attempt, gen и намерение запуска. Обычный чат идёт через AgentGeneration и тот же supervisor/custody/delivery/capacity путь, без фиктивных Task, Attempt или gates. Project manager mutation проверяет актуальный ProjectAssignment epoch/revision; stale manager epoch отвергается.

Вне транзакции можно читать профиль и Git, но резервирование worktree и нативный запуск выполняются **после** записи намерения. Повтор подготовки по тому же Attempt возвращает тот же Workspace. Сбой между claim и подготовкой не создаёт второй Attempt. Ошибка подготовки завершается фактом launch_failed. Правила — [automata.md](automata.md).

Start custody. Before the dispatcher marks a start intent `sending`, it records launch custody in the Store: op_id, attempt_id, Workspace and the resolved executable. The process receives attempt_id and op_id in its explicit environment, and its PID with process start time is added to the custody record as soon as it is known. After a restart, a `sending` or `unknown` start is resolved only by authoritative correlation with this op_id or attempt_id. Before the Stage 6 runtime, the plugin host stops a live recorded process whose identity matches, proves its family exited, and resumes the same recorded native session under the same Attempt. Resume does not replay input already sent to that session. Live adoption arrives with the Stage 6 runtime. The same op_id is published again only when the adapter proves that no process and no native session exist for this op_id. A harness whose session list carries no such correlation cannot prove absence. A start that never recorded a process is settled as unspawned once nothing can still run or begin native work for it: no sender for its op_id remains in this daemon (an earlier daemon held the data-directory lock and is gone), the Attempt's named Runtime Job does not exist, and the start's Runtime journal holds only its scope binding. The daemon creates that journal before spawn and journals every native input and source batch first, so a binding-only journal proves that no native work began; recorded native work or a retained, missing or corrupt journal does not. The start stays `unknown` and waits without a timer; a transient read error can retry. Any Stop of that Attempt runs this check first, so a cancelled Task does not wait for a start that nothing can finish. A platform without that named Job keeps such a start `unknown`. Any other result stays `unknown`: no retry, bounded stop and reap only for processes whose custody is recorded, the Workspace and the account slot stay held, and the owner gets the reason and the next automatic step.

Recovery after a restart. Recovery reads back `sending`/`unknown` starts before dispatch resumes, then publishes the remaining `planned` starts; no timer expires a claim. A revoked Attempt keeps its Workspace fenced and its account slot until the process exit is proven; quarantine lets a new executor work in a different Workspace but does not release the old slot.

GitHub для claim не нужен: определения и состояние локальны. В первой волне один каталог Store принадлежит одному демону. Второй демон с тем же каталогом отвергается эксклюзивной блокировкой; отдельный QA-каталог не даёт права управлять рабочими задачами или процессами первого.

### Отказ Store и полный диск

Если durable-запись получает FULL/IOERR или исход COMMIT нельзя установить, демон закрывает admission/dispatch и не выполняет новые external effects. Он не crash-loop-ит ради повторения той же записи и не объявляет неподтверждённый RPC принятым. При явном owner stop, который не удалось durable зафиксировать, демон best-effort физически останавливает известные local runtimes, возвращает `degraded/unavailable` (не accepted) и оставляет запуск закрытым до сверки Store, runtime journal и Git после восстановления места. Для remote sessions без подтверждённого cancel исход остаётся unknown/orphan. Recovery транзакций и журналов принадлежит [store.md](store.md); резервная полоса управления в норме помогает при backlog, но не превращает полный диск в durable ACK. Закрытие dispatch сообщается владельцу вне Store (`swarm status` и crash record): причина и что нужно освободить или восстановить.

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
| claimed без завершённого запуска | launch_failed по автомату; Runtime отозванного Attempt отвергается, Workspace не освобождается без остановки |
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

Сценарии [1–3, 6–7, 12, 16, 22–24](scenarios.md): демон переживает отдельный отказ actor; рестарт не заменяет живые Attempt; поздний запуск не пишет в чужое место; независимый репозиторий продолжает при проблеме одного интегратора. Qualify logon startup, supervisor restart and Runtime custody on Windows. In the supported Linux image qualify daemon-only replacement and recovery after container restart.

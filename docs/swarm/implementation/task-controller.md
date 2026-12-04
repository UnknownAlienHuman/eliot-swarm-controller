# Task controller: цикл задачи до готовности

> Целевой контракт v2.6, уточнён 02.12.2026. [Архитектура](../ARCHITECTURE.md), [граф](../GRAPH.md), [автоматы](automata.md). Измерения и ограничения — [STATUS.md](../STATUS.md).

**Зачем.** Один владелец политики Task: назначение, приёмка, разбор, бюджет и gate. Состояние процесса, нативного хода и внешнего эффекта остаётся у своих владельцев.

**Владеет.** Переходы Task и Attempt; Candidate (создаёт), Verdict, Gate, Stop; quality detector (ложное «готово», нет прогресса между завершёнными ходами, отказы ревью); разбор застрявшей задачи; типизированный blocked; сроки ожиданий; бюджет порциями; ручной/автоматический режим (gate auto | owner); дочерние задачи и пробуждение; сборка пакета передачи.

**Вход.** События Task из таблицы событий ([automata.md](automata.md)): от планировщика, runtime, check runner, ревьюера, интегратора, детектора, владельца, сверки.

**Выход.** Условные переходы в Store по (rev, gen); команды runtime (steer, interrupt, resume, stop); Candidate в очередь интегратора; Gate в inbox владельца; уведомления.

**Инварианты.**
- Агенту не верим: «готово» принимается только от аутентифицированной команды текущего Attempt и только вместе с проверками, которые запускает демон.
- Правка задачи (rev+1) снимает допуски кандидата прежней ревизии.
- Качество и повторное ложное «готово» требуют вердикта разбора перед заменой. Проверенный отказ маршрута допускает явно настроенный fallback через тот же gate replace_executor; смерть процесса сначала восстанавливает то же исполнение.
- Разбор всегда через held(analysis): во время разбора в worktree нет второго писателя.
- done ставят интегратор по доказательству опубликованного дерева/OID либо приёмка report/no_change по gate accept_review. Завершение всех дочерних запускает проверку исходной цели по report, а не подменяет её.
- Бюджет не обнуляется при смене поколения и разбиении; неизвестная стоимость не равна нулю.
- Задачи с пересекающимися областями записи не идут одновременно.
- Исполнитель паркуется, пока Task в review, queued или integrating: процессы остановлены, сессия и worktree сохранены (automata.md, Attempt).
- Остановка не бывает молчаливой. Вход в held той же транзакцией создаёт Envelope владельцу: причина, что система сделает сама и когда, что нужно от владельца. Пока причина действует, Task видна в списке ожидающих (`swarm inbox`); held_ttl повторяет напоминание. Ожидание человека — только там, где действие может сделать лишь он: новый вход, деньги сверх автопродлений, его собственный stop или вопрос к нему.

**Зависит от.** [automata.md](automata.md) (полная таблица переходов — обязательна), [store.md](store.md), [daemon.md](daemon.md) (захват, поколения, сверка), [integrator.md](integrator.md) (очередь), [config.md](config.md) (workflow.toml: gate, бюджет, сроки).

**Статус.** Проверка таблиц описана в [tools/README.md](../tools/README.md); она не доказывает работу runtime. Порог shared progress detector закреплён контрактом runtime.md, другие пороги детектора и размер порций требуют измерения; польза ролей измеряется по принятому результату.

Донор: `crates/eliot-daemon/src/router/goals.rs`, `goal_scope.rs`, `git_monitor.rs`, `crates/eliot-store/src/goals.rs`, `project_assignment.rs`, `crates/eliot-core/src/api/instructions.rs`; детали разбора — [code-map.toml](../code-map.toml). Stage 7 anchors at the opening base: workflow edit and export via `crates/eliot-daemon/src/router/config_ops.rs:74` and `crates/eliot-store/src/definitions.rs:251`, budget decision at `crates/eliot-store/src/task_attempts.rs:332`, exact report and review subjects at `crates/eliot-store/src/tasks.rs:3650` and `crates/eliot-store/src/tasks.rs:3696`, and terminal Workspace removal at `crates/eliot-store/src/task_integration.rs:2092`.
Stage 8 callback and committed continuation evidence — [existing false-done continuation at task_attempts.rs:2398](../../../crates/eliot-store/src/task_attempts.rs#L2398), [counter writer at tasks.rs:4367](../../../crates/eliot-store/src/tasks.rs#L4367), [task_attempts.rs:2398](../../../crates/eliot-store/src/task_attempts.rs#L2398).

---

## 5. Цикл задачи до готовности

Менеджер задаёт критерии и scope; исполнитель готовит результат; демон проверяет; независимый reviewer даёт Verdict; интегратор публикует. Ошибка возвращает конкретное наблюдение, повтор без прогресса идёт на разбор. Все переходы — в [automata.md](automata.md), второй таблицы здесь нет.

### Task и Attempt

- Task: id, ревизия, исходный запрос владельца, явные запреты и поправки владельца, обязательные источники, цель, критерии со ссылкой на запрос, область записи, входы проверки, вид результата, бюджет, текущий этап, флаг hard; ожидание владельца представлено Gate и held(gate). Один (assignment key, brief) — одна Task. Каждая правка проходит admission по собственному id; применение повышает rev и снимает старые допуски, повтор id не повышает rev снова. Во время неустановленного исхода интеграции единственная полная правка сохраняется по pending_edit_id до применения либо создания follow-up; cancel подавляет это продолжение по [automata.md](automata.md#отложенная-правка-определения).
- Attempt: ревизия Task, роль, номер (у роли executor номер и есть поколение), Runtime, worktree, id команды запуска, привязка нативной сессии. Команды и нативные ходы остаются своими фактами, внутрь Task не копируются.
- В строке Task в Store хранятся поля автомата (automata.md), исходный запрос владельца и область записи (нужна условию claim); полный снимок определения сохраняется транзакционно для экспорта, затем доступен как task.md в work-truth.git ([store.md](store.md)). Сбой до экспорта не теряет критерии.

Проверяются замороженные критерии, scope и входы проверок. Правка повышает ревизию, снимает допуски и требует нового результата. Изменения, внесённые check runner, не считаются прогрессом агента. Таймер периодического Goal не переносится в Task: controller реагирует на события и ближайшие дедлайны.

### Folder intake

A cron firing and an owner `triggers.folder_intake` request both admit a folder
brief by its original assignment key and filename. The Task admission and
source binding commit with the cron cursor or the manual receipt in one Store
transaction. Manual replay reads the original receipt before selecting a brief
and preserves the scheduled cursor. Legacy source records remain admitted.
Explicit owner inclusion can select an unadmitted brief below the legacy floor.
Intake checks the existing stable-file or `.ready` evidence and limits active
Tasks per assignment. Cutover waits for retained legacy timer outcomes.

The accepted Task template names the required workflow checks. Preserve the
previous check command and deadline when migrating a folder. Terminal change
evidence comes from publication readback. Workspace retirement uses verified
Attempt exit. Finish legacy Agent work with its existing completion and custody
path before cutover. The durable folder fence preserves prior admissions.

An Owner's direct CLI or Fluent launch with a managed Git Goal can admit a Task
in its registered Project when the workflow preserves the Goal's constraints.
The required workflow check must match the Goal check. The Task budget has no
equivalent for Goal turn, round, or no-progress limits. Launch refuses a Goal
with any of those limits and directs the Owner to `swarm task create` to accept
the Task workflow's budget explicitly.
The launch ID binds the request and the Task receipt, so replay reads the
same Task even after a policy edit. Task claims own continuation, required
CheckRuns and review or analysis. Publication settles the change and Workspace
custody governs retirement. Fluent opens the Task detail by the admitted Task
ID. An incompatible Goal reports the reason at admission.

### Запуск Task

1. Прочитать профиль и Git без нативных эффектов; эти данные — предварительные, условия перепроверяются транзакционно.
2. В Store проверить id операции claim и её смысл, ready, rev, scope, зависимости, Hold, ёмкость и бюджет. В той же транзакции создать Attempt, новое gen, привязку Workspace и намерение запуска с op_id.
3. COMMIT, затем подготовить worktree и отправить start из outbox. Повтор подготовки/старта идёт с тем же op_id/attempt_id и не создаёт второго исполнителя. Ошибка или claim_ttl отзывает поздний запуск.
4. Ветка — swarm/<task>-g<n>; n executor Attempt равен Task.gen. Ревьюер и разборщик имеют собственный attempt_id внутри того же gen.
5. Готовность сессии, приём доставки и turn_end не закрывают Task. Unknown требует сверки. Полные правила [claim и Attempt](automata.md).
6. A refused automatic claim leaves the Task `ready` and stores the refusal in `task_admissions` with its reason and the blocking ids (dependency, overlapping writer, Hold, account, budget, definition, route qualification); `task get` shows the latest refusal as the Task's claim blocker. When the wait begins the owner gets one Envelope with the reason, the next automatic step and the action needed, if any (auth, budget, invalid definition, failed route qualification); it stays in the pending list while the blocker holds, and a new Envelope is sent only when the blocker changes. The claim is re-checked, each time under a fresh scheduler operation id so a retained refusal is not replayed, after a commit that can clear the blocker (dependency done, writer stopped, Hold lifted, slot released, queue pressure relieved, definition accepted, route qualified) and at the blocker's own deadline. In stage 2 the folder automation tick performs the re-check and the Envelope goes to the current owner inbox; from stage 3 the task controller owns both.

ReviewSubject закрепляет предмет ревью: точный Candidate для change либо неизменяемый снимок report/no_change с digest содержимого, task/rev/gen и необходимым evidence. Для no_change он создаётся после проверок из сохранённого Task.result: базовый OID, объяснение и итоговые CheckRun refs; при пустом required-наборе фиксирует этот факт и workflow revision, а не выдуманный CheckRun. Проверки до review используют subject_key результата, поэтому ссылки ReviewSubject и CheckRun не образуют цикл. Verdict ссылается на этот subject и назначенный author_attempt_id; отсутствие Git-коммита у report не мешает приёмке. Изменение артефакта создаёт новый subject и снимает старый допуск.

### Обычное планирование цели

Task с definition.mode=direct исполняется непосредственно; mode=aggregate допускает только kind=report и объединяет дочернюю работу. Aggregate создаётся в held(children) с plan_ready=false, исходным поручением и бюджетом. Пустой список детей не означает выполненную цель. Это варианты существующей Task, не отдельная сущность Goal.

Менеджера цели назначает сам controller, как ревьюера и разборщика: при создании цели, после отказа приёмки и после отмены ребёнка ([automata.md](automata.md#план-менеджера)). Владелец либо текущий менеджер проекта может вызвать task.manager.start с expected_rev сам; при `[plan] manager = "owner"` это единственный путь. Controller допускает одновременно один Attempt роли manager, списывая его из бюджета этой цели; он использует обычные route/capacity, runtime и остановку. ProjectAssignment остаётся назначением менеджера всего проекта. Привязка к его identity/epoch/revision даёт право управлять целью, но не подменяет task/rev/gen/attempt_id и не превращает постоянный чат менеджера в Attempt. Смена project manager отзывает прежнее полномочие планирования, сохраняя уже принятые задачи и их работу.

Manager передаёт task.plan: полный следующий набор текущих детей (сохранённые id/rev и определения новых), распределение бюджета и связь с критериями владельца. Store сохраняет предложение под исходным id; children ещё не выпускаются. После подтверждённой остановки manager и окончательного elapsed/usage controller повторно проверяет parent rev, полномочия, состояние затронутых детей и доступные средства и одной транзакцией применяет план через edit. Повтор id возвращает тот же набор child id; ошибка не оставляет половину плана. Неизменённые дети могут продолжать работать; изменение или исключение ребёнка требует отсутствия его живых/неподтверждённых эффектов. Старые результаты и связи остаются в истории.

Принятый plan сохраняет автора для исключения из reviewer assignment. После принятого плана родитель ждёт в held(children); all-done для непустого актуального набора создаёт aggregate report и независимое review. Reject возвращает конкретные замечания следующему bounded manager Attempt; analyst split остаётся способом восстановления, а не обязательным входом обычного планирования. Канонические поля, приём плана, fencing и отказы manager — [automata.md](automata.md#план-менеджера).

The Store freezes the aggregate report with reviewer admission. The admission event carries the Task revision, generation, report digest and the ID of the retained report snapshot. The snapshot remains available after a later plan changes the current Task result. The reviewer reads the matching current report from the Store and verifies its digest.

## Ход работы

- План. Менеджер пишет task.md с проверяемыми критериями (команда проверки или чеклист для ревьюера), областью записи (glob путей) и видом результата. Исходный запрос владельца хранится в задаче рядом с критериями: если менеджер ошибся при нарезке, финальная проверка сравнивает с запросом, а не только с придуманными критериями. Задача без команды проверки идёт через ревью. Если область непонятна, сначала разведка только на чтение. Запись вне области отзывает допуск. В NP-Bench на детерминированных сценариях с заранее заданными областями было 9 чистых интеграций из 9 против 1 из 9 (ADA AUT-H19); гарантии для произвольного проекта это не даёт, а выводить области автоматически мы не умеем.
- Планировщик не запускает одновременно задачи с пересекающимися областями записи. Пересечение glob считается консервативно: если непересечение не доказано, задачи идут по очереди. Разведка без записи не ограничена.
- Исполнение. Один исполнитель на задачу в своём worktree и ветке.
- Результат. Task.kind = change принимает change либо обоснованный no_change; Task.kind = report принимает report. Ошибка kind отвергается до перехода и не увеличивает false_done. Пустой дифф при заявленном change — ложное «готово»; для no_change сначала обязательные проверки на зафиксированной базе, затем отдельное ревью даже при review.enabled=false. Before Stage 4, the submission returns unsupported because acceptance requires review. Report не требует фиктивного Git-коммита. Облачный terminal-результат проходит ту же приёмку после fetch/сканирования; без commit/no_change он сразу идёт на разбор (при нулевом бюджете — held(budget)) и учитывается как false_done один раз по terminal id. Первый cloud slice не реактивирует terminal session; новая попытка проходит обычный analysis/Gate/claim.
- Report executors receive instructions to put the complete report in `task.done` text. Swarm freezes that text as the report artifact. A submission with an empty body or only references follows the shared `false_done` transition with a continuation asking for the report itself. The independent reviewer checks the report against the Task criteria. When independent review is disabled, the Owner checks the exact saved report through the `accept_review` Gate before completion.
- «Готово». Агент говорит swarm done или останавливается. Демон словам не верит: Betterleaks и проверки из workflow запускает сам в check runner на итоговом состоянии ветки. Упали — агент получает текст ошибки и возвращается к работе; это ложное «готово», второе подряд идёт на разбор. K считается только из механических проверок (определение ниже); ни LLM-судья, ни слова агента решение о прогрессе не принимают. Основание: в EvilGenie GPT-5 как судья пропускал 16,7% нарушений (FNR; «holdout tests are not foolproof»; исследование 2026-12-01-r3, https://arxiv.org/pdf/2511.21654); METR (2025-06-05) фиксирует reward hacking у моделей, в том числе у o3 (0,7% запусков по всем HCAST-задачам; https://metr.org/blog/2025-06-05-recent-reward-hacking).
- The Stage 8 Stop callback can offer a bounded continuation for actionable committed evidence without changing the false-done series. The Store owns the Task counter and admits at most three blocks without a proved change in both F and K. The fourth callback yields to the existing detector. [Hook contract](hooks.md)
- Ревью. Назначается, когда проверки зелёные. Ревьюер — независимое задание; его маршрут выбирает код по [правилу независимости](routing.md#маршрут-ревьюера-и-разборщика): другая семья моделей, иначе другая модель, иначе та же модель в новой сессии с пометкой в Verdict и уведомлением владельца. Получает task.md с ревизией и исходным запросом, уже просканированный дифф, раздел архитектуры, которому принадлежит изменяемый модуль, и затронутые вызывающие пути; рассуждения исполнителя не получает (ADA SYS-D62). Вердикт по каждому критерию, плюс пять вопросов к фактическому диффу: какая обязанность меняется и у кого остаётся единственное владение; какой существующий механизм использован, а если появился новый — какой старый путь удалён; нет ли второй копии состояния, независимого retry, скрытого fallback или обхода общего эффекта; не расширились ли публичный API, зависимости и полномочия сверх задачи; проверен ли вызывающий путь и сборка затронутых частей. Итог: принять, доработать с конкретикой, отклонить.
- Очередь merge. Принятый кандидат ставится в очередь интегратора (раздел 6 [↗](integrator.md)).
- Проверка цели. Сверяет с исходным запросом владельца не менеджер, который резал цель. Не всё сделано — новые задачи.
- Обратное давление в норме — условие claim (automata.md) (решение аудита 01.12.2026): (а) почтовые ящики и durable-очередь ниже своих пределов (core.md, «Почтовые ящики и обратное давление»); (б) число кандидатов в checking, review и queued меньше max(2, число step\_merged за последние 60 минут). Порог 60 минут и минимум 2 — гипотеза, не измерена.

Цена ролей видна: по умолчанию один исполнитель на задачу; ревью и проверка цели включаются политикой workflow.toml, а не на каждую задачу автоматически. Эффективность меряется по принятой работе: стоимость всех попыток и ролей, число возвратов и регрессий, время до интеграции, минуты ручного вмешательства. Дополнительный ревьюер сравнивается и с вариантом без него, и с одной дополнительной обычной попыткой при том же бюджете (ADA RUL-10, RUL-12).

- Повтор ревью. Замечание ревью уходит исполнителю с сигнатурой (критерий, файл, суть). Замечание с той же сигнатурой повторно не отправляется и исправлением не считается; повтор той же сигнатуры переводит задачу в разбор, а не в очередной steer. Новый раунд ревью принимается только с новым фактом (ADA SYS-D63, SYS-D64).
- Текст агенту при красной проверке: команда, первая ошибка, затронутый путь и путь к полному логу, а не общий отказ (ADA SYS-D65).
- Задача о дефекте несёт в task.md команду воспроизведения и ожидаемое наблюдение (ADA SYS-D07).
- Вердикт регрессии. Для задачи о дефекте check runner прогоняет новый тест на базе кандидата и на кандидате: «регрессия доказана» — на базе падает, на кандидате проходит. Если базу прогнать нельзя (тест не собирается на базе, нет окружения), вердикт — «прошло с оговоркой» с причиной; оговорка видна ревьюеру и Gate merge и сама done не блокирует (ADA CHK-175).
- Типы изменений. Кандидат несёт список изменений по типам: обычный файл, symlink, бинарный файл, переименование, смена mode, добавление и удаление. symlink с целью вне репозитория и любой тип изменения вне области записи отклоняются до проверок (ADA CHK-171); проверка содержимого бинарных файлов не делается — правило 11.
- Откат хода. В целевой модели отката хода агенту нет: неудачная попытка заменяется новым поколением с сохранённого коммита или WIP. Внешние эффекты (push, сообщения, вызовы API) не откатываются восстановлением файлов (ADA SYS-D47).
- Варианты. Параллельное сравнение вариантов разными моделями отложено до данных о содержательной неопределённости (ADA SYS-D36; STATUS.md).

### Детектор

Признаки отслеживает код. Завершённые ходы с неизменными F/K остаются отдельным quality no-progress сигналом. Застой открытого хода определяется общим Runtime progress detector для Agents и Task Attempts в [runtime.md](runtime.md). Обрыв хода ошибкой API ловится классификацией ошибок (раздел 7 [↗](routing.md)), а не детектором. Счётчики — повод для разбора, а не критерий качества.

Отпечаток и ключ исхода (определение; детектор — с этапа 3, Stop hook — с этапа 8).
- Отпечаток F = (HEAD^{tree}, дайджест грязного содержимого). Дайджест — sha256 по `git status --porcelain=v2 -z --untracked-files=all` и содержимому изменённых и новых файлов; игнорируемые git файлы и `.swarm/` (через info/exclude) не входят. Ветка и сообщение коммита не входят: амендом или переименованием ветки прогресс не изображается. Неполное чтение (ошибка Git, таймаут) даёт Incomplete: это неизвестное наблюдение, которое не увеличивает и не сбрасывает счётчики застоя. Оно не доказывает прогресс.
- Ключ исхода K = отсортированный список (id проверки, passed | failed | error, код выхода, sha256 полного вывода) последнего CheckRun на этом F. Пропущенная проверка (skipped, 0 собранных тестов, пропуск без ключа или зависимости) и прерванная по check\_ttl входят в K как error, а не passed ([checks.md](plugins/checks.md)). Обязательная проверка без CheckRun (MISSING) и с потерянным исходом (UNKNOWN) тоже входят в K как error, не как green (решение аудита 01.12.2026). Обрезанный или потерянный вывод делает K неполным: счётчики не увеличиваются и не сбрасываются; проверки повторяются по своему протоколу.
- Ход без прогресса для детектора: на событии runtime turn\_end ([runtime.md](runtime.md), «События») F равен F прошлого turn\_end, и за ход не появилось нового CheckRun с другим K, Candidate или report.
- Блокировка Stop hook без прогресса: F не изменился, либо проверки перезапущены и дали тот же K. Счётчик сбрасывается, только когда меняются и F, и K.
- Признаки различаются намеренно: детектору застоя достаточно любой работы (меняется F), а Stop hook отпускает агента от блокировок только при движении проверок, иначе косметическая правка сбрасывала бы предел.

| Признак | Как меряем | Порог | Действие |
| --- | --- | --- | --- |
| ложное «готово» | для change: пустой дифф или проверки упали после «готово» | 1-й раз; 2-й подряд | вернуть агенту текст ошибки; на 2-й — разбор |
| нет прогресса | завершённые ходы с полными неизменными F/K без нового Candidate/report | 15 подряд; затем следующий завершённый ход после steer без прогресса | первый no_progress — один steer; второй — разбор |
| открытый ход застыл | нет нативных событий и нет CPU/IO growth в verified process family | единый 30-минутный no-progress window для Agent и Task Attempt | `turn.unknown`, причина `native_progress_stalled`, численные факты в Owner Envelope; точный turn остаётся unknown до late terminal/readback или recovery по exit path ([runtime.md](runtime.md), [automata.md](automata.md)) |
| ревью отклоняет | подряд | 3 | разбор |

Ход с молчащим build или benchmark не считается застывшим, пока процессная семья показывает CPU/IO growth. Ожидающий известного native approval или owner input не является активным ходом для sampling. Stream gap или unverified custody сбрасывает интервал наблюдения. Отсутствие достоверных custody или activity данных оставляет результат unknown и не доказывает stall. Сам порог не прерывает процесс, не повторяет unresolved effect и не назначает новый Attempt.

Счётчики и условия сброса определены только в [automata.md](automata.md). no_progress_turns считает завершённые ходы, no_progress — этап эскалации (steer, затем разбор). Resume и повтор одного Event ничего не обнуляют; неполное наблюдение не выдаётся за прогресс. Новый gen не сбрасывает бюджет Task, auto_extends и историю Stop.

Правила detector: единичное наблюдение не доказывает застой; native events и рост CPU/IO verified family сбрасывают no-progress window; текущий Attempt подтверждается соединением; diff и CheckRun проверяются кодом. Ослабление проверок вне разрешённого scope отвергается интегратором, а не принимается как прогресс. 30 минут — согласованный контрактный порог, а не измеренный оптимум; источники решений — [RULES.md](../RULES.md) и [STATUS.md](../STATUS.md).

### Разбор

Разборщик — агент другой модели или семьи по тому же [правилу независимости](routing.md#маршрут-ревьюера-и-разборщика), что и ревьюер; он сам Attempt роли analyst и списывает бюджет задачи, поэтому при attempts\_left = 0 разборщик не запускается и причина held становится budget. Он получает task.md, journal.md, причины остановок, диффы и выводы проверок, всё после сканирования секретов. Вердикты: продолжить с конкретной подсказкой (steer); уточнить task.md (менеджеру, ревизия +1); заменить исполнителя (gen+1 через протокол остановки, раздел 3 [↗](daemon.md)); пометить задачу трудной (флаг, этап не меняется); внешний эффект шага интегратора устанавливает только authoritative readback. Разборщик не подменяет эту сверку: done ставит только интегратор по доказательству (раздел 6 [↗](integrator.md)). В ручном режиме вердикт ждёт подтверждения владельца. Низкое качество требует вердикта разбора; структурный отказ маршрута допускает явно настроенный fallback через тот же gate замены. Смерть процесса сначала восстанавливает то же исполнение.

Перед разбором записи Stop группируются по общей причине (модуль, тип сбоя, место): разборщик получает одну причину со списком симптомов (ADA SYS-D03). Вердикт относит причину к одному классу: дефект продукта, дыра проверки, нет предусловия, среда; класс пишется в Verdict/Event со ссылкой на исходный Stop (его evidence не переписывается) и определяет следующую задачу (исправление, новая проверка, ожидание предусловия, Hold маршрута) (ADA RUL-02). Вердикт replace разборщик даёт только вместе с опровергнутой гипотезой и различающим наблюдением в journal.md: смена исполнителя без нового факта повторяет провал (ADA RUL-07, AUT-R05).

### «Заблокирован»

Агент говорит swarm blocked и выбирает тип: нет доступа или ключа, нужен ответ владельца, ждёт другую задачу, задача неясна, «не могу». Первые три законные: задача уходит в held с этим типом, владелец получает уведомление, счётчики не растут. «Задача неясна» идёт менеджеру. «Не могу» дважды подряд без новой причины идёт на разбор. Ложно названный законный тип виден по ответу владельца; задача возвращается в работу с причиной blocked:false. Выход из held возвращает задачу в тот этап, из которого она ушла.

### Сроки ожиданий

Таймер даёт событие проверки причины, а не разрешение повторять эффект. claimed учитывает launch_failures; после трёх не-route сбоев — held(infra), а не бесконечный возврат в ready. Review и analysis имеют ограниченные повторы по одному subject; третья ошибка/смерть/TTL требует восстановления инфраструктуры, не четвёртого бесконечного назначения. Checking повторяется по ограниченному протоколу CheckRun; integrating читает источник конкретного шага. Held_ttl напоминает и сверяет причину, но не снимает budget/auth/owner stop. Сбой инфраструктуры владельца не ждёт: held(infra) и исчерпанную серию reviewer, analyst или manager снимает проба причины — повтор запуска, раннера или назначения с интервалом, растущим как у Hold ([routing.md](routing.md#hold-и-квота)); успех даёт infra_fixed. For a retained Workspace base failure, the Task controller probes the approved origin after the previous Attempt closes. It grows the delay from `probe_min` to `probe_max_min` and commits `infra_fixed` only if the exact hold and Project registration still match. The Owner can also confirm repair manually with `swarm task infra-fixed` at the expected revision. The wait Envelope includes the command. Платной остаётся только реально начатая работа, поэтому повторы ограничены бюджетом. Точные условия, сбросы и возврат после infra_fixed — [automata.md](automata.md).

Task budget использует монотонное активное время; JWT/Grant, расписания, сроки хранения и внешние абсолютные retry-until — UTC. Сон, перезагрузка и скачок часов обрабатываются по [runtime.md](runtime.md) и [operations.md](operations.md): нельзя переносить значение monotonic между boot или начислять время сна как работу агента. При wake сначала сверяются процессы и внешние сроки, затем разрешаются эффекты.

### Цель не бросается, но платные попытки конечны

Не бросать цель — требование владельца. Бесконечное автоматическое продолжение при этом не дешёвое: backoff снижает частоту, но не суммарную цену. Поэтому у самостоятельной Task и всего её дерева общий исходный лимит на менеджера, исполнителя, ревью, разбор и повторы: число попыток, активное время и деньги, если цена известна. Цель с планом менеджера получает сверх исходного лимита детскую порцию за каждого ребёнка плана ([automata.md](automata.md#бюджет-дерева)): обычная цель из десяти задач не должна вставать на лимите одиночной задачи. Смена поколения и разбиение разборщиком бюджет не обнуляют и порций не создают; неизвестная стоимость не считается нулём. Когда точной цены нет, предел задают попытки и время; это инженерная политика, а не доказанный оптимум. Бюджет кончился — задача переходит в held с причиной budget с сохранённой целью, причиной и следующим шагом, владелец получает предложение «продлить на N попыток» (gate budget\_extend, по умолчанию auto: порция и предел числа продлений — config.md, [budget]). После трёх замен задача помечается трудной, работа продолжается с пониженным приоритетом и растущей паузой (cooldown в Store). Если все routes в cooldown, задачи ждут, а не теряются. Параллельные попытки разными моделями отложены.

Для сравнения: Erlang/OTP по умолчанию допускает 1 перезапуск за 5 секунд (MaxR=1, MaxT=5; https://www.erlang.org/doc/system/sup_princ.md, исследование 2026-12-01-r3). Это предел для падений процессов внутри одной ноды. Предел Swarm считается в попытках и времени на всю Task; при его исчерпании задача уходит в held(budget), автоматическое продление ограничено политикой выше, а качественная замена исполнителя идёт через разбор (раздел «Разбор»).

Бюджет (этап 3) хранится в Task и меняется атомарно с учётом Attempt. Число доступных **новых** попыток и предел работы уже оплаченной попытки — разные условия:
- attempts\_left — ещё не зарезервированные единицы. Создание Attempt любой роли (исполнитель, менеджер, ревью, разбор) требует attempts\_left > 0 и в той же транзакции вычитает 1, записывая в Attempt `budget_charge = reserved`. Первый подтверждённый running меняет его на spent без второго списания. Доказанный отказ до начала native work возвращает единицу и ставит released; unknown/потеря ответа её не возвращают. Позднее подтверждение фактически начатой работы списывает прежний reserved, даже если полномочия Attempt уже отозваны. Повтор receipt не списывает и не возвращает единицу второй раз. Это поля существующего Attempt, не отдельный бюджетный автомат.
- attempts\_left = 0 запрещает создание следующего Attempt, но не останавливает уже зарезервированный запуск или spent Attempt. Resume того же spent Attempt не требует новой единицы; проверяются оставшиеся wall/USD, route, scope и остальные текущие условия. Поэтому последняя оплаченная попытка может закончить работу, исправить красную проверку в той же сессии и передать результат. Новый reviewer/analyst при нуле ждёт held(budget) с сохранённым subject; механические checks и публикация принятого результата не требуют LLM-попытки.
- wall\_left\_min (у самостоятельного бюджетного корня при создании = wall\_hours × 60 из config.md; у ребёнка — только переданная доля) — сумма активного монотонного времени без сна ОС всех выполняющихся Attempt, включая reviewer при Task.review, analyst при Task.held(analysis) и manager при Task.held(children). Пауза без выполняющегося Attempt, очередь интеграции и check runner не списывают время. В первой реализации Store выдаёт одной выполняющейся роли весь доступный остаток Task: существующий launch/resume intent хранит `wall_reservation = {limit_min, elapsed_acked, producer}`. Непогашенный резерв равен limit_min − elapsed_acked; сумма резервов не превышает wall\_left\_min. Даже stopping Runtime удерживает резерв до подтверждения elapsed/остановки; следующая роль ждёт освобождения резерва, а не получает те же минуты. Runtime ограничивает ход min(turn\_max\_min, выделенный остаток); durable cumulative elapsed с producer/cursor атомарно списывает только новую дельту из Task и резерва. Park/stop с подтверждённым итоговым elapsed возвращает неиспользованный резерв, но не потраченное время. Неизвестный исход не освобождает резерв.
- usd\_left — только если это число: списывается новая фактическая цена хода по устойчивому usage receipt, без повторного списания после reconnect. usd\_left = "unknown" не уменьшается и сам budget\_exhausted не вызывает: предел тогда задают попытки и время. Если usd\_left — число, маршрут с неизвестной ценой не берётся в claim, а ход, цена которого не пришла, переводит задачу в held(budget): Stop reason = budget, evidence «расход хода неизвестен». Неизвестное не считается нулём, поэтому это продление auto не делает: решает владелец через budget\_extend. Известный тариф не даёт строгой верхней границы итогового счёта: списание по завершённому ходу может превысить остаток; следующий платный ход тогда запрещён, фактический расход сохраняется полностью.

For a parked executor with exact terminal turn evidence but no terminal elapsed receipt, Store may settle wall time from the recorded launch or revision intent to the proven Runtime exit observation. The charge must be positive and capped at the original reservation. Store records the estimate and its reason with the debit in the same transaction. If a finite USD budget requires a charge that remains unknown, the unused reservation stays with the original turn. An Owner extension adds a portion while preserving the prior reservation.

`budget_exhausted` останавливает платную работу при исчерпанном wall/USD или неустановленном обязательном расходе; ноль attempts\_left после резервирования сам по себе такого события не создаёт. Отказ допуска **новой** роли из-за attempts\_left=0 сразу сохраняет соответствующий target/subject в held(budget), не создавая Attempt. Проверка бюджета использует режим операции — new Attempt, resume spent Attempt либо неплатная приёмка/публикация. Переход reviewer/analyst в stopping не делает его остаточный расход бесплатным.

Gate всегда фиксирует решение: при budget\_extend = "auto" (config.md) task controller пишет Gate с decided\_by = auto и событие budget\_extended — порция extend\_attempts попыток и extend\_wall\_hours часов, не больше max\_auto\_extends раз на неизменный budget_root_id всего дерева; внутреннее выделение ребёнку только переносит свободный остаток и не создаёт порцию или второй counter; дальше задача ждёт владельца в held(budget), и он продлевает командой approve этого Gate (с этапа 3); общий inbox остальных Gate — этап 7.

Продолжение после budget\_extended использует единый возврат из hold: ready заново допускается к claim, running продолжает parked Attempt, checking создаёт актуальный CheckRun, review — нового назначенного reviewer, queued возвращается в хвост очереди, underlying children — сохранённый pending plan/manager assignment после свежих guards. Сохраняющиеся блокировки и owner stop не обходятся. Если нативную сессию нельзя продолжить, применяется ограниченный протокол resume failure и замены из [automata.md](automata.md), а не вечное running без процесса.

held(budget) из integrating: пока идёт шаг, budget лежит в pending. После исхода он применяется, если продолжение требует новой/возобновляемой работы исполнителя или reviewer; сохраняются нужные target/subject. Queued/done не требуют нового Attempt, поэтому pending budget снимается. При неизвестном эффекте сначала продолжается read-only reconciliation, и остаток проверяется при последующем допуске роли. Интеграция бюджет агента не тратит.

Явные переходы, которых не было в 2.3: отмена владельцем из любого рабочего этапа; завершение без изменений (no\_change и report); выход из blocked в прежний этап; held(budget) и возврат после продления. В 2.5 добавлены: возврат claimed → ready при сбое запуска, checking → queued при выключенном ревью, held(dependency) при отменённой зависимости, правка и отмена во время шага интеграции (раздел 14 [↗](../INDEX.md#карта-разделов)).

### Изменения общих правил

Задача может предложить патч к инструкциям, skill или маршрутизации, когда найден конкретный повторяемый отказ. Такой патч — обычная задача со своим ревью; действующий исполнитель не меняет собственные полномочия, критерии и проверки, чтобы получить done. Постоянного агента, который переписывает общий harness после каждого отказа, нет.

Изменение инструкции роли или workflow меняет один компонент и сравнивается с прежним на тех же задачах, отрицательные исходы сохраняются. Роль, проверка или передача остаются, только если устраняют наблюдаемый отказ; удаление элемента сравнивается на тех же задачах (ADA AUT-R25, SYS-D77, RUL-10).

The false-done controller can resume the same native session after the scoped stop and park settle. This continuation uses committed result evidence. Compare same-session recovery with replacement by accepted results, delay and full price. Cache reuse must be measured through cache reads and writes.

## Передача задачи (раздел 4)

### Передача задачи и компакция

Пакет передачи не синхронизируется отдельной копией, а собирается при передаче из владельцев по id: исходное поручение и его изменения; действующие ограничения; ревизия Task и номер Attempt; сохранённый Git SHA или WIP-коммит; проверки и вердикты, привязанные к этому SHA; незавершённые команды с unknown; следующая работа и причины прошлых отказов; ссылка на нативную сессию, если харнесс тот же. При смене харнесса нативная сессия остаётся ссылкой для диагностики, а не курсором новой.

ADA AUT-P64: продолжение с остаточного состояния без истории и сигнала ошибки снижало успех на 20,6–53,5 п.п. Это довод передавать ветку вместе с историей, а не довод выбрасывать работу. Поэтому если заметки swarm note нет, демон собирает факты сам (дифф, последний вывод проверок, причины остановок), и новый исполнитель продолжает с ветки. Старт с чистого main — вердикт разбора, а не умолчание. Выжимки моделью нет.

Доставка инструкции хранит путь источника, размер и SHA-256, привязку Attempt, факты усечения/редактирования и способ доставки. Доступность механизма отличается от доказательства чтения; хеш источника не доказывает, что весь текст попал в контекст. Обязательное условие проверяется по действию и артефакту, а не флагом «агент прочитал».

Заметка в journal.md несёт источник, условие применимости, коммит, на котором проверена, и статус: наблюдение, гипотеза или опровергнуто; опровергнутые заметки в пакет передачи не входят; после изменения кода, на который она ссылается, заметка перепроверяется, а не считается фактом (ADA RUL-09, AUT-R26). Тест передачи сохраняет пары «вызов — результат инструмента» и проверяет восстановление после компакции, а не только текстовое резюме (ADA AUT-R04).

## 11. Ручной и автоматический режим

Workflow policy selects auto or owner for each supported Gate. The Inbox shows open Owner Gates with their decision subjects. Task state follows the transition for each Gate. A cleanup Gate controls removal of an archived Workspace while the Task stays terminal. The owner approves or rejects a specific Gate using a stable decision id. Store records the decision and any resulting transition together.

The claim Gate opens after definition, dependency, writer scope, route, Hold, budget and capacity checks. An approved claim repeats those checks before recording its Attempt and original start intent. When an edit replaces a proven-unsent start under `gate.claim = owner`, the Task stays claimed and keeps its Attempt, generation, reservation and original claim deadline. The replacement start remains planned until the Owner approves a new Gate bound to the exact edited revision. Approval from the prior revision never carries forward. Rejection leaves the retained Attempt under its original expiry and permits a later edit to supersede the Gate. A replacement Gate binds the current proposal, applicable route and prior writer custody. The subsequent claim uses the approved route and repeats its own guards. A quarantined writer keeps its existing custody and account reservation while the next generation prepares a separate Workspace. Route and fallback edits supersede the decision when they affect its basis. An unsent start with superseded authority releases its unspent reservation before a new admission. A sending or unknown start reconciles by its original id. See the [code map](../code-map.toml) for the Stage 7 implementation anchors.

- Use the closed list and per-kind guards in [automata.md](automata.md#условия-gate). Deploy is reserved.
- Approval binds the exact Gate subject, Task revision and generation, workflow and policy revisions, and the applicable route binding. Revalidate the applicable conditions at the effect boundary. Supersede changed decision bases and keep temporarily blocked decisions visible with the next action.

- swarm cancel \<id> — отмена задачи владельцем: остановка поколения, ветка в archive-ref, задача cancelled.
- `swarm task stop` ставит обратимую owner-паузу. `swarm task resume` снимает её или повторяет допуск после Owner sign-in при `auth_required`. Перед повтором Store проверяет, что прежний писатель остановлен. При integrating сначала устанавливается фактический исход: выполненный push остаётся выполненным, unknown не превращается в отмену. Правка задачи снимает допуски старой ревизии, но сама не снимает auth, бюджет, infra или pause владельца. Типизированный unblock исправляет конкретную причину и повторно проверяет условия. Полный протокол — [automata.md](automata.md), wire-методы — [cli-mcp.md](cli-mcp.md).
- Supported Gates can be configured individually. The default workflow selects auto for supported Gates.
- Ожидание владельца не останавливает остальное: агенты на других задачах работают, ждёт только эта задача. Ожидание само не истекает; раз в held\_ttl владелец получает напоминание.
- Детектор и разбор работают и в ручном режиме, но их вердикты приходят в inbox как предложения.
- The existing owner workflow editor validates and commits a full revision before export. Apply current policy at the next transition and at effect admission. Invalid edits leave the prior revision active. The exported file is a readback of the accepted revision.
- Ручные действия владельца в Git (свой коммит в main, закрытая вручную ветка) видит сверка (раздел 3 [↗](daemon.md), инварианты 2–4) и отражает в Store, а не воюет с ними.

### Дочерние задачи и пробуждение

- Отмена родителя каскадом отменяет открытые дочерние; Неиспользованные резервы бюджета возвращаются, открытые Gate становятся superseded. Слот исполнения и Workspace освобождаются только после подтверждённой остановки; remote/orphan учитывается, пока провайдер держит сессию.
- Родитель, собирающий цель из дочерних, имеет kind=report и ждёт в held(children). Превращение прежней change-задачи в такого родителя при split — полная новая definition rev+1 с export_pending, а не изменение поля-проекции в обход revision. Исходный запрос, критерии и обязательные проверки сохраняются; план детей явно связывает их с child evidence/CheckRun refs, не отменяет обязательства родителя. Он не запускает пишущего executor и не коммитит заглушки вместо незавершённых детей. Когда все текущие дети done, controller собирает report с исходным запросом и результатами/merged OID детей и назначает независимый reviewer. Только приёмка этой цели закрывает родителя; неполная цель даёт конкретные дополнительные задачи через менеджера.
- Менеджер создаёт дочерние Task с parent только принятым планом. Пределы: глубина не больше 3, у родителя не больше 10 открытых дочерних, бюджет дочерних вырезается из бюджета родителя, роли дочерних — из разрешённого списка родителя, область — не шире родительской. Admission правки родителя проверяет уже существующих открытых детей; несовместимое с их scope/ролями сужение отклоняется целиком с child id, без изменения их полномочий задним числом.
- Бюджет ребёнка — выделенная доля, а не новый начальный лимит workflow. Create/split, child budget_extend и возврат свободного остатка выполняют debit родителя и credit ребёнка (либо обратное) в одной Store-транзакции с тем же id. Выделять можно лишь свободные attempts/wall/USD: резерв работающего, stopping или неизвестного Attempt не свободен. При недостатке ребёнок остаётся held(budget) с parent id и недостающей порцией; недостающие средства запрашиваются вверх по дереву через budget_extend, не появляются локально у ребёнка. Все дети и follow-up наследуют неизменный budget_root_id. Только бюджетный корень получает новую внешнюю порцию и расходует общий max_auto_extends; все роли и потомки используют этот предел. Gate принадлежит запрашивающей Task, фиксирует корень и цепочку ревизий; grant корню и переводы по цепочке атомарны. Финальный корень может финансировать уже созданный follow-up без открытия своего lifecycle. Источник средств и перенос записываются в существующем admission/Event, второго кошелька или quota counter нет; точные правила — automata.md, «Бюджет дерева».
- Перенос нефинальной дочерней через task.edit в первой версии разрешён внутри того же бюджетного корня между aggregate родителями в held(children) без manager/pending plan, только для quiescent поддерева: нет выполняющихся/starting/stopping/orphan Attempt, непогашенных резервов, незавершённых CheckRun/IntegrationStep или unknown effects. Одна транзакция с expected_rev ребёнка и обоих родителей проверяет циклы/глубину/scope/роли, возвращает прежнему родителю только доказанный свободный остаток и резервирует его у нового, затем меняет membership/rev ребёнка и родителей и снимает plan_ready родителей; недостаток средств нового родителя отклоняет весь перенос. Потраченный/неизвестный расход не возвращается и сохраняет исходную атрибуцию. Между бюджетными корнями перенос явно unsupported; новая самостоятельная цель требует нового решения владельца, не скрытого сброса лимитов.
- Пробуждение. Child done/cancelled — Event controller родителя. Отменённый ребёнок оставляет held(children) и уведомляет владельца/менеджера; не вызывает dep_resolved и не возобновляет executor родителя. План или список дочерних меняет назначенный manager через task.plan с expected_rev/rev; отменённый ребёнок снимает plan_ready, controller назначает менеджера заново, история не удаляется. Обычный reply_to будит совместимый действующий Attempt только если его Task допускает продолжение и нет owner stop/budget/Hold.
- Фоновые процессы агента: swarm bg \<команда> запускает процесс под custody runtime; выход процесса — сообщение агенту с кодом и хвостом вывода. Агент не опрашивает сам.

## Этапы миграции (раздел 12)

Этапы миграции и критерии приёмки — в [backlog.md](../backlog.md), единственном списке этапов. Здесь этапы не дублируются.

## Приёмка

Сценарии [4, 6–7, 9–11, 14–17, 24–26](scenarios.md): ложное «готово» и повтор ревью эскалируются по таблице; неизвестный F/K не изображает прогресс; поздний reviewer не принимает кандидат; edit снимает допуски; бюджет не восстанавливается через resume или разбиение. Конкретные проверочные команды выбираются при открытии этапа, результаты запусков не выводятся из зелёного check.py.

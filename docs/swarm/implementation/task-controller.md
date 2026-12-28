# Task controller: цикл задачи до готовности

> Целевой контракт v2.6, уточнён 02.12.2026. [Архитектура](../ARCHITECTURE.md), [граф](../GRAPH.md), [автоматы](automata.md). Измерения и ограничения — [STATUS.md](../STATUS.md).

**Зачем.** Один владелец политики Task: назначение, приёмка, разбор и gate. Состояние процесса, нативного хода и внешнего эффекта остаётся у своих владельцев.

**Владеет.** Переходы Task и Attempt; Candidate (создаёт), Verdict, Gate, Stop; quality detector (ложное «готово», нет прогресса между завершёнными ходами, отказы ревью); разбор застрявшей задачи; типизированный blocked; сроки ожиданий; учёт расхода Attempt; ручной/автоматический режим (gate auto | owner); дочерние задачи и пробуждение; сборка пакета передачи.

**Вход.** События Task из таблицы событий ([automata.md](automata.md)): от планировщика, runtime, check runner, ревьюера, интегратора, детектора, владельца, сверки.

**Выход.** Условные переходы в Store по (rev, gen); команды runtime (steer, interrupt, resume, stop); Candidate в очередь интегратора; Gate в inbox владельца; уведомления.

**Инварианты.**
- Агенту не верим: «готово» принимается только от аутентифицированной команды текущего Attempt и только вместе с проверками, которые запускает демон.
- Правка задачи (rev+1) снимает допуски кандидата прежней ревизии. Running executor получает её через существующий correction input после доказанного terminal boundary. Если точный Runtime journal не содержит записи dispatch, controller восстанавливает предыдущий terminal turn и возвращает актуальную правку в `planned`; после доказанного exit такая отправка снимается до проверки terminal custody. При наличии записи dispatch исход разрешается по исходной квитанции. Edit во время интеграции ждёт publication reconcile и существующего follow-up/cancel решения.
- Выпуск, который отправляет live edits, разворачивается после выпуска, который восстанавливает сохранённые квитанции correction до проверки terminal custody. Этот выпуск-читатель должен оставаться целью отката. До включения отправки Stop и Resume применяют сохранённую редакцию.
- Attached adapters compare the correction predecessor with the exact terminal turn they retain. An idle or source preflight that refuses a fresh operation before native input returns `NativeNotDispatched`; the previous turn stays bound for the next eligible send. A resumed OpenCode session proves native idle at attachment and uses the Store predecessor until it observes its first locally bound turn.
- Качество и повторное ложное «готово» требуют вердикта разбора перед заменой. Проверенный отказ маршрута допускает явно настроенный fallback через тот же gate replace_executor; смерть процесса сначала восстанавливает то же исполнение.
- Разбор всегда через held(analysis): во время разбора в worktree нет второго писателя.
- done ставят интегратор по доказательству опубликованного дерева/OID либо приёмка report/no_change по gate accept_review. Завершение всех дочерних запускает проверку исходной цели по report, а не подменяет её.
- Расход хранится под исходным Attempt. Без подтверждённой стоимости сохраняется unknown.
- Один Workspace не имеет двух живых писателей. Независимые worktrees могут менять одинаковые имена файлов; совместимость результатов решает Git-интеграция.
- Исполнитель паркуется, пока Task в review, queued или integrating: процессы остановлены, сессия и worktree сохранены (automata.md, Attempt).
- Текущее ожидание, время его начала и срок следующей пробы хранятся в строке Task. Ожидания чистки привязаны к Attempt и не заменяют ожидание самой Task. Список ожиданий и Task detail читают состояние независимо от доставки. При смене причины автоматического ожидания число сообщений владельцу не растёт. При отказе провайдера контроллер сначала ищет разрешённый маршрут. Если маршруты исчерпаны, `swarm inbox` показывает один Owner Envelope с причиной, следующим шагом и действием владельца.

**Зависит от.** [automata.md](automata.md) (полная таблица переходов — обязательна), [store.md](store.md), [daemon.md](daemon.md) (захват, поколения, сверка), [integrator.md](integrator.md) (очередь), [config.md](config.md) (workflow.toml: gate, сроки).

**Статус.** Проверка таблиц описана в [tools/README.md](../tools/README.md); она не доказывает работу runtime. Порог shared progress detector закреплён контрактом runtime.md, другие пороги детектора и размер порций требуют измерения; польза ролей измеряется по принятому результату.

Механизм и проверка повторов — [переходы](automata.md), [карта кода](../code-map.toml) и [измерения](../STATUS.md).

---

## 5. Цикл задачи до готовности

Менеджер задаёт критерии и scope; исполнитель готовит результат; демон проверяет; независимый reviewer даёт Verdict; интегратор публикует. Ошибка возвращает конкретное наблюдение, повтор без прогресса идёт на разбор. Все переходы — в [automata.md](automata.md), второй таблицы здесь нет.

### Task и Attempt

- Task: id, ревизия, исходный запрос владельца, явные запреты и поправки владельца, обязательные источники, цель, критерии со ссылкой на запрос, область записи, входы проверки, вид результата, текущий этап, флаг hard; ожидание владельца представлено Gate и held(gate). Один (assignment key, brief) — одна Task. Каждая правка проходит admission по собственному id; применение повышает rev и снимает старые допуски, повтор id не повышает rev снова. Во время неустановленного исхода интеграции единственная полная правка сохраняется по pending_edit_id до применения либо создания follow-up; cancel подавляет это продолжение по [automata.md](automata.md#отложенная-правка-определения).
- Attempt: ревизия Task, роль, номер (у роли executor номер и есть поколение), Runtime, worktree, id команды запуска, привязка нативной сессии. Команды и нативные ходы остаются своими фактами, внутрь Task не копируются.
- Строка Task содержит текущее поручение и область записи. Полный снимок каждой ревизии сохраняется транзакционно до экспорта ([store.md](store.md)). Сбой до экспорта не теряет критерии.

Карточка показывает текущее поручение, цель и критерии. Если поручение изменилось, исходный текст первой ревизии идёт последним, чтобы при сокращении контекста сохранить текущую редакцию. Если исходный текст недоступен или содержит секрет, он опускается. Автор последней применённой правки определяется по удостоверенному отправителю, а не по тексту или согласовавшему Gate. Без доказательства авторства карточка сообщает, что автор неизвестен. Для проверки сравните карточки до и после правки менеджера, после отклонённой правки и после удаления секрета из поручения.

Проверяются замороженные критерии, scope и входы проверок. Применённая правка повышает Task.rev, отзывает допуски результата прежней ревизии и требует результата по новой. Для running direct Task с поддержкой live corrections controller обновляет `.swarm/task.md` и после доказанной terminal boundary передаёт полное определение текущему executor через существующий correction input. Attempt, generation, credential и native session сохраняются; acknowledged rev продвигается только после COMMIT точной квитанции этого input. До этого бизнес-результаты по новой rev не принимаются, а уже начатые эффекты сохраняют прежнюю revision fence. Если live correction недоступна или отправка не подтверждена, controller сверяет исходную квитанцию либо откладывает отправку до Stop/Resume; unknown не превращается в повторный ввод. Декомпозиция aggregate остаётся у `task.plan` и manager, без отдельного Goal planner.

Режим задаётся существующим полем mode определения Task. Direct создаётся ready и идёт через обычный controller claim к executor; aggregate создаётся held(children) и использует manager planning. Managed Goal bridge уже выбирает Direct. Атомарная работа не требует искусственной aggregate обёртки, детей и дополнительного aggregate review. Исходники текущего пути и отличие от прежнего описания указаны в [PLAN](../PLAN.md#дополнение-после-проверки-локального-аудита).

### Folder intake

A cron firing and an owner `triggers.folder_intake` request both admit a folder
brief by its original assignment key and filename. The Task admission and
source binding commit with the cron cursor or the manual receipt in one Store
transaction. Manual replay reads the original receipt before selecting a brief
and preserves the scheduled cursor. Legacy source records remain admitted.
Explicit owner inclusion can select an unadmitted brief below the legacy floor.
Intake scans the directory and selects one eligible brief in filename order
using stable-file or `.ready` evidence. Open Tasks, including held Tasks and
those awaiting publication, do not block intake. Claim checks Account capacity.
Fresh Agent launch requests with the old
`assignment` argument are refused after exact receipt lookup.

The accepted Task template names the required workflow checks. Preserve the
previous check command and deadline when migrating a folder. Terminal change
evidence comes from publication readback. Workspace retirement uses verified
Attempt exit. Finish legacy Agent work with its existing completion and custody
path before cutover. The durable folder fence preserves prior admissions.

A new direct or queued managed Goal, including one inherited from Project
policy, admits a Task or returns an explicit refusal. The launch bridge
requires an Owner request that accepts Task receipts. Ordinary Task admission
receives the launch text with the requested source excerpts and digests.
An exact retry returns the original receipt without rereading the files.
Task admission binds the
registered checkout, uses the Task class and Project-owned worktree, and
requires an exact approved workflow check. An Owner workspace launch resolves
and registers the Project from settings before reading inherited policy. A
workspace launch without a verified Project returns a refusal. Private chat
does not require Project resolution. Explicit profile, harness or model selectors require one matching route and cannot be combined with a class.
A different checkout, named worktree, base and Goal policy overrides require an exact
Task mapping before admission. A queued Goal waits in the Task scheduler, and
the original intent reads back the Task ID. Plain launches keep Agent
admission. A queued plain launch stays plain if Project policy changes while
it waits. Previously accepted launches keep their existing IDs,
execution path and receipts.

Desktop history may read retained historical Agent Goals through `goal.get`.
All managed work is admitted and executed through the Task controller.

The ProjectAssignment launch owns a manager lease for the project team. For
managed planning, create an aggregate Task and call `task.manager.start`
with its current revision. A lease launch with an explicit or inherited Goal
returns `unsupported` before Workspace preparation. The Owner can
choose a plain manager with an explicit policy opt-out. Exact retries of
previously accepted manager launches return the original assignment receipt.

Agent switch and Project transfer continue ordinary Agent work. An Agent
switch into a different Project with an unsupported check mapping returns
`unsupported` before dispatching the source Stop. Create a Task in the
destination Project for checked work.

Control journal compatibility version 2 accepts bound launch controls. A managed
launch can bind the registered checkout, Git common directory, resolved base
commit, requested branch and an explicit executor pin. The command must
uniquely match one required workflow check. An explicit deadline can shorten
that check's workflow TTL; an omitted deadline uses the workflow TTL. The
bound launch receipt freezes the check's input globs, deadline and Owner-approved
timeout retry flag. A CheckRun key includes those globs and the complete frozen
commit tree, so a changed input cannot reuse passing evidence. After a timeout or interruption, automatic recovery requires
proof of process-family exit and check cleanup; uncertain custody remains held.
Control compatibility level 4 replays this frozen check policy; rollback
preflight returns RollbackHeld for a level-3 release after such a launch is witnessed.
Claim and Start enforce
these bindings after restart and after an edit replaces an unsent Start.
The desktop submits the [Task class](routing.md) under the Goal. A managed
launch role selects the same class. Conflicting choices are refused.
Without a pin or a class the scheduler uses the default list. A named
`--worktree` pins that branch, while bare `--worktree` pins the generated
`swarm/<Task ID>-g1` branch. Both freeze the resolved Git base.

An Executor can take over its bound branch in the exact stopped predecessor
Workspace after Store transfers custody in one transaction. Fresh Workspaces
use the generated Attempt path. If the predecessor Workspace was retired,
the exact rejected Candidate can seed the replacement after Git proves that
it descends from the pinned comparison base. Store retains the source and both
commit identities for retry and Start readback.

An accepted `restart_clean` releases the exact stopped predecessor's bound
Workspace through the journaled cleanup sequence after process exit and source
drain. Archive, worktree removal, and branch removal retain their sender and
readback fences. The old custody row becomes removed only when the final branch
removal settles in Store; a successor then recreates the branch from the frozen
base. An admitted cleanup step remains recoverable after a later Task edit.
During the first deployment of v3 Workspace writes, nonterminal
`restart_clean` cleanup waits before planning or sending an effect until the
candidate's exact update has completed: a ready health assessment names its
backup, and that attempt's rollback backup has been discarded. Unrelated
retained backups do not hold an accepted compatibility-version-5 image. A
retained attempt marker binds that decision to the candidate executable across
restarts. A later candidate saves its accepted predecessor's marker before replacing its
own; both matching ready decisions survive health-record pruning, so rollback
to the accepted predecessor resumes cleanup once the later attempt's exact
rollback evidence has gone, including when both images have identical bytes.
The wait appears in the Owner Inbox; terminal Task cleanup remains available.
After a later update rolls back to this accepted image, cleanup resumes once
the newer attempt's rollback backup is gone.

Bound launch writes require control journal compatibility version 2. Versions 0
and 1 reject bound controls during rollback preflight. A transferred Workspace
requires compatibility version 3. Production release `4cb6e303` advertises
compatibility 4 and its rollback target `24a719a4` advertises compatibility 3;
both decode version-3 control frames. Rollback preflight refuses compatibility
version 2 while a transferred Workspace exists.

Compatibility version 5 also advertises the ability to finish an active
`restart_clean` Workspace release. Versions 3 and 4 can decode its custody but
cannot complete its nonterminal cleanup. Rollback preflight therefore refuses
targets below version 5 while such a cleanup is unsettled. Once it completes,
this condition no longer blocks rollback. This rollback boundary is checked
against the same Store snapshot as the control journal.

A local secret scan retry arms its existing CheckRun receipt before starting
the result-producing scanner. Stop or a changed Task scope revokes that
run; Swarm waits for the same process family to exit before releasing its
Workspace. On restart, confirmed exit without a result leaves the Task held
and permits only a new explicit retry. Restoring a backup does not turn its
queued or formerly unarmed scan into proof of absence. The separate scanner
version and configuration probes do not carry a result receipt.

Compatibility level 10 understands these retained scanner process receipts.
Control journal framing is unchanged from level 9. This scanner check
refuses an older rollback target while the selected Store contains an
unresolved scanner process receipt. Older snapshots without that receipt
column can still pass this check.

### Запуск Task

1. Прочитать профиль и Git без нативных эффектов; эти данные — предварительные, условия перепроверяются транзакционно.
2. В Store проверить id операции claim и её смысл, ready, rev, Project, custody предыдущего Attempt, зависимости, Hold и ёмкость. В той же транзакции создать Attempt, новое gen, намерение запуска с op_id.
3. После COMMIT закрепить локальный OID и путь в custody Attempt, создать worktree и отправить start из outbox. При отсутствии сохранённой или заданной базы локальный запуск берёт HEAD зарегистрированного checkout без fetch. Повтор подготовки/старта идёт с тем же op_id/attempt_id и не создаёт второго исполнителя. Отсутствие объекта до отправки позволяет завершить Start как proven-unsent. Для неизвестного исхода запуска сохраняются custody и занятость слота до сверки.
4. Ветка — swarm/<task>-g<n>; n executor Attempt равен Task.gen. Ревьюер и разборщик имеют собственный attempt_id внутри того же gen.
5. Готовность сессии, приём доставки и turn_end не закрывают Task. Unknown требует сверки. Полные правила [claim и Attempt](automata.md).
6. A refused automatic claim leaves the Task `ready` and stores the refusal in `task_admissions` with its reason and the blocking ids (dependency, prior Attempt custody, Hold, account, definition); `task get` shows the latest refusal as the Task's claim blocker. The wait list shows the blocker and the next automatic step. Only a blocker requiring the Owner (for example, a definition repair) opens an Envelope. Acknowledgement leaves the wait in place. The claim is re-checked, each time under a fresh scheduler operation id so a retained refusal is not replayed, after a commit that can clear the blocker (dependency done, prior custody settled, Hold lifted, slot released, definition accepted) and at the blocker's own deadline. The Task controller owns the recheck.

ReviewSubject закрепляет предмет ревью: точный Candidate для change либо неизменяемый снимок report/no_change с digest содержимого, task/rev/gen и необходимым evidence. Для no_change он создаётся после проверок из сохранённого Task.result: базовый OID, объяснение и итоговые CheckRun refs; при пустом required-наборе фиксирует этот факт и workflow revision, а не выдуманный CheckRun. Проверки до review используют subject_key результата, поэтому ссылки ReviewSubject и CheckRun не образуют цикл. Verdict ссылается на этот subject и назначенный author_attempt_id; отсутствие Git-коммита у report не мешает приёмке. Изменение артефакта создаёт новый subject и снимает старый допуск.

### Планирование aggregate цели

Task с definition.mode=direct исполняется непосредственно; mode=aggregate допускает только kind=report и объединяет дочернюю работу. Aggregate создаётся в held(children) с plan_ready=false и исходным поручением. Пустой список детей не означает выполненную цель. Это варианты существующей Task, не отдельная сущность Goal.

Менеджера aggregate назначает сам controller, как ревьюера и разборщика: при создании aggregate, после отказа её приёмки и после отмены ребёнка ([automata.md](automata.md#план-менеджера)). Владелец либо текущий менеджер проекта может вызвать task.manager.start с expected_rev сам; при `[plan] manager = "owner"` это единственный путь. При `gate.claim = "owner"` действует только явное назначение владельца: controller сохраняет ожидание с действием в TaskWait и ждёт смены политики либо назначения. Controller допускает одновременно один Attempt роли manager; он использует обычные route/capacity, runtime и остановку. ProjectAssignment остаётся назначением менеджера всего проекта. Привязка к его identity/epoch/revision даёт право управлять целью, но не подменяет task/rev/gen/attempt_id и не превращает постоянный чат менеджера в Attempt. Смена project manager отзывает прежнее полномочие планирования, сохраняя уже принятые задачи и их работу.

Отмена ребёнка отзывает ещё не отправленные команды запуска и смены ревизии. Контроллер назначает нового менеджера после завершения Runtime-эффектов ребёнка и его текущих потомков. При изменении состава детей Store повторно проверяет их custody.

The Owner can launch a local Project manager with `swarm project assignment launch <project> --profile <profile> --task-authority`. `project.assignment.get` shows the active delegation in `task_methods`. The manager can create, read, edit, pause, resume, cancel, steer and interrupt Tasks in the assigned Project, read Gate and turn-control receipts, and decide review, analysis and dependency Gates. Claim, merge and cleanup decisions require the Owner. Definitions and dependency edges must stay within the assigned Project. Delegated edits and Dependency Gate approvals preserve review required by the current Task or its workflow. The Store rechecks the live assignment and its epoch and revision before mutation or exact receipt replay. Release, reassignment or a new Agent generation ends the delegation. Launches without the flag and self-claims grant no Task methods through this delegation. During a local transfer, the Owner may use the same flag on the replacement launch: only the exact applied launch of the selected generation is attached at transfer commit. The predecessor's delegation is never inherited, and a reused idle Agent or remote successor does not receive this local grant.

With `--task-authority --read-decisions`, the launch SEND or committed transfer brief instructs the manager to read `project.owner_policy.current` via `swarm_read` or the managed shell's `ELIOT_SWARM_CLI`. It contains neither the decisions nor proof of reading. The assignment exposes `decision_registration_revision` only while the exact local grant is active. A pending transfer suspends this read; changing registration revokes it. The successor needs a fresh grant. Editing decisions and reading historical revisions remain Owner-only. Verify by comparing `project assignment get` and `project decision current` as the two managers before and after transfer commit.

Delegated controls use the same retained Owner receipt shapes as remote Grant controls so older releases can resolve pauses, corrections and dependency Gates. A companion Task admission records the Agent principal, Project, assignment epoch and revision in the same transaction. Exact local retries use that binding and the current assignment, even if the `task.manager_mutation` audit event was pruned during rollback. Owner replay rejects the operation ID of a delegated receipt. The create receipt keeps its original Agent principal.

Manager получает определение текущей ревизии Task с исходным запросом и целью. Manager передаёт task.plan: полный следующий набор текущих детей (сохранённые id/rev и определения новых), связь с критериями владельца. Store сохраняет предложение под исходным id; children ещё не выпускаются. После подтверждённой остановки manager и терминальных квитанций controller повторно проверяет parent rev, полномочия, состояние затронутых детей и одной транзакцией применяет план через edit. Повтор id возвращает тот же набор child id; ошибка не оставляет половину плана. Неизменённые дети могут продолжать работать; изменение или исключение ребёнка требует отсутствия его живых/неподтверждённых эффектов. Для завершённого ребёнка parked Attempt с подтверждением остановки считается остановленным; открытые эффекты по-прежнему блокируют изменение. Старые результаты и связи остаются в истории.

Принятый plan сохраняет автора для исключения из reviewer assignment. После принятого плана родитель ждёт в held(children); all-done для непустого актуального набора создаёт aggregate report и независимое review. Отказ Reviewer или отказ владельца на Gate приёмки передаёт причину следующему bounded manager Attempt; analyst split остаётся способом восстановления, а не обязательным входом обычного планирования. Канонические поля, приём плана, fencing и отказы manager — [automata.md](automata.md#план-менеджера).

The Store freezes the aggregate report with reviewer admission. The admission event carries the Task revision, generation, report digest and the ID of the retained report snapshot. The snapshot remains available after a later plan changes the current Task result. Only the assigned reviewer can follow an omitted child report reference through [the paged report read](cli-mcp.md). Each page is bound to the frozen child revision and payload digest.

A child revision change, including a nested plan or analyst split, invalidates the waiting parent's plan. On a child event or recovery the controller compares current and planned revisions in the Store. The manager must bind the new revision to the parent's criteria before acceptance; the previous binding remains visible for replanning. Cycle checks follow both explicit dependencies and plan membership, including proposed children.

## Ход работы

- План. Менеджер пишет task.md с проверяемыми критериями (команда проверки или чеклист для ревьюера), областью записи (glob путей) и видом результата. Исходный запрос владельца хранится в задаче рядом с критериями: если менеджер ошибся при нарезке, финальная проверка сравнивает с запросом, а не только с придуманными критериями. Задача без команды проверки идёт через ревью. Если область непонятна, сначала разведка только на чтение. Запись вне области отзывает допуск. В NP-Bench на детерминированных сценариях с заранее заданными областями было 9 чистых интеграций из 9 против 1 из 9 (ADA AUT-H19); гарантии для произвольного проекта это не даёт, а выводить области автоматически мы не умеем.
- Claim, edit, resume и retry допускают одинаковые scope в разных worktrees, в том числе при активной заявке Agent. Проверка пути при резервировании Task и запуске Agent использует сохранённую custody и отклоняет занятый путь.
- Исполнение. Один исполнитель на задачу в своём worktree и ветке.
- Контроллер выбирает ближайший срок для принятой заявки, Stop в `sending` или `unknown` и сверки публикации, включая `gate_wait`. Срок публикации будит обработчик репозитория, допуск по-прежнему требует одобрения Gate. При временной ошибке чтения результата Store сохраняет причину и срок следующей сверки для этой `submission_seq`. Владелец видит их в одном ожидании `done_pending`. Проверка — восстановить чтение без новых событий и убедиться, что сверка продолжается после перезапуска.
- Результат. Task.kind = change принимает change либо обоснованный no_change; Task.kind = report принимает report. Ошибка kind отвергается до перехода. Новый локальный task.done отклоняет незакоммиченные правки отслеживаемых файлов, а для change без no_change — ещё и пустой diff относительно требуемой базы. Временный сбой чтения Git заявку не отклоняет: она принимается, а единственное наблюдение результата повторяет проверку по своему сроку и завершает её один раз, без повторных подач с новым ID. Наблюдение заново отклоняет незакоммиченные правки и пустой diff через `task.result_rejected`: после восстановления Git исполнитель коммитит и подаёт заново, несобранные правки в замороженный результат не попадают. Ход продолжается без park. Проверка — при уже непустом committed diff вызвать task.done с правкой до и после git add, затем после коммита в том же ходе. Для no_change сначала обязательные проверки на зафиксированной базе, затем отдельное ревью даже при review.enabled=false. Before Stage 4, the submission returns unsupported because acceptance requires review. Report не требует фиктивного Git-коммита. Облачный terminal-результат проходит ту же приёмку после fetch/сканирования; без commit/no_change он сразу идёт на разбор один раз по terminal id. Первый cloud slice не реактивирует terminal session; новая попытка проходит обычный analysis/Gate/claim.
- До проверки последней принятой `task.done` текущего исполнителя Task показывает ожидание `done_pending`. Повтор с тем же ID возвращает квитанцию. Новая заявка в том же Attempt и rev атомарно закрывает предыдущую событием `task.done_superseded` с её `submission_seq` и ID заменившей операции. Позднее наблюдение старой заявки не запускает проверки. При паузе заявка сохраняется до возобновления того же Attempt или явно закрывается при возврате в ready. После рестарта и возврата с ревью уже доставленная правка не требует повторной отправки из-за смены хода. Источник и проверка — [code-map](../code-map.toml), раздел приёма фактов исполнителя.
- Report executors receive instructions to put the complete report in `task.done` text. Swarm freezes that text as the report artifact. A submission with an empty body or only references requests the report itself; the same omission on a new submission goes to analysis. The independent reviewer checks the report against the Task criteria. When independent review is disabled, the Owner checks the exact saved report through the `accept_review` Gate before completion.
- «Готово». Агент говорит swarm task done или останавливается. Демон словам не верит: Betterleaks и проверки из workflow запускает сам в check runner на итоговом состоянии ветки. Упали — агент получает текст ошибки и возвращается к работе; другая подача с той же ошибкой идёт на разбор, разные ошибки не складываются. K считается только из механических проверок (определение ниже); ни LLM-судья, ни слова агента решение о прогрессе не принимают. Основание: в EvilGenie GPT-5 как судья пропускал 16,7% нарушений (FNR; «holdout tests are not foolproof»; исследование 2026-12-01-r3, https://arxiv.org/pdf/2511.21654); METR (2025-06-05) фиксирует reward hacking у моделей, в том числе у o3 (0,7% запусков по всем HCAST-задачам; https://metr.org/blog/2025-06-05-recent-reward-hacking).
- The Stage 8 Stop callback can offer a bounded continuation for actionable committed evidence. The Store owns the Task counter and admits at most three blocks without a proved change in both F and K. The fourth callback yields to the existing detector. [Hook contract](hooks.md)
- Ревью. Назначается, когда проверки зелёные. Ревьюер — независимое задание; его маршрут выбирает код по [правилу независимости](routing.md#маршрут-ревьюера-и-разборщика): другая семья моделей, иначе другая модель, иначе та же модель в новой сессии с пометкой в Verdict и уведомлением владельца. Получает task.md с ревизией и исходным запросом, уже просканированный дифф, раздел архитектуры, которому принадлежит изменяемый модуль, и затронутые вызывающие пути; рассуждения исполнителя не получает (ADA SYS-D62). Вердикт по каждому критерию, плюс пять вопросов к фактическому диффу: какая обязанность меняется и у кого остаётся единственное владение; какой существующий механизм использован, а если появился новый — какой старый путь удалён; нет ли второй копии состояния, независимого retry, скрытого fallback или обхода общего эффекта; не расширились ли публичный API, зависимости и полномочия сверх задачи; проверен ли вызывающий путь и сборка затронутых частей. Итог: принять, доработать с конкретикой, отклонить.
- Очередь merge. Интегратор выбирает непрерывную готовую часть FIFO репозитория (раздел 6 [↗](integrator.md)). Резервация review сохраняет приоритет при возврате. Интегратор пропускает review и gate:merge при выборе готовых Tasks. До отправки main участник за головой остаётся queued. Отмена или правка меняет его допуск и требует пересборки пакета. При фиксации общей отправки все участники в integrating. Task Controller распознаёт общий открытый Step и при held(integration_unknown), сохраняет pending до сверки и закрывает каждую Task по её собственному merged_oid. Проверка — пройти отмену до и после sending, затем потерю ответа по [автомату](automata.md#переходы-integrationstep).
- Проверка цели. Сверяет с исходным запросом владельца не менеджер, который резал цель. Не всё сделано — новые задачи.
- Допуск к работе. Задачи `change` и `report` запускаются параллельно в пределах ёмкости Account и Route при достаточном запасе места на диске. Длина очереди интегратора на claim не влияет. Кандидаты ждут публикации в FIFO своего репозитория ([правило 12](../ARCHITECTURE.md#двенадцать-правил-сжато), решение владельца 13.12.2026).

Цена ролей видна: по умолчанию один исполнитель на задачу; ревью и проверка цели включаются политикой workflow.toml, а не на каждую задачу автоматически. Эффективность меряется по принятой работе: стоимость всех попыток и ролей, число возвратов и регрессий, время до интеграции, минуты ручного вмешательства. Дополнительный ревьюер сравнивается и с вариантом без него, и с одной дополнительной обычной попыткой при том же бюджете (ADA RUL-10, RUL-12).

- Повтор ревью. Замечание ревью уходит исполнителю с сигнатурой (критерий, файл, суть). Замечание с той же сигнатурой повторно не отправляется и исправлением не считается; повтор той же сигнатуры переводит задачу в разбор, а не в очередной steer. Новый раунд ревью принимается только с новым фактом (ADA SYS-D63, SYS-D64). Для отказа по CodeCandidate ревьюер может передать `finding`: `criterion_id` из закреплённой ревизии Task, `file` как метку пути и `substance` как конкретный дефект. Store сравнивает точную сигнатуру с предыдущим завершённым отказом той же ревизии на другом `(base, tree)`; другой ID вердикта, commit или поколение без новых Git-данных сами по себе не доказывают повтор. Старый отказ без `finding` обрабатывается по существующему правилу, без сравнения свободного текста. Вход ревьюера CodeCandidate несёт сохранённое замечание предыдущего завершённого отказа той же ревизии: если тот же дефект остался в новом кандидате, ревьюер возвращает ту же тройку без изменений, иначе описывает найденное; сравнение остаётся точным, без нечёткого сопоставления текста.
- При красной проверке до ревью или после пересборки прежний и новый исполнители получают одну и ту же причину из CheckRun и шага интеграции: кандидат, база, команда, код выхода, очищенный вывод с ошибкой и затронутым путём, ссылка на полный лог (ADA SYS-D65). При конфликте передаются шаг и конфликтующие пути. Включить конкретный main требуется только при смене базы.
- Если в той же ревизии Task проверка уже отклонила то же дерево на той же базе с теми же входами (workflow, команда, привязки и окружение), повтор ссылается на исходный отказ без нового запуска. Ошибка инфраструктуры не считается отказом кандидата.
- Задача о дефекте несёт в task.md команду воспроизведения и ожидаемое наблюдение (ADA SYS-D07).
- Вердикт регрессии. Для задачи о дефекте check runner прогоняет новый тест на базе кандидата и на кандидате: «регрессия доказана» — на базе падает, на кандидате проходит. Если базу прогнать нельзя (тест не собирается на базе, нет окружения), вердикт — «прошло с оговоркой» с причиной; оговорка видна ревьюеру и Gate merge и сама done не блокирует (ADA CHK-175).
- Типы изменений. Кандидат несёт список изменений по типам: обычный файл, symlink, бинарный файл, переименование, смена mode, добавление и удаление. symlink с целью вне репозитория и любой тип изменения вне области записи отклоняются до проверок (ADA CHK-171); проверка содержимого бинарных файлов не делается — правило 11.
- Откат хода. В целевой модели отката хода агенту нет: неудачная попытка заменяется новым поколением с сохранённого коммита или WIP. Внешние эффекты (push, сообщения, вызовы API) не откатываются восстановлением файлов (ADA SYS-D47).
- Варианты. Параллельное сравнение вариантов разными моделями отложено до данных о содержательной неопределённости (ADA SYS-D36; STATUS.md).

### Детектор

Признаки отслеживает код. Завершённые ходы с неизменными F/K остаются отдельным quality no-progress сигналом. Застой открытого хода определяется общим Runtime progress detector для Agents и Task Attempts в [runtime.md](runtime.md). Обрыв хода ошибкой API ловится классификацией ошибок (раздел 7 [↗](routing.md)), а не детектором. Счётчики — повод для разбора, а не критерий качества.

Отпечаток и ключ исхода (определение; детектор — с этапа 3, Stop hook — с этапа 8).
- Отпечаток F = (HEAD^{tree}, дайджест грязного содержимого). Дайджест — sha256 по `git status --porcelain=v2 -z --untracked-files=all` и содержимому изменённых и новых файлов; игнорируемые git файлы и сгенерированная карточка `.swarm/task.md` не входят: проверка чистоты при done её тоже пропускает, поэтому чистое сданное дерево даёт тот же F, что и отпечаток его CheckRun. Ветка и сообщение коммита не входят: амендом или переименованием ветки прогресс не изображается. Неполное чтение (ошибка Git, таймаут) даёт Incomplete: это неизвестное наблюдение, которое не увеличивает и не сбрасывает счётчики застоя. Оно не доказывает прогресс.
- Ключ исхода K = отсортированный список (id проверки, passed | failed | error, код выхода, sha256 полного вывода) последнего CheckRun на этом F. Пропущенная проверка (skipped, 0 собранных тестов, пропуск без ключа или зависимости) и прерванная по check\_ttl входят в K как error, а не passed ([checks.md](plugins/checks.md)). Обязательная проверка без CheckRun (MISSING) и с потерянным исходом (UNKNOWN) тоже входят в K как error, не как green (решение аудита 01.12.2026). Обрезанный или потерянный вывод делает K неполным: счётчики не увеличиваются и не сбрасываются; проверки повторяются по своему протоколу.
- Ход без прогресса для детектора: на событии runtime turn\_end ([runtime.md](runtime.md), «События») F равен F прошлого turn\_end, и за ход не появилось нового CheckRun с другим K, Candidate или report.
- Блокировка Stop hook без прогресса: F не изменился, либо проверки перезапущены и дали тот же K. Счётчик сбрасывается, только когда меняются и F, и K.
- Признаки различаются намеренно: детектору застоя достаточно любой работы (меняется F), а Stop hook отпускает агента от блокировок только при движении проверок, иначе косметическая правка сбрасывала бы предел.

| Признак | Как меряем | Порог | Действие |
| --- | --- | --- | --- |
| ложное «готово» | сопоставить ошибки разных подач результата | совпадение на новой подаче | новая ошибка — вернуть текст исполнителю; повтор той же — разбор |
| нет прогресса | завершённые ходы с полными неизменными F/K без нового Candidate/report | 15 подряд; затем следующий завершённый ход после steer без прогресса | первый no_progress — один steer; второй — разбор |
| открытый ход застыл | нет нативных событий и нет CPU/IO growth в verified process family | единый 30-минутный no-progress window для Agent и Task Attempt | `turn.unknown`, причина `native_progress_stalled`, численные факты в Owner Envelope; точный turn остаётся unknown до late terminal/readback или recovery по exit path ([runtime.md](runtime.md), [automata.md](automata.md)) |
| ревью отклоняет | подряд | 3 | разбор |

Ход с молчащим build или benchmark не считается застывшим, пока процессная семья показывает CPU/IO growth. Ожидающий известного native approval или owner input не является активным ходом для sampling. Stream gap или unverified custody сбрасывает интервал наблюдения. Отсутствие достоверных custody или activity данных оставляет результат unknown и не доказывает stall. Сам порог не прерывает процесс, не повторяет unresolved effect и не назначает новый Attempt.

Счётчики и условия сброса определены только в [automata.md](automata.md). no_progress_turns считает завершённые ходы, no_progress — этап эскалации (steer, затем разбор). Resume и повтор одного Event ничего не обнуляют; неполное наблюдение не выдаётся за прогресс. Новый gen сохраняет историю Stop.

When the current turn ends with `success` or `failure` while its exact Task Runtime remains open, the last of the exact input receipt and native `turn.completed` settles the reporting decision in the same transaction. An admitted `task.done`, a blocker for that turn, a verdict, a pending plan or a pending control keeps its own path. Otherwise the existing detector outbox queues one request in the same session: a result for the executor, a verdict for the reviewer or analyst, or a plan for the manager. An uncertain send requires readback of that operation. Replay cannot queue a second request.

If the follow-up also ends without a report or the request is proven undeliverable, the controller records a scoped Stop with reason `missing_report`. A second omission on the exact completed follow-up turn goes to analysis. Without proof of that turn, fresh executor admission requires prior writer custody to settle. A missing analyst verdict or manager plan stops only that Attempt and leaves the analysis packet or child plan state intact. The ordinary stopped-Attempt path resumes admission only after custody settles. This rule does not stop a live or unknown turn. A missing verdict, non-provider launch failure, launch expiry or confirmed reviewer Runtime exit releases the rebase reservation and leaves the Task in review. Review TTL still bounds launch and the rebase queue reservation. It cannot terminate a running reviewer or invalidate its verdict.

After stop proof, reviewer admission prefers an untried eligible route, then the least recently tried route with a transient miss. Failure evidence matches the full frozen assignment digest and profile binding. Runtime exit, launch expiry, launch failure, refusal of a report request and an unanswered follow-up are distinct outcomes. Unknown sends still require readback.

When every usable path repeats an outcome on distinct stopped Attempts, one analysis receives the reviewed result, outcomes and Attempt IDs. A missing Runtime attachment and a journal readback proving no send can both yield `refused`. Neither proves a persistent fault. Admission imposes no configuration wait and infers no rejection. A closed analysis with a verdict retires the paired evidence. On return to review the same route can run again, even for the same subject and profile. Verify [scenario 29](scenarios.md) with both receipt orders, replay, late verdicts and a changed profile binding.

Правила detector: единичное наблюдение не доказывает застой; native events и рост CPU/IO verified family сбрасывают no-progress window; текущий Attempt подтверждается соединением; diff и CheckRun проверяются кодом. Ослабление проверок вне разрешённого scope отвергается интегратором, а не принимается как прогресс. 30 минут — согласованный контрактный порог, а не измеренный оптимум; источники решений — [RULES.md](../RULES.md) и [STATUS.md](../STATUS.md).

### Разбор

Разборщик — агент другой модели или семьи по тому же [правилу независимости](routing.md#маршрут-ревьюера-и-разборщика), что и ревьюер; его работа закреплена за Attempt роли analyst. Он получает task.md, journal.md, причины остановок, диффы и выводы проверок, всё после сканирования секретов. Вердикты: продолжить с конкретной подсказкой (steer); уточнить поручение (edit, ревизия +1); заменить исполнителя (gen+1 через протокол остановки, раздел 3 [↗](daemon.md)); пометить задачу трудной (флаг, этап не меняется); внешний эффект шага интегратора устанавливает только authoritative readback. Разборщик не подменяет эту сверку: done ставит только интегратор по доказательству (раздел 6 [↗](integrator.md)). В ручном режиме вердикт ждёт подтверждения владельца. Низкое качество требует вердикта разбора; структурный отказ маршрута допускает явно настроенный fallback через тот же gate замены. Смерть процесса сначала восстанавливает то же исполнение.

Для вердикта edit разборщик передаёт назначенный предмет и объект `edit` с тремя обязательными полями: `source_request`, `goal`, `criteria`. Полномочия, ограничения, зависимости и проверки сохраняются. Ручной Gate показывает предложенную правку. После подтверждённой остановки автора и необходимого согласования применяется обычная правка с ожидаемой ревизией предмета. Если ревизия или предмет сменились, старый вердикт не применяется. Повтор с исходным ID возвращает квитанцию, не вторую правку.

Откат на b1703096 не требует миграции. До смены версии завершите или отклоните открытые предложения edit, дождитесь записи управляющих команд, экспорта и очистки рабочих мест с обновлёнными карточками. Старый демон не применяет правку из вердикта и не распознаёт новые карточки при очистке. Используйте клиент той же версии для edit и его Gate. Прежние вердикты без предложения читаются как продолжение без правки.

Перед разбором записи Stop группируются по общей причине (модуль, тип сбоя, место): разборщик получает одну причину со списком симптомов (ADA SYS-D03). Вердикт относит причину к одному классу: дефект продукта, дыра проверки, нет предусловия, среда; класс пишется в Verdict/Event со ссылкой на исходный Stop (его evidence не переписывается) и определяет следующую задачу (исправление, новая проверка, ожидание предусловия, Hold маршрута) (ADA RUL-02). Вердикт replace разборщик даёт только вместе с опровергнутой гипотезой и различающим наблюдением в journal.md: смена исполнителя без нового факта повторяет провал (ADA RUL-07, AUT-R05).

### «Заблокирован»

Исполнитель передаёт причину через `swarm task blocked`. Обычный текст означает запрос владельцу (`input`). Можно указать префикс `access:`, `input:`, `dependency:`, `unclear:` или `cant:`. Типы системных ожиданий зарезервированы. Запрос сохраняет прежнюю форму. После успешного хода приоритет имеет принятый `task.done`. Иначе последняя квитанция blocked этого хода даёт один Stop с исходным текстом и `held(blocked:<тип>)`. Повтор `cant` с тем же объяснением после удаления краевых пробелов и без подтверждённого прогресса ведёт в analysis. Новое объяснение начинает серию заново.

Владелец видит текст в detail и inbox. После подтверждения остановки `task.resume` продолжает сохранённую сессию, а `task.edit` передаёт ей исправленную ревизию по обычным правилам допуска. Для проверки сопоставьте квитанцию с границами хода и Stop. Сверьте ревизию, поколение, Attempt, Runtime и идентификатор хода. В старых квитанциях без привязки к ходу проверьте порядок событий от начала до завершения хода.

### Сроки ожиданий

Повтор операции с тем же ID и содержимым возвращает прежнюю квитанцию без новых записей. Неизвестный эффект сначала сверяется по исходному ID и адресу. Для уже принятого результата временная недоступность Git не требует новой подачи. После отказа resume Task возвращается в ready: свежая сессия — новая операция, допустимая только после закрытия прежней custody.

Временный отказ запуска, тайм-аут или прерывание проверки и доказанная неотправка публикации оставляют Task в held(infra). При смерти manager или analyst без доставленного запроса отчёта сохраняется текущий предмет. Store записывает срок следующей пробы; пауза растёт без лимита попыток. После рестарта контроллер восстанавливает срок и при его наступлении снова проверяет ревизию, предмет, custody и допуск без участия владельца. Доказанный постоянный отказ даёт одно ожидание с действием владельца. Повторное отсутствие плана после доставленного запроса ведёт в разбор; повторное отсутствие вердикта аналитика на том же пакете требует исправления для точного Stop. Проверка: перезапустить контроллер во время паузы, восстановить зависимость и сверить [переходы](automata.md) без новой подачи или ручного снятия временного отказа.

Ordinary native launch pins the registered checkout's local commit before worktree creation; an explicit or retained base takes precedence. Cloud launch and publication keep the approved remote path. For a legacy Workspace base hold, the controller checks the registered checkout and exact local base after the previous Attempt closes. It grows the delay from `probe_min` to `probe_max_min` and commits `infra_fixed` only if the exact hold and Project registration still match. The Owner can also confirm repair manually with `swarm task infra-fixed` at the expected revision. A scheduled probe needs no Owner reply. Точные условия, сбросы и возврат после infra_fixed — [automata.md](automata.md).

Учёт активного времени Attempt использует монотонные часы; JWT/Grant, расписания, сроки хранения и внешние абсолютные retry-until — UTC. Сон, перезагрузка и скачок часов обрабатываются по [runtime.md](runtime.md) и [operations.md](operations.md): нельзя переносить значение monotonic между boot или начислять время сна как работу агента. При wake сначала сверяются процессы и внешние сроки, затем разрешаются эффекты.

### Учёт расхода Attempt

Каждая роль сохраняет токены, активное время и USD либо unknown для исходного Attempt. Активное время берётся из измеренного `active_elapsed_ms`; если квитанция его не содержит, время остаётся unknown. Интервал от намерения запуска до подтверждения остановки не оценивает активную работу. Resume продолжает учёт того же Attempt, а смена поколения или дочерняя задача получает собственную запись. Store принимает поздние аутентифицированные квитанции под исходным scope и учитывает повторную доставку только один раз. Расход виден в деталях Task и в `swarm usage`. Missing token, wall-time or USD amounts do not block applying a child plan whose dispatch and custody have settled.

При подтверждённом отказе провайдера controller сверяет неизвестный исход по исходному op_id и подтверждает custody прежнего Attempt. Затем он выбирает следующий маршрут по [routing.md](routing.md). При отсутствии доступного маршрута Task ждёт в held(provider) со своей причиной, следующим шагом и одним Owner Envelope. Неизменные F/K и повторное ложное «готово» остаются входами детектора и разбора.

A local route refusal before sending a new executor Start closes the Attempt and returns the Task to normal claim admission. An unsent external adoption waits for the route on its existing Attempt and rechecks the claim before sending a fresh Start for that session. A local refusal before sending a retained executor Start parks its existing session. The Task waits in `held(blocked:route_missing)` when the frozen route is absent or its original profile no longer matches. Task detail names the route and the Owner action. Accepted route edits wake the controller. Once the same route is compatible, the controller rechecks admission and journals a fresh Start on the same Attempt at the current Task revision. Edits during the wait preserve the original refusal receipt. A provider Hold already applicable to that route takes effect through its own recovery path.

### Изменения общих правил

Задача может предложить патч к инструкциям, skill или маршрутизации, когда найден конкретный повторяемый отказ. Такой патч — обычная задача со своим ревью; действующий исполнитель не меняет собственные полномочия, критерии и проверки, чтобы получить done. Постоянного агента, который переписывает общий harness после каждого отказа, нет.

Изменение инструкции роли или workflow меняет один компонент и сравнивается с прежним на тех же задачах, отрицательные исходы сохраняются. Роль, проверка или передача остаются, только если устраняют наблюдаемый отказ; удаление элемента сравнивается на тех же задачах (ADA AUT-R25, SYS-D77, RUL-10).

The false-done controller can resume the same native session after the scoped stop and park settle. This continuation uses committed result evidence. Compare same-session recovery with replacement by accepted results, delay and full price. Cache reuse must be measured through cache reads and writes.

## Передача задачи (раздел 4)

### Передача задачи и компакция

Пакет передачи не синхронизируется отдельной копией, а собирается при передаче из владельцев по id: исходное поручение и его изменения; действующие ограничения; ревизия Task и номер Attempt; сохранённый Git SHA или WIP-коммит; проверки и вердикты, привязанные к этому SHA; незавершённые команды с unknown; следующая работа и причины прошлых отказов; ссылка на нативную сессию, если харнесс тот же. При смене харнесса нативная сессия остаётся ссылкой для диагностики, а не курсором новой.

ADA AUT-P64: продолжение с остаточного состояния без истории и сигнала ошибки снижало успех на 20,6–53,5 п.п. Это довод передавать ветку вместе с историей, а не довод выбрасывать работу. Поэтому если заметки swarm task note нет, демон собирает факты сам (дифф, последний вывод проверок, причины остановок), и новый исполнитель продолжает с ветки. Старт с чистого main — вердикт разбора, а не умолчание. Выжимки моделью нет.

Доставка инструкции хранит путь источника, размер и SHA-256, привязку Attempt, факты усечения/редактирования и способ доставки. Доступность механизма отличается от доказательства чтения; хеш источника не доказывает, что весь текст попал в контекст. Обязательное условие проверяется по действию и артефакту, а не флагом «агент прочитал».

Заметка в journal.md несёт источник, условие применимости, коммит, на котором проверена, и статус: наблюдение, гипотеза или опровергнуто; опровергнутые заметки в пакет передачи не входят; после изменения кода, на который она ссылается, заметка перепроверяется, а не считается фактом (ADA RUL-09, AUT-R26). Тест передачи сохраняет пары «вызов — результат инструмента» и проверяет восстановление после компакции, а не только текстовое резюме (ADA AUT-R04).

## 11. Ручной и автоматический режим

Workflow policy selects auto or owner for each supported Gate. The Inbox shows open Owner Gates with their decision subjects. Task state follows the transition for each Gate. A cleanup Gate controls removal of an archived Workspace while the Task stays terminal. The owner approves or rejects a specific Gate using a stable decision id. Store records the decision and any resulting transition together.

The claim Gate opens after definition, dependency, prior writer custody, route, Hold and capacity checks. An approved claim repeats those checks before recording its Attempt and original start intent. When an edit replaces a proven-unsent start under `gate.claim = owner`, the Task stays claimed and keeps its Attempt, generation, Account reservation and original claim deadline. The replacement start remains planned until the Owner approves a new Gate bound to the exact edited revision. Approval from the prior revision never carries forward. Rejection leaves the retained Attempt under its original expiry and permits a later edit to supersede the Gate. A replacement Gate binds the current proposal, applicable route and prior writer custody. The subsequent claim uses the approved route and repeats its own guards. A quarantined writer keeps its existing custody and account reservation while the next generation prepares a separate Workspace. Route and fallback edits supersede the decision when they affect its basis. An unsent start with superseded authority releases its unspent Account reservation before a new admission. A sending or unknown start reconciles by its original id. See the [code map](../code-map.toml) for the Stage 7 implementation anchors.

- Use the closed list and per-kind guards in [automata.md](automata.md#условия-gate).
- Approval binds the exact Gate subject, Task revision and generation, workflow and policy revisions, and the applicable route binding. Revalidate the applicable conditions at the effect boundary. Supersede changed decision bases and keep temporarily blocked decisions visible with the next action.

- swarm task cancel — отмена задачи владельцем: остановка поколения, ветка в archive-ref, задача cancelled.
- `swarm task stop` ставит обратимую owner-паузу. `swarm task resume` снимает её или продолжает работу после сообщения исполнителя о блокировке. При отказе авторизации контроллер проверяет разрешённые резервные маршруты. Если они недоступны, Task ждёт в `held(provider)`. После подтверждённого входа или успешной пробы контроллер сам повторяет допуск или продолжает сохранённую сессию. Перед повтором Store проверяет, что прежний писатель остановлен. После окончательного отказа публикации task.resume проверяет закрытие шага и custody. При сохранённых результате, проверках и необходимом ревью Candidate получает новый ticket. Иначе Task возвращается в ready для нового исполнения. При integrating сначала устанавливается фактический исход: выполненный push остаётся выполненным, unknown не превращается в отмену. Правка задачи снимает допуски старой ревизии, но сама не снимает auth, infra или pause владельца. Для поддержанных infra-причин действует task.infra_fixed, для Gate — task.gate.decide; универсального task.unblock нет. При доказанной локальной проверке неизменённого результата `task.resume` для `blocked:secret_scan` или `task.infra_fixed` для `infra:secret_scan` записывает один CheckRun на ID запроса. Hold сохраняется до чистой квитанции с текущими ревизией, Attempt и Git-диапазоном; после неё продолжаются обычные проверки, а не публикация напрямую. Незавершённый процесс не перепускается автоматически. Analyst, cloud import и publication Gate пока остаются вне этого пути ([P9g](../backlog.md#p9-точный-вход-и-восстановление)). Полный протокол — [automata.md](automata.md), wire-методы — [cli-mcp.md](cli-mcp.md).
- Supported Gates can be configured individually. The default workflow selects auto for supported Gates.
- Ожидание владельца не останавливает остальное: агенты на других задачах работают, ждёт только эта задача. Ожидание само не истекает; раз в held\_ttl владелец получает напоминание.
- Детектор и разбор работают и в ручном режиме, но их вердикты приходят в inbox как предложения.
- The existing owner workflow editor validates and commits a full revision before export. Apply current policy at the next transition and at effect admission. Invalid edits leave the prior revision active. The exported file is a readback of the accepted revision.
- Ручные действия владельца в Git (свой коммит в main, закрытая вручную ветка) видит сверка (раздел 3 [↗](daemon.md), инварианты 2–4) и отражает в Store, а не воюет с ними.

### Дочерние задачи и пробуждение

- Отмена родителя каскадом отменяет открытые дочерние; открытые Gate становятся superseded. Слот исполнения и Workspace освобождаются только после подтверждённой остановки; remote/orphan учитывается, пока провайдер держит сессию.
- Родитель, собирающий цель из дочерних, имеет kind=report и ждёт в held(children). Превращение прежней change-задачи в такого родителя при split — полная новая definition rev+1 с export_pending, а не изменение поля-проекции в обход revision. Исходный запрос, критерии и обязательные проверки сохраняются; план детей явно связывает их с child evidence/CheckRun refs, не отменяет обязательства родителя. Он не запускает пишущего executor и не коммитит заглушки вместо незавершённых детей. Когда все текущие дети done, controller собирает report с исходным запросом и результатами/merged OID детей и назначает независимый reviewer. Только приёмка этой цели закрывает родителя; неполная цель даёт конкретные дополнительные задачи через менеджера.
- Менеджер создаёт дочерние Task с parent только принятым планом. Пределы: глубина не больше 3, у родителя не больше 10 открытых дочерних, роли дочерних — из разрешённого списка родителя, область — не шире родительской. Admission правки родителя проверяет уже существующих открытых детей; несовместимое с их scope/ролями сужение отклоняется целиком с child id, без изменения их полномочий задним числом.
- Store допускает перенос нефинальной дочерней между ожидающими aggregate родителями в held(children), когда нет активных manager или pending plan и у поддерева нет действующих Attempts, незавершённых CheckRun/IntegrationStep или unknown effects. Store проверяет expected_rev ребёнка и обоих родителей, циклы, глубину, scope и роли. Одна транзакция меняет membership и ревизии, снимает plan_ready у обоих родителей и сохраняет исходную атрибуцию расхода.
- Пробуждение. Child done/cancelled — Event controller родителя. Отменённый ребёнок оставляет held(children) и уведомляет владельца/менеджера; не вызывает dep_resolved и не возобновляет executor родителя. План или список дочерних меняет назначенный manager через task.plan с expected_rev/rev; отменённый ребёнок снимает plan_ready, controller назначает менеджера заново, история не удаляется. The manager's brief binds each current child to its planned revision and includes the retained terminal Event when available. Обычный reply_to будит совместимый действующий Attempt только если его Task допускает продолжение и нет owner stop or an applicable Hold.
- Фоновые процессы агента: процесс, запущенный нативными средствами харнесса, отслеживается через custody runtime; выход процесса — сообщение агенту с кодом и хвостом вывода. Агент не опрашивает сам.

## Этапы миграции (раздел 12)

Этапы миграции и критерии приёмки — в [backlog.md](../backlog.md), единственном списке этапов. Здесь этапы не дублируются.

## Приёмка

Сценарии [4, 6–7, 9–11, 14–17, 24–26](scenarios.md): ложное «готово» и повтор ревью эскалируются по таблице; неизвестный F/K не изображает прогресс; поздний reviewer не принимает кандидат; edit снимает допуски; resume и разбиение сохраняют атрибуцию расхода. Конкретные проверочные команды выбираются при открытии этапа, результаты запусков не выводятся из зелёного `swarm-dev automata`.

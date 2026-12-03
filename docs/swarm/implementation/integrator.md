# Интегратор: очередь merge, squash, push, чистка

> Целевой контракт v2.6, уточнён 01.12.2026. [Архитектура](../ARCHITECTURE.md), [автоматы](automata.md), [сценарии](scenarios.md).

**Зачем.** Один детерминированный владелец очереди публикации на репозиторий. Допуск проверяется по кандидату, а main меняется только на проверенный OID.

**Владеет.** Очередь merge как выборка Task/IntegrationStep; проверка предусловий; журнал шагов до эффекта; check runner с явно собранным окружением; запросы отдельному forge/Git-процессу; Betterleaks на коммитах агентов. В local этот процесс работает под текущим владельцем; отдельная служба/ОС-identity относится к выбранному hardened режиму. Workspace интегратор не владеет: запрашивает операции порта workspace (worktree, ветки, archive-ref, карантин).

**Вход.** Candidate {rev, gen, base, tree, commit, source} в состоянии queued; команда swarm merge (только ставит в очередь); события Store.

**Выход.** События Task для незавершённой публикации: step_merged, step_empty_squash, step_rebased, step_rejected, step_lease_lost, step_cancelled, step_unknown, step_unexpected; CheckRun; push ветки и main через forge-процесс. Cleanup обновляет только IntegrationStep и Workspace даже после terminal Task.

**Инварианты.**
- Шаг пишется в Store до эффекта, sending — до вызова remote; в одной транзакции с переходом Task.
- Доказательство merge — достижимость IntegrationStep.new_oid (фактически отправленного squash-коммита) из origin/main (merge-base --is-ancestor); трейлеры Swarm-Task/Swarm-Gen — только индекс.
- Before sending a main push, prove locally with `git merge-base --is-ancestor <old_oid> <new_oid>` that the recorded update is a fast-forward. A failed ancestry check stops the step before sending. Recheck rev, gen and owner controls, then use `--force-with-lease=refs/heads/main:<old_oid>` for the server-enforced expected-old update. Main history must never be rewritten.
- Непроверенное дерево в main не уходит; пересборка на свежий main — проверки заново.
- Unknown решается по авторитетному источнику именно этого шага: origin для push, CheckRun для checks, локальный Git для squash, forge для PR, Workspace для cleanup. Нечитаемый origin блокирует очередь публикации этого репозитория; cleanup сверяется отдельно и не меняет terminal Task.
- Один пишущий Attempt на worktree; карантин не удаляется до сверки.
- Команды проверок берутся из main и work-truth.git, а не из ветки агента.

**Зависит от.** [store.md](store.md), [automata.md](automata.md) (IntegrationStep, переходы integrating), [security.md](security.md) (режимы и секреты), [github.md](plugins/github.md) (owner credential или App), [checks.md](plugins/checks.md).

**Статус.** Журнал с чтением origin проверялся в прежнем прототипе; целевое доказательство через достижимость OID и настоящий GitHub ещё требуют прогона. Подробности — [STATUS.md](../STATUS.md).

Донор: `crates/eliot-daemon/src/git_integration.rs`, `git_actions.rs`, `publication.rs`, `scripts/process.rs`, `router/project_checks.rs`, `router/cleanup.rs`; границы извлечения — [code-map.toml](../code-map.toml).

---

## 6. Интегратор: ветки, squash, merge, чистка

### Устройство

Детерминированный актор демона, по одному на common-dir репозитория. Он резервирует Git-запись, создаёт изолированное место проверки, фиксирует базу и дерево, затем проверяет результат и публикует его. Независимые репозитории не делят блокировку. Check runner и git runner — общие ограниченные порты; отдельный сервис публикации поверх интегратора не нужен. Workspace и его удалением владеет отдельный модуль workspace.

Publish target — выбранный в Project Git remote и main ref; `origin/main` ниже означает именно его. Remote может быть локальным bare-репозиторием, поэтому этот же протокол работает без сети и GitHub. Проект без publish target допускает report/чат, но change получает `missing_publish_target` до claim. Прямое продвижение checked-out main без remote не входит в первую версию; нельзя заменить его update-ref, оставляющим индекс и рабочее дерево владельца на другом состоянии.

### Кандидат интеграции

Один замороженный кандидат связывает ревизию Task, поколение, базовый OID и итоговое дерево и коммит. Проверки, ревью и одобрение владельца относятся к кандидату, а не к ветке вообще. Правка задачи или включённый ручной gate снимают затронутые допуски. Squash сам меняет SHA, но при неизменных base/tree/rev/gen/policy не меняет предмет проверки. Пересборка на свежий main даёт новый предмет слияния и обязательные проверки на новом base/tree. Если нужен новый Verdict, это существующий путь review с новым ReviewSubject, не скрытый второй ревьюер интегратора.

Принятый Verdict переносится на пересобранный Candidate, когда проверялся тот же патч: пересборка прошла без конфликта, стабильный patch-id диффа без контекста (`git diff -U0 <base> <commit> | git patch-id --stable`) нового Candidate от нового base равен patch-id проверенного (с контекстом соседняя правка main меняет patch-id и при том же патче), rev/gen и политика ревью прежние, непустой набор обязательных проверок зелёный на новом base/tree (условие `verdict_carries` в [automata.md](automata.md)). Перенос записывается Event с обоими patch-id; Verdict остаётся привязан к исходному subject. Сдвиг main сам второго ревью не требует: совместимость с новой базой доказывают механические проверки. Изменённый патч (разрешение конфликта, правка исполнителя) либо пустой набор проверок возвращает задачу в review с новым Candidate, сохраняя место очереди на ограниченное время. При выключенном review достаточно непустого набора обязательных механических проверок и актуальных gates; если required set пуст, review всё равно обязателен. Незавершённого push во время такого review нет.

swarm merge только ставит кандидата в очередь. Перед `queue_turn` проверяются допуски существующего Candidate, текущие rev/gen, scope и запреты. Проверки ещё не построенного дерева на свежем main не являются предусловием входа: интегратор строит его в integrating. Конфликт или красный результат дают step_rejected с конкретным наблюдением и освобождают очередь. До sending push проверяются Betterleaks, обязательные checks, требуемый Verdict/Gate на фактически публикуемом основании и текущая политика.

The `merge_test` journal stores the rebuilt base, tree, commit, patch IDs and required CheckRun IDs in the transaction that queues the checks. Run them in an isolated checkout of the prepared commit. Recovery reads those CheckRuns, retains completed evidence and consults pending controls before installing a replacement Candidate. A carried Verdict keeps its original subject and receipt. The merge-test intent grants no authority to send `push_main`.

Выбор события после rebase и переход Task выполняются одной Store-транзакцией: если push ещё не начинался и текущие pending содержат cancel/edit/owner_stop, применяется step_cancelled; только иначе — step_rebased. Проверка pending до транзакции недостаточна. Завершённый локальный merge_test остаётся done, даже если Task получает step_cancelled. После sending публикации сначала устанавливается её исход, и уже он определяет продолжение. При успешном push сохраняются done и фактический `merged_oid`; pending cancel подавляет создание follow-up из pending edit. Содержимое и admission pending edit задаёт [контракт отложенной правки](automata.md#отложенная-правка-определения); здесь оно не дублируется. То же правило cancel действует для `step_empty_squash`.

Очередь последовательная, FIFO по Task.queue_ticket (seq события первой постановки). Обычный review до первого queued места не занимает. Только `step_rebased → review` сохраняет ticket и временно удерживает голову публикации данного репозитория: иначе каждый чужой merge снова менял бы base и мог бесконечно отбрасывать успешное ревью. `review_accept` возвращает queued с тем же ticket. Первый review_ttl, смерть reviewer, held/owner gate, edit, reject или cancel снимает резерв и ticket; следующее queued идёт в хвост. Это проекция Task/IntegrationStep, без отдельного планировщика или долговечной очереди. Другие репозитории и работа исполнителей не ждут.

Rev, gen, Candidate, текущая политика и действующий запрет владельца проверяются непосредственно перед отправкой. Новая база требует нового допуска и прогонов по ключу проверки. Claim ограничивает поступление работы: durable-очереди ниже лимитов и кандидатов в checking/review/queued меньше max(2, число step_merged за 60 минут). Это стартовая гипотеза; единое определение — [task-controller.md](task-controller.md).

Ключ переиспользования результата проверки — дерево, база, версия команды проверки и окружения; смена любого — новый прогон (ADA SYS-D67). Это ключ результата проверки, а не допуск: допуск кандидата (проверки, ревью, одобрение) связан с его (ревизия, gen, база, дерево) и снимается правкой задачи, даже если результат проверки переиспользуется.

Secret scans bind the exact range tip, Betterleaks name and version, and effective configuration hash.
The runner selects `.betterleaks.toml` from the frozen base, then `.gitleaks.toml` if absent, then
the installed Betterleaks v2 binary's built-in rules if both are absent. The base file must be
self-contained, UTF-8, and at most 16 KiB, and its contents must pass Betterleaks v2 parsing. A missing or
unusable scanner holds the Task and creates one owner Envelope with recovery instructions. Findings
hold the Task without retaining scanner output. A cancelled or interrupted run is reconciled from its
own CheckRun before the Task can continue. [Betterleaks v2.0.0-rc.16 configuration](https://github.com/betterleaks/betterleaks/blob/v2.0.0-rc.16/docs/config.md)

Analysis admission freezes the parked executor's committed range under the original Workspace
base. The analyst uses a separate Workspace and receives the retained stop packet. The admission
transaction checks the active analysis subject and the exact passing scan receipt together.

The publication transaction uses the passing SecretScan CheckRun for its own `old_oid..new_oid`
and corresponding tree, command, environment and rules digests. A receipt on the executor's tip
cannot authorize a different outgoing range, including one produced by rebase or squash.

An owner Envelope reports the next automatic action while a Task waits for review,
preparation or origin readback. A rebased Candidate reserves its repository's FIFO
head through the frozen workflow's `review_ttl_min`; an assigned reviewer on that
reservation can expire at the same boundary. Publication preflight and Git
observation run in the repository workers.

### Журнал шагов

Каждый шаг (merge_test, checks, squash, push ветки, push main, PR, чистка) пишется в Store до выполнения, в одной транзакции с изменением состояния интегратора: задача, ревизия, gen, шаг, remote, ref, ожидаемый старый OID, фактически отправляемый new_oid, состояние planned, sending, done, unknown, failed или cancelled. После рестарта незавершённый шаг не повторяется вслепую. Sending относится к конкретному step: подготовка не требует результатов ещё не выполненных checks/review и не разрешает публикацию. Push main получает отдельный шаг со свежим допуском; push_branch/pr следуют собственной policy и не дают права менять main. Успешная подготовка или создание PR сами по себе не завершают Task.

Классы исхода шага вместо счётчика попыток:

- Сеть, 5xx, занятый GitHub до отметки sending — повтор с backoff и jitter. После отметки sending ответа нет — это всегда unknown и чтение origin, слепого повтора нет.
- Красная проверка — один повтор от нестабильного теста, затем задача возвращается исполнителю.
- Push не fast-forward — не ошибка, а новый круг от свежего main.
- Исход неизвестен — интегратор читает origin и проверяет достижимость нового OID из целевой ветки (git merge-base --is-ancestor). Пока отправитель ещё может выполнить запрос, чтение старого head не доказывает отсутствия эффекта. Вершина ветки не годится: следующая задача могла уже продвинуть main. Достижим IntegrationStep.new_oid — push выполнен, сохранить его в Task.merged_oid и отметить done. Candidate.commit исполнителя после squash может быть недостижим; это не ошибка интеграции. Целевая ветка всё ещё на ожидаемом старом OID и исходный отправитель достоверно завершён без остающегося запроса — шаг не выполнен (failed, класс not\_sent): сначала атомарно применяются pending cancel/edit/owner_stop, и лишь если продолжение ещё разрешено, интегратор ставит новый IntegrationStep planned для того же кандидата и ожидаемого OID; the retry retains the head ticket, and a second consecutive not\_sent yields held(integration\_failed) with an owner Envelope. origin не читается — очередь стоит; через integrate\_ttl — step\_unknown и held(integration\_unknown). Иначе — задача уходит в held(integration\_unknown). Unresolved publication produces an owner Envelope. Трейлеры Swarm-Task и Swarm-Gen помогают найти коммит, но доказательством не считаются.
- Неожиданный исход шага публикации (исключение, непонятный ответ) — незавершённая Task уходит в held(integration\_unexpected) без повтора. Для cleanup после terminal Task неизвестный исход удерживает Workspace в archived/quarantine и сверяется отдельно.

Незавершённая Task в held(integration\_\*) выходит из активного шага; integration\_unknown продолжает ограниченную сверку источника с backoff. Held\_ttl даёт уведомление владельцу, но не запускает платного разборщика только из-за недоступной сети. Ни время, ни мнение LLM не доказывают исход push. Следующая публикация пересчитывается от фактического origin/main лишь когда remote прочитан и нет неизвестного ещё выполняющегося эффекта; иначе очередь публикации этого репозитория ждёт сверки, агенты и другие репозитории работают. Reconcile cleanup не участвует в этой блокировке: он продвигает только IntegrationStep/Workspace, сохраняя terminal Task. Разбор конкретной неожиданной ошибки может предложить исправление, но переходы reconcile остаются результатом авторитетного readback интегратора.

Причина выхода кандидата из очереди (красная проверка, конфликт, правка задачи или отмена) пишется в журнал интегратора вместе с исходом шага. GitHub merge queue устроена так же по сути: упавший PR удаляется из очереди, а стоящие за ним перестраиваются без него (исследование 2026-12-01-r3, https://docs.github.com/en/enterprise-server@3.19/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue). Бисекции там не описано; наша очередь последовательная, поэтому разбиение пакета, как в Mergify (https://docs.mergify.com/merge-queue/batches.md), не нужно.

В прототипе (локальный bare-репозиторий, без сетевых сбоев) слепой повтор не завершил 29 из 100 merge: после падения сразу за push повтор давал пустой squash, запись застревала и блокировала очередь. Это потерянные merge и заблокированная очередь, а не потеря данных Git; дублей не было, потому что squash того же содержимого пуст, а у GitHub merge API или деплоя такой защиты нет. Журнал плюс чтение origin: 0 потерь и 0 дублей.

Если красный сам main, интегратор ставит задачу на починку main с наивысшим приоритетом; ждут только merge, агенты работают.

### Один писатель на worktree

Каждый пишущий агент получает свой worktree и ветку swarm/<task>-g<gen>; дочерние исполнители также получают своё место. Reviewer/analyst не становятся вторым писателем executor Workspace. Область записи проверяется на каждом коммите через git diff --name-only и ещё раз при merge. Кандидат несёт типы изменений (`git diff --raw -M`: symlink, бинарный файл, переименование, смена mode, добавление, удаление); symlink с целью вне репозитория и любое изменение вне области отклоняются до проверок (ADA CHK-171). Защищённые пути (CI, конфиги линтеров, скрипты проверок, workflow) правит только задача, которая их объявила. Команды проверок интегратор берёт из main и work-truth.git, а не из ветки агента.

### Идемпотентность внешних шагов

An unreadable origin keeps the Step open. If a probe still fails at the frozen
workflow's `integrate_ttl_min` deadline for the current phase, commit
`step_unknown` and `held(integration_unknown)`. The open Step keeps that repository
fenced. A Step that never authorized a push retains its pre-send phase. Once
origin is readable, apply any pending control or return the Candidate to the FIFO
tail for new preparation. An authorized push continues readback for its exact
outgoing OID with pending controls intact.

- push ветки: --force-with-lease=<ветка>:<ожидаемый SHA>; перед повтором ls-remote.
- push main: только fast-forward на проверенный OID; после потери ответа — проверка достижимости.
- PR: операция и frozen snapshot кандидата записываются до вызова; marker операции входит в тело PR. После потерянного ответа адаптер подтверждает точный repository, head/base refs, marker и snapshot, затем сохраняет native PR identity. PR с тем же head, но другим marker/snapshot, не считается результатом операции: его обновление — отдельный явно записанный шаг; второй PR вслепую не создаётся.
- merge: доказательство — достижимость new_oid записанного шага из origin/main.
- deploy: только через плагин с ключом (задача, OID); плагин сначала читает версию на цели; компенсация — предыдущая версия.
- API без ключа идемпотентности: маркер в теле объекта, поиск по маркеру перед повтором (предложение, поведение поиска GitHub под нагрузкой не проверено).

Отсутствие результата в поиске при eventual consistency и истечение времени не доказывают неуспех. Повтор разрешён по проверенной идемпотентности API либо после авторитетной сверки и завершения исходного отправителя; неизвестный ещё исполняющийся запрос не повторяется. Для Git повтор того же OID с тем же условием ref имеет отдельно описанную идемпотентность; она не переносится на PR/deploy. Deploy, когда появится: после выпуска функциональные проверки, ошибки и целостность данных сравниваются с базовой линией; при дефекте — откат и передача трассы и диффа в разбор (ADA AUT-R27).

### Публикация: переписать вход, сохранить эффекты

Вход публикации — task/rev/gen, Candidate, IntegrationStep.new_oid, endpoint/ref, ожидаемый old_oid и действующее одобрение. Публикация не собирает грязный worktree заново. Endpoint и регистрация репозитория заморожены на шаг; изменение конфигурации требует повторной проверки. Поиск PR, условный push и чтение origin принадлежат тому же журналу шагов.

Squash: принятый кандидат пересобирается на свежий main, проверки идут ещё раз, затем squash с сообщением из заголовка task.md и трейлерами, push через forge-push. Конфликт возвращает исполнителю наблюдение и актуальную базу. До отправки new_oid фиксируется в журнале; непроверенное дерево не отправляется.

### Если агент обошёл правила

- Закоммитил в main локально: интегратор приостанавливает операции с этим checkout, сохраняет неизвестные коммиты отдельным ref и сверяет происхождение; чужая незакоммиченная работа не сбрасывается.
- Сделал внешний push: сверка видит неотправленный интегратором SHA, сохраняет наблюдение и проверяет фактический main. Local не обещает запрет такого действия процессу владельца; подтверждённый ruleset в hardened обеспечивает отдельно описанные ограничения. Неизвестные коммиты не удаляются автоматически.
- Поменял чужие файлы или ослабил проверки: отказ на ближайшем коммите или при merge.
- Поправил .swarm/task.md: ни на что не влияет.
- Вызвал swarm merge до проверок: кандидат не пройдёт предусловия.
- Прислал сигнал от чужого имени: полномочия берутся из аутентифицированного соединения, а не из SWARM\_TASK.

### Чистка

Cleanup — операция над принадлежащим Task Workspace после того, как Task стал terminal (done или cancelled). Gate cleanup разрешает переход Workspace `archived → removed`; отказ Gate оставляет Workspace archived, а неизвестный исход — в archived/quarantine, не переоткрывая Task. Перед удалением workspace-модуль проверяет свою Workspace.id, отсутствие живого/неподтверждённого writer, принадлежность пути и сохранность нужного archive-ref; затем удаляет только свою ветку/worktree и выполняет prune. Не смёрженную работу сначала сохраняют в `refs/swarm/archive/<task>-g<n>`. Потерянный ответ сверяется по состоянию именно этой Workspace и её refs; если readback не решает исход, Workspace остаётся сохранённой и удаление не повторяется вслепую. Reconcile cleanup продолжает IntegrationStep/Workspace независимо от Task, который остаётся done/cancelled. Quarantine sweeper не трогает до сверки. Периодический backup ветки проходит Betterleaks и тот же forge-push. Перенос прежних archive-ref выполняется при открытии этапа без удаления единственной копии работы.

## Контракт: журнал интегратора (раздел 14)

### Журнал интегратора

```toml
task = "T-42"
rev = 5
gen = 3
step = "push_main"     # merge_test | checks | squash | push_branch | push_main | pr | cleanup
workspace = ""         # Workspace.id для cleanup
pr_action = ""         # create | update для step = pr
operation_marker = ""  # PR: stable IntegrationStep identity + frozen candidate snapshot digest
remote = "origin"
ref = "refs/heads/main"
expected_old_oid = "c3d4..."
new_oid = "a1b2..."
candidate = { base = "c3d4...", tree = "e5f6...", commit = "a1b2..." }
state = "planned"      # planned | sending | done | failed | unknown | cancelled
outcome = ""           # ok | rebase_passed | empty_squash | conflict | red | lease_lost | auth | network | not_sent | remote_unreadable | unexpected
attempt = 1
```

squash строит коммит из candidate.tree поверх origin/main только если candidate.base = origin/main. Если main сдвинулся, merge_test считает merge-tree кандидата и нового main: конфликт — outcome conflict; новое дерево проходит проверки и требуемый review по правилам выше. For main, the integrator requires the local fast-forward proof and the explicit expected-old lease above. A changed main at push admission or a confirmed stale lease yields `lease_lost` and returns the candidate to the tail of the queue.

Пустой squash не является зависанием или доказательством успеха сам по себе. Если итоговое проверенное дерево уже совпадает с прочитанным origin/main, актуальны ревизия и допуски, шаг фиксирует empty_squash и существующий head как new_oid/merged_oid; push не нужен. Если условия не доказаны, результат остаётся отказом/unknown. Это не фиктивный Candidate.commit и не принятие слов агента.

В local достаточно настроенного доступа владельца к remote; отсутствие App/ruleset не блокирует цикл. Интегратор всё равно делает только проверенный fast-forward и не передаёт token в check runner. Hardened может требовать App и проверенный ruleset; конкретные условия bypass и неприменяемые к bypass actor ограничения описаны в [github.md](plugins/github.md), без обещания «запрещено всем» при реально разрешённом обходе.

## Автоматы и границы эффекта

Переходы IntegrationStep, queued/integrating, pending edit/cancel/budget/owner_stop и Gate определены только в [automata.md](automata.md). Последняя транзакция перед публикацией проверяет текущую политику, основание Gate и запреты и записывает sending шага push с разрешённым OID. Sending шага подготовки этого разрешения не даёт. Это граница допуска эффекта; команда владельца после неё записывается как pending и ждёт установления исхода. Не обещается атомарность SQLite и удалённого Git. Подтверждённый push не откатывается из-за запоздалой отмены/паузы; unknown сохраняет pending и продолжает только сверку.

В таблице исходов выше чтение origin относится к push_branch/push_main. Для других шагов источник свой: CheckRun у check runner, созданный OID в локальном Git для squash, точный PR receipt у forge, состояние пути и refs у Workspace. Достижимость коммита не доказывает создание PR или завершение cleanup. Unknown cleanup оставляет terminal Task неизменным; только IntegrationStep и Workspace сверяются и продвигаются к `removed` после доказанного исхода. Для unknown не-main шага, который ещё удерживает незавершённый Task, подтверждённый done/failed порождает reconcile_step: pending сохраняются и применяются в той же транзакции до нового send, затем продолжается обычный pipeline. Само создание PR или завершение CheckRun не закрывает Task. Неизвестный необратимый шаг без авторитетного чтения не повторяется: незавершённая публикация сохраняет Task held, а cleanup — только неизвестный Step и сохранённый Workspace. Мнение analyst не заменяет receipt.

## Приёмка

Сценарии [3, 7–8, 13–17, 19, 26](scenarios.md): потеря ответа push распознаётся по **new_oid шага**, включая squash с отличным Candidate.commit; следующий merge не делает доказательство недействительным. После смены base/tree проверки повторяются; edit снимает допуск; cancel и edit до sending не дают push. Unknown другого вида шага не объявляется успешным только по origin/main. Remote недоступен — очередь данного репозитория ждёт, остальные задачи сохраняются. Этапы 4–5 используют локальный bare remote и настоящий forge соответственно.

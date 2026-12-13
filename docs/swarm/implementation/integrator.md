# Интегратор: очередь merge, squash, push, чистка

> Целевой контракт v2.6, уточнён 01.12.2026. [Архитектура](../ARCHITECTURE.md), [автоматы](automata.md), [сценарии](scenarios.md).

**Зачем.** Один детерминированный владелец очереди публикации на репозиторий. Допуск проверяется по кандидату, а main меняется только на проверенный OID.

**Владеет.** Очередь merge как выборка Task/IntegrationStep; проверка предусловий; журнал шагов до эффекта; check runner с явно собранным окружением; запросы отдельному forge/Git-процессу; Betterleaks на коммитах агентов. В local этот процесс работает под текущим владельцем; отдельная служба/ОС-identity относится к выбранному hardened режиму. Workspace интегратор не владеет: запрашивает операции порта workspace (worktree, ветки, archive-ref, карантин).

**Input.** A queued Task with its admitted Candidate {rev, gen, base, tree, commit, source} and committed Store facts. The controller queues a checked change after the applicable review decision.

**Выход.** События Task для незавершённой публикации: step_merged, step_empty_squash, step_rebased, step_rejected, step_lease_lost, step_cancelled, step_unknown, step_unexpected; CheckRun; push ветки и main через forge-процесс. Cleanup обновляет только IntegrationStep и Workspace даже после terminal Task.

**Инварианты.**
- Шаг пишется в Store до эффекта, sending — до вызова remote; в одной транзакции с переходом Task.
- Доказательство merge — достижимость IntegrationStep.new_oid (фактически отправленного squash-коммита) из origin/main (merge-base --is-ancestor); трейлеры Swarm-Task/Swarm-Gen — только индекс.
- Write the public action on the first line of an explicit Goal. Its first sentence supplies the subject if safe and within 72 characters. Otherwise use the checked paths, then the file count for long paths, credentials or control characters, and generic wording for an empty diff. Never truncate the subject.
- At squash, Store revalidates admission and reads the matching definition, required checks and accepted executor submission. Rebuilds preserve `tasks.done_seq` and the Task, revision, generation and Attempt fence. Retention protects that event while the change awaits publication. The body includes the file count and check summary even if older retention already removed the submission.
- Redact the full executor result and screen its lines, the Goal sentence and check names for local identity, credentials and private forms. Preserve public result paragraphs. Count rejected checks in aggregate. Keep private launch prompts and source requests out of public prose. Only issue numbers may be extracted from the request, criteria and constraints.
- At squash, render issue mentions as plain references. Only an explicit `Closes #N` or `Fixes #N` directive at the start of a line or clause in the admitted Goal or criteria authorizes one closing line for that exact issue. Quoted examples, source requests, constraints, executor prose, check names and paths cannot authorize closure.
- Betterleaks v2 scans the exact outgoing commit patch and frozen title/description under the same frozen executable, rules, and scan configuration. The title and description are supplied on scanner stdin. The clean receipt is bound to the outgoing OID and is required before publication. Rebuilds and retries scan their own exact outgoing OID and text.
- PR create and update use the frozen text of the outgoing squash. A one-Task train keeps that title and description verbatim. For a longer train, the formatter uses a short train title and each squash title and description in FIFO order, including the prepared checks and issue directives. Forge journals the scanned text with the operation marker and Candidate digest before sending. Verify that same-marker readback accepts the exact title and body and rejects an edited body.
- Before sending a main push, prove locally with `git merge-base --is-ancestor <old_oid> <new_oid>` that the recorded update is a fast-forward. A failed ancestry check stops the step before sending. Recheck rev, gen and owner controls, then use `--force-with-lease=refs/heads/main:<old_oid>` for the server-enforced expected-old update. Main history must never be rewritten.
- Непроверенное дерево в main не уходит; пересборка на свежий main — проверки заново.
- Источник сверки зависит от шага. Для push и удаления удалённой ветки это origin, для checks — CheckRun, для squash — локальный Git, для PR — forge, для локальной чистки — Workspace. Неизвестный исход публикации блокирует очередь этого репозитория. Чистка сверяется отдельно и не меняет terminal Task.
- Один пишущий Attempt на worktree; карантин не удаляется до сверки.
- Команды проверок берутся из main и work-truth.git, а не из ветки агента.

**Зависит от.** [store.md](store.md), [automata.md](automata.md) (IntegrationStep, переходы integrating), [security.md](security.md) (режимы и секреты), [github.md](plugins/github.md) (owner credential или App), [checks.md](plugins/checks.md).

**Issue closure verification (#2303, 2026-12-13).** In a temporary Git repository, the integrator’s prepared squash message and the PR body built from the same commit agreed on every closing target.

| Input | Closing targets at `f2f24e5a1` | Closing targets at `e4620fea7` | Text observed on both surfaces at `e4620fea7` |
| --- | --- | --- | --- |
| Criterion `C1: Closes #7` | None | #7 | `Closes #7` once |
| Goal `Related issue #8` | #8 | None | `Related issue #8` |
| Executor result `Closes #9` | #9 | None | `Refs #9` |
| Task #2303 goal and criteria | #8, #2303 | #2303 | `Closes #2303` once, plain references to #7, #8 and #9 |

Rereading each OID after changing the in-memory goal returned identical commit bytes. The run made no GitHub mutations.

**Статус.** Журнал с чтением origin проверялся в прежнем прототипе; целевое доказательство через достижимость OID и настоящий GitHub ещё требуют прогона. Подробности — [STATUS.md](../STATUS.md).

**Донор:** Перепроверка Gate и допуска — `crates/eliot-store/src/task_integration/merge_gate.rs:35`, `crates/eliot-store/src/task_integration.rs:305`, `crates/eliot-store/src/task_integration/holds.rs:111`, `crates/eliot-store/src/task_integration/queue.rs:757`. CI — `crates/eliot-store/src/check_runs.rs:1717,2740,2829,2998`, `crates/eliot-store/src/task_integration/train.rs:172`. FIFO wake — `crates/eliot-daemon/src/router/task_publication.rs:85`. Publication — `crates/eliot-store/src/task_integration/queue.rs:30,344`, `crates/eliot-store/src/task_integration.rs:663`, `crates/eliot-store/src/task_integration/forge.rs:4,46,406,515,529`, `crates/eliot-store/src/task_integration/holds.rs:19,102,271`, `crates/eliot-store/src/task_attempts/owner_control.rs:214`. FIFO — `crates/eliot-daemon/src/router/task_publication/prepare.rs:4`, `crates/eliot-store/src/task_integration/forge.rs:55`. Scheduler handoff after a committed check and fair FIFO admission: `crates/eliot-daemon/src/router/task_publication/prepare.rs:371` and `crates/eliot-daemon/src/router/task_publication.rs:290`. Queue entry and check evidence: `crates/eliot-store/src/check_runs.rs:342,756` and `crates/eliot-store/src/task_integration.rs:729`. [Submission settlement](../../../crates/eliot-store/src/tasks.rs#L5412) freezes the accepted sequence. [Squash input](../../../crates/eliot-store/src/task_integration.rs#L2812) reads its executor text. A temporary SQLite and local Git run verified the submission fence and identical prepared text after reopening the transport. Current auto admission and effect boundary: `crates/eliot-store/src/task_integration.rs:474,755`. Target freeze and expected-old sender: `crates/eliot-daemon/src/git_actions/task_publication.rs:22,482`. Local versus network recovery and settlement: `crates/eliot-daemon/src/router/task_publication.rs:675` and `crates/eliot-store/src/task_integration.rs:549`. Terminal Workspace cleanup custody: `crates/eliot-daemon/src/router/cleanup.rs:3482,3692,3727`. Stage 7 cleanup decision, sending and readback: `crates/eliot-store/src/task_integration.rs:2241,2307,2399,2562` and `crates/eliot-daemon/src/workspaces/task/cleanup.rs:428`. Current owner-mode wait at `crates/eliot-store/src/task_integration.rs:1691` and push admission at `crates/eliot-store/src/task_integration.rs:696`. Legacy rule submission, admission and dispatch remain at `crates/eliot-daemon/src/router.rs:3072` and `crates/eliot-store/src/dispatch/targetless.rs:111`. Task squash text and privacy filtering: [publication_text](../../../crates/eliot-daemon/src/git_actions/task_publication.rs#L114), [squash](../../../crates/eliot-daemon/src/git_actions/task_publication.rs#L779), and [integration_squash_text_inputs](../../../crates/eliot-store/src/task_integration.rs#L1260). PR text budget, formatter, plan and sender: [FIFO prefix](../../../crates/eliot-daemon/src/router/task_publication/prepare.rs#L22), [PR plan](../../../crates/eliot-daemon/src/router/task_publication/forge.rs#L612), [frozen_publication_text](../../../crates/eliot-daemon/src/git_actions/task_publication/stack.rs#L88) and [send_task_pr](../../../crates/eliot-daemon/src/git_actions/task_publication/forge.rs#L443). Publication text scan and stdin: [scan_integration_range](../../../crates/eliot-daemon/src/router/task_publication.rs#L1016) and [with_publication_text](../../../crates/eliot-daemon/src/git_integration/secret_scan.rs#L125). Task forge qualification, retained PR and CI readback, and hardened transport are owned by `crates/eliot-daemon/src/git_actions/task_publication.rs` and its hardened transport module. The Task forge and hardened callers share helpers at `crates/eliot-daemon/src/router/task_publication.rs:897` and `crates/eliot-daemon/src/git_actions/task_publication/hardened.rs:293`. See [code-map.toml](../code-map.toml) for the cutover. Remote branch cleanup [planning](../../../crates/eliot-store/src/task_integration.rs#L3440) and [readback](../../../crates/eliot-daemon/src/workspaces/task/cleanup.rs#L111).
Бюджет пакета — `crates/eliot-core/src/limits.rs:19-21`, отбор и фиксация состава — `crates/eliot-store/src/task_integration/train.rs:253,63`, продолжение FIFO — `crates/eliot-daemon/src/router/task_publication.rs:98,185`.
---

## 6. Интегратор: ветки, squash, merge, чистка

### Устройство

Детерминированный актор демона, по одному на common-dir репозитория. Он резервирует Git-запись, создаёт изолированное место проверки, фиксирует базу и дерево, затем проверяет результат и публикует его. Независимые репозитории не делят блокировку. Check runner и git runner — общие ограниченные порты; отдельный сервис публикации поверх интегратора не нужен. Workspace и его удалением владеет отдельный модуль workspace.

Готовая следующая фаза продолжается после COMMIT и освобождения worker без обязательного polling delay. Сигнал сообщает о возможности работы; допуск и очередь читаются из Store. Продвижение без Event тоже будит продолжение. Сигналы объединяются, один common-dir имеет не больше одного worker; ожидание origin, CI, Gate или другого blocker сохраняет свой срок и не повторяется немедленно без изменения. Периодическая сверка нужна для внешних изменений и пропущенного сигнала. Первый срез P7d уже продолжает подтверждённый squash и push в том же worker без нового тика; следующий шаг проходит прежние проверки допуска. Подтверждённое ревью текущего CodeCandidate может адресно запустить уже готовый head того же репозитория. Успешная завершающая initial-проверка тоже может запустить worker, только если именно она поставила точный результат в очередь. Локальный Owner Resume может запустить тот же worker после подтверждения записи в журнале, только если это возобновление заново поставило результат в очередь. Делегированное возобновление остаётся на периодической сверке. Допуск сверяет тот же ticket. Подтверждённый Forge branch или PR с закрытой custody передаёт следующую запланированную фазу из той же транзакции, в том же worker. Для PR GitHub CLI использует существующий sender lease. Его версия фиксируется в исходном admission при arm. Совпавший remote readback, отсутствие новой Job или снятый старый marker не доказывают выход исторического sender без этой привязки. При неизвестной custody или повторном запуске используется прежний срок. После закрытия sender и подтверждённой main-публикации либо доказанного no-op на исходном base планировщик сразу перечитывает следующую голову FIFO при допуске. Старый ticket или незакрытая запись не позволяют новый допуск. Подтверждённый Owner merge approval для точного `PushPlanned` запускает worker только без external CI и hardened transport. Занятый worker того же репозитория удерживает один сигнал и перечитывает решение после завершения. Быстрый путь читает существующий проверенный Git view и переиспользует точный clean scan, сверив ключ с текущим диапазоном, правилами и текстом. Никакие CI/scan-записи, repair view или retry до допуска не нужны; изменившееся либо другое решение не разрешает отправку. При ошибке предварительной проверки или смене очереди остаётся периодическая сверка.

После успешной записи CheckRun worker освобождает слот, если на том же замороженном Step готова следующая проверка. Новый worker перечитывает этот Step. После пересборки планировщик заново сверяет Step и исходный ticket. Если за это время принят более ранний review, первым проходит готовый Candidate с меньшим ticket. У каждого репозитория свой слот. Готовые репозитории и все наступившие сроки сверки выбираются за один проход. Проверка по коду — проследить три успешные проверки одного кандидата и два перехода между тремя раздельными пакетами FIFO без нового Event и тика таймера. Задержка не измерялась.

Shared Cargo target ускоряет проверку, его size/prune не является доказательством результата. До запуска остаются проверка корня, исключительный cache lock, отсутствие незавершённого writer и volume reserve. Незаконченный advisory обход кэша не означает отказ команды, которая ещё не запускалась; завершённый результат не ждёт такого обхода. Очистка check scratch и доказательство выхода процесса обязательны. Явный `maintenance.run` обслуживает превышающие лимит кэши проверок на Linux и Windows под тем же cache lock. При неизвестном состоянии процесса или незавершённой квитанции кэш остаётся на месте. На Linux обход и удаление идут относительно открытых каталогов: алиас корня, переход на другой mount и защищённые записи не удаляются. Если ядро не может подтвердить границу обхода, уборка пропускается. Бюджет проверяется между операциями и не прерывает уже начатый системный вызов. Внешние процессы с тем же UID не должны переименовывать владеемые Swarm каталоги во время уборки.

Publish target — выбранный в Project Git remote и main ref; `origin/main` ниже означает именно его. Remote может быть локальным bare-репозиторием, поэтому этот же протокол работает без сети и GitHub. Проект без publish target допускает report/чат, но change получает `missing_publish_target` до claim. Прямое продвижение checked-out main без remote не входит в первую версию; нельзя заменить его update-ref, оставляющим индекс и рабочее дерево владельца на другом состоянии.

### Кандидат интеграции

Один замороженный кандидат связывает ревизию Task, поколение, базовый OID и итоговое дерево и коммит. Проверки, ревью и одобрение владельца относятся к кандидату, а не к ветке вообще. Правка задачи или включённый ручной gate снимают затронутые допуски. Squash сам меняет SHA, но при неизменных base/tree/rev/gen/policy не меняет предмет проверки. Пересборка на свежий main даёт новый предмет слияния и обязательные проверки на новом base/tree. Если нужен новый Verdict, это существующий путь review с новым ReviewSubject, не скрытый второй ревьюер интегратора.

Принятый Verdict переносится на пересобранный Candidate, когда проверялся тот же патч: пересборка прошла без конфликта, стабильный patch-id диффа без контекста (`git diff -U0 <base> <commit> | git patch-id --stable`) нового Candidate от нового base равен patch-id проверенного (с контекстом соседняя правка main меняет patch-id и при том же патче), rev/gen и политика ревью прежние, непустой набор обязательных проверок зелёный на новом base/tree (условие `verdict_carries` в [automata.md](automata.md)). Перенос записывается Event с обоими patch-id; Verdict остаётся привязан к исходному subject. Сдвиг main сам второго ревью не требует: совместимость с новой базой доказывают механические проверки. Изменённый патч (разрешение конфликта, правка исполнителя) либо пустой набор проверок возвращает задачу в review с новым Candidate, сохраняя место очереди на ограниченное время. При выключенном review достаточно непустого набора обязательных механических проверок и актуальных gates; если required set пуст, review всё равно обязателен. Незавершённого push во время такого review нет.

При автоматическом merge каждый worker готовит один пакет из головы FIFO. В режиме PR подготовка оставляет следующую задачу в очереди, если её текст не помещается в бюджет описания. Участники должны иметь один зарегистрированный target и одинаковые обязательные команды. В префикс входят только готовые queued. Review сохраняет приоритет после принятия и пропускается до него. Owner Gate сохраняет индивидуальный допуск. Интегратор применяет каждый патч к предыдущему squash, сверяет scope относительно этого родителя и переносимость Verdict. При конфликте или необходимости повторного review публикуется проверенный префикс, затем обычный путь головы обрабатывает препятствие на свежем main.

Готовая часть FIFO проходит последовательными пакетами. На каждый пакет действуют оба предела писателя этапа 9 по числу участников и байтам. Интегратор читает согласованный снимок без захвата писателя, учитывает сериализованные Candidate и квитанции, резервирует место для squash и останавливается перед первым участником сверх бюджета. Если не помещается сама голова, она проходит обычным одиночным путём. После подтверждённой публикации интегратор сразу перечитывает следующую голову без ожидания наполнения пакета.

Для пакета из N задач строятся N отдельных коммитов. Один набор CheckRun проверяет base..tip. Перед отправкой проверяются все исходные допуски и точный диапазон с текстами коммитов. При настроенном PR обновляется ветка головы, один PR и одна серия наблюдений CI относятся к tip. Единственный sender продвигает main fast-forward с проверкой ожидаемого старого OID. Допуск пакета и запись исхода после readback атомарны каждый для всего выбранного состава. При неизвестном исходе сохраняется исходный состав до сверки, включая шаги прежней версии. Поведение при красном результате и восстановлении описано в [автомате](automata.md#переходы-integrationstep). Проверка — проследить 100 совместимых кандидатов при достаточном бюджете байтов через 12 пакетов по 8 и последний из 4, сверить OID каждого после потери ответа и изоляцию красной половины после рестарта.

When `merge-tree` exits with a confirmed conflict, record `conflict` and the fetched main OID in the failed `merge_test` step. Pending controls take precedence. Otherwise clear the Candidate and queue ticket and return the Task to ready even if its executor can resume. The ordinary bounded claim advances the generation. After prior writer custody is settled, Workspace preparation pins the observed main OID locally and creates a generation branch. Keep the old branch intact, including an explicitly bound source branch. The handoff identifies the conflict, source branch and exact Candidate range to port. A later replacement keeps work already ported on the new base.

After a rebuild, follow the successful merge-test steps back to the executor's original base and tip. Each step must match the same Attempt and the rebuilt range it produced. Keep the rejected Candidate for result checks. For a cloud predecessor, use the terminal provider branch whose pinned OID matches the original tip.

Before dispatch, verify the tip in the next executor's repository. If verification fails, persist the reason on the pending dispatch and notify the owner. In an isolated Git run (2026-12-13), the local pin still resolved after the provider branch moved, and fetching the local generation branch from origin failed.

For example, Task `T` starts locally in generation 1. Generation 2 submits `A..B`. Two successful rebuilds produce `C..D` and `E..F` before a conflict against main `M`. Both rebuilds preserve the generation 2 Attempt. Generation 3 starts on `M` and follows the two recorded inputs back to `A..B`.

- If generation 2 ran on Copilot, its terminal receipt identifies `copilot/resolve-order` at `B`. A cloud retry must fetch that branch at `B` from the registered repository. A local retry verifies `refs/swarm/cloud/T-g2` at `B`. An absent receipt blocks the port even if `swarm/T-g2` exists locally.
- If generation 2 ran locally, its source is the bound branch or `swarm/T-g2`. A local retry verifies that branch at `B`. If the branch exists only locally, a Copilot retry stays pending with the missing remote ref in the owner notification.

A failed required rebuild check after retry records `red`. Resume the verified parked executor on its existing branch with the check finding in the same transaction. Without an eligible session, return to ready. Missing evidence remains a separate recovery case. Legacy `rejected` steps retain the verified Workspace tip or, if retired, the rejected Candidate seed. For integration rework, an unchanged Candidate, missing required main ancestor or empty change enters the existing false-done path. Frozen checks retain their base. Corrected results go through fresh checks, review and publication admission. An applied `restart_clean` verdict supersedes earlier rework instructions.

In the 2026-12-13 temporary Git and SQLite run, two branches changed one line. The replacement ported the rejected commit onto the first publication and pushed a direct descendant to a local bare remote. The red-check continuation retained the original session after Store reopen. The runtime was inert.

The `merge_test` journal stores the rebuilt base, tree, commit, patch IDs and required CheckRun IDs in the transaction that queues the checks. Run them in an isolated checkout of the prepared commit. Recovery reads those CheckRuns, retains completed evidence and consults pending controls before installing a replacement Candidate. If a check stopped without a complete result, requeue it after its writer and scratch resources are settled. The replacement CheckRun uses the same frozen rebuild under the original Step ID. A held Step reports missing evidence and the Owner's next action. A carried Verdict keeps its original subject and receipt. The merge-test intent grants no authority to send `push_main`.

Выбор события после rebase и переход Task выполняются одной Store-транзакцией: если push ещё не начинался и текущие pending содержат cancel/edit/owner_stop, применяется step_cancelled; только иначе — step_rebased. Проверка pending до транзакции недостаточна. Завершённый локальный merge_test остаётся done, даже если Task получает step_cancelled. После sending публикации сначала устанавливается её исход, и уже он определяет продолжение. При успешном push сохраняются done и фактический `merged_oid`; pending cancel подавляет создание follow-up из pending edit. Содержимое и admission pending edit задаёт [контракт отложенной правки](automata.md#отложенная-правка-определения); здесь оно не дублируется. То же правило cancel действует для `step_empty_squash`.

FIFO упорядочивает готовые queued по Task.queue_ticket. Review сохраняет ticket до первого review_ttl, но пропускается при выборе головы и пакета. Уход в held, edit, reject, cancel или истечение резерва снимает ticket. После освобождения слота worker сразу перечитывает голову, в том числе после устаревшего сигнала или ошибки. Если Store подтвердил ожидание remote у той же головы, следующая попытка остаётся на штатной сверке. Периодическая выборка охватывает все репозитории и все наступившие сроки сверки origin.

Локальные CheckRun, Verdict, требования external CI и срок CI берутся из замороженной ревизии Candidate, включая пересборку. Пакет допускает разные ревизии только при совпадении обязательных команд, требований CI проекта и срока CI. Интегратор повторно проверяет это перед отправкой. Если состав или требования участников несовместимы, он заново собирает готовый префикс. Target, права публикации и merge Gate проверяются по действующим настройкам.

Для owner merge запись push_main остаётся planned с outcome=gate_wait. Она хранит точный предмет решения вне уникального слота репозитория. Одобрение возвращает шаг в свободный слот. За один проход интегратор обрабатывает все ожидающие отмены, правки, паузы и изменения workflow, policy или регистрации, даже если слот занят. Каждая транзакция повторно проверяет основание, применяет pending или закрывает устаревший шаг и выдаёт Task новый билет для пересборки. Перед sending интегратор заново проверяет основание и origin. CI при повторном чтении привязан к тем же repository, native run и producer. Новые локальные ID чтения входят в sending receipt. Отказ владельца возвращает результат исполнителю.

Проверка по коду от 13.12.2026. Проследить смену workflow для двух Gate одного репозитория при занятом слоте, разделение пакета по общему красному OID и отказ в билете при утрате результата.

### Область ожидания публикации

Для причин с общим префиксом `integration_` таблица приводит суффиксы. «Репозиторий» означает очередь публикации одного common-dir. Ожидание одной Task освобождает её ticket и слот. После `task.publication_blocked` новая ревизия workflow или регистрации автоматически возвращает Task в хвост при закрытой custody. В той же транзакции Store проверяет последнее событие отказа по seq, rev, gen и причине, а также исходный результат, точные квитанции проверок и требуемое ревью. Изменение времени записи Task не снимает этот допуск. Без доказательств Task остаётся held без билета. `task.resume` повторяет проверку и при утрате доказательств возвращает работу исполнителю через ready.

| Причина | До изменения → теперь | Как продолжается работа |
|---|---|---|
| `workflow_changed`, `requalification_required` | Репозиторий → без ожидания правки workflow | Локальные квитанции проверяются на замороженной ревизии. Изменение состава пакета вызывает новую сборку. |
| `preflight`, `target_configuration` | Репозиторий или только запись в журнале → Task | Исправить вход, регистрацию или отсутствующий main, повторить допуск. |
| `hardened_target`, `hardened_forge_steps`, `hardened_credential`, `hardened_scope`, `hardened_os`, `hardened_network`, `hardened_merge`, `hardened_visibility`, `hardened_bypass`, `hardened_policy` | Репозиторий → Task | Исправить конкретное требование хоста, доступа или политики из Owner Envelope. |
| `ci_configuration`, `ci_hardened` | Репозиторий → Task | Настроить GitHub и публикацию ветки или выбрать совместимый маршрут. Store проверяет политику до и после запроса CI. |
| `forge_conflict` до отправки | Репозиторий → Task | Восстановить привязку PR к своей ветке. В пакете закрывается шаг головы, остальные сохраняют билеты. |
| `ci_failed`, `ci_missing`, `ci_producer` | Отказ или ожидание репозитория → результат конкретного OID | Подтверждённый провал одиночного кандидата немедленно даёт `step_rejected`. Отсутствие записи или ожидаемого производителя требует повторного чтения до срока и только тогда даёт отказ с причиной. Для пакета сначала `train_split`. |
| `ci_deadline` | Репозиторий → Task | Закрыть незавершённые CheckRun. Разделить пакет или показать владельцу действие для перезапуска CI по OID. |
| `ci_pending`, `ci_unreadable` | Репозиторий → репозиторий до срока | Читать CI до вердикта или срока. Нечитаемый результат имеет приоритет над отсутствующим. На сроке действует `ci_deadline`. |
| `owner_gate` (`gate:merge`), review с ticket | Репозиторий → Task | Решение или смена основания Gate, принятие review либо истечение резерва. |
| `unexpected`, `failed`, `forge_failed` | Task → Task | Прерванную проверку восстановить по квитанции. После исчерпания попыток forge записать `forge_failed` для Task и Owner Envelope. Повторный допуск после изменения входа или через `task.resume`. Остальные закрытые отказы допускают возобновление после исправления или отмену. |
| `origin_unreadable`, `target_access`, `sender_access` | Репозиторий → репозиторий | Восстановить доступ и перечитать записанный ref. |
| `unknown`, `readback`, `forge_readback`, `forge_unreadable` | Репозиторий → репозиторий | Сверить sender и исходную ветку, PR или main. Конфликт после возможной отправки не доказывает отсутствие эффекта. |
| `preparing`, `origin_changed` | Активная работа → активная работа | Продолжить подготовку или пересобрать на свежем основании. Cleanup отдельно удерживает только Workspace. |

Проверка по исходникам (13.12.2026). Для двух Tasks одного репозитория проверить выбор второй при ожидании решения по первой и отсутствие выбора при неизвестной отправке.

Rev, gen, Candidate, текущая политика и действующий запрет владельца проверяются непосредственно перед отправкой. Новая база требует нового допуска и прогонов по ключу проверки. Ограничение claim по числу кандидатов действует для change в пределах одного Git-репозитория; единое определение и интервал повтора — [task-controller.md](task-controller.md).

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
preparation or origin readback. A rebased Candidate retains its ticket through the frozen workflow's
`review_ttl_min`. Other eligible Candidates can publish during review. Publication preflight and Git
observation run in the repository workers.

### Журнал шагов

Каждый шаг (merge_test, checks, squash, push ветки, push main, PR, чистка) пишется в Store до выполнения, в одной транзакции с изменением состояния интегратора: задача, ревизия, gen, шаг, remote, ref, ожидаемый старый OID, фактически отправляемый new_oid, состояние planned, sending, done, unknown, failed или cancelled. После рестарта незавершённый шаг не повторяется вслепую. Sending относится к конкретному step: подготовка не требует результатов ещё не выполненных checks/review и не разрешает публикацию. Push main получает отдельный шаг со свежим допуском; push_branch/pr следуют собственной policy и не дают права менять main. Успешная подготовка или создание PR сами по себе не завершают Task.

Классы исхода шага вместо счётчика попыток:

- Сеть, 5xx, занятый GitHub до отметки sending — повтор с backoff и jitter. После отметки sending ответа нет — это всегда unknown и чтение origin, слепого повтора нет.
- Красная проверка — один повтор от нестабильного теста, затем задача возвращается исполнителю.
- Push не fast-forward — не ошибка, а новый круг от свежего main.
- For an unknown main push, read the frozen remote ref and prove the exact sent `new_oid` is reachable, including after main advances. Store that OID as `merged_oid`. The original Candidate commit may be absent after squash. An unchanged `old_oid` proves `not_sent` only after sender closure and proof that no remote request can still apply. The current runner can establish this for an unstarted sender or a quiescent local file transport. A started network sender needs independent proof of non-application. First apply pending controls transactionally. If continuation is allowed, a proven `not_sent` re-plans with the ticket kept. A second consecutive `not_sent` yields `held(integration_failed)`. Unreadable origin keeps this repository fenced and expires to `held(integration_unknown)`; unknown outcomes retain the owner Envelope and bounded readback.
- При integration_unexpected после локальной подготовки интегратор восстанавливает прерванную проверку по CheckRun и доказанному завершению процесса. При недостатке свидетельств владелец может исправить вход и выполнить task.resume либо отменить Task. Неизвестный исход локальной чистки удерживает Workspace в archived/quarantine до сверки. Удалённая ветка сверяется после завершения локальной чистки.

Незавершённая Task в held(integration\_\*) выходит из активного шага; integration\_unknown продолжает ограниченную сверку источника с backoff. Held\_ttl даёт уведомление владельцу, но не запускает платного разборщика только из-за недоступной сети. Ни время, ни мнение LLM не доказывают исход push. Следующая публикация пересчитывается от фактического origin/main лишь когда remote прочитан и нет неизвестного ещё выполняющегося эффекта; иначе очередь публикации этого репозитория ждёт сверки, агенты и другие репозитории работают. Reconcile cleanup не участвует в этой блокировке: он продвигает только IntegrationStep/Workspace, сохраняя terminal Task. Разбор конкретной неожиданной ошибки может предложить исправление, но переходы reconcile остаются результатом авторитетного readback интегратора.

Expired, unsent origin waits share one publication worker slot. The slot rotates among eligible repositories even when a Step cannot be read. A failed origin probe records its time on the Step and retries after a 30-second backoff.

Причина выхода кандидата из очереди (красная проверка, конфликт, правка задачи или отмена) пишется в журнал интегратора вместе с исходом шага. GitHub merge queue устроена так же по сути: упавший PR удаляется из очереди, а стоящие за ним перестраиваются без него (исследование 2026-12-01-r3, https://docs.github.com/en/enterprise-server@3.19/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue). Бисекции там не описано; наша очередь последовательная, поэтому разбиение пакета, как в Mergify (https://docs.mergify.com/merge-queue/batches.md), не нужно.

В прототипе (локальный bare-репозиторий, без сетевых сбоев) слепой повтор не завершил 29 из 100 merge: после падения сразу за push повтор давал пустой squash, запись застревала и блокировала очередь. Это потерянные merge и заблокированная очередь, а не потеря данных Git; дублей не было, потому что squash того же содержимого пуст, а у GitHub merge API или деплоя такой защиты нет. Журнал плюс чтение origin: 0 потерь и 0 дублей.

Если красный сам main, интегратор ставит задачу на починку main с наивысшим приоритетом; ждут только merge, агенты работают.

### Один писатель на worktree

Каждый пишущий агент получает свой worktree и ветку swarm/<task>-g<gen>; дочерние исполнители также получают своё место. Reviewer/analyst не становятся вторым писателем executor Workspace. Область записи проверяется на каждом коммите через git diff --name-only и ещё раз при merge. Кандидат несёт типы изменений (`git diff --raw -M`: symlink, бинарный файл, переименование, смена mode, добавление, удаление); symlink с целью вне репозитория и любое изменение вне области отклоняются до проверок (ADA CHK-171). Защищённые пути (CI, конфиги линтеров, скрипты проверок, workflow) правит только задача, которая их объявила. Команды проверок интегратор берёт из main и work-truth.git, а не из ветки агента.

### Идемпотентность внешних шагов

An unreadable origin keeps the Step open. If a probe still fails at the frozen
workflow's `integrate_ttl_min` deadline for the current phase, commit
`step_unknown` and `held(integration_unknown)`. The open Step keeps that repository
fenced and probes continue in that repository's worker.

- push ветки: --force-with-lease=<ветка>:<ожидаемый SHA>; перед повтором ls-remote.
- push main: только fast-forward на проверенный OID; после потери ответа — проверка достижимости.
- PR: операция и frozen snapshot кандидата записываются до вызова; marker операции входит в тело PR. После потерянного ответа адаптер подтверждает точный repository, head/base refs, marker и snapshot, затем сохраняет native PR identity. PR с тем же head, но другим marker/snapshot, не считается результатом операции: его обновление — отдельный явно записанный шаг; второй PR вслепую не создаётся.
- merge: доказательство — достижимость new_oid записанного шага из origin/main.
- deploy: только через плагин с ключом (задача, OID); плагин сначала читает версию на цели; компенсация — предыдущая версия.
- For a PR mutation, use the exact [forge receipt contract](plugins/github.md). A marker narrows readback to one admitted operation.

Отсутствие результата в поиске при eventual consistency и истечение времени не доказывают неуспех. Повтор разрешён по проверенной идемпотентности API либо после авторитетной сверки и завершения исходного отправителя; неизвестный ещё исполняющийся запрос не повторяется. Для Git повтор того же OID с тем же условием ref имеет отдельно описанную идемпотентность; она не переносится на PR/deploy. Deploy, когда появится: после выпуска функциональные проверки, ошибки и целостность данных сравниваются с базовой линией; при дефекте — откат и передача трассы и диффа в разбор (ADA AUT-R27).

### Публикация: переписать вход, сохранить эффекты

The Task workflow merge Gate authorizes publication of a checked Candidate.
Project settings refuse the retired `git.publish` grant. Retained legacy
command and check receipts remain readable.


Publication uses the admitted Candidate and IntegrationStep with frozen registration, endpoint, ref, old/new OIDs and nonsecret credential identity. The selected target is the Project's approved publication origin at refs/heads/main. Preflight uses a bounded read through the same isolated Git transport and approved helper as the sender. A passing read establishes the selected ref and observed old OID. Write permission is determined by the send and its readback. When the frozen target changes before send, settle pending controls and retire the unsent journal step. The Candidate is eligible for fresh qualification. Commit the successful read binding and current merge decision with the exact outgoing evidence in the sending transaction. An owner decision uses the same guards as auto. Compatible check and review evidence can carry across a workflow edit that changes only unrelated settings or the merge Gate. In owner mode the prepared main Step opens a Gate after target and evidence qualification. The decision binds the exact Step and current Candidate, workflow, policy, target and receipts. A changed basis supersedes the Gate. A temporary outage continues the existing bounded probe. A proven matching origin tree settles an approved empty squash without a sender. Branch and PR Steps use their own journal and receipts before the main Gate.

Squash: принятый кандидат пересобирается на свежий main, проверки идут ещё раз, затем squash с сообщением из заголовка task.md и трейлерами, push через forge-push. Конфликт возвращает исполнителю наблюдение и актуальную базу. До отправки new_oid фиксируется в журнале; непроверенное дерево не отправляется.

### Если агент обошёл правила

- Закоммитил в main локально: интегратор приостанавливает операции с этим checkout, сохраняет неизвестные коммиты отдельным ref и сверяет происхождение; чужая незакоммиченная работа не сбрасывается.
- Сделал внешний push: сверка видит неотправленный интегратором SHA, сохраняет наблюдение и проверяет фактический main. Local не обещает запрет такого действия процессу владельца; подтверждённый ruleset в hardened обеспечивает отдельно описанные ограничения. Неизвестные коммиты не удаляются автоматически.
- Поменял чужие файлы или ослабил проверки: отказ на ближайшем коммите или при merge.
- Поправил .swarm/task.md: ни на что не влияет.
- A Task with missing or red required CheckRuns cannot enter publication.
- Прислал сигнал от чужого имени: полномочия берутся из аутентифицированного соединения, а не из SWARM\_TASK.

### Чистка

Cleanup — операция над принадлежащим Task Workspace после того, как Task стал terminal (done или cancelled). Gate cleanup разрешает переход Workspace `archived → removed`; отказ Gate оставляет Workspace archived, а неизвестный исход — в archived/quarantine, не переоткрывая Task. Перед удалением workspace-модуль проверяет свою Workspace.id, отсутствие живого/неподтверждённого writer, принадлежность пути и сохранность нужного archive-ref; затем удаляет только свою ветку/worktree. Потерянный ответ сверяется по состоянию именно этой Workspace и её refs; если readback не решает исход, Workspace остаётся сохранённой и удаление не повторяется вслепую. Reconcile cleanup продолжает IntegrationStep/Workspace независимо от Task, который остаётся done/cancelled. Quarantine sweeper не трогает до сверки. Периодический backup ветки проходит Betterleaks и тот же forge-push. The cleanup journal records the archive, checkout removal and branch retirement. The archive pins the original branch tip, including branches whose changes were squashed during publication. An owner decision binds one archived Workspace, the exact ref and OID, the frozen writer evidence and the current policy to its Step. Each removal effect rechecks that basis. Rejection closes the Step and preserves the archive. Readback uses the original Step and refs before any further effect. See the [code map](../code-map.toml) for the Stage 7 implementation anchors.

После подтверждённого слияния PR и удаления локальной ветки интегратор записывает отдельный шаг `cleanup`. Он связывает завершённые `push_branch`, PR и `push_main` одного кандидата с `Task.merged_oid` и исходным transport. Удалять можно только опубликованную этим шагом `refs/heads/swarm/<task>-g<gen>` по точному `push_branch.new_oid`. Локальный archive-ref и вершина рабочего дерева не определяют этот OID. Старые имена без поколения остаются на сервере.

Перед отправкой интегратор сверяет владение и вершину через `ls-remote`, фиксирует `sending` и передаёт Git `--force-with-lease=<ref>:<oid>` и `:<ref>`. После выхода отправителя, в том числе при потере ответа или рестарте, он читает тот же ref на том же endpoint. Отсутствие ветки завершает шаг. Чужую или сдвинувшуюся ветку интегратор сохраняет и сообщает причину. При неизвестном исходе видна причина ожидания, повторяется только чтение. Task остаётся `done`, Workspace — `removed`.

**Проверка C4 на локальном bare `origin`, 13.12.2026.** По наблюдению из задачи, после слияния PR #2282 осталась ветка `origin/swarm/01M9PF2QT6SXFGWPV40X9NPKWX`. Воспроизведение прежнего поведения с Git `2.56.1.windows.2` дало следующий вывод `git ls-remote --heads origin` после удаления локальной ветки `-g1`.

```text
7f9ddbd8f27e51c1c3eaadb15a31c1d619540915  refs/heads/main
7f9ddbd8f27e51c1c3eaadb15a31c1d619540915  refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX
```

Для новых прогонов использована временная копия дерева `crates` (`git rev-parse HEAD:crates` → `d3bacf9ea0a5bedcc3088838d2723f81bcbf46a2`). Для каждого случая в отдельной SQLite заданы завершённые публикации ветки, PR и main, Task `done` и удалённый Workspace. Временный Rust-сценарий вызвал `plan_remote_cleanup` и `WorkspaceManager::cleanup_task_workspace`. Git работал с настоящим bare-репозиторием через внутреннее имя `eliot-approved`. GitHub API и демон целиком не запускались.

Ниже приведены строки вывода Git и сценария. В `-g1` вершина совпала. В `-g2` другой push сдвинул её между чтением и удалением. В `-g3` процесс завершился после отправки, до сверки и записи исхода. Следующий процесс открыл ту же SQLite. В `-g4` ветка сдвинулась ещё до первого чтения. Код 2 у отдельной проверки `git ls-remote --exit-code` означает отсутствие ref. `due=false` получено от `has_due_task_cleanup` с предельным временем.

```text
case=matched ref=refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g1
git push --porcelain --no-verify --no-recurse-submodules --force-with-lease=refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g1:50d9843c67094e462d4704b63f74826fe8c6af74 eliot-approved :refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g1
push exit=Some(0) -  :refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g1  [deleted]
settled done/remote_absent started=1 armed=0 observed=- due=false
ls-remote --exit-code=2
PASS matched main unchanged

case=raced ref=refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g2
moved after preflight
git push --porcelain --no-verify --no-recurse-submodules --force-with-lease=refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g2:c4697d435c009c7009c4b6182d56925053088cd1 eliot-approved :refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g2
push exit=Some(1) !  (delete):refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g2  [rejected] (stale info)
settled cancelled/remote_tip_changed started=1 armed=0 observed=a8fd53914b3ae99f62c285ac58f2ef6b96389c4d due=false
ls-remote --exit-code=0 a8fd53914b3ae99f62c285ac58f2ef6b96389c4d  refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g2
PASS raced main unchanged

case=lost ref=refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g3
before delete sending/- started=0 armed=0 observed=-
git push --porcelain --no-verify --no-recurse-submodules --force-with-lease=refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g3:93f9bc60b53ed4e2308cdc25026170e8e1f6eff1 eliot-approved :refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g3
push exit=Some(0) -  :refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g3  [deleted]
exit before readback sending/- started=1 armed=0 observed=-
case=recover ref=refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g3
open sending/- started=1 armed=0 observed=-
git ls-remote --heads --refs eliot-approved refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g3
drive Ok(None)
settled done/remote_absent started=1 armed=0 observed=- due=false
ls-remote --exit-code=2
PASS recover main unchanged

case=moved ref=refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g4
settled cancelled/remote_tip_changed started=0 armed=0 observed=03a55ed0648b9ca27a807b597781f0f4f67ede7e due=false
ls-remote --exit-code=0 03a55ed0648b9ca27a807b597781f0f4f67ede7e  refs/heads/swarm/01M9PF2QT6SXFGWPV40X9NPKWX-g4
PASS moved main unchanged
```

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

Переходы IntegrationStep, queued/integrating, pending edit/cancel/owner_stop и Gate определены только в [automata.md](automata.md). Последняя транзакция перед публикацией проверяет текущую политику, основание Gate и запреты и записывает sending шага push с разрешённым OID. Sending шага подготовки этого разрешения не даёт. Это граница допуска эффекта; команда владельца после неё записывается как pending и ждёт установления исхода. Не обещается атомарность SQLite и удалённого Git. Подтверждённый push не откатывается из-за запоздалой отмены/паузы; unknown сохраняет pending и продолжает только сверку.

Чтение origin относится к push_branch, push_main и удалению опубликованной ветки. Для остальных шагов источник свой — CheckRun у check runner, созданный OID в локальном Git для squash, точный PR receipt у forge, состояние пути и локальных refs у Workspace. Достижимость коммита не доказывает создание PR или завершение cleanup. Unknown cleanup оставляет terminal Task неизменным. Для unknown не-main шага, который ещё удерживает незавершённый Task, подтверждённый done/failed порождает reconcile_step. Pending сохраняются и применяются в той же транзакции до нового send, затем продолжается обычный pipeline. Само создание PR или завершение CheckRun не закрывает Task. Неизвестный необратимый шаг без авторитетного чтения не повторяется. Мнение analyst не заменяет receipt.

## Приёмка

Сценарии [3, 7–8, 13–17, 19, 26](scenarios.md): потеря ответа push распознаётся по **new_oid шага**, включая squash с отличным Candidate.commit; следующий merge не делает доказательство недействительным. После смены base/tree проверки повторяются; edit снимает допуск; cancel и edit до sending не дают push. Unknown другого вида шага не объявляется успешным только по origin/main. Remote недоступен — очередь данного репозитория ждёт, остальные задачи сохраняются. Этапы 4–5 используют локальный bare remote и настоящий forge соответственно.

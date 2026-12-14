# Интегратор: очередь merge, squash, push, чистка

> Целевой контракт v2.6, уточнён 01.12.2026. [Архитектура](../ARCHITECTURE.md), [автоматы](automata.md), [сценарии](scenarios.md).

**Зачем.** Один детерминированный владелец очереди публикации на репозиторий. Допуск проверяется по кандидату, а main меняется только на проверенный OID.

**Владеет.** Очередь merge как выборка Task/IntegrationStep; проверка предусловий; журнал шагов до эффекта; check runner с явно собранным окружением; запросы отдельному forge/Git-процессу; Betterleaks на коммитах агентов. В local этот процесс работает под текущим владельцем; отдельная служба/ОС-identity относится к выбранному hardened режиму. Workspace интегратор не владеет: запрашивает операции порта workspace (worktree, ветки, archive-ref, карантин).

**Input.** A queued Task with its admitted Candidate {rev, gen, base, tree, commit, source} and committed Store facts. The controller queues a checked change after the applicable review decision.

**Выход.** События Task для незавершённой публикации: step_merged, step_empty_squash, step_rebased, step_rejected, step_lease_lost, step_cancelled, step_unknown и step_not_sent_exhausted. CheckRun; push ветки и main через forge-процесс. Cleanup обновляет только IntegrationStep и Workspace даже после terminal Task.

**Инварианты.**
- Шаг пишется в Store до эффекта, sending — до вызова remote; в одной транзакции с переходом Task.
- Доказательство merge — достижимость IntegrationStep.new_oid (фактически отправленного squash-коммита) из origin/main (merge-base --is-ancestor); трейлеры Swarm-Task/Swarm-Gen — только индекс.
- Write the public action on the first line of an explicit Goal. Its first sentence supplies the subject if safe and within 72 characters. Otherwise use the checked paths, then the file count for long paths, credentials or control characters, and generic wording for an empty diff. Never truncate the subject.
- At squash, Store revalidates admission and reads the matching definition, required checks and accepted executor submission. Rebuilds preserve `tasks.done_seq` and the Task, revision, generation and Attempt fence. Retention protects that event while the change awaits publication. The body includes the file count and check summary even if older retention already removed the submission.
- Redact the full executor result and screen its lines, the Goal sentence and check names for local identity, credentials and private forms. Preserve public result paragraphs. Count rejected checks in aggregate. Keep private launch prompts and source requests out of public prose. Only issue numbers may be extracted from the request, criteria and constraints.
- Render issue mentions in all free-form text as references only. A manager can supply the child's entire Goal and criteria. Freezing that revision grants no authority over issue state. Leave issue closure to GitHub.
- Betterleaks v2 scans the exact outgoing commit patch and frozen title/description under the same frozen executable, rules, and scan configuration. The title and description are supplied on scanner stdin. The clean receipt is bound to the outgoing OID and is required before publication. Rebuilds and retries scan their own exact outgoing OID and text.
- PR create and update use the frozen text of the outgoing squash. A one-Task train keeps that title and description verbatim. For a longer train, the formatter uses a short train title and each squash title and description in FIFO order, including the prepared checks and issue references. Forge journals the scanned text with the operation marker and Candidate digest before sending. Preserve that text for sent and unresolved operations. Verify that same-marker readback accepts the exact title and body and rejects an edited body.
- Before sending a main push, prove locally with `git merge-base --is-ancestor <old_oid> <new_oid>` that the recorded update is a fast-forward. A failed ancestry check stops the step before sending. Recheck rev, gen and owner controls, then use `--force-with-lease=refs/heads/main:<old_oid>` for the server-enforced expected-old update. Main history must never be rewritten.
- Непроверенное дерево в main не уходит; пересборка на свежий main — проверки заново.
- Источник сверки зависит от шага. Для push и удаления удалённой ветки это origin, для checks — CheckRun, для squash — локальный Git, для PR — forge, для локальной чистки — Workspace. Неизвестный исход публикации блокирует очередь этого репозитория. Чистка сверяется отдельно и не меняет terminal Task.
- Один пишущий Attempt на worktree; карантин не удаляется до сверки.
- Команды проверок берутся из main и work-truth.git, а не из ветки агента.

**Зависит от.** [store.md](store.md), [automata.md](automata.md) (IntegrationStep, переходы integrating), [security.md](security.md) (режимы и секреты), [github.md](plugins/github.md) (owner credential или App), [checks.md](plugins/checks.md).

**Статус.** Журнал с чтением origin проверялся в прежнем прототипе; целевое доказательство через достижимость OID и настоящий GitHub ещё требуют прогона. Подробности — [STATUS.md](../STATUS.md).

**Донор:** Перепроверка Gate и допуска — `crates/eliot-store/src/task_integration/merge_gate.rs:35`, `crates/eliot-store/src/task_integration.rs:305`, `crates/eliot-store/src/task_integration/holds.rs:212,250`, `crates/eliot-store/src/task_integration/queue.rs:407,785`, `crates/eliot-store/src/check_runs.rs:1245,1909`. CI — `crates/eliot-store/src/check_runs.rs:1717,2740,2829,2998`, `crates/eliot-store/src/task_integration/train.rs:172`. FIFO wake — `crates/eliot-daemon/src/router/task_publication.rs:85`. Publication — `crates/eliot-store/src/task_integration/queue.rs:30,369`, `crates/eliot-store/src/task_integration.rs:663`, `crates/eliot-store/src/task_integration/forge.rs:4,46,406,515,529`, `crates/eliot-store/src/task_integration/holds.rs:7,319`, `crates/eliot-store/src/task_attempts/infra.rs:539`, `crates/eliot-store/src/tasks/transitions.rs:987`, `crates/eliot-store/src/task_attempts/owner_control.rs:214`. FIFO — `crates/eliot-daemon/src/router/task_publication/prepare.rs:4`, `crates/eliot-store/src/task_integration/forge.rs:55`. Scheduler handoff after a committed check and fair FIFO admission: `crates/eliot-daemon/src/router/task_publication/prepare.rs:371` and `crates/eliot-daemon/src/router/task_publication.rs:290`. Queue entry and check evidence: `crates/eliot-store/src/check_runs.rs:342,756` and `crates/eliot-store/src/task_integration.rs:729`. [Submission settlement](../../../crates/eliot-store/src/tasks.rs#L5412) freezes the accepted sequence. [Squash input](../../../crates/eliot-store/src/task_integration.rs#L2812) reads its executor text. Current auto admission and effect boundary: `crates/eliot-store/src/task_integration.rs:474,755`. Target freeze and expected-old sender: `crates/eliot-daemon/src/git_actions/task_publication.rs:22,482`. Local versus network recovery and settlement: `crates/eliot-daemon/src/router/task_publication.rs:675` and `crates/eliot-store/src/task_integration.rs:549`. Task Workspace [eligibility](../../../crates/eliot-store/src/task_attempts/restart_cleanup.rs#L6), [effect admission](../../../crates/eliot-store/src/task_integration/cleanup.rs#L286) and [archive and readback](../../../crates/eliot-daemon/src/workspaces/task/cleanup.rs#L240). Current owner-mode wait at `crates/eliot-store/src/task_integration.rs:1691` and push admission at `crates/eliot-store/src/task_integration.rs:696`. Legacy rule submission, admission and dispatch remain at `crates/eliot-daemon/src/router.rs:3072` and `crates/eliot-store/src/dispatch/targetless.rs:111`. Task squash text and privacy filtering: [publication_text](../../../crates/eliot-daemon/src/git_actions/task_publication.rs#L114), [squash](../../../crates/eliot-daemon/src/git_actions/task_publication.rs#L779), and [integration_squash_text_inputs](../../../crates/eliot-store/src/task_integration.rs#L1260). PR text budget, formatter, plan and sender: [FIFO prefix](../../../crates/eliot-daemon/src/router/task_publication/prepare.rs#L22), [PR plan](../../../crates/eliot-daemon/src/router/task_publication/forge.rs#L612), [frozen_publication_text](../../../crates/eliot-daemon/src/git_actions/task_publication/stack.rs#L88) and [send_task_pr](../../../crates/eliot-daemon/src/git_actions/task_publication/forge.rs#L443). Publication text scan and stdin: [scan_integration_range](../../../crates/eliot-daemon/src/router/task_publication.rs#L1016) and [with_publication_text](../../../crates/eliot-daemon/src/git_integration/secret_scan.rs#L125). Task forge qualification, retained PR and CI readback, and hardened transport are owned by `crates/eliot-daemon/src/git_actions/task_publication.rs` and its hardened transport module. The Task forge and hardened callers share helpers at `crates/eliot-daemon/src/router/task_publication.rs:897` and `crates/eliot-daemon/src/git_actions/task_publication/hardened.rs:293`. See [code-map.toml](../code-map.toml) for the cutover. Remote branch cleanup [planning](../../../crates/eliot-store/src/task_integration.rs#L1505) and [readback](../../../crates/eliot-daemon/src/workspaces/task/cleanup.rs#L144). [PR cleanup](../../../crates/eliot-daemon/src/git_actions/task_publication/forge.rs#L453).
Бюджет пакета — `crates/eliot-core/src/limits.rs:21`, отбор и фиксация состава — `crates/eliot-store/src/task_integration/train.rs:248,63`, продолжение FIFO — `crates/eliot-daemon/src/router/task_publication.rs:98,185`.
---

## 6. Интегратор: ветки, squash, merge, чистка

### Устройство

Детерминированный актор демона, по одному на common-dir репозитория. Он резервирует Git-запись, создаёт изолированное место проверки, фиксирует базу и дерево, затем проверяет результат и публикует его. Независимые репозитории не делят блокировку. Check runner и git runner — общие ограниченные порты; отдельный сервис публикации поверх интегратора не нужен. Workspace и его удалением владеет отдельный модуль workspace.

Готовая следующая фаза продолжается после COMMIT и освобождения worker без обязательного polling delay. Сигнал сообщает о возможности работы; допуск и очередь читаются из Store. Продвижение без Event тоже будит продолжение. Сигналы объединяются, один common-dir имеет не больше одного worker; ожидание origin, CI, Gate или другого blocker сохраняет свой срок и не повторяется немедленно без изменения. Периодическая сверка нужна для внешних изменений и пропущенного сигнала. Первый срез P7d уже продолжает подтверждённый squash и push в том же worker без нового тика; следующий шаг проходит прежние проверки допуска. Подтверждённое ревью текущего CodeCandidate может адресно запустить уже готовый head того же репозитория. Успешная завершающая initial-проверка тоже может запустить worker, только если именно она поставила точный результат в очередь. Локальный Owner Resume может запустить тот же worker после подтверждения записи в журнале, только если это возобновление заново поставило результат в очередь. Делегированное возобновление остаётся на периодической сверке. Допуск сверяет тот же ticket. Подтверждённый Forge branch или PR с закрытой custody передаёт следующую запланированную фазу из той же транзакции, в том же worker. Для PR GitHub CLI использует существующий sender lease. Его версия фиксируется в исходном admission при arm. Совпавший remote readback, отсутствие новой Job или снятый старый marker не доказывают выход исторического sender без этой привязки. При неизвестной custody или повторном запуске используется прежний срок. После закрытия sender и подтверждённой main-публикации либо доказанного no-op на исходном base планировщик сразу перечитывает следующую голову FIFO при допуске. Старый ticket или незакрытая запись не позволяют новый допуск. Подтверждённый Owner merge approval для точного `PushPlanned` запускает worker только без external CI и hardened transport. Занятый worker того же репозитория удерживает один сигнал и перечитывает решение после завершения. Быстрый путь читает существующий проверенный Git view и переиспользует точный clean scan, сверив ключ с текущим диапазоном, правилами и текстом. Никакие CI/scan-записи, repair view или retry до допуска не нужны; изменившееся либо другое решение не разрешает отправку. При ошибке предварительной проверки или смене очереди остаётся периодическая сверка.

После успешной записи CheckRun worker освобождает слот, если на том же замороженном Step готова следующая проверка. Новый worker перечитывает этот Step. После пересборки планировщик заново сверяет Step и исходный ticket. Если за это время принят более ранний review, первым проходит готовый Candidate с меньшим ticket. У каждого репозитория свой слот. Готовые репозитории и все наступившие сроки сверки выбираются за один проход. Следующая проверка или пакет не требуют нового Event или тика таймера.

Shared Cargo target ускоряет проверку, его size/prune не является доказательством результата. До запуска остаются проверка корня, исключительный cache lock, отсутствие незавершённого writer и volume reserve. Незаконченный advisory обход кэша не означает отказ команды, которая ещё не запускалась; завершённый результат не ждёт такого обхода. Очистка check scratch и доказательство выхода процесса обязательны. Явный `maintenance.run` обслуживает превышающие лимит кэши проверок на Linux и Windows под тем же cache lock. При неизвестном состоянии процесса или незавершённой квитанции кэш остаётся на месте. На Linux обход и удаление идут относительно открытых каталогов: алиас корня, переход на другой mount и защищённые записи не удаляются. Если ядро не может подтвердить границу обхода, уборка пропускается. Бюджет проверяется между операциями и не прерывает уже начатый системный вызов. Внешние процессы с тем же UID не должны переименовывать владеемые Swarm каталоги во время уборки.

Publish target — выбранный в Project Git remote и main ref; `origin/main` ниже означает именно его. Remote может быть локальным bare-репозиторием, поэтому этот же протокол работает без сети и GitHub. Проект без publish target допускает report/чат, но change получает `missing_publish_target` до claim. Прямое продвижение checked-out main без remote не входит в первую версию; нельзя заменить его update-ref, оставляющим индекс и рабочее дерево владельца на другом состоянии.

### Кандидат интеграции

Один замороженный кандидат связывает ревизию Task, поколение, базовый OID и итоговое дерево и коммит. Проверки, ревью и одобрение владельца относятся к кандидату, а не к ветке вообще. Правка задачи или включённый ручной gate снимают затронутые допуски. Squash сам меняет SHA, но при неизменных base/tree/rev/gen/policy не меняет предмет проверки. Пересборка на свежий main даёт новый предмет слияния и обязательные проверки на новом base/tree. Если нужен новый Verdict, это существующий путь review с новым ReviewSubject, не скрытый второй ревьюер интегратора.

Принятый Verdict переносится на пересобранный Candidate, когда проверялся тот же патч: пересборка прошла без конфликта, стабильный patch-id диффа без контекста (`git diff -U0 <base> <commit> | git patch-id --stable`) нового Candidate от нового base равен patch-id проверенного (с контекстом соседняя правка main меняет patch-id и при том же патче), rev/gen и политика ревью прежние, непустой набор обязательных проверок зелёный на новом base/tree (условие `verdict_carries` в [automata.md](automata.md)). Перенос записывается Event с обоими patch-id; Verdict остаётся привязан к исходному subject. Сдвиг main сам второго ревью не требует: совместимость с новой базой доказывают механические проверки. Изменённый патч (разрешение конфликта, правка исполнителя) либо пустой набор проверок возвращает задачу в review с новым Candidate, сохраняя место очереди на ограниченное время. При выключенном review достаточно непустого набора обязательных механических проверок и актуальных gates; если required set пуст, review всё равно обязателен. Незавершённого push во время такого review нет.

При автоматическом merge worker выбирает по ticket все готовые queued с завершившим запись Attempt (parked или stopped). Review сохраняет приоритет после принятия и пропускается до него. Owner Gate сохраняет индивидуальный допуск. Участники должны иметь один зарегистрированный target и одинаковые обязательные команды. В режиме PR подготовка оставляет следующую задачу в очереди, если её текст не помещается в бюджет описания.

Интегратор применяет патчи по порядку, сверяет scope относительно каждого родителя и переносимость Verdict. Если очередной патч конфликтует с префиксом, Git отдельно проверяет его на полученном main. Если конфликт повторился, Store сверяет ticket, Candidate, допуск и pending, записывает закрытый merge_test с исходом conflict и возвращает только эту Task на доработку с OID main. Подготовка следующих участников продолжается с прежнего родителя. При конфликте только с неопубликованным префиксом или необходимости повторного review сначала публикуется проверенный префикс. Проверка на примере #2353 — патч 05bcfd7bb конфликтует при изменении схемы Store и на 6df59cfe5, и после 319a5b94f, а 090fa1547 применяется чисто (`git merge-tree --write-tree --merge-base=d768b631a`, 14.12.2026).

Если base головы совпадает с main, Git проверяет исходный диапазон и берёт его tree без merge-tree и patch-id. Одиночная голова на том же base переходит к обычному squash, в том числе после сокращения пакета. Пока идут проверки пакета или ожидается внешний CI, worker может подготовить в Git одного следующего кандидата поверх ожидаемого tip. При новом выборе головы результат используется только при совпадении Candidate и фактического родителя. Обязательны проверка объекта и scope, актуальные допуски и проверки нового диапазона. При потере кэша подготовка повторяется. Проверка — подать вторую волну во время медленной проверки первой и перед допуском сдвинуть main. Новый диапазон должен получить собственные CheckRun.

Интегратор выбирает совместимый префикс FIFO и кодирует его на согласованном снимке Store. Лимиты группировки вызовов инструментов не ограничивают число участников, размер входа или доказательств пакета. Перед записью диапазона писатель повторно сверяет шаг, цель и состав префикса, включая ticket, rev, gen, результат и ожидающие команды каждого следующего участника. После подтверждённой публикации интегратор сразу перечитывает следующую голову. [Проверка #2358 на стенде](../STATUS.md#merge-train-publication-under-concurrent-owner-controls-2026-12-14) — после отмены четвёртого участника подготовленного пакета в main попали только изменения первых трёх.

Для пакета из N задач строятся N отдельных коммитов. Один набор CheckRun проверяет base..tip. Перед отправкой проверяются все исходные допуски и точный диапазон с текстами коммитов. Голова FIFO ведёт журнал. Интегратор публикует tip в ветку поколения последнего участника, которому принадлежит этот squash. Один PR и одна серия наблюдений CI относятся к tip. При чистке принадлежность ветки определяют по сохранённому ref и участнику, в том числе для прежних публикаций в ветку головы. Единственный sender продвигает main fast-forward с проверкой ожидаемого старого OID. Допуск пакета и запись исхода после readback атомарны каждый для всего выбранного состава. При неизвестном исходе сохраняется исходный состав до сверки, включая шаги прежней версии. Поведение при красном результате и восстановлении описано в [автомате](automata.md#переходы-integrationstep). Проверка — сверить OID каждого участника после потери ответа и изоляцию красной половины после рестарта.

When `merge-tree` exits with a confirmed conflict, record `conflict` and the fetched main OID in the failed `merge_test` step. Pending controls take precedence. Otherwise clear the Candidate and queue ticket and return the Task to ready even if its executor can resume. The ordinary bounded claim advances the generation. After prior writer custody is settled, Workspace preparation pins the observed main OID locally and creates a generation branch. Keep the old branch intact, including an explicitly bound source branch. The handoff identifies the conflict, source branch and exact Candidate range to port. A later replacement keeps work already ported on the new base.

After a rebuild, follow the successful merge-test steps back to the executor's original base and tip. Each step must match the same Attempt and the rebuilt range it produced. Keep the rejected Candidate for result checks. For a cloud predecessor, use the terminal provider branch whose pinned OID matches the original tip.

Before dispatch, verify the original tip in the next executor's repository. For a local predecessor, use its bound or generated branch. For a cloud predecessor, require its terminal receipt and use `refs/swarm/cloud/<task>-g<gen>` for local recovery. A cloud retry must fetch the source branch at that exact tip from the registered remote. If evidence is missing or verification fails, keep dispatch pending, record the reason and notify the owner.

A failed required rebuild check after retry records `red`. Resume the verified parked executor on its existing branch with the check finding in the same transaction. Without an eligible session, return to ready. Missing evidence remains a separate recovery case. Legacy `rejected` steps retain the verified Workspace tip or, if retired, the rejected Candidate seed. For integration rework, an unchanged Candidate, missing required main ancestor or empty change enters the existing false-done path. Frozen checks retain their base. Corrected results go through fresh checks, review and publication admission. An applied `restart_clean` verdict supersedes earlier rework instructions.

The `merge_test` journal stores the rebuilt base, tree, commit, patch IDs and required CheckRun IDs in the transaction that queues the checks. Run them in an isolated checkout of the prepared commit. Recovery reads those CheckRuns, retains completed evidence and consults pending controls before installing a replacement Candidate. If a check stopped without a complete result, requeue it after its writer and scratch resources are settled. The replacement CheckRun uses the same frozen rebuild under the original Step ID. A held Step reports missing evidence and the Owner's next action. A carried Verdict keeps its original subject and receipt. The merge-test intent grants no authority to send `push_main`.

Выбор события после rebase и переход Task выполняются одной Store-транзакцией: если push ещё не начинался и текущие pending содержат cancel/edit/owner_stop, применяется step_cancelled; только иначе — step_rebased. Проверка pending до транзакции недостаточна. Завершённый локальный merge_test остаётся done, даже если Task получает step_cancelled. После sending публикации сначала устанавливается её исход, и уже он определяет продолжение. При успешном push сохраняются done и фактический `merged_oid`; pending cancel подавляет создание follow-up из pending edit. Содержимое и admission pending edit задаёт [контракт отложенной правки](automata.md#отложенная-правка-определения); здесь оно не дублируется. То же правило cancel действует для `step_empty_squash`.

FIFO упорядочивает готовые queued по Task.queue_ticket. Review сохраняет ticket до первого review_ttl, но пропускается при выборе головы и пакета. Уход в held, edit, reject, cancel или истечение резерва снимает ticket. После освобождения слота worker сразу перечитывает голову, в том числе после устаревшего сигнала или ошибки. Если Store подтвердил ожидание remote у той же головы, следующая попытка остаётся на штатной сверке. Периодическая выборка охватывает все репозитории и все наступившие сроки сверки origin.

Если workflow новее Candidate, интегратор автоматически перепроверяет голову FIFO. Store сохраняет ticket, автора и диапазон, закрепляет новую ревизию и заново определяет обязательные проверки. При подтверждённом чистом сканировании того же диапазона Store сохраняет ID прошедших CheckRun этого результата с прежними командой, сроком, Gate, требованиями к доказательству, эксклюзивным ресурсом и лимитом вывода. Только недостающие проверки получают новые ID.

Принятый Verdict сохраняется только при том же предмете и неизменных `review` и `gate.accept_review`. Если все доказательства уже есть, Store сразу возвращает Task в queued либо направляет её на требуемое ревью в той же транзакции. Неотправленный Step сначала закрывается, а разрешённая отправка требует сверки исхода. Допуск каждого участника проверяется снова перед отправкой.

Для публикации Store v213 сохраняет в `project_registrations.publication_since` первую ревизию с неизменными checkout, common-dir, origin, режимом публикации и применимыми настройками доступа. NULL означает текущую ревизию. Смена profiles, actions или fetch remotes оставляет допуск и Gate в силе. Общая ревизия регистрации продолжает защищать остальные команды. При смене цели до отправки интегратор повторяет допуск автоматически с прежними CheckRun и Verdict. Если изменился и workflow, действует обычная перепроверка. Уже разрешённая отправка завершается сверкой по замороженной цели.

Для owner merge запись push_main остаётся planned с outcome=gate_wait. Она хранит точный предмет решения вне уникального слота репозитория. Одобрение возвращает шаг в свободный слот. За один проход интегратор обрабатывает все ожидающие отмены, правки, паузы и изменения workflow, policy или настроек публикации, даже если слот занят. Каждая транзакция повторно проверяет основание, применяет pending или закрывает устаревший шаг и выдаёт Task новый билет для пересборки. Перед sending интегратор заново проверяет основание и origin. CI при повторном чтении привязан к тем же repository, native run и producer. Новые локальные ID чтения входят в sending receipt. Отказ владельца возвращает результат исполнителю.

### Область ожидания публикации

При отказе из-за конфигурации Store освобождает слот и ticket, закрывает неотправленный Step и вместе с `task.publication_blocked` записывает на Task пару ревизий `workflow_rev` и `publication_rev = COALESCE(publication_since, revision)`. Планировщик сравнивает эту пару с текущими входами без чтения журнала. Смена любой ревизии запускает повторный допуск. Сначала проверяются pending, custody, результат, CheckRun и требуемый Verdict. При достаточных доказательствах `task.publication_requeued` даёт место в хвосте FIFO. Новый workflow требует перепроверки, смена только цели сохраняет проверки. При нехватке доказательств отказ сохраняется с текущими ревизиями.

В таблице опущен префикс `integration_`. Репозиторий означает очередь одного common-dir.

| Причина | Область | Как продолжается работа |
|---|---|---|
| `preflight`, `target_configuration`, `hardened_*`, `ci_configuration`, `ci_hardened`, `forge_conflict` до отправки | Task | Исправление workflow или настроек публикации запускает допуск по паре ревизий. В пакете закрывается шаг головы, остальные сохраняют билеты. |
| `unexpected`, `forge_failed`, `ci_deadline` при доказанной неотправке | Task, `held(infra)` | После закрытия Step проба Integration ждёт завершения custody и возвращает Candidate в хвост на свежие проверки. Новая публикация запрашивает CI заново. При утрате Candidate, результата или доказательств Task переходит в `ready` за новым результатом. |
| `ci_failed`, `ci_missing`, `ci_producer` | Исходящий OID | Подтверждённый провал сразу даёт `step_rejected`, отсутствие записи или нужного производителя только по истечении срока. |
| `ci_pending`, `ci_unreadable` | Репозиторий до срока | Повторять чтение до вердикта или срока, затем применить `ci_deadline`. Нечитаемый результат имеет приоритет над отсутствующим. Для общего OID при отказе или тайм-ауте сначала применяется `train_split`. |
| `owner_gate` (`gate:merge`), review с ticket | Task | Ждать решения, изменения основания Gate, принятия review или истечения резерва. |
| `origin_unreadable`, `target_access`, `sender_access`, `unknown`, `readback`, `forge_readback`, `forge_unreadable` | Репозиторий | Восстановить доступ и сверить sender и исходную ветку, PR или main. Конфликт после возможной отправки не доказывает отсутствие эффекта. |
| `preparing`, `origin_changed`, `workflow_changed`, `requalification_required` | Активная работа | Продолжить подготовку, перепроверить Candidate или пересобрать на свежем основании. |

Rev, gen, Candidate, текущая политика и действующий запрет владельца проверяются непосредственно перед отправкой. Новая база требует нового допуска и прогонов по ключу проверки.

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
- For an unknown main push, read the frozen remote ref and prove the exact sent `new_oid` is reachable, including after main advances. Store that OID as `merged_oid`. The original Candidate commit may be absent after squash. An unchanged `old_oid` proves `not_sent` only after sender closure and proof that no remote request can still apply. The current runner can establish this for an unstarted sender or a quiescent local file transport. A started network sender needs independent proof of non-application. First apply pending controls transactionally. If continuation is allowed, a proven `not_sent` re-plans with the ticket kept. A second proven `not_sent` releases the ticket and enters `held(infra)`. After backoff the infrastructure probe checks sender custody and the frozen Candidate before assigning a new tail ticket for fresh publication admission. Unreadable origin keeps this repository fenced and expires to `held(integration_unknown)`; unknown outcomes retain the owner Envelope and bounded readback.
- Неизвестный исход локальной чистки удерживает Workspace в archived/quarantine до сверки. Удалённая ветка сверяется после завершения локальной чистки.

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

- Перед каждой попыткой push ветки интегратор читает точный ref через ls-remote. В sending и --force-with-lease попадает одно наблюдение. Отсутствующая ветка допускает создание, собственный Candidate этого Attempt или последний опубликованный SHA той же ветки на том же origin — замену. Совпадение с tip требует только сверки, чужой SHA останавливает отправку. После подтверждённого lease_lost допускается один повтор для того же шага публикации с новым чтением. После потери ответа сверяется сохранённый ref. Проверка — сопоставить ref, lease и new_oid с последним squash и проверить отсутствие второй отправки при восстановлении. В локальном bare-репозитории 14.12.2026 Git 2.56.1.windows.2 отклонил пустой lease при вершине 7a08ea689, принял переход на 54e48e240 с точным lease, отклонил устаревший lease и после повторного чтения принял 402fa767c. Этот запуск проверяет только Git.
- push main: только fast-forward на проверенный OID; после потери ответа — проверка достижимости.
- PR: операция и frozen snapshot кандидата записываются до вызова; marker операции входит в тело PR. После потерянного ответа адаптер подтверждает точный repository, head/base refs, marker и snapshot, затем сохраняет native PR identity. PR с тем же head, но другим marker/snapshot, не считается результатом операции: его обновление — отдельный явно записанный шаг; второй PR вслепую не создаётся.
- merge: доказательство — достижимость new_oid записанного шага из origin/main.
- deploy: только через плагин с ключом (задача, OID); плагин сначала читает версию на цели; компенсация — предыдущая версия.
- For a PR mutation, use the exact [forge receipt contract](plugins/github.md). A marker narrows readback to one admitted operation.

Отсутствие результата в поиске при eventual consistency и истечение времени не доказывают неуспех. Повтор разрешён по проверенной идемпотентности API либо после авторитетной сверки и завершения исходного отправителя; неизвестный ещё исполняющийся запрос не повторяется. Для Git повтор того же OID с тем же условием ref имеет отдельно описанную идемпотентность; она не переносится на PR/deploy. Deploy, когда появится: после выпуска функциональные проверки, ошибки и целостность данных сравниваются с базовой линией; при дефекте — откат и передача трассы и диффа в разбор (ADA AUT-R27).

Сверка трёх отказов `push_branch` по производственному журналу 14.12.2026 (EST, только чтение). Для каждой ветки головы FIFO на том же origin было ноль предыдущих квитанций `published`. Поэтому планировщик ожидал отсутствующую ветку (`expected_old = None`, пустой lease), хотя на ней уже был commit исполнителя. В `input.commit` и `new_oid` попадал squash последнего участника поезда.

| Ветка на origin | Время | Вершина ветки | Запланированный commit и его владелец |
| --- | --- | --- | --- |
| `swarm/01M9T7J38KE5EZ4WNV39VQK55K-g1` (issue2477) | 08:04 и 08:48 | `f5db89384` | `54e48e240` и `402fa767c` соответственно, оба от idle-attempt |
| `swarm/01M9T7GDVPGY1PPXKNX29EHN19-g1` (idle-attempt) | 08:10 | `7a08ea689` | `2921e3d5a` от pr-cleanup (`01M9T8HF5T65KP4NNP3YTGCSFH`) |

Сравнение с origin завершало шаг как `lease_lost` до отправки (`sender_started=0`, `admissions=NULL`). Ожидаемое значение восстановлено по поиску квитанций. При повторе без новой квитанции поиск снова давал пустой lease.

### Публикация: переписать вход, сохранить эффекты

The Task workflow merge Gate authorizes publication of a checked Candidate.
Project settings refuse the retired `git.publish` grant. Retained legacy
command and check receipts remain readable.


Publication uses the admitted Candidate and IntegrationStep with frozen registration, endpoint, ref, old/new OIDs and nonsecret credential identity. The selected target is the Project's approved publication origin at refs/heads/main. Preflight uses a bounded read through the same isolated Git transport and approved helper as the sender. A passing read establishes the selected ref and observed old OID. Write permission is determined by the send and its readback. When the frozen target changes before send, settle pending controls and retire the unsent journal step. The Candidate is eligible for fresh qualification. Commit the successful read binding and current merge decision with the exact outgoing evidence in the sending transaction. An owner decision uses the same guards as auto. A newer workflow requires fresh admission and reuses passing checks with unchanged inputs. An accepted review carries only when its policy and subject still match. In owner mode the prepared main Step opens a Gate after target and evidence qualification. The decision binds the exact Step and current Candidate, workflow, policy, target and receipts. A changed basis supersedes the Gate. A temporary outage continues the existing bounded probe. A proven matching origin tree settles an approved empty squash without a sender. Branch and PR Steps use their own journal and receipts before the main Gate.

Squash: принятый кандидат пересобирается на свежий main, проверки идут ещё раз, затем squash с сообщением из заголовка task.md и трейлерами, push через forge-push. Конфликт возвращает исполнителю наблюдение и актуальную базу. До отправки new_oid фиксируется в журнале; непроверенное дерево не отправляется.

### Если агент обошёл правила

- Закоммитил в main локально: интегратор приостанавливает операции с этим checkout, сохраняет неизвестные коммиты отдельным ref и сверяет происхождение; чужая незакоммиченная работа не сбрасывается.
- Сделал внешний push: сверка видит неотправленный интегратором SHA, сохраняет наблюдение и проверяет фактический main. Local не обещает запрет такого действия процессу владельца; подтверждённый ruleset в hardened обеспечивает отдельно описанные ограничения. Неизвестные коммиты не удаляются автоматически.
- Поменял чужие файлы или ослабил проверки: отказ на ближайшем коммите или при merge.
- Поправил .swarm/task.md: ни на что не влияет.
- A Task with missing or red required CheckRuns cannot enter publication.
- Прислал сигнал от чужого имени: полномочия берутся из аутентифицированного соединения, а не из SWARM\_TASK.

### Чистка

Контроллер Task выбирает Workspace для cleanup при переходе в done или cancelled, а также при смене поколения. Предыдущее дерево исполнителя остаётся источником передачи до готовности следующего дерева. После передачи или завершения Task очистка не ждёт подтверждения обновления демона. До передачи освободить закреплённую ветку для `restart_clean` можно только с отдельным разрешением и после подтверждения обновления. Открытые IntegrationStep публикации поколения, CheckRun или разбор, которым нужны данные Attempt, удерживают соответствующее дерево. При восстановлении контроллер повторно читает те же условия из Store.

Журнал cleanup последовательно фиксирует архив, удаление checkout и удаление ветки. Перед каждым эффектом Store проверяет владение, подтверждённый выход писателей и актуальность допуска. Workspace проверяет путь и регистрацию Git. Архив сохраняет исходную вершину ветки даже после squash. У reviewer с detached HEAD и неизменённой стартовой веткой одна транзакция Git сохраняет обе вершины в archive-ref и соседнем ref с суффиксом `-detached`. Перед удалением сверяются обе вершины и содержимое checkout.

После архивирования контроллер автоматически удаляет checkout и устаревшие ветки. При `gate.cleanup = owner` решение владельца требуется для удаления ветки последнего поколения. Оно связано с конкретным Workspace, archive-ref, OID, свидетельством остановки и действующей политикой. Отказ сохраняет ветку и архив. После потери ответа интегратор сверяет исходный шаг, путь и refs, сохраняя неопределённый исход до сверки. Quarantine sweeper ждёт её завершения. Cleanup не меняет статус Task. Периодический backup ветки проходит Betterleaks и тот же forge-push.

В режиме pull_request Store планирует удалённую чистку при захвате следующего поколения и при записи merged_oid каждого участника поезда. Автоматическая чистка предшествует локальной. В режиме owner требуется завершённое удаление Workspace по одобренному Gate. На один Attempt открыт один шаг cleanup. Его завершение не заменяет локальную чистку. Старый ref без поколения допустим только по точной квитанции push_branch. Для `swarm/<task>-g<gen>` основание — последний подтверждённый push_branch либо, если его нет, точный commit входного Candidate этого Attempt на том же origin. Ни squash на main, ни локальный archive-ref не доказывают вершину удалённой ветки.

Исполнитель cleanup читает ref и открытый PR в зарегистрированном репозитории, сверяет обе стороны PR, main и SHA. Перед PATCH он сохраняет номер PR и sending. После выхода отправителя или рестарта только GET этого номера с состоянием closed разрешает следующий эффект. До подтверждения закрытия интегратор не создаёт PR следующего поколения. Отдельная отправка удаляет ветку через Git с `--force-with-lease=<ref>:<oid>` и `:<ref>`. Потерянный ответ сверяется по тому же ref на том же endpoint. Отсутствие ветки завершает шаг. Неизвестный исход требует повторного чтения. При смене вершины чужой ref сохраняется. Статус Task не меняется.

Проверка на данных 14.12.2026 — сравнить head PR с push_branch и входами merge_test и push_main в журнале. У #2339 опубликовано поколение 3, а на main попало поколение 4. У #2447, #2452, #2457, #2460 и #2469 нет квитанций PR. Все пять SHA совпадают с входами merge_test, итоговый merged_oid начинается с 8d217a2d. Сверка этих записей не проверяет отправку или восстановление после сбоя.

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

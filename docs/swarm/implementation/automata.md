# Контракты задачи и автоматы

> Целевые контракты автоматов, сверенные и уточнённые 01.12.2026. Общая суть — [ARCHITECTURE.md](../ARCHITECTURE.md), связи — [GRAPH.md](../GRAPH.md), навигация — [INDEX.md](../INDEX.md).

**Зачем.** Точные форматы и переходы, на которые опираются контроллеры, runtime и интегратор. Это единственное место, где перечислены события Task, канонические переходы Task, Attempt, Delivery, IntegrationStep и Gate, счётчики и причины остановок. Скрипт [check.py](../tools/check.py) читает таблицы прямо из этого файла.

**Владеет.** Формат task.md; строка Task в Store; таблица событий Task; переходы Task, Attempt, Delivery, IntegrationStep, Gate; fencing по rev/gen/attempt_id; scoped outbox команд Runtime; счётчики Task и правила их сброса; жизненные циклы CheckRun и Workspace; закрытые списки видов Gate и причин Stop; правила subject для Verdict и времени.

**Вход и выход.** Таблицы переходов в этом файле — канонический Markdown-контракт. Текущий `check.py` читает только этот файл и проверяет структуру таблиц и описанные ниже инварианты. На этапе 2, при реализации reducer в eliot-core, генератор будет сверять поля «Из», «Событие», «Условие», «В» с этими таблицами; дополнительные поля останутся нормативной частью контракта. Таблица событий Task определяет разрешённые состояния. Событие вне указанных состояний отклоняется как `transition_not_allowed` без изменения Task, Attempt, счётчиков или outbox; событие в финальном состоянии игнорируется с записью Event. Если пара разрешена состоянием, но ни одно условие её строк не выполнено, запрос отклоняется как `guard_not_satisfied` без эффекта. Несовпадение rev/gen/attempt_id отклоняется до reducer. Агентский автомат и автомат команд описываются их собственными контрактами, а не переходами Task в этом файле.

**Инварианты.**
- Любой эффект Attempt привязан к текущим task_id, rev, gen и attempt_id; результат не текущего Attempt отклоняется до таблицы. claim для Task не в ready отвечает task_busy тоже до таблицы.
- Для каждой пары (состояние, событие) из «Где» есть переход; остальные пары отклоняются общим правилом выше. Финальные Task записывают поздние события в Event и не меняются.
- Условия строк одной пары взаимоисключающие и покрывают допустимые варианты входа; «—» означает единственную безусловную ветвь.
- Любое изменение Task, требующее команды Runtime, атомарно записывает scoped command intent с op_id и текущими task_id/rev/gen/attempt_id. Команда публикуется только после COMMIT; неизвестный исход не повторяется вслепую.
- Живой Attempt — starting или running (parked — не живой, сессия сохранена); не больше одного Runtime в running на Workspace. У каждой роли одно текущее назначение. Отозванный local Attempt занимает Workspace до подтверждённого выхода процесса; пометка orphan сама по себе слот не освобождает. Remote session учитывается в квоте аккаунта до подтверждения терминального состояния провайдером.
- Каждый Task counter имеет одно правило увеличения, область действия и сброса в таблице ниже; добавление counter, события, вида Gate или причины Stop требует правки спецификации и check.py.

**Зависит от.** [core.md](core.md) (сущности). Читают: [task-controller.md](task-controller.md), [runtime.md](runtime.md), [integrator.md](integrator.md).

**Статус.** Целевые переходы обновлены 01.12.2026. `check.py` проверяет структуру и явно поддержанные разбиения условий; совпадение строк не доказывает смысл остальных условий или корректность будущего reducer.

---

## 14. Контракты

Здесь форматы и переходы, на которые ссылаются разделы 2–11. Имена полей — целевые; точные типы фиксируются в реестре на этапе 1.

### task.md

```
+++
id = "T-42"
rev = 5
goal = "G-7"
kind = "change"                     # change | report: ждём ли изменения кода
scope = ["crates/eliot-store/**"]   # пусто = сначала разведка только на чтение
checks = ["cargo test -p eliot-store"]
review = true                       # по политике проекта, можно выключить для задачи
depends = ["T-40"]
+++
# Исходный запрос
Слова владельца как есть.
# Цель
Что должно быть сделано и зачем.
# Критерии
- C1: проверяемое утверждение
- C2: ...
```

Критерии имеют id, чтобы ревьюер ставил вердикт по каждому. task.md — экспорт ревизии Task из Store в work-truth.git; копия в .swarm/task.md внутри worktree только для чтения агентом.

### Состояние задачи (строка Task в Store)

```toml
status = "running"   # ready | claimed | running | checking | review | queued | integrating | held | done | cancelled
definition = { rev = 5, source_request = "...", goal = "...", criteria = ["C1: ...", "C2: ..."], required_sources = ["..."], checks = ["..."], scope = ["crates/eliot-store/**"], kind = "change", review = true, depends = ["T-40"], constraints = ["..."] } # полная неизменяемая ревизия task.md; Store — источник до Git-export
rev = 5
request = "..."               # проекция definition.source_request
scope = ["crates/eliot-store/**"]   # проекция definition.scope; globs для claim
kind = "change"               # проекция definition.kind: change | report
review = true                 # проекция definition.review; при создании копируется из [review] enabled, задача может переопределить
prev_status = "running"       # куда вернуться из held
held_reason = ""              # причина из списка Stop, если status = held
gate_wait = { id = "", kind = "", to = "", rev = 0, gen = 0, subject = "", workflow_rev = 0, policy_rev = 0 } # точный переход и полный snapshot разрешения
pending = []                  # отложенные намерения во время шага интегратора: cancel | edit | budget | owner_stop
pending_edit_id = ""          # ссылка на единственную сохранённую admission-команду edit с полным definition; не вторая копия определения
held_reason_before = ""      # прежний hold при owner_stop или budget overlay; снимается только своим событием
gen = 3                       # n текущего Attempt роли executor; у новой Task 0
parent = "T-7"                # родитель: цель или задача, которую разделили
children = []                 # дочерние задачи после split
split_by_attempt_id = ""      # Attempt, принявший split; исключён из reviewer assignment родителя
queue_ticket = 0              # Store Event.seq первой постановки Candidate в queued; сохраняется через одну rebase-review reservation
depends = ["T-40"]
workflow_rev = 12             # ревизия workflow.toml: записывается при claim; после swarm workflow edit открытая Task берёт новую на своём следующем переходе
policy_rev = 7                # ревизия текущей политики проверок/ревью/интеграции; обновляется с workflow_rev на следующем переходе; Gate фиксирует обе revisions
route = "codex/gpt-x/acct-1"   # ссылка; точный route_binding закреплён на Attempt, имя не переназначает живую сессию
branch = "swarm/T-42-g3"
candidate = { rev = 5, gen = 3, base = "c3d4...", tree = "e5f6...", commit = "a1b2...", source = "local" }
result = { kind = "change" }     # no_change хранит frozen base_oid/tree/payload_digest/evidence_ref; report — payload_digest/evidence_ref
review_subject = { kind = "code_candidate", task_id = "T-42", rev = 5, gen = 3, base = "c3d4...", tree = "e5f6...", commit = "a1b2..." } # or report/no_change payload subject below
hard = false
budget = { attempts_left = 2, wall_left_min = 180, usd_left = "unknown" }   # attempts_left — ещё не зарезервированные новые Attempt; spent Attempt продолжает без второй единицы; wall_hours × 60 → wall_left_min, usd → usd_left
counters = { false_done = 0, review_rejects = 0, launch_failures = 0, aux_restarts = 0, stop_blocks = 0, replacements = 0, no_progress_turns = 0, no_progress = 0, silence = 0, restarts_10min = 0, cant = 0, turn_deadlines = 0, tool_deadlines = 0, auto_extends = 0 } # launch_failures — bounded запуск executor; aux_restarts — reviewer/analyst по subject; no_progress_turns и no_progress — разные значения
merged_oid = ""
```

#### ReviewSubject для ревью

`ReviewSubject` неизменяем и хранится в Store вместе с Task revision. Verdict всегда ссылается на точный `review_subject`; этот typed subject сам содержит task_id/rev/gen и один из вариантов:

| kind | Идентичность subject | Использование |
| --- | --- | --- |
| code_candidate | Candidate {task_id, rev, gen, base, tree, commit} | `result_change` после зелёных проверок; report/no-change Candidate не создаёт |
| report | {task_id, rev, gen, payload_digest} от принятого report payload | `result_report` при review = true |
| no_change | {task_id, rev, gen, base_oid, tree, payload_digest, checkrun_refs, workflow_rev} от сохранённого Task.result и завершённых проверок | Создаётся после обязательных проверок на frozen base_oid; при пустом required set явно хранит пустой набор и workflow_rev. Candidate не создаётся; результат всегда требует ревью |

В таблицах Verdict.review_subject и Verdict.analysis_subject обозначают типизированные варианты одного поля Verdict.subject, а не независимые копии.

Gate фиксирует `{id, task_id, kind, target, rev, gen, subject, workflow_rev, policy_rev}`; claim/replace_executor дополнительно несут выбранный `route_binding`. Одобрение разрешает ровно этот переход на этом основании; текущие policy/workflow и применимая route policy перечитываются в финальном COMMIT перед effect.

Принятый result атомарно обновляет `Task.result` с его kind и immutable evidence; предыдущие result-bound CheckRun/Verdict/Gate становятся superseded. Change указывает новый Candidate, report/no_change очищают ссылку на прежний Candidate. Report создаёт payload subject даже при review=false: Gate приёмки всё равно связан с конкретным digest, но не требует вымышленного reviewer Verdict.

Для report и no_change payload неизменяемый; `payload_digest` берётся из сохранённого содержимого. no_change закрепляет `base_oid`, tree, payload и evidence_ref в Task.result до запуска проверок; отсутствие diff само по себе не доказывает выполнение критериев. `CheckRun.subject_key = {task, rev, gen, kind, base, tree, commit, payload_digest?}` — значение, а не ссылка на ReviewSubject: change использует Candidate identity и `commit = Candidate.commit`, no_change использует frozen `base = commit = base_oid` и payload digest, без фиктивного Candidate. Workflow задаёт artifact как `subject.commit`. После проверок создаётся immutable ReviewSubject с фактическими итоговыми CheckRun refs; инфраструктурный повтор на том же subject_key не меняет Task.result и не требует заранее обещанного id проверки. Пустой configured required set сохраняется явно вместе с workflow_rev, без фиктивного passed CheckRun; и change, и no_change тогда требуют review. Reviewer принимает или отклоняет только текущий subject. `Verdict.subject` — ReviewSubject для review и AnalysisSubject {task_id, rev, gen, held_reason, packet_digest} для анализа; ни один Verdict нельзя применить к другому subject.

`definition` — полный неизменяемый снимок ревизии задачи: исходный запрос, цель, критерии, обязательные источники, проверки, scope, kind, review, depends и ограничения. При применении create/edit Store записывает его вместе с Task и полным payload `export_pending` в одной транзакции; Git получает экспортированную копию после COMMIT и не является единственным хранилищем принятого задания. Поля `request`, `scope`, `kind`, `review` и `depends` — индексированные reducer-проекции той же ревизии, а не независимые источники.

#### Отложенная правка определения

Если исход интеграции ещё не установлен, Task сохраняет прежние definition/rev, на которых отправлен шаг. Admission атомарно сохраняет проверенную команду edit `{id, expected_rev, definition, digest}`, устанавливает pending edit и `pending_edit_id`, возвращает accepted_pending с этим id. Полное тело остаётся в существующей записи admission/control.log; отдельной очереди правок нет. Незавершённая запись не удаляется по семидневному TTL. Новый edit с другим id при непустом pending_edit_id получает `edit_pending {pending_edit_id, rev}` без изменения первого тела; обычные same-id повтор/id_conflict проверяются раньше. Поэтому два клиента с одним expected_rev не перетирают друг друга.

После доказанного исхода одна Store-транзакция применяет pending по приоритету cancel → edit → owner_stop, сохраняет итог исходной edit-команды и очищает pending_edit_id. Если main не изменён, отсутствие cancel позволяет применить сохранённое definition как rev+1 с export_pending и обычными свежими scope/dependency допусками. Если merge/empty_squash уже доказан, исходная Task остаётся done на прежней rev; без cancel создаётся ровно одна follow-up Task с полной принятой definition, parent исходной Task и id, сохранённым в receipt edit. Она получает оставшийся бюджет по правилам дочерней работы, без нового начального лимита или сброса истории продлений; owner_stop переносится на неё. При pending cancel follow-up не создаётся, а edit receipt фиксирует suppressed_by_cancel; опубликованный результат не откатывается. Потеря ответа и повтор reconcile возвращают тот же receipt/follow-up id. Эти правила одинаковы для step_merged, step_empty_squash и reconcile_reachable.

Время. Локальные turn/tool/wall/daemon\_lost сроки используют активные monotonic часы, которые не идут во время сна владельца: Windows `QueryUnbiasedInterruptTime`, Linux `CLOCK_MONOTONIC`. Сон и гибернация не списывают Task wall-бюджет и не увеличивают silence/deadline counters; после пробуждения runtime сверяет сохранённые observations и продолжает остаток. Remote provider time, Grant/JWT expiry, cron и retention используют UTC, а не локальное monotonic-время. Store сохраняет накопленное локальное активное время и UTC expiry отдельно; детали — [runtime.md](runtime.md) и [operations.md](operations.md).

Группы состояний в таблице: АГЕНТ = claimed, running, checking, review, queued; РАБОЧИЕ = АГЕНТ и integrating; НЕФИНАЛЬНЫЕ = ready, РАБОЧИЕ и held. «=» — состояние не меняется (переход записывается как Stop или Event). «prev» — значение prev\_status. «игнор» — событие принято и записано в Event, состояние не меняется, причина в последней колонке. Строка с gate в режиме owner вместо целевого состояния ведёт в held(gate:\<вид>) и пишет gate\_wait; одобрение выполняет записанный переход. Колонка «Где может прийти» — единственный список допустимых исходных состояний события; вне него событие отклоняется, кроме событий в done/cancelled, которые записываются как проигнорированные.

### События Task

| Событие | Кто порождает | Где может прийти |
| --- | --- | --- |
| `claim` | планировщик | ready |
| `launch_ok` | runtime: харнесс начал первый ход текущей rev; после edit требуется safe-boundary ACK новой rev | claimed |
| `launch_failed` | runtime или supervisor; class = route или other | claimed |
| `claim_ttl` | таймер claim\_ttl | claimed |
| `result_change` | агент: swarm done для kind = change | running |
| `result_no_change` | агент: swarm done --no-change с обоснованием | running |
| `result_report` | агент: swarm done для kind = report | running |
| `cloud_result` | cloud plugin: terminal status всегда закрывает Attempt; immutable result import/SecretScan может быть retried из held(infra) по тому же provider terminal id | running, held |
| `checks_red` | check runner или gitleaks | checking |
| `checks_green` | task controller: все configured required checks passed либо набор явно пуст в текущем workflow | checking |
| `check_infra` | раннер упал или вышел check\_ttl | checking |
| `review_accept` | ревьюер | review |
| `review_reject` | ревьюер | review |
| `review_ttl` | таймер review\_ttl | review |
| `queue_turn` | очередь интегратора | queued |
| `step_merged` | интегратор: IntegrationStep.new_oid (фактический проверенный squash OID) достижим из origin/main | integrating |
| `step_empty_squash` | интегратор: точное дерево Candidate уже есть на origin/main, push не нужен | integrating |
| `step_rebased` | интегратор: новое merge-tree и обязательные checks готовы; атомарная селекция ниже не обнаружила pending cancel/edit/owner_stop | integrating |
| `step_rejected` | интегратор: конфликт или красная проверка после одного повтора | integrating |
| `step_lease_lost` | интегратор: push --force-with-lease отклонён, main сдвинулся | integrating |
| `step_cancelled` | интегратор: planned-шаг отменён либо подтверждён не-main outcome и pending требуют отмены продолжения до main; уже завершённые IntegrationStep остаются done | integrating |
| `step_unknown` | интегратор: исход неизвестен после сверки | integrating |
| `step_unexpected` | интегратор: ответ вне известных классов | integrating |
| `integrate_ttl` | таймер integrate\_ttl | integrating |
| `edit` | task.edit владельца или менеджера | НЕФИНАЛЬНЫЕ |
| `cancel` | swarm cancel владельца | НЕФИНАЛЬНЫЕ |
| `blocked` | агент: swarm blocked \<тип> | running |
| `budget_exhausted` | task controller: исчерпан wall/USD либо неизвестен обязательный расход; ноль свободных attempts после резервирования не прерывает оплаченную попытку | РАБОЧИЕ, held |
| `dep_cancelled` | task controller: зависимость cancelled | ready, held |
| `provider_hold` | supervisor: применимый Hold route/Account, разрешённой замены нет | claimed, running |
| `runtime_died` | supervisor: runtime текущего executor Attempt умер, процессы вышли | claimed, running, checking |
| `resume_failed` | supervisor: Runtime того же executor Attempt не смог возобновиться | running |
| `aux_died` | supervisor: старт или Runtime текущего reviewer/analyst завершился ошибкой; также reviewer не ответил к review_ttl | review, held |
| `held_ttl` | таймер held_ttl | held |
| `fallback_available` | scheduler: структурный Hold и явно настроенный fallback route | held |
| `owner_stop` | владелец: task.stop | НЕФИНАЛЬНЫЕ |
| `owner_resume` | владелец: task.resume | integrating, held |
| `silence` | детектор | running |
| `no_progress` | детектор | running |
| `turn_deadline` | runtime или демон: дедлайн хода | running |
| `tool_deadline` | runtime или демон: дедлайн инструмента | running |
| `gate_approved` | владелец или auto | held |
| `gate_rejected` | владелец | held |
| `unblocked` | владелец или событие: причина blocked снята | held |
| `budget_extended` | Gate budget\_extend: строка Gate с decided\_by = auto (с этапа 3); решение владельца — с этапа 7; auto не выдаётся, если причина — ход с неизвестной ценой | held |
| `dep_resolved` | Gate dependency: зависимость убрана или задача поправлена | held |
| `hold_lifted` | supervisor: Hold снят | held |
| `verdict` | разборщик (Verdict kind = analysis) | held |
| `children_done` | task controller: все текущие children done, зависимости и child rev актуальны | held |
| `child_cancelled` | task controller: дочерняя cancelled | held |
| `reconcile_reachable` | сверка: IntegrationStep.new_oid достижим из origin/main | held |
| `reconcile_absent` | сверка: эффект шага отсутствует на origin/main | held |
| `reconcile_step` | интегратор: источник доказал done/failed текущего не-main шага, чей unknown удерживал Task | held |
| `infra_fixed` | владелец или проба раннера | held |

### Переходы Task

В guards используются два вычисляемых условия, без дополнительных сущностей или автоматов:

- `review_required` для change равно `Task.review || configured_required_checks.is_empty()` по текущему workflow/policy snapshot. No_change всегда требует review, report следует отдельным строкам.
- `cloud_import_allowed` означает running либо held(infra) с `Stop.evidence.operation = cloud_import` и теми же external_ref/terminal_id. Owner stop и другие holds не снимаются результатом импорта. Подтверждённый provider terminal записывается как факт Attempt и закрывает активный слот даже при другом hold; Task transition ждёт снятия соответствующего hold.

`cloud_result.provider_state` использует классы `terminal_ok | terminal_fail | terminal_cancel` из cloud plugin; active/waiting_input не являются cloud_result. Для terminal_ok импорт классифицируется ровно в одно `import_outcome`: unavailable (fetch/immutable readback либо сам scanner завершился инфраструктурной ошибкой), secret_found (сканирование завершилось с finding), ready (immutable import сохранён, scan пройден). Только ready получает `result_class`: change (Task.kind=change, новый commit), no_change (Task.kind=change, явное валидное объяснение и frozen base), report (Task.kind=report, сохранённый валидный payload), missing (Task.kind=change, заявлен change либо результат не заявлен, нет нового commit), invalid (иной kind или некорректный обязательный payload). Невалидный no_change/report не превращается в missing. Это нормализация одного события, не второй lifecycle. Terminal id дедуплицируется; import retry не списывает попытку повторно. Первый cloud slice не реактивирует terminal session: после missing следующий запуск возможен только через обычный analysis/Gate/claim с новым Attempt.

Результат rebase передаёт факты интегратору, а выбор Task event и его применение происходят одной Store-транзакцией с чтением текущих pending. Если remote effect доказанно не было и pending содержит cancel/edit/owner_stop, применяется существующий `step_cancelled`; завершённый rebase IntegrationStep остаётся done. Только иначе допускается `step_rebased`. Поэтому гонка owner command с окончанием rebase не запускает review и не сохраняет reservation после отмены/паузы. При неустановленном исходе sending публикации сначала нужен readback/reconciliation; локальный sending merge_test не является отправкой push. `gate_rejected` применим только к текущему held(gate:<вид>) и совпадающим Gate id/rev/gen/subject/workflow_rev/policy_rev; поздний reject не снимает другой hold.

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| ready | `claim` | все depends в done; область не пересекается с идущими; выбран применимый route без применимого Hold, а Account capacity допускает claim по [routing.md](routing.md); при числовом usd\_left у route известна цена; attempts\_left > 0; wall/USD допускают запуск; обратное давление в норме (определение — [task-controller.md](task-controller.md), «Ход работы»); нет прежнего executor Attempt этой Task со start sending/unknown; все прежние писатели той же Workspace подтверждённо остановлены либо изолированы в quarantine по [daemon.md](daemon.md) | claimed | — (claim с этапа 3) | Одна Store-транзакция: Task → claimed; Attempt n = gen+1 → starting с budget\_charge=reserved, attempts\_left -= 1; Task.gen = n; branch и workflow\_rev; scoped launch intent в command outbox с новым op\_id. Worktree/profile preparation и запуск Runtime выполняются только после COMMIT. У cloud executor branch провайдера забирается в refs/swarm/cloud/\<task>-g\<n> (cloud-agents.md). |
| claimed | `launch_ok` | — | running | — | Attempt → running; budget\_charge reserved → spent либо уже spent после прежнего first\_running, без второго списания; launch\_failures = 0; attempts\_left=0 не останавливает эту попытку |
| claimed | `launch_failed` | класс = route | held(provider) | — | prev = ready; Attempt → lost; n использован; резерв попытки возвращается только при доказанном отсутствии native work; записать структурный Hold и Stop provider\_hold, launch\_failures не растёт; только явный fallback может открыть replace\_executor Gate |
| claimed | `launch_failed` | класс = other; launch\_failures < 3 после этого | ready | — | Attempt → lost; n использован; резерв попытки возвращается только при доказанном отсутствии native work; launch\_failures += 1 |
| claimed | `launch_failed` | класс = other; launch\_failures >= 3 после этого | held(infra) | — | prev = ready; Attempt → lost; Stop launch\_failed; launch\_failures += 1; уведомить владельца |
| claimed | `claim_ttl` | launch\_failures < 3 после этого | ready | — | launch\_failures += 1; отозвать start authority; записать supervisor stop intent для этого Attempt в том же outbox/COMMIT; применить stop_requested, Attempt → stopping; поздний launch отклоняется по состоянию Attempt/op\_id и fencing; исходный op\_id остаётся для readback/reap (см. «Правка во время claim» ниже) |
| claimed | `claim_ttl` | launch\_failures >= 3 после этого | held(infra) | — | prev = ready; launch\_failures += 1; отозвать start authority; записать supervisor stop intent для этого Attempt в том же outbox/COMMIT; применить stop_requested, Attempt → stopping; исходный op\_id остаётся для readback/reap (см. «Правка во время claim» ниже); Stop launch\_failed; уведомить владельца |
| running | `result_change` | kind = change; есть новый коммит текущего generation/Attempt | checking | — | Candidate {rev, gen, base = merge-base с origin/main, tree, commit}; пишет task controller |
| running | `result_change` | kind = change; нового коммита нет, false\_done < 2 после этого | = | — | Stop false\_done, steer «коммита нет»; false\_done += 1 |
| running | `result_change` | kind = change; нового коммита нет, false\_done >= 2 после этого | held(analysis) | — | Stop false\_done, action = analysis; ход прерывается, Attempt parked; если attempts\_left = 0 — held(budget), analyst не назначать |
| running | `result_no_change` | kind = change; сохранены неизменяемый payload и замороженный base\_oid | checking | — | записать Task.result {kind=no\_change, base\_oid, tree, payload\_digest, evidence\_ref} и check intents с тем же subject\_key; Candidate не создавать; исполнить весь configured required set на base\_oid |
| running | `result_report` | kind = report; review = true | review | — | ReviewSubject report с digest сохранённого payload; Candidate не создаётся |
| running | `result_report` | kind = report; review = false | done | accept\_review | приёмка отчёта по Gate; Candidate не создаётся |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = change | checking | — | закрыть terminal Attempt/slot; Candidate {rev, gen, base, tree, commit, source = vendor} по frozen OID и check intents; повтор import не создаёт executor |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = no\_change | checking | — | закрыть terminal Attempt/slot; Task.result с frozen base/tree/payload/evidence и check intents; Candidate не создавать; ReviewSubject появится после checks |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = report | review | — | закрыть terminal Attempt/slot; ReviewSubject report с digest сохранённого payload; cloud report всегда проходит ревью независимо от review policy |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = missing; attempts\_left > 0 | held(analysis) | — | закрыть terminal Attempt/slot; false\_done += 1 один раз по terminal id; Stop false\_done; анализ получает безопасный результат и исходное задание; terminal session не реактивировать |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = missing; attempts\_left = 0 | held(budget) | — | закрыть terminal Attempt/slot; false\_done += 1 один раз по terminal id; Stop false\_done и budget; analyst не назначать |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = invalid; attempts\_left > 0 | held(analysis) | — | закрыть terminal Attempt/slot; Stop invalid\_result\_kind без false\_done/attempt charge; packet содержит исходный запрос и безопасные метаданные |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = invalid; attempts\_left = 0 | held(budget) | — | закрыть terminal Attempt/slot; Stop invalid\_result\_kind без false\_done/attempt charge; analyst не назначать |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = unavailable | held(infra) | — | закрыть terminal Attempt/slot; prev = running; Stop infra evidence {operation=cloud\_import, external\_ref, terminal\_id, terminal\_state, error}; только bounded backoff read-only import/scan retry по held\_ttl/infra\_fixed, без нового executor или LLM |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = secret\_found | held(blocked:secret\_scan) | — | закрыть terminal Attempt/slot; Stop blocked:secret\_scan, безопасный finding, prev = ready; Candidate не принимать; owner cleanup/policy decision и успешный scan до unblocked/new claim |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_fail/terminal\_cancel; attempts\_left > 0 | held(analysis) | — | закрыть terminal Attempt/slot; Stop cloud\_terminal\_failed без false\_done; provider outcome не считать owner cancel |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_fail/terminal\_cancel; attempts\_left = 0 | held(budget) | — | закрыть terminal Attempt/slot; Stop cloud\_terminal\_failed; analyst не назначать |
| checking | `checks_red` | false\_done < 2 после этого; executor Attempt = parked, budget\_charge=spent и session подтверждена | running | — | Stop false\_done; false\_done += 1; scoped resume того же gen/id не требует свободной попытки, но проверяет wall/USD; findings идут после ACK, без секретов |
| checking | `checks_red` | false\_done < 2 после этого; attempts\_left > 0; нет подтверждённой resumable session (включая terminal cloud Attempt) | ready | — | Stop false\_done; false\_done += 1; передать safe CheckRun findings и subject как context следующему bounded Attempt; terminal Attempt не возобновлять |
| checking | `checks_red` | false\_done < 2 после этого; attempts\_left = 0; нет подтверждённой resumable session | held(budget) | — | Stop false\_done; false\_done += 1; prev=ready; сохранить findings; новый executor/analyst не назначать |
| checking | `checks_red` | false\_done >= 2 после этого; attempts\_left > 0 | held(analysis) | — | Stop false\_done, action = analysis; ход прерывается; если Attempt живой — park; analyst получает CheckRun evidence |
| checking | `checks_red` | false\_done >= 2 после этого; attempts\_left = 0 | held(budget) | — | Stop false\_done; сохранить findings; analyst не назначать |
| checking | `checks_green` | результат = no\_change | review | — | создать ReviewSubject из frozen Task.result и итоговых CheckRun refs либо явного пустого required set/workflow\_rev; обязательное отдельное ревью независимо от review policy |
| checking | `checks_green` | результат = change; review\_required = true | review | — | все обязательные CheckRun passed на Candidate.commit либо сохранён пустой required set/workflow\_rev без фиктивного CheckRun; создать ReviewSubject |
| checking | `checks_green` | результат = change; review\_required = false | queued | — | непустой required set, все обязательные CheckRun passed на Candidate.commit; queue\_ticket = Event.seq первой постановки |
| checking | `check_infra` | CheckRun.error_retries < 2 после этого | = | — | новый CheckRun; повтор на том же subject\_key для change или no\_change |
| checking | `check_infra` | CheckRun.error_retries >= 2 после этого | held(infra) | — | Stop infra; владелец получает уведомление |
| review | `review_reject` | Task.children пуст; review\_rejects < 3 после этого; executor Attempt = parked с budget\_charge=spent и подтверждённой resumable session; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | running | — | Verdict записан; очистить queue\_ticket/reservation; reviewer Attempt → stopping; scoped resume executor не требует свободной попытки, но ждёт его wall-резерв и проверяет wall/USD; замечания executor после ACK |
| review | `review_reject` | Task.children пуст; review\_rejects < 3 после этого; attempts\_left > 0; нет подтверждённой resumable session; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | ready | — | Verdict записан; очистить queue\_ticket/reservation; reviewer Attempt → stopping; следующий executor запускается новым bounded Attempt/gen с передачей замечаний |
| review | `review_reject` | Task.children пуст; review\_rejects < 3 после этого; attempts\_left = 0; нет подтверждённой resumable session; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | held(budget) | — | Verdict записан; reviewer Attempt → stopping; prev=ready; сохранить замечания; новый executor или analyst ждёт продления бюджета |
| review | `review_reject` | Task.children непуст; review\_rejects < 3 после этого; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | held(children) | — | Verdict записан; reviewer Attempt → stopping; parent не возобновляет executor, уведомить о явном manager replan |
| review | `review_reject` | Task.children пуст; review\_rejects >= 3 после этого; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | held(analysis) | — | Verdict записан; очистить queue\_ticket/reservation; reviewer Attempt → stopping, Stop review\_rejected; если attempts\_left = 0 — held(budget), analyst не назначать |
| review | `review_reject` | Task.children непуст; review\_rejects >= 3 после этого; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | held(analysis) | — | Verdict записан; reviewer Attempt → stopping, Stop review\_rejected; analysis проверяет исходный запрос и child outcomes; не запускать parent executor |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = code\_candidate; kind = change; result != no\_change; queue\_ticket пуст | queued | accept\_review | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; если Gate auto, queue\_ticket = Event.seq первой постановки; при owner Gate запись ticket ждёт gate\_approved |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = code\_candidate; kind = change; result != no\_change; queue\_ticket непуст | queued | accept\_review | Verdict записан; при Gate auto сохранить исходный queue\_ticket; если Gate owner, held(gate:accept\_review) очищает ticket/reservation, одобрение вернёт в хвост с новым ticket; reviewer Attempt → stopping |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = report при kind = report или no\_change при result = no\_change; если parent aggregate, reviewer != split\_by\_attempt\_id | done | accept\_review | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; report родителя закрывает только после проверки исходного запроса/критериев; child completion alone не done |
| review | `review_ttl` | aux\_restarts < 3 после этого | = | — | aux\_restarts += 1; сбросить queue\_ticket и отпустить ограниченную rebase-review reservation; старый reviewer отзывается и останавливается; новый reviewer attempt\_id назначается на том же ReviewSubject после admission; поздний Verdict старого id отклоняется |
| review | `review_ttl` | aux\_restarts >= 3 после этого | held(infra) | — | prev = review; aux\_restarts += 1; очистить queue\_ticket/reservation; старый reviewer отзывается и останавливается; новый attempt\_id не назначать до infra\_fixed; Stop aux\_failed; уведомить владельца |
| review | `aux_died` | aux\_restarts < 3 после этого | = | — | aux\_restarts += 1; очистить queue\_ticket/reservation; reviewer Attempt → lost; новый reviewer назначается на том же ReviewSubject после admission |
| review | `aux_died` | aux\_restarts >= 3 после этого | held(infra) | — | prev = review; aux\_restarts += 1; очистить queue\_ticket/reservation; reviewer Attempt → lost; Stop aux\_failed; уведомить владельца |
| queued | `queue_turn` | — | integrating | merge | сохранить queue\_ticket; IntegrationStep planned; перед отправкой читать актуальный origin, строить merge-tree и заново проверять новое дерево; конфликт/красная проверка дают step\_rejected |
| integrating | `step_merged` | pending содержит cancel | done | — | merged\_oid = фактический проверенный IntegrationStep.new_oid; очистить queue\_ticket; follow-up не создавать, pending edit завершить suppressed_by_cancel; сообщить, что опубликованный merge не откатывается; pending снять |
| integrating | `step_merged` | pending не содержит cancel; содержит edit | done | — | merged\_oid = фактический проверенный IntegrationStep.new_oid; очистить queue\_ticket; единственный follow-up по pending_edit_id и правилам отложенной правки; owner\_stop переносится на него; pending снять |
| integrating | `step_merged` | pending не содержит cancel или edit | done | — | merged\_oid = фактический проверенный IntegrationStep.new_oid; очистить queue\_ticket; owner\_stop уведомляется и не откатывает merge; pending снять |
| integrating | `step_empty_squash` | pending содержит cancel | done | — | точное дерево Candidate уже есть на origin/main, required checks/Gates snapshot текущие; сохранить наблюдённый head OID в new\_oid и merged\_oid; follow-up не создавать, pending edit suppressed_by_cancel; очистить ticket/pending; push не выполнять |
| integrating | `step_empty_squash` | pending не содержит cancel; содержит edit | done | — | точное дерево Candidate уже есть на origin/main, required checks/Gates snapshot текущие; сохранить наблюдённый head OID в new\_oid и merged\_oid; единственный follow-up по pending_edit_id, owner\_stop переносится на него; очистить ticket/pending; push не выполнять |
| integrating | `step_empty_squash` | pending не содержит cancel или edit | done | — | точное дерево Candidate уже есть на origin/main, required checks/Gates snapshot текущие; сохранить наблюдённый head OID в new\_oid и merged\_oid; очистить queue\_ticket/pending; owner\_stop уведомляется; push не выполнять |
| integrating | `step_rebased` | pending не содержит cancel/edit/owner\_stop; review\_required = true; accepted Verdict identity совпадает с new base/tree/rev/gen/review policy | queued | — | записать immutable Candidate по свежему base/tree; только при точном совпадении reuse старый Verdict; сохранить исходный queue\_ticket; Gate перед push проверяется заново; pending budget снимается |
| integrating | `step_rebased` | pending не содержит cancel/edit/owner\_stop; review\_required = true; accepted Verdict отсутствует либо его identity отличается от new base/tree/rev/gen/review policy | review | — | записать новый immutable Candidate и результаты checks; старый Verdict/Gate superseded; сохранить queue\_ticket как ограниченную rebase-review reservation до первого review\_ttl; назначить reviewer только после budget/admission, иначе held(budget) без reservation; последующие публикации этого repo ждут до первого review\_ttl, другие repos и исполнители продолжают; push не выполнять |
| integrating | `step_rebased` | pending не содержит cancel/edit/owner\_stop; review\_required = false | queued | — | записать новый immutable Candidate и зелёные checks; сохранить исходный queue\_ticket; старые Gate superseded при смене основания; до следующего push повторно проверить Gate и все допуски; pending budget снимается |
| integrating | `step_rejected` | pending содержит cancel | cancelled | — | внешний эффект не произошёл; очистить queue\_ticket; ветка в archive-ref; остальные pending снимаются |
| integrating | `step_rejected` | pending не содержит cancel; содержит edit и owner\_stop | held(blocked:owner\_stop) | — | очистить queue\_ticket; rev+1; supersede старые Candidate/CheckRun/Verdict/Gate; prev = running; сохранить budget как held\_reason\_before, если он pending |
| integrating | `step_rejected` | pending не содержит cancel; содержит edit; не содержит owner\_stop; budget присутствует | held(budget) | — | очистить queue\_ticket; rev+1; Candidate и допуски superseded; prev = running; применить budget после edit |
| integrating | `step_rejected` | pending не содержит cancel; содержит edit; не содержит owner\_stop и budget; parked executor session проверена и resume разрешён для rev+1 | running | — | очистить queue\_ticket; rev+1; Candidate/CheckRun/Verdict/Gate superseded; записать scoped resume intent текущих gen/attempt_id/session; revision.changed применяется на safe boundary ACK |
| integrating | `step_rejected` | pending не содержит cancel; содержит edit; не содержит owner\_stop и budget; нет проверенной resumable session | ready | — | очистить queue\_ticket; rev+1; Candidate/CheckRun/Verdict/Gate superseded; новый claim запускается обычным bounded Attempt, старый не считается живым |
| integrating | `step_rejected` | pending не содержит cancel или edit; содержит owner\_stop | held(blocked:owner\_stop) | — | очистить queue\_ticket; prev = running; если budget pending, сохранить его как held\_reason\_before; executor не возобновлять |
| integrating | `step_rejected` | pending не содержит cancel, edit или owner\_stop; budget присутствует | held(budget) | — | очистить queue\_ticket; prev = running; Candidate снят; бюджетный hold сохраняется |
| integrating | `step_rejected` | pending не содержит cancel, edit, owner\_stop или budget; parked executor session проверена и resume разрешён | running | — | очистить queue\_ticket; записать scoped resume intent текущего gen/attempt_id/session; Candidate снят; причина агенту доставляется после ACK |
| integrating | `step_rejected` | pending не содержит cancel, edit, owner\_stop или budget; нет проверенной resumable session | ready | — | очистить queue\_ticket; Candidate снят; причина агенту уходит в следующий bounded claim; running без Runtime не допускается |
| integrating | `step_lease_lost` | pending содержит cancel | cancelled | — | очистить queue\_ticket; push fast-forward не выполнен; ветка в archive-ref; остальные pending снимаются |
| integrating | `step_lease_lost` | pending не содержит cancel; содержит edit и owner\_stop | held(blocked:owner\_stop) | — | очистить queue\_ticket; rev+1; старые допуски superseded; prev = running; stop удерживает задачу |
| integrating | `step_lease_lost` | pending не содержит cancel; содержит edit; не содержит owner\_stop; budget присутствует | held(budget) | — | очистить queue\_ticket; rev+1; старые допуски superseded; prev = running; budget применён после edit |
| integrating | `step_lease_lost` | pending не содержит cancel; содержит edit; не содержит owner\_stop и budget; parked executor session проверена и resume разрешён для rev+1 | running | — | очистить queue\_ticket; rev+1; старые допуски superseded; записать scoped resume intent; checks/review заново |
| integrating | `step_lease_lost` | pending не содержит cancel; содержит edit; не содержит owner\_stop и budget; нет проверенной resumable session | ready | — | очистить queue\_ticket; rev+1; старые допуски superseded; checks/review заново на новом bounded Attempt |
| integrating | `step_lease_lost` | pending не содержит cancel/edit; owner\_stop есть | held(blocked:owner\_stop) | — | очистить queue\_ticket; prev = queued; сохранить candidate для повторной очереди после resume; budget снимается |
| integrating | `step_lease_lost` | pending не содержит cancel, edit или owner\_stop | queued | — | очистить старый queue\_ticket и создать новый tail Event.seq; push fast-forward не выполнен, main сдвинулся; кандидат перепроверяется на новом main; budget intent снимается |
| integrating | `step_cancelled` | pending содержит cancel | cancelled | — | очистить queue\_ticket; шаг отменён до внешнего эффекта; остальные pending снимаются |
| integrating | `step_cancelled` | pending не содержит cancel; содержит edit и owner\_stop | held(blocked:owner\_stop) | — | очистить queue\_ticket; rev+1; старые допуски superseded; prev = running; stop удерживает задачу |
| integrating | `step_cancelled` | pending не содержит cancel; содержит edit; не содержит owner\_stop; budget присутствует | held(budget) | — | очистить queue\_ticket; rev+1; старые допуски superseded; prev = running; budget применён после edit |
| integrating | `step_cancelled` | pending не содержит cancel; содержит edit; не содержит owner\_stop и budget; parked executor session проверена и resume разрешён для rev+1 | running | — | очистить queue\_ticket; rev+1; старые допуски superseded; записать scoped resume intent; checks/review заново |
| integrating | `step_cancelled` | pending не содержит cancel; содержит edit; не содержит owner\_stop и budget; нет проверенной resumable session | ready | — | очистить queue\_ticket; rev+1; старые допуски superseded; checks/review заново на новом bounded Attempt |
| integrating | `step_cancelled` | pending не содержит cancel/edit; owner\_stop есть | held(blocked:owner\_stop) | — | очистить queue\_ticket; planned-шаг снимается; prev = queued; budget при наличии сохранён под owner\_stop |
| integrating | `step_cancelled` | pending не содержит cancel/edit/owner\_stop | queued | — | очистить старый ticket, повторная постановка получает новый tail Event.seq; planned-шаг снимается до внешнего эффекта; budget intent снимается |
| integrating | `step_unknown` | — | held(integration\_unknown) | — | очистить queue\_ticket/reservation; pending сохраняется; задача выходит из очереди, источник читается до применения cancel/edit/owner\_stop/budget |
| integrating | `step_unexpected` | — | held(integration\_unexpected) | — | очистить queue\_ticket/reservation; pending сохраняется; решение только после чтения origin и шага |
| integrating | `integrate_ttl` | — | = | — | сверка шага с origin; не удалять pending |
| ready | `owner_stop` | — | held(blocked:owner\_stop) | — | prev = ready; новых claims нет |
| claimed | `owner_stop` | — | held(blocked:owner\_stop) | — | prev = ready; отозвать launch, Attempt → stopping; resume ждёт подтверждения cleanup, затем возвращается в ready |
| running | `owner_stop` | — | held(blocked:owner\_stop) | — | prev = running; прервать на безопасной границе и припарковать executor, сохранить сессию |
| checking | `owner_stop` | — | held(blocked:owner\_stop) | — | prev = checking; CheckRun → superseded, остановить runner |
| review | `owner_stop` | — | held(blocked:owner\_stop) | — | prev = review; очистить queue\_ticket/reservation; отозвать reviewer и stop intent, сохранить ReviewSubject |
| queued | `owner_stop` | — | held(blocked:owner\_stop) | — | prev = queued; очистить queue\_ticket; Candidate остаётся, интегратор не начинает новый шаг |
| integrating | `owner_stop` | — | = | — | pending += owner\_stop; planned step отменяется до внешнего эффекта, sending/unknown сначала читается; подтверждённый merge не отменяется |
| held | `owner_stop` | held\_reason = blocked:owner\_stop | = | — | идемпотентно; не менять prev или underlying reason |
| held | `owner_stop` | held\_reason != blocked:owner\_stop | = | — | Stop.evidence сохраняет прежние held\_reason/held\_reason\_before/prev\_status и source Stop id; held\_reason\_before = текущая held\_reason; выставить blocked:owner\_stop; отозвать и остановить reviewer/analyst; если held integration\_*, добавить pending owner\_stop; только read-only reconcile продолжается |
| ready | `edit` | правка добавляет невыполненные depends | ready | — | rev+1; Task остаётся ready, но claim не пройдёт, пока depends не done; старые Gate superseded |
| ready | `edit` | правка не добавляет невыполненных depends | = | — | rev+1; старые Candidate/CheckRun/Verdict/ReviewSubject/AnalysisSubject/Gate superseded |
| claimed | `edit` | правка не добавляет невыполненных depends | = | — | rev+1; прежние допуски superseded; executor Attempt/gen сохраняются, authorized_rev=rev+1; start intent обрабатывается по правилу «Правка во время claim» ниже. Старый rev не авторизует бизнес-выводы |
| running | `edit` | правка не добавляет невыполненных depends | = | — | rev+1; старые Candidate/CheckRun/Verdict/ReviewSubject/AnalysisSubject/Gate superseded; для текущего executor атомарно обновляется authorized_rev без gen/attempt_id; новый вывод принимается только после safe-boundary ACK и перечитки task.md/context |
| claimed, running | `edit` | правка добавляет невыполненную зависимость | игнор | — | отказ клиенту: сначала остановить или дождаться; правка не применена |
| checking, review, queued | `edit` | parked executor session подтверждена; budget допускает resume | running | — | очистить queue_ticket/reservation; rev+1; Candidate, CheckRun, Verdict, typed subjects и Gate прежней rev superseded; reviewer отозван/stop intent; записать scoped resume intent прежних gen/attempt_id/session и authorized_rev=rev+1; checks/review заново после ACK |
| checking, review, queued | `edit` | нет подтверждённой resumable session либо budget не допускает resume | ready | — | очистить queue_ticket/reservation; rev+1; Candidate, CheckRun, Verdict, typed subjects и Gate прежней rev superseded; reviewer отозван; новый bounded claim выполняет новую ревизию |
| integrating | `edit` | pending_edit_id пуст | = | — | сохранить admission body и pending_edit_id, pending += edit; прежняя rev до исхода шага; второй новый edit получает edit_pending до reducer |
| held | `edit` | held\_reason = blocked:unclear или analysis; parked executor session подтверждена; нет других структурных holds; budget допускает resume | running | — | rev+1; прежние Verdict/subjects/Candidate/CheckRun/Gate superseded; analyst отзывается; записать scoped resume intent того же gen/attempt_id/session с authorized_rev=rev+1; checks/review заново после ACK |
| held | `edit` | held\_reason = blocked:unclear или analysis; нет подтверждённой resumable session или budget не допускает resume | ready | — | rev+1; прежние Verdict/subjects/Candidate/CheckRun/Gate superseded; analyst отзывается; новый bounded claim делает обновлённую работу; structural holds из других причин сохраняются |
| held | `edit` | held\_reason = gate:claim | ready | — | rev+1; старый Gate superseded; все прежние допуски и subjects отозваны; новое claim проходит текущие dependency/route/Hold/capacity условия |
| held | `edit` | held\_reason = gate:accept\_review или gate:merge или gate:replace\_executor или gate:analysis\_verdict; parked executor session подтверждена; остальные допуски актуальны | running | — | очистить queue_ticket/reservation; rev+1; прежние Gate/Verdict/subjects/Candidate/CheckRun superseded; записать scoped resume intent того же gen/attempt_id/session с authorized_rev=rev+1; checks/review выполняются заново |
| held | `edit` | held\_reason = gate:accept\_review или gate:merge или gate:replace\_executor или gate:analysis\_verdict; нет подтверждённой resumable session либо другое ограничение не снято | ready | — | очистить queue_ticket/reservation; rev+1; прежние Gate/Verdict/subjects/Candidate/CheckRun superseded; Gate edit не снимает provider/auth/budget/infra/dependency/owner\_stop; новую работу запускает bounded claim после снятия всех Holds |
| held | `edit` | held\_reason = integration\_* или owner\_stop с underlying integration\_*; pending_edit_id пуст | = | — | сохранить admission body и pending_edit_id, pending += edit; второй новый edit получает edit_pending до reducer; применять только после доказанного исхода шага |
| held | `edit` | held\_reason = blocked:owner\_stop или budget или provider или infra или dependency или children или gate:budget\_extend; underlying integration\_* отсутствует | = | — | rev+1; старые Candidate/CheckRun/Verdict/subjects/Gate superseded; сохранить текущий hold и его evidence; edit не снимает owner/auth/provider/budget/infra/dependency/children block |
| held | `edit` | другие held\_reason | = | — | rev+1; прежние допуски superseded; сохранить причину и revision.changed, бизнес-выводы только после ACK новой rev |
| ready, claimed, running, checking, review, queued | `cancel` | — | cancelled | — | Attempt → stopping (из starting и parked тоже), ветка в archive-ref; открытые дочерние Task получают cancel; Hold-резерв, остаток бюджета и открытые Gate освобождаются после cleanup |
| held | `cancel` | held\_reason = integration\_* или owner\_stop с underlying integration\_* | = | — | pending += cancel; не закрывать Task до authoritative origin reconcile и terminal sender evidence |
| held | `cancel` | held\_reason не integration\_* и не owner\_stop с underlying integration\_* | cancelled | — | Attempt → stopping (из starting и parked тоже), ветка в archive-ref; открытые дочерние Task получают cancel; Hold-резерв, остаток бюджета и открытые Gate освобождаются после cleanup |
| integrating | `cancel` | — | = | — | pending += cancel; применяется после исхода шага |
| running | `blocked` | blocked reason != cant либо cant < 2 после этого | held(blocked:\<тип>) | — | Stop blocked:\<тип>; сессия сохраняется для resume, Attempt parked |
| running | `blocked` | blocked reason = cant; cant >= 2 после этого без новой причины | held(analysis) | — | Stop blocked:cant, action = analysis; Attempt parked; если attempts\_left = 0 — held(budget), analyst не назначать |
| claimed, running, checking, review, queued | `budget_exhausted` | — | held(budget) | — | Stop budget; сохранить prev/subject; отозвать незапущенные start intents; исполняющийся executor доходит до подтверждённой safe boundary в пределах выданного wall-резерва и паркуется, reviewer отзывается и останавливается; новый платный ход не разрешён |
| held | `budget_exhausted` | held\_reason = analysis | held(budget) | — | held\_reason\_before=analysis; сохранить AnalysisSubject; analyst отозвать и остановить; учесть фактический elapsed/usage, новый analyst не назначать |
| held | `budget_exhausted` | held\_reason != analysis | = | — | записать расход и Stop budget; существующий hold, особенно owner\_stop, не снимать; следующая попытка/возврат заново проверит wall/USD и бюджет новой роли |
| integrating | `budget_exhausted` | — | = | — | pending += budget; после исхода шага — held(budget), если продолжение требует новой/возобновляемой работы; сохранить её target/subject для budget\_extended; queued/done не требуют нового Attempt, для них pending budget снимается |
| ready | `dep_cancelled` | — | held(dependency) | dependency | Gate dependency: при dependency = "auto" — decided\_by = auto, задача ждёт dep\_resolved без запроса владельца; при owner — Gate владельцу |
| held | `dep_cancelled` | — | = | — | записать изменившийся dependency fact; сохранить нынешний hold/prev; после его снятия общий допуск снова проверит depends; owner stop/provider/budget не затираются |
| claimed | `provider_hold` | структурированный Hold, применимый к текущему route/Account | held(provider) | — | prev = ready; Attempt → stopping; n использован; launch\_failures не растёт; owner уведомлён, fallback только через explicit Gate |
| running | `provider_hold` | — | held(provider) | — | ход прерывается, сессия сохраняется, Attempt parked; другой аккаунт сам не выбирается (раздел 7 [↗](routing.md)) |
| claimed | `runtime_died` | launch\_failures < 3 после этого | ready | — | launch\_failures += 1; Attempt → lost; n использован, budget не списан |
| claimed | `runtime_died` | launch\_failures >= 3 после этого | held(infra) | — | launch\_failures += 1; prev = ready; Attempt → lost; Stop launch\_failed; уведомить владельца |
| running | `runtime_died` | restarts\_10min < 3 после этого | = | — | Stop harness\_died с кодом выхода; resume той же сессии тем же Attempt (lost → starting → running), новый Runtime |
| running | `runtime_died` | restarts\_10min >= 3 после этого | held(analysis) | — | Stop restart\_limit; route получает Hold cooldown; Attempt остаётся lost; если attempts\_left = 0 — held(budget), analyst не назначать |
| running | `resume_failed` | class = route | held(provider) | — | записать структурный Hold с областью по routing; Attempt → lost; Stop route\_unavailable; явный fallback возможен только через replace\_executor Gate |
| running | `resume_failed` | class = other; launch\_failures < 3 после этого | = | — | launch\_failures += 1; Attempt → lost; supervisor повторяет resume с bounded backoff, бизнес-результаты не принимаются до running |
| running | `resume_failed` | class = other; launch\_failures >= 3 после этого | held(infra) | — | launch\_failures += 1; prev = running; Attempt → lost; Stop launch\_failed; уведомить владельца |
| checking | `runtime_died` | — | = | — | Attempt → lost (runtime\_unreachable), процессы подтверждённо вышли; при возврате в running — resumed (тот же n) |
| running | `silence` | silence < 2 после этого | = | — | Stop silence, action = ping |
| running | `silence` | silence = 2 после этого | = | — | Stop silence, action = interrupt, затем resume |
| running | `silence` | silence >= 3 после этого | held(analysis) | — | Stop silence, action = analysis; ход прерывается, Attempt parked; если attempts\_left = 0 — held(budget), analyst не назначать |
| running | `no_progress` | no\_progress\_turns >= 15 и <= 15 после этого; no\_progress < 2 после этого; F/K известны и неизменны | = | — | Stop no\_progress, action = steer; сигнал выдаётся один раз после 15 завершённых ходов без прогресса |
| running | `no_progress` | no\_progress\_turns >= 16 после этого; no\_progress >= 2 после этого; после steer F/K всё ещё известны и неизменны, Candidate/report не появился | held(analysis) | — | Stop no\_progress, action = analysis; ход прерывается, Attempt parked; если attempts\_left = 0 — held(budget), analyst не назначать |
| running | `turn_deadline` | turn\_deadlines < 2 после этого | = | — | Stop turn\_deadline, action = interrupt, затем resume с сообщением |
| running | `turn_deadline` | turn\_deadlines >= 2 после этого | held(analysis) | — | Stop turn\_deadline, action = analysis; ход прерывается, Attempt parked; если attempts\_left = 0 — held(budget), analyst не назначать |
| running | `tool_deadline` | tool\_deadlines < 2 после этого | = | — | Stop tool\_deadline: группа процессов инструмента снимается, агент получает сообщение |
| running | `tool_deadline` | tool\_deadlines >= 2 после этого | held(analysis) | — | Stop tool\_deadline, action = analysis; ход прерывается, Attempt parked; если attempts\_left = 0 — held(budget), analyst не назначать |
| held | `gate_approved` | held\_reason = gate:\<вид>; Gate id/rev/gen/subject/workflow\_rev/policy\_rev совпадают с gate\_wait и текущими revisions Task; повторно выполнены применимые условия этого вида Gate из таблицы ниже и guard его target; owner\_stop отсутствует | gate\_wait | — | Gate и Task transition фиксируются одной транзакцией; approval не обходит новое ограничение и не требует артефактов будущего этапа; replace\_executor после confirmed stop/quarantine разрешает новый gen через bounded claim; accept\_review после owner wait ставит accepted Candidate в хвост с новым queue\_ticket |
| held | `gate_approved` | Gate id/rev/gen/subject/workflow\_rev/policy\_rev устарели относительно gate\_wait или текущих Task/config revisions | = | — | Gate → superseded; Task не меняется; повторно рассчитать разрешение на свежем основании |
| integrating | `owner_resume` | pending содержит owner\_stop | = | — | убрать только pending owner\_stop; шаг не отменять и не повторять; sending/unknown разрешается по IntegrationStep протоколу |
| held | `owner_resume` | held\_reason = integration\_*; pending содержит owner\_stop | = | — | убрать pending owner\_stop; продолжить только read-only reconcile до authoritative исхода |
| held | `owner_resume` | held\_reason = blocked:owner\_stop; held\_reason\_before непуст | held | — | восстановить prior hold tuple из Stop.evidence (включая прежний held\_reason\_before, например analysis под budget); бюджет, revision и outcomes не откатывать; если underlying integration, убрать pending owner\_stop и продолжить только reconcile; если underlying analysis, назначить analyst только после свежего budget/admission; исходный Hold/Gate требует собственного события |
| held | `owner_resume` | held\_reason = blocked:owner\_stop; held\_reason\_before пуст; стоп подтверждён | prev | — | resume возвращает к prev; claimed сводится к ready; при prev=queued выдать новый tail queue\_ticket; при prev=running тот же Attempt resume только с подтверждённой session и scoped intent, иначе ready; checking создаёт новый CheckRun; review назначает reviewer на том же subject без reservation |
| held | `owner_resume` | held\_reason != blocked:owner\_stop; нет pending owner\_stop при integration\_* | игнор | — | task.resume не снимает provider/auth, budget, infra, dependency, Gate или другой Hold; требуется соответствующее событие |
| held | `fallback_available` | held\_reason = provider; применимый Hold структурный; fallback явно разрешён в текущих routes; старый writer подтверждён stopped или quarantined | ready | replace\_executor | Stop route\_unavailable; пакет передачи; Gate хранит rev/gen/subject и выбранный route\_binding; auto пишет decided\_by=auto и переводит в ready без owner wait, owner сохраняет held(gate:replace\_executor) с target=ready; новый bounded claim повторно проверяет route и бюджет; analyst не назначается |
| held | `held_ttl` | — | = | — | напомнить владельцу; integration_* повторно читают origin, cloud terminal import ref повторяет только fetch/SecretScan; иные holds только перепроверяются своим владельцем; само событие не снимает Hold; analyst запускается только для held(analysis), при attempts\_left > 0 и aux\_restarts < 3 |
| held | `aux_died` | held\_reason = analysis; aux\_restarts < 3 после этого; attempts\_left > 0 | = | — | aux\_restarts += 1; умерший analyst → lost; назначить нового analyst на том же AnalysisSubject; запуск после admission |
| held | `aux_died` | held\_reason = analysis; aux\_restarts < 3 после этого; attempts\_left = 0 | held(budget) | — | aux\_restarts += 1; held\_reason\_before = analysis; analyst не назначать; budget\_extended вернёт в анализ |
| held | `aux_died` | held\_reason = analysis; aux\_restarts >= 3 после этого | = | — | aux\_restarts += 1; не назначать analyst; уведомить владельца |
| held | `aux_died` | held\_reason не analysis | игнор | — | только lifecycle Attempt; не менять Task; integration source reconciliation остаётся авторитетной |
| held | `gate_rejected` | вид claim или budget\_extend | cancelled | — | очистить queue\_ticket/reservation; причина владельца в Stop |
| held | `gate_rejected` | вид accept\_review или merge; parked executor session подтверждена | running | — | очистить queue\_ticket/reservation; Gate не даёт effect; Candidate остаётся для исправления; записать scoped resume intent того же gen/session |
| held | `gate_rejected` | вид accept\_review или merge; нет подтверждённой resumable session | ready | — | очистить queue\_ticket/reservation; Gate не даёт effect; Candidate context передаётся новому bounded Attempt |
| held | `gate_rejected` | вид replace\_executor; underlying held\_reason\_before = provider или route\_unavailable | held(provider) | — | не возобновлять route с активным Hold; старый writer уже остановлен/quarantined; причина отказа в Stop, нужно hold\_lifted или новый явный fallback |
| held | `gate_rejected` | вид replace\_executor; underlying hold сохранён и отличается от provider | held | — | восстановить исходный Hold, не запускать executor; причина отказа в Stop, требуется собственное событие для underlying Hold |
| held | `gate_rejected` | вид dependency | = | — | причина владельца в Stop; задача ждёт dep\_resolved или cancel |
| held | `gate_rejected` | вид analysis\_verdict | held(analysis) | — | вердикт отклонён, нужен другой разборщик |
| held | `unblocked` | held\_reason = blocked:secret\_scan; owner cleanup/policy decision завершены и повторный SecretScan passed; нет других holds | ready | — | сохранить безопасное evidence очистки; старый Candidate не создавать; следующий claim повторно проверяет текущую route/capacity/budget |
| held | `unblocked` | held\_reason = blocked:\<тип>; тип != owner\_stop и secret\_scan | prev | — | ответ владельца доставляется агенту; не обходит другие Hold и проверяет остаток budget до resume |
| held | `budget_extended` | held\_reason = budget; held\_reason\_before = analysis; событие прошло Gate | held(analysis) | — | budget += порция; очистить underlying budget; auto\_extends += 1 только при decided\_by = auto; если attempts\_left > 0, назначить analyst на сохранённый AnalysisSubject |
| held | `budget_extended` | held\_reason = budget; held\_reason\_before пуст; событие прошло Gate | prev | — | budget += порция; auto\_extends += 1 только при decided\_by = auto (решение owner не увеличивает); при auto\_extends >= max\_auto\_extends auto не выдаётся; prev = running — Attempt parked → starting (resume\_requested) |
| held | `dep_resolved` | held\_reason = dependency | ready | — | depends исправлены; если была правка — rev+1 |
| held | `hold_lifted` | held\_reason = provider | prev | — | снять только существующий структурный Hold; возвращаться можно на тот же route, новый route только через fallback Gate |
| held | `infra_fixed` | held\_reason = infra; prev\_status = ready | ready | — | launch\_failures = 0; aux\_restarts = 0; повторный claim проходит свежую проверку |
| held | `infra_fixed` | held\_reason = infra; prev\_status = checking | checking | — | launch\_failures = 0; aux\_restarts = 0; новый CheckRun с error\_retries = 0 на том же subject\_key (change или no\_change) |
| held | `infra_fixed` | held\_reason = infra; prev\_status = review | review | — | launch\_failures = 0; aux\_restarts = 0; назначить нового reviewer на том же ReviewSubject после admission |
| held | `infra_fixed` | held\_reason = infra; provider terminal import ref сохранён | = | — | только read-only fetch/readback повтор того же terminal result; Attempt уже stopped; не resume и не запускать executor/LLM |
| held | `infra_fixed` | held\_reason = infra; prev\_status = running; provider terminal import ref отсутствует | running | — | launch\_failures = 0; aux\_restarts = 0; resume того же executor Attempt только если parked session подтверждена; иначе ready и bounded fresh claim |
| held | `infra_fixed` | held\_reason = analysis; aux\_restarts >= 3; attempts\_left > 0 | = | — | aux\_restarts = 0; назначить нового analyst на тот же AnalysisSubject; не будить executor |
| held | `infra_fixed` | held\_reason = integration\_*; aux\_restarts >= 3 | = | — | aux\_restarts = 0; сверка origin продолжается; analyst не нужен для подтверждения внешнего эффекта |
| held | `verdict` | Task.children непуст; held\_reason = analysis; Verdict != cancel; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | held(children) | analysis\_verdict | сохранить анализ как рекомендацию; analyst Attempt → stopping; уведомить менеджера; только явное manager assignment в пределах бюджета меняет/создаёт children; parent executor не запускается |
| held | `verdict` | Task.children пуст; held\_reason = analysis; Verdict = continue, edit, mark\_hard; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject; executor session подтверждена parked/resumable | running | analysis\_verdict | тот же gen: записать scoped resume intent и дождаться ACK; continue: steer; edit: rev+1 и новая subject; mark\_hard: hard = true; analyst Attempt → stopping |
| held | `verdict` | Task.children пуст; held\_reason = analysis; Verdict = continue, edit, mark\_hard; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject; нет подтверждённой resumable session | ready | analysis\_verdict | сохранить recommendation/context; edit повышает rev и supersede старые subject; analyst Attempt → stopping; следующий запуск — bounded claim нового Attempt |
| held | `verdict` | Task.children пуст; held\_reason = analysis; Verdict = replace или restart\_clean; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | ready | replace\_executor | Gate только разрешает gen+1; после confirmed stop/quarantine обычный claim создаёт bounded новый Attempt; restart\_clean — новая ветка от main, старая в archive-ref; analyst Attempt → stopping |
| held | `verdict` | Task.children пуст; held\_reason = analysis; Verdict = split; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | held(children) | analysis\_verdict | атомарно создать children с parent и новую полную parent definition rev+1 с kind=report/export\_pending, сохранив исходный запрос/критерии/обязательства проверок; Task.kind — проекция этой revision; старые subject/Gate superseded; записать split\_by\_attempt\_id; executor и analyst → stopping; parent executor больше не назначать |
| held | `verdict` | held\_reason = analysis; Verdict = cancel; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | cancelled | analysis\_verdict | ветка и все открытые children в archive-ref/cancelled; analyst Attempt → stopping с outbox intent |
| held | `children_done` | held\_reason = blocked:owner\_stop; held\_reason\_before = children; все актуальные children done и зависимости/ревизии текущие | = | — | записать child outcomes, не формировать/ревьюить parent report пока действует owner-stop; после owner\_resume повторно оценить агрегат и emit children\_done |
| held | `children_done` | held\_reason = children; все актуальные children done и их зависимости/ревизии текущие | review | — | Task controller агрегирует immutable report из исходного запроса, критериев, child outcomes, CheckRun refs и merged OID; не меняет definition.kind без revision и не решает семантическую приёмку; создать ReviewSubject report; назначить reviewer != split\_by\_attempt\_id; review обязателен даже при выключенной обычной policy |
| held | `child_cancelled` | held\_reason = blocked:owner\_stop; held\_reason\_before = children | = | — | записать исход ребёнка и уведомить владельца; после owner\_resume повторно оценить parent dependencies; не завершать parent |
| held | `child_cancelled` | held\_reason = children | = | — | сохранить held(children); записать исход ребёнка и уведомить владельца; не resume parent executor и не подменять child_cancelled на done/dependency |
| held | `reconcile_reachable` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; exact IntegrationStep.new_oid достижим | done | — | merged\_oid = IntegrationStep.new_oid; очистить queue\_ticket; применить единые правила отложенной правки: cancel подавляет follow-up, иначе pending_edit_id создаёт его ровно один раз с переносом owner\_stop; доказанный push не отменяется; pending снять |
| held | `reconcile_step` | held\_reason = integration\_* или owner\_stop с underlying integration\_*; IntegrationStep.step не push_main и не cleanup; текущие step/id/input имеют доказанный done/failed | integrating | — | сохранить исход и все pending; в той же Store-транзакции применить соответствующий завершённый outcome по обычному pipeline, а pending cancel/edit/owner\_stop — через step\_cancelled до любого нового send; effect завершённого шага не повторять; его успех не равен Task done |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal и authoritative origin read показывает expected old OID; pending содержит cancel | cancelled | — | после доказанного отсутствия выполнить cancel; ветка в archive-ref |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel; pending содержит edit и owner\_stop | held(blocked:owner\_stop) | — | применить edit, rev+1, supersede старые допуски; prev = running; budget при наличии сохранить в held\_reason\_before |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel; edit есть; owner\_stop нет; budget есть | held(budget) | — | применить edit, rev+1, supersede старые допуски; prev = running |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel; edit есть; нет owner\_stop и budget; parked executor session подтверждена | running | — | применить edit, rev+1, supersede старые допуски; scoped resume intent прежнего gen/attempt/session; новый rev требует fresh checks/review после ACK |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel; edit есть; нет owner\_stop и budget; нет подтверждённой resumable session | ready | — | применить edit, rev+1, supersede старые допуски; новый bounded claim; старый Attempt не считать живым |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel/edit; owner\_stop есть | held(blocked:owner\_stop) | — | prev = queued; очистить held\_reason\_before, Candidate сохраняется для повторной очереди после resume; pending budget снимается |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel/edit/owner\_stop | queued | — | шаг не дошёл до remote; повторная постановка получает новый хвостовой queue\_ticket и проверяет Candidate на новом main; budget снимается |

Финальные состояния: done и cancelled. События, пришедшие в финальное состояние с корректной привязкой, — игнор с записью Event. Во всех остальных нефинальных состояниях событие вне «Где может прийти» отклоняется как `transition_not_allowed`, без изменения Task и связанных сущностей. Некорректные или устаревшие rev/gen/attempt_id отклоняются до таблицы и не становятся переходами или счетчиками. `hard` — флаг после 3 замен: любой следующий Stop с action = analysis идёт к разборщику другой семьи моделей, бюджет продлевается только через budget\_extend в режиме owner.

### Fencing и scoped outbox команд Runtime

Неизменная идентичность Attempt — (`attempt_id`, `task_id`, `role`, `n`); для executor `n = Task.gen`. `authorized_rev` — изменяемая привязка разрешённой ревизии, а не часть идентичности Attempt. Принятая правка Task атомарно повышает `Task.rev` и `Attempt.authorized_rev` для текущего executor и сохраняет gen и attempt_id. Resume запускает новый Runtime с тем же Attempt. Замена executor создаёт новый Attempt с `n = Task.gen + 1` только после подтверждённой остановки прежнего владельца Worktree или его помещения в quarantine. У одной Task есть не больше одного текущего авторизованного Attempt каждой роли; отозванные, останавливаемые и orphan Attempts остаются отдельными записями. Отозванный local Attempt занимает Workspace до подтверждённого выхода процесса; пометка orphan сама по себе слот не освобождает. Remote session занимает квоту аккаунта до подтверждения терминального состояния провайдером. Одновременно в `running` может быть только один Runtime на Workspace.

Каждая команда или бизнес-ответ участника несёт аутентифицированные `task_id`, `rev`, `gen`, `attempt_id` и `op_id`. Store сверяет их с текущим назначением до таблицы переходов: executor должен совпадать с `Task.gen`, `Task.rev` и `Attempt.authorized_rev`; reviewer/analyst — с текущим назначением своей роли, ревизией и поколением. Runtime подтверждает новую ревизию только после безопасной границы: старый native turn завершён или остановлен и drained, затем Runtime перечитал task.md/context, применил `revision.changed` и отправил ACK. Новые бизнес-выводы принимаются только после этого ACK. Запоздалый вывод старого turn сохраняет старые rev и evidence и отклоняется как superseded; его нельзя переотметить новой ревизией.

Любой переход Task в `review` или `held(analysis)` — единое атомарное назначение роли: в одной Store-транзакции записываются переход Task, неизменяемый subject/evidence, новое текущее назначение соответствующей роли с новым `attempt_id` и `authorized_rev`, резерв единицы attempts_left и scoped start intent в outbox. Для review назначаются reviewer и текущий `ReviewSubject`; для held(analysis) — analyst и `AnalysisSubject` с пакетом разбора. Это правило относится ко всем входящим строкам канонической таблицы, в том числе result_no_change, result_report, checks_green, эскалациям детектора и review_reject. Budget/admission проверяются до назначения любой роли и start intent. Если бюджет не позволяет новый reviewer, сохраняются ReviewSubject и prev_status=review, Task переходит в held(budget), ticket/reservation очищаются; budget_extended вернёт задачу в review. Если он не позволяет analyst, сохраняются AnalysisSubject и held_reason_before=analysis, Task переходит в held(budget), analyst не назначается. Новый Attempt нельзя создать без свободной единицы; после её резервирования attempts_left=0 не отменяет его запуск. Зарезервированная capacity не заменяет бюджет. `review_ttl` тем же протоколом отзывает прежнее назначение и создаёт новое на прежнем subject; TTL продлевается только вместе с успешной фиксацией назначения/start intent. Фактический запуск начинается после admission, выдачи wall-резерва, разрешения прежнего Runtime той же Workspace и проверки max_live/account quota; если прежний Attempt stopping/orphan остаётся, он учитывается при квоте и расходе. Одна текущая авторизация роли не означает, что старый процесс исчез.

Attempt хранит `budget_charge = reserved | spent | released` и `route_binding = {route_id, routes_rev, harness, verified_version, model, account_id, process_profile_id, process_profile_rev}`. Резерв attempts_left уменьшается атомарно при создании; первый доказанный native running превращает reserved в spent, а доказанное окончательное завершение Attempt без native work — в released с однократным возвратом. Отсутствие эффекта у superseded start op_id при edit не освобождает резерв, если та же транзакция сохраняет авторизацию Attempt и заменяющий start intent. Это правило применяется ко всем исходам launch_failed/claim_ttl/aux_died/stop, а не только к успешной строке launch_ok. Timeout/unknown не являются доказательством отсутствия работы. Resume spent Attempt единицу не расходует. Полный учёт elapsed/usage и резерв в launch/resume intent — [task-controller.md](task-controller.md#цель-не-бросается-но-платные-попытки-конечны). Поздний аутентифицированный receipt исходной операции может установить расход или освобождение резерва без возвращения бизнес-полномочий.

route_binding неизменяем на протяжении Attempt; routes_rev показывает происхождение, не делает все edits маршрутов причиной отзыва. Новый start/resume и Gate claim/replace проверяют текущую применимость выбранного binding и explicit fallback, а Hold/capacity читают живыми. Замена harness/account/model/profile под прежним route_id не переназначает нативную сессию; для изменённого binding нужен новый Attempt через обычный допуск замены. После replace_executor следующий claim использует именно одобренный Gate.route_binding; если он уже неприменим, сначала пересчитывается Gate, другой route не подставляется молча. Уже running Attempt не отменяется самой config edit. Правка постороннего route не снимает допуск Candidate/review/merge; подробности — [routing.md](routing.md).

Verdict несёт `author_attempt_id` и subject. Review Verdict принимается только от текущего reviewer и при равенстве `Verdict.review_subject = Task.review_subject`: typed `code_candidate` включает Candidate {task_id, rev, gen, base, tree, commit}, а `report` и `no_change` — digest неизменяемого payload вместе с task_id/rev/gen. Поэтому для report/no_change не требуется и не создаётся Candidate. Analysis Verdict привязан к текущему `AnalysisSubject`, включая digest пакета разбора. События CheckRun, IntegrationStep, Gate и Runtime связываются с собственным id и соответствующими rev/gen.

При edit текущий Attempt отзывается от старой ревизии для бизнес-команд, но остаётся адресуемым на отдельном supervisor lifecycle канале. Store атомарно повышает `Task.rev` и `authorized_rev`, supersede-ит Verdict и непереданные старые command intents, сохраняет sending/unknown intents с исходными op_id и readback-обязанностью. Для существующего Runtime создаётся `revision.changed` с новым контекстом; при неизвестном start она создаётся после подтверждения Runtime для текущей rev. Заведомо неотправленный start заменяется по правилу ниже и уже несёт новую rev. Старый Runtime должен безопасно завершить или остановить и drained текущий turn, перечитать task.md/context и подтвердить новую ревизию до следующего хода. Его старые turn outputs остаются привязаны к старой rev.

Даже отозванный Attempt принимает supervisor stop intent и может отправить аутентифицированное `stop_confirmed`/`confirmed_gone` для совпадающих attempt_id/runtime_id/op_id; Такие факты принимаются независимо от authorized_rev только для исходной записанной операции: они уточняют Attempt/Workspace cleanup, Delivery receipt или фактический budget расход, но не принимают Task result, quality counters или Verdict. Повтор op_id с тем же digest возвращает прежний результат; тот же id с другим смыслом отклоняется. Событие Task `runtime_died` относится только к executor Runtime; гибель reviewer или analyst меняет только их Attempt на lost, а Task остаётся в review/held до TTL, повтора или следующего действительного результата. Принятые review/analysis Verdict и review timeout в той же транзакции переводят соответствующий role Attempt через `stop_requested`, отзывают бизнес-разрешение и создают stop intent; запоздалый бизнес-результат уже не пройдёт fencing. Переход Task в done/cancelled отзывает все бизнес-разрешения и записывает stop intents.

Scoped outbox нужен только для команд Runtime, порождённых переходом Task; это не общий outbox произвольных внешних эффектов. В той же транзакции, что и переход, Store записывает intent с `op_id`, task_id, rev, gen, attempt_id, операцией и её адресатом. У claim в этой транзакции появляются Task → claimed, Attempt → starting и launch intent; подготовка профиля/Worktree и запуск выполняются после COMMIT. Только после COMMIT диспетчер публикует intent. После рестарта pending intent можно безопасно опубликовать по тому же op_id; если команда перешла в sending, а подтверждение потеряно, её исход — unknown и перед продолжением требуется сверка. Повтор неизвестного stop/resume/interrupt или другой команды, способной начать новый эффект, не выполняется вслепую.

#### Правка во время claim

Edit в `claimed` не создаёт Attempt, gen или reservation заново. Если outbox start intent ещё в `planned` и точно не отправлялся, Store помечает этот неизменный intent superseded и в той же транзакции создаёт новый start intent с отдельным op_id и текущей rev для той же Attempt/gen. Старые op_id/digest/payload не переписываются; существующий Account-capacity reservation, `Attempt.budget_charge`, wall/USD reservation и первоначальный claim deadline сохраняются, edit его не продлевает.

Если start уже `sending` или `unknown`, нового start нет до readback точного прежнего op_id, завершения отправителя и доказанного отсутствия эффекта. Подтверждённое отсутствие до первоначального deadline разрешает новый op_id той же Attempt/gen; unknown остаётся под существующей политикой readback/reap. Если readback подтверждает, что Runtime уже создан, его start receipt устанавливает только Attempt/runtime identity и accounting. Task остаётся `claimed`; Runtime применяет `revision.changed` на safe boundary, и только после ACK начинает бизнес-ход по текущей rev, который даёт `launch_ok`. Старый receipt или turn output не авторизует старую rev и не удовлетворяет этому `launch_ok`.

Если первоначальный claim deadline истёк до разрешения unknown, `claim_ttl` отзывает Attempt/start authority и переводит его в существующий stopping/readback/reap путь. Readback и `claim_ttl` сериализуются Store: если timeout зафиксирован первым, поздний receipt не оживляет Attempt. Ни quarantine сам по себе, ни unknown start не допускают новый claim; после доказанного отсутствия старого start и cleanup либо подтверждённой остановки старого писателя/изоляции в quarantine с доказанной Workspace isolation может пройти обычный новый claim с gen+1. Пока старый start/runtime не reconciled, новый start не отправляется.

`CounterObservation` — внутренняя durable-команда task controller, не отдельный бизнес-переход Task. Для завершённого turn idempotency key — (`attempt_id`, `runtime_id`, `native_turn_id`); для Stop hook — (`attempt_id`, `runtime_id`, `hook_event_id`). Digest является сохранённым содержимым observation, отдельным от ключа. Store возвращает тот же outcome для повтора ключа с тем же digest и отклоняет `id_conflict` для того же ключа с иным digest. Observation сохраняет исходные task_id/rev/gen и runtime sequence; replay не переотмечает его текущей rev. Допустимые ещё не принятые observations из runtime journal replay-ятся в порядке runtime sequence ровно один раз; turn, привязанный к прежней rev или отозванному Attempt, не обновляет счётчики. В одной Store-транзакции записываются observation, снимок и изменения `no_progress_turns`/`no_progress`/`stop_blocks`, а при пороге — derived `no_progress` transition, Stop и соответствующий scoped outbox intent.

Hook получает block только после решения Store COMMIT. При недоступном Store он fail-open/continue; runtime journal может fsync-ить только неизменяемое observation (key, digest, исходные rev/gen/runtime sequence), не block/решение. После reconnect Store принимает observation ровно один раз после обычного fencing и сам решает, допустимо ли применить его к текущему Attempt/rev; replay старого observation не воспроизводит устаревший block и не создаёт вторую FSM. Сброс и увеличение no-progress используют только известные F/K: неизвестный или неполный снимок не доказывает ни прогресс, ни отсутствие прогресса и не изменяет эти серии. `stop_blocks` обнуляется только когда известны и одновременно изменились оба F и K.

`provider_hint` — информационная причина Stop/Event для текстовой или неструктурированной ошибки провайдера: `action = none`, без перехода Task и без смены route. Только структурированный Hold, применимый к route/Account, порождает `provider_hold`; для running он ведёт в held(provider). Обычный сигнал застоя идёт по уже определённому detector в held(analysis), а решение владельца или analyst — по существующим Gate/Verdict.

### Счётчики Task

Все изменения счётчика и соответствующий Event/Stop фиксируются одной Store-транзакцией. Счётчики, не помеченные иначе, принадлежат Task; каждая серия, которая сбрасывается при gen+1, отмечена явно в таблице. История Stop/Event при этом сохраняется. `no_progress_turns` — серия завершённых ходов без доказанного прогресса; `no_progress` — число выданных событий-эскалаций, это разные поля. Отсутствующий или неполный F/K — неизвестный результат: он не увеличивает и не сбрасывает no-progress.

| Счётчик | Увеличение | Сброс / срок действия | Область |
| --- | --- | --- | --- |
| false\_done | result\_change без нового коммита, checks\_red после результата или cloud\_result класса missing один раз по terminal id | При checks\_green, который принимает результат, и при gen+1 | подряд, executor Task |
| review\_rejects | review\_reject от текущего reviewer Attempt | При review\_accept и при gen+1 | подряд, Candidate/Task |
| launch\_failures | launch\_failed класса other, claim\_ttl, runtime\_died в claimed, resume\_failed класса other | Успешный launch\_ok и infra\_fixed | подряд, executor Task; route/auth/quota Hold не увеличивает |
| aux\_restarts | review\_ttl, aux\_died reviewer/analyst | Вход в новый review/analysis subject и infra\_fixed | текущий auxiliary subject; предел 3 после increment |
| stop\_blocks | Каждый уникальный Stop hook observation, который блокирует завершение хода | Только когда F и K оба известны и изменились; инструмент, resume и косметический diff не сбрасывают | Task |
| replacements | replace или restart\_clean, когда выделен gen+1 | Не сбрасывается | Task lifetime |
| no\_progress\_turns | Каждый уникальный завершённый native turn при том же известном полном F и K и без Candidate/report | Сброс только при доказанном прогрессе (изменились известные F и K или принят Candidate/report) либо gen+1; неизвестное F/K, resume и дубликат event_id не меняют значение | подряд, executor Task |
| no\_progress | Первое derived событие no\_progress после 15 таких ходов; второе — следующий уникальный завершённый ход после steer, если известные F/K всё ещё те же и Candidate/report не появился | Сброс вместе с no\_progress\_turns при доказанном прогрессе или gen+1; неизвестное F/K и дубликат не меняют значение | максимум 2 эскалации на серию |
| silence | Каждый подтверждённый порог тишины: ping, interrupt/resume, analysis | Любое новое событие Runtime или CPU activity завершает серию тишины; resume сам по себе не считается сигналом жизни; сон не увеличивает counter | текущая активная серия тишины |
| restarts\_10min | Подтверждённая смерть Runtime | Учитываются только смерти в скользящем 10-минутном окне по active-monotonic времени; записи старше окна выбывают; сон не считается | Task, sliding active-time window |
| cant | blocked(cant) без новой причины | Иной тип blocked или доказанный прогресс начинает новую серию | подряд, executor Task |
| turn\_deadlines | Каждый turn\_deadline по active-monotonic времени | Не сбрасывается в рамках Task; второй срок — эскалация независимо от gen; сон не списывает срок | Task lifetime |
| tool\_deadlines | Каждый tool\_deadline по active-monotonic времени | Не сбрасывается в рамках Task; второй срок — эскалация независимо от gen; сон не списывает срок | Task lifetime |
| auto\_extends | Автоматическое budget\_extended | Не сбрасывается; ручное продление не увеличивает это поле | Task lifetime |

Для `no_progress` detector считает 15 уникальных завершённых native turns без прогресса до первого события (steer). Следующий уникальный завершённый turn с теми же известными F/K и без нового Candidate/report даёт второе событие (analysis). CounterObservation атомарно дедуплицирует turn/hook, применяет счётчик и при пороге пишет derived Task transition и outbox; дубликат возвращает прежний outcome. Это поясняет две фазы автомата ниже; оно не меняет порог 15 ходов из task-controller.md. Неизвестный F/K не увеличивает и не сбрасывает no-progress.

Если Store доступен, hook сообщает block только после Store COMMIT. Если Store offline, hook fail-open/continue; Runtime может fsync-ить лишь immutable observation в журнал и после reconnect передать её Store. Только Store, применив обычное fencing по исходным rev/gen/attempt/runtime, меняет counters или пишет derived transition. Journal replay не становится решением, не вызывает поздний native block и не заводит вторую lifecycle FSM.

Состояние held хранит источник возврата в `prev_status`: при первом переходе из нефинального состояния в held он равен прежнему статусу; повторное событие в held его не перезаписывает. `prev` допустим только из held и возвращает к этому источнику; переходы, вызванные Gate/Verdict, могут явно перенаправить checking/review/queued в running по правилам таблицы.

Любой возврат к работе, включая `prev` после unblocked/hold_lifted/budget_extended/owner_resume, повторно проверяет текущие scope/dependencies/Holds, режим расхода бюджета и применимость subject. Цель running разрешена только с подтверждённой parked/resumable session, прежним допустимым route_binding и scoped resume intent; spent Attempt не требует свободной attempts_left, но при исчерпанном wall/USD вместо resume выбирается held(budget), prev=running. Пока wall-резерв занят stopping Runtime, intent ждёт подтверждения освобождения; это не основание автоматически докупить бюджет. Terminal/stopped cloud Attempt не возобновляется. Если у текущей rev/gen сохранён ещё не обработанный terminal result, сначала выбирается held(infra) с operation=cloud_import и теми же external_ref/terminal_id: обычный read-only import выдаст cloud_result по таблице, без нового remote job. Иначе без resumable session вместо running выбирается ready для bounded claim. Возврат в claimed также означает ready; checking создаёт runner на том же value subject_key, review назначает reviewer на текущий subject после admission. Это общая часть перехода reducer, а не отдельный автомат возвратов. При отменённом/просроченном subject сначала пересчитываются checks/review по актуальной revision.

Owner stop поверх существующего hold сохраняет в evidence своего Stop только прежний hold tuple (`held_reason, held_reason_before, prev_status, source_stop_id`). Это же правило действует, когда pending owner_stop применяется после исхода интеграции. Resume восстанавливает именно основание ожидания, а не старые Task revision, budget или outcomes: цепочка analysis → budget → owner_stop после resume остаётся budget с ожидающим analysis. Повторный owner_stop идемпотентен и не добавляет вложенность; ранний hold снимается своим событием.

done ставят два пути, и других нет: интегратор по доказательству достижимости фактического проверенного squash OID из IntegrationStep.new_oid либо по `step_empty_squash` с уже существующим проверенным OID (kind = change); `gate accept_review` для kind = report/no_change после typed review. Parent aggregation не done по одному факту child completion: он формирует report ReviewSubject по исходному запросу и получает обычный report review. Разборщик done не ставит.

Разбор всегда идёт через held(analysis): ход исполнителя прерывается и Attempt паркуется до вердикта (после restart\_limit Attempt уже lost и остаётся lost; terminal cloud Attempt stopped), поэтому второго писателя в worktree нет. Для обычной задачи continue/edit/mark\_hard возобновляют тот же Attempt только при проверенной parked session и scoped resume intent; без такой сессии задача возвращается в ready для bounded fresh claim. replace/restart\_clean создают gen+1 через Gate, split оставляет parent held(children); для aggregate parent ни один Verdict не запускает executor. Если attempts\_left = 0 до запуска разборщика, причина held меняется на budget, held_reason_before=analysis и AnalysisSubject сохраняются для budget_extended; разборщик не запускается. Это проверяется в каждой строке, которая ведёт в held(analysis): такой переход вместо held(analysis) даёт held(budget).

Зависимости. depends проверяются на циклы при task.create и task.edit. Зависимость в held — просто ожидание. Правка задачи в done не допускается: продолжение — новая Task с parent.

Этапы настройки Gate. Начиная с этапа 3 workflow/config edits проходят через Store и `export_pending` до side effect; до этапа 7 доступен только auto decision. Полный owner inbox/UI и ручное budget extension входят в этап 7; до этого held(budget) после max\_auto\_extends выходит только по cancel.

### Условия Gate

Виды Gate — закрытый список: claim, accept\_review, merge, replace\_executor, budget\_extend, dependency, analysis\_verdict, cleanup, deploy. Добавление вида — правка спецификации и check.py. Auto и owner проверяют одинаковые условия своего вида; отличие только в источнике решения. При budget_extend guard продолжения проверяется на состоянии после добавления одобренной порции в той же транзакции, а не на прежнем нулевом остатке. Нет общего требования иметь зелёные checks/review, положительный attempts_left или Git base для любого Gate.

| Вид Gate | Условия непосредственно перед его целевым действием |
| --- | --- |
| claim | Текущие definition/scope/depends, route_binding и route policy, Hold/capacity, свободная единица нового Attempt и wall/USD; Candidate и будущие checks/review не требуются |
| replace_executor | Актуальное основание замены, разрешённый route_binding/fallback, подтверждённая остановка/quarantine прежнего writer; Gate разрешает новый claim, который отдельно проверяет его бюджет и capacity |
| budget_extend | Актуальная причина и точная порция продления, предел auto_extends/hard и полномочие решающего; положительный остаток бюджета и будущие checks не требуются |
| accept_review | Текущий immutable result subject и положенный ему Verdict/CheckRun evidence; report не требует Git Candidate, а принятие не запускает новый LLM Attempt |
| merge | Текущий Candidate, base/tree, checks/review и policy, публикационные ресурсы и запреты; LLM-попытки для push не требуются; sending отдельно повторяет эти условия |
| dependency | Точная предлагаемая правка зависимостей, отсутствие циклов и допустимый scope; разрешение правки не означает, что все зависимости уже done |
| analysis_verdict | Текущий AnalysisSubject, назначенный автор и разрешённый verdict; его продолжение отдельно проходит свой допуск нового Attempt/resume/children |
| cleanup | Точный Workspace/archive-ref, подтверждённое отсутствие писателя, retention/cleanup policy и владение путём; Task остаётся done/cancelled, её LLM-бюджет не проверяется |
| deploy | Зарезервирован до отдельного плагина и квалифицированного контракта; в первой волне переходов нет |

cleanup и deploy не ведут Task через held. Cleanup Gate меняет только разрешение шага Workspace archived → removed; отказ сохраняет archive, unknown сохраняет исходный статус Task и требует сверки Workspace/IntegrationStep. Одобрение cleanup не посылает Task.gate_approved в финальную Task.

Смена workflow. Task при claim записывает `workflow_rev` и `policy_rev`. Начиная с этапа 3 команда edit сначала COMMIT-ит новую config revision и `export_pending` в Store, затем экспортирует в work-truth.git; прямое редактирование export не меняет config. Открытая Task берёт текущие revisions на следующем переходе; открытый/одобренный до sending Gate устаревает при изменении любого snapshot и пересчитывается по новой политике. Полный интерактивный owner inbox/UI остаётся этапом 7.

Других правил перехода Verdict нет: смотри канонические строки `held + verdict` выше. Для обычной Task новый gen появляется только после Gate, остановки/quarantine прежнего writer и bounded claim; running без подтверждённой resumable session не создаётся. Integration holds завершаются только по reconcile с terminal sender evidence и authoritative origin read; Verdict не подтверждает/не переигрывает внешний эффект. Aggregate parent Verdict не resume-ит executor. Stop.action — реакция detector/runtime, не исход разбора.

### Жизненные циклы остальных сущностей

Живой Attempt — starting или running. `parked` — не живой и не финальный: native turn завершён/остановлен, процессы вышли, session id и Workspace сохранены; так Task ждёт checks, review, очередь или held. Parked не считается managed running в `max_live`, но Workspace не отдаётся другому Attempt. Remote parked означает `waiting_input`, не terminal: native owner reply можно отправить только поддержанным API с receipt и точным Attempt fence. Remote terminal переводит Attempt в stopped и освобождает provider slot; в terminal Attempt не посылают сообщения ([cloud-agents.md](plugins/cloud-agents.md), [routing.md](routing.md), [runtime.md](runtime.md)). `stopping` не живой, но Workspace остаётся занят до stop confirmation или quarantine. Инвариант: не больше одного Runtime в running на Workspace.

Attempt создаётся в состоянии starting; единственное финальное состояние — stopped. `attempt_id` неизменен всю жизнь Attempt; новый Runtime при resume не создаёт новый Attempt.

#### Переходы Attempt

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| starting | `launch_ok` | — | running | — | Runtime {kind, pid или external\_ref} |
| starting | `launch_failed` | — | lost | — | причина запуска |
| starting | `resume_failed` | это resume того же текущего Attempt, старый Runtime подтверждённо stopped/gone | lost | — | сохранить причину; Task controller применяет bounded launch\_failures, ничего не считать запуском work |
| starting | `stop_requested` | — | stopping | — | отмена во время запуска; runtime, поднявшийся позже, получает отказ по gen |
| running | `runtime_restarted` | attempt_id всё ещё текущий и не отозван | = | — | новый Runtime того же Attempt и того же attempt_id после resume |
| running | `stop_requested` | — | stopping | — | отзыв разрешения записан до запроса |
| running | `runtime_unreachable` | — | lost | — | local: runtime не отвечает; remote: опрос провайдера не удаётся N раз |
| running | `park_confirmed` | Task ушла в checking, review, queued, integrating или held(budget, provider, analysis или blocked:\*); local: native work закончен/прерван и процессы вышли, либо remote: provider ответил waiting\_input (не terminal) | parked | — | id нативной сессии; local Runtime закрыт; remote session сохраняет occupancy до terminal; resume только с explicit scoped intent |
| running, parked | `provider_terminal_result` | remote provider подтвердил terminal state текущей session | stopped | — | закрыть Attempt и освободить provider slot/quota независимо от fetch/scan результата; сохранить terminal id и ещё не обработанный outcome; никаких сообщений в этот Attempt; Task owner stop/иной hold сохраняется |
| stopping | `stop_confirmed` | — | stopped | — | ход закончен, процессы вышли, поток дочитан; remote: провайдер вернул терминальное состояние |
| stopping | `stop_timeout` | — | lost | — | Workspace → quarantine; remote без отмены — сессия помечена orphan |
| parked | `resume_requested` | Task вернулась в running; gen и attempt_id не отозваны; session identity/readback подтверждены; бюджет/route/capacity повторно разрешают запуск | starting | — | новый Runtime, тот же n и attempt_id, запуск с resume-сессией и scoped intent; неудача даёт resume\_failed, не молчаливый stuck |
| parked | `stop_requested` | — | stopping | — | отмена, замена исполнителя, вердикт разбора; local: процессов нет, сверка сразу даёт stop\_confirmed; remote: stop\_confirmed по терминальному состоянию провайдера, без отмены — stop\_timeout и orphan |
| lost | `resume_requested` | старые процессы подтверждённо вышли, сессия та же, gen и attempt_id не отозваны; бюджет/route/capacity повторно разрешают запуск | starting | — | новый Runtime, тот же n и attempt_id; launch\_ok подтверждает running, resume\_failed возвращает lost |
| lost | `resume_failed` | resume уже завершился ошибкой; Attempt всё ещё текущий | = | — | Task controller считает отказ по bounded launch\_failures; retry идёт только с новым resume intent после backoff |
| lost | `confirmed_gone` | — | stopped | — | сверка: процессов нет (local) или провайдер вернул терминальное состояние (remote) |

#### Переходы Delivery

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| stored | `pick` | текущий адресат/scope разрешён, deadline не истёк; owner не требует Attempt | sending | — | runtime пишет sending в свой журнал с fsync до записи в харнесс |
| stored | `stale` | recipient = Attempt и старый rev/gen/attempt\_id либо Attempt уже terminal/stopped | rejected | — | owner recipient не fencing-ится фиктивным Attempt; его scope — owner principal + Envelope.id/digest |
| stored | `deadline` | у сообщения есть deadline, и он прошёл | expired | — | — |
| sending, unknown | `harness_ack` | аутентифицированный runtime/адаптер предъявил native receipt точной Delivery: исходные recipient/rev/gen/attempt\_id, Envelope.id/digest и native operation id совпадают | applied | — | сохранить факт приёма даже после отзыва scope; это квитанция прежней отправки, не новый Task result и не восстановление полномочий Attempt |
| sending, unknown | `scope_revoked` | recipient = Attempt; edit, смена gen или отзыв Attempt сняли допуск исходного scope | unknown | — | сохранить frozen scope и исходный native operation id; инициировать readback, запретить повторную отправку; известный эффект не объявлять отсутствующим |
| sending | `owner_seen_ack` | адресат owner; аутентифицированный owner подтвердил тот же Envelope.id и digest | applied | — | inbox publish/render не является seen; owner receipt не требует attempt\_id, gen или credential Attempt |
| sending | `ack_lost` | — | unknown | — | — |
| sending | `runtime_restarted` | адресат конкретный Attempt | unknown | — | native receipt неизвестен; не повторять до readback; сверять frozen scope прежней отправки, а не авторизацию нового хода |
| sending | `owner_inbox_replayed` | адресат owner; Store сохранил ту же Envelope/Delivery | = | — | daemon restart переотдаёт тот же id/digest; повторная отрисовка не подтверждает seen и не создаёт новую сущность |
| unknown | `owner_seen_ack` | адресат owner; аутентифицированный owner подтвердил тот же Envelope.id и digest | applied | — | сохранить late seen receipt без Attempt/gen |
| unknown | `native_readback_applied` | адресат Attempt; авторитетный readback подтверждает native receipt для frozen scope исходной Delivery | applied | — | записать факт прежней доставки, в том числе после edit/отзыва; Task и полномочия не меняются |
| unknown | `native_readback_absent` | адресат Attempt; источник подтвердил отсутствие эффекта; исходный scope всё ещё разрешён и deadline не истёк; адаптер идемпотентен по Envelope.id | stored | — | повторить только ту же Envelope.id/digest и recipient с новым номером попытки после свежего допуска |
| unknown | `native_readback_absent` | адресат Attempt; источник подтвердил отсутствие эффекта; исходный scope отозван либо deadline истёк | rejected | — | окончательно закрыть прежнюю Delivery с причиной; новый scope не получает старое сообщение автоматически |

Адресат Delivery фиксируется по Envelope.to при первой отправке: owner либо конкретный Attempt; второго Notice автомата нет. Отзыв scope в той же Store-транзакции отклоняет ещё не отправленные stored Delivery через stale и переводит sending/unknown через scope_revoked; терминальные квитанции не переписываются. Проверка позднего receipt сверяет сохранённое намерение и аутентифицированный источник факта, а не только старый credential агента. Старый credential сам по себе не разрешает новый вызов, подмену Envelope или принятие Task.result. У owner receipt нет искусственных rev/gen/attempt\_id, но Envelope остаётся неизменяемой и дедуплицируется по id/digest. Owner inbox delivery считается applied только по явному seen ACK; публикация и отрисовка не равны seen. Ephemeral-сообщения (прогресс, подсказки) в Delivery не входят: они живут в памяти runtime, при переполнении отбрасываются, в Store не пишутся.

#### Переходы IntegrationStep

Поле `step` уже задаёт операцию: merge_test, checks, squash, push_branch, push_main, pr или cleanup ([формат журнала](integrator.md#журнал-интегратора-1)). Sending означает зафиксированный запуск именно этой операции; для push это граница разрешённого remote effect, для merge_test/checks — начало подготовки. Hold/capacity/budget проверяются только для ресурсов текущего шага: исчерпанная LLM-квота не запрещает публикацию уже принятого Candidate. Checks/review ещё не построенного дерева не могут быть предусловием его подготовки.

Cleanup — тот же IntegrationStep, привязанный к конкретному Workspace и его archive-ref после Task done/cancelled. Он не возвращает финальную Task в integrating/held. Gate.subject закрепляет Workspace id, archive-ref/OID и cleanup policy; новое значение policy проверяется перед удалением без изменения Task.definition. При unknown сверяются путь/ownership/archive-ref и исход worker; до доказательства Workspace остаётся archived/quarantine. Успех меняет Workspace на removed, отказ/unknown дают Event и уведомление; reconcile продолжает этот Step без Task.reconcile_step и без удержания очереди публикации репозитория.

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| planned | `send` | step = merge_test/checks/squash; current Task rev/gen/input subject, scope, dependencies и ресурсы подготовки допустимы; pending cancel/edit/owner\_stop отсутствуют | sending | — | COMMIT намерения подготовки до запуска; зафиксировать входной base/tree и command/profile revision; будущие CheckRun/Verdict этого дерева ещё не требуются |
| planned | `send` | step = push_main; final transaction rechecks current Task rev/gen/subject, Gate id + workflow\_rev/policy\_rev, scope, dependencies, publishing Hold/capacity, base, checks, review и отсутствие pending cancel/edit/owner\_stop | sending | — | COMMIT разрешённого old_oid/new_oid до network call; config/policy edit до COMMIT снимает старый Gate; после COMMIT исход устанавливается по remote |
| planned | `send` | step = push_branch/pr; текущие Task rev/gen/subject, target ref/PR и разрешённая policy, scope, SecretScan и publishing ресурсы допустимы; pending cancel/edit/owner\_stop отсутствуют | sending | — | COMMIT намерения до remote call; push_branch не пишет main, pr создаёт/обновляет PR и не сливает его; допуск main отдельно принадлежит push_main |
| planned | `send` | step = cleanup; подтверждены нужный merge/archive-ref, владение Workspace, отсутствие живого/неподтверждённого writer и текущий cleanup Gate | sending | — | COMMIT cleanup intent до вызова workspace; нет права удалять чужой путь или единственную копию несмёрженной работы |
| planned | `pending_cancel` | step != cleanup; в Task pending есть cancel, edit или owner\_stop | cancelled | — | шаг не начат; событие step\_cancelled применяет сохранённые намерения по установленному порядку |
| planned | `cleanup_rejected` | step = cleanup; относящийся к Workspace Gate отклонён | cancelled | — | Workspace остаётся archived; Task done/cancelled не меняется |
| sending | `ok` | исход операции подтверждён её источником | done | — | сохранить receipt/OID по step; только push_main порождает Task step\_merged, другие операции продолжают фиксированный pipeline либо завершают cleanup |
| sending | `rebase_passed` | step = merge_test; main сдвинулся; merge-tree без конфликта; обязательные checks прошли на новом дереве либо configured required set явно пуст | done | — | зафиксировать новый base/tree immutable Candidate; remote effect не выполнялся; текущие pending атомарно выбирают Task step\_cancelled или step\_rebased |
| sending | `empty_squash` | step = squash; candidate.tree = текущий origin/main tree; checks/review и все текущие gates относятся к тому же base/tree/rev/gen/policy | done | — | new\_oid = наблюдённый существующий origin/main head; push не выполнялся; Task получает step\_empty\_squash |
| sending | `rejected_known` | конфликт, красная проверка, lease\_lost | failed | — | класс исхода |
| sending | `no_answer` | — | unknown | — | — |
| unknown | `origin_reachable` | step = push_branch/push_main; new_oid достижим из целевого remote ref | done | — | receipt по фактическому ref; только push_main даёт Task step\_merged |
| unknown | `origin_at_old` | step = push_branch/push_main; sender terminal/no in-flight request; authoritative origin read показывает ожидаемый старый OID | failed | — | доказан not\_sent; после применения pending новый шаг planned только если работа ещё разрешена; второй not\_sent подряд — step\_unexpected |
| unknown | `source_applied` | step = merge_test/checks/squash/pr/cleanup; авторитетный источник подтвердил эффект именно этого step/id/input | done | — | сохранить CheckRun/локальный OID/PR receipt/workspace evidence по виду операции; origin/main не подменяет чужой источник; Task done само по себе не ставить |
| unknown | `source_absent` | step = merge_test/checks/squash/pr/cleanup; исходный worker/request завершён, источник доказал отсутствие эффекта именно этого step/id/input | failed | — | not\_sent; повтор допустим только после применения pending и свежего допуска; отсутствие PR в eventual search не является таким доказательством |
| unknown | `remote_unreadable` | step != cleanup; источник текущего step недоступен или не даёт доказанного исхода | = | — | не повторять effect; через integrate\_ttl — step\_unknown, Task в held(integration\_unknown); отпустить ticket, сохранить pending; имя события охватывает и недоступный локальный readback |
| unknown | `remote_unreadable` | step = cleanup; источник Workspace недоступен или не даёт доказанного исхода | = | — | Task остаётся done/cancelled; Workspace archived/quarantine, Event/уведомление; bounded readback этого Step продолжается без повторного удаления |

Классы исхода шага и переход Task: ok для push_main — step\_merged; остальные ok продолжают фиксированный pipeline. Rebase выбирает step\_rebased/step\_cancelled по текущим pending; проверенный empty_squash — step\_empty\_squash. Conflict/red — step\_rejected; lease\_lost — step\_lease\_lost. Network до sending — backoff; без ответа после sending — unknown и чтение источника соответствующего step, step\_unknown только если сверка не решила. Not\_sent сначала применяет pending; новый шаг допустим лишь после этого, второй not\_sent подряд — step\_unexpected; всё прочее — step\_unexpected. Для cleanup эти Task-события не создаются: каждый исход меняет только Step/Workspace по правилу выше; доказанный not_sent допускает новый cleanup Step после свежего Gate/ownership допуска, неизвестный исход — только readback.

`queue_ticket` — Event.seq первой постановки Candidate в `queued`, а не отдельная очередь. Обычный `queue_turn`, rebase без повторного review и rebase с exact Verdict reuse сохраняют его; `step_lease_lost` освобождает ticket и ставит повторную попытку в хвост с новым Event.seq. Если свежий merge-tree меняет review identity, `step_rebased` возвращает Task в `review` с тем же ticket; это единственная ограниченная reservation головы очереди репозитория, максимум до первого существующего `review_ttl`. До TTL интегратор удерживает следующий publish того же repo, но остальные репозитории и исполнители продолжают работу. `review_accept` до TTL возвращает Candidate с исходным ticket. TTL/aux crash/любой уход в held/owner Gate/edit/reject/cancel/unknown освобождают reservation и очищают ticket; повторная постановка получает новый Event.seq и идёт в хвост. Это не долгий merge lock и не второй queue state machine.

`IntegrationStep.sending` для push устанавливается COMMIT до сетевого вызова и является границей разрешённого remote effect. Изменение workflow/policy, которое COMMIT-ится раньше, делает старый approved Gate неприменимым и требует повторной оценки до send; изменение после этой границы, как и owner stop/cancel после неё, не откатывает внешний эффект и только ждёт reconciliation. У локальной подготовки собственный sending не разрешает последующий push: публикация получает отдельный шаг и свежий допуск.

#### Переходы Gate

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| open | `approve` | gate rev/gen/subject/workflow\_rev/policy\_rev всё ещё текущие; непосредственно перед effect все применимые условия прошли повторную проверку | approved | — | решение и следующий Task transition фиксируются атомарно; кто решил: auto или владелец |
| open | `reject` | — | rejected | — | причина |
| open | `superseded` | новая ревизия, Candidate/subject, gen, workflow\_rev или policy\_rev | superseded | — | — |
| approved | `superseded` | workflow/policy/Task identity changed before IntegrationStep.sending COMMIT | superseded | — | effect ещё не разрешён; переоценить Gate и checks по актуальным revisions |

#### Жизненный цикл CheckRun и Workspace

| Сущность | Состояния | Переходы | Финальные |
| --- | --- | --- | --- |
| CheckRun | queued, running, passed, failed, error, superseded | `subject_key = {task, rev, gen, kind, base, tree, commit, payload_digest?}` — значение полей Candidate либо frozen Task.result no\_change; не ссылка на будущий ReviewSubject. `artifact = subject.commit` (Candidate.commit или frozen base\_oid). `error_retries` начинает с 0 на subject и считает инфраструктурные ошибки этого subject; error (раннер упал или вышел check\_ttl) даёт один новый CheckRun; failed — красная проверка; passed только при исполненной проверке: skipped, 0 собранных тестов, пропуск из-за отсутствующего ключа или зависимости — error; обязательная проверка без CheckRun (MISSING) и с потерянным исходом (UNKNOWN) — тоже error. Пустой configured required set фиксируется отдельно и требует review, а не фиктивный CheckRun. superseded (новая ревизия, subject или gen) — процесс раннера снимается, поздний результат пишет только Event; source = local или ci | passed, failed, error, superseded |
| Workspace | active, quarantine, archived, removed | active → archived (archive-ref) → removed; active → quarantine (остановка не подтверждена); quarantine → archived после сверки; kind = local (worktree) или remote (ветка провайдера, заморожена по OID) | removed |

### Проверка автоматов

Скрипт [check.py](../tools/check.py) читает таблицы из этого файла; таблица событий и переходы остаются единственным списком. Он проверяет имена машин/колонок, объявление каждого события, все разрешённые пары (состояние, событие), отсутствие строк вне «Где», взаимное исключение и покрытие поддержанных числовых/конечных guard-разбиений, `prev`, достижимость состояний, выход из нефинальных состояний, отсутствие исходящих рёбер из финальных, путь к финалу и состав/сброс счётчиков. `prev` разворачивается только к состояниям, из которых Task действительно могла уйти в held; Gate и held targets учитываются в графе отдельно.

Количество состояний, строк переходов и полей counters выводит check.py для проверяемого SHA. Отдельная вручную обновляемая копия этих чисел не задаёт контракт.

Проверка смысла свободного русского текста guard невозможна без ручной спецификации его предиката. Для таких условий скрипт ловит дубликаты, безусловные ветки рядом с условными и повторяющиеся значения известных конечных условий; формальное покрытие проверяется для явных числовых и pending-предикатов. Результат — структурная проверка контракта, не доказательство корректности бизнес-смысла.

На этапе 2, при реализации reducer, его генератор будет сверяться с этой канонической таблицей по полям Из, Событие, Условие и В; колонки Gate и «Что пишется» остаются нормативным текстовым контрактом.

### Stop (причина остановки)

```toml
id = "S-901"
task = "T-42"
attempt_id = "A-3"
reason = "false_done"  # закрытый список ниже
value = 2
action = "analysis"    # none | ping | steer | interrupt | resume | analysis | hold
class = ""             # проекция классификации из Verdict; исходный Stop/Event не переписывается
origin = "detector"    # detector | agent | owner | runtime | supervisor | task_controller | check_runner | integrator | reconcile | provider | review | swarm
evidence = "красные проверки после swarm done, кандидат a1b2"
stderr_tail = ""       # последние 4 КиБ stderr харнесса, если причина в процессе
```

Stop пишет task controller; в колонке «Кто ставит» и в поле origin — источник факта. Классификация из разбора ссылается на Stop и отображается как derived projection, не меняя исходное событие и доказательства. Текст или неструктурированная ошибка провайдера даёт только `provider_hint` с action = none: это информационный Event/Stop без перехода Task или смены route. Переход в held(provider) даёт только `provider_hold` после применимого структурированного Hold route/Account и отсутствия разрешённой замены.

| reason | Кто ставит | action | Переход Task |
| --- | --- | --- | --- |
| false\_done | task controller | steer; на 2-й раз analysis | running или held(analysis) |
| review\_rejected | review | steer; на 3-й раз analysis | running или held(analysis) |
| no\_progress | детектор | steer; на 2-й раз analysis | = или held(analysis) |
| silence | детектор | ping, interrupt, на 3-й раз analysis | = или held(analysis) |
| turn\_deadline | runtime или демон | interrupt, resume; на 2-й раз analysis | = или held(analysis) |
| tool\_deadline | runtime или демон | interrupt инструмента; на 2-й раз analysis | = или held(analysis) |
| harness\_died | supervisor | resume | = (тот же gen) |
| restart\_limit | supervisor: 3 падения за 10 минут | analysis | held(analysis) |
| launch\_failed | supervisor: третья подряд ошибка запуска/resume класса other | hold | held(infra) |
| aux\_failed | supervisor/review TTL: исчерпана серия aux restart | hold | held(infra) или held(analysis) |
| blocked:\<тип> | агент; blocked:permission, blocked:secret\_scan и blocked:owner\_stop — swarm | hold | held(blocked:\<тип>) |
| budget | task controller | hold | held(budget) |
| dependency | task controller | hold | held(dependency) |
| provider\_hint | runtime/classifier: Event `error` с текстом или без structured provider code | none | нет; только Event/Stop, не создаёт Hold и не меняет route |
| provider\_hold | supervisor: применимый структурный Hold route/Account | hold | held(provider) |
| cloud\_terminal\_failed | cloud plugin: terminal state failed/cancelled без owner cancel | analysis | held(analysis) или held(budget) |
| invalid\_result\_kind | task controller: terminal cloud payload не соответствует Task.kind или не имеет обязательного содержимого | analysis | held(analysis) или held(budget), без false\_done |
| route\_unavailable | supervisor: Hold и explicit fallback после доказанной остановки старого writer | hold; Gate replace\_executor | held(gate:replace\_executor) |
| infra | check runner: повторные ошибки runner; supervisor: три launch/resume или aux failures; cloud import: terminal id + read-only retry | hold | held(infra) |
| gate:\<вид> | task controller | hold | held(gate:\<вид>) |
| children | task controller после split | hold | held(children) |
| integration\_unknown | интегратор | hold: сверка sender и origin до доказанного исхода; held\_ttl повторяет readback | held(integration\_unknown) |
| integration\_unexpected | интегратор | hold: сверка sender и origin; решение только по authoritative readback | held(integration\_unexpected) |

Названия действий: none — записать информационную причину без команды; ping — короткое сообщение «ты здесь?» без смены задачи; steer — подсказка в текущий или следующий ход; interrupt — прервать ход, сессия остаётся; resume — продолжить сессию; analysis — остановить исполнителя и поставить задачу разборщику; hold — ждать снятия структурной причины.

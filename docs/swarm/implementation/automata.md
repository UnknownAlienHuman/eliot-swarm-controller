# Контракты задачи и автоматы

> Целевые контракты автоматов, сверенные и уточнённые 02.12.2026. Общая суть — [ARCHITECTURE.md](../ARCHITECTURE.md), связи — [GRAPH.md](../GRAPH.md), навигация — [INDEX.md](../INDEX.md).

**Зачем.** Точные форматы и переходы, на которые опираются контроллеры, runtime и интегратор. Это единственное место, где перечислены события Task, канонические переходы Task, Attempt, Delivery, IntegrationStep и Gate, счётчики и причины остановок. Команда `swarm-dev automata` читает таблицы прямо из этого файла.

**Владеет.** Формат task.md; строка Task в Store; таблица событий Task; переходы Task, Attempt, Delivery, IntegrationStep, Gate; fencing по rev/gen/attempt_id; scoped outbox команд Runtime; счётчики Task и правила их сброса; жизненные циклы CheckRun и Workspace; закрытые списки видов Gate и причин Stop; правила subject для Verdict и времени.

**Input and output.** The Markdown tables define the canonical transitions. `swarm-dev automata` verifies their structure and can compare the implemented Task and Attempt lifecycle rows with the compiled admission reducer. The Task event table defines allowed sources. An event outside its allowed states returns `transition_not_allowed` without changing Task, Attempt, counters or outbox. Final Tasks record late events without changing lifecycle. An allowed event whose guards fail returns `guard_not_satisfied` without effect. The Store rejects stale rev/gen/attempt_id before applying a transition. Agent and command automata have their own contracts.

**Инварианты.**
- Любой эффект Attempt привязан к текущим task_id, rev, gen и attempt_id; результат не текущего Attempt отклоняется до таблицы. claim для Task не в ready отвечает task_busy тоже до таблицы.
- Для каждой пары (состояние, событие) из «Где» есть переход; остальные пары отклоняются общим правилом выше. Финальные Task записывают поздние события в Event и не меняют lifecycle/definition; подтверждённый расход сохраняется за исходным Attempt.
- Условия строк одной пары взаимоисключающие и покрывают допустимые варианты входа; «—» означает единственную безусловную ветвь.
- Любое изменение Task, требующее команды Runtime, атомарно записывает scoped command intent с op_id и текущими task_id/rev/gen/attempt_id. Команда публикуется только после COMMIT; неизвестный исход не повторяется вслепую.
- Живой Attempt — starting или running (parked — не живой, сессия сохранена); не больше одного Runtime в running на Workspace. У каждой роли одно текущее назначение. Отозванный local Attempt занимает Workspace до подтверждённого выхода процесса; пометка orphan сама по себе слот не освобождает. Remote session учитывается в квоте аккаунта до подтверждения терминального состояния провайдером.
- Каждый Task counter имеет одно правило увеличения, область действия и сброса в таблице ниже; добавление counter, события, вида Gate или причины Stop требует правки спецификации и `swarm-dev automata`.

**Зависит от.** [core.md](core.md) (сущности). Читают: [task-controller.md](task-controller.md), [runtime.md](runtime.md), [integrator.md](integrator.md).

**Статус.** Целевые переходы обновлены 02.12.2026. `swarm-dev automata` проверяет структуру и явно поддержанные разбиения условий; совпадение строк не доказывает смысл остальных условий или корректность будущего reducer.

**Неподключённый переход, сверка 09.12.2026.** Строки unblocked ниже остаются целевыми: действующего wire-метода task.unblock и соответствующего входа reducer нет. Owner pause, infra и Gate уже имеют свои способы продолжения. Для подтверждённого локального результата blocked:secret_scan и infra:secret_scan повторная проверка идёт через существующие Task control и CheckRun. Она не открывает текущий результат до подтверждённой чистой квитанции. Analyst, cloud import, publication Gate и потерянная custody не переходят на этот путь; [P9g](../backlog.md#p9-точный-вход-и-восстановление) остаётся открытым.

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
mode = "direct"                     # direct | aggregate; aggregate требует kind=report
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
definition = { rev = 5, source_request = "...", goal = "...", criteria = ["C1: ...", "C2: ..."], required_sources = ["..."], checks = ["..."], scope = ["crates/eliot-store/**"], kind = "change", mode = "direct", review = true, depends = ["T-40"], constraints = ["..."] } # полная неизменяемая ревизия task.md; Store — источник до Git-export
rev = 5
request = "..."               # проекция definition.source_request
scope = ["crates/eliot-store/**"]   # проекция definition.scope; globs для claim
kind = "change"               # проекция definition.kind: change | report
mode = "direct"               # проекция definition.mode: direct | aggregate
review = true                 # проекция definition.review; при создании копируется из [review] enabled, задача может переопределить
prev_status = "running"       # куда вернуться из held
held_reason = ""              # причина из списка Stop, если status = held
gate_wait = { id = "", kind = "", to = "", rev = 0, gen = 0, subject = "", workflow_rev = 0, policy_rev = 0 } # точный переход и полный snapshot разрешения
pending = []                  # отложенные намерения во время шага интегратора: cancel | edit | owner_stop
pending_edit_id = ""          # ссылка на единственную сохранённую admission-команду edit с полным definition; не вторая копия определения
held_reason_before = ""      # прежний hold при owner_stop; снимается только своим событием
gen = 3                       # n текущего Attempt роли executor; у новой Task 0
parent = "T-7"                # родитель: цель или задача, которую разделили
children = []                 # актуальный набор дочерних задач принятого плана
plan_ready = false            # только aggregate: принят непустой план текущей rev, нет незавершённого replanning
plan_pending_id = ""          # ссылка на admission предложения task.plan/split; полное тело хранится там
split_by_attempt_id = ""      # автор принятого плана (manager либо analyst split); исключён из reviewer assignment родителя
queue_ticket = 0              # Store Event.seq первой постановки Candidate в queued; сохраняется при workflow_recheck и на время rebase-review
depends = ["T-40"]
workflow_rev = 12             # ревизия workflow.toml: записывается при claim; после swarm workflow edit открытая Task берёт новую на своём следующем переходе
policy_rev = 7                # ревизия текущей политики проверок/ревью/интеграции; обновляется с workflow_rev на следующем переходе; Gate фиксирует обе revisions
route = "codex/gpt-x/acct-1"   # ссылка; точный route_binding закреплён на Attempt, имя не переназначает живую сессию
branch = "swarm/T-42-g3"
candidate = { rev = 5, gen = 3, base = "c3d4...", tree = "e5f6...", commit = "a1b2...", source = "local" }
result = { kind = "change" }     # no_change хранит frozen base_oid/tree/payload_digest/evidence_ref; report — payload_digest/evidence_ref
review_subject = { kind = "code_candidate", task_id = "T-42", rev = 5, gen = 3, base = "c3d4...", tree = "e5f6...", commit = "a1b2..." } # or report/no_change payload subject below
hard = false
counters = { review_rejects = 0, stop_blocks = 0, replacements = 0, no_progress_turns = 0, no_progress = 0, restarts_10min = 0, cant = 0 }
merged_oid = ""
```

#### План менеджера

`definition.mode=direct` — обычная Task, создаётся в ready. `mode=aggregate` допускает только kind=report и создаётся в held(children) с пустым набором детей и plan_ready=false. Такой родитель не получает executor и не считается выполненным из-за пустого списка. Mode сохраняется при обычном edit; перевод direct → aggregate разрешён только принятым split. Цель остаётся Task, отдельного автомата Goal нет.

manager_start назначает bounded Attempt роли manager на aggregate в held(children). При `[plan] manager = "auto"` (умолчание) его порождает task controller, как назначение reviewer и analyst: при создании цели, после отказа приёмки цели, отмены или смены ревизии ребёнка, edit и после снятия provider/infra/owner stop — пока plan_ready=false и нет текущего manager, pending plan или неизвестного прежнего start/stop. Источник полномочия такого назначения — действующая workflow_rev. `task.manager.start` с expected_rev остаётся явной командой owner либо действующего менеджера проекта и единственным путём при `manager = "owner"`. При `gate.claim = "owner"` только владелец может назначить manager Attempt. Controller фиксирует одно ожидание назначения до проверки route. После возврата Gate в auto незапланированная цель снова доступна controller. Назначение сохраняет task/rev/gen, собственные role n/attempt_id и источник полномочия; для ProjectAssignment это project/manager identity/epoch/revision. Lease проекта не заменяет Attempt и не превращает постоянный чат менеджера в платную Task-попытку. Manager использует обычные route, capacity, launch/readback и stop, работает с контекстом цели (исходный запрос, замечания отклонённой приёмки, исходы детей) и не пишет в Workspace работающего ребёнка. Task.gen не увеличивается. Обычное перепланирование продолжается автоматически.

`task.plan` порождает manager_plan с полным следующим набором детей: сохранённые id/expected_rev, определения новых, соответствие критериям владельца. Непустой набор детей в payload проверяется на scope/роли, зависимости, глубину ≤ 3 и максимум 10 открытых детей. Store сохраняет тело в существующей admission-записи, plan_pending_id и stop intent менеджера одной транзакцией; возвращает accepted_pending. Второе предложение с другим id получает plan_pending, одинаковый id/digest возвращает прежний исход. Дети пока не создаются и средства не передаются.

После подтверждённой остановки и терминальных квитанций controller применяет уже принятое предложение через edit, а не принимает новый ответ от остановленного Attempt. Одна Store-транзакция повторно проверяет parent rev, источник полномочия, child revs и отсутствие owner stop; создаёт child id, их definition/export_pending, повышает parent rev, фиксирует plan_ready=true, split_by_attempt_id автора плана и итог исходного id, очищает plan_pending_id. Повтор не создаёт другой набор детей. Ошибка проверки даёт rejected либо superseded без частичного плана. Accepted proposal не даёт старому Attempt других бизнес-полномочий. При unknown stop или dispatch предложение ждёт readback; нового менеджера и детей нет. Owner stop сохраняет pending, resume только разрешает повторную проверку; cancel, иной edit или отзыв исходного ProjectAssignment делают предложение superseded. Уже принятые дети продолжают собственные Task.

Неизменённого ребёнка можно сохранить в плане работающим: изменение parent rev не перепривязывает его Runtime или receipts. Изменение/исключение ребёнка требует quiescent поддерева без живых/starting/stopping/orphan Attempt, незавершённых checks/integration и unknown effects. Исключённый открытый ребёнок отменяется в той же транзакции; его история и исходный parent остаются в Event. Scope/роли открытых детей должны оставаться внутри нового родителя, иначе вся правка отклоняется с child id. Перенос через task.edit допускается только для нефинального ребёнка с таким же quiescent поддеревом, между двумя aggregate родителями в held(children), без текущего manager или pending plan, с expected_rev ребёнка и обоих родителей. Одна транзакция проверяет отсутствие цикла и пределы дерева, меняет membership, повышает rev ребёнка и обоих родителей, снимает их plan_ready и прежние subjects. Учёт остаётся у исходных Attempts.

До нового назначения manager нужны подтверждённая остановка, действующее назначение и свежий admission. Структурный provider Hold требует снятия Hold либо разрешённого маршрута. Повторное отсутствие плана после доставленного запроса на том же предмете ведёт в разбор. Временный отказ запуска или доставки откладывает назначение на растущую паузу. Stop/edit/cancel отзывают manager; поздние квитанции уточняют только исходный lifecycle и расход.

All-done выпускается только для plan_ready=true, непустого актуального набора детей и при отсутствии manager/pending plan с незавершённым исходом. Controller строит report, независимый reviewer проверяет исходный запрос. Отказ ревью, отмена или смена ревизии ребёнка снимает plan_ready и возвращает цель менеджеру по правилу назначения; сам родитель не начинает исполнение. Reviewer исключает автора текущего плана (либо split), а не только executor детей.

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

`definition` — полный неизменяемый снимок ревизии задачи: исходный запрос, цель, критерии, обязательные источники, проверки, scope, kind, mode, review, depends и ограничения. При применении create/edit Store записывает его вместе с Task и полным payload `export_pending` в одной транзакции; Git получает экспортированную копию после COMMIT и не является единственным хранилищем принятого задания. Поля `request`, `scope`, `kind`, `mode`, `review` и `depends` — индексированные reducer-проекции той же ревизии, а не независимые источники.

#### Отложенная правка определения

При отказе публикации из-за конфигурации Store записывает pending и применяет его в той же транзакции, если нет открытого шага публикации. Шаг может отсутствовать при отказе до начала подготовки. Правило действует и при паузе владельца поверх такого ожидания. Cancel переводит Task в cancelled, обычная очистка Workspace сохраняет ветку в archive-ref. После `swarm task edit` исправленная ревизия возвращается в ready для новой проверки. При активной паузе она ждёт `swarm task resume`. Для незавершённой отправки по-прежнему нужна сверка.

Если исход интеграции ещё не установлен, Task сохраняет прежние definition/rev, на которых отправлен шаг. Admission атомарно сохраняет проверенную команду edit `{id, expected_rev, definition, digest}`, устанавливает pending edit и `pending_edit_id`, возвращает accepted_pending с этим id. Полное тело остаётся в существующей записи admission/control.log; отдельной очереди правок нет. Незавершённая запись не удаляется по семидневному TTL. Новый edit с другим id при непустом pending_edit_id получает `edit_pending {pending_edit_id, rev}` без изменения первого тела; обычные same-id повтор/id_conflict проверяются раньше. Поэтому два клиента с одним expected_rev не перетирают друг друга.

После доказанного исхода одна Store-транзакция применяет pending по приоритету cancel → edit → owner_stop, сохраняет итог исходной edit-команды и очищает pending_edit_id. Если main не изменён, отсутствие cancel позволяет применить сохранённое definition как rev+1 с export_pending и обычными свежими scope/dependency допусками. Если merge/empty_squash уже доказан, исходная Task остаётся done на прежней rev; без cancel создаётся ровно одна follow-up Task с полной принятой definition, parent исходной Task и id, сохранённым в receipt edit. Owner stop переносится на follow-up. При pending cancel follow-up не создаётся, а edit receipt фиксирует suppressed_by_cancel; опубликованный результат не откатывается. Потеря ответа и повтор reconcile возвращают тот же receipt/follow-up id. Эти правила одинаковы для step_merged, step_empty_squash и reconcile_reachable.


Stall detection uses native-event and verified process-family CPU/IO progress under the shared Runtime rule in [runtime.md](runtime.md). Remote provider time, Grant/JWT expiry, cron and retention use UTC.

Группы состояний в таблице: АГЕНТ = claimed, running, checking, review, queued; РАБОЧИЕ = АГЕНТ и integrating; НЕФИНАЛЬНЫЕ = ready, РАБОЧИЕ и held. «=» — состояние не меняется (переход записывается как Stop или Event). «prev» — значение prev\_status. «игнор» — событие принято и записано в Event, состояние не меняется, причина в последней колонке. Строка с gate в режиме owner вместо целевого состояния ведёт в held(gate:\<вид>) и пишет gate\_wait; одобрение выполняет записанный переход. Колонка «Где может прийти» — единственный список допустимых исходных состояний события; вне него событие отклоняется, кроме событий в done/cancelled, которые записываются как проигнорированные.

### События Task

| Событие | Кто порождает | Где может прийти |
| --- | --- | --- |
| `claim` | планировщик | ready |
| `manager_start` | task controller при `[plan] manager = "auto"`; task.manager.start владельца или текущего менеджера проекта | held |
| `manager_plan` | task.plan текущего назначенного manager Attempt | held |
| `launch_ok` | runtime: харнесс начал первый ход текущей rev; после edit требуется safe-boundary ACK новой rev | claimed |
| `launch_failed` | runtime или supervisor; class = route или other | claimed |
| `result_change` | агент: swarm task done для kind = change | running |
| `result_no_change` | агент: swarm task done --no-change с обоснованием | running |
| `result_report` | агент: swarm task done для kind = report | running |
| `result_rejected` | Контроллер подтвердил несовпадение идентичности Workspace или другую постоянную ошибку проверки входных данных | running |
| `continue_false_done` | task controller receives custody proof after a false done | running |
| `report_missing` | The same-session report request ended without a result or was proven undeliverable | running, review |
| `check_outcome_unknown` | check runner lacks proof of a CheckRun outcome | checking |
| `cloud_input` | Exact readback of an active remote executor entering or leaving its input wait | running, held |
| `cloud_result` | cloud plugin: terminal status всегда закрывает Attempt; immutable result import/SecretScan может быть retried из held(infra) по тому же provider terminal id | running, held |
| `cloud_import` | Settle the change Candidate import against the retained terminal receipt | running, held |
| `cloud_terminal_failed` | readback подтвердил отказ или отмену исходной удалённой сессии | running |
| `checks_red` | project check runner or Task result scope verification | checking |
| `secret_scan_finding` | Betterleaks reports a finding for the frozen Git range | checking, held |
| `secret_scan_recovered` | A durable Owner-requested scan passed for that exact local result | held |
| `secret_scan_unavailable` | Betterleaks cannot provide a settled result for the frozen Git range | checking, held |
| `checks_green` | task controller: все configured required checks passed либо набор явно пуст в текущем workflow | checking |
| `check_infra` | раннер упал или вышел check\_ttl | checking |
| `review_accept` | ревьюер | review |
| `review_reject` | ревьюер | review |
| `review_ttl` | истёк срок запуска reviewer до подтверждения первого хода | review |
| `workflow_recheck` | интегратор обнаружил более новую ревизию workflow | queued |
| `queue_turn` | очередь интегратора | queued |
| `step_merged` | интегратор: IntegrationStep.new_oid (фактический проверенный squash OID) достижим из origin/main | integrating |
| `step_empty_squash` | интегратор: точное дерево Candidate уже есть на origin/main, push не нужен | integrating |
| `step_rebased` | интегратор: новое merge-tree и обязательные checks готовы; атомарная селекция ниже не обнаружила pending cancel/edit/owner_stop | integrating |
| `step_rejected` | интегратор: конфликт или подтверждённая красная проверка отдельного кандидата после изоляции сбоя пакета | integrating |
| `step_lease_lost` | интегратор: push --force-with-lease отклонён, main сдвинулся | integrating |
| `step_cancelled` | интегратор: planned-шаг отменён либо подтверждён не-main outcome и pending требуют отмены продолжения до main; уже завершённые IntegrationStep остаются done | integrating |
| `step_unknown` | интегратор: исход неизвестен после сверки | integrating |
| `step_blocked` | Интегратор установил препятствие до публикации либо сверкой доказал отсутствие отправки. | integrating, held |
| `integrate_ttl` | таймер integrate\_ttl | integrating |
| `edit` | task.edit владельца, менеджера или согласованный вердикт edit разборщика | НЕФИНАЛЬНЫЕ |
| `cancel` | swarm task cancel владельца | НЕФИНАЛЬНЫЕ |
| `blocked` | агент: swarm task blocked [текст] | running |
| `dep_cancelled` | task controller: зависимость cancelled | ready, held |
| `provider_hold` | supervisor: подтверждён применимый Hold route/Account | claimed, running |
| `route_wait` | task controller: local refusal of an unsent retained or adopted Start | claimed, running |
| `route_restored` | task controller: the retained route is current and admission permits Start | held |
| `route_provider_wait` | task controller: an existing provider Hold applies after the route becomes current | held |
| `runtime_died` | supervisor: runtime текущего executor Attempt умер, процессы вышли | claimed, running, checking |
| `resume_failed` | supervisor: Runtime того же executor Attempt не смог возобновиться | running |
| `aux_died` | supervisor: старт или Runtime текущего reviewer/analyst/manager завершился ошибкой; также analyst не дал вердикта или manager не дал допустимого плана до deadline | review, held |
| `fallback_available` | scheduler: структурный Hold и явно настроенный fallback route | held |
| `owner_stop` | владелец: task.stop | НЕФИНАЛЬНЫЕ |
| `owner_resume` | владелец: task.resume | integrating, held |
| `native_progress_stalled` | Runtime: native silence and no verified process-family CPU/IO growth for the shared 30-minute window | running |
| `no_progress` | детектор | running |
| `gate_approved` | владелец или auto | held |
| `gate_rejected` | владелец | held |
| `unblocked` | владелец или событие: причина blocked снята | held |
| `dep_resolved` | Gate dependency: зависимость убрана или задача поправлена | held |
| `hold_lifted` | supervisor: Hold снят | held |
| `verdict` | разборщик (Verdict kind = analysis) | held |
| `children_done` | task controller: plan_ready=true, непустой текущий набор children done, зависимости и child rev актуальны, manager и pending plan завершены | held |
| `child_cancelled` | task controller: дочерняя cancelled | held |
| `child_revised` | task controller: ревизия неотменённого ребёнка отличается от принятой в плане | held |
| `reconcile_reachable` | сверка: IntegrationStep.new_oid достижим из origin/main | held |
| `reconcile_absent` | сверка: эффект шага отсутствует на origin/main | held |
| `reconcile_step` | интегратор: источник доказал done/failed текущего не-main шага, чей unknown удерживал Task | held |
| `infra_fixed` | Подтверждение исправления владельцем, успешная сверка причины или срок автоматической пробы временного отказа при закрытой custody и актуальном предмете. | held |

### Переходы Task

Если результат или данные для проверки временно недоступны, Task остаётся в running. Контроллер сохраняет исходный `task.done_submitted` без изменения `done_seq` и без park. Срок для исходной заявки будит только повторное чтение недоступного Git. Повторное чтение, в том числе после перезапуска, использует прежние scope и op ID. Для локального чтения Git признаком зависания служит непрерывный период без прироста CPU и I/O подтверждённого семейства процессов. Пропуск наблюдения сбрасывает этот период. Подтверждённое нарушение scope, новая история main или no-change вне frozen base проходят через `checks_red` после park. Источник и проверка — [карта кода](../code-map.toml) и `swarm-dev ratchet` для структуры переходов.

После паузы повторный одинаковый отказ до создания процесса на том же предмете возвращает исполнителю конкретную ошибку. Неизвестный исход требует сверки. При завершении проверки сравниваются входы, команда, окружение, код выхода и дайджест вывода на разных подачах. При отказе без проверки сравнивается причина отказа новой подачи, а не число вызовов.

В guards используются три вычисляемых условия, без дополнительных сущностей или автоматов:

- `review_required` для change равно `Task.review || configured_required_checks.is_empty()` по текущему workflow/policy snapshot. No_change всегда требует review, report следует отдельным строкам.
- `verdict_carries` — у Task есть accepted Verdict той же rev/gen и review policy; пересборка прошла без конфликта; стабильный patch-id диффа без контекста (`git diff -U0 … | git patch-id --stable`) нового Candidate от нового base равен patch-id проверенного Candidate от его base; набор обязательных проверок непуст и зелёный на новом base/tree. Иначе false, и ревью повторяется: проверяется изменённый патч, а не сдвиг main.
- `cloud_import_allowed` означает running либо held(infra) с `Stop.evidence.operation = cloud_import` и теми же external_ref/terminal_id. Owner stop и другие holds не снимаются результатом импорта. Подтверждённый provider terminal записывается как факт Attempt и закрывает активный слот даже при другом hold; Task transition ждёт снятия соответствующего hold.

`cloud_result.provider_state` использует классы `terminal_ok | terminal_fail | terminal_cancel` из cloud plugin; active/waiting_input не являются cloud_result. Для terminal_ok импорт классифицируется ровно в одно `import_outcome`: unavailable (fetch/immutable readback либо сам scanner завершился инфраструктурной ошибкой), secret_found (сканирование завершилось с finding), ready (immutable import сохранён, scan пройден). Только ready получает `result_class`: change (Task.kind=change, новый commit), no_change (Task.kind=change, явное валидное объяснение и frozen base), report (Task.kind=report, сохранённый валидный payload), missing (Task.kind=change, заявлен change либо результат не заявлен, нет нового commit), invalid (иной kind или некорректный обязательный payload). Невалидный no_change/report не превращается в missing. Это нормализация одного события, не второй lifecycle. Terminal id дедуплицируется; import retry не списывает попытку повторно. Первый cloud slice не реактивирует terminal session: после missing следующий запуск возможен только через обычный analysis/Gate/claim с новым Attempt.

Результат rebase передаёт факты интегратору, а выбор Task event и его применение происходят одной Store-транзакцией с чтением текущих pending. Если remote effect доказанно не было и pending содержит cancel/edit/owner_stop, применяется существующий `step_cancelled`; завершённый rebase IntegrationStep остаётся done. Только иначе допускается `step_rebased`. Поэтому гонка owner command с окончанием rebase не запускает review и не сохраняет reservation после отмены/паузы. При неустановленном исходе sending публикации сначала нужен readback/reconciliation; локальный sending merge_test не является отправкой push. `gate_rejected` применим только к текущему held(gate:<вид>) и совпадающим Gate id/rev/gen/subject/workflow_rev/policy_rev; поздний reject не снимает другой hold.

P7a1 убирает нынешний glob admission между независимыми worktrees в claim, edit, resume и retry. Ниже указан целевой допуск по фактическому Workspace writer; scope по-прежнему ограничивает разрешённые изменения результата. До реализации P7a1 исходный код сохраняет дополнительный glob blocker; совпадение названий reducer rows не доказывает смену этой семантики.

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| held | `manager_start` | held\_reason = children; mode = aggregate; нет текущего manager, pending plan или неизвестного прежнего start/stop; нет неустранённого отказа; действуют полномочия и обычный route/capacity admission | = | — | plan\_ready=false; текущий manager Attempt → starting, собственный n/id, прежний Task.gen; резерв ёмкости и launch intent одной транзакцией |
| held | `manager_plan` | held\_reason = children; mode = aggregate; автор — текущий manager с точными rev/gen/attempt\_id и действующим полномочием; plan\_pending\_id пуст; payload допустим | = | — | Сохранить admission body, plan\_pending\_id, plan\_ready=false; manager → stopping и stop intent; accepted_pending, без детей/перевода средств; применение после drain через edit по контракту плана |
| ready | `claim` | mode = direct; все depends в done; одинаковые scope globs независимых Workspaces не препятствуют claim (P7a1); выбран применимый route без применимого Hold, а Account capacity допускает claim по [routing.md](routing.md); соблюдён резерв свободного места на диске; нет прежнего executor Attempt этой Task со start sending/unknown; все прежние писатели той же Workspace подтверждённо остановлены либо изолированы в quarantine по [daemon.md](daemon.md) <!-- reducer: admitted --> | claimed | — (claim с этапа 3) | Одна Store-транзакция: Task → claimed; Attempt n = gen+1 → starting; Task.gen = n; branch и workflow\_rev; scoped launch intent в command outbox с новым op\_id. Worktree/profile preparation и запуск Runtime выполняются только после COMMIT. У cloud executor branch провайдера забирается в refs/swarm/cloud/\<task>-g\<n> (cloud-agents.md). |
| claimed | `launch_ok` | The first business turn is observed on the current revision <!-- reducer: first_running --> | running | — | Attempt → running |
| claimed | `launch_failed` | класс = route, включая отказ авторизации <!-- reducer: route_failure --> | held(provider) | — | prev = ready; Attempt follows the launch failure custody rows below; n использован; записать структурный Hold и Stop provider\_hold; controller проверяет разрешённые fallback |
| claimed | `launch_failed` | A local route check refused the unsent initial Start <!-- reducer: initial_route_refused_before_dispatch --> | ready | - | Close the absent Attempt and rerun current claim admission. |
| claimed | `launch_failed` | Original start is proven unsent and the claim Gate basis changed <!-- reducer: claim_gate_superseded --> | ready | — | Release the unspent reservation. Recheck claim under current admission before sending a new start. |
| claimed | `launch_failed` | Original start is proven unsent and the replacement authority needs a fresh decision <!-- reducer: replacement_gate_superseded --> | held(gate:replace_executor) | — | Release the unspent reservation and keep the exact prior writer and replacement proposal for a new Gate. |
| claimed | `launch_failed` | класс = other <!-- reducer: infrastructure --> | held(infra) | — | prev = ready; сохранить причину и исходный Start для сверки. После закрытия custody проверить допуск по сроку пробы. Доказанный постоянный отказ ждёт исправления без таймера. |
| running | `result_change` | kind = change; есть новый коммит текущего generation/Attempt against the reserved Workspace base <!-- reducer: committed_diff --> | checking | — | Persist the frozen Task.result, configured CheckRun intent, and executor park intent in one transaction. Stage 4 consumes the frozen result for integration. |
| running | `result_report` | Missing report content, first finding <!-- reducer: missing_report --> | = | — | Запросить park для продолжения с причиной отказа. |
| running | `result_report` | Missing report content, same finding on a new submission <!-- reducer: repeated_missing_report --> | held(analysis) | — | Сохранить факт и запросить park. |
| running | `result_no_change` | kind = change; сохранены неизменяемый payload и замороженный base\_oid | checking | — | записать Task.result {kind=no\_change, base\_oid, tree, payload\_digest, evidence\_ref} и check intents с тем же subject\_key; Candidate не создавать; исполнить весь configured required set на base\_oid |
| running | `result_report` | kind = report; review = true <!-- reducer: review_required --> | review | — | ReviewSubject report с digest сохранённого payload; Candidate не создаётся |
| running | `result_report` | kind = report; review = false <!-- reducer: review_disabled --> | held(gate:accept_review) | — | Persist the digest-bound acceptance Gate and park the executor. TaskWait opens the saved report and offers approval or rejection after Runtime custody settles. |
| running | `result_rejected` | Постоянная ошибка чтения результата, включая `IdentityChanged` <!-- reducer: permanent_observation_error --> | held(infra) | — | После сверки scope, запроса и seq закрыть подачу, записать код и очищенное описание ошибки для владельца и запросить park в одной транзакции. |
| running | `cloud_input` | Current executor's exact provider session is waiting for input <!-- reducer: waiting_for_owner --> | held(blocked:owner) | — | Open the normal Task wait in the observation transaction. Keep the Attempt and its account slot reserved. |
| held | `cloud_input` | The matching session is active again or has exact terminal evidence, and the Task is still held for that session's input <!-- reducer: exact_readback --> | running | — | Close the input wait. Terminal evidence also closes the Attempt and proceeds through the normal cloud result path. |
| running, held | `cloud_import` | Current terminal receipt and clean scan for a change <!-- reducer: import_ready --> | checking | — | Candidate and check intents on the pinned OID |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = no\_change | checking | — | закрыть terminal Attempt/slot; Task.result с frozen base/tree/payload/evidence и check intents; Candidate не создавать; ReviewSubject появится после checks |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = report | review | — | закрыть terminal Attempt/slot; ReviewSubject report с digest сохранённого payload; cloud report всегда проходит ревью независимо от review policy |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = missing | held(analysis) | — | закрыть terminal Attempt/slot; один исход по terminal id; Stop false\_done; анализ получает безопасный результат и исходное задание; terminal session не реактивировать |
| running, held | `cloud_result` | cloud\_import\_allowed; provider\_state = terminal\_ok; import\_outcome = ready; result\_class = invalid | held(analysis) | — | закрыть terminal Attempt/slot; Stop invalid\_result\_kind; packet содержит исходный запрос и безопасные метаданные |
| running, held | `cloud_import` | Current terminal receipt and unavailable readback or scanner <!-- reducer: import_unavailable --> | held(infra:cloud_import) | — | Retain the terminal session, original operation, pinned result identity and bounded retry deadline. |
| running, held | `cloud_import` | Current terminal receipt and scanner finding <!-- reducer: import_secret_found --> | held(blocked:secret_scan) | — | Retain the private pin and safe finding metadata for Owner action. |
| running | `cloud_terminal_failed` | provider\_state = terminal\_fail/terminal\_cancel <!-- reducer: terminal_fail_or_cancel_analysis --> | held(analysis) | — | закрыть terminal Attempt/slot; Stop cloud\_terminal\_failed; provider outcome не считать owner cancel |
| checking | `checks_red` | Новая ошибка, есть подтверждённая сессия <!-- reducer: resumable --> | running | — | Передать ошибку в ту же сессию. |
| checking | `checks_red` | Новая ошибка, нет подтверждённой сессии <!-- reducer: no_session --> | ready | — | Сохранить результат проверки для передачи. |
| checking | `checks_red` | Та же ошибка на новой подаче <!-- reducer: analysis --> | held(analysis) | — | Сохранить доказательства для разбора. |
| checking | `checks_green` | Review required and no compatible Verdict, including no_change and an explicitly empty required set <!-- reducer: review_required --> | review | — | Preserve the frozen result and CheckRun references or the explicit empty set and workflow revision. |
| checking | `checks_green` | Required checks passed and review is disabled with nonempty checks or an exact Verdict carries across the workflow edit <!-- reducer: review_disabled --> | queued | — | Keep the existing queue_ticket or assign the green Event sequence on first entry. |
| checking | `check_infra` | Нет подтверждённого результата проверки | held(infra) | — | Сверить исходную проверку. После подтверждённого выхода и очистки повторить временно недоступную проверку на том же результате по сроку пробы. |
| running | `continue_false_done` | Park proved and a spent Attempt retains its native session <!-- reducer: resumable --> | = | — | Resume that Attempt with the finding for the missing report content. |
| running | `continue_false_done` | No resumable session and attempts remain <!-- reducer: no_session --> | ready | — | Recheck admission for a fresh Attempt. |
| running | `report_missing` | Нет подтверждённого повторного пропуска отчёта <!-- reducer: executor_reassignment --> | ready | — | Record missing_report and stop the executor. Recheck writer custody before the next claim. |
| running | `report_missing` | Новый завершённый ход по доставленному запросу снова без результата <!-- reducer: repeated_omission --> | held(analysis) | — | Остановить исполнителя и сохранить доказательство для разбора. |
| review | `report_missing` | Reviewer did not report after one request <!-- reducer: reviewer_reassignment --> | = | — | Stop the reviewer and release the reservation. After stop proof, [recheck eligible routes](task-controller.md) for this subject. Repeated unsent requests or unanswered follow-ups on all usable paths go to analysis. Its verdict permits recovery on the same profile. |
| checking | `check_outcome_unknown` | Execution cannot be proven, including loss of a running CheckRun at restart <!-- reducer: result_unknown --> | held(infra) | — | Settle the same CheckRun as error and notify the Owner. |
| checking, held | `secret_scan_finding` | Exact frozen scan records a finding <!-- reducer: secret_found --> | held(blocked:secret_scan) | — | Block result or analyst admission and notify the Owner without recording scanner output. |
| checking, held | `secret_scan_unavailable` | Scanner is unavailable or its exact CheckRun lacks a proven outcome <!-- reducer: scanner_unavailable --> | held(infra:secret_scan) | — | Hold admission and send one Owner Envelope with the Betterleaks installation or repair step. |
| held | `secret_scan_recovered` | Current held local result and matching passed retry receipt <!-- reducer: qualified_scan_receipt --> | checking | — | Continue ordinary frozen checks. |
| review | `review_reject` | Task.children пуст; review\_rejects < 3 после этого; executor Attempt = parked с подтверждённой resumable session; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | running | — | Verdict записан; очистить queue\_ticket/reservation; reviewer Attempt → stopping; scoped resume executor проверяет route и capacity; замечания executor после ACK |
| review | `review_reject` | Task.children пуст; review\_rejects < 3 после этого; нет подтверждённой resumable session; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | ready | — | Verdict записан; очистить queue\_ticket/reservation; reviewer Attempt → stopping; следующий executor запускается новым bounded Attempt/gen с передачей замечаний |
| review | `review_reject` | Task.children непуст; review\_rejects < 3 после этого; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | held(children) | — | Verdict записан; plan_ready=false; reviewer Attempt → stopping; parent не возобновляет executor; уведомить владельца; замечания — контекст назначения manager по правилу плана |
| review | `review_reject` | Task.children пуст; review\_rejects >= 3 после этого; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | held(analysis) | — | Verdict записан; очистить queue\_ticket/reservation; reviewer Attempt → stopping, Stop review\_rejected |
| review | `review_reject` | Task.children непуст; review\_rejects >= 3 после этого; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | held(analysis) | — | Verdict записан; plan_ready=false; reviewer Attempt → stopping, Stop review\_rejected; analysis проверяет исходный запрос и child outcomes; не запускать parent executor |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = code\_candidate; kind = change; result != no\_change; queue\_ticket пуст | queued | accept\_review | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; если Gate auto, queue\_ticket = Event.seq первой постановки; при owner Gate запись ticket ждёт gate\_approved |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = code\_candidate; kind = change; result != no\_change; queue\_ticket непуст | queued | accept\_review | Verdict записан; при Gate auto сохранить исходный queue\_ticket; если Gate owner, held(gate:accept\_review) очищает ticket/reservation, одобрение вернёт в хвост с новым ticket; reviewer Attempt → stopping |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = report при kind = report или no\_change при result = no\_change; если parent aggregate, reviewer != split\_by\_attempt\_id; Gate auto | done | accept\_review | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; report родителя закрывает только после проверки исходного запроса/критериев; child completion alone не done |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = report при kind = report или no\_change при result = no\_change; если parent aggregate, reviewer != split\_by\_attempt\_id; Gate owner | held(gate:accept_review) | accept\_review | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; report родителя закрывает только после проверки исходного запроса/критериев и требуемого решения владельца; child completion alone не done |
| review | `review_ttl` | reviewer в starting | = | — | Старый reviewer отзывается и останавливается, reservation снимается. После подтверждения custody новый attempt\_id выбирается по [правилу отсутствующего вердикта](task-controller.md) на том же ReviewSubject. |
| review | `aux_died` | Ошибка запуска вне provider Hold или подтверждён выход Runtime reviewer | = | — | Освободить reservation. После подтверждения custody назначить новый attempt\_id на том же ReviewSubject. Повтор одинакового исхода на каждом доступном маршруте ведёт в analysis. |
| queued | `workflow_recheck` | Ревизия Candidate старше принятой workflow, его автор и последняя попытка остановлены, нет pending <!-- reducer: stale_workflow --> | checking | — | Сохранить queue_ticket, rev, gen и диапазон. Вернуть авторство исполнителю, сохранить применимые CheckRun и назначить только недостающие. Если все доказательства есть, применить checks_green в той же транзакции. См. [допуск интегратора](integrator.md). |
| queued | `queue_turn` | — <!-- reducer: unconditional --> | integrating | merge | сохранить queue\_ticket; для головы создать IntegrationStep planned; остальные участники переходят по queue_turn при общей записи push_main sending |
| integrating | `step_merged` | pending содержит cancel | done | — | merged\_oid = фактический проверенный IntegrationStep.new_oid; очистить queue\_ticket; follow-up не создавать, pending edit завершить suppressed_by_cancel; сообщить, что опубликованный merge не откатывается; pending снять |
| integrating | `step_merged` | pending не содержит cancel; содержит edit | done | — | merged\_oid = фактический проверенный IntegrationStep.new_oid; очистить queue\_ticket; единственный follow-up по pending_edit_id и правилам отложенной правки; owner\_stop переносится на него; pending снять |
| integrating | `step_merged` | pending не содержит cancel или edit | done | — | merged\_oid = фактический проверенный IntegrationStep.new_oid; очистить queue\_ticket; owner\_stop уведомляется и не откатывает merge; pending снять |
| integrating | `step_empty_squash` | pending содержит cancel | done | — | точное дерево Candidate уже есть на origin/main, required checks/Gates snapshot текущие; сохранить наблюдённый head OID в new\_oid и merged\_oid; follow-up не создавать, pending edit suppressed_by_cancel; очистить ticket/pending; push не выполнять |
| integrating | `step_empty_squash` | pending не содержит cancel; содержит edit | done | — | точное дерево Candidate уже есть на origin/main, required checks/Gates snapshot текущие; сохранить наблюдённый head OID в new\_oid и merged\_oid; единственный follow-up по pending_edit_id, owner\_stop переносится на него; очистить ticket/pending; push не выполнять |
| integrating | `step_empty_squash` | pending не содержит cancel или edit | done | — | точное дерево Candidate уже есть на origin/main, required checks/Gates snapshot текущие; сохранить наблюдённый head OID в new\_oid и merged\_oid; очистить queue\_ticket/pending; owner\_stop уведомляется; push не выполнять |
| integrating | `step_rebased` | pending не содержит cancel/edit/owner\_stop; review\_required = true; verdict\_carries = true | queued | — | записать immutable Candidate по свежему base/tree и Event переноса принятого Verdict с patch-id обоих Candidate; сохранить исходный queue\_ticket; одобрение merge переносится на тех же условиях, перед отправкой допуск проверяется заново |
| integrating | `step_rebased` | pending не содержит cancel/edit/owner\_stop; review\_required = true; verdict\_carries = false | review | — | записать новый immutable Candidate и результаты checks; старый Verdict/Gate superseded; сохранить queue\_ticket как ограниченную rebase-review reservation до первого review\_ttl; назначить reviewer только после route/custody admission; готовые queued этого repo продолжают публикацию; push не выполнять |
| integrating | `step_rebased` | pending не содержит cancel/edit/owner\_stop; review\_required = false | queued | — | записать новый immutable Candidate и зелёные checks; сохранить исходный queue\_ticket; старые Gate superseded при смене основания; до следующего push повторно проверить Gate и все допуски |
| integrating | `step_rejected` | pending содержит cancel | cancelled | — | внешний эффект не произошёл; очистить queue\_ticket; ветка в archive-ref; остальные pending снимаются |
| integrating | `step_rejected` | pending не содержит cancel; содержит edit и owner\_stop | held(blocked:owner\_stop) | — | очистить queue\_ticket; rev+1; supersede старые Candidate/CheckRun/Verdict/Gate; prev = running |
| integrating | `step_rejected` | pending не содержит cancel; содержит edit; не содержит owner\_stop; parked executor session проверена и resume разрешён для rev+1 | running | — | очистить queue\_ticket; rev+1; Candidate/CheckRun/Verdict/Gate superseded; сохранить gen/attempt_id/session и передать новую definition как correction input на safe boundary; acknowledged rev меняется только по exact receipt |
| integrating | `step_rejected` | pending не содержит cancel; содержит edit; не содержит owner\_stop; нет проверенной resumable session | ready | — | очистить queue\_ticket; rev+1; Candidate/CheckRun/Verdict/Gate superseded; новый claim запускается обычным bounded Attempt, старый не считается живым |
| integrating | `step_rejected` | pending не содержит cancel или edit; содержит owner\_stop | held(blocked:owner\_stop) | — | очистить queue\_ticket; prev = running; executor не возобновлять |
| integrating | `step_rejected` | pending не содержит cancel, edit, owner\_stop; конфликт с main или красная проверка пересборки; parked executor session проверена и resume разрешён | running | — | очистить queue\_ticket; записать scoped resume intent текущего gen/attempt_id/session; Candidate снят; передать причину отказа, при конфликте — OID main и конфликтующие пути |
| integrating | `step_rejected` | pending не содержит cancel, edit, owner\_stop; нет разрешённой resumable session для этого исхода (при отказе по scope resume запрещён) | ready | — | очистить queue\_ticket и снять Candidate; после подтверждения остановки прежнего writer обычный claim берёт gen+1 и сохраняет работу через Workspace handoff |
| integrating | `step_lease_lost` | pending содержит cancel | cancelled | — | очистить queue\_ticket; push fast-forward не выполнен; ветка в archive-ref; остальные pending снимаются |
| integrating | `step_lease_lost` | pending не содержит cancel; содержит edit и owner\_stop | held(blocked:owner\_stop) | — | очистить queue\_ticket; rev+1; старые допуски superseded; prev = running; stop удерживает задачу |
| integrating | `step_lease_lost` | pending не содержит cancel; содержит edit; не содержит owner\_stop; parked executor session проверена и resume разрешён для rev+1 | running | — | очистить queue\_ticket; rev+1; старые допуски superseded; записать scoped resume intent; checks/review заново |
| integrating | `step_lease_lost` | pending не содержит cancel; содержит edit; не содержит owner\_stop; нет проверенной resumable session | ready | — | очистить queue\_ticket; rev+1; старые допуски superseded; checks/review заново на новом bounded Attempt |
| integrating | `step_lease_lost` | pending не содержит cancel/edit; owner\_stop есть | held(blocked:owner\_stop) | — | очистить queue\_ticket; prev = queued; сохранить candidate для повторной очереди после resume |
| integrating | `step_lease_lost` | pending не содержит cancel, edit или owner\_stop | queued | — | очистить старый queue\_ticket и создать новый tail Event.seq; push fast-forward не выполнен, main сдвинулся; кандидат перепроверяется на новом main |
| integrating | `step_cancelled` | pending содержит cancel | cancelled | — | очистить queue\_ticket; шаг отменён до внешнего эффекта; остальные pending снимаются |
| integrating | `step_cancelled` | pending не содержит cancel; содержит edit и owner\_stop | held(blocked:owner\_stop) | — | очистить queue\_ticket; rev+1; старые допуски superseded; prev = running; stop удерживает задачу |
| integrating | `step_cancelled` | pending не содержит cancel; содержит edit; не содержит owner\_stop; parked executor session проверена и resume разрешён для rev+1 | running | — | очистить queue\_ticket; rev+1; старые допуски superseded; записать scoped resume intent; checks/review заново |
| integrating | `step_cancelled` | pending не содержит cancel; содержит edit; не содержит owner\_stop; нет проверенной resumable session | ready | — | очистить queue\_ticket; rev+1; старые допуски superseded; checks/review заново на новом bounded Attempt |
| integrating | `step_cancelled` | pending не содержит cancel/edit; owner\_stop есть | held(blocked:owner\_stop) | — | очистить queue\_ticket; planned-шаг снимается; prev = queued |
| integrating | `step_cancelled` | pending не содержит cancel/edit/owner\_stop | queued | — | очистить старый ticket, повторная постановка получает новый tail Event.seq; planned-шаг снимается до внешнего эффекта |
| integrating | `step_unknown` | — <!-- reducer: unconditional --> | held(integration\_unknown) | — | очистить queue\_ticket/reservation; pending сохраняется; задача выходит из очереди, источник читается до применения cancel/edit/owner\_stop |
| integrating, held | `step_blocked` | Отправки не было, в том числе по результату сверки <!-- reducer: unconditional --> | held(infra) | — | Применить pending, закрыть Step и освободить ticket. Сохранить срок пробы и проверить допуск после паузы. |
| integrating | `integrate_ttl` | — | = | — | сверка шага с origin; не удалять pending |
| ready, claimed, running, checking, review, queued | `owner_stop` | Owner admits the pause at the current revision <!-- reducer: direct_pause --> | held(blocked:owner_stop) | — | Retain the prior stage and frozen subjects. Revoke an unsent start, read back an unresolved start by its original id, and dispatch a scoped Stop where custody is live. Supersede current Task CheckRuns and clear the publication ticket. |
| integrating | `owner_stop` | — | = | — | pending += owner\_stop; planned step отменяется до внешнего эффекта, sending/unknown сначала читается; подтверждённый merge не отменяется |
| held | `owner_stop` | Owner pause already applies at this revision | игнор | — | Read back the admission and retain the prior hold tuple. |
| held | `owner_stop` | Hold is outside integration custody and has no owner pause <!-- reducer: pause_over_hold --> | held(blocked:owner_stop) | — | Preserve the prior hold tuple in the Stop admission. Stop the current writer through its scoped custody path. An integration-owned Hold defers the pause using the same pending controls as `integrating`. |
| review | `edit` | mode = aggregate | held(children) | — | rev+1; plan_ready=false; старый report/subject/Gate superseded; отозвать reviewer и записать stop intent; новый план — назначением manager по правилу плана, executor не назначать |
| held | `edit` | mode = aggregate <!-- reducer: held_aggregate --> | = | — | rev+1; прежний plan pending superseded, manager/analyst/reviewer отозваны и stop intents записаны; plan_ready=false; вернуть underlying цель в children, сохранив owner_stop/provider/infra/dependency overlay; при применении принятого плана вместо сброса записать его child set, автора и plan_ready=true |
| ready | `edit` | Edit passes definition admission <!-- reducer: ready_edit --> | = | — | Increment rev and supersede prior results, subjects and Gates. A newly added unmet dependency leaves Task ready and blocks the next claim until it is satisfied. |
| claimed | `edit` | правка не добавляет невыполненных depends; same-Workspace writer custody permits the change (P7a1) <!-- reducer: active_edit --> | = | — | rev+1; прежние допуски superseded; executor Attempt/gen сохраняются; start intent обрабатывается по правилу «Правка во время claim» ниже. До exact receipt input текущая acknowledged rev не меняется и бизнес-выводы новой rev не принимаются |
| running | `edit` | правка не добавляет невыполненных depends; same-Workspace writer custody permits the change (P7a1) <!-- reducer: active_edit --> | = | — | rev+1; старые Candidate/CheckRun/Verdict/ReviewSubject/AnalysisSubject/Gate superseded; сохраняются gen/attempt_id/session и credential; обновлённое определение уходит следующим correction input после терминальной квитанции текущего turn, acknowledged rev продвигается только после exact receipt |
| claimed, running | `edit` | правка добавляет невыполненную зависимость | игнор | — | отказ клиенту: сначала остановить или дождаться; правка не применена |
| claimed, running | `edit` | the edit adds no unmet dependency, but conflicts with another active or stopping writer of the same Workspace (P7a1) | игнор | — | refusal to the client in the same transaction: scope_conflict naming the blocking Task; the edit is not applied |
| checking, review, queued | `edit` | mode = direct; parked executor session подтверждена | running | — | очистить queue_ticket/reservation; rev+1; Candidate, CheckRun, Verdict, typed subjects и Gate прежней rev superseded; reviewer отозван/stop intent; сохранить gen/attempt_id/session и доставить новое определение ordinary correction input; checks/review заново после exact receipt |
| checking, review, queued | `edit` | mode = direct; нет подтверждённой resumable session | ready | — | очистить queue_ticket/reservation; rev+1; Candidate, CheckRun, Verdict, typed subjects и Gate прежней rev superseded; reviewer отозван; новый bounded claim выполняет новую ревизию |
| integrating | `edit` | `integration_owned` | = | — | Если pending_edit_id пуст, сохранить admission body и pending_edit_id, pending += edit. До исхода шага сохраняется прежняя rev. Второй новый edit получает edit_pending до reducer. |
| held | `edit` | mode = direct; held\_reason = blocked:unclear, blocked:access, blocked:input, blocked:dependency, blocked:cant или analysis; parked executor session подтверждена; нет других структурных holds <!-- reducer: held_resume --> | running | — | rev+1; прежние Verdict/subjects/Candidate/CheckRun/Gate superseded; analyst отзывается; сохранить gen/attempt_id/session и доставить новое определение ordinary correction input; checks/review заново после exact receipt |
| held | `edit` | mode = direct; held\_reason = blocked:unclear, blocked:access, blocked:input, blocked:dependency, blocked:cant или analysis; нет подтверждённой resumable session <!-- reducer: held_ready --> | ready | — | rev+1; прежние Verdict/subjects/Candidate/CheckRun/Gate superseded; analyst отзывается; новый bounded claim делает обновлённую работу; structural holds из других причин сохраняются |
| held | `edit` | mode = direct; held\_reason = gate:claim <!-- reducer: held_claim_gate --> | ready | — | rev+1; старый Gate superseded; все прежние допуски и subjects отозваны; новое claim проходит текущие dependency/route/Hold/capacity условия |
| held | `edit` | Direct Task waiting for input from the current remote session <!-- reducer: replace_remote_input --> | ready | — | Replace the revision and clear the input wait. Stop the original Attempt through its scoped Runtime intent and retain unproved custody before claiming again. |
| held | `edit` | mode = direct; held\_reason = gate:accept\_review или gate:merge или gate:replace\_executor или gate:analysis\_verdict; parked executor session подтверждена; остальные допуски актуальны <!-- reducer: held_gate_resume --> | running | — | очистить queue_ticket/reservation; rev+1; прежние Gate/Verdict/subjects/Candidate/CheckRun superseded; сохранить gen/attempt_id/session и доставить новое определение как обычный correction input на safe boundary; checks/review выполняются заново после точной квитанции input |
| held | `edit` | mode = direct; held\_reason = gate:accept\_review или gate:merge или gate:replace\_executor или gate:analysis\_verdict; нет подтверждённой resumable session либо другое ограничение не снято <!-- reducer: held_gate_ready --> | ready | — | очистить queue_ticket/reservation; rev+1; прежние Gate/Verdict/subjects/Candidate/CheckRun superseded; Gate edit не снимает provider/auth/infra/dependency/owner\_stop; новую работу запускает bounded claim после снятия всех Holds |
| held | `edit` | mode = direct; held\_reason = integration\_* или owner\_stop с underlying integration\_*; pending_edit_id пуст <!-- reducer: integration_owned --> | = | — | сохранить admission body и pending_edit_id, pending += edit; второй новый edit получает edit_pending до reducer; применять только после доказанного исхода шага |
| held | `edit` | direct Task; pre-fix infra hold records a complete scope finding corrected by the edit; parked executor can resume <!-- reducer: held_legacy_scope_resume --> | running | — | rev+1; supersede prior admissions and resume the same executor at the new revision. |
| held | `edit` | direct Task; pre-fix infra hold records a complete scope finding corrected by the edit; parked executor cannot resume <!-- reducer: held_legacy_scope_ready --> | ready | — | rev+1; supersede prior admissions and require a new bounded claim. |
| held | `edit` | mode = direct; held\_reason = blocked:owner\_stop или provider или infra или dependency или children; underlying integration\_* отсутствует; the legacy scope repair rows do not apply <!-- reducer: held_keep --> | = | — | rev+1; старые Candidate/CheckRun/Verdict/subjects/Gate superseded; сохранить текущий hold и его evidence; edit не снимает owner/auth/provider/infra/dependency/children block |
| held | `edit` | mode = direct; другие held\_reason <!-- reducer: held_other --> | = | — | rev+1; прежние допуски superseded; сохранить причину; если Runtime может продолжить — принять новую rev только по квитанции обычного correction input, иначе оставить hold |
| ready, claimed, running, checking, review, queued | `cancel` | — <!-- reducer: unconditional --> | cancelled | — | Attempt → stopping (из starting и parked тоже), ветка в archive-ref; открытые дочерние Task получают cancel; Hold-резерв и открытые Gate освобождаются после cleanup |
| held | `cancel` | незавершённый шаг публикации требует сверки, включая паузу поверх такого ожидания <!-- reducer: integration_owned --> | = | — | pending += cancel; не закрывать Task до authoritative origin reconcile и terminal sender evidence |
| held | `cancel` | нет открытого шага и неизвестного эффекта, включая завершённый отказ публикации <!-- reducer: outside_integration --> | cancelled | — | При окончательном отказе записать и применить pending cancel в той же транзакции. Attempt → stopping (из starting и parked тоже), ветка в archive-ref; открытые дочерние Task получают cancel; Hold-резерв и открытые Gate освобождаются после cleanup |
| integrating | `cancel` | `integration_owned` | = | — | pending += cancel; применяется после исхода шага |
| running | `blocked` | blocked reason != cant либо cant < 2 после этого <!-- reducer: executor_blocked --> | held | — | held\_reason = blocked:\<тип>. Stop сохраняет текст для владельца. Attempt parked после подтверждения остановки |
| running | `blocked` | blocked reason = cant; cant >= 2 после этого без новой причины <!-- reducer: repeated_cant --> | held(analysis) | — | Stop blocked:cant, action = analysis; Attempt parked |
| ready | `dep_cancelled` | — | held(dependency) | dependency | Gate dependency: при dependency = "auto" — decided\_by = auto, задача ждёт dep\_resolved без запроса владельца; при owner — Gate владельцу |
| held | `dep_cancelled` | — | = | — | записать изменившийся dependency fact; сохранить нынешний hold/prev; после его снятия общий допуск снова проверит depends; owner stop/provider не затираются |
| claimed | `provider_hold` | действующий Hold текущего route/Account: структурный сигнал либо предохранитель маршрута | held(provider) | — | prev = ready; Attempt → stopping; n использован; controller проверяет разрешённые fallback после settlement custody |
| running | `provider_hold` | The current route has an active Hold <!-- reducer: active_route_hold --> | held(provider) | — | Persist the scoped stop before dispatch. Park the same Attempt when custody is confirmed and evaluate allowed fallback. Open the provider wait Envelope when no eligible route remains. |
| running | `route_wait` | Retained start refused locally before dispatch <!-- reducer: retained_start_refused_before_dispatch --> | held | — | Keep the parked session. Name the missing route or changed profile and its Owner action. |
| claimed | `runtime_died` | Подтверждён отказ запуска | held(infra) | — | prev = ready; Attempt → lost; сверить custody и сообщить причину |
| running | `runtime_died` | restarts\_10min < 3 после этого | = | — | Stop harness\_died с кодом выхода; resume той же сессии тем же Attempt (lost → starting → running), новый Runtime |
| running | `runtime_died` | restarts\_10min >= 3 после этого | held(analysis) | — | Stop restart\_limit; route получает Hold cooldown; Attempt остаётся lost |
| running | `resume_failed` | Route failure, including a native authentication refusal <!-- reducer: route_failure --> | held(provider) | — | Record the route Hold and Stop route_unavailable. Settle the Attempt using the resume failure custody rows below. Re-evaluate fallback after custody settles. |
| running | `resume_failed` | class = other <!-- reducer: fresh_session --> | ready | — | Сверить прежний Start и закрыть custody до нового claim. Новая сессия — новая операция. |
| checking | `runtime_died` | — | = | — | Attempt → lost (runtime\_unreachable), процессы подтверждённо вышли; при возврате в running — resumed (тот же n) |
| running | `native_progress_stalled` | Exact Runtime, ExecutionScope and native turn binding are current | = | — | Retain the original turn as unknown; commit an Owner Envelope with native-event age, process-family custody identity and CPU/IO deltas. Keep the source binding for exact late terminal/readback. Do not interrupt, retry an unresolved effect, replace the Attempt or start analysis from this observation alone. |
| running | `no_progress` | no\_progress\_turns >= 15 и <= 15 после этого; no\_progress < 2 после этого; F/K известны и неизменны | = | — | Stop no\_progress, action = steer; сигнал выдаётся один раз после 15 завершённых ходов без прогресса |
| running | `no_progress` | no\_progress\_turns >= 16 после этого; no\_progress >= 2 после этого; после steer F/K всё ещё известны и неизменны, Candidate/report не появился | held(analysis) | — | Stop no\_progress, action = analysis; ход прерывается, Attempt parked |
| held | `gate_approved` | held\_reason = gate:\<вид>; Gate id/rev/gen/subject/workflow\_rev/policy\_rev совпадают с gate\_wait и текущими revisions Task; повторно выполнены применимые условия этого вида Gate из таблицы ниже и guard его target; owner\_stop отсутствует | gate\_wait | — | Gate и Task transition фиксируются одной транзакцией; approval не обходит новое ограничение и не требует артефактов будущего этапа; replace\_executor после confirmed stop/quarantine разрешает новый gen через bounded claim; accept\_review и merge после owner wait ставят Candidate в хвост с новым queue\_ticket |
| held | `gate_approved` | Gate id/rev/gen/subject/workflow\_rev/policy\_rev устарели относительно gate\_wait или текущих Task/config revisions | = | — | Gate → superseded; Task не меняется; повторно рассчитать разрешение на свежем основании |
| integrating | `owner_resume` | pending содержит owner\_stop | = | — | убрать только pending owner\_stop; шаг не отменять и не повторять; sending/unknown разрешается по IntegrationStep протоколу |
| held | `owner_resume` | Owner pause covers another Hold <!-- reducer: restore_hold --> | = | — | With custody settled, restore the current Hold and applicable prior tuple. The original Hold or Gate still requires its own event. With an integration-owned Hold, withdraw only the pending pause and continue integration readback. |
| held | `owner_resume` | Confirmed closure permits a fresh claim <!-- reducer: return_ready --> | ready | — | Recheck ordinary claim guards. A paused claim or a closed publication verdict without usable result evidence returns to ready. |
| held | `owner_resume` | The Owner resumes a pause or executor blocker with a confirmed session and current revision <!-- reducer: return_running --> | running | — | Commit the exact scoped continuation for the same spent Attempt. |
| held | `owner_resume` | Stop and check writer custody are settled and the check subject is current <!-- reducer: return_checking --> | checking | — | Retry the frozen check subject and retain exact passing receipts. |
| held | `owner_resume` | Custody is settled and the review subject is current <!-- reducer: return_review --> | review | — | Apply ordinary reviewer admission for the same subject. |
| held | `owner_resume` | Custody is settled and the publication subject is current <!-- reducer: return_queued --> | queued | — | Assign a new tail queue ticket. Recheck publication admission. |
| held | `owner_resume` | No executor blocker, Owner pause, pending integration pause or terminal publication verdict applies | игнор | — | Provider, infrastructure, dependency and Gate holds require their own events. |
| held | `fallback_available` | The structural provider Hold is current, the current routes explicitly allow this fallback, and the prior writer is settled or quarantined. | ready | replace\_executor | Auto commits replacement authority and advances to ready. Owner mode opens a replacement Gate with target ready and retains the provider hold so recovery of the original route can supersede the pending decision. The next claim uses the admitted route and repeats its guards. |
| held | `aux_died` | held_reason = analysis | = | — | Сохранить пакет. Без доставленного запроса повторить назначение после паузы. Повторное отсутствие вердикта после доставленного запроса требует подтверждения исправления. |
| held | `aux_died` | held_reason = children; текущий manager; plan_pending_id пуст | = | — | Сверить Stop. Повторное отсутствие плана ведёт в разбор. Без доставленного запроса повторить назначение после паузы. |
| held | `aux_died` | held\_reason не analysis и не children либо нет текущего manager при children либо plan\_pending\_id непуст | игнор | — | только lifecycle Attempt; не менять Task; принятый план ждёт stop/accounting; integration source reconciliation остаётся авторитетной |
| held | `gate_rejected` | вид claim | cancelled | — | очистить queue\_ticket/reservation; причина владельца в Stop |
| held | `gate_rejected` | Task.children непуст; вид accept\_review | held(children) | — | plan_ready=false; сохранить report и причину отказа как context назначения manager по правилу плана; parent executor не назначать |
| held | `gate_rejected` | Task.children пуст; вид accept\_review или merge; parked executor session подтверждена | running | — | очистить queue\_ticket/reservation; Gate не даёт effect; Candidate остаётся для исправления; записать scoped resume intent того же gen/session |
| held | `gate_rejected` | Task.children пуст; вид accept\_review или merge; нет подтверждённой resumable session | ready | — | очистить queue\_ticket/reservation; Gate не даёт effect; Candidate context передаётся новому bounded Attempt |
| held | `gate_rejected` | вид replace\_executor; underlying held\_reason\_before = provider или route\_unavailable | held(provider) | — | не возобновлять route с активным Hold; старый writer уже остановлен/quarantined; причина отказа в Stop, нужно hold\_lifted или новый явный fallback |
| held | `gate_rejected` | вид replace\_executor; underlying hold сохранён и отличается от provider | held | — | восстановить исходный Hold, не запускать executor; причина отказа в Stop, требуется собственное событие для underlying Hold |
| held | `gate_rejected` | вид dependency | = | — | причина владельца в Stop; задача ждёт dep\_resolved или cancel |
| held | `gate_rejected` | вид analysis\_verdict | held(analysis) | — | вердикт отклонён, нужен другой разборщик |
| held | `unblocked` | held\_reason = blocked:secret\_scan; owner cleanup/policy decision завершены и повторный SecretScan passed; нет других holds | ready | — | сохранить безопасное evidence очистки; старый Candidate не создавать; следующий claim повторно проверяет текущую route/capacity |
| held | `unblocked` | held\_reason = blocked:\<тип>; тип != owner\_stop и secret\_scan | prev | — | ответ владельца доставляется агенту; до resume проверяет применимые Holds |
| held | `dep_resolved` | held\_reason = dependency | ready | — | depends исправлены; если была правка — rev+1 |
| held | `hold_lifted` | Provider wait with a resumable, spent Attempt <!-- reducer: provider_parked_attempt --> | running | — | Recheck all applicable Holds and resume the same Attempt on the frozen route. |
| held | `hold_lifted` | The provider Hold cleared after a proven absent start <!-- reducer: provider_absent_start --> | ready | — | Recheck the route and all claim guards. No native session was opened. |
| claimed | `route_wait` | Local refusal before sending an adopted Start <!-- reducer: adopted_start_refused_before_dispatch --> | held | - | Keep the adoption bound to the original Attempt and name the required route action. |
| held | `route_restored` | The same route is available for the unsent adoption <!-- reducer: adopted_route_current --> | claimed | - | Journal a fresh Start for the same adoption and refresh its claim deadline. |
| held | `route_restored` | The frozen route matches the saved profile <!-- reducer: retained_route_current --> | running | — | Recheck admission and resume the same parked Attempt. |
| held | `route_provider_wait` | The route matches the saved profile and an existing provider Hold applies <!-- reducer: retained_route_current_and_provider_held --> | held(provider) | — | Attach its recorded provider Hold to the Task. |
| held | `infra_fixed` | A fresh claim is required, including when an unsent publication lost its Candidate or result <!-- reducer: infra_ready --> | ready | — | Admit a fresh claim after custody settles and all current admission checks pass. |
| held | `infra_fixed` | Infrastructure hold on a current check subject <!-- reducer: infra_checking --> | checking | — | Retain exact passing receipts and create fresh CheckRuns for the remaining checks on the same frozen result. |
| held | `infra_fixed` | Infrastructure hold on review <!-- reducer: infra_review --> | review | — | Admit a new reviewer for the retained ReviewSubject. |
| held | `infra_fixed` | The publication retry was unsent, custody closed and the Candidate is current <!-- reducer: infra_queued --> | queued | — | Assign a new tail ticket and repeat publication admission on current main. |
| held | `infra_fixed` | Infrastructure hold with an admitted parked continuation <!-- reducer: infra_running --> | running | — | Resume the exact parked executor via a committed continuation. |
| held | `infra_fixed` | held_reason = analysis; наступил срок пробы для текущего пакета либо подтверждено исправление <!-- reducer: infra_analysis --> | = | — | Заново проверить допуск analyst на тот же предмет. |
| held | `infra_fixed` | held_reason = children; прежний manager подтверждённо завершён <!-- reducer: infra_children --> | = | — | После паузы или исправления проверить допуск manager. |
| held | `verdict` | Task.children непуст; held\_reason = analysis; Verdict != cancel; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | held(children) | analysis\_verdict | plan_ready=false; сохранить анализ как рекомендацию; analyst Attempt → stopping; рекомендация — контекст назначения manager по правилу плана; только план менеджера меняет/создаёт children; parent executor не запускается |
| held | `verdict` | Task.children пуст; held\_reason = analysis; Verdict = continue, edit, mark\_hard; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject; executor session подтверждена parked/resumable | running | analysis\_verdict | тот же gen: записать scoped resume intent и дождаться ACK; continue: steer; edit: rev+1 и новая subject; mark\_hard: hard = true; analyst Attempt → stopping |
| held | `verdict` | Task.children пуст; held\_reason = analysis; Verdict = continue, edit, mark\_hard; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject; нет подтверждённой resumable session | ready | analysis\_verdict | сохранить recommendation/context; edit повышает rev и supersede старые subject; analyst Attempt → stopping; следующий запуск — bounded claim нового Attempt |
| held | `verdict` | Task.children пуст; held\_reason = analysis; Verdict = replace или restart\_clean; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | ready | replace\_executor | Gate только разрешает gen+1; после confirmed stop/quarantine обычный claim создаёт bounded новый Attempt; restart\_clean — новая ветка от main, старая в archive-ref; analyst Attempt → stopping |
| held | `verdict` | Task.children пуст; held\_reason = analysis; Verdict = split; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | held(children) | analysis\_verdict | Сохранить принятое предложение split как plan_pending_id, plan_ready=false; executor и analyst → stopping; после подтверждённого drain/accounting применить тот же атомарный plan commit через edit: parent mode=aggregate/kind=report/rev+1, child set, export_pending, split_by_attempt_id; исходный запрос/критерии/обязательства проверок сохраняются; до commit executor не назначать |
| held | `verdict` | held\_reason = analysis; Verdict = cancel; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | cancelled | analysis\_verdict | ветка и все открытые children в archive-ref/cancelled; analyst Attempt → stopping с outbox intent |
| held | `children_done` | held\_reason = blocked:owner\_stop; held\_reason\_before = children; plan_ready=true; children непуст; все актуальные children done и зависимости/ревизии текущие | = | — | записать child outcomes, не формировать/ревьюить parent report пока действует owner-stop; после owner\_resume повторно оценить агрегат и emit children\_done |
| held | `children_done` | held\_reason = children; plan_ready=true; children непуст; нет manager/pending plan с незавершённым исходом; все актуальные children done и их зависимости/ревизии текущие | review | — | Task controller агрегирует immutable report из исходного запроса, критериев, child outcomes, CheckRun refs и merged OID; не меняет definition.kind без revision и не решает семантическую приёмку; создать ReviewSubject report; назначить reviewer != split\_by\_attempt\_id; review обязателен даже при выключенной обычной policy |
| held | `child_cancelled` | held\_reason = blocked:owner\_stop; held\_reason\_before = children | = | — | plan_ready=false; записать исход ребёнка и уведомить владельца; после owner\_resume повторно оценить parent dependencies; не завершать parent |
| held | `child_cancelled` | held\_reason = children | = | — | plan_ready=false; сохранить held(children); записать исход ребёнка и уведомить владельца; назначение manager по правилу плана; не resume parent executor и не подменять child_cancelled на done/dependency |
| held | `child_revised` | plan_ready=true; ожидание children, в том числе под owner_stop | = | — | plan_ready=false; сохранить прежнюю привязку и передать менеджеру актуальное определение ребёнка для повторной проверки покрытия критериев; назначение по правилу плана, при owner_stop только после возобновления |
| held | `reconcile_reachable` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; exact IntegrationStep.new_oid достижим | done | — | merged\_oid = IntegrationStep.new_oid; очистить queue\_ticket; применить единые правила отложенной правки: cancel подавляет follow-up, иначе pending_edit_id создаёт его ровно один раз с переносом owner\_stop; доказанный push не отменяется; pending снять |
| held | `reconcile_step` | held\_reason = integration\_* или owner\_stop с underlying integration\_*; IntegrationStep.step не push_main и не cleanup; текущие step/id/input имеют доказанный done/failed <!-- reducer: forge_receipt --> | integrating | — | сохранить исход и все pending; в той же Store-транзакции применить соответствующий завершённый outcome по обычному pipeline, а pending cancel/edit/owner\_stop — через step\_cancelled до любого нового send; effect завершённого шага не повторять; его успех не равен Task done |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal и authoritative origin read показывает expected old OID; pending содержит cancel | cancelled | — | после доказанного отсутствия выполнить cancel; ветка в archive-ref |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel; pending содержит edit и owner\_stop | held(blocked:owner\_stop) | — | применить edit, rev+1, supersede старые допуски; prev = running |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel; edit есть; нет owner\_stop; parked executor session подтверждена | running | — | применить edit, rev+1, supersede старые допуски; scoped resume intent прежнего gen/attempt/session; новый rev требует fresh checks/review после ACK |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel; edit есть; нет owner\_stop; нет подтверждённой resumable session | ready | — | применить edit, rev+1, supersede старые допуски; новый bounded claim; старый Attempt не считать живым |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel/edit; owner\_stop есть | held(blocked:owner\_stop) | — | prev = queued; очистить held\_reason\_before, Candidate сохраняется для повторной очереди после resume |
| held | `reconcile_absent` | IntegrationStep.step = push_main; held\_reason = integration\_* или owner\_stop с underlying integration\_*; sender terminal/read authoritative; нет cancel/edit/owner\_stop | held(infra) | — | Закрыть шаг, снять ticket, сохранить срок пробы. |

Финальные состояния: done и cancelled. События Task, пришедшие в финальное состояние с корректной привязкой, — игнор с записью Event; подтверждённый lifecycle receipt и учёт расхода Attempt не открывают Task заново. Во всех остальных нефинальных состояниях событие вне «Где может прийти» отклоняется как `transition_not_allowed`, без изменения Task и связанных сущностей. Некорректные или устаревшие rev/gen/attempt_id отклоняются до таблицы и не становятся переходами или счетчиками. `hard` — флаг после 3 замен: любой следующий Stop с action = analysis идёт к разборщику другой семьи моделей.

### Fencing и scoped outbox команд Runtime

An Attempt carries its Task's generation at admission. Generation zero is valid for a non-executor role on a Task that has no executor generation. An aggregate goal can start its manager at generation zero and keep that generation through replanning. Executor Attempts always require a positive generation. The Attempt ID and role ordinal distinguish separate auxiliary Attempts in the same generation.

The Attempt credential binds to the Task, Attempt, and generation, not to a revision; a live edit does not rotate it. The Store rechecks the current acknowledged revision, generation, and Attempt in the submission transaction before recording `done`, `note`, or `blocked`. After the first acknowledged edit, executor result commands must carry explicit `rev`; it must equal the Attempt's current acknowledged revision. Omission remains valid for legacy unedited Attempt records and their existing operation digests. Exact readback instead authenticates with the same Attempt credential and original frozen request/scope, returning its retained receipt even when that revision is no longer current; it creates no event or new authority. The submitted operation ID is retained with its frozen scope. Stop or replacement revokes business authority. The authenticated Runtime source can still settle a late receipt against the original effect.

Неизменная идентичность Attempt — (`attempt_id`, `task_id`, `role`, `n`); для executor `n = Task.gen`. `authorized_rev` хранит выбранную Store ревизию для диспетчеризации. Правка атомарно повышает `Task.rev` и эту привязку, сохраняет gen и attempt_id и создаёт input intent для той же Attempt. Для полномочий на результаты Store читает подтверждённую ревизию из применённого start или точной квитанции correction input. Resume запускает новый Runtime с тем же Attempt. Замена executor создаёт новый Attempt с `n = Task.gen + 1` только после подтверждённой остановки прежнего владельца Worktree или его помещения в quarantine. У одной Task есть не больше одного текущего авторизованного Attempt каждой роли; отозванные, останавливаемые и orphan Attempts остаются отдельными записями. Отозванный local Attempt занимает Workspace до подтверждённого выхода процесса; пометка orphan сама по себе слот не освобождает. Remote session занимает квоту аккаунта до подтверждения терминального состояния провайдером. Одновременно в `running` может быть только один Runtime на Workspace.

Каждая команда или бизнес-ответ участника несёт аутентифицированные `task_id`, `rev`, `gen`, `attempt_id` и `op_id`. Store сверяет их с текущим назначением до таблицы переходов: для executor результат принимается только при совпадении `rev` с `Task.rev` и текущей acknowledged revision Attempt; reviewer/analyst/manager сверяются с текущим назначением своей роли, ревизией и поколением. Live edit доставляется через обычный correction input только после доказанной границы: предыдущий native turn терминален и точно прочитан, а `.swarm/task.md` обновлён из принятого определения. Точная квитанция correction input после Store COMMIT продвигает acknowledged revision. До неё новые бизнес-выводы не принимаются. Запоздалый результат прежнего turn несёт явно прежнюю rev и отклоняется; его нельзя зачесть новой ревизии.

Entry into analysis commits the immutable AnalysisSubject, the current Attempt's park intent, and the Owner Envelope. Reviewer and analyst admission binds the current subject, role Attempt and scoped start intent in Store before dispatch. When custody or capacity delays admission, the controller wakes on release and rechecks current guards. Review TTL revokes the old assignment and renews only with a committed replacement. A stopping or orphan Attempt still occupies capacity until custody settles.

Attempt хранит frozen route_binding. Attempt роли reviewer и analyst также хранит выбранный уровень independence (other_family, other_model, same_model), который копируется в Verdict. Поздние аутентифицированные квитанции уточняют расход исходного Attempt без восстановления полномочий. См. [учёт расхода](task-controller.md#учёт-расхода-attempt).

route_binding неизменяем на протяжении Attempt; routes_rev показывает происхождение, не делает все edits маршрутов причиной отзыва. Новый start/resume и Gate claim/replace проверяют текущую применимость выбранного binding и explicit fallback, а Hold/capacity читают живыми. Замена harness/account/model/profile под прежним route_id не переназначает нативную сессию; для изменённого binding нужен новый Attempt через обычный допуск замены. После replace_executor следующий claim использует именно одобренный Gate.route_binding; если он уже неприменим, сначала пересчитывается Gate, другой route не подставляется молча. Уже running Attempt не отменяется самой config edit. Правка постороннего route не снимает допуск Candidate/review/merge; подробности — [routing.md](routing.md).

Verdict несёт `author_attempt_id` и subject. Review Verdict принимается только от текущего reviewer и при равенстве `Verdict.review_subject = Task.review_subject`: typed `code_candidate` включает Candidate {task_id, rev, gen, base, tree, commit}, а `report` и `no_change` — digest неизменяемого payload вместе с task_id/rev/gen. Поэтому для report/no_change не требуется и не создаётся Candidate. Analysis Verdict привязан к текущему `AnalysisSubject`, включая digest пакета разбора. События CheckRun, IntegrationStep, Gate и Runtime связываются с собственным id и соответствующими rev/gen.

При edit Store атомарно повышает `Task.rev`, supersede-ит Verdict и непереданные старые command intents, сохраняет sending/unknown inputs с исходными op_id и обязанностью readback. Текущий Attempt/gen и credential остаются прежними; его acknowledged revision меняется только после exact receipt обычного correction input. После терминальной квитанции предыдущего turn controller обновляет `.swarm/task.md` и доставляет полное новое определение как следующий input, используя существующий `task.initial_send`/correction путь, operation id, digest, the exact previous terminal turn ID when a turn exists, and the `turn.notice` receipt. Текущая версия адаптера принимает обычный input на safe boundary; отдельного revision-change протокола и credential rotation нет. Доказанно неотправленный input можно заместить. Исход `sending` или `unknown` сверяется по исходным operation id и digest. Новая правка может сохранить definition, но её отправка ждёт исхода прежнего input. Ожидание границы само по себе не останавливает Runtime. Старые turn outputs сохраняют старую rev. Если Task находится под integration Hold, edit остаётся единственным `pending_edit_id` до authoritative publication outcome и проходит существующий follow-up/cancel arbitration; неопределённость публикации не меняет definition прежней rev и не dispatch-ит correction преждевременно.

Даже отозванный Attempt принимает supervisor stop intent и может отправить аутентифицированное `stop_confirmed`/`confirmed_gone` для совпадающих attempt_id/runtime_id/op_id; Такие факты принимаются независимо от authorized_rev только для исходной записанной операции: они уточняют Attempt/Workspace cleanup, Delivery receipt или фактический расход Attempt, но не принимают Task result, quality counters или Verdict. Повтор op_id с тем же digest возвращает прежний результат; тот же id с другим смыслом отклоняется. Событие Task `runtime_died` относится только к executor Runtime; гибель reviewer, analyst или manager меняет только их Attempt на lost, а Task остаётся в review/held до TTL, повтора или следующего действительного результата. Принятые review/analysis Verdict и review timeout в той же транзакции переводят соответствующий role Attempt через `stop_requested`, отзывают бизнес-разрешение и создают stop intent; запоздалый бизнес-результат уже не пройдёт fencing. Переход Task в done/cancelled отзывает все бизнес-разрешения и записывает stop intents.

Scoped outbox нужен только для команд Runtime, порождённых переходом Task; это не общий outbox произвольных внешних эффектов. В той же транзакции, что и переход, Store записывает intent с `op_id`, task_id, rev, gen, attempt_id, операцией и её адресатом. У claim в этой транзакции появляются Task → claimed, Attempt → starting и launch intent; подготовка профиля/Worktree и запуск выполняются после COMMIT. Только после COMMIT диспетчер публикует intent. После рестарта pending intent можно безопасно опубликовать по тому же op_id; если команда перешла в sending, а подтверждение потеряно, её исход — unknown и перед продолжением требуется сверка. Повтор неизвестного stop/resume/interrupt или другой команды, способной начать новый эффект, не выполняется вслепую.

#### Правка во время claim

Edit в `claimed` не создаёт Attempt или gen заново. Если outbox start intent ещё в `planned` и точно не отправлялся, Store помечает этот неизменный intent superseded и в той же транзакции создаёт новый start intent с отдельным op_id и текущей rev для той же Attempt/gen. При `gate.claim = owner` Store открывает Gate для новой rev и связывает его с точным start scope. Planned intent остаётся в outbox до одобрения этой rev. При отклонении Attempt ждёт первоначального claim deadline. Последующая правка открывает Gate для своей rev. Старые op_id/digest/payload остаются в истории. Новый start использует прежнюю привязку маршрута и namespace Attempt, а также checkout, base и worktree, если Workspace уже подготовлен. Резерв Account capacity и первоначальный claim deadline сохраняются.

Если start уже `sending` или `unknown`, нового start нет до readback точного прежнего op_id, завершения отправителя и доказанного отсутствия эффекта. Подтверждённое отсутствие до первоначального deadline разрешает новый op_id той же Attempt/gen; unknown остаётся под существующей политикой readback/reap. Если readback подтверждает Runtime, его start receipt устанавливает только Attempt/runtime identity и accounting. Task остаётся `claimed`; после старта обычный первый input содержит текущую definition, а `launch_ok` требует бизнес-хода по acknowledged rev. Старый receipt или turn output не авторизует старую rev и не удовлетворяет этому `launch_ok`.

Истечение срока не отзывает claim. Unknown Start сверяется по первоначальному ID и адресу. Пока прежний писатель не остановлен и не доказана безопасность Workspace, новый Start не отправляется.

`CounterObservation` — внутренняя durable-команда task controller, не отдельный бизнес-переход Task. Для завершённого turn idempotency key — (`attempt_id`, `runtime_id`, `native_turn_id`); для Stop hook — (`attempt_id`, `runtime_id`, `hook_event_id`). Digest является сохранённым содержимым observation, отдельным от ключа. Store возвращает тот же outcome для повтора ключа с тем же digest и отклоняет `id_conflict` для того же ключа с иным digest. Observation сохраняет исходные task_id/rev/gen и runtime sequence; replay не переотмечает его текущей rev. Допустимые ещё не принятые observations из runtime journal replay-ятся в порядке runtime sequence ровно один раз; turn, привязанный к прежней rev или отозванному Attempt, не обновляет счётчики. В одной Store-транзакции записываются observation, снимок и изменения `no_progress_turns`/`no_progress`/`stop_blocks`, а при пороге — derived `no_progress` transition, Stop и соответствующий scoped outbox intent.

A native block requires a committed Store decision and the original live callback within its deadline. An offline or expired invocation continues. A retained observation preserves its original key, digest, revision, generation and Runtime order and can replay through the existing source writer. Replay cannot authorize a delayed block. If Store committed before the reply was lost or expired, the counter and receipt remain committed once. Unknown F/K supplies no reset or no-progress evidence. The Task counter resets only when both are known and both change., [Hook contract](hooks.md)

`provider_hint` сохраняет диагностическую причину Stop/Event без смены route. Текст ошибки сам Hold не создаёт. Событие provider_hold требует подтверждённого отказа провайдера или срабатывания предохранителя маршрута. Контроллер проверяет fallback после settlement прежнего исполнения. Если ни один маршрут не подходит, сохраняется ожидание с причиной и одним Owner Envelope. Обычный застой проходит через detector и held(analysis).

### Счётчики Task

Старые поля `false_done`, `launch_failures` и `aux_restarts` не участвуют в решениях. Для отката первые два остаются нулями в новых строках. Store сохраняет срок следующей пробы временного отказа вместе с ревизией и причиной, в том числе для неотправленной публикации. Пауза начинается с `probe_min` и удваивается до `probe_max_min`. Число попыток не ограничено. После рестарта действует сохранённый срок, а не новая пауза. Проба не заменяет сверку неизвестного эффекта.

Все изменения счётчика и соответствующий Event/Stop фиксируются одной Store-транзакцией. Счётчики, не помеченные иначе, принадлежат Task; каждая серия, которая сбрасывается при gen+1, отмечена явно в таблице. История Stop/Event при этом сохраняется. `no_progress_turns` — серия завершённых ходов без доказанного прогресса; `no_progress` — число выданных событий-эскалаций, это разные поля. Отсутствующий или неполный F/K — неизвестный результат: он не увеличивает и не сбрасывает no-progress.

| Счётчик | Увеличение | Сброс / срок действия | Область |
| --- | --- | --- | --- |
| review\_rejects | review\_reject от текущего reviewer Attempt | При review\_accept и при gen+1 | подряд, Candidate/Task |
| stop\_blocks | Каждый уникальный Stop hook observation, который блокирует завершение хода | Только когда F и K оба известны и изменились; инструмент, resume и косметический diff не сбрасывают | Task |
| replacements | replace или restart\_clean, когда выделен gen+1 | Не сбрасывается | Task lifetime |
| no\_progress\_turns | Каждый уникальный завершённый native turn при том же известном полном F и K и без Candidate/report | Сброс только при доказанном прогрессе (при полных известных F/K изменился F или K либо принят Candidate/report) либо gen+1; неизвестное F/K, resume и дубликат event_id не меняют значение | подряд, executor Task |
| no\_progress | Первое derived событие no\_progress после 15 таких ходов; второе — следующий уникальный завершённый ход после steer, если известные F/K всё ещё те же и Candidate/report не появился | Сброс вместе с no\_progress\_turns при доказанном прогрессе или gen+1; неизвестное F/K и дубликат не меняют значение | максимум 2 эскалации на серию |
| restarts\_10min | Подтверждённая смерть Runtime | Учитываются только смерти в скользящем 10-минутном окне по active-monotonic времени; записи старше окна выбывают; сон не считается | Task, sliding active-time window |
| cant | blocked(cant) без новой причины | Иной тип blocked или доказанный прогресс начинает новую серию | подряд, executor Task |

Для `no_progress` detector считает 15 уникальных завершённых native turns без прогресса до первого события (steer). Следующий уникальный завершённый turn с теми же известными F/K и без нового Candidate/report даёт второе событие (analysis). CounterObservation атомарно дедуплицирует turn/hook, применяет счётчик и при пороге пишет derived Task transition и outbox; дубликат возвращает прежний outcome. Это поясняет две фазы автомата ниже; оно не меняет порог 15 ходов из task-controller.md. Неизвестный F/K не увеличивает и не сбрасывает no-progress.

The native Stop reply follows the Store admission and callback deadline above. Offline observations share source replay and preserve the original fence.

Состояние held хранит источник возврата в `prev_status`: при первом переходе из нефинального состояния в held он равен прежнему статусу; повторное событие в held его не перезаписывает. `prev` допустим только из held и возвращает к этому источнику; переходы, вызванные Gate/Verdict, могут явно перенаправить checking/review/queued в running по правилам таблицы.

Любой возврат к работе, включая `prev` после unblocked/hold_lifted/owner_resume, повторно проверяет текущие scope/dependencies/Holds, capacity и применимость subject. Цель running разрешена только с подтверждённой parked/resumable session, прежним допустимым route_binding и scoped resume intent. Terminal/stopped cloud Attempt не возобновляется. Если у текущей rev/gen сохранён ещё не обработанный terminal result, сначала выбирается held(infra) с operation=cloud_import и теми же external_ref/terminal_id: обычный read-only import выдаст cloud_result по таблице, без нового remote job. Иначе без resumable session вместо running выбирается ready для bounded claim. Возврат в claimed также означает ready; checking создаёт runner на том же value subject_key, review назначает reviewer на текущий subject после admission. Это общая часть перехода reducer, а не отдельный автомат возвратов. При отменённом/просроченном subject сначала пересчитываются checks/review по актуальной revision.

Owner stop поверх существующего hold сохраняет в evidence своего Stop только прежний hold tuple (`held_reason, held_reason_before, prev_status, source_stop_id`). Это же правило действует, когда pending owner_stop применяется после исхода интеграции. Resume восстанавливает основание ожидания под текущей ревизией. Например, owner_stop поверх analysis возвращает Task в analysis. Повторный owner_stop идемпотентен и не добавляет вложенность; ранний hold снимается своим событием.

done ставят два пути, и других нет: интегратор по доказательству достижимости фактического проверенного squash OID из IntegrationStep.new_oid либо по `step_empty_squash` с уже существующим проверенным OID (kind = change); `gate accept_review` для kind = report/no_change после typed review. Parent aggregation не done по одному факту child completion: он формирует report ReviewSubject по исходному запросу и получает обычный report review. Разборщик done не ставит.

Разбор всегда идёт через held(analysis): ход исполнителя прерывается и Attempt паркуется до вердикта (после restart\_limit Attempt уже lost и остаётся lost; terminal cloud Attempt stopped), поэтому второго писателя в worktree нет. Для обычной задачи continue/edit/mark\_hard возобновляют тот же Attempt только при проверенной parked session и scoped resume intent; без такой сессии задача возвращается в ready для bounded fresh claim. replace/restart\_clean создают gen+1 через Gate, split оставляет parent held(children); для aggregate parent ни один Verdict не запускает executor.

Зависимости. depends проверяются на циклы при task.create и task.edit. Зависимость в held — просто ожидание. Правка задачи в done не допускается: продолжение — новая Task с parent.

Gate rollout. Starting in Stage 3, workflow/config edits pass through Store and export_pending before any side effect. An Owner merge decision admits the reviewed Candidate to FIFO before train preparation. The unified Inbox uses the committed Gate read.

### Условия Gate

Виды Gate — закрытый список: claim, accept_review, merge, replace_executor, dependency, analysis_verdict, cleanup. Добавление вида — правка спецификации и `swarm-dev automata`. Auto и owner проверяют условия своего вида, меняется только источник решения.

| Вид Gate | Условия непосредственно перед его целевым действием |
| --- | --- |
| claim | Текущие definition/scope/depends, route_binding и route policy, Hold/capacity, свободная единица нового Attempt и wall/USD; Candidate и будущие checks/review не требуются |
| replace_executor | Актуальное основание замены, разрешённый route_binding/fallback, подтверждённая остановка/quarantine прежнего writer; Gate разрешает новый claim, который отдельно проверяет route и capacity |
| accept_review | Текущий immutable result subject и положенный ему Verdict/CheckRun evidence; report не требует Git Candidate, а принятие не запускает новый LLM Attempt |
| merge | Текущий Candidate, base/tree, rev/gen, workflow, policy, цель и положенное ревью. В решении step_id обозначает операцию результата, outgoing — исходный Candidate. Перед sending повторить допуск для каждого участника, проверить ресурсы, запреты и весь исходящий диапазон |
| dependency | Точная предлагаемая правка зависимостей, отсутствие циклов и допустимый scope; разрешение правки не означает, что все зависимости уже done |
| analysis_verdict | Текущий AnalysisSubject, назначенный автор и разрешённый verdict; его продолжение отдельно проходит свой допуск нового Attempt/resume/children |

An owner-mode dependency edit retains the full proposal at its original mutation id and leaves the committed graph in force until approval. Approval repeats edit admission against the current graph. When publication owns the transition, the approved edit uses the existing deferred edit path and repeats the graph check at settlement. A Task plan or terminal outcome can settle the unapproved proposal without applying it.
| cleanup | Точный Workspace/archive-ref, подтверждённое отсутствие писателя, retention/cleanup policy и владение путём; Task остаётся done/cancelled |

cleanup не ведёт Task через held. Cleanup Gate меняет только разрешение шага Workspace archived → removed; отказ сохраняет archive, unknown сохраняет исходный статус Task и требует сверки Workspace/IntegrationStep. Одобрение cleanup не посылает Task.gate_approved в финальную Task.

Смена workflow. Task при claim записывает `workflow_rev` и `policy_rev`. Начиная с этапа 3 команда edit сначала COMMIT-ит новую config revision и `export_pending` в Store, затем экспортирует в work-truth.git; прямое редактирование export не меняет config. Открытая Task берёт текущие revisions на следующем переходе; открытый/одобренный до sending Gate устаревает при изменении любого snapshot и пересчитывается по новой политике. Полный интерактивный owner inbox/UI остаётся этапом 7.

Других правил перехода Verdict нет: смотри канонические строки `held + verdict` выше. Для обычной Task новый gen появляется только после Gate, остановки/quarantine прежнего writer и bounded claim; running без подтверждённой resumable session не создаётся. Integration holds завершаются только по reconcile с terminal sender evidence и authoritative origin read; Verdict не подтверждает/не переигрывает внешний эффект. Aggregate parent Verdict не resume-ит executor. Stop.action — реакция detector/runtime, не исход разбора.

### Жизненные циклы остальных сущностей

Живой Attempt — starting или running. `parked` — не живой и не финальный: native turn завершён/остановлен, процессы вышли, session id и Workspace сохранены; так Task ждёт checks, review, очередь или held. Parked не считается managed running в `max_live`, но Workspace не отдаётся другому Attempt. Remote parked означает `waiting_input`, не terminal: native owner reply можно отправить только поддержанным API с receipt и точным Attempt fence. Remote terminal переводит Attempt в stopped и освобождает provider slot; в terminal Attempt не посылают сообщения ([cloud-agents.md](plugins/cloud-agents.md), [routing.md](routing.md), [runtime.md](runtime.md)). `stopping` не живой, но Workspace остаётся занят до stop confirmation или quarantine. Инвариант: не больше одного Runtime в running на Workspace.

Attempt создаётся в состоянии starting; единственное финальное состояние — stopped. `attempt_id` неизменен всю жизнь Attempt; новый Runtime при resume не создаёт новый Attempt.

#### Переходы Attempt

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| starting | `launch_ok` | A fenced launch or same-Attempt resume receipt is accepted <!-- reducer: start_or_resume_applied --> | running | — | Record the active Runtime identity. A resume retains the original Attempt. |
| starting | `launch_failed` | Native work is confirmed absent <!-- reducer: native_work_absent --> | lost | — | A non-provider reviewer refusal also requests Stop to confirm absence before reassignment. |
| starting | `launch_failed` | Native work is not proven absent <!-- reducer: native_work_not_proven_absent --> | stopping | — | Preserve custody and write readback and stop intents. |
| starting | `resume_failed` | Native work is confirmed absent <!-- reducer: native_work_absent --> | lost | — | Record the refusal after the old Runtime is confirmed gone. |
| starting | `resume_failed` | Authentication refused before reopening a retained session <!-- reducer: auth_required --> | parked | — | Keep the original session binding and Attempt history. |
| starting | `resume_failed` | Native work is not proven absent <!-- reducer: native_work_not_proven_absent --> | stopping | — | Preserve custody and write readback and stop intents. |
| starting | `stop_requested` | — <!-- reducer: unconditional --> | stopping | — | отмена во время запуска; runtime, поднявшийся позже, получает отказ по gen |
| running | `runtime_restarted` | attempt_id всё ещё текущий и не отозван | = | — | новый Runtime того же Attempt и того же attempt_id после resume |
| running | `stop_requested` | — <!-- reducer: unconditional --> | stopping | — | отзыв разрешения записан до запроса |
| running | `runtime_unreachable` | — | lost | — | local: runtime не отвечает; remote: опрос провайдера не удаётся N раз |
| running | `park_confirmed` | Task ушла в checking, review, queued, integrating или held(provider, analysis или blocked:\*); local: native work закончен/прерван и процессы вышли, либо remote: provider ответил waiting\_input (не terminal) | parked | — | id нативной сессии; local Runtime закрыт; remote session сохраняет occupancy до terminal; resume только с explicit scoped intent |
| stopping, lost | `park_confirmed` | Result parking has exact custody proof and retains a spent Attempt's session <!-- reducer: result_and_spent --> | parked | — | Preserve the native session and Workspace. |
| starting, running, stopping, lost | `provider_terminal_result` | remote provider подтвердил terminal state точной session <!-- reducer: provider_terminal --> | stopped | — | закрыть Attempt и освободить provider slot/quota независимо от fetch/scan результата; сохранить terminal id и ещё не обработанный outcome; никаких сообщений в этот Attempt; Task owner stop/иной hold сохраняется |
| stopping | `stop_confirmed` | No authorized same-Attempt retry <!-- reducer: no_retry --> | stopped | — | Confirm process exit and settle work evidence. For a remote Runtime require a terminal provider state. |
| stopping, lost | `park_confirmed` | Custody is closed for a spent Attempt held by its provider <!-- reducer: provider_and_spent --> | parked | — | Preserve the session and the frozen route. |
| stopping, lost | `park_confirmed` | Scoped custody has closed for the paused spent executor <!-- reducer: owner_pause_and_spent --> | parked | — | Retain the session for an eligible continuation at the current revision. |
| parked | `provider_continue` | The same spent Attempt is authorized to continue <!-- reducer: same_spent_attempt --> | starting | — | Write the scoped start before dispatch. A trial also reserves its specific Hold before dispatch. |
| starting | `provider_probe_refused` | The original probe is proven never dispatched <!-- reducer: probe_effect_absent --> | parked | — | Keep the session and schedule the next trial with backoff. |
| starting | `route_wait` | Retained start refused locally before dispatch <!-- reducer: retained_start_refused_before_dispatch --> | parked | — | Preserve the native session and record absence of the refused launch. |
| parked | `route_restored` | The frozen route matches the saved profile <!-- reducer: retained_route_current --> | starting | — | Journal a fresh Start on the same Attempt. |
| parked | `cancel` | The parked Attempt has closed local custody <!-- reducer: parked_custody_is_closed --> | stopped | — | Archive after the committed cancellation using the retained stop proof. |
| parked | `infra_fixed` | Infrastructure recovery needs a fresh claim after proven park <!-- reducer: parked_fresh_claim --> | stopped | — | Keep the closed Attempt and its Workspace evidence for handoff. |
| parked | `owner_resume` | Resume needs a fresh claim after proven park <!-- reducer: parked_fresh_claim --> | stopped | — | Keep the closed Attempt and its Workspace evidence for handoff. |
| stopping, lost | `stop_confirmed` | Process exit is proven and the same Attempt has an authorized retry <!-- reducer: same_attempt_retry --> | starting | — | Record a new scoped start intent for the same Attempt. A claimed Task may retry only before its original deadline. |
| stopping | `stop_timeout` | — <!-- reducer: unconditional --> | lost | — | Workspace → quarantine; remote без отмены — сессия помечена orphan |
| starting, running, stopping | `remote_orphaned` | Provider stop is unsupported or custody remains unknown <!-- reducer: provider_custody_unknown --> | lost | — | Keep the exact remote slot reserved, notify the owner, and continue readback of the original start. |
| parked | `resume_requested` | A scoped check finding requires the same spent Attempt with its retained, unrevoked attempt\_id and a confirmed session <!-- reducer: check_continuation --> | starting | — | Persist a new Runtime start with the same native session and the finding as its first scoped input. |
| parked | `stop_requested` | — <!-- reducer: unconditional --> | stopping | — | отмена, замена исполнителя, вердикт разбора; local: процессов нет, сверка сразу даёт stop\_confirmed; remote: stop\_confirmed по терминальному состоянию провайдера, без отмены — stop\_timeout и orphan |
| lost | `resume_requested` | старые процессы подтверждённо вышли, сессия та же, gen и attempt_id не отозваны; route/capacity повторно разрешают запуск | starting | — | новый Runtime, тот же n и attempt_id; launch\_ok подтверждает running, resume\_failed возвращает lost |
| lost | `resume_failed` | Отказ уже записан для текущего Attempt | = | — | Вернуть прежний исход без новой команды. |
| lost | `confirmed_gone` | No authorized same-Attempt retry <!-- reducer: no_retry --> | stopped | — | Confirm process exit or a terminal provider state and settle work evidence. |
| lost | `stop_requested` | — <!-- reducer: unconditional --> | stopping | — | Record a stop intent if cancellation or late evidence requires reaping the recorded Runtime. |
| starting, running | `start_readback_absent` | Task is running <!-- reducer: running_task --> | lost | — | Record authoritative absence of the start during recovery. |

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

**Пакет FIFO.** Один активный Step публикации на common-dir. При ручном merge все готовые queued без решения переходят в held(gate:merge) без билета и без шага отправки, даже при занятом слоте. После одобрения Task возвращается в queued. Старые открытые предложения на неотправленный push заменяются решением по Candidate после применения pending. До push_main только голова в integrating. Остальные остаются queued со своими ticket. В input.train.members записаны ticket, исходный Candidate и squash каждого участника. Первым родителем служит свежий main, дальше каждый parent равен предыдущему squash OID. Один merge_test проверяет весь диапазон до точного tip. При успехе train_checked фиксирует результаты без замены исходных Task.result. Переход к push_branch или push_main использует те же OID. Голова отправки ведёт журнал. Ветка принадлежит участнику, чей squash завершает отправку. При восстановлении отправленного шага действует записанный ref ([правила сверки](integrator.md#идемпотентность-внешних-шагов)).

Подтверждённый red локальной проверки или CI для нескольких участников завершает Step как failed/train_split. В admissions сохраняются first_ticket, left_end и right_end. Голова возвращается в queued по исходному ticket без нового review. Сначала обрабатывается левая половина, затем правая, каждая на актуальном main. Только красный одиночный кандидат получает step_rejected. Уход участника до main снимает неподходящий пакет (train_withdrawn) после сверки начатого эффекта. Это не отказ кандидата.

Единица отправки — весь проверенный пакет. Ветка, PR и внешний CI относятся к его вершине. Отказ владельца исключает только текущую Task до формирования пакета. На новой базе одобрение переносится по условию `verdict_carries`; изменённый патч требует нового решения. Укороченный пакет проверяется заново.

В транзакции push_main sending проверяются все участники отправки и сохраняется одно разрешение. С этого момента их controls откладываются до результата. Достижимость отправленного tip подтверждает отправку. Для каждой участвующей Task транзакция сохраняет terminal push_main receipt с new_oid её squash и ссылкой train_step на отправку, записывает step_merged и применяет pending. Unknown удерживает отправку за тем же sender. Lease lost после отправки возвращает участников в хвост по порядку с учётом pending. При доказанном not_sent каждый участник без отложенной команды получает срок пробы.

Проверка — проследить порядок ticket, изменение участника, split и readback ниже. Форму таблиц проверяет swarm-dev ratchet.

Поле `step` уже задаёт операцию: merge_test, checks, squash, push_branch, push_main, pr или cleanup ([формат журнала](integrator.md#журнал-интегратора-1)). Sending означает зафиксированный запуск именно этой операции; для push это граница разрешённого remote effect, для merge_test/checks — начало подготовки. Hold/capacity проверяются только для ресурсов текущего шага: исчерпанная LLM-квота не запрещает публикацию уже принятого Candidate. Checks/review ещё не построенного дерева не могут быть предусловием его подготовки.

Cleanup — тот же IntegrationStep, привязанный к конкретному Workspace и его archive-ref после Task done/cancelled. Он не возвращает финальную Task в integrating/held. Gate.subject закрепляет Workspace id, archive-ref/OID и cleanup policy; новое значение policy проверяется перед удалением без изменения Task.definition. При unknown сверяются путь/ownership/archive-ref и исход worker; до доказательства Workspace остаётся archived/quarantine. Успех меняет Workspace на removed, отказ/unknown дают Event и уведомление; reconcile продолжает этот Step без Task.reconcile_step и без удержания очереди публикации репозитория.

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| planned | `send` | step = merge_test/checks/squash; current Task rev/gen/input subject, scope, dependencies и ресурсы подготовки допустимы; pending cancel/edit/owner\_stop отсутствуют | sending | — | COMMIT намерения подготовки до запуска; зафиксировать входной base/tree и command/profile revision; будущие CheckRun/Verdict этого дерева ещё не требуются |
| planned | `send` | step = push_main; final transaction rechecks current Task rev/gen/subject, Gate id + workflow\_rev/policy\_rev, scope, dependencies, publishing Hold/capacity, base, checks, review и отсутствие pending cancel/edit/owner\_stop | sending | — | COMMIT разрешённого old_oid/new_oid до network call; config/policy edit до COMMIT снимает старый Gate; после COMMIT исход устанавливается по remote |
| planned | `send` | step = push_branch/pr; текущие Task rev/gen/subject, target ref/PR и разрешённая policy, scope, SecretScan и publishing ресурсы допустимы; pending cancel/edit/owner\_stop отсутствуют | sending | — | COMMIT намерения до remote call; push_branch не пишет main, pr создаёт/обновляет PR и не сливает его; допуск main отдельно принадлежит push_main |
| planned | `send` | step = cleanup; custody, Workspace ownership and writer exit are proven. Checkout and branch removal also require the exact archive ref and current cleanup policy and Gate. | sending | — | Commit each effect before Git. The archive is created before the removal Gate opens. See the [code map](../code-map.toml) for the Stage 7 implementation anchors. |
| planned | `pending_cancel` | step != cleanup; в Task pending есть cancel, edit или owner\_stop | cancelled | — | шаг не начат; событие step\_cancelled применяет сохранённые намерения по установленному порядку |
| planned | `cleanup_rejected` | step = cleanup; относящийся к Workspace Gate отклонён | cancelled | — | Workspace остаётся archived; Task done/cancelled не меняется |
| sending | `ok` | исход операции подтверждён её источником | done | — | сохранить receipt/OID по step; только push_main порождает Task step\_merged, другие операции продолжают фиксированный pipeline либо завершают cleanup |
| sending | `rebase_passed` | step = merge_test; main сдвинулся; merge-tree без конфликта; обязательные checks прошли на новом дереве либо configured required set явно пуст | done | — | зафиксировать новый base/tree immutable Candidate; remote effect не выполнялся; текущие pending атомарно выбирают Task step\_cancelled или step\_rebased |
| sending | `empty_squash` | step = squash; candidate.tree = текущий origin/main tree; checks/review и все текущие gates относятся к тому же base/tree/rev/gen/policy | done | — | new\_oid = наблюдённый существующий origin/main head; push не выполнялся; Task получает step\_empty\_squash |
| sending | `rejected_known` | конфликт, красная проверка, lease\_lost | failed | — | класс исхода |
| sending | `no_answer` | — | unknown | — | — |
| unknown | `origin_reachable` | step = push_branch/push_main; new_oid достижим из целевого remote ref | done | — | receipt по фактическому ref; только push_main даёт Task step\_merged |
| unknown | `origin_at_old` | step = push_branch/push_main; sender terminal/no in-flight request; authoritative origin read показывает ожидаемый старый OID | failed | — | доказан not\_sent; применить pending, иначе held(infra) |
| unknown | `source_applied` | step = merge_test/checks/squash/pr/cleanup; авторитетный источник подтвердил эффект именно этого step/id/input | done | — | сохранить CheckRun/локальный OID/PR receipt/workspace evidence по виду операции; origin/main не подменяет чужой источник; Task done само по себе не ставить |
| unknown | `source_absent` | step = merge_test/checks/squash/pr/cleanup; исходный worker/request завершён, источник доказал отсутствие эффекта именно этого step/id/input | failed | — | not\_sent; повтор допустим только после применения pending и свежего допуска; отсутствие PR в eventual search не является таким доказательством |
| unknown | `remote_unreadable` | step != cleanup; источник текущего step недоступен или не даёт доказанного исхода | = | — | не повторять effect; через integrate\_ttl — step\_unknown, Task в held(integration\_unknown); отпустить ticket, сохранить pending; имя события охватывает и недоступный локальный readback |
| unknown | `remote_unreadable` | step = cleanup; источник Workspace недоступен или не даёт доказанного исхода | = | — | Task остаётся done/cancelled; Workspace archived/quarantine, Event/уведомление; bounded readback этого Step продолжается без повторного удаления |

При открытии базы миграция 219 отмечает прежние ожидания входа. После сверки исполнения транзакция восстановления один раз переводит их в ожидание провайдера по маршруту текущей попытки и возвращает события Hold для публикации. При откате транзакции миграция остаётся незавершённой. Без подходящей попытки владелец получает `blocked:access`. Отдельно миграция 215 или 218 назначает пробу Integration для прежних причин `unexpected`, `failed`, `forge_failed` и `ci_deadline`. Пауза владельца сохраняется.

При отказе из-за конфигурации Store в одной транзакции закрывает неотправленный Step, освобождает ticket и сохраняет на Task ревизии workflow и настроек публикации. Смена любой ревизии запускает [повторный допуск](integrator.md#область-ожидания-публикации) после проверки pending и custody. `task.publication_requeued` выдаёт новый ticket. Смена workflow требует `workflow_recheck`. Для общего OID отказ CI или истечение срока сначала вызывает `train_split`.

Классы исхода шага и переход Task: ok для push_main — step\_merged; остальные ok продолжают фиксированный pipeline. Rebase выбирает step\_rebased/step\_cancelled по текущим pending; проверенный empty_squash — step\_empty\_squash. Conflict/red одиночного кандидата — step\_rejected, red пакета — train_split; lease\_lost — step\_lease\_lost. Network до sending — backoff; без ответа после sending — unknown и чтение источника соответствующего step, step\_unknown только если сверка не решила. Сверка push_main, увидевшая main на другом tip без outgoing OID, даёт step\_lease\_lost и из held(integration\_unknown): lease на frozen base больше не может совпасть, main не откатывается. После доказанного not_sent сначала применяются pending. Неотправка, отказ подготовки, отказ lease без изменения ветки или истечение срока CI до отправки main ведут через `step_blocked` в held(infra). Для cleanup эти Task-события не создаются: каждый исход меняет только Step/Workspace по правилу выше; доказанный not_sent допускает новый cleanup Step после свежего Gate/ownership допуска, неизвестный исход — только readback.

`queue_ticket` — Event.seq первой постановки Candidate в `queued`, а не отдельная очередь. Обычный `queue_turn`, rebase без повторного review и rebase с exact Verdict reuse сохраняют его; `step_lease_lost` освобождает ticket и ставит повторную попытку в хвост с новым Event.seq. Если свежий merge-tree меняет review identity, `step_rebased` возвращает Task в `review` с тем же ticket; до первого review_ttl ticket сохраняет приоритет при возврате. Выборка головы и пакета пропускает review. `review_accept` до TTL возвращает Candidate с исходным ticket. TTL/aux crash/любой уход в held/owner Gate/edit/reject/cancel/unknown освобождают reservation и очищают ticket; повторная постановка получает новый Event.seq и идёт в хвост. Это не долгий merge lock и не второй queue state machine.

A Step that reaches the origin wait deadline before authorizing a push retains its
local preparation or planned phase. The Task enters `held(integration_unknown)`
and the Step keeps the repository fenced. Apply pending owner controls while
the Step is still unsent. Otherwise, once origin/main is readable, the unsent
Step ends with a recorded failure and the Candidate returns to the FIFO tail for
fresh preparation. A Step that authorized a push uses exact outgoing-OID
readback and retains pending controls until settlement.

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
| CheckRun | queued, running, passed, failed, error, superseded | `subject_key = {task, rev, gen, kind, base, tree, commit, payload_digest?}` — значение полей Candidate либо frozen Task.result no\_change; не ссылка на будущий ReviewSubject. `artifact = subject.commit` (Candidate.commit или frozen base\_oid). ошибка инфраструктуры требует сверки, временный сбой допускает повтор после паузы; failed — красная проверка; passed только при исполненной проверке: skipped, 0 собранных тестов, пропуск из-за отсутствующего ключа или зависимости — error; обязательная проверка без CheckRun (MISSING) и с потерянным исходом (UNKNOWN) — тоже error. Пустой configured required set фиксируется отдельно и требует review, а не фиктивный CheckRun. superseded (новая ревизия, subject или gen) — процесс раннера снимается, поздний результат пишет только Event; source = local или ci | passed, failed, error, superseded |
| Workspace | active, quarantine, archived, removed | active → archived (archive-ref) → removed; active → quarantine (остановка не подтверждена); quarantine → archived после сверки; kind = local (worktree) или remote (ветка провайдера, заморожена по OID) | removed |

### Проверка автоматов

Команда `swarm-dev automata` читает таблицы из этого файла; таблица событий и переходы остаются единственным списком. Она проверяет имена машин/колонок, объявление каждого события, все разрешённые пары (состояние, событие), отсутствие строк вне «Где», взаимное исключение и покрытие поддержанных числовых/конечных guard-разбиений, `prev`, достижимость состояний, выход из нефинальных состояний, отсутствие исходящих рёбер из финальных, путь к финалу и состав/сброс счётчиков. `prev` разворачивается только к состояниям, из которых Task действительно могла уйти в held; Gate и held targets учитываются в графе отдельно.

Количество состояний, строк переходов и полей counters выводит `swarm-dev automata` для проверяемого SHA. Отдельная вручную обновляемая копия этих чисел не задаёт контракт.

Проверка смысла свободного русского текста guard невозможна без ручной спецификации его предиката. Для таких условий скрипт ловит дубликаты, безусловные ветки рядом с условными и повторяющиеся значения известных конечных условий; формальное покрытие проверяется для явных числовых и pending-предикатов. Результат — структурная проверка контракта, не доказательство корректности бизнес-смысла.

The architecture ratchet compares the compiled admission reducer with these tables by entity, source state, event, guard label and destination state. The Gate and write columns remain normative text. Equal rows do not prove equal guard semantics.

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
evidence = "красные проверки после swarm task done, кандидат a1b2"
stderr_tail = ""       # последние 4 КиБ stderr харнесса, если причина в процессе
```

Stop пишет task controller; в колонке «Кто ставит» и в поле origin — источник факта. Классификация из разбора ссылается на Stop и отображается как derived projection, не меняя исходное событие и доказательства. Текст или неструктурированная ошибка провайдера даёт только `provider_hint` с action = none: это информационный Event/Stop без перехода Task или смены route. Переход в held(provider) даёт только `provider_hold` после действующего Hold route/Account (структурный сигнал либо предохранитель маршрута) и отсутствия разрешённой замены.

| reason | Кто ставит | action | Переход Task |
| --- | --- | --- | --- |
| false\_done | task controller | продолжение; при той же ошибке на новой подаче — analysis | running или held(analysis) |
| review\_rejected | review | steer; на 3-й раз analysis | running или held(analysis) |
| no\_progress | детектор | steer; на 2-й раз analysis | = или held(analysis) |
| native\_progress\_stalled | Runtime: native silence and no verified process-family CPU/IO growth for 30 minutes | owner notification with evidence and exact-turn readback; no automatic interrupt or retry | =, original turn remains unknown under its binding |
| harness\_died | supervisor | resume | = (тот же gen) |
| restart\_limit | supervisor: 3 падения за 10 минут | analysis | held(analysis) |
| launch\_failed | supervisor: ошибка запуска класса other | hold | held(infra) |
| aux\_failed | supervisor: отказ инфраструктуры analyst/manager | hold | held(analysis) либо прежний held(children) |
| blocked:\<тип> | агент; blocked:permission, blocked:secret\_scan и blocked:owner\_stop — swarm | hold | held(blocked:\<тип>) |
| dependency | task controller | hold | held(dependency) |
| provider\_hint | runtime/classifier: Event `error` с текстом или без structured provider code | none | нет; только Event/Stop, не создаёт Hold и не меняет route |
| provider\_hold | supervisor: действующий Hold route/Account (структурный сигнал либо предохранитель маршрута) | hold | held(provider) |
| cloud\_terminal\_failed | cloud plugin: terminal state failed/cancelled без owner cancel | analysis | held(analysis) |
| invalid\_result\_kind | task controller: terminal cloud payload не соответствует Task.kind или не имеет обязательного содержимого | analysis | held(analysis) |
| route\_unavailable | supervisor: Hold и explicit fallback после доказанной остановки старого writer | hold; Gate replace\_executor | held(gate:replace\_executor) |
| infra | check runner: ошибка runner; supervisor: отказ launch; cloud import: terminal id + read-only retry | hold | held(infra) |
| gate:\<вид> | task controller | hold | held(gate:\<вид>) |
| children | task controller после split | hold | held(children) |
| integration\_unknown | интегратор | hold: сверка sender и origin до доказанного исхода; held\_ttl повторяет readback | held(integration\_unknown) |
| Отказ до отправки | интегратор | Смена настроек запускает повторный допуск. При доказанной неотправке из-за временного сбоя допуск проверяется после паузы. | held(причина конфигурации) или held(infra) |

Названия действий: none — записать информационную причину без команды; ping — короткое сообщение «ты здесь?» без смены задачи; steer — подсказка в текущий или следующий ход; interrupt — прервать ход, сессия остаётся; resume — продолжить сессию; analysis — остановить исполнителя и поставить задачу разборщику; hold — ждать снятия структурной причины.

Источники и проверка — [карта кода](../code-map.toml), [сценарии](scenarios.md).

# Состояния и события задачи

> Состояния и события задачи, сверенные и уточнённые 02.12.2026. Общая суть — [ARCHITECTURE.md](../ARCHITECTURE.md), навигация — [INDEX.md](../INDEX.md).

**Зачем.** Состояния задачи и её события, на которые опираются контроллеры, runtime и интегратор: строка Task в Store и таблица событий Task.

**Владеет.** Строка Task в Store; таблица событий Task.

**Input and output.** The Task event table defines allowed sources. An event outside its allowed states returns `transition_not_allowed` without changing Task, Attempt, counters or outbox. Final Tasks record late events without changing lifecycle. An allowed event whose guards fail returns `guard_not_satisfied` without effect. The Store rejects stale rev/gen/attempt_id before applying a transition. Agent and command automata have their own contracts.

**Инварианты.**
- Любой эффект Attempt привязан к текущим task_id, rev, gen и attempt_id; результат не текущего Attempt отклоняется до таблицы. claim для Task не в ready отвечает task_busy тоже до таблицы.
- Для каждой пары (состояние, событие) из «Где» есть переход; остальные пары отклоняются общим правилом выше. Финальные Task записывают поздние события в Event и не меняют lifecycle/definition; подтверждённый расход сохраняется за исходным Attempt.
- Условия строк одной пары взаимоисключающие и покрывают допустимые варианты входа; «—» означает единственную безусловную ветвь.
- Любое изменение Task, требующее команды Runtime, атомарно записывает scoped command intent с op_id и текущими task_id/rev/gen/attempt_id. Команда публикуется только после COMMIT; неизвестный исход не повторяется вслепую.
- Живой Attempt — starting или running (parked — не живой, сессия сохранена); не больше одного Runtime в running на Workspace. У каждой роли одно текущее назначение. Отозванный local Attempt занимает Workspace до подтверждённого выхода процесса; пометка orphan сама по себе слот не освобождает. Remote session учитывается в квоте аккаунта до подтверждения терминального состояния провайдером.

**Зависит от.** [core.md](core.md) (сущности). Читают: [task-controller.md](task-controller.md), [runtime.md](runtime.md), [integrator.md](integrator.md).

**Статус.** Целевые переходы обновлены 02.12.2026.

**Неподключённый переход, сверка 09.12.2026.** Строки unblocked ниже остаются целевыми: действующего wire-метода task.unblock и соответствующего входа reducer нет. Owner pause, infra и Gate уже имеют свои способы продолжения. Для подтверждённого локального результата blocked:secret_scan и infra:secret_scan повторная проверка идёт через существующие Task control и CheckRun. Она не открывает текущий результат до подтверждённой чистой квитанции. Analyst, cloud import, publication Gate и потерянная custody не переходят на этот путь; [P9g](../backlog.md#p9-точный-вход-и-восстановление) остаётся открытым.

---

## 14. Контракты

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
counters = { review_rejects = 0, stop_blocks = 0, replacements = 0, no_progress_turns = 0, no_progress = 0, cant = 0 }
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

Для report и no_change payload неизменяемый; `payload_digest` берётся из сохранённого содержимого. no_change закрепляет `base_oid`, tree, payload и evidence_ref в Task.result до запуска проверок; отсутствие diff само по себе не доказывает выполнение критериев. `CheckRun.subject_key = {task, rev, gen, kind, base, tree, commit, payload_digest?}` — значение, а не ссылка на ReviewSubject: change использует Candidate identity и `commit = Candidate.commit`, no_change использует frozen `base = commit = base_oid` и payload digest, без фиктивного Candidate. Workflow задаёт artifact как `subject.commit`. До ревью изменения должны пройти проверки `accept_review`. Предмет ревью — сам Candidate. Отложенные проверки `merge` выполняются на подготовленной вершине пакета. Для no_change до ревью нужен полный набор проверок, ссылки на их квитанции входят в ReviewSubject. Пустой configured required set сохраняется явно вместе с workflow_rev, без фиктивного passed CheckRun; и change, и no_change тогда требуют review. Reviewer принимает или отклоняет только текущий subject. `Verdict.subject` — ReviewSubject для review и AnalysisSubject {task_id, rev, gen, held_reason, packet_digest} для анализа; ни один Verdict нельзя применить к другому subject.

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
| `cloud_result` | cloud plugin: terminal status всегда закрывает Attempt; immutable result import/SecretScan может быть retried из held(infra) по тому же provider terminal id | running, held |
| `checks_red` | project check runner or Task result scope verification | checking |
| `secret_scan_finding` | Betterleaks reports a finding for the frozen Git range | checking, held |
| `secret_scan_recovered` | A durable Owner-requested scan passed for that exact local result | held |
| `secret_scan_unavailable` | Betterleaks cannot provide a settled result for the frozen Git range | checking, held |
| `checks_green` | task controller: все configured required checks passed либо набор явно пуст в текущем workflow | checking |
| `check_infra` | раннер упал | checking |
| `review_accept` | ревьюер | review |
| `review_reject` | ревьюер | review |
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
| `edit` | task.edit владельца, менеджера или согласованный вердикт edit разборщика | НЕФИНАЛЬНЫЕ |
| `cancel` | swarm task cancel владельца | НЕФИНАЛЬНЫЕ |
| `blocked` | агент: swarm task blocked [текст] | running |
| `dep_cancelled` | task controller: зависимость cancelled | ready, held |
| `provider_hold` | supervisor: подтверждён применимый Hold route/Account | claimed, running |
| `route_wait` | task controller: local refusal of an unsent retained or adopted Start | claimed, running |
| `route_restored` | task controller: the retained route is current and admission permits Start | held |
| `route_provider_wait` | task controller: an existing provider Hold applies after the route becomes current | held |
| `runtime_died` | supervisor: runtime текущего executor Attempt умер, процессы вышли | claimed, running, checking |
| `host_rebooted` | supervisor: prior boot proves local writer exit but not the native outcome | claimed, running |
| `resume_failed` | supervisor: Runtime того же executor Attempt не смог возобновиться | running |
| `aux_died` | supervisor: старт или Runtime текущего reviewer/analyst/manager завершился ошибкой; также analyst не дал вердикта или manager не дал допустимого плана | review, held |
| `review_turn_unknown` | task detector: ход текущего reviewer завершился unknown после внутренней ошибки harness, которая не доказывает ни успех, ни провал | review |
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

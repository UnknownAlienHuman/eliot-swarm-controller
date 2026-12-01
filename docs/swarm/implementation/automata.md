# Контракты задачи и автоматы

> Целевые контракты автоматов, сверенные и уточнённые 01.12.2026. Общая суть — [ARCHITECTURE.md](../ARCHITECTURE.md), связи — [GRAPH.md](../GRAPH.md), навигация — [INDEX.md](../INDEX.md).

**Зачем.** Точные форматы и переходы, на которые опираются контроллеры, runtime и интегратор. Это единственное место, где перечислены события Task, канонические переходы Task, Attempt, Delivery, IntegrationStep и Gate, счётчики и причины остановок. Скрипт [check.py](../tools/check.py) читает таблицы прямо из этого файла.

**Владеет.** Формат task.md; строка Task в Store; таблица событий Task; переходы Task, Attempt, Delivery, IntegrationStep, Gate; fencing по rev/gen/attempt_id; scoped outbox команд Runtime; счётчики Task и правила их сброса; жизненные циклы CheckRun и Workspace; закрытые списки видов Gate, вердиктов разбора и причин Stop; правила времени (монотонные часы).

**Вход и выход.** Таблицы переходов в этом файле — канонический Markdown-контракт. Текущий `check.py` читает только этот файл и проверяет структуру таблиц и описанные ниже инварианты. На этапе 2, при реализации reducer в eliot-core, генератор будет сверять поля «Из», «Событие», «Условие», «В» с этими таблицами; дополнительные поля останутся нормативной частью контракта. Таблица событий Task определяет разрешённые состояния. Событие вне указанных состояний отклоняется как `transition_not_allowed` без изменения Task, Attempt, счётчиков или outbox; событие в финальном состоянии игнорируется с записью Event. Если пара разрешена состоянием, но ни одно условие её строк не выполнено, запрос отклоняется как `guard_not_satisfied` без эффекта. Несовпадение rev/gen/attempt_id отклоняется до reducer. Агентский автомат и автомат команд описываются их собственными контрактами, а не переходами Task в этом файле.

**Инварианты.**
- Любой эффект Attempt привязан к текущим task_id, rev, gen и attempt_id; результат не текущего Attempt отклоняется до таблицы. claim для Task не в ready отвечает task_busy тоже до таблицы.
- Для каждой пары (состояние, событие) из «Где» есть переход; остальные пары отклоняются общим правилом выше. Финальные Task записывают поздние события в Event и не меняются.
- Условия строк одной пары взаимоисключающие и покрывают допустимые варианты входа; «—» означает единственную безусловную ветвь.
- Любое изменение Task, требующее команды Runtime, атомарно записывает scoped command intent с op_id и текущими task_id/rev/gen/attempt_id. Команда публикуется только после COMMIT; неизвестный исход не повторяется вслепую.
- Живой Attempt — starting или running (parked — не живой, сессия сохранена); не больше одного Runtime в running на Workspace. У каждой роли одно текущее назначение. Отозванный local Attempt занимает Workspace до подтверждённого выхода процесса; пометка orphan сама по себе слот не освобождает. Remote session учитывается в квоте аккаунта до подтверждения терминального состояния провайдером.
- Каждый Task counter имеет одно правило увеличения, область действия и сброса в таблице ниже; добавление counter, события, вида Gate или причины Stop требует правки спецификации и check.py.

**Зависит от.** [core.md](core.md) (сущности). Читают: [task-controller.md](task-controller.md), [runtime.md](runtime.md), [integrator.md](integrator.md).

**Статус.** 01.12.2026: `python3 -I docs/swarm/tools/check.py docs/swarm/implementation/automata.md` — 0 проблем; 5/5 адресных временных мутаций checker отклонил. Строковое совпадение не доказывает смысл свободного текста условия; проверяемые числовые и конечные разбиения валидируются отдельно.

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
gate_wait = { kind = "", to = "", gen = 0 }   # переход, который ждёт решения Gate
pending = []                  # отложенные намерения во время шага интегратора: cancel | edit | budget
gen = 3                       # n текущего Attempt роли executor; у новой Task 0
parent = "T-7"                # родитель: цель или задача, которую разделили
children = []                 # дочерние задачи после split
depends = ["T-40"]
workflow_rev = 12             # ревизия workflow.toml: записывается при claim; после swarm workflow edit открытая Task берёт новую на своём следующем переходе
route = "codex/gpt-x/acct-1"
branch = "swarm/T-42-g3"
candidate = { rev = 5, gen = 3, base = "c3d4...", tree = "e5f6...", commit = "a1b2...", source = "local" }
review_subject = { kind = "code_candidate", task_id = "T-42", rev = 5, gen = 3, base = "c3d4...", tree = "e5f6...", commit = "a1b2..." } # or report/no_change payload subject below
hard = false
budget = { attempts_left = 2, wall_left_min = 180, usd_left = "unknown" }   # usd_left = число или "unknown" (подписка); при создании: attempts → attempts_left, wall_hours × 60 → wall_left_min, usd → usd_left
counters = { false_done = 0, review_rejects = 0, stop_blocks = 0, replacements = 0, no_progress_turns = 0, no_progress = 0, silence = 0, restarts_10min = 0, cant = 0, turn_deadlines = 0, tool_deadlines = 0, auto_extends = 0 }   # no_progress_turns — ходы без прогресса; no_progress — выданные сигналы; auto_extends — авто-продления бюджета, на задачу не сбрасывается
merged_oid = ""
```

#### ReviewSubject для ревью

`ReviewSubject` неизменяем и хранится в Store вместе с Task revision. Verdict всегда ссылается на точный `review_subject`; этот typed subject сам содержит task_id/rev/gen и один из вариантов:

| kind | Идентичность subject | Использование |
| --- | --- | --- |
| code_candidate | Candidate {task_id, rev, gen, base, tree, commit} | `result_change` после зелёных проверок; no-change/report Candidate не создаёт |
| report | {task_id, rev, gen, payload_digest} от принятого report payload | `result_report` при review = true |
| no_change | {task_id, rev, gen, payload_digest} от объяснения no-change | `result_no_change`, всегда требует ревью |

В таблицах Verdict.review_subject и Verdict.analysis_subject обозначают типизированные варианты одного поля Verdict.subject, а не независимые копии.

Для report и no_change payload неизменяемый; `payload_digest` берётся из сохранённого содержимого. Reviewer принимает или отклоняет только текущий subject. `Verdict.subject` — ReviewSubject для review и AnalysisSubject {task_id, rev, gen, held_reason, packet_digest} для анализа; ни один Verdict нельзя применить к другому subject.

`definition` — полный неизменяемый снимок ревизии задачи: исходный запрос, цель, критерии, обязательные источники, проверки, scope, kind, review, depends и ограничения. При create/edit Store записывает его вместе с Task и полным payload `export_pending` в одной транзакции; Git получает экспортированную копию после COMMIT и не является единственным хранилищем принятого задания. Поля `request`, `scope`, `kind`, `review` и `depends` — индексированные reducer-проекции той же ревизии, а не независимые источники.

Время. Все сроки (TTL, дедлайны хода, wall-бюджет) считаются по монотонным часам процесса, который их держит; в Store пишется прошедшее время на момент записи, а не стенное время истечения. Скачок системных часов сроки не сдвигает. Живой Runtime продолжает отсчитывать wall-бюджет, пока демон недоступен, сохраняет прошедшее время в своём журнале и при переподключении передаёт его Store; рестарт демона не перезапускает и не паузит таймер Runtime. Если Runtime остановлен по daemon_lost_min, перед остановкой он фиксирует остаток; после его нового запуска Task продолжается с этим остатком.

Группы состояний в таблице: АГЕНТ = claimed, running, checking, review, queued; РАБОЧИЕ = АГЕНТ и integrating; НЕФИНАЛЬНЫЕ = ready, РАБОЧИЕ и held. «=» — состояние не меняется (переход записывается как Stop или Event). «prev» — значение prev\_status. «игнор» — событие принято и записано в Event, состояние не меняется, причина в последней колонке. Строка с gate в режиме owner вместо целевого состояния ведёт в held(gate:\<вид>) и пишет gate\_wait; одобрение выполняет записанный переход. Колонка «Где может прийти» — единственный список допустимых исходных состояний события; вне него событие отклоняется, кроме событий в done/cancelled, которые записываются как проигнорированные.

### События Task

| Событие | Кто порождает | Где может прийти |
| --- | --- | --- |
| `claim` | планировщик | ready |
| `launch_ok` | runtime: харнесс начал первый ход | claimed |
| `launch_failed` | runtime или supervisor | claimed |
| `claim_ttl` | таймер claim\_ttl | claimed |
| `result_change` | агент: swarm done для kind = change | running |
| `result_no_change` | агент: swarm done --no-change с обоснованием | running |
| `result_report` | агент: swarm done для kind = report | running |
| `checks_red` | check runner или gitleaks | checking |
| `checks_green` | check runner | checking |
| `check_infra` | раннер упал или вышел check\_ttl | checking |
| `review_accept` | ревьюер | review |
| `review_reject` | ревьюер | review |
| `review_ttl` | таймер review\_ttl | review |
| `queue_turn` | очередь интегратора | queued |
| `step_merged` | интегратор: IntegrationStep.new_oid (фактический проверенный squash OID) достижим из origin/main | integrating |
| `step_rejected` | интегратор: конфликт или красная проверка после одного повтора | integrating |
| `step_lease_lost` | интегратор: push --force-with-lease отклонён, main сдвинулся | integrating |
| `step_cancelled` | интегратор: шаг был planned и отменён по pending | integrating |
| `step_unknown` | интегратор: исход неизвестен после сверки | integrating |
| `step_unexpected` | интегратор: ответ вне известных классов | integrating |
| `integrate_ttl` | таймер integrate\_ttl | integrating |
| `edit` | task.edit владельца или менеджера | НЕФИНАЛЬНЫЕ |
| `cancel` | swarm cancel владельца | НЕФИНАЛЬНЫЕ |
| `blocked` | агент: swarm blocked \<тип> | running |
| `budget_exhausted` | task controller | РАБОЧИЕ |
| `dep_cancelled` | task controller: зависимость cancelled | ready, held |
| `provider_hold` | supervisor: Hold на route, разрешённой замены нет | claimed, running |
| `runtime_died` | supervisor: runtime текущего executor Attempt умер, процессы вышли | claimed, running, checking |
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
| `children_done` | task controller: все дочерние done | held |
| `child_cancelled` | task controller: дочерняя cancelled | held |
| `reconcile_reachable` | сверка: IntegrationStep.new_oid достижим из origin/main | held |
| `reconcile_absent` | сверка: ref на ожидаемом старом OID | held |
| `infra_fixed` | владелец или проба раннера | held |

### Переходы Task

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| ready | `claim` | все depends в done; область не пересекается с идущими; есть route без Hold и в пределах max\_live − reserve; при числовом usd\_left у route известна цена; attempts\_left > 0; обратное давление в норме (определение — [task-controller.md](task-controller.md), «Ход работы») | claimed | — (claim с этапа 3) | Одна Store-транзакция: Task → claimed; Attempt n = gen+1 → starting; Task.gen = n; branch и workflow\_rev; scoped launch intent в command outbox с новым op\_id. Worktree/profile preparation и запуск Runtime выполняются только после COMMIT. У cloud executor branch провайдера забирается в refs/swarm/cloud/\<task>-g\<n> (cloud-agents.md). |
| claimed | `launch_ok` | — | running | — | Attempt → running |
| claimed | `launch_failed` | — | ready | — | Attempt → lost; n использован, attempts\_left не списан (хода не было); Hold на route только при ошибке класса route (auth, quota) |
| claimed | `claim_ttl` | — | ready | — | Attempt → stopping; runtime, поднявшийся позже, получает отказ по gen |
| running | `result_change` | есть новый коммит на ветке текущего generation/Attempt | checking | — | Candidate {rev, gen, base = merge-base с origin/main, tree, commit}; пишет task controller |
| running | `result_change` | нового коммита нет, false\_done < 2 после этого | = | — | Stop false\_done, steer «коммита нет»; false\_done+1 |
| running | `result_change` | нового коммита нет, false\_done = 2 после этого | held(analysis) | — | Stop false\_done, action = analysis; ход прерывается, Attempt parked |
| running | `result_no_change` | — | review | — | ревью обязательно для no\_change при любом review (ревьюер назначается и при review = false); до этапа 4 метод `swarm done --no-change` отвергается до таблицы (ответ unsupported; агенту: сделать изменение или swarm blocked) |
| running | `result_report` | review = true | review | — | Candidate не создаётся; ревью читает отчёт |
| running | `result_report` | review = false | done | accept\_review | приёмка по gate |
| checking | `checks_red` | false\_done < 2 после этого | running | — | Stop false\_done; false\_done+1; агент получает вывод проверок без секретов |
| checking | `checks_red` | false\_done = 2 после этого | held(analysis) | — | Stop false\_done, action = analysis; ход прерывается, Attempt parked |
| checking | `checks_green` | review = true | review | — | CheckRun passed на candidate.commit |
| checking | `checks_green` | review = false | queued | — | то же |
| checking | `check_infra` | CheckRun.error_retries = 1 после этого | = | — | новый CheckRun; повтор на том же Candidate |
| checking | `check_infra` | CheckRun.error_retries = 2 после этого | held(infra) | — | Stop infra; владелец получает уведомление |
| review | `review_reject` | review\_rejects < 3 после этого; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | running | — | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; замечания уходят executor Attempt |
| review | `review_reject` | review\_rejects = 3 после этого; Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject | held(analysis) | — | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; Stop review\_rejected, action = analysis; executor Attempt parked |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = code\_candidate; kind = change; result != no\_change | queued | accept\_review | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; Verdict review на этом кандидате |
| review | `review_accept` | Verdict.author\_attempt\_id = текущий reviewer Attempt; Verdict.review\_subject = Task.review\_subject; ReviewSubject.kind = report при kind = report или no\_change при result = no\_change | done | accept\_review | Verdict записан; reviewer Attempt → stopping, stop intent в outbox; Verdict review |
| review | `review_ttl` | — | = | — | id текущего reviewer отзывается в транзакции; если Attempt starting/running — stop_requested и stop intent в outbox, если lost/parked — команда не повторяется вслепую; затем назначается новый reviewer attempt\_id на том же ReviewSubject, а запуск ждёт обычного admission; запоздалый Verdict и resume старого id отклоняются |
| queued | `queue_turn` | candidate.base = origin/main или merge-tree без конфликта и проверки результата зелёные | integrating | merge | IntegrationStep planned |
| integrating | `step_merged` | pending содержит edit (включая edit вместе с cancel) | done | — | merged\_oid = IntegrationStep.new_oid, то есть фактический проверенный squash OID, достижимый из origin/main; edit становится новой Task с parent; cancel не откатывает merge и получает уведомление |
| integrating | `step_merged` | pending не содержит edit, но содержит cancel | done | — | merged\_oid = IntegrationStep.new_oid; cancel не откатывает merge, владелец получает уведомление; budget снимается |
| integrating | `step_merged` | pending не содержит ни edit, ни cancel | done | — | merged\_oid = IntegrationStep.new_oid; budget intent снимается: завершённую Task не удерживаем по budget |
| integrating | `step_rejected` | pending содержит cancel (приоритет над edit и budget) | cancelled | — | ветка в archive-ref; edit и budget снимаются |
| integrating | `step_rejected` | pending содержит edit и не содержит cancel | running | — | rev+1; после перехода применить pending budget, если он есть |
| integrating | `step_rejected` | pending не содержит ни edit, ни cancel, budget отсутствует | running | — | причина агенту; Candidate снят |
| integrating | `step_rejected` | pending не содержит ни edit, ни cancel, budget присутствует | held(budget) | — | prev = running; Candidate снят; budget применяется после возвращения в running |
| integrating | `step_lease_lost` | pending содержит cancel (приоритет над edit и budget) | cancelled | — | ветка в archive-ref; edit и budget снимаются |
| integrating | `step_lease_lost` | pending содержит edit и не содержит cancel | running | — | rev+1; если есть pending budget, применить его после edit |
| integrating | `step_lease_lost` | pending не содержит ни edit, ни cancel | queued | — | в конец очереди; кандидат перепроверяется на новом main; budget intent снимается |
| integrating | `step_cancelled` | pending содержит cancel (приоритет над edit и budget) | cancelled | — | шаг до sending снят; edit и budget снимаются |
| integrating | `step_cancelled` | pending содержит edit и не содержит cancel | running | — | rev+1; если есть pending budget, применить его после edit |
| integrating | `step_unknown` | — | held(integration\_unknown) | — | задача выходит из очереди |
| integrating | `step_unexpected` | — | held(integration\_unexpected) | — | задача выходит из очереди |
| integrating | `integrate_ttl` | — | = | — | сверка шага с origin |
| ready | `edit` | правка добавляет невыполненные depends | ready | — | rev+1; Task остаётся ready, но claim не пройдёт, пока depends не done |
| ready, claimed, running | `edit` | правка не добавляет невыполненных depends | = | — | rev+1; для текущего executor атомарно обновляется authorized_rev без gen/attempt_id; допуски старой rev сняты; running получает revision.changed и принимает новый вывод только после safe-boundary ACK и перечитки task.md/context |
| claimed, running | `edit` | правка добавляет невыполненную зависимость | игнор | — | отказ клиенту: сначала остановить или дождаться; правка не применена |
| checking, review, queued | `edit` | — | running | — | rev+1; Candidate, CheckRun, Gate и старые role verdicts superseded; reviewer отозван/stop intent; executor сохраняет gen/attempt_id с authorized_rev=rev+1; revision.changed; проверки и ревью заново |
| integrating | `edit` | — | = | — | pending += edit; применяется после исхода шага |
| held | `edit` | held\_reason = blocked:unclear | prev | — | rev+1; текущее назначение analyst отзывается с stop intent; executor сохраняет gen/attempt_id и получает authorized_rev=rev+1; если prev — checking, review или queued, то running после revision.changed ACK |
| held | `edit` | held\_reason = gate:\<вид> | prev | — | rev+1; открытые Gate superseded; analyst отзывается с stop intent, executor сохраняет gen/attempt_id и получает authorized_rev=rev+1; если prev — checking, review или queued, то running после revision.changed ACK |
| held | `edit` | другие причины | = | — | rev+1; причина остаётся; analyst отзывается с stop intent, executor сохраняет gen/attempt_id и получает authorized_rev=rev+1; revision.changed принимается на safe-boundary ACK |
| ready, claimed, running, checking, review, queued, held | `cancel` | — | cancelled | — | Attempt → stopping (из starting и parked тоже), ветка в archive-ref; открытые дочерние Task получают cancel; Hold-резерв, остаток бюджета и открытые Gate освобождаются безусловно |
| integrating | `cancel` | — | = | — | pending += cancel; применяется после исхода шага |
| running | `blocked` | blocked reason не cant либо cant = 1 после этого | held(blocked:\<тип>) | — | Stop blocked:\<тип>; сессия сохраняется для resume, Attempt parked |
| running | `blocked` | blocked reason = cant; cant = 2 после этого без новой причины | held(analysis) | — | Stop blocked:cant, action = analysis; Attempt parked |
| claimed, running, checking, review, queued | `budget_exhausted` | — | held(budget) | — | Stop budget; для running ход доигрывается до конца или до дедлайна хода, затем Attempt parked (сессия сохранена) |
| integrating | `budget_exhausted` | — | = | — | pending += budget; после исхода шага — held(budget) с prev = running, только если исход вернул задачу в running; иначе pending budget снимается |
| ready | `dep_cancelled` | — | held(dependency) | dependency | Gate dependency: при dependency = "auto" — decided\_by = auto, задача ждёт dep\_resolved без запроса владельца; при owner — Gate владельцу |
| held | `dep_cancelled` | — | = | — | причина меняется на dependency, если была другая, prev сохраняется |
| claimed | `provider_hold` | — | ready | — | Attempt → stopping; n использован |
| running | `provider_hold` | — | held(provider) | — | ход прерывается, сессия сохраняется, Attempt parked; другой аккаунт сам не выбирается (раздел 7 [↗](routing.md)) |
| claimed | `runtime_died` | — | ready | — | как launch\_failed |
| running | `runtime_died` | restarts\_10min < 3 после этого | = | — | Stop harness\_died с кодом выхода; resume той же сессии тем же Attempt (lost → running), новый Runtime |
| running | `runtime_died` | restarts\_10min = 3 после этого | held(analysis) | — | Stop restart\_limit; route получает Hold cooldown; Attempt остаётся lost до вердикта |
| checking | `runtime_died` | — | = | — | Attempt → lost (runtime\_unreachable), процессы подтверждённо вышли; при возврате в running — resumed (тот же n) |
| running | `silence` | silence < 2 после этого | = | — | Stop silence, action = ping |
| running | `silence` | silence = 2 после этого | = | — | Stop silence, action = interrupt, затем resume |
| running | `silence` | silence = 3 после этого | held(analysis) | — | Stop silence, action = analysis; ход прерывается, Attempt parked |
| running | `no_progress` | no_progress_turns = 15; no_progress = 1 после этого; F/K известны и неизменны | = | — | Stop no_progress, action = steer; сигнал выдаётся один раз после порога в 15 завершённых ходов без прогресса |
| running | `no_progress` | no_progress_turns = 16; no_progress = 2 после этого; после steer F/K всё ещё известны и неизменны, Candidate/report не появился | held(analysis) | — | Stop no_progress, action = analysis; ход прерывается, Attempt parked |
| running | `turn_deadline` | turn\_deadlines < 2 после этого | = | — | Stop turn\_deadline, action = interrupt, затем resume с сообщением |
| running | `turn_deadline` | turn\_deadlines = 2 после этого | held(analysis) | — | Stop turn\_deadline, action = analysis; ход прерывается, Attempt parked |
| running | `tool_deadline` | tool\_deadlines < 2 после этого | = | — | Stop tool\_deadline: группа процессов инструмента снимается, агент получает сообщение |
| running | `tool_deadline` | tool\_deadlines = 2 после этого | held(analysis) | — | Stop tool\_deadline, action = analysis; ход прерывается, Attempt parked |
| held | `gate_approved` | held\_reason = gate:\<вид> | gate\_wait | — | выполняется записанный переход; для replace\_executor — gen+1 через протокол остановки |
| held | `gate_rejected` | вид claim или budget\_extend | cancelled | — | причина владельца в Stop |
| held | `gate_rejected` | вид accept\_review или merge | running | — | причина агенту; Candidate снят |
| held | `gate_rejected` | вид replace\_executor | running | — | тот же gen: Attempt parked → starting или lost → resumed; причина в Stop |
| held | `gate_rejected` | вид dependency | = | — | причина владельца в Stop; задача ждёт dep\_resolved или cancel |
| held | `gate_rejected` | вид analysis\_verdict | held(analysis) | — | вердикт отклонён, нужен другой разборщик |
| held | `unblocked` | held\_reason = blocked:\<тип> | prev | — | ответ владельца доставляется агенту |
| held | `budget_extended` | held\_reason = budget; событие прошло Gate | prev | — | budget += порция; auto\_extends += 1 только при decided\_by = auto (решение owner не увеличивает); при auto\_extends = max\_auto\_extends auto не выдаётся; prev = running — Attempt parked → starting (resume\_requested) |
| held | `dep_resolved` | held\_reason = dependency | ready | — | depends исправлены; если была правка — rev+1 |
| held | `hold_lifted` | held\_reason = provider | prev | — | resume на том же route |
| held | `infra_fixed` | held\_reason = infra | checking | — | новый CheckRun |
| held | `verdict` | Verdict = continue, edit, mark\_hard; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | running | analysis\_verdict | тот же gen: Attempt parked → starting (resume\_requested) или lost → resumed; continue: steer с подсказкой; edit: rev+1; mark\_hard: hard = true; analyst Attempt → stopping, stop intent в outbox |
| held | `verdict` | Verdict = replace или restart\_clean; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | running | replace\_executor | gen+1 через протокол остановки; restart\_clean — новая ветка от main, старая в archive-ref; analyst Attempt → stopping |
| held | `verdict` | Verdict = split; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | held(children) | analysis\_verdict | дочерние задачи с parent; executor и analyst Attempt → stopping с outbox intents |
| held | `verdict` | Verdict = cancel; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | cancelled | analysis\_verdict | ветка в archive-ref; analyst Attempt → stopping с outbox intent |
| held | `verdict` | held\_reason = integration\_\*, Verdict = requeue; author\_attempt\_id = текущий analyst Attempt; Verdict.analysis\_subject = текущий held subject | queued | analysis\_verdict | действие по прочитанному origin; analyst Attempt → stopping с outbox intent |
| held | `children_done` | held\_reason = children | done | — | done родителя без собственного OID |
| held | `child_cancelled` | held\_reason = children | held(dependency) | dependency | Gate dependency (по режиму dependency): убрать дочернюю, поправить или отменить |
| held | `reconcile_reachable` | held\_reason = integration\_unknown | done | — | merged\_oid = IntegrationStep.new_oid по доказательству достижимости |
| held | `reconcile_absent` | held\_reason = integration\_unknown | queued | — | шаг не дошёл до remote |

Финальные состояния: done и cancelled. События, пришедшие в финальное состояние с корректной привязкой, — игнор с записью Event. Во всех остальных нефинальных состояниях событие вне «Где может прийти» отклоняется как `transition_not_allowed`, без изменения Task и связанных сущностей. Некорректные или устаревшие rev/gen/attempt_id отклоняются до таблицы и не становятся переходами или счетчиками. `hard` — флаг после 3 замен: любой следующий Stop с action = analysis идёт к разборщику другой семьи моделей, бюджет продлевается только через budget\_extend в режиме owner.

### Fencing и scoped outbox команд Runtime

Неизменная идентичность Attempt — (`attempt_id`, `task_id`, `role`, `n`); для executor `n = Task.gen`. `authorized_rev` — изменяемая привязка разрешённой ревизии, а не часть идентичности Attempt. Принятая правка Task атомарно повышает `Task.rev` и `Attempt.authorized_rev` для текущего executor и сохраняет gen и attempt_id. Resume запускает новый Runtime с тем же Attempt. Замена executor создаёт новый Attempt с `n = Task.gen + 1` только после подтверждённой остановки прежнего владельца Worktree или его помещения в quarantine. У одной Task есть не больше одного текущего авторизованного Attempt каждой роли; отозванные, останавливаемые и orphan Attempts остаются отдельными записями. Отозванный local Attempt занимает Workspace до подтверждённого выхода процесса; пометка orphan сама по себе слот не освобождает. Remote session занимает квоту аккаунта до подтверждения терминального состояния провайдером. Одновременно в `running` может быть только один Runtime на Workspace.

Каждая команда или бизнес-ответ участника несёт аутентифицированные `task_id`, `rev`, `gen`, `attempt_id` и `op_id`. Store сверяет их с текущим назначением до таблицы переходов: executor должен совпадать с `Task.gen`, `Task.rev` и `Attempt.authorized_rev`; reviewer/analyst — с текущим назначением своей роли, ревизией и поколением. Runtime подтверждает новую ревизию только после безопасной границы: старый native turn завершён или остановлен и drained, затем Runtime перечитал task.md/context, применил `revision.changed` и отправил ACK. Новые бизнес-выводы принимаются только после этого ACK. Запоздалый вывод старого turn сохраняет старые rev и evidence и отклоняется как superseded; его нельзя переотметить новой ревизией.

Любой переход Task в `review` или `held(analysis)` — единое атомарное назначение роли: в одной Store-транзакции записываются переход Task, неизменяемый subject/evidence, новое текущее назначение соответствующей роли с новым `attempt_id` и `authorized_rev`, и scoped start intent в outbox. Для review назначаются reviewer и текущий `ReviewSubject`; для held(analysis) — analyst и `AnalysisSubject` с пакетом разбора. Это правило относится ко всем входящим строкам канонической таблицы, в том числе result_no_change, result_report, checks_green, эскалациям детектора и review_reject. Если `attempts_left = 0`, переход в held(analysis) заменяется held(budget): analyst не назначается и start intent не создаётся. `review_ttl` тем же протоколом отзывает прежнее назначение и создаёт новое на прежнем subject; TTL продлевается только вместе с успешной фиксацией назначения/start intent. Фактический запуск начинается после admission, разрешения прежнего Runtime той же Workspace и проверки max_live/account quota; если прежний Attempt stopping/orphan остаётся, он учитывается при квоте. Одна текущая авторизация роли не означает, что старый процесс исчез.

Verdict несёт `author_attempt_id` и subject. Review Verdict принимается только от текущего reviewer и при равенстве `Verdict.review_subject = Task.review_subject`: typed `code_candidate` включает Candidate {task_id, rev, gen, base, tree, commit}, а `report` и `no_change` — digest неизменяемого payload вместе с task_id/rev/gen. Поэтому для report/no_change не требуется и не создаётся Candidate. Analysis Verdict привязан к текущему `AnalysisSubject`, включая digest пакета разбора. События CheckRun, IntegrationStep, Gate и Runtime связываются с собственным id и соответствующими rev/gen.

При edit текущий Attempt отзывается от старой ревизии для бизнес-команд, но остаётся адресуемым на отдельном supervisor lifecycle канале. В Store та же транзакция повышает `Task.rev` и `authorized_rev`, помечает команды/вердикты старой ревизии superseded и создаёт `revision.changed` с новым контекстом. Старый Runtime должен безопасно завершить или остановить и drained текущий turn, перечитать task.md/context и подтвердить новую ревизию до следующего хода. Его старые turn outputs остаются привязаны к старой rev. Даже отозванный Attempt принимает supervisor stop intent и может отправить аутентифицированное `stop_confirmed`/`confirmed_gone` для совпадающих attempt_id/runtime_id/op_id; такое lifecycle evidence разрешено независимо от authorized_rev, но может менять только Attempt/Workspace cleanup, не Task result, counters или Verdict. Повтор op_id с тем же digest возвращает прежний результат; тот же id с другим смыслом отклоняется. Событие Task `runtime_died` относится только к executor Runtime; гибель reviewer или analyst меняет только их Attempt на lost, а Task остаётся в review/held до TTL, повтора или следующего действительного результата. Принятые review/analysis Verdict и review timeout в той же транзакции переводят соответствующий role Attempt через `stop_requested`, отзывают бизнес-разрешение и создают stop intent; запоздалый бизнес-результат уже не пройдёт fencing. Переход Task в done/cancelled отзывает все бизнес-разрешения и записывает stop intents.

Scoped outbox нужен только для команд Runtime, порождённых переходом Task; это не общий outbox произвольных внешних эффектов. В той же транзакции, что и переход, Store записывает intent с `op_id`, task_id, rev, gen, attempt_id, операцией и её адресатом. У claim в этой транзакции появляются Task → claimed, Attempt → starting и launch intent; подготовка профиля/Worktree и запуск выполняются после COMMIT. Только после COMMIT диспетчер публикует intent. После рестарта pending intent можно безопасно опубликовать по тому же op_id; если команда перешла в sending, а подтверждение потеряно, её исход — unknown и перед продолжением требуется сверка. Повтор неизвестного stop/resume/interrupt или другой команды, способной начать новый эффект, не выполняется вслепую.

`CounterObservation` — внутренняя durable-команда task controller, не отдельный бизнес-переход Task. Для завершённого turn idempotency key — (`attempt_id`, `runtime_id`, `native_turn_id`); для Stop hook — (`attempt_id`, `runtime_id`, `hook_event_id`). Digest является сохранённым содержимым observation, отдельным от ключа. Store возвращает тот же outcome для повтора ключа с тем же digest и отклоняет `id_conflict` для того же ключа с иным digest. Observation сохраняет исходные task_id/rev/gen и runtime sequence; replay не переотмечает его текущей rev. Допустимые ещё не принятые observations из runtime journal replay-ятся в порядке runtime sequence ровно один раз; turn, привязанный к прежней rev или отозванному Attempt, не обновляет счётчики. В одной Store-транзакции записываются observation, снимок и изменения `no_progress_turns`/`no_progress`/`stop_blocks`, а при пороге — derived `no_progress` transition, Stop и соответствующий scoped outbox intent.

Hook сообщает block только после Store COMMIT; при недоступном Store Runtime сначала fsync-ит единственное решение и его key/digest в собственный journal — это durable commit для ответа hook — и только затем отвечает. После reconnect journal reconciles сохранённое решение в Store ровно один раз по исходному key/digest; повторный reconcile не вызывает второй native block или повторный hook reply. Сброс и увеличение no-progress используют только известные F/K: неизвестный или неполный снимок не доказывает ни прогресс, ни отсутствие прогресса и не изменяет эти серии. `stop_blocks` обнуляется только когда известны и одновременно изменились оба F и K.

`provider_hint` — информационная причина Stop/Event для текстовой или неструктурированной ошибки провайдера: `action = none`, без перехода Task и без смены route. Только структурированный Hold на route порождает `provider_hold`; для running он ведёт в held(provider). Обычный сигнал застоя идёт по уже определённому detector в held(analysis), а решение владельца или analyst — по существующим Gate/Verdict.

### Счётчики Task

Все изменения счётчика и соответствующий Event/Stop фиксируются одной Store-транзакцией. Счётчики, не помеченные иначе, принадлежат Task; каждая серия, которая сбрасывается при gen+1, отмечена явно в таблице. История Stop/Event при этом сохраняется. `no_progress_turns` — серия завершённых ходов без доказанного прогресса; `no_progress` — число выданных событий-эскалаций, это разные поля. Отсутствующий или неполный F/K — неизвестный результат: он не увеличивает и не сбрасывает no-progress.

| Счётчик | Увеличение | Сброс / срок действия | Область |
| --- | --- | --- | --- |
| false\_done | result\_change без нового коммита или checks\_red после результата | При checks\_green, который принимает результат, и при gen+1 | подряд, executor Task |
| review\_rejects | review\_reject от текущего reviewer Attempt | При review\_accept и при gen+1 | подряд, Candidate/Task |
| stop\_blocks | Каждый уникальный Stop hook observation, который блокирует завершение хода | Только когда F и K оба известны и изменились; инструмент, resume и косметический diff не сбрасывают | Task |
| replacements | replace или restart\_clean, когда выделен gen+1 | Не сбрасывается | Task lifetime |
| no\_progress\_turns | Каждый уникальный завершённый native turn при том же известном полном F и K и без Candidate/report | Сброс только при доказанном прогрессе (изменились известные F и K или принят Candidate/report) либо gen+1; неизвестное F/K, resume и дубликат event_id не меняют значение | подряд, executor Task |
| no\_progress | Первое derived событие no\_progress после 15 таких ходов; второе — следующий уникальный завершённый ход после steer, если известные F/K всё ещё те же и Candidate/report не появился | Сброс вместе с no\_progress\_turns при доказанном прогрессе или gen+1; неизвестное F/K и дубликат не меняют значение | максимум 2 эскалации на серию |
| silence | Каждый подтверждённый порог тишины: ping, interrupt/resume, analysis | Любое новое событие Runtime или CPU activity завершает серию тишины; resume сам по себе не считается сигналом жизни | текущая серия тишины |
| restarts\_10min | Подтверждённая смерть Runtime | Учитываются только смерти в скользящем 10-минутном окне монотонного времени; записи старше окна выбывают | Task, sliding window |
| cant | blocked(cant) без новой причины | Иной тип blocked или доказанный прогресс начинает новую серию | подряд, executor Task |
| turn\_deadlines | Каждый turn\_deadline | Не сбрасывается в рамках Task; второй срок — эскалация независимо от gen | Task lifetime |
| tool\_deadlines | Каждый tool\_deadline | Не сбрасывается в рамках Task; второй срок — эскалация независимо от gen | Task lifetime |
| auto\_extends | Автоматическое budget\_extended | Не сбрасывается; ручное продление не увеличивает это поле | Task lifetime |

Для `no_progress` detector считает 15 уникальных завершённых native turns без прогресса до первого события (steer). Следующий уникальный завершённый turn с теми же известными F/K и без нового Candidate/report даёт второе событие (analysis). CounterObservation атомарно дедуплицирует turn/hook, применяет счётчик и при пороге пишет derived Task transition и outbox; дубликат возвращает прежний outcome. Это поясняет две фазы автомата ниже; оно не меняет порог 15 ходов из task-controller.md. Неизвестный F/K не увеличивает и не сбрасывает no-progress.

Если Store доступен, hook получает block только после Store COMMIT. Если Store offline, runtime сначала fsync-ит единственное решение в runtime journal — это durable commit для ответа hook — и только потом отвечает; reconciliation в Store выполняется ровно один раз по event key+digest и не вызывает второй native block или повторный hook reply. Любое offline observation всё ещё подлежит fencing и не увеличивает счётчик от revoked Attempt или старой rev.

Состояние held хранит источник возврата в `prev_status`: при первом переходе из нефинального состояния в held он равен прежнему статусу; повторное событие в held его не перезаписывает. `prev` допустим только из held и возвращает к этому источнику; переходы, вызванные Gate/Verdict, могут явно перенаправить checking/review/queued в running по правилам таблицы.

done ставят три пути, и других нет: интегратор по доказательству достижимости фактического проверенного squash OID из IntegrationStep.new_oid (kind = change), приёмка по gate accept\_review (kind = report и no\_change; kind = change идёт в queued), task controller для родителя, у которого все дочерние done. Разборщик done не ставит.

Разбор всегда идёт через held(analysis): ход исполнителя прерывается и Attempt паркуется до вердикта (после restart\_limit Attempt уже lost и остаётся lost) (сессия и Workspace сохранены, процессов нет), поэтому в worktree во время разбора нет второго писателя. continue, edit и mark\_hard продолжают ту же сессию; replace, restart\_clean и split переводят parked Attempt в stopping. Если attempts\_left = 0 до запуска разборщика, причина held меняется на budget (prev сохраняется), разборщик не запускается. Это проверяется в каждой строке, которая ведёт в held(analysis): такой переход вместо held(analysis) даёт held(budget).

Зависимости. depends проверяются на циклы при task.create и task.edit. Зависимость в held — просто ожидание. Правка задачи в done не допускается: продолжение — новая Task с parent.

Ограничение этапов 3–6 (решение аудита 01.12.2026). Строки Gate пишутся с этапа 3 только с decided_by = auto; режим owner, inbox и продление владельцем — этап 7. До этапа 7 held(budget) после max_auto_extends выходит только по cancel.

Виды Gate — закрытый список: claim, accept\_review, merge, replace\_executor, budget\_extend, dependency, analysis\_verdict, cleanup, deploy. Добавление вида — правка спецификации и check.py. cleanup и deploy не ведут задачу через held: cleanup — Gate перед переходом Workspace archived → removed после done (отказ оставляет Workspace archived), deploy — зарезервирован до плагина deploy, переходов в первой волне нет.

Смена workflow. Task при claim записывает workflow\_rev. Правка workflow.toml идёт через swarm workflow edit (команда входит в METHODS на этапе 7): демон пишет новую ревизию в work-truth.git; открытые Gate пересчитываются по новому режиму (auto ↔ owner); открытая Task берёт новый workflow\_rev на своём следующем переходе. Прямая правка файла в work-truth.git не читается.

Verdict → переход (одна таблица вместо двух словарей): continue, edit и mark\_hard — running с тем же gen; replace и restart\_clean — running с gen+1 через gate replace\_executor; split — held(children); cancel — cancelled; requeue — только для held(integration\_\*). Stop.action (ping, steer, interrupt, resume, analysis, hold) — это реакция детектора и runtime на событие, а не исход разбора.

### Жизненные циклы остальных сущностей

Живой Attempt — в состоянии starting или running. parked — не живой и не финальный: ход закончен или прерван по held(budget|provider|analysis|blocked:\*) либо Task ушла в review, queued или integrating (исполнитель паркуется, пока Task ждёт ревью, очереди или шага интегратора), процессы вышли, id нативной сессии и Workspace сохранены; в max\_live не считается, Workspace не отдаётся другому Attempt. Для remote parked локальный процесс закрыт, провайдер вернул waiting\_input или терминальное состояние и сообщения ему не шлются; такая сессия всё ещё считается в лимите сессий аккаунта, пока провайдер её держит ([routing.md](routing.md), [runtime.md](runtime.md)). stopping не живой: он не мешает создать gen+1, но Workspace не отдаётся новому Attempt, пока старый не stopped или Workspace не ушёл в quarantine. Инвариант: не больше одного Runtime в running на Workspace.

Attempt создаётся в состоянии starting; единственное финальное состояние — stopped. `attempt_id` неизменен всю жизнь Attempt; новый Runtime при resume не создаёт новый Attempt.

#### Переходы Attempt

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| starting | `launch_ok` | — | running | — | Runtime {kind, pid или external\_ref} |
| starting | `launch_failed` | — | lost | — | причина запуска |
| starting | `stop_requested` | — | stopping | — | отмена во время запуска; runtime, поднявшийся позже, получает отказ по gen |
| running | `runtime_restarted` | attempt_id всё ещё текущий и не отозван | = | — | новый Runtime того же Attempt и того же attempt_id после resume |
| running | `stop_requested` | — | stopping | — | отзыв разрешения записан до запроса |
| running | `runtime_unreachable` | — | lost | — | local: runtime не отвечает; remote: опрос провайдера не удаётся N раз |
| running | `park_confirmed` | Task ушла в review, queued, integrating или held(budget, provider, analysis или blocked:\*); ход закончен или прерван, процессы вышли | parked | — | id нативной сессии; Runtime закрыт |
| stopping | `stop_confirmed` | — | stopped | — | ход закончен, процессы вышли, поток дочитан; remote: провайдер вернул терминальное состояние |
| stopping | `stop_timeout` | — | lost | — | Workspace → quarantine; remote без отмены — сессия помечена orphan |
| parked | `resume_requested` | Task вернулась в running из held, review, queued или integrating; gen и attempt_id не отозваны | starting | — | новый Runtime, тот же n и attempt_id, запуск харнесса с resume сессии; если resume невозможен — gate replace\_executor (gen+1) |
| parked | `stop_requested` | — | stopping | — | отмена, замена исполнителя, вердикт разбора; local: процессов нет, сверка сразу даёт stop\_confirmed; remote: stop\_confirmed по терминальному состоянию провайдера, без отмены — stop\_timeout и orphan |
| lost | `resumed` | старые процессы подтверждённо вышли, сессия та же, gen и attempt_id не отозваны | running | — | новый Runtime, тот же n и attempt_id |
| lost | `confirmed_gone` | — | stopped | — | сверка: процессов нет (local) или провайдер вернул терминальное состояние (remote) |

#### Переходы Delivery

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| stored | `pick` | — | sending | — | runtime пишет sending в свой журнал с fsync до записи в харнесс |
| stored | `stale` | старый gen или ревизия | rejected | — | — |
| stored | `deadline` | у сообщения есть deadline, и он прошёл | expired | — | — |
| sending | `harness_ack` | — | applied | — | id хода или ответ RPC; для облака — «провайдер принял» |
| sending | `ack_lost` | — | unknown | — | — |
| sending | `runtime_restarted` | — | unknown | — | после рестарта нельзя знать, ушла ли запись; повтор — новая Delivery с тем же id envelope и следующим номером попытки (ключ — envelope, получатель, попытка), и только если протокол харнесса идемпотентен по id |

Ephemeral-сообщения (прогресс, подсказки) в Delivery не входят: они живут в памяти runtime, при переполнении отбрасываются, в Store не пишутся.

#### Переходы IntegrationStep

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| planned | `send` | — | sending | — | маркер sending с fsync до сетевого вызова |
| planned | `pending_cancel` | в Task pending есть cancel или edit | cancelled | — | шаг не начат |
| sending | `ok` | — | done | — | новый OID |
| sending | `rejected_known` | конфликт, красная проверка, lease\_lost | failed | — | класс исхода |
| sending | `no_answer` | — | unknown | — | — |
| unknown | `origin_reachable` | — | done | — | OID достижим из origin/main |
| unknown | `origin_at_old` | ref на ожидаемом старом OID | failed | — | класс not\_sent: шаг не дошёл до remote; Task остаётся в integrating, новый шаг planned того же кандидата в голове очереди; второй not\_sent подряд — step\_unexpected |
| unknown | `remote_unreadable` | — | = | — | очередь стоит; через integrate\_ttl — step\_unknown, Task в held(integration\_unknown) |

Классы исхода шага и переход Task: ok — step\_merged; conflict и red — step\_rejected; lease\_lost — step\_lease\_lost; network до sending — повтор с backoff; без ответа после sending — шаг unknown и чтение origin, step\_unknown только если сверка не решила; not\_sent — новый шаг, второй подряд — step\_unexpected; всё прочее — step\_unexpected.

#### Переходы Gate

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| open | `approve` | — | approved | — | кто решил: auto или владелец |
| open | `reject` | — | rejected | — | причина |
| open | `superseded` | новая ревизия, кандидат или gen | superseded | — | — |

#### Жизненный цикл CheckRun и Workspace

| Сущность | Состояния | Переходы | Финальные |
| --- | --- | --- | --- |
| CheckRun | queued, running, passed, failed, error, superseded | `error_retries` начинает с 0 на Candidate и считает инфраструктурные ошибки этого Candidate; error (раннер упал или вышел check\_ttl) даёт один новый CheckRun; failed после одного повтора — красная проверка; passed только при исполненной проверке: skipped, 0 собранных тестов, пропуск из-за отсутствующего ключа или зависимости — error; обязательная проверка без CheckRun (MISSING) и с потерянным исходом (UNKNOWN) — тоже error, не green; superseded (новая ревизия, кандидат или gen) — процесс раннера снимается, запоздалый результат пишется в Event и не влияет на Task; source = local или ci | passed, failed, error, superseded |
| Workspace | active, quarantine, archived, removed | active → archived (archive-ref) → removed; active → quarantine (остановка не подтверждена); quarantine → archived после сверки; kind = local (worktree) или remote (ветка провайдера, заморожена по OID) | removed |

### Проверка автоматов

Скрипт [check.py](../tools/check.py) читает таблицы из этого файла; таблица событий и переходы остаются единственным списком. Он проверяет имена машин/колонок, объявление каждого события, все разрешённые пары (состояние, событие), отсутствие строк вне «Где», взаимное исключение и покрытие поддержанных числовых/конечных guard-разбиений, `prev`, достижимость состояний, выход из нефинальных состояний, отсутствие исходящих рёбер из финальных, путь к финалу и состав/сброс счётчиков. `prev` разворачивается только к состояниям, из которых Task действительно могла уйти в held; Gate и held targets учитываются в графе отдельно.

| Автомат | Состояний | Строк | Проблем |
| --- | --- | --- | --- |
| Task | 10 | 88 | 0 |
| Attempt | 6 | 13 | 0 |
| Delivery | 6 | 6 | 0 |
| IntegrationStep | 6 | 8 | 0 |
| Gate | 4 | 3 | 0 |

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

Stop пишет task controller; в колонке «Кто ставит» и в поле origin — источник факта. Классификация из разбора ссылается на Stop и отображается как derived projection, не меняя исходное событие и доказательства. Текст или неструктурированная ошибка провайдера даёт только `provider_hint` с action = none: это информационный Event/Stop без перехода Task или смены route. Переход в held(provider) даёт только `provider_hold` после структурированного Hold на route и отсутствия разрешённой замены.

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
| blocked:\<тип> | агент; blocked:permission и blocked:owner\_stop — swarm | hold | held(blocked:\<тип>) |
| budget | task controller | hold | held(budget) |
| dependency | task controller | hold | held(dependency) |
| provider\_hint | runtime/classifier: Event `error` с текстом или без structured provider code | none | нет; только Event/Stop, не создаёт Hold и не меняет route |
| infra | check runner: две ошибки раннера | hold | held(infra) |
| gate:\<вид> | task controller | hold | held(gate:\<вид>) |
| children | task controller после split | hold | held(children) |
| integration\_unknown | интегратор | hold: сверка с origin; не решилась за held\_ttl — analysis | held(integration\_unknown) |
| integration\_unexpected | интегратор | analysis | held(integration\_unexpected) |

Названия действий: none — записать информационную причину без команды; ping — короткое сообщение «ты здесь?» без смены задачи; steer — подсказка в текущий или следующий ход; interrupt — прервать ход, сессия остаётся; resume — продолжить сессию; analysis — остановить исполнителя и поставить задачу разборщику; hold — ждать снятия структурной причины.

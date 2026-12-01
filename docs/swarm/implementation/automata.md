# Контракты задачи и автоматы

> Источник фактов: целевая архитектура v2.6 (27.11.2026). Текст ниже шапки перенесён из неё дословно; «раздел N» и «приложение X» — номера v2.6, ссылка ↗ ведёт туда, где он теперь. Общая суть — [ARCHITECTURE.md](../ARCHITECTURE.md), связи — [GRAPH.md](../GRAPH.md), навигация — [INDEX.md](../INDEX.md).

**Зачем.** Точные форматы и переходы, на которые опираются контроллеры, runtime и интегратор. Это единственное место, где перечислены события Task, все переходы и причины остановок. Скрипт [check.py](../tools/check.py) читает таблицы прямо из этого файла.

**Владеет.** Формат task.md; строка Task в Store; таблица событий Task; переходы Task, Attempt, Delivery, IntegrationStep, Gate; жизненные циклы CheckRun и Workspace; закрытые списки видов Gate, вердиктов разбора и причин Stop; правила времени (монотонные часы).

**Вход и выход.** Таблицы — контракт reducer в eliot-core (с этапа 2: таблица Task генерируется из reducer с колонками Из | Событие | Условие | В, check.py сверяет эти четыре колонки со спецификацией как строки, а Gate и «Что пишется» в сверку не входят; остальные таблицы подключаются, когда появляется их reducer). Агентский автомат (`apply` в crates/eliot-core/src/lib.rs) и автомат команд (`command_transition_allowed` в crates/eliot-core/src/command.rs) в этом файле не описаны: их контракт — код, а тест на каждый запрещённый переход пишется по коду.

**Инварианты.**
- Переходы со старым gen или старой ревизией отвергаются до таблицы; claim для Task не в ready отвечает task_busy тоже до таблицы; события в финальных состояниях — игнор с записью Event.
- Для пары (состояние, событие) условия разных строк различны (детерминизм).
- Живой Attempt — starting или running (parked — не живой, сессия сохранена); не больше одного Runtime в running на Workspace.
- Добавление вида Gate или причины Stop — правка спецификации и check.py.

**Зависит от.** [core.md](core.md) (сущности). Читают: [task-controller.md](task-controller.md), [runtime.md](runtime.md), [integrator.md](integrator.md).

**Статус.** Проверено скриптом: Task 10 состояний / 87 строк / 0 проблем; Attempt 6/13/0; Delivery 6/6/0; IntegrationStep 6/8/0; Gate 4/3/0. Скрипт не проверяет смысл условий.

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
rev = 5
request = "..."               # исходный запрос владельца (поле строки Store); критерии, источники и тексты проверок — в task.md
scope = ["crates/eliot-store/**"]   # область записи (globs) для условия claim «область не пересекается»
kind = "change"               # change | report: что задача сдаёт
review = true                 # нужно ли ревью; при создании копируется из [review] enabled (config.md), задача может переопределить; условия «review = …» в таблице переходов читают это поле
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
hard = false
budget = { attempts_left = 2, wall_left_min = 180, usd_left = "unknown" }   # usd_left = число или "unknown" (подписка); при создании: attempts → attempts_left, wall_hours × 60 → wall_left_min, usd → usd_left
counters = { false_done = 0, review_rejects = 0, stop_blocks = 0, replacements = 0, no_progress = 0, silence = 0, restarts_10min = 0, cant = 0, turn_deadlines = 0, tool_deadlines = 0, auto_extends = 0 }   # auto_extends — авто-продления бюджета, на задачу не сбрасывается
merged_oid = ""
```

Время. Все сроки (TTL, дедлайны хода, wall-бюджет) считаются по монотонным часам процесса, который их держит; в Store пишется прошедшее время на момент записи, а не стенное время истечения. Скачок системных часов сроки не сдвигает. После рестарта демона срок продолжается от записанного остатка.

Группы состояний в таблице: АГЕНТ = claimed, running, checking, review, queued; РАБОЧИЕ = АГЕНТ и integrating; НЕФИНАЛЬНЫЕ = ready, РАБОЧИЕ и held. «=» — состояние не меняется (переход записывается как Stop или Event). «prev» — значение prev\_status. «игнор» — событие принято и записано в Event, состояние не меняется, причина в последней колонке. Строка с gate в режиме owner вместо целевого состояния ведёт в held(gate:\<вид>) и пишет gate\_wait; одобрение выполняет записанный переход.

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
| `step_merged` | интегратор: OID достижим из origin/main | integrating |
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
| `runtime_died` | supervisor: runtime или харнесс умер, остановка подтверждена | АГЕНТ, integrating, held |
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
| `reconcile_reachable` | сверка: OID кандидата достижим | held |
| `reconcile_absent` | сверка: ref на ожидаемом старом OID | held |
| `infra_fixed` | владелец или проба раннера | held |

### Переходы Task

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| ready | `claim` | все depends в done; область не пересекается с идущими; есть route без Hold и в пределах max\_live − reserve; при числовом usd\_left у route известна цена; attempts\_left > 0; обратное давление в норме (определение — [task-controller.md](task-controller.md), «Ход работы») | claimed | — (claim с этапа 3) | одна транзакция; Store собирает ClaimFacts (статусы depends, живые области, route с Hold, max\_live, reserve и ценой, бюджет, backpressure), reducer без ввода-вывода: Task, Attempt n = gen+1 в starting, Task.gen = n, ветка swarm/\<task>-g\<n> (у облачного исполнителя — ветка провайдера, забираемая в refs/swarm/cloud/\<task>-g\<n>, cloud-agents.md), admission запуска, workflow\_rev; поле generation строки агента в нынешнем коде (0 → 1 в dispatch) — фенс нативной сессии, не поколение задачи ([task-controller.md](task-controller.md), «Запуск Task») |
| claimed | `launch_ok` | — | running | — | Attempt → running |
| claimed | `launch_failed` | — | ready | — | Attempt → lost; n использован, attempts\_left не списан (хода не было); Hold на route только при ошибке класса route (auth, quota) |
| claimed | `claim_ttl` | — | ready | — | Attempt → stopping; runtime, поднявшийся позже, получает отказ по gen |
| running | `result_change` | есть новый коммит на ветке поколения | checking | — | Candidate {rev, gen, base = merge-base с origin/main, tree, commit}; пишет task controller |
| running | `result_change` | нового коммита нет, false\_done < 2 после этого | = | — | Stop false\_done, steer «коммита нет»; false\_done+1 |
| running | `result_change` | нового коммита нет, false\_done = 2 после этого | held(analysis) | — | Stop false\_done, action = analysis; ход прерывается, Attempt parked |
| running | `result_no_change` | — | review | — | ревью обязательно для no\_change при любом review (ревьюер назначается и при review = false); до этапа 4 метод `swarm done --no-change` отвергается до таблицы (ответ unsupported; агенту: сделать изменение или swarm blocked) |
| running | `result_report` | review = true | review | — | Candidate не создаётся; ревью читает отчёт |
| running | `result_report` | review = false | done | accept\_review | приёмка по gate |
| checking | `checks_red` | false\_done < 2 после этого | running | — | Stop false\_done; false\_done+1; агент получает вывод проверок без секретов |
| checking | `checks_red` | false\_done = 2 после этого | held(analysis) | — | Stop false\_done, action = analysis; ход прерывается, Attempt parked |
| checking | `checks_green` | review = true | review | — | CheckRun passed на candidate.commit |
| checking | `checks_green` | review = false | queued | — | то же |
| checking | `check_infra` | первая ошибка на кандидате | = | — | новый CheckRun |
| checking | `check_infra` | вторая ошибка | held(infra) | — | Stop infra; владелец получает уведомление |
| review | `review_accept` | kind = change | queued | accept\_review | Verdict review на этом кандидате |
| review | `review_accept` | kind = report или result = no\_change | done | accept\_review | Verdict review |
| review | `review_reject` | review\_rejects < 3 после этого | running | — | Stop review\_rejected; замечания уходят агенту |
| review | `review_reject` | review\_rejects = 3 после этого | held(analysis) | — | Stop review\_rejected, action = analysis; Attempt parked |
| review | `review_ttl` | — | = | — | другой ревьюер |
| queued | `queue_turn` | candidate.base = origin/main или merge-tree без конфликта и проверки результата зелёные | integrating | merge | IntegrationStep planned |
| integrating | `step_merged` | pending пуст | done | — | merged\_oid |
| integrating | `step_merged` | в pending есть edit | done | — | merged\_oid; правка становится новой задачей с parent; владелец получает уведомление |
| integrating | `step_merged` | в pending есть cancel | done | — | merged\_oid; отмена не применяется (main не откатываем); уведомление |
| integrating | `step_rejected` | pending пуст | running | — | причина агенту; Candidate снят |
| integrating | `step_rejected` | в pending есть cancel | cancelled | — | ветка в archive-ref |
| integrating | `step_rejected` | в pending есть edit (без cancel) | running | — | rev+1 |
| integrating | `step_lease_lost` | pending пуст | queued | — | в конец очереди; кандидат перепроверяется на новом main |
| integrating | `step_lease_lost` | в pending есть cancel | cancelled | — | ветка в archive-ref |
| integrating | `step_lease_lost` | в pending есть edit (без cancel) | running | — | rev+1 |
| integrating | `step_cancelled` | в pending есть cancel | cancelled | — | шаг до sending снят |
| integrating | `step_cancelled` | в pending только edit | running | — | rev+1 |
| integrating | `step_unknown` | — | held(integration\_unknown) | — | задача выходит из очереди |
| integrating | `step_unexpected` | — | held(integration\_unexpected) | — | задача выходит из очереди |
| integrating | `integrate_ttl` | — | = | — | сверка шага с origin |
| ready, claimed, running | `edit` | правка не добавляет невыполненных depends | = | — | rev+1; допуски сняты; running получает команду revision.changed с ack и обязательной перечиткой task.md |
| claimed, running | `edit` | правка добавляет невыполненную зависимость | игнор | — | отказ клиенту: сначала остановить или дождаться; правка не применена |
| checking, review, queued | `edit` | — | running | — | rev+1; Candidate, CheckRun и Gate superseded; проверки и ревью заново |
| integrating | `edit` | — | = | — | pending += edit; применяется после исхода шага |
| held | `edit` | held\_reason = blocked:unclear | prev | — | rev+1; если prev — checking, review или queued, то running |
| held | `edit` | held\_reason = gate:\<вид> | prev | — | rev+1; открытые Gate superseded; если prev — checking, review или queued, то running |
| held | `edit` | другие причины | = | — | rev+1; причина остаётся |
| ready, claimed, running, checking, review, queued, held | `cancel` | — | cancelled | — | Attempt → stopping (из starting и parked тоже), ветка в archive-ref; открытые дочерние Task получают cancel; Hold-резерв, остаток бюджета и открытые Gate освобождаются безусловно |
| integrating | `cancel` | — | = | — | pending += cancel; применяется после исхода шага |
| running | `blocked` | не «не могу» второй раз подряд | held(blocked:\<тип>) | — | Stop blocked:\<тип>; сессия сохраняется для resume, Attempt parked |
| running | `blocked` | «не могу» второй раз подряд | held(analysis) | — | Stop blocked:cant, action = analysis; Attempt parked |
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
| review, queued, integrating, held | `runtime_died` | — | игнор | — | Attempt уже parked, процесса нет; при возврате в running — resume\_requested |
| running | `silence` | silence < 2 после этого | = | — | Stop silence, action = ping |
| running | `silence` | silence = 2 после этого | = | — | Stop silence, action = interrupt, затем resume |
| running | `silence` | silence = 3 после этого | held(analysis) | — | Stop silence, action = analysis; ход прерывается, Attempt parked |
| running | `no_progress` | no\_progress < 2 после этого | = | — | Stop no\_progress, action = steer |
| running | `no_progress` | no\_progress = 2 после этого | held(analysis) | — | Stop no\_progress, action = analysis; ход прерывается, Attempt parked |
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
| held | `budget_extended` | held\_reason = budget | prev | — | budget += порция; auto_extends += 1 (decided\_by = auto); при auto_extends = max\_auto\_extends auto не выдаётся; prev = running — Attempt parked → starting (resume\_requested) |
| held | `dep_resolved` | held\_reason = dependency | ready | — | depends исправлены; если была правка — rev+1 |
| held | `hold_lifted` | held\_reason = provider | prev | — | resume на том же route |
| held | `infra_fixed` | held\_reason = infra | checking | — | новый CheckRun |
| held | `verdict` | Verdict = continue, edit, mark\_hard | running | analysis\_verdict | тот же gen: Attempt parked → starting (resume\_requested) или lost → resumed; continue: steer с подсказкой; edit: rev+1; mark\_hard: hard = true |
| held | `verdict` | Verdict = replace или restart\_clean | running | replace\_executor | gen+1 через протокол остановки; restart\_clean — новая ветка от main, старая в archive-ref |
| held | `verdict` | Verdict = split | held(children) | analysis\_verdict | дочерние задачи с parent; Attempt → stopping |
| held | `verdict` | Verdict = cancel | cancelled | analysis\_verdict | ветка в archive-ref |
| held | `verdict` | held\_reason = integration\_\*, Verdict = requeue | queued | analysis\_verdict | действие по прочитанному origin |
| held | `children_done` | held\_reason = children | done | — | done родителя без собственного OID |
| held | `child_cancelled` | held\_reason = children | held(dependency) | dependency | Gate dependency (по режиму dependency): убрать дочернюю, поправить или отменить |
| held | `reconcile_reachable` | held\_reason = integration\_unknown | done | — | merged\_oid по доказательству |
| held | `reconcile_absent` | held\_reason = integration\_unknown | queued | — | шаг не дошёл до remote |

Финальные состояния: done и cancelled. События, пришедшие в финальное состояние, — игнор с записью Event (запоздалые сигналы, старый gen). Переходы со старым gen или старой ревизией отвергаются до таблицы. hard — флаг после 3 замен: любой следующий Stop с action = analysis идёт к разборщику другой семьи моделей, бюджет продлевается только через budget\_extend в режиме owner.

done ставят три пути, и других нет: интегратор по доказательству достижимости OID (kind = change), приёмка по gate accept\_review (kind = report и no\_change; kind = change идёт в queued), task controller для родителя, у которого все дочерние done. Разборщик done не ставит.

Разбор всегда идёт через held(analysis): ход исполнителя прерывается и Attempt паркуется до вердикта (после restart\_limit Attempt уже lost и остаётся lost) (сессия и Workspace сохранены, процессов нет), поэтому в worktree во время разбора нет второго писателя. continue, edit и mark\_hard продолжают ту же сессию; replace, restart\_clean и split переводят parked Attempt в stopping. Если attempts\_left = 0 до запуска разборщика, причина held меняется на budget (prev сохраняется), разборщик не запускается. Это проверяется в каждой строке, которая ведёт в held(analysis): такой переход вместо held(analysis) даёт held(budget).

Зависимости. depends проверяются на циклы при task.create и task.edit. Зависимость в held — просто ожидание. Правка задачи в done не допускается: продолжение — новая Task с parent.

Ограничение этапов 3–6 (решение аудита 01.12.2026). Строки Gate пишутся с этапа 3 только с decided_by = auto; режим owner, inbox и продление владельцем — этап 7. До этапа 7 held(budget) после max_auto_extends выходит только по cancel.

Виды Gate — закрытый список: claim, accept\_review, merge, replace\_executor, budget\_extend, dependency, analysis\_verdict, cleanup, deploy. Добавление вида — правка спецификации и check.py. cleanup и deploy не ведут задачу через held: cleanup — Gate перед переходом Workspace archived → removed после done (отказ оставляет Workspace archived), deploy — зарезервирован до плагина deploy, переходов в первой волне нет.

Смена workflow. Task при claim записывает workflow\_rev. Правка workflow.toml идёт через swarm workflow edit (команда входит в METHODS на этапе 7): демон пишет новую ревизию в work-truth.git; открытые Gate пересчитываются по новому режиму (auto ↔ owner); открытая Task берёт новый workflow\_rev на своём следующем переходе. Прямая правка файла в work-truth.git не читается.

Verdict → переход (одна таблица вместо двух словарей): continue, edit и mark\_hard — running с тем же gen; replace и restart\_clean — running с gen+1 через gate replace\_executor; split — held(children); cancel — cancelled; requeue — только для held(integration\_\*). Stop.action (ping, steer, interrupt, resume, analysis, hold) — это реакция детектора и runtime на событие, а не исход разбора.

### Жизненные циклы остальных сущностей

Живой Attempt — в состоянии starting или running. parked — не живой и не финальный: ход закончен или прерван по held(budget|provider|analysis|blocked:\*) либо Task ушла в review, queued или integrating (исполнитель паркуется, пока Task ждёт ревью, очереди или шага интегратора), процессы вышли, id нативной сессии и Workspace сохранены; в max\_live не считается, Workspace не отдаётся другому Attempt. Для remote parked — провайдер вернул waiting\_input или терминальное состояние и сообщения ему не шлются; такая сессия считается в лимите сессий аккаунта (routing.md), пока провайдер её держит. stopping не живой: он не мешает создать gen+1, но Workspace не отдаётся новому Attempt, пока старый не stopped или Workspace не ушёл в quarantine. Инвариант: не больше одного Runtime в running на Workspace.

#### Переходы Attempt

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |
| starting | `launch_ok` | — | running | — | Runtime {kind, pid или external\_ref} |
| starting | `launch_failed` | — | lost | — | причина запуска |
| starting | `stop_requested` | — | stopping | — | отмена во время запуска; runtime, поднявшийся позже, получает отказ по gen |
| running | `runtime_restarted` | — | = | — | новый Runtime того же Attempt после resume |
| running | `stop_requested` | — | stopping | — | отзыв разрешения записан до запроса |
| running | `runtime_unreachable` | — | lost | — | local: runtime не отвечает; remote: опрос провайдера не удаётся N раз |
| running | `park_confirmed` | Task ушла в review, queued, integrating или held(budget, provider, analysis или blocked:\*); ход закончен или прерван, процессы вышли | parked | — | id нативной сессии; Runtime закрыт |
| stopping | `stop_confirmed` | — | stopped | — | ход закончен, процессы вышли, поток дочитан; remote: провайдер вернул терминальное состояние |
| stopping | `stop_timeout` | — | lost | — | Workspace → quarantine; remote без отмены — сессия помечена orphan |
| parked | `resume_requested` | Task вернулась в running из held, review, queued или integrating, gen не отозван | starting | — | новый Runtime, тот же n, запуск харнесса с resume сессии; если resume невозможен — gate replace\_executor (gen+1) |
| parked | `stop_requested` | — | stopping | — | отмена, замена исполнителя, вердикт разбора; local: процессов нет, сверка сразу даёт stop\_confirmed; remote: stop\_confirmed по терминальному состоянию провайдера, без отмены — stop\_timeout и orphan |
| lost | `resumed` | старые процессы подтверждённо вышли, сессия та же, gen не отозван | running | — | новый Runtime, тот же n |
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

| Сущность | Состояния | Переходы | Финальные |
| --- | --- | --- | --- |
| CheckRun | queued, running, passed, failed, error, superseded | error (раннер упал или вышел check\_ttl) даёт один новый CheckRun; failed после одного повтора — красная проверка; passed только при исполненной проверке: skipped, 0 собранных тестов, пропуск из-за отсутствующего ключа или зависимости — error; обязательная проверка без CheckRun (MISSING) и с потерянным исходом (UNKNOWN) — тоже error, не green; superseded (новая ревизия, кандидат или gen) — процесс раннера снимается, запоздалый результат пишется в Event и не влияет на Task; source = local или ci | passed, failed, error, superseded |
| Workspace | active, quarantine, archived, removed | active → archived (archive-ref) → removed; active → quarantine (остановка не подтверждена); quarantine → archived после сверки; kind = local (worktree) или remote (ветка провайдера, заморожена по OID) | removed |

### Проверка автоматов

Скрипт check.py (приложение В [↗](../tools/README.md)) читает таблицы «События Task» и «Переходы …» прямо из этого раздела, поэтому список событий не составляется отдельно и не может разойтись с текстом. Проверки: достижимость каждого состояния; выход из каждого нефинального; отсутствие переходов из финальных; путь к финалу из любого состояния; полнота — каждое событие из таблицы событий в каждом состоянии, где оно может прийти, имеет строку перехода или игнор; детерминизм — для пары (состояние, событие) условия разных строк различны, и строка без условия не соседствует со строкой с условием; переходы через Gate и prev разворачиваются в рёбра held. Результат на 27.11:

| Автомат | Состояний | Строк | Проблем |
| --- | --- | --- | --- |
| Task | 10 | 87 | 0 |
| Attempt v2.6 | 6 | 13 | 0 |
| Delivery v2.6 | 6 | 6 | 0 |
| IntegrationStep v2.6 | 6 | 8 | 0 |
| Gate | 4 | 3 | 0 |

Что скрипт не ловит: смысл условий (он сравнивает их как строки) и событие, которого нет в таблице событий. С этапа 2 таблица Task генерируется из reducer в eliot-core, и тот же скрипт в режиме сверки двух таблиц сравнивает колонки Из, Событие, Условие и В как строки; колонки Gate и «Что пишется» в сверку не входят (backlog.md, этап 2); остальные автоматы подключаются по мере появления их reducer.

Для каждого события Task в коде указан потребитель; тест reducer связывает событие с переходом и действием, а не только таблицу (ADA SYS-D32). На каждый запрещённый переход — тест с конкретным событием (ADA AUT-R08).

### Stop (причина остановки)

```toml
id = "S-901"
task = "T-42"
attempt = 3
reason = "false_done"  # закрытый список ниже
value = 2
action = "analysis"    # ping | steer | interrupt | resume | analysis | hold
class = ""             # product_defect | check_gap | precondition | environment; пишет разборщик (verdict), иначе пусто
origin = "detector"    # detector | agent | owner | runtime | supervisor | task_controller | check_runner | integrator | reconcile | provider | review | swarm
evidence = "красные проверки после swarm done, кандидат a1b2"
stderr_tail = ""       # последние 4 КиБ stderr харнесса, если причина в процессе
```

Stop пишет task controller; в колонке «Кто ставит» и в поле origin — источник факта. Текст ошибки провайдера — подсказка классификатору (routing.md); переход в held(provider) даёт только событие `provider_hold`.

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
| provider | supervisor: Hold без разрешённой замены | hold | held(provider) |
| infra | check runner: две ошибки раннера | hold | held(infra) |
| gate:\<вид> | task controller | hold | held(gate:\<вид>) |
| children | task controller после split | hold | held(children) |
| integration\_unknown | интегратор | hold: сверка с origin; не решилась за held\_ttl — analysis | held(integration\_unknown) |
| integration\_unexpected | интегратор | analysis | held(integration\_unexpected) |

Названия действий: ping — короткое сообщение «ты здесь?» без смены задачи; steer — подсказка в текущий или следующий ход; interrupt — прервать ход, сессия остаётся; resume — продолжить сессию; analysis — остановить исполнителя и поставить задачу разборщику; hold — ждать снятия причины.

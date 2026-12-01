# Интегратор: очередь merge, squash, push, чистка

> Источник фактов: целевая архитектура v2.6 (27.11.2026). Текст ниже шапки перенесён из неё дословно; «раздел N» и «приложение X» — номера v2.6, ссылка ↗ ведёт туда, где он теперь. Общая суть — [ARCHITECTURE.md](../ARCHITECTURE.md), связи — [GRAPH.md](../GRAPH.md), навигация — [INDEX.md](../INDEX.md).

**Зачем.** Единственный, кто меняет main. Детерминированный актор демона (не LLM), по одному на репозиторий, собирается из существующего git_integration.rs и publication.rs. Плохой merge не пускают предусловия на кандидате, а не доверие агенту.

**Владеет.** Очередь merge; проверка предусловий кандидата; журнал шагов IntegrationStep (пишется до эффекта); check runner (отдельный процесс, пустое окружение); forge-push (единственный держатель токена forge); gitleaks на коммитах агентов. Workspace интегратор не владеет: вызывает функции модуля workspace демона (worktree, ветки, archive-ref, карантин; sweeper — там же).

**Вход.** Candidate {rev, gen, base, tree, commit, source} в состоянии queued; команда swarm merge (только ставит в очередь); события Store.

**Выход.** События Task: step_merged, step_rejected, step_lease_lost, step_cancelled, step_unknown, step_unexpected; CheckRun; push ветки и main через forge-push; чистка.

**Инварианты.**
- Шаг пишется в Store до эффекта, sending — до вызова remote; в одной транзакции с переходом Task.
- Доказательство merge — достижимость OID кандидата из origin/main (merge-base --is-ancestor); трейлеры Swarm-Task/Swarm-Gen — только индекс.
- Push main — только fast-forward на проверенный OID, без force; rev, gen и запрет владельца перепроверяются непосредственно перед push main.
- Непроверенное дерево в main не уходит; пересборка на свежий main — проверки заново.
- Unknown решается только чтением origin; remote не читается — очередь встаёт, агенты работают.
- Один пишущий Attempt на worktree; карантин не удаляется до сверки.
- Команды проверок берутся из main и work-truth.git, а не из ветки агента.

**Зависит от.** [store.md](store.md), [automata.md](automata.md) (IntegrationStep, переходы integrating), [security.md](security.md) (токены, gitleaks), [github.md](plugins/github.md) (ruleset, токены App), [checks.md](plugins/checks.md).

**Статус.** Журнал + чтение origin: 0 потерь и 0 дублей в прототипе (локальный bare-репозиторий, трейлерная версия); проверка достижимости OID не перепрогнана; против настоящего GitHub не проверено (этапы 4–5).

---

## 6. Интегратор: ветки, squash, merge, чистка

### Устройство

Детерминированный актор демона, по одному на репозиторий. Собирается из существующего, а не пишется заново. git\_integration.rs уже держит замороженные регистрацию, базу и OID ветки (FrozenGitIntegrate, git\_integration.rs:88-100, перепроверка перед исполнением 845-935), скретч-worktree с приватным индексом (1054), проверку итогового дерева после проверок (1218-1229) и условный fast-forward через update-ref с ожидаемым старым значением (707-750). Барьер писателей по common\_dir репозитория уже есть: repo\_git\_write\_conflicts\_tx (store lib.rs:5169) не пускает второго Git-писателя в linked worktree того же репозитория; независимые репозитории общей блокировки не требуют. Проверки идут через общий раннер: run\_policy\_check → project\_checks::run\_argv\_with\_index → run\_integration\_process или run\_owned\_process (git\_integration.rs:527, project\_checks.rs:1659, scripts/process.rs:173-216). Второй process runner и check-плагин не нужны. Добавки: Task-ревизия в кандидате, долговечные шаги, проверка секретов перед add --all (publication.rs:405; путь удаляется на этапе 5, проверка переходит на кандидат), восстановленный обход first-parent для squash (коммит f39dd4ef в этом клоне не найден, не проверено), Unix-вариант удаления worktree и стража записи (сейчас только Windows, cleanup.rs:2068-2072).

### Кандидат интеграции

Один замороженный кандидат связывает ревизию Task, поколение, базовый OID и итоговое дерево и коммит. Проверки, ревью и одобрение владельца относятся к кандидату, а не к ветке вообще. Правка задачи (новая ревизия) или включённый ручной gate снимают затронутые допуски. Текущий запрет владельца проверяется непосредственно перед эффектом. Правило эквивалентности явное: squash меняет SHA, но если дерево и база те же, а ревизия задачи и gate не менялись, повторять проверки и ревью не нужно. Пересборка на свежий main меняет дерево, и проверки идут заново (ADA AUT-H20); ревью повторяется, если изменились затронутые им файлы.

swarm merge только ставит кандидата в очередь. Интегратор сам проверяет предусловия на кандидате: gitleaks чист (с этапа 4), проверки зелёные на этом дереве, ревью приняло этот кандидат той же ревизии, gen совпадает со Store, дифф в пределах области и не ослабляет проверки, запрета владельца нет. Чего-то нет — отказ с причиной, задача возвращается.

Модель rust-lang/bors: последовательная очередь, одна проверка за раз, затем fast-forward main ровно на проверенный OID без force; bors сверяет одобренный SHA с head перед стартом тестовой сборки (sanity\_check\_pr, merge\_queue.rs:607-627) и продвигает ветку на commit\_sha собранного кандидата без force (merge\_queue.rs:276-291); перед самим fast-forward сверку не повторяет. Мы повторяем: rev, gen и запрет владельца проверяются непосредственно перед push main. При 5–50 merge в день (допущение) пакеты и bisect не окупаются. Обратное давление для claim (RUL-05; определение — решение аудита 01.12.2026, DEC-13): новая задача берётся, только если (а) почтовые ящики и durable-очередь ниже своих пределов ([core.md](core.md), «Почтовые ящики и обратное давление») и (б) кандидатов в checking, review и queued меньше max(2, число step_merged за последние 60 минут). Порог — гипотеза, пересматривается по замеру; проверка в claim — в ClaimFacts (automata.md, строка claim).

Ключ переиспользования результата проверки — дерево, база, версия команды проверки и окружения; смена любого — новый прогон (ADA SYS-D67). Это ключ результата проверки, а не допуск: допуск кандидата (проверки, ревью, одобрение) связан с его (ревизия, gen, база, дерево) и снимается правкой задачи, даже если результат проверки переиспользуется.

### Журнал шагов

Каждый внешний шаг (rebase, проверки, squash, push ветки, push main, PR, чистка) пишется в Store до выполнения, в одной транзакции с переходом задачи: задача, ревизия, gen, шаг, remote, ref, ожидаемый старый OID, новый OID кандидата, состояние planned, done, unknown, failed. После рестарта незавершённый шаг не повторяется вслепую.

Классы исхода шага вместо счётчика попыток:

- Сеть, 5xx, занятый GitHub до отметки sending — повтор с backoff и jitter. После отметки sending ответа нет — это всегда unknown и чтение origin, слепого повтора нет.
- Красная проверка — один повтор от нестабильного теста, затем задача возвращается исполнителю.
- Push не fast-forward — не ошибка, а новый круг от свежего main.
- Исход неизвестен — интегратор читает origin и проверяет достижимость нового OID из целевой ветки (git merge-base --is-ancestor). Вершина ветки не годится: следующая задача могла уже продвинуть main. Достижим — шаг выполнен, отметить done. Целевая ветка всё ещё на ожидаемом старом OID — шаг не выполнен (failed, класс not\_sent): Task остаётся в integrating, интегратор ставит новый IntegrationStep planned для того же кандидата и того же ожидаемого OID в голову очереди; второй not\_sent подряд — step\_unexpected. origin не читается — очередь стоит; через integrate\_ttl — step\_unknown и held(integration\_unknown). Иначе — задача уходит в held(integration\_unknown). Трейлеры Swarm-Task и Swarm-Gen помогают найти коммит, но доказательством не считаются.
- Неожиданное (исключение, непонятный ответ) — задача уходит в held(integration\_unexpected) без повтора.

Задача в held(integration\_\*) выходит из очереди; integration\_unknown сначала сверяется чтением origin, на разбор с указанием шага задача идёт, только если сверка не решила исход за held\_ttl; следующая задача пересчитывается от фактического origin/main. Это работает, только когда remote доступен и прочитан. Если remote недоступен или неизвестно, какой внешний эффект ещё выполняется, очередь merge встаёт до сверки: удаление записи из очереди не даёт следующей задаче безопасной базы. Агенты при этом работают.

Причина выхода кандидата из очереди (красная проверка, конфликт, правка задачи или отмена) пишется в журнал интегратора вместе с исходом шага. GitHub merge queue устроена так же по сути: упавший PR удаляется из очереди, а стоящие за ним перестраиваются без него (исследование 2026-12-01-r3, https://docs.github.com/en/enterprise-server@3.19/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue). Бисекции там не описано; наша очередь последовательная, поэтому разбиение пакета, как в Mergify (https://docs.mergify.com/merge-queue/batches.md), не нужно.

В прототипе (локальный bare-репозиторий, без сетевых сбоев) слепой повтор не завершил 29 из 100 merge: после падения сразу за push повтор давал пустой squash, запись застревала и блокировала очередь. Это потерянные merge и заблокированная очередь, а не потеря данных Git; дублей не было, потому что squash того же содержимого пуст, а у GitHub merge API или деплоя такой защиты нет. Журнал плюс чтение origin: 0 потерь и 0 дублей.

Если красный сам main, интегратор ставит задачу на починку main с наивысшим приоритетом; ждут только merge, агенты работают.

### Один писатель на worktree

Каждый пишущий агент получает свой worktree и ветку swarm/<task>-g<gen>; дочерние агенты тоже свой (сейчас делят родительский, hierarchy.rs:434-456). Область записи проверяется на каждом коммите через git diff --name-only и ещё раз при merge. Кандидат несёт типы изменений (`git diff --raw -M`: symlink, бинарный файл, переименование, смена mode, добавление, удаление); symlink с целью вне репозитория и любое изменение вне области отклоняются до проверок (ADA CHK-171). Защищённые пути (CI, конфиги линтеров, скрипты проверок, workflow) правит только задача, которая их объявила. Команды проверок интегратор берёт из main и work-truth.git, а не из ветки агента.

### Идемпотентность внешних шагов

- push ветки: --force-with-lease=<ветка>:<ожидаемый SHA>; перед повтором ls-remote.
- push main: только fast-forward на проверенный OID; после потери ответа — проверка достижимости.
- PR: перед созданием ищем PR по head-ветке (так уже делает publication.rs:1455 перед 826).
- merge: доказательство — достижимость OID кандидата из origin/main.
- deploy: только через плагин с ключом (задача, OID); плагин сначала читает версию на цели; компенсация — предыдущая версия.
- API без ключа идемпотентности: маркер в теле объекта, поиск по маркеру перед повтором (предложение, поведение поиска GitHub под нагрузкой не проверено).

Отсутствие результата в поиске при eventual consistency не доказывает неуспех: повтор разрешён только после чтения по ref (authoritative lookup) или после оговорённого окна (ADA AUT-R18). Deploy, когда появится: после выпуска функциональные проверки, ошибки и целостность данных сравниваются с базовой линией; при дефекте — откат и передача трассы и диффа в разбор (ADA AUT-R27).

### Публикация: переписать вход, сохранить эффекты

Нынешняя публикация собирает результат заново из агента, события проверки и рабочего каталога: FrozenGitPublish привязан к агенту и поколению, к прошедшей проверке и к отпечатку грязного worktree (publication.rs:126-229, 1103), и push\_project\_publish принимает именно его (git\_actions.rs:630-633). Когда интегратор выдаёт один проверенный кандидат, вход публикации меняется на Task и ревизию, OID кандидата, цель, ref и ожидаемый старый OID, ревизию регистрации и одобренный endpoint. Переиспользуются проверки endpoint и одобрения владельца, push с чтением remote (git\_actions.rs:804, 921), поиск PR перед созданием и классификация неизвестного исхода; меняется их привязка. FrozenGitPublish, freeze и execute как готовую универсальную реализацию не переносим. После переноса вызывающих удаляются публикация из грязного worktree, её GitPublishTrigger и авто-правило. Это обычные функции в существующих модулях, без нового сервиса публикации.

Squash: принятый кандидат пересобирается на свежий main, проверки идут ещё раз, затем squash с сообщением из заголовка task.md и трейлерами, push через forge-push. Конфликт уходит исполнителю задачей «перебазируй» (у агентных PR текстовые конфликты в 27,67% случаев, ADA ORG-E99).

### Если агент обошёл правила

- Закоммитил в main локально: интегратор переносит коммиты в ветку задачи и сбрасывает локальный main.
- Сделал push, найдя машинные учётные данные: сверка видит на remote SHA, который интегратор не отправлял, прогоняет gitleaks, уведомляет владельца; main защищён ruleset.
- Поменял чужие файлы или ослабил проверки: отказ на ближайшем коммите или при merge.
- Поправил .swarm/task.md: ни на что не влияет.
- Вызвал swarm merge до проверок: кандидат не пройдёт предусловия.
- Прислал сигнал от чужого имени: полномочия берутся из аутентифицированного соединения, а не из SWARM\_TASK.

### Чистка

После merge — удалить ветку локально и на remote, git worktree remove, prune. Ветки задач в работе после gitleaks периодически уходят на remote, чтобы потеря диска не теряла работу. Брошенные worktree удаляет sweeper; несмёрженную работу сохраняем в ref refs/eliot/archive/<ветка> (ветка — swarm/<task>-g<n>; в коде: crates/eliot-daemon/src/router/cleanup.rs:3424 и :3462). Имя refs/swarm/archive в этом документе не совпадало с кодом; его переименование в backlog не записано. Worktree в карантине (остановка старого поколения не подтверждена) sweeper не трогает до сверки. Журналы runtime ротируются по размеру и возрасту.

## Контракт: журнал интегратора (раздел 14)

### Журнал интегратора

```toml
task = "T-42"
rev = 5
gen = 3
step = "push_main"     # merge_test | checks | squash | push_branch | push_main | pr | cleanup
remote = "origin"
ref = "refs/heads/main"
expected_old_oid = "c3d4..."
new_oid = "a1b2..."
candidate = { base = "c3d4...", tree = "e5f6...", commit = "a1b2..." }
state = "planned"      # planned | sending | done | failed | unknown | cancelled
outcome = ""           # ok | conflict | red | lease_lost | auth | network | not_sent | remote_unreadable | unexpected
attempt = 1
```

squash строит коммит из candidate.tree поверх origin/main только если candidate.base = origin/main. Если main сдвинулся, шаг merge\_test считает git merge-tree кандидата и нового main: конфликт — outcome conflict; без конфликта новое дерево проходит обязательные проверки в той же задаче, и только оно отправляется. Непроверенное дерево в main не уходит. Отказ push --force-with-lease — outcome lease\_lost: задача в конец очереди.

Main защищён ruleset: прямой push в main может делать только GitHub App Swarm как bypass actor; force-push и удаление main запрещены всем. Это пункт этапа 5 с критерием «push в main чужим токеном отклонён».

## Переходы IntegrationStep (копия из раздела 14)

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

## Переходы Task в queued и integrating (копия из раздела 14)

| Из | Событие | Условие | В | Gate | Что пишется |
| --- | --- | --- | --- | --- | --- |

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

| integrating | `edit` | — | = | — | pending += edit; применяется после исхода шага |

| integrating | `cancel` | — | = | — | pending += cancel; применяется после исхода шага |

| integrating | `budget_exhausted` | — | = | — | pending += budget; после исхода шага — held(budget) с prev = running, только если исход вернул задачу в running; иначе pending budget снимается |

## Этапы миграции (раздел 12)

Пункты и критерии этапов — только в [backlog.md](../backlog.md), здесь ссылки:
- этап 4: [Кандидат и журнал интегратора](../backlog.md#этап-4-кандидат-и-журнал-интегратора)
- этап 5: [Публикация и проверки](../backlog.md#этап-5-публикация-и-проверки)

## Модули (раздел 14)

| Модуль | Что в нём | На чём строится |
| --- | --- | --- |

| check runner и forge-push | check runner — короткий процесс интегратора; forge-push — короткий процесс, который служба swarm-forge запускает по запросу интегратора | git-раннер git\_monitor.rs, scripts/process.rs, publication.rs |

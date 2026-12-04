# План до старта этапа 0

Исходные находки на `60d90ee` (#1263) и `96d1aec` сохранены в разделах 1–10. Проверка архитектуры выполнена от main `c50e7c21` (#1267), затем план этапа 0 уточнён на `e251d0da` (#1270), 01.12.2026. Ниже сохранены причины решений, включая дополнительные находки при реализации (§15.8). Текущий статус реализации — только в backlog.md; границы подтверждённого — в STATUS.md.

Порядок реализации — backlog.md. Этот файл хранит причины решений; актуальные поля и переходы определены в implementation/automata.md, распределение модулей — в GRAPH.md, конкретные переносы — в code-map.toml. Приведённые здесь номера строк относятся к указанному исходному SHA и уточняются при открытии этапа. Для изменяемых внешних API нужны закреплённая версия и первоисточник, указанные в документе адаптера.

## 1. Этап 0: проверка входа Antigravity читает keyring

**Проблема.** В backlog.md, этап 0, `windows_credential_last_written` названа проверкой «только метаданных»: это пункт Antigravity (строка 21, «сохранить metadata-only») и строка 40 («keyring metadata»). На деле функция (`crates/eliot-plugin/src/quota.rs:192`) вызывает `CredReadW`, а `CredReadW` загружает в память процесса всю запись вместе с расшифрованным `CredentialBlob`. Это нарушает инвариант security.md «Swarm не читает значения учётных данных в keyring». Через метаданные проверку не сделать: `CredEnumerateW` тоже возвращает blob.

**Решение.** Удалить на этапе 0:
- `windows_credential_last_written` и `windows_credential_json` в `crates/eliot-plugin/src/quota.rs`;
- вариант `ModelLoginSource::Keyring` (`crates/eliot-core/src/api/harness.rs:320`) и его заполнение (`plugins/antigravity/src/capabilities.rs:31–33`);
- вариант `NativeLoginRevision::Keyring` (`crates/eliot-daemon/src/router/catalog.rs:1927`), ветку в `is_tracked` (:1948) и ветки на :1972 и :2013;
- `KEYRING_TARGET`, вместе с `plugins/antigravity/src/quota.rs`.

Смена входа Antigravity до этапа 12 не отслеживается: login revision каталога моделей Antigravity равна unknown. На этапе 12 Antigravity переходит на ACP, и сигнал входа берётся из протокола.

В backlog.md (строки 21 и 40) убрать «сохранить metadata-only» и «keyring metadata». В code-map.toml записи трёх названных файлов и `crates/eliot-core/src/api/harness.rs` получают правку этапа 0 с этими refs.

**Приёмка.**
- Перечисленные helpers и варианты NativeLoginRevision/ModelLoginSource удалены; quota/catalog/inference больше не вызывают CredReadW/CredEnumerateW для чтения native login. Проверка относится к этим путям, а не запрещает явно настроенный владельцем SecretRef credential provider другого назначения.
- Затронутые пакеты проходят clippy с `-D warnings`.
- `codemap.py --open-stage 0` даёт 0.

## 2. Этап 0: удаление квот ломает различение внешнего ключа

**Проблема.** Отказ для внешнего маршрута сейчас живёт в поле `route_refusal` декларации квоты (`NativeQuotaReadback`, `crates/eliot-core/src/api/harness.rs:274`). Его заполняют Claude (`plugins/claude/src/capabilities.rs:110`), Codex (:145), Muse (:62) и Antigravity (:58). Этап 0 убирает `quota_readback` у Claude и Antigravity.

Через `crates/eliot-daemon/src/router/catalog.rs:2030` `external_quota_route` это поле читают:
- `harness_auth_applies` (`router/auth_login.rs:167`), его вызывают `router/launch_queue.rs:507` и `router/auth_login.rs:200`;
- предпроверка `harness.quota` (`router/catalog.rs:911`).

После удаления запуск с внешним ключом Claude или Antigravity считается нативным входом и получает ложный auth-hold. Пример: `ANTHROPIC_API_KEY` или `GEMINI_API_KEY` в замороженном окружении. Этих вызывающих нет ни в этапе 0, ни в code-map. backlog.md:19 при этом велит удалить `EXTERNAL_ROUTE_MARKERS`.

**Решение.**
- Различение внешнего маршрута становится отдельной способностью харнесса, а не частью квоты:
  - `HarnessCapabilities.external_route: Option<QuotaRouteRefusal>` (тот же тип функции);
  - поле `route_refusal` из `NativeQuotaReadback` удаляется;
  - четыре нынешние функции отказа переезжают в новое поле без изменения логики.
- Функция Claude остаётся на `EXTERNAL_ROUTE_MARKERS` и `has_nonempty_env_marker`. Она проверяет только наличие непустой переменной с этим именем в замороженном окружении. `uses_external_route` переезжает из удаляемого `plugins/claude/src/quota.rs` в `capabilities.rs`.
- `catalog::external_quota_route` переименовывается в `catalog::external_route` и читает новое поле. Её вызывают `harness_auth_applies` и предпроверка на `catalog.rs:911`. У харнесса без `quota_readback` предпроверка до неё не доходит.
- `has_nonempty_env_marker` остаётся в `eliot-plugin`. Удаляются только `read` и `read_json`.
- В backlog.md:19 убрать `EXTERNAL_ROUTE_MARKERS` и `external_quota_route` из списка удаляемого и добавить в пункт названных вызывающих. В code-map.toml поправить take записи `plugins/claude/src/capabilities.rs` (строки 3256 и 3259) и добавить правки этапа 0 с refs на `auth_login.rs:167`, `catalog.rs:911` и `catalog.rs:2030`.

**Попутно в этапе 0 (OpenCode).**
- `plugins/opencode/src/capabilities.rs:84` `adhoc_integration: Some("opencode-go")` становится `Some("opencode")`: уточнение §15.6 сохраняет Console-вход после удаления Go reader.
- Импорт `BoundedReadError` (`plugins/opencode/src/native/auth.rs:43`) нужен только удаляемым `quota_credential*` и удаляется с ними. Иначе clippy `-D warnings` падает.

**Приёмка.**
- Ожидаемое поведение: маршрут Claude с непустым `ANTHROPIC_API_KEY` и маршрут Antigravity с непустым `GEMINI_API_KEY` дают `harness_auth_applies = false` и не создают auth-hold. Маршрут без маркеров даёт `true`. Новые тестовые наборы отложены по политике владельца.
- Предпроверка квоты Codex и Muse отказывает внешнему маршруту, как раньше.
- clippy с `-D warnings` чистый.
- `codemap.py --open-stage 0` даёт 0.

## 3. Автоматы: бесконечный захват при битом запуске

**Проблема.** Строки `claimed + launch_failed → ready` и `claimed + claim_ttl → ready` в automata.md не списывают attempts и ничего не считают. `claimed + runtime_died` повторяет `launch_failed`. Задачу с битым профилем захватывают снова и снова.

**Решение.** Все правки в automata.md.
- **Классы `launch_failed`.** `route`: ошибка входа или квоты, ставит Hold на route, как сейчас. `other`: всё остальное. Классы записать в строке события таблицы «События Task».
- **Счётчик.** `launch_failures` в `counters` Task и в таблице «Счётчики».
  - Растёт на `launch_failed` класса other, на `claim_ttl` и на `runtime_died` в claimed.
  - Сбрасывается на `launch_ok` и `infra_fixed`.
  - Порог 3.
- **Переходы.** Строки claimed для этих трёх событий делятся по условию, в принятой форме «после этого».
  - `launch_failures < 3 после этого` → ready. Attempt как сейчас: lost для `launch_failed` и `runtime_died`, stopping для `claim_ttl`. `launch_failures + 1`.
  - `launch_failures ≥ 3 после этого` → held(infra). prev = ready, тот же Attempt, Stop launch_failed, уведомление владельцу.
  - gen не трогать: его уже ставит claim.
  - Класс route счётчик не увеличивает: сохраняется структурный Hold и held(provider), затем тот же явный fallback через Gate замены. Возврат в ready без этого пути создавал бы цикл отказов первого запуска.
- **Причина Stop.** `launch_failed` (ставит supervisor, action hold, переход held(infra)) добавить в таблицу причин Stop. Строку причины `infra` расширить: две ошибки раннера или три сбоя запуска.
- **Выход из held(infra)** делится по prev:
  - prev = checking → checking, новый CheckRun (как сейчас);
  - prev = ready → ready;
  - prev = review → review, новый Attempt ревьюера (см. пункт 6).

**Приёмка.**
- `check.py docs/swarm/implementation/automata.md` даёт 0.
- Сценарий в scenarios.md: три сбоя запуска подряд переводят задачу в held(infra), а не в вечный ready.

## 4. Автоматы: остановка и возобновление владельцем

**Проблема.** cli-mcp.md описывает stop и resume, automata.md упоминает `blocked:owner_stop`. Но события `owner_stop` нет в таблице «События Task», а методов `task.stop` и `task.resume` нет ни в одном контракте.

**Решение.**
- **Событие.** Добавить в таблицу «События Task» `owner_stop`: порождает `task.stop` владельца (swarm stop), приходит во всех нефинальных состояниях.
- **Строки по состояниям.** Новые поля Task в разделе «Переменные»: `stop_requested` (флаг) и `held_reason_before_stop`.
  - ready → held(blocked:owner_stop), prev = ready.
  - claimed → held(blocked:owner_stop), prev = ready. Attempt → stopping.
  - running, checking, review, queued → held(blocked:owner_stop), prev = исходное состояние. Исполнитель паркуется, ревьюер останавливается, CheckRun получает superseded. После рестарта демон работу не продолжает.
  - integrating → состояние не меняется, `pending += owner_stop`. После установленного исхода пауза применяется только к нефинальному продолжению; подтверждённый merge остаётся done, unknown сохраняет pending до авторитетной сверки.
  - held(blocked:owner_stop) → событие игнорируется.
  - held с любой другой причиной → held(blocked:owner_stop). prev не меняется, прежняя причина сохраняется в поле `held_reason_before_stop`, открытые Gate остаются открытыми, живой разборщик останавливается.
- **Возобновление.** `task.resume` даёт событие `unblocked` для причины owner_stop. Если `held_reason_before_stop` не пусто, задача возвращается в held с прежней причиной. Иначе уходит в prev, и там создаётся то, что было остановлено:
  - running: Attempt parked → starting;
  - checking: новый CheckRun;
  - review: новый Attempt ревьюера;
  - queued: снова в очередь;
  - ready: ничего.
- **Методы.** В cli-mcp.md описать контракт `task.stop`, `task.resume` и `task.unblock`: id операции, ожидаемая rev, ответы, роль владельца.
- **Этапы.** В backlog.md: `task.cancel` в этапе 2; `task.stop`, `task.resume`, `task.unblock` и вердикт разбора в этапе 3; вердикт ревью в этапе 4.

**Приёмка.**
- check.py даёт 0.
- В каждом нефинальном состоянии у `owner_stop` есть строка.
- Сценарий: stop в review, рестарт демона, задача стоит до resume; после resume работает новый ревьюер.

## 5. Автоматы: вердикт и результат облачного исполнителя

**Проблема.** В cli-mcp.md нет метода, которым ревьюер или разборщик подаёт вердикт. События результата облачного исполнителя нет.

**Решение.**
- **Метод вердикта.** `task.verdict {kind: review | analysis, subject, verdict, note}` в cli-mcp.md, с проверкой роли:
  - kind = review подаёт только ревьюер текущего ReviewSubject, kind = analysis только разборщик текущего AnalysisSubject;
  - исполнитель свою работу не принимает;
  - вердикт по чужому subject отклоняется.
  - Метод порождает существующие события `review_accept` / `review_reject` и `verdict`.
- **Облачный результат.** Добавить в таблицу «События Task» `cloud_result`. Порождает плагин облака, когда сессия провайдера терминальна, ветка провайдера забрана в `refs/swarm/cloud/<task>-g<n>` и прошла gitleaks. Приходит в running. Строки:
  - новый коммит есть → checking: result = change, Candidate с source = vendor по OID ветки провайдера, CheckRun;
  - terminal всегда завершает Attempt и освобождает подтверждённо завершённый слот; отсутствие результата без квалифицированного продолжения сразу ведёт в held(analysis), а не в running без исполнителя;
  - follow-up в terminal Attempt запрещён. Если провайдер квалифицированно поддерживает возобновление с receipt/readback, оно оформляется новым Attempt через обычный Gate и новое поколение; иначе анализ и новое назначение. Два ложных завершения используют порог ≥ 2.
- **Ревью.** no_change и report облачного исполнителя всегда идут через ревью. Change без обязательных проверок тоже.

**Приёмка.**
- check.py даёт 0.
- В cli-mcp.md есть метод с ролями и ответами.
- Сценарий облачной задачи доходит до Candidate.

## 6. Автоматы: held_ttl и перезапуск ревьюера и разборщика

**Проблема.**
- Переход held(integration_unknown) → разбор по held_ttl не определён. Событие `held_ttl` не объявлено в таблице «События Task».
- held_ttl описан двумя способами. В automata.md (таблица причин) и integrator.md это «не решилось за held_ttl → разбор». В task-controller.md это напоминание владельцу.
- Нет перезапуска умершего ревьюера и разборщика.

**Решение.**
- **Событие `held_ttl`.** Добавить в таблицу «События Task»: порождает таймер held_ttl, приходит в held. Строка без смены состояния:
  - всегда напоминание владельцу;
  - для integration_*: сверка источника конкретного шага с backoff; недоступность сети сама по себе не запускает платный разбор. Только readback, а не вердикт LLM, устанавливает выполненный/отсутствующий эффект.
  - task-controller.md и integrator.md ссылаются на эту строку, а не пересказывают её.
- **Событие `aux_died`.** Добавить в таблицу «События Task»: порождает supervisor, когда runtime ревьюера или разборщика умер. Приходит в review и held.
- **Счётчик `aux_restarts`.** Растёт на смерть/TTL/отказ запуска auxiliary Attempt. Сбрасывается при новом subject и `infra_fixed`, но не при повторном назначении на тот же subject. Строки:
  - review, `aux_restarts < 3 после этого`: новый Attempt ревьюера;
  - review, `aux_restarts ≥ 3 после этого`: held(infra), prev = review;
  - held(analysis), `aux_restarts < 3 после этого`: новый разборщик;
  - held, `aux_restarts ≥ 3 после этого`: разборщик больше не запускается автоматически, владелец получает уведомление. integration_* продолжает независимую сверку.

**Приёмка.**
- check.py даёт 0.
- held_ttl определён в одном месте.
- Сценарий: ревьюер умирает трижды, задача в held(infra); после infra_fixed работает новый ревьюер.

## 7. Тексты о прошлых материалах и B-29

Три места утверждают, что отчётов и решений прошлого раунда нет, и пересказывают B-29 неверно:
- decisions.md, раздел 13г, фраза об «отсутствующем локальном bundle раунда 2»;
- security.md, раздел «Неопределённость аудита B-29»;
- прежний раздел 1 PLAN.md (заменён этим файлом).

На самом деле B-29 — мелкое замечание о диапазонах строк. Сейчас оно касается только STATUS.md:16: там `ensure_task` указан в `work_truth.rs:1265–1332`, а начинается функция на :1332.

**Решение.**
- Раздел B-29 в security.md удалить.
- Из 13г убрать фразу об отсутствующем bundle. Источником решений пунктов 3–6 назвать этот план.
- В STATUS.md:16 поправить диапазон на `:1332`.

**Приёмка.** `rg -n "B-29|bundle раунда" docs/swarm` находит только этот файл.

## 8. Обратное давление не должно блокировать отмену и остановку

**Проблема.** core.md (раздел «Почтовые ящики и обратное давление») и store.md при переполнении durable-ящиков отвечают `backlog_full`. Отмена и остановка владельца получают отказ наравне со всеми.

**Решение.**
- Команды управления владельца (`task.cancel`, `task.stop`, `task.resume`, `task.unblock`) идут в отдельную ограниченную полосу с зарезервированной ёмкостью и `backlog_full` не получают.
- При недоступном Store или заполненном резерве управления — `unavailable(retry_after, degraded)`, без ложного durable ACK. Полный диск не позволяет обещать fsync; физическая best-effort остановка сохраняет явный неподтверждённый исход команды.
- Остальные запросы обслуживаются как раньше.
- Решение записать в core.md и store.md до реестра этапа 1.

**Приёмка.** Сценарий этапа 1 после реализации: при заполненном durable-ящике и доступном резерве `task.cancel` принимается, `task.create` получает `backlog_full`. Полный резерв/диск проверяются отдельно; это не требование писать новый тестовый harness сейчас.

## 9. Находки ревью архитектуры 2026-12-01

Ревью main `60d90ee` по тому, что не смотрела первая проверка. Номера строк даны на `60d90ee`. Пункты с пометкой «проверить по первоисточнику» взяты не из документации: их нужно сверить с официальной страницей и только потом править.

### A. Автоматы (automata.md)

- **A1. Счётчики без сброса и равенство в условии.**
  - Где: automata.md:160–161, 165–166. Так же устроены review_rejects, cant, restarts_10min, no_progress, no_progress_turns, error_retries.
  - Проблема: условия написаны как «= N после этого», а вердикты continue/edit/mark_hard и infra_fixed счётчики не сбрасывают. После первой эскалации следующее нарушение не подходит ни под одну строку, и задача больше не эскалирует.
  - Исправление: для каждого счётчика либо условие «≥ N после этого», либо явный сброс в строке вердикта. check.py проверяет, что числовые условия на счётчик покрывают все значения.
- **A2. Нет проверки kind в результатах.**
  - Где: result_change и result_report (159–164).
  - Проблема: задача kind = change закрывается через report без кода и merge, а задача kind = report может уйти в merge.
  - Исправление: условие на kind в строках результата и строка отказа: результат чужого kind даёт steer «нужен результат вида <kind>», состояние не меняется.
- **A3. edit из held(provider, infra, analysis).**
  - Проблема: prev сохраняется, а старые Candidate, CheckRun и Verdict не получают superseded. В held(analysis) edit останавливает разборщика и оставляет задачу в тупике.
  - Исправление: edit делает прежние Candidate/CheckRun/Verdict/Gate superseded, но не снимает auth, infra, dependency или owner stop. Held(analysis) перестраивает актуальный AnalysisSubject; возобновление требует обычного допуска и scoped resume/launch intent. Безусловный переход в running отвергнут как обход ограничения и источник ghost-running.
- **A5. held(integration_*).**
  - Проблема 1: вердикты не ограничены причиной held. Слитую задачу можно отменить или переделать.
  - Проблема 2: requeue не читает origin.
  - Проблема 3: pending cancel и edit теряются на step_unknown, step_unexpected и integrate_ttl (189–190).
  - Проблема 4: нет исхода empty_squash (integrator.md:62).
  - Исправление: integration_* разрешает только факты reconcile_* от интегратора, не утверждение LLM об исходе Git. Pending применяется после сверки. Empty_squash завершает задачу лишь по совпавшему проверенному дереву, актуальным допускам и фактическому head; новый коммит не выдумывается.
- **A6. Условие queue_turn.**
  - Где: automata.md:176.
  - Проблема: queue_turn требует зелёных проверок слитого дерева до integrating, а это противоречит integrator.md:119. Конфликтующая голова очереди блокирует всю очередь репозитория.
  - Исправление: queue_turn требует актуальный исходный Candidate и его допуски, но не проверки ещё не построенного merge-tree. Конфликт или красная проверка дают step_rejected с доставкой причины/новой базы и scoped resume исполнителя. Пересобранное дерево требует checks, а при включённом review — нового Verdict.
- **A7. Нет события resume_failed для Attempt в parked и lost.**
  - Где: 324, 326.
  - Исправление: добавить resume_failed с переходом по классу, как у launch_failed (пункт 3 этого плана).
- **A8. gate_approved не перепроверяет условие.**
  - Проблема: после одобрения не перепроверяются область, Hold, max_live и base.
  - Исправление: перепроверка в той же транзакции. gate_wait хранит rev и candidate, на которые было одобрение. Если они устарели, Gate получает superseded.
- **A9. held(children).**
  - Где: 231, 239–240.
  - Проблема: dep_resolved после child_cancelled переводит родителя в ready.
  - Исправление: в held(children) dep_resolved не применяется. Исход решают события дочерних.
- **A10. Мелкие пробелы.**
  - no_change идёт в review без CheckRun.
  - Нет строки, которая ставит «hard после 3 замен».
  - У blocked и unblocked нет событий-источников.
  - step_lease_lost (122) говорит про force-with-lease, а integrator.md говорит только про fast-forward. Нужно выбрать одно и поправить второе место.

### B. Runtime, безопасность, Windows

- **B1. «Агент не держит ключ провайдера».**
  - Где: ARCHITECTURE.md:34, security.md:18 и 43, operations.md:47.
  - Проблема: утверждение ложно, харнесс хранит свой вход. «Два названных исключения» нигде не названы.
  - Исправление: честная формулировка правила, список исключений, проверка в doctor.
- **B2. ProcessProfile, env_allowlist, ProjectPolicy и SecretRef не входят ни в один этап.**
  - Проблема: этап 2 запускает настоящий харнесс с полным окружением владельца.
  - Исправление: в этапе 2 явное окружение платформы и выбранного native harness, включая согласованный способ входа; ProcessProfile расширяется в этапе 6. Это предотвращает случайное наследование служебных секретов, но не объявляется sandbox для процессов одного пользователя.
- **B3. Аутентификация Attempt и выдача учётных данных хукам не входят ни в один этап.**
  - Проблема: правило этапа 3 «done только от текущего Attempt» ничем не обеспечено.
  - Исправление: включить механизм в этап 3.
- **B4. Этапам 2–3 не хватает частей.**
  - Нужны разбор routes.toml и workflow.toml, workflow_rev и таблица Hold, а Hold сейчас никто не пишет.
  - doctor нужен на этапе 5, а появляется на 12.
  - Исправление: перенести эти пункты в этапы, где они нужны.
- **B5. Владелец каталога данных на Windows.**
  - Код уже допускает группу Administrators в deny-only (platform/data_owner.rs, PR 1257).
  - Проверить, что security.md:40 и STATUS.md:59 совпадают с кодом.
  - Добавить в приёмку матрицу: демон и CLI × elevated и non-elevated.
- **B6. Windows.**
  - Пути длиннее 260 символов: core.longpaths не включён.
  - Именованный канал не привязан к каталогу данных, нет проверки владельца сервера и PIPE_REJECT_REMOTE_CLIENTS (cli-mcp.md:44, hooks.md:38).
  - cancel и stop на Windows не определены (runtime.md:44).
  - Не описано, как заводится учётная запись forge-push (daemon.md:32, github.md:25).
- **B7. Check runner без сети.**
  - Где: этап 5, security.md:44.
  - Проблема: «без сети, иначе отказ» на Windows может быть невыполнимо.
  - Исправление: local по умолчанию сохраняет сеть и toolchain владельца. Дополнительная изоляция — явно выбираемый hardened-профиль с отдельной квалификацией; локальный запуск не требует нового подтверждения.
- **B8. Токен владельца и Grant в config.toml.**
  - Проблема: агенты могут их читать и писать.
  - Исправление: owner credential не хранится значением в config/Git, Grant — owner-only определение. DPAPI/keyring под тем же SID не защищают от same-user shell; такой защиты local не обещает. Реальная ОС-изоляция относится к hardened, а не к обязательному доступу к проекту.
- **B9. Владельцы конфигурации.**
  - У Grant нет места в конфигурации.
  - У Project и Account нет владельца в «кто пишет что» (config.md:37, GRAPH.md:16).
- **B10. Время.**
  - automata.md:98 говорит «все сроки монотонные», а Grant.expires, JWT, Hold until, cron и retention идут по стенным часам.
  - Нет правила расхождения часов и сна или гибернации.
  - Исправление: разделить сроки на монотонные и стенные и описать поведение после сна.
- **B11. Полный диск.**
  - daemon.md:26 (выход) противоречит store.md:57 (откат), и это даёт цикл падений.
  - Аварийной остановке нужен fsync в control.log.
  - У журналов нет кадрирования, CRC и обрезки хвоста.
  - Исправление: degraded/unavailable без ложного fsync ACK, остановка нового dispatch и best-effort физическая остановка. Обрезается только структурно незавершённый хвост. Полный кадр с неверным CRC/sequence — corruption, даже последний; перепрыгивать через него нельзя.
- **B12. Потерянный Stop-хук или автообновление харнесса.**
  - Проблема: барьер молча исчезает.
  - Исправление: отсутствие необязательного Stop hook даёт диагностическое наблюдение и сверку, но не ложный Hold. Task всё равно закрывает controller по evidence. Неподдержанная обязательная capability/версия проверяется при attach/resume отдельно. Второй persisted Stop-counter FSM не вводится.
- **B13. Версии и обновление.**
  - Нет proto_version между runtime и демоном.
  - swarm.exe нельзя заменить на Windows, пока он запущен.
  - Исправление: proto_version в рукопожатии, процедура обновления с переименованием бинарника.
- **B14. Remote MCP.**
  - Нет TTL для JWKS, предела обновлений при неизвестном kid и ограничения частоты.
  - Проверить по первоисточнику: у service token Cloudflare Access sub может быть пустым.

### C. Плагины и этап 0

- **C1. Antigravity и provider_hint.**
  - Проблема: turn_restriction превращается в ProviderRestriction{Quota}, а settle_native_stop принудительно ставит Failure. Сегодня это Hold. provider_hint нет ни в одном .rs файле.
  - Исправление после сверки двух завершений (§15.5): Failure с диагностическим provider_hint, без ProviderRestriction и квотного Hold. Codex и Muse сохраняют свои структурированные источники отказа.
- **C2. Код cfg(windows) в этапе 0.**
  - Где: eliot-plugin quota.rs:206–236, daemon inference.rs:353–358, antigravity capabilities.rs:30–33.
  - Проблема: clippy на Linux этот код не компилирует.
  - Исправление: в приёмку этапа 0 добавить clippy под Windows-таргет или прогон на Windows.
- **C3. Маскирование в логах.**
  - Проблема: удаление чтения токенов в router/inference.rs:354–362 убирает эти токены и из маскирования логов, а проверка на :361 становится тавтологией.
  - Исправление: оставить распознавание форм sk-ant-oat/sk-ant-ort общим redactor без чтения credential content. Поведенческие проверки после реализации; новый тестовый набор сейчас не требуется.
- **C4. Остатки OpenCode.** capabilities.rs:88–92, quota.rs:139, quota.rs:47 удаляются вместе с веткой opencode-go.
- **C5. rusqlite.** При удалении rusqlite из dev-dependencies удалить и запись tools/ratchet.toml:8.
- **C6. Cursor.** backlog.md:268 называет Cursor, а в cloud-agents.md строки Cursor нет. Нужно добавить строку или убрать Cursor из этапа.
- **C7. Источники Codex.** Проверить по первоисточнику: источник learn.chatgpt.com выглядит неправдоподобно; у expectedTurnId, -32600 и afe555b нет URL.
- **C8. Маршруты OpenCode.** Проверить по первоисточнику: маршруты /api/session/{id}/prompt и /interrupt выглядят неверными, и документ сам говорит, что страница прочитана частично.
- **C9. PostToolBatch и предел Stop.**
  - claude-code.md:5 и 15 называют PostToolBatch своим, а decisions.md:105 и STATUS.md:83 его не подтверждают.
  - Предел Stop процитирован по версиям 2.1.333 и 2.1.143.
  - Свести к одному подтверждённому источнику.
- **C10. Ruleset GitHub.** Если App Swarm указан как bypass actor, набор правил противоречив, а read_ruleset этого не проверяет. Добавить проверку.
- **C11. Зависимости плагинов.**
  - README говорит, что плагины независимы, а antigravity зависит от acp.
  - Соответствие cancel → stopped не зафиксировано.
  - Проверить по первоисточнику: значение AWAITING_USER_FEEDBACK в enum Jules.

**Не проверено этим ревью:** cargo test, clippy --all-targets, сборка Windows, компиляция после этапа 0, внешние URL, строки Delivery и Gate, политики ёмкости. Сборка и clippy на Linux проходят на неизменённом main.

## 10. Находки чтения архитектуры 2026-12-01

Прочитаны на main `96d1aec`: ARCHITECTURE, GRAPH, implementation/core, plugins/README, routing, config, daemon, runtime, task-controller, backlog.

- **N1. Протокол плагинов есть только в документах.**
  - plugins/README.md и runtime.md требуют CommandScope {op_id, task, rev, gen, attempt_id} на каждой команде и событии, delivery.applied/unknown, error с effect none/applied/unknown.
  - В коде этого нет: поиск attempt_id, CommandScope и delivery.unknown в plugins/ и crates/eliot-plugin даёт 0 вхождений.
  - code-map.toml при этом помечает plugins/codex/src/, plugins/claude/src/, plugins/opencode/src/ и crates/eliot-plugin/src/ как keep, этап 0, без правок. Ни один пункт backlog не вводит протокол.
  - Исправить: минимальные principal/Attempt/rev/gen проверки появляются до первого эффекта на этапах 2–3; этап 6 переносит тот же контракт в отдельный Runtime и native adapters. Handshake/describe до Task не получают фиктивного task id. Записи карты содержат оба места применения.
- **N2. checks.md против config.md.**
  - checks.md использует `run = "... {crate} ..."` и `artifact = "candidate"`.
  - config.md отклоняет неописанные подстановки вроде `{crate}` и пишет `artifact = "candidate.commit"`.
  - Решение: полная команда без подстановок и `artifact = "subject.commit"` в обоих документах. Для change это Candidate.commit, для no_change — frozen base_oid; обязательные проверки не требуют фиктивного Candidate.
- **N3. «16 сущностей» неточно.**
  - Notice (notify.md) — отдельная сущность со своим состоянием.
  - Account (max_live, reserve, занятые слоты), Project/репозиторий (очередь интегратора, область Grant) и срабатывание Trigger (ключ идемпотентности) хранят состояние, но объявлены не сущностями или не имеют владельца.
  - Исправить: либо добавить их в модель с владельцем в GRAPH, либо сделать полями существующей сущности.
- **N4. Старый код не проверен пофайлово.**
  - 191 из 608 файлов .rs (около 80 тыс. из 368 тыс. строк) получают судьбу целиком через запись каталога: весь apps/swarm-desktop/src/ (36 тыс. строк, keep), plugins/muse/src/ (12,8 тыс., rewrite), crates/eliot-core/src/api/ (8 тыс., keep), ядра плагинов.
  - 48 записей имеют `src = "inferred"`.
  - Утверждение «старый код проверен на переиспользование» на уровне файлов неверно.
- **N5. Цепочка публикации в main может её запретить.**
  - Публикация требует GitHub App, отдельную учётную запись ОС для swarm-forge, ruleset, который подтверждает doctor, и изолированную сеть исполнителя проверок (этап 5). Без любого звена публикация отклоняется.
  - Для одного владельца на одном ПК с Windows цепочка может остановить публикацию совсем.
  - Решение владельца: минимальный режим одной машины, где каждое ослабление названо явно.

## 11. План изучения сути архитектуры

Правило для каждого шага: агент читает всю архитектуру (ARCHITECTURE, GRAPH, implementation/) и рассуждает о замысле. Он не запускает скрипты, не считает строки и не проверяет форму документов. Он прямо отвечает на вопрос шага: работает или не работает. Для каждой поломки даёт конкретный сценарий и исправление. Один агент на шаг, шаги идут друг за другом, находки вносятся в PLAN.md.

1. **Проигрыш реальных сценариев.** Каждый сценарий пройти по шагам: кто действует, какое сообщение куда идёт, что записывается, где задача может застрять, потеряться, выполниться дважды или без нужды ждать человека. Сценарии:
   - обычная задача от создания до main;
   - ложное «готово» дважды;
   - падение harness посреди хода;
   - перезапуск демона с тремя агентами;
   - конфликт слияния;
   - отмена во время push;
   - исчерпание квоты провайдера;
   - замена исполнителя;
   - облачный агент;
   - родитель с детьми;
   - владелец переключает задачу в ручной режим посередине.
2. **Единая модель без костылей.** Можно ли описать систему меньшим числом понятий? Где одно понятие дублирует другое (Envelope/Delivery/Event/Note/Notice; Stop/Verdict/Gate/Hold; Runtime/Attempt/Workspace)? Где вместо общего механизма стоит частный случай или заплатка? Итог: предложенный минимальный набор сущностей, у каждой один владелец.
3. **Это правда Erlang/OTP?** Ядро — передача сообщений с супервизией и let it crash, или центральный контроллер на SQLite с таблицами? Чем владеет актор, чем владеет Store, нет ли двух механизмов для одной работы?
4. **Цели владельца.** Агенты продолжают работать; система переназначает работу; агентам не доверяют; повторное ложное закрытие уходит другой модели; слияние и уборка автоматические. Для каждой цели: выполнена ли, чем именно, и где система без нужды остановится и будет ждать человека (held, gate, Hold, отказы)?
5. **Безопасность против работы.** Для каждого запрета или отказа: какую реальную угрозу он останавливает, чего стоит и блокирует ли одного владельца на одном ПК с Windows. Что убрать или упростить, и каков минимальный режим одной машины.
6. **Простота.** Что из описанного не нужно для первой работающей версии и может быть вырезано или отложено.
7. **Старый код и доноры по сути.** Для каждого блока (core, store, daemon, runtime, integrator, каждый плагин): какой существующий код уже реализует нужное поведение, что переносится, что переписывается и почему. Для каждого донора (OTP, containerd, kandev, bors, Symphony и остальные в archive/DONORS.md): что взято по сути и какой полезной идеи не хватает.
8. **Сможет ли агент по этому строить?** Новый агент получает только документы этапа 0, затем этапа 1, и пишет план реализации без кода. Каждый его вопрос, догадка или противоречие — пробел, который надо закрыть.

Этап 0 открывается только после того, как на шаги 1, 2, 4, 5 и 8 (для этапа 0) даны ответы и их исправления внесены в документы.

### Результат смысловой проверки на базе c50e7c21

Это чтение контрактов, исходников и первоисточников, а не запуск будущей системы. Независимый проход одиннадцати путей обнаружил дополнительные разрывы, поэтому прежнее заключение «существенных замечаний нет» не используется как основание начала реализации.

| Шаг | Решение и внесённое исправление |
| --- | --- |
| 1. Сквозные пути | Уточнены bounded launch/aux retries, stop/resume, initial provider refusal → explicit fallback, scoped resume после конфликта, no_change с проверками базы, terminal cloud без ghost-running, parent → независимый review. Unknown push решает интегратор по факту; старый head до завершения отправителя не доказывает отсутствие эффекта. Gate фиксирует workflow/policy revision и cutoff sending публикации. Подготовка не требует ещё не полученных checks/review; успешный вспомогательный IntegrationStep не закрывает Task. Pending после rebase выбирается атомарно; поздний analyst Verdict не снимает owner pause. Автоматы — единственный источник переходов |
| 2. Единая модель | Notice исключён: уведомление — Envelope(to=owner) + Delivery. Очередь интегратора и занятость Account — проекции Task/Attempt/Runtime. Project/Route/Account/ProcessProfile/ProjectPolicy/SecretRef/Trigger — версионированные определения с владельцами, без дополнительных runtime FSM. Stop — факт причины, Verdict — решение роли, Gate — допуск, Hold — состояние route. Число «16» больше не подменяет модель |
| 3. OTP | Это локальные акторы с ограниченными mailbox, супервизией и восстановлением из Store, не распределённая Erlang VM. Актор сериализует решение, Store атомарно сохраняет состояние/намерение/событие, OS supervisor владеет процессами. Ожидаемая ошибка проходит типизированный исход; crash перезапускает ограниченную область. Нет второго оркестратора или actor framework поверх этого |
| 4. Цели владельца | «Готово» от исполнителя не закрывает change: нужны checks/review по политике и подтверждённый merge. Два false_done требуют разбора; структурный отказ разрешает заранее указанный fallback без повторного разрешения. Stop владельца, исчерпанная квота провайдера без разрешённого fallback, недоступный вход/ресурс и неизвестный внешний эффект сохраняют цель с причиной, а не стирают её. Aggregate parent report проходит независимый review. Auto gates остаются умолчанием |
| 5. Работа на Windows | Local по умолчанию использует native login, MCP/инструменты и сеть владельца, без App, второго OS account или обязательного jail. Same-user не выдаётся за sandbox. Жёсткие отказы оставлены для несогласованного scope/ревизии, неподтверждённого эффекта, повреждённой durable записи и явно выбранного неподдержанного hardened режима. 5% диска — предупреждение; порог admission задаётся резервом в МиБ. Локальный сон не входит в активное время Attempt. Обновление Windows сначала освобождает старый exe, обычный рестарт демона не убивает Runtime |
| 6. Первая версия | Один Store и один publish pipeline, в том числе к локальному bare remote. Без publish target работают report/чат, change до claim возвращает понятную причину. Перенос между машинами, actor frameworks, отдельная Notice FSM, второй persisted hook-counter, универсальный workflow engine, бэтчи merge, speculative executors и контракт Runtime B отложены. На этапе 11 достаточно одного квалифицированного cloud provider; список брендов не является gate |
| 7. Переиспользование | Уточнены конкретные fates и вызывающие, включая 48 ранее inferred путей. Полезные native source handoff/receipts, process custody, Git identity/readback, bounded preview, transport и redaction сохраняются. Чтение значений keyring ради «метаданных» и quota эвристики не переносятся. Предел проверки legacy-кода указан ниже; инвентаризация не названа source-аудитом |
| 8. Агент-исполнитель | Свежий агент составил план этапов 0 и 1 без чтения Rust и запуска скриптов. Он нашёл три пробела: контракт deps/SCC baseline, формат Store owners и динамические ErrorCode. После правок он адресно подтвердил, что решения достаточны для реализации. Уточнён и предел неизвестного wire-code: 128 Unicode scalar values, как у нынешних собственных кодов. Инвентаризация Store owners — явная работа этапа 1, не обещание уже существующего реестра |

Повторное review после пересборки на новой базе сохраняет существующий FIFO ticket до первого review_ttl. Held, owner gate, отказ/смерть reviewer или edit освобождают место; повторный queued получает новый ticket в хвосте. Это устраняет starvation от более поздних публикаций без новой сущности очереди; чужой внешний push всё равно требует повторной сверки базы.

### Что переносится из нынешней системы

| Блок | Сохраняем и адаптируем | Переписываем или исключаем |
| --- | --- | --- |
| Core | DTO, Checked/валидацию, ErrorCode, SecretPolicy/redaction, canonical digest и limits | Размытые Goal/Rule зависимости заменяются Task/Attempt; IO не переезжает в core |
| Store | SQLite writer, admission/dedup, receipts, cursors, commit-before-ACK, существующие миграции и доказательства владения | Новые Task/Attempt/IntegrationStep записываются модулями владельцев; таблица очереди или альтернативная «правда» в Git не добавляются |
| Daemon | Клиентский транспорт, lock/listener, native auth applicability, выбранные наблюдения tool incidents/repeat failures, resource accounting | Политика Goal/Rule/settle раскладывается по task controller, scheduler и supervisor; весь router не переносится под другим именем |
| Runtime | Custody/Job, bounded process I/O, source handoff, generation и producer identity, native session resume | Жизнь процесса отделяется от демона, а Task outcome — от turn_end; новый протокол вводится с его вызывающими, не объявляется уже существующим |
| Integrator/workspace | Frozen artifact, Git-write guard, common-dir/checkout identity, lease/readback, archive/quarantine | Публикация получает Candidate/IntegrationStep, не пересобирает смысл из грязного workspace; пересоздание отсутствующего checkout без доказательства запрещено |
| CLI/MCP/desktop | UX, Fluent views и прикладные данные; один eliot-client и один METHODS | Повторные диспетчеры/ролевые проверки и прямое подключение UI к daemon/Store снимаются на этапе 1 |
| Codex/Claude/OpenCode | Родные транспорты, session handles, events/receipts, approved native tools/MCP и внешние route classifiers | Недоказанные квоты, неструктурные auth-holds, ложный cancel=process-stopped; CommandScope и effect outcomes внедряются через общий протокол |
| ACP/Antigravity/Muse | Общая ACP библиотека, видимые native причины и разрешённый способ входа | Неподтверждённые metadata-only keyring чтения, shared vendor binary dependency и генерация собственного заменителя native session |
| GitHub/checks/notify/cloud | Ограниченный Git/API helper, process runner, Envelope/Delivery, Slot/Attempt accounting | Обязательный App для local, Notice FSM, terminal cloud как ещё живой исполнитель, слепой повтор внешнего эффекта |

Per-file решение находится в code-map.toml, а не в этой сводке. Карта теперь содержит 525 записей и покрывает 610 `.rs` файлов в области codemap; `src = inferred` не осталось: для прежних 48 таких путей прочитаны релевантные символы и выбранные вызывающие. `checked` указывает на проверенный механизм и границы чтения в take/why, а не на построчное чтение большого файла.

Выборка файлов, ранее покрытых только записью каталога, пересчитана на этой базе: 187 (историческая оценка N4 — 191). У 53 desktop-файлов проверены импорты, UI ownership и client/config/feed boundaries; sign-in, quota, scripts, reparent/handoff/worktrees/configure разобраны глубже с выбранными вызывающими. У остальных 95 невендорных файлов (47 core, 23 plugin common, 15 Store, 10 CLI) просмотрены объявления/импорты и выбранные вызовы; подробно прочитаны отмеченные в карте механизмы, но не все тела и caller graphs. Ещё 39 vendor-файлов получили отдельные решения по прочитанным transport/lifecycle/session/request/usage участкам. Это целевой аудит переиспользования, а не утверждение «все 368 тыс. строк проверены».

Перед delete/donor/rewrite агент этапа обязан проверить полное затронутое поведение и вызывающих и реализовать замену в том же срезе; карта не разрешает удаление по одному названию каталога. Сохраняемый UI и обычный чат не переписываются ради нового числа сущностей. Store stage1 явно добавляет ownership inventory по действующим production writers; не начинает полный rewrite schema/Store.

### Доноры: идея, подтверждение, предел

Повторно прочитаны следующие закреплённые исходники; переносится подход, не чужой framework:

| Донор и источник | Что берём | Чего не приписываем |
| --- | --- | --- |
| [OTP e0a69e74c0, supervisor.erl](https://github.com/erlang/otp/blob/e0a69e74c0/lib/stdlib/src/supervisor.erl) | Скользящее окно перезапусков и ограниченную область супервизии | OTP не даёт автоматически custody внешнего OS process или durable Task |
| [containerd 59228e1, shim.go](https://github.com/containerd/containerd/blob/59228e1/core/runtime/v2/shim.go), task_manager.go | Переподключение демона к уже живому Runtime; identity/readback перед новым запуском | Контейнерный daemon, shim framework и OCI API не нужны |
| [kandev 5fbc6dbe, resume_safety.go](https://github.com/kdlbs/kandev/blob/5fbc6dbe/apps/backend/internal/task/models/resume_safety.go) | Unknown не равен Dead; сохранять незавершённую работу и её provenance | Процесс нельзя объявить умершим по таймауту; process-local mutex не становится durable lease |
| [bors e151373, merge_queue.rs](https://github.com/rust-lang/bors/blob/e151373/src/bors/merge_queue.rs) | Продвигать main на проверенный commit без force; отказ требует новой сверки | Автоматическое доказательство актуального review перед каждым push, rollup или универсальную транзакцию Git+SQLite |
| [Symphony be10a1b, SPEC.md](https://github.com/openai/symphony/blob/be10a1b/SPEC.md) | Версионированный workflow и чтение состояния одной задачи после хода; native continuity | Нормальный выход агента не доказывает done; трекер и его polling engine не становятся вторым Store |

Остальные доноры из archive/DONORS.md рассмотрены как **архивные основания**, не как заново выполненный source-аудит всех 61 утверждений. Их судьба в этой архитектуре: NATS/Kafka/Redpanda/Restate — ACK после durable commit, без брокера; client-go/controller-runtime — reconcile одного ключа с backoff, без Kubernetes; OpenHands/SWE-agent/Aider — bounded signals, типизированный Stop и проверка Git, без второго агента-оркестратора; agent-orchestrator/Paseo/acpx/cccc/A2A — сверка, cursor/receipt и общий конверт, без второго Task/message store. Sandbox-driver даёт generation/no-blind-replay, conmon — процесс мониторинга; это уже обязанности Runtime. Temporal history bounds остаются пределом/пакетом передачи, не Temporal runtime. Rust actor crates, Dolt из beads/Gas Town, bors-ng и mini-swe-agent не добавляют нужной зависимости. Claude-squad/crystal — примеры для проверки допущений, не заготовки целевого кода.

Для native plugins повторно сверены официальные Codex/Claude/OpenCode/Jules/Cloudflare/GitHub документы и указанные pins. В частности, официальный Codex URL действительно перенаправляет на learn.chatgpt.com; OpenCode /api/session/.../prompt и /interrupt подтверждены текущей документацией; PostToolBatch — native Claude hook; Jules имеет AWAITING_USER_FEEDBACK. Cursor legacy URL перенаправляет на другой API и оставлен без заявления о квалифицированной поддержке. Версии и ссылки находятся в документах адаптеров. Архив не переопределяет эти актуальные контракты.

### Повторная проверка на базе ddeb54e3

Повторный проход связанных контрактов исправил условия Gate для конкретной операции. Первый claim проверяет допуск до начала попытки. Guards checks_red, review_reject и gate_approved определены в automata.md.

Для отложенного edit определены полное admission-тело, единственный pending_edit_id, конфликт второй правки и приоритет cancel над созданием follow-up после уже состоявшегося merge. Delivery принимает достоверный receipt старой отправки после отзыва scope без возврата бизнес-полномочий. Cleanup меняет Workspace/IntegrationStep после финала Task, а не пытается вернуть done в held. PR receipt сверяет точные repo/head/base/operation marker и входной Candidate; совпадение одного head недостаточно.

Route binding закрепляет выбранные harness/version/model/account/profile, а текущая policy проверяет её применимость перед запуском. Правка постороннего маршрута не создаёт нового owner wait. Удалён оставшийся запрет по 5% диска из шапки operations.md; действует настраиваемый резерв и фактическая возможность записи.

ACK Store больше не разрешает удалить runtime frame, не покрытый доступными backup restore points. Manifest и границы журналов уточнены в store.md/runtime.md. Это не обещание восстановить произвольную потерю данных: отсутствующий Task/Attempt/start binding, порядок источников или расход требуют полного доказательства; payload агента не создаёт утраченную авторизацию. Сценарии 11, 15, 17, 22 и 38–41 фиксируют ожидаемое поведение; они разобраны чтением, не прогнаны на runtime. Rust и реализация этапа 0 этим проходом не изменялись; новый source-аудит всех legacy-файлов или доноров не заявляется.

## 12. Не проверено свежей проверкой

Чтение архитектуры и разбор сценариев выполнены; это не доказательство работающей реализации. Открыты:
- реализация и компиляция этапа 0, минимальный Clippy изменённых Rust-пакетов;
- фактический Windows путь, приватный Memory CLI, Job/pipe/custody и обновление бинарника;
- новые Task/Attempt/reducer/runtime/CheckRun/интегратор и их восстановление после реального сбоя;
- live qualification каждой версии native/cloud adapter, remote MCP и выбранного hardened режима;
- пофайловый source-аудит оставшихся каталоговых назначений перед их изменением/удалением;
- измерение throughput, качества, расхода и времени review на машине владельца.

check.py проверяет структуру таблиц и ограниченный набор связей. Успех check.py/codemap/ratchet не означает, что все произвольные guards доказаны, все исходники прочитаны или API проверен запуском. Новые тестовые наборы и широкий test-run отложены до готовности продукта по указанию владельца; существующие тесты сохраняются.

## 13. Открытие и закрытие этапа

1. Брать следующий незакрытый этап из backlog; этап 0 ещё предстоит реализовать. Один менеджер работает в одном worktree, один самостоятельный срез — в одной ветке/PR.
2. Зафиксировать актуальный SHA. Перед началом уточнить карту: существующие файлы, реальные вызывающие, конкретные правки и их `refs`/`symbols`, способы проверки и платформенные ограничения. Дальние этапы не привязывать заранее к сегодняшним строкам.
3. Выполнить `codemap.py --open-stage N`: N должен быть следующим незакрытым этапом. Обычный ratchet строго проверяет закрытые этапы и следующий; `--stage N` позволяет отдельно посмотреть и проверить будущий этап без его открытия.
4. Один свежий аудитор проверяет существенные пробелы этапа; после исправлений — одна адресная проверка. Не начинать реализацию с известными существенными противоречиями.
5. Реализовать замену вместе с вызывающими. Проверить затронутые сборочные цели и минимальный Clippy; дополнительные прогоны — по политике владельца и фактической готовности продукта. Не добавлять пустые/формальные тесты ради галочки.
6. Закрыть пункт только по фактическому результату. При закрытии этапа delete/donor-файлы удалены, старые вызывающие не остаются живыми; запись судьбы остаётся в карте. Обновить STATUS только фактически полученными наблюдениями с датой, версией и ограничениями.

## 14. Приёмка на машине владельца

Эти пункты остаются критериями соответствующих этапов backlog. Их не закрывает текущая работа над документацией:

- Windows: сборка поддерживаемой цели, elevated-запуск, владельцы и ACL каталога данных; приватный вход Memory API самим CLI.
- Нагрузка десятью агентами на каждом заявленном харнессе; измерения throughput/p95 относительно baseline, без обещания десятикратного ускорения.
- Аварийное завершение демона и Runtime отдельно: восстановление принятой задачи, отсутствие повторного внешнего эффекта и неучтённого живого исполнителя.
- Cloud providers: реальное создание, чтение/поиск после потери ответа, cancel/orphan, итоговый OID, слот аккаунта и запрет push main; каждый продукт квалифицируется отдельно.
- Remote MCP: настоящий Access/cloudflared, JWT/JWKS, отзыв Grant, привязка session identity и варианты URL-пути.
- macOS: явный отказ запуска как неподдерживаемой платформы; поддержку нельзя обещать до отдельной квалификации.

Владелец подтверждает выполненный пункт датой, версией, платформой и наблюдаемым результатом в PR реализации.

## 15. Аудит этапа 0 на 831c312: обязательные правки до реализации

Свежая проверка этапа 0 (по §13.4) на main 831c312 нашла пять существенных пробелов и восемь мелких. Решения ниже приняты, вопросов к владельцу не осталось. Правки в backlog.md, code-map.toml, security.md, antigravity.md и config.md вносятся первым коммитом PR реализации этапа 0, до кода; этот раздел их только фиксирует. После них один исполнитель делает одну целевую проверку только этих пунктов (§13.4), затем идёт реализация.

### 15.1. Memory API (`inference.text`): противоречие с файлом входа

Сейчас: `router/inference.rs` (около строк 350–362) читает `native_home/.credentials.json` через `ensure_private_file` и `read_private_bytes`, а `credential_values` плагина Claude достаёт `claudeAiOauth.accessToken` и `refreshToken`, чтобы добавить их в набор секретов. Пункт backlog этапа 0 требует не читать содержимое файла входа. Если удалить только чтение, поле `credentials_file` и проверка ACL остаются висеть; если оставить, пункт не закрыт.

Сценарий отказа: владелец на Windows вошёл в `inference-native`, файл создан Claude CLI с обычными правами; `ensure_private_file` отказывает или пытается сменить ACL, и Memory API не работает у локального администратора.

Решение:
- В `TextInferenceAdapter` остаётся одно поле `credentials_file` с именем файла входа; демон использует его только для `metadata()` (непустой обычный файл). Содержимое не читается, права не проверяются и не меняются. Обычная filesystem-семантика metadata сохраняется, отдельный запрет native symlink не вводится.
- Если файла нет, запрос отклоняется до допуска с исполняемой PowerShell-командой: `$env:CLAUDE_CONFIG_DIR='<data-root>\inference-native'; claude auth login`; апострофы реального пути экранируются удвоением. Пустой файл, каталог и прочие ошибки metadata получают отдельную адресную диагностику. Сохранённый replay возвращается до проверки metadata (`router/inference.rs:322–331`), чтобы смена входа не меняла receipt принятого запроса.
- Удаляются `credential_values`, `credentials_unavailable`, вызовы `ensure_private_file` и `read_private_bytes` в этом пути.
- Критерий «истёкший вход — auth-ошибка» из приёмки убирается: CLI сводит любой отказ к неизвестному исходу, и демон честно пишет `InferenceState::Unknown` (как сейчас в `inference.rs` около строки 590). Отдельная классификация истёкшего входа — не этап 0.

### 15.2. Проверка секретов в payload отклоняет обычный текст

Сейчас: перед отправкой текста в модель применяется проверка по форме (`contains_native_value` и регулярки TEXT в `secrets/credentials.rs`: `Bearer`, `token=`, слова password/token в роли поля). Сценарий отказа: агент просит кратко пересказать документацию по OAuth, в тексте есть «token=…» или «Authorization: Bearer», и Memory API отказывает на нормальном запросе. Агент повторяет и тратит ход впустую.

Решение:
- Отказ payload только по двум признакам: буквальное вхождение известного значения секрета (`contains_value`, в том числе внутри большего текста) и полный префикс ключа провайдера (`sk-ant-`, `sk-or-v1-`, `gh[pousr]_`, `github_pat_` с телом ключа). Сохраняются текущие минимальные длины тела этих четырёх семейств; голый префикс не совпадает. JSON-ключи и значения проверяются целиком, не только prompt.
- Эвристики по полям и `Bearer` остаются только для маскирования в журналах и диагностике, payload они не блокируют.
- Отдельный matcher отказа не включает generic `sk-` и JWT-форму из нынешнего `PROVIDER` (`secrets/credentials.rs:42–47`); они остаются redaction. Известные буквальные значения этих форм по-прежнему блокируются. `contains_native_value` не подходит для отказа: он включает все широкие эвристики.
- security.md, строка про проверку payload (сейчас называет её «маскированием»): переписать на это правило — отказ по точным значениям и префиксам, маскирование по эвристикам.

### 15.3. Настройки квоты без чтения квоты

Сейчас: `routing.rs` (около строк 55–66) держит запуск по `quota_unknown = "hold"`, когда квота не прочитана, а резерв (`quota_reserve_percent`, по умолчанию `owner_subscription_reserve` в config.rs) работает только при известном `used`. На этапе 0 удаляется чтение квоты у части харнессов (§2), значит для них `hold` превращается в вечную остановку, а резерв молча перестаёт действовать.

Решение:
- Для харнесса без `quota_readback` конфиг отклоняет `quota_unknown = "hold"` и явно заданный `quota_reserve_percent` при загрузке, с понятным сообщением: «этот харнесс не предоставляет чтение квоты; quota_unknown=hold и quota_reserve_percent недоступны, уберите эти поля».
- Значения по умолчанию (`admit`, резерв по умолчанию) не считаются явными и не вызывают отказ.
- Явный `quota_reserve_percent = 0` также отклоняется: на этом харнессе настройка недоступна, для отключения нужно убрать поле. Центральная проверка — `freeze_profile_quota_policy` (`config.rs:2035–2082`), пока `ProfileEntry` хранит presence как `Option`. И загрузка, и settings API проходят этот путь; сериализация не должна материализовать defaults.
- Старые frozen snapshots требуют отдельного consumer guard: `launch_quota_policy` (`router/routing.rs:362–368`) при ошибке нового resolve использует inherited snapshot. Для точно установленного харнесса без readback его quota policy отключена и не вызывает quota.read; новая явная настройка по-прежнему отклоняется. Сохранённая конфигурация и snapshot не переписываются молча.
- В раздел «Что удаляется» этапа 0 в backlog.md добавить строку: резерв подписки не работает для харнессов без чтения квоты до резерва аккаунта на этапе 2.
- В config.md записать судьбу обеих настроек: на этапе 0 они проверяются при загрузке как выше; на этапе 2 заменяются резервом слотов аккаунта. Это не процент подписки и не обещание чтения native quota на этапе 2; квалификация источников остаётся в этапах соответствующих адаптеров.

### 15.4. Потерянный пункт §2: удаление `quota::read`, `quota::read_json` и reqwest

Сейчас: §2 говорит, что `has_nonempty_env_marker` остаётся, а удаляются `read` и `read_json`. В backlog этапа 0 и в code-map этого пункта нет. После удаления чтения квоты у OpenCode Go (`read_go_legacy` — единственный вызов `q::read`) у обеих функций не остаётся вызовов, а reqwest в eliot-plugin нужен только `read`.

Решение, отдельным пунктом backlog этапа 0:
- удалить `quota::read` (`crates/eliot-plugin/src/quota.rs` около строки 83) и `quota::read_json` (около строки 69);
- удалить зависимость reqwest из `crates/eliot-plugin/Cargo.toml`;
- удалить Windows-чтение учётных данных `windows_credential_last_written` / `windows_credential_json` (около строк 187–237) и feature `Win32_Security_Credentials`, если после правок 15.5 и external route у них нет вызовов; если вызов остаётся, пункт пишет, кто и зачем;
- в code-map.toml сохранить файловую судьбу `quota.rs = keep`, а удаление `read` и `read_json` записать точной правкой `edits` этапа 0 с `symbols` и `refs`. Формат карты не поддерживает отдельную fate для функции; объявлять весь остающийся файл delete неверно. Отсутствие вызывающих подтверждается поиском и Clippy, не одним codemap.

Сценарий, если пункт не внести: исполнитель удаляет чтение квоты, а мёртвый HTTP-клиент с bearer-токеном остаётся в общем crate; ratchet это не ловит.

### 15.5. Antigravity: исчерпанная квота и `provider_hint`

Сейчас: `events.rs` (около строк 977 и 2660) по `turn_restriction` превращает исход в Failure и прикладывает `quota_exhausted` и ProviderRestriction (около строк 1031 и 2766). Пункт backlog говорит «оставить нативный исход», а у `provider_hint` нет формы. Если ProviderRestriction остаётся, роутер ставит Hold без `retry_after`, а без чтения квоты Hold не снимается — запуск стоит вечно; если Hold снимается без данных, получается цикл повторов в исчерпанную квоту.

Решение:
- Текстовое предупреждение о квоте даёт исход Failure. Hold и ProviderRestriction не создаются; общего повтора исходного SEND и provider-switch нет (последнему нужен структурный отказ до работы). Явные event rules сохраняют self/depth/rate ограничения. Отдельный background wake после окончания процесса остаётся возможен: один wake на turn, требуется собственный tool.started и отсутствие более нового хода/stop/interrupt (`background_wakes.rs:882–962`). Hint не управляет этими действиями; отсутствие любых пользовательских цепочек не обещается.
- `provider_hint` — точное поле в данных `turn.completed`: `{kind, retry_after_ms, source}`, где `kind` = "quota_exhausted", `retry_after_ms` — из `reset_delay_ms`, если есть, иначе отсутствует, `source` — "text_warning". Роутер его не читает; это справка для человека и журнала.
- Не сохранять для текстовой квоты `FailureOrigin::Provider`: `native_events.rs:136–140` и `status_views.rs:96–103` скрывают такое notice без matching Hold. Оставить обычный native_error видимым в обоих completion paths; hint хранится в raw event/журнале, отдельное новое UI-поле здесь не обещается.
- Формулировку backlog «оставить нативный исход» заменить на эту. antigravity.md обновить так же.
- После Store open/legacy attribution и до workers снять сохранённые Hold Antigravity по квоте без `retry_after` одной Store-транзакцией с событием `provider.hold_cleared`. Принадлежность доказывает `source.harness`, канонический account scope либо retained hold_updated того же scope/held_since; одно текущее имя профиля недостаточно. Очищать только `held` без `probe_command`; unresolved probing сохраняет владельца внешнего эффекта. После разрешения старой пробы maintenance повторяет ту же очистку, чтобы завершённая неуспешная проба не оставила вечный Hold (`provider_holds/admin.rs:148–165`, `provider_holds.rs:1276–1388`, `daemon.rs:480–492`). Неатрибутированный Hold автоматически не удаляется; owner clear остаётся доступен.

### 15.6. OpenCode: интеграция после удаления Go-пути

Решение: `adhoc_integration = Some("opencode")` в `plugins/opencode/src/capabilities.rs` (сейчас `Some("opencode-go")`, строка 84); поведение Console-входа сохраняется. Удалить мёртвую ветку описания (около строк 88–92), ветку `opencode-go` в `quota.rs` (`read_go_legacy`, строка 40–41 и ветка в `quota_evidence`), `quota_credential*` в `native/auth.rs` (около строк 679–770). Сообщение для неподдерживаемого quota-селектора называет только `opencode`. В desktop `provider_label` (`picker.rs:186,702`) подпись «OpenCode Go» становится «OpenCode»; это отображение model providerID, не quota selector. Native provider/model id и каталог моделей сохраняются: снятие Go quota reader не является запретом этих моделей.

### 15.7. Мелкие пункты

1. Приёмка этапа: Windows Clippy обязателен (AGENTS.md требует его для Windows-путей): `cargo clippy --target x86_64-pc-windows-gnu` или ручной workflow Rust на windows-latest. Linux CI этого не проверяет.
2. `route_refusal: None` в `crates/eliot-plugin/src/capabilities.rs:26` переносится в новое `HarnessCapabilities.external_route` вместе с остальными; пункт external route перечисляет и этот helper.
3. Claude: в пункте external route вместо «ANTHROPIC_*» писать «`EXTERNAL_ROUTE_MARKERS` без изменений»; переносится только `uses_external_route` из quota.rs.
4. Antigravity: при старте демона снять сохранённые Hold по квоте без `retry_after` (иначе они остаются после 15.5).
5. Приёмка этапа ссылается на сценарий 8 (gitleaks, этап 4); правильная ссылка — сценарий 5.
6. STATUS.md:36 «каждый срез уменьшает хотя бы одно»: уточнить, что именно (число строк, файлов или записей code-map), иначе критерий не проверяем.
7. Пункт «описать варианты CLI» уже выполнен в tools/README; убрать из backlog. Переделка deps.py вне этапа 0 или отдельным пунктом с владельцем и приёмкой.
8. Пункт про тесты — ограничение («не ломать 7 существующих тестов, новые тесты на удаляемые символы не писать»), а не задача; переписать как ограничение.


### 15.8. Уточнения при реализации на e251d0da

- `harness_auth_applies` использовал только `pass_env_values`, хотя `pass_env` и route binding собираются в `prepare_process_environment` (`router/host.rs`, вызывающий `build_process_environment`). Перенос одного callback оставлял ложный native auth-hold. Auth preflight теперь получает тот же собранный environment, что запуск и metadata route; значения не копируются в snapshot, fingerprint не превращается в фиктивный секрет, непереданные ambient variables не учитываются. Ошибка сборки окружения остаётся ошибкой запуска, а не запросом native login. Antigravity использует общий case-aware helper имён env для Windows, набор маркеров не расширяется.
- Store cleanup принимает canonical `account:<name>.antigravity` и при отсутствующих source/history; имя соответствует существующему формату профиля. Source/history другого harness не перекрываются scope. Без этой ветки часть доказанных старых Hold сохранялась бы навсегда. При подключении структурных ACP quota-событий на этапе 12 удалить этот временный cleanup и оба вызывающих: новые структурные Hold нельзя считать старыми текстовыми отказами.
- Сборочный guard `crates/eliot-daemon/build.rs` выявил provider-name в Store cleanup. Общий Store API принимает harness и не выбирает адаптер сам; startup/maintenance берут только декларации с `retired_text_quota_holds = true`. Этот временный признак принадлежит Antigravity capability, снимается вместе с cleanup перед структурной ACP-квотой. Исключения guard не расширяются.
- `scc.py` ранее видел `crate::...` внутри комментариев/литералов и пропускал имена с верхним регистром. Лексическая очистка убрала ложного участника `native_stdio` из plugin SCC. На исходниках base `e251d0da` и текущем коде одним анализатором получены одинаковые составы: core 4, daemon 32, plugin 4, store 4 (и второй store SCC из 3 модулей). Снижение прежнего plugin-порога 5 → 4 — исправление измерения, не удалённая зависимость продукта; macros/cfg/type resolution по-прежнему не доказываются этим CLI.
- Ручной Rust workflow получил одноразовый PR label `rust-clippy`: проверяется точный PR head на Linux и Windows, по умолчанию только fmt и Clippy. Полные build/test suites требуют отдельного явного `full_validation=true` и до готовности продукта не запускаются. Каждый следующий code push требует нового ручного запуска, как и прежде; автоматический прогон на каждый push не вводится.


Сборочная сверка §15.8: после удаления reader отдельно проверяются его imports/re-exports, а не только вызовы удалённой функции. Claude `native/mod.rs` больше не экспортирует `auth_status`: единственным внешним пользователем был quota reader. Сама функция остаётся в native/auth.rs как часть `require_auth`, поэтому обычный вход переиспользует прежний CLI-путь. Два первых диагностических барьера (provider-name в Store и осиротевший export) устранены в источниках; исключения lints не добавляются.

## 16. Контракты после этапа 0: аудит базы 8a0693cc

Смысловая проверка 01.12.2026 сопоставила целевые документы с действующими вызывающими. Причины изменений ниже; сами правила находятся в указанных контрактах, а очередь реализации — в backlog. Это не утверждение о проверке всех доноров или работе будущего конвейера на реальных харнессах.

- **Граница клиента.** Удаление зависимостей desktop от eliot/daemon само по себе оставляло `HarnessCapabilities::registration()` без регистрации: `ProfileCapabilities::of`, native sign-in и часть общих DTO validators используют глобальные adapter callbacks. В cli-mcp описаны data-only capability projection, чистая wire-валидация и исполнение vendor-specific login/probe в sibling swarm внутри пользовательского сеанса. METHODS не становится вторым каталогом адаптеров. Разбор profile TOML переиспользует общий чистый splitter в core: простой перенос profile_draft_blocks в UI продублировал бы split_blocks, который нужен серверу. Перенос startup включает `client_is_owner`, `daemon_failure_since`, явный CLI daemon start и operator callers; `is_mutation_id_method` остаётся производным от единого METHODS. Точные символы и вызывающие — stage 1 в code-map.
- **Edit до старта.** Supersede всех старых команд оставлял claimed Task без допустимого start либо провоцировал повтор unknown эффекта. Automata/runtime различают unsent, sending/unknown и подтверждённый Runtime; новый op_id не меняет прежние digest/payload, Attempt/gen, резерв и исходный deadline. После claim_ttl поздний receipt не возвращает authority. Проверяется также настоящий старый sender, а не только отсутствие Runtime в текущем процессе демона.
- **Ёмкость и Hold.** `capacity.rs::reserve_tx` уже идемпотентен для существующей reservation generation; этот механизм сохраняется. Целевая занятость объединяется по attempt_id, общий Store API учитывает также legacy capacity_generation без второго счётчика. На этапе 7 уходят старые назначения поручений, но обычный чат без Task из migration.md сохраняется и продолжает занимать тот же Account; owner reserve доступен явному интерактивному запуску, не автоматической Task от имени owner. Минимальный перенос нужен этапу 2, не только этапу 6. Снижение лимита действует на новые резервы. `routing.rs::frozen_provider_scope_for` кодирует legacy account вместе с harness; нельзя механически убрать суффикс или считать любой 429 общим лимитом Account. Routing задаёт квалифицированную область единого Hold и явное соответствие старых аккаунтов новым.
- **Модель и effort.** Старое общее разрешение configure противоречило immutable route_binding. Модель меняется через новый bounded Attempt; effort сохраняет полезный `config_overlay.rs`/dispatch механизм на том же Attempt. Launch-only capability отличается от live configure. Нынешний `ConfigureReadback` в store/resolution.rs содержит только model; exact effort readback и safe boundary должны появиться до включения native effort setter в новом runtime. Codex/Muse overlay и OpenCode/Antigravity native setter не объявляются одинаковыми механизмами.
- **Проверки.** Заголовок checks.md назначал runner владельцем CheckRun и Gate вопреки GRAPH. Runner теперь отдаёт evidence по check_run_id/subject_key; интегратор пишет CheckRun через Store, controller/reducer ведёт Task/Gate, config API принимает workflow. No_change проверяется на frozen base commit без фиктивного Candidate. Local runner сохраняет обычные права и сеть владельца при явно собранном окружении.
- **Триггеры и повтор.** «Любая ошибка отключает trigger» превращала backlog_full или потерянный ACK в постоянный отказ. Config/operations различают постоянный отказ и transient/unknown admission; cursor/pending принадлежат scheduler, definition — config API. Один pending id переживает повтор, edit и retention до разрешения, без TriggerRun или второго журнала действий.

Текущая граница секретов уточнена без расширения доступа: этап 0 удалил quota/Memory readers, но ранее запланированный изоляционный перенос OpenCode остаётся до этапа 10. Нельзя выдавать первый результат за отсутствие всех чтений auth-файлов. Новых обязательных OS-учёток, App, network jail или owner approvals эти решения не добавляют.

## 17. Сохранение продукта и планирование цели: аудит базы 8e3502d5

Проверка 02.12.2026 сопоставила карту удаления с действующими API, Store и desktop, затем проследила обычное планирование и обычный чат через целевые контракты. Ниже причины решений; нормативные правила находятся в implementation, реализация остаётся в backlog. Это исправление архитектуры и очереди миграции, не реализация нового runtime и не заявление о построчной проверке всего репозитория.

- **Два разных назначения.** `crates/eliot-core/src/api/project_assignment.rs`, `crates/eliot-daemon/src/router/project_assignment.rs` и `crates/eliot-store/src/project_assignment.rs` описывают проектного менеджера, lease/epoch и claim/launch/release. Folder pilot принадлежит `automation/assignment.rs` и `eliot-store/src/assignment.rs`: ключ папки, brief и max_busy. Схема также хранит project_assignments и assignment_admissions отдельно. Прежние keep→rewrite/delete решения и удаление `PROJECT_ASSIGNMENT_CLAIM_ACTION` вместе с folder assignment смешивали эти обязанности. Карта сохраняет project manager и его вызовы; завершение folder pilot их не удаляет.
- **Локальная организация проектов.** `project_transfer` API/router/Store и desktop organization/project_overview нужны передаче проекта между локальными менеджерами, группировке чатов и различию Attach/Continue из Fluent. Они не являются отложенным multi-machine. В карте и backlog переносится реализация их обязанностей, а не удаляется пользовательский сценарий.
- **Обычные чаты.** Migration уже сохранял чат без Task, но записи chat/feed/composer/configure и контракт Runtime местами требовали Task/Attempt. Общий ExecutionScope теперь различает AgentGeneration и TaskAttempt. Используются те же supervisor, custody, delivery, capacity и восстановление; Task Gate и detector не применяются к обычному чату. Identity владельца Runtime неизменна, authorized Task rev меняется через safe-boundary ACK; каждый начатый эффект сохраняет прежний rev fence. Отдельного второго runtime или фиктивной Task для чата нет.
- **Обычное планирование.** Прежний обычный вход описывал менеджера словами, а точные child transitions начинались с аварийного analyst split. В automata добавлены aggregate Task, явное назначение bounded manager Attempt и приём полного плана. Предложение сохраняется в существующем admission, затем manager останавливается и окончательно учитывает расход; после этого child set и parent rev фиксируются одной транзакцией. Отдельной сущности Goal, автомата плана или общего workflow engine нет. Неизменённые дети могут работать во время replanning; изменяемые/исключаемые должны быть quiescent. Пустое дерево не выполнено, итоговый report принимает независимый reviewer.
- **Удаление после последнего вызывающего.** `automation/rule_edit.rs` ещё вызывается из `config_ops.rs` и обслуживает живой rules/Run путь до этапа 12; извлечение чистого helper на этапе 2 не позволяет удалить CRUD. `scripts.rs` использует `scripts/auth.rs` для Run credential, поэтому извлечение генератора токена на этапе 7 также не удаляет Run principal/registry до этапа 12. Карта разделяет ранний перенос helper и позднее снятие владельца. Stage guard не ослаблен ради прежних сроков.
- **Два разных детектора.** Task controller сбрасывал no-progress при изменении полного известного F или K, а таблица counter требовала одновременно F и K. Исправлена таблица no_progress_turns; более строгое условие Stop hook для stop_blocks сохранено. Сценарий различает F-only progress, unknown snapshot и replay observation.

Сквозные примеры добавлены в scenarios 42–47. Для реализации остаются обязательными Windows/native harness квалификация, реальный runtime/custody и восстановление после сбоя провайдера; структурный ratchet не доказывает их работу. Новых тестов или отдельного реестра готовности этот аудит не вводит.

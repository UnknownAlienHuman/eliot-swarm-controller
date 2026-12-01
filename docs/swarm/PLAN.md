# План до старта этапа 0

Состояние на 01.12.2026, main `60d90ee` (#1263). Свежая проверка `60d90ee` нашла 8 существенных пунктов: два в этапе 0, четыре в автоматах, два в сквозных текстах. Пункты 1–3 сверены по коду.

Порядок сверху вниз. Каждая правка делается одним исполнителем и проходит одну независимую проверку, без широких раундов. Всё, что нужно исполнителю, написано в этом файле и в документах репозитория. Другие источники не нужны.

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
- `rg -n "CredReadW|CredEnumerateW|Keyring" crates plugins apps` пуст.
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
- `plugins/opencode/src/capabilities.rs:84` `adhoc_integration: Some("opencode-go")` становится `None`, потому что ветка opencode-go удаляется.
- Импорт `BoundedReadError` (`plugins/opencode/src/native/auth.rs:43`) нужен только удаляемым `quota_credential*` и удаляется с ними. Иначе clippy `-D warnings` падает.

**Приёмка.**
- Тест: маршрут Claude с непустым `ANTHROPIC_API_KEY` и маршрут Antigravity с непустым `GEMINI_API_KEY` дают `harness_auth_applies = false` и не создают auth-hold. Маршрут без маркеров даёт `true`.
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
  - `launch_failures = 3 после этого` → held(infra). prev = ready, тот же Attempt, Stop launch_failed, уведомление владельцу.
  - gen не трогать: его уже ставит claim.
  - Класс route счётчик не увеличивает.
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
  - integrating → состояние не меняется, `pending += stop`. После исхода шага задача уходит в held(blocked:owner_stop) с prev = состоянием, куда её вернул исход.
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
  - нового коммита нет, `false_done < 2 после этого` → состояние не меняется: Stop false_done, провайдеру follow-up «коммита нет», если он его поддерживает;
  - нового коммита нет, `false_done = 2 после этого` → held(analysis).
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
  - для integration_*: заново сверка с origin и, если разборщик ещё не запущен, запуск разборщика с указанием шага.
  - task-controller.md и integrator.md ссылаются на эту строку, а не пересказывают её.
- **Событие `aux_died`.** Добавить в таблицу «События Task»: порождает supervisor, когда runtime ревьюера или разборщика умер. Приходит в review и held.
- **Счётчик `aux_restarts`.** Растёт на `aux_died`. Сбрасывается на входе в review, на входе в held(analysis) и на `infra_fixed`. Строки:
  - review, `aux_restarts < 3 после этого`: новый Attempt ревьюера;
  - review, `aux_restarts = 3 после этого`: held(infra), prev = review;
  - held(analysis или integration_*), `aux_restarts < 3 после этого`: новый разборщик;
  - held, `aux_restarts = 3 после этого`: состояние не меняется, разборщик больше не запускается, владелец получает уведомление. integration_* продолжает сверку.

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
- Отказ для них возможен только при недоступном Store, это `unavailable(retry_after)`.
- Остальные запросы обслуживаются как раньше.
- Решение записать в core.md и store.md до реестра этапа 1.

**Приёмка.** Тест этапа 1: при заполненном durable-ящике `task.cancel` принимается, `task.create` получает `backlog_full`.

## 9. Не проверено свежей проверкой

Эти места остаются открытыми. Каждое проверяется при открытии этапа, к которому относится:
- сборка и clippy на текущем main;
- пути Windows;
- решения 13г об исходах внутри integrating, Gate claim/merge и смене route против main;
- смысловая верность всех 118 строк пяти автоматов (check.py проверяет форму, а не смысл);
- документы runtime, hooks, integrator, config, daemon и plugins.

## 10. Открытие и закрытие этапа

1. Брать следующий незакрытый этап из backlog; этап 0 ещё предстоит реализовать. Один менеджер работает в одном worktree, один самостоятельный срез — в одной ветке/PR.
2. Зафиксировать актуальный SHA. Перед началом уточнить карту: существующие файлы, реальные вызывающие, конкретные правки и их `refs`/`symbols`, способы проверки и платформенные ограничения. Дальние этапы не привязывать заранее к сегодняшним строкам.
3. Выполнить `codemap.py --open-stage N`: N должен быть следующим незакрытым этапом. Обычный ratchet строго проверяет закрытые этапы и следующий; `--stage N` позволяет отдельно посмотреть и проверить будущий этап без его открытия.
4. Один свежий аудитор проверяет существенные пробелы этапа; после исправлений — одна адресная проверка. Не начинать реализацию с известными существенными противоречиями.
5. Реализовать замену вместе с вызывающими. Проверить затронутые сборочные цели и минимальный Clippy; дополнительные прогоны — по политике владельца и фактической готовности продукта. Не добавлять пустые/формальные тесты ради галочки.
6. Закрыть пункт только по фактическому результату. При закрытии этапа delete/donor-файлы удалены, старые вызывающие не остаются живыми; запись судьбы остаётся в карте. Обновить STATUS только фактически полученными наблюдениями с датой, версией и ограничениями.

## 11. Приёмка на машине владельца

Эти пункты остаются критериями соответствующих этапов backlog. Их не закрывает текущая работа над документацией:

- Windows: сборка поддерживаемой цели, elevated-запуск, владельцы и ACL каталога данных; приватный вход Memory API самим CLI.
- Нагрузка десятью агентами на каждом заявленном харнессе; измерения throughput/p95 относительно baseline, без обещания десятикратного ускорения.
- Аварийное завершение демона и Runtime отдельно: восстановление принятой задачи, отсутствие повторного внешнего эффекта и неучтённого живого исполнителя.
- Cloud providers: реальное создание, чтение/поиск после потери ответа, cancel/orphan, итоговый OID, слот аккаунта и запрет push main; каждый продукт квалифицируется отдельно.
- Remote MCP: настоящий Access/cloudflared, JWT/JWKS, отзыв Grant, привязка session identity и варианты URL-пути.
- macOS: явный отказ запуска как неподдерживаемой платформы; поддержку нельзя обещать до отдельной квалификации.

Владелец подтверждает выполненный пункт датой, версией, платформой и наблюдаемым результатом в PR реализации.

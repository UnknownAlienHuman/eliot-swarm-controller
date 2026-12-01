# Бэклог реализации

> Первая версия сгенерирована скриптом [tools/build_backlog.py](tools/build_backlog.py) из таблицы этапов v2.6 (раздел 12, теперь [migration.md](implementation/migration.md)). Дальше файл правится руками и он главный: при расхождении с таблицей этапов прав этот файл.

**Как брать задачу.** Этапы идут по порядку; внутри этапа пункт — одна задача или одна ветка с PR. Контекст задачи: [ARCHITECTURE.md](ARCHITECTURE.md) плюс файлы из строки «Контекст». Каждый срез обязан уменьшить хотя бы одно число храповика ([GRAPH.md](GRAPH.md), [tools/ratchet.toml](tools/ratchet.toml)) или не трогать его; что удаляется — удаляется в том же этапе. Открытый вопрос этапа решается в начале этапа, решение записывается в файл блока (implementation/), а не в отдельный отчёт.

**Отметка.** Сделанный пункт отмечается [x] в том же PR, где он сделан; этот файл — единственный список статуса.

Этап закрыт, только когда в дереве не осталось файлов с fate delete и donor этого этапа из [code-map.toml](code-map.toml): доноров разбирают, удаления исполняют в пунктах этапа, codemap.py проверяет это в храповике.

## Этап 0. Правила, тесты, опасное

Контекст: [security.md](implementation/security.md), [claude-code.md](implementation/plugins/claude-code.md), [migration.md](implementation/migration.md), [GRAPH.md](GRAPH.md); для тестов — [automata.md](implementation/automata.md) и [store.md](implementation/store.md); для desktop — [cli-mcp.md](implementation/cli-mcp.md).

- [ ] удалить plugins/claude/src/quota.rs (читает учётные данные Claude) — первым, до остального
- [ ] убрать чтение файлов авторизации: вызовы quota.rs Claude (plugins/claude/src/host.rs:561, plugins/claude/src/capabilities.rs:112) — квота Claude до этапа 8 неизвестна (quota.read отвечает unsupported), её источник rate\_limit\_event (plugins/claude/src/events.rs:1406-1450) подключается к Hold вместе с хуками; ветка opencode-go в plugins/opencode/src/quota.rs (opencode auth export); Memory API: crates/eliot-daemon/src/router/inference.rs:354-357, plugins/claude/src/inference.rs, crates/eliot-plugin/src/text\_inference.rs — вызов через вход самого CLI. ModelLoginSource::Files не трогать: смотрит только метаданные файла входа
- [x] AGENTS.md под правила раздела 1
- [ ] узкие тесты: reducer переходов eliot-core (нынешний eliot\_core::apply и command\_transition\_allowed) и Store на временном SQLite (решения ниже)
- [ ] desktop перестаёт запускать и держать демон в своём процессе: запуск и перезапуск — дочерний процесс `swarm start` / `swarm stop` с тем же --data-dir, desktop его не ждёт и не держит
- [x] в CI — deps.py, scc.py и check.py из приложения В с порогами по текущим числам (храповик)
- [ ] храповик сравнивает состав циклов модулей, а не только размер; у каждого скрипта храповика пара образцов «принять / отклонить» в docs/swarm/tools/samples/<скрипт>/{accept,reject}/, ratchet.py прогоняет обе и ждёт код 0 и 1; храповик тестов сравнивает множества прошедших тестов по имени, а не процент (ADA SYS-D58, SYS-D61)
- [ ] новый крейт crates/eliot-client (зависит только от eliot-core): client\_call, client\_call\_typed, wait\_command, wait\_terminal, выбор каталога данных и идентичность вызывающего; desktop и CLI ходят в демон через него (решения ниже); переход на методы реестра — этап 1

**Удаляется в этом этапе.** plugins/claude/src/quota.rs (читает учётные данные Claude) — первым; запрет тестов; отменённые D-12, D-14, D-18, D-21, D-28, D-34

**Решения аудита (01.12.2026).**
- Тесты. Reducer Task в коде ещё нет (этап 2), поэтому узкие тесты этапа 0 — на нынешние eliot\_core::apply (lib.rs:2412, автомат агента) и command\_transition\_allowed (command.rs:291-302). Store::open требует зарегистрированных возможностей харнессов (eliot::register\_harness\_capabilities), поэтому тесты Store лежат в crates/eliot/tests/, вызывают регистрацию первой строкой и открывают файл в std::env::temp\_dir() с именем из ulid; убирает его remove\_file в конце теста (remove\_dir\_all запрещён clippy.toml, tempfile в зависимостях нет и не добавляется). rusqlite в dev-dependencies вне eliot-store не добавляется. Тест «один писатель» — этап 1.
- «В CI» значит ручной workflow Rust (политика владельца 18.11.2026: CI по запросу) плюс локальный cargo test; architecture.yml с тремя скриптами уже идёт на каждый PR.
- eliot-client. RpcRequest и RpcResponse переезжают из eliot-plugin в eliot-core (eliot-plugin реэкспортирует). Таблица METHODS и is\_read\_only переезжают в eliot-core уже здесь, раньше остального этапа 1, потому что их читает клиент. Клиентская часть каталога данных (поиск каталога, чтение daemon info и owner.token, проверка владельца на чтение) и подключение к сокету или каналу — свой код в eliot-client; имена файлов, переменные окружения, предел кадра и identity\_data\_scope — константы и чистые функции в eliot-core, их берут обе стороны, и демон от клиента не зависит. Ожидание выхода демона по записанному процессу (operator.rs:532) переезжает в клиент. startup.rs (ensure\_running и ожидание готовности) уходит из eliot-daemon в CLI (crates/eliot), он и есть запускатель; сам демон client\_call\_typed больше не вызывает.
- Остальные импорты desktop из eliot-daemon (ремонт настроек, VendorLoginConsole, native\_subagents\_policy и profile\_draft\_blocks, desktop\_window\_in\_bounds и DESKTOP\_WINDOW\_MIN, выбор и создание каталога данных) и profile\_vocabulary из eliot уходят на этапе 1 вместе с методами реестра; до тех пор они перечислены исключениями ratchet.toml.

**Критерий приёмки.** `cargo test --locked` локально и ручной workflow Rust (Linux и Windows) зелёные, ratchet.py — код 0; в apps/swarm-desktop нет вызовов client\_call\*, wait\_\* и startup:: из eliot-daemon, а `cargo tree -p eliot-client -e normal` не содержит eliot-daemon, eliot-store и eliot-plugin; остальные импорты desktop из eliot-daemon и ребро desktop → eliot — названные исключения ratchet.toml до этапа 1; в коде нет чтения файлов авторизации харнессов для нужд Swarm (квота, inference, слежение за входом); перенос файла входа OpenCode в изолированный профиль (native/auth.rs) — названное исключение правила 10 security.md до шлюза этапа 10; в AGENTS.md нет запрета тестов

## Этап 1. Узкий реестр

Контекст: [cli-mcp.md](implementation/cli-mcp.md), [core.md](implementation/core.md), [automata.md](implementation/automata.md), [GRAPH.md](GRAPH.md), [store.md](implementation/store.md).

- [ ] трейт Checked в eliot-core (сейчас трейт в apps/swarm-desktop/src/client.rs:82-88 и макрос checked! с :91; derive не обязателен)
- [ ] генератор таблицы переходов из reducer и сверка check.py с automata.md; Task к нему подключается на этапе 2 (reducer Task в коде ещё нет)
- [ ] у каждой таблицы Store назван модуль-владелец — таблица «таблица Store → модуль-владелец» заводится в store.md по нынешней схеме (сейчас там только правило, store.md:14); тест «один писатель» сверяет SQL записи с ней, исключения — константа в самом тесте, список только сокращается
- [ ] clippy disallowed-methods на запуск процессов: уже настроен в clippy.toml с уровнем warn (Cargo.toml:68) — поднять до deny; исключения — #[expect] на месте вызова с reason
- [ ] у записи METHODS (переехала в eliot-core на этапе 0) появляются principals и флаг remote
- [ ] из METHODS генерируются матч диспетчера, список ролей (по principal) и MCP (search, run)
- [ ] коды ошибок в enum, строки на проводе те же (число кодов — `grep -rhoE 'Error::new\(\s*"[a-z_]+"' crates plugins apps | sort -u | wc -l` на начало этапа; enum покрывает все)
- [ ] desktop перестаёт зависеть от eliot-daemon и eliot: ремонт настроек, вход вендора, профили и словарь профилей — методы реестра; геометрия окна — в desktop; исключения ratchet.toml этапа 0 снимаются

**Удаляется в этом этапе.** ручной список ролей внутри router/auth.rs (файл остаётся, keep); нынешний MCP-инструмент swarm с method и params в crates/eliot/src/mcp.rs (rewrite в swarm\_search и swarm\_run); файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 1`

**Критерий приёмки.** новая операция добавляется одной записью и видна в RPC и MCP; `cargo tree -p swarm-desktop -e normal -i eliot-daemon` пуст на Linux и Windows; CLI и desktop переходят на сгенерированное постепенно; CLI-грамматика, обработчики и UX из реестра не генерируются

## Этап 2. Task и Attempt для брифа папки

Контекст: [store.md](implementation/store.md), [automata.md](implementation/automata.md), [daemon.md](implementation/daemon.md), [task-controller.md](implementation/task-controller.md).

- [ ] в существующем Store: Task с ревизией, исходным запросом, kind, бюджетом
- [ ] Attempt с поколением
- [ ] захват одной IMMEDIATE-транзакцией с admission (как launch\_project\_manager)
- [ ] task.edit пишет новую ревизию и экспорт в work-truth.git
- [ ] reducer Task в eliot-core по таблице automata.md; таблица переходов генерируется из него и сверяется check.py
- [ ] Attempt создаётся при claim с n = прежний n + 1 = Task.gen и веткой swarm/\<task>-g\<n> (automata.md, claim; task-controller.md, «Запуск Task», шаг 4)
- [ ] routes.toml, выбор маршрута для claim (max\_live − reserve, Hold), классы ошибок и пробы Hold (routing.md): claim без них не работает

**Удаляется в этом этапе.** — (старый путь ещё работает для остальных брифов)

**Критерий приёмки.** бриф папки создаёт Task; правка задачи даёт новую ревизию; два клиента одновременно шлют claim одной Task с разными id операции — один исполнитель, второй получает in\_progress

**Решения слепой проверки (01.12.2026).** Бриф папки — нынешний вход задачи из файла брифа в папке проекта; этап переводит на Task только его, остальные брифы идут старым путём до этапа 7.

**Решения аудита (01.12.2026).** Бюджет лежит в строке Task (automata.md), отдельной таблицы бюджетов нет. В строке Task есть поле request — исходный запрос владельца. Экспорт в work-truth.git переписывается: нынешний экспорт — снимок без родителя (work\_truth.rs:1294), ревизии Task нужна история. Attempt — новая таблица; строка агента остаётся носителем нативной сессии и ссылается на Attempt. Пересечение областей — консервативное (непересечение glob не доказано — задачи идут по очереди). Идентичность повтора claim — (Task, ревизия, principal, метод, запрошенная привязка запуска); ключ admission переиспользует assignment\_admissions (PK key, brief, schema.rs:2038).

## Этап 3. Task controller для этого сценария

Контекст: [task-controller.md](implementation/task-controller.md), [automata.md](implementation/automata.md), [config.md](implementation/config.md); для запуска разбора — [routing.md](implementation/routing.md) и [runtime.md](implementation/runtime.md); для swarm done и blocked — [cli-mcp.md](implementation/cli-mcp.md).

- [ ] контроллер с ключом по задаче на событиях Store (приём run\_goal\_driver)
- [ ] result kinds change, no\_change, report
- [ ] детектор no\_progress
- [ ] разбор
- [ ] blocked возвращает к прежнему этапу
- [ ] бюджет порциями и held(budget): порция и предел авто-продлений из [budget] config.md, строка Gate decided\_by = auto
- [ ] минимальный Candidate (ревизия, gen, база, дерево, коммит) — вход ревью и очереди; правило эквивалентности — этап 4
- [ ] детектор тишины, сроки ожиданий (review\_ttl, integrate\_ttl, held\_ttl), control.log (store.md), инварианты сверки 2–4 (daemon.md), пределы дочерних задач и каскадная отмена (task-controller.md)

**Удаляется в этом этапе.** для мигрированных брифов: правила таймера и завершения (reload.rs:80, 97-98), assignment\_busy (schema.rs:1232-1318), привязка через Goal, переключение аудита (goal\_audit.rs:293)

**Критерий приёмки.** задача брифа доходит до кандидата без старых правил; ложное «готово» дважды уходит на разбор; исчерпанный бюджет после max\_auto\_extends продлений ставит held(budget) и ждёт владельца

**Решения по вопросам спецификации (01.12.2026).** Списание бюджета, продолжение после budget\_extended (Attempt parked → starting) и возврат held(budget) из integrating — [task-controller.md, «Списание бюджета»](implementation/task-controller.md) и таблицы [automata.md](implementation/automata.md).

**Решения аудита (01.12.2026).** До этапа 4 ревью не назначается: workflow этапа 3 — review = false, кандидат идёт в очередь после зелёных проверок. Gate пишется с этапа 3 только с decided\_by = auto; режим owner, inbox и desktop — этап 7. До runtime этапа 6 turn\_end — нативный turn.completed харнесса, а replace останавливает исполнителя нынешней остановкой агента без карантина. usd\_left = "unknown" до учёта расхода этапа 12; предел задают попытки и время.

## Этап 4. Кандидат и журнал интегратора

Контекст: [integrator.md](implementation/integrator.md), [automata.md](implementation/automata.md), [task-controller.md](implementation/task-controller.md), [daemon.md](implementation/daemon.md).

- [ ] кандидат (ревизия, gen, база, дерево и коммит) с правилом эквивалентности
- [ ] журнал шагов с remote, ref, ожидаемым старым и новым OID
- [ ] доказательство merge-base --is-ancestor
- [ ] очередь встаёт, если remote не читается
- [ ] ревью кандидата: назначение при зелёных проверках, вердикт review, gate accept\_review (task-controller.md, «Ревью»; automata.md, review\_accept)
- [ ] доказательство интеграции переезжает из WorkCommitProof и settle\_work\_commit (eliot-store owner\_decisions/) в журнал интегратора
- [ ] порядок очереди интеграции — FIFO по времени входа в queued в пределах репозитория; задача из held возвращается в хвост
- [ ] ключ переиспользования проверки — дерево, база, версия команды проверки, окружение (integrator.md); допуск кандидата снимается правкой задачи отдельно

**Удаляется в этом этапе.** доказательство интеграции через WorkCommitProof (eliot-store owner\_decisions/; в коде трейлеров Swarm-\* нет, ветви по трейлерам тоже); файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 4`

**Критерий приёмки.** 10 merge подряд без ручного шага; kill -9 процесса демона (интегратор — актор внутри него) на каждом шаге журнала (до записи шага, после sending, после ответа) против локального bare-репозитория — 0 потерь и 0 дублей (дубль — второй коммит того же кандидата в main или второй шаг с тем же ожидаемым новым OID); правка критериев после ревью снимает допуск

**Решения по вопросам спецификации (01.12.2026).** origin\_at\_old — шаг failed с классом not\_sent, новый шаг того же кандидата в голове очереди, второй подряд — step\_unexpected; после sending ответа нет — всегда unknown и чтение origin, backoff только до sending — [integrator.md, «Журнал шагов»](implementation/integrator.md), таблица IntegrationStep в [automata.md](implementation/automata.md).

## Этап 5. Публикация и проверки

Контекст: [integrator.md](implementation/integrator.md), [github.md](implementation/plugins/github.md), [checks.md](implementation/plugins/checks.md), [security.md](implementation/security.md).

- [ ] вход публикации — кандидат
- [ ] forge-push с токеном GitHub App, ключ App у отдельной учётной записи
- [ ] ruleset на main с обходом только для App
- [ ] пустой GIT\_CONFIG\_GLOBAL, свои HOME и XDG в git-раннере наблюдения (git\_monitor.rs), как уже сделано в git\_actions.rs
- [ ] gitleaks на каждом коммите, который покидает машину (периодический push ветки и base..candidate) и на каждом новом коммите агента; находка — checks\_red с сообщением без значения ключа, повтор — held(analysis) (automata.md, security.md)
- [ ] сеть check runner отрезана на Linux, способ для macOS и Windows выбран
- [ ] classify\_outcome (router/project\_checks.rs:1698) переезжает в eliot-core; проверки проекта идут через check runner по workflow, остаток router/project\_checks.rs удаляется

**Удаляется в этом этапе.** публикация из грязного worktree (publication.rs:405, `git add --all`), тип GitPublishTrigger (eliot-core api/git.rs:326) и его построение в automation/definition.rs:1609 (это и есть «авто-правило»; сам файл — донор этапа 12), router/project\_checks.rs после выноса classify\_outcome; файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 5`

**Критерий приёмки.** против настоящего GitHub: потеря ответа после push закрывается проверкой достижимости; канарейка с ключом не доходит ни до ревьюера, ни до remote; push в main с токеном пользователя отклонён ruleset

**Решения слепой проверки (01.12.2026).** forge-push работает внутри службы swarm-forge под отдельной учётной записью: интегратор шлёт в её сокет или канал JSON-запрос {remote, ref, old\_oid, new\_oid}, служба на каждый запрос запускает один короткий процесс forge-push и отвечает JSON {outcome, new\_oid} с классами integrator.md; токен установки App получает служба по ключу App, демон и агенты ключ не читают. Отдельная учётная запись: на Linux — системная служба swarm-forge (User=swarm-forge, Unix-сокет с группой пользователя), на Windows — служба под виртуальной учётной записью NT SERVICE\\swarm-forge с каналом, открытым только пользователю; ставится один раз командой swarm forge-push install с правами администратора. Ruleset на main: запрет прямого push и force-push, обход только у GitHub App Swarm, линейная история; ставит владелец через gh api repos/{owner}/{repo}/rulesets, doctor проверяет. gitleaks — закреплённая версия 8.x, путь и sha256 бинаря в config.toml, правила по умолчанию плюс канарейка; запускается интегратором на `git log base..candidate` до проверок, а также на note и journal.md; находка — checks\_red (Stop с evidence без значения ключа, исполнитель переписывает коммит), повтор — held(analysis); кандидат не уходит ни ревьюеру, ни в remote (automata.md, security.md). Сеть check runner: Linux — `unshare --user --map-root-user --net` (без привилегий; если ядро запрещает user namespace, раннер не стартует и doctor это показывает); Windows — процесс в AppContainer без capability internetClient (гипотеза: AppContainer нужна явная выдача ACL на worktree, target и временный каталог; проверяется в начале этапа); macOS — после этапа 6. Выдачи токенов forge агентам в коде нет; вместо удаления — тест, что в окружении агента нет GH\_TOKEN и GITHUB\_TOKEN.

## Этап 6. Runtime агента и служба ОС

Контекст: [runtime.md](implementation/runtime.md), [daemon.md](implementation/daemon.md), [codex.md](implementation/plugins/codex.md).

- [ ] отсоединённый runtime по контракту A
- [ ] KillMode=process в юните systemd
- [ ] дедлайны хода и остаток wall-бюджета в runtime: протокол в секундах, демон переводит из минут config.md (turn\_max\_min = 60, tool\_max\_min = 20, daemon\_lost\_min = 10)
- [ ] владение Windows Job в runtime
- [ ] переподключение по PID и времени старта
- [ ] остановка поколения: отзыв, запрос, подтверждение, карантин
- [ ] второй харнесс на runtime по контракту A после Claude Code — Codex; предупреждения Codex идут событием runtime в журнал доставки, plugins/codex/src/events/warnings.rs удаляется (native/store\_policy.rs уходит на этапе 12 вместе с plugins/codex/src/discovery.rs)
- [ ] SIGTERM и закрытие консоли: демон закрывается штатно, runtime не трогает
- [ ] OpenCode на runtime по контракту A и общий ACP-плагин первой волны (plugins/README.md, acp.md); Antigravity CLI через ACP — этап 12
- [ ] плагин notify и OnFailure= юнита systemd командой swarm notify (notify.md)
- [ ] Windows: остаётся задача Планировщика (служба SCM работает в сеансе 0 без профиля, харнессы там не войдут); уведомление swarm notify при исчерпании лимита перезапусков
- [ ] macOS: время старта процесса и boot id, сигналы процессам (custody), путь сокета не длиннее 104 байт, launchd; до этого macOS не поддерживается
- [ ] нативные дочерние сессии и перенос семейства источников при смене — в runtime: eliot-store native\_children.rs и source\_handoff.rs переписываются, plugin\_host/host/native\_children.rs и source\_handoff.rs удаляются
- [ ] сверка неизвестного исхода хода после переподключения: история прерывания из транскрипта (plugins/claude/src/history.rs) и ResumePreflight (crates/eliot-plugin/src/resume.rs)

**Удаляется в этом этапе.** убийство групп при рестарте демона (platform/custody.rs:89 restart\_groups), пометка агентов lost до проверки и loss\_recovery в нынешнем виде (router.rs), проверка вендорного launcher при запуске агента (plugin\_host/launcher\_update.rs); файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 6`

**Критерий приёмки.** kill -9 процесса демона (интегратор — актор внутри него) и systemctl restart при 3 живых агентах на Linux и Windows: все 3 подхвачены, ни один не заменён; при остановленном на час демоне зависший ход прерван runtime по turn\_max\_min, а харнесс остановлен по daemon\_lost\_min; смерть runtime гасит потомков; смена поколения не теряет незакоммиченное и не пишет WIP поверх живого процесса

## Этап 7. Владелец, Fluent, завершение миграции

Контекст: [task-controller.md](implementation/task-controller.md), [cli-mcp.md](implementation/cli-mcp.md), [automata.md](implementation/automata.md), [fluent-design-system.md](../design/fluent-design-system.md).

- [ ] gate, swarm inbox, swarm approve, budget\_extend
- [ ] экраны Fluent на новых данных: список задач, карточка задачи (ревизии, Attempt, Stop, Gate), inbox с Gate и approve; экран блокированной цели (inbox\_ui.rs) становится карточкой задачи в held
- [ ] оставшиеся брифы и цели на Task: cadence\_ms Goal не переносится (Task идёт по событиям, не по таймеру), базовая стоимость сессии — в бюджет usd route, эскалация — в Gate analysis\_verdict и replace\_executor
- [ ] пакетное решение владельца: swarm approve по нескольким Gate (донор — api/owner\_inbox.rs)
- [ ] уведомление родителя при завершении дочерних на Task (доноры — digests.rs; файлы остаются до этого этапа, пока ими пользуется старый путь)

**Удаляется в этом этапе.** старый owner inbox, mail notices, completion digests, attention и incidents (router/attention/incidents.rs; таблицы incidents нет), legacy-holds и migrate\_legacy\_holds (provider\_holds остаётся), autonomy, organization, overview, waits, project\_broadcast — когда у них не осталось вызывающих; экраны старого вида не правятся, только переводятся на Fluent; файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 7`

**Критерий приёмки.** при всех gate = owner ни один необратимый переход (merge, cleanup) не случается без approve (deploy зарезервирован до плагина deploy); файлов из `codemap.py --stage 7` в дереве нет

## Этап 8. Хуки

Контекст: [hooks.md](implementation/hooks.md), [task-controller.md](implementation/task-controller.md) (отпечаток и ключ исхода), [runtime.md](implementation/runtime.md), [claude-code.md](implementation/plugins/claude-code.md), [codex.md](implementation/plugins/codex.md).

- [ ] swarm hook через runtime
- [ ] Stop hook со счётчиком в Store
- [ ] перевыдача задачи после компакции
- [ ] onFailure: "block" на PreToolUse, PostToolUse и PostToolBatch Claude Code (hooks.md); у остальных харнессов — запись в STATUS.md
- [ ] SWARM\_RUNTIME\_SOCK в окружении харнесса; swarm hook берёт полномочия только из сокета своего runtime (hooks.md)

**Удаляется в этом этапе.** router/context\_notes.rs и router/insertion\_facts.rs (факты вставки уходят в хуки); файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 8`

**Критерий приёмки.** агент с красными проверками возвращается к работе, на 4-й раз решает детектор; SessionStart(compact) отдаёт текущую ревизию task.md; хуки держат ×10 нагрузки базы, измеренной в начале этапа на стенде с 10 агентами (замер), или переведены на постоянное соединение

**Решения по вопросам спецификации (01.12.2026).** Отпечаток F и ключ исхода K — [task-controller.md, «Отпечаток и ключ исхода»](implementation/task-controller.md); счёт блокировок при мёртвом демоне — [hooks.md](implementation/hooks.md).

## Этап 9. Эволюция писателя Store

Контекст: [store.md](implementation/store.md).

- [ ] замер ожидания писателя в нынешнем Store: crates/eliot-daemon/examples/throughput.rs ingress 600 с при 1, 4 и 16 воркерах и стенд с 10 агентами; метрики — ожидание писателя (запрос записи → store.lock и BEGIN IMMEDIATE) и p50/p99 подтверждения (приём RPC → commit); машины — Windows-машина владельца и Linux
- [ ] один write\_tx вместо 188 ручных фенсов поверх нынешних таблиц (store.md, «Store»)
- [ ] по результату — групповая фиксация шире пачек инструментов, физическое разделение базы; cache.db — только если ждут читатели производных данных (overview, поиск); при p99 ≤ 50 мс и ожидании писателя p99 ≤ 10 мс пункт не делается

**Удаляется в этом этапе.** глобальные блокировки там, где замер показал очередь: Mutex вокруг Store в daemon.rs (store.lock()) и статические Mutex модулей eliot-daemon (список — `rg 'static.*Mutex' crates/eliot-daemon`)

**Критерий приёмки.** решение по замеру, а не по счёту store.lock; p99 подтверждения ≤ 50 мс на целевой машине

## Этап 10. Секреты второго уровня

Контекст: [security.md](implementation/security.md), [claude-code.md](implementation/plugins/claude-code.md).

- [ ] маска файлов Claude Code на Linux и WSL2, запрет чтения на macOS
- [ ] шлюз подстановки для остальных харнессов — только после замера
- [ ] имя настроек маски и сетевого прокси Claude Code сверить с документацией той версии, что стоит на машине, и записать в claude-code.md

**Удаляется в этом этапе.** файлы авторизации с сырым ключом там, где шлюз встал; перенос файла входа OpenCode в изолированный профиль (plugins/opencode/src/native/auth.rs) — когда шлюз встал для OpenCode; файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 10`

**Критерий приёмки.** в окружении и файлах агента нет настоящего ключа провайдера (на нативном Windows маски нет — там критерий выполняет только шлюз, до него STATUS.md помечает «ключ в файле харнесса»); отражённый провайдером заголовок вычищен из ответа

## Этап 11. Облако и удалённый MCP

Контекст: [cloud-agents.md](implementation/plugins/cloud-agents.md), [remote-mcp.md](implementation/remote-mcp.md), [github.md](implementation/plugins/github.md), [runtime.md](implementation/runtime.md), [plugins/README.md](implementation/plugins/README.md).

- [ ] облачный плагин (новый крейт plugins/cloud-agents/) для Claude Code on the web и Jules: Runtime kind = remote, маркер сессии, кандидат по OID из refs/swarm/cloud/
- [ ] удалённый MCP через Access и cloudflared с проверкой JWT и Grant
- [ ] Runtime kind = remote в Store: vendor, external\_ref, poll\_cursor, last\_seen (cloud-agents.md)
- [ ] таблица состояний Claude Code on the web по документации на дату этапа, рядом с таблицей Jules в cloud-agents.md
- [ ] опрос: нет ответа провайдера дольше срока — Runtime unreachable и lost у Attempt; сессия провайдера без нашей задачи — orphan, отчёт владельцу; неизвестное таблице состояние — active с Event provider\_state\_unmapped, кандидат не принимается (cloud-agents.md); квотный ответ — Hold(quota) на route
- [ ] gitleaks на коммитах, полученных fetch из refs/swarm/cloud/, до того как кандидат пойдёт в проверки
- [ ] принципал remote и флаг remote у METHODS; Grant читается из config.toml (секция cloud\_mcp, config.rs:2519)

**Удаляется в этом этапе.** доступ удалённого клиента к любому методу после Access: принципал remote видит только методы с флагом remote из своего Grant (сейчас любой метод открывает общий инструмент crates/eliot/src/mcp.rs, он переписывается на этапе 1); файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 11`

**Критерий приёмки.** (против настоящего провайдера, без подделок) облачный push в main отклонён; потерянный ответ отправки не даёт второй сессии; принципал remote не видит методов без флага remote; без JWKS — 503

**Решения по вопросам спецификации (01.12.2026).** Классы состояний провайдера и предварительная таблица Jules — [cloud-agents.md](implementation/plugins/cloud-agents.md). Остаётся работой этапа: таблица Claude Code on the web по документации на дату этапа; приёмка — тест потерянного ответа и поиска по маркеру.

## Этап 12. Вторая волна и эксплуатация

Контекст: [operations.md](implementation/operations.md), [muse-code.md](implementation/plugins/muse-code.md), [antigravity.md](implementation/plugins/antigravity.md), [config.md](implementation/config.md).

- [ ] плагины Muse Code и Antigravity CLI
- [ ] триггеры cron и on\_event
- [ ] наблюдение сессий
- [ ] учёт расхода
- [ ] хранение и диск
- [ ] обновление с откатом
- [ ] Docker
- [ ] журнал падений (crash record) и swarm who по трейлерам Swarm-Task и Swarm-Gen, которые ставит git-раннер runtime
- [ ] команды steer, interrupt, why, diagnose, doctor, workflow edit и swarm upgrade в реестре METHODS (cli-mcp.md)
- [ ] чекпоинт хода: WIP-коммит по протоколу остановки поколения вместо checkpoint\_restore\_write
- [ ] сроки хранения (operations.md) вместо agent\_retirement.rs
- [ ] вызывающие plugin\_host/host/discovery.rs переходят на реестр, файл удаляется: catalog.rs:638 и 996, command.rs:1223, update\_probe.rs:25, resolution.rs:190, cleanup.rs:2897

**Удаляется в этом этапе.** остатки старых триггеров и watchers (automation/, кроме сопоставления правил, которое уходит в eliot-core), agent\_retirement; файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 12`

**Критерий приёмки.** каждый пункт этого этапа (Muse Code, Antigravity, триггеры, наблюдение сессий, учёт расхода, хранение, обновление с откатом, Docker) работает на одном проекте; откат версии без потери задач

Canonical JSON и sha256 команд не удаляются: на них стоит семантический digest admission (command\_payload\_digest, admission.rs:52-107) и ответ id\_conflict (admission.rs:116-123). Квитанции источников (source\_state) и events.put с commit-before-ack остаются границей эффекта плагина (раздел 10).

**Решения слепой проверки (01.12.2026).** triggers.toml: записи [[trigger]] с id, workflow, одним из cron = "…" или on\_event = {kind, filter} и шаблоном задачи. Наблюдение сессий — каталоги ~/.claude/projects, ~/.codex/sessions и хранилище OpenCode, только чтение. Учёт расхода — поля tokens\_in, tokens\_out, usd, source (provider, estimate или unknown), attempt, route. «Watchers» — автоматизация automation/ и наблюдатели router, которые code-map ведёт до этапа 12.


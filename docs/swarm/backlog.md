# Бэклог реализации

> Первая версия сгенерирована скриптом [tools/build_backlog.py](tools/build_backlog.py) из таблицы этапов v2.6. Дальше файл правится руками; это единственный список этапов — [migration.md](implementation/migration.md) и остальные файлы ссылаются сюда, а не повторяют пункты.

**Как брать задачу.** Этапы идут по порядку; внутри этапа пункт — одна задача или одна ветка с PR. Контекст задачи: [ARCHITECTURE.md](ARCHITECTURE.md) плюс файлы из строки «Контекст». Каждый срез обязан уменьшить хотя бы одно число храповика ([GRAPH.md](GRAPH.md), [tools/ratchet.toml](tools/ratchet.toml)) или не трогать его; что удаляется — удаляется в том же этапе. Открытый вопрос этапа решается в начале этапа, решение записывается в файл блока (implementation/), а не в отдельный отчёт.

**Отметка.** Сделанный пункт отмечается [x] в том же PR, где он сделан; этот файл — единственный список статуса.

Этап закрыт, только когда в дереве не осталось файлов с fate delete и donor этого этапа из [code-map.toml](code-map.toml): доноров разбирают, удаления исполняют в пунктах этапа, codemap.py проверяет это в храповике.

## Этап 0. Правила, тесты, опасное

Контекст: [security.md](implementation/security.md), [claude-code.md](implementation/plugins/claude-code.md), [cli-mcp.md](implementation/cli-mcp.md), [GRAPH.md](GRAPH.md), [store.md](implementation/store.md).

- [ ] удалить plugins/claude/src/quota.rs — первым, до остального, вместе с его вызывающими: `mod quota;` (plugins/claude/src/lib.rs:13); в capabilities.rs quota\_readback → None, удалить external\_quota\_route, вызов crate::quota::uses\_external\_route и EXTERNAL\_ROUTE\_MARKERS (capabilities.rs:109-115, 183-185, 223) с ставшими лишними импортами; вызов в plugins/claude/src/host.rs:561. Докстринг EXTERNAL\_ROUTE\_MARKERS (capabilities.rs:220-222) уходит вместе с константой. Квота Claude до этапа 8 unknown: quota.read (host.rs:561) отвечает `{"status":"unsupported"}` с note, как OpenCode для селектора без читателя (plugins/opencode/src/quota.rs:46-48); её источник rate\_limit\_event (plugins/claude/src/events.rs:1406-1454) подключается к Hold на этапе 8
- [ ] ветка opencode-go в plugins/opencode/src/quota.rs (opencode auth export) удаляется вместе с ставшими мёртвыми quota\_credential и quota\_credential\_for (plugins/opencode/src/native/auth.rs:679, 765-770); остальной код изоляции auth.rs остаётся. После удаления селектор opencode-go получает общий ответ unsupported (quota.rs:46-48), из его note убирается «opencode-go (Go credential)»; ветка `(Some("opencode-go"), "opencode-go")` в quota\_evidence (quota.rs:139) удаляется, таких details больше нет; докстринг модуля (quota.rs:1-2) описывает только путь Console
- [ ] plugins/antigravity/src/quota.rs удаляется: quota.read (plugins/antigravity/src/host.rs:239) отвечает unsupported, как у Claude, и keyring больше не читается. Вместе с ним удаляется windows\_credential\_json (crates/eliot-plugin/src/quota.rs:206-237), других вызывающих у неё нет. quota\_readback в plugins/antigravity/src/capabilities.rs:57-69 становится None. Разбор текстового предупреждения о квоте turn\_restriction и reset\_delay\_ms (quota.rs:13-49) переезжает в events.rs, где его вызывают (events.rs:977, 2660). KEYRING\_TARGET (quota.rs:87-88) переезжает в capabilities.rs: ModelLoginSource::Keyring (capabilities.rs:30-33) читает через windows\_credential\_last\_written только время записи, а не содержимое. `mod quota;` (plugins/antigravity/src/lib.rs:14) убирается
- [ ] рост нативных сессий удаляется из crates/eliot-core/src/observe.rs: SESSION\_GROWTH\_KIND (observe.rs:20), OBSERVED\_ROLLOUT\_FAMILIES (observe.rs:24), SessionGrowthThresholds (observe.rs:102-113), их реэкспорт (crates/eliot-core/src/lib.rs:101-102) и пользователи: crates/eliot-daemon/src/monitor.rs, config.rs:1617, router.rs:6250, plugin\_host/host/observation.rs:737; crates/eliot-store/src/fleet.rs, lib.rs:6726, lifecycle.rs:392, attention\_steps.rs:140; plugins/codex/src/capabilities.rs:198-199 и live\_recovery.rs. Сигналы тяжёлых процессов и дрейфа харнесса остаются. Проверка: `grep -rnE 'SESSION_GROWTH_KIND|OBSERVED_ROLLOUT_FAMILIES|SessionGrowthThresholds' crates plugins apps` пуст
- [ ] строка rusqlite в [dev-dependencies] crates/eliot-daemon/Cargo.toml:57 удаляется (ни код, ни тесты демона rusqlite не используют, GRAPH.md), исключение «eliot-daemon -> rusqlite» снимается из ratchet.toml в том же PR
- [ ] Memory API (crates/eliot-daemon/src/router/inference.rs:350-362, plugins/claude/src/inference.rs, crates/eliot-plugin/src/text\_inference.rs): CLI запускается с собственным приватным CLAUDE\_CONFIG\_DIR (data\_root/inference-native), куда владелец входит сам командой самого CLI (`claude` с этим каталогом); Swarm файл входа не читает, credential\_values не собирает (router/inference.rs:354-360 уходят вместе со второй проверкой на :361). Отсутствие входа демон узнаёт по метаданным файла входа без чтения содержимого: VersionKey::read (crates/eliot-daemon/src/adhoc.rs:999-1009) для файла из ModelLoginSource::Files Claude (.credentials.json, plugins/claude/src/capabilities.rs:26-30), так же, как это делает crates/eliot-daemon/src/router/catalog.rs:1976-2002; если файла нет, демон отвечает ошибкой, и CLI печатает её вместе с командой входа (`claude` с CLAUDE\_CONFIG\_DIR = data\_root/inference-native). Полезную нагрузку на секреты проверяет существующая SecretPolicy::contains\_native\_secret(text) (crates/eliot-core/src/secrets.rs:61): известные значения демона и узнаваемые формы учётных данных (credentials::contains); значений токенов харнесса в ней нет, потому что credential\_values больше не собираются. Она применяется к params (сериализованным вместе с ключами) рядом с проверкой известных значений демона (router/inference.rs:315, owner.token и учётные данные из записей); при совпадении ответ secret\_in\_payload. ModelLoginSource::Files не трогать: читает только метаданные файла входа
- [x] AGENTS.md под правила раздела 1
- [ ] узкие тесты (решения ниже): command\_transition\_allowed — по явной таблице 8×8 (8 состояний CommandState, crates/eliot-core/src/lib.rs:802-811) в crates/eliot-core/src/command.rs:291-305, каждая пара; eliot\_core::apply — по трём веткам ошибок lib.rs:2413-2428 и одному допустимому переходу; Store на временном SQLite — открыть, записать строку, закрыть, открыть снова и прочитать её; open\_read\_only отвергает запись; открытие файла старой схемы обновляет схему
- [ ] desktop перестаёт запускать демон в своём процессе: запуск — дочерний процесс `swarm --data-dir <каталог> daemon --foreground` (форма из operator.rs:50-53; --data-dir глобальный, args.rs:51) (подкоманды start нет, args.rs:1429-1459), остановка — `swarm --data-dir <каталог> daemon stop`; кнопка «перезапустить» остаётся и делает эти два вызова; готовность desktop узнаёт опросом демона через eliot-client с пределом ожидания (link\_ui.rs:296-330 переписывается на это); acl\_repaired демон пишет в свой журнал при старте, desktop его больше не показывает; кнопка Start Swarm (offers\_start, OFFER\_START\_AFTER в live.rs) уходит
- [ ] исключения автостарта CLI в crates/eliot/src/main.rs:165-172 (команды, перед которыми CLI не запускает демон) выносятся из кода в конфигурацию, как сказано в записи crates/eliot/src/main.rs в code-map.toml
- [x] в CI — deps.py, scc.py и check.py из приложения В с порогами по текущим числам (храповик)
- [ ] храповик сравнивает состав циклов модулей, а не только размер. scc.py уже печатает состав самого большого цикла второй строкой. База лежит в docs/swarm/tools/cycles.baseline: по строке на каждый каталог из max\_cycle в ratchet.toml, вида `<src-dir>: модуль, модуль, …`, снятой с вывода scc.py. Правило: состав не расширяется. Модуль в цикле, которого нет в базе, даёт код 1; модуль, ушедший из цикла, удаляется из базы в том же PR
- [ ] у каждого скрипта храповика (deps.py, scc.py, check.py, codemap.py) пара образцов docs/swarm/tools/samples/<скрипт>/{accept,reject}/. Интерфейсы скриптов. deps.py принимает корень репозитория первым аргументом (`deps.py <root>`, deps.py:8); его образец это мини-репозиторий (Cargo.toml с members, crates/\*/Cargo.toml), и имена крейтов в нём повторяют имена из CORE и ALLOWED (deps.py:19-29), иначе граф не применится. scc.py принимает каталог src (`scc.py <src-dir> [предел]`); образец это каталог с модулями .rs, в reject цикл больше предела. check.py принимает путь к файлу (`check.py <automata.md>`); образец это один файл automata.md. codemap.py сейчас работает от текущего каталога (codemap.py:24); на этапе 0 он получает необязательный аргумент корня, по умолчанию текущий каталог; его образец это мини-репозиторий с Cargo.toml, crates/\*/src, docs/swarm/code-map.toml, docs/swarm/backlog.md и файлами target в docs/swarm/implementation/. ratchet.py тоже работает от текущего каталога; на этапе 0 он получает прогон образцов: для каждого docs/swarm/tools/samples/<скрипт>/accept ждёт код 0, для reject код 1, и передаёт скрипту путь образца так, как требует его интерфейс (ADA SYS-D61)
- [ ] храповик тестов по имени (ADA SYS-D58): docs/swarm/tools/tests.baseline — отсортированный список имён из `cargo test --workspace --locked -- --list --format terse`; шаг ручного workflow Rust сравнивает список с базой: пропавшее имя — ошибка, новые имена добавляются в базу в том же PR
- [ ] новый крейт crates/eliot-client (решения ниже): members и workspace.dependencies в Cargo.toml, Cargo.lock, записи code-map для crates/eliot-client/src/ и crates/eliot/tests/, `-p eliot` и `-p eliot-client` в clippy, build и test ручного workflow Rust (.github/workflows/rust.yml:37, 42, 44)
- [ ] в eliot-client переезжает всё семейство вызова демона из crates/eliot-daemon/src/daemon.rs: client\_call, client\_call\_typed, client\_call\_measured, client\_call\_with\_identity(\_measured), client\_call\_with\_agent\_mcp\_tool, client\_call\_with\_explicit\_agent\_mcp\_tool, client\_call\_with\_owner\_credential, client\_call\_with\_remote\_context, client\_call\_with\_remote\_mcp\_tool, raw\_client\_call(\_measured), validate\_client\_call, decode\_client\_result, open\_client\_daemon\_info, client\_is\_owner, wait\_command, wait\_terminal; вызывающие в crates/eliot (cli/\*.rs, mcp.rs) и desktop переходят на eliot-client
- [ ] startup.rs (ensure\_running, reachable, retryable, ожидание готовности) переезжает из eliot-daemon в eliot-client вместе с порождением процесса `swarm daemon`: start\_detached\_daemon (crates/eliot-daemon/src/operator.rs:42), start\_background\_daemon\_executable и start\_background\_daemon (crates/eliot-daemon/src/platform/windows.rs:202, 119) и реэкспорт crates/eliot-daemon/src/lib.rs:72. CLI (crates/eliot/src/main.rs:175-180, crates/eliot/src/cli/daemon.rs:710-716) и desktop (apps/swarm-desktop/src/ui/shell\_ui.rs:2086-2095) вызывают их из eliot-client. Путь к бинарю swarm ensure\_running, как и сейчас, получает аргументом (startup.rs:29). CLI передаёт свой исполняемый файл (std::env::current\_exe), desktop передаёт файл swarm рядом со своим исполняемым файлом (current\_exe().with\_file\_name, shell\_ui.rs:2086-2093); поиска по PATH в коде нет и он не добавляется. Разделяемая блокировка запуска operator.lock (startup.rs:50-60, на Windows событие оператора) это блокировка запускающего клиента, а не daemon.lock, и она переезжает с ensure\_running. Каталог ensure\_running открывает через DataDir::open\_existing; если каталога нет, ensure\_running порождает демон без открытия каталога, и каталог с owner.token создаёт сам демон (сейчас DataDir::open в startup.rs:57-60), после чего клиент ждёт готовности как обычно. Блокировка operator.lock лежит внутри каталога (DataDir::acquire\_operator\_lock), поэтому при отсутствующем каталоге её нет: два одновременных первых запуска порождают два демона, и второй выходит на эксклюзивной daemon.lock (crates/eliot-daemon/src/daemon.rs:279), а оба клиента ждут готовности одного демона. Это единственное изменение поведения первого запуска; тест этапа 0 запускает два клиента на пустом каталоге и ждёт один живой демон. open\_client\_data\_dir тоже переезжает в eliot-client. wait\_for\_daemon\_exit (crates/eliot-daemon/src/operator.rs:532) удаляется из демона: её единственный вызывающий (daemon.rs:1951) уходит в клиент; клиент в raw\_client\_call (сейчас вызов на crates/eliot-daemon/src/daemon.rs:1951) ждёт выхода демона своей функцией по живости записанного pid из клиентской половины каталога данных (сейчас daemon\_alive, operator.rs:507). Демон client\_call\_typed больше не вызывает
- [ ] RpcRequest, RpcResponse и RpcError переезжают из eliot-plugin в eliot-core (eliot-plugin реэкспортирует), RpcResponse::success и failure становятся pub; decode\_private\_frame — кадры протокола плагина, остаётся в eliot-plugin
- [ ] METHODS и is\_read\_only переезжают в eliot-core; в crates/eliot-daemon/build.rs список SHARED\_CRATES и допуск EXISTING для discovery.rs (5 строк с именами харнессов) переносятся на новый путь в том же PR

**Удаляется в этом этапе.** plugins/claude/src/quota.rs — первым; ветка opencode-go; plugins/antigravity/src/quota.rs и чтение keyring; рост нативных сессий в observe.rs; строка rusqlite в dev-dependencies демона; чтение файла входа Claude в Memory API; запрет тестов в AGENTS.md (снят); отменённые D-12, D-14, D-18, D-21, D-28, D-34 в decisions.md остаются зачёркнутыми строками с пометкой «отменено v2.6» — история решений не стирается; файлы с fate delete и donor этапа — `python3 -I docs/swarm/tools/codemap.py --stage 0`

**Решения аудита (01.12.2026).**
- Тесты. Reducer Task в коде ещё нет (этап 2), поэтому узкие тесты этапа 0 — на нынешние eliot\_core::apply (lib.rs:2412, автомат агента) и command\_transition\_allowed. Эти два автомата описаны кодом, а не automata.md: оракул — таблица command.rs:291-305 и ветки ошибок apply. Store::open требует зарегистрированных возможностей харнессов (eliot::register\_harness\_capabilities, вторая регистрация в процессе — ошибка, crates/eliot-core/src/api/harness.rs:708-711), поэтому тесты Store лежат в crates/eliot/tests/: eliot-store — dev-dependency crates/eliot, регистрация — один раз через std::sync::OnceLock в общем модуле тестов; файл — в std::env::temp\_dir() с именем из ulid, в конце теста remove\_file для .db, -wal и -shm (Store включает WAL, eliot-store/src/lib.rs:716; remove\_dir\_all запрещён clippy.toml, tempfile в зависимостях нет и не добавляется). rusqlite в dev-dependencies вне eliot-store не добавляется. Этап 0 Store не меняет, поэтому эти тесты — фиксация поведения перед этапами 1-2, а не доказательство исправления. Тест «один писатель» — этап 1.
- «В CI» значит ручной workflow Rust (политика владельца 18.11.2026: CI по запросу) плюс локальный cargo test; architecture.yml с ratchet.py идёт на каждый PR.
- eliot-client зависит из локальных крейтов только от eliot-core; из внешних — tokio, futures-util, tokio-util, libc (unix), windows-sys (windows). Клиентская половина каталога данных из crates/eliot-daemon/src/platform — открытие существующего каталога без блокировки (DataDir::open\_existing), read\_daemon\_info, read\_owner\_token, проверка владельца на чтение, resolve\_data\_dir, owner\_stopped, account\_home, проверка живости процесса по записанному pid (daemon\_alive, operator.rs:507) — переезжает в eliot-client, и eliot-daemon берёт её оттуда (новое ребро eliot-daemon → eliot-client в deps.py ALLOWED и GRAPH.md): одна копия проверок безопасности каталога, без дублирования. Серверная половина — создание каталога и его ACL, блокировка, слушатель, custody (LocalPeer), bootstrap — остаётся в демоне. IpcStream остаётся в демоне: он держит Option<LocalPeer> (crates/eliot-daemon/src/platform/ipc.rs:1, 17, 138, 171, 202), а LocalPeer нужен только серверу. eliot-client пишет свой подключатель к сокету Unix и именованному каналу Windows без LocalPeer, с тем же ожиданием занятого канала до дедлайна (ipc.rs:206-240); проверка пира остаётся делом сервера. wait\_for\_daemon\_exit (operator.rs:532) удаляется из демона вместе с переездом её единственного вызывающего (daemon.rs:1951) в клиент; клиент ждёт выхода демона своей функцией по живости записанного pid. Константы (имена файлов, переменные окружения, в том числе AGENT\_DATA\_SCOPE\_ENV, предел кадра) и identity\_data\_scope от уже нормализованного абсолютного пути — в eliot-core; нормализация относительного пути от текущего каталога (normalize\_identity\_data\_dir, daemon.rs:2629) — в eliot-client.
- Импорты desktop из eliot-daemon по этапам. Этап 0: client\_call\*, wait\_\*, startup::\*, DataDir::open\_existing, resolve\_data\_dir, owner\_stopped — через eliot-client. Этап 1: persist\_selected\_root (в eliot-client), создание каталога (fresh\_data\_dir, ensure\_private\_data\_dir) — его делает демон при `swarm --data-dir <новый каталог> daemon --foreground`, desktop только порождает этот процесс; ремонт настроек, VendorLoginConsole, native\_subagents\_policy и profile\_draft\_blocks, CLAUDE\_EFFORT\_LEVELS, desktop\_window\_in\_bounds и DESKTOP\_WINDOW\_MIN, profile\_vocabulary и register\_harness\_capabilities из eliot. До этапа 1 они — названные исключения ratchet.toml.

**Критерий приёмки.** `cargo test --locked` локально и ручной workflow Rust (Linux и Windows) зелёные, ratchet.py — код 0, образцы accept и reject каждого скрипта дают 0 и 1; METHODS и is\_read\_only лежат в eliot-core; в apps/swarm-desktop нет вызовов client\_call\*, wait\_\* и startup:: из eliot-daemon, `grep -rn 'eliot_daemon::\(client_call\|raw_client_call\|wait_command\|wait_terminal\|startup\)' crates/eliot/src apps` пуст, `grep -rnE 'eliot_daemon::(DataDir|resolve_data_dir|owner_stopped)' apps` пуст, `grep -rnE 'SESSION_GROWTH_KIND|OBSERVED_ROLLOUT_FAMILIES|SessionGrowthThresholds' crates plugins apps` пуст, `cargo tree -p eliot-client -e normal` не содержит eliot-daemon, eliot-store и eliot-plugin; остальные импорты desktop из eliot-daemon и ребро desktop → eliot — названные исключения ratchet.toml до этапа 1; в коде нет чтения содержимого файлов авторизации харнессов и учётных данных из keyring ОС для нужд Swarm (квота, inference, слежение за входом; метаданные файла и время записи в keyring читать можно), plugins/antigravity/src/quota.rs в дереве нет; перенос файла входа OpenCode в изолированный профиль (native/auth.rs) — названное исключение правила 10 security.md до шлюза этапа 10; в AGENTS.md нет запрета тестов; запуск на приватном стенде: desktop открывается, демон виден в списке процессов как отдельный процесс `swarm daemon`, а не поток desktop; закрытие desktop демон не останавливает — проверено запуском и записано в PR

## Этап 1. Узкий реестр

Контекст: [cli-mcp.md](implementation/cli-mcp.md), [core.md](implementation/core.md), [GRAPH.md](GRAPH.md), [store.md](implementation/store.md).

- [ ] трейт Checked в eliot-core (сейчас трейт в apps/swarm-desktop/src/client.rs:82-87 и макрос checked! с :91; derive не обязателен); вызов checked! (client.rs:106-163) и ручные impl (client.rs:165-200) переезжают с ним в eliot-core (api/checked.rs) — иначе правило сироты (E0117); тело проверки, которому нужен код desktop, сначала выносится в desktop отдельной функцией
- [ ] у каждой таблицы Store назван модуль-владелец — таблица «таблица Store → модуль-владелец» заводится в store.md по нынешней схеме; тест «один писатель» лежит в eliot-store/tests (регистрация харнессов ему не нужна: он читает исходники, а не открывает Store) и статически просматривает crates/eliot-store/src на INSERT, UPDATE и DELETE, сверяя пары (таблица, модуль) с таблицей store.md; исключения — константа пар в самом тесте, их число записано в PR и только сокращается
- [ ] clippy disallowed-methods и disallowed-types на запуск процессов: уровень задан в Cargo.toml:68-69 (warn), пути в clippy.toml — поднять оба до deny; исключения — #[expect] на месте вызова с reason; число мест считается перед правкой (`grep -rn "Command::new" crates plugins apps | wc -l`) и записывается в PR
- [ ] у записи METHODS появляются principals и флаг remote; словарь principals повторяет enum Principal (router.rs:444): owner, remote\_manager, swarm, memory\_inference, agent, project\_rule, run; owner\_only = true ↔ principals = ["owner"]; тест eliot-core: у каждой записи хотя бы один principal
- [ ] из METHODS генерируются матч диспетчера (macro\_rules! по парам (имя, обработчик); регрессия покрытия в router/discovery.rs уходит в генератор), список ролей (по principal, вместо ручного списка router/auth.rs:242-287) и MCP (swarm\_search, swarm\_run); тест с тестовым срезом реестра: новая запись видна в RPC и в swarm\_search, swarm\_run отвергает вызов principal не из списка
- [ ] коды ошибок в enum ErrorCode в eliot-core, строки на проводе те же; множество кодов до и после собирает тест по исходникам (вызов Error::new на нескольких строках учитывается); на 01.12.2026 — 263 разных кода строкой и 125 вызовов с кодом не строкой (константа или переменная), их список — отдельно; enum покрывает все
- [ ] desktop перестаёт зависеть от eliot-daemon и eliot по списку импортов этапа 1 из решений этапа 0: ремонт настроек, вход вендора, профили и словарь профилей — методы реестра; геометрия окна — в desktop; persist\_selected\_root — eliot-client; создание каталога данных — процесс `swarm --data-dir <каталог> daemon --foreground`; регистрация харнессов (apps/swarm-desktop/src/main.rs:121) desktop больше не нужна — Store он не открывает; строки eliot-daemon и eliot в [dependencies] apps/swarm-desktop/Cargo.toml удаляются на этом этапе, исключения ratchet.toml этапа 0 снимаются
- [ ] crates/eliot/src/cli/args.rs: ручные Request-литералы заменяются вызовом записи реестра; грамматика CLI остаётся ручной
- [ ] запись code-map для crates/eliot-store/tests/ (тест «один писатель») добавляется в том PR, который создаёт каталог: до этого запись невозможна (tools/README.md, раздел codemap.py)

**Удаляется в этом этапе.** ручной список ролей внутри router/auth.rs (файл остаётся, keep); нынешний MCP-инструмент swarm с method и params в crates/eliot/src/mcp.rs (rewrite в swarm\_search и swarm\_run); файлы с fate delete и donor этапа — `python3 -I docs/swarm/tools/codemap.py --stage 1`

**Критерий приёмки.** новая операция добавляется одной записью и видна в RPC и MCP (тест выше); `cargo tree -p swarm-desktop -e normal -i eliot-daemon` и `-i eliot` пусты на Linux и в ручном workflow Windows (x86\_64-pc-windows-msvc); CLI-грамматика, обработчики и UX из реестра не генерируются; ratchet.py — код 0

## Этап 2. Task и Attempt для брифа папки

Контекст: [store.md](implementation/store.md), [automata.md](implementation/automata.md), [daemon.md](implementation/daemon.md), [task-controller.md](implementation/task-controller.md), [routing.md](implementation/routing.md).

- [ ] модуль-владелец в eliot-store (crates/eliot-store/src/task/; имя task\_records занято нынешними привязками задач агента) и миграция со следующим номером после последней в schema.rs: таблицы tasks (поля строки Task из automata.md, включая request и scope; новая Task — gen = 0, rev = 1), task\_attempts, task\_admissions (task, rev, principal, method, привязка запуска, id операции) и export\_pending; строка Event на каждый переход в той же транзакции
- [ ] reducer Task в eliot-core по таблице automata.md, чистый: условия claim читает из снимка ClaimFacts (статусы depends, области идущих Task, маршруты с Hold, max\_live, reserve и ценой, бюджет, числа обратного давления), который Store собирает внутри транзакции claim; тест на каждую строку этапа 2 (claim, edit, cancel, claim\_ttl) с конкретным событием; устаревшие gen и rev отвергаются до таблицы
- [ ] генератор таблицы переходов из reducer: функция eliot-core печатает таблицу Markdown с четырьмя колонками Из | Событие | Условие | В, с теми же записями ячеек, что в automata.md; check.py получает режим сверки двух таблиц: строки сравниваются по этим четырём колонкам как строки, колонки Gate и «Что пишется» из automata.md в сверку не входят, смысл условий не сравнивается; первая подключённая таблица — Task
- [ ] task.create (бриф папки — первый вызывающий; проверка depends на циклы) и task.edit (новая ревизия, rev + 1); новые методы — пространство имён task.\*, нынешние task.list и task.get (привязки задач агента) переименовываются в binding.list и binding.get в том же PR
- [ ] захват одной IMMEDIATE-транзакцией с admission (образец — launch\_project\_manager в crates/eliot-store/src/project\_assignment.rs: функция :194, admission::submit\_tx в транзакции :260, IMMEDIATE-транзакция :352): проверка сохранённого ответа по task\_admissions, ClaimFacts, claimed, строка Attempt с n = Task.gen + 1 и веткой swarm/\<task>-g\<n> (automata.md, claim; task-controller.md, «Запуск Task», шаг 4); claim не в ready отвергается до таблицы ответом task\_busy; in\_progress — только ответ на занятую базу (store.md)
- [ ] вне транзакции — worktree для ветки через нынешний код рабочих мест: crates/eliot-daemon/src/workspaces.rs (оркестрация управляемых worktree) и crates/eliot-daemon/src/workspace\_git.rs (операции git над worktree)
- [ ] workflow.toml читается при claim: [budget] → бюджет Task (attempts → attempts\_left, wall\_hours × 60 → wall\_left\_min, usd → usd\_left), workflow\_rev = ревизия workflow.toml в work-truth.git; [gate] до этапа 3 не читается — claim Gate не пишет
- [ ] экспорт ревизии task.md в work-truth.git: владелец — модуль work\_truth демона; Store пишет строку export\_pending в той же транзакции, демон после COMMIT делает коммит с родителем — прежней ревизией (сейчас снимок без родителя, work\_truth.rs:1294) и повторяет до успеха; Store git не трогает
- [ ] таймер claim\_ttl на Store: claimed дольше claim\_ttl\_min → ready, Attempt → stopping (automata.md); check\_ttl — этап 3
- [ ] routes.toml по схеме config.md, выбор маршрута для claim (max\_live − reserve, маршрут с действующим Hold не выбирается) и классы ошибок (routing.md); Hold читается из нынешней таблицы provider\_holds, пишется только событием provider\_hold; пробы Hold — этап 6 (нужен настоящий харнесс)
- [ ] crates/eliot-daemon/src/router/command.rs и crates/eliot-daemon/src/router/command\_verbs.rs: записи code-map (stage 2) проверены по коду и помечены checked, решение этапа записано в code-map
- [ ] старый путь брифа папки удаляется: automation/assignment.rs для брифа папки переходит на task.create; общие механизмы назначения, которыми идут остальные брифы до этапа 7, остаются — названное исключение правила вертикального среза

**Удаляется в этом этапе.** старый путь брифа папки (вход из automation/assignment.rs в project\_assignment для этого брифа); файлы с fate delete и donor этапа — `python3 -I docs/swarm/tools/codemap.py --stage 2`

**Критерий приёмки.** бриф папки создаёт Task; правка задачи даёт новую ревизию и коммит с родителем в work-truth.git; процесс, убитый между COMMIT и экспортом, после перезапуска экспортирует ревизию; два хэндла Store на одном файле одновременно шлют claim одной Task с разными id операции — один исполнитель, второй получает task\_busy; claimed без запуска через claim\_ttl\_min возвращается в ready; храповик не растёт (новые таблицы с одним владельцем, циклы eliot-store не больше ratchet.toml), ratchet.py — код 0

**Решения слепой проверки (01.12.2026).** Бриф папки — нынешний вход задачи из файла брифа в папке проекта; этап переводит на Task только его, остальные брифы идут старым путём до этапа 7.

**Решения аудита (01.12.2026).** Бюджет лежит в строке Task (automata.md), отдельной таблицы бюджетов нет. Критерии, источники и тексты проверок живут в task.md ревизии в work-truth.git; в строке Store — поля автомата, request и scope. Attempt — новая таблица; строка агента остаётся носителем нативной сессии и ссылается на Attempt. Пересечение областей — консервативное (непересечение glob не доказано — задачи идут по очереди). Идентичность повтора claim — (Task, ревизия, principal, метод, запрошенная привязка запуска), ключ — task\_admissions; assignment\_admissions (schema.rs:2038) остаётся проектным назначениям. До runtime этапа 6 Attempt доходит до running по нынешнему запуску агента плагином, launch\_failed — по его ошибке.

## Этап 3. Task controller для этого сценария

Контекст: [task-controller.md](implementation/task-controller.md), [automata.md](implementation/automata.md), [config.md](implementation/config.md); для запуска разбора — [routing.md](implementation/routing.md); для swarm done и blocked — [cli-mcp.md](implementation/cli-mcp.md).

- [ ] контроллер с ключом по задаче на событиях Store (приём run\_goal\_driver)
- [ ] result kinds change, no\_change, report; до этапа 4 `swarm done --no-change` метод отвергает до таблицы ответом unsupported (no\_change всегда идёт через ревью, ревьюера ещё нет)
- [ ] детектор no\_progress по отпечатку F и ключу исхода K (task-controller.md, «Отпечаток и ключ исхода»; Stop hook берёт их же на этапе 8)
- [ ] разбор
- [ ] blocked возвращает к прежнему этапу
- [ ] бюджет порциями и held(budget): порция и предел авто-продлений из [budget] config.md, строка Gate decided\_by = auto
- [ ] минимальный Candidate (ревизия, gen, база, дерево, коммит) — вход ревью и очереди; правило эквивалентности — этап 4
- [ ] детектор тишины (до runtime этапа 6 — нет нативных событий харнесса в нынешнем потоке событий плагина; ping, interrupt и resume — внутренние действия демона над нынешним плагином, не методы METHODS), сроки ожиданий check\_ttl и held\_ttl, control.log (store.md), инварианты сверки 2–4 (daemon.md), пределы дочерних задач и каскадная отмена (task-controller.md)

**Удаляется в этом этапе.** для мигрированных брифов: правила таймера и завершения (reload.rs:80, 97-98), assignment\_busy (schema.rs:1232-1318), привязка через Goal, переключение аудита (goal\_audit.rs:293); router/repeat\_failures.rs и router/tool\_incident.rs (их сигналы входят в детектор); файлы с fate delete и donor этапа — `python3 -I docs/swarm/tools/codemap.py --stage 3`

**Критерий приёмки.** задача брифа доходит до кандидата без старых правил; ложное «готово» дважды уходит на разбор; исчерпанный бюджет после max\_auto\_extends продлений ставит held(budget) и держит её до отмены (продление владельцем — этап 7)

**Решения по вопросам спецификации (01.12.2026).** Списание бюджета, продолжение после budget\_extended (Attempt parked → starting) и возврат held(budget) из integrating — [task-controller.md, «Списание бюджета»](implementation/task-controller.md) и таблицы [automata.md](implementation/automata.md).

**Решения аудита (01.12.2026).** До этапа 4 ревью не назначается: workflow этапа 3 — [review] enabled = false, кандидат идёт в очередь после зелёных проверок; no\_change до этапа 4 не принимается (выше). До этапа 7 held(budget) после max\_auto\_extends снимается только отменой — названное ограничение этапов 3–6. Gate пишется с этапа 3 только с decided\_by = auto; режим owner, inbox и desktop — этап 7. До runtime этапа 6 turn\_end — нативный turn.completed харнесса, а replace останавливает исполнителя нынешней остановкой агента без карантина. usd\_left = "unknown" до учёта расхода этапа 12; предел задают попытки и время.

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
- [ ] gitleaks — предусловие кандидата (integrator.md): на каждом коммите, который покидает машину (периодический push ветки и base..candidate), и на каждом новом коммите агента; находка — checks\_red с сообщением без значения ключа, повтор — held(analysis) (automata.md, security.md)
- [ ] сроки ожиданий review\_ttl и integrate\_ttl

**Удаляется в этом этапе.** доказательство интеграции через WorkCommitProof (eliot-store owner\_decisions/; в коде трейлеров Swarm-\* нет, ветви по трейлерам тоже); файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 4`

**Критерий приёмки.** 10 merge подряд без ручного шага; kill -9 процесса демона (интегратор — актор внутри него) на каждом шаге журнала (до записи шага, после sending, после ответа) против локального bare-репозитория — 0 потерь и 0 дублей (дубль — второй коммит того же кандидата в main или второй шаг с тем же ожидаемым новым OID); правка критериев после ревью снимает допуск; кандидат с канарейкой ключа не уходит ни ревьюеру, ни в remote

**Решения слепой проверки (01.12.2026).** gitleaks — закреплённая версия 8.x, путь и sha256 бинаря в config.toml, правила по умолчанию плюс канарейка; запускается интегратором на `git log base..candidate` до проверок, а также на note и journal.md; находка — checks\_red (Stop с evidence без значения ключа, исполнитель переписывает коммит), повтор — held(analysis); кандидат не уходит ни ревьюеру, ни в remote (automata.md, security.md). Канарейка с ключом не доходит ни до ревьюера, ни до remote — проверяется на этом этапе против локального bare-репозитория, против настоящего GitHub — на этапе 5.

**Решения по вопросам спецификации (01.12.2026).** origin\_at\_old — шаг failed с классом not\_sent, новый шаг того же кандидата в голове очереди, второй подряд — step\_unexpected; после sending ответа нет — всегда unknown и чтение origin, backoff только до sending — [integrator.md, «Журнал шагов»](implementation/integrator.md), таблица IntegrationStep в [automata.md](implementation/automata.md).

## Этап 5. Публикация и проверки

Контекст: [integrator.md](implementation/integrator.md), [github.md](implementation/plugins/github.md), [checks.md](implementation/plugins/checks.md), [security.md](implementation/security.md).

- [ ] вход публикации — кандидат
- [ ] forge-push с токеном GitHub App, ключ App у отдельной учётной записи
- [ ] ruleset на main с обходом только для App
- [ ] пустой GIT\_CONFIG\_GLOBAL, свои HOME и XDG в git-раннере наблюдения (git\_monitor.rs), как уже сделано в git\_actions.rs
- [ ] сеть check runner отрезана на Linux, способ для Windows выбран; macOS — после этапа 6
- [ ] classify\_outcome (router/project\_checks.rs:1698) переезжает в eliot-core; проверки проекта идут через check runner по workflow, остаток router/project\_checks.rs удаляется

**Удаляется в этом этапе.** публикация из грязного worktree (publication.rs:405, `git add --all`), тип GitPublishTrigger (eliot-core api/git.rs:326) и его построение в automation/definition.rs:1609 (это и есть «авто-правило»; сам файл — донор этапа 12), router/project\_checks.rs после выноса classify\_outcome; файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 5`

**Критерий приёмки.** против настоящего GitHub: потеря ответа после push закрывается проверкой достижимости; канарейка с ключом не доходит ни до ревьюера, ни до remote; push в main с токеном пользователя отклонён ruleset

**Решения слепой проверки (01.12.2026).** forge-push работает внутри службы swarm-forge под отдельной учётной записью: интегратор шлёт в её сокет или канал JSON-запрос {remote, ref, old\_oid, new\_oid}, служба на каждый запрос запускает один короткий процесс forge-push и отвечает JSON {outcome, new\_oid} с классами integrator.md; токен установки App получает служба по ключу App, демон и агенты ключ не читают. Отдельная учётная запись: на Linux — системная служба swarm-forge (User=swarm-forge, Unix-сокет с группой пользователя), на Windows — служба под виртуальной учётной записью NT SERVICE\\swarm-forge с каналом, открытым только пользователю; ставится один раз командой swarm forge-push install с правами администратора. Ruleset на main: запрет прямого push и force-push, обход только у GitHub App Swarm, линейная история; ставит владелец через gh api repos/{owner}/{repo}/rulesets, doctor проверяет. Сеть check runner: Linux — `unshare --user --map-root-user --net` (без привилегий; если ядро запрещает user namespace, раннер не стартует и doctor это показывает); Windows — процесс в AppContainer без capability internetClient (гипотеза: AppContainer нужна явная выдача ACL на worktree, target и временный каталог; проверяется в начале этапа); macOS — после этапа 6. Выдачи токенов forge агентам в коде нет; вместо удаления — тест, что в окружении агента нет GH\_TOKEN и GITHUB\_TOKEN.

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
- [ ] swarm workflow edit, steer и interrupt в реестре METHODS (режим owner ставится через workflow edit; cli-mcp.md)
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

**Критерий приёмки.** в окружении и файлах агента нет настоящего ключа провайдера (на нативном Windows маски нет: до шлюза критерий выполняет «ключ в файле харнесса, отмечен в STATUS.md, doctor предупреждает» — исключение 1 правила 10; шлюз остаётся опцией после замера); отражённый провайдером заголовок вычищен из ответа

## Этап 11. Облако и удалённый MCP

Контекст: [cloud-agents.md](implementation/plugins/cloud-agents.md), [remote-mcp.md](implementation/remote-mcp.md), [github.md](implementation/plugins/github.md), [runtime.md](implementation/runtime.md), [plugins/README.md](implementation/plugins/README.md).

- [ ] облачный плагин (новый крейт plugins/cloud-agents/) для Jules: Runtime kind = remote, маркер сессии, кандидат по OID из refs/swarm/cloud/
- [ ] удалённый MCP через Access и cloudflared с проверкой JWT и Grant
- [ ] Runtime kind = remote в Store: vendor, external\_ref, poll\_cursor, last\_seen (cloud-agents.md)
- [ ] Claude Code on the web: таблица состояний и операция поиска сессии по маркеру по документации на дату этапа (не проверены; `claude --cloud` задокументирован, вход только через claude.ai, отмены сессии в документации нет — research 2026-12-01-r3); включается исполнителем только после их проверки и в критерий этапа не входит
- [ ] опрос: нет ответа провайдера дольше срока — Runtime unreachable и lost у Attempt; сессия провайдера без нашей задачи — orphan, отчёт владельцу; неизвестное таблице состояние — active с Event provider\_state\_unmapped, кандидат не принимается (cloud-agents.md); квотный ответ — Hold(quota) на route
- [ ] gitleaks на коммитах, полученных fetch из refs/swarm/cloud/, до того как кандидат пойдёт в проверки
- [ ] принципал remote и флаг remote у METHODS; Grant читается из config.toml (секция cloud\_mcp, config.rs:2519)

**Удаляется в этом этапе.** доступ удалённого клиента к любому методу после Access: принципал remote видит только методы с флагом remote из своего Grant (сейчас любой метод открывает общий инструмент crates/eliot/src/mcp.rs, он переписывается на этапе 1); файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 11`

**Критерий приёмки.** (против настоящего провайдера, без подделок) облачный push в main отклонён; потерянный ответ отправки не даёт второй сессии (тест: создать сессию, потерять ответ отправки, найти сессию по маркеру, довести её до терминального состояния); принципал remote не видит методов без флага remote; без JWKS — 503; правило Access на /mcp не обходится вариантами пути (cloudflared не ниже 2026.10.0, remote-mcp.md)

**Решения по вопросам спецификации (01.12.2026).** Классы состояний провайдера и предварительная таблица Jules — [cloud-agents.md](implementation/plugins/cloud-agents.md). Приёмка — тест потерянного ответа и поиска по маркеру для Jules; Claude Code on the web в критерий не входит (пункт выше).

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
- [ ] команды why, diagnose, doctor и swarm upgrade в реестре METHODS (cli-mcp.md; workflow edit, steer и interrupt — этап 7)
- [ ] чекпоинт хода: WIP-коммит по протоколу остановки поколения вместо checkpoint\_restore\_write
- [ ] сроки хранения (operations.md) вместо agent\_retirement.rs
- [ ] вызывающие plugin\_host/host/discovery.rs переходят на реестр, файл удаляется: catalog.rs:638 и 996, command.rs:1223, update\_probe.rs:25, resolution.rs:190, cleanup.rs:2897

**Удаляется в этом этапе.** остатки старых триггеров и watchers (automation/, кроме сопоставления правил, которое уходит в eliot-core), agent\_retirement; файлы с fate delete, donor и rewrite этапа — `python3 -I docs/swarm/tools/codemap.py --stage 12`

**Критерий приёмки.** каждый пункт этого этапа (Muse Code, Antigravity, триггеры, наблюдение сессий, учёт расхода, хранение, обновление с откатом, Docker) работает на одном проекте; откат версии без потери задач

Canonical JSON и sha256 команд не удаляются: на них стоит семантический digest admission (command\_payload\_digest, admission.rs:52-107) и ответ id\_conflict (admission.rs:116-123). Квитанции источников (source\_state) и events.put с commit-before-ack остаются границей эффекта плагина (раздел 10).

**Решения слепой проверки (01.12.2026).** triggers.toml: записи [[trigger]] с id, workflow, одним из cron = "…" или on\_event = {kind, filter} и шаблоном задачи. Наблюдение сессий — каталоги ~/.claude/projects, ~/.codex/sessions и хранилище OpenCode, только чтение. Учёт расхода — поля tokens\_in, tokens\_out, usd, source (provider, estimate или unknown), attempt, route. «Watchers» — автоматизация automation/ и наблюдатели router, которые code-map ведёт до этапа 12.


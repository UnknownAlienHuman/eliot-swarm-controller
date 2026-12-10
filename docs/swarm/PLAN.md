# Решения и порядок доработки

Проверено по исходникам `main f0814bc883a187571dbe0b8be3f8c030710f7134`, 10.12.2026. Это основания текущего плана, а не второй список статуса. **Исполняемая очередь и единственные галочки — [backlog](backlog.md#текущий-порядок-работ).** Контракты — [ARCHITECTURE](ARCHITECTURE.md), [GRAPH](GRAPH.md) и [implementation](INDEX.md#файлы); судьба исходников — [code-map](code-map.toml).

## Результат, который нужен

Swarm принимает универсальную команду, сохраняет её, выбирает исполнение и доставляет через адаптер. Агенту не требуется знать native API адресата. Обычный чат, автономные Task и их дочерние работы, несколько harness, Git-интеграция, CLI/MCP и WinUI 3 сохраняются. Перезапуск демона не завершает живой native CLI; Runtime держит процессы и журнал, демон переподключается. Неподтверждённый внешний эффект остаётся наблюдаемым и сверяется по исходной операции.

Необходимая надёжность получается из одного владельца операции, сохранённого результата и восстановления. Ещё одна очередь, реестр, supervisor или слой проверки поверх существующего не является сокращением. Git уже владеет содержимым, ветками и merge; Store хранит допуск работы, исход операции и связь с Git OID. Проверка того, жив ли прежний писатель того же worktree, остаётся обязанностью Runtime/Workspace.

## Pure Rust

Решение владельца 09.12.2026 завершает разрешённую ранее обкатку собственных плагинов и скриптов на других языках. Весь поставляемый Eliot-owned executable code, включая hooks, bootstrap, обновление, расширения и инструменты разработки, должен быть Rust. Запрет касается также скриптов внутри Rust-строк, генерируемых файлов и собственной логики в CI.

Git, Cargo, native harness, Basalt, WinUI/Win32 и SQLite остаются внешними инструментами/библиотеками. Декларативные SQL/TOML/JSON/YAML и ресурсы не переписываются в Rust ради расширения файла. Пользовательский проект может запускать свои настроенные проверки; Swarm не навязывает ему язык. Вызов внешнего executable с argv не требует собственного shell-скрипта.

Пока конкретный срез не завершён, существующий путь обозначается как legacy. Новую функциональность на нём не наращивать. Замена подключается вместе со всеми callers; прежний исполняемый путь удаляется в том же PR. Обёртка на Rust, запускающая прежний Python/JS/PowerShell, не закрывает пункт.

### Что действительно требует замены

Подсчёт tracked файлов на указанном SHA: 10 Python-файлов, 3 926 физических LF-строк; один TypeScript-файл, 381 строка. Отдельных tracked shell/PowerShell-файлов нет, но такой код встроен в Rust.

| Область | Текущий источник и вызывающие | Решение |
| --- | --- | --- |
| Architecture tooling — 3 028 Python-строк | `docs/swarm/tools/{ratchet,deps,scc,check,codemap,target_docs,store_owners}.py`; CI `.github/workflows/architecture.yml`, AGENTS и build skill | P3: один dev-only Rust executable; один проход исходников, текущие baselines и проверки. Не добавлять DSL или plugin framework для проверок |
| Проверка проекта — 164 строки | `build/check.py`; пример `policy.check`, automation/build skills. Check runner запускает настроенную команду, а не hardcoded Python | P3: прямые Cargo-команды либо тот же dev executable для выбора изменённых packages. Сохранить смысл `ELIOT_TASK_BASE`; fmt и минимальный Clippy по умолчанию |
| Иконки — 121 строка | `assets/make_icon.py`; готовые ресурсы уже хранятся в Git | P3: удалить ненужную генерацию; если воспроизводимая генерация нужна сборке — маленькая операция того же Rust tooling |
| Local models — 613 строк | `extensions/local-model/swarm_local.py`, extension example, local-model docs, skills | P4: небольшой Rust executable через существующий extension runner и client. Без собственного общего process scanner, нового daemon и копии inference engine |
| OpenCode context — 381 строка TS плюс Rust bridge | `plugins/opencode/src/native/eliot-context.ts`; include/write в `native/server.rs`, `context_hooks.rs`, HTTP RPC/types, host/events | P6: удалить собственный native context plugin и его bridge; использовать проверенные Rust HTTP/SSE и NextInput. Изменение возможностей описано ниже |
| Windows service | `crates/eliot/src/cli/autostart/windows.rs`, embedded Task Scheduler script | P5a: Task Scheduler COM из Rust; сохранить install/readback/uninstall и имеющийся Rust supervisor |
| Windows process operations и probes | `crates/eliot-daemon/src/operator.rs`, platform/server discovery callers; точный список уточняется по текущему дереву перед P5b | P5b: существующий native process/platform слой, Win32/COM; скрытый запуск, точная identity, birth time и Job/breakaway |
| Git reference hook | `crates/eliot-daemon/src/plugin_host/host.rs`; shell hook на Unix, native обработчик в `crates/eliot/src/main.rs` | P7: использовать Rust hook executable на обеих платформах, убрать собственную shell-реализацию |
| Native shell-only callbacks | Например, Windows stop hook в `plugins/codex/src/task_hooks.rs` задаёт команду, которую исполняет сам Codex | P5c: проверить native argv/process entrypoint или существующий native callback. Не объявлять строку с PowerShell-вызовом Rust-реализацией и не убирать callback молча |

P3 сохраняет явный build-режим для прежнего project-check recipe: Clippy не проверяет ту же link/codegen границу. Обычный developer loop остаётся fmt + минимальный Clippy по решению владельца. Переключаются также активные команды в backlog, GRAPH, INDEX, automata/migration и cloud Task examples; исторические примеры помечаются исходной Git-ревизией.

P4 требует единственной сохранённой instance identity между вызовами up и down. Минимальная запись запуска — часть владения extension, не новая модель local servers в daemon. Для прежнего/внешнего Basalt без подтверждённого владения остаются status/check; down/restart не выбирают его по executable. Это явное ограничение миграции старых установок.

Внешний vendor может сам использовать shell для запуска executable: это не основание переписывать vendor. Собственный shell program, который Swarm собирает и поставляет для него, входит в миграцию. Для каждого оставшегося вызова в P5c нужно различить эти случаи.

### OpenCode: выбранная граница

[OpenCode server plugin API](https://opencode.ai/docs/build/plugins/server/) исполняет JS/TS внутри server; [MCP tools](https://opencode.ai/docs/mcp-servers/) не заменяют callback, изменяющий контекст перед model call. Проверено по публичным docs и текущим native callers 09.12.2026. Поэтому собственный TS shim не сохраняется как скрытое исключение. Цель P6 — Rust HTTP/SSE adapter с `NextInput`, без заявленного `TurnSafePoint` для OpenCode. Direct native steer и interrupt сохраняются там, где они поддержаны текущим scope.

Перепроверка v2.4.6 подтверждает: upstream context hook существует, а наш shim передаёт правильные `{type: "text", text}`. P6 — явный выбор Pure Rust и меньшего собственного bridge, не исправление исчезнувшего native API. `opencode-native` preview.3 — Rust terminal client к тому же server; отдельный `opencode-rune` также не доказан как совместимая замена `serve`. Persistent session instructions и их HTTP 204 означают сохранение состояния, а не receipt о применении transient контекста в конкретном ходе; ими этот hook не подменяется.

`NextInput` означает следующий SEND. Завершение текущего хода само по себе не создаёт SEND: запрос остаётся queued до следующего ввода либо своего срока. План не добавляет синтетический prompt. Явный новый запрос `turn_safe_point` получает unsupported, `soonest` выбирает доступную точку. Это конкретное изменение возможностей, не обещание равной задержки доставки.

Уже принятые requests сохраняют исходный digest и привязку к turn. Только сохранённый fallback `soonest` позволяет перевести запрос после terminal settlement в NextInput; explicit point завершается своим предусмотренным исходом. Неизвестный исход старого хода сначала сверяется. Общая поддержка TurnSafePoint других адаптеров остаётся. Attention question без active point больше не обещается живому OpenCode Agent; manager notice сохраняется. Mail/background wakes уже используют обычный durable SEND, их не заменяют пустыми prompt.

Старые per-Agent config roots содержат материализованный `plugins/eliot-context.ts`, а живой OpenCode server уже загрузил его. Удаления source/include недостаточно. P6 завершает или сверяет старые native-эффекты, проводит управляемую замену именно Eliot-owned server через существующий custody/session-resume путь и удаляет только подтверждённый собственный artifact. Пользовательские plugins и чужой server не затрагиваются. Неизвестное исполнение откладывает его cutover; обычный рестарт daemon по-прежнему не завершает живой server. До вывода последних таких экземпляров миграция не считается полной.

## Что объединять, а что уже общее

| Область | Факт текущего кода | Цель среза |
| --- | --- | --- |
| Runtime | Уже есть общий supervisor, custody, journal и map исполнений по ExecutionScope | P1 устраняет расходящиеся intake/readback/lifetime. P2 объединяет durable native-operation admission/dispatch/settlement; второй supervisor не создаётся |
| Agent/Task команды | Обычный Agent использует `commands` и Store dispatch/lifecycle; Task — `task_runtime_intents`, Attempt Store и Task execution dispatch | Один внутренний путь native-эффекта. Task reducer и ревизии сохраняются. Квитанция принятия Task не становится доказательством исполнения native-команды |
| Workspace | Уже есть один WorkspaceManager; Task extension этого manager не является вторым manager | P7 объединяет изменяемые Workspace-записи и create/recover/archive. Task handoff, WIP и quarantine остаются операциями общего владельца |
| Плагины | Общий peer уже ведёт журнал и ACK; native protocols различаются | P8 удаляет оставшиеся повторные neutral lifecycle/config/intake части, оставляя wire translation, native identity и capabilities |
| Внешний API | Реестр METHODS уже общий | P2/P10 используют существующие typed params; второй command registry и повторные DTO-to-JSON модели не нужны |
| Desktop | WinUI 3 — нужный клиент продукта | P10 оставляет UI и действия, убирает собственные бизнес-переходы, дублирующий cache authority и отдельные recovery/polling loops экранов |

Начальные места чтения P1/P2: Store `dispatch.rs`, `lifecycle.rs`, `task_attempts.rs` и его remote/turn-control модули; daemon `router/command/task_execution.rs`, `plugin_host`; Codex/OpenCode host/events. P7: daemon `workspaces.rs`, `workspaces/task.rs`, общая Git-подготовка и Task workspace custody в Store. Это навигация по базе, не разрешение удалить файл целиком. При начале PR точные refs/symbols и его callers фиксируются в code-map по свежему SHA.

P7b заменяет именно recursive deny-create `WorktreeWriteGuard` из `platform/worktree_guard.rs` и его journal/recovery callers в `workspaces.rs`; адресный `repair_managed_worktree_acl` — другой механизм. Вместо полного ACL-обхода обычный local cleanup использует запрет нового writer в Store, подтверждённое завершение старого семейства и drain, последний Git/WIP readback и identity корня. Старые незавершённые ACL journals сначала разрешаются. Это не обещает остановить внешнего same-user писателя, работающего в том же worktree в обход Swarm; неизвестная custody по-прежнему откладывает удаление.

Общий Runtime intent по-прежнему фиксируется в одной Store-транзакции с соответствующим переходом Task и admission receipt. Разные предметные факты не требуют разрыва COMMIT; внешний dispatch идёт только после него. Это обязательная граница P2, уже заданная в automata.

### Границы сокращений и настоящие зависимости

P2 разделён по эффектам: P2a — send, P2b — start/stop. Task start и first input уже имеют разные identity/receipts, как Agent launch и linked SEND; объединение внутренней механики их не склеивает. Общими становятся native-effect факты, а не весь `TaskRuntimeIntent` с его Task revision, custody и recovery. P8 ждёт готового владельца своего семейства, не удаления всех compatibility readers других адаптеров.

P7 не нуждается в новом Runtime API из P2: `reserve_task_workspace`/`confirm_task_workspace` уже отделены от native dispatch, а `TaskRuntimeIntent.workspace` материализуется из существующей custody. Общая Workspace-запись требует переноса этого чтения и adoption callers, но не второго supervisor. Одновременные правки одних колонок/методов согласуются; это причина упорядочить конкретные PR, не заблокировать всю область. P9a1/P9a2, causal triggers P9b и checkpoint recovery P9c также исправляют нынешних владельцев независимо от P2/P7.

Нынешняя Task reservation сохраняет custody Attempt и исключает cache reclamation; это ещё не общий registry исключительного владения любым путём. До P7a сохраняются детерминированные отдельные Task paths/branches, Git collision checks и существующий Workspace slot там, где он применяется. Снятие glob gate не удаляет эти фактические ограничения места.

| Срез | Точные источники на f0814bc8 и граница удаления |
| --- | --- |
| P7a1: local base и независимые worktrees | `workspaces/task.rs:539–545,660–707,779–803`: fetch используется при launch и infra retry. Перенести оба callers и убрать их helper, не fetch публикации. `task_attempts.rs:7507–7547`: glob blocker вызывается из edit/resume/retry/claim; рядом с claim есть отдельное сравнение с Agent. Удаление одного вызова не закрывает срез |
| P7a2/P7a3: child и повторное использование checkout | Writing child использует существующее создание managed worktree. Settled checkout fence снимается в текущей cleanup transaction вместе с прежним Agent; successor lineage и незавершённая custody сохраняются. Это отдельные небольшие PR, не prerequisites общего lifecycle |
| P7b1: убрать фоновое обнаружение cache | `cleanup/worktree_cache.rs:389–401`, `cleanup.rs:3128–3136,132–133`: 24 LF с атрибутами. Явный preview, disk-pressure reclaim, их `CachePass` и terminal scratch retirement остаются. Повторные Git reads сокращаются только внутри одной операции без промежуточного эффекта |
| P7b: ordinary ACL guard | `worktree_guard.rs` — 850 LF, но `stand_cleanup.rs:2854,2908` также использует prepare/recover. Эти 850 строк нельзя записать как удаление P7b. Сначала убрать ordinary callers и разрешить прежние journals; stand caller остаётся до собственного переноса |
| P8c2: Muse publisher | `events/task.rs:255–311`: локальный цикл — 57 LF, весь файл — 312. Общий `peer/task_source` уже обслуживает OpenCode/Antigravity. Уведомления `watch::Sender<()>` и `bool`, а также `Ok`/`TransportClosed` при закрытии отличаются: перенести и явно согласовать их, сохранив pending/ACK semantics |
| P8d3: Claude helpers | `history::{delete_transcript,interrupted}` делят один exact path resolver; `native/client.rs` — одно encoding control success. Transcript recovery и decoder старых Store events не удаляются по возрасту native CLI |
| P10c: конкретный typed caller | CLI Task edit уже checked. В `mcp.rs:330–342` тот же известный DTO превращается в `Value`/`RunArgs` — 13 LF bridge. Перенести на checked client с нынешним output/error boundary; generic MCP остаётся динамическим. Это не исправляет отдельный field-patch intent из P9a2 |

LF в таблице — размеры текущих участков, не обещанная чистая экономия. Замена и адаптация callers входят в тот же diff. Ни 850 строк shared guard, ни большие файлы Task/Runtime нельзя списать целиком по имени.

`dirty_worktree_digest` — не только UI-индикатор: `store/git.rs:731–757` использует его для наблюдения записи, `owner_inbox.rs:2055–2115` — для доказательства потерянной работы; project check делает exact fingerprint. Дешёвый status может не читать изменённые bytes, только если эти consumers сохраняют точный snapshot/честное отсутствие данных. Удалить хэширование везде или подставить пустой digest — регрессия, а не оптимизация.

Retired Goal mutation router уже replay-only. Его удаление требует нулевого drain **и** фактического prune обычных receipts с учётом retention, clock skew и rollback; `retention.rs:1308–1309` отдельно удерживает `goal.round` с Running. Для него остаётся минимальный ID/digest→unknown reader до settlement. `goal.get`, Task Goal/result, project-check worker и Git work-truth — действующие consumers. Retired checkpoint reset RPC уже удалён; P9c проверяет оставшиеся старые intents и совместимость, не обещает ещё раз удалить отсутствующий код.

P3 объединяет реальные повторные source scans: code-map, SCC и Store-owner scripts отдельно читают Rust и разбирают комментарии/строки. Один source index в dev executable обслуживает эти проверки; их разные предметные правила сохраняются. Построчный перенос 3 028 Python LF в Rust оставит повторные парсеры и не докажет сокращение.

### Убрать ожидания из публикации и проверок

Stage 9 получил конкретный caller: `router/command/task_execution.rs:296–319` держит StoreHandle при rebuild/ready чтении полных key vectors. После flush_task_controls нужно сохранить COMMIT barrier, отпустить writer и прочитать high_water вместе с controller/aggregate/result keys в одном ProjectionReaders snapshot на blocking path. Подписка на Events уже открывается до первоначального rebuild; deadline caller уже использует этот read-only путь. Public task.list limit внутренние Vec не ограничивает. Это адресное сокращение владения writer, без заявления о причине ранее измеренного p99 и без нового cache/queue; paging и индексы определяются фактическим объёмом и query plan.

`router/task_publication.rs:21–79` запускает готовую работу только по пятисекундному тику. Завершение worker освобождает его слот, но не продолжает следующую фазу. Store уже фиксирует готовые squash/push в `task_integration.rs:537–560,787–817`; оба перехода возвращают пустой список Events. P7d использует продвижение нынешнего worker и объединённые релевантные сигналы. Одна bus-подписка пропустит эти переходы, а немедленный повтор любого завершившегося worker зациклит заблокированные шаги. Сохраняются Store-очередь, per-repository FIFO, rotation и сроки внешней сверки. До 5 секунд ожидания между быстрыми фазами — вывод из расписания, не измеренный end-to-end benchmark.

`router/task_checks.rs:153,244–247,384–396` ждёт полного обхода shared Cargo target до запуска команды и снова перед возвратом её результата. `git_actions/task_publication.rs:236–298` считает размер для порога 24 GiB; incomplete measurement (500 000 entries или кооперативный бюджет 15 s) превращается в ошибку до запуска executable. После ошибки тот же обход может повториться. P7b2 оставляет дешёвую identity/custody, volume reserve, receipt и scratch cleanup; size/prune уходит в явное либо вызванное нехваткой места обслуживание существующего cache owner. Нынешний post-check путь не меняет outcome при ошибке, но всё ещё задерживает его передачу caller. Для оптимизации не нужен второй cache или повторный process owner.

Низкоприоритетное упрощение текста публикации: `public_prose` отвергает обычные `main.rs`/`v1.2` по форме с точкой, после чего explicit Goal получает общий заголовок. Уже существующий `automatic_title` умеет брать изменённые пути/число файлов. Этот fallback можно переиспользовать без нового генератора текста; политика публичного текста и frozen Git subject остаются. Это предложение к существующему publisher, не доказательство сбоя публикации и не условие закрытия P7d.

P7b3 убирает ещё одну связанную обязанность: `daemon/maintenance_worker.rs:466–475` после каждого Store retention wake вызывает work-truth GC, даже без удалённых строк. Интервал допускает 1 s, default 300 s. `work_truth_repo.rs:16–40` удерживает общую read/write lane во время Git probe и gc; try_lock лишь не мешает уже занятой lane. Команда использует --no-detach --prune=now, без --auto. Простая подстановка --auto неверна: `git_monitor.rs:2008–2009` всегда задаёт gc.auto=0. Явный maintenance invocation должен вернуть Git threshold только для себя, сохранить no-detach/владение и обычный срок удаления объектов. Семантика --auto и gc.auto=0 сверена с [Git manual](https://git-scm.com/docs/git-gc#Documentation/git-gc.txt-gcauto). Новый сборщик мусора поверх Git не нужен.

### Один срок ожидания и один вызов Agent MCP

P10i исправляет конкретное расхождение клиентов. `eliot-client/src/rpc.rs:834–885` проверяет deadline между вызовами, но `swarm.wait` и следующий `command.get` получают собственные 30 + 5 s из `call_timeout`. Desktop `ui.rs:830–874` рассчитывает на срез 1 s, а отмену проверяет после его возврата; последний readback после общего срока также начинает новый RPC. Эти callers работают в background, поэтому блокировка UI thread не установлена. Внутренний донор уже есть: CLI `waits.rs:220–285` ограничивает весь read future через timeout_at исходного deadline. Общая библиотека должна получить этот механизм и typed результат без CLI renderer; frozen command/turn binding и ограниченный transient read retry сохраняются. После переноса удаляется заменённая механика, без нового сервиса ожидания. Срок касается наблюдения, а не полезной работы агента.

P10j убирает лишнюю зависимость локального Agent MCP от daemon. `mcp/http.rs:229–253` перед каждым POST вызывает `api.identity` и превращает любую ошибку в 401; Linux container supervisor держит bridge живым при отдельном рестарте daemon (`cli/daemon.rs:153–179`), так что корректный credential попадает в эту ветку при недоступном IPC. Сам tool call уже передаёт exact identity через `mcp.rs:690–705` и общий client в Router. Initialize и tools/list возвращают статические metadata, не каталог методов: api.methods остаётся авторизованным вызовом. Удаляется только предварительный RPC и его helper; форма headers и предметная проверка Router сохраняются. Не нужны cache токенов, второй auth registry или свой JSON-RPC parser. Это выбор контракта private loopback bridge, не изменение публичного remote MCP. В закреплённом Cargo.lock rmcp 3.12.1 один 401 без challenge не доказывает автоматический OAuth/login: [source f68d901](https://github.com/modelcontextprotocol/rust-sdk/blob/f68d901718a0df0d05ac8d205bc883d93f09aa3e/crates/rmcp/src/transport/common/reqwest/streamable_http_client.rs#L288-L302) требует WWW-Authenticate для AuthRequired; нынешний Eliot его здесь не выдаёт. Подтверждены неверная классификация и лишний IPC, фактическое поведение каждого native клиента не воспроизводилось.

У прежнего P9a2 найден ещё один обход того же receipt shortcut. `router/task_records.rs:65–102` возвращает task.edit.get по SQLite admission, не вызывая существующий `ensure_task_control_receipt_durable`; исходный task.edit ждёт flush и при ошибке journal возвращает AdmissionUnknown. CLI `task.rs:299,535–540` и Owner MCP `mcp.rs:309–318` превращают найденный receipt в success. Для этих readbacks нужна та же exact-ID граница, уже используемая launch и turn-control, без нового журнала. В `probe_task_edit_receipt:395–405` AdmissionUnknown нельзя сворачивать в None и заново собирать patch; отсутствие receipt, запрет Agent read и pending journal — разные исходы. Сбой append после COMMIT не означает потерю самой SQLite mutation; подтверждён дефект ACK/readback. Исторический pending в stop receipt, напротив, не признан ошибкой: контракт отправляет за текущим состоянием в task.get, а cancel DTO вообще не содержит pending.

## Дополнение после проверки локального аудита

Повторная проверка того же main отделяет дефект от наличия похожего кода. Ни метка FULL у файла, ни число просмотренных строк не доказывают работоспособность цепочки. Ниже основания изменений существующей очереди; это статические выводы, без нового запуска harness или тестов.

P8d4 переносит маленькое, но предметное решение из Claude adapter к уже готовому Store owner. `plugins/claude/src/host.rs:1616–1660` возвращает applied после control ACK или локального interrupted flag. Non-Owner путь `router/command.rs:1607` превращает это в terminal команды; Owner-вариант раньше уходит в отдельное ожидание и под этот вывод не подпадает. Codex уже возвращает acknowledged, а Store `native_events.rs:345–507` сопоставляет точные IDs и terminal, в том числе terminal-before-ACK. В Claude flag лишь подавляет повторный control; результат хода классифицируется отдельно по native terminal_reason. Значит нужен общий settlement без второго ожидания в адаптере. [Официальный пример SDK ffa7c116](https://github.com/anthropics/claude-agent-sdk-python/blob/ffa7c116e4b18aefad5c3683b2222df2b5094277/examples/streaming_mode.py#L133-L168) после interrupt отдельно дожидается потребителя результатов; это подтверждает раздельность действий в SDK, не внутреннюю гарантию wire CLI и не live qualification Eliot.

| Достижимый сценарий или граница | Минимальная работа и существующий владелец |
| --- | --- |
| [CheckRun](../../crates/eliot-store/src/check_runs.rs) ставит blocked:secret_scan или infra:secret_scan, но эти состояния не допускаются к повторному scan; resume/infra_fixed их не снимают | P9g: подключить исправление/повтор к нынешним Task controls и CheckRun. Целевой unblocked в automata не считать уже работающим wire API |
| [Session usage](../../crates/eliot-store/src/usage.rs) вычитает общий baseline Agent, хотя fresh restart допускает другую native session | P9f: baseline по сохранённому native subject и namespace; generation-only тоже неверен, потому что обычный resume продолжает прежнюю сессию |
| [Claude events](../../plugins/claude/src/events.rs) принимают terminal exact compact input без boundary, а waiter продолжает ждать | P8d2: донести settlement этой identity, unknown без compaction evidence. Такой trace допускает decoder; выдача его установленным CLI ещё не проверена |
| [Goal UI](../../apps/swarm-desktop/src/ui/goal_ui.rs) показывает fresh mutations для [retired backend](../../crates/eliot-daemon/src/router/goals.rs) | P10e: удалить неработающие действия, сохранить историю; второй Goal writer не возвращать |
| [Chat completion](../../apps/swarm-desktop/src/ui/chat_ui.rs) снимает текущий in-flight key даже для sign-in; [Triggers](../../apps/swarm-desktop/src/ui/triggers_ui.rs) меняет ID при повторе того же save | P10f: привязать completion/retry к своей mutation в текущем ledger. Revision fence уже предотвращает двойную запись Triggers; проблема — потеря исходного readback |
| [Assignment dialog](../../apps/swarm-desktop/src/ui/assignment_ui.rs) хранит индекс и заново строит список адресатов при submit | P10g: сохранять выбранную identity. Server проверки сохраняются, но не заменяют правильный выбор пользователя |
| [Reveal](../../apps/swarm-desktop/src/ui/reveal.rs) и receipt folder intake делают filesystem IO в UI handler | P10h: существующие фоновые задачи; receipt сохраняется до SEND. Число вызовов block_on не является измерением задержки или числом одновременных runtimes |
| [Switch](../../crates/eliot-store/src/switch.rs) пропускает отсутствующего checkout owner при plain launch, но блокирует последующий switch | P7a3: завершать settled fence при delete/reuse, сохраняя successor lineage. Сценарий относится к повторно используемому unmanaged checkout; удалённый managed worktree сюда не относится |
| [Agent snapshot](../../crates/eliot-daemon/src/plugin_host/host.rs) не ограничивает ожидание ответа plugin; force ограничивает reply, но не mailbox send | P1b: один владелец завершает readback и освобождает attention/recovery slot; timeout не означает смерть native процесса |

P9f/P9g, P8d2 и P10e–P10h независимы от больших миграций. P8a также может исправлять текущие resolver/eligibility без ожидания P2; согласование нужно лишь для одновременно изменяемых callers. Малые удаления и исправления не должны месяцами ждать общего переписывания.

**Не добавлять механизмы по опровергнутым основаниям.** WriterFault уже восстанавливает maintenance worker; [replay admission](../../crates/eliot-store/src/admission.rs) возвращает пустой список событий; [retained Muse allowance](../../crates/eliot-daemon/src/router/quota.rs) уже объединяет чтения по harness/account; [cleanup](../../crates/eliot-store/src/cleanup.rs) сохраняет lookahead; [autonomy](../../crates/eliot-store/src/autonomy.rs) проверяет и удалённые полосы временного окна. Для этих путей новый Bus dedup, quota coordinator, recovery service или cache layer не нужен. Ordinary quota miss — другой путь, уточнённый ниже в P8a1. Проблема lifetime зависшего quota read из P1b сохраняется. Разные правила пустого текста и непустой native identity — разные значения, а не основание сделать один универсальный validator.

## Сверка native контрактов 09.12.2026

Версии ниже проверены по upstream; запускные результаты сохраняют собственные версии в документах адаптеров. Минимальный номер, источник схемы и работа на настоящем CLI — разные свидетельства.

| Адаптер | Проверенный upstream | Удаление или исправление |
| --- | --- | --- |
| [Codex](implementation/plugins/codex.md) | stable 0.175.0, `e238de1b`; hooks в Swarm квалифицированы до 0.174.0 | P8a передаёт одну effective config snapshot store/route вместо двух RPC. P9e1 заменяет особый CLI delete общим pinned app-server путём. Active-turn inject уже идёт через turn/steer; новый history-edit API не нужен |
| [OpenCode](implementation/plugins/opencode.md) | server v2.4.6; Rust client preview.3 не меняет server API | P6 удаляет 381 строку TS и связанный Rust bind/poll/resolve, сохраняя native prompt/steer/interrupt и честные capabilities. Persistent instructions не эмулируют удалённый callback |
| [Muse](implementation/plugins/muse-code.md) | SDK/source 1.4.28, `98e9647d`; live evidence остаётся 1.4.25 | P8c1 сводит terminal normalization live/readback; независимый P8c2 удаляет собственный Task publisher, используя уже общий. Официальный Rust SDK не добавляет второго владельца процесса и повторов |
| [Claude](implementation/plugins/claude-code.md) | CLI 2.1.340; специальная qualification остаётся 2.1.335 | P8d1 читает native plugin load diagnostics. Независимый P8d3 объединяет exact transcript resolver и encoding control success; саму transcript recovery и чтение прежних Store событий сохраняет |
| [Antigravity](implementation/plugins/antigravity.md), [ACP](implementation/plugins/acp.md) | CLI 1.5.27; v1 schema 1.36.1, v2 beta.5 Preview; live CLI 1.5.24 | P8e сохраняет v1, убирает неподтверждённый alias load и vendor metadata из общего ACP. V2 потребует другого преобразования событий; второй Runtime не нужен |
| [Copilot remote](implementation/plugins/cloud-agents.md) | Agent Tasks REST 2026-03-10, public preview | P8f использует общий operation/polling. Документированного stop endpoint нет; local Copilot CLI не подменяет этот API |

Конкретные callers на базе f0814bc8: Codex `discovery::verify_initialized_store` теряет уже прочитанный config, затем `CodexRoute::verify_effective_config` читает его заново; `discovery::delete_thread` не применяет frozen store pin и отбрасывает launch args. Muse `events::complete_turn` принимает `Other` как terminal с unknown outcome, а `latest_native_turn_status_in_events`/Task preflight/`observe_view_event` отвергают его. Muse `events/task.rs::publish` повторяет общий `peer/task_source.rs::publish`, уже используемый OpenCode/Antigravity. Claude `observe_system` пропускает plugins/plugin_errors; `history::{delete_transcript,interrupted}` повторяют разрешение одного native root. Это границы удаления, не распоряжение переписать целые файлы.

В Codex handwritten DTO занимают 1 107 физических строк и содержат 73 публичных объявления struct/enum/type, включая ограниченную видимость; тот же подсчёт по 52 файлам v1/v2 stable upstream даёт 915 объявлений. Это сравнение размера контрактной поверхности, не процент семантического покрытия. Полная генерация увеличит поверхность сопровождения. У Muse wire types официального SDK занимают 17 548 физических строк; их wholesale-копирование не сокращает наш адаптер. Используются только реально нужные типы и методы; собственные lifecycle/receipt дубли удаляются независимо от выбора библиотеки. Выигрыш подтверждается удалёнными callers и RPC, без обещанных заранее миллисекунд или числа процессов.

## Размер и способ сокращения

На базе `f0814bc8`: 517 785 физических Rust-строк; после исключения 197 inline test и 302 example строк — 517 286. Все выбранные языки без tests/examples дают 521 919. Комментарии и пустые строки здесь считаются. Python/TS — меньше 1% объёма: одна смена языка не решает раздувание.

Daemon и Store вместе занимают 285 852 физических Rust-строки; plugins с общим SDK — 91 449; desktop — 68 241. Это размеры областей, не обещанные удаления. Срезы могут затрагивать одни и те же файлы, их предполагаемую экономию нельзя складывать. Нынешние `keep` в code-map покрывают 346 557 Rust-строк: такая метка описывает прежнее решение переноса, а не запрет упрощать реализацию. Старый code-map сам по себе не является планом 50k.

Цель владельца — около 50k или меньше собственного нетестового кода всего продукта. До реализации это бюджет дизайна, а не доказанная достижимость:

| Обязанность | Бюджет физических строк, тысяч |
| --- | ---: |
| Общие типы, команды, reducer | 5 |
| Store, admission, delivery, receipts | 7 |
| Runtime, reconnect, платформенный процессный слой | 6 |
| Все native adapters | 8 |
| Task, workflow, triggers | 5 |
| Git, Workspace, интеграция, cleanup | 5 |
| CLI, MCP, client | 4 |
| WinUI 3 | 8 |
| Config, update, diagnostics, dev tooling | 2 |
| **Всего** | **50** |

Последняя строка особенно жёсткая: текущий один Python tooling уже превышает этот бюджет. Его перенос 1:1 в Rust не считается оптимизацией. До каждого среза удалить лишнее поведение и повторный источник, затем переносить оставшееся. Бюджет desktop также требует пересмотра реализации экранов, а не обещания автоматически удалить 60k строк.

В каждом PR показать base/head, объём затронутого механизма и всего продукта, добавлено/удалено/чистую разницу и удалённые callers. Смена языка, перенос в иной crate/repository, форматирование и скрытие за feature flag не дают экономии. Встроенный script остаётся частью объёма родительского файла. Не удалять тесты или требуемые harness/ordinary chat/WinUI ради числа.

## Как агент выполняет пункт

1. Выбрать следующий допустимый пункт [очереди](backlog.md#текущий-порядок-работ) и проверить его зависимости. Сначала исправлять достижимый crash, потерю работы или регрессию. Завершённые этапы 0–12 не открываются заново из-за изменения документа.
2. Зафиксировать свежий SHA; прочитать только нужные контракты, реальных callers и retained state. Для нового среза этапа 12 актуализировать code-map и открыть stage 12 действующим checker. Не вводить stage 13 ради обхода существующего parser.
3. Назвать одного владельца и границу операции. Перенести callers и удалить старый путь в этом же PR. Если пункт содержит независимые изменения, разделить его чекбоксами здесь же в backlog до реализации; не заводить параллельный tracker.
4. Незавершённые старые эффекты читать под исходными ID и digest. Новый writer становится единственным после cutover; migration reader не принимает новую работу и удаляется по названному условию. Совместимость касается upgrade, rollback и retained unknown, а не вечного dual-write.
5. Сначала код, fmt и минимальный Clippy изменённых packages; Windows-specific код требует Windows Clippy. Новые тесты и полный runtime/benchmark прогон отложены до готовности продукта по указанию владельца. Чтение и компиляция не закрывают оставшуюся live qualification этапов 6/9/11.
6. Зафиксировать реальный результат в PR и отметить только выполненный checkbox. Если нужное поведение уже общее, закрыть как no_change с конкретными callers/evidence; не добавлять новую абстракцию. При положительной чистой разнице объяснить обязательный результат и удаляемый долг, не называть это достигнутым сокращением.

P3 заменяет текущие Python checkers и их команды одним Rust entrypoint в том же PR. До его слияния действующие проверки остаются рабочими; новых Python helpers не добавлять. После P3 все инструкции, CI, examples и skills переходят на существующую Rust-команду. В этом плане она целевая и пока не выдаётся за доступную.

## Доноры и история решений

Подтверждённые по source паттерны и сопоставимые размеры — [donors](../reference/donors.md#source-size-comparison-and-reuse-boundaries). CCCC полезен отделённым session owner, ACPX — общей transport/session реализацией, Waku — native-service sharing по совместимой конфигурации, Paseo — cursor/reconnect, Symphony — компактным scheduler, Delta connector — prefix ACK. Их гарантии и платформы различаются: переносится проверенный механизм, без чужого orchestrator и второго Store.

Сверка Helicon `prod 2bb82679` и OpenCodex `2.100.18/95c1fd4b`, `dev 202d93b9` от 10.12.2026 уточняет существующие срезы. Source anchors и границы — [donors](../reference/donors.md#helicon-and-updated-opencodex-2026-12-10).

- **P8c: сокращать lifecycle, а не писать третий transport.** У Helicon MSP host + session facade занимают 815 строк, но используют внешний SDK, отдельный server и Store. Наш `plugins/muse/src/native/client.rs:127–129` уже связывает Muse с общим stdio transport; весь plugin — 16 470 Rust-строк, из них host/events — 10 648. Это область разбора общих operation paths, а не обещание удалить все event mappings. Полный SDK loop или Helicon SessionManager рядом с Runtime не нужен. Helicon делит host по account/workspace; у нас `host.rs:1032–1067` передаёт Attempt identity в process environment. Совпадение workspace не разрешает объединять такие процессы. P8c переносит общий код, сохраняя точные native session и scope; отдельный pool не является условием сокращения.
- **P1a/P2/P8b: сохранить уже работающие границы.** OpenCodex #9411 связывает retained ACP continuation с конкретной WebSocket conversation, #9413 ограничивает и упорядочивает compressed Cursor frames. Eliot уже имеет durable operation/session binding и последовательные bounded readers; эти исправления не требуют второго replay owner или decoder queue. В #9442 `--standalone` исправляет запуск клиента, присоединившегося к чужому background OpenCode service, который не увидел injected config. Eliot уже запускает owned `serve`, а lookup использует `--standalone`; этот флаг не добавляется к `serve` по аналогии. Shared service допускается только с совместимой effective config и scope. Конкретное малое удаление P8b: `plugins/opencode/src/host.rs:312–321` повторяет в AgentSession HTTP client и неизменяемый native_scope уже принадлежащего ему OwnedServer; убрать поля/постоянный clone и пользоваться существующими accessors (`native/server.rs:951–956`). Независимый handle event task и retained session receipts сохраняются.
- **P8a1: объединить оставшийся ordinary quota miss.** В `router/catalog.rs:1693–1725` параллельные misses одного verified source доходят до отдельных `plugin_host.quota`; `host/native_queries.rs:888–912` каждому выделяет metadata reader. Четыре interactive reader slots ограничивают число, но не объединяют работу; отдельный launch pool в 32 слота сюда не относится. В существующем `CatalogCache` нужен bounded quota in-flight state по образцу уже общих model reads (`catalog.rs:1456–1513`), с тем же пределом числа tracked источников. Тип `ModelRead` и его stale/backoff policy не переносятся в квоты: сохраняются quota freshness/error policy, некэшируемый Busy и auth/executable fence перед публикацией. Muse allowance остаётся у своего готового account owner. Кодовый результат — один native read на один совпадающий источник, без нового cache framework; выигрыш времени пока не измерен.

Прежний PLAN содержал подготовку уже реализованного этапа 0 и последовательные аудиты. Они доступны в [истории Git на f0814bc8](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/f0814bc883a187571dbe0b8be3f8c030710f7134/docs/swarm/PLAN.md); новая копия архива не создаётся. Сохраняются нормативные решения в implementation: ordinary chat отдельно от Task, один scope-aware Runtime, Project manager не равен retired folder pilot, aggregate planning через Task, bounded unknown/readback и один Git publish pipeline. Исторические доказательства остаются в STATUS с исходными датами и SHA.

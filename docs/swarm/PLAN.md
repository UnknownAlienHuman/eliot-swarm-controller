# Решения и порядок доработки

Проверено по исходникам `main f0814bc883a187571dbe0b8be3f8c030710f7134`, 09.12.2026. Это основания текущего плана, а не второй список статуса. **Исполняемая очередь и единственные галочки — [backlog](backlog.md#текущий-порядок-работ).** Контракты — [ARCHITECTURE](ARCHITECTURE.md), [GRAPH](GRAPH.md) и [implementation](INDEX.md#файлы); судьба исходников — [code-map](code-map.toml).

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

Прежний PLAN содержал подготовку уже реализованного этапа 0 и последовательные аудиты. Они доступны в [истории Git на f0814bc8](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/f0814bc883a187571dbe0b8be3f8c030710f7134/docs/swarm/PLAN.md); новая копия архива не создаётся. Сохраняются нормативные решения в implementation: ordinary chat отдельно от Task, один scope-aware Runtime, Project manager не равен retired folder pilot, aggregate planning через Task, bounded unknown/readback и один Git publish pipeline. Исторические доказательства остаются в STATUS с исходными датами и SHA.

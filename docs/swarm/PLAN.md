# Решения и порядок доработки

Проверено по исходникам `main f0814bc883a187571dbe0b8be3f8c030710f7134`, 10.12.2026. Это основания текущего плана, а не второй список статуса. **Исполняемая очередь и единственные галочки — [backlog](backlog.md#текущий-порядок-работ).** Контракты — [ARCHITECTURE](ARCHITECTURE.md), [GRAPH](GRAPH.md) и [implementation](INDEX.md#файлы); судьба исходников — [code-map](code-map.toml).

## Результат, который нужен

Swarm принимает универсальную команду, сохраняет её, выбирает исполнение и доставляет через адаптер. Агенту не требуется знать native API адресата. Обычный чат, автономные Task и их дочерние работы, несколько harness, Git-интеграция, CLI/MCP и WinUI 3 сохраняются. В detached режиме Runtime держит процессы и журнал при перезапуске демона, демон переподключается. Неподтверждённый внешний эффект остаётся наблюдаемым и сверяется по исходной операции.

Граница текущей поддержки — [runtime](implementation/runtime.md): detached выбран для Codex/Muse/OpenCode/Antigravity; Claude остаётся daemon-owned, native Linux без container supervisor и macOS — attached. Windows Task Scheduler restart ещё не квалифицирован в этапе 6. Сохранение native работы при любом рестарте на любом harness/OS не считается уже достигнутым свойством.

Необходимая надёжность получается из одного владельца операции, сохранённого результата и восстановления. Ещё одна очередь, реестр, supervisor или слой проверки поверх существующего не является сокращением. Git уже владеет содержимым, ветками и merge; Store хранит допуск работы, исход операции и связь с Git OID. Проверка того, жив ли прежний писатель того же worktree, остаётся обязанностью Runtime/Workspace.

### Ближайшие самостоятельные изменения

| Срез | Что удаляем | Польза |
| --- | --- | --- |
| P8g | Автоматический запрет native subagents и Task-only override OpenCode | Harness использует собственное делегирование; Swarm продолжает управлять Task/worktree |
| P8b1 | Обязательное ожидание MCP inventory/connected для ordinary inherit | Доступный чат запускается при временно недоступном необязательном tool server |
| P8a | Вывод «429 означает подтверждённый лимит и отсутствие работы» из неполного Codex error | Ошибка proxy сохраняет настоящий неопределённый исход без ложного account Hold |

Эти изменения используют существующие запуск, события и routing; P2 и переписывание Runtime им не требуются. Точные callers и ограничения приведены ниже; галочки остаются только в backlog.

### Готовность к реализации

Самостоятельные срезы можно реализовывать сейчас: у них названы владелец, вызывающие, удаляемый путь и наблюдаемое поведение. Это не обещание готовности всей миграции или идеальной эксплуатации. Открытые измерения этапа 9 не уложились в свои пороги; успешный Architecture ratchet проверяет документы и выбранные статические свойства, а не работу установленных harness. P6 осознанно убирает OpenCode TurnSafePoint: внешняя почта сохраняет durable SEND, но прежняя коррекция внутри живого хода не обещается. Обновлённый upstream и ранее квалифицированная версия различаются в таблице native контрактов ниже. Эти ограничения не блокируют локальные исправления и не требуют нового цикла полного аудита перед каждым PR.

## Pure Rust

Решение владельца 09.12.2026 завершает разрешённую ранее обкатку собственных плагинов и скриптов на других языках. Весь поставляемый Eliot-owned executable code, включая hooks, bootstrap, обновление, расширения и инструменты разработки, должен быть Rust. Запрет касается также скриптов внутри Rust-строк, генерируемых файлов и собственной логики в CI.

Git, Cargo, native harness, Basalt, WinUI/Win32 и SQLite остаются внешними инструментами/библиотеками. Декларативные SQL/TOML/JSON/YAML и ресурсы не переписываются в Rust ради расширения файла. Пользовательский проект может запускать свои настроенные проверки; Swarm не навязывает ему язык. Вызов внешнего executable с argv не требует собственного shell-скрипта.

Пока конкретный срез не завершён, существующий путь обозначается как legacy. Новую функциональность на нём не наращивать. Замена подключается вместе со всеми callers; прежний исполняемый путь удаляется в том же PR. Обёртка на Rust, запускающая прежний Python/JS/PowerShell, не закрывает пункт.

### Что действительно требует замены

Подсчёт tracked файлов на указанном SHA: 10 Python-файлов, 3 926 физических LF-строк; один TypeScript-файл, 381 строка. Отдельных tracked shell/PowerShell-файлов нет, но такой код встроен в Rust.

| Область | Текущий источник и вызывающие | Решение |
| --- | --- | --- |
| Architecture tooling | `swarm-dev ratchet`; CI `.github/workflows/architecture.yml`, AGENTS и build skill | P3: один dev-only Rust executable, общий индекс исходников, текущие baselines и проверки; без свёртки guards и Store ownership до числа |
| Проверка проекта | `swarm-dev project-check`; пример `policy.check`, automation/build skills. Check runner запускает настроенную команду, а не hardcoded Python | P3: `ELIOT_TASK_BASE` и private target сохранены; fmt и минимальный Clippy по умолчанию, build/link через явный `--build` |
| Иконки — удалён 121 LF | Неиспользуемый генератор удалён; сохранённый ICO и его встраивание в Windows не менялись | Этот срез P3 не меняет сборку и CI |
| Local models — 613 строк | `extensions/local-model/swarm_local.py`, extension example, local-model docs, skills | P4: небольшой Rust executable через существующий extension runner и client. Без собственного общего process scanner, нового daemon и копии inference engine |
| OpenCode context — прежние 381 строка TS плюс Rust bridge | Новый адаптер больше не содержит shim и bind/long-poll/resolve | P6: Rust HTTP/SSE и NextInput для новых поколений; отдельно вывести старые уже загруженные экземпляры и их подтверждённые artifacts |
| Windows service | `crates/eliot/src/cli/autostart/windows/scheduler.rs` и существующий supervisor в `windows.rs` | P5a: Task Scheduler COM из Rust заменил встроенный скрипт; границы проверки в backlog |
| Windows process operations и probes | `crates/eliot-daemon/src/operator.rs`, platform/server discovery callers; точный список уточняется по текущему дереву перед P5b | P5b: существующий native process/platform слой, Win32/COM; скрытый запуск, точная identity, birth time и Job/breakaway |
| Git reference hook | `crates/eliot-daemon/src/plugin_host/host.rs`; shell hook на Unix, native обработчик в `crates/eliot/src/main.rs` | P7: использовать Rust hook executable на обеих платформах, убрать собственную shell-реализацию |
| Native shell-only callbacks | Например, Windows stop hook в `plugins/codex/src/task_hooks.rs` задаёт команду, которую исполняет сам Codex | P5c: проверить native argv/process entrypoint или существующий native callback. Не объявлять строку с PowerShell-вызовом Rust-реализацией и не убирать callback молча |

P3 сохраняет явный build-режим для прежнего project-check recipe: Clippy не проверяет ту же link/codegen границу. Обычный developer loop остаётся fmt + минимальный Clippy по решению владельца. Переключаются также активные команды в backlog, GRAPH, INDEX, automata/migration и cloud Task examples; исторические примеры помечаются исходной Git-ревизией.

P4 требует единственной сохранённой instance identity между вызовами up и down. Минимальная запись запуска — часть владения extension, не новая модель local servers в daemon. Для прежнего/внешнего Basalt без подтверждённого владения остаются status/check; down/restart не выбирают его по executable. Это явное ограничение миграции старых установок.

Внешний vendor может сам использовать shell для запуска executable: это не основание переписывать vendor. Собственный shell program, который Swarm собирает и поставляет для него, входит в миграцию. Для каждого оставшегося вызова в P5c нужно различить эти случаи.

### OpenCode: выбранная граница

[OpenCode server plugin API](https://opencode.ai/docs/build/plugins/server/) исполняет JS/TS внутри server; [MCP tools](https://opencode.ai/docs/mcp-servers/) не заменяют callback, изменяющий контекст перед model call. Проверено по публичным docs и текущим native callers 09.12.2026. Поэтому собственный TS shim не сохраняется как скрытое исключение. Цель P6 — Rust HTTP/SSE adapter с `NextInput`, без заявленного `TurnSafePoint` для OpenCode. Direct native steer и interrupt сохраняются там, где они поддержаны текущим scope.

Перепроверка v2.4.6 до удаления shim подтвердила: upstream context hook существует, а прежний shim передавал правильные `{type: "text", text}`. P6 — явный выбор Pure Rust и меньшего собственного bridge, не исправление исчезнувшего native API. `opencode-native` preview.3 — Rust terminal client к тому же server; отдельный `opencode-rune` также не доказан как совместимая замена `serve`. Persistent session instructions и их HTTP 204 означают сохранение состояния, а не receipt о применении transient контекста в конкретном ходе; ими этот hook не подменяется.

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

P1/P2 одновременно с переносом операции сужают её доступ: immutable input и нужные Store/Runtime/Workspace handles вместо передачи всего `RouterInner`. `rpc_latency.rs:135–295` содержит AsyncMutex и StoreGuard с DerefMut, а не выделенный SQL thread. Законченная Store-операция сохраняет составную транзакцию; read-only подготовка использует существующий snapshot reader. Новый service container и по actor на таблицу не нужны. Это предметное сокращение зависимости в затронутом коде, не отдельная массовая перестановка файлов.

P7b заменяет именно recursive deny-create `WorktreeWriteGuard` из `platform/worktree_guard.rs` и его journal/recovery callers в `workspaces.rs`; адресный `repair_managed_worktree_acl` — другой механизм. Вместо полного ACL-обхода обычный local cleanup использует запрет нового writer в Store, подтверждённое завершение старого семейства и drain, последний Git/WIP readback и identity корня. Старые незавершённые ACL journals сначала разрешаются. Это не обещает остановить внешнего same-user писателя, работающего в том же worktree в обход Swarm; неизвестная custody по-прежнему откладывает удаление.

Общий Runtime intent по-прежнему фиксируется в одной Store-транзакции с соответствующим переходом Task и admission receipt. Разные предметные факты не требуют разрыва COMMIT; внешний dispatch идёт только после него. Это обязательная граница P2, уже заданная в automata.

### Границы сокращений и настоящие зависимости

P2 разделён по эффектам: P2a — send, P2b — start/stop. Task start и first input уже имеют разные identity/receipts, как Agent launch и linked SEND; объединение внутренней механики их не склеивает. Общими становятся native-effect факты, а не весь `TaskRuntimeIntent` с его Task revision, custody и recovery. P8 ждёт готового владельца своего семейства, не удаления всех compatibility readers других адаптеров.

P9a1/P9a2, causal triggers P9b и checkpoint recovery P9c также исправляют нынешних владельцев независимо от P2/P7.

#### Contracts

**P7a · Store 209 → 210.** Сначала применяется миграция 209 (Task mail, #2306). Оба scope резервируют путь и ветку через [reserve_workspace](../../crates/eliot-store/src/workspace/persistence.rs#L401). [WorkspaceManager](../../crates/eliot-daemon/src/workspaces.rs#L882) создаёт и проверяет checkout. Единственный владелец записи `workspaces` — модуль `eliot-store/src/workspace`. Claim, `ExecutionScope`, журнал start и внешние протоколы сохраняют прежний формат.

[Миграция 210](../../crates/eliot-store/src/schema.rs#L532) выполняется в одной транзакции `BEGIN IMMEDIATE`. Она сохраняет записи Agent, переносит подготовку и custody Task в `workspaces` и связывает `task_attempt_custody.workspace_id` с `workspaces.id`. До резервирования ссылка равна NULL. Состояние `reserved` хранится как `creating`, готовность выводится из фазы. После [сверки](../../crates/eliot-store/src/schema.rs#L606) подготовки, handoff, identity, фазы, готовности, процесса и archive OID удаляются `workspace_json`, `workspace_ready`, `workspace_state`, `workspace_process_json` и `workspace_archive_oid` из custody. Расхождение отменяет всю транзакцию.

**Читатели переходят вместе с писателем.** [task_custody_with_workspace](../../crates/eliot-store/src/schema.rs#L641) соединяет Attempt с проекцией `task_workspace_readback`. Её читают Runtime и adoption, admission и замена executor, анализ и детектор, проверки, атрибуция и [список активных Attempt для `who`](../../crates/eliot-store/src/attribution.rs#L169), [передача Workspace](../../crates/eliot-store/src/task_attempts.rs#L5473), WIP, архивирование, уборка worktree и кэша. Представления Agent и восстановление команд Agent выбирают только записи Agent. Для старых копий стенда [временное представление](../../crates/eliot-store/src/store/connection.rs#L5) доступно при чтении без миграции. [Восстановление checkpoint](../../crates/eliot-store/src/workspace/legacy_restore.rs#L41) находит связанные checkout обоих scope в `workspaces`. Писатели 209 и 210 не работают одновременно. Для отката после COMMIT восстановить резервную копию 209.

При фазе `unknown` [подготовка Task](../../crates/eliot-daemon/src/workspaces/task.rs#L656) дожидается подтверждения выхода Git-процесса и проверяет checkout без повторного создания. Для перехода в `ready` при запуске нужны сохранённая идентичность процесса и успешная проверка Git. [При отзыве](../../crates/eliot-daemon/src/workspaces/task.rs#L470) после сверки процесса и Git существующий checkout остаётся в `ready`, подтверждённое отсутствие даёт `removed`. До разрешения исхода путь занят.

**Проверка 13.12.2026 на `7e0da7048`.** На копии SQLite сохранились пять состояний custody, handoff, archive OID и индекс Task mail. `who_attempts` вернул путь и базовый OID. Расхождение готовности откатило миграцию на 209. Во временном Git-репозитории на Windows WorkspaceManager подтвердил существующий checkout, оставил неизвестный исход без повторного создания и при отзыве зафиксировал отсутствие. Для нового checkout проверены защищённый DACL и сохранённая идентичность каталога. Без доказательства выхода или при незавершённом stop Store блокировал передачу пути. После сверки преемник получил тот же каталог и WIP. После трёх шагов terminal cleanup в Store и Git ветка и checkout удалены, WIP и архив сохранили прежний HEAD.

При переносе на `1c74675fe` проверены оба scope на копии SQLite и связанном Git worktree. Незавершённый checkpoint restore блокировал резервирование по общему каталогу Git. [Читатель отката](../../crates/eliot-store/src/tasks/admission.rs#L943) обнаружил передачу одного checkout до миграции и после неё.

#### Границы соседних срезов

| Срез | Точные источники на f0814bc8 и граница удаления |
| --- | --- |
| P7a1: local base и независимые worktrees | Обычный локальный launch и старый infra retry используют закреплённую локальную базу без fetch. Cloud launch и публикация сохраняют сетевой путь. Claim, edit, resume и retry проверяют custody и не сравнивают globs независимых worktrees между Task и с Agent. |
| P7a2/P7a3: child и повторное использование checkout | Writing child использует существующее создание managed worktree. Settled checkout fence снимается в текущей cleanup transaction вместе с прежним Agent; successor lineage и незавершённая custody сохраняются. Это отдельные небольшие PR, не prerequisites общего lifecycle |
| P7b1: отключить периодический обход worktree cache | Периодический reclaim Windows удалён, terminal scratch retirement остаётся. Явный preview Agent/Task по-прежнему не удаляет данные; reclaim при нехватке места сохраняет прежний охват только managed Agent. Кэши могут оставаться дольше. Повторные Git reads проверяются отдельно |
| P7b: ordinary ACL guard | `worktree_guard.rs` — 850 LF, но `stand_cleanup.rs:2854,2908` также использует prepare/recover. Эти 850 строк нельзя записать как удаление P7b. Сначала убрать ordinary callers и разрешить прежние journals; stand caller остаётся до собственного переноса |
| P8c2: Muse publisher | Muse использует `peer/task_source`, как OpenCode и Antigravity. Локальный цикл удалён. Закрытие канала не подтверждает доставку: нужен пустой durable journal. |
| P8d3: Claude helpers | `history::{delete_transcript,interrupted}` делят один exact path resolver; `native/client.rs` — одно encoding control success. Transcript recovery и decoder старых Store events не удаляются по возрасту native CLI |
| P10c: конкретный typed caller | Локальный Owner MCP вызывает тот же checked Task edit напрямую; общая подготовка больше не зависит от CLI. Generic MCP остаётся динамическим; P9a2 отдельно исправляет сравнение намерения при повторе |

LF в таблице — размеры текущих участков, не обещанная чистая экономия. Замена и адаптация callers входят в тот же diff. Ни 850 строк shared guard, ни большие файлы Task/Runtime нельзя списать целиком по имени.

`dirty_worktree_digest` — не только UI-индикатор: `store/git.rs:731–757` использует его для наблюдения записи, `owner_inbox.rs:2055–2115` — для доказательства потерянной работы; project check делает exact fingerprint. Дешёвый status может не читать изменённые bytes, только если эти consumers сохраняют точный snapshot/честное отсутствие данных. Удалить хэширование везде или подставить пустой digest — регрессия, а не оптимизация.

Retired Goal mutation router уже replay-only. Его удаление требует нулевого drain **и** фактического prune обычных receipts с учётом retention, clock skew и rollback; `retention.rs:1308–1309` отдельно удерживает `goal.round` с Running. Для него остаётся минимальный ID/digest→unknown reader до settlement. `goal.get`, Task Goal/result, project-check worker и Git work-truth — действующие consumers. Retired checkpoint reset RPC уже удалён; P9c проверяет оставшиеся старые intents и совместимость, не обещает ещё раз удалить отсутствующий код.

В P3 общий source index заменяет отдельное чтение Rust в code-map, SCC и Store-owner проверках. Их предметные правила сохраняются; совместимость старого лексического вида code-map учитывается отдельно от общего разбора SCC и Store. Сам перенос языка не доказывает сокращение строк.

### Убрать ожидания из публикации и проверок

Stage 9 получил конкретный caller: `router/command/task_execution.rs:296–319` держит StoreHandle при rebuild/ready чтении полных key vectors. После flush_task_controls нужно сохранить COMMIT barrier, отпустить writer и прочитать high_water вместе с controller/aggregate/result keys в одном ProjectionReaders snapshot на blocking path. Подписка на Events уже открывается до первоначального rebuild; deadline caller уже использует этот read-only путь. Public task.list limit внутренние Vec не ограничивает. Это адресное сокращение владения writer, без заявления о причине ранее измеренного p99 и без нового cache/queue; paging и индексы определяются фактическим объёмом и query plan.

`router/task_publication.rs:21–79` в исходном варианте запускал готовую работу только по пятисекундному тику. Теперь тот же worker продолжает до двух точных локальных переходов; запуск по новым входящим фактам ещё требует отдельного пробуждения. Store уже фиксирует готовые squash/push в `task_integration.rs:537–560,787–817`; оба перехода возвращают пустой список Events. P7d использует продвижение нынешнего worker и объединённые релевантные сигналы. Одна bus-подписка пропустит эти переходы, а немедленный повтор любого завершившегося worker зациклит заблокированные шаги. Сохраняются Store-очередь, per-repository FIFO, rotation и сроки внешней сверки. До 5 секунд ожидания между быстрыми фазами — вывод из расписания, не измеренный end-to-end benchmark.

P7b2: initial и rebuild больше не ждут подсчёт размера Cargo target до запуска или после фиксации результата. Проверки целевого каталога, резерва, активного writer, receipt и обязательная scratch cleanup остаются. На Windows явное обслуживание владельца продолжает ограниченный проход существующего cache owner и не является автоматическим лимитом. Linux-удаление shared target остаётся открытым: существующее удаление не связывает сам эффект с точно проверенным каталогом.

P7b3 отвязывает work-truth Git GC от Store retention. Тот же воркер проверяет порог Git с отдельным пятиминутным интервалом без стартового GC и догоняющих запусков. Ручная команда использует тот же Git owner и exclusive lane. Только явный gc --auto возвращает стандартный порог; no-detach и двухнедельный срок недостижимых объектов сохраняют границы очистки. Скорость рабочего экземпляра не измерялась.

### Один срок ожидания и один вызов Agent MCP

P10i переносит ограниченное ожидание CLI в существующий общий client. Ожидание асинхронного IPC, точный readback и пауза используют исходный deadline. Desktop сохраняет последнее подтверждённое наблюдение и не начинает дополнительный запрос после истечения срока. Завершение локального ожидания не отменяет команду. Синхронную подготовку локального соединения этот срок не прерывает.

P10j убирает лишнюю зависимость локального Agent MCP от daemon. `mcp/http.rs:229–253` перед каждым POST вызывает `api.identity` и превращает любую ошибку в 401; Linux container supervisor держит bridge живым при отдельном рестарте daemon (`cli/daemon.rs:153–179`), так что корректный credential попадает в эту ветку при недоступном IPC. Сам tool call уже передаёт exact identity через `mcp.rs:690–705` и общий client в Router. Initialize и tools/list возвращают статические metadata, не каталог методов: api.methods остаётся авторизованным вызовом. Удаляется только предварительный RPC и его helper; форма headers и предметная проверка Router сохраняются. Не нужны cache токенов, второй auth registry или свой JSON-RPC parser. Это выбор контракта private loopback bridge, не изменение публичного remote MCP. В закреплённом Cargo.lock rmcp 3.12.1 один 401 без challenge не доказывает автоматический OAuth/login: [source f68d901](https://github.com/modelcontextprotocol/rust-sdk/blob/f68d901718a0df0d05ac8d205bc883d93f09aa3e/crates/rmcp/src/transport/common/reqwest/streamable_http_client.rs#L288-L302) требует WWW-Authenticate для AuthRequired; нынешний Eliot его здесь не выдаёт. Подтверждены неверная классификация и лишний IPC, фактическое поведение каждого native клиента не воспроизводилось.

Первая часть P9a2 закрывает ложное подтверждение: task.edit.get проверяет запись control journal по исходному ID после проверки метода, Task и квитанции. Pending возвращает AdmissionUnknown и не ведёт к пересборке field patch. Проверка совпадения исходных полей при повторе остаётся открытой. Сбой append после COMMIT не означает потерю самой SQLite mutation. Исторический pending в stop receipt, напротив, не признан ошибкой: контракт отправляет за текущим состоянием в task.get, а cancel DTO вообще не содержит pending.

## Дополнение после проверки локального аудита

Повторная проверка того же main отделяет дефект от наличия похожего кода. Ни метка FULL у файла, ни число просмотренных строк не доказывают работоспособность цепочки. Ниже основания изменений существующей очереди; это статические выводы, без нового запуска harness или тестов.

Из архитектурной части аудита дополнительно перенесены сужение Router/Store доступа в P1/P2 и полный workspace scope общего анализа P3 с локальными разрезами CLI/Desktop в P10. Предложение убрать обязательного планировщика для атомарной работы уже поддержано кодом: `tasks.rs:855–857` создаёт Direct в ready, `task_records.rs:630–631` выбирает Direct для managed Goal. Исправлены слишком широкие формулировки ARCHITECTURE и этапа 3: manager planning относится к явно заданной Aggregate. Новый режим, классификатор сложности и ещё один implementation пункт для уже работающего direct claim не нужны.

Сверка оставшихся небольших находок также уточняет существующую очередь: quoted secret redaction → P9h; потерянная причина отказа scanner → P9g; stale move/assignment callbacks → P10b; реальный текстовый редактор вместо default app под названием «редактировать» → P10h. Возможное отсутствие SQLite build define в Docker остаётся неподтверждённой оптимизацией: итоговые compile options и эффект не измерены, условием готовности это не становится.

P1b уточнён по `plugins/codex/src/host.rs:2849–2864,3223–3320,3396–3412`: Task может создать native thread и получить ошибку readiness до установки TaskSession, после чего точный session readback возвращает null. Нужно удержать native subject до последующих fallible шагов либо подтвердить его cleanup. Демон уже сохраняет ProcessIdentity до bootstrap (`task_runtime.rs:1011–1028`); из этого trace не следует утечка живого процесса. Ordinary Agent удерживает session на аналогичном пути, поэтому второй общий реестр для исправления не требуется.

P8d4: обычный Claude interrupt возвращает только подтверждение принятия с точными command/turn IDs. Существующий Store связывает ответ с терминальным событием, независимо от порядка прихода. Локальный flag по-прежнему подавляет повторный native control; естественный terminal не подтверждает interrupt. Ограниченный проверенный still_queued сохраняется как сведения об очереди, не как terminal evidence. Owner и idle пути не меняются. Живой Claude не проверялся.

| Достижимый сценарий или граница | Минимальная работа и существующий владелец |
| --- | --- |
| [CheckRun](../../crates/eliot-store/src/check_runs.rs) ставит blocked:secret_scan или infra:secret_scan, но эти состояния не допускаются к повторному scan; resume/infra_fixed их не снимают | P9g: подключить исправление/повтор к нынешним Task controls и CheckRun. Целевой unblocked в automata не считать уже работающим wire API |
| [Session usage](../../crates/eliot-store/src/usage.rs) вычитает общий baseline Agent, хотя fresh restart допускает другую native session | P9f: baseline по сохранённому native subject и namespace; generation-only тоже неверен, потому что обычный resume продолжает прежнюю сессию |
| [Claude events](../../plugins/claude/src/events.rs): точный terminal `/compact` без границы сжатия | P8d2 завершает ожидание с неизвестным результатом; живую сессию это не блокирует. Фактическая выдача такого события установленным CLI не проверялась |
| [Goal UI](../../apps/swarm-desktop/src/ui/goal_ui.rs) | P10e убрал неподдерживаемые изменения исторического Agent Goal. Просмотр истории и создание Task сохранены; [сервер](../../crates/eliot-daemon/src/router/goals.rs) по-прежнему читает сохранённый результат прежней команды |
| [Chat completion](../../apps/swarm-desktop/src/ui/chat_ui.rs) и [Triggers](../../apps/swarm-desktop/src/ui/triggers_ui.rs): привязка результата к действию | P10f: вход не завершает чужое действие; повтор сохранения с тем же draft и revision использует исходный ID. Refresh не отменяет завершение Save, а ошибка чтения не отменяет подтверждённое сохранение. Revision fence сохраняется |
| [Assignment dialog](../../apps/swarm-desktop/src/ui/assignment_ui.rs): выбор получателя и профиля | P10g сохраняет точного агента и поколение или имя профиля. Смена списка не меняет выбор, а исчезновение записи требует выбрать заново. Server проверки сохраняются |
| [Reveal](../../apps/swarm-desktop/src/ui/reveal.rs) и receipt folder intake | P10h: открытие пути и подготовка receipt работают в существующем фоновом потоке; receipt сохраняется до SEND, ошибка очистки не скрывает принятый Task. Иконки не проверяют диск. Изменённый файл открывается в системном Notepad; существующие команды открытия конфигурации и журнала отдельно называют приложение по умолчанию |
| [Switch](../../crates/eliot-store/src/switch.rs) и повторное использование checkout | P7a3: после успешного внешнего cleanup финальная Store-транзакция снимает только settled fence точного сохранённого checkout, Agent и generation. Уже осиротевшие и несовпадающие ключи не исправляются автоматически; lineage и незавершённые switch остаются |
| [Agent snapshot](../../crates/eliot-daemon/src/plugin_host/host.rs) не ограничивает ожидание ответа plugin; force ограничивает reply, но не mailbox send | P1b: один владелец завершает readback и освобождает attention/recovery slot; timeout не означает смерть native процесса |

P9f/P9g, P8d2 и P10e–P10h независимы от больших миграций. P8a также может исправлять текущие resolver/eligibility без ожидания P2; согласование нужно лишь для одновременно изменяемых callers. Малые удаления и исправления не должны месяцами ждать общего переписывания.

**Не добавлять механизмы по опровергнутым основаниям.** WriterFault уже восстанавливает maintenance worker; [replay admission](../../crates/eliot-store/src/admission.rs) возвращает пустой список событий; [retained Muse allowance](../../crates/eliot-daemon/src/router/quota.rs) уже объединяет чтения по harness/account; [cleanup](../../crates/eliot-store/src/cleanup.rs) сохраняет lookahead; [autonomy](../../crates/eliot-store/src/autonomy.rs) проверяет и удалённые полосы временного окна. Для этих путей новый Bus dedup, quota coordinator, recovery service или cache layer не нужен. Ordinary quota miss — другой путь, уточнённый ниже в P8a1. Проблема lifetime зависшего quota read из P1b сохраняется. Разные правила пустого текста и непустой native identity — разные значения, а не основание сделать один универсальный validator.

## Сверка native контрактов 10.12.2026

Версии ниже проверены по upstream; запускные результаты сохраняют собственные версии в документах адаптеров. Минимальный номер, источник схемы и работа на настоящем CLI — разные свидетельства.

| Адаптер | Проверенный upstream | Удаление или исправление |
| --- | --- | --- |
| [Codex](implementation/plugins/codex.md) | stable 0.175.0, `e238de1b`; hooks в Swarm квалифицированы до 0.174.0 | P8a передаёт одну effective config snapshot store/route вместо двух RPC. P9e1 заменяет особый CLI delete общим pinned app-server путём. Active-turn inject уже идёт через turn/steer; новый history-edit API не нужен |
| [OpenCode](implementation/plugins/opencode.md) | server v2.5.1, `d98c6c18`; Rust client preview.3 не меняет server API | P8b1 убирает обязательный MCP connectivity gate для ordinary inherit. Pool/reconnect, quota classification и compaction остаются native. P6 отдельно удаляет TS context bridge с прежней явно описанной границей возможностей |
| [Muse](implementation/plugins/muse-code.md) | SDK/source 1.4.28, `98e9647d`; live evidence остаётся 1.4.25 | P8c1 использует одно правило terminal для live/readback; P8c2 перевёл Task publisher на уже общий путь. Официальный Rust SDK не добавляет второго владельца процесса и повторов |
| [Claude](implementation/plugins/claude-code.md) | CLI 2.1.341, changelog `4278391c`; специальная qualification остаётся 2.1.335 | Исправления native resume, Windows child cleanup и MCP login не требуют своих workaround loops. P8d1 показывает диагностику загрузки Eliot; P8d3 использует общий поиск точного транскрипта и общее кодирование успешного ответа |
| [Antigravity](implementation/plugins/antigravity.md), [ACP](implementation/plugins/acp.md) | CLI 1.5.28; v1 schema 1.37.0, v2 beta.6 Preview; live CLI 1.5.24 | P8e сохраняет v1 и разделение vendor metadata. Native login/status не становится стартовым gate; optional title/fork не создаёт новых сущностей. V2 требует другого decoder, без второго Runtime |
| [Copilot remote](implementation/plugins/cloud-agents.md) | Agent Tasks REST 2026-03-10, public preview | P8f использует общий operation/polling. Документированного stop endpoint нет; local Copilot CLI не подменяет этот API |

Конкретные callers на базе f0814bc8: Codex `discovery::verify_initialized_store` теряет уже прочитанный config, затем `CodexRoute::verify_effective_config` читает его заново; `discovery::delete_thread` не применяет frozen store pin и отбрасывает launch args. Muse `events::complete_turn` принимает `Other` как terminal с unknown outcome, а `latest_native_turn_status_in_events`/Task preflight/`observe_view_event` отвергают его. Muse `events/task.rs::publish` повторяет общий `peer/task_source.rs::publish`, уже используемый OpenCode/Antigravity. Claude `observe_system` пропускает plugins/plugin_errors; `history::{delete_transcript,interrupted}` повторяют разрешение одного native root. Это границы удаления, не распоряжение переписать целые файлы.

**P8b1: убрать лишнее ожидание MCP при запуске чата.** OpenCode сам ведёт startup/reconnect, сохраняет каталог при временных сбоях и ограничивает ожидание первоначального подключения; v2.5.0 объединяет совместимые remote connections внутри одного server. На проверенной базе `f0814bc8` start и resume в `plugins/opencode/src/host.rs` применяли `observe_mcp_servers` и `gate_mcp_inventory` даже при inherit. Для ordinary inherit ожидание и отказ удаляются. Если Swarm bridge присутствует, effective config по-прежнему должна содержать точный Agent transport без Owner; отсутствие необязательного bridge означает unverified, а не отказ чата. Explicit minimal, required MCP и Task сохраняют свои ограничения. Срез независим от P2. [Контракт и upstream sources](implementation/plugins/opencode.md#mcp-без-обязательного-ожидания-подключения).

**Обновление harness не создаёт новый механизм Swarm.** В OpenCode v2.5.1 `provider.quota`/`retryAfterMs` уже укладываются в `events.rs::terminal_provider_restriction`; `provider.content-filter` сохраняется как provider error, а не account Hold. В Claude 2.1.341 исправлены native resume/MCP/Windows cleanup. Сохраняем свои session/operation binding и custody, но не добавляем поверх harness второй reconnect, replay, compactor или parser текста квот. Номер установленного бинарника и оставшаяся live qualification видны отдельно от нового исходника.

**P8a: OpenCodex replay refusal теряется внутри Codex.** У OpenCodex 2.100.19 refusal после возможной отправки может иметь HTTP 429. Codex 0.175.0 убирает custom code и header, оставляя `responseTooManyFailedAttempts + httpStatusCode:429`. Срез P8a убирает status-only вывод RateLimit и `provider_request_refused_before_work` для этой неоднозначной формы в существующем native classifier. Она также не создаёт общий Task Outage. Явные native limit codes остаются. Неполный настоящий 429 тоже будет unconfirmed — данных для различения здесь нет. Существующие Store/routing получают provider error и unknown effect, без нового parser/retry owner. [Цепочка upstream и целевой контракт](implementation/plugins/codex.md#инварианты-и-отказы).

Для Task перенос включает `events/mod.rs::attach_native_error` и `provider_holds.rs:907`: иначе исчезнувший RateLimit превратится в общий Outage. Точный structured вариант нормализуется в существующий `native_error.code`; Store исключает только этот код из вывода Outage, сохраняя provider origin. Код передаётся без whitelist в нынешнем Task DTO. Это одна общая константа и существующая ветка классификации, без нового поля/состояния и без разбора текста HTTP ошибки.

**P8g: native delegation без навязанного запрета.** Новые Codex/Claude/OpenCode snapshots с omitted policy сохраняют native поведение; сохранённые deny и frozen snapshots не переписываются. В OpenCode Task только frozen explicit allow снимает прежний принудительный запрет, не обходя проверки Attempt и native session. First-run bootstrap не добавляет deny и использует обычный порядок имён доступных локальных profiles, без отдельного denial ranking. Native дети остаются внутри parent ExecutionScope/Runtime (для Task — его Attempt); новые Task, slots и registry для них не нужны. Routing продолжает учитывать выбранный владельцем deny. Проверка списка и настроек без native запуска не подтверждает работу конкретного установленного harness.

Для ordinary Agent здесь есть связанный cleanup caller: `plugins/opencode/src/host.rs:1033–1125` отказывает любому present parent с детьми. Task использует отдельное retained native session состояние и этот archive caller не вызывает. Независимый ранний срез P9e расширяет существующую cleanup.apply операцию ordinary Agent: сохраняет точный subtree и уже зарегистрированные artifact bindings **до** эффекта, затем сверяет все эти IDs в том же native store. Нынешний inventory хранит только target_present/has_children (`native/client.rs:92–96,462–545`), поэтому один ответ DELETE недостаточен. [OpenCode v2.5.1, Session.remove](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session.ts#L425-L438) удаляет parent перед рекурсивным удалением children: возможен частичный исход. Readback исходного набора позволяет продолжить только доказанно оставшиеся owned IDs тем же API и завершить все затронутые artifacts существующим Store owner. Отсутствие root не доказывает отсутствие descendants; unknown relation/custody остаётся видимой незавершённой операцией. Новый child registry и отдельный artifact на каждого native ребёнка не нужны; это узкое применение P9e, без ожидания всей P7 и без добавления Task archive. P8g может включить delegation раньше: нынешний archive сохраняет такие сессии и не блокирует само исполнение. Полная очистка native subtree до P9e не заявляется. Сейчас replay cleanup.apply возвращает сохранённый ответ, а artifact.reconcile не делает NativeSession readback; P9e должен расширить именно этот original apply owner, а не рассчитывать на уже существующий автоматический повтор. Старый unknown без сохранённого набора не получает выдуманного доказательства удаления.

В bootstrap больше нет поля `HarnessCapabilities.manager_preference` и его трёх declarations: используется обычный детерминированный список доступных profiles. У `NativeSubagentsPolicy` разные поля `default_allowed` и `can_deny`: меняется default, сохраняется способность Codex/Claude/OpenCode исполнить explicit deny. Простая замена на нынешний `allow_by_default()` неверна, поскольку constructor выставляет `can_deny=false`. Где native deny не поддерживается, его явный запрос сохраняет config refusal.

Порядок сдачи результата уже достаточен: `task_records.rs:1215–1256` наблюдает submission, `check_runs.rs:474–595` атомарно сохраняет frozen OID, CheckRun и park intent, а `READY_CHECK:27–33` допускает работу только после parked/stopped. Park завершает всё owned семейство и дочитывает поток; checks/review читают frozen OID. Эта граница сохраняется. Она не доказывает, что родитель дождался полезного результата каждого native ребёнка: родитель собирает их перед task.done. Отдельный child-completion gate не добавляется.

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

Последняя строка особенно жёсткая: сам текущий dev tooling превышает этот бюджет. P3 объединяет запуск и владение проверками, не закрывая целевой бюджет строк. До каждого среза удалить лишнее поведение и повторный источник, затем переносить оставшееся. Бюджет desktop также требует пересмотра реализации экранов, а не обещания автоматически удалить 60k строк.

В каждом PR показать base/head, объём затронутого механизма и всего продукта, добавлено/удалено/чистую разницу и удалённые callers. Смена языка, перенос в иной crate/repository, форматирование и скрытие за feature flag не дают экономии. Встроенный script остаётся частью объёма родительского файла. Не удалять тесты или требуемые harness/ordinary chat/WinUI ради числа.

## Как агент выполняет пункт

1. Выбрать следующий допустимый пункт [очереди](backlog.md#текущий-порядок-работ) и проверить его зависимости. Сначала исправлять достижимый crash, потерю работы или регрессию. Завершённые этапы 0–12 не открываются заново из-за изменения документа.
2. Зафиксировать свежий SHA; прочитать только нужные контракты, реальных callers и retained state. Для нового среза этапа 12 актуализировать code-map и открыть stage 12 действующим checker. Не вводить stage 13 ради обхода существующего parser.
3. Назвать одного владельца и границу операции. Перенести callers и удалить старый путь в этом же PR. Если пункт содержит независимые изменения, разделить его чекбоксами здесь же в backlog до реализации; не заводить параллельный tracker.
4. Незавершённые старые эффекты читать под исходными ID и digest. Новый writer становится единственным после cutover; migration reader не принимает новую работу и удаляется по названному условию. Совместимость касается upgrade, rollback и retained unknown, а не вечного dual-write.
5. Сначала код, fmt и минимальный Clippy изменённых packages; Windows-specific код требует Windows Clippy. Новые тесты и полный runtime/benchmark прогон отложены до готовности продукта по указанию владельца. Чтение и компиляция не закрывают оставшуюся live qualification этапов 6/9/11.
6. Зафиксировать реальный результат в PR и отметить только выполненный checkbox. Если нужное поведение уже общее, закрыть как no_change с конкретными callers/evidence; не добавлять новую абстракцию. При положительной чистой разнице объяснить обязательный результат и удаляемый долг, не называть это достигнутым сокращением.

P3 заменяет старые dev checkers одним Rust entrypoint. Поддерживаемые команды находятся в [tools/README.md](tools/README.md), а политика changed-package build остаётся явной в [build/README.md](../../build/README.md).

## Доноры и история решений

Подтверждённые по source паттерны и сопоставимые размеры — [donors](../reference/donors.md#source-size-comparison-and-reuse-boundaries). CCCC полезен отделённым session owner, ACPX — общей transport/session реализацией, Waku — native-service sharing по совместимой конфигурации, Paseo — cursor/reconnect, Symphony — компактным scheduler, Delta connector — prefix ACK. Их гарантии и платформы различаются: переносится проверенный механизм, без чужого orchestrator и второго Store.

Сверка релизов Helicon `0.23.8/84646d22` и OpenCodex `2.100.19/202d93b9` от 10.12.2026 уточняет существующие срезы. OpenCodex публикует уже просмотренную dev-ревизию; у Helicon переход на Muse SDK 1.4.28 не меняет MSP host/session facade/view-tail. Прежние численные сравнения сохраняют свои исходные SHA. Source anchors и границы — [donors](../reference/donors.md#helicon-and-updated-opencodex-2026-12-10).

- **P8c: сокращать lifecycle, а не писать третий transport.** У Helicon MSP host + session facade занимают 815 строк, но используют внешний SDK, отдельный server и Store. Наш `plugins/muse/src/native/client.rs:127–129` уже связывает Muse с общим stdio transport; весь plugin — 16 470 Rust-строк, из них host/events — 10 648. Это область разбора общих operation paths, а не обещание удалить все event mappings. Полный SDK loop или Helicon SessionManager рядом с Runtime не нужен. Helicon делит host по account/workspace; у нас `host.rs:1032–1067` передаёт Attempt identity в process environment. Совпадение workspace не разрешает объединять такие процессы. P8c переносит общий код, сохраняя точные native session и scope; отдельный pool не является условием сокращения.
- **P1a/P2/P8b: сохранить уже работающие границы.** OpenCodex #9411 связывает retained ACP continuation с конкретной WebSocket conversation, #9413 ограничивает и упорядочивает compressed Cursor frames. Eliot уже имеет durable operation/session binding и последовательные bounded readers; эти исправления не требуют второго replay owner или decoder queue. В #9442 `--standalone` исправляет запуск клиента, присоединившегося к чужому background OpenCode service, который не увидел injected config. Eliot уже запускает owned `serve`, а lookup использует `--standalone`; этот флаг не добавляется к `serve` по аналогии. Shared service допускается только с совместимой effective config и scope. Конкретное малое удаление P8b: `plugins/opencode/src/host.rs:312–321` повторяет в AgentSession HTTP client и неизменяемый native_scope уже принадлежащего ему OwnedServer; убрать поля/постоянный clone и пользоваться существующими accessors (`native/server.rs:951–956`). Независимый handle event task и retained session receipts сохраняются.
- **P8a1: объединить оставшийся ordinary quota miss.** В `router/catalog.rs:1693–1725` параллельные misses одного verified source доходят до отдельных `plugin_host.quota`; `host/native_queries.rs:888–912` каждому выделяет metadata reader. Четыре interactive reader slots ограничивают число, но не объединяют работу; отдельный launch pool в 32 слота сюда не относится. В существующем `CatalogCache` нужен bounded quota in-flight state по образцу уже общих model reads (`catalog.rs:1456–1513`), с тем же пределом числа tracked источников. Тип `ModelRead` и его stale/backoff policy не переносятся в квоты: сохраняются quota freshness/error policy, некэшируемый Busy и auth/executable fence перед публикацией. Muse allowance остаётся у своего готового account owner. Кодовый результат — один native read на один совпадающий источник, без нового cache framework; выигрыш времени пока не измерен.

Прежний PLAN содержал подготовку уже реализованного этапа 0 и последовательные аудиты. Они доступны в [истории Git на f0814bc8](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/f0814bc883a187571dbe0b8be3f8c030710f7134/docs/swarm/PLAN.md); новая копия архива не создаётся. Сохраняются нормативные решения в implementation: ordinary chat отдельно от Task, один scope-aware Runtime, Project manager не равен retired folder pilot, aggregate planning через Task, bounded unknown/readback и один Git publish pipeline. Исторические доказательства остаются в STATUS с исходными датами и SHA.

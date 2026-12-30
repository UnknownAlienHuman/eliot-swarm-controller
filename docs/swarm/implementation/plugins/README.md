# Контракт плагинов

**Зачем.** Описывает границу Swarm с локальными и удалёнными исполнителями, forge, проверками и уведомлениями. Каждый адаптер переводит общий контракт в API своего продукта; общая модель доставки и её автомат принадлежат [core.md](../core.md) и [automata.md](../automata.md).

**Владеет.** Описание плагина, согласование возможностей, запуск, команды runtime, события, пределы кадров и правила ошибок на границе процесса.

**Вход.** NDJSON по stdio от runtime-host: describe, start, send, cancel, status; события от продукта; конфигурация закреплённого продукта и версии.

**Выход.** Capabilities plus results and events bound to the original ExecutionScope and command op_id. Task receipts carry the frozen revision fence. Ordinary Agent receipts carry the original generation. Store ACK covers the committed source cursor and digest. Delivery reports applied or unknown and errors carry the independent effect outcome.

**Статус проверки.** Целевой общий протокол; подтверждения и кадры берутся из runtime/core контрактов. Приёмка конкретных capability — только на закреплённом плагине и версии; настоящие адаптеры квалифицируются по этапам.

**Граница CLI.** Внешние подкоманды `swarm` описаны в [cli-mcp.md](../cli-mcp.md#расширения-cli). Они не являются harness/runtime-плагинами и не получают CommandScope или доступ к Store из факта запуска. Плагин этого документа продолжает использовать NDJSON, handshake и fencing; расширение CLI вызывает публичный API с обычными правами клиента.

**Сущности и сообщения.**

- PluginDescriptor {name, version, proto_version, kind, operations, capabilities}. kind — local | remote; operations перечисляет методы реестра, которые плагин реализует; capabilities сообщает только проверенные для закреплённой версии возможности. Handshake выбирает совместимую версию до start; несовместимый плагин даёт unsupported_protocol, без нативного эффекта.

Local adapter initialization offers an inclusive minor range (`protocol_range.min` and `protocol_range.max`) for the `eliot-plugin/1` family. The adapter selects the highest shared minor and returns the selection in its manifest. Minor zero uses the legacy `eliot-plugin/1` spelling and higher minors use `eliot-plugin/1.<minor>`. When the offer omits a range, the protocol string names the only offered revision. An incompatible selection or an empty intersection is refused before native work.

The manifest's `version` is the adapter's SemVer package release, including optional prerelease and build identifiers. Wire compatibility comes from the protocol selection. Local Agent and Task starts, discovery, and observation use the intersection of declared capabilities and the host's implemented verbs and source bindings. Unsupported capabilities grant no authority. The host still requires the core verbs, mandatory stream ownership, the expected adapter identity and evidence for capabilities required by the operation. A retained Runtime reports its original selection when reattached.
- CommandScope = {op_id, task_id, rev, gen, attempt_id}. Каждая команда эффекта конкретного Attempt требует этот scope; describe/handshake и read-only doctor используют полномочия соединения до появления Task и не требуют фиктивного Attempt; op_id — стабильный ID intent из Store outbox, а task/rev/gen/attempt_id образуют fencing context. Все ответы, turn refs, delivery receipts и события сохраняют scope, чтобы старые результаты нельзя было применить к другому Attempt.
- start {scope, route, workspace, env_allowlist, deadlines} → {scope, runtime_id, session_id | external_ref}. Локальные интервалы передаются в секундах активного монотонного времени; внешние абсолютные сроки — UTC по [runtime.md](../runtime.md).
- send {scope, envelope} → stored. Envelope и адресат заданы в [core.md](../core.md); результат доставки отдельно сообщает delivery.applied {scope, id, turn_id, receipt} или delivery.unknown {scope, id}.
- cancel {scope, mode: interrupt | stop} → запрос. Interrupt завершается `turn_end(interrupted)` и не утверждает смерти процесса. Для local stop после отмены хода runtime завершает принадлежащую ему группу/Job, ждёт выхода процессов и дочитывает stream, затем выдаёт stopped {scope, processes_exited, stream_drained}. Для remote stop требуется terminal state провайдера. Ответ на cancel и завершение только prompt не освобождают Workspace или account slot сами по себе.
- status {scope} → {scope, alive, session_id | external_ref, last_event_at, command_outcomes}.
- events.put {scope, batch, receipt} → ACK только после COMMIT. Квитанция содержит source, cursor, id, digest и границы пачки в том же Attempt context; повтор уже принятой пачки идемпотентен.

**Инварианты.**

- Сообщения Swarm durable и ephemeral имеют разные гарантии; ephemeral не создают Delivery. «Ровно один раз» не обещается.
- Store фиксирует command intent и делает COMMIT до публикации команды или внешнего эффекта. Без intent эффекта быть не должно. После рестарта с состоянием sending исход — unknown. Автоматический повтор разрешён только когда продукт гарантирует дедупликацию по тому же op_id; иначе сначала требуется чтение состояния или решение супервизора.
- Связь с демоном и событием не наделяет плагин дополнительными полномочиями: авторитетны Store intent, Task/Attempt fencing context и аутентифицированное соединение.
- Swarm владеет задачей, поколением, допуском результата и повтором между маршрутами. Харнесс владеет диалогом, инструментами и компакцией; retry харнесса не дублируется retry Swarm.
- Native-событие и чтение того же native состояния проходят одно преобразование. Подтверждение приёма ввода, завершение хода, результат работы и выход процесса — разные факты. Окончание хода с неизвестной причиной не становится успешным результатом и не подтверждает выход Runtime. Дополнительное optional поле не блокирует известную операцию; новую обязательную семантику нельзя угадать по похожему JSON.
- Версия Eliot plugin wire, версия native protocol и выпуск vendor CLI фиксируются отдельно. Документация свежего выпуска не заменяет прежнюю запускную проверку. В существующем описании адаптера сохраняются проверенные native методы и источник версии; второй реестр capabilities не создаётся. Общая библиотека обслуживает transport, журнал и доставку; vendor extension остаётся в своём адаптере.
- Неподдержанная операция возвращает unsupported именно для неё. Start/resume требуют только используемый ими контракт: отсутствие необязательных usage, MCP status или UI metadata не запрещает обычную сессию. Явно выбранное ограничение и обязательная capability проверяются на своей границе; новая optional capability или release/schema fingerprint сами по себе не являются глобальным запретом. Doctor показывает установленные возможности и причины, не создавая второй обязательный цикл проверок поверх native startup.
- Плагины vendor не зависят друг от друга; плагины зависят только от core и общей библиотеки плагинов.
- ACP transport/session types размещаются в eliot-plugin, vendor-профиль (в том числе Antigravity) использует эту библиотеку. Он не зависит от бинарного ACP-плагина. Выбор общего транспорта не переносит provider policy в core и не создаёт вторую модель Task.

**Пределы.** NDJSON-кадр от плагина — не более 8 МиБ, от демона — не более 1 МиБ. Превышение кадра отклоняется как permanent protocol error. Большие данные передаются ссылкой на файл в рабочем каталоге. Сроки, ограничение очереди, процессный лимит и журнал runtime заданы в [runtime.md](../runtime.md) и [core.md](../core.md); адаптер не повышает их собственным таймаутом.

**Отказы.**

- Невалидный кадр, несовместимая версия схемы, повторный op_id с иным смыслом, устаревший attempt_id или неподдержанный метод: permanent error до побочного эффекта; отказ сохраняет scope для аудита.
- Ошибка, прочитанная из структурного поля API, передаётся общей классификации routing. Текст ошибки остаётся evidence/hint; сам по себе он не ставит Hold.
- Потерянный ответ на команду с возможным внешним эффектом даёт effect = unknown. Плагин не повторяет команду автоматически.
- Потеря события или ACK восстанавливается по source receipt и cursor; непрочитанная durable-доставка остаётся в Store для последующего reconcile.

**Приёмка.**

- Каждый плагин публикует только реально реализованные операции и возможности своей закреплённой версии.
- Интеграция сохраняет sending → applied | unknown, commit-before-ack, пределы кадров и строгую классификацию структурных ошибок.
- Новый адаптер проходит проверку doctor и приёмочный сценарий своего этапа на установленной версии продукта; документация и исходники сами по себе не считаются запускной проверкой.
- Для внешней услуги фиксируются URL источника и дата сверки; гипотезы и непроверенные вызовы явно помечаются.

**Зависит от.** [runtime.md](../runtime.md), [automata.md](../automata.md), [routing.md](../routing.md), [hooks.md](../hooks.md), [security.md](../security.md).

## Навигация

- Первая волна: [ACP](acp.md), [Codex](codex.md), [Claude Code](claude-code.md), [OpenCode](opencode.md).
- Вторая волна: [Muse Code ACP bridge](muse-code.md), [Antigravity CLI](antigravity.md), [облачные исполнители](cloud-agents.md).
- Внешний command/chat путь (не harness): [Muse Gadget SDK и Home Link](muse-gadget.md).
- Соседние контракты: [GitHub forge](github.md), [проверки](checks.md), [уведомления](notify.md), [удалённый MCP](../remote-mcp.md).

**Этапы.** Развёртывание конкретного адаптера описывается в [backlog.md](../../backlog.md); этот файл задаёт только общий контракт.

**Донор:** текущая общая реализация и её вызывающие сверяются по crates/eliot-plugin/src/{peer.rs,native_transport.rs,event_buffer.rs,retry.rs}, crates/eliot-daemon/src/plugin_host/host.rs, plugins/{codex,claude,opencode,antigravity,muse}/src/; только для извлечения общего Peer, буфера ранних событий, lifecycle и адаптерных различий. Stage 6 source anchors at the opening base are `crates/eliot-core/src/agent_start.rs:12`, `crates/eliot-core/src/agent_start.rs:156`, `crates/eliot-store/src/source_batches.rs:582`, `crates/eliot-store/src/source_batches.rs:1475`.

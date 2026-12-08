# Muse Gadget SDK и Home Link

**Зачем.** Зафиксировать границы Home Link/Gadget SDK и рабочий выбор входа Muse Agent в Swarm, отдельно от нативного харнесса Muse Code.

**Владеет.** Оценкой Linux Gadget SDK, SDK-командами Muse и ролью Home Link в доступе к машине. Вход менеджера использует существующий [удалённый MCP](../remote-mcp.md#always-on-вход-менеджера-и-продолжение-задачи); отдельный Gadget-плагин здесь не объявляется реализованным.

**Вход / выход.** SDK либо отправляет текст в чат владельца Muse, либо принимает команды от Muse на Linux-гаджете. Swarm сохраняет владение Task, Runtime, результатом и допуском эффектов.

**Инварианты.** SDK-токен не является Swarm credential. Нативный plugin/runtime contract и реестр Swarm остаются единственными путями запуска Task; неопределённый результат не повторяется с новым id.

**Статус проверки.** SDK source review по [facebookincubator/muse-gadget-sdk `7e79a38c6d8a0444b112fddb7847396bccc06e96`](https://github.com/facebookincubator/muse-gadget-sdk/commit/7e79a38c6d8a0444b112fddb7847396bccc06e96), fetched 2026-12-04. Эксплуатационный отчёт владельца от 2026-12-08 сообщает о работающем stock Home Link/LAN/SSH и отдельных MCP-подключениях. Это не запуск Linux Gadget SDK и не полная квалификация Swarm Task lifecycle; [сводка доказательств](../../STATUS.md#always-on-доступ-2026-12-08).

## Выбранный вход Muse Agent

Для управления задачами использовать **Muse Agent → Swarm MCP → общий METHODS/демон**. Существующие `swarm_search`, `swarm_run` и `swarm_read` покрывают этот вход без локального HTTP facade и без повторной регистрации ПК как Linux-гаджета. Auth и Project scope задаёт Swarm Grant; инструкция менеджеру — в [remote-mcp.md](../remote-mcp.md#always-on-вход-менеджера-и-продолжение-задачи).

Home Link обеспечивает отдельный сетевой путь из Muse VM в LAN. В сообщённом развёртывании он используется для SSH-восстановления ПК; обычный Swarm MCP идёт своим HTTPS-маршрутом. Отказ Link сам по себе не доказывает отказ Swarm/Windows MCP, а отсутствие GUI-сессии не доказывает остановку независимого демона. Прямые операции с ПК выполняются через отдельно настроенный Windows MCP или SSH; наличие этих каналов не превращает Muse Agent в локальный Muse Code harness.

Добавлять Gadget SDK/новый facade имеет смысл только для отдельной потребности, которую этот вход не покрывает. Сначала зафиксировать её; результаты старого SDK source review ниже не являются требованием усложнять уже подключённую систему.

## Продукт и доступ

[Muse Home Link](https://gadgets.muse.ai/home-link) — USB-C устройство на ESP32-C5. Страница продукта говорит, что в нём стоит только официальная прошивка и её нельзя перепрошить. Репозиторий включает ESP32 Device SDK, на котором основана эта прошивка, и отдельный Linux Device SDK. Установка Linux-клиента на машине Swarm — отдельный гаджет, который владелец спаривает с приложением Muse по BLE; нужны совместимая Linux-система с Bluetooth LE, собственный Gadget SDK token и включённый Developer mode. Linux-клиент регистрируется как device_family=gadget; штатный Home Link — как link. Эти пути нельзя называть одним интерфейсом.

Только в открытом tunnel-enabled ESP32 source build описан L3 IPv4-канал между Muse VM (10.42.0.2) и устройством (10.42.0.1/24) поверх Noise-сеанса: обычный туннельный трафик идёт от VM в LAN. Команда `net.forward` открывает порт на LAN-интерфейсе гаджета: трафик от LAN-клиента к `device:port` доставляется в `10.42.0.2:to_port` на Muse VM. Это направление LAN → VM, отдельное от обычного VM → LAN трафика. У него TTL до 3600 секунд, лимиты 8 TCP и 16 UDP forwards; forwards закрываются вместе с туннелем. Нельзя выводить из этого, что те же команды или свойства доступны на штатном Home Link. Это не готовый Swarm API или проверенная точка входа в Swarm.

Исследовательская альтернатива для локального сетевого входа — Muse → HTTP facade в LAN → eliot-client → существующий METHODS. Она не выбрана для действующего MCP-сценария. Если появится отдельная потребность, facade может быть только переводчиком к существующим методам; его достижимость и аутентификация проверяются отдельно. Новая очередь Task или прямой доступ к Store не нужны.

Открытые сообщения сообщества дают два тестовых сценария, не универсальный вывод о продукте: [issue #396](https://github.com/facebookincubator/muse-gadget-sdk/issues/396), открыт 2026-11-12, сообщал о Home Link 1.0.0, который обнаруживал LAN-устройство, но не отправлял одобренные пакеты; [issue #438](https://github.com/facebookincubator/muse-gadget-sdk/issues/438), открыт 2026-11-18, сообщал, что IP-доступ работал на Home Link 1.0.8 + Home Assistant 2026.11.2, но secure vault требовал hostname, а .local и DNS-to-LAN resolution не работали. Эти версии и обстоятельства требуют повторной проверки на текущей конфигурации.

Токены разрешены условиями SDK только для личного некоммерческого использования со своим Muse account; один token может быть связан максимум с 50 устройствами. SDK и токены — неподдерживаемая услуга, не developer platform, могут измениться или быть отозваны без уведомления. Apache-2.0 лицензия исходного кода не даёт права доступа к Muse service. Gadget SDK можно рассматривать только как optional personal pilot в рамках этих условий; коммерческому использованию нужен отдельно разрешённый service route.

## Два направления интеграции

| Направление | Что даёт SDK | Что получает Swarm |
| --- | --- | --- |
| Swarm → Muse | `musegadget send-user-msg --session-id CHAT_ID --wait SECONDS "message"` отправляет запрос в side chat и ждёт текстовый ответ. SDK открывает подписку до отправки, сопоставляет её с acknowledgement и может вернуть частичный текст; CLI возвращает exit code 3 при отсутствии ответа или если Muse ещё отвечал к deadline. У главного чата ответы не называют исходное сообщение, поэтому параллельное сообщение из приложения может быть принято за ответ на этот запрос. Для эксперимента нужен отдельный side-chat id на native request и сохранение исходного Swarm op id. | Текстовый чат, не workspace-agent. SDK не документирует idempotency key для повторной отправки; acknowledgement со статусом unknown нельзя лечить слепым повтором. --wait ограничен 600 секундами и не является durable turn lifecycle. |
| Muse → Swarm | Linux SDK регистрирует команды `commands_v2`; пользователь может добавить JSON drop-in, чей executable получает аргументы JSON по stdin и возвращает JSON в stdout. Команда может вызвать узкий адаптер над публичным API Swarm, например принять Task и вернуть её id. | Возможный вход для создания/чтения Swarm Task; это отдельный command adapter, не запуск Muse как Swarm executor. После принятия Swarm продолжает Task самостоятельно, а status читается у Swarm. |

Для первого направления текущий [Muse Code adapter](muse-code.md) уже описывает другое: локальный MSP harness с session/turn lifecycle и workspace. Gadget send-user-msg не открывает такой процесс, не назначает ему Workspace и не превращает ответ чата в проверенный Candidate. Не подменять им MSP-путь, если нужен работающий агент в проекте.

## Узкая команда Swarm

Для существующего MCP-входа вызывать `task.create` непосредственно через `swarm_run`, связывая цель с разрешённым Project. `TaskCreateRequest.id` — caller-retained ULID и одновременно id новой Task; отдельная сущность `swarm.task.submit` не нужна. Статус и исход читаются через `task.get`; ответ create означает приём Task, не завершение работы. Если позднее выбран SDK command adapter, он переводит в тот же вызов без второго lifecycle. В стандартном Linux SDK system.run возвращает ok=true вместе с exit_code в payload, поэтому top-level ok не означает успешный процесс или готовую Task.

По [сверке текущего METHODS](../../STATUS.md#always-on-доступ-2026-12-08) `task.create/get/list`, `task.edit/cancel/stop/resume/steer/interrupt`, `task.manager.start`, чтение Gate/turn control и `task.gate.decide` допускают RemoteManager в пределах Grant. Gate решения ограничены review/analysis/dependency; остальные Owner-only операции остаются закрыты. Это исправляет устаревший список по base d6432613. Полный [набор менеджера](../remote-mcp.md#набор-менеджера) принадлежит remote-mcp.md; SDK сам не создаёт Swarm identity/Grant и не разрешает произвольный Project, route, workspace или shell-команду.

Стандартный Linux Device SDK дополнительно рекламирует system.run, file.read и file.write. Все команды работают с правами настроенного run_as аккаунта; если ему доступен sudo, тот же доступ есть и у Muse. Drop-in executable не использует shell сам по себе, но он не отключает встроенный system.run. В source SDK Service.describe() строит каталог через executor.specs(), а Service.run_command() передаёт команды Executor; обе точки требуется явно переопределить в собственном Service, если интеграция должна рекламировать и исполнять только узкие Swarm verbs. При этом OS account остаётся границей полномочий, а не sandbox. Для root-run службы SDK проверяет, что каталог и JSON definitions принадлежат root и не writable by group/world; это защищает настройки регистрации, но не изолирует executable от доступов run_as.

Команда не должна ждать завершения Task: SDK допускает четыре одновременных invoke, включая уже начатые команды со старой сессии. После разрыва связи выполняющиеся команды продолжаются и держат слот; очередь прежней сессии отменяется, их результаты после reconnect не переотправляются, автоматического повтора нет. Внешний эффект Swarm поэтому принимает Store по стабильному id, а неизвестный ответ сначала сверяется через тот же id и `task.get`.

## Проверенные пределы и источники

- [Linux README, install/pair и разрыв соединения](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/linux/README.md#L17-L134): поддержанные ОС, SDK token, Developer mode, BLE pairing, предупреждение об отсутствии manufacturer verification, 4 concurrent commands и lifecycle disconnect.
- [Linux README, `send-user-msg`](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/linux/README.md#L407-L431): wait, main-chat ambiguity, side chat и вложения до 2 MiB.
- [Linux README, custom commands](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/linux/README.md#L503-L545): JSON contract, абсолютный executable без shell, configured-account permissions, timeout до 600 s, общий `link.register` budget 256 KiB.
- [Linux command dispatch](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/linux/src/musegadget/executor.py#L48-L180), [custom command validation](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/linux/src/musegadget/commands.py#L15-L70): 96 KiB output per stream, fixed built-ins, JSON parameter types and reserved command prefixes.
- [Service hooks and send-and-wait](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/linux/src/musegadget/service.py#L88-L108) and [`send_and_wait`](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/linux/src/musegadget/service.py#L519-L560): per-chat serialization, subscribe-before-send, acknowledgement and unknown-send response.
- [Gadget/Home Link family distinction](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/protocols/DEVICE.md#L29-L61); [Home Link network forwarding and bounds](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/esp32/docs/home-link-network.md#L92-L163).
- [SDK's outbound Noise session and chat endpoint](https://github.com/facebookincubator/muse-gadget-sdk/blob/7e79a38c6d8a0444b112fddb7847396bccc06e96/linux/AGENTS.md#L200-L230): paired device connects to its Muse VM; local message sending uses the running gadget service.
- [Swarm method registry at base](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/d64326130aebc3ff1508689036b16824c283eac4/crates/eliot-core/src/api/discovery.rs#L411-L452), [remote Grant check in task.create](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/d64326130aebc3ff1508689036b16824c283eac4/crates/eliot-daemon/src/router/task_records.rs#L50-L96), and [TaskCreateRequest.id](https://github.com/UnknownAlienHuman/eliot-swarm-controller/blob/d64326130aebc3ff1508689036b16824c283eac4/crates/eliot-core/src/api/task.rs#L158-L164).
- [Gadget SDK Token Terms](https://gadgets.muse.ai/sdk-terms) and [Home Link product page](https://gadgets.muse.ai/home-link) were read 2026-12-04.

## Критерии будущей квалификации

Необязательный SDK/LAN facade остаётся отдельным пунктом этапа 12 и не блокирует существующий MCP-вход. Выбирать его только после выявления отдельной потребности. Для Home Link facade проверить достижимость и app-level auth; для Linux client — callable-поверхность custom Service и права OS account. Сохранить `eliot-client`/METHODS, заранее выбранный Project, текущий Grant, исходный Task ULID и readback после потери ответа. Лимиты узкого admission/readback адаптера задаются явно и не подменяют полный manager Grant существующего MCP. Условия SDK token проверяются только при выборе SDK; они не являются основанием объявить неподдержанным независимый MCP-коннектор.

**Зависит от.** [Общий контракт плагинов](README.md), [Muse Code](muse-code.md), [CLI и METHODS](../cli-mcp.md), [удалённый MCP](../remote-mcp.md), [security](../security.md).

## Изменение основания 2026-12-08

Вердикт 2026-12-04 относился к отсутствовавшему тогда устройству и неспаренному Linux Gadget client. По новому отчёту владельца stock Home Link уже установлен, LAN/SSH работают; прежнее «нет устройства» больше не является блокером. Отдельные Linux Gadget client и LAN facade не квалифицированы и не требуются выбранному Swarm MCP-маршруту. Доказательства по ПК и discovery не повышают статус полного manager lifecycle: создание, продолжение, результат и восстановление Task проверяются именно через подключённый Swarm-клиент.

**Донор:** реестр remote methods — `crates/eliot-core/src/api/discovery.rs`; действующая HTTP-поверхность — `crates/eliot/src/mcp.rs`. Версия сверки и пределы наблюдений — в STATUS.

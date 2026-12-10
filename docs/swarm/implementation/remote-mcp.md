# Удалённый MCP-доступ к Swarm

**Зачем.** Разрешает внешнему MCP-клиенту выполнять ограниченный набор методов Swarm через Cloudflare Access и исходящий cloudflared tunnel. Это обратный путь от cloud agent: здесь внешний клиент вызывает Swarm, а не отправляет задачу в облако.

**Владеет.** Проверкой Access JWT на origin; привязкой MCP-сессии к внешней идентичности; Grant-ом владельца; фильтрацией реестра METHODS; аудитом удалённых мутаций.

**Вход.** Streamable HTTP MCP request через Access; каждый запрос содержит Cf-Access-Jwt-Assertion.

**Выход.** Вызов разрешённого метода от principal remote_manager; Event для каждой принятой удалённой мутации; стандартный MCP result/error.

**Статус проверки.** Origin и Grant подключены к супервизору и общему реестру. Обезличенный эксплуатационный отчёт владельца от 2026-12-08 подтверждает отдельные подключения Muse и ChatGPT к Windows MCP и discovery Swarm MCP. Это наблюдение конкретного развёртывания, а не квалификация всех методов, клиентов и сценариев восстановления; границы доказательств — в [STATUS](../STATUS.md#always-on-доступ-2026-12-08).

Remote MCP выключен в локальном профиле одной машины. Это необязательный удалённый вход, независимый от security_mode локального проекта: его включение требует конкретной конфигурации Access, tunnel и Grant. Он не нужен для локальных Task, проверок или публикации.

## Always ON: вход менеджера и продолжение задачи

Для Muse Agent и ChatGPT Dot выбран существующий путь: внешний MCP-клиент → Access → origin Swarm → `eliot-client` → METHODS → демон/Store. Новый Gadget-плагин, HTTP facade, копия очереди или обязательный Home Link на этом пути не нужны. Доступ каждого клиента подтверждается его собственным разрешённым вызовом Swarm; Windows MCP другого клиента его не доказывает. Демон принимает универсальную Task, выбирает разрешённый route, организует Workspace и ведёт исполнение через плагины; внешний менеджер не собирает команды конкретного харнесса.

| Канал | Назначение | Что его доступность доказывает |
| --- | --- | --- |
| Swarm MCP | Постановка, чтение и разрешённое управление Task/Agents | Только успешно вызванный метод под текущим Grant |
| Windows MCP | Отдельные операции с консолью, файлами и GUI | Доступ к указанному инструменту ПК; не регистрацию менеджера в Swarm |
| Home Link → LAN → SSH | Отдельный ремонтный доступ из Muse VM | Работу этого сетевого/SSH-пути; не работу Swarm MCP |
| Native Muse Code | Исполнение через локальный плагин Swarm | Квалифицированные capability харнесса; это не Muse Agent/Home Link |

Always ON означает предполагаемую доступность внешнего менеджера, а не непрерывное исполнение модели. Принятая Task хранится в Store и живёт независимо от чата. Исчезновение клиента не отменяет Task; её исполнение по-прежнему зависит от демона, маршрута, квоты и нужных допусков. MCP не обещает разбудить спящий облачный агент: пока конкретный клиент не доказал push/wake, при его следующем запуске менеджер читает сохранённые Task id и состояние. Фоновые триггеры Swarm остаются механизмом демона.

### Подключение без привязки к устройству

1. Владелец задаёт endpoint и существующий зарегистрированный Project в приватной карточке подключения, а в локальном `[[cloud_mcp.grants]]` — текущие identity, методы, Projects и срок. Агент получает логический `project_id`, а не путь к checkout или credentials. Формат и обновление Grant — в [config.md](config.md).
2. Клиент проходит собственный штатный OAuth-flow. Сохраняет состояние своей авторизации штатными средствами, не переносит cookies/token из другого клиента. Access OAuth grant и **Swarm Grant** — разные сущности: первый позволяет получить токен подключения, второй допускает методы/проекты в Swarm.
3. Обнаруживает инструменты по поддерживаемой версии MCP. Для клиента, согласующего `2025-06-18`, это `initialize` → `notifications/initialized` → `tools/list`. В [протоколе 2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning) клиент может узнать версии/capabilities через `server/discover`, передаёт версию и capabilities с запросами и не выполняет `initialize`/session lifecycle. Транспортное поведение реализации — в [API](../../spec/api.md#mcp-streamablehttp-server).
4. Читает методы текущего Grant через `swarm_search` или `api.methods`, затем схемы нужных методов. `swarm_search` ограничен десятью результатами: для полного каталога листать `api.methods` по `next`/`after`. Каталог одного клиента или старый отчёт не описывают права другого подключения.
5. Проверяет без мутации разрешённый `api.methods` и при необходимости `task.list` своего Project. `daemon.status` — Owner-only и для этого не подходит. Только последующее создание и чтение конкретной Task подтверждают её приём; статус `done` и результат подтверждают завершение.

Текущий код предоставляет `swarm_search`, `swarm_run` и `swarm_read`; набор, увиденный клиентом, зависит также от установленной версии и обновления каталога инструментов. Если клиент показывает прежние два инструмента, сначала сверить версию сервера и обновить discovery. Разрешённое чтение может идти через `swarm_run`, если этот инструмент доступен клиенту; само наличие `swarm_read` не разрешает мутации.

Примеры аргументов `swarm_read`; при доступном `swarm_run` те же read-методы имеют тот же Grant и scope:

```json
{"command":"api.methods","args":{"limit":20,"full":true}}
```

```json
{"command":"api.help","args":{"method":"task.create","full":true}}
```

```json
{"command":"task.get","args":{"task_id":"<retained Task ULID>","section":"detail"}}
```

Для постановки используется `swarm_run` с `command="task.create"` и `args={"id": "<new retained ULID>", "definition": {...}}`. `definition` берётся из возвращённой схемы: зарегистрированный `project_id`, исходный запрос, цель, критерии с уникальными `id: текст`, scope и kind. Агент сохраняет ULID и точные аргументы **до** отправки; JSON-RPC request id и MCP session id его не заменяют. Не копировать демонстрационный ULID из документа и не создавать новый id после таймаута.

### Работа, разрыв связи и полномочия

- Два независимых разговора могут обращаться от одного человека. В текущей реализации Grant привязан к `issuer + subject`, а не к `clientInfo`, названию Dot или OAuth client id. Два клиента с одной Access identity получают один набор прав; это не два изолированных менеджера. Проектный менеджер/assignment — отдельное состояние Swarm; вход по OAuth сам его не назначает.
- Для простого приёма достаточно discovery и `task.create/get/list`. Для управления нужны выбранные методы [набора менеджера](#набор-менеджера); каждый метод добавляется в Grant явно. `task.get(section=detail)` показывает ожидания и историю Attempt, поэтому менеджер может объяснить остановку без `daemon.status`.
- После неизвестного результата сначала читать Task по сохранённому id. Для восстановления квитанции допускается точный повтор исходного метода с тем же id/аргументами и действующим Grant, согласно общему контракту. Нельзя автоматически повторять внешний эффект или создавать вторую Task. `not_allowed`, ошибка сервера и потеря авторизации не доказывают, что первой Task нет.
- После reconnect перечитать методы/схемы и Task rev. Команды edit/stop/resume/gate посылать с требуемыми схемой предикатами актуальности; `stale_revision` требует нового чтения. Закрывшийся чат и новый MCP-сеанс не обнуляют уже принятые id.
- `401` может быть OAuth challenge или отказом origin; слой определяется по заголовкам и контексту ответа. Сам код не подтверждает готовность origin. `403` при проверенной identity может означать отсутствие действующего Swarm Grant. `not_allowed` в tool-result означает отказ метода/scope; не лечить его повторным OAuth, перезапуском демона или исполнением той же запрещённой операции через Windows shell.
- Прямой Windows MCP/SSH — отдельно предоставленная владельцем возможность работы с машиной. Она не наследует ограничений remote Grant; если нужен строгий предел полномочий менеджера, выдача общего shell должна оцениваться отдельно. Внешний менеджер не использует этот канал как автоматический обход отказа Swarm.

## OpenPhoneUse: работа на телефоне и управление с телефона

[OpenPhoneUse](https://github.com/joungminsung/OpenPhoneUse) — внешний Android-клиент и самостоятельный агент для телефона. Проверена ревизия [v0.0.10 / `550d6d8`](https://github.com/joungminsung/OpenPhoneUse/tree/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d), релиз 2026-12-02; дата чтения исходников — 2026-12-10. Практический опыт владельца положительный; точные границы свидетельства — в [STATUS](../STATUS.md#openphoneuse-2026-12-10).

| Роль телефона | Полезная работа | Как связана со Swarm |
| --- | --- | --- |
| Самостоятельное рабочее место | Смотреть экран и дерево Accessibility, нажимать, вводить текст, прокручивать, переключать приложения, работать с доступными приложению файлами | Локальный цикл OpenPhoneUse работает на Android 11+ без управляющего ПК, ADB и root. Swarm для этого не требуется. Доступ к файлам ограничен разрешениями Android; наличие локального цикла не означает локальную модель или бесплатный inference. |
| Пульт владельца/менеджера | С телефона поставить задачу, прочитать ход работы и результат, передать уточнение разрешённым методом | Кандидат на существующий путь «внешний MCP-клиент → Access → origin → Grant → METHODS». Исполнители и Store остаются на хосте Swarm. Совместимость конкретного подключения ещё не проверена. |
| Среда проверки мобильного результата | Открыть сайт, форму, изображение или видео в реальном мобильном приложении; исследовать экранный путь, обрезку, читаемость, интерфейс поверх контента и доступность действия | Наблюдения становятся результатом обычной исследовательской/проверочной Task. Обратное управление телефоном из Swarm и автоматическая доставка результата в Task требуют своей интеграции; установленное приложение само их не предоставляет. |

Основания возможностей: upstream [README](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/README.md), [архитектура](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/docs/ARCHITECTURE.md), [`AccessibilityDeviceController`](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/app/src/main/java/com/phoneuse/service/AccessibilityDeviceController.kt) и [`FileModule`](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/app/src/main/java/com/phoneuse/agent/FileModule.kt). Приложение распространяется по [MIT](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/LICENSE); условия выбранного провайдера модели учитываются отдельно.

**Направление интеграции.** [`McpClient`](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/app/src/main/java/com/phoneuse/mcp/McpClient.kt) вызывает удалённые `initialize`, `tools/list`, `tools/call` по Streamable HTTP `2025-06-18`, читая JSON или SSE. [`McpOAuth`](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/app/src/main/java/com/phoneuse/mcp/McpOAuth.kt) реализует discovery, dynamic client registration и PKCE; клиент также допускает настроенный Bearer token. Нужна проверка штатной авторизации именно с текущим Access endpoint и Swarm Grant: поддержка MCP/OAuth вообще её не доказывает. Используется описанный выше путь discovery → разрешённое чтение → приём и чтение Task по сохранённому id. Закрытие приложения не отменяет уже принятую Task.

[`McpServer.kt`](https://github.com/joungminsung/OpenPhoneUse/blob/550d6d8015b2e3c15abe2e6e6a951a8c21c7057d/app/src/main/java/com/phoneuse/mcp/McpServer.kt) хранит настройки подключаемого сервера; это не сервер управления Android. Нового harness-плагина, общей очереди или Android-порта Eliot эта запись не вводит. Если позже нужен путь «Swarm → действия на телефоне», сначала определить и проверить отдельный вход исполнения и получение результата, не выдавая клиентский MCP за такой вход.

**Проверка результата там, где им пользуются.** Например, после создания мобильной страницы агент открывает её на телефоне, проходит форму с экранной клавиатурой, проверяет видимость CTA и возвращает конкретный дефект; после исправления повторяет тот же путь на новой версии. Для reels/stories полезны реальное кадрирование, интерфейс приложения поверх ролика, субтитры и просмотр без звука. В наблюдении достаточно ссылки/версии материала, приложения и состояния экрана, снимка или нужной последовательности кадров и ожидаемого/полученного результата. Это приёмка релевантных мобильных задач, а не обязательная стадия каждой разработки. Один скриншот не проверяет динамику видео, звук или конверсию.

В этой ревизии `McpClient.resultText` заменяет внешние MCP-блоки image/audio на `[image]`/`[audio]` и ограничивает текст результата 20 000 символами. Поэтому получение скриншота ПК через MCP не означает, что модель увидела его пиксели. Для визуальной проверки материал открывается на самом телефоне по доступной ссылке или как файл; локальный screenshot/Accessibility-путь OpenPhoneUse рассматривается отдельно от текстового MCP-ответа. Состояние Task и её результат читает прежний владелец — Store; сообщение мобильного агента «готово» само по себе не подтверждает приёмку.

## Сущности и схема

- RemoteIdentity = {issuer, subject} для human identity. `subject` обязан быть непустой строкой; ключ строится из точной пары JWT iss + sub, email — только отображаемый атрибут. Сервер не принимает principal identity из body запроса.
- Cloudflare Access указывает пустой `sub`, когда запрос аутентифицирован service token. Такой запрос не представляет человека и получает `unsupported_principal`; пустой `sub` не используется как RemoteIdentity и не превращается в выдуманный subject. См. [Access application token claims](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/authorization-cookie/application-token/).
- Grant = {principal: RemoteIdentity, projects: [ProjectId], methods: [MethodId], rev: u64, expires_utc: timestamp}. Владелец задаёт Grant в конфигурации секции [[cloud_mcp.grants]] по [config.md](config.md). Изменение или отзыв увеличивает rev.
- MCP session binding = {session_id, identity: RemoteIdentity} для stateful клиента. После первого валидированного запроса такая сессия навсегда привязывается к этой паре. У stateless клиента session id нет; identity проверяется на каждом запросе.
- В реестре каждый метод имеет principals и отдельный флаг remote. Для вызова нужны оба условия: principals содержит закрытое значение remote_manager, remote = true, а текущий Grant разрешает MethodId и ProjectId. remote — свойство транспорта/доступа, не новый Principal variant.
- При удалённой мутации Event хранит request id, principal type = remote_manager, SHA-256 от пары issuer и subject, method, ProjectId и outcome. SHA-256 позволяет сопоставлять события одной identity без записи значений Access. JWT, access token и аргументы вызова в Event не сохраняются.

## Набор менеджера

Owner decision of 2026-12-04: ChatGPT Dot and the muse.ai Muse Agent are general project managers over Swarm. They lead Projects through Tasks and Agents (give, check, review, control) and also act as auditors. Their Swarm MCP calls act with delegated Owner authority, narrowed per call by the Grant's methods and Projects. Separately configured Windows/SSH access does not change that MCP principal or automatically register either client as an Agent or assigned project manager.

The registry marks these methods `remote = true` with principal `RemoteManager`. The Grant still lists the methods it allows:

- discovery: `api.methods`, `api.help`;
- Task reads: `task.list`, `task.get` (`section=detail` returns usage, Attempt history, Gate, wait and decisions), `task.gate.get`, `task.turn_control.get`;
- Project and Agent reads: `project.overview`, `agent.list` with `project`, `agent.get`, `agent.result`, `usage.summary` by `agent`, `root` or `project`, `mail.inbox` with `agent`;
- Task actions: `task.create`, `task.edit`, `task.cancel`, `task.stop`, `task.resume`, `task.steer`, `task.interrupt`, `task.manager.start`, `task.gate.decide`;
- messages: `mail.send` to Agents of granted Projects.

Project scope. Before the handler, the daemon resolves registered Projects, Tasks and named Agents from the Store. For `mail.send`, the handler validates the request fields and the Store rejects unsupported modes before opening the mutation transaction. Inside that transaction, the Store rechecks the Grant before resolving any recipients. A remote method without a scope rule is refused. Task reads recheck the Grant and Project scope against the Store snapshot serving the read. `task.list` selects only Tasks in registered Projects allowed by the current Grant, before applying the page limit. `project.overview` counts only the requested Project for remote callers. Missing and out-of-scope resources, unavailable methods, and expired, revoked or changed Grants return `not_allowed` with the message `remote access is not allowed`. The daemon logs the reason and omits it from the response. A malformed `task.create` or `task.edit` request gets its field error before the scope check. A waiting `mail.inbox` rechecks identity expiry, the current Grant, its method and the Agent's Project after each wake, before it reads new mail.

Admission. The Store runs one synchronous remote mutation as the delegated Owner, fenced by the verified identity and the authorized Grant revision. The admitting transaction rechecks Grant revision, expiry, method and every touched Project. A dependency Gate decision checks the persisted edit, including the Projects of its dependencies. The transaction refuses a pending project transfer and a definition that disables required review. It commits the `remote.mutation` Event with the outcome. Task admissions, `task.cancel`, `task.manager.start` and `mail.send` apply this fence. Fenced mutations stay outside the Owner control journal. Receipts keep the delegated Owner principal, so the previous release reads them after a rollback as it reads its own. The `remote.mutation` Event holds the caller's identity digest, and retention keeps it. The manager can read an authorized receipt back under that identity; a different manager gets `not_allowed`, and the local Owner reusing the id gets `id_conflict`. After rollback to a release that prunes `remote.mutation` and a subsequent roll-forward, the manager gets `not_allowed` for a receipt whose provenance was pruned. The Owner's exact retry returns the saved outcome without another effect. The same caller can recover a reply by repeating the same id and arguments under a current Grant for the method and scope. A Gate decision's scope includes the dependencies its Dependency Gate proposed, also on readback. If retention removed the replied-to delivery, readback of a reply checks its recipients. Readback returns the saved outcome without creating another Event; a pending project transfer refuses new effects, not readback.

Limits inside the set:

- `task.gate.decide` decides review, analysis and dependency Gates. Claim binds an Owner route; merge publishes to main; cleanup deletes a Workspace. Those Gates stay with the Owner.
- `task.manager.start` records `RemoteGrant` authority, so a workflow with claim Gate `owner` still waits for the Owner.
- `task.verdict` stays with the assigned reviewer or analyst Attempt; a manager's review verdict is its Gate decision.
- Mail from a remote manager is delivered as Owner mail.

Owner-only, never remote:

- settings, `config.*`, `routes.*`, `workflow.*`, `triggers.*` and profiles;
- credentials, `auth.*` and `inference.client.*`;
- `daemon.*`, maintenance and update control;
- `owner.inbox` and `owner.decide`;
- merge and cleanup Gates, `cleanup.*`, `agent.delete` and `agent.archive`;
- `project.transfer` and `project.assignment.*`;
- `provider.clear_hold`;
- `task.adopt`, which reads local native sessions, and `task.infra_fixed`, which confirms a local infrastructure repair.

## Методы и поток запроса

1. Клиент проходит Cloudflare Access. Наш MCP origin независимо проверяет подпись JWT по официальному JWKS команды, `aud` включает AUD приложения, `iss` совпадает с доменом команды, `exp` не истёк, `nbf` наступил, а `sub` непустой. Access документирует `aud`, `iss`, `exp`, `nbf` и `kid`; ключи публикуются на `https://<team>.cloudflareaccess.com/cdn-cgi/access/certs`. См. [валидацию JWT](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/authorization-cookie/validating-json/).
2. JWKS кэшируется с ограниченным положительным TTL; время жизни учитывает HTTP cache metadata и настроенный максимальный срок. Запросы refresh объединяются; неизвестный `kid` вызывает не больше одного refresh за настроенный интервал на issuer, после чего неизвестный ключ отклоняется. Ошибка получения ключа без действующего кэшированного ключа даёт 503. Невалидный токен, не тот `aud`/`iss`, пустой `sub`, истёкший или ещё не действующий токен дают 401/unsupported principal.
3. Origin проверяет привязку существующей stateful сессии и читает текущий Grant до передачи запроса в MCP; stateless запрос проходит ту же проверку identity/Grant без сессионной привязки. Другой `sub` или `iss` в существующей MCP-сессии даёт HTTP 401. Проверенная Access identity без действующего Grant получает HTTP 403 с теми же `not_allowed` и `remote access is not allowed`. Это также относится к истёкшему Grant и Grant без методов.
4. Daemon проверяет реестр, principal, флаг `remote`, текущий Grant и область Project до вызова метода. При действующем Grant запрос за пределами области метода или проекта получает структурированную ошибку MCP tool с `code = not_allowed`. Project для Task определяется по Store. Явный `project_id` вне Grant отклоняется, а `task.list` без фильтра возвращает только Tasks разрешённых проектов. Отказ не создаёт изменений в Store.
5. Клиент передаёт id мутации до эффекта. Store фиксирует результат и Event в одной транзакции. Повтор от той же identity с тем же id и аргументами возвращает сохранённый результат после проверки действующего Grant. Изменённые аргументы для собственной операции того же метода дают `id_conflict`.

## Инструмент только чтения

Клиент с read-only доступом к custom MCP не может вызывать `swarm_run`: его дескриптор помечен `readOnlyHint=false`, а ограниченный Grant дескриптор не меняет. Справка OpenAI описывает ограничение read/fetch для custom MCP в Pro и полный MCP для Business/Enterprise/Edu ([Connecting custom MCP servers in ChatGPT](https://help.openai.com/en/articles/12584461-connecting-custom-mcp-servers-in-chatgpt), сверено 2026-12-08). Применимость проверяется на конкретном подключении и его [разрешениях инструментов](https://help.openai.com/en/articles/20001495-managing-app-permissions-in-chatgpt): наличие Windows MCP в другом разговоре, успешное чтение или название тарифа сами по себе не доказывают доступность мутации `swarm_run`. Не обещать такой доступ и не объявлять наблюдаемое подключение неработающим только по общей таблице тарифов.

`swarm_run` marks `destructiveHint=true`, `idempotentHint=false` and `openWorldHint=true`. It can stop Tasks and start work that contacts a provider. For remote mutations, callers supply an id they can reuse if they lose the reply.

Для таких клиентов origin отдаёт `swarm_read(command, args)` с `readOnlyHint=true, destructiveHint=false, openWorldHint=false` в списке инструментов. Инструмент принимает только методы чтения по реестру — записи METHODS с `mutates=false`, включая `task.list`, `task.get`, `api.methods`, `api.help`. Мутация или неизвестный метод отклоняется структурированным `not_allowed` до диспетчеризации, без эффекта в Store. Разрешённое чтение идёт через тот же вызов диспетчера, что и `swarm_run`: действующий Grant для метода/проекта, проверка principal и аудит применяются одинаково; отказ вне Grant или вне проекта — тот же `not_allowed` от демона (шаг 4 выше).

## Инварианты

- Origin слушает только 127.0.0.1; наружу доступен только через исходящий tunnel. Нет HTTP MCP моста без JWT-проверки.
- Swarm пишет ingress для локально управляемого туннеля. Правило направляет защищённый Access hostname на origin и возвращает 404 для остальных hostname. Супервизор включает нормализацию при запуске cloudflared.
- Access не заменяет проверку на origin. JWT, подпись, issuer, audience и временные claims проверяются для каждого запроса.
- Принципал remote_manager — пользователь с непустым `sub`. Service-token запросы явно не поддерживаются этим human Grant-контрактом.
- Удалённые методы выключены по умолчанию. Remote callers reach only the [manager set](#набор-менеджера); Owner-only methods are never remote.
- Изменение Grant действует на следующий вызов уже открытой session; сервер не кэширует права дольше rev, которую он прочитал.
- Привязка identity не зависит от email и не меняется при обновлении отображаемого профиля.
- Удалённая мутация проходит общую идемпотентность command id и commit-before-ack в [core.md](core.md).

## Пределы и отказы

- Qualify the current supported stable cloudflared release and record its exact version in the ingress evidence. Explicitly enable tunnel ingress URL normalization on every replica. Recheck the setting against the current vendor documentation before qualification.
- TTL JWKS ограничивается сверху конфигурацией. Событие неизвестного `kid` не запускает сетевой запрос на каждый входящий request: один refresh выполняется совместно, остальные запросы ждут его или получают отказ; частота refresh на issuer ограничена конфигурацией. Конечные стартовые значения заданы в config.md; владелец может их переопределить, не отключая ограниченность.
- Размер MCP HTTP body, лимиты числа проектов/методов в Grant и частота запросов задаются конфигурацией сервера/Access; открытый безлимитный body или неограниченное число активных сессий не допускаются.
- HTTP 503 возвращается, когда JWKS недоступен и нет проверяемого кэшированного ключа или origin не может прочитать Grant. Невалидный JWT и смена identity в сессии дают HTTP 401. Отсутствие действующего Grant на входе даёт HTTP 403. После передачи в MCP отказ по registry, методу или Project возвращается как `not_allowed` в результате инструмента.
- Ошибка handler после возможного commit возвращается как стандартный idempotent/unknown result; повтор с тем же request id не исполняет мутацию второй раз.
- Отказ Access, потеря tunnel или ошибка upstream не приводит к доступу без авторизации.

## Внешние факты и неопределённость

- Проверка JWT и `kid` использует официальный Access certs endpoint и проверяет issuer/audience/сроки по документу Cloudflare [Validate JWTs](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/authorization-cookie/validating-json/). Токен service token имеет пустой `sub`; поэтому такой токен не может быть ключом human RemoteIdentity ([Application token](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/authorization-cookie/application-token/)). Эти сведения сверены 2026-12-01; поведение приложения не запускалось.
- Tunnel URL normalization applies to ingress matching. The origin still receives the original path and independently verifies the identity on every accepted request. [Cloudflare Tunnel changelog](https://developers.cloudflare.com/changelog/post/2026-11-12-cloudflared-matrix-path-parameters/)
- Совместимость наблюдавшихся подключений описана в [STATUS](../STATUS.md#always-on-доступ-2026-12-08). Полный manager lifecycle, отзыв Grant, потерянный ответ и автоматическое пробуждение облачного клиента не следуют из discovery или доступа к ПК и требуют своей квалификации.

## Приёмка

- На машине владельца подтверждены loopback bind, Access JWT verification, JWKS refresh, Grant revocation, session identity binding и отсутствие доступа к методам без remote=true.
- Настоящие клиенты проходят login, вызов разрешённого метода и отказ запрещённого метода; claude.ai и Muse допускаются в список только после отдельного запуска.
- В той же сессии с действующим Grant проверьте `not_allowed` для метода вне Grant и для `task.create` в другом зарегистрированном Project. По исходному ID проверьте отсутствие новой Task, квитанции о мутации и Event. После отзыва Grant следующий запрос с действующей Access identity получает HTTP 403. Проверьте отсутствие изменений в Store и для этого запроса.
- В той же сессии список инструментов показывает `swarm_read` с `readOnlyHint=true, destructiveHint=false, openWorldHint=false`; `task.list` и `task.get` через него возвращают только разрешённые Grant проекты, а `task.create` и метод вне Grant дают `not_allowed` без данных и без эффекта в Store.
- Verify that alternate path forms, including encoded separators, dot segments and semicolon parameters, pass the same Access and origin checks as the protected endpoint or are rejected. Use the qualified cloudflared release with ingress normalization explicitly enabled.
- Повтор после потерянного ответа возвращает сохранённый результат; в Store нет второго Event/побочного эффекта.
- With a manager Grant: create a Task, steer, interrupt, stop and resume, edit, decide a review Gate, cancel, mail an Agent, and read detail and usage. An Owner-only method and a Task outside the granted Project get `not_allowed`. A lost `task.create` reply is read back by its id, and revoking the Grant applies on the next call.
- Конечные defaults и owner overrides body, request-rate, Grant/session limits из config.md отклоняют превышение до метода; новый пользователь не обязан выдумывать эти значения для первого запуска.

**Зависит от.** [plugins/README.md](plugins/README.md), [cli-mcp.md](cli-mcp.md), [core.md](core.md), [security.md](security.md), [plugins/cloud-agents.md](plugins/cloud-agents.md).

**Этап.** [Этап 11: облако и удалённый MCP](../backlog.md#этап-11-облако-и-удалённый-mcp).

**Донор:** супервизор в `crates/eliot-daemon/src/cloud_mcp.rs`, проверка JWT в `crates/eliot/src/mcp/origin_auth.rs` и конфигурация в `crates/eliot-daemon/src/config.rs`; manager set flags in `crates/eliot-core/src/api/discovery.rs`, scope check `authorize_remote_scope` in `crates/eliot-daemon/src/router/auth.rs`, admission fence `Store::as_remote_manager` in `crates/eliot-store/src/tasks.rs`.

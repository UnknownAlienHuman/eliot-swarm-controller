# Удалённый MCP-доступ к Swarm

**Зачем.** Разрешает внешнему MCP-клиенту выполнять ограниченный набор методов Swarm через Cloudflare Access и исходящий cloudflared tunnel. Это обратный путь от cloud agent: здесь внешний клиент вызывает Swarm, а не отправляет задачу в облако.

**Владеет.** Проверкой Access JWT на origin; привязкой MCP-сессии к внешней идентичности; Grant-ом владельца; фильтрацией реестра METHODS; аудитом удалённых мутаций.

**Вход.** Streamable HTTP MCP request через Access; каждый запрос содержит Cf-Access-Jwt-Assertion.

**Выход.** Вызов разрешённого метода от principal remote_manager; Event для каждой принятой удалённой мутации; стандартный MCP result/error.

**Статус проверки.** Origin и Grant подключены к супервизору и общему реестру. Реальный Access/cloudflared tunnel и Managed OAuth с внешним клиентом требуют квалификации владельцем.

Remote MCP выключен в локальном профиле одной машины. Это необязательный удалённый вход, независимый от security_mode локального проекта: его включение требует конкретной конфигурации Access, tunnel и Grant. Он не нужен для локальных Task, проверок или публикации.

## Сущности и схема

- RemoteIdentity = {issuer, subject} для human identity. `subject` обязан быть непустой строкой; ключ строится из точной пары JWT iss + sub, email — только отображаемый атрибут. Сервер не принимает principal identity из body запроса.
- Cloudflare Access указывает пустой `sub`, когда запрос аутентифицирован service token. Такой запрос не представляет человека и получает `unsupported_principal`; пустой `sub` не используется как RemoteIdentity и не превращается в выдуманный subject. См. [Access application token claims](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/authorization-cookie/application-token/).
- Grant = {principal: RemoteIdentity, projects: [ProjectId], methods: [MethodId], rev: u64, expires_utc: timestamp}. Владелец задаёт Grant в конфигурации секции [[cloud_mcp.grants]] по [config.md](config.md). Изменение или отзыв увеличивает rev.
- MCP session binding = {session_id, identity: RemoteIdentity}. После первого валидированного запроса сессия навсегда привязывается к этой паре.
- В реестре каждый метод имеет principals и отдельный флаг remote. Для вызова нужны оба условия: principals содержит закрытое значение remote_manager, remote = true, а текущий Grant разрешает MethodId и ProjectId. remote — свойство транспорта/доступа, не новый Principal variant.
- При удалённой мутации Event хранит request id, principal type = remote_manager, SHA-256 от пары issuer и subject, method, ProjectId и outcome. SHA-256 позволяет сопоставлять события одной identity без записи значений Access. JWT, access token и аргументы вызова в Event не сохраняются.

## Набор менеджера

Owner decision of 2026-12-04: ChatGPT Dot and the muse.ai Muse Agent are general project managers over Swarm. They lead Projects through Tasks and Agents (give, check, review, control) and also act as auditors. Muse Agent has only this remote path; Dot also has the local CLI with full Owner power. A remote manager therefore acts with delegated Owner authority, narrowed per call by its Grant's methods and Projects.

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
3. Origin проверяет привязку сессии и читает текущий Grant до передачи запроса в MCP. Другой `sub` или `iss` в существующей MCP-сессии даёт HTTP 401. Проверенная Access identity без действующего Grant получает HTTP 403 с теми же `not_allowed` и `remote access is not allowed`. Это также относится к истёкшему Grant и Grant без методов.
4. Daemon проверяет реестр, principal, флаг `remote`, текущий Grant и область Project до вызова метода. При действующем Grant запрос за пределами области метода или проекта получает структурированную ошибку MCP tool с `code = not_allowed`. Project для Task определяется по Store. Явный `project_id` вне Grant отклоняется, а `task.list` без фильтра возвращает только Tasks разрешённых проектов. Отказ не создаёт изменений в Store.
5. Клиент передаёт id мутации до эффекта. Store фиксирует результат и Event в одной транзакции. Повтор от той же identity с тем же id и аргументами возвращает сохранённый результат после проверки действующего Grant. Изменённые аргументы для собственной операции того же метода дают `id_conflict`.

## Инструмент только чтения

Клиент с read-only доступом к custom MCP не может вызывать `swarm_run`: его дескриптор помечен `readOnlyHint=false`, а ограниченный Grant дескриптор не меняет. Пример — персональный ChatGPT Pro: по справке OpenAI полный MCP доступен только Business и Enterprise/Edu, а Pro подключает custom MCP-серверы «with read/fetch permissions» ([Connecting custom MCP servers in ChatGPT](https://help.openai.com/en/articles/12584461-connecting-custom-mcp-servers-in-chatgpt), сверено 2026-12-04; поведение клиента ChatGPT Pro с этим инструментом не запускалось).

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
- Совместимость конкретного MCP клиента, Access и cloudflared не подтверждена.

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

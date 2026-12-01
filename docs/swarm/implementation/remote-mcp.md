# Удалённый MCP-доступ к Swarm

**Зачем.** Разрешает внешнему MCP-клиенту выполнять ограниченный набор методов Swarm через Cloudflare Access и исходящий cloudflared tunnel. Это обратный путь от cloud agent: здесь внешний клиент вызывает Swarm, а не отправляет задачу в облако.

**Владеет.** Проверкой Access JWT на origin; привязкой MCP-сессии к внешней идентичности; Grant-ом владельца; фильтрацией реестра METHODS; аудитом удалённых мутаций.

**Вход.** Streamable HTTP MCP request через Access; каждый запрос содержит Cf-Access-Jwt-Assertion.

**Выход.** Вызов разрешённого метода от principal remote_manager; Event для каждой принятой удалённой мутации; стандартный MCP result/error.

**Статус проверки.** JWT/Grant путь и реальный Access/cloudflared tunnel не запускались; Managed OAuth поддержка внешних клиентов не квалифицирована.

## Сущности и схема

- RemoteIdentity = {issuer, subject}. Ключ строится из точной пары JWT iss + sub; email — только отображаемый атрибут, не ключ авторизации. Сервер не принимает principal identity из body запроса.
- Grant = {principal: RemoteIdentity, projects: [ProjectId], methods: [MethodId], rev: u64, expires: timestamp}. Владелец задаёт Grant в конфигурации секции cloud_mcp. Изменение или отзыв увеличивает rev.
- MCP session binding = {session_id, identity: RemoteIdentity}. После первого валидированного запроса сессия навсегда привязывается к этой паре.
- В реестре каждый метод имеет principals и отдельный флаг remote. Для вызова нужны оба условия: principals содержит закрытое значение remote_manager, remote = true, а текущий Grant разрешает MethodId и ProjectId. remote — свойство транспорта/доступа, не новый Principal variant.
- При удалённой мутации Event хранит request id, principal type = remote_manager, RemoteIdentity, method, ProjectId и outcome. JWT, access token и секретные поля аргументов не сохраняются.

## Методы и поток запроса

1. Клиент проходит Cloudflare Access. Наш MCP origin независимо проверяет подпись JWT по JWKS команды, aud = Access application AUD, iss = домен команды, exp и nbf с ограниченным допуском времени.
2. JWKS кэшируется; неизвестный kid вызывает обновление ключей. Невозможность получить ключ для проверки даёт 503. Невалидный токен, не тот aud/iss, истёкший или ещё не действующий токен дают 401.
3. Сервер читает текущий Grant на каждый вызов, проверяет subject/session binding и область Grant. Другой sub или issuer в существующей MCP session — 401. Нет действующего Grant, Grant истёк или область метода/проекта не совпала — 403 без раскрытия лишних сведений.
4. Перед вызовом проверяются registry method, principals, remote flag, project scope и expiry. Недоступный метод не вызывается и не меняет Store.
5. Мутация получает клиентский id до эффекта; Store фиксирует результат и Event в одной транзакции. Повтор с тем же id возвращает сохранённый результат, изменённый запрос с тем же id получает id_conflict.

## Инварианты

- Origin слушает только 127.0.0.1; наружу доступен только через исходящий tunnel. Нет HTTP MCP моста без JWT-проверки.
- Access не заменяет проверку на origin. JWT, подпись, issuer, audience и временные claims проверяются для каждого запроса.
- Удалённые методы выключены по умолчанию. Методы владельца — approve, изменение workflow, отмена чужих задач, настройки — не доступны удалённо без отдельного явного контракта и Grant.
- Изменение Grant действует на следующий вызов уже открытой session; сервер не кэширует права дольше rev, которую он прочитал.
- Привязка identity не зависит от email и не меняется при обновлении отображаемого профиля.
- Удалённая мутация проходит общую идемпотентность command id и commit-before-ack в [core.md](core.md).

## Пределы и отказы

- cloudflared для Access-защищённого ingress закрепляется не ниже 2026.11.0; URL normalization включается явно до начала работы. В 2026.11.0 нормализация расширена на semicolon-delimited path parameters. Новые версии планировали включать её по умолчанию с 2027-02-08; до этого срока default выключен, поэтому явная настройка обязательна.
- Размер MCP HTTP body, лимиты числа проектов/методов в Grant и частота запросов пока не заданы целевым числом. До включения сервиса эти значения должны быть ограничены конфигурацией сервера/Access; открытый безлимитный body или неограниченное число активных сессий не допускаются.
- JWKS недоступен и нет проверяемого кэшированного ключа: 503; токен невалиден: 401; смена identity в сессии: 401; Grant отсутствует, просрочен или scope mismatch: 403; неизвестный либо не remote-метод: отказ до handler.
- Ошибка handler после возможного commit возвращается как стандартный idempotent/unknown result; повтор с тем же request id не исполняет мутацию второй раз.
- Отказ Access, потеря tunnel или ошибка upstream не приводит к доступу без авторизации.

## Внешние факты и неопределённость

- Cloudflare Access Managed OAuth для не-браузерных клиентов был объявлен 2026-03-20; для MCP server portals указана поддержка стандартного OAuth 2.0. Источники: https://developers.cloudflare.com/changelog/post/2026-03-20-managed-oauth/ и https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/managed-oauth/, сверено 2026-12-01.
- MCP server portals стали generally available 2026-09-24. Источник: https://developers.cloudflare.com/changelog/post/2026-09-24-mcp-portals-ga/, сверено 2026-12-01.
- Cloudflare changelog сообщает, что URL normalization начинается с cloudflared 2026.10.0, а поддержка semicolon path parameters добавлена в 2026.11.0; default включения перенесён на 2027-02-08. Источник: https://developers.cloudflare.com/changelog/post/2026-11-12-cloudflared-matrix-path-parameters/, сверено 2026-12-01.
- Пользовательский коннектор claude.ai, вероятно, сможет войти через Managed OAuth, но связка не проверена. Локальный Muse Code документирует streamable_http/OAuth 2.1 login, однако совместимость с Access не проверена. Хостинговый Muse поддерживает сторонние коннекторы через Meta с review, а не пользовательскую настройку; не поддерживается. Адрес callback Meta из старой заметки не найден в официальной документации и не включается в allowed URIs.

## Приёмка

- На машине владельца подтверждены loopback bind, Access JWT verification, JWKS refresh, Grant revocation, session identity binding и отсутствие доступа к методам без remote=true.
- Настоящие клиенты проходят login, вызов разрешённого метода и отказ запрещённого метода; claude.ai и Muse допускаются в список только после отдельного запуска.
- Варианты пути, включая encoded separators, dot segments и semicolon parameters, не обходят Access ingress rule при закреплённой версии cloudflared и явной URL normalization.
- Повтор после потерянного ответа возвращает сохранённый результат; в Store нет второго Event/побочного эффекта.
- До включения сервиса фиксируются численные body, request-rate и Grant/session limits; все они отклоняют превышение до метода.

**Зависит от.** [plugins/README.md](plugins/README.md), [cli-mcp.md](cli-mcp.md), [core.md](core.md), [security.md](security.md), [plugins/cloud-agents.md](plugins/cloud-agents.md).

**Этап.** [Этап 11: облако и удалённый MCP](../backlog.md#этап-11-облако-и-удалённый-mcp).

**Донор:** сопоставить текущий туннель/JWT origin path и Grant loader с целевым контрактом, не наследуя прежний доступ ко всему реестру: crates/eliot-daemon/src/mcp/{cloud_mcp.rs,origin_auth.rs}; config.rs:2519.

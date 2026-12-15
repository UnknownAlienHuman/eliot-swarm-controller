# Конфигурация конвейера: workflow.toml, routes.toml, triggers.toml

> Целевые форматы v2.6, уточнены 02.12.2026. [Store](store.md) хранит принятую ревизию, Git — её экспорт. Числа ниже — стартовая политика, не замер.

**Зачем.** Весь конвейер описан файлами work-truth.git: роли, этапы, проверки, гейты, сроки. Чтобы развернуть другое производство, меняются файлы, а не код. Один записываемый источник настроек.

**Владеет.** Версионированные определения Project/ProjectPolicy и локального запуска в config.toml; workflow.toml (checks, review, merge, gate, limits); routes.toml (харнессы, модели, аккаунты, fallback, проверенные версии); triggers.toml (cron, on_event); instructions/<роль>.md. Правка определения проходит owner API с ожидаемой ревизией и id.

**Вход.** swarm config/routes/workflow edit владельца (демон пишет принятую ревизию).

**Выход.** Task записывает workflow_rev при claim. Выбранный Route разрешается из принятой ревизии routes.toml и закрепляется как route_binding на Attempt и route-bound Gate. После routes edit или изменения effective ProcessProfile незапущенный Attempt и route-bound Gate повторно проверяются по текущей конфигурации; запущенный Attempt продолжает со своим закреплённым route_binding. Workflow edit применяется открытой Task на следующем переходе; только затронутые Gate пересчитываются по новому режиму.

**Инварианты.**
- Прямая правка файла в work-truth.git не читается (видна сверке и отклоняется).
- `routes_rev` — монотонная ревизия принятого routes.toml в Store; она фиксирует происхождение route_binding, но сама по себе не инвалидирует решение при правке другого Route.
- Изменение Route или ProcessProfile не отменяет уже running Attempt и не перепривязывает его к новому Account, harness, model или ProcessProfile под тем же route id.
- Если workflow.toml или routes.toml берут на себя часть настроек, старые настройки удаляются в том же шаге.
- workflow.toml настраивает поддерживаемый конвейер; произвольного движка нет.
- Скрипт подготовки (setup) с изменённым sha256 без новой ревизии не запускается.

**Зависит от.** [store.md](store.md) (work-truth.git), [task-controller.md](task-controller.md).

**Статус.** Значения стартовые, допущение.

### Вывод настроек квоты из употребления

Ключи `quota_unknown` и `quota_reserve_percent` выведены из употребления: парсер принимает и игнорирует их как legacy, settings API вычищает их из профилей. Резерв задаётся полем `reserve` аккаунта в routes — числом свободных слотов владельца, не процентом подписки. Этап 2 не обещал появление readback у каждого харнесса и не возвращал чтение credential-файлов.

---

### Work-truth.git

```
tasks/<id>/task.md      исходный запрос владельца, цель, критерии, область записи, ограничения, ревизия
tasks/<id>/journal.md   заметки передачи с источником: что сделано, что дальше, что не сработало
instructions/<роль>.md  инструкции ролей и правила проекта
workflow.toml           этапы, проверки, gate, политика ревью и merge
routes.toml             харнессы, модели, аккаунты, приоритеты
```

Определения хранятся отдельно от кода проекта: агент не меняет критерии своим коммитом. Полный снимок ревизии сначала сохраняется транзакционно, затем экспортируется с родителем в work-truth.git. Правка проходит только через демон; копия в рабочем месте односторонняя.

Настройки: один записываемый источник. У каждого параметра один владелец: запуск/локальное окружение в config.toml, конвейер в workflow.toml, ёмкость и маршруты в routes.toml. Старый записываемый источник удаляется одновременно с подключением нового.

config.toml without config_version uses version 1. Additive settings keep that version and older releases warn when they ignore an unknown file field. A release must bump the version for changes that require it to understand a setting or change the meaning of an existing one. A release that cannot support the declared version reports the supported version and the upgrade or rollback action.

## Минимальные определения до первого запуска

На этапе 2 нужны регистрация Project, один route/account, принятые workflow/routes revisions, разрешённые команды и замороженная ревизия определения Task; claim уже учитывает Hold и резерв ёмкости. Этап 3 добавляет учёт расхода Attempt, детектор и жизненный цикл ролей. Этап 6 расширяет запуск ProcessProfile/SecretRef; отсутствие этого этапа не означает запуск с полным env демона. До него используется минимальный явный env из профиля платформы и выбранного native harness. Переходные границы — [backlog.md](../backlog.md).

| Определение | Минимальные поля и семантика |
| --- | --- |
| Project | id, canonical common-dir, main ref, publish remote (необязателен до назначения change), workflow id, policy. Разные path одного common-dir не создают независимых интеграторов |
| ProjectPolicy | security_mode = local (по умолчанию) или hardened; write_scope; разрешённые check/setup команды; ограничения сети только если явно включены. Настройки публикуемой ветки принадлежат владельцу |
| Account | id, max_live, reserve; id един в пределах Store/data-dir и используется всеми его проектами/routes. Один id связывает явно выбранный владельцем общий quota/billing principal, включая разные harness; разные одноимённые legacy accounts не объединяются автоматически. Это лимит пользователя, а не извлечённая квота подписки |
| Route | id, harness, model, account, priority, fallback, версия/возможности. Native login и external API-key route различаются без обращения к quota.read |
| ProcessProfile | id, executable, args, cwd policy, явные имена разрешённого env, требуемые возможности custody; id и принятая ревизия закрепляются при запуске. Разрешённые значения native login остаются у харнесса |
| SecretRef | id и ссылка на источник, доступный нужному процессу; значение не экспортируется в work-truth.git. Provider key разрешён выбранному harness, forge credential — только forge-процессу Swarm. В local это разделение наследования, не ОС-изоляция same-user |

При квалификации локального маршрута демон вычисляет `process_profile_rev` одной функцией (`crates/eliot-core/src/api/definitions.rs:process_profile_revision`): дайджест входов процесса (`cmd`, `pass_env`, `literal_env`, `native_route_identity`, `route_binding`, `setup`) плюс проверенная `cyber_access_program`, когда профиль её задаёт. Та же функция считает ревизию привязки Agent. Устаревшее поле `capacity_scopes` и эволюционирующие поля снимка (версии, значения по умолчанию, привязки, выбор запуска) в ревизию не входят; новые профили `capacity_scopes` не создают. При допуске Store проверяет занятость выбранного Account по текущим `max_live` и `reserve` из принятой ревизии маршрутов. Изменение этих лимитов не меняет ревизию профиля.

При обновлении демон признаёт старую ревизию, пока снимок совпадает с тем, что её выдало: шестипольный дайджест Agent или широкий дайджест Task (с `capacity_scopes` или без). При несовпадении после завершения привязанных к старой ревизии Attempt заново квалифицируйте маршрут.

The named launch profile selects an executable, model and environment allowlist. Ordinary local launches use the Owner's native harness configuration and login. Profile resolution can bind an inherited native home for exact session readback. The harness handles provider availability and sign-in. Private stands can bind their own home for test sessions.

An explicitly adopted proxy or typed local provider uses its selected route and approved environment names. Its qualification covers the configured endpoint and process policy. Configured references belonging to other routes are excluded from the launch environment.

Use the optional `profiles.<id>.process_requirements` table to require OS isolation, network isolation or detached custody. The flags are `require_os_isolation`, `require_network_isolation` and `require_detached_custody`. An unverified requirement is visible in selected-route qualification and refuses managed launch. Omit the table for the ordinary owner session.

For an explicit Claude shell environment requirement, set `require_shell_credential_protection = true` in the same table. See the [Claude Code adapter](plugins/claude-code.md#инварианты-безопасности) for the qualified version, OS and scope.

**Донор:** Stage 6 qualification and launch sources are `crates/eliot-daemon/src/router/catalog.rs:143`, `crates/eliot-daemon/src/config.rs:1833` and `crates/eliot-daemon/src/plugin_host/host.rs:3932`.
Source inspection verified the `process_profile_rev` calculation in `crates/eliot-core/src/api/definitions.rs:131`, the Attempt comparison in `crates/eliot-daemon/src/router/command/task_execution.rs:1572` and the Account check in `crates/eliot-store/src/capacity.rs:1440`.
Stage 12 trigger format and acceptance are in `crates/eliot-core/src/api/definitions.rs:1426` and `crates/eliot-store/src/definitions.rs:302`. Admission and checkpoint settlement use `crates/eliot-store/src/trigger_checkpoints.rs:95`. Extension configuration uses `crates/eliot-store/src/definitions.rs` and `crates/eliot-daemon/src/config/settings.rs`. Project registrations live under `[projects.<id>]` (`FileConfig.projects`, `crates/eliot-daemon/src/config.rs:590`); entry fields are `ProjectEntry` (`crates/eliot-daemon/src/config/projects.rs:232-263`). Retired quota keys are ignored legacy fields (`crates/eliot-daemon/src/config.rs:1693-1696`) stripped by settings (`crates/eliot-daemon/src/config/settings.rs:948`); the live reserve is `AccountDefinition.reserve` (`crates/eliot-core/src/api/definitions.rs:676-680`).
Trigger feedback limitation on main `f0814bc8`: `crates/eliot-daemon/src/router/triggers.rs:331`, `crates/eliot-store/src/trigger_checkpoints.rs:251`, `crates/eliot-store/src/tasks.rs:796` and `crates/eliot-store/src/coordination.rs:2362`.
| Grant | rev, principal=(iss, sub), projects, methods, expires_utc. Только owner изменяет; default deny для remote, local owner не требует Grant |

Конкретная регистрация локального Project не требует App, ruleset, отдельного пользователя ОС, JWKS или сетевого фильтра. Doctor сообщает состояние каждой выбранной возможности; необязательная возможность со статусом unsupported не блокирует работу остальных. Hardened выбирается явно, с проверенной реализацией его ограничений на данной ОС ([security.md](security.md)).

В первой версии публикация change использует один Git remote/ref. Remote может указывать на локальный bare-репозиторий: сеть, GitHub и App для этого не нужны. Без publish target доступны регистрация, report и обычный чат; admission change до claim возвращает `invalid` с причиной `missing_publish_target` и способом настройки. Такой результат нельзя выдавать за завершённое изменение main. Обновление checked-out main напрямую без remote отложено: оно требует отдельного восстановления ref/index/рабочего дерева и не подменяется небезопасным update-ref. `origin/main` в контрактах — сокращение выбранного remote/main ref, а не жёстко заданное имя.

`projects.<project>.git.publication.task_publication` defaults to `main`. Choose `branch` to publish the prepared OID to the Task-owned branch on the approved origin before the main step, or `pull_request` to also create or update the PR through the approved `github_cli` repository and base. Both use separate journal admissions. The main step still requires its own Gate and evidence. Hardened publication supports `main` and `pull_request` with the approved GitHub CLI user login. The owned branch and PR use the hardened policy for PR publication. The main step qualifies separately for an exact expected-old update.

An accepted workflow can require external CI only for named projects. Under `[external_ci.<project>.<check>]`, set `kind` to `check_run` or `commit_status` and `name` to the GitHub check name or status context. An optional positive `producer_id` selects the GitHub App for a check run or the creator for a commit status. The project must publish an owned branch and select an approved GitHub repository. External CI waits until it reports Passed or Failed; polling uses a fixed 60-second interval.

Config API сохраняет целую проверенную ревизию в Store до применения/экспорта; прямое редактирование экспортного файла не меняет работающий демон. Bootstrap нового data-dir может импортировать первоначальный config.toml один раз. Дальше `config edit` изменяет регистрацию/локальную политику, `routes edit` — accounts/routes, `workflow edit` — конвейер; все используют тот же admission, expected_rev и id. Каждая принятая правка routes.toml получает `routes_rev`. Перед новым запуском, resume и применением Gate вида claim/replace_executor демон сверяет закреплённые `route_binding` с текущими определением выбранного Route, effective ProcessProfile и явным fallback. Binding остаётся действительным после несвязанной правки; смена или удаление выбранного Route, изменение его harness/verified_version/model/account/ProcessProfile либо отзыв fallback требует пересчёта до эффекта. Идентификатор Route сам по себе не даёт права незаметно привязаться к новой конфигурации. Эти проверки используют актуальные применимые Hold, account capacity и reserve с учётом уже принятого резерва по [routing.md](routing.md). Изменение routes.toml не создаёт новый owner prompt, если выбранная привязка и явное разрешение fallback остаются действительными; оно не инвалидирует Gate для artifact/review/merge. Правка Project, Grant или SecretRef не становится доступной через агентский principal. Локальный файл/ACL одного пользователя не защищает от вредоносного процесса того же владельца.

На этапе 12 имена внешних CLI-подкоманд в config.toml ссылаются на ProcessProfile по [cli-mcp.md](cli-mcp.md#расширения-cli). Это часть той же принятой конфигурации: owner edit с id/expected_rev, Store COMMIT и экспорт; отдельного реестра или writer у CLI нет. В первом срезе запуск доступен только локальному owner после проверки исходной identity. Read-only проекция содержит разрешённые вызывающему поля запуска без значений SecretRef и без Attempt credentials; использование профиля этой командой не создаёт Task/Attempt или route_binding. Неподдержанные требования профиля не ослабляются молча.

`swarm config get` показывает принятую ревизию и два управляемых раздела. `swarm --id ID config edit FILE --expected-rev REV` заменяет их целиком. Остальные параметры config.toml обслуживает существующий settings API. Для удаления всех расширений передайте пустой TOML. На Windows используйте абсолютные пути Windows, на Linux — абсолютные пути Linux.

```toml
[extensions]
example = "example-process"

[process_profiles.example-process]
executable = "/opt/tools/example"
args = ["--mode", "local"]
cwd = "/work/project"         # необязательно, иначе cwd вызывающего CLI
pass_env = ["LANG"]            # необязательно, только имена переменных
```

`config.edit` сохраняет снимок и квитанцию в Store. После COMMIT демон обновляет эти разделы config.toml. При неопределённом исходе экспорта повтор с тем же id возвращает исходную принятую ревизию и экспортирует текущую. После рестарта демон также экспортирует текущую ревизию. Прямые изменения экспортированных разделов не меняют авторизацию запуска.

```toml
[projects.eliot]
path = "C:/work/eliot"          # пример; canonical common-dir проверяется на машине владельца
profiles = ["sol", "muse"]      # пример; имена из раздела profiles
actions = ["launch", "send"]

[cloud_mcp]                     # по умолчанию выключен; независим от local/hardened Project
 enabled = false
 tunnel_config_source = "local"
 origin_port = 3617
 jwks_cache_max_s = 3600
 jwks_refresh_min_s = 30
 body_limit_kib = 1024
 request_per_min = 60
 request_burst = 10
 session_limit = 128
 grant_project_limit = 128
 grant_method_limit = 256

[[cloud_mcp.grants]]             # нужен только включённому remote MCP
issuer = "https://<Access team name>.cloudflareaccess.com"
subject = "<стабильный sub пользователя>"
projects = ["<registered test project ID>"]
methods = ["api.methods", "api.help", "task.list", "task.get", "task.create"]  # любое подмножество набора менеджера
rev = 1
expires_utc = "2027-01-01T00:00:00Z"
```

По умолчанию `tunnel_config_source = "local"`. Swarm пишет локальный ingress для защищённого Access hostname на `127.0.0.1` и возвращает 404 для остальных hostname. Порт по умолчанию — 3617. Нулевой порт позволяет выбрать свободный порт и передать его в ingress после запуска origin. Супервизор передаёт cloudflared путь к файлу credentials и явно включает нормализацию ingress. Значения Access остаются в локальной конфигурации владельца.

Смена или отзыв Grant требует новой ревизии. Для отзыва можно очистить `methods` и увеличить `rev`; полный отзыв также удаляет запись. Discovery использует отдельно разрешённые `api.methods` и `api.help`. Страница `api.methods` с `include_schemas: true` требует обоих прав. Каждый метод на странице проверяется по Grant того же вызывающего. Grant may list any subset of the [manager set](remote-mcp.md#набор-менеджера); the registry refuses other methods. Включение и настройки ingress требуют перезапуска процесса; правки Grant действуют со следующего вызова.

Для Always ON менеджера набор выше — только admission/readback. Дополнять **существующий** `methods` выбранными действиями из [набора менеджера](remote-mcp.md#набор-менеджера): управление Task, чтение Project/Agents/usage, сообщения. `daemon.status` в этот набор не входит. Не создавать вторую запись Grant с теми же `issuer + subject` под названием другого клиента: конфигурация отвергает дубликат, а `clientInfo` не разделяет полномочия. `[cloud_mcp.manager_grants.INSTANCE]` описывает отдельные assignment identities и не заменяет HTTP `[[cloud_mcp.grants]]`. Точные identity, срок и Project IDs остаются в локальной настройке; в репозиторий попадают только шаблоны.

Проверки — просто команды в workflow.toml, без Rust-кода на каждый линтер. Там же гейты ручного режима и сроки (значения стартовые). workflow.toml настраивает поддерживаемый конвейер (проверки, роли, gates); произвольно программировать любой граф работы он не умеет, и это отдельная функция со своей ценой.

```toml
[checks.rust]
run = "cargo clippy -p eliot-core -- -D warnings"
gate = "merge"                 # какой gate держит проверка; обязательна для обязательных проверок
artifact = "subject.commit"    # Candidate.commit либо frozen base_oid для no_change
# exclusive = "<ресурс>"       # необязательно: ресурс, который проверка занимает одна

[review]
enabled = true                # политика проекта, а не обязательство каждой задачи
independence = "prefer"       # prefer: лучшая доступная независимость ревьюера и разборщика, работа не ждёт; require: ждать маршрут другой модели (routing.md)

[plan]
manager = "auto"               # auto: менеджера цели назначает controller; owner: только task.manager.start

[merge]
mode = "squash"

[gate]                         # auto | owner; гейты Task не применяются к обычным Agent-командам
claim = "auto"                 # старт задачи; owner требует открытого Gate
replace_executor = "auto"      # замена исполнителя
accept_review = "auto"         # принять вердикт ревью
merge = "auto"                 # push main
cleanup = "auto"               # удаление веток и worktree
deploy = "owner"
analysis_verdict = "auto"      # вердикт разбора
dependency = "auto"            # отказ зависимости: auto — задача ждёт dep_resolved без запроса владельца; owner — Gate владельцу

[limits]
daemon_lost_min = 10      # runtime останавливает харнесс, если демон недоступен дольше (в протоколе — секунды)
check_output_max_mib = 64 # суммарный очищенный stdout+stderr одной проверки; превышение — error
disk_reserve_mb = 256     # минимальный резерв тома; 5% — только предупреждение
# Проверки, claim, ревью и интеграция не имеют wall-clock TTL: они кончаются
# выходом процесса или потерей прогресса. Старые workflow с claim/check/
# review/integrate_ttl_min декодируются, ключи игнорируются.
```

Учёт расхода Attempt описан в [task-controller.md](task-controller.md#учёт-расхода-attempt). Доступность провайдера и смену маршрута определяет [routing.md](routing.md#hold-и-квота).

Task definition имеет `mode = "direct"` по умолчанию или `mode = "aggregate"`. Aggregate root — `kind = "report"`, начинается в `held(children)` с `plan_ready = false`; bounded manager Attempt планирует цель по обычным правилам назначения. Принятый полный child plan применяется атомарно только после остановки и drain менеджера; retained child ids/revisions, новые определения и criteria mapping проходят валидацию вместе. Детали переходов и полей — [automata.md](automata.md) и [task-controller.md](task-controller.md).

Пороги качества завершённых ходов и отказы ревью в этот файл не входят: их место — [task-controller.md](task-controller.md). Единое внутреннее 30-минутное окно застоя открытого хода определено в [runtime.md](runtime.md), а не настраивается в workflow.

[checks.*]: обязательная проверка без gate или artifact — ошибка схемы. Поддержанный artifact — `subject.commit`: неизменный commit проверяемого дерева; для no_change это база, без фиктивного Candidate. Команда задаётся полностью; неописанные подстановки вроде `{crate}` отклоняются до запуска. Набор проверок выбирается для задачи и закрепляется в ревизии workflow; пример не требует запускать весь workspace. exclusive — имя ресурса, который проверка занимает одна.

Весь конвейер описан файлами work-truth.git (идея WORKFLOW.md из Symphony): роли, этапы, проверки, гейты, политика ревью и merge. Чтобы развернуть другое производство — документацию, данные, — меняются workflow, роли и проверки, а не код.

## routes.toml (схема маршрутов)

Маршрут — (харнесс, модель, аккаунт). Ёмкость принадлежит account и общая для всех его routes. `routes_rev` выдаёт Store на каждую принятую ревизию routes.toml; это provenance для route_binding, а не глобальный invalidation token. Ключи ниже использует [routing.md](routing.md) и [cloud-agents.md](plugins/cloud-agents.md). Все числа — стартовые гипотезы (решение аудита 01.12.2026).

```toml
[account.acct-1]
max_live = 2                   # общий предел живых исполнений/сессий аккаунта
reserve = 1                    # оставлено владельцу; 0 <= reserve <= max_live

[[route]]
id = "codex-gpt-x-acct-1"
harness = "codex"
model = "gpt-x"
family = "openai"              # семья модели: по ней выбирается независимый ревьюер и разборщик
account = "acct-1"
priority = 1
fallback = []                  # только явно разрешённые владельцем route id, без циклов
price = "unknown"              # "unknown" или [вход, выход] в USD за 1M токенов
verified_version = "<проверенная версия>" # заменяется фактической версией после квалификации; обновление харнесса переквалифицируется само (hooks.md)

[probe]
probe_min = 15                 # первая проба Hold без until; интервал растёт вдвое (routing.md)
probe_max_min = 120            # потолок интервала проб
breaker_turns = 3              # подряд неудачных ходов route без структурного класса до Hold breaker

[cloud]
poll_s = 30                    # интервал опроса облачного исполнителя
unreachable_polls = 3          # N неудачных опросов подряд: Attempt → lost (cloud-agents.md)
```

## Проверка и смена конфигурации

Accepted Store rows carry a definition codec version independently of their revision. The legacy decoder handles stringified JSON and retired timer fields. A head with an unsupported codec or unreadable policy is unavailable at its recorded revision. The daemon still starts and serves Owner RPC. It keeps the accepted revision and skips bootstrap replacement or export for that definition. Unknown policy fields require a compatible release.

The Store upgrade repairs route arrays encoded as JSON text by the original migration 185. It preserves revision IDs and route order. Rows with other unreadable route shapes still use the Owner repair path.

The applicable `routes.get`, `workflow.get`, `triggers.get` or `config.get` error names the blocked revision. The Owner can submit a compatible full definition through the corresponding `*.edit` with that revision as `expected_rev`. Existing Tasks retain their pinned revisions. Reading an incompatible pinned definition requires a release that supports its codec.

Неизвестный account/route, циклический fallback, отрицательные или неограниченные обязательные пределы, reserve > max_live, неверный gate, незаданная обязательная проверка и неподтверждённый формат команды отклоняются целиком. Единицы явные: конфигурация — минуты/часы, runtime — секунды. Неизвестная цена хранится отдельно от нулевой.

Правка workflow проходит admission и проверку схемы, сохраняет полную ревизию в Store и export_pending, затем экспортируется. Gate и gate_wait закрепляют task rev/gen, subject, workflow_rev и policy_rev; Gate claim/replace_executor дополнительно закрепляет route_binding. Task принимает новую политику при следующем переходе; устаревшее одобрение становится superseded, новый Gate создаётся по текущему режиму. Изменение auto → owner не наследует auto-approval. При route edit маршрутный Gate пересчитывается только если текущая route binding перестала совпадать с закреплённой или явный fallback больше не разрешён; несвязанная правка не сбрасывает решение. Финальный допуск эффекта и запись IntegrationStep.sending выполняются одной транзакцией Store: config/workflow edit, записанный раньше неё, требует новых допусков; записанный позже не отменяет уже разрешённый эффект и действует на следующие шаги. Перед sending повторно проверяются условия конкретного IntegrationStep из automata.md: его scope, входное основание и необходимые ресурсы. Невалидная правка оставляет прежнюю ревизию целиком; правка сама не снимает запрет владельца.

## Триггеры (раздел 11а)

### Триггеры: расписание и события

Принятая ревизия `triggers.toml` хранится в Store. Cron создаёт Task из шаблона по расписанию. On_event по Event заданного вида и фильтру создаёт Task или отправляет сообщение. Оба действия проходят обычный admission и конвейер.

Формат записи включает `[[trigger]]`, уникальный `id`, `enabled` (по умолчанию true), `workflow` (`default`), ровно одно из `cron` или `on_event` и `action`. Cron задаёт пятичастное `expression` и обязательную IANA `timezone`. On_event задаёт `kind` и фильтр равенств разрешённых полей. Для `action.kind = "task"` CLI принимает `template` с путём к JSON-определению Task относительно файла триггеров либо встроенное `definition`. `triggers.edit` получает готовое определение Task и фиксирует его в принятой ревизии. Действие `message` принимает `to` с каноническим ID агента и `text`. `triggers.get` возвращает принятые определения и checkpoint.

A cron trigger that creates a direct change Task can select a folder brief.
Set `trigger.folder.key` to the original assignment key and `trigger.folder.path`
to the absolute brief directory. These are the only folder fields. Previously
accepted revisions remain readable. For edits after an upgrade, use
`swarm triggers get` to obtain the current format.
The accepted Task template supplies the registered Project, scope,
goal and required workflow checks. Intake binds the brief text to
`source_request`. Use
`swarm triggers folder-intake ID --expected-rev REV [--include BRIEF]`
for an explicit admission and retain the printed mutation ID for receipt replay.
[Folder intake and deduplication](task-controller.md#folder-intake)

Before upgrading a Store that uses legacy automation, pause its owner and project
Rules and folder assignments with the previous release. Reconcile outstanding
Rule, timer and Run effects by their original command IDs on that release. The
new daemon refuses cutover while it finds unresolved effects or active legacy
automation configuration. Keep the legacy data and the previous executable
available until the new configuration is accepted.

Use cron to schedule Task creation or delivery to a fixed Agent. Use `on_event`
to admit either action on committed matching Events, with supported equality
filters. Both use ordinary Task or mail admission.

The legacy behavior at `f0814bc8` allowed actions to feed their own matching
events. In the current scheduler, a matched event with proven ancestry
cannot reserve a firing for the same trigger or any earlier trigger in
that chain. A different trigger can still react. Store carries the path through
Task and runtime events, newly created plan and follow-up children, and mail
notices. A notice includes the stable trigger IDs of its claimed deliveries.
A known source without proof stops the dependent reaction with `history_gap`.
Historical records without any evidence of origin remain unattributed.
See the [causal rule](operations.md#триггеры-расписание-и-события).

Move required check and review behavior to the accepted workflow and Project
policy. Enter a folder's new cron schedule explicitly and keep its assignment
key and required checks. Interval or one-shot timers, dynamic Rule actions
and arbitrary executable actions require an explicit replacement or retirement
decision before switching. The trigger API accepts complete definitions with
an expected revision and a mutation ID.

The config revision guards replacement of the full definition. A trigger
keeps its definition revision, cursor and pending ID when an edit leaves that
trigger unchanged. Before preparing a pending action again, the scheduler
reads the firing's ordinary admission receipt by ID. Sequences removed by a
recorded non-destructive compaction resolve per subscription while scanning:
holes no tombstone can match pass silently, a kind-matching tombstone fires
once when the filter needs no removed data, and anything else — an
untombstoned sequence, an unrecorded kind, or a filter needing the removed
data — holds the revision as a gap.

Идентичность срабатывания — (trigger id, ревизия, плановое время UTC) для cron или (trigger id, ревизия, Event.seq) для события; из неё получается устойчивый admission id. Scheduler хранит в Store курсор и не больше одного pending firing на trigger id. Правка сохраняет прежний pending с исходной ревизией и источником. До отправки pending сохраняется. Обычный Task или Envelope, его admission receipt и продвижение курсора фиксируются одной транзакцией Store. Окончательный отказ продвигает курсор при закрытии pending. После принятия действие принадлежит обычной Task/Delivery. Её последующая предметная неудача не отключает trigger.

`backlog_full` до admission сохраняет pending и повторяется с тем же id после retry_after; `unavailable`, timeout или неизвестный COMMIT сначала сверяются по этому id. Новый id для повтора не создаётся. При неизвестном исходе pending и исходные ссылки сохраняются, trigger не отключается. Исходные definition/template/Event и нужный admission receipt не удаляются retention до закрытия pending; пропуск Event cursor при восстановлении виден как gap и не изображается успешной обработкой. Это не расширяет admission лимиты и не создаёт неограниченную очередь срабатываний.

Постоянный отказ определения/адресата/полномочий отключает только эту принятую ревизию trigger с причиной и уведомлением. Scheduler сохраняет operational disabled reason через Store, а не редактирует owner definition или triggers.toml; owner edit/enable проходит config API и принимает новую ревизию определения; disabled reason старой ревизии не переносится на неё. Новая ревизия не получает старый pending: admission действия в одной Store-транзакции сверяет ожидаемые trigger_id/rev и enabled с текущим определением и checkpoint, а отправленное/unknown сначала сверяется по прежнему id. Если edit/disable зафиксирован раньше admission COMMIT, старый pending закрывается как superseded без действия; если admission был первым, сохраняется его результат. Подтверждённое принятое действие не повторяется от имени новой ревизии; доказанно не принятое старое действие закрывается как superseded. Config edit фиксирует границу Event.seq/UTC: новая ревизия начинает с последующих событий/cron-моментов, без переигрывания старого firing; её dispatch ждёт разрешения единственного прежнего pending. Курсор и исход нового определения не вычисляются из случайного времени рестарта.

При DST выбранные UTC-моменты фиксируются. Пропущенные за downtime, ещё не выбранные интервалы не догоняются без явной политики; уже сохранённый pending от этого не исчезает. Временный отказ одной записи не останавливает остальные триггеры.

## Шаги подготовки (раздел 11а)

- Шаги подготовки рабочего места (setup) фиксируются в workflow с sha256 скрипта; изменённый скрипт без новой ревизии не запускается.

## Приёмка

Невалидная конфигурация не меняет действующую; повтор edit не создаёт вторую ревизию; сбой до Git-экспорта восстанавливает принятую. Два route одного account соблюдают общий лимит. Gate проверяется повторно перед эффектом после смены workflow. Повтор события или cron wake создаёт одно действие; backlog_full/потерянный ACK сохраняют тот же pending id, а trigger edit до admission COMMIT не допускает старую ревизию. Сценарии [9–11, 17, 26](scenarios.md); границы промежуточных этапов — [backlog.md](../backlog.md).

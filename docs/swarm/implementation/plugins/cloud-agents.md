# Облачные исполнители

**Зачем.** Передать задачу внешнему агенту и принять его результат как недоверенный Git-кандидат. Модель Task/Attempt/Candidate остаётся общей; Runtime имеет kind = remote и не владеет локальным процессом.

**Владеет.** Провайдерским API, внешней сессией, маркером идемпотентности, polling, отображением состояний, чтением result branch/PR и подготовкой vendor Candidate.

**Вход/выход.** Общие команды плагина — [README.md](README.md). start/send создают или обновляют удалённую сессию; status/poll читают её; cancel просит остановить её, но отмена не считается подтверждённой до терминального состояния. Результат — замороженный OID Candidate, а не заявление провайдера о готовности.

**Статус проверки.** Для первого среза этапа 11 выбран GitHub Copilot coding agent. Документация REST Agent Tasks `2026-03-10` повторно сверена 2026-12-04. Приёмка ожидает запуска владельцем на production daemon и зарегистрированном production-репозитории `UnknownAlienHuman/eliot-swarm-controller` с существующей GitHub CLI login из `git.publication.github_cli`, используемой только отдельным forge process. Новая provider SecretRef или токен не создаются.

## Сущности и схема

- Remote Runtime = {kind: remote, vendor, external_ref, poll_cursor, last_seen}. Плагин не держит состояние, необходимое после рестарта: всё для восстановления лежит в Store.
- LaunchMarker = swarm:<task-id>:r<rev>:g<gen>:<role>:<attempt_id>. Он отличает Task, ревизию, поколение, роль и Attempt при поиске create после потерянного ответа; op_id команды хранится отдельно как scoped Store intent.
- ProviderStateClass ∈ {active, waiting_input, terminal_ok, terminal_fail, terminal_cancel, unknown}. Нераспознанное состояние с подтверждённой привязкой записывается как `unknown`. При неподтверждённой привязке меняется только позиция опроса. Candidate требует подтверждённого terminal state и закреплённого OID.
- Для remote session также учитывается orphan = сессия ещё могла выполняться после нашего запроса отмены/потери связи.
- Внешний результат — {vendor_ref, branch_or_pr, fetched_oid, base_oid, tree_oid}. Candidate фиксирует OID, source = vendor и base = merge-base с origin/main.

## Методы и доставка

- describe: kind = remote; согласованные capability — create, follow_up, poll, cancel, webhook и max_session_min. Capability отсутствует — явный unsupported; запуск для Task, где она обязательна, запрещён.
- start: для каждого Attempt создаёт intent с op_id и stable LaunchMarker, сначала Store COMMIT-ит intent, затем пишет sending с fsync и зовёт API.
- send/follow_up для нетерминального Attempt: каждая durable Envelope имеет собственный id и Delivery, привязанные к текущему Attempt; provider idempotency/readback ключом служит именно Envelope.id. applied означает «провайдер принял запрос», не «модель выполнила его».
- create с потерянным ответом даёт unknown. Плагин ищет сессию по полному LaunchMarker; использовать найденную сессию или повторить create можно лишь после надёжного устранения неопределённости, иначе автоматического повтора нет.
- When a Copilot create receipt supplies only the provider Task ID, the original Start stays unknown and retains its account slot. Until the rollback release can settle Start on first session binding, Store leaves both IDs unset and polling reads back the exact LaunchMarker. Once a unique session matches that marker, Store binds both IDs and settles Start in the same transaction. The daemon also settles a retained Task ID with an unknown Start. Enable Task-ID-only persistence once the rollback release has that behavior, then poll by the retained ID. Later polls require the bound session ID.
- For production qualification, the Owner can set `ELIOT_COPILOT_QUALIFICATION_DROP_CREATE_REPLY` to the selected Task ULID when starting the daemon. Only an accepted create reply for that Task is discarded. The original start remains committed and recovery uses marker readback. Restart without the switch after capturing the unknown receipt.
- follow_up с потерянным ответом тоже даёт unknown, но наличие session по LaunchMarker не доказывает применение сообщения. Нужен provider command id/receipt или readback конкретного сообщения с тем же Envelope.id. Если API не даёт проверяемого readback/deduplication — Delivery остаётся unknown и автоматически не отправляется повторно.
- A proved `waiting_input` observation holds the current Task as `blocked:owner` and opens its normal Owner Inbox wait in the same transaction. The Attempt keeps its reserved account slot and Swarm polls its original session. The Owner can answer in Copilot or cancel the Task. A Task edit supersedes the wait and uses the existing scoped Stop. Exact active or terminal readback lifts only this input hold. An unconfirmed or unmapped state preserves it. Copilot Task and session states that map to different classes are unconfirmed. Terminal evidence closes that Attempt and frees its slot independently of result import. Provider failure or cancellation alone never marks the Task done. An orphan's terminal receipt releases only its original reservation.
- Результат получают fetch ветки/PR провайдера в refs/swarm/cloud/<task-id>-g<generation>, немедленно запускают SecretScan, затем замораживают Candidate по OID. Проверки, review и merge выполняет наша система на этом OID.
- Пока сессия не terminal, изменения ветки — наблюдения для диагностики; первый допущенный Candidate создаётся после terminal и успешного импорта. Это не дополнительный автомат промежуточных кандидатов. Push после terminal не меняет уже замороженный OID и не принимается как новая работа текущего Attempt.
- В terminal Attempt сообщения не отправляются. Первый cloud slice не реактивирует terminal session: terminal без commit/no_change сразу идёт на анализ и увеличивает false_done один раз по terminal id. Следующий запуск использует обычный analysis/Gate/claim и новый Attempt. Возможность реактивации прежней terminal session отложена до отдельной квалификации provider receipt/readback; nonterminal follow_up сохраняется. Ссылка на прежнюю сессию остаётся в пакете передачи, но не доказывает приём нового prompt.
- Ошибка fetch/readback либо SecretScan имеет отдельный результат импорта в существующем cloud_result/held протоколе [automata.md](../automata.md). Она не оставляет running без исполнителя и не означает успешный Candidate. Повтор импорта читает уже известную terminal session; новый remote job из-за сетевой ошибки не создаётся.

## Инварианты

- Ошибка провайдера, потеря опроса или отсутствие webhook не равны остановке. После configured числа неудачных опросов Attempt может стать lost; сессия становится orphan до подтверждения от провайдера.
- Task cancel фиксирует отмену немедленно. Если у API нет операции остановки, внешний runtime остаётся orphan, его ветки не принимаются, владелец получает уведомление о возможном продолжающемся расходе квоты.
- Отмена, отзыв gen и состояние orphan не освобождают сессионную ёмкость аккаунта. max_live и reserve общие для всех Route с одним account; parked, waiting_input и orphan занимают слот, пока провайдер не подтвердит, что сессия больше не удерживается.
- Квотный Hold появляется только по структурированному ответу (например, HTTP 429 и retry-after). Текст ошибки создаёт Stop reason = provider_hint; он не ставит Hold и не меняет аккаунт.
- Облачный агент недоверенный. Его ветка проходит Betterleaks, локальные обязательные проверки и review; только интегратор может изменить main.
- Local mode допускает явно выбранного облачного исполнителя с настроенным владельцем доступом и предупреждением о фактических правах внешней среды; App/ruleset не являются общим prerequisite. Swarm импортирует результат в свой обычный Candidate/check/review путь и сам не выдаёт cloud adapter токен публикации main. Если проект требует предотвращать прямой внешний push, включается и квалифицируется соответствующая hardened forge-policy; неподтверждённая защита не объявляется работающей. Stage 11 qualifies a repository route only after proving the repository denies direct provider writes to main.
- Copilot uses the Project's existing `git.publication.github_cli` login through the separate forge process. The Runtime stores a digest of the approved forge configuration. The forge child verifies the configured GitHub user and repository IDs before create or readback. GitHub CLI accesses its own login. The adapter supplies no token to Store, Task, logs or the Agent shell. Credentials installed by the provider in the remote environment remain visible to the remote agent. Copilot qualifies the Project's hardened `main` or `pull_request` publication policy before create. After import and a clean scan, the ordinary Candidate journal uses the approved policy. In `pull_request` mode, it publishes the Task-owned branch and PR and retains the separate main Gate and policy check.
- Copilot is a remote Task executor, not a local `swarm launch` harness. Its Owner-approved actor, repository ID, publication base and exact Task marker/readback remain bound through the isolated forge child. Qualification and launch changes must not bypass those checks or create provider tasks against a production repository as a probe.

## Пределы и отказы

- unreachable_polls стартует с 3 как гипотеза настройки, не внешний факт. Remote-сессия заканчивается только по авторитетному terminal state провайдера; предполагаемый или документированный provider hard limit не превращается в локальный Swarm timer.
- При неизвестном state плагин не принимает Candidate и продолжает polling. Только авторитетный provider terminal state завершает удалённую сессию; отсутствие изменения само по себе не является terminal evidence.
- SecretScan finding: Candidate не допускается, результат помещается в карантин, владелец получает уведомление без значения секрета и указание проверить/отозвать затронутый ключ. Удаление remote-ветки — только если это подтверждённая собственная ветка Swarm и пройден gate cleanup; чужая ветка/PR не удаляется автоматически.
- Неоднозначный fetch, потерянный API ответ или отмена без подтверждения остаются unknown/orphan; положительный ответ без OID не считается Candidate.

## Провайдеры и проверенность

| Провайдер | Задача/сообщение | Отмена и результат | Статус |
| --- | --- | --- | --- |
| Jules | Jules API v1alpha: create session, sendMessage, approvePlan; state/output доступны через get/list | Документирован outputs.pullRequest; среди перечисленных методов нет cancel/stop | Alpha API; таблица ниже отражает текущие документированные enum values; live API не запускался |
| GitHub Copilot coding agent | REST Agent Tasks `2026-03-10`, public preview: start/list/get; follow-up через issue/PR comment требует отдельной квалификации | Адаптер возвращает unsupported для cancel; terminal `cancelled` принимается по readback. Task и session содержат ссылки для дальнейшей проверки результата | Документация сверена 2026-12-04. Live create, marker readback, repository policy и OID ещё требуют приёмки |
| Claude Code on the web | CLI запускает cloud session; follow-up через cloud session id | Отмена/terminal state и поиск по marker не подтверждены | Не входит в этап 11 acceptance |
| OpenAI Codex cloud | Codex cloud CLI и OpenAI Agents API — разные интерфейсы. Agents API предоставляет managed Codex harness и sessions API | Agents API документирует input idempotency key, cancellation event, streaming events и immutable session artifacts; Git ref/PR Candidate handoff не квалифицирован | Отдельный потенциальный адаптер; не включать без OID import, auth, recovery и cancellation qualification |
| Cursor / Cloud Agents API | Отдельный потенциальный адаптер; официальный прежний URL перенаправляет на новую документацию Cloud Agents | Версия API, auth, create/readback/cancel и выдача Git OID должны быть закреплены одним согласованным контрактом | Deferred: наличие названия в backlog не означает готовность; не prerequisite первого облачного среза |
| Muse hosting | Нет пользовательского API задачи | — | Не поддерживается; Muse Code local описан в [muse-code.md](muse-code.md) |
| Cloudflare Sandbox | Потенциальный способ запускать local harness удалённо | Жизненный цикл продукта и доставка не проверены | Позже, за пределами этого этапа |

### Предварительная таблица Jules

Это предварительная целевая map по официальной схеме Jules API v1alpha, повторно сверенной 2026-12-01; live API не запускался. API является alpha и может измениться. Схема перечисляет STATE_UNSPECIFIED, QUEUED, PLANNING, AWAITING_PLAN_APPROVAL, **AWAITING_USER_FEEDBACK**, IN_PROGRESS, PAUSED, FAILED и COMPLETED. Прежнее утверждение об отсутствии AWAITING_USER_FEEDBACK неверно. sessions.list возвращает nextPageToken; pageSize ограничен 1–100. Перед подключением закрепить схему установленного адаптера и проверить API.

| Состояние API | Класс | Примечание |
| --- | --- | --- |
| COMPLETED | terminal_ok | Выход ещё нужно импортировать и заморозить как Candidate по OID |
| FAILED | terminal_fail | Candidate не принимается |
| AWAITING_PLAN_APPROVAL | waiting_input | Task held(blocked:owner) |
| AWAITING_USER_FEEDBACK | waiting_input | Task held(blocked:owner); не считать активным ходом без конца и не объявлять completed |
| QUEUED, PLANNING, IN_PROGRESS, PAUSED | active | PAUSED не раскрывает причину; продолжать ограниченный polling, Candidate не принимать |
| STATE_UNSPECIFIED или неизвестное | active + provider_state_unmapped | Не считать сессию завершённой |

Для восстановления Jules create-unknown sessions.list обходит nextPageToken и ищет LaunchMarker в title/prompt. В текущей схеме среди перечисленных методов и полей не найден create idempotency key, поэтому поиск не гарантирует атомарного отсутствия при гонке. Документированный sendMessage принимает prompt и имеет пустой response; receipt/message id или readback по Envelope.id не квалифицированы, поэтому потерянный ответ follow_up не повторяется автоматически. Сессия содержит prompt, sourceContext, state и outputs; документированный output содержит ссылку на Pull Request, но не immutable commit OID.

### Предварительная таблица Copilot REST task API

Это mapping для task state, задокументированных в public preview на 2026-12-04. `idle` остаётся active до terminal evidence.

| Состояние API | Класс | Примечание |
| --- | --- | --- |
| queued, in_progress, idle | active | Продолжать polling; idle сам по себе не допускает Candidate |
| waiting_for_user | waiting_input | Task held(blocked:owner) |
| completed | terminal_ok | Импортировать artifact/PR, проверить и заморозить Candidate по OID |
| failed, timed_out | terminal_fail | Candidate не принимается |
| cancelled | terminal_cancel | Считать отмену подтверждённой только после чтения этого state |

API states queued, in_progress, completed, failed, idle, waiting_for_user, timed_out, cancelled перечислены в официальной документации, но условия перехода между ними не считаются контрактом Swarm. REST endpoints не задают отдельный Envelope.id для task follow-up; comment-based updates не считаются идемпотентными Swarm Delivery без своего receipt/readback.

Start создаёт новую ветку от `main` и запрашивает PR. Первая строка prompt содержит полный LaunchMarker. List по репозиторию даёт task ID, а GET по этому ID возвращает `sessions[].prompt`. Readback ограничивает список страниц и число GET и проверяет первую строку исходного prompt целиком. Пропуск страницы или ответа, отсутствие совпадения или несколько совпадений оставляют эффект unknown. До запуска на стенде предстоит проверить, что GitHub возвращает исходный marker в `sessions[].prompt`.

## Внешние источники и неопределённость

- Claude Code on the web CLI: https://code.claude.com/docs/en/claude-code-on-the-web; источник сверялся 2026-12-01. Маркеры, поиск сессии, terminal state и cancel operation не проверены.
- GitHub Copilot cloud agent API: https://docs.github.com/en/copilot/how-tos/use-copilot-agents/cloud-agent/use-cloud-agent-via-the-api и https://docs.github.com/en/rest/agent-tasks/agent-tasks?apiVersion=2026-03-10; сверено 2026-12-04. Поддерживаются user-to-server credentials (PAT, OAuth app, GitHub App user token). Для create REST reference указывает Copilot Business или Enterprise. Авторизацию на выбранном аккаунте нужно подтвердить вызовом. В установленном GitHub CLI `2.106.0` доступны `agent-task create/list/view`; CLI и публичный REST reference не перечисляют команду отмены. Адаптер вызывает `gh api` с заголовком версии `2026-03-10`, используя `GH_CONFIG_DIR` из принятой Project `git.publication.github_cli` настройки и штатный CLI keyring login. Операция идёт только в отдельном forge process, как и publication. В production не создаётся новая SecretRef или token.
- В `gh 2.106.0` команда `agent-task create` использует Copilot API `/agents/swe/v1/jobs`, а `agent-task list` читает Copilot API `/agents/sessions`. Наблюдение в `agent-task list` подтверждает доступ к Copilot API. Доступ на запись в REST Agent Tasks проверяется отдельным запросом. [Исходник create](https://github.com/cli/cli/blob/v2.106.0/pkg/cmd/agent-task/capi/job.go), [исходник list](https://github.com/cli/cli/blob/v2.106.0/pkg/cmd/agent-task/capi/sessions.go).
- Jules API v1alpha: https://developers.google.com/jules/api/reference/rest/v1alpha/sessions, https://developers.google.com/jules/api/reference/rest/v1alpha/sessions/list и https://developers.google.com/jules/api/reference/rest; сверено 2026-12-01. Текущие state enum, session fields, outputs and pagination описаны выше; live поведение, duplicate-create recovery и фактический PR OID не проверены.
- Cursor: https://cursor.com/docs/cloud-agent/api/endpoints, открыт 2026-12-01; наблюдён redirect на https://docs.grok.com/build/agents-window/cloud-agent/api/endpoints с новым публичным beta v1 и отдельным legacy v0. Смешивать схемы запрещено; адаптер остаётся отложенным до выбора и квалификации одной версии.
- OpenAI Agents API: https://developers.openai.com/api/docs/guides/agents-api/overview, https://developers.openai.com/api/docs/guides/agents-api/architecture, https://developers.openai.com/api/docs/guides/agents-api/sessions и https://developers.openai.com/api/reference/typescript/resources/beta/subresources/agents/subresources/sessions; сверено 2026-12-01. Документация описывает OpenAI-managed Codex harness, durable sessions, input idempotency key, cancellation event, streaming events and immutable session artifacts. Она не определяет для этого проекта Git ref, PR merge base или Candidate OID handoff; это остаётся адаптерным контрактом для квалификации.
- Отсутствие метода в перечисленных документах означает «не найден в проверенной документации», а не универсальное утверждение об отсутствии функции у всех интерфейсов или будущих версий.

## Приёмка

- На выбранном API потерянный ответ create восстанавливается без дубля только после испытания точного поиска по marker с проверкой полноты; при неоднозначном результате повторный create запрещён.
- Отображение состояний сверено с официальной текущей схемой; неизвестное состояние удерживает Candidate, а COMPLETED само по себе не принимается без импорта и OID snapshot результата.
- Provider ветка получает secret scan до review и Candidate checks; Candidate фиксирует OID, а не mutable branch name.
- При отмене без API stop внешняя сессия остаётся занятым orphan слотом до provider terminal confirmation; Task cancel при этом немедленно записана.
- Первый срез квалифицирует один выбранный доступный адаптер с его способом входа и immutable OID; остальные не блокируют его выпуск. Copilot требует своего поддержанного user-token пути, не притворяется совместимым с installation token. Hardened дополнительно доказывает реальные ограничения cloud push; local явно показывает фактические права и не требует App для старта.

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [integrator.md](../integrator.md), [github.md](github.md), [security.md](../security.md), [notify.md](notify.md), [remote-mcp.md](../remote-mcp.md).

**Этап.** [Этап 11: облако и удалённый MCP](../../backlog.md#этап-11-облако-и-удалённый-mcp).

**Донор:** сверить текущие cloud adapter hooks, внешние ветки, provider state parsing, credential resolution и branch cleanup; точные пути старого кода не определяют поля Remote Runtime/Candidate и в целевой схеме остаются только в code-map.toml.

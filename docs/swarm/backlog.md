# Бэклог реализации

Это единственный список статуса реализации. Подготовка документации и порядок открытия этапов — [PLAN.md](PLAN.md), целевая модель — [ARCHITECTURE.md](ARCHITECTURE.md). Галочка означает выполненную реализацию и её фактическую приёмку; переписанный текст этапа её не заменяет.

Этапы идут по порядку. Один самостоятельный пункт — одна ветка и PR; менеджер работает в одном worktree. Каждый срез подключает замену, переносит вызывающих и удаляет старый путь без параллельного владельца состояния. Числа [храповика](tools/ratchet.toml) не растут.

**Перед открытием этапа N.** По актуальному SHA уточнить [code-map.toml](code-map.toml): файлы, вызывающие, конкретные правки и их refs/symbols. Затем `python3 -I docs/swarm/tools/codemap.py --open-stage N`, один независимый аудит и проверка исправлений. Будущие этапы описывают контракты; старые строки кода не являются инструкцией будущему исполнителю.

**Закрытие.** Все пункты отмечены в PR реализации; delete/donor-файлов этого этапа больше нет, вызывающие перенесены. `codemap.py --stage N` перечисляет судьбы и правки, но сам не доказывает отсутствие вызовов методов через динамические типы. Проверяются затронутые сборочные цели и настоящий путь вызова.

## Этап 0. Правила, секреты, опасное

Контекст: [security.md](implementation/security.md), [config.md](implementation/config.md), [antigravity.md](implementation/plugins/antigravity.md), [tools/README.md](tools/README.md), [code-map.toml](code-map.toml).

**Цель.** Убрать чтение секретов харнессов для нужд Swarm и подготовить границы проверки. Клиентский крейт, реестр и запуск desktop — этап 1; рост нативных сессий — этап 7.

Основание — `e251d0da` (#1270, 01.12.2026), решения аудита — [PLAN §15](PLAN.md#15-аудит-этапа-0-на-831c312-обязательные-правки-до-реализации). При изменении этого кода до начала работы обновить ссылки в карте.

- [x] Claude quota: удалить `plugins/claude/src/quota.rs`; убрать `mod quota` (`plugins/claude/src/lib.rs:13`) и `quota_readback` (`capabilities.rs:109–115`). Quota остаётся `unknown`, пока не подключён квалифицированный `rate_limit_event`; `quota.read` в `host.rs:561` отвечает `unsupported`. Сохранить распознавание внешнего маршрута: `EXTERNAL_ROUTE_MARKERS` и `uses_external_route` из удаляемого `quota.rs` перенести в capability внешнего маршрута. Проверка: quota reader больше не запускается, а непустые Claude route-маркеры по-прежнему исключают ложный native auth-hold.
- [x] OpenCode Go: удалить `read_go_legacy`, его вызов и ветку `quota_evidence` (`plugins/opencode/src/quota.rs:37–54`), обещание Go в note; удалить `quota_credential_for` / `quota_credential` и неиспользуемый импорт `BoundedReadError` (`native/auth.rs:43,679–770`). В `capabilities.rs:84` заменить `adhoc_integration` на `Some("opencode")`, удалить мёртвую ветку описания; в desktop `picker.rs:186` заменить подпись «OpenCode Go» на «OpenCode», сохранив native provider/model id и каталог. Console usage через CLI, Console-вход и изоляция профиля сохраняются. Проверка: `opencode-go` получает `unsupported`, сообщение называет только `opencode`, Console по-прежнему доступен, auth export для квоты не вызывается.
- [x] Antigravity: удалить `plugins/antigravity/src/quota.rs`, `mod quota` (`lib.rs:14`), `quota_readback` (`capabilities.rs:57–69`), `KEYRING_TARGET`, `ModelLoginSource::Keyring` и `NativeLoginRevision::Keyring` с вызывающими; `host.rs:239` отвечает `unsupported`. `CredReadW` загружает CredentialBlob даже ради LastWritten, поэтому login revision остаётся unknown до этапа 12/ACP. В обоих путях завершения (`events.rs:977,2660`) текстовое исчерпание квоты даёт `Failure` и `turn.completed.data.provider_hint = {kind: "quota_exhausted", retry_after_ms?, source: "text_warning"}`; задержка берётся из `reset_delay_ms`, при отсутствии поле не записывается. Не создавать `ProviderRestriction` или Hold; роутер не читает hint, общего повтора SEND/provider-switch из hint нет; явные event rules и одно фоновое process wake на turn сохраняют свои ограничения. Обычная native_error остаётся видимой без FailureOrigin::Provider, иначе status projection скроет её без Hold. Startup/maintenance выбирают адаптер по `retired_text_quota_holds`, Store получает harness параметром и не содержит provider-specific веток. До запуска очереди снять только доказанные квотные Hold Antigravity без `retry_after` и unresolved probe; после разрешения старой пробы maintenance повторяет ту же Store-очистку. Проверка: оба завершения согласованы, hint не становится успешным ходом/квотным Hold, keyring не читается; отсутствие любых пользовательских повторов не обещается.
- [x] Отвязать внешний маршрут от квоты: добавить `HarnessCapabilities.external_route` отдельно от `NativeQuotaReadback.route_refusal`, перенести classifiers Claude, Codex, Muse и Antigravity и `None` в общем helper (`crates/eliot-plugin/src/capabilities.rs:26`); удалить `route_refusal` из квотного readback. Переименовать `catalog::external_quota_route` в `catalog::external_route`, сохранив квотную предпроверку (`catalog.rs:911`) и `harness_auth_applies` (`auth_login.rs:170`, `launch_queue.rs:507`). Claude переносит только `uses_external_route` и `EXTERNAL_ROUTE_MARKERS` без изменения набора маркеров. Antigravity сохраняет `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `GOOGLE_APPLICATION_CREDENTIALS`. Classifier работает без `quota_readback` и видит окружение из общего `build_process_environment`, как настоящий запуск и metadata route; частичный `pass_env_values` не является источником истины. Непереданный ambient marker не учитывается. На Windows имена env сверяются без регистра. Проверка: внешний route не получает native auth-hold; Codex proxy и Muse alternate route сохраняют прежние отказы.
- [x] Memory API: в `TextInferenceAdapter` (`crates/eliot-plugin/src/text_inference.rs:20–22`) сохранить одно поле `credentials_file` с именем файла для `metadata()`. Удалить `credential_values`, `credentials_unavailable`, извлечение токенов (`plugins/claude/src/inference.rs:16–18,35`) и вызовы `ensure_private_file` / `read_private_bytes` из этого пути (`router/inference.rs:350–362`). Демон проверяет только metadata непустого обычного файла, не читает содержимое, не проверяет и не меняет его ACL. Сохранить приватный `CLAUDE_CONFIG_DIR` и Windows-only допуск. Replay возвращает сохранённый receipt до metadata. До admission отсутствие файла даёт PowerShell-команду `$env:CLAUDE_CONFIG_DIR='<data-root>\inference-native'; claude auth login` с удвоенными апострофами пути. Пустой файл, каталог и прочие metadata errors получают отдельный отказ. Наличие файла не доказывает авторизацию; ошибка CLI сохраняет `InferenceState::Unknown`, отдельная auth-классификация истёкшего входа не обещается.
- [x] Payload Memory API до admission: отказ только по точному вхождению известных значений секретов (`contains_value`) или полному провайдерскому префиксу с телом ключа (`sk-ant-`, `sk-or-v1-`, `gh[pousr]_`, `github_pat_`), с прежними минимальными длинами тела. Проверяются JSON-ключи и значения всего payload, в том числе формы `sk-ant-oat-*` / `sk-ant-ort-*`. Слова `password` / `token`, `token=...` и `Authorization: Bearer` сами по себе не блокируют запрос; эвристики `TEXT` остаются только в redaction журналов/диагностики. Отказ — `secret_in_payload`, без значения секрета в сообщении.
- [x] Конфиг маршрутов без `quota_readback`: при загрузке отклонять `quota_unknown = "hold"` и явно заданный `quota_reserve_percent` с объяснением недоступного чтения квоты и указанием удалить неподдерживаемые поля. Явный reserve=0 также отклоняется; значение по умолчанию (`admit` и резерв) не считается явным, сохранение конфигурации не должно делать его явным. Старые frozen snapshots у точно известного no-readback харнесса не применяют квотную политику и не вызывают quota.read, в том числе в inherited fallback; сами snapshots не переписываются. Проверить загрузку файла и конфигурацию через owner API/overlay. На этапе 2 эти настройки заменяются явным резервом аккаунта, а не восстанавливают чтение credentials.
- [x] Удалить `quota::read` и `quota::read_json` (`crates/eliot-plugin/src/quota.rs:69,83`), зависимость `reqwest` из `crates/eliot-plugin/Cargo.toml` и запись зависимости пакета в lockfile. Удалить `windows_credential_last_written` / `windows_credential_json` (:187–237) и feature `Win32_Security_Credentials` после переноса вызывающих. `has_nonempty_env_marker` и общий разбор квот остаются. Проверка: нет callers удалённых helpers, HTTP-клиент с bearer-токеном не остаётся в общем plugin crate; reqwest других пакетов не удаляется.
- [x] Удалить неиспользуемый rusqlite из dev-dependencies `crates/eliot-daemon/Cargo.toml:57` и точное исключение в ratchet.toml. Проверка: `deps.py .` не показывает это ребро, затронутый пакет собирается; rusqlite не добавляется в другие крейты.
- [x] AGENTS.md направляет к целевой архитектуре, карте и одному списку статуса.
- [x] Architecture workflow запускает deps, scc, check и codemap с текущими порогами.
- [x] Состав циклов проверяется по baseline, а не только максимальному размеру: смена участника не прячется под тем же числом. Источник — `docs/swarm/tools/scc.py` и `ratchet.toml`; новый участник или слияние циклов отклоняются сравнением множеств; исчезнувшее исключение удаляется. Комментарии и литералы не образуют рёбер; первоначальный состав сверяется с исходниками base SHA тем же анализатором.
- [x] Владелец архитектурных CLI: доработать `docs/swarm/tools/deps.py` по уже описанному контракту tools/README: разрешать `package` alias и `workspace = true` до проверки реальных имён, учитывать все cfg и dev-rusqlite, выдавать ошибку для невалидного manifest/member. Приёмка: вывод на актуальном workspace согласован с Cargo.toml; дубли одного ребра не множатся. Новые fixtures/suites отложены.

**Ограничения.** Существующие тесты не менять и не удалять ради результата; новые unit/property/integration suites и их запуск отложены до готовности продукта. Критерии сценариев задают поведение, не требуют фиктивного harness. Регистрация capabilities остаётся однократной. Контракты архитектурных CLI уже описаны в tools/README; отдельной задачи «описать» больше нет.

**Что появляется.** Отслеживание наличия входа только через metadata файлов; для Antigravity до ACP — unknown. Честное unsupported для неквалифицированных квот, отдельная capability внешнего маршрута, Failure с диагностическим `provider_hint` без квотного Hold, раздельные правила отказа payload и redaction, проверка конфигурации и состава циклов.

**Что удаляется.** Описанные чтения, мёртвые вызывающие и общий HTTP-reader; список — `python3 -I docs/swarm/tools/codemap.py --stage 0`. Резерв подписки не работает для харнессов без чтения квоты до явного резерва аккаунта на этапе 2; конфиг не должен обещать обратное. Изоляционный перенос входа OpenCode остаётся названным исключением до этапа 10. История отменённых решений не стирается.

**Критерии приёмки.** В коде нет перечисленных чтений содержимого входа/keyring для квоты и inference; callbacks, capability и host согласованы; Console и metadata-проверки сохранены. `codemap.py --open-stage 0` выполняется перед началом; при закрытии `codemap.py`, `check.py docs/swarm/implementation/automata.md` и ratchet.py возвращают 0; `cargo fmt --check` и минимальный Clippy затронутых пакетов проходят. Изменённые Windows-пути требуют Windows Clippy (`--target x86_64-pc-windows-gnu` с установленной целью либо ручной Rust workflow на windows-latest); Linux-компиляция этого не заменяет. Выполненные команды и ограничения записываются в PR. Сценарий [5](implementation/scenarios.md).

**Зависимости.** Подготовленная карта этапа 0; исходники актуальной версии, без необходимости eliot-client или Task runtime.

**На реальной машине — ещё не проверено.** Windows Memory API с приватным входом, доступность установленного CLI и квотные ответы. Antigravity keyring для входа Swarm не читает; квотные значения keyring больше не проверяются. Эти проверки нельзя закрыть чтением Rust-кода на Linux.

## Этап 1. Узкий реестр

Контекст: [cli-mcp.md](implementation/cli-mcp.md), [core.md](implementation/core.md), [store.md](implementation/store.md).

**Цель.** Один реестр операций и одна клиентская граница для CLI, MCP и Fluent.

**Что появляется.** eliot-client, Checked/METHODS/ErrorCode в eliot-core, типизированные запросы/ответы, principals и remote-флаг, диспетчер и два MCP-инструмента; реестр владельцев таблиц.

- [x] Перенести RPC, клиентское чтение каталога данных, caller identity checks, bounded startup-failure reading, process liveness и платформенные process-start helpers в eliot-client; daemon создаёт каталог/ACL и держит lock/listener. Сохранить redaction startup diagnostics. Общий auto-start, явный старт и операторские команды используют одни клиентские функции; CLI передаёт точный путь собственного swarm, desktop — соседнего swarm, а не собственного UI executable. Два первых запуска дают один демон.
- [x] Перевести desktop, CLI и MCP на eliot-client; desktop не открывает Store, не запускает сервер внутри UI и не зависит от daemon/бинарного крейта. Явный перезапуск desktop остаётся stop → start. Все core DTO validators, достижимые клиентом, проверяют wire shape без глобальной регистрации; adapter inventory membership проверяется daemon-side. Неявная adapter-зависимость из core helper не должна паниковать в desktop.
- [x] Дополнить существующий read-only harness inventory data-only UI projection, сформированной daemon из каждого зарегистрированного adapter declaration: profile field choices, native-subagent policy, catalogue-provider strategy, native login/probe availability. Это единственный источник UI vocabulary; не вводить вторую vendor table. eliot-client кеширует projection по `(canonical_data_dir, DaemonInfo.boot_id, DaemonInfo.pid, DaemonInfo.process_birth, protocol_version)`; `boot_id` отдельно не служит идентификатором перезапуска. Отсутствующая/несовместимая projection делает недоступным только соответствующий UI control, без permissive default и без отказа всего проекта.
- [x] Сохранить native auth в интерактивном сеансе владельца через typed sibling helper и generic prepared-console API по [cli-mcp.md](implementation/cli-mcp.md#проекция-возможностей-desktop-и-native-auth). Версия проверяется до эффекта; helper не auto-start-ит daemon. Existing poll/claim/report, точная attempt/revision binding и Prepared receipt-before-start сохраняются без plugin deps в client.
- [x] Объявлять операцию один раз: schema, mutates, principals, remote, deadline, handler. Генерировать диспетчер, проверку ролей и MCP; CLI-грамматику и UX оставить ручными. Держать query «является ли метод мутацией с caller-retained id» рядом с METHODS в core, производно от mutation flag и request schema `id`; все callers используют этот query, отдельного списка нет.
- [x] Сохранить строки ErrorCode на проводе и предметную валидацию; перенести общие Checked вместе с реализациями для общих DTO. Инвентаризировать динамические коды по источникам; именованные собственные варианты и decode-only Unrecognized определены в cli-mcp.md, старые ошибки не переименовываются.
- [x] При переносе CLI выполнить [контракт консоли и автоматизации](implementation/cli-mcp.md#cli-для-консоли-и-автоматизации): единый fallible renderer, прежние success DTO/exit codes, JSONL stderr с id до отправки, bounded argv/file/stdin, completion из clap и локальные help/version без data-dir/демона. Unknown эффект сверять по тому же id в общем deadline; закрытие pipe или клиентского ожидания не отменяет Task. Windows/Linux shell-пути и скорость запуска квалифицируются отдельно; внешний CLI extension не блокирует этот срез.
- [x] Создать store-owners.toml из живой схемы, DML и daemon callers; формат/начальная фиксация/сравнение точных исключений определены в tools/README.md. Подключить проверку к ratchet: после первой фиксации пары legacy-writer только сокращаются, новые таблицы имеют одного owner. Это инвентаризация и граница API, не переписывание Store на этапе 1. Ограничить порождение процессов разрешёнными портами и локальными expect с reason.

**Что удаляется.** Дублирующиеся каталоги/проверки ролей и клиентский код внутри демона; прямые серверные зависимости desktop. Перечень по текущему коду: `python3 -I docs/swarm/tools/codemap.py --stage 1`.

**Критерии приёмки.** Новая операция одной записью доступна в RPC/MCP; запрещённый principal отвергнут до handler. Все desktop validators проходят без plugin registration; UI capabilities приходят из harness inventory, кешируются с границей полной daemon identity/protocol, а отсутствующие поля отключают только зависимый control. Native-auth helper имеет версионированные request/response и один bounded sibling process без daemon auto-start; сохраняются Owner session и Prepared receipt-before-start без второго daemon RPC. CLI startup/operator callers используют eliot-client; query для idempotency выводится из METHODS/schema. Два запуска на пустом каталоге оставляют один демон; закрытие desktop его не убивает. Граф внутренних зависимостей соответствует GRAPH. Сценарии 12, 17, 21. Подробности сценариев — [scenarios.md](implementation/scenarios.md); проверки документации не заменяют эти наблюдения.

**Зависимости.** Этап 0. Эти контракты нужны последующим переходам Task.

**На реальной машине.** Windows named pipe, владельцы/ACL и UI-перезапуск; Linux socket/lock; минимальная сборка платформенных целей. CLI: пустой вызов/help без доступного data-dir; одинаковое тело через argv/file/stdin с оговорённым BOM и без нормализации CRLF; parse error с префиксом `swarm --json`; экранирование внешних управляющих символов; раздельные stdout/stderr; отказ записи id до RPC и pipe, закрытый после отправки мутации; потерянный ACK с readback того же id; Ctrl-C ожидания без отмены Task. Матрица shell и условия замера запуска — cli-mcp.md. Это приёмка реализации, не выполненные прогоны и не требование нового тестового framework.

## Этап 2. Task и Attempt для брифа папки

Контекст: [store.md](implementation/store.md), [automata.md](implementation/automata.md), [daemon.md](implementation/daemon.md), [task-controller.md](implementation/task-controller.md), [routing.md](implementation/routing.md).

**Цель.** Только автоматический folder brief становится долговечной Task с одним исполнителем и восстановимым запуском; project-manager lease/claim остаётся отдельным контрактом.

**Что появляется.** tasks, task_attempts, task_admissions и export_pending; Task reducer, ClaimFacts, task.create/edit и атомарный claim; начальные определения `workflow.toml` и `routes.toml` с зафиксированными ревизиями; маршрутные Hold, которые claim умеет читать; минимальная qualification/doctor выбранного route до первого claim. Поля и переходы — automata.

Base — `7fa50ca0c` (2026-12-02); the stage 2 code map is checked against it. First harness: Codex, minimum version 0.172.0.

- [x] **Separate legacy binding reads.** Move the current Agent-generation list and section reads from `task.*` to `binding.list` and `binding.get` in the METHODS registry, with CLI, MCP and desktop callers in the same PR; `task.*` keeps no legacy meaning. Authorization, exact binding selection, revision/digest checks and paging are preserved. Needs: nothing.
- [x] **Commit and export Task definitions.** Add the Store owner of `tasks`, `task_admissions` and `export_pending` and wire `task.create`, edit of a `ready` Task, and Task list/get. One transaction saves the full request, criteria, scope, constraints, revision sources, admission receipt and the parented export intent; depends cycles are refused. The Git exporter publishes after COMMIT by the rule in [store.md](implementation/store.md#work-truthgit) and restarts from `export_pending`; reads serve the Store snapshot while Git lags. The worktree copy of task.md is one-way. Needs: item 1.
- [x] **Accepted workflow, route, Account and Hold definitions.** Load and validate the minimum `workflow.toml` and `routes.toml` before the first claim; Store issues `workflow_rev` and `routes_rev`, and without a valid definition no launch is accepted. Migrate legacy accounts by explicit mapping ([routing.md](implementation/routing.md#hold-и-квота)): same-named accounts of different harnesses are not merged; retained reservations and Holds move in one transaction. Unresolved probes keep their original scope and command fence through settlement. One Store capacity API serves Task claim and retained Agent launch/resume: an Attempt and its Runtime are one slot, an accepted reservation survives a lowered limit, a released local slot is reserved again before resume. Hold scope is a qualified Account or the selected route; one 429 does not prove an Account-wide limit. Superseded configuration writes for migrated identities are removed. Needs: nothing.
- [x] **Qualify the selected route.** Before the first claim run a minimal doctor of the explicitly selected local route only. The first harness is Codex, minimum version 0.172.0; mandatory capabilities are those the stage 2 launch path calls: start with an explicit environment, structured turn completion, stop, and readback of a started session by its id. Credential-route applicability is decided without reading the secret. The result and refusal reason are stored and bound to the route id and its qualification-relevant fields (harness, model, account, non-secret credential route selector), the resolved executable identity and version, and the accepted ProcessProfile revision; an unrelated route edit leaves it valid; claim and dispatch check that binding, and a changed identity is requalified automatically before the next claim. An unqualified route is not launched and not switched silently. The full inventory of all harnesses stays in stage 12. Needs: item 3.
- [x] **Claim and start a Task with recoverable custody.** Claim of a stored Task goes through the pure reducer (ClaimFacts) and checks current dependencies, scope overlap, budget, account capacity, Holds and queue pressure in one IMMEDIATE transaction. It pins `workflow_rev` and the immutable route_binding and creates Attempt/gen, the attempts_left reserve, the claim deadline and the start command under `CommandScope { op_id, task, rev, gen, attempt_id }`, validated before the command and outbox are written. An already reserved start and resume of a spent Attempt take no further attempt. After COMMIT the dispatcher prepares the Workspace and starts the process with only the explicit clean environment, by stable op_id/attempt_id; a retry creates no second process. Start custody, restart recovery and claim TTL follow [daemon.md](implementation/daemon.md#захват-задачи): a late launch for a revoked assignment is refused and gets a stop intent. Before the stage 6 runtime, adoption of a live recorded process after a daemon restart is stop, proven exit and resume of the same Attempt's native session; live control handoff across a daemon exit arrives with the stage 6 runtime. A refused automatic claim is stored and visible with its reason ([task-controller.md](implementation/task-controller.md#запуск-task)). Needs: items 2, 3, 4.
- [x] **Edit during claim.** `task.edit` of a claimed Task replaces a provably unsent start with a new op_id of the same Attempt/gen without extending the deadline; a sending/unknown start is first reconciled by its original op_id, and a found Runtime gets the current rev at a safe boundary or a stop after the timeout. Reservations are kept; a widened scope is checked against other writers in the same transaction ([automata.md](implementation/automata.md#правка-во-время-claim)). Needs: item 5.
Moved to stage 4 (2026-12-02): the folder automation switch, which also needs the stage 4 integrator for change briefs. Stage 2 has no Task completion, so switching here would leave every new folder Task running after its first turn until a manual cancel, while the current path still completes and continues these briefs.
- [x] **Export the reducer table.** Generate the transition table from the reducer used by admission and compare it with automata.md in the architecture check; literal equality of rows is not claimed as proof of the semantics of conditions. Needs: item 6.

**Что удаляется.** Старое назначение именно брифа папки; прочие немигрированные входы продолжают работать до этапа 7, не создавая параллельную Task для того же поручения. Перечень по текущему коду: `python3 -I docs/swarm/tools/codemap.py --stage 2`.

**Критерии приёмки.** Два claim одной Task дают одного executor; изменённый повтор — id_conflict. Сбой после COMMIT до запуска/экспорта восстанавливает то же намерение и ревизию. Claim TTL не выдаёт живой Workspace повторно. Сценарии 1, 7, 12, 16, 26. Подробности сценариев — [scenarios.md](implementation/scenarios.md); проверки документации не заменяют эти наблюдения.

Project-manager `ProjectAssignment` claim/lease и локальный transfer не переписываются как folder assignment; миграция этапа касается только folder brief automation и её собственного Store admission.

**Зависимости.** Этап 1; чистый reducer, единый API и владельцы Store. Поля `workflow_rev`, `route_id`, Hold и минимальный `CommandScope` определены здесь, до первого их использования.

**На реальной машине.** Настоящий запуск первого харнесса и два одновременных клиента; без GitHub. До этапа 6 транспорт может быть промежуточным, но не ослабляет admission/fencing.

## Этап 3. Task controller для этого сценария

Контекст: [task-controller.md](implementation/task-controller.md), [automata.md](implementation/automata.md), [config.md](implementation/config.md), [routing.md](implementation/routing.md), [cli-mcp.md](implementation/cli-mcp.md).

**Цель.** Один controller ведёт Task от работы до проверенного кандидата и восстановления после отказа.

**Что появляется.** Candidate, Stop, Verdict analysis, автоматические Gate; детектор F/K, typed blocked, бюджет, control.log, обычное goal manager planning/replanning и ограниченные дочерние Task.

Base — `be02555c7` with the stage 3 code map refreshed (2026-12-02). Items are PR-sized; contract gaps found by the opening audit are decided in the item that meets them and fixed in its contract file in the same PR.

- [x] **Wake and recover the controller.** Run the controller by Event/wake and nearest deadlines keyed by Task, extending the stage 2 scheduler; a lost wake is recovered from Store. On startup or a missed wake, rebuild work from Store and resume the existing scoped dispatch and readback path. Needs: nothing.
- [x] **Admit authenticated Attempt facts.** Admit every runtime command and event by `CommandScope`: check `task/rev/gen/attempt_id` against the current Store before the reducer; stale `done`, `note`, `blocked` and provider outcomes do not change the Task. This is an input check, not trust in payload fields. The current Codex Attempt gets an authenticated Task command path (a scoped Attempt credential delivered in its explicit environment at start) and a committed source for turn, tool, provider and usage facts before the first turn; late effect receipts settle against their original scope only. Needs: item 1.
- [x] **Journal owner controls.** Save owner commands in control.log before the reply or effect; the command transaction records the pending-log obligation, boot drains it in Store order, and dependent dispatch waits for the durable log boundary. After restore from backup, replay before dispatch only with a proven complete and ordered tail. Child budget and scope are not widened; cancel does not free a live Workspace. Needs: item 1.
- [x] **Never stop silently.** Every entry into held and every Hold creates an Envelope to the owner with the reason, the next automatic step and the action needed; until stage 7 it goes to the current owner inbox and the pending list is readable from the CLI. A Hold without `until` is lifted by a probe or a trial turn with a growing interval; a Task-only Hold has a persisted probe binding (Hold, Task, Attempt), and an unknown probe outcome is settled before another probe; consecutive failed turns without a structural class set a route breaker Hold; only a new login waits for the owner. Needs: item 2.
- [ ] **Charge every role and extend budget.** Charge attempts, wall and USD for all roles without reset on resume, generation or split; an unknown price is not zero and an unknown charge keeps its reservation. Extend only by allowed portions; an accepted manager plan adds a child portion per new child; after `max_auto_extends` the owner approves the `budget_extend` Gate with a stage 3 CLI command and readback (fix the Gate rollout paragraph of automata.md that says only cancel before stage 7). Needs: items 2-4.
- [x] **Verify done and continue after checks.** Accept `done` only from the current Attempt and run Swarm's own checks: a change without a diff is false_done; a report keeps its artifact; before stage 4 `no_change` is explicitly unsupported because it requires review. The check runner is the single Store writer of CheckRun from this stage (the stage 4 integrator uses the same writer); the frozen subject, the durable check intent and the park request are recorded before effects so recovery settles or re-arms the same work. Actionable findings go back through scoped continuation. Needs: items 2, 4, 5.
- [x] **Detect stagnation and dispatch analysis.** Implement F/K and the counter table of automata.md: unknown is not progress; F/K is frozen at the end of a turn before the next admitted turn, and an unrecoverable boundary records an incomplete observation; one steer after 15 finished turns without progress, the next failure goes to analysis. Entry into analysis saves the subject, requests park and notifies the owner in one transaction, and role admission is woken by the custody or capacity release that frees a slot. The analyst route follows the independence rule of routing.md and its level is recorded in Attempt and Verdict. The repeat-failure and tool-incident donors are retired with their callers. Needs: items 4-6.
- [ ] **Admit bounded manager Attempts.** An ordinary goal gets a bounded manager Attempt for planning and replanning by controller assignment: at goal creation, after its acceptance is rejected and after a child is cancelled; the explicit `task.manager.start` stays an owner command. This is not an analyst split. The manager is admitted under the same Attempt and budget limits and explicit Gates; no fake Task or analyst Attempt only for planning. Needs: items 2, 4, 5, 7.
- [ ] **Apply plans and accept aggregate results.** The manager first reads the Task and goal and forms a plan; after the manager Attempt finishes or stops and drains, the child plan, allocations and export intents are applied atomically under the proposal id. The parent keeps `mode=aggregate` and a report result or `held(children)`; children stay separate Tasks; all roles spend the common parent budget. The parent wakes from committed child outcomes, replans after a cancellation or rejection, and its aggregate report is reviewed independently against the original request. Needs: items 6-8.

**Что удаляется.** Nothing of the folder-brief path yet: its continuation and completion timers are removed with the folder switch at the end of stage 4. Перечень по текущему коду: `python3 -I docs/swarm/tools/codemap.py --stage 3`.

**Критерии приёмки.** Дважды ложное done даёт разбор с фактом отказа; пропущенный Event не теряет задачу; resume не сбрасывает бюджет/счётчики. Исчерпанный бюджет после допустимых продлений сохраняет held(budget). Цель из десяти исправных детей доходит до приёмки без владельца; отклонённая приёмка и отменённый ребёнок сами возвращают цель менеджеру. Ни один вход в held и ни один Hold не остаётся без Envelope владельцу; Hold без срока снимается пробой без его участия. Goal manager planning/replanning — bounded Attempt под общим parent budget; завершённый child plan создаётся атомарно после drain менеджера, а root агрегирует report либо held(children). Сценарии 4, 6, 9–11, 22, 24–26. Подробности сценариев — [scenarios.md](implementation/scenarios.md); проверки документации не заменяют эти наблюдения.

**Зависимости.** Этап 2. Контроллер потребляет закреплённые route/workflow revisions и минимальный CommandScope. До этапа 4 review=false, но нет обхода проверок; исчерпанный бюджет не снимается скрытым авто-продлением: после max_auto_extends решает владелец командой approve Gate budget_extend, общий inbox остальных Gate — этап 7.

**На реальной машине.** Реальные turn/tool события первого харнесса, дедлайны и независимая модель разбора; до этапа 6 CPU-сигнал не объявляется доступным.

## Этап 4. Кандидат и журнал интегратора

Контекст: [integrator.md](implementation/integrator.md), [automata.md](implementation/automata.md), [task-controller.md](implementation/task-controller.md), [daemon.md](implementation/daemon.md).

**Цель.** Проверенный результат проходит последовательную очередь и переживает потерянный ответ публикации.

**Что появляется.** Неизменяемый Candidate, CheckRun, review Verdict с author_attempt_id, IntegrationStep и доказательство по new_oid шага.

Base — `cea5939e6` with the stage 4 code map refreshed in #1323 (2026-12-03). Items are PR-sized; the opening audit decisions are written into the item that meets them and into its contract file in the same PR.

- [x] **Bind secret scans and checks to frozen inputs.** Betterleaks v2 scans before review, analysis and before any commit leaves the machine. The scan and check key includes tree, base, command and environment and reuses the Stage 3 CheckRun writer. The scan also binds the exact Betterleaks version and effective rules from the frozen base. The final push transaction requires the exact scan receipt for the outgoing commit range, including after a rebase or squash (integrator.md, automata.md push_main row). Each step kind reconciles unknown outcomes with its own source. Needs: Stage 3.
- [ ] **Assign independent review after green checks.** Review follows the routing independence rule and records the level; a late answer of a revoked reviewer is refused; `no_change` always goes through review. Review admission, stale Verdict fencing and stop intents use the shared role admission of stage 3. Needs: stage 3.
- [x] **Journal preparation and conditional publication through origin readback.** Record planned/sending before the effect with base, tree, old_oid, new_oid and admissions; before `sending` record the full outgoing identity and the sender custody intent. Before sending main, locally prove `old_oid` is an ancestor of `new_oid` with `git merge-base --is-ancestor <old_oid> <new_oid>`, then use the server-enforced expected-old `--force-with-lease=refs/heads/main:<old_oid>`; this permits only a fast-forward, and a different server tip is `lease_lost`. After squash, prove reachability of the exact sent new_oid, not the executor's original commit. After a crash or lost reply, settle by origin readback: if the exact sent new_oid is reachable from origin/main, the step is published even if main has since advanced; if origin/main is still at old_oid, the sender is gone and no original request can still apply, the step is not_sent; otherwise it stays unknown with an owner Envelope. Needs: items 1 and 2.
- [x] **Serialize FIFO, rebuild on a moved base, settle deferred controls.** One integration queue per repository; a moved base requires rebuild and checks, recording the prepared tree and its check intent in one transaction so recovery selects `step_rebased` or `step_cancelled` from the settled CheckRun. An edit removes the admission; an accepted Verdict carries to a clean rebuild with the same patch-id, re-review only for a changed patch. A proven `not_sent` while integrating returns the Candidate to a fresh planned step at the head of the queue with its ticket kept and a bounded retry count, then `held(integration_failed)` with an owner Envelope. During `sending` one complete edit is kept as pending_edit_id and a second different command is refused explicitly; after a proven merge, cancel suppresses the follow-up and keeps the published result. Needs: item 3.
- [x] **Bound review and integration waits per repository.** Review and integration waits are bounded; an unreachable remote stops that repository's queue, not independent work; every wait has an owner Envelope with the next automatic step. Needs: item 3.
- [x] **Validate folder definitions and retirement compatibility.** Before the folder switch, validate every configured folder definition and map each legacy Goal check and completion action to committed Task evidence; a configuration that cannot be mapped blocks the switch visibly. Folder intake stays on the legacy path in this item. Needs: stage 3.
- [x] **Switch folder automation to Task** (moved from stage 2 via stage 3; lands last in this stage). Scheduled and manual (`timer.run`) folder ingestion move together onto one source admission: one (assignment key, brief) is one Task, so both paths and repeated ticks converge on the same `task.create` receipt. The transaction that admits the Task also records the timer cursor advance or the manual `timer.run` receipt, so a retried run cannot select the next brief. Migration imports the existing (assignment key, brief) dedupe records as admitted sources, keeps the legacy floor as a selection guard (explicit Owner inclusion of an older, never admitted brief still works), and reconciles open or unknown timer outcomes by readback before any new admission; the owner check and the stable-file or `.ready` evidence are kept. The folder-specific Agent launch writer and its wait projection for new work are removed; timer readback, owner waits and desktop views read Task state. Agents launched before the switch keep their custody and drain on the old readers. It lands after the stage 3 controller and this stage's integrator, because a checked change reaches its terminal state only through integration; it needs terminal evidence, checks, continuation and retirement for every supported folder definition. Each legacy Goal check and completion action maps to committed Task evidence, unsupported configurations block the switch visibly, and the old cursor drains without replaying actions for newly admitted Tasks. Manual desktop launches (Project, selected Folder, No project chat, Queue it) keep Agent launch and LaunchQueue, so no step that completes or continues a folder brief today stops; until then folder briefs stay on the current path. At the switch a recorded cutover fence removes admission authority from in-flight legacy timers, so a crash at the switch cannot admit the same brief twice or strand its retirement. Needs: items 3-6.

**Что удаляется.** Прежние независимые доказательства готовности и публикации мигрированной задачи; трейлер не используется как доказательство merge. Перечень по текущему коду: `python3 -I docs/swarm/tools/codemap.py --stage 4`.

**Критерии приёмки.** 10 последовательных интеграций; прерывание до/после sending и после ответа не создаёт дубль. Проверяется squash с отличным исходным SHA и продвижение main следующей задачей. Красные/пропущенные проверки и секретная канарейка не проходят. Сценарии 3, 8, 13–17, 26. Подробности сценариев — [scenarios.md](implementation/scenarios.md); проверки документации не заменяют эти наблюдения.

**Зависимости.** Этап 3; ревью, очередь и outbox опираются на согласованные автоматы.

**На реальной машине.** Локальный bare remote и настоящий Git; инъекции сбоев процесса. Трейлерный прототип не закрывает эти критерии.

## Этап 5. Публикация и проверки

Context — [integrator.md](implementation/integrator.md), [plugins/github.md](implementation/plugins/github.md), [plugins/checks.md](implementation/plugins/checks.md), [security.md](implementation/security.md).

**Цель.** Carry an admitted Task through checks to a verified update of main. Give each wait a durable reason, a next automatic action and the owner action, if any. Keep the ordinary owner session and local bare remotes usable.

**Что появляется.** Selected target qualification, a shared bounded check runner, exact forge receipts and Workspace cleanup.

Base — `c117d5cdec736e77ae33b950042b2b5a51cef795`, 2026-12-03.
Open alongside earlier stages.

- [x] **Qualify and publish to the selected Git target.** Extend the Stage 4 Task sender and its isolated Git child. A bounded, nonmutating doctor checks the registered repository, selected endpoint/ref, transport and explicitly approved credential/helper identity. Read access does not prove write permission. Bind the result to the selected configuration, requalify changed inputs, and recheck the binding before sending. In the existing Store transaction, require current Candidate, policy and Gate evidence, exact check and scan receipts, and frozen endpoint/ref/old_oid/new_oid before committing `sending`. Keep the ancestry proof and server-enforced expected-old lease. Prefer bounded probes and requalification for recoverable faults. Expose configuration, authorization and owner-Gate waits with their actual reasons. Keep origin ancestry readback and pending-control settlement. An unchanged network ref after a started sender remains unknown without proof that the remote request can no longer apply.
  Needs: the merged Stage 4 Task publication path.
- [ ] **Use one bounded runner for both Task check phases.** Move initial verification and integration rebuild onto the same local execution path and existing CheckRun owner. Run the accepted command on the frozen checkout with the bound allowlisted environment and isolated temporary resources. Persist bounded, redacted output evidence, deadline and result for the exact run. Unsupported evidence, missing results, truncation and custody loss keep the Gate closed. Cancel superseded work, read its receipt on restart and continue or re-arm only after the original writer is settled. Require check-specific evidence where the policy expects it. Keep the empty required-set review rule.
  Needs: the existing Stage 3 verification and Stage 4 rebuild paths.
- [x] **Move retained check callers to the shared runner.** Move local `git.integrate` policy checks and the Agent Goal/project check worker with its launch validation, Workspace locks, cancellation and restore callers. Preserve exact completion, edit and review provenance, retained check obligations and owner diagnostics. Use the common process runner while preserving legacy receipts for those callers. Delete the old router check module after moving all callers.
  Needs: item 2.
- [ ] **Publish an owned branch and optional PR through the same journal.** For configured GitHub publication, send only the frozen, scanned outgoing OID to the approved head ref using its own Gate/Step and expected-old lease. Record explicit PR create or update intent before the API call. Reconcile by repo, head/base, OID, operation marker and Candidate digest, retaining the native PR id. A conflicting receipt or unproven absence stays visible with bounded readback and pending controls held. A PR receipt leaves the Task eligible for the remaining checks and main push only.
  Needs: item 1.
- [x] **Gate main on configured external CI.** After publishing the prepared OID, fetch check runs or commit statuses by repository and exact OID. Match the required identity, workflow policy and expected producer where configured, and persist CI evidence through the CheckRun owner. Missing, pending and unreadable results trigger bounded probes with an owner Envelope. If the deadline expires, persist the wait reason and next recovery action. Red returns actionable findings. A moved base or different outgoing OID requires fresh evidence and admission. The existing main Step still requires its local checks and exact scan receipt.
  Needs: items 2 and 4.
- [x] **Clean up terminal Task Workspaces.** After `done` or `cancelled`, journal cleanup under its own Gate and Workspace custody. Preserve unmerged work under a verified archive ref before deletion. Check the Workspace identity, owned path/ref and absence of live or unknown writers at the effect boundary. Reconcile from Workspace and Git refs. An unresolved cleanup remains visible and preserves the archive or quarantine. Terminal Task state and the publication FIFO stay settled.
  Needs: the merged Stage 4 Task settlement and the existing Workspace custody path.
- [x] **Qualify an explicitly selected hardened GitHub route.** Check the actual credential and selected restrictions, including the applicable rules and bypass actors when required. Scope any App installation token to the selected repository and required permissions inside the forge process. Require evidence for requested OS and network capabilities. A route that requires a server-side PR merge or merge queue without the exact expected-old/OID guarantee is unsupported by this sender. Record the reason and recovery action for that route.
  Needs: item 1 and the configured capabilities of the selected profile.

**Что удаляется.** The Task route takes only Candidate and IntegrationStep input. The legacy dirty-worktree publisher and its rule/desktop writers retire with their callers in Stage 7. Use `python -I docs/swarm/tools/codemap.py --open-stage 5` for the current cutover map.

**Критерии приёмки.** Walk [scenarios 3, 8, 14, 17, 19, 33, 35–36 and 40](implementation/scenarios.md). Verify ordinary publication, exact check and scan evidence, losing a reply while main advances, changed base and policy, and independent repositories making progress. For configured GitHub paths, verify lost PR replies, stale or missing checks, and incomplete hardened qualification. Only exact main evidence completes a change Task.

**Зависимости.** The merged Stage 4 scan, review, journal, FIFO, rebuild and bounded-wait paths supply the publication baseline. Stage 4 item 7 runs independently. The legacy Agent Goal and rule pipeline serves its existing callers through their Stage 7 migration.

**На реальной машине.** Use an ordinary Windows/Linux owner session with a bare remote and a configured network remote. Exercise actual process interruption and lost replies. Qualify configured GitHub credentials and hardened capabilities on the selected deployment. The stage opening is a source and contract review.

## Этап 6. Runtime агента и служба ОС

Context — [runtime.md](implementation/runtime.md), [daemon.md](implementation/daemon.md), [plugins/README.md](implementation/plugins/README.md), [plugins/codex.md](implementation/plugins/codex.md), [plugins/notify.md](implementation/plugins/notify.md).

**Цель.** Keep a Task Attempt and an ordinary chat alive across a daemon restart. After Runtime death, resume the same native session only when prior custody and pending effects are settled. Show the owner what is waiting, what will be retried and what needs their action.

**Что появляется.** A detached Runtime and bounded journal for both immutable ExecutionScopes, qualified Windows and Linux custody, and restart-failure reporting. Ordinary chat keeps its AgentGeneration and native workflow.

Base — `1031f211d81ac2a779f17085f55e3a1cec9d8ebe`, 2026-12-03.
Open alongside earlier stages.

- [x] **Freeze and qualify the harness launch profile.** Extend the accepted route and existing doctor with executable identity, launch/resume capabilities and a per-adapter ProcessProfile. Resolve only selected SecretRefs into the child that needs them. Keep native login, tools, MCP and network in the ordinary owner session. Refuse unverified requested restrictions with the reason. Retire the background launcher update from Agent start once doctor owns version requalification.
  Needs: the Stage 2 route qualification and scoped launch.
- [ ] **Journal commands and source replay on the current transport.** Reuse Store command admission. Fsync the op_id, frozen ExecutionScope and sending record in the Runtime journal before native input. Read back an uncertain effect by its original ID or retain unknown. Move the Codex pending-batch path and ordinary Agent ingestion onto the bounded journal and existing source-batch writer. Store ACK follows COMMIT and binds the exact cursor and digest. An authentic late receipt settles its original Delivery only. Keep the existing native-child and source-handoff writers.
  Needs: item 1 and the Stage 3 authenticated source receipts.
- [ ] **Settle stop and recovery from scoped custody evidence.** Reuse the committed revoke, stop and claim-timeout intents for Tasks, and bind the ordinary Agent stop to its generation. Issue `stopped` only after terminal turn evidence, family exit and stream drain. Resume a dead Runtime's exact native session only after that boundary and old command readback. Quarantine a Workspace with an unknown writer, retain its capacity reservation and report the recovery action. Pass custody proof to the existing archive and cleanup paths. Keep the required WIP scan before publication.
  Needs: item 2 and the existing Task custody, owner-wait and Workspace paths.
- [ ] **Bound execution while the daemon is offline.** Apply active monotonic turn, tool, wall and daemon-loss deadlines in the Runtime. Preserve elapsed time across reconnect and exclude OS sleep. Use CPU from the verified process family as a silence signal when available. Persist bounded pending facts and replay on adopt. The Store revalidates queued requests before applying business effects. Report and stop dispatch when journal capacity or storage runs out.
  Needs: items 2 and 3.
- [ ] **Adopt the detached Codex Runtime on Windows.** Launch it outside the daemon's teardown boundary. The Runtime owns the noninherited Job with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and binds the harness before native execution. Read back the original start op_id and authenticated Runtime, boot and process birth identity before dispatch. A repeated start returns the retained outcome or stays unknown without starting a second Runtime. A daemon restart reattaches both kinds of scope. Late claims and Runtime death use item 3. Qualify Task Scheduler restart, nested Job and breakaway behavior on the selected launch path.
  Needs: items 1–4.
- [ ] **Adopt the same Runtime across daemon-only restart in the Linux image.** Run a small unprivileged supervisor as the image's main command. It starts the daemon and each Runtime separately and replaces only the daemon after a crash or a compatible, committed update. Reuse item 5's authenticated start readback, immutable `ExecutionScope` and journal cursor/digest replay. Prove adoption for a live Task Attempt and an ordinary chat in the same container. Verify recovery after a container restart and keep Workspace custody until family exit and source drain are proven. [Current image](../../docker/Dockerfile#L84), [Linux custody and restart boundary](implementation/runtime.md#граница-отказа).
  Needs: items 1–5.
- [ ] **Retain replay evidence through backup and Runtime exit.** Save the committed source cursor and original identity in the Store backup manifest. Keep journal frames until all eligible restore points cover their events and retained terminal effects. Quarantine corrupt or mismatched tails and leave unknown effects fenced. Verify restore with a lost ACK, the Runtime already exited and a tail whose start binding is absent from the backup.
  Needs: item 2 and the retained Store backup and control-log boundary.
- [ ] **Preserve settings and approval on both scopes.** Freeze the config revision with each send. Keep Store-only effort separate from launch effort and a native setter. Wait for an earlier setter to settle at a safe boundary and read back unknown against its original scope, op_id and native session. Retain ordinary chat settings and approval. A new Task model requires a new bounded Attempt.
  Needs: items 1 and 2 and the existing configure and dispatch owners.
- [ ] **Qualify OpenCode on the common Runtime.** Port the existing [OpenCode](implementation/plugins/opencode.md) start, delivery, interrupt and retained-session evidence onto the shared path. Prove both ExecutionScopes on an installed version and expose unsupported capabilities explicitly. Keep the bounded native history and transport readers. General ACP extraction belongs with its first qualified ACP route.
  Needs: items 3–8.
- [ ] **Report exhausted daemon restarts outside the daemon.** Keep the per-user service managers and their existing retry limits. Make the native failure evidence visible with the reason and recovery action even when the daemon is down. On recovery, import the stable crash identity into one redacted owner Envelope. Prove the Windows and Linux paths without a running daemon.
  Needs: items 5 and 6 and the existing crash records and owner inbox.

**Что удаляется.** Replace daemon-owned harness teardown on qualified routes and retire the superseded start, retry and pending-batch paths after their retained work drains. Keep the existing publication, CheckRun, cleanup and source owners. See `python -I docs/swarm/tools/codemap.py --stage 6`.

**Критерии приёмки.** Prove live adoption with three sessions spanning both scopes across a Windows daemon service restart and a Linux daemon-only restart inside the same container. Verify recovery after Linux container restart, lost start and Delivery replies, Runtime death, unproven family exit, a long daemon outage, backup replay and the requested/effective settings distinction. The owner sees the state and next action throughout. Walk [scenarios 1–2, 6, 12, 20, 23–24 and 40](implementation/scenarios.md).

**Зависимости.** Build on Stage 2 start custody and Stage 3 scoped execution and receipts. Integrator and CheckRun senders retain their separate custody and recovery.

**На реальной машине.** Qualify Windows nested Jobs, breakaway and scheduled-task restart, and qualify daemon-only restart and container restart in the supported Linux image. Verify exact native resume and offline failure notification. macOS remains unsupported pending platform qualification.

## Этап 7. Владелец, Fluent, завершение миграции

Context — [task-controller.md](implementation/task-controller.md), [cli-mcp.md](implementation/cli-mcp.md), [automata.md](implementation/automata.md), [integrator.md](implementation/integrator.md), [Fluent](../design/fluent-design-system.md).

**Цель.** Carry a Task to a verified update of main or an accepted report. Show the owner the committed state, the next automatic action and the decisions that require the owner.

**Что появляется.** Owner decisions on the existing Task and Workspace transitions, one Fluent view of committed state, and scoped Task controls.

Base — `921fa5df60c84437ad94065510865b3ee4c637b7`, 2026-12-03.
Open alongside earlier stages.

- [x] **Show committed Task waits in the owner Inbox.** Give CLI, MCP and the existing Fluent Inbox one bounded projection of Tasks, claim blockers, Holds, open Gates and owner Envelopes. Reuse the current wait and budget approval owners. Show reason, retry or probe and owner action. Acknowledging an Envelope cannot clear a blocker. Preserve native approvals, sign-in and ordinary Agent recovery in the same Inbox under their own authorities. Restore the view from committed state after a cursor gap or reconnect. Retire Task-only duplicate rows with their sidebar and conversation consumers.
  Needs: Stage 6 — none.
- [ ] **Decide the main publication Gate.** Add owner-only approval and rejection with a retained decision id through the registered CLI and MCP methods. Use reserved owner admission under backlog pressure. Reuse the Store-backed workflow editor. Require the exact Candidate, current policy and workflow, evidence and target when opening and deciding the Gate. Repeat applicable guards in the COMMIT that admits sending. A changed basis supersedes the decision. A temporary blocker leaves the Gate visible with its next action. A no-op squash uses its exact origin-tree readback and current admission. After sending, reconcile by the original new_oid and apply pending cancel, edit and stop to the proven outcome. Keep the first pending edit and refuse a second distinct edit. A confirmed update of main keeps the original revision and yields at most one follow-up, suppressed by cancel. Keep queued work in other repositories moving. The existing branch, PR and CI steps keep their own receipts.
  Needs: Stage 6 — none.
- [ ] **Gate Task Workspace removal.** Bind approval to the archived Workspace, archive ref, current retention policy and proven absence of a writer. Revalidate in the cleanup journal's sending transaction before removal. Rejection keeps the archive. Read back the original Step and exact refs after a lost reply. Keep the Task terminal throughout. Keep the existing project and ordinary Agent cleanup plans and their job receipts.
  Needs: Stage 6 — none. Stage 7 — item 2's decision path.
- [ ] **Gate claim and executor replacement at admission.** Keep current definition, scope, dependencies, selected route binding, Holds, budget and capacity in claim admission. Claim has no Candidate yet. Replacement requires the current reason and settled or quarantined prior writer. Its subsequent claim has its own guards. Applicable route or fallback changes supersede the decision, and unrelated route edits preserve it. Record decision and start authority before effects, then recover by the original start id.
  Needs: Stage 6 — none. Stage 7 — item 2's decision path.
- [ ] **Gate review acceptance, analysis and dependency changes.** Bind each decision to its exact result, AnalysisSubject or proposed dependency edit. A report uses its own immutable evidence without a Git Candidate. Resolve an analysis proposal through the existing continuation, replacement or split admission. A dependency decision approves the proposed graph change and continues to wait for unfinished dependencies. Keep budget extension on its existing tree-budget transaction and reuse it from the Inbox. Auto and owner decisions use the same per-kind guards.
  Needs: Stage 6 — none. Stage 7 — item 2's decision path.
- [ ] **Expose Task pause and resume.** Admit owner stop and resume against the existing Task revision, journal the operation before its effect and read back the same id. Resume removes only owner pause. During integration use the existing pending controls and settle publication first. Dispatch the scoped stop through the current custody path. Proven stop or quarantine governs writer reuse, and capacity stays reserved while custody is unknown. Apply a revision change at the Attempt's safe boundary. Replace a proven unsent start under the same Attempt and generation without another reservation or a longer deadline. Settle a sending or unknown start by its original id and fence late replies to expired claims.
  Needs: Stage 6 — none. This slice uses the merged scoped custody path.
- [ ] **Move remaining Task-owned Goals and parent delivery to Task state.** Move managed Git Goal intake and its audit, completion and continuation obligations onto Task. Route each migrated CLI or Fluent launch to the admitted Task id. Reuse the folder-brief source receipt for scheduled and manual ingestion and the aggregate controller for child plans, budgets and outcomes. Present child done or cancel to the parent from the committed event and current child set. A cancelled child triggers replanning without resuming a parent executor or releasing a live writer. Drain previously admitted notifications by their original ids before retiring the Task-only wait/digest/mail callers. Preserve ProjectAssignment and transfer, chat organization, project notes, and exact ordinary Agent waits, checkpoint and handoff readback.
  Needs: Stage 6 — none. Stage 7 — item 6 for Goal controls and item 9 for the Fluent Task detail.
- [ ] **Retire dirty-worktree publication with its last caller.** Switch legacy rule authoring, admission and dispatch together to checked Task Candidate publication. Drain exact legacy Goal check obligations and admitted commands, including unknown outcomes, before retiring the effect path. Preserve retained receipt decoding and move the shared Task forge and hardened transport helpers with their callers. An unmappable rule blocks cutover with its reason.
  Needs: Stage 6 — none. Stage 7 — item 7.
- [x] **Open the Fluent Task list and detail from committed reads.** Use the existing desktop shell and typed `eliot-client` reads for Task list, revision, Attempt, Stop, budget, current Gate and next action. Route Inbox rows to the same Task detail and resnapshot both on a stream gap. Keep ordinary chat and native settings, approvals, Attach, Continue and handoff on their AgentGeneration identities. Retain exact checkpoint readback and the on-demand 24h/7d autonomy view with coverage.
  Needs: Stage 6 — none. Stage 7 — item 1 for the Inbox link.
- [ ] **Wire Fluent Task decisions and bulk readback.** Use the daemon's permitted actions for the displayed revision. Submit bounded batches as individually fenced decisions with stable per-item ids and per-item accepted, refused or unknown outcomes. Refresh stale items and resume readback of pending mutations after reconnect. Connect existing edit/cancel and Task pause/resume and retire the superseded Task action paths.
  Needs: Stage 6 — none. Stage 7 — items 1–6 and 9.
- [ ] **Expose live Task steer and interrupt on Windows.** Deliver through the current Task Attempt's scoped Runtime journal. Read unknown by the original operation and exact turn. Unsupported native steer may queue for the next eligible turn only under the same scope. Interrupt targets the current turn and exposes the resulting receipt. Keep Task stop separate from interrupting a turn.
  Needs: Stage 6 item 5, detached Windows Runtime. Stage 7 — item 9 for the Fluent entry point.
- [ ] **Retire native-session growth reactions.** Stop automatic growth-triggered compaction and switching, settle admitted actions by id, and retire the related thresholds, settings and projections. Read existing configurations through the cutover. Keep explicit chat compaction and handoff, process and version diagnostics, and the Task detector's own observations.
  Needs: Stage 6 — none.

**Что удаляется.** Superseded Task wait and action paths, dirty-worktree publication after drain, and native-session growth reactions. See [code-map.toml](code-map.toml) for the source references and run `python -I docs/swarm/tools/codemap.py --stage 7` for the cutover inventory.

**Критерии приёмки.** Walk [scenarios 9–11, 17 and 25–26](implementation/scenarios.md). Owner controls retain admission under pressure. An unreachable forge leaves local admission and unrelated work available. Main and cleanup require current approval in owner mode. Show stale decisions, pending publication controls, child cancellation and revision changes with the next action. Preserve the old-revision published result, the exact follow-up outcome and live custody during recovery.

**Зависимости.** The Task controller, publication journal and Workspace cleanup from Stages 3–5 are the starting point. Stage 6 dependencies are per item. The Fluent design system governs desktop behavior.

**На реальной машине.** Qualify Windows Fluent focus, keyboard input, decision, cancellation and reconnect with real operations. Capture Gate, Workspace, Runtime and origin receipts across restart and lost replies. Deploy stays reserved for its plugin.

## Этап 8. Хуки

Context — [hooks.md](implementation/hooks.md), [task-controller.md](implementation/task-controller.md), [runtime.md](implementation/runtime.md), [automata.md](implementation/automata.md), [Claude Code](implementation/plugins/claude-code.md), [Codex](implementation/plugins/codex.md).

**Цель.** Keep a Task moving toward a verified update of main or an accepted result when the harness ends a turn, compacts, or misses a callback. Direct the owner to decisions only they can make.

**Что появляется.** A qualified Task hook path on the existing Codex Runtime, one Store-owned Stop decision, and revision-bound correction and context delivery. Native hooks, approvals, explicit compaction and wake delivery for ordinary Agent chats retain their existing authorities.

Base — `da919e685787c7c78612faac0fcd49a96c428688`, 2026-12-03.
Open alongside earlier stages.

- [ ] **Qualify bounded Codex callbacks on the current Task Runtime.** Extend the existing route doctor and authenticated Runtime binding for the Codex app-server surface. Qualify the installed executable, effective hook configuration and each event this stage uses together. Admit only the bound Runtime and current authorized revision, with exact native correlation where the event supports it. Initially return the native continue response and prove arrival, duplicate identity, timeout, command error and missing callback behavior. Requalify changed inputs before use and keep the exact native session when the route still qualifies. An optional callback failure falls back to existing Task recovery. A failed required route capability uses the existing wait, reason and growing probe interval. Keep provider evidence on the existing typed source and Hold path.
  Needs: Stage 2 item 4 and Stage 6 items 1, 2, 4 and 5 for the Windows route. Linux qualification uses Stage 6 item 6 in place of item 5.

- [ ] **Deliver retained Task corrections at the next eligible input.** Bind the original Envelope, Delivery, revision and Attempt before native input. Use the existing continuation, command journal and exact source receipt to settle in Store order. Keep qualified current-turn steer through its existing scoped operation. Queue only work that has no started effect or has proven absence under the same fence. A lost native reply stays unknown and is read by the original ID. An edit or revoke fences new use of the old correction. A late authenticated receipt settles only its original Delivery.
  Needs: Stage 2 item 6, Stage 3 items 2 and 6, and Stage 6 items 2 and 3. Stage 7 item 11 supplies current-turn steer on Windows. Starts independently of the callback slice.

- [ ] **Admit one bounded Task Stop continuation.** Apply the existing F/K definitions and Task counter in the Store transaction that retains the outcome by original callback key and digest. Bind the exact executor, turn and current revision. Give a continuation only for an actionable committed correction, such as the current red CheckRun. A Note can supply evidence. Duplicate callbacks return the retained outcome within the original live deadline, and a changed digest conflicts. After three committed blocks without a proven change in both F and K, allow the fourth Stop and let the existing turn detector decide. Timeout, stale scope and Store outage release the callback. Retained observations can be reconciled after reconnect without a delayed block or a second counter. Keep submitted-result checks and false-done recovery independent.
  Needs: Stage 3 items 6 and 7, Stage 6 item 2, and Stage 8 item 1. A continuation that carries a durable correction uses Stage 8 item 2.

- [ ] **Restore the current Task context after native compaction.** Use the committed Task snapshot and Stage 6 safe revision boundary. Use one qualified post-compaction context path per route, or attach the scoped packet to the next eligible input when the event is absent or fails. Recheck the current authorized revision before returning the bounded brief and relevant evidence. Discard a stale packet and reread after revision acknowledgement. Preserve original start, turn and Delivery receipts and the existing compaction lifecycle.
  Needs: Stage 2 items 2 and 6, Stage 6 item 2, and Stage 8 items 1 and 2.

**Что удаляется.** The opening drops the proposed migration of ordinary Agent context and wakes, the second provider intake and the explicit-compaction rewrite. The Stage 8 [code map](code-map.toml) records the existing owners.

**Критерии приёмки.** Walk [scenarios 4, 12, 24 and 26](implementation/scenarios.md). Prove one effect per retained correction through lost replies and daemon replacement. Prove the fourth Stop yields, stale or timed-out callbacks cause no new effect, and post-compaction input uses only the current revision without extending deadlines.

**Зависимости.** Each item names its own prerequisites. The existing Runtime journal, deadlines, scoped stop, exact turn controls and provider Hold probes keep their effect ownership.

**На реальной машине.** Exercise real hooks on each claimed adapter and OS. Compare callback p95 and Task throughput on the same ten-Agent workload and base before changing the transport.

## Этап 9. Эволюция писателя Store

Контекст: [store.md](implementation/store.md).

**Цель.** Улучшать writer по измеренному ожиданию и задержке, сохраняя атомарность и ACK.

**Что появляется.** Единая операция транзакции; при доказанном выигрыше — групповая фиксация накопленных записей с результатом каждого элемента.

- [ ] На одном SHA и одной машине измерить 600 секунд при 1/4/16 отправителях и с 10 настоящими агентами: ожидание writer и RPC→COMMIT p50/p99.
- [ ] Сравнить существующую реализацию с общей транзакцией; группировать без искусственного окна, не более объявленного предела, SAVEPOINT на элемент.
- [ ] Отдельный файл очереди/cache.db вводить лишь при измеренной причине. При p99 подтверждения ≤50 мс и ожидания writer ≤10 мс усложнение не делать, закрыть пункт объяснённым no_change.

**Что удаляется.** Только измеренные дубли транзакций/глобальных блокировок после подключения безопасной замены; число мест lock не является доказательством узкого места. Перечень по текущему коду: `python3 -I docs/swarm/tools/codemap.py --stage 9`.

**Критерии приёмки.** На целевой машине p99 подтверждения ≤50 мс; неизвестный COMMIT и отказ элемента сохраняют исход каждого id. Сценарии 12, 16, 22; сравнение до/после на одном baseline без подмены прототипом. Подробности сценариев — [scenarios.md](implementation/scenarios.md); проверки документации не заменяют эти наблюдения.

**Зависимости.** Этап 8, рабочий end-to-end поток и сохранённые замеры.

**На реальной машине.** Windows владельца и Linux, фактический диск/SQLite; сбой питания отдельно от kill процесса.

## Этап 10. Секреты второго уровня

Контекст: [security.md](implementation/security.md), [plugins/claude-code.md](implementation/plugins/claude-code.md).

**Цель.** Усилить изоляцию credential там, где механизм харнесса реально доступен и проверен.

**Что появляется.** При измеренной необходимости — credential gateway с подстановкой вне процесса агента. Узнаваемые формы и payload redaction уже входят в этап 0; ProcessProfile, allowlist и SecretRef задаются на этапе 6.

- [ ] Проверить имена настроек и поведение sandbox на точной версии Claude; Linux/WSL2, macOS и native Windows оценивать отдельно.
- [ ] Шлюз вводить после замера: агент получает заменитель, реальный ключ подставляется вне его процесса; отражённый заголовок не попадает в ответ.
- [ ] Убирать старый путь изоляционного переноса входа только после работающей замены для конкретного харнесса.

**Что удаляется.** Файлы с сырым credential внутри доступной агенту области там, где квалифицирована замена; прежние auth-пути по карте. Перечень по текущему коду: `python3 -I docs/swarm/tools/codemap.py --stage 10`.

**Критерии приёмки.** Канарейка не читается агентом и не возвращается отражённым заголовком. Неподдержанная платформа сохраняет явно названное исключение security, а не фиктивный успех критерия. Сценарий 8. Подробности сценариев — [scenarios.md](implementation/scenarios.md); проверки документации не заменяют эти наблюдения.

**Зависимости.** Этап 6; проверенные capability и реальное основание стоимости шлюза.

**На реальной машине.** Каждая заявленная ОС/версия харнесса. Native Windows без маски остаётся ограничением, пока не проверен другой механизм.

## Этап 11. Облако и удалённый MCP

Контекст: [plugins/cloud-agents.md](implementation/plugins/cloud-agents.md), [remote-mcp.md](implementation/remote-mcp.md), [plugins/github.md](implementation/plugins/github.md), [runtime.md](implementation/runtime.md), [plugins/README.md](implementation/plugins/README.md).

**Цель.** Удалённый исполнитель работает по тем же Task/Attempt/Candidate и не получает права публикации main.

**Что появляется.** Remote Runtime, external_ref/poll_cursor/last_seen, таблица состояний провайдера, маркер операции; Access/JWT/Grant и remote-флаг METHODS.

- [ ] Выбрать и квалифицировать один облачный адаптер: создание, поиск по маркеру после потерянного ответа, состояния, финальный OID, отмена и ограничения. Jules может быть выбран первым; остальные провайдеры не prerequisite этого этапа.
- [ ] Получать кандидат в выделенный ref, сканировать до локальных проверок. Неизвестное состояние провайдера не принимать за успех; orphan не освобождает слот и не допускается к merge.
- [ ] Закрепить cloudflared >= 2026.11.0 и явно включить URL normalization; проверить encoded separators, dot segments и semicolon parameters на реальном ingress по [remote-mcp.md](implementation/remote-mcp.md).
- [ ] Проверять JWT и Grant до вызова; список и выполнение фильтровать одинаково. Без ключей проверки JWT возвращать недоступность, а не доступ.
- [ ] Claude Code web, Copilot, Cursor и Codex cloud квалифицировать отдельно до включения; отсутствие проверенного поиска/идемпотентности не обходить слепым повтором. Они не блокируют приёмку выбранного адаптера.

**Что удаляется.** Неограниченный доступ remote к общему реестру; отдельные облачные модели задач и неаудируемые способы получения результата. Перечень по текущему коду: `python3 -I docs/swarm/tools/codemap.py --stage 11`.

**Критерии приёмки.** Для одного явно выбранного и квалифицированного адаптера потерянный ответ создания не даёт вторую сессию; OID проверяется локально; remote-клиент не видит и не вызывает методы вне Grant; облачный push main запрещён. Остальные адаптеры не являются prerequisite. Сценарии 18–21. Подробности сценариев — [scenarios.md](implementation/scenarios.md); проверки документации не заменяют эти наблюдения.

**Зависимости.** Этап 10, работающие ruleset/forge и контракт unknown.

**На реальной машине.** Настоящий провайдер, Access/cloudflared, JWKS и expiry/revocation, path-варианты /mcp. Непроверенный продукт не входит в закрытые критерии.

## Этап 12. Вторая волна и эксплуатация

Контекст: [operations.md](implementation/operations.md), [plugins/muse-code.md](implementation/plugins/muse-code.md), [plugins/antigravity.md](implementation/plugins/antigravity.md), [config.md](implementation/config.md).

**Цель.** Квалифицировать остальные харнессы и длительную эксплуатацию без потери задач.

**Что появляется.** Muse/Antigravity адаптеры, triggers, discover/adopt, usage с источником, retention, upgrade/rollback, Docker, why/diagnose/doctor/who.

Legacy rules/Run закрываются только после снятия последнего consumer. Rule-file CRUD/configuration и Run auth registry/principal остаются, пока работает соответствующий executor; перенос общего token generator допускается раньше и не означает снятие Run auth.

- [ ] Квалифицировать Muse и Antigravity по тем же delivery/interrupt/resume/unknown-контрактам; неподдержанные функции явно показывать.
- [ ] Исполнять cron/on_event через обычный admission и один scheduler checkpoint/pending id на trigger; временный отказ сохраняет firing, unknown сначала сверяется, только постоянный отказ отключает принятую ревизию. Trigger rev/enable проверяются в admission COMMIT; edit не повторяет старое действие. Наблюдать внешние сессии только на чтение, adopt создавать Task/Attempt без управления чужим процессом.
- [ ] Хранить usage provider/estimate/unknown; не считать unknown бесплатным. Соблюдать retention, лимиты журнала и блокировать claim при нехватке диска.
- [ ] Обновлять через drain, backup и проверку совместимости; rollback сначала восстанавливает состояние/журналы и сверяет Git, потом открывает dispatch.
- [ ] Добавить диагностику, crash-запись, атрибуцию трейлерами и упаковку с закреплёнными CLI; секреты не входят в образ.
- [ ] Подключить внешние CLI-подкоманды отдельным срезом по [cli-mcp.md](implementation/cli-mcp.md#расширения-cli): имя → ProcessProfile в принятом config.toml, owner edit через существующий API, явный extension run и native argv; дополнительного handshake-протокола нет. В первом срезе запуск доступен только локальному owner; проверка исходной identity предшествует очистке env, агентский контекст не превращается в owner. Приёмка: отказ доступа/чужой ревизии, отсутствие executable, Windows batch без shell fallback, Linux exec и Windows wait/полный exit status, Ctrl-C без двойной доставки. Произвольный stdout не выдаётся за DTO Swarm; help/completion не исполняют расширения.

**Что удаляется.** Оставшиеся старые watcher/trigger, retirement, discovery и откат хода после подключения новой обязанности; неиспользуемые кодовые пути по карте. Перечень по текущему коду: `python3 -I docs/swarm/tools/codemap.py --stage 12`.

**Критерии приёмки.** Каждая включённая функция проходит один реальный проект; повтор trigger не дублирует Task; чужие процессы не сигналятся; откат не открывает несовместимую базу и не оживляет отменённое. Сценарии 5–6, 12, 22–23. Подробности сценариев — [scenarios.md](implementation/scenarios.md); проверки документации не заменяют эти наблюдения.

**Зависимости.** Этап 11; поведение каждой функции описано в своём блоке, без общего движка workflow.

**На реальной машине.** Целевые версии Muse/Antigravity, ОС, диск и Docker; обновление/откат на приватном стенде с незавершёнными задачами.


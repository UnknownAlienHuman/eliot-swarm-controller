# Секреты, полномочия и границы доверия

**Зачем.** Описать, что именно защищает Swarm на локальной машине одного владельца и какие дополнительные меры можно включить для более строгого deployment.

**Владеет.** Ссылками на секреты, профилями процессов, правилами сети и MCP, защитой проекта и каталога данных, сканированием коммитов и текстовых записей.

**Вход.** Role, Attempt, зарегистрированный Project, закреплённый Route, конфигурация и Candidate.

**Выход.** Локальный запуск с понятным уровнем доверия либо запуск с явно выбранными и проверенными ограничениями.

**Статус проверки.** Локальный профиль на одной Windows-машине не является sandbox от кода того же пользователя. Дополнительная изоляция, сетевые правила check runner вне Linux и нативное маскирование credentials на Windows ещё не квалифицированы. macOS unsupported до отдельной проверки.

## Профили доверия

### Локальный профиль — значение по умолчанию

- Swarm и его агенты запускаются под текущей учётной записью владельца. Не нужны отдельная ОС-учётка для `swarm-forge`, GitHub App, удалённый ruleset или сетевой jail.
- Харнесс использует собственный штатный вход владельца: файлы авторизации, Windows Credential Manager/keyring, браузерную сессию или явно настроенные переменные окружения. Swarm не копирует их в Store, task.md, Note, журнал или вывод. Сам харнесс может читать свой штатный вход.
- Процессы агента, check runner и forge helper работают под тем же пользователем и имеют доступ к тем ресурсам этого пользователя, которые разрешены ОС. Запуск токенизированной Git-операции в отдельном процессе снижает случайное наследование токена и не даёт токену попасть в журналы, но сам по себе не изолирует от вредоносного кода того же пользователя. Агент может использовать доступные этому пользователю файлы, нативные credentials, Git credential manager или сеть.
- Swarm не обещает предотвратить чтение/использование same-user credentials враждебным скриптом или shell агента. ACL каталога и Attempt credential защищают от чужой учётной записи, случайной подмены и устаревшего Attempt; они не разделяют процессы одного SID.
- Локальный профиль не ограничивает исходящую сеть. Harness и check-команды могут обращаться к провайдеру, registries и другим адресам, к которым имеет доступ владелец. Doctor показывает этот факт; это не ошибка настройки.
- Если у remote `main` нет подходящего ruleset, локальная интеграция всё ещё может работать с credentials владельца. Swarm выполняет только проверенный fast-forward, но безопасность ветки от прямого push другого процесса владельца не гарантируется. Doctor не называет это защищённым ruleset.

### Hardened профиль — явный выбор

Это дополнительная конфигурация для владельца, которому нужна граница против кода агента; для локальной работы она не нужна. Она должна использовать действительно отдельный низкопривилегированный Windows account, подходящий sandbox/VM или иной механизм с проверенными ACL; только очистка env и запуск дочернего процесса недостаточны. Для неё отдельно задаются допустимые project roots, выдача credentials, сеть check runner и защита remote `main`.

An explicitly selected hardened route requires evidence for its configured OS, network, credential and server policy capabilities. If any required capability is unavailable or unreadable, record `unsupported` with the reason and recovery action for that route before sending.

## Git, токены и учётные данные

- Git-действия, которые выполняет сам Swarm, идут через отдельный forge/Git process с очищенным окружением и изолированным Git-конфигом. Он не наследует произвольные пользовательские/system hooks, filters, includes или credential helpers; явно выбранный владельцем credential provider подключается отдельно. Обработка Candidate не исполняет конфигурацию рабочего дерева агента.
- Если настроен GitHub App, его short-lived token создаётся и используется только forge process; token не возвращается в Store, аргументы, окружение агента или logs. GitHub документирует ограничение installation token на разрешённые app installation/repository и его часовой срок; при запросе можно сузить repositories и permissions ([GitHub Docs](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app)). App — вариант hardened deployment, он не обязателен для локального режима.
- Локальный режим может использовать явно выбранный способ Git-аутентификации владельца. Это удобно для одной машины, но доступ к тому же аккаунту и его credential manager не образует защиту от hostile same-user agent. Разделение процесса не следует описывать как изоляцию по ОС.
- SecretRef {kind: keyring | env | password_manager, locator} — опциональная ссылка в конфигурации выбранного credential provider в любом режиме. Само значение не сериализуется в config, Store, task.md, Note, журнал или fixture. Наличие ссылки не гарантирует, что native harness не может прочитать исходный credential.
- ProjectPolicy {canonical_roots, denied_operations} ограничивает разрешённые действия Swarm и проверяет scope на границе commit/integration. Это не sandbox shell-процесса владельца: там, где механизм харнесса/ОС не применяет запрет, он best-effort и так показывается в doctor.
- Удалённое действие GitHub выполняется forge process, чтобы не исполнять код агента в том же процессе, где хранится токен. Различная ОС-учётка — дополнительная опция hardened deployment, а не требование локальной машины.
- В управляемом worktree Codex с `workspace-write` на исходной ветке доступны правка файлов и `git add`. После проверки владения и HEAD демон добавляет только служебный каталог worktree и хранилище объектов. Запись в ветки, включая `git commit`, запрещена. Агент получает это ограничение при запуске, владелец видит его в `diagnose`. Для блокировки Git нужен доступ к каталогу ref, который охватил бы и будущие соседние ветки. После подтверждённой смены ветки демон отказывает до `agent.start`, сохраняя checkout.

## Секреты, hooks и текстовые данные

- Ordinary local launches run the selected CLI with the Owner's native environment and login. The harness resolves credentials and reports authentication failures through its native interface. Credential-free providers can start with the same path. Sign-in takes place in the harness. Swarm leaves credential files and keyring values with the harness and redacts secrets from diagnostics.
- Private stands may use private harness homes for test sessions. Retained sessions use their bound native store. OpenCode legacy scopes still name their original database. [OpenCode](plugins/opencode.md)
- Memory inference runs the selected Claude CLI with the Owner's native configuration. Replay of an admitted call uses its stored receipt. An indistinguishable execution failure remains unknown under the inference contract. [Memory inference](../../spec/api.md#memory-one-shot-inference-m1-199)
- Отказ payload до admission проверяет все JSON-ключи и строковые значения: буквальное вхождение известного Swarm secret value либо полный провайдерский префикс с телом ключа (`sk-ant-`, `sk-or-v1-`, `gh[pousr]_`, `github_pat_`), с прежними минимальными длинами тела. Известное значение блокируется и внутри большего текста. Голые префиксы, слова password/token, `token=...`, `Authorization: Bearer`, generic `sk-` и JWT-форма сами по себе не дают отказа. Значение секрета не возвращается в диагностике.
- Маскирование журналов и диагностики сохраняет более широкие эвристики полей, Bearer, generic key/JWT и энтропии. Это отдельная операция, её совпадение само по себе не отклоняет payload. Оба фильтра не читают файлы авторизации харнессов и не обещают распознавания неизвестных форм.
- Attempt-scoped credential у runtime и проверка ОС identity нужны для адресации и защиты от старых/случайных запросов. Если тот же пользователь владеет агентским shell, это не защита от произвольного кода этого shell. Более сильную границу даёт только проверенный ProcessProfile/sandbox в hardened режиме.
- Remote MCP — доступ внешнего клиента к Swarm — по умолчанию выключен; его можно включить отдельно от local/hardened Project. Это не меняет настройки native MCP-серверов, tools, subagents и permission mode, выбранные владельцем в харнессе. Swarm не отключает их молча и не добавляет второе approval к действию, уже разрешённому выбранной native policy. Их использование агентом остаётся в пределах доверия к same-user процессу.
- Если запрос выходит за явно выбранные владельцем полномочия Swarm, он показывается владельцу через поддерживаемый UI/путь харнесса и не auto-approve-ится или расширяется Swarm. Здесь не вводится новая глобальная permission policy; локальная shell-команда всё равно исполняется в пределах доступа пользователя.
- SecretScan проверяет коммиты до reviewer и публикации, Note и journal перед записью, а облачную ветку после fetch и до Candidate. Он не защищает секрет, уже попавший в контекст агента, лог до первого сканирования или данные, отправленные внешнему провайдеру.
- Секреты и персональные данные редактируются перед логированием. Редактирование — дополнительная мера, не граница хранения.

## Платформенные границы

- Unix data directory создаётся с правами 0700; ссылки в каталоге и пути к нему запрещены.
- Windows data directory использует DACL для пользователя-владельца; reparse points запрещены. Допустимый владелец — текущий пользователь или BUILTIN\\Administrators, если token текущего пользователя содержит группу как enabled либо UAC deny-only; это сохраняет доступ того же администратора из обычного и повышенного CLI. Чужой владелец приводит к отказу с адресной инструкцией восстановления.
- Windows и Unix проверяют права каталога базы, журналов и временных рабочих каталогов. Родительская DACL/права каталога остаются защитой от других ОС-учёток, но не от процессов того же пользователя.
- SecretScan uses Betterleaks v2 for local Git detection and disables provider validation and analysis. Detection covers the selected rules and Git range. Remote push protection and GitHub rulesets require separate configuration and verified readback. [Betterleaks v2.0.0-rc.16 scanning guide](https://github.com/betterleaks/betterleaks/blob/v2.0.0-rc.16/docs/scanning.md)
- Для сети check runner: локальный режим допускает обычный исходящий доступ владельца; hardened режим может включить ОС-сетевое правило и отказывает, если правило недоступно. Не заявлять полную Windows/macOS сетевую изоляцию до теста.
- Native Windows has no Claude Code shell sandbox. The explicit Claude shell environment denial qualifies on Linux only, with the exact executable, effective settings and namespace prerequisites checked. Credential files, TLS masking and other execution surfaces need their own qualification. [Claude adapter](plugins/claude-code.md), [vendor sandbox scope](https://code.claude.com/docs/en/sandboxing#what-runs-outside-the-sandbox).

## Отказы и диагностика

- Невозможно установить canonical common-dir Project или безопасно открыть data directory: адресный отказ до claim/запуска. Junction/symlink в пути зарегистрированного проекта сам по себе не запрещает работу: используется разрешённый владельцем конечный common-dir и проверяется identity. Запрет ссылок/reparse points защищает приватные Store/token/journal пути, а не вводит запрет на любой проект через junction.
- SecretScan обнаружил значение: Candidate не проходит дальше; сообщение агенту не включает значение. Если секрет уже покинул локальный процесс/контекст, считать его скомпрометированным.
- Check пропущен, не собрал тесты, не получил обязательную зависимость/ключ или превысил deadline — error, не passed; gate остаётся закрытым ([checks.md](plugins/checks.md)).
- Локальный запуск может читать native login и сеть в пределах текущего пользователя; это отражается в doctor как уровень доверия, а не скрывается за термином sandbox.
- Если владелец включил hardened-профиль, но ОС не может применить его ограничение, запуск прекращается с причиной unsupported/hold. Credentials не копируются в менее строгий запасной профиль.

## Внешние сведения и статус

- Токены GitHub App имеют часовой срок и ограничиваются repositories/permissions, если эти параметры заданы в API ([GitHub Docs](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app)); локальный GitHub login не имеет этих же ограничений от Swarm.
- Сетевое ограничение check runner вне Linux не подтверждено. Запуск Swarm на macOS остаётся unsupported до отдельной квалификации.

## Приёмка

- Локальный режим на Windows запускается без второй ОС-учётки, GitHub App, remote ruleset и сетевого jail; doctor показывает, что agent/check/forge процессы доверяют той же учётке владельца.
- В приемочном сценарии SecretScan не записывает найденное значение в Store, task.md, events, hook output, command output, Note и публикацию. Это не заявляется как защита до первого сканирования или против кода, уже имеющего same-user доступ.
- Проверка #1927 от 12.12.2026, Windows, Git 2.56.1, Codex 0.174.0. На `633c7f0e9` выданные для `demo/a1/work` пути охватывали ref и reflog созданной позже ветки `demo/a1/topic/late`. В отдельном worktree с `codex sandbox` (unelevated, `workspace-write`) разрешения на точные файлы, включая `work.lock`, не позволили Git создать блокировку. С исправленными правами на исходной ветке с обычным и упакованным ref прошёл `git add`, а `git commit` и обновление поздней соседней ветки завершились отказом при создании lock-файлов. Содержимое индекса сохранилось. Коммит вне песочницы продвинул только исходную ветку.
- В той же проверке с реальным Git и подставными сведениями о нативном переключении подтверждённая смена ветки вернула `native_not_dispatched`, смена без подтверждения — `workspace_branch_unattributed`. HEAD, имя ветки и содержимое файла сохранились. Полный сеанс app-server не запускался.
- Если включён hardened-профиль, проверены его фактические ACL, process profile, credential handoff, сетевые правила и remote ruleset на указанной ОС; неспособность применить выбранное ограничение даёт отказ, не молчаливый fallback.
- Для GitHub App token ограничен выбранными installation/repository/permissions, хранится только в forge process и не появляется в агентской среде/логах. Тест same-user атакующего процесса не обозначается как защищённый, если процессы не разделены ОС-механизмом.

**Зависит от.** [plugins/README.md](plugins/README.md), [plugins/github.md](plugins/github.md), [plugins/cloud-agents.md](plugins/cloud-agents.md), [plugins/checks.md](plugins/checks.md), [hooks.md](hooks.md), [config.md](config.md).

**Этапы.** [Этап 0: правила, секреты, опасное](../backlog.md#этап-0-правила-секреты-опасное); [этап 5: публикация и проверки](../backlog.md#этап-5-публикация-и-проверки); [этап 10: секреты второго уровня](../backlog.md#этап-10-секреты-второго-уровня).

**Донор:** проверить текущие credential/quota reads, Git runner environment, process launch, project/data-dir ownership и scanning paths перед удалением или переносом: plugins/claude/src/inference.rs; plugins/opencode/src/quota.rs; crates/eliot-daemon/src/router/{inference.rs,git_monitor.rs}; crates/eliot-daemon/src/git_actions.rs; crates/eliot-plugin/src/text_inference.rs; crates/eliot-core/src/secrets.rs; platform/{data_owner.rs,data_dir.rs}; scripts/process.rs:68; crates/eliot-daemon/src/plugin_host/host.rs:2098-2115. The [transport configuration](../../../crates/eliot-daemon/src/git_actions.rs#L1856) and [check environment](../../../crates/eliot-daemon/src/scripts/process.rs#L133) construct process inputs under the local owner identity.
Для Codex с `workspace-write` см. [проверку исходной ветки и права для индекса](../../../crates/eliot-daemon/src/work_truth.rs#L640) и [отказ до запуска](../../../crates/eliot-daemon/src/plugin_host/host/actor.rs#L583).

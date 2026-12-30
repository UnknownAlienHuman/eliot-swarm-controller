# Нативный адаптер Claude Code

**Зачем.** Нативный адаптер нужен для Claude hooks, доставки additionalContext в текущем ходе, interrupt/resume, структурированного события ограничения провайдера и поддерживаемого режима сокрытия ключа. Базовый ACP путь не покрывает эти операции.

**Owns.** Stream-JSON translation, native session binding, provider rate-limit evidence and the ordinary Agent callbacks PreToolUse, PostToolUse and PostToolUseFailure. The adapter installs these callbacks through native initialization before readiness.

**Task caller.** Claude supports Task routes. Inspection of the installed Claude Code 2.1.335 on 2026-12-27 found no per-call subagent identity for Swarm’s stdio MCP server or shell commands. The Attempt credential identifies the Attempt, not its calling subagent. The [main-session check](../cli-mcp.md) therefore cannot distinguish a Claude subagent from its parent.

**Вход/выход.** Общие команды и события — [README.md](README.md), stop/delivery — [hooks.md](../hooks.md), ошибки — [routing.md](../routing.md), секреты — [security.md](../security.md).

**Verification.** The installed Claude Code reports 2.1.335, released 2026-12-03. Context7 served rolling documentation. The prior 2.1.332 run observed Stop response and PostToolUse additionalContext. Stage 8 has no execution evidence for callbacks on 2.1.335. [Release](https://github.com/anthropics/claude-code/releases/tag/v2.1.335)

**Сверка upstream 10.12.2026.** [Claude Code 2.1.341](https://github.com/anthropics/claude-code/blob/4278391cc7541415b7cb30a2789a93fdc133aa5d/CHANGELOG.md#21341), changelog от 09.12.2026. Это обновление документации, не перенос квалификации 2.1.335 на новый бинарник. Native stream-json/control остаётся прямым протоколом Rust-адаптера; установка TypeScript/Python Agent SDK для его сопровождения не требуется.

В 2.1.341 исправлены потерянная история resumed `claude -p`, повтор первого ввода/background tools после restart, одновременный MCP login и выход дочерних Windows commands. Эти исправления принадлежат native harness. Swarm сохраняет существующие session/operation binding и custody, не добавляя свой auth refresh, повтор prompt, transcript repair или отдельный Windows scanner. Заявление vendor о cleanup не заменяет наблюдение выхода нашего процесса.

В 2.1.341 sandbox по умолчанию скрывает сохранённые SSH/cloud credentials. В 2.1.339 отдельно добавлен native вопрос при продолжении session с другим account/organization. Это поведение native профиля: Swarm сохраняет его результат через существующий adapter, без своего login-preflight и правки глобального login-файла. [Changelog 2.1.339](https://github.com/anthropics/claude-code/blob/4278391cc7541415b7cb30a2789a93fdc133aa5d/CHANGELOG.md#21339), [headless lifecycle](https://code.claude.com/docs/en/headless).

## Контракт API

- describe объявляет resume, interrupt, hooks, current-turn context и secret_mask только при подтверждении на закреплённой версии ОС/харнесса.
- start запускает локальную сессию и возвращает native session id. send передаёт Envelope через поддерживаемый API; accepted в Claude означает, что API принял ввод, а не что модель его выполнила.
- Для обычного Agent с точным ходом успешный control interrupt подтверждает приём запроса; адаптер возвращает acknowledged с исходными command/turn IDs. Повтор уже отмеченного interrupt сохраняет тот же смысл. Общий Store завершает команду после native terminal этого хода и отличает подтверждённое прерывание от естественного завершения; terminal, пришедший до ACK, тоже учитывается. Локальный флаг запроса не доказывает terminal. Owner interrupt сохраняет своё ограниченное ожидание/эскалацию, idle no-op — отдельный исход. Адаптер не добавляет waiter или SDK для этого settlement; это целевое исправление нынешнего раннего applied.
- Claude сообщает результат загрузки в событии инициализации текущей сессии. `eliot_skill_plugin_load` показывает `loaded`, `failed` или `unverified` в диагностике и данных существующего `turn.completed` (`swarm events --json`). Каталог сам по себе загрузку не подтверждает. Отсутствие записи или неоднозначная ошибка не подтверждает отказ; отказ не блокирует обычный чат. Пути и исходные сообщения загрузчика не публикуются. [Headless initialization](https://code.claude.com/docs/en/headless#fail-ci-when-a-plugin-or-mcp-server-doesnt-load)
- Swarm не предлагает для Claude нативное действие входа, не отслеживает файлы учётной записи и не запускает `claude auth status` перед start. Start запускает выбранный CLI напрямую; structured `assistant.error.error = "authentication_failed"` on a turn maps to `AuthenticationFailed`. Free-text errors are not treated as signed-out evidence. Explicit `CLAUDE_CONFIG_DIR` остаётся поддержанным; alternate provider environment остаётся явным через профиль, с текущими route/shell-protection правилами.
- Claude Agents and Task Attempts use the same [Runtime custody](../runtime.md) on supported platforms. Reattachment keeps the original session and journal. Starting a replacement requires proof of exit and source reconciliation. Live restart qualification is pending.
- A Task receives its role instructions and assigned input in the bound Workspace. Its managed MCP server requires Attempt authority, never Agent or Owner credentials. The shell CLI inherits the same Attempt unless the profile disables shell identity.
- For Tasks only, Swarm adds [allow rules](https://code.claude.com/docs/en/settings-reference#permissionsallow) for the managed server’s run, search and read tools. The Owner’s permission mode and native deny rules still apply. Tasks have no interactive Agent approvals or context callbacks. A denied prompt names the missing tool permission in the reply and Attempt notice.
- Tasks disable [background tasks](https://code.claude.com/docs/en/env-vars) and separately deny Monitor to reduce the risk of a late completion starting a turn outside the Task journal. A native interrupt acknowledgement does not establish a terminal turn.
- Ordinary context callbacks claim a bounded reply against the exact native request, Agent generation and active turn. Timeout, stale binding or uncertain callback delivery takes the existing pass path. Task Stop and post-compaction Task context require separate Task Runtime qualification., [hooks.md](../hooks.md)
- Для ручной команды сжатия только подтверждённая граница сжатия означает успех. Если Claude завершил исходный запрос, но не сообщил границу, исход сжатия неизвестен. Исправная сессия остаётся доступна для обычного запроса. Новую команду сжатия можно подтвердить только на свежем потоке: запоздавшая граница старой команды не доказывает успех новой. Остановка или потеря потока по-прежнему не подтверждает готовность.
- The current vendor docs describe PostToolBatch after a full tool batch and SessionStart with a compact source. These are vendor capabilities to qualify. Swarm's installed callback configuration uses its existing per-tool callbacks. [Vendor events](https://code.claude.com/docs/en/hooks#posttoolbatch)
- Новые ultracode/dynamic workflows и hosted Managed Agents не добавляются в обычный effort enum или локальный lifecycle ради соответствия release notes. Native capabilities отражают поддержанный сценарий. Повторяющееся разрешение transcript scope/root можно объединить; чтение старых сохранённых событий не удаляется только из-за нового минимального выпуска CLI.
- Match a structured rate-limit refusal to the native session and turn before using the existing provider restriction path. Text supplies diagnostics. StopFailure's error category supplies evidence for qualification of a future adapter path., [StopFailure](https://code.claude.com/docs/en/hooks#stopfailure)

## Инварианты безопасности

- Swarm не читает содержимое файлов учётных данных Claude и не использует пользовательский access token для чтения квот. Transcript выбранной native session — другой источник: bounded readonly usage/readback можно сохранить отдельной capability закреплённой версии. Он читается только для session id и config root текущего Attempt; неизвестная/неоднозначная привязка даёт unknown. Raw transcript не копируется в Store/Note/logs, команды из него не исполняются; извлечённые счётчики не доказывают квоту, оплату или валидность входа. Если поддержанный формат нельзя подтвердить, usage остаётся unknown, запуск не блокируется.
- Claude keeps its native settings sources. Swarm does not provide a shell sandbox; profiles requiring shell credential protection are rejected before the settings change.
- Local сохраняет native subagents и tools, разрешённые профилем владельца. Их наблюдения и процессы относятся к родительскому Attempt/Runtime; отдельные исполнители Swarm по-прежнему получают собственные Task/Workspace. Запрет native subagents применяется только по явно выбранной политике, если версия умеет его обеспечить; это не prerequisite доступа к проекту.
- Use onFailure only for documented event and handler combinations on the selected version. Qualify the native failure response even when the bridge cannot run. A responding Swarm bridge has its own bounded continue fallback. [Native failure rules](https://code.claude.com/docs/en/hooks#block-the-action-when-a-hook-fails), [Windows shell failures](https://code.claude.com/docs/en/hooks#failed-hooks-on-windows-without-git-bash)
- Native login and API credentials remain with Claude. An opted-in session reads Swarm's strict settings and managed settings. A conflicting effective managed setting refuses readiness. The shell boundary requires a Linux host that lets Bubblewrap create user and mount namespaces and mount a fresh procfs. [Vendor settings precedence](https://code.claude.com/docs/en/settings#settings-precedence).

## Пределы и отказы

- The ordinary Agent callback has its existing native timeout and pass behavior. The Stage 8 Task callback budget and Store-owned continuation limit apply only on a qualified Task Runtime., [hooks.md](../hooks.md)
- Превышение кадра, невалидный ответ API и явный неподдержанный hook — ошибка адаптера без ложного ACK.

## Внешние факты и проверка

- Документация hooks указывает, что SessionStart получает source = compact, а additionalContext поддержан в hook response. onFailure:block поддержан для command/HTTP hooks с 2.1.295 и mcp_tool с 2.1.328; документация содержит пример PreToolUse. При ошибке command hook exit code 2 блокирует действие; PermissionRequest имеет специальное deny поведение. onFailure не применяется к Stop, SubagentStop, TaskCompleted, TeammateIdle и async hooks. Источник: https://code.claude.com/docs/en/hooks#block-the-action-when-a-hook-fails, сверено 2026-12-01; реальный failure/timeout run на закреплённой версии остаётся необходимым.
- [CHANGELOG](https://github.com/anthropics/claude-code/blob/main/CHANGELOG.md), повторно сверен 2026-12-01: общий предел Stop-блокировок 8 и CLAUDE_CODE_STOP_HOOK_BLOCK_CAP описаны в 2.1.143; запись 2.1.333 касается отдельно asyncRewake. Локальное наблюдение 2.1.332 (четыре вызова без инструмента при cap=3, продолжение серии с инструментами) хранится как наблюдение этого запуска, а не изменение документированного общего контракта.
- [PostToolBatch](https://code.claude.com/docs/en/hooks#posttoolbatch) и [ошибки hook на Windows без Git Bash](https://code.claude.com/docs/en/hooks#failed-hooks-on-windows-without-git-bash) сверены 2026-12-01. Для необязательного контекстного hook задаётся поддерживаемое onFailure=continue явно: shell-form на Windows может иначе блокировать действие. Swarm не использует сбой hook как механизм запрета работы с проектом.
- Файловая маска заявлена с 2.1.221 для Linux/WSL; маска переменных и JWT требует network.tlsTerminate с 2.1.224. Нативный Windows и поведение файловых инструментов, MCP и hooks вне shell-песочницы не закрыты этим утверждением. Источник версии — CHANGELOG/документация Claude Code, сверено 2026-12-01; запуск маски не подтверждён.
- Локальный запуск Claude Code 2.1.332 подтвердил, что Stop hook возвращает модель к работе, additionalContext из PostToolUse доходит в том же ходе, а встроенный cap в этом окружении ведёт себя по-разному при наличии инструмента. Маска и SessionStart(compact) проверены только по документации/CHANGELOG.

## Приёмка

- Preserve the current ordinary Agent callbacks through lost replies, timeout and resume. Qualify any new Task callback on the exact Task adapter surface and OS before declaring it., [hooks.md](../hooks.md)
- onFailure включается только для поддерживаемого event/hook type и версии. Приёмка фиксирует фактическую реакцию на реальный failure/timeout и явный fallback для любого неподдержанного или непроверенного случая в doctor/STATUS.
- Секретные файлы и keyring не читаются; при отсутствии mask действует явно указанная политика риска, а не молчаливое обещание защиты.

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [hooks.md](../hooks.md), [routing.md](../routing.md), [security.md](../security.md), [task-controller.md](../task-controller.md).

**Этапы.** [Этап 8: хуки](../../backlog.md#этап-8-хуки); [этап 10: секреты второго уровня](../../backlog.md#этап-10-секреты-второго-уровня).

**Донор:** проверить текущие event/host/adaptation paths и удалить файловое чтение quota: plugins/claude/src/{events.rs,host.rs,quota.rs}; текущий host environment construction в crates/eliot-daemon/src/plugin_host/host.rs:2098-2115. Эти пути нужны только для переноса проверенных capability.
Stage 8 Scope and existing owners — [host.rs:931](../../../../plugins/claude/src/host.rs#L931).
Stage 8 Контракт API — [events.rs:2481](../../../../plugins/claude/src/events.rs#L2481), [events.rs:2679](../../../../plugins/claude/src/events.rs#L2679), [host.rs:931](../../../../plugins/claude/src/host.rs#L931), [events.rs:1412](../../../../plugins/claude/src/events.rs#L1412), [events.rs:3710](../../../../plugins/claude/src/events.rs#L3710).
Stage 8 Пределы и отказы — [host.rs:940](../../../../plugins/claude/src/host.rs#L940), [events/hooks.rs:358](../../../../plugins/claude/src/events/hooks.rs#L358).
Stage 8 Приёмка — [events.rs:2679](../../../../plugins/claude/src/events.rs#L2679).

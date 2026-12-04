# Адаптер Antigravity CLI

**Зачем.** Локальный harness для маршрутов Google AI Pro/Ultra, где Antigravity CLI заменил Gemini CLI; общие базовые операции выполняются через ACP.

**Владеет.** Запуском ACP профиля Antigravity, сопоставлением hook-событий, закреплением версии и переводом ошибок в общую схему runtime/routing.

**Вход/выход.** Общие команды [README.md](README.md); внешний профиль использует agy acp. Runtime kind = local.

**Release and ACP evidence.** On 2026-12-04, the official Windows x64 and Linux x64 update manifests both advertised Antigravity CLI `1.5.24`. The installed CLI reported `1.5.23`. In an isolated Windows run, the downloaded `1.5.24` binary matched the published SHA-512 and had a valid Google LLC signature. Its reported binary and ACP agent versions were both `1.5.24`. A standalone `initialize` request using the route doctor's parameters negotiated ACP v1 and returned `loadSession: true`. [Windows manifest](https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/windows_amd64.json), [Linux manifest](https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/linux_amd64.json)

**Runtime execution evidence.** Windows, 2026-12-04, Antigravity CLI `1.5.23`, `gemini-4-neon`, Swarm `6b93f916b`. On the private stand, doctor confirmed the pinned executable and profile revision. Both AgentGeneration and TaskAttempt completed a native prompt, observed `cancelled` for an exact-turn interrupt, and loaded the same native session ID after stop. End-to-end execution of `1.5.24`, recovery of a lost `session/prompt` reply, and Runtime qualification for the Linux image remain open.

## Контракт API

- Linux x64: Owner запускает `swarm routes qualify <route>`. Doctor следует по `agy` до канонического файла и сверяет SHA-256 с содержимым актуального официального CLI-архива Google после проверки SHA-512 архива. Store сохраняет digest, inode и время изменения метаданных в квалификации маршрута. Запуск сверяет этот файл с сохранённой квалификацией. После замены бинарника Owner повторяет квалификацию.
- describe включает ACP operations, resume, hooks и interrupt только после проверки их наличия в закреплённой версии.
- Antigravity exposes no Swarm login action or native signed-in check. Route qualification sends a bounded ACP `initialize` only; it does not create a session or inspect the CLI keyring. Launch and resume use the native `agy` CLI identity and surface its typed result without a Swarm login precheck.
- start создаёт локальную ACP session; send передаёт Envelope; cancel прерывает prompt через ACP cancel. Итог cancelled подтверждает прерывание хода; mode=stop дополнительно завершает принадлежащие runtime процессы и дочитывает stream по общему контракту. ACP transport находится в eliot-plugin, зависимости на соседний vendor plugin нет.
- Antigravity has no explicit `compact` verb: compaction goes through native `/compact` prompt text, flagged per turn. An explicit compact command fails with "Agent plugin does not advertise compact". Console hiding needs no capability: all spawns hide the console unconditionally.
- An ordinary turn-bound interrupt with unresolved source or batch evidence returns `unknown` before the ACP notification. An exact turn mismatch established by healthy observations returns `native_not_dispatched`.
- `task.start` закрепляет `ExecutionScope` и исходный ID запуска. Первый prompt передаётся отдельным запросом после записи native ID. Runtime сохраняет коррелированные события под исходной командой и передаёт их после повторного подключения демона. При потере ответа без подтверждения ход остаётся неопределённым до сверки, без повторной отправки.
- ACP `session/new` и `session/load` получают Swarm MCP для исходного AgentGeneration или TaskAttempt. Agent approvals сохраняют прежний путь. Для Task интерактивная ACP permission без Task-утверждения получает явный отказ. Поддержку списка подключённых MCP-серверов ACP этого выпуска не объявляет.
- Stop hook переводит нативное решение continue в общий ответ «block»; иное решение разрешает завершение хода. Сообщение и счёт блокировок формирует [hooks.md](../hooks.md).
- Документация не описывает onFailure для hooks. До проверки конкретной версии адаптер не рассчитывает на fail-closed реакцию; все обязательные запреты выполняются действиями демона и интегратора.
- Ошибка квоты, представленная лишь текстом «Individual quota reached», завершает нативный ход как Failure. В данных `turn.completed` записывается `provider_hint = {kind: "quota_exhausted", retry_after_ms?, source: "text_warning"}`. Задержка берётся из нативного `reset_delay_ms`; при её отсутствии поле опускается. Hint предназначен для диагностики в событии/журнале: роутер его не читает, ProviderRestriction и квотный Hold из него не создаются. Существующая обычная ошибка хода остаётся видна владельцу; её нельзя маркировать как требующее Hold провайдерское уведомление. Структурированный ответ с HTTP/RPC code и retry_after идёт в общую классификацию routing. При подключении этого пути на этапе 12 убрать временный `clear_retired_text_quota_holds` и его startup/maintenance callers, чтобы новые структурные Hold не попадали под очистку старых текстовых предупреждений.
- Failure не запускает общий повтор исходного SEND или provider-switch. Сохраняются явные event rules с self/depth/rate ограничениями и фоновое уведомление о завершившемся процессе: не более одного wake на turn, новый wake требует собственного tool.started и отсутствия более нового хода/stop/interrupt. Это отдельные действия существующих владельцев, не квотный cooldown или гарантия отсутствия любых пользовательских повторов.

## Инварианты, пределы и отказы

- Пределы кадров и progress-stall contract заданы [runtime.md](../runtime.md); адаптер не расширяет их.
- Неизвестный hook event, ошибка API или незаявленная capability дают явный unsupported/permanent error, а не тихое продолжение как successful delivery.
- При потерянном ответе на отправку или отмену effect = unknown до сверки; вторая сессия не запускается автоматически.
- Ключи входа и данные квоты не читаются адаптером; см. [security.md](../security.md).

## Внешние факты и проверка

- Google объявил, что Antigravity CLI заменяет Gemini CLI для подписок Google AI Pro и Ultra с 2026-06-18; Enterprise Code Assist сохраняет Gemini CLI. Источник: https://developers.googleblog.com/an-important-update-transitioning-gemini-cli-to-antigravity-cli/, проверено 2026-12-01.
- Документация Antigravity hooks указывает default timeout 30 секунд и Stop decision: continue возвращает агента в цикл, иные значения разрешают остановку; onFailure не найдено. Источник: https://antigravity.google/docs/hooks?tab=cli, сверено 2026-12-01. Версия CLI и фактический запуск не проверялись.
- ACP v1 требует `loadSession` до `session/load`. `session/cancel` отправляет уведомление, а исходный ответ `session/prompt` подтверждает прерывание через `stopReason`. [Session Setup](https://agentclientprotocol.com/protocol/v1/session-setup), [Prompt Turn](https://agentclientprotocol.com/protocol/v1/prompt-turn), сверено 04.12.2026.
- В Windows-прогоне после `turn.started` завершили только принадлежащий стенду процесс ACP в исходном AgentGeneration. Для операции сохранились один `turn.started`, ни одного `turn.completed` и потеря источника. Прерывание Task сначала вернуло неопределённый исход. `task turn-control` по исходному ID прочитал `applied` с `interrupted` для того же хода. Task возобновил тот же Attempt и native ID в новом Runtime после одобрения бюджетного Gate. Стенд удалён через `stand down`.

## Приёмка

- Doctor сверяет закреплённую версию и успешный запуск agy acp до первого claim.
- На настоящем CLI проверены create/prompt/cancel/resume, hook response, таймаут и общий результат error mapping.
- Оба пути завершения текстовой квоты дают Failure и один и тот же диагностический provider_hint; Hold возникает лишь из структурного сигнала. При переходе с прежней реализации до запуска очереди снимаются только доказанно принадлежащие Antigravity квотные Hold без retry_after и неразрешённой пробы; очистка имеет durable receipt. После разрешения старой пробы maintenance повторяет ту же очистку; остальные ограничения сохраняются.
- При ошибке hook mandatory stop всё равно обеспечен revoke/interrupt/Store, а не hook-ответом.

**Зависит от.** [README.md](README.md), [acp.md](acp.md), [runtime.md](../runtime.md), [hooks.md](../hooks.md), [routing.md](../routing.md), [security.md](../security.md).

**Этап.** [Этап 12: вторая волна и эксплуатация](../../backlog.md#этап-12-вторая-волна-и-эксплуатация).

**Донор:** проверить профиль запуска, timeout границу и удалить чтение квоты из текущей адаптации: plugins/antigravity/src/{profile.rs,host.rs,quota.rs}; историческая квота читала Windows Credential Manager, она не входит в целевой контракт.

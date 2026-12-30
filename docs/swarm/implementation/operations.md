# Эксплуатация: наблюдение, учёт, диск, обновление

> Целевой контракт v2.6, уточнён 01.12.2026. [Архитектура](../ARCHITECTURE.md), [сценарии](scenarios.md), [порядок реализации](../backlog.md).

**Зачем.** Вещи, без которых систему нельзя держать в работе неделями: триггеры, наблюдение чужих сессий, атрибуция, учёт расхода, хранение, часы, диск, обновление и откат. Большинство — вторая волна (этап 12).

**Владеет.** Исполнение триггеров по [config.md](config.md); discover и swarm task adopt; трейлеры и swarm who; usage на Attempt; сроки хранения; порог диска; crash-записи; swarm daemon update (дренаж, замена, откат); Docker.

**Вход.** Event, расписание, структурированный usage, факты диска, команда обновления.

**Выход.** Task/Envelope триггера, read-only представления сессий, расход с источником, уведомления, квалифицированное обновление/откат.

**Инварианты.**
- Действие триггера — только создание Task или сообщение; постоянный отказ отключает одну ревизию с причиной, временный отказ/unknown сохраняет её pending id для повтора или сверки по [config.md](config.md#триггеры-расписание-и-события).
- Процессы, которые Swarm не запускал, он не сигналит никогда.
- Новые claim требуют настроенного резерва `disk_reserve_mb` и возможности durable-записи; 5 % свободного места — предупреждение, а не самостоятельный запрет.
- Локальный профиль работает под учётной записью владельца; операции обслуживания не требуют второй Windows-учётки, отдельного GitHub App или network jail. Более строгие ограничения включаются отдельно и должны быть реально проверены.
- Миграции схемы Store только вперёд, перед миграцией онлайн-бэкап.

**Зависит от.** [daemon.md](daemon.md), [store.md](store.md), [config.md](config.md).

**Статус.** Критерий этапа 12 пока не проверен целиком. Все пункты должны работать на одном проекте, а откат версии должен сохранять задачи.

---

### Триггеры: расписание и события

Два вида — cron и on_event — создают Task либо сообщение через обычный admission. Канонические identity, checkpoint и обработка отказов — [config.md](config.md#триггеры-расписание-и-события). Backpressure и потеря ACK не отключают trigger и не теряют pending firing; повтор использует прежний id. Постоянный отказ отключает только затронутую ревизию с уведомлением. Scheduler владеет operational checkpoint, config API — принятым определением.


For direct trigger admissions, Store records the original firing ID and the
path of stable trigger IDs on the events emitted by the action, in the same
transaction that commits the action and advances the pending
cursor. A different trigger may react, but Store consumes a match without
reserving a firing if its ID is already on that path (even after a revision
edit), or the path has already reached the 256-ID configured fleet bound
across edits. Cron starts a new path. An unreadable cause or a missing
selected Event holds at the existing history-gap fence; a transient
admission retry keeps its firing ID and checks the old receipt first. Older
unmarked events have no recorded path; Store does not reconstruct ancestry
from their sequence, event kind, or present trigger definitions.

Store записывает доказанную цепочку при записи факта Task, включая проверки,
Gate, публикацию, уведомления и события Runtime с точным scope. Для
`task.step_unknown` ожидание origin, сверка push и сверка forge читают один
IntegrationStep по ID и сверяют Task, rev и gen с сохранённым автором.
Неопределённость исхода не меняет происхождение и не разрешает повтор эффекта.
Новый ребёнок получает цепочку при создании. Квитанция рождения привязана
к позиции New в применённом плане или к единственному follow-up в результате
отложенной правки. Удержанный ребёнок и повтор folder intake сохраняют
первоначальное происхождение.

При захвате уведомления о почте Store берёт доказанные пути доставок,
вошедших в счётчик непрочитанных, в порядке доставок. Каждый ID входит один
раз. При достижении лимита продолжение закрыто. Команда уведомления сохраняет
свой ID и этот путь в той же транзакции, что и её события. Связанные native
события получают причину проверенной команды. Для старой квитанции без
маркера подходит только сохранённая причина точного `mail.delivered`.
Без неё известная доставка остаётся во входящих, автоматическое уведомление
возвращает `history_gap`. При отсутствии доказательства у события известного
источника останавливается зависимая реакция. Текущий родитель, содержимое
сообщения и порядок событий не восстанавливают утраченную историю.

The legacy cutover checks configured owner and project automation and retained
Rule, timer and Run outcomes before starting trigger dispatch. Resolve a
reported legacy command with its original ID on the previous release.
The accepted scheduler and manual folder intake share the retained folder source
dedupe. [Trigger configuration and migration](config.md#триггеры-расписание-и-события)

### Наблюдение и атрибуция

Context-note cursor подтверждает обработку факта после принятия производного сообщения либо установленного no-op/конечного отказа. Цель P9h: временная ошибка refs/HEAD/preview/containment в Git branch notice не равна отсутствию зависимости. Повторяется только эта ветка с backoff до меньшего из retry deadline и исходного ID admission window; retention fence и доступность Event также ограничивают повтор. Сохранённая почта того же thread завершает повтор до пересборки payload; после возможного COMMIT нельзя менять запрос под прежним ID. Некорректный факт или исчерпанное окно получает persisted local Owner notify через существующий x.user.notify до продвижения cursor. Если общий retention уже удалил Event, существующий gap handler сохраняет видимый исход с пропущенным диапазоном seq до checkpoint; payload не восстанавливается по догадке. Это ограничивает задержку следующих context notes; Store failure не подменяется успешным checkpoint. Нынешний worker ещё логирует ошибку или gap и пропускает факт. Новый outbox или broker не требуются.

- `agent.get` and `agent.result` let an Agent read the native children registered directly to its authenticated generation. `agent.result` binds that grant to the child's generation even when the caller omits it. The child-cohort notice names stalled children or children with an open turn and lost observation, and gives a result command for each. The Store rechecks both the grant and current activity before enqueuing the notice.
- External session inventory uses the selected profile's bounded native discovery and is read-only. To recheck a selected row, run `swarm discover --profile PROFILE --scope NATIVE_SCOPE --check-adoption NATIVE_REF --project PROJECT --route ROUTE`. Supply the same `--after`, `--limit` and archive selection used for that page. The Owner preflight checks the exact row, Project checkout and configured Task route. When discovery cannot establish writer release, the preflight reports a custody refusal. Task adoption requires that proof before committing the Task, Attempt and adoption receipt. Swarm never signals an external process.
- Existing external observers keep their committed results and attach receipts. `agent.history` serves the retained subject for the current observer generation. Logical detach fences that binding and leaves native custody unknown. The daemon refuses fresh observer attachments and directs callers to inventory or Task adoption.
- The initial adoption start binds the selected external session. Later starts on the same Attempt use its retained Runtime and session evidence. A Project registration change holds the adopted Task and reports the refusal to the Owner. After rollback, an unbound adoption start with no Runtime journal evidence settles as refused without sending again. Retained journal evidence keeps the start fenced when the matching process custody is missing.
- `swarm task adopt REQUEST.json` admits an exact released Muse session for the selected Windows Task route. The request contains `id`, `definition`, `route_id` and `native` with `native_scope` and `native_ref`. Use a direct Task with no dependencies and the Project's registered checkout as the session's original workspace. Claim admission still applies the accepted workflow, capacity and scope checks. An admitted receipt records the Task, Attempt and original `start_id`. Repeat the same request and ID after a lost reply. If the Owner cancels while adoption is pending, that readback reports `cancelled` without an Attempt or `start_id`, and the native session reservation is released. Older CLI versions that reject the `cancelled` response can read the terminal Task status with `swarm task get`. The Runtime resumes the admitted session by ID with the managed Task Workspace as ACP working directory.
- Атрибуция (этап 12): подтверждённый stop сохраняет WIP-коммит Task с трейлерами Swarm-Task и Swarm-Gen; `swarm who --project PROJECT` сохраняет обычный обзор Agents и дополнительно показывает ограниченный список областей Task и точных WIP/merge OID только после проверки Git-трейлеров в checkout и common-dir зарегистрированного проекта. Это project selector, не фильтр по пути; отсутствующие или недоказанные коммиты остаются без атрибуции.
- `swarm autonomy` reads Swarm autonomy counts for the last 24 hours (owner only).

### Учёт, хранение и диск

- Расход: Attempt хранит usage (токены вход и выход, стоимость, если известна; source = provider/estimate/unknown), число ходов и исход хода (success, failed, interrupted) из структурированных событий харнесса.
- `swarm usage --task TASK` and Fluent Task detail show recent turns per retained Attempt, its recorded active wall time, and native child turns linked to the parent turn. Task detail reads a committed snapshot on a read-only connection. The usage summary covers the displayed Attempt turns and labels its scope when earlier turns are omitted. Token subtotals sum reported values. Billed USD and estimated USD appear separately. Missing USD evidence and unresolved turns leave the complete USD amount unknown. A resumed Attempt keeps its accounting, while replacement Attempts and split children keep their own ledgers. Agent, project and tree usage reads show recent turns by Agent and include registered native children. Codex child model evidence comes from its own session's exact turn record or a reroute notification for that child turn. Missing model and token evidence stays unknown. Input, cache and reasoning counters retain their native attribution and may overlap.
- A late turn report adds evidence to the exact original source and turn after its terminal receipt, including the frozen revision for Task receipts. A provider charge stays in its original unit. A Task Runtime's own turn can show an estimate from its frozen route price when no provider charge was reported. Native child charges use the child's reported evidence.
- `swarm task get --task-id TASK --section detail` and Fluent Task detail show retained Attempt history, native turn and source receipts, and the Stop scope and exact OIDs recorded for stop-time WIP. The bounded read reports truncation.
- Хранение: Event — 30 дней; Stop, Verdict и Gate — без срока; Delivery в финале — 7 дней; id внешних вызовов — 7 дней, повтор отсутствующего receipt старше окна получает id\_expired, а не исполняется заново. Точный сохранённый receipt продолжает readback исхода. При миграции Store отсутствующий id из прежнего окна остаётся fenced, а retention watermark движется только вперёд вместе с удалением receipt, поэтому откат системных часов не оживляет удалённый id. Pending trigger сохраняет необходимые source/definition и admission receipt до разрешения по config.md; runtime journal ограничен по байтам и кадрируется с CRC. Обрезается только структурно неполный последний кадр; полный кадр с ошибкой CRC/sequence требует recovery, не молчаливого пропуска. При переполнении CLI агента получает ошибку, а не ложный успех. Формат и восстановление Runtime journal — [runtime.md](runtime.md).
- При обрезке неполного хвоста демон один раз записывает в диагностику идентификатор запуска, номер кадра и число отброшенных байтов, без содержимого. При повреждении полного кадра Task проверьте причину в Owner Inbox и подтверждение Stop в `swarm task get`. Сохраните журнал, сверьте результаты в Workspace и внешние эффекты: выход процесса не доказывает, что работа не выполнена. После сверки используйте `swarm task resume`, для смены исполнителя — `swarm task move`, для отказа от продолжения — `swarm task cancel`. Исправлять байты журнала для закрытия Stop не требуется.
- `swarm maintenance run` applies the bounded retention pass now and reports pruned counts (owner only).
- Store retention cadence does not require a full private Git collection. P7b3 keeps work-truth GC under its existing owner and exclusive lane, with threshold-based explicit Git maintenance and a bounded cadence; no-detach keeps that lane tied to the actual process. Its maintenance invocation must override the normal gc.auto=0 suppression deliberately, while ordinary Git calls keep it. Object expiry respects retained refs and recovery obligations; an empty SQLite retention pass does not itself justify gc --prune=now.
- `swarm store retention-preview` estimates retention effects from a read-only snapshot; `swarm store compact` rebuilds the Store offline with the daemon stopped (owner only).
- Диск: доля свободного места ниже 5 % даёт предупреждение, а не универсальный запрет запуска на большом томе. Новые claim закрываются при свободном месте ниже настроенного `disk_reserve_mb` (стартово 256 МиБ) или невозможности принять обязательную запись/подготовить worktree. Настройка задаётся владельцем; ошибки фактической записи всегда обрабатываются по Store-контракту. Workspace сохраняет WIP после подтверждённой остановки поколения ([daemon.md](daemon.md), раздел 3). Отката хода в целевой модели нет ([task-controller.md](task-controller.md), «Ход работы»).
- Если запись Store не проходит из-за полного диска/IO error, dispatch закрывается; принятая Task не продолжает запуск новых side effects. Известные local Runtime можно best-effort физически остановить; если `task.stop` не получил durable Store commit, клиент получает `degraded/unavailable`, а не подтверждение принятого stop. После освобождения места Swarm сверяет SQLite, Runtime journal и Git, прежде чем открывать dispatch. Секреты, команды или состояние задач не удаляются автоматически ради продолжения работы.
- After a panic, recovery imports a short reason and action from the private marker into the Owner inbox. The backtrace does not enter mail.

### Освобождение места

`swarm cleanup plan` показывает пути и объёмы. `cleanup apply` заново проверяет выбранное, `apply-all` — весь охват. Занятый каталог остаётся до следующего прохода. Перед запуском действует резерв свободного места.

Автоуборка через 7 дней удаляет временные каталоги и журналы Runtime со всеми сегментами, когда поколение Agent и связанный Attempt больше их не используют. Тот же срок действует для журналов в `plugins/interrupted`, файлов старого формата обновления, оставшихся `owner-rules.md` Claude и осиротевших каталогов `-agy`. `eliot.db.backup` не затрагивается.

Claude убирает правила вместе с конфигурацией MCP при выходе. Каталог `-agy` хранит нативную сессию Antigravity: продолжение чата может использовать каталог первого поколения. Для Agent попытки автоуборка удаляет его после выхода процесса и завершения или отмены Task, не дожидаясь семи дней.

При старте и событиях Task Git заново пробует удалить worktree без принуждения. Правки, включая изменения карточки, требуют Keep / Discard с подтверждением удаления. Невлитую ветку сохраняем. Archive скрывает чат, Delete удаляет его записи и личную папку, не проект. Рекурсивная уборка не выходит из каталога Swarm и не следует ссылкам.

Для удаления и архивации сессии Codex берём текущую программу, но сохраняем исходные домашний каталог и хранилище сессии.

### Рестарт, обновление, откат, упаковка

- `swarm daemon update` drains the old daemon, takes a SQLite backup as `eliot.db.backup`, then starts the candidate. The candidate migrates the database and must answer before the update succeeds. If it does not answer, stop it, restore the backup with SQLite and start the previous binary. Keep one backup; remove it at the next update after success. No backup metadata or evidence may block startup.
- Restart skips queued input for ended generations and cancelled Tasks. A chat without a process or without native progress for 30 minutes does not block restart. Dispatched commands still settle.
- `daemon install` selects the initial image. A scheduled update requires its supervisor to be running; it starts the selected image after the updater releases the operator lock.
- On Windows, `swarm app install` copies the running release's `swarm.exe` and `swarm-desktop.exe` to the current user's private `%LOCALAPPDATA%\Programs\Eliot Swarm` directory, adds the Start Menu shortcut and HKCU Uninstall entry, and never enables autostart. No administrator rights are needed. Before install or uninstall, verify the folder marker (`app-install.json`) and registry `InstallId` against the SHA-256 identity of the SID and canonical path, and the shortcut against the expected desktop path. Never adopt an unmarked folder or key. Repeat installation to repair missing files or registrations. Both commands accept `--dry-run`. `swarm app uninstall` drains this data directory's daemon and waits for its exit, removes its autostart, shortcut, Uninstall entry and app files, and prints the retained data directory. Locked images get unique temporary names in TEMP or beside the app directory on the same volume. Any retained path is reported.
- Only the data directory selected at desktop startup is eligible for installed app refresh or rollback. A stand, a private AppData override or another root must leave the account installation untouched. Without an installation marker, skip the app step before checking write access. After a ready decision, `swarm daemon update` refreshes installed files from staged images whether or not the desktop is running. Replace only a live companion that the updater started and recorded (PID and creation time). Never reopen an exited one. Windows launched from the shortcut stay open; the updater does not look for them. If refresh fails, use the staged companion instead, report `partial` and retain the backup. Rollback happens before app refresh and leaves installed files alone.
- Stand check: after both update and rollback on a separate root, verify that neither installed hash changed. In an isolated Windows account with the desktop's selected root, verify both installed hashes against the staged or retained release, the recorded companion's PID with its window open and closed, the unchanged shortcut window and the `app` result in `daemon update --json`.
- A session journal that does not match the database is moved aside; its chat is shown as interrupted and remains resumable. Other journals and old update artifacts never block startup and may be ignored or aged out.
- A retained `prepare_restart` receipt records the original admission. Only its matching live lease holds the fence. After expiry, cancellation or daemon restart, use a new preparation ID. Replaying the old ID leaves its receipt unchanged and cannot renew the lease.

#### Update and rollback runbook

- A release is eligible for production after successful [release tests on Stage](../../../.agents/skills/swarm-build-test/SKILL.md) (Owner decision `01MASSSR72G6V16G62Y4QFT7ZH`, rev `1`).
- If a checkout permission journal survives an interrupted removal, use the previous compatible release to restore permissions before retrying. Do not clear that journal by hand.
- Before production rollout, migrate a disposable SQLite copy with `--operator-check-store <private-dir>/.eliot.db.update-check.tmp`. Rehearse on an authorized private stand, never on production.
- Check `daemon update --json`: `ready` means status answered, `partial` means a Resume or desktop step needs attention. On `rolled_back` check the previous release with `status`; on `rollback_failed` read `rollback_error` and retain the backup. After a crash check status first and start normally if offline.
- Before rolling back to `79e5e5df`, settle or cancel every Task awaiting executor replacement because its route changed. Verify that none remains in `gate:replace_executor` with reason `route_changed`. That release cannot decode the reason and stops the entire Task controller.
- Before rolling back to `6d73aab0`, cancel Tasks with findings in saved local work: that release would hand the flagged snapshot to a replacement executor.
- Before rolling back to a release that approves individual pushes, decide all open merge Gates. If a Gate was still open at rollback, edit that Task on the previous release to restart admission. The previous release supersedes an unpublished Candidate approval and asks for a decision on the prepared push.
- Дедлайны хода и инструмента — elapsed-time интервалы на монотонных часах; локальный сон ОС не учитывается, remote provider session продолжает учитываться по её фактам. Абсолютные `Grant.expires`, JWT `exp`, cron timestamps и сроки хранения — UTC wall time и перепроверяются при wake/start. Старый monotonic Instant/tick не используется после reboot. При скачке системных часов назад Swarm временно не выпускает remote-вызов, пока clock status не станет надёжным; сдвиг вперёд может закрыть expiry раньше, но не продлевает доступ. Часы и восстановление подробно описаны в [runtime.md](runtime.md) и [remote-mcp.md](remote-mcp.md).
- Linux в контейнере (вторая волна): Dockerfile с закреплёнными версиями CLI харнессов; учётные данные монтируются только для чтения на харнесс, в образ не запекаются.

## Внешний CI (раздел 11а)

- Внешний CI: forge-плагин читает check runs GitHub по запушенному кандидату в CheckRun с source = ci; workflow может требовать их как обязательные.

## Приёмка

Сценарии [12, 22–23](scenarios.md): повтор триггера не дублирует Task, чужой процесс не получает сигнал, нехватка диска закрывает claim, потеря ACK не теряет расход. Обновление с несовместимой схемой не запускает старый бинарник на ней; откат не оживляет отменённые задачи. Каждый адаптер и упаковка квалифицируются на реальном проекте.

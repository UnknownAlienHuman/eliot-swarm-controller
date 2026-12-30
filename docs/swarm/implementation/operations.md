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

**Статус.** Критерий этапа 12 пока не проверен целиком. Все пункты должны работать на одном проекте, а откат версии должен сохранять задачи. Частичные проверки — в [STATUS.md](../STATUS.md).

---

### Триггеры: расписание и события

Два вида — cron и on_event — создают Task либо сообщение через обычный admission. Канонические identity, checkpoint и обработка отказов — [config.md](config.md#триггеры-расписание-и-события). Backpressure и потеря ACK не отключают trigger и не теряют pending firing; повтор использует прежний id. Постоянный отказ отключает только затронутую ревизию с уведомлением. Scheduler владеет operational checkpoint, config API — принятым определением.


For direct trigger admissions, Store records the original firing ID and the
path of stable trigger IDs on the events emitted by the action, in the same
transaction that commits the ordinary receipt and advances the pending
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
- `swarm task adopt REQUEST.json` admits an exact released Muse session for the selected Windows Task route. The request contains `id`, `definition`, `route_id` and `native` with `native_scope` and `native_ref`. Use a direct Task with no dependencies and the Project's registered checkout as the session's original workspace. Claim admission still applies the accepted workflow, capacity and scope checks. An admitted receipt records the Task, Attempt and original `start_id`. Repeat the same request and ID after a lost reply. Swarm checks for the original receipt before probing native custody again. If the Owner cancels while adoption is pending, that readback reports `cancelled` without an Attempt or `start_id`, and the native session reservation is released. Older CLI versions that reject the `cancelled` response can read the terminal Task status with `swarm task get`. The Runtime loads an admitted session into its managed Task Workspace and verifies its effective working directory before sending Task input. Replay from a backup preceding admission restores the original receipt and leaves any recorded start unresolved for readback.
- Атрибуция (этап 12): подтверждённый stop сохраняет секрет-сканированный WIP-коммит Task с трейлерами Swarm-Task и Swarm-Gen; `swarm who --project PROJECT` сохраняет обычный обзор Agents и дополнительно показывает ограниченный список областей Task и точных WIP/merge OID только после проверки Git-трейлеров в checkout и common-dir зарегистрированного проекта. Это project selector, не фильтр по пути; отсутствующие или недоказанные коммиты остаются без атрибуции.
- `swarm autonomy` reads Swarm autonomy counts for the last 24 hours (owner only).

### Учёт, хранение и диск

- Расход: Attempt хранит usage (токены вход и выход, стоимость, если известна; source = provider/estimate/unknown), число ходов и исход хода (success, failed, interrupted) из структурированных событий харнесса.
- `swarm usage --task TASK` and Fluent Task detail show recent turns per retained Attempt, its recorded active wall time, and native child turns linked to the parent turn. Task detail reads a committed snapshot on a read-only connection. The usage summary covers the displayed Attempt turns and labels its scope when earlier turns are omitted. Token subtotals sum reported values. Billed USD and estimated USD appear separately. Missing USD evidence and unresolved turns leave the complete USD amount unknown. A resumed Attempt keeps its accounting, while replacement Attempts and split children keep their own ledgers. Agent, project and tree usage reads show recent turns by Agent and include registered native children. Codex child model evidence comes from its own session's exact turn record or a reroute notification for that child turn. Missing model and token evidence stays unknown. Input, cache and reasoning counters retain their native attribution and may overlap.
- A late turn report adds evidence to the exact original source and turn after its terminal receipt, including the frozen revision for Task receipts. A provider charge stays in its original unit. A Task Runtime's own turn can show an estimate from its frozen route price when no provider charge was reported. Native child charges use the child's reported evidence.
- `swarm task get --task-id TASK --section detail` and Fluent Task detail show retained Attempt history, native turn and source receipts, and the Stop scope and exact OIDs recorded for stop-time WIP. The bounded read reports truncation.
- For inherited checkpoint reservations see [Legacy checkpoint recovery](#legacy-checkpoint-recovery).
- Хранение: Event — 30 дней; Stop, Verdict и Gate — без срока; Delivery в финале — 7 дней; id внешних вызовов — 7 дней, повтор отсутствующего receipt старше окна получает id\_expired, а не исполняется заново. Точный сохранённый receipt продолжает readback исхода. При миграции Store отсутствующий id из прежнего окна остаётся fenced, а retention watermark движется только вперёд вместе с удалением receipt, поэтому откат системных часов не оживляет удалённый id. Pending trigger сохраняет необходимые source/definition и admission receipt до разрешения по config.md; runtime journal ограничен по байтам и кадрируется с CRC. Обрезается только структурно неполный последний кадр; полный кадр с ошибкой CRC/sequence требует recovery, не молчаливого пропуска. При переполнении CLI агента получает ошибку, а не ложный успех. Формат Store/control.log и восстановление полного диска — [store.md](store.md), runtime journal — [runtime.md](runtime.md).
- При обрезке неполного хвоста демон один раз записывает в диагностику идентификатор запуска, номер кадра и число отброшенных байтов, без содержимого. При повреждении полного кадра Task проверьте причину в Owner Inbox и подтверждение Stop в `swarm task get`. Сохраните журнал, сверьте результаты в Workspace и внешние эффекты: выход процесса не доказывает, что работа не выполнена. После сверки используйте `swarm task resume`, для смены исполнителя — `swarm task move`, для отказа от продолжения — `swarm task cancel`. Исправлять байты журнала для закрытия Stop не требуется.
- `swarm maintenance run` applies the bounded retention pass now and reports pruned counts (owner only).
- Store retention cadence does not require a full private Git collection. P7b3 keeps work-truth GC under its existing owner and exclusive lane, with threshold-based explicit Git maintenance and a bounded cadence; no-detach keeps that lane tied to the actual process. Its maintenance invocation must override the normal gc.auto=0 suppression deliberately, while ordinary Git calls keep it. Object expiry respects retained refs and recovery obligations; an empty SQLite retention pass does not itself justify gc --prune=now.
- `swarm store retention-preview` estimates retention effects from a read-only snapshot; `swarm store compact` rebuilds the Store offline with the daemon stopped (owner only).
- Диск: доля свободного места ниже 5 % даёт предупреждение, а не универсальный запрет запуска на большом томе. Новые claim закрываются при свободном месте ниже настроенного `disk_reserve_mb` (стартово 256 МиБ) или невозможности принять обязательную запись/подготовить worktree. Настройка задаётся владельцем; ошибки фактической записи всегда обрабатываются по Store-контракту. Workspace сохраняет WIP после подтверждённой остановки поколения ([daemon.md](daemon.md), раздел 3) и при обнаружении несохранённых изменений перед уборкой terminal Task. Отката хода в целевой модели нет ([task-controller.md](task-controller.md), «Ход работы»).
- Если запись Store не проходит из-за полного диска/IO error, dispatch закрывается; принятая Task не продолжает запуск новых side effects. Известные local Runtime можно best-effort физически остановить; если `task.stop` не получил durable Store commit, клиент получает `degraded/unavailable`, а не подтверждение принятого stop. После освобождения места Swarm сверяет SQLite, control.log/runtime journal и Git, прежде чем открывать dispatch. Секреты, команды или состояние задач не удаляются автоматически ради продолжения работы.
- A daemon panic writes a private marker with the process identity and a bounded, redacted backtrace. On recovery the Store commits one informational Owner Envelope for that identity before Swarm removes the marker. An unavailable Store or interrupted removal leaves the original marker for replay. Status and relevant diagnosis show the previous crash and recovery action. A permanent startup refusal retains its own evidence and identity until recovery.

The daemon checks the Store and destination volumes before new launches, turns,
and build-capable checks. On Windows, a volume below the accepted reserve first
gets a bounded reclamation pass over measured tagged caches in eligible Agent
worktrees on that volume, largest first. The daemon rechecks free space before
each removal and before it decides whether to hold. If the volume remains below
reserve, it holds new effects and records one Owner Envelope per affected volume.
Queued work checks the reserve again on retry. Stop, cancel, and readback can
still reconcile custody.

`swarm status` and `swarm doctor` share the disk report. The managed total is
the logical size of the daemon's artifact, worktree, and plugin directories.
The latest complete cleanup sweep separately reports measured bytes of remaining
registered candidates, bytes eligible for removal, and held bytes and counts by
reason. Automatic cleanup measures held directories independently of the sweep.
Pending or unavailable measurements count as unmeasured. Later sweeps can
reuse a completed size while the artifact still matches its registration.
A stuck filesystem read occupies a measurement slot while cleanup continues.
The report shows logical sizes of scanned paths and excludes unregistered
external directories.

The artifact sweep writes `cleanup.automatic` only for removals and failed
removal attempts. To verify, let a plan-only sweep finish its directory
measurements and check that status shows the sweep without a new event.
For a mixed page, compare the event with the `cleanup.apply` receipt.
Exclude planning failures and paths that were already absent.

On Linux, a concurrent replacement of an intermediate component with a
symlink can make advisory measurement read metadata outside the artifact.
The measurement performs no deletions and supplies no removal authority.

On Windows, a bounded sweep reclaims frozen-profile scratch in a managed
worktree after the Agent generation is terminal and its custody is closed.
The sweep also runs when automatic whole-worktree cleanup is disabled. A
change in the checkout can trigger a recheck. During a daemon boot, the sweep
logs a persistent refusal for an Agent generation when it first sees that
refusal or when the diagnosis changes. The
worktree, Git refs, tracked files, and changes outside the declared scratch
stay available. The sweep records removed scratch in `cleanup.automatic` as
worktree cache reclamation. Legacy checkouts without a creation witness can
use their registered worktree and Git administration directory identities.
Both pinned directories must match the ledger, link back to the same checkout,
and predate its registration and last settled workspace record. This evidence
authorizes only frozen-profile scratch. Stand expiry uses the registered stand
identity, expiry, and custody evidence.

On Windows, frozen Agent setup and newly spawned Agent and Task Attempt
Runtimes receive their own `TEMP`, `TMP` and `TMPDIR` under the managed data
root, outside the checkout. The Owner and daemon keep their own environment.
Each automatic Runtime retention pass checks all scratch records independently
of the one journal chain selected for backup verification. Scratch is eligible
when the owning Agent is terminal, the exact Attempt is stopped, or its Task
is done or cancelled. A parked or lost Attempt on a nonterminal Task keeps its
scratch for possible resume. The exact start must have closed process custody,
and any workspace setup must have settled. These receipts cover known Runtime
and setup processes. A worker launched outside that custody can outlive Stop.
Cleanup checks the recorded directory identity and Windows custody before
removal. If the directory is already absent, the pass can still retire the
unchanged record. A running Runtime keeps its original environment when a
daemon reconnects. Legacy directories in system temp have no recorded
ownership and remain outside this pass.

Whole-worktree cleanup of a terminal Agent keeps tracked changes and any
untracked or ignored files outside verified tagged caches.
Cleanup pins the current HEAD and both commit IDs in every retained HEAD
reflog record before removing the checkout. Worktrees in the same common Git
directory share one immutable `refs/eliot/retired/commits/<oid>` pin per
commit. The pins survive pruning of ordinary tracking refs. Older per-Agent
retirement refs remain in place. The recorded launch branch identifies the
removal receipt.

Cleanup clears verified tagged caches with the guarded cache remover. It
rechecks the checkout's content and pinned history under the repository write
reservation, then uses Git's normal non-force removal. On restart, a removal
that reached no native removal dispatch releases its reservation for retry.

On Windows, Task whole-worktree cleanup checks the cache tag, index and HEAD,
then compares two snapshots of names and file identities. It unlinks only
the pinned names inside the approved cache. Cargo hard links can have other
names outside the cache. Those names and their file attributes survive.

A cleanup step that waits writes nothing while nothing changes: a repeated
wait with the same state and outcome advances neither the step nor its event.
Only a completed read that contradicts the stored record becomes an Owner wait
with no timer: an Owner decision on a gate, a checkout outside the managed
root, uncommitted or uncovered content, a missing repository or registration,
an archive ref that points elsewhere, or protected content that only the Owner
can move or rename. Every other outcome keeps a retry about every 30 seconds
while the daemon runs, held in the dispatcher's memory rather than the row,
until a read succeeds or the record changes. The Owner sees the retry through
the dispatcher's wait, not through an Owner action; a daemon start, a Task
event, the decision, or a cleanup command tries the step again sooner.

For a done or cancelled Task with confirmed writer exit, cleanup checks the
generated card and the archived checkout. If tracked or untracked edits lack
coverage before the cleanup Gate, the same private-index capture and secret
scan used at Stop can preserve them. The planned Step records the additional
`removal_wip` before creating `refs/swarm/wip/<commit>`. A retry carries that
proof forward. The original archive and Stop receipt stay unchanged.

A missing managed worktree can be proved from its first missing path component under a readable ancestor. Reconcile the observation only after rechecking the ancestor, retained branch and physical absence of the exact Git admin path in the existing registration. A Git listing alone is not proof: a damaged entry can be missing from that listing. If a registration remains, retain it with the custody reason. Never run Git worktree removal on a missing path: a checkout might reappear, and an unreadable path is not proof of absence. If both the frozen source checkout and its Git common directory are proved absent, the row still closes through the existing cleanup of that Workspace instead of staying unsettled: the final phase is kept with the absence evidence, the checkout proven gone while the branch stays unverified and unretained, never merged. The Owner gets one line naming how many rows closed this way, not one item per row. An empty remaining directory is reclaimed the same way, but only after the checkout identity and the exit of its writer are proved. A still-existing checkout is never removed by this path; when its repository is gone although the checkout survives, the row waits visibly without a timer. A repository or checkout that returns later is left untouched and re-enters ordinary reconciliation; an inconclusive read or either path returning does not suppress it. For a Task the same proof either closes the row as removed with its repository-absent outcome or, when the row must stay (for example a parked Attempt keeps it), leaves a visible repository-absent wait with no timer instead of retrying the read error. An analysis holds a Task checkout only while its Task is live; a finished Task releases it for ordinary cleanup.

A finished Task's retained branch or pull request record settles from one read of
its project's registered origin. The daemon lists the origin's heads once per
project and compares every retained ref of that project's finished Tasks: a ref
the origin no longer advertises closes locally as removed, whatever folder it
was recorded with. A ref the origin still advertises, or an origin that cannot
be read, keeps the record retained without a timer. The sweep deletes nothing
on the origin and never contacts the forge. It runs once at daemon start and
after a project registration change, never on a clock. Without a registered
origin the records stay retained.

Clean checkouts use normal Git removal. For covered edits, cleanup moves the
checkout aside and verifies the staged copy again before forced removal.
Each index entry must match the parent or WIP, and the files must match the
WIP. A third staged version, edited card, ignored files outside admitted
caches, failed scan or uncertain custody keeps the checkout for inspection.

Commits reachable only from worktree-private Git refs such as
`refs/worktree/*` remain outside retention.

On Windows, the cleanup owner also sweeps rebuildable caches in retained managed worktrees.
A child directory with a regular `CACHEDIR.TAG` bearing the
[Cache Directory Tagging Specification](https://bford.info/cachedir/)
signature is eligible after its
Agent becomes terminal or its Task Attempt ends, is superseded, or belongs to
a done or cancelled Task. Committed workspace and writer custody must still
permit removal. Cache previews and removal exclude any directory that overlaps
a tracked path in the worktree's Git index or HEAD. If that check is unavailable
or its evidence changes, removal is refused. The final check runs while
the worktree's index, HEAD, and any branch referenced by HEAD are locked.
The locks stay held through removal. Configured Windows scratch directories
use the same Git proof as tagged caches.
The bounded maintenance pass rechecks custody and the worktree identity
recorded at creation, then reserves the worktree before opening exclusive
handles. Resume carries the creation identity forward. If a previous Resume
dropped it, the registered Agent checkout can use a retained verified creation
event bound to the same worktree. Tagged-cache discovery requires that creation
evidence and a matching directory identity.
The worker holds that reservation through cleanup while the Store remains available.
An overlapping writer can retry after the reservation clears. Previews use
read-only handles. The remover checks Git evidence and directory identity,
refuses links, mount crossings, nested Git repositories and stand markers, and
preserves the checkout, its branch, and files outside the cache, including dirty
source. An unresolved historical turn can keep a whole worktree while its cache
remains eligible once writer custody is closed.

The reserve-triggered pass uses the same terminal Agent and writer custody
checks as maintenance. Live Agents keep their caches, including when idle.
Job membership alone cannot rule out writers outside Swarm's custody.
Terminal eligibility relies on recorded custody and cannot establish that
an external worker has exited.

Linux skips tagged worktree cache cleanup.

On Windows, Owner `swarm cleanup plan` lists eligible cache paths and measured bytes in
`worktree_caches`. The CLI checks the daemon's `api.help` schema and the
process identity in `daemon.json` before opting in. Cache previews accompany
artifact pages. The plan continues only while more cleanup candidates remain.
If the preview reaches its time or size budget, the response reports an
inventory issue. Legacy requests retain their existing
page format. A daemon restart starts an enhanced preview again from its first
page. An unmeasured present item has unknown bytes. Hard-linked
files contribute once when the last link is reclaimed. The automatic cleanup
event includes bytes already reclaimed if removal stops partway. Qualification
builds a Cargo target in a stopped Agent's worktree and in a superseded Attempt's
worktree, reads the measured bytes, and checks that source and refs survive.

On Windows, Owner `swarm cleanup plan --stopped-worktree-holds` pages retained
stopped Agent worktrees separately from applyable plans. Each held worktree
reports the current Agent generation, the first refused custody or checkout
identity check, and any measured bytes from Git-screened tagged caches. A
partial measurement is marked incomplete. Follow `--after` even if a page
contains no holds. The diagnostic creates no removal receipt or cleanup plan.

Owner `swarm cleanup plan --stopped-older-than UNIX_MS` selects only managed
worktrees whose current Agent generation stopped before the cutoff. Apply
rechecks the exact stopped generation, checkout, clean contents and HEAD. The
HEAD must be reachable from a fresh remote default or branch advertisement.
Worktree-private refs, unverified work, and transferred custody keep the
checkout. Removal uses the existing worktree receipt and leaves branch refs
and Agent history available.

**Донор:** `crates/eliot-daemon/src/router/task_records.rs`, `crates/eliot-store/src/task_attempts.rs` and `crates/eliot-daemon/src/work_truth_repo.rs` supply the Stage 12 Task detail paths. `crates/eliot-daemon/src/router/cleanup/worktree_cache.rs` owns the cache pass and preview; P7b1 removes only its periodic discovery, keeping explicit preview and disk-pressure reclamation. `crates/eliot-store/src/cleanup.rs` and Task Attempt custody verify that writers are settled. Terminal Task cleanup pins cache names in `crates/eliot-daemon/src/platform/script_file.rs:1389,1679,1873`, journals late WIP in `crates/eliot-store/src/task_integration/cleanup.rs:237` and verifies coverage in `crates/eliot-daemon/src/workspace_git.rs:2438` before removal.
Use [scenario 34](scenarios.md) to check startup and upgrade against `crates/eliot-store/src/schema.rs:215`, `crates/eliot-daemon/src/update_backup.rs:779`, `crates/eliot-daemon/src/work_truth.rs:906` and `crates/eliot-daemon/src/router/restart.rs:432`.

#### Legacy checkpoint recovery

The Owner inbox lists each pending `checkpoint.restore:<id>`. Preserve the private checkpoint refs, Store, WAL, and checkout before recovery. Versions before 127 have no intent table. Version 127 added the original checkout and Git common directory, and 128 added namespace and custody error fields. An unbound pending receipt remains Unknown without reserving a guessed path. Both applying states fence the original checkout, its ancestors and descendants, and Git writers sharing its common directory. Before rolling back to a release without this gate, verify that its Store has no unresolved reservations before opening dispatch.

A copy can predate later file or index changes (see #2218, legacy writer at 8d2660f3). Never replay the restore. On writable open, Workspace releases only a matching original success with no outstanding custody evidence. It reconstructs the old request digest using the retained ref, Agent, generation and checkout. A different path spelling can prevent proof. Keep the reservation if evidence is missing or contradictory.

For a snapshot taken before completion, prefer the complete matching Store and WAL. To recover one missing outcome, stop the daemon and verify the original writer has exited, the exact checkout and common directory still identify the original worktree, and its HEAD, index and files agree with the retained checkpoint and later successful receipt. Use an offline **copy** of the upgraded Store. Attach the verified later Store snapshot with its WAL as read-only `proof` and bind the original `:id`, `:workspace` and `:common_dir` exactly. In an immediate transaction run the following statement.

```sql
UPDATE main.writes AS w SET result = s.result
FROM proof.writes AS s, main.checkpoint_restore_intents AS r
WHERE w.id = :id AND w.principal = 'owner' AND w.method = 'checkpoint.restore'
  AND w.result = 'null' AND r.id = w.id
  AND r.workspace = :workspace AND r.common_dir = :common_dir
  AND r.writer_boot IS NULL AND r.writer_identity IS NULL
  AND r.writer_namespace IS NULL AND r.custody_error IS NULL
  AND s.id = w.id AND s.principal = w.principal AND s.method = w.method
  AND s.payload_digest = w.payload_digest AND s.created_at = w.created_at
  AND json_type(s.result, '$.Ok') = 'object'
  AND NOT EXISTS (SELECT 1 FROM proof.checkpoint_restore_intents WHERE id = w.id)
  AND (SELECT id FROM main.store_identity WHERE singleton = 1)
    = (SELECT id FROM proof.store_identity WHERE singleton = 1);
```

Require exactly one changed row and successful integrity and foreign-key checks before committing the copy. Reopen it through the writable Store and check that only the intended reservation cleared and the original result remains. If any check fails, discard the candidate and retain the original evidence. Follow normal Store recovery and journal verification before returning to service. Never edit a signed backup, clear custody fields or drop an intent by hand.

### Рестарт, обновление, откат, упаковка

- `swarm daemon update` verifies an immutable release image, drains integration and settles Runtime custody before stopping the old daemon. If a session cannot safely resume, the update waits for the work to finish and reports why. Only an unsupervised update launches directly. Scheduled updates require a live supervisor and two releases supporting restart exit 75. Run `swarm daemon install` again on older installations and keep the registered supervisor binary at its stable path.
- Install selects the initial image and keeps it when that release is already selected and running; otherwise reinstall writes a new selection, which also releases a Release hold; it reports when the selected release takes effect. After committed exit and backup verification the updater hands the staged path, SHA-256, restart and backup IDs to the supervisor as an open handoff. While the updater owns the transition the supervisor starts only such an open handoff, never an earlier selection. Launch from the image directory. Before a health decision only that attempt with its sealed backup can boot. The decision must match both IDs, path and hash. A partial or retained candidate can restart; rollback requested, recovery required or conflicting evidence blocks it. A checked rollback hands the retained previous image to the supervisor as an attempt-marked handoff and records the handoff decision under the handoff id before the start, so the previous release boots without the upgrade attempt and the selection stays readable after its backup is gone. Qualify by interrupting the updater before selection, after migration and after ready, checking the running hash and schema.
- On Windows, `swarm app install` copies the running release's `swarm.exe` and `swarm-desktop.exe` to the current user's private `%LOCALAPPDATA%\Programs\Eliot Swarm` directory, adds the Start Menu shortcut and HKCU Uninstall entry, and never enables autostart. No administrator rights are needed. Before install or uninstall, verify the folder marker (`app-install.json`) and registry `InstallId` against the SHA-256 identity of the SID and canonical path, and the shortcut against the expected desktop path. Never adopt an unmarked folder or key. Repeat installation to repair missing files or registrations. Both commands accept `--dry-run`. `swarm app uninstall` drains this data directory's daemon and waits for its exit, removes its autostart, shortcut, Uninstall entry and app files, and prints the retained data directory. Locked images get unique temporary names in TEMP or beside the app directory on the same volume. Any retained path is reported.
- Only the data directory selected at desktop startup is eligible for installed app refresh or rollback. A stand, a private AppData override or another root must leave the account installation untouched. Without an installation marker, skip the app step before checking write access. After a ready decision, `swarm daemon update` refreshes installed files from staged images whether or not the desktop is running. Replace only a live companion that the updater started and recorded (PID and creation time). Never reopen an exited one. Windows launched from the shortcut stay open; the updater does not look for them. If refresh fails, use the staged companion instead, report `partial` and retain the backup. Successful daemon rollback restores app files from the previous retained images.
- Stand check: after both update and rollback on a separate root, verify that neither installed hash changed. In an isolated Windows account with the desktop's selected root, verify both installed hashes against the staged or retained release, the recorded companion's PID with its window open and closed, the unchanged shortcut window and the `app` result in `daemon update --json`.
- До обновления сохраняются протокольная версия runtime/daemon и совместимость схемы Store. Новый daemon/runtime выполняет version handshake до команд; несовместимый процесс не получает outbox. Прежний бинарник и отметка схемы сохраняются. Перед миграцией — online backup и границы журналов. Старый бинарник не открывает новую несовместимую схему.
- Startup and update use the verified Store migration receipts and the same plan. Fresh initialization and a compatible direct start need no snapshot. Before a direct schema conversion, startup seals the Store, journal boundaries and config.toml. It releases that snapshot after endpoint publication. An interrupted replacement takes precedence over a new attempt and resumes from the recorded intent.
- Each replacement uses one Store snapshot for preflight and rollback. Before drain, check the live schema, backup support in both releases and replacement replay in the previous release. The running daemon checks the Agent projection and event watermark on the same pinned WAL snapshot it copies. Background commits can continue. Recheck the lease and restart blockers before sealing (scenario 34).
- The candidate verifies the sealed Store, journal boundaries and matching config.toml before opening the live Store. The backup stays read-only. A schema advance runs once on the live Store under the daemon lock. Readback must succeed before publication. A failed migration follows pre-admission rollback. Only recovery probes that must run an older release's writable Store check need a disposable copy.
- A retained `prepare_restart` receipt records the original admission. Only its matching live lease holds the fence. After expiry, cancellation or daemon restart, use a new preparation ID. Replaying the old ID leaves its receipt unchanged and cannot renew the lease.
- Before replacement admission, proof of non-publication permits rollback even after a schema advance. Rollback restores the sealed Store and config snapshot, then starts the verified previous executable. The updater records the exact backup, previous publication witness and previous release identity before replacing the Store. The previous release resumes an interrupted replacement under the exclusive daemon lock before loading config.toml or opening SQLite. Startup checks the Runtime and control journals, retains pending exports, and reconciles Git before dispatch. Runtime restore accepts custody already settled in the backup and acknowledges live source frames only from their exact Store receipts. An acknowledged range can also be covered by pruned Store history. A changed publication witness, a frame beyond the backup boundary, or an unresolved live dispatch holds recovery with an action for the owner. After replacement admission, rollback probes a copy of the current Store before stopping the replacement and retains admitted writes.
- Неудачный старт: демон не поднялся после обновления — служба проверяет совместимость схемы. Прежний бинарник запускается только с совместимой базой либо после описанного восстановления; иначе уведомление и остановка без бесконечного retry.
- The rollback release advertises Store replacement protocol 1. The replacement intent binds the verified config snapshot to its Store backup. A supervised rollback also verifies the retained executable through the supervisor before replacement and at launch.

#### Interrupted v172 initialization (#1579)

Current releases refuse in-place repair. Use this offline route **only** when the original build and startup failure confirm that migration 173 failed during first initialization (#1579, wrong `task_id` column). Neither a generic SQL error nor missing receipts alone establishes that history.

1. Keep the original and its journals untouched. Make a consistent SQLite backup in a new private directory outside the data directory. Use a regular, owner-only file named `.eliot.db.update-01ARZ3NDEKTSV4RRFFQ69G5FAV.tmp` (the probe requires a canonical ULID).
2. Inspect the copy read-only. Require exactly receipts 1–120 (except unused 90 and 93) and 147–172 in `schema_migrations`. Confirm `switch_child_id_reservations` exists and `turns.native_followup_pending`, table `checkpoint_restore_intents` and index `usage_daemon_tool_pairs` are absent. If provenance or any check is uncertain, restore a complete backup. Never edit receipts.
3. Build `swarm` from `9aca9ace9bbd93aaad4787e89266f5bd2e848811` with `cargo build --locked -p eliot --bin swarm`. Run that binary with `--operator-check-store <absolute-copy-path>` once. This writes the copy and reads it back without starting the daemon. Require a successful exit and v208 with all 26 receipts restored.
4. Run 2acf2671 with the same arguments on the repaired copy to reach schema 238. Then repeat with the current binary. Require a successful exit and `PRAGMA integrity_check` returning `ok` before considering the copy for normal restore. On failure preserve the evidence and use a complete backup. Never run the legacy build against the live Store.

#### Update and rollback runbook

- A release is eligible for production after successful [release tests on Stage](../../../.agents/skills/swarm-build-test/SKILL.md) (Owner decision `01MASSSR72G6V16G62Y4QFT7ZH`, rev `1`).
- If a checkout permission journal survives an interrupted removal, schema 240 refuses the upgrade. Preserve the backup and checkout. Use the previous compatible release (4192c54c for schema 238) on the original installation to restore permissions before retrying. Do not clear the journal by hand. Before admission, roll back a schema advance from the sealed backup, not by opening the migrated Store with the older release.
- Before `swarm daemon update` on production, migrate a copy first: make a consistent copy of the production Store (SQLite backup while the daemon runs, or a file copy while it is stopped) and run the candidate binary's hidden `--operator-check-store` probe against the copy; it must open, migrate, and read back cleanly without touching production. When the release touches daemon startup, update/rollback, Store migration, Runtime adoption, or process custody, also obtain separate authorization and rehearse a real `swarm daemon update` from the production release to the candidate on the existing private stand. Use `swarm stand up` and `swarm stand down` only for an explicitly authorized disposable stand, never for the existing one.
- Check the live Store for pending legacy turns before quiescing. Preflight and startup inspect retained backups only when the Git inventory finds a legacy journal ref that needs rewriting. Startup repeats the check under the Git write lock before conversion. A pending backup blocks conversion and identifies its ID. Preserve it while resolving the pending turns. Draining the live Store alone cannot change an offline backup.
- Readiness probes record `not_dispatched` for the exact generations whose Stop the updater confirmed at the deadline. The continuation phase reads back their original Stop and Resume commands before discarding the backup.
- Decision states in the update output. `update_deferred`: the candidate never started and the previous release still runs with the Store unchanged — retry the update; `ready`: the replacement is healthy and the backup was discarded; a refused staged-image removal is reported alongside as deferred cleanup and pruned by a later update, without holding the backup. `partial`: the replacement is up but readiness is uncertain or a resume, decision-persistence, or desktop step failed; the backup is retained — inspect `startup_health` and the per-restart decision record (file name and read command in [docs/spec/api.md](../../spec/api.md)) before any cleanup. `rolled_back`: the previous release is running again (see `pid`); `store_restored` tells whether the live Store was replaced from the sealed backup (`true`) or restarted untouched (`false`). `rollback_failed`: rollback did not complete and the previous release is not running; follow `rollback_error` and `continuation`. `rollback_held`: candidate state is unconfirmed, held for settlement with the backup retained. `recovery_required`: restore evidence is incomplete (interrupted replacement or failed preflight); do not start daemons blindly, run manual recovery below. `update_cancelled` / `update_cancel_unconfirmed`: the drain failed before commit; the old daemon is still running or its state is uncertain.
- The `backup` field names an active rollback point; after Store restoration, `rollback_evidence` points to the read-only forensic Store copy with its control and config manifests, not an input to rollback.
- Before rolling back to `79e5e5df`, settle or cancel every Task awaiting executor replacement because its route changed. Verify that none remains in `gate:replace_executor` with reason `route_changed`. That release cannot decode the reason and stops the entire Task controller.
- Before rolling back to `6d73aab0`, cancel Tasks with findings in saved local work: that release would hand the flagged snapshot to a replacement executor.
- Before rolling back to a release that approves individual pushes, decide all open merge Gates. If a Gate was still open at rollback, edit that Task on the previous release to restart admission. The previous release supersedes an unpublished Candidate approval and asks for a decision on the prepared push.
- Forward-only warning. After a schema-advancing publish, rollback to the previous release is impossible: the old binary cannot open the migrated Store, so the updater keeps the candidate running and reports `rollback_failed`. Fix forward with a healthy release that supports the current Store schema.
- Manual recovery after a failed restore is a last resort, not the default path: first retry the normal rollback with all evidence intact (sealed `.eliot.db.update-*.tmp` + `control-backup-*.json` pair, per-restart decision records, journals), which replays the matching-backup recovery. Use the bypass below only for a verified pre-admission rollback — the previous release opens the current Store only when the schema is compatible and no candidate admitted writes; after a schema-advancing publish, only forward repair applies. Stop everything touching the data dir and confirm no daemon holds the lock. Move the `runtime-restore` marker aside without deleting it: without the marker, boot skips the blocked restore instead of closing dispatch — but a `ready` result then proves only that the daemon serves, not that the skipped restore was safe. Leave `*.quarantine` journal markers in place so retention keeps refusing those journals and the evidence survives for an exact later restore. Keep all journal files. Start the previous release binary (`swarm daemon` against the same data dir, or the usual service entry) and wait for ready. Once the blocking validation is fixed, move the marker back and restart to let the restore complete normally; if the daemon fails again, preserve everything plus the daemon log and escalate. The one production use of this bypass covered a restore validator that rejected long-settled journals; treat it as case-specific evidence.
- Дедлайны хода и инструмента — elapsed-time интервалы на монотонных часах; локальный сон ОС не учитывается, remote provider session продолжает учитываться по её фактам. Абсолютные `Grant.expires`, JWT `exp`, cron timestamps и сроки хранения — UTC wall time и перепроверяются при wake/start. Старый monotonic Instant/tick не используется после reboot. При скачке системных часов назад Swarm временно не выпускает remote-вызов, пока clock status не станет надёжным; сдвиг вперёд может закрыть expiry раньше, но не продлевает доступ. Часы и восстановление подробно описаны в [runtime.md](runtime.md) и [remote-mcp.md](remote-mcp.md).
- Linux в контейнере (вторая волна): Dockerfile с закреплёнными версиями CLI харнессов; учётные данные монтируются только для чтения на харнесс, в образ не запекаются.

## Внешний CI (раздел 11а)

- Внешний CI: forge-плагин читает check runs GitHub по запушенному кандидату в CheckRun с source = ci; workflow может требовать их как обязательные.

## Приёмка

Сценарии [12, 22–23](scenarios.md): повтор триггера не дублирует Task, чужой процесс не получает сигнал, нехватка диска закрывает claim, потеря ACK не теряет расход. Обновление с несовместимой схемой не запускает старый бинарник на ней; откат не оживляет отменённые задачи. Каждый адаптер и упаковка квалифицируются на реальном проекте.

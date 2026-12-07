# Automation

This document describes the retired Rule, timer, script and Run system for
migration and historical readback. Current automation uses
[accepted triggers](../swarm/implementation/config.md#триггеры-расписание-и-события).

Rules and timers submit ordinary commands through the existing router. This contract
does not add a second executor or a generic run/action graph.

## Rule files and authority

Global rules load from `<data_dir>/rules/*.toml`. Project rules load only from the
owner-registered canonical checkout's `.eliot/rules/*.toml`, under project-scoped
authority and its approved profiles/actions. Connected rule loading watches the rules
directory non-recursively (plus the config source that also feeds generated rules)
for changes, with periodic reconciliation as the fallback. Managed worktrees, plugin
data and other subtrees are never watched. Invalid reload keeps the last valid definition
and reports the error through bounded daemon diagnostics.

```toml
[[rule]]
id = "reply-on-codex-result"
on = { event = "turn.completed", match = { "subject.harness" = "codex" } }
do = [{ action = "send", target = "${event.agent}", expected_generation = "${event.generation}", text = "rule-send-echo" }]
limit = { max = 3, per = "agent", window = "1h" }
```

### Rule file editing

The Owner can read, save and delete a top-level `.toml` source file in either approved
rule root. Read supplies the exact UTF-8 text and a lowercase SHA-256 revision of the
file bytes. Save creates a file only when the expected revision is absent and the file
does not exist. Replace and delete require the current revision. Save uses the same
parser and namespace validation as the loader. Read and save refuse content
containing secrets known to the daemon. Delete can remove such a file when the
Owner supplies its current byte revision. Writes use ordinary rule reconciliation.
Use the `source_file` returned by `rule.list` to locate an existing file. A filename
can contain several `[[rule]]` entries, and each revision covers the whole file.
The daemon serializes file API writes. For direct edits by other processes, the
filesystem conflict checks have the same limits as the script editor below.
Save acknowledges the file's publication. `rule.list` and `timer.get` show the
effective state after the existing worker reconciles the change.

Edit `enabled` and save to disable or reenable a rule. Deleting a file removes all of
its definitions from the source, while the ordinary retirement rules still govern
retained history and already-admitted commands. Saving never invokes Run now.

### Script editing

Owner-only `script.list`, `script.read` and `script.save`
([`scripts/edit.rs`](../../crates/eliot-daemon/src/scripts/edit.rs)) edit existing script
entries only under `<data_dir>/scripts/` and registered canonical checkouts'
`.eliot/scripts/` directories. An entry is addressed by `project` (absent = global)
and a relative `/`-separated path. Windows editing supports local drive volumes;
UNC and mapped remote roots are refused (the network rename protocol cannot honor
this RootDirectory contract). No `..`, links, reparse points, devices or alternate
streams are allowed. Opened regular files must have exactly one hard link. Valid existing
dotfiles can be edited; interrupted-save `.tmp` files are omitted from listing.

`script.list` takes an optional `cursor` and returns `roots` plus `next_cursor`.
Continue until `next_cursor` is absent, including after an empty page (withheld root).
Each RPC scans one root, at most 500 filesystem directory entries in total (directories,
refused entries and temporaries count), to depth six. It stops immediately at the scan
budget, sorts only that bounded selection and pages it within the encoded-byte budget
in [`script_edit.rs`](../../crates/eliot-core/src/api/script_edit.rs). A root can span
several pages. `truncated` means the scan budget was reached; further entries may exist
and require an external editor. Cursors are numeric root/entry positions, contain no
names and are best-effort continuations, not snapshots. Directory/registration changes
between pages can change the selection; refresh to restart. The desktop fetches all pages.
Complete entries (project id, relative path, display path and returned fields) are checked
against the current secret policy; unsafe entries/roots are withheld rather than redacted
into an editable identity. A read with an unsafe response identity is `not_allowed`.

`script.read` opens through verified directory handles and reads at most the 256 KiB
editor limit plus one byte from that same file handle. Oversized files are refused
(`not_allowed`), without a full-file read or revision hash. Otherwise it returns the
SHA-256 revision of the actual bytes and UTF-8 text without a byte-order mark. Non-UTF-8,
NUL-containing or secret-bearing content is withheld with a reason. Secret checks inspect
raw text and, when parseable as TOML or JSON, decoded keys and values as well. This does
not interpret arbitrary programming languages. Read and save use the same content gate;
a withheld entry cannot be overwritten through this editor. Save also checks the encoded
BOM/line-ending-preserved bytes. Known secrets and redaction markers are never saved.

`script.save` never executes anything and never adds, renames or deletes a user entry.
It replaces an existing entry after checking `expected_revision`, retaining its BOM and
CRLF convention (mixed endings become CRLF). The daemon serializes saves with one mutex.
It pins every directory component from the volume/filesystem root, creates and syncs a
new temporary relative to the pinned parent, then reopens the target relative to that
parent and rechecks file identity, link count and bytes immediately before replacement.
On Windows, directory handles use open-reparse/backup semantics and relative opens use
`NtCreateFile`, `OBJECT_ATTRIBUTES.RootDirectory` and `OBJ_DONT_REPARSE`. Directory delete
sharing is denied while pinned; file reads deny write sharing. Replacement
uses the native `NtSetInformationFile(FileRenameInformationEx)` form of
`FileRenameInfoEx` with the parent `RootDirectory` (the Win32 wrapper rejected this
relative form with error 87 on the qualification host); no path-based fallback is used.
Global temporaries inherit the private data-directory boundary. On Unix, existing libc
`openat(O_NOFOLLOW)` / `renameat` keep operations relative to retained file descriptors.
A replacement is staged on the same filesystem until rename. Before writing
into the opened staging directory, the daemon verifies that its own user owns
the directory and that it has `0700` access bits, allowing inherited set-group-ID.
The staged file stays private through the final conflict check. A save is
refused if the staged inode would change the original owner or group. The
replacement keeps the existing owner's, group's and others' read, write and
execute bits and clears set-user-ID, set-group-ID and sticky bits. New private
artifacts keep their restrictive creation mode.
Unix reopens the installed target after rename and verifies its inode, bytes,
owner, group and all `0o7777` mode bits. A mismatch or inability to verify is
`unknown`. The parent directory is synced after rename. A failed staged file
is removed through the held private directory. The daemon removes the stage
by name only if the parent is owned by the daemon user, group and others lack
write access, and the name still resolves to the held stage. Shared parents
can retain an empty private stage for owner cleanup.

The conflict guarantee is daemon-save exclusion plus an immediate handle-based recheck,
not atomic compare-and-swap against every external writer. Windows must permit target
delete sharing for replacement; an external rename/removal can race the last check.
Unix cannot exclude external writes, temporary-name substitution or directory moves
with these APIs; post-rename verification detects a substituted source but cannot undo
its effect. It is not a source-inode-bound atomic rename guarantee. Pinned handles
prevent a junction/symlink swap from redirecting temporary creation or replacement to a
newly substituted directory, but Unix may still operate on an approved directory moved
by another process. Coordinate external editing with saves. Windows does not promise
power-loss durability of the directory rename; Unix sync failure after replacement is
`unknown`. No uncertain save is automatically retried.

A Run admitted before a save fails its digest check at dispatch (`source_integrity`)
instead of executing new bytes. Run remains the existing Owner `timer.run` path for a
timer whose `run` action names the entry; there is no standalone Owner `run`.

The desktop's Open in editor uses literal argv and an absolute existing `.exe` from the
supported GUI-editor names in [`scripts.rs`](../../apps/swarm-desktop/src/scripts.rs)
(Notepad, Notepad++, VS Code/Insiders, VSCodium, Sublime Text, gVim, Zed, Notepad4).
A positive list prevents ordinary interpreter aliases from executing scripts through
this action. It validates user intent, not the authenticity of a renamed executable.
The child starts with `env_clear()` and restores only `SystemRoot`, `WINDIR`, `PATH`,
`TEMP`, `TMP`, `USERPROFILE`, `APPDATA`, `LOCALAPPDATA`, `HOMEDRIVE`, `HOMEPATH` when present.
`COMSPEC`, provider credentials and Eliot credentials are not inherited. An existing
editor process may retain the environment it was originally launched with.

`rule.list` reads one namespace's stored rule states, effective timer states,
canonical definitions and membership in the reconciled source for owner screens.
Rules-file enablement comes from the rule file. Assignment enablement comes from
the settings key below. The daemon alone sets `paused_reason` (the backlog policy below).

Required keys are `id`, `on`, `do`; optional keys are `enabled`, `limit`, `catch_up`,
`allow_self` and `review`. `catch_up` configures timer-slot recovery; committed-history catch-up is an
explicit owner request described below. `review = true` marks an independent-review
rule and requires a launch with `include_patch_digest = true`. Unknown keys and duplicate ids are errors. A
project rule cannot widen project, command, credential or route authority.

## Project registration and rule authority

Only owner-global `[projects.ID]` configuration registers a project. Its `path` names the
checkout; `profiles` and `actions` are explicit allowlists over existing global profiles
and supported actions. Missing or empty allowlists deny all. `project list` and
`project show ID` are owner-only readbacks of the canonical registration; there is no
project-registration mutation command in this increment.

A project may declare optional `format` and `policy.check.argv` arrays. The daemon debounces committed `file.changed` hints and
dirty `git.changed` snapshots per exact Agent generation; the latter also covers
adapters without native file hints. Each event is fenced to the Agent's owned,
registered worktree. A post-run fingerprint suppresses follow-up hints and snapshots
for the same content, including reports the check writes. Once edits settle, the daemon runs the formatter
in that Agent's verified worktree, then runs the fast check in the same minimal
script/process environment. Events in the same debounce window coalesce. Only a
definite nonzero exit is delivered. The live turn is selected when the diagnostic
is admitted. Claude, OpenCode and Antigravity receive it at their existing
exact-turn hook point. Codex and Muse receive it through active-turn inject/steer.
When the Agent is idle, the latest failure replaces its unclaimed project-check
context and waits for the next input. A passing check clears unclaimed failures.
The fast path uses the registered Project check. `policy.check.at_turn_end = true`
reserves the check for managed work and disables the edit-debounced check.
Successful fast checks stay silent. Unknown outcomes fence further fast checks
for the affected Agent generation until that generation ends.

A launch with an inherited or explicit Goal uses Task admission. Swarm refuses
an unsupported mapping before Agent launch, including when an older caller
cannot accept a Task receipt. Policy checks must match an accepted Task
workflow check. The [Task controller](../swarm/implementation/task-controller.md)
owns execution, continuation, and publication.

An Owner may grant a Project policy opt-out with a nonblank `no_policy` reason.
The exception skips the inherited Goal and the fast Project check. An explicit
Goal still goes through Task admission. A same-Project switch can carry the
source Agent's exact exception. Store records `project.policy.opted_out` and
the reason appears in Agent and Project readback.

Load project rules only from the registered canonical checkout's `.eliot/rules/*.toml`,
never from an Agent worktree. Their principal is `project:ID`. Router authorization and
Store admission/dispatch fences revalidate the registration's canonical checkout and
repository common directory, profile allowlist and action allowlist before effects.
`Agent.project` is a label and never establishes project authority. Project rules use
global profile definitions; project files cannot define or override native profiles,
interpreter executables or fixed argv prefixes, model/effort, route/account, credentials,
permissions, workspace mode or Git identity. A project `run.env` may supply only literal
values for owner-approved names under [project registration](configuration.md#project-registration-and-rule-authority);
it cannot select or override credentials, routes, accounts or reserved identity.
Project request-reply actions are granted per verb: a rule requires the exact `approve`,
`deny` or `answer` entry in `actions`; one reply grant does not authorize another.

Owner `rule.get`, `rule.catch_up`, `timer.get` and `timer.run` accept an optional project
scope. Supplying one selects its project principal even though the caller is Owner; an
unscoped call remains global-owner scope. There is no owner fallback when project
authority is absent or the selected project is not permitted.

## Event cursor and compact definition handoff

Rules read committed events in bounded pages. Matching/rendering use the event-time
`subject` stored with the event, not a later Agent row. A rule has one current definition
and at most one retiring definition:

The [`RuleStateView`](../../crates/eliot-core/src/api/reads.rs) DTO owns the public
rule-state field catalog.

New rule: start at current event high-water H. Semantic edit: atomically retire the old
definition through H and start the new definition after H. While retirement remains,
defer another edit and report it; reread the latest valid file when retirement finishes.
Identical reload is a no-op. This is not a definition/activation hierarchy.

For each event, atomically admit deterministic command rows, advance without a match,
or record a guardrail skip or deterministic validation failure. Each outcome advances
the cursor. Store failure rolls back the admission and cursor update. Disable/pause
records the skipped range and advances without firing.

`rule.rejected` includes the failure code and a bounded, redacted message.
When an automatic event firing hits its action limit, Swarm advances the rule
cursor and increments `rate_limited_firings`. `rule show` exposes the counter.
`rule show` reports the latest settled action outcome and the latest refusal in the
selected namespace within retained history. A script outcome includes the observed exit
code and the first bounded lines of redacted stderr when present. A refusal includes
its triggering event sequence, time, code and message. The repeat counter groups failures
by rule namespace, rule, code and message after normalizing whitespace, IDs and numbers.
Three matching failures in one minute produce one `repeated` entry. Owner notices and
capacity overflow follow the [shared repeat-failure lifecycle](monitoring.md#views).

Referenced script changes are semantic edits. Frozen content/path validation catches
missed watcher notifications. Already admitted commands retain their original inputs.

### Retention and bounded backlog

The [Core retention contract](core.md#retention) makes enabled current/retiring cursors
pin the events they still need; disabled rules pin nothing.
Physical retention is implemented by bounded Store cleanup during daemon maintenance.
The same bounded pass also runs on demand through owner-only `maintenance.run`,
which returns the pruned counts; see [api](api.md#methods).
The implemented backlog policy bounds rule work and releases retention pins; it does not
itself delete history. Daemon startup validates `automation.max_event_backlog` before readiness. The
rule worker reloads it during startup and each two-second reconciliation, applying the
current value to both global and registered-project rule lanes. An invalid runtime reload
reports a bounded diagnostic and retains the last valid value; an invalid initial value
prevents startup. When high-water exceeds the oldest enabled current/retiring cursor by
more than the configured limit, atomically record the skipped range, advance to captured
high-water, clear retirement and pause the rule with `backlog_exceeded`. Existing
commands continue. Explicit catch-up fails `history_gap`
when its requested history has already been pruned. A lagging
rule cannot pin expired storage indefinitely. Rate-limit windows longer than
command retention count only retained history.

An event rule's optional `once_per` renders a key from captured event fields. The
Store hashes the canonical JSON array of rendered template parts and records the
digest with an admitted action. Keys expire after 30 days. Each rule in each
principal retains up to 10,000 keys. A new admission at capacity evicts the oldest
keys in that rule's bucket. A suppression does not consume or evict a key.
For example:

```toml
once_per = "${data.data.pull_number}@${data.data.head}"
limit = { max = 2, per = "key", key = "${data.data.pull_number}", window = "24h", min_interval = "2h" }
```

`per = "key"` selects a rate bucket using `limit.key`, or the `once_per` key
when `limit.key` is omitted. The optional `min_interval` spaces admissions in the
same bucket and must fit within the configured window. An unavailable or invalid
key skips the action. Keyed rules use live event traversal. The rule's
`suppressed_count` records key suppressions. The first suppression for a rule
also emits `rule.rejected` with its reason. Subsequent key suppressions only
advance the cursor and counter. `rate_limited_firings` records rate suppressions.
An event-triggered launch with `per = "agent"` uses the triggering Agent's bucket.

During explicit history catch-up, project Run actions use the same freeze path as live firing,
capturing each matching event and the validated current rule revision. Project authorization
preflights the complete rendered request set; deterministic per-event preparation refusals emit
`rule.rejected`. The retained catch-up parent remains `applied` and lists only admitted
children. Store or persistence failure rolls back the whole request, leaving no partial parent or
child set. A retained same-ID request returns its parent before current gates, as documented for
`rule.catch_up` in the API.

## Triggers

| Trigger | `on` fields | Durable key |
| --- | --- | --- |
| persisted event | `event`, optional `match` | event seq + definition revision |
| interval | `every="30m"`, optional `anchor` | anchored slot + schedule revision |
| cron | five-field `cron`, optional `tz` (UTC default) | scheduled UTC instant + schedule revision |
| once | `at` RFC3339 timestamp | UTC instant + schedule revision |
| manual | `timer run ID` | external mutation id |

Ephemeral samples never trigger durable actions. Intervals use `anchor + k*period`.
Missed ticks coalesce to `latest` or `none`, never burst. Cron evaluates in its configured
timezone; a repeated DST hour has distinct UTC instants and a missing local time is
coalesced to the first valid instant afterward. Persist the chosen instant, not local
text alone. Do not stack timer firings while the previous command set is open/unknown.

Schedule edits increment schedule revision and start after the edit boundary; action-
only edits preserve the schedule. Reconcile timers from stored state on restart.

## First connected timer slice

Global and registered-project timers use their namespace's startup-loaded rule files and
the existing command router. The connected timer slice admits ordinary `stop`, `send` and
`resume` Agent actions, plus targetless `launch`, `run`, `mail.send` and `var.set` children
for global and registered-project interval, cron and once firings, including manual
`timer.run`. See
[Timer Run invocation context](#timer-run-invocation-context).
Timer `interrupt`, `steer`, `inject` and request-reply actions remain unsupported for
scheduled or manual timer runs. `inject` requires an event trigger with an Agent and generation.
Other action verbs remain future work.

```toml
[[rule]]
id = "periodic-send"
on = { every = "30m", anchor = 1800000000000 }
catch_up = "none"
do = [{ action = "send", target = "a1", expected_generation = 1, text = "scheduled echo" }]
```

`swarm timer run periodic-send` manually invokes the same SEND action with a generated
external ULID; `swarm --id ULID timer run periodic-send` supplies one explicitly.
Scheduled and manual timer actions have no event or subject context, so Agent-action
`target` and `expected_generation` values are literal. For example, a timer rule may use
`do = [{ action = "resume", target = "a1", expected_generation = 4, text = "Continue" }]`;
`target` names the retained Agent and `expected_generation` is its literal old generation
`N`. Timer `send` requires literal `text`; timer `resume` text is optional and literal.
Neither text value can use event or subject templates.
A timer `launch` uses the same literal profile or role and workspace fields; its optional
text is literal and cannot use event or subject templates. Folder assignment is supported
only by the settings-generated timer path. Timer `mail.send` and `var.set` use the same
literal targetless coordination DTOs as event rules (no templates; bounded, secret-checked
payloads) through the existing CAS and mailbox path with rule principal attribution and
rule-action limits.

An interval `every` value uses the [elapsed-duration grammar](../../crates/eliot-core/src/presentation.rs)
and must be positive with whole-millisecond precision. It is normalized to signed `period_ms`. An explicit interval
`anchor` is a signed Unix epoch millisecond integer. Registration captures one
signed epoch-millisecond sample and uses that same value to resolve an omitted interval
anchor, compute the initial `next_due_at`, and initialize Store state. Store commits the
effective anchor and initial due time with the timer row. Slots are `anchor + k*period_ms`,
starting at `k=1`. Existing timer state reuses its persisted anchor, `last_key` and
`next_due_at`; a restart never recalculates defaults from a new clock sample. A once `at`
value is RFC3339 with an explicit offset and whole-millisecond precision; it is normalized
to signed Unix epoch milliseconds. Cron has exactly five fields; `tz` is an IANA timezone
name and defaults to `UTC`. Persist due instants and numeric `last_key` as signed Unix
epoch milliseconds; the key denotes the selected UTC slot. Cron and once have no
user-specified anchor; their persisted `anchor` is the registration boundary used to seed
slot selection. It is never recaptured on restart.

For a newly registered timer, the first eligible slot is strictly after its captured
registration time. An explicit historical interval anchor establishes phase, not
pre-registration catch-up. A once instant at or before registration starts with no
`next_due_at`; `timer.run` remains available.
Repeated DST wall times have distinct UTC keys, while a missing wall time coalesces to the
first valid instant after the gap. Clock rollback never replays a slot at or before
`last_key`.

`catch_up` accepts `latest` or `none` and defaults to `none`. It applies to missed slots of
persisted timers on restart, not slots before initial registration. On restart, `none`
advances past missed slots without firing; `latest` coalesces missed slots to one firing at
the most recent due instant. A normally delayed wake for a timer that remained armed in
the live daemon still fires its due slot under either policy. Do not burst missed slots or
stack another firing while the previous action children are open or unknown.

Timer `stop`, `send` and `resume` actions freeze their literal `target` and
`expected_generation`; they do not look up an Agent row to fill either value or refresh the
generation. Resume's literal is the old generation `N`, which ordinary command admission
must match before advancing the retained Agent. A timer `launch` is targetless and fixes
`expected_generation` at 0. Timer invocations have no event or subject, so a template that
requires `${event...}` or `${subject...}` fails admission. `timer.get` is
an owner-only read of the canonical Core timer view. `timer.run ID` is an owner-only
manual firing keyed by an external ULID. Reusing that ULID returns the retained parent
before checking current enabled/paused/drain/rate gates and never dispatches a second
child. A new manual run obeys those gates and does not change scheduled `last_key` or
`next_due_at`. Its external ULID remains the parent command ID and never becomes a
scheduled `last_key`.

Restart resumes persisted schedules and retirement progress. A trigger, interval anchor,
period, timezone or `catch_up` edit increments `schedule_revision` and selects the first
slot strictly after the captured edit sample, preserving explicit interval phase without
pre-edit debt. An action-only edit preserves `schedule_revision`, anchor, `last_key` and
`next_due_at`; admitted commands keep their frozen inputs. Use the same one-current,
one-retiring handoff above and defer a second semantic edit until retirement completes.
An unknown or otherwise open timer action child blocks the next firing. The canonical
timer wire types are in [Core `timers.rs`](../../crates/eliot-core/src/api/timers.rs).

## Connected event rules

Global rules load from `<data_dir>/rules/*.toml` at startup and use committed events;
the connected event-rule worker watches the same files for semantic updates. Ephemeral
samples never trigger actions. `on.event` is a literal static committed event kind,
including kinds beyond `turn.completed`. Matching uses the event-time `subject`
persisted with the event, never a later Agent-row lookup. The canonical event and subject
shapes remain in [Core](../../crates/eliot-core/src/lib.rs).

Native before-tool callbacks are normalized as committed `hook.before_tool` events on
the existing event bus. Rules observe them with the ordinary `on.event` trigger and
existing event/subject matcher. The synchronous hook response carries only context items
already claimed at that native point; rule actions run through the ordinary command path
and cannot decide or alter the in-flight callback. There is no `on.hook` trigger,
`hook.decide` action, or separate matcher/policy engine. Permission decisions continue
through the existing exact approval callbacks.

Scalar `match` values compare exactly. String values prefixed `glob:` or `re:` use bounded
glob or regex matching. `{ one_of = [...] }` accepts a list of scalar values,
`{ exists = true|false }` checks path presence, and `{ at_most = N }` bounds a
nonnegative integer. Conditions combine with AND. The
[matching contract](#matching-and-rendering) also covers `any_of`, `not` and missing fields.
For example:

```toml
[[rule]]
id = "stop-on-launch"
on = { event = "command.applied", match = { "event.kind" = "glob:command.*", "event.data.state" = "re:^applied$", "event.agent" = { one_of = ["a1", "a2"] }, "event.generation" = { exists = true } } }
do = [{ action = "stop", target = "${event.agent}", expected_generation = "${event.generation}" }]
```

Whole-value rendering preserves JSON type. Templates cannot choose the action, action
name, executable, environment, credential or authority. In rendered action text, each
nonblank event, subject or data interpolation arrives in a
[quoted data fence](coordination.md#quoted-data). Bindings such as Agent, generation,
turn, request and choice retain their typed values. For event-triggered `stop`,
`send`, `interrupt`, `steer`, `approve`, `deny` and `answer`, the rendered target and
`expected_generation` must exactly match the captured `Event.agent` and `Event.generation`;
an absent or different binding is rejected before action-child admission. Event-rule
`interrupt` and `steer` must also bind `expected_turn_id` to that event's nonempty string
`data.turn_id`. An `x.user.agent.attention` report with an active turn supplies that
field directly. Store revalidates that exact turn at admission and at the dispatch effect
boundary; a historical or queued action whose turn is no longer active is refused without
retargeting current work. SEND and STEER text is rendered once and frozen from that captured
event, with no later Agent-row lookup to fill or retarget the command. An unresolved
placeholder fails admission.

```toml
[[rule]]
id = "ask-about-stall"
on = { event = "x.user.agent.attention", match = { "event.data.data.reason" = "no_progress", "event.data.data.phase" = "incident", "event.data.turn_id" = { exists = true } } }
do = [{ action = "steer", target = "${event.agent}", expected_generation = "${event.generation}", expected_turn_id = "${event.data.turn_id}", text = "What are you waiting for?" }]
```

Owner event rules can request native `compact` on the captured generation of an
idle Codex or OpenCode Agent. The adapter proves native completion before
the command settles Applied. Switch actions bind the source generation and
the retained task of the captured turn, then use the ordinary switch and handoff
worker. A provider probe uses the ordinary `send` action with `probe = true`
and the exact held Agent. It shares the existing hold claim and settlement.

`approve`, `deny` and `answer` are event-only request replies and require
`on.event = "request.opened"`. Each binds `expected_turn_id` to the captured event's
nonempty string `data.turn_id` and `request_id` to its nonempty string `data.request_id`;
both may be literal values or whole-value templates, but must equal the captured fields.
Rule rendering uses only that event and never fills a missing id or retargets another
request; Router/Store revalidate the exact current request before the effect. `approve`
and `deny` accept optional `choice` (whole-value template allowed, rendered to `choice_id`) and
optional `feedback` (text template allowed, rendered to `feedback`); neither defaults to any
choice. `answer` accepts a literal answers map, passes it unchanged
under `SubmitCommand.args.answers`, and does not template-expand question ids or values.
Each question id maps to an object containing its universal `answers` array under the
shared [`Answers`](../../crates/eliot-core/src/requests.rs) shape. For one answer,
`SubmitCommand.args` is `{"answers":{"question-id":{"answers":["Continue"]}}}`.
Store admission parses the shared `AnswerArgs` before persistence, so rules cannot
bypass answer syntax; each plugin translates the universal answer to its native write.

```toml
[[rule]]
id = "answer-open-request"
on = { event = "request.opened" }
do = [{ action = "answer", target = "${event.agent}", expected_generation = "${event.generation}", expected_turn_id = "${event.data.turn_id}", request_id = "${event.data.request_id}", answers = { "question-id" = { answers = ["Continue"] } } }]
```

Global request-reply rules use Owner authority. Project request-reply rules require the
matching per-verb project action grant described above. An `applied` reply child records
that exact native write; the rule parent's `applied` still means admission only. Core's
`request.resolved` event remains bound to the reply command.
`request.closed` is cleanup without `command_id`, and `turn.completed` is a
separate turn fact; neither substitutes for reply acknowledgement. An unknown reply is
never replayed. Request replies are not available to timer rules or script stdout records.
The action definition is owned by [the rule definition module](../../crates/eliot-daemon/src/automation/definition.rs).
One firing atomically admits its Store-only parent and ordinary action child; the
parent's fixed child set is durable, and `applied` means admission rather than task completion.

Global event-rule STEER uses Owner authority. Project event-rule STEER requires an
explicit `steer` entry in the registered project's action allowlist; a `send` or `interrupt`
grant does not authorize it. Revalidate current project authority and the captured
Agent/generation binding before effects. STEER uses the existing Router control path,
including its harness capability, text validation, provider-hold and exact active-turn
checks; it supplies input to that captured turn, without starting a new turn. An applied
STEER does not assert task completion. When retention has pruned a hold's probe accepted
event, that hold's terminal scan fails with `source_integrity` instead of clearing on
incomplete history; the owner corrects it with the existing `provider clear-hold`.
See [Store command admission and dispatch](../../crates/eliot-store/src/lib.rs).

Each committed event retains its event-time subject snapshot (or absence) and any
Store-verified cause. Depth 0 denotes a proven ordinary controller command; rule, timer
and manual-timer commands carry depth 1 or one greater than their triggering verified cause. Native
`data.cause` is not trusted and old events are never reconstructed from current Agent
state. A matching trigger at verified cause depth 5 or greater is skipped before
preparation. The next action would exceed the maximum depth of 5.

New rules seed their cursor at captured event high-water `H` in the same transaction as
the definition insert. A semantic edit captures `H`, retires the current definition
through `H`, and starts the new revision after `H`. Keep at most one current and one
retiring definition. Defer another semantic edit until retirement completes, then reread
the latest valid file. Identical reload is a no-op. An invalid reload retains the last
valid definition and reports the error. Each event's match/validation result and cursor
advance commit atomically with any admitted command set; Store failure commits neither.
Disabled rules advance their skipped range without firing.

Backlog, explicit history catch-up, and rate-limit semantics are defined in
[Retention and bounded backlog](#retention-and-bounded-backlog).
This connected event-rule subset supports event actions `stop`, `send`, `launch`, `resume`,
`interrupt`, `steer`, `approve`, `deny`, `answer`, `mail.send`, `var.set` and `inject`, plus
project event-rule `run` during live
evaluation and explicit history catch-up. Event `mail.send` and `var.set` are literal
targetless coordination actions, with an opt-in [framed mail note](#framed-rule-mail)
for event-derived text. Event `inject` normally binds its Agent and turn
from the captured event. The [linked launch result](#worktree-review-recipe) form
resolves its manager from the originating launch. Event-rule `resume` is available in live evaluation
and finite `rule.catch_up`; both use the captured event binding and ordinary command admission.
The global event-rule `run` contract below uses owner-global approval and the shared frozen
execution path. Other full L4.2 action requirements remain cumulative. SEND uses the
existing Router path, keeps its exact target generation and turn association, and
`applied` does not assert task completion. `allow_self` defaults to false; see [Guardrails](#guardrails)
for the same-principal self-cause behavior for SEND and Run. Goal actions and project
configuration overlays remain outside this connected event-rule contour.

### Targetless launch

Candidate selection and its recorded reason follow the configuration routing contract at
first admission. Project/child authority is intersected before selection; retries retain
the original choice.

Live Owner rules and history catch-up use the same managed-worktree preparation
for targetless launch.

Queue assignment is configured in the unified settings file and runs through the existing
timer and ordinary `launch` path. Each firing reads the next bounded `.md` brief by
filename and emits one routing-aware launch. In a `worktree`-mode project that launch
gets the standard managed worktree an interactive top-level launch would get, frozen by
the daemon and prepared by Store in the launch admission; a rule cannot name a worktree
or base itself. `max_busy` counts unresolved launches,
linked initial sends and live Agents; an unknown command holds its slot. Store records
the admitted filename in the same transaction as the durable launch command. The name
stays recorded after restart and command retention. An unknown launch keeps its original
binding and outcome. The brief and any ready marker stay in the folder.
This is an automation increment, not a Task/Issue/acceptance engine.

### CI notification recipes

The previous engine's PR checks and red-main polling recipes are recorded in the
[pre-cutover source tree](https://github.com/UnknownAlienHuman/eliot-swarm-controller/tree/aba7e6dd81e7341ddfee9a07b7179834e399ce50/config/recipes).
The accepted [trigger and workflow contract](../swarm/implementation/config.md)
now owns automation.
Set each recipient to the Agent that owns the PR or handles failures on `main`.
The Owner selects the recipient explicitly. Project-rule mail still requires
the recipient's frozen authorization scope to match the project principal.

The owner starts a one-shot watch after the manager opens or updates the PR.
One bounded Run backs off while checks are absent or pending or GitHub is
unavailable. An empty check list on an open PR leaves the result pending, so
the watch works with on-demand CI. Completed checks, closure, merge, expiry and
an oversized check list end the watch. Expiry reports the last observed state.
The timer has no later slot. The watch verifies the current head and state
before using a terminal report stored for that head. An open or changed PR
gets a fresh observation. An expiry key is distinct from the completed-result
key so a later result on the same head can still reach the manager.

Red main records the failures observed on its first scan as a silent baseline.
Later scans report failed runs outside that baseline. The event carries the run
ID and the observed failing job names. The rule queues one framed note per run
ID within the standard `once_per` retention and capacity. Keep the recipe's
recent-run window shorter than key retention. Recorded GitHub runs can exercise
the baseline with a separate local state file.

Budget about 23 GitHub API requests per hour for a PR watch in its first hour
and up to 26 per hour for red main. GitHub's anonymous quota is 60 requests per
hour per IP address, shared across watchers. Both scripts use an available
`GITHUB_TOKEN` or `GH_TOKEN`, then an existing `gh` login if available. The
daemon scrubs credential environment variables from Run, so an authenticated
`gh` in the Run account supplies credentials there. Tokens stay in memory and
out of rule settings, argv, watch state and event payloads.

### Worktree review recipe

Run `swarm rule install-review --project ID --author PROFILE --workspace PATH`
to install the historical `review-after-turn.toml` recipe
through the existing rule save API. To replace an existing file, supply its
`--expected-revision` from `swarm rule read`. Approve launch, initial send and
inject in the project registration. Approve reviewer profiles with native read-only
permissions. The Owner explicitly installs the recipe because it launches a reviewer
and delivers its result.
An assigned project reserves launches for its current team. To review from a separate
checkout in that case, install an Owner rule, constrain the author's project in the
trigger, and give the reviewer an unassigned checkout. Project-installed review
launches inherit that project's policy. An Owner rule can specify `no_policy`.

The launch rule matches a passed project check for the author turn, selects the
recorded change size, and admits at most one review per fingerprint, up to two per
Agent per trailing day and at least two hours apart. A project without a configured
check can use the recipe's alternate successful `turn.completed` trigger.
For a successful required-check completion, Store commits one durable review
obligation with that exact completion. The obligation binds Agent, generation,
turn, completion sequence and captured worktree fingerprint; it pins the source
event until the obligation settles. Worker startup recovers only obligations
whose checker has not started. Claiming the checker is durable before execution,
so a restart after that point settles the attempt as unknown and never reruns it.
An unavailable or changed worktree settles without a pass. A later completion
does not replace an earlier obligation; each receipt remains bound to its own
completion and fingerprint. Recovery defers a no-rule decision until the initial
Owner and project rule inventories have loaded successfully; a temporary rule
read failure leaves the obligation pending.
`require_worktree = true` rechecks the exact captured Agent generation, workspace
and fingerprint before live admission and dispatch. This launch form requires live
event processing. The binding is to the observed tree
at those points. A reviewer reads the author's worktree, which can change during review.

For rules with `review = true`, Swarm reads the latest native
model observation, or the retained effective model, for the exact successful
author turn and selects the first eligible named
profile in lexical order. Project rules select only from the current registration's
approved profiles. A `role` restricts selection to its ordered candidates. An
explicit `profile` (the installer's optional `--reviewer`) pins a single candidate.
An Owner rule has no project allowlist, so pin it with `profile` or restrict it
with `role`; with neither, selection takes the lexically first eligible profile.
The reviewer must differ in catalogue provider and model family, based on the
case-insensitive model name stem. Profiles with setup or without a concrete model
are skipped. The normal launch path freezes the profile and rechecks independence
before admission. Missing author evidence or no eligible reviewer records a
refusal without launching a reviewer.

The recipe sets `review = true` and `include_patch_digest = true`. The daemon builds the existing
`agent.patch_digest` summary under the rule's Owner or project authority, using the
trigger's exact Agent generation, workspace, base and worktree fingerprint. If that
snapshot is no longer current or cannot be bound, the rule does not launch. A digest
whose own Git read is incomplete keeps its `complete` and `truncated` markers. The bounded
summary is appended to the reviewer launch text (at most 12 KiB, within the ordinary
64 KiB launch-text limit). The launch rechecks the fingerprint at dispatch.

A second rule uses `inject` with `from_launch` set to the initiating rule ID.
Swarm follows the linked initial SEND in that rule's namespace. It submits the
complete retained final text and the original author turn via `soonest`, using
the [shared insertion frame](#inject-context-at-the-safe-point). The daemon's
worktree fingerprint and delivery recheck state appear before the fenced review.
The optional `to` selects a local Agent explicitly. Otherwise Swarm uses the
author's parent, or the assigned local project manager for a top-level author.
Swarm rechecks the recipient and launch binding at admission. The normal insertion
size, generation and context-point bounds apply. The manager interprets the review
and decides what to do.

The owner configures a global assignment under `[automation.assignments.<key>]`:

```toml
[automation.assignments.muse-backlog]
folder = "C:/Development/Rust/agent-briefs/20261114/backlog"
workspace = "C:/Development/Rust/worktrees/main-20261113"
role = "worker"
max_busy = 2
interval = "30s"
enabled = true
```

`key` identifies one queue. A regular `.md` brief becomes ready when its size
and modification time match across scans at least three seconds apart. To
publish immediately, close the brief and create an empty regular file with the
same name in `.ready`, such as `.ready/0010-review.md`. The marker must be at
least as recent as the brief. The daemon checks the opened file's size and
modification time across the read in both cases. On each interval it selects
the lexicographically first eligible ready name. The Store admits each exact
filename at most once per key.

An upgrade seeds admitted names from retained launch commands and freezes the
legacy cursor as a floor. A name at or below that floor requires the Owner to
select it explicitly with `swarm timer run assignment-KEY --include NAME`.
Explicit inclusion uses the same readiness and deduplication checks. Names
above the floor can arrive in any order. New queues have no legacy floor.

Each firing scans up to 500 entries in the briefs folder, excluding `.ready`.
Overflow fails the slot before selection. Each brief is
limited to the ordinary 64 KiB launch-text bound. Unsafe, oversized or invalid UTF-8
briefs fail the slot visibly. An unreadable or missing briefs folder fails only that
assignment's slot with its code. A scheduled check that starts no work advances to the next
interval when the folder has no new brief (`not_found`), eligible briefs are settling
(`brief_settling`), or only older names await explicit inclusion (`brief_requires_include`).
Each skipped or rejected slot commits its code as the timer's `last_outcome`
with the slot, and an admitted slot clears it, so timer reads show why the last check
started nothing. An idle folder check advances the timer without a `rule.skipped`
event. Other scheduled skips emit that event when their reason changes or when
the slot carries a capacity diagnostic. A manual run changes neither
`last_outcome` nor `last_key`.
A capacity, provider, workspace or transfer wait keeps the due slot. Timer and
rule-list readback report the current wait code in `last_outcome` while the
slot remains due.
Settings generate a global interval timer
rule and an ordinary completion rule. Before admitting cleanup, Store verifies that
the captured Agent/generation was launched by this assignment's own launch for the
same key in the global Owner principal namespace. A matching `event.cause.rule` name
alone grants no cleanup authority; project rules with the same name remain separate.
The completion rule stops only that captured Agent/generation,
releasing native live capacity after custody closes. Native `data.cause` is not a match
authority. Assigned Agents own one brief. Without `goal` that is one-turn work,
retired after its terminal turn. With `goal = { check = [...], max_rounds, max_turns,
max_without_progress, check_timeout_ms }` it is Goal-owned work: the launch freezes
the brief's Goal (text naming the brief, the check run in the Agent's workspace), and
the admission transaction installs it bound to the generation that launch starts,
before any native dispatch. The ordinary Goal loop then rounds on idle. When that Goal
completes or blocks, its round commit emits `goal.changed {status, reason}` carrying
the launch's cause, and the generated completion rule matches `goal.changed` instead
of `turn.completed`. Store authorizes the retirement through the same launch-ancestry
check, and refuses a `turn.completed`-caused retirement while that generation's
assignment Goal is still open, so switching an assignment between modes never cuts a
running Goal. Like any cadence-less Goal, an assignment Goal needs `max_turns` or
`max_rounds`. A cleared assignment Goal retires nothing; the Owner stops that Agent. A
handoff of an assignment Goal does not carry the launch cause to the destination, whose
Goal is then ordinary.
When the assignment sets `cleanup_on_retire = true` (default false), the
applied stop also cleans that Agent's build, temp and managed-worktree
artifacts inline in the stop worker: same authority check, same quiescence
gate and guarded deletion, with retained receipts, and no second executor.
The daemon's periodic automatic cleanup uses the same guarded paged planner.
Omitting `automation.auto_cleanup` enables guarded child completion cleanup and
previews age-based cleanup. Setting `automation.auto_cleanup = true` also enables
age-based removal after the first complete preview of each daemon startup.
Setting `automation.auto_cleanup = false` pauses both paths. The age-based sweep
sends one Owner `notify` after a complete
sweep, with the planned would-remove and kept totals and the configured
enablement; pages do not each send a notice.
`enabled = false` (default true) pauses the assignment at timer admission before
`settings.save` acknowledges it. An unrelated rules-file parse error can retain the
previous rule snapshot, and the saved pause still fences fresh scheduled and manual
admissions. Effective timer reads report the pause. The admitted names and schedule
position are retained. The completion rule stays enabled, so Agents already running
still retire.
Manual timer runs use the same readiness and admission checks. Store serializes
simultaneous firings using the unique assignment key and filename.
The ordinary command ID remains the timer child ID, preserving exact same-ID replay.

The existing Owner timer worker arbitrates due assignments and explicit interactive
launch intents. It uses the oldest eligible due timer or enqueued intent within each
project. A timer with an open action keeps its due slot and yields to other work in
its project until the action settles. Ties between
assignment timers use their rule IDs. An interactive intent wins an exact timestamp
tie with a timer. Ready, unadmitted briefs within an assignment are considered in
filename order. A head waiting on
capacity, a provider, a workspace or transfer keeps its position within its project
and other projects still get a chance.

After choosing a project, routing selects an eligible installed candidate using
the [routing policy](configuration.md#routing-policy-s3). Waiting automatic role
launches re-evaluate candidate capacity and provider holds on every visit. They
also evaluate quota reserve and unknown readback when configured. An explicit
profile keeps its model, account and route binding. The
manager's Owner-granted priority orders fresh heads from highest to lowest. Within
each priority tier, projects rotate after the last successful admission. At 30 seconds
of waiting, heads take precedence in a single project rotation, so repeated priority
changes cannot keep overtaking them. The selected brief filename, assignment
key and capacity bound accompany the normal launch command for Store validation. Store
maintains unresolved assignment membership transactionally with command and turn changes.
It counts indexed unresolved membership, including unresolved launches,
linked initial sends, and starting, running or unknown native turns. Counting stops
at `max_busy` and excludes completed history. An unknown turn on a lost generation
can release its assignment slot after 60 seconds from the persisted unknown transition
once custody has closed. Its outcome remains unknown. Store checks admission history,
all applicable capacity bounds and provider holds in the normal launch transaction.
A full scope keeps the due slot available for the next arbitration pass. Capacity waits
re-arbitrate on committed `capacity.released` (not on `stop` acceptance), and a
`capacity_unavailable` probe neither advances the rotation cursor nor lets a later
project in the same pass claim a slot on the blocked shared scope ahead of the waiting
project. An already-dispatched or unknown command retains its reservation until verified closure.

A completed Codex turn can carry the typed `provider_response_withheld_fact`, whose
optional `reset_at` is an absolute Unix timestamp in milliseconds supplied and
normalized by the adapter. Store records `provider.response_withheld` once for the
exact pending send-bound turn from live delivery, backfill or daemon recovery
readback, and copies a supplied `reset_at` to the durable event's top level. Backfill can use the turn's
persisted command binding when the terminal names none. Observer-only Agents and
turns without an exact local send cannot trigger handoff. The fact's typed detection
provenance is retained by recovery and Store.
The daemon's [automatic handoff policy](configuration.md#automatic-handoff-918)
uses it to continue the work with the standard handoff brief. The original
command and terminal outcome remain in history. One reserved fresh session on
the same preset is allowed per task lineage in 30 minutes, with its original
provider binding and explicit model. Otherwise only Owner-configured fallback
presets are eligible, subject to withheld-route evidence. An unavailable
successor is an Owner decision.

The `launch` action submits the existing ordinary launch command with flat fields. An
explicit `profile` or a routing `role` may be supplied; they are mutually exclusive.

```toml
[[rule]]
id = "launch-on-result"
on = { event = "turn.completed", match = { "subject.harness" = "codex" } }
do = [{ action = "launch", profile = "codex-luna", workspace = "/work/eliot", text = "Review ${data.status}" }]
```

`workspace` is a nonempty literal path to an existing workspace. `profile`, when present,
is a nonempty literal profile name; `role`, when present, is a nonempty literal routing
role. Neither accepts templates. Both may be omitted to use the routing default.
`text` is optional; for event rules,
its value is rendered once from the captured event context and frozen into the launch
command. Timer launch uses the same action shape, but its optional text must be literal.
An event launch with `require_worktree = true` and review text can set
`include_patch_digest = true` on `turn.completed` or `project.worktree.check.passed`.
Project rules can attach a digest for an author from their registered project.
The digest uses the triggering worktree fingerprint, and the launch follows the
existing live-only worktree guard. Only `review = true` selects an independent
reviewer; a digest-only rule follows the normal project or Owner submission path.
Optional `goal` is a partial Goal object and `no_policy` is a nonblank, one-line reason
of at most 256 bytes with no control characters. Both are literal and map to the
ordinary launch's `args.goal` and `args.no_policy`; `goal` fields override policy
defaults individually, while `no_policy` skips those defaults. Nullable member `null`
and empty collections remain explicit; whole-object `goal = null` is invalid. Only an
Owner may override `check`, `check_cwd` or `escalation`; an Agent or project-rule
caller can tighten project policy or opt out. Settings-generated assignment timers add
`assignment = { key, folder, max_busy }`; this
form requires a role and obtains `text` from the next brief at timer admission.
Launch text follows the ordinary launch/linked-send 64 KiB persisted-text bound. A
nonblank text value uses the normal linked `send` admission and dispatch path. The launch
and its linked initial `send` are one configured launch action and consume one configured-
action counter; the generated `send` is not a second configured action.

Launch readiness, linked-input application and turn completion are separate outcomes of the
existing command and turn path, not additional wire statuses. The ordinary launch result
reports session readiness. The linked `<id>/send` uses its existing command state: `applied`
means its input was associated with the exact turn, and its existing `command.applied`
event/readback carries that association. It does not mean the turn completed; read the turn's
terminal result separately through the existing turn readback. While the linked `send` is
`accepted`, `queued`, `dispatched` or `unknown`, hold the next timer firing and any later
ordered action. `applied` closes the input-application gate without waiting for the turn to
finish. A linked send that is `rejected`, `failed` or `cancelled` cancels undispatched ordered
successors under the existing sibling semantics. `unknown` remains blocking and is never
replayed.

When [Agent deletion](api.md#agent-and-daemon-read-views) removes the full command set of a rule
or timer launch, the rule cursor and timer schedule state stay durable. A consumed
slot stays consumed, and a deleted manual firing ID remains bound through the retry
window.

The emitted command has `target = null`, `expected_generation = 0`, and no turn or request
binding. Event Agent/generation fields do not select or retarget the new Agent. The rule
worker and Store retain the authoritative triggering event identity and verified cause
with the action admission; they are not copied into launch args. For the linked initial `send`,
verify causal ancestry from the launch command to that `send`; `EventCause.rule` alone does not
prove the relationship. No `project` field grants authority: `Agent.project` remains descriptive.

Owner rules use Owner authority. Project launch requires all of the explicit `launch` action
grant, an approved named profile, and revalidation of the current canonical project registration
and checkout. Nonblank initial text additionally requires the explicit `send` grant and creates
the ordinary linked send. The selected profile supplies model, effort, permissions,
executable and other profile settings; a rule cannot override them. A profile that requires
setup is refused. Workspace paths are checked by normal launch admission. Managed
worktree/base fields and per-action overrides are unsupported and rejected; unrecognized
fields remain errors rather than being discarded.

For an existing request ID, return the retained admission/result before resolving or freezing
current profile or workspace values. This replay does not re-dispatch an uncertain external
effect or silently choose another profile or workspace.

Managed project automation uses the existing timer, routing and command path.
Project-owned rules keep their registered policy. Manager-directed work must
carry the current [assignment](coordination.md#project-manager-assignment) binding
through admission and dispatch, including queued launch. An epoch change does not
rewrite pending work or replay an uncertain effect. The timer arbiter visits one
launch head per project per pass across assignments, queued intents, and ordinary
direct requests. It retains the project rotation cursor with each admission and
checks overlapping reservation scopes in the same transaction. A capacity release
wakes the same arbiter.

### Resume a retained Agent

The `resume` action submits the existing ordinary `resume` command through the Router/Store
path:

```toml
[[rule]]
id = "resume-after-known-stop"
on = { event = "command.applied", match = { "event.data.command_id" = "01ARZ3NDEKTSV4RRFFQ69G5FAV" } }
do = [{ action = "resume", target = "${event.agent}", expected_generation = "${event.generation}", text = "Continue: ${event.kind}" }]
```

The match value must be the exact known Stop command ID. Store's `command.applied` event
provides `event.data.command_id`; this example assumes no `event.data.verb`, does not filter on
a post-stop `subject.state`, and does not depend on `agent.stopped` being emitted. This is one
post-stop trigger example, not a restriction on event kinds; other committed events can trigger
resume when their captured Agent/generation and current Store admission are valid.

The ordinary command DTO is [Core `CommandSubmitRequest`](../../crates/eliot-core/src/api/mutations.rs).
For event rules, `target` and `expected_generation` resolve exactly to the captured
event-time Agent and old generation `N`. For scheduled and manual timer rules, both are
configured literal values: the target names the retained Agent and the generation is its
literal old `N`. Timer Resume has no event or subject binding and never refreshes `N` from
live state; ordinary command admission rejects a stale value. In either context, the
ordinary command has no turn/request binding. Store advances that same Agent to `N+1` only
if it is stopped, failed or lost, has no active turn, and has a retained subject resumable by
its harness. No replacement Agent is created. Native Codex resume keeps its pinned native
binding and uses normal native readback. Subject grammar remains plugin-owned. Resume keeps the retained
subject, profile and workspace, replays no old input, and accepts no profile, workspace,
worktree, base, setup, model, effort or permission override.

`text` is optional, but a supplied value must be nonblank. Event text is rendered once and
frozen under the ordinary persisted-text bound; ordinary command validation rejects blank
rendered text. Timer text is literal, and supplied blank or whitespace-only text is rejected;
omission remains valid. Nonblank text creates the normal linked `<resume-id>/send` for
generation `N+1`; it is one configured `resume` action, and the linked SEND keeps its own
command ID and verified cause ancestry. Apply the linked-input ordering gate above: accepted,
queued, dispatched or unknown input holds later timer/action work; applied confirms
input-to-turn association, while the turn's terminal result remains separate. An unknown
resume or SEND is never replayed.

Owner rules use Owner authority. Project event and timer rules require an explicit `resume`
action grant and the current canonical registration, checkout and approval for the retained
profile. Nonblank text also requires an explicit `send` grant. `Agent.project` remains
descriptive and never establishes project authority.

Rate accounting uses the configured `RuleLimit` scope. With `per = "agent"`, targetless `run`
and `launch` have no target Agent and contribute no Agent-scope count; never borrow the
triggering event's Agent. Event `resume` uses its exact captured Agent; timer `resume` uses
its configured literal target. With `per = "rule"`, each configured launch or resume counts
once; a linked initial SEND is not counted again.
The existing global action guard also counts each configured action once. Only the selected
`RuleLimit` scope applies, so `per = "agent"` does not additionally
impose a per-rule count. The `RuleLimit` configuration is unchanged, and this introduces no
new quota or accounting key.

### Inject context at the safe point

The `inject` action submits an ordinary `inject` command through the Router and
Store. Each insertion begins with `[Swarm note from {sender}] This adds to your task and does not replace it.`
The body uses the common quoted-data fence. The frame and fence count toward the wire budget.

```toml
[[rule]]
id = "hook-context"
on = { event = "hook.before_tool" }
do = [{ action = "inject", target = "${event.agent}", at = "soonest", text = "Current tool: ${event.data.tool}" }]
```

`target` renders from the captured event and must equal `event.agent`;
`expected_generation` binds the captured event's generation. For
`at = "turn_safe_point"` and `at = "active_turn"` the rule also binds `expected_turn_id` to the captured
event's nonempty `data.turn_id`. Store enforces these bindings and the live Agent
generation at admission. For `at = "next_input"` the command carries no turn
binding and is claimed by the next send in that generation. For `at = "soonest"` the
rule retains the event's turn when available. Swarm chooses the native point and moves
an unclaimed insertion to the next input when the active turn ends before delivery.
`text` renders once from the captured event and is frozen under the
512 KiB text bound. Store revalidates the exact Agent and the bound turn
at admission and at the dispatch effect boundary; adapters whose effective
`context_points` lack the requested point return their typed `unsupported`, never a
weaker send. `inject` requires an event trigger and is unsupported for timers.

Swarm uses the same insertion path for notes about a confirmed edit outside the
worktree or the frozen Goal scope, repeated command failures, and a turn with edits
and no passing configured check covers its latest observed edit. Swarm does not queue
`no_check_before_end` when passing check evidence covers that edit, or
when the automatic driver's own enablement, key, probe and gates admit a round for
that idle point (#904, #868, #881). A recorded Goal check has no `completed_at`
upper bound: a round commits only while the Agent is idle, so its check lands after
the turn and covers the turn's final files. A round already in flight also counts,
because the driver runs on the newest unspent idle key when that round ends. Notes bind to the captured
Agent and generation. Git snapshots supply scope evidence when Swarm can bind
the observation to a running turn. A worktree note identifies the reported path
and asks the Agent to move an outside change into the worktree or explain why
it belongs outside. Edit facts use workspace-relative paths when verified inside
the worktree. Outside paths retain a bounded, redacted location and replace the
user-profile prefix with `%USERPROFILE%` before persistence. Unavailable paths
use the redacted basename and a hash.
Swarm deduplicates worktree notes by captured Agent, generation, turn and path.
Goal scope notes deduplicate each path across the generation. Up to four edit
notes can be admitted for a turn.
The note worker logs individual fact errors and advances its persisted cursor
after processing each event. A task card summarizes the retained task brief, branch and Goal in
at most 700 bytes. With no Goal set, it names the first linked input as the objective
([Default Goal objective](#default-goal-objective)). Swarm adds it after native
compaction (manual or automatic, on every harness that reports one), resume, switch or
handoff, at most once per turn. On an idle generation it waits for the next real input,
which can be the first linked input. See [context notes](coordination.md#context-notes)
for the lifecycle and attention behavior of the deferred note.

A completed fast project check records a daemon event in the `project` family
with kind `project.check.finished`, its triggering edit sequence and exit code.
If the turn start falls within pruned event history, edit and check coverage
for the turn are unknown and Swarm skips the reminder. The turn-end reminder
accepts a zero-exit receipt for the same generation and turn window when its
triggering edit sequence covers the latest observed edit.
An exact native check must start after the latest edit and retain a matching
successful completion. A zero exit counts, and native `completed` counts when
the adapter reports no exit code. A reported failure status or nonzero exit
does not count. A passing Goal round that settles the current Goal revision also
counts after the latest edit, including when it settles after turn completion.
Older native command events without a truncation flag count when the exact
command is short enough to rule out truncation. Fact counters use later
confirmed check, command or Git evidence where available. Without a confirming
fact, correction remains unverified.

Successful turn-end checks create durable completion obligations before the
event is acknowledged. The daemon claims an obligation before running its
checker only after acquiring the workspace permit. Shutdown while waiting for
that permit leaves the obligation `not_started`; no durable claim has been made.
Uncertain results settle as unknown without replay. Unknown outcomes appear in the Owner inbox as
`project_check_outcome_unknown`, bound to the retained completion event. A
rejected rule or project-registration read does not settle an obligation as
stale; inventory readiness returns only after a successful reload.

For [#881 item 2](https://github.com/UnknownAlienHuman/eliot-swarm-controller/issues/881),
the next-input move at turn end substitutes for a Claude Stop hook. Pending
inserts can still be delivered by the before-tool and after-tool callbacks.

### Automatic background-process wake

For [#879](https://github.com/UnknownAlienHuman/eliot-swarm-controller/issues/879), [#883](https://github.com/UnknownAlienHuman/eliot-swarm-controller/issues/883), and [#903](https://github.com/UnknownAlienHuman/eliot-swarm-controller/issues/903), Swarm wakes an Agent whose turn ended
while a background task it launched is still running. When a `turn.completed` with outcome
`success` or `failure` commits, the note worker freshly samples that generation's
custody and picks one top-level [candidate](monitoring.md#background-process-wake-candidates)
still attached to a native tool launch from that completing turn: the first process still
running from the newest such call. An attached tree may include a build tool or package
manager. When a helper's launcher exits, a surviving compiler-cache server, build daemon
or language server needs its own explicit launch evidence to arm. A harness notify helper
at turn end has no such binding. While an overlapping window belongs to a harness-owned
background task, Swarm leaves the wake to the harness. The
[candidate rules](monitoring.md#background-process-wake-candidates) use the
adapter's task and wake-scope facts to determine whether a survivor can arm when
`tool.background_ended` commits. Swarm retains one `waiting`
row in `background_process_wakes`. Nothing arms when the turn ended with a stop or
interrupt, when it ran no native tool (including a turn started by a wake), or
when the Agent has an open or same-turn
[self-wake](coordination.md#agent-self-wake-833-item-3). It also does not arm when an
automatic wake is open for the generation or already ran for that turn, or the
process already had one in the generation. A lagging or replayed completion arms
only while the Agent has no active turn (or that same turn) and no newer turn has
started. An Agent declares a long-lived server with `emit` topic
`background.server` and data `pid` or `command`. A matching process and its shell
ancestors never arm. The arm reads only bounded fields under a short Store lock.

A dispatched Owner or Agent interrupt suppresses commandless native wakes in
that generation until the next Owner or Agent SEND binds to a turn. An already
queued SEND keeps its position and starts after the cancelled wake settles.
At a commandless turn start, Store checks this interrupt fence and the frozen
profile's durable model and provider holds. The committed start records the
reason for any required cancellation. The adapter sends the exact native
cancel before processing further wake output.

When that exact process identity exits, Swarm delivers one note in the
[shared insertion frame](#inject-context-at-the-safe-point) at the soonest point.
That is an `inject` into an active turn whose context points allow it, otherwise
an ordinary `send` with the reserved delivery command id. The command journal
attributes both to the Swarm principal `swarm_note:background_process_wake`, never
`owner`. The note gives the pid, the raw OS process exit code (or `unknown`; Git
Bash `exit 7` reads 1792 on Windows), the redacted process command line (at most 512 bytes), and a bounded output tail when exactly one tool
call contains the process start and its `tool.completed` captured one at arm time.
When several tool calls contain the start, the note says the tail was omitted.
Redaction of the command and tail masks known Swarm secrets literally plus common shapes: `--password`,
`--token`, `--secret` and `--api-key` style flag values, `Authorization:` and
`Bearer` credentials, and `NAME=value` where NAME contains TOKEN, SECRET,
PASSWORD or API_KEY. Other secret forms in a command line or output can remain. After `daemon.background_wake_max_wait_secs`
(default 1,800, at most 86,400) the note says the process is still running. An
unknown observation, a stop, a generation change or a terminal Agent retires the
wake without delivery. Delivery follows the self-wake rules: bounded pre-admission
retries, a delivery command id checked before any retry, and no replay of a
retained unknown.

`swarm show` prints the pending automatic wake (`pending_background_wake` in
`agent.get`). The `swarm autonomy` Swarm fact notes row counts settled automatic
wakes as kind `background_process_wake`: delivered, expired, and cancelled (stop,
stale generation or failed delivery). Plugins add nothing; they keep translating
native tool starts and exits ([#881](https://github.com/UnknownAlienHuman/eliot-swarm-controller/issues/881)).

## Outcome chaining

Run settlements use `command.applied`, `command.failed` and `command.unknown` with
`data.verb = "run"`, `data.state` and the exact `data.command_id`. A project Run also
has `data.rule_project`. Match it with `event.cause.rule` to select a rule within its
namespace. An observed script exit is in `data.outcome.process.direct_exit`, including
its `exit_code` when available. An applied Run has a successful exit and admitted
script output. The `script_exit_failed` cause selects an observed nonzero exit.

`turn.completed` has the native terminal outcome in `data.outcome` (`success`,
`failure`, `interrupted` or `unknown`). For a turn started by a rule's SEND,
`data.command_id` identifies that SEND and `event.cause.rule` identifies the rule.
A launch with text uses its linked initial SEND, which carries the launch rule's
cause. `turn.unknown` records an uncertain terminal with `data.outcome = "unknown"`
and the SEND ID when Store can prove that binding.

Swarm captures worktree facts for an enabled owner or project rule that uses them
and matches the author's configured subject. `data.worktree` carries the exact base
commit, fingerprint, changed files and changed lines when the Git observation is
complete. Lines count additions and deletions, including nonignored untracked text.
Match `data.project_check = "off"` to use a successful completion in a project without
a configured check. When a configured check applies, the completion carries
`data.project_check = "required"`. Match the separate `project.worktree.check.passed`
fact, which binds the same author turn and worktree after a confirmed passing check.
A successful check whose observed fingerprint changed emits
`project.worktree.check.refused` with `reason = "fingerprint_changed"`.

To launch a fixer when a project check exits unsuccessfully, put the timer and follow-up
definitions in the registered project's rule directory. In this example the project
`app` approves `run`, `launch`, `send`, the `pwsh` interpreter and the `fixer` profile.
`check.ps1` is under the project's `.eliot/scripts/` directory. Use the registered
checkout path as returned by `project.get` for `workspace`.

```toml
[[rule]]
id = "quality-check"
on = { every = "1h" }
do = [{ action = "run", cmd = ["pwsh", ".eliot/scripts/check.ps1"] }]

[[rule]]
id = "fix-quality-check"
on = { event = "command.failed", match = { "data.verb" = "run", "data.rule_project" = "app", "event.cause.rule" = "quality-check", "data.outcome.cause" = "script_exit_failed" } }
do = [{ action = "launch", profile = "fixer", workspace = "/work/app", text = "Investigate check exit ${data.outcome.process.direct_exit.exit_code}." }]
```

To notify on success and resume once on a known unsuccessful terminal turn, match the
producer `fix-quality-check`. A terminal turn leaves the live Agent idle. To resume its
native session into a new generation, first stop the exact generation and use the applied
Stop from that rule as the trigger for `resume`. For project rules, grant `notify`,
`stop`, `resume` and `send` explicitly and use rule IDs unique to the intended chain.

```toml
[[rule]]
id = "notify-fixer-success"
on = { event = "turn.completed", match = { "event.cause.rule" = "fix-quality-check", "data.outcome" = "success" } }
do = [{ action = "notify", message = "The fixer task completed successfully." }]

[[rule]]
id = "retire-fixer-for-resume"
on = { event = "turn.completed", match = { "event.cause.rule" = "fix-quality-check", "data.outcome" = { one_of = ["failure", "interrupted"] } } }
do = [{ action = "stop", target = "${event.agent}", expected_generation = "${event.generation}" }]

[[rule]]
id = "resume-fixer-once"
on = { event = "command.applied", match = { "event.cause.rule" = "retire-fixer-for-resume" } }
do = [{ action = "resume", target = "${event.agent}", expected_generation = "${event.generation}", text = "Investigate the known unsuccessful result and continue once." }]
```

The resumed turn has the retry rule's cause, so its terminal cannot reenter the stop
rule. Unknown turns and unknown Stop outcomes require readback before further action.

## Matching and rendering

`on.event` names a literal static committed event kind; ephemeral samples are not
triggers. Match paths resolve only against `{event, subject, data}` using the persisted
event-time snapshot. `subject` may be absent for non-Agent facts, and there is no
undocumented `agent.*` alias.

Scalar values compare exactly. String values beginning `glob:` use glob matching and
strings beginning `re:` use regex matching. `{ one_of = [...] }` accepts scalar choices;
`{ exists = true|false }` tests whether a path is present. Conditions combine with AND.
Use `{ at_most = N }` for a nonnegative integer at or below `N`.
Missing paths do not match equality, choices, patterns or numeric bounds. Use `exists = false` to check
for absence. A field can have `{ not = CONDITION }` with any one of these conditions.
`not` complements the result, including when the source path is absent.

Use `any_of` inside `match` for OR across fields. It takes 1 to 32 nonempty field
tables. Each table is an AND group with the same paths and field operators. The top-level
field conditions and at least one alternative must match. The file-size and pattern
bounds also apply to the alternatives. `any_of` groups and `not` operators are each
one level deep.

```toml
on = { event = "turn.completed", match = { "data.outcome" = { not = "success" }, any_of = [{ "subject.harness" = "claude" }, { "subject.profile" = "batch" }] } }
```

An `if` builder needs OR across different paths and a way to complement a comparison.
Overlapping alternatives admit a single firing of the rule. Separate OR rules could
each admit an action, and `exists = false` only tests absence. Invalid pattern syntax
rejects the file. Unresolved action placeholders fail admission.

Substitution fills argument values, never executable/action kind, option name,
environment name, credential or authority scope. Workspace/ref/remote substitutions
still pass their normal validation. Selectors resolve once at firing to concrete
Agents/generations; delayed steer/interrupt/replies also retain exact turn/request ids.
Dispatch revalidates that binding without retargeting newer work.

## Actions are commands

A firing has a Store-only parent command and ordered children using existing command
fields: `parent_command`, `link_kind=rule_action`, `ordinal`. Parent outcome identifies
the fixed child set; its applied status means admission, not completion of the workflow.
Child ids derive from principal/rule/revision/trigger/index. No additional run tables.

For `rule_action` siblings, dispatch waits for the preceding sibling to be applied.
Rejected/failed/cancelled cancels undispatched successors; unknown holds them until
resolution. Selector children remain independent and are not accidentally serialized by
this rule. The renderer defines the nesting for a selector action before any dispatch;
its parent is complete for ordering only when every concrete child is applied.

Applied `send` means exact input-to-turn association, not successful task completion.
To react to a result, use a later rule on that turn's terminal event/cause. Do not add a
hidden wait/acceptance state to the router.

| Action | Existing implementation path |
| --- | --- |
| Agent verb | router with generation/turn/request binding |
| `launch` | targetless ordinary launch command at generation 0; optional nonblank text creates the normal linked `send` |
| `mail.send` | targetless ordinary command; Store atomically commits one scoped queued-mail fanout with its Applied outcome |
| `var.set` | targetless ordinary command; Store atomically commits one versioned variable write with its Applied outcome |
| `inject` | `soonest` selects an available native point. Explicit `turn_safe_point` and `active_turn` bind the captured turn. `next_input` binds the generation. |
| `run` | targetless `SubmitCommand` via Router; bounded child under saved authority; emitted commands become ordered children |
| `notify` | targetless ordinary command; Store atomically commits one persisted `x.user.notify` event with its Applied outcome (local log only) |
| `emit` | targetless ordinary command; Store atomically commits one persisted `x.user.<topic>` event with its Applied outcome (local log only) |
| `git.fetch` | targetless ordinary `SubmitCommand` through Router/Store with frozen intent and readback |
| `git.integrate` | targetless local merge and project check on pinned branch tips, available to configured event and timer rules |
| `git.push`, `git.worktree` | unsupported as general rule actions; checked Task publication owns branch and main pushes |

Scripts/commands that finish unsuccessfully can have partial effects. `failed` does not
mean rollback; uncertain outcomes stay `unknown`, and neither is automatically rerun.

`notify` and `emit` are local-only in this increment: no desktop delivery, no
webhook, and no external message is sent. Both are targetless ordinary commands
(`target = null`, no generation/turn/request binding) whose Core
[`NotifyDefinitionArgs`/`EmitDefinitionArgs`](../../crates/eliot-core/src/api/notify.rs)
are validated literally at admission (no templates; bounded, secret-checked
payloads). Public admission decodes and validates the pure payload before
taking the Store lock. Store checks the bindings and topic in its admission
transaction. The original command JSON remains the digest and replay input,
including explicit nulls. Rule-derived commands decode at Store admission.
At dispatch, the Store decodes the retained command and commits one
event (`x.user.notify` with `{message,title?}` or `x.user.<topic>` with
`{data,key?}`) together with its
Applied settlement in a single Store transaction, then publishes the committed
batch (the user event first, then `command.applied`) on the bus; the Applied
readback carries that event's kind and seq as the standard command readback,
and a commit failure settles Unknown. A future desktop or
approved-webhook increment must add its own delivery binding and must not
reuse this local path as a transport.

`mail.send` and `var.set` are scoped coordination actions through the existing
Router/admission path, not a new executor. Both are targetless ordinary
commands (`target = null`, no generation/turn/request binding) whose Core
[`MailDefinitionArgs`/`VarDefinitionArgs`](../../crates/eliot-core/src/api/coordination.rs)
are validated literally at admission (bounded, secret-checked payloads).
The rule file also accepts `msg.send` as a compatibility alias for
`mail.send`, and the canonical verb is `mail.send` (the CLI spells the same
effect `msg send`). Admission freezes recipient/project scope under the saved
originating principal: Owner reaches any existing Agent and names its variable
scope explicitly, while a project principal `project:ID` reaches only Agents in
its own project and writes only its own `project:ID` scope (an omitted scope
defaults to it). For project mail, Store resolves the registration ID and checks
the recipient's approved profile and checkout or managed worktree binding.
Project registration must grant each canonical verb explicitly in `actions`;
the captured registration revision is checked at dispatch and effect commit.
The Router decodes and validates the retained payload before taking the Store
writer. Store rechecks its binding and reuses the existing authorization, mailbox limits,
compare-and-swap/version semantics and
delivery/acknowledgement semantics; a stale or unauthorized destination fails
explicitly. Each admitted rule child commits its effect together with its
Applied settlement in a single Store transaction without entering the public
write-id namespace, then publishes the committed batch in order while still
serialized with the writer: `mail.send` publishes `command.applied` carrying
the delivery readback and uses the committed recipients for mailbox wakes through the
existing coordination wake path; `var.set` publishes `var.changed` first, then
`command.applied` carrying the write readback. These rule-produced events carry
the exact child command's verified cause, preserving the depth-five guard;
standalone coordination events keep their existing semantics. Mail delivery IDs
use `rule:<ULID>/<recipient>` outside the public write namespace: the ULID's
timestamp is the child's persisted admission time and its entropy is derived
deterministically from the child identity. Pruned deliveries therefore retain
the ordinary idempotent acknowledgement age semantics. Definite validation,
authority, mailbox-capacity and CAS refusals settle Rejected with their code;
uncertain persistence or commit failures remain Unknown.
Malformed action fields report the recognized action, field path and reason
without including rejected values or rule source excerpts.
Replayed or restarted source events never duplicate the effect: an
already Applied child returns its recorded result without a new delivery or
write. Direct control actions stay bound to their event subject, and scripts
are not turned into Owner RPC clients.

### Framed rule mail

An event rule can set `note = true` on `mail.send` to render its `text` from
the captured event and wrap it in the shared [Swarm note frame](#inject-context-at-the-safe-point).
This gives subjectless script events a delivery path to a configured Agent.
The recipient and optional thread remain literal. The frame and quoted text
must fit in the ordinary mail body bound after rendering. Swarm submits the
result as ordinary queued mail and presents it through the normal mail wake
and acknowledgement path when the recipient is eligible.

## Git actions

The Router and Store admit `git.fetch` and `git.integrate` through the ordinary command path. `git.fetch` is available to Owner and
registered-project event or timer rules.

### Branch dependence notices

Swarm uses a committed `git.upstream_moved` fact to check the exact topic HEAD
against the locally visible upstream tip. It mails the bound manager when
the branch still depends on a recorded base newly contained in upstream,
including a verified squash, or a previously verified base branch was
deleted. A bounded private `git merge-tree` preview also qualifies when it
reports conflicts against the new upstream. That mail names the conflicting
paths and the exact tip. A clean upstream move without a retired dependency
produces no mail. Preview output objects stay in the daemon's private Git
directory and never change checkout refs, index or working files.

Swarm uses the existing context-note cursor and mail admission. Retained mail
deduplicates by repository, topic branch and upstream tip. A conflict may wake
an idle manager under the ordinary mail gates. For a retired base alone,
waking requires queued input whose preceding retained Git observation identifies
that manager's branch, workspace and generation.
The [Owner settings](configuration.md#daemon-and-automation-settings) control
delivery and waking. Fetch and rebase decisions remain Owner-controlled.

### Local branch integration

`git.integrate` takes a literal registered repository, base branch and ordered local
branches through the [integration DTO](../../crates/eliot-core/src/api/git_integrate.rs).
An event or timer rule in a registered project needs `git.integrate` in the Owner's
action allowlist and must name that same project. An authorized manager can request
the same operation through [the coordination command](coordination.md#integrating-agent-branches).
Integration runs when a caller requests it or a configured rule fires.

The daemon pins branch tips before admission and uses the Store repository write gate
shared with publication and workspace operations. It merges in a daemon-owned
temporary checkout with a private index, then runs the registered project's
`policy.check` against that combined commit. A conflict returns bounded paths. A
nonzero check returns a bounded diagnostic tail and identifies any branches that fail
when checked individually against the same base. If every branch passes separately,
the result identifies a failure in the combined tree. A local execution failure leaves
that branch's check unconfirmed. Unconfirmed effects retain their `unknown` state for readback.

Store commits the integration's scratch and process custody before mutation. Startup and
the next integration request reconcile interrupted scratch after process exit is proven.
The integration check receives no `ELIOT_ARTIFACT_ROOT`; `build/check.py` therefore puts
Cargo output in `target/project-check` under the temporary checkout. That checkout is
inside the unique integration scratch root, which reconciliation removes only after
integration process custody is proven closed. A pending cleanup retains the scratch and
the command's `unknown` outcome. Reconciliation removes the recorded scratch root,
including the checkout, private index and build output, plus the unique Git registration.
It retains the interrupted command's outcome. A cleaned scratch-only interruption
releases the repository write gate. A possibly modified target ref keeps that gate.

An explicit `fast_forward_to` names a local branch to advance after a passing check.
The daemon checks ancestry and the previous ref value and refuses checked-out targets.
If readback detects a checkout racing with the update, the daemon attempts a CAS rollback
from the integrated OID to the previous OID and reports the compensation with an
`unknown` command outcome.
Integration performs no remote operations.

### Checked Task publication

Configure review and publication in the accepted workflow. A checked Task
enters the integrator with its admitted Candidate, CheckRuns and applicable
merge Gate. Legacy `git.publish` rules cannot supply that Candidate.
See the [cutover and publication contract](../swarm/implementation/integrator.md).

### Fetch validation

Validate an owner-registered repository, approved remote and exact OIDs. `source_ref` is a
full valid ref. `tracking_ref` must be a full valid ref under `refs/remotes/` with a
nonempty valid suffix; refs under `refs/heads/` or `refs/tags/` are rejected. Freeze also
rejects a symbolic tracking target. Reject option/control-character injection, credentials
embedded in URLs, unresolved `insteadOf`/`pushInsteadOf` rewrites and unapproved helper
schemes. The repository's raw
fetch URL must exactly match the approved direct endpoint. Read pushurls separately and
never substitute a pushurl for the fetch endpoint.
This first connected fetch supports approved HTTPS/HTTP/native Git/file URLs and absolute
local paths; SSH is unsupported until a selected owner-approved frozen SSH-settings caller
exists, with no ambient SSH configuration fallback.

The raw arguments are Core [`GitFetchDefinitionArgs`](../../crates/eliot-core/src/api/git.rs);
all supplied values are literal and do not accept event or subject templates. Optional
`timeout` uses the timer interval grammar, must be positive with whole-millisecond precision and fit a
checked platform `Instant` deadline (unrepresentable values are `invalid`, never panic),
and defaults to 10 minutes when omitted. This registered-project timer example uses the
`app` owner configuration in [configuration](configuration.md#project-registration-and-rule-authority).

```toml
[[rule]]
id = "refresh-origin-main"
on = { every = "1h" }
do = [{ action = "git.fetch", repository = "app", remote = "origin", source_ref = "refs/heads/main", tracking_ref = "refs/remotes/origin/main" }]
```

Before Store admission, Router resolves the registered canonical checkout/common directory,
the saved registration and remote binding, direct endpoint, and the current target tracking
OID. A read-only `git ls-remote --refs` observation freezes the exact advertised source OID.
The resulting Core [`FrozenGitFetch`](../../crates/eliot-core/src/api/git.rs) is persisted
in the ordinary command args, binding the selected registration and transport snapshot,
advertised source, expected target state and timeout before admission; no execution table
or API method is added. When
`expected_old_oid` is `None`, the target ref must be absent and the update is create-only
compare-and-set.

### Isolated transport view

Use one private bare transport view for a command, with frozen endpoints and approved
credential settings. Disable system/global/XDG config, repository hooks, aliases,
rewrites, filters, fsmonitor, external diff and textconv in that view. Share only the
object database through standard Git object-directory/alternate mechanisms. Revalidate
its saved config before network dispatch/readback. No Git workflow service or global
artifact store is needed.

The selected transport config must match the frozen endpoint/helper values and the fixed
safe-config builder. Revalidate repository identity and that config before dispatch and
readback. Use explicit Git argv, bounded stdout/stderr and the existing
[`WorkspaceGit::repository_identity`](../../crates/eliot-daemon/src/workspace_git.rs),
[`git_path_argument`](../../crates/eliot-daemon/src/git_monitor.rs) and
[`OwnedChild::spawn`](../../crates/eliot-daemon/src/platform/custody.rs) helpers. Git and
the script runner share bounded stream capture and platform exit and process-family
observation. Each caller classifies the resulting facts for its own command contract.
The optional `manager` credential helper is an explicit canonical file receipt, runs headless,
and reuses only the existing noninteractive manager login. Its receipt is never persisted
as a secret or sent on stdin/logs; omission disables helpers and there is no authentication
fallback or global/auth configuration change.

### Frozen fetch state and ref update

Core [`FrozenGitFetch`](../../crates/eliot-core/src/api/git.rs) owns the frozen intent; this
spec does not copy its field catalog. Fetch into a private ref, verify the received OID is
the frozen advertised OID, then CAS-update the real tracking ref with hooks disabled and
`git update-ref --no-deref`. `expected_old_oid = None` means create only if the tracking
ref is absent. Freeze rejects a symbolic tracking target, and `--no-deref` prevents a
later symbolic ref from redirecting the CAS. A moved remote or failed CAS leaves the real
tracking ref unchanged; `HEAD`, local branches and the worktree are unchanged.

### Failed transfer and unknown readback

A definite failed transfer is distinct from an uncertain effect. After the interruption
and custody checks, `exit_code = Some(nonzero)` is handled before the private fetched ref
is required: when exact tracking-ref readback still equals the frozen old state, the
command settles `failed` (`git_fetch_source_moved_or_failed`). A missing private ref is
expected when the source ref disappears or the transfer fails; the fetch writes only the
private ref, so its absence does not imply that the later tracking-ref CAS ran. Partial
object downloads do not imply rollback and do not make a known failed transfer `unknown`.
A missing exit status is not a definite nonzero exit: it still requires the
private-ref/OID validation, and an unreadable private ref stays `unknown`. Private-view
cleanup follows durable settlement through the existing Router/Store path.

After proving the process stopped, read back the tracking ref through the same frozen
configuration and canonical common directory. Unknown settlement is read-only: it never
fetches again, performs another CAS, or retries the effect. Only readback confirming the
frozen advertised OID may produce Core [`GitFetchOutcome`](../../crates/eliot-core/src/api/git.rs);
ordinary command state and error remain authoritative for failed/unknown results. Readback
proves desired state, not unique authorship of an indistinguishable concurrent change; no
proof means unknown. The common-directory fence applies symmetrically to native controller
Git mutations: `git.fetch` and native worktree add/remove share one fence across all
worktrees of that repository, indexed by `$.common_dir`. Fetch uses its ordinary durable
command dispatch state; worktree add/remove use a minimal durable native-Git-dispatch marker
in existing Core [`WorkspaceCreationOutcome`/`WorkspaceRemovalOutcome`](../../crates/eliot-core/src/lib.rs),
settled by the existing [Store workspace path](../../crates/eliot-store/src/lib.rs) and run
by [`WorkspaceManager`](../../crates/eliot-daemon/src/workspaces.rs). Unknown from retained-
Ready Resume identity readback or pre-mutator source drain/inspection is read-only and does
not mark a possible Git write. New worktree intents and pre-native outcomes persist an
explicit no-dispatch fact; the actual add/remove boundary durably marks may-have-begun before
spawn, and settlement preserves it. An absent marker on a legacy Unknown creation/removal is
ambiguous and remains fenced unless existing `reuse`/`resume_previous` or exact read-only
facts prove no write. A persisted marker after its native phase is complete does not keep a
fence active; Store uses the current workspace phase/stage. See the Core workspace outcomes
and [workspace preparation](../../crates/eliot-core/src/lib.rs), Store settlement, and
[`WorkspaceManager`](../../crates/eliot-daemon/src/workspaces.rs). Git invoked inside
harnesses or explicit Run/setup scripts is not intercepted by this fence. A marked possible
write that remains unknown blocks later native controller Git mutations in both directions
for that common directory; unrelated repositories continue. Store owns the transaction
fence; Git I/O stays outside Store locks.

## Frozen script inputs

A `run` action (global or project) is an ordinary targetless `SubmitCommand` in existing
`commands`, with `verb="run"` and no Agent target or generation/turn/request binding. It
uses the existing Router for admission and dispatch; it adds no executor, run table or
workflow. Its raw input and frozen command args use Core `RunDefinitionArgs` and
`FrozenScriptRun`, respectively, defined in [the Core script DTO module](../../crates/eliot-core/src/api/scripts.rs).
Those DTOs own their field catalogs; this spec defines their run semantics.

For project event rules, `RunDefinitionArgs.cmd` is a literal argv vector: element 0 is
the exact owner-approved key in `interpreters`; element 1 is a literal path relative
to the registered checkout and must select an entry below `.eliot/scripts/`. Later elements
are literal script arguments. The entry must resolve to a canonical regular file under that directory, with
no path escape, symlink/reparse point, device or alternate stream. Before spawn, authorize
the project `run` action and resolve element 0 to its approved interpreter. The executable
path and fixed argv prefix come only from owner configuration. Event data cannot change
argv or become a shell command string. Eliot invokes the executable directly with the
configured prefix, the script-entry argument from the frozen canonical receipt via the
[setup::file_argument helper](../../crates/eliot-daemon/src/setup.rs), and the remaining
literal arguments. On Windows only, the helper may normalize argv spelling after
link/reparse checks and a canonical round-trip prove it resolves to the same file; the
frozen canonical entry receipt and digest remain unchanged. Event-derived values are
available on stdin only. See [Project registration and rule authority](configuration.md#project-registration-and-rule-authority).

For global event rules, `cmd[0]` is an exact key in owner-private
`[automation.run].interpreters` ([owner approval](configuration.md#global-script-run-approval)). `cmd[1]` is a
literal relative entry below the fixed private `<data_dir>/scripts/` root; later elements are
literal script arguments. The entry must resolve to a canonical regular file below that
root with no path escape, symlink/reparse point, device or alternate stream. Any eligible
canonical regular entry under the root may be selected with an approved global Run and
interpreter; rules have no per-entry or per-rule file allowlist. Event data cannot alter
argv or become a shell command string.

Event Run uses the triggering Agent's captured worktree as its working directory when
present. A project Run verifies that this worktree belongs to the registered repository.
Without an event worktree, the working directory defaults to the registered checkout for
project Run and the private `<data_dir>/scripts/` root for global Run. A relative `cwd`
resolves inside the selected root after canonicalization and link/reparse checks.
Global Owner rules can select an explicit absolute `cwd` that resolves to an existing
safe canonical directory. Script entry resolution always uses the approved script root.
On Windows, Run passes the ordinary display path as the working directory after checking
that it resolves to the same admitted canonical directory.

`timeout` uses the elapsed-duration grammar and positive-millisecond validation already
used for timer intervals. It must represent a positive whole number of milliseconds and
allow a checked runtime deadline; when omitted it defaults to `10m`. This contract adds
no fixed run-specific maximum. `env`, when present, is a bounded map of literal nonsecret strings. Project Run names
must be in the registered project's `run_env`; global Run names must be in owner
`[automation.run].run_env`. A missing or empty scope-specific allowlist permits no
action-supplied environment keys. No template substitution is allowed in `cmd`, `cwd`,
`timeout` or `env`. Names also follow the credential, route, identity and reserved-variable
exclusions in [Environment and secrets](configuration.md#environment-and-secrets).

### Timer Run invocation context

Timer Run applies to global and registered-project interval, cron and once rules, and to
manual `timer.run` invocations of any existing timer. Manual invocation is not a
`TimerSchedule` variant; the existing schedule model remains authoritative, including
`Once` with its required `at: i64`. Timer Run uses the same scope-specific interpreter,
entry, cwd, environment, process-custody, output-validation and no-replay rules above.

Core represents Run context as either the existing Event context or a typed Timer context.
Keep the current Event-mode JSON shape and frozen Run-args digests unchanged. Timer context
has no synthetic Event, subject or clock timestamp. It carries the persisted
`schedule_revision`, existing `TimerSchedule`, persisted anchor and an invocation:
`Scheduled { scheduled_at_ms }` uses the actual selected slot; `Manual { parent_command_id }` uses the
real external ID of its `timer.run` parent. The enclosing rule ID and definition revision are
distinct from `schedule_revision`. Core script and timer DTOs own these shapes; see
[Core script DTOs](../../crates/eliot-core/src/api/scripts.rs) and
[Core timer DTOs](../../crates/eliot-core/src/api/timers.rs).

For scheduled firings, the existing `rule` parent args bind the rule, schedule revision and
selected slot. For manual firings, the parent is the existing `timer.run` command, whose ID is
the supplied external ULID; its request args and payload digest stay unchanged. Store
validates each Timer context against the authoritative timer row, rule/revision and actual
slot or manual parent, then stores the authoritative snapshot beside the children in the
existing timer-parent outcome. At dispatch and output admission, verify the frozen Timer
context against that stored parent snapshot. Derive principal and scope from the stored
parent/project binding, never from Timer context. Store keeps pure context, authority and
cursor validation inside its existing transactions/effect boundaries; script execution
and filesystem/vendor I/O remain outside Store locks.

Timer stdin uses the typed Timer/rule context and minimal command ID/verb projection; it
contains no Event or subject. The Run command itself keeps its own assigned ID; a manual
Timer context refers to the separate external `timer.run` parent ID. Timer Run uses the
saved Owner scope for global timers and project scope for project timers after its
command-scoped token is revoked. Existing `timer.run` replay returns the retained parent before
current gates; an Unknown Run is never respawned.
 `cmd` and `env` reuse existing process/config validation and bounds; do not add a
script-specific numeric limit registry. Implementers should use the shared Core constants
`MAX_FRAME_BYTES`, `MAX_TEXT_BYTES`, `MAX_EVENT_BYTES` and `MAX_COMMAND_ID_BYTES` from
[Core limits](../../crates/eliot-core/src/limits.rs), and the existing config validators
and constants `MAX_CMD_LEN`, `MAX_ENV_NAME_LEN` and `MAX_PASS_ENV_ENTRIES` from
[daemon config](../../crates/eliot-daemon/src/config.rs), as applicable. The setup-only
`MAX_TIMEOUT_MS` does not set a Run timeout maximum. Timer duration parsing is in
[the existing schedule module](../../crates/eliot-daemon/src/automation/schedule.rs).

The ordinary command args store Core `FrozenScriptRun`, which carries the resolved
interpreter snapshot, entry receipt and frozen event/rule context. Entry and executable
receipts reuse Core `FrozenSetupFile`; see [the Core model](../../crates/eliot-core/src/lib.rs).
Before spawn, dispatch revalidates the selected owner grant and both file receipts. Project
Run rechecks its current registration. Global Run rechecks the current owner
`[automation.run]` grant for the selected interpreter reference, program, argv prefix and every
action-supplied environment name. Any changed selected grant, executable or entry fails
closed rather than replacing frozen inputs. This freezes explicit references, not an
interpreter's imported dependency graph.

The controller serializes bounded JSON before spawn and rejects input larger than 1 MiB.
Core `ScriptInputContext` carries the existing Event, event-time subject and rule snapshot for
Event Run. That Event-mode JSON shape and the frozen Run-args digest stay unchanged. Timer
Run uses the typed Timer/rule context described above and has no Event or subject. In
either mode, `ScriptCommandContext` is the minimal Run command ID/verb projection assembled
after Store assigns the ID; it never serializes the full Core `Command` or its args.
The input excludes recursive stdin/context payload, environment, principal/scope and
bearer values, including the Run token.

The ephemeral Run token permits only `command.get` for its own Run ID; the RPC returns the
standard Core `Command` DTO with normal secret-free semantic args. The token is absent from
persisted command args and stdin and is revoked on process exit/cleanup or restart.

Its stdout is UTF-8 NDJSON, at most 1 MiB including line endings: each nonempty
line is one JSON object, LF or CRLF terminated; a final complete object may end at EOF.
Empty lines, malformed JSON, invalid UTF-8, truncated capture or excess output invalidate
the entire stream. Each line must deserialize as the strict Core `ScriptActionRecord`
DTO; that type owns the closed flat record field catalog and converts to an ordinary
`SubmitCommand`. Event-rule STEER, resume and request-reply actions do not extend the script
stdout action set. A `resume` stdout record is invalid under the closed Core DTO; it is never
silently dropped.
The effective send-text limit is Core `MAX_EVENT_BYTES` (64 KiB) from
[Core limits](../../crates/eliot-core/src/limits.rs). The record is a closed object,
and its typed fields must be present where required. Targets and generation/turn bindings are
literal and must pass ordinary command validation. Records cannot supply command `id`, `principal`, `parent_command`, `ordinal`,
`executable`, `cmd`, `cwd`, `timeout`, `env` or token fields.

An `emit` record uses `topic` for the suffix of an `x.user.` event, `data` for the
payload and an optional string `key`. For example:

```json
{"action":"emit","topic":"ci.red","data":{"branch":"main","head":"abc"},"key":"main@abc"}
```

Rules see event kind `x.user.ci.red`, the payload under `data.data`, and, when
provided, the key under `data.key`. The key is nonblank and at most 128 UTF-8
bytes. The encoded event data must fit within the normal event budget. Project
scripts need both the `run` and `emit` action grants. A timer can schedule a polling
script that emits these facts, and other rules can match them just like other events.

After successful exit, validate each actually emitted record separately against its saved
scope and the admission rate policy frozen in the committed rule parent: project Run uses
the project action allowlist and Router generation/turn fences;
global Run uses ordinary Owner Router checks. For parents with frozen policy this
validation must not depend on the definition revision remaining retained; rows
committed before the parent policy freeze still resolve their limit through the
existing retained-definition lookup. All records must pass before atomic admission;
the rule loader does not statically analyze possible script output. Admitted children use the
saved rule principal—Owner for global Run, project principal for project Run—even after the
Run token is revoked.

The Core [`ScriptRunApplied` outcome](../../crates/eliot-core/src/api/scripts.rs) carries
the current child ID list and a per-run [`ScriptProcessResult`](../../crates/eliot-core/src/api/scripts.rs).
Its direct-exit state distinguishes an unobserved exit from an observed signal exit with
no numeric code. Its custody value is platform-specific: Windows reports `exact` only
after the owned Job is empty; Linux may report `degraded` when the direct exit is known
zero and the owned process group is observed empty. Degraded Linux quiescence does not
prove every descendant exited: a descendant may escape the process group with `setsid`.
Do not claim those descendants were killed or classify that limit alone as `unknown`.
See [existing process custody](../../crates/eliot-daemon/src/platform/custody.rs).

Before child admission, require direct exit code zero, complete valid stdout NDJSON and
quiescence proven by the platform's custody guarantee. Exact and degraded quiescence
both permit an applied result when the direct exit and stdout are proven; unknown custody
does not. Then admit all validated records atomically as ordered command children; the
applied outcome retains their IDs, not recursive Command objects. Empty stdout admits an
empty child set.

The same `ScriptProcessResult` carries process-backed failure diagnostics. Its optional
Core [`StderrSnapshot`](../../crates/eliot-core/src/diagnostics.rs) retains a bounded prefix
of redacted stderr while the daemon drains the pipe. A stderr read or truncation condition
does not change an otherwise known direct exit, stdout result and custody result.

A known unsuccessful direct exit, including timeout/cancellation with a confirmed
unsuccessful exit and quiescence, or a conclusive output-limit violation or fully observed
invalid stream with confirmed quiescence is `failed` and may follow partial script
effects. A truncated/lost required stdout stream, unobserved exit, unproven platform
quiescence or indeterminate final child-set commit is `unknown`. A known child-set
rejection/rollback is `failed`. Failed and unknown runs are never replayed; retrying the
same command id never starts the script again.

The contract is interpreter-agnostic; this Windows example uses the owner's PowerShell
interpreter approval, a registered script entry and one stdout record:

```text
# <data_dir>/config.toml
[projects.app]
path = "C:/src/app"
profiles = ["codex-luna"]
actions = ["run", "send"]
run_env = ["CI"]

[projects.app.interpreters.pwsh]
program = "C:/Program Files/PowerShell/7/pwsh.exe"
argv_prefix = ["-NoProfile", "-NonInteractive", "-File"]

# <checkout>/.eliot/rules/check.toml
[[rule]]
id = "check-completed-turn"
on = { event = "turn.completed" }
do = [{ action = "run", cmd = ["pwsh", ".eliot/scripts/check.ps1", "-Changed"], cwd = ".", timeout = "10m", env = { CI = "true" } }]

# stdout from check.ps1 (one NDJSON record)
{"action":"send","target":"a1","expected_generation":7,"text":"check completed"}
```

The script runs with the selected worktree as its working directory for this
event. Its JSON stdin provides the ordinary display spelling of the directory
in `subject.workspace`. A successful script can report a failed project check as a
SEND record. A nonzero script exit records a failed Run and discards stdout actions.
Goal checks and Run scripts share the [platform environment baseline](configuration.md#environment-and-secrets),
including PATH for tools such as `git` and `python`.

## Approvals and hooks

Async approval callbacks use exact Agent generation, turn and request. The system context
hook is separate: it returns only FIFO context already committed for the exact generation
and captured turn before its deadline. It does not approve or deny a tool. On timeout,
cancellation or Store failure, return no context; discard late context and never enqueue
it for a later callback or turn. Its first native consumer is Claude Code 2.1.278
`PreToolUse.additionalContext`; the source schema is confirmed and runtime application is
still pending qualification.

### Project command guards

The registered project's static command_guards table is frozen into the admitted launch
after registration resolution. Only the daemon evaluates it. A plugin may attach a
transient command string to the exact native request.opened; the daemon strips that
context before persistence, adds the matching refusal text to approval details, and
returns a refusal bound to the source Agent generation, request id and turn id in the
event acknowledgement. That acknowledgement follows the committed request event.
Store admission rejects `approve` for a guarded request. A refreshed native offer
retains the refusal for the same request. Each native denial is attempted once.

Claude `can_use_tool` for Bash or PowerShell and OpenCode 2.2.7
`permission.asked` carry the refusal text
in their native reply. OpenCode's native reject closes every pending permission
for the session, so the adapter reads back the pending list and auto-rejects only when
the guarded ask is the sole pending permission. If readback fails or a sibling permission
exists, the guarded request remains pending with its refusal and cannot be approved.
The native API has no atomic single-request reject; this does not claim exact behavior
for a sibling permission created after readback but before the session-wide reject.

Codex, Muse and Antigravity attach command text when the permission request supplies it.
The daemon sends a generation- and turn-bound `deny` through the existing
native reply path and delivers the refusal text through the turn's context delivery.
An ambiguous Muse refusal offer stays pending with the recorded guard text.
Codex 0.167.1 provides the standalone `execpolicy check --rules` evaluator. Its
app-server has no verified per-session rule attachment for `approval_policy = "never"`.
The existing prohibition on `on.hook` and `hook.decide` applies.

## Goal loop

New managed work runs through the [Task controller](../swarm/implementation/task-controller.md).
Swarm retains historical Agent Goal definitions, counters, round outcomes and
custody markers. The original ID and payload read back an accepted Goal
operation. Fresh Agent Goal mutations return `unsupported`.

Startup checks the settled Store for legacy launch intents, Goal-owned work
and unsettled custody before enabling dispatch. The Owner can see the same
counts with `swarm goal retirement-status`. Use a release with the legacy
driver to settle remaining work and keep the original operation IDs.

### Goal audit and continuation

Task analysis and the Task handoff govern new managed work. Retained Agent
audit and continuation evidence stays readable through the original records.

### Default Goal objective

An ordinary Agent may display its first linked input as its objective. It
carries no check or automatic rounds.

## Durable tables

The [Store migrations](../../crates/eliot-store/src/schema.rs) own the
`rule_state`, `timers`, `goals` and `goal_markers` schemas. They persist
revision-bound rule traversal and scheduling, and retain historical Agent Goal round records.

Historical `goal_markers` record the exact generation, revision, round key,
and retained checker custody. A closed `unknown` marker supports historical
readback of an accepted round that ended without a result. Surviving Goal
definitions and receipts retain the original counters, cadence and
continuation identities under their normal retention policy.

Action state lives in commands. Rate accounting counts already admitted
ordinary action child command rows once. Store-only admission parents are
excluded.

## Guardrails

Only Store-verified causes control depth. Default per-rule limit is 10/minute,
and the global limit is 120 actions/minute. Configured windows must fit retained
accounting history.

Self-triggering SEND and Run default off. Store suppresses a SEND or Run only when
Store-verified cause and origin command/parent rows prove the same principal and rule;
it checks Run before invoking the script. `EventCause.rule` alone is not authority.
`allow_self=true` permits intentional SEND or Run feedback, still subject to the existing
cause-depth and rate limits.

For a matching event, `rule.skipped` records `self_cause` or `cause_depth` with its
trigger sequence. A guardrail skip on an existing `rule.*` event emits no new marker,
so skip events cannot reproduce themselves. Use a bounded Goal to repeat a project
check after turns until it passes.
Draining or paused automation admits no new firings. Every action uses normal router
checks. These are execution limits, not a task approval process.

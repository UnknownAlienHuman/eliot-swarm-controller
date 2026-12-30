# Coordination

## Registered artifacts and cleanup (K69)

Use `ELIOT_ARTIFACT_ROOT` for temporary output. A requested TTL protects
that generation's directory until expiry. Swarm checks for a finished writer
and removes old directories without traversing links. An open file that
prevents deletion leaves the directory for the next pass.

`cleanup.plan` reads current workspaces, temporary directories, build caches
and missing project registrations. Its `plan_id` carries the scope and cutoff,
not a saved list. `cleanup.apply` refreshes the selection and returns per-item
outcomes directly. Only the Owner can clean across projects. Removing a
registration uses the settings writer and does not remove a checkout.

Git removes a worktree without force. Uncommitted changes leave the directory
in place for the Owner to keep or discard. Unmerged branches stay. Archive
hides chats; explicit Delete removes their records and private directories.
Muse retains sessions through ACP load/resume.

## Authority

Principals are owner, current `agent:<id>#<generation>`, and scoped automation. An Agent's frozen profile `control` (self/tree/project,
default self) governs its commands and reads: self reaches only itself, tree reaches
its own subtree, and project reaches its frozen project authorization scope. The
scope is the original launch label or the scope inherited from the parent. Recording
a repository registration ID for display leaves that scope intact. The owner is unrestricted. A
current Agent may queue addressed mail to any existing Agent regardless of project
label or worktree; mail is communication only and does not grant command control.
Project rules access project coordination; vars, claims and control remain as defined
below. Only owner/global automation writes
global vars. Agent-launched children stay within parental Eliot scope; a frozen
Owner-written `child_profiles` entry explicitly grants a different harness's own
native policy, as defined under [Claims and hierarchy](#claims-and-hierarchy). Only the Owner
may grant a different manager control through [reparent](#change-the-manager-implemented);
[Handoff](#task-handoff-to-an-existing-agent-implemented) between two workers of the same
manager needs only that manager's own controlled scope. A native child without isolated
environment has no independent Eliot principal; calls from its parent environment are
attributed to that parent and this limitation is shown.

Pending request replies (`approve`, `deny`, `answer`) for a generation whose
frozen launch snapshot has `access=ask` require the Owner. The Agent itself,
its manager (including tree/project control), and non-Owner automation cannot
reply, through CLI or MCP. Admission and dispatch enforce `not_allowed` before
any native reply. For `auto`, `full`, and omitted access, existing frozen
control scope governs self and manager answers; this rule grants no new rights.

Queue mail is communication, not control. Full-text `send|steer|inject` presentation
requires ordinary command rights. No message content is executed as a router instruction.

## Project manager assignment

A registered project can have one current assignment. Its manager is a typed
local Agent ID and generation or a configured remote manager instance and grant
revision. Store retains the current identity, monotonically increasing epoch,
state and revision. Workspaces have independent preparation receipts and current
[workspace bindings](monitoring.md#workspace-preparation). A remote grant is
bound to a verified Access audience and subject, one registered project, and
its configured grant revision. The Owner or that grant may claim a vacant
assignment at an explicit revision. A grant self-claim also needs the project's
claim action. Competing native writers require an Owner transfer.

A remote manager has no native generation or capacity reservation. It can
read its team and send, interrupt, or stop one exact controlled generation
when the project approves that action. Store rechecks the grant and current
team during admission and dispatch. Its own command receipts remain readable
under the same verified grant. Owner or project automation launches workers.
If a native team was transferred to a remote manager, its actual native root
and workspace remain the team anchor. A remote claim on a vacant project has
no anchor and covers that project's controlled Agents.

Claim and manager launch contend on the same Store transaction. The first wins
and the competing caller receives the current record with a typed reason.
Release advances the epoch and retains the vacant record. Resume advances the
manager generation and epoch atomically with dispatch. The Owner can replace a
manager through [project transfer](#project-transfer). Release revokes Swarm authority and
leaves existing execution to its native lifecycle. Dispatched or unresolved
native startup blocks release. Ordinary startup of a separate root is refused while the
assignment is occupied. Restart reads the existing record. A heartbeat timeout,
lost process or uncertain startup never frees an assignment. Owner retains explicit
administrative and recovery authority. A scoped self-claim requires a live eligible
root Agent in its own registered project and an Owner grant.

Managed control requires both ordinary scope authorization and the current
assignment. Admission freezes the project, generation and epoch used for
control. Dispatch checks the same binding before work starts, including queued
launches. Already dispatched and unknown effects keep their original bindings
and outcomes. Mail and authorized history reads retain their existing scope.
Project mutations, including vars, claims, workspace setup and cleanup, must
respect current authority. Automation uses the same command fence. Legacy rows
with no assignment history retain ordinary control. Adoption must account for
existing writers before claiming exclusive workspace custody. An Owner
selects one exact generation with `project assignment claim --revision`.
Only a root already authorized for the execution project can acquire its
assignment. Claim binds a ready retained managed worktree in the same
transaction. A competing root whose team retains live control or custody blocks claim or
fresh manager launch. Assignment is Swarm control authority. Filesystem isolation depends on the native sandbox.

A manager launch in managed multi-project mode reserves the assignment,
the workspace and capacity in one Store transaction before any external
effect. The daemon resolves the registered repository, verifies its identity,
freezes the base OID from the local HEAD without fetching, and prepares a
fresh opaque worktree on a unique branch through the existing [preparation
and setup chain](monitoring.md#workspace-preparation). Native dispatch starts
only once that worktree is ready. A retry under the same operation ID returns
the retained result; after a restart the daemon reads back the existing
preparation instead of preparing a second worktree or re-running an unknown
setup. A confirmed preparation failure or cancellation settles the launch and
clears the assignment, binding and unstarted capacity together. Uncertain
preparation retains a blocked assignment with the workspace and start command ID.
The Owner can explicitly release that epoch. Release preserves the unknown
command, workspace receipt and capacity, and fences subsequent startup.

Workers launched by that manager inherit its project assignment and workspace
automatically through the existing parent link. They run in the manager's ready
worktree under the current assignment fence and can reuse a frozen profile with
setup entries. Workspace setup runs only during preparation of a new worktree.

`project.overview` reads fleet totals and paged project detail from one
committed Store snapshot, identified by its event watermark. The Owner can
page through all detail. A live assigned manager can page through its current
team within its frozen Agent read scope. Other teams, including their native
children, appear as aggregates. A released manager or worker receives
aggregates. Authorized detail includes assignment state, revision and workspace
binding, including adopted workspaces.

The overview reports observed Git dirt for the team's distinct retained
execution workspaces. A complete observation with pending paths makes a
project dirty. Clean requires a complete clean observation for every included
workspace. Unobserved workspaces, incomplete observations and failed or stale
Git sources contribute to the unknown count. The oldest retained observation
time among known workspaces lets the caller assess age. This read never runs
Git, and a project with no observed execution workspace reads as unknown.
For a shared workspace the latest retained observation determines coverage.

The same read includes token expenditure for the authorized current project
team. It uses the `usage.summary` Agent selector bound and exact retained
Agent-generation pairs. It reports included Agent and generation counts,
selector truncation, history completeness and the event retention watermark
`pruned_through`. Turn scopes, counter normalization and missing or excluded
turn counts match `usage.summary`. Usage coverage is independent of the rows
on the page. Session snapshots and per-turn diagnostics are available through
`usage.summary`. Teams visible only as aggregates omit Git and token usage detail.

Historical assignment usage uses the project, epoch, and manager generation
recorded when a SEND is dispatched to an assigned Agent or worker. The exact
turn inherits that attribution in its creation transaction. A transfer changes
subsequent dispatches. Existing turns keep their recorded attribution. Legacy
turns, native starts without a verified SEND, and dispatches outside an
assignment appear in the separate unattributed read. Input bound to an already
running native turn leaves its original attribution in place. Chat Agents are
never SEND targets, so their turns are never attributed and intentionally
count as unattributed when their execution project matches; only
`observe_only` Agents are excluded from that read. The Owner reads
these pages with `project.assignment.usage`. The two page types can be shown
independently in the desktop. Their counters use native turn scopes, with
session cumulative usage available separately through `usage.summary`.

Live harnesses, dispatched starts, active turns, waiting work and retained
unknown reservations use their respective committed generation, command, turn
and reservation evidence. The fleet separately counts distinct observed native
children, including any without a project. Observation coverage describes what
the daemon can observe. The page continuation describes which authorized rows
remain. See [command admission](api.md#command-admission) for Account waits.

The current workspace binding to the assignment is recorded separately from
the historical creator receipt, so a later transfer can move the binding without
rewriting history. Cleanup planning, cleanup apply and worktree removal keep
bound worktrees and worktrees with nonterminal borrowers, including after release.
Explicit adoption verifies the canonical checkout and common directory, rejects
overlap with retained bindings, managed worktrees and live Agent workspaces, and
freezes the approved profile for native startup. It keeps the existing checkout
environment and creates no setup effects or worktree cleanup artifact.

## Conversation association

A conversation association links an existing Agent or chat to a project or
display group. It leaves native session, execution workspace, permissions and
historical command attribution intact: association is placement, never
authority. The headless association API stores the overlay and its link
revision beside the existing Agent or chat identity (schema v64 and v65; v66
adds the switch's `continued_from` pointer). Content grouping also keeps the
exact source turn reference as optional overlay metadata.

- `chat.organization` returns the grouped projection: teams by project
  assignment, manager, repository or worktree, and ancestry, with
  event-watermark readback. Clients never repeat Git discovery or grouping.
  Chats group by their overlay link alone; a legacy chat that still carries
  an execution project reads in the no-project bucket until attached.
  A non-chat Agent groups by a retained execution registration, or by a
  unique match on its retained checkout or managed-worktree common directory.
  Absent local evidence, its retained parent and root can supply the link.
  Ambiguous evidence leaves the row in the no-project bucket.
- `chat.attach` moves chats under a retained project; `chat.detach` returns
  them to the no-project bucket. Both preserve tags and `content_source`.
  `chat.tag` replaces tag groups and clears `content_source`. Every write
  advances each written link's revision; a write carrying the revision it
  read is refused whole when another write moved it since. Each mutation
  returns the committed per-Agent links; each fresh write appends one
  `organization.changed` event in the same transaction, naming each written
  Agent's resulting group, tags and revision, so the projection's event
  watermark advances and clients refresh loaded rows by id.
- Owner-only `chat.group` applies 1-16 explicit rules to one Agent, using only
  the exact retained turn named by `{agent, generation, turn_id}`. The turn
  must be completed and have nonblank retained `final_text` within the
  existing 64 KiB event-byte limit. Each nonblank literal is 1-256 UTF-8
  bytes and is matched as a case-sensitive substring, in rule order; rule
  tags are unique, trimmed, nonempty tags under the existing 64-byte tag
  limit. When any rule matches, the link's tags are replaced with the matching
  tags in input order, its placement stays unchanged, its revision advances,
  and its `content_source` records that exact turn. `no_match` leaves tags,
  revision and source unchanged. The
  required `expected_revision` is compared with the current link revision
  (zero before its first write); a stale value returns `conflict` without a
  change. Existing tags without a content source require the Owner to
  explicitly authorize replacement, including after a manual correction.
  Exact request-ID replay returns its original committed result.
  The grouping operation persists no copy of the turn text or rule literals,
  and makes no provider call or authority change.
- The exact `content_source` is present in `chat.organization` members and in
  each mutation's returned link. An Opus UI can expose `Group by content` as
  an explicit Owner action: select a completed retained turn, enter literal
  rules, submit its observed `agent.list.organization_revision`, and render
  the returned tags and source reference. On `no_match` keep the view. On
  `conflict` reread the organization row. On `manual_tags` offer an explicit
  replacement action using the observed revision.
- The Owner continues a projectless chat through `swarm switch --project` and
  the existing switch/handoff path. A chat's placement, tags, and original
  execution scope stay attached to its original identity.

The membership index is built from the same retained facts as Agent readback.
Store updates it in the transaction that changes an Agent's execution or
ancestry, its placement, the retained workspace, or registration keys. Both
named groups and the unplaced bucket select member IDs and count matching
rows through this index. Agent and worktree IDs, execution scope, dirty
state, and command history remain on their existing records.
The vacant assignment readback identifies competing roots and shows
`needs_assignment` until an explicit claim. Uncertain custody still counts
as a competing writer. Rename and archive reuse their existing paths;
presentation preferences stay in settings. The wire contract is
[Chat organization](api.md#chat-organization).

## Context notes

A [Swarm context note](automation.md#inject-context-at-the-safe-point) for the
next input is passive. The task card can wait while an Agent is idle and is
delivered with the next real input. Pending notes do not count as work in the
sidebar or Owner attention. Background fact-note admission skips archived Agents.
[Archive and Delete](api.md#agent-and-daemon-read-views) withdraw undispatched
Swarm notes atomically.
Resume queues no task card when it continues the same native session: the
session keeps its history, so the Owner's resume text is delivered alone. Only
a resume that dispatch proved a fresh native start repeats the brief.
Compaction, switch and handoff keep their card.

## Mailbox

[Store](../../crates/eliot-store/src/coordination.rs) inserts one delivery per
recipient in a transaction. A full mailbox rejects the fanout. Each row
keeps its sender and recipient, generation, text, thread and optional exact
reply link. Task peers share a Project and use their authorized Attempts.

### Modes and wake

An Agent's next input takes complete unread messages in order, including
mail queued before resume, up to its frame limit. Peer text is quoted data. Delivery marks those
rows read, linking them to the input for Desktop. A refused send releases them.
With `wake_on_mail`, an idle Agent can take a send now. A busy Agent
queues it behind current work unless an input is already waiting.
A running Task can receive a live steer. `--no-wake` skips both offers.
There is no cooldown, retry worker or separate presentation receipt.

### Read and acknowledgement

`mail.inbox` and `mail.read` do not change rows. An explicit `mail.ack`
marks just the named deliveries read. A named Task thread includes both
directions, including read messages. Owner waits are projected from state;
they are not deliveries. See [API](api.md#mail-and-variables).

## Shared variables

Scopes encode as `global` or `project:<name>`; tree scopes need hierarchy
membership and return `unsupported`. JSON values are at most 16 KiB encoded,
known secrets rejected. Each write increments version; `expect_version` is CAS,
not last-writer guess: an omitted expectation writes unconditionally, while a
supplied one must equal the current version, where an absent row reads as 0.
`set_by` records the current principal. Changes emit `var.changed`: one
bodyless fact naming scope, key, version and `set_by`. It names no Agent, and an
Agent's event filter admits it for the scopes that Agent can read. `var.get`
takes an optional `after_version` baseline; `wait_ms` (clamped to 30,000)
requires it. The read returns at once when the version already differs, and
otherwise long-polls for the matching version bump; an absent row reads as
version 0.
`var.list` reads one authorized scope under the same read rules as `var.get`.
It returns key and version metadata, with a cursor after the last key.
A write commits directly in Store.

The [Store migrations](../../crates/eliot-store/src/schema.rs) own the
`vars` schema.

## Who works on this

`who` queries existing L3 projections: current-generation native edits whose paths remain
dirty, Git dirty files in a singly owned worktree, branch differences from frozen base,
advisory claims and optionally bounded recent history. Git history is provenance, not
current ownership. Unattributed dirty bytes in a shared checkout stay unattributed.
A private chat Agent is a current worker with `chat: true` and no project; it never
fails roster validation and never widens scope (an Agent caller still reads only its
own project, the empty chat scope included).

[Monitoring](monitoring.md#git-and-filesystem-monitor) owns `agent_edits`; coordination
does not declare a duplicate table. Git-clean paths remove edit rows. Old generations
are not presented as current workers. Inject Git identity in environment, not repo config.

## Claims and hierarchy

Claims are project-relative globs with note/TTL, owned by Agent generation. Release on
terminal state, generation change, detach, expiry or explicit request. Conflicts produce
one coalesced notice, not a lock or a hidden work reassignment.

`agent.patch_digest` compares changed paths against the target generation's active
claim globs when the digest is read. `outside_claims` lists paths matched by none of
those globs. A complete claim read with no active claims returns
`outside_claims_declared=false`, an empty list, and
`outside_claims_complete=false`. A missing or incomplete claim read omits the
declaration. This is
advisory; claims do not lock work, and live rows do not reconstruct which glob was
active when an edit occurred. The list is incomplete when Git path coverage, the
claim listing or the bounded path list is incomplete; known outside paths may remain
listed when only Git coverage is partial. For a shared workspace it considers only
generation-attributed edit paths and stays incomplete rather than attributing the
whole workspace diff to one Agent.

On Windows, advisory matching and overlap use case-folded spelling, and path
comparison accepts Windows separators. Task scope uses normalized project-relative
globs. Git reads patch paths with rename detection disabled, so both the removed
and the added path take part in the scope comparison.

```sql
CREATE TABLE claims (
  agent INTEGER NOT NULL, generation INTEGER NOT NULL, glob TEXT NOT NULL,
  note TEXT, expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL,
  PRIMARY KEY(agent,generation,glob)
);
```

An Agent principal or the owner launches a child through the ordinary launch path
with `args.parent`. An Agent with current `control=tree` or `control=project` can
launch its own children. A caller with `control=self` receives `not_allowed`
before profile or workspace preparation for both prompted and promptless launches.
Store admission rechecks the current generation's control before allocation.

The child takes the parent's project authorization scope and tree root at one
deeper depth. A prompted launch's linked first `SEND` uses the launch caller's
authority. The new child is in scope through its subtree link for `tree` and its
inherited project authorization scope for `project`. The parent link is durable.
A launch parent must be a controlled Agent. Under [Authority](#authority), a child
reuses the parent profile's frozen snapshot or names a
profile from the parent's captured `child_profiles` allow-list. An explicit profile
bypasses routing; a `role` selects candidates intersected with that frozen list
(including the inherited parent profile). A later config edit cannot widen the list.
Verbatim reuse includes the parent's frozen launch overrides. Explicit Agent
model or effort selection follows the [launch bounds](configuration.md#launch-model-selection-on-a-saved-route).
An allow-listed cross-harness profile is an explicit Owner grant of that profile's
freshly frozen harness, model, permissions and MCP policy. The child gets its own
credential/selector bindings; parent bindings and native policy names never cross
harnesses. Approved same-harness profiles can set their model and effort under the parent's
native authority and captured credential bindings.
The child reserves its own Account slot. Control is narrowed or equal.
The daemon freezes `profile_snapshot`. A fresh Agent-issued child
launch creates its own Swarm-managed worktree and branch in the same repository.
A supplied workspace must match the parent's source checkout; it is not the child's
destination. The parent must be on a local branch.
The frozen base is the parent's `HEAD` by default. An explicit base requires a
`worktree` argument and must resolve to that branch tip or one of its ancestors. Swarm applies the integration branch
name rules and refuses an existing branch for a new child. The Store verifies the
parent's retained repository identity and reserves the branch at admission.
It creates the branch and checkout under the usual managed-worktree preparation
path, leaves the parent's checkout and index intact, and retains the child's branch
for integration and proof-based cleanup. Children inherit the project policy.
Exact retries keep their retained preparation. Fanout limits (`[daemon.limits]`, checked at launch and re-parent admission)
prevent accidental new work but never hide an Agent row that already exists.
Above-limit children remain visible with no widened identity/control; over-limit
admission reads `fanout_limit` and persists nothing. Terminal Agents (stopped,
failed, lost) count toward neither fanout bound. Tree selectors (`tree:<agent>`,
the Agent plus its descendants in Agent-id order) expand once at admission for
`send` and `stop` only, using the Store-only parent plus ordered concrete children
representation with `<id>/<agent>` child ids; parent applied means expansion, not
children finished, and children settle independently with the same gates as targeted
commands. Any live-member failure rejects the whole expansion, except a tree
`stop` skips observe-only native children and reports them in the parent outcome
`skipped` list with reason `observe_only` instead of failing; their lifecycle
stays with their manager/native harness. `send` skips
terminal members instead of failing on them (an all-terminal send applies with no
children); `stop` still names every controlled member, including terminal ones.
A plain `stop` affects only its target:
parent completion or stop never marks children complete and sends nothing to them.
`stop --tree` is the only stop that names a subtree, as an explicit expansion, not
a cascade. Codex observes native children through the shared registration contract.
Historical Muse child records remain readable. Child control stays a later increment,
as do tree forms for mail recipients (non-Agent ids stay `invalid`) and watch filters
(a tree value matches no events today).

### Integrating Agent branches

A manager with tree or project control can submit `git.integrate` for an Owner-registered
project that allows it and matches the manager's verified repository. The request names a
local base branch and the branches to combine. The daemon runs the project check in a
temporary checkout and retains the result under the command ID. The manager can read it
with `command.get` or wait through the [CLI](api.md#cli).

The manager can explicitly fast-forward its own bound branch after a passing check when
the branch is clear of all worktrees. The integration keeps the manager's working tree
and index intact. See [the automation contract](automation.md#local-branch-integration)
for the Git operation and failure readback.

## Project transfer

The Owner uses `project.transfer` to move a registered project's assignment to an
exact local Agent generation or an exact configured remote grant revision.
Each action has its own mutation ID and expected
assignment revision. Same-ID retry reads the retained result, including a wait
or refusal. Use a fresh mutation ID to check a changed condition.

The same intent fences a remote manager's new effects. In-flight or unknown
remote commands block commit. Transfer to a remote grant with a native source
requires proven exit and closed custody. It retains that native root as the
team anchor and keeps its workers in place. Transfer from an anchored remote
assignment to a local manager uses the native drain, workspace and reparent
path. An unanchored remote assignment can transfer to an eligible idle local
root when competing writers have been settled. Native handoff input requires
a native recipient and a retained native source.

- **Begin** retains an intent, keeps the assignment occupied and fences new A
  controls, queued launches and automated work addressed to A. Owner readback, replies,
  interrupt and stop remain available. Other workers can finish work in their
  existing native sessions. Unsettled commands and approvals are reported.
  Source custody must close when
  A has a workspace. Idle alone supplies no writer-exit evidence.
- **Launch**, if needed, prefers a compatible idle root in A's actual workspace
  on the requested approved profile. A new root uses ordinary launch admission
  and reservations. The staged replacement uses ordinary Account admission. A full
  Account capacity returns a capacity wait after continuation policy and source
  blockers have been checked.
  The Owner may authorize provisioning after stop by supplying saved
  continuation context at Begin, with the project launch action permitted.
  The daemon requires owned-process exit, reader drain and closure of A's
  workspace helpers before admitting that launch. Windows Job custody supplies
  the required guarantee. A platform whose custody result leaves escaped
  descendants possible returns a blocker. The daemon retains the launch command
  for readback and holds unknown custody.
- **Commit** requires the exact idle compatible B. Store advances assignment
  revision and epoch, moves the current workspace binding and worker topology,
  and transfers advisory claims in one transaction. The retired Eliot Goal is
  not transferred; new results leave the compatibility field `goal_revision` empty.
  Only controlled workers move. Native observations keep their recorded
  parentage and roots. The managed workspace and its Git artifacts follow the
  successor's retained start so cleanup can find them after the old manager is
  deleted and the assignment is released. The original preparation identity is
  preserved. If the receipt remains with an earlier owner, deletion is blocked
  while the path is bound or borrowed. Workers stay in the same registered
  project and authorization scope. Their individual worktrees, generations,
  native references and reservations stay in place. A successor team over its
  assignment limit or unsettled commands block the transaction. Project-bound
  launch intents retain the enqueue epoch and principal, including Owner
  intents. Enqueue and admission both check the current team and any explicit
  parent. An open transfer defers admission. A changed epoch or revoked parent
  rejects the receipt as `stale_assignment`. A legacy intent without an epoch
  can dispatch only while the project still has epoch zero. Project-owned rules
  stay project-owned.
  The handoff queues the saved context, then selected source SENDs in order
  under their original principals. Read delivery through the child commands.
- **Cancel** removes the intent and lifts its drain fence once any staged
  replacement has settled without open custody. Owner can stop a staged B
  through ordinary recovery.

The transfer receipt links to the [Handoff](#handoff) command for current
delivery state. Commit blockers roll back assignment and handoff writes
together. Exact replay reads the same admission and schedules any accepted or
queued handoff children while the daemon is open. Dispatch still checks their
retained state and generation.

## Handoff

Handoff uses durable commands, generation fences, parent links, advisory claims
and ordinary input/mail. Historical Goal facts remain readback context. It adds no task engine, queue, lease or ownership
database. The native harness keeps its loop, context and process custody. The
[L7 lifecycle donor](../reference/donors.md) informs commit-before-ack and exact
current-state checks: uncertainty preserves the existing binding, never authorizes
another external effect. Managed-agent thread/orchestration docs likewise keep
thread context, interruption and completion separate.

### Change the manager (implemented)

`swarm.reparent` is an Owner-only, generation-bound Store transaction. It moves
one Agent and its whole subtree, or snapshots all direct children of a source
manager and moves their subtrees together. The source manager itself stays put in
the latter form. Both forms include terminal historical descendants. An empty child
set succeeds with an empty result. A same-parent move is harmless but still validated.

A manager cannot transfer its children to another Agent it controls: that grants
the recipient authority over existing sessions and could bypass frozen launch
confinement. Owner-only admission makes that grant explicit, including cross-harness
or unlisted-profile children. The child's profile, control, credentials, native
identity, workspace, project, generation, turn, commands, Goal and claims do not
change. `child_profiles` constrains Agent launch, not this Owner grant; no snapshot
is widened or replaced, and the new manager cannot use the grant to launch an
otherwise forbidden profile. All moved rows must share the new parent's project
(the authorization scope, `COALESCE(project_scope, project)`).

The destination must be a controlled, nonterminal, non-unknown Agent. Observe-only
sources or descendants reject the whole move: their parent binding belongs to the
native harness. Terminal controlled children may move (including back after a stop).
Active or unknown turns in controlled children do not prevent a link-only edit;
no native input is delivered or replayed. Exact source and destination generations
are checked in the transaction. Reject cycles, including a destination within any
moving subtree. Recompute every affected `root` and `depth` from the destination.
Enforce maximum depth for every moved row, destination live direct-child/tree
fanout, and the selector-target bound on the total moved rows. Terminal members
occupy neither live fanout count; historical rows remain subject to depth and
expansion bounds. Oversize or invalid moves persist nothing.

The new topology immediately controls `agent.list`, direct reads and subsequent
`send`/`stop`/`tree:` admissions. Tree control loses or gains the moved subtree;
self/project scope retains its existing meaning. Already-expanded tree commands
keep their concrete targets; undispatched Agent commands recheck current scope
at dispatch and cannot exercise relinquished tree authority. Dispatched or unknown
effects remain bound to their original command and are never undone or replayed.
Admission also rechecks scope inside the Store transaction to close a Router-read race.
Existing `swarm.wait` captures keep their explicit IDs and recheck current visibility,
so relinquished entries become `not_visible`. Mail remains in each stable Agent's
mailbox, with its original sender/recipient-generation binding. New attention
notifications consult the current parent; already-admitted mail is not rerouted.

Links, per-member `agent.reparented` events and the bounded retained result commit
together before publication/reply. Retry the same mutation ID and identical payload:
the original result is returned before live generation/topology/fanout gates, even
after another move or stop. A different binding rejects `id_conflict`. A lost reply
is an unknown observation until that readback; there is no native effect to replay.

### Task handoff to an existing Agent (implemented)

[Handoff](../../crates/eliot-store/src/handoff.rs) transfers work between two
Agent generations in one project. The destination must be idle. A manager
may transfer only its own inputs between workers it controls. An Owner
transfer includes live claims and controlled children. Existing Agent
handoff does not itself stop the source or change managed Task ownership.

The transaction queues a short SEND with the selected task, goal, recent
messages and Git state, followed by up to 64 selected pending SENDs. It
cancels each undispatched original and records the replacement ID. Ordinary
FIFO delivery applies. Admission does not mean the work has finished.
`command.children` shows delivery; `command.cancel` withdraws a pending
input. `swarm handoff` waits for the brief unless given `--no-wait`.

### Agent switch (implemented)

`swarm.switch` selects a profile, role or harness and model. The Owner or a
manager can replace a worker. Managers stay within their controlled workers,
allowed profiles and worktree. Automatic replacements use the same operation.

[Router](../../crates/eliot-daemon/src/router/switch.rs) resolves the route,
runs ordinary Owner Stop before launching in the same folder and hands off once the
replacement is idle. A different checkout must not strand uncommitted changes.
Continuing a projectless chat under a registered manager requires an approved
profile and a new worktree. It does not transfer private chat history.

[Store](../../crates/eliot-store/src/switch.rs) records the successor only on
successful transfer. If launch fails, the response gives the reason. Resume the
old Agent with `swarm resume A`; its native session was not deleted. If launch
reached idle but transfer failed, use `swarm handoff` on the ready Agent.
[Restart](../../crates/eliot-store/src/store/agents.rs) rejects an undispatched
replacement instead of launching it after an interrupted switch.

## Prompt guidance

Only routed Agents receive commands actually implemented in the current layer. Shared
vars and `who` first, specific addressed mail second; no status broadcasting, politeness
loops or credentials in coordination data. Managers receive launch/send/wait/result/
steer/stop commands. Native children without independent identity are not instructed to
call an unavailable CLI principal.

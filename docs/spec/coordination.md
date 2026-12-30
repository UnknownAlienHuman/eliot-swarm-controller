# Coordination

## Registered artifacts and cleanup (K69)

The shared wire DTOs are in
[`api/cleanup.rs`](../../crates/eliot-core/src/api/cleanup.rs).
`artifact.register {id,path,kind,purpose,expires_at?}` admits an existing directory owned by
the authenticated Agent generation. Optional `expires_at` sets an explicit Unix-millisecond
expiry bounded by `MAX_ARTIFACT_TTL_MS` (30 days); CLI exposes `--ttl DURATION`. It captures the opened filesystem identity,
project and generation-bound ancestor chain. Before native startup Swarm creates
`<first-configured-artifact-root>/<agent>-<generation>/`, or
`<data-dir>/artifacts/<agent>-<generation>/` when none is configured. Creation is
exclusive: an existing unbound directory is refused, never adopted. Its opened
identity is committed as an internal `ownership_root` ledger row,
and the native process receives its path as `ELIOT_ARTIFACT_ROOT`. Agent-created
directories must use absolute local paths strictly below that durable root; location in a
workspace or a shared configured root alone proves no ownership. Legacy rows
outside this binding remain kept. Roots themselves, reparse points,
tracked source, overlapping claims, the daemon data directory and native/user
configuration are refused. Kinds accepted from Agents are `build`, `data_dir`,
`temp`, `other`; worktrees and branches come only from Swarm's retained workspace
preparation. Declared profile scratch directories are recorded only in singly
owned workspaces and when inside the Agent's durable root. The frozen
`CARGO_TARGET_DIR` captured from a profile that passes it through `pass_env`
is recorded when it lies outside the Agent
workspace and inside the Agent's durable root. Private daemon data
directories are recorded only by the Agent that created them through
`artifact.register`; a daemon lock or a live process holding one keeps it.
Existing worktree and native-subject facts are also reconciled
when planning, without scanning arbitrary filesystem roots.

The 4,096 active-artifact limit applies to new Agent registrations. Registered
and uncertain rows count only for the current generation of an Agent that can
register. When that generation ends, its slots become available and the
original rows keep their cleanup and recovery evidence. Bound ownership roots
and settled tombstones consume zero slots. Daemon-owned custody for a launch or
its managed workspace and native session commit even when the registration limit
is reached. Daemon custody inserts have a 512-active-row bound for each
`(Agent, generation)` pair. Exact repeats preserve the original binding. An ID collision
with a different binding fails visibly. Daemon status shows the counts and
the Owner inbox warns at 80 percent.
Bounded maintenance prunes expired previews and settled plans and reclaims
unreferenced tombstones. It preserves uncertain attempts, native-session fences
and the inventory sequence high-water row.

`cleanup.plan {scope?:self_tree|project|all,project?,older_than?,continuation?}` changes
no filesystem objects. It retains a bounded snapshot with per-item size, reason and
`safe`/`keep` verdict. The cutoff is an exclusive Unix-millisecond creation time.
Omitted scope resolves to `all` for the authenticated Owner and `self_tree` for Agents.
Backfill reports an unreadable or missing source in the page's `inventory_issues`
with Agent, generation, path when available, and bounded reason and detail. It
continues inventory for other entries. These diagnostics grant no cleanup authority.
When owned-root discovery reaches 1,024 entries or its time budget, it reports
`owned_root_scan_incomplete` and resumes inside the same root through the
continuation. Resume state lives in memory. After expiry, eviction, a daemon
restart or an identity change invalidates the saved scan, the next page reports
`owned_root_scan_restarted` and scans that root from its first entries. Completed
roots retain their place in the plan. Discovery retains candidates found before
a scan error. Terminal cache release lists an incomplete or failed root in the
plan's inventory issues even when the slice found no candidates. Periodic
inventory scans that root independently across pages.
Manual plans select `registered` rows. Manual Owner plans also show `unknown`
rows as `keep(unknown)`. Settled rows are attempt history read back from retained
plans and are filtered before the page cap. Backfill can return a truncated
page with no items. Continue with its token until the inventory is exhausted.
The Store pages the final candidate order once (ordinary rows, then
worktrees, then branches and native sessions, each oldest insertion first), and a
truncated plan returns an opaque `continuation` token: the last shown artifact, the
consumed project-row offsets, the settings revision those offsets were read at, the
ordered project IDs and verdict bands those offsets were computed against, the
agent-backfill position, and the ledger snapshot the pages are pinned to. Rows
inserted after the snapshot surface on a fresh listing, never inside a page; a moved
settings revision, a reclassified project (a checkout appearing or disappearing moves
it between kept and safe without moving the revision), or an unresolvable
cursor rejects the continued page as stale. Automatic retirement filters the exact Agent,
generation and kind before the same cap.
Agents are restricted to their frozen and current subtree; Owner selects project
or all. An admitted manager job delegates removal of its exact selected
worktree to the guarded removal command. Both the job and derived command retain
the manager principal. Recovery settles the job only from a command with that
same principal and exact derived binding. Planning and execution require a merged tip
when the manager removes a present worktree. Direct `worktree.remove` remains Owner-only.
Terminal means Stopped or Failed with no open native source, pending
command or retained non-exited owned process. Lost remains conservative.
Clean managed worktrees require exact reciprocal Git/common-directory identity.
Tracked changes and untracked or ignored paths outside frozen scratch paths keep the
worktree. Guarded cleanup can remove approved relative scratch files.
Native stores are never deleted as files. A Codex or OpenCode session of a
terminal Swarm-created Agent is `safe` with reason `native_archive_pending`.
Attached or observed sessions and every other harness stay
`keep(no_native_archive)`.
Owner-initiated worktree cleanup and direct `worktree.remove` accept clean
checkouts on unmerged branches. Manager and age-based cleanup require merge proof.
After the existing terminal-owner, borrower, assignment, age, reciprocal Git
identity, cleanliness and filesystem-guard checks pass, Swarm removes only the
checkout and its private worktree administration directory. The local branch
retains its exact tip. A dirty checkout stays kept. #922 owns the snapshot step.

Local managed-branch cleanup requires an explicit cleanup selection or an
applicable cleanup policy.
After confirming the branch's planned tip is still current and no worktree uses
it, one Git ref transaction creates `refs/eliot/archive/<branch>` at that exact
tip and deletes the local branch name. A conflicting archive ref or changed tip
keeps the branch. If Git exits unsuccessfully and both refs match the preflight
readback, cleanup retains the refusal code and bounded Git detail. A ref-name
prefix conflict reports `archive_collision` and names the blocking ref.
An uncertain transaction remains `unknown` until exact branch
and archive readback settles it. Archive refs stay local. An explicitly selected
remote-branch deletion uses its existing remote-state checks. Stand
plan/apply and `stand down` retain their independent root, registry, marker,
owner-binding and #885 two-pass cleanup checks.

Plans anchor the managed workspace identity and branch tip. Apply rechecks the
same identity and exact local tip before mutation. Plan and apply independently
verify path custody. Directories must be under this daemon's canonical artifact,
plugin, implicit chat or managed worktree roots, or have a registration bound to
this Store and data directory. A daemon-created external artifact root also
binds its registered descendants. A copied ledger, a configured external root,
and legacy external rows without that binding are insufficient evidence.
Foreign directories and worktrees stay unselectable with
`artifact_root_foreign` or `worktree_root_foreign`. Branch retirement uses its
bound managed checkout for the same scope check, and native archive requires
the local generation custody binding. Managed checkout cleanup is limited to
`<data-dir>/worktrees`. A Git registration outside that root does not authorize
checkout removal. Only safe items contribute to removable bytes.
Cleanup resolves candidate aliases before comparing containment. The owning
root must be a plain directory at its canonical location. Windows retains the
ancestors opened during custody verification and opens the authorized directory
relative to its held parent without following links. Apply checks its identity
and retains the tree handles through deletion, including for Cargo targets.
Internal recursive cleanup requires a direct child of a pinned parent from
the current daemon's operation or validated stand registration. Updater
images are single files removed through the pinned staging directory. Pruning
checks the digest on the opened image before unlinking it.
A missing local directory for
a retained artifact can surface as `safe(already_absent)`. Apply confirms
absence twice across the 15-second grace interval before settling
`removed(already_absent)` with zero bytes, including when the directory was
present in the plan.
If an ancestor of a directory observed present during planning is missing at
apply, the absence check refuses the item with `identity_changed`.
For a worktree, apply uses the existing
missing-worktree reconciliation and preserves the local branch. A manager can
reconcile absence only for the exact safe item in its own reserved job.
Refusals settle that item independently of the rest of the plan. A reappearing
directory requires a fresh plan. Changed local identity,
checked-out branches, filesystem guards and Git readiness still keep/refuse the
candidate with their concrete reason. A present
`daemon.lock` with a live owner keeps a data directory. Only a provably dead
owner releases it. Artifacts carrying `expires_at` stay `keep(not_expired)` or
`keep(stand_not_expired)` until `expires_at`. Stand plan and apply refuse the
parent's own data root and apply the same protected-root, issuing-root,
handle-identity, marker and owner-binding checks as `stand down` before any
removal. Expiry only extends retention: an
expired artifact still keeps `retention_age` until the ordinary retention window
has passed. Expired registered private stands
(`purpose: SWARM_STAND_ARTIFACT_PURPOSE`) then verify external registry binding,
clean shutdown (`daemon.stopped`), and clean `#885` preflight on external-repo
worktrees/branches before surfacing `safe(expired_stand)`.

`cleanup.apply {id,plan_id,artifacts?}` consumes only the plan's safe candidates and
returns a durable `running` receipt with its mutation id. The daemon owns the job after
admission and rechecks authority, generation, expiry, Git cleanliness, opened identities
and busy/link refusal before effects. `cleanup.status {id}` and exact apply retries read
the caller's retained receipt. Items waiting for a live worker show `pending`. Settled
items are `removed`, `skipped` with reason, `failed` for known operational failures, or
`unknown` for uncertain effects. A completed job has visited its full selection. Drain
waits for the cleanup worker, and an interrupted worker leaves durable attempt fences.
For an
expired stand candidate, apply performs `#885` two-pass external worktree and detached
branch cleanup with the same registry, marker and owner checks as `stand down`,
keeps the stand if any external item is kept/unknown, and deletes the offline
stand root and external registry entry only when external cleanup is complete.

On Windows, both parent cleanup and the standalone `stand down` and `stand prune`
commands resolve the stand through its canonicalized parent and re-check its
registry binding, marker and directory identity under the removal locks,
refusing links and nested daemon roots. The stand marker is the last entry
removed before the root.
On Unix, parent stand planning and apply report `unsupported`, while the standalone
`stand down` and `stand prune` commands use verified paths for offline deletion.

An optional `artifacts` list (at most 64 unique ids, each a safe candidate of that
plan) attempts only those; the plan's other safe candidates settle
`skipped(not_selected)` without an attempt fence, so a later plan offers them again.
The selection is part of the request binding.
Deleting an Agent tree supersedes all of its items in unapplied plans at the
deletion commit. Apply keeps the original selection binding and records those
items as `skipped(superseded)`, without reserving an attempt or touching their
artifacts. Other items proceed under the same plan and checks.
The Store commits attempt reservations before effects and retains each outcome as it
settles. Exact same-ID replay returns the current receipt. Another ID
cannot consume the plan; another pre-existing plan cannot retry an attempted
artifact. An accepted or uncertain worktree removal fences its exact workspace
through the retained command and workspace marker. New cleanup pages and stale
plans keep it with `prior_cleanup_attempt` until exact readback or Owner
reconciliation settles the removal. The original receipt remains readable.
A removal failure after possible Git or filesystem effects is `unknown`.
Legacy `failed` rows with unresolved effect evidence retain the same fence.
The Owner can run `swarm artifact reconcile ARTIFACT_ID` to re-read an unknown
directory using its retained path, ownership and filesystem identity. If the
same directory survives and passes cleanup preflight, reconciliation restores
`registered` custody and cleanup can plan its removal under the ordinary gates.
Two absence checks across the ordinary grace interval settle it as `removed`
with the reconciliation write as evidence and zero bytes claimed. A changed
identity or unreadable path leaves the fence in place. Cleanup apply rechecks
the identity and rejects plans from before the reconciliation.

When exact readback is unavailable, the Owner can run
`swarm artifact reconcile ARTIFACT_ID --release-custody "reason"` to take
responsibility for the retained object. This records `released`, the mutation
ID and the Owner's reason. It performs no vendor, Git or filesystem mutation
and records no claim of removal. In particular, a Codex archive with an unknown
acknowledgement can be released while preserving whatever session the vendor
retains. Both forms require quiescent Agent custody, rechecked at commit.
Reconciliation returns `busy` while an existing cleanup attempt is running.
Retry after the attempt settles or its daemon exits. The original cleanup
receipt remains readable within retention. Worktrees, branches and internal
generation roots have separate custody checks and are outside this Owner operation.

Uncertain attempts fence
resume at admission and dispatch. Windows
pins ancestors, opens the entire bounded tree through relative handles without
delete sharing for every directory and file until disposition/close, refuses
reparse points and deletes by handle disposition. A scan is bounded to 262,144
entries and by its deadline. Most artifacts require one link per file. For an
identity-bound Cargo target, Windows enumerates every name of a multiply linked
file and pins each only if it is inside that target. A link outside the target
keeps the entire cache with `external_hard_link`. An unverified enumeration
also keeps it. The primary handle denies data access through all names and
the alias handles deny rename and deletion at their respective names. Any
conflicting open keeps the entire target with `busy`. Counts are checked again
before alias removal, and bytes are counted once per underlying file.
For owned trees, Windows ignores a regular file's read-only
attribute only at disposition on its pinned handle. Guarded scans at both plan
and apply refuse repository
roots (including bare repositories), every `.git` entry, and native/user config
descendants. Only a clean, retained Swarm worktree may include its exact
reciprocal `.git` pointer, verified by opened identity; nested repositories stay
protected even there.
Unix reports unsupported rather than using pathname unlink. Worktree directory
and its exact private Git administration directory are removed; its local branch
is retained when the worktree is removed through worktree cleanup. A selected
managed branch is archived and deleted in one local ref transaction after
current-tip verification and confirmation that no worktree uses it. A refused
`worktree.remove` command carries its stable code and the originating bounded,
sanitized message, with the failure location in `where`.
Remote branch deletion remains a separate explicit Owner-only flag
(`delete_remote`) on `cleanup.apply`. Its existing remote-state checks remain
in force. A remote failure after local deletion is `unknown`.
Native sessions are archived at apply through the harness documented archive
method (Codex `thread/archive`, OpenCode session delete on the retained
per-Agent store) using the Agent's frozen profile. Only a Swarm-created Agent's
session is eligible. Attached and observe-only sessions stay with their producer.
Claude Code's [background-session removal](https://code.claude.com/docs/en/agent-view#what-deleting-a-session-removes)
keeps the transcript. Muse retains sessions through ACP load/resume. Antigravity 1.5.14
advertises ACP close, load, list and resume, and keeps its chat history.
Artifact
scope/reference must match that generation's native subject. The Codex reader
verifies its effective home/SQLite root against the frozen store binding before
dispatch; a legacy Codex home scope derived from an alias missing from the
frozen binding remains ineligible for Swarm archive, and only a new launch can
capture a verified binding for its own session. The OpenCode reader proves its
served store derives the exact retained native scope before the delete. The
reader records a proven-absent target as removed even if its former children
remain. The current implementation keeps a present target with native children because
the vendor delete also removes them and the current reader cannot settle
that recursive effect. It does not inspect per-child artifact ownership. This
is the existing Agent archive restriction; it does not prevent P8g native delegation. The
independent early P9e cleanup change extends the same
cleanup.apply operation to retain the exact subtree before dispatch, reconcile
partial deletion and settle all already registered affected artifacts without
creating a registry for native children; see the [target OpenCode contract](../swarm/implementation/plugins/opencode.md#native-delegation-и-очистка).
Task retained sessions currently have no caller of this Agent archive path. A delete
acknowledgement or 404 counts as removed only if the same server, store and
directory give a complete session list with the exact target absent. An authoritative
refusal settles as skipped and keeps the session. A timeout or malformed or
secret-bearing readback after dispatch is `unknown` and retains the durable
retry fence. The metadata reader owns the vendor helper through shutdown. Raw
native store files are never touched. Logical reclaimed bytes count only fully
confirmed removed trees; partial attempts report unknown and zero confirmed
bytes.

`agent.delete` runs the same guarded effects for the selected task tree's
eligible native sessions and managed worktrees before retiring the task records.
Delete verifies the native generation's daemon binding before recording or
advancing its session artifact. A foreign binding keeps the session and its
retained artifact unchanged. A released or removed session needs no effect.
It records cleanup outcomes before retiring ownership and keeps the task records
if an attempted effect is refused or uncertain. Session cleanup runs first.
After cleanup, the rule worker can consume its events before Delete retires the
records. A settled switch or handoff shared with another tree keeps its parent
receipt and surviving child links under the [Core retention contract](core.md#retention).
If a selected session is kept or uncertain, pending worktrees in that task
tree settle as `skipped(native_session_kept)`. This also applies to a
`cleanup.apply` selection that includes both effects.

`cleanup.apply_all {id,scope?,project?,older_than?}` is an explicit Owner action that
traverses the inventory on the daemon, with `all` as the default scope. It applies
safe local candidates using the same attempt reservations and live rechecks. It handles
ordinary artifacts and native sessions before their worktrees or chat directories,
including across pages. Project registrations use current revision and
path checks for each batch. One explicit or periodic/terminal-cache apply runs
at a time. The daemon reserves the apply slot under the Store lock and keeps
it until the effect outcome is recorded. A prepared restart can wait for an
admitted apply, while its final seal refuses until that slot clears. If a manual
job holds the slot, the periodic cleanup records `busy` for that sweep. Its next
attempt follows the normal schedule of at most one sweep start per 60 seconds.
Read progress
with `cleanup.status {id}` or repeat the original call with the same id and filters.
The tally includes pages, page errors by reason, inventory issue count, applied,
skipped by reason, failed, unknown, pending, and confirmed bytes reclaimed.
A rejected page admission records failures for its safe candidates and advances
to the next page. A per-item refusal or settlement error preserves the durable
outcomes and reservations for that page while independent items continue.
If the inventory cursor cannot advance, the job records that failure and still
considers independent project registrations. Losing the Store writer stops new
effects. A daemon restart leaves
interrupted jobs readable and never replays an uncertain effect. Active bulk receipts
are pinned, and write-history retention for them starts at settlement or interruption.
A pruned bulk receipt follows the normal mutation retry window and its original
ID is refused as `id_expired`.

Continue a cleanup review with the opaque `continuation` string from the previous
response and the same scope, project and age cutoff. The CLI passes it as
`--after <token>` and MCP passes the string as `params.continuation`.
The daemon also accepts legacy JSON continuations. A progress page can contain
zero candidates with a continuation while the daemon scans the retained inventory.
The backfill cursor advances across completed probes, including reported per-Agent
failures. A failure to enumerate the Agent batch rejects the page. A time slice
that ends mid-batch can return progress through
the last completed batch, with the unfinished batch retried on continuation.
The desktop advances through those pages and offers Next page for more candidates.

Owner plans with scope `all` or a registration ID in scope `project` include
project registrations from the current settings revision. A creation-time cutoff
excludes these entries because the settings do not record their creation time.
The plan marks a registration safe only when its configured checkout path is
missing, no live or unsettled Agent uses the registration or checkout, and no
unsettled project-principal command uses it. A present or unverifiable path,
or active use, keeps the entry with a reason.
Apply checks the plan's settings revision, path and Agent use again, then removes
the selected stale entries in one revision-checked write through the private
settings writer and records the change in settings history. Uncertain project
attempts retain their receipt fence for that settings revision. The Store revokes
their registration authority while retaining Agent project labels, workspaces
and archived history. No filesystem tree is deleted by a project-registration
candidate. CLI callers pass one `--artifact <id>` per safe registration selected with
`cleanup apply <plan-id>`. The desktop's Project
registrations group starts unchecked.

The current limits are 64 candidates per page and 1,024 retained
plans. Interactive inventory gives each started group of candidates up to 15
seconds of preflight time. The continuation carries candidates whose checks
have yet to start. A started preflight that runs out of time stays kept as
`preflight_unmeasured` with no size or removal proof.
On Windows, the [`CleanupTree` artifact-directory scan](../../crates/eliot-daemon/src/platform/script_file.rs#L391)
is bounded to 262,144 filesystem entries and depth 64. Interactive plans use
their remaining page budget for a scan. Bulk planning and apply allow up to
120 seconds per scan under daemon custody. A Windows root sharing conflict
gets a bounded retry before any disposition. A persistent conflict keeps the
artifact with reason `busy`.
A full plan ledger self-heals
on retain first: it reclaims fully settled consumed plans (no `unknown` item
outcome), consumed plans whose receipt was pruned while their own settlement
is terminal and known (none of their item artifacts is still `unknown`), and
abandoned never-consumed previews older than the write-id retry window,
oldest first, so ordinary preview/apply cycles never wedge it. Plans with
an outstanding `unknown` attempt and their receipt fences are never reclaimed,
and a receipt-less consumed plan with an uncertain outcome is kept, never
replayed and never given an invented outcome; the full-ledger refusal then
names those stranded plans as the blocker. Only
when nothing reclaimable remains does exhaustion reject new admission. Exact
apply retries check the retained receipt before loading the plan row, so a
reclaimed settled plan still replays its retained response instead of `not_found`.
Write retention pins every consumed apply receipt while its plan row exists, so a
settled receipt can never prune before the ledger reclaims the plan and wedge it
permanently ineligible. An explicit reconciliation can make an old unknown
receipt eligible for ordinary retention without changing its outcome.
Removed identities remain tombstones. Unknown identities require Owner
reconciliation. Desktop Settings › Worktrees & cleanup (Clean up finished work)
reviews an Owner `all` plan grouped by kind with each item's size and reason,
applies the safe items of the checked groups through the same Router after one
confirmation (local deletions only, one mutation id per plan and selection until a
definite reply), and shows removed, kept-with-reason and unknown outcomes. The plan
has no Owner per-Agent scope, so there is no per-task cleanup entry.

The daemon's automatic sweep pages through recorded owned directories of finished
Agent generations and uses the same guarded cleanup path.
Legacy inventory is discovered once at startup. To pick up a later unregistered
legacy artifact, the local Owner can explicitly run `swarm cleanup plan
--refresh-inventory --scope all` (or use `--scope project --project <id>`).
Continue a paged refresh with the same options and `--after`. Refresh checks
resources and updates the inventory before the preview freezes; it never applies
cleanup. Ordinary previews use the recorded inventory. The [Owner settings]
(configuration.md#daemon-and-automation-settings) control the age and enablement.
Both the directory record and its exact finished generation must be older than
the configured window, except for verified Cargo caches and early worktree
reclaim. The sweep can reclaim a clean, quiescent stopped Agent's worktree early
when its exact tip is reachable from origin's freshly verified default branch. The
sweep checks the remote again at removal and preserves the tip in
`refs/eliot/archive/<branch>` before removing the checkout. An unavailable
remote proof leaves the worktree subject to the ordinary age policy.
Automatic apply starts after the first complete plan-only
sweep of each daemon startup. Each completed paged
sweep updates aggregate status and sends one Owner `notify` with plan and outcome
totals and enablement. Intermediate pages do not send notices.
The completed status sweep includes known planned, would-remove, removed and kept
bytes by class, plus a count of unmeasured entries in each class.
Eligible paths include managed worktrees, recorded per-generation plugin directories,
and artifacts under exact Swarm-created generation roots, including archived terminal
Agents. After the retention window, the ordinary removal path requires a clean
checkout and local Git ancestry proof that the current base contains the branch.
Pending custody and unresolved commands or turns keep a worktree. Dirty or unmerged worktrees are
kept with their sizes for the Owner. The Owner inbox shows one item for worktrees
kept because they are dirty, unmerged, or contain untracked or ignored files.
It lists the reason and the generation-bound removal command and is replaced
after the next completed sweep. Disjoint owned artifacts can age out independently.
Manual and automatic plans discover candidates before freezing the inventory.
Discovery looks for Cargo targets up to three levels below durable owned
artifact roots, without crossing repository or stand boundaries. A Cargo lock
and build layout plus a cache signature or Rust metadata identify the cache.
The durable root identifies the producer. Stock Cargo markers and a directory
name alone confer no Agent ownership. The configured retention age does not
apply to these targets. An explicit registration expiry still holds.
A private stand must be a direct child with matching registry, identity,
issuer and expiry. Stands, worktrees and other artifacts retain their age gates.
After explicit automatic-cleanup enablement and the startup preview, committed
Agent termination or custody release schedules a bounded cache-only pass
through the same guarded plan and apply lane. The periodic sweep covers missed
events and held candidates. A completed turn leaves the live Agent's cache intact.
Historical roots remain eligible after the Agent has ended and all its
generations' custody and outcomes have settled. Retained running or unknown
Goal markers still prevent cache removal. Stand cleanup also checks the
stand's own custody and retains internal managed worktrees pending guarded removal.
Automatic stand removal requires a clean scratch repository with one empty
commit across its refs and retained reflogs. Incomplete Git inspection keeps
the stand. External worktrees need fresh merge proof before guarded removal.
A generation root can be
removed when its creation identity is still bound, its registered descendants are
settled, and the guarded scan of its contents succeeds. Branches, project registrations
and native sessions require an explicit cleanup request. Status reports the policy
and the latest completed sweep's aggregate outcomes since daemon startup.
`cleanup.automatic` records only removals and failed removal attempts. A
plan-only sweep, a skipped item, or confirmation that a path was already
absent produces no such event. Every sweep updates status independently of
these events. Planned bytes sum the safe candidates with known sizes.
Would-remove bytes describe preview outcomes.
Kept bytes describe kept outcomes, including refused applies. Removed bytes
come from settled removals. Outcome buckets are exclusive. Command and apply receipts
remain the evidence for actual outcomes.

The direct manager ends a completed child with a graceful Stop while it has
no active turn. Store records that applied Stop and both generations in the
Stop settlement transaction. This includes native exit observed before
settlement when the Stop was dispatched against the live child. Reading a result leaves an idle child available for follow-up. Owner stops,
forced stops, and unsolicited exits leave child worktrees for explicit cleanup.

Child completion cleanup requires `automation.auto_cleanup = true`. It uses
the minute sweep and 60-second K69 quiet period. Each pass reads at most four due rows from an
index and runs Git preflights only for eligible stopped worktrees. The worker
retains a single-worktree plan and apply receipt. The removal lane verifies
current checkout cleanliness, exact tip and local ancestry under the workspace
gate before reserving non-force Git removal. The reservation rechecks the
current manager binding, artifact ownership and retention holds.
An archived child, an unexpired artifact, or a refused or uncertain removal
is kept. Store retains the reason and sends one addressed notice to the matching
manager generation when that binding still holds. Branches and native sessions
continue to use their own cleanup policies.

A folder assignment opts in with
`cleanup_on_retire`: after an applied stop retires its Agent, the existing
stop worker runs the same plan/apply for that Agent's build, temp and
worktree artifacts with Owner authority and retained receipts. It is off by
default and is not a second executor.

Add at L5, initially between two Codex Agents. Mail, shared variables, Git-backed `who`
and advisory claims reuse the existing API/router/Store; no second scheduler.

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
claimed when real input dispatches. Pending notes do not count as work in the
sidebar or Owner attention. Background fact-note admission skips archived Agents.
[Archive and Delete](api.md#agent-and-daemon-read-views) withdraw undispatched
Swarm notes atomically.
Resume queues no task card when it continues the same native session: the
session keeps its history, so the Owner's resume text is delivered alone. Only
a resume that dispatch proved a fresh native start repeats the brief.
Compaction, switch and handoff keep their card.

## Mailbox

A stable Agent owns its mailbox. One row is one concrete recipient delivery:

The [`MailDelivery`](../../crates/eliot-core/src/api/coordination.rs) DTO owns the
mailbox delivery field catalog.

Standalone recipient deliveries use `<write-id>/<recipient-agent>` identifiers.
Retained [`mail.send` rule children](automation.md#actions-are-commands) admitted before the
automation cutover use
`rule:<ULID>/<recipient-agent>`: the ULID combines the child's persisted admission
timestamp with deterministic child-identity entropy, outside the public write ID
namespace. Both forms retain the timestamp needed to classify pruned deliveries
for reads and idempotent acknowledgements. Each creates atomic concrete recipient
rows from the frozen recipient list in one bounded transaction.
The frozen list is not reevaluated later. One admission names 1–100
concrete recipients. Same id with different identity, mode, body or wake policy rejects; unknown
recipient never creates an Agent. Text is at most 32 KiB, known secrets rejected.
Only `queue` mode is connected; `send`, `steer` and `inject` presentation
return `unsupported`.

`recipient_generation` records the addressee's incarnation at admission and binds any
native presentation command. It does **not** make queued correspondence disappear when
the same Agent resumes. A current authorized mailbox read may return older unread rows,
visibly labelled with their original generation. Old presentation commands expire stale
and are never replayed against the replacement. A new full-text presentation requires
explicit fresh command admission and its normal authority checks.

Replies reference the exact delivery and original participants, never an inferred latest
conversation. Native turn success is separate from message delivery/read state.

### Modes and wake

`queue` stores text only. `send`, `steer`, and `inject` use ordinary generation/turn-bound
commands and report their actual application point. Presented is not read or understood.

Senders can set `wake: false` on `mail.send` (`swarm msg send --no-wake`).
Deferred deliveries stay unread until a SEND to their generation
claims them for its native input or the recipient acknowledges them explicitly.
They do not trigger a wake or qualify for the reply cooldown bypass. The next
Swarm-supplied input, including a linked launch or resume SEND, an automation
SEND, or an existing mail wake, can carry the oldest eligible deferred
deliveries that fit. The remainder stays queued for later input or an inbox read.

With `wake_on_mail=true` (read from the recipient's frozen profile snapshot,
default true), a routed recipient may receive one coalesced notice per minute,
with at most one open notice command. The count-only fallback is
`N unread: mail.inbox, then mail.ack`. An unread reply whose
`reply_to_delivery` names mail the recipient itself sent, admitted after the
last presentation, skips the one-minute cooldown once. Open-notice, busy,
pending-input, provider-hold and unknown gates still apply.
The notice is an ordinary owner `send` bound to the recipient's
current generation. At claim, Store selects eligible unread mail addressed to
that generation, in admission order. Each inline entry carries its sender,
thread topic (or an explicit no-topic marker), exact delivery ID, and body.
Peer mail carries the sender's Agent identity and a [quoted data fence](#quoted-data).
Swarm-generated mail carries the service sender `swarm`. Service notices quote their body. Owner mail uses plain text.
An actionable attention report can be inlined on its one permitted wake.
Older-generation mail and retained advisory copies remain in the inbox.
If other wake-eligible unread rows
remain, the text gives their count and points to `mail.inbox` and
`mail.ack`.

Store binds every inline delivery to the exact notice or ordinary send command
in the same claim transaction. Committing `turn.started` for that send stamps
`presented_at` and `read_at` on those rows in the same transaction.
For a send merged into a harness-started turn, `turn.input_bound` is the exact
receipt. Model output, a successful terminal, or an explicit mailbox
acknowledgement confirms delivery. A failed, interrupted, unknown or lost turn
with no such evidence returns its provisional acknowledgements to unread.
Wake mail is eligible for one automatic re-offer under the usual cooldown.
A rejected, failed or cancelled SEND without a start leaves its rows unread
and eligible for a later claim. Unknown SENDs without a start keep their binding. If no
current-generation delivery qualifies, or the serialized
`send` request including the complete rendered content and any unread
remainder line exceeds `MAX_EVENT_BYTES`, the notice falls back to the
count-only text and binds no rows; overflow never partially presents a batch.
A prior presentation binding can be claimed again when its command is missing
or settled as `rejected`, `failed`, or `cancelled`, or its accepted turn ended
and its acknowledgement was rolled back. The delivery must remain unread and
unpresented. The active and unknown gates still apply. Command readback
redacts inline notice text. Deferred mail text is attached only to the native
input and stays out of retained send arguments. The Router strips internal
notice metadata before plugin dispatch. Unknown
notice is not blindly retried;
provider hold, pending request, current unknown gate and drain suppress new wake.
A busy, waiting or input-pending mail recipient suppresses a new mail wake:
a current-generation `send` already accepted, queued, dispatched or unknown
but not yet `turn.started` still reads idle in that gap, so the wake is
deferred (skipped, not queued) rather than dispatched after the inbox was
already read and acked. Ordinary user sends queue FIFO.
The claimed `send` carries explicit `notice_kind: "mail"` metadata.
A send naming the open notice with a missing,
wrongly typed or other value is invalid, with no inferred default, while
normal sends never inspect it. Mail revalidates the busy, pending and
unknown gates at admission via its open-notice identity; the Store never
parses notice text. Internal `notice_kind` remains Store admission metadata
and is stripped at daemon dispatch, so vendor plugins receive only text arguments.
Deferred mail re-offers on idle through the same atomic claim. An idle event
caused by that recipient's own notice command cannot trigger a re-offer.
Deferral leaves the cooldown timestamp unchanged. An ordinary claim preserves
the prior `last_notice_at`, initially 0. A failed admission clears only the
matching open claim and releases its inline bindings. Settlement of a notice
`send` as `rejected`, `failed`, or `cancelled`
stamps the shared cooldown and clears that exact open claim in the same
transaction. Restart recovery clears only commandless open claims.
Command retention clears the open reference of the exact completed notice it
deletes. Native acceptance starts the wake-attempt cooldown
(`turn.started` stamps `last_notice_at`).
A daemon driver checks every two seconds. It re-pages due recipients from
indexed unread wake-enabled mail after a candidate input changes or a
cooldown boundary arrives. Between changes it reuses the existing recipient
pages and reapplies the routing and atomic claim gates. Current `idle`,
non-observer agents with eligible mail past cooldown are re-offered through
the same atomic claim. Normal queued mail and older-generation unread rows can
therefore surface as a fresh current-generation count notice.
Only current-generation ordinary mail bodies are inlined; older-generation
bodies remain in the inbox and are represented by the remainder count.
A recipient with no live plugin owner for a dispatched generation stays
queue-only.

Without independent recipient identity, route only a generic notice to a live routed
parent/manager, otherwise stay queue-only. Parent notifications follow the same policy.
No routine acknowledgements/status chatter or broadcasts are generated by default.

Automatic Agent-attention reports route a bounded mail pointer to the manager who can
act: the parent manager receives an ordinary queued mail through the existing wake
policy, with `children_unattended` routed to that manager itself. When no eligible
manager exists, the owner receives the ordinary local notify event and bus report. No
advisory self-copy is generated. Notices carry a short bounded diagnosis and point to
the `x.user.agent.attention` event for details; they contain no native transcript or
replay of the Agent's prompt or job.

Scheduled retention removes expired unread legacy advisory-attention mail for
terminal recipients using the [legacy advisory provenance](core.md#retention).

### Quoted data

Swarm uses the shared Core fence for text from Agents, processes and files when
it inserts that text into a model input. The delimiter uses at least three
backticks and exceeds the longest run in the body. Add sender, file digest,
completeness and counts outside the fence. The complete frame counts against
the delivery budget. Shortened data retains a complete fence and an explicit
completeness mark where the delivery reports truncation.

### Read and acknowledgement

`mail.inbox` returns at most 100 unread rows within the encoded frame limit for the
authenticated stable Agent, including older generations with their original metadata. The page may be
narrowed by `thread` or by one exact `reply_to` delivery id, and `wait_ms`
(clamped to 30,000) long-polls for the first matching delivery. Every delivery
appends one bodyless `mail.delivered` event bound to the recipient generation
(a rule child's delivery also carries that command's cause), so the long-poll
wakes without reading any body.
`mail.read` returns one exact row. Both
are read-only. After CLI output completes:

```text
mail.ack { id: <write id>, deliveries: [<exact delivery id>, ...] }
```

The current valid principal may acknowledge only its own recipient rows; owner access
is explicit. A stale token cannot read/ack after revocation. Ack is idempotent and cannot
affect messages that arrived after the fetch. Lost output/ack may cause redisplay, never
silent message loss.

Do not prune unread correspondence solely because generation changed. Bound admission
with `mail.max_unread_bytes_per_agent` (default 10 MiB of message text, from the
config-file `[mail]` table); overflow returns `mailbox_full` without a partial
fanout. `mail.max_unread_messages_per_agent` (default 10,000) also bounds
metadata for empty/tiny messages. Acknowledged/history retention is bounded by
`daemon.retention.mail_days` (unset disables pruning; unread mail is never
pruned); reads of removed deliveries return `history_gap`, while a retried
ack over them succeeds as already acked.

The [Store migrations](../../crates/eliot-store/src/schema.rs) own the
`messages` schema and inbox/thread indexes.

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
It returns key and version metadata. A cursor is bound to its scope and the
scope revision, which advances in the same Store transaction as `var.changed`.
Concurrent queued writes use bounded [Store commit grouping](core.md#storage);
each request still has its own CAS result and retained idempotency binding.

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
  Pending child cleanup keeps its original Stop
  provenance and follows that child. An admitted cleanup apply blocks transfer
  until it settles. A committed cleanup notice still unread
  in A's mailbox is copied into B's mailbox, consumes A's unread slot and
  triggers B's normal mail wake. Original delivery receipts and already-read
  mail remain retained. A full destination mailbox blocks commit and leaves
  the source mail unread.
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

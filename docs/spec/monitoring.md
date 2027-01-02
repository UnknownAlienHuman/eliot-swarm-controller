# Monitoring

Check the Agent generation and the age and coverage of each observation.
Silence does not mean a turn finished. Missing counters are not zero.

## Source ownership and health

For each Agent generation, one source owns each event family. Native session
health comes from the current owners of native events, not from OS or Git
samples. A healthy stream is open and `ok`. A source can recover while a gap
in its history remains. See [source ownership](core.md#events-and-authoritative-sources).

## Process identity and custody

An Owner interrupt waits for native confirmation or the end of the turn
(default deadline: 10 seconds). If neither arrives, the daemon can fall back
to stopping that generation. An explicit refusal is reported as such.

### Windows exact

Swarm identifies a process by PID and creation time. Force-stop targets the
generation's Job, not a list of PIDs. A process started outside that Job is
not covered.

### Unix degraded

Linux uses the boot ID, PID and process start time. A child can leave its
process group, so an empty group does not rule out surviving descendants.
See [Runtime](../swarm/implementation/runtime.md) for process ownership and recovery.

### Background-process wake candidates

After a successful or failed turn, Swarm can arm one wake. A complete
process sample must link a surviving tree to a tool invocation from that
turn by command and start time. Membership in the process family alone
is not enough. Swarm prefers a qualifying ancestor over its descendants.
When a harness background task ends, Swarm can check again for survivors
outside the harness's own wake scope.
See [background wakes](automation.md#automatic-background-process-wake).

## Process observation and terminal ordering

`swarm processes AGENT` lists process records. `swarm stats AGENT --json` reports
sampled CPU time in nanoseconds and RSS in bytes. Samples expire after four
seconds. Partial samples can show individual processes but not totals.
A missing process in a partial scan does not establish exit.

Process exit and the end of a turn are separate facts. The daemon drains
the native stream before reporting a lost session: a final event can still
be in flight. An unknown exit code is not success.

## Workspace preparation

`swarm launch --worktree [BRANCH] [--base REF]` requests a new branch.
With a bare `--worktree`, put `--` before the prompt. The Owner can use
`workspace.list` to find the Agent, branch, path and preparation state.
`swarm processes AGENT --scope workspace` shows preparation processes,
even before the Agent starts. See [Workspace](../swarm/implementation/workspace.md)
for creation, resume and cleanup.

## Git and filesystem monitor

`swarm git-status AGENT` (`agent.git`) reads the current generation's cached
worktree observation. Filesystem notifications prompt a Git read; they do
not identify an edit. Check these fields separately:

- `available`: the sample is usable. Its `ttl_ms` is 306,000 under a quiet,
  healthy watch and 4,000 otherwise. A failed read or clock regression can
  make cached data unavailable before it expires.
- `complete`: dirty-path coverage. An empty partial list does not mean clean.
- `base_complete`: coverage of committed paths relative to the workspace base.
- `history_complete` and `history_gap`: commit coverage since the previous
  baseline. Missing or rewritten history can leave a gap.

`swarm edits AGENT` (`agent.edits`) reads retained attribution by generation.
Swarm records a path in `agent_edits` from a validated native `fileChange`
completion, not from a dirty path, a shell command or a commit. A complete
scan can clear attribution for paths it verifies as clean.

### Git-aware work summary

The work summary in `agent.get` and `agent.stats` measures commits ahead,
changed files, insertions and deletions against the workspace base. In a
shared checkout these are workspace totals, not individual contributions.
When Git counts are unavailable, turn message and tool counts can still be present.

## Work recorded in Git

Use `task.get` with `section=detail` to inspect turns and stop-time WIP
commits by Attempt. Check for truncation. For an Agent generation,
`binding.list` and `binding.get` read retained task bindings and their sources.

If a worktree disappeared with uncommitted changes, inspect the
`work_not_in_git` item in the Owner inbox. When it offers `verify_commit`,
supply a full branch ref and a reachable commit ID. Swarm compares the
commit with the recorded changes; ancestry alone is insufficient.

## Provider holds

`swarm provider holds` (`provider.holds`) lists route restrictions.
For temporary holds, `retry_at` comes from the provider or exponential
backoff. Authentication holds have no retry deadline. A successful turn
without a restriction clears the route. The Owner can also use
`swarm provider clear-hold SCOPE`. See [routing](../swarm/implementation/routing.md).

## Liveness

`swarm status` distinguishes work with a next step (Moving), an Owner
decision (Asked), work without a way forward (Stuck) and unusually long
waits (Long). The daemon checks every three minutes and confirms a new
Stuck item after two matching observations.

Stuck commands count in `swarm status`, not in the Owner inbox.
The issuing Agent gets a note with the reason and the command to
inspect it: `swarm cmd show ID`.

The Agent's last model progress time includes native turn, message, tool
and request events and attributed `file.changed` events for that generation.
CPU usage alone does not advance it.

## Automatic attention

The daemon checks busy, controlled Agents with healthy native sources.
A pending request or a running tool suppresses a silence warning.
The quiet interval uses turn activity, including native progress pulses
and `git.changed`, not just the displayed last model progress time.

The optional `no_code_progress` reminder needs a usable Git observation.
It counts from the latest of turn start, worktree write and commit.
`no_progress` takes precedence. See [attention settings](configuration.md#automatic-attention-settings)
and [Runtime progress](../swarm/implementation/runtime.md#progress-and-parking).

### Automatic reactions

- After one quiet interval, Swarm asks about progress if the harness accepts
  a note. After another unchanged interval it notifies the Owner. Only
  `no_progress` can trigger an automatic interrupt, and only if enabled.
  An Owner send or steer for that turn since the question can prevent it.
- `source_unhealthy` reports lost contact. `agent_lost` requires a recorded
  `agent.lost` event and can trigger resume. These notices go to the active
  parent or otherwise to the Owner.
- `children_unattended` tells a manager about unfinished native children
  that have gone quiet or lost contact.
- `provider_refusal` allows automatic continuation on another eligible
  route after a [provider hold](#provider-holds).

For automation, read `x.user.agent.attention` on the affected generation.
`data.data.reason` identifies the condition, `data.data.phase` distinguishes
`incident` from `recovery`, and `data.turn_id` identifies the turn when known.

## Restart reconciliation

`daemon.on_restart` controls automatic continuation of eligible sessions.
See the [restart policy](configuration.md#agent-restart-policy).
For the Owner, `agent.result` pages retained turns newest first across
generations of one Agent. Specify a generation to limit the read.

## Views

`swarm status` (`daemon.status`) shows worker health, crash information,
retention and shutdown blockers. Supervised workers restart independently.
The fifth consecutive failure raises an Owner notice without stopping
retries. Use `swarm inbox` (`owner.inbox`) for individual decisions.

Disk totals cover a scan interval, not a single instant. While the next
scan runs, status can show the previous snapshot.

For fleet usage, check `usage_scope` on `agent.list`. Swarm prefers the
latest finished turn (`turn`) and falls back to cumulative session usage
(`session`) when that turn has no reported total.

## Local RPC latency

`swarm status --json` and `swarm doctor` report local RPC latency and Store
lock wait separately, in microseconds. Each method keeps up to 128 samples
from the last five minutes. Only authenticated calls with a written reply
count. Long polls are excluded. Restarting the daemon clears the samples.

## Swarm autonomy

`swarm autonomy` (`autonomy.get`) reports retained activity in an inclusive
time window. Each row names its source. Partial counts describe only what
Swarm observed; unavailable rows have no counts.

- Shell checks and waits count matches in captured commands, not successful
  exits. Queue wait measures time before admission.
- Work in Git counts retained turn checkpoints and applied handoffs. For
  Task WIP commits, use the Attempt history instead.
- The Owner backlog counts decisions over 24 hours old at the end of the
  window, including snoozed decisions.
- Accepted-change cost divides observed tokens by applied `git.integrate`
  commands that advanced their target in the window. It is a fleet average,
  not a bill or the cost of an individual change.

## Heavy work and harness checks

`swarm heavy` (`observe.heavy`) summarizes `activity.heavy` episodes.
A child process tree qualifies by elapsed time, CPU time or peak RSS.
See [observation thresholds](configuration.md#observation-thresholds).

`swarm doctor` (`harness.doctor`) shows installed harness versions and check
results. A new version starts unchecked. The isolated check exercises launch,
a tool call, steer, stop and resume. A confirmed failure blocks automatic
selection, not an explicit Owner launch. A passing check restores eligibility.

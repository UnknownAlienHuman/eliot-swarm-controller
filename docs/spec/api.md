# Client API and CLI

Use `swarm --help` for CLI syntax and [method discovery](#methods) for RPC
schemas. A successful submission does not mean the work finished.

## Transport and principal identity

Local clients use JSON-RPC over a Windows named pipe or a Unix socket.
An Owner credential does not authorize a process the daemon identifies as
belonging to an Agent. An Agent authenticates for one generation; a Task
Attempt has its own grant. Invalid credentials do not fall back to Owner.
See [trust boundaries](../swarm/implementation/security.md).

Check the local identity with `swarm identity` or `api.identity`. On
`not_allowed`, check both the caller and the target scope. On `stale_generation`,
read the Agent again before deciding whether the action still applies.

### MCP stdio server

`swarm mcp` uses the local identity and does not start the daemon.
Use `swarm_search` to find a method, `swarm_read` for reads only and
`swarm_run` for either reads or writes. Pass a canonical name, not a CLI
alias. Local Owner stdio also offers `swarm_task_edit`.

### MCP StreamableHTTP server

The remote `/mcp` endpoint checks the Access identity and its Grant.
A session cannot change identity. Clients using MCP 2026-07-28 or later
send stateless requests; earlier clients use sessions. The private Agent
bridge is separate: listing tools does not authenticate an Agent call.
See [remote access](../swarm/implementation/remote-mcp.md) and
[transport setup](cloud-mcp.md).

## Methods

`api.methods` lists methods visible to the caller. If `swarm_search`
reports `truncated`, narrow the query or page through `api.methods` with
the same query. Use `api.help` with `full: true` for request and response
schemas. Visibility does not guarantee access to a particular resource.
See the [registry](../../crates/eliot-core/src/api/discovery.rs) and
[CLI and MCP](../swarm/implementation/cli-mcp.md).

Only the Owner can run a [retention](core.md#retention) pass with
`maintenance.run`. Its counts cover that pass alone.

`task.done` submits the executor's result, not approval or merge.
The Owner or an authorized manager can check status with `task.get`.
For Attempts, that read is limited to assigned reviewers reading child
reports. See [Task control](../swarm/implementation/task-controller.md).

## Mutation ids

For a write that takes an operation ID, use a fresh canonical ULID.
The JSON-RPC request ID is unrelated. Local MCP can mint and return an
omitted ID. Supply it yourself for remote MCP or if you need to recover
even when the first reply is lost.

After a lost reply, check the effect first. For a retry use the same ID,
caller, method and input. A retained command or launch intent returns its
current state, not a second execution. Do not use a retry to change arguments:
ordinary command and launch queue lookups can return the original operation
without comparing the new input.

- `id_conflict` means the ID is already bound to a different operation.
- `id_expired` means the ID cannot be admitted as new. It does not prove the
  original failed. See [retry windows](core.md#external-mutation-ids).
- For writes guarded by a revision rather than an ID, reread the resource
  before editing again.

## Agent and daemon read views

Use `agent.list` to find an Agent and `agent.get` to check its generation,
current turn and capabilities. For process and Git observations, check
[availability and coverage](monitoring.md). The Owner can inspect daemon
health with `daemon.status` and pending decisions with `owner.inbox`.

The Owner can hide or restore a tree with `agent.archive`. This does not
stop its processes. `agent.delete` can remove worktrees and native sessions
as well as records.
Check the [tree restrictions](core.md#explicit-agent-tree-presentation-and-removal)
before deleting.

For interactive sign-in, `auth.login` requests a login for the local Owner.
An accepted request is not proof of sign-in. `unsupported` means Swarm has
no interactive login for that harness and platform.

### Project manager assignments

Use `project.assignment.get` to check who manages a project. Naming a
manager in `project.assignment.claim` requires the current revision.
An `occupied` result leaves the current manager in place. Only the Owner
or current local manager can release it. Use the assignment epoch, not
the Agent generation.
See [assignment](coordination.md#project-manager-assignment) and
[transfer](coordination.md#project-transfer).

### Chat organization

The Owner reads `chat.organization` for project grouping. `chat.attach`
and `chat.detach` change where a chat appears, not where it runs or who
controls it. On a revision conflict, reread the links before replacing
them. See [conversation association](coordination.md#conversation-association).

## Command admission

The Owner and ordinary Agents use `command.submit`. For delayed actions,
supply the generation and, where applicable, the turn or request you saw.
A [generation change](core.md#generation-fence) can make the returned
generation different from the one you supplied.

An Agent's control scope limits its targets. It can launch only its own
children. A new child needs a registered or managed parent Git checkout
and gets its own [worktree](../swarm/implementation/workspace.md).

Follow the kind of work the launch returned:

- **Command.** Read `command.get`. For a launch or resume with input,
  follow the linked `<id>/send` command. Session readiness says nothing
  about the answer.
- **Launch intent.** Even a direct launch can queue while an Account is
  full. Read `launch.intent.get` with the original ID for the wait reason
  or admission. An explicit `launch.enqueue` has a separate intent ID;
  follow the command or Task ID it returns after admission.
- **Task.** A managed Goal requires a registered Git Project and Owner
  opt-in via `task_intake`. Follow the Task ID with `task.get`, even if no
  executor is free. To recover a Task-backed launch or configure response,
  the Owner can pass the original submission to `task.admission.get`.
  A null response identifies an ordinary launch.

A launch freezes the
[selected profile](configuration.md#launch-model-selection-on-a-saved-route).
Only the Owner can `configure` a live Agent's model or effort. Read the
turn's own configuration rather than inferring it from today's settings.

A tree `send` or `stop` snapshots its targets once. An `applied` parent
means expansion succeeded. Read `command.children` for individual outcomes;
a `history_gap` means the full expansion is no longer available.

## Input and turns

`send` queues input. For a stopped or lost Agent it can resume the session
with the new message. `steer` normally addresses the active turn; on a
harness that only accepts input between turns it can become a queued send.

Use `inject` for context without starting a turn. `active_turn` and
`turn_safe_point` bind to the captured turn. `next_input` waits for a send
in that generation. Choose `soonest` only if fallback to a later input is
acceptable. Check `inject.wait` for the actual outcome. Delivery does not
prove the Agent followed the note. The Owner or assigned manager can use
`project.broadcast` to send `soonest` notes to a fixed set of recipients.

## Command, turn, and result reads

An applied `send` identifies a turn, not its outcome. Read `turn.get` for
that Agent, generation and turn ID. Use the same identifiers with `agent.result`
for the retained answer; an unfiltered page can include other turns.

### Diagnosis

The Owner can use `swarm why` (`diagnose`) with a command ID, Agent ID
or `agent:turn`. For a failed first prompt, inspect the linked input as
well as the start. Distinguish [where the failure surfaced from what caused
it](core.md#failure-location-and-origin).

## Provider holds

On `provider_held`, the Owner can inspect `provider.holds` for the affected
route. Clearing an authentication hold with `provider.clear_hold` also
clears authentication holds for the same harness. It does not sign in.
See [hold duration](monitoring.md#provider-holds).

## Handoff methods

The Owner or a manager in scope uses `swarm.handoff` for an existing
recipient and `swarm.switch` for a new session. Check the destination's
input commands for delivery. `command.cancel` can withdraw an undispatched
handoff input. A manager can also withdraw its own ordinary or selector
sends in scope. Neither can cancel a launch or resume input this way.
See [handoff](coordination.md#handoff).

## Waiting

`swarm.wait` follows only the command IDs and exact turns you supply.
A command bound to a turn follows that turn. Check each result: meeting
the `all` or `any` condition does not imply success. New mail can wake
an Agent that requested mailbox notification. A timeout does not cancel
work; continue waiting on the same IDs.

## Live turn preview

`turn.preview.watch` is temporary. Pass the last revision to wait for
a change. An empty preview need not mean completion. When the watch ends,
read the exact turn for its outcome.

## Discover, attach, detach and resume

`agent.discover` gives the Owner
[native session metadata](../../crates/eliot-core/src/api/native_pages.rs),
not control. Keep the profile, scope and filters fixed when paging. An
incomplete inventory cannot establish absence. Discovery can check a
selected session for `task.adopt` without creating a Task.

A new `attach` is `unsupported`. For an external observer, `agent.history`
reads only the retained native subject of its current generation.
`detach` closes the observer, not the native session. Use `resume` to
continue a resumable controlled Agent in a new generation.

## Event replay

Call `events.bounds` with the same filter as the replay. Start after
`pruned_through` for retained history or after `hi` for new events only.
Agent callers see their own events and changes to variables they can read.

Pass `next` to `events.read` or `events.subscribe` as the next `after`,
even after an empty filtered page. Do not jump to the high-water mark.
A cursor below the retained floor returns `history_gap`; one above the
high-water mark returns `invalid`. Neither is silently adjusted. On a gap,
refresh the affected state and obtain fresh bounds.

## Mail and variables

`mail.send` supports queued mail only. `mail.inbox` and `mail.read` do not mark
a delivery read. For mail not delivered inline, acknowledge the exact
delivery IDs with `mail.ack`. Attempts address peers in the same project
as `task:<id>` on a `contract:<name>` thread.
See [mailbox and wake behavior](coordination.md#mailbox).

The Owner must name a variable scope. Agents default to their project;
global variables are read-only for them. Use `expect_version` with `var.set` to
avoid overwriting another edit (version zero means absent). On
`version_conflict`, reread with `var.get` before deciding what to write.
See [shared variables](coordination.md#shared-variables).

## Work attribution

Use `who` to find other workers before editing. Claims are advisory;
overlap does not lock a file. A dirty workspace alone does not identify
the author. See [claims](coordination.md#claims-and-hierarchy) and
[Git observations](monitoring.md#git-and-filesystem-monitor).

## Drain and shutdown

Only the Owner can request `daemon.shutdown`. Drain refuses new launches,
resumes and sends. Check `daemon.status` for current blockers: a same-ID
retry returns the retained shutdown response, not a fresh assessment.
Even `applied` does not prove the process exited. Force requests cancellation
without waiting for a clean drain.

## CLI

Use `--json` for machine-readable output and `--id` to supply a mutation
ID. Exit 0 can mean accepted. Exit 4 means the outcome is unknown; use
[readback](#mutation-ids) rather than submitting new work.

For a prompted Agent launch or resume, `--wait` follows the linked input
through its turn. For [local branch integration](coordination.md#integrating-agent-branches),
`swarm git integrate --wait` waits for the `git.integrate` command itself.

On ordinary launch and send, `--source` attaches workspace file excerpts.
The prompt, instructions, Owner rules, framing and excerpts share a 64 KiB
UTF-8 budget. Check each file's delivery notice for truncation, redaction
or a reason it was omitted. A queued launch reuses its captured sources;
editing a file after capture does not update the queued input.

Keep the directory returned by `swarm stand up`. Pass it to
`swarm stand down` to stop the private daemon and remove its files. See
[stand settings](configuration.md#private-stand-settings) and the
[update and rollback runbook](../swarm/implementation/operations.md#update-and-rollback-runbook).

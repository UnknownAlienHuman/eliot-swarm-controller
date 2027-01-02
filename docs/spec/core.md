# Core model

[Core](../../crates/eliot-core/src/agent.rs) defines Agents, commands, turns and events.
The [reducer](../../crates/eliot-core/src/reducer.rs) computes state changes without I/O.
Store commits the event and its effects together before the daemon publishes them.
See [state ownership](../swarm/implementation/core.md) and [Store](../swarm/implementation/store.md).

## Identifiers

- An Agent ID (`a` followed by a positive integer) survives a restart or resume.
  The pair `native_scope`, `native_ref` identifies a session in its native store.
- Address a turn or pending request by Agent, generation and `turn_id` or `request_id`.
- Keep command IDs verbatim, including derived IDs such as `<id>/send`.
  Use `command.get` for one command and `command.children` for its expansion.
- Use event `seq` for replay order, not the timestamp. Times are Unix milliseconds.

## Generation fence

A new controlled Agent starts at generation 0. Dispatch starts generation 1;
`resume` opens the retained session in the next generation. Before native I/O,
Store commits the new generation, token and source ownership. A lost reply
does not roll them back. Old requests and events cannot control the new generation.

Reconnecting to a surviving Runtime keeps its generation and can preserve a running
turn. After process loss, an ordinary queued input without an explicit generation
or turn can follow the same native session on resume. A dispatched input follows
[session recovery](#commands-and-narrow-gates).

## External mutation ids

Use a canonical ULID for an external mutation. A retained result is reusable
only for the same principal, method and semantic payload. A mismatch gives
`id_conflict`. Ordinary calls have a seven-day retry window and allow five
minutes of future clock skew. On `id_expired`, check the effect before starting
new work. See [mutation IDs](api.md#mutation-ids).

## Agent

`agent.get` reports the generation, active turn, pending requests and source
states. A private chat has no project and gets its own workspace.

An observed native child has read-only `activity` separate from
its lifecycle state: `unknown` does not mean idle. When its producer generation
ends, Swarm stops the observation (`ended_with_parent`) and interrupts open turns.
`detach` closes an external observer, not the native session.

### Process custody identity

The process namespace depends on Store identity and the canonical data directory.
A copy opened elsewhere gets a new namespace. Each generation keeps its original
binding. The daemon refuses to force-stop a Windows Job in another namespace
(`process_custody_foreign`). See [process custody](monitoring.md#process-identity-and-custody).

Use `interrupt` to end the current turn and `stop` to end the controlled
generation. An unconfirmed interrupt can escalate to a stop. For a failed generation,
`agent.custody.resolve` lets the Owner attest to family exit when Swarm cannot
observe it fully. It does not kill processes or override a known live process.

### States and reducer

A controlled Agent goes from `created` to `starting` on dispatch and to `idle`
on `session.ready`. A turn makes it `busy`; pending requests make it `waiting`.
Resolving or closing the last request returns it to `busy`. Completion clears
the turn's requests and returns the Agent to `idle`.

A turn ends in `success`, `failure` or `interrupted`, independently of the
session. The Agent's terminal states are `stopped`, `failed` and `lost`.
An interrupted turn does not undo work already done. See
[Runtime recovery](../swarm/implementation/runtime.md) and
[restart policy](configuration.md#agent-restart-policy).

### Self-started native turns

A harness can emit `turn.started` with a `native_trigger` and no `command_id`.
Only one turn can run at a time. Sends wait unless the adapter
supports `accepts_send_during_native_turn`. It can bind one send to the busy,
unbound turn via `turn.input_bound`. Later facts then refer to that command.
Until binding, recovery uses the session start command and the exact turn ID.
See [adapter rules](plugin-protocol.md#translation-and-normalization).

## Profile

Launch freezes the resolved profile. Defaults include `control = "self"`,
empty `setup` and `scratch = ["target/", "node_modules/"]`. The requested model
and effort can differ from the effective values reported by the harness.
See [profile configuration](configuration.md#frozen-profile-and-route-binding)
and [routing](../swarm/implementation/routing.md).

## Events and authoritative sources

`source_owners` assigns one publisher per native event family and Agent generation.
Source health, open or closed state and gaps are separate. Store commits a batch
with its cursor and acknowledgement. An exact replay of the last batch returns
the acknowledgement without applying the events again.
See [batch acknowledgement](plugin-protocol.md#commit-acknowledgement)
and [source handoff](plugin-protocol.md#gap-and-handoff).

Rules match the event's captured post-transition `subject`, not the Agent's
current labels. Store derives `cause` from verified command provenance, not
from arbitrary native data. A `turn.notice` reports a condition on the live
turn without changing its state. A `request.resolved` event confirms a specific
reply; `request.closed` removes a pending request without confirming any reply.

## Commands and narrow gates

`accepted`, `queued` and `dispatched` are not final. Check the terminal state:
`applied`, `rejected`, `failed`, `interrupted` or `cancelled`. The meaning of
`applied` depends on the command:

- `launch` or `resume`: the session is ready. With explicit text, follow the
  separate `<id>/send`. Managed starts require a ready [workspace](../swarm/implementation/workspace.md).
- `send`: the input is associated with a turn. Read that turn for the answer.
- Selector parent: expansion succeeded. Read each child for its own outcome.

Text for `launch`, `resume` and `send` is limited to 64 KiB of UTF-8.
Queued sends wait behind an input awaiting association or an active turn,
except for [native binding](#self-started-native-turns). Turn controls and
request replies do not wait in the input queue.

After restart, Swarm replays native events and checks the session. A matching
input is not repeated. A dispatched send still without a turn goes back in the
queue only if the session shows it is missing. A lost reply alone is not proof
of non-delivery. See [command admission](api.md#command-admission).

### Context injection

`inject` targets the current generation. `next_input` prepends context to a send.
`turn_safe_point` uses a native hook and `active_turn` uses direct delivery,
both on the captured turn. `soonest` prefers the hook, then direct delivery,
then the next input. Only `soonest` allows fallback to a later input if in-turn
delivery cannot proceed. Check the outcome for the actual application point.

### Failure location and origin

`where` identifies the failing phase; `origin` identifies the responsible layer.
For example, `plugin.exit` defaults to `harness` unless better evidence exists.
A structured `provider_policy` refusal concerns the request, not route availability.
The Owner can use `swarm why` (`diagnose`) with a command ID, Agent ID or
`agent:turn` to trace retained commands, turns and process exits.
See [diagnosis](api.md#diagnosis).

## Storage

[Store migrations](../../crates/eliot-store/migrations/) define the schema.
Turn results retain their input binding independently of command history.

For [normalized usage](../../crates/eliot-core/src/usage.rs), total tokens equal
uncached input (including cache creation) plus cache reads plus output (including
reasoning). A missing component leaves the total unknown. `usage.summary`
keeps completed turns separate from session totals. For a resumed session,
use the latest reported value per counter and cost unit, not the sum of snapshots.

## Retention

[Retention settings](configuration.md#daemon-and-automation-settings) control
history cleanup. The default event window is 30 days. Current projections
and recovery state survive ordinary event pruning.

- Events expire by age, even below a replay floor advanced by Agent deletion.
  Pending triggers, open source batches and live Task submissions stay protected.
  Task stop, verdict and gate events remain available by sequence.
  A cursor older than the retained history for its filter returns `history_gap`.
- Recent or open commands, running turns and live references protect a command
  tree. The first Owner message of a root or chat survives pruning and archiving.
  If a retained parent has lost children, `command.children` reports `history_gap`.
- Ordinary mutation results stay through the retry window plus clock skew.
  Acknowledged mail expires seven days after reading. Ordinary unread mail stays.
- Once custody and reader drain are settled, exited process rows are removed.
  The OS source records family exit independently of the reader.

See [retention predicates](../../crates/eliot-store/src/retention.rs)
and [event replay](api.md#event-replay).

## Explicit Agent tree presentation and removal

`agent.archive` changes visibility without stopping the tree or freeing resources.
It accepts idle or ended Agents, including `lost`, and external observations in
`unknown` state. Unarchive an Agent before sending it a new message.

**`agent.delete` removes more than history.** Ordinary controlled Agents in the
tree must be stopped or failed. Running turns, pending requests, outstanding
commands or unresolved custody can block deletion.

The daemon checks managed worktrees before cleanup. Depending on harness support,
it deletes or archives Swarm-created sessions and may require
confirmation for a native subtree. It removes managed worktrees, generation
artifacts and private chat folders before deleting Store records. Cleanup can
fail after some of these effects. See [deletion order](../../crates/eliot-daemon/src/router/cleanup/delete.rs).

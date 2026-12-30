# Task controller

Task owns task policy and results; Agent lifecycle owns each Attempt process and its recovery. An Attempt is an ordinary Agent identified by task, role, generation and attempt ID. The controller records domain state and decides what happens after an Agent event; it does not run a parallel process runtime.

## Flow

Direct Tasks start with an executor. Aggregate reports start with a manager who plans children. After checks the reviewer sees the frozen Candidate and the current Owner decisions naming changed files, including their IDs, revisions and words. Reject missing or stale citations and contradictions without a new decision revision.

When automatic recovery stops, the [built-in trigger](config.md#триггеры-расписание-и-события) creates one aggregate repair Task for the recorded wait. Its manager reads the failure, event number, recent Attempts and available failed check output in the original request, then submits a child plan. Attempts get no extra read access.

Acceptance wakes the controller to resume only that wait. A blocked repair or child goes to the Inbox, not another repair. Project managers can use `task.resume`; `task.infra_fixed` is Owner-only. Missing programs are rechecked every five seconds.

An Owner stop pauses the Task as **Stopped by you** and must not schedule another Attempt. Other Agent exits follow the existing recovery and scheduling path. Resume clears the owner pause. Project-manager reassignment changes authorization and routing without replacing or renaming existing Agents; concurrent Tasks keep their own Attempt scope.

Store [checks reading](hooks.md) before accepting or requesting a manager's plan or executor's result. After a failed or interrupted turn, an idle executor continues once unless stopped or another input is pending. A second failure, a lost or refused input with no turn, or a provider limit uses [route fallback and retry deadlines](routing.md).

## Steering

`task.steer` delivers text to the current Attempt. By default it follows chat steer semantics: queue text for the next turn when the harness cannot steer live. `interrupt: true` ends the active turn and sends the text immediately. `task.interrupt` ends the turn without replacement text. Both operations are scoped to the Task revision, generation and Attempt ID; an idle Agent receives steer text as next input.

## Boundaries

Task-specific checks, review, gates and integration stay in the controller. Process exit, harness interaction and recovery stay in the shared Agent lifecycle. Uncertain native effects are read back, not blindly repeated. See [core.md](core.md), [cli-mcp.md](cli-mcp.md) and [automata.md](automata.md) for types, commands and transitions.

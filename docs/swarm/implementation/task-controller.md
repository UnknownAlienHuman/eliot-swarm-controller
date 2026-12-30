# Task controller

Task owns task policy and results; Agent lifecycle owns each Attempt process and its recovery. An Attempt is an ordinary Agent identified by task, role, generation and attempt ID. The controller records domain state and decides what happens after an Agent event; it does not run a parallel process runtime.

## Flow

The controller claims a ready Task, selects its route and launches an executor Agent. A direct Task uses this path immediately. An aggregate Task may first run a manager Agent to propose children. The executor reports completion; the daemon runs checks, a reviewer Agent returns a Verdict, and an accepted Candidate goes to the integrator for publication on fresh main. Task and ordinary chats share Agent launch, Runtime, delivery, usage, recovery and workspace paths.

An Owner stop pauses the Task as **Stopped by you** and must not schedule another Attempt. Other Agent exits follow the existing recovery and scheduling path. Resume clears the owner pause. Project-manager reassignment changes authorization and routing without replacing or renaming existing Agents; concurrent Tasks keep their own Attempt scope.

The [required reading check](hooks.md) runs before accepting executor output and before asking for a missing report. After a failed or interrupted turn, an idle executor continues once unless stopped or another input is pending. A second failure, a lost or refused input with no turn, or a provider limit uses [route fallback and retry deadlines](routing.md).

## Steering

`task.steer` delivers text to the current Attempt. By default it follows chat steer semantics: queue text for the next turn when the harness cannot steer live. `interrupt: true` ends the active turn and sends the text immediately. `task.interrupt` ends the turn without replacement text. Both operations are scoped to the Task revision, generation and Attempt ID; an idle Agent receives steer text as next input.

## Boundaries

Task-specific checks, review, gates and integration stay in the controller. Process exit, harness interaction and recovery stay in the shared Agent lifecycle. Uncertain native effects are read back, not blindly repeated. See [core.md](core.md), [cli-mcp.md](cli-mcp.md) and [automata.md](automata.md) for types, commands and transitions.

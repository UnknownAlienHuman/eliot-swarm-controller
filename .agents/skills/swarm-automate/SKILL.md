---
name: swarm-automate
description: Automate work in Eliot Swarm - durable Tasks with checks and review, routes with failover across models and harnesses, scheduled and event triggers, the workflow definition, waits and wakes for managers. Use when work should run without a human driving each step.
---

# Automate with Eliot Swarm

Managed work is a **Task**. A Task has Attempts; each Attempt runs on a **route**, which is a harness, model and account. The project **workflow** sets the checks, review, merge and gates for those Attempts. **Triggers** create Tasks or messages on a schedule or on events. Desktop can still display historical Agent Goals. Contracts: `docs/swarm/implementation/task-controller.md`, `routing.md`, `config.md`.

Routes, workflow and trigger definitions are Owner-managed TOML. Their edit loop is:

1. Read the accepted definition and its revision with `get`; it prints TOML headed by `# --expected-rev N`.
2. Edit the file.
3. Save it with `--expected-rev`.
4. After a conflict, read again and redo the edit. Never force.

Task definitions are JSON and use the Task's current revision. Task methods have their own caller scopes; inspect `api.help` or `swarm_search` for the current identity rather than treating every operation below as available to an Attempt.

## Tasks

```sh
swarm project list                                  # registered project ids
swarm task create --project <id> --definition task.json
swarm task list
swarm task get --task-id <id> --section detail
swarm task edit --task-id <id> --expected-rev <rev> --definition task.json
swarm task steer <task-id> "text" --expected-rev <rev> --gen <g> --attempt-id <attempt>
swarm task stop --task-id <id> --expected-rev <rev> --reason "pause requested"
swarm task resume --task-id <id> --expected-rev <rev>
swarm task move --task-id <id> --expected-rev <rev> [--route <route-id>]  # Owner only
swarm task cancel --task-id <id> --expected-rev <rev> --reason "no longer needed"
swarm task gate --task-id <id>
swarm task gate-decide --task-id <id> --expected-rev <rev> --gate-id <gate-id>
swarm task infra-fixed --task-id <id> --expected-rev <rev>    # Owner, after repairing the cause
```

These are separate operations, not a sequence to execute on every Task. Use `swarm --id <retained-ulid> task ...` for a mutation and retain its exact request before sending; use the original receipt after a lost reply. A full-definition edit preserves its original expected revision for exact replay.

A minimal `TaskDefinition`. Unknown fields are rejected; the struct is in `crates/eliot-core/src/api/task.rs`.

```json
{
  "project_id": "<registered-project-id>",
  "source_request": "What the owner asked, verbatim",
  "goal": "The result in one sentence",
  "criteria": ["C1: observable acceptance check"],
  "scope": ["crates/eliot-core/**"],
  "kind": "change"
}
```

- **Optional fields.** `constraints`, `required_sources`, `checks` (names of workflow checks), `mode` (`direct` by default, or `aggregate` for a manager that plans subtasks), `review`, and `depends` (Task ids).
- **Kind.** `kind` is `change` or `report`.
- **Project registration.** A project is registered by an owner `[projects.<id>]` entry in the daemon settings. Opening an unregistered checkout gives it only `launch` and `send`.
- **Inside an Attempt.** Use `swarm task note` or `swarm task blocked` for progress and blockers. An executor submits `swarm task done`; reviewer/analyst roles submit `task.verdict`, and the aggregate manager submits `task.plan`.

## Routes and failover

Route reads, edits and qualification are Owner operations. The daemon uses the accepted routes automatically; a worker reports a provider failure instead of running its own replacement loop.

```sh
swarm routes get > routes.toml       # edit, then:
swarm routes edit routes.toml --expected-rev <rev>
swarm routes qualify <route-id>      # after any harness or model change
swarm routes qualification           # why a route is refused
```

```toml
[account.acct-1]
max_live = 2
reserve = 1

[[route]]
id = "codex-main"
harness = "codex"
model = "<exact model id>"
family = "openai"
account = "acct-1"
priority = 1
# fallback = ["claude-main"]  # enable only when that route is also defined and qualified
price = "unknown"
verified_version = "<harness version that qualified>"
```

- **Failover.** A confirmed provider restriction or an Owner move without a route selects the next eligible profile in the Task class. A named move requests one Project-allowed route. The new executor receives the previous branch tip after the writer stops. Check `task get` for the new generation or a wait.
- **Model ids.** Take them from `swarm models`. Never guess one.
- **After a harness update,** run `routes qualify` again.

## Triggers

A trigger fires on a 5-field cron expression with an IANA time zone, or on a committed event. Its action creates a Task (inline `definition`) or sends a message.

```sh
swarm triggers get
swarm triggers edit triggers.toml --expected-rev <rev>   # or --inline '<toml>'
```

```toml
[[trigger]]
id = "nightly-audit"
[trigger.cron]
expression = "0 3 * * *"
timezone = "UTC"
[trigger.action]
kind = "message"           # or kind = "task" plus a [trigger.action.definition] table with TaskDefinition fields
to = "<agent id>"
text = "Run the nightly audit"
```

- **Event triggers.** Use `[trigger.on_event]` with `kind` and a `filter` over `source`, `agent`, `generation`, `subject.project`, `subject.harness`, `subject.profile`, `subject.state`, `subject.workspace`, `cause.command_id`, `cause.rule`, `cause.depth` or scalar `data.<name>` fields. Match the committed event shape.
- **Repeats and failures.** Retrying the same firing reuses its ID; a new scheduled occurrence is new work. A permanent failure disables only that revision and notifies the owner.

## Workflow

`swarm workflow get`, then `swarm workflow edit workflow.toml --expected-rev <rev>`. The tables are `checks`, `external_ci`, `review`, `plan`, `merge`, `gate` and `limits`:

```toml
[checks.rust]
run = "/opt/swarm-tools/swarm-dev project-check --build"
gate = "merge"
artifact = "subject.commit"

[review]
enabled = true
independence = "prefer"

[merge]
mode = "squash"
```

Replace the example path with the absolute path of the approved standalone dev binary built from the intended revision (on Windows, the native `.exe`). The Task check runner supplies `ELIOT_TASK_BASE`; an ad-hoc invocation passes the base explicitly. See [Build support](../../../build/README.md) for the Task and integration output roots. Configure only the checks required by the project's current validation policy.

## Manager patterns

- **Aggregate Task.** Its manager Attempt submits `task.plan`; the controller admits child Tasks and schedules their Attempts. `child.run` is an ordinary Agent method, not a second Task scheduler.
- **Ordinary Agent children.** Use the bundled `eliot-swarm` skill. For independent writes, request `worktree: ""` through `child.run`, or `swarm launch --parent <agent> --worktree`. Swarm creates the branch and worktree. Completion wakes report results.
- **Known work.** `swarm wait --all --command <id-1> --command <id-2>` waits for both commands. Use `--any` instead of `--all` for the first result, or `swarm wait --turn <agent/generation/turn-id>` for an exact turn. An ordinary Agent can schedule `swarm wake --file <path>` and end its turn to receive the later completion.
- **Explicit Agent handoff.** `swarm handoff` targets an existing Agent; `swarm switch` replaces a session in the same worktree; `swarm configure` changes model/effort from the next turn. These commands do not replace automatic Task routing.
- **Shared contracts.** Coordinate intentional shared-file work through mail and advisory claims. Task scope remains enforced independently; separate worktrees are the default choice for parallel writing examples.

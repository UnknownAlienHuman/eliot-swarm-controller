---
name: swarm-automate
description: Automate work in Eliot Swarm - durable Tasks with checks and review, routes with failover across models and harnesses, scheduled and event triggers, the workflow definition, waits and wakes for managers. Use when work should run without a human driving each step.
---

# Automate with Eliot Swarm

Managed work is a **Task**. A Task has Attempts; each Attempt runs on a **route**, which is a harness, model and account. The project **workflow** sets the checks, review, merge and gates for those Attempts. **Triggers** create Tasks or messages on a schedule or on events. The legacy Agent Goal driver is retired: `swarm goal` only replays old receipts. Contracts: `docs/swarm/implementation/task-controller.md`, `routing.md`, `config.md`.

Every definition edit follows the same loop:

1. Read the accepted definition and its revision with `get`; it prints TOML headed by `# --expected-rev N`.
2. Edit the file.
3. Save it with `--expected-rev`.
4. After a conflict, read again and redo the edit. Never force.

## Tasks

```sh
swarm project list                                  # registered project ids
swarm task create --project <id> --definition task.json
swarm task list; swarm task get --task-id <id> [--section detail]
swarm task edit --task-id <id> --expected-rev <rev> --definition task.json
swarm task steer <task-id> "text" --expected-rev <rev> --gen <g> --attempt-id <attempt>
swarm task stop|resume|cancel --task-id <id> --expected-rev <rev> [--reason "..."]
swarm task gate --task-id <id>; swarm task gate-decide ...    # owner gates
swarm task infra-fixed --task-id <id> --expected-rev <rev>    # after repairing a held cause
```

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
- **Inside an Attempt.** The worker Agent reports with `swarm task note`, `swarm task blocked` and `swarm task done`.

## Routes and failover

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
fallback = ["claude-main"]   # explicit, owner-approved, no cycles
price = "unknown"
verified_version = "<harness version that qualified>"
```

- **Failover.** A provider refusal or a spent quota moves work along `fallback` and `priority`. Unknown quota is not zero quota.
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

- **Event triggers.** Use `[trigger.on_event]` with `kind` and a `filter` over `source`, `agent`, `generation`, `subject.*`, `cause.*` and `data.<name>`. Match the shapes of `swarm events` output.
- **Repeats and failures.** A repeated firing reuses its id and never duplicates a Task. A permanent failure disables only that revision and notifies the owner.

## Workflow

`swarm workflow get`, then `swarm workflow edit workflow.toml --expected-rev <rev>`. The tables are `checks`, `external_ci`, `review`, `plan`, `merge`, `gate` and `limits`:

```toml
[checks.rust]
run = "python -I build/check.py"
gate = "merge"
artifact = "subject.commit"

[review]
enabled = true
independence = "prefer"

[merge]
mode = "squash"
```

## Manager patterns

- **Children.** Delegate with `child.run` over MCP, or with `swarm launch --parent`. Results wake you; do not poll.
- **Waiting on known work.**
  - `swarm wait --all|--any <command-id>... | --turn <agent/gen/turn>` waits on commands or turns you already know.
  - `swarm wake --file <path>` schedules your own next input for when a file appears in your worktree. End your turn after it.
- **Moving work.**
  - `swarm handoff` moves work to an existing Agent.
  - `swarm switch` moves it to a fresh session on another profile, in the same worktree.
  - `swarm configure` changes the model or effort from the next turn.
- **Several Agents in one area.** Coordinate through mail, claims and shared variables (the `eliot-swarm` skill). Agree on shared contracts by mail before you commit.

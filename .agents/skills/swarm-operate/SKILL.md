---
name: swarm-operate
description: Run Eliot Swarm day to day - pick the identity and data directory, launch models on any harness, talk to and steer Agents, read results, watch the fleet, keep disk and quotas healthy. Use when you start, drive or supervise Agents through the swarm CLI.
---

# Operate Eliot Swarm

`swarm` is the CLI of a local daemon that runs coding-agent sessions (Codex, Claude Code, Muse, OpenCode, Antigravity). Inside a Swarm session, prefer the MCP tools `swarm_search` and `swarm_run`; the bundled `eliot-swarm` skill covers mail, children and claims. This skill covers the CLI and running the fleet.

## Identity and data directory

- `swarm identity` tells you who you are. Inside a Swarm session you are an Agent: `ELIOT_AGENT_ID` and the token are inherited, and owner-only commands are refused. Ask the owner, through mail or the inbox, with the resource and the reason. Never read or copy `owner.token` or any harness credential file.
- The data directory is `--data-dir`, else `ELIOT_HOME`, else the platform default (`%LOCALAPPDATA%\Eliot` on Windows, `$XDG_DATA_HOME/eliot` or `~/.local/share/eliot` elsewhere). A production install may use another directory. Read it from your environment (`ELIOT_HOME`) instead of guessing.
- Exit codes:

  | Code | Meaning |
  |---|---|
  | 0 | Success or accepted |
  | 1 | Failed |
  | 2 | Invalid input |
  | 3 | Rejected before any effect |
  | 4 | Unknown outcome |
  | 5 | Wait expired |
  | 6 | Pending |
  | 7 | Interrupted |

  After exit 4, read back the same `--id`. Never repeat the mutation.
- Add `--json` to every command whose output you parse.

## Launch models

```sh
swarm harnesses                                  # installed versions
swarm models --query <text>                      # unified catalogue; or: swarm models --harness codex
swarm quota --harness <h>                        # provider allowance, when the provider reports it
swarm launch --profile <name> --worktree -- "task text"               # named profile, managed worktree
swarm launch --harness codex --model <id> --effort high --access full \
  --workspace <dir> --no-policy "<reason>" --text-file prompt.md     # owner ad-hoc launch
swarm launch --parent <agent> --text-file prompt.md                  # child of an Agent
```

- **Access.** `--access ask` routes every approval to the owner. Use `full` for unattended work in a worktree you own.
- **Project policy.** Launches inside a registered project become Tasks under its policy. `--no-policy "<reason>"` makes a plain Agent and records the reason.
- **Inputs.** `--source <path>` delivers a file with its digest. `--wait` blocks until the outcome.
- **Credentials.** Harnesses use their own native login. Swarm never asks for keys. A missing login surfaces as the harness's own error; the owner signs in.
- **Local models.** A local model runs through a harness's local provider (an OpenCode `local_provider` profile). The owner extension `swarm extension run local -- status|up|down|doctor|check|harness opencode` manages a Basalt server ([extensions/local-model](../../../extensions/local-model/README.md)). On a refused connection, 503 or cut stream from a local route, run `doctor` and report its verdict instead of retrying blindly; do not restart a shared server unless your task says so.

## Drive Agents

```sh
swarm send <agent> --text-file msg.md            # queued input for the next turn
swarm steer <agent> "text"                       # into the active turn
swarm inject <agent> --point soonest "context"   # also: next_input, turn_safe_point, active_turn
swarm interrupt <agent>                          # stop the current turn
swarm resume <agent> --text-file msg.md          # wake a retained native session
swarm configure <agent> --model <id> --effort <e>  # takes effect from the next turn
swarm stop <agent>                               # end the session; the worktree stays
swarm answer|approve|deny <agent> --request <id> ...   # unblock a native prompt (see swarm-repair)
```

Write prompts and messages to Agents in English. Each prompt says:

- the goal and why it is needed;
- the files to read first;
- what done looks like;
- that the Agent commits on its own branch.

## Read state

```sh
swarm ls --json --limit 40              # filters: --state, --project, --harness, --parent
swarm top                               # summaries with cached observations
swarm show <agent> --json
swarm result <agent> --turn-id <turn>   # exact turn; --limit, --before page backwards
swarm watch [<agent>]                   # follow new events; --after <seq> replays
swarm git-status <agent>; swarm diff <agent>; swarm patch-digest <agent>
swarm usage <agent>; swarm heavy
```

## Supervise a fleet

- **Watch, don't poll.** Keep one watcher on `swarm watch` or on a periodic `swarm ls --json`. Act on Agents that become `idle`, `waiting`, `failed` or `lost`, and on queued input that never starts. After any gap, list `--state idle` and read each Agent's last turn. Idle Agents waste capacity.
- **Check reports.** Verify an Agent's report against Git (`git-status`, `diff`, commits) and against a run before you tell anyone it is done.
- **Quota.** When a provider's quota runs out, move the work to another route or harness. Do not throttle it with counters or timers.
- **Finished trees.** Stop or archive them (`swarm archive <agent>`).
- **Disk.**
  - Free it with `swarm cleanup plan --scope all` and then `swarm cleanup apply`.
  - Remove a terminal Agent's clean worktree with `swarm worktree remove <agent>`. Its branch is kept.

## Housekeeping rules

- Remove only files and processes you created. Stands you raise are torn down in the same turn.
- Register any long-lived directory you own with `swarm artifact register` under `ELIOT_ARTIFACT_ROOT`.
- Start nothing outside the daemon with a visible window. `swarm-repair` has the hidden-launch recipe.
- Building, testing and releasing: `swarm-build-test`. Tasks, routes, triggers and workflows: `swarm-automate`. Breakage: `swarm-repair`.

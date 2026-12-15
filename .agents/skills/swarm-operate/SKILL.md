---
name: swarm-operate
description: Run Eliot Swarm day to day - identify the caller and data directory, launch models, talk to and steer Agents, read results and supervise the fleet. Use when you operate Agents through the swarm CLI.
---

# Operate Eliot Swarm

`swarm` is the CLI of a local daemon that runs coding-agent sessions (Codex, Claude Code, Muse, OpenCode, Antigravity). Inside a Swarm session, prefer the MCP tools `swarm_search` and `swarm_run`; the bundled `eliot-swarm` skill covers mail, children and claims. This skill covers the CLI and running the fleet.

## Identity and data directory

- `swarm identity` tells you the inherited principal and scope: an ordinary Agent, a Task Attempt, or the Owner. Use methods visible to that identity. An Owner-only refusal needs an Owner action with the resource and reason; switching transports does not change the caller.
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

  Retain the mutation ID and exact arguments before sending. After exit 4, read the original receipt or native outcome. If the method supports exact replay, use the same ID and payload to recover its receipt. A new ID creates a new operation; a lost reply does not justify repeating the effect.
- Add `--json` to every command whose output you parse.

## Launch models

```sh
swarm harnesses                                  # installed versions
swarm models --query <text>                      # unified catalogue; or: swarm models --harness codex
swarm quota --harness <h>                        # provider allowance, when the provider reports it
swarm launch --profile <name> --worktree -- "task text"               # named profile, managed worktree
swarm launch --harness codex --model <id> --effort high --access full \
  --workspace <dir> --no-policy "<reason>" --text-file prompt.md     # owner ad-hoc launch
swarm launch --parent <agent> --worktree --text-file prompt.md       # writing child, separate managed worktree
```

- **Access.** `--access ask` routes every approval to the owner. Use `full` for unattended work in a worktree you own.
- **Project policy.** Owner CLI launches inside a registered project enter its Task policy unless an explicit plain-Agent mode applies. `--no-policy "<reason>"` makes a plain Agent and records the reason. Ordinary Agent children inherit the parent's workspace unless a worktree is requested; use `--worktree` for parallel writers.
- **Inputs.** `--source <path>` delivers a file with its digest. `--wait` blocks until the outcome.
- **Credentials.** Harnesses use their native login or an explicitly configured API key. A missing login is resolved through that harness's normal sign-in flow.
- **Local models.** OpenCode uses a `local_provider` profile. The Owner can run `swarm extension run local -- doctor` for Basalt diagnostics ([setup and commands](../../../extensions/local-model/README.md)); `extension run` rejects Agent and Task contexts. Agents report the route and native failure through their normal work channel. The extension's `check` probes the model API directly; it does not qualify a harness route. Server lifecycle belongs to the Owner's service, separately from Agent lifecycle.

## Drive Agents

```sh
swarm send <agent> --text-file msg.md            # queued input for the next turn
swarm steer <agent> "text"                       # into the active turn
swarm inject <agent> --point soonest "context"   # also: next_input, turn_safe_point, active_turn
swarm interrupt <agent>                          # stop the current turn
swarm resume <agent> --text-file msg.md          # wake a retained native session
swarm configure <agent> --model <id> --effort <e>  # takes effect from the next turn
swarm stop <agent>                               # end the session; the worktree stays
```

For native prompts, use the matching `answer`, `approve` or `deny` command described in `swarm-repair`.

A work prompt states:

- the goal and why it is needed;
- the relevant starting files, when known;
- what done looks like;
- the branch and commit expectation when code changes are requested.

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

- **Observe once.** Use `swarm watch` for ongoing work and a state read after reconnect. Read the exact turn before acting on `idle`, `waiting`, `failed` or `lost`; idle can mean completed work or a deliberate wait. Use `swarm wait` for exact child command or turn outcomes.
- **Check reports.** Verify code claims against Git (`git-status`, `diff`, commits). Run a focused check when needed to support a runtime claim, within the current validation policy. A report-only task does not require an unrelated product run.
- **Quota.** Read the current hold and route state. Swarm owns automatic fallback and provider probes; let that path settle. Change policy or use an explicit handoff only when the existing route cannot continue. Preserve unresolved native effects for readback.
- **Finished trees.** Stop completed sessions; the Owner may archive them with `swarm archive <agent>`.
- **Disk.**
  - As Owner, read `swarm cleanup plan --scope all`, then apply the returned plan with `swarm cleanup apply <plan-id>`.
  - Remove a terminal Agent's clean worktree with `swarm worktree remove <agent>`. Its branch is kept.

## Housekeeping rules

- Remove only files and processes you created. Stands you raise are torn down in the same turn.
- Register any long-lived directory you own with `swarm artifact register` under `ELIOT_ARTIFACT_ROOT`.
- Start nothing outside the daemon with a visible window. `swarm-repair` has the hidden-launch recipe.
- Building, testing and releasing: `swarm-build-test`. Tasks, routes, triggers and workflows: `swarm-automate`. Breakage: `swarm-repair`.

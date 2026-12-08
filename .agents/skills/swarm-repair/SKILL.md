---
name: swarm-repair
description: Diagnose and fix a broken Eliot Swarm installation - daemon down, failed update or rollback, lost or stuck Agents, held Tasks, provider quota holds, disk full, popping console windows, broken MCP port. Use when Swarm or an Agent misbehaves.
---

# Diagnose and repair Eliot Swarm

Fix the cause. Do not add limits, bans or timers to Agents. Before you name a cause, read the authoritative field: the Store record, the event or the native state. An error message alone is not enough. When the second attempt to fix one defect fails, stop. Make one distinguishing observation, then record the negative result in `docs/swarm/STATUS.md` (AGENTS.md rule 9).

## Triage, read-only

```sh
swarm status --json                 # daemon state without starting one
swarm doctor                        # harness self-checks, missing executables
swarm harnesses                     # installed harness versions
swarm ls --state idle               # also: --state waiting|lost|failed
swarm show <agent> --json           # state, active turn, pending requests
swarm result <agent> --turn-id <t>  # exact turn; plain `result` may return an older one
swarm why <cmd|agent|agent:turn>    # where a command, Agent or turn failed (owner)
swarm events --after <seq> --limit 100
swarm provider holds --json
swarm routes qualification
```

The daemon log is `<data-dir>/logs/daemon.log`. The update decision records are `<data-dir>/update-health-<id>.json`.

## Symptoms and fixes

| Symptom | Fix |
|---|---|
| CLI cannot reach the daemon | Check `swarm status`. Start `swarm --data-dir <data-dir> daemon` from outside any Swarm Job; if you are an Agent, use a hidden launch (below). A held `daemon.lock` means a daemon is alive: `daemon.json` gives its PID. |
| `daemon update` ends in a state other than `ready` or an acceptable `partial` | Follow "Update and rollback runbook" in `docs/swarm/implementation/operations.md`. Never delete `.eliot.db.update-*.tmp`, `control-backup-*.json`, journals or `*.quarantine` markers. |
| The candidate exits at once when started by the updater | It may refuse to run inside the daemon's Job. Start the previous binary with a hidden launch and read `daemon.log`. |
| An Agent waits on a native question or approval | `swarm show` gives the request id. `swarm answer <agent> --request <id> --answers-file a.json`, where the file is `{"<question-id>":{"answers":["..."]}}`. Or `swarm approve <agent> --request <id> --choice <choice-id>`, or `swarm deny`. |
| A turn is stuck in `unknown` | Check the native session first. Then `swarm turn resolve <agent> --generation <g> --turn-id <t> --status completed\|failed\|interrupted --reason "..."` (owner). |
| An Agent is `lost` and `resume` is refused | Read `swarm why <agent>`. Start a fresh Agent on the same worktree; the work lives in Git. Its first prompt starts with `Handoff brief:` and asks it to read `git status` and `git diff`. |
| A Task is held for infrastructure | Repair the cause, then `swarm task infra-fixed --task-id <id> --expected-rev <rev>`. Read the revision from `swarm task get`. |
| A provider quota or hold | Holds keep probing and clear themselves after the provider resets. Work fails over through the route order. `swarm provider clear-hold <scope> --corrective-evidence credentials_updated\|configuration_updated\|owner_verified` is for the owner only, after a real fix. |
| A route is refused after a harness update | `swarm routes qualify <route>`. Each Codex release installs into its own directory, so running Agents are not disturbed. |
| A Codex update fails in Git Bash ("Cannot connect to C:") | GNU `tar` misreads the drive letter. Run the installer from PowerShell, which uses `tar.exe`. Updating a harness needs the owner's yes. |
| Disk full | `swarm cleanup plan --scope all`, then `swarm cleanup apply <plan-id> [--artifact <id>]...` or `swarm cleanup apply-all --scope all`. Cleanup also deletes native sessions of ended Agents. Find heavy processes with `swarm heavy`. Offline Store compaction (`swarm store compact`) needs the daemon stopped. Usual causes are worktree `target/` directories; Agents should build under `ELIOT_ARTIFACT_ROOT`. |
| Agents lose the Swarm MCP URL after a restart | `<data-dir>/agent-mcp-port` must have a protected owner-only ACL. Copy it from `daemon.json` (`Set-Acl -AclObject (Get-Acl <data-dir>\daemon.json)`), and write the port with no trailing newline. |
| Console windows keep popping up | A process outside the daemon starts consoles visibly. Sample new processes and look for `cmd.exe` or `OpenConsole.exe` whose parent is `WmiPrvSE.exe`; a headless `conhost.exe` is normal. Fix the launcher: use a hidden launch. |
| The CLI refuses a path under `AppData` and names an MSIX package | Your shell runs inside a packaged app whose `%LOCALAPPDATA%` writes are redirected. Use a data or stand directory outside `AppData`, or a hidden WMI launch. |
| A successor Agent gets `not_allowed` on its predecessor's mail | Ask the senders to resend to the new Agent id. |
| CLI calls act as the wrong principal | You inherited `ELIOT_AGENT_ID` and `ELIOT_AGENT_TOKEN`. Remove them for stand calls. Never read owner credentials. |

## Hidden launch outside the daemon's Job (Windows)

Use this for `daemon update`, restarting a daemon or stand, or any process that must outlive your session:

```powershell
$si = New-CimInstance -ClassName Win32_ProcessStartup -ClientOnly -Property @{ShowWindow=[uint16]0}
Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{
  CommandLine = 'cmd.exe /c ""<exe>" <args> > "<out-file>" 2>&1"'; ProcessStartupInformation = $si }
```

`ReturnValue` 0 means the process started. WMI returns 21 if you add `CreateFlags = 0x08000000` (`CREATE_NO_WINDOW`), so pass `ShowWindow = 0` alone: it gives a hidden console and no terminal window. With `Start-Process`, use `-WindowStyle Hidden`. Poll for the output file to finish, then read it.

## After the repair

1. Confirm the fix by a run: `swarm status`, the Agent answers, the Task moves.
2. Record a new failure mode in the matching `docs/swarm` contract or in `STATUS.md`.
3. When the cause is in code, open an issue or a PR.

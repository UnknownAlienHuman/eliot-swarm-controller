---
name: swarm-repair
description: Diagnose and fix a broken Eliot Swarm installation - daemon down, failed update or rollback, lost or stuck Agents, held Tasks, provider quota holds, disk full, popping console windows, broken MCP port. Use when Swarm or an Agent misbehaves.
---

# Diagnose and repair Eliot Swarm

Fix the cause using the Store record, event or native state. Avoid arbitrary retry caps; a provider retry time or a bounded control-operation deadline serves a different purpose. When the second attempted fix of one defect fails, make one distinguishing observation before changing more code, then record the negative result in `docs/swarm/STATUS.md` (AGENTS.md rule 9).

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
| CLI cannot reach the daemon | Check `swarm status` against the intended data directory. Start `swarm --data-dir <data-dir> daemon` from outside any Swarm Job, using a hidden launch on Windows. The existence of `daemon.lock` or a PID in `daemon.json` alone does not prove a live daemon; use status and the actual lock/process result. |
| `daemon update` ends in a state other than `ready` or an acceptable `partial` | Follow "Update and rollback runbook" in `docs/swarm/implementation/operations.md`. Never delete `.eliot.db.update-*.tmp`, `control-backup-*.json`, journals or `*.quarantine` markers. |
| The candidate exits at once when started by the updater | It may refuse to run inside the daemon's Job. Start the previous binary with a hidden launch and read `daemon.log`. |
| An Agent waits on a native question or approval | `swarm show` gives the request id. `swarm answer <agent> --request <id> --answers-file a.json`, where the file is `{"<question-id>":{"answers":["..."]}}`. Or `swarm approve <agent> --request <id> --choice <choice-id>`, or `swarm deny <agent> --request <id>`. |
| A turn is stuck in `unknown` | Check the native session first. The Owner records the observed outcome, for example `swarm turn resolve <agent> --generation <g> --turn-id <t> --status completed --reason "native readback confirms completion"`. Other outcome values are `failed` and `interrupted`. |
| An Agent is `lost` and `resume` is refused | Read `swarm why <agent>` and the retained native/custody state. `lost` can include `orphan_possible`, so it does not prove the old writer exited. Reuse the worktree only after writer release is established. If another worker is needed sooner, request a separate managed worktree and hand off the known commits and unresolved work. Start its prompt with `Handoff brief:`. |
| A Task is held for infrastructure | Repair the cause; the Owner then calls `swarm task infra-fixed --task-id <id> --expected-rev <rev>`. Read the revision from `swarm task get`. |
| A provider quota or hold | Eligible holds keep probing; successful evidence clears them and accepted routes govern failover. An unresolved probe outcome still needs readback. After an actual Owner-verified fix, use `swarm provider clear-hold <scope> --corrective-evidence owner_verified`; the other evidence values are `credentials_updated` and `configuration_updated`. |
| A route is refused after a harness update | As Owner, run `swarm routes qualify <route>`. Each Codex release installs into its own directory, so running Agents keep their version. |
| A Codex update fails in Git Bash ("Cannot connect to C:") | GNU `tar` misreads the drive letter. For an authorized update, use PowerShell and Windows `tar.exe`. |
| Disk full | As Owner, read `swarm cleanup plan --scope all`, then `swarm cleanup apply <plan-id>` with selected `--artifact <id>` values if needed, or use the explicit `swarm cleanup apply-all --scope all`. Eligible ended-Agent cleanup includes native session deletion on supporting harnesses. Find heavy processes with `swarm heavy`. Offline Store compaction (`swarm store compact`) needs the daemon stopped. Keep Cargo builds in the inherited `CARGO_TARGET_DIR`, normally `<workspace>/target`. |
| Agent MCP startup reports an ACL error for `agent-mcp-port` | On Windows, restore the protected ACL from the same data directory: `Set-Acl -Path '<data-dir>\agent-mcp-port' -AclObject (Get-Acl -LiteralPath '<data-dir>\daemon.json')`. Preserve the recorded port; an unrelated connection error does not establish an ACL defect. |
| Console windows keep popping up | A process outside the daemon starts consoles visibly. Sample new processes and look for `cmd.exe` or `OpenConsole.exe` whose parent is `WmiPrvSE.exe`; a headless `conhost.exe` is normal. Fix the launcher: use a hidden launch. |
| The CLI refuses a path under `AppData` and names an MSIX package | Your shell runs inside a packaged app whose `%LOCALAPPDATA%` writes are redirected. Use a data or stand directory outside `AppData`, or a hidden WMI launch. |
| A successor Agent gets `not_allowed` on its predecessor's mail | Ask the senders to resend to the new Agent id. |
| CLI calls act as the wrong principal | Read `swarm identity` and check the target data directory. Production Agent/Attempt calls keep their inherited binding. A private stand uses a separate Owner context for its whole lifecycle; see `swarm-build-test`. |

## Hidden launch outside the daemon's Job (Windows)

Use this for `daemon update`, restarting a daemon or stand, or any process that must outlive your session:

```powershell
$si = New-CimInstance -ClassName Win32_ProcessStartup -ClientOnly -Property @{ShowWindow=[uint16]0}
Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{
  CommandLine = 'cmd.exe /c ""<exe>" <args> > "<out-file>" 2>&1"'; ProcessStartupInformation = $si }
```

`ReturnValue` 0 means the process was created, not that Swarm is ready. WMI returns 21 if you add `CreateFlags = 0x08000000` (`CREATE_NO_WINDOW`), so pass `ShowWindow = 0` alone. With `Start-Process`, use `-WindowStyle Hidden`. For a foreground daemon, wait for `swarm status` readiness and read its log; its output file stays open while it serves. For a one-shot updater, inspect process completion and the structured update decision.

## After the repair

1. Confirm the affected operation: daemon readiness, the exact Agent turn or the Task transition. Distinguish source review from a runtime result; follow the current validation policy in `AGENTS.md` for code changes.
2. Record a new failure mode in the matching `docs/swarm` contract or in `STATUS.md`.
3. When the cause is in code, open an issue or a PR.

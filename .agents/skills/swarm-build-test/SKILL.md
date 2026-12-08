---
name: swarm-build-test
description: Build, check and ship Eliot Swarm from this repository - project check, clippy, ratchet, code-map, private live-proof stands, release build, rehearsal and production rollout. Use when you change code here or prepare a release.
---

# Build, check and ship Eliot Swarm

Work rules live in `AGENTS.md`: one item, one branch and one PR; vertical slices; no new tests until the owner says so. This skill gives the commands to run.

## Toolchain

- `rust-toolchain.toml` pins Rust. `rustup` installs it on the first `cargo` call.
- Repo tools need Python 3.9 or newer. Run them isolated: `python -I` on Windows, `python3 -I` elsewhere.
- As a Swarm Agent, build into your artifact root: `CARGO_TARGET_DIR=$ELIOT_ARTIFACT_ROOT/target`. A parent `.cargo/config.toml` can redirect `target-dir`. Read the real path from `cargo metadata --format-version 1 --no-deps` (`target_directory`).

## Checks before a PR

| Change | Run |
|---|---|
| Rust | `python -I build/check.py origin/main`. It runs fmt, then build and `clippy -D warnings` for each touched package. |
| Docs under `docs/swarm`, architecture, dependencies | `python -I docs/swarm/tools/ratchet.py` |
| A `.rs` file added or removed | Give it a fate in `docs/swarm/code-map.toml`. Before a backlog stage, run `python -I docs/swarm/tools/codemap.py --open-stage N`. |
| Windows-specific code | Run clippy on Windows. |
| Linux-specific code | Run clippy in Docker (see below). |

- **Merge gate.** On the merge result, run `cargo build --locked --workspace --all-targets` and the ratchet. `cargo check` is not enough: it once passed merged code that `cargo build` rejected with E0080 (a const-evaluation error).
- **Ratchet false failure.** The ratchet can report a removed `max_cycle` threshold on a branch that never touched `ratchet.toml`. That means `main` gained the threshold after your base. Update from `origin/main` (merge if the branch is already pushed) and rerun. Never edit `ratchet.toml` to pass.
- **The PR body.** List the checks you actually ran, separately from what you only read. Add a `Contracts` section when a shared contract changes.

## Linux clippy in Docker

Use the `build` stage of `docker/Dockerfile`; `docker/README.md` has the image notes. Copy the worktree in with `tar -xf - --touch`. A copy that keeps host mtimes looks older than the warm `/target` fingerprints. Cargo then skips `eliot-daemon` and still prints `Finished`. Because `eliot-daemon` has a build script, it shows as `Compiling`, not `Checking`. Remove your container and volume afterwards.

## Private stand: proof on a real binary

```sh
env -u ELIOT_AGENT_ID -u ELIOT_AGENT_TOKEN \
  swarm stand up --root <fresh-dir> --settings <settings.toml> --profile <name> [--binary <swarm>] [--ttl 24h]
swarm --data-dir <fresh-dir> launch --profile <name> --chat "prompt"   # needs no project or routes
swarm --data-dir <fresh-dir> show <agent> --json
swarm stand down <fresh-dir>          # also: stand list, stand prune
```

- **Inherited Agent variables.** Remove `ELIOT_AGENT_*` first. Otherwise the CLI acts as your Agent, not as the stand owner.
- **Where the root goes.** Never under the production data directory. On Windows it also cannot be under `%LOCALAPPDATA%` when your shell runs inside an MSIX-packaged app: the CLI refuses with `not_allowed` and names the package. Pick another directory, or start the command through a hidden WMI launch (see `swarm-repair`).
- **Restarting the stand daemon.** Inside a Swarm session (a Windows Job), `swarm daemon` refuses with `process_nested_job`. Restart it the way `stand up` does: a hidden WMI launch of `swarm --data-dir <stand> daemon --foreground`.
- **`stand down` fails with `busy: ... conflicting Windows handle`.** Stop only the processes whose command line names the stand directory, then rerun.
- **Clean up in the same turn.** Tear stands down and remove only your own files and processes. Keep long-lived evidence under `ELIOT_ARTIFACT_ROOT`.

## Release build

```sh
git fetch origin && git checkout --detach origin/main
cargo build --release --locked -p eliot --bin swarm
<target-dir>/release/swarm --version     # must end with +g<first 8 hex of HEAD>
```

If the version shows another commit, you are reading a stale target directory. Copy the binary to a versioned name such as `swarm-<sha8>` in a release folder outside the data directory, because the running daemon locks its own image.

## Rollout to production (owner approval required)

1. **Store dry run.** Make a consistent copy of `<data-dir>/eliot.db` (SQLite backup while the daemon runs). Run `<candidate> --operator-check-store <copy>`. Exit 0 means the copy migrated and read back.
2. **Rehearsal.** When the release touches startup, update or rollback, migration, Runtime adoption or process custody, run a real `daemon update` on a stand first: from the current production binary to the candidate.
3. **Update.** Start it outside any Swarm Job, hidden, with output captured to a file:
   `swarm --data-dir <data-dir> daemon update <candidate> --wait-seconds 300 --interrupt-on-deadline --json`
4. **Read `state`.**
   - `ready`: done.
   - `partial`: the new daemon serves, but readiness is uncertain. It is acceptable when `startup_health` lists only refusals for old ended Agents.
   - Anything else: follow the runbook in `docs/swarm/implementation/operations.md` ("Update and rollback runbook").
5. **Verify.**
   - `swarm status`: the new version and PID.
   - The Agent MCP port is unchanged.
   - Idle Agents still answer.
6. **Release files.** Keep the deployed binary and one previous binary for rollback. Delete older ones.

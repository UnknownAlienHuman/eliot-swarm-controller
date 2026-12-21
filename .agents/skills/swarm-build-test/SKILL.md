---
name: swarm-build-test
description: Build, check and ship Eliot Swarm from this repository - project check, clippy, ratchet, code-map, private live-proof stands, release build, rehearsal and production rollout. Use when you change code here or prepare a release.
---

# Build, check and ship Eliot Swarm

Work rules live in `AGENTS.md`: one item, one branch and one PR; vertical slices; no new tests until the owner says so. This skill gives the commands to run.

## Toolchain

- `rust-toolchain.toml` pins Rust. `rustup` installs it on the first `cargo` call.
- Tasks and ordinary Agents should keep the inherited `CARGO_TARGET_DIR`. It defaults to `<workspace>/target`, where Cargo locks concurrent builds and reuses previous output. Verify `target_directory` with `cargo metadata --format-version 1 --no-deps`. Keep retained evidence under `ELIOT_ARTIFACT_ROOT` when available.

## Checks before a PR

| Change | Run |
|---|---|
| Rust | `cargo fmt --check`, then `cargo clippy --locked -p <changed-package> --all-targets -- -D warnings`. |
| Docs under `docs/swarm`, architecture, dependencies | `cargo run --locked --release -p swarm-dev -- ratchet` |
| A `.rs` file added or removed | Give it a fate in `docs/swarm/code-map.toml`. Before a backlog stage, run `cargo run --locked --release -p swarm-dev -- codemap --open-stage N`. |
| Windows-specific code | Run clippy on Windows. |

- **Keep the current gate.** `AGENTS.md` requires proportional checks and defers new tests and full runtime qualification until the Owner enables them. This skill adds no full-workspace build or live-harness requirement to every PR. `cargo run --locked -p swarm-dev -- project-check --build origin/main` is available when the wider changed-package build is needed; it runs fmt, build and strict Clippy.
- **Ratchet false failure.** The ratchet can report a removed `max_cycle` threshold on a branch that never touched `ratchet.toml`. That means `main` gained the threshold after your base. Update from `origin/main` (merge if the branch is already pushed) and rerun. Never edit `ratchet.toml` to pass.
- **The PR body.** List the checks you actually ran, separately from what you only read. Add a `Contracts` section when a shared contract changes.

## Linux clippy in Docker

When Linux validation is needed, use a Linux checkout or the `build` stage of `docker/Dockerfile`; `docker/README.md` describes the image. The image build runs `cargo build`, not Clippy. Run the same package-scoped Clippy command explicitly inside the container with the changed checkout and its Cargo configuration present. A pre-existing image is not evidence about the current diff. Remove containers and volumes you created.

## Private stand: when runtime qualification is enabled

Use a separate Owner process outside the production Swarm session, with no inherited Agent/Attempt credentials. On Windows, use the hidden out-of-job launcher in `swarm-repair`. Keep the entire stand lifecycle in that context and pass its data directory to every RPC. Removing just two variables from a production Agent shell leaves generation and scope bindings behind.

```sh
swarm stand up --root <fresh-dir> --settings <settings.toml> --profile <name>
swarm --data-dir <fresh-dir> identity
swarm --data-dir <fresh-dir> launch --profile <name> --chat "prompt"   # needs no project or routes
swarm --data-dir <fresh-dir> show <agent> --json
swarm stand down <fresh-dir>          # also: stand list, stand prune
```

- **Where the root goes.** Never under the production data directory. On Windows it also cannot be under `%LOCALAPPDATA%` when your shell runs inside an MSIX-packaged app: the CLI refuses with `not_allowed` and names the package. Pick another directory, or start the command through a hidden WMI launch (see `swarm-repair`).
- **Restarting the stand daemon.** Inside a Swarm session (a Windows Job), `swarm daemon` refuses with `process_nested_job`. Restart it the way `stand up` does: a hidden WMI launch of `swarm --data-dir <stand> daemon --foreground`.
- **`stand down` fails with `busy: ... conflicting Windows handle`.** Stop only the processes whose command line names the stand directory, then rerun.
- **Clean up in the same turn.** Tear stands down and remove only your own files and processes. Keep long-lived evidence under `ELIOT_ARTIFACT_ROOT`.

## Release build

```sh
git fetch origin
git worktree add --detach <release-dir> origin/main
cd <release-dir>
cargo build --release --locked -p eliot --bin swarm
<target-dir>/release/swarm --version     # must end with +g<first 8 hex of HEAD>
```

If the version shows another commit, you are reading a stale target directory. Copy the binary to a versioned name such as `swarm-<sha8>` in a release folder outside the data directory, because the running daemon locks its own image. On Windows keep the matching `swarm.pdb` beside the executable in that release folder. Use a separate folder per build, and never reuse symbols from a different executable.

## Rollout to production (owner approval required)

1. **Store dry run.** Make a consistent copy of `<data-dir>/eliot.db` (SQLite backup while the daemon runs). Run `<candidate> --operator-check-store <copy>`. Exit 0 means the copy migrated and read back.
2. **Rehearsal.** Once runtime qualification is enabled, a release touching startup, update or rollback, migration, Runtime adoption or process custody needs the corresponding stand scenario: update from the current production binary to the candidate. A successful copy probe alone does not exercise live journal or retained-backup checks.
3. **Update (drain-first).** Start it outside any Swarm Job, hidden, with output captured to a file:
   `swarm --data-dir <data-dir> daemon update <candidate> --wait-seconds 300 --json`
   At the deadline the default is to cancel the update. Add `--interrupt-on-deadline` only if the Owner explicitly approves stopping active turns at that deadline.
4. **Read `state`.**
   - `ready`: continue with verification.
   - Any other state, including `partial`: follow the [Update and rollback runbook](../../../docs/swarm/implementation/operations.md#update-and-rollback-runbook). Do not clean up retained rollback files before settling the outcome.
5. **Verify.**
   - `swarm status`: the new version and PID.
   - The Agent MCP port is unchanged.
   - Idle Agents still answer.
6. **Release files (after successful verification).** Keep the deployed binary and one previous binary for rollback. Keep any other files required by the runbook for pending recovery.

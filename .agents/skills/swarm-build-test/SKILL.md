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

**Default: use the existing designated private stand.** Use its confirmed `data_dir` for every RPC from a separate Owner process outside the production session, with no inherited Agent/Attempt credentials. Never run `stand up` or `stand down` against existing QA, or start, restart or reconfigure its daemon for the smoke.

**Disposable stand only, with prior explicit authorization:** use `swarm stand up --root <fresh-dir> --binary <candidate> --settings <private.toml> --profile <name> --json` and its returned `data_dir`. Keep the root outside production data and, on Windows, outside AppData; use the hidden out-of-job launcher in `swarm-repair`. In the same turn, even on failure, run `swarm stand down <data_dir>` only for that disposable stand. Report teardown blockers rather than stopping other processes.

**Release smoke ([0.0](../../../docs/swarm/backlog.md#текущий-порядок-работ)).** First run `swarm --data-dir <data_dir> status --json` with the candidate CLI. Stop if the daemon is unavailable or `build_identity.git_sha` and `build_identity.executable_sha256` do not both match the candidate. Then verify Owner identity with `swarm --data-dir <data_dir> identity`. Never run Tasks on the Store copy. Use only stand repositories, credentials and configured routes (see [swarm-automate](../swarm-automate/SKILL.md)).

Create each direct Task separately. Read back each transition, not just the command receipt:

```sh
swarm --data-dir <data_dir> task create --project <project> --definition <file> --json
swarm --data-dir <data_dir> task get --task-id <id> --section detail --json
```

1. **A:** Require `task.status=done` after the executor submits `task done`. A chat reply or an accepted submission is insufficient.
   - For a smoke without Git publication, use a direct Report (`"kind":"report","review":false`). Have the executor submit a short, verifiable answer via `swarm task done "<answer>"`. This still requires Owner acceptance.
   - Read `swarm --data-dir <data_dir> task get --task-id <A> --section result --json`. Check the saved answer in `text` and match its `payload_digest` to `detail.gate.subject.result.payload_digest` from the detail read. Only approve that verified open `accept_review` gate with `swarm --data-dir <data_dir> task gate-decide --task-id <A> --expected-rev <rev> --gate-id <gate-id> --json`, then read back A.
2. **Independent B:** Once `task.status=running`, retain `task.gen` and `attempt.id`. Run `swarm --data-dir <data_dir> --id <stop-ulid> task stop --task-id <B> --expected-rev <rev> --reason "release smoke" --json` with B's current `task.rev`.
3. **Before Cancel:** Require `task.status=held` and `task.held_reason=blocked:owner_stop`. This pause can precede native shutdown. Check `detail.stop.scope` against B, its generation, Attempt and `op_id=owner-stop-<stop-ulid>`. Require `detail.stop.status=confirmed_absent` and non-null `detail.stop.proof_at_ms`.
4. **Cancel:** Use the held readback's `task.rev` in `swarm --data-dir <data_dir> task cancel --task-id <B> --expected-rev <rev> --reason "release smoke" --json`. Read back `task.status=cancelled`.

Record the deployed candidate's Git SHA and executable SHA-256, Task IDs and separate outcomes for the Store copy, smoke and mid-turn daemon crash/recovery (pass, fail or not run). The crash scenario is required for recovery releases listed in 0.0. A Report does not prove Git publication. Keep retained evidence under `ELIOT_ARTIFACT_ROOT`.

## Release build

If `git diff --name-status <candidate-sha>..origin/main` confirms only documentation changed, record the newer main SHA separately. Do not relabel the candidate or rebuild just to match a docs-only commit. For a new build:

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
2. **Private stand.** Run the release smoke above for every release. For startup, update or rollback, migration, Runtime adoption or process custody changes, first obtain a separately authorized `daemon update` rehearsal from the current production binary to the candidate on a private stand.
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

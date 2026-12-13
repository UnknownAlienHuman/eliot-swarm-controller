# Build support

The release build scripts reuse the Git identity and Windows resource helpers in this directory. The standalone dev checker is not part of the Swarm release.

## Estimated cost of Task builds

Assume the executor runs one Cargo command and repeats it on two
[resumes in the same workspace](../crates/eliot-daemon/src/workspaces/task.rs#L482).
The reviewer runs it once in a [separate worktree](../crates/eliot-daemon/src/workspaces/task.rs#L744)
named for the [review Attempt](../crates/eliot-core/src/task_execution.rs#L81).
With `<workspace>/target`, only the two resumes reuse the executor's output.

| Target location | Builds | Retained disk | Estimated total build time |
|---|---|---:|---:|
| Before, one per Runtime start | 4 cold | 32–80 GB | 344 s |
| After, one per workspace | 2 cold + 2 warm | 16–40 GB | ≈183 s |

Disk assumes 8–20 GB per full target before cleanup and little incremental
growth. The time estimate uses two Windows runs of
`cargo clippy --locked -p eliot-daemon --all-targets -- -D warnings` on
2026-12-13 (Cargo 1.100.1). An empty target took 86 s and an unchanged
repeat took 5.42 s. These are proxies for serial build time. Edits, lock
waits and different build profiles can increase it. Automated checks use
separate directories and are excluded.

## Project check

From the checkout, use the pinned Rust toolchain and Git:

`cargo run --locked -p swarm-dev -- project-check origin/main`

The optional base argument takes precedence over `ELIOT_TASK_BASE`. The checker resolves it once to a full Git commit ID and refuses to proceed without a valid base. It runs workspace formatting and strict Clippy on the changed Cargo packages. Use `project-check --build` when the check must also compile and link all targets of each changed package before Clippy. Tests and a whole-workspace build are not defaults.

Selection includes committed, staged, unstaged and non-ignored untracked paths relative to the base. Git paths are NUL-delimited and renames are not followed. Each path belongs to the deepest containing manifest directory from locked Cargo metadata. Changes to root Cargo/toolchain/lint files, `.cargo/`, a top-level Rust build helper or the dev checker select every workspace member. If no member changed, only formatting runs.

## Task and integration checks

Build the dev executable from the intended revision with `cargo build --locked --release -p swarm-dev`. Configure the existing check to run its trusted absolute executable path with `project-check --build`; use the native `.exe` on Windows. The runner passes argv directly, so the recipe needs no shell expansion or unverified PATH lookup for the checker. The command still needs the configured Git and pinned Rust tools; it does not install them or change the daemon.

The Task runner supplies `ELIOT_TASK_BASE` and its artifact root. Child Cargo commands use `<artifact-root>/target` and clear `RUSTC_WRAPPER`. Integration supplies the retained base and private Git index, with no artifact root. The same checker uses `target/project-check` inside the retained scratch checkout; its output stays under the existing integration lease and cleanup. The standalone executable matters here: bootstrapping with `cargo run` inside the retained command would invoke Cargo before the checker applies this isolation.

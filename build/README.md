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

`cargo fmt --all --check`

`cargo clippy --locked --workspace --all-targets -- -D warnings`

Tests and a whole-workspace build are not defaults.

## Task and integration checks

The pre-merge architecture check is `cargo run --locked --release -p swarm-dev -- ratchet`: it verifies the crate dependency boundaries from Cargo metadata and the allowed edges written in the checker code. It does not read documents.

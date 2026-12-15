# Local Basalt extension

Build the Owner extension with `cargo build --locked --release -p swarm-local`.
Basalt is installed separately. Agents use their harness provider and leave the shared
server running when a session ends.

## Setup

1. Copy [local-model.example.json](local-model.example.json) to a private file. Set absolute
   paths for the executable, Basalt configuration and logs. Use a loopback host and a
   distinct port per instance. Set the first model's `alias` and `max-context`.
   Optional `efforts` lists supported reasoning levels.
2. For OpenCode apply, set `swarm_data_dir` to the absolute directory of the intended running
   daemon. The client uses this explicit path after the runner clears the environment.
   The outer CLI's `--data-dir` selects the extension registration independently.
3. Add these entries to the Owner's existing `swarm config edit` input. Replace the example
   paths with the installed paths.

```toml
[extensions]
local = "local-model"

[process_profiles.local-model]
executable = "C:/Tools/swarm-local.exe"
args = ["--config", "C:/Tools/local-model.json"]
pass_env = ["PATH", "PATHEXT", "SystemDrive", "windir", "TEMP", "TMP", "HOMEDRIVE", "HOMEPATH"]
```

Run `swarm extension run local -- status` or `swarm-local --config FILE status`.
Direct invocation also accepts `SWARM_LOCAL_MODEL_CONFIG` and otherwise reads
`local-model.json` beside the executable.

## Commands

| Command | Behavior |
|---|---|
| `status [--json]` | Reports ownership and model state. Ready and unloaded exit 0, loading 5, down 3, other states 1. |
| `up [--no-wait]` | Start or read back the same launch. Wait for the requested model to be ready or available for lazy loading unless skipped. |
| `down`, `restart` | Require the recorded instance. Restart waits for confirmed exit before starting again. |
| `doctor [--json] [--lines N]` | Show health, model catalogue, ownership and a bounded launch log tail. |
| `harness opencode [--apply]` | Preview TOML or replace the named profile using the current settings revision. Use a dedicated profile name. |
| `harness claude`, `harness qwen-code` | Print JSON for Claude settings or a Qwen Code OpenAI provider entry. |
| `check` | Send two chat requests with a fixed tool result. This can wake a model. It reads no local file and does not qualify a [harness route](../../docs/harnesses/local-models.md). |

## Ownership and recovery

The extension needs write access beside the Basalt configuration. It serializes changes
and records the launch ID, PID, birth time, executable, configuration path and endpoint in
`<config>.swarm-local.json` before releasing the launch. If a reply is lost, repeat `up`.
Keep the record and original configuration until shutdown. Restore changed paths or
endpoint settings before attempting to stop the original launch.

Windows uses a hidden process in a dedicated Job. Linux uses a new session and requires
kernel 6.9 or newer for pidfd process-group signalling. Processes leaving that group are
outside Linux custody. A missing record, changed identity or an external server prevents
`down` and `restart`. For a legacy installation use `status` and `check` directly, then
stop it through its original manager before the first managed `up`.

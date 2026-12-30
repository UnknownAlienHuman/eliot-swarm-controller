# Local Basalt extension

`swarm-local` does one thing: it starts Basalt and loads a model. Build it with
`cargo build --locked --release -p swarm-local`. Basalt is installed separately.

## Setup

Copy [local-model.example.json](local-model.example.json) to `local-model.json` beside the
executable (or pass `--config FILE` / set `SWARM_LOCAL_MODEL_CONFIG`) and set the Basalt
executable and its configuration file. With neither set, the first `models` run searches
PATH, `C:/Tools`, `Program Files`, `%LOCALAPPDATA%/Programs` and `C:/Models` for
`basalt(.exe)` and `*.basalt` and records what it finds in `local-model.json`.

Register it in the Owner's `swarm config edit` input:

```toml
[extensions]
local = "local-model"

[process_profiles.local-model]
executable = "C:/Tools/swarm-local.exe"
args = ["--config", "C:/Tools/local-model.json"]
pass_env = ["PATH", "PATHEXT", "SystemDrive", "windir", "TEMP", "TMP", "HOMEDRIVE", "HOMEPATH"]
```

On Windows the daemon adds `SystemRoot` itself (a profile may not pass it):
without it Basalt never answers and `up` reports "basalt did not start".

## Commands

Every answer is one JSON document; failures are `{"error": "..."}` with exit 1.

| Command | Behavior |
|---|---|
| `models` | Each configured model with its file, context and state: `loaded`, `loading`, `unloaded`, or `down` when Basalt is not running. |
| `up --model ID` | Start Basalt if it does not answer, load the model, wait until it is loaded. If the model does not fit, Basalt is restarted with our own copy of its settings (`swarm-local-fit.json` beside `local-model.json`): one request at a time, then without speculation, which costs speed only, then with half the context, down to 32768. The Owner's settings file is never rewritten, and the next start tries it again. |
| `unload --model ID` | Unload the model; Basalt keeps running. |
| `down` | Stop Basalt, if the PID recorded in `local-model.json` is ours. A Basalt started by someone else is used but never stopped. |

The record in `local-model.json` is all the state there is: executable, configuration,
and — while Basalt runs under this tool — its PID and
start time.

## Daemon

The daemon drives this program for profiles with a `local_provider`: before such an
Agent starts or resumes it runs `up` for the profile's model and waits for the load;
when a daemon that loaded a model exits, it runs `down`. The window's buttons and
`swarm local models|load|unload|stop` run the same commands through the `local.run`
method. Which extension name, and how long the daemon waits, live in `[daemon.local]`
of `config.toml`.

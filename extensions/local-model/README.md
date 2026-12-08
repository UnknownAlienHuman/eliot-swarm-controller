# Local model extension

`swarm_local.py` starts, stops and checks a local model server for Swarm Agents and reports
problems in a form an Agent or the Owner can act on. The first backend is
[Basalt](https://github.com/jesdga95/basalt) serving an OpenAI-compatible API. The daemon still
never owns the model server: this is an Owner tool, and Agents reach the server through their
harness's local provider (OpenCode today).

Python 3.9+, standard library only.

## Setup

1. Copy `local-model.example.json` to `local-model.json` next to the script (or pass `--config FILE`,
   or set `SWARM_LOCAL_MODEL_CONFIG`) and fill in the Basalt executable, its `basalt_config.json`
   and a log folder. Host, port, model alias and limits are read from the Basalt config.
   Optional `efforts` (for example `["low", "high", "xhigh"]`) adds reasoning efforts to the
   generated Swarm profile; it needs a Swarm release whose OpenCode `local_provider` accepts them.
   Optional `swarm_data_dir` is passed to `swarm` as `--data-dir` by `harness --apply`.
2. Register it as an Owner extension with `swarm config edit` (absolute paths):

   ```toml
   [extensions]
   local = "local-model"

   [process_profiles.local-model]
   executable = "C:/Path/To/python.exe"
   args = ["-I", "C:/Path/To/extensions/local-model/swarm_local.py", "--config", "C:/Path/To/local-model.json"]
   pass_env = ["PATH", "PATHEXT", "SystemDrive", "windir", "TEMP", "TMP", "HOMEDRIVE", "HOMEPATH"]
   ```

   `swarm extension run` clears the environment except `pass_env` and refuses the variables that
   select harness credential stores (`USERPROFILE`, `LOCALAPPDATA`, `APPDATA`). The tool derives
   the home folder from `HOMEDRIVE` and `HOMEPATH` and gives the server `USERPROFILE` for its cache.
3. Create the Swarm profile: `swarm extension run local -- harness opencode --apply`.

## Commands

| Command | What it does | Exit |
|---|---|---|
| `status [--json]` | Ready, loading or down; slots, preemptions, GPU and RAM | 0 ready, 5 loading, 3 down |
| `up [--no-wait]` | Start the server hidden in the background, wait until the model is loaded; print the doctor report on failure | 0, 1, 5 |
| `down` | Stop the process tree of the instance this config serves only; refuse when the identity is ambiguous (several trees, or the port held by an outside process and no instance) | 0, 1 |
| `restart` | `down`, then `up` | as `up` |
| `doctor [--json] [--lines N]` | Server, processes, port, GPU, config, log tails and known problems with hints | 0 OK, 1 problems |
| `harness opencode [--apply]` | Swarm profile for OpenCode; `--apply` saves it through `swarm settings save` | 0, 1 |
| `harness claude` / `harness qwen-code` | Settings for those harnesses outside Swarm | 0 |
| `check` | One real tool-call round trip (the qualification rule for a local route) | 0 pass, 1 fail |

Run directly without Swarm: `python -I swarm_local.py --config FILE <command>`.

## For Agents on a local route

When a turn fails with a refused connection, HTTP 503, an early end of stream or a long silent
prefill, run `doctor` (or ask your manager to) and include its verdict and problem lines in your
report. Do not restart a shared server yourself unless your task says so: other Agents may be
using its slots.

## Measured with Basalt 0.7.1, Qwen4-35B-A3B NVFP4, OpenCode 2.4.4

- The OpenCode provider `@ai-sdk/openai-compatible` replays `reasoning_content` in history without
  `compatibility.reasoningField`; a continuation re-reads only the new tokens.
- `max-running: 2` nearly doubles aggregate decode for two Agents (each loses about 4%), and keeps
  OpenCode's title request off the main conversation's slot.
- `conversation-cache-mib` restores a parked 68K-token conversation in about 0.6 s instead of
  re-reading it (about 5 s).
- OpenCode refuses an undeclared model variant, so a profile `effort` needs declared `efforts`.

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
   and a log folder. Host and port are read from the Basalt server config; the generated
   profile uses the first model's explicit alias and `max-context`.
   Optional `efforts` (for example `["low", "high", "xhigh"]`) adds reasoning efforts to the
   generated Swarm profile; it needs a Swarm release whose OpenCode `local_provider` accepts them.
   Set `swarm_data_dir` to the exact Swarm data directory for `harness opencode --apply`.
   It is required in the Windows extension environment and preserves a selected/custom
   daemon root on Linux. The outer `swarm --data-dir` is not forwarded to nested commands.
   Commands that only inspect or control Basalt do not use this field.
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
3. From the Owner context, inspect the generated profile with
   `swarm extension run local -- harness opencode`, then save it with
   `swarm extension run local -- harness opencode --apply`. This replaces the named profile;
   it does not merge custom fields from an existing profile. Use a dedicated profile name.

## Commands

| Command | What it does | Exit |
|---|---|---|
| `status [--json]` | Ready, loading, down or not ready; slots, preemptions, GPU and RAM | 0 ready, 5 loading, 3 down, 1 not ready |
| `up [--no-wait]` | Start the server hidden in the background, wait until the model is loaded; print the doctor report on failure | 0, 1, 5 |
| `down` | Stop processes matched by the configured executable; see lifecycle limits | 0, 1 |
| `restart` | `down`, then `up` | as `up` |
| `doctor [--json] [--lines N]` | Server, processes, port, GPU, config, log tails and known problems with hints | 0 OK, 1 problems |
| `harness opencode [--apply]` | Swarm profile for OpenCode; `--apply` saves it through `swarm settings save` | 0, 1 |
| `harness claude` / `harness qwen-code` | Settings for those harnesses outside Swarm | 0 |
| `check` | Two direct HTTP model requests with a fixed tool result; no harness session | 0 pass, 1 fail |

Run directly without Swarm: `python -I swarm_local.py --config FILE <command>`.

## Lifecycle limits

- Process selection uses the executable path, not a server instance or config path.
  `down` and `restart` therefore affect all matching servers using the same binary,
  including a server on another port. Separate configs alone do not isolate them.
- `down` reports success when `/health` is unreachable; it does not confirm process exit
  or that GPU memory has been released. The native server owns its engine cleanup.
- The script does not retain a process handle across invocations. Linux launch does not
  create a new session; Windows tries to leave the caller's Job and reports a fallback
  when it cannot. Use an existing OS service manager when the server must have an
  independent lifetime, then adopt its endpoint in Swarm.
- Readiness currently requires a loaded model. A healthy Basalt server with `lazy` or
  an idle-unloaded model is reported as `not_ready`; `up` waits without requesting a load,
  and `check` stops before inference. A reported `not_ready` alone is not a reason to restart it.

`check` talks directly to `/v1/chat/completions`, requests `read_file`, supplies a fixed
result from the script, and looks for `7443` in the answer. It does not read that file,
exercise OpenCode's tools, verify the selected harness endpoint, or update Swarm route
qualification. Qualify the actual harness/model route separately.

## For Agents on a local route

When a turn fails with a refused connection, HTTP 503, an early end of stream or a long silent
prefill, report the route, model and native outcome through the normal work channel.
`swarm extension run` is Owner-only and rejects ordinary Agent and Task contexts, including
an agent acting as manager. The Owner can run `doctor` and return the relevant diagnosis;
shared server lifecycle remains separate from the agent's own recovery.

## Reported observations: Basalt 0.7.1, Qwen4-35B-A3B NVFP4, OpenCode 2.4.4

[PR #2124](https://github.com/UnknownAlienHuman/eliot-swarm-controller/pull/2124) records
the author's OpenCode provider runs;
[PR #2125](https://github.com/UnknownAlienHuman/eliot-swarm-controller/pull/2125) records
the Windows extension runs. These were not repeated in the source audit. The throughput
and cache figures below lack a machine/configuration record and repeated-run data here;
they are observations, not general performance guarantees.

- The OpenCode provider `@ai-sdk/openai-compatible` replays `reasoning_content` in history without
  `compatibility.reasoningField`; a continuation re-reads only the new tokens.
- `max-running: 2` nearly doubles aggregate decode for two Agents (each loses about 4%), and keeps
  OpenCode's title request off the main conversation's slot.
- `conversation-cache-mib` restores a parked 68K-token conversation in about 0.6 s instead of
  re-reading it (about 5 s).
- OpenCode refuses an undeclared model variant, so a profile `effort` needs declared `efforts`.

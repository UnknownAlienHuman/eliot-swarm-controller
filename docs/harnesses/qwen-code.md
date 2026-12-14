# Qwen Code

Optional local adapter on the shared ACP v1 driver. One `--acp` process belongs to one Agent generation or Task Attempt and its custody unit. Source: [QwenLM/qwen-code](https://github.com/QwenLM/qwen-code). Contract: [qwen-code.md](../swarm/implementation/plugins/qwen-code.md).

## Native identity and transport

Subject: `(qwen-home:<QWEN_HOME or ~/.qwen>, exact ACP sessionId)`.

```text
<runtime> <root>/lib/cli-entry.js --acp [--chat-recording] [--allowed-mcp-server-names <name> ...]
```

`<runtime>` is the profile `cmd`: the `node` or `bun` executable inside a Qwen Code install (`<root>/node/node.exe`). The entry is always `<root>/lib/cli-entry.js` of that same install; a shared `node` (npm install) is refused. Qwen Code Desktop bundles the standalone layout under `%LOCALAPPDATA%\Qwen Code Desktop\runtime\qwen-code`. On Windows the entry script starts one more runtime child; both stay in the Runtime's process family.

## Profile

```toml
[profiles.qwen-basalt]
harness = "qwen-code"
model = "qwen4-local(openai)"   # a value Qwen Code advertises
effort = "high"                 # reasoning_effort of that model
mode = "default"                # plan | default | auto-edit | auto | yolo
mcp = "inherit"
native_subagents = "allow"
```

Model providers, keys and local endpoints are Qwen Code's own settings (`~/.qwen/settings.json`, or `QWEN_HOME` passed through `pass_env`). Swarm does not read them.

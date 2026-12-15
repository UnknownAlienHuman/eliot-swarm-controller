# Local model servers

A local model server (llama.cpp `llama-server`, vLLM, LM Studio, Unsloth Studio, ...)
provides inference to an Agent harness. The harness plugin owns the session and turns.
An already-running endpoint can also be declared as an
[adopted proxy service](../spec/configuration.md#adopted-proxy-services). Daemon-managed
service launch remains unsupported; the Owner or an external service manager owns the server.

## Owner extension

[`extensions/local-model`](../../extensions/local-model/README.md) is the Rust `swarm-local`
Owner extension. Build it with `cargo build --locked --release -p swarm-local`; select its
JSON configuration with `--config FILE`. The config requires an explicit absolute
`swarm_data_dir` for `harness opencode --apply`, which uses the client independently of the
outer CLI. Durable extension state is kept next to the Basalt config.

The extension supports `status`, `up`, `down`, `restart`, `doctor`, `harness opencode`,
`harness claude`, `harness qwen-code`, and `check`. Doctor reports endpoint health/status,
ownership, and logs without process-table or GPU scans. Status exits are ready/unloaded=0, loading=5,
down=3, other=1. `harness opencode --apply` saves the profile through the Swarm client;
Claude and Qwen commands emit JSON. The extension uses no shell commands.

The direct endpoint `check` is separate from route qualification: it does not run a harness
or mark a route qualified. Qualification requires a real tool-call exchange through the
selected harness and effective model/endpoint readback. OpenCode observations in
[PR #2124](https://github.com/UnknownAlienHuman/eliot-swarm-controller/pull/2124) are
author-reported native runs, not results produced by `check`.

## Ownership

- the daemon only health-checks an adopted endpoint; it does not start, stop, restart or
  reconfigure that service;
- the Owner's service lifecycle is separate from Agent lifecycle; stopping one Agent
  must leave other users of the endpoint running;
- sessions/turns remain owned by the harness plugin, not the model server;
- models sharing one GPU/capacity pool share one proxy scope and hold.

## Wiring

- Codex named providers require the Responses wire API. A server exposing only Chat
  Completions needs an explicitly selected Responses-capable proxy; Eliot never inserts
  one silently.
- OpenCode/Kilo use their documented OpenAI-compatible provider/base URL mechanism.
- A local-provider profile names its intended endpoint and model. The adapter does not
  substitute a cloud model; Task fallback uses the routes explicitly allowed by its policy.

## Qualification rules

- `/v1/models` or health 200 proves only reachability/catalogue. A route becomes usable
  after one real tool-call round trip through the selected harness and effective
  model/endpoint readback.
- Context overflow, early EOF, HTTP 200 with cut stream or bare `[DONE]` without the
  expected terminal semantics is failed/unknown according to native evidence, never
  truncated success.
- Timeout after a request may have reached inference is not retried automatically; use
  harness readback or keep the turn unknown.
- Missing GPU/context/quota counters remain unknown, not zero.

## WSL2 on the owner's Windows machine

- A read-only health check must not use a command that starts a stopped distro.
- Never run blanket `wsl --shutdown` / `--terminate`; unrelated work may use it.
- Prefer loopback-only exposure and verify reachability from Windows. Eliot does not add
  `portproxy`, firewall rules or `0.0.0.0` bindings automatically.
- A systemd unit inside a distro does not by itself guarantee WSL lifetime; report the
  boundary instead of pretending the service is durable.

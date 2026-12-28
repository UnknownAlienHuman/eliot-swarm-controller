# OpenCode

Swarm runs [OpenCode ACP v1](https://opencode.ai/docs/acp/) over stdio.
See the [adapter contract](../swarm/implementation/plugins/opencode.md) for
session recovery, evidence and Stage acceptance. The earlier Windows
qualification of the HTTP adapter does not qualify this driver.

## Working profile

An OpenCode profile using a provider environment reference:

```toml
[profiles.opencode-openrouter]
harness = "opencode"
model = "openrouter/stealth/crouton-alpha"
auth_integration = "openrouter"
pass_env = ["OPENROUTER_API_KEY"]
```

OpenCode resolves the provider through its native configuration and login.
Existing `auth_integration` values remain optional profile labels.
For an environment credential, set the provider's supported variable in the
daemon environment and approve its name in `pass_env`. An omitted `cmd` uses the
same native executable discovery as ad-hoc launch. An explicit `cmd` pins a
native executable. The model string is split at its first slash only.
Do not add `OPENCODE_CONFIG_CONTENT` to `pass_env`: it conflicts with the
managed configuration and the launch is refused.

## Authentication

OpenCode owns credential resolution and storage. The installed CLI reports
provider availability and authentication failures through its native interfaces.
The approved provider environment-reference path and separate local-provider
route use their scoped environments. Each retained session uses its original
database and native scope, including legacy `opencode-login-store` sessions.
[OpenCode provider authentication](https://opencode.ai/docs/cli/providers)

A credential-free profile can omit the selector entirely.

```toml
[profiles.oc-hy4-free]
harness = "opencode"
model = "opencode/hy4-flash-free"
```

## Native identity and process mode

The host passes `{data_root}/plugins` at `initialize` as `store_root`. The
adapter derives `opencode-{agent_id}/data` under that root. Native-login
sessions share the Owner's OpenCode default database and retain separate Agent
or Attempt identities and owned server processes. Swarm binds the native scope
to the database path reported by `opencode debug paths db` before starting
`opencode acp`. Resume and archive verify that path and read back the exact session.
Legacy `opencode-login-store` scopes still select the daemon's original
`native-login/opencode/opencode.db` path.

One process belongs to one Agent generation or Task Attempt. Resume an old
chat only after its previous turn has settled. Stop and resume without input
to switch adapters; a daemon restart alone does not replace a live Runtime.
Swarm uses session/resume to avoid replaying messages. An unresolved prompt
is not retried.

## Tools and context

Swarm supplies the scoped stdio server at session setup. Task and minimal
starts require a connection authenticated by the matching bridge. Both
refuse enabled foreign servers, even for a Task using inherit. An ordinary
inherit chat does not wait for unrelated servers. The read-only audit receives no bridge.
The OpenCode task caller must be the main session, not a delegated child.
A child shares the parent's workspace and Runtime.

Choose an offered permission scope explicitly. Use answer for form questions
and deny to decline. Queue context for NextInput; only a subsequent SEND
consumes it. Steer redirects a running turn and never starts another one.
Interrupt waits for a cancelled prompt result. Stop also retires the process.

## Typed local providers

One documented OpenCode profile points an owner-run OpenAI-compatible endpoint
at the existing isolated per-Agent root. Managed startup is deferred: only
already-running endpoints are supported, never an owned foreground server
launcher or a detached command under Agent custody. See
[configuration](../spec/configuration.md) for the frozen profile shape.

An OpenCode profile with `[profiles.X.local_provider]` selects one declared
model using `model = "<provider>/<model>"`. The table contains an `id` slug,
a syntax-validated npm `package`, an absolute HTTP(S) `base_url`, an optional
`api_key_env`, and a list of models. Each model has an `id`, optional integer
`context_limit` and `output_limit`, and optional `efforts`. Model IDs may contain
slash segments. Each effort becomes an OpenCode variant of the same id whose request
body sets `reasoning_effort`; a profile `effort` must name one of the selected model's
efforts, because OpenCode refuses an undeclared variant at turn time. The model
catalogue of a local-provider profile is its declaration (`<id>/<model>` with its
efforts): OpenCode 2.4's standalone `model.list` answers before config providers load
and returns no entries, which left launch `--model`/`--effort` overrides refused.
`base_url` rejects userinfo, queries, fragments, and substitutions. The OpenCode
adapter declares decoding and validation of this payload through its profile
capability for save and launch admission. Retained startup uses the same decoder
and validation, including npm package grammar and JavaScript integer limits.
The adapter validates again before each isolated-config write.

Swarm generates the OpenCode `providers.<id>` entry with `settings.baseURL`,
the configured model limits, and `settings.apiKey = "{env:NAME}"` when a key
is configured. The variable must be explicitly listed in frozen `pass_env`
and cannot be reserved for the controller or adapter. Swarm checks the value
at runtime before writing the config. Local-provider profiles omit
`auth_integration`.

## Ad-hoc launch

Ad-hoc OpenCode launch (`swarm launch --harness opencode [--model
PROVIDER/MODEL] [--effort VARIANT] [--auth INTEGRATION] [--cmd PATH] --workspace W "prompt"`)
is Owner-only and freezes a profile-equivalent snapshot from conservative
defaults plus flags. OpenCode resolves the model provider through its native
configuration. The optional `--auth` flag retains the integration label. Use a named profile with an explicit environment allowlist for
an isolated provider environment credential. `--effort` freezes the installed
per-model variant id verbatim. Launch validates it against an exact
catalogue row when available. Omitted profile `cmd` uses this same discovery. The selected native
executable is frozen in the launch generation; explicit `--cmd PATH` is an
Owner-only override for that launch and a profile `cmd` is a saved pin. `cmd`
is discovered by following the npm shim to the native
`opencode.exe` inside the package (the shim target
`<shim-dir>/node_modules/@opencode/cli/bin/opencode.exe`, then the known
package-local paths under every roaming root including the
`USERPROFILE`-derived default when `APPDATA` is stripped); `--cmd` pins one
explicit install instead. On Linux the bare `opencode` binary is used instead
(`opencode` on `PATH`, `/usr/local/bin/opencode`, `~/.opencode/bin/opencode`,
`/opt/opencode/.opencode/bin/opencode`); the npm `.cmd` shim layout does not
exist there and is never consulted.

Profile catalogue previews use standalone CLI reads. A running session offers
the model options from ACP and the effort choices for its current model.
For other models, Swarm looks up effort choices by exact provider/model ID
in the Agent's frozen profile and workspace catalogue. Switching models still
requires ACP to confirm the effective selection.

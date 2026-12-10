# OpenCodex provider proxy

OpenCodex is an inference service, not an Agent harness. This increment adopts an
already-running owner service as an optional Codex route; it does not manage service
installation or lifecycle. Source: [lidge-jun/opencodex](https://github.com/lidge-jun/opencodex).

Source rechecked on 2026-12-10 at released OpenCodex
[2.100.19, `202d93b9`](https://github.com/lidge-jun/opencodex/blob/202d93b9593928ba81e0323fbde30926f1449e4f/src/server/index/serve-options.ts)
and prior 2.100.18/`95c1fd4b`. The 2.100.19 release publishes the revision previously
inspected as development. Anonymous literal `GET /readyz` returns HTTP 200
when the JSON object's `status` is `ready`; additional identity/protocol fields are
present. Pending, failed and draining states return HTTP 503; `/readyz/` and other
methods return 404. `/healthz` reports liveness only. The existing Eliot reader accepts
the additional fields. Configure the readiness path explicitly; there is no default
path or OpenCodex version gate. These source checks update the earlier 2.92.0
inspection, not the installed-service qualification, provider authentication or
inference evidence. A source `package.json` value of `2.100.0` is not the published
npm version: the current release records `@bitkyc08/opencodex@2.100.19`.

## Replay refusal is not quota evidence

In 2.100.19, `upstream_reset_replay_refused` and `upstream_response_refused`
default to HTTP 429 with `x-should-retry: false`; the upstream may already have
processed the request. These responses omit `Retry-After`. The optional retryable
setting changes only a reset refusal without an explicit veto to 502/true; it does
not prove that the earlier request had no effect.
[Projection contract](https://github.com/lidge-jun/opencodex/blob/202d93b9593928ba81e0323fbde30926f1449e4f/structure/data-planes/replay-refusals.md#client-projection)

Codex 0.175.0 drops that custom code/header in the generic HTTP 429 path and emits
`responseTooManyFailedAttempts { httpStatusCode: 429 }`. Eliot cannot recover the
missing meaning by parsing app-server JSON. P8a removes the existing inference
that this variant confirms rate limiting and refusal before work. Keep explicit
native restriction codes and the existing uncertain-effect/readback path; do not
introduce another proxy retry loop. Task handling carries this exact native shape's
normalized ambiguity code in the existing `native_error.code`, excluding only that
code from the generic provider-Outage inference. Provider origin remains unchanged.
Genuine untyped 429 responses share this limitation.
[Codex adapter contract](../swarm/implementation/plugins/codex.md#инварианты-и-отказы)

## Ownership and configuration

Eliot makes only a bounded unauthenticated readiness read. It never starts, stops or
repairs an adopted endpoint. Agent stop owns the controlled Agent process tree and never
signals the shared service. Managed service launch and service-management APIs remain
`unsupported`; the owner retains service and credential administration.

```toml
[proxies.opencodex]
attach = "http://127.0.0.1:10300"
health = "/readyz"
base_url_for = { codex = "http://127.0.0.1:10300/v1" }
max_live = 8
# Optional; store only the environment-variable name, never its value.
# api_key_env = "OPENCODEX_API_KEY"
```

If api_key_env is set, the selected profile must explicitly allow that variable name in
pass_env. Its value remains runtime-only and is not used for readiness.

The profile explicitly selects this proxy and may name an account. Reasoning
effort is optional on this route: a profile that omits `effort` preserves the
provider/native default by omitting the native effort wire fields (and, for a
requested collaboration mode, carrying the actual native readback effort in
the replacement settings instead of clearing it), and the
effective native readback is reported separately; Eliot never fabricates a
`medium`/`xhigh` value for an omitted effort. The frozen snapshot
captures the selected names, optional shared Core `RouteBinding`, and configured
`CapacityScope` values. The canonical Core DTOs own their field catalog. `None` means
unlimited; `max_live = 0` disables that configured scope. These local workload limits
do not describe OpenCodex account entitlement or vendor quota, and neither does the
ChatGPT account's `account/rateLimits/read`: `harness.quota` and routing report a
proxied profile's quota `unknown` instead of the direct account's limits. Named native profiles may
exercise profile/account caps; only an explicitly proxy-selected profile acquires a proxy route.

## Codex wiring and limits

The route must use the explicitly selected native executable's process-scoped
configuration override and verify the effective named provider before session start. It
must not silently select another executable, provider or account or rewrite the owner's
global Codex configuration. Only the optional client-key environment-variable name is
frozen; its value is runtime-only.

Eliot itself does not call `model/list`, query provider entitlement, or send an inference
probe. Native Codex app-server startup may make its own read-only model-catalog GET,
normally against the selected provider base URL. A supported absolute
`model_catalog_url` can direct that request to another host and may cause native client
authentication to accompany it. The route must pin that URL to the selected provider
or suppress the catalog refresh before process birth. This vendor-owned catalog read is
not proof of entitlement or inference and does not create a provider hold; holds require
the structured restriction on an exact-bound completed turn. The route must omit the
client-key value from the metadata reader while retaining it in the reader's redaction
policy; the controlled process still requires the explicitly configured key. Runtime
authentication, inference, billing, and auxiliary/subagent traffic remain unverified.
Provider holds use local Eliot scopes as described in
[monitoring](../spec/monitoring.md#provider-holds). Role-routed launches can opt
into [provider failover](../spec/configuration.md#routing-policy-s3).

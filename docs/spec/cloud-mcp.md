# Cloud MCP runtime

This specification owns the local HTTP MCP child and its dedicated Cloudflare
Tunnel lifecycle. [`api.md`](api.md) owns the MCP call contract; the HTTP worker
reuses that handler and the authenticated local daemon API.

External hosted custom connectors using Cloudflare Access Managed OAuth dynamic
client registration must have the caller's exact hosted OAuth redirect URI in the
Access application's `allowed_uris`; loopback-only callbacks are insufficient. The
Meta Muse callback `https://agent.meta.ai/api/hatch/oauth/callback` is a documented
example, not a value to infer from the current UI origin. Before changing this list,
obtain the actual `redirect_uri` from the current supported connector authorization
flow and verify that exact value against the Access application.

### Hosted connector credential recovery

Keep these credentials and sessions distinct:

- A browser `CF_Authorization` cookie is a browser Access session. It is not the
  hosted connector's Managed OAuth credential and does not replace it in Meta's
  Muse auth store.
- The hosted Meta Muse connector stores an opaque Managed OAuth client credential
  for this MCP resource. Cloudflare resolves it and forwards a signed Access
  assertion to the origin; Eliot validates that assertion as described below.
- Eliot's local daemon credentials and any standalone OAuth helper state belong to
  separate clients. A helper can refresh only credentials it owns; it does not
  update Meta's auth store unless Meta explicitly provides that supported flow.

When the hosted connector's credential is rejected or its refresh grant expires,
reauthorize that same connector for the same MCP resource, preserving the user's
existing Access rights and policy. Start from Meta/Muse's first-party connector flow
and its supported reconnect/consent action; recreate the connector only if that flow
requires it. Follow its current browser authorization flow; do not begin by
disconnecting the connector or copy browser cookies or bearer credentials between
stores. A helper failure such as `502 token refresh not allowed
through egress proxy` is a client-side egress/refresh-path failure. Restarting the
Eliot daemon, copying browser cookies, or adding a second Eliot OAuth server cannot
repair Meta's stored credential. Do not bypass the proxy or extend token expiry as
a workaround. [Cloudflare's Managed OAuth documentation](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/managed-oauth/),
updated 2026-11-03, describes short-lived access tokens with refresh grants and
requires IdP reauthentication after the grant expires.

After reauthorization, acceptance is transport-aware and requires a successful
tool call through the repaired hosted connector. For a client negotiating the
stateful 2025-06-18 transport, establish a fresh `initialize`/`initialized`
session, refresh `tools/list`, then call a harmless method allowed by the current
Grant. A 2026-07-28-or-later stateless client uses per-request version/capability
metadata and can discover capabilities through `server/discover`; it does not
perform `initialize` or a persistent session lifecycle. `swarm_search` is suitable when `api.methods` and `api.help` are in
the Grant; a project-scoped `task.list` is suitable when `task.list` is granted.
Do not use `daemon.status` as a remote probe: the registry keeps it Owner-only
and `remote=false`, so a remote denial is expected. A successful browser login,
OAuth discovery response, `tools/list`, or daemon `Running` state alone does not
prove that an authorized remote method reached the daemon.

## Boundary

The daemon starts one managed `swarm mcp --http --port 0 --managed-child`
process, with the configured `https://<hostname>/mcp` public URL and the same
private data directory as the daemon. It reads one newline terminated
[`McpHttpReady`](../../crates/eliot-plugin/src/protocol.rs) frame, bounded to
256 bytes and decoded by the shared protocol type. The address must be a bound
loopback socket; it proves only that the local listener bound.

After readiness, the daemon writes a unique private cloudflared YAML file under
the private data directory. The file contains only tunnel, credentials-file
path, hostname, loopback origin base (`http://<bound-address>`), and Cloudflare
Access metadata. The ingress forwards the request path to the origin, so `/mcp`
remains the HTTP handler route. The Access `audTag` is a YAML sequence. The file
never contains credential contents or OAuth/JWT values. The runtime starts the
configured cloudflared executable with explicit argv, cleared environment,
explicit working directory, and `OwnedChild` custody. Access is configured for
native `originRequest.access` JWT validation using the supplied team and
audience tag. Cloudflare Access Managed OAuth remains the external identity
provider; Eliot adds no OAuth framework.

The HTTP child independently verifies the signed Access application assertion at
the origin before SDK dispatch, using the same configured team and audience. The
native cloudflared check protects the tunnel route; it cannot authenticate a direct
loopback request. Both managed and manual HTTP fail closed without origin auth.

Origin verification fetches the initial signing-key set before accepting requests.
Cached signing keys are usable only before their validity deadline. Refresh attempts
serialize independently from cache reads; callers recheck the cache after acquiring
the refresh lock, and the lock is held for at most 10 seconds including the HTTP
fetch. The key-state lock is released before waiting for or performing a refresh. A
successful fetch replaces the key set and its validity deadline together. An
absent `kid` requires a refresh even while the prior set is fresh. A failed,
canceled or timed-out refresh leaves the prior set and validity deadline unchanged
and returns HTTP 503. During the 30-second backoff, requests requiring a refresh
also receive HTTP 503. A known key in a fresh set remains usable during backoff.
A successful refresh that lacks the requested `kid` returns HTTP 401.

Origin-auth rejections emit one JSON diagnostic on the HTTP process's stderr per
reason per 10 seconds. Managed service status exposes the bounded, redacted HTTP
stderr tail while the child is running. Records carry a Unix timestamp in
milliseconds, HTTP status, fixed reason code and, when available, a format-checked
Cloudflare Ray ID or a Swarm-generated request ID. Assertions, credentials,
claim values, host and account names, and upstream error text are excluded.

The module owns exactly these two children. It never discovers, adopts, signals,
or stops a pre-existing `mcp-bridge` or other tunnel. HTTP stdin stays open
while serving; shutdown closes it to deliver EOF, then waits for graceful exit
before termination. If either child exits unexpectedly, the sibling is stopped
and reaped. Windows reports exact Job custody. Unix process-group custody is
degraded and must remain reported as such.

## Health and identity

The in-memory service snapshot is the nullable `cloud_mcp` member of Core's
`DaemonStatusResponse`. It reports the configured public URL, pair-level
startup/running/stopping/failure state, and custody guarantee. `Running` means
both managed child leaders are alive. It does not prove edge connectivity,
Access policy propagation, or a successful authenticated remote MCP call. With
no `[cloud_mcp]` table the member is `null`. `daemon.status` is Owner-only, so
remote acceptance uses a granted MCP method instead of this local health view.
The snapshot exposes no child PID and does not create a local Agent, fake
cloud-Agent PID, persistence table, or generic service registry.

Cloudflare Access authenticates the HTTP MCP caller and forwards its signed
assertion. The current HTTP Grant is configured with `[[cloud_mcp.grants]]`:
each entry binds an exact `issuer` and `subject` to `projects`, `methods`, a
`rev`, and `expires_utc`. The configured `[cloud_mcp]` origin has one
`access_audience_tag`; the origin checks that audience along with the issuer
and expiry, then resolves the current Grant by issuer and subject. The daemon
also checks that each method is registered for `RemoteManager`, marked
`remote=true`, listed in the Grant, and in the granted Project scope. `clientInfo`
does not distinguish callers, so clients authenticated as the same Access
identity share that identity's Grant.

The separate `[cloud_mcp.manager_grants.INSTANCE]` setting configures the
existing project-assignment manager identity (`project`, `audience`, `subject`,
and positive `revision`). It is not an HTTP MCP Access Grant and cannot replace
`[[cloud_mcp.grants]]`; its audience is not an alternate audience accepted by
the current single-audience HTTP origin. Keep this assignment path and its
configuration distinct from HTTP MCP access.

For stateful clients, the HTTP verifier binds the verified issuer and subject to the SDK session;
stateless calls verify the identity independently on every request. It carries nonsecret
connection/call provenance through the existing authenticated Router path, as owned
by [the API](api.md#mcp-streamablehttp-server). It does not derive identity from
`clientInfo` or process metadata. The process module owns custody, not an OAuth or
principal registry. Authenticated remote tools/call requests retain exact RPC method attribution
at the shared daemon boundary, with no local Agent, generation, or turn binding;
see the monitoring usage contract. End-to-end qualification of the corrected origin and caller
binding remains required by L6.7.

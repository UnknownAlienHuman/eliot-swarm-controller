# Muse Code

Swarm runs `muse acp` over stdio for both chats and Tasks. Sign in with
`muse login`. The model picker uses `muse exec --list-models` and the native
catalogue's contributor ids and effort tiers.

- Set `model` and `effort` in the profile. Muse 1.5.5 accepts `--model` and
  `-c reasoning_effort="high"` at startup. Only the model can change live.
- `permissions = "workspace-write"` keeps the sandbox; `danger-full-access`
  disables it. `approval` selects the ACP mode: `allowAll`, `promptUnmatched`,
  `onRequest` or `denyUnmatched`. Swarm passes its scoped MCP server alongside
  the native servers.
- Send normally to queue a prompt. Steer interrupts and queues the new text.
  For an image, put a `data:image/png;base64,…` URI on its own line in the
  message or text file. Compact sends the native `/compact` prompt.
- Resume opens the stored id in the same Muse home with a fresh process.
  If Muse cannot load it, start a new chat explicitly.

## Usage attribution

ACP `usage_update` reports context occupancy, not a per-turn token estimate.
Subscription windows come from `muse usage --json`, not the conversation.

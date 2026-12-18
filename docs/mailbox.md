# Mailbox: runtime-owned Messaging pickup and wake

CW-20261218-0056/0057. A lifecycle module (`cmd/tether/mailbox.go`) over `internal/mailbox`. Off unless
the `mailbox` config block is present; it needs `ops_actor.messaging` (the session's own token).

```yaml
config:
  mailbox:
    state_dir: /path/to/tether-data/mailbox   # one file per session: cursor, dedupe set, pending mail
    accept_unscoped: true                     # per-instance endpoint (default); false for a shared seat endpoint
    batch_seconds: 20                         # ordinary mail batches this long; requests wake at once
    rewake_seconds: 900                       # unread mail wakes again after this, at most 3 times
    agent_tool_server: messaging              # the session_mcp server the agent reads and answers with
```

For each started session the pump:

- resolves the session's address with `GET /v1/whoami` (its own token: `messaging.agent,messaging.read`)
  and accepts it only on the instance's own endpoint: bound to `session:tether/<seat>/<id>` and named
  `<seat>.<handle>@…` when the launch gave `instance_handle` (CW-20261218-0053 #32234; a shared seat
  endpoint is never instance readiness). Until then readiness reports `endpoint_unbound` (with
  `endpoint_not_instance` when an endpoint answered that is not this instance's) and the start is
  retried (from 1 s, backing off to 30 s), so a binding made after start is picked up without a restart;
- watches `GET /v1/alerts`, resuming from the persisted `Last-Event-ID`; at start it also sweeps
  received mail still `queued` or `held`, which the stream does not replay;
- classifies each alert with `GET /v1/messages/{id}` (never reading or forwarding the text) and keeps
  it only when it is unread, addressed to this session (`to_session` is the session id, or empty with
  `accept_unscoped`) and not the session's own send; dedupe is by message id, recipient and scope;
- wakes exactly this session with one queued turn (`client_request_id` `mbx-<first id>-<n>`, so a
  retried wake is a no-op) carrying a pointer: counts, senders and ids, then "call messaging_inbox";
- holds the wake while the session runs a turn (busy), while its queue is paused, while it is stopped
  (mail never restarts a stopped session) or prepared; nothing is dropped;
- rechecks every message immediately before the wake: mail the agent read meanwhile costs no turn;
- stops for a closing, closed or archived session, keeping its file; a successor given the same file
  (or the same endpoint) wakes for requests still pending.

The pump never leases, settles or acknowledges mail. The agent's own `messaging_inbox` does, and
sends the receipt, so queued, picked up (receipt), answered (reply) and accepted (Ops/Landing) stay
distinct.

## Readiness matrix

`GET /launch/v1/sessions/{id}/readiness`:

```json
{"session":"…","seat":"ops-lead","instance_handle":"a1","runtime_ready":false,
 "requested":["inbox","wake","read"],"missing":["wake: alerts_disconnected: …"],
 "capabilities":{"inbox":{"ok":true,"owner":"tether","evidence":"whoami answered …","checked_at":"…"},
                 "read":{"ok":null,"owner":"ops","reason":"proven by Ops (assignment_get, status_post)","evidence":"session ops token <jti> issued; …"}, …}}
```

The response also carries `discussion`, the verified `messaging_address` and `mailbox`
(`cursor`, `pending_ids`, `pump_running`): pending ids stay readable after the session exits or closes,
so the provider rebinding a replacement can account for requests still waiting. They are the runtime's
view: mail the pump saw while the instance ran. Mail that arrived after its last run (for example while it
was stopped) is not in the list; a later start replays it from the cursor. The authoritative list for
takeover is Messaging's own: requests still open to the instance's address.

`scripts/mailbox_proof.py` proves this end to end against the compiled binary with a fake warden and a
fake Messaging (per-instance readiness, a misbound endpoint, the agent's environment, exact-session wake,
batching, manual read and echo, host restart, close); it runs in CI.

`inbox`, `receipt`, `reply` and `wake` are Tether's, each from a real call: whoami for inbox, the
alerts connection for wake, and whoami plus the agent's `session_mcp` messaging server for receipt
and reply. `read` and `post` are Ops's to prove with the session's own token; they never count
toward `runtime_ready`. The launch context `capabilities` (comma-separated) chooses which rows
`runtime_ready` requires; all of them when absent.

## Manual local attach

A local agent that Tether did not launch gets the same per-instance identity and renewable grants
(CW-20261218-0056), with no host and no Substrate config:

```sh
tether attach --ops-actor /path/ops-actor.json --seat ops-lead --handle mac1 \
  --env-file ~/.local/state/tether/mac1.env --mailbox-dir ~/.local/state/tether/mailbox [--close-on-exit]
```

- The instance id is `local-<handle>-<random>` and the principal is `session:tether/<seat>/<id>`, under the
  launcher agent in the ops_actor settings. Every attach is its own credential family, so two local
  instances of one seat never share a token.
- The ops, gateway and messaging holders run exactly as for a launched session, renewing until exit.
  The env file (0600) holds only paths and identifiers, never a credential: `OPS_TOKEN_FILE`,
  `MCP_GATEWAY_TOKEN_FILE`, `MESSAGING_TOKEN_FILE`, `MESSAGING_SESSION`, `TETHER_SESSION_ID` and
  `TETHER_INSTANCE_HANDLE`. Point the agent's messaging MCP at
  `messaging mcp --token-file $MESSAGING_TOKEN_FILE --session $MESSAGING_SESSION`.
- One JSON line is printed: the session, principal, env, facts (`token_jti`, for Ops's
  `assignment_bind`) and readiness. A local instance has no Tether session to wake, so `wake` is
  `manual_no_target`; with `--mailbox-dir`, pointers are appended to `<dir>/<id>.pointers.jsonl`.
- On exit the holders stop and the tokens expire on their own (about 15 minutes). `--close-on-exit`
  revokes the family instead.

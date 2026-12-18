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

- resolves the session's address with `GET /v1/whoami` (its own token: `messaging.agent,messaging.read`);
  until that answers, readiness reports `endpoint_unbound` and the start is retried every 30 s;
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

`inbox`, `receipt`, `reply` and `wake` are Tether's, each from a real call: whoami for inbox, the
alerts connection for wake, and whoami plus the agent's `session_mcp` messaging server for receipt
and reply. `read` and `post` are Ops's to prove with the session's own token; they never count
toward `runtime_ready`. The launch context `capabilities` (comma-separated) chooses which rows
`runtime_ready` requires; all of them when absent.

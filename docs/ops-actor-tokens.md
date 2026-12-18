# Ops actor tokens (per-launch Warden holder)

System-alignment S12; ported from seat-host#37 onto the lifecycle bus (`docs/lifecycle.md`). A lifecycle module (`cmd/tether/opsactor.go`) over `internal/opsactor`; no session code changes. Off unless the `ops_actor` config block is present.

```yaml
config:
  ops_actor:                       # inline settings, or: config_file: /path/ops-actor.json (re-read at every launch)
    warden_cmd: /path/to/warden
    warden_url: https://warden.nanite.cloud
    agent_credential: /path/to/launcher.parent   # the host's launcher agent parent, 0600
    agent_sub: agent:tether/<host>               # enrolled once by an approver
    state_root: /path/to/tether-data             # actors/<session>/{state,out}
    ops_url: https://ops.nanite.cloud/mcp        # optional, exported as OPS_URL
    gateway:                                     # optional: the session's MCP gateway token
      scopes: mcp-gateway.use,mcp-gateway.ops.read,mcp-gateway.registry.read,mcp-gateway.shared-services.read
      audience: mcp-gateway                      # default
      ttl: 24h                                   # grant lifetime, default 24h
    messaging:                                   # optional: the session's own Messaging token (docs/mailbox.md)
      scopes: messaging.agent,messaging.read
      url: https://messaging.nanite.cloud        # exported as MESSAGING_URL; the mailbox pump uses it
```

- **Pre-start hook** (bounded 20 s by the bus, never fatal): starts `warden actor hold` for the session (warden#18), waits for the first token, adds `OPS_TOKEN_FILE`, `OPS_TOKEN_STATUS_FILE` and `OPS_URL` (paths only) to the agent environment, and records the fact `token_jti` (the holder's first token id, an identifier) for the launch API to return, so Ops writes it on the Registry correlation.
- **Events, once each:** `session.exited` stops the holder (the last token expires within 15 minutes); `session.closed` stops it and runs `warden actor revoke` (the credential family is revoked; Ops denies it within its refresh window); `session.detached` stops the holder and never revokes (agents keep running); `session.reattached` restarts the holder from disk and never revokes. A failed revoke is retried by the bus.
- **Principals:** `session:tether/<seat>/<id>` (`session_prefix`), parent `agent:tether/<host>`. The session's rotating parent stays in `state/` (0700) and never reaches the agent.
- **Gateway (optional):** after the first ops token, the session files its own grant request for the
  gateway audience once (`warden request --credential <state>/session.parent`; ground tier under the
  fleet's self-grant policy) and a second `actor hold` on the same state dir keeps
  `<state_root>/actors/<id>/out/gateway.token`; its path is exported as `MCP_GATEWAY_TOKEN_FILE` (also
  when the grant failed, so the MCP bridge names the missing file). Only the ops holder revokes; the
  family revocation at close ends both tokens, and `gateway-status.json` is then marked `revoked` (with
  `revoked_at`), or revoked through Warden itself should its family ever differ. List only scopes for upstreams the gateway serves.
- **Messaging (optional):** the same grant path and a third holder: `out/messaging.token`, exported as
  `MESSAGING_TOKEN_FILE` with `MESSAGING_SESSION` (the session id) and `MESSAGING_URL`. Closed like the
  gateway (`messaging-status.json`). The runtime's mailbox pump (`docs/mailbox.md`) reads it by path.
- **Ops lease heartbeat (optional, `ops_lease {url, interval_seconds}`):** while a launched session has a
  run in progress, the runtime calls Ops `session_heartbeat` with the session's own ops token every
  `interval_seconds` (default 120; Ops leases last 300 s). `url` is the Ops MCP endpoint the session's
  tools use (e.g. `http://127.0.0.1:8994/mcp`). It never opens, re-opens or closes a lease: before the
  agent's `session_open`, or after its lease expired or closed, the call fails and is only logged (Ops
  answers `lease_expired` with the remedy). Added after the live 0063 run, whose lease expired during a
  six-minute first turn (CW-20261218-0053 #32383). With `always_seats: [ops-lead, ops-dispatch, ops-landing]`
  those duty seats' leases are renewed for the whole life of a running session, idle or not (a duty seat
  waits for work between turns); a stopped or archived session is never renewed.
- **Grant renewal (`grant_renew`, default 12h):** `warden actor hold` enrolls a session once, with a grant
  that lasts `grant_ttl` (default 24h), and never asks again. While a session's holder runs, the host renews
  each of its grants (ops, and gateway/messaging once granted) with the session's own self-request
  (`warden request --credential <state>/session.parent`, ground tier for session principals). The marker
  `state/<name>.granted` records the last grant. A reattached session whose grant is old or unknown
  renews at once. Before this, a session that lived past 24h lost its tokens (CW-20261218-0053 #32556).
- **Switch:** use `config_file` to turn the holder on or off without a restart (a missing file is off).

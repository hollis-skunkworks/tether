# Ops actor tokens (per-launch Warden holder)

Ported from seat-host#37 (system-alignment S12; plan section 1, items 1 to 5). Off unless `<root>/ops-actor.json` exists; read at every launch, so on/off needs no restart.

```json
{"warden_cmd": "/path/to/warden", "warden_url": "https://warden.nanite.cloud",
 "agent_credential": "/path/to/launcher.parent", "agent_sub": "agent:tether/<host>",
 "ops_url": "https://ops.nanite.cloud/mcp"}
```

- **Session id first.** `OpenSession` assigns the id, then starts the session's holder (`warden actor hold`, warden#18) and waits up to 20 s for the first token. A holder that cannot start is logged; the launch goes on. The open answer (`Status.token_jti`) carries the holder's first token id, an identifier only, so Ops can write it on the Registry correlation.
- **Agent environment** gets paths only: `OPS_TOKEN_FILE`, `OPS_TOKEN_STATUS_FILE`, `OPS_URL`. The session's rotating parent stays in `<root>/actors/<id>/state` (0700).
- **Lifecycle, once each.** Agent exit or stop: the holder stops (no more renewals; the last token expires within 15 minutes). Archive (session closed): `warden actor revoke` revokes the credential family, which Ops denies within its refresh window. Host restart with agents still running: reattach restarts the holder from disk and never revokes. Host shutdown stops holders without revoking.
- **Identity.** One launcher agent per host (`agent:tether/<host>`), enrolled once by an approver. Sessions are `session:tether/<seat>/<id>` (`session_prefix` to change).
- `GET /sessions/{id}` shows `token_jti`; the token file and parent are never in an API answer.

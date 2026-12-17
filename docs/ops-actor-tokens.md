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
```

- **Pre-start hook** (bounded 20 s by the bus, never fatal): starts `warden actor hold` for the session (warden#18), waits for the first token, adds `OPS_TOKEN_FILE`, `OPS_TOKEN_STATUS_FILE` and `OPS_URL` (paths only) to the agent environment, and records the fact `token_jti` (the holder's first token id, an identifier) for the launch API to return, so Ops writes it on the Registry correlation.
- **Events, once each:** `session.exited` stops the holder (the last token expires within 15 minutes); `session.closed` stops it and runs `warden actor revoke` (the credential family is revoked; Ops denies it within its refresh window); `session.detached` stops the holder and never revokes (agents keep running); `session.reattached` restarts the holder from disk and never revokes. A failed revoke is retried by the bus.
- **Principals:** `session:tether/<seat>/<id>` (`session_prefix`), parent `agent:tether/<host>`. The session's rotating parent stays in `state/` (0700) and never reaches the agent.
- **Switch:** use `config_file` to turn the holder on or off without a restart (a missing file is off).

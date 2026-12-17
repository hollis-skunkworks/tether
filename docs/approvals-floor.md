# Approvals: allow with a hard floor

Tether v2 answers an agent's `session/request_permission` itself (ported from Seat Host, `internal/host/autoallow.go`; owner decision 3 in CW-20261216-0001 #31000: keep allow-with-floor, ratchet later).

For every request, in this order:

1. **Hard floor.** A request whose tool or command matches the floor is refused (reject option), whatever the mode and whether or not the session asks. The run's telemetry records the decision as the reason (`hard floor: ...`) and the host logs a `permission denied (hard floor)` warning with seat, session, run, tool and command.
2. **Unattended auto-allow.** With `approvals: allow` (the default for `tether serve`), a session that is not ask-gated is answered with allow-once, logged (`permission auto-allowed`) and recorded as `auto-allow`.
3. **Approvals queue.** A session with its `ask` toggle on, a seat in `ask_seats`, or any session under `approvals: ask` (also the library default when `Config.Approvals` is empty) sends the request to the approvals queue as before.

Every decision lands in the run telemetry (`approvals[]` in `telemetry/<day>.jsonl`) and the host log.

## The built-in floor

Commands (matched against the command text the adapter shows: Claude `rawInput.command`, Codex argv): `rm -rf` of `/`, `~` or `$HOME`; `rm --no-preserve-root`; `mkfs`; `dd of=/dev/...`; piping `curl`/`wget` into a shell; deleting, moving over, truncating or redirecting into `/srv/data/backups` or fleet releases (reads are fine); `git push` with force, mirror, `+ref`, or to `main`/`master`/`release`; `gh repo delete`; `gh release delete`; `DROP DATABASE|SCHEMA`.

Tools (any MCP server prefix stripped): `registry_record_delete`, `registry_retention_run`, `workspace_delete`, `tesseract_workspace_delete`.

A tool that runs without asking is not checked: the floor sees only requests the agent raises. Tighten the agent's own permission rules for those.

## Configure

In the `tether` settings:

```json
{
  "approvals": "allow",
  "ask_seats": ["designer"],
  "floor": {
    "commands": [{"pattern": "\\bsystemctl\\s+(stop|restart)\\b"}, {"pattern": "/etc/secret", "write_only": true}],
    "tools": ["deploy_prod"],
    "no_defaults": false
  }
}
```

`commands` and `tools` add to the built-in list; `no_defaults: true` replaces it. `write_only` patterns refuse only deleting, moving over, truncating or redirecting into the match. A bad or empty pattern stops the host at start.

## Ratchet and roll back

Add entries to `floor` to ratchet. To fall back to the approvals queue for everything, set `approvals: ask` (the floor still applies).

## The queue

Requests that reach step 3 are pending approvals. `GET /approvals` lists them across all live sessions and `POST /approvals/answer` answers them in bulk (Agent Chat's approvals modal and Requests window use these; the focused chat still answers inline through `/chat/v1`). Both sit under the `tether.session` scope. A call the floor refused or the unattended auto-allow answered is never pending, so it never appears here.

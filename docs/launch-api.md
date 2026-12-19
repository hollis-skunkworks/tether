# Launch API (`/launch/v1`, scope `tether.launch`)

The narrow surface Ops (`launch_request`, `session_send`, `session_status`, `seat_list`) uses to start and steer
sessions on a host. Plan and contract: https://artifacts.nanite.cloud/a/project/agent-system/2026-12-16-s05-tether-v2-plan/latest/tether-v2-plan.md
(section 1). It is the owner session routes reduced to what a launcher needs. Paths below are relative to `/launch/v1`.

A key with `tether.launch` reaches only this surface. A `tether.session` key does not reach it, and a launch key does
not reach `/seats`, `/sessions/*`, `/chat/v1/*` (keys that need both hold `tether.*`). Issue the Ops key with
`scopes: ["tether.launch"]`; the principal id the guard reports is the launch owner (the ledger key).

| Route | Does |
|---|---|
| `GET /seats` | seats with `shape`, `max_sessions`, `open_sessions` and open session ids and states. No seat lock, directory or MCP list |
| `POST /seats/{seat}/sessions` `{launch_id, context?, wait_seconds?, start?, workspace?, predecessor?, handoff?}` | open a new session for this launch (every launch is a new instance, continuity seats included; idle sessions never refuse). **Idempotent on `launch_id` per principal, recorded before anything is created**: a retry returns the same session and its current outcome with `replayed: true`, including `closed: true` / `launch_state: "closed"` or `"failed"`; changed input under the same `launch_id` is `409 launch_conflict`. `context` is up to 16 `[a-z][a-z0-9_]*` keys with one-line values (typically `workstream_id`, `correlation_id`; Ops onboarding adds `job`, `boot_ref`, `guide_ref`, `requesting_task`, and the runtime contract `discussion`, `instance_handle`, `capabilities`); the agent receives them as `TETHER_<NAME>`, plus `TETHER_SESSION_ID` and `TETHER_LAUNCH_ID`. The call waits up to `wait_seconds` (default 25, 0 = no wait) for the first start, so facts a pre-start hook recorded (`token_jti`) are in the response |
| `POST /seats/{seat}/send` `{text, session, queue?, client_request_id?}` | steer or queue a turn; it never opens a session. Result is explicit: `202 {result: delivered|queued, message_id, session, duplicate?}` (a retried `client_request_id` lands once); `409 {result: refused, code: run_active}` when `queue` is false and the agent is mid-turn (a turn in flight is refused at once; right after a turn ends the host waits up to 300 ms for the chat service to release the run slot, so a caller that read `idle` is not refused busy); `409 {result: held, code: maintenance_hold}`; `409 {result: refused, code: session_closed}`; `404 {result: refused, code: not_found}` for a gone session (distinct from busy). Optional `sender` (a label such as `ops-router`, up to 64 characters) is shown to the recipient as `[from <sender>]` |
| `GET /sessions?seat=&state=&launch_id=&workstream_id=&correlation_id=&include_closed=1` | **presence** for routers and monitors: open sessions of this host with the launcher view, `observed_at`, `stale_after_seconds` (30) and `complete: true`. It reads the host's own table: an empty list means none is live, and reading never starts or wakes a session |
| `GET /sessions/{id}` | the launcher view: `id, seat, launch_id, title, context (workstream_id, correlation_id, author_name, ...), observed_at, state, created_at, started_at` (current incarnation), `last_event_at, process_alive, active_run, queued, last_status, closed, token_jti, facts`. No credential, shim path, native reference or retry key |
| `DELETE /sessions/{id}` | close (archive). Only a session this principal opened (`403` otherwise); `?purge` is refused |
| `GET /events?after=N&limit=M` | lifecycle events of this principal's launches, in order, for pull consumers: `{events:[{seq, kind, session, incarnation, reason, last_status, recorded_at, ...}], next, epoch, missed}`. Durable: seq and `epoch` survive host restarts (a new epoch only if the journal was lost); `missed` means compaction dropped events behind the cursor |

The ledger of launches is `<root>/data/launches.jsonl` (mode 0600, write-ahead, compacted). Events come from the
durable lifecycle journal (`docs/lifecycle.md`); push consumers (Ops `session_close_system`) subscribe to the bus instead.

**Session engine routes** (seat-less `POST /sessions`, staging, start/wake/send/nudge/interrupt/hold/checkpoint/
restart/reboot/shutdown/terminate/recover, turn states and reconcile, capabilities) are documented in
[engine.md](engine.md). Receipts add `host, transport, adapter, model, cwd, config_revision, snapshot_digest,
workspace, launch_state, incarnation, recovery, predecessor, handoff, controls`; send results add `turn_id`.

## Presence surface (`/presence/v1`, scope `tether.presence`)

Read-only, for routers and monitors that are not the launch owner: `GET /seats`, `GET /sessions` (presence, same filters), `GET /sessions/{id}` and `GET /events?after=N` (lifecycle events of **every** launch, not only the caller's). No route opens, sends, closes or changes anything. A `tether.launch` key does not reach it, and a `tether.presence` key does not reach `/launch/v1`, `/seats` or the owner routes. Issue the router key with `scopes: ["tether.presence"]` and give the sender (Ops, a `tether.launch` key) the send route. `author_name` stays under `context.author_name` in the view.

**Installations and profiles (S22).** The same scope reads what Agent Chat shows an installer, so a fleet agent can review a host's agents without the owner's installation key: `GET /presence/v1/installations` (`{host, catalog_enabled, installations:[{workspace, name, profile, model, removed}]}`; works without a catalog, listing the boot root) and `GET /presence/v1/profiles` (`{host, catalog_enabled, revision, profiles:[{id, label, model, models, adapter, mode}], templates:[{id, name, summary, skills}]}`). Built from the installer's own GET, so role instructions and skill text are never in them, and the edit concurrency token (`version`) is dropped. Only GET is served (other methods are 405); install, change, remove and restore stay behind `tether.install`. Sessions are the presence list above (the redacted view). No response carries a credential, send key, shim path or native reference.

**Workspace facts (CW-20261219-0017).** `GET /presence/v1/workspaces?source=<absolute path>` reports a prepared workspace source on this host, so a launcher can preflight a remote host's worker mirror before it launches: `{source, resolved, observed_at, mirror:{present, sha256, schema, profile, refreshed_at, age_seconds, repos:[{name, path, ref, commit, clean}], error?}, repos:[{name, path, head, matches_manifest, dirty_count, error?}]}`. `mirror` is the parsed `MIRROR.json` (schema `worker-mirror/1`; `sha256` is of the file's bytes; an unknown schema is reported with `error` and no repos); `repos` is what git finds on disk for each manifest repo (`rev-parse HEAD` and the count of `status --porcelain` entries, run with no hooks, no fsmonitor, no optional locks, no prompt, none of the host's `GIT_*` variables and a 10 s limit per repo). A missing `MIRROR.json` is `200` with `present:false` and no repos. Off by default: with no `tether.workspace_fact_roots` the route is `404 not_configured`. The source is resolved (symlinks evaluated) and must lie inside a resolved fact root (`403 outside_fact_roots`; a missing path inside a root is `404 source_not_found`, a relative one `400 invalid_request`). Each manifest repo path must be relative and resolve inside the source (no escape by `..` or by a link) to a self-contained clone (a plain `.git` directory, no alternates or commondir); an entry that does not is reported with `error` and never read. `MIRROR.json` itself must be a regular file (a link is not followed). Nothing but the parsed manifest fields is returned: no other file content, remote URL, credential or environment.

## Contract test

`scripts/launch_contract.py` runs the same checks against any host URL (Tether v2 `--url .../launch/v1`, or the running Seat
Host with `--mode seat-host` as the baseline) and exits 1 on a failure. `scripts/launch_contract_local.py` starts a
throwaway enforce-mode Tether on loopback with a fixture agent, issues two launch keys and an owner key, checks that the
scopes keep the two surfaces apart and runs the contract. CI runs it.

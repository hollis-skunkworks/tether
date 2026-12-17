# Tether v2 cutover handoff

Cerberus owns deployment, verification on the real instance and rollback.
Obtain the owner's approval of the data plan before a live migration. Build the
artifact from the reviewed `v2` commit using the `build` workflow. The artifact
is named `tether-v2-<sha12>` and contains a `tether` binary and Substrate
manifest. Plan a separate target from legacy Tether and Seat Host.

## Rehearse with a copy

1. Inventory Seat Host's rendered boot directories, continuity files, data root,
   `data/chat.db`, `data/sessions.json`, `data/seat_names.json`, logs and telemetry.
   Include the adapter state that the launch descriptions point at.
2. Make a consistent copy of the chat database with SQLite `VACUUM INTO`. Record
   the source and backup timestamps. Run `PRAGMA integrity_check` and record counts
   from each chat table on the copy. Take a matching copy of the session and
   continuity files at a quiescent point. Leave the originals available for rollback.
3. Mount the copied boot state and data in an isolated directory. Supply a new
   Substrate config with the copied database as `database.stores.chat.sqlite.path`.
   Point `tether.root` to the copied data root and use a distinct shim directory,
   identity database/key and loopback listener. Remove shim process references
   only from the rehearsal copy if the old sockets are still live. If a session's
   `native_ref` depends on adapter state, reproduce that state or exercise resume
   with an intentionally isolated runtime and label the result accordingly.
4. Start v2, check health and authenticate. Cross-check session records with
   chat conversation IDs, messages and lease/attachment rows. Verify `PRAGMA
   integrity_check` and row counts after the chat store starts. Replay a preserved
   conversation and verify one new turn in each required adapter. Test terminate,
   reconnect, resume, hold, native swap, and unhold. Confirm revoked or ungranted
   tools are unavailable when the proxy is configured.
5. Store read-only copies of the legacy Tether session history, Seat Host
   pipeline database, organization, messages, peers and standing grants.
   Tether v2 carries Seat Host session state in place, with grants specified
   through boot descriptions. Keep the archived data until the owner approves
   its retention or disposal.

## Cutover and rollback

| Dependent | Required coordination |
|---|---|
| Surface chat and optional Tether attachment | Point chat at the v2 endpoint with Substrate credentials and verify an attach, approval reply and cancel. Migrate any use of the retired global approval, org, message and policy endpoints. |
| Agent-system launches | Verify rendered boot dirs and adapter argv on the host. Provide any previous implicit MCP tools explicitly in `surface_tools`. |
| shared-services MCP gateway | Coordinate replacement of legacy Tether socket/token identity. Preserve access to Tesseract and Torque via the gateway throughout. |
| shared-services ops | Replace the legacy Tether socket prerequisite in its owning project. |
| Registry and host | Review existing `X-Tether-*` attribution contract before redirecting callers. |
| Surface Nanite mailbox, `modules/tether` and `tetherlink` | Confirm whether each remains on legacy Tether or has its own replacement before retirement. |
| Existing Seat Host agents and tools | Inspect old proxy URLs and preserve address reachability for any attached agent that will outlive the switch. Verify session tokens through the proxy. |

Cerberus should record the version and data paths, take the backup, stage v2
with a separate endpoint, then run the rehearsal gates. Preserve the prior
binary, configuration and endpoint routing until rollback expires. A true
in-place shim takeover needs the same socket/journal files, permissions and
adapter state. Verify it independently before relying on it. An ordinary process
restart with the same approved v2 configuration was exercised in the fixture.

On rollback restore the old endpoint, binary and config. If application data
changed, retain a copy of the v2 writes and restore the pre-cutover backup to
the old data path before resuming writes. Check chat history, attachment state,
health and a real client turn. Retire the old service only after upstream
dependencies are verified and the owner approves.

## Evidence and open items

- Run `python3 scripts/smoke_substrate.py` to verify local identity cookies and
  API keys, HTTP and MCP scope enforcement, and process lifecycle against the
  compiled binary in a temporary directory. The smoke uses Claude and Codex
  **fixture** ACP profiles to check PID-preserving reattach after SIGTERM,
  maintenance holds, restart and stop.
- The Go tests cover ACP turn submission and steering, attachment/stream and
  approval events, shim reattachment and event replay, maintenance, strict
  native resume and proxy grants.
- The [terminal session API](terminal-shim.md) uses the same session scope. If enabled at
  cutover, exercise PTY launch, input, resize, replay, maintenance and
  PID-preserving reattach. Preserve the terminal shim directory and journals
  for any repeat deploy. The native legacy shimcodex, shimagy and mcprecovery
  paths remain follow-ups.
- Verify real Claude and Codex wrappers before scheduling cutover. A
  production-data backup rehearsal is still pending.
- Seat Host chat and adapter ports are in v2 (checked against Seat Host main 8d2d7fb,
  2026-12-17): agent/chat v0.4.1 (`b25e259`, a steered message is always shown in its run),
  the Surface app's bearer key (`011efd2`, `internal/host/surfaceauth.go`: key file
  `Config.SurfaceKeyFile`, default `<root>/secrets/surface.key`) and the claude, codex and agy
  adapter profiles (`72e58ed`, `internal/host/adapters.go`; `internal/acp` is identical).
  agy under `auto` still asks before irreversible actions and relies on the host answering
  them (Seat Host `autoallow.go`), so agy seats rely on the approvals hard floor, which v2 now
  has (`docs/approvals-floor.md`).
- Substrate's BOM pinned agent/chat v0.4.0 while v2 needs v0.4.1; hollis-labs/substrate#110
  moves it. Until that merges, resolve the pin before enabling the BOM check as a CI gate.

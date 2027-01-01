# Lifecycle hook bindings (shared hosts)

Optional integration hooks (`ops_actor`, `ops_close`, `mailbox`, `ops_lease`) hang on the lifecycle bus
(`docs/lifecycle.md`). With no bindings and consumer guard enabled, these hooks select the Ops consumer and unstamped sessions. With guard off, they apply to every session. `lifecycle_bindings` selects, per hook, which principals it applies to.

## Trusted provenance

A session's selector input is `Record.Principal`: the principal the auth guard authenticated on the
launch API call that opened the session (the same value as the launch ledger's namespace). It is stored on
the session record, so it survives restart, reattach and delayed events, and it is copied onto every
lifecycle event and onto the pre-start call. Nothing the caller writes (launch `context`, session id,
seat name, label) is consulted. Owner-opened sessions and launches with no authenticated principal have an
empty principal and are never selected by a binding. The `opened_by` field that owner- and chat-opened sessions
carry for launch grants (docs/launch-api.md, Isolation) is a separate field and is never consulted here.

## Config

```json
"lifecycle_bindings": {
  "shared_host": true,
  "hooks": {
    "ops-actor": {"principals": ["agent:ops/launcher"]},
    "ops-close": {"principals": ["agent:ops/launcher"]},
    "mailbox":   {"principals": ["agent:ops/launcher"]},
    "ops-lease": {"principals": ["agent:ops/launcher"]}
  }
}
```

- Block absent and `tether.consumer_guard` is `log`, `filter`, or `enforce`: hooks and the host `session_mcp` set select sessions stamped `ops` (or `tether.lifecycle_consumer`, if configured) and unstamped sessions. Other stamped sessions receive none. Each selection is logged. With guard off, all sessions retain the legacy behavior. The stamp is caller-supplied policy, not an authentication or security boundary.
- `tether.lifecycle_consumer` defaults to `ops` and must be a valid consumer name.
- Block present: a hook applies only to the listed principals. A hook without an entry applies to nothing.
- An empty block (`{}` or `"hooks": {}`, binding no hook) while any bindable hook is configured stops the start
  (`lifecycle_bindings is empty and ops-actor is configured but has no binding`): it would quietly turn that
  hook off for every session, Ops sessions included. With no bindable hook configured, an empty block starts.
- `shared_host: true`: a hook whose own config is enabled but which has no entry stops the start
  (instead of silently being off, or silently applying to all).
- `mailbox` and `ops-lease` use the session's own ops-actor token, so they are also limited to the sessions
  `ops-actor` selects.
- Invalid blocks (a `null` block, unknown field or hook, empty list, `*`, `anonymous`, malformed principal) stop the start,
  even when no hook is enabled. A half-valid binding never runs.
- Personal and shared integrations are independent: bind each hook to its own consumer's principal.

## What is scoped

pre-start env/paths and holder start; exit/close/detach/reattach handling, including `warden actor revoke`
(ops-actor); Ops `session_close_system` and checkpoint signals (ops-close); the mailbox pump, including the
pumps resumed at startup; the Ops lease renewal list (ops-lease). Events are judged at emit time by the
principal recorded on the event, so a delayed event is not re-judged by later state.

## Adoption (existing Ops host to shared host)

0. Back up the config and the binary.
1. Deploy this version with no `lifecycle_bindings`. At start, right after loading `sessions.json` and
   before any reattach, the host copies the launch ledger's namespace into `principal` on sessions
   recorded before this field existed (`backfillPrincipals`) and writes `sessions.json` durably. Hook
   behavior follows the consumer guard policy above. Launch isolation does take effect, so write the `tether.launch_grants` your
   existing consumers need into this same config change (docs/launch-api.md, Isolation).
   **Check that the principals are durable** before going on: `GET /health` must show
   `principal_backfill.durable: true` and `principal_backfill.error: ""` (`backfilled` and `skipped` count
   the sessions given a principal and those the ledger cannot attribute, such as owner- or chat-opened
   ones). Cerberus checks this field before it enables bindings. If it is not durable (for example
   `sessions.json.tmp` cannot be written), fix the data directory: without bindings the host keeps
   serving, logs the error and retries on the next write of `sessions.json` and the next start.
2. Add the block with the consumer's principal(s) as shown above. Restart. Sessions of other principals now
   get no hooks. With the block present a start whose backfill cannot be made durable is refused, and the
   error names `sessions.json`: an unbound reattach would silently drop the bound hooks.
3. Only then admit the second consumer. Check: its session has no `actors/<id>` dir under `state_root`, no
   `OPS_*` env, and no warden calls in the holder log.

Prerequisite: the principal must be one the guard authenticates (enforce mode, a key per consumer). A host
whose guard is in `off` or `permissive` mode refuses to start with a `lifecycle_bindings` block (or
`tether.launch_grants`): `launch_grants/lifecycle_bindings require auth enforce mode`. Principals are recorded
and matched only when verified, never `anonymous` or the auth-off operator `operator(off-mode)`, and a binding
naming either is refused. Switch `auth.mode` to `enforce` before step 2.

## Rollback

Within this version, remove the `lifecycle_bindings` key and restart: hooks follow the consumer guard policy above. Setting it to `null` (or leaving a bare YAML key) is refused at startup, not read as removal.

To return to an older build, restore the backed-up pre-upgrade config together with the older binary
(docs/launch-api.md, Isolation). An older build refuses `tether.launch_grants` at startup. It ignores
`lifecycle_bindings`, a top-level key it never reads, so every hook applies to every session again. On a
shared host, checkpoint, notify and close (archive) the other consumer's sessions first, in the order
docs/engine.md, Rollback, gives; stopping them is not enough (the previous host reattaches surviving shims).
Older builds apply hooks to every session even without bindings: close other consumers before rollback. `scripts/rollback_config_proof.py` shows
both. The `principal` field on records is ignored by older builds (unknown JSON field); no data migration is needed either way. If a
session was launched while bindings were on and had no hook, it keeps none after rollback until it is
restarted (the holder starts at pre-start or reattach).

## Limits

Sessions that predate the field and are not in the launch ledger have no principal; under bindings they are
unbound. Terminal-transport launches do not run the pre-start hooks and are unchanged.

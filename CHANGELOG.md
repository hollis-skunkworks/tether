# Changelog

## Unreleased

- Private Agy sessions support existing single-file logins when the unified pair is absent (CW-20270101-0313).

- Consumer-guarded hosts scope Ops lifecycle hooks and session MCP to the configured consumer and legacy unstamped sessions (CW-20270101-0342). Proposed release: v0.8.1.

- Linux engine builds include fleet-install targets for config and SQLite backups, service restart and binary rollback (CW-20270101-0158).

- Private Agy sessions can use the host's unified file login via `tether.agy_login_dir` while keeping settings and history private (CW-20270101-0289).

- **Launch stamping (realignment B2).** `context.task_id` and `context.role` (with `workstream_id`, `correlation_id`, `consumer`) reach the agent as `TETHER_TASK_ID`, `TETHER_ROLE`, `TETHER_WORKSTREAM_ID`, `TETHER_CORRELATION_ID`, `TETHER_CONSUMER`, and `GET /sessions` filters by `task_id=` and `role=`. Header values in a seat's `.mcp.json` may name `${TETHER_<NAME>:-default}`; the host expands them for ACP agents (Claude and Codex), so every MCP call can carry the launch's IDs. An unset name is an empty header, never a failed start.

- **Steer during an agent-started run is explicit.** A `run_agent_*` run (the agent's own turn after background work reports back) cannot take an ACP steer. Steer now answers `409 agent_turn` instead of `no_active_run`, and steer with `fallback: queue|interrupt` applies the fallback instead of failing.

- **`consumer_by_principal`.** Maps an authenticated principal id to a consumer for calls without `X-Tether-Consumer`: opens are stamped and lists filtered as if the header were sent (the header wins). Guard log lines add `consumer_source`.

- **Consumer guard `filter` mode.** `tether.consumer_guard: filter` refuses only an open with no consumer (`400 consumer_required`), filters lists and events to the `X-Tether-Consumer` header's consumer when present (no header: everything, logged; break glass: everything even with a header), and only logs session reads, sends and controls. A step between `log` and `enforce`.

- **Nanite adapter profile.** `adapters.nanite: [<nanite>, "acp"]` (nanite >= v0.22.0) now sets the seat's model and effort through the ACP options `model` and `effort`, with ask mode `default`. Steering follows what nanite advertises at initialize (v0.23.0 and later). Note: in a private workspace session nanite needs its provider key reachable without the host's HOME and XDG config (see CW-20261227-0015).

- **A turn in flight keeps its run id across a host restart.** Reattach rebuilt the in-flight turn with an empty run id, so the launch view showed `active_run: null` while the agent worked and a steer answered `steered` with an empty `message_id` (the steer itself was delivered). It now keeps the recorded `active_run`.

- **Auth off: launcher ownership is open (fixes a regression on auth-off hosts).** When auth is not enforcing, every launch-API caller (any key, or none) reads, lists, steers, sends to, controls and closes every session; launcher ownership and grants apply only under auth enforce. Scoping between consumers is the consumer guard. Before, a presented key still authenticated with auth off, so one personal agent's key got 404 on sessions another key launched.

- **Consumer guard (`tether.consumer_guard: off|log|enforce`, default off).** Callers name themselves in `X-Tether-Consumer`. Opens stamp `context.consumer` (and are refused without one), lists and events are filtered to the caller's consumer, and reads, sends and controls of another consumer's (or an unstamped) session are refused. Break glass: `?any_consumer=1` or `X-Tether-Any-Consumer: 1`, every use logged. `log` mode records what would be refused without refusing; `/health` reports counters. Policy, not security. See docs/launch-api.md.
- **Runtime choice on the launch route.** `POST /launch/v1/seats/{seat}/sessions` (and `POST /launch/v1/sessions` with `seat`) take `choice: {runtime, model?, effort?}` from the seat's `runtime_choices`, fingerprinted with the `launch_id` and reported in the receipt; `GET /launch/v1/seats` lists each seat's `runtimes`. Errors name what is offered. With an agy runtime in a seat's `runtime_choices`, launchers can open Agy.
- **Steer fallback.** `mode: steer` takes `fallback: queue|interrupt` on `POST /launch/v1/sessions/{id}/send` and `POST /launch/v1/seats/{seat}/send` (which also gains `mode`), for agents without ACP steering (agy).

- **List one consumer's sessions: `?consumer=` / `?context.<key>=`.** `GET /launch/v1/sessions`, `/launch/v1/events`, `/presence/v1/sessions` and `/presence/v1/events` filter by the session context stamped at open. Not an access check: it's how each system scopes to its own agents when auth is off.
- **Docs:** `install_catalog` requires auth enforce mode; with auth off, remove it from the config.

- **Owner and chat opens accept `context`.** `POST /seats/{seat}/sessions` (owner) and `POST /seats/{seat}/send` when it opens a session take an optional `context` object, with the launch rules ([a-z][a-z0-9_]* keys, at most 16, one-line values). It's stored like launch context, shown in session and presence views, and given to the agent as `TETHER_<KEY>`. Pass-through for consumer stamping (for example `consumer: tachyon`); no access checks.

- Launch API isolation: reads, seat send and controls follow the owning principal; explicit `launch_grants`; presence session view redacted. See docs/launch-api.md, Isolation.

- **Lifecycle events are redacted per reader (fixes a leak that predates this release).** `GET /presence/v1/events`
  served raw journal entries to every presence reader, including `transcript_ref` with `#native=<native session id>`.
  This was already present on 0ba77a1, before launch isolation and lifecycle bindings, and is fixed here. Now:
  presence events carry no native reference and no `principal` (no in-repo consumer reads it from presence), and a
  closing principal in `actor` reads `launcher`. On `/launch/v1/events`, only the launching principal gets the
  native reference; a grantee gets the locator without it. The journal and in-process hooks are unchanged.

- **Principal backfill is durable and runs before reattach.** Sessions recorded before `principal` existed
  take the launch ledger's namespace while the host loads `sessions.json`, before any agent is reattached,
  and the change is written with fsync. If it cannot be written, a host with `lifecycle_bindings` refuses to
  start (the error names `sessions.json`); without bindings it serves, logs the error and retries on the next
  write and start. `GET /health` reports `principal_backfill: {backfilled, skipped, durable, error}`; check
  `durable: true` before enabling bindings. Previously a failed write was ignored and the backfill ran after
  reattach.

- **Rollback restores the config with the binary.** An older build refuses to start with `tether.launch_grants`
  (strict config) and silently ignores `lifecycle_bindings`, so redeploying the previous binary alone is not a
  rollback. Migration order: upgrade without bindings first so principals backfill; add grants and presence keys
  before relying on isolation; write `launch_grants` only together with the new binary. Until bindings are
  enabled, rollback is config plus binary only; on a shared host with bindings, first checkpoint, notify and
  close (archive) the second consumer's sessions (docs/engine.md, Rollback). Stopping them is not enough. Proofs:
  `scripts/rollback_config_proof.py`, `scripts/two_consumer_matrix.py`.

- **Launch grants reach owner- and chat-opened sessions (`opened_by`).** A session opened through `POST /seats/{seat}/sessions`,
  a seat send that opens one, or the MCP tool `tether_session_launch` now records the guard-verified `tether.session` principal as `opened_by`. With no launch
  record, the launch API treats that principal as the owner, so a `tether.launch_grants` entry naming it (for example
  Tachyon's launch key granted `control` on its own session key) can read, send to and control the session. Nothing is
  implicit; events of these sessions carry no native reference for any reader (only a ledgered launch owner gets it).
  Background opens (mailbox, monitor), unauthenticated opens and records from before the upgrade stay unreachable. Lifecycle `principal` and `lifecycle_bindings` are unchanged. See docs/launch-api.md, Isolation.

- **Grants and bindings need verified principals and enforce mode.** One provenance rule now decides the launch
  `principal` and `opened_by`: only a principal the guard verified, never `anonymous` or the auth-off operator
  `operator(off-mode)` (previously the launch principal took any non-empty id, including that synthetic one). It
  applies when a principal is written, backfilled and matched. `tether.launch_grants` naming either id is refused.
  A host with `launch_grants` or a `lifecycle_bindings` block refuses to start unless its auth guard is in enforce
  mode (`launch_grants/lifecycle_bindings require auth enforce mode`). Launch replay is unchanged. See
  docs/launch-api.md, Isolation (Provenance). An empty `lifecycle_bindings` block next to a configured
  bindable hook is refused too, since it would silently turn Ops hooks off.

- **Bind optional lifecycle hooks to authenticated principals (`lifecycle_bindings`).** On a shared host,
  `ops_actor`, `ops_close`, `mailbox` and `ops_lease` can be limited to sessions launched by named,
  guard-verified principals; other sessions get no actor, token paths, lease traffic or revoke. The session
  record and every lifecycle event now carry the launching `principal`. No block: unchanged. See
  `docs/lifecycle-bindings.md`.

- **Known limitations and follow-ups (launch isolation, grants, lifecycle bindings).** Agreed with tether for
  this release:
  - `last_status` may carry an agent's resume-error text verbatim; if an agent puts its native session id there,
    presence can show it. The scrub is deferred.
  - The owner and chat routes have no checkpoint route. Checkpoint a chat-opened session through the launch API
    using the opener's own launch-authorized principal (a dual-scope key), or a launch key with a `control` grant
    on that opener. A `read` grant alone gets 403. If neither is available, use the owner-handoff /
    loss-acceptance fallback (docs/engine.md, Rollback). Terminal sessions return 409 (separate case).
  - The start-up backfill trusts the ledger namespace of legacy records, which assumes the stock libauth guard.
    Follow-up: mark modern launches in the ledger.
  - The `lifecycle_bindings` null check re-reads `SUBSTRATE_CONFIG`, so it assumes a stable regular file. It
    follows Substrate's own map decode (merge keys included); for a file with keys that decode rejects, which
    Substrate already refuses at start, it falls back to the key's YAML node as hardening of the helper.
    Follow-up: Substrate's config module should keep explicit nulls, so the re-parse can be removed.
  - Older builds ignore `lifecycle_bindings`: rolling back a shared host with bindings must first close (archive)
    the second consumer's sessions (docs/engine.md, Rollback).
  - Not in this release: chat isolation between two chat consumers on one host; OS-user and workspace isolation
    (every session runs as the host's OS user); per-seat Tachyon launch keys on the pilot.
  - CI follow-ups: `scripts/two_consumer_matrix.py` and `scripts/rollback_config_proof.py` are not yet in
    `build.yml`. F6 (the matrix exit code on an unlisted KNOWN, an environment allowlist for fixtures) goes with
    that, and GitHub CI's shallow checkout means the rollback proof needs a fetch-depth input on the Substrate
    go-app-build test job.

- **Choose the provider, model and effort per session (`runtime_choices` in `launch.json`).** A seat can list the
  runtimes it offers, the default first. `GET /seats` reports them, and `POST /seats/{seat}/sessions` takes
  `{runtime?, model?, effort?}`. The session records its choice (`choice`) and keeps it through restarts and
  a later change of the seat's default. A model the agent refuses fails the start instead of running another
  one. This also applies the model to Claude. Seats without `runtime_choices` behave as before: their `model` is
  still not applied to Claude, which runs its account default or `ANTHROPIC_MODEL`.

- **Source-address allowlist (`tether.allowed_peers`).** An engine bound to a tailnet address can answer its
  HTTP API only to named peers: a list of CIDR prefixes (a bare address is one host). Every other TCP peer gets
  `403 peer_not_allowed` on every route, before identity, auth or scopes, so no key is needed for the refusal
  and none is checked; one log line per refusal names the peer and path, never a header. Only the TCP peer
  counts, never `X-Forwarded-For`. A host firewall cannot do this on a tailnet (tailscaled accepts
  `tailscale0` traffic before ufw), and there the source address is bound to the peer's WireGuard key. An
  invalid entry stops the engine at startup. Empty or absent (the default): no restriction, as before.

- **Workspace facts pass through the mirror's Go module cache record** (`mirror.go`: `modcache`, `modules`, `complete`, `filled_at`) so a launcher's remote preflight can require a filled cache (CW-20261219-0017).
- **Workspace facts on the presence surface (`GET /presence/v1/workspaces?source=`, `tether.workspace_fact_roots`).**
  Ops can preflight a remote host's prepared worker mirror before it launches there: whether `MIRROR.json` is
  present, its digest, schema, profile and age, and for each mirrored repo the actual HEAD, whether it matches
  the manifest and how many status entries it has. Read only, `tether.presence` scope, and only for sources that
  resolve inside the configured roots (off by default: `404 not_configured`). Repo paths that escape the source
  are reported per repo and never read; a repo whose local git config could run a command or read another file
  (filters, includes, hooks path, fsmonitor, credentials and URL rewrites) is refused and never status'd, and
  the host's system and global git config are not used. Each repo also reports its hook count, alternates and
  whether its remote URL carries userinfo (never the URL); `complete` says every listed repo was inspected.

- **Session grants are renewed while the session lives (`ops_actor.grant_renew`, default 12h).** `warden
  actor hold` enrolls once with a 24h grant and never renews it, so a session living past 24h lost Ops,
  gateway and messaging tokens (the PM's session, 18 December). The host now renews each grant with the
  session's own self-request before it ends, and at once for a reattached session with an old grant.

- **`ops_lease.always_seats`.** Duty seats (ops-lead, ops-dispatch, ops-landing) wait for work between turns;
  their Ops lease is now renewed for the whole life of a running session, idle or not, when listed.
  Other sessions are still renewed only while a run is active; stopped or archived sessions never.

- **Ops lease heartbeat (`ops_lease`).** While a launched session has a run in progress, the runtime renews
  its Ops lease with the session's own ops token (`session_heartbeat` is per credential family) every
  two minutes, so a long turn no longer outlives the 300 s lease (the 0063 worker's status_post and
  session_close were refused after a six-minute first turn). Never opens or closes a lease. Off unless
  configured.

- **Mailbox rechecks woken mail every minute.** Mail the agent picked up after a wake left the pending set
  only at the next rewake (15 min), so readiness `mailbox.pending_ids` over-reported (seen live on the
  0063 run). Woken mail is now reread at most every minute (`Config.Recheck`), spending no turn and
  whatever the session's state, and dropped once read.

- **Mailbox start retries from 1 s.** After a host restart the pump's first whoami can precede the
  reattached holder's new token; the retry now backs off from 1 s to 30 s instead of waiting 30 s, so
  pickup resumes within seconds (the mailbox proof's M7 took 30 s in CI).

- **Mailbox proof against the compiled binary** (`scripts/mailbox_proof.py`, in CI): per-instance readiness,
  a misbound endpoint never ready, the agent's environment (token paths, no parent), exact-session wake,
  batching, manual read and echo, host restart with mail sent while down, close with pending ids and
  revoke, and no process left behind.

- **Instance readiness only on the instance's own endpoint (CW-20261218-0053 #32234).** The mailbox accepts
  whoami only when the endpoint is bound to the session's own principal (and named `<seat>.<handle>@…`
  when the launch gave a handle); a shared seat endpoint stays `endpoint_unbound`. Readiness also returns
  the session's `mailbox` state (cursor, pending ids), readable after close for takeover accounting.
  `tether attach` applies the same check. Proven on one engine: two same-seat instances each receive
  only their own mail.

- **Launch context holds 16 entries (was 8).** Ops's onboarding launch sends up to seven keys and the
  0056/0057 runtime contract adds `discussion`, `instance_handle` and `capabilities`; eight refused that
  launch with a 400. Readiness also returns `discussion` and the verified `messaging_address`.

- **Manual local attach (CW-20261218-0056).** `tether attach --ops-actor <file> --seat <seat> --handle <h>`
  gives a local agent the same per-instance identity and renewable grants as a launched session (ops,
  gateway and messaging holders under `session:tether/<seat>/local-<h>-<rand>`, each instance its own
  family), writes a 0600 env file of paths, prints readiness (wake is `manual_no_target`), and with
  `--mailbox-dir` records mail pointers. No host or Substrate config needed. See `docs/mailbox.md`.

- **Mailbox: runtime-owned Messaging pickup and wake (CW-20261218-0056/0057).** A launched session can
  hold its own Messaging token (`ops_actor.messaging`, a third holder on the session's parent:
  `MESSAGING_TOKEN_FILE`, `MESSAGING_SESSION`, `MESSAGING_URL`). With the `mailbox` block, the runtime
  watches the session's alerts, dedupes them, rechecks mail is still unread immediately before
  spending a turn, and wakes exactly that session with a pointer (never message text); busy, paused
  and stopped sessions hold the wake, own sends and other sessions' mail never wake it, and cursor
  and pending mail survive a restart. `GET /launch/v1/sessions/{id}/readiness` returns the capability
  matrix from real probes. See `docs/mailbox.md`. Off unless configured.

- **Reattach records the shim pid.** Sessions whose agents outlived a host from before shim pids were
  kept had none in their record; on reattach the pid is now looked up from the socket (the lookup
  recovery already used) and persisted, so records describe themselves.

- **`runtime.mcp_config` must be inside the work dir.** An absolute or escaping path was joined onto the
  workspace work dir (`/etc/x.json` became `<work>/etc/x.json`) and failed only at start; it is now a
  `400` at launch. Use a relative path inside the work tree, or `"session"` for the host's trusted set.

- **A failed launch stays failed.** A launch refused because its first turn could not be read was
  archived and then marked failed; the archive's Closed event moved it on to closed (failed -> closed is
  allowed), so a retry or replay reported "closed" and the 422 itself could race to say so. It is now
  marked failed before the archive, and a Closed event no longer overwrites a failed outcome.

- **Close when idle (CW-20261218-0049).** `POST /launch/v1/sessions/{id}/close {when: "idle"}` closes a
  launched session once its running turn ends and nothing is queued (202 closing, then archived by the
  host; 200 closed when already idle). Queued input refuses it; new input is refused while closing. Lets
  Ops free a one-shot profile slot on the worker's own session_close, which runs inside its final turn.

- **No telemetry after Shutdown.** A turn writes its run record from its own goroutine after it ends;
  Shutdown now waits for a write in progress and refuses later ones, so nothing is written under the
  host root once it returns. Fixes an intermittent CI failure (a test's TempDir cleanup racing a late
  telemetry write).

- **Gateway status closed with the session (CW-20261218-0045).** On close, after the ops revoke, the
  gateway holder's `gateway-status.json` is marked `revoked` with `revoked_at` (same credential family,
  already denied by the ops revoke; no second Warden call), or revoked through Warden if its family
  differs. It used to read "active" after the family was revoked.

- **Staging publishes on macOS (CW-20261218-0032).** A staged upload is renamed into place while still
  owner-writable and sealed (0555) right after, under the store lock; macOS and BSD refuse to rename a
  directory without write permission on it, so `POST /staging` answered 500 there. An entry that cannot
  be sealed is withdrawn. Integrity (digest and tree digest), concurrency and sealed modes are unchanged.

- **MCP wake and steering parity (CW-20261218-0011).** `tether_session_send_turn` takes `mode`
  (`now`, `queue`, `steer`); its description claimed steering but it only ever sent in `now` mode
  (refused while busy). New `tether_session_wake` and `tether_session_interrupt`. The launch API and
  MCP share one send dispatch (`Host.SendMode`).

- **MCP for launched sessions (CW-20261218-0011, pilot 0014 gap 3).** `runtime.mcp_config: "session"`
  gives a seat-less session the host's trusted `session_mcp` set (strict), with `${VAR}` expanded from
  the session's own environment (allow-listed names; anything else fails the start). The ops_actor
  holder can keep a per-session MCP gateway token (`gateway` setting): one self-grant request, a second
  holder on the same state dir, `MCP_GATEWAY_TOKEN_FILE` exported. Pairs with `mcp-http-stdio
  --token-file` (agent-system 8cf385f).

- **Two-phase launch: bind the launch before it runs (CW-20261218-0011, pilot 0014 gap 2).** A prepared
  launch (`start: false`) may carry its `first_turn`; it is queued at launch and runs only after
  `POST /sessions/{id}/start`, which takes `context` (once, before the first start; a different value or
  a change after start is `409 context_conflict`). A launcher registers its correlation with the session
  id and passes it at start, so the agent gets its own `TETHER_CORRELATION_ID` (and
  `TETHER_PARENT_CORRELATION_ID`) and its first turn runs after registration.

- **Wake and steering parity (CW-20261218-0011).** Wake resumes a stopped session's paused queue like
  start, so Ops and monitor messages queued while it was stopped are delivered (they stayed queued
  until an owner start). `/chat/v1` send now to an agent that cannot steer answers
  `409 steer_unsupported` instead of falling back to `run_active`. codex-acp is known to steer, so a
  codex session offers steer before its first start; receipts, capabilities and chat give one answer.
  A shim socket path over the unix limit fails at once with the reason instead of after 15 s with
  "the shim did not come up: <nil>".

- **Session engine (CW-20261218-0011, design 2026-12-18).** `POST /launch/v1/sessions` launches a
  runtime without a seat in a private workspace (new, prepared copy or staged file set; private HOME,
  scratch and native runtime state; read-only resources with an honest protection report), with
  prepare/start separation and a credential-free receipt. Launches are recorded in a write-ahead
  ledger before anything is created: retries return the session and its current outcome
  (including failure and closure), changed input conflicts. Idle sessions never refuse a launch;
  only `tether.admission` limits do (429). Turns are persisted before dispatch with explicit states
  (accepted, queued, dispatched, acknowledged, completed, failed, cancelled, refused, uncertain)
  and reconciliation; nothing is blindly replayed. Controls per session with incarnation targeting
  and explicit capabilities: wake, nudge, send/queue/steer, interrupt, hold, checkpoint, stop,
  restart, reboot, shutdown, terminate, recover (reattach, takeover, restore). A failed shim dial
  keeps recovery evidence instead of clearing it. Successor launches carry a predecessor reference
  and a handoff acknowledged on the first turn. Lifecycle journal is durable; an optional relay
  publishes to Shared Events. Terminal sessions launch seat-less too. Agents no longer inherit the
  host's `TETHER_*`, `OPS_TOKEN_*` or `SUBSTRATE_CONFIG`. See docs/engine.md.

- Port of seat-host d6fbad7, the part not already in v2 (the approvals hard floor landed in #675):
  a strict resume that fails while a handoff is pending starts a fresh native session, keeps the
  handoff for the first turn and clears strict (CW-20261204-0014). Strict with no handoff still
  fails and loses nothing. Seat messaging limits, wake and routing are not ported, by plan
  (shared-services messaging).
- Port of seat-host 1b042b9 (a replaced native session is announced after the turn that caused it):
  v2 already carried it; it still lost the race at the end of the turn (the announcement bumps the
  conversation generation and could abort a run the chat service had not yet ended, 3 of 150 runs of
  `TestTurnThatReplacesTheNativeSessionIsNotCancelled`). The announcement now waits until the service
  has taken the run's terminal event (0 of 300).
- Port of seat-host 981bc60 (owner plan CW-20261216-0001 #31000): a seat that moved runtime
  (Codex to agy) starts a fresh ACP session from its continuity files instead of refusing to start.
  The record (conversation, queue, held cards) is kept, `strict_resume` is cleared and the old
  native session is remembered in `previous_native` (`<agent>:<ref>`). This replaces v2's refusal
  ("Only the operator can authorize loss of native context"): nothing is lost, and a refusal left
  the session stopped for good. The same agent still fails a strict resume it cannot read.
- Port of seat-host e5a7c9a: an agent-started run has a `run_agent_` id of its own in the host's
  run records (v2 already issued it; the run-record test now guards it, so nothing downstream that
  keys decisions by run can see two runs of a session share an empty id).
- **CI builds on our self-hosted runners and embeds `vcs.revision`.** Pins Substrate `go-app-build` to e450ffe (self-hosted test and build jobs, `-buildvcs` so the binary reports its commit, setup-go cache off) and Go 1.26.12; ported from Seat Host 7484d15/ae4ca82.
- **Busy means the agent is working on a turn.** The host declares the Claude adapter's AIR
  capabilities `backgroundSubagents` and `asyncTasks`: a run ends at the agent's reply even while
  background work goes on. A turn the agent starts by itself is published as a run of its own
  (`run.start` meta `origin`, `started_by: "agent"`, `cause`; no user message); before, its output
  was dropped and its approvals were cancelled. Send now (`delivery: "now"`) reaches the running
  turn through `_session/steering`. The conversation carries the agent's background commands as
  `agent.background`. After Stop, a new turn no longer meets `run_active` while the chat reads idle.
  Needs agent/chat v0.4.0.
- **Seat messaging: the hop limit counts answers between two seats, not the whole chain.** A message
  sent during a peer-started run used to take the chain's hop + 1 whoever it went to, so a hand-over
  to a third seat, or an Orchestrator's fan-out, ran into `hop_limit` after three links (37 refusals
  on the agent-os host in a day, almost all of them ordinary work). Now `hop` grows only when the
  message answers the seat whose message started the run (default `hop_limit` 6), and a new `depth`
  counts every link, with its own `depth_limit` (default 16, refusal reason `depth_limit`). Both
  refusals carry a `detail` that tells the sender what to do. Depth travels between hosts (`depth` in
  the envelope); from a host that predates it, the carried hop counts as both. Messages already in
  the log take their hop as their depth.
- **A session id as the recipient reaches that session.** `send_to_seat {to: "orchestrator.mx2r74uk08b80d"}`
  (also with `@instance`) is read as `{to: "orchestrator", session: "orchestrator.mx2r74uk08b80d"}`
  when no `session` is given and no seat has that exact id. Agents told to "send again with session
  set" often did this, and were refused `unknown_seat`.
- **Seat messaging routes to one session, never a free sibling.** A peer message is for exactly one
  session of its recipient seat: the one `send_to_seat`'s new `session` names, the one that sent the
  original for a `reply_to` (durable, across restarts and hosts), or the seat's only open session if
  it is assigned. Otherwise it is held with a reason and a `detail` (`no_open_session`,
  `session_unassigned`, `ambiguous_session`, `session_paused`, `session_crashed`, `session_closed`,
  `unknown_session`); a busy session queues for itself. New send refusals `unknown_session`,
  `session_closed`, `reply_wrong_session`, `reply_session_mismatch`. The send result carries the
  destination `session`; messages log `from_session`, `from_run`, `to_session`, `route`, `detail`.
  `list_seats` lists each local seat's open sessions (`id`, `title`, `state`, `assigned`, `self`).
  New owner route `POST /messages/{id}/route {session}` settles a held message. Previously a seat-only
  message went to whichever open session was idle, so newly opened, unbriefed sessions took other
  workstreams' traffic as their first turn.
- **Session admission.** A concurrent seat's session takes peer turns only once assigned, by the
  owner's own first input or a `POST /seats/{seat}/send` (persisted as `assigned` in the session
  record); peer batches and automatic turns (`auto`) never do; open, rename, restart and reset never
  assign (a new or reset session is recorded `unassigned`). Continuity sessions are always admitted.
  `POST /seats/{seat}/send` without `session` no longer prefers an idle session (most recently
  active, as before otherwise). **Upgrade:** sessions from an earlier version are decided once, on the
  first start, from their stored chat log: assigned (`by: "history"`, with the run and message) if it
  holds an owner turn (no `kind: "peer"`, no `auto`; `forwarded: true` counts), otherwise unassigned
  until the owner's next input. The decision is recorded and never re-inferred.
- Federation: a session named on a peer travels as `to_session` in the envelope (checked by the peer
  route) and the peer delivers there or refuses `unknown_session`. Both hosts need this version; an
  older receiver ignores `to_session`.
- `Shutdown` sets `closed` under the persist lock, so no `sessions.json` write lands after it returns.
- Internal: `messaging.Directory.State` is replaced by `Target(seat, session)` and `Resolve(seat)`;
  `Batch` carries `Session`; `OutNoSession` is replaced by `OutHeld` with a reason.

- Seat messaging between seat hosts (experimental POC): `send_to_seat` to `seat@instance`, with
  `-instance`, a peer-only listener `-peer-addr` (`GET /peer/seats`, `POST /peer/messages`) and a static,
  mutual peer list in `<root>/data/peers.json` with one token file per direction. Same statuses as local
  sends; new refusal reasons `unknown_peer`, `peer_not_allowed`, `peer_unreachable`, `peer_rejected`.
  Idempotent retries across hosts, hop limit and `reply_to` across hosts, peers' seats in `list_seats`.
  Without `-instance` nothing changes. New package `internal/federation`.
- Federation hardening: inbound messages are capped per peer instance (`peer_per_hour` 30,
  `peer_per_day` 120 in `messaging.json`; `rate_limited`); a `to` of `@instance` is refused
  `unknown_seat` without contacting the peer; a token used more than once anywhere in `peers.json` (any
  peer, any role; the same file twice counts) fails at start; `list_seats` gains `peers` (instance, reachable, reason `not_allowed` or
  `unreachable`) and an unavailable peer logs a warning; `GET /messages?seat=x@<own instance>`
  matches the local seat.
- Federation delivery is at most once within a replay window (`replay_hours`, default 24): the
  receiver keeps every peer message's key record (refused ones included) for W + 1 h, regardless of
  `retain_days`, `refused_hours` and the 500 refused cap, except that refused keyed records are
  capped at 5000 per peer (this cannot cause a duplicate delivery: a refused message was never
  delivered), and answers replays from it; the sender never sends a key after W and settles it `unknown` or `refused
  peer_unreachable`. A peer message the receiver cannot save is answered `503 not_saved` (not
  accepted, not delivered) and retried by the sender with the same key.

## v0.1.0 — 2026-11-29

First tagged seat-host release, including the existing ACP seat lifecycle, shim recovery,
chat/approval endpoints, queue and reliability controls, seat naming and usage telemetry.

The shadow pipeline now implements `agent/pipeline v0.1.0`:

- Immutable deterministic decisions, partial-output semantics and explicit coverage gaps.
- A durable shared event sequence, paginated reads and resumable SSE with retention gaps.
- Idempotent log-only feedback with server-derived identity and time.
- Surface-assigned policy revisions, writer adoption, canonical digests and scope expiry.
- Exact tool restrictions with a mandatory safety floor and honest enforcement status.
- Historical replay using verified original chat text, with bound candidate/report digests.
- Transactional migration preserving legacy evidence and restrictions. Legacy glob policies
  require conversion to reviewed exact names before upgrade; migrated writers require adoption.

Deployment requires a coordinated Surface client upgrade. Recovered chat run IDs remain
unobservable at the host tap with chat v0.3.1; ambiguous recovered identities produce gaps
or unavailable replay input. No live fleet enforcement or observation-window claim is made.

# Session engine

Tether runs sessions on this machine. The consumer decides what a session means. This page
covers the engine contract, its configuration, how to start and use it, migration, smoke checks,
deployment and rollback. The design is "Tether v2 as a session engine" (2026-12-18):
https://artifacts.nanite.cloud/a/project/agent-system/2026-12-18-tether-v2-session-engine/latest/tether-v2-design.md

Tether's core needs no seat, account, workstream, policy service or external callback. Ops, the
Registry, Fleet, Shared Events and identity providers are optional consumers. With `auth.mode: off`
and no other configuration, the host is a complete standalone engine (`scripts/engine_proof.py`).

## Host contract: `POST /launch/v1/sessions`

The minimal launch uses an adapter configured on the host and a new empty private workspace:

```http
POST /launch/v1/sessions
{"launch_id": "launch-71", "runtime": {"adapter": "codex"}, "workspace": {"mode": "new"}}
```

| Field | Meaning |
|---|---|
| `launch_id` | Optional retry key, see below. Without one, every call starts a fresh instance. |
| `runtime` | `{adapter, transport?: acp\|terminal, label?, model?, effort?, permission_mode?, require_mode?, env?, env_files?, mcp_config?, strict_mcp?}`. `adapter` names a `tether.adapters` entry. `env` is non-secret. `env_files` maps a variable to a host-local file, so a credential reaches the agent without being in the request. `label` (default: the adapter) prefixes the session id. `mcp_config: "session"` gives the agent the host's trusted `session_mcp` set, strict (see Session MCP). |
| `seat` | Instead of `runtime`: launch a rendered seat (legacy configuration). |
| `workspace` | `{mode: new\|prepared\|staged, source?, staging?, resources?, exclude?, require_enforced?}`, see Workspaces. |
| `context` | Up to 8 one-line caller references (`workstream_id`, `correlation_id`, `job`, ...). The agent gets them as `TETHER_<NAME>`. They have no meaning to Tether. |
| `start` | Default `true`. `false` prepares the session without starting it: the receipt carries the session id, and `POST /sessions/{id}/start` starts it after the caller has supplied credentials or bindings. |
| `predecessor`, `handoff` | A successor launch, see Changing model, provider or machine. |
| `first_turn` | `{text \| file, client_request_id?}` is delivered once the session starts. The turn is persisted in the turn ledger under `client_request_id` (default: the `launch_id`) before it is submitted. `file` is read from the session's own work tree, so a private assignment planted in a prepared or staged workspace reaches the agent verbatim and never passes through the caller. A retried launch never delivers it twice. The receipt shows `first_turn {turn_id, state}`. With `start: false` the first turn is accepted and `queued` at launch and runs only after `POST /start`. The text is resolved before the agent starts: a missing, empty or oversized file fails the launch with `422 first_turn_unavailable` (launch `failed`, session archived) and no process runs. |
| `wait_seconds` | How long the call waits for the first start (default 25, at most 60). It is not part of the request's identity. |

The seat route `POST /launch/v1/seats/{seat}/sessions` (Ops today) takes the same optional
`start`, `workspace`, `predecessor` and `handoff`, and behaves the same way.

**Receipt.** Both routes return the launcher view plus:
- `host`, `transport`, `adapter`, `model`;
- `cwd` (the effective working directory used by the shim, the process and the adapter);
- `config_revision`, and `snapshot_digest` (the planted tree's digest);
- `workspace {mode, isolated, source_digest, resources_digest, revision, protection, resources}`;
- `launch_state` (`reserved`, `prepared`, `started`, `failed`, `closed`) and `launch_error`;
- `incarnation`, `prepared`, `recovery`, `predecessor`, `handoff` (`pending` or `acknowledged`);
- `controls`, the capability map below.

A receipt never carries a credential, shim path, native reference, retry key or token.

### Retries and independent instances

A launch is recorded in the write-ahead ledger (`<root>/data/launches.jsonl`) **before anything is
created**: caller namespace, `launch_id`, request fingerprint, session id and preparation state.
- A retry with the same `launch_id` and the same input returns that session and its current
  outcome, including `failed` and `closed` (`replayed: true`).
- The same `launch_id` with changed input is `409 launch_conflict`.
- A crash between the reservation and the creation completes on the next retry, under the reserved
  session id.
- The key is scoped to this host and the caller namespace: the authenticated principal, or
  `anonymous` with auth off. The namespace is not an access decision.
- Two intentional launches of the same definition are independent instances. Another host never
  deduplicates a request it has not seen, so the consumer records placement.

Idle sessions never refuse a launch. `launch.json` `max_sessions` and `tether.max_concurrent` are
advisory and refuse nothing. The only refusal is an operator-configured infrastructure limit,
`tether.admission {max_live_processes, min_free_memory_mb}`. It counts running agent processes or
reads available memory, and refuses with `429 admission_refused` naming the limit.

The owner's `POST /seats/{seat}/sessions` (Chat Agent "Resume") on a continuity seat still
returns that seat's preferred continuing session. That is operator configuration, and it never
limits launches.

## Workspaces

Every seat-less launch gets a private workspace under `tether.workspace_root` (default
`<root>/workspaces/<session>`) with these directories:

| Directory | Purpose |
|---|---|
| `work/` | The agent's cwd |
| `scratch/` | `TMPDIR` |
| `home/` | `HOME` and the XDG dirs |
| `runtime/<adapter>/` | Native runtime state: `CLAUDE_CONFIG_DIR`, `CODEX_HOME` |
| `config/` | Writable configuration |
| `ro/` | Designated read-only resources, `TETHER_RESOURCES` |

The root is 0500 after setup, so `work`, `ro` and `home` cannot be renamed or replaced.

| Mode | Work tree |
|---|---|
| `new` | Empty. Resources may still be planted in `ro/`. |
| `prepared` | A copy of a host-local `source` directory. Links that escape it, absolute links and special files are refused. `exclude` globs skip entries. A git checkout records its `revision`. |
| `staged` | The tree of a staging ref (below). |

`resources: [{name, source | staging}]` plants read-only material (boot files, the assignment,
guides) in `ro/<name>`, with a digest checked at each checkpoint (`workspace_intact`).

**Protection is reported honestly.** File modes are advisory against a process with the same uid,
so `protection` is `{mechanism: "file-mode", enforced: false}`. `require_enforced: true` fails
the launch with `422 protection_unsupported` before anything is created. It never claims an
isolated launch it cannot provide.

**Staging (remote launch inputs).** `POST /launch/v1/staging?digest=sha256:<hex>` takes a tar file
set. The host verifies the digest while streaming, extracts it safely (no absolute paths, no `..`,
no escaping links, size caps) and publishes an immutable `{ref, digest}`. The same digest gives the
same ref. A consumer uploads after it has chosen the target host, then launches with
`workspace.staging` or a `resources[].staging`. It never assumes a path on the caller exists on the
target. Missing or invalid inputs fail before any process starts.

**Seat sessions.** `tether.seat_workspaces: "private"` gives seat sessions (Ops and owner opens) a
private copy of the seat's boot dir minus `tether.seat_workspace_exclude` (default `.homes`,
`.nanite`, `*.token`, `.git`), with a private HOME and runtime state. The default `"shared"` keeps
the legacy behavior (cwd = boot dir) so a deploy changes nothing until you opt in (Migration).

**Runtime seeds.** `tether.runtime_seeds.<adapter>: [{source, target, link}]` places host files in
the private runtime dir. A copy is the default. Use `link: true` for state that is deliberately
shared, such as a Codex `auth.json` whose refresh must reach the host file. Seeds are reported by
name only.

**Agy file login.** For new private Agy sessions only, set `tether.agy_login_dir`
to an absolute host directory containing the unified login and session marker
or a single-file login. Tether selects file storage and links only the complete
pair, falling back to the single file if either member is absent. Preparation
fails without a usable login. Omit this setting to keep the
adapter defaults. See [Enable a provider](enable-provider.md).

**Environment hygiene.** A launched agent never inherits the host's own `TETHER_*`,
`OPS_TOKEN_FILE`, `OPS_TOKEN_STATUS_FILE` or `SUBSTRATE_CONFIG`. These describe an outer session
or the host itself.

`DELETE /sessions/{id}` archives a session and keeps its workspace. An owner purge
(`DELETE /sessions/{id}?purge`, owner routes only) removes the record and the workspace.

## Control and recovery

All launch-API control routes act only on sessions the caller launched (`403` otherwise). A
control that could hit the wrong execution if it arrives late takes `expected_incarnation`, which
must equal the receipt's `incarnation`, else `409 incarnation_mismatch`.

| Route (`/launch/v1/sessions/{id}/...`) | Behavior |
|---|---|
| `GET` (the session), `GET /capabilities`, `GET /checkpoints`, `GET /turns`, `GET /turns/{turn}` | Observation never wakes or launches. |
| `POST /start {context?}` | Starts a prepared or stopped session. `context` adds launch context before the session's first start: a retried start may repeat a value; a different value, or any new key after the session has started, is `409 context_conflict`. Entries reach the agent as `TETHER_<KEY>`. |
| `POST /wake` | Makes an existing resumable session ready: `already_running` or `started`. It never creates a session, and refuses while prepared or while recovery is open. Like `start`, it resumes the queue: input queued while the session was stopped (a stop pauses the queue, so a queued send never restarts a stopped session on its own) is delivered once it runs. |
| `POST /send {text, client_request_id?, mode?: now\|queue\|steer, fallback?: queue\|interrupt, sender?}` | `now` refuses a busy agent with `409 run_active`. `queue` holds the text for the next turn. `steer` goes into the active run (ACP `_session/steering`, promptRequired) and never opens a turn: `409 no_active_run` with nothing running, `409 unsupported` if the agent did not advertise steering (claude-agent-acp and codex-acp do). `fallback: queue` delivers the text as the next turn instead, and `fallback: interrupt` cancels the active turn and delivers it next (ahead of input already queued); the result then carries `fallback: queue\|interrupt\|send` (`send`: the agent was idle). Steering-capable agents are steered as usual. `/chat/v1` send now (`delivery: "now"`) is the same steer, and `409 steer_unsupported` for an agent that cannot take it. Results are `delivered`, `queued`, `steered`, `held` or `refused`, each with a `turn_id`. |
| `POST /nudge {text, client_request_id?}` | Explicit queued input with a receipt. |
| `POST /interrupt {run_id?, expected_incarnation?}` | Cancels only the targeted run. Pending input stays queued and the queue is paused (reported). `POST /start` resumes draining. |
| `PUT /hold {hold}` | Pauses or resumes admission at an idle point. |
| `POST /checkpoint {handoff?, hold?}` | Persists a checkpoint: config revision, journal position, native reference, transcript locator, pending input, open turns, handoff, workspace check. Reports `captured` and `missing`. It never closes work. |
| `POST /stop`, `/shutdown {grace_seconds?}`, `/terminate` | Stop the process with bounded SIGTERM to SIGKILL escalation. Session state is kept. |
| `POST /restart {expected_incarnation?}` | Replaces the process (native resume where supported) as a new incarnation. |
| `POST /reboot {checkpoint?, expected_incarnation?}` | Rebuilds the runtime from configuration with a fresh native context. Keeps the workspace, queue and conversation. The checkpoint's handoff is given on the first turn. |
| `POST /recover {action: reattach\|takeover\|restore}` | See Recovery. |
| `POST /close {when: "idle", expected_incarnation?}` | Deferred close for one-shot launches (a worker's own close runs inside its final turn). Idle with nothing queued: archived now, `200 closed`. A run active: marked closing, `202 closing`, and archived by the host as soon as that run ends. Queued input refuses it (`409 queued_input`, nothing changes). While closing, sends and steers get `409 session_closing`. Archiving keeps the workspace and evidence and emits Closed, like `DELETE`. Repeats are idempotent; the pending close is persisted, so a restarted host finishes it. |
| `DELETE` | Archive (close). |

**Binding a launch before it runs (two-phase launch).** A launcher that registers its own record of the
launch (for example a Registry correlation, which needs the session id) does:
1. `POST /sessions {launch_id, start: false, context: {parent_correlation_id, ...}, first_turn}`;
2. register, with the returned `id`;
3. `POST /sessions/{id}/start {context: {correlation_id: <own>}}`.
The agent then starts with `TETHER_CORRELATION_ID` (the launch's own) and `TETHER_PARENT_CORRELATION_ID`, and
the first turn runs after the registration. A failure between 1 and 3 closes the unstarted session
(`DELETE`); every step is retried with the same `launch_id`.


**Capabilities.** `controls` maps every operation to `supported` or `unsupported: <reason>` per
transport. ACP sessions have no `resize` or raw input. Terminal sessions have no turns, queue,
steer, checkpoint, native resume, restart or reboot. An unsupported operation answers
`409 {code: "unsupported"}` and is never approximated.

**A run the agent started itself** (`run_agent_*`: background work reporting back) takes no steer: ACP
steering needs a prompt in flight, and the adapter answers `promptRequired`. Steer answers
`409 agent_turn`; `now` is `409 run_active`. `queue` (or steer with `fallback: queue|interrupt`) delivers it
as soon as that run ends.

**Steering fallback (agy and other agents without ACP steering).** agy 1.6.4 answers
`_session/steering` with `-32601 Method not found`, so `steer` is `unsupported` for it before and after
its first start. A launcher that must redirect it sends `mode: steer` with `fallback: queue` (next turn)
or `fallback: interrupt` (cancel the active turn, deliver this next). The last resort, when an agent
ignores cancellation, is `POST /sessions/{id}/terminate` then `wake` (native resume via `session/load`)
and a send carrying the new direction; it costs a restart and some tokens and is not automated.

**Turn delivery states** (`<root>/data/turns.jsonl`). Every turn is persisted before dispatch. It
moves through `accepted`, `queued`, `dispatched`, `acknowledged` (the first agent update), then
`completed`, `failed` or `cancelled`. A `refused` turn was not admitted (busy, held, closed); the
same `client_request_id` may be retried.
- A retried `client_request_id` with the same text is a duplicate and returns its recorded state.
  With different text it is `409 turn_conflict`.
- If the agent process dies with a turn in flight, or is lost while the host is down, the turn
  becomes `uncertain`. Nothing replays it. The caller settles it with
  `POST /turns/{turn}/reconcile {outcome: completed | not_run | retry}`; `retry` means resubmit
  under a new id.

**Recovery after a host restart or machine reboot.** With `agents_outlive_host`, agents run under
a shim that outlives the host.
- The new host reattaches to survivors and emits `session.reattached`; a turn in flight completes.
- If the shim cannot be reached, the host inspects evidence before deciding:
  - If the recorded shim PID is alive, or can't be checked, the session is `recovery.state:
    "unreachable"`. Execution is unknown, so nothing restarts it and no exit is reported.
    `recover {action: "takeover"}` re-verifies that the PID's command line names this session's
    socket, ends that process group and marks the session `taken_over`. Turns in flight become
    `uncertain`.
  - If the PID is confirmed gone, the session is `"lost"`. Its turn in flight becomes
    `uncertain`, a `session.exited` (`supervisor`) is reported, and the evidence (the shim
    reference and the run in flight) is kept. `recover {action: "restore"}`, an explicit start or
    a turn restores it from durable state.
- `recover {action: "reattach"}` retries the dial.

### Changing model, provider or machine

The recommended default for Ops: keep the same session when the runtime supports compatible
native continuation on the same host (`restart`). For an incompatible provider, or a move to
another machine:
1. `POST /checkpoint {handoff}` on the source.
2. Persist or transfer any local-only work from the source workspace.
3. Launch a linked successor on the chosen host with
   `predecessor {session, host, harness, native_ref, transcript, checkpoint, position}` and
   `handoff`.

The successor gets a fresh session id. The handoff is delivered on its first turn and
acknowledged (`handoff: "acknowledged"`). The predecessor's native reference is kept as a reference
only and never resumed by a different runtime. `PATCH /sessions/{id}/native` (owner routes, under
a hold) remains for consumers that want in-place native replacement.

## Durable evidence

- **Session records:** `<root>/data/sessions.json` (fsynced on lifecycle transitions).
- **Launch ledger:** `<root>/data/launches.jsonl`.
- **Turn ledger:** `<root>/data/turns.jsonl`.
- **Lifecycle journal:** `<root>/data/events/`, segmented JSONL fsynced per event. Sequence
  numbers and the `epoch` survive restarts. `GET /launch/v1/events?after=N` (own launches) and
  `GET /presence/v1/events?after=N` (all launches) return `{events, next, epoch, missed}`;
  `missed` reports a gap when compaction dropped events behind the cursor.
- **Shared Events relay (optional):** `tether.events_relay {url, token_file, app?,
  interval_seconds?}`. It reads the journal by cursor and publishes `runtimeevents` v1.1 to
  `POST /v1/events`. Event ids are deterministic per (host, epoch, seq), so a retry is `duplicate`.
  The cursor is in `<root>/data/events-relay.json`. A relay outage never blocks local control.
  Kind mapping: `internal/eventsrelay` package doc.

## Known limits

- **Launch key scope.** `tether.launch` can run any configured adapter with caller-chosen `env`, `env_files`, `mcp_config`, `permission_mode` and host-local `workspace.source`/`resources[].source` paths, as the host user. Under the homelab posture that is the intended trust for a launcher such as Ops. Give the key only to trusted launchers; allowlisted roots are a follow-up.
- **Shared uid.** Workspaces are private by mode, not by user: one agent can read another's files. `protection.enforced` stays `false`.
- **API-level isolation only.** Launcher reads and controls follow the owning principal (see docs/launch-api.md, Isolation), but every agent still runs as the host's one OS user, so an agent or an operator with shell access can read other sessions' workspaces and runtime state. Separate OS users, containers or hosts are the only boundary against that.
- **Run id after reattach.** A turn in flight across a host restart is published under a new run with an empty `active_run`. Interrupt it without `run_id`.
- **Journal back-pressure.** If the journal subscriber's queue (256) overflows, events are dropped with a log line and no `missed` gap.
- **Separate counts.** Admission counts ACP and terminal processes separately. `auto-` launch-ledger entries (launches without a `launch_id`) and staged file sets are not pruned yet.

## Configuration (`tether:` block)

New keys; everything else is in docs/architecture.md.

```yaml
tether:
  admission: {max_live_processes: 0, min_free_memory_mb: 0}   # 0: no limit
  seat_workspaces: shared              # or private
  seat_workspace_exclude: [.homes, .nanite, "*.token", .git]
  runtime_seeds:
    codex: [{source: /home/u/.codex/auth.json, target: auth.json, link: true}]
  workspace_root: ""                   # default <root>/workspaces
  staging_root: ""                     # default <root>/staging
  journal: {max_entries: 50000, max_bytes: 67108864}
  events_relay: {url: "https://events.example/", token_file: /path/to/key, app: tether}
  session_mcp: /path/to/session-mcp.json   # for runtime.mcp_config "session"
  lifecycle_consumer: ops                   # default; when consumer_guard is enabled
  workspace_fact_roots: [/home/u/.local/share/ops/profiles]   # GET /presence/v1/workspaces; default none (404)
  allowed_peers: [100.112.71.40, "fd7a:115c:a1e0::/48"]       # source-address allowlist; default none (no restriction)
```

**Allowed peers.** `allowed_peers` lists CIDR prefixes (a bare address is one host, `/32` or `/128`) whose
TCP peers the HTTP server answers. Any other peer gets `403 {"code":"peer_not_allowed","message":...}` on
every route, before identity, auth or scope handling, so no bearer key is needed for the refusal and none
is checked; the host logs one line per refusal with the peer address and path. Only the TCP peer counts
(`X-Forwarded-For` and other headers are ignored), and an IPv4-mapped IPv6 peer is matched as IPv4. An
entry that is not an address or prefix (or carries an IPv6 zone) stops the engine at startup, naming it.
Empty or absent: no restriction. It is meant for an engine bound to a tailnet address, where tailscaled
binds the source address to the peer's WireGuard key and accepts `tailscale0` traffic before a host
firewall such as ufw sees it. List every caller: the launcher (Ops) and, when launched sessions reach this
engine through `public_url` (the session MCP proxy at `/session-mcp/{id}`), this host's own address as
those connections arrive (a connection to the host's tailnet address comes from that same address), and
loopback if the engine also answers there.

**Session MCP.** A launched session gets MCP servers with `runtime.mcp_config: "session"`: the host's
`session_mcp` file (`.mcp.json` shape), strict, so the agent sees only that set. A launch that asks for it
on a host without the setting is `400`. The file is trusted host configuration, and its servers must
authenticate as the session, never as a seat: do not reuse `default_mcp`, whose servers use the seat's
identity and rotating parent. `${VAR}` in a server's command, args, env values, url and headers is
expanded from the session's own environment, for `MCP_GATEWAY_TOKEN_FILE`, `OPS_TOKEN_FILE`, `OPS_URL`,
`HOME`, `TMPDIR` and `TETHER_*` only; any other or unset name fails the start, naming it. With the
ops_actor `gateway` setting (docs/ops-actor-tokens.md), for example:

```json
{"mcpServers": {"ops": {"command": "/srv/data/agent-system/bin/mcp-http-stdio",
  "args": ["<the gateway MCP URL>", "--token-file", "${MCP_GATEWAY_TOKEN_FILE}"]}}}
```

`mcp-http-stdio --token-file` (agent-system 8cf385f) re-reads the rotating token before expiry and on a 401.

`max_concurrent` is accepted but refuses nothing; the host logs a warning.

## Start and use (standalone)

```sh
cat > tether.json <<'EOF'
{"httphost": {"addr": "127.0.0.1:8790"}, "auth": {"mode": "off"},
 "identity": {"key_file": "data/identity.key"},
 "database": {"sqlite": {"path": "data/identity.db"},
              "stores": {"chat": {"driver": "sqlite", "sqlite": {"path": "data/data/chat.db"}}}},
 "tether": {"boot_root": "boot", "root": "data", "owner": "operator", "agents_outlive_host": true,
            "adapters": {"claude": ["/path/to/claude-agent-acp"]}}}
EOF
mkdir -p boot && SUBSTRATE_CONFIG=$PWD/tether.json ./tether serve
curl -s localhost:8790/launch/v1/sessions -d '{"runtime":{"adapter":"claude","env_files":{"CLAUDE_CODE_OAUTH_TOKEN":"/path/token"}}}'
curl -s localhost:8790/launch/v1/sessions/<id>/send -d '{"text":"hello","client_request_id":"t1"}'
curl -s localhost:8790/launch/v1/sessions/<id>/turns/t1
```

Always set `SUBSTRATE_CONFIG` explicitly when you run the binary. A shell inside a managed session
may carry the host's variable; the host no longer passes it to agents, but older hosts did.

## Migration from the running v2 host

The engine is additive on disk.
- `sessions.json` gains optional fields.
- `launches.jsonl` keeps its file name: the ledger reads the old after-the-fact lines as `started`
  launches, so retries of launches from before the upgrade still replay.
- `turns.jsonl`, `events/`, `workspaces/` and `staging/` are new.
- Existing seat sessions keep running in their boot dirs (`seat_workspaces: shared`) and reattach
  through their shims as before.

Opt in to private seat workspaces with `seat_workspaces: private` once Ops-launched agents no
longer need files written to the shared boot dir. New sessions get the private copy; existing
sessions keep their cwd.

Behavior changes for consumers (Ops, Chat Agent, router):
- A launch is never refused because of idle sessions or `max_sessions`. The launch API no longer
  returns `continuity_seat` (a continuity seat launch is a new instance). Ops keeps its own
  per-host cap.
- A retry of a closed `launch_id` returns `200 {closed: true, launch_state: "closed",
  replayed: true}` instead of `409 launch_closed`. Ops already treats `replayed` as "do not close",
  and the first turn's `client_request_id` dedupes.
- Send results add `turn_id`, and duplicates add `turn_state`.
- Receipts and views add fields. All are additive and credential-free.
- The terminal API reports a stopped session as `exited` (was `stopped`), with `evidence`.
- The owner continuity open (Chat Agent "Resume") is unchanged.

## Upgrade a Linux engine

For fleet machines see `runbook:tether-fleet-host-install` for the host layout and port map, `runbook:provider-sign-in` for per-machine authentication and `runbook:add-policy-engine-host` for the Ops worker proof.

The `v2` build publishes `tether-v2-<sha12>` with checksums, build metadata
and platform tarballs containing `tether`, `substrate.yaml` and `deploy.yaml`.
Use the Linux amd64 archive for the exact merged commit. These are upgrades
of provisioned hosts. Leave config, adapters and credentials in place.

| Target | Root under ~/.local/share | Restart | Health URL |
| --- | --- | --- | --- |
| worker-2 | tether-v2 | tether.service | http://127.0.0.1:18793/healthz |
| worker-3 | tether-v2-engine | tether-v2-engine.service | http://worker-3.tail58008d.ts.net:18798/healthz |
| worker-4 | tether-v2-engine | tether-v2-engine.service | http://worker-4.tail58008d.ts.net:18798/healthz |
| agent-os | tether-v2-engine | Cerberus reload of tether-v2-engine | http://127.0.0.1:18798/healthz |

1. Hold the deployment slot and drain new launches. Check that the health URL
   reaches this host's own listener (including local fleet DNS resolution),
   and that the authenticated `GET /launch/v1/sessions` is empty. Stop if busy.
   Record the unit's executable, `bin/tether version` and symlink destination.
   Save and verify a private copy of the current binary, config, service env,
   session and launch files, secrets and any local actor configuration.
2. Run as the service user with its real HOME and state directory. From the
   downloaded artifact directory set `archive` to the Linux tarball filename.
   On worker-3 and worker-4, fleet-install version `v0.0.0-ci.6` accepted
   the descriptor dry run. Use `~/.local/bin/fleet-install` if it is not on PATH.

   ```sh
   fleet-install deploy tether-v2 --from-file "$archive" --sums SHA256SUMS --dry-run
   ```

   Confirm the target, unit, link and three backup sources. Abort on any skip.
   The installer copies `config.json` and takes integrity-checked SQLite
   backups of `identity.db` and `data/chat.db` under the release root's
   `.fleet-install/backups/`. Keep the old link target intact for rollback.
3. Recheck the drain and run the same command without `--dry-run`. A successful
   install registers the app locally. Check `fleet-install list`,
   `fleet-install status tether-v2`, the live process executable and version,
   health and the launch API. If Cerberus needs manual approval (exit 10),
   complete its requested reload and confirm the deploy with `--restart-done`.
4. To revert, run `fleet-install rollback tether-v2` once and repeat the checks
   against the recorded version before restoring traffic. First install records
   the previous link as `legacy`. A second rollback can flip forward. If deployment
   failed, inspect state and health for automatic rollback first. Complete any
   pending Cerberus reload separately. Rollback restores code only. Preserve new
   writes and follow the [cutover runbook](cutover.md) for data recovery.

For the launch smoke test use `python3 scripts/launch_contract.py --url
https://<host>/launch/v1 --token-file <launch key>` and create then delete
one session with `start:false`. If recovering an existing session after a
restart, check `session.reattached` in `GET /presence/v1/events` and
`process_alive`. Keep opt-in settings such as `events_relay` separate.
Leave `tether.events_relay` off on worker-3 and worker-4 unless a consumer
needs shared Events forwarding. Local session control works without it.

## Smoke and proof

| Check | Command |
|---|---|
| Unit and integration | `go vet ./... && go test -race ./...` |
| Standalone engine (compiled binary, fixture ACP and terminal, host restart, recovery, explicit unsupported) | `python3 scripts/engine_proof.py` |
| Launch contract (Ops surface) | `python3 scripts/launch_contract_local.py` |
| Substrate identity and scopes | `python3 scripts/smoke_substrate.py` |
| Two consumers on one shared host (isolation, presence, Ops flows, hook bindings) | `python3 scripts/two_consumer_matrix.py [--evidence FILE]` |
| Rollback (previous binary + restored config) | `python3 scripts/rollback_config_proof.py [--old-ref REF]` |

## Rollback

With no `lifecycle_bindings`, `consumer_guard` set to `log`, `filter`, or `enforce` selects lifecycle hooks and the host `session_mcp` set for sessions stamped with `lifecycle_consumer` (default `ops`) or unstamped sessions. Other stamped sessions receive neither. Decisions are logged. Consumer stamps are policy, not an authentication boundary. Guard off preserves the previous all-session behavior.

Older binaries apply hooks to every session even without bindings. Before rollback on a shared host, close the other consumer sessions as described below; then restore the backed-up config and binary.

**Shared host with bindings enabled (a second consumer on the host).** The previous build ignores
`lifecycle_bindings` and applies every hook to every session, including the second consumer's sessions
it reattaches or starts. Before swapping binaries, in this order:

1. **Checkpoint** each of the second consumer's open sessions: `POST /launch/v1/sessions/{id}/checkpoint`
   with `{"handoff": "<what a successor needs>"}` (200, `checkpoint.id` in the response), using a launch
   key that owns the session or holds a `control` grant on its owner. The owner can resume afterwards as a linked
   successor (`predecessor {session, checkpoint}`, see [Changing model, provider or
   machine](#changing-model-provider-or-machine)). A chat-opened session (the owner routes have no
   checkpoint route): checkpoint it through the launch API using the opener's own launch-authorized
   principal (a dual-scope key), or a launch key with a `control` grant on that opener. A `read` grant
   alone gets 403. If neither is available, use the owner-handoff / loss-acceptance fallback: ask the
   owner to capture its own handoff, or confirm the live state can be lost, then close. Terminal sessions
   return 409 on checkpoint (unsupported, a separate case): use the same fallback.
2. **Notify or ask** that consumer's owner. This step ends their live work; a rollback of a shared host
   is not silent for Tachyon.
3. **Close (archive)** those sessions: `DELETE /launch/v1/sessions/{id}` (204; an owner-opened session:
   `DELETE /sessions/{id}` with the owner's key). Closing ends the agent and keeps the workspace, the
   checkpoint and the evidence. Stop is NOT enough: a stopped session stays open, so the previous host can
   reattach a surviving shim or start it again, and then applies every hook to it.
4. **Restore** the backed-up config, then the previous binary, then restart the host.
5. **Verify** that none of the second consumer's sessions came back with Ops hooks: no `actors/<id>`
   under `ops_actor.state_root` and no process with `OPS_*` environment for any of them. Keep the second
   consumer off this host until the upgrade is redone.

Notes for either case:
- The old binary ignores the new record fields and files.
- Restoring the config is required, not optional. Config keys an older build does not know are refused at
  startup (for example `tether.launch_grants`), except top-level blocks it never reads, such as `lifecycle_bindings`.
  Those are silently ignored. See docs/launch-api.md, Isolation, and `scripts/rollback_config_proof.py`.
- Seat-less sessions (`spec`) can't be started by the old binary because their label is not a
  seat. Before a config-plus-binary rollback (bindings not enabled, or a single-consumer host), archive
  them or leave them stopped. A second consumer's sessions on a shared host with bindings, seat-less or
  not, must be closed (archived) by the ordered steps above: stop is never enough.
- Launch-ledger lines written by the engine use `namespace` where the old reader expects
  `principal`, so the old binary does not dedupe a retry of a launch made after the upgrade.
  Avoid launches during the rollback window, or have Ops use a fresh `launch_id`.
- If application data must be rolled back, keep a copy of the engine's writes and restore the
  pre-change backup, as in docs/cutover.md.

# Tether v2 architecture

Substrate owns configuration, logging, health, HTTP, identity, authentication,
the MCP transport and database handles. The host engine reads rendered
`seat-launch/0` descriptions, opens sessions and speaks ACP to deployer-configured
adapters. The optional shim keeps the adapter alive outside the host and journals
ACP frames so reconnecting clients can recover an in-flight turn.

The configuration manifest lives at `cmd/tether/substrate.yaml`. Operators can
override it using `SUBSTRATE_CONFIG`. Keep the existing chat database as the
named SQLite store `chat`. Use a separate database and signing-key file for
Substrate identity. `tether.owner` is the display owner saved in new chat
conversations. It grants no access. The managed listener should use
`auth.mode: enforce`. Substrate accepts its own identity credentials or an
external verifier configured with `auth.jwks_url`. Browser cookie requests use
the identity middleware.

Example local configuration, with paths relative to the working directory

```yaml
httphost:
  addr: '127.0.0.1:8790'
auth:
  mode: enforce
identity:
  key_file: tether-data/identity-signing.key
database:
  sqlite:
    path: tether-data/identity.db
  stores:
    chat:
      driver: sqlite
      sqlite:
        path: tether-data/data/chat.db
tether:
  root: tether-data
  boot_root: boot
  owner: operator
  agents_outlive_host: true
  adapters:
    claude: [claude-agent-acp]
    codex: [codex-acp]
```

Use the real adapter commands for the instance. Adapter values are argv arrays.
`tether.root` contains session records, seat names, logs and telemetry.
`tether.shim_dir` can override the default `<root>/shims` if the path risks
exceeding the Unix socket path limit. `tether.max_concurrent` (deprecated: it refuses nothing; see [engine.md](engine.md) `admission`) overrode the boot
description cap when positive. An optional `tether.proxy_url` configures an
upstream MCP server, with `tether.public_url` the base URL for agents to reach
this host and `tether.proxy_name` its name in ACP. Each proxy credential is
scoped to one session. `launch.json` provides the allowed tool names or glob
patterns through `surface_tools`. An empty list grants no tools.

## Session HTTP API

| Method and path | Purpose |
|---|---|
| `GET /healthz`, `GET /health` | Framework readiness and Seat Host-style health |
| `GET /seats` | Rendered seats and session state |
| `POST /seats/{seat}/sessions` | Open a session |
| `POST /seats/{seat}/send` | Submit text, steer an active turn, or queue with `queue: true` |
| `GET /sessions/{id}` | Session status, native reference and active run |
| `POST /sessions/{id}/start`, `/stop`, `/restart` | Control the agent process |
| `PUT /sessions/{id}/maintenance` | Apply or clear a hold with `{"hold":true}` or `{"hold":false}` |
| `PATCH /sessions/{id}/native` | Change native reference and strict-resume/handoff state under a hold |
| `POST /sessions/{id}/reset`, `/restore` | Reset continuity or restore an archived session |
| `DELETE /sessions/{id}` | Archive a session |
| `GET /sessions/{id}/logs` | Peek at stderr |
| `GET /approvals` | Every live session's pending tool approvals in one list (`{approvals:[{session, seat, seat_name, title, conversation_id, approval_id, run_id, tool, description, input, standing, always, expires_at, seq}]}`), oldest first |
| `POST /approvals/answer` | Answer several at once: `{approvals:[{conversation_id, approval_id}], decision:"allow"\|"deny", scope?:"once"\|"conversation"\|"always"}` → `{results:[{conversation_id, approval_id, error?}]}`. A standing scope falls back to once when the approval is asked every time |
| `/chat/v1/*` | Attach, replay or stream events, send turns, interrupt and answer per-conversation approval events |
| `POST /session-mcp/{id}` | Optional upstream MCP proxy using the session credential |
| `POST /mcp` | Substrate-hosted Tether MCP tools |

The guard scopes session routes to `tether.session`. The per-session proxy
verifies its own bearer. Existing shims with an ACP proxy URL under `/mcp/s/{id}`
reach the same proxy and must present the same session bearer.

Terminal seats use `/terminal/` and share the `tether.session` scope.
See [terminal sessions](terminal-shim.md) for launch, process control and replay.

## Tether MCP API

The MCP tool transport is Streamable HTTP at `/mcp`. In enforce mode clients
need `tether.mcp` at the transport and `tether.session` for session tools.

| Tool | Arguments |
|---|---|
| `tether_session_launch` | `seat` |
| `tether_session_status` | `session_id` |
| `tether_session_start` | `session_id` |
| `tether_session_stop` | `session_id` |
| `tether_session_restart` | `session_id` |
| `tether_session_send_turn` | `session_id`, `text`, optional `mode` (`now` default: refused while the agent is busy, never a steer; `queue`: held for the next turn, wakes an idle agent; `steer`: into the running turn, refused with nothing running or no steering support), optional `client_request_id` (a retry lands once) |
| `tether_session_wake` | `session_id`: starts a stopped session and delivers input queued meanwhile, or reports `already_running` |
| `tether_session_interrupt` | `session_id`, optional `run_id`: cancels only the running turn; pending input stays queued and paused (`tether_session_start` resumes) |

These follow the launch API's `send`, `wake` and `interrupt` (one dispatch, `Host.SendMode`). The CLI has no session commands: `tether` serves and administers the host (`serve`, `config`, `health`, `db`, `identity`). Clients should inspect the v2 schemas. Legacy Tether's agent catalog, orchestration,
policy, seat messaging, federation, organization and standing-grant APIs are
retired on this branch. The session host forwards ACP approval events and the
attached caller answers them in chat.

## Runtimes a seat offers

A seat can run on more than one provider. `launch.json` lists them in `runtime_choices`, the default first:

```json
"env": {"PATH": "..."},
"runtime_choices": [
  {"id": "claude", "label": "Claude", "adapter": "claude", "model": "opus", "models": ["sonnet"],
   "effort": "high", "efforts": ["medium", "low"], "permission_mode": "default",
   "env_files": {"CLAUDE_CODE_OAUTH_TOKEN": "/path/to/token"}},
  {"id": "codex", "label": "Codex", "adapter": "codex", "model": "gpt-6.2-astra", "permission_mode": "agent"}
]
```

- `GET /seats` reports them as `runtimes`. In `launch.json`, a `runtimes` object belongs to Agent System and is ignored.
- The seat's own `env`, `env_files` and `mcp_config` apply to every runtime. Put a provider's credential and
  home directory in its runtime, so another provider never receives them.
- `POST /seats/{seat}/sessions` takes `{runtime?, model?, effort?}`. Anything not listed is `400`. What is left
  out is the default. A continuity seat continues one session, so it refuses a choice.
- The session keeps its choice for life. If the seat stops offering that runtime, the session does not start
  and says why.
- If the agent refuses the model, the start fails. If it refuses the effort (some models take none), the
  session runs and its `choice` shows no effort.
- The launch API's seat route opens the seat's default.

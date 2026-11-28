# seat-host (working title, experimental)

A small daemon, one per fleet host. It runs **agent seats** over the Agent Client Protocol (ACP) and serves every chat session on the libs `agent/chat` wire (HTTP + SSE, chatstream/v1). That is the wire Surface's `packages/chat` already speaks.

Design: Chrispian's Notes `realignment/designs/agent-chat-module.md`. Status: MVP steps 1–3. Breaking changes are expected.

## What it does

- **Discovers seats.** Every dir under `-boot-root` that holds a `launch.json` (schema `seat-launch/0`) is a seat. `hollis-skunkworks/agent-system`'s render writes these. The seat host keeps no copy of seat definitions.
- **Runs one agent process per session**, started in the seat's boot dir:
  - The environment is the launch `env` plus `env_files`.
  - The MCP servers are the ones in the seat's `.mcp.json`, passed as ACP `mcpServers` (strict for Claude).
  - After `session/new` it sets the launch effort and mode.
- **Seat shapes.** A `continuity` seat has one session; opening it again returns the same session. A `concurrent` seat allows up to `max_sessions`.
- **Resume.** A restart resumes the ACP session (`session/resume`). If resume fails, a fresh session starts with the seat's continuity files (`state/progress.md`, `state/worklist.json`) attached to the first prompt.
- **Health states:** `stopped`, `starting`, `idle`, `running`, `stalled` (no agent event for `-stall-after`, default 120 s), `waiting` (on an approval) and `crashed`. Each session also reports its last error and keeps an agent stderr log.
- **Telemetry.** Each turn appends one `seathost.run/1` record to `<root>/telemetry/YYYY-MM-DD.jsonl`. A record carries usage (including cache read and write), per-model usage, context and cost, TTFT, duration, outcome, tools, approvals, and the seat's full `seat.lock`.

## Surface tools (cards, cite, and per-seat extras)

With `-surface-mcp <url>` (the Surface app's `/mcp`, e.g. Basalisk's), every session gets that app's
**cards** (`card_show`, `card_ask`, `card_update`), **cite** (`cite_resolve`) and **Align** (`align_*`: architecture, bucket triage, timeline proposals; `droppad_*`: the Drop Pad). A seat adds more with
`surface_tools` in its `launch.json` (tool names or globs, e.g. `["notes_*", "desk_open"]`). The agent reaches
them through this host's per-session proxy (`POST /mcp/s/{session}`, its own bearer), which filters
`tools/list` to the grant and refuses other calls. Write and confirm tools ask the owner through the Surface app's approval bridge (Surface v0.21.3+); the proxy sends the seat's name as `X-Surface-Agent`, so the card says who is asking and an "always" answer is per seat. The agent
is also told, by an appended system prompt, how to use cards and how to write references so they render as
cite chips; a resumed session whose grant changed is told once, in its next prompt.

## Run

```sh
seat-host \
  -addr 100.x.y.z:8790 \
  -boot-root /srv/data/agent-system/boot \
  -root /srv/data/agent-system/seat-host \
  -claude-acp /srv/data/agent-system/bin/claude-agent-acp/v0.113.0/claude-agent-acp \
  -token-file /srv/data/agent-system/secrets/seat-host-token   # optional bearer token
```

Use the pinned `claude-agent-acp` release binary; it bundles its own `claude` CLI.

## Routes

| Route | Does |
|---|---|
| `GET /health` | ok, host, version (no auth) |
| `GET /seats` | seats with their live sessions and states |
| `POST /seats/{seat}/sessions` | open a session (continuity: get-or-create) |
| `GET /sessions/{id}` | status |
| `POST /sessions/{id}/start` · `stop` · `restart` | lifecycle |
| `POST /sessions/{id}/reset` `{attachment}` | new conversation and ACP session, continuing from the continuity files |
| `DELETE /sessions/{id}` | stop and archive |
| `GET /sessions/{id}/logs?lines=200` | agent stderr tail |
| `PATCH /sessions/{id}` `{title?, ask?}` | rename; ask before tools (ACP mode `default`) instead of the seat's permission mode |
| `GET /seats/{seat}/archived` · `POST /sessions/{id}/restore` · `DELETE /sessions/{id}?purge=1` | archived sessions: list, restore (one live per continuity seat, within max_sessions), delete for good |
| `GET /sessions/{id}/usage` | cost (cumulative and last turn), context window, token totals, from the run records |
| `GET /approvals` · `POST /approvals/answer` | every session's pending tool approvals; answer them in bulk |
| `POST /seats/{seat}/send` `{text, session?, queue?}` | hand text to a seat as a turn (forward to agent) |
| `/chat/v1/...` | the libs `agent/chat` wire. **The agent name is the session id**; `conversation_id` is in the session status |

## Data root

| Path | What it holds |
|---|---|
| `<root>/data/sessions.json` | session records |
| `<root>/data/chat.db` | agent/chat log and control (SQLite) |
| `<root>/telemetry/` | run records |
| `<root>/logs/<seat>/<session>.log` | agent stderr |
| `<root>/shims/<session>.sock`, `.journal` | each agent's shim: its socket and the journal of its output |

## Limits (MVP)

- One owner. The bearer token, plus the Tailscale network, is the boundary.
- Adapters: `claude` (`-claude-acp`, claude-agent-acp) and `codex` (`-adapter codex="<node> <codex-acp>/dist/index.js"`,
  agentclientprotocol/codex-acp, signed in with the account in `CODEX_HOME`). Any other ACP agent plugs in with
  `-adapter name=command…` and is driven as plain ACP. Per-adapter differences (option ids for model and effort,
  the asking mode, environment) are in `internal/host/adapters.go`.
- The send-to-seat route offers a durable server-side turn queue with `queue: true`; the chat wire still answers `409 run_active`.
- Agents outlive the host (`-agents-outlive-host`, default on). Each agent runs under a shim
  (`seat-host shim`, package `internal/shim`) that owns its stdio and journals its output; on Linux with
  `systemd-run` the shim gets a user scope of its own, outside the host's service cgroup. A restart or deploy
  detaches instead of stopping; the next host reattaches, reads on from where the last one stopped, and a
  turn that was in flight shows its reply as a run of its own when it arrives. Stop, restart, reset and
  archive still end the agent.
- An agent that exits on its own is restarted after 2s, 15s, then 60s; after a third crash within ten
  minutes it stays `crashed` for a person to look at.
- Chat logs are compacted hourly: finished runs' streaming deltas and raw `acp.*` activity events go
  (libs `agent/chat` `Service.Compact`); what a client draws does not change.
- fs and terminal client capabilities are not offered.

## Develop

```sh
go test -race ./...   # includes chattest.RunnerConformance against a fake ACP agent
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags "-X github.com/hollis-skunkworks/seat-host/internal/host.Version=$V" ./cmd/seat-host
```

## Deploy (agent-os, Cerberus + fleet-install)

`build.yml` builds on build-1 (Substrate `go-app-build`; the hollis-skunkworks runner). `deploy.yaml` installs
the release with fleet-install and reloads the Cerberus resource `seat-host` (project file `deploy/agent-os.cerberus.yaml`,
registered from `agent-os:/srv/data/agent-system/seat-host/agent-os.cerberus.yaml`), which runs `~/.local/bin/seat-host`
on loopback `127.0.0.1:8790` with the bearer token in `/srv/data/agent-system/secrets/seat-host-token`.

```sh
# on agent-os
export PATH=$HOME/.local/bin:$PATH
fleet-install deploy seat-host --run <build run id> --repo hollis-skunkworks/seat-host --target linux-seat-host --dry-run
fleet-install deploy seat-host --run <build run id> --repo hollis-skunkworks/seat-host --target linux-seat-host
fleet-install status seat-host --target linux-seat-host
```

With shims enabled, a restart reattaches to running agents and publishes the remainder of an in-flight reply as a new run. Without shims, the ACP session resumes on its next turn.
Runbook: Tesseract `project/hollis-labs/knowledge/runbooks/fleet-build-and-deploy-an-app`.

## Reliability controls

Agent stderr rotates in the writing process (the shim when enabled), including while the host is
away. `-log-max-bytes` defaults to 10485760 (10 MiB); `-log-backups` defaults to 3. A negative size
disables rotation; a negative backup count keeps only the current log. These settings apply to
new agent processes: already running shims retain their original binary and settings until the
session is restarted. The logs endpoint reads the current file; backups are `.log.1`, `.log.2`, etc.

Telemetry retains all history. The hourly maintenance pass compresses completed UTC days older
than `-telemetry-compress-after` (default `168h`) to `.jsonl.gz`; a negative duration disables
compression. Session usage reads both formats without double-counting interrupted compression.
Consumers reading telemetry directly must also support gzip. New context records contain only
`used`, `size`, and `cost` (`amount`, `currency`); provider metadata is excluded. Existing records
are compressed unchanged. Back up the data root before deploying these storage changes.

`POST /seats/{seat}/send` accepts `queue: true` to enqueue text when busy. Without it, busy requests
still return 409. A queued response is HTTP 202 with `{session, queued: true, queue_id}`; immediate
submission returns `{session, queued: false, run_id}`. Up to 100 pending turns per session are
persisted in `sessions.json` and drained FIFO. `/sessions/{id}` includes `queue` and `queue_paused`.
`DELETE /sessions/{id}/queue/{queue_id}` removes pending input. Stop pauses the queue; start/restart
resumes it. Archive preserves it paused; reset clears it. Submission errors pause the queue and
remain visible as the item's `last_error`; start retries. A direct send can still resume a stopped
session with an empty queue. Other chat-wire submissions retain the chat service's 409 semantics.
Queue delivery is at least once: an abrupt process failure after chat admission but before saving
the dequeue can replay the accepted item. Queued text can contain sensitive input and shares the
session file's owner-only permissions.

Held and timed-out card answers use the same queue. Surface must return a card identity even on
`card_ask` timeout: a JSON text content block or `structuredContent` containing
`{"id":"<card-id>","status":"abandoned"}` with `isError: true`, or the same object in JSON-RPC
`error.data`. `ids` is supported for batches; `held` and `expired` statuses are also tracked.
Without an identity in the response the host cannot discover that card. Already submitted cards
are not tracked again. No Surface changes are included in this repository.

`-stall-after` defaults to `2m`: status becomes `stalled` and the host logs one warning per turn.
Automatic intervention is disabled by default. Set `-stall-cancel-after` (for example `15m`) to
cancel after that much silence, and `-stall-restart-after` (for example `1m`) to restart an agent
that still owns the cancelled turn after that grace period. Cancellation requires a threshold
at least as long as `-stall-after`; restart requires cancellation. Waiting for tool approval is
exempt. Quiet tools can be legitimate long-running work, so enable cancellation deliberately.
A successful cancellation leaves the agent ready for its next turn; the cancelled prompt is
never automatically replayed.

Standing approvals are stored in `data/grants.json`, keyed by seat and stable provider tool name.
`POST /approvals/answer` accepts `scope: "always"`; each pending approval exposes `always` as well
as `standing`. Surface can offer an Always button when `always` is true. `GET /grants` returns
`{grants: [{seat, tool, created_at}]}`; `DELETE /seats/{seat}/grants/{tool}` revokes one (URL-encode
the tool name). Grants apply across the seat's sessions and survive host restarts. The host sends
`allow_once` to the adapter for each granted request, so revocation applies to subsequent requests;
it does not cancel a call already allowed. A request without a stable tool identity or an
`allow_once` option cannot receive a standing grant. Adapter-native permission modes can still
bypass host approval requests; use the session's ask mode when approvals should pass through here.

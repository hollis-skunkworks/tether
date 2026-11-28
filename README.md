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
- **Health states:** `stopped`, `starting`, `idle`, `running`, `stalled` (no agent event for 120 s), `waiting` (on an approval) and `crashed`. Each session also reports its last error and keeps an agent stderr log.
- **Telemetry.** Each turn appends one `seathost.run/1` record to `<root>/telemetry/YYYY-MM-DD.jsonl`. A record carries usage (including cache read and write), per-model usage, context and cost, TTFT, duration, outcome, tools, approvals, and the seat's full `seat.lock`.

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
| `/chat/v1/...` | the libs `agent/chat` wire. **The agent name is the session id**; `conversation_id` is in the session status |

## Data root

| Path | What it holds |
|---|---|
| `<root>/data/sessions.json` | session records |
| `<root>/data/chat.db` | agent/chat log and control (SQLite) |
| `<root>/telemetry/` | run records |
| `<root>/logs/<seat>/<session>.log` | agent stderr |

## Limits (MVP)

- One owner. The bearer token, plus the Tailscale network, is the boundary.
- Claude only: adapter `claude`. Other ACP adapters plug into `-claude-acp`-style flags later.
- There is no server-side turn queue. agent/chat answers `409 run_active`, and the client queues.
- A run does not survive a seat-host restart: it ends with an error, and the ACP session resumes on the next turn.
- No auto-restart. A crashed agent stays `crashed` until it is started again.
- fs and terminal client capabilities are not offered.

## Develop

```sh
go test -race ./...   # includes chattest.RunnerConformance against a fake ACP agent
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags "-X github.com/hollis-skunkworks/seat-host/internal/host.Version=$V" ./cmd/seat-host
```

## Deploy (agent-os, Cerberus)

Cerberus on agent-os manages the service: resource `seat-host`, a systemd user unit, auto start and auto restart. Its project file is `deploy/agent-os.cerberus.yaml`. The copy Cerberus reads is registered at `agent-os:/srv/data/agent-system/seat-host/agent-os.cerberus.yaml`.

The service listens on loopback `127.0.0.1:8790` (Surface Desk runs on the same host). The bearer token is in `/srv/data/agent-system/secrets/seat-host-token`.

agent-os has no Go toolchain, so build here and install a release:

```sh
V=0.0.1-$(git rev-parse --short HEAD)
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags "-X github.com/hollis-skunkworks/seat-host/internal/host.Version=$V" -o seat-host ./cmd/seat-host
ssh agent-os mkdir -p /srv/data/agent-system/bin/seat-host/$V
scp seat-host agent-os:/srv/data/agent-system/bin/seat-host/$V/
ssh agent-os "cd /srv/data/agent-system/bin/seat-host && ln -sfn $V current && ~/.local/bin/cerberus resource reload seat-host --ack"
```

A restart ends any run that is in flight. Each session's ACP session resumes on its next turn.

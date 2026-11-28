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
| `POST /seats/{seat}/send` `{text, session?}` | hand text to a seat as a turn (forward to agent) |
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
- There is no server-side turn queue. agent/chat answers `409 run_active`, and the client queues.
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

A restart ends any run in flight. Each session's ACP session resumes on its next turn.
Runbook: Tesseract `project/hollis-labs/knowledge/runbooks/fleet-build-and-deploy-an-app`.

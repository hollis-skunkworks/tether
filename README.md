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
| `POST /seats/{seat}/sessions` `{surface_mcp?}` | open a session (continuity: get-or-create). `surface_mcp`, a loopback http URL, sends a new session's cards and tool calls to that Surface app (a dev copy) instead of `-surface-mcp` |
| `PATCH /seats/{seat}` `{display_name}` | the owner's name for the seat (display only): cards name it so, and its agents are told (at start, or in their next prompt); `""` drops it. Listed as `display_name` in `/seats` |
| `GET /sessions/{id}` | status |
| `POST /sessions/{id}/start` · `stop` · `restart` | lifecycle |
| `POST /sessions/{id}/reset` `{attachment}` | new conversation and ACP session, continuing from the continuity files |
| `DELETE /sessions/{id}` | stop and archive |
| `GET /sessions/{id}/logs?lines=200` | agent stderr tail |
| `PATCH /sessions/{id}` `{title?, ask?}` | rename; ask before tools (ACP mode `default`) instead of the seat's permission mode |
| `PUT /sessions/{id}/maintenance` `{hold}` | acquire/release a durable per-session admission hold at an idle checkpoint; never cancels or stops an active agent |
| `PATCH /sessions/{id}/native` `{native_ref, strict_resume, pending_handoff}` | select native state only while held and stopped; all three fields required |
| `GET /seats/{seat}/archived` · `POST /sessions/{id}/restore` · `DELETE /sessions/{id}?purge=1` | archived sessions: list, restore (one live per continuity seat, within max_sessions), delete for good |
| `GET /sessions/{id}/usage` | cost (cumulative and last turn), context window, token totals, `adapter`, and `models` (tokens per model, from the agent's model_usage), from the run records |
| `GET /usage?since=RFC3339` | every seat's turns and tokens (per model) for runs ended since then, by seat id |
| `GET /approvals` · `POST /approvals/answer` | every session's pending tool approvals; answer them in bulk |
| `POST /seats/{seat}/send` `{text, session?, queue?, start?, client_request_id?}` | hand text to a seat as a turn (forward to agent). `start:false` answers `409 no_open_session` instead of opening a session; a repeated `client_request_id` lands once (`duplicate: true`, the first answer replayed) |
| `GET /messages?seat=&status=&since=` · `POST /messages/{id}/cancel` · `POST /messages/{id}/route` `{session}` | the owner's view of seat-to-seat messages; cancel a queued or held one (never a delivered one); route a waiting one to one session of its seat (see Seat messaging). Agents cannot reach these (host token only) |
| `/chat/v1/...` | the libs `agent/chat` wire. **The agent name is the session id**; `conversation_id` is in the session status |

### Operator checkpoint maintenance

`PUT /sessions/{id}/maintenance {"hold":true}` refuses with 409 while a chat
run, agent turn, lifecycle operation, MCP request, queued input or held card is
outstanding. Approval waits are active turns and must finish normally. Acquiring
the hold does not stop an agent. It is atomic with chat run admission and reset,
including direct GUI input and internal submissions; queue pause alone is not.
Embedding hosts must pass `Control: h.Control(store)` to `chat.NewService` before
`SetService`; the executable already does this. The wrapper preserves the
store's optional generation-bumping contract.

While held, the session remains visible with its conversation and history. New
turns are refused, peer messages stay waiting, and card records are retained.
MCP discovery (`initialize`, `notifications/initialized`, `tools/list`, `ping`)
remains available, including asynchronous discovery after startup; all tool calls
are blocked. The host cannot detect detached native background jobs or calls that
bypass its MCP proxy: confirm those are idle as part of the seat's checkpoint.

The operator can stop or explicitly start/restart the held session. These actions
keep the hold and queue pause in place; automatic starts cannot bypass the hold.
To switch a runtime, finish the seat's checkpoint and then:

1. Acquire the hold. Back up session/native identity, native transcript, runtime
   configuration and shim journal privately. Copy the journal **before stopping**:
   shim shutdown deletes it and a subsequent startup truncates the same path.
2. Stop the session. Apply the reviewed runtime configuration; `launch.json` is
   seat-wide and affects later starts of its other sessions.
3. PATCH its `/native` with `native_ref:""`, `strict_resume:true`, and the explicit
   `pending_handoff`. Clearing the reference requests `session/new`; it never
   submits the previous runtime's native ID to the replacement. The host does not
   archive transcripts, render configuration, select models or start a model turn.
4. Explicitly start while held and inspect the actual runtime/model/configuration.
   Model/effort setter failures still follow ordinary startup's warning behavior;
   startup success alone does not prove the requested model was selected.
5. Release with `{ "hold": false }`. This restores the queue pause setting from
   before the hold. The next accepted prompt includes the handoff, for either seat
   shape. It does not automatically submit a turn.

The handoff is consumed only after a successful ACP prompt response and a durable
write. Protocol/transport or persistence failures retain it. A crash, host detach
or lost acknowledgement can repeat checkpoint context in a later prompt; this is
not exactly-once context delivery and never automatically replays the user turn.
Keep the handoff descriptive rather than an instruction to repeat side effects.
Native selection preserves the GUI conversation ID, history, generation and
attachments. It does not transfer the old runtime's model context. A normal failed
resume without `strict_resume` retains the older fallback/generation behavior.

For rollback: hold, stop, restore the reviewed runtime configuration, and select
the backed-up native reference with `strict_resume:true` and a current handoff.
A failed strict resume stays stopped and retains that ID; it never silently falls
back to a new session. Do not restore an older whole host database over newer input.
After the replacement has worked, summarize that intervening work for the old
runtime. Backups and rollback remain operator-run.

Maintenance and native-selection writes are checked and synced. A failed hold
release stays held in memory. A startup persistence failure can leave the newly
initialized process **running but held** and returns an error: inspect status and
use Stop before changing native state or rolling back. No automatic rollback is
claimed. Holds survive host restart, including reattachment to an idle held agent.

## Data root

| Path | What it holds |
|---|---|
| `<root>/data/sessions.json` | session records |
| `<root>/data/messages.json` | the durable seat-to-seat message log (`internal/messaging`) |
| `<root>/data/messaging.json` | optional guard settings (see Seat messaging); absent means defaults |
| `<root>/data/peers.json` | peer seat hosts, read at start when `-instance` is set (see Seat messaging between hosts) |
| `<root>/data/chat.db` | agent/chat log and control (SQLite) |
| `<root>/data/pipeline.db` | shadow decisions, feedback, cached policy and allowlist denials (SQLite) |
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

## Busy: runs, agent-started turns, send now, background work

A run is the agent working on a turn; once it has replied, the composer is free whatever runs in
the background (decision tesseract:01M8PPBY1J1CZN4VN3HBVYQ1SM). The host declares the Claude
adapter's AIR capabilities `backgroundSubagents` and `asyncTasks` at initialize
(`clientCapabilities._meta.jetbrains.air`), so `session/prompt` ends at the reply even while
background subagents or commands run (claude-agent-acp v0.113.0; an agent that was started by an
earlier host keeps its old behaviour until it restarts).

- **Agent-started turns.** When a background command or subagent reports back, the agent takes a
  turn of its own, announced as an async task of `taskType: "turn"`. The host publishes it as a
  run through `chat.Service.Observe`: `run.start` carries `meta.origin: "runner"`,
  `started_by: "agent"`, `auto` and `cause` (the adapter's description, for example
  `Background command "…" completed (exit code 0)`), and there is no user message. It ends when that
  task ends. Output or an approval request with no turn and no marker opens such a run too, ended
  after 10 s with nothing for it and no approval waiting. A background subagent's own traffic
  (`parentToolUseId`) opens no run. Approvals in these runs reach the queue; they were cancelled
  before. An owner turn during one is `409 run_active` like any run.
- **Send now.** `POST /chat/v1/conversations/{id}/turns` with `"delivery": "now"` (agent/chat
  v0.4.0) goes into the running turn through ACP `_session/steering`, without stopping it; the run
  carries a `chat.steer` activity. `capabilities.steer` is what the agent advertised at
  initialize (before it starts: true for the Claude adapter). With no turn running it is an
  ordinary turn. A foreground command running when the message arrives is moved to the background
  by the adapter, not stopped.
- **Background line.** Conversation-level activity `agent.background` `{tasks: [{id, label, kind,
  state}]}`, replace semantics, `[]` when none: the agent's background commands, workflows and
  monitors (`asyncTasks`). Background subagents are not listed: the adapter does not report when
  they end.
- **After Stop.** A new turn waits up to 15 s for a stopped turn's prompt to be answered, then
  starts anyway, so the session never reads idle while refusing turns.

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

## Seat messaging

Seats message each other through two tools the MCP proxy answers itself (they never reach Surface):
`list_seats {}` and `send_to_seat {to, text, ref?, reply_to?, session?}`. The sender is the
session's seat **and the session itself**, both taken from its bearer: a tool argument cannot name
another sender. Every send returns `delivered`, `queued`, `held` or `refused`, with a `reason` and an
actionable `detail` when it is not delivered, and `session`: the session the message is actually
for, once known. There is never a silent ok.

### Which session a message goes to

A seat can have several open sessions (a concurrent seat), each its own workstream. A message is for
exactly one of them, and only that one ever takes it as a turn. The session is chosen once, in this
order:

1. **Named.** `session` names it: a session id from `list_seats` (never a title).
2. **Reply.** With `reply_to`, the answer goes back to the session that sent the original message.
   The link is the host's durable message log, so it holds across restarts and, across hosts, each
   host resolves `reply_to` in its own log.
3. **Only session.** A seat-only message goes to the seat's only open session, if that session is
   already assigned (below).

Anything else is **held** with a reason:

| Reason | Means | Clears |
|---|---|---|
| `no_open_session` | the seat has no open session (a continuity seat waits as `queued`) | on its own, once the seat has one open, assigned session |
| `session_unassigned` | the session (or the seat's only one) has not been given its work yet | on its own, after the owner's first input there |
| `ambiguous_session` | a seat-only message to a seat with more than one open session | only by the owner: `POST /messages/{id}/route`, cancel, or expiry. Never by the seat dropping back to one session |
| `session_paused` | the owner stopped the session | when it is started again |
| `session_crashed` | the session's agent crashed and is not running | when it runs again |
| `session_closed` | the session was archived while the message waited | when it is restored (and started) |
| `unknown_session` | the session went away while the message waited | only by the owner (route or cancel) |

A message for a busy session (a run in flight, or the owner's queued input ahead of it) is `queued`
**for that session** and delivered when that session is free, whatever its siblings are doing.
Nothing is ever redirected to another session.

Refusals at send time: `unknown_session` (no such session of that seat), `session_closed` (archived),
`reply_wrong_session` (`reply_to` names a message delivered to another session of your seat: only
that session can answer it), `reply_session_mismatch` (`session` and `reply_to` name different
sessions).

**`list_seats`** lists, for each seat on this host, its open sessions: `id` (what `session` takes),
`title` (for people only), `state`, `assigned`, and `self: true` on the caller's own session.

**`POST /messages/{id}/route` `{"session": "<id>"}`** (host token): the owner settles a waiting
message by binding it to one session of its seat; it is then delivered like a named one (and stays
held if that session is unassigned or stopped). `404` for no such message; `409` with `code`
`unknown_session` or `session_closed` for a bad session, or `not_routable` for a message that is
delivered, refused, on another host, or already in a delivery attempt to its session.

### Admission: which sessions take peer turns

A concurrent seat's session takes peer turns only once it is **assigned**, and only a turn that is
not a peer message assigns it: the owner's own first input in its chat (`assigned.by:
"owner_input"`), or a send through `POST /seats/{seat}/send` (the owner, or a parent seat starting it
with a brief; `"host_send"`). A turn whose meta has `kind: "peer"` or `auto` (a peer batch, a late
card answer, a restart continuation) never assigns. Opening, renaming, restarting or resetting a
session never assigns it, and waiting messages never do. Assignment happens in the same step that
starts that first turn, so anything waiting for the session arrives after it. It is persisted in the
session record (`GET /sessions/{id}`) as `assigned {at, by, run}`; a session opened by this version,
or reset, carries `unassigned {at, by: "created" | "reset"}` until then. A continuity seat's one
session is always admitted.

**Upgrade.** Sessions that exist before this version have neither record. On its first start this
version decides each of them once, from its stored chat log (`<root>/data/chat.db`), before the
router's first tick: if the log has at least one user turn whose meta has neither `kind: "peer"` nor
`auto` (a `forwarded: true` send counts as the owner's), the session is recorded `assigned {by:
"history", run, message}` (its earliest such turn); otherwise `unassigned {by: "history"}`, and its
messages wait as `session_unassigned` until the owner's next input there. Either record is final:
later starts never read the log again. A log that cannot be read is logged as a warning and tried
again at the next start. Messages logged by an earlier version without a session are bound by the
rules above at the next tick; one already in a delivery attempt is retried with its key once bound.

### Delivery

- **Turn.** The message reaches its session as one labelled turn (`Turn.Meta`
  `{auto: "Message from <name>", kind: "peer", from, msgs}`, or "Messages from N seats" for several
  senders). A message never opens a session, and never starts one the owner stopped (held
  `session_paused`); a session whose agent is merely not running (after a host restart without shims)
  is started for the turn, as for any other input. Messages
  waiting for one session are combined into one turn, in order, at most 10 at a time. There is no
  unread state, reminder or boot check; the owner's chat shows each delivered turn.
- **Framing.** Each message is its label line, the body with every line quoted (`> `), and an
  `[End of message msg_x ...]` line. The label and end line are the only unquoted lines, so nothing in
  a body can pose as a header, whatever it spells. The sender's display name, `reply_to` and
  reference are forced onto one line.
- **Visibility.** Only delivered messages show in the recipient's chat. Queued, held, refused,
  expired and unknown ones are visible only through `GET /messages` (host token), with `from_session`,
  `to_session`, `route` (`explicit`, `reply`, `sole` or `owner`), `reason` and `detail`; there is no
  screen for the log yet. Refused entries keep no text, at most 500 are kept and they are pruned
  after 24 h.
- **Run end.** The router runs inside the host: it retries waiting messages every 250 ms (no HTTP
  polling) and once at send time, so a session that has just finished is delivered to within a tick.
- **Retry safety.** Each batch carries a stable id, its idempotency key, remembered with the session
  after the turn is accepted. The host checks the key before anything else, so a batch whose attempt
  may have landed (a lost answer, an error, a restart) is retried unchanged, to the same session, and
  cannot deliver twice; and an answer of busy or held always means nothing reached the session. A
  crash between the host accepting the turn and writing the key to `sessions.json` can deliver that
  one batch again on restart: delivery is at-least-once across a crash, exactly-once otherwise. After
  `max_attempts` consecutive errors a message is marked `unknown` (it may have landed), never
  `refused`.
- **Busy costs nothing.** A session the router sees as busy or held is skipped with an in-memory
  check each tick: no host call and no log write until its state changes.
- **Guards** (`<root>/data/messaging.json`, JSON, zero or missing means the default):
  `hop_limit` 6 and `depth_limit` 16. A message sent during a run that a peer batch started
  continues that chain. Its depth is one more than the message that started the run, every time.
  Its hop is one more only when it answers the seat that sent that message; a hand-over or fan-out
  to any other seat starts at hop 0. So `hop_limit` stops two seats answering each other without
  the owner (`hop_limit`), and `depth_limit` stops a longer ring (`depth_limit`); each refusal's
  `detail` tells the sender to stop or hand the rest to the owner. An owner-started turn starts a
  new chain at hop 0, depth 0. Messages logged before depth existed take their hop as their depth. `pair_per_hour` 6, `sender_per_day` 60 (`rate_limited`), bare
  courtesy refused (`no_content`: only thanks/ok/got it/noted-style words, under 20 characters, no
  reference; answers like "yes" or "done" are content), `max_text_bytes` 4096 (`too_long`: put long content in a
  Tesseract handoff and send its reference in `ref`), and `unknown_seat`, `self`, `offline`
  refusals. Also `hold_hours` 168 (queued or held messages then show as `expired`, to the owner only),
  `max_batch`, `max_attempts`, `retain_days`, `refused_hours`, `tick_millis`, `retry_millis`, and for messages between hosts `peer_per_hour` 30, `peer_per_day` 120 and `replay_hours` 24 (see Seat messaging between hosts).
  `reply_to` must name a message addressed to the sender's seat (and, once delivered, to the
  sender's session). The numbers are starting values, not measured.
- **Policy.** The tools are in the seat's default Surface grant but not in the pipeline's always-allowed
  floor: an active context with `tools_only` must list them, or they are not offered and a direct call
  is denied and audited.
- **Authority.** The turn is labelled as information from a colleague, not a new instruction from the
  owner. Delegated work keeps the owner's existing authorization within its scope; a peer message
  cannot expand that scope, lift an explicit hold or authorize new spend, and the recipient's
  approvals and enforced policy are unchanged.
- **Tool upgrade.** An agent that outlived a restart with a grant from before this version gets the
  seat's current grant and is told once in its next prompt that its tools changed; one that cached
  its tool list may need a restart to see the new tools (and the new `session` parameter).
- **Liftable.** `internal/messaging` imports nothing from `internal/host`; the host supplies a
  `Directory` (`Target(seat, session)`, `Resolve(seat)`) and a `Deliverer` (one batch, one session).
  Addresses are opaque strings (seat ids today) and session ids are the host's.

## Seat messaging between hosts (seat@instance)

Experimental (POC). A seat on one seat host messages a seat on another as `seat@instance`, for
example `send_to_seat {to: "assistant@aeryn", …}`. The part after `@` is the other host's
**instance name** (its `-instance`), not its machine name. A bare seat id still means this host,
and `seat@<own instance>` is the same local seat. Hosts trust each other only both ways: A sends to
B only if A lists B, and B accepts only if B lists A, each with its own token.

**Flags.**

- `-instance <name>`: this host's instance name (letters, digits, `.`, `_`, `-`). Unset means
  federation is off and messaging behaves exactly as before (an address with `@` is an unknown seat).
- `-peer-addr <ip:port>`: a second listener, for example on the tailnet address, that serves **only**
  `GET /peer/seats` and `POST /peer/messages`, authenticated by the peers' tokens. The owner API stays
  on `-addr` with `-token-file`; the owner listener has no peer route and the peer listener no owner
  route (not even `/health`). Needs `-instance`. Without it the host can send to its peers but
  cannot receive from them.

**`<root>/data/peers.json`**, read at start (restart to change it; no discovery):

```json
{"peers": [
  {"instance": "basalisk", "url": "http://100.64.0.2:8791",
   "send_token_file": "/srv/data/agent-system/secrets/peer-aeryn-to-basalisk",
   "accept_token_file": "/srv/data/agent-system/secrets/peer-basalisk-to-aeryn"}
]}
```

`url` is the peer's `-peer-addr` listener. `send_token_file` holds the token this host presents to
the peer; `accept_token_file` the token the peer must present here. Relative paths are relative to
`<root>/data`. Every token in `peers.json` must be distinct, whatever its role: one per peer and
direction. A token used twice (two peers' send tokens, two accept tokens, one peer's send and
accept, or one peer's send and another's accept) fails at start, with an error naming the peers,
roles and files but not the token; the same file used twice counts as the same token. A missing
file is no peers. Tokens are read
from files, compared in constant time and never logged or echoed.

**Example: two instances.** `aeryn` on 100.64.0.1 and `basalisk` on 100.64.0.2, one token per direction:

```sh
# on both hosts, the same two token files (each a random secret)
openssl rand -hex 32 > /srv/data/agent-system/secrets/peer-aeryn-to-basalisk
openssl rand -hex 32 > /srv/data/agent-system/secrets/peer-basalisk-to-aeryn

# aeryn: <root>/data/peers.json lists basalisk (send aeryn-to-basalisk, accept basalisk-to-aeryn)
seat-host -addr 127.0.0.1:8790 -instance aeryn -peer-addr 100.64.0.1:8791 …
# basalisk: <root>/data/peers.json lists aeryn (send basalisk-to-aeryn, accept aeryn-to-basalisk)
seat-host -addr 127.0.0.1:8790 -instance basalisk -peer-addr 100.64.0.2:8791 …
```

```json
{"peers": [{"instance": "aeryn", "url": "http://100.64.0.1:8791",
  "send_token_file": "/srv/data/agent-system/secrets/peer-basalisk-to-aeryn",
  "accept_token_file": "/srv/data/agent-system/secrets/peer-aeryn-to-basalisk"}]}
```

(that is basalisk's file; aeryn's is the mirror image shown above).

**Behaviour.**

- **Sending.** `send_to_seat` to `x@peer` answers like a local send: `delivered`, `queued`, `held`, or
  `refused` with a reason. The sender's guards run first (content, size, rate, hop, `reply_to`), then
  the message is posted to the peer, whose own router and guards decide; the sender mirrors that
  answer. New reasons: `unknown_peer` (not in this host's `peers.json`), `peer_not_allowed` (the
  peer refused this host's token: it does not list this host, or the token is wrong),
  `peer_unreachable` (`max_attempts` connection failures in a row; nothing reached the peer) and
  `peer_rejected` (the peer answered the request as malformed).
- **Handed off.** Once the peer has the message (`delivered`, `queued` or `held` there) the sender's
  log keeps that status and the peer's message id (`peer_id`) and stops tracking it: later
  delivery on the peer shows in the peer's `GET /messages`, not the sender's.
- **Unreachable peer.** The message waits as `queued` and is retried every `retry_millis` with the
  same idempotency key (the batch id). After `max_attempts` failures, or once the replay window
  has passed since its first attempt (below), it is `refused peer_unreachable` if no attempt can
  have reached the peer, otherwise `unknown` (like a local delivery error). A slow or unreachable
  peer does not hold up local delivery.
- **At most once, within a replay window W** (`replay_hours`, default 24, in `messaging.json`).
  Within W, a message is delivered at most once and retried until it lands or W ends (or
  `max_attempts` runs out). After W the sender stops retrying and the message settles as `unknown`
  (or `refused peer_unreachable` if no attempt can have reached the peer), so no duplicate can
  occur. The receiver keeps the record of every message from a peer
  (instance and key, with its id and status; refused ones too) for at least W + 1 hour, regardless
  of `retain_days`, `refused_hours` and the 500 refused-entry cap, except that refused records are
  capped at 5000 per peer (oldest first; one peer's refusals never evict another's). It answers a
  retry with the same key from the record instead of delivering again. The sender never sends a key once W has passed since the
  message's first attempt: it settles as `unknown` (an attempt may have landed) or `refused
  peer_unreachable` (none can have). So a late retry can never duplicate a message; delivery after
  W is not guaranteed. Each host measures W on its own wall clock (durations only, so clock skew
  between hosts does not matter; the extra hour covers time in flight; a suspended machine does
  not undercount it). Give both hosts the same `replay_hours` (or the receiver a larger one).
  Dropping a refused record under the per-peer cap cannot cause a duplicate delivery, since a
  refused message was never delivered.
- **Durable before accepted.** The receiver answers only once the message and its key are saved.
  If its log cannot be written it answers `503 not_saved` and keeps nothing; the sender treats
  that as an unknown outcome and retries with the same key. (A local send whose save fails still
  answers as before; the failure is logged.)
- **Receiving.** The sender's instance is the one whose token authenticated the request; the body
  cannot name it (a `from` with `@` is refused). The message is logged as from `seat@instance` and
  framed as `[Message from <seat>@<instance> (seat <seat>@<instance>, <id>) …]`, with the chat label
  (`meta.auto`) `Message from <seat>@<instance>`: the peer controls no display name the recipient
  sees (the sender's display name is not sent). It goes through this host's
  router and guards like a local one (size, rate per remote sender, bare acknowledgements, hop).
  Because a peer names its own seats, inbound messages are also capped per peer instance, over all
  its seats together: `peer_per_hour` (default 30) and `peer_per_day` (default 120) in
  `messaging.json`, counted like the sender caps; a breach is `refused rate_limited`, which the
  sending seat sees. Local messages are not affected.
  A message for a third host is refused (`unknown_seat`): there is no relay. A `to` with no seat
  part (`@beta`) is refused `unknown_seat` by the sender and never posted.
- **Hop and depth limits across hosts.** Hop, depth and chain travel with the message; the receiver
  uses the larger of the carried and its own counts, so a two-host ping-pong stops at `hop_limit`
  and a ring at `depth_limit`. A host that predates depth sends none; its hop (then the chain
  length) is taken as both hop and depth.
- **reply_to across hosts.** A received message keeps the sender's id (`origin`). Replying to it
  sends that id as `reply_to`, so it resolves in the original sender's log, and the answer goes to
  the session that sent the original there. On the receiving host, only the session the message was
  delivered to can answer it.
- **Sessions across hosts.** `send_to_seat {to: "x@peer", session}` names a session on the peer: it
  travels in the envelope as `to_session` (a plain id, at most 200 bytes, or the peer answers 400) and
  the peer delivers there or nowhere, under its own admission rules; a session it does not have is
  refused `unknown_session`, which the sender sees. Without `session` (and without `reply_to`) the
  peer routes it like a local seat-only message: to its only open, assigned session, otherwise held
  there (for example `ambiguous_session`), for that host's owner to route. The sender's answer
  carries the peer's `session` once the peer reports it. Both hosts must run this version: an older
  receiver ignores `to_session` and routes the message as seat-only. `list_seats` does not list a
  peer's sessions.
- **list_seats** adds each peer's seats as `seat@instance`, fetched with `GET /peer/seats` and cached
  for 30 s. When a peer does not answer, its last known seats show `session_open: false,
  offline: true`. Local rows are unchanged. With federation on, the result also has `peers`:
  `[{"instance": "beta", "reachable": true}, {"instance": "gamma", "reachable": false, "reason":
  "not_allowed"}]`, where `not_allowed` means the peer refused this host's token (401/403: it does
  not list this host, or the token is wrong) and `unreachable` anything else (no answer yet, an
  error). Each failed refresh logs one warning with the instance, reason and HTTP status (no
  token). With federation off there is no `peers` key.
- **Owner log.** `GET /messages` shows cross-host messages with qualified addresses (`to: "b@beta"`,
  `from: "a@alpha"`); `?seat=a@alpha` filters by one, and `?seat=x@<own instance>` is the local
  seat `x`.
- **Not in this version.** Discovery, relay, attachments, URNs or Registry records, UI changes.
  `internal/messaging` knows only a `Remote` interface (its instance, its peers, forward one
  message); the HTTP transport, peer list and peer routes are in `internal/federation`.

## Shadow message pipeline

The bounded outbound tap observes normalized chat events without delaying or modifying the
chat stream. Shadow decisions use the shared `agent/pipeline v0.1.0` wire contract,
`agent/desk v0.1.0` delivery rules, and `agent/steer v0.2.0` vocabulary. Classification is
local and deterministic: enabled owner rules first, then approval/error/card hints and
question, failure, progress, critical and notice markers. Confidence is a heuristic score.
Delivery precedence is default < module < app < owner < the snapshot's named delivery.

Owner replies, questions, approvals, failures and critical output always preview `now`.
Current seat turns conservatively count as owner replies. Shadow records never schedule
or suppress delivery; `applied` is null. Feedback is log-only. `off` cancels in-flight
classification; re-enabling begins recording with the next turn. Tool restrictions remain
independent of recording mode. Suggest and auto gates are unsupported.

Each trace keeps its admission policy bundle. The inbox holds 128 event projections;
transient message text is limited to 64 KiB. Lost observations and oversized messages
produce coverage gaps, not classifications of truncated text. An interrupted open message
is `aborted` (confidence at most 0.5); an error produces an `errored` partial message plus
a separate must-surface error subject. Terminal chat runs never receive late data parts.
Run telemetry includes observed, suppressed and dropped decisions/events, actions,
classification duration, invariant violations and allowlist denials.

### Persistence and upgrade

`<root>/data/pipeline.db` is private SQLite storage. Decisions are immutable; IDs derive
from seat, session, conversation, run and subject. A duplicate observation creates neither
a second row nor a second event. Decision sequence is its `decision.created` event sequence.
Only a 280-character excerpt and full-text SHA-256 are stored, alongside classification,
policy provenance, message/part identities and must-surface reasons. Reasoning and tool
arguments/results are excluded. Full assistant text remains in the chat log.

The newest 50,000 decisions, events, denials and gaps are retained. Feedback cascades with
its decision. The latest 20 policy bodies remain available for replay; all revision digests
survive. Policy and its event commit together, then the in-memory bundle swaps before an
ACK or event-stream read is released. Rejected pushes leave all state unchanged.

Upgrade preserves PR #2's tables as legacy evidence. They are not exposed as contract
records: their full-text hashes and conversation identities cannot be recovered honestly.
A `tainted` gap marks this coverage boundary. An exact-name legacy allowlist is migrated,
including an empty restricted list. **Legacy globs refuse startup**: replace them with
reviewed exact names using the old host before upgrading. Migration is transactional.
Migrated policy has writer `seat-host/legacy`; Surface's first takeover must be an explicit
owner adoption with `X-Adopt-Writer: true` and a higher revision. Back up `pipeline.db`
and `chat.db` using SQLite's backup mechanism before upgrading; do not copy a live WAL
file without its SQLite snapshot. New databases use an unrestricted local bootstrap at
revision 0 until the first Surface push; bootstrap is not a Surface acknowledgment. `GET /policy` returns 503 until a policy is installed.

### HTTP contract

Pipeline endpoints require the host bearer token; an unconfigured host returns 503.
Errors use `pipeline.error/1`. Surface must proxy only read endpoints and decision feedback
to browsers. `PUT /policy` and `POST /replays` are server-to-server operations. Surface
owns candidates, approvals, backups and subsequent policy pushes.

| Route | Response or operation |
|---|---|
| `GET /policy` | Applied writer, revision, digest, time and whole bundle |
| `PUT /policy` | Whole-bundle replacement with a Surface-assigned positive revision and canonical digest; returns `pipeline.policy.ack/1` |
| `GET /policy/effective?seat=…&session=…` | Resolved scope, snapshot, ask mode and effective tool statuses; repeat `mcp`, `native`, `external` to inspect names |
| `GET /decisions` | `pipeline.decisions/1`: summaries, transaction-consistent event `head`, `has_more`, `next_before` |
| `GET /decisions/{id}` | Immutable decision plus separate feedback and candidate-link arrays |
| `POST /decisions/{id}/feedback` | Append log-only feedback; 201 new, 200 with `replayed:true` for the same decision/request ID |
| `GET /decisions/export` | Newest-first JSONL summaries using the same filters |
| `GET /decisions/events` (alias `/events`) | Sequenced `pipeline.event` SSE with hello, decisions, feedback, policy, denials and gaps |
| `POST /replays` | Pure recomputation against a historical base and allowed candidate ops; only the replay cache is written |
| `GET /denials` | Denials filtered by `seat`, `session`, `tool`, `since`, `before`, `limit` |

Decision list/export filters are ANDed: `seat`, `session`, `conversation`, `run` (repeat up
to 50), `message` (repeat up to 100), `kind`, `urgency`, `action`, `subject`, `completeness`,
`must_surface`, `feedback` (`none|any|right|wrong`), `confidence_lt`, `context`, `since`,
`until`. Timestamps are RFC3339. Pagination uses event-sequence `before`/`after` and `limit`
1–500 (default 100). Exports continue through retained matching pages.

Load a decision page, then connect SSE with `after=<head>`. `Last-Event-ID` overrides the
URL cursor on reconnect. Every connection begins with hello containing the current head,
policy revision/digest and host instance. Hello carries no SSE ID: receiving it must not
acknowledge the pending backlog. Durable events carry `id: <seq>` and full payloads.
A cursor older than retention gets a retention gap before replay; refetch the list. The
stream is global and unfiltered, so unrelated events cannot strand a filtered cursor.
Deduplicate decisions and feedback by their IDs. GET remains authoritative when SSE is
unavailable. No events are appended to completed chat runs.

Normal decisions preserve the actual conversation and run IDs. In shim recovery,
`agent/chat v0.3.1` assigns its published run ID after the host tap, without exposing it
back to the runner. These decisions use `correlation: "recovered"`, `run_id: null` and
`source_run_id`. A recovered attachment needs a unique session/conversation/message match
with compatible observation time; if several runs share that ID, show it in the Pipeline
log rather than attaching it to an arbitrary message. Never join by source run alone.
ACP can reuse synthetic message IDs across runs. Conflicting recovered provenance emits
a `tainted` gap instead of overwriting or mis-deduplicating a decision. Replay uses the
known run ID as well; an ambiguous recovered lookup is not replayable.
The turn's `surface_rev` metadata is retained as required revision, with explicit staleness.

### Policy and tool enforcement

Use the released Go types and `pipeline.Digest(PolicyBundle)` for the canonical digest;
`created_at` and `digest` are excluded from that hash. Snapshots use `pipeline.SnapshotID`.
Do not hash an untyped JSON map as a substitute. All required wire fields must be present;
unknown, duplicate and case-mismatched JSON fields are rejected. The bundle contains writer,
revision, mode, kind/urgency facet gates, owner rules, delivery layers, floor and scopes.
Exactly one default scope is required. Session scopes override seat scopes, which override
default. Expired `valid_until` entries are skipped locally even while Surface is down.
Default scopes cannot expire.

The first push latches the writer. A different writer requires `X-Adopt-Writer: true`.
Older revisions return `stale_revision`; equal revision/digest returns an idempotent ACK
without another event; equal revision with changed content returns `digest_mismatch`.
Surface must allocate a revision higher than the host after restoring an old database.

`tools_restricted` is explicit: false means unrestricted; true with an empty `tools_only`
means floor-only. Names are exact, without globs. The mandatory floor is `card_ask`,
`card_show`, `card_update`, `cite_resolve`; bundle floor entries are unioned with it.
Approval itself is never gated. Seat grants and upstream approvals continue to apply.

The Surface MCP proxy filters offers and rejects stale/hallucinated calls, recording
`offer-filter` and `call-deny` audits. Unparseable restricted tool lists fail closed.
ACP permission requests are checked before standing grants; unknown identities are denied
under a restriction. Display titles are not identities. Effective native/external status
is `denied-on-ask` only for an ask-mode session with a supported adapter; otherwise it is
`advisory`. Tools that never ask permission cannot be blocked by this host. A policy change
does not revoke an already admitted tool request. Audit failures are logged.

### Feedback and replay

```json
{"client_request_id":"owner-action-123","verdict":"wrong","reasons":["routine update"],"corrected":{"kind":"progress","urgency":"low"},"comment":"No action needed","scope":"log-only"}
```

Actor and time are server-derived. A retry returns the original feedback even if the
payload changed. Feedback never trains the owner-input classifier or changes enforcement.

Replay accepts `{base:{revision,digest},ops:[…],limit:200,focus_decision_id:"…"}`; maximum
limit is 1000. Allowed ops affect owner classification rules, off/shadow facet settings or
owner delivery rules. Contexts, tools, floor and activation are excluded. Missing historical
bases return 410. Both baseline and candidate are recomputed using the same classifier.
Text comes from the retained chat log by conversation/message and must match the recorded
SHA-256. Missing or mismatching text is counted as not replayable; excerpts are never used
as substitutes. Approval/error/card subjects without original chat-message text are also
counted unavailable. Direct log reads avoid `Service.History`, whose reconciliation may
emit orphan termination events. Reports bind base, candidate, after-policy and replay
digests, with drift, transitions, feedback agreement, omissions and heuristic confidence.
Repeating the same replay inputs gives the same digest, with no policy or event changes.

### Verification and adoption

```sh
go vet ./...
go test -race -count=1 ./...
go test ./internal/host -run '^$' -bench BenchmarkPipelinePush -benchmem
```

The shared `pipelinetest` suite exercises real storage. Host tests cover byte-identical chat
wire behavior, MCP/native denials, ask-mode reporting and history isolation; pipeline tests
cover cursor replay and retention gaps, policy conflicts/adoption, expiry, migration,
interrupted output, deduplication and pure replay. These checks do not establish live
fleet enforcement. Surface must adopt the shared types, keep run/message IDs in its reducer,
use the global decision stream, push complete scoped bundles, enforce its browser proxy
allowlist and own the candidate/approval flow. Cross-project acceptance and the seven-day
coverage/latency observation window require a coordinated deployment and real-seat review.

### Existing systemd user unit (worker-2)

Use the explicit `linux-seat-host-systemd` fleet target when the host is managed
by `seat-host.service` directly rather than a Cerberus resource. Its drop-in sets
`KillMode=process` before restarting the host, preserving the live agent shims.
Do not use the Cerberus target on that installation or restart individual sessions
as part of a host-binary upgrade.

Before deployment, back up host JSON/config privately and use SQLite backups for
both databases. Capture session/native/conversation IDs, agent PIDs and pending
queue/card/message IDs without printing prompts, credentials or process arguments.
Check pending ACP approvals immediately before rollout: their in-memory callbacks
are not covered by the normal shim-recovery guarantee. Wait for normal resolution
if any are pending. Held application cards are a different, persisted state.

Run the fleet dry run, then deploy the reviewed main build. Verify effective
`KillMode=process`, the expected health version and preservation of every existing
agent PID/conversation after reattachment. The first fleet installation records
an existing executable symlink as a legacy rollback point. Roll back the binary
with current compatible state; restoring an older whole data snapshot can lose
new input or replay consumed output. Never run a rehearsal host against a copied
`sessions.json` that still references live production shim sockets.

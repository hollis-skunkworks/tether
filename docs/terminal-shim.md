# Local terminal shim

Tether hosts terminal sessions from rendered boot descriptions. Set
`tether.agents_outlive_host: true` and supply a terminal argv array under
`tether.adapters`. The boot directory's `launch.json` selects it with
`"terminal": {"adapter": "my-terminal"}` in place of the `acp` block.
Terminal sessions remain independent of the ACP chat conversation.

All HTTP routes below require the existing `tether.session` scope. Tether
keeps terminal records and journals under the `term` subdirectory of its shim
directory. Set a short `tether.shim_dir` when the resulting socket path would
exceed 103 bytes. Keep the directory and socket permissions private.

| Method and path | Behavior |
|---|---|
| `POST /terminal/seats/{seat}/sessions` | Open a new session from the rendered boot directory. Every open starts a new session. |
| `GET /terminal/sessions/{id}` | Read state, live PID, maintenance status and process evidence. |
| `GET /terminal/sessions/{id}/events?offset=0` | Read up to 64 terminal output frames and advance to the returned `next_offset`. Each frame's data is base64. |
| `POST /terminal/sessions/{id}/input` | Write the base64 `data` (up to 32 KiB decoded). The response reports the byte count. |
| `POST /terminal/sessions/{id}/resize` | Set positive `rows` and `cols`. |
| `POST /terminal/sessions/{id}/interrupt` | Send Ctrl-C through the PTY. In normal cooked mode, this signals the foreground job. |
| `POST /terminal/sessions/{id}/stop` | Request stop with kill fallback. Poll status to confirm exit. |
| `PUT /terminal/sessions/{id}/maintenance` | Persist `{"hold":true}` or `{"hold":false}`. A hold blocks input, resize, interrupt, and opens for the same seat. Status, replay and stop remain available. |

Every open launches a new process with a new session ID. Other sessions of
the seat, including idle ones, never refuse it. This applies to continuity
seats too, and `max_sessions` doesn't limit terminal opens. The old
`max_concurrent` setting is deprecated and ignored for terminals. The only
refusals are a maintenance hold (409 `maintenance_hold`) and the
operator-configured `MaxLive` infrastructure limit. That limit counts
running or unreachable terminal processes across the host. At the limit an
open returns 429 `admission_refused`, and the message names the limit and the
count. An ID whose session has exited remains available for replay.

Tether records the shim PID and socket path in each session's
`session.json`. When the control socket answers, the state is `running`.
Otherwise Tether inspects the recorded process before it reports a state:

| State | Meaning |
|---|---|
| `unreachable` | The socket did not answer, but the PID is alive and its command line names this session's socket. Execution state is unknown. |
| `exited` | The process is gone, or its PID now belongs to a different process (`pid_reused`). |

Status includes an `evidence` object with `pid`, `socket_present`,
`process_alive`, `checked_at` and, when known, `pid_reused`, `last_seen`
(the time the journal last recorded output) and `control_error`. A record
created before PIDs were recorded is `unreachable` while its socket file
exists, and `exited` otherwise. Takeover (Go API only) is allowed only for
an `unreachable` session. It pins the PID with a pidfd and re-checks that
the command line matches. It then sends SIGTERM, follows with SIGKILL after
3 s and records `taken_over_at`. A PID whose command line doesn't match is
never signalled. A running shim survives a host restart and
returns the same PID when inspected. Terminal journal limits and scope apply
regardless of whether a controller is currently present. A control whose
outcome is unknown must be checked before sending more input.

Native Codex/AGY workers and MCP recovery use a separate protocol and remain
follow-up work.

## Direct shim protocol

Create a private directory on a local filesystem and run the shim with the
rendered executable and its arguments. The executable inherits the shim's
working directory and environment.

```sh
terminal_root=$(mktemp -d)
tether shim -terminal -socket "$terminal_root/agent.sock" -journal "$terminal_root/agent.journal" -- /path/to/agent
```

The socket and journal must use distinct, absolute paths in the same
mode-0700 directory. A pre-existing socket or journal is refused. A terminal
session can outlive the socket controller, provided the shim remains running.
The terminal journal is retained when the child exits. Its capacity is 64 MiB.
A controller that acknowledges fully consumed output frames lets the shim
compact the journal. Capacity or journal I/O failure stops the terminal child.

On the socket, send newline-delimited JSON. Start with
`{"shim":"hello","offset":0}` or your last consumed absolute byte offset.
The hello reply gives the child PID and oldest available offset. The shim
sends journal frames from the requested offset and then streams live ones.
A new controller replaces the prior socket connection. To acknowledge output,
send `{"shim":"ack","offset":1234}` with the offset immediately after the
last consumed complete output frame, including its newline.

| Frame | Purpose |
|---|---|
| `{"terminal":"output","data":"..."}` | Base64 PTY bytes from the child |
| `{"terminal":"input","data":"..."}` | Base64 bytes to write to the PTY |
| `{"terminal":"resize","rows":31,"cols":91}` | Set the PTY window size |
| `{"terminal":"interrupt"}` | Write Ctrl-C to the PTY |
| `{"terminal":"stop"}` | Send SIGHUP to the child with SIGKILL fallback |

Keep input frames below 64 KiB inclusive of JSON wrapping. This local
protocol has no input acknowledgment or idempotency, so an ambiguous socket
write must not be automatically retried. Output may include secrets.

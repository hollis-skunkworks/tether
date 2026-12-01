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
| `POST /terminal/seats/{seat}/sessions` | Open from the rendered boot directory. An active continuity seat returns its existing ID and PID. |
| `GET /terminal/sessions/{id}` | Read state, live PID and maintenance status. |
| `GET /terminal/sessions/{id}/events?offset=0` | Read up to 64 terminal output frames and advance to the returned `next_offset`. Each frame's data is base64. |
| `POST /terminal/sessions/{id}/input` | Write the base64 `data` (up to 32 KiB decoded). The response reports the byte count. |
| `POST /terminal/sessions/{id}/resize` | Set positive `rows` and `cols`. |
| `POST /terminal/sessions/{id}/interrupt` | Send Ctrl-C through the PTY. In normal cooked mode, this signals the foreground job. |
| `POST /terminal/sessions/{id}/stop` | Request stop with kill fallback. Poll status to confirm exit. |
| `PUT /terminal/sessions/{id}/maintenance` | Persist `{"hold":true}` or `{"hold":false}`. A hold blocks input, resize, interrupt, and opens for the same seat. Status, replay and stop remain available. |

A new open after stop launches a new process with a new session ID. The old
ID remains available for replay. A running shim survives a host restart and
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

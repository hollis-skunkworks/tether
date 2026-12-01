# Local terminal shim

The terminal mode provides a local PTY with a private Unix control socket.
It is a process primitive for a future terminal session backend. ACP sessions
continue to use the shim's ACP mode. Terminal mode currently has no app HTTP
or MCP route and does not implement native Codex or AGY turn recovery.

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
| `{"terminal":"interrupt"}` | Send SIGINT to the terminal child |
| `{"terminal":"stop"}` | Send SIGHUP to the child with SIGKILL fallback |

Keep input frames below 64 KiB inclusive of JSON wrapping. This local
protocol has no input acknowledgment or idempotency, so an ambiguous socket
write must not be automatically retried. Output may include secrets.

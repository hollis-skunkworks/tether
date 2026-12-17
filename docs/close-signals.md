# Close signals to Ops (S06, D13)

`internal/closesignal` is the Ops `session_close_system` consumer of the launch and lifecycle event
stream (plan item 6). It is a leaf package: it imports nothing from `internal/host`, so the lifecycle
event interface (S05) can feed it by calling `Consumer.Handle`.

Events: `exit`, `kill`, `expired`, `supervisor` (close the session in Ops), `compaction` (a checkpoint,
sent as `session_checkpoint`, never a close), `detach` (never reported: the host is leaving agents
running).

Fields: `Session` (the Registry correlation's session id), `StartedAt` (the incarnation; every resume or
restart gets a new one, which is how Ops tells a repeated exit from a new life), `LastStatus` (one line),
`TranscriptRef` (a restricted pointer, never content).

Delivery is at-least-once. Each event is written to `SpoolDir` first, sent with retry and doubling backoff,
and removed once Ops accepts it. `Run` drains events a crash left behind. A refusal from Ops (bad
arguments) is not retried; the entry moves to `SpoolDir/rejected`. Off unless `URL` and `TokenFile` are
both set; the token is read at each attempt and never logged.

Wiring: `cmd/tether/closesignal_module.go` is the lifecycle module `ops-close` (S05's `registerLifecycleModule`).
It subscribes to exited, closed, detached and checkpoint and maps them: exit, crash and stop become `exit`
(a signal or `kill` becomes `kill`; monitor reasons `expired` and `supervisor` map to themselves); `closed`
becomes `exit` with `closed by <actor>` only when no exit was handled for that session and incarnation;
`detached` becomes `detach` and is dropped; a checkpoint with a transcript pointer becomes `compaction`.
So a host that leaves agents running closes nothing. The bus retries with backoff; the spool survives a host restart.

Config block (absent or empty means off; only one of url/token_file is a start error):

```json
"ops_close": {"url": "https://ops.example/mcp", "token_file": "/run/secrets/ops-close",
              "actor": "msg://service/tether/<host>", "spool_dir": "/var/lib/tether/ops-close"}
```

Pull side (`started_at`, `process_alive` on the launcher status view) belongs with S05's status handler.

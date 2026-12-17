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

Wiring for S05's lifecycle code: call `Handle` once per ended incarnation from the place that observes
the process end (including a supervisor that sees a process disappear), pass the incarnation start, and
start `go c.Run(ctx, 30*time.Second)` once at boot. Pull side (`started_at`, `process_alive` on the
launcher status view) belongs with the status handler.

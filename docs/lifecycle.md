# Lifecycle events and pre-start hooks

Tether v2 owns agent launch and lifecycle. Other concerns (Ops session close, per-launch Ops tokens)
hook in through `internal/lifecycle` without touching session code. Plan:
https://artifacts.nanite.cloud/a/project/agent-system/2026-12-16-s05-tether-v2-plan/latest/tether-v2-plan.md

## Writing a module

One file in `cmd/tether/`, registered from `init()` (modules never share a file):

```go
func init() { registerLifecycleModule("ops-close", func(app *module.App, bus *lifecycle.Bus) error {
    // read your settings from app.Config; return nil when not configured (absent = off)
    bus.Subscribe("ops-close", closeSubscriber{...}, lifecycle.Exited, lifecycle.Closed, lifecycle.Checkpoint)
    return nil
}) }
```

A pre-start hook (`bus.AddPreStart(name, hook)`) gets `PreStart{Session, Seat, LaunchID, Context, Resumed}` before the agent
process is spawned and returns environment variables to add (names `[A-Z][A-Z0-9_]*`; it cannot override a name the
host already set). It is bounded (20 s per hook), and a failure or timeout is logged and the start proceeds: a hook is
never fatal to a launch.

## Events (`lifecycle.Event`)

| Kind | Emitted when | Notes |
|---|---|---|
| `session.opened` | the open call created the record | carries `LaunchID`, `Context` |
| `session.started` | an agent incarnation is running (start or resume) | `Incarnation` = its start time; each start or resume is a new one |
| `session.exited` | the agent process ended | `Reason` `exit`, `crash`, `stop` (kill/expired/supervisor are for monitors); `LastStatus` one line; `TranscriptRef` a restricted pointer |
| `session.closed` | the session was archived | `Actor`: principal id, `owner` or `system` (presence readers see `launcher` for a principal id) |
| `session.detached` | the host is going down and leaves the agent running under its shim | do **not** close the session or revoke anything |
| `session.reattached` | after a host restart the agent was still running | same `Incarnation` as before; restart holders, never revoke |
| `session.checkpoint` | `POST /launch/v1/sessions/{id}/checkpoint` persisted a checkpoint | `Reason` `checkpoint`; Ops treats it as a checkpoint, never a close |

Every event names `Session`, `Seat`, `LaunchID`, `Context` and `Incarnation`. `Event.Key()` is
`kind|session|incarnation|reason`.

**Delivery:** per subscriber, in order, one at a time; a failed `Handle` is retried (4 tries, 1 s doubling); an event with the
same key reaches a subscriber at most once per host process; a full queue drops the event with an error log rather than
stall the host. A host restart does not replay events to subscribers: a subscriber that needs durability owns it once it has
accepted an event (Ops does for `session_close_system`). `Handle` must be idempotent.

The `journal` subscriber is durable (`internal/lifecycle/durable.go`, `<root>/data/events/`): sequence numbers and the epoch
survive restarts, a torn last line is truncated on open, and readers detect gaps. The optional Shared Events relay reads it by
cursor (`docs/engine.md`). `session.exited` with reason `supervisor` is also emitted when a restarted host confirms an
agent process was lost; an agent that is merely unreachable reports no exit.

## What the agent gets

The host sets `TETHER_SESSION_ID`, and for a launched session `TETHER_LAUNCH_ID` and `TETHER_<NAME>` for each launch
context entry (for example `TETHER_WORKSTREAM_ID`, `TETHER_CORRELATION_ID`), unless the seat's environment already sets them.

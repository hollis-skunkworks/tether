# Tether v2

Tether hosts agent sessions from rendered `launch.json` boot directories. It
runs ACP adapters for Claude, Codex and other ACP-compatible runtimes. It also
hosts [PTY terminal sessions](docs/terminal-shim.md) from configured adapters. Seats
can hold one continuity session or multiple concurrent sessions. A separate
shim can preserve the agent process and its event journal during a host restart.

Build with `go build ./cmd/tether`. The default command is `serve`. Set
`SUBSTRATE_CONFIG` to a YAML file with the instance's boot directory, adapter
commands and data paths. See the [architecture and API](docs/architecture.md)
and [cutover runbook](docs/cutover.md).

Development for v2 lands on `v2`. The legacy service continues from `main`.

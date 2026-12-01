# Tether v2 contributors

Work from the GitHub `v2` branch. The Substrate program lives in `cmd/tether`.
Regenerate `substrate_wiring.go` when changing the adjacent manifest. The
engine and ACP session semantics live under `internal/host`. Test with
`go vet ./...` and `go test -race ./...`.

Keep live service changes with Cerberus. Follow the [cutover runbook](docs/cutover.md)
for databases, identity and session state.

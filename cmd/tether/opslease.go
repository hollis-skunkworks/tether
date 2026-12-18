package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/host"
	"github.com/hollis-skunkworks/tether/internal/opslease"
)

// The runtime's Ops lease heartbeat (CW-20261218-0053 #32383): while a launched session has a run in
// progress, renew its Ops lease with the session's own ops token, so a long turn does not outlive the
// lease. Settings come from the `ops_lease` config block; absent means off. It needs ops_actor (the
// session's token).
type opsLeaseSettings struct {
	URL             string `json:"url"`                        // the Ops MCP endpoint the session's tools use
	IntervalSeconds int    `json:"interval_seconds,omitempty"` // default 120 (Ops leases last 300 s)
}

func startOpsLease(ctx context.Context, app *module.App, h *host.Host) error {
	raw, ok := app.Config["ops_lease"]
	if !ok || raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return fmt.Errorf("ops_lease config: %w", err)
	}
	var s opsLeaseSettings
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return fmt.Errorf("ops_lease config: %w", err)
	}
	if s.URL == "" {
		return fmt.Errorf("ops_lease config: url is required")
	}
	if opsActorSource == nil {
		return fmt.Errorf("ops_lease needs ops_actor (the session's own ops token)")
	}
	src := opsActorSource
	hb, err := opslease.New(opslease.Config{
		URL:      s.URL,
		Interval: time.Duration(s.IntervalSeconds) * time.Second,
		Active:   func() []string { return activeRuns(h) },
		TokenFile: func(id string) string {
			c, _ := src()
			return c.TokenFile(id)
		},
		Log: slog.Default(),
	})
	if err != nil {
		return err
	}
	go hb.Run(ctx)
	return nil
}

// activeRuns are the sessions with a run in progress (the only ones whose lease is renewed).
func activeRuns(h *host.Host) []string {
	if h == nil {
		return nil
	}
	var out []string
	for _, st := range h.LiveSessions() {
		if st.ActiveRun != "" {
			out = append(out, st.ID)
		}
	}
	return out
}

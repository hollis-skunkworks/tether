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
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/opslease"
)

// The runtime's Ops lease heartbeat (CW-20261218-0053 #32383): while a launched session has a run in
// progress, renew its Ops lease with the session's own ops token, so a long turn does not outlive the
// lease. Settings come from the `ops_lease` config block; absent means off. It needs ops_actor (the
// session's token).
type opsLeaseSettings struct {
	URL             string `json:"url"`                        // the Ops MCP endpoint the session's tools use
	IntervalSeconds int    `json:"interval_seconds,omitempty"` // default 120 (Ops leases last 300 s)
	// AlwaysSeats are duty seats (ops-lead, ops-dispatch, ops-landing) whose lease is renewed for the
	// whole life of a running session, idle or not: a duty seat waits for work between turns and must
	// not lose its lease while it waits (CW-20261218-0053 #32478). Other sessions are renewed only
	// while a run is in progress.
	AlwaysSeats []string `json:"always_seats,omitempty"`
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
	sel, err := hookSelector(app, "ops-lease", true)
	if err != nil {
		return err
	}
	sel = both(opsActorSelector, sel)
	always := map[string]bool{}
	for _, seat := range s.AlwaysSeats {
		always[seat] = true
	}
	hb, err := opslease.New(opslease.Config{
		URL:      s.URL,
		Interval: time.Duration(s.IntervalSeconds) * time.Second,
		Active:   func() []string { return leaseTargets(selectedStatuses(liveStatuses(h), sel), always) },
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

func liveStatuses(h *host.Host) []host.Status {
	if h == nil {
		return nil
	}
	return h.LiveSessions()
}

// leaseTargets are the sessions whose Ops lease is renewed now: every session with a run in progress,
// and every running session (agent process alive) of an always-on duty seat.
func leaseTargets(sts []host.Status, always map[string]bool) []string {
	var out []string
	for _, st := range sts {
		switch {
		case st.Archived:
		case st.ActiveRun != "":
			out = append(out, st.ID)
		case always[st.Seat] && st.PID != 0:
			out = append(out, st.ID)
		}
	}
	return out
}

// selectedStatuses keeps the sessions the lease hook is bound to.
func selectedStatuses(sts []host.Status, sel lifecycle.Selector) []host.Status {
	if sel == nil {
		return sts
	}
	var out []host.Status
	for _, st := range sts {
		if selectsStatus(sel, st) {
			out = append(out, st)
		}
	}
	return out
}

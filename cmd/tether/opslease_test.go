package main

import (
	"context"
	"strings"
	"testing"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/host"
)

func TestStartOpsLeaseConfig(t *testing.T) {
	ctx := context.Background()
	if err := startOpsLease(ctx, &module.App{Config: map[string]any{}}, nil); err != nil {
		t.Fatalf("absent config must be off: %v", err)
	}
	for name, cfg := range map[string]any{
		"unknown field": map[string]any{"url": "http://x", "bogus": 1},
		"no url":        map[string]any{},
	} {
		if err := startOpsLease(ctx, &module.App{Config: map[string]any{"ops_lease": cfg}}, nil); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	saved := opsActorSource
	opsActorSource = nil
	defer func() { opsActorSource = saved }()
	if err := startOpsLease(ctx, &module.App{Config: map[string]any{"ops_lease": map[string]any{"url": "http://x"}}}, nil); err == nil || !strings.Contains(err.Error(), "ops_actor") {
		t.Fatalf("without ops_actor: %v", err)
	}
	if got := leaseTargets(liveStatuses(nil), nil); got != nil {
		t.Fatalf("no host: %v", got)
	}
}

// Duty seats keep their lease while idle; other sessions only while a run is active; stopped and
// archived sessions never (CW-20261218-0053 #32478).
func TestLeaseTargets(t *testing.T) {
	st := func(id, seat, run string, pid int, archived bool) host.Status {
		var s host.Status
		s.ID, s.Seat, s.ActiveRun, s.PID, s.Archived = id, seat, run, pid, archived
		return s
	}
	sts := []host.Status{
		st("w1", "worker-engineer", "run_1", 10, false), // worker mid-turn: renewed
		st("w2", "worker-engineer", "", 11, false),      // idle worker: not renewed
		st("l1", "ops-landing", "", 12, false),          // idle duty seat, process alive: renewed
		st("l2", "ops-landing", "", 0, false),           // stopped duty seat: not renewed
		st("d1", "ops-dispatch", "", 13, true),          // archived: never
		st("x1", "ops-lead", "run_2", 14, false),        // duty seat mid-turn: renewed
	}
	got := strings.Join(leaseTargets(sts, map[string]bool{"ops-landing": true, "ops-dispatch": true, "ops-lead": true}), ",")
	if got != "w1,l1,x1" {
		t.Fatalf("targets %s, want w1,l1,x1", got)
	}
	if got := strings.Join(leaseTargets(sts, nil), ","); got != "w1,x1" {
		t.Fatalf("without always seats: %s", got)
	}
}

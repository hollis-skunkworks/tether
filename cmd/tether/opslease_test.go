package main

import (
	"context"
	"strings"
	"testing"

	"github.com/hollis-labs/substrate/module"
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
	if got := activeRuns(nil); got != nil {
		t.Fatalf("activeRuns(nil) = %v", got)
	}
}

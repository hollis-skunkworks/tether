package main

import (
	"testing"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

func TestOpsActorModuleAbsentIsOffAndIncompleteFails(t *testing.T) {
	bus := lifecycle.New(lifecycle.Options{})
	defer bus.Close(0)
	if err := startOpsActor(&module.App{Config: map[string]any{}}, bus); err != nil {
		t.Fatalf("absent config must be off: %v", err)
	}
	if env := bus.PreStart(t.Context(), lifecycle.PreStart{Session: "s", Seat: "x"}); len(env) != 0 {
		t.Fatalf("off module added env: %v", env)
	}
	if err := startOpsActor(&module.App{Config: map[string]any{"ops_actor": map[string]any{"warden_url": "https://w"}}}, bus); err == nil {
		t.Fatal("an incomplete inline config must fail the start")
	}
	if err := startOpsActor(&module.App{Config: map[string]any{"ops_actor": map[string]any{"bogus": 1}}}, bus); err == nil {
		t.Fatal("unknown keys must be refused")
	}
	// config_file: a missing file is off, not an error.
	if err := startOpsActor(&module.App{Config: map[string]any{"ops_actor": map[string]any{"config_file": t.TempDir() + "/none.json"}}}, bus); err != nil {
		t.Fatal(err)
	}
}

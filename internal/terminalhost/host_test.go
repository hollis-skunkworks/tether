package terminalhost

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLaunchGuardsAndFailedSpawnCleanup(t *testing.T) {
	root, err := os.MkdirTemp("", "tether-term-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	boot := filepath.Join(root, "boot")
	seat := filepath.Join(boot, "test")
	if err := os.MkdirAll(seat, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(seat, "launch.json"), []byte(`{
		"schema":"seat-launch/0", "seat":"test", "shape":"continuity",
		"terminal":{"adapter":"test"}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	held := true
	cfg := Config{
		BootRoot:        boot,
		Root:            filepath.Join(root, "term"),
		Adapters:        map[string][]string{"test": {"/bin/false"}},
		Shim:            []string{filepath.Join(root, "missing-shim")},
		MaintenanceHeld: func(seat string) bool { return held && seat == "test" },
	}
	host, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	empty := func(path string) {
		t.Helper()
		entries, err := os.ReadDir(path)
		if err != nil || len(entries) != 0 {
			t.Fatalf("failed launch left terminal records in %s: %v", path, err)
		}
	}
	if _, err := host.launch(context.Background(), "test"); !errors.Is(err, errMaintenance) {
		t.Fatalf("hold: got %v", err)
	}
	empty(cfg.Root)
	held = false
	if _, err := host.launch(context.Background(), "test"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing shim: got %v", err)
	}
	empty(cfg.Root)
	cfg.Root = filepath.Join(root, strings.Repeat("x", maxSocketPathBytes))
	host, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := host.launch(context.Background(), "test"); err == nil || !strings.Contains(err.Error(), "socket path is too long") {
		t.Fatalf("socket preflight: got %v", err)
	}
	empty(cfg.Root)
}

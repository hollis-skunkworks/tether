package main

import (
	"reflect"
	"strings"
	"testing"

	"github.com/hollis-labs/substrate/module"
)

func TestWorkspaceFactRootsSetting(t *testing.T) {
	base := func(roots any) *module.App {
		tc := map[string]any{"boot_root": "/b", "root": "/r", "owner": "o"}
		if roots != nil {
			tc["workspace_fact_roots"] = roots
		}
		return &module.App{Config: map[string]any{"tether": tc}}
	}
	cfg, err := readSettings(base(nil))
	if err != nil || len(cfg.WorkspaceFactRoots) != 0 {
		t.Fatalf("default must be empty: %v %v", cfg.WorkspaceFactRoots, err)
	}
	cfg, err = readSettings(base([]any{"/home/u/.local/share/ops/profiles"}))
	if err != nil || !reflect.DeepEqual(cfg.WorkspaceFactRoots, []string{"/home/u/.local/share/ops/profiles"}) {
		t.Fatalf("roots: %v %v", cfg.WorkspaceFactRoots, err)
	}
	if _, err := readSettings(base([]any{"relative/profiles"})); err == nil || !strings.Contains(err.Error(), "workspace_fact_roots") {
		t.Fatalf("a relative root must be refused: %v", err)
	}
}

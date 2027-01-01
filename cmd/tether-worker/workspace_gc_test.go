package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkspaceGCCommandRejectsBadIdle(t *testing.T) {
	for _, v := range []string{"-1d", "99999d", "abc", "-5h"} {
		root := t.TempDir()
		cmd := workspaceGCCommand(&root)
		cmd.SetOut(&bytes.Buffer{})
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetArgs([]string{"--archive-dir", t.TempDir(), "--idle", v})
		if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), "--idle") {
			t.Errorf("--idle %s: err=%v", v, err)
		}
	}
}

func TestWorkspaceGCCommandReportsThenApplies(t *testing.T) {
	if _, err := exec.LookPath("zstd"); err != nil {
		t.Skip("zstd not installed")
	}
	root, arch := t.TempDir(), t.TempDir()
	ws := filepath.Join(root, "workspaces", "w1")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "f"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("touch", "-d", "90 days ago", ws, filepath.Join(ws, "f")).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	run := func(extra ...string) string {
		var out bytes.Buffer
		cmd := workspaceGCCommand(&root)
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(append([]string{"--archive-dir", arch, "--idle", "30d"}, extra...))
		if err := cmd.Execute(); err != nil {
			t.Fatalf("%v\n%s", err, out.String())
		}
		return out.String()
	}
	rep := run()
	if !strings.Contains(rep, "delete\tw1\t") || !strings.Contains(rep, "report-only") {
		t.Errorf("report: %s", rep)
	}
	if _, err := os.Stat(ws); err != nil {
		t.Fatal("report-only deleted the workspace")
	}
	app := run("--apply")
	if !strings.Contains(app, "deleted\tw1\t") || !strings.Contains(app, "archived+deleted 1") {
		t.Errorf("apply: %s", app)
	}
	if _, err := os.Stat(ws); !os.IsNotExist(err) {
		t.Error("workspace survived --apply")
	}
	if m, _ := filepath.Glob(filepath.Join(arch, "*", "apply-*.txt")); len(m) != 1 {
		t.Errorf("apply output not saved next to the archives: %v", m)
	}
}

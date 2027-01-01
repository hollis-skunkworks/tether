package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkspaceGCCommandRejectsBadIdleDays(t *testing.T) {
	for _, v := range []string{"-1", "365000", "9223372036854775807"} {
		root := t.TempDir()
		cmd := workspaceGCCommand(&root)
		cmd.SetOut(&bytes.Buffer{})
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetArgs([]string{"--gone", "hollis-labs/loom=" + t.TempDir(), "--idle-days", v})
		err := cmd.Execute()
		if err == nil || !strings.Contains(err.Error(), "--idle-days") {
			t.Errorf("--idle-days %s: err=%v", v, err)
		}
	}
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "workspaces"), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := workspaceGCCommand(&root)
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetArgs([]string{"--gone", "hollis-labs/loom=" + t.TempDir(), "--idle-days", "30"})
	if err := cmd.Execute(); err != nil {
		t.Errorf("valid idle-days rejected: %v", err)
	}
}

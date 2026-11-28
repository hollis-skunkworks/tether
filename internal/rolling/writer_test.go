package rolling

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRotationKeepsRecentBytesAndContinuesAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.log")
	w := &Writer{Path: path, MaxBytes: 4, Backups: 2}
	if n, err := w.Write([]byte("abcdefghijklmn")); err != nil || n != 14 {
		t.Fatalf("write: %d %v", n, err)
	}
	// A new owner resumes the current file, with the same bounds.
	w = &Writer{Path: path, MaxBytes: 4, Backups: 2}
	if _, err := w.Write([]byte("opqrst")); err != nil {
		t.Fatal(err)
	}
	var got strings.Builder
	for _, name := range []string{path + ".2", path + ".1", path} {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		got.Write(b)
	}
	if got.String() != "ijklmnopqrst" {
		t.Fatalf("retained bytes = %q", got.String())
	}
}

func TestRotationDisabled(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.log")
	w := &Writer{Path: path, MaxBytes: -1}
	for _, p := range []string{"first", "second"} {
		if _, err := w.Write([]byte(p)); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != "firstsecond" {
		t.Fatalf("log: %q %v", b, err)
	}
}

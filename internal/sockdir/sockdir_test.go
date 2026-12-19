package sockdir

import (
	"os"
	"strings"
	"testing"
)

func TestNewIsShortAndRemoved(t *testing.T) {
	var dir string
	t.Run("use", func(t *testing.T) {
		dir = New(t)
		if !strings.HasPrefix(dir, "/tmp/ts") || len(dir) > 20 {
			t.Fatalf("dir %q is not short", dir)
		}
		if fi, err := os.Stat(dir); err != nil || !fi.IsDir() {
			t.Fatalf("dir: %v", err)
		}
	})
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("dir %q left behind: %v", dir, err)
	}
}

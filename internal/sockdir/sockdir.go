// Package sockdir gives tests a short directory for unix sockets.
package sockdir

import (
	"os"
	"testing"
)

// New returns a fresh directory directly under /tmp, removed when the test ends, for anything a
// test puts a unix socket in: a shim_dir, a terminal host root, a listener. A socket path is
// limited to 107 bytes (sun_path), and t.TempDir() and os.MkdirTemp("", ...) live under $TMPDIR,
// whose length the test does not control (a CI runner's disk-backed temp dir is long enough to
// push shim sockets past the limit). Use t.TempDir() for everything else.
func New(t testing.TB) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "ts")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

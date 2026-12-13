package host

import (
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The Surface app's bearer key: read from its file when it changes (minted or rotated after the
// host started, no restart), absent while the file is missing, and never sent to another origin.
func TestSurfaceKeyFile(t *testing.T) {
	prev := surfaceKeyRecheck
	surfaceKeyRecheck = 0
	t.Cleanup(func() { surfaceKeyRecheck = prev })
	path := filepath.Join(t.TempDir(), "basalisk.key")
	h := &Host{cfg: Config{SurfaceMCP: "http://127.0.0.1:8190/mcp", SurfaceKeyFile: path},
		log: slog.New(slog.NewTextHandler(io.Discard, nil)), surfaceKey: &surfaceKey{path: path}}
	auth := func(u string) string {
		req, _ := http.NewRequest(http.MethodPost, u, nil)
		h.authorizeSurface(req)
		return req.Header.Get("Authorization")
	}
	if got := auth("http://127.0.0.1:8190/mcp"); got != "" {
		t.Fatalf("no key file yet, sent %q", got)
	}
	if err := os.WriteFile(path, []byte("key-one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := auth("http://127.0.0.1:8190/mcp"); got != "Bearer key-one" {
		t.Fatalf("after the key appeared: %q", got)
	}
	if got := auth("http://127.0.0.1:8190/api/cards/cd_1/delivered"); got != "Bearer key-one" {
		t.Fatalf("card routes on the same app: %q", got)
	}
	if got := auth("http://127.0.0.1:9999/mcp"); got != "" {
		t.Fatalf("a dev copy on another origin must not get the key: %q", got)
	}
	time.Sleep(10 * time.Millisecond) // a distinct modification time
	if err := os.WriteFile(path, []byte("key-two-rotated"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := auth("http://127.0.0.1:8190/mcp"); got != "Bearer key-two-rotated" {
		t.Fatalf("after rotation: %q", got)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if got := auth("http://127.0.0.1:8190/mcp"); got != "" {
		t.Fatalf("after the file was removed: %q", got)
	}
	off := &Host{cfg: Config{SurfaceMCP: "http://127.0.0.1:8190/mcp"}, log: h.log, surfaceKey: &surfaceKey{}}
	req, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:8190/mcp", nil)
	off.authorizeSurface(req)
	if req.Header.Get("Authorization") != "" {
		t.Fatal("no key file configured: no key")
	}
}

func TestSurfaceKeyDefaultPath(t *testing.T) {
	if got := surfaceKeyPath(Config{Root: "/data/seat-host"}); got != "/data/seat-host/secrets/surface.key" {
		t.Fatalf("default %q", got)
	}
	if got := surfaceKeyPath(Config{Root: "/data/seat-host", SurfaceKeyFile: "/k"}); got != "/k" {
		t.Fatalf("flag %q", got)
	}
}

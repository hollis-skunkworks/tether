package host

import (
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// The Surface app the host calls (Config.SurfaceMCP) can require a bearer key once its sign-in
// gate is on (Manifold login rollout, 2026-12-01). Config.SurfaceKeyFile names a file holding that
// key. It is read when it changes, so a key minted or rotated after the host started is used
// at once, with no restart; while the file is missing or empty no Authorization is sent (an app
// without the gate needs none). The key goes only to the host's own Surface app: never to a
// session's dev copy (Record.SurfaceMCP) on another origin.

// surfaceKeyPath is Config.SurfaceKeyFile, or <root>/secrets/surface.key when it is empty, so a
// key can be put in place without changing how the host is started.
func surfaceKeyPath(cfg Config) string {
	if cfg.SurfaceKeyFile != "" || cfg.Root == "" {
		return cfg.SurfaceKeyFile
	}
	return filepath.Join(cfg.Root, "secrets", "surface.key")
}

// surfaceKey caches the key file by modification time and size.
type surfaceKey struct {
	mu      sync.Mutex
	path    string
	mod     time.Time
	size    int64
	key     string
	warned  bool
	checked time.Time
}

// surfaceKeyRecheck bounds how often the key file is stat'ed.
var surfaceKeyRecheck = time.Second

func (k *surfaceKey) get(h *Host) string {
	if k == nil || k.path == "" {
		return ""
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	if !k.checked.IsZero() && now.Sub(k.checked) < surfaceKeyRecheck {
		return k.key
	}
	k.checked = now
	fi, err := os.Stat(k.path)
	if err != nil {
		if k.key != "" || !k.warned {
			h.log.Warn("surface key file unreadable; calling the Surface app without a key", "path", k.path, "err", err)
			k.warned = true
		}
		k.key, k.mod, k.size = "", time.Time{}, 0
		return ""
	}
	if fi.ModTime().Equal(k.mod) && fi.Size() == k.size {
		return k.key
	}
	b, err := os.ReadFile(k.path)
	if err != nil {
		h.log.Warn("surface key file unreadable; calling the Surface app without a key", "path", k.path, "err", err)
		k.key = ""
		return ""
	}
	k.key, k.mod, k.size, k.warned = strings.TrimSpace(string(b)), fi.ModTime(), fi.Size(), false
	if k.key != "" {
		h.log.Info("surface key loaded", "path", k.path)
	}
	return k.key
}

// sameOrigin reports whether a and b have the same scheme and host.
func sameOrigin(a, b string) bool {
	ua, err1 := url.Parse(a)
	ub, err2 := url.Parse(b)
	return err1 == nil && err2 == nil && ua.Host != "" && strings.EqualFold(ua.Scheme, ub.Scheme) && strings.EqualFold(ua.Host, ub.Host)
}

// authorizeSurface sets the bearer key on a request to the host's Surface app.
func (h *Host) authorizeSurface(req *http.Request) {
	if h.cfg.SurfaceMCP == "" || !sameOrigin(req.URL.String(), h.cfg.SurfaceMCP) {
		return
	}
	if key := h.surfaceKey.get(h); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
}

var surfaceClient = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

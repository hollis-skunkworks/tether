package host

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
)

func TestPresenceWorkspaceFacts(t *testing.T) {
	e := newLaunchEnv(t)
	pres := httptest.NewServer(e.launcher.PresenceHandler())
	defer pres.Close()
	call := func(method, source string) (int, map[string]any) {
		t.Helper()
		req, _ := http.NewRequest(method, pres.URL+"/workspaces?source="+url.QueryEscape(source), nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var v map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&v)
		return resp.StatusCode, v
	}
	root := filepath.Join(t.TempDir(), "profiles")
	mirror := filepath.Join(root, "worker-test", "mirror-x")
	if err := os.MkdirAll(mirror, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("mirror-x", filepath.Join(root, "worker-test", "current")); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "worker-test", "current")

	// Off by default.
	if code, v := call("GET", source); code != 404 || v["code"] != "not_configured" {
		t.Fatalf("unconfigured: %d %v", code, v)
	}

	e.h.cfg.WorkspaceFactRoots = []string{root}
	code, v := call("GET", source)
	if code != 200 || v["source"] != source || v["observed_at"] == nil {
		t.Fatalf("no manifest: %d %v", code, v)
	}
	if m := v["mirror"].(map[string]any); m["present"] != false || v["complete"] != false {
		t.Fatalf("mirror: %v", v)
	}
	if rs, ok := v["repos"].([]any); !ok || len(rs) != 0 {
		t.Fatalf("repos must be an empty list: %v", v["repos"])
	}

	if err := os.WriteFile(filepath.Join(mirror, "MIRROR.json"), []byte(`{"schema":"worker-mirror/1","profile":"worker-test","refreshed_at":"2026-12-19T00:00:00Z","repos":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, v := call("GET", source); code != 200 || v["complete"] != true || v["mirror"].(map[string]any)["present"] != true || v["mirror"].(map[string]any)["profile"] != "worker-test" {
		t.Fatalf("manifest: %d %v", code, v)
	}

	if code, v := call("GET", t.TempDir()); code != 403 || v["code"] != "outside_fact_roots" {
		t.Fatalf("outside: %d %v", code, v)
	}
	if code, v := call("GET", filepath.Join(root, "worker-test", "gone")); code != 404 || v["code"] != "source_not_found" {
		t.Fatalf("missing: %d %v", code, v)
	}
	if code, v := call("GET", "worker-test/current"); code != 400 || v["code"] != "invalid_request" {
		t.Fatalf("relative: %d %v", code, v)
	}
	// Read only.
	for _, m := range []string{"POST", "PUT", "DELETE"} {
		if code, _ := call(m, source); code != 405 {
			t.Errorf("%s /workspaces: %d", m, code)
		}
	}
}

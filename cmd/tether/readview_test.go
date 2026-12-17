package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hollis-skunkworks/tether/internal/host"
)

func readFixture(t *testing.T, withCatalog bool) (settings, http.Handler, http.Handler, http.Handler) {
	t.Helper()
	root := t.TempDir()
	cfg := settings{BootRoot: filepath.Join(root, "boot"), Adapters: map[string][]string{"local": {"local"}, "codex": {"codex"}}}
	if err := os.Mkdir(cfg.BootRoot, 0700); err != nil {
		t.Fatal(err)
	}
	var installed http.Handler
	if withCatalog {
		cfg.Catalog = filepath.Join(root, "catalog.json")
		if err := os.WriteFile(cfg.Catalog, []byte(`{"revision":"v1","templates":[{"id":"assistant","name":"Assistant","summary":"helps","instructions":"private guide","skills":["guide"]}],"profiles":[{"id":"local","label":"Local","model":"test","models":["other"]},{"id":"codex","label":"Codex","model":"account default","models":["sol"]}],"skill_text":{"guide":"private skill"}}`), 0600); err != nil {
			t.Fatal(err)
		}
		runtime, err := host.New(host.Config{BootRoot: cfg.BootRoot, Root: root})
		if err != nil {
			t.Fatal(err)
		}
		if installed, err = installer(cfg, runtime); err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		installed.ServeHTTP(rr, httptest.NewRequest("POST", "/installations", strings.NewReader(`{"revision":"v1","workspace":"trial","profile":"local","definition":"assistant","name":"Lab"}`)))
		if rr.Code != 201 {
			t.Fatalf("install: %d %s", rr.Code, rr.Body.String())
		}
	}
	inst, prof := catalogReadHandlers(cfg, installed)
	return cfg, installed, inst, prof
}

func TestPresenceCatalogViewIsReadOnlyAndRedacted(t *testing.T) {
	_, installed, inst, prof := readFixture(t, true)
	get := func(h http.Handler, path string) (int, string) {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest("GET", path, nil))
		return rr.Code, rr.Body.String()
	}
	code, body := get(inst, "/presence/v1/installations")
	if code != 200 {
		t.Fatalf("installations: %d %s", code, body)
	}
	var iv struct {
		CatalogEnabled bool             `json:"catalog_enabled"`
		Installations  []map[string]any `json:"installations"`
	}
	if json.Unmarshal([]byte(body), &iv) != nil || !iv.CatalogEnabled || len(iv.Installations) != 1 {
		t.Fatalf("installations body: %s", body)
	}
	row := iv.Installations[0]
	if row["workspace"] != "trial" || row["name"] != "Lab" || row["profile"] != "local" || row["model"] != "test" || row["removed"] != false {
		t.Fatalf("row: %v", row)
	}
	if _, has := row["version"]; has {
		t.Fatalf("the edit concurrency token must not be in the read view: %v", row)
	}
	code, body = get(prof, "/presence/v1/profiles")
	var pv struct {
		Revision  string           `json:"revision"`
		Profiles  []map[string]any `json:"profiles"`
		Templates []map[string]any `json:"templates"`
	}
	if code != 200 || json.Unmarshal([]byte(body), &pv) != nil || pv.Revision != "v1" || len(pv.Profiles) != 2 || len(pv.Templates) != 1 {
		t.Fatalf("profiles: %d %s", code, body)
	}
	if pv.Profiles[0]["id"] == nil || pv.Profiles[0]["model"] == nil || pv.Templates[0]["id"] != "assistant" {
		t.Fatalf("profiles/templates content: %s", body)
	}
	for _, b := range []string{body, mustGet(t, inst)} {
		for _, banned := range []string{"private", "instructions", "skill_text", "token", "secret", "version"} {
			if strings.Contains(b, banned) {
				t.Errorf("read view leaks %q: %s", banned, b)
			}
		}
	}
	// No write: every method but GET is refused, and nothing changed on disk.
	for _, h := range []http.Handler{inst, prof} {
		for _, m := range []string{"POST", "PUT", "PATCH", "DELETE"} {
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, httptest.NewRequest(m, "/x", strings.NewReader(`{"revision":"v1","workspace":"evil","profile":"local","definition":"assistant","name":"X"}`)))
			if rr.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s: %d", m, rr.Code)
			}
		}
	}
	if code, body := get(installed, "/installations"); code != 200 || strings.Contains(body, "evil") {
		t.Fatalf("a write got through: %s", body)
	}
}

func mustGet(t *testing.T, h http.Handler) string {
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest("GET", "/x", nil))
	return rr.Body.String()
}

func TestPresenceCatalogViewWithoutACatalog(t *testing.T) {
	_, _, inst, prof := readFixture(t, false)
	for _, h := range []http.Handler{inst, prof} {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest("GET", "/x", nil))
		var v map[string]any
		if rr.Code != 200 || json.Unmarshal(rr.Body.Bytes(), &v) != nil || v["catalog_enabled"] != false {
			t.Fatalf("no catalog: %d %s", rr.Code, rr.Body.String())
		}
	}
}

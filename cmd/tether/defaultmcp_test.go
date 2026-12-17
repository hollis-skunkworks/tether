package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hollis-skunkworks/tether/internal/host"
	"github.com/hollis-skunkworks/tether/internal/seats"
)

func TestCreatedAgentsGetTheHostTools(t *testing.T) {
	root := t.TempDir()
	cfg := settings{Catalog: filepath.Join(root, "catalog.json"), BootRoot: filepath.Join(root, "boot"), Adapters: map[string][]string{"codex": {"codex"}}}
	if err := os.Mkdir(cfg.BootRoot, 0700); err != nil {
		t.Fatal(err)
	}
	put := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	put(cfg.Catalog, `{"revision":"v1","templates":[{"id":"all","instructions":"x","skills":[]},{"id":"narrow","instructions":"x","skills":[],"mcp":["torque","absent"]}],"profiles":[{"id":"codex","model":"account default"}]}`)
	runtime, err := host.New(host.Config{BootRoot: cfg.BootRoot, Root: root})
	if err != nil {
		t.Fatal(err)
	}
	create := func(h http.Handler, role, id string) {
		t.Helper()
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest("POST", "/installations", strings.NewReader(`{"revision":"v1","definition":"`+role+`","profile":"codex","workspace":"`+id+`","name":"n"}`)))
		if rr.Code != 201 {
			t.Fatalf("status %d: %s", rr.Code, rr.Body.String())
		}
	}
	names := func(id string) string {
		t.Helper()
		servers, err := seats.Load(filepath.Join(cfg.BootRoot, id)).MCPServers()
		if err != nil {
			t.Fatal(err)
		}
		var n []string
		for _, s := range servers {
			n = append(n, s.Name)
		}
		return strings.Join(n, ",")
	}

	// Created before the host had a default set: no tools.
	h, err := installer(cfg, runtime)
	if err != nil {
		t.Fatal(err)
	}
	create(h, "all", "early")
	if got := names("early"); got != "" {
		t.Fatalf("early: %q", got)
	}

	cfg.DefaultMCP = filepath.Join(root, "default.json")
	put(cfg.DefaultMCP, `{"mcpServers":{"tesseract":{"command":"t"},"torque":{"command":"q"}}}`)
	if h, err = installer(cfg, runtime); err != nil {
		t.Fatal(err)
	}
	create(h, "all", "full")
	create(h, "narrow", "slim")
	for id, want := range map[string]string{"early": "tesseract,torque", "full": "tesseract,torque", "slim": "torque"} {
		if got := names(id); got != want {
			t.Fatalf("%s: got %q want %q", id, got, want)
		}
	}
	// Still managed: Agent Chat can list, change and remove them.
	if got := len(listInstallations(cfg.BootRoot)); got != 3 {
		t.Fatalf("managed installations: %d", got)
	}
}

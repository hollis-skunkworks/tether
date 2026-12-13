package main

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAgentInstallation(t *testing.T) {
	root := t.TempDir()
	cfg := settings{Catalog: filepath.Join(root, "catalog.json"), BootRoot: filepath.Join(root, "boot"), Adapters: map[string][]string{"local": {"local"}}}
	if err := os.Mkdir(cfg.BootRoot, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.Catalog, []byte(`{"revision":"v1","templates":[{"id":"assistant","instructions":"private guide","skills":["guide"]}],"profiles":[{"id":"local","model":"test"}],"skill_text":{"guide":"private skill"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	h, err := installer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	call := func(method, payload string, status int) {
		t.Helper()
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(method, "/installations", strings.NewReader(payload)))
		if rr.Code != status || strings.Contains(rr.Body.String(), "private") {
			t.Fatalf("status %d: %s", rr.Code, rr.Body.String())
		}
	}
	const good = `{"revision":"v1","workspace":"trial","profile":"local","definition":"assistant","name":"Lab"}`
	call("GET", "", 200)
	call("POST", strings.Replace(good, "trial", "../other", 1), 422)
	call("POST", strings.Replace(good, "v1", "v2", 1), 422)
	call("POST", strings.Replace(good, "local", "claude", 1), 422)
	call("POST", strings.Replace(good, "assistant", "absent", 1), 422)
	call("POST", strings.Replace(good, "}", `,"env":{"HOME":"other"}}`, 1), 400)
	call("POST", good, 201)
	call("POST", good, 409)
	for name, want := range map[string]string{"AGENTS.md": "private guide", ".agents/skills/guide/SKILL.md": "private skill"} {
		b, err := os.ReadFile(filepath.Join(cfg.BootRoot, "trial", name))
		if err != nil || string(b) != want {
			t.Fatalf("%s not installed", name)
		}
	}
}

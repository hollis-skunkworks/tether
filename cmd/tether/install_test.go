package main

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hollis-skunkworks/tether/internal/host"
)

func TestAgentInstallation(t *testing.T) {
	root := t.TempDir()
	cfg := settings{Catalog: filepath.Join(root, "catalog.json"), BootRoot: filepath.Join(root, "boot"), Adapters: map[string][]string{"local": {"local"}, "codex": {"codex"}}}
	if err := os.Mkdir(cfg.BootRoot, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.Catalog, []byte(`{"revision":"v1","templates":[{"id":"assistant","instructions":"private guide","skills":["guide"]}],"profiles":[{"id":"local","model":"test","models":["other"]},{"id":"codex","model":"account default","models":["sol"]}],"skill_text":{"guide":"private skill"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	runtime, err := host.New(host.Config{BootRoot: cfg.BootRoot, Root: root})
	if err != nil {
		t.Fatal(err)
	}
	h, err := installer(cfg, runtime)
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
	get := func() installation {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest("GET", "/installations", nil))
		var result catalog
		if json.Unmarshal(rr.Body.Bytes(), &result) != nil || len(result.Installations) != 1 {
			t.Fatal(rr.Body.String())
		}
		return result.Installations[0]
	}
	initial := get()
	payload := func(action, profile, model, version string) string {
		b, _ := json.Marshal(installRequest{Action: action, Revision: "v1", Workspace: "trial", Profile: profile, Model: model, Version: version, Confirm: true})
		return string(b)
	}
	change := payload("change", "codex", "sol", initial.Version)
	call("POST", strings.Replace(change, "true", "false", 1), 422)
	call("POST", strings.Replace(change, "sol", "invented", 1), 422)
	call("POST", change, 200)
	call("POST", change, 409)
	codex := get()
	if codex.Model != "sol" || codex.Profile != "codex" {
		t.Fatal(codex)
	}
	file := filepath.Join(cfg.BootRoot, "trial", "launch.json")
	content := string(metadata(file))
	if strings.Contains(content, "TETHER_MODEL") || !strings.Contains(content, "read-only") {
		t.Fatal(content)
	}
	call("POST", payload("remove", "", "", codex.Version), 200)
	if !get().Removed || !missing(file) {
		t.Fatal("still installed")
	}
	call("POST", good, 409)
	call("POST", payload("restore", "", "", get().Version), 200)
	if get().Removed || string(metadata(file)) != content {
		t.Fatal("restore lost runtime")
	}
	call("POST", payload("change", "local", "other", get().Version), 200)
	if content := string(metadata(file)); !strings.Contains(content, "TETHER_MODEL") || strings.Contains(content, "permission_mode") {
		t.Fatal(content)
	}
	if err := os.Symlink(filepath.Join(cfg.BootRoot, "trial"), filepath.Join(cfg.BootRoot, "linked")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(strings.Replace(string(metadata(file)), "{", `{"env_files":{"token":"secret"},`, 1)), 0600); err != nil {
		t.Fatal(err)
	}
	if len(listInstallations(cfg.BootRoot)) != 0 {
		t.Fatal("listed custom or linked workspace")
	}
	for name, want := range map[string]string{"AGENTS.md": "private guide", ".agents/skills/guide/SKILL.md": "private skill"} {
		b, err := os.ReadFile(filepath.Join(cfg.BootRoot, "trial", name))
		if err != nil || string(b) != want {
			t.Fatalf("%s not installed", name)
		}
	}
}

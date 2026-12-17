package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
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

const profilesCatalog = `{"revision":"v1","templates":[{"id":"assistant","instructions":"guide","skills":[]}],"profiles":[
 {"id":"local","label":"Local","model":"test"},
 {"id":"codex","label":"Codex · read-only workspace","model":"account default","models":["sol"]},
 {"id":"codex-work","adapter":"codex","mode":"workspace-write","label":"Codex · works in its workspace","model":"account default","models":["sol"]},
 {"id":"claude","mode":"acceptEdits","label":"Claude · works in its workspace","model":"account default","models":["opus","sonnet"]},
 {"id":"agy","label":"Agy · asks before editing","model":"account default","models":["gemini-4-neon"]}],"skill_text":{}}`

func profilesInstaller(t *testing.T, catalogJSON string, adapters map[string][]string) (http.Handler, settings, func(method, payload string, status int)) {
	t.Helper()
	root := t.TempDir()
	cfg := settings{Catalog: filepath.Join(root, "catalog.json"), BootRoot: filepath.Join(root, "boot"), Adapters: adapters}
	if err := os.Mkdir(cfg.BootRoot, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.Catalog, []byte(catalogJSON), 0600); err != nil {
		t.Fatal(err)
	}
	runtime, err := host.New(host.Config{BootRoot: cfg.BootRoot, Root: root})
	if err != nil {
		t.Fatal(err)
	}
	h, err := installer(cfg, runtime)
	if err != nil {
		return nil, cfg, nil
	}
	return h, cfg, func(method, payload string, status int) {
		t.Helper()
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(method, "/installations", strings.NewReader(payload)))
		if rr.Code != status {
			t.Fatalf("%s %s: status %d: %s", method, payload, rr.Code, rr.Body.String())
		}
	}
}

var allAdapters = map[string][]string{"local": {"local"}, "codex": {"codex"}, "claude": {"claude"}, "agy": {"agy"}}

// Each profile installs with the launch.json its adapter, mode and model call for, and a change or
// a remove and restore moves between them without carrying a mode across providers.
func TestInstallProfilesWriteTheirAdapterAndMode(t *testing.T) {
	h, cfg, call := profilesInstaller(t, profilesCatalog, allAdapters)
	if h == nil {
		t.Fatal("catalog refused")
	}
	// The catalog shows the resolved adapter and mode.
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest("GET", "/installations", nil))
	var shown catalog
	if json.Unmarshal(rr.Body.Bytes(), &shown) != nil || len(shown.Profiles) != 5 {
		t.Fatal(rr.Body.String())
	}
	got := map[string][2]string{}
	for _, p := range shown.Profiles {
		got[p.ID] = [2]string{p.Adapter, p.Mode}
	}
	want := map[string][2]string{"local": {"local", ""}, "codex": {"codex", "read-only"}, "codex-work": {"codex", "workspace-write"}, "claude": {"claude", "acceptEdits"}, "agy": {"agy", "default"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("profiles %v, want %v", got, want)
	}
	for _, c := range []struct{ profile, runtime, adapter, mode, model string }{
		{"local", "local", "local", "", "test"},
		{"codex", "codex", "codex", "read-only", ""},
		{"codex-work", "codex-work", "codex", "workspace-write", ""},
		{"claude", "claude", "claude", "acceptEdits", ""},
		{"agy", "agy", "agy", "default", ""},
	} {
		ws := "w-" + c.profile
		call("POST", `{"revision":"v1","workspace":"`+ws+`","profile":"`+c.profile+`","definition":"assistant","name":"A"}`, 201)
		var launch struct {
			Runtime        string
			Model          string
			PermissionMode string `json:"permission_mode"`
			RequireMode    bool   `json:"require_mode"`
			ACP            struct{ Adapter string }
			Env            map[string]string
		}
		if err := json.Unmarshal(metadata(filepath.Join(cfg.BootRoot, ws, "launch.json")), &launch); err != nil {
			t.Fatal(err)
		}
		if launch.Runtime != c.runtime || launch.ACP.Adapter != c.adapter || launch.PermissionMode != c.mode || launch.Model != c.model || launch.RequireMode != (c.adapter != "local") {
			t.Fatalf("%s: %+v", c.profile, launch)
		}
		if (c.adapter == "local") != (launch.Env["TETHER_MODEL"] != "") {
			t.Fatalf("%s: env %v", c.profile, launch.Env)
		}
	}
	rows := listInstallations(cfg.BootRoot)
	if len(rows) != 5 {
		t.Fatalf("listed %d of 5: %+v", len(rows), rows)
	}
	byWS := map[string]installation{}
	for _, r := range rows {
		byWS[r.Workspace] = r
	}
	if byWS["w-codex-work"].Profile != "codex-work" || byWS["w-codex"].Profile != "codex" {
		t.Fatalf("profile ids %+v", byWS)
	}
	// The explicit model of a profile is written, "account default" is not.
	call("POST", `{"revision":"v1","workspace":"pick","profile":"claude","definition":"assistant","name":"A","model":"sonnet"}`, 201)
	if c := string(metadata(filepath.Join(cfg.BootRoot, "pick", "launch.json"))); !strings.Contains(c, `"model": "sonnet"`) {
		t.Fatal(c)
	}
	call("POST", `{"revision":"v1","workspace":"bad","profile":"claude","definition":"assistant","name":"A","model":"gpt"}`, 422)

	// Change moves between profiles of one adapter and across adapters, and drops what the old one set.
	change := func(ws, profile, model string, status int) {
		t.Helper()
		b, _ := json.Marshal(installRequest{Action: "change", Revision: "v1", Workspace: ws, Profile: profile, Model: model, Version: readRow(t, cfg, ws).Version, Confirm: true})
		call("POST", string(b), status)
	}
	change("w-codex", "codex-work", "", 200)
	if c := string(metadata(filepath.Join(cfg.BootRoot, "w-codex", "launch.json"))); !strings.Contains(c, "workspace-write") || strings.Contains(c, "read-only") {
		t.Fatal(c)
	}
	if r := readRow(t, cfg, "w-codex"); r.Profile != "codex-work" {
		t.Fatalf("%+v", r)
	}
	change("w-codex", "codex-work", "", 422) // already on it
	change("w-codex", "claude", "", 200)
	if c := string(metadata(filepath.Join(cfg.BootRoot, "w-codex", "launch.json"))); !strings.Contains(c, "acceptEdits") || strings.Contains(c, "workspace-write") || !strings.Contains(c, `"adapter": "claude"`) {
		t.Fatal(c)
	}
	change("w-codex", "local", "", 200)
	if c := string(metadata(filepath.Join(cfg.BootRoot, "w-codex", "launch.json"))); strings.Contains(c, "permission_mode") || !strings.Contains(c, "TETHER_MODEL") {
		t.Fatal(c)
	}
	// Remove and restore keep the profile.
	before := string(metadata(filepath.Join(cfg.BootRoot, "w-codex-work", "launch.json")))
	for _, action := range []string{"remove", "restore"} {
		b, _ := json.Marshal(installRequest{Action: action, Revision: "v1", Workspace: "w-codex-work", Version: readRowAny(t, cfg, "w-codex-work").Version, Confirm: true})
		call("POST", string(b), 200)
	}
	if string(metadata(filepath.Join(cfg.BootRoot, "w-codex-work", "launch.json"))) != before || readRow(t, cfg, "w-codex-work").Profile != "codex-work" {
		t.Fatal("restore lost the profile")
	}
}

func readRow(t *testing.T, cfg settings, ws string) installation {
	t.Helper()
	for _, r := range listInstallations(cfg.BootRoot) {
		if r.Workspace == ws && !r.Removed {
			return r
		}
	}
	t.Fatalf("%s not listed", ws)
	return installation{}
}

func readRowAny(t *testing.T, cfg settings, ws string) installation {
	t.Helper()
	for _, r := range listInstallations(cfg.BootRoot) {
		if r.Workspace == ws {
			return r
		}
	}
	t.Fatalf("%s not listed", ws)
	return installation{}
}

// An unknown adapter, a mode that skips asking, a mode on the local adapter, a profile whose adapter
// has no command on this host and a bad id all stop the catalog at start; so does a model that is not one.
func TestProfileCatalogRefusals(t *testing.T) {
	one := func(profile string, adapters map[string][]string) bool {
		h, _, _ := profilesInstaller(t, `{"revision":"v1","templates":[],"profiles":[`+profile+`],"skill_text":{}}`, adapters)
		return h != nil
	}
	if !one(`{"id":"claude","mode":"acceptEdits","model":"account default"}`, allAdapters) {
		t.Fatal("a good claude profile was refused")
	}
	for name, p := range map[string]string{
		"unknown adapter":          `{"id":"x","adapter":"gemini","model":"m"}`,
		"unknown id as adapter":    `{"id":"gemini","model":"m"}`,
		"claude auto":              `{"id":"claude","mode":"auto","model":"opus"}`,
		"claude bypass":            `{"id":"claude","mode":"bypassPermissions","model":"opus"}`,
		"codex full access":        `{"id":"codex-full","adapter":"codex","mode":"agent-full-access","model":"account default"}`,
		"codex auto review":        `{"id":"codex-auto","adapter":"codex","mode":"agent","model":"account default"}`,
		"agy yolo":                 `{"id":"agy","mode":"bypass","model":"m"}`,
		"a mode on local":          `{"id":"local","mode":"read-only","model":"m"}`,
		"mode of another adapter":  `{"id":"claude","mode":"read-only","model":"opus"}`,
		"id with a path":           `{"id":"../x","adapter":"codex","model":"m"}`,
		"upper case id":            `{"id":"Codex","adapter":"codex","model":"m"}`,
		"no model":                 `{"id":"claude","mode":"acceptEdits"}`,
		"bad model":                `{"id":"claude","mode":"acceptEdits","model":"a b"}`,
		"account default on local": `{"id":"local","model":"account default"}`,
	} {
		if one(p, allAdapters) {
			t.Fatalf("%s accepted", name)
		}
	}
	// The adapter must be configured on this host.
	if one(`{"id":"claude","mode":"acceptEdits","model":"opus"}`, map[string][]string{"local": {"local"}}) {
		t.Fatal("a profile for an adapter with no command was accepted")
	}
	if one(`{"id":"codex-work","adapter":"codex","mode":"workspace-write","model":"x"}`, map[string][]string{"codex-work": {"codex"}}) {
		t.Fatal("the adapter command is keyed by adapter, not by profile id")
	}
	// Two profiles may not share an id.
	if one(`{"id":"claude","mode":"acceptEdits","model":"a"},{"id":"claude","mode":"default","model":"a"}`, allAdapters) {
		t.Fatal("duplicate profile id accepted")
	}
}

// What a catalog from before profiles had is still what it was: local and codex, installs written
// without an adapter or mode in their lock, listed and changeable.
func TestPreviousInstallationsStillRead(t *testing.T) {
	_, cfg, call := profilesInstaller(t, `{"revision":"v1","templates":[{"id":"assistant","instructions":"guide","skills":[]}],"profiles":[{"id":"local","model":"test"},{"id":"codex","model":"account default","models":["sol"]}],"skill_text":{}}`, allAdapters)
	dir := filepath.Join(cfg.BootRoot, "old")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	legacy := `{"schema":"seat-launch/0","name":"Old","summary":"","seat":"old","version":"v1","shape":"continuity","strict_mcp":true,"require_resume":true,"lock":"seat.lock","runtime":"codex","acp":{"adapter":"codex","protocol":1},"permission_mode":"read-only","require_mode":true}`
	if err := os.WriteFile(filepath.Join(dir, "launch.json"), []byte(legacy), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "seat.lock"), []byte(`{"definition":"assistant","revision":"v1","profile":"codex","skills":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	row := readRow(t, cfg, "old")
	if row.Profile != "codex" || row.Model != "account default" {
		t.Fatalf("%+v", row)
	}
	b, _ := json.Marshal(installRequest{Action: "change", Revision: "v1", Workspace: "old", Profile: "local", Version: row.Version, Confirm: true})
	call("POST", string(b), 200)
	if r := readRow(t, cfg, "old"); r.Profile != "local" {
		t.Fatalf("%+v", r)
	}
}

// A launch.json edited by hand to skip asking is no longer an installation Tether manages.
func TestEditedModeIsNotManaged(t *testing.T) {
	_, cfg, call := profilesInstaller(t, profilesCatalog, allAdapters)
	call("POST", `{"revision":"v1","workspace":"c","profile":"claude","definition":"assistant","name":"A"}`, 201)
	file := filepath.Join(cfg.BootRoot, "c", "launch.json")
	good := string(metadata(file))
	for _, edit := range [][2]string{{"acceptEdits", "bypassPermissions"}, {"acceptEdits", "auto"}, {`"adapter": "claude"`, `"adapter": "gemini"`}, {`"runtime": "claude"`, `"runtime": "Claude"`}} {
		if !strings.Contains(good, edit[0]) {
			t.Fatalf("fixture lacks %s", edit[0])
		}
		if err := os.WriteFile(file, []byte(strings.Replace(good, edit[0], edit[1], 1)), 0600); err != nil {
			t.Fatal(err)
		}
		if len(listInstallations(cfg.BootRoot)) != 0 {
			t.Fatalf("%v still managed", edit)
		}
	}
	if err := os.WriteFile(file, []byte(good), 0600); err != nil {
		t.Fatal(err)
	}
	if len(listInstallations(cfg.BootRoot)) != 1 {
		t.Fatal("the untouched installation is not listed")
	}
}

package host

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

const agyLoginName = "antigravity-oauth-token-unified"

func prepareLoginTestSession(t *testing.T, adapter, dir string) (*Host, Record) {
	t.Helper()
	e := newEngineEnv(t, func(cfg *Config) {
		cfg.Adapters["agy"] = []string{"agy", "acp"}
		cfg.AgyLoginDir = dir
	})
	code, rc := e.do("POST", "/sessions", `{"start":false,"runtime":{"adapter":"`+adapter+`"}}`)
	if code != 200 {
		t.Fatalf("prepare %s: HTTP %d", adapter, code)
	}
	return e.h, e.h.session(rc["id"].(string)).record()
}

func TestAgyPrivateLogin(t *testing.T) {
	dir := t.TempDir()
	names := []string{agyLoginName, agyLoginName + "-session"}
	for _, name := range []string{names[0], names[1], "antigravity-oauth-token", "settings.json"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	const flag = "AGY_CLI_FORCE_FILE_TOKEN_STORAGE="
	for _, tc := range []struct {
		adapter, login string
		enabled        bool
	}{{"agy", dir, true}, {"agy", "", false}, {"claude", dir, false}} {
		h, rec := prepareLoginTestSession(t, tc.adapter, tc.login)
		env := h.isolatedEnv(rec, tc.adapter, []string{flag + "0"})
		if slices.Contains(env, flag+"1") != tc.enabled || slices.Contains(env, flag+"0") == tc.enabled {
			t.Fatalf("wrong storage mode for %+v", tc)
		}
		cli := filepath.Join(rec.Workspace.Home, ".gemini", "antigravity-cli")
		if !tc.enabled {
			if _, err := os.Lstat(cli); !os.IsNotExist(err) {
				t.Fatal("unexpected login directory")
			}
			continue
		}
		entries, err := os.ReadDir(cli)
		if err != nil || len(entries) != 2 {
			t.Fatalf("expected only two links, got %v (%v)", entries, err)
		}
		for _, name := range names {
			if got, err := os.Readlink(filepath.Join(cli, name)); err != nil || got != filepath.Join(dir, name) {
				t.Fatalf("wrong link for %s: %v", name, err)
			}
		}
	}
}

func TestAgySingleLogin(t *testing.T) {
	const single = "antigravity-oauth-token"
	dir := t.TempDir()
	for _, name := range []string{single, agyLoginName} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
		_, rec := prepareLoginTestSession(t, "agy", dir)
		cli := filepath.Join(rec.Workspace.Home, ".gemini", "antigravity-cli")
		if entries, err := os.ReadDir(cli); err != nil || len(entries) != 1 {
			t.Fatalf("expected one link, got %v (%v)", entries, err)
		}
		if got, err := os.Readlink(filepath.Join(cli, single)); err != nil || got != filepath.Join(dir, single) {
			t.Fatalf("wrong single login link: %v", err)
		}
	}
}

func TestAgyMissingMarkerFailsPreparation(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, agyLoginName), nil, 0600); err != nil {
		t.Fatal(err)
	}
	e := newEngineEnv(t, func(cfg *Config) {
		cfg.Adapters["agy"] = []string{"agy", "acp"}
		cfg.AgyLoginDir = dir
	})
	code, _ := e.do("POST", "/sessions", `{"start":false,"runtime":{"adapter":"agy"}}`)
	if code != 422 {
		t.Fatalf("expected workspace failure for incomplete Agy login, got HTTP %d", code)
	}
}

// Opt in only on a signed-in host. No model turn, login or provider output.
func TestAgyPrivateUsage(t *testing.T) {
	dir := os.Getenv("TETHER_TEST_AGY_LOGIN_DIR")
	if dir == "" {
		t.Skip("set TETHER_TEST_AGY_LOGIN_DIR for an authenticated usage probe")
	}
	h, rec := prepareLoginTestSession(t, "agy", dir)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "agy", "usage")
	cmd.Dir = rec.Workspace.Work
	cmd.Env = h.isolatedEnv(rec, "agy", baseEnv(os.Environ()))
	if err := cmd.Run(); err != nil {
		t.Fatalf("private agy usage: %v", err)
	}
}

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	libauth "github.com/hollis-labs/libs/security/auth"
	"github.com/hollis-labs/substrate/module"
	"github.com/hollis-labs/substrate/modules/auth"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

type refuseAll struct{}

func (refuseAll) Verify(context.Context, string) (libauth.Principal, error) {
	return libauth.Principal{}, errors.New("synthetic test verifier")
}

// settingsApp is an app with tether settings, optional grants and bindings, and a guard in mode ("" none).
func settingsApp(t *testing.T, mode string, grants, bindings bool) *module.App {
	t.Helper()
	tc := map[string]any{"boot_root": "/b", "root": "/r", "owner": "o"}
	if grants {
		tc["launch_grants"] = []any{map[string]any{"grantee": "agent:tachyon/launch", "owner": "agent:tachyon/session", "access": "control"}}
	}
	cfg := map[string]any{"tether": tc}
	if bindings {
		cfg["lifecycle_bindings"] = bindingBlock(true, map[string][]string{"ops-actor": {opsWho}})
	}
	app := &module.App{Config: cfg, Values: map[string]any{}}
	if mode != "" {
		g, err := libauth.New(libauth.Config{Mode: libauth.Mode(mode), Verifier: refuseAll{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
		if err != nil {
			t.Fatal(err)
		}
		app.Set(auth.GuardKey, g)
	}
	return app
}

// Launch grants and lifecycle bindings name verified principals, so they need a guard in enforce mode. In
// off mode every request carries the synthetic operator, in permissive mode an unverified request carries
// none; either way no grant or binding could tell who it applies to (CW-20261227-0030 F4).
func TestIsolationSettingsRequireEnforceMode(t *testing.T) {
	const want = "launch_grants/lifecycle_bindings require auth enforce mode"
	for _, mode := range []string{"off", "permissive", ""} {
		for _, c := range []struct {
			name             string
			grants, bindings bool
		}{{"grants", true, false}, {"bindings", false, true}, {"both", true, true}} {
			_, err := readSettings(settingsApp(t, mode, c.grants, c.bindings))
			if err == nil || err.Error() != want {
				t.Errorf("mode %q + %s: err %v, want %q", mode, c.name, err, want)
			}
		}
		// Neither setting: starts in any mode.
		if _, err := readSettings(settingsApp(t, mode, false, false)); err != nil {
			t.Errorf("mode %q without grants or bindings refused: %v", mode, err)
		}
	}
	for _, c := range []struct {
		name             string
		grants, bindings bool
	}{{"grants", true, false}, {"bindings", false, true}, {"both", true, true}, {"neither", false, false}} {
		if _, err := readSettings(settingsApp(t, "enforce", c.grants, c.bindings)); err != nil {
			t.Errorf("enforce + %s refused: %v", c.name, err)
		}
	}
	// An empty grant list is "no grants".
	app := settingsApp(t, "off", false, false)
	app.Config["tether"].(map[string]any)["launch_grants"] = []any{}
	if _, err := readSettings(app); err != nil {
		t.Errorf("off with an empty launch_grants refused: %v", err)
	}
}

// Bindings never name a principal that is not a verified one: the auth-off operator is refused by the
// principal syntax (parentheses), and both it and "anonymous" by the shared provenance rule.
func TestBindingsRefuseUnverifiablePrincipals(t *testing.T) {
	if principalRE.MatchString(libauth.OffModePrincipalID) {
		t.Fatalf("principalRE accepts %q", libauth.OffModePrincipalID)
	}
	for _, p := range []string{"anonymous", libauth.OffModePrincipalID, ""} {
		_, _, err := loadBindings(&module.App{Config: map[string]any{"lifecycle_bindings": bindingBlock(false, map[string][]string{"ops-actor": {p}})}})
		if err == nil || !strings.Contains(err.Error(), "invalid principal") && !strings.Contains(err.Error(), "at least one principal") {
			t.Errorf("binding to %q: err %v", p, err)
		}
	}
	// Matched with the same rule: a stored unverifiable principal selects nothing even if it were listed.
	sel, err := hookSelector(&module.App{Config: map[string]any{"lifecycle_bindings": bindingBlock(false, map[string][]string{"ops-actor": {opsWho}})}}, "ops-actor", true)
	if err != nil {
		t.Fatal(err)
	}
	if !sel(subjectOf(opsWho)) || sel(subjectOf("anonymous")) || sel(subjectOf(libauth.OffModePrincipalID)) || sel(subjectOf("")) {
		t.Fatal("selector matched an unverifiable principal or missed the bound one")
	}
}

func subjectOf(p string) lifecycle.Subject { return lifecycle.Subject{Session: "s", Principal: p} }

// An empty lifecycle_bindings block binds no hook. Next to a configured bindable hook it would quietly turn
// that hook off for every session, Ops sessions included, so the start is refused. With no bindable hook
// configured it changes nothing and starts.
func TestEmptyBindingsBlockWithConfiguredHookRefused(t *testing.T) {
	t.Setenv("SUBSTRATE_CONFIG", "")
	dir := t.TempDir()
	fakeWarden(t, dir)
	actor := actorConfig(dir)
	closeCfg := map[string]any{"url": "http://127.0.0.1:1/mcp", "token_file": "/nonexistent"}
	for _, empty := range []map[string]any{{}, {"hooks": map[string]any{}}} {
		for name, cfg := range map[string]map[string]any{
			"ops_actor": {"ops_actor": actor, "lifecycle_bindings": empty},
			"ops_close": {"ops_close": closeCfg, "lifecycle_bindings": empty},
		} {
			_, err := startBus(t, cfg)
			if err == nil || !strings.Contains(err.Error(), "lifecycle_bindings is empty and") || !strings.Contains(err.Error(), "is configured but has no binding") {
				t.Errorf("%v + %s: err %v", empty, name, err)
			}
		}
		if _, err := startBus(t, map[string]any{"lifecycle_bindings": empty}); err != nil {
			t.Errorf("%v with no bindable hook refused: %v", empty, err)
		}
	}
	// A block that binds some hook keeps the existing rule: an unlisted, configured hook selects nothing.
	if _, err := startBus(t, map[string]any{"ops_actor": actor, "lifecycle_bindings": bindingBlock(false, map[string][]string{"ops-close": {opsWho}})}); err != nil {
		t.Errorf("non-empty block with an unlisted hook refused: %v", err)
	}
}

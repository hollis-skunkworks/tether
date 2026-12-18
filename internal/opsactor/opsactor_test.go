package opsactor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// A fake warden CLI: `actor hold` writes the token and status files and waits; every call is logged.
func fakeWarden(t *testing.T, dir string) string {
	t.Helper()
	script := filepath.Join(dir, "warden")
	body := `#!/bin/sh
echo "$*" >> ` + filepath.Join(dir, "calls") + `
case "$1" in
request)
  [ -n "$WARDEN_FAKE_REFUSE" ] && { echo "refused"; exit 1; }
  echo "req_fake granted"; exit 0;;
esac
case "$2" in
hold)
  while [ $# -gt 0 ]; do case "$1" in --token-out) T="$2";; --status-file) S="$2";; --state-dir) D="$2";; esac; shift; done
  [ -f "$D/session.parent" ] || echo "parent" > "$D/session.parent"
  echo "tok-1" > "$T"; echo '{"first_jti":"jti-first"}' > "$S"
  trap 'exit 0' TERM; while :; do sleep 0.1; done;;
esac
`
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func newHolder(t *testing.T, on *bool) (*Holder, Config, string) {
	t.Helper()
	dir := t.TempDir()
	c := Config{WardenCmd: fakeWarden(t, dir), WardenURL: "https://warden.test", AgentCredential: "/x/agent.parent",
		AgentSub: "agent:tether/test", StateRoot: filepath.Join(dir, "root"), OpsURL: "https://ops.test/mcp"}
	return &Holder{Source: func() (Config, bool) { return c, *on }}, c, dir
}

func calls(dir string) string {
	b, _ := os.ReadFile(filepath.Join(dir, "calls"))
	return string(b)
}

func TestPreStartIssuesEnvAndTokenJTI(t *testing.T) {
	on := false
	h, c, dir := newHolder(t, &on)
	// Stop the fake holder when the test ends: it loops until TERM, and leaked copies of it were
	// found running on a shared host days later.
	t.Cleanup(func() { h.stop(c, "s1") })
	facts := map[string]string{}
	p := lifecycle.PreStart{Session: "s1", Seat: "worker", Facts: func(k, v string) { facts[k] = v }}
	if env, err := h.PreStart(context.Background(), p); err != nil || env != nil {
		t.Fatalf("off: %v %v", env, err)
	}
	on = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	env, err := h.PreStart(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if env["OPS_TOKEN_FILE"] != c.tokenFile("s1") || env["OPS_URL"] != "https://ops.test/mcp" || len(env) != 3 {
		t.Fatalf("env = %v", env)
	}
	if facts["token_jti"] != "jti-first" {
		t.Fatalf("facts = %v", facts)
	}
	if fi, _ := os.Stat(filepath.Join(c.dir("s1"), "state")); fi.Mode().Perm() != 0o700 {
		t.Fatalf("state dir mode %v", fi.Mode())
	}
	// A second pre-start (a resume) does not start a second holder.
	if _, err := h.PreStart(ctx, p); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(calls(dir), "actor hold"); n != 1 {
		t.Fatalf("holders started = %d\n%s", n, calls(dir))
	}
	for _, w := range []string{"--sub session:tether/worker/s1", "--parent agent:tether/test", "--credential /x/agent.parent"} {
		if !strings.Contains(calls(dir), w) {
			t.Fatalf("missing %q in %s", w, calls(dir))
		}
	}
}

func TestPreStartTimeoutIsNotFatalAndStartFailureReturnsError(t *testing.T) {
	on := true
	h, c, _ := newHolder(t, &on)
	c.WardenCmd = "/nonexistent/warden"
	h.Source = func() (Config, bool) { return c, true }
	if _, err := h.PreStart(context.Background(), lifecycle.PreStart{Session: "s2", Seat: "worker"}); err == nil {
		t.Fatal("a holder that cannot start must report it (the bus logs it and the launch proceeds)")
	}
}

func TestLifecycleEvents(t *testing.T) {
	on := true
	h, c, dir := newHolder(t, &on)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ev := func(k lifecycle.Kind) lifecycle.Event { return lifecycle.Event{Kind: k, Session: "s3", Seat: "worker"} }
	if _, err := h.PreStart(ctx, lifecycle.PreStart{Session: "s3", Seat: "worker"}); err != nil {
		t.Fatal(err)
	}
	// Detached: the host is going down; stop the holder, never revoke.
	if err := h.Handle(ctx, ev(lifecycle.Detached)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(c.tokenFile("s3")); !os.IsNotExist(err) {
		t.Fatal("token file survived the stop")
	}
	waitFor(t, func() bool { h.mu.Lock(); defer h.mu.Unlock(); return len(h.running) == 0 })
	if strings.Contains(calls(dir), "actor revoke") {
		t.Fatalf("detach revoked: %s", calls(dir))
	}
	// Reattached: the holder restarts from disk; still no revoke.
	if err := h.Handle(ctx, ev(lifecycle.Reattached)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, err := os.Stat(c.tokenFile("s3")); return err == nil })
	if strings.Count(calls(dir), "actor hold") != 2 || strings.Contains(calls(dir), "actor revoke") {
		t.Fatalf("calls: %s", calls(dir))
	}
	// Exited: stop, no revoke (the session may resume).
	if err := h.Handle(ctx, ev(lifecycle.Exited)); err != nil || strings.Contains(calls(dir), "actor revoke") {
		t.Fatalf("exit: %v %s", err, calls(dir))
	}
	// Closed: revoke the family, from the session's own state.
	if err := h.Handle(ctx, ev(lifecycle.Closed)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(calls(dir), "actor revoke --url https://warden.test --sub session:tether/worker/s3 --state-dir "+filepath.Join(c.dir("s3"), "state")) {
		t.Fatalf("no revoke call: %s", calls(dir))
	}
	// Off: events are ignored.
	on = false
	if err := h.Handle(ctx, ev(lifecycle.Closed)); err != nil {
		t.Fatal(err)
	}
}

func TestClosedWithoutAnIssuedTokenIsANoop(t *testing.T) {
	on := true
	h, _, dir := newHolder(t, &on)
	if err := h.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Closed, Session: "never", Seat: "worker"}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(calls(dir), "revoke") {
		t.Fatal("revoked a session that never had a token")
	}
}

func waitFor(t *testing.T, fn func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if fn() {
			return
		}
	}
	t.Fatal("condition did not become true")
}

// The gateway audience: the session requests its own grant once with its parent, a second holder on the
// same state dir keeps the token, MCP_GATEWAY_TOKEN_FILE is exported, and stop ends both holders.
func TestGatewayGrantAndSecondHolder(t *testing.T) {
	on := true
	h, c, dir := newHolder(t, &on)
	c.Gateway = &Gateway{Scopes: "mcp-gateway.use,mcp-gateway.ops.read"}
	h.Source = func() (Config, bool) { return c, on }
	t.Cleanup(func() { h.stop(c, "s1") })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p := lifecycle.PreStart{Session: "s1", Seat: "worker", Facts: func(string, string) {}}
	env, err := h.PreStart(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if env["MCP_GATEWAY_TOKEN_FILE"] != c.gatewayTokenFile("s1") {
		t.Fatalf("env = %v", env)
	}
	parent := filepath.Join(c.dir("s1"), "state", "session.parent")
	want := "request --url https://warden.test --credential " + parent + " --audience mcp-gateway --scope mcp-gateway.use,mcp-gateway.ops.read --ttl 24h"
	if !strings.Contains(calls(dir), want) {
		t.Fatalf("no self grant request %q in\n%s", want, calls(dir))
	}
	waitFile(t, c.gatewayTokenFile("s1"))
	if !strings.Contains(calls(dir), "--audience mcp-gateway --scope mcp-gateway.use,mcp-gateway.ops.read --purpose") {
		t.Fatalf("no gateway holder in\n%s", calls(dir))
	}
	// A resume neither requests again nor starts more holders.
	if _, err := h.PreStart(ctx, p); err != nil {
		t.Fatal(err)
	}
	if n, m := strings.Count(calls(dir), "request "), strings.Count(calls(dir), "actor hold"); n != 1 || m != 2 {
		t.Fatalf("requests %d, holders %d\n%s", n, m, calls(dir))
	}
	h.stop(c, "s1")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		n := len(h.running)
		h.mu.Unlock()
		if n == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(h.running) != 0 {
		t.Fatalf("holders still running: %v", h.running)
	}
	for _, f := range []string{c.tokenFile("s1"), c.gatewayTokenFile("s1")} {
		if _, err := os.Stat(f); err == nil {
			t.Fatalf("%s left after stop", f)
		}
	}
}

// A refused grant never fails the start: the path is exported (the MCP bridge then names the missing
// file) and no gateway holder runs.
func TestGatewayGrantRefusedIsNotFatal(t *testing.T) {
	t.Setenv("WARDEN_FAKE_REFUSE", "1")
	on := true
	h, c, dir := newHolder(t, &on)
	c.Gateway = &Gateway{Scopes: "mcp-gateway.use"}
	h.Source = func() (Config, bool) { return c, on }
	t.Cleanup(func() { h.stop(c, "s2") })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	env, err := h.PreStart(ctx, lifecycle.PreStart{Session: "s2", Seat: "worker", Facts: func(string, string) {}})
	if err != nil || env["MCP_GATEWAY_TOKEN_FILE"] == "" {
		t.Fatalf("env %v err %v", env, err)
	}
	if n := strings.Count(calls(dir), "actor hold"); n != 1 {
		t.Fatalf("holders %d, want only the ops holder\n%s", n, calls(dir))
	}
	if (Config{WardenCmd: "w", WardenURL: "u", AgentCredential: "a", AgentSub: "s", StateRoot: "r", Gateway: &Gateway{}}).Valid() == nil {
		t.Fatal("a gateway without scopes must be invalid")
	}
}

func waitFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if fi, err := os.Stat(path); err == nil && fi.Size() > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s never appeared", path)
}

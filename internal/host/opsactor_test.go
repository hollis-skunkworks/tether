package host

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A fake warden CLI: `actor hold` writes the token and status files and waits; `actor revoke` is logged.
func fakeWarden(t *testing.T, dir string) string {
	t.Helper()
	script := filepath.Join(dir, "warden")
	body := `#!/bin/sh
echo "$*" >> ` + filepath.Join(dir, "calls") + `
case "$2" in
hold)
  while [ $# -gt 0 ]; do case "$1" in --token-out) T="$2";; --status-file) S="$2";; esac; shift; done
  echo "tok-1" > "$T"; echo '{"first_jti":"jti-first"}' > "$S"
  trap 'exit 0' TERM; while :; do sleep 0.1; done;;
esac
`
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func writeOpsConfig(t *testing.T, h *Host, warden string) {
	t.Helper()
	b, _ := json.Marshal(OpsActorConfig{WardenCmd: warden, WardenURL: "https://warden.test", AgentCredential: "/x/agent.parent",
		AgentSub: "agent:tether/test", OpsURL: "https://ops.test/mcp"})
	if err := os.WriteFile(filepath.Join(h.cfg.Root, "ops-actor.json"), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestOpsActorHolderLifecycle(t *testing.T) {
	h := testHost(t)
	dir := t.TempDir()
	if env := h.startOpsActor("designer", "s1", 0); env != nil {
		t.Fatalf("feature off: env = %v", env)
	}
	writeOpsConfig(t, h, fakeWarden(t, dir))
	env := h.startOpsActor("designer", "s1", 5*time.Second)
	want := h.ActorTokenFile("s1")
	if len(env) != 3 || env[0] != "OPS_TOKEN_FILE="+want || env[2] != "OPS_URL=https://ops.test/mcp" {
		t.Fatalf("env = %v", env)
	}
	if b, err := os.ReadFile(want); err != nil || strings.TrimSpace(string(b)) != "tok-1" {
		t.Fatalf("token file: %q %v", b, err)
	}
	if fi, _ := os.Stat(filepath.Join(h.actorDir("s1"), "state")); fi.Mode().Perm() != 0o700 {
		t.Fatalf("state dir mode %v", fi.Mode())
	}
	// A second start does not spawn a second holder.
	h.startOpsActor("designer", "s1", 0)
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	if n := strings.Count(string(calls), "actor hold"); n != 1 {
		t.Fatalf("holders started = %d\n%s", n, calls)
	}
	for _, w := range []string{"--sub session:tether/designer/s1", "--parent agent:tether/test", "--credential /x/agent.parent"} {
		if !strings.Contains(string(calls), w) {
			t.Fatalf("missing %q in %s", w, calls)
		}
	}
	h.stopOpsActor("s1")
	if _, err := os.Stat(want); !os.IsNotExist(err) {
		t.Fatal("token file survived the stop")
	}
	eventually(t, func() bool {
		h.ops.mu.Lock()
		defer h.ops.mu.Unlock()
		return len(h.ops.running) == 0
	})
	h.revokeOpsActor("designer", "s1")
	calls, _ = os.ReadFile(filepath.Join(dir, "calls"))
	if !strings.Contains(string(calls), "actor revoke --url https://warden.test --sub session:tether/designer/s1") {
		t.Fatalf("no revoke call: %s", calls)
	}
}

func TestOpsActorStartFailureIsNonFatal(t *testing.T) {
	h := testHost(t)
	writeOpsConfig(t, h, "/nonexistent/warden")
	if env := h.startOpsActor("designer", "s2", 0); env != nil {
		t.Fatalf("env = %v", env)
	}
}

// Open assigns the session id, starts the holder before the agent, and answers with token_jti; an archive
// revokes; a launch without ops-actor.json carries no token_jti.
func TestOpenSessionCarriesTokenJTIAndArchiveRevokes(t *testing.T) {
	h := testHost(t)
	reliabilityService(t, h, false)
	dir := t.TempDir()
	st, err := h.OpenSession(context.Background(), "skills")
	if err != nil || st.TokenJTI != "" {
		t.Fatalf("feature off: %v %+v", err, st)
	}
	writeOpsConfig(t, h, fakeWarden(t, dir))
	st, err = h.OpenSession(context.Background(), "skills")
	if err != nil {
		t.Fatal(err)
	}
	if st.TokenJTI != "jti-first" {
		t.Fatalf("token_jti = %q", st.TokenJTI)
	}
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	// Exactly one holder for this session, though both OpenSession and the agent start asked for one.
	if n := strings.Count(string(calls), "actor hold --url https://warden.test --credential /x/agent.parent --sub session:tether/skills/"+st.ID+" "); n != 1 {
		t.Fatalf("holder calls: %s", calls)
	}
	if err := h.Archive(st.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(dir, "calls"))
		return strings.Contains(string(b), "actor revoke --url https://warden.test --sub session:tether/skills/"+st.ID)
	})
}

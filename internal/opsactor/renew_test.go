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

func requests(dir, audience string) int {
	n := 0
	for _, l := range strings.Split(calls(dir), "\n") {
		if strings.HasPrefix(l, "request ") && strings.Contains(l, "--audience "+audience+" ") {
			n++
		}
	}
	return n
}

func waitN(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", what)
}

// CW-20261218-0053 #32556: a session reattached after its grant ended (an existing parent, no grant
// marker) renews its ops grant at once with its own self-request, at the holder's default audience and
// scopes; a fresh enrollment does not request (its grant is new).
func TestReattachedSessionRenewsItsOpsGrantAtOnce(t *testing.T) {
	on := true
	h, c, dir := newHolder(t, &on)
	h.RenewCheck = time.Hour
	t.Cleanup(func() { h.stop(c, "old"); h.stop(c, "new") })
	// An old session: enrolled long ago (parent present), never renewed.
	_ = os.MkdirAll(filepath.Join(c.dir("old"), "state"), 0o700)
	_ = os.WriteFile(filepath.Join(c.dir("old"), "state", "session.parent"), []byte("p"), 0o600)
	if err := h.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Reattached, Session: "old", Seat: "orchestrator"}); err != nil {
		t.Fatal(err)
	}
	waitN(t, "ops renewal for the reattached session", func() bool { return requests(dir, "ops") == 1 })
	want := "request --url https://warden.test --credential " + filepath.Join(c.dir("old"), "state", "session.parent") + " --audience ops --scope ops.read,ops.write --ttl 24h"
	if !strings.Contains(calls(dir), want) {
		t.Fatalf("renewal call %q missing\n%s", want, calls(dir))
	}
	if _, err := os.Stat(c.grantMarker("ops", "old")); err != nil {
		t.Fatalf("no ops marker after renewal: %v", err)
	}
	// A fresh session: enrolled by this start, no request.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.PreStart(ctx, lifecycle.PreStart{Session: "new", Seat: "worker", Facts: func(string, string) {}}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if n := requests(dir, "ops"); n != 1 {
		t.Fatalf("a fresh enrollment requested a grant (%d ops requests)", n)
	}
}

// Grants are renewed on schedule while the holder runs, ops and every granted extra; stop ends it.
func TestGrantsRenewOnScheduleUntilStop(t *testing.T) {
	on := true
	h, c, dir := newHolder(t, &on)
	c.Gateway = &Gateway{Scopes: "mcp-gateway.use"}
	c.Messaging = &Gateway{Scopes: "messaging.agent,messaging.read", URL: "https://m.test"}
	c.GrantRenew = "150ms"
	h.Source = func() (Config, bool) { return c, on }
	h.RenewCheck = 50 * time.Millisecond
	t.Cleanup(func() { h.stop(c, "s1") })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.PreStart(ctx, lifecycle.PreStart{Session: "s1", Seat: "ops-lead", Facts: func(string, string) {}}); err != nil {
		t.Fatal(err)
	}
	waitN(t, "every grant renewed at least once after the first grant", func() bool {
		return requests(dir, "ops") >= 1 && requests(dir, "mcp-gateway") >= 2 && requests(dir, "messaging") >= 2
	})
	h.stop(c, "s1")
	time.Sleep(100 * time.Millisecond)
	before := strings.Count(calls(dir), "request ")
	time.Sleep(400 * time.Millisecond)
	if after := strings.Count(calls(dir), "request "); after != before {
		t.Fatalf("renewal continued after stop: %d -> %d", before, after)
	}
}

// A refused renewal is logged and retried at the next check; the marker is not advanced.
func TestRefusedRenewalIsRetried(t *testing.T) {
	on := true
	h, c, dir := newHolder(t, &on)
	h.RenewCheck = 50 * time.Millisecond
	t.Cleanup(func() { h.stop(c, "old") })
	_ = os.MkdirAll(filepath.Join(c.dir("old"), "state"), 0o700)
	_ = os.WriteFile(filepath.Join(c.dir("old"), "state", "session.parent"), []byte("p"), 0o600)
	t.Setenv("WARDEN_FAKE_REFUSE", "1")
	if err := h.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Reattached, Session: "old", Seat: "orchestrator"}); err != nil {
		t.Fatal(err)
	}
	waitN(t, "two refused attempts", func() bool { return requests(dir, "ops") >= 2 })
	if _, err := os.Stat(c.grantMarker("ops", "old")); err == nil {
		t.Fatal("marker written for a refused renewal")
	}
}

func TestGrantRenewValidation(t *testing.T) {
	base := Config{WardenCmd: "w", WardenURL: "u", AgentCredential: "a", AgentSub: "s", StateRoot: "r"}
	for _, v := range []string{"soon", "-1h", "0s"} {
		c := base
		c.GrantRenew = v
		if c.Valid() == nil {
			t.Fatalf("grant_renew %q accepted", v)
		}
	}
	c := base
	c.GrantRenew = "6h"
	if err := c.Valid(); err != nil || c.grantRenew() != 6*time.Hour {
		t.Fatalf("6h: %v %v", err, c.grantRenew())
	}
	if (Config{}).grantRenew() != 12*time.Hour {
		t.Fatal("default renew period")
	}
}

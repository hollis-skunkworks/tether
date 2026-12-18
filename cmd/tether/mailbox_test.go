package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/mailbox"
	"github.com/hollis-skunkworks/tether/internal/opsactor"
)

type modSource struct {
	mu      sync.Mutex
	addr    string // "" until the endpoint is bound
	token   string
	streams int
}

func (s *modSource) Whoami(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.addr == "" {
		return "", errors.New("messaging GET /v1/whoami: 403 no endpoint for principal")
	}
	return s.addr, nil
}
func (s *modSource) Get(context.Context, string) (mailbox.Message, error) {
	return mailbox.Message{}, mailbox.ErrNotFound
}
func (s *modSource) Unread(context.Context) ([]mailbox.Message, error) { return nil, nil }
func (s *modSource) Alerts(ctx context.Context, _ string, _ func(mailbox.Alert) error) error {
	s.mu.Lock()
	s.streams++
	s.mu.Unlock()
	<-ctx.Done()
	return ctx.Err()
}

type modTarget struct{}

func (modTarget) State(string) mailbox.TargetState                   { return mailbox.Idle }
func (modTarget) Wake(context.Context, string, string, string) error { return nil }

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", what)
}

func TestMailboxModuleLifecycleAndReadiness(t *testing.T) {
	cfg := opsactor.Config{StateRoot: t.TempDir(), Messaging: &opsactor.Gateway{Scopes: "messaging.agent,messaging.read", URL: "https://messaging.test"}}
	on := true
	m := newMailboxModule(context.Background(), nil, mailboxSettings{StateDir: t.TempDir()}, func() (opsactor.Config, bool) { return cfg, on })
	src := &modSource{}
	var gotTokenFile string
	m.source = func(url, tokenFile string) mailbox.Source { gotTokenFile = tokenFile; return src }
	m.target = modTarget{}
	m.retry = 20 * time.Millisecond
	tools := []string{"gateway"}
	m.tools = func() []string { return tools }

	if r := m.Readiness("s1"); *r["wake"].OK || !strings.HasPrefix(r["wake"].Reason, "no_pump") {
		t.Fatalf("before start: %+v", r["wake"])
	}
	_ = m.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Started, Session: "s1", Seat: "ops-lead"})
	if gotTokenFile != cfg.MessagingTokenFile("s1") {
		t.Fatalf("token file %q", gotTokenFile)
	}
	// Endpoint not bound yet: reported, and retried until it is.
	waitFor(t, "endpoint_unbound", func() bool {
		r := m.Readiness("s1")["inbox"]
		return !*r.OK && strings.Contains(r.Reason, "endpoint_unbound") && strings.Contains(r.Reason, "403")
	})
	src.mu.Lock()
	src.addr = "ops-lead.a1@agent-system"
	src.mu.Unlock()
	waitFor(t, "inbox and wake proven", func() bool {
		r := m.Readiness("s1")
		return *r["inbox"].OK && *r["wake"].OK
	})
	if a := m.MessagingAddress("s1"); a != "ops-lead.a1@agent-system" {
		t.Fatalf("address %q", a)
	}
	r := m.Readiness("s1")
	if !strings.Contains(r["inbox"].Evidence, "ops-lead.a1@agent-system") || r["inbox"].CheckedAt.IsZero() {
		t.Fatalf("inbox evidence %+v", r["inbox"])
	}
	if *r["receipt"].OK || !strings.Contains(r["receipt"].Reason, "agent_tool_missing") {
		t.Fatalf("receipt without the agent's messaging server: %+v", r["receipt"])
	}
	tools = append(tools, "messaging")
	if r := m.Readiness("s1"); !*r["receipt"].OK || !*r["reply"].OK {
		t.Fatalf("receipt with the server: %+v", r["receipt"])
	}
	// A second start event is a no-op (one pump per session).
	_ = m.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Reattached, Session: "s1", Seat: "ops-lead"})
	src.mu.Lock()
	streams := src.streams
	src.mu.Unlock()
	if streams != 1 {
		t.Fatalf("%d alert streams", streams)
	}
	// Exit stops the pump; readiness says so.
	_ = m.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Exited, Session: "s1", Seat: "ops-lead"})
	if r := m.Readiness("s1"); *r["wake"].OK {
		t.Fatalf("after exit: %+v", r["wake"])
	}
	// Without a messaging audience nothing starts and readiness names the missing config.
	cfg.Messaging = nil
	_ = m.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Started, Session: "s2", Seat: "ops-lead"})
	if r := m.Readiness("s2"); !strings.HasPrefix(r["inbox"].Reason, "messaging_not_configured") {
		t.Fatalf("unconfigured: %+v", r["inbox"])
	}
}

func TestStartMailboxConfig(t *testing.T) {
	bus := lifecycle.New(lifecycle.Options{})
	defer bus.Close(time.Second)
	if err := startMailbox(context.Background(), &module.App{Config: map[string]any{}}, bus, nil); err != nil {
		t.Fatalf("absent config must be off: %v", err)
	}
	if err := startMailbox(context.Background(), &module.App{Config: map[string]any{"mailbox": map[string]any{"bogus": 1}}}, bus, nil); err == nil {
		t.Fatal("unknown field accepted")
	}
	if err := startMailbox(context.Background(), &module.App{Config: map[string]any{"mailbox": map[string]any{}}}, bus, nil); err == nil {
		t.Fatal("missing state_dir accepted")
	}
	saved := opsActorSource
	opsActorSource = nil
	defer func() { opsActorSource = saved }()
	if err := startMailbox(context.Background(), &module.App{Config: map[string]any{"mailbox": map[string]any{"state_dir": t.TempDir()}}}, bus, nil); err == nil || !strings.Contains(err.Error(), "ops_actor") {
		t.Fatalf("mailbox without ops_actor: %v", err)
	}
}

func TestInstanceCheck(t *testing.T) {
	check := instanceCheck("session:tether/ops-lead/s1", "ops-lead", "a1")
	for _, c := range []struct {
		addr, principal string
		ok              bool
	}{
		{"ops-lead.a1@agent-system", "session:tether/ops-lead/s1", true},
		{"ops-lead@agent-system", "agent:agent-system/ops-lead", false},   // the shared seat endpoint
		{"ops-lead.a1@agent-system", "session:tether/ops-lead/s2", false}, // another instance's binding
		{"ops-lead.b2@agent-system", "session:tether/ops-lead/s1", false}, // wrong handle
	} {
		if err := check(c.addr, c.principal); (err == nil) != c.ok {
			t.Errorf("%s / %s: %v", c.addr, c.principal, err)
		}
	}
	if err := instanceCheck("session:tether/x/s1", "x", "")("anything@agent-system", "session:tether/x/s1"); err != nil {
		t.Fatalf("no handle: only the principal is checked: %v", err)
	}
}

// After the pump stops (exit, close), the session's pending ids stay readable for takeover accounting.
func TestMailboxStateAfterExit(t *testing.T) {
	cfg := opsactor.Config{StateRoot: t.TempDir(), Messaging: &opsactor.Gateway{Scopes: "messaging.agent", URL: "https://messaging.test"}}
	dir := t.TempDir()
	m := newMailboxModule(context.Background(), nil, mailboxSettings{StateDir: dir, BatchSeconds: 3600}, func() (opsactor.Config, bool) { return cfg, true })
	src := &pendingSource{modSource: modSource{addr: "ops-lead.a1@agent-system"}}
	m.source = func(string, string) mailbox.Source { return src }
	m.target = busyTarget{}
	_ = m.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Started, Session: "s1", Seat: "ops-lead"})
	waitFor(t, "pending", func() bool {
		v := m.MailboxState("s1")
		return v != nil && len(v["pending_ids"].([]string)) == 1
	})
	_ = m.Handle(context.Background(), lifecycle.Event{Kind: lifecycle.Closed, Session: "s1", Seat: "ops-lead"})
	v := m.MailboxState("s1")
	if v["pump_running"] != false || v["pending_ids"].([]string)[0] != "msg_req" {
		t.Fatalf("after close: %v", v)
	}
	if m.MailboxState("never") != nil {
		t.Fatal("state for a session without a store")
	}
}

type pendingSource struct{ modSource }

func (p *pendingSource) Unread(context.Context) ([]mailbox.Message, error) {
	return []mailbox.Message{{ID: "msg_req", From: "pm@agent-system", To: "ops-lead.a1@agent-system", Status: "queued", Kind: "request"}}, nil
}

type busyTarget struct{}

func (busyTarget) State(string) mailbox.TargetState                   { return mailbox.Busy }
func (busyTarget) Wake(context.Context, string, string, string) error { return nil }

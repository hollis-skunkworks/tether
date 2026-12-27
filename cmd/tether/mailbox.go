package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/host"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/mailbox"
	"github.com/hollis-skunkworks/tether/internal/opsactor"
)

// The runtime-owned Messaging pickup for launched sessions (CW-20261218-0057). Settings come from the
// `mailbox` config block; absent means off. It needs ops_actor with a `messaging` audience: that holder
// keeps the session's own Messaging token, which the pump reads by path. Each started session gets a
// pump that watches its alerts and wakes exactly that session with a pointer, never message text.
type mailboxSettings struct {
	// StateDir keeps one file per session: the alerts cursor, dedupe set and pending mail.
	StateDir string `json:"state_dir"`
	// AcceptUnscoped: mail without a to_session is this session's. True for per-instance endpoints
	// (the default); false when sessions share a seat endpoint and route by MESSAGING_SESSION.
	AcceptUnscoped *bool `json:"accept_unscoped,omitempty"`
	BatchSeconds   int   `json:"batch_seconds,omitempty"`  // default 20
	RewakeSeconds  int   `json:"rewake_seconds,omitempty"` // default 900
	// AgentToolServer is the session_mcp server the agent reads and answers mail with (default
	// messaging). Receipt and reply are reported ready only when it is in the session_mcp set.
	AgentToolServer string `json:"agent_tool_server,omitempty"`
}

type mailboxModule struct {
	h       *host.Host
	set     mailboxSettings
	actor   func() (opsactor.Config, bool)
	target  mailbox.Target
	source  func(url, tokenFile string) mailbox.Source
	retry   time.Duration
	tools   func() []string
	log     *slog.Logger
	baseCtx context.Context

	mu    sync.Mutex
	pumps map[string]*sessionPump
}

type sessionPump struct {
	cancel context.CancelFunc
	pump   *mailbox.Pump
	err    string // why the pump is not running yet (no token, endpoint unbound)
	done   chan struct{}
}

// startMailbox wires the module after the host exists. It returns nil when not configured.
func startMailbox(ctx context.Context, app *module.App, bus *lifecycle.Bus, h *host.Host) error {
	raw, ok := app.Config["mailbox"]
	if !ok || raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return fmt.Errorf("mailbox config: %w", err)
	}
	var s mailboxSettings
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return fmt.Errorf("mailbox config: %w", err)
	}
	if s.StateDir == "" {
		return fmt.Errorf("mailbox config: state_dir is required")
	}
	if opsActorSource == nil {
		return fmt.Errorf("mailbox needs ops_actor with a messaging audience (the session's own token)")
	}
	sel, err := hookSelector(app, "mailbox", true)
	if err != nil {
		return err
	}
	sel = both(opsActorSelector, sel) // the pump runs on the session's own token: only ops-actor sessions have one
	m := newMailboxModule(ctx, h, s, opsActorSource)
	bus.SubscribeFor("mailbox", m, sel, lifecycle.Started, lifecycle.Reattached, lifecycle.Exited, lifecycle.Closed, lifecycle.Detached)
	h.SetReadinessSource(m)
	// Sessions reattached while the host was built (before this subscription) resume their pumps.
	for _, st := range h.LiveSessions() {
		if st.PID != 0 && selectsStatus(sel, st) {
			m.ensure(st.Seat, st.ID)
		}
	}
	return nil
}

func newMailboxModule(ctx context.Context, h *host.Host, s mailboxSettings, actor func() (opsactor.Config, bool)) *mailboxModule {
	m := &mailboxModule{h: h, set: s, actor: actor, retry: 30 * time.Second, log: slog.Default(), baseCtx: ctx,
		pumps: map[string]*sessionPump{}}
	if h != nil {
		m.target = h.MailTarget()
		m.tools = h.SessionMCPNames
	}
	m.source = func(url, tokenFile string) mailbox.Source { return &mailbox.HTTPSource{URL: url, TokenFile: tokenFile} }
	return m
}

// Handle implements lifecycle.Subscriber.
func (m *mailboxModule) Handle(_ context.Context, e lifecycle.Event) error {
	switch e.Kind {
	case lifecycle.Started, lifecycle.Reattached:
		m.ensure(e.Seat, e.Session)
	case lifecycle.Exited, lifecycle.Detached, lifecycle.Closed:
		// The store keeps cursor and pending mail; the next start (or successor) resumes from it.
		m.stop(e.Session)
	}
	return nil
}

func (m *mailboxModule) messaging() (*opsactor.Gateway, opsactor.Config, bool) {
	c, ok := m.actor()
	if !ok || c.Messaging == nil || c.Messaging.URL == "" {
		return nil, c, false
	}
	return c.Messaging, c, true
}

// ensure starts the session's pump unless one runs. Starting retries until the session's token and
// endpoint answer (whoami), so a slow grant or a binding that lands later still comes up.
func (m *mailboxModule) ensure(seat, id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.pumps[id]; ok {
		return
	}
	mc, c, ok := m.messaging()
	if !ok {
		return
	}
	store, err := mailbox.OpenStore(filepath.Join(m.set.StateDir, id+".json"))
	if err != nil {
		m.log.Warn("mailbox store unreadable; no pump", "session", id, "err", err)
		return
	}
	accept := true
	if m.set.AcceptUnscoped != nil {
		accept = *m.set.AcceptUnscoped
	}
	src := m.source(mc.URL, c.MessagingTokenFile(id))
	if hs, ok := src.(*mailbox.HTTPSource); ok {
		hs.Expect = instanceCheck(c.Principal(seat, id), seat, m.handle(id))
	}
	p, err := mailbox.New(mailbox.Config{Session: id, Scope: id, AcceptUnscoped: accept,
		Batch: time.Duration(m.set.BatchSeconds) * time.Second, Rewake: time.Duration(m.set.RewakeSeconds) * time.Second,
		Store: store, Log: m.log.With("seat", seat)}, src, m.target)
	if err != nil {
		m.log.Warn("mailbox pump not created", "session", id, "err", err)
		return
	}
	ctx, cancel := context.WithCancel(m.baseCtx)
	sp := &sessionPump{cancel: cancel, pump: p, err: "starting", done: make(chan struct{})}
	m.pumps[id] = sp
	go func() {
		defer close(sp.done)
		// Retry quickly at first (a reattached holder rewrites the token a moment after the start
		// event), then back off to m.retry while the endpoint stays unbound.
		delay := min(time.Second, m.retry)
		for {
			err := p.Start(ctx)
			m.mu.Lock()
			if err == nil {
				sp.err = ""
			} else {
				sp.err = err.Error()
			}
			m.mu.Unlock()
			if err == nil {
				<-ctx.Done()
				p.Stop()
				return
			}
			m.log.Info("mailbox not ready; retrying", "session", id, "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			delay = min(delay*2, m.retry)
		}
	}()
}

func (m *mailboxModule) stop(id string) {
	m.mu.Lock()
	sp := m.pumps[id]
	delete(m.pumps, id)
	m.mu.Unlock()
	if sp != nil {
		sp.cancel()
		<-sp.done
	}
}

// Readiness implements host.ReadinessSource: inbox, receipt, reply and wake from the pump's own calls.
func (m *mailboxModule) Readiness(id string) map[string]host.Capability {
	no := func(reason string) map[string]host.Capability {
		f := false
		r := host.Capability{OK: &f, Owner: "tether", Reason: reason}
		return map[string]host.Capability{"inbox": r, "receipt": r, "reply": r, "wake": r}
	}
	if _, _, ok := m.messaging(); !ok {
		return no("messaging_not_configured: ops_actor.messaging with url")
	}
	m.mu.Lock()
	sp := m.pumps[id]
	var why string
	if sp != nil {
		why = sp.err
	}
	m.mu.Unlock()
	if sp == nil {
		return no("no_pump: the session has not started")
	}
	st := sp.pump.Status()
	if st.Address == "" {
		reason := "endpoint_unbound"
		if why != "" {
			reason += ": " + clipText(why, 200)
		}
		return no(reason)
	}
	t, f := true, false
	inbox := host.Capability{OK: &t, Owner: "tether", CheckedAt: st.VerifiedAt,
		Evidence: "whoami answered " + st.Address + " for the session's own token"}
	wake := host.Capability{OK: &t, Owner: "tether", CheckedAt: st.LastAlertAt,
		Evidence: fmt.Sprintf("alerts stream connected (cursor %q, %d wakes, %d pending)", st.Cursor, st.Wakes, st.Pending)}
	if st.LastAlertAt.IsZero() {
		wake.CheckedAt = st.VerifiedAt
	}
	if !st.Connected {
		wake = host.Capability{OK: &f, Owner: "tether", Reason: "alerts_disconnected: " + st.LastError, CheckedAt: time.Now().UTC()}
	}
	tool := m.set.AgentToolServer
	if tool == "" {
		tool = "messaging"
	}
	agent := host.Capability{OK: &t, Owner: "tether", CheckedAt: st.VerifiedAt,
		Evidence: "credential answers " + st.Address + "; agent tool path: session_mcp server " + tool}
	if m.tools == nil || !slices.Contains(m.tools(), tool) {
		agent = host.Capability{OK: &f, Owner: "tether", Reason: "agent_tool_missing: session_mcp has no " + tool + " server"}
	}
	return map[string]host.Capability{"inbox": inbox, "receipt": agent, "reply": agent, "wake": wake}
}

// instanceCheck accepts whoami only on the instance's own endpoint: bound to its own session principal,
// and named <seat>.<handle>@… when the launch gave a handle. A shared seat endpoint never passes.
func instanceCheck(principal, seat, handle string) func(address, gotPrincipal string) error {
	return func(address, got string) error {
		if got != principal {
			return fmt.Errorf("endpoint_not_instance: %s is bound to %q, not this instance's %s", address, got, principal)
		}
		if handle != "" && !strings.HasPrefix(address, seat+"."+handle+"@") {
			return fmt.Errorf("endpoint_not_instance: %s is not %s.%s@<domain>", address, seat, handle)
		}
		return nil
	}
}

// handle is the session's instance_handle from its launch context ("" when none or no host).
func (m *mailboxModule) handle(id string) string {
	if m.h == nil {
		return ""
	}
	st, err := m.h.Status(id)
	if err != nil {
		return ""
	}
	return st.LaunchContext["instance_handle"]
}

// MailboxState is the session's pickup state from its store: cursor and pending ids (ids only), also
// after the pump stopped, so a replacement's binding can account for pending requests on takeover.
func (m *mailboxModule) MailboxState(id string) map[string]any {
	path := filepath.Join(m.set.StateDir, id+".json")
	if _, err := os.Stat(path); err != nil {
		return nil
	}
	st, err := mailbox.OpenStore(path)
	if err != nil {
		return map[string]any{"error": err.Error()}
	}
	m.mu.Lock()
	_, running := m.pumps[id]
	m.mu.Unlock()
	return map[string]any{"cursor": st.Cursor(), "pending_ids": st.PendingIDs(), "pump_running": running}
}

// MessagingAddress is the session's address as whoami answered it ("" until it has).
func (m *mailboxModule) MessagingAddress(id string) string {
	m.mu.Lock()
	sp := m.pumps[id]
	m.mu.Unlock()
	if sp == nil {
		return ""
	}
	return sp.pump.Status().Address
}

func clipText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

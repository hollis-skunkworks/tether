// Package mailbox is Tether's runtime-owned Messaging pickup for one launched session
// (CW-20261218-0057). The runtime, never the model, watches the session's Messaging alerts, dedupes
// them, rechecks that mail is still unread immediately before spending a turn, and wakes the session
// with a trusted pointer ("N new messages from …; call messaging_inbox"), never with message text.
//
// The pump never leases, settles or acknowledges mail: the agent's own messaging_inbox call does,
// so queued, delivered (picked up by the agent), receipt, answered and accepted stay distinct and a
// receipt means actual pickup.
//
// Rules, each covered by a fixture test:
//   - dedupe by (message id, recipient address, session scope); a replayed or duplicate alert is ignored
//   - the session's own sends never wake it (echo suppression)
//   - mail addressed to another session (to_session) is never this session's (no cross delivery)
//   - a request wakes at once; ordinary mail is batched for Config.Batch
//   - a busy or paused session holds the wake; nothing is dropped
//   - mail read manually before the wake costs no turn (recheck: status must still be queued or held)
//   - the cursor (alert sequence) and pending set are persisted, so a restart resumes where it was
//   - a disconnected endpoint is retried with backoff and reported, not treated as empty
package mailbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"
)

// Alert is one Messaging alert frame (GET /v1/alerts: id, from, to, ref) and its event sequence.
type Alert struct {
	Seq  string
	ID   string
	From string
	To   string
	Ref  string
}

// Message is the part of a Messaging message view (GET /v1/messages/{id}) the pump reads. It never
// reads or forwards the text.
type Message struct {
	ID        string `json:"id"`
	From      string `json:"from"`
	To        string `json:"to"`
	ToSession string `json:"to_session,omitempty"`
	Status    string `json:"status"`
	Kind      string `json:"kind,omitempty"`
	Ref       string `json:"ref,omitempty"`
}

// Unread reports whether the message still waits for pickup.
func (m Message) Unread() bool { return m.Status == "queued" || m.Status == "held" }

// Request reports whether the message asks for an answer (it wakes at once).
func (m Message) Request() bool { return m.Kind == "request" }

// Source is the session's view of Messaging, authenticated as the session itself.
type Source interface {
	// Whoami is the address bound to the session's credential.
	Whoami(ctx context.Context) (string, error)
	// Alerts streams alerts after the cursor ("" = from now) until ctx ends or the stream breaks.
	Alerts(ctx context.Context, after string, fn func(Alert) error) error
	// Get reads one message addressed to the session.
	Get(ctx context.Context, id string) (Message, error)
	// Unread lists received messages still queued or held (the backlog at start).
	Unread(ctx context.Context) ([]Message, error)
}

// TargetState is what the woken session can take now.
type TargetState int

const (
	Idle   TargetState = iota // can start a turn now
	Busy                      // a turn is running; hold the wake
	Paused                    // the session's queue is paused; hold the wake
	Gone                      // closing, closed or archived; stop
)

func (s TargetState) String() string {
	return [...]string{"idle", "busy", "paused", "gone"}[s]
}

// Target is the exact session the pump wakes.
type Target interface {
	State(session string) TargetState
	// Wake queues one ordinary turn for the session. requestID is the idempotency key.
	Wake(ctx context.Context, session, text, requestID string) error
}

// Config is one session's pump.
type Config struct {
	Session string // the Tether session id (the wake target)
	// Scope is the Messaging session label this instance answers to (MESSAGING_SESSION). Mail with a
	// to_session other than Scope is never this session's.
	Scope string
	// AcceptUnscoped takes mail without a to_session. True for a per-instance endpoint (all of its
	// mail is this session's); false when several sessions share a seat endpoint.
	AcceptUnscoped bool
	Batch          time.Duration // ordinary mail waits up to this long to batch (default 20s)
	Rewake         time.Duration // mail still unread this long after a wake wakes again (default 15m)
	MaxWakes       int           // wakes per message before it is left for the agent's own inbox checks (default 3)
	// Recheck is how often mail already woken is reread (no turn spent), so mail the agent has picked
	// up leaves the pending set soon after, not at the next rewake (default 1m).
	Recheck time.Duration
	Tick    time.Duration // scheduler period (default 1s)
	Store   *Store
	Log     *slog.Logger
	Now     func() time.Time
}

// pending is one message waiting for pickup.
type pending struct {
	ID      string    `json:"id"`
	From    string    `json:"from"`
	Request bool      `json:"request,omitempty"`
	Seen    time.Time `json:"seen"`
	Woken   time.Time `json:"woken,omitzero"`
	Wakes   int       `json:"wakes,omitempty"`
	Checked time.Time `json:"checked,omitzero"` // last reread after a wake
}

// Status is the pump's state for the readiness matrix: identifiers and counts only.
type Status struct {
	Address     string    `json:"address,omitempty"`
	VerifiedAt  time.Time `json:"verified_at,omitzero"` // when whoami last answered the address
	Connected   bool      `json:"connected"`
	LastError   string    `json:"last_error,omitempty"`
	LastAlertAt time.Time `json:"last_alert_at,omitzero"`
	LastWakeAt  time.Time `json:"last_wake_at,omitzero"`
	Cursor      string    `json:"cursor,omitempty"`
	Pending     int       `json:"pending"`
	Wakes       int       `json:"wakes"`
	Held        string    `json:"held,omitempty"` // why a due wake waits (busy, paused)
}

// Pump runs one session's pickup.
type Pump struct {
	cfg Config
	src Source
	tgt Target

	mu     sync.Mutex
	st     Status
	poke   chan struct{}
	done   chan struct{}
	cancel context.CancelFunc
}

// New checks cfg and fills defaults.
func New(cfg Config, src Source, tgt Target) (*Pump, error) {
	if cfg.Session == "" || src == nil || tgt == nil || cfg.Store == nil {
		return nil, errors.New("mailbox: session, source, target and store are required")
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 20 * time.Second
	}
	if cfg.Rewake <= 0 {
		cfg.Rewake = 15 * time.Minute
	}
	if cfg.MaxWakes <= 0 {
		cfg.MaxWakes = 3
	}
	if cfg.Tick <= 0 {
		cfg.Tick = time.Second
	}
	if cfg.Recheck <= 0 {
		cfg.Recheck = time.Minute
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Pump{cfg: cfg, src: src, tgt: tgt, poke: make(chan struct{}, 1), done: make(chan struct{})}, nil
}

// Status is a snapshot.
func (p *Pump) Status() Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.st
	s.Cursor = p.cfg.Store.Cursor()
	s.Pending = p.cfg.Store.Pending()
	return s
}

// Start runs the pump until Stop or ctx ends. It resolves the session's address first; a failure
// there is returned (the endpoint is not bound) and nothing runs.
func (p *Pump) Start(ctx context.Context) error {
	addr, err := p.src.Whoami(ctx)
	if err != nil {
		p.setErr(err)
		return fmt.Errorf("mailbox: whoami: %w", err)
	}
	p.mu.Lock()
	p.st.Address, p.st.VerifiedAt, p.st.LastError = addr, p.cfg.Now(), ""
	p.mu.Unlock()
	ctx, p.cancel = context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); p.listen(ctx) }()
	go func() { defer wg.Done(); p.schedule(ctx) }()
	go func() { wg.Wait(); close(p.done) }()
	return nil
}

// Stop ends the pump and waits for it. The store keeps the cursor and pending mail for the next
// owner of the session.
func (p *Pump) Stop() {
	if p.cancel != nil {
		p.cancel()
		<-p.done
	}
}

func (p *Pump) setErr(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		p.st.LastError = ""
		return
	}
	p.st.LastError = clip(err.Error(), 300)
}

func (p *Pump) address() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.st.Address
}

func (p *Pump) kick() {
	select {
	case p.poke <- struct{}{}:
	default:
	}
}

// listen keeps the alerts stream open, resuming from the persisted cursor, with backoff.
func (p *Pump) listen(ctx context.Context) {
	backoff := time.Second
	first := true
	for ctx.Err() == nil {
		if first || p.cfg.Store.Cursor() == "" {
			// No cursor (first start) or a fresh one: sweep the unread backlog the stream will not replay.
			if err := p.sweep(ctx); err != nil {
				p.setErr(err)
			}
			first = false
		}
		p.mu.Lock()
		p.st.Connected = true
		p.mu.Unlock()
		err := p.src.Alerts(ctx, p.cfg.Store.Cursor(), func(a Alert) error {
			backoff = time.Second
			return p.onAlert(ctx, a)
		})
		p.mu.Lock()
		p.st.Connected = false
		p.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("alerts stream ended")
		}
		p.setErr(err)
		p.cfg.Log.Warn("mailbox alerts disconnected; retrying", "session", p.cfg.Session, "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Minute)
	}
}

func (p *Pump) sweep(ctx context.Context) error {
	ms, err := p.src.Unread(ctx)
	if err != nil {
		return fmt.Errorf("mailbox: backlog: %w", err)
	}
	for _, m := range ms {
		p.admit(m)
	}
	if err := p.cfg.Store.Save(); err != nil {
		return err
	}
	p.kick()
	return nil
}

// key is the dedupe key: message, recipient address and session scope.
func (p *Pump) key(id, to string) string { return id + "|" + to + "|" + p.cfg.Scope }

func (p *Pump) mine(m Message) bool {
	if m.ToSession == "" {
		return p.cfg.AcceptUnscoped
	}
	return m.ToSession == p.cfg.Scope
}

// admit adds a classified message to the pending set unless it was seen, is an echo or is not this
// session's. It reports whether it was added.
func (p *Pump) admit(m Message) bool {
	s := p.cfg.Store
	k := p.key(m.ID, m.To)
	if s.Seen(k) {
		return false
	}
	switch {
	case m.From != "" && m.From == p.address():
		s.MarkSeen(k, "echo")
		return false
	case !p.mine(m):
		s.MarkSeen(k, "other_session")
		return false
	case !m.Unread():
		s.MarkSeen(k, "already_"+m.Status)
		return false
	}
	s.MarkSeen(k, "pending")
	s.Add(pending{ID: m.ID, From: m.From, Request: m.Request(), Seen: p.cfg.Now()})
	return true
}

func (p *Pump) onAlert(ctx context.Context, a Alert) error {
	p.mu.Lock()
	p.st.LastAlertAt = p.cfg.Now()
	p.st.LastError = ""
	p.mu.Unlock()
	s := p.cfg.Store
	k := p.key(a.ID, a.To)
	switch {
	case s.Seen(k):
	case a.From != "" && a.From == p.address():
		s.MarkSeen(k, "echo")
	default:
		// Classify now (request? which session?); the text is never read.
		m, err := p.src.Get(ctx, a.ID)
		if errors.Is(err, ErrNotFound) {
			s.MarkSeen(k, "not_found") // gone or not addressed to this session: nothing to pick up
			break
		}
		if err != nil {
			// Not seen yet: the next sweep or replay retries it. Advance nothing.
			return fmt.Errorf("mailbox: read %s: %w", a.ID, err)
		}
		p.admit(m)
	}
	s.SetCursor(a.Seq)
	if err := s.Save(); err != nil {
		return err
	}
	p.kick()
	return nil
}

func (p *Pump) schedule(ctx context.Context) {
	t := time.NewTicker(p.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-p.poke:
		}
		if p.step(ctx) == Gone {
			p.cfg.Log.Info("mailbox: session gone; pump stops", "session", p.cfg.Session)
			go p.cancel()
			return
		}
	}
}

// recheckWoken rereads mail that was already woken, at most every Config.Recheck, and drops what was
// picked up, cancelled or expired meanwhile. It spends no turn and runs whatever the session's state,
// so the pending set (and readiness pending_ids) reflects pickup within about a minute.
func (p *Pump) recheckWoken(ctx context.Context, now time.Time, ps []pending) []pending {
	s := p.cfg.Store
	out := ps[:0:0]
	changed := false
	for _, m := range ps {
		last := m.Woken
		if m.Checked.After(last) {
			last = m.Checked
		}
		if m.Woken.IsZero() || now.Sub(last) < p.cfg.Recheck {
			out = append(out, m)
			continue
		}
		cur, err := p.src.Get(ctx, m.ID)
		switch {
		case errors.Is(err, ErrNotFound):
			s.Remove(m.ID, "not_found")
			changed = true
		case err != nil:
			p.setErr(fmt.Errorf("mailbox: recheck %s: %w", m.ID, err))
			out = append(out, m)
		case !cur.Unread() || !p.mine(cur):
			s.Remove(m.ID, "picked_up_or_"+cur.Status)
			changed = true
		default:
			s.Checked(m.ID, now)
			m.Checked = now
			changed = true
			out = append(out, m)
		}
	}
	if changed {
		_ = s.Save()
	}
	return out
}

// due reports whether any pending mail should wake the session now.
func (p *Pump) due(now time.Time, ps []pending) bool {
	for _, m := range ps {
		if m.Wakes >= p.cfg.MaxWakes {
			continue
		}
		if !m.Woken.IsZero() {
			if now.Sub(m.Woken) >= p.cfg.Rewake {
				return true
			}
			continue
		}
		if m.Request || now.Sub(m.Seen) >= p.cfg.Batch {
			return true
		}
	}
	return false
}

// step runs one scheduling decision and returns the target state it saw.
func (p *Pump) step(ctx context.Context) TargetState {
	s := p.cfg.Store
	now := p.cfg.Now()
	state := p.tgt.State(p.cfg.Session)
	if state == Gone {
		return Gone
	}
	ps := p.recheckWoken(ctx, now, s.List())
	if !p.due(now, ps) {
		p.setHeld("")
		return state
	}
	if state != Idle {
		p.setHeld(state.String())
		return state
	}
	p.setHeld("")
	// Recheck immediately before spending a turn: drop what was read, cancelled or expired meanwhile.
	// Only new mail and mail whose rewake time has come go into this wake: mail woken recently is
	// already in the session's queue or context and keeps its rewake budget.
	var wake []pending
	for _, m := range ps {
		if m.Wakes >= p.cfg.MaxWakes || (!m.Woken.IsZero() && now.Sub(m.Woken) < p.cfg.Rewake) {
			continue
		}
		cur, err := p.src.Get(ctx, m.ID)
		if err != nil {
			p.setErr(fmt.Errorf("mailbox: recheck %s: %w", m.ID, err))
			return state // keep it; try again next tick
		}
		if !cur.Unread() || !p.mine(cur) {
			s.Remove(m.ID, "picked_up_or_"+cur.Status)
			continue
		}
		wake = append(wake, m)
	}
	if len(wake) == 0 {
		_ = s.Save()
		return state
	}
	text, reqID := pointer(wake)
	if err := p.tgt.Wake(ctx, p.cfg.Session, text, reqID); err != nil {
		p.setErr(fmt.Errorf("mailbox: wake: %w", err))
		_ = s.Save()
		return state
	}
	for _, m := range wake {
		s.Woke(m.ID, now)
	}
	_ = s.Save()
	p.mu.Lock()
	p.st.LastWakeAt, p.st.Wakes = now, p.st.Wakes+1
	p.mu.Unlock()
	return state
}

func (p *Pump) setHeld(why string) {
	p.mu.Lock()
	p.st.Held = why
	p.mu.Unlock()
}

// pointer is the trusted wake text: counts, senders and ids, never message content, and the request
// id that makes a retried wake idempotent.
func pointer(ms []pending) (string, string) {
	sort.Slice(ms, func(i, j int) bool { return ms[i].ID < ms[j].ID })
	from := map[string]bool{}
	var senders, ids []string
	reqs := 0
	for _, m := range ms {
		if !from[m.From] {
			from[m.From] = true
			senders = append(senders, m.From)
		}
		ids = append(ids, m.ID)
		if m.Request {
			reqs++
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "[tether mailbox] %d new message", len(ms))
	if len(ms) != 1 {
		b.WriteString("s")
	}
	fmt.Fprintf(&b, " from %s", strings.Join(senders, ", "))
	if reqs > 0 {
		fmt.Fprintf(&b, " (%d request", reqs)
		if reqs != 1 {
			b.WriteString("s")
		}
		b.WriteString(" waiting for an answer)")
	}
	b.WriteString(". Call messaging_inbox to read them; answer requests with messaging_reply. Ids: ")
	b.WriteString(strings.Join(ids, ", "))
	b.WriteString(".")
	wakes := 0
	for _, m := range ms {
		wakes = max(wakes, m.Wakes)
	}
	return b.String(), fmt.Sprintf("mbx-%s-%d", ms[0].ID, wakes)
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

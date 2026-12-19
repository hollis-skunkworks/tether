package mailbox

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeMessaging is an in-memory Messaging: messages, an event log for alerts, and per-address views.
type fakeMessaging struct {
	mu     sync.Mutex
	msgs   map[string]*Message
	texts  map[string]string
	events []fakeEvent
	seq    int
	signal chan struct{}
	// failAlerts makes the next n Alerts calls fail (a disconnected endpoint).
	failAlerts int
	alertCalls []string // the cursor of each Alerts call
}

type fakeEvent struct {
	seq int
	a   Alert
}

func newFake() *fakeMessaging {
	return &fakeMessaging{msgs: map[string]*Message{}, texts: map[string]string{}, signal: make(chan struct{})}
}

func (f *fakeMessaging) send(id, from, to, toSession, kind, text string) {
	f.mu.Lock()
	f.msgs[id] = &Message{ID: id, From: from, To: to, ToSession: toSession, Status: "queued", Kind: kind}
	f.texts[id] = text
	f.seq++
	f.events = append(f.events, fakeEvent{seq: f.seq, a: Alert{Seq: strconv.Itoa(f.seq), ID: id, From: from, To: to}})
	close(f.signal)
	f.signal = make(chan struct{})
	f.mu.Unlock()
}

// replay re-emits an alert already sent (a duplicate frame).
func (f *fakeMessaging) replay(id string) {
	f.mu.Lock()
	m := f.msgs[id]
	f.seq++
	f.events = append(f.events, fakeEvent{seq: f.seq, a: Alert{Seq: strconv.Itoa(f.seq), ID: id, From: m.From, To: m.To}})
	close(f.signal)
	f.signal = make(chan struct{})
	f.mu.Unlock()
}

func (f *fakeMessaging) setStatus(id, st string) {
	f.mu.Lock()
	f.msgs[id].Status = st
	f.mu.Unlock()
}

// view is one identity's Source.
type view struct {
	f    *fakeMessaging
	addr string
}

func (v view) Whoami(context.Context) (string, error) {
	if v.addr == "" {
		return "", errors.New("403 no endpoint bound")
	}
	return v.addr, nil
}

func (v view) Get(_ context.Context, id string) (Message, error) {
	v.f.mu.Lock()
	defer v.f.mu.Unlock()
	m, ok := v.f.msgs[id]
	if !ok || (m.To != v.addr && m.From != v.addr) {
		return Message{}, ErrNotFound
	}
	return *m, nil
}

func (v view) Unread(context.Context) ([]Message, error) {
	v.f.mu.Lock()
	defer v.f.mu.Unlock()
	var out []Message
	for _, m := range v.f.msgs {
		if m.To == v.addr && m.Unread() {
			out = append(out, *m)
		}
	}
	return out, nil
}

func (v view) Alerts(ctx context.Context, after string, fn func(Alert) error) error {
	v.f.mu.Lock()
	v.f.alertCalls = append(v.f.alertCalls, v.addr+"@"+after)
	if v.f.failAlerts > 0 {
		v.f.failAlerts--
		v.f.mu.Unlock()
		return errors.New("dial messaging: connection refused")
	}
	v.f.mu.Unlock()
	last, _ := strconv.Atoi(after)
	if after == "" {
		v.f.mu.Lock()
		last = v.f.seq // from now
		v.f.mu.Unlock()
	}
	for {
		v.f.mu.Lock()
		var todo []fakeEvent
		for _, e := range v.f.events {
			if e.seq > last && e.a.To == v.addr {
				todo = append(todo, e)
			}
		}
		sig := v.f.signal
		v.f.mu.Unlock()
		for _, e := range todo {
			if err := fn(e.a); err != nil {
				return err
			}
			last = e.seq
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sig:
		}
	}
}

// fakeTarget records wakes and returns a settable state.
type fakeTarget struct {
	mu    sync.Mutex
	state map[string]TargetState
	wakes []wake
	fail  int
}

type wake struct{ session, text, reqID string }

func newTarget() *fakeTarget { return &fakeTarget{state: map[string]TargetState{}} }

func (t *fakeTarget) set(s string, st TargetState) {
	t.mu.Lock()
	t.state[s] = st
	t.mu.Unlock()
}

func (t *fakeTarget) State(s string) TargetState {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state[s]
}

func (t *fakeTarget) Wake(_ context.Context, s, text, reqID string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.fail > 0 {
		t.fail--
		return errors.New("409 run_active")
	}
	t.wakes = append(t.wakes, wake{s, text, reqID})
	return nil
}

func (t *fakeTarget) got() []wake {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]wake(nil), t.wakes...)
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// never asserts cond stays false for d.
func never(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			t.Fatalf("unexpected: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type rig struct {
	f    *fakeMessaging
	tgt  *fakeTarget
	pump *Pump
	path string
}

func start(t *testing.T, f *fakeMessaging, tgt *fakeTarget, addr string, mod func(*Config)) *rig {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mailbox.json")
	return startAt(t, f, tgt, addr, path, mod)
}

func startAt(t *testing.T, f *fakeMessaging, tgt *fakeTarget, addr, path string, mod func(*Config)) *rig {
	t.Helper()
	st, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Session: "s1", Scope: "s1", AcceptUnscoped: true, Batch: 150 * time.Millisecond,
		Rewake: time.Hour, Tick: 10 * time.Millisecond, Store: st}
	if mod != nil {
		mod(&cfg)
	}
	p, err := New(cfg, view{f, addr}, tgt)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Stop)
	// The listener is connected once it registered its first Alerts call.
	eventually(t, "alerts connected", func() bool { return p.Status().Connected && len(alertCalls(f)) > 0 })
	return &rig{f: f, tgt: tgt, pump: p, path: path}
}

func alertCalls(f *fakeMessaging) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.alertCalls...)
}

const me = "ops-lead.a1@agent-system"

func TestRequestWakesIdleRecipientAtOnceWithPointerOnly(t *testing.T) {
	f, tgt := newFake(), newTarget()
	r := start(t, f, tgt, me, func(c *Config) { c.Batch = time.Hour })
	f.send("msg_1", "pm@agent-system", me, "", "request", "SECRET-BODY please review")
	eventually(t, "one wake", func() bool { return len(tgt.got()) == 1 })
	w := tgt.got()[0]
	if w.session != "s1" || w.reqID != "mbx-msg_1-0" {
		t.Fatalf("wake %+v", w)
	}
	if strings.Contains(w.text, "SECRET-BODY") || !strings.Contains(w.text, "msg_1") || !strings.Contains(w.text, "pm@agent-system") || !strings.Contains(w.text, "1 request") {
		t.Fatalf("pointer text %q", w.text)
	}
	// The pump counts a wake in Status after Wake returns and its state file is saved, so the
	// target can hold the wake a moment before Status shows it: wait for the count, bounded.
	st := r.pump.Status()
	for deadline := time.Now().Add(2 * time.Second); (st.Wakes < 1 || st.LastWakeAt.IsZero()) && time.Now().Before(deadline); st = r.pump.Status() {
		time.Sleep(10 * time.Millisecond)
	}
	if st.Wakes != 1 || st.LastWakeAt.IsZero() || st.Pending != 1 || st.Address != me {
		t.Fatalf("status %+v", st)
	}
	// Exactly one: no second wake follows (rewake is an hour in this rig).
	never(t, "a second wake", 300*time.Millisecond, func() bool { return len(tgt.got()) > 1 })
	if st := r.pump.Status(); st.Wakes != 1 {
		t.Fatalf("status counts %d wakes, want one", st.Wakes)
	}
	// Wake does not settle or lease: the message is still queued for the agent's own pickup.
	if m, _ := (view{f, me}).Get(context.Background(), "msg_1"); m.Status != "queued" {
		t.Fatalf("pump changed message status: %s", m.Status)
	}
}

func TestOrdinaryMailIsBatchedIntoOneWake(t *testing.T) {
	f, tgt := newFake(), newTarget()
	start(t, f, tgt, me, nil)
	f.send("msg_1", "a@agent-system", me, "", "", "x")
	f.send("msg_2", "b@agent-system", me, "", "", "y")
	eventually(t, "a wake", func() bool { return len(tgt.got()) >= 1 })
	never(t, "second wake", 300*time.Millisecond, func() bool { return len(tgt.got()) > 1 })
	w := tgt.got()[0]
	if !strings.Contains(w.text, "2 new messages") || !strings.Contains(w.text, "msg_1, msg_2") {
		t.Fatalf("batched pointer %q", w.text)
	}
}

func TestBusyAndPausedRecipientHoldTheWake(t *testing.T) {
	for _, st := range []TargetState{Busy, Paused} {
		t.Run(st.String(), func(t *testing.T) {
			f, tgt := newFake(), newTarget()
			tgt.set("s1", st)
			r := start(t, f, tgt, me, nil)
			f.send("msg_1", "pm@agent-system", me, "", "request", "x")
			eventually(t, "held", func() bool { return r.pump.Status().Held == st.String() })
			never(t, "wake while "+st.String(), 250*time.Millisecond, func() bool { return len(tgt.got()) > 0 })
			if r.pump.Status().Pending != 1 {
				t.Fatal("held mail was dropped")
			}
			tgt.set("s1", Idle)
			eventually(t, "wake after idle", func() bool { return len(tgt.got()) == 1 })
		})
	}
}

func TestManualReadBeforeWakeSpendsNoTurn(t *testing.T) {
	f, tgt := newFake(), newTarget()
	tgt.set("s1", Busy)
	r := start(t, f, tgt, me, nil)
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "pending", func() bool { return r.pump.Status().Pending == 1 })
	// The agent calls messaging_inbox during its current turn: the message is delivered (picked up).
	f.setStatus("msg_1", "delivered")
	tgt.set("s1", Idle)
	eventually(t, "dropped on recheck", func() bool { return r.pump.Status().Pending == 0 })
	never(t, "a turn spent on read mail", 200*time.Millisecond, func() bool { return len(tgt.got()) > 0 })
}

func TestDuplicateAndReplayedAlertsWakeOnce(t *testing.T) {
	f, tgt := newFake(), newTarget()
	tgt.set("s1", Busy)
	r := start(t, f, tgt, me, func(c *Config) { c.Batch = 50 * time.Millisecond })
	f.send("msg_1", "pm@agent-system", me, "", "", "x")
	f.replay("msg_1")
	f.replay("msg_1")
	eventually(t, "cursor past replays", func() bool { return r.pump.Status().Cursor == "3" })
	tgt.set("s1", Idle)
	eventually(t, "wake", func() bool { return len(tgt.got()) == 1 })
	f.replay("msg_1")
	never(t, "second wake for a replay", 250*time.Millisecond, func() bool { return len(tgt.got()) > 1 })
}

func TestOwnEchoAndOtherSessionsMailNeverWake(t *testing.T) {
	f, tgt := newFake(), newTarget()
	// A shared seat endpoint: this instance answers to scope s1 and takes no unscoped mail.
	r := start(t, f, tgt, me, func(c *Config) { c.AcceptUnscoped = false; c.Batch = 30 * time.Millisecond })
	f.send("msg_echo", me, me, "s1", "", "my own send")
	f.send("msg_other", "pm@agent-system", me, "s2", "request", "for the other session")
	f.send("msg_unscoped", "pm@agent-system", me, "", "request", "for whoever")
	eventually(t, "cursor", func() bool { return r.pump.Status().Cursor == "3" })
	never(t, "wake for echo/other/unscoped", 200*time.Millisecond, func() bool { return len(tgt.got()) > 0 })
	st := r.pump.cfg.Store
	for k, want := range map[string]string{"msg_echo": "echo", "msg_other": "other_session", "msg_unscoped": "other_session"} {
		if got := st.SeenReason(k + "|" + me + "|s1"); got != want {
			t.Fatalf("%s: %q, want %q", k, got, want)
		}
	}
	f.send("msg_mine", "pm@agent-system", me, "s1", "request", "for s1")
	eventually(t, "scoped wake", func() bool { return len(tgt.got()) == 1 })
	if w := tgt.got()[0]; !strings.Contains(w.text, "msg_mine") || strings.Contains(w.text, "msg_other") {
		t.Fatalf("pointer %q", w.text)
	}
}

func TestRestartResumesFromCursorWithPendingMail(t *testing.T) {
	f, tgt := newFake(), newTarget()
	tgt.set("s1", Busy)
	path := filepath.Join(t.TempDir(), "mailbox.json")
	r := startAt(t, f, tgt, me, path, nil)
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "pending persisted", func() bool { return r.pump.Status().Pending == 1 && r.pump.Status().Cursor == "1" })
	r.pump.Stop()
	// Mail arrives while the host is down.
	f.send("msg_2", "pm@agent-system", me, "", "", "y")
	tgt.set("s1", Idle)
	r2 := startAt(t, f, tgt, me, path, nil)
	eventually(t, "one wake with both", func() bool { return len(tgt.got()) >= 1 })
	eventually(t, "both in pointers", func() bool {
		var all string
		for _, w := range tgt.got() {
			all += w.text
		}
		return strings.Contains(all, "msg_1") && strings.Contains(all, "msg_2")
	})
	calls := alertCalls(f)
	if calls[len(calls)-1] != me+"@1" {
		t.Fatalf("restart did not resume from the cursor: %v", calls)
	}
	if r2.pump.Status().Cursor != "2" {
		t.Fatalf("cursor %q", r2.pump.Status().Cursor)
	}
}

func TestDisconnectedEndpointIsRetriedAndReported(t *testing.T) {
	f, tgt := newFake(), newTarget()
	f.failAlerts = 1
	st, _ := OpenStore(filepath.Join(t.TempDir(), "m.json"))
	p, _ := New(Config{Session: "s1", Scope: "s1", AcceptUnscoped: true, Batch: 20 * time.Millisecond, Tick: 10 * time.Millisecond, Store: st}, view{f, me}, tgt)
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Stop)
	eventually(t, "error reported", func() bool { return strings.Contains(p.Status().LastError, "connection refused") })
	// Backoff is 1s; mail sent meanwhile is still delivered after reconnecting.
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "reconnected", func() bool { return len(alertCalls(f)) >= 2 && p.Status().Connected })
	eventually(t, "wake after reconnect", func() bool { return len(tgt.got()) == 1 })
}

func TestUnboundEndpointFailsStart(t *testing.T) {
	st, _ := OpenStore(filepath.Join(t.TempDir(), "m.json"))
	p, _ := New(Config{Session: "s1", Store: st}, view{newFake(), ""}, newTarget())
	if err := p.Start(context.Background()); err == nil || !strings.Contains(p.Status().LastError, "no endpoint bound") {
		t.Fatalf("start: %v, status %+v", err, p.Status())
	}
}

func TestGoneSessionStopsThePump(t *testing.T) {
	f, tgt := newFake(), newTarget()
	r := start(t, f, tgt, me, nil)
	tgt.set("s1", Gone)
	select {
	case <-r.pump.done:
	case <-time.After(2 * time.Second):
		t.Fatal("pump still running for a gone session")
	}
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	never(t, "wake after gone", 100*time.Millisecond, func() bool { return len(tgt.got()) > 0 })
}

func TestTakeoverKeepsPendingRequests(t *testing.T) {
	// The first session closes before waking; its successor (a new session id, same endpoint and
	// store handed over) wakes for the pending request.
	f, tgt := newFake(), newTarget()
	tgt.set("s1", Busy)
	path := filepath.Join(t.TempDir(), "mailbox.json")
	r := startAt(t, f, tgt, me, path, nil)
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "pending", func() bool { return r.pump.Status().Pending == 1 })
	tgt.set("s1", Gone)
	<-r.pump.done
	tgt.set("s2", Idle)
	startAt(t, f, tgt, me, path, func(c *Config) { c.Session, c.Scope = "s2", "s2" })
	eventually(t, "successor wake", func() bool { return len(tgt.got()) == 1 && tgt.got()[0].session == "s2" })
}

func TestRewakeIsBoundedAndUsesNewRequestIDs(t *testing.T) {
	f, tgt := newFake(), newTarget()
	start(t, f, tgt, me, func(c *Config) { c.Rewake = 60 * time.Millisecond; c.MaxWakes = 2 })
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "two wakes", func() bool { return len(tgt.got()) == 2 })
	never(t, "third wake", 300*time.Millisecond, func() bool { return len(tgt.got()) > 2 })
	if a, b := tgt.got()[0].reqID, tgt.got()[1].reqID; a == b || a != "mbx-msg_1-0" || b != "mbx-msg_1-1" {
		t.Fatalf("request ids %s %s", a, b)
	}
}

func TestFailedWakeIsRetriedWithTheSameRequestID(t *testing.T) {
	f, tgt := newFake(), newTarget()
	tgt.fail = 1
	start(t, f, tgt, me, nil)
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "wake after retry", func() bool { return len(tgt.got()) == 1 })
	if tgt.got()[0].reqID != "mbx-msg_1-0" {
		t.Fatalf("retry changed request id: %s", tgt.got()[0].reqID)
	}
}

func TestConcurrentIdentitiesAreIsolated(t *testing.T) {
	f, tgt := newFake(), newTarget()
	other := "ops-lead.b2@agent-system"
	a := start(t, f, tgt, me, nil)
	b := start(t, f, tgt, other, func(c *Config) { c.Session, c.Scope = "s2", "s2" })
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			to := me
			if i%2 == 1 {
				to = other
			}
			f.send(fmt.Sprintf("msg_%02d", i), "pm@agent-system", to, "", "request", "x")
		}()
	}
	wg.Wait()
	eventually(t, "all pending seen", func() bool {
		return a.pump.cfg.Store.Pending()+b.pump.cfg.Store.Pending() == 20 || len(tgt.got()) > 0
	})
	eventually(t, "both woken", func() bool {
		seen := map[string]bool{}
		for _, w := range tgt.got() {
			seen[w.session] = true
		}
		return seen["s1"] && seen["s2"]
	})
	ids := map[string]map[string]bool{}
	woken := func() int {
		ids = map[string]map[string]bool{"s1": {}, "s2": {}}
		for _, w := range tgt.got() {
			for _, id := range strings.Split(strings.TrimSuffix(strings.SplitN(w.text, "Ids: ", 2)[1], "."), ", ") {
				ids[w.session][id] = true
			}
		}
		return len(ids["s1"]) + len(ids["s2"])
	}
	eventually(t, "all 20 woken", func() bool { return woken() == 20 })
	for id := range ids["s1"] {
		var n int
		fmt.Sscanf(id, "msg_%d", &n)
		if n%2 == 1 {
			t.Fatalf("s1 was woken for %s, addressed to the other identity", id)
		}
	}
	for id := range ids["s2"] {
		var n int
		fmt.Sscanf(id, "msg_%d", &n)
		if n%2 == 0 {
			t.Fatalf("s2 was woken for %s", id)
		}
	}
	if len(ids["s1"])+len(ids["s2"]) != 20 {
		t.Fatalf("woken for %d of 20 messages: %v", len(ids["s1"])+len(ids["s2"]), ids)
	}
}

func TestRecentlyWokenMailIsNotRepeatedInTheNextWake(t *testing.T) {
	f, tgt := newFake(), newTarget()
	start(t, f, tgt, me, nil)
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "first wake", func() bool { return len(tgt.got()) == 1 })
	f.send("msg_2", "lead@agent-system", me, "", "request", "y")
	eventually(t, "second wake", func() bool { return len(tgt.got()) == 2 })
	w := tgt.got()[1]
	if w.reqID != "mbx-msg_2-0" || strings.Contains(w.text, "msg_1") || !strings.Contains(w.text, "1 new message from lead@agent-system") {
		t.Fatalf("second wake %+v", w)
	}
}

// Mail the agent picked up after a wake leaves the pending set at the next recheck, not at the
// rewake (live 0063 run, CW-20261218-0053 #32389), and no extra turn is spent.
func TestWokenMailIsDroppedOnceReadWithoutAnotherTurn(t *testing.T) {
	f, tgt := newFake(), newTarget()
	r := start(t, f, tgt, me, func(c *Config) { c.Rewake = time.Hour; c.Recheck = 50 * time.Millisecond })
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "wake", func() bool { return len(tgt.got()) == 1 })
	if r.pump.Status().Pending != 1 {
		t.Fatalf("pending after wake: %d", r.pump.Status().Pending)
	}
	never(t, "dropped while still unread", 150*time.Millisecond, func() bool { return r.pump.Status().Pending == 0 })
	f.setStatus("msg_1", "delivered") // the agent's messaging_inbox
	eventually(t, "dropped after pickup", func() bool { return r.pump.Status().Pending == 0 })
	if len(tgt.got()) != 1 {
		t.Fatalf("recheck spent a turn: %d wakes", len(tgt.got()))
	}
	if got := r.pump.cfg.Store.SeenReason("msg_1|" + me + "|s1"); got != "picked_up_or_delivered" {
		t.Fatalf("seen reason %q", got)
	}
}

// The recheck runs while the session is busy too (it reads only).
func TestRecheckRunsWhileBusy(t *testing.T) {
	f, tgt := newFake(), newTarget()
	r := start(t, f, tgt, me, func(c *Config) { c.Rewake = time.Hour; c.Recheck = 50 * time.Millisecond })
	f.send("msg_1", "pm@agent-system", me, "", "request", "x")
	eventually(t, "wake", func() bool { return len(tgt.got()) == 1 })
	tgt.set("s1", Busy)
	f.setStatus("msg_1", "delivered")
	eventually(t, "dropped while busy", func() bool { return r.pump.Status().Pending == 0 })
}

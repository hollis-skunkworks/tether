package host

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/ledger"
	"github.com/hollis-skunkworks/tether/internal/mailbox"
)

// mailFake is a minimal Messaging for one address: Get answers the current message state and Alerts
// streams whatever push sends.
type mailFake struct {
	addr   string
	mu     sync.Mutex
	msgs   map[string]mailbox.Message
	alerts chan mailbox.Alert
	seq    int
}

func newMailFake(addr string) *mailFake {
	return &mailFake{addr: addr, msgs: map[string]mailbox.Message{}, alerts: make(chan mailbox.Alert, 16)}
}

func (f *mailFake) push(id, kind, toSession string) {
	f.mu.Lock()
	f.msgs[id] = mailbox.Message{ID: id, From: "pm@agent-system", To: f.addr, ToSession: toSession, Status: "queued", Kind: kind}
	f.seq++
	seq := f.seq
	f.mu.Unlock()
	f.alerts <- mailbox.Alert{Seq: itoa(seq), ID: id, From: "pm@agent-system", To: f.addr}
}

func itoa(n int) string { return strconv.Itoa(n) }

func (f *mailFake) Whoami(context.Context) (string, error) { return f.addr, nil }
func (f *mailFake) Get(_ context.Context, id string) (mailbox.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.msgs[id]
	if !ok {
		return m, mailbox.ErrNotFound
	}
	return m, nil
}
func (f *mailFake) Unread(context.Context) ([]mailbox.Message, error) { return nil, nil }
func (f *mailFake) Alerts(ctx context.Context, _ string, fn func(mailbox.Alert) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case a := <-f.alerts:
			if err := fn(a); err != nil {
				return err
			}
		}
	}
}

// The pump against a real engine (CW-20261218-0057): the wake is a turn on exactly the addressed
// session, held while that session is busy or stopped, never delivered to its sibling, and never a
// restart of a stopped session.
func TestMailboxWakesTheExactSessionThroughTheEngine(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, ra := e.do("POST", "/sessions", `{`+workerRuntime+`,"context":{"capabilities":"inbox,wake","instance_handle":"a1"}}`)
	a := ra["id"].(string)
	_, rb := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	b := rb["id"].(string)
	e.pid(a)
	e.pid(b)
	turn := func(id, tid string) ledger.TurnState { tr, _ := e.h.TurnStatus(id, tid); return tr.State }

	f := newMailFake("worker.a1@agent-system")
	store, err := mailbox.OpenStore(filepath.Join(t.TempDir(), a+".json"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := mailbox.New(mailbox.Config{Session: a, Scope: a, AcceptUnscoped: true, Batch: 50 * time.Millisecond,
		Tick: 20 * time.Millisecond, Store: store}, f, e.h.MailTarget())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Stop)

	// Busy: a slow turn runs on a; the request waits for it, then wakes a once.
	if code, v := e.do("POST", "/sessions/"+a+"/send", `{"text":"#slow#","client_request_id":"busy1","mode":"queue"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(a); return st.ActiveRun != "" })
	f.push("msg_1", "request", "")
	engineWait(t, func() bool { return p.Status().Held == "busy" })
	if st := turn(a, "mbx-msg_1-0"); st != "" {
		t.Fatalf("woken while busy: %s", st)
	}
	engineWait(t, func() bool { return turn(a, "mbx-msg_1-0") == ledger.TurnCompleted })
	if st := turn(b, "mbx-msg_1-0"); st != "" {
		t.Fatalf("the sibling session got the wake: %s", st)
	}
	if st := turn(a, "busy1"); st != ledger.TurnCompleted {
		t.Fatalf("busy turn %s", st)
	}

	// Stopped: mail holds (no restart); a wake by the operator delivers it.
	if code, v := e.do("POST", "/sessions/"+a+"/stop", `{}`); code != 200 {
		t.Fatalf("stop: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(a); return st.PID == 0 })
	f.push("msg_2", "request", "")
	engineWait(t, func() bool { return p.Status().Held == "paused" })
	time.Sleep(200 * time.Millisecond)
	if st, _ := e.h.Status(a); st.PID != 0 || turn(a, "mbx-msg_2-0") != "" {
		t.Fatalf("mail restarted a stopped session: pid %d turn %s", st.PID, turn(a, "mbx-msg_2-0"))
	}
	if code, v := e.do("POST", "/sessions/"+a+"/wake", `{}`); code != 200 {
		t.Fatalf("wake: %d %v", code, v)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && turn(a, "mbx-msg_2-0") != ledger.TurnCompleted {
		time.Sleep(50 * time.Millisecond)
	}
	if turn(a, "mbx-msg_2-0") != ledger.TurnCompleted {
		st, _ := e.h.Status(a)
		t.Fatalf("after wake: pump %+v; session %s pid %d paused %v maint %v hold %v run %q turn %q", p.Status(), st.State, st.PID, st.QueuePaused, st.MaintenanceQueuePaused, st.HoldStart, st.ActiveRun, turn(a, "mbx-msg_2-0"))
	}

	// Closing: the pump stops for a session that is closing.
	if code, v := e.do("POST", "/sessions/"+a+"/close", `{"when":"idle"}`); code != 202 && code != 200 {
		t.Fatalf("close: %d %v", code, v)
	}
	engineWait(t, func() bool { return e.h.MailTarget().State(a) == mailbox.Gone })
}

type stubReadiness map[string]Capability

func (s stubReadiness) Readiness(string) map[string]Capability { return s }

// The readiness matrix (CW-20261218-0056): rows from runtime probes, read and post left to Ops with the
// session's token id as evidence, runtime_ready over the requested capabilities only.
func TestReadinessMatrix(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, r := e.do("POST", "/sessions", `{`+workerRuntime+`,"context":{"capabilities":"inbox,wake,read","instance_handle":"a1"}}`)
	id := r["id"].(string)
	code, v := e.do("GET", "/sessions/"+id+"/readiness", "")
	if code != 200 || v["runtime_ready"] != false || v["instance_handle"] != "a1" {
		t.Fatalf("unconfigured: %d %v", code, v)
	}
	caps := v["capabilities"].(map[string]any)
	if caps["inbox"].(map[string]any)["reason"] != "messaging_not_configured" || caps["read"].(map[string]any)["owner"] != "ops" || caps["read"].(map[string]any)["ok"] != nil {
		t.Fatalf("rows %v", caps)
	}
	yes, no := true, false
	e.h.SetReadinessSource(stubReadiness{
		"inbox":   {OK: &yes, Owner: "tether", Evidence: "whoami"},
		"wake":    {OK: &yes, Owner: "tether", Evidence: "alerts"},
		"receipt": {OK: &no, Owner: "tether", Reason: "agent_tool_missing"},
		"reply":   {OK: &no, Owner: "tether", Reason: "agent_tool_missing"},
	})
	// Requested inbox, wake (proven) and read (Ops's): runtime ready; receipt was not asked for.
	if _, v := e.do("GET", "/sessions/"+id+"/readiness", ""); v["runtime_ready"] != true || len(v["missing"].([]any)) != 0 {
		t.Fatalf("ready: %v", v)
	}
	// All six requested (no capabilities context): receipt and reply are missing, with reasons.
	_, r2 := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	_, v2 := e.do("GET", "/sessions/"+r2["id"].(string)+"/readiness", "")
	if v2["runtime_ready"] != false || len(v2["missing"].([]any)) != 2 || !strings.Contains(v2["missing"].([]any)[0].(string), "agent_tool_missing") {
		t.Fatalf("partial: %v", v2)
	}
	if code, _ := e.do("GET", "/sessions/nope/readiness", ""); code != 404 {
		t.Fatalf("unknown session: %d", code)
	}
}

type stubAddressed struct{ stubReadiness }

func (stubAddressed) MessagingAddress(string) string { return "worker.a1@agent-system" }

// The Ops onboarding launch shape plus the runtime contract's keys (ten, eleven with the start's
// correlation_id) fits; more than MaxContextEntries is refused. Readiness echoes the discussion and the
// verified Messaging address.
func TestOnboardingContextFitsAndReadinessCarriesAddress(t *testing.T) {
	e := newEngineEnv(t, nil)
	ctx := `"context":{"workstream_id":"workstream:01MA32A9GH4FX9RCRH0NV9T1K1","job":"CW-20261218-0050","parent_correlation_id":"corr-parent",` +
		`"requesting_task":"CW-20261218-0053","boot_ref":"stg_0123","guide_ref":"stg_4567","discussion":"torque:CW-20261218-0050",` +
		`"instance_handle":"a1","capabilities":"inbox,wake,read,post"}`
	code, r := e.do("POST", "/sessions", `{`+workerRuntime+`,"start":false,`+ctx+`}`)
	if code != 201 && code != 200 {
		t.Fatalf("onboarding-shaped launch: %d %v", code, r)
	}
	id := r["id"].(string)
	if code, v := e.do("POST", "/sessions/"+id+"/start", `{"context":{"correlation_id":"corr-1"}}`); code != 200 && code != 202 {
		t.Fatalf("start with correlation: %d %v", code, v)
	}
	st, _ := e.h.Status(id)
	if len(st.LaunchContext) != 10 || st.LaunchContext["correlation_id"] != "corr-1" {
		t.Fatalf("context %v", st.LaunchContext)
	}
	e.h.SetReadinessSource(stubAddressed{stubReadiness{}})
	_, v := e.do("GET", "/sessions/"+id+"/readiness", "")
	if v["messaging_address"] != "worker.a1@agent-system" || v["discussion"] != "torque:CW-20261218-0050" || v["instance_handle"] != "a1" {
		t.Fatalf("readiness %v", v)
	}
	var b strings.Builder
	b.WriteString(`{` + workerRuntime + `,"context":{`)
	for i := range MaxContextEntries + 1 {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(`"k` + strconv.Itoa(i) + `":"v"`)
	}
	b.WriteString(`}}`)
	if code, v := e.do("POST", "/sessions", b.String()); code != 400 || !strings.Contains(fmt.Sprint(v["message"]), "at most 16") {
		t.Fatalf("17 entries: %d %v", code, v)
	}
}

// recordingTarget delegates to the engine and records which session each pointer went to.
type recordingTarget struct {
	mailbox.Target
	mu    sync.Mutex
	wakes []wakeRec
}

type wakeRec struct{ session, text, reqID string }

func (r *recordingTarget) Wake(ctx context.Context, id, text, reqID string) error {
	err := r.Target.Wake(ctx, id, text, reqID)
	if err == nil {
		r.mu.Lock()
		r.wakes = append(r.wakes, wakeRec{id, text, reqID})
		r.mu.Unlock()
	}
	return err
}

func (r *recordingTarget) ids(session string) (own map[string]bool, all []wakeRec) {
	r.mu.Lock()
	defer r.mu.Unlock()
	own = map[string]bool{}
	for _, w := range r.wakes {
		if w.session != session {
			continue
		}
		all = append(all, w)
		for _, f := range strings.Fields(strings.NewReplacer(",", " ", ".", " ").Replace(w.text)) {
			if strings.HasPrefix(f, "msg_") {
				own[f] = true
			}
		}
	}
	return own, all
}

// CW-20261218-0053 #32234: two concurrent instances of one seat, each on its own endpoint, receive only
// their own mail on one engine: every wake goes to its own session as a completed turn there and never
// on the sibling. Mail on A's endpoint scoped to B's session id wakes neither.
func TestTwoSameSeatInstancesReceiveOnlyTheirOwnMail(t *testing.T) {
	e := newEngineEnv(t, nil)
	ids := map[string]string{}
	fakes := map[string]*mailFake{}
	rec := &recordingTarget{Target: e.h.MailTarget()}
	for _, h := range []string{"a1", "b2"} {
		_, r := e.do("POST", "/sessions", `{`+workerRuntime+`,"context":{"instance_handle":"`+h+`"}}`)
		ids[h] = r["id"].(string)
		e.pid(ids[h])
	}
	for _, h := range []string{"a1", "b2"} {
		id := ids[h]
		f := newMailFake("worker." + h + "@agent-system")
		fakes[h] = f
		store, err := mailbox.OpenStore(filepath.Join(t.TempDir(), id+".json"))
		if err != nil {
			t.Fatal(err)
		}
		p, err := mailbox.New(mailbox.Config{Session: id, Scope: id, AcceptUnscoped: true, Batch: 30 * time.Millisecond,
			Tick: 15 * time.Millisecond, Store: store}, f, rec)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Stop)
	}
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(2)
		go func() { defer wg.Done(); fakes["a1"].push("msg_a"+strconv.Itoa(i), "request", "") }()
		go func() { defer wg.Done(); fakes["b2"].push("msg_b"+strconv.Itoa(i), "request", "") }()
	}
	wg.Wait()
	fakes["a1"].push("msg_x", "request", ids["b2"]) // on A's endpoint, scoped to B's session id
	engineWait(t, func() bool {
		a, _ := rec.ids(ids["a1"])
		b, _ := rec.ids(ids["b2"])
		return len(a) == 6 && len(b) == 6
	})
	time.Sleep(200 * time.Millisecond)
	for h, prefix := range map[string]string{"a1": "msg_a", "b2": "msg_b"} {
		own, wakes := rec.ids(ids[h])
		for id := range own {
			if !strings.HasPrefix(id, prefix) {
				t.Fatalf("%s was woken for %s", h, id)
			}
		}
		other := ids["b2"]
		if h == "b2" {
			other = ids["a1"]
		}
		for _, w := range wakes {
			engineWait(t, func() bool { tr, _ := e.h.TurnStatus(ids[h], w.reqID); return tr.State == ledger.TurnCompleted })
			if tr, ok := e.h.TurnStatus(other, w.reqID); ok && tr.State != "" {
				t.Fatalf("%s's wake %s is also a turn on the sibling (%s)", h, w.reqID, tr.State)
			}
		}
	}
}

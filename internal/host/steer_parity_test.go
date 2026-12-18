package host

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/ledger"
)

// Wake, nudge and steering parity (CW-20261218-0011): the launch API's controls against a running
// agent that advertised ACP steering.
func TestEngineSteerWakeNudgeParity(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	id := rc["id"].(string)
	e.pid(id)
	turnState := func(tid string) ledger.TurnState { tr, _ := e.h.TurnStatus(id, tid); return tr.State }

	if code, v := e.do("GET", "/sessions/"+id+"/capabilities", ""); code != 200 || v["controls"].(map[string]any)["steer"] != "supported" {
		t.Fatalf("capabilities: %d %v", code, v)
	}
	// Steer with nothing running is refused and opens no turn.
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"x","client_request_id":"s0","mode":"steer"}`); code != 409 || v["code"] != "no_active_run" {
		t.Fatalf("idle steer: %d %v", code, v)
	}
	if st := turnState("s0"); st != ledger.TurnRefused {
		t.Fatalf("idle steer recorded %q", st)
	}
	// Steer lands in the running turn; a retry is a duplicate.
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"hold-steer","client_request_id":"t1","mode":"queue"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.ActiveRun != "" })
	code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"check the tests too","client_request_id":"s1","mode":"steer"}`)
	if code != 202 || v["result"] != "steered" || v["turn_id"] != "s1" {
		t.Fatalf("steer: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"check the tests too","client_request_id":"s1","mode":"steer"}`); code != 202 || v["duplicate"] != true {
		t.Fatalf("steer retry: %d %v", code, v)
	}
	engineWait(t, func() bool { return turnState("t1") == ledger.TurnCompleted })
	if st := turnState("s1"); st != ledger.TurnCompleted {
		t.Fatalf("steer recorded %q", st)
	}
	// "now" to a busy agent is refused (Ops queue:false), never steered; a nudge queues with a receipt.
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"hold-steer","client_request_id":"t2","mode":"queue"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.ActiveRun != "" })
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"now please","client_request_id":"t3","mode":"now"}`); code != 409 || v["code"] != "run_active" {
		t.Fatalf("now while busy: %d %v", code, v)
	}
	code, v = e.do("POST", "/sessions/"+id+"/nudge", `{"text":"nudge","client_request_id":"n1"}`)
	if code != 202 || v["result"] != "queued" || v["turn_id"] != "n1" {
		t.Fatalf("nudge while busy: %d %v", code, v)
	}
	engineWait(t, func() bool { return turnState("n1") == ledger.TurnCompleted })
	// Wake starts a stopped session and is a no-op on a running one.
	if code, v := e.do("POST", "/sessions/"+id+"/stop", `{}`); code != 200 {
		t.Fatalf("stop: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.PID == 0 })
	if code, v := e.do("POST", "/sessions/"+id+"/wake", `{}`); code != 200 || v["result"] != "started" {
		t.Fatalf("wake: %d %v", code, v)
	}
	e.pid(id)
	if code, v := e.do("POST", "/sessions/"+id+"/wake", `{}`); code != 200 || v["result"] != "already_running" {
		t.Fatalf("second wake: %d %v", code, v)
	}
	// A queued send (Ops router, stall loop) to a stopped session is held with a receipt and never
	// restarts it on its own (v1: offline mail waits); wake delivers it.
	if code, v := e.do("POST", "/sessions/"+id+"/stop", `{}`); code != 200 {
		t.Fatalf("stop: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.PID == 0 })
	if code, v := e.do("POST", "/seats/worker/send", `{"text":"wake by mail","session":"`+id+`","queue":true,"client_request_id":"m1","sender":"ops-router"}`); code != 202 || v["result"] != "queued" {
		t.Fatalf("queued seat send to a stopped session: %d %v", code, v)
	}
	time.Sleep(600 * time.Millisecond) // a few drain ticks
	if st, _ := e.h.Status(id); st.PID != 0 || turnState("m1") != ledger.TurnQueued {
		t.Fatalf("a queued send restarted a stopped session: pid %d turn %s", st.PID, turnState("m1"))
	}
	if code, v := e.do("POST", "/sessions/"+id+"/wake", `{}`); code != 200 || v["result"] != "started" {
		t.Fatalf("wake: %d %v", code, v)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && turnState("m1") != ledger.TurnCompleted {
		time.Sleep(50 * time.Millisecond)
	}
	if tr, _ := e.h.TurnStatus(id, "m1"); tr.State != ledger.TurnCompleted {
		st, _ := e.h.Status(id)
		t.Fatalf("queued send to a stopped session: turn %+v; session state %s pid %d queue %d paused %v err %q", tr, st.State, st.PID, len(st.Queue), st.QueuePaused, st.LastError)
	}
}

// An agent that did not advertise steering: steer is reported unsupported and refused explicitly on the
// launch API and on /chat/v1 (send now), and the running turn is untouched.
func TestEngineSteerUnsupportedIsExplicit(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.do("POST", "/sessions", `{"runtime":{"adapter":"claude","label":"worker","env":{"SEATHOST_FAKE_ACP":"1","SEATHOST_FAKE_NO_STEER":"1"}}}`)
	id := rc["id"].(string)
	e.pid(id)
	engineWait(t, func() bool { st, _ := e.h.Status(id); return len(st.AgentInfo) > 0 })
	if _, v := e.do("GET", "/sessions/"+id+"/capabilities", ""); !strings.HasPrefix(fmt.Sprint(v["controls"].(map[string]any)["steer"]), "unsupported") {
		t.Fatalf("capabilities: %v", v)
	}
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"hold-steer","client_request_id":"t1","mode":"queue"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.ActiveRun != "" })
	code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"steer me","client_request_id":"s1","mode":"steer"}`)
	if code != 409 || v["code"] != "unsupported" || v["result"] != "unsupported" {
		t.Fatalf("steer: %d %v", code, v)
	}
	if tr, _ := e.h.TurnStatus(id, "s1"); tr.State != ledger.TurnRefused {
		t.Fatalf("refused steer recorded %q", tr.State)
	}
	// /chat/v1 send now: 409 steer_unsupported, not a silent "busy".
	ctx := context.Background()
	st, _ := e.h.Status(id)
	conv := st.ConversationID
	if v, err := e.h.svc.Conversation(ctx, conv); err != nil || v.Capabilities.Steer {
		t.Fatalf("chat capabilities %+v, %v: steer must not be offered", v.Capabilities, err)
	}
	att, _, err := e.h.svc.Attach(ctx, conv, chat.RoleController, chat.StreamDeltas)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.h.svc.AcquireLease(ctx, conv, att.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.h.svc.SteerAs(ctx, conv, chat.Submission{Attachment: att.ID, Text: "now"}); !errors.Is(err, chat.ErrSteerUnsupported) {
		t.Fatalf("chat send now to a non-steering agent: %v, want ErrSteerUnsupported", err)
	}
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "t1"); return tr.State == ledger.TurnCompleted })
}

// Before an agent has ever started, steer is offered by what its adapter is known to do: claude-agent-acp
// and codex-acp serve ACP steering; an unknown adapter is not assumed to.
func TestEngineSteerOfferedBeforeStart(t *testing.T) {
	e := newEngineEnv(t, func(c *Config) {
		c.Adapters["codex"] = []string{os.Args[0], "-test.run=^$"}
		c.Adapters["plain"] = []string{os.Args[0], "-test.run=^$"}
	})
	for adapter, want := range map[string]string{"claude": "supported", "codex": "supported", "plain": "unsupported"} {
		code, rc := e.do("POST", "/sessions", `{"start":false,"runtime":{"adapter":"`+adapter+`","label":"w`+adapter+`"}}`)
		if code != 200 {
			t.Fatalf("%s prepared launch: %d %v", adapter, code, rc)
		}
		got := fmt.Sprint(rc["controls"].(map[string]any)["steer"])
		if !strings.HasPrefix(got, want) || (want == "supported" && got != "supported") {
			t.Fatalf("%s: steer %q before start, want %s", adapter, got, want)
		}
	}
}

// A shim socket path over the unix limit fails with a clear reason instead of a 15 s wait and "<nil>".
func TestShimSocketPathTooLong(t *testing.T) {
	boot := t.TempDir()
	writeSeat(t, boot, "a", "concurrent")
	long := filepath.Join(t.TempDir(), strings.Repeat("s", 120))
	l := startHost(t, boot, t.TempDir(), long)
	defer l.stop()
	st, err := l.h.OpenSession(context.Background(), "a")
	if err == nil {
		engineWait(t, func() bool { s, _ := l.h.Status(st.ID); return s.LastError != "" })
		s, _ := l.h.Status(st.ID)
		err = errors.New(s.LastError)
	}
	if err == nil || !strings.Contains(err.Error(), "unix sockets allow") {
		t.Fatalf("got %v, want the socket path limit named", err)
	}
}

// SendMode is the one dispatch the launch API and the MCP tool share: now refuses a busy agent and never
// steers, queue holds, steer goes into the running turn, anything else is invalid.
func TestSendModeIsOneDispatch(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	id := rc["id"].(string)
	e.pid(id)
	ctx := context.Background()
	if _, err := e.h.SendMode(ctx, id, "x", "", "inject"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown mode: %v", err)
	}
	if _, err := e.h.SendMode(ctx, id, "steer me", "s0", "steer"); !errors.Is(err, ErrNoActiveRun) {
		t.Fatalf("idle steer: %v", err)
	}
	if _, err := e.h.SendMode(ctx, id, "hold-steer", "t1", ""); err != nil {
		t.Fatalf("default mode: %v", err)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.ActiveRun != "" })
	if _, err := e.h.SendMode(ctx, id, "now please", "t2", "now"); !errors.Is(err, chat.ErrBusy) {
		t.Fatalf("now while busy: %v, want ErrBusy", err)
	}
	if r, err := e.h.SendMode(ctx, id, "later", "q1", "queue"); err != nil || !r.Queued {
		t.Fatalf("queue while busy: %+v %v", r, err)
	}
	if r, err := e.h.SendMode(ctx, id, "steer me", "s1", "steer"); err != nil || r.TurnID != "s1" {
		t.Fatalf("steer: %+v %v", r, err)
	}
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "q1"); return tr.State == ledger.TurnCompleted })
	if _, err := e.h.SendMode(ctx, "no-such-session", "x", "", "now"); !errors.Is(err, chat.ErrNotFound) {
		t.Fatalf("unknown session: %v", err)
	}
}

package host

import (
	"os"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/ledger"
)

// CW-20261218-0049: a profile worker's actor close frees the slot without an operator. Ops asks Tether
// to close the session when idle; the close the worker makes runs inside its own final turn, so the
// archive waits for that turn to end.
func TestEngineCloseWhenIdle(t *testing.T) {
	e := newEngineEnv(t, nil)

	// Idle: closed at once; the launch replays as closed; the workspace (evidence) is kept.
	_, rc := e.do("POST", "/sessions", `{"launch_id":"close-idle-1",`+workerRuntime+`}`)
	idle := rc["id"].(string)
	e.pid(idle)
	if code, v := e.do("POST", "/sessions/"+idle+"/close", `{"when":"idle"}`); code != 200 || v["result"] != "closed" {
		t.Fatalf("idle close: %d %v", code, v)
	}
	st, _ := e.h.Status(idle)
	if !st.Archived || st.Workspace == nil {
		t.Fatalf("idle session archived=%v workspace=%v", st.Archived, st.Workspace)
	}
	if _, err := os.Stat(st.Workspace.Work); err != nil {
		t.Fatalf("workspace not retained: %v", err)
	}
	if code, v := e.do("POST", "/sessions", `{"launch_id":"close-idle-1",`+workerRuntime+`}`); code != 200 || v["id"] != idle || v["closed"] != true {
		t.Fatalf("same-key relaunch after close: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+idle+"/close", `{"when":"idle"}`); code != 200 || v["result"] != "closed" {
		t.Fatalf("repeat close: %d %v", code, v)
	}

	// Active run: marked closing (202), new input refused, archived once the turn ends.
	_, rc = e.do("POST", "/sessions", `{"launch_id":"close-idle-2",`+workerRuntime+`}`)
	busy := rc["id"].(string)
	e.pid(busy)
	// An unrelated session on the same host must be untouched.
	_, rc = e.do("POST", "/sessions", `{"launch_id":"close-idle-3",`+workerRuntime+`}`)
	other := rc["id"].(string)
	e.pid(other)
	if code, v := e.do("POST", "/sessions/"+busy+"/send", `{"text":"hold-steer","client_request_id":"final"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(busy); return st.ActiveRun != "" })
	began := time.Now()
	if code, v := e.do("POST", "/sessions/"+busy+"/close", `{"when":"idle"}`); code != 202 || v["result"] != "closing" {
		t.Fatalf("close during the final turn: %d %v", code, v)
	}
	if st, _ := e.h.Status(busy); st.Archived || st.CloseRequested == nil {
		t.Fatalf("closing session: archived=%v close_requested=%v", st.Archived, st.CloseRequested)
	}
	if code, v := e.do("POST", "/sessions/"+busy+"/send", `{"text":"more work","client_request_id":"late"}`); code != 409 || v["code"] != "session_closing" {
		t.Fatalf("send while closing: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+busy+"/send", `{"text":"steer","client_request_id":"late-steer","mode":"steer"}`); code != 409 || v["code"] != "session_closing" {
		t.Fatalf("steer while closing: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(busy); return st.Archived })
	if tr, _ := e.h.TurnStatus(busy, "final"); tr.State != ledger.TurnCompleted {
		t.Fatalf("the final turn was cut off: %s", tr.State)
	}
	t.Logf("archived %v after the close request (the fake's turn runs up to 5 s)", time.Since(began).Round(time.Millisecond))
	if st, _ := e.h.Status(other); st.Archived || st.CloseRequested != nil || st.PID == 0 {
		t.Fatalf("unrelated session touched: archived=%v close=%v pid=%d", st.Archived, st.CloseRequested, st.PID)
	}

	// Queued input refuses the close; nothing changes.
	if code, v := e.do("POST", "/sessions/"+other+"/send", `{"text":"hold-steer","client_request_id":"o1"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(other); return st.ActiveRun != "" })
	if code, v := e.do("POST", "/sessions/"+other+"/send", `{"text":"queued","client_request_id":"o2","mode":"queue"}`); code != 202 || v["result"] != "queued" {
		t.Fatalf("queue: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+other+"/close", `{"when":"idle"}`); code != 409 || v["code"] != "queued_input" {
		t.Fatalf("close with queued input: %d %v", code, v)
	}
	if st, _ := e.h.Status(other); st.CloseRequested != nil || st.Archived {
		t.Fatal("a refused close changed the session")
	}
	if code, _ := e.do("POST", "/sessions/"+other+"/close", `{}`); code != 400 {
		t.Fatalf("close without when: %d", code)
	}
}

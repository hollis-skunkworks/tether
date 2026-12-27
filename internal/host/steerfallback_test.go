package host

import (
	"testing"

	"github.com/hollis-skunkworks/tether/internal/ledger"
)

// An agent without ACP steering (agy): mode steer with a fallback queues, or interrupts the active turn
// and delivers the text next, instead of refusing. Without a fallback it is still refused explicitly.
func TestSteerFallbackForAgentWithoutSteering(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.do("POST", "/sessions", `{"runtime":{"adapter":"claude","label":"worker","env":{"SEATHOST_FAKE_ACP":"1","SEATHOST_FAKE_NO_STEER":"1"}}}`)
	id := rc["id"].(string)
	e.pid(id)
	engineWait(t, func() bool { st, _ := e.h.Status(id); return len(st.AgentInfo) > 0 })

	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"x","fallback":"queue"}`); code != 400 {
		t.Fatalf("fallback without mode steer: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"x","mode":"steer","fallback":"later"}`); code != 400 {
		t.Fatalf("unknown fallback: %d %v", code, v)
	}
	// Idle agent: a steer with a fallback is simply the next turn.
	code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"hello","client_request_id":"idle1","mode":"steer","fallback":"queue"}`)
	if code != 202 || v["fallback"] != "send" || v["result"] != "delivered" {
		t.Fatalf("idle steer with fallback: %d %v", code, v)
	}
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "idle1"); return tr.State == ledger.TurnCompleted })

	// Busy with a turn that only ends when cancelled.
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"long","client_request_id":"t1"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.ActiveRun != "" })
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"steer me","client_request_id":"s0","mode":"steer"}`); code != 409 || v["code"] != "unsupported" {
		t.Fatalf("steer without fallback: %d %v", code, v)
	}
	code, v = e.do("POST", "/sessions/"+id+"/send", `{"text":"after the turn","client_request_id":"q1","mode":"steer","fallback":"queue"}`)
	if code != 202 || v["result"] != "queued" || v["fallback"] != "queue" {
		t.Fatalf("steer fallback queue: %d %v", code, v)
	}
	if st, _ := e.h.Status(id); st.ActiveRun == "" {
		t.Fatal("fallback queue must not end the active turn")
	}
	// Interrupt: goes ahead of q1, and the active turn is cancelled.
	code, v = e.do("POST", "/sessions/"+id+"/send", `{"text":"urgent","client_request_id":"i1","mode":"steer","fallback":"interrupt"}`)
	if code != 202 || v["result"] != "queued" || v["fallback"] != "interrupt" {
		t.Fatalf("steer fallback interrupt: %d %v", code, v)
	}
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "i1"); return tr.State == ledger.TurnCompleted })
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "q1"); return tr.State == ledger.TurnCompleted })
	i1, _ := e.h.TurnStatus(id, "i1")
	q1, _ := e.h.TurnStatus(id, "q1")
	if i1.RunID == "" || q1.RunID == "" || i1.RunID == q1.RunID {
		t.Fatalf("runs i1 %q q1 %q", i1.RunID, q1.RunID)
	}
	if t1, _ := e.h.TurnStatus(id, "t1"); t1.State == ledger.TurnRefused {
		t.Fatalf("interrupted turn: %+v", t1)
	}
}

func TestQueueFirstMovesItemToFront(t *testing.T) {
	s := &session{h: &Host{}, rec: Record{Queue: []QueuedTurn{{ID: "a"}, {ID: "b"}, {ID: "c"}}}}
	s.h.closed.Store(true) // persist is a no-op
	s.queueFirst("c")
	got := ""
	for _, q := range s.rec.Queue {
		got += q.ID
	}
	if got != "cab" {
		t.Fatalf("queue order %q, want cab", got)
	}
}

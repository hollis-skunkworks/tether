package host

import (
	"strings"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/ledger"
)

// Two-phase launch (pilot CW-20261218-0014 gap 2): a launcher prepares a session with its first turn,
// registers the launch's own correlation, then starts it with that correlation as context. The agent
// sees its own correlation and the parent's, and the first turn runs only after start.
func TestEnginePreparedLaunchBindsContextAtStart(t *testing.T) {
	e := newEngineEnv(t, nil)
	code, rc := e.do("POST", "/sessions", `{"launch_id":"bind-1","start":false,"context":{"parent_correlation_id":"correlation:parent","workstream_id":"ws:1"},`+
		`"first_turn":{"text":"hello","client_request_id":"bind-1"},`+workerRuntime+`}`)
	if code != 200 {
		t.Fatalf("prepared launch with a first turn: %d %v", code, rc)
	}
	id := rc["id"].(string)
	if ft, _ := rc["first_turn"].(map[string]any); ft == nil || ft["state"] != "queued" {
		t.Fatalf("first turn before start: %v", rc["first_turn"])
	}
	time.Sleep(400 * time.Millisecond) // a few drain ticks: nothing may start it
	if st, _ := e.h.Status(id); st.PID != 0 {
		t.Fatal("a prepared session started before POST start")
	}
	// A retried launch replays and does not queue the first turn again.
	if code, v := e.do("POST", "/sessions", `{"launch_id":"bind-1","start":false,"context":{"parent_correlation_id":"correlation:parent","workstream_id":"ws:1"},`+
		`"first_turn":{"text":"hello","client_request_id":"bind-1"},`+workerRuntime+`}`); code != 200 || v["replayed"] != true {
		t.Fatalf("retried prepared launch: %d %v", code, v)
	}
	if st, _ := e.h.Status(id); len(st.Queue) != 1 {
		t.Fatalf("queue after a retried launch: %d items", len(st.Queue))
	}
	// A conflicting value for a key set at launch is refused and nothing starts.
	if code, v := e.do("POST", "/sessions/"+id+"/start", `{"context":{"workstream_id":"ws:other"}}`); code != 409 || v["code"] != "context_conflict" {
		t.Fatalf("conflicting start context: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+id+"/start", `{"context":{"Bad-Key":"x"}}`); code != 400 {
		t.Fatalf("invalid start context: %d %v", code, v)
	}
	if st, _ := e.h.Status(id); st.PID != 0 {
		t.Fatal("a refused start started the session")
	}
	if code, v := e.do("POST", "/sessions/"+id+"/start", `{"context":{"correlation_id":"correlation:own"}}`); code != 200 {
		t.Fatalf("start with context: %d %v", code, v)
	}
	env := procEnv(t, e.pid(id))
	for _, want := range []string{"TETHER_CORRELATION_ID=correlation:own", "TETHER_PARENT_CORRELATION_ID=correlation:parent", "TETHER_WORKSTREAM_ID=ws:1", "TETHER_LAUNCH_ID=bind-1"} {
		if !strings.Contains(env, want+"\x00") {
			t.Fatalf("agent env lacks %s", want)
		}
	}
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "bind-1"); return tr.State == ledger.TurnCompleted })
	// A retried start with the same context is a no-op; a change after start is refused.
	if code, v := e.do("POST", "/sessions/"+id+"/start", `{"context":{"correlation_id":"correlation:own"}}`); code != 200 {
		t.Fatalf("retried start: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+id+"/start", `{"context":{"job":"late"}}`); code != 409 || v["code"] != "context_conflict" {
		t.Fatalf("context after start: %d %v", code, v)
	}
	if st, _ := e.h.Status(id); st.LaunchContext["correlation_id"] != "correlation:own" || st.LaunchContext["job"] != "" {
		t.Fatalf("recorded context %v", st.LaunchContext)
	}
	// Presence finds the session by its own correlation.
	if code, v := e.do("GET", "/sessions?correlation_id=correlation:own", ""); code != 200 || len(v["sessions"].([]any)) != 1 {
		t.Fatalf("presence by own correlation: %d %v", code, v)
	}
}

// Stamping contract (realignment B2): the engine's launch context {workstream_id, correlation_id, task_id,
// role, consumer} reaches the agent as TETHER_* and a presence list can be narrowed by task and role.
func TestLaunchContextStampsEnvAndFilters(t *testing.T) {
	e := newEngineEnv(t, nil)
	code, rc := e.do("POST", "/sessions", `{"launch_id":"stamp-1","context":{"workstream_id":"ws:b2","correlation_id":"corr:b2","task_id":"CW-1","role":"worker","consumer":"tachyon"},`+workerRuntime+`}`)
	if code != 200 {
		t.Fatalf("launch with stamp context: %d %v", code, rc)
	}
	id := rc["id"].(string)
	env := procEnv(t, e.pid(id))
	for _, want := range []string{"TETHER_WORKSTREAM_ID=ws:b2", "TETHER_CORRELATION_ID=corr:b2", "TETHER_TASK_ID=CW-1", "TETHER_ROLE=worker", "TETHER_CONSUMER=tachyon", "TETHER_SESSION_ID=" + id} {
		if !strings.Contains(env, want+"\x00") {
			t.Fatalf("agent env lacks %s", want)
		}
	}
	if code, v := e.do("GET", "/sessions/"+id, ""); code != 200 {
		t.Fatalf("session get: %d %v", code, v)
	} else if c, _ := v["context"].(map[string]any); c["task_id"] != "CW-1" || c["role"] != "worker" {
		t.Fatalf("session context %v", v["context"])
	}
	for q, n := range map[string]int{"task_id=CW-1": 1, "task_id=CW-2": 0, "role=worker": 1, "role=reviewer": 0, "workstream_id=ws:b2&task_id=CW-1&role=worker": 1} {
		if code, v := e.do("GET", "/sessions?"+q, ""); code != 200 || len(v["sessions"].([]any)) != n {
			t.Fatalf("GET /sessions?%s: %d %v (want %d)", q, code, v, n)
		}
	}
}

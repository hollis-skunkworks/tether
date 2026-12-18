package host

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/opslease"
)

// CW-20261218-0053 #32383: against a real engine, the Ops lease heartbeat renews only a session with a
// run in progress, with that session's own token, and stops once the run ends.
func TestOpsLeaseHeartbeatFollowsActiveRuns(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, ra := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	_, rb := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	a, b := ra["id"].(string), rb["id"].(string)
	e.pid(a)
	e.pid(b)
	var mu sync.Mutex
	var beats []string
	ops := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m struct {
			ID     *int   `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&m)
		if m.ID == nil {
			w.WriteHeader(202)
			return
		}
		if m.Method == "tools/call" {
			mu.Lock()
			beats = append(beats, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
			mu.Unlock()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": *m.ID, "result": map[string]any{"content": []any{}}})
	}))
	defer ops.Close()
	dir := t.TempDir()
	for _, id := range []string{a, b} {
		_ = os.WriteFile(filepath.Join(dir, id), []byte("tok-"+id), 0o600)
	}
	active := func() []string {
		var out []string
		for _, st := range e.h.LiveSessions() {
			if st.ActiveRun != "" {
				out = append(out, st.ID)
			}
		}
		return out
	}
	hb, err := opslease.New(opslease.Config{URL: ops.URL, Active: active, TokenFile: func(id string) string { return filepath.Join(dir, id) }})
	if err != nil {
		t.Fatal(err)
	}
	hb.Tick(context.Background()) // both idle: nothing renewed
	if code, v := e.do("POST", "/sessions/"+a+"/send", `{"text":"#slow#","client_request_id":"slow1","mode":"queue"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(a); return st.ActiveRun != "" })
	hb.Tick(context.Background())
	engineWait(t, func() bool { st, _ := e.h.Status(a); return st.ActiveRun == "" })
	time.Sleep(50 * time.Millisecond)
	hb.Tick(context.Background()) // idle again: nothing renewed
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(beats, ",") != "tok-"+a {
		t.Fatalf("beats %v, want only tok-%s while its run was active", beats, a)
	}
	if r, ok := hb.Last(a); !ok || !r.OK {
		t.Fatalf("last %+v", r)
	}
}

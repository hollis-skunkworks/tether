package closesignal

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type fakeOps struct {
	mu     sync.Mutex
	calls  []map[string]any
	auth   string
	actor  string
	status int // 0 = 200
	reply  string
}

func (f *fakeOps) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	raw, _ := io.ReadAll(r.Body)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	f.auth, f.actor = r.Header.Get("Authorization"), r.Header.Get("X-Actor")
	f.calls = append(f.calls, m["params"].(map[string]any))
	if f.status != 0 {
		w.WriteHeader(f.status)
		return
	}
	reply := f.reply
	if reply == "" {
		reply = `{"jsonrpc":"2.0","id":1,"result":{"content":[]}}`
	}
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, "event: message\ndata: "+reply+"\n\n")
}

func setup(t *testing.T, f *fakeOps) (*Consumer, string) {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	tok := filepath.Join(dir, "tok")
	if err := os.WriteFile(tok, []byte("secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	spool := filepath.Join(dir, "spool")
	return New(Config{URL: srv.URL, TokenFile: tok, Actor: "msg://service/tether/h1", SpoolDir: spool, Attempts: 3, Backoff: time.Millisecond}), spool
}

func spooled(t *testing.T, dir string) int {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	return len(files)
}

func TestExitIsDeliveredWithItsFacts(t *testing.T) {
	f := &fakeOps{}
	c, spool := setup(t, f)
	start := time.Date(2026, 12, 17, 1, 2, 3, 0, time.UTC)
	if err := c.Handle(context.Background(), Event{Session: "s1", Kind: Kill, StartedAt: start, LastStatus: "signal: killed", TranscriptRef: "tether:h1/s1"}); err != nil {
		t.Fatal(err)
	}
	p := f.calls[0]
	a := p["arguments"].(map[string]any)
	if p["name"] != "session_close_system" || a["session"] != "s1" || a["reason"] != "kill" || a["last_status"] != "signal: killed" || a["transcript_ref"] != "tether:h1/s1" || a["started_at"] != "2026-12-17T01:02:03Z" {
		t.Fatal(p)
	}
	if f.auth != "Bearer secret" || f.actor != "msg://service/tether/h1" || spooled(t, spool) != 0 {
		t.Fatal(f.auth, f.actor, spooled(t, spool))
	}
}

func TestCompactionIsACheckpointAndDetachIsNeverReported(t *testing.T) {
	f := &fakeOps{}
	c, _ := setup(t, f)
	if err := c.Handle(context.Background(), Event{Session: "s1", Kind: Compaction, TranscriptRef: "ref", LastStatus: "x"}); err != nil {
		t.Fatal(err)
	}
	p := f.calls[0]
	a := p["arguments"].(map[string]any)
	if p["name"] != "session_checkpoint" || a["reason"] != nil || a["last_status"] != nil || a["transcript_ref"] != "ref" {
		t.Fatal(p)
	}
	if err := c.Handle(context.Background(), Event{Session: "s1", Kind: Detach}); err != nil || len(f.calls) != 1 {
		t.Fatal("detach was reported", f.calls)
	}
}

func TestUndeliveredEventSurvivesAndIsRetried(t *testing.T) {
	f := &fakeOps{status: 503}
	c, spool := setup(t, f)
	if err := c.Handle(context.Background(), Event{Session: "s1", Kind: Exit}); err == nil {
		t.Fatal("outage reported as delivered")
	}
	if len(f.calls) != 3 || spooled(t, spool) != 1 {
		t.Fatalf("attempts=%d spooled=%d", len(f.calls), spooled(t, spool))
	}
	// A new process (a new consumer on the same spool) delivers it once Ops is back.
	f.mu.Lock()
	f.status = 0
	f.mu.Unlock()
	c2 := New(c.cfg)
	c2.Drain(context.Background())
	if spooled(t, spool) != 0 || len(f.calls) != 4 {
		t.Fatalf("spooled=%d calls=%d", spooled(t, spool), len(f.calls))
	}
}

func TestRefusalIsNotRetriedAndIsKept(t *testing.T) {
	f := &fakeOps{reply: `{"jsonrpc":"2.0","id":1,"result":{"isError":true,"content":[]}}`}
	c, spool := setup(t, f)
	if err := c.Handle(context.Background(), Event{Session: "s1", Kind: Exit}); err == nil {
		t.Fatal("refusal accepted")
	}
	rejected, _ := filepath.Glob(filepath.Join(spool, "rejected", "*.json"))
	if len(f.calls) != 1 || spooled(t, spool) != 0 || len(rejected) != 1 {
		t.Fatal(len(f.calls), spooled(t, spool), rejected)
	}
}

func TestOffUnlessConfigured(t *testing.T) {
	f := &fakeOps{}
	srv := httptest.NewServer(f)
	defer srv.Close()
	for _, cfg := range []Config{{}, {URL: srv.URL}, {TokenFile: "x"}} {
		if err := New(cfg).Handle(context.Background(), Event{Session: "s", Kind: Exit}); err != nil || len(f.calls) != 0 {
			t.Fatal("signalled while unconfigured", cfg)
		}
	}
}

func TestSameEventHandledAgainIsOneSpoolEntry(t *testing.T) {
	f := &fakeOps{status: 503}
	c, spool := setup(t, f)
	e := Event{Session: "s1", Kind: Exit, StartedAt: time.Unix(5, 0)}
	for range 3 {
		_ = c.Handle(context.Background(), e)
	}
	if spooled(t, spool) != 1 {
		t.Fatal(spooled(t, spool))
	}
}

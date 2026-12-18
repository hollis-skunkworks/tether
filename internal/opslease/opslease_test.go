package opslease

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeOps is an Ops MCP endpoint: it records the bearer of each heartbeat and answers isError for
// tokens it treats as expired leases.
type fakeOps struct {
	mu      sync.Mutex
	beats   []string
	expired map[string]bool
	sse     bool
}

func (f *fakeOps) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var m struct {
		ID     *int   `json:"id"`
		Method string `json:"method"`
		Params struct {
			Name string `json:"name"`
		} `json:"params"`
	}
	_ = json.NewDecoder(r.Body).Decode(&m)
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if m.Method == "initialize" {
		w.Header().Set("Mcp-Session-Id", "mcp-1")
	} else if r.Header.Get("Mcp-Session-Id") != "mcp-1" {
		http.Error(w, "no session", 400)
		return
	}
	if m.ID == nil {
		w.WriteHeader(202)
		return
	}
	var result any = map[string]any{"protocolVersion": protocolVersion}
	if m.Method == "tools/call" {
		if m.Params.Name != "session_heartbeat" {
			http.Error(w, "wrong tool", 400)
			return
		}
		f.mu.Lock()
		f.beats = append(f.beats, tok)
		exp := f.expired[tok]
		f.mu.Unlock()
		if exp {
			result = map[string]any{"isError": true, "content": []any{map[string]any{"type": "text", "text": "lease_expired: call session_open again"}}}
		} else {
			result = map[string]any{"content": []any{map[string]any{"type": "text", "text": `{"renewed":true}`}}}
		}
	}
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": *m.ID, "result": result})
	if f.sse {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: message\ndata: %s\n\n", b)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func tokens(t *testing.T, vals map[string]string) func(string) string {
	dir := t.TempDir()
	for id, v := range vals {
		_ = os.WriteFile(filepath.Join(dir, id), []byte(v+"\n"), 0o600)
	}
	return func(id string) string { return filepath.Join(dir, id) }
}

// Only sessions with an active run are renewed, each with its own family's token; an expired lease is
// reported, not retried or re-opened; a missing token is reported.
func TestTickRenewsActiveSessionsWithTheirOwnToken(t *testing.T) {
	for _, sse := range []bool{false, true} {
		t.Run(fmt.Sprint("sse=", sse), func(t *testing.T) {
			f := &fakeOps{expired: map[string]bool{"tok-b": true}, sse: sse}
			srv := httptest.NewServer(f)
			defer srv.Close()
			active := []string{"a", "b", "c"}
			h, err := New(Config{URL: srv.URL, Active: func() []string { return active },
				TokenFile: tokens(t, map[string]string{"a": "tok-a", "b": "tok-b"})})
			if err != nil {
				t.Fatal(err)
			}
			h.Tick(context.Background())
			if strings.Join(f.beats, ",") != "tok-a,tok-b" {
				t.Fatalf("beats %v", f.beats)
			}
			if r, _ := h.Last("a"); !r.OK {
				t.Fatalf("a: %+v", r)
			}
			if r, _ := h.Last("b"); r.OK || !strings.Contains(r.Error, "lease_expired") {
				t.Fatalf("b (expired): %+v", r)
			}
			if r, _ := h.Last("c"); r.OK || !strings.Contains(r.Error, "ops token") {
				t.Fatalf("c (no token): %+v", r)
			}
			// An idle session is not renewed.
			active = nil
			h.Tick(context.Background())
			if len(f.beats) != 2 {
				t.Fatalf("idle sessions renewed: %v", f.beats)
			}
		})
	}
}

func TestRunBeatsOnTheInterval(t *testing.T) {
	f := &fakeOps{expired: map[string]bool{}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	h, _ := New(Config{URL: srv.URL, Interval: 30 * time.Millisecond, Active: func() []string { return []string{"a"} },
		TokenFile: tokens(t, map[string]string{"a": "tok-a"})})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	h.Run(ctx)
	f.mu.Lock()
	n := len(f.beats)
	f.mu.Unlock()
	if n < 3 {
		t.Fatalf("%d beats in 200ms at 30ms", n)
	}
}

func TestNewNeedsConfig(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("empty config accepted")
	}
}

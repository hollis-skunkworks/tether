package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/closesignal"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

func TestCloseEventMapping(t *testing.T) {
	start := time.Unix(10, 0)
	for _, c := range []struct {
		in   lifecycle.Event
		kind closesignal.Kind
		ok   bool
	}{
		{lifecycle.Event{Kind: lifecycle.Exited, Session: "s", Reason: lifecycle.ReasonExit}, closesignal.Exit, true},
		{lifecycle.Event{Kind: lifecycle.Exited, Session: "s", Reason: lifecycle.ReasonCrash}, closesignal.Exit, true},
		{lifecycle.Event{Kind: lifecycle.Exited, Session: "s", Reason: lifecycle.ReasonStop}, closesignal.Exit, true},
		{lifecycle.Event{Kind: lifecycle.Exited, Session: "s", Reason: lifecycle.ReasonCrash, Signal: "killed"}, closesignal.Kill, true},
		{lifecycle.Event{Kind: lifecycle.Exited, Session: "s", Reason: lifecycle.ReasonExpired}, closesignal.Expired, true},
		{lifecycle.Event{Kind: lifecycle.Exited, Session: "s", Reason: lifecycle.ReasonSupervisor}, closesignal.Supervisor, true},
		{lifecycle.Event{Kind: lifecycle.Closed, Session: "s", Actor: "owner"}, closesignal.Exit, true},
		{lifecycle.Event{Kind: lifecycle.Checkpoint, Session: "s", TranscriptRef: "ref"}, closesignal.Compaction, true},
		{lifecycle.Event{Kind: lifecycle.Checkpoint, Session: "s"}, "", false},
		{lifecycle.Event{Kind: lifecycle.Detached, Session: "s"}, closesignal.Detach, true},
		{lifecycle.Event{Kind: lifecycle.Reattached, Session: "s"}, "", false},
		{lifecycle.Event{Kind: lifecycle.Started, Session: "s"}, "", false},
		{lifecycle.Event{Kind: lifecycle.Exited}, "", false},
	} {
		c.in.Incarnation = start
		got, ok := closeEventFor(c.in)
		if ok != c.ok || (ok && (got.Kind != c.kind || !got.StartedAt.Equal(start) || (got.Kind != closesignal.Compaction && got.Kind != closesignal.Detach && got.LastStatus == ""))) {
			t.Fatalf("%+v -> %+v %v", c.in, got, ok)
		}
	}
}

func TestOpsCloseModuleIsOffUnlessFullyConfigured(t *testing.T) {
	bus := lifecycle.New(lifecycle.Options{})
	defer bus.Close(time.Second)
	for _, c := range []struct {
		name string
		cfg  map[string]any
		err  bool
	}{
		{"absent", nil, false},
		{"empty", map[string]any{"ops_close": map[string]any{}}, false},
		{"url only", map[string]any{"ops_close": map[string]any{"url": "http://x"}}, true},
		{"token only", map[string]any{"ops_close": map[string]any{"token_file": "/t"}}, true},
		{"unknown field", map[string]any{"ops_close": map[string]any{"urll": "x"}}, true},
		{"full", map[string]any{"ops_close": map[string]any{"url": "http://127.0.0.1:1/mcp", "token_file": "/nonexistent"}}, false},
	} {
		err := startOpsClose(&module.App{Config: c.cfg}, bus)
		if (err != nil) != c.err {
			t.Fatalf("%s: %v", c.name, err)
		}
	}
}

func TestClosedIsReportedOnlyWhenNoExitCoveredTheIncarnation(t *testing.T) {
	var got []closesignal.Event
	srv := newOpsStub(t, &got)
	sub := &opsCloseSubscriber{c: closesignal.New(srv), exited: map[string]bool{}}
	inc := time.Unix(100, 0)
	ctx := context.Background()
	// Exit then archive of the same incarnation: one signal.
	_ = sub.Handle(ctx, lifecycle.Event{Kind: lifecycle.Exited, Session: "a", Incarnation: inc, Reason: lifecycle.ReasonStop})
	_ = sub.Handle(ctx, lifecycle.Event{Kind: lifecycle.Closed, Session: "a", Incarnation: inc, Actor: "owner"})
	// Archiving a stopped session whose exit was never handled in this process: one signal.
	_ = sub.Handle(ctx, lifecycle.Event{Kind: lifecycle.Closed, Session: "b", Incarnation: inc, Actor: "owner"})
	// A detach is dropped, a new incarnation's exit is its own signal.
	_ = sub.Handle(ctx, lifecycle.Event{Kind: lifecycle.Detached, Session: "a", Incarnation: inc})
	_ = sub.Handle(ctx, lifecycle.Event{Kind: lifecycle.Exited, Session: "a", Incarnation: inc.Add(time.Hour), Reason: lifecycle.ReasonCrash})
	if len(got) != 3 || got[0].Session != "a" || got[1].Session != "b" || got[1].LastStatus != "closed by owner" || got[2].Session != "a" || !got[2].StartedAt.Equal(inc.Add(time.Hour)) {
		t.Fatalf("%+v", got)
	}
}

func newOpsStub(t *testing.T, got *[]closesignal.Event) closesignal.Config {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m struct {
			Params struct {
				Arguments map[string]any `json:"arguments"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&m)
		a := m.Params.Arguments
		ev := closesignal.Event{Session: a["session"].(string), LastStatus: fmt.Sprint(a["last_status"])}
		if ev.LastStatus == "<nil>" {
			ev.LastStatus = ""
		}
		if ts, err := time.Parse(time.RFC3339Nano, fmt.Sprint(a["started_at"])); err == nil {
			ev.StartedAt = ts
		}
		*got = append(*got, ev)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[]}}`))
	}))
	t.Cleanup(srv.Close)
	tok := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(tok, []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	return closesignal.Config{URL: srv.URL, TokenFile: tok, Attempts: 1}
}

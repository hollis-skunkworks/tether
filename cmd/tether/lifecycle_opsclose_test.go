package main

import (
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
		{lifecycle.Event{Kind: lifecycle.Closed, Session: "s", Actor: "owner"}, closesignal.Supervisor, true},
		{lifecycle.Event{Kind: lifecycle.Checkpoint, Session: "s", TranscriptRef: "ref"}, closesignal.Compaction, true},
		{lifecycle.Event{Kind: lifecycle.Checkpoint, Session: "s"}, "", false},
		{lifecycle.Event{Kind: lifecycle.Detached, Session: "s"}, "", false},
		{lifecycle.Event{Kind: lifecycle.Reattached, Session: "s"}, "", false},
		{lifecycle.Event{Kind: lifecycle.Started, Session: "s"}, "", false},
		{lifecycle.Event{Kind: lifecycle.Exited}, "", false},
	} {
		c.in.Incarnation = start
		got, ok := closeEventFor(c.in)
		if ok != c.ok || (ok && (got.Kind != c.kind || !got.StartedAt.Equal(start) || (got.Kind != closesignal.Compaction && got.LastStatus == ""))) {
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

package host

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
	"github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

func TestReplayHistoryReadsOriginalTextWithoutSessionEffects(t *testing.T) {
	h := testHost(t)
	log := streamhub.NewMemoryLog()
	defer func() { _ = log.Close() }()
	h.SetHistoryLog(log)
	ctx := context.Background()
	events := []chatstream.Event{
		{Verb: chatstream.VerbMessageStart, MessageID: "message", Role: "assistant"},
		{Verb: chatstream.VerbPartStart, PartID: "a", Kind: "text"},
		{Verb: chatstream.VerbPartDelta, PartID: "a", Text: "First"},
		{Verb: chatstream.VerbPartEnd, PartID: "a", Final: json.RawMessage(`{"text":"First"}`)},
		{Verb: chatstream.VerbPartStart, PartID: "thought", Kind: "reasoning"},
		{Verb: chatstream.VerbPartDelta, PartID: "thought", Text: "private reasoning"},
		{Verb: chatstream.VerbPartEnd, PartID: "thought", Final: json.RawMessage(`{"text":"private reasoning"}`)},
		{Verb: chatstream.VerbPartStart, PartID: "b", Kind: "text"},
		{Verb: chatstream.VerbPartEnd, PartID: "b", Final: json.RawMessage(`{"text":" second"}`)},
		{Verb: chatstream.VerbMessageEnd, MessageID: "message"},
	}
	for _, ev := range events {
		ev.V = chatstream.SchemaVersion
		ev.RunID = "run-a"
		data, _ := json.Marshal(ev)
		if _, e := log.Append(ctx, "conversation", streamhub.Event{Name: string(ev.Verb), Data: data}); e != nil {
			t.Fatal(e)
		}
	}
	before, _ := log.Head(ctx, "conversation")
	text, e := h.pipeline.TextReader(ctx, "conversation", "message", nil)
	if e != nil || text != "First second" {
		t.Fatal(text, e)
	}
	after, _ := log.Head(ctx, "conversation")
	if before.Latest != after.Latest {
		t.Fatal("history read emitted events")
	}
	if _, e = h.pipeline.TextReader(ctx, "conversation", "missing", nil); e == nil {
		t.Fatal("missing text fabricated")
	}
	for _, ev := range events {
		ev.V = chatstream.SchemaVersion
		ev.RunID = "run-b"
		data, _ := json.Marshal(ev)
		if _, e := log.Append(ctx, "conversation", streamhub.Event{Name: string(ev.Verb), Data: data}); e != nil {
			t.Fatal(e)
		}
	}
	run := "run-a"
	text, e = h.pipeline.TextReader(ctx, "conversation", "message", &run)
	if e != nil || text != "First second" {
		t.Fatal("run-scoped text lookup failed", text, e)
	}
	if _, e = h.pipeline.TextReader(ctx, "conversation", "message", nil); e == nil {
		t.Fatal("ambiguous recovered text was accepted")
	}

	if len(h.sessions) != 0 {
		t.Fatal("history access touched a session")
	}
}
func TestEffectivePolicyReportsAskModeAndScopedExpiry(t *testing.T) {
	h := testHost(t)
	h.sessions["asked"] = newSession(h, Record{ID: "asked", Seat: "designer", Ask: true})
	h.sessions["auto"] = newSession(h, Record{ID: "auto", Seat: "designer"})
	b := h.pipeline.Policy()
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{}
	if _, e := h.pipeline.Update(context.Background(), sealHostPolicy(b)); e != nil {
		t.Fatal(e)
	}
	for _, id := range []string{"asked", "auto"} {
		w := httptest.NewRecorder()
		h.effectivePolicy(w, httptest.NewRequest(http.MethodGet, "/policy/effective?session="+id+"&native=Write&external=remote", nil))
		var out wire.PolicyEffective
		if e := json.Unmarshal(w.Body.Bytes(), &out); e != nil {
			t.Fatal(e)
		}
		if e := out.Validate(); e != nil {
			t.Fatal(e)
		}
		for _, tool := range out.Tools {
			if tool.Transport == "native" || tool.Transport == "external-mcp" {
				want := "advisory"
				if id == "asked" {
					want = "denied-on-ask"
				}
				if tool.Status != want || tool.Allowed {
					t.Fatal(tool)
				}
			}
		}
	}
}

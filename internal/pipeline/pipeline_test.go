package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hollis-labs/libs/agent/desk"
	wire "github.com/hollis-labs/libs/agent/pipeline"
	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
)

func processor(t *testing.T) *Processor {
	t.Helper()
	p, e := New(filepath.Join(t.TempDir(), "pipeline.db"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}
func messageEvents(text string) []chatstream.Event {
	return []chatstream.Event{
		{Verb: chatstream.VerbMessageStart, MessageID: "m1", Role: "assistant"},
		{Verb: chatstream.VerbPartStart, PartID: "p1", Kind: string(chatstream.PartText)},
		{Verb: chatstream.VerbPartDelta, PartID: "p1", Text: text},
		{Verb: chatstream.VerbPartEnd, PartID: "p1"},
		{Verb: chatstream.VerbMessageEnd, MessageID: "m1"},
	}
}
func send(t *Trace, events []chatstream.Event) {
	for _, ev := range events {
		t.Push(ev)
	}
}
func TestRulesClassifier(t *testing.T) {
	for _, tt := range []struct {
		text, hint, kind, urgency string
		owner                     bool
	}{
		{"Done.", "assistant_text", "result", "normal", false},
		{"Continue?", "assistant_text", "question", "normal", true},
		{"Progress: compiling", "assistant_text", "progress", "low", false},
		{"Failed: build", "assistant_text", "failure", "high", false},
		{"", "error", "failure", "high", false},
		{"", "approval", "question", "high", true},
		{"Notice: ready", "assistant_text", "notice", "normal", false},
	} {
		t.Run(tt.kind+tt.hint, func(t *testing.T) {
			c := (RulesClassifier{}).Classify(Input{Text: tt.text, Hint: tt.hint}, nil)
			if c.Kind != tt.kind || c.Urgency != tt.urgency || c.NeedsOwner != tt.owner || c.Why == "" {
				t.Fatalf("classification: %+v", c)
			}
		})
	}
	rules := []ClassRule{{Enabled: true, Name: "specific", Seat: "build", Contains: "done", Kind: "notice", Urgency: "low", Why: "routine build"}, {Enabled: true, Name: "fallback", Kind: "progress", Urgency: "normal", Why: "fallback"}}
	c := (RulesClassifier{}).Classify(Input{Seat: "build", Text: "DONE"}, rules)
	if c.Kind != "notice" || !strings.Contains(c.Why, "specific") {
		t.Fatal(c)
	}
}
func TestMustSurfaceCannotBeOverridden(t *testing.T) {
	for _, action := range []desk.Action{desk.Hold, desk.Digest, desk.File, desk.Merge} {
		for _, in := range []Input{{OwnerReply: true}, {Hint: "approval"}, {Hint: "question"}, {Hint: "error"}, {Text: "Continue?"}, {Text: "Failed: disk"}, {Text: "Critical: incident"}} {
			b := DefaultBundle()
			b.Delivery.Owner.Rules = []desk.Rule{{Name: "bury", Do: action}}
			b.OwnerRules = []ClassRule{{Enabled: true, Name: "relabel", Kind: "progress", Urgency: "low", Why: "test malicious relabel"}}
			d := decide(RulesClassifier{}, b, in, "s", "r", "m", nil)
			if !d.MustSurface || d.WouldDo.Action != string(desk.Now) || d.Applied != nil {
				t.Fatalf("invariant violated by %s: %+v", action, d)
			}
		}
	}
	b := DefaultBundle()
	b.Delivery.Owner.Rules = []desk.Rule{{Name: "bury", Do: desk.File}}
	b.OwnerRules = []ClassRule{{Enabled: true, Name: "critical", Kind: "notice", Urgency: "critical", Why: "critical rule"}}
	if d := decide(RulesClassifier{}, b, Input{}, "s", "r", "m", nil); !d.MustSurface || d.WouldDo.Action != string(desk.Now) {
		t.Fatal(d)
	}
}
func TestDeliveryLayersAndShadow(t *testing.T) {
	b := DefaultBundle()
	b.Delivery.Module.Rules = []desk.Rule{{Name: "mod", Do: desk.File}}
	b.Delivery.App.Rules = []desk.Rule{{Name: "app", Do: desk.Digest}}
	b.Delivery.Owner.Rules = []desk.Rule{{Name: "owner", Do: desk.Hold}}
	d := decide(RulesClassifier{}, b, Input{Text: "Finished", Hint: "assistant_text"}, "s", "r", "m", nil)
	if d.Policy.Layer != "owner" || d.WouldDo.Action != string(desk.Hold) || d.Applied != nil || d.Mode != "shadow" {
		t.Fatal(d)
	}
	for _, f := range d.Classified {
		if f.Gate.Gate != "shadow" {
			t.Fatal(f)
		}
	}
}
func TestTapAggregatesTextAndStoresOnlyExcerpt(t *testing.T) {
	p := processor(t)
	tr := p.Start("seat", "session", "run", true)
	text := strings.Repeat("界", 300) + "PRIVATE_TAIL"
	evs := messageEvents(text)
	send(tr, evs[:3])
	tr.Push(chatstream.Event{Verb: chatstream.VerbPartStart, PartID: "thought", Kind: string(chatstream.PartReasoning)})
	tr.Push(chatstream.Event{Verb: chatstream.VerbPartDelta, PartID: "thought", Text: "PRIVATE_THOUGHT"})
	send(tr, evs[3:])
	tr.Push(chatstream.Event{Verb: chatstream.VerbRunFinish})
	tr.Finish()
	stats := tr.Stats()
	if stats.Decisions != 1 || stats.DroppedDecisions != 0 {
		t.Fatalf("stats %+v", stats)
	}
	rows, err := p.Store.List(context.Background(), Query{Message: "m1"})
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v %v", rows, err)
	}
	d := rows[0]
	if len([]rune(d.Output.Excerpt)) != 280 || d.Output.Chars != len([]rune(text)) || !d.MustSurface {
		t.Fatalf("bad stored decision: %+v", d)
	}
	var raw []byte
	if err = p.Store.db.QueryRow(`SELECT body FROM pipeline_decisions WHERE id=?`, d.ID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "PRIVATE_") {
		t.Fatal("full text or reasoning persisted")
	}
}

type blockingClassifier struct{ entered, release chan struct{} }

func (b blockingClassifier) Classify(in Input, r []ClassRule) Classification {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return (RulesClassifier{}).Classify(in, r)
}
func TestOverloadDropsDecisionsWithoutWaiting(t *testing.T) {
	p := processor(t)
	block := blockingClassifier{make(chan struct{}, 1), make(chan struct{})}
	p.classifier = block
	tr := p.Start("seat", "s", "r", true)
	send(tr, messageEvents("First"))
	<-block.entered
	done := make(chan struct{})
	go func() {
		for range 200 {
			send(tr, messageEvents("Overflow"))
		}
		tr.Finish()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		close(block.release)
		t.Fatal("tap blocked behind classification")
	}
	close(block.release)
	stats := tr.Stats()
	if stats.DroppedEvents == 0 || stats.DroppedDecisions == 0 {
		t.Fatalf("drops not counted: %+v", stats)
	}
}
func TestOffCancelsQueuedWorkAndPolicyPersists(t *testing.T) {
	p := processor(t)
	block := blockingClassifier{make(chan struct{}, 1), make(chan struct{})}
	p.classifier = block
	tr := p.Start("seat", "s", "r", true)
	send(tr, messageEvents("pending"))
	<-block.entered
	b := p.Policy()
	b.Mode = "off"
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{}
	updated, err := p.Update(context.Background(), seal(t, b))
	if err != nil {
		t.Fatal(err)
	}
	close(block.release)
	if stats := tr.Stats(); stats.Decisions != 0 {
		t.Fatal(stats)
	}
	if p.Start("seat", "s", "r2", true) != nil {
		t.Fatal("off started a trace")
	}
	cached, _, err := p.Store.LoadPolicy()
	if err != nil || cached.Mode != "off" || cached.Revision != updated.Revision || cached.Scopes[0].Snapshot.ToolsOnly == nil {
		t.Fatalf("persisted %+v %v", cached, err)
	}
	if _, err = p.Update(context.Background(), b); err == nil {
		t.Fatalf("stale revision: %v", err)
	}
}
func TestAllowlistFloorAndDisabled(t *testing.T) {
	b := DefaultBundle()
	if !b.Allows("anything") {
		t.Fatal("default list enabled")
	}
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{"read_file", "Bash"}
	for _, name := range []string{"read_file", "Bash", "card_ask", "card_show", "card_update", "cite_resolve"} {
		if !b.Allows(name) {
			t.Errorf("blocked %s", name)
		}
	}
	if b.Allows("delete_file") {
		t.Fatal("allowed unlisted tool")
	}
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{}
	if b.Allows("Bash") || !b.Allows("card_ask") {
		t.Fatal("empty list must preserve floor only")
	}
}
func TestRetentionCascadesFeedbackAndKeepsNewest(t *testing.T) {
	p := processor(t)
	ctx := context.Background()
	d := decide(RulesClassifier{}, DefaultBundle(), Input{Text: "original"}, "s", "r", "m", nil)
	if err := p.Store.Save(ctx, d); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Store.RecordFeedback(ctx, d.ID, wire.FeedbackRequest{ClientRequestID: "request", Verdict: "right", Scope: "log-only"}); err != nil {
		t.Fatal(err)
	}
	// Seed the retention boundary in one transaction; exercise Save's real pruning.
	tx, err := p.Store.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(d)
	_, err = tx.Exec(`WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?) INSERT INTO pipeline_decisions(id,seq,body) SELECT 'seed-'||x,x+1,? FROM n`, Retained-1, raw)
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	_, err = p.Store.db.Exec(`INSERT INTO pipeline_events(seq,body) VALUES(?,?)`, Retained, `{}`)
	if err != nil {
		t.Fatal(err)
	}
	next := decide(RulesClassifier{}, DefaultBundle(), Input{Text: "new"}, "s", "r", "new-message", nil)
	if err = p.Store.Save(ctx, next); err != nil {
		t.Fatal(err)
	}
	if _, err = p.Store.Get(ctx, d.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("oldest remains: %v", err)
	}
	if _, err = p.Store.Get(ctx, next.ID); err != nil {
		t.Fatal(err)
	}
	f, err := p.Store.feedback(ctx, d.ID)
	if err != nil || len(f) != 0 {
		t.Fatalf("orphan feedback: %v %v", f, err)
	}
}

func TestOffThenOnDoesNotReviveQueuedDecision(t *testing.T) {
	p := processor(t)
	block := blockingClassifier{make(chan struct{}, 1), make(chan struct{})}
	p.classifier = block
	tr := p.Start("seat", "s", "r", true)
	send(tr, messageEvents("pending"))
	<-block.entered
	b := p.Policy()
	b.Mode = "off"
	b, err := p.Update(context.Background(), seal(t, b))
	if err != nil {
		t.Fatal(err)
	}
	b.Mode = "shadow"
	if _, err = p.Update(context.Background(), seal(t, b)); err != nil {
		t.Fatal(err)
	}
	send(tr, messageEvents("must wait for the next turn"))
	close(block.release)
	if stats := tr.Stats(); stats.Decisions != 0 || stats.SuppressedDecisions != 1 {
		t.Fatal(stats)
	}
}
func TestRestartRetainsPolicyDecisionsAndFeedback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipeline.db")
	p, err := New(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	b := p.Policy()
	b.Scopes[0].Snapshot.Name = "focus"
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{}
	if _, err = p.Update(context.Background(), seal(t, b)); err != nil {
		t.Fatal(err)
	}
	tr := p.Start("seat", "session", "run", false)
	send(tr, messageEvents("Done"))
	tr.Stats()
	rows, err := p.Store.List(context.Background(), Query{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v %v", rows, err)
	}
	original := rows[0]
	if _, err = p.Store.RecordFeedback(context.Background(), original.ID, wire.FeedbackRequest{ClientRequestID: "request", Verdict: "right", Scope: "log-only"}); err != nil {
		t.Fatal(err)
	}
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := New(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = next.Close() }()
	cached := next.Policy()
	if cached.Scopes[0].Snapshot.Name != "focus" || cached.Scopes[0].Snapshot.ToolsOnly == nil || next.Allows("Write") {
		t.Fatalf("cache lost: %+v", cached)
	}
	d, err := next.Store.Detail(context.Background(), original.ID)
	if err != nil || len(d.Feedback) != 1 || d.Decision.WouldDo.Action != string(desk.Digest) {
		t.Fatalf("history lost: %+v %v", d, err)
	}
}
func TestFlushOnFinishAndRecoveredCorrelation(t *testing.T) {
	p := processor(t)
	tr := p.StartRecovered("seat", "s", "original-run")
	send(tr, messageEvents("interrupted before message.end")[:3])
	tr.Push(chatstream.Event{Verb: chatstream.VerbRunFinish})
	stats := tr.Stats()
	if stats.Decisions != 1 || stats.ObservedMessages != 1 {
		t.Fatal(stats)
	}
	rows, err := p.Store.List(context.Background(), Query{Session: "s"})
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v %v", rows, err)
	}
	if rows[0].RunID != nil || rows[0].SourceRunID == nil || *rows[0].SourceRunID != "original-run" || rows[0].Correlation != "recovered" {
		t.Fatal(rows[0])
	}
}

func seal(t *testing.T, b Bundle) Bundle {
	t.Helper()
	b.Revision++
	b.Writer = "test-writer"
	for i := range b.Scopes {
		b.Scopes[i].Snapshot.ID, _ = wire.SnapshotID(b.Scopes[i].Snapshot)
	}
	for i := range b.OwnerRules {
		b.OwnerRules[i].ID = b.OwnerRules[i].Name
		b.OwnerRules[i].Enabled = true
	}
	b.Digest, _ = wire.Digest(wire.PolicyBundle(b))
	return b
}

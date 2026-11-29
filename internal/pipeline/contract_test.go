package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	"github.com/hollis-labs/libs/agent/pipeline/pipelinetest"
	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
)

func TestPolicyConcurrentOrderingAndExpiry(t *testing.T) {
	p := processor(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	for _, rev := range []uint64{19, 21, 20} {
		wg.Go(func() {
			_, e := p.InstallPolicy(ctx, pipelinetest.Bundle(t, rev), false)
			var pe *wire.Error
			if e != nil && (!errors.As(e, &pe) || pe.Code != "stale_revision") {
				t.Error(e)
			}
		})
	}
	wg.Wait()
	if p.Policy().Revision != 21 {
		t.Fatal(p.Policy())
	}
	b := pipelinetest.Bundle(t, 22)
	snap := b.Scopes[0].Snapshot
	snap.ToolsRestricted = true
	snap.ToolsOnly = []string{}
	snap.ID, _ = wire.SnapshotID(snap)
	now := time.Now().UTC()
	expires := now.Add(time.Minute)
	b.Scopes = append(b.Scopes, wire.ScopedSnapshot{Scope: wire.Scope{Kind: "session", ID: "s"}, Snapshot: snap, ValidUntil: &expires})
	pipelinetest.Seal(t, &b)
	if _, e := p.InstallPolicy(ctx, b, false); e != nil {
		t.Fatal(e)
	}
	installed := p.Policy()
	if installed.AllowsAt("Write", "seat", "s", now) || !installed.AllowsAt("card_ask", "seat", "s", now) || !installed.AllowsAt("Write", "seat", "other", now) || !installed.AllowsAt("Write", "seat", "s", expires) {
		t.Fatal("scope, floor or expiry failed")
	}
	if p.Policy().Revision != 22 {
		t.Fatal("expiry changed policy revision")
	}
	b.Scopes[0].ValidUntil = &expires
	b.Digest, _ = wire.Digest(b)
	if _, e := p.InstallPolicy(ctx, b, false); e == nil {
		t.Fatal("expiring default accepted")
	}
}
func TestPartialOutputsAndDuplicateObservation(t *testing.T) {
	for _, verb := range []chatstream.Verb{chatstream.VerbRunAbort, chatstream.VerbRunError} {
		t.Run(string(verb), func(t *testing.T) {
			p := processor(t)
			tr := p.StartTurn("seat", "s", "conversation", "run", "", 9, false)
			send(tr, messageEvents("partial")[:3])
			tr.Push(chatstream.Event{Verb: verb, Message: "failed", Time: time.Now().UTC()})
			tr.Stats()
			rows, e := p.Store.List(context.Background(), Query{})
			if e != nil {
				t.Fatal(e)
			}
			want := 1
			if verb == chatstream.VerbRunError {
				want = 2
			}
			if len(rows) != want {
				t.Fatalf("rows=%+v", rows)
			}
			for _, r := range rows {
				if e = r.Validate(); e != nil {
					t.Fatal(e)
				}
				if r.Subject.Kind == "message" {
					if verb == chatstream.VerbRunAbort && (r.Completeness != "aborted" || r.Confidence > .5) {
						t.Fatal(r)
					}
					if verb == chatstream.VerbRunError && r.Completeness != "errored" {
						t.Fatal(r)
					}
				} else if !r.MustSurface || r.WouldDo.Action != "now" {
					t.Fatal(r)
				}
				if !r.Context.Stale {
					t.Fatal("required revision lost")
				}
			}
			head, _ := p.Store.Head(context.Background())
			tr = p.StartTurn("seat", "s", "conversation", "run", "", 9, false)
			send(tr, messageEvents("partial")[:3])
			tr.Push(chatstream.Event{Verb: verb, Message: "failed"})
			tr.Stats()
			after, _ := p.Store.Head(context.Background())
			if head != after {
				t.Fatal("duplicate observation emitted again")
			}
		})
	}
}
func TestReplayRecomputesFromVerifiedTextAndHasNoEffects(t *testing.T) {
	p := processor(t)
	ctx := context.Background()
	b := pipelinetest.Bundle(t, 1)
	if _, e := p.InstallPolicy(ctx, b, false); e != nil {
		t.Fatal(e)
	}
	tr := p.StartTurn("seat", "s", "conversation", "r", "", 1, false)
	send(tr, messageEvents("Routine build complete"))
	tr.Stats()
	rows, e := p.Store.List(ctx, Query{})
	if e != nil || len(rows) != 1 {
		t.Fatal(rows, e)
	}
	d := rows[0].Decision
	_, e = p.Store.RecordFeedback(ctx, d.ID, wire.FeedbackRequest{ClientRequestID: "f", Verdict: "wrong", Scope: "log-only", Corrected: wire.Correction{Kind: "notice"}})
	if e != nil {
		t.Fatal(e)
	}
	p.TextReader = func(context.Context, string, string, *string) (string, error) { return "Routine build complete", nil }
	index := 0
	req := wire.ReplayRequest{Base: wire.Base{Revision: 1, Digest: b.Digest}, Ops: []wire.PatchOp{{Op: "add_owner_rule", Index: &index, Rule: &wire.ClassRule{ID: "routine", Name: "Routine", Enabled: true, Why: "routine output", Contains: "Routine", Kind: "notice", Urgency: "low"}}}, Limit: 200, FocusDecisionID: d.ID}
	mux := http.NewServeMux()
	p.Register(mux)
	head, _ := p.Store.Head(ctx)
	policy := string(raw(p.Policy()))
	replay := func() wire.ReplayReport {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/replays", strings.NewReader(string(raw(req)))))
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		var out wire.ReplayReport
		if e := json.Unmarshal(w.Body.Bytes(), &out); e != nil {
			t.Fatal(e)
		}
		if e := out.Validate(); e != nil {
			t.Fatal(e)
		}
		return out
	}
	first, second := replay(), replay()
	if first.Digest != second.Digest || first.CandidateDigest == "" || first.AfterDigest == b.Digest || first.Focus == nil || !first.Focus.Changed || first.FeedbackAgreement.Fixed != 1 {
		t.Fatalf("bad report %+v", first)
	}
	after, _ := p.Store.Head(ctx)
	if head != after || policy != string(raw(p.Policy())) {
		t.Fatal("replay mutated live state")
	}
	rows, e = p.Store.List(ctx, Query{})
	if e != nil || len(rows) != 1 || string(raw(rows[0].Decision)) != string(raw(d)) {
		t.Fatal("replay mutated decisions")
	}
	p.TextReader = func(context.Context, string, string, *string) (string, error) { return "excerpt is not original", nil }
	mismatch := replay()
	if mismatch.Window.Replayable != 0 || mismatch.Window.NotReplayable[0].Reason != "text_mismatch" {
		t.Fatal(mismatch)
	}
	p.TextReader = nil
	missing := replay()
	if missing.Window.NotReplayable[0].Reason != "text_unavailable" {
		t.Fatal(missing)
	}
}
func TestHistoricalPolicyRetentionAndAtomicRejection(t *testing.T) {
	p := processor(t)
	ctx := context.Background()
	first := pipelinetest.Bundle(t, 1)
	for rev := uint64(1); rev <= 22; rev++ {
		if _, e := p.InstallPolicy(ctx, pipelinetest.Bundle(t, rev), false); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := p.Store.Base(ctx, wire.Base{Revision: 1, Digest: first.Digest}); e == nil {
		t.Fatal("pruned base retained")
	}
	var digest string
	if e := p.Store.db.QueryRow(`SELECT digest FROM pipeline_history WHERE revision=1`).Scan(&digest); e != nil || digest != first.Digest {
		t.Fatal("historical digest lost", e)
	}
	head, _ := p.Store.Head(ctx)
	before := string(raw(p.Policy()))
	b := pipelinetest.Bundle(t, 23)
	b.Scopes[0].Snapshot.ToolsOnly = []string{"read_*"}
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ID, _ = wire.SnapshotID(b.Scopes[0].Snapshot)
	b.Digest, _ = wire.Digest(b)
	if _, e := p.InstallPolicy(ctx, b, false); e == nil {
		t.Fatal("glob accepted")
	}
	after, _ := p.Store.Head(ctx)
	if head != after || before != string(raw(p.Policy())) {
		t.Fatal("invalid policy changed state")
	}
}

func TestRecoveredSyntheticIdentityConflictIsExplicitGap(t *testing.T) {
	p := processor(t)
	ctx := context.Background()
	for _, source := range []string{"original-a", "original-b"} {
		tr := p.StartTurn("seat", "session", "conversation", "", source, 0, true)
		send(tr, messageEvents("same reply"))
		tr.Stats()
	}
	page, e := p.Store.Page(ctx, Query{})
	if e != nil || len(page.Decisions) != 1 {
		t.Fatal(page, e)
	}
	events, e := p.Store.Events(ctx, 0)
	if e != nil || len(events) != 2 || events[1].Gap == nil || events[1].Gap.Reason != "tainted" {
		t.Fatal(events, e)
	}
}

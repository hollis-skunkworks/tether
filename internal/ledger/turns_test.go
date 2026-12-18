package ledger

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTurnLifecycleUncertainReconcile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "turns.jsonl")
	tl, err := OpenTurns(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	fp, _ := Fingerprint(map[string]any{"text": "do the thing", "meta": map[string]any{"k": "v"}})
	tr, existing, err := tl.Accept("sess", "req-1", fp)
	if err != nil || existing || tr.State != TurnAccepted {
		t.Fatalf("accept: %+v %v %v", tr, existing, err)
	}
	// Replay with the same fingerprint returns the existing turn; changed input conflicts.
	if r, existing, err := tl.Accept("sess", "req-1", fp); err != nil || !existing || r.State != TurnAccepted {
		t.Fatalf("accept replay: %+v %v %v", r, existing, err)
	}
	if _, _, err := tl.Accept("sess", "req-1", "sha256:other"); !errors.Is(err, ErrConflict) || !errors.Is(err, ErrTurnConflict) {
		t.Fatalf("changed input: %v", err)
	}
	inc := time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)
	if _, err := tl.Mark("sess", "req-1", TurnDispatched, func(t *Turn) { t.Incarnation = inc; t.Session = "hijack" }); err != nil {
		t.Fatal(err)
	}
	if tr, err = tl.Mark("sess", "req-1", TurnAcknowledged, func(t *Turn) { t.RunID = "run-7" }); err != nil {
		t.Fatal(err)
	}
	if tr.Session != "sess" || tr.RunID != "run-7" || !tr.Incarnation.Equal(inc) {
		t.Fatalf("after ack: %+v", tr)
	}
	if tr, err = tl.Mark("sess", "req-1", TurnUncertain, func(t *Turn) { t.Error = "agent lost" }); err != nil || tr.State != TurnUncertain {
		t.Fatalf("uncertain: %+v %v", tr, err)
	}
	// Mark cannot leave uncertain; only Reconcile can.
	if _, err := tl.Mark("sess", "req-1", TurnCompleted, nil); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("mark out of uncertain: %v", err)
	}
	if _, err := tl.Reconcile("sess", "req-1", "maybe", "alice"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("bad outcome: %v", err)
	}
	// Reload before reconciling: the uncertain state is durable.
	tl.Close()
	tl, err = OpenTurns(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	if open := tl.Open("sess"); len(open) != 1 || open[0].State != TurnUncertain || open[0].RunID != "run-7" {
		t.Fatalf("open after reload: %+v", open)
	}
	tr, err = tl.Reconcile("sess", "req-1", ResolveCompleted, "alice")
	if err != nil || tr.State != TurnCompleted || tr.Resolution != "completed" || tr.ResolvedBy != "alice" {
		t.Fatalf("reconcile: %+v %v", tr, err)
	}
	if _, err := tl.Reconcile("sess", "req-1", ResolveCompleted, "alice"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("reconcile twice: %v", err)
	}
	// not_run and retry both end failed with the resolution recorded.
	for _, outcome := range []string{ResolveNotRun, ResolveRetry} {
		id := "req-" + outcome
		tl.Accept("sess", id, fp)
		tl.Mark("sess", id, TurnDispatched, nil)
		tl.Mark("sess", id, TurnUncertain, nil)
		tr, err := tl.Reconcile("sess", id, outcome, "bob")
		if err != nil || tr.State != TurnFailed || tr.Resolution != outcome {
			t.Fatalf("%s: %+v %v", outcome, tr, err)
		}
	}
	if open := tl.Open("sess"); len(open) != 0 {
		t.Fatalf("open after reconcile: %+v", open)
	}
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), "do the thing") {
		t.Fatal("turn text leaked into the ledger")
	}
}

func TestTurnTransitions(t *testing.T) {
	tl, err := OpenTurns(filepath.Join(t.TempDir(), "turns.jsonl"), 0)
	if err != nil {
		t.Fatal(err)
	}
	all := []TurnState{TurnAccepted, TurnQueued, TurnDispatched, TurnAcknowledged, TurnCompleted, TurnFailed, TurnCancelled, TurnUncertain, TurnRefused}
	want := map[[2]TurnState]bool{
		{TurnAccepted, TurnQueued}: true, {TurnAccepted, TurnDispatched}: true, {TurnAccepted, TurnFailed}: true, {TurnAccepted, TurnCancelled}: true,
		{TurnAccepted, TurnRefused}: true, {TurnQueued, TurnRefused}: true,
		{TurnQueued, TurnDispatched}: true, {TurnQueued, TurnCancelled}: true, {TurnQueued, TurnFailed}: true,
		{TurnDispatched, TurnAcknowledged}: true, {TurnDispatched, TurnCompleted}: true, {TurnDispatched, TurnFailed}: true, {TurnDispatched, TurnUncertain}: true,
		{TurnAcknowledged, TurnCompleted}: true, {TurnAcknowledged, TurnFailed}: true, {TurnAcknowledged, TurnCancelled}: true, {TurnAcknowledged, TurnUncertain}: true,
		// Self-marks of live states (to update RunID, QueueID, ...).
		{TurnAccepted, TurnAccepted}: true, {TurnQueued, TurnQueued}: true, {TurnDispatched, TurnDispatched}: true, {TurnAcknowledged, TurnAcknowledged}: true,
	}
	reach := map[TurnState][]TurnState{
		TurnAccepted:     nil,
		TurnQueued:       {TurnQueued},
		TurnDispatched:   {TurnDispatched},
		TurnAcknowledged: {TurnDispatched, TurnAcknowledged},
		TurnCompleted:    {TurnDispatched, TurnCompleted},
		TurnFailed:       {TurnFailed},
		TurnCancelled:    {TurnCancelled},
		TurnUncertain:    {TurnDispatched, TurnUncertain},
		TurnRefused:      {TurnRefused},
	}
	n := 0
	for _, from := range all {
		for _, to := range all {
			n++
			id := fmt.Sprintf("t%d", n)
			tl.Accept("s", id, "sha256:x")
			for _, st := range reach[from] {
				if _, err := tl.Mark("s", id, st, nil); err != nil {
					t.Fatalf("setup %s: %v", st, err)
				}
			}
			_, err := tl.Mark("s", id, to, nil)
			if want[[2]TurnState{from, to}] {
				if err != nil {
					t.Errorf("%s -> %s: %v", from, to, err)
				}
			} else if !errors.Is(err, ErrInvalidTransition) {
				t.Errorf("%s -> %s: want ErrInvalidTransition, got %v", from, to, err)
			}
		}
	}
	if _, err := tl.Mark("s", "nope", TurnQueued, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	if _, err := tl.Reconcile("s", "t1", ResolveCompleted, "x"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("reconcile non-uncertain: %v", err)
	}
}

func TestMarkUncertain(t *testing.T) {
	tl, _ := OpenTurns(filepath.Join(t.TempDir(), "turns.jsonl"), 0)
	tl.Accept("s", "a", "sha256:1") // accepted: untouched
	tl.Accept("s", "b", "sha256:2")
	tl.Mark("s", "b", TurnQueued, nil) // queued: untouched
	tl.Accept("s", "c", "sha256:3")
	tl.Mark("s", "c", TurnDispatched, nil) // -> uncertain
	tl.Accept("s", "d", "sha256:4")
	tl.Mark("s", "d", TurnDispatched, nil)
	tl.Mark("s", "d", TurnAcknowledged, nil) // -> uncertain
	tl.Accept("s", "e", "sha256:5")
	tl.Mark("s", "e", TurnDispatched, nil)
	tl.Mark("s", "e", TurnCompleted, nil) // terminal: untouched
	tl.Accept("other", "f", "sha256:6")
	tl.Mark("other", "f", TurnDispatched, nil) // other session: untouched

	got := tl.MarkUncertain("s", "agent incarnation lost")
	if len(got) != 2 || got[0].TurnID != "c" || got[1].TurnID != "d" {
		t.Fatalf("marked: %+v", got)
	}
	for _, tr := range got {
		if tr.State != TurnUncertain || tr.Error != "agent incarnation lost" {
			t.Fatalf("marked turn: %+v", tr)
		}
	}
	states := map[string]TurnState{}
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		tr, _ := tl.Get("s", id)
		states[id] = tr.State
	}
	if states["a"] != TurnAccepted || states["b"] != TurnQueued || states["e"] != TurnCompleted {
		t.Fatalf("untouched states changed: %v", states)
	}
	if f, _ := tl.Get("other", "f"); f.State != TurnDispatched {
		t.Fatalf("other session changed: %+v", f)
	}
	open := tl.Open("s")
	if len(open) != 4 || open[0].TurnID != "a" || open[3].TurnID != "d" {
		t.Fatalf("open: %+v", open)
	}
	if again := tl.MarkUncertain("s", "x"); len(again) != 0 {
		t.Fatalf("second MarkUncertain: %+v", again)
	}
}

func TestTurnCompactionRetention(t *testing.T) {
	path := filepath.Join(t.TempDir(), "turns.jsonl")
	const keep = 5
	tl, err := OpenTurns(path, keep)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 9 { // 9 terminal turns in s1, oldest first
		id := fmt.Sprintf("done-%d", i)
		tl.Accept("s1", id, "sha256:x")
		tl.Mark("s1", id, TurnDispatched, nil)
		tl.Mark("s1", id, TurnCompleted, func(t *Turn) { t.RunID = "r-" + id })
	}
	tl.Accept("s1", "open-queued", "sha256:q")
	tl.Mark("s1", "open-queued", TurnQueued, func(t *Turn) { t.QueueID = "q-1" })
	tl.Accept("s1", "open-unc", "sha256:u")
	tl.Mark("s1", "open-unc", TurnDispatched, nil)
	tl.Mark("s1", "open-unc", TurnUncertain, nil)
	for i := range 3 { // s2 under the limit keeps all
		id := fmt.Sprintf("s2-%d", i)
		tl.Accept("s2", id, "sha256:x")
		tl.Mark("s2", id, TurnCancelled, nil)
	}
	openBefore := tl.Open("s1")
	if err := tl.Compact(); err != nil {
		t.Fatal(err)
	}
	if got, want := countLines(t, path), keep+2+3; got != want {
		t.Fatalf("lines after compaction = %d, want %d", got, want)
	}
	check := func(tl *Turns) {
		t.Helper()
		for i := range 9 {
			id := fmt.Sprintf("done-%d", i)
			tr, ok := tl.Get("s1", id)
			if i < 9-keep {
				if ok {
					t.Fatalf("%s should be pruned", id)
				}
				continue
			}
			if !ok || tr.State != TurnCompleted || tr.RunID != "r-"+id {
				t.Fatalf("%s: %+v %v", id, tr, ok)
			}
		}
		open := tl.Open("s1")
		if len(open) != len(openBefore) {
			t.Fatalf("open turns: %+v", open)
		}
		for i := range open {
			if open[i] != openBefore[i] {
				t.Fatalf("open turn %d: %+v vs %+v", i, open[i], openBefore[i])
			}
		}
		for i := range 3 {
			if tr, ok := tl.Get("s2", fmt.Sprintf("s2-%d", i)); !ok || tr.State != TurnCancelled {
				t.Fatalf("s2 turn %d: %+v", i, tr)
			}
		}
	}
	check(tl)
	tl.Close()
	tl2, err := OpenTurns(path, keep)
	if err != nil {
		t.Fatal(err)
	}
	check(tl2)
	// A pruned turn id is unknown again; a kept one still replays.
	if _, existing, _ := tl2.Accept("s1", "done-8", "sha256:x"); !existing {
		t.Fatal("kept turn should replay")
	}
}

func TestTurnAutoCompactionBoundsGrowth(t *testing.T) {
	path := filepath.Join(t.TempDir(), "turns.jsonl")
	tl, _ := OpenTurns(path, 4)
	for i := range 100 {
		id := fmt.Sprintf("t%d", i)
		tl.Accept("s", id, "sha256:x")
		tl.Mark("s", id, TurnDispatched, nil)
		tl.Mark("s", id, TurnCompleted, nil)
	}
	if got := countLines(t, path); got > 3*(2*4+1)+compactSlack+8 {
		t.Fatalf("file grew to %d lines", got)
	}
	if _, ok := tl.Get("s", "t99"); !ok {
		t.Fatal("latest turn missing")
	}
}

func TestTurnTornLastLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "turns.jsonl")
	tl, _ := OpenTurns(path, 0)
	tl.Accept("s", "a", "sha256:x")
	tl.Mark("s", "a", TurnDispatched, nil)
	tl.Close()
	good, _ := os.ReadFile(path)
	os.WriteFile(path, append(append([]byte{}, good...), []byte(`{"session":"s","turn_id":"a","fingerprint":"sha256:x","state":"compl`)...), 0o600)
	tl2, err := OpenTurns(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	if tr, _ := tl2.Get("s", "a"); tr.State != TurnDispatched {
		t.Fatalf("torn line applied: %+v", tr)
	}
	if now, _ := os.ReadFile(path); string(now) != string(good) {
		t.Fatal("torn tail not truncated")
	}
}

func TestTurnsConcurrentAccept(t *testing.T) {
	tl, _ := OpenTurns(filepath.Join(t.TempDir(), "turns.jsonl"), 0)
	var wg sync.WaitGroup
	var mu sync.Mutex
	fresh := 0
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, existing, err := tl.Accept("s", "same", "sha256:x")
			if err != nil {
				t.Error(err)
			}
			if !existing {
				mu.Lock()
				fresh++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if fresh != 1 {
		t.Fatalf("fresh accepts = %d, want 1", fresh)
	}
}

func TestTurnRefusedReaccept(t *testing.T) {
	path := filepath.Join(t.TempDir(), "turns.jsonl")
	tl, _ := OpenTurns(path, 0)
	clock := time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)
	tl.now = func() time.Time { clock = clock.Add(time.Second); return clock }

	first, existing, err := tl.Accept("s", "r", "sha256:x")
	if err != nil || existing || first.Attempts != 1 {
		t.Fatalf("first accept: %+v %v %v", first, existing, err)
	}
	if !TurnRefused.Terminal() {
		t.Fatal("refused must be terminal")
	}
	ref, err := tl.Mark("s", "r", TurnRefused, func(t *Turn) { t.Error = "busy"; t.Attempts = 99 })
	if err != nil || ref.State != TurnRefused || ref.Error != "busy" || ref.Attempts != 1 {
		t.Fatalf("refuse (mut must not change Attempts): %+v %v", ref, err)
	}
	if open := tl.Open("s"); len(open) != 0 {
		t.Fatalf("refused turn listed as open: %+v", open)
	}
	// A different fingerprint still conflicts.
	if _, _, err := tl.Accept("s", "r", "sha256:other"); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed input on refused: %v", err)
	}
	// Equal fingerprint re-admits: accepted, error cleared, existing=false, CreatedAt kept.
	re, existing, err := tl.Accept("s", "r", "sha256:x")
	if err != nil || existing || re.State != TurnAccepted || re.Error != "" || re.Attempts != 2 {
		t.Fatalf("re-accept: %+v %v %v", re, existing, err)
	}
	if !re.CreatedAt.Equal(first.CreatedAt) || !re.UpdatedAt.After(ref.UpdatedAt) {
		t.Fatalf("timestamps: created %v vs %v, updated %v vs %v", re.CreatedAt, first.CreatedAt, re.UpdatedAt, ref.UpdatedAt)
	}
	// While accepted, Accept is a plain replay (Attempts unchanged).
	if r, existing, _ := tl.Accept("s", "r", "sha256:x"); !existing || r.Attempts != 2 {
		t.Fatalf("replay of re-accepted: %+v %v", r, existing)
	}
	// queued -> refused, then re-accept again; Attempts survives a reload.
	tl.Mark("s", "r", TurnQueued, func(t *Turn) { t.QueueID = "q1" })
	if _, err := tl.Mark("s", "r", TurnRefused, func(t *Turn) { t.Error = "closed" }); err != nil {
		t.Fatal(err)
	}
	if r, existing, _ := tl.Accept("s", "r", "sha256:x"); existing || r.Attempts != 3 || r.State != TurnAccepted {
		t.Fatalf("third accept: %+v %v", r, existing)
	}
	tl.Close()
	tl2, _ := OpenTurns(path, 0)
	if r, _ := tl2.Get("s", "r"); r.Attempts != 3 || r.State != TurnAccepted || !r.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("after reload: %+v", r)
	}
	// Other terminal states are not re-admitted.
	tl2.Accept("s", "c", "sha256:y")
	tl2.Mark("s", "c", TurnCancelled, nil)
	if r, existing, _ := tl2.Accept("s", "c", "sha256:y"); !existing || r.State != TurnCancelled || r.Attempts != 1 {
		t.Fatalf("cancelled replay: %+v %v", r, existing)
	}
}

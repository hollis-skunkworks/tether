package eventsrelay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// ---- the contract, from testdata (shared-services 4dfc0fa; see testdata/SOURCE) ----

type catalogKind struct {
	Kind          string `json:"kind"`
	Category      string `json:"category"`
	PayloadSchema string `json:"payload_schema"`
}

type contractSubset struct {
	Kinds     []catalogKind `json:"kinds"`
	Producers []struct {
		App   string   `json:"app"`
		Kinds []string `json:"kinds"`
	} `json:"producers"`
}

func loadContract(t *testing.T) contractSubset {
	t.Helper()
	raw, err := os.ReadFile("testdata/contract_subset.json")
	if err != nil {
		t.Fatal(err)
	}
	var c contractSubset
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func (c contractSubset) lookup(kind string) (catalogKind, bool) {
	for _, k := range c.Kinds {
		if k.Kind == kind {
			return k, true
		}
	}
	return catalogKind{}, false
}

func (c contractSubset) allows(app, kind string) bool {
	for _, p := range c.Producers {
		if p.App != app {
			continue
		}
		for _, k := range p.Kinds {
			if k == kind || (strings.HasSuffix(k, ".") && strings.HasPrefix(kind, k)) {
				return true
			}
		}
	}
	return false
}

// checkEnvelope ports the rules of shared-services events/internal/envelope CheckShape and
// Check (at 4dfc0fa) that apply to what this relay sends, plus the producer map for app tether.
func checkEnvelope(c contractSubset, raw []byte) (code, msg string) {
	var e struct {
		SchemaVersion string                      `json:"schema_version"`
		ID            string                      `json:"id"`
		Kind          string                      `json:"kind"`
		Time          time.Time                   `json:"time"`
		App           string                      `json:"app"`
		SessionID     string                      `json:"session_id"`
		Sequence      uint64                      `json:"sequence"`
		Subject       string                      `json:"subject"`
		Source        struct{ Channel string }    `json:"source"`
		Payload       json.RawMessage             `json:"payload"`
		PayloadDigest string                      `json:"payload_digest"`
		Summary       string                      `json:"summary"`
		Actor         *struct{ URN, Kind string } `json:"actor"`
		Class         *struct {
			Visibility string `json:"visibility"`
			Redactions int    `json:"redactions"`
		} `json:"class"`
	}
	if err := json.Unmarshal(raw, &e); err != nil {
		return "schema_invalid", "not a JSON envelope: " + err.Error()
	}
	switch {
	case e.SchemaVersion != "1", e.ID == "", e.Kind == "", e.Time.IsZero(), e.Sequence == 0, e.Source.Channel == "":
		return "schema_invalid", "missing a required field"
	case e.SessionID == "" && strings.HasPrefix(e.Kind, "session."):
		return "schema_invalid", "session kind without session_id"
	case e.Actor != nil && (e.Actor.URN == "" || e.Actor.Kind == ""):
		return "schema_invalid", "actor"
	case e.PayloadDigest != "":
		return "schema_invalid", "relay never sends tombstones"
	case e.Class != nil && e.Class.Redactions < 0:
		return "schema_invalid", "redactions"
	case utf8.RuneCountInString(e.Summary) > 200 || strings.ContainsAny(e.Summary, "\r\n"):
		return "schema_invalid", "summary"
	case !regexp.MustCompile(`^evt_[0-9a-f]{32}$`).MatchString(e.ID):
		return "schema_invalid", "id form"
	case strings.TrimSpace(e.App) == "":
		return "schema_invalid", "app"
	case len(e.Payload) > 64<<10:
		return "payload_too_large", "payload"
	case e.Class != nil && e.Class.Visibility == "local":
		return "schema_invalid", "local visibility"
	}
	if _, ok := c.lookup(e.Kind); !ok {
		return "unknown_kind", e.Kind
	}
	if !c.allows(e.App, e.Kind) {
		return "forbidden_kind", e.Kind
	}
	return "", ""
}

// digest ports envelope.Digest: SHA-256 of the JSON re-encoded with sorted keys.
func digest(raw []byte) string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	_ = dec.Decode(&v)
	b, _ := json.Marshal(v)
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// ---- a fake Shared Events ----

type fakeEvents struct {
	t        *testing.T
	contract contractSubset
	mu       sync.Mutex
	stored   map[string]string // id -> digest
	order    []string
	posts    [][]string // ids per accepted-for-processing request
	statuses []string   // every result status (id_conflict as "conflict")
	calls    int
	auth     []string
	// hook may answer a request itself (return true); n counts requests from 1.
	hook func(n int, ids []string, w http.ResponseWriter) bool
	// reject refuses these ids with a 200 "rejected" result.
	reject map[string]bool
}

func newFake(t *testing.T) (*fakeEvents, *httptest.Server) {
	f := &fakeEvents{t: t, contract: loadContract(t), stored: map[string]string{}, reject: map[string]bool{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeEvents) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/v1/events" {
		http.Error(w, "no route", 404)
		return
	}
	body, _ := io.ReadAll(r.Body)
	var req struct {
		Events []json.RawMessage `json:"events"`
	}
	if err := json.Unmarshal(body, &req); err != nil || len(req.Events) == 0 || len(req.Events) > 100 {
		w.WriteHeader(400)
		return
	}
	var ids []string
	for _, e := range req.Events {
		var x struct{ ID string }
		_ = json.Unmarshal(e, &x)
		ids = append(ids, x.ID)
	}
	f.mu.Lock()
	f.calls++
	n := f.calls
	f.auth = append(f.auth, r.Header.Get("Authorization"))
	hook := f.hook
	f.mu.Unlock()
	if hook != nil && hook(n, ids, w) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.posts = append(f.posts, ids)
	var resp response
	for i, raw := range req.Events {
		id := ids[i]
		if code, msg := checkEnvelope(f.contract, raw); code != "" {
			resp.Results = append(resp.Results, result{ID: id, Status: "rejected", Code: code, Message: msg})
			continue
		}
		if f.reject[id] {
			resp.Results = append(resp.Results, result{ID: id, Status: "rejected", Code: "forbidden_kind", Message: "test"})
			continue
		}
		d := digest(raw)
		switch prev, ok := f.stored[id]; {
		case ok && prev == d:
			resp.Results = append(resp.Results, result{ID: id, Status: "duplicate", Cursor: "1"})
		case ok:
			resp.Results = append(resp.Results, result{ID: id, Status: "rejected", Code: "id_conflict"})
		default:
			f.stored[id] = d
			f.order = append(f.order, id)
			resp.Results = append(resp.Results, result{ID: id, Status: "accepted", Cursor: fmt.Sprint(len(f.order))})
		}
	}
	for _, x := range resp.Results {
		st := x.Status
		if x.Code == "id_conflict" {
			st = "conflict"
		}
		f.statuses = append(f.statuses, st)
		switch x.Status {
		case "accepted":
			resp.Accepted++
		case "duplicate":
			resp.Duplicate++
		default:
			resp.Rejected++
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (f *fakeEvents) snapshot() (stored int, posts [][]string, statuses []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.stored), slices.Clone(f.posts), slices.Clone(f.statuses)
}

// ---- helpers ----

type rig struct {
	dir    string
	cfg    Config
	sleeps []time.Duration
	mu     sync.Mutex
}

func newRig(t *testing.T, url string) *rig {
	dir := t.TempDir()
	tok := filepath.Join(dir, "token")
	if err := os.WriteFile(tok, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &rig{dir: dir, cfg: Config{URL: url, TokenFile: tok, Host: "h1", StateFile: filepath.Join(dir, "state", "relay.json"), Interval: time.Millisecond}}
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// relay builds a relay whose backoff sleeps are recorded, not slept (the idle poll still sleeps).
func (g *rig) relay(t *testing.T, src Source) *Relay {
	t.Helper()
	r, err := New(src, g.cfg, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	r.sleep = func(ctx context.Context, d time.Duration) error {
		if d != g.cfg.Interval {
			g.mu.Lock()
			g.sleeps = append(g.sleeps, d)
			g.mu.Unlock()
			d = 0
		}
		return sleepCtx(ctx, d)
	}
	return r
}

// runUntil runs r until cond holds (or fails after 5s).
func runUntil(t *testing.T, r *Relay, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = r.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("timed out; status %+v", r.Status())
		}
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	<-done
}

func fill(t *testing.T, j lifecycle.Subscriber, n int) {
	t.Helper()
	for i := range n {
		e := lifecycle.Event{Kind: lifecycle.Started, Session: fmt.Sprintf("ses_%d", i), Seat: "seat-a", At: time.Unix(1700000000+int64(i), 0).UTC()}
		if err := j.Handle(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}
}

func readState(t *testing.T, g *rig) state {
	t.Helper()
	raw, err := os.ReadFile(g.cfg.StateFile)
	if err != nil {
		t.Fatal(err)
	}
	var s state
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// ---- tests ----

func TestBatchesOfAtMostHundred(t *testing.T) {
	f, srv := newFake(t)
	g := newRig(t, srv.URL)
	j := lifecycle.NewJournal(1000, "ep1")
	fill(t, j, 250)
	r := g.relay(t, j)
	runUntil(t, r, func() bool { return r.Status().LastRelayed == 250 })
	_, posts, _ := f.snapshot()
	var sizes []int
	for _, p := range posts {
		sizes = append(sizes, len(p))
	}
	if !slices.Equal(sizes, []int{100, 100, 50}) {
		t.Fatalf("batch sizes %v", sizes)
	}
	if n, _, _ := f.snapshot(); n != 250 {
		t.Fatalf("stored %d", n)
	}
	st := r.Status()
	if st.Pending != 0 || st.Gap || st.LastError != "" || st.LastOKAt.IsZero() || st.Rejected != 0 {
		t.Fatalf("status %+v", st)
	}
	if s := readState(t, g); s.LastRelayed != 250 || s.Epoch != "ep1" || s.Host != "h1" {
		t.Fatalf("state %+v", s)
	}
	if fi, _ := os.Stat(g.cfg.StateFile); fi.Mode().Perm() != 0o600 {
		t.Fatalf("state mode %v", fi.Mode().Perm())
	}
	if f.auth[0] != "Bearer s3cret" {
		t.Fatalf("auth %q", f.auth[0])
	}
}

// After a crash before the cursor was saved, the same events go again with the same ids and
// the service answers duplicate (not id_conflict): ids and bytes are stable across restarts.
func TestRestartResendsSameIDsAsDuplicates(t *testing.T) {
	f, srv := newFake(t)
	g := newRig(t, srv.URL)
	jdir := filepath.Join(g.dir, "journal")
	j, err := lifecycle.OpenDurable(jdir, lifecycle.DurableOptions{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	fill(t, j, 7)
	r := g.relay(t, j)
	runUntil(t, r, func() bool { return r.Status().LastRelayed == 7 })
	_, first, _ := f.snapshot()
	_ = j.Close()

	// host restart; the relay cursor was lost
	_ = os.Remove(g.cfg.StateFile)
	j2, err := lifecycle.OpenDurable(jdir, lifecycle.DurableOptions{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer j2.Close()
	r2 := g.relay(t, j2)
	runUntil(t, r2, func() bool { return r2.Status().LastRelayed == 7 })
	n, posts, statuses := f.snapshot()
	if n != 7 || len(posts) != 2 {
		t.Fatalf("stored %d in %d posts", n, len(posts))
	}
	if !slices.Equal(posts[1], first[0]) {
		t.Fatalf("ids changed across restart:\n%v\n%v", first[0], posts[1])
	}
	want := slices.Concat(slices.Repeat([]string{"accepted"}, 7), slices.Repeat([]string{"duplicate"}, 7))
	if !slices.Equal(statuses, want) || r2.Status().Rejected != 0 {
		t.Fatalf("statuses %v, rejected %d", statuses, r2.Status().Rejected)
	}
	if EventID("h1", j2.Epoch(), 3) != posts[0][2] {
		t.Fatal("EventID differs from the id sent")
	}
}

func TestEventIDDeterministic(t *testing.T) {
	a := EventID("h1", "e1", 42)
	if a != EventID("h1", "e1", 42) || !regexp.MustCompile(`^evt_[0-9a-f]{32}$`).MatchString(a) {
		t.Fatalf("id %q", a)
	}
	for _, b := range []string{EventID("h2", "e1", 42), EventID("h1", "e2", 42), EventID("h1", "e1", 43)} {
		if b == a {
			t.Fatal("collision")
		}
	}
	en := lifecycle.Entry{Seq: 5, RecordedAt: time.Unix(9, 0), Event: lifecycle.Event{Kind: lifecycle.Exited, Session: "s", Context: map[string]string{"workstream_id": "W", "job": "J", "correlation_id": "C"}, At: time.Unix(8, 0)}}
	x, _ := Envelope("tether", "h1", "e1", en)
	y, _ := Envelope("tether", "h1", "e1", en)
	if !bytes.Equal(x, y) {
		t.Fatal("envelope bytes not stable")
	}
}

func Test429HonoursRetryAfterAndBackoffIsCapped(t *testing.T) {
	f, srv := newFake(t)
	g := newRig(t, srv.URL)
	j := lifecycle.NewJournal(100, "ep1")
	fill(t, j, 3)
	f.hook = func(n int, _ []string, w http.ResponseWriter) bool {
		switch n {
		case 1:
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(429)
		case 2:
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(429)
		case 3, 4:
			w.WriteHeader(503)
		case 5:
			hj, _ := w.(http.Hijacker)
			c, _, _ := hj.Hijack()
			_ = c.Close() // a network error
		default:
			return false
		}
		return true
	}
	r := g.relay(t, j)
	runUntil(t, r, func() bool { return r.Status().LastRelayed == 3 })
	g.mu.Lock()
	got := slices.Clone(g.sleeps)
	g.mu.Unlock()
	// 7s as told; 3600s capped at 60s; then backoff 4s, 8s, 16s (it doubled on each retry)
	want := []time.Duration{7 * time.Second, 60 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}
	if !slices.Equal(got, want) {
		t.Fatalf("waits %v, want %v", got, want)
	}
	if n, posts, _ := f.snapshot(); n != 3 || len(posts) != 1 {
		t.Fatalf("stored %d in %d posts", n, len(posts))
	}
	if r.Status().LastError != "" {
		t.Fatalf("error not cleared: %q", r.Status().LastError)
	}
	if parseRetryAfter("") != -1 || parseRetryAfter("bogus") != -1 || parseRetryAfter(time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat)) != 0 {
		t.Fatal("parseRetryAfter")
	}
}

func TestBackoffNeverExceedsSixtySeconds(t *testing.T) {
	f, srv := newFake(t)
	g := newRig(t, srv.URL)
	j := lifecycle.NewJournal(100, "ep1")
	fill(t, j, 1)
	f.hook = func(n int, _ []string, w http.ResponseWriter) bool {
		if n <= 9 {
			w.WriteHeader(503)
			return true
		}
		return false
	}
	r := g.relay(t, j)
	runUntil(t, r, func() bool { return r.Status().LastRelayed == 1 })
	want := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60, 60}
	for i := range want {
		want[i] *= time.Second
	}
	if !slices.Equal(g.sleeps, want) {
		t.Fatalf("waits %v", g.sleeps)
	}
}

func TestRejectedIsSkippedNotRetried(t *testing.T) {
	f, srv := newFake(t)
	g := newRig(t, srv.URL)
	j := lifecycle.NewJournal(100, "ep1")
	fill(t, j, 4)
	f.reject[EventID("h1", "ep1", 2)] = true
	r := g.relay(t, j)
	runUntil(t, r, func() bool { return r.Status().LastRelayed == 4 })
	time.Sleep(20 * time.Millisecond) // a few idle polls: nothing is resent
	n, posts, _ := f.snapshot()
	if n != 3 || len(posts) != 1 {
		t.Fatalf("stored %d, posts %v", n, posts)
	}
	if st := r.Status(); st.Rejected != 1 || st.Gap {
		t.Fatalf("status %+v", st)
	}
}

// A whole-request 400 is narrowed down by halving; only the refused event is skipped.
func TestBadRequestSplitsAndSkipsOnlyTheBadEvent(t *testing.T) {
	f, srv := newFake(t)
	g := newRig(t, srv.URL)
	j := lifecycle.NewJournal(100, "ep1")
	fill(t, j, 5)
	bad := EventID("h1", "ep1", 4)
	f.hook = func(_ int, ids []string, w http.ResponseWriter) bool {
		if slices.Contains(ids, bad) {
			w.WriteHeader(400)
			return true
		}
		return false
	}
	r := g.relay(t, j)
	runUntil(t, r, func() bool { return r.Status().LastRelayed == 5 })
	f.mu.Lock()
	_, stored := f.stored[bad]
	f.mu.Unlock()
	if n, _, _ := f.snapshot(); n != 4 || stored || r.Status().Rejected != 1 {
		t.Fatalf("stored %d (bad stored %v), rejected %d", n, stored, r.Status().Rejected)
	}
}

func TestRestartResumesFromStateFile(t *testing.T) {
	f, srv := newFake(t)
	g := newRig(t, srv.URL)
	j := lifecycle.NewJournal(100, "ep1")
	fill(t, j, 5)
	r := g.relay(t, j)
	runUntil(t, r, func() bool { return r.Status().LastRelayed == 5 })
	fill(t, j, 3)
	r2 := g.relay(t, j) // a new process: the cursor comes from the state file
	if r2.Status().LastRelayed != 5 {
		t.Fatalf("loaded cursor %d", r2.Status().LastRelayed)
	}
	if st := r2.Status(); st.Pending != 3 {
		t.Fatalf("pending %d", st.Pending)
	}
	runUntil(t, r2, func() bool { return r2.Status().LastRelayed == 8 })
	_, posts, _ := f.snapshot()
	last := posts[len(posts)-1]
	want := []string{EventID("h1", "ep1", 6), EventID("h1", "ep1", 7), EventID("h1", "ep1", 8)}
	if !slices.Equal(last, want) || len(posts) != 2 {
		t.Fatalf("second run sent %v in %d posts", last, len(posts))
	}
}

func TestNewEpochStartsOver(t *testing.T) {
	_, srv := newFake(t)
	g := newRig(t, srv.URL)
	if err := saveState(g.cfg.StateFile, state{Host: "h1", Epoch: "old", LastRelayed: 900}); err != nil {
		t.Fatal(err)
	}
	j := lifecycle.NewJournal(100, "new")
	fill(t, j, 2)
	r := g.relay(t, j)
	runUntil(t, r, func() bool { st := r.Status(); return st.Epoch == "new" && st.LastRelayed == 2 })
}

func TestMissedEventsRecordAGap(t *testing.T) {
	f, srv := newFake(t)
	g := newRig(t, srv.URL)
	j := lifecycle.NewJournal(3, "ep1")
	fill(t, j, 5) // 1 and 2 are gone
	r := g.relay(t, j)
	runUntil(t, r, func() bool { return r.Status().LastRelayed == 5 })
	time.Sleep(10 * time.Millisecond)
	st := r.Status()
	if !st.Gap || st.Gaps != 1 {
		t.Fatalf("status %+v", st)
	}
	_, posts, _ := f.snapshot()
	if len(posts) != 1 || posts[0][0] != EventID("h1", "ep1", 3) || len(posts[0]) != 3 {
		t.Fatalf("posts %v", posts)
	}
	if s := readState(t, g); s.Gaps != 1 {
		t.Fatalf("gap not saved: %+v", s)
	}
}

// The relay is down and hangs; the journal keeps taking events at disk speed.
func TestOutageNeverBlocksTheJournal(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(503)
	}))
	defer srv.Close()
	defer close(release)
	g := newRig(t, srv.URL)
	// Baseline: the same 200 fsynced appends to a journal in the same directory with no relay at
	// all, so the bound below scales with this disk's fsync cost (a CI runner's disk-backed temp dir
	// takes tens of seconds for what tmpfs does in milliseconds) and still means what it did.
	idle, err := lifecycle.OpenDurable(filepath.Join(g.dir, "baseline"), lifecycle.DurableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fill(t, idle, 1)
	start := time.Now()
	fill(t, idle, 200)
	baseline := time.Since(start)
	_ = idle.Close()
	j, err := lifecycle.OpenDurable(filepath.Join(g.dir, "journal"), lifecycle.DurableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	fill(t, j, 1)
	// No client timeout: the relay stays stuck in its request until the server answers, which it
	// does only when the test ends.
	g.cfg.Client = &http.Client{}
	r := g.relay(t, j)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = r.Run(ctx); close(done) }()
	time.Sleep(20 * time.Millisecond) // the relay is now stuck in a request
	// The property: a relay stuck in a request never blocks the journal. An append that waited on
	// the relay would not finish before the test ends, so the appends run in a goroutine and any
	// finite limit proves it; the limit only has to tolerate this disk. 3 s is the floor on a fast
	// disk; on a slow one, three times the no-relay run plus a second absorbs fsync jitter.
	limit := max(3*time.Second, 3*baseline+time.Second)
	type result struct {
		took time.Duration
		err  error
	}
	appended := make(chan result, 1)
	go func() {
		start := time.Now()
		for i := range 200 {
			e := lifecycle.Event{Kind: lifecycle.Started, Session: fmt.Sprintf("ses_%d", i), Seat: "seat-a", At: time.Unix(1700000000+int64(i), 0).UTC()}
			if err := j.Handle(context.Background(), e); err != nil {
				appended <- result{err: err}
				return
			}
		}
		appended <- result{took: time.Since(start)}
	}()
	select {
	case res := <-appended:
		if res.err != nil {
			t.Fatal(res.err)
		}
		if d := res.took; d > limit {
			t.Fatalf("200 fsynced appends took %v while the relay was stuck (limit %v; %v with no relay)", d, limit, baseline)
		}
	case <-time.After(limit):
		t.Fatalf("200 fsynced appends did not finish within %v while the relay was stuck (%v with no relay)", limit, baseline)
	}
	if j.HighWater() != 201 {
		t.Fatalf("hw %d", j.HighWater())
	}
	if st := r.Status(); st.LastRelayed != 0 || st.Pending != 201 {
		t.Fatalf("status %+v", st)
	}
	if _, err := os.Stat(g.cfg.StateFile); !os.IsNotExist(err) {
		t.Fatalf("cursor saved without a 200: %v", err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestConfigRequired(t *testing.T) {
	j := lifecycle.NewJournal(1, "e")
	full := Config{URL: "http://x", TokenFile: "t", Host: "h", StateFile: "s"}
	if _, err := New(j, full, nil); err != nil {
		t.Fatal(err)
	}
	for _, c := range []Config{{}, {URL: "u", TokenFile: "t", Host: "h"}, {URL: "u", TokenFile: "t", StateFile: "s"}, {URL: "u", Host: "h", StateFile: "s"}} {
		if _, err := New(j, c, nil); err == nil {
			t.Fatalf("accepted %+v", c)
		}
	}
	r, _ := New(j, Config{URL: "http://x/v1/events/", TokenFile: "t", Host: "h", StateFile: "s", Batch: 500}, nil)
	if r.url != "http://x/v1/events" || r.cfg.Batch != 100 || r.cfg.App != "tether" {
		t.Fatalf("defaults: %s %d %s", r.url, r.cfg.Batch, r.cfg.App)
	}
	if Status() != (RelayStatus{}) {
		t.Fatal("package Status before Run")
	}
}

// ---- envelope shape against the shared-services fixtures ----

func TestEnvelopeMatchesContractFixture(t *testing.T) {
	c := loadContract(t)
	fixture, err := os.ReadFile("testdata/ingest_item_valid_full.json")
	if err != nil {
		t.Fatal(err)
	}
	if code, msg := checkEnvelope(c, []byte(strings.Replace(string(fixture), `"app":"torque"`, `"app":"tether"`, 1))); code != "unknown_kind" {
		// positive control: the ported rules accept the fixture's shape (its task.* kind is
		// outside our catalog subset, which is the only complaint)
		t.Fatalf("fixture under ported rules: %s %s", code, msg)
	}
	var fx map[string]any
	_ = json.Unmarshal(fixture, &fx)

	exit := 137
	cases := []struct {
		ev       lifecycle.Event
		kind, to string
		trig     string
	}{
		{lifecycle.Event{Kind: lifecycle.Opened}, KindStateChanged, "opened", "system"},
		{lifecycle.Event{Kind: lifecycle.Started}, KindStateChanged, "running", "system"},
		{lifecycle.Event{Kind: lifecycle.Reattached}, KindStateChanged, "running", "system"},
		{lifecycle.Event{Kind: lifecycle.Exited, Reason: lifecycle.ReasonExit}, KindStateChanged, "exited", "agent"},
		{lifecycle.Event{Kind: lifecycle.Exited, Reason: lifecycle.ReasonKill, ExitCode: &exit, Signal: "killed", LastStatus: "line1\nline2"}, KindStateChanged, "exited", "system"},
		{lifecycle.Event{Kind: lifecycle.Closed, Reason: lifecycle.ReasonClosed, Actor: "owner"}, KindStateChanged, "closed", "human"},
		{lifecycle.Event{Kind: lifecycle.Closed, Reason: lifecycle.ReasonClosed, Actor: "msg://service/ops/x"}, KindStateChanged, "closed", "system"},
		{lifecycle.Event{Kind: lifecycle.Detached}, KindStateChanged, "detached", "system"},
		{lifecycle.Event{Kind: lifecycle.Checkpoint, Reason: lifecycle.ReasonCompaction}, KindCompacted, "", ""},
		{lifecycle.Event{Kind: lifecycle.Checkpoint, Reason: "other"}, KindStateChanged, "checkpoint", "system"},
		{lifecycle.Event{Kind: "session.future"}, KindStateChanged, "future", "system"},
	}
	for i, tc := range cases {
		e := tc.ev
		e.Session, e.Seat, e.LaunchID = "ses_1", "seat-a", "L1"
		e.Context = map[string]string{"workstream_id": "W1", "correlation_id": "CW-1", "job": "CW-1", "author_name": "not sent"}
		e.TranscriptRef = "host:/var/log/x"
		e.At = time.Date(2026, 12, 18, 1, 2, 3, 0, time.UTC)
		raw, err := Envelope("tether", "h1", "ep1", lifecycle.Entry{Seq: uint64(i + 1), Event: e})
		if err != nil {
			t.Fatal(err)
		}
		if code, msg := checkEnvelope(c, raw); code != "" {
			t.Fatalf("%s: %s %s\n%s", tc.ev.Kind, code, msg, raw)
		}
		var got map[string]any
		_ = json.Unmarshal(raw, &got)
		// every field the fixture has, we have, with the same JSON type
		for k, v := range fx {
			if k == "generation" {
				continue // event generation: the relay sends none (optional)
			}
			gv, ok := got[k]
			if !ok || reflect.TypeOf(gv) != reflect.TypeOf(v) {
				t.Fatalf("%s: field %q missing or of another type (%T vs %T)", tc.ev.Kind, k, gv, v)
			}
		}
		if got["kind"] != tc.kind {
			t.Fatalf("%s mapped to %v", tc.ev.Kind, got["kind"])
		}
		cat, _ := c.lookup(tc.kind)
		cls := got["class"].(map[string]any)
		if cls["category"] != cat.Category || cls["payload_schema"] != cat.PayloadSchema || cls["visibility"] != "environment" {
			t.Fatalf("%s class %v, catalog %+v", tc.ev.Kind, cls, cat)
		}
		p := got["payload"].(map[string]any)
		if tc.kind == KindStateChanged { // state_changed@1 requires entity, to, trigger
			ent, _ := p["entity"].(map[string]any)
			tr, _ := p["trigger"].(map[string]any)
			if ent["type"] != "session" || ent["id"] != "ses_1" || p["to"] != tc.to || tr["kind"] != tc.trig {
				t.Fatalf("%s payload %v", tc.ev.Kind, p)
			}
		} else if p["source"] != "compact" { // session_compacted@1 requires source "compact"
			t.Fatalf("compacted payload %v", p)
		}
		scope := got["scope"].(map[string]any)
		if !reflect.DeepEqual(scope, map[string]any{"launch_id": "L1", "workstream_id": "W1", "task_id": "CW-1"}) {
			t.Fatalf("scope %v", scope)
		}
		if got["corr"].(map[string]any)["correlation_id"] != "CW-1" || got["session_id"] != "ses_1" {
			t.Fatalf("corr/session %v %v", got["corr"], got["session_id"])
		}
		for _, leak := range []string{"transcript", "/var/log/x", "not sent", "author_name"} {
			if strings.Contains(string(raw), leak) {
				t.Fatalf("%s: envelope carries %q: %s", tc.ev.Kind, leak, raw)
			}
		}
		if strings.Contains(fmt.Sprint(p["last_status"]), "\n") {
			t.Fatal("last_status not one line")
		}
	}

	// the service's response fixture decodes into what the relay reads
	rawResp, _ := os.ReadFile("testdata/ingest_response_valid_mixed.json")
	var resp response
	if err := json.Unmarshal(rawResp, &resp); err != nil || len(resp.Results) != 3 || resp.Results[0].Status != "duplicate" || resp.Results[1].Code != "forbidden_kind" {
		t.Fatalf("response fixture: %v %+v", err, resp)
	}
}

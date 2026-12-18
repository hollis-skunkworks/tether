package ledger

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func sessGen(prefix string) (func() string, *atomic.Int32) {
	var n atomic.Int32
	return func() string { return fmt.Sprintf("%s-%d", prefix, n.Add(1)) }, &n
}

func countLines(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	n := 0
	for sc := bufio.NewScanner(f); sc.Scan(); {
		n++
	}
	return n
}

func TestReserveReplayConflict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data", "launches.jsonl")
	l, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	gen, calls := sessGen("s")
	e, existing, err := l.Reserve("ops", "launch-1", "sha256:a", "dev", gen)
	if err != nil || existing || e.State != LaunchReserved || e.Session != "s-1" {
		t.Fatalf("first reserve: %+v existing=%v err=%v", e, existing, err)
	}
	r, existing, err := l.Reserve("ops", "launch-1", "sha256:a", "dev", gen)
	if err != nil || !existing || r.Session != "s-1" {
		t.Fatalf("replay: %+v existing=%v err=%v", r, existing, err)
	}
	if _, _, err := l.Reserve("ops", "launch-1", "sha256:b", "dev", gen); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed input: want ErrConflict, got %v", err)
	}
	// Same launch id in another namespace is a different launch.
	o, existing, err := l.Reserve("other", "launch-1", "sha256:b", "dev", gen)
	if err != nil || existing || o.Session != "s-2" {
		t.Fatalf("other namespace: %+v existing=%v err=%v", o, existing, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("newSession calls = %d, want 2", calls.Load())
	}
	// A replay returns the current outcome, including failure and closure.
	if _, err := l.Transition("ops", "launch-1", LaunchFailed, "spawn: exit 1"); err != nil {
		t.Fatal(err)
	}
	r, existing, _ = l.Reserve("ops", "launch-1", "sha256:a", "dev", gen)
	if !existing || r.State != LaunchFailed || r.Error != "spawn: exit 1" {
		t.Fatalf("replay after failure: %+v", r)
	}
	if _, err := l.Transition("ops", "launch-1", LaunchClosed, ""); err != nil {
		t.Fatal(err)
	}
	r, _, _ = l.Reserve("ops", "launch-1", "sha256:a", "dev", gen)
	if r.State != LaunchClosed || r.Error != "spawn: exit 1" {
		t.Fatalf("replay after close: %+v", r)
	}
	if got, ok := l.BySession("s-1"); !ok || got.LaunchID != "launch-1" || got.State != LaunchClosed {
		t.Fatalf("BySession: %+v %v", got, ok)
	}
	if got := l.List(func(e Launch) bool { return e.Namespace == "other" }); len(got) != 1 || got[0].Session != "s-2" {
		t.Fatalf("List: %+v", got)
	}
	if _, _, err := l.Reserve("ops", "", "sha256:a", "dev", gen); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty launch id: %v", err)
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("file mode: %v %v", fi.Mode(), err)
	}
	di, err := os.Stat(filepath.Dir(path))
	if err != nil || di.Mode().Perm() != 0o700 {
		t.Fatalf("dir mode: %v %v", di.Mode(), err)
	}
}

func TestLegacyLauncherFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "launches.jsonl")
	legacy := `{"principal":"ops-prod","launch_id":"L-legacy","session":"sess-old","seat":"dev","at":"2026-12-01T10:00:00Z"}` + "\n" +
		`{"principal":"ops-prod","launch_id":"L-two","session":"sess-two","seat":"qa","at":"2026-12-02T10:00:00Z"}` + "\n"
	if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	e, ok := l.Get("ops-prod", "L-legacy")
	if !ok || e.State != LaunchStarted || e.Session != "sess-old" || e.Seat != "dev" || e.Fingerprint != "" || e.Namespace != "ops-prod" {
		t.Fatalf("legacy entry: %+v %v", e, ok)
	}
	if e.CreatedAt.IsZero() || e.CreatedAt.Day() != 1 {
		t.Fatalf("legacy created_at: %v", e.CreatedAt)
	}
	gen, calls := sessGen("new")
	r, existing, err := l.Reserve("ops-prod", "L-legacy", "sha256:anything", "dev", gen)
	if err != nil || !existing || r.Session != "sess-old" || calls.Load() != 0 {
		t.Fatalf("legacy replay: %+v existing=%v err=%v calls=%d", r, existing, err, calls.Load())
	}
	if _, err := l.Transition("ops-prod", "L-two", LaunchClosed, ""); err != nil {
		t.Fatal(err)
	}
	l.Close()
	// Mixed legacy + new lines reload correctly.
	l2, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	if e, _ := l2.Get("ops-prod", "L-two"); e.State != LaunchClosed || e.Session != "sess-two" {
		t.Fatalf("after reload: %+v", e)
	}
	if e, ok := l2.BySession("sess-old"); !ok || e.LaunchID != "L-legacy" {
		t.Fatalf("legacy BySession: %+v %v", e, ok)
	}
}

// A crash after Reserve and before Transition (nothing spawned, or spawned but not recorded) must
// still replay the same session on reopen.
func TestCrashBetweenReserveAndTransition(t *testing.T) {
	path := filepath.Join(t.TempDir(), "launches.jsonl")
	l, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	gen, _ := sessGen("s")
	e, _, err := l.Reserve("ops", "L1", "sha256:x", "dev", gen)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate the crash: no Close, no Transition; a fresh process opens the same file.
	l2, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	gen2, calls2 := sessGen("t")
	r, existing, err := l2.Reserve("ops", "L1", "sha256:x", "dev", gen2)
	if err != nil || !existing || r.Session != e.Session || r.State != LaunchReserved || calls2.Load() != 0 {
		t.Fatalf("replay after crash: %+v existing=%v err=%v calls=%d", r, existing, err, calls2.Load())
	}
	if _, err := l2.Transition("ops", "L1", LaunchStarted, ""); err != nil {
		t.Fatal(err)
	}
	l3, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	if r, _ := l3.Get("ops", "L1"); r.State != LaunchStarted || r.Session != e.Session {
		t.Fatalf("after second reopen: %+v", r)
	}
}

func TestConcurrentReserveOneKey(t *testing.T) {
	l, err := OpenLaunches(filepath.Join(t.TempDir(), "launches.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	gen, calls := sessGen("s")
	var wg sync.WaitGroup
	sessions := make([]string, 20)
	errs := make([]error, 20)
	start := make(chan struct{})
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			e, _, err := l.Reserve("ops", "same", "sha256:x", "dev", gen)
			sessions[i], errs[i] = e.Session, err
		}()
	}
	close(start)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("newSession called %d times, want 1", calls.Load())
	}
	for i := range 20 {
		if errs[i] != nil || sessions[i] != "s-1" {
			t.Fatalf("goroutine %d: session %q err %v", i, sessions[i], errs[i])
		}
	}
}

func TestLaunchTransitions(t *testing.T) {
	l, err := OpenLaunches(filepath.Join(t.TempDir(), "launches.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	gen, _ := sessGen("s")
	all := []LaunchState{LaunchReserved, LaunchPrepared, LaunchStarted, LaunchFailed, LaunchClosed}
	want := map[[2]LaunchState]bool{
		{LaunchReserved, LaunchPrepared}: true, {LaunchReserved, LaunchStarted}: true, {LaunchReserved, LaunchFailed}: true, {LaunchReserved, LaunchClosed}: true,
		{LaunchPrepared, LaunchStarted}: true, {LaunchPrepared, LaunchFailed}: true, {LaunchPrepared, LaunchClosed}: true,
		{LaunchStarted, LaunchFailed}: true, {LaunchStarted, LaunchClosed}: true,
		{LaunchFailed, LaunchClosed}: true, {LaunchFailed, LaunchStarted}: true,
	}
	// paths reach each "from" state from reserved.
	reach := map[LaunchState][]LaunchState{
		LaunchReserved: nil,
		LaunchPrepared: {LaunchPrepared},
		LaunchStarted:  {LaunchStarted},
		LaunchFailed:   {LaunchFailed},
		LaunchClosed:   {LaunchClosed},
	}
	n := 0
	for _, from := range all {
		for _, to := range all {
			n++
			id := fmt.Sprintf("L%d", n)
			if _, _, err := l.Reserve("ops", id, "sha256:x", "", gen); err != nil {
				t.Fatal(err)
			}
			for _, s := range reach[from] {
				if _, err := l.Transition("ops", id, s, ""); err != nil {
					t.Fatalf("setup %s: %v", s, err)
				}
			}
			_, err := l.Transition("ops", id, to, "")
			if want[[2]LaunchState{from, to}] {
				if err != nil {
					t.Errorf("%s -> %s: unexpected error %v", from, to, err)
				}
			} else if !errors.Is(err, ErrInvalidTransition) {
				t.Errorf("%s -> %s: want ErrInvalidTransition, got %v", from, to, err)
			}
		}
	}
	if _, err := l.Transition("ops", "missing", LaunchStarted, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	// failed -> started (explicit retry) clears the error.
	l.Reserve("ops", "retry", "sha256:x", "", gen)
	l.Transition("ops", "retry", LaunchFailed, "boom")
	if e, err := l.Transition("ops", "retry", LaunchStarted, ""); err != nil || e.Error != "" {
		t.Fatalf("retry start: %+v %v", e, err)
	}
}

func TestLaunchCompaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "launches.jsonl")
	l, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	gen, _ := sessGen("s")
	for i := range 10 {
		id := fmt.Sprintf("L%d", i)
		l.Reserve("ops", id, "sha256:x", "dev", gen)
		l.Transition("ops", id, LaunchPrepared, "")
		l.Transition("ops", id, LaunchStarted, "")
		if i%2 == 0 {
			l.Transition("ops", id, LaunchFailed, "e")
			l.Transition("ops", id, LaunchClosed, "")
		}
	}
	before := l.List(nil)
	if got := countLines(t, path); got != 40 {
		t.Fatalf("lines before compaction = %d", got)
	}
	if err := l.Compact(); err != nil {
		t.Fatal(err)
	}
	if got := countLines(t, path); got != 10 {
		t.Fatalf("lines after compaction = %d, want 10", got)
	}
	// Appends still work after the file was swapped.
	if _, err := l.Transition("ops", "L1", LaunchClosed, ""); err != nil {
		t.Fatal(err)
	}
	l2, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	after := l2.List(nil)
	if len(after) != len(before) {
		t.Fatalf("launches after compaction: %d vs %d", len(after), len(before))
	}
	for i, e := range after {
		w := before[i]
		if e.LaunchID == "L1" {
			w.State = LaunchClosed
		}
		if e.LaunchID != w.LaunchID || e.State != w.State || e.Session != w.Session || e.Error != w.Error || e.Fingerprint != w.Fingerprint {
			t.Fatalf("entry %d: %+v vs %+v", i, e, w)
		}
	}
}

func TestLaunchAutoCompactOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "launches.jsonl")
	var b strings.Builder
	for range 200 { // one legacy launch recorded 200 times: >4x redundant
		b.WriteString(`{"principal":"p","launch_id":"L","session":"s","seat":"dev","at":"2026-12-01T10:00:00Z"}` + "\n")
	}
	os.WriteFile(path, []byte(b.String()), 0o600)
	l, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := countLines(t, path); got != 1 {
		t.Fatalf("lines after open = %d, want 1", got)
	}
	if e, ok := l.Get("p", "L"); !ok || e.State != LaunchStarted {
		t.Fatalf("entry: %+v", e)
	}
}

func TestLaunchTornLastLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "launches.jsonl")
	l, _ := OpenLaunches(path)
	gen, _ := sessGen("s")
	l.Reserve("ops", "L1", "sha256:x", "dev", gen)
	l.Transition("ops", "L1", LaunchStarted, "")
	l.Close()
	good, _ := os.ReadFile(path)
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	f.WriteString(`{"namespace":"ops","launch_id":"L1","session":"s-1","state":"clo`)
	f.Close()
	l2, err := OpenLaunches(path)
	if err != nil {
		t.Fatal(err)
	}
	if e, _ := l2.Get("ops", "L1"); e.State != LaunchStarted {
		t.Fatalf("torn line applied: %+v", e)
	}
	now, _ := os.ReadFile(path)
	if string(now) != string(good) {
		t.Fatalf("torn tail not truncated:\n%q\nvs\n%q", now, good)
	}
	if _, err := l2.Transition("ops", "L1", LaunchClosed, ""); err != nil {
		t.Fatal(err)
	}
	l3, _ := OpenLaunches(path)
	if e, _ := l3.Get("ops", "L1"); e.State != LaunchClosed {
		t.Fatalf("append after truncation: %+v", e)
	}
}

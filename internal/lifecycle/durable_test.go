package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func openTest(t *testing.T, dir string, o DurableOptions) *DurableJournal {
	t.Helper()
	o.NoSync = o.NoSync || testing.Short()
	j, err := OpenDurable(dir, o)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = j.Close() })
	return j
}

func emit(t *testing.T, j Subscriber, sessions ...string) {
	t.Helper()
	for _, s := range sessions {
		if err := j.Handle(context.Background(), Event{Kind: Exited, Session: s, Seat: "seat", At: time.Unix(1, 0).UTC()}); err != nil {
			t.Fatalf("handle: %v", err)
		}
	}
}

func segFiles(t *testing.T, dir string) []string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(dir, "seg-*.jsonl"))
	slices.Sort(m)
	return m
}

// The Since contract is the same for both journals.
func TestReaderSinceContractBothJournals(t *testing.T) {
	for _, name := range []string{"memory", "durable"} {
		t.Run(name, func(t *testing.T) {
			var j interface {
				Reader
				Subscriber
			}
			if name == "memory" {
				j = NewJournal(3, "e1")
			} else {
				// 3 retained in segments of 1: the same window as the ring
				j = openTest(t, t.TempDir(), DurableOptions{MaxEntries: 3, cacheEntries: 3})
			}
			if out, last, missed := j.Since(0, 10, nil); out != nil || last != 0 || missed || j.HighWater() != 0 || j.Oldest() != 0 {
				t.Fatalf("empty: %v %d %v hw %d oldest %d", out, last, missed, j.HighWater(), j.Oldest())
			}
			emit(t, j, "a", "b", "a", "b", "a")
			out, last, missed := j.Since(0, 10, nil)
			if len(out) != 3 || out[0].Seq != 3 || last != 5 || !missed {
				t.Fatalf("window: %v last %d missed %v", out, last, missed)
			}
			if j.HighWater() != 5 || j.Oldest() != 3 {
				t.Fatalf("hw %d oldest %d", j.HighWater(), j.Oldest())
			}
			if _, _, missed = j.Since(2, 10, nil); missed {
				t.Fatal("after+1 == Oldest is not a miss")
			}
			out, last, missed = j.Since(3, 10, func(e Event) bool { return e.Session == "a" })
			if len(out) != 1 || out[0].Seq != 5 || last != 5 || missed {
				t.Fatalf("filter: %v %d %v", out, last, missed)
			}
			out, last, _ = j.Since(2, 1, nil)
			if len(out) != 1 || out[0].Seq != 3 || last != 3 {
				t.Fatalf("limit: %v %d", out, last)
			}
			if out, last, _ = j.Since(5, 10, nil); len(out) != 0 || last != 5 {
				t.Fatalf("caught up: %v %d", out, last)
			}
		})
	}
}

func TestDurableSeqAndEpochSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	j := openTest(t, dir, DurableOptions{})
	epoch := j.Epoch()
	if epoch == "" {
		t.Fatal("no epoch")
	}
	code := 3
	e := Event{Kind: Exited, Session: "s1", Seat: "seat", LaunchID: "L1", Context: map[string]string{"workstream_id": "W"},
		Incarnation: time.Unix(100, 0).UTC(), Reason: ReasonCrash, LastStatus: "exit 3", ExitCode: &code, Signal: "",
		TranscriptRef: "host:/log", Actor: "system", At: time.Unix(200, 0).UTC()}
	if err := j.Handle(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	emit(t, j, "s2")
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if err := j.Handle(context.Background(), e); err != ErrJournalClosed {
		t.Fatalf("handle after close: %v", err)
	}

	j2 := openTest(t, dir, DurableOptions{})
	if j2.Epoch() != epoch || j2.HighWater() != 2 || j2.Oldest() != 1 {
		t.Fatalf("reopen: epoch %q/%q hw %d oldest %d", j2.Epoch(), epoch, j2.HighWater(), j2.Oldest())
	}
	emit(t, j2, "s3")
	out, last, missed := j2.Since(0, 0, nil)
	if len(out) != 3 || last != 3 || missed {
		t.Fatalf("since: %+v %d %v", out, last, missed)
	}
	got := out[0]
	if got.Seq != 1 || got.RecordedAt.IsZero() || !reflect.DeepEqual(got.Event, e) {
		t.Fatalf("round trip:\n got %+v\nwant %+v", got, e)
	}
	if out[2].Seq != 3 || out[2].Session != "s3" {
		t.Fatalf("seq did not continue: %+v", out[2])
	}
}

func TestDurableTornTailTruncated(t *testing.T) {
	dir := t.TempDir()
	j := openTest(t, dir, DurableOptions{})
	emit(t, j, "a", "b", "c")
	_ = j.Close()
	segs := segFiles(t, dir)
	seg := segs[len(segs)-1]
	before, _ := os.ReadFile(seg)
	// a crash mid-append: half a line, no newline
	f, _ := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0)
	_, _ = f.WriteString(`{"seq":4,"recorded_at":"2026-12-18T00:00:00Z","kind":"session.ex`)
	_ = f.Close()

	j2 := openTest(t, dir, DurableOptions{})
	if j2.HighWater() != 3 {
		t.Fatalf("hw %d", j2.HighWater())
	}
	if after, _ := os.ReadFile(seg); string(after) != string(before) {
		t.Fatalf("torn line not truncated:\n%s", after)
	}
	emit(t, j2, "d")
	_ = j2.Close()
	j3 := openTest(t, dir, DurableOptions{})
	out, _, _ := j3.Since(0, 0, nil)
	if len(out) != 4 || out[3].Seq != 4 || out[3].Session != "d" {
		t.Fatalf("after repair: %+v", out)
	}

	// a torn line followed by a whole one is not a torn tail: refuse rather than guess
	_ = j3.Close()
	raw, _ := os.ReadFile(seg)
	bad := strings.Replace(string(raw), `"seq":2,`, `"seq":2`, 1)
	_ = os.WriteFile(seg, []byte(bad), 0o600)
	if _, err := OpenDurable(dir, DurableOptions{NoSync: true}); err == nil {
		t.Fatal("mid-file damage accepted")
	}
}

func TestDurableCompactionByEntries(t *testing.T) {
	dir := t.TempDir()
	// segments of 2 entries, at most 10 retained, cache of 3 so old reads go to disk
	j := openTest(t, dir, DurableOptions{MaxEntries: 10, NoSync: true, cacheEntries: 3})
	for i := range 50 {
		emit(t, j, fmt.Sprintf("s%d", i+1))
	}
	if j.HighWater() != 50 {
		t.Fatalf("hw %d", j.HighWater())
	}
	oldest := j.Oldest()
	if oldest <= 40 || oldest > 42 {
		t.Fatalf("oldest %d", oldest)
	}
	if n := len(segFiles(t, dir)); n > 6 {
		t.Fatalf("%d segments left", n)
	}
	out, last, missed := j.Since(0, 2, nil)
	if !missed || len(out) != 2 || out[0].Seq != oldest || last != oldest+1 {
		t.Fatalf("behind oldest: %v %d %v", out, last, missed)
	}
	// a disk read with a filter (the cache holds only 48..50)
	out, last, missed = j.Since(oldest-1, 100, func(e Event) bool { return e.Session != "s45" })
	if missed || last != 50 || len(out) != int(50-oldest) {
		t.Fatalf("disk read: %d entries, last %d, missed %v", len(out), last, missed)
	}
	for i, en := range out {
		if i > 0 && en.Seq <= out[i-1].Seq || en.Session == "s45" {
			t.Fatalf("order or filter: %+v", out)
		}
	}
	_ = j.Close()
	j2 := openTest(t, dir, DurableOptions{MaxEntries: 10, NoSync: true})
	if j2.Oldest() != oldest || j2.HighWater() != 50 {
		t.Fatalf("reopen oldest %d hw %d", j2.Oldest(), j2.HighWater())
	}
}

func TestDurableCompactionByBytes(t *testing.T) {
	dir := t.TempDir()
	j := openTest(t, dir, DurableOptions{MaxBytes: 32 << 10, NoSync: true})
	big := strings.Repeat("x", 1000)
	for range 200 {
		if err := j.Handle(context.Background(), Event{Kind: Exited, Session: "s", LastStatus: big}); err != nil {
			t.Fatal(err)
		}
	}
	var total int64
	for _, p := range segFiles(t, dir) {
		st, _ := os.Stat(p)
		total += st.Size()
	}
	if total > 32<<10 || j.Oldest() <= 1 || j.HighWater() != 200 {
		t.Fatalf("bytes %d oldest %d hw %d", total, j.Oldest(), j.HighWater())
	}
}

func TestDurableEpochResetOnlyWhenLogLost(t *testing.T) {
	dir := t.TempDir()
	j := openTest(t, dir, DurableOptions{NoSync: true})
	epoch := j.Epoch()
	_ = j.Close()
	// reopening an empty journal keeps its epoch
	j = openTest(t, dir, DurableOptions{NoSync: true})
	if j.Epoch() != epoch {
		t.Fatal("epoch changed on an empty reopen")
	}
	emit(t, j, "a", "b")
	_ = j.Close()
	// the log is lost: seqs restart, so the epoch must change
	for _, p := range segFiles(t, dir) {
		_ = os.Remove(p)
	}
	j = openTest(t, dir, DurableOptions{NoSync: true})
	if j.Epoch() == epoch || j.HighWater() != 0 {
		t.Fatalf("lost log: epoch %q hw %d", j.Epoch(), j.HighWater())
	}
	emit(t, j, "c")
	if out, _, _ := j.Since(0, 0, nil); len(out) != 1 || out[0].Seq != 1 {
		t.Fatalf("restart at 1: %+v", out)
	}
	epoch = j.Epoch()
	_ = j.Close()
	// the epoch file is lost: a new epoch, the seqs carry on
	_ = os.Remove(filepath.Join(dir, "epoch"))
	j = openTest(t, dir, DurableOptions{NoSync: true})
	if j.Epoch() == epoch || j.HighWater() != 1 {
		t.Fatalf("lost epoch: %q hw %d", j.Epoch(), j.HighWater())
	}
}

func TestDurablePermissions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "journal")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	j := openTest(t, dir, DurableOptions{MaxEntries: 8, NoSync: true})
	emit(t, j, "a", "b", "c")
	st, _ := os.Stat(dir)
	if st.Mode().Perm() != 0o700 {
		t.Fatalf("dir mode %v", st.Mode().Perm())
	}
	files, _ := os.ReadDir(dir)
	if len(files) < 2 {
		t.Fatalf("files: %v", files)
	}
	for _, f := range files {
		fi, _ := f.Info()
		if fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode %v", f.Name(), fi.Mode().Perm())
		}
	}
}

// The empty-but-not-new case: the only retained segment was emptied by a torn-tail repair.
func TestDurableMissedWhenNothingRetained(t *testing.T) {
	dir := t.TempDir()
	j := openTest(t, dir, DurableOptions{MaxEntries: 2, NoSync: true})
	emit(t, j, "a", "b", "c", "d", "e")
	_ = j.Close()
	segs := segFiles(t, dir)
	for _, p := range segs[:len(segs)-1] {
		_ = os.Remove(p)
	}
	last := segs[len(segs)-1]
	_ = os.WriteFile(last, []byte(`{"seq":5,"kind`), 0o600) // only a torn line left
	j = openTest(t, dir, DurableOptions{MaxEntries: 2, NoSync: true})
	if j.HighWater() != 4 || j.Oldest() != 0 {
		t.Fatalf("hw %d oldest %d", j.HighWater(), j.Oldest())
	}
	if _, last, missed := j.Since(1, 10, nil); !missed || last != 4 {
		t.Fatalf("since 1: last %d missed %v", last, missed)
	}
	if _, _, missed := j.Since(4, 10, nil); missed {
		t.Fatal("caught-up reader told it missed")
	}
	emit(t, j, "f")
	if out, _, _ := j.Since(4, 10, nil); len(out) != 1 || out[0].Seq != 5 {
		t.Fatalf("next seq: %+v", out)
	}
}

func TestDurableConcurrentHandleAndSince(t *testing.T) {
	j := openTest(t, t.TempDir(), DurableOptions{MaxEntries: 64, NoSync: true, cacheEntries: 8})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				if err := j.Handle(context.Background(), Event{Kind: Started, Session: fmt.Sprintf("w%d-%d", w, i)}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	stop := make(chan struct{})
	var rd sync.WaitGroup
	rd.Add(1)
	go func() {
		defer rd.Done()
		var cur uint64
		for {
			select {
			case <-stop:
				return
			default:
			}
			out, last, _ := j.Since(cur, 50, nil)
			for i, en := range out {
				if en.Seq <= cur || (i > 0 && en.Seq != out[i-1].Seq+1) {
					t.Errorf("out of order at %d: %d after %d", i, en.Seq, cur)
					return
				}
			}
			cur = last
		}
	}()
	wg.Wait()
	close(stop)
	rd.Wait()
	if j.HighWater() != 400 {
		t.Fatalf("hw %d", j.HighWater())
	}
}

// Event is stored as is. This guard fails when a field is added, so whoever adds it decides
// on purpose that it is not a credential (tokens, secrets and keys never go in Event).
func TestEventFieldsCarryNoCredential(t *testing.T) {
	want := []string{"kind", "session", "seat", "launch_id", "context", "incarnation", "reason", "last_status",
		"exit_code", "signal", "transcript_ref", "actor", "principal", "at"}
	var got []string
	ty := reflect.TypeFor[Event]()
	for i := range ty.NumField() {
		got = append(got, strings.Split(ty.Field(i).Tag.Get("json"), ",")[0])
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Event fields changed: %v\nreview them for credentials, then update this list", got)
	}
	b, _ := json.Marshal(Entry{Seq: 1, Event: Event{Kind: Opened}})
	for _, bad := range []string{"token", "secret", "password", "bearer"} {
		if strings.Contains(strings.ToLower(string(b)), bad) {
			t.Fatalf("entry encoding mentions %q: %s", bad, b)
		}
	}
}

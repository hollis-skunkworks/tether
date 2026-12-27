package lifecycle

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type rec struct {
	mu sync.Mutex
	ev []Event
}

func (r *rec) Handle(_ context.Context, e Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ev = append(r.ev, e)
	return nil
}
func (r *rec) kinds() []Kind {
	r.mu.Lock()
	defer r.mu.Unlock()
	var k []Kind
	for _, e := range r.ev {
		k = append(k, e.Kind)
	}
	return k
}

func TestNilBusIsNoop(t *testing.T) {
	var b *Bus
	b.Emit(Event{Kind: Started})
	b.Subscribe("x", &rec{})
	b.AddPreStart("x", PreStartFunc(func(context.Context, PreStart) (map[string]string, error) { return nil, nil }))
	if env := b.PreStart(context.Background(), PreStart{}); env != nil {
		t.Fatal("nil bus returned env")
	}
	b.Close(time.Second)
}

func TestOrderedKindFilteredOnceEach(t *testing.T) {
	b := New(Options{Log: quiet()})
	all, closed := &rec{}, &rec{}
	b.Subscribe("all", all)
	b.Subscribe("closed", closed, Closed)
	inc := time.Unix(100, 0)
	b.Emit(Event{Kind: Started, Session: "s.1", Incarnation: inc})
	b.Emit(Event{Kind: Exited, Session: "s.1", Incarnation: inc, Reason: ReasonStop})
	b.Emit(Event{Kind: Exited, Session: "s.1", Incarnation: inc, Reason: ReasonStop}) // duplicate
	b.Emit(Event{Kind: Closed, Session: "s.1", Incarnation: inc, Reason: ReasonClosed})
	b.Close(2 * time.Second)
	got := all.kinds()
	want := []Kind{Started, Exited, Closed}
	if len(got) != len(want) {
		t.Fatalf("all: %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order: %v", got)
		}
	}
	if k := closed.kinds(); len(k) != 1 || k[0] != Closed {
		t.Fatalf("filter: %v", k)
	}
}

func TestRetryThenSuccess(t *testing.T) {
	b := New(Options{Log: quiet(), Backoff: time.Millisecond, Retries: 4})
	n := 0
	var mu sync.Mutex
	b.Subscribe("flaky", SubscriberFunc(func(context.Context, Event) error {
		mu.Lock()
		defer mu.Unlock()
		n++
		if n < 3 {
			return errors.New("down")
		}
		return nil
	}))
	b.Emit(Event{Kind: Exited, Session: "s.1"})
	b.Close(2 * time.Second)
	if n != 3 {
		t.Fatalf("tries %d", n)
	}
}

func TestGivesUpAfterRetriesWithoutBlockingOthers(t *testing.T) {
	b := New(Options{Log: quiet(), Backoff: time.Millisecond, Retries: 2})
	calls := 0
	b.Subscribe("dead", SubscriberFunc(func(context.Context, Event) error { calls++; return errors.New("no") }))
	ok := &rec{}
	b.Subscribe("ok", ok)
	b.Emit(Event{Kind: Closed, Session: "s.1"})
	b.Close(2 * time.Second)
	if calls != 2 || len(ok.kinds()) != 1 {
		t.Fatalf("calls %d ok %v", calls, ok.kinds())
	}
}

func TestPreStartMergesAndNeverFails(t *testing.T) {
	b := New(Options{Log: quiet(), PreStartLimit: 50 * time.Millisecond})
	b.AddPreStart("a", PreStartFunc(func(_ context.Context, p PreStart) (map[string]string, error) {
		return map[string]string{"OPS_URL": "u", "bad name": "x", "lower": "x"}, nil
	}))
	b.AddPreStart("fails", PreStartFunc(func(context.Context, PreStart) (map[string]string, error) { return nil, errors.New("boom") }))
	b.AddPreStart("slow", PreStartFunc(func(ctx context.Context, _ PreStart) (map[string]string, error) {
		<-ctx.Done()
		return map[string]string{"SLOW": "1"}, ctx.Err()
	}))
	b.AddPreStart("clash", PreStartFunc(func(context.Context, PreStart) (map[string]string, error) {
		return map[string]string{"OPS_URL": "other", "OPS_TOKEN_FILE": "/t"}, nil
	}))
	start := time.Now()
	env := b.PreStart(context.Background(), PreStart{Session: "s.1", Seat: "s"})
	if time.Since(start) > 2*time.Second {
		t.Fatal("slow hook not bounded")
	}
	if env["OPS_URL"] != "u" || env["OPS_TOKEN_FILE"] != "/t" || len(env) != 2 {
		t.Fatalf("env %v", env)
	}
}

func TestFullQueueDropsInsteadOfBlocking(t *testing.T) {
	b := New(Options{Log: quiet(), Buffer: 1})
	release := make(chan struct{})
	b.Subscribe("stuck", SubscriberFunc(func(context.Context, Event) error { <-release; return nil }))
	done := make(chan struct{})
	go func() {
		for i := 0; i < 50; i++ {
			b.Emit(Event{Kind: Exited, Session: "s", Reason: string(rune('a' + i%26)), Incarnation: time.Unix(int64(i), 0)})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Emit blocked on a stuck subscriber")
	}
	close(release)
	b.Close(2 * time.Second)
}

func TestSelectorsScopeHooksAndSubscribers(t *testing.T) {
	b := New(Options{Log: quiet()})
	sel := Selector(func(s Subject) bool { return s.Principal == "agent:ops/a" })
	all, scoped := &rec{}, &rec{}
	b.Subscribe("all", all)
	b.SubscribeFor("scoped", scoped, sel, Started, Closed)
	var mu sync.Mutex
	var started []string
	b.AddPreStartFor("scoped", PreStartFunc(func(_ context.Context, p PreStart) (map[string]string, error) {
		mu.Lock()
		started = append(started, p.Session)
		mu.Unlock()
		return map[string]string{"OPS_TOKEN_FILE": "/x/" + p.Session}, nil
	}), sel)
	// The caller-supplied context names an Ops principal; only the host-recorded Principal counts.
	spoof := map[string]string{"principal": "agent:ops/a"}
	var wg sync.WaitGroup
	for i, who := range []string{"agent:ops/a", "agent:personal/b", "", "agent:ops/a"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := string(rune('a' + i))
			env := b.PreStart(context.Background(), PreStart{Session: id, Principal: who, Context: spoof})
			if (who == "agent:ops/a") != (len(env) == 1) {
				t.Errorf("%q: env %v", who, env)
			}
			b.Emit(Event{Kind: Started, Session: id, Principal: who, Context: spoof, Incarnation: time.Unix(int64(i+1), 0)})
			b.Emit(Event{Kind: Closed, Session: id, Principal: who, Context: spoof, Incarnation: time.Unix(int64(i+1), 0), Reason: ReasonClosed})
		}()
	}
	wg.Wait()
	b.Close(2 * time.Second)
	if n := len(all.kinds()); n != 8 {
		t.Fatalf("unselected subscriber got %d events", n)
	}
	for _, e := range scoped.ev {
		if e.Principal != "agent:ops/a" {
			t.Fatalf("scoped subscriber saw %q", e.Principal)
		}
	}
	if n := len(scoped.kinds()); n != 4 {
		t.Fatalf("scoped events: %d", n)
	}
	if len(started) != 2 {
		t.Fatalf("pre-start ran for %v", started)
	}
}

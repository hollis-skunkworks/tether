package host

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

type events struct {
	mu sync.Mutex
	ev []lifecycle.Event
}

func (e *events) Handle(_ context.Context, ev lifecycle.Event) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ev = append(e.ev, ev)
	return nil
}

func (e *events) wait(t *testing.T, kind lifecycle.Kind) lifecycle.Event {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		e.mu.Lock()
		for _, ev := range e.ev {
			if ev.Kind == kind {
				e.mu.Unlock()
				return ev
			}
		}
		e.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no %s event; got %v", kind, e.kinds())
	return lifecycle.Event{}
}

func (e *events) kinds() []lifecycle.Kind {
	e.mu.Lock()
	defer e.mu.Unlock()
	var k []lifecycle.Kind
	for _, ev := range e.ev {
		k = append(k, ev.Kind)
	}
	return k
}

func lifecycleHost(t *testing.T) (*Host, *events) {
	t.Helper()
	boot := t.TempDir()
	writeSeat(t, boot, "skills", "concurrent")
	bus := lifecycle.New(lifecycle.Options{Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Backoff: time.Millisecond})
	ev := &events{}
	bus.Subscribe("test", ev)
	bus.AddPreStart("test", lifecycle.PreStartFunc(func(_ context.Context, p lifecycle.PreStart) (map[string]string, error) {
		p.Fact("token_jti", "jti-"+p.Session)
		p.Fact("Bad Name", "x")
		return map[string]string{"OPS_TOKEN_FILE": "/run/" + p.Session + ".tok"}, nil
	}))
	h, err := New(Config{BootRoot: boot, Root: t.TempDir(), Lifecycle: bus, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}})
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.SetService(svc)
	t.Cleanup(func() { h.Shutdown(); bus.Close(time.Second) })
	return h, ev
}

func TestLifecycleOpenStartExitClose(t *testing.T) {
	h, ev := lifecycleHost(t)
	st, err := h.OpenSessionWith(context.Background(), "skills", LaunchOpts{LaunchID: "launch-1", Context: map[string]string{"workstream_id": "workstream:01ABC"}})
	if err != nil {
		t.Fatal(err)
	}
	opened := ev.wait(t, lifecycle.Opened)
	if opened.Session != st.ID || opened.LaunchID != "launch-1" || opened.Context["workstream_id"] != "workstream:01ABC" {
		t.Fatalf("opened: %+v", opened)
	}
	started := ev.wait(t, lifecycle.Started)
	if started.Incarnation.IsZero() {
		t.Fatalf("started has no incarnation: %+v", started)
	}
	// The agent got the launch environment and the hook's addition.
	got, err := os.ReadFile("/proc/" + strconv.Itoa(h.session(st.ID).status().PID) + "/environ")
	if err == nil {
		env := string(got)
		for _, want := range []string{"TETHER_SESSION_ID=" + st.ID, "TETHER_LAUNCH_ID=launch-1", "TETHER_WORKSTREAM_ID=workstream:01ABC", "OPS_TOKEN_FILE=/run/" + st.ID + ".tok"} {
			if !strings.Contains(env, want+"\x00") {
				t.Errorf("agent env lacks %s", want)
			}
		}
	}
	if f := h.session(st.ID).record().LaunchFacts; f["token_jti"] != "jti-"+st.ID || len(f) != 1 {
		t.Errorf("launch facts = %v", f)
	}
	if _, err := h.Stop(st.ID); err != nil {
		t.Fatal(err)
	}
	exited := ev.wait(t, lifecycle.Exited)
	if exited.Reason != lifecycle.ReasonStop || !exited.Incarnation.Equal(started.Incarnation) || exited.LastStatus == "" || !strings.HasPrefix(exited.TranscriptRef, "tether://") {
		t.Fatalf("exited: %+v (started %+v)", exited, started)
	}
	if err := h.ArchiveBy(st.ID, "agent:ops/launcher"); err != nil {
		t.Fatal(err)
	}
	closed := ev.wait(t, lifecycle.Closed)
	if closed.Actor != "agent:ops/launcher" || closed.LaunchID != "launch-1" {
		t.Fatalf("closed: %+v", closed)
	}
}

func TestLifecycleCrashAndRestartIsANewIncarnation(t *testing.T) {
	h, ev := lifecycleHost(t)
	st, err := h.OpenSessionWith(context.Background(), "skills", LaunchOpts{})
	if err != nil {
		t.Fatal(err)
	}
	first := ev.wait(t, lifecycle.Started)
	p, _ := os.FindProcess(h.session(st.ID).status().PID)
	_ = p.Kill()
	crashed := ev.wait(t, lifecycle.Exited)
	if crashed.Reason != lifecycle.ReasonCrash && crashed.Reason != lifecycle.ReasonExit {
		t.Fatalf("exited: %+v", crashed)
	}
	if !crashed.Incarnation.Equal(first.Incarnation) {
		t.Fatalf("exit names a different incarnation: %v vs %v", crashed.Incarnation, first.Incarnation)
	}
	// The host restarts a crashed agent after a backoff; the new run is a new incarnation.
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		n := 0
		for _, k := range ev.kinds() {
			if k == lifecycle.Started {
				n++
			}
		}
		if n >= 2 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no second Started: %v", ev.kinds())
}

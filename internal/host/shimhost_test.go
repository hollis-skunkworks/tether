package host

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/sqlitestore"

	"github.com/hollis-skunkworks/tether/internal/sockdir"
)

type liveHost struct {
	h   *Host
	svc *chat.Service
	st  *sqlitestore.Store
}

func startHost(t *testing.T, boot, root, shims string) liveHost {
	t.Helper()
	h, err := New(Config{BootRoot: boot, Root: root, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}},
		Shim:     []string{os.Args[0]}, ShimDir: shims})
	if err != nil {
		t.Fatal(err)
	}
	st, err := sqlitestore.Open(context.Background(), filepath.Join(root, "data", "chat.db"))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: st, Control: h.Control(st)})
	if err != nil {
		t.Fatal(err)
	}
	h.SetService(svc)
	return liveHost{h, svc, st}
}

// restart is a deploy: the host goes, leaving its agents running.
func (l liveHost) restart() {
	l.h.BeginShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = l.svc.Close(ctx)
	l.h.Shutdown()
	_ = l.st.Close()
}

func (l liveHost) stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = l.svc.Close(ctx)
	l.h.Shutdown()
	_ = l.st.Close()
}

func (l liveHost) finalTexts(t *testing.T, conv string) string {
	t.Helper()
	w, err := l.svc.History(context.Background(), conv, chat.HistoryOptions{Runs: 20})
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, ev := range w.Events {
		if ev.Verb == "part.end" && len(ev.Final) > 0 {
			var f struct {
				Text string `json:"text"`
			}
			if json.Unmarshal(ev.Final, &f) == nil {
				b.WriteString(f.Text + "|")
			}
		}
	}
	return b.String()
}

// The agent keeps running across a host restart; a turn in flight is finished and its reply
// shows in the conversation; the next turn goes to the same process.
func TestAgentOutlivesHostRestart(t *testing.T) {
	boot, root := t.TempDir(), t.TempDir()
	shims := sockdir.New(t) // short: unix socket paths are limited
	writeSeat(t, boot, "designer", "continuity")

	ctx := context.Background()
	a := startHost(t, boot, root, shims)
	st, err := a.h.OpenSession(ctx, "designer")
	if err != nil {
		t.Fatal(err)
	}
	s := a.h.session(st.ID)
	if err := s.ensureRunning(); err != nil {
		t.Fatal(err)
	}
	pid := s.status().PID
	if _, err := a.svc.Submit(ctx, st.ConversationID, chat.Turn{Text: "slow"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond) // "part one" is out; " part two" comes later
	runBefore := s.status().ActiveRun
	if runBefore == "" {
		t.Fatal("no active run before the restart")
	}
	a.restart()

	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("the agent did not outlive the host: %v", err)
	}

	b := startHost(t, boot, root, shims)
	defer func() {
		b.stop() // an ordinary stop ends the agent and its shim
		gone := time.Now().Add(5 * time.Second)
		for time.Now().Before(gone) && syscall.Kill(pid, 0) == nil {
			time.Sleep(50 * time.Millisecond)
		}
		if syscall.Kill(pid, 0) == nil {
			t.Errorf("agent %d still running after the host stopped", pid)
		}
		if left, _ := filepath.Glob(filepath.Join(shims, "*")); len(left) != 0 {
			t.Errorf("shim files left: %v", left)
		}
	}()
	s2 := b.h.session(st.ID)
	if got := s2.status(); got.PID != pid || got.State == StateStopped {
		t.Fatalf("after restart: pid %d state %s, want pid %d running", got.PID, got.State, pid)
	}
	// The turn in flight keeps its run id across the reattach (the launch view's active_run, a steer's
	// message_id), instead of an empty one.
	if got := s2.status(); got.State == StateRunning && got.ActiveRun != runBefore {
		t.Fatalf("after reattach: active_run %q, want %q", got.ActiveRun, runBefore)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(b.finalTexts(t, st.ConversationID), "part two") {
		time.Sleep(50 * time.Millisecond)
	}
	if txt := b.finalTexts(t, st.ConversationID); !strings.Contains(txt, "part two") {
		t.Fatalf("the reply finished during the restart is not in the conversation: %q", txt)
	}
	for time.Now().Before(deadline) && s2.status().State == StateRunning {
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := b.svc.Submit(ctx, st.ConversationID, chat.Turn{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	for time.Now().Before(deadline) && !strings.Contains(b.finalTexts(t, st.ConversationID), "Hi there") {
		time.Sleep(50 * time.Millisecond)
	}
	if got := s2.status().PID; got != pid {
		t.Fatalf("the next turn ran in pid %d, want %d", got, pid)
	}
	if !strings.Contains(b.finalTexts(t, st.ConversationID), "Hi there") {
		t.Fatal("the next turn did not answer")
	}
	for time.Now().Before(deadline) && s2.status().State == StateRunning {
		time.Sleep(50 * time.Millisecond)
	}
	before := b.finalTexts(t, st.ConversationID)
	if n := b.h.compactAll(ctx); n == 0 {
		t.Fatal("compaction deleted nothing (finished runs have deltas)")
	}
	if after := b.finalTexts(t, st.ConversationID); after != before {
		t.Fatalf("compaction changed what is drawn:\n%q\n%q", before, after)
	}
}

// An agent that exits on its own is started again after a short wait.
func TestCrashedAgentRestarts(t *testing.T) {
	h := testHost(t)
	s := newSession(h, Record{ID: newID("skills"), Seat: "skills", CreatedAt: time.Now()})
	h.sessions[s.rec.ID] = s
	if err := s.ensureRunning(); err != nil {
		t.Fatal(err)
	}
	first := s.status().PID
	p, _ := os.FindProcess(first)
	_ = p.Kill()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if st := s.status(); st.State == StateIdle && st.PID != first {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("not restarted: %+v", s.status())
}

// A record written before shim pids were kept (no shim.pid) gets it on reattach, from the socket.
func TestReattachRecordsShimPID(t *testing.T) {
	boot, root := t.TempDir(), t.TempDir()
	shims := sockdir.New(t)
	writeSeat(t, boot, "designer", "continuity")
	a := startHost(t, boot, root, shims)
	st, err := a.h.OpenSession(context.Background(), "designer")
	if err != nil {
		t.Fatal(err)
	}
	s := a.h.session(st.ID)
	if err := s.ensureRunning(); err != nil {
		t.Fatal(err)
	}
	want := s.record().Shim.PID
	if want == 0 {
		t.Skip("no shim pid on this platform")
	}
	s.update(func(r *Record) { r.Shim.PID = 0 }) // as a pre-pid host left it
	if err := a.h.persistDurable(); err != nil {
		t.Fatal(err)
	}
	a.restart()
	b := startHost(t, boot, root, shims)
	defer b.stop()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if r := b.h.session(st.ID).record(); r.Shim != nil && r.Shim.PID == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("shim pid after reattach = %d, want %d", b.h.session(st.ID).record().Shim.PID, want)
}

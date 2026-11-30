package host

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	"github.com/hollis-labs/libs/ui/ui-go/chatstream"
	"github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

func reliabilityService(t *testing.T, h *Host, loop bool) *chat.Service {
	t.Helper()
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Grants: h, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	if loop {
		h.SetService(svc)
	} else {
		h.svc = svc
	}
	t.Cleanup(func() {
		h.BeginShutdown()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = svc.Close(ctx)
		h.Shutdown()
	})
	return svc
}

func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func TestTelemetryMetadataExcludedAndHistoryPreserved(t *testing.T) {
	h := testHost(t)
	raw := json.RawMessage(`{"sessionUpdate":"usage_update","used":0,"size":1000,"cost":{"amount":0.25,"currency":"USD","_meta":{"report":"private"}},"_meta":{"report":"private"}}`)
	got := usageContext(raw)
	if strings.Contains(string(got), "private") || strings.Contains(string(got), "sessionUpdate") {
		t.Fatalf("metadata leaked: %s", got)
	}
	var decoded map[string]any
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["used"] != float64(0) || decoded["size"] != float64(1000) {
		t.Fatalf("context fields lost: %s", got)
	}
	record := RunRecord{SessionID: "s", Context: got, Usage: json.RawMessage(`{"inputTokens":7,"outputTokens":3}`), EndedAt: time.Now()}
	b, _ := json.Marshal(record)
	b = append(b, '\n')
	old := filepath.Join(h.cfg.Root, "telemetry", "2020-01-01.jsonl")
	if err := os.WriteFile(old, b, 0o600); err != nil {
		t.Fatal(err)
	}
	before, err := h.SessionUsage("s")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.compressTelemetry(time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(old + ".gz"); err != nil {
		t.Fatal(err)
	}
	after, err := h.SessionUsage("s")
	if err != nil {
		t.Fatal(err)
	}
	if after.Input != before.Input || after.Output != before.Output || after.Cost == nil || *after.Cost != 0.25 || after.ContextSize != 1000 {
		t.Fatalf("usage changed: before=%+v after=%+v", before, after)
	}
	// A crash after publishing gzip but before removing the source must not double bill.
	if err := os.WriteFile(old, b, 0o600); err != nil {
		t.Fatal(err)
	}
	both, err := h.SessionUsage("s")
	if err != nil {
		t.Fatal(err)
	}
	if both.Input != after.Input || both.Output != after.Output {
		t.Fatalf("duplicate archive counted: %+v", both)
	}
}

func TestLateCardErrorIdentities(t *testing.T) {
	for _, body := range []string{
		`{"result":{"isError":true,"structuredContent":{"id":"late","status":"abandoned"}}}`,
		`{"result":{"isError":true,"content":[{"type":"text","text":"timeout"},{"type":"text","text":"{\"id\":\"late\"}"}]}}`,
		`{"error":{"code":-32603,"data":{"id":"late","status":"expired"}}}`,
	} {
		if got := heldCardIDs([]byte(body)); strings.Join(got, ",") != "late" {
			t.Fatalf("ids=%v for %s", got, body)
		}
	}
	if got := heldCardIDs([]byte(`{"result":{"isError":true,"structuredContent":{"id":"answered","status":"submitted"}}}`)); got != nil {
		t.Fatalf("answered card tracked: %v", got)
	}
}

func TestQueueBusyFIFOAndPause(t *testing.T) {
	h := testHost(t)
	reliabilityService(t, h, true)
	ctx := context.Background()
	first, err := h.SendToSeatQueued(ctx, "designer", "", "long", false)
	if err != nil {
		t.Fatal(err)
	}
	s := h.session(first.Session)
	eventually(t, func() bool { return s.status().State == StateRunning })
	if _, err := h.SendToSeatQueued(ctx, "designer", first.Session, "strict", false); !errors.Is(err, chat.ErrBusy) {
		t.Fatalf("strict: %v", err)
	}
	second, err := h.SendToSeatQueued(ctx, "designer", first.Session, "long second", true)
	if err != nil || !second.Queued {
		t.Fatalf("queue: %+v %v", second, err)
	}
	third, err := h.SendToSeatQueued(ctx, "designer", first.Session, "hello third", true)
	if err != nil || !third.Queued {
		t.Fatalf("queue: %+v %v", third, err)
	}
	// Check persistence through the public loader without starting another host.
	reloaded, err := New(h.cfg)
	if err != nil {
		t.Fatal(err)
	}
	queued := reloaded.session(first.Session).record().Queue
	if len(queued) != 2 || queued[0].ID != second.QueueID || queued[1].ID != third.QueueID {
		t.Fatalf("persisted order: %+v", queued)
	}
	s.mu.Lock()
	running := s.cur
	s.mu.Unlock()
	running.Cancel()
	eventually(t, func() bool {
		r := s.record()
		return len(r.Queue) == 1 && r.Queue[0].ID == third.QueueID && s.status().State == StateRunning
	})
	if _, err := h.Stop(first.Session); err != nil {
		t.Fatal(err)
	}
	s.drainQueue(ctx)
	if rec := s.record(); !rec.QueuePaused || len(rec.Queue) != 1 {
		t.Fatalf("stopped queue: %+v", rec)
	}
	if _, err := h.Start(first.Session); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(s.record().Queue) == 0 && s.status().State == StateIdle })
}

func TestQueueHTTPAndDelete(t *testing.T) {
	h := testHost(t)
	reliabilityService(t, h, false)
	first, err := h.SendToSeatQueued(context.Background(), "designer", "", "long", false)
	if err != nil {
		t.Fatal(err)
	}
	handler := h.Handler(http.NotFoundHandler(), "token")
	req := httptest.NewRequest("POST", "/seats/designer/send", strings.NewReader(`{"text":"next","queue":true}`))
	req.Header.Set("Authorization", "Bearer token")
	out := httptest.NewRecorder()
	handler.ServeHTTP(out, req)
	var result SendResult
	if out.Code != 202 || json.Unmarshal(out.Body.Bytes(), &result) != nil || !result.Queued || result.RunID != "" {
		t.Fatalf("response: %d %s", out.Code, out.Body.String())
	}
	req = httptest.NewRequest("DELETE", "/sessions/"+first.Session+"/queue/"+result.QueueID, nil)
	req.Header.Set("Authorization", "Bearer token")
	out = httptest.NewRecorder()
	handler.ServeHTTP(out, req)
	if out.Code != 204 || len(h.session(first.Session).record().Queue) != 0 {
		t.Fatalf("delete: %d", out.Code)
	}
}

func TestStandingApprovalPersistApplyAndRevoke(t *testing.T) {
	h := testHost(t)
	reliabilityService(t, h, false)
	ctx := context.Background()
	first, err := h.SendToSeatQueued(ctx, "designer", "", "approve", false)
	if err != nil {
		t.Fatal(err)
	}
	var pending []ApprovalView
	eventually(t, func() bool { pending, _ = h.Approvals(ctx); return len(pending) > 0 })
	if pending[0].Tool != "Write" || !pending[0].Always {
		t.Fatalf("descriptor: %+v", pending[0])
	}
	result := h.AnswerApprovals(ctx, []ApprovalRef{{ConversationID: pending[0].ConversationID, ApprovalID: pending[0].ApprovalID}}, chat.Decision{Allow: true, Scope: chat.ScopeAlways})
	if result[0].Error != "" {
		t.Fatal(result[0].Error)
	}
	g, err := loadGrants(h.cfg.Root)
	if err != nil {
		t.Fatal(err)
	}
	if len(g.items) != 1 || g.items[0].Seat != "designer" || g.items[0].Tool != "Write" {
		t.Fatalf("grants: %+v", g.items)
	}
	s := h.session(first.Session)
	eventually(t, func() bool { return s.status().State == StateIdle })
	// The next permission is answered without a new pending approval.
	eventually(t, func() bool {
		_, err = h.SendToSeatQueued(ctx, "designer", first.Session, "approve again", false)
		return err == nil
	})
	eventually(t, func() bool { u, _ := h.SessionUsage(first.Session); return u.Turns >= 2 })
	if err := h.RevokeToolGrant("designer", "Write"); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		_, err = h.SendToSeatQueued(ctx, "designer", first.Session, "approve after revoke", false)
		return err == nil
	})
	eventually(t, func() bool { pending, _ = h.Approvals(ctx); return len(pending) > 0 })
	result = h.AnswerApprovals(ctx, []ApprovalRef{{ConversationID: pending[0].ConversationID, ApprovalID: pending[0].ApprovalID}}, chat.Decision{Allow: false, Scope: chat.ScopeOnce})
	if result[0].Error != "" {
		t.Fatal(result[0].Error)
	}
}

func TestStallCancellationAndApprovalWaitExemption(t *testing.T) {
	h := testHost(t)
	h.cfg.StallAfter = time.Second
	h.cfg.StallCancelAfter = 2 * time.Second
	reliabilityService(t, h, false)
	first, err := h.SendToSeatQueued(context.Background(), "designer", "", "long", false)
	if err != nil {
		t.Fatal(err)
	}
	s := h.session(first.Session)
	eventually(t, func() bool { return s.status().State == StateRunning })
	s.checkStall(time.Now().Add(3 * time.Second))
	eventually(t, func() bool { return s.status().State == StateIdle })
	eventually(t, func() bool {
		_, err = h.SendToSeatQueued(context.Background(), "designer", first.Session, "approve", false)
		return err == nil
	})
	eventually(t, func() bool { return s.status().State == StateWaiting })
	s.checkStall(time.Now().Add(time.Hour))
	if s.status().State != StateWaiting {
		t.Fatal("approval wait was interrupted")
	}
	s.mu.Lock()
	cur := s.cur
	s.mu.Unlock()
	cur.mu.Lock()
	cancelled := cur.cancelled
	cur.mu.Unlock()
	if cancelled {
		t.Fatal("approval wait was cancelled")
	}
}

func TestStallRestartUnresponsiveAgent(t *testing.T) {
	h := testHost(t)
	h.cfg.StallAfter = time.Second
	h.cfg.StallCancelAfter = 2 * time.Second
	h.cfg.StallRestartAfter = time.Second
	reliabilityService(t, h, false)
	first, err := h.SendToSeatQueued(context.Background(), "designer", "", "deaf", false)
	if err != nil {
		t.Fatal(err)
	}
	s := h.session(first.Session)
	eventually(t, func() bool { return s.status().State == StateRunning })
	pid := s.status().PID
	now := time.Now().Add(3 * time.Second)
	s.checkStall(now)
	s.checkStall(now.Add(2 * time.Second))
	eventually(t, func() bool { st := s.status(); return st.State == StateIdle && st.PID != pid })
}

func TestStallDefaultOnlyNotifies(t *testing.T) {
	h := testHost(t)
	reliabilityService(t, h, false)
	first, err := h.SendToSeatQueued(context.Background(), "designer", "", "long", false)
	if err != nil {
		t.Fatal(err)
	}
	s := h.session(first.Session)
	eventually(t, func() bool { return s.status().State == StateRunning })
	s.checkStall(time.Now().Add(time.Hour))
	s.mu.Lock()
	cur := s.cur
	s.mu.Unlock()
	cur.mu.Lock()
	warned, cancelled := cur.stallWarned, cur.cancelled
	cur.mu.Unlock()
	if !warned || cancelled {
		t.Fatalf("warned=%v cancelled=%v", warned, cancelled)
	}
}

func TestQueueContinuesAfterHostReattachment(t *testing.T) {
	boot, root := t.TempDir(), t.TempDir()
	shims, err := os.MkdirTemp("", "queue-shim")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(shims) }()
	writeSeat(t, boot, "designer", "continuity")
	a := startHost(t, boot, root, shims)
	first, err := a.h.SendToSeatQueued(context.Background(), "designer", "", "slow", false)
	if err != nil {
		a.stop()
		t.Fatal(err)
	}
	eventually(t, func() bool { return a.h.session(first.Session).status().State == StateRunning })
	queued, err := a.h.SendToSeatQueued(context.Background(), "designer", first.Session, "echo-count", true)
	if err != nil || !queued.Queued {
		a.stop()
		t.Fatalf("queue: %+v %v", queued, err)
	}
	a.restart()
	b := startHost(t, boot, root, shims)
	defer b.stop()
	eventually(t, func() bool {
		s := b.h.session(first.Session)
		return len(s.record().Queue) == 0 && strings.Contains(b.finalTexts(t, s.record().ConversationID), "blocks=1")
	})
}

func TestStandingGrantDoesNotCrossSeats(t *testing.T) {
	h := testHost(t)
	reliabilityService(t, h, false)
	h.grants.items = []ToolGrant{{Seat: "designer", Tool: "Write", CreatedAt: time.Now()}}
	result, err := h.SendToSeatQueued(context.Background(), "skills", "", "approve", false)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return h.session(result.Session).status().State == StateWaiting })
	// The session shows waiting a moment before its approval is listed: wait for the listing.
	var pending []ApprovalView
	eventually(t, func() bool {
		pending, _ = h.Approvals(context.Background())
		return len(pending) > 0
	})
	if len(pending) != 1 || pending[0].Seat != "skills" {
		t.Fatalf("approval escaped seat scope: %+v", pending)
	}
}

// After Stop, a turn whose prompt the agent never answers must not leave the session refusing new
// turns while the chat reads idle (busy-wire check 7). A turn that was not stopped still refuses.
func TestNewTurnAfterStopIsNotRefused(t *testing.T) {
	h := testHost(t)
	reliabilityService(t, h, false)
	prev := stoppedSettle
	stoppedSettle = 300 * time.Millisecond
	t.Cleanup(func() { stoppedSettle = prev })
	first, err := h.SendToSeatQueued(context.Background(), "designer", "", "deaf", false)
	if err != nil {
		t.Fatal(err)
	}
	s := h.session(first.Session)
	eventually(t, func() bool { return s.status().State == StateRunning })
	if _, err := s.Start(context.Background(), chat.Turn{Text: "hello", RunID: "run_x"}); !errors.Is(err, chat.ErrBusy) {
		t.Fatalf("a turn that was not stopped must keep the session busy: %v", err)
	}
	s.mu.Lock()
	old := s.cur
	s.mu.Unlock()
	old.Cancel() // the agent ignores it: its prompt is never answered
	began := time.Now()
	run, err := s.Start(context.Background(), chat.Turn{Text: "hello", RunID: "run_2"})
	if err != nil {
		t.Fatalf("new turn after Stop: %v", err)
	}
	if waited := time.Since(began); waited < stoppedSettle {
		t.Fatalf("the new turn did not wait for the stopped one (%v)", waited)
	}
	var last chatstream.Event
	for ev, err := range run.Events() {
		if err != nil {
			t.Fatal(err)
		}
		last = ev
	}
	if last.Verb != chatstream.VerbRunFinish {
		t.Fatalf("new turn ended with %s", last.Verb)
	}
}

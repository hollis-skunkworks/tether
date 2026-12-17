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
	"github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

func checkpointService(t *testing.T, h *Host, raw chat.Control, intercept chat.Intercept) *chat.Service {
	t.Helper()
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Control: h.Control(raw), Log: streamhub.NewMemoryLog(), Intercept: intercept})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	t.Cleanup(func() { _ = svc.Close(context.Background()) })
	return svc
}

func checkpointSession(t *testing.T, h *Host, svc *chat.Service, seat string) *session {
	t.Helper()
	s := newSession(h, Record{ID: newID(seat), Seat: seat, CreatedAt: time.Now()})
	h.mu.Lock()
	h.sessions[s.rec.ID] = s
	h.mu.Unlock()
	v, err := svc.EnsureConversation(context.Background(), s.rec.ID)
	if err != nil {
		t.Fatal(err)
	}
	s.update(func(r *Record) { r.ConversationID = v.ConversationID })
	if _, err := h.Start(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	return s
}

func checkpointIdle(t *testing.T, svc *chat.Service, s *session) {
	t.Helper()
	eventually(t, func() bool {
		v, err := svc.Conversation(context.Background(), s.record().ConversationID)
		return err == nil && v.ActiveRun == nil && s.status().State == StateIdle
	})
}

func TestMaintenanceWinsDirectChatAdmissionRace(t *testing.T) {
	h := testHost(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	svc := checkpointService(t, h, memstore.NewControl(), func(_ context.Context, turn *chat.Turn) chat.Outcome {
		if turn.Text == "racing request" {
			close(entered)
			<-resume
		}
		return chat.Continue()
	})
	s := checkpointSession(t, h, svc, "designer")
	other := checkpointSession(t, h, svc, "skills")
	ctx := context.Background()
	if _, err := svc.Submit(ctx, other.record().ConversationID, chat.Turn{Text: "long"}); err != nil {
		t.Fatal(err)
	}
	pid, otherPID := s.status().PID, other.status().PID
	a, _, err := svc.Attach(ctx, s.record().ConversationID, chat.RoleController, chat.StreamDeltas)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := svc.SubmitAs(ctx, s.record().ConversationID, chat.Submission{Attachment: a.ID, Text: "racing request"})
		result <- err
	}()
	<-entered
	if _, err := h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
		t.Fatal(err)
	}
	close(resume)
	if err := <-result; !errors.Is(err, ErrMaintenance) {
		t.Fatalf("admission = %v", err)
	}
	if s.status().PID != pid || other.status().PID != otherPID || other.status().State != StateRunning {
		t.Fatal("hold interrupted an agent")
	}
	if _, err := svc.Reset(ctx, s.rec.ID, ""); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("direct reset = %v", err)
	}
	if err := h.Archive(s.rec.ID); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("archive = %v", err)
	}
	if _, err := h.SetAsk(ctx, s.rec.ID, true); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("ask = %v", err)
	}
	if _, err := h.Stop(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SubmitAs(ctx, s.record().ConversationID, chat.Submission{Attachment: a.ID, Text: "after stop"}); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("stopped direct chat = %v", err)
	}
	if _, err := h.SendToSeatQueued(ctx, "designer", s.rec.ID, "after stop", false); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("host send = %v", err)
	}
	if s.status().State != StateStopped {
		t.Fatal("held submission restarted the agent")
	}
	if _, err := h.Start(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if !s.record().MaintenanceHold || !s.record().QueuePaused {
		t.Fatal("operator start released the hold or queue")
	}
	if _, err := h.SetMaintenance(ctx, s.rec.ID, false); err != nil {
		t.Fatal(err)
	}
	if s.record().QueuePaused {
		t.Fatal("previous unpaused queue state not restored")
	}
}

type blockedBeginControl struct {
	chat.Control
	entered chan struct{}
	resume  chan struct{}
}

func (c blockedBeginControl) BeginRun(ctx context.Context, id, run, attachment string, now time.Time, ttl time.Duration) (chat.LeaseChange, error) {
	out, err := c.Control.BeginRun(ctx, id, run, attachment, now, ttl)
	if err == nil {
		close(c.entered)
		<-c.resume
	}
	return out, err
}

func TestMaintenanceRefusesAdmittedRunBeforeRunnerStarts(t *testing.T) {
	h := testHost(t)
	c := blockedBeginControl{memstore.NewControl(), make(chan struct{}), make(chan struct{})}
	svc := checkpointService(t, h, c, nil)
	s := checkpointSession(t, h, svc, "designer")
	pid := s.status().PID
	submitted := make(chan error, 1)
	go func() {
		_, err := svc.Submit(context.Background(), s.record().ConversationID, chat.Turn{Text: "long"})
		submitted <- err
	}()
	<-c.entered
	if s.status().ActiveRun != "" {
		t.Fatal("test did not reach admission-before-runner window")
	}
	held := make(chan error, 1)
	go func() { _, err := h.SetMaintenance(context.Background(), s.rec.ID, true); held <- err }()
	close(c.resume)
	if err := <-submitted; err != nil {
		t.Fatal(err)
	}
	if err := <-held; !errors.Is(err, chat.ErrBusy) {
		t.Fatalf("hold = %v", err)
	}
	if s.record().MaintenanceHold || s.status().PID != pid {
		t.Fatal("refused hold changed the running session")
	}
}

func TestMaintenanceCheckpointGuards(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	ctx := context.Background()
	for _, blocker := range []string{"queue", "card", "lifecycle", "mcp"} {
		t.Run(blocker, func(t *testing.T) {
			pid := s.status().PID
			var release func()
			switch blocker {
			case "queue":
				s.update(func(r *Record) { r.Queue = []QueuedTurn{{ID: "waiting", Text: "retain"}} })
				release = func() { s.update(func(r *Record) { r.Queue = nil }) }
			case "card":
				s.holdCards([]string{"unanswered"})
				release = func() { s.dropCards([]string{"unanswered"}) }
			case "lifecycle":
				release, _ = s.beginLifecycle(false)
			case "mcp":
				release, _ = s.beginMCP("tools/call")
			}
			defer release()
			if _, err := h.SetMaintenance(ctx, s.rec.ID, true); !errors.Is(err, chat.ErrBusy) {
				t.Fatalf("hold = %v", err)
			}
			if s.record().MaintenanceHold || s.status().PID != pid {
				t.Fatal("refused hold changed process")
			}
		})
	}
	if _, err := svc.Submit(ctx, s.record().ConversationID, chat.Turn{Text: "approve"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return s.status().State == StateWaiting })
	if _, err := h.SetMaintenance(ctx, s.rec.ID, true); !errors.Is(err, chat.ErrBusy) {
		t.Fatalf("approval hold = %v", err)
	}
	if s.status().State != StateWaiting {
		t.Fatal("hold cancelled approval")
	}
}

func TestMaintenanceNativeStrictResumeAndHandoff(t *testing.T) {
	for _, seat := range []string{"designer", "skills"} {
		t.Run(seat, func(t *testing.T) {
			h := testHost(t)
			svc := checkpointService(t, h, memstore.NewControl(), nil)
			s := checkpointSession(t, h, svc, seat)
			ctx := context.Background()
			original := s.record()
			if _, err := h.SetNative(s.rec.ID, NativeState{}); err == nil {
				t.Fatal("native changed without held/stopped")
			}
			if _, err := h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
				t.Fatal(err)
			}
			if _, err := h.SetNative(s.rec.ID, NativeState{}); err == nil {
				t.Fatal("native changed while process running")
			}
			if _, err := h.Stop(s.rec.ID); err != nil {
				t.Fatal(err)
			}
			// Strict with no handoff: a failed resume is an error, and nothing is lost.
			if _, err := h.SetNative(s.rec.ID, NativeState{NativeRef: "foreign-native", StrictResume: true}); err != nil {
				t.Fatal(err)
			}
			if _, err := h.Start(s.rec.ID); err == nil || !strings.Contains(err.Error(), "strict resume") {
				t.Fatalf("strict resume = %v", err)
			}
			if s.record().NativeRef != "foreign-native" || s.status().State != StateStopped {
				t.Fatal("strict failure lost native selection")
			}
			// Operator rollback resumes the exact original ID, without a fresh fallback.
			if _, err := h.SetNative(s.rec.ID, NativeState{NativeRef: original.NativeRef, StrictResume: true, PendingHandoff: "checkpoint"}); err != nil {
				t.Fatal(err)
			}
			if _, err := h.Start(s.rec.ID); err != nil {
				t.Fatal(err)
			}
			if s.record().NativeRef != original.NativeRef || s.record().ConversationID != original.ConversationID {
				t.Fatal("rollback changed identity")
			}
			if _, err := h.SetMaintenance(ctx, s.rec.ID, false); err != nil {
				t.Fatal(err)
			}
			for i, want := range []string{"blocks=2", "blocks=1"} {
				if _, err := svc.Submit(ctx, original.ConversationID, chat.Turn{Text: "echo-count"}); err != nil {
					t.Fatal(err)
				}
				checkpointIdle(t, svc, s)
				history, err := svc.History(ctx, original.ConversationID, chat.HistoryOptions{Runs: 1})
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, ev := range history.Events {
					if strings.Contains(string(ev.Final), want) {
						found = true
					}
				}
				if !found {
					t.Fatalf("turn %d missing %s", i, want)
				}
			}
			if s.record().PendingHandoff != "" {
				t.Fatal("acknowledged handoff not consumed")
			}
		})
	}
}

func TestMaintenanceHoldPersists(t *testing.T) {
	boot, root := t.TempDir(), t.TempDir()
	shims, err := os.MkdirTemp("", "hold-shim")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(shims)
	writeSeat(t, boot, "designer", "continuity")
	a := startHost(t, boot, root, shims)
	s := checkpointSession(t, a.h, a.svc, "designer")
	ctx := context.Background()
	s.pauseQueue(true)
	if _, err := a.h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
		a.stop()
		t.Fatal(err)
	}
	if _, err := a.h.Stop(s.rec.ID); err != nil {
		a.stop()
		t.Fatal(err)
	}
	if _, err := a.h.SetNative(s.rec.ID, NativeState{NativeRef: s.record().NativeRef, StrictResume: true, PendingHandoff: "restore checkpoint"}); err != nil {
		a.stop()
		t.Fatal(err)
	}
	rec := s.record()
	a.restart()
	b := startHost(t, boot, root, shims)
	defer b.stop()
	s = b.h.session(rec.ID)
	if !s.record().MaintenanceHold || s.record().PendingHandoff != "restore checkpoint" || !s.record().StrictResume {
		t.Fatal("checkpoint not restored")
	}
	if _, err := b.svc.Submit(ctx, rec.ConversationID, chat.Turn{Text: "blocked"}); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("restart admission = %v", err)
	}
	if _, err := b.h.SetMaintenance(ctx, rec.ID, false); err != nil {
		t.Fatal(err)
	}
	if !s.record().QueuePaused {
		t.Fatal("original queue pause not preserved")
	}
}

func TestMaintenanceHTTPAndMCP(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	h.cfg.SurfaceMCP = "http://unreachable.invalid/mcp"
	s.mu.Lock()
	s.mcpToken = "fixture-token"
	s.mu.Unlock()
	ctx := context.Background()
	handler := h.SessionHandler(http.NotFoundHandler())
	call := func(method, path, body, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	path := "/sessions/" + s.rec.ID
	if w := call("PUT", path+"/maintenance", `{"hold":true,"force":true}`, "owner"); w.Code != 400 {
		t.Fatalf("unknown field: %d", w.Code)
	}
	if w := call("PUT", path+"/maintenance", `{"hold":true}`, "owner"); w.Code != 200 {
		t.Fatalf("hold: %d %s", w.Code, w.Body.String())
	}
	if w := call("POST", "/session-mcp/"+s.rec.ID, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"card_ask"}}`, "fixture-token"); w.Code != 409 {
		t.Fatalf("MCP: %d", w.Code)
	}
	if _, err := h.Stop(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if w := call("PATCH", path+"/native", `{"native_ref":"","strict_resume":true,"pending_handoff":"ready"}`, "owner"); w.Code != 200 {
		t.Fatalf("native: %d %s", w.Code, w.Body.String())
	}
	var records []Record
	b, err := os.ReadFile(filepath.Join(h.cfg.Root, "data", "sessions.json"))
	if err != nil || json.Unmarshal(b, &records) != nil || len(records) != 1 || !records[0].MaintenanceHold || records[0].PendingHandoff != "ready" {
		t.Fatal("checkpoint not written")
	}
	// A corrupt/legacy held record containing a card must retain it, never archive it.
	s.holdCards([]string{"retain"})
	h.deliverAnswers(ctx)
	if len(s.record().HeldCards) != 1 {
		t.Fatal("held card discarded")
	}
}

func TestMaintenanceControlPreservesBumper(t *testing.T) {
	h := testHost(t)
	if _, ok := h.Control(memstore.NewControl()).(chat.Bumper); !ok {
		t.Fatal("Bumper hidden")
	}
	if _, ok := h.Control(struct{ chat.Control }{memstore.NewControl()}).(chat.Bumper); ok {
		t.Fatal("invented Bumper for external generation authority")
	}
}

func TestMaintenanceWaitsForMCPResponseAndRetainsCard(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	entered, respond := make(chan struct{}), make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-respond
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"structuredContent":{"id":"late-card","status":"held"}}}`))
	}))
	defer upstream.Close()
	h.cfg.SurfaceMCP = upstream.URL + "/mcp"
	s.mu.Lock()
	s.mcpToken = "fixture-token"
	s.mcpTools = seatsTools{"card_ask"}
	s.mu.Unlock()
	r := httptest.NewRequest("POST", "/session-mcp/"+s.rec.ID, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"card_ask"}}`))
	r.SetPathValue("id", s.rec.ID)
	r.Header.Set("Authorization", "Bearer fixture-token")
	done := make(chan struct{})
	go func() { h.mcpProxy(httptest.NewRecorder(), r); close(done) }()
	<-entered
	if _, err := h.SetMaintenance(context.Background(), s.rec.ID, true); !errors.Is(err, chat.ErrBusy) {
		t.Fatalf("in-flight MCP hold = %v", err)
	}
	close(respond)
	<-done
	if len(s.record().HeldCards) != 1 || s.record().HeldCards[0] != "late-card" {
		t.Fatal("late card not retained")
	}
	if _, err := h.SetMaintenance(context.Background(), s.rec.ID, true); !errors.Is(err, chat.ErrBusy) {
		t.Fatalf("held card hold = %v", err)
	}
}

func TestMaintenancePersistenceFailureRetainsHandoffAndHold(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	if _, err := h.SetMaintenance(context.Background(), s.rec.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Stop(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetNative(s.rec.ID, NativeState{PendingHandoff: "do not lose", StrictResume: true}); err != nil {
		t.Fatal(err)
	}
	// Make the temporary store path unwritable without changing permissions or fixtures outside this test.
	if err := os.Mkdir(h.storePath()+".tmp", 0o700); err != nil {
		t.Fatal(err)
	}
	s.ackHandoff("do not lose")
	if s.record().PendingHandoff != "do not lose" {
		t.Fatal("failed acknowledgement lost handoff")
	}
	if _, err := h.SetMaintenance(context.Background(), s.rec.ID, false); err == nil {
		t.Fatal("failed durable release reported success")
	}
	if !s.record().MaintenanceHold || !s.record().QueuePaused {
		t.Fatal("failed release opened admission")
	}
	if _, err := h.Start(s.rec.ID); err == nil {
		t.Fatal("held startup ignored persistence failure")
	}
	if !s.record().MaintenanceHold {
		t.Fatal("failed startup released hold")
	}
	if err := os.Remove(h.storePath() + ".tmp"); err != nil {
		t.Fatal(err)
	}
}

func TestMaintenanceFreshNativeKeepsGUIConversation(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	ctx := context.Background()
	before, err := svc.Conversation(ctx, s.record().ConversationID)
	if err != nil {
		t.Fatal(err)
	}
	a, _, err := svc.Attach(ctx, before.ConversationID, chat.RoleController, chat.StreamDeltas)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SubmitAs(ctx, before.ConversationID, chat.Submission{Attachment: a.ID, Text: "before checkpoint"}); err != nil {
		t.Fatal(err)
	}
	checkpointIdle(t, svc, s)
	if _, err := h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Stop(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetNative(s.rec.ID, NativeState{StrictResume: true, PendingHandoff: "summary"}); err != nil {
		t.Fatal(err)
	}
	if s.record().NativeRef != "" {
		t.Fatal("foreign native reference retained")
	}
	if _, err := h.Start(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetMaintenance(ctx, s.rec.ID, false); err != nil {
		t.Fatal(err)
	}
	after, err := svc.Conversation(ctx, before.ConversationID)
	if err != nil || after.ConversationID != before.ConversationID || after.Generation != before.Generation {
		t.Fatalf("conversation changed: %+v %v", after, err)
	}
	// The same GUI attachment remains usable; selecting a native session does not reset chat.
	if _, err := svc.SubmitAs(ctx, before.ConversationID, chat.Submission{Attachment: a.ID, Text: "after checkpoint"}); err != nil {
		t.Fatal(err)
	}
	checkpointIdle(t, svc, s)
	history, err := svc.History(ctx, before.ConversationID, chat.HistoryOptions{Runs: 10})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(history)
	if !strings.Contains(string(b), "before checkpoint") || !strings.Contains(string(b), "after checkpoint") {
		t.Fatal("conversation history lost")
	}
}

func TestMaintenanceRunningShimSurvivesHostRestart(t *testing.T) {
	boot, root := t.TempDir(), t.TempDir()
	shims, err := os.MkdirTemp("", "held-live")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(shims)
	writeSeat(t, boot, "designer", "continuity")
	a := startHost(t, boot, root, shims)
	s := checkpointSession(t, a.h, a.svc, "designer")
	ctx := context.Background()
	if _, err := a.h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
		a.stop()
		t.Fatal(err)
	}
	before := s.status()
	a.restart()
	b := startHost(t, boot, root, shims)
	defer b.stop()
	s = b.h.session(before.ID)
	after := s.status()
	if !after.MaintenanceHold || after.PID != before.PID || after.NativeRef != before.NativeRef || after.ConversationID != before.ConversationID {
		t.Fatal("held shim identity not preserved")
	}
	if _, err := b.svc.Submit(ctx, after.ConversationID, chat.Turn{Text: "blocked"}); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("reattached admission = %v", err)
	}
	// Discovery need not finish during session/new; tools/call stays blocked throughout.
	done, err := s.beginMCP("tools/list")
	if err != nil {
		t.Fatal(err)
	}
	done()
	if _, err := s.beginMCP("tools/call"); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("held tool call = %v", err)
	}
}

func TestTurnThatReplacesTheNativeSessionIsNotCancelled(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	ctx := context.Background()
	if _, err := h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Stop(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetNative(s.rec.ID, NativeState{NativeRef: "never-saved"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetMaintenance(ctx, s.rec.ID, false); err != nil {
		t.Fatal(err)
	}
	conv := s.record().ConversationID
	before, err := svc.Conversation(ctx, conv)
	if err != nil {
		t.Fatal(err)
	}
	r, err := svc.Submit(ctx, conv, chat.Turn{Text: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	checkpointIdle(t, svc, s)
	history, err := svc.History(ctx, conv, chat.HistoryOptions{Runs: 1})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ev := range history.Events {
		if ev.RunID == r.RunID && strings.Contains(string(ev.Final), "Hi there") {
			found = true
		}
	}
	if !found {
		t.Fatalf("run %s did not finish with a reply: %+v", r.RunID, history.Events)
	}
	if s.record().NativeRef == "never-saved" {
		t.Fatal("the native session was not replaced")
	}
	eventually(t, func() bool {
		v, err := svc.Conversation(ctx, conv)
		return err == nil && v.Generation > before.Generation
	})
}

func TestStrictResumeSameAgentStillFails(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	ctx := context.Background()
	if _, err := h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Stop(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetNative(s.rec.ID, NativeState{NativeRef: "never-saved", StrictResume: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Start(s.rec.ID); err == nil {
		t.Fatal("strict resume of an unreadable ref by the same agent started")
	}
}

// A seat that moved runtime (Codex to agy) starts fresh even under strict resume, keeps its held
// cards and remembers the old native session (seat-host 981bc60: cerberus-lead, 2026-12-05).
func TestRuntimeSwitchStartsFreshAndKeepsHeldCards(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	ctx := context.Background()
	if _, err := h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Stop(s.rec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetNative(s.rec.ID, NativeState{NativeRef: "codex-ref", StrictResume: true}); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.rec.AgentInfo = json.RawMessage(`{"name":"@agentclientprotocol/codex-acp"}`)
	s.rec.HeldCards = append(s.rec.HeldCards, "cd_held")
	s.mu.Unlock()
	if _, err := h.Start(s.rec.ID); err != nil {
		t.Fatalf("start after a runtime switch = %v", err)
	}
	r := s.record()
	if r.NativeRef == "codex-ref" || r.NativeRef == "" || r.StrictResume {
		t.Fatalf("native %q strict %v", r.NativeRef, r.StrictResume)
	}
	if r.PreviousNative != "@agentclientprotocol/codex-acp:codex-ref" {
		t.Fatalf("previous native = %q", r.PreviousNative)
	}
	if len(r.HeldCards) != 1 || r.HeldCards[0] != "cd_held" {
		t.Fatalf("held cards = %v", r.HeldCards)
	}
	if agentName(r.AgentInfo) != "fake-acp" {
		t.Fatalf("agent info = %s", r.AgentInfo)
	}
}

// The explicit handoff path still works after a switch: the selected native session is kept as
// the previous one and the handoff stays pending for the first turn.
func TestRuntimeSwitchWithExplicitHandoffStillWorks(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	id := s.record().ID
	if _, err := h.Stop(id); err != nil {
		t.Fatal(err)
	}
	s.update(func(r *Record) {
		r.NativeRef = "saved"
		r.AgentInfo = json.RawMessage(`{"name":"other"}`)
	})
	if _, err := h.SetMaintenance(context.Background(), id, true); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SetNative(id, NativeState{StrictResume: true, PendingHandoff: "continue"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Start(id); err != nil || s.record().PreviousNative != "other:saved" || s.record().PendingHandoff != "continue" {
		t.Fatalf("handoff start = %v, record %+v", err, s.record())
	}
}

func TestInstallationFencesAdmissionsAndPreservesChat(t *testing.T) {
	h := testHost(t)
	svc := checkpointService(t, h, memstore.NewControl(), nil)
	s := checkpointSession(t, h, svc, "designer")
	busy := checkpointSession(t, h, svc, "skills")
	ctx := context.Background()
	original := s.record()
	if _, err := svc.Submit(ctx, busy.record().ConversationID, chat.Turn{Text: "long"}); err != nil {
		t.Fatal(err)
	}
	fail := func() error { t.Fatal("unexpected mutation"); return nil }
	if err := h.EditInstallation(ctx, "skills", "remove", fail, fail); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	noop := func() error { return nil }
	if _, err := h.SetMaintenance(ctx, original.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := h.EditInstallation(ctx, "designer", "change", fail, fail); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, err := h.SetMaintenance(ctx, original.ID, false); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("storage error")
	if err := h.EditInstallation(ctx, "designer", "change", func() error { return failed }, fail); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	if s.record().NativeRef != original.NativeRef || s.record().MaintenanceHold {
		t.Fatal("failed write changed session")
	}
	if err := h.EditInstallation(ctx, "designer", "remove", noop, fail); err != nil {
		t.Fatal(err)
	}
	if !s.record().MaintenanceHold || s.status().State != StateStopped {
		t.Fatal("removed session still open")
	}
	if _, err := svc.Submit(ctx, original.ConversationID, chat.Turn{Text: "removed"}); !errors.Is(err, ErrMaintenance) {
		t.Fatal(err)
	}
	if err := h.EditInstallation(ctx, "designer", "restore", noop, fail); err != nil {
		t.Fatal(err)
	}
	if s.record().NativeRef != original.NativeRef || s.record().MaintenanceHold {
		t.Fatal("restore lost context")
	}
	if err := h.EditInstallation(ctx, "designer", "change", noop, fail); err != nil {
		t.Fatal(err)
	}
	r := s.record()
	if r.NativeRef != "" || !r.StrictResume || r.PreviousNative == "" || r.MaintenanceHold || r.ConversationID != original.ConversationID || busy.status().State != StateRunning {
		t.Fatal("unsafe change")
	}
}

// CW-20261204-0014 (seat-host d6fbad7): a strict resume that fails while a handoff is pending
// starts a fresh native session, keeps the handoff for the first turn and clears strict.
func TestStrictResumeFallsBackWithPendingHandoff(t *testing.T) {
	for _, seat := range []string{"designer", "skills"} {
		t.Run(seat, func(t *testing.T) {
			h := testHost(t)
			svc := checkpointService(t, h, memstore.NewControl(), nil)
			s := checkpointSession(t, h, svc, seat)
			ctx := context.Background()
			if _, err := h.SetMaintenance(ctx, s.rec.ID, true); err != nil {
				t.Fatal(err)
			}
			if _, err := h.Stop(s.rec.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := h.SetNative(s.rec.ID, NativeState{NativeRef: "never-saved", StrictResume: true, PendingHandoff: "handoff retained"}); err != nil {
				t.Fatal(err)
			}
			if _, err := h.Start(s.rec.ID); err != nil {
				t.Fatalf("strict resume with handoff = %v", err)
			}
			if r := s.record(); r.NativeRef == "never-saved" || r.NativeRef == "" || r.PendingHandoff != "handoff retained" || r.StrictResume {
				t.Fatalf("fallback record = native %q handoff %q strict %v", r.NativeRef, r.PendingHandoff, r.StrictResume)
			}
		})
	}
}

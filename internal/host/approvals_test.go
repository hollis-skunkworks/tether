package host

import (
	"context"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

// A pending approval is listed with its seat, answered from the host without a chat page,
// and the run then finishes.
func TestApprovalsQueue(t *testing.T) {
	h := testHost(t)
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	ctx := context.Background()
	st, err := h.OpenSession(ctx, "designer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Submit(ctx, st.ConversationID, chat.Turn{Text: "approve"}); err != nil {
		t.Fatal(err)
	}
	var list []ApprovalView
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if list, err = h.Approvals(ctx); err == nil && len(list) == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(list) != 1 || list[0].Seat != "designer" || list[0].SeatName != "designer" || list[0].Session != st.ID {
		t.Fatalf("approvals = %+v", list)
	}
	res := h.AnswerApprovals(ctx, []ApprovalRef{{ConversationID: list[0].ConversationID, ApprovalID: list[0].ApprovalID}},
		chat.Decision{Allow: true, Scope: chat.ScopeOnce})
	if len(res) != 1 || res[0].Error != "" {
		t.Fatalf("answer = %+v", res)
	}
	s := h.session(st.ID)
	for time.Now().Before(deadline) && s.status().State == StateRunning {
		time.Sleep(20 * time.Millisecond)
	}
	if left, _ := h.Approvals(ctx); len(left) != 0 {
		t.Fatalf("still pending: %+v", left)
	}
	if again := h.AnswerApprovals(ctx, []ApprovalRef{{ConversationID: list[0].ConversationID, ApprovalID: list[0].ApprovalID}},
		chat.Decision{Allow: true}); again[0].Error == "" {
		t.Fatal("answering twice must fail")
	}
}

// Forwarding to a seat with no session opens one; the next forward goes to the same one.
func TestSendToSeat(t *testing.T) {
	h := testHost(t)
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	ctx := context.Background()
	sess, run, err := h.SendToSeat(ctx, "skills", "", "hello")
	if err != nil || sess == "" || run == "" {
		t.Fatalf("send: %q %q %v", sess, run, err)
	}
	s := h.session(sess)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && s.status().State == StateRunning {
		time.Sleep(20 * time.Millisecond)
	}
	if again, _, err := h.SendToSeat(ctx, "skills", "", "hello again"); err != nil || again != sess {
		t.Fatalf("second send went to %q (%v), want %q", again, err, sess)
	}
	if _, _, err := h.SendToSeat(ctx, "skills", "nope", "x"); err == nil {
		t.Fatal("an unknown session must be refused")
	}
}

// Sessions: rename, archive, list archived, restore (within the seat's rules), delete.
func TestSessionCRUD(t *testing.T) {
	h := testHost(t)
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	ctx := context.Background()
	a, err := h.OpenSession(ctx, "designer")
	if err != nil {
		t.Fatal(err)
	}
	if st, err := h.Rename(a.ID, "  Roster work  "); err != nil || st.Title != "Roster work" {
		t.Fatalf("rename: %+v %v", st, err)
	}
	if err := h.Purge(a.ID); err == nil {
		t.Fatal("a live session must not be deleted")
	}
	if err := h.Archive(a.ID); err != nil {
		t.Fatal(err)
	}
	if got := h.ArchivedSessions("designer"); len(got) != 1 || got[0].ID != a.ID {
		t.Fatalf("archived: %+v", got)
	}
	b, err := h.OpenSession(ctx, "designer") // the continuity seat's new live session
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Restore(a.ID); err == nil {
		t.Fatal("a continuity seat has one live session: restore must be refused")
	}
	if err := h.Archive(b.ID); err != nil {
		t.Fatal(err)
	}
	if st, err := h.Restore(a.ID); err != nil || st.Archived {
		t.Fatalf("restore: %+v %v", st, err)
	}
	if err := h.Purge(b.ID); err != nil {
		t.Fatal(err)
	}
	if h.session(b.ID) != nil || len(h.ArchivedSessions("designer")) != 0 {
		t.Fatal("deleted session is still there")
	}
	seatsV, _ := h.Seats()
	for _, v := range seatsV {
		if v.Seat == "designer" && (len(v.Sessions) != 1 || v.Archived != 0) {
			t.Fatalf("designer view: %d live, %d archived", len(v.Sessions), v.Archived)
		}
	}
}

// Usage sums the session's run records; ask mode is kept and applied.
func TestUsageAndAsk(t *testing.T) {
	h := testHost(t)
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	ctx := context.Background()
	st, err := h.OpenSession(ctx, "designer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Submit(ctx, st.ConversationID, chat.Turn{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	var u Usage
	for time.Now().Before(deadline) {
		if u, _ = h.SessionUsage(st.ID); u.Turns == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if u.Turns != 1 || u.Output != 5 || u.CacheRead != 100 || u.Cost == nil || *u.Cost != 0.01 || u.ContextSize != 1000 {
		t.Fatalf("usage = %+v", u)
	}
	if got, err := h.SetAsk(ctx, st.ID, true); err != nil || !got.Ask {
		t.Fatalf("ask: %+v %v", got, err)
	}
}

// The host's MaxConcurrent overrides a concurrent seat's max_sessions; continuity keeps one.
func TestMaxConcurrent(t *testing.T) {
	h := testHost(t)
	h.cfg.MaxConcurrent = 10
	v, err := h.Seats()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range v {
		want := 10
		if s.Shape == "continuity" {
			want = 1
		}
		if s.MaxSessions != want {
			t.Fatalf("%s: max %d, want %d", s.Seat, s.MaxSessions, want)
		}
	}
}

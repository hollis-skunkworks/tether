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

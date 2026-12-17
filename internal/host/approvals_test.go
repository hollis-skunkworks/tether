package host

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

func approvalsHost(t *testing.T, mode string, askSeats ...string) *Host {
	t.Helper()
	h := testHost(t)
	h.cfg.Approvals, h.cfg.AskSeats = mode, askSeats
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	return h
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", what)
}

func settled(h *Host, id string) func() bool {
	return func() bool {
		s := h.session(id).status().State
		return s != StateRunning && s != StateStarting && s != StateWaiting
	}
}

// decided waits until a finished run's telemetry holds a decision for its permission request, and returns it.
func decided(t *testing.T, h *Host) string {
	t.Helper()
	var got string
	waitFor(t, "a recorded permission decision", func() bool {
		files, _ := filepath.Glob(filepath.Join(h.cfg.Root, "telemetry", "*.jsonl"))
		for _, f := range files {
			b, _ := os.ReadFile(f)
			for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
				var r RunRecord
				if json.Unmarshal([]byte(line), &r) == nil && len(r.Approvals) > 0 && r.Approvals[0].Decision != "pending" {
					got = r.Approvals[0].Decision
					return true
				}
			}
		}
		return false
	})
	return got
}

// A pending approval is listed with its seat, answered from the host without a chat page, and the run
// then finishes.
func TestApprovalsQueue(t *testing.T) {
	h := approvalsHost(t, ApprovalsAsk)
	ctx := context.Background()
	st, err := h.OpenSession(ctx, "designer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.Submit(ctx, st.ConversationID, chat.Turn{Text: "approve"}); err != nil {
		t.Fatal(err)
	}
	var list []ApprovalView
	waitFor(t, "one pending approval", func() bool { list, _ = h.Approvals(ctx); return len(list) == 1 })
	if list[0].Seat != "designer" || list[0].SeatName != "designer" || list[0].Session != st.ID || list[0].Tool != "Write" || list[0].ConversationID != st.ConversationID {
		t.Fatalf("approvals = %+v", list)
	}
	ref := ApprovalRef{ConversationID: list[0].ConversationID, ApprovalID: list[0].ApprovalID}
	res := h.AnswerApprovals(ctx, []ApprovalRef{ref}, chat.Decision{Allow: true, Scope: chat.ScopeOnce})
	if len(res) != 1 || res[0].Error != "" || res[0].ApprovalID != ref.ApprovalID {
		t.Fatalf("answer = %+v", res)
	}
	waitFor(t, "the run continues and finishes", settled(h, st.ID))
	if left, _ := h.Approvals(ctx); len(left) != 0 {
		t.Fatalf("still pending: %+v", left)
	}
	if again := h.AnswerApprovals(ctx, []ApprovalRef{ref}, chat.Decision{Allow: true}); again[0].Error == "" {
		t.Fatal("answering twice must fail")
	}
}

// Sessions nobody is attached to or looking at: each one's approval shows up in the one list, and a
// bulk deny answers both.
func TestApprovalsListsUnfocusedSessions(t *testing.T) {
	h := approvalsHost(t, ApprovalsAsk)
	ctx := context.Background()
	a, err := h.OpenSession(ctx, "designer")
	if err != nil {
		t.Fatal(err)
	}
	b, err := h.OpenSession(ctx, "skills")
	if err != nil {
		t.Fatal(err)
	}
	for _, st := range []Status{a, b} {
		if _, err := h.svc.Submit(ctx, st.ConversationID, chat.Turn{Text: "approve"}); err != nil {
			t.Fatal(err)
		}
	}
	var list []ApprovalView
	waitFor(t, "an approval from each session", func() bool { list, _ = h.Approvals(ctx); return len(list) == 2 })
	seen := map[string]string{}
	for _, v := range list {
		seen[v.Session] = v.Seat
	}
	if seen[a.ID] != "designer" || seen[b.ID] != "skills" {
		t.Fatalf("approvals by session = %v", seen)
	}
	var refs []ApprovalRef
	for _, v := range list {
		refs = append(refs, ApprovalRef{ConversationID: v.ConversationID, ApprovalID: v.ApprovalID})
	}
	for _, r := range h.AnswerApprovals(ctx, refs, chat.Decision{Allow: false, Scope: chat.ScopeOnce}) {
		if r.Error != "" {
			t.Fatalf("deny: %+v", r)
		}
	}
	waitFor(t, "both runs settle", func() bool { return settled(h, a.ID)() && settled(h, b.ID)() })
	if left, _ := h.Approvals(ctx); len(left) != 0 {
		t.Fatalf("still pending: %+v", left)
	}
}

// The floor and the unattended auto-allow answer before the request is shown, so neither is ever
// pending; an ask-gated seat still queues the same call.
func TestApprovalsNeverListFloorOrAutoAllowed(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, text string
		mode       string
		ask        []string
		decision   string // the telemetry decision prefix, or "" when the call queues
	}{
		{"auto-allowed", "approve", ApprovalsAllow, nil, "auto-allow"},
		{"floor-refused", "floor-git push --force origin feature", ApprovalsAllow, nil, "hard floor:"},
		{"floor-refused-in-ask-mode", "floor-rm -rf /", ApprovalsAsk, nil, "hard floor:"},
		{"ask-seat-queues-ordinary-call", "floor-ls", ApprovalsAllow, []string{"designer"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := approvalsHost(t, tc.mode, tc.ask...)
			st, err := h.OpenSession(ctx, "designer")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.svc.Submit(ctx, st.ConversationID, chat.Turn{Text: tc.text}); err != nil {
				t.Fatal(err)
			}
			if tc.decision == "" {
				waitFor(t, "a pending approval", func() bool { l, _ := h.Approvals(ctx); return len(l) == 1 })
				return
			}
			if got := decided(t, h); !strings.HasPrefix(got, tc.decision) {
				t.Fatalf("decision = %q, want %q", got, tc.decision)
			}
			if l, _ := h.Approvals(ctx); len(l) != 0 {
				t.Fatalf("pending: %+v", l)
			}
		})
	}
}

// The HTTP surface, in the shape the Agent Chat UI reads: GET /approvals → {approvals: [...]}, POST
// /approvals/answer → {results: [{conversation_id, approval_id, error?}]}.
func TestApprovalsHTTP(t *testing.T) {
	h := approvalsHost(t, ApprovalsAsk)
	ctx := context.Background()
	st, err := h.OpenSession(ctx, "designer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.Submit(ctx, st.ConversationID, chat.Turn{Text: "approve"}); err != nil {
		t.Fatal(err)
	}
	routes := h.SessionHandler(http.NotFoundHandler())
	do := func(method, path, body string) (int, []byte) {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		return rec.Code, rec.Body.Bytes()
	}
	var list struct {
		Approvals []map[string]any `json:"approvals"`
	}
	waitFor(t, "GET /approvals lists it", func() bool {
		code, b := do("GET", "/approvals", "")
		list.Approvals = nil
		return code == 200 && json.Unmarshal(b, &list) == nil && len(list.Approvals) == 1
	})
	a := list.Approvals[0]
	for _, k := range []string{"session", "seat", "seat_name", "conversation_id", "approval_id", "tool", "standing", "seq"} {
		if _, ok := a[k]; !ok {
			t.Errorf("approval has no %q: %v", k, a)
		}
	}
	if a["tool"] != "Write" || a["session"] != st.ID {
		t.Fatalf("approval = %v", a)
	}
	for _, bad := range []string{`{}`, `{"approvals":[{"conversation_id":"c","approval_id":"a"}],"decision":"maybe"}`,
		`{"approvals":[],"decision":"allow"}`, `{"approvals":[{"conversation_id":"c","approval_id":"a"}],"decision":"allow","scope":"forever"}`} {
		if code, _ := do("POST", "/approvals/answer", bad); code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", bad, code)
		}
	}
	body, _ := json.Marshal(map[string]any{"approvals": []map[string]string{{"conversation_id": a["conversation_id"].(string), "approval_id": a["approval_id"].(string)}},
		"decision": "allow", "scope": "once"})
	code, b := do("POST", "/approvals/answer", string(body))
	var answered struct {
		Results []ApprovalResult `json:"results"`
	}
	if code != 200 || json.Unmarshal(b, &answered) != nil || len(answered.Results) != 1 || answered.Results[0].Error != "" || answered.Results[0].ApprovalID != a["approval_id"] {
		t.Fatalf("answer: %d %s", code, b)
	}
	waitFor(t, "the run continues", settled(h, st.ID))
	// an unknown approval is a per-item error, not a failed request
	body, _ = json.Marshal(map[string]any{"approvals": []map[string]string{{"conversation_id": st.ConversationID, "approval_id": "nope"}}, "decision": "deny"})
	code, b = do("POST", "/approvals/answer", string(body))
	if code != 200 || json.Unmarshal(b, &answered) != nil || len(answered.Results) != 1 || answered.Results[0].Error == "" {
		t.Fatalf("unknown approval: %d %s", code, b)
	}
}

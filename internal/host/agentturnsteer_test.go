package host

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/ledger"
)

// A run the agent started by itself takes no ACP steer (the adapter answers promptRequired with no
// prompt in flight): steer is refused as agent_turn, never reported as "no active run".
func TestSteerOnAgentStartedRunIsExplicit(t *testing.T) {
	h := testHost(t)
	s := newSession(h, Record{ID: newID("skills"), Seat: "skills", CreatedAt: time.Now(), Steering: true})
	h.sessions[s.rec.ID] = s
	s.cur = &turn{s: s, runID: "run_agent_test", agentStarted: true}
	_, err := h.Steer(context.Background(), s.rec.ID, "redirect", "st-1")
	if !errors.Is(err, ErrAgentTurn) {
		t.Fatalf("steer on an agent-started run: %v, want ErrAgentTurn", err)
	}
	if tr, _ := h.TurnStatus(s.rec.ID, "st-1"); tr.State != ledger.TurnRefused {
		t.Fatalf("turn state %q, want refused", tr.State)
	}
	if code, status, _ := sendErr(err); code != "agent_turn" || status != 409 {
		t.Fatalf("sendErr: %s %d", code, status)
	}
	if _, applied, err := h.SteerOr(context.Background(), s.rec.ID, "redirect", "st-2", ""); !errors.Is(err, ErrAgentTurn) || applied != "" {
		t.Fatalf("SteerOr without fallback: %q %v", applied, err)
	}
}

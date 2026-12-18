package host

// Turn delivery states (design: "Persist the turn ID before dispatch. Distinguish accepted,
// queued, acknowledged, completed and uncertain."). Every turn a session runs is tracked in the
// host's turn ledger: a send through the API is accepted under its client_request_id (or a
// generated id) before it is submitted; a turn from an attached chat client is tracked by its run
// id. Nothing here replays a turn: an uncertain turn waits for the caller to reconcile it.

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/hollis-skunkworks/tether/internal/ledger"
)

// ErrRecovery refuses an automatic start while a session's execution is unknown.
var ErrRecovery = errors.New("recovery required")

// ErrTurnConflict: a client_request_id was reused with different input.
var ErrTurnConflict = errors.New("client_request_id reused with different input")

func newTurnID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "turn_" + hex.EncodeToString(b[:])
}

// turnIDOf reads the turn id the host stamped on a turn's meta ("" when none).
func turnIDOf(meta json.RawMessage) string {
	var v struct {
		TurnID string `json:"turn_id"`
	}
	if len(meta) == 0 || json.Unmarshal(meta, &v) != nil {
		return ""
	}
	return v.TurnID
}

// withTurnID stamps id on a turn's meta object (an invalid or non-object meta is wrapped).
func withTurnID(meta json.RawMessage, id string) json.RawMessage {
	m := map[string]any{}
	if len(meta) > 0 && json.Unmarshal(meta, &m) != nil {
		m = map[string]any{"meta": json.RawMessage(meta)}
	}
	m["turn_id"] = id
	b, _ := json.Marshal(m)
	return b
}

func turnFingerprint(text string) string {
	fp, _ := ledger.Fingerprint(map[string]any{"text": text})
	return fp
}

// turnAccept persists a turn before anything is dispatched. existing is true when the id was
// already accepted with the same input (the caller answers with the recorded outcome).
func (h *Host) turnAccept(session, id, text string) (ledger.Turn, bool, error) {
	if h.turns == nil {
		return ledger.Turn{Session: session, TurnID: id, State: ledger.TurnAccepted}, false, nil
	}
	t, existing, err := h.turns.Accept(session, id, turnFingerprint(text))
	if errors.Is(err, ledger.ErrConflict) {
		return t, false, ErrTurnConflict
	}
	return t, existing, err
}

// turnMark records a transition; failures are logged, never fatal to delivery (the ledger is
// evidence; the chat log remains the record of what was said).
func (h *Host) turnMark(session, id string, to ledger.TurnState, mut func(*ledger.Turn)) {
	if h.turns == nil || id == "" {
		return
	}
	if _, err := h.turns.Mark(session, id, to, mut); err != nil {
		h.log.Debug("turn ledger transition", "session", session, "turn", id, "to", to, "err", err)
	}
}

// turnTrack makes sure a turn that reached the runner without going through send (an attached chat
// client's turn) is in the ledger, then marks it dispatched to the current incarnation.
func (h *Host) turnDispatched(session, id string, incarnation time.Time, runID string) {
	if h.turns == nil || id == "" {
		return
	}
	if _, ok := h.turns.Get(session, id); !ok {
		if _, _, err := h.turns.Accept(session, id, ""); err != nil {
			h.log.Debug("turn ledger accept", "session", session, "turn", id, "err", err)
			return
		}
	}
	h.turnMark(session, id, ledger.TurnDispatched, func(t *ledger.Turn) { t.Incarnation, t.RunID = incarnation, runID })
}

// turnsUncertain marks every dispatched or acknowledged turn of a session uncertain: the agent
// process was lost, so whether the turn ran (fully, partly or not at all) is unknown.
func (h *Host) turnsUncertain(session, reason string) {
	if h.turns == nil {
		return
	}
	for _, t := range h.turns.MarkUncertain(session, reason) {
		h.log.Warn("turn outcome uncertain", "session", session, "turn", t.TurnID, "reason", reason)
	}
}

// TurnStatus reads one turn's delivery state.
func (h *Host) TurnStatus(session, id string) (ledger.Turn, bool) {
	if h.turns == nil {
		return ledger.Turn{}, false
	}
	return h.turns.Get(session, id)
}

// OpenTurns lists a session's turns that have not reached a terminal state.
func (h *Host) OpenTurns(session string) []ledger.Turn {
	if h.turns == nil {
		return nil
	}
	return h.turns.Open(session)
}

// ReconcileTurn settles an uncertain turn: completed (it ran), not_run, or retry (the caller
// resubmits under a new id). actor is recorded.
func (h *Host) ReconcileTurn(session, id, outcome, actor string) (ledger.Turn, error) {
	if h.turns == nil {
		return ledger.Turn{}, errors.New("no turn ledger")
	}
	return h.turns.Reconcile(session, id, outcome, actor)
}

// ackTurn records that the runtime acknowledged a dispatched turn (its first update arrived).
func (s *session) ackTurn(t *turn) {
	s.mu.Lock()
	first := !t.acked && t.turnID != ""
	t.acked = true
	id := s.rec.ID
	s.mu.Unlock()
	if first {
		s.h.turnMark(id, t.turnID, ledger.TurnAcknowledged, nil)
	}
}

// turnFinished records a turn's terminal state from how it ended.
func (h *Host) turnFinished(session string, t *turn) {
	if t.turnID == "" {
		return
	}
	t.mu.Lock()
	lost, cancelled, stop, errMsg := t.lost, t.cancelled, t.stopReason, t.errMsg
	t.mu.Unlock()
	switch {
	case lost:
		h.turnMark(session, t.turnID, ledger.TurnUncertain, func(x *ledger.Turn) { x.Error = "the agent exited during the turn: " + errMsg })
	case cancelled || stop == "cancelled":
		h.turnMark(session, t.turnID, ledger.TurnCancelled, nil)
	case errMsg != "" || stop == "":
		h.turnMark(session, t.turnID, ledger.TurnFailed, func(x *ledger.Turn) { x.Error = errMsg })
	default:
		h.turnMark(session, t.turnID, ledger.TurnCompleted, nil)
	}
}

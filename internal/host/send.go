package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// SendToSeat hands text to a seat as a turn: on the given session, else the seat's most
// recently active live session, else a new one. It is how the owner forwards something (a
// cite, a message) to an agent from elsewhere. It returns the session and the run.
func (h *Host) SendToSeat(ctx context.Context, seatID, sessionID, text string) (string, string, error) {
	result, err := h.SendToSeatQueued(ctx, seatID, sessionID, text, false)
	return result.Session, result.RunID, err
}

// SendToSeatQueued opts into durable queuing when the target is busy.
func (h *Host) SendToSeatQueued(ctx context.Context, seatID, sessionID, text string, queue bool) (SendResult, error) {
	return h.SendToSeatOpts(ctx, seatID, SendOpts{Text: text, Session: sessionID, Queue: queue, Start: true})
}

// ErrNoOpenSession is returned by a send with Start false when the seat has no open session.
var ErrNoOpenSession = errors.New("the seat has no open session")

// SendOpts is a send to a seat. Start false refuses (ErrNoOpenSession) instead of opening a
// session. RequestID makes a retried send land once. Meta, when set, replaces the default
// {"forwarded":true} turn meta.
type SendOpts struct {
	Text      string
	Session   string
	Queue     bool
	Start     bool
	RequestID string
	Meta      json.RawMessage
	// OpenedBy is recorded on a session this send opens (Start): the guard-verified principal of the
	// owner or chat call, never a body field. Empty for background senders.
	OpenedBy string
	// Context is stored on a session this send opens (Start), like launch context; ignored otherwise.
	Context map[string]string
}

// SendToSeatOpts is SendToSeatQueued with the options above.
func (h *Host) SendToSeatOpts(ctx context.Context, seatID string, o SendOpts) (SendResult, error) {
	sessionID, text, queue := o.Session, o.Text, o.Queue
	if h.svc == nil {
		return SendResult{}, errors.New("no chat service")
	}
	var target *session
	if sessionID != "" {
		if target = h.session(sessionID); target == nil || target.record().Seat != seatID {
			return SendResult{}, fmt.Errorf("%w: session %s of seat %s", chat.ErrNotFound, sessionID, seatID)
		}
		if err := h.guardSession(ctx, sessionID); err != nil {
			return SendResult{}, err
		}
	} else {
		// The most recently active live session. This is the owner's (host-token) send; peer
		// messages never come this way: they go to one named session (routing.go, deliverPeer).
		var latest time.Time
		h.mu.Lock()
		for _, s := range h.sessions {
			r := s.record()
			if r.Seat != seatID || r.Archived || !guardPicks(ctx, r.LaunchContext) {
				continue
			}
			at := r.CreatedAt
			st := s.status()
			if st.LastEventAt != nil && st.LastEventAt.After(at) {
				at = *st.LastEventAt
			}
			if target == nil || at.After(latest) {
				target, latest = s, at
			}
		}
		h.mu.Unlock()
	}
	if target == nil && !o.Start {
		return SendResult{}, ErrNoOpenSession
	}
	if target == nil {
		st, err := h.OpenSessionWith(ctx, seatID, LaunchOpts{OpenedBy: o.OpenedBy, Context: o.Context})
		if err != nil {
			return SendResult{}, err
		}
		target = h.session(st.ID)
	}
	rec := target.record()
	conv := rec.ConversationID
	if conv == "" {
		v, err := h.svc.EnsureConversation(ctx, rec.ID)
		if err != nil {
			return SendResult{}, err
		}
		conv = v.ConversationID
	}
	meta := o.Meta
	if len(meta) == 0 {
		meta, _ = json.Marshal(map[string]any{"forwarded": true})
	}
	if conv != rec.ConversationID {
		target.update(func(r *Record) { r.ConversationID = conv })
	}
	return target.submitOrQueueKeyed(ctx, chat.Turn{Text: text, Meta: meta}, queue, o.RequestID)
}

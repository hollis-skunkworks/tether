package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// The approvals queue: every seat session's pending tool approvals in one list, answered in
// bulk, so the owner can work through them from one place (the Surface app's approvals modal)
// instead of opening each chat.

// ApprovalView is one pending approval, with the session and seat it belongs to.
type ApprovalView struct {
	Session        string          `json:"session"`
	Seat           string          `json:"seat"`
	SeatName       string          `json:"seat_name"`
	Title          string          `json:"title,omitempty"`
	ConversationID string          `json:"conversation_id"`
	ApprovalID     string          `json:"approval_id"`
	RunID          string          `json:"run_id"`
	Tool           string          `json:"tool"`
	Description    string          `json:"description,omitempty"`
	Input          json.RawMessage `json:"input,omitempty"`
	// Standing: "this session" (and "always") answers are on offer.
	Always    bool       `json:"always"`
	Standing  bool       `json:"standing"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Seq       uint64     `json:"seq"`
}

// Approvals lists the pending approvals of every live session, oldest first.
func (h *Host) Approvals(ctx context.Context) ([]ApprovalView, error) {
	if h.svc == nil {
		return nil, errors.New("no chat service")
	}
	h.mu.Lock()
	ss := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		ss = append(ss, s)
	}
	h.mu.Unlock()
	out := []ApprovalView{}
	for _, s := range ss {
		rec := s.record()
		if rec.Archived || rec.ConversationID == "" {
			continue
		}
		v, err := h.svc.Conversation(ctx, rec.ConversationID)
		if err != nil {
			continue
		}
		name := s.callerName()
		for _, p := range v.PendingApprovals {
			var d struct {
				Tool        string          `json:"tool"`
				Description string          `json:"description"`
				Input       json.RawMessage `json:"input"`
				Standing    *bool           `json:"standing"`
			}
			_ = json.Unmarshal(p.Descriptor, &d)
			out = append(out, ApprovalView{
				Session: rec.ID, Seat: rec.Seat, SeatName: name, Title: rec.Title, ConversationID: rec.ConversationID,
				ApprovalID: p.ApprovalID, RunID: p.RunID, Tool: d.Tool, Description: d.Description, Input: d.Input,
				Always: v.Capabilities.Always && (d.Standing == nil || *d.Standing), Standing: d.Standing == nil || *d.Standing, ExpiresAt: p.ExpiresAt, Seq: p.Seq,
			})
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		ti, tj := out[i].ExpiresAt, out[j].ExpiresAt
		if ti != nil && tj != nil && !ti.Equal(*tj) {
			return ti.Before(*tj)
		}
		return out[i].Seq < out[j].Seq
	})
	return out, nil
}

// ApprovalRef names one pending approval.
type ApprovalRef struct {
	ConversationID string `json:"conversation_id"`
	ApprovalID     string `json:"approval_id"`
}

// ApprovalResult is how answering one went.
type ApprovalResult struct {
	ApprovalRef
	Error string `json:"error,omitempty"`
}

// AnswerApprovals answers each approval with the same decision. The host answers as the
// owner: it attaches to the conversation, takes the input lease for the moment it answers
// (a chat page holding it acquires it again when it next sends) and detaches.
func (h *Host) AnswerApprovals(ctx context.Context, refs []ApprovalRef, d chat.Decision) []ApprovalResult {
	byConv := map[string][]ApprovalRef{}
	var order []string
	for _, r := range refs {
		if _, ok := byConv[r.ConversationID]; !ok {
			order = append(order, r.ConversationID)
		}
		byConv[r.ConversationID] = append(byConv[r.ConversationID], r)
	}
	out := make([]ApprovalResult, 0, len(refs))
	for _, conv := range order {
		list := byConv[conv]
		fail := func(err error) {
			for _, r := range list {
				out = append(out, ApprovalResult{ApprovalRef: r, Error: err.Error()})
			}
		}
		if h.svc == nil {
			fail(errors.New("no chat service"))
			continue
		}
		att, _, err := h.svc.Attach(ctx, conv, chat.RoleController, chat.StreamCommitted)
		if err != nil {
			fail(err)
			continue
		}
		if _, err := h.svc.TakeoverLease(ctx, conv, att.ID); err != nil {
			_ = h.svc.Detach(context.WithoutCancel(ctx), conv, att.ID)
			fail(err)
			continue
		}
		for _, r := range list {
			res := ApprovalResult{ApprovalRef: r}
			dd := d
			if err := h.svc.AnswerApproval(ctx, conv, r.ApprovalID, att.ID, dd); err != nil {
				if dd.Allow && dd.Scope != chat.ScopeOnce && errors.Is(err, chat.ErrScopeUnavailable) {
					// Asked every time: a standing answer is not on offer, so allow this once.
					dd.Scope = chat.ScopeOnce
					err = h.svc.AnswerApproval(ctx, conv, r.ApprovalID, att.ID, dd)
				}
				if err != nil {
					res.Error = err.Error()
				}
			}
			out = append(out, res)
		}
		_ = h.svc.Detach(context.WithoutCancel(ctx), conv, att.ID)
	}
	return out
}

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
	} else {
		// The most recently active live session; for a peer send (start false) an idle one comes
		// first, so the seat's reported state ("idle") and its delivery agree.
		var latest time.Time
		targetIdle := false
		h.mu.Lock()
		for _, s := range h.sessions {
			r := s.record()
			if r.Seat != seatID || r.Archived {
				continue
			}
			at := r.CreatedAt
			st := s.status()
			if st.LastEventAt != nil && st.LastEventAt.After(at) {
				at = *st.LastEventAt
			}
			idle := sessionIdle(st)
			better := target == nil || at.After(latest)
			if !o.Start && target != nil && idle != targetIdle {
				better = idle
			}
			if better {
				target, latest, targetIdle = s, at, idle
			}
		}
		h.mu.Unlock()
	}
	if target == nil && !o.Start {
		return SendResult{}, ErrNoOpenSession
	}
	if target == nil {
		st, err := h.OpenSession(ctx, seatID)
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

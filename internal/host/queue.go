package host

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

const maxQueuedTurns = 100

// QueuedTurn is durable pending input. Failed submissions remain visible for retry.
type QueuedTurn struct {
	ID        string          `json:"id"`
	Text      string          `json:"text"`
	Meta      json.RawMessage `json:"meta,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
	LastError string          `json:"last_error,omitempty"`
}

type SendResult struct {
	Session string `json:"session"`
	RunID   string `json:"run_id,omitempty"`
	QueueID string `json:"queue_id,omitempty"`
	Queued  bool   `json:"queued"`
	// Duplicate: client_request_id was already accepted; this is the first answer, replayed.
	Duplicate bool `json:"duplicate,omitempty"`
}

// SendKey remembers an accepted client_request_id so a retried send lands once, across restarts.
type SendKey struct {
	Key    string     `json:"key"`
	Result SendResult `json:"result"`
}

const maxSendKeys = 64

func (s *session) submitOrQueue(ctx context.Context, tn chat.Turn, queue bool) (SendResult, error) {
	return s.submitOrQueueKeyed(ctx, tn, queue, "")
}

// submitOrQueueKeyed is submitOrQueue with an idempotency key: a key already accepted answers
// with its first result and delivers nothing.
func (s *session) submitOrQueueKeyed(ctx context.Context, tn chat.Turn, queue bool, key string) (SendResult, error) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	rec := s.record()
	out := SendResult{Session: rec.ID}
	if key != "" {
		for _, k := range rec.SendKeys {
			if k.Key == key {
				first := k.Result
				first.Duplicate = true
				return first, nil
			}
		}
	}
	if s.h.closing.Load() {
		return out, errors.New("the seat host is shutting down")
	}
	if rec.Archived {
		return out, ErrConflict
	}
	if rec.MaintenanceHold {
		return out, ErrMaintenance
	}
	if strings.TrimSpace(tn.Text) == "" {
		return out, errors.New("text is empty")
	}
	if len(rec.Queue) == 0 && (!rec.QueuePaused || !queue) {
		r, err := s.h.svc.Submit(ctx, rec.ConversationID, tn)
		if errors.Is(err, chat.ErrBusy) && !queue {
			r, err = s.submitWhileSlotReleases(ctx, rec.ConversationID, tn)
		}
		if err == nil {
			out.RunID = r.RunID
			s.rememberKey(key, out)
			return out, nil
		}
		if !errors.Is(err, chat.ErrBusy) {
			return out, err
		}
	}
	if !queue {
		return out, chat.ErrBusy
	}
	if len(rec.Queue) >= maxQueuedTurns {
		return out, ErrLimit
	}
	item := QueuedTurn{ID: newID("queued"), Text: tn.Text, Meta: tn.Meta, CreatedAt: time.Now().UTC()}
	s.mu.Lock()
	s.rec.Queue = append(s.rec.Queue, item)
	s.mu.Unlock()
	if err := s.h.persist(); err != nil {
		s.mu.Lock()
		s.rec.Queue = s.rec.Queue[:len(s.rec.Queue)-1]
		s.mu.Unlock()
		return out, err
	}
	out.QueueID, out.Queued = item.ID, true
	s.rememberKey(key, out)
	return out, nil
}

// submitWhileSlotReleases covers the tail of a turn. The host marks a session idle when the ACP turn
// ends (turnDone), but the chat service releases the conversation's run slot a moment later, after it
// has published the run's end. In that window status says idle while Submit still returns ErrBusy, so
// a caller that read "idle" and sent without queueing got a spurious run_active (the C3c flake in the
// launch contract test). When the host believes the session idle, retry for a short while instead of
// reporting busy; a session that really is mid-turn (a turn in flight) is refused at once.
func (s *session) submitWhileSlotReleases(ctx context.Context, conv string, tn chat.Turn) (chat.Receipt, error) {
	deadline := time.Now().Add(slotReleaseWait)
	for {
		s.mu.Lock()
		turnInFlight := s.cur != nil
		s.mu.Unlock()
		if turnInFlight || time.Now().After(deadline) {
			return chat.Receipt{}, chat.ErrBusy
		}
		select {
		case <-ctx.Done():
			return chat.Receipt{}, ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
		r, err := s.h.svc.Submit(ctx, conv, tn)
		if !errors.Is(err, chat.ErrBusy) {
			return r, err
		}
	}
}

// slotReleaseWait bounds how long a non-queued send waits for the chat service to release the run
// slot of a turn the host already considers finished.
const slotReleaseWait = 300 * time.Millisecond

// rememberKey records an accepted idempotency key (persisted with the session).
func (s *session) rememberKey(key string, res SendResult) {
	if key == "" {
		return
	}
	s.update(func(r *Record) {
		r.SendKeys = append(r.SendKeys, SendKey{Key: key, Result: res})
		if n := len(r.SendKeys); n > maxSendKeys {
			r.SendKeys = append([]SendKey(nil), r.SendKeys[n-maxSendKeys:]...)
		}
	})
}

// drainQueue uses the chat service's admission check, not just the ACP status:
// finishing the protocol turn can precede releasing the chat run slot.
func (s *session) drainQueue(ctx context.Context) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	rec := s.record()
	if len(rec.Queue) == 0 || rec.QueuePaused || rec.MaintenanceHold || rec.Archived || s.h.closing.Load() {
		return
	}
	item := rec.Queue[0]
	_, err := s.h.svc.Submit(ctx, rec.ConversationID, chat.Turn{Text: item.Text, Meta: item.Meta})
	if errors.Is(err, chat.ErrBusy) {
		return
	}
	s.mu.Lock()
	if err == nil {
		s.rec.Queue = s.rec.Queue[1:]
	} else {
		s.rec.Queue[0].LastError = err.Error()
		s.rec.QueuePaused = true
	}
	s.mu.Unlock()
	_ = s.h.persist()
}

func (s *session) pauseQueue(paused bool) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.update(func(r *Record) {
		if !r.MaintenanceHold {
			r.QueuePaused = paused
		}
	})
}

// DeleteQueued removes pending input, never an already submitted turn.
func (h *Host) DeleteQueued(id, queueID string) error {
	s := h.session(id)
	if s == nil {
		return chat.ErrNotFound
	}
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.mu.Lock()
	old := append([]QueuedTurn(nil), s.rec.Queue...)
	found := false
	for i, q := range s.rec.Queue {
		if q.ID == queueID {
			s.rec.Queue = append(s.rec.Queue[:i], s.rec.Queue[i+1:]...)
			found = true
			break
		}
	}
	s.mu.Unlock()
	if !found {
		return chat.ErrNotFound
	}
	if err := h.persist(); err != nil {
		s.mu.Lock()
		s.rec.Queue = old
		s.mu.Unlock()
		return err
	}
	return nil
}

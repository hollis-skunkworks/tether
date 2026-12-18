package host

import (
	"context"
	"time"
)

func (h *Host) maintenanceLoop(stop <-chan struct{}) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			h.mu.Lock()
			ss := make([]*session, 0, len(h.sessions))
			for _, s := range h.sessions {
				ss = append(ss, s)
			}
			h.mu.Unlock()
			for _, s := range ss {
				if h.closing.Load() {
					return
				}
				if s.maintenanceBusy.CompareAndSwap(false, true) {
					h.background.Add(1)
					go func() {
						defer h.background.Done()
						defer s.maintenanceBusy.Store(false)
						s.checkStall(time.Now())
						if s.closeIfRequested() {
							return
						}
						s.drainQueue(context.Background())
					}()
				}
			}
		}
	}
}

func (s *session) checkStall(now time.Time) {
	s.mu.Lock()
	t := s.cur
	if t == nil || s.stopping || s.h.closing.Load() {
		s.mu.Unlock()
		return
	}
	quiet := now.Sub(maxTime(s.lastEvent, t.started))
	t.mu.Lock()
	waiting := len(t.perms) > 0
	warn := !waiting && quiet >= s.h.cfg.StallAfter && !t.stallWarned
	if warn {
		t.stallWarned = true
	}
	cancel := !waiting && s.h.cfg.StallCancelAfter > 0 && quiet >= s.h.cfg.StallCancelAfter && t.stallCancelledAt.IsZero()
	if cancel {
		t.stallCancelledAt = now
	}
	restart := s.h.cfg.StallRestartAfter > 0 && !t.stallCancelledAt.IsZero() && now.Sub(t.stallCancelledAt) >= s.h.cfg.StallRestartAfter
	t.mu.Unlock()
	id := s.rec.ID
	s.mu.Unlock()
	if warn {
		s.h.log.Warn("agent stalled", "session", id, "run", t.runID, "silent_for", quiet)
	}
	if cancel {
		s.h.log.Warn("cancelling stalled agent turn", "session", id, "run", t.runID)
		t.Cancel()
	}
	if restart && s.stopTurn(t) && !s.h.closing.Load() {
		_ = s.ensureRunning()
	}
}

// stopTurn only stops the process if the same stalled turn still owns it.
func (s *session) stopTurn(t *turn) bool {
	done, err := s.beginLifecycle(false)
	if err != nil {
		return false
	}
	defer done()
	s.startMu.Lock()
	defer s.startMu.Unlock()
	s.mu.Lock()
	if s.cur != t || s.conn == nil || s.h.closing.Load() {
		s.mu.Unlock()
		return false
	}
	c := s.conn
	s.stopping = true
	s.lastErr = "stalled agent did not stop after cancellation; restarted"
	s.mu.Unlock()
	c.Close(5 * time.Second)
	s.mu.Lock()
	if s.conn == c {
		s.conn = nil
	}
	s.stopping, s.crashed = false, false
	s.mu.Unlock()
	return true
}

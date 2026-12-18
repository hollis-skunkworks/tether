package host

import (
	"context"
	"errors"
	"fmt"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// ErrMaintenance is retryable: nothing was admitted or executed.
var ErrMaintenance = fmt.Errorf("%w: session is held for maintenance", chat.ErrBusy)

// Control installs the maintenance admission boundary. Use it as chat.Config.Control
// before SetService. The underlying store remains the source of conversation state.
// In particular, preserve Bumper: embedding only Control would hide that extension.
func (h *Host) Control(store chat.Control) chat.Control {
	h.control = store
	c := &maintenanceControl{Control: store, h: h}
	if b, ok := store.(chat.Bumper); ok {
		return &maintenanceBumper{maintenanceControl: c, bumper: b}
	}
	return c
}

type maintenanceControl struct {
	chat.Control
	h *Host
}

type maintenanceBumper struct {
	*maintenanceControl
	bumper chat.Bumper
}

func (c *maintenanceBumper) Bump(ctx context.Context, id string) (chat.Conversation, error) {
	return c.bumper.Bump(ctx, id)
}

func (c *maintenanceControl) session(ctx context.Context, id string) (*session, error) {
	r, err := c.Control.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	s := c.h.session(r.Agent)
	if s == nil {
		return nil, chat.ErrNotFound
	}
	return s, nil
}

func (c *maintenanceControl) BeginRun(ctx context.Context, id, run, attachment string, now time.Time, ttl time.Duration) (chat.LeaseChange, error) {
	s, err := c.session(ctx, id)
	if err != nil {
		return chat.LeaseChange{}, err
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if s.record().MaintenanceHold {
		return chat.LeaseChange{}, ErrMaintenance
	}
	return c.Control.BeginRun(ctx, id, run, attachment, now, ttl)
}

func (c *maintenanceControl) Reset(ctx context.Context, id, attachment string, next chat.NewConversation, now time.Time) (chat.Conversation, error) {
	s, err := c.session(ctx, id)
	if err != nil {
		return chat.Conversation{}, err
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if s.record().MaintenanceHold {
		return chat.Conversation{}, ErrMaintenance
	}
	return c.Control.Reset(ctx, id, attachment, next, now)
}

// beginLifecycle counts operations rather than holding the admission mutex across
// ACP calls: initialize/session/new may call back into this host's MCP proxy.
func (s *session) beginLifecycle(allowHeld bool) (func(), error) {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if !allowHeld && s.record().MaintenanceHold {
		return nil, ErrMaintenance
	}
	s.lifecycle++
	return func() {
		s.maintenanceMu.Lock()
		s.lifecycle--
		s.maintenanceMu.Unlock()
	}, nil
}

// SetMaintenance freezes admission only at an idle checkpoint. It never stops an
// agent or cancels work. Lock order is queueMu -> maintenanceMu -> short mu use.
// Do not call Service methods here: their conversation lock precedes maintenanceMu.
func (h *Host) SetMaintenance(ctx context.Context, id string, hold bool) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	return h.setMaintenance(ctx, id, hold)
}

func (h *Host) setMaintenance(ctx context.Context, id string, hold bool) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	if h.control == nil {
		return s.status(), errors.New("maintenance requires Host.Control admission wiring")
	}
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	rec := s.record()
	if rec.MaintenanceHold == hold {
		// Retry a potentially failed durable write, not just the in-memory transition.
		return s.status(), h.persistDurable()
	}
	if s.lifecycle != 0 || s.mcpActive != 0 {
		return s.status(), fmt.Errorf("%w: lifecycle or MCP request in flight", chat.ErrBusy)
	}
	if hold {
		st := s.status()
		if rec.Archived || st.State == StateCrashed || st.State == StateStarting ||
			st.ActiveRun != "" || rec.ActivePrompt != 0 || len(rec.Queue) != 0 || len(rec.HeldCards) != 0 {
			return st, fmt.Errorf("%w: session must be idle with no queued input or held cards", chat.ErrBusy)
		}
		c, err := h.control.Get(ctx, rec.ConversationID)
		if err != nil {
			return st, err
		}
		if c.Closed || c.ActiveRun != "" {
			return st, fmt.Errorf("%w: conversation is closed or has an active run", chat.ErrBusy)
		}
	}
	s.mu.Lock()
	if hold {
		s.rec.MaintenanceQueuePaused = s.rec.QueuePaused
		s.rec.MaintenanceHold, s.rec.QueuePaused = true, true
	} else {
		s.rec.MaintenanceHold = false
		s.rec.QueuePaused = s.rec.MaintenanceQueuePaused
	}
	s.mu.Unlock()
	if err := h.persistDurable(); err != nil {
		// Fail closed, including a release whose rename succeeded but sync failed.
		s.mu.Lock()
		s.rec.MaintenanceHold, s.rec.QueuePaused = true, true
		s.mu.Unlock()
		_ = h.persistDurable()
		return s.status(), err
	}
	return s.status(), nil
}

// NativeState is an operator's explicit selection, not a runtime migration. Runtime
// configuration and transcript backups remain the operator's responsibility.
type NativeState struct {
	NativeRef      string `json:"native_ref"`
	StrictResume   bool   `json:"strict_resume"`
	PendingHandoff string `json:"pending_handoff"`
}

func (h *Host) SetNative(id string, next NativeState) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	return h.setNative(id, next)
}

func (h *Host) setNative(id string, next NativeState) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	if len(next.PendingHandoff) > 64<<10 || len(next.NativeRef) > 512 {
		return s.status(), errors.New("native_ref or pending_handoff is too large")
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	st := s.status()
	if !st.MaintenanceHold || st.State != StateStopped || st.ActiveRun != "" ||
		st.ActivePrompt != 0 || s.lifecycle != 0 || s.mcpActive != 0 {
		return st, fmt.Errorf("%w: native selection requires held and stopped session", ErrConflict)
	}
	s.mu.Lock()
	priorRef := s.rec.PreviousNative
	if s.rec.NativeRef != "" && next.NativeRef != s.rec.NativeRef {
		s.rec.PreviousNative = agentName(s.rec.AgentInfo) + ":" + s.rec.NativeRef
	}
	previous := NativeState{s.rec.NativeRef, s.rec.StrictResume, s.rec.PendingHandoff}
	s.rec.NativeRef, s.rec.StrictResume, s.rec.PendingHandoff = next.NativeRef, next.StrictResume, next.PendingHandoff
	s.mu.Unlock()
	if err := h.persistDurable(); err != nil {
		s.mu.Lock()
		s.rec.PreviousNative = priorRef
		s.rec.NativeRef, s.rec.StrictResume, s.rec.PendingHandoff = previous.NativeRef, previous.StrictResume, previous.PendingHandoff
		s.mu.Unlock()
		_ = h.persistDurable()
		return s.status(), err
	}
	return s.status(), nil
}

// A successful ACP response acknowledges the injected context. If persistence
// fails, retain it for the next prompt instead of silently losing the checkpoint.
// A crash in the acknowledgement window may repeat context; it never queues a turn.
func (s *session) ackHandoff(text string) {
	s.mu.Lock()
	if s.rec.PendingHandoff != text {
		s.mu.Unlock()
		return
	}
	s.rec.PendingHandoff = ""
	now := time.Now().UTC()
	s.rec.HandoffAckAt = &now
	s.mu.Unlock()
	if err := s.h.persistDurable(); err != nil {
		s.mu.Lock()
		if s.rec.PendingHandoff == "" {
			s.rec.PendingHandoff = text
		}
		s.mu.Unlock()
		_ = s.h.persistDurable()
		s.h.log.Warn("checkpoint acknowledgement not persisted; handoff retained", "session", s.rec.ID, "err", err)
	}
}

// beginMCP holds admission through response handling, including recording late
// card IDs. Discovery remains available while held: adapters can finish tool
// discovery asynchronously after session/new returns. Tool calls remain blocked.
func (s *session) beginMCP(method string) (func(), error) {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if s.record().MaintenanceHold && !(method == "initialize" || method == "notifications/initialized" || method == "tools/list" || method == "ping") {
		return nil, ErrMaintenance
	}
	s.mcpActive++
	return func() {
		s.maintenanceMu.Lock()
		s.mcpActive--
		s.maintenanceMu.Unlock()
	}, nil
}

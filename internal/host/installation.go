package host

import (
	"context"
	"errors"
	"fmt"
)

// EditInstallation stops only an idle continuity agent. All normal admissions,
// explicit starts and competing maintenance requests stay fenced during the edit.
// Removal leaves the session held so even a direct send by conversation ID fails.
func (h *Host) EditInstallation(ctx context.Context, seat, action string, apply, undo func() error) (err error) {
	h.installMu.Lock()
	defer h.installMu.Unlock()
	var current *session
	h.mu.Lock()
	for _, s := range h.sessions {
		r := s.record()
		if r.Seat != seat || r.Archived {
			continue
		}
		if current != nil {
			h.mu.Unlock()
			return ErrConflict
		}
		current = s
	}
	h.mu.Unlock()
	if current == nil {
		return apply()
	}
	r := current.record()
	if action == "restore" {
		if err = apply(); err != nil {
			return err
		}
		_, err = h.setMaintenance(ctx, r.ID, false)
		if err != nil {
			return errors.Join(err, undo())
		}
		return nil
	}
	if r.MaintenanceHold || (action == "change" && r.PendingHandoff != "") {
		return ErrConflict
	}
	if _, err = h.setMaintenance(ctx, r.ID, true); err != nil {
		return fmt.Errorf("%w: %v", ErrConflict, err)
	}
	release := true
	defer func() {
		if release {
			_, e := h.setMaintenance(ctx, r.ID, false)
			err = errors.Join(err, e)
		}
	}()
	current.stop()
	if err = apply(); err != nil {
		return err
	}
	if action == "remove" {
		release = false
		return nil
	}
	// The chat and its messages keep their IDs. Never resume a different
	// provider's private context or forward old messages without permission.
	_, err = h.setNative(r.ID, NativeState{StrictResume: true})
	if err != nil {
		if revert := undo(); revert != nil {
			release = false
			return errors.Join(err, revert)
		}
	}
	return err
}

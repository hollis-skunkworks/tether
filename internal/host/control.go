package host

// Session control (design: "Control and recovery"). Every operation targets a session id; those
// that could hit the wrong execution if late take an expected incarnation. Observation never wakes
// or launches anything; a process exit never decides task success.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"syscall"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/ledger"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/workspace"
)

// ErrIncarnation: the caller targeted an incarnation that is no longer current.
var ErrIncarnation = errors.New("incarnation mismatch")

// ErrNoActiveRun: an interrupt named a run that is not the one in flight (or none is).
var ErrNoActiveRun = errors.New("no such active run")

// ErrAgentTurn: the run in flight is one the agent started by itself (background work reporting
// back). ACP steering needs a prompt in flight, so it cannot take a steer; queue it (delivered as
// soon as that run ends) or interrupt.
var ErrAgentTurn = errors.New("agent_turn")

// ErrUnsupported: the session's runtime cannot do what was asked.
var ErrUnsupported = errors.New("unsupported")

// JournalReader is the lifecycle journal a checkpoint records its position in.
type JournalReader interface {
	Epoch() string
	HighWater() uint64
}

// SetJournal tells the host where lifecycle events are journaled (for checkpoint positions).
func (h *Host) SetJournal(j JournalReader) { h.journal = j }

func (h *Host) checkIncarnation(s *session, expected *time.Time) error {
	if expected == nil {
		return nil
	}
	cur := s.record().Incarnation
	if !cur.Equal(*expected) {
		return fmt.Errorf("%w: current incarnation is %s", ErrIncarnation, cur.Format(time.RFC3339Nano))
	}
	return nil
}

// Wake makes an existing resumable session ready. A running session needs no new process; a
// stopped one is resumed (its native session when the runtime keeps one). It never creates a
// session, and refuses while execution is unknown (recovery) or the session is only prepared.
func (h *Host) Wake(id string) (string, Status, error) {
	s := h.session(id)
	if s == nil {
		return "", Status{}, chat.ErrNotFound
	}
	rec := s.record()
	switch {
	case rec.Archived:
		return "", s.status(), fmt.Errorf("%w: the session is archived", ErrConflict)
	case rec.HoldStart:
		return "", s.status(), ErrPrepared
	case rec.Recovery != nil && rec.Recovery.State == "unreachable" && rec.Recovery.ResolvedAt.IsZero():
		return "", s.status(), fmt.Errorf("%w: execution is unknown; inspect and recover first", ErrRecovery)
	}
	if st := s.status(); st.PID != 0 || st.State == StateStarting {
		return "already_running", st, nil
	}
	// Like start: input queued while the session was stopped is delivered once it runs (a stop
	// pauses the queue so that queued sends do not restart a stopped session on their own).
	s.pauseQueue(false)
	err := s.ensureRunningMode(true)
	return "started", s.status(), err
}

// Interrupt cancels only the targeted run (runID "" : whatever run is in flight). Pending input
// stays queued and is reported; the queue is paused so the caller decides whether to drain it.
func (h *Host) Interrupt(id, runID string, expected *time.Time) (Status, []QueuedTurn, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, nil, chat.ErrNotFound
	}
	if err := h.checkIncarnation(s, expected); err != nil {
		return s.status(), nil, err
	}
	s.mu.Lock()
	t := s.cur
	s.mu.Unlock()
	if t == nil || (runID != "" && t.runID != runID) {
		return s.status(), s.record().Queue, ErrNoActiveRun
	}
	s.pauseQueue(true)
	t.Cancel()
	return s.status(), s.record().Queue, nil
}

// SendMode delivers text to session id the same way on every surface (launch API, MCP):
// "now" or "" submits a turn and refuses a busy agent (chat.ErrBusy, never a steer), "queue" holds
// it for the next turn (and wakes an idle agent), "steer" puts it into the active run.
func (h *Host) SendMode(ctx context.Context, id, text, requestID, mode string) (SendResult, error) {
	switch mode {
	case "steer":
		return h.Steer(ctx, id, text, requestID)
	case "", "now", "queue":
		st, err := h.Status(id)
		if err != nil {
			return SendResult{}, err
		}
		return h.SendToSeatOpts(ctx, st.Seat, SendOpts{Text: text, Session: id, Queue: mode == "queue", RequestID: requestID})
	}
	return SendResult{}, fmt.Errorf("%w: mode is now, queue or steer", ErrInvalid)
}

// Steer fallbacks: what a steer does when the agent cannot take it (no ACP steering, e.g. agy, or no
// active run). "" refuses (unsupported / no_active_run), so the caller decides.
const (
	SteerFallbackQueue     = "queue"     // deliver as the next turn, after the active one
	SteerFallbackInterrupt = "interrupt" // cancel the active turn and deliver this as the next one
)

// SteerOr steers, or applies the fallback when the agent cannot take a steer. applied names what
// happened instead ("" : it was steered or refused): "queue", "interrupt" or "send" (idle agent).
func (h *Host) SteerOr(ctx context.Context, id, text, requestID, fallback string) (res SendResult, applied string, err error) {
	switch fallback {
	case "":
		res, err = h.Steer(ctx, id, text, requestID)
		return res, "", err
	case SteerFallbackQueue, SteerFallbackInterrupt:
	default:
		return SendResult{}, "", fmt.Errorf("%w: fallback is queue or interrupt", ErrInvalid)
	}
	s := h.session(id)
	if s == nil {
		return SendResult{}, "", chat.ErrNotFound
	}
	s.mu.Lock()
	t := s.cur
	s.mu.Unlock()
	if t != nil && s.canSteer() && !t.agentStarted {
		res, err = h.Steer(ctx, id, text, requestID)
		return res, "", err
	}
	rec := s.record()
	res, err = h.SendToSeatOpts(ctx, rec.Seat, SendOpts{Text: text, Session: id, Queue: true, RequestID: requestID})
	if err != nil || res.Duplicate || !res.Queued {
		if err == nil && !res.Queued && !res.Duplicate {
			applied = "send" // idle: it is the next turn already
		}
		return res, applied, err
	}
	if fallback == SteerFallbackQueue || t == nil {
		return res, SteerFallbackQueue, nil
	}
	// Interrupt: this input goes first, then the active turn is cancelled; the queue stays running so
	// it is delivered as soon as the run slot is free (input queued before it follows).
	s.queueFirst(res.QueueID)
	t.Cancel()
	return res, SteerFallbackInterrupt, nil
}

// queueFirst moves a queued item to the front of the session's input queue.
func (s *session) queueFirst(queueID string) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.update(func(r *Record) {
		for i, q := range r.Queue {
			if q.ID == queueID && i > 0 {
				item := r.Queue[i]
				copy(r.Queue[1:i+1], r.Queue[:i])
				r.Queue[0] = item
				return
			}
		}
	})
}

// Steer puts text into the active run (ACP steering). It never opens a turn: with no active run
// or no steering support it reports so, and the caller can send or queue instead.
func (h *Host) Steer(ctx context.Context, id, text, turnID string) (SendResult, error) {
	s := h.session(id)
	if s == nil {
		return SendResult{}, chat.ErrNotFound
	}
	out := SendResult{Session: id, TurnID: turnID}
	if out.TurnID == "" {
		out.TurnID = newTurnID()
	}
	prior, existing, err := h.turnAccept(id, out.TurnID, "steer\x00"+text)
	if err != nil {
		return out, err
	}
	if existing {
		out.Duplicate, out.RunID, out.TurnState = true, prior.RunID, string(prior.State)
		return out, nil
	}
	if s.record().CloseRequested != nil {
		h.turnMark(id, out.TurnID, ledger.TurnRefused, func(x *ledger.Turn) { x.Error = "refused: the session is closing" })
		return out, ErrClosing
	}
	s.mu.Lock()
	t := s.cur
	s.mu.Unlock()
	if t == nil {
		h.turnMark(id, out.TurnID, ledger.TurnRefused, func(x *ledger.Turn) { x.Error = "refused: no active run to steer" })
		return out, ErrNoActiveRun
	}
	if !s.canSteer() {
		h.turnMark(id, out.TurnID, ledger.TurnRefused, func(x *ledger.Turn) { x.Error = "refused: the agent does not support steering" })
		return out, fmt.Errorf("%w: the agent did not advertise ACP steering", ErrUnsupported)
	}
	if t.agentStarted {
		h.turnMark(id, out.TurnID, ledger.TurnRefused, func(x *ledger.Turn) { x.Error = "refused: the run is one the agent started itself; it takes no steer" })
		return out, fmt.Errorf("%w: run %s is a turn the agent started itself (background work reporting back); ACP steering needs a prompt in flight. Queue it (delivered as soon as this run ends) or steer with fallback queue|interrupt", ErrAgentTurn, t.runID)
	}
	h.turnMark(id, out.TurnID, ledger.TurnDispatched, func(x *ledger.Turn) { x.RunID, x.Incarnation = t.runID, s.record().Incarnation })
	ok, err := t.Steer(ctx, text)
	switch {
	case err != nil:
		h.turnMark(id, out.TurnID, ledger.TurnUncertain, func(x *ledger.Turn) { x.Error = "steer: " + err.Error() })
		return out, err
	case !ok:
		h.turnMark(id, out.TurnID, ledger.TurnFailed, func(x *ledger.Turn) { x.Error = "the run ended before the steer was taken" })
		return out, ErrNoActiveRun
	}
	h.turnMark(id, out.TurnID, ledger.TurnAcknowledged, nil)
	h.turnMark(id, out.TurnID, ledger.TurnCompleted, nil)
	out.RunID = t.runID
	return out, nil
}

func newCheckpointID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "ckpt_" + hex.EncodeToString(b[:])
}

// Checkpoint persists what a successor or a reboot needs: config revision, journal position,
// runtime references, pending input, open turns and an optional handoff. With hold, admission is
// paused first (the session must be idle). It reports what was actually captured and never closes
// work or stops the agent.
func (h *Host) Checkpoint(ctx context.Context, id, handoff string, hold bool) (CheckpointRef, Status, error) {
	s := h.session(id)
	if s == nil {
		return CheckpointRef{}, Status{}, chat.ErrNotFound
	}
	if len(handoff) > 64<<10 {
		return CheckpointRef{}, s.status(), fmt.Errorf("%w: handoff is larger than 64 KiB", ErrInvalid)
	}
	if hold {
		if _, err := h.SetMaintenance(ctx, id, true); err != nil {
			return CheckpointRef{}, s.status(), err
		}
	}
	rec := s.record()
	seat, _ := h.seatFor(rec)
	ck := CheckpointRef{ID: newCheckpointID(), At: time.Now().UTC(), Incarnation: rec.Incarnation, ConfigRevision: rec.ConfigRevision,
		NativeRef: rec.NativeRef, Harness: agentName(rec.AgentInfo), Transcript: h.transcriptRef(rec), Handoff: handoff, Held: rec.MaintenanceHold}
	if ck.Harness == "" {
		ck.Harness = seat.ACP.Adapter
	}
	captured := []string{"config_revision", "transcript_locator", "pending_input", "open_turns"}
	var missing []string
	if ck.NativeRef != "" {
		captured = append(captured, "native_ref")
	} else {
		missing = append(missing, "native_ref: the runtime has not reported a native session")
	}
	if h.journal != nil {
		ck.JournalSeq, ck.JournalEpoch = h.journal.HighWater(), h.journal.Epoch()
		captured = append(captured, "journal_position")
	} else {
		missing = append(missing, "journal_position: no lifecycle journal configured")
	}
	for _, q := range rec.Queue {
		ck.PendingInput = append(ck.PendingInput, q.ID)
	}
	for _, t := range h.OpenTurns(id) {
		ck.OpenTurns = append(ck.OpenTurns, t.TurnID+":"+string(t.State))
	}
	if handoff != "" {
		captured = append(captured, "handoff")
	}
	if rec.Workspace != nil {
		if rep, err := workspace.Verify(*rec.Workspace); err == nil {
			intact := rep.Intact
			ck.WorkspaceIntact = &intact
			captured = append(captured, "workspace_check")
		} else {
			missing = append(missing, "workspace_check: "+err.Error())
		}
	}
	if st := s.status(); st.ActiveRun != "" {
		missing = append(missing, "turn_in_flight: run "+st.ActiveRun+" was running; its tail is not in this checkpoint")
	}
	if missing == nil {
		missing = []string{}
	}
	ck.Captured, ck.Missing = captured, missing
	s.update(func(r *Record) {
		r.Checkpoints = append(r.Checkpoints, ck)
		if n := len(r.Checkpoints); n > maxCheckpoints {
			r.Checkpoints = append([]CheckpointRef(nil), r.Checkpoints[n-maxCheckpoints:]...)
		}
	})
	if err := h.persistDurable(); err != nil {
		return ck, s.status(), err
	}
	h.cfg.Lifecycle.Emit(s.event(lifecycle.Checkpoint, "checkpoint", func(e *lifecycle.Event) { e.LastStatus = "checkpoint " + ck.ID }))
	return ck, s.status(), nil
}

// CheckpointByID finds a session's checkpoint.
func (h *Host) CheckpointByID(id, ckpt string) (CheckpointRef, bool) {
	s := h.session(id)
	if s == nil {
		return CheckpointRef{}, false
	}
	for _, c := range s.record().Checkpoints {
		if c.ID == ckpt {
			return c, true
		}
	}
	return CheckpointRef{}, false
}

// RestartIncarnation replaces the agent process (native resume when the runtime supports it) and
// records a new incarnation. expected, when set, must be the current incarnation.
func (h *Host) RestartIncarnation(id string, expected *time.Time) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	if err := h.checkIncarnation(s, expected); err != nil {
		return s.status(), err
	}
	return h.Restart(id)
}

// Reboot rebuilds the runtime from the selected configuration and, optionally, a checkpoint: the
// agent starts with a fresh native context (never a different runtime's native reference), the
// checkpoint's handoff is given on its first turn, and the workspace, queue and conversation are
// kept. The session must be held or idle.
func (h *Host) Reboot(id, checkpointID string, expected *time.Time) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	if err := h.checkIncarnation(s, expected); err != nil {
		return s.status(), err
	}
	var handoff string
	if checkpointID != "" {
		ck, ok := h.CheckpointByID(id, checkpointID)
		if !ok {
			return s.status(), fmt.Errorf("%w: checkpoint %s", chat.ErrNotFound, checkpointID)
		}
		handoff = ck.Handoff
	}
	if st := s.status(); st.ActiveRun != "" {
		return st, fmt.Errorf("%w: a run is in flight; interrupt or wait for it first", chat.ErrBusy)
	}
	done, err := s.beginLifecycle(true)
	if err != nil {
		return s.status(), err
	}
	defer done()
	s.pauseQueue(true)
	s.stop()
	s.mu.Lock()
	if s.rec.NativeRef != "" {
		s.rec.PreviousNative = agentName(s.rec.AgentInfo) + ":" + s.rec.NativeRef
	}
	s.rec.NativeRef, s.rec.StrictResume, s.rec.Continue = "", false, true
	if handoff != "" {
		s.rec.PendingHandoff, s.rec.HandoffAckAt = handoff, nil
	}
	s.mu.Unlock()
	if err := h.persistDurable(); err != nil {
		return s.status(), err
	}
	s.pauseQueue(false)
	err = s.ensureRunningMode(true)
	return s.status(), err
}

// Shutdown stops the agent gracefully (SIGTERM, then SIGKILL after grace) and keeps the session
// resumable; Terminate is the same with a short grace. Exit evidence goes to the lifecycle journal.
func (h *Host) ShutdownSession(id string, grace time.Duration, by string, expected *time.Time) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	if err := h.checkIncarnation(s, expected); err != nil {
		return s.status(), err
	}
	done, err := s.beginLifecycle(true)
	if err != nil {
		return s.status(), err
	}
	defer done()
	s.update(func(r *Record) { r.ShutdownBy = by })
	s.pauseQueue(true)
	s.stopWithin(grace)
	return s.status(), nil
}

// Recover acts on recovery evidence after a host restart. Actions:
//   - "reattach": try the recorded shim again (it may have been briefly unreachable);
//   - "takeover": the previous process is unreachable but may be alive. Re-verify it is this
//     session's shim (its command line names this session's socket), end its process group, and
//     mark the execution lost (turns in flight become uncertain). Never signals an unverified pid;
//   - "restore": after a confirmed loss, start again from durable state (native resume where the
//     runtime supports it, else a fresh context with the continuity files).
func (h *Host) Recover(id, action string) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	rec := s.record()
	ev := rec.Recovery
	if ev == nil || !ev.ResolvedAt.IsZero() {
		return s.status(), fmt.Errorf("%w: the session has no open recovery", ErrConflict)
	}
	switch action {
	case "reattach":
		if rec.Shim == nil {
			return s.status(), fmt.Errorf("%w: no shim recorded to reattach to", ErrConflict)
		}
		s.reattach()
		if st := s.status(); st.PID == 0 {
			return st, fmt.Errorf("%w: reattach failed: %s", ErrRecovery, s.record().Recovery.Error)
		}
		return s.status(), nil
	case "takeover":
		if ev.State != "unreachable" {
			return s.status(), fmt.Errorf("%w: takeover applies to an unreachable process (state %s)", ErrConflict, ev.State)
		}
		pid := ev.PID
		socket := ""
		if ev.Shim != nil {
			socket = ev.Shim.Socket
		}
		if pid == 0 {
			pid = shimPIDFor(socket)
		}
		if pid == 0 {
			return s.status(), fmt.Errorf("%w: no process could be verified as this session's shim; it may still be running elsewhere: stop it by hand, then recover with restore after a restart", ErrRecovery)
		}
		{
			alive, checked := processAlive(pid, socket)
			if !checked {
				return s.status(), fmt.Errorf("%w: cannot verify pid %d is this session's shim", ErrRecovery, pid)
			}
			if alive {
				_ = syscall.Kill(-pid, syscall.SIGTERM) // the shim leads its own process group (setsid)
				_ = syscall.Kill(pid, syscall.SIGTERM)
				deadline := time.Now().Add(3 * time.Second)
				for time.Now().Before(deadline) {
					if a, _ := processAlive(pid, socket); !a {
						break
					}
					time.Sleep(50 * time.Millisecond)
				}
				if a, _ := processAlive(pid, socket); a {
					_ = syscall.Kill(-pid, syscall.SIGKILL)
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			}
		}
		s.update(func(r *Record) {
			r.Recovery.State, r.Recovery.ProcessAlive = "taken_over", false
			r.Recovery.ResolvedAt, r.Recovery.Resolution = time.Now().UTC(), "takeover"
			r.Shim, r.ActivePrompt, r.ActiveRun, r.ActiveTurn = nil, 0, "", ""
		})
		h.turnsUncertain(id, "the previous process was taken over")
		return s.status(), nil
	case "restore":
		if ev.State != "lost" {
			return s.status(), fmt.Errorf("%w: restore needs a confirmed loss (state %s); use takeover for an unreachable process", ErrConflict, ev.State)
		}
		s.update(func(r *Record) { r.Recovery.ResolvedAt, r.Recovery.Resolution = time.Now().UTC(), "restore" })
		err := s.ensureRunningMode(true)
		return s.status(), err
	}
	return s.status(), fmt.Errorf("%w: action must be reattach, takeover or restore", ErrInvalid)
}

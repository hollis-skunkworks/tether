package terminalhost

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	takeoverGrace = 3 * time.Second
	takeoverKill  = 2 * time.Second
)

// Evidence is what Status observed about a session's shim process.
type Evidence struct {
	PID           int  `json:"pid"`            // recorded shim PID; 0 for records that predate it
	SocketPresent bool `json:"socket_present"` // the control socket file exists
	// ProcessAlive means PID is a live (non-zombie) process whose command
	// line names this session's control socket.
	ProcessAlive bool `json:"process_alive"`
	// PIDReused means PID is alive but belongs to some other process, so the
	// recorded shim has exited.
	PIDReused bool `json:"pid_reused,omitempty"`
	// LastSeen is when the shim last wrote terminal output to the journal.
	LastSeen     *time.Time `json:"last_seen,omitempty"`
	ControlError string     `json:"control_error,omitempty"` // why the control socket did not answer
	CheckedAt    time.Time  `json:"checked_at"`
}

func (h *Host) inspect(rec session) Evidence {
	socket := h.socketPath(rec.ID)
	evidence := Evidence{PID: rec.ShimPID}
	if _, err := os.Lstat(socket); err == nil {
		evidence.SocketPresent = true
	}
	if rec.ShimPID > 0 {
		alive, match := processMatches(rec.ShimPID, socket)
		evidence.ProcessAlive = alive && match
		evidence.PIDReused = alive && !match
	}
	if info, err := os.Stat(filepath.Join(h.cfg.Root, rec.ID, "journal")); err == nil {
		seen := info.ModTime().UTC()
		evidence.LastSeen = &seen
	}
	evidence.CheckedAt = time.Now().UTC()
	return evidence
}

// processMatches reports whether pid is a live, non-zombie process and
// whether its command line has socket as an argument (or a -flag=socket
// argument).
func processMatches(pid int, socket string) (alive, match bool) {
	proc := filepath.Join("/proc", strconv.Itoa(pid))
	stat, err := os.ReadFile(filepath.Join(proc, "stat"))
	if err != nil {
		return false, false
	}
	// The state follows the parenthesized command name, which may itself
	// contain parentheses.
	end := bytes.LastIndexByte(stat, ')')
	if end < 0 || end+2 >= len(stat) {
		return false, false
	}
	if state := stat[end+2]; state == 'Z' || state == 'X' || state == 'x' {
		return false, false
	}
	cmdline, err := os.ReadFile(filepath.Join(proc, "cmdline"))
	if err != nil {
		// It was alive a moment ago; without its cmdline it cannot match.
		return true, false
	}
	for _, arg := range strings.Split(string(cmdline), "\x00") {
		if arg == socket || (strings.HasPrefix(arg, "-") && strings.HasSuffix(arg, "="+socket)) {
			return true, true
		}
	}
	return true, false
}

// Takeover terminates the shim of an unreachable session: its control
// socket does not answer but its recorded process is alive. It re-verifies
// that the PID's command line names this session's socket, then sends
// SIGTERM and, after 3s, SIGKILL to that exact process (pinned by a pidfd,
// so a reused PID is never signalled), and records taken_over_at. It holds
// the host lock for up to about 5s.
func (h *Host) Takeover(ctx context.Context, id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, err := h.load(id)
	if err != nil {
		return err
	}
	status, err := h.status(ctx, rec)
	if err != nil {
		return err
	}
	if status.State != StateUnreachable {
		return fmt.Errorf("%w: takeover needs an unreachable terminal; state is %s", errConflict, status.State)
	}
	if rec.ShimPID < 1 {
		return fmt.Errorf("%w: no shim PID is recorded for this terminal", errConflict)
	}
	signalled, err := terminateVerified(rec.ShimPID, h.socketPath(id), takeoverGrace)
	if signalled {
		now := time.Now().UTC()
		rec.TakenOverAt = &now
		if saveErr := h.save(rec); saveErr != nil && err == nil {
			err = saveErr
		}
	}
	return err
}

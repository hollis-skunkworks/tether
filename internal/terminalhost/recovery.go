package terminalhost

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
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

// terminateVerified signals pid only after pinning it with a pidfd and
// confirming its command line names socket. signalled reports whether any
// signal was sent.
func terminateVerified(pid int, socket string, grace time.Duration) (signalled bool, err error) {
	fd, err := unix.PidfdOpen(pid, 0)
	if errors.Is(err, unix.ESRCH) {
		return false, fmt.Errorf("%w: shim process %d has already exited", errConflict, pid)
	}
	if err != nil {
		return false, fmt.Errorf("pin shim process %d: %w", pid, err)
	}
	defer func() { _ = unix.Close(fd) }()
	// The pidfd pins the process, so this check and the signals below
	// address the same one.
	alive, match := processMatches(pid, socket)
	if !alive {
		return false, fmt.Errorf("%w: shim process %d has already exited", errConflict, pid)
	}
	if !match {
		return false, fmt.Errorf("%w: process %d does not belong to this terminal session; not signalled", errConflict, pid)
	}
	if err := unix.PidfdSendSignal(fd, unix.SIGTERM, nil, 0); err != nil {
		if errors.Is(err, unix.ESRCH) {
			return false, nil
		}
		return false, fmt.Errorf("signal shim process %d: %w", pid, err)
	}
	if pidfdExited(fd, grace) {
		return true, nil
	}
	if err := unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0); err != nil && !errors.Is(err, unix.ESRCH) {
		return true, fmt.Errorf("kill shim process %d: %w", pid, err)
	}
	if pidfdExited(fd, takeoverKill) {
		return true, nil
	}
	return true, fmt.Errorf("shim process %d did not exit after SIGKILL", pid)
}

// pidfdExited waits up to timeout for the process behind fd to exit.
func pidfdExited(fd int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining < 0 {
			remaining = 0
		}
		fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		n, err := unix.Poll(fds, int(remaining.Milliseconds()))
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return false
		}
		if n > 0 {
			return true
		}
		if remaining == 0 {
			return false
		}
	}
}

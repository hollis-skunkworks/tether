//go:build linux

package terminalhost

import (
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/unix"
)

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

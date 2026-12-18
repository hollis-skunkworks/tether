//go:build !linux

package terminalhost

import (
	"fmt"
	"time"
)

// terminateVerified needs a pidfd to pin the process before checking it, which only Linux offers.
// Elsewhere takeover is refused rather than signalling a pid that could have been reused.
func terminateVerified(pid int, socket string, grace time.Duration) (bool, error) {
	return false, fmt.Errorf("%w: takeover needs Linux pidfds to verify process %d; stop it by hand", errConflict, pid)
}

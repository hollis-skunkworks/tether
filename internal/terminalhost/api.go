package terminalhost

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"

	"github.com/hollis-skunkworks/tether/internal/shim"
)

// Spec is a seat-less terminal launch. Dir and Env are already prepared by
// the caller (a private workspace); terminalhost doesn't build them.
type Spec struct {
	// ID optionally preassigns the session id: 16 lowercase hex characters.
	// An id that already names a session directory fails with ErrExists and
	// starts nothing. Empty means a random id.
	ID        string
	Label     string            // [a-z0-9][a-z0-9-]{0,62}, stored as the record's Seat for display
	Adapter   string            // key into Config.Adapters
	Dir       string            // absolute working directory
	Workspace string            // optional absolute private workspace root; recorded only (defaults to Dir)
	Env       []string          // full environment; nil means an empty one, never the host's
	LaunchID  string            // optional, stored on the record
	Context   map[string]string // optional, stored on the record and returned in Status
}

var (
	labelPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	idPattern    = regexp.MustCompile(`^[0-9a-f]{16}$`)
)

// LaunchSpec always starts a new terminal session in s.Dir. Other sessions,
// idle or not, never refuse it; only Config.MaxLive can (ErrAdmission).
// Seat maintenance holds do not apply to spec launches.
func (h *Host) LaunchSpec(ctx context.Context, s Spec) (Status, error) {
	if !labelPattern.MatchString(s.Label) {
		return Status{}, fmt.Errorf("%w: label must match [a-z0-9][a-z0-9-]{0,62}", ErrInvalid)
	}
	if s.ID != "" && !idPattern.MatchString(s.ID) {
		return Status{}, fmt.Errorf("%w: id must be 16 lowercase hex characters", ErrInvalid)
	}
	command := h.cfg.Adapters[s.Adapter]
	if len(command) == 0 {
		return Status{}, fmt.Errorf("%w: terminal adapter %q is not configured", ErrInvalid, s.Adapter)
	}
	if !filepath.IsAbs(s.Dir) || filepath.Clean(s.Dir) != s.Dir {
		return Status{}, fmt.Errorf("%w: dir must be a clean absolute path", ErrInvalid)
	}
	workspace := s.Workspace
	if workspace == "" {
		workspace = s.Dir
	} else if !filepath.IsAbs(workspace) || filepath.Clean(workspace) != workspace {
		return Status{}, fmt.Errorf("%w: workspace must be a clean absolute path", ErrInvalid)
	}
	info, err := os.Stat(s.Dir)
	if err != nil {
		return Status{}, err
	}
	if !info.IsDir() {
		return Status{}, fmt.Errorf("%w: workspace %s is not a directory", ErrInvalid, s.Dir)
	}
	env := append([]string{}, s.Env...)

	h.mu.Lock()
	defer h.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Status{}, err
	}
	if s.ID != "" {
		// Report a reused id before admission; spawn's Mkdir is the atomic check.
		if _, err := os.Lstat(filepath.Join(h.cfg.Root, s.ID)); err == nil {
			return Status{}, ErrExists
		}
	}
	if err := h.admit(ctx, "", false); err != nil {
		return Status{}, err
	}
	rec := session{
		ID: s.ID, Seat: s.Label, Label: s.Label, LaunchID: s.LaunchID,
		Dir: s.Dir, Workspace: workspace, Context: maps.Clone(s.Context),
	}
	return h.spawn(ctx, rec, s.Dir, command, env)
}

// Status reports a session's state with recovery evidence.
func (h *Host) Status(ctx context.Context, id string) (Status, error) {
	return h.sessionStatus(ctx, id)
}

// Stop asks the shim to hang up the terminal program, with a kill fallback.
// Poll Status to confirm the exit. A non-empty result Error is also returned
// as an error.
func (h *Host) Stop(ctx context.Context, id string) (shim.TerminalResult, error) {
	return h.controlResult(ctx, id, shim.TerminalFrame{Terminal: "stop"})
}

// Interrupt writes Ctrl-C to the terminal.
func (h *Host) Interrupt(ctx context.Context, id string) (shim.TerminalResult, error) {
	return h.controlResult(ctx, id, shim.TerminalFrame{Terminal: "interrupt"})
}

// Resize sets the terminal window size.
func (h *Host) Resize(ctx context.Context, id string, rows, cols uint16) (shim.TerminalResult, error) {
	if rows == 0 || cols == 0 {
		return shim.TerminalResult{}, fmt.Errorf("%w: rows and cols must be positive", ErrInvalid)
	}
	return h.controlResult(ctx, id, shim.TerminalFrame{Terminal: "resize", Rows: rows, Cols: cols})
}

// Input writes 1 to 32768 bytes to the terminal and reports how many were
// written. Bytes can be written even when an error is returned; an input
// whose outcome is unknown must not be retried blindly.
func (h *Host) Input(ctx context.Context, id string, data []byte) (int, error) {
	if len(data) == 0 || len(data) > maxInputBytes {
		return 0, fmt.Errorf("%w: input must be 1 to %d bytes", ErrInvalid, maxInputBytes)
	}
	result, err := h.controlResult(ctx, id, shim.TerminalFrame{Terminal: "input", Data: data})
	return result.BytesWritten, err
}

// SetHold persists the session's maintenance hold.
func (h *Host) SetHold(ctx context.Context, id string, hold bool) (Status, error) {
	return h.setMaintenance(ctx, id, hold)
}

func (h *Host) controlResult(ctx context.Context, id string, frame shim.TerminalFrame) (shim.TerminalResult, error) {
	result, err := h.control(ctx, id, frame)
	if err == nil && result.Error != "" {
		err = errors.New("terminal control failed: " + result.Error)
	}
	return result, err
}

const (
	Supported = "supported"
)

// Capabilities reports, for the terminal transport, each operation as
// "supported" or "unsupported: <why>".
func Capabilities() map[string]string {
	return map[string]string{
		"inspect":   Supported, // Status, with process evidence when the socket is unreachable
		"replay":    Supported, // Events with a journal byte-offset cursor
		"input":     Supported,
		"interrupt": Supported, // Ctrl-C through the PTY line discipline
		"resize":    Supported,
		"hold":      Supported, // SetHold maintenance hold
		"stop":      Supported, // SIGHUP to the program with SIGKILL fallback
		"terminate": Supported, // Takeover: SIGTERM then SIGKILL to a verified, unreachable shim

		"turns":             "unsupported: a PTY is a byte stream with no turn boundaries",
		"queue":             "unsupported: input is written to the PTY immediately; there is no prompt queue",
		"steer":             "unsupported: no structured turn to steer; send input instead",
		"nudge_receipt":     "unsupported: the PTY has no acknowledgement that the program read or acted on input",
		"checkpoint_native": "unsupported: the shim cannot snapshot an arbitrary terminal program's state",
		"resume_native":     "unsupported: an exited terminal program cannot be resumed; launch a new session",
		"restart":           "unsupported: each launch is a new session; the host never relaunches a program in place",
		"reboot":            "unsupported: no in-place reboot of the shim or program; stop and launch a new session",
	}
}

// Package terminalhost hosts PTY sessions launched from rendered boot
// directories (seat launches) or from a caller-prepared Spec (seat-less
// launches with a private workspace).
package terminalhost

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hollis-skunkworks/tether/internal/seats"
	"github.com/hollis-skunkworks/tether/internal/shim"
)

const (
	sessionIDBytes     = 8
	controlTimeout     = 2 * time.Second
	maxSocketPathBytes = 103
)

var (
	ErrNotFound    = errors.New("terminal session or seat not found")
	ErrConflict    = errors.New("terminal session conflict")
	ErrMaintenance = errors.New("terminal seat is held for maintenance")
	// ErrAdmission refuses a launch because the operator-configured
	// Config.MaxLive limit on running terminal processes is reached. It is
	// an infrastructure limit, never a refusal because other sessions exist.
	ErrAdmission = errors.New("terminal admission refused")
	// ErrExists refuses a Spec whose preassigned ID already names a session
	// directory. Nothing is started. It matches ErrConflict too.
	ErrExists = fmt.Errorf("%w: terminal session id already exists", ErrConflict)
	// ErrInvalid rejects a malformed Go API request (label, dir, input size).
	ErrInvalid = errors.New("invalid terminal request")

	errNotFound    = ErrNotFound
	errConflict    = ErrConflict
	errMaintenance = ErrMaintenance
)

type Config struct {
	BootRoot string
	Root     string
	Adapters map[string][]string
	Shim     []string
	// Deprecated: MaxConcurrent is unused. Terminal launches are no longer
	// refused at a seat's session count; use MaxLive for an infrastructure
	// limit.
	MaxConcurrent int
	// MaxLive, when above zero, is the operator-configured limit on running
	// terminal processes (state running or unreachable) across all sessions
	// of this host. A launch at the limit fails with ErrAdmission.
	MaxLive         int
	MaintenanceHeld func(string) bool
}

type Host struct {
	cfg Config
	mu  sync.Mutex // serializes creates and the single-authority socket handoff
}

func New(cfg Config) (*Host, error) {
	if len(cfg.Shim) == 0 {
		return nil, errors.New("terminal host needs a shim command")
	}
	root, err := filepath.Abs(cfg.Root)
	if err != nil {
		return nil, err
	}
	cfg.Root = root
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		return nil, errors.New("terminal host root must be a mode-0700 directory")
	}
	return &Host{cfg: cfg}, nil
}

type session struct {
	ID              string    `json:"id"`
	Seat            string    `json:"seat"`
	CreatedAt       time.Time `json:"created_at"`
	MaintenanceHold bool      `json:"maintenance_hold"`
	// Label, LaunchID, Dir, Workspace and Context are set for Spec
	// (seat-less) launches. Dir is the working directory; Workspace is the
	// private workspace root (Dir when the spec gave none).
	Label     string            `json:"label,omitempty"`
	LaunchID  string            `json:"launch_id,omitempty"`
	Dir       string            `json:"dir,omitempty"`
	Workspace string            `json:"workspace,omitempty"`
	Context   map[string]string `json:"context,omitempty"`
	// ShimPID and Socket are recorded at spawn as recovery evidence.
	ShimPID     int        `json:"shim_pid,omitempty"`
	Socket      string     `json:"socket,omitempty"`
	TakenOverAt *time.Time `json:"taken_over_at,omitempty"`
}

// Session states reported by Status.
const (
	StateRunning = "running" // the shim answered on its control socket
	// StateUnreachable means the control socket did not answer but the
	// recorded shim process is alive (or cannot be ruled out): execution
	// state is unknown. Takeover may terminate it.
	StateUnreachable = "unreachable"
	StateExited      = "exited" // the shim process is gone
)

type Status struct {
	session
	State    string    `json:"state"`
	PID      int       `json:"pid,omitempty"` // the terminal program's PID, from the shim
	Evidence *Evidence `json:"evidence,omitempty"`
}

func (h *Host) load(id string) (session, error) {
	var rec session
	decoded, err := hex.DecodeString(id)
	if err != nil || len(decoded) != sessionIDBytes {
		return rec, errNotFound
	}
	data, err := os.ReadFile(filepath.Join(h.cfg.Root, id, "session.json"))
	if errors.Is(err, os.ErrNotExist) {
		return rec, errNotFound
	}
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return rec, err
	}
	if rec.ID != id {
		return rec, errors.New("stored terminal id does not match its directory")
	}
	return rec, nil
}

// socketPath is derived from the host root, never read from session.json, so
// an edited record cannot redirect control or Takeover elsewhere.
func (h *Host) socketPath(id string) string {
	return filepath.Join(h.cfg.Root, id, "sock")
}

func (h *Host) controlConn(ctx context.Context, id string) (net.Conn, *json.Decoder, int, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", h.socketPath(id))
	if err != nil {
		return nil, nil, 0, err
	}
	fail := func(err error) (net.Conn, *json.Decoder, int, error) {
		_ = conn.Close()
		return nil, nil, 0, err
	}
	deadline := time.Now().Add(controlTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return fail(err)
	}
	if err := json.NewEncoder(conn).Encode(shim.Control{Shim: "hello", ControlOnly: true}); err != nil {
		return fail(err)
	}
	dec := json.NewDecoder(bufio.NewReader(conn))
	var hello shim.Control
	if err := dec.Decode(&hello); err != nil {
		return fail(err)
	}
	if hello.Shim != "hello" || hello.PID < 1 || hello.Base != 0 {
		return fail(errors.New("terminal shim is not a valid session journal"))
	}
	return conn, dec, hello.PID, nil
}

func (h *Host) status(ctx context.Context, rec session) (Status, error) {
	conn, _, pid, err := h.controlConn(ctx, rec.ID)
	if err == nil {
		_ = conn.Close()
		evidence := h.inspect(rec)
		return Status{session: rec, State: StateRunning, PID: pid, Evidence: &evidence}, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return Status{}, ctxErr
	}
	// The control socket did not answer. Inspect the process before
	// deciding whether the terminal is gone.
	evidence := h.inspect(rec)
	evidence.ControlError = err.Error()
	state := StateExited
	if evidence.ProcessAlive || (rec.ShimPID < 1 && evidence.SocketPresent) {
		state = StateUnreachable
	}
	return Status{session: rec, State: state, Evidence: &evidence}, nil
}

func (h *Host) sessionStatus(ctx context.Context, id string) (Status, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, err := h.load(id)
	if err != nil {
		return Status{}, err
	}
	return h.status(ctx, rec)
}

func (h *Host) launch(ctx context.Context, seatID string) (Status, error) {
	all, err := seats.Scan(h.cfg.BootRoot)
	if err != nil {
		return Status{}, err
	}
	index := slices.IndexFunc(all, func(seat seats.Seat) bool { return seat.Seat == seatID })
	if index < 0 || all[index].Terminal == nil {
		return Status{}, errNotFound
	}
	seat := all[index]
	if seat.Err != "" {
		return Status{}, fmt.Errorf("%w: %s", errConflict, seat.Err)
	}
	command := h.cfg.Adapters[seat.Terminal.Adapter]
	if len(command) == 0 {
		return Status{}, fmt.Errorf("%w: terminal adapter %q is not configured", errConflict, seat.Terminal.Adapter)
	}
	env, err := seat.Environ(hostEnv())
	if err != nil {
		return Status{}, err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Status{}, err
	}
	if h.cfg.MaintenanceHeld != nil && h.cfg.MaintenanceHeld(seatID) {
		return Status{}, errMaintenance
	}
	// The owner's open of a continuity seat resumes its running session (its
	// preferred continuing session, operator configuration). This never limits:
	// a seat-less launch (LaunchSpec) always starts a new session.
	if seat.Shape == seats.Continuity {
		if err := h.admit(ctx, seatID, true); err != nil {
			return Status{}, err // a maintenance hold on the seat's session refuses the open
		}
		if st, ok := h.runningOf(ctx, seatID); ok {
			return st, nil
		}
	}
	// Otherwise every open starts a new session: other sessions of the seat,
	// idle or not, never refuse it. Only a maintenance hold or MaxLive does.
	if err := h.admit(ctx, seatID, false); err != nil {
		return Status{}, err
	}
	return h.spawn(ctx, session{Seat: seat.Seat}, seat.Dir, command, env)
}

// admit applies the maintenance holds recorded on a seat's sessions (when
// seatID is set) and the MaxLive limit, with h.mu held.
func (h *Host) admit(ctx context.Context, seatID string, holdsOnly bool) error {
	if seatID == "" && (h.cfg.MaxLive < 1 || holdsOnly) {
		return nil
	}
	entries, err := os.ReadDir(h.cfg.Root)
	if err != nil {
		return err
	}
	live := 0
	for _, e := range entries {
		rec, err := h.load(e.Name())
		if errors.Is(err, errNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if seatID != "" && rec.Label == "" && rec.Seat == seatID && rec.MaintenanceHold {
			return errMaintenance
		}
		if h.cfg.MaxLive < 1 || holdsOnly {
			continue
		}
		status, err := h.status(ctx, rec)
		if err != nil {
			return err
		}
		if status.State == StateRunning || status.State == StateUnreachable {
			live++
		}
	}
	if !holdsOnly && h.cfg.MaxLive > 0 && live >= h.cfg.MaxLive {
		return fmt.Errorf("%w: configured limit of %d running terminal processes reached (%d running)", ErrAdmission, h.cfg.MaxLive, live)
	}
	return nil
}

// spawn starts a new shim for rec (whose identity fields are filled in here)
// in workdir, with h.mu held.
func (h *Host) spawn(ctx context.Context, rec session, workdir string, command, env []string) (_ Status, err error) {
	if rec.ID == "" {
		var bytes [sessionIDBytes]byte
		_, _ = rand.Read(bytes[:])
		rec.ID = hex.EncodeToString(bytes[:])
	}
	rec.CreatedAt = time.Now().UTC()
	dir := filepath.Join(h.cfg.Root, rec.ID)
	socket := h.socketPath(rec.ID)
	rec.Socket = socket
	if len(socket) > maxSocketPathBytes {
		return Status{}, errors.New("terminal socket path is too long; set a shorter tether.shim_dir")
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		if errors.Is(err, os.ErrExist) {
			return Status{}, ErrExists
		}
		return Status{}, err
	}
	cleanup := true
	defer func() {
		if err != nil && cleanup {
			_ = os.RemoveAll(dir)
		}
	}()
	if err := h.save(rec); err != nil {
		return Status{}, err
	}
	args := append([]string{}, h.cfg.Shim...)
	args = append(args, "-terminal", "-socket", socket, "-journal", filepath.Join(dir, "journal"), "--")
	args = append(args, command...)
	child := exec.Command(args[0], args[1:]...)
	child.Dir, child.Env = workdir, env
	child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	log, err := os.OpenFile(filepath.Join(dir, "shim.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return Status{}, err
	}
	defer func() { _ = log.Close() }()
	child.Stderr = log
	if err := child.Start(); err != nil {
		return Status{}, err
	}
	done := make(chan error, 1)
	go func() {
		done <- child.Wait()
		close(done)
	}()
	rec.ShimPID = child.Process.Pid
	if err := h.save(rec); err != nil {
		// Without its PID on record the session could not be recovered.
		_ = child.Process.Kill()
		<-done
		return Status{}, err
	}
	starting, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			cleanup = h.cleanFailedStart(child, done, rec)
			if err != nil {
				return Status{}, fmt.Errorf("terminal shim failed to start: %w", err)
			}
			return Status{}, errors.New("terminal process exited before its shim was ready")
		case <-starting.Done():
			cleanup = h.cleanFailedStart(child, done, rec)
			return Status{}, errors.New("terminal shim did not become ready")
		case <-ticker.C:
			status, err := h.status(starting, rec)
			if err == nil && status.State == StateRunning {
				return status, nil
			}
		}
	}
}

func (h *Host) control(ctx context.Context, id string, frame shim.TerminalFrame) (shim.TerminalResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, err := h.load(id)
	if err != nil {
		return shim.TerminalResult{}, err
	}
	if rec.MaintenanceHold && frame.Terminal != "stop" {
		return shim.TerminalResult{}, errMaintenance
	}
	conn, dec, _, err := h.controlConn(ctx, id)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED) {
		return shim.TerminalResult{}, fmt.Errorf("%w: terminal control socket is not reachable; check status", errConflict)
	}
	if err != nil {
		return shim.TerminalResult{}, err
	}
	defer func() { _ = conn.Close() }()
	if err := json.NewEncoder(conn).Encode(frame); err != nil {
		return shim.TerminalResult{}, fmt.Errorf("terminal control outcome unknown: %w", err)
	}
	var result shim.TerminalResult
	if err := dec.Decode(&result); err != nil {
		return result, fmt.Errorf("terminal control outcome unknown: %w", err)
	}
	if result.Terminal != "result" {
		return result, errors.New("terminal control outcome unknown: invalid result")
	}
	return result, nil
}

func (h *Host) save(rec session) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	path := filepath.Join(h.cfg.Root, rec.ID, "session.json")
	tmp := path + ".tmp"
	defer func() { _ = os.Remove(tmp) }()
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (h *Host) setMaintenance(ctx context.Context, id string, hold bool) (Status, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, err := h.load(id)
	if err != nil {
		return Status{}, err
	}
	rec.MaintenanceHold = hold
	if err := h.save(rec); err != nil {
		return Status{}, err
	}
	return h.status(ctx, rec)
}

// cleanFailedStart terminates a shim that came up after the deadline and
// preserves the record if we cannot verify that the terminal is gone.
func (h *Host) cleanFailedStart(child *exec.Cmd, done <-chan error, rec session) bool {
	ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
	defer cancel()
	conn, dec, _, err := h.controlConn(ctx, rec.ID)
	stopping := false
	if err == nil {
		if err := json.NewEncoder(conn).Encode(shim.TerminalFrame{Terminal: "stop"}); err == nil {
			var result shim.TerminalResult
			stopping = dec.Decode(&result) == nil && result.Terminal == "result" && result.Error == ""
		}
		_ = conn.Close()
	}
	if !stopping {
		_ = child.Process.Signal(syscall.SIGTERM)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		_ = child.Process.Kill()
		return false // the shim or a launcher is still running
	}
	check, stop := context.WithTimeout(context.Background(), controlTimeout)
	defer stop()
	status, err := h.status(check, rec)
	return err == nil && status.State == StateExited
}

// runningOf finds a running session opened from seatID (not a seat-less launch), with h.mu held.
func (h *Host) runningOf(ctx context.Context, seatID string) (Status, bool) {
	entries, err := os.ReadDir(h.cfg.Root)
	if err != nil {
		return Status{}, false
	}
	for _, e := range entries {
		rec, err := h.load(e.Name())
		if err != nil || rec.Label != "" || rec.Seat != seatID {
			continue
		}
		if st, err := h.status(ctx, rec); err == nil && st.State == StateRunning {
			return st, true
		}
	}
	return Status{}, false
}

// hostEnv is this process's environment without the variables that describe an outer managed
// session this host may itself run in (they never describe the session being launched).
func hostEnv() []string {
	out := []string{}
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "TETHER_") || strings.HasPrefix(kv, "OPS_TOKEN_FILE=") || strings.HasPrefix(kv, "OPS_TOKEN_STATUS_FILE=") || strings.HasPrefix(kv, "SUBSTRATE_CONFIG=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

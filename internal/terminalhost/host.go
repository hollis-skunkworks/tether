// Package terminalhost hosts PTY sessions described by rendered boot directories.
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
	errNotFound    = errors.New("terminal session or seat not found")
	errConflict    = errors.New("terminal session conflict")
	errMaintenance = errors.New("terminal seat is held for maintenance")
)

type Config struct {
	BootRoot        string
	Root            string
	Adapters        map[string][]string
	Shim            []string
	MaxConcurrent   int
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
}

type Status struct {
	session
	State string `json:"state"`
	PID   int    `json:"pid,omitempty"`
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

func (h *Host) controlConn(ctx context.Context, id string) (net.Conn, *json.Decoder, int, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", filepath.Join(h.cfg.Root, id, "sock"))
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
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED) {
		return Status{session: rec, State: "stopped"}, nil
	}
	if err != nil {
		return Status{}, err
	}
	_ = conn.Close()
	return Status{session: rec, State: "running", PID: pid}, nil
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
	env, err := seat.Environ(os.Environ())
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
	capacity := seat.MaxSessions
	if seat.Shape == seats.Concurrent && h.cfg.MaxConcurrent > 0 {
		capacity = h.cfg.MaxConcurrent
	}
	entries, err := os.ReadDir(h.cfg.Root)
	if err != nil {
		return Status{}, err
	}
	live := 0
	var continuity *Status
	for _, e := range entries {
		rec, err := h.load(e.Name())
		if errors.Is(err, errNotFound) {
			continue
		}
		if err != nil {
			return Status{}, err
		}
		if rec.Seat != seatID {
			continue
		}
		if rec.MaintenanceHold {
			return Status{}, errMaintenance
		}
		status, err := h.status(ctx, rec)
		if err != nil {
			return Status{}, err
		}
		if status.State == "running" {
			if seat.Shape == seats.Continuity {
				continuity = &status
			}
			live++
		}
	}
	if continuity != nil {
		return *continuity, nil
	}
	if live >= capacity {
		return Status{}, fmt.Errorf("%w: seat is at its session limit", errConflict)
	}
	return h.spawn(ctx, seat, command, env)
}

func (h *Host) spawn(ctx context.Context, seat seats.Seat, command, env []string) (_ Status, err error) {
	var bytes [sessionIDBytes]byte
	_, _ = rand.Read(bytes[:])
	rec := session{ID: hex.EncodeToString(bytes[:]), Seat: seat.Seat, CreatedAt: time.Now().UTC()}
	dir := filepath.Join(h.cfg.Root, rec.ID)
	socket := filepath.Join(dir, "sock")
	if len(socket) > maxSocketPathBytes {
		return Status{}, errors.New("terminal socket path is too long; set a shorter tether.shim_dir")
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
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
	child.Dir, child.Env = seat.Dir, env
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
			if err == nil && status.State == "running" {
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
		return shim.TerminalResult{}, fmt.Errorf("%w: terminal is stopped", errConflict)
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
	return err == nil && status.State == "stopped"
}

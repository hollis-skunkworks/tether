// Package host is the seat host: it discovers seats from rendered boot dirs,
// runs one agent process per chat session over ACP, and serves every session
// as an agent/chat conversation (libs/agent/chat, chatstream/v1).
package host

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/seats"
)

// Version is the seat host's version, set at build time.
var Version = "dev"

// Config is the host's configuration.
type Config struct {
	// Lifecycle receives lifecycle events and runs pre-start hooks (internal/lifecycle). Nil: none.
	Lifecycle *lifecycle.Bus
	// Approvals is "allow" (permission requests are allowed and logged, except the hard floor) or
	// "ask"/"" (every request the floor does not refuse goes to the approvals queue). AskSeats keeps
	// the queue for the seats listed; a session's own Ask toggle does too. Floor tunes the hard floor.
	Approvals      string
	AskSeats       []string
	Floor          FloorConfig
	CodexPath      string // optional installed CLI for codex-acp
	SurfaceKeyFile string
	Owner          string
	// BootRoot holds one rendered boot dir per seat.
	BootRoot string
	// Root is the host's data root: data/, telemetry/ and logs/ below it.
	Root string
	// Adapters maps launch.json acp.adapter to the command that runs it.
	Adapters map[string][]string
	Logger   *slog.Logger
	// SurfaceMCP is the Surface app's MCP endpoint (e.g. http://127.0.0.1:8190/mcp). When set,
	// every session gets the Surface tools its seat is granted, through this host's proxy.
	SurfaceMCP string
	// SurfaceName names that MCP server for the agent (its tools appear as mcp__<name>__<tool>).
	SurfaceName string
	// SelfURL is this host's own base URL as the agents reach it (the proxy lives at /session-mcp/{id}).
	SelfURL string
	// Shim, when set, is the command that runs the shim (package shim), for example
	// [seat-host shim]: each agent then runs under a shim and outlives this process, which
	// reattaches to it when it starts again. Empty: agents are children of this process.
	Shim []string
	// ShimLauncher prefixes the shim command, to start it outside this process's service
	// cgroup (for example systemd-run --user --scope --quiet --collect). Empty: run it directly.
	ShimLauncher []string
	// MaxConcurrent, when above zero, is how many live sessions a concurrent seat may have,
	// whatever its launch.json says (the owner's choice for the whole host).
	MaxConcurrent int
	// ShimDir holds the shims' sockets and journals. Default Root/shims. Keep it short: a unix
	// socket path has a length limit.
	ShimDir string
	// LogMaxBytes and LogBackups bound each agent stderr log. Zero uses defaults;
	// negative disables rotation or backups respectively.
	LogMaxBytes int64
	LogBackups  int
	// TelemetryCompressAfter compresses old complete days without deleting history.
	// Zero uses seven days; negative disables compression.
	TelemetryCompressAfter time.Duration
	// StallAfter reports silence; cancellation and restart are opt-in.
	StallAfter        time.Duration
	StallCancelAfter  time.Duration
	StallRestartAfter time.Duration
}

// Host owns the sessions.
type Host struct {
	installMu  sync.RWMutex // serialize workspace edits with session creation and explicit lifecycle operations
	surfaceKey *surfaceKey
	namesMu    sync.Mutex
	names      map[string]string // the owner's names for seats (names.go)

	cfg     Config
	log     *slog.Logger
	floor   *floor
	svc     *chat.Service
	control chat.Control // underlying store, installed once by Control before serving

	shapesMu sync.Mutex
	shapes   map[string]string // seat -> shape, as of the last scan (routing.go reads it without disk access)

	mu         sync.Mutex
	sessions   map[string]*session
	telMu      sync.Mutex
	persistMu  sync.Mutex
	background sync.WaitGroup

	answersStop chan struct{}
	answersOnce sync.Once

	detaching atomic.Bool // shutting down with agents left running under their shims
	closing   atomic.Bool // Shutdown began: no agent starts any more
	closed    atomic.Bool // Shutdown ended: nothing more is written
}

// New loads persisted sessions. Call Attach with the chat Service before use.
func New(cfg Config) (*Host, error) {
	if cfg.Owner == "" {
		cfg.Owner = "operator"
	}
	if cfg.StallAfter == 0 {
		cfg.StallAfter = 2 * time.Minute
	}
	if cfg.TelemetryCompressAfter == 0 {
		cfg.TelemetryCompressAfter = 7 * 24 * time.Hour
	}
	if cfg.StallAfter < 0 || cfg.StallCancelAfter < 0 || cfg.StallRestartAfter < 0 {
		return nil, errors.New("stall thresholds cannot be negative")
	}
	if cfg.StallCancelAfter > 0 && cfg.StallCancelAfter < cfg.StallAfter {
		return nil, errors.New("stall cancel threshold must be at least stall-after")
	}
	if cfg.StallRestartAfter > 0 && cfg.StallCancelAfter == 0 {
		return nil, errors.New("stall restart requires stall cancellation")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	for _, d := range []string{"data", "telemetry", "logs"} {
		if err := os.MkdirAll(filepath.Join(cfg.Root, d), 0o755); err != nil {
			return nil, err
		}
	}
	fl, err := newFloor(cfg.Floor)
	if err != nil {
		return nil, err
	}
	h := &Host{floor: fl, surfaceKey: &surfaceKey{path: surfaceKeyPath(cfg)}, cfg: cfg, log: cfg.Logger, sessions: map[string]*session{}}
	h.loadSeatNames()
	_, _ = h.scan() // seat shapes for session routing, before the router's first tick
	b, err := os.ReadFile(h.storePath())
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	default:
		var recs []Record
		if err := json.Unmarshal(b, &recs); err != nil {
			return nil, fmt.Errorf("%s: %w", h.storePath(), err)
		}
		for _, r := range recs {
			h.sessions[r.ID] = newSession(h, r)
		}
	}
	return h, nil
}

// SetService wires the chat Service (it needs Agents from the host first).
// With a Surface app configured it also starts delivering the answers to held cards. With
// shims, it reattaches to the agents that outlived the last run of this host.
func (h *Host) SetService(svc *chat.Service) {
	h.svc = svc
	if len(h.cfg.Shim) > 0 {
		h.mu.Lock()
		ss := make([]*session, 0, len(h.sessions))
		for _, s := range h.sessions {
			ss = append(ss, s)
		}
		h.mu.Unlock()
		for _, s := range ss {
			s.reattach()
		}
	}
	if h.answersStop == nil {
		// Sessions from before session routing get their assignment from their history, once,
		// before the router's first tick.
		h.migrateAssignments(context.Background())
		h.answersStop = make(chan struct{})
		if h.cfg.SurfaceMCP != "" {
			h.background.Add(1)
			go func() { defer h.background.Done(); h.answerLoop(h.answersStop) }()
		}
		h.background.Add(1)
		go func() { defer h.background.Done(); h.maintenanceLoop(h.answersStop) }()
		h.background.Add(1)
		go func() { defer h.background.Done(); h.compactLoop(h.answersStop) }()
	}
}

func (h *Host) storePath() string { return filepath.Join(h.cfg.Root, "data", "sessions.json") }

func (h *Host) persist() error        { return h.persistMode(false) }
func (h *Host) persistDurable() error { return h.persistMode(true) }

func (h *Host) persistMode(durable bool) error {
	h.persistMu.Lock()
	defer h.persistMu.Unlock()
	if h.closed.Load() {
		return errors.New("host is closed")
	}
	h.mu.Lock()
	recs := make([]Record, 0, len(h.sessions))
	for _, s := range h.sessions {
		recs = append(recs, s.record())
	}
	h.mu.Unlock()
	sort.Slice(recs, func(i, j int) bool { return recs[i].CreatedAt.Before(recs[j].CreatedAt) })
	b, err := json.MarshalIndent(recs, "", "  ")
	if err != nil {
		return err
	}
	tmp := h.storePath() + ".tmp"
	if durable {
		var f *os.File
		if f, err = os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600); err == nil {
			if _, err = f.Write(b); err == nil {
				err = f.Sync()
			}
			err = errors.Join(err, f.Close())
		}
	} else {
		err = os.WriteFile(tmp, b, 0o600)
	}
	if err == nil {
		err = os.Rename(tmp, h.storePath())
	}
	if err == nil && durable {
		var d *os.File
		if d, err = os.Open(filepath.Dir(h.storePath())); err == nil {
			err = errors.Join(d.Sync(), d.Close())
		}
	}
	if err != nil {
		h.log.Error("persist sessions", "err", err)
	}
	return err
}

// Agents is chat.Config.Agents: a session id is the agent name.
func (h *Host) Agents(_ context.Context, name string) (chat.Agent, error) {
	h.mu.Lock()
	s := h.sessions[name]
	h.mu.Unlock()
	if s == nil {
		return chat.Agent{}, fmt.Errorf("%w: agent %s", chat.ErrNotFound, name)
	}
	rec := s.record()
	kind := seats.Concurrent
	if seat, ok := h.seat(rec.Seat); ok {
		kind = seat.Shape
	}
	return chat.Agent{Owner: h.cfg.Owner, Scope: rec.Seat, Kind: kind, Runner: s}, nil
}

// scan reads the seats, with the host's own limits applied.
func (h *Host) scan() ([]seats.Seat, error) {
	all, err := seats.Scan(h.cfg.BootRoot)
	if err != nil {
		return nil, err
	}
	if h.cfg.MaxConcurrent > 0 {
		for i := range all {
			if all[i].Shape != seats.Continuity {
				all[i].MaxSessions = h.cfg.MaxConcurrent
			}
		}
	}
	shapes := make(map[string]string, len(all))
	for _, s := range all {
		if s.Err == "" {
			shapes[s.Seat] = s.Shape
		}
	}
	h.shapesMu.Lock()
	h.shapes = shapes
	h.shapesMu.Unlock()
	return all, nil
}

func (h *Host) seat(id string) (seats.Seat, bool) {
	all, err := h.scan()
	if err != nil {
		return seats.Seat{}, false
	}
	for _, s := range all {
		if s.Seat == id {
			return s, true
		}
	}
	return seats.Seat{}, false
}

func (h *Host) session(id string) *session {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sessions[id]
}

// SeatView is one seat with its sessions.
type SeatView struct {
	Seat        string          `json:"seat"`
	Name        string          `json:"name"`
	DisplayName string          `json:"display_name,omitempty"`
	Summary     string          `json:"summary,omitempty"`
	Shape       string          `json:"shape"`
	MaxSessions int             `json:"max_sessions"`
	Runtime     string          `json:"runtime"`
	Adapter     string          `json:"adapter"`
	Transport   string          `json:"transport,omitempty"`
	Model       string          `json:"model,omitempty"`
	Effort      string          `json:"effort,omitempty"`
	Version     string          `json:"version,omitempty"`
	Lock        json.RawMessage `json:"lock,omitempty"`
	Error       string          `json:"error,omitempty"`
	// MCPServers names the seat's own MCP servers; SurfaceTools its grant of the Surface
	// app's tools (with the defaults every seat has).
	MCPServers   []string `json:"mcp_servers,omitempty"`
	SurfaceTools []string `json:"surface_tools,omitempty"`
	Dir          string   `json:"dir,omitempty"`
	// Archived counts the seat's archived sessions (GET /seats/{seat}/archived lists them).
	Archived int      `json:"archived"`
	Sessions []Status `json:"sessions"`
}

// Seats lists every seat and its live (non-archived) sessions.
func (h *Host) Seats() ([]SeatView, error) {
	all, err := h.scan()
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	ss := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		ss = append(ss, s)
	}
	h.mu.Unlock()
	out := make([]SeatView, 0, len(all))
	for _, st := range all {
		v := SeatView{Seat: st.Seat, Name: st.Name, DisplayName: h.seatName(st.Seat), Summary: st.Summary, Shape: st.Shape, MaxSessions: st.MaxSessions,
			Runtime: st.Runtime, Adapter: st.ACP.Adapter, Model: st.Model, Effort: st.Effort, Version: st.Version,
			Lock: st.LockJSON, Error: st.Err, Dir: st.Dir, Sessions: []Status{}}
		if st.Terminal != nil {
			v.Adapter, v.Transport = st.Terminal.Adapter, "terminal"
		}
		if mcp, err := st.MCPServers(); err == nil {
			for _, m := range mcp {
				v.MCPServers = append(v.MCPServers, m.Name)
			}
		}
		if h.cfg.SurfaceMCP != "" {
			v.SurfaceTools = allowedTools(st)
		}
		for _, s := range ss {
			r := s.record()
			switch {
			case r.Seat != st.Seat:
			case r.Archived:
				v.Archived++
			default:
				v.Sessions = append(v.Sessions, s.status())
			}
		}
		sort.Slice(v.Sessions, func(i, j int) bool { return v.Sessions[i].CreatedAt.Before(v.Sessions[j].CreatedAt) })
		out = append(out, v)
	}
	return out, nil
}

// ErrLimit is returned when a seat is at its session limit.
var ErrLimit = errors.New("seat is at its session limit")

// OpenSession returns the continuity seat's session or creates a new one.
func (h *Host) OpenSession(ctx context.Context, seatID string) (Status, error) {
	return h.OpenSessionWith(ctx, seatID, LaunchOpts{})
}

// LaunchOpts is what an open call knows about the launch behind it.
type LaunchOpts struct {
	// LaunchID names the launch (Ops's launch id). Empty for an owner-opened session.
	LaunchID string
	// Context is small string facts about the launch (workstream_id, correlation_id). They are
	// stored on the session record and given to the agent as TETHER_<NAME> environment variables.
	Context map[string]string
}

// OpenSessionWith is OpenSession for a launch: the launch id and context are recorded on the
// session and announced as a lifecycle Opened event.
func (h *Host) OpenSessionWith(ctx context.Context, seatID string, lo LaunchOpts) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	seat, ok := h.seat(seatID)
	if !ok {
		return Status{}, fmt.Errorf("%w: seat %s", chat.ErrNotFound, seatID)
	}
	if seat.Err != "" {
		return Status{}, fmt.Errorf("seat %s: %s", seatID, seat.Err)
	}
	if seat.Terminal != nil {
		return Status{}, fmt.Errorf("%w: seat %s uses the terminal API", ErrConflict, seatID)
	}
	h.mu.Lock()
	live := 0
	var existing *session
	for _, s := range h.sessions {
		if r := s.record(); r.Seat == seatID && !r.Archived {
			live++
			if existing == nil || r.CreatedAt.Before(existing.record().CreatedAt) {
				existing = s
			}
		}
	}
	if seat.Shape == seats.Continuity && existing != nil {
		h.mu.Unlock()
		go func() { _ = existing.ensureRunning() }()
		return existing.status(), nil
	}
	if live >= seat.MaxSessions {
		h.mu.Unlock()
		return Status{}, ErrLimit
	}
	now := time.Now().UTC()
	s := newSession(h, Record{ID: newID(seatID), Seat: seatID, CreatedAt: now, StrictResume: seat.RequireResume,
		LaunchID: lo.LaunchID, LaunchContext: cloneContext(lo.Context),
		Unassigned: &Assignment{At: now, By: UnassignedByCreated}})
	h.sessions[s.rec.ID] = s
	h.mu.Unlock()

	v, err := h.svc.EnsureConversation(ctx, s.rec.ID)
	if err != nil {
		h.mu.Lock()
		delete(h.sessions, s.rec.ID)
		h.mu.Unlock()
		return Status{}, err
	}
	s.update(func(r *Record) { r.ConversationID = v.ConversationID })
	h.cfg.Lifecycle.Emit(s.event(lifecycle.Opened, "", nil))
	go func() { _ = s.ensureRunning() }()
	return s.status(), nil
}

func cloneContext(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// Start starts a session's agent and waits for it.
func (h *Host) Start(id string) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}

	done, maintenanceErr := s.beginLifecycle(true)
	if maintenanceErr != nil {
		return s.status(), maintenanceErr
	}
	defer done()
	s.pauseQueue(false)
	err := s.ensureRunningMode(true)
	return s.status(), err
}

// Stop stops a session's agent; the session stays resumable.
func (h *Host) Stop(id string) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}

	done, maintenanceErr := s.beginLifecycle(true)
	if maintenanceErr != nil {
		return s.status(), maintenanceErr
	}
	defer done()
	s.pauseQueue(true)
	s.stop()
	return s.status(), nil
}

// Restart stops then resumes a session's agent.
func (h *Host) Restart(id string) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}

	done, maintenanceErr := s.beginLifecycle(true)
	if maintenanceErr != nil {
		return s.status(), maintenanceErr
	}
	defer done()
	s.pauseQueue(true)
	s.stop()
	s.pauseQueue(false)
	err := s.ensureRunningMode(true)
	return s.status(), err
}

// Reset ends the session's conversation and ACP session and starts fresh,
// continuing from the seat's continuity files.
func (h *Host) Reset(ctx context.Context, id, attachment string) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}

	done, maintenanceErr := s.beginLifecycle(false)
	if maintenanceErr != nil {
		return s.status(), maintenanceErr
	}
	defer done()
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	v, err := h.svc.Reset(ctx, id, attachment)
	if err != nil {
		return s.status(), err
	}
	s.stop()
	s.update(func(r *Record) {
		r.NativeRef, r.Continue, r.ConversationID, r.Title = "", true, v.ConversationID, ""
		r.Queue = nil
		r.QueuePaused = false
		// A fresh conversation has not been given its work: no peer turns until it is.
		r.Assigned, r.Unassigned = nil, &Assignment{At: time.Now().UTC(), By: UnassignedByReset}
	})
	go func() { _ = s.ensureRunning() }()
	return s.status(), nil
}

// Archive stops a session and hides it.
func (h *Host) Archive(id string) error { return h.ArchiveBy(id, "owner") }

// ArchiveBy closes a session on behalf of actor (a principal id, "owner" or "system"); the Closed
// lifecycle event names it.
func (h *Host) ArchiveBy(id, actor string) error {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	s := h.session(id)
	if s == nil {
		return chat.ErrNotFound
	}

	done, maintenanceErr := s.beginLifecycle(false)
	if maintenanceErr != nil {
		return maintenanceErr
	}
	defer done()
	s.pauseQueue(true)
	s.stop()
	s.update(func(r *Record) { r.Archived = true })
	h.cfg.Lifecycle.Emit(s.event(lifecycle.Closed, lifecycle.ReasonClosed, func(e *lifecycle.Event) { e.Actor = actor }))
	return nil
}

// Rename sets a session's title (empty: the next turn titles it again).
func (h *Host) Rename(id, title string) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	title = strings.TrimSpace(title)
	if r := []rune(title); len(r) > 120 {
		title = string(r[:120])
	}
	s.update(func(r *Record) { r.Title = title })
	return s.status(), nil
}

// ArchivedSessions lists a seat's archived sessions, newest first.
func (h *Host) ArchivedSessions(seatID string) []Status {
	h.mu.Lock()
	ss := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		ss = append(ss, s)
	}
	h.mu.Unlock()
	out := []Status{}
	for _, s := range ss {
		if r := s.record(); r.Seat == seatID && r.Archived {
			out = append(out, s.status())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out
}

// ErrConflict is returned when a session cannot be restored or deleted in its state.
var ErrConflict = errors.New("conflict")

// Restore brings an archived session back. A continuity seat has one live session, and a
// concurrent seat at most its limit.
func (h *Host) Restore(id string) (Status, error) {
	h.installMu.RLock()
	defer h.installMu.RUnlock()
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	rec := s.record()
	if !rec.Archived {
		return s.status(), nil
	}
	seat, ok := h.seat(rec.Seat)
	if !ok {
		return Status{}, fmt.Errorf("%w: seat %s", chat.ErrNotFound, rec.Seat)
	}
	live := 0
	h.mu.Lock()
	for _, o := range h.sessions {
		if r := o.record(); r.Seat == rec.Seat && !r.Archived {
			live++
		}
	}
	h.mu.Unlock()
	if seat.Shape == seats.Continuity && live > 0 {
		return Status{}, fmt.Errorf("%w: a continuity seat has one session; archive the live one first", ErrConflict)
	}
	if live >= seat.MaxSessions {
		return Status{}, ErrLimit
	}
	s.update(func(r *Record) { r.Archived = false })
	return s.status(), nil
}

// Purge deletes an archived session's record for good. Its conversation log stays in the
// chat store (compaction keeps it small).
func (h *Host) Purge(id string) error {
	s := h.session(id)
	if s == nil {
		return chat.ErrNotFound
	}

	done, maintenanceErr := s.beginLifecycle(false)
	if maintenanceErr != nil {
		return maintenanceErr
	}
	defer done()
	if !s.record().Archived {
		return fmt.Errorf("%w: archive the session before deleting it", ErrConflict)
	}
	s.stop()
	h.mu.Lock()
	delete(h.sessions, id)
	h.mu.Unlock()
	_ = h.persist()
	return nil
}

// Status reports one session.
func (h *Host) Status(id string) (Status, error) {
	s := h.session(id)
	if s == nil {
		return Status{}, chat.ErrNotFound
	}
	return s.status(), nil
}

// LogTail returns the last n lines of a session's agent log.
func (h *Host) LogTail(id string, n int) ([]string, error) {
	s := h.session(id)
	if s == nil {
		return nil, chat.ErrNotFound
	}
	r := s.record()
	b, err := os.ReadFile(filepath.Join(h.cfg.Root, "logs", r.Seat, r.ID+".log"))
	if errors.Is(err, os.ErrNotExist) {
		return []string{}, nil
	}
	if err != nil {
		return nil, err
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines, nil
}

// Shutdown stops every agent.
// BeginShutdown says the host is about to stop and leave agents running under their shims:
// a run the chat Service cancels on its way out ends here only, not in the agent, whose reply
// is picked up after the restart. Call it before closing the Service.
func (h *Host) BeginShutdown() {
	h.closing.Store(true)
	if len(h.cfg.Shim) > 0 {
		h.detaching.Store(true)
	}
}

func (h *Host) Shutdown() {
	h.closing.Store(true)
	// Closed under persistMu: a persist that began before Shutdown ends has finished writing when
	// it returns, and none starts after (an agent's exit handler can still be on its way).
	defer func() {
		h.persistMu.Lock()
		h.closed.Store(true)
		h.persistMu.Unlock()
	}()
	if h.answersStop != nil {
		h.answersOnce.Do(func() { close(h.answersStop) })
	}
	h.mu.Lock()
	ss := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		ss = append(ss, s)
	}
	h.mu.Unlock()
	var wg sync.WaitGroup
	for _, s := range ss {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if h.detaching.Load() && s.detach() {
				return
			}
			s.stop()
		}()
	}
	wg.Wait()
	h.background.Wait()

}

func newID(seat string) string {
	var b [3]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s.%s%x", seat, strconv.FormatInt(time.Now().UnixMilli(), 36), b)
}

// MaintenanceHeld reports whether an ACP session for seat is held. Terminal
// launch uses this when a rendered seat changes transports during maintenance.
func (h *Host) MaintenanceHeld(seat string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, s := range h.sessions {
		if rec := s.record(); rec.Seat == seat && !rec.Archived && rec.MaintenanceHold {
			return true
		}
	}
	return false
}

// Lifecycle is the host's lifecycle bus (nil when none is configured).
func (h *Host) Lifecycle() *lifecycle.Bus { return h.cfg.Lifecycle }

// transcriptRef is a restricted pointer to a session's transcript material: where its agent log
// is and its native conversation id. It never carries content.
func (h *Host) transcriptRef(r Record) string {
	name, _ := os.Hostname()
	ref := "tether://" + name + "/logs/" + r.Seat + "/" + r.ID + ".log"
	if r.NativeRef != "" {
		ref += "#native=" + r.NativeRef
	}
	return ref
}

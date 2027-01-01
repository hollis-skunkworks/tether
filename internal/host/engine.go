package host

// The session engine (design: "Tether v2 as a session engine", 2026-12-18). Tether runs sessions
// on this machine; the consumer decides what a session means. This file holds what a session is
// beyond a seat: an optional runtime spec (a seat-less launch), a private workspace, recovery
// evidence, a predecessor reference for successor launches, and checkpoints. None of it names an
// actor, account or workstream: those stay caller references (LaunchContext).

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/seats"
	"github.com/hollis-skunkworks/tether/internal/workspace"
)

// RuntimeSpec is what a seat-less launch runs: an adapter configured on this host and its options.
// It is runtime configuration, not identity.
type RuntimeSpec struct {
	// Label names the session's kind for display and its id prefix ([a-z0-9][a-z0-9-]{0,62});
	// default: the adapter name.
	Label          string `json:"label,omitempty"`
	Adapter        string `json:"adapter"`
	Transport      string `json:"transport,omitempty"` // "acp" (default) or "terminal"
	Model          string `json:"model,omitempty"`
	Effort         string `json:"effort,omitempty"`
	PermissionMode string `json:"permission_mode,omitempty"`
	RequireMode    bool   `json:"require_mode,omitempty"`
	// Env is non-secret environment for the agent. EnvFiles maps a name to a host-local file whose
	// trimmed contents become its value (how a credential reaches an agent without the request
	// carrying it).
	Env      map[string]string `json:"env,omitempty"`
	EnvFiles map[string]string `json:"env_files,omitempty"`
	// MCPConfig is a .mcp.json path inside the workspace's work dir (relative, no ".."), or SessionMCPConfig
	// ("session"): the host's trusted session_mcp set, strict (the agent gets only that set).
	MCPConfig string `json:"mcp_config,omitempty"`
	StrictMCP bool   `json:"strict_mcp,omitempty"`
}

var labelRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// seatOf synthesizes the seat a spec session runs as. Dir is the private work dir.
func (sp RuntimeSpec) seatOf(label, dir string) seats.Seat {
	var st seats.Seat
	st.Schema, st.Seat, st.Name, st.Shape, st.MaxSessions = "seat-launch/0", label, label, seats.Concurrent, 0
	st.Runtime, st.Model, st.Effort, st.PermissionMode, st.RequireMode = sp.Adapter, sp.Model, sp.Effort, sp.PermissionMode, sp.RequireMode
	st.ACP.Adapter, st.ACP.Protocol = sp.Adapter, 1
	st.Env, st.EnvFiles, st.MCPConfig, st.StrictMCP = sp.Env, sp.EnvFiles, sp.MCPConfig, sp.StrictMCP
	if sp.MCPConfig == SessionMCPConfig {
		st.MCPConfig, st.StrictMCP = "", true // the host supplies the set at start (session.mcpServers)
	}
	st.Dir = dir
	return st
}

// SessionMCPConfig in runtime.mcp_config selects the host's session_mcp set.
const SessionMCPConfig = "session"

// sessionMCPVars are the variables a session_mcp set may name as ${VAR}: the session's own token
// files and launch identity, never the host's.
func sessionMCPVar(name string) bool {
	switch name {
	case "MCP_GATEWAY_TOKEN_FILE", "OPS_TOKEN_FILE", "OPS_URL", "HOME", "TMPDIR",
		"MESSAGING_TOKEN_FILE", "MESSAGING_URL", "MESSAGING_SESSION":
		return true
	}
	return strings.HasPrefix(name, "TETHER_")
}

// sessionMCPServers loads the host's session_mcp set for a session and expands ${VAR} (allowed names
// only, from the session's environment; ${NAME:-default} and the launch stamps may be absent, anything else strict) in commands, arguments, env values, URLs and headers. An
// unknown or unset name is an error, so a server never starts with a half-built credential path.
func (h *Host) sessionMCPServers(env []string) ([]seats.MCPServer, error) {
	path := h.cfg.SessionMCP
	if path == "" {
		return nil, fmt.Errorf("%w: runtime.mcp_config %q needs the host setting session_mcp", ErrInvalid, SessionMCPConfig)
	}
	var set seats.Seat
	set.Dir, set.MCPConfig = filepath.Dir(path), filepath.Base(path)
	srvs, err := set.MCPServers()
	if err != nil {
		return nil, fmt.Errorf("session_mcp: %w", err)
	}
	vals := map[string]string{}
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok && sessionMCPVar(k) {
			vals[k] = v
		}
	}
	var bad error
	expand := func(s string) string {
		return os.Expand(s, func(name string) string {
			name, def, hasDef := strings.Cut(name, ":-") // ${NAME:-default}: the default stands in for an absent name
			v, ok := vals[name]
			if !ok || v == "" {
				if hasDef {
					return def
				}
				if isStampVar(name) { // a launch stamp (task, role, ...) may be absent: an empty header, never a failed start
					return ""
				}
				if bad == nil {
					bad = fmt.Errorf("session_mcp names ${%s}, which this session does not have", name)
				}
				return ""
			}
			return v
		})
	}
	for i := range srvs {
		m := &srvs[i]
		m.Command, m.URL = expand(m.Command), expand(m.URL)
		for j := range m.Args {
			m.Args[j] = expand(m.Args[j])
		}
		for j := range m.Env {
			m.Env[j].Value = expand(m.Env[j].Value)
		}
		for j := range m.Headers {
			m.Headers[j].Value = expand(m.Headers[j].Value)
		}
	}
	return srvs, bad
}

// Recovery is the evidence kept when the host could not reattach to an agent after its own
// restart. A failed connection alone leaves execution unknown; only a confirmed process loss is
// "lost". Until the caller acts, nothing is restarted and no evidence is cleared.
type Recovery struct {
	State string `json:"state"` // "unreachable" (process alive or unverifiable) | "lost" (process confirmed gone) | "taken_over"
	// The shim reference and turn in flight as they were when the host lost contact.
	Shim         *ShimRef  `json:"shim,omitempty"`
	ActivePrompt int64     `json:"active_prompt,omitempty"`
	ActiveRun    string    `json:"active_run,omitempty"`
	PID          int       `json:"pid,omitempty"`
	ProcessAlive bool      `json:"process_alive"`
	Error        string    `json:"error,omitempty"`
	CheckedAt    time.Time `json:"checked_at"`
	ResolvedAt   time.Time `json:"resolved_at,omitzero"`
	Resolution   string    `json:"resolution,omitempty"` // "reattached", "restore", "takeover", "dismissed"
}

// Predecessor references the execution a successor launch continues. It is a reference for the
// consumer and the agent; the host never feeds NativeRef to a different runtime.
type Predecessor struct {
	Session    string `json:"session,omitempty"`
	Host       string `json:"host,omitempty"`
	Harness    string `json:"harness,omitempty"` // claude, codex, ...
	NativeRef  string `json:"native_ref,omitempty"`
	Transcript string `json:"transcript,omitempty"` // a transcript locator, when the consumer has one
	Checkpoint string `json:"checkpoint,omitempty"`
	Position   string `json:"position,omitempty"` // last known journal position or turn
}

var predecessorFieldRE = regexp.MustCompile(`^[^\x00-\x1f]{0,512}$`)

func (p Predecessor) valid() bool {
	for _, v := range []string{p.Session, p.Host, p.Harness, p.NativeRef, p.Transcript, p.Checkpoint, p.Position} {
		if !predecessorFieldRE.MatchString(v) {
			return false
		}
	}
	return true
}

// CheckpointRef is one persisted checkpoint of a session. Captured lists what the runtime actually
// captured, so a consumer never assumes more (for example a native reference an adapter lacks).
type CheckpointRef struct {
	ID              string    `json:"id"`
	At              time.Time `json:"at"`
	Incarnation     time.Time `json:"incarnation,omitzero"`
	ConfigRevision  string    `json:"config_revision,omitempty"`
	JournalSeq      uint64    `json:"journal_seq"`
	JournalEpoch    string    `json:"journal_epoch,omitempty"`
	NativeRef       string    `json:"native_ref,omitempty"`
	Harness         string    `json:"harness,omitempty"`
	Transcript      string    `json:"transcript,omitempty"`
	PendingInput    []string  `json:"pending_input,omitempty"` // queued turn ids
	OpenTurns       []string  `json:"open_turns,omitempty"`
	Handoff         string    `json:"handoff,omitempty"`
	Held            bool      `json:"held"`
	WorkspaceIntact *bool     `json:"workspace_intact,omitempty"`
	Captured        []string  `json:"captured"`
	Missing         []string  `json:"missing,omitempty"`
}

const maxCheckpoints = 32

// seatFor is the seat a session runs as: its spec when it was launched without a seat, else the
// rendered seat. The boolean is false when neither is available.
func (h *Host) seatFor(rec Record) (seats.Seat, bool) {
	if rec.Spec != nil {
		dir := ""
		if rec.Workspace != nil {
			dir = rec.Workspace.Work
		}
		return rec.Spec.seatOf(rec.Seat, dir), true
	}
	seat, ok := h.seat(rec.Seat)
	if !ok || len(seat.Runtimes) == 0 {
		return seat, ok
	}
	c := seats.Choice{}
	if rec.Choice != nil {
		c = *rec.Choice
	} else { // opened before the seat offered a choice
		c, _ = seat.Resolve(c)
	}
	return seat.With(c), true
}

// workDir is the effective working directory of a session: its private work dir, else the seat's
// boot dir (legacy shared mode). The shim, the process and the adapter all use it.
func workDir(rec Record, seat seats.Seat) string {
	if rec.Workspace != nil && rec.Workspace.Work != "" {
		return rec.Workspace.Work
	}
	return seat.Dir
}

// isolatedEnv applies a session's private workspace to env: HOME, TMPDIR, XDG dirs and the
// adapter's native runtime state dir override whatever the seat or the host set.
func (h *Host) isolatedEnv(rec Record, adapter string, env []string) []string {
	if rec.Workspace == nil {
		return env
	}
	env = rec.Workspace.Env(env)
	if adapter == "agy" && h.cfg.AgyLoginDir != "" {
		// Without this Agy can fall back to the legacy login after a keyring error.
		env = withEnv(env, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE", "1")
	}
	rt := workspace.RuntimeEnv(adapter, rec.Workspace.Layout)
	keys := make([]string, 0, len(rt))
	for k := range rt {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		env = withEnv(env, k, rt[k])
	}
	return env
}

// withEnv sets name=value, replacing any existing entry.
func withEnv(env []string, name, value string) []string {
	out := env[:0:0]
	for _, kv := range env {
		if !strings.HasPrefix(kv, name+"=") {
			out = append(out, kv)
		}
	}
	return append(out, name+"="+value)
}

// inheritedPrefixes are environment names the host's own process may carry when it was itself
// started inside a managed session (a Tether host run by an agent). They describe that outer
// session, never the one being launched, so they are removed from the base environment.
// SUBSTRATE_CONFIG is the host's own configuration: an agent that inherited it would open the
// host's databases with any Substrate program it runs.
// SSH_AUTH_SOCK and SSH_AGENT_PID name the host user's SSH agent: an agent that inherited them could
// authenticate as that user to GitHub and other SSH hosts with every key the agent holds
// (CW-20261219-0019). Launched sessions never need it: mirrors are refreshed by their own unit, and
// integrators push. A session that should have SSH access gets it explicitly, not by inheritance.
var inheritedPrefixes = []string{"TETHER_", "OPS_TOKEN_FILE=", "OPS_TOKEN_STATUS_FILE=", "SUBSTRATE_CONFIG=",
	"SSH_AUTH_SOCK=", "SSH_AGENT_PID="}

func baseEnv(env []string) []string {
	out := make([]string, 0, len(env))
next:
	for _, kv := range env {
		for _, p := range inheritedPrefixes {
			if strings.HasPrefix(kv, p) {
				continue next
			}
		}
		out = append(out, kv)
	}
	return out
}

// configRevision identifies the effective runtime configuration of a session: the spec, or the
// seat's launch.json and lock as rendered, plus the adapter command.
func (h *Host) configRevision(rec Record, seat seats.Seat) string {
	sum := sha256.New()
	if rec.Spec != nil {
		b, _ := json.Marshal(rec.Spec)
		sum.Write(b)
	} else {
		b, _ := os.ReadFile(seat.Dir + "/launch.json")
		sum.Write(b)
		sum.Write(seat.LockJSON)
		if rec.Choice != nil {
			c, _ := json.Marshal(rec.Choice)
			sum.Write(c)
		}
	}
	b, _ := json.Marshal(h.cfg.Adapters[seat.ACP.Adapter])
	sum.Write(b)
	return "sha256:" + hex.EncodeToString(sum.Sum(nil))[:32]
}

// Admission is an operator-configured infrastructure limit. It is never implied: with zero values
// nothing is refused. Idle sessions alone never refuse a launch; MaxLiveProcesses counts agent
// processes that are actually running and MinFreeMemoryMB reads the machine.
type Admission struct {
	MaxLiveProcesses int `json:"max_live_processes,omitempty"`
	MinFreeMemoryMB  int `json:"min_free_memory_mb,omitempty"`
}

// ErrAdmission is a configured infrastructure refusal (429 admission_refused).
type ErrAdmission struct{ Reason string }

func (e *ErrAdmission) Error() string { return "admission refused by configured limit: " + e.Reason }

// admit checks the configured infrastructure limits before a new agent process starts. self, when
// set, is the session being started (not counted against itself).
func (h *Host) admit(self ...*session) error {
	a := h.cfg.Admission
	if a.MaxLiveProcesses > 0 {
		live := 0
		h.mu.Lock()
		for _, s := range h.sessions {
			if len(self) > 0 && s == self[0] {
				continue
			}
			s.mu.Lock()
			if s.conn != nil || s.starting {
				live++
			}
			s.mu.Unlock()
		}
		h.mu.Unlock()
		if live >= a.MaxLiveProcesses {
			return &ErrAdmission{Reason: fmt.Sprintf("max_live_processes %d reached (%d running)", a.MaxLiveProcesses, live)}
		}
	}
	if a.MinFreeMemoryMB > 0 {
		if free, ok := availableMemoryMB(); ok && free < a.MinFreeMemoryMB {
			return &ErrAdmission{Reason: fmt.Sprintf("min_free_memory_mb %d not met (%d available)", a.MinFreeMemoryMB, free)}
		}
	}
	return nil
}

// availableMemoryMB reads MemAvailable from /proc/meminfo (Linux); false elsewhere.
func availableMemoryMB() (int, bool) {
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, "MemAvailable:"); ok {
			var kb int
			if _, err := fmt.Sscanf(strings.TrimSpace(rest), "%d", &kb); err == nil {
				return kb / 1024, true
			}
		}
	}
	return 0, false
}

// processAlive reports whether pid exists and, when match is not empty, whether its command line
// contains match (so a recycled pid is never mistaken for the shim). The second result is false
// when the check could not be made (no /proc): the caller treats that as unknown, not dead.
func processAlive(pid int, match string) (alive, checked bool) {
	if pid <= 0 {
		return false, true
	}
	if err := syscall.Kill(pid, 0); err != nil && err != syscall.EPERM {
		return false, true
	}
	if match == "" {
		return true, true
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		if os.IsNotExist(err) {
			if _, serr := os.Stat("/proc/self/cmdline"); serr == nil {
				return false, true // /proc works and the pid is gone
			}
		}
		return true, false
	}
	return strings.Contains(strings.ReplaceAll(string(b), "\x00", " "), match), true
}

// Capabilities per transport: what a consumer may ask of a session here. An operation not listed
// "supported" is refused with an explicit unsupported code rather than approximated.
func Capabilities(transport string, steering bool) map[string]string {
	steer := "supported"
	if !steering {
		steer = "unsupported: the agent did not advertise ACP steering; send queues behind the active turn"
	}
	return map[string]string{
		"inspect": "supported", "attach": "supported: /chat/v1 with a session key", "replay": "supported: lifecycle events by cursor; chat events by conversation cursor",
		"wake": "supported", "nudge": "supported", "send": "supported", "queue": "supported", "steer": steer,
		"interrupt": "supported: cancels only the targeted run", "hold": "supported", "checkpoint": "supported",
		"stop": "supported", "resume": "supported", "restart": "supported", "reboot": "supported",
		"recover": "supported", "takeover": "supported", "shutdown": "supported", "terminate": "supported", "archive": "supported",
		"turn_reconcile": "supported", "handoff": "supported", "close": "supported: when idle (deferred until the running turn ends)",
		"resize": "unsupported: ACP sessions have no terminal", "input_raw": "unsupported: ACP sessions take turns, not bytes",
	}
}

// steerOffered is the session's steer capability (see session.steerOffered); fallback when it is
// not loaded.
func (h *Host) steerOffered(id string, fallback bool) bool {
	if s := h.session(id); s != nil {
		return s.steerOffered()
	}
	return fallback
}

// ErrContextConflict: launch context that would change a value already set, or any change after the
// session has started (its agent already has the context in its environment).
var ErrContextConflict = errors.New("launch context conflict")

// SetLaunchContext adds launch context entries to a session that has never started. A key already
// set may be repeated with the same value (a retried start); a different value, or a new key once the
// session has started, is ErrContextConflict. The context reaches the agent as TETHER_<KEY> at start.
func (h *Host) SetLaunchContext(id string, ctx map[string]string) error {
	s := h.session(id)
	if s == nil {
		return chat.ErrNotFound
	}
	for k, v := range ctx {
		if !ctxKeyRE.MatchString(k) || v == "" || len(v) > 200 || strings.ContainsAny(v, "\r\n\x00") {
			return fmt.Errorf("%w: context keys are [a-z][a-z0-9_]*, values one non-empty line of at most 200 characters", ErrInvalid)
		}
	}
	var err error
	changed := false
	s.update(func(r *Record) {
		started := !r.Incarnation.IsZero()
		next := cloneContext(r.LaunchContext)
		if next == nil {
			next = map[string]string{}
		}
		for k, v := range ctx {
			cur, ok := next[k]
			switch {
			case ok && cur == v:
			case ok:
				err = fmt.Errorf("%w: %s is already %q", ErrContextConflict, k, cur)
				return
			case started:
				err = fmt.Errorf("%w: the session has started; its context is fixed", ErrContextConflict)
				return
			default:
				next[k], changed = v, true
			}
		}
		if len(next) > MaxContextEntries {
			err = fmt.Errorf("%w: at most %d context entries", ErrInvalid, MaxContextEntries)
			return
		}
		r.LaunchContext = next
	})
	if err != nil || !changed {
		return err
	}
	return h.persistDurable()
}

// CloseRequest records a deferred close: when it was asked and by whom (the launcher principal).
type CloseRequest struct {
	At time.Time `json:"at"`
	By string    `json:"by"`
}

// ErrClosing: the session is closing (a deferred close is pending); it takes no new input.
var ErrClosing = errors.New("the session is closing and takes no new input")

// ErrQueuedInput: a deferred close was refused because input is queued; nothing changed.
var ErrQueuedInput = errors.New("input is queued for the session; close refused so nothing waiting is lost")

// CloseWhenIdle closes a session once it is idle (CW-20261218-0049): archived now when no run is
// active, otherwise marked closing and archived by the maintenance loop as soon as the running turn
// ends. Queued input refuses the close (nothing waiting is dropped); while closing, new input is
// refused. Archiving keeps the workspace and evidence and emits Closed as a DELETE does. It returns
// "closed" or "closing"; a repeat is idempotent.
func (h *Host) CloseWhenIdle(id, by string, expected *time.Time) (string, error) {
	s := h.session(id)
	if s == nil {
		return "", chat.ErrNotFound
	}
	if err := h.checkIncarnation(s, expected); err != nil {
		return "", err
	}
	s.queueMu.Lock()
	rec := s.record()
	if rec.Archived {
		s.queueMu.Unlock()
		return "closed", nil
	}
	if rec.CloseRequested == nil {
		if len(rec.Queue) > 0 {
			s.queueMu.Unlock()
			return "", ErrQueuedInput
		}
		s.update(func(r *Record) { r.CloseRequested = &CloseRequest{At: time.Now().UTC(), By: by} })
	}
	s.queueMu.Unlock()
	if err := h.persistDurable(); err != nil {
		return "", err
	}
	if s.closeIfRequested() {
		return "closed", nil
	}
	return "closing", nil
}

// closeIfRequested archives a session with a pending deferred close once it is idle: no run in
// flight, nothing queued. It reports whether the session is archived.
func (s *session) closeIfRequested() bool {
	rec := s.record()
	if rec.Archived {
		return true
	}
	if rec.CloseRequested == nil || len(rec.Queue) > 0 {
		return false
	}
	s.mu.Lock()
	busy := s.cur != nil
	s.mu.Unlock()
	if busy {
		return false
	}
	if err := s.h.ArchiveBy(rec.ID, rec.CloseRequested.By); err != nil {
		s.h.log.Warn("deferred close not done yet", "session", rec.ID, "err", err)
		return false
	}
	s.h.log.Info("session closed when idle", "session", rec.ID, "requested_at", rec.CloseRequested.At)
	return true
}

// ErrPrepared: the session was prepared without starting; it starts only on an explicit start.
var ErrPrepared = errors.New("the session is prepared and not started; start it first")

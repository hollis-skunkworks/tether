package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/acp"
	"github.com/hollis-skunkworks/tether/internal/ledger"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/rolling"
	"github.com/hollis-skunkworks/tether/internal/seats"
	"github.com/hollis-skunkworks/tether/internal/workspace"
)

// Session states (design §5.4).
const (
	StateStopped  = "stopped"
	StateStarting = "starting"
	StateIdle     = "idle"
	StateRunning  = "running"
	StateStalled  = "stalled"
	StateWaiting  = "waiting"
	StateCrashed  = "crashed"
)

// Record is what is persisted about a session.
type Record struct {
	// LaunchID and LaunchContext come from the open call of a launched session.
	LaunchID      string            `json:"launch_id,omitempty"`
	LaunchContext map[string]string `json:"launch_context,omitempty"`
	// Principal is the authenticated launch-API principal that opened the session, recorded by the host
	// from the guard (never from the request body or LaunchContext). It is what optional lifecycle
	// hooks are bound to. Empty for owner-opened sessions.
	Principal string `json:"principal,omitempty"`
	// OpenedBy is the guard-verified tether.session principal whose owner or chat call opened the
	// session (owner POST /seats/{seat}/sessions, or a seat send that opened one). It is taken from the
	// request's authenticated principal, never from a body, and is empty for launches, background opens
	// (mailbox, monitor) and records written before the field existed. It only names the owner that
	// tether.launch_grants refer to for a session with no launch record; it is not the launch
	// Principal and no lifecycle hook or binding reads it.
	OpenedBy string `json:"opened_by,omitempty"`
	// LaunchFacts are identifiers pre-start hooks recorded (for example token_jti).
	LaunchFacts map[string]string `json:"launch_facts,omitempty"`
	// Incarnation is when the current (or last) agent run started; it survives a host restart
	// that leaves the agent running, so a reattach is not a new incarnation.
	Incarnation time.Time `json:"incarnation,omitzero"`
	// MaintenanceHold blocks turns while the operator checkpoints or changes runtime.
	MaintenanceHold        bool      `json:"maintenance_hold"`
	MaintenanceQueuePaused bool      `json:"maintenance_queue_paused,omitempty"`
	StrictResume           bool      `json:"strict_resume,omitempty"`
	PendingHandoff         string    `json:"pending_handoff,omitempty"`
	ID                     string    `json:"id"`
	Seat                   string    `json:"seat"`
	Title                  string    `json:"title,omitempty"`
	CreatedAt              time.Time `json:"created_at"`
	NativeRef              string    `json:"native_ref,omitempty"` // the ACP sessionId
	PreviousNative         string    `json:"previous_native,omitempty"`
	ConversationID         string    `json:"conversation_id,omitempty"`
	Archived               bool      `json:"archived,omitempty"`
	// Continue: the next fresh ACP session starts from the seat's continuity
	// files (after a reset or a failed resume).
	Continue bool `json:"continue,omitempty"`
	// SurfaceDigest identifies the Surface tool grant (and guidance) the ACP session was last
	// given; a change sends the guidance once in the next prompt of a resumed session.
	SurfaceDigest string `json:"surface_digest,omitempty"`
	// Shim is the agent's shim while it runs under one: what to reattach to after a restart.
	Shim *ShimRef `json:"shim,omitempty"`
	// MCPToken and MCPTools are the agent's grant at the Surface MCP proxy; kept so an agent
	// that outlived a restart is still let in.
	// SendKeys are the recent client_request_ids accepted by send (retry safety).
	SendKeys []SendKey `json:"send_keys,omitempty"`
	MCPToken string    `json:"mcp_token,omitempty"`
	MCPTools []string  `json:"mcp_tools,omitempty"`
	// AgentInfo is what the agent said of itself at initialize.
	AgentInfo json.RawMessage `json:"agent_info,omitempty"`
	// Steering is true when the agent advertised ACP steering at initialize (send now).
	Steering bool `json:"steering,omitempty"`
	// ActivePrompt and ActiveRun name the turn in flight (its session/prompt request id), so a
	// host that restarts mid-turn picks the rest of it up.
	ActivePrompt int64  `json:"active_prompt,omitempty"`
	ActiveRun    string `json:"active_run,omitempty"`
	ActiveTurn   string `json:"active_turn,omitempty"` // the turn ledger id of the turn in flight
	// Ask runs the agent in its asking mode (ACP mode "default": it asks before tools, through
	// the approvals queue) instead of the seat's permission mode.
	Ask bool `json:"ask,omitempty"`
	// HeldCards are the Surface cards this session's agent left open in the Cards window
	// (card_ask returned "held"); their answers are delivered back as a turn (answers.go).
	HeldCards   []string     `json:"held_cards,omitempty"`
	Queue       []QueuedTurn `json:"queue"`
	QueuePaused bool         `json:"queue_paused"`
	// Assigned is set by the first turn that is not a peer message (routing.go): until then a
	// concurrent seat's session takes no peer turns. Persisted, so it holds across restarts.
	Assigned *Assignment `json:"assigned,omitempty"`
	// Unassigned marks a session checked and found unassigned: opened by this version, reset, or
	// from before session routing with no owner turn in its log. Like Assigned it is final (its
	// history is never scanned again); the first owner turn replaces it with Assigned. A record
	// with neither is from before session routing: migrateAssignments decides it once.
	Unassigned *Assignment `json:"unassigned,omitempty"`

	// Choice is the runtime, model and effort the session was opened with, when its seat offers them.
	// It stays for the life of the session: a later change of the seat's default does not move it.
	Choice *seats.Choice `json:"choice,omitempty"`

	// Session engine (engine.go). Spec is set for a seat-less launch (Seat is then its label).
	Spec *RuntimeSpec `json:"spec,omitempty"`
	// Workspace is the session's private workspace; nil: the seat's shared boot dir (legacy).
	Workspace *workspace.Result `json:"workspace,omitempty"`
	// ConfigRevision identifies the runtime configuration of the current incarnation.
	ConfigRevision string `json:"config_revision,omitempty"`
	// HoldStart: prepared, not to be started until an explicit start (prepare/start separation).
	HoldStart bool `json:"hold_start,omitempty"`
	// Recovery is the evidence kept after a failed reattach; it blocks automatic starts while
	// execution is unknown.
	Recovery    *Recovery       `json:"recovery,omitempty"`
	Predecessor *Predecessor    `json:"predecessor,omitempty"`
	Checkpoints []CheckpointRef `json:"checkpoints,omitempty"`
	// HandoffAckAt is when the agent's first turn carrying PendingHandoff was accepted.
	HandoffAckAt *time.Time `json:"handoff_ack_at,omitempty"`
	// FirstTurn is the turn ledger id of the launch's first turn, when the launch supplied one.
	FirstTurn string `json:"first_turn,omitempty"`
	// ShutdownBy is set by a graceful shutdown or terminate so the exit is attributed.
	ShutdownBy string `json:"shutdown_by,omitempty"`
	// CloseRequested is a deferred close (POST /launch/v1/sessions/{id}/close {when: idle}): new input
	// is refused and the session is archived as soon as no run is active and nothing is queued.
	CloseRequested *CloseRequest `json:"close_requested,omitempty"`
}

// session is one chat session of a seat: one agent process, one ACP session,
// one agent/chat conversation. It is the chat.Runner for its agent name.
type session struct {
	h *Host

	maintenanceMu   sync.Mutex // admission, lifecycle and MCP counts; never held across ACP calls
	lifecycle       int
	mcpActive       int
	queueMu         sync.Mutex
	maintenanceBusy atomic.Bool
	startMu         sync.Mutex // serializes start/stop

	mu              sync.Mutex
	rec             Record
	conn            *acp.Conn
	seat            seats.Seat
	starting        bool
	stopping        bool
	crashed         bool
	startedAt       time.Time
	lastEvent       time.Time
	lastErr         string
	cur             *turn
	agentInfo       json.RawMessage
	replaced        chan string
	replacedPending string // deferred until the triggering turn ends

	crashes []time.Time // recent unexpected exits, for the restart backoff

	mcpToken   string     // bearer the agent presents to this host's MCP proxy
	mcpTools   seatsTools // the Surface tools this session is granted
	notice     bool       // send the Surface guidance in the next prompt (resumed, grant changed)
	nameNotice bool       // tell the agent its display name in the next prompt (the owner renamed the seat)
	lastCost   *float64   // the session's cumulative cost after its last turn (usage_update)
	bg         []bgTask   // the agent's live background tasks (agentturn.go)
	bgVer      uint64     // bumped on each change of bg
	bgSent     uint64     // the bg version last published
	bgPub      sync.Mutex // serializes background publishes
}

var launchEnvName = regexp.MustCompile(`^TETHER_[A-Z][A-Z0-9_]{0,40}$`)

// event builds a lifecycle event for this session's current incarnation.
func (s *session) event(kind lifecycle.Kind, reason string, mut func(*lifecycle.Event)) lifecycle.Event {
	s.mu.Lock()
	r := s.rec
	e := lifecycle.Event{Kind: kind, Session: r.ID, Seat: r.Seat, LaunchID: r.LaunchID, Context: cloneContext(r.LaunchContext), Principal: r.Principal,
		Incarnation: r.Incarnation, Reason: reason, TranscriptRef: s.h.transcriptRef(r)}
	s.mu.Unlock()
	if mut != nil {
		mut(&e)
	}
	return e
}

var factNameRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,39}$`)

// setFact records an identifier a pre-start hook produced (see lifecycle.PreStart.Facts).
func (s *session) setFact(k, v string) {
	if !factNameRE.MatchString(k) || len(v) > 200 || strings.ContainsAny(v, "\r\n\x00") {
		return
	}
	s.update(func(r *Record) {
		if r.LaunchFacts == nil {
			r.LaunchFacts = map[string]string{}
		}
		if len(r.LaunchFacts) < 16 {
			r.LaunchFacts[k] = v
		}
	})
}

func newSession(h *Host, rec Record) *session {
	return &session{h: h, rec: rec, replaced: make(chan string, 4)}
}

func (s *session) record() Record { s.mu.Lock(); defer s.mu.Unlock(); return s.recordLocked() }
func (s *session) recordLocked() Record {
	r := s.rec
	r.Queue = append([]QueuedTurn{}, r.Queue...)
	r.HeldCards = append([]string(nil), r.HeldCards...)
	r.SendKeys = append([]SendKey(nil), r.SendKeys...)
	if r.Shim != nil {
		ref := *r.Shim
		r.Shim = &ref
	}
	if r.Assigned != nil {
		a := *r.Assigned
		r.Assigned = &a
	}
	if r.Unassigned != nil {
		a := *r.Unassigned
		r.Unassigned = &a
	}
	return r
}

func (s *session) update(fn func(r *Record)) {
	s.mu.Lock()
	fn(&s.rec)
	s.mu.Unlock()
	_ = s.h.persist()
}

// Status is the session's externally visible state.
type Status struct {
	Record
	State       string          `json:"state"`
	PID         int             `json:"pid,omitempty"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	LastEventAt *time.Time      `json:"last_event_at,omitempty"`
	LastError   string          `json:"last_error,omitempty"`
	ActiveRun   string          `json:"active_run,omitempty"`
	Agent       json.RawMessage `json:"agent_info,omitempty"`
}

func (s *session) status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Status{Record: s.recordLocked(), LastError: s.lastErr, Agent: s.agentInfo}
	st.MCPToken = "" // persisted for reattach, never advertised by the session API
	if !s.startedAt.IsZero() && s.conn != nil {
		t := s.startedAt
		st.StartedAt = &t
		st.PID = s.conn.PID()
	}
	if !s.lastEvent.IsZero() {
		t := s.lastEvent
		st.LastEventAt = &t
	}
	switch {
	case s.starting:
		st.State = StateStarting
	case s.conn == nil && s.crashed:
		st.State = StateCrashed
	case s.conn == nil:
		st.State = StateStopped
	case s.cur != nil:
		st.ActiveRun = s.cur.runID
		switch {
		case s.cur.pendingPerms() > 0:
			st.State = StateWaiting
		case time.Since(maxTime(s.lastEvent, s.cur.started)) > s.h.cfg.StallAfter:
			st.State = StateStalled
		default:
			st.State = StateRunning
		}
	default:
		st.State = StateIdle
	}
	return st
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// handle receives agent notifications and requests (reader goroutine).
func (s *session) handle(c *acp.Conn) acp.Handler {
	return func(m *acp.Message, raw []byte) {
		s.mu.Lock()
		s.lastEvent = time.Now()
		t := s.cur
		s.mu.Unlock()
		switch m.Method {
		case "session/update":
			u, _ := readUpdate(m.Params)
			if t == nil {
				t = s.agentTurnFor(c, u)
			}
			if t != nil {
				t.observeUpdate(m.Params)
				t.feedLine(raw)
				t.afterUpdate(u)
				s.ackTurn(t)
			}
			s.trackBackground(u)
		case "session/request_permission":
			if t == nil && m.HasID() {
				// A request with no turn in flight (a background subagent, or the agent's own
				// follow-up): it opens a run, so it reaches the approvals queue.
				t = s.openAgentTurn(c, "", "")
			}
			if t != nil && m.HasID() {
				t.addPerm(m)
				if t.answerHardFloor(m) || t.answerAutoAllow(m) {
					return
				}
				t.feedLine(raw)
				return
			}
			if m.HasID() {
				_ = c.Respond(m.ID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}})
			}
		default:
			if m.HasID() { // fs/*, terminal/*, elicitation/*: not offered
				_ = c.RespondError(m.ID, -32601, "method not supported by seat-host")
			}
		}
	}
}

// ensureRunning starts the agent and its ACP session if they are not running.
func (s *session) ensureRunning() error { return s.ensureRunningMode(false) }

func (s *session) ensureRunningMode(operator bool) error { return s.ensureRunningFor(operator, false) }
func (s *session) ensureRunningFor(operator, forTurn bool) error {
	done, err := s.beginLifecycle(operator)
	if err != nil {
		return err
	}
	defer done()
	s.startMu.Lock()
	defer s.startMu.Unlock()
	s.mu.Lock()
	if s.conn != nil {
		held := s.rec.MaintenanceHold
		s.mu.Unlock()
		if held {
			return s.h.persistDurable()
		}
		return nil
	}
	if s.rec.Archived {
		s.mu.Unlock()
		return errors.New("session is archived")
	}
	if s.rec.HoldStart && !operator {
		s.mu.Unlock()
		return ErrPrepared
	}
	if s.h.closing.Load() {
		s.mu.Unlock()
		return errors.New("the seat host is shutting down")
	}
	s.starting, s.crashed, s.lastErr = true, false, ""
	rec := s.recordLocked()
	s.mu.Unlock()

	err = s.start(rec, forTurn)
	s.mu.Lock()
	s.starting = false
	if err != nil {
		s.lastErr = err.Error()
	}
	s.mu.Unlock()
	if err != nil {
		s.h.log.Warn("session start failed", "session", rec.ID, "err", err)
	}
	return err
}

func (s *session) start(rec Record, forTurn bool) error {
	if rec.Choice == nil && rec.Spec == nil { // opened before its seat offered a choice: it keeps today's default
		if st, ok := s.h.seat(rec.Seat); ok && len(st.Runtimes) > 0 {
			if c, err := st.Resolve(seats.Choice{}); err == nil {
				rec.Choice = &c
				s.update(func(r *Record) { r.Choice = &c })
			}
		}
	}
	seat, ok := s.h.seatFor(rec)
	if !ok {
		return fmt.Errorf("seat %s not found under %s", rec.Seat, s.h.cfg.BootRoot)
	}
	if rec.Recovery != nil && rec.Recovery.State == "unreachable" && rec.Recovery.ResolvedAt.IsZero() {
		return fmt.Errorf("%w: the previous agent process may still be running (recovery unreachable); inspect, then recover with takeover or restore", ErrRecovery)
	}
	if err := s.h.admit(s); err != nil {
		return err
	}
	if seat.Err != "" {
		return fmt.Errorf("seat %s: %s", seat.Seat, seat.Err)
	}
	cmd, ok := s.h.cfg.Adapters[seat.ACP.Adapter]
	if !ok || len(cmd) == 0 {
		return fmt.Errorf("no adapter configured for %q", seat.ACP.Adapter)
	}
	env, err := seat.Environ(baseEnv(os.Environ()))
	if err != nil {
		return err
	}
	env = s.h.isolatedEnv(rec, seat.ACP.Adapter, env)
	dir := workDir(rec, seat)
	prof := profileFor(seat.ACP.Adapter)
	env = withProfileEnv(env, prof)
	if seat.ACP.Adapter == "codex" && s.h.cfg.CodexPath != "" {
		env = withDefaultEnv(env, "CODEX_PATH", s.h.cfg.CodexPath)
	}
	if s.h.cfg.SurfaceMCP != "" {
		env = withDefaultEnv(env, "MCP_TOOL_TIMEOUT", SurfaceToolTimeout)
	}
	env = withDefaultEnv(env, "TETHER_SESSION_ID", rec.ID)
	if rec.LaunchID != "" {
		env = withDefaultEnv(env, "TETHER_LAUNCH_ID", rec.LaunchID)
	}
	for k, v := range rec.LaunchContext {
		if name := "TETHER_" + strings.ToUpper(k); launchEnvName.MatchString(name) {
			env = withDefaultEnv(env, name, v)
		}
	}
	// Hooks (for example the per-launch token holder) add environment paths before the agent
	// exists; a failing hook never fails the start.
	for k, v := range s.h.cfg.Lifecycle.PreStart(context.Background(), lifecycle.PreStart{Session: rec.ID, Seat: rec.Seat, LaunchID: rec.LaunchID, Context: rec.LaunchContext, Principal: rec.Principal, Resumed: rec.NativeRef != "", Facts: func(k, v string) { s.setFact(k, v) }}) {
		env = withDefaultEnv(env, k, v)
	}
	mcp, err := seat.MCPServers()
	if err == nil {
		expandStampHeaders(mcp, env)
	}
	if err == nil && rec.Spec != nil && rec.Spec.MCPConfig == SessionMCPConfig {
		if sel := s.h.cfg.SessionMCPSelector; sel == nil || sel(lifecycle.Subject{Session: rec.ID, Seat: rec.Seat, Principal: rec.Principal, Consumer: rec.LaunchContext["consumer"]}) {
			mcp, err = s.h.sessionMCPServers(env)
		} else {
			mcp = nil
		}
	}
	if err != nil {
		return err
	}
	logPath := filepath.Join(s.h.cfg.Root, "logs", seat.Seat, rec.ID+".log")
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		return err
	}
	logf, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(logf, "\n=== %s seat-host: starting %s for session %s\n", time.Now().UTC().Format(time.RFC3339), strings.Join(cmd, " "), rec.ID)

	var c *acp.Conn
	if len(s.h.cfg.Shim) > 0 {
		c, err = s.spawnShim(rec, dir, cmd, env, logf, logPath)
	} else {
		c, err = acp.Start(acp.Spec{Command: cmd, Dir: dir, Env: env, Stderr: &rolling.Writer{Path: logPath, MaxBytes: s.h.cfg.LogMaxBytes, Backups: s.h.cfg.LogBackups}}, nil)
	}
	if err != nil {
		_ = logf.Close()
		return err
	}
	c.SetHandler(s.handle(c))
	go func() { <-c.Done(); s.exited(c); _ = logf.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	fail := func(err error) error { c.Close(3 * time.Second); return err }

	var init struct {
		ProtocolVersion int             `json:"protocolVersion"`
		AgentInfo       json.RawMessage `json:"agentInfo"`
		Meta            struct {
			Steering struct {
				Supported bool `json:"supported"`
			} `json:"steering"`
		} `json:"_meta"`
	}
	if _, err := c.Call(ctx, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{"fs": map[string]any{"readTextFile": false, "writeTextFile": false}, "terminal": false, "_meta": clientMeta},
		"clientInfo":         map[string]any{"name": "seat-host", "version": Version},
	}, &init); err != nil {
		return fail(fmt.Errorf("initialize: %w", err))
	}

	servers := make([]any, 0, len(mcp)+1)
	for _, m := range mcp {
		servers = append(servers, m)
	}
	var tools seatsTools
	token := ""
	if s.h.cfg.SurfaceMCP != "" {
		tools, token = allowedTools(seat), newToken()
		servers = append(servers, s.h.surfaceMCPServer(rec.ID, token))
		// The agent connects to its MCP servers while session/new is in flight: the proxy must
		// already accept this token.
		s.mu.Lock()
		s.mcpToken, s.mcpTools, s.seat = token, tools, seat
		s.mu.Unlock()
	}
	params := map[string]any{"cwd": dir, "mcpServers": servers}
	if token != "" {
		text := guidanceText(tools)
		if line := nameLine(s.h.seatName(rec.Seat)); line != "" {
			text += "\n" + line
		}
		params["systemPrompt"] = map[string]any{"mode": "append", "content": []map[string]any{{"type": "text", "text": text}}}
	}
	if prof.ClaudeMeta {
		params["_meta"] = map[string]any{"claudeCode": map[string]any{"options": map[string]any{"strictMcpConfig": seat.StrictMCP}}}
	}
	var sess struct {
		SessionID string `json:"sessionId"`
		Modes     *struct {
			Current string `json:"currentModeId"`
		} `json:"modes"`
	}
	resumed, replaced, cont := false, false, rec.Continue
	switched, strictFallback := false, false
	if was, now := agentName(rec.AgentInfo), agentName(init.AgentInfo); rec.NativeRef != "" && was != "" && now != "" && was != now {
		// The seat moved runtime (say Codex to agy): the native session belongs to the old agent,
		// which this one cannot read, so a resume (strict or not) can only fail and would leave
		// the session stopped for good (cerberus-lead, 2026-12-05). Start fresh from the seat's
		// continuity files; the record (conversation, queue, held cards) is kept and the old ref
		// is remembered in previous_native ("<agent>:<ref>"), so nothing is lost.
		s.h.log.Warn("runtime switched; the native session belongs to the previous agent, starting a fresh ACP session", "session", rec.ID, "from", was, "to", now, "native_ref", rec.NativeRef)
		switched = true
		replaced, cont = true, seat.Shape == seats.Continuity || rec.Continue
	}
	if rec.NativeRef != "" && !switched {
		rp := map[string]any{"sessionId": rec.NativeRef}
		for k, v := range params {
			rp[k] = v
		}
		_, resumeErr := c.Call(ctx, "session/resume", rp, &sess)
		// A just-closed Codex client can briefly retain the native session lock.
		// Only retry an explicit lock refusal, never a prompt or ambiguous error.
		for attempt := 0; attempt < 3 && resumeErr != nil && seat.ACP.Adapter == "codex" && strings.Contains(resumeErr.Error(), "session is in use by another Codex client"); attempt++ {
			select {
			case <-ctx.Done():
				return fail(ctx.Err())
			case <-time.After(time.Duration(1<<attempt) * time.Second):
			}
			_, resumeErr = c.Call(ctx, "session/resume", rp, &sess)
		}
		if err := resumeErr; err != nil {
			if rec.StrictResume && rec.PendingHandoff == "" {
				return fail(fmt.Errorf("strict resume: %w", err))
			}
			if rec.StrictResume {
				// CW-20261204-0014: a runtime switch selected a native session that was never saved
				// (Codex returns -32603). The pending handoff carries the context, so start a fresh
				// session and keep the handoff for its first turn.
				s.h.log.Warn("strict resume failed with a pending handoff; starting a fresh ACP session and keeping the handoff", "session", rec.ID, "err", err)
				strictFallback = true
			} else {
				s.h.log.Warn("resume failed; starting a fresh ACP session", "session", rec.ID, "err", err)
			}
			replaced, cont = true, seat.Shape == seats.Continuity
		} else {
			resumed = true
			if sess.SessionID == "" {
				sess.SessionID = rec.NativeRef
			}
		}
	}
	if !resumed {
		if _, err := c.Call(ctx, "session/new", params, &sess); err != nil {
			return fail(fmt.Errorf("session/new: %w", err))
		}
	}
	// A chosen model is kept or the start fails: never another model in its place. Without a choice the
	// model is applied only where the adapter's profile always did (not claude, which runs its default).
	modelOption := prof.ModelOption
	if rec.Choice != nil && modelOption == "" {
		modelOption = "model"
	}
	if seat.Model != "" && modelOption != "" {
		if _, err := c.Call(ctx, "session/set_config_option", map[string]any{"sessionId": sess.SessionID, "configId": modelOption, "value": seat.Model}, nil); err != nil {
			if rec.Choice != nil {
				return fail(fmt.Errorf("model %s is not available: %w", seat.Model, err))
			}
			if seat.RequireMode {
				return fail(errors.New("selected model unavailable on this machine"))
			}
			s.h.log.Warn("set model failed", "session", rec.ID, "err", err)
		}
	}
	if seat.Effort != "" && prof.EffortOption != "" {
		if _, err := c.Call(ctx, "session/set_config_option", map[string]any{"sessionId": sess.SessionID, "configId": prof.EffortOption, "value": seat.Effort}, nil); err != nil {
			s.h.log.Warn("set effort failed", "session", rec.ID, "err", err)
			if rec.Choice != nil { // some models take no effort: do not report one
				c := *rec.Choice
				c.Effort, seat.Effort = "", ""
				s.update(func(r *Record) { r.Choice = &c })
			}
		}
	}
	pm := seat.PermissionMode
	if rec.Ask && prof.AskMode != "" {
		pm = prof.AskMode
	}
	if pm != "" && (sess.Modes == nil || sess.Modes.Current != pm) {
		if _, err := c.Call(ctx, "session/set_mode", map[string]any{"sessionId": sess.SessionID, "modeId": pm}, nil); err != nil {
			if seat.RequireMode {
				return fail(errors.New("required runtime permission mode unavailable"))
			}
			s.h.log.Warn("set mode failed", "session", rec.ID, "err", err)
		}
	}

	s.mu.Lock()
	s.mcpToken, s.mcpTools = token, tools
	if token != "" {
		d := tools.digest()
		s.notice = resumed && s.rec.SurfaceDigest != d
		s.rec.SurfaceDigest = d
	}
	s.conn, s.seat, s.agentInfo = c, seat, init.AgentInfo
	s.startedAt, s.lastEvent = time.Now(), time.Now()
	s.rec.Incarnation = s.startedAt
	s.rec.ConfigRevision = s.h.configRevision(rec, seat)
	s.rec.HoldStart = false
	if replaced {
		s.rec.PreviousNative = agentName(rec.AgentInfo) + ":" + rec.NativeRef
	}
	s.rec.NativeRef, s.rec.Continue = sess.SessionID, cont
	if switched || strictFallback {
		s.rec.StrictResume = false // the selected ref is gone or belongs to the previous runtime
	}
	s.rec.MCPToken, s.rec.MCPTools, s.rec.AgentInfo = token, tools, init.AgentInfo
	s.rec.Steering = init.Meta.Steering.Supported
	conv := s.rec.ConversationID
	s.mu.Unlock()
	if rec.MaintenanceHold {
		if err := s.h.persistDurable(); err != nil {
			return fmt.Errorf("persist held native state: %w", err)
		}
	} else {
		_ = s.h.persist()
	}
	s.h.log.Info("session running", "session", rec.ID, "acp_session", sess.SessionID, "resumed", resumed, "pid", c.PID())
	s.h.cfg.Lifecycle.Emit(s.event(lifecycle.Started, "", nil))
	if replaced && conv != "" {
		s.mu.Lock()
		s.replacedPending = conv
		s.mu.Unlock()
		if !forTurn {
			s.flushReplaced()
		}
	}
	return nil
}

func (s *session) exited(c *acp.Conn) {
	s.mu.Lock()
	if s.conn != c {
		s.mu.Unlock()
		return
	}
	s.conn = nil
	if errors.Is(c.Err(), acp.ErrDetached) {
		s.mu.Unlock()
		s.h.cfg.Lifecycle.Emit(s.event(lifecycle.Detached, "", nil))
		return // the host is going; the agent goes on under its shim
	}
	s.rec.Shim = nil
	unexpected := !s.stopping && !s.rec.Archived
	exitReason, exitStatus := lifecycle.ReasonStop, "stopped by the host"
	if unexpected {
		exitReason, exitStatus = lifecycle.ReasonExit, "the agent exited"
		if err := c.Err(); err != nil {
			exitReason, exitStatus = lifecycle.ReasonCrash, "the agent exited with an error: "+err.Error()
		}
	}
	var wait time.Duration
	if unexpected {
		s.crashed = true
		if err := c.Err(); err != nil {
			s.lastErr = err.Error()
		}
		wait = s.restartBackoff()
	}
	agentTurn, seat := s.cur, s.seat
	if agentTurn != nil && !agentTurn.agentStarted {
		agentTurn = nil // an owner turn ends with its prompt (Start)
	}
	s.mu.Unlock()
	if agentTurn != nil {
		agentTurn.mu.Lock()
		agentTurn.lost = true
		agentTurn.mu.Unlock()
		agentTurn.fail(fmt.Errorf("agent exited during the turn: %v", c.Err()))
		s.turnDone(agentTurn, c, seat)
	}
	s.clearBackground()
	_ = s.h.persist()
	s.h.log.Info("agent exited", "session", s.rec.ID, "err", c.Err())
	s.h.cfg.Lifecycle.Emit(s.event(lifecycle.Exited, exitReason, func(e *lifecycle.Event) { e.LastStatus = exitStatus }))
	if unexpected && wait > 0 && !s.h.detaching.Load() {
		s.h.log.Info("restarting the agent", "session", s.rec.ID, "in", wait)
		go func() {
			time.Sleep(wait)
			s.mu.Lock()
			still := s.crashed && s.conn == nil && !s.rec.Archived
			s.mu.Unlock()
			if still {
				_ = s.ensureRunning()
			}
		}()
	}
}

// restartBackoff is how long to wait before restarting an agent that exited on its own: 2s,
// then 15s, then 60s for the third crash within ten minutes; 0 (stay crashed, for a person to
// look at) after that. Call with s.mu held.
func (s *session) restartBackoff() time.Duration {
	now := time.Now()
	recent := s.crashes[:0]
	for _, t := range s.crashes {
		if now.Sub(t) < 10*time.Minute {
			recent = append(recent, t)
		}
	}
	s.crashes = append(recent, now)
	switch len(s.crashes) {
	case 1:
		return 2 * time.Second
	case 2:
		return 15 * time.Second
	case 3:
		return 60 * time.Second
	}
	return 0
}

// stop ends the agent process. The ACP session stays resumable.
func (s *session) stop() { s.stopWithin(5 * time.Second) }

// stopWithin ends the agent process, escalating from SIGTERM to SIGKILL after grace.
func (s *session) stopWithin(grace time.Duration) {
	done, _ := s.beginLifecycle(true)
	defer done()
	s.startMu.Lock()
	defer s.startMu.Unlock()
	s.mu.Lock()
	c := s.conn
	s.stopping = true
	s.mu.Unlock()
	if c != nil {
		c.Close(grace)
	}
	s.mu.Lock()
	s.stopping, s.crashed = false, false
	if s.conn == c {
		s.conn = nil
	}
	s.mu.Unlock()
	if c != nil {
		// exited() may have run first or lost the race to the lines above; the bus delivers one
		// event of this key once per subscriber either way.
		s.h.cfg.Lifecycle.Emit(s.event(lifecycle.Exited, lifecycle.ReasonStop, func(e *lifecycle.Event) { e.LastStatus = "stopped by the host" }))
	}
}

// --- chat.Runner ---

// Start implements chat.Runner.
func (s *session) Start(_ context.Context, tn chat.Turn) (chat.Run, error) {
	done, err := s.beginLifecycle(false)
	if err != nil {
		return nil, err
	}
	defer done()
	started := false
	defer func() {
		if !started {
			s.flushReplaced()
		}
	}()
	if err := s.ensureRunningFor(false, true); err != nil {
		return nil, err
	}
	if err := s.settleStopped(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.cur != nil {
		s.mu.Unlock()
		return nil, chat.ErrBusy
	}
	c, seat, sid := s.conn, s.seat, s.rec.NativeRef
	cont := s.rec.Continue
	handoff := s.rec.PendingHandoff
	if c == nil {
		s.mu.Unlock()
		return nil, errors.New("agent is not running")
	}
	t := newTurn(s, c, sid, tn.RunID, profileFor(seat.ACP.Adapter).Provider, seat.Model)
	t.turnID = turnIDOf(tn.Meta)
	if t.turnID == "" && tn.RunID != "" {
		t.turnID = "run:" + tn.RunID // a turn from an attached chat client
	}
	incarnation := s.rec.Incarnation
	var stamp struct {
		Revision uint64 `json:"surface_rev"`
	}
	_ = json.Unmarshal(tn.Meta, &stamp)
	conversation := tn.ConversationID
	if conversation == "" {
		conversation = s.rec.ConversationID
	}
	t.prevCost = s.lastCost
	notice, tools := s.notice, s.mcpTools
	s.notice = false
	nameNotice := s.nameNotice
	s.nameNotice = false
	s.cur = t
	// The owner's own input (or a host-API send) assigns the session, in the same step that makes
	// it busy: whatever waited for it is delivered after this turn, never before or instead.
	if s.rec.Assigned == nil {
		if by := assignedBy(tn.Meta); by != "" {
			s.rec.Assigned = &Assignment{At: time.Now().UTC(), By: by, Run: tn.RunID}
			s.rec.Unassigned = nil
		}
	}
	if s.rec.Title == "" {
		s.rec.Title = title(tn.Text)
	}
	s.rec.Continue = false
	s.mu.Unlock()
	_ = s.h.persist()

	prompt := promptBlocks(seat, tn, cont)
	if handoff != "" {
		prompt = append([]any{map[string]any{"type": "text", "text": "[seat-host checkpoint handoff]\n" + handoff}}, prompt...)
	}
	if notice {
		prompt = append([]any{map[string]any{"type": "text", "text": "[seat-host] Your chat gained tools since this session started. " + guidanceText(tools)}}, prompt...)
	}
	if nameNotice {
		line := nameLine(s.h.seatName(s.record().Seat))
		if line == "" {
			line = "The owner no longer has a name of their own for you here."
		}
		prompt = append([]any{map[string]any{"type": "text", "text": "[seat-host] " + line}}, prompt...)
	}
	// The turn is persisted as dispatched before the prompt leaves: a crash after this point makes
	// it uncertain, never silently lost or replayed.
	s.h.turnDispatched(s.record().ID, t.turnID, incarnation, tn.RunID)
	id, ch, err := c.Send("session/prompt", map[string]any{"sessionId": sid, "prompt": prompt})
	if err != nil {
		s.mu.Lock()
		s.cur = nil
		s.mu.Unlock()
		s.h.turnMark(s.record().ID, t.turnID, ledger.TurnFailed, func(x *ledger.Turn) { x.Error = "not sent: " + err.Error() })
		return nil, err
	}
	s.update(func(r *Record) { r.ActivePrompt, r.ActiveRun, r.ActiveTurn = id, tn.RunID, t.turnID })
	go func() {
		r, ok := <-ch
		if ok {
			// Keep the handoff for retry when the protocol response fails. A host
			// crash before this acknowledgement can repeat context, never a turn.
			if r.Msg.Error == nil && handoff != "" {
				s.ackHandoff(handoff)
			}
			t.finishWith(r)
		} else if !errors.Is(c.Err(), acp.ErrDetached) {
			t.mu.Lock()
			t.lost = true
			t.mu.Unlock()
			t.fail(fmt.Errorf("agent exited during the turn: %v", c.Err()))
		}
		s.turnDone(t, c, seat)
	}()
	started = true
	return t, nil
}

// stoppedSettle is how long a new turn waits for a stopped turn's prompt to be answered.
var stoppedSettle = 15 * time.Second

// settleStopped makes room for a new turn after Stop. The chat run of a stopped turn ends after
// the Service's cancel grace, but the agent may answer its session/prompt later; until then the
// session would refuse new turns while the chat reads idle. So a new turn waits for that answer,
// up to stoppedSettle, and then leaves the old prompt to end on its own (the adapter queues the
// next prompt behind it). A turn that was not stopped is never displaced: that is ErrBusy.
func (s *session) settleStopped() error {
	s.mu.Lock()
	old := s.cur
	s.mu.Unlock()
	if old == nil {
		return nil
	}
	if !old.wasCancelled() {
		return chat.ErrBusy
	}
	deadline := time.Now().Add(stoppedSettle)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		cur := s.cur
		s.mu.Unlock()
		if cur != old {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	s.h.log.Warn("a stopped turn was not answered; the next turn starts anyway", "session", s.record().ID)
	old.fail(errors.New("the stopped turn was not answered by the agent"))
	s.mu.Lock()
	if s.cur == old {
		s.cur = nil
	}
	s.mu.Unlock()
	return nil
}

// turnDone records a finished turn: telemetry, the session's cost, and (under a shim) how far
// the journal is kept.
func (s *session) turnDone(t *turn, c *acp.Conn, seat seats.Seat) {
	defer s.flushReplacedAfter(t)
	s.mu.Lock()
	if s.cur == t {
		s.cur = nil
	}
	if cost := t.cumulativeCost(); cost != nil {
		s.lastCost = cost
	}
	detached := errors.Is(c.Err(), acp.ErrDetached)
	if !detached {
		s.rec.ActivePrompt, s.rec.ActiveRun, s.rec.ActiveTurn = 0, "", ""
		if s.rec.Shim != nil && c.Shimmed() {
			s.rec.Shim.Offset = c.Offset()
		}
	}
	rec := s.recordLocked()
	s.mu.Unlock()
	if detached {
		return // the turn goes on in the agent; the next host picks it up
	}
	s.h.turnFinished(rec.ID, t)
	_ = s.h.persist()
	if c.Shimmed() && rec.Shim != nil {
		c.Ack(rec.Shim.Offset)
	}
	s.h.writeRun(rec, seat, s.agentInfoCopy(), t)
}

func (s *session) agentInfoCopy() json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.agentInfo
}

// Info implements chat.Runner. Steer is what the agent advertised at its last initialize; before
// the agent has started, what its adapter is known to do (send now falls back to an ordinary
// turn should it not).
func (s *session) Info(context.Context, string) (chat.Info, error) {
	s.mu.Lock()
	ref := s.rec.NativeRef
	s.mu.Unlock()
	return chat.Info{Deltas: true, Approvals: true, Steer: s.steerOffered(), RunnerRef: ref}, nil
}

// steerOffered is whether send now / steer is offered for the session: what the agent advertised at
// its last initialize, or before it has ever started, what its adapter is known to do.
func (s *session) steerOffered() bool {
	s.mu.Lock()
	steer, started := s.rec.Steering, s.conn != nil || len(s.rec.AgentInfo) > 0
	s.mu.Unlock()
	if !started {
		if seat, ok := s.h.seatFor(s.record()); ok {
			steer = profileFor(seat.ACP.Adapter).Steering
		}
	}
	return steer
}

// Record implements chat.Runner; the host never answers turns itself.
func (s *session) Record(context.Context, chat.Turn, string) error { return nil }

// Replaced implements chat.Runner.
func (s *session) Replaced() <-chan string { return s.replaced }

func title(text string) string {
	t := strings.Join(strings.Fields(text), " ")
	if r := []rune(t); len(r) > 60 {
		t = string(r[:57]) + "…"
	}
	return t
}

// promptBlocks builds the ACP prompt: continuity files when this is a fresh
// session continuing an earlier one, the app context, then the user's text.
func promptBlocks(seat seats.Seat, tn chat.Turn, cont bool) []any {
	var blocks []any
	if cont {
		attached := 0
		for _, f := range []string{seat.Continuity.Progress, seat.Continuity.Worklist} {
			if f == "" {
				continue
			}
			p := filepath.Join(seat.Dir, f)
			b, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			mime := "text/markdown"
			if strings.HasSuffix(f, ".json") {
				mime = "application/json"
			}
			blocks = append(blocks, map[string]any{"type": "resource", "resource": map[string]any{"uri": "file://" + p, "mimeType": mime, "text": string(b)}})
			attached++
		}
		if attached > 0 {
			blocks = append(blocks, map[string]any{"type": "text", "text": "[seat-host] This is a fresh session continuing an earlier one of this seat. " +
				"The attached files are the seat's progress and worklist as last saved; pick up from them."})
		}
	}
	if len(tn.Context) > 0 {
		blocks = append(blocks, map[string]any{"type": "text", "text": "<app-context>" + string(tn.Context) + "</app-context>"})
	}
	return append(blocks, map[string]any{"type": "text", "text": tn.Text})
}

// flushReplacedAfter announces a pending replacement once the chat service has taken the turn's
// terminal event. The announcement bumps the conversation generation, which aborts a run the
// service still counts as active; announcing straight after the agent's reply raced the service's
// own ending of the run (seat-host 1b042b9 fixed the start; this closes the same window at the end).
func (s *session) flushReplacedAfter(t *turn) {
	s.mu.Lock()
	pending := s.replacedPending != ""
	s.mu.Unlock()
	if !pending {
		return
	}
	go func() {
		select {
		case <-t.eventsDone:
		case <-time.After(5 * time.Second): // the run was never consumed (the service gave up on it)
		}
		s.flushReplaced()
	}()
}

// flushReplaced announces a pending native-session replacement to the chat service.
func (s *session) flushReplaced() {
	s.mu.Lock()
	conv := s.replacedPending
	s.replacedPending = ""
	s.mu.Unlock()
	if conv == "" {
		return
	}
	select {
	case s.replaced <- conv:
	default:
	}
}

// agentName is the name an agent gave itself at initialize, or "".
func agentName(info json.RawMessage) string {
	var v struct {
		Name string `json:"name"`
	}
	if len(info) == 0 || json.Unmarshal(info, &v) != nil {
		return ""
	}
	return v.Name
}

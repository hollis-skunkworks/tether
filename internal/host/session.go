package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/seat-host/internal/acp"
	"github.com/hollis-skunkworks/seat-host/internal/seats"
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

// StallAfter is how long an active run may go without an agent event before
// it is reported as stalled.
var StallAfter = 120 * time.Second

// Record is what is persisted about a session.
type Record struct {
	ID             string    `json:"id"`
	Seat           string    `json:"seat"`
	Title          string    `json:"title,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	NativeRef      string    `json:"native_ref,omitempty"` // the ACP sessionId
	ConversationID string    `json:"conversation_id,omitempty"`
	Archived       bool      `json:"archived,omitempty"`
	// Continue: the next fresh ACP session starts from the seat's continuity
	// files (after a reset or a failed resume).
	Continue bool `json:"continue,omitempty"`
	// SurfaceDigest identifies the Surface tool grant (and guidance) the ACP session was last
	// given; a change sends the guidance once in the next prompt of a resumed session.
	SurfaceDigest string `json:"surface_digest,omitempty"`
	// HeldCards are the Surface cards this session's agent left open in the Cards window
	// (card_ask returned "held"); their answers are delivered back as a turn (answers.go).
	HeldCards []string `json:"held_cards,omitempty"`
}

// session is one chat session of a seat: one agent process, one ACP session,
// one agent/chat conversation. It is the chat.Runner for its agent name.
type session struct {
	h *Host

	startMu sync.Mutex // serializes start/stop

	mu        sync.Mutex
	rec       Record
	conn      *acp.Conn
	seat      seats.Seat
	starting  bool
	stopping  bool
	crashed   bool
	startedAt time.Time
	lastEvent time.Time
	lastErr   string
	cur       *turn
	agentInfo json.RawMessage
	replaced  chan string

	mcpToken string     // bearer the agent presents to this host's MCP proxy
	mcpTools seatsTools // the Surface tools this session is granted
	notice   bool       // send the Surface guidance in the next prompt (resumed, grant changed)
	lastCost *float64   // the session's cumulative cost after its last turn (usage_update)
}

func newSession(h *Host, rec Record) *session {
	return &session{h: h, rec: rec, replaced: make(chan string, 4)}
}

func (s *session) record() Record { s.mu.Lock(); defer s.mu.Unlock(); return s.rec }

func (s *session) update(fn func(r *Record)) {
	s.mu.Lock()
	fn(&s.rec)
	s.mu.Unlock()
	s.h.persist()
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
	st := Status{Record: s.rec, LastError: s.lastErr, Agent: s.agentInfo}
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
		case time.Since(maxTime(s.lastEvent, s.cur.started)) > StallAfter:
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
			if t != nil {
				t.observeUpdate(m.Params)
				t.feedLine(raw)
			}
		case "session/request_permission":
			if t != nil && m.HasID() {
				t.addPerm(m)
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
func (s *session) ensureRunning() error {
	s.startMu.Lock()
	defer s.startMu.Unlock()
	s.mu.Lock()
	if s.conn != nil {
		s.mu.Unlock()
		return nil
	}
	if s.rec.Archived {
		s.mu.Unlock()
		return errors.New("session is archived")
	}
	s.starting, s.crashed, s.lastErr = true, false, ""
	rec := s.rec
	s.mu.Unlock()

	err := s.start(rec)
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

func (s *session) start(rec Record) error {
	seat, ok := s.h.seat(rec.Seat)
	if !ok {
		return fmt.Errorf("seat %s not found under %s", rec.Seat, s.h.cfg.BootRoot)
	}
	if seat.Err != "" {
		return fmt.Errorf("seat %s: %s", seat.Seat, seat.Err)
	}
	cmd, ok := s.h.cfg.Adapters[seat.ACP.Adapter]
	if !ok || len(cmd) == 0 {
		return fmt.Errorf("no adapter configured for %q", seat.ACP.Adapter)
	}
	env, err := seat.Environ(os.Environ())
	if err != nil {
		return err
	}
	if s.h.cfg.SurfaceMCP != "" {
		env = withDefaultEnv(env, "MCP_TOOL_TIMEOUT", SurfaceToolTimeout)
	}
	mcp, err := seat.MCPServers()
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

	c, err := acp.Start(acp.Spec{Command: cmd, Dir: seat.Dir, Env: env, Stderr: logf}, nil)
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
	}
	if _, err := c.Call(ctx, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{"fs": map[string]any{"readTextFile": false, "writeTextFile": false}, "terminal": false},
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
	params := map[string]any{"cwd": seat.Dir, "mcpServers": servers}
	if token != "" {
		params["systemPrompt"] = map[string]any{"mode": "append", "content": []map[string]any{{"type": "text", "text": guidanceText(tools)}}}
	}
	if seat.ACP.Adapter == "claude" {
		params["_meta"] = map[string]any{"claudeCode": map[string]any{"options": map[string]any{"strictMcpConfig": seat.StrictMCP}}}
	}
	var sess struct {
		SessionID string `json:"sessionId"`
		Modes     *struct {
			Current string `json:"currentModeId"`
		} `json:"modes"`
	}
	resumed, replaced, cont := false, false, rec.Continue
	if rec.NativeRef != "" {
		rp := map[string]any{"sessionId": rec.NativeRef}
		for k, v := range params {
			rp[k] = v
		}
		if _, err := c.Call(ctx, "session/resume", rp, &sess); err != nil {
			s.h.log.Warn("resume failed; starting a fresh ACP session", "session", rec.ID, "err", err)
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
	if seat.Effort != "" {
		if _, err := c.Call(ctx, "session/set_config_option", map[string]any{"sessionId": sess.SessionID, "configId": "effort", "value": seat.Effort}, nil); err != nil {
			s.h.log.Warn("set effort failed", "session", rec.ID, "err", err)
		}
	}
	if pm := seat.PermissionMode; pm != "" && (sess.Modes == nil || sess.Modes.Current != pm) {
		if _, err := c.Call(ctx, "session/set_mode", map[string]any{"sessionId": sess.SessionID, "modeId": pm}, nil); err != nil {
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
	s.rec.NativeRef, s.rec.Continue = sess.SessionID, cont
	conv := s.rec.ConversationID
	s.mu.Unlock()
	s.h.persist()
	s.h.log.Info("session running", "session", rec.ID, "acp_session", sess.SessionID, "resumed", resumed, "pid", c.PID())
	if replaced && conv != "" {
		select {
		case s.replaced <- conv:
		default:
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
	if !s.stopping {
		s.crashed = true
		if err := c.Err(); err != nil {
			s.lastErr = err.Error()
		}
	}
	s.mu.Unlock()
	s.h.log.Info("agent exited", "session", s.rec.ID, "err", c.Err())
}

// stop ends the agent process. The ACP session stays resumable.
func (s *session) stop() {
	s.startMu.Lock()
	defer s.startMu.Unlock()
	s.mu.Lock()
	c := s.conn
	s.stopping = true
	s.mu.Unlock()
	if c != nil {
		c.Close(5 * time.Second)
	}
	s.mu.Lock()
	s.stopping, s.crashed = false, false
	if s.conn == c {
		s.conn = nil
	}
	s.mu.Unlock()
}

// --- chat.Runner ---

// Start implements chat.Runner.
func (s *session) Start(_ context.Context, tn chat.Turn) (chat.Run, error) {
	if err := s.ensureRunning(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.cur != nil {
		s.mu.Unlock()
		return nil, chat.ErrBusy
	}
	c, seat, sid := s.conn, s.seat, s.rec.NativeRef
	cont := s.rec.Continue
	if c == nil {
		s.mu.Unlock()
		return nil, errors.New("agent is not running")
	}
	t := newTurn(s, c, sid, tn.RunID, "claude-agent-acp", seat.Model)
	t.prevCost = s.lastCost
	notice, tools := s.notice, s.mcpTools
	s.notice = false
	s.cur = t
	if s.rec.Title == "" {
		s.rec.Title = title(tn.Text)
	}
	s.rec.Continue = false
	s.mu.Unlock()
	s.h.persist()

	prompt := promptBlocks(seat, tn, cont)
	if notice {
		prompt = append([]any{map[string]any{"type": "text", "text": "[seat-host] Your chat gained tools since this session started. " + guidanceText(tools)}}, prompt...)
	}
	_, ch, err := c.Send("session/prompt", map[string]any{"sessionId": sid, "prompt": prompt})
	if err != nil {
		s.mu.Lock()
		s.cur = nil
		s.mu.Unlock()
		return nil, err
	}
	go func() {
		r, ok := <-ch
		if ok {
			t.finishWith(r)
		} else {
			t.fail(fmt.Errorf("agent exited during the turn: %v", c.Err()))
		}
		s.mu.Lock()
		if s.cur == t {
			s.cur = nil
		}
		if c := t.cumulativeCost(); c != nil {
			s.lastCost = c
		}
		rec := s.rec
		s.mu.Unlock()
		s.h.writeRun(rec, seat, s.agentInfoCopy(), t)
	}()
	return t, nil
}

func (s *session) agentInfoCopy() json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.agentInfo
}

// Info implements chat.Runner.
func (s *session) Info(context.Context, string) (chat.Info, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return chat.Info{Deltas: true, Approvals: true, RunnerRef: s.rec.NativeRef}, nil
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

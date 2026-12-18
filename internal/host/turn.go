package host

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"strings"
	"sync"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
	acpdec "github.com/hollis-labs/libs/ui/ui-go/chatstream/adapter/acp"

	"github.com/hollis-skunkworks/tether/internal/acp"
)

// permReq is a session/request_permission the agent is waiting on.
type permReq struct {
	id     json.RawMessage
	params json.RawMessage
}

type toolRec struct {
	ID     string `json:"id"`
	Name   string `json:"name,omitempty"` // the tool's own name (Claude: _meta.claudeCode.toolName)
	Title  string `json:"title,omitempty"`
	Kind   string `json:"kind,omitempty"`
	Status string `json:"status,omitempty"`
	start  time.Time
	Millis int64 `json:"duration_ms,omitempty"`
}

type approvalRec struct {
	Tool     string `json:"tool,omitempty"`
	Decision string `json:"decision"`
	WaitMS   int64  `json:"wait_ms"`
	asked    time.Time
}

// turn is one session/prompt in flight. It is the chat.Run the Service pumps.
type turn struct {
	s     *session
	runID string
	conn  *acp.Conn
	sid   string // ACP session id

	decMu sync.Mutex
	dec   chatstream.Decoder

	mu       sync.Mutex
	cond     *sync.Cond
	q        []chatstream.Event
	ended    bool
	consumed bool
	// eventsDone is closed when the chat service has taken the terminal event (Events returned),
	// so a generation change announced after it cannot abort a run the service has not ended.
	eventsDone chan struct{}
	perms      map[string]permReq

	// telemetry
	started          time.Time
	firstToken       time.Time
	outcome          string
	stopReason       string
	errMsg           string
	usage            json.RawMessage // prompt result usage (adapter's own counts)
	quota            json.RawMessage // prompt result _meta.quota
	usageUpd         json.RawMessage // last usage_update
	tools            map[string]*toolRec
	toolOrder        []string
	approvals        []*approvalRec
	cancelled        bool
	stallWarned      bool
	stallCancelledAt time.Time

	prevCost *float64 // the session's cumulative cost before this turn, when known

	partKinds map[string]string
	streamed  map[string]bool

	// An agent-started run (agentturn.go): agentTask is the async task that stands for it ("" when
	// none, and agentIdle then ends it).
	agentStarted bool
	agentTask    string
	agentIdle    *time.Timer

	// turnID is the turn's id in the host's turn ledger; acked is set by the agent's first update.
	turnID string
	acked  bool
	// lost: the agent exited while the turn was in flight; whether it ran is unknown.
	lost bool
}

func newTurn(s *session, conn *acp.Conn, sid, runID, provider, model string) *turn {
	t := &turn{
		s: s, runID: runID, conn: conn, sid: sid,
		dec:       acpdec.New().NewDecoder(chatstream.DecodeOptions{RunID: runID, Provider: provider, Model: model}),
		perms:     map[string]permReq{},
		tools:     map[string]*toolRec{},
		started:   time.Now(),
		partKinds: map[string]string{}, streamed: map[string]bool{},
	}
	t.cond = sync.NewCond(&t.mu)
	t.eventsDone = make(chan struct{})
	return t
}

func isTerminal(v chatstream.Verb) bool {
	return v == chatstream.VerbRunFinish || v == chatstream.VerbRunError || v == chatstream.VerbRunAbort
}

func (t *turn) push(evs []chatstream.Event) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, ev := range evs {
		if t.ended {
			return
		}
		if ev.Verb == chatstream.VerbRaw {
			continue // upstream frames the UI does not render; the log stays small
		}
		ev = t.normalize(ev)
		t.q = append(t.q, ev)
		if isTerminal(ev.Verb) {
			t.ended = true
			t.outcome = string(ev.Verb)
			if ev.Message != "" {
				t.errMsg = ev.Message
			}
		}
	}
	t.cond.Broadcast()
}

// normalize fills what the agent/chat contract wants and the ACP decoder
// leaves out: a final on a tool_call that never streamed arguments, and the
// text of a tool_result. Called with t.mu held.
func (t *turn) normalize(ev chatstream.Event) chatstream.Event {
	switch ev.Verb {
	case chatstream.VerbApprovalRequest:
		ev = t.approvalDescriptor(ev)
	case chatstream.VerbPartStart:
		t.partKinds[ev.PartID] = ev.Kind
	case chatstream.VerbPartDelta:
		t.streamed[ev.PartID] = true
	case chatstream.VerbPartEnd:
		switch chatstream.PartKind(t.partKinds[ev.PartID]) {
		case chatstream.PartToolCall:
			if len(ev.Final) == 0 && !t.streamed[ev.PartID] {
				ev.Final = json.RawMessage(`{}`)
			}
		case chatstream.PartToolResult:
			var f map[string]json.RawMessage
			if json.Unmarshal(ev.Final, &f) != nil || f == nil {
				f = map[string]json.RawMessage{}
			}
			if _, ok := f["text"]; !ok {
				f["text"], _ = json.Marshal(toolText(f["content"]))
				ev.Final, _ = json.Marshal(f)
			}
		}
	}
	return ev
}

// toolText flattens ACP tool call content to text.
func toolText(raw json.RawMessage) string {
	var items []struct {
		Type    string `json:"type"`
		Content struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Path string `json:"path"`
	}
	if json.Unmarshal(raw, &items) != nil {
		return ""
	}
	var parts []string
	for _, it := range items {
		switch {
		case it.Content.Text != "":
			parts = append(parts, it.Content.Text)
		case it.Type == "diff" && it.Path != "":
			parts = append(parts, "edited "+it.Path)
		}
	}
	return strings.Join(parts, "\n")
}

// feedLine decodes one agent line that belongs to this turn.
func (t *turn) feedLine(raw []byte) {
	t.decMu.Lock()
	evs, err := t.dec.Decode(chatstream.Frame{Data: raw})
	t.decMu.Unlock()
	if err == nil {
		t.push(evs)
	}
}

// observeUpdate keeps what telemetry needs from a session/update.
func (t *turn) observeUpdate(params json.RawMessage) {
	var p struct {
		Update struct {
			Kind       string          `json:"sessionUpdate"`
			ToolCallID string          `json:"toolCallId"`
			Title      string          `json:"title"`
			ToolKind   string          `json:"kind"`
			Status     string          `json:"status"`
			Content    json.RawMessage `json:"content"`
			Meta       struct {
				ClaudeCode struct {
					ToolName string `json:"toolName"`
				} `json:"claudeCode"`
			} `json:"_meta"`
		} `json:"update"`
	}
	if json.Unmarshal(params, &p) != nil {
		return
	}
	u := p.Update
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	switch u.Kind {
	case "agent_message_chunk", "agent_thought_chunk":
		if t.firstToken.IsZero() {
			t.firstToken = now
		}
	case "tool_call", "tool_call_update":
		r := t.tools[u.ToolCallID]
		if r == nil {
			r = &toolRec{ID: u.ToolCallID, start: now}
			t.tools[u.ToolCallID] = r
			t.toolOrder = append(t.toolOrder, u.ToolCallID)
		}
		if u.Title != "" {
			r.Title = u.Title
		}
		if n := u.Meta.ClaudeCode.ToolName; n != "" {
			r.Name = n
		}
		if u.ToolKind != "" {
			r.Kind = u.ToolKind
		}
		if u.Status != "" {
			r.Status = u.Status
			if u.Status == "completed" || u.Status == "failed" {
				r.Millis = now.Sub(r.start).Milliseconds()
			}
		}
	case "usage_update":
		var w struct {
			Update json.RawMessage `json:"update"`
		}
		if json.Unmarshal(params, &w) == nil {
			t.usageUpd = usageContext(w.Update)
		}
	}
}

func approvalKey(id json.RawMessage) string {
	var s string
	if json.Unmarshal(id, &s) == nil {
		return s
	}
	return string(id)
}

func (t *turn) addPerm(m *acp.Message) {
	var p struct {
		ToolCall struct {
			Title string `json:"title"`
		} `json:"toolCall"`
	}
	_ = json.Unmarshal(m.Params, &p)
	t.mu.Lock()
	t.perms[approvalKey(m.ID)] = permReq{id: m.ID, params: m.Params}
	t.approvals = append(t.approvals, &approvalRec{Tool: p.ToolCall.Title, Decision: "pending", asked: time.Now()})
	t.mu.Unlock()
}

func (t *turn) pendingPerms() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.perms)
}

// finishWith handles the session/prompt response: the terminal event, with a
// usage event (the adapter's counts, which are cache-exclusive) before it.
func (t *turn) finishWith(r acp.Response) {
	var res struct {
		StopReason string          `json:"stopReason"`
		Usage      json.RawMessage `json:"usage"`
		Meta       struct {
			Quota json.RawMessage `json:"quota"`
		} `json:"_meta"`
	}
	if r.Msg.Result != nil {
		_ = json.Unmarshal(r.Msg.Result, &res)
	}
	t.mu.Lock()
	t.stopReason, t.usage, t.quota = res.StopReason, res.Usage, res.Meta.Quota
	t.mu.Unlock()

	t.decMu.Lock()
	evs, err := t.dec.Decode(chatstream.Frame{Data: r.Raw})
	t.decMu.Unlock()
	if err != nil {
		t.fail(err)
		return
	}
	if u, ok := exclusiveUsage(res.Usage); ok {
		for i, ev := range evs {
			if isTerminal(ev.Verb) {
				ue := chatstream.Event{V: ev.V, RunID: ev.RunID, Time: ev.Time, Verb: chatstream.VerbUsage, Usage: &u}
				evs = append(evs[:i], append([]chatstream.Event{ue}, evs[i:]...)...)
				break
			}
		}
	}
	t.push(evs)
	t.mu.Lock()
	ended := t.ended
	t.mu.Unlock()
	if !ended { // a response without a stopReason: close it out
		t.fail(errors.New("seat-host: prompt answered without a stopReason"))
	}
}

// cumulativeCost is the session's cumulative cost from the turn's last usage_update.
func (t *turn) cumulativeCost() *float64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	var u struct {
		Cost *struct {
			Amount float64 `json:"amount"`
		} `json:"cost"`
	}
	if len(t.usageUpd) == 0 || json.Unmarshal(t.usageUpd, &u) != nil || u.Cost == nil {
		return nil
	}
	a := u.Cost.Amount
	return &a
}

// exclusiveUsage reads claude-agent-acp's usage: inputTokens excludes cache.
func exclusiveUsage(raw json.RawMessage) (chatstream.Usage, bool) {
	var u struct {
		Input      *int `json:"inputTokens"`
		Output     *int `json:"outputTokens"`
		CacheRead  int  `json:"cachedReadTokens"`
		CacheWrite int  `json:"cachedWriteTokens"`
		Thought    int  `json:"thoughtTokens"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &u) != nil || u.Input == nil || u.Output == nil {
		return chatstream.Usage{}, false
	}
	return chatstream.Usage{Scope: chatstream.UsageFinal, UncachedInput: *u.Input, CacheRead: u.CacheRead,
		CacheWrite: u.CacheWrite, Output: *u.Output, Reasoning: u.Thought}, true
}

// fail ends the turn because the agent connection broke.
func (t *turn) fail(cause error) {
	t.decMu.Lock()
	evs := t.dec.Close(cause)
	t.decMu.Unlock()
	t.push(evs)
	t.mu.Lock()
	if !t.ended { // the decoder had already terminated: force a terminal
		t.mu.Unlock()
		t.push([]chatstream.Event{{V: chatstream.SchemaVersion, RunID: t.runID, Time: time.Now(), Verb: chatstream.VerbRunError,
			Code: "agent_exited", Message: cause.Error()}})
		return
	}
	if t.errMsg == "" && cause != nil {
		t.errMsg = cause.Error()
	}
	t.mu.Unlock()
}

// Events implements chat.Run.
func (t *turn) Events() iter.Seq2[chatstream.Event, error] {
	return func(yield func(chatstream.Event, error) bool) {
		t.mu.Lock()
		if t.consumed {
			t.mu.Unlock()
			return
		}
		t.consumed = true
		t.mu.Unlock()
		defer close(t.eventsDone)
		for {
			t.mu.Lock()
			for len(t.q) == 0 && !t.ended {
				t.cond.Wait()
			}
			if len(t.q) == 0 {
				t.mu.Unlock()
				return
			}
			ev := t.q[0]
			t.q = t.q[1:]
			t.mu.Unlock()
			if !yield(ev, nil) || isTerminal(ev.Verb) {
				return
			}
		}
	}
}

// Cancel implements chat.Run: session/cancel, and every pending permission
// answered "cancelled" as ACP requires.
func (t *turn) Cancel() {
	if t.s != nil && t.s.h.detaching.Load() && t.conn.Shimmed() {
		// The host is restarting: end the run here, not in the agent. Its reply is picked up
		// after the restart, as a run of its own.
		t.fail(errors.New("the seat host restarted; the agent's reply follows"))
		return
	}
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	t.cancelled = true
	perms := t.perms
	t.perms = map[string]permReq{}
	t.mu.Unlock()
	for _, p := range perms {
		_ = t.conn.Respond(p.id, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}})
	}
	_ = t.conn.Notify("session/cancel", map[string]any{"sessionId": t.sid})
}

// wasCancelled reports whether Stop (or the stall watchdog) cancelled this turn.
func (t *turn) wasCancelled() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cancelled
}

// Answer implements chat.Run: pick the offered option matching the decision.
func (t *turn) Answer(_ context.Context, approvalID string, d chat.Decision) error {
	t.mu.Lock()
	p, ok := t.perms[approvalID]
	if !ok {
		t.mu.Unlock()
		return chat.ErrNotFound
	}
	delete(t.perms, approvalID)
	for _, a := range t.approvals {
		if a.Decision == "pending" {
			a.WaitMS = time.Since(a.asked).Milliseconds()
			a.Decision = map[bool]string{true: "allow", false: "deny"}[d.Allow]
			if d.Reason != "" {
				a.Decision = d.Reason
			}
			break
		}
	}
	t.mu.Unlock()
	var params struct {
		Options []struct {
			ID   string `json:"optionId"`
			Kind string `json:"kind"`
		} `json:"options"`
	}
	_ = json.Unmarshal(p.params, &params)
	want := []string{"reject_once", "reject_always"}
	if d.Allow {
		want = []string{"allow_once", "allow_always"}
		if d.Scope == chat.ScopeConversation {
			want = []string{"allow_always", "allow_once"}
		}
	}
	for _, k := range want {
		for _, o := range params.Options {
			if o.Kind == k {
				return t.conn.Respond(p.id, map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": o.ID}})
			}
		}
	}
	return t.conn.Respond(p.id, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}})
}

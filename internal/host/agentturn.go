package host

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/acp"
)

// Busy on the chat wire (decision tesseract:01M8PPBY1J1CZN4VN3HBVYQ1SM). The host declares the
// Claude adapter's AIR capabilities backgroundSubagents and asyncTasks, so a prompt ends at the
// agent's reply even while work it started runs on, and that work is reported (measured on
// claude-agent-acp v0.113.0: spike-busy-acp/REPORT.md in the Seat Host Lead's workspace):
//
//   - A turn the agent starts by itself (after a background command or subagent reports back) is
//     an async task of taskType "turn": the host publishes it as a run of its own (Observe), with
//     meta origin "runner", auto and cause, and ends it when that task ends.
//   - A background subagent's own traffic (tool calls tagged parentToolUseId) arriving with no
//     turn open does not open a run: it is the agent's background work, not a turn.
//   - Other async tasks (shell, workflow, monitor) are the background line: activity
//     "agent.background" {tasks: [{id, label, kind, state}]}, replace semantics, [] when none.
//   - Send now is ACP _session/steering (Steer below).

// clientMeta is the initialize clientCapabilities._meta the host declares.
var clientMeta = map[string]any{"jetbrains": map[string]any{"air": map[string]any{
	"version": 1, "capabilities": []string{"backgroundSubagents", "asyncTasks"},
}}}

// ActivityBackground is the conversation-level activity that lists the agent's background tasks.
const ActivityBackground = "agent.background"

// agentTurnIdle ends an agent-started run that has no task to end it (one a permission request
// or unmarked output opened) once nothing for it has arrived for this long and no approval waits.
var agentTurnIdle = 10 * time.Second

// sessionUpdate is the part of a session/update the busy logic reads.
type sessionUpdate struct {
	Kind        string `json:"sessionUpdate"`
	AsyncTaskID string `json:"asyncTaskId"`
	TaskType    string `json:"taskType"`
	Name        string `json:"name"`
	Description string `json:"description"`
	State       string `json:"state"`
	Meta        struct {
		ClaudeCode struct {
			ParentToolUseID string `json:"parentToolUseId"`
		} `json:"claudeCode"`
		Origin *struct {
			Kind string `json:"kind"`
		} `json:"_claude/origin"`
	} `json:"_meta"`
}

func readUpdate(params json.RawMessage) (sessionUpdate, bool) {
	var p struct {
		Update sessionUpdate `json:"update"`
	}
	if json.Unmarshal(params, &p) != nil {
		return sessionUpdate{}, false
	}
	return p.Update, true
}

// finished reports whether an async task state is terminal.
func finished(state string) bool {
	return state == "completed" || state == "failed" || state == "stopped"
}

// bgTask is one live background task of the agent.
type bgTask struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	Kind  string `json:"kind"`
	State string `json:"state"`
}

// agentTurnFor returns the turn an update with no turn in flight belongs to: a new agent-started
// run when the update starts or carries the agent's own work, nil when it is background traffic.
// Called on the reader goroutine with no lock held.
func (s *session) agentTurnFor(c *acp.Conn, u sessionUpdate) *turn {
	switch {
	case u.Kind == "async_task_spawned" && u.TaskType == "turn":
		return s.openAgentTurn(c, u.AsyncTaskID, u.Description)
	case u.Meta.ClaudeCode.ParentToolUseID != "":
		return nil // a background subagent at work: not a turn
	case u.Kind == "agent_message_chunk", u.Kind == "agent_thought_chunk", u.Kind == "tool_call":
		return s.openAgentTurn(c, "", "") // output with no marker (an agent initialized without asyncTasks)
	}
	return nil // usage, commands, modes, task bookkeeping: nothing to show as a run
}

// openAgentTurn makes a run of a turn the agent started by itself and hands it to the chat
// Service. task is the async task that stands for it ("" when none: it ends when idle).
func (s *session) openAgentTurn(c *acp.Conn, task, cause string) *turn {
	s.mu.Lock()
	if s.cur != nil {
		t := s.cur
		s.mu.Unlock()
		return t
	}
	conv := s.rec.ConversationID
	if s.h.svc == nil || conv == "" || c == nil || c != s.conn {
		s.mu.Unlock()
		return nil
	}
	seat := s.seat
	t := newTurn(s, c, s.rec.NativeRef, "run_agent_"+newToken()[:16], profileFor(seat.ACP.Adapter).Provider, seat.Model)
	t.agentTask, t.agentStarted = task, true
	t.prevCost = s.lastCost
	s.cur = t
	s.mu.Unlock()

	auto := "The agent started this turn itself"
	if cause != "" {
		auto += ": " + cause
	}
	m := map[string]any{"auto": auto, "started_by": "agent"}
	if cause != "" {
		m["cause"] = cause
	}
	meta, _ := json.Marshal(m)
	go func() {
		if err := s.h.svc.Observe(context.Background(), conv, chat.Turn{Meta: meta}, t); err != nil {
			s.h.log.Warn("could not publish a turn the agent started", "session", s.record().ID, "err", err)
			t.fail(err)
		}
	}()
	if task == "" {
		t.touchAgent()
	}
	return t
}

// touchAgent (re)arms the idle end of an agent-started run that no task ends.
func (t *turn) touchAgent() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.agentStarted || t.agentTask != "" || t.ended {
		return
	}
	if t.agentIdle != nil {
		t.agentIdle.Stop()
	}
	t.agentIdle = time.AfterFunc(agentTurnIdle, func() {
		if t.pendingPerms() > 0 {
			t.touchAgent()
			return
		}
		t.s.endAgentTurn(t, "end_turn")
	})
}

// afterUpdate ends an agent-started run when the task that stands for it ends, and keeps an
// unmarked one alive while its own work arrives.
func (t *turn) afterUpdate(u sessionUpdate) {
	if !t.agentStarted {
		return
	}
	switch {
	case t.agentTask != "" && u.Kind == "async_task_state_update" && u.AsyncTaskID == t.agentTask && finished(u.State):
		reason := "end_turn"
		if u.State == "stopped" {
			reason = "cancelled"
		}
		t.s.endAgentTurn(t, reason)
	case t.agentTask == "" && u.Kind == "usage_update" && u.Meta.Origin != nil && u.Meta.Origin.Kind == "task-notification":
		t.s.endAgentTurn(t, "end_turn") // the closing mark of an unmarked follow-up
	case t.agentTask == "" && u.Meta.ClaudeCode.ParentToolUseID == "":
		t.touchAgent()
	}
}

// endAgentTurn ends an agent-started run as a prompt response would.
func (s *session) endAgentTurn(t *turn, stopReason string) {
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	if t.agentIdle != nil {
		t.agentIdle.Stop()
	}
	t.mu.Unlock()
	raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 0, "result": map[string]any{"stopReason": stopReason}})
	var msg acp.Message
	_ = json.Unmarshal(raw, &msg)
	t.finishWith(acp.Response{Msg: &msg, Raw: raw})
	s.mu.Lock()
	seat := s.seat
	s.mu.Unlock()
	s.turnDone(t, t.conn, seat)
}

// trackBackground keeps the session's background tasks from async task updates and publishes
// the list when it changes. Turns are not background tasks: they are runs.
func (s *session) trackBackground(u sessionUpdate) {
	if u.AsyncTaskID == "" || u.TaskType == "turn" || strings.HasPrefix(u.AsyncTaskID, "autonomous-turn-") {
		return
	}
	s.mu.Lock()
	changed := false
	switch u.Kind {
	case "async_task_spawned":
		if _, ok := s.bgIndex(u.AsyncTaskID); !ok {
			label := u.Name
			if label == "" {
				label = u.Description
			}
			s.bg = append(s.bg, bgTask{ID: u.AsyncTaskID, Label: label, Kind: u.TaskType, State: "running"})
			changed = true
		}
	case "async_task_state_update":
		if i, ok := s.bgIndex(u.AsyncTaskID); ok {
			if finished(u.State) {
				s.bg = append(s.bg[:i], s.bg[i+1:]...)
				changed = true
			} else if u.State != "" && s.bg[i].State != u.State {
				s.bg[i].State = u.State
				changed = true
			}
		}
	}
	s.mu.Unlock()
	if changed {
		s.publishBackground()
	}
}

func (s *session) bgIndex(id string) (int, bool) {
	for i, b := range s.bg {
		if b.ID == id {
			return i, true
		}
	}
	return 0, false
}

// clearBackground forgets the background tasks (the agent process ended) and publishes [].
func (s *session) clearBackground() {
	s.mu.Lock()
	had := len(s.bg) > 0
	s.bg = nil
	s.mu.Unlock()
	if had {
		s.publishBackground()
	}
}

// publishBackground publishes the current list off the reader goroutine. Publishes are
// serialized and each sends the list as it is then, skipping a version already sent, so the
// stream never shows an older list after a newer one.
func (s *session) publishBackground() {
	s.mu.Lock()
	s.bgVer++
	s.mu.Unlock()
	if s.h.svc == nil {
		return
	}
	go func() {
		s.bgPub.Lock()
		defer s.bgPub.Unlock()
		s.mu.Lock()
		conv, ver := s.rec.ConversationID, s.bgVer
		tasks := append([]bgTask{}, s.bg...)
		sent := s.bgSent
		s.mu.Unlock()
		if conv == "" || ver <= sent {
			return
		}
		if err := s.h.svc.Notify(context.Background(), conv, ActivityBackground, map[string]any{"tasks": tasks}); err != nil {
			s.h.log.Warn("could not publish background tasks", "session", s.record().ID, "err", err)
			return
		}
		s.mu.Lock()
		s.bgSent = ver
		s.mu.Unlock()
	}()
}

// Steer implements chat.Steerer: the owner's message goes into the running turn through ACP
// _session/steering, without stopping it. With promptRequired the adapter never starts a turn
// itself: "no running turn" is false, and the chat Service submits the text as a new turn (which
// waits like any other). An agent that did not advertise steering is chat.ErrSteerUnsupported
// (/chat/v1 409 steer_unsupported), never a silent new turn.
func (t *turn) Steer(ctx context.Context, text string) (bool, error) {
	if !t.s.canSteer() {
		return false, fmt.Errorf("%w: the agent did not advertise ACP steering", chat.ErrSteerUnsupported)
	}
	var res struct {
		Outcome string `json:"outcome"`
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err := t.conn.Call(ctx, "_session/steering", map[string]any{
		"sessionId": t.sid,
		"prompt":    []any{map[string]any{"type": "text", "text": text}},
		"_meta":     map[string]any{"steering": map[string]any{"idleBehavior": "promptRequired"}},
	}, &res)
	if err != nil {
		return false, err
	}
	switch res.Outcome {
	case "injected":
		return true, nil
	case "promptRequired":
		return false, nil
	}
	return false, fmt.Errorf("steering answered %q", res.Outcome)
}

// canSteer reports whether the running agent advertised ACP steering at initialize.
func (s *session) canSteer() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rec.Steering
}

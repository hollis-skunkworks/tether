package host

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/ui/ui-go/chatstream"
)

// Busy on the chat wire (handoff tesseract:01M8PPDKKRTSB42HHQX1QFSYE3). The fake agent plays what
// claude-agent-acp v0.113.0 did in the spike when the client declares backgroundSubagents and
// asyncTasks: the prompt ends at the reply, background work goes on, and a turn the agent starts
// by itself is an async task of taskType "turn".

// convWatch collects a conversation's events from the head.
type convWatch struct {
	t   *testing.T
	att string
	mu  sync.Mutex
	evs []chatstream.Event
}

func watchConv(t *testing.T, e *msgEnv, conv string) *convWatch {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	att, _, err := e.svc.Attach(ctx, conv, chat.RoleController, chat.StreamDeltas)
	if err != nil {
		t.Fatal(err)
	}
	st, err := e.svc.Events(ctx, conv, att.ID, chat.FromHead())
	if err != nil {
		t.Fatal(err)
	}
	w := &convWatch{t: t, att: att.ID}
	go func() {
		defer st.Close()
		for {
			ev, err := st.Next(ctx)
			if err != nil {
				return
			}
			w.mu.Lock()
			w.evs = append(w.evs, ev)
			w.mu.Unlock()
		}
	}()
	return w
}

func (w *convWatch) events() []chatstream.Event {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]chatstream.Event(nil), w.evs...)
}

// wait returns the first event matching f, failing after a while.
func (w *convWatch) wait(what string, f func(chatstream.Event) bool) chatstream.Event {
	w.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, ev := range w.events() {
			if f(ev) {
				return ev
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	w.t.Fatalf("no %s in %d events", what, len(w.events()))
	return chatstream.Event{}
}

// run returns the events of one run.
func (w *convWatch) run(id string) []chatstream.Event {
	var out []chatstream.Event
	for _, ev := range w.events() {
		if ev.RunID == id {
			out = append(out, ev)
		}
	}
	return out
}

func runText(evs []chatstream.Event) string {
	var b strings.Builder
	for _, ev := range evs {
		if ev.Verb == chatstream.VerbPartDelta {
			b.WriteString(ev.Text)
		}
	}
	return b.String()
}

func finishOf(id string) func(chatstream.Event) bool {
	return func(ev chatstream.Event) bool { return ev.RunID == id && ev.IsTerminal() }
}

var busySessionID string

func busySession(t *testing.T) (*msgEnv, string, *convWatch) {
	t.Helper()
	e := newMsgEnv(t, "", "", false)
	st, err := e.h.OpenSession(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	busySessionID = st.ID
	return e, st.ConversationID, watchConv(t, e, st.ConversationID)
}

// Checks 1 and 2: the run ends at the reply while a background subagent works; a new owner turn
// is accepted then; the subagent's own traffic opens no run; its follow-up is a run of its own,
// marked as started by the agent, with no user message.
func TestRunEndsAtReplyAndAgentTurnIsARun(t *testing.T) {
	e, conv, w := busySession(t)
	ctx := context.Background()
	first, err := e.svc.Submit(ctx, conv, chat.Turn{Text: "bg-subagent"})
	if err != nil {
		t.Fatal(err)
	}
	if fin := w.wait("first run's end", finishOf(first.RunID)); fin.Verb != chatstream.VerbRunFinish {
		t.Fatalf("first run ended with %s", fin.Verb)
	}
	second, err := e.svc.Submit(ctx, conv, chat.Turn{Text: "hello"})
	if err != nil {
		t.Fatalf("an owner turn while the background subagent works must be accepted: %v", err)
	}
	w.wait("second run's end", finishOf(second.RunID))
	start := w.wait("an agent-started run", func(ev chatstream.Event) bool {
		return ev.Verb == chatstream.VerbRunStart && ev.MetaString("origin") == chat.OriginRunner
	})
	if start.MetaString("cause") != "subagent finished" || start.MetaString("started_by") != "agent" {
		t.Fatalf("agent run.start meta = %v", start.Meta)
	}
	w.wait("the agent run's end", finishOf(start.RunID))
	agent := w.run(start.RunID)
	for _, ev := range agent {
		if ev.Verb == chatstream.VerbMessageStart && ev.Role == "user" {
			t.Fatal("an agent-started run has no user message")
		}
	}
	if got := runText(agent); got != "the subagent is done" {
		t.Fatalf("agent run text %q", got)
	}
	runs := map[string]bool{}
	for _, ev := range w.events() {
		if ev.Verb == chatstream.VerbRunStart {
			runs[ev.RunID] = true
		}
	}
	if len(runs) != 3 {
		t.Fatalf("%d runs; the subagent's own tool calls must not open one", len(runs))
	}
	if st := e.h.session(busySessionID).status(); st.State != StateIdle {
		t.Fatalf("session reads %s after the agent run", st.State)
	}
}

// Checks 3 and 6: after a background command ends, the agent's reaction is a run of its own; the
// background line carries the live tasks and ends with none.
func TestBackgroundCommandAndBackgroundLine(t *testing.T) {
	e, conv, w := busySession(t)
	first, err := e.svc.Submit(context.Background(), conv, chat.Turn{Text: "bg-shell"})
	if err != nil {
		t.Fatal(err)
	}
	w.wait("first run's end", finishOf(first.RunID))
	start := w.wait("the agent's reaction", func(ev chatstream.Event) bool {
		return ev.Verb == chatstream.VerbRunStart && ev.MetaString("origin") == chat.OriginRunner
	})
	if !strings.Contains(start.MetaString("cause"), "Run the build") {
		t.Fatalf("cause = %q", start.MetaString("cause"))
	}
	w.wait("the reaction's end", finishOf(start.RunID))
	if got := runText(w.run(start.RunID)); got != "the build passed" {
		t.Fatalf("reaction text %q", got)
	}
	empty := func(ev chatstream.Event) bool {
		return ev.Verb == chatstream.VerbActivity && ev.Kind == ActivityBackground && string(ev.Value) == `{"tasks":[]}`
	}
	w.wait("an empty background line", empty)
	var counts []int
	for _, ev := range w.events() {
		if ev.Verb == chatstream.VerbActivity && ev.Kind == ActivityBackground {
			if ev.RunID != "" {
				t.Fatalf("the background line belongs to no run: %s", ev.RunID)
			}
			var v struct {
				Tasks []bgTask `json:"tasks"`
			}
			_ = json.Unmarshal(ev.Value, &v)
			counts = append(counts, len(v.Tasks))
			for _, tk := range v.Tasks {
				if strings.HasPrefix(tk.ID, "autonomous-turn-") {
					t.Fatal("a turn is a run, not a background task")
				}
			}
		}
	}
	// Publishes are serialized and collapse to the latest list: it ends at none, has held both
	// tasks, and never repeats a list it just sent.
	two := false
	for i, n := range counts {
		two = two || n == 2
		if i > 0 && n == counts[i-1] && n != 1 {
			t.Fatalf("background line repeated: %v", counts)
		}
	}
	if len(counts) == 0 || counts[len(counts)-1] != 0 || !two {
		t.Fatalf("background line counts %v", counts)
	}
	// The host's run record of the agent-started run has an id of its own (seat-host e5a7c9a: a
	// pipeline keyed by run drops every decision of a second run that shares an empty id).
	eventually(t, func() bool { return len(hostRunIDs(t, e)) > 0 })
	seen := map[string]bool{}
	agent := 0
	for _, id := range hostRunIDs(t, e) {
		if id == "" || seen[id] {
			t.Fatalf("run records share or lack an id: %q in %v", id, hostRunIDs(t, e))
		}
		seen[id] = true
		if strings.HasPrefix(id, "run_agent_") && len(id) > len("run_agent_") {
			agent++
		}
	}
	if agent == 0 {
		t.Fatalf("agent-started run has no run_agent_ id: %v", hostRunIDs(t, e))
	}
}

// hostRunIDs are the run ids of every run record the host wrote under its telemetry directory.
func hostRunIDs(t *testing.T, e *msgEnv) []string {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(e.root, "telemetry", "*.jsonl"))
	var out []string
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			var r struct {
				RunID string `json:"run_id"`
			}
			if line != "" && json.Unmarshal([]byte(line), &r) == nil {
				out = append(out, r.RunID)
			}
		}
	}
	return out
}

// Check 4: an approval asked with no turn in flight reaches the queue in a run of its own and is
// answered, not cancelled.
func TestApprovalOutsideATurnReachesTheOwner(t *testing.T) {
	prev := agentTurnIdle
	agentTurnIdle = 300 * time.Millisecond
	t.Cleanup(func() { agentTurnIdle = prev })
	e, conv, w := busySession(t)
	ctx := context.Background()
	first, err := e.svc.Submit(ctx, conv, chat.Turn{Text: "bg-perm"})
	if err != nil {
		t.Fatal(err)
	}
	w.wait("first run's end", finishOf(first.RunID))
	ask := w.wait("an approval", func(ev chatstream.Event) bool { return ev.Verb == chatstream.VerbApprovalRequest })
	if ask.RunID == first.RunID {
		t.Fatal("the approval came after the first run ended; it must be in a run of its own")
	}
	if _, err := e.svc.AcquireLease(ctx, conv, w.att); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.AnswerApproval(ctx, conv, ask.ApprovalID, w.att, chat.Decision{Allow: true, Scope: chat.ScopeOnce}); err != nil {
		t.Fatalf("answer: %v", err)
	}
	if fin := w.wait("the approval run's end", finishOf(ask.RunID)); fin.Verb != chatstream.VerbRunFinish {
		t.Fatalf("approval run ended with %s", fin.Verb)
	}
	for _, ev := range w.run(ask.RunID) {
		if ev.Verb == chatstream.VerbActivity && ev.Kind == chat.ActivityApproval && !strings.Contains(string(ev.Value), `"allow"`) {
			t.Fatalf("approval resolved %s", ev.Value)
		}
	}
}

// Check 5: send now reaches the running turn, which takes it into account and is not aborted.
func TestSendNowReachesTheRunningTurn(t *testing.T) {
	e, conv, w := busySession(t)
	ctx := context.Background()
	if v, err := e.svc.Conversation(ctx, conv); err != nil || !v.Capabilities.Steer {
		t.Fatalf("capabilities %+v, %v: steer must be offered", v.Capabilities, err)
	}
	first, err := e.svc.Submit(ctx, conv, chat.Turn{Text: "hold-steer"})
	if err != nil {
		t.Fatal(err)
	}
	w.wait("the turn at work", func(ev chatstream.Event) bool { return ev.RunID == first.RunID && ev.Text == "working" })
	if _, err := e.svc.AcquireLease(ctx, conv, w.att); err != nil {
		t.Fatal(err)
	}
	rc, err := e.svc.SteerAs(ctx, conv, chat.Submission{Attachment: w.att, Text: "check the tests too"})
	if err != nil {
		t.Fatalf("steer: %v", err)
	}
	if rc.RunID != first.RunID {
		t.Fatalf("steered into %s, want the running %s", rc.RunID, first.RunID)
	}
	fin := w.wait("the turn's end", finishOf(first.RunID))
	if fin.Verb != chatstream.VerbRunFinish {
		t.Fatalf("the steered turn ended with %s", fin.Verb)
	}
	run := w.run(first.RunID)
	if got := runText(run); got != "working then: check the tests too" {
		t.Fatalf("turn text %q", got)
	}
	steered := false
	for _, ev := range run {
		steered = steered || (ev.Verb == chatstream.VerbActivity && ev.Kind == chat.ActivitySteer)
	}
	if !steered {
		t.Fatal("no chat.steer in the run")
	}
	// With no turn running, send now is an ordinary turn.
	rc2, err := e.svc.SteerAs(ctx, conv, chat.Submission{Attachment: w.att, Text: "hello"})
	if err != nil || rc2.RunID == first.RunID {
		t.Fatalf("send now with no run: %+v %v", rc2, err)
	}
	w.wait("the new run's end", finishOf(rc2.RunID))
}

// Check 8: an owner message during an agent-started run is refused like any run (the browser
// queues it) and goes through once that run ends.
func TestOwnerTurnDuringAgentRunWaits(t *testing.T) {
	prev := agentTurnIdle
	agentTurnIdle = 500 * time.Millisecond
	t.Cleanup(func() { agentTurnIdle = prev })
	e, conv, w := busySession(t)
	ctx := context.Background()
	first, err := e.svc.Submit(ctx, conv, chat.Turn{Text: "bg-perm"})
	if err != nil {
		t.Fatal(err)
	}
	w.wait("first run's end", finishOf(first.RunID))
	ask := w.wait("an approval", func(ev chatstream.Event) bool { return ev.Verb == chatstream.VerbApprovalRequest })
	if _, err := e.svc.Submit(ctx, conv, chat.Turn{Text: "hello"}); !errors.Is(err, chat.ErrBusy) {
		t.Fatalf("owner turn during an agent run: %v, want ErrBusy", err)
	}
	if _, err := e.svc.AcquireLease(ctx, conv, w.att); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.AnswerApproval(ctx, conv, ask.ApprovalID, w.att, chat.Decision{Allow: true, Scope: chat.ScopeOnce}); err != nil {
		t.Fatal(err)
	}
	w.wait("the agent run's end", finishOf(ask.RunID))
	eventually(t, func() bool {
		_, err := e.svc.Submit(ctx, conv, chat.Turn{Text: "hello"})
		return err == nil
	})
}

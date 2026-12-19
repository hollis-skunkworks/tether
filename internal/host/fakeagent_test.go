package host

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/shim"
)

// TestMain doubles as a fake ACP agent: the test binary re-executed with
// SEATHOST_FAKE_ACP=1 speaks just enough ACP v1 for the runner.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "-socket" { // the test binary as the shim
		os.Exit(shim.Main(os.Args[1:]))
	}
	if os.Getenv("SEATHOST_FAKE_ACP") == "1" {
		fakeAgent()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type fakeMsg struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
}

func fakeAgent() {
	var wmu sync.Mutex
	send := func(v any) {
		b, _ := json.Marshal(v)
		wmu.Lock()
		_, _ = fmt.Fprintf(os.Stdout, "%s\n", b)
		wmu.Unlock()
	}
	reply := func(id json.RawMessage, result any) {
		send(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	}
	update := func(sid string, u map[string]any) {
		send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": sid, "update": u}})
	}
	chunk := func(sid, text string) {
		update(sid, map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": text}})
	}
	usage := map[string]any{"inputTokens": 3, "outputTokens": 5, "cachedReadTokens": 100, "cachedWriteTokens": 7, "totalTokens": 115}

	cancels := make(chan struct{}, 4)
	steers := make(chan string) // unbuffered: a steer is taken only while a "hold-steer" turn waits
	var air string
	autonomous := func(sid, task, cause, text string) { // a turn the agent starts by itself (asyncTasks)
		update(sid, map[string]any{"sessionUpdate": "async_task_spawned", "asyncTaskId": task, "name": "Claude is working", "taskType": "turn", "description": cause})
		chunk(sid, text)
		update(sid, map[string]any{"sessionUpdate": "async_task_state_update", "asyncTaskId": task, "state": "completed"})
		update(sid, map[string]any{"sessionUpdate": "usage_update", "used": 10, "size": 1000, "cost": map[string]any{"amount": 0.01, "currency": "USD"},
			"_meta": map[string]any{"_claude/origin": map[string]any{"kind": "task-notification"}}})
	}
	perms := make(chan json.RawMessage, 4)
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<24)
	for in.Scan() {
		var m fakeMsg
		if json.Unmarshal(in.Bytes(), &m) != nil {
			continue
		}
		switch m.Method {
		case "initialize":
			// Like claude-agent-acp: steering is advertised to every client. This fake only takes
			// steers and reports background work when the client declared the AIR capabilities
			// the host relies on, so the busy tests also check that declaration.
			var ip struct {
				ClientCapabilities struct {
					Meta struct {
						JetBrains struct {
							Air struct {
								Capabilities []string `json:"capabilities"`
							} `json:"air"`
						} `json:"jetbrains"`
					} `json:"_meta"`
				} `json:"clientCapabilities"`
			}
			_ = json.Unmarshal(m.Params, &ip)
			air = strings.Join(ip.ClientCapabilities.Meta.JetBrains.Air.Capabilities, ",")
			reply(m.ID, map[string]any{"protocolVersion": 1, "agentInfo": map[string]any{"name": "fake-acp", "version": "0"},
				"agentCapabilities": map[string]any{"loadSession": true},
				"_meta":             map[string]any{"steering": map[string]any{"supported": strings.Contains(air, "asyncTasks") && os.Getenv("SEATHOST_FAKE_NO_STEER") == ""}}})
		case "_session/steering":
			var sp struct {
				Prompt []map[string]any `json:"prompt"`
			}
			_ = json.Unmarshal(m.Params, &sp)
			text := ""
			if len(sp.Prompt) > 0 {
				text, _ = sp.Prompt[0]["text"].(string)
			}
			select {
			case steers <- text:
				reply(m.ID, map[string]any{"outcome": "injected"})
			default:
				reply(m.ID, map[string]any{"outcome": "promptRequired", "reason": "noRunningTurn"})
			}
		case "session/new":
			if os.Getenv("SEATHOST_FAKE_MCP_PROBE") != "" {
				probeMCP(m.Params)
			}
			if f := os.Getenv("SEATHOST_FAKE_PARAMS"); f != "" {
				if fh, err := os.OpenFile(f, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
					_, _ = fh.Write(append(append([]byte(nil), m.Params...), '\n'))
					_ = fh.Close()
				}
			}
			reply(m.ID, map[string]any{"sessionId": "fake-1", "modes": map[string]any{"currentModeId": "default"}})
		case "session/resume":
			var p struct {
				SessionID string `json:"sessionId"`
			}
			_ = json.Unmarshal(m.Params, &p)
			if strings.HasPrefix(p.SessionID, "fake-") {
				reply(m.ID, map[string]any{})
			} else {
				send(map[string]any{"jsonrpc": "2.0", "id": m.ID, "error": map[string]any{"code": -32002, "message": "no such session"}})
			}
		case "session/set_config_option", "session/set_mode":
			var p struct{ ConfigID, Value, ModeID string }
			_ = json.Unmarshal(m.Params, &p)
			if f := os.Getenv("SEATHOST_FAKE_OPTIONS"); f != "" {
				if fh, err := os.OpenFile(f, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
					_, _ = fmt.Fprintf(fh, "%s%s=%s%s env=%s\n", os.Getenv("FAKE_PROVIDER"), p.ConfigID, p.Value, p.ModeID, os.Getenv("CLAUDE_ONLY"))
					_ = fh.Close()
				}
			}
			if strings.HasPrefix(p.Value, "refused") {
				send(map[string]any{"jsonrpc": "2.0", "id": m.ID, "error": map[string]any{"code": -32602, "message": "no such value"}})
				continue
			}
			reply(m.ID, map[string]any{})
		case "session/cancel":
			cancels <- struct{}{}
		case "session/prompt":
			var p struct {
				SessionID string           `json:"sessionId"`
				Prompt    []map[string]any `json:"prompt"`
			}
			_ = json.Unmarshal(m.Params, &p)
			text := ""
			if n := len(p.Prompt); n > 0 {
				text, _ = p.Prompt[n-1]["text"].(string)
			}
			id, sid := m.ID, p.SessionID
			go func() {
				switch {
				case strings.Contains(text, "#slow#"): // a peer message that keeps the recipient busy a while
					chunk(sid, "peer work")
					time.Sleep(1500 * time.Millisecond)
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
				case strings.Contains(text, "please-approve"): // peer text asking for something that needs the owner
					update(sid, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "Bash git push", "kind": "execute", "status": "pending",
						"_meta": map[string]any{"claudeCode": map[string]any{"toolName": "Bash"}}})
					send(map[string]any{"jsonrpc": "2.0", "id": 900, "method": "session/request_permission", "params": map[string]any{
						"sessionId": sid, "toolCall": map[string]any{"toolCallId": "t1", "title": "Bash git push"},
						"options": []map[string]any{{"optionId": "a1", "name": "Allow", "kind": "allow_once"}, {"optionId": "r1", "name": "Reject", "kind": "reject_once"}}}})
					<-perms
					chunk(sid, "answered")
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
				case strings.HasPrefix(text, "bg-shell"): // a background command; the agent reacts when it ends
					update(sid, map[string]any{"sessionUpdate": "async_task_spawned", "asyncTaskId": "b1", "name": "Run the build", "taskType": "shell", "description": "Run the build"})
					update(sid, map[string]any{"sessionUpdate": "async_task_spawned", "asyncTaskId": "b2", "name": "Watch the logs", "taskType": "monitor", "description": "Watch the logs"})
					chunk(sid, "launched")
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
					time.Sleep(600 * time.Millisecond)
					update(sid, map[string]any{"sessionUpdate": "async_task_state_update", "asyncTaskId": "b1", "state": "completed"})
					autonomous(sid, "autonomous-turn-1", "Background command \"Run the build\" completed (exit code 0)", "the build passed")
					time.Sleep(300 * time.Millisecond)
					update(sid, map[string]any{"sessionUpdate": "async_task_state_update", "asyncTaskId": "b2", "state": "stopped"})
				case strings.HasPrefix(text, "bg-subagent"): // a background subagent works after the reply
					chunk(sid, "started")
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
					time.Sleep(300 * time.Millisecond)
					update(sid, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "sub1", "title": "Bash", "kind": "execute", "status": "pending",
						"_meta": map[string]any{"claudeCode": map[string]any{"toolName": "Bash", "parentToolUseId": "toolu_agent"}}})
					update(sid, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "sub1", "status": "completed",
						"_meta": map[string]any{"claudeCode": map[string]any{"toolName": "Bash", "parentToolUseId": "toolu_agent"}}})
					time.Sleep(900 * time.Millisecond)
					autonomous(sid, "autonomous-turn-2", "subagent finished", "the subagent is done")
				case strings.HasPrefix(text, "bg-perm"): // after the reply, background work asks for permission
					chunk(sid, "started")
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
					time.Sleep(300 * time.Millisecond)
					update(sid, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t9", "title": "Bash git push", "kind": "execute", "status": "pending",
						"_meta": map[string]any{"claudeCode": map[string]any{"toolName": "Bash", "parentToolUseId": "toolu_agent"}}})
					send(map[string]any{"jsonrpc": "2.0", "id": 900, "method": "session/request_permission", "params": map[string]any{
						"sessionId": sid, "toolCall": map[string]any{"toolCallId": "t9", "title": "Bash git push"},
						"options": []map[string]any{{"optionId": "a1", "name": "Allow", "kind": "allow_once"}, {"optionId": "r1", "name": "Reject", "kind": "reject_once"}}}})
					<-perms
					update(sid, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t9", "status": "completed",
						"_meta": map[string]any{"claudeCode": map[string]any{"toolName": "Bash", "parentToolUseId": "toolu_agent"}}})
				case strings.HasPrefix(text, "hold-steer"): // works until a steer arrives, then answers it in the same turn
					chunk(sid, "working")
					select {
					case st := <-steers:
						chunk(sid, " then: "+st)
					case <-time.After(5 * time.Second):
						chunk(sid, " no steer")
					}
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
				case strings.HasPrefix(text, "die-midturn"): // the agent process dies while the turn runs
					chunk(sid, "half done")
					time.Sleep(100 * time.Millisecond)
					os.Exit(3)
				case strings.HasPrefix(text, "deaf"):
					chunk(sid, "working without cancellation support")
					select {}
				case strings.HasPrefix(text, "long"):
					chunk(sid, "working")
					<-cancels
					reply(id, map[string]any{"stopReason": "cancelled"})
				case strings.HasPrefix(text, "floor-"): // a Bash call: floor-<command> (see floor_test.go)
					cmd := strings.TrimPrefix(text, "floor-")
					update(sid, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "Bash", "kind": "execute", "status": "pending",
						"_meta": map[string]any{"claudeCode": map[string]any{"toolName": "Bash"}}})
					send(map[string]any{"jsonrpc": "2.0", "id": 900, "method": "session/request_permission", "params": map[string]any{
						"sessionId": sid, "toolCall": map[string]any{"toolCallId": "t1", "title": "Bash", "rawInput": map[string]any{"command": cmd}},
						"options": []map[string]any{{"optionId": "a1", "name": "Allow", "kind": "allow_once"}, {"optionId": "r1", "name": "Reject", "kind": "reject_once"}}}})
					<-perms
					chunk(sid, "answered")
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
				case strings.HasPrefix(text, "approve"):
					toolName := "Write"
					if text == "approve-unknown" {
						toolName = ""
					}
					update(sid, map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "Write file", "kind": "edit", "status": "pending",
						"_meta": map[string]any{"claudeCode": map[string]any{"toolName": toolName}}})
					send(map[string]any{"jsonrpc": "2.0", "id": 900, "method": "session/request_permission", "params": map[string]any{
						"sessionId": sid, "toolCall": map[string]any{"toolCallId": "t1", "title": "Write file"},
						"options": []map[string]any{{"optionId": "a1", "name": "Allow", "kind": "allow_once"}, {"optionId": "r1", "name": "Reject", "kind": "reject_once"}}}})
					<-perms
					update(sid, map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": "completed"})
					chunk(sid, "done")
					update(sid, map[string]any{"sessionUpdate": "usage_update", "used": 200, "size": 1000, "cost": map[string]any{"amount": 0.03, "currency": "USD"}})
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
				case strings.HasPrefix(text, "slow"):
					chunk(sid, "part one")
					time.Sleep(1500 * time.Millisecond)
					chunk(sid, " part two")
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
				case strings.HasPrefix(text, "echo-count"):
					chunk(sid, fmt.Sprintf("blocks=%d", len(p.Prompt)))
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
				default:
					chunk(sid, "Hi ")
					chunk(sid, "there")
					update(sid, map[string]any{"sessionUpdate": "usage_update", "used": 115, "size": 1000, "cost": map[string]any{"amount": 0.01, "currency": "USD"}})
					reply(id, map[string]any{"stopReason": "end_turn", "usage": usage})
				}
			}()
		case "":
			if len(m.ID) > 0 && string(m.ID) == "900" { // permission answer
				perms <- m.Result
			}
		}
	}
}

// probeMCP plays an agent that connects to its HTTP MCP servers while session/new is pending, as
// Claude does: it lists the tools of each and appends the outcome to SEATHOST_FAKE_MCP_PROBE.
func probeMCP(params json.RawMessage) {
	var p struct {
		MCPServers []struct {
			Type    string                         `json:"type"`
			URL     string                         `json:"url"`
			Headers []struct{ Name, Value string } `json:"headers"`
		} `json:"mcpServers"`
	}
	_ = json.Unmarshal(params, &p)
	for _, srv := range p.MCPServers {
		if srv.Type != "http" {
			continue
		}
		req, _ := http.NewRequest("POST", srv.URL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
		for _, h := range srv.Headers {
			req.Header.Set(h.Name, h.Value)
		}
		status := "error"
		if resp, err := http.DefaultClient.Do(req); err == nil {
			status = fmt.Sprint(resp.StatusCode)
			_ = resp.Body.Close()
		}
		if fh, err := os.OpenFile(os.Getenv("SEATHOST_FAKE_MCP_PROBE"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
			_, _ = fmt.Fprintln(fh, status)
			_ = fh.Close()
		}
	}
}

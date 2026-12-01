package host

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/seats"
)

func TestAllowedTools(t *testing.T) {
	g := allowedTools(seats.Seat{Launch: seats.Launch{SurfaceTools: []string{"notes_*", "desk_open", " "}}})
	for _, ok := range []string{"notes_read", "notes_search", "desk_open"} {
		if !g.allows(ok) {
			t.Errorf("%s should be allowed", ok)
		}
	}
	for _, no := range []string{"desk_close", "scratch_add", "notesx", ""} {
		if g.allows(no) {
			t.Errorf("%q should not be allowed", no)
		}
	}
	if g.digest() == allowedTools(seats.Seat{}).digest() {
		t.Error("a different grant must have a different digest")
	}
}

// fakeSurfaceMCP answers tools/list with five tools and echoes tools/call.
func fakeSurfaceMCP(t *testing.T, calls *[]string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "tools/list":
			tools := []map[string]any{}
			for _, n := range []string{"card_ask", "card_show", "cite_resolve", "notes_read", "desk_close"} {
				tools = append(tools, map[string]any{"name": n})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"tools": tools}})
		case "tools/call":
			*calls = append(*calls, req.Params.Name+"@"+r.Header.Get("X-Surface-Agent"))
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"content": []map[string]any{{"type": "text", "text": "ok"}}}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
		}
	}))
}

func TestMCPProxyFiltersAndGuards(t *testing.T) {
	var calls []string
	up := fakeSurfaceMCP(t, &calls)
	defer up.Close()
	h := testHost(t)
	h.cfg.SurfaceMCP = up.URL
	s := newSession(h, Record{ID: "skills.x1", Seat: "skills", CreatedAt: time.Now()})
	s.mcpToken, s.mcpTools = "tok", allowedTools(seats.Seat{Launch: seats.Launch{SurfaceTools: []string{"card_ask", "card_show", "cite_resolve"}}})
	h.sessions[s.rec.ID] = s
	if got := s.status().MCPToken; got != "" {
		t.Fatal("session status exposed the proxy credential")
	}
	srv := httptest.NewServer(h.SessionHandler(http.NotFoundHandler()))
	defer srv.Close()

	post := func(token, body string) (int, map[string]any) {
		req, _ := http.NewRequest("POST", srv.URL+"/session-mcp/skills.x1", strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var v map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&v)
		return resp.StatusCode, v
	}
	if code, _ := post("host-token", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); code != 401 {
		t.Fatalf("the host token must not open the session proxy: %d", code)
	}
	code, v := post("tok", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if code != 200 {
		t.Fatalf("list: %d %v", code, v)
	}
	var names []string
	for _, x := range v["result"].(map[string]any)["tools"].([]any) {
		names = append(names, x.(map[string]any)["name"].(string))
	}
	if strings.Join(names, ",") != "card_ask,card_show,cite_resolve" {
		t.Fatalf("filtered list = %v", names)
	}
	if _, v := post("tok", `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"desk_close"}}`); v["error"] == nil {
		t.Fatalf("a call outside the grant must be refused: %v", v)
	}
	if _, v := post("tok", `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"card_ask"}}`); v["result"] == nil {
		t.Fatalf("granted call: %v", v)
	}
	if strings.Join(calls, ",") != "card_ask@skills" {
		t.Fatalf("upstream saw %v", calls)
	}
}

// TestSessionGetsSurfaceToolsAndTelemetry: the agent is offered the proxy and the guidance; turn
// cost is per turn; tool records carry the tool's own name.
func TestSessionGetsSurfaceToolsAndTelemetry(t *testing.T) {
	var calls []string
	up := fakeSurfaceMCP(t, &calls)
	defer up.Close()
	h := testHost(t)
	h.cfg.SurfaceMCP, h.cfg.SurfaceName, h.cfg.SelfURL = up.URL, "basalisk", "http://127.0.0.1:1"
	params := filepath.Join(t.TempDir(), "params.jsonl")
	t.Setenv("SEATHOST_FAKE_PARAMS", params)
	s := newSession(h, Record{ID: newID("skills"), Seat: "skills", CreatedAt: time.Now()})
	h.sessions[s.rec.ID] = s
	for i, text := range []string{"hello", "approve"} {
		run, err := s.Start(context.Background(), chat.Turn{RunID: "r" + string(rune('1'+i)), Text: text})
		if err != nil {
			t.Fatal(err)
		}
		for ev := range run.Events() {
			if ev.Verb == "approval.request" {
				go func(id string) {
					_ = run.Answer(context.Background(), id, chat.Decision{Allow: true, Scope: chat.ScopeOnce})
				}(ev.ApprovalID)
			}
		}
	}
	// session/new carried the proxy and the guidance
	b, _ := os.ReadFile(params)
	if !strings.Contains(string(b), `"name":"basalisk"`) || !strings.Contains(string(b), "/session-mcp/"+s.rec.ID) || !strings.Contains(string(b), `"systemPrompt"`) {
		t.Fatalf("session/new params: %s", b)
	}
	// telemetry: two records, per-turn cost, named tool
	var recs []RunRecord
	deadline := time.Now().Add(3 * time.Second)
	for len(recs) < 2 && time.Now().Before(deadline) {
		recs = nil
		m, _ := filepath.Glob(filepath.Join(h.cfg.Root, "telemetry", "*.jsonl"))
		for _, f := range m {
			data, _ := os.ReadFile(f)
			for _, l := range strings.Split(strings.TrimSpace(string(data)), "\n") {
				var r RunRecord
				if json.Unmarshal([]byte(l), &r) == nil {
					recs = append(recs, r)
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(recs) != 2 {
		t.Fatalf("records: %d", len(recs))
	}
	if recs[0].TurnCost == nil || *recs[0].TurnCost != 0.01 || recs[1].TurnCost == nil || *recs[1].TurnCost > 0.0200001 || *recs[1].TurnCost < 0.0199999 {
		t.Fatalf("turn costs: %v %v", deref(recs[0].TurnCost), deref(recs[1].TurnCost))
	}
	if len(recs[1].Tools) != 1 || recs[1].Tools[0].Name != "Write" {
		t.Fatalf("tool record: %+v", recs[1].Tools)
	}
	if len(recs[0].SurfaceTools) != 3 {
		t.Fatalf("surface tools: %v", recs[0].SurfaceTools)
	}
}

func deref(f *float64) any {
	if f == nil {
		return nil
	}
	return *f
}

// TestProxyAcceptsTheAgentDuringSessionNew: Claude connects to its MCP servers before session/new
// returns; the proxy must already know the session's token.
func TestProxyAcceptsTheAgentDuringSessionNew(t *testing.T) {
	var calls []string
	up := fakeSurfaceMCP(t, &calls)
	defer up.Close()
	h := testHost(t)
	srv := httptest.NewServer(h.SessionHandler(http.NotFoundHandler()))
	defer srv.Close()
	h.cfg.SurfaceMCP, h.cfg.SurfaceName, h.cfg.SelfURL = up.URL, "basalisk", srv.URL
	probe := filepath.Join(t.TempDir(), "probe")
	t.Setenv("SEATHOST_FAKE_MCP_PROBE", probe)
	s := newSession(h, Record{ID: newID("skills"), Seat: "skills", CreatedAt: time.Now()})
	h.sessions[s.rec.ID] = s
	if err := s.ensureRunning(); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(probe)
	if strings.TrimSpace(string(b)) != "200" {
		t.Fatalf("the agent's MCP connection during session/new got %q, want 200", strings.TrimSpace(string(b)))
	}
}

func TestWithDefaultEnv(t *testing.T) {
	if got := withDefaultEnv([]string{"A=1"}, "MCP_TOOL_TIMEOUT", "660000"); strings.Join(got, ",") != "A=1,MCP_TOOL_TIMEOUT=660000" {
		t.Fatalf("added: %v", got)
	}
	if got := withDefaultEnv([]string{"MCP_TOOL_TIMEOUT=5"}, "MCP_TOOL_TIMEOUT", "660000"); strings.Join(got, ",") != "MCP_TOOL_TIMEOUT=5" {
		t.Fatalf("a seat's own value must win: %v", got)
	}
}

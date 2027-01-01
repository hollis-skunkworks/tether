package host

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// Pilot CW-20261218-0014 gap 3: a launched session asks for runtime.mcp_config "session" and gets the
// host's trusted session_mcp set, strict, with ${VAR} expanded from the session's own environment.
func TestEngineSessionMCPSet(t *testing.T) {
	dir := t.TempDir()
	set := filepath.Join(dir, "session-mcp.json")
	if err := os.WriteFile(set, []byte(`{"mcpServers":{
		"ops":{"command":"/bin/mcp-http-stdio","args":["https://mcp.test/ops","--token-file","${MCP_GATEWAY_TOKEN_FILE}"],"env":{"WHO":"${TETHER_SESSION_ID}"}},
		"gw":{"type":"http","url":"https://mcp.test/${TETHER_LAUNCH_ID}","headers":{"X-Session":"${TETHER_SESSION_ID}"}}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	params := filepath.Join(dir, "params.jsonl")
	t.Setenv("SEATHOST_FAKE_PARAMS", params)
	e := newEngineEnv(t, func(c *Config) { c.SessionMCP = set })
	code, rc := e.do("POST", "/sessions", `{"launch_id":"mcp-1","runtime":{"adapter":"claude","label":"worker","mcp_config":"session",`+
		`"env":{"SEATHOST_FAKE_ACP":"1","MCP_GATEWAY_TOKEN_FILE":"/state/actors/x/out/gateway.token"}}}`)
	if code != 200 {
		t.Fatalf("launch: %d %v", code, rc)
	}
	id := rc["id"].(string)
	e.pid(id)
	engineWait(t, func() bool { b, _ := os.ReadFile(params); return len(b) > 0 })
	b, _ := os.ReadFile(params)
	var p struct {
		MCPServers []map[string]any `json:"mcpServers"`
		Meta       map[string]any   `json:"_meta"`
	}
	if err := json.Unmarshal([]byte(strings.SplitN(string(b), "\n", 2)[0]), &p); err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(p.MCPServers)
	for _, want := range []string{`"/state/actors/x/out/gateway.token"`, `"value":"` + id + `"`, `"url":"https://mcp.test/mcp-1"`} {
		if !strings.Contains(string(got), want) {
			t.Fatalf("mcpServers lack %s: %s", want, got)
		}
	}
	if strings.Contains(string(got), "${") {
		t.Fatalf("unexpanded variable: %s", got)
	}
	if m, _ := json.Marshal(p.Meta); !strings.Contains(string(m), `"strictMcpConfig":true`) {
		t.Fatalf("session set is not strict: %s", m)
	}
}

// Without the host setting the launch is refused before anything is created; a set that names a
// variable the session lacks (or a host variable) does not start the agent with a half-built path.
func TestEngineSessionMCPRefusals(t *testing.T) {
	e := newEngineEnv(t, nil)
	if code, v := e.do("POST", "/sessions", `{"runtime":{"adapter":"claude","label":"worker","mcp_config":"session","env":{"SEATHOST_FAKE_ACP":"1"}}}`); code != 400 {
		t.Fatalf("no session_mcp: %d %v", code, v)
	}
	set := filepath.Join(t.TempDir(), "session-mcp.json")
	if err := os.WriteFile(set, []byte(`{"mcpServers":{"x":{"command":"/bin/x","args":["${PATH}"]}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	e2 := newEngineEnv(t, func(c *Config) { c.SessionMCP = set })
	_, rc := e2.do("POST", "/sessions", `{"runtime":{"adapter":"claude","label":"worker","mcp_config":"session","env":{"SEATHOST_FAKE_ACP":"1"}}}`)
	id, _ := rc["id"].(string)
	engineWait(t, func() bool { st, _ := e2.h.Status(id); return st.LastError != "" })
	if st, _ := e2.h.Status(id); st.PID != 0 || !strings.Contains(st.LastError, "${PATH}") {
		t.Fatalf("host variable in session_mcp: pid %d err %q", st.PID, st.LastError)
	}
}

// runtime.mcp_config names a file inside the session's own work dir (or "session"): an absolute or
// escaping path was silently joined onto the work dir and is now refused before anything is created.
func TestEngineMCPConfigMustBeLocal(t *testing.T) {
	e := newEngineEnv(t, nil)
	for _, bad := range []string{"/etc/mcp.json", "../outside.json", "a/../../b.json"} {
		if code, v := e.do("POST", "/sessions", `{"runtime":{"adapter":"claude","label":"worker","mcp_config":"`+bad+`","env":{"SEATHOST_FAKE_ACP":"1"}}}`); code != 400 {
			t.Fatalf("mcp_config %q: %d %v, want 400", bad, code, v)
		}
	}
	if code, v := e.do("POST", "/sessions", `{"start":false,"runtime":{"adapter":"claude","label":"worker","mcp_config":".mcp.json","env":{"SEATHOST_FAKE_ACP":"1"}}}`); code != 200 {
		t.Fatalf("local mcp_config: %d %v", code, v)
	}
}

// Launch stamps in a session_mcp set (realignment B2): ${TETHER_TASK_ID:-} and the plain form expand to the
// value when the session has it and to empty when it does not, never failing the start; ${NAME:-default}
// works for an allowed name; a credential variable without a default stays strict.
func TestEngineSessionMCPStampHeaders(t *testing.T) {
	set := filepath.Join(t.TempDir(), "session-mcp.json")
	if err := os.WriteFile(set, []byte(`{"mcpServers":{"ops":{"type":"http","url":"https://mcp.test/ops","headers":{
		"X-Workstream-Id":"${TETHER_WORKSTREAM_ID:-}","X-Correlation-Id":"${TETHER_CORRELATION_ID:-}","X-Task-Id":"${TETHER_TASK_ID:-}",
		"X-Session-Id":"${TETHER_SESSION_ID:-}","X-Agent-Role":"${TETHER_ROLE}","X-Plain":"${TETHER_TASK_ID}","X-Default":"${OPS_URL:-none}"}}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(name, body string) (string, map[string]string) {
		params := filepath.Join(t.TempDir(), "params.jsonl")
		t.Setenv("SEATHOST_FAKE_PARAMS", params)
		e := newEngineEnv(t, func(c *Config) { c.SessionMCP = set })
		code, rc := e.do("POST", "/sessions", body)
		if code != 200 {
			t.Fatalf("%s: launch %d %v", name, code, rc)
		}
		id := rc["id"].(string)
		e.pid(id)
		engineWait(t, func() bool { b, _ := os.ReadFile(params); return len(b) > 0 })
		b, _ := os.ReadFile(params)
		var p struct {
			MCPServers []struct {
				Headers []struct{ Name, Value string } `json:"headers"`
			} `json:"mcpServers"`
		}
		if err := json.Unmarshal([]byte(strings.SplitN(string(b), "\n", 2)[0]), &p); err != nil || len(p.MCPServers) == 0 {
			t.Fatalf("%s: params %s: %v", name, b, err)
		}
		h := map[string]string{}
		for _, x := range p.MCPServers[0].Headers {
			h[x.Name] = x.Value
		}
		return id, h
	}
	rt := `"runtime":{"adapter":"claude","label":"worker","mcp_config":"session","env":{"SEATHOST_FAKE_ACP":"1"}}`
	id, h := run("present", `{"launch_id":"stamp-s1","context":{"workstream_id":"ws:s","correlation_id":"c:s","task_id":"CW-7","role":"reviewer"},`+rt+`}`)
	for k, want := range map[string]string{"X-Workstream-Id": "ws:s", "X-Correlation-Id": "c:s", "X-Task-Id": "CW-7", "X-Session-Id": id, "X-Agent-Role": "reviewer", "X-Plain": "CW-7", "X-Default": "none"} {
		if h[k] != want {
			t.Errorf("present: %s = %q, want %q", k, h[k], want)
		}
	}
	id, h = run("absent", `{"launch_id":"stamp-s2",`+rt+`}`)
	for k, want := range map[string]string{"X-Workstream-Id": "", "X-Correlation-Id": "", "X-Task-Id": "", "X-Session-Id": id, "X-Agent-Role": "", "X-Plain": "", "X-Default": "none"} {
		if v, ok := h[k]; !ok || v != want {
			t.Errorf("absent: %s = %q (present %v), want %q", k, v, ok, want)
		}
	}
}

// A credential variable without a default stays strict next to lenient stamps.
func TestEngineSessionMCPCredentialStaysStrict(t *testing.T) {
	set := filepath.Join(t.TempDir(), "session-mcp.json")
	if err := os.WriteFile(set, []byte(`{"mcpServers":{"ops":{"command":"/bin/x","args":["--token-file","${OPS_TOKEN_FILE}"],"env":{"T":"${TETHER_TASK_ID:-}"}}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	e := newEngineEnv(t, func(c *Config) { c.SessionMCP = set })
	_, rc := e.do("POST", "/sessions", `{"runtime":{"adapter":"claude","label":"worker","mcp_config":"session","env":{"SEATHOST_FAKE_ACP":"1"}}}`)
	id, _ := rc["id"].(string)
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.LastError != "" })
	if st, _ := e.h.Status(id); st.PID != 0 || !strings.Contains(st.LastError, "${OPS_TOKEN_FILE}") {
		t.Fatalf("absent credential path: pid %d err %q", st.PID, st.LastError)
	}
}

func TestSessionMCPConsumerSelection(t *testing.T) {
	set := filepath.Join(t.TempDir(), "session-mcp.json")
	if err := os.WriteFile(set, []byte(`{"mcpServers":{"ops":{"command":"/bin/ops"}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, consumer := range []string{"ops", "tachyon", ""} {
		t.Run(consumer, func(t *testing.T) {
			params := filepath.Join(t.TempDir(), "params.jsonl")
			t.Setenv("SEATHOST_FAKE_PARAMS", params)
			e := newEngineEnv(t, func(c *Config) {
				c.SessionMCP = set
				c.SessionMCPSelector = func(s lifecycle.Subject) bool { return s.Consumer == "" || s.Consumer == "ops" }
			})
			body := `{"context":{"consumer":"` + consumer + `"},"runtime":{"adapter":"claude","label":"worker","mcp_config":"session","env":{"SEATHOST_FAKE_ACP":"1"}}}`
			if consumer == "" {
				body = `{"runtime":{"adapter":"claude","label":"worker","mcp_config":"session","env":{"SEATHOST_FAKE_ACP":"1"}}}`
			}
			code, rc := e.do("POST", "/sessions", body)
			if code != 200 {
				t.Fatalf("launch: %d %v", code, rc)
			}
			e.pid(rc["id"].(string))
			engineWait(t, func() bool { b, _ := os.ReadFile(params); return len(b) > 0 })
			b, err := os.ReadFile(params)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := strings.Contains(string(b), `"/bin/ops"`), consumer != "tachyon"; got != want {
				t.Fatalf("consumer %q: %s", consumer, b)
			}
		})
	}
}

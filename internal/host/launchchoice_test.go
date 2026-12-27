package host

import (
	"encoding/json"
	"strings"
	"testing"
)

// The launch route picks among a seat's runtime_choices with "choice" (CW-20261227-0013): the default,
// a valid choice, what the seat does not offer (400 naming what it does), replay and conflict.
func TestLaunchRouteRuntimeChoice(t *testing.T) {
	e := newChoiceEnv(t)
	lh := e.host(t)
	l, err := lh.h.NewLauncher(nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := serveAs(t, l.Handler())
	as := func(method, path, body string) (int, map[string]any) {
		t.Helper()
		return asVia(t, srv.URL, "agent:ops/a", method, path, body)
	}

	c, v := as("POST", "/seats/expert/sessions", `{"launch_id":"choice-default","start":false}`)
	if c != 200 || v["adapter"] != "claude" || v["model"] != "opus" {
		t.Fatalf("default: %d %v", c, v)
	}
	body := `{"launch_id":"choice-codex","start":false,"choice":{"runtime":"codex"}}`
	c, v = as("POST", "/seats/expert/sessions", body)
	if c != 200 || v["adapter"] != "codex" || v["model"] != "gpt" {
		t.Fatalf("codex: %d %v", c, v)
	}
	if ch, _ := v["choice"].(map[string]any); ch["runtime"] != "codex" || ch["effort"] != "medium" {
		t.Fatalf("receipt choice: %v", v["choice"])
	}
	id := v["id"]
	if c, v = as("GET", "/sessions/"+id.(string), ""); c != 200 || v["adapter"] != "codex" {
		t.Fatalf("GET session: %d %v", c, v)
	}
	if c, v = as("POST", "/seats/expert/sessions", body); c != 200 || v["id"] != id || v["replayed"] != true || v["adapter"] != "codex" {
		t.Fatalf("replay: %d %v", c, v)
	}
	if c, v = as("POST", "/seats/expert/sessions", `{"launch_id":"choice-codex","start":false,"choice":{"runtime":"claude"}}`); c != 409 || v["code"] != "launch_conflict" {
		t.Fatalf("same launch_id, other choice: %d %v", c, v)
	}
	if c, v = as("POST", "/seats/expert/sessions", `{"launch_id":"choice-bad","start":false,"choice":{"runtime":"agy"}}`); c != 400 ||
		!strings.Contains(v["message"].(string), "offered: claude, codex") {
		t.Fatalf("runtime not offered: %d %v", c, v)
	}
	if c, v = as("POST", "/seats/expert/sessions", `{"launch_id":"choice-bad2","start":false,"choice":{"runtime":"claude","model":"nope"}}`); c != 400 ||
		!strings.Contains(v["message"].(string), "offered: opus, sonnet") {
		t.Fatalf("model not offered: %d %v", c, v)
	}
	// The seat-less route takes a choice only with a configured seat.
	if c, v = as("POST", "/sessions", `{"seat":"expert","start":false,"choice":{"runtime":"codex"}}`); c != 200 || v["adapter"] != "codex" {
		t.Fatalf("POST /sessions seat+choice: %d %v", c, v)
	}
	if c, v = as("POST", "/sessions", `{"runtime":{"adapter":"claude"},"choice":{"runtime":"codex"}}`); c != 400 {
		t.Fatalf("runtime spec + choice: %d %v", c, v)
	}
	// Seats list what a launch may choose.
	c, v = as("GET", "/seats", "")
	if c != 200 || !strings.Contains(strings.ReplaceAll(fmtJSON(v), " ", ""), `"id":"codex"`) {
		t.Fatalf("seats runtimes: %d %v", c, v)
	}
}

func fmtJSON(v any) string { b, _ := json.Marshal(v); return string(b) }

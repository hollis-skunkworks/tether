package host

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	libauth "github.com/hollis-labs/libs/security/auth"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

type launchEnv struct {
	t   *testing.T
	h   *Host
	srv *httptest.Server
}

func newLaunchEnv(t *testing.T) *launchEnv {
	t.Helper()
	h, _ := lifecycleHost(t)
	journal := lifecycle.NewJournal(100, "test")
	h.Lifecycle().Subscribe("journal", journal)
	l, err := h.NewLauncher(journal)
	if err != nil {
		t.Fatal(err)
	}
	inner := l.Handler()
	// Stand in for the Substrate guard: the principal comes from a test header.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if who := r.Header.Get("X-Test-Principal"); who != "" {
			r = r.WithContext(libauth.WithPrincipal(r.Context(), libauth.Principal{Verified: true, ID: who}))
		}
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return &launchEnv{t: t, h: h, srv: srv}
}

func (e *launchEnv) do(who, method, path, body string) (int, map[string]any, string) {
	e.t.Helper()
	req, _ := http.NewRequest(method, e.srv.URL+path, strings.NewReader(body))
	req.Header.Set("X-Test-Principal", who)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var raw strings.Builder
	var v map[string]any
	dec := json.NewDecoder(resp.Body)
	_ = dec.Decode(&v)
	b, _ := json.Marshal(v)
	raw.Write(b)
	return resp.StatusCode, v, raw.String()
}

const openA = `{"launch_id":"launch-aaa1","context":{"workstream_id":"workstream:01ABC","correlation_id":"correlation:01XYZ"}}`

func TestLaunchOpenIsIdempotentAndReturnsFacts(t *testing.T) {
	e := newLaunchEnv(t)
	code, first, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	if code != 200 || first["id"] == nil || first["launch_id"] != "launch-aaa1" {
		t.Fatalf("open: %d %v", code, first)
	}
	if jti, _ := first["token_jti"].(string); jti != "jti-"+first["id"].(string) {
		t.Fatalf("open waited for the first start and returns the hook's token_jti, got %v", first)
	}
	if first["started_at"] == nil || first["process_alive"] != true {
		t.Fatalf("open did not wait for the start: %v", first)
	}
	code, again, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	if code != 200 || again["id"] != first["id"] || again["replayed"] != true {
		t.Fatalf("retry: %d %v", code, again)
	}
	if n := len(e.h.seatSessions("skills")); n != 1 {
		t.Fatalf("retry opened %d sessions", n)
	}
	// The same launch_id from another principal is its own launch.
	if _, other, _ := e.do("agent:ops/b", "POST", "/seats/skills/sessions", openA); other["id"] == first["id"] {
		t.Fatal("launch ids are scoped to the principal")
	}
}

func TestLaunchOpenValidation(t *testing.T) {
	e := newLaunchEnv(t)
	for name, body := range map[string]string{
		"no launch id":  `{}`,
		"bad launch id": `{"launch_id":"a b"}`,
		"bad ctx key":   `{"launch_id":"launch-x1","context":{"Bad Key":"v"}}`,
		"multiline ctx": `{"launch_id":"launch-x2","context":{"k":"a\nb"}}`,
		"too many ctx":  `{"launch_id":"launch-x3","context":{"a":"1","b":"1","c":"1","d":"1","e":"1","f":"1","g":"1","h":"1","i":"1"}}`,
		"not json":      `nope`,
	} {
		if code, _, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", body); code != 400 {
			t.Errorf("%s: %d", name, code)
		}
	}
	if n := len(e.h.seatSessions("skills")); n != 0 {
		t.Fatalf("refused opens left %d sessions", n)
	}
}

func TestLaunchStatusIsRedacted(t *testing.T) {
	e := newLaunchEnv(t)
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	code, view, raw := e.do("agent:ops/a", "GET", "/sessions/"+id, "")
	if code != 200 || view["state"] == nil || view["seat"] != "skills" {
		t.Fatalf("status: %d %v", code, view)
	}
	for _, banned := range []string{"mcp_token", "mcp_tools", "send_keys", "shim", "native_ref", "conversation_id", "socket", "journal", "\"pid\"", "dir"} {
		if strings.Contains(raw, banned) {
			t.Errorf("launcher view leaks %q: %s", banned, raw)
		}
	}
	_, seats, rawSeats := e.do("agent:ops/a", "GET", "/seats", "")
	if seats["seats"] == nil || strings.Contains(rawSeats, "lock") || strings.Contains(rawSeats, "\"dir\"") {
		t.Fatalf("seats view: %s", rawSeats)
	}
}

func TestLaunchCloseOwnOnly(t *testing.T) {
	e := newLaunchEnv(t)
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	if code, _, _ := e.do("agent:ops/b", "DELETE", "/sessions/"+id, ""); code != 403 {
		t.Fatalf("foreign close: %d", code)
	}
	if code, _, _ := e.do("agent:ops/a", "DELETE", "/sessions/"+id+"?purge=1", ""); code != 400 {
		t.Fatalf("purge: %d", code)
	}
	// A session nobody launched through the API cannot be closed through it.
	owner, err := e.h.OpenSession(context.Background(), "skills")
	if err != nil {
		t.Fatal(err)
	}
	if code, _, _ := e.do("agent:ops/a", "DELETE", "/sessions/"+owner.ID, ""); code != 403 {
		t.Fatalf("closing an owner-opened session: %d", code)
	}
	if code, _, _ := e.do("agent:ops/a", "DELETE", "/sessions/"+id, ""); code != 204 {
		t.Fatalf("own close: %d", code)
	}
	_, view, _ := e.do("agent:ops/a", "GET", "/sessions/"+id, "")
	if view["closed"] != true {
		t.Fatalf("not closed: %v", view)
	}
	if code, body, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA); code != 409 || body["code"] != "launch_closed" {
		t.Fatalf("re-open of a closed launch: %d %v", code, body)
	}
}

func TestLaunchSendNeverOpensASession(t *testing.T) {
	e := newLaunchEnv(t)
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	if code, _, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"hello","session":"`+id+`","queue":true}`); code != 202 {
		t.Fatalf("send: %d", code)
	}
	before := len(e.h.seatSessions("skills"))
	if code, _, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"hello","session":"skills.nope"}`); code == 202 {
		t.Fatal("send to an unknown session was accepted")
	}
	if code, _, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"hello"}`); code != 400 {
		t.Fatalf("send without a session: %d", code)
	}
	if after := len(e.h.seatSessions("skills")); after != before {
		t.Fatalf("send opened a session: %d -> %d", before, after)
	}
}

func TestLaunchEventsAreScopedToThePrincipal(t *testing.T) {
	e := newLaunchEnv(t)
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	e.do("agent:ops/a", "DELETE", "/sessions/"+id, "")
	want := map[string]bool{"session.opened": false, "session.started": false, "session.exited": false, "session.closed": false}
	deadline := time.Now().Add(5 * time.Second)
	var after any = float64(0)
	for time.Now().Before(deadline) {
		_, out, _ := e.do("agent:ops/a", "GET", "/events?after="+formatNum(after), "")
		for _, en := range out["events"].([]any) {
			m := en.(map[string]any)
			if m["session"] == id {
				want[m["kind"].(string)] = true
			}
		}
		after = out["next"]
		done := true
		for _, v := range want {
			done = done && v
		}
		if done {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for k, v := range want {
		if !v {
			t.Errorf("missing %s: %v", k, want)
		}
	}
	if _, out, _ := e.do("agent:ops/b", "GET", "/events", ""); len(out["events"].([]any)) != 0 {
		t.Fatalf("another principal saw %v", out["events"])
	}
}

func formatNum(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

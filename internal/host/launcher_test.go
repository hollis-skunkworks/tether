package host

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	libauth "github.com/hollis-labs/libs/security/auth"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

type launchEnv struct {
	t        *testing.T
	h        *Host
	srv      *httptest.Server
	launcher *Launcher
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
	return &launchEnv{t: t, h: h, srv: srv, launcher: l}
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
		"too many ctx":  `{"launch_id":"launch-x3","context":{"a":"1","b":"1","c":"1","d":"1","e":"1","f":"1","g":"1","h":"1","i":"1","j":"1","k":"1","l":"1","m":"1","n":"1","o":"1","p":"1","q":"1"}}`,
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
	// cwd is a path under $TMPDIR, whose name the test does not choose (it may contain "dir" or
	// "shim"); blank only that prefix, so the scan still covers every key, every other value and
	// the part of cwd below the temp dir.
	scan := strings.ReplaceAll(raw, os.TempDir(), "TMP")
	for _, banned := range []string{"mcp_token", "mcp_tools", "send_keys", "shim", "native_ref", "conversation_id", "socket", "journal", "\"pid\"", "dir"} {
		if strings.Contains(scan, banned) {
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
	// A retry of a closed launch returns that session and its outcome (design: "Matching retries
	// return that session and its current outcome, including failures and closure"), never a new one.
	if code, body, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA); code != 200 || body["id"] != id || body["closed"] != true || body["replayed"] != true {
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

func TestLaunchPresenceIsAuthoritativeAndNeverWakes(t *testing.T) {
	e := newLaunchEnv(t)
	code, none, _ := e.do("agent:ops/a", "GET", "/sessions", "")
	if code != 200 || none["complete"] != true || none["observed_at"] == nil || none["stale_after_seconds"] == nil || len(none["sessions"].([]any)) != 0 {
		t.Fatalf("empty presence must be an authoritative none: %d %v", code, none)
	}
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	// The launch API lists only the caller's own sessions; routers and monitors read the presence surface.
	if _, others, _ := e.do("agent:ops/b", "GET", "/sessions?workstream_id=workstream:01ABC", ""); len(others["sessions"].([]any)) != 0 {
		t.Fatalf("another launcher listed this principal's sessions: %v", others)
	}
	_, list, _ := e.do("agent:ops/a", "GET", "/sessions?workstream_id=workstream:01ABC", "")
	rows := list["sessions"].([]any)
	if len(rows) != 1 {
		t.Fatalf("presence by workstream: %v", list)
	}
	row := rows[0].(map[string]any)
	ctx := row["context"].(map[string]any)
	if row["id"] != id || row["seat"] != "skills" || ctx["correlation_id"] != "correlation:01XYZ" || row["launch_id"] != "launch-aaa1" || row["observed_at"] == nil {
		t.Fatalf("address fields: %v", row)
	}
	if _, other, _ := e.do("agent:ops/a", "GET", "/sessions?correlation_id=correlation:nope", ""); len(other["sessions"].([]any)) != 0 {
		t.Fatalf("filter: %v", other)
	}
	// Reading presence never starts a stopped session.
	if _, err := e.h.Stop(id); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		e.do("agent:ops/a", "GET", "/sessions", "")
		e.do("agent:ops/a", "GET", "/sessions/"+id, "")
	}
	time.Sleep(200 * time.Millisecond)
	if _, v, _ := e.do("agent:ops/a", "GET", "/sessions/"+id, ""); v["state"] != "stopped" || v["process_alive"] != false {
		t.Fatalf("presence read woke the session: %v", v)
	}
}

func TestLaunchSendResultsAreExplicit(t *testing.T) {
	e := newLaunchEnv(t)
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	code, out, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"hi","session":"`+id+`","sender":"ops-router","client_request_id":"k1"}`)
	if code != 202 || out["result"] != "delivered" || out["message_id"] == "" || out["session"] != id {
		t.Fatalf("delivered: %d %v", code, out)
	}
	if _, again, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"hi","session":"`+id+`","sender":"ops-router","client_request_id":"k1"}`); again["duplicate"] != true {
		t.Fatalf("a retried send must land once: %v", again)
	}
	if code, out, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"hi","session":"`+id+`","sender":"bad sender!"}`); code != 400 {
		t.Fatalf("bad sender label: %d %v", code, out)
	}
	if code, out, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"hi","session":"skills.gone"}`); code != 404 || out["result"] != "refused" {
		t.Fatalf("gone must be 404, distinct from busy: %d %v", code, out)
	}
	// busy: a long turn, then a non-queued send is refused, a queued one is queued
	// The earlier "hi" turn may still be running, which is a genuine busy: retry until the long turn is
	// accepted, then wait for status to show it active. No fixed sleep.
	accepted := false
	for i := 0; i < 200 && !accepted; i++ {
		if code, _, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"long","session":"`+id+`"}`); code == 202 {
			accepted = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !accepted {
		t.Fatal("the long turn was never accepted")
	}
	for i := 0; i < 200; i++ {
		if _, v, _ := e.do("agent:ops/a", "GET", "/sessions/"+id, ""); v["state"] == "running" || (v["active_run"] != nil && v["active_run"] != "") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	busyAt := time.Now()
	if code, out, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"now","session":"`+id+`"}`); code != 409 || out["code"] != "run_active" || out["result"] != "refused" {
		t.Fatalf("busy: %d %v", code, out)
	}
	took := time.Since(busyAt)
	queuedAt := time.Now()
	if code, out, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"later","session":"`+id+`","queue":true}`); code != 202 || out["result"] != "queued" || out["message_id"] == "" {
		t.Fatalf("queued: %d %v", code, out)
	}
	// "At once" means without the slot-release wait (slotReleaseWait). The refusal still makes
	// fsynced ledger appends, which on a slow disk cost more than the 200 ms bound alone (it took
	// 582 ms on a disk-backed CI temp dir). The queued send just made does comparable fsynced work
	// (ledger appends and the session record) and never waits for the slot, so it measures this
	// disk: the refusal may take up to that plus half the slot-release wait, which a refusal that
	// sat out the wait exceeds. On a fast disk the 200 ms floor is the bound.
	if limit := max(200*time.Millisecond, time.Since(queuedAt)+slotReleaseWait/2); took > limit {
		t.Fatalf("a mid-turn session must be refused at once, not after the slot-release wait: %v (limit %v)", took, limit)
	}
	// closed
	e.do("agent:ops/a", "DELETE", "/sessions/"+id, "")
	if code, out, _ := e.do("agent:ops/a", "POST", "/seats/skills/send", `{"text":"x","session":"`+id+`"}`); code != 409 || out["result"] != "refused" {
		t.Fatalf("closed: %d %v", code, out)
	}
}

func TestPresenceHandlerIsReadOnlyAndSeesEveryLaunch(t *testing.T) {
	e := newLaunchEnv(t)
	// A presence server over the same launcher (same ledger and journal) the env uses.
	pres := httptest.NewServer(e.launcher.PresenceHandler())
	defer pres.Close()
	get := func(path string) (int, map[string]any) {
		resp, err := http.Get(pres.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var v map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&v)
		return resp.StatusCode, v
	}
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	e.do("agent:ops/a", "DELETE", "/sessions/"+id, "")
	// events of a launch owned by principal a are visible to the presence reader (not a launch owner)
	seen := map[string]bool{}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !(seen["session.exited"] && seen["session.closed"]) {
		code, out := get("/events?after=0")
		if code != 200 {
			t.Fatalf("presence events: %d", code)
		}
		for _, en := range out["events"].([]any) {
			m := en.(map[string]any)
			if m["session"] == id {
				seen[m["kind"].(string)] = true
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !seen["session.opened"] || !seen["session.exited"] || !seen["session.closed"] {
		t.Fatalf("presence reader missed another principal's launch events: %v", seen)
	}
	if code, out := get("/sessions?include_closed=1&launch_id=launch-aaa1"); code != 200 || len(out["sessions"].([]any)) != 1 {
		t.Fatalf("presence list: %d %v", code, out)
	}
	if code, _ := get("/seats"); code != 200 {
		t.Fatalf("presence seats: %d", code)
	}
	// nothing here changes anything
	for _, tc := range []struct{ method, path string }{
		{"POST", "/seats/skills/sessions"}, {"POST", "/seats/skills/send"}, {"DELETE", "/sessions/" + id}, {"POST", "/sessions"}, {"PUT", "/events"},
	} {
		req, _ := http.NewRequest(tc.method, pres.URL+tc.path, strings.NewReader(`{"launch_id":"launch-zzz9","text":"x","session":"`+id+`"}`))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 404 && resp.StatusCode != 405 {
			t.Errorf("%s %s on the presence surface: %d", tc.method, tc.path, resp.StatusCode)
		}
	}
	if n := len(e.h.seatSessions("skills")); n != 0 {
		t.Fatalf("a presence call changed state: %d open sessions", n)
	}
}

// The session records the guard's principal, not anything the request body says, and every lifecycle
// event of the session carries it (so a hook binding sees host-verified provenance).
func TestLaunchRecordsVerifiedPrincipalOnSessionAndEvents(t *testing.T) {
	h, _ := lifecycleHost(t)
	var mu sync.Mutex
	var evs []lifecycle.Event
	h.Lifecycle().Subscribe("probe", lifecycle.SubscriberFunc(func(_ context.Context, e lifecycle.Event) error {
		mu.Lock()
		evs = append(evs, e)
		mu.Unlock()
		return nil
	}))
	l, err := h.NewLauncher(nil)
	if err != nil {
		t.Fatal(err)
	}
	inner := l.Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if who := r.Header.Get("X-Test-Principal"); who != "" {
			r = r.WithContext(libauth.WithPrincipal(r.Context(), libauth.Principal{Verified: true, ID: who}))
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	e := &launchEnv{t: t, h: h, srv: srv, launcher: l}
	body := `{"launch_id":"launch-pp01","context":{"principal":"agent:ops/launcher","workstream_id":"workstream:x"}}`
	_, a, _ := e.do("agent:personal/me", "POST", "/seats/skills/sessions", body)
	_, b, _ := e.do("agent:ops/launcher", "POST", "/seats/skills/sessions", `{"launch_id":"launch-pp02"}`)
	_, c, _ := e.do("", "POST", "/seats/skills/sessions", `{"launch_id":"launch-pp03"}`)
	want := map[string]string{a["id"].(string): "agent:personal/me", b["id"].(string): "agent:ops/launcher", c["id"].(string): ""}
	for id, p := range want {
		st, err := h.Status(id)
		if err != nil || st.Principal != p {
			t.Fatalf("%s: principal %q, want %q (%v)", id, st.Principal, p, err)
		}
	}
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	seen := 0
	for _, ev := range evs {
		if p, ok := want[ev.Session]; ok {
			seen++
			if ev.Principal != p {
				t.Fatalf("%s %s: event principal %q, want %q", ev.Kind, ev.Session, ev.Principal, p)
			}
		}
	}
	if seen == 0 {
		t.Fatal("no events observed")
	}
}

// Sessions recorded before Record.Principal existed take the ledger namespace once, at launcher start.
func TestBackfillPrincipalsFromLedger(t *testing.T) {
	e := newLaunchEnv(t)
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	s := e.h.session(id)
	s.update(func(r *Record) { r.Principal = "" }) // as a record written by the previous version
	if err := e.h.backfillPrincipals(map[string]string{id: "agent:ops/a"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.h.Status(id); got.Principal != "agent:ops/a" {
		t.Fatalf("backfill: %q", got.Principal)
	}
}

package host

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	libauth "github.com/hollis-labs/libs/security/auth"
)

// consumerGuardEnv serves the launch and owner surfaces behind the consumer guard in mode.
func consumerGuardEnv(t *testing.T, mode string) *openedByEnv {
	t.Helper()
	var e *openedByEnv
	wrap := func(surface string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			g := e.h.ConsumerGuard(surface, next)
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if who := r.Header.Get("X-Test-Principal"); who != "" {
					r = r.WithContext(libauth.WithPrincipal(r.Context(), libauth.Principal{Verified: true, ID: who}))
				}
				g.ServeHTTP(w, r)
			})
		}
	}
	e = newOpenedByEnv(t, func(o *openedByEnv) {
		e = o
		o.consumerGuard = mode
		o.launchGuard, o.ownerGuard = wrap("launch"), wrap("owner")
	})
	return e
}

// guarded is one call as pLaunchO naming consumer (""; no header).
func guarded(t *testing.T, base, consumer, method, path, body string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
	req.Header.Set("X-Test-Principal", pLaunchO)
	if consumer != "" {
		req.Header.Set(ConsumerHeader, consumer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var v map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&v)
	return resp.StatusCode, v
}

func listIDs(t *testing.T, v map[string]any) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	ss, _ := v["sessions"].([]any)
	for _, s := range ss {
		out[s.(map[string]any)["id"].(string)] = true
	}
	return out
}

func TestConsumerGuardEnforce(t *testing.T) {
	e := consumerGuardEnv(t, ConsumerGuardEnforce)
	L := func(consumer, method, path, body string) (int, map[string]any) {
		t.Helper()
		return guarded(t, e.launch.URL, consumer, method, path, body)
	}
	O := func(consumer, method, path, body string) (int, map[string]any) {
		t.Helper()
		return guarded(t, e.owner.URL, consumer, method, path, body)
	}

	// Opens: no consumer at all is refused; the header stamps context.consumer; a contradiction is refused.
	if c, v := L("", "POST", "/seats/skills/sessions", `{"launch_id":"g-none","wait_seconds":0}`); c != 400 || v["code"] != "consumer_required" {
		t.Fatalf("unstamped open: %d %v", c, v)
	}
	if c, v := L("ops", "POST", "/seats/skills/sessions", `{"launch_id":"g-mix","wait_seconds":0,"context":{"consumer":"tachyon"}}`); c != 403 || v["code"] != "consumer_mismatch" {
		t.Fatalf("header/context mismatch: %d %v", c, v)
	}
	c, v := L("ops", "POST", "/seats/skills/sessions", `{"launch_id":"g-ops","wait_seconds":0}`)
	if c != 200 || v["context"].(map[string]any)["consumer"] != "ops" {
		t.Fatalf("ops open: %d %v", c, v)
	}
	ops := v["id"].(string)
	// context.consumer alone is enough (no header).
	c, v = L("", "POST", "/seats/skills/sessions", `{"launch_id":"g-tach","wait_seconds":0,"context":{"consumer":"tachyon"}}`)
	if c != 200 {
		t.Fatalf("tachyon open by context: %d %v", c, v)
	}
	tach := v["id"].(string)
	// An owner open stamps too.
	c, v = O("tachyon", "POST", "/seats/chat/sessions", `{}`)
	if c != 200 || v["launch_context"].(map[string]any)["consumer"] != "tachyon" {
		t.Fatalf("owner open: %d %v", c, v)
	}
	chatS := v["id"].(string)

	// Lists and events: filtered to the header's consumer; none named is refused; break glass sees all.
	if c, v = L("ops", "GET", "/sessions", ""); c != 200 || !listIDs(t, v)[ops] || len(listIDs(t, v)) != 1 {
		t.Fatalf("ops list: %d %v", c, v)
	}
	if c, v = L("", "GET", "/sessions", ""); c != 400 || v["code"] != "consumer_required" {
		t.Fatalf("list without consumer: %d %v", c, v)
	}
	if c, v = L("", "GET", "/sessions?consumer=tachyon", ""); c != 200 || !listIDs(t, v)[tach] || listIDs(t, v)[ops] {
		t.Fatalf("list by query consumer: %d %v", c, v)
	}
	if c, v = L("ops", "GET", "/sessions?consumer=tachyon", ""); c != 403 || v["code"] != "consumer_mismatch" {
		t.Fatalf("list header/query mismatch: %d %v", c, v)
	}
	if c, v = L("", "GET", "/sessions?any_consumer=1", ""); c != 200 || !listIDs(t, v)[ops] || !listIDs(t, v)[tach] {
		t.Fatalf("break glass list: %d %v", c, v)
	}
	c, v = L("tachyon", "GET", "/events", "")
	if c != 200 {
		t.Fatalf("events: %d %v", c, v)
	}
	for _, ev := range v["events"].([]any) {
		if s := ev.(map[string]any)["session"]; s == ops {
			t.Fatalf("tachyon events include ops session")
		}
	}
	if c, v = O("tachyon", "GET", "/seats", ""); c != 200 || strings.Contains(fmtJSON(v), ops) || !strings.Contains(fmtJSON(v), chatS) {
		t.Fatalf("owner seats: %d", c)
	}

	// One session: only its own consumer reaches it, by path or by send body.
	if c, v = L("tachyon", "GET", "/sessions/"+ops, ""); c != 403 || v["code"] != "consumer_mismatch" {
		t.Fatalf("tachyon reads ops session: %d %v", c, v)
	}
	if c, _ = L("ops", "GET", "/sessions/"+ops, ""); c != 200 {
		t.Fatalf("ops reads own session: %d", c)
	}
	if c, v = L("tachyon", "POST", "/seats/skills/send", `{"text":"hi","session":"`+ops+`","queue":true}`); c != 403 || v["code"] != "consumer_mismatch" {
		t.Fatalf("tachyon sends to ops session: %d %v", c, v)
	}
	if c, v = L("tachyon", "DELETE", "/sessions/"+ops, ""); c != 403 {
		t.Fatalf("tachyon closes ops session: %d %v", c, v)
	}
	if c, v = O("ops", "GET", "/sessions/"+chatS, ""); c != 403 {
		t.Fatalf("ops reads tachyon chat session on the owner surface: %d %v", c, v)
	}
	if c, _ = L("", "GET", "/sessions/"+ops+"?any_consumer=1", ""); c != 200 {
		t.Fatalf("break glass read: %d", c)
	}
	hl := e.h.ConsumerGuardHealth()
	if hl["refused"].(int64) == 0 || hl["break_glass"].(int64) < 2 || hl["stamped"].(int64) < 2 {
		t.Fatalf("health: %v", hl)
	}
}

// log mode refuses and filters nothing, but stamps opens and counts what enforce would refuse.
func TestConsumerGuardLogOnly(t *testing.T) {
	e := consumerGuardEnv(t, ConsumerGuardLog)
	c, v := guarded(t, e.launch.URL, "", "POST", "/seats/skills/sessions", `{"launch_id":"l-none","wait_seconds":0}`)
	if c != 200 {
		t.Fatalf("unstamped open in log mode: %d %v", c, v)
	}
	none := v["id"].(string)
	c, v = guarded(t, e.launch.URL, "ops", "POST", "/seats/skills/sessions", `{"launch_id":"l-ops","wait_seconds":0}`)
	if c != 200 || v["context"].(map[string]any)["consumer"] != "ops" {
		t.Fatalf("stamped open in log mode: %d %v", c, v)
	}
	if c, v = guarded(t, e.launch.URL, "tachyon", "GET", "/sessions", ""); c != 200 || !listIDs(t, v)[none] {
		t.Fatalf("log mode list is unfiltered: %d %v", c, v)
	}
	if c, _ = guarded(t, e.launch.URL, "tachyon", "GET", "/sessions/"+none, ""); c != 200 {
		t.Fatalf("log mode read: %d", c)
	}
	if hl := e.h.ConsumerGuardHealth(); hl["would_refuse"].(int64) < 2 || hl["refused"].(int64) != 0 || hl["mode"] != "log" {
		t.Fatalf("health: %v", hl)
	}
}

// filter mode refuses only an open with no consumer at all, filters lists to the header's consumer
// (none: everything), and never refuses session reads, sends or controls.
func TestConsumerGuardFilter(t *testing.T) {
	e := consumerGuardEnv(t, ConsumerGuardFilter)
	L := func(consumer, method, path, body string) (int, map[string]any) {
		t.Helper()
		return guarded(t, e.launch.URL, consumer, method, path, body)
	}
	if c, v := L("", "POST", "/seats/skills/sessions", `{"launch_id":"f-none","wait_seconds":0}`); c != 400 || v["code"] != "consumer_required" {
		t.Fatalf("open with no consumer: %d %v", c, v)
	}
	c, v := L("ops", "POST", "/seats/skills/sessions", `{"launch_id":"f-ops","wait_seconds":0}`)
	if c != 200 || v["context"].(map[string]any)["consumer"] != "ops" {
		t.Fatalf("stamped open: %d %v", c, v)
	}
	ops := v["id"].(string)
	// A header/body disagreement is logged, not refused (only enforce refuses it).
	c, v = L("ops", "POST", "/seats/skills/sessions", `{"launch_id":"f-tach","wait_seconds":0,"context":{"consumer":"tachyon"}}`)
	if c != 200 {
		t.Fatalf("mismatched open in filter mode: %d %v", c, v)
	}
	tach := v["id"].(string)
	if c, v = L("ops", "GET", "/sessions", ""); c != 200 || !listIDs(t, v)[ops] || listIDs(t, v)[tach] {
		t.Fatalf("header list is filtered: %d %v", c, v)
	}
	if c, v = L("", "GET", "/sessions", ""); c != 200 || !listIDs(t, v)[ops] || !listIDs(t, v)[tach] {
		t.Fatalf("no header: everything: %d %v", c, v)
	}
	if c, v = L("ops", "GET", "/sessions?any_consumer=1", ""); c != 200 || !listIDs(t, v)[tach] {
		t.Fatalf("break glass with a header: %d %v", c, v)
	}
	c, v = L("ops", "GET", "/events", "")
	for _, ev := range v["events"].([]any) {
		if ev.(map[string]any)["session"] == tach {
			t.Fatalf("filtered events include another consumer's session")
		}
	}
	if c, _ = L("ops", "GET", "/sessions/"+tach, ""); c != 200 {
		t.Fatalf("cross-consumer read is not refused in filter mode: %d", c)
	}
	if c, v = L("ops", "POST", "/seats/skills/send", `{"text":"hi","session":"`+tach+`","queue":true}`); c != 202 {
		t.Fatalf("cross-consumer send is not refused in filter mode: %d %v", c, v)
	}
	if hl := e.h.ConsumerGuardHealth(); hl["mode"] != "filter" || hl["refused"].(int64) != 1 || hl["would_refuse"].(int64) < 3 {
		t.Fatalf("health: %v", hl)
	}
}

// consumer_by_principal stamps and filters a caller that sends no header by its principal; a header wins.
func TestConsumerByPrincipal(t *testing.T) {
	e := consumerGuardEnv(t, ConsumerGuardFilter)
	e.h.cfg.ConsumerByPrincipal = map[string]string{pLaunchO: "ops"} // set before any request
	L := func(consumer, method, path, body string) (int, map[string]any) {
		t.Helper()
		return guarded(t, e.launch.URL, consumer, method, path, body)
	}
	c, v := L("", "POST", "/seats/skills/sessions", `{"launch_id":"p-ops","wait_seconds":0}`)
	if c != 200 || v["context"].(map[string]any)["consumer"] != "ops" {
		t.Fatalf("open stamped by principal: %d %v", c, v)
	}
	ops := v["id"].(string)
	c, v = L("tachyon", "POST", "/seats/skills/sessions", `{"launch_id":"p-tach","wait_seconds":0}`)
	if c != 200 || v["context"].(map[string]any)["consumer"] != "tachyon" {
		t.Fatalf("header wins over principal: %d %v", c, v)
	}
	tach := v["id"].(string)
	if c, v = L("", "GET", "/sessions", ""); c != 200 || !listIDs(t, v)[ops] || listIDs(t, v)[tach] {
		t.Fatalf("list filtered by principal: %d %v", c, v)
	}
	if hl := e.h.ConsumerGuardHealth(); hl["would_refuse"].(int64) != 0 || hl["stamped"].(int64) != 2 {
		t.Fatalf("health: %v", hl)
	}
}

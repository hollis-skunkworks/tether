package host

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	libauth "github.com/hollis-labs/libs/security/auth"
)

// Independent principals (two launcher consumers, a router, a monitor) share one host. Isolation
// follows the authenticated principal, never a consumer's name.
const (
	pA = "agent:consumer/a"
	pB = "agent:consumer/b"
	pR = "agent:router/r"
)

func (e *engineEnv) as(who, method, path, body string) (int, map[string]any) {
	e.t.Helper()
	return asVia(e.t, e.srv.URL, who, method, path, body)
}

func asVia(t *testing.T, base, who, method, path, body string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
	req.Header.Set("X-Test-Principal", who)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var v map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&v)
	return resp.StatusCode, v
}

func serveAs(t *testing.T, h http.Handler) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if who := r.Header.Get("X-Test-Principal"); who != "" {
			r = r.WithContext(libauth.WithPrincipal(r.Context(), libauth.Principal{Verified: true, ID: who}))
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// Concurrent launches by two principals, including the same launch_id, stay separate and idempotent.
func TestIsolationConcurrentLaunchesSameRequestID(t *testing.T) {
	e := newEngineEnv(t, nil)
	body := `{"launch_id":"launch-same1",` + workerRuntime + `}`
	var wg sync.WaitGroup
	var mu sync.Mutex
	ids := map[string]map[string]bool{pA: {}, pB: {}}
	for i := 0; i < 6; i++ {
		for _, who := range []string{pA, pB} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				code, rc := e.as(who, "POST", "/sessions", body)
				if code != 200 {
					t.Errorf("%s: %d %v", who, code, rc)
					return
				}
				mu.Lock()
				ids[who][rc["id"].(string)] = true
				mu.Unlock()
			}()
		}
	}
	wg.Wait()
	if len(ids[pA]) != 1 || len(ids[pB]) != 1 {
		t.Fatalf("one launch_id must be one session per principal: %v", ids)
	}
	for id := range ids[pA] {
		if ids[pB][id] {
			t.Fatal("two principals share a session through the same launch_id")
		}
	}
}

func TestIsolationReadsAndControlsAreOwnerOnly(t *testing.T) {
	for _, kind := range []string{"runtime", "seat"} {
		t.Run(kind, func(t *testing.T) {
			e := newEngineEnv(t, nil)
			var code int
			var rc map[string]any
			if kind == "runtime" {
				code, rc = e.as(pA, "POST", "/sessions", `{"launch_id":"launch-own1",`+workerRuntime+`}`)
			} else {
				code, rc = e.as(pA, "POST", "/sessions", `{"launch_id":"launch-own1","seat":"skills"}`)
			}
			if code != 200 {
				t.Fatalf("launch: %d %v", code, rc)
			}
			id := rc["id"].(string)
			e.pid(id)
			seat := rc["seat"].(string)
			// Own read and control work.
			for _, p := range []string{"", "/capabilities", "/readiness", "/checkpoints", "/turns"} {
				if c, v := e.as(pA, "GET", "/sessions/"+id+p, ""); c != 200 {
					t.Errorf("owner GET %s: %d %v", p, c, v)
				}
			}
			if c, v := e.as(pA, "POST", "/sessions/"+id+"/send", `{"text":"mine","mode":"queue","client_request_id":"own-1"}`); c != 202 {
				t.Fatalf("owner send: %d %v", c, v)
			}
			// Another principal learns nothing: reads look like a missing session, controls are forbidden.
			for _, p := range []string{"", "/capabilities", "/readiness", "/checkpoints", "/turns", "/turns/own-1"} {
				if c, v := e.as(pB, "GET", "/sessions/"+id+p, ""); c != 404 || v["code"] != "not_found" {
					t.Errorf("other GET %s: %d %v", p, c, v)
				}
			}
			for _, p := range []string{"/send", "/nudge", "/interrupt", "/stop", "/terminate", "/checkpoint", "/wake", "/reboot", "/restart", "/start"} {
				if c, _ := e.as(pB, "POST", "/sessions/"+id+p, `{"text":"x","mode":"queue"}`); c != 403 {
					t.Errorf("other POST %s: %d", p, c)
				}
			}
			if c, _ := e.as(pB, "PUT", "/sessions/"+id+"/hold", `{"hold":true}`); c != 403 {
				t.Errorf("other hold: %d", c)
			}
			if c, _ := e.as(pB, "DELETE", "/sessions/"+id, ""); c != 403 {
				t.Errorf("other close: %d", c)
			}
			// Seat send is a control route too, and does not tell a foreign session from a missing one.
			c1, v1 := e.as(pB, "POST", "/seats/"+seat+"/send", `{"session":"`+id+`","text":"intrude","queue":true}`)
			c2, v2 := e.as(pB, "POST", "/seats/"+seat+"/send", `{"session":"nope","text":"intrude","queue":true}`)
			if c1 != 404 || c2 != 404 || v1["code"] != v2["code"] {
				t.Errorf("seat send: foreign %d %v, missing %d %v", c1, v1, c2, v2)
			}
			// No interference: B's listing, seat view and events are empty of A's sessions, A's session is untouched.
			if _, l := e.as(pB, "GET", "/sessions", ""); len(l["sessions"].([]any)) != 0 {
				t.Errorf("list: %v", l)
			}
			_, sv := e.as(pB, "GET", "/seats", "")
			for _, row := range sv["seats"].([]any) {
				if row.(map[string]any)["seat"] == seat {
					r := row.(map[string]any)
					if len(r["sessions"].([]any)) != 0 || r["open_sessions"].(float64) != 1 {
						t.Errorf("seat row leaks ids or hides capacity: %v", r)
					}
				}
			}
			if _, ev := e.as(pB, "GET", "/events", ""); len(ev["events"].([]any)) != 0 {
				t.Errorf("events: %v", ev)
			}
			if st, err := e.h.Status(id); err != nil || st.Archived || st.State == StateStopped {
				t.Errorf("owner's session was disturbed: %+v %v", st.State, err)
			}
			// Owner close still works.
			if c, v := e.as(pA, "DELETE", "/sessions/"+id, ""); c != 204 {
				t.Errorf("owner close: %d %v", c, v)
			}
		})
	}
}

// Presence is explicit, read-only and carries the redacted view, not the receipt.
func TestIsolationPresenceSurfaceIsRedacted(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.as(pA, "POST", "/sessions", `{"launch_id":"launch-pr1",`+workerRuntime+`}`)
	id := rc["id"].(string)
	pres := serveAs(t, e.l.PresenceHandler())
	if c, l := asVia(t, pres.URL, pR, "GET", "/sessions", ""); c != 200 || len(l["sessions"].([]any)) != 1 {
		t.Fatalf("presence list: %d %v", c, l)
	}
	c, v := asVia(t, pres.URL, pR, "GET", "/sessions/"+id, "")
	if c != 200 || v["id"] != id {
		t.Fatalf("presence get: %d %v", c, v)
	}
	for _, k := range []string{"cwd", "workspace", "recovery", "predecessor", "handoff", "first_turn", "controls", "config_revision"} {
		if _, ok := v[k]; ok {
			t.Errorf("presence view carries %q", k)
		}
	}
	for _, p := range []string{"/checkpoints", "/turns", "/send"} {
		if c, _ := asVia(t, pres.URL, pR, "GET", "/sessions/"+id+p, ""); c != 404 && c != 405 {
			t.Errorf("presence reaches %s: %d", p, c)
		}
	}
}

func TestIsolationGrantsAreExplicitAndLeastPrivilege(t *testing.T) {
	e := newEngineEnv(t, func(c *Config) {
		c.LaunchGrants = []LaunchGrant{{Grantee: pR, Owner: pA, Access: "read"}, {Grantee: pB, Owner: pA, Access: "control"}}
	})
	_, a := e.as(pA, "POST", "/sessions", `{"launch_id":"launch-gr1",`+workerRuntime+`}`)
	_, b := e.as(pB, "POST", "/sessions", `{"launch_id":"launch-gr2",`+workerRuntime+`}`)
	ida, idb := a["id"].(string), b["id"].(string)
	e.pid(ida)
	// Read grant: reads A's session, lists it, sees its events; cannot control; sees nothing of B.
	if c, _ := e.as(pR, "GET", "/sessions/"+ida+"/turns", ""); c != 200 {
		t.Errorf("read grant read: %d", c)
	}
	if _, l := e.as(pR, "GET", "/sessions", ""); len(l["sessions"].([]any)) != 1 {
		t.Errorf("read grant list: %v", l)
	}
	if c, _ := e.as(pR, "GET", "/sessions/"+idb, ""); c != 404 {
		t.Errorf("read grant reached another owner: %d", c)
	}
	if c, _ := e.as(pR, "POST", "/sessions/"+ida+"/send", `{"text":"x","mode":"queue"}`); c != 403 {
		t.Errorf("read grant controlled: %d", c)
	}
	// Control grant: controls A's session and nothing of anyone else's; it is not transitive or reversed.
	if c, v := e.as(pB, "POST", "/sessions/"+ida+"/send", `{"text":"delegated","mode":"queue","client_request_id":"dg-1"}`); c != 202 {
		t.Errorf("control grant send: %d %v", c, v)
	}
	if c, _ := e.as(pA, "GET", "/sessions/"+idb, ""); c != 404 {
		t.Errorf("grant is one-way: %d", c)
	}
	// Grant validation refuses wildcards and unknown access.
	for _, g := range []LaunchGrant{{"*", pA, "read"}, {pB, "agent:*", "read"}, {pB, pA, "admin"}, {pA, pA, "read"}, {"", pA, "read"}} {
		if g.Validate() == nil {
			t.Errorf("grant %+v accepted", g)
		}
	}
}

// After a host restart the ledger still names each owner: a new launcher over the same journal keeps
// the idempotent retry and the owner boundary.
func TestIsolationSurvivesRestart(t *testing.T) {
	e := newEngineEnv(t, nil)
	body := `{"launch_id":"launch-rs1",` + workerRuntime + `}`
	_, a := e.as(pA, "POST", "/sessions", body)
	id := a["id"].(string)
	l2, err := e.h.NewLauncher(nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := serveAs(t, l2.Handler())
	if c, v := asVia(t, srv.URL, pA, "POST", "/sessions", body); c != 200 || v["id"] != id || v["replayed"] != true {
		t.Fatalf("retry after restart: %d %v", c, v)
	}
	if c, _ := asVia(t, srv.URL, pB, "GET", "/sessions/"+id, ""); c != 404 {
		t.Errorf("foreign read after restart: %d", c)
	}
	if c, _ := asVia(t, srv.URL, pB, "POST", "/sessions/"+id+"/stop", ""); c != 403 {
		t.Errorf("foreign stop after restart: %d", c)
	}
	if c, _ := asVia(t, srv.URL, pA, "GET", "/sessions/"+id, ""); c != 200 {
		t.Errorf("owner read after restart: %d", c)
	}
}

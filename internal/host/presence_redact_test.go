package host

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Lifecycle events are shaped per reader (CW-20261227-0030 F1). The launch owner reads them as
// recorded, native session reference included. A grantee reads the owner's events without the
// native reference. A presence reader gets no native reference, no principal, and "launcher" for a
// closing principal in actor. The journal keeps everything.
func TestEventRedactionByReader(t *testing.T) {
	const owner, grantee = "agent:ops/a", "agent:ops/g"
	e := newLaunchEnv(t)
	e.h.cfg.LaunchGrants = []LaunchGrant{{Grantee: grantee, Owner: owner, Access: "read"}}
	pres := httptest.NewServer(e.launcher.PresenceHandler())
	defer pres.Close()
	events := func(url, who string) (string, []map[string]any) {
		req, _ := http.NewRequest("GET", url, nil)
		if who != "" {
			req.Header.Set("X-Test-Principal", who)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %s", url, resp.StatusCode, b)
		}
		var v struct {
			Events []map[string]any `json:"events"`
		}
		if err := json.Unmarshal(b, &v); err != nil {
			t.Fatal(err)
		}
		return string(b), v.Events
	}
	_, st, _ := e.do(owner, "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	e.do(owner, "DELETE", "/sessions/"+id, "")

	// Owner: the full locator (the fixture agent's native id) and the principal; the close names the owner.
	var raw string
	var evs []map[string]any
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		raw, evs = events(e.srv.URL+"/events?after=0", owner)
		if strings.Contains(raw, "session.closed") && strings.Contains(raw, "#native=") {
			break
		}
	}
	i := strings.Index(raw, "#native=")
	if i < 0 {
		t.Fatalf("precondition: the owner's events carry no native ref, so this test proves nothing: %s", raw)
	}
	native := raw[i+len("#native="):]
	native = native[:strings.IndexAny(native, `"\`)]
	closed := func(evs []map[string]any) map[string]any {
		for _, ev := range evs {
			if ev["session"] == id && ev["kind"] == "session.closed" {
				return ev
			}
		}
		t.Fatalf("no session.closed for %s in %v", id, evs)
		return nil
	}
	if c := closed(evs); c["principal"] != owner || c["actor"] != owner {
		t.Fatalf("owner's view of the close: %v", c)
	}

	// Grantee (read): the owner's events, without the native reference; principal and actor kept.
	raw, evs = events(e.srv.URL+"/events?after=0", grantee)
	if c := closed(evs); c["principal"] != owner || c["actor"] != owner || !strings.HasPrefix(c["transcript_ref"].(string), "tether://") {
		t.Fatalf("grantee's view of the close: %v", c)
	}
	if strings.Contains(raw, "#native=") || strings.Contains(raw, native) {
		t.Fatalf("a grantee got the native ref %q: %s", native, raw)
	}

	// Presence: no native reference, no principal, the closing principal reads "launcher".
	raw, evs = events(pres.URL+"/events?after=0", "")
	if c := closed(evs); c["actor"] != "launcher" || !strings.HasPrefix(c["transcript_ref"].(string), "tether://") {
		t.Fatalf("presence view of the close: %v", c)
	}
	for _, leak := range []string{"#native=", native, owner, `"principal"`} {
		if strings.Contains(raw, leak) {
			t.Fatalf("presence events leak %q: %s", leak, raw)
		}
	}

	// The journal is unchanged: the owner still reads everything afterwards.
	if raw, _ = events(e.srv.URL+"/events?after=0", owner); !strings.Contains(raw, "#native="+native) {
		t.Fatalf("redaction changed the journal: %s", raw)
	}
}

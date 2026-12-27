package host

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Presence events never carry a native session reference (CW-20261227-0030 F1). The launch owner's
// own events keep the full transcript locator; the presence reader, who is not the owner, gets the
// locator without its #native= fragment.
func TestPresenceEventsCarryNoNativeRef(t *testing.T) {
	e := newLaunchEnv(t)
	pres := httptest.NewServer(e.launcher.PresenceHandler())
	defer pres.Close()
	raw := func(url string, who string) string {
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
		return string(b)
	}
	_, st, _ := e.do("agent:ops/a", "POST", "/seats/skills/sessions", openA)
	id := st["id"].(string)
	e.do("agent:ops/a", "DELETE", "/sessions/"+id, "")
	// The fixture agent's native session id reaches the owner's events once the session ran.
	var owner string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		owner = raw(e.srv.URL+"/events?after=0", "agent:ops/a")
		if strings.Contains(owner, "session.closed") && strings.Contains(owner, "#native=") {
			break
		}
	}
	i := strings.Index(owner, "#native=")
	if i < 0 {
		t.Fatalf("precondition: the owner's events carry no native ref, so this test proves nothing: %s", owner)
	}
	native := owner[i+len("#native="):]
	native = native[:strings.IndexAny(native, `"\`)]
	if native == "" {
		t.Fatalf("empty native ref in %s", owner)
	}
	got := raw(pres.URL+"/events?after=0", "")
	if !strings.Contains(got, `"session":"`+id+`"`) || !strings.Contains(got, "session.closed") {
		t.Fatalf("presence events miss the session: %s", got)
	}
	if strings.Contains(got, "#native=") || strings.Contains(got, native) {
		t.Fatalf("presence events leak the native ref %q: %s", native, got)
	}
	if !strings.Contains(got, `"transcript_ref":"tether://`) {
		t.Fatalf("presence events lost the log locator: %s", got)
	}
}

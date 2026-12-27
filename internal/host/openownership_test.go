package host

import "testing"

// Auth off (OpenOwnership): every caller reads and controls every session, whatever key launched it;
// under enforce (the default here) launcher ownership still isolates.
func TestOpenOwnershipWhenAuthIsOff(t *testing.T) {
	for _, open := range []bool{true, false} {
		e := newEngineEnv(t, func(c *Config) { c.OpenOwnership = open })
		c, rc := e.as(pA, "POST", "/sessions", `{"launch_id":"own-a1",`+workerRuntime+`}`)
		if c != 200 {
			t.Fatalf("launch: %d %v", c, rc)
		}
		id := rc["id"].(string)
		seat := rc["seat"].(string)
		e.pid(id)
		want := map[bool]int{true: 200, false: 404}[open]
		if c, v := e.as(pB, "GET", "/sessions/"+id, ""); c != want {
			t.Errorf("open=%v other key reads: %d %v", open, c, v)
		}
		c, v := e.as(pB, "POST", "/seats/"+seat+"/send", `{"text":"hello","session":"`+id+`","queue":true}`)
		if (open && c != 202) || (!open && c != 404) {
			t.Errorf("open=%v other key seat send: %d %v", open, c, v)
		}
		c, v = e.as(pB, "GET", "/sessions", "")
		found := false
		for _, s := range v["sessions"].([]any) {
			found = found || s.(map[string]any)["id"] == id
		}
		if found != open {
			t.Errorf("open=%v other key list shows it: %v", open, found)
		}
		c, _ = e.as("", "GET", "/sessions/"+id, "") // tokenless caller
		if (c == 200) != open {
			t.Errorf("open=%v tokenless read: %d", open, c)
		}
		c, _ = e.as(pB, "DELETE", "/sessions/"+id, "")
		if (open && c != 204) || (!open && c != 403) {
			t.Errorf("open=%v other key close: %d", open, c)
		}
	}
}

package host

import "testing"

// Owner and chat opens accept caller context (for example consumer), stored like launch context and
// shown in views, so a consumer's chat can stamp its sessions the way its launcher does.
func TestOwnerOpensCarryContext(t *testing.T) {
	e := newOpenedByEnv(t)
	c, v := e.asOwner(pSession, "POST", "/seats/skills/sessions", `{"context":{"consumer":"tachyon","launched_by":"chat"}}`)
	if c != 200 {
		t.Fatalf("owner open with context: %d %v", c, v)
	}
	opened := v["id"].(string)
	c, v = e.asOwner(pSession, "POST", "/seats/chat/send", `{"text":"hi","context":{"consumer":"tachyon"}}`)
	if c != 202 {
		t.Fatalf("seat send that opens, with context: %d %v", c, v)
	}
	sent := v["session"].(string)
	for _, id := range []string{opened, sent} {
		st, err := e.h.Status(id)
		if err != nil || st.LaunchContext["consumer"] != "tachyon" {
			t.Fatalf("%s: context %v (%v)", id, st.LaunchContext, err)
		}
	}
	// It shows in the presence view like launch context.
	if c, v := e.asLauncher(pLaunchT, "GET", "/sessions/"+opened, ""); c != 200 || v["context"].(map[string]any)["consumer"] != "tachyon" {
		t.Fatalf("launcher view context: %d %v", c, v)
	}
	// The launch rule applies: a bad key is refused, nothing opens.
	if c, _ := e.asOwner(pSession, "POST", "/seats/skills/sessions", `{"context":{"Bad-Key":"x"}}`); c != 400 {
		t.Fatalf("bad context key: %d, want 400", c)
	}
	// A plain open (no body) still works.
	if c, _ := e.asOwner(pSession, "POST", "/seats/skills/sessions", ""); c != 200 {
		t.Fatalf("plain owner open: %d", c)
	}
}

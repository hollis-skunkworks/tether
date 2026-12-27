package host

import (
	"context"
	"net/http"
	"testing"

	libauth "github.com/hollis-labs/libs/security/auth"
)

// T2: the owner and chat surfaces (tether.session) follow session ownership and grants. On a shared
// engine Tachyon's session key must not read or steer an Ops-launched session, and Ops must not reach
// Tachyon's chat-opened session; each still reaches its own.
func TestOwnerScopeIsolatesConsumersOnOwnerAndChatRoutes(t *testing.T) {
	e := newOpenedByEnv(t)
	// A stub chat handler: reaching it means the scope let the request through.
	chatOK := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"chat": "ok"})
	})
	owner := serveAs(t, e.h.SessionHandler(chatOK))
	as := func(who, method, path, body string) int {
		t.Helper()
		c, _ := asVia(t, owner.URL, who, method, path, body)
		return c
	}

	c, v := e.asLauncher(pLaunchO, "POST", "/seats/skills/sessions", `{"launch_id":"launch-ops-t2"}`)
	if c != 200 && c != 202 {
		t.Fatalf("ops launch: %d %v", c, v)
	}
	ops := v["id"].(string)
	mine, _ := e.chatOpened() // opened through the owner route by pSession (opened_by)

	// Tachyon's session key: Ops' session is invisible and uncontrollable on every owner/chat route.
	for _, r := range []struct{ method, path, body string }{
		{"GET", "/sessions/" + ops, ""},
		{"GET", "/sessions/" + ops + "/logs", ""},
		{"POST", "/sessions/" + ops + "/stop", ""},
		{"DELETE", "/sessions/" + ops, ""},
		{"GET", "/chat/v1/agents/" + ops + "/conversation", ""},
		{"POST", "/chat/v1/agents/" + ops + "/conversation", "{}"},
		{"POST", "/seats/skills/send", `{"text":"steer","session":"` + ops + `"}`},
	} {
		if c := as(pSession, r.method, r.path, r.body); c != http.StatusNotFound {
			t.Errorf("tachyon %s %s on ops session: %d, want 404", r.method, r.path, c)
		}
	}
	// Its own chat-opened session stays fully reachable.
	if c := as(pSession, "GET", "/sessions/"+mine, ""); c != 200 {
		t.Errorf("tachyon GET own session: %d", c)
	}
	if c := as(pSession, "POST", "/chat/v1/agents/"+mine+"/conversation", "{}"); c != 200 {
		t.Errorf("tachyon chat to own session: %d", c)
	}
	// The reverse: Ops' key on the owner surface cannot reach Tachyon's chat session, but reaches its own.
	if c := as(pLaunchO, "GET", "/sessions/"+mine, ""); c != http.StatusNotFound {
		t.Errorf("ops GET tachyon session: %d, want 404", c)
	}
	if c := as(pLaunchO, "GET", "/sessions/"+ops, ""); c != 200 {
		t.Errorf("ops GET own session: %d", c)
	}
	// A grant carries over: pLaunchT holds control on pSession, so it reaches Tachyon's chat session.
	if c := as(pLaunchT, "POST", "/chat/v1/agents/"+mine+"/conversation", "{}"); c != 200 {
		t.Errorf("grantee chat to granted session: %d", c)
	}
	// The read grantee reads but cannot control.
	if c := as(pReader, "GET", "/sessions/"+mine, ""); c != 200 {
		t.Errorf("read grantee GET: %d", c)
	}
	if c := as(pReader, "POST", "/sessions/"+mine+"/stop", ""); c != http.StatusNotFound {
		t.Errorf("read grantee stop: %d, want 404", c)
	}

	// MCP tools use the same decision.
	ctxT := libauth.WithPrincipal(context.Background(), libauth.Principal{Verified: true, ID: pSession})
	if e.h.AllowSession(ctxT, ops, false) || !e.h.AllowSession(ctxT, mine, true) {
		t.Error("AllowSession (MCP tools) disagrees with the HTTP scope")
	}

	// Compatibility: an unverified caller (auth off) is the single host owner; owner_principals get full access.
	if c := as("", "GET", "/sessions/"+ops, ""); c != 200 {
		t.Errorf("unverified caller (auth off) GET: %d, want 200", c)
	}
	e.h.cfg.OwnerPrincipals = []string{"agent:host/operator"}
	if c := as("agent:host/operator", "POST", "/sessions/"+ops+"/stop", ""); c == http.StatusNotFound {
		t.Error("owner principal refused")
	}
}

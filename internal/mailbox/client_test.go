package mailbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestHTTPSourceSpeaksTheMessagingAPI(t *testing.T) {
	tokFile := filepath.Join(t.TempDir(), "messaging.token")
	if err := os.WriteFile(tokFile, []byte("tok-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var lastEventID, auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		switch {
		case r.URL.Path == "/v1/whoami":
			fmt.Fprint(w, `{"Kind":"endpoint","Address":"ops-lead.a1@agent-system","Principal":"session:tether/ops-lead/s1"}`)
		case r.URL.Path == "/v1/messages/msg_1":
			fmt.Fprint(w, `{"id":"msg_1","from":"pm@agent-system","to":"ops-lead.a1@agent-system","to_session":"s1","status":"queued","kind":"request","text":"body"}`)
		case r.URL.Path == "/v1/messages/msg_x":
			w.WriteHeader(404)
			fmt.Fprint(w, `{"code":"not_found"}`)
		case r.URL.Path == "/v1/messages":
			if r.URL.Query().Get("direction") != "received" {
				t.Errorf("list query %s", r.URL.RawQuery)
			}
			if r.URL.Query().Get("status") == "queued" {
				fmt.Fprint(w, `{"messages":[{"id":"msg_1","status":"queued","to":"ops-lead.a1@agent-system"}]}`)
				return
			}
			fmt.Fprint(w, `{"messages":[]}`)
		case r.URL.Path == "/v1/alerts":
			lastEventID = r.Header.Get("Last-Event-ID")
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "event: ready\ndata: {\"connection\":\"con_1\"}\n\n: ping\n\n")
			fmt.Fprint(w, "id: 41\nevent: alert\ndata: {\"id\":\"msg_1\",\"from\":\"pm@agent-system\",\"to\":\"ops-lead.a1@agent-system\",\"text\":\"body\",\"ref\":\"torque:CW-1\"}\n\n")
			fmt.Fprint(w, "id: 42\nevent: alert\ndata: {\"id\":\"msg_2\",\"from\":\"b@agent-system\",\"to\":\"ops-lead.a1@agent-system\",\"text\":\"b\"}\n\n")
		default:
			w.WriteHeader(500)
		}
	}))
	defer srv.Close()
	c := &HTTPSource{URL: srv.URL, TokenFile: tokFile}
	ctx := context.Background()

	addr, err := c.Whoami(ctx)
	if err != nil || addr != "ops-lead.a1@agent-system" || auth != "Bearer tok-1" {
		t.Fatalf("whoami %q %v auth %q", addr, err, auth)
	}
	m, err := c.Get(ctx, "msg_1")
	if err != nil || !m.Request() || !m.Unread() || m.ToSession != "s1" {
		t.Fatalf("get %+v %v", m, err)
	}
	if _, err := c.Get(ctx, "msg_x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("404: %v", err)
	}
	un, err := c.Unread(ctx)
	if err != nil || len(un) != 1 {
		t.Fatalf("unread %v %v", un, err)
	}
	// The renewed token is read on the next request.
	_ = os.WriteFile(tokFile, []byte("tok-2"), 0o600)
	var got []Alert
	err = c.Alerts(ctx, "40", func(a Alert) error { got = append(got, a); return nil })
	if err == nil || lastEventID != "40" || auth != "Bearer tok-2" {
		t.Fatalf("alerts end %v, Last-Event-ID %q, auth %q", err, lastEventID, auth)
	}
	if len(got) != 2 || got[0] != (Alert{Seq: "41", ID: "msg_1", From: "pm@agent-system", To: "ops-lead.a1@agent-system", Ref: "torque:CW-1"}) || got[1].Seq != "42" {
		t.Fatalf("alerts %+v", got)
	}
}

func TestHTTPSourceReportsMissingTokenAndRefusals(t *testing.T) {
	c := &HTTPSource{URL: "http://127.0.0.1:1", TokenFile: filepath.Join(t.TempDir(), "none")}
	if _, err := c.Whoami(context.Background()); err == nil {
		t.Fatal("no token file should fail")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(403)
		fmt.Fprint(w, `{"code":"forbidden","message":"no endpoint for principal"}`)
	}))
	defer srv.Close()
	tok := filepath.Join(t.TempDir(), "t")
	_ = os.WriteFile(tok, []byte("x"), 0o600)
	c = &HTTPSource{URL: srv.URL, TokenFile: tok}
	if _, err := c.Whoami(context.Background()); err == nil || !contains(err.Error(), "403") {
		t.Fatalf("403: %v", err)
	}
	if err := c.Alerts(context.Background(), "", func(Alert) error { return nil }); err == nil || !contains(err.Error(), "403") {
		t.Fatalf("alerts 403: %v", err)
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// An instance is ready only on its own endpoint: whoami answering another principal (a shared seat
// endpoint) or another name is refused.
func TestHTTPSourceExpectRefusesASharedEndpoint(t *testing.T) {
	tok := filepath.Join(t.TempDir(), "t")
	_ = os.WriteFile(tok, []byte("x"), 0o600)
	answer := `{"Kind":"endpoint","Address":"ops-lead@agent-system","Principal":"agent:agent-system/ops-lead"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, answer) }))
	defer srv.Close()
	want := "session:tether/ops-lead/s1"
	c := &HTTPSource{URL: srv.URL, TokenFile: tok, Expect: func(addr, p string) error {
		if p != want {
			return fmt.Errorf("endpoint_not_instance: %s bound to %s", addr, p)
		}
		return nil
	}}
	if _, err := c.Whoami(context.Background()); err == nil || !contains(err.Error(), "endpoint_not_instance") {
		t.Fatalf("shared endpoint accepted: %v", err)
	}
	answer = `{"Kind":"endpoint","Address":"ops-lead.a1@agent-system","Principal":"` + want + `"}`
	if a, err := c.Whoami(context.Background()); err != nil || a != "ops-lead.a1@agent-system" {
		t.Fatalf("own endpoint: %q %v", a, err)
	}
}

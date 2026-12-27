package host

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	libauth "github.com/hollis-labs/libs/security/auth"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// Sessions opened through the owner or chat routes (tether.session) carry the guard-verified opener
// as opened_by. A launch key reaches them only through an explicit grant naming that principal as owner.
const (
	pSession = "agent:tachyon/session" // Tachyon's tether.session key (chat, owner routes)
	pLaunchT = "agent:tachyon/launch"  // Tachyon's tether.launch key, granted on pSession
	pLaunchO = "agent:ops/launcher"    // Ops's tether.launch key, no grant
	pReader  = "agent:tachyon/monitor" // read-only grantee on pSession
)

var openedByGrants = []LaunchGrant{
	{Grantee: pLaunchT, Owner: pSession, Access: "control"},
	{Grantee: pReader, Owner: pSession, Access: "read"},
}

// openedByEnv is one host on a fixed boot and root, so a restart is a new Host over the same files.
type openedByEnv struct {
	t       *testing.T
	boot    string
	root    string
	h       *Host
	svc     *chat.Service
	bus     *lifecycle.Bus
	owner   *httptest.Server // the tether.session owner routes
	launch  *httptest.Server // /launch/v1
	journal *lifecycle.Journal
	log     streamhub.Log // the chat store outlives a restart, as the host's durable store does
	ctl     chat.Control
	mu      sync.Mutex
	pre     map[string]string // session -> principal seen by the pre-start hook
	evPrinc map[string][]string
	// grants and the guards in front of each surface; nil guard: serveAs (a verified test principal).
	grants      []LaunchGrant
	ownerGuard  func(http.Handler) http.Handler
	launchGuard func(http.Handler) http.Handler
	// consumerGuard is Config.ConsumerGuard.
	consumerGuard string
}

func newOpenedByEnv(t *testing.T, opts ...func(*openedByEnv)) *openedByEnv {
	t.Helper()
	boot := t.TempDir()
	writeSeat(t, boot, "skills", "concurrent")
	writeSeat(t, boot, "chat", "concurrent")
	e := &openedByEnv{t: t, boot: boot, root: t.TempDir(), log: streamhub.NewMemoryLog(), ctl: memstore.NewControl(), grants: openedByGrants}
	for _, o := range opts {
		o(e)
	}
	e.start()
	return e
}

func (e *openedByEnv) serve(guard func(http.Handler) http.Handler, h http.Handler) *httptest.Server {
	if guard == nil {
		return serveAs(e.t, h)
	}
	srv := httptest.NewServer(guard(h))
	e.t.Cleanup(srv.Close)
	return srv
}

func (e *openedByEnv) start() {
	t := e.t
	t.Helper()
	e.pre, e.evPrinc = map[string]string{}, map[string][]string{}
	bus := lifecycle.New(lifecycle.Options{Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Backoff: time.Millisecond})
	bus.AddPreStart("probe", lifecycle.PreStartFunc(func(_ context.Context, p lifecycle.PreStart) (map[string]string, error) {
		e.mu.Lock()
		e.pre[p.Session] = p.Principal
		e.mu.Unlock()
		return nil, nil
	}))
	bus.Subscribe("probe", lifecycle.SubscriberFunc(func(_ context.Context, ev lifecycle.Event) error {
		e.mu.Lock()
		e.evPrinc[ev.Session] = append(e.evPrinc[ev.Session], ev.Principal)
		e.mu.Unlock()
		return nil
	}))
	h, err := New(Config{BootRoot: e.boot, Root: e.root, Lifecycle: bus, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}, LaunchGrants: e.grants, ConsumerGuard: e.consumerGuard})
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: e.log, Control: h.Control(e.ctl)})
	if err != nil {
		t.Fatal(err)
	}
	h.SetService(svc)
	journal := lifecycle.NewJournal(1000, "test")
	bus.Subscribe("journal", journal)
	l, err := h.NewLauncher(journal)
	if err != nil {
		t.Fatal(err)
	}
	e.h, e.svc, e.bus, e.journal = h, svc, bus, journal
	e.owner = e.serve(e.ownerGuard, h.SessionHandler(http.NotFoundHandler()))
	e.launch = e.serve(e.launchGuard, l.Handler())
	t.Cleanup(e.stop)
}

func (e *openedByEnv) stop() {
	if e.h == nil {
		return
	}
	e.owner.Close()
	e.launch.Close()
	e.h.BeginShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = e.svc.Close(ctx)
	e.h.Shutdown()
	e.bus.Close(time.Second)
	e.h = nil
}

func (e *openedByEnv) restart() { e.stop(); e.start() }

func (e *openedByEnv) asOwner(who, method, path, body string) (int, map[string]any) {
	e.t.Helper()
	return asVia(e.t, e.owner.URL, who, method, path, body)
}

func (e *openedByEnv) asLauncher(who, method, path, body string) (int, map[string]any) {
	e.t.Helper()
	return asVia(e.t, e.launch.URL, who, method, path, body)
}

// chatOpened opens one session through each owner route as the session key: the seat open and the
// chat/owner send that opens a session.
func (e *openedByEnv) chatOpened() (opened, sent string) {
	e.t.Helper()
	c, v := e.asOwner(pSession, "POST", "/seats/skills/sessions", "")
	if c != 200 {
		e.t.Fatalf("owner open: %d %v", c, v)
	}
	opened = v["id"].(string)
	c, v = e.asOwner(pSession, "POST", "/seats/chat/send", `{"text":"hello from chat"}`)
	if c != 202 {
		e.t.Fatalf("owner send that opens: %d %v", c, v)
	}
	sent = v["session"].(string)
	for _, id := range []string{opened, sent} {
		st, err := e.h.Status(id)
		if err != nil || st.OpenedBy != pSession || st.Principal != "" || st.LaunchID != "" {
			e.t.Fatalf("%s: opened_by %q principal %q launch %q (%v)", id, st.OpenedBy, st.Principal, st.LaunchID, err)
		}
	}
	return opened, sent
}

func listed(v map[string]any, id string) bool {
	ss, _ := v["sessions"].([]any)
	for _, s := range ss {
		if m, _ := s.(map[string]any); m["id"] == id {
			return true
		}
	}
	return false
}

func seatListed(v map[string]any, id string) bool {
	rows, _ := v["seats"].([]any)
	for _, r := range rows {
		if m, _ := r.(map[string]any); listed(m, id) {
			return true
		}
	}
	return false
}

// checkGranted proves the control grantee reads, sends and controls the session, and the read grantee only reads.
func (e *openedByEnv) checkGranted(id, seat, tag string) {
	t := e.t
	t.Helper()
	for _, p := range []string{"", "/capabilities", "/readiness", "/checkpoints", "/turns"} {
		for _, who := range []string{pLaunchT, pReader} {
			if c, v := e.asLauncher(who, "GET", "/sessions/"+id+p, ""); c != 200 {
				t.Errorf("%s: grantee %s GET %s: %d %v", tag, who, p, c, v)
			}
		}
	}
	for _, who := range []string{pLaunchT, pReader} {
		if _, v := e.asLauncher(who, "GET", "/sessions", ""); !listed(v, id) {
			t.Errorf("%s: grantee %s list misses %s: %v", tag, who, id, v)
		}
		if _, v := e.asLauncher(who, "GET", "/seats", ""); !seatListed(v, id) {
			t.Errorf("%s: grantee %s seats miss %s: %v", tag, who, id, v)
		}
	}
	if c, v := e.asLauncher(pLaunchT, "POST", "/sessions/"+id+"/send", `{"text":"steer","mode":"queue","client_request_id":"`+tag+`-steer"}`); c != 202 {
		t.Errorf("%s: control grantee engine send: %d %v", tag, c, v)
	}
	if c, v := e.asLauncher(pLaunchT, "POST", "/seats/"+seat+"/send", `{"text":"report","session":"`+id+`","queue":true,"client_request_id":"`+tag+`-seat","sender":"tachyon-child"}`); c != 202 {
		t.Errorf("%s: control grantee seat send: %d %v", tag, c, v)
	}
	if c, v := e.asLauncher(pReader, "POST", "/sessions/"+id+"/send", `{"text":"x","mode":"queue"}`); c != 403 {
		t.Errorf("%s: read grantee controlled: %d %v", tag, c, v)
	}
	if c, v := e.asLauncher(pReader, "POST", "/seats/"+seat+"/send", `{"text":"x","session":"`+id+`","queue":true}`); c != 404 {
		t.Errorf("%s: read grantee seat send: %d %v", tag, c, v)
	}
}

// checkUnreachable proves a principal reaches nothing of the session: reads look like a missing id,
// controls are forbidden, seat send is not found, lists and events omit it.
func (e *openedByEnv) checkUnreachable(who, id, seat, tag string) {
	t := e.t
	t.Helper()
	for _, p := range []string{"", "/capabilities", "/readiness", "/checkpoints", "/turns"} {
		if c, v := e.asLauncher(who, "GET", "/sessions/"+id+p, ""); c != 404 || v["code"] != "not_found" {
			t.Errorf("%s: %q GET %s: %d %v", tag, who, p, c, v)
		}
	}
	for _, p := range []string{"/send", "/nudge", "/interrupt", "/stop", "/checkpoint", "/wake", "/start"} {
		if c, _ := e.asLauncher(who, "POST", "/sessions/"+id+p, `{"text":"x","mode":"queue"}`); c != 403 {
			t.Errorf("%s: %q POST %s: %d", tag, who, p, c)
		}
	}
	if c, v := e.asLauncher(who, "POST", "/seats/"+seat+"/send", `{"text":"x","session":"`+id+`","queue":true}`); c != 404 {
		t.Errorf("%s: %q seat send: %d %v", tag, who, c, v)
	}
	if c, _ := e.asLauncher(who, "DELETE", "/sessions/"+id, ""); c != 403 {
		t.Errorf("%s: %q close: %d", tag, who, c)
	}
	if _, v := e.asLauncher(who, "GET", "/sessions?include_closed=1", ""); listed(v, id) {
		t.Errorf("%s: %q list shows %s", tag, who, id)
	}
	if _, v := e.asLauncher(who, "GET", "/seats", ""); seatListed(v, id) {
		t.Errorf("%s: %q seats show %s", tag, who, id)
	}
	if _, v := e.asLauncher(who, "GET", "/events?limit=1000", ""); eventsOf(v, id) != 0 {
		t.Errorf("%s: %q sees events of %s", tag, who, id)
	}
}

func eventsOf(v map[string]any, id string) int {
	n := 0
	evs, _ := v["events"].([]any)
	for _, ev := range evs {
		m, _ := ev.(map[string]any)
		if inner, ok := m["event"].(map[string]any); ok {
			m = inner
		}
		if m["session"] == id {
			n++
		}
	}
	return n
}

func TestOpenedByGrantReachesChatOpenedSessions(t *testing.T) {
	e := newOpenedByEnv(t)
	opened, sent := e.chatOpened()
	seatOf := map[string]string{opened: "skills", sent: "chat"}
	for id, seat := range seatOf {
		e.checkGranted(id, seat, "granted-"+seat)
		// Ops's launch key and an unauthenticated launcher reach nothing.
		e.checkUnreachable(pLaunchO, id, seat, "ops-"+seat)
		e.checkUnreachable("", id, seat, "anonymous-"+seat)
	}
	// Grantees see the owner's lifecycle events (read covers the owner's events).
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, v := e.asLauncher(pReader, "GET", "/events?limit=1000", "")
		if eventsOf(v, opened) > 0 && eventsOf(v, sent) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("grantee events miss the chat-opened sessions: %v", v)
		}
		time.Sleep(50 * time.Millisecond)
	}
	// The opener is the guard's principal, never the body: a body naming another opener changes nothing.
	c, v := e.asOwner(pReader, "POST", "/seats/skills/sessions", `{"opened_by":"`+pSession+`","principal":"`+pSession+`"}`)
	if c != 200 {
		t.Fatalf("owner open with extra fields: %d %v", c, v)
	}
	if st, _ := e.h.Status(v["id"].(string)); st.OpenedBy != pReader || st.Principal != "" {
		t.Fatalf("body chose the opener: opened_by %q principal %q", st.OpenedBy, st.Principal)
	}
	e.checkUnreachable(pLaunchT, v["id"].(string), "skills", "foreign-opener")
	// Control includes close.
	if c, _ := e.asLauncher(pLaunchT, "DELETE", "/sessions/"+sent, ""); c != 204 {
		t.Fatalf("control grantee close: %d", c)
	}
	if st, _ := e.h.Status(sent); !st.Archived {
		t.Fatal("close did not archive")
	}
}

// Same-principal equality holds only when one key really is both: a principal that opened a session
// on the owner routes and also reaches /launch/v1 (a tether.* key) controls it without a grant.
func TestOpenedBySamePrincipalNeedsNoGrant(t *testing.T) {
	e := newOpenedByEnv(t)
	opened, _ := e.chatOpened()
	if c, v := e.asLauncher(pSession, "POST", "/sessions/"+opened+"/send", `{"text":"self","mode":"queue","client_request_id":"self-1"}`); c != 202 {
		t.Fatalf("same principal: %d %v", c, v)
	}
}

// Background opens (mailbox, monitor) and opens with no authenticated guard record no opener and stay
// unreachable by every launch key and grant.
func TestOpenedByBackgroundAndUnauthenticatedOpensStayUnreachable(t *testing.T) {
	e := newOpenedByEnv(t)
	bg, err := e.h.OpenSession(context.Background(), "skills")
	if err != nil {
		t.Fatal(err)
	}
	res, err := e.h.SendToSeatQueued(context.Background(), "chat", "", "mailbox delivery", true)
	if err != nil {
		t.Fatal(err)
	}
	bgSend := res.Session
	c, v := e.asOwner("", "POST", "/seats/skills/sessions", "")
	if c != 200 {
		t.Fatalf("unauthenticated owner open: %d %v", c, v)
	}
	anon := v["id"].(string)
	for id, seat := range map[string]string{bg.ID: "skills", bgSend: "chat", anon: "skills"} {
		if st, _ := e.h.Status(id); st.OpenedBy != "" {
			t.Fatalf("%s: opened_by %q", id, st.OpenedBy)
		}
		for _, who := range []string{pLaunchT, pReader, pLaunchO, pSession, ""} {
			e.checkUnreachable(who, id, seat, "background")
		}
	}
}

// opened_by is on the persisted record: after a host restart the grant still reaches the session, and
// a record written before the field existed (no opened_by) stays unreachable.
func TestOpenedBySurvivesRestartAndOldRecordsStayUnreachable(t *testing.T) {
	e := newOpenedByEnv(t)
	opened, sent := e.chatOpened()
	e.stop()
	// Strip opened_by from one record, as the previous version wrote it.
	path := filepath.Join(e.root, "data", "sessions.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var recs []map[string]any
	if err := json.Unmarshal(raw, &recs); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, r := range recs {
		if r["opened_by"] == pSession {
			found++
		}
		if r["id"] == sent {
			delete(r, "opened_by")
		}
	}
	if found != 2 {
		t.Fatalf("opened_by not persisted: %s", raw)
	}
	b, _ := json.Marshal(recs)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	e.start()
	if st, err := e.h.Status(opened); err != nil || st.OpenedBy != pSession {
		t.Fatalf("after restart: %q %v", st.OpenedBy, err)
	}
	e.checkGranted(opened, "skills", "restart")
	e.checkUnreachable(pLaunchO, opened, "skills", "restart-ops")
	for _, who := range []string{pLaunchT, pReader, pLaunchO, pSession} {
		e.checkUnreachable(who, sent, "chat", "pre-upgrade")
	}
}

// lifecycle_bindings reads only the launch Principal: a chat-opened session has none on its record, its
// pre-start call or any lifecycle event, so no binding (an Ops hook bound to any principal) selects it.
func TestOpenedByLeavesLifecyclePrincipalEmpty(t *testing.T) {
	e := newOpenedByEnv(t)
	opened, sent := e.chatOpened()
	// A launched session still carries its launch principal, for contrast.
	c, v := e.asLauncher(pLaunchO, "POST", "/seats/skills/sessions", `{"launch_id":"launch-ops-1"}`)
	if c != 200 {
		t.Fatalf("ops launch: %d %v", c, v)
	}
	ops := v["id"].(string)
	if st, _ := e.h.Status(ops); st.Principal != pLaunchO || st.OpenedBy != "" {
		t.Fatalf("launched session: principal %q opened_by %q", st.Principal, st.OpenedBy)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		_, a := e.pre[opened]
		_, b := e.pre[sent]
		_, o := e.pre[ops]
		e.mu.Unlock()
		if a && b && o {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pre-start not observed: %v", e.pre)
		}
		time.Sleep(20 * time.Millisecond)
	}
	opsSel := func(s lifecycle.Subject) bool { return s.Principal != "" && s.Principal == pLaunchO }
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, id := range []string{opened, sent} {
		if p := e.pre[id]; p != "" {
			t.Errorf("%s: pre-start principal %q", id, p)
		}
		if len(e.evPrinc[id]) == 0 {
			t.Errorf("%s: no events", id)
		}
		for _, p := range e.evPrinc[id] {
			if p != "" || opsSel(lifecycle.Subject{Session: id, Principal: p}) {
				t.Errorf("%s: event principal %q", id, p)
			}
		}
	}
	if e.pre[ops] != pLaunchO {
		t.Errorf("launched pre-start principal %q", e.pre[ops])
	}
}

// What launch-API readers get from GET /launch/v1/events for a chat-opened session, under the per-reader
// redaction rule (launcherEntries): only the LEDGERED launch owner reads an event as recorded, with the
// transcript ref's #native=<native id>. Everyone else, which means grantees on ledgered and chat-opened
// sessions alike, and the opener itself reading its own chat-opened session (same principal, both
// scopes), gets the transcript locator without the native reference. Access (which sessions' events are
// listed) follows ownerOf, so grants reach chat-opened sessions; output shaping deliberately keeps the
// ledger-only owner. Parity: chat-opened entries carry no key that ledgered entries lack, and no
// principal, launch_id or opened_by. Each reader sees events of its authorized sessions only.
func TestOpenedByGranteeEventsOfChatOpenedSession(t *testing.T) {
	e := newOpenedByEnv(t)
	opened, sent := e.chatOpened()
	// Sessions none of these readers is authorized on: an Ops launch and another session key's chat.
	c, v := e.asLauncher(pLaunchO, "POST", "/seats/skills/sessions", `{"launch_id":"launch-ops-ev1"}`)
	if c != 200 {
		t.Fatalf("ops launch: %d %v", c, v)
	}
	foreignLaunch := v["id"].(string)
	c, v = e.asOwner("agent:other/session", "POST", "/seats/skills/sessions", "")
	if c != 200 {
		t.Fatalf("foreign chat open: %d %v", c, v)
	}
	foreignChat := v["id"].(string)
	// A ledgered session of the same owner: pSession launching on /launch/v1 (a key holding both scopes).
	c, v = e.asLauncher(pSession, "POST", "/seats/skills/sessions", `{"launch_id":"launch-ledg-1"}`)
	if c != 200 {
		t.Fatalf("ledgered launch: %d %v", c, v)
	}
	ledgered := v["id"].(string)
	deadline := time.Now().Add(10 * time.Second)
	// Let each agent start so it has a native reference, then close it (a control grant may), so its
	// Closed event carries the transcript ref.
	nativeID := map[string]string{}
	for _, id := range []string{opened, ledgered} {
		for {
			if st, _ := e.h.Status(id); st.NativeRef != "" {
				nativeID[id] = st.NativeRef
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s never got a native reference", id)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if c, _ := e.asLauncher(pLaunchT, "DELETE", "/sessions/"+id, ""); c != 204 {
			t.Fatalf("close %s: %d", id, c)
		}
	}
	journal := map[string][]lifecycle.Entry{}
	for {
		all, _, _ := e.journal.Since(0, 500, nil)
		journal = map[string][]lifecycle.Entry{}
		closed, foreign := 0, 0
		for _, en := range all {
			if en.Session == foreignLaunch || en.Session == foreignChat {
				foreign++
			}
			if en.Session == opened || en.Session == ledgered {
				journal[en.Session] = append(journal[en.Session], en)
				if en.Kind == lifecycle.Closed {
					closed++
				}
			}
		}
		if closed == 2 && foreign > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("closed events not journaled")
		}
		time.Sleep(20 * time.Millisecond)
	}
	for id, evs := range journal {
		raw, _ := json.Marshal(evs)
		if !strings.Contains(string(raw), "#native="+nativeID[id]) {
			t.Fatalf("journal of %s holds no native ref; the redaction assertions would be vacuous", id)
		}
	}
	// pSession is the ledgered session's launch owner, and the chat-opened session's opener (dual scope).
	for _, who := range []string{pLaunchT, pReader, pSession} {
		full := func(id string) bool { return who == pSession && id == ledgered }
		req, _ := http.NewRequest("GET", e.launch.URL+"/events?limit=500", nil)
		req.Header.Set("X-Test-Principal", who)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Events []json.RawMessage `json:"events"`
		}
		err = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		got := map[string][]json.RawMessage{}
		keys := map[string]map[string]bool{opened: {}, ledgered: {}}
		for _, raw := range body.Events {
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			id, _ := m["session"].(string)
			// Only authorized sessions: the owner's chat-opened and ledgered ones, nothing of anyone else.
			if id != opened && id != sent && id != ledgered {
				t.Errorf("%s: sees event %v of unauthorized session %s", who, m["kind"], id)
				continue
			}
			if id == sent {
				continue
			}
			got[id] = append(got[id], raw)
			for k := range m {
				keys[id][k] = true
			}
			if id == ledgered && (m["principal"] != pSession || m["launch_id"] != "launch-ledg-1") {
				t.Errorf("%s: ledgered event %v: principal %v launch_id %v", who, m["kind"], m["principal"], m["launch_id"])
			}
		}
		for _, id := range []string{opened, ledgered} {
			if len(got[id]) != len(journal[id]) || len(got[id]) == 0 {
				t.Fatalf("%s: %d events of %s, journal has %d", who, len(got[id]), id, len(journal[id]))
			}
			all := ""
			for i, en := range journal[id] {
				if !full(id) {
					en.TranscriptRef = withoutNativeRef(en.TranscriptRef)
				}
				w, _ := json.Marshal(en)
				if string(w) != string(got[id][i]) {
					t.Errorf("%s: event %d of %s:\n got %s\nwant %s", who, i, id, got[id][i], w)
				}
				all += string(got[id][i])
			}
			hasNative := strings.Contains(all, "#native=") || strings.Contains(all, nativeID[id])
			switch {
			case full(id) && !strings.Contains(all, "#native="+nativeID[id]):
				t.Errorf("%s: the ledgered launch owner lost the native ref of %s", who, id)
			case !full(id) && hasNative:
				t.Errorf("%s: native ref or native id of %s leaked: %s", who, id, all)
			}
		}
		// Parity: no more than a reader gets on a ledgered session. Every key of the chat-opened events also
		// appears on the ledgered ones, and the launch principal, launch id and opener are absent.
		for k := range keys[opened] {
			if !keys[ledgered][k] {
				t.Errorf("%s: chat-opened events carry %q, which ledgered events do not", who, k)
			}
		}
		for _, k := range []string{"principal", "launch_id", "opened_by"} {
			if keys[opened][k] {
				t.Errorf("%s: chat-opened events carry %s", who, k)
			}
		}
	}
}

// offModeGuard is the real libauth guard in auth-off mode: it stamps a synthetic, unverified operator
// principal (libauth.OffModePrincipalID) on every request.
func offModeGuard(t *testing.T) func(http.Handler) http.Handler {
	t.Helper()
	g, err := libauth.New(libauth.Config{Mode: libauth.ModeOff, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return g.Middleware
}

// stampUnverified stands in for a guard that put a principal on the request without verifying it.
func stampUnverified(id string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(libauth.WithPrincipal(r.Context(), libauth.Principal{Verified: false, ID: id})))
		})
	}
}

// ownerOpens opens one session through each owner route (seat open, send that opens) as whatever the
// owner guard stamps, and checks no opener was recorded.
func (e *openedByEnv) ownerOpens() (opened, sent string) {
	e.t.Helper()
	c, v := e.asOwner("", "POST", "/seats/skills/sessions", "")
	if c != 200 {
		e.t.Fatalf("owner open: %d %v", c, v)
	}
	opened = v["id"].(string)
	c, v = e.asOwner("", "POST", "/seats/chat/send", `{"text":"hello"}`)
	if c != 202 {
		e.t.Fatalf("owner send that opens: %d %v", c, v)
	}
	sent = v["session"].(string)
	for _, id := range []string{opened, sent} {
		if st, err := e.h.Status(id); err != nil || st.OpenedBy != "" {
			e.t.Fatalf("%s: opened_by %q (%v)", id, st.OpenedBy, err)
		}
	}
	return opened, sent
}

// An auth-off host (the real guard, which stamps a non-empty synthetic operator principal that is not
// verified) records no opened_by. Its chat-opened sessions are unreachable: by the off-mode caller on the
// launch surface (same synthetic id, no equality), and by a verified launch key even with a grant that
// names the synthetic operator or "anonymous" as owner.
func TestOpenedByAuthOffHostRecordsNoOpener(t *testing.T) {
	synthGrants := append([]LaunchGrant{
		{Grantee: pLaunchT, Owner: libauth.OffModePrincipalID, Access: "control"},
		{Grantee: pLaunchO, Owner: "anonymous", Access: "control"},
	}, openedByGrants...)
	t.Run("both surfaces auth-off", func(t *testing.T) {
		e := newOpenedByEnv(t, func(e *openedByEnv) {
			e.grants, e.ownerGuard, e.launchGuard = synthGrants, offModeGuard(t), offModeGuard(t)
		})
		opened, sent := e.ownerOpens()
		e.checkUnreachable("", opened, "skills", "off-mode caller")
		e.checkUnreachable("", sent, "chat", "off-mode caller")
	})
	t.Run("granted launch key", func(t *testing.T) {
		e := newOpenedByEnv(t, func(e *openedByEnv) { e.grants, e.ownerGuard = synthGrants, offModeGuard(t) })
		opened, sent := e.ownerOpens()
		for _, who := range []string{pLaunchT, pLaunchO, pReader, pSession, libauth.OffModePrincipalID, ""} {
			e.checkUnreachable(who, opened, "skills", "off-mode open")
			e.checkUnreachable(who, sent, "chat", "off-mode open")
		}
	})
}

// A principal on the request that the guard did not verify (permissive mode stamps none; this stands in
// for any unverified one) is never recorded as the opener, even when it names a real session key.
func TestOpenedByUnverifiedPrincipalRecordsNoOpener(t *testing.T) {
	e := newOpenedByEnv(t, func(e *openedByEnv) { e.ownerGuard = stampUnverified(pSession) })
	opened, sent := e.ownerOpens()
	for _, who := range []string{pLaunchT, pReader, pLaunchO, pSession, ""} {
		e.checkUnreachable(who, opened, "skills", "unverified")
		e.checkUnreachable(who, sent, "chat", "unverified")
	}
}

// opened_by is checked again when matched: a record that carries an empty, "anonymous" or synthetic
// off-mode opener (hand-edited, or written by a build without the write-side check) reaches no one, even
// with a grant naming that id as owner.
func TestOpenedByInvalidStoredOpenerIsNeverMatched(t *testing.T) {
	e := newOpenedByEnv(t, func(e *openedByEnv) {
		e.grants = append([]LaunchGrant{
			{Grantee: pLaunchT, Owner: libauth.OffModePrincipalID, Access: "control"},
			{Grantee: pLaunchO, Owner: "anonymous", Access: "control"},
		}, openedByGrants...)
	})
	opened, _ := e.chatOpened()
	for _, bad := range []string{libauth.OffModePrincipalID, "anonymous", ""} {
		e.h.session(opened).update(func(r *Record) { r.OpenedBy = bad })
		for _, who := range []string{pLaunchT, pLaunchO, pReader, libauth.OffModePrincipalID, ""} {
			e.checkUnreachable(who, opened, "skills", "stored "+bad)
		}
	}
	// Restored, the grant works again (the check is on the value, not a latch).
	e.h.session(opened).update(func(r *Record) { r.OpenedBy = pSession })
	e.checkGranted(opened, "skills", "restored")
}

// The MCP tool tether_session_launch (cmd/tether/tools.go) opens through OpenSessionByCaller with the MCP
// request's context. A guard-verified opener on that context is recorded as opened_by, the same rule as the
// owner routes, so a control grant on that opener reads and closes the session. An unrelated key, and
// opens whose context carries no principal, an unverified one or the auth-off synthetic one, get nothing.
func TestOpenedByMCPOpenRecordsVerifiedOpener(t *testing.T) {
	e := newOpenedByEnv(t)
	mcpCtx := func(p libauth.Principal) context.Context { return libauth.WithPrincipal(context.Background(), p) }
	st, err := e.h.OpenSessionByCaller(mcpCtx(libauth.Principal{Verified: true, ID: pSession, Scopes: []string{"tether.mcp", "tether.session"}}), "skills")
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := e.h.Status(st.ID); got.OpenedBy != pSession || got.Principal != "" {
		t.Fatalf("MCP open: opened_by %q principal %q", got.OpenedBy, got.Principal)
	}
	e.checkGranted(st.ID, "skills", "mcp")
	e.checkUnreachable(pLaunchO, st.ID, "skills", "mcp-unrelated")
	if c, _ := e.asLauncher(pLaunchT, "DELETE", "/sessions/"+st.ID, ""); c != 204 {
		t.Fatalf("control grantee close of MCP-opened session: %d", c)
	}
	// No opener: a background context, an unverified principal, and the auth-off synthetic operator
	// (unverified as the guard stamps it, and even if something marked it verified).
	for name, ctx := range map[string]context.Context{
		"background":        context.Background(),
		"unverified":        mcpCtx(libauth.Principal{Verified: false, ID: pSession}),
		"off-mode":          mcpCtx(libauth.Principal{Verified: false, ID: libauth.OffModePrincipalID, Kind: libauth.KindOperator}),
		"off-mode verified": mcpCtx(libauth.Principal{Verified: true, ID: libauth.OffModePrincipalID, Kind: libauth.KindOperator}),
	} {
		st, err := e.h.OpenSessionByCaller(ctx, "skills")
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := e.h.Status(st.ID); got.OpenedBy != "" {
			t.Fatalf("%s: opened_by %q", name, got.OpenedBy)
		}
		for _, who := range []string{pLaunchT, pReader, pLaunchO, pSession, libauth.OffModePrincipalID} {
			e.checkUnreachable(who, st.ID, "skills", "mcp "+name)
		}
	}
}

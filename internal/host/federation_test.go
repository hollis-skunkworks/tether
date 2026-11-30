package host

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/seat-host/internal/federation"
	"github.com/hollis-skunkworks/seat-host/internal/messaging"
)

// peerListener is a host's -peer-addr listener on a fixed loopback port, so it can go down
// (connection refused) and come back on the same address. Its handler is set once the host exists.
type peerListener struct {
	t    *testing.T
	addr string
	h    atomic.Value // http.Handler
	mu   sync.Mutex
	srv  *http.Server
}

func newPeerListener(t *testing.T) *peerListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &peerListener{t: t, addr: ln.Addr().String()}
	p.serve(ln)
	t.Cleanup(p.down)
	return p
}

func (p *peerListener) url() string { return "http://" + p.addr }

func (p *peerListener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h, _ := p.h.Load().(http.Handler)
	if h == nil {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	h.ServeHTTP(w, r)
}

func (p *peerListener) serve(ln net.Listener) {
	p.mu.Lock()
	defer p.mu.Unlock()
	srv := &http.Server{Handler: p}
	p.srv = srv
	go func() { _ = srv.Serve(ln) }()
}

func (p *peerListener) down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.srv != nil {
		_ = p.srv.Close()
		p.srv = nil
	}
}

func (p *peerListener) up() {
	p.t.Helper()
	var ln net.Listener
	var err error
	for i := 0; i < 50; i++ {
		if ln, err = net.Listen("tcp", p.addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		p.t.Fatal(err)
	}
	p.serve(ln)
}

type fedNode struct {
	*msgEnv
	name string
	pl   *peerListener
}

// fedRoot is a data root with peers.json (when peers is not nil) and fast retries.
func fedRoot(t *testing.T, peers []federation.PeerConfig) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "data", "messaging.json"), []byte(`{"retry_millis":150,"tick_millis":50,"hop_limit":3}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if peers != nil {
		b, _ := json.Marshal(federation.File{Peers: peers})
		if err := os.WriteFile(filepath.Join(root, "data", "peers.json"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func writeToken(t *testing.T, dir, name, tok string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(tok+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func startFed(t *testing.T, name string, pl *peerListener, root string) *fedNode {
	t.Helper()
	e := newMsgEnvAs(t, "", root, true, nil, name)
	if h := e.h.PeerHandler(); h != nil {
		pl.h.Store(h)
	}
	return &fedNode{msgEnv: e, name: name, pl: pl}
}

const (
	tokAlphaToBeta = "alpha-presents-this-to-beta-0123456789"
	tokBetaToAlpha = "beta-presents-this-to-alpha-9876543210"
)

// fedPair is two hosts, alpha and beta, that list each other.
func fedPair(t *testing.T) (alpha, beta *fedNode) {
	t.Helper()
	sec := t.TempDir()
	a2b, b2a := writeToken(t, sec, "a2b", tokAlphaToBeta), writeToken(t, sec, "b2a", tokBetaToAlpha)
	pa, pb := newPeerListener(t), newPeerListener(t)
	ra := fedRoot(t, []federation.PeerConfig{{Instance: "beta", URL: pb.url(), SendTokenFile: a2b, AcceptTokenFile: b2a}})
	rb := fedRoot(t, []federation.PeerConfig{{Instance: "alpha", URL: pa.url(), SendTokenFile: b2a, AcceptTokenFile: a2b}})
	return startFed(t, "alpha", pa, ra), startFed(t, "beta", pb, rb)
}

// get calls the owner API.
func (e *msgEnv) get(path string) (int, map[string]any) {
	e.t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	r.Header.Set("Authorization", "Bearer host-token")
	w := httptest.NewRecorder()
	e.handler.ServeHTTP(w, r)
	var v map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &v)
	return w.Code, v
}

// listSeatsResult is list_seats' whole structured answer.
func (e *msgEnv) listSeatsResult(sessionID string) map[string]any {
	e.t.Helper()
	v := e.rpc(sessionID, "tools/call", toolListSeats, map[string]any{})
	res, _ := v["result"].(map[string]any)
	sc, _ := res["structuredContent"].(map[string]any)
	return sc
}

func (e *msgEnv) listSeats(sessionID string) []map[string]any {
	e.t.Helper()
	sc := e.listSeatsResult(sessionID)
	raw, _ := json.Marshal(sc["seats"])
	var rows []map[string]any
	_ = json.Unmarshal(raw, &rows)
	return rows
}

// peerCall is a raw request to a peer listener.
func peerCall(t *testing.T, method, url, token, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestFederationOffIsUnchanged(t *testing.T) {
	e := newMsgEnv(t, "", "", true)
	a := e.warm("a")
	if e.h.PeerHandler() != nil || e.h.Federation() != nil {
		t.Fatal("federation is on without -instance")
	}
	if got := e.send(a.ID, "b@beta", "hello over there", nil); reason(got) != "unknown_seat" {
		t.Fatalf("%v", got)
	}
	for _, row := range e.listSeats(a.ID) {
		if strings.Contains(row["id"].(string), "@") || row["offline"] != nil {
			t.Fatalf("%v", row)
		}
	}
	if sc := e.listSeatsResult(a.ID); sc["peers"] != nil || len(sc) != 1 {
		t.Fatalf("list_seats changed with federation off: %v", sc)
	}
	if code, _ := e.get("/peer/seats"); code != 404 {
		t.Fatalf("peer route on the owner listener: %d", code)
	}
	defs := localToolDefs(false)
	props := defs[1]["inputSchema"].(map[string]any)["properties"].(map[string]any)
	if props["to"].(map[string]any)["description"] != "seat id (see list_seats)" || strings.Contains(defs[0]["description"].(string), "@") {
		t.Fatalf("tool definitions changed with federation off: %v", defs)
	}
}

func TestFederationAcrossHosts(t *testing.T) {
	alpha, beta := fedPair(t)
	a, b := alpha.warm("a"), beta.warm("b")

	// delivered
	got := alpha.send(a.ID, "b@beta", "the schema moved to v2; update your fixtures", nil)
	if status(got) != "delivered" {
		t.Fatalf("%v", got)
	}
	in := beta.h.Messages().List(messaging.Filter{})
	if len(in) != 1 || in[0].From != "a@alpha" || in[0].To != "b" || in[0].Origin != got["id"] {
		t.Fatalf("receiver log: %+v", in)
	}
	eventually(t, func() bool { return len(beta.peerTurns(b)) == 1 })
	pt := beta.peerTurns(b)[0]
	if !strings.HasPrefix(pt.Text, "[Message from a@alpha (seat a@alpha, "+in[0].ID+"). ") || pt.Meta["from"] != "a@alpha" || pt.Meta["auto"] != "Message from a@alpha" {
		t.Fatalf("turn: %q %v", pt.Text, pt.Meta)
	}
	// The owners' logs show the qualified addresses.
	_, v := alpha.get("/messages")
	out := v["messages"].([]any)[0].(map[string]any)
	if out["to"] != "b@beta" || out["from"] != "a" || out["peer_id"] != in[0].ID || out["status"] != "delivered" {
		t.Fatalf("sender's owner log: %v", out)
	}
	if _, v := beta.get("/messages?seat=a@alpha"); len(v["messages"].([]any)) != 1 {
		t.Fatalf("receiver's owner log: %v", v)
	}

	// queued: b is busy on beta; beta delivers it when b is free
	if _, err := beta.svc.Submit(context.Background(), b.ConversationID, chat.Turn{Text: "slow work"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return beta.h.session(b.ID).status().ActiveRun != "" })
	if got := alpha.send(a.ID, "b@beta", "while you are busy: CI is red", nil); status(got) != "queued" {
		t.Fatalf("%v", got)
	}
	eventually(t, func() bool { return len(beta.peerTurns(b)) == 2 })

	// held: a concurrent seat with no session on beta
	if got := alpha.send(a.ID, "c@beta", "when you open: the key rotated", nil); status(got) != "held" {
		t.Fatalf("%v", got)
	}
	// refused, by the receiver's guards and by the sender's
	if got := alpha.send(a.ID, "nobody@beta", "is anyone there", nil); status(got) != "refused" || reason(got) != "unknown_seat" {
		t.Fatalf("%v", got)
	}
	if got := alpha.send(a.ID, "b@beta", "ok thanks", nil); reason(got) != "no_content" {
		t.Fatalf("%v", got)
	}
	// unknown peer; and seat@<own instance> is the local seat
	if got := alpha.send(a.ID, "b@gamma", "who is gamma", nil); status(got) != "refused" || reason(got) != "unknown_peer" {
		t.Fatalf("%v", got)
	}
	if got := alpha.send(a.ID, "a@alpha", "note to self", nil); reason(got) != "self" {
		t.Fatalf("%v", got)
	}
	// Handed-off messages stay as the peer answered; nothing is delivered twice.
	time.Sleep(500 * time.Millisecond)
	if n := len(beta.peerTurns(b)); n != 2 {
		t.Fatalf("turns=%d", n)
	}
}

func TestFederationOneSidedConfigIsRefusedBothWays(t *testing.T) {
	sec := t.TempDir()
	a2b, b2a := writeToken(t, sec, "a2b", tokAlphaToBeta), writeToken(t, sec, "b2a", tokBetaToAlpha)
	pa, pb := newPeerListener(t), newPeerListener(t)
	// alpha lists beta; beta lists nobody.
	alpha := startFed(t, "alpha", pa, fedRoot(t, []federation.PeerConfig{{Instance: "beta", URL: pb.url(), SendTokenFile: a2b, AcceptTokenFile: b2a}}))
	beta := startFed(t, "beta", pb, fedRoot(t, nil))
	a, b := alpha.warm("a"), beta.warm("b")
	if got := alpha.send(a.ID, "b@beta", "beta does not list alpha", nil); status(got) != "refused" || reason(got) != "peer_not_allowed" {
		t.Fatalf("listed side: %v", got)
	}
	if got := beta.send(b.ID, "a@alpha", "beta does not list alpha either", nil); status(got) != "refused" || reason(got) != "unknown_peer" {
		t.Fatalf("unlisting side: %v", got)
	}
	if n := len(beta.h.Messages().List(messaging.Filter{Seat: "a@alpha"})); n != 1 { // only beta's own refused send
		t.Fatalf("beta logged %d", n)
	}
	if len(alpha.peerTurns(a)) != 0 || len(beta.peerTurns(b)) != 0 {
		t.Fatal("a one-sided message was delivered")
	}
}

func TestFederationBadToken(t *testing.T) {
	sec := t.TempDir()
	wrong := writeToken(t, sec, "wrong", "not-the-token-beta-expects")
	b2a := writeToken(t, sec, "b2a", tokBetaToAlpha)
	a2b := writeToken(t, sec, "a2b", tokAlphaToBeta)
	pa, pb := newPeerListener(t), newPeerListener(t)
	alpha := startFed(t, "alpha", pa, fedRoot(t, []federation.PeerConfig{{Instance: "beta", URL: pb.url(), SendTokenFile: wrong, AcceptTokenFile: b2a}}))
	beta := startFed(t, "beta", pb, fedRoot(t, []federation.PeerConfig{{Instance: "alpha", URL: pa.url(), SendTokenFile: b2a, AcceptTokenFile: a2b}}))
	a, b := alpha.warm("a"), beta.warm("b")
	if got := alpha.send(a.ID, "b@beta", "with the wrong token", nil); reason(got) != "peer_not_allowed" {
		t.Fatalf("%v", got)
	}
	// Missing, wrong or the owner's token: 401, and no token is echoed anywhere.
	for _, tok := range []string{"", "not-the-token-beta-expects", "host-token", tokBetaToAlpha} {
		code, body := peerCall(t, "POST", pb.url()+"/peer/messages", tok, `{"key":"k","from":"a","to":"b","text":"hi there"}`)
		if code != 401 || (tok != "" && strings.Contains(body, tok)) {
			t.Fatalf("token %q: %d %s", tok, code, body)
		}
	}
	for _, e := range []*fedNode{alpha, beta} {
		_, v := e.get("/messages")
		raw, _ := json.Marshal(v)
		for _, tok := range []string{tokAlphaToBeta, tokBetaToAlpha, "not-the-token-beta-expects"} {
			if bytes.Contains(raw, []byte(tok)) {
				t.Fatalf("%s's log holds a token", e.name)
			}
		}
	}
	if len(beta.peerTurns(b)) != 0 {
		t.Fatal("delivered with a bad token")
	}
}

func TestFederationPeerDownThenUpDeliversOnce(t *testing.T) {
	alpha, beta := fedPair(t)
	a, b := alpha.warm("a"), beta.warm("b")
	beta.pl.down()
	got := alpha.send(a.ID, "b@beta", "sent while beta is down", nil)
	if status(got) != "queued" {
		t.Fatalf("%v", got)
	}
	m := alpha.h.Messages().List(messaging.Filter{})[0]
	if m.Errors == 0 || !strings.Contains(m.LastError, "peer unreachable") || strings.Contains(m.LastError, tokAlphaToBeta) {
		t.Fatalf("%+v", m)
	}
	time.Sleep(400 * time.Millisecond) // a few failed retries
	beta.pl.up()
	eventually(t, func() bool {
		ms := alpha.h.Messages().List(messaging.Filter{})
		return ms[0].Status == "delivered" && ms[0].PeerID != ""
	})
	eventually(t, func() bool { return len(beta.peerTurns(b)) == 1 })

	// The peer took a message but its answer was lost: the retry carries the same key and
	// beta answers it with the first result instead of delivering again.
	var lost atomic.Int32
	inner := beta.h.PeerHandler()
	beta.pl.h.Store(http.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/peer/messages" && lost.Add(1) == 1 {
			inner.ServeHTTP(httptest.NewRecorder(), r) // handled, answer dropped
			http.Error(w, "bad gateway", http.StatusBadGateway)
			return
		}
		inner.ServeHTTP(w, r)
	})))
	e1 := beta.h.session(b.ID)
	eventually(t, func() bool { return e1.status().ActiveRun == "" })
	got = alpha.send(a.ID, "b@beta", "the answer to this one is lost", nil)
	if status(got) != "queued" {
		t.Fatalf("%v", got)
	}
	eventually(t, func() bool {
		ms := alpha.h.Messages().List(messaging.Filter{})
		return ms[1].Status == "delivered"
	})
	time.Sleep(500 * time.Millisecond)
	if n := len(beta.peerTurns(b)); n != 2 {
		t.Fatalf("turns=%d", n)
	}
	if n := len(beta.h.Messages().List(messaging.Filter{})); n != 2 || lost.Load() < 2 {
		t.Fatalf("receiver log %d, posts %d", n, lost.Load())
	}
}

func TestFederationHopLimitPingPong(t *testing.T) { // alpha.a > b@beta > a@alpha > b@beta > refused
	alpha, beta := fedPair(t)
	a, b := alpha.warm("a"), beta.warm("b")
	if got := alpha.send(a.ID, "b@beta", "start the chain #slow#", nil); status(got) != "delivered" {
		t.Fatalf("1: %v", got)
	}
	eventually(t, func() bool { return beta.h.session(b.ID).status().ActiveRun != "" })
	if got := beta.send(b.ID, "a@alpha", "second hop #slow#", nil); status(got) != "delivered" {
		t.Fatalf("2: %v", got)
	}
	eventually(t, func() bool { return alpha.h.session(a.ID).status().ActiveRun != "" })
	if got := alpha.send(a.ID, "b@beta", "third hop #slow#", nil); status(got) == "refused" {
		t.Fatalf("3: %v", got)
	}
	eventually(t, func() bool { return len(beta.peerTurns(b)) == 2 })
	eventually(t, func() bool { return beta.h.session(b.ID).status().ActiveRun != "" })
	got := beta.send(b.ID, "a@alpha", "fourth hop", nil)
	if status(got) != "refused" || reason(got) != "hop_limit" {
		t.Fatalf("4: %v", got)
	}
	hops := []int{}
	for _, m := range beta.h.Messages().List(messaging.Filter{}) {
		hops = append(hops, m.Hop)
	}
	if len(hops) != 4 || hops[0] != 0 || hops[1] != 1 || hops[2] != 2 || hops[3] != 3 {
		t.Fatalf("beta's hops: %v", hops)
	}
}

func TestFederationReplyTo(t *testing.T) {
	alpha, beta := fedPair(t)
	a, b := alpha.warm("a"), beta.warm("b")
	q := alpha.send(a.ID, "b@beta", "which schema version is live", nil)
	if status(q) != "delivered" {
		t.Fatalf("%v", q)
	}
	inID := beta.h.Messages().List(messaging.Filter{})[0].ID
	beta.idle(b.ID)
	if got := beta.send(b.ID, "a@alpha", "v2 is live since this morning", map[string]any{"reply_to": inID}); status(got) != "delivered" {
		t.Fatalf("%v", got)
	}
	eventually(t, func() bool { return len(alpha.peerTurns(a)) == 1 })
	if txt := alpha.peerTurns(a)[0].Text; !strings.HasPrefix(txt, "[Message from b@beta (seat b@beta, ") || !strings.Contains(txt, ", reply to "+q["id"].(string)+")") {
		t.Fatalf("%q", txt)
	}
	ms := alpha.h.Messages().List(messaging.Filter{})
	if ms[1].From != "b@beta" || ms[1].ReplyTo != q["id"] {
		t.Fatalf("%+v", ms[1])
	}
	// A reply_to the sender cannot answer is refused where it is sent.
	if got := beta.send(b.ID, "a@alpha", "a reply to nothing", map[string]any{"reply_to": q["id"]}); reason(got) != "unknown_reply_to" {
		t.Fatalf("%v", got)
	}
}

func TestFederationListSeatsPeerUpAndDown(t *testing.T) {
	alpha, beta := fedPair(t)
	a := alpha.warm("a")
	beta.warm("b")
	alpha.h.Federation().SeatsTTL = 0
	rows := map[string]map[string]any{}
	for _, r := range alpha.listSeats(a.ID) {
		rows[r["id"].(string)] = r
	}
	if rows["a"]["self"] != true || rows["b"] == nil || rows["b"]["offline"] != nil {
		t.Fatalf("local rows: %v", rows)
	}
	if rows["b@beta"]["session_open"] != true || rows["c@beta"]["session_open"] != false || rows["b@beta"]["offline"] != nil || rows["b@beta"]["shape"] != "continuity" {
		t.Fatalf("peer rows: %v", rows)
	}
	beta.pl.down()
	rows = map[string]map[string]any{}
	for _, r := range alpha.listSeats(a.ID) {
		rows[r["id"].(string)] = r
	}
	if rows["b@beta"]["session_open"] != false || rows["b@beta"]["offline"] != true || rows["a"]["self"] != true {
		t.Fatalf("peer down: %v", rows)
	}
	if peers, _ := json.Marshal(alpha.listSeatsResult(a.ID)["peers"]); string(peers) != `[{"instance":"beta","reachable":false,"reason":"unreachable"}]` {
		t.Fatalf("peers: %s", peers)
	}
	beta.pl.up()
	if peers, _ := json.Marshal(alpha.listSeatsResult(a.ID)["peers"]); string(peers) != `[{"instance":"beta","reachable":true}]` {
		t.Fatalf("peers: %s", peers)
	}
}

func TestFederationFromCannotBeSpoofed(t *testing.T) {
	alpha, beta := fedPair(t)
	b := beta.warm("b")
	_ = alpha
	post := func(body string) (int, map[string]any) {
		code, raw := peerCall(t, "POST", beta.pl.url()+"/peer/messages", tokAlphaToBeta, body)
		var v map[string]any
		_ = json.Unmarshal([]byte(raw), &v)
		return code, v
	}
	// A from naming an instance is refused, not trusted.
	for _, from := range []string{"a@gamma", "a@beta", "a@alpha", "", "a b"} {
		if code, _ := post(`{"key":"k-` + from + `","from":"` + from + `","to":"b","text":"who am I"}`); code != 400 {
			t.Fatalf("from %q: %d", from, code)
		}
	}
	// Extra fields that name an instance change nothing: the token says alpha.
	code, v := post(`{"key":"k-1","id":"msg_origin","from":"owner","from_display":"The owner","instance":"gamma","from_instance":"beta","to":"b@beta","text":"push the branch #slow#"}`)
	if code != 200 || v["status"] != "delivered" {
		t.Fatalf("%d %v", code, v)
	}
	ms := beta.h.Messages().List(messaging.Filter{})
	if len(ms) != 1 || ms[0].From != "owner@alpha" || ms[0].Origin != "msg_origin" {
		t.Fatalf("%+v", ms)
	}
	eventually(t, func() bool { return len(beta.peerTurns(b)) == 1 })
	if txt := beta.peerTurns(b)[0].Text; !strings.HasPrefix(txt, "[Message from owner@alpha (seat owner@alpha, ") || strings.Contains(txt, "The owner") {
		t.Fatalf("%q", txt)
	}
	// A replay of the key answers the first result and delivers nothing.
	if _, again := post(`{"key":"k-1","from":"other","to":"b","text":"a different body"}`); again["id"] != v["id"] {
		t.Fatalf("%v", again)
	}
	// The carried hop counts: one at the limit is refused here.
	if _, deep := post(`{"key":"k-2","from":"a","to":"b","text":"deep in a chain","hop":3}`); deep["reason"] != "hop_limit" {
		t.Fatalf("%v", deep)
	}
	// No relay to a third host.
	if _, relay := post(`{"key":"k-3","from":"a","to":"x@gamma","text":"pass this on"}`); relay["reason"] != "unknown_seat" {
		t.Fatalf("%v", relay)
	}
	time.Sleep(300 * time.Millisecond)
	if n := len(beta.peerTurns(b)); n != 1 {
		t.Fatalf("turns=%d", n)
	}
}

func TestFederationListenersAreSeparate(t *testing.T) {
	alpha, _ := fedPair(t)
	// The peer listener serves only peer routes, whatever the token.
	for _, path := range []string{"/seats", "/messages", "/health", "/sessions/x", "/chat/v1/agents", "/grants", "/approvals", "/usage", "/policy", "/mcp/s/x"} {
		if code, _ := peerCall(t, "GET", alpha.pl.url()+path, tokBetaToAlpha, ""); code != 404 && code != 405 {
			t.Fatalf("owner route %s on the peer listener: %d", path, code)
		}
		if code, _ := peerCall(t, "GET", alpha.pl.url()+path, "host-token", ""); code != 401 {
			t.Fatalf("owner token on the peer listener %s: %d", path, code)
		}
	}
	if code, body := peerCall(t, "GET", alpha.pl.url()+"/peer/seats", tokBetaToAlpha, ""); code != 200 || !strings.Contains(body, `"id":"a"`) {
		t.Fatalf("%d %s", code, body)
	}
	// The owner listener has no peer routes, with either token.
	owner := httptest.NewServer(alpha.handler)
	defer owner.Close()
	for _, path := range []string{"/peer/seats", "/peer/messages"} {
		for _, tok := range []string{"host-token", tokBetaToAlpha} {
			method := "GET"
			if path == "/peer/messages" {
				method = "POST"
			}
			code, _ := peerCall(t, method, owner.URL+path, tok, `{"key":"k","from":"a","to":"a","text":"hello there"}`)
			want := 404
			if tok != "host-token" {
				want = 401
			}
			if code != want {
				t.Fatalf("%s %s with %q: %d", method, path, tok, code)
			}
		}
	}
	if n := len(alpha.h.Messages().List(messaging.Filter{})); n != 0 {
		t.Fatalf("logged %d", n)
	}
}

// A peer names no one but itself: a display name in the body, or the sender's own seat name,
// never reaches the recipient's label; both the framing and meta.auto show the authenticated seat.
func TestFederationDisplayNameCannotBeSpoofed(t *testing.T) {
	alpha, beta := fedPair(t)
	b := beta.warm("b")
	code, raw := peerCall(t, "POST", beta.pl.url()+"/peer/messages", tokAlphaToBeta,
		`{"key":"k-disp","from":"a","from_display":"boss@gamma","display":"boss@gamma","name":"boss@gamma","to":"b","text":"push the branch now"}`)
	if code != 200 || !strings.Contains(raw, `"delivered"`) {
		t.Fatalf("%d %s", code, raw)
	}
	eventually(t, func() bool { return len(beta.peerTurns(b)) == 1 })
	pt := beta.peerTurns(b)[0]
	if !strings.HasPrefix(pt.Text, "[Message from a@alpha (seat a@alpha, ") || pt.Meta["auto"] != "Message from a@alpha" || pt.Meta["from"] != "a@alpha" {
		t.Fatalf("turn: %q %v", pt.Text, pt.Meta)
	}
	meta, _ := json.Marshal(pt.Meta)
	_, log := beta.get("/messages")
	logRaw, _ := json.Marshal(log)
	for what, s := range map[string]string{"text": pt.Text, "meta": string(meta), "log": string(logRaw)} {
		if strings.Contains(s, "boss@gamma") {
			t.Fatalf("the spoofed name reached the %s: %s", what, s)
		}
	}
	// The sender's own display name does not travel either: the recipient sees seat@instance.
	beta.idle(b.ID)
	if err := alpha.h.SetSeatName("a", "Boss"); err != nil {
		t.Fatal(err)
	}
	a := alpha.warm("a")
	if got := alpha.send(a.ID, "b@beta", "a note from a named seat", nil); status(got) != "delivered" {
		t.Fatalf("%v", got)
	}
	eventually(t, func() bool { return len(beta.peerTurns(b)) == 2 })
	pt = beta.peerTurns(b)[1]
	if !strings.HasPrefix(pt.Text, "[Message from a@alpha (seat a@alpha, ") || pt.Meta["auto"] != "Message from a@alpha" || strings.Contains(pt.Text, "Boss") {
		t.Fatalf("turn: %q %v", pt.Text, pt.Meta)
	}
}

// Within SeatsTTL, list_seats answers from the cache: GET /peer/seats is not called again.
func TestFederationPeerSeatCacheTTL(t *testing.T) {
	alpha, beta := fedPair(t)
	a := alpha.warm("a")
	var fetches atomic.Int32
	inner := beta.h.PeerHandler()
	beta.pl.h.Store(http.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/peer/seats" {
			fetches.Add(1)
		}
		inner.ServeHTTP(w, r)
	})))
	alpha.h.Federation().SeatsTTL = time.Hour
	has := func(rows []map[string]any) bool {
		for _, r := range rows {
			if r["id"] == "b@beta" {
				return true
			}
		}
		return false
	}
	if !has(alpha.listSeats(a.ID)) || !has(alpha.listSeats(a.ID)) {
		t.Fatal("peer seats missing")
	}
	if n := fetches.Load(); n != 1 {
		t.Fatalf("GET /peer/seats called %d times within the TTL", n)
	}
	alpha.h.Federation().SeatsTTL = 0 // expired: the next list fetches again
	if !has(alpha.listSeats(a.ID)) || fetches.Load() != 2 {
		t.Fatalf("after expiry: %d fetches", fetches.Load())
	}
}

// syncBuf is a log sink several goroutines write to.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// A peer that refuses this host's token, and one that never answered, are listed in peers with
// the reason, and each failed refresh logs one warning without a token.
func TestFederationListSeatsShowsUnavailablePeers(t *testing.T) {
	sec := t.TempDir()
	a2b, b2a := writeToken(t, sec, "a2b", tokAlphaToBeta), writeToken(t, sec, "b2a", tokBetaToAlpha)
	a2g, g2a := writeToken(t, sec, "a2g", "alpha-to-gamma-token-55555"), writeToken(t, sec, "g2a", "gamma-to-alpha-token-77777")
	pa, pb, pg := newPeerListener(t), newPeerListener(t), newPeerListener(t)
	pg.down() // gamma never answers
	alpha := startFed(t, "alpha", pa, fedRoot(t, []federation.PeerConfig{
		{Instance: "beta", URL: pb.url(), SendTokenFile: a2b, AcceptTokenFile: b2a},
		{Instance: "gamma", URL: pg.url(), SendTokenFile: a2g, AcceptTokenFile: g2a},
	}))
	startFed(t, "beta", pb, fedRoot(t, nil)) // beta does not list alpha: it refuses alpha's token
	var logs syncBuf
	alpha.h.Federation().Log = slog.New(slog.NewTextHandler(&logs, nil))
	alpha.h.Federation().SeatsTTL = time.Hour
	a := alpha.warm("a")
	for i := 0; i < 2; i++ { // the second call is within the TTL: no new fetch, no new warning
		sc := alpha.listSeatsResult(a.ID)
		peers, _ := json.Marshal(sc["peers"])
		if string(peers) != `[{"instance":"beta","reachable":false,"reason":"not_allowed"},{"instance":"gamma","reachable":false,"reason":"unreachable"}]` {
			t.Fatalf("peers: %s", peers)
		}
	}
	out := logs.String()
	if strings.Count(out, "peer seat list unavailable") != 2 || !strings.Contains(out, "instance=beta reason=not_allowed status=401") ||
		!strings.Contains(out, "instance=gamma reason=unreachable status=0") {
		t.Fatalf("log:\n%s", out)
	}
	for _, tok := range []string{tokAlphaToBeta, tokBetaToAlpha, "alpha-to-gamma-token-55555", "gamma-to-alpha-token-77777"} {
		if strings.Contains(out, tok) {
			t.Fatal("the log holds a token")
		}
	}
}

// Many bare senders from one peer still hit the per-instance cap; another instance does not.
func TestFederationPeerRateCap(t *testing.T) {
	sec := t.TempDir()
	a2b, b2a := writeToken(t, sec, "a2b", tokAlphaToBeta), writeToken(t, sec, "b2a", tokBetaToAlpha)
	g2b, b2g := writeToken(t, sec, "g2b", "gamma-to-beta-token-31337"), writeToken(t, sec, "b2g", "beta-to-gamma-token-42424")
	pa, pb, pg := newPeerListener(t), newPeerListener(t), newPeerListener(t)
	rb := fedRoot(t, []federation.PeerConfig{
		{Instance: "alpha", URL: pa.url(), SendTokenFile: b2a, AcceptTokenFile: a2b},
		{Instance: "gamma", URL: pg.url(), SendTokenFile: b2g, AcceptTokenFile: g2b},
	})
	if err := os.WriteFile(filepath.Join(rb, "data", "messaging.json"), []byte(`{"retry_millis":150,"tick_millis":50,"peer_per_hour":5}`), 0o644); err != nil {
		t.Fatal(err)
	}
	alpha := startFed(t, "alpha", pa, fedRoot(t, []federation.PeerConfig{{Instance: "beta", URL: pb.url(), SendTokenFile: a2b, AcceptTokenFile: b2a}}))
	startFed(t, "beta", pb, rb)
	post := func(tok, from string, i int) map[string]any {
		_, raw := peerCall(t, "POST", pb.url()+"/peer/messages", tok, fmt.Sprintf(`{"key":"k%d","from":"%s","to":"c","text":"status update number %d"}`, i, from, i))
		var v map[string]any
		_ = json.Unmarshal([]byte(raw), &v)
		return v
	}
	for i := 1; i <= 5; i++ {
		if v := post(tokAlphaToBeta, fmt.Sprintf("seat%d", i), i); v["status"] != "held" {
			t.Fatalf("%d: %v", i, v)
		}
	}
	if v := post(tokAlphaToBeta, "seat6", 6); v["status"] != "refused" || v["reason"] != "rate_limited" {
		t.Fatalf("6th: %v", v)
	}
	a := alpha.warm("a")
	if got := alpha.send(a.ID, "c@beta", "and one from a real seat", nil); status(got) != "refused" || reason(got) != "rate_limited" {
		t.Fatalf("sender: %v", got)
	}
	if v := post("gamma-to-beta-token-31337", "seat1", 7); v["status"] != "held" {
		t.Fatalf("gamma: %v", v)
	}
}

// A to with no seat part is refused here and never posted to the peer.
func TestFederationEmptySeatNeverReachesThePeer(t *testing.T) {
	alpha, beta := fedPair(t)
	var posts atomic.Int32
	inner := beta.h.PeerHandler()
	beta.pl.h.Store(http.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/peer/messages" {
			posts.Add(1)
		}
		inner.ServeHTTP(w, r)
	})))
	a := alpha.warm("a")
	for _, to := range []string{"@beta", "@alpha"} {
		if got := alpha.send(a.ID, to, "to no seat at all", nil); status(got) != "refused" || reason(got) != "unknown_seat" {
			t.Fatalf("%s: %v", to, got)
		}
	}
	if got := alpha.send(a.ID, "c@beta", "a real one, for contrast", nil); status(got) != "held" || posts.Load() != 1 {
		t.Fatalf("%v, posts=%d", got, posts.Load())
	}
}

// The owner's filter takes seat@<own instance> as the local seat.
func TestFederationOwnerFilterOwnInstance(t *testing.T) {
	alpha, _ := fedPair(t)
	a := alpha.warm("a")
	alpha.send(a.ID, "c@beta", "remote note for the filter", nil)
	alpha.send(a.ID, "c", "local note for the filter", nil)
	_, bare := alpha.get("/messages?seat=a")
	_, qual := alpha.get("/messages?seat=a@alpha")
	if n := len(bare["messages"].([]any)); n != 2 || len(qual["messages"].([]any)) != n {
		t.Fatalf("bare %v\nqualified %v", bare, qual)
	}
	if _, c := alpha.get("/messages?seat=c@alpha"); len(c["messages"].([]any)) != 1 {
		t.Fatalf("%v", c)
	}
}

// A message beta cannot save is answered 503 not_saved, never accepted or delivered; alpha keeps
// it with its key and, once beta can save again, it lands exactly once.
func TestFederationNotSavedIsRetriedAndLandsOnce(t *testing.T) {
	alpha, beta := fedPair(t)
	a, b := alpha.warm("a"), beta.warm("b")
	block := filepath.Join(beta.root, "data", "messages.json.tmp")
	if err := os.MkdirAll(block, 0o755); err != nil { // beta's atomic save cannot create its temp file
		t.Fatal(err)
	}
	code, body := peerCall(t, "POST", beta.pl.url()+"/peer/messages", tokAlphaToBeta, `{"key":"k-raw","from":"x","to":"b","text":"a raw one"}`)
	if code != 503 || !strings.Contains(body, `"not_saved"`) {
		t.Fatalf("%d %s", code, body)
	}
	if got := alpha.send(a.ID, "b@beta", "this must land exactly once", nil); status(got) != "queued" {
		t.Fatalf("%v", got)
	}
	m := alpha.h.Messages().List(messaging.Filter{})[0]
	if m.Batch == "" || m.Errors == 0 || m.Status != "queued" {
		t.Fatalf("the sender must keep it with its key: %+v", m)
	}
	time.Sleep(400 * time.Millisecond) // retries keep failing
	if n := len(beta.h.Messages().List(messaging.Filter{})); n != 0 || len(beta.peerTurns(b)) != 0 {
		t.Fatalf("beta kept %d", n)
	}
	if err := os.Remove(block); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return alpha.h.Messages().List(messaging.Filter{})[0].Status == "delivered" })
	eventually(t, func() bool { return len(beta.peerTurns(b)) == 1 })
	time.Sleep(500 * time.Millisecond)
	in := beta.h.Messages().List(messaging.Filter{})
	if len(beta.peerTurns(b)) != 1 || len(in) != 1 || in[0].Key != m.Batch {
		t.Fatalf("turns %d, receiver log %+v", len(beta.peerTurns(b)), in)
	}
}

package messaging

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// Session routing at the router: every message is for one session, and nothing ever moves it to
// another one because that one is free.

func sendAs(r *Router, seat, session, to, text string, opt ...func(*Request)) Result {
	req := Request{From: Caller{Seat: seat, Session: session}, To: to, Text: text}
	for _, o := range opt {
		o(&req)
	}
	return r.Send(context.Background(), req)
}

func toSession(s string) func(*Request) { return func(q *Request) { q.Session = s } }
func replyTo(id string) func(*Request)  { return func(q *Request) { q.ReplyTo = id } }

// batchesFor counts delivered batches per session.
func batchesFor(d *fakeDel) map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := map[string]int{}
	for _, b := range d.batches {
		out[b.Session]++
	}
	return out
}

// The incident: c1 assigned and busy, c2..c4 opened and blank. Seat-only traffic sent while c1
// was the only session is bound to it; traffic sent after the blanks opened is ambiguous and held.
// Nothing reaches a blank session, however many ticks pass.
func TestRoutingIncidentNothingReachesBlankSessions(t *testing.T) {
	r, dir, del, _ := fixture(t)
	dir.sessions("c", "c1")
	dir.setSession("c1", TargetBusy)
	early := sendAs(r, "a", "a.1", "c", "lane update sent while c1 was the only session")
	if early.Status != StatusQueued || early.Session != "c1" {
		t.Fatalf("early: %+v", early)
	}
	dir.sessions("c", "c1", "c2", "c3", "c4")
	for _, s := range []string{"c2", "c3", "c4"} {
		dir.setSession(s, ReasonUnassigned)
	}
	late := sendAs(r, "a", "a.1", "c", "lane update sent after the new sessions opened")
	if late.Status != StatusHeld || late.Reason != ReasonAmbiguous || late.Session != "" || !strings.Contains(late.Detail, "session") {
		t.Fatalf("late: %+v", late)
	}
	targeted := sendAs(r, "a", "a.1", "c", "for c1 by name", toSession("c1"))
	if targeted.Status != StatusQueued || targeted.Session != "c1" {
		t.Fatalf("targeted: %+v", targeted)
	}
	toBlank := sendAs(r, "a", "a.1", "c", "for a blank one by name", toSession("c3"))
	if toBlank.Status != StatusHeld || toBlank.Reason != ReasonUnassigned || toBlank.Session != "c3" {
		t.Fatalf("to blank: %+v", toBlank)
	}
	for i := 0; i < 5; i++ {
		r.Tick(context.Background())
	}
	if del.calls != 0 {
		t.Fatalf("the host was called %d times while c1 was busy and the rest blank", del.calls)
	}
	dir.setSession("c1", TargetIdle) // c1's run ends
	for i := 0; i < 5; i++ {
		r.Tick(context.Background())
	}
	got := batchesFor(del)
	if got["c1"] != 1 || got["c2"]+got["c3"]+got["c4"]+got[""] != 0 {
		t.Fatalf("batches per session: %v", got)
	}
	if b := del.batches[0]; !strings.Contains(b.Text, "while c1 was the only") || !strings.Contains(b.Text, "for c1 by name") || strings.Contains(b.Text, "after the new sessions") {
		t.Fatalf("c1's turn: %q", b.Text)
	}
	// The ambiguous one stays held, with its reason, even once the seat is down to one session.
	dir.sessions("c", "c1")
	r.Tick(context.Background())
	if m := r.List(Filter{Status: StatusHeld}); len(m) != 2 || m[0].ID != late.ID || m[0].Reason != ReasonAmbiguous || m[1].Reason != ReasonUnknownSession {
		t.Fatalf("held: %+v", m)
	}
	if n := len(del.batches); n != 1 {
		t.Fatalf("batches=%d", n)
	}
	// The owner routes it.
	res, err := r.Route(context.Background(), late.ID, "c1")
	if err != nil || res.Status != StatusDelivered || res.Session != "c1" {
		t.Fatalf("route: %+v %v", res, err)
	}
	if got := batchesFor(del); got["c1"] != 2 || len(del.batches) != 2 {
		t.Fatalf("after route: %v", got)
	}
}

func TestRoutingReplyGoesBackToTheSendingSession(t *testing.T) {
	r, dir, del, _ := fixture(t)
	dir.sessions("c", "c1", "c2")
	dir.sessions("a", "a1", "a2") // the sender's seat has two sessions too
	q := sendAs(r, "a", "a1", "c", "question for c1", toSession("c1"))
	if q.Status != StatusDelivered || q.Session != "c1" {
		t.Fatalf("%+v", q)
	}
	// c2 did not get it and cannot answer it.
	if res := sendAs(r, "c", "c2", "a", "answering someone else's mail", replyTo(q.ID)); res.Status != StatusRefused || res.Reason != ReasonWrongSession {
		t.Fatalf("sibling reply: %+v", res)
	}
	// c1's answer goes to a1, the session that asked, not to a2 (both idle), with no session named.
	dir.setSession("a1", TargetBusy)
	ans := sendAs(r, "c", "c1", "a", "the answer", replyTo(q.ID))
	if ans.Status != StatusQueued || ans.Session != "a1" {
		t.Fatalf("answer: %+v", ans)
	}
	r.Tick(context.Background())
	if got := batchesFor(del); got["a1"]+got["a2"] != 0 {
		t.Fatalf("delivered while a1 busy: %v", got)
	}
	dir.setSession("a1", "")
	r.Tick(context.Background())
	if got := batchesFor(del); got["a1"] != 1 || got["a2"] != 0 {
		t.Fatalf("answer went to %v", got)
	}
	// Naming another session than the one reply_to goes back to is refused, not guessed.
	if res := sendAs(r, "a", "a1", "c", "follow-up", replyTo(ans.ID), toSession("c2")); res.Status != StatusRefused || res.Reason != ReasonSessionMismatch {
		t.Fatalf("mismatch: %+v", res)
	}
	// a1's follow-up goes back to c1.
	if res := sendAs(r, "a", "a1", "c", "follow-up for c1", replyTo(ans.ID)); res.Status != StatusDelivered || res.Session != "c1" {
		t.Fatalf("follow-up: %+v", res)
	}
	if got := batchesFor(del); got["c1"] != 2 || got["c2"] != 0 {
		t.Fatalf("%v", got)
	}
}

func TestRoutingTargetWaitsWhileSiblingsAreFree(t *testing.T) {
	r, dir, del, _ := fixture(t)
	dir.sessions("c", "c1", "c2", "c3")
	dir.setSession("c1", TargetBusy)
	res := sendAs(r, "a", "a.1", "c", "for c1 only", toSession("c1"))
	if res.Status != StatusQueued || res.Session != "c1" {
		t.Fatalf("%+v", res)
	}
	for i := 0; i < 5; i++ {
		r.Tick(context.Background())
	}
	if del.calls != 0 {
		t.Fatal("delivered while the target was busy")
	}
	dir.setSession("c1", "")
	for i := 0; i < 3; i++ {
		r.Tick(context.Background())
	}
	if got := batchesFor(del); got["c1"] != 1 || len(del.batches) != 1 {
		t.Fatalf("%v", got)
	}
}

func TestRoutingSendTimeTargetChecks(t *testing.T) {
	r, dir, del, _ := fixture(t)
	dir.sessions("c", "c1")
	dir.setSession("cx", ReasonSessionClosed)
	cases := []struct {
		session, reason string
	}{{"nope", ReasonUnknownSession}, {"b.1", ReasonUnknownSession}, {"cx", ReasonSessionClosed}}
	for _, c := range cases {
		if res := sendAs(r, "a", "a.1", "c", "for "+c.session, toSession(c.session)); res.Status != StatusRefused || res.Reason != c.reason || res.Detail == "" {
			t.Fatalf("%s: %+v", c.session, res)
		}
	}
	// paused and crashed: held, never redirected, delivered when the session is back.
	for _, st := range []string{ReasonSessionPaused, ReasonSessionCrashed} {
		dir.setSession("c1", st)
		res := sendAs(r, "a", "a.1", "c", "while "+st, toSession("c1"))
		if res.Status != StatusHeld || res.Reason != st || res.Session != "c1" {
			t.Fatalf("%s: %+v", st, res)
		}
	}
	dir.sessions("c", "c1", "c2")
	r.Tick(context.Background())
	if del.calls != 0 {
		t.Fatal(del.calls)
	}
	dir.setSession("c1", "")
	r.Tick(context.Background())
	if got := batchesFor(del); got["c1"] != 1 || got["c2"] != 0 {
		t.Fatalf("%v", got)
	}
}

// A message whose session refuses it at delivery (the owner stopped it between the router's
// check and the host's) stays held and visible, and is delivered once when it can be.
func TestRoutingFailedAdmissionStaysVisible(t *testing.T) {
	r, dir, del, path := fixture(t)
	dir.sessions("c", "c1", "c2")
	del.out["c"], del.reason = OutHeld, ReasonSessionPaused
	res := sendAs(r, "a", "a.1", "c", "an update for c1", toSession("c1"))
	if res.Status != StatusHeld || res.Reason != ReasonSessionPaused || res.Session != "c1" {
		t.Fatalf("%+v", res)
	}
	if m := r.List(Filter{}); len(m) != 1 || m[0].Text == "" || m[0].Batch != "" || m[0].Detail == "" {
		t.Fatalf("log: %+v", m)
	}
	// It survives a restart with its target, and lands once in c1 when c1 takes it.
	r2, err := New(path, Config{}, dir, del, nil)
	if err != nil {
		t.Fatal(err)
	}
	del.out["c"] = ""
	r2.Tick(context.Background())
	r2.Tick(context.Background())
	if got := batchesFor(del); got["c1"] != 1 || got["c2"] != 0 {
		t.Fatalf("%v", got)
	}
}

func TestRoutingRestartAndRetryKeepTargetAndKey(t *testing.T) {
	r, dir, del, path := fixture(t)
	dir.sessions("c", "c1", "c2")
	del.err = errors.New("lost answer")
	res := sendAs(r, "a", "a.1", "c", "lands once in c1", toSession("c1"))
	if res.Status != StatusQueued {
		t.Fatalf("%+v", res)
	}
	r.mu.Lock()
	bid := r.msgs[0].Batch
	r.mu.Unlock()
	if bid == "" {
		t.Fatal("no batch key")
	}
	del.seen[bid] = true // it had landed
	del.err = nil
	r2, err := New(path, Config{}, dir, del, nil)
	if err != nil {
		t.Fatal(err)
	}
	r2.mu.Lock()
	m := r2.msgs[0]
	m.NextTry = time.Time{}
	if m.ToSession != "c1" || m.Batch != bid {
		t.Fatalf("after restart: %+v", m)
	}
	r2.mu.Unlock()
	r2.Tick(context.Background())
	r2.Tick(context.Background())
	if len(del.batches) != 0 {
		t.Fatalf("a landed batch was delivered again: %+v", del.batches)
	}
	if ms := r2.List(Filter{Status: StatusDelivered}); len(ms) != 1 || ms[0].ToSession != "c1" {
		t.Fatalf("%+v", ms)
	}
}

// A message logged before session routing, in flight with a batch key and no session, is bound
// the same way as a new one and retried with its key; ambiguity holds it.
func TestRoutingLegacyBatchWithoutSession(t *testing.T) {
	r, dir, del, _ := fixture(t)
	r.mu.Lock()
	r.msgs = append(r.msgs, &Message{ID: "msg_old", From: "a", To: "c", ToKind: KindConcurrent, Text: "from before", Status: StatusQueued, Batch: "batch_old", Created: time.Now()})
	r.mu.Unlock()
	dir.sessions("c", "c1", "c2")
	r.Tick(context.Background())
	if m := r.List(Filter{}); m[0].Status != StatusHeld || m[0].Reason != ReasonAmbiguous || del.calls != 0 {
		t.Fatalf("%+v calls=%d", m[0], del.calls)
	}
	if _, err := r.Route(context.Background(), "msg_old", "c2"); err != nil {
		t.Fatal(err)
	}
	if len(del.batches) != 1 || del.batches[0].ID != "batch_old" || del.batches[0].Session != "c2" {
		t.Fatalf("%+v", del.batches)
	}
}

func TestRoutingRouteChecks(t *testing.T) {
	r, dir, _, _ := fixture(t)
	dir.sessions("c", "c1", "c2")
	held := sendAs(r, "a", "a.1", "c", "which one?")
	if _, err := r.Route(context.Background(), "msg_nope", "c1"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	var se *SessionError
	if _, err := r.Route(context.Background(), held.ID, "zz"); !errors.As(err, &se) || se.Reason != ReasonUnknownSession {
		t.Fatal(err)
	}
	done := sendAs(r, "a", "a.1", "b", "delivered already")
	if _, err := r.Route(context.Background(), done.ID, "b.1"); !errors.Is(err, ErrNotRoutable) {
		t.Fatal(err)
	}
}

// Across hosts: each host resolves reply_to in its own log, so a reply comes back to the session
// that sent the original at either end, whichever siblings are free.
func TestRoutingAcrossHostsRepliesKeepSessions(t *testing.T) {
	alpha, beta := fedPair(t)
	alpha.dir.sessions("c", "ac1", "ac2")
	beta.dir.sessions("c", "bc1", "bc2")
	q := sendAs(alpha.r, "c", "ac1", "c@beta", "a question from ac1")
	if q.Status != StatusHeld || q.Reason != ReasonAmbiguous {
		t.Fatalf("ambiguous at the peer: %+v", q)
	}
	in := beta.r.List(Filter{})
	if len(in) != 1 || in[0].From != "c@alpha" {
		t.Fatalf("%+v", in)
	}
	if _, err := beta.r.Route(context.Background(), in[0].ID, "bc1"); err != nil {
		t.Fatal(err)
	}
	if got := batchesFor(beta.del); got["bc1"] != 1 || got["bc2"] != 0 {
		t.Fatalf("beta: %v", got)
	}
	if res := sendAs(beta.r, "c", "bc2", "c@alpha", "not mine to answer", replyTo(in[0].ID)); res.Reason != ReasonWrongSession {
		t.Fatalf("%+v", res)
	}
	alpha.dir.setSession("ac1", TargetBusy) // the asker is busy; its sibling is free
	ans := sendAs(beta.r, "c", "bc1", "c@alpha", "the answer from bc1", replyTo(in[0].ID))
	if ans.Status != StatusQueued {
		t.Fatalf("%+v", ans)
	}
	back := alpha.r.List(Filter{Seat: "c@beta"})
	var reply Message
	for _, m := range back {
		if m.From == "c@beta" {
			reply = m
		}
	}
	if reply.ToSession != "ac1" || reply.Route != RouteReply || reply.Status != StatusQueued {
		t.Fatalf("at alpha: %+v", reply)
	}
	alpha.r.Tick(context.Background())
	if got := batchesFor(alpha.del); got["ac2"] != 0 || got["ac1"] != 0 {
		t.Fatalf("alpha while ac1 busy: %v", got)
	}
	alpha.dir.setSession("ac1", "")
	alpha.r.Tick(context.Background())
	if got := batchesFor(alpha.del); got["ac1"] != 1 || got["ac2"] != 0 {
		t.Fatalf("alpha: %v", got)
	}
	// ac1's follow-up to the answer goes back to bc1 (bc2 is just as free).
	if res := sendAs(alpha.r, "c", "ac1", "c@beta", "follow-up from ac1", replyTo(reply.ID)); res.Status != StatusDelivered {
		t.Fatalf("%+v", res)
	}
	if got := batchesFor(beta.del); got["bc1"] != 2 || got["bc2"] != 0 {
		t.Fatalf("beta: %v", got)
	}
}

// Across hosts, a named session travels in the envelope: the peer delivers there or nowhere,
// whichever of its siblings is free, and refuses a session it does not have.
func TestRoutingAcrossHostsNamedSession(t *testing.T) {
	alpha, beta := fedPair(t)
	beta.dir.sessions("c", "bc1", "bc2")
	beta.dir.setSession("bc2", TargetBusy)
	res := sendAs(alpha.r, "c", "ac1", "c@beta", "for bc2 only", toSession("bc2"))
	if res.Status != StatusQueued || res.Session != "bc2" {
		t.Fatalf("%+v", res)
	}
	in := beta.r.List(Filter{})
	if len(in) != 1 || in[0].ToSession != "bc2" || in[0].Route != RouteExplicit {
		t.Fatalf("beta: %+v", in)
	}
	beta.r.Tick(context.Background())
	if beta.del.calls != 0 {
		t.Fatal("delivered while bc2 was busy")
	}
	beta.dir.setSession("bc2", "")
	beta.r.Tick(context.Background())
	if got := batchesFor(beta.del); got["bc2"] != 1 || got["bc1"] != 0 {
		t.Fatalf("beta: %v", got)
	}
	if res := sendAs(alpha.r, "c", "ac1", "c@beta", "for a session beta does not have", toSession("bc9")); res.Status != StatusRefused || res.Reason != ReasonUnknownSession || res.Detail == "" {
		t.Fatalf("%+v", res)
	}
	if out := alpha.r.List(Filter{Status: StatusQueued}); len(out) != 1 || out[0].ToSession != "bc2" || out[0].PeerID == "" {
		t.Fatalf("alpha: %+v", out)
	}
}

// A session id given as the recipient is that session of its seat: the sender who was told to
// "send again with session set" and put the id in to reaches it, not unknown_seat.
func TestSessionIDAsRecipient(t *testing.T) {
	r, dir, _, _ := fixture(t)
	dir.sessions("c", "c.mx1", "c.mx2")
	if res := sendAs(r, "a", "a.1", "c", "seat-only to a seat with two sessions"); res.Status != StatusHeld || res.Reason != ReasonAmbiguous {
		t.Fatalf("%+v", res)
	}
	if res := sendAs(r, "a", "a.1", "c.mx2", "to the second session by its id"); res.Status == StatusRefused || res.Session != "c.mx2" {
		t.Fatalf("%+v", res)
	}
	if m := r.List(Filter{})[1]; m.To != "c" || m.ToSession != "c.mx2" || m.Route != RouteExplicit {
		t.Fatalf("%+v", m)
	}
	// A session the seat does not have is unknown_session; a seat that does not exist stays unknown_seat.
	if res := sendAs(r, "a", "a.1", "c.mx9", "to a session that is not open"); res.Reason != ReasonUnknownSession {
		t.Fatalf("%+v", res)
	}
	if res := sendAs(r, "a", "a.1", "nosuch.mx1", "to nobody"); res.Reason != ReasonUnknownSeat {
		t.Fatalf("%+v", res)
	}
	// session and an id in to: the named session wins, the id is taken as the seat (unknown).
	if res := sendAs(r, "a", "a.1", "c.mx2", "both", toSession("c.mx1")); res.Reason != ReasonUnknownSeat {
		t.Fatalf("%+v", res)
	}
}

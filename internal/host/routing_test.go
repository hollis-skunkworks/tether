package host

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/seat-host/internal/messaging"
)

// Session routing through the real host, proxy tools and fake agents. The incident: an owner with
// one busy Orchestrator session (GUI Alignment) opened and named three more without briefing them,
// and each took GUI traffic as its first turn. These tests pin that it cannot happen again.

// routingBoot is seats a, b (continuity) and c, d (concurrent, four sessions each).
func routingBoot(t *testing.T) string {
	t.Helper()
	boot := t.TempDir()
	writeSeat(t, boot, "a", "continuity")
	writeSeat(t, boot, "b", "continuity")
	for _, id := range []string{"c", "d"} {
		writeSeat(t, boot, id, "concurrent")
		p := filepath.Join(boot, id, "launch.json")
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(strings.Replace(string(b), `"max_sessions":2`, `"max_sessions":4`, 1)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return boot
}

// fastRoot is a data root whose router ticks every 50 ms.
func fastRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "data", "messaging.json"), []byte(`{"tick_millis":50,"retry_millis":150}`), 0o644); err != nil {
		t.Fatal(err)
	}
	return root
}

func newRoutingEnv(t *testing.T) *msgEnv { return newMsgEnv(t, routingBoot(t), fastRoot(t), true) }

// openBlank opens a session the way the owner does before briefing it (its agent running, no
// turn), and names it.
func (e *msgEnv) openBlank(seat, title string) Status {
	e.t.Helper()
	st, err := e.h.OpenSession(context.Background(), seat)
	if err != nil {
		e.t.Fatal(err)
	}
	eventually(e.t, func() bool { return e.h.session(st.ID).status().State == StateIdle && e.token(st.ID) != "" })
	if _, err := e.h.Rename(st.ID, title); err != nil {
		e.t.Fatal(err)
	}
	return e.h.session(st.ID).status()
}

// assign is the owner's own first input: the session's brief.
func (e *msgEnv) assign(st Status, brief string) {
	e.t.Helper()
	if _, err := e.svc.Submit(context.Background(), e.h.session(st.ID).record().ConversationID, chat.Turn{Text: brief}); err != nil {
		e.t.Fatal(err)
	}
	e.idle(st.ID)
	if e.h.session(st.ID).record().Assigned == nil {
		e.t.Fatal("the owner's first input must assign the session")
	}
}

// opened is openBlank then assign.
func (e *msgEnv) opened(seat, title string) Status {
	e.t.Helper()
	st := e.openBlank(seat, title)
	e.assign(st, "brief: you own the "+title+" workstream")
	return st
}

// busy starts a 1.5 s owner turn.
func (e *msgEnv) busy(st Status) {
	e.t.Helper()
	if _, err := e.svc.Submit(context.Background(), e.h.session(st.ID).record().ConversationID, chat.Turn{Text: "slow work"}); err != nil {
		e.t.Fatal(err)
	}
	eventually(e.t, func() bool { return e.h.session(st.ID).status().ActiveRun != "" })
}

func (e *msgEnv) quiet(sts ...Status) {
	e.t.Helper()
	for _, st := range sts {
		if n := len(e.turns(st)); n != 0 {
			e.t.Fatalf("blank session %s (%s) took %d turns: %+v", st.ID, st.Title, n, e.turns(st))
		}
		if e.h.session(st.ID).record().Assigned != nil {
			e.t.Fatalf("blank session %s became assigned", st.ID)
		}
	}
}

func (e *msgEnv) message(id string) messaging.Message {
	e.t.Helper()
	for _, m := range e.h.Messages().List(messaging.Filter{}) {
		if m.ID == id {
			return m
		}
	}
	e.t.Fatalf("no message %s", id)
	return messaging.Message{}
}

func sessionOf(v map[string]any) string { s, _ := v["session"].(string); return s }

// Acceptance 1: one assigned busy session and three blank ones. Queued and new messages make no
// turn in any blank session.
func TestRoutingIncidentFourSessions(t *testing.T) {
	e := newRoutingEnv(t)
	a := e.warm("a")
	gui := e.opened("c", "GUI Alignment")
	e.busy(gui)
	queued := e.send(a.ID, "c", "GUI lane: PR #2 is ready for review", nil)
	if status(queued) != "queued" || sessionOf(queued) != gui.ID {
		t.Fatalf("while GUI was the only session: %v", queued)
	}
	lab, mgr, roster := e.openBlank("c", "Agent Lab"), e.openBlank("c", "Manifold App Manager"), e.openBlank("c", "Chat Roster")
	seatOnly := e.send(a.ID, "c", "GUI lane: exo tests pass at the exact commit", nil)
	if status(seatOnly) != "held" || reason(seatOnly) != messaging.ReasonAmbiguous || sessionOf(seatOnly) != "" || !strings.Contains(seatOnly["detail"].(string), "list_seats") {
		t.Fatalf("seat-only with four sessions: %v", seatOnly)
	}
	targeted := e.send(a.ID, "c", "GUI lane: targeted follow-up", map[string]any{"session": gui.ID})
	if status(targeted) != "queued" || sessionOf(targeted) != gui.ID {
		t.Fatalf("targeted: %v", targeted)
	}
	toBlank := e.send(a.ID, "c", "GUI lane: sent to a blank session by id", map[string]any{"session": lab.ID})
	if status(toBlank) != "held" || reason(toBlank) != messaging.ReasonUnassigned {
		t.Fatalf("to a blank session: %v", toBlank)
	}
	eventually(t, func() bool { return len(e.peerTurns(gui)) == 1 })
	time.Sleep(700 * time.Millisecond) // many router ticks with three idle blank sessions
	turns := e.peerTurns(gui)
	if len(turns) != 1 || !strings.Contains(turns[0].Text, "PR #2 is ready") || !strings.Contains(turns[0].Text, "targeted follow-up") || strings.Contains(turns[0].Text, "exo tests pass") {
		t.Fatalf("GUI's peer turns: %+v", turns)
	}
	e.quiet(lab, mgr, roster)
	if m := e.message(seatOnly["id"].(string)); m.Status != "held" || m.Reason != messaging.ReasonAmbiguous || m.Text == "" {
		t.Fatalf("the ambiguous message must stay held, with its text: %+v", m)
	}
	if m := e.message(toBlank["id"].(string)); m.Status != "held" || m.ToSession != lab.ID {
		t.Fatalf("%+v", m)
	}
	// The owner settles the ambiguous one: GUI takes it, once.
	code, v := e.post("/messages/"+seatOnly["id"].(string)+"/route", `{"session":"`+gui.ID+`"}`)
	if code != 200 || sessionOf(v) != gui.ID {
		t.Fatalf("route: %d %v", code, v)
	}
	eventually(t, func() bool { return len(e.peerTurns(gui)) == 2 })
	time.Sleep(300 * time.Millisecond)
	if n := len(e.peerTurns(gui)); n != 2 {
		t.Fatalf("GUI peer turns: %d", n)
	}
	e.quiet(lab, mgr, roster)
	if code, v := e.post("/messages/"+seatOnly["id"].(string)+"/route", `{"session":"`+lab.ID+`"}`); code != 409 {
		t.Fatalf("a delivered message cannot be routed: %d %v", code, v)
	}
}

// Acceptance 2 (positive control): an assigned idle session gets a targeted message once and its
// reply reaches the session that sent it; a sibling at either end never takes it.
func TestRoutingTargetedDeliveryAndReplyKeepSessions(t *testing.T) {
	e := newRoutingEnv(t)
	d1, d2 := e.opened("d", "Asker"), e.opened("d", "Other asker")
	c1, c2 := e.opened("c", "Answerer"), e.opened("c", "Other answerer")
	q := e.send(d1.ID, "c", "which schema version does the GUI use?", map[string]any{"session": c1.ID})
	if status(q) != "delivered" || sessionOf(q) != c1.ID {
		t.Fatalf("%v", q)
	}
	eventually(t, func() bool { return len(e.peerTurns(c1)) == 1 })
	if r := e.send(c2.ID, "d", "answering mail that was not mine", map[string]any{"reply_to": q["id"]}); status(r) != "refused" || reason(r) != messaging.ReasonWrongSession {
		t.Fatalf("sibling reply: %v", r)
	}
	ans := e.send(c1.ID, "d", "v2, since Tuesday", map[string]any{"reply_to": q["id"]})
	if status(ans) != "delivered" || sessionOf(ans) != d1.ID {
		t.Fatalf("answer: %v", ans)
	}
	eventually(t, func() bool { return len(e.peerTurns(d1)) == 1 })
	follow := e.send(d1.ID, "c", "thanks; the migration lands Friday", map[string]any{"reply_to": ans["id"]})
	if status(follow) != "delivered" || sessionOf(follow) != c1.ID {
		t.Fatalf("follow-up: %v", follow)
	}
	eventually(t, func() bool { return len(e.peerTurns(c1)) == 2 })
	time.Sleep(300 * time.Millisecond)
	if len(e.peerTurns(c2)) != 0 || len(e.peerTurns(d2)) != 0 || len(e.peerTurns(d1)) != 1 || len(e.peerTurns(c1)) != 2 {
		t.Fatalf("c1=%d c2=%d d1=%d d2=%d", len(e.peerTurns(c1)), len(e.peerTurns(c2)), len(e.peerTurns(d1)), len(e.peerTurns(d2)))
	}
	if m := e.message(q["id"].(string)); m.FromSession != d1.ID || m.ToSession != c1.ID || m.Route != messaging.RouteExplicit {
		t.Fatalf("identity in the log: %+v", m)
	}
	if m := e.message(ans["id"].(string)); m.FromSession != c1.ID || m.ToSession != d1.ID || m.Route != messaging.RouteReply {
		t.Fatalf("identity in the log: %+v", m)
	}
	// list_seats shows the sessions a sender can name.
	var cRow map[string]any
	for _, r := range e.listSeats(d1.ID) {
		if r["id"] == "c" {
			cRow = r
		}
	}
	raw, _ := json.Marshal(cRow["sessions"])
	if !strings.Contains(string(raw), c1.ID) || !strings.Contains(string(raw), `"assigned":true`) {
		t.Fatalf("list_seats sessions: %s", raw)
	}
}

// Acceptance 3: targeted traffic waits for a busy target while siblings are free, then arrives once.
func TestRoutingTargetWaitsForItsBusySession(t *testing.T) {
	e := newRoutingEnv(t)
	a := e.warm("a")
	c1, c2 := e.opened("c", "Busy one"), e.opened("c", "Free one")
	c3 := e.openBlank("c", "Blank one")
	e.busy(c1)
	got := e.send(a.ID, "c", "for the busy one only", map[string]any{"session": c1.ID})
	if status(got) != "queued" || sessionOf(got) != c1.ID {
		t.Fatalf("%v", got)
	}
	time.Sleep(500 * time.Millisecond)
	if len(e.peerTurns(c1))+len(e.peerTurns(c2)) != 0 {
		t.Fatal("delivered while the target was busy")
	}
	eventually(t, func() bool { return len(e.peerTurns(c1)) == 1 })
	time.Sleep(500 * time.Millisecond)
	if len(e.peerTurns(c1)) != 1 || len(e.peerTurns(c2)) != 0 {
		t.Fatalf("c1=%d c2=%d", len(e.peerTurns(c1)), len(e.peerTurns(c2)))
	}
	e.quiet(c3)
}

// Acceptance 5: blank sessions stay quiet across open, rename, agent restart and host restart;
// the owner's first input assigns, and the waiting message follows that first turn.
func TestRoutingBlankSessionQuietUntilOwnerStartsIt(t *testing.T) {
	boot, root := routingBoot(t), fastRoot(t)
	e := newMsgEnv(t, boot, root, true)
	a := e.warm("a")
	held := e.send(a.ID, "c", "for whoever works on c", nil)
	if status(held) != "held" || reason(held) != messaging.ReasonNoOpenSession {
		t.Fatalf("%v", held)
	}
	c1 := e.openBlank("c", "Not briefed yet")
	time.Sleep(300 * time.Millisecond)
	if _, err := e.h.Rename(c1.ID, "Renamed, still not briefed"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.h.Restart(c1.ID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	e.quiet(c1)
	if m := e.message(held["id"].(string)); m.Status != "held" || m.Reason != messaging.ReasonUnassigned {
		t.Fatalf("%+v", m)
	}
	// The host restarts.
	e.h.BeginShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = e.svc.Close(ctx)
	cancel()
	e.h.Shutdown()
	e2 := newMsgEnvOn(t, boot, root, true, e)
	time.Sleep(400 * time.Millisecond)
	e2.quiet(c1)
	if m := e2.message(held["id"].(string)); m.Status != "held" || m.Reason != messaging.ReasonUnassigned {
		t.Fatalf("after restart: %+v", m)
	}
	// The owner briefs it: their turn first, then the waiting message.
	e2.assign(c1, "brief: you own the c workstream")
	eventually(t, func() bool { return len(e2.peerTurns(c1)) == 1 })
	turns := e2.turns(c1)
	if len(turns) != 2 || turns[0].Text != "brief: you own the c workstream" || turns[1].Meta["kind"] != "peer" {
		t.Fatalf("order: %+v", turns)
	}
	if as := e2.h.session(c1.ID).record().Assigned; as == nil || as.By != AssignedByOwner {
		t.Fatalf("assignment: %+v", as)
	}
	// With a second (blank) session open, a seat-only message is ambiguous and stays held.
	c2 := e2.openBlank("c", "Second, not briefed")
	a2 := e2.warm("a")
	amb := e2.send(a2.ID, "c", "a seat-only update", nil)
	if status(amb) != "held" || reason(amb) != messaging.ReasonAmbiguous {
		t.Fatalf("%v", amb)
	}
	time.Sleep(400 * time.Millisecond)
	if len(e2.peerTurns(c1)) != 1 {
		t.Fatal("the ambiguous message reached the assigned session")
	}
	e2.quiet(c2)
}

// Acceptance 5: a paused or closed target holds its message; nothing goes to a free sibling.
func TestRoutingPausedAndClosedTargetsNeverRedirect(t *testing.T) {
	e := newRoutingEnv(t)
	a := e.warm("a")
	c1, c2 := e.opened("c", "One"), e.opened("c", "Two")
	if _, err := e.h.Stop(c1.ID); err != nil {
		t.Fatal(err)
	}
	p := e.send(a.ID, "c", "for c1 while it is stopped", map[string]any{"session": c1.ID})
	if status(p) != "held" || reason(p) != messaging.ReasonSessionPaused || sessionOf(p) != c1.ID {
		t.Fatalf("%v", p)
	}
	time.Sleep(400 * time.Millisecond)
	if len(e.peerTurns(c1))+len(e.peerTurns(c2)) != 0 {
		t.Fatal("a message for a stopped session was delivered")
	}
	if _, err := e.h.Start(c1.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(e.peerTurns(c1)) == 1 })

	e.busy(c2)
	q := e.send(a.ID, "c", "for c2 when it is free", map[string]any{"session": c2.ID})
	if status(q) != "queued" {
		t.Fatalf("%v", q)
	}
	if err := e.h.Archive(c2.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { m := e.message(q["id"].(string)); return m.Reason == messaging.ReasonSessionClosed })
	if r := e.send(a.ID, "c", "for the archived one", map[string]any{"session": c2.ID}); status(r) != "refused" || reason(r) != messaging.ReasonSessionClosed {
		t.Fatalf("%v", r)
	}
	time.Sleep(400 * time.Millisecond)
	if len(e.peerTurns(c1)) != 1 {
		t.Fatal("a closed session's message went to its sibling")
	}
	if _, err := e.h.Restore(c2.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return e.message(q["id"].(string)).Reason == messaging.ReasonSessionPaused }) // restored, still stopped
	if _, err := e.h.Start(c2.ID); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(e.peerTurns(c2)) == 1 })
	if len(e.peerTurns(c1)) != 1 {
		t.Fatal(len(e.peerTurns(c1)))
	}
}

// Acceptance 6: a host restart keeps a message's target; a retried batch lands once; a refused
// admission delivers nothing and says why.
func TestRoutingRestartRetryAndAdmission(t *testing.T) {
	boot, root := routingBoot(t), fastRoot(t)
	e := newMsgEnv(t, boot, root, true)
	a := e.warm("a")
	c1, c2 := e.opened("c", "One"), e.opened("c", "Two")
	c3 := e.openBlank("c", "Blank")
	e.busy(c1)
	q := e.send(a.ID, "c", "for c1, across a restart", map[string]any{"session": c1.ID})
	if status(q) != "queued" {
		t.Fatalf("%v", q)
	}
	e.h.BeginShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = e.svc.Close(ctx)
	cancel()
	e.h.Shutdown()

	e2 := newMsgEnvOn(t, boot, root, true, e)
	eventually(t, func() bool { return e2.message(q["id"].(string)).Status == "delivered" })
	time.Sleep(400 * time.Millisecond)
	if m := e2.message(q["id"].(string)); m.ToSession != c1.ID || len(e2.peerTurns(c1)) != 1 || len(e2.peerTurns(c2)) != 0 {
		t.Fatalf("%+v c1=%d c2=%d", m, len(e2.peerTurns(c1)), len(e2.peerTurns(c2)))
	}
	e2.quiet(c3)

	// The same batch twice (a retry after a lost answer) is one turn.
	meta, _ := json.Marshal(map[string]any{"auto": "Message from a", "kind": "peer", "from": "a", "msgs": []string{"msg_x"}})
	b := messaging.Batch{ID: "batch_retry", To: "c", Session: c2.ID, Text: "[Message from a] retried", Meta: meta}
	for i := 0; i < 2; i++ {
		out, err := e2.h.deliverPeer(context.Background(), b)
		if err != nil || out.Result != messaging.OutDelivered {
			t.Fatalf("attempt %d: %+v %v", i, out, err)
		}
		e2.idle(c2.ID)
	}
	if n := len(e2.peerTurns(c2)); n != 1 {
		t.Fatalf("a retried batch landed %d times", n)
	}
	// A blank session refuses admission: nothing delivered, a reason, not consumed.
	b.ID, b.Session = "batch_blank", c3.ID
	if out, err := e2.h.deliverPeer(context.Background(), b); err != nil || out.Result != messaging.OutHeld || out.Reason != messaging.ReasonUnassigned {
		t.Fatalf("%+v %v", out, err)
	}
	// A session of another seat, or none, is never a stand-in.
	b.ID, b.Session = "batch_other", a.ID
	if out, _ := e2.h.deliverPeer(context.Background(), b); out.Result != messaging.OutHeld || out.Reason != messaging.ReasonUnknownSession {
		t.Fatalf("%+v", out)
	}
	e2.quiet(c3)
}

// A host-API send (the owner or a parent seat with a brief) assigns; a peer turn and the host's own
// errands never do.
func TestAssignedBy(t *testing.T) {
	for meta, want := range map[string]string{
		``:                   AssignedByOwner,
		`{"surface_rev":3}`:  AssignedByOwner,
		`{"forwarded":true}`: AssignedByHostSend,
		`{"kind":"peer","auto":"Message from a"}`: "",
		`{"auto":true,"errand":"late-answer"}`:    "",
	} {
		if got := assignedBy(json.RawMessage(meta)); got != want {
			t.Errorf("%s: %q, want %q", meta, got, want)
		}
	}
}

// Acceptance 4 across hosts (PR #7's peer routes, real HTTP): each host resolves reply_to in its
// own log, so the answer comes back to the session that asked, and a sibling at either end never
// takes it.
func TestRoutingAcrossHostsKeepsSessions(t *testing.T) {
	alpha, beta := fedPair(t)
	ac1, ac2 := alpha.opened("c", "Alpha one"), alpha.opened("c", "Alpha two")
	bc1, bc2 := beta.opened("c", "Beta one"), beta.opened("c", "Beta two")
	q := alpha.send(ac1.ID, "c@beta", "a question from alpha's first session", nil)
	if status(q) != "held" || reason(q) != messaging.ReasonAmbiguous {
		t.Fatalf("seat-only to a two-session seat on the peer: %v", q)
	}
	in := beta.h.Messages().List(messaging.Filter{Seat: "c@alpha"})
	if len(in) != 1 || in[0].From != "c@alpha" || in[0].Reason != messaging.ReasonAmbiguous {
		t.Fatalf("beta: %+v", in)
	}
	if code, v := beta.post("/messages/"+in[0].ID+"/route", `{"session":"`+bc1.ID+`"}`); code != 200 || sessionOf(v) != bc1.ID {
		t.Fatalf("route: %d %v", code, v)
	}
	eventually(t, func() bool { return len(beta.peerTurns(bc1)) == 1 })
	if r := beta.send(bc2.ID, "c@alpha", "not mine to answer", map[string]any{"reply_to": in[0].ID}); reason(r) != messaging.ReasonWrongSession {
		t.Fatalf("%v", r)
	}
	alpha.busy(ac1) // the asker is busy; its sibling is free
	ans := beta.send(bc1.ID, "c@alpha", "the answer from beta's first session", map[string]any{"reply_to": in[0].ID})
	if status(ans) != "queued" {
		t.Fatalf("answer: %v", ans)
	}
	time.Sleep(300 * time.Millisecond)
	if len(alpha.peerTurns(ac2)) != 0 {
		t.Fatal("the answer went to the asker's free sibling")
	}
	eventually(t, func() bool { return len(alpha.peerTurns(ac1)) == 1 })
	var back messaging.Message
	for _, m := range alpha.h.Messages().List(messaging.Filter{Seat: "c@beta"}) {
		if m.From == "c@beta" {
			back = m
		}
	}
	if back.ToSession != ac1.ID || back.Route != messaging.RouteReply {
		t.Fatalf("alpha's record of the answer: %+v", back)
	}
	follow := alpha.send(ac1.ID, "c@beta", "a follow-up from alpha's first session", map[string]any{"reply_to": back.ID})
	if status(follow) != "delivered" {
		t.Fatalf("follow-up: %v", follow)
	}
	eventually(t, func() bool { return len(beta.peerTurns(bc1)) == 2 })
	time.Sleep(300 * time.Millisecond)
	if len(beta.peerTurns(bc2)) != 0 || len(alpha.peerTurns(ac2)) != 0 || len(beta.peerTurns(bc1)) != 2 || len(alpha.peerTurns(ac1)) != 1 {
		t.Fatalf("ac1=%d ac2=%d bc1=%d bc2=%d", len(alpha.peerTurns(ac1)), len(alpha.peerTurns(ac2)), len(beta.peerTurns(bc1)), len(beta.peerTurns(bc2)))
	}
}

// Acceptance 4 across hosts: a session named on the peer travels in the envelope (to_session) and
// the peer delivers there or nowhere. Its free sibling never gets it; a session the peer does not
// have is refused, and the sender sees why.
func TestRoutingAcrossHostsNamedSession(t *testing.T) {
	alpha, beta := fedPair(t)
	ac1 := alpha.opened("c", "Alpha one")
	bc1, bc2 := beta.opened("c", "Beta one"), beta.opened("c", "Beta two")
	beta.busy(bc2) // the named one is busy; its sibling is free
	got := alpha.send(ac1.ID, "c@beta", "for beta's second session only", map[string]any{"session": bc2.ID})
	if status(got) != "queued" || sessionOf(got) != bc2.ID {
		t.Fatalf("%v", got)
	}
	in := beta.h.Messages().List(messaging.Filter{Seat: "c@alpha"})
	if len(in) != 1 || in[0].ToSession != bc2.ID || in[0].Route != messaging.RouteExplicit {
		t.Fatalf("beta: %+v", in)
	}
	time.Sleep(300 * time.Millisecond)
	if len(beta.peerTurns(bc1)) != 0 {
		t.Fatal("the named session's free sibling took it")
	}
	eventually(t, func() bool { return len(beta.peerTurns(bc2)) == 1 })
	time.Sleep(300 * time.Millisecond)
	if len(beta.peerTurns(bc1)) != 0 || len(beta.peerTurns(bc2)) != 1 {
		t.Fatalf("bc1=%d bc2=%d", len(beta.peerTurns(bc1)), len(beta.peerTurns(bc2)))
	}
	// bc2 answers; the answer comes back to ac1.
	if r := beta.send(bc2.ID, "c@alpha", "answer from beta's second session", map[string]any{"reply_to": in[0].ID}); status(r) != "delivered" {
		t.Fatalf("%v", r)
	}
	eventually(t, func() bool { return len(alpha.peerTurns(ac1)) == 1 })
	// A session beta does not have, or one of another seat, is refused by beta.
	for _, sess := range []string{"c.nope", bc1.ID + "x"} {
		if r := alpha.send(ac1.ID, "c@beta", "for a session beta does not have", map[string]any{"session": sess}); status(r) != "refused" || reason(r) != messaging.ReasonUnknownSession {
			t.Fatalf("%s: %v", sess, r)
		}
	}
	// The peer route checks the field itself.
	code, _ := peerCall(t, "POST", beta.pl.url()+"/peer/messages", tokAlphaToBeta, `{"key":"k-bad","from":"c","to":"c","text":"a bad session id","to_session":"c one"}`)
	if code != 400 {
		t.Fatalf("to_session with a space: %d", code)
	}
}

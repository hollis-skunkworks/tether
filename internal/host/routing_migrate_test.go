package host

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/sqlitestore"

	"github.com/hollis-skunkworks/seat-host/internal/messaging"
)

// Upgrade: sessions open before session routing have no assignment record. The host decides it
// once, from the session's stored chat log (SQLite, as in production), before the router's first
// tick: assigned if the log has an owner turn, else unassigned. Never again after that.

// newSQLiteEnv is a host whose chat log and control live in <root>/data/chat.db, as cmd/seat-host
// runs it. stop shuts it down (idempotent; also run at cleanup). Without loop there is no router and
// no migration: the host of an earlier version, as far as these tests are concerned.
func newSQLiteEnv(t *testing.T, boot, root string, loop bool) (*msgEnv, func()) {
	t.Helper()
	var calls []string
	up := fakeSurfaceMCP(t, &calls)
	t.Cleanup(up.Close)
	h, err := New(Config{BootRoot: boot, Root: root, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}, SurfaceMCP: up.URL, SurfaceName: "basalisk", SelfURL: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	st, err := sqlitestore.Open(context.Background(), filepath.Join(root, "data", "chat.db"))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Grants: h, Log: st, Control: st})
	if err != nil {
		t.Fatal(err)
	}
	if loop {
		h.SetService(svc)
	} else {
		h.svc = svc
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			h.BeginShutdown()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = svc.Close(ctx)
			h.Shutdown()
			_ = st.Close()
		})
	}
	t.Cleanup(stop)
	return &msgEnv{t: t, h: h, svc: svc, boot: boot, root: root, handler: h.Handler(http.NotFoundHandler(), "host-token"), log: st, ctl: st}, stop
}

// submitAs puts one user turn with the given meta into a session's chat, as an earlier version
// did (the router's peer batches, a late card answer, a host-API send, the owner's input), and
// waits for its run to end.
func (e *msgEnv) submitAs(st Status, text string, meta map[string]any) {
	e.t.Helper()
	var raw json.RawMessage
	if meta != nil {
		raw, _ = json.Marshal(meta)
	}
	if _, err := e.svc.Submit(context.Background(), e.h.session(st.ID).record().ConversationID, chat.Turn{Text: text, Meta: raw}); err != nil {
		e.t.Fatal(err)
	}
	e.idle(st.ID)
}

func peerMeta(label any) map[string]any {
	return map[string]any{"auto": label, "kind": "peer", "from": "a", "msgs": []string{"msg_old"}}
}

func TestRoutingUpgradeAssignsFromHistoryOnce(t *testing.T) {
	boot, root := routingBoot(t), fastRoot(t)

	// Before the upgrade: the incident's sessions, with the turns they had then.
	old, stopOld := newSQLiteEnv(t, boot, root, false)
	a := old.warm("a")
	gui := old.openBlank("c", "GUI Alignment")
	lab, mgr, roster := old.openBlank("c", "Agent Lab"), old.openBlank("c", "Manifold App Manager"), old.openBlank("c", "Chat Roster")
	late, fwd := old.openBlank("d", "Only a late card answer"), old.openBlank("d", "Started by a host-API send")
	old.submitAs(gui, "brief: you own the GUI Alignment workstream", nil)
	old.submitAs(gui, "[Message from a (seat a, msg_old1)] GUI lane update", peerMeta("Message from a"))
	old.submitAs(lab, "[Message from a (seat a, msg_old2)] lane updates", peerMeta("Message from a"))
	old.submitAs(mgr, "[Message from a (seat a, msg_old3)] GUI lane traffic", peerMeta(true)) // the first peer meta shape
	old.submitAs(roster, "[Message from a (seat a, msg_old4)] about GUI PR #2", peerMeta("Message from a"))
	old.submitAs(late, "[The owner answered your card] yes", map[string]any{"auto": true, "errand": "late-answer", "title": "a card"})
	old.submitAs(fwd, "brief from a parent seat", map[string]any{"forwarded": true})
	if n := old.h.compactAll(context.Background()); n < 0 { // hourly compaction must not lose what is needed
		t.Fatal(n)
	}
	guiBrief := firstUserMessage(t, old, gui)
	// An earlier version wrote no assignment records.
	for _, st := range []Status{a, gui, lab, mgr, roster, late, fwd} {
		old.h.session(st.ID).update(func(r *Record) { r.Assigned, r.Unassigned = nil, nil })
	}
	stopOld()
	raw, err := os.ReadFile(filepath.Join(root, "data", "sessions.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"assigned"`) || strings.Contains(string(raw), `"unassigned"`) {
		t.Fatal("the pre-upgrade sessions.json must have no assignment records")
	}

	// The upgrade: the first start decides each session from its log.
	e, stop := newSQLiteEnv(t, boot, root, true)
	type want struct {
		st       Status
		assigned bool
	}
	cases := []want{{gui, true}, {fwd, true}, {lab, false}, {mgr, false}, {roster, false}, {late, false}, {a, true}}
	check := func(e *msgEnv) map[string]Record {
		t.Helper()
		out := map[string]Record{}
		for _, c := range cases {
			r := e.h.session(c.st.ID).record()
			switch {
			case c.assigned && (r.Assigned == nil || r.Assigned.By != AssignedByHistory || r.Assigned.Run == "" || r.Assigned.Message == "" || r.Unassigned != nil):
				t.Fatalf("%s (%s): want assigned from history: %+v / %+v", c.st.ID, c.st.Title, r.Assigned, r.Unassigned)
			case !c.assigned && (r.Assigned != nil || r.Unassigned == nil || r.Unassigned.By != UnassignedByHistory):
				t.Fatalf("%s (%s): want unassigned from history: %+v / %+v", c.st.ID, c.st.Title, r.Assigned, r.Unassigned)
			}
			out[c.st.ID] = r
		}
		return out
	}
	first := check(e)
	if r := first[gui.ID]; r.Assigned.Message != guiBrief.id || r.Assigned.Run != guiBrief.run {
		t.Fatalf("GUI assigned from %s/%s, want its brief %s/%s", r.Assigned.Run, r.Assigned.Message, guiBrief.run, guiBrief.id)
	}

	// The incident again, after the upgrade: GUI gets its traffic; the three sessions whose only
	// input was a peer batch, and the late-answer one, get nothing.
	before := map[string]int{lab.ID: len(e.turns(lab)), mgr.ID: len(e.turns(mgr)), roster.ID: len(e.turns(roster)), late.ID: len(e.turns(late))}
	a2 := e.warm("a")
	if r := e.send(a2.ID, "c", "GUI lane: a seat-only update", nil); status(r) != "held" || reason(r) != messaging.ReasonAmbiguous {
		t.Fatalf("%v", r)
	}
	if r := e.send(a2.ID, "c", "GUI lane: for GUI", map[string]any{"session": gui.ID}); status(r) != "delivered" {
		t.Fatalf("%v", r)
	}
	if r := e.send(a2.ID, "c", "GUI lane: for Agent Lab by id", map[string]any{"session": lab.ID}); status(r) != "held" || reason(r) != messaging.ReasonUnassigned {
		t.Fatalf("%v", r)
	}
	if r := e.send(a2.ID, "d", "for the late-answer session", map[string]any{"session": late.ID}); status(r) != "held" || reason(r) != messaging.ReasonUnassigned {
		t.Fatalf("%v", r)
	}
	eventually(t, func() bool { return len(e.peerTurns(gui)) == 2 })
	time.Sleep(700 * time.Millisecond)
	for id, n := range before {
		if got := len(e.turns(e.h.session(id).status())); got != n {
			t.Fatalf("%s took %d new turns", id, got-n)
		}
	}

	// Restart twice: nothing is decided again.
	stop()
	e3, stop3 := newSQLiteEnv(t, boot, root, true)
	third := check(e3)
	// A decision is final even if the log would now say otherwise: mark GUI unassigned (as if a
	// first check had found nothing) and it stays so across the next restart, owner turns or not.
	e3.h.session(gui.ID).update(func(r *Record) {
		r.Assigned, r.Unassigned = nil, &Assignment{At: time.Now().UTC(), By: UnassignedByHistory}
	})
	stop3()
	e4, _ := newSQLiteEnv(t, boot, root, true)
	for _, c := range cases {
		r := e4.h.session(c.st.ID).record()
		if c.st.ID == gui.ID {
			if r.Assigned != nil || r.Unassigned == nil {
				t.Fatalf("GUI was decided again from its log: %+v", r.Assigned)
			}
			continue
		}
		if (r.Assigned != nil) != c.assigned || !sameDecision(r, first[c.st.ID]) || !sameDecision(r, third[c.st.ID]) {
			t.Fatalf("%s changed across restarts: %+v %+v", c.st.ID, r.Assigned, r.Unassigned)
		}
	}
}

func sameDecision(a, b Record) bool {
	eq := func(x, y *Assignment) bool {
		return (x == nil) == (y == nil) && (x == nil || (x.At.Equal(y.At) && x.By == y.By && x.Run == y.Run))
	}
	return eq(a.Assigned, b.Assigned) && eq(a.Unassigned, b.Unassigned)
}

func TestOwnerTurnMeta(t *testing.T) {
	for meta, want := range map[string]bool{
		`{}`:                                  true,
		`{"surface_rev":3,"request_id":"r1"}`: true,
		`{"forwarded":true}`:                  true,
		`{"auto":false}`:                      true,
		`{"kind":"peer","auto":"Message from a"}`:  false,
		`{"kind":"peer","auto":true}`:              false,
		`{"auto":true,"errand":"late-answer"}`:     false,
		`{"auto":"The rest of a reply the agent"}`: false,
		`{"kind":"peer"}`:                          false,
	} {
		m := map[string]json.RawMessage{}
		_ = json.Unmarshal([]byte(meta), &m)
		if got := ownerTurn(m); got != want {
			t.Errorf("%s: %v, want %v", meta, got, want)
		}
	}
}

type msgRef struct{ id, run, text string }

// firstUserMessage is the first user message in a session's stored log.
func firstUserMessage(t *testing.T, e *msgEnv, st Status) msgRef {
	t.Helper()
	hist, err := e.svc.History(context.Background(), e.h.session(st.ID).record().ConversationID, chat.HistoryOptions{Runs: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range hist.Events {
		if string(ev.Verb) == "message.start" && ev.Role == "user" {
			return msgRef{id: ev.MessageID, run: ev.RunID}
		}
	}
	t.Fatal("no user message")
	return msgRef{}
}

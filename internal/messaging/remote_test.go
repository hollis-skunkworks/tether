package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// link is a Remote that forwards straight into another router, as the host's peer route does:
// the sender's instance is the link's, never anything in the envelope.
type link struct {
	self  string
	mu    sync.Mutex
	peers map[string]*Router
	down  bool  // connection refused: nothing reaches the peer
	lose  int   // answers to lose after the peer handled the request
	err   error // returned instead of forwarding
	calls int
}

func (l *link) Instance() string { return l.self }
func (l *link) Peer(i string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peers[i] != nil
}
func (l *link) Forward(ctx context.Context, inst string, e Envelope) (Result, error) {
	l.mu.Lock()
	l.calls++
	down, peer := l.down, l.peers[inst]
	lost := l.lose > 0
	if lost {
		l.lose--
	}
	l.mu.Unlock()
	if down {
		return Result{}, fmt.Errorf("%w: connection refused", ErrUnreachable)
	}
	res, err := peer.Receive(ctx, Request{From: Caller{Seat: e.From + "@" + l.self, Display: e.From + "@" + l.self}, To: e.To, Text: e.Text, Ref: e.Ref,
		ReplyTo: e.ReplyTo, Session: e.ToSession, Key: e.Key, Origin: e.ID, Hop: e.Hop, Chain: e.Chain})
	if err != nil {
		return Result{}, err
	}
	if lost {
		return Result{}, errors.New("answer lost")
	}
	return res, nil
}

type fedSide struct {
	r   *Router
	dir *fakeDir
	del *fakeDel
	l   *link
}

func fedPair(t *testing.T) (alpha, beta fedSide) {
	t.Helper()
	mk := func(name string) fedSide {
		dir := &fakeDir{seats: map[string]SeatInfo{
			"a": {ID: "a", Kind: KindContinuity, State: StateIdle},
			"b": {ID: "b", Kind: KindContinuity, State: StateIdle},
			"c": {ID: "c", Kind: KindConcurrent, State: StateNoSession},
		}}
		del := &fakeDel{out: map[string]string{}, seen: map[string]bool{}}
		r, err := New(filepath.Join(t.TempDir(), "messages.json"), Config{RetryMillis: 1, MaxAttempts: 3}, dir, del, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		l := &link{self: name, peers: map[string]*Router{}}
		r.SetRemote(l)
		return fedSide{r, dir, del, l}
	}
	alpha, beta = mk("alpha"), mk("beta")
	alpha.l.peers["beta"], beta.l.peers["alpha"] = beta.r, alpha.r
	return alpha, beta
}

func TestFederationOffTreatsAtAsUnknownSeat(t *testing.T) {
	r, _, del, _ := fixture(t)
	if res := send(r, "a", "", "b@beta", "hello there"); res.Status != StatusRefused || res.Reason != ReasonUnknownSeat {
		t.Fatalf("%+v", res)
	}
	if del.calls != 0 {
		t.Fatal(del.calls)
	}
}

func TestRemoteDeliveredStampedAndMirrored(t *testing.T) {
	alpha, beta := fedPair(t)
	res := send(alpha.r, "a", "", "b@beta", "the schema moved")
	if res.Status != StatusDelivered {
		t.Fatalf("%+v", res)
	}
	in := beta.r.List(Filter{})
	if len(in) != 1 || in[0].From != "a@alpha" || in[0].To != "b" || in[0].Origin != res.ID || in[0].Status != StatusDelivered {
		t.Fatalf("receiver log: %+v", in)
	}
	if !strings.HasPrefix(beta.del.batches[0].Text, "[Message from a@alpha (seat a@alpha, "+in[0].ID+")") {
		t.Fatalf("%q", beta.del.batches[0].Text)
	}
	out := alpha.r.List(Filter{})
	if out[0].To != "b@beta" || out[0].PeerID != in[0].ID || out[0].Status != StatusDelivered || out[0].Delivered == nil {
		t.Fatalf("sender log: %+v", out[0])
	}
	// seat@<own instance> is the local seat.
	if res := send(alpha.r, "a", "", "b@alpha", "a local note"); res.Status != StatusDelivered || alpha.del.batches[0].To != "b" {
		t.Fatalf("%+v", res)
	}
	// Receiver guards apply and their answer is the sender's: queued, held, refused.
	beta.dir.set("b", StateBusy)
	beta.dir.set("c", StateNoSession)
	if res := send(alpha.r, "a", "", "b@beta", "while you are busy"); res.Status != StatusQueued {
		t.Fatalf("%+v", res)
	}
	if res := send(alpha.r, "a", "", "c@beta", "when you open"); res.Status != StatusHeld {
		t.Fatalf("%+v", res)
	}
	if res := send(alpha.r, "a", "", "nobody@beta", "anyone"); res.Status != StatusRefused || res.Reason != ReasonUnknownSeat {
		t.Fatalf("%+v", res)
	}
	// Handed off: the sender no longer retries, expires or cancels them.
	for _, m := range alpha.r.List(Filter{Status: StatusQueued}) {
		if waiting(&m) || alpha.r.Cancel(m.ID) == nil {
			t.Fatalf("still the sender's: %+v", m)
		}
	}
	if res := send(alpha.r, "a", "", "b@gamma", "who is gamma"); res.Reason != ReasonUnknownPeer {
		t.Fatalf("%+v", res)
	}
	// No relay: a message from a peer for a third host is refused.
	if res := beta.r.Send(context.Background(), Request{From: Caller{Seat: "a@alpha"}, To: "x@gamma", Text: "relay this", Key: "k1"}); res.Reason != ReasonUnknownSeat {
		t.Fatalf("%+v", res)
	}
}

func TestRemoteReplayAnswersTheFirstResult(t *testing.T) {
	alpha, beta := fedPair(t)
	alpha.l.lose = 1 // the peer took it, the answer was lost
	res := send(alpha.r, "a", "", "b@beta", "exactly once please")
	if res.Status != StatusQueued {
		t.Fatalf("%+v", res)
	}
	time.Sleep(5 * time.Millisecond)
	tick(alpha.r)
	if got := alpha.r.List(Filter{})[0]; got.Status != StatusDelivered || got.PeerID == "" {
		t.Fatalf("%+v", got)
	}
	if n := len(beta.del.batches); n != 1 || len(beta.r.List(Filter{})) != 1 {
		t.Fatalf("delivered %d times; log %+v", n, beta.r.List(Filter{}))
	}
	// The same key from another instance is another message.
	a := beta.r.List(Filter{})[0]
	if r2 := beta.r.Send(context.Background(), Request{From: Caller{Seat: "a@gamma"}, To: "b", Text: "same key, other host", Key: a.Key}); r2.ID == a.ID {
		t.Fatal("a key is per sending instance")
	}
}

func TestRemoteUnreachableRefusesAfterMaxAttempts(t *testing.T) {
	alpha, beta := fedPair(t)
	beta.dir.set("c", StateNoSession)
	alpha.l.down = true
	if res := send(alpha.r, "a", "", "b@beta", "are you up"); res.Status != StatusQueued {
		t.Fatalf("%+v", res)
	}
	for i := 0; i < 5; i++ {
		time.Sleep(3 * time.Millisecond)
		tick(alpha.r)
	}
	if got := alpha.r.List(Filter{})[0]; got.Status != StatusRefused || got.Reason != ReasonPeerUnreachable {
		t.Fatalf("%+v", got)
	}
	// Down, then up within max_attempts: delivered once.
	if res := send(alpha.r, "a", "", "b@beta", "second try"); res.Status != StatusQueued {
		t.Fatalf("%+v", res)
	}
	alpha.l.mu.Lock()
	alpha.l.down = false
	alpha.l.mu.Unlock()
	time.Sleep(3 * time.Millisecond)
	tick(alpha.r)
	tick(alpha.r)
	if n := len(beta.del.batches); n != 1 {
		t.Fatalf("batches=%d", n)
	}
	// An attempt that may have landed is never reported refused.
	alpha.l.mu.Lock()
	alpha.l.lose = 100
	alpha.l.mu.Unlock()
	send(alpha.r, "a", "", "c@beta", "the answers keep getting lost")
	for i := 0; i < 5; i++ {
		time.Sleep(3 * time.Millisecond)
		tick(alpha.r)
	}
	if got := alpha.r.List(Filter{Seat: "c@beta"}); got[0].Status != StatusUnknown {
		t.Fatalf("%+v", got)
	}
	if n := len(beta.r.List(Filter{Seat: "c"})); n != 1 {
		t.Fatalf("the receiver logged it %d times", n)
	}
}

func TestRemoteHopPingPongAndReplyTo(t *testing.T) {
	alpha, beta := fedPair(t)
	alpha.r.cfg.HopLimit, beta.r.cfg.HopLimit = 3, 3
	// alpha.a -> b@beta (hop 0); b answers in the run it started, and so on.
	r1 := send(alpha.r, "a", "", "b@beta", "start the chain")
	run := fmt.Sprintf("run%d", beta.del.run)
	in1 := beta.r.List(Filter{})[0]
	r2 := beta.r.Send(context.Background(), Request{From: Caller{Seat: "b", Run: run}, To: "a@alpha", Text: "second link", ReplyTo: in1.ID})
	if r1.Status != StatusDelivered || r2.Status != StatusDelivered {
		t.Fatalf("%+v %+v", r1, r2)
	}
	// The reply resolves in alpha's log: its reply_to is alpha's id for the first message.
	back := alpha.r.List(Filter{Seat: "b@beta"})
	if len(back) != 2 || back[1].ReplyTo != r1.ID || back[1].Hop != 1 || back[1].Chain != back[0].Chain {
		t.Fatalf("%+v", back)
	}
	if !strings.Contains(alpha.del.batches[0].Text, "reply to "+r1.ID) {
		t.Fatalf("%q", alpha.del.batches[0].Text)
	}
	run = fmt.Sprintf("run%d", alpha.del.run)
	if r3 := send(alpha.r, "a", run, "b@beta", "third link"); r3.Status != StatusDelivered {
		t.Fatalf("%+v", r3)
	}
	run = fmt.Sprintf("run%d", beta.del.run)
	if r4 := send(beta.r, "b", run, "a@alpha", "fourth link"); r4.Status != StatusRefused || r4.Reason != ReasonHopLimit {
		t.Fatalf("%+v", r4)
	}
	// The receiver uses the larger hop: a carried hop at the limit is refused there.
	if res := beta.r.Send(context.Background(), Request{From: Caller{Seat: "a@alpha"}, To: "b", Text: "claims a deep chain", Key: "k-deep", Hop: 3}); res.Reason != ReasonHopLimit {
		t.Fatalf("%+v", res)
	}
	// A carried depth counts the same way. A host that predates depth sends none: its hop is the depth.
	if res := beta.r.Send(context.Background(), Request{From: Caller{Seat: "a@alpha"}, To: "b", Text: "a long hand-over chain", Key: "k-depth", Hop: 0, Depth: 16}); res.Reason != ReasonDepthLimit {
		t.Fatalf("%+v", res)
	}
	beta.r.cfg.HopLimit = 10
	if res := beta.r.Send(context.Background(), Request{From: Caller{Seat: "a@alpha"}, To: "b", Text: "from an older host", Key: "k-old", Hop: 2}); res.Status == StatusRefused {
		t.Fatalf("%+v", res)
	}
	for _, m := range beta.r.List(Filter{}) {
		if m.Key == "k-old" && (m.Depth != 2 || m.Hop != 2) {
			t.Fatalf("%+v", m)
		}
	}
}

// tick is one Tick and the forwards it started.
func tick(r *Router) {
	r.Tick(context.Background())
	r.fwd.Wait()
}

// A peer that does not answer holds up only messages to that peer.
func TestSlowPeerDoesNotHoldUpLocalDelivery(t *testing.T) {
	alpha, _ := fedPair(t)
	block := make(chan struct{})
	slow := &blockingRemote{link: alpha.l, block: block}
	alpha.r.SetRemote(slow)
	alpha.r.cfg.RetryMillis = 1
	alpha.l.mu.Lock()
	alpha.l.down = true
	alpha.l.mu.Unlock()
	send(alpha.r, "a", "", "b@beta", "first attempt fails fast")
	slow.on.Store(true)
	alpha.dir.set("b", StateBusy)
	send(alpha.r, "a", "", "b", "a local message")
	alpha.dir.set("b", StateIdle)
	time.Sleep(3 * time.Millisecond)
	done := make(chan struct{})
	go func() { alpha.r.Tick(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Tick waited on a peer that does not answer")
	}
	if got := alpha.r.List(Filter{Seat: "b"}); len(got) != 1 || got[0].Status != StatusDelivered {
		t.Fatalf("%+v", got)
	}
	tick2 := make(chan struct{})
	go func() { alpha.r.Tick(context.Background()); close(tick2) }() // the peer's address is skipped while in flight
	<-tick2
	close(block)
	alpha.r.fwd.Wait()
}

type blockingRemote struct {
	*link
	block chan struct{}
	on    atomic.Bool
}

func (b *blockingRemote) Forward(ctx context.Context, inst string, e Envelope) (Result, error) {
	if b.on.Load() {
		<-b.block
	}
	return b.link.Forward(ctx, inst, e)
}

// A peer names its own seats, so inbound messages are also capped per instance.
func TestRemotePeerRateCap(t *testing.T) {
	alpha, beta := fedPair(t)
	beta.r.cfg.PeerPerHour, beta.r.cfg.PeerPerDay = 5, 8
	in := func(from, key string) Result {
		return beta.r.Send(context.Background(), Request{From: Caller{Seat: from}, To: "b", Text: "news from " + from, Key: key})
	}
	for i := 1; i <= 5; i++ {
		if res := in(fmt.Sprintf("s%d@alpha", i), fmt.Sprintf("k%d", i)); res.Status == StatusRefused {
			t.Fatalf("%d: %+v", i, res)
		}
	}
	if res := in("s6@alpha", "k6"); res.Reason != ReasonRateLimited {
		t.Fatalf("6th from alpha: %+v", res)
	}
	// The sender sees it.
	if res := send(alpha.r, "a", "", "b@beta", "one more from a"); res.Status != StatusRefused || res.Reason != ReasonRateLimited {
		t.Fatalf("%+v", res)
	}
	// Another instance, and local senders, are unaffected.
	if res := in("x@gamma", "kg"); res.Status == StatusRefused {
		t.Fatalf("gamma: %+v", res)
	}
	if res := send(beta.r, "a", "", "b", "a local note"); res.Status == StatusRefused {
		t.Fatalf("local: %+v", res)
	}
	// The hour slides; the day cap still holds.
	beta.r.SetClock(func() time.Time { return time.Now().Add(61 * time.Minute) })
	for i := 7; i <= 9; i++ {
		if res := in(fmt.Sprintf("s%d@alpha", i), fmt.Sprintf("k%d", i)); res.Status == StatusRefused {
			t.Fatalf("%d after an hour: %+v", i, res)
		}
	}
	if res := in("s10@alpha", "k10"); res.Reason != ReasonRateLimited {
		t.Fatalf("day cap: %+v", res)
	}
}

func TestRemoteEmptySeatIsRefusedLocally(t *testing.T) {
	alpha, _ := fedPair(t)
	for _, to := range []string{"@beta", "@alpha", "@gamma"} {
		if res := send(alpha.r, "a", "", to, "to nobody in particular"); res.Status != StatusRefused || res.Reason != ReasonUnknownSeat {
			t.Fatalf("%s: %+v", to, res)
		}
	}
	if alpha.l.calls != 0 {
		t.Fatalf("forwarded %d times", alpha.l.calls)
	}
}

func TestListFilterNormalisesOwnInstance(t *testing.T) {
	alpha, _ := fedPair(t)
	send(alpha.r, "a", "", "b", "a local note")
	send(alpha.r, "a", "", "b@beta", "a remote note")
	local, qualified := alpha.r.List(Filter{Seat: "a"}), alpha.r.List(Filter{Seat: "a@alpha"})
	if len(local) != 2 || len(qualified) != 2 || len(alpha.r.List(Filter{Seat: "b@alpha"})) != 1 || len(alpha.r.List(Filter{Seat: "b@beta"})) != 1 {
		t.Fatalf("%d %d", len(local), len(qualified))
	}
}

// A message from another host that could not be saved is neither accepted nor delivered; the
// sender keeps it and its key, and its retry lands exactly once.
func TestReceiveNotSavedIsNotAccepted(t *testing.T) {
	alpha, beta := fedPair(t)
	alpha.r.cfg.MaxAttempts = 100
	block := beta.r.path + ".tmp"
	if err := os.MkdirAll(block, 0o755); err != nil { // the atomic write's temp file cannot be created
		t.Fatal(err)
	}
	res := send(alpha.r, "a", "", "b@beta", "must land exactly once")
	if res.Status != StatusQueued {
		t.Fatalf("%+v", res)
	}
	if res, err := beta.r.Receive(context.Background(), Request{From: Caller{Seat: "x@alpha"}, To: "b", Text: "direct", Key: "kd"}); !errors.Is(err, ErrNotSaved) || res.Status != "" {
		t.Fatalf("%+v %v", res, err)
	}
	if n := len(beta.r.List(Filter{})); n != 0 || len(beta.del.batches) != 0 {
		t.Fatalf("receiver kept %d, delivered %d", n, len(beta.del.batches))
	}
	m := alpha.r.List(Filter{})[0]
	key := m.Batch
	if key == "" || !waiting(&m) || m.Errors != 1 {
		t.Fatalf("the sender must keep it and its key: %+v", m)
	}
	if err := os.Remove(block); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Millisecond)
	tick(alpha.r)
	tick(alpha.r)
	in := beta.r.List(Filter{})
	if got := alpha.r.List(Filter{})[0]; got.Status != StatusDelivered || len(in) != 1 || in[0].Key != key || len(beta.del.batches) != 1 {
		t.Fatalf("sender %+v; receiver %+v; batches %d", got, in, len(beta.del.batches))
	}
}

// The sender never sends a key once the replay window has passed since its first attempt.
func TestSenderStopsAtTheReplayWindow(t *testing.T) {
	alpha, _ := fedPair(t)
	alpha.r.cfg.MaxAttempts = 1000000 // only the window ends these
	t0 := time.Now()
	clock := t0
	alpha.r.SetClock(func() time.Time { return clock })
	calls := func() int { alpha.l.mu.Lock(); defer alpha.l.mu.Unlock(); return alpha.l.calls }

	// Nothing ever landed (connection refused): refused peer_unreachable.
	alpha.l.down = true
	unreached := send(alpha.r, "a", "", "b@beta", "the peer is down for a day")
	// Every answer lost (it may have landed): its key is kept, so it would sit until hold_hours.
	alpha.l.mu.Lock()
	alpha.l.down, alpha.l.lose = false, 1000000
	alpha.l.mu.Unlock()
	maybe := send(alpha.r, "a", "", "c@beta", "the answers never come back")
	if unreached.Status != StatusQueued || maybe.Status != StatusQueued {
		t.Fatalf("%+v %+v", unreached, maybe)
	}
	alpha.l.mu.Lock()
	alpha.l.down = true
	alpha.l.mu.Unlock()
	// Just inside the window both are still retried.
	clock = t0.Add(24*time.Hour - time.Minute)
	before := calls()
	tick(alpha.r)
	if calls() != before+2 {
		t.Fatalf("not retried inside the window: %d -> %d", before, calls())
	}
	// Past it, nothing is sent again, whichever way it is reached (a send to the same peer, a tick).
	clock = t0.Add(24*time.Hour + time.Minute)
	before = calls()
	if res := send(alpha.r, "a", "", "b@beta", "a new one to the same seat"); res.Status != StatusQueued {
		t.Fatalf("%+v", res)
	}
	if got := alpha.r.List(Filter{Seat: "b@beta"})[0]; got.ID != unreached.ID || got.Status != StatusRefused || got.Reason != ReasonPeerUnreachable {
		t.Fatalf("settled by the send path: %+v", got)
	}
	tick(alpha.r)
	if got := alpha.r.List(Filter{Seat: "c@beta"})[0]; got.ID != maybe.ID || got.Status != StatusUnknown || got.Reason != ReasonDeliveryError || got.Batch == "" {
		t.Fatalf("may have landed: %+v", got)
	}
	// Only the new message was attempted (once by the tick); the two old keys never again.
	if calls() != before+1 {
		t.Fatalf("calls %d -> %d", before, calls())
	}
}

// The receiver keeps every keyed record, refused ones too, for W+1h whatever the pruning says,
// and answers a replay from it.
func TestReceiverKeepsKeysForTheReplayWindow(t *testing.T) {
	_, beta := fedPair(t)
	t0 := time.Now()
	clock := t0
	beta.r.SetClock(func() time.Time { return clock })
	in := func(key, to string) Result {
		res, err := beta.r.Receive(context.Background(), Request{From: Caller{Seat: "a@alpha"}, To: to, Text: "keyed " + key, Key: key})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	delivered, refused := in("k-ok", "b"), in("k-no", "nobody")
	if delivered.Status != StatusDelivered || refused.Reason != ReasonUnknownSeat {
		t.Fatalf("%+v %+v", delivered, refused)
	}
	local := send(beta.r, "a", "", "b", "a local message, pruned as usual")
	beta.r.cfg.RetainDays, beta.r.cfg.RefusedHours = 0, 0 // prune everything prunable at once
	for i := 0; i < maxRefusedEntries+50; i++ {           // and push the refused cap
		send(beta.r, "a", "", "a", "self sends are refused")
	}
	clock = t0.Add(2 * time.Hour)
	beta.r.Tick(context.Background())
	ids := map[string]bool{}
	for _, m := range beta.r.List(Filter{}) {
		ids[m.ID] = true
	}
	if !ids[delivered.ID] || !ids[refused.ID] || ids[local.ID] {
		t.Fatalf("delivered kept %v, refused kept %v, local kept %v", ids[delivered.ID], ids[refused.ID], ids[local.ID])
	}
	batches := len(beta.del.batches)
	if r1, r2 := in("k-ok", "b"), in("k-no", "b"); r1 != delivered || r2 != refused || len(beta.del.batches) != batches {
		t.Fatalf("replays: %+v %+v, batches %d -> %d", r1, r2, batches, len(beta.del.batches))
	}
	clock = t0.Add(24*time.Hour + 59*time.Minute)
	beta.r.Tick(context.Background())
	if len(beta.r.List(Filter{Seat: "a@alpha"})) != 2 {
		t.Fatal("pruned inside W+1h")
	}
	clock = t0.Add(25*time.Hour + time.Minute)
	beta.r.Tick(context.Background())
	if n := len(beta.r.List(Filter{Seat: "a@alpha"})); n != 0 {
		t.Fatalf("still %d after W+1h", n)
	}
}

// The keyed refused cap is per sending instance: a peer flooding refusals evicts only its own
// oldest records, never another peer's.
func TestKeyedRefusedCapIsPerPeer(t *testing.T) {
	_, beta := fedPair(t)
	recv := func(from, key string) Result {
		res, err := beta.r.Receive(context.Background(), Request{From: Caller{Seat: from}, To: "nobody", Text: "for nobody " + key, Key: key})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	k := recv("a@alpha", "K") // alpha's refused record, the oldest in the log
	if k.Reason != ReasonUnknownSeat {
		t.Fatalf("%+v", k)
	}
	// gamma floods: maxKeyedRefusedPerPeer refused records already logged, then one more.
	beta.r.mu.Lock()
	now := time.Now()
	for i := 0; i < maxKeyedRefusedPerPeer; i++ {
		beta.r.msgs = append(beta.r.msgs, &Message{ID: fmt.Sprintf("msg_g%d", i), From: "x@gamma", To: "nobody",
			Status: StatusRefused, Reason: ReasonUnknownSeat, Key: fmt.Sprintf("g%d", i), Created: now})
	}
	beta.r.mu.Unlock()
	last := recv("y@gamma", "g-last")
	ids, gamma := map[string]bool{}, 0
	for _, m := range beta.r.List(Filter{}) {
		ids[m.ID] = true
		if _, inst := SplitAddr(m.From); inst == "gamma" {
			gamma++
		}
	}
	if gamma != maxKeyedRefusedPerPeer || ids["msg_g0"] || !ids["msg_g1"] || !ids[last.ID] {
		t.Fatalf("gamma kept %d; oldest kept %v, next %v, newest %v", gamma, ids["msg_g0"], ids["msg_g1"], ids[last.ID])
	}
	if !ids[k.ID] {
		t.Fatal("another peer's flood evicted alpha's record")
	}
	if again := recv("a@alpha", "K"); again != k || len(beta.del.batches) != 0 {
		t.Fatalf("replay of K: %+v (batches %d)", again, len(beta.del.batches))
	}
}

// fileCheck reads the saved log inside Forward: the key and the first attempt time must already
// be on disk when the peer is called.
type fileCheck struct {
	*link
	path  string
	mu    sync.Mutex
	saw   int
	wrong []string
}

func (f *fileCheck) Forward(ctx context.Context, inst string, e Envelope) (Result, error) {
	b, err := os.ReadFile(f.path)
	var ms []Message
	if err == nil {
		err = json.Unmarshal(b, &ms)
	}
	f.mu.Lock()
	f.saw++
	ok := false
	for _, m := range ms {
		if m.ID == e.ID && m.Batch == e.Key && !m.FirstTry.IsZero() {
			ok = true
		}
	}
	if !ok {
		f.wrong = append(f.wrong, fmt.Sprintf("%v %s", err, b))
	}
	f.mu.Unlock()
	return f.link.Forward(ctx, inst, e)
}

func TestKeyAndFirstTryAreSavedBeforeTheAttempt(t *testing.T) {
	alpha, _ := fedPair(t)
	fc := &fileCheck{link: alpha.l, path: alpha.r.path}
	alpha.r.SetRemote(fc)
	if res := send(alpha.r, "a", "", "b@beta", "check the disk first"); res.Status != StatusDelivered {
		t.Fatalf("%+v", res)
	}
	alpha.l.mu.Lock()
	alpha.l.lose = 1
	alpha.l.mu.Unlock()
	send(alpha.r, "a", "", "c@beta", "and on the retry")
	time.Sleep(3 * time.Millisecond)
	tick(alpha.r)
	if fc.saw < 3 || len(fc.wrong) != 0 {
		t.Fatalf("attempts %d; not on disk at attempt time: %v", fc.saw, fc.wrong)
	}
}

// first_try appears only on messages that went to another host: local ones look as before.
func TestFirstTryOnlyOnRemoteMessages(t *testing.T) {
	alpha, _ := fedPair(t)
	send(alpha.r, "a", "", "b", "a local message")
	b, _ := os.ReadFile(alpha.r.path)
	if strings.Contains(string(b), "first_try") {
		t.Fatalf("a local message carries first_try: %s", b)
	}
	send(alpha.r, "a", "", "b@beta", "a remote message")
	b, _ = os.ReadFile(alpha.r.path)
	if strings.Count(string(b), `"first_try"`) != 1 {
		t.Fatalf("%s", b)
	}
	r, _, _, path := fixture(t) // federation off
	send(r, "a", "", "b", "hello there")
	if b, _ := os.ReadFile(path); strings.Contains(string(b), "first_try") {
		t.Fatalf("%s", b)
	}
}

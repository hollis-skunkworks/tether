package messaging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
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
	res := peer.Send(ctx, Request{From: Caller{Seat: e.From + "@" + l.self, Display: e.From + "@" + l.self}, To: e.To, Text: e.Text, Ref: e.Ref,
		ReplyTo: e.ReplyTo, Key: e.Key, Origin: e.ID, Hop: e.Hop, Chain: e.Chain})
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
